mod acquisition;
mod maintenance;
mod staging;
pub(crate) use acquisition::PeerTurn;
use acquisition::Task;
pub(crate) use staging::StageOrigin;

use crate::{
    codec::*,
    consensus::{Evaluation, EvaluationProgress, Facts, Ledger},
    limits::Limits,
    native::{Profile, View},
    objects::{Key, Kind, Source},
    storage::{Object, Revision, Store},
    Error, Result,
};
use grin_chain::Chain;
use std::{
    cmp::Reverse,
    collections::{BTreeMap, BTreeSet, VecDeque},
    sync::{atomic::AtomicBool, Arc, Mutex, RwLock},
    time::Instant,
};

#[derive(Clone, Default)]
pub(crate) struct Published {
    pub revision: Option<Revision>,
    pub validation_anchor: Option<Anchor>,
    pub heads: Vec<Id>,
    pub recovering: bool,
    pub payout_record: Option<Arc<crate::consensus::PayoutRecord>>,
    pub payout_estimate: Option<crate::status::payout::Estimate>,
    pub wallet_catalogue_history: Option<(Point, Arc<crate::wallet::CatalogueHistory>)>,
}
impl Published {
    pub(crate) fn selects(&self, revision: &Revision) -> bool {
        !self.recovering && self.revision.as_ref() == Some(revision)
    }

    pub(crate) fn matches_native(&self, height: u64, hash: Id) -> bool {
        self.revision.as_ref().is_some_and(|revision| {
            revision.anchor.height == height && revision.anchor.hash == hash
        })
    }
}

#[cfg(test)]
pub(crate) mod tests;
pub struct Node {
    pub(crate) connected: Arc<std::sync::atomic::AtomicUsize>,
    pub(crate) verified_outbound: Arc<RwLock<Vec<std::net::SocketAddr>>>,
    pub(crate) job_wake: Arc<tokio::sync::Notify>,
    pub(crate) acquisition_wake: Arc<tokio::sync::Notify>,
    pub(crate) published: Arc<RwLock<Published>>,
    pub(crate) heads_wake: Arc<tokio::sync::Notify>,
    pub chain: Arc<Chain>,
    pub(crate) native_sync: Arc<grin_chain::SyncState>,
    pub peers: crate::network::peers::SharedBook,
    pub(crate) downloads: Arc<Mutex<crate::network::download::Downloads>>,
    pub profile: Profile,
    pub store: Store,
    pub limits: Limits,
    pub cancel: Arc<AtomicBool>,
    pub(crate) peer_work: crate::limits::PeerWork,
    pub(crate) critical: Arc<Mutex<()>>,
    best: Option<Id>,
    validated: BTreeSet<Id>,
    retained_scores: BTreeMap<Id, ForkScore>,
    tasks: BTreeMap<Id, Task>,
    ignored_weak: VecDeque<Id>,
    staged_work: BTreeMap<Id, (Arc<crate::native::Work>, Id)>,
    warm: Option<(Anchor, Facts)>,
    pub(crate) output_deltas: Arc<Mutex<crate::native::OutputDeltas>>,
    validation_anchor: Option<Anchor>,
    reorg_epoch: u64,
    pending_heads: VecDeque<(Id, Id)>,
}
/// Assigned work by Grin anchor, from a completed evaluation on this chain.
struct ForkScore {
    tip: Id,
    tip_height: u64,
    checked_height: u64,
    checked_at: i64,
    low: u64,
    work: Box<[u128]>,
    incomplete_at: Option<u64>,
}

impl ForkScore {
    fn new(
        branch: &Ledger,
        facts: &Facts,
        profile: &Profile,
        height: u64,
        checked_at: i64,
    ) -> Result<Self> {
        let low = profile.work_low(height);
        let tip = branch.frames.front().ok_or(Error::View)?;
        let tip_height = tip.height();
        let mut work = vec![0u128; (height - low) as usize + 1].into_boxed_slice();
        let mut add = |height: u64, difficulty: u64| -> Result<()> {
            if let Some(index) = height.checked_sub(low) {
                *work.get_mut(index as usize).ok_or(Error::View)? += u128::from(difficulty);
            }
            Ok(())
        };
        for entry in branch
            .frames
            .iter()
            .take_while(|frame| frame.height() >= low)
            .flat_map(|frame| frame.contributions())
        {
            add(entry.height, entry.difficulty)?;
        }
        let mut incomplete_at = None;
        if let Some(id) = branch.boundary {
            let boundary = facts.work(id).ok_or(Error::View)?.job();
            add(boundary.anchor.height, boundary.difficulty)?;
            if matches!(boundary.parent, Parent::Receipt(_)) {
                // The boundary's target is certified, but only a root can
                // rule out further work at or below that anchor.
                incomplete_at = Some(boundary.anchor.height);
            }
        }
        Ok(Self {
            tip: tip.id(),
            tip_height,
            checked_height: height,
            checked_at,
            low,
            work,
            incomplete_at,
        })
    }

    fn at(&self, low: u64) -> Option<(u128, bool)> {
        let skip = usize::try_from(low.checked_sub(self.low)?).unwrap_or(usize::MAX);
        let work = self
            .work
            .get(skip..)
            .unwrap_or_default()
            .iter()
            .enumerate()
            .map(|(offset, work)| Profile::score_weight(offset as u64) * work)
            .sum();
        Some((
            work,
            self.incomplete_at.is_none_or(|height| height < low),
        ))
    }

    fn beats(
        &self,
        branch: &Ledger,
        other: &Self,
        other_branch: &Ledger,
        low: u64,
    ) -> Result<bool> {
        let (left, left_complete) = self.at(low).ok_or(Error::View)?;
        let (right, right_complete) = other.at(low).ok_or(Error::View)?;
        Ok(match (left_complete, right_complete) {
            (true, true) => left > right,
            (false, true) if left > right => true,
            (true, false) if right >= left => false,
            _ => match branch.common_primary(other_branch) {
                Some((i, j)) => {
                    branch.anchored_suffix_work(i, low)
                        > other_branch.anchored_suffix_work(j, low)
                }
                None => left > right,
            },
        })
    }
}

impl Node {
    pub fn start(
        chain: Arc<Chain>,
        profile: Profile,
        store: Store,
        limits: Limits,
        native_sync: Arc<grin_chain::SyncState>,
    ) -> Result<Self> {
        let native_history =
            grin_core::global::cut_through_horizon().min(grin_core::global::state_sync_threshold());
        if u64::from(native_history) < profile.required_native_history() {
            return Err(Error::NativeUnavailable(
                "native pruning or fresh-sync history is shorter than pool validation requires"
                    .into(),
            ));
        }
        if !profile.coupon_epoch_valid(0, 0) {
            return Err(Error::Invalid("finance window exceeds coupon maturity"));
        }
        if profile.pool_id != store.pool_id() {
            return Err(Error::Invalid("node pool identity"));
        }
        let peers = crate::network::peers::Book::memory(matches!(
            profile.network,
            grin_core::global::ChainTypes::AutomatedTesting
                | grin_core::global::ChainTypes::UserTesting
        ));
        let mut node = Self {
            connected: Arc::new(std::sync::atomic::AtomicUsize::new(0)),
            verified_outbound: Arc::default(),
            job_wake: Arc::default(),
            acquisition_wake: Arc::default(),
            published: Arc::new(RwLock::new(Published::default())),
            heads_wake: Arc::default(),
            peers: Arc::new(RwLock::new(peers)),
            downloads: Arc::new(Mutex::new(crate::network::download::Downloads::default())),
            chain,
            native_sync,
            profile,
            store,
            limits,
            cancel: Arc::new(AtomicBool::new(false)),
            peer_work: crate::limits::PeerWork::new(),
            critical: Arc::new(Mutex::new(())),
            best: None,
            validated: BTreeSet::new(),
            retained_scores: BTreeMap::new(),
            tasks: BTreeMap::new(),
            ignored_weak: VecDeque::new(),
            staged_work: BTreeMap::new(),
            warm: None,
            output_deltas: Arc::default(),
            validation_anchor: None,
            reorg_epoch: 0,
            pending_heads: VecDeque::new(),
        };
        let chain = node.chain.clone();
        let view = View::pin(&chain, node.profile.clone(), crate::unix_now_i64())?;
        node.begin_refresh(&view)?;
        Ok(node)
    }
    pub(crate) fn publish_snapshot(&mut self) -> Result<()> {
        self.release_obsolete()?;
        let snapshot = self.store.snapshot()?;
        let stored = snapshot.heads()?;
        let retained: BTreeSet<_> = stored.iter().map(|head| head.tip).collect();
        self.validated.retain(|tip| retained.contains(tip));
        self.retained_scores.retain(|tip, _| retained.contains(tip));
        self.pending_heads
            .retain(|(origin, _)| retained.contains(origin));
        let revision = snapshot.revision()?;
        drop(snapshot);
        let heads = match &revision {
            Some(revision) => {
                let mut heads: Vec<_> = stored
                    .iter()
                    .filter(|h| {
                        (h.anchor == revision.anchor && self.validated.contains(&h.tip))
                            || self.defers_head(h.tip)
                    })
                    .map(|h| h.tip)
                    .collect();
                heads.sort_by_key(|tip| (self.best.is_none_or(|best| best != *tip), *tip));
                heads.truncate(crate::network::MAX_TIPS);
                heads
            }
            None => vec![],
        };
        let recovering = self.best.is_none() && !stored.is_empty();
        let account = self.store.wallet_account()?;
        let plan = match (revision.as_ref(), self.warm.as_ref(), self.best) {
            (Some(revision), Some((anchor, facts)), Some(tip))
                if revision.tip == Some(tip) && *anchor == revision.anchor =>
            {
                facts.zero_fee_plan().filter(|plan| {
                    plan.record.anchor == revision.anchor
                        && plan.record.parent == Parent::Receipt(tip)
                })
            }
            _ => None,
        };
        let payout_record = plan.map(|plan| plan.record.clone());
        let payout_estimate = plan
            .zip(account)
            .map(|(plan, account)| crate::status::payout::Estimate::from_plan(plan, account));
        let wallet_catalogue_history = account
            .zip(
                self.validation_anchor
                    .as_ref()
                    .or_else(|| revision.as_ref().map(|revision| &revision.anchor)),
            )
            .map(|(account, anchor)| {
                (
                    account,
                    Arc::new(self.wallet_catalogue_history(account, anchor)),
                )
            });
        let mut published = self
            .published
            .write()
            .map_err(|_| Error::Invalid("publication snapshot poisoned"))?;
        let heads_changed = published.heads != heads
            || published.revision != revision
            || published.validation_anchor != self.validation_anchor
            || published.recovering != recovering;
        if let Some(frame) = revision
            .as_ref()
            .and_then(|revision| {
                let tip = revision.tip.filter(|tip| Some(*tip) == self.best)?;
                let branch = self.verified_facts(&revision.anchor)?.branch()?;
                branch.frames.front().filter(|frame| frame.id() == tip)
            })
            .filter(|frame| {
                published
                    .revision
                    .as_ref()
                    .and_then(|revision| revision.tip)
                    != Some(frame.id())
            })
        {
            let id = frame.id();
            let mut contributions = frame.contributions();
            let share = contributions.next().expect("primary share");
            log::info!(
                "sharechain tip {} at Grin height {} (diff {}, uncles {})",
                crate::objects::hex(&id[..6]),
                share.height,
                share.difficulty,
                contributions.count(),
            );
        }
        *published = Published {
            revision,
            validation_anchor: self.validation_anchor.clone(),
            heads,
            recovering,
            payout_record,
            payout_estimate,
            wallet_catalogue_history,
        };
        drop(published);
        if heads_changed {
            self.heads_wake.notify_waiters();
        }
        self.job_wake.notify_one();
        Ok(())
    }
    pub fn view(&self) -> Result<View<'_>> {
        View::pin(&self.chain, self.profile.clone(), crate::unix_now_i64())
            .map(|view| view.with_output_deltas(self.output_deltas.clone()))
    }
    pub fn revision(&self) -> Result<Revision> {
        self.store.revision()?.ok_or(Error::View)
    }
    pub(crate) fn selected_tip(&self) -> Option<Id> {
        self.best
    }
    pub(crate) fn reorg_epoch(&self) -> u64 {
        self.reorg_epoch
    }
    pub(crate) fn next_acquisition_retry(&self) -> Option<Instant> {
        self.tasks
            .values()
            .filter(|task| !task.critical && !task.in_flight)
            .filter_map(|task| task.native_retry_at)
            .min()
    }
    pub(crate) fn has_pending_heads(&self) -> bool {
        !self.pending_heads.is_empty()
    }
    pub fn parent(&self) -> Result<Parent> {
        let revision = self.revision()?;
        let view = self.view()?;
        if revision.anchor != view.head {
            return Err(Error::View);
        }
        if self.best.is_none() && !self.store.heads()?.is_empty() {
            return Err(Error::Capacity("pool recovery is incomplete"));
        }
        Ok(self.best.map_or(Parent::Root, Parent::Receipt))
    }

    pub(super) fn ingress_floor(&self, head: &Anchor) -> u64 {
        let low = self.profile.work_low(head.height);
        if self.validation_anchor.as_ref() == Some(head)
            && self
                .best
                .and_then(|tip| self.retained_scores.get(&tip))
                .and_then(|score| score.at(low))
                .is_some_and(|(work, _)| work > 0)
        {
            low
        } else {
            self.profile.finance_low(head.height)
        }
    }

    pub(super) fn probe_info(bytes: &[u8]) -> Option<(Job, u64)> {
        let core: Core = decode(bytes).ok()?;
        let header: grin_core::core::BlockHeader = crate::native::parse(&core.header.0).ok()?;
        let difficulty = header.pow.to_difficulty(header.height).to_num();
        Some((core.job, difficulty))
    }

    pub(super) fn allows_probe(
        &self,
        tip: Id,
        job: &Job,
        proof_difficulty: u64,
        view: &View<'_>,
    ) -> bool {
        let head = &view.head;
        if job.anchor.height < self.ingress_floor(head) {
            return false;
        }
        if job.anchor == *head
            && view
                .target(head)
                .is_ok_and(|target| proof_difficulty >= target.difficulty.to_num())
        {
            return true;
        }
        if self.validation_anchor.as_ref() != Some(head) {
            return true;
        }
        let Some((facts, branch)) = self.best_branch(head) else {
            return true;
        };
        let Some(best_tip) = self.best.and_then(|tip| facts.work(tip)) else {
            return true;
        };
        let low = self.profile.work_low(head.height);
        let Some((rank, _)) = self
            .retained_scores
            .get(&best_tip.id())
            .and_then(|score| score.at(low))
        else {
            return true;
        };
        if rank == 0 {
            return true;
        }
        match job.parent {
            Parent::Root => {
                let work =
                    Profile::score_weight(job.anchor.height - low) * u128::from(job.difficulty);
                work > rank
                    || self.matches_recent_sibling(tip, job, facts, best_tip.id(), head.height)
            }
            Parent::Receipt(parent) => {
                if branch.contains(&parent)
                    || head.height.saturating_sub(best_tip.job().anchor.height)
                        >= crate::native::IDLE_RETARGET_BLOCKS
                {
                    return true;
                }
                let tip_diff = u128::from(best_tip.job().difficulty);
                let avg_diff = rank / (16 * 384);
                let min_diff = (tip_diff.min(avg_diff) / 64) as u64;
                job.difficulty >= min_diff
            }
        }
    }

    fn best_branch(&self, head: &Anchor) -> Option<(&Facts, &Ledger)> {
        let best = self.best?;
        let facts = self.verified_facts(head)?;
        let branch = facts.branch()?;
        (branch.frames.front()?.id() == best).then_some((facts, branch))
    }

    fn matches_recent_sibling(
        &self,
        tip: Id,
        job: &Job,
        facts: &Facts,
        branch_tip: Id,
        height: u64,
    ) -> bool {
        self.recent_uncle_works(facts, branch_tip)
            .any(|work| work.id() != tip && work.job().matches_uncle(job, height))
    }

    fn recent_uncle_works<'a>(
        &self,
        facts: &'a Facts,
        tip: Id,
    ) -> impl Iterator<Item = &'a crate::native::Work> {
        // The score ledger can end before uncle depth. Use the ancestry
        // already authenticated for difficulty checks to cover that gap.
        std::iter::successors(facts.work(tip), |work| match work.job().parent {
            Parent::Receipt(parent) => facts.work(parent),
            Parent::Root => None,
        })
        .take(usize::from(self.profile.uncle_depth()))
    }

    fn defers_head(&self, tip: Id) -> bool {
        let (Some(best), Some((anchor, _))) = (self.best, &self.warm) else {
            return false;
        };
        let (Some(score), Some(incumbent)) = (
            self.retained_scores.get(&tip),
            self.retained_scores.get(&best),
        ) else {
            return false;
        };
        if score.checked_height >= anchor.height
            || score.checked_at > crate::unix_now_i64()
            || self.tasks.contains_key(&tip)
        {
            return false;
        }
        let low = self.profile.work_low(anchor.height);
        match (score.at(low), incumbent.at(low)) {
            (Some((rank, true)), Some((proven, _))) if rank <= proven => {
                // Positive work in the scoring window proves the tip is still
                // within the finance window.
                rank > 0 || score.tip_height >= self.profile.finance_low(anchor.height)
            }
            _ => false,
        }
    }

    fn knows_retained_head(&self, tip: Id) -> bool {
        self.validated.contains(&tip) || self.defers_head(tip)
    }

    pub(crate) fn knows_head(&self, tip: Id) -> bool {
        self.ignored_weak.contains(&tip) || self.knows_verified_head(tip)
    }

    pub(crate) fn knows_verified_head(&self, tip: Id) -> bool {
        self.knows_retained_head(tip)
            || self.best.is_some()
                && self.warm.as_ref().is_some_and(|(_, facts)| {
                    facts.branch().is_some_and(|branch| branch.contains(&tip))
                })
    }

    fn score_candidate(
        &self,
        tip: Id,
        facts: &Facts,
        anchor: &Anchor,
        checked_at: i64,
    ) -> Result<(ForkScore, bool)> {
        let low = self.profile.work_low(anchor.height);
        let branch = facts.branch().ok_or(Error::View)?;
        let score = ForkScore::new(branch, facts, &self.profile, anchor.height, checked_at)?;
        if score.tip != tip {
            return Err(Error::View);
        }
        let Some(best) = self.best else {
            return Ok((score, true));
        };
        let incumbent = self.retained_scores.get(&best).ok_or(Error::View)?;
        let (_, incumbent_branch) = self.best_branch(anchor).ok_or(Error::View)?;
        let choose = score.beats(branch, incumbent, incumbent_branch, low)?;
        Ok((score, choose))
    }

    fn heads_to_retire(
        &self,
        expected: Option<&Revision>,
        result: &Evaluation,
        score: &ForkScore,
        now: i64,
        choose: bool,
        origin: Option<Id>,
    ) -> Result<Vec<Id>> {
        let selected = expected.and_then(|revision| revision.tip);
        let heads = self.store.heads()?;
        let mut retire: Vec<Id> = heads
            .iter()
            .filter_map(|head| {
                (head.tip != result.tip
                    && ((choose && result.primary.contains(&head.tip)) || Some(head.tip) == origin))
                    .then_some(head.tip)
            })
            .collect();
        if !heads.iter().any(|head| head.tip == result.tip)
            && heads.len().saturating_sub(retire.len()) >= self.store.head_limit()
        {
            let ancestor = (!choose)
                .then(|| {
                    heads.iter().rev().find_map(|head| {
                        (result.primary.contains(&head.tip)
                            && Some(head.tip) != selected
                            && !retire.contains(&head.tip))
                        .then_some(head.tip)
                    })
                })
                .flatten();
            let weaker = || {
                let low = self.profile.work_low(score.checked_height);
                let (proven, _) = score.at(low)?;
                self.retained_scores
                    .values()
                    .filter(|old| {
                        Some(old.tip) != self.best
                            && old.checked_at <= now
                            && !self.tasks.contains_key(&old.tip)
                            && !retire.contains(&old.tip)
                            && heads.iter().any(|head| head.tip == old.tip)
                    })
                    .filter_map(|old| match old.at(low) {
                        Some((rank, true)) if rank < proven => Some((rank, Reverse(old.tip))),
                        _ => None,
                    })
                    .min()
                    .map(|(_, Reverse(tip))| tip)
            };
            let fallback = || match (choose, selected) {
                (true, Some(tip)) => heads
                    .iter()
                    .find_map(|head| (head.tip == tip && !retire.contains(&tip)).then_some(tip)),
                (true, None) => heads
                    .iter()
                    .find_map(|head| (!retire.contains(&head.tip)).then_some(head.tip)),
                (false, _) => None,
            };
            let victim = ancestor
                .or_else(weaker)
                .or_else(fallback)
                .ok_or(Error::Capacity("materialized heads"))?;
            retire.push(victim);
        }
        Ok(retire)
    }

    pub(crate) fn verified_facts(&self, anchor: &Anchor) -> Option<&Facts> {
        self.warm
            .as_ref()
            .filter(|(verified, _)| verified == anchor)
            .map(|(_, facts)| facts)
    }
    pub(crate) fn wallet_catalogue_history(
        &self,
        account: Point,
        anchor: &Anchor,
    ) -> crate::wallet::CatalogueHistory {
        self.verified_facts(anchor)
            .map(|facts| facts.catalogue_history(account, &self.profile, anchor.height))
            .unwrap_or_default()
    }
    pub fn ensure_view(&mut self) -> Result<()> {
        if self.native_sync.is_syncing() {
            return Err(Error::NativeUnavailable(
                "Grin node is synchronizing".into(),
            ));
        }
        let chain = self.chain.clone();
        let view = View::pin(&chain, self.profile.clone(), crate::unix_now_i64())?;
        if self.validation_anchor.as_ref() != Some(&view.head) {
            self.begin_refresh(&view)?;
        }
        Ok(())
    }
    fn begin_refresh(&mut self, view: &View<'_>) -> Result<()> {
        self.release_abandoned();
        let previous = self.store.revision()?;
        let incumbent = previous.as_ref().and_then(|revision| revision.tip);
        let mut heads = self.store.heads()?;
        heads.sort_by_key(|head| Some(head.tip) != incumbent);
        let extends_previous = match self
            .validation_anchor
            .as_ref()
            .or_else(|| previous.as_ref().map(|revision| &revision.anchor))
        {
            Some(anchor) => view.extends(anchor)?,
            None => false,
        };
        let keep_warm = match self.warm.as_ref() {
            Some((old, facts))
                if facts.has_active_tip(view.profile.finance_low(view.head.height)) =>
            {
                view.extends(old)?
            }
            _ => false,
        };
        self.rebase_tasks(view)?;
        view.check()?;
        if previous.is_none()
            || heads.is_empty()
                && previous
                    .as_ref()
                    .is_some_and(|revision| revision.anchor != view.head)
        {
            self.store
                .set_empty_selection(previous.as_ref(), &view.head, |anchor| {
                    check_native_anchor(&self.chain, anchor)
                })?;
        }
        if !extends_previous {
            self.retained_scores.clear();
            self.ignored_weak.clear();
            if self.validation_anchor.is_some() {
                self.reorg_epoch = self.reorg_epoch.saturating_add(1);
            }
        }
        let idle_retarget = self
            .warm
            .as_ref()
            .and_then(|(_, facts)| facts.branch())
            .and_then(|branch| branch.frames.front())
            .is_some_and(|frame| {
                view.head.height.saturating_sub(frame.height())
                    >= crate::native::IDLE_RETARGET_BLOCKS
            });
        if keep_warm {
            self.warm.as_mut().unwrap().0 = view.head.clone();
        } else {
            self.warm = None;
        }
        if self.best.take().is_some() || idle_retarget {
            self.ignored_weak.clear();
        }
        self.staged_work.clear();
        self.validated.clear();
        self.validation_anchor = Some(view.head.clone());
        self.pending_heads = heads.into_iter().map(|head| (head.tip, head.tip)).collect();
        if !self.tasks.is_empty() {
            self.acquisition_wake.notify_one();
        }
        self.publish_snapshot()
    }

    fn collection_keep(&self) -> Result<BTreeSet<Key>> {
        let mut keep = BTreeSet::new();
        if let Some(bytes) = self.store.wallet_catalogue()? {
            let registration: WalletCatalogue = decode(&bytes)?;
            keep.insert(Key::new(Kind::Inventory, registration.inventory));
        }
        for task in self.tasks.values() {
            keep.extend(
                task.acquired
                    .lock()
                    .unwrap_or_else(|error| error.into_inner())
                    .iter()
                    .copied(),
            );
        }
        Ok(keep)
    }
}

fn check_native_anchor(chain: &Chain, anchor: &Anchor) -> Result<()> {
    use grin_core::core::hash::Hashed;

    let head = chain
        .head_header()
        .map_err(|error| Error::NativeUnavailable(error.to_string()))?;
    if head.height != anchor.height || crate::native::hash_bytes(head.hash()) != anchor.hash {
        return Err(Error::View);
    }
    Ok(())
}
