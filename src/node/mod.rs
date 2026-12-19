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
};

#[derive(Clone, Default)]
pub(crate) struct Published {
    pub revision: Option<Revision>,
    pub validation_anchor: Option<Anchor>,
    pub heads: Vec<Id>,
    pub recovering: bool,
    pub payout_estimate: Option<crate::status::payout::Estimate>,
    pub wallet_catalogue_history: Option<(Point, Arc<crate::wallet::CatalogueHistory>)>,
    pub continuation: Option<Continuation>,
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

#[derive(Clone)]
pub(crate) struct Continuation {
    branch: Arc<Ledger>,
    window: usize,
    low: u64,
}

impl Continuation {
    pub(crate) fn keys(&self, parents: &[Id]) -> Vec<Key> {
        self.branch
            .continuation(
                parents,
                crate::network::CONTINUATION_CORES,
                self.window,
                self.low,
            )
            .map(|id| Key::new(Kind::Core, id))
            .collect()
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
    pub(crate) transport: Option<crate::network::transport::Handle>,
    pub(crate) downloads: Arc<Mutex<crate::network::download::Downloads>>,
    pub profile: Profile,
    pub store: Store,
    pub limits: Limits,
    pub cancel: Arc<AtomicBool>,
    pub(crate) peer_work: crate::limits::PeerWork,
    pub(crate) critical: Arc<Mutex<()>>,
    pub(crate) native_submissions: Option<std::sync::mpsc::SyncSender<grin_core::core::Block>>,
    best: Option<Id>,
    validated: BTreeSet<Id>,
    retained_scores: BTreeMap<Id, ForkScore>,
    tasks: BTreeMap<Id, Task>,
    warm: Option<(Anchor, Facts)>,
    staged_cores: Option<Arc<crate::native::VerifiedCores>>,
    pub(crate) candidate_checks: Arc<crate::native::CandidateChecks>,
    validation_anchor: Option<Anchor>,
    pending_heads: VecDeque<(Id, Id)>,
}
type ForkRank = (u128, Reverse<Id>);
/// Assigned work by Grin anchor, from a completed evaluation on this chain.
struct ForkScore {
    tip: Id,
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
            checked_height: height,
            checked_at,
            low,
            work,
            incomplete_at,
        })
    }

    fn at(&self, low: u64) -> Option<(ForkRank, bool)> {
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
            (work, Reverse(self.tip)),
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
            (true, false) if right > left => false,
            _ => branch.common_primary(other_branch).is_some_and(|(i, j)| {
                let left = (branch.anchored_suffix_work(i, low), left.1);
                let right = (other_branch.anchored_suffix_work(j, low), right.1);
                left > right
            }),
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
            transport: None,
            downloads: Arc::new(Mutex::new(crate::network::download::Downloads::default())),
            chain,
            native_sync,
            profile,
            store,
            limits,
            cancel: Arc::new(AtomicBool::new(false)),
            peer_work: crate::limits::PeerWork::new(),
            critical: Arc::new(Mutex::new(())),
            native_submissions: None,
            best: None,
            validated: BTreeSet::new(),
            retained_scores: BTreeMap::new(),
            tasks: BTreeMap::new(),
            warm: None,
            staged_cores: None,
            candidate_checks: Arc::default(),
            validation_anchor: None,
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
        let continuation = revision.as_ref().and_then(|revision| {
            let tip = revision.tip.filter(|tip| Some(*tip) == self.best)?;
            let branch = self.verified_facts(&revision.anchor)?.shared_branch()?;
            (branch.frames.front()?.id() == tip).then(|| Continuation {
                branch,
                window: self.profile.receipt_window(),
                low: self.profile.finance_low(revision.anchor.height),
            })
        });
        let account = self.store.wallet_account()?;
        let payout_estimate = match (revision.as_ref(), self.warm.as_ref(), self.best, account) {
            (Some(revision), Some((anchor, facts)), Some(tip), Some(account))
                if revision.tip == Some(tip) && *anchor == revision.anchor =>
            {
                facts
                    .zero_fee_plan()
                    .filter(|plan| {
                        plan.record.anchor == revision.anchor
                            && plan.record.parent == Parent::Receipt(tip)
                    })
                    .map(|plan| crate::status::payout::Estimate::from_plan(plan, account))
            }
            _ => None,
        };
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
        if let Some(frame) = continuation
            .as_ref()
            .and_then(|continuation| continuation.branch.frames.front())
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
            payout_estimate,
            wallet_catalogue_history,
            continuation,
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
            .map(|view| view.with_candidate_checks(self.candidate_checks.clone()))
    }
    pub fn revision(&self) -> Result<Revision> {
        self.store.revision()?.ok_or(Error::View)
    }
    pub(crate) fn selected_tip(&self) -> Option<Id> {
        self.best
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
            (Some((rank, true)), Some((proven, _))) if rank < proven => {
                // Positive work in the scoring window proves the tip is still
                // within the finance window. Check older tips from storage.
                rank.0 > 0
                    || self
                        .store
                        .read(Key::new(Kind::Core, tip))
                        .and_then(|bytes| decode::<Core>(&bytes))
                        .is_ok_and(|core| {
                            core.job.anchor.height >= self.profile.finance_low(anchor.height)
                        })
            }
            _ => false,
        }
    }

    fn knows_retained_head(&self, tip: Id) -> bool {
        self.validated.contains(&tip) || self.defers_head(tip)
    }

    pub(crate) fn knows_head(&self, tip: Id) -> bool {
        self.knows_retained_head(tip)
            || self.best.is_some()
                && self.warm.as_ref().is_some_and(|(_, facts)| {
                    facts.branch().is_some_and(|branch| branch.contains(&tip))
                })
    }

    fn can_continue_from(&self, parent: Id) -> bool {
        self.knows_retained_head(parent)
            || self.warm.as_ref().is_some_and(|(_, facts)| {
                facts
                    .branch()
                    .is_some_and(|branch| branch.contains_ancestor(&parent))
            })
    }

    pub(crate) fn continuation_parents(&self, selected: Id) -> Vec<Id> {
        const RECENT_PARENTS: usize = 8;
        let mut seen = BTreeSet::new();
        let mut parents = Vec::new();
        let mut add = |id| {
            if seen.insert(id) && parents.len() < crate::network::CONTINUATION_PARENTS {
                parents.push(id);
            }
        };
        add(selected);
        self.validated.iter().copied().for_each(&mut add);
        self.retained_scores
            .keys()
            .copied()
            .filter(|&tip| self.defers_head(tip))
            .for_each(&mut add);
        if let Some(branch) = self.warm.as_ref().and_then(|(_, facts)| facts.branch()) {
            for frame in branch.frames.iter().take(RECENT_PARENTS) {
                add(frame.id());
            }
            let mut index = RECENT_PARENTS;
            while let Some(frame) = branch.frames.get(index) {
                add(frame.id());
                index *= 2;
            }
            if let Some(frame) = branch.frames.back() {
                add(frame.id());
            }
            if let Some(boundary) = branch.boundary {
                add(boundary);
            }
        }
        parents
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
        let incumbent_branch = self
            .verified_facts(anchor)
            .and_then(Facts::branch)
            .filter(|branch| {
                branch
                    .frames
                    .front()
                    .is_some_and(|frame| frame.id() == best)
            })
            .ok_or(Error::View)?;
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
                    && ((choose && result.primary.contains(&head.tip))
                        || Some(head.tip) == origin))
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
                        Some((rank, true)) if rank < proven => Some(rank),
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
        }
        if keep_warm {
            self.warm.as_mut().unwrap().0 = view.head.clone();
        } else {
            self.warm = None;
        }
        self.best = None;
        self.validated.clear();
        self.validation_anchor = Some(view.head.clone());
        self.pending_heads = heads.into_iter().map(|head| (head.tip, head.tip)).collect();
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
