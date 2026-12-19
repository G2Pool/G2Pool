mod candidate;
mod ledger;
pub(crate) use ledger::Ledger;
mod payout;
pub use payout::{AccountRow, CouponVerdict, Outcome, PayoutRecord};
mod session;
mod topology;
mod trace;
pub(crate) use session::NativeWinner;
pub use session::{EvaluationProgress, Session};
use trace::{Trace, TraceId, TraceKind};

use crate::{
    codec::*,
    limits::{Budget, Limits},
    native::{self, View, Work},
    objects::{Key, Kind, Source, StoredObject},
    Error, Result,
};
use grin_core::core::{Output, TxKernel};
use imbl::OrdMap;
use std::{
    collections::{BTreeMap, BTreeSet, HashSet},
    sync::{atomic::AtomicBool, Arc},
};

#[derive(Debug, Clone)]
pub struct Financial {
    pub record: PayoutRecord,
    pub coupons: Vec<(Point, Output, TxKernel)>,
}
pub(crate) struct Settlement {
    pub(crate) finder: u64,
    pub(crate) coupons: Vec<(Output, TxKernel)>,
}
impl Settlement {
    pub(crate) fn finder_with_fees(&self, fees: u64) -> Result<u64> {
        self.finder
            .checked_add(fees)
            .ok_or(Error::Invalid("reward overflow"))
    }
}
struct PayoutState {
    financial: Financial,
    trace: Arc<Trace>,
    checked_at: i64,
}
#[derive(Debug)]
pub struct Evaluation {
    pub tip: Id,
    pub anchor: Anchor,
    pub(crate) primary: BTreeSet<Id>,
    pub required: BTreeSet<Key>,
}
struct AccountAllocation {
    work: u128,
    units: u16,
    receipt: Arc<Work>,
    inventory: Arc<CheckedInventory>,
}
impl AccountAllocation {
    fn new(receipt: Arc<Work>, inventory: Arc<CheckedInventory>) -> Self {
        Self {
            work: 0,
            units: 0,
            receipt,
            inventory,
        }
    }
    fn renew(&mut self, receipt: &Arc<Work>, inventory: &Arc<CheckedInventory>) {
        let version = |job: &Job| (job.anchor.height, job.inventory_revision);
        // The first receipt in traversal order wins equal inventory versions.
        if version(receipt.job()) > version(self.receipt.job()) {
            self.receipt = receipt.clone();
            self.inventory = inventory.clone();
        }
    }
}

struct CouponMaterial {
    coupon_id: Id,
    reward_id: Id,
    owner_auth: Sig,
    output: Output,
    kernel: TxKernel,
}
struct CheckedInventory {
    inventory: Inventory,
    trace: Arc<Trace>,
}
#[derive(Clone)]
struct CatalogueScan {
    inventory: Id,
    pages: Arc<[Id]>,
    next: usize,
    commitments: BTreeSet<Point>,
    excesses: BTreeSet<Point>,
}

#[derive(Default, Clone)]
pub(crate) struct Facts {
    topology: Option<Arc<Ledger>>,
    payout: Option<Arc<PayoutState>>,
    loaded: OrdMap<Key, Arc<[u8]>>,
    leaves: OrdMap<Key, Arc<Trace>>,
    coupons: OrdMap<(CouponSlot, Point, u64, Id, u64), CouponVerdict>,
    material: OrdMap<CouponSlot, Arc<CouponMaterial>>,
    finder_rewards: OrdMap<(Id, u64), ()>,
    parent_peaks: OrdMap<(u64, Id), Arc<candidate::AppendParent>>,
    work: OrdMap<Id, Arc<Work>>,
    historical: OrdMap<(u64, Id, Point), bool>,
    output_history: native::OutputHistory,
    targets: OrdMap<Id, Arc<Trace>>,
    completed: OrdMap<Id, Arc<Trace>>,
    catalogues: OrdMap<Id, Arc<CheckedInventory>>,
    coupon_pages: OrdMap<Id, Arc<[(Point, Point)]>>,
    catalogue_scan: Option<CatalogueScan>,
    payload_bytes: usize,
}

fn retain_ord_map<K, V, F>(map: &mut OrdMap<K, V>, mut keep: F)
where
    K: Clone + Ord,
    V: Clone,
    F: FnMut(&K, &V) -> bool,
{
    let removed: Vec<K> = map
        .iter()
        .filter(|(key, value)| !keep(key, value))
        .map(|(key, _)| key.clone())
        .collect();
    for key in removed {
        map.remove(&key);
    }
}

impl Facts {
    pub(crate) fn published_payout(&self, parent: &Parent, view: &View<'_>) -> Option<&Financial> {
        let payout = self.payout.as_ref()?;
        (payout.financial.record.parent == *parent
            && payout.financial.record.anchor == view.head
            && payout.checked_at <= view.now)
            .then_some(&payout.financial)
    }

    pub(crate) fn zero_fee_plan(&self) -> Option<&Financial> {
        self.payout.as_ref().map(|state| &state.financial)
    }
    #[cfg(test)]
    pub(crate) fn zero_fee_payout(&self) -> Option<&PayoutRecord> {
        self.zero_fee_plan().map(|plan| &plan.record)
    }
    pub(crate) fn catalogue_history(
        &self,
        owner: Point,
        profile: &native::Profile,
        height: u64,
    ) -> crate::wallet::CatalogueHistory {
        // A receipt can still pay from its catalogue after that epoch closes to new jobs.
        let finance = profile.finance_low(height)..=height;
        let mut reusable: Option<&Job> = None;
        let mut payable_pages = std::collections::BTreeSet::new();
        for job in self.work.values().map(|work| work.job()) {
            if job.account != owner {
                continue;
            }
            let Some(inventory) = self
                .catalogues
                .get(&job.inventory)
                .map(|catalogue| &catalogue.inventory)
            else {
                continue;
            };
            if inventory.owner != owner
                || !profile.coupon_epoch_valid(inventory.epoch.height, job.anchor.height)
            {
                continue;
            }
            if profile.coupon_epoch_valid(inventory.epoch.height, height)
                && reusable.is_none_or(|best| {
                    (job.anchor.height, job.inventory_revision, job.inventory)
                        > (best.anchor.height, best.inventory_revision, best.inventory)
                })
            {
                reusable = Some(job);
            }
            if finance.contains(&job.anchor.height) {
                payable_pages.extend(inventory.pages);
            }
        }
        crate::wallet::CatalogueHistory {
            reusable: reusable.map(|job| WalletCatalogue {
                pool_id: job.pool_id,
                owner: job.account,
                inventory: job.inventory,
                birth: job.anchor.clone(),
                revision: job.inventory_revision,
            }),
            payable_pages,
        }
    }
    pub(crate) fn work(&self, id: Id) -> Option<&Work> {
        self.work.get(&id).map(Arc::as_ref)
    }
    pub(crate) fn branch(&self) -> Option<&Ledger> {
        self.topology.as_deref()
    }
    pub(crate) fn shared_branch(&self) -> Option<Arc<Ledger>> {
        self.topology.clone()
    }

    pub(crate) fn has_active_tip(&self, low: u64) -> bool {
        self.topology.as_ref().is_some_and(|ledger| {
            ledger
                .frames
                .front()
                .is_some_and(|frame| frame.height() >= low)
        })
    }
    fn object_digest(&self, key: Key) -> Option<Id> {
        match self.leaves.get(&key)?.kind() {
            TraceKind::Object(_, digest) => Some(*digest),
            _ => unreachable!("object trace leaf"),
        }
    }
    pub(crate) fn pins(&self) -> BTreeSet<Key> {
        self.loaded.keys().copied().collect()
    }
    #[cfg(test)]
    pub(crate) fn replay_pins(&self) -> BTreeSet<Key> {
        self.leaves
            .keys()
            .copied()
            .chain(
                self.catalogues
                    .values()
                    .flat_map(|catalogue| catalogue.inventory.page_keys()),
            )
            .collect()
    }
    fn drop_payloads(&mut self, kind: Kind, keep: Option<Key>) {
        let keys: Vec<_> = self
            .loaded
            .range(Key::new(kind, [0; 32])..=Key::new(kind, [u8::MAX; 32]))
            .filter(|(key, _)| Some(**key) != keep)
            .map(|(key, _)| *key)
            .collect();
        for key in keys {
            self.payload_bytes -= self.loaded.remove(&key).expect("loaded payload").len();
        }
    }
    pub(crate) fn retain(&mut self, required: &BTreeSet<Key>, full: &BTreeSet<Id>) {
        retain_ord_map(&mut self.finder_rewards, |&(id, _), _| {
            required.contains(&Key::new(Kind::Finder, id))
        });
        retain_ord_map(&mut self.loaded, |key, _| required.contains(key));
        self.payload_bytes = self.loaded.values().map(|bytes| bytes.len()).sum();
        retain_ord_map(&mut self.leaves, |key, _| required.contains(key));
        retain_ord_map(&mut self.work, |id, _| {
            required.contains(&Key::new(Kind::Core, *id))
        });
        retain_ord_map(&mut self.targets, |id, _| {
            required.contains(&Key::new(Kind::Core, *id))
        });
        retain_ord_map(&mut self.completed, |id, _| full.contains(id));
        retain_ord_map(&mut self.catalogues, |id, _| {
            required.contains(&Key::new(Kind::Inventory, *id))
        });
        if !self.coupon_pages.is_empty() {
            let pages: HashSet<_> = self
                .catalogues
                .values()
                .flat_map(|catalogue| catalogue.inventory.pages)
                .collect();
            retain_ord_map(&mut self.coupon_pages, |id, _| pages.contains(id));
        }
        self.catalogue_scan = None;
        retain_ord_map(&mut self.material, |slot, _| {
            required.contains(&Key::new(Kind::CouponPage, slot.page))
        });
        retain_ord_map(&mut self.coupons, |(slot, ..), _| {
            required.contains(&Key::new(Kind::CouponPage, slot.page))
        });
        let anchors: BTreeSet<_> = self
            .work
            .values()
            .map(|work| (work.job().anchor.height, work.job().anchor.hash))
            .collect();
        retain_ord_map(&mut self.historical, |(height, hash, _), _| {
            anchors.contains(&(*height, *hash))
        });
        retain_ord_map(&mut self.parent_peaks, |anchor, _| anchors.contains(anchor));
    }
}

pub struct Validator<'a, 'v, S: Source> {
    source: &'a S,
    view: &'a View<'v>,
    budget: Budget,
    required: BTreeSet<Key>,
    facts: Facts,
    reuse_plans: bool,
    traces: Vec<Arc<Trace>>,
    acquired: BTreeSet<Key>,
    required_traces: HashSet<TraceId>,
    history: BTreeMap<Id, (usize, usize)>,
    checked_inventory_anchors: BTreeSet<(u64, Id)>,
    payout_inputs: Option<payout::PayoutInputs>,
    missing_uncle_frame: Option<Id>,
}
impl<'a, 'v, S: Source> Validator<'a, 'v, S> {
    pub fn bounded(
        source: &'a S,
        view: &'a View<'v>,
        limits: Limits,
        cancel: Arc<AtomicBool>,
    ) -> Self {
        Self {
            source,
            view,
            budget: Budget::new(limits, cancel),
            required: BTreeSet::new(),
            facts: Facts::default(),
            reuse_plans: false,
            traces: vec![],
            acquired: BTreeSet::new(),
            required_traces: HashSet::new(),
            history: BTreeMap::new(),
            checked_inventory_anchors: BTreeSet::new(),
            payout_inputs: None,
            missing_uncle_frame: None,
        }
    }
    pub(crate) fn seed(&mut self, facts: &Facts) {
        self.facts = facts.clone();
        self.payout_inputs = None;
        self.reuse_plans = true;
    }
    pub(crate) fn dependencies(self) -> Result<BTreeSet<Key>> {
        self.view.check()?;
        self.budget.check()?;
        Ok(self.retention_keys().collect())
    }
    fn retention_keys(&self) -> impl Iterator<Item = Key> + '_ {
        // Stored inventories protect their pages. Keep page dependencies in
        // the validator for replay and budget accounting.
        self.required
            .iter()
            .copied()
            .filter(|key| key.kind != Kind::CouponPage)
    }
    fn read(&mut self, key: Key) -> Result<Arc<[u8]>> {
        let bytes = self.load(key)?;
        self.traces.push(self.facts.leaves[&key].clone());
        Ok(bytes)
    }
    fn load(&mut self, key: Key) -> Result<Arc<[u8]>> {
        self.budget.check()?;
        if let Some(bytes) = self.facts.loaded.get(&key).cloned() {
            self.required.insert(key);
            return Ok(bytes);
        }
        let (bytes, digest) = match self.facts.object_digest(key) {
            Some(digest) => (self.source.read_certified(key, digest)?, digest),
            None => self.source.read_with_digest(key)?,
        };
        self.budget.check()?;
        self.required.insert(key);
        self.facts
            .leaves
            .entry(key)
            .or_insert_with(|| Trace::leaf(key, digest));
        self.facts.payload_bytes = self.facts.payload_bytes.saturating_add(bytes.len());
        self.acquired.insert(key);
        self.facts.loaded.insert(key, bytes.clone());
        Ok(bytes)
    }
    /// Completed certificates own dependencies, not their decoded scratch.
    /// Never compact an interrupted check: its native results and scan cursor
    /// are the resume point for the next quantum.
    fn compact_after_check(&mut self, id: Id) {
        self.facts.drop_payloads(Kind::Transaction, None);
        self.facts.drop_payloads(Kind::Finder, None);
        self.facts.drop_payloads(Kind::RewardAppend, None);
        if self.facts.payload_bytes > 16 * 1024 * 1024 {
            self.facts.drop_payloads(Kind::CouponPage, None);
        }
        // Keep the small intrinsic verdicts. Rechecking rangeproofs for every
        // historical payout would turn a memory repair into repeated crypto.
        if self.facts.material.len() > 256 {
            self.facts.material.clear();
        }
        if self.facts.historical.len() > 32_768 {
            let anchor = self.facts.work[&id].job().anchor.clone();
            retain_ord_map(
                &mut self.facts.historical,
                |(height, hash, _), _| *height == anchor.height && *hash == anchor.hash,
            );
        }
    }
    fn object<T: StoredObject>(&mut self, id: Id) -> Result<T> {
        let bytes = self.read(Key::new(T::KIND, id))?;
        decode(&bytes).map_err(native::candidate_data_error)
    }
    #[cfg(test)]
    pub(crate) fn share_difficulty(&mut self, parent: &Parent, anchor: &Anchor) -> Result<u64> {
        let target = self.view.target(anchor)?.difficulty.to_num();
        self.share_difficulty_at(parent, anchor.height, target)
            .map(|(difficulty, _)| difficulty)
    }
    fn share_difficulty_at(
        &mut self,
        parent: &Parent,
        height: u64,
        target: u64,
    ) -> Result<(u64, native::RetargetEvidence)> {
        let view = self.view;
        let (history, starting_target, evidence) =
            native::authenticated_history(view, parent, height, |id, frame| match frame {
                Some(frame) => self.load_uncle(frame, id, Self::authenticated),
                None => self.authenticated(id),
            })?;
        let difficulty = view.profile.retargeted(
            target,
            height
                .checked_add(1)
                .ok_or(Error::Invalid("height overflow"))?,
            &history,
            u64::from(view.profile.share_target_seconds()),
            starting_target,
        )?;
        Ok((difficulty, evidence))
    }
    fn require_history(
        &mut self,
        parent: &Parent,
        evidence: native::RetargetEvidence,
    ) -> Result<()> {
        let mut primary = evidence.primaries;
        let mut uncles = evidence.uncle_frames;
        let mut cursor = parent.clone();
        let mut visited = Vec::new();
        while let Parent::Receipt(id) = cursor {
            if primary == 0
                || self
                    .history
                    .get(&id)
                    .is_some_and(|&(p, u)| p >= primary && u >= uncles)
            {
                break;
            }
            let work = self.authenticated(id)?;
            if uncles > 0 {
                for uncle in &work.job().uncles.0 {
                    self.load_uncle(&work, *uncle, Self::authenticated)?;
                }
            }
            visited.push((id, primary, uncles));
            primary -= 1;
            uncles = uncles.saturating_sub(1);
            cursor = work.job().parent.clone();
        }
        for (id, primary, uncles) in visited {
            let entry = self.history.entry(id).or_default();
            entry.0 = entry.0.max(primary);
            entry.1 = entry.1.max(uncles);
        }
        Ok(())
    }
    fn coupon(&mut self, slot: CouponSlot) -> Result<Arc<CouponMaterial>> {
        if let Some(material) = self.facts.material.get(&slot).cloned() {
            let trace = self.facts.leaves[&Key::new(Kind::CouponPage, slot.page)].clone();
            self.require(&trace)?;
            return Ok(material);
        }
        let bytes = self.read(Key::new(Kind::CouponPage, slot.page))?;
        let page = CouponPage::encoded_coupons(&bytes).map_err(native::candidate_data_error)?;
        let coupon = page
            .get(slot.index)
            .ok_or(Error::CandidateRejected("coupon page slot"))?;
        let (output, kernel) = native::reward_bytes(coupon.output, coupon.kernel)
            .map_err(native::candidate_data_error)?;
        let (coupon_id, reward_id) = coupon.ids();
        let material = Arc::new(CouponMaterial {
            coupon_id,
            reward_id,
            owner_auth: *coupon.owner_auth,
            output,
            kernel,
        });
        self.facts.material.insert(slot, material.clone());
        Ok(material)
    }
    pub(crate) fn authenticated(&mut self, id: Id) -> Result<Arc<Work>> {
        let key = Key::new(Kind::Core, id);
        if let Some(core) = self.facts.work.get(&id).cloned() {
            if self.required.contains(&key) {
                self.budget.check()?;
            } else {
                self.load(key)?;
            }
            if core.job().timestamp
                > self
                    .view
                    .now
                    .saturating_add(i64::from(self.view.profile.future_seconds()))
            {
                return Err(Error::Future);
            }
            return Ok(core);
        }
        let bytes = self.load(key)?;
        self.budget.check()?;
        let core = self.view.authenticate_core(id, &bytes)?;
        self.facts.work.insert(id, core.clone());
        Ok(core)
    }
    fn work(&mut self, id: Id) -> Result<Arc<Work>> {
        let (core, trace) = self.certify_work(id)?;
        self.traces.push(trace);
        Ok(core)
    }
    fn load_uncle(
        &mut self,
        frame: &Work,
        id: Id,
        load: impl FnOnce(&mut Self, Id) -> Result<Arc<Work>>,
    ) -> Result<Arc<Work>> {
        let result = load(self, id);
        // Certifying an uncle can stop on older ancestry instead.
        if matches!(result, Err(Error::Unavailable(key)) if key == Key::new(Kind::Core, id)) {
            self.missing_uncle_frame = Some(frame.id());
        }
        result
    }
    fn certify_work(&mut self, id: Id) -> Result<(Arc<Work>, Arc<Trace>)> {
        let core = self.authenticated(id)?;
        let trace = if let Some(trace) = self.facts.targets.get(&id).cloned() {
            if self.required_traces.contains(&trace.id()) {
                return Ok((core, trace));
            }
            let TraceKind::Target(_, evidence) = *trace.kind() else {
                unreachable!("assigned target certificate");
            };
            self.require_history(&core.job().parent, evidence)?;
            trace
        } else {
            let (assigned, evidence) = self.share_difficulty_at(
                &core.job().parent,
                core.job().anchor.height,
                core.native_target,
            )?;
            if core.job().difficulty != assigned {
                return Err(Error::CandidateRejected("assigned target"));
            }
            let trace = Trace::target(id, evidence);
            self.facts.targets.insert(id, trace.clone());
            trace
        };
        self.required_traces.insert(trace.id());
        Ok((core, trace))
    }
    fn require(&mut self, trace: &Arc<Trace>) -> Result<()> {
        self.budget.check()?;
        if self.required_traces.contains(&trace.id()) {
            self.traces.push(trace.clone());
            return Ok(());
        }
        let mut stack = vec![(trace, false)];
        while let Some((node, expanded)) = stack.pop() {
            self.budget.check()?;
            let id = node.id();
            if self.required_traces.contains(&id) {
                continue;
            }
            match node.kind() {
                TraceKind::All(children) if !expanded => {
                    stack.push((node, true));
                    stack.extend(children.iter().map(|child| (child, false)));
                    continue;
                }
                TraceKind::All(_) => {}
                TraceKind::Target(id, _) => {
                    self.certify_work(*id)?;
                }
                TraceKind::History(id, evidence) => {
                    self.require_history(&Parent::Receipt(*id), *evidence)?;
                }
                TraceKind::Object(key, _) if key.kind == Kind::Core => {
                    self.authenticated(key.id)?;
                }
                TraceKind::Object(key, digest) => {
                    if !self.required.contains(key) {
                        if !self.facts.loaded.contains_key(key) {
                            self.source.check_certified(*key, *digest)?;
                            self.acquired.insert(*key);
                        }
                        self.budget.check()?;
                        self.required.insert(*key);
                    }
                }
            }
            self.required_traces.insert(id);
        }
        self.traces.push(trace.clone());
        Ok(())
    }
    #[cfg(test)]
    pub fn evaluate(self, tip: Id) -> Result<Evaluation> {
        self.evaluate_with_facts(tip)
            .map(|(evaluation, _)| evaluation)
    }
    #[cfg(test)]
    pub(crate) fn evaluate_with_facts(mut self, tip: Id) -> Result<(Evaluation, Facts)> {
        let result = self.evaluate_candidate(tip)?;
        Ok((result, self.facts))
    }
    pub(crate) fn check_budget(&self) -> Result<()> {
        self.budget.check()
    }
    fn reset_dependencies(&mut self) {
        self.required.clear();
        self.required_traces.clear();
        self.history.clear();
        self.traces.clear();
        self.payout_inputs = None;
    }
    /// Prepare a single included receipt. The including branch supplies its
    /// primary spine. The uncle still needs its assigned target, placement
    /// support, historical payout, and assembled native candidate.
    pub(crate) fn uncle_dependencies(
        &mut self,
        id: Id,
        eligible: impl FnOnce(&Job) -> bool,
    ) -> Result<Option<BTreeSet<Key>>> {
        self.reset_dependencies();
        if !eligible(self.authenticated(id)?.job()) {
            return Ok(None);
        }
        self.full_check(id)?;
        self.compact_after_check(id);
        self.view.check()?;
        self.budget.check()?;
        let required = self.retention_keys().collect();
        self.required.clear();
        Ok(Some(required))
    }
    #[cfg(test)]
    pub(crate) fn evaluate_candidate(&mut self, tip: Id) -> Result<Evaluation> {
        self.reset_dependencies();
        let mut session = Session::new(tip, self.view.head.clone(), self.view.profile.pool_id);
        loop {
            if let Some(result) = session.advance(self, usize::MAX)? {
                // The returned result now owns this closure. Do not keep a
                // duplicate set alive beside externally retained results.
                self.required.clear();
                return Ok(result);
            }
        }
    }
}

#[cfg(test)]
#[path = "mod_tests.rs"]
mod tests;
