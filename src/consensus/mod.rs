mod candidate;
mod ledger;
pub(crate) use ledger::Ledger;
mod payout;
pub use payout::{AccountRow, CouponVerdict, Outcome, PayoutRecord};
mod session;
mod topology;
pub(crate) use session::NativeWinner;
pub use session::{EvaluationProgress, Session};
pub(crate) use topology::authenticated_history;
use topology::RetargetEvidence;

use crate::{
    codec::*,
    limits::{Budget, Limits},
    native::{self, View, Work},
    objects::{Key, Kind, Source, StoredObject},
    Error, Result,
};
use grin_core::core::{Output, TxKernel};
use std::{
    collections::{BTreeMap, BTreeSet, HashMap, HashSet, VecDeque},
    sync::{atomic::AtomicBool, Arc},
};

#[derive(Debug, Clone)]
pub struct Financial {
    pub record: Arc<PayoutRecord>,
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
    keys: BTreeSet<Key>,
    retarget: RetargetEvidence,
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
    inventory: Arc<Inventory>,
}
impl AccountAllocation {
    fn new(receipt: Arc<Work>, inventory: Arc<Inventory>) -> Self {
        Self {
            work: 0,
            units: 0,
            receipt,
            inventory,
        }
    }
    fn renew(&mut self, receipt: &Arc<Work>, inventory: &Arc<Inventory>) {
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
#[derive(Clone)]
struct AuthenticatedWork {
    work: Arc<Work>,
    digest: Id,
}

#[derive(Default, Clone)]
pub(crate) struct Facts {
    topology: Option<Arc<Ledger>>,
    payout: Option<Arc<PayoutState>>,
    coupons: BTreeMap<(CouponSlot, Point, u64, Id, u64), CouponVerdict>,
    material: BTreeMap<CouponSlot, Arc<CouponMaterial>>,
    finder_rewards: HashSet<(Id, u64)>,
    parent_peaks: HashMap<(u64, Id), Arc<candidate::AppendParent>>,
    work: HashMap<Id, AuthenticatedWork>,
    historical: HashMap<(u64, Id, Point), bool>,
    targets: HashMap<Id, RetargetEvidence>,
    completed: HashMap<Id, Arc<BTreeSet<Key>>>,
    catalogues: HashMap<Id, Arc<Inventory>>,
    coupon_pages: HashMap<Id, Arc<[(Point, Point)]>>,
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
        for job in self.work.values().map(|core| core.work.job()) {
            if job.account != owner {
                continue;
            }
            let Some(inventory) = self.catalogues.get(&job.inventory) else {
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
        self.work.get(&id).map(|core| core.work.as_ref())
    }
    pub(crate) fn insert_work(&mut self, id: Id, work: Arc<Work>, digest: Id) {
        self.work
            .entry(id)
            .or_insert(AuthenticatedWork { work, digest });
    }
    pub(crate) fn branch(&self) -> Option<&Arc<Ledger>> {
        self.topology.as_ref()
    }

    pub(crate) fn has_active_tip(&self, low: u64) -> bool {
        self.topology.as_ref().is_some_and(|ledger| {
            ledger
                .frames
                .front()
                .is_some_and(|frame| frame.height() >= low)
        })
    }
    pub(crate) fn pins(&self) -> BTreeSet<Key> {
        self.work
            .keys()
            .map(|&id| Key::new(Kind::Core, id))
            .chain(
                self.catalogues
                    .keys()
                    .map(|&id| Key::new(Kind::Inventory, id)),
            )
            .chain(
                self.coupon_pages
                    .keys()
                    .map(|&id| Key::new(Kind::CouponPage, id)),
            )
            .chain(
                self.completed
                    .values()
                    .flat_map(|keys| keys.iter().copied()),
            )
            .chain(
                self.payout
                    .iter()
                    .flat_map(|payout| payout.keys.iter().copied()),
            )
            .collect()
    }
    pub(crate) fn retain(&mut self, required: &BTreeSet<Key>, full: &BTreeSet<Id>) {
        self.finder_rewards
            .retain(|&(id, _)| required.contains(&Key::new(Kind::Finder, id)));
        self.work
            .retain(|id, _| required.contains(&Key::new(Kind::Core, *id)));
        self.targets
            .retain(|id, _| required.contains(&Key::new(Kind::Core, *id)));
        self.completed.retain(|id, _| full.contains(id));
        self.catalogues
            .retain(|id, _| required.contains(&Key::new(Kind::Inventory, *id)));
        if !self.coupon_pages.is_empty() {
            let pages: HashSet<_> = self
                .catalogues
                .values()
                .flat_map(|catalogue| catalogue.pages)
                .collect();
            self.coupon_pages.retain(|id, _| pages.contains(id));
        }
        self.material
            .retain(|slot, _| required.contains(&Key::new(Kind::CouponPage, slot.page)));
        self.coupons
            .retain(|(slot, ..), _| required.contains(&Key::new(Kind::CouponPage, slot.page)));
        let anchors: BTreeSet<_> = self
            .work
            .values()
            .map(|core| (core.work.job().anchor.height, core.work.job().anchor.hash))
            .collect();
        self.historical
            .retain(|(height, hash, _), _| anchors.contains(&(*height, *hash)));
        self.parent_peaks
            .retain(|anchor, _| anchors.contains(anchor));
    }
}

#[derive(Default)]
pub struct EvalState {
    facts: Facts,
    required: BTreeSet<Key>,
    budget: Option<Budget>,
    acquired: BTreeSet<Key>,
    missing_uncle_frame: Option<Id>,
}
impl EvalState {
    fn budget(&self) -> &Budget {
        self.budget.as_ref().expect("evaluation budget")
    }
}

pub struct Validator<'a, 'v, S: Source> {
    source: &'a S,
    view: &'a View<'v>,
    state: &'a mut EvalState,
    reuse_plans: bool,
    // Presence and retarget coverage are valid for this source snapshot.
    present: HashSet<Key>,
    history: HashMap<Id, (usize, usize)>,
    // Keys used by the current check. Retarget ancestry is replayed from evidence.
    keys: BTreeSet<Key>,
}
impl<'a, 'v, S: Source> Validator<'a, 'v, S> {
    pub fn bounded(
        source: &'a S,
        view: &'a View<'v>,
        limits: Limits,
        cancel: Arc<AtomicBool>,
        state: &'a mut EvalState,
    ) -> Self {
        state.budget = Some(Budget::new(limits, cancel));
        Self {
            source,
            view,
            state,
            reuse_plans: false,
            present: HashSet::new(),
            history: HashMap::new(),
            keys: BTreeSet::new(),
        }
    }
    pub(crate) fn seed(&mut self, facts: &Facts) {
        self.state.facts = facts.clone();
        self.reuse_plans = true;
    }
    pub(crate) fn dependencies(self) -> Result<BTreeSet<Key>> {
        self.view.check()?;
        self.state.budget().check()?;
        Ok(self.retention_keys().collect())
    }
    fn retention_keys(&self) -> impl Iterator<Item = Key> + '_ {
        // Stored inventories protect their pages. Keep page dependencies in
        // the validator for replay and budget accounting.
        self.state
            .required
            .iter()
            .copied()
            .filter(|key| key.kind != Kind::CouponPage)
    }
    fn read(&mut self, key: Key) -> Result<Arc<[u8]>> {
        self.state.budget().check()?;
        let bytes = if key.kind == Kind::Core {
            let (bytes, digest) = self.source.read_with_digest(key)?;
            if self
                .state
                .facts
                .work
                .get(&key.id)
                .is_some_and(|core| core.digest != digest)
            {
                return Err(Error::Invalid("stored object digest"));
            }
            bytes
        } else {
            self.source.read(key)?
        };
        self.record_present(key)?;
        self.keys.insert(key);
        Ok(bytes)
    }

    fn record_present(&mut self, key: Key) -> Result<()> {
        self.state.budget().check()?;
        self.present.insert(key);
        self.state.required.insert(key);
        self.state.acquired.insert(key);
        Ok(())
    }

    fn require_present(&mut self, key: Key, expected_digest: Option<Id>) -> Result<()> {
        self.state.budget().check()?;
        if self.present.contains(&key) {
            self.state.required.insert(key);
        } else {
            self.source.check_present(key, expected_digest)?;
            self.record_present(key)?;
        }
        Ok(())
    }

    fn require_key(&mut self, key: Key) -> Result<()> {
        if key.kind == Kind::Core {
            self.work(key.id)?;
        } else {
            self.require_present(key, None)?;
            self.keys.insert(key);
        }
        Ok(())
    }

    fn require_keys(&mut self, keys: &BTreeSet<Key>) -> Result<()> {
        for &key in keys {
            self.require_key(key)?;
        }
        Ok(())
    }

    /// Bound decoded scratch while keeping reusable validation certificates.
    fn compact_after_check(&mut self, id: Id) {
        // Keep the small intrinsic verdicts. Rechecking rangeproofs for every
        // historical payout would turn a memory repair into repeated crypto.
        if self.state.facts.material.len() > 256 {
            self.state.facts.material.clear();
        }
        if self.state.facts.historical.len() > 32_768 {
            let anchor = self.state.facts.work[&id].work.job().anchor.clone();
            self.state
                .facts
                .historical
                .retain(|(height, hash, _), _| *height == anchor.height && *hash == anchor.hash);
        }
    }
    fn object<T: StoredObject>(&mut self, id: Id) -> Result<T> {
        let bytes = self.read(Key::new(T::KIND, id))?;
        decode(&bytes).map_err(native::candidate_data_error)
    }
    fn share_difficulty_at(
        &mut self,
        parent: &Parent,
        height: u64,
        target: u64,
    ) -> Result<(u64, RetargetEvidence)> {
        let view = self.view;
        let (history, starting_target, evidence) =
            authenticated_history(&view.profile, parent, height, |id, frame| match frame {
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
    fn require_history(&mut self, parent: &Parent, evidence: RetargetEvidence) -> Result<()> {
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
        let key = Key::new(Kind::CouponPage, slot.page);
        if let Some(material) = self.state.facts.material.get(&slot).cloned() {
            self.require_key(key)?;
            return Ok(material);
        }
        let bytes = self.read(key)?;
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
        self.state.facts.material.insert(slot, material.clone());
        Ok(material)
    }
    pub(crate) fn authenticated(&mut self, id: Id) -> Result<Arc<Work>> {
        let key = Key::new(Kind::Core, id);
        if let Some(core) = self.state.facts.work.get(&id).cloned() {
            self.require_present(key, Some(core.digest))?;
            if core.work.job().timestamp
                > self
                    .view
                    .now
                    .saturating_add(i64::from(self.view.profile.future_seconds()))
            {
                return Err(Error::Future);
            }
            return Ok(core.work);
        }
        self.state.budget().check()?;
        let (bytes, digest) = self.source.read_with_digest(key)?;
        self.record_present(key)?;
        let work = Arc::new(Work::verify_keyed(&bytes, id, self.view)?);
        self.state.facts.work.insert(
            id,
            AuthenticatedWork {
                work: work.clone(),
                digest,
            },
        );
        Ok(work)
    }

    fn work(&mut self, id: Id) -> Result<Arc<Work>> {
        let core = self.authenticated(id)?;
        if let Some(evidence) = self.state.facts.targets.get(&id).copied() {
            self.require_history(&core.job().parent, evidence)?;
        } else {
            let (assigned, evidence) = self.share_difficulty_at(
                &core.job().parent,
                core.job().anchor.height,
                core.native_target,
            )?;
            if core.job().difficulty != assigned {
                return Err(Error::CandidateRejected("assigned target"));
            }
            self.state.facts.targets.insert(id, evidence);
        }
        self.keys.insert(Key::new(Kind::Core, id));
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
            self.state.missing_uncle_frame = Some(frame.id());
        }
        result
    }
    pub(crate) fn check_budget(&self) -> Result<()> {
        self.state.budget().check()
    }
    fn reset_dependencies(&mut self) {
        self.state.required.clear();
        self.present.clear();
        self.history.clear();
        self.keys.clear();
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
        self.state.budget().check()?;
        let required = self.retention_keys().collect();
        self.state.required.clear();
        Ok(Some(required))
    }
}

#[cfg(test)]
#[path = "mod_tests.rs"]
mod tests;
