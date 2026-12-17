use super::*;

pub(crate) struct NativeWinner {
    pub block: grin_core::core::Block,
    pub objects: Vec<crate::storage::Object>,
    pub pins: BTreeSet<Key>,
}

pub enum EvaluationProgress {
    Known,
    Pending,
    Missing(Key),
    Ready(Box<Evaluation>),
}

pub struct Session {
    tip: Id,
    anchor: Anchor,
    pool_id: Id,
    cursor: Option<Id>,
    ranked: bool,
    ledger: Ledger,
    reuse_index: Option<usize>,
    incremental: bool,
    full: BTreeSet<Id>,
    primary: BTreeSet<Id>,
    pending: std::collections::VecDeque<Id>,
    facts: Facts,
    required: BTreeSet<Key>,
    budget: Option<Budget>,
    acquired: BTreeSet<Key>,
    required_traces: HashSet<TraceId>,
    history: BTreeMap<Id, (usize, usize)>,
    payout_inputs: Option<payout::PayoutInputs>,
    progress: u64,
    native_winner: Option<NativeWinner>,
    missing_uncle_frame: Option<Id>,
}
impl Session {
    pub fn new(tip: Id, anchor: Anchor, pool_id: Id) -> Self {
        Self {
            tip,
            ledger: Ledger::default(),
            anchor,
            pool_id,
            cursor: Some(tip),
            ranked: false,
            reuse_index: None,
            incremental: false,
            full: BTreeSet::new(),
            primary: BTreeSet::new(),
            pending: std::collections::VecDeque::new(),
            facts: Facts::default(),
            required: BTreeSet::new(),
            budget: None,
            acquired: BTreeSet::new(),
            required_traces: HashSet::new(),
            history: BTreeMap::new(),
            payout_inputs: None,
            progress: 0,
            native_winner: None,
            missing_uncle_frame: None,
        }
    }
    pub(crate) fn seed(&mut self, facts: &Facts) {
        self.acquired.extend(facts.pins());
        self.facts = facts.clone();
        self.facts.catalogue_scan = None;
        self.payout_inputs = None;
        if !self.ranked {
            self.incremental = facts.topology.is_some();
        }
    }
    pub(crate) fn rebase(&mut self, view: &View<'_>) -> Result<()> {
        if self.anchor == view.head {
            return Ok(());
        }
        if view.extends(&self.anchor)? {
            // An interrupted historical payout is still anchored to the
            // same block. Its reuse check includes the anchor and timestamp.
            if self.ranked {
                let window = view.profile.receipt_window();
                let ledger = Arc::make_mut(self.facts.topology.as_mut().expect("ranked topology"));
                ledger.trim_for_score(
                    window,
                    view.profile.work_low(view.head.height),
                    view.profile.score_receipt_limit(),
                );
                self.full = ledger.full(window, view.profile.finance_low(view.head.height));
                self.pending.retain(|id| self.full.contains(id));
            }
        } else {
            self.payout_inputs = None;
            self.budget = None;
            let loaded = std::mem::take(&mut self.facts.loaded);
            let leaves = std::mem::take(&mut self.facts.leaves);
            let payload_bytes = self.facts.payload_bytes;
            self.facts = Facts {
                loaded,
                leaves,
                payload_bytes,
                ..Facts::default()
            };
            self.cursor = Some(self.tip);
            self.ranked = false;
            self.ledger = Ledger::default();
            self.reuse_index = None;
            self.incremental = false;
            self.full.clear();
            self.primary.clear();
            self.pending.clear();
            self.required.clear();
            self.required_traces.clear();
            self.history.clear();
        }
        self.anchor = view.head.clone();
        Ok(())
    }
    pub(crate) fn facts(&self) -> Facts {
        self.facts.clone()
    }
    pub(crate) fn ranked_facts(&self, anchor: &Anchor) -> Option<&Facts> {
        (self.ranked && &self.anchor == anchor && self.native_winner.is_none()).then_some(&self.facts)
    }
    pub(crate) fn unseeded_cursor(&self, anchor: &Anchor) -> Option<Id> {
        (!self.incremental && &self.anchor == anchor && self.acquiring_lineage())
            .then_some(self.cursor)
            .flatten()
    }
    pub(crate) fn restart_with_seed(&mut self, mut seeded: Self) {
        // Keep the acquisition's budget and progress when restarting from
        // a verified prefix.
        seeded.budget = self.budget.take();
        seeded.progress = self.progress;
        *self = seeded;
    }
    pub(crate) fn tip_anchor(&self) -> Option<&Anchor> {
        self.facts.work(self.tip).map(|work| &work.job().anchor)
    }
    pub(crate) fn tip_has_assigned_target(&self) -> bool {
        self.facts.targets.contains_key(&self.tip)
    }
    pub(crate) fn acquiring_lineage(&self) -> bool {
        !self.ranked && self.tip_anchor().is_some() && self.missing_uncle_frame.is_none()
    }
    pub(crate) fn lineage_prerequisites<'a>(
        &'a self,
        profile: &native::Profile,
        batch: &'a native::VerifiedCores,
    ) -> impl Iterator<Item = Key> + 'a {
        let low = profile.finance_low(self.anchor.height);
        batch
            .ids()
            .filter_map(|id| self.facts.work(id))
            .filter(move |work| work.job().anchor.height >= low)
            .flat_map(|work| {
                let job = work.job();
                [
                    Key::new(Kind::Inventory, job.inventory),
                    Key::new(Kind::Finder, job.finder_reward),
                    Key::new(Kind::RewardAppend, job.reward_append),
                ]
            })
    }
    pub(crate) fn related_dependencies(
        &self,
        missing: Key,
        jobs: usize,
    ) -> impl Iterator<Item = Key> + '_ {
        let uncles = self
            .missing_uncle_frame
            .and_then(|frame| self.facts.work(frame))
            .map(|work| &work.job().uncles.0)
            .filter(|ids| missing.kind == Kind::Core && ids.contains(&missing.id));
        let pages = self
            .facts
            .catalogue_scan
            .as_ref()
            .and_then(|scan| scan.pages.get(scan.next..))
            .filter(|pages| missing.kind == Kind::CouponPage && pages.first() == Some(&missing.id));
        uncles
            .into_iter()
            .flatten()
            .map(|&id| Key::new(Kind::Core, id))
            .chain(
                pages
                    .into_iter()
                    .flatten()
                    .map(|&id| Key::new(Kind::CouponPage, id)),
            )
            .chain(self.body_dependencies(missing, jobs).into_iter().flatten())
    }
    pub(crate) fn catalogue_lookahead<'a>(
        &'a self,
        source: &'a impl Source,
        limit: usize,
    ) -> impl Iterator<Item = Key> + 'a {
        let payout = self
            .payout_inputs
            .iter()
            .flat_map(|inputs| inputs.unchecked_entries())
            .map(|(work, _, _)| work.job());
        let bodies = self
            .body_checks()
            .filter_map(|id| self.facts.work(id).map(Work::job));
        let mut inventories = BTreeSet::new();
        // The active payout can need catalogues outside the body replay
        // window. Count distinct, unchecked inventories against the limit.
        payout
            .chain(bodies)
            .filter(move |job| {
                !self.facts.catalogues.contains_key(&job.inventory)
                    && inventories.insert(job.inventory)
            })
            .take(limit)
            .flat_map(move |job| {
                let key = Key::new(Kind::Inventory, job.inventory);
                match source
                    .read(key)
                    .and_then(|bytes| decode::<Inventory>(&bytes))
                {
                    Ok(inv)
                        if inv.owner == job.account && inv.epoch.height <= job.anchor.height =>
                    {
                        inv.page_keys().collect()
                    }
                    Err(Error::Unavailable(_)) => vec![key],
                    _ => Vec::new(),
                }
            })
    }
    pub(crate) fn reward_append_lookahead(&self, missing: Key) -> impl Iterator<Item = Key> + '_ {
        let proofs = self
            .body_checks()
            .filter_map(|id| self.facts.work(id))
            .map(|work| Key::new(Kind::RewardAppend, work.job().reward_append));
        (missing.kind == Kind::RewardAppend && proofs.clone().next() == Some(missing))
            .then_some(proofs)
            .into_iter()
            .flatten()
    }
    fn body_dependencies(
        &self,
        missing: Key,
        jobs: usize,
    ) -> Option<impl Iterator<Item = Key> + '_> {
        let keys = |id| {
            let job = self.facts.work(id)?.job();
            Some([
                Key::new(Kind::Inventory, job.inventory),
                Key::new(Kind::Finder, job.finder_reward),
                Key::new(Kind::RewardAppend, job.reward_append),
            ])
        };
        let checks = self.body_checks();
        let active = keys(checks.clone().next()?)?;
        let batch_jobs = match (active.contains(&missing), missing.kind) {
            // A reward can recur across many jobs. The request builder caps
            // the distinct absent keys after skipping stored and repeated ones.
            (true, Kind::Finder) => self.pending.len() + 1,
            (true, _) => jobs,
            // The active candidate still needs its finder reward after the
            // catalogue scan. A later body request can look farther ahead.
            (false, Kind::Inventory | Kind::CouponPage) => jobs.min(1),
            _ => return None,
        };
        let checks = checks.take(batch_jobs).filter_map(keys);
        let append = matches!(missing.kind, Kind::Finder | Kind::RewardAppend);
        Some(
            checks
                .clone()
                .flat_map(|[inventory, finder, _]| [inventory, finder])
                .chain(
                    append
                        .then(|| checks.map(|[_, _, proof]| proof))
                        .into_iter()
                        .flatten(),
                ),
        )
    }
    fn body_checks(&self) -> impl Iterator<Item = Id> + Clone + '_ {
        self.cursor
            .filter(|&id| !self.ranked && Self::urgent_native(&self.facts, id, &self.anchor))
            .into_iter()
            .chain(self.pending.iter().copied())
    }
    fn urgent_native(facts: &Facts, id: Id, anchor: &Anchor) -> bool {
        !facts.completed.contains_key(&id)
            && facts
                .work(id)
                .is_some_and(|work| &work.job().anchor == anchor && work.meets_native_target())
    }
    pub(crate) fn acquired(&mut self) -> BTreeSet<Key> {
        std::mem::take(&mut self.acquired)
    }
    pub(crate) fn progress(&self) -> u64 {
        self.progress
    }
    pub(crate) fn native_winner(&self) -> Option<&NativeWinner> {
        self.native_winner.as_ref()
    }
    pub(crate) fn clear_native_winner(&mut self) {
        self.native_winner = None;
    }
    pub fn poll<S: Source>(
        &mut self,
        source: &S,
        view: &View<'_>,
        limits: Limits,
        cancel: Arc<AtomicBool>,
        quantum: usize,
    ) -> Result<EvaluationProgress> {
        if self.native_winner.is_some() {
            return Ok(EvaluationProgress::Pending);
        }
        if view.profile.pool_id != self.pool_id {
            return Err(Error::View);
        }
        self.rebase(view)?;
        let budget = self
            .budget
            .take()
            .unwrap_or_else(|| Budget::new(limits, cancel));
        let mut validator = Validator {
            source,
            view,
            budget,
            required: std::mem::take(&mut self.required),
            facts: std::mem::take(&mut self.facts),
            reuse_plans: self.incremental,
            traces: vec![],
            acquired: BTreeSet::new(),
            required_traces: std::mem::take(&mut self.required_traces),
            history: std::mem::take(&mut self.history),
            checked_inventory_anchors: BTreeSet::new(),
            payout_inputs: self.payout_inputs.take(),
            missing_uncle_frame: None,
        };
        validator.budget.resume();
        let position = |session: &Self| {
            (
                session.cursor,
                session.ranked,
                session.reuse_index,
                session.pending.len(),
            )
        };
        // A turn can spend time re-reading evicted data without advancing
        // the acquisition.
        let coverage = |validator: &Validator<'_, '_, S>| {
            [
                validator.required.len(),
                validator.facts.work.len(),
                validator.facts.catalogues.len(),
                validator.facts.coupon_pages.len(),
                validator
                    .facts
                    .catalogue_scan
                    .as_ref()
                    .map_or(0, |scan| scan.next),
                validator.facts.historical.len(),
                validator
                    .payout_inputs
                    .as_ref()
                    .map_or(0, payout::PayoutInputs::checked_inventories),
            ]
        };
        let before = position(self);
        let checked = coverage(&validator);
        let outcome = self.advance(&mut validator, quantum.max(1));
        if position(self) != before
            || coverage(&validator)
                .into_iter()
                .zip(checked)
                .any(|(after, before)| after > before)
        {
            self.progress = self.progress.saturating_add(1);
        }
        self.budget = Some(validator.budget);
        self.required = validator.required;
        self.facts = validator.facts;
        self.acquired.extend(validator.acquired);
        self.required_traces = validator.required_traces;
        self.history = validator.history;
        self.payout_inputs = validator.payout_inputs;
        self.missing_uncle_frame = validator.missing_uncle_frame;
        match outcome {
            Ok(Some(result)) => Ok(EvaluationProgress::Ready(Box::new(result))),
            Ok(None) => Ok(EvaluationProgress::Pending),
            Err(Error::Unavailable(key)) => Ok(EvaluationProgress::Missing(key)),
            Err(Error::EvaluationTime) => Ok(EvaluationProgress::Pending),
            Err(error) => Err(error),
        }
    }
    fn finish_ranking(&mut self, facts: &mut Facts, profile: &native::Profile) {
        let window = profile.receipt_window();
        self.ledger.trim_for_score(
            window,
            profile.work_low(self.anchor.height),
            profile.score_receipt_limit(),
        );
        self.ranked = true;
        let mut jobs: Vec<_> = self
            .ledger
            .recent(window, profile.finance_low(self.anchor.height))
            .map(|entry| entry.id)
            .collect();
        self.full = jobs.iter().copied().collect();
        self.primary = self
            .ledger
            .recent(window, 0)
            .filter(|entry| entry.class == 0)
            .map(|entry| entry.id)
            .collect();
        facts.topology = Some(Arc::new(std::mem::take(&mut self.ledger)));
        // Check current native winners first. Traverse each historical
        // anchor from the oldest receipt to reuse nearby payout histories.
        jobs.reverse();
        jobs.sort_by_key(|&id| {
            let work = facts.work(id).expect("ranked contribution");
            (
                !Self::urgent_native(facts, id, &self.anchor),
                work.job().anchor.height,
            )
        });
        self.pending = jobs.into();
    }
    fn check_candidate<S: Source>(&mut self, v: &mut Validator<'_, '_, S>, id: Id) -> Result<()> {
        if let Some(block) = v.full_check(id)? {
            let work = v.facts.work(id).expect("checked native winner");
            let mut objects = Vec::with_capacity(4);
            for key in [
                Key::new(Kind::Core, id),
                Key::new(Kind::Transaction, work.job().transaction_only),
                Key::new(Kind::Finder, work.job().finder_reward),
                Key::new(Kind::RewardAppend, work.job().reward_append),
            ] {
                objects.push(crate::storage::Object::new(
                    key,
                    v.facts
                        .loaded
                        .get(&key)
                        .cloned()
                        .ok_or(Error::Unavailable(key))?,
                )?);
            }
            let pins: BTreeSet<_> = v.retention_keys().collect();
            self.native_winner = Some(NativeWinner {
                block,
                objects,
                pins,
            });
        }
        let trace = Trace::join(v.traces.iter().cloned());
        v.facts.completed.insert(id, trace);
        v.compact_after_check(id);
        Ok(())
    }
    pub(super) fn advance<S: Source>(
        &mut self,
        v: &mut Validator<'_, '_, S>,
        quantum: usize,
    ) -> Result<Option<Evaluation>> {
        v.view.check()?;
        let tip = v.work(self.tip)?;
        let low = v.view.profile.finance_low(self.anchor.height);
        if tip.job().anchor.height < low {
            return Err(Error::Expired);
        }
        let window = v.view.profile.receipt_window();
        let score_low = v.view.profile.work_low(self.anchor.height);
        let score_limit = v.view.profile.score_receipt_limit();
        for _ in 0..quantum {
            v.traces.clear();
            v.budget.check()?;
            if !self.ranked {
                let Some(id) = self.cursor else {
                    self.finish_ranking(&mut v.facts, &v.view.profile);
                    continue;
                };
                let core = v.work(id)?;
                let height = core.job().anchor.height;
                let previous = self
                    .ledger
                    .frames
                    .back()
                    .map_or(self.anchor.height, |frame| frame.height());
                if self.ledger.contains(&id) || height > previous {
                    return Err(Error::CandidateRejected("spine cycle/regression"));
                }
                let receipts = self.ledger.receipt_count();
                if receipts >= window && (height < score_low || receipts >= score_limit) {
                    self.ledger.boundary = Some(id);
                    self.finish_ranking(&mut v.facts, &v.view.profile);
                    continue;
                }
                // Submit a current Grin winner as soon as the live spine
                // reaches it and its own candidate checks pass.
                if receipts < window && Self::urgent_native(&v.facts, id, &self.anchor) {
                    self.check_candidate(v, id)?;
                    if self.native_winner.is_some() {
                        return Ok(None);
                    }
                    // Build the frame on the next step with only its rank evidence.
                    continue;
                }
                // Until ranking completes, the seed topology is the source
                // of reusable frames as well as cached uncle placement.
                if let Some(reuse) = &mut v.facts.topology {
                    if self.reuse_index.is_none() && reuse.contains(&id) {
                        let reuse = Arc::make_mut(reuse);
                        reuse.rewind_to(id);
                        reuse.trim_for_score(
                            window.saturating_sub(receipts),
                            score_low,
                            score_limit.saturating_sub(receipts),
                        );
                        // Requiring an older target also authenticates its
                        // ancestor window. Visit certificates oldest first
                        // so newer windows reuse that completed coverage.
                        self.reuse_index = Some(reuse.frames.len());
                    }
                    if let Some(index) = self.reuse_index {
                        if let Some(previous) = index.checked_sub(1) {
                            let trace = reuse.frames[previous].trace.clone();
                            v.require(&trace)?;
                            self.reuse_index = Some(previous);
                            continue;
                        }
                        let mut joined = Arc::unwrap_or_clone(
                            v.facts.topology.take().expect("reuse ledger"),
                        );
                        for frame in self.ledger.frames.iter().rev() {
                            joined.prepend(frame.clone())?;
                        }
                        self.cursor = joined.boundary;
                        self.ledger = joined;
                        self.ledger.boundary = None;
                        self.reuse_index = None;
                        continue;
                    }
                }
                let frame = v.frame(core)?;
                let parent = frame.parent;
                self.ledger.append(frame)?;
                self.cursor = parent;
                continue;
            }
            if let Some(id) = self.pending.front().copied() {
                if let Some(trace) = v.facts.completed.get(&id).cloned() {
                    match v.require(&trace) {
                        // A winner from a reused certificate may now be on
                        // the canonical chain, which supplies its body.
                        Err(Error::Unavailable(key)) if key.kind == Kind::Transaction => {
                            self.check_candidate(v, id)?;
                        }
                        result => {
                            result?;
                            v.compact_after_check(id);
                        }
                    }
                } else {
                    self.check_candidate(v, id)?;
                }
                self.pending.pop_front();
                if self.native_winner.is_some() {
                    return Ok(None);
                }
                continue;
            }
            v.plan(&Parent::Receipt(self.tip), &self.anchor, 0)?;
            v.view.check()?;
            v.budget.check()?;
            v.facts.retain(&v.required, &self.full);
            v.budget.check()?;
            return Ok(Some(Evaluation {
                tip: self.tip,
                anchor: self.anchor.clone(),
                primary: self.primary.clone(),
                required: v.retention_keys().collect(),
            }));
        }
        Ok(None)
    }
}
