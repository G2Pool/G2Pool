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
    state: EvalState,
    ranking: Ranking,
    progress: u64,
}

struct Ranking {
    tip: Id,
    anchor: Anchor,
    pool_id: Id,
    cursor: Option<Id>,
    ranked: bool,
    pause_after_ranking: bool,
    ledger: Ledger,
    incremental: bool,
    full: BTreeSet<Id>,
    primary: BTreeSet<Id>,
    pending: VecDeque<Id>,
    native_winner: Option<NativeWinner>,
}

impl Session {
    pub fn new(tip: Id, anchor: Anchor, pool_id: Id) -> Self {
        Self {
            state: EvalState::default(),
            ranking: Ranking {
                tip,
                anchor,
                pool_id,
                cursor: Some(tip),
                ranked: false,
                pause_after_ranking: false,
                ledger: Ledger::default(),
                incremental: false,
                full: BTreeSet::new(),
                primary: BTreeSet::new(),
                pending: VecDeque::new(),
                native_winner: None,
            },
            progress: 0,
        }
    }
    pub(crate) fn seed(&mut self, facts: &Facts) {
        self.state.acquired.extend(facts.pins());
        self.state.facts = facts.clone();
        if !self.ranking.ranked {
            self.ranking.incremental = facts.topology.is_some();
        }
    }

    pub(crate) fn seed_work(&mut self, id: Id, work: Arc<Work>, digest: Id) {
        self.state.facts.insert_work(id, work, digest);
    }

    pub(crate) fn rebase(&mut self, view: &View<'_>) -> Result<()> {
        let rank = &mut self.ranking;
        if rank.anchor == view.head {
            return Ok(());
        }
        if view.extends(&rank.anchor)? {
            if rank.ranked {
                let window = view.profile.receipt_window();
                let ledger =
                    Arc::make_mut(self.state.facts.topology.as_mut().expect("ranked topology"));
                ledger.trim_for_score(
                    window,
                    view.profile.work_low(view.head.height),
                    view.profile.score_receipt_limit(),
                );
                rank.full = ledger.full(window, view.profile.finance_low(view.head.height));
                rank.pending.retain(|id| rank.full.contains(id));
            }
        } else {
            self.state = EvalState {
                acquired: std::mem::take(&mut self.state.acquired),
                ..EvalState::default()
            };
            rank.cursor = Some(rank.tip);
            rank.ranked = false;
            rank.ledger = Ledger::default();
            rank.incremental = false;
            rank.full.clear();
            rank.primary.clear();
            rank.pending.clear();
        }
        rank.anchor = view.head.clone();
        Ok(())
    }

    pub(crate) fn facts(&self) -> &Facts {
        &self.state.facts
    }
    pub(crate) fn is_ranked(&self) -> bool {
        self.ranking.ranked
    }
    pub(crate) fn pause_after_ranking(&mut self, pause: bool) {
        self.ranking.pause_after_ranking = pause;
    }
    pub(crate) fn tip_anchor(&self) -> Option<&Anchor> {
        self.state
            .facts
            .work(self.ranking.tip)
            .map(|work| &work.job().anchor)
    }
    pub(crate) fn acquiring_lineage(&self) -> bool {
        !self.ranking.ranked
            && self.tip_anchor().is_some()
            && self.state.missing_uncle_frame.is_none()
    }
    pub(crate) fn prefetch_keys(
        &self,
        source: &impl Source,
        profile: &native::Profile,
        missing: Key,
        limit: usize,
        prefetch_lineage: bool,
    ) -> Vec<Key> {
        let rank = &self.ranking;
        let facts = &self.state.facts;
        let active = rank
            .pending
            .front()
            .copied()
            .or(rank.cursor.filter(|_| !rank.ranked))
            .unwrap_or(rank.tip);
        let first = match missing.kind {
            Kind::Core => {
                if let Some(frame) = self.state.missing_uncle_frame.and_then(|id| facts.work(id)) {
                    return frame
                        .job()
                        .uncles
                        .0
                        .iter()
                        .filter(|&&id| id != missing.id)
                        .take(limit)
                        .map(|&id| Key::new(Kind::Core, id))
                        .collect();
                }
                if !prefetch_lineage {
                    return Vec::new();
                }
                facts.work(rank.tip)
            }
            Kind::Inventory | Kind::CouponPage => facts.work(active),
            Kind::Finder | Kind::RewardAppend => None,
            Kind::Transaction => return Vec::new(),
        };
        let height = if missing.kind == Kind::Core || rank.ranked && rank.pending.is_empty() {
            rank.anchor.height
        } else {
            first.map_or(rank.anchor.height, |work| work.job().anchor.height)
        };
        let low = profile.finance_low(height);
        let lineage = std::iter::successors(first, |work| match work.job().parent {
            Parent::Receipt(id) => facts.work(id),
            Parent::Root => None,
        })
        .take_while(|work| work.job().anchor.height >= low)
        .flat_map(|work| {
            std::iter::once(work).chain(work.job().uncles.0.iter().filter_map(|&id| facts.work(id)))
        })
        .take(profile.receipt_window())
        .filter(|work| work.job().anchor.height >= low);
        let checks = std::iter::once(active)
            .chain(rank.pending.iter().copied())
            .filter_map(|id| facts.work(id));

        let mut keys = Vec::new();
        let mut seen = HashSet::from([missing]);
        let mut inventories = HashSet::new();
        for work in lineage.chain(checks) {
            if keys.len() == limit {
                break;
            }
            let job = work.job();
            let [inventory, finder, proof] = job.ordinary_dependencies();
            let additional = match missing.kind {
                Kind::Core | Kind::Finder => vec![inventory, finder, proof],
                Kind::RewardAppend => vec![proof],
                Kind::Inventory | Kind::CouponPage => {
                    if facts.catalogues.contains_key(&job.inventory)
                        || !inventories.insert(job.inventory)
                    {
                        continue;
                    }
                    match source
                        .read(inventory)
                        .and_then(|bytes| decode::<Inventory>(&bytes))
                    {
                        Ok(inv)
                            if inv.owner == job.account
                                && inv.epoch.height <= job.anchor.height =>
                        {
                            inv.page_keys().collect()
                        }
                        Err(Error::Unavailable(_)) => vec![inventory],
                        _ => continue,
                    }
                }
                Kind::Transaction => return keys,
            };
            let remaining = limit - keys.len();
            keys.extend(
                additional
                    .into_iter()
                    .filter(|&key| seen.insert(key))
                    .take(remaining),
            );
        }
        keys
    }

    pub(crate) fn acquired(&mut self) -> BTreeSet<Key> {
        std::mem::take(&mut self.state.acquired)
    }
    pub(crate) fn progress(&self) -> u64 {
        self.progress
    }
    pub(crate) fn take_native_winner(&mut self) -> Option<NativeWinner> {
        self.ranking.native_winner.take()
    }
    pub fn poll<S: Source>(
        &mut self,
        source: &S,
        view: &View<'_>,
        limits: Limits,
        cancel: Arc<AtomicBool>,
        quantum: usize,
    ) -> Result<EvaluationProgress> {
        if self.ranking.native_winner.is_some() {
            return Ok(EvaluationProgress::Pending);
        }
        if view.profile.pool_id != self.ranking.pool_id {
            return Err(Error::View);
        }
        self.rebase(view)?;
        self.state
            .budget
            .get_or_insert_with(|| Budget::new(limits, cancel))
            .resume();
        self.state.missing_uncle_frame = None;
        let mut validator = Validator {
            source,
            view,
            state: &mut self.state,
            reuse_plans: self.ranking.incremental,
            present: HashSet::new(),
            history: HashMap::new(),
            keys: BTreeSet::new(),
        };
        let position = |rank: &Ranking| (rank.cursor, rank.ranked, rank.pending.len());
        let coverage = |state: &EvalState| {
            [
                state.required.len(),
                state.facts.work.len(),
                state.facts.catalogues.len(),
                state.facts.coupon_pages.len(),
                state.facts.historical.len(),
            ]
        };
        let before = position(&self.ranking);
        let checked = coverage(validator.state);
        let outcome = self.ranking.advance(&mut validator, quantum.max(1));
        if position(&self.ranking) != before
            || coverage(validator.state)
                .into_iter()
                .zip(checked)
                .any(|(after, before)| after > before)
        {
            self.progress = self.progress.saturating_add(1);
        }
        match outcome {
            Ok(Some(result)) => Ok(EvaluationProgress::Ready(Box::new(result))),
            Ok(None) => Ok(EvaluationProgress::Pending),
            Err(Error::Unavailable(key)) => Ok(EvaluationProgress::Missing(key)),
            Err(Error::EvaluationTime) => Ok(EvaluationProgress::Pending),
            Err(error) => Err(error),
        }
    }

    #[cfg(test)]
    pub(super) fn advance<S: Source>(
        &mut self,
        validator: &mut Validator<'_, '_, S>,
        quantum: usize,
    ) -> Result<Option<Evaluation>> {
        self.ranking.advance(validator, quantum)
    }
}

impl Ranking {
    fn urgent_native(facts: &Facts, id: Id, anchor: &Anchor) -> bool {
        !facts.completed.contains_key(&id)
            && facts
                .work(id)
                .is_some_and(|work| &work.job().anchor == anchor && work.meets_native_target())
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
        self.full = self
            .ledger
            .full(window, profile.finance_low(self.anchor.height));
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
        v.keys.clear();
        if let Some(block) = v.full_check(id)? {
            let work = v.state.facts.work(id).expect("checked native winner");
            let mut objects = Vec::with_capacity(4);
            for key in [
                Key::new(Kind::Core, id),
                Key::new(Kind::Transaction, work.job().transaction_only),
                Key::new(Kind::Finder, work.job().finder_reward),
                Key::new(Kind::RewardAppend, work.job().reward_append),
            ] {
                objects.push(crate::storage::Object::new(key, v.read(key)?)?);
            }
            let pins: BTreeSet<_> = v.retention_keys().collect();
            self.native_winner = Some(NativeWinner {
                block,
                objects,
                pins,
            });
        }
        v.state
            .facts
            .completed
            .insert(id, Arc::new(std::mem::take(&mut v.keys)));
        v.compact_after_check(id);
        Ok(())
    }
    fn advance<S: Source>(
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
            v.keys.clear();
            v.state.budget().check()?;
            if !self.ranked {
                let Some(id) = self.cursor else {
                    self.finish_ranking(&mut v.state.facts, &v.view.profile);
                    if self.pause_after_ranking {
                        return Ok(None);
                    }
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
                    self.finish_ranking(&mut v.state.facts, &v.view.profile);
                    if self.pause_after_ranking {
                        return Ok(None);
                    }
                    continue;
                }
                // Submit a current Grin winner as soon as the live spine
                // reaches it and its own candidate checks pass.
                if receipts < window && Self::urgent_native(&v.state.facts, id, &self.anchor) {
                    self.check_candidate(v, id)?;
                    if self.native_winner.is_some() {
                        return Ok(None);
                    }
                    // Build the frame on the next step with only its rank evidence.
                    continue;
                }
                if let Some(reuse) = v.state.facts.branch().cloned() {
                    if let Some((suffix, boundary)) = reuse.suffix_for_score(
                        id,
                        window.saturating_sub(receipts),
                        score_low,
                        score_limit.saturating_sub(receipts),
                    ) {
                        // Older certificates establish ancestry coverage for newer ones.
                        for frame in suffix.clone().rev() {
                            v.require_keys(&frame.keys)?;
                            v.keys.clear();
                        }
                        for frame in suffix {
                            self.ledger.append(frame.clone())?;
                        }
                        self.cursor = boundary;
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
                if let Some(keys) = v.state.facts.completed.get(&id).cloned() {
                    v.require_keys(&keys)?;
                    v.compact_after_check(id);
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
            v.state.budget().check()?;
            v.state.facts.retain(&v.state.required, &self.full);
            v.state.budget().check()?;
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
