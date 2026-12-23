use super::*;
use crate::consensus::Session;
use crate::storage::{ACQUISITION_LIFETIME, MAX_ACQUISITIONS};
use std::{
    sync::Condvar,
    time::{Duration, Instant},
};

const DEADLINE_RENEW_INTERVAL: Duration = Duration::from_secs(60);
const LIFETIME: Duration = Duration::from_secs(ACQUISITION_LIFETIME);
const MAX_IGNORED_WEAK: usize = 256;

pub(super) struct Task {
    pub(super) session: Option<Session>,
    pub(super) acquired: Arc<Mutex<BTreeSet<Key>>>,
    pub(super) in_flight: bool,
    turn_done: Option<Arc<TurnCompletion>>,
    pub(super) deadline: Instant,
    pub(super) waiting: Option<Key>,
    pub(super) native_retry_at: Option<Instant>,
    last_progress: Instant,
    last_run: Instant,
    owner: Arc<()>,
    pub(super) critical: bool,
    rank_checked: bool,
}
impl Task {
    fn new(session: Session, acquired: BTreeSet<Key>, critical: bool) -> Self {
        let now = Instant::now();
        Self {
            session: Some(session),
            acquired: Arc::new(Mutex::new(acquired)),
            in_flight: false,
            turn_done: None,
            deadline: now + LIFETIME,
            waiting: None,
            native_retry_at: None,
            last_progress: now,
            last_run: now,
            owner: Arc::new(()),
            critical,
            rank_checked: false,
        }
    }
    fn rank(&self) -> (bool, Instant) {
        (
            self.session
                .as_ref()
                .is_some_and(|session| session.tip_anchor().is_some()),
            self.last_progress,
        )
    }
    fn abandoned(&self) -> bool {
        self.turn_done
            .as_ref()
            .is_some_and(|done| *done.done.lock().unwrap_or_else(|error| error.into_inner()))
    }
}

#[derive(Default)]
pub(crate) struct TurnCompletion {
    done: Mutex<bool>,
    wake: Condvar,
}

impl TurnCompletion {
    pub(crate) fn wait(&self) {
        let done = self.done.lock().unwrap_or_else(|error| error.into_inner());
        drop(
            self.wake
                .wait_while(done, |done| !*done)
                .unwrap_or_else(|error| error.into_inner()),
        );
    }
}

pub(crate) enum PeerTurn {
    Idle,
    Fetch(Key),
    Validate(Box<Turn>),
}
pub(crate) struct Turn {
    tip: Id,
    _permit: Option<tokio::sync::OwnedSemaphorePermit>,
    validation_anchor: Anchor,
    origin: Option<Id>,
    critical: bool,
    session: Option<Session>,
    acquired: Arc<Mutex<BTreeSet<Key>>>,
    completion: Arc<TurnCompletion>,
    source: Option<crate::storage::Snapshot>,
    chain: Arc<Chain>,
    store: Store,
    ready_block: Option<grin_core::core::Block>,
    staged_keys: Vec<Key>,
    profile: Profile,
    limits: Limits,
    cancel: Arc<AtomicBool>,
    output_deltas: Arc<Mutex<crate::native::OutputDeltas>>,
    checked_at: i64,
    progressed: bool,
}

impl Turn {
    pub(crate) fn progressed(&self, outcome: &Result<EvaluationProgress>) -> bool {
        self.progressed
            || matches!(
                outcome,
                Ok(EvaluationProgress::Ready(_) | EvaluationProgress::Known)
            )
    }
    pub(crate) fn needs_mining_parent(&self) -> bool {
        self.critical
    }
    pub(crate) fn take_ready_block(&mut self) -> Option<(Arc<Chain>, grin_core::core::Block)> {
        self.ready_block
            .take()
            .map(|block| (self.chain.clone(), block))
    }
    pub(crate) fn run(mut self) -> (Self, Result<EvaluationProgress>) {
        let source = self.source.take().expect("unrun acquisition turn");
        let session = self.session.as_mut().expect("turn session");
        let progress = session.progress();
        let outcome = source.check_deadline().and_then(|()| {
            let view = View::pin(&self.chain, self.profile.clone(), crate::unix_now_i64())?
                .with_output_deltas(self.output_deltas.clone());
            if view.head != self.validation_anchor {
                return Err(Error::View);
            }
            self.checked_at = view.now;
            session.poll(&source, &view, self.limits.clone(), self.cancel.clone(), 64)
        });
        let mut outcome = match outcome {
            Err(Error::EvaluationTime) => Ok(EvaluationProgress::Pending),
            outcome => outcome,
        };
        self.progressed = session.progress() != progress;
        let winner = session.take_native_winner();
        let mut keys = self
            .acquired
            .lock()
            .unwrap_or_else(|error| error.into_inner());
        keys.extend(session.acquired());
        if let Ok(EvaluationProgress::Missing(key)) = &outcome {
            keys.insert(*key);
        }
        if let Some(winner) = &winner {
            keys.extend(winner.pins.iter().copied());
            keys.extend(winner.objects.iter().map(|object| object.key));
        }
        drop(keys);
        drop(source);
        if let Some(winner) = winner {
            match self.store.save_verified_solution(&winner) {
                Ok(staged) => {
                    self.ready_block = Some(winner.block);
                    if staged {
                        self.staged_keys
                            .extend(winner.objects.iter().map(|object| object.key));
                    }
                }
                Err(error) => {
                    match crate::mining::submission::submit_native(&self.chain, winner.block) {
                        Ok(true) => {
                            log::warn!("peer solution submitted without a journal record: {error}")
                        }
                        Ok(false) => {}
                        Err(native_error) => {
                            log::error!("native winner journal and submission failed: {error}; {native_error}");
                            outcome = Err(error);
                        }
                    }
                }
            }
        }
        (self, outcome)
    }
}
impl Drop for Turn {
    fn drop(&mut self) {
        *self
            .completion
            .done
            .lock()
            .unwrap_or_else(|error| error.into_inner()) = true;
        self.completion.wake.notify_all();
    }
}

impl Node {
    pub(crate) fn wake_waiting_keys(&mut self, keys: impl IntoIterator<Item = Key>) -> usize {
        let mut woken = 0;
        for key in keys {
            for task in self.tasks.values_mut() {
                if task.waiting == Some(key) {
                    task.waiting = None;
                    woken += 1;
                }
            }
        }
        if woken > 0 {
            self.acquisition_wake.notify_one();
        }
        woken
    }
    pub(super) fn rebase_tasks(&mut self, view: &View<'_>) -> Result<()> {
        for task in self.tasks.values_mut() {
            if let Some(session) = &mut task.session {
                session.rebase(view)?;
                if !session.is_ranked() {
                    task.rank_checked = false;
                }
            }
            task.waiting = None;
            task.native_retry_at = None;
        }
        Ok(())
    }
    pub(super) fn release_obsolete(&mut self) -> Result<()> {
        let view = match self.view() {
            Ok(view) => view,
            Err(Error::NativeUnavailable(_)) => return Ok(()),
            Err(error) => return Err(error),
        };
        let mut obsolete = Vec::new();
        for (&tip, task) in &self.tasks {
            if task.in_flight {
                continue;
            }
            match self.acquisition_satisfied(tip, &view) {
                Ok(true) | Err(Error::View | Error::Expired) => obsolete.push(tip),
                Ok(false) | Err(Error::NativeUnavailable(_)) => {}
                Err(error) => return Err(error),
            }
        }
        for tip in obsolete {
            self.tasks.remove(&tip);
        }
        Ok(())
    }
    pub(super) fn release_abandoned(&mut self) {
        let now = Instant::now();
        self.tasks
            .retain(|_, task| !task.abandoned() && (task.in_flight || task.deadline > now));
    }
    pub(super) fn check_acquisition_keys(
        &self,
        tip: Id,
        current: &BTreeSet<Key>,
        added: &BTreeSet<Key>,
    ) -> Result<()> {
        let mut memberships = current
            .len()
            .saturating_add(added.iter().filter(|key| !current.contains(key)).count());
        for (&id, task) in &self.tasks {
            if id != tip {
                memberships = memberships.saturating_add(
                    task.acquired
                        .lock()
                        .unwrap_or_else(|error| error.into_inner())
                        .len(),
                );
            }
        }
        if memberships > self.store.acquisition_key_limit() {
            return Err(Error::Capacity("acquisition pins"));
        }
        Ok(())
    }
    fn admit_task(&mut self, tip: Id, task: Task) -> Result<()> {
        if self.tasks.len() >= MAX_ACQUISITIONS {
            let (&victim, _) = self
                .tasks
                .iter()
                .filter(|(_, task)| !task.in_flight && !task.critical)
                .min_by_key(|(_, task)| task.rank())
                .ok_or(Error::Capacity("acquisition tasks"))?;
            self.tasks.remove(&victim);
        }
        self.check_acquisition_keys(
            tip,
            &task
                .acquired
                .lock()
                .unwrap_or_else(|error| error.into_inner()),
            &BTreeSet::new(),
        )?;
        self.tasks.insert(tip, task);
        Ok(())
    }
    pub(super) fn ignore_weak(&mut self, tip: Id) {
        if self.ignored_weak.contains(&tip) {
            return;
        }
        if self.ignored_weak.len() == MAX_IGNORED_WEAK {
            self.ignored_weak.pop_front();
        }
        self.ignored_weak.push_back(tip);
    }

    fn prepare_acquisition(&mut self, tip: Id, anchor: &Anchor, critical: bool) -> Result<()> {
        if !self.tasks.contains_key(&tip) {
            let mut session = self
                .seed_acquisition(tip, anchor)?
                .unwrap_or_else(|| Session::new(tip, anchor.clone(), self.profile.pool_id));
            if let Some((work, digest)) = self.staged_work.remove(&tip) {
                session.seed_work(tip, work, digest);
            }
            let mut keys = session.acquired();
            keys.insert(Key::new(Kind::Core, tip));
            self.admit_task(tip, Task::new(session, keys, critical))?;
        }
        self.tasks.get_mut(&tip).unwrap().critical = critical;
        Ok(())
    }

    fn seed_acquisition(&self, tip: Id, anchor: &Anchor) -> Result<Option<Session>> {
        let Some((_, facts)) = self
            .warm
            .as_ref()
            .filter(|(current, facts)| current == anchor && facts.branch().is_some())
        else {
            return Ok(None);
        };
        let seed = |id| {
            if !facts.branch().is_some_and(|branch| branch.contains(&id)) {
                return None;
            }
            let mut session = Session::new(tip, anchor.clone(), self.profile.pool_id);
            session.seed(facts);
            Some(session)
        };
        match seed(tip) {
            Some(session) => Ok(Some(session)),
            None => self.find_cached_ancestor(tip, seed),
        }
    }

    fn find_cached_ancestor<T>(
        &self,
        mut tip: Id,
        mut found: impl FnMut(Id) -> Option<T>,
    ) -> Result<Option<T>> {
        for _ in 0..crate::network::LINEAGE_CORES {
            match self.store.parent_hint(tip) {
                Ok(Parent::Receipt(parent)) => {
                    if let Some(value) = found(parent) {
                        return Ok(Some(value));
                    }
                    tip = parent;
                }
                Ok(Parent::Root) | Err(Error::Unavailable(_)) => return Ok(None),
                Err(error) => return Err(error),
            }
        }
        Ok(None)
    }

    pub(crate) fn prepare_peer_turn(&mut self, tip: Id) -> Result<PeerTurn> {
        self.release_abandoned();
        self.ensure_view()?;
        if self.knows_head(tip) {
            return Ok(PeerTurn::Idle);
        }
        if let Some(key) = self.indexed_dependency(tip) {
            return Ok(PeerTurn::Fetch(key));
        }
        let core = Key::new(Kind::Core, tip);
        match self.store.byte_length(core) {
            Ok(_) => {}
            Err(Error::Unavailable(_)) => return Ok(PeerTurn::Fetch(core)),
            Err(error) => return Err(error),
        }
        match self.start_turn(tip, false, None) {
            Ok(Some(turn)) => Ok(PeerTurn::Validate(Box::new(turn))),
            Ok(None) | Err(Error::Capacity(_)) => Ok(PeerTurn::Idle),
            Err(error) => Err(error),
        }
    }

    pub(crate) fn prepare_acquisition_continuation(&mut self) -> Result<Option<Turn>> {
        self.release_abandoned();
        if self.tasks.is_empty() {
            return Ok(None);
        }
        self.ensure_view()?;
        let mut tips: Vec<_> = self
            .tasks
            .iter()
            .filter(|(_, task)| !task.critical && !task.in_flight)
            .map(|(&tip, task)| (task.last_run, tip))
            .collect();
        tips.sort_unstable();
        for (_, tip) in tips {
            if self.indexed_dependency(tip).is_some() {
                continue;
            }
            if let Some(turn) = self.start_turn(tip, false, None)? {
                return Ok(Some(turn));
            }
        }
        Ok(None)
    }

    pub(crate) fn take_local_turn(&mut self, tip: Id) -> Result<Option<Turn>> {
        self.ensure_view()?;
        if self.best.is_none() && !self.pending_heads.is_empty() {
            return Err(Error::View);
        }
        self.start_turn(tip, true, None)
    }

    pub(crate) fn turn_completion(&self, tip: Id) -> Option<Arc<TurnCompletion>> {
        self.tasks.get(&tip)?.turn_done.clone()
    }

    pub(crate) fn prepare_pending_head(&mut self) -> Result<Option<Turn>> {
        self.release_abandoned();
        self.ensure_view()?;
        if self
            .pending_heads
            .iter()
            .any(|&(_, tip)| self.tasks.get(&tip).is_some_and(|task| task.in_flight))
        {
            return Ok(None);
        }
        let needs_mining_parent = self.best.is_none();
        if !needs_mining_parent {
            let mut pending = std::mem::take(&mut self.pending_heads);
            pending.retain(|(origin, tip)| origin == tip && !self.defers_head(*tip));
            self.pending_heads = pending;
        }
        if self.pending_heads.is_empty() {
            if needs_mining_parent {
                self.settle_empty_selection()?;
            }
            return Ok(None);
        }
        let mut deferred = None;
        for index in 0..self.pending_heads.len() {
            let (origin, tip) = self.pending_heads[index];
            if self.indexed_dependency(tip).is_some() {
                continue;
            }
            match self.start_turn(tip, needs_mining_parent, Some(origin)) {
                Ok(Some(turn)) => return Ok(Some(turn)),
                Ok(None) => {}
                Err(error @ Error::Capacity(_)) => deferred = Some(error),
                Err(error) => return Err(error),
            }
        }
        deferred.map_or(Ok(None), Err)
    }

    pub(crate) fn start_turn(
        &mut self,
        tip: Id,
        critical: bool,
        origin: Option<Id>,
    ) -> Result<Option<Turn>> {
        let local_submission = critical && origin.is_none();
        if origin.is_none() {
            self.release_abandoned();
            self.ensure_view()?;
        }
        if self.tasks.get(&tip).is_some_and(|task| task.in_flight) {
            return Ok(None);
        }
        if self.tasks.get(&tip).is_some_and(|task| {
            task.critical && !critical
                || (!local_submission
                    && task
                        .native_retry_at
                        .is_some_and(|retry| retry > Instant::now()))
        }) {
            return Ok(None);
        }
        if !critical && origin.is_none() {
            if self.ignored_weak.contains(&tip) {
                return Ok(None);
            }
            if !self.tasks.contains_key(&tip) {
                match self.store.read(Key::new(Kind::Core, tip)) {
                    Ok(bytes) => {
                        if let Some((job, diff)) = Self::probe_info(&bytes) {
                            let view = self.view()?;
                            if !self.allows_probe(tip, &job, diff, &view) {
                                return Ok(None);
                            }
                        }
                    }
                    Err(Error::Unavailable(_)) => {}
                    Err(error) => return Err(error),
                }
            }
            let queued = self.pending_heads.iter().any(|&(_, next)| next == tip);
            let restoring = self.best.is_none()
                && self
                    .pending_heads
                    .iter()
                    .any(|&(_, next)| self.tasks.get(&next).is_some_and(|task| task.in_flight));
            if queued || restoring {
                return Ok(None);
            }
        }
        let permit = if critical {
            None
        } else {
            let Some(permit) = self.peer_work.acquire() else {
                return Ok(None);
            };
            Some(permit)
        };
        let validation_anchor = self.validation_anchor.clone().ok_or(Error::View)?;
        self.prepare_acquisition(tip, &validation_anchor, critical)?;
        let source = self.store.snapshot()?;
        let completion = Arc::new(TurnCompletion::default());
        let task = self.tasks.get_mut(&tip).expect("prepared task");
        task.waiting = None;
        task.native_retry_at = None;
        task.in_flight = true;
        task.turn_done = Some(completion.clone());
        task.last_run = Instant::now();
        let mut session = task.session.take().expect("idle task session");
        session.pause_after_ranking(
            !critical && origin.is_none() && self.best.is_some() && !task.rank_checked,
        );
        let acquired = task.acquired.clone();
        Ok(Some(Turn {
            tip,
            _permit: permit,
            validation_anchor,
            origin,
            critical,
            session: Some(session),
            acquired,
            completion,
            source: Some(source),
            chain: self.chain.clone(),
            store: self.store.clone(),
            ready_block: None,
            staged_keys: Vec::new(),
            profile: self.profile.clone(),
            limits: self.limits.clone(),
            cancel: self.cancel.clone(),
            output_deltas: self.output_deltas.clone(),
            checked_at: i64::MIN,
            progressed: false,
        }))
    }

    pub(crate) fn finish_turn(
        &mut self,
        mut turn: Turn,
        outcome: Result<EvaluationProgress>,
    ) -> Result<EvaluationProgress> {
        drop(turn.source.take());
        let tip = turn.tip;
        let origin = turn.origin;
        let critical = turn.critical;
        let validation_anchor = &turn.validation_anchor;
        let progressed = turn.progressed;
        let checked_at = turn.checked_at;
        self.wake_waiting_keys(std::mem::take(&mut turn.staged_keys));
        let mut session = turn.session.take();
        let now = Instant::now();
        if let Some(task) = self.tasks.get_mut(&tip) {
            task.in_flight = false;
            task.turn_done = None;
            task.critical = false;
            if progressed {
                task.last_progress = now;
                let renewed = now + LIFETIME;
                if task.deadline + DEADLINE_RENEW_INTERVAL <= renewed {
                    task.deadline = renewed;
                }
            }
        }

        let chain = self.chain.clone();
        let mut retry_view = false;
        let result = (|| {
            // A failed native handoff is returned by the turn as an error.
            // Only view-dependent validation failures can be superseded by a rebase.
            if matches!(&outcome, Err(error) if !matches!(error,
                Error::View | Error::Expired | Error::Future | Error::CandidateRejected(_)))
            {
                return outcome;
            }
            if self.native_sync.is_syncing() {
                return Err(Error::NativeUnavailable(
                    "Grin node is synchronizing".into(),
                ));
            }
            retry_view = true;
            let view = View::pin(&chain, self.profile.clone(), crate::unix_now_i64())?;
            if self.validation_anchor.as_ref() != Some(&view.head) {
                self.begin_refresh(&view)?;
            }
            retry_view = false;
            if let Some(task) = self.tasks.get_mut(&tip) {
                task.session = session.take();
            }
            let satisfied = self.acquisition_satisfied(tip, &view);
            view.check_anchor_view()?;
            if satisfied? {
                self.tasks.remove(&tip);
                return Ok(EvaluationProgress::Known);
            }
            let task = self
                .tasks
                .get(&tip)
                .filter(|task| task.deadline > now)
                .ok_or(Error::Capacity("acquisition lifetime"))?;
            self.check_acquisition_keys(
                tip,
                &task
                    .acquired
                    .lock()
                    .unwrap_or_else(|error| error.into_inner()),
                &BTreeSet::new(),
            )?;

            if view.head != *validation_anchor || view.now < checked_at {
                if let Some(task) = self.tasks.get_mut(&tip) {
                    if let Some(session) = task.session.as_mut() {
                        session.rebase(&view)?;
                        if !session.is_ranked() {
                            task.rank_checked = false;
                        }
                    }
                }
                view.check_anchor_view()?;
                return Ok(EvaluationProgress::Pending);
            }
            let progress = outcome?;
            if !task.rank_checked
                && task.session.as_ref().is_some_and(Session::is_ranked)
                && !critical
                && origin.is_none()
                && !matches!(progress, EvaluationProgress::Ready(_))
            {
                if let (Some(best), Some((best_facts, best_branch))) =
                    (self.best, self.best_branch(validation_anchor))
                {
                    let facts = task.session.as_ref().ok_or(Error::View)?.facts();
                    let (_, choose) =
                        self.score_candidate(tip, facts, validation_anchor, checked_at)?;
                    let uncle_eligible = !choose
                        && self
                            .recent_uncle_works(facts, tip)
                            .filter(|work| !best_branch.contains(&work.id()))
                            .any(|work| {
                                self.matches_recent_sibling(
                                    work.id(),
                                    work.job(),
                                    best_facts,
                                    best,
                                    validation_anchor.height,
                                )
                            });
                    if !choose && !uncle_eligible {
                        view.check_anchor_view()?;
                        self.tasks.remove(&tip);
                        self.ignore_weak(tip);
                        return Ok(EvaluationProgress::Known);
                    }
                    self.tasks.get_mut(&tip).expect("ranked task").rank_checked = true;
                }
            }
            if let EvaluationProgress::Missing(key) = progress {
                if self.store.byte_length(key).is_ok() {
                    return Ok(EvaluationProgress::Pending);
                }
                if let Some(task) = self.tasks.get_mut(&tip) {
                    task.waiting = Some(key);
                }
            }
            if let EvaluationProgress::Ready(result) = &progress {
                let facts = self
                    .tasks
                    .get(&tip)
                    .and_then(|task| task.session.as_ref())
                    .ok_or(Error::View)?
                    .facts()
                    .clone();
                let expected = self.store.revision()?;
                let publication = (|| {
                    let (score, choose) =
                        self.score_candidate(result.tip, &facts, validation_anchor, checked_at)?;
                    let retire = self.heads_to_retire(
                        expected.as_ref(),
                        result,
                        &score,
                        view.now,
                        choose,
                        origin,
                    )?;
                    self.store
                        .promote(expected.as_ref(), result, choose, &retire, |anchor| {
                            check_native_anchor(&chain, anchor)
                        })?;
                    Ok((score, choose))
                })();
                let (score, choose) = match publication {
                    Ok(scored) => scored,
                    Err(Error::Unavailable(key))
                        if result.required.contains(&key) || key.kind == Kind::CouponPage =>
                    {
                        let present = self.store.byte_length(key).is_ok();
                        if let Some(task) = self.tasks.get_mut(&tip) {
                            task.waiting = (!present).then_some(key);
                            task.acquired
                                .lock()
                                .unwrap_or_else(|error| error.into_inner())
                                .insert(key);
                        }
                        return Ok(if present {
                            EvaluationProgress::Pending
                        } else {
                            EvaluationProgress::Missing(key)
                        });
                    }
                    Err(error) => {
                        retry_view = true;
                        return Err(error);
                    }
                };
                self.tasks.remove(&tip);
                self.retained_scores.insert(tip, score);
                self.validated.insert(tip);
                if choose {
                    if self.best != Some(tip) {
                        self.ignored_weak.clear();
                    }
                    self.best = Some(tip);
                    self.warm = Some((result.anchor.clone(), facts));
                }
                self.publish_snapshot()?;
            }
            Ok(progress)
        })();

        let mut scheduled_retry = false;
        let result = match result {
            Err(mut error) => {
                let mut retry = !self.native_sync.is_syncing()
                    && (matches!(error, Error::NativeUnavailable(_))
                        || (retry_view && matches!(error, Error::View)));
                if retry {
                    if let Some(task) = self.tasks.get(&tip) {
                        let limits = if task.deadline <= now {
                            Err(Error::Capacity("acquisition lifetime"))
                        } else {
                            self.check_acquisition_keys(
                                tip,
                                &task
                                    .acquired
                                    .lock()
                                    .unwrap_or_else(|error| error.into_inner()),
                                &BTreeSet::new(),
                            )
                        };
                        if let Err(limit) = limits {
                            error = limit;
                            retry = false;
                        }
                    }
                }
                if retry {
                    if let Some(task) = self.tasks.get_mut(&tip) {
                        if session.is_some() {
                            task.session = session;
                        }
                        task.waiting = None;
                        task.native_retry_at = Some(Instant::now() + Duration::from_secs(1));
                        scheduled_retry = true;
                    }
                } else {
                    self.tasks.remove(&tip);
                }
                Err(error)
            }
            result => result,
        };
        if !critical
            || scheduled_retry
            || matches!(
                &result,
                Ok(EvaluationProgress::Ready(_) | EvaluationProgress::Pending)
            )
        {
            self.acquisition_wake.notify_one();
        }
        if let Some(origin) = origin {
            return self.finish_pending_head(origin, tip, validation_anchor, progressed, result);
        }
        result
    }

    fn acquisition_satisfied(&self, tip: Id, view: &View<'_>) -> Result<bool> {
        if self.best.is_some()
            && self
                .store
                .revision()?
                .is_some_and(|revision| revision.anchor == view.head)
            && self.knows_verified_head(tip)
        {
            return Ok(true);
        }
        let Some(anchor) = self
            .tasks
            .get(&tip)
            .and_then(|task| task.session.as_ref())
            .and_then(Session::tip_anchor)
        else {
            return Ok(false);
        };
        if anchor.height < self.profile.finance_low(view.head.height) {
            return Err(Error::Expired);
        }
        if anchor.height <= view.head.height {
            view.anchor(anchor)?;
        }
        Ok(false)
    }

    fn finish_pending_head(
        &mut self,
        origin: Id,
        tip: Id,
        anchor: &Anchor,
        progressed: bool,
        outcome: Result<EvaluationProgress>,
    ) -> Result<EvaluationProgress> {
        let item = (origin, tip);
        let current = self.validation_anchor.as_ref() == Some(anchor)
            && check_native_anchor(&self.chain, anchor).is_ok();
        if !current || !self.pending_heads.contains(&item) {
            return match outcome {
                Ok(progress) => Ok(progress),
                Err(Error::View | Error::Expired | Error::CandidateRejected(_)) => {
                    Ok(EvaluationProgress::Pending)
                }
                Err(error) => Err(error),
            };
        }
        match &outcome {
            Ok(EvaluationProgress::Known) => {
                self.pending_heads.retain(|entry| *entry != item);
                if origin != tip {
                    self.retire_pending_origin(origin)?;
                }
            }
            Ok(EvaluationProgress::Missing(_)) if tip != origin => {
                self.pending_heads.retain(|entry| *entry != item);
                self.retire_pending_origin(origin)?;
            }
            Ok(EvaluationProgress::Pending) if !progressed => {
                self.pending_heads.retain(|entry| *entry != item);
                self.pending_heads.push_back(item);
            }
            Ok(EvaluationProgress::Pending | EvaluationProgress::Missing(_)) => {}
            Ok(EvaluationProgress::Ready(_)) => {
                self.pending_heads.retain(|entry| *entry != item);
            }
            Err(Error::Expired) => {
                self.pending_heads.retain(|entry| *entry != item);
                self.retire_pending_origin(origin)?;
            }
            Err(Error::View) => {
                if self.native_sync.is_syncing() {
                    return Err(Error::NativeUnavailable(
                        "Grin node is synchronizing".into(),
                    ));
                }
                if self.tasks.contains_key(&tip) {
                    return Err(Error::View);
                }
                self.reject_pending_head(origin, tip)?;
            }
            Err(Error::CandidateRejected(reason)) => {
                log::warn!(
                    "persisted pool head {} rejected: {reason}",
                    crate::objects::hex(&tip)
                );
                self.reject_pending_head(origin, tip)?;
            }
            Err(_) => {
                self.pending_heads.retain(|entry| *entry != item);
                self.pending_heads.push_back(item);
                return outcome;
            }
        }
        if self.best.is_none() && self.pending_heads.is_empty() {
            self.settle_empty_selection()?;
        } else if self.best.is_some() && self.pending_heads.is_empty() {
            if let Err(error) = self.expire_dormant_heads() {
                log::warn!("dormant head expiry deferred: {error}");
            }
        }
        self.publish_snapshot()?;
        match outcome {
            Ok(progress) => Ok(progress),
            Err(Error::View | Error::Expired | Error::CandidateRejected(_)) => {
                Ok(EvaluationProgress::Pending)
            }
            Err(error) => Err(error),
        }
    }

    fn reject_pending_head(&mut self, origin: Id, tip: Id) -> Result<()> {
        let item = (origin, tip);
        if self.best.is_some() {
            self.pending_heads.retain(|entry| *entry != item);
        } else if let Parent::Receipt(parent) = self.store.parent_hint(tip)? {
            if let Some(entry) = self.pending_heads.iter_mut().find(|entry| **entry == item) {
                *entry = (origin, parent);
            }
        } else {
            self.pending_heads.retain(|entry| *entry != item);
            self.retire_pending_origin(origin)?;
        }
        Ok(())
    }

    fn retire_pending_origin(&mut self, origin: Id) -> Result<()> {
        if self.store.revision()?.and_then(|revision| revision.tip) == Some(origin) {
            return Ok(());
        }
        self.store.retire_batch(&[origin])?;
        self.validated.remove(&origin);
        self.retained_scores.remove(&origin);
        Ok(())
    }

    fn settle_empty_selection(&mut self) -> Result<()> {
        let Some(anchor) = self.validation_anchor.clone() else {
            return Ok(());
        };
        let expected = self.store.revision()?;
        if expected
            .as_ref()
            .is_some_and(|revision| revision.anchor == anchor && revision.tip.is_none())
        {
            return Ok(());
        }
        if !self.store.heads()?.is_empty() && !self.pending_heads.is_empty() {
            return Ok(());
        }
        self.store
            .set_empty_selection(expected.as_ref(), &anchor, |anchor| {
                check_native_anchor(&self.chain, anchor)
            })?;
        self.validated.clear();
        self.retained_scores.clear();
        Ok(())
    }

    pub fn acquisition_heads(&self) -> Vec<Id> {
        let now = Instant::now();
        self.tasks
            .iter()
            .filter_map(|(&tip, task)| (task.in_flight || task.deadline > now).then_some(tip))
            .chain(self.pending_heads.iter().map(|(_, tip)| *tip))
            .collect::<BTreeSet<_>>()
            .into_iter()
            .collect()
    }

    pub(crate) fn indexed_dependency(&self, tip: Id) -> Option<Key> {
        self.tasks.get(&tip)?.waiting
    }

    pub(crate) fn check_download(
        &self,
        tip: Id,
        lease: &crate::network::download::Lease,
    ) -> Result<()> {
        let Some(owner) = lease.owner.as_ref() else {
            return Ok(());
        };
        let now = Instant::now();
        let current = self
            .tasks
            .get(&tip)
            .filter(|task| task.in_flight || task.deadline > now)
            .map(|task| &task.owner);
        if !current.is_some_and(|current| Arc::ptr_eq(owner, current)) {
            return Err(Error::Cancelled);
        }
        Ok(())
    }

    pub(crate) fn request_missing(
        &mut self,
        tip: Id,
        address: std::net::SocketAddr,
        missing: Key,
        cooldowns: &crate::network::download::Cooldowns,
    ) -> Result<Option<(crate::network::Message, crate::network::download::Lease)>> {
        use crate::network::{
            download::{Downloads, DEPENDENCY_LOOKAHEAD, KEYS_PER_PROVIDER},
            Message,
        };
        self.release_abandoned();
        if missing.kind == Kind::Transaction {
            self.ensure_view()?;
        }
        let task = self.tasks.get(&tip);
        let core = Key::new(Kind::Core, tip);
        let requested = if task.is_some_and(|task| task.native_retry_at.is_some()) {
            false
        } else {
            match task.and_then(|task| task.waiting) {
                Some(key) => missing == key,
                None => missing == core && !self.knows_head(tip),
            }
        };
        if !requested {
            return Ok(None);
        }
        let lineage = task.filter(|task| {
            missing.kind == Kind::Core
                && task
                    .session
                    .as_ref()
                    .is_some_and(Session::acquiring_lineage)
        });
        if let Some(task) = lineage {
            if let Some(mut lease) =
                Downloads::reserve(&self.downloads, address, vec![missing], cooldowns)
            {
                lease.owner = Some(task.owner.clone());
                return Ok(Some((Message::GetLineage(missing.id), lease)));
            }
        }
        let mut keys = vec![missing];
        {
            let mut seen = BTreeSet::from([missing]);
            if let Some(session) = task
                .and_then(|task| task.session.as_ref())
                .filter(|session| session.tip_anchor().is_some())
            {
                let reader = self.store.snapshot()?;
                let prefetch_lineage =
                    lineage.is_some_and(|task| self.best.is_none() && !task.critical);
                let related = session.prefetch_keys(
                    &reader,
                    &self.profile,
                    missing,
                    KEYS_PER_PROVIDER,
                    prefetch_lineage,
                );
                for key in related {
                    if !seen.insert(key) {
                        continue;
                    }
                    match reader.byte_length(key) {
                        Ok(_) => {}
                        Err(Error::Unavailable(_)) => {
                            keys.push(key);
                            if keys.len() == DEPENDENCY_LOOKAHEAD {
                                break;
                            }
                        }
                        Err(error) => return Err(error),
                    }
                }
            }
        }
        let lease = self.reserve_download(tip, address, keys, cooldowns)?;
        Ok(lease.map(|lease| (Message::Get(lease.keys().to_vec()), lease)))
    }

    pub(crate) fn reserve_download(
        &mut self,
        tip: Id,
        address: std::net::SocketAddr,
        keys: Vec<Key>,
        cooldowns: &crate::network::download::Cooldowns,
    ) -> Result<Option<crate::network::download::Lease>> {
        if self.tasks.get(&tip).is_some_and(|task| task.in_flight) {
            return Ok(None);
        }
        let task = self.tasks.get(&tip);
        if task.is_none() {
            let core = Key::new(Kind::Core, tip);
            if keys != [core] {
                return Err(Error::Cancelled);
            }
        }
        let Some(mut lease) =
            crate::network::download::Downloads::reserve(&self.downloads, address, keys, cooldowns)
        else {
            return Ok(None);
        };
        if let Some(task) = task {
            lease.owner = Some(task.owner.clone());
        }
        Ok(Some(lease))
    }
}
