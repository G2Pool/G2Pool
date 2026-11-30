use super::*;
use crate::consensus::Session;
use crate::storage::{
    sharechain::{ACQUISITION_LIFETIME, MAX_ACQUISITIONS},
    PinGuard,
};
use std::sync::Mutex;
use std::time::{Duration, Instant};

pub(super) const MAX_RECOVERY_QUEUE: usize = 4096;
pub(super) const NATIVE_RETRY_INITIAL: Duration = Duration::from_millis(250);
const MAX_RECOVERY_CANDIDATES: usize = 100_000;
const NATIVE_RETRY_MAX: Duration = Duration::from_secs(30);
const DEADLINE_RENEW_INTERVAL: u64 = 60;
const EVALUATION_RETRY: Duration = Duration::from_secs(60);

pub(super) struct Acquisition {
    pub(super) session: Session,
    pub(super) pins: Arc<PinGuard>,
    pub(super) deadline: u64,
    checked_at: i64,
    authenticated_tip: bool,
    recovery_origin: Option<Id>,
    pub(super) waiting: Option<AcquisitionWait>,
    reseed_on_resume: bool,
    yielded: bool,
    native_retry_at: Instant,
    native_retry_delay: Duration,
    pub(super) last_progress: Instant,
    pub(super) owner: Arc<()>,
    pub(super) critical: bool,
    low_priority: bool,
}
#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) enum AcquisitionWait {
    Object(Key),
    Native,
}

impl Acquisition {
    fn new(session: Session, pins: Arc<PinGuard>, deadline: u64, critical: bool) -> Self {
        let now = Instant::now();
        Self {
            session,
            pins,
            deadline,
            checked_at: i64::MIN,
            authenticated_tip: false,
            recovery_origin: None,
            waiting: None,
            reseed_on_resume: false,
            yielded: false,
            native_retry_at: now,
            native_retry_delay: NATIVE_RETRY_INITIAL,
            last_progress: now,
            owner: Arc::new(()),
            critical,
            low_priority: false,
        }
    }

    fn rebase(&mut self, view: &View<'_>) -> Result<()> {
        self.session.rebase(view)?;
        self.reseed_on_resume = false;
        // Retain the reason to retry even if native validation stopped before
        // authenticating a tip. Its old deadline need not delay the new view.
        self.reset_native_retry();
        Ok(())
    }
    fn reset_native_retry(&mut self) {
        self.native_retry_at = Instant::now();
        self.native_retry_delay = NATIVE_RETRY_INITIAL;
    }
    fn take_acquired(&mut self, missing: Option<Key>) -> BTreeSet<Key> {
        let mut pins = self.session.acquired();
        pins.extend(missing);
        pins
    }
}

pub(super) struct Running {
    pins: std::sync::Weak<PinGuard>,
    recovery_origin: Option<Id>,
    owner: std::sync::Weak<()>,
    critical: bool,
    low_priority: bool,
    deadline: u64,
}
pub(crate) enum PeerTurn {
    Idle,
    Fetch(Key),
    Validate(Box<Turn>),
}
pub(crate) struct Turn {
    tip: Id,
    _permit: Option<tokio::sync::OwnedSemaphorePermit>,
    expected: Revision,
    task: Acquisition,
    source: Option<crate::storage::ReadSource>,
    chain: Arc<Chain>,
    solutions: crate::mining::submission::Solutions,
    native_submissions: Option<std::sync::mpsc::SyncSender<grin_core::core::Block>>,
    winner_handoff: Option<WinnerHandoff>,
    profile: Profile,
    limits: Limits,
    cancel: Arc<AtomicBool>,
    staged_cores: Option<Arc<crate::native::VerifiedCores>>,
    candidate_checks: Arc<crate::native::CandidateChecks>,
    progressed: bool,
}
enum WinnerHandoff {
    Journaled { staged: bool },
    Submitted,
    Rejected(Error),
    Deferred(Error),
}
impl Turn {
    pub(crate) fn progressed(&self, outcome: &Result<EvaluationProgress>) -> bool {
        self.progressed
            || matches!(
                outcome,
                Ok(EvaluationProgress::Ready(_) | EvaluationProgress::Known)
            )
    }

    #[cfg(test)]
    pub(crate) fn has_native_winner(&self) -> bool {
        self.task.session.native_winner().is_some()
    }
    pub(crate) fn run(self) -> (Self, Result<EvaluationProgress>) {
        let (mut turn, outcome) = self.validate();
        turn.handoff_native_winner();
        (turn, outcome)
    }

    pub(crate) fn validate(mut self) -> (Self, Result<EvaluationProgress>) {
        let source = self.source.take().expect("unrun acquisition turn");
        if self.task.session.native_winner().is_some() {
            return (self, Ok(EvaluationProgress::Pending));
        }
        let progress = self.task.session.progress();
        let outcome = source.open().and_then(|source| {
            View::pin(
                &self.chain,
                self.profile.clone(),
                crate::unix_now_i64(),
            )
            .and_then(|view| {
                let view = view
                    .with_staged_cores(self.staged_cores.take())
                    .with_candidate_checks(self.candidate_checks.clone());
                self.task.checked_at = view.now;
                self.task
                    .session
                    .poll(&source, &view, self.limits.clone(), self.cancel.clone(), 64)
            })
        });
        let outcome = match outcome {
            // A queued turn may already have spent its reader's time slice.
            Err(Error::EvaluationTime) => Ok(EvaluationProgress::Pending),
            outcome => outcome,
        };
        self.progressed = matches!(&outcome, Ok(_) | Err(Error::NativeUnavailable(_)))
            && self.task.session.progress() != progress;
        if self.progressed {
            self.task.last_progress = Instant::now();
        }
        (self, outcome)
    }

    pub(crate) fn handoff_native_winner(&mut self) {
        let Some(winner) = self.task.session.native_winner() else {
            return;
        };
        // The owned turn keeps the acquisition live. The journal and Grin
        // submission can both run outside the node sequencer.
        self.winner_handoff = Some(match self.solutions.save_verified(winner) {
            Ok(staged) => {
                if let Some(submissions) = &self.native_submissions {
                    crate::mining::submission::forward_peer_winner(
                        &self.chain,
                        submissions,
                        winner.block.clone(),
                    );
                }
                WinnerHandoff::Journaled { staged }
            }
            Err(error) => {
                match crate::mining::submission::submit_native(&self.chain, winner.block.clone()) {
                    Ok(true) => {
                        log::warn!("peer solution submitted without a journal record: {error}");
                        WinnerHandoff::Submitted
                    }
                    Ok(false) => WinnerHandoff::Rejected(error),
                    Err(native_error) => {
                        log::error!(
                            "native winner journal and submission failed: {error}; {native_error}"
                        );
                        WinnerHandoff::Deferred(error)
                    }
                }
            }
        });
    }
}
pub struct Recovery {
    origin: Id,
    tip: Id,
    turn: Turn,
}
pub struct RecoveryResult {
    recovery: Recovery,
    outcome: Result<EvaluationProgress>,
}
impl RecoveryResult {
    pub(crate) fn progressed(&self) -> bool {
        self.recovery.turn.progressed(&self.outcome)
    }
}
fn queue_recovery(node: &mut Node, item: (Id, Id)) -> Result<()> {
    if node.recovery.contains(&item) {
        return Ok(());
    }
    if node.recovery.len() >= MAX_RECOVERY_QUEUE {
        return Err(Error::Capacity("recovery queue"));
    }
    node.recovery.push_back(item);
    Ok(())
}
impl Recovery {
    pub(crate) fn needs_mining_parent(&self) -> bool {
        self.turn.task.critical
    }

    pub fn run(mut self) -> RecoveryResult {
        let (turn, outcome) = self.turn.run();
        self.turn = turn;
        RecoveryResult {
            recovery: self,
            outcome,
        }
    }
}
impl Node {
    pub(super) fn set_task_waiting(&mut self, tip: Id, waiting: Option<AcquisitionWait>) {
        let Some(task) = self.tasks.get_mut(&tip) else {
            return;
        };
        let previous = std::mem::replace(&mut task.waiting, waiting);
        if previous == waiting {
            return;
        }
        self.unlink_waiting_key(tip, previous);
        if let Some(AcquisitionWait::Object(key)) = waiting {
            self.waiting_keys.entry(key).or_default().insert(tip);
        }
    }

    fn unlink_waiting_key(&mut self, tip: Id, waiting: Option<AcquisitionWait>) {
        if let Some(AcquisitionWait::Object(key)) = waiting {
            let tips = self.waiting_keys.get_mut(&key).expect("indexed waiting key");
            let removed = tips.remove(&tip);
            debug_assert!(removed);
            if tips.is_empty() {
                self.waiting_keys.remove(&key);
            }
        }
    }

    fn insert_task(&mut self, tip: Id, mut task: Acquisition) {
        let waiting = task.waiting.take();
        let previous = self.tasks.insert(tip, task);
        debug_assert!(previous.is_none());
        self.set_task_waiting(tip, waiting);
    }

    pub(super) fn remove_task(&mut self, tip: Id) -> Option<Acquisition> {
        let task = self.tasks.remove(&tip)?;
        self.unlink_waiting_key(tip, task.waiting);
        Some(task)
    }

    pub(crate) fn wake_waiting_keys(&mut self, keys: impl IntoIterator<Item = Key>) -> usize {
        let mut woken = 0;
        for key in keys {
            if let Some(tips) = self.waiting_keys.remove(&key) {
                for tip in tips {
                    let task = self
                        .tasks
                        .get_mut(&tip)
                        .expect("indexed waiting acquisition");
                    debug_assert!(task.waiting == Some(AcquisitionWait::Object(key)));
                    // Preserve the chance to reuse a checked lineage prefix
                    // when validation resumes after a missing core arrives.
                    task.reseed_on_resume = key.kind == Kind::Core;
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
        let tips: Vec<_> = self.tasks.keys().copied().collect();
        for tip in tips {
            let task = self.tasks.get_mut(&tip).unwrap();
            task.rebase(view)?;
            if matches!(task.waiting, Some(AcquisitionWait::Object(_))) {
                self.set_task_waiting(tip, None);
            }
        }
        Ok(())
    }

    #[cfg(test)]
    pub(super) fn assert_waiting_index_consistent(&self) {
        let mut expected = BTreeMap::<Key, BTreeSet<Id>>::new();
        for (&tip, task) in &self.tasks {
            if let Some(AcquisitionWait::Object(key)) = task.waiting {
                expected.entry(key).or_default().insert(tip);
            }
        }
        assert_eq!(self.waiting_keys, expected);
    }

    fn acquisition_satisfied(&self, tip: Id, task: &Acquisition, view: &View<'_>) -> Result<bool> {
        if self.best.is_some() && self.revision()?.anchor == view.head && self.knows_head(tip) {
            return Ok(true);
        }
        if let Some(anchor) = task.session.tip_anchor() {
            if anchor.height < self.profile.finance_low(view.head.height) {
                return Err(Error::Expired);
            }
            if anchor.height <= view.head.height {
                view.anchor(anchor)?;
            }
        }
        Ok(false)
    }
    pub(super) fn release_obsolete(&mut self) -> Result<()> {
        let view = self.view()?;
        let mut obsolete = Vec::new();
        for (tip, task) in &self.tasks {
            if task.session.native_winner().is_some() {
                continue;
            }
            match self.acquisition_satisfied(*tip, task, &view) {
                Ok(true) | Err(Error::View | Error::Expired) => obsolete.push(*tip),
                Ok(false) | Err(Error::NativeUnavailable(_)) => {}
                Err(error) => return Err(error),
            }
        }
        view.check()?;
        for tip in obsolete {
            self.remove_task(tip);
        }
        Ok(())
    }
    pub(super) fn release_abandoned(&mut self) {
        let now = crate::unix_now();
        let abandoned: Vec<_> = self
            .tasks
            .iter()
            .filter_map(|(&tip, task)| {
                // A stalled low-priority branch must eventually cede its sole slot.
                let stalled = task.low_priority
                    && matches!(task.waiting, Some(AcquisitionWait::Object(_)))
                    && !self.acquisition_can_wait(task);
                ((task.deadline <= now || stalled) && task.session.native_winner().is_none())
                    .then_some(tip)
            })
            .collect();
        for tip in abandoned {
            self.remove_task(tip);
        }
        self.running.retain(|_, task| task.pins.strong_count() != 0);
    }
    fn protect_with_room(
        &self,
        tip: Id,
        critical: bool,
        low_priority: bool,
        opening: bool,
    ) -> Result<Vec<Id>> {
        let count = self
            .tasks
            .iter()
            .filter(|(&id, task)| id != tip && (critical || !task.critical))
            .count()
            + self
                .running
                .iter()
                .filter(|(&id, task)| {
                    id != tip && (critical || !task.critical) && task.pins.strong_count() != 0
                })
                .count();
        let limit = MAX_ACQUISITIONS - usize::from(!critical);
        // One low-priority session may hold pins, without evicting ordinary work.
        if low_priority && (count >= limit || !self.low_priority_slot_available(tip)) {
            return Err(Error::Capacity("low-priority acquisition slot"));
        }
        if count < limit {
            return Ok(Vec::new());
        }
        // Give one cold join that verified its target time to find a donor.
        let protected = if !critical && opening && self.best.is_none() {
            let now = crate::unix_now();
            self.tasks
                .iter()
                .filter(|(id, task)| {
                    **id != tip
                        && task.deadline > now
                        && !task.critical
                        && task.session.native_winner().is_none()
                        && task.session.tip_has_assigned_target()
                        && self.acquisition_can_wait(task)
                })
                .min_by_key(|(_, task)| task.last_progress)
                .map(|(&id, _)| id)
        } else {
            None
        };
        let mut victims: Vec<_> = self
            .tasks
            .iter()
            .filter(|(&id, task)| {
                id != tip
                    && Some(id) != protected
                    && !task.critical
                    && task.session.native_winner().is_none()
            })
            .collect();
        victims.sort_by_key(|(_, task)| {
            (!task.low_priority, task.waiting.is_none(), task.last_progress)
        });
        let needed = count - limit + 1;
        if victims.len() < needed {
            return Err(Error::Capacity("acquisition capacity in use"));
        }
        let replaced = victims.into_iter().take(needed).map(|(&id, _)| id).collect();
        Ok(replaced)
    }

    pub(super) fn install_acquisition_pins(
        &mut self,
        tip: Id,
        keys: &BTreeSet<Key>,
        critical: bool,
        low_priority: bool,
    ) -> Result<Arc<PinGuard>> {
        let replaced = self.protect_with_room(tip, critical, low_priority, true)?;
        let limit = self.store.pin_key_limit();
        self.store.pins().check_replacing(tip, keys, limit, &replaced)?;
        for victim in replaced {
            self.remove_task(victim);
        }
        self.store.pins().pin(tip, keys, limit)
    }

    fn retain_acquisition(
        &mut self,
        tip: Id,
        mut task: Acquisition,
        fresh: &BTreeSet<Key>,
        progressed: bool,
    ) -> Result<()> {
        // Raw arrivals and retries retain their deadline.
        task.yielded = !progressed;
        if task.waiting != Some(AcquisitionWait::Native) {
            task.reset_native_retry();
        }
        let now = crate::unix_now();
        if task.deadline <= now {
            return Err(Error::Capacity("acquisition lifetime"));
        }
        let renewal_due = task.deadline.saturating_sub(now)
            <= ACQUISITION_LIFETIME - DEADLINE_RENEW_INTERVAL;
        if progressed
            && renewal_due
            && (!self.store.under_pressure()? || (task.authenticated_tip && self.best.is_none()))
        {
            task.deadline = task.deadline.max(now + ACQUISITION_LIFETIME);
        }
        let replaced = self.protect_with_room(tip, task.critical, task.low_priority, false)?;
        let limit = self.store.pin_key_limit();
        self.store.pins().check_replacing(tip, fresh, limit, &replaced)?;
        for victim in replaced {
            self.remove_task(victim);
        }
        task.pins.extend(fresh, limit)?;
        if let Some(AcquisitionWait::Object(key)) = task.waiting {
            // A download may have committed while the turn held an older snapshot.
            match self.store.byte_length(key) {
                Ok(_) => {
                    task.reseed_on_resume = key.kind == Kind::Core;
                    task.waiting = None;
                }
                Err(Error::Unavailable(_)) => {}
                Err(error) => return Err(error),
            }
        }
        self.insert_task(tip, task);
        Ok(())
    }
    #[cfg(test)]
    pub(crate) fn prepare_ordinary_acquisition(&mut self, tip: Id) -> Result<()> {
        self.prepare_acquisition(tip, false, false, false).map(|_| ())
    }

    fn prepare_acquisition(
        &mut self,
        tip: Id,
        critical: bool,
        retained: bool,
        low_priority: bool,
    ) -> Result<Revision> {
        let expected = self.revision()?;
        if let Some(task) = self.tasks.get(&tip) {
            let cursor = task.session.unseeded_cursor(&expected.anchor).filter(|_| {
                !critical
                    && !retained
                    && (task.reseed_on_resume
                        || matches!(task.waiting, Some(AcquisitionWait::Object(key)) if key.kind == Kind::Core))
            });
            if let Some(cursor) = cursor {
                if let Some(seed) =
                    self.seed_acquisition(tip, cursor, &expected.anchor, critical, retained)?
                {
                    self.tasks
                        .get_mut(&tip)
                        .unwrap()
                        .session
                        .restart_with_seed(seed);
                }
            }
        } else {
            if !critical
                && !retained
                && self.store.under_pressure()?
                && !self.extends_retained_branch(tip)?
            {
                return Err(Error::Capacity("storage pressure"));
            }
            let session = self
                .seed_acquisition(tip, tip, &expected.anchor, critical, retained)?
                .unwrap_or_else(|| {
                    Session::new(tip, expected.anchor.clone(), self.profile.pool_id)
                });
            let keys = BTreeSet::new();
            let pins = self.install_acquisition_pins(tip, &keys, critical, low_priority)?;
            let deadline = crate::unix_now() + ACQUISITION_LIFETIME;
            self.insert_task(tip, Acquisition::new(session, pins, deadline, critical));
        }
        let task = self.tasks.get_mut(&tip).unwrap();
        task.critical = critical;
        task.low_priority = low_priority;
        Ok(expected)
    }

    fn seed_acquisition(
        &self,
        tip: Id,
        cursor: Id,
        anchor: &Anchor,
        critical: bool,
        retained: bool,
    ) -> Result<Option<Session>> {
        let mut candidates = Vec::new();
        if let Some((_, facts)) = self
            .warm
            .as_ref()
            .filter(|(current, facts)| current == anchor && facts.branch().is_some())
        {
            candidates.push(facts);
        }
        if !critical && !retained {
            candidates.extend(
                self.tasks.values().filter_map(|task| task.session.ranked_facts(anchor)),
            );
        }
        if candidates.is_empty() {
            return Ok(None);
        }
        // The supplying branch can share a primary with another branch.
        let seed = |id| {
            let facts = candidates
                .iter()
                .find(|facts| facts.branch().is_some_and(|branch| branch.contains(&id)))?;
            let mut session = Session::new(tip, anchor.clone(), self.profile.pool_id);
            session.seed(facts);
            Some(session)
        };
        match seed(cursor) {
            Some(session) => Ok(Some(session)),
            None => self.find_cached_ancestor(cursor, seed),
        }
    }

    fn extends_retained_branch(&self, tip: Id) -> Result<bool> {
        if self.best.is_none() {
            return Ok(false);
        }
        Ok(self
            .find_cached_ancestor(tip, |parent| self.can_continue_from(parent).then_some(()))?
            .is_some())
    }

    fn find_cached_ancestor<T>(
        &self,
        mut tip: Id,
        mut found: impl FnMut(Id) -> Option<T>,
    ) -> Result<Option<T>> {
        for _ in 0..crate::network::CONTINUATION_CORES {
            match self.store.parent_hint(tip) {
                Ok(Parent::Receipt(parent)) => {
                    if let Some(value) = found(parent) {
                        return Ok(Some(value));
                    }
                    tip = parent;
                }
                Ok(Parent::Root(_)) | Err(Error::Unavailable(_)) => return Ok(None),
                Err(error) => return Err(error),
            }
        }
        Ok(None)
    }

    #[cfg(test)]
    pub(crate) fn take_turn(&mut self, tip: Id) -> Result<Option<Turn>> {
        self.take_turn_inner(tip, false, None)
    }
    fn evaluation_deferred(&self, tip: Id) -> bool {
        self.evaluation_retry
            .get(&tip)
            .is_some_and(|deadline| *deadline > Instant::now())
    }

    fn defer_evaluation(&mut self, tip: Id, error: &Error) {
        let now = Instant::now();
        self.evaluation_retry.retain(|_, retry| *retry > now);
        if self.evaluation_retry.len() == crate::network::MAX_TIPS {
            if let Some((&oldest, _)) = self.evaluation_retry.iter().min_by_key(|(_, retry)| *retry) {
                self.evaluation_retry.remove(&oldest);
            }
        }
        self.evaluation_retry.insert(tip, now + EVALUATION_RETRY);
        log::warn!(
            "pool tip {} evaluation deferred for {} seconds: {error}",
            crate::objects::hex(&tip),
            EVALUATION_RETRY.as_secs()
        );
    }

    pub(super) fn low_priority_slot_available(&self, tip: Id) -> bool {
        !self.tasks.iter().any(|(&id, task)| id != tip && task.low_priority)
            && !self.running.iter().any(|(&id, task)| {
                id != tip && task.low_priority && task.pins.strong_count() != 0
            })
    }

    pub(super) fn active_tip_is_low_priority(&self, tip: Id) -> Option<bool> {
        self.tasks.get(&tip).map(|task| task.low_priority).or_else(|| {
            self.running
                .get(&tip)
                .filter(|task| task.pins.strong_count() != 0)
                .map(|task| task.low_priority)
        })
    }

    fn cached_peer_tip_priority(&self, tip: Id) -> Result<PeerTipPriority> {
        if self.best.is_none() {
            return Ok(PeerTipPriority::Ordinary);
        }
        match self.store.read(Key::new(Kind::Core, tip)) {
            Ok(bytes) => self.peer_tip_priority(&bytes),
            Err(Error::Unavailable(_)) => Ok(PeerTipPriority::Ordinary),
            Err(error) => Err(error),
        }
    }

    pub(crate) fn peer_tip_is_low_priority(&self, tip: Id) -> Result<bool> {
        if self.has_pending_native_winner(tip) {
            return Ok(false);
        }
        match self.active_tip_is_low_priority(tip) {
            Some(low_priority) => Ok(low_priority),
            None => Ok(self.cached_peer_tip_priority(tip)? == PeerTipPriority::Low),
        }
    }

    pub(crate) fn prepare_peer_turn(&mut self, tip: Id) -> Result<PeerTurn> {
        self.release_abandoned();
        if !self.has_pending_native_winner(tip) {
            self.ensure_view()?;
            if self.knows_head(tip) || self.evaluation_deferred(tip) {
                return Ok(PeerTurn::Idle);
            }
            if let Some(key) = self.waiting_dependency(tip)? {
                return Ok(PeerTurn::Fetch(key));
            }
            let core = Key::new(Kind::Core, tip);
            match self.store.byte_length(core) {
                Ok(_) => {}
                Err(Error::Unavailable(_)) => return Ok(PeerTurn::Fetch(core)),
                Err(error) => return Err(error),
            }
        }
        match self.start_turn(tip, false, None) {
            Ok(Some(turn)) => Ok(PeerTurn::Validate(Box::new(turn))),
            Err(Error::Capacity("storage pressure")) if self.best.is_some() => {
                Ok(PeerTurn::Fetch(Key::new(Kind::Core, tip)))
            }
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
            .filter(|(_, task)| !task.critical && task.session.native_winner().is_none())
            .map(|(tip, _)| *tip)
            .collect();
        let pivot = tips.partition_point(|tip| Some(*tip) <= self.continuation_cursor);
        tips.rotate_left(pivot);
        tips.sort_by_key(|tip| self.tasks[tip].low_priority);
        for tip in tips {
            self.continuation_cursor = Some(tip);
            if self.waiting_dependency(tip)?.is_some() {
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
        if self.best.is_none() && !self.recovery.is_empty() {
            return Err(Error::View);
        }
        self.take_turn_inner(tip, true, None)
    }

    pub(crate) fn prepare_submission_recovery(&mut self) -> Result<Option<Recovery>> {
        self.ensure_view()?;
        if self.best.is_some() || self.recovery.is_empty() {
            return Ok(None);
        }
        self.prepare_recovery()?.map(Some).ok_or(Error::View)
    }

    fn take_turn_inner(
        &mut self,
        tip: Id,
        critical: bool,
        recovery_origin: Option<Id>,
    ) -> Result<Option<Turn>> {
        if recovery_origin.is_none() {
            self.release_abandoned();
            if !self.has_pending_native_winner(tip) {
                self.ensure_view()?;
            }
        }
        self.start_turn(tip, critical, recovery_origin)
    }
    fn start_turn(
        &mut self,
        tip: Id,
        critical: bool,
        recovery_origin: Option<Id>,
    ) -> Result<Option<Turn>> {
        let local_submission = critical && recovery_origin.is_none();
        if !local_submission && self.evaluation_deferred(tip) && !self.has_pending_native_winner(tip) {
            return Ok(None);
        }
        let fresh = !self.tasks.contains_key(&tip);
        let mut low_priority = false;
        if !critical && recovery_origin.is_none() && !self.has_pending_native_winner(tip) {
            low_priority = if fresh {
                match self.cached_peer_tip_priority(tip)? {
                    PeerTipPriority::Ordinary => false,
                    PeerTipPriority::Low => true,
                    PeerTipPriority::OutsideHorizon => return Ok(None),
                }
            } else {
                self.tasks[&tip].low_priority
            };
            // Finish runnable work before opening another ordinary session.
            // A native advance can make several retained sessions runnable
            // at once, so any existing one can take the next ordinary turn.
            // A low-priority turn never owns the ordinary evaluator.
            if self.running.values().any(|turn| !turn.critical && !turn.low_priority) {
                return Ok(None);
            }
            if fresh || low_priority {
                for (&other, task) in &self.tasks {
                    if !task.critical
                        && !task.low_priority
                        && !task.yielded
                        && task.session.native_winner().is_none()
                        && task.waiting != Some(AcquisitionWait::Native)
                        && self.indexed_dependency(other).is_none()
                    {
                        return Ok(None);
                    }
                }
            }
            // Peers can fetch dependencies for stored heads, but recovery owns
            // their evaluation and the eventual retirement of their origins.
            let queued = self.recovery.iter().any(|&(_, next)| next == tip);
            let restoring = self.best.is_none()
                && (self
                    .running
                    .values()
                    .any(|task| task.recovery_origin.is_some())
                    || self.recovery.iter().any(|&(_, next)| {
                        !self.evaluation_deferred(next)
                            && self
                                .tasks
                                .get(&next)
                                .is_none_or(|task| task.waiting.is_none() && !task.yielded)
                    }));
            if queued || restoring {
                return Ok(None);
            }
        }
        if self.running.contains_key(&tip) {
            return Ok(None);
        }
        if self.tasks.get(&tip).is_some_and(|task| {
            task.critical && !critical
                || (!local_submission
                    && task.waiting == Some(AcquisitionWait::Native)
                    && task.native_retry_at > Instant::now())
        }) {
            return Ok(None);
        }
        let permit = if critical {
            None
        } else {
            let permit = if low_priority {
                self.low_priority_work.clone().try_acquire_owned().ok()
            } else {
                self.peer_work.acquire()
            };
            let Some(permit) = permit else {
                return Ok(None);
            };
            Some(permit)
        };
        let expected =
            self.prepare_acquisition(tip, critical, recovery_origin.is_some(), low_priority)?;
        if fresh && !critical && !low_priority && recovery_origin.is_none() {
            // A no-progress quantum may admit one newer tip. Once it does,
            // return ordinary ownership to retained sessions so a stream of
            // fresh announcements cannot starve the older candidate.
            for (&other, task) in &mut self.tasks {
                if !self.recovery.iter().any(|&(_, next)| next == other) {
                    task.yielded = false;
                }
            }
        }
        let source = self.store.read_source()?;
        let mut task = self.remove_task(tip).unwrap();
        task.waiting = None;
        task.reseed_on_resume = false;
        task.recovery_origin = recovery_origin;
        self.running.insert(
            tip,
            Running {
                pins: Arc::downgrade(&task.pins),
                recovery_origin: task.recovery_origin,
                owner: Arc::downgrade(&task.owner),
                critical,
                low_priority,
                deadline: task.deadline,
            },
        );
        Ok(Some(Turn {
            tip,
            _permit: permit,
            expected,
            task,
            source: Some(source),
            chain: self.chain.clone(),
            solutions: crate::mining::submission::Solutions::new(&self.store),
            native_submissions: self.native_submissions.clone(),
            winner_handoff: None,
            profile: self.profile.clone(),
            limits: self.limits.clone(),
            cancel: self.cancel.clone(),
            staged_cores: self.staged_cores.clone(),
            candidate_checks: self.candidate_checks.clone(),
            progressed: false,
        }))
    }
    pub(crate) fn finish_turn(
        &mut self,
        turn: Turn,
        outcome: Result<EvaluationProgress>,
    ) -> Result<EvaluationProgress> {
        let tip = turn.tip;
        let result = self.finish_turn_inner(turn, outcome);
        if matches!(&result, Ok(EvaluationProgress::Pending))
            || self.running.get(&tip).is_none_or(|slot| slot.pins.strong_count() == 0)
        {
            self.acquisition_wake.notify_one();
        }
        result
    }

    fn finish_turn_inner(
        &mut self,
        mut turn: Turn,
        outcome: Result<EvaluationProgress>,
    ) -> Result<EvaluationProgress> {
        drop(turn.source.take());
        // Record authentication even when the rest of the turn waits on Grin.
        turn.task.authenticated_tip |= turn.task.session.tip_anchor().is_some();
        debug_assert_eq!(
            turn.winner_handoff.is_some(),
            turn.task.session.native_winner().is_some()
        );
        let journaled = match turn.winner_handoff.take() {
            Some(WinnerHandoff::Journaled { staged }) => {
                if staged {
                    let winner = turn.task.session.native_winner().expect("journaled winner");
                    self.wake_waiting_keys(winner.objects.iter().map(|object| object.key));
                }
                true
            }
            Some(WinnerHandoff::Submitted) | None => false,
            Some(WinnerHandoff::Rejected(error)) => {
                self.running.remove(&turn.tip);
                return Err(error);
            }
            Some(WinnerHandoff::Deferred(error)) => {
                let tip = turn.tip;
                self.running.remove(&tip);
                let fresh = turn.task.take_acquired(None);
                // Keep the owned block and its existing pins if it cannot acquire more.
                if let Err(pin_error) = turn.task.pins.extend(&fresh, self.store.pin_key_limit()) {
                    log::error!("native winner dependency retention failed: {pin_error}");
                }
                self.insert_task(tip, turn.task);
                return Err(error);
            }
        };
        turn.task.session.clear_native_winner();
        if matches!(&outcome, Err(Error::NativeUnavailable(_))) && !self.native_sync.is_syncing() {
            self.defer_native_turn(turn)?;
            return outcome.map(|_| EvaluationProgress::Pending);
        }
        let tip = turn.tip;
        let result = match self.ensure_view() {
            Ok(()) => {
                self.running.remove(&tip);
                match self.finish_acquisition(
                    tip,
                    turn.expected,
                    turn.task,
                    outcome,
                    turn.progressed,
                ) {
                    ready @ Ok(EvaluationProgress::Ready(_)) => ready,
                    result => self.release_unretained(tip, result),
                }
            }
            Err(error @ (Error::View | Error::NativeUnavailable(_)))
                if !self.native_sync.is_syncing() =>
            {
                self.defer_native_turn(turn).and(Err(error))
            }
            Err(error) => Err(error),
        };
        match result {
            // A native winner can outlive its acquisition deadline. Once
            // journaled, replay owns the block and the share accounting.
            Err(Error::Cancelled | Error::Capacity("acquisition lifetime")) if journaled => {
                Ok(EvaluationProgress::Pending)
            }
            result => result,
        }
    }
    fn release_unretained<T>(&mut self, tip: Id, result: Result<T>) -> Result<T> {
        if !self.tasks.contains_key(&tip) {
            if let Err(error @ Error::CandidateRejected(_)) = &result {
                self.defer_evaluation(tip, error);
            }
        }
        result
    }
    fn defer_native_turn(&mut self, turn: Turn) -> Result<()> {
        let tip = turn.tip;
        self.running.remove(&tip);
        let mut task = turn.task;
        let fresh = task.take_acquired(None);
        let result = self.retain_native_acquisition(tip, task, &fresh, turn.progressed);
        self.release_unretained(tip, result)
    }
    fn retain_native_acquisition(
        &mut self,
        tip: Id,
        mut task: Acquisition,
        fresh: &BTreeSet<Key>,
        progressed: bool,
    ) -> Result<()> {
        task.waiting = Some(AcquisitionWait::Native);
        task.native_retry_at = Instant::now() + task.native_retry_delay;
        task.native_retry_delay = task
            .native_retry_delay
            .saturating_mul(2)
            .min(NATIVE_RETRY_MAX);
        self.retain_acquisition(tip, task, fresh, progressed)
    }
    fn finish_acquisition(
        &mut self,
        tip: Id,
        previous: Revision,
        mut task: Acquisition,
        outcome: Result<EvaluationProgress>,
        progressed: bool,
    ) -> Result<EvaluationProgress> {
        let mut fresh = task.take_acquired(match &outcome {
            Ok(EvaluationProgress::Missing(key)) => Some(*key),
            _ => None,
        });
        let context = self.view().and_then(|view| {
            let satisfied = self.acquisition_satisfied(tip, &task, &view);
            view.check_anchor_view()?;
            Ok((view, satisfied?))
        });
        let (view, satisfied) = match context {
            Err(error @ Error::NativeUnavailable(_)) if !self.native_sync.is_syncing() => {
                self.retain_native_acquisition(tip, task, &fresh, progressed)?;
                return Err(error);
            }
            context => context?,
        };
        if satisfied {
            return Ok(EvaluationProgress::Known);
        }
        if task.deadline <= crate::unix_now() {
            return Err(Error::Capacity("acquisition lifetime"));
        }
        if view.head != previous.anchor || view.now < task.checked_at {
            self.retain_acquisition(tip, task, &fresh, progressed)?;
            self.ensure_view()?;
            return Ok(EvaluationProgress::Pending);
        }
        let expected = self.revision()?;
        if expected.anchor != previous.anchor {
            self.retain_acquisition(tip, task, &fresh, progressed)?;
            return Ok(EvaluationProgress::Pending);
        }
        let progress = outcome?;
        task.waiting = match &progress {
            EvaluationProgress::Missing(key) => Some(AcquisitionWait::Object(*key)),
            _ => None,
        };
        if let EvaluationProgress::Ready(result) = &progress {
            let facts = task.session.facts();
            let now = view.now;
            let publication = (|| {
                let (score, choose) =
                    self.score_candidate(result.tip, &facts, &expected.anchor, task.checked_at)?;
                let replaced = task.recovery_origin.or_else(|| {
                    self.weaker_alternative_at_capacity(result, &score, now, choose)
                });
                self.store.promote_replacing(
                    &expected,
                    result,
                    choose,
                    replaced,
                )?;
                Ok((score, choose))
            })();
            let (score, choose) = match publication {
                Ok(scored) => scored,
                Err(Error::Unavailable(key))
                    if result.required.contains(&key) || key.kind == Kind::CouponPage =>
                {
                    // The evaluator may have seen a dependency in its snapshot
                    // before its guard acquired that key.
                    task.waiting = Some(AcquisitionWait::Object(key));
                    fresh.extend(task.take_acquired(Some(key)));
                    self.retain_acquisition(tip, task, &fresh, progressed)?;
                    return Ok(EvaluationProgress::Missing(key));
                }
                Err(Error::View) => {
                    // Scoring or the final publication fence raced a view change.
                    self.retain_acquisition(tip, task, &fresh, progressed)?;
                    return Err(Error::View);
                }
                Err(error @ Error::NativeUnavailable(_)) if !self.native_sync.is_syncing() => {
                    self.retain_native_acquisition(tip, task, &fresh, progressed)?;
                    return Err(error);
                }
                Err(error) => return Err(error),
            };
            self.retained_scores.insert(tip, score);
            self.evaluation_retry.remove(&tip);
            self.validated.insert(tip);
            if choose {
                self.best = Some(tip);
                self.warm = Some((result.anchor.clone(), facts));
            }
            self.publish_snapshot()?;
        } else {
            self.retain_acquisition(tip, task, &fresh, progressed)?;
            if matches!(progress, EvaluationProgress::Missing(_))
                && self.indexed_dependency(tip).is_none()
            {
                return Ok(EvaluationProgress::Pending);
            }
        }
        Ok(progress)
    }
    pub fn prepare_recovery(&mut self) -> Result<Option<Recovery>> {
        self.release_abandoned();
        self.ensure_view()?;
        if self
            .running
            .values()
            .any(|task| task.recovery_origin.is_some())
        {
            return Ok(None);
        }
        let needs_mining_parent = self.best.is_none();
        if !needs_mining_parent {
            // Deferred alternatives stay stored for reconsideration on the
            // next native advance, but need no replay at this head.
            let mut recovery = std::mem::take(&mut self.recovery);
            recovery.retain(|(origin, tip)| origin == tip && !self.defers_head(*tip));
            self.recovery = recovery;
        }
        let mut deferred = None;
        for index in 0..self.recovery.len() {
            let (origin, tip) = self.recovery[index];
            if self.waiting_dependency(tip)?.is_some() {
                continue;
            }
            match self.take_turn_inner(tip, needs_mining_parent, Some(origin)) {
                Ok(Some(turn)) => return Ok(Some(Recovery { origin, tip, turn })),
                Ok(None) => {}
                Err(error @ Error::Capacity(_)) => deferred = Some(error),
                Err(error) => return Err(error),
            }
        }
        deferred.map_or(Ok(None), Err)
    }
    pub fn finish_recovery(&mut self, result: RecoveryResult) -> Result<()> {
        let tip = result.recovery.tip;
        let outcome = self.finish_recovery_inner(result);
        self.release_critical(tip)?;
        outcome
    }
    fn finish_recovery_inner(&mut self, result: RecoveryResult) -> Result<()> {
        let RecoveryResult {
            recovery: Recovery { origin, tip, turn },
            outcome,
        } = result;
        let anchor = turn.expected.anchor.clone();
        let progressed = turn.progressed;
        let item = (origin, tip);
        let outcome = self.finish_turn(turn, outcome);
        let current = self.revision()?.anchor == anchor && self.view()?.head == anchor;
        if !current || !self.recovery.contains(&item) {
            return match outcome {
                Ok(_) | Err(Error::View | Error::Expired) => Ok(()),
                Err(error) => Err(error),
            };
        }
        match outcome {
            Ok(EvaluationProgress::Known) => {
                if origin != tip && self.revision()?.tip != Some(origin) {
                    self.store.retire(origin)?;
                }
                self.recovery.retain(|entry| *entry != item);
            }
            Ok(EvaluationProgress::Missing(_)) if tip != origin => {
                if self.best.is_none() && self.recovery_seen.len() < MAX_RECOVERY_CANDIDATES {
                    let checkpoint = self.store.rollback_tip()?;
                    if let Some(checkpoint) = checkpoint.filter(|checkpoint| {
                        *checkpoint != tip && *checkpoint != origin && self.recovery_seen.insert(*checkpoint)
                    }) {
                        // The pruned ancestry may no longer lead to the
                        // independently retained checkpoint. Replay it before
                        // retiring the displaced head and resuming root work.
                        *self.recovery.iter_mut().find(|entry| **entry == item).unwrap() =
                            (origin, checkpoint);
                        return self.publish_snapshot();
                    }
                }
                // The displaced head must stop gating mining. The ancestor
                // can finish through ordinary peer acquisition using the
                // lease that already owns its checked material.
                if let Err(error) = self.store.retire(origin) {
                    // Retry retirement on the next recovery turn.
                    self.set_task_waiting(tip, None);
                    return Err(error);
                }
                self.recovery.retain(|entry| *entry != item);
            }
            Ok(EvaluationProgress::Pending) if !progressed => {
                // A completed quantum keeps the incumbent's priority. Yield
                // the queue position only when that quantum made no progress.
                self.recovery.retain(|entry| *entry != item);
                queue_recovery(self, item)?;
            }
            Ok(EvaluationProgress::Pending | EvaluationProgress::Missing(_)) => {}
            Ok(EvaluationProgress::Ready(_)) => {
                self.recovery.retain(|entry| *entry != item);
            }
            Err(Error::Expired) => {
                self.store.retire(origin)?;
                self.recovery.retain(|item| *item != (origin, tip));
            }
            Err(Error::View) => {
                if self.native_sync.is_syncing() {
                    return Err(Error::NativeUnavailable(
                        "Grin node is synchronizing".into(),
                    ));
                }
                if self.tasks.contains_key(&tip) {
                    // The retained candidate still needs branch comparison.
                    return Err(Error::View);
                }
                if self.best.is_some() {
                    // This branch may become usable on a later native fork.
                    // A current parent is already available for mining.
                    self.recovery.retain(|entry| *entry != item);
                } else {
                    self.recovery_seen.insert(tip);
                    if self.recovery_seen.len() > MAX_RECOVERY_CANDIDATES {
                        return Err(Error::Capacity("recovery candidates"));
                    }
                    if let Parent::Receipt(parent) = self.store.parent_hint(tip)? {
                        if let Some(entry) = self.recovery.iter_mut().find(|entry| **entry == item)
                        {
                            *entry = (origin, parent);
                        }
                    } else {
                        self.store.retire(origin)?;
                        self.recovery.retain(|entry| *entry != item);
                    }
                }
            }
            Err(error) => {
                self.recovery.retain(|entry| *entry != item);
                queue_recovery(self, item)?;
                return Err(error);
            }
        }
        if self.best.is_some() && self.recovery.is_empty() {
            if let Err(error) = self.expire_dormant_heads() {
                log::warn!("dormant head expiry deferred: {error}");
            }
        }
        self.publish_snapshot()
    }
    pub fn acquisition_heads(&self) -> Result<Vec<Id>> {
        let now = crate::unix_now();
        Ok(self
            .tasks
            .iter()
            .filter_map(|(&tip, task)| {
                (task.deadline > now || task.session.native_winner().is_some()).then_some(tip)
            })
            .chain(self.running.iter().filter_map(|(&tip, task)| {
                (task.deadline > now && task.pins.strong_count() != 0).then_some(tip)
            }))
            .chain(self.recovery.iter().map(|(_, tip)| *tip))
            .collect::<BTreeSet<_>>()
            .into_iter()
            .collect())
    }
    #[cfg(test)]
    pub(crate) fn active_acquisition_pins(&self) -> Vec<Id> {
        self.store.pins().tips()
    }
    #[cfg(test)]
    pub(crate) fn expire_acquisition_for_test(&mut self, tip: Id) {
        if let Some(task) = self.tasks.get_mut(&tip) {
            task.deadline = 0;
        }
    }
    pub(crate) fn has_pending_native_winner(&self, tip: Id) -> bool {
        self.tasks
            .get(&tip)
            .is_some_and(|task| task.session.native_winner().is_some())
    }
    pub(crate) fn retry_native_winners(node: &Arc<Mutex<Self>>) -> Result<()> {
        // Use the same bounded acquisition handoff even with no pool peers.
        let tips: Vec<_> = node
            .lock()
            .map_err(|_| Error::Invalid("node poisoned"))?
            .tasks
            .iter()
            .filter_map(|(tip, task)| task.session.native_winner().is_some().then_some(*tip))
            .collect();
        let mut failure = None;
        for tip in tips {
            let result = (|| {
                let turn = {
                    let mut node = node.lock().map_err(|_| Error::Invalid("node poisoned"))?;
                    if !node.has_pending_native_winner(tip) {
                        return Ok(());
                    }
                    node.take_turn_inner(tip, false, None)?
                };
                if let Some(turn) = turn {
                    let (turn, outcome) = turn.run();
                    node.lock()
                        .map_err(|_| Error::Invalid("node poisoned"))?
                        .finish_turn(turn, outcome)?;
                }
                Ok(())
            })();
            if let Err(error) = result {
                failure.get_or_insert(error);
            }
        }
        failure.map_or(Ok(()), Err)
    }
    #[cfg(test)]
    pub(crate) fn waiting_for(&mut self, tip: Id) -> Result<Option<Key>> {
        self.release_abandoned();
        if self.has_pending_native_winner(tip) {
            return Ok(None);
        }
        self.ensure_view()?;
        self.waiting_dependency(tip)
    }

    fn waiting_dependency(&mut self, tip: Id) -> Result<Option<Key>> {
        let missing = self.indexed_dependency(tip);
        // Unit fixtures can write directly to the store and bypass the index.
        #[cfg(test)]
        if let Some(key) = missing {
            match self.store.byte_length(key) {
                Ok(_) => {
                    self.wake_waiting_keys([key]);
                    return Ok(None);
                }
                Err(Error::Unavailable(_)) => {}
                Err(error) => return Err(error),
            }
        }
        Ok(missing)
    }

    fn indexed_dependency(&self, tip: Id) -> Option<Key> {
        match self.tasks.get(&tip)?.waiting {
            Some(AcquisitionWait::Object(key)) => Some(key),
            _ => None,
        }
    }
    pub(crate) fn release_critical(&mut self, tip: Id) -> Result<()> {
        self.release_abandoned();
        if let Some(task) = self
            .tasks
            .get_mut(&tip)
            .filter(|task| task.session.native_winner().is_some())
        {
            task.critical = false;
            return Ok(());
        }
        if !self.tasks.get(&tip).is_some_and(|task| task.critical) {
            return Ok(());
        }
        if let Some(mut task) = self.remove_task(tip) {
            let yielded = task.yielded;
            task.critical = false;
            self.retain_acquisition(tip, task, &BTreeSet::new(), false)?;
            if let Some(task) = self.tasks.get_mut(&tip) {
                task.yielded = yielded;
            }
        }
        Ok(())
    }
    pub(crate) fn check_download(
        &self,
        tip: Id,
        lease: &crate::network::download::Lease,
    ) -> Result<()> {
        let Some(owner) = lease.owner.as_ref() else {
            // An initial probe owns no evaluator and cannot resurrect one.
            return Ok(());
        };
        let now = crate::unix_now();
        let current = self
            .tasks
            .get(&tip)
            .filter(|task| task.deadline > now)
            .map(|task| task.owner.clone())
            .or_else(|| {
                self.running
                    .get(&tip)
                    .filter(|task| task.deadline > now && task.pins.strong_count() != 0)
                    .and_then(|task| task.owner.upgrade())
            });
        if !current
            .as_ref()
            .is_some_and(|current| Arc::ptr_eq(owner, current))
        {
            return Err(Error::Cancelled);
        }
        Ok(())
    }

    fn acquisition_can_wait(&self, task: &Acquisition) -> bool {
        use crate::network::{BASE_BULK_REQUEST_TIMEOUT, BULK_REQUEST_TIMEOUT};

        let idle = task.last_progress.elapsed();
        // Give idle sessions time to find an alternate. Extend that grace
        // only while a request still owns the exact missing object.
        if idle < BASE_BULK_REQUEST_TIMEOUT * 2 {
            return true;
        }
        let Some(AcquisitionWait::Object(key)) = task.waiting else {
            return false;
        };
        idle < BULK_REQUEST_TIMEOUT * 2
            && self
                .downloads
                .lock()
                .unwrap_or_else(|error| error.into_inner())
                .has_lease(key)
    }

    pub(super) fn stage_acquisition_reply(&mut self, tip: Id, objects: &[Object]) -> Result<()> {
        let (pins, deadline) = if let Some(task) = self.tasks.get(&tip) {
            (task.pins.clone(), task.deadline)
        } else if let Some(task) = self.running.get(&tip) {
            (task.pins.upgrade().ok_or(Error::Cancelled)?, task.deadline)
        } else {
            return Err(Error::Cancelled);
        };
        if deadline <= crate::unix_now() {
            return Err(Error::Cancelled);
        }
        let keys: BTreeSet<_> = objects.iter().map(|object| object.key).collect();
        let limit = self.store.pin_key_limit();
        self.store.pins().check_replacing(tip, &keys, limit, &[])?;
        self.store.stage_checked(objects)?;
        self.wake_waiting_keys(keys.iter().copied());
        pins.extend(&keys, limit)
    }

    pub(crate) fn request_missing(
        &mut self,
        tip: Id,
        address: std::net::SocketAddr,
        missing: Key,
    ) -> Result<Option<(crate::network::Message, crate::network::download::Lease)>> {
        use crate::network::{
            download::{Downloads, COMMITTED_KEYS_PER_PROVIDER, DEPENDENCY_LOOKAHEAD},
            Message,
        };
        self.release_abandoned();
        // Refresh a winner's exact transaction wait if Grin has accepted
        // new blocks since the turn that reported the missing body.
        if missing.kind == Kind::Transaction {
            self.ensure_view()?;
        }
        if self.evaluation_deferred(tip) {
            return Ok(None);
        }
        let task = self.tasks.get(&tip);
        let core = Key::new(Kind::Core, tip);
        let requested = match task.and_then(|task| task.waiting) {
            Some(AcquisitionWait::Object(key)) => missing == key,
            Some(AcquisitionWait::Native) => false,
            None => missing == core && !self.knows_head(tip),
        };
        if !requested {
            return Ok(None);
        }
        if task.is_some_and(|task| task.low_priority) {
            // A speculative branch needs its blocking object, while ordinary
            // sync gets the per-provider allowance for batching and lookahead.
            return Ok(self.reserve_download(tip, address, vec![missing])?.map(|lease| {
                (Message::Get(lease.keys().to_vec()), lease)
            }));
        }
        let lineage =
            task.filter(|task| missing.kind == Kind::Core && task.session.acquiring_lineage());
        if let Some(task) = lineage {
            if let Some(mut lease) = Downloads::reserve_lineage(&self.downloads, address, missing) {
                lease.owner = Some(task.owner.clone());
                let request = if lease.lineage {
                    Message::GetLineage(missing.id)
                } else {
                    Message::Get(vec![missing])
                };
                return Ok(Some((request, lease)));
            }
        }
        let mut keys = vec![missing];
        {
            let mut seen = BTreeSet::from([missing]);
            if let Some(task) = task.filter(|task| task.session.tip_anchor().is_some()) {
                let reader = self.store.read_source()?.open()?;
                // Fill the two providers' request budgets with distinct
                // append proofs first when a proof is the blocking key.
                let related = task.session.reward_append_lookahead(missing).chain(
                    task.session
                        .related_dependencies(missing, COMMITTED_KEYS_PER_PROVIDER),
                );
                let lookahead = matches!(missing.kind, Kind::Inventory | Kind::CouponPage);
                // Follow bounded catalogue hints only after the active scan's
                // pages. The evaluator still authenticates every dependency.
                let related = related.chain(
                    lookahead
                        .then(|| {
                            task.session
                                .catalogue_lookahead(&reader, COMMITTED_KEYS_PER_PROVIDER)
                        })
                        .into_iter()
                        .flatten(),
                );
                // A second cold-join route can prefetch from the previous
                // authenticated batch while retarget ancestry is arriving.
                let prior_batch = lineage
                    .filter(|task| self.best.is_none() && !task.critical)
                    .zip(self.staged_cores.as_deref());
                let related = related.chain(prior_batch.into_iter().flat_map(|(task, batch)| {
                    task.session.lineage_prerequisites(&self.profile, batch)
                }));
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
        let batch = keys.len() > 1;
        let lease = match self.reserve_download(tip, address, keys) {
            // Storage may have room to protect only the required key.
            Err(Error::Capacity(_)) if batch => self.reserve_download(tip, address, vec![missing]),
            result => result,
        }?;
        Ok(lease.map(|lease| {
            let message = if lease.lineage {
                Message::GetContinuation(self.continuation_parents(lease.keys()[0].id))
            } else {
                Message::Get(lease.keys().to_vec())
            };
            (message, lease)
        }))
    }
    pub(crate) fn reserve_download(
        &mut self,
        tip: Id,
        address: std::net::SocketAddr,
        keys: Vec<Key>,
    ) -> Result<Option<crate::network::download::Lease>> {
        // A running evaluator owns its membership accounting. Requests
        // issued before it started may still deliver to the same owner.
        if self.running.contains_key(&tip) {
            return Ok(None);
        }
        let task = self.tasks.get(&tip);
        if task.is_none() {
            let core = Key::new(Kind::Core, tip);
            if keys != [core] {
                return Err(Error::Cancelled);
            }
            if self.store.under_pressure()? {
                let selected = self.best.ok_or(Error::Capacity("storage pressure"))?;
                return Ok(crate::network::download::Downloads::reserve_continuation(
                    &self.downloads,
                    address,
                    Key::new(Kind::Core, selected),
                ));
            }
        }
        let committed = task.is_some_and(|task| task.session.tip_anchor().is_some());
        let Some(mut lease) =
            crate::network::download::Downloads::reserve(&self.downloads, address, keys, committed)
        else {
            return Ok(None);
        };
        if let Some(task) = task {
            lease.owner = Some(task.owner.clone());
        }
        Ok(Some(lease))
    }
}

#[cfg(test)]
#[path = "acquisition_tests.rs"]
mod tests;
