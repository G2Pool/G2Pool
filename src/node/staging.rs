use super::*;
use crate::{limits::Budget, native::VerifiedCores};

pub(crate) struct Stage {
    core_stage: Option<CoreStage>,
    limits: Limits,
    cancel: Arc<AtomicBool>,
    objects: Vec<Object>,
}

struct CoreStage {
    _permit: Option<tokio::sync::OwnedSemaphorePermit>,
    chain: Arc<Chain>,
    profile: Profile,
}

#[derive(Debug)]
pub(crate) struct VerifiedStage {
    cores: Option<VerifiedCores>,
    objects: Vec<Object>,
}

fn package_bytes(objects: &[Object]) -> Result<usize> {
    if objects.len() > 65536 {
        return Err(Error::Capacity("incoming package"));
    }
    if objects
        .iter()
        .map(|object| object.key)
        .collect::<BTreeSet<_>>()
        .len()
        != objects.len()
    {
        return Err(Error::Invalid("duplicate package key"));
    }
    objects.iter().try_fold(0usize, |bytes, object| {
        bytes
            .checked_add(object.bytes.len())
            .filter(|bytes| *bytes <= 64 * 1024 * 1024)
            .ok_or(Error::Capacity("incoming package"))
    })
}

impl Stage {
    pub(crate) fn run(self) -> Result<VerifiedStage> {
        let view = self
            .core_stage
            .as_ref()
            .map(|stage| {
                View::pin(&stage.chain, stage.profile.clone(), crate::unix_now_i64())
            })
            .transpose()?;
        let mut cores = view.as_ref().map(VerifiedCores::new);
        let budget = Budget::new(self.limits, self.cancel);
        for object in &self.objects {
            budget.check()?;
            if object.key.kind == Kind::Core {
                cores.as_mut().expect("core stage").check(
                    object.key.id,
                    object.bytes.clone(),
                    view.as_ref().expect("core view"),
                )?;
            } else {
                Key::checked(object.key.kind, object.key.id, &object.bytes)?;
            }
        }
        if let Some(view) = view {
            view.check()?;
        }
        budget.check()?;
        Ok(VerifiedStage {
            cores,
            objects: self.objects,
        })
    }
}

impl Node {
    pub(crate) fn prepare_download_stage(
        &self,
        objects: Vec<Object>,
        tip: Id,
        lease: &crate::network::download::Lease,
    ) -> Result<Stage> {
        self.check_download(tip, lease)?;
        let priority = self.download_tip_priority(&objects, tip, lease)?;
        if priority == PeerTipPriority::OutsideHorizon
            || (priority == PeerTipPriority::Low && !self.low_priority_slot_available(tip))
        {
            return Err(Error::Cancelled);
        }
        // A reply that advances a live acquisition can use the reserved slot
        // even if it was requested before the evaluator authenticated the tip.
        match self.prepare_peer_stage(objects, lease.owner.is_none(), priority) {
            Err(Error::Capacity("low-priority peer work slot")) => Err(Error::Cancelled),
            result => result,
        }
    }
    #[cfg(test)]
    pub(crate) fn prepare_stage(&self, objects: Vec<Object>) -> Result<Stage> {
        self.prepare_peer_stage(objects, false, PeerTipPriority::Ordinary)
    }
    pub(crate) fn prepare_push_stage(
        &self,
        core: Object,
        finder: Object,
        reward_append: Object,
    ) -> Result<Option<Stage>> {
        if self.knows_head(core.key.id) {
            return Ok(None);
        }
        let priority = self.push_tip_priority(core.key.id, &core.bytes)?;
        if priority == PeerTipPriority::OutsideHorizon {
            return Ok(None);
        }
        self.check_low_priority_push(core.key.id, priority)?;
        self.check_push_space()?;
        let decoded: Core = decode(&core.bytes)?;
        let job: Job = decode(&decoded.job.0)?;
        if finder.key != Key::new(Kind::Finder, job.finder_reward)
            || reward_append.key != Key::new(Kind::RewardAppend, job.reward_append)
        {
            return Err(Error::Invalid("pushed reward keys"));
        }
        self.prepare_peer_stage(vec![core, finder, reward_append], true, priority)
            .map(Some)
    }
    pub(crate) fn finish_push_stage(&mut self, checked: VerifiedStage) -> Result<bool> {
        let core = checked.objects.first().ok_or(Error::Invalid("empty pushed share"))?;
        if self.knows_head(core.key.id) {
            return Ok(true);
        }
        let priority = self.push_tip_priority(core.key.id, &core.bytes)?;
        if priority == PeerTipPriority::OutsideHorizon {
            return Ok(false);
        }
        self.check_low_priority_push(core.key.id, priority)?;
        self.check_push_space()?;
        self.finish_stage(checked)?;
        Ok(true)
    }
    fn push_tip_priority(&self, tip: Id, bytes: &[u8]) -> Result<PeerTipPriority> {
        match self.active_tip_is_low_priority(tip) {
            Some(true) => Ok(PeerTipPriority::Low),
            Some(false) => Ok(PeerTipPriority::Ordinary),
            None => self.peer_tip_priority(bytes),
        }
    }
    fn check_low_priority_push(&self, tip: Id, priority: PeerTipPriority) -> Result<()> {
        if priority == PeerTipPriority::Low && !self.low_priority_slot_available(tip) {
            return Err(Error::Capacity("low-priority acquisition slot"));
        }
        Ok(())
    }
    fn check_push_space(&self) -> Result<()> {
        if self.store.under_pressure()? {
            return Err(Error::Capacity("pushed share storage pressure"));
        }
        Ok(())
    }
    fn prepare_peer_stage(
        &self,
        objects: Vec<Object>,
        probe: bool,
        priority: PeerTipPriority,
    ) -> Result<Stage> {
        self.prepare_stage_inner(objects, || {
            if priority == PeerTipPriority::Low {
                return self
                    .low_priority_work
                    .clone()
                    .try_acquire_owned()
                    .map(Some)
                    .map_err(|_| Error::Capacity("low-priority peer work slot"));
            }
            if probe {
                self.peer_work.acquire_probe()
            } else {
                self.peer_work.acquire()
            }
            .map(Some)
            .ok_or(Error::Capacity("peer native work slots"))
        })
    }
    pub(crate) fn prepare_local_stage(&self, objects: Vec<Object>) -> Result<Stage> {
        self.prepare_stage_inner(objects, || Ok(None))
    }
    fn prepare_stage_inner(
        &self,
        objects: Vec<Object>,
        permit: impl FnOnce() -> Result<Option<tokio::sync::OwnedSemaphorePermit>>,
    ) -> Result<Stage> {
        if objects.len() > crate::network::REQUEST_KEYS {
            return Err(Error::Capacity("peer staging package"));
        }
        package_bytes(&objects)?;
        let core_stage = if objects.iter().any(|object| object.key.kind == Kind::Core) {
            if self.native_sync.is_syncing() {
                return Err(Error::NativeUnavailable(
                    "Grin node is synchronizing".into(),
                ));
            }
            Some(CoreStage {
                _permit: permit()?,
                chain: self.chain.clone(),
                profile: self.profile.clone(),
            })
        } else {
            None
        };
        Ok(Stage {
            core_stage,
            limits: self.limits.clone(),
            cancel: self.cancel.clone(),
            objects,
        })
    }
    pub(crate) fn finish_stage(&mut self, mut verified: VerifiedStage) -> Result<()> {
        self.check_stage(&mut verified)?;
        self.stage_checked_objects(&verified.objects)?;
        self.remember_staged_cores(verified.cores);
        Ok(())
    }

    pub(crate) fn finish_download(
        &mut self,
        mut verified: VerifiedStage,
        tip: Id,
        lease: &crate::network::download::Lease,
    ) -> Result<Option<Id>> {
        self.check_stage(&mut verified)?;
        self.check_download(tip, lease)?;
        let priority = self.download_tip_priority(&verified.objects, tip, lease)?;
        if priority == PeerTipPriority::OutsideHorizon
            || (priority == PeerTipPriority::Low && !self.low_priority_slot_available(tip))
        {
            return Ok(None);
        }
        let probe = lease.owner.is_none();
        if probe && (lease.lineage || self.store.under_pressure()?) {
            let Some(last) = self.continuation_prefix(tip, &verified.objects)? else {
                return Ok(None);
            };
            verified.objects.truncate(last + 1);
        }
        match verified.objects.as_slice() {
            objects if probe => self.stage_checked_objects(objects)?,
            objects => match self.stage_acquisition_reply(tip, objects) {
                Err(Error::Capacity(_)) => {
                    // Optional prefetch can outgrow the space available at
                    // arrival. Keep the evaluator's required object first.
                    let Some(required) = objects.iter().find(|object| object.key == lease.required())
                    else {
                        return Ok(None);
                    };
                    self.stage_acquisition_reply(tip, std::slice::from_ref(required))?;
                }
                result => result?,
            },
        }
        self.remember_staged_cores(verified.cores);
        Ok(Some(tip))
    }

    fn stage_checked_objects(&mut self, objects: &[Object]) -> Result<()> {
        self.store.stage_checked(objects)?;
        self.wake_waiting_keys(objects.iter().map(|object| object.key));
        Ok(())
    }

    fn download_tip_priority(
        &self,
        objects: &[Object],
        tip: Id,
        lease: &crate::network::download::Lease,
    ) -> Result<PeerTipPriority> {
        use PeerTipPriority::*;

        // Screen new tips only. An admitted acquisition can need older
        // roots or lower-difficulty ancestors to verify its lineage.
        if let Some(low_priority) = self.active_tip_is_low_priority(tip) {
            return Ok(if low_priority { Low } else { Ordinary });
        }
        if lease.owner.is_some() || self.knows_head(tip) {
            return Ok(Ordinary);
        }
        let key = Key::new(Kind::Core, tip);
        match objects.iter().find(|object| object.key == key) {
            Some(core) => self.peer_tip_priority(&core.bytes),
            None => Ok(Ordinary),
        }
    }

    fn remember_staged_cores(&mut self, cores: Option<VerifiedCores>) {
        // Keep one package. Reads still require the exact committed bytes.
        if let Some(cores) = cores {
            self.staged_cores = Some(Arc::new(cores));
        }
    }

    /// A probe at pressure may use the free space only for cores linking
    /// back to retained, verified work. The ordinary evaluator verifies the
    /// resulting candidate before any of its body dependencies are fetched.
    fn continuation_prefix(&self, mut tip: Id, objects: &[Object]) -> Result<Option<usize>> {
        if self.best.is_none() || self.knows_head(tip) {
            return Ok(None);
        }
        for (index, object) in objects
            .iter()
            .take(crate::network::CONTINUATION_CORES)
            .enumerate()
        {
            if object.key != Key::new(Kind::Core, tip) {
                return Ok(None);
            }
            let core: Core = decode(&object.bytes)?;
            match decode::<Job>(&core.job.0)?.parent {
                Parent::Receipt(parent) if self.can_continue_from(parent) => {
                    return Ok(Some(index))
                }
                Parent::Receipt(parent) => tip = parent,
                Parent::Root(_) => break,
            }
        }
        Ok(None)
    }

    fn check_stage(&mut self, verified: &mut VerifiedStage) -> Result<()> {
        if self.cancel.load(std::sync::atomic::Ordering::Acquire) {
            return Err(Error::Cancelled);
        }
        if let Some(cores) = &mut verified.cores {
            self.ensure_view()?;
            cores.rebase(&self.view()?)?;
        }
        Ok(())
    }
}
