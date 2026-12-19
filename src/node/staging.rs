use super::*;
use crate::{limits::Budget, native::VerifiedCores, network::download::Lease};
use std::time::Instant;

#[derive(Clone, Copy)]
pub(crate) enum StageOrigin<'a> {
    Local,
    Push(Id),
    Download { tip: Id, lease: &'a Lease },
}

pub(crate) struct Stage<'a> {
    origin: StageOrigin<'a>,
    tip_anchor: Option<u64>,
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

pub(crate) struct VerifiedStage<'a> {
    origin: StageOrigin<'a>,
    tip_anchor: Option<u64>,
    cores: Option<VerifiedCores>,
    objects: Vec<Object>,
}

fn package_bytes(objects: &[Object]) -> Result<usize> {
    if objects.iter().enumerate().any(|(index, object)| {
        objects[..index]
            .iter()
            .any(|previous| previous.key == object.key)
    }) {
        return Err(Error::Invalid("duplicate package key"));
    }
    objects.iter().try_fold(0usize, |bytes, object| {
        bytes
            .checked_add(object.bytes.len())
            .filter(|bytes| *bytes <= crate::storage::MAX_PACKAGE_BYTES)
            .ok_or(Error::Capacity("incoming package"))
    })
}

impl<'a> Stage<'a> {
    pub(crate) fn run(self) -> Result<VerifiedStage<'a>> {
        let view = match self.core_stage {
            Some(CoreStage {
                ref chain, profile, ..
            }) => Some(View::pin(chain, profile, crate::unix_now_i64())?),
            None => None,
        };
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
            origin: self.origin,
            tip_anchor: self.tip_anchor,
            cores,
            objects: self.objects,
        })
    }
}

impl Node {
    pub(crate) fn prepare_staging<'a>(
        &self,
        objects: Vec<Object>,
        origin: StageOrigin<'a>,
    ) -> Result<Option<Stage<'a>>> {
        if objects.is_empty() {
            return Ok(None);
        }
        if objects.len() > crate::network::REQUEST_KEYS {
            return Err(Error::Capacity("peer staging package"));
        }
        package_bytes(&objects)?;
        let probe_tip = match origin {
            StageOrigin::Push(tip) => {
                if self.knows_head(tip) {
                    return Ok(None);
                }
                Some(tip)
            }
            StageOrigin::Download { tip, lease } => {
                self.check_download(tip, lease)?;
                lease.owner.is_none().then_some(tip)
            }
            StageOrigin::Local => None,
        };
        // Only the entry tip is screened against the current work horizon.
        // An active acquisition can still require older lineage cores.
        let tip_anchor = probe_tip
            .filter(|tip| !self.tasks.contains_key(tip))
            .and_then(|tip| {
                objects
                    .iter()
                    .find(|object| object.key == Key::new(Kind::Core, tip))
            })
            .and_then(|core| decode::<Core>(&core.bytes).ok())
            .map(|core| core.job.anchor.height);
        if let Some(height) = tip_anchor {
            if height < self.profile.work_low(self.view()?.head.height) {
                return Ok(None);
            }
        }
        let core_stage = if objects.iter().any(|object| object.key.kind == Kind::Core) {
            if self.native_sync.is_syncing() {
                return Err(Error::NativeUnavailable(
                    "Grin node is synchronizing".into(),
                ));
            }
            let permit = if matches!(origin, StageOrigin::Local) {
                None
            } else {
                Some(
                    if probe_tip.is_some() {
                        self.peer_work.acquire_probe()
                    } else {
                        self.peer_work.acquire()
                    }
                    .ok_or(Error::Capacity("peer native work slots"))?,
                )
            };
            Some(CoreStage {
                _permit: permit,
                chain: self.chain.clone(),
                profile: self.profile.clone(),
            })
        } else {
            None
        };
        Ok(Some(Stage {
            origin,
            tip_anchor,
            core_stage,
            limits: self.limits.clone(),
            cancel: self.cancel.clone(),
            objects,
        }))
    }

    pub(crate) fn finish_stage(&mut self, mut verified: VerifiedStage<'_>) -> Result<bool> {
        if self.cancel.load(std::sync::atomic::Ordering::Acquire) {
            return Err(Error::Cancelled);
        }
        if let Some(cores) = &mut verified.cores {
            self.ensure_view()?;
            let view = self.view()?;
            // A native advance during verification can move the work horizon.
            if verified
                .tip_anchor
                .is_some_and(|height| height < self.profile.work_low(view.head.height))
            {
                return Ok(false);
            }
            cores.rebase(&view)?;
        }
        let owner = match verified.origin {
            StageOrigin::Download { tip, lease } => {
                // The acquisition may have expired or been evicted off-lock.
                self.check_download(tip, lease)?;
                if lease.owner.is_none() && lease.lineage {
                    let Some(last) = self.continuation_prefix(tip, &verified.objects)? else {
                        return Ok(false);
                    };
                    verified.objects.truncate(last + 1);
                }
                lease.owner.as_ref().map(|_| tip)
            }
            _ => None,
        };
        match self.commit_stage_objects(owner, &verified.objects) {
            Err(Error::Capacity(_)) if owner.is_some() => {
                // Optional prefetch can outgrow the space available at arrival.
                let StageOrigin::Download { lease, .. } = verified.origin else {
                    unreachable!("acquisition owner requires download")
                };
                let Some(required) = verified
                    .objects
                    .iter()
                    .find(|object| object.key == lease.required())
                else {
                    return Ok(false);
                };
                self.commit_stage_objects(owner, std::slice::from_ref(required))?;
            }
            result => result?,
        }
        self.remember_staged_cores(verified.cores);
        Ok(true)
    }

    pub(super) fn commit_stage_objects(
        &mut self,
        tip: Option<Id>,
        objects: &[Object],
    ) -> Result<()> {
        let keys: BTreeSet<_> = objects.iter().map(|object| object.key).collect();
        if let Some(tip) = tip {
            let task = self
                .tasks
                .get(&tip)
                .filter(|task| task.deadline > Instant::now())
                .ok_or(Error::Cancelled)?;
            let acquired = task.acquired.clone();
            let mut acquired = acquired.lock().unwrap_or_else(|error| error.into_inner());
            self.check_acquisition_keys(tip, &acquired, &keys)?;
            self.store.stage_checked(objects)?;
            acquired.extend(keys.iter().copied());
        } else {
            self.store.stage_checked(objects)?;
        }
        self.wake_waiting_keys(keys);
        Ok(())
    }

    fn remember_staged_cores(&mut self, cores: Option<VerifiedCores>) {
        // Keep one package. Reads still require the exact committed bytes.
        if let Some(cores) = cores {
            self.staged_cores = Some(Arc::new(cores));
        }
    }

    /// A continuation probe may use the free space only for cores linking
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
            match core.job.parent {
                Parent::Receipt(parent) if self.can_continue_from(parent) => {
                    return Ok(Some(index))
                }
                Parent::Receipt(parent) => tip = parent,
                Parent::Root => break,
            }
        }
        Ok(None)
    }
}
