use super::*;
use crate::{
    limits::Budget,
    native::{IntrinsicWork, Work},
    network::download::Lease,
};
use std::time::Instant;

#[derive(Clone, Copy)]
pub(crate) enum StageOrigin<'a> {
    Local,
    Download { tip: Id, lease: &'a Lease },
}

pub(crate) struct Stage<'a> {
    origin: StageOrigin<'a>,
    probe: Option<(Id, Job, u64)>,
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
    probe: Option<(Id, Job, u64)>,
    core_view: Option<(Anchor, i64)>,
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
        self.run_with_intrinsic(BTreeMap::new())
    }

    pub(crate) fn run_with_intrinsic(
        self,
        mut checked: BTreeMap<Id, IntrinsicWork>,
    ) -> Result<VerifiedStage<'a>> {
        let view = match self.core_stage {
            Some(CoreStage {
                ref chain, profile, ..
            }) => Some(View::pin(chain, profile, crate::unix_now_i64())?),
            None => None,
        };
        let budget = Budget::new(self.limits, self.cancel);
        for object in &self.objects {
            budget.check()?;
            if object.key.kind == Kind::Core {
                let view = view.as_ref().expect("core view");
                match checked.remove(&object.key.id) {
                    Some(core) => core.verify(view)?,
                    None => Work::verify_keyed(&object.bytes, object.key.id, view)?,
                };
            } else {
                Key::checked(object.key.kind, object.key.id, &object.bytes)?;
            }
        }
        let core_view = if let Some(view) = view {
            view.check()?;
            Some((view.head, view.now))
        } else {
            None
        };
        budget.check()?;
        Ok(VerifiedStage {
            origin: self.origin,
            probe: self.probe,
            core_view,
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
            StageOrigin::Download { tip, lease } => {
                self.check_download(tip, lease)?;
                lease.owner.is_none().then_some(tip)
            }
            StageOrigin::Local => None,
        };
        // Only the entry tip is screened against the incumbent and ingress floor.
        // An active acquisition can still require older lineage cores.
        let probe = probe_tip
            .filter(|tip| !self.tasks.contains_key(tip))
            .and_then(|tip| {
                objects
                    .iter()
                    .find(|object| object.key == Key::new(Kind::Core, tip))
            })
            .and_then(|object| {
                Self::probe_info(&object.bytes).map(|(job, diff)| (object.key.id, job, diff))
            });
        if let Some((tip, job, diff)) = &probe {
            if !self.allows_probe(*tip, job, *diff, &self.view()?) {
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
            probe,
            core_stage,
            limits: self.limits.clone(),
            cancel: self.cancel.clone(),
            objects,
        }))
    }

    pub(crate) fn finish_stage(&mut self, verified: VerifiedStage<'_>) -> Result<bool> {
        if self.cancel.load(std::sync::atomic::Ordering::Acquire) {
            return Err(Error::Cancelled);
        }
        if let Some((head, checked_at)) = &verified.core_view {
            self.ensure_view()?;
            let view = self.view()?;
            // The incumbent and ingress floor can change during verification.
            if verified.probe.as_ref().is_some_and(|(tip, job, diff)| {
                !self.tasks.contains_key(tip) && !self.allows_probe(*tip, job, *diff, &view)
            }) {
                return Ok(false);
            }
            if view.now < *checked_at || (view.head != *head && !view.extends(head)?) {
                return Err(Error::View);
            }
            view.check()?;
        }
        let owner = match verified.origin {
            StageOrigin::Download { tip, lease } => {
                // The acquisition may have expired or been evicted off-lock.
                self.check_download(tip, lease)?;
                lease.owner.as_ref().map(|_| tip)
            }
            StageOrigin::Local => None,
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
}
