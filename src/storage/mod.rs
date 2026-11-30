pub mod sharechain;
use crate::storage::sharechain::{
    physical_digest, DependencyManifest, RoutingKey, RuntimeBatch, RuntimeHead,
    RuntimeLimits, RuntimeObject, RuntimeRevision, RuntimeSnapshot, RuntimeStore,
    StoredObject as PhysicalObject,
};
use crate::{
    codec::*,
    consensus::Evaluation,
    objects::{Key, Kind, Source, StoredObject},
    Error, Result,
};
use std::{
    cmp::Ordering,
    path::{Path, PathBuf},
    sync::Arc,
    time::Duration,
};
#[cfg(test)]
use std::collections::BTreeSet;
mod auxiliary;
mod pins;
pub(crate) use pins::PinGuard;
use pins::{PinRegistry, MAX_PIN_KEYS};
const MAX_SOLUTION_RETENTION_KEYS: u64 = 1_000_000;
const MAX_RUNTIME_HEAD_KEYS: u64 = 100_000;
#[derive(Debug, Clone)]
pub struct StorageLimits {
    pub bytes: u64,
    pub objects: u64,
    pub heads: usize,
}
impl Default for StorageLimits {
    fn default() -> Self {
        Self {
            bytes: 2 * 1024 * 1024 * 1024,
            objects: 2_000_000,
            heads: 64,
        }
    }
}
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Revision {
    pub generation: u64,
    pub anchor: Anchor,
    pub tip: Option<Id>,
}

#[derive(Debug, Clone)]
pub struct Head {
    pub tip: Id,
    pub anchor: Anchor,
}
#[derive(Debug, Clone)]
pub struct Object {
    pub key: Key,
    pub bytes: Arc<[u8]>,
}
impl Object {
    pub fn content<T: StoredObject>(value: &T) -> Result<Self> {
        let bytes = encode(value)?;
        Self::new(Key::new(T::KIND, hash(T::DOMAIN, &bytes)), bytes)
    }
    pub fn new(key: Key, bytes: impl Into<Arc<[u8]>>) -> Result<Self> {
        let bytes = bytes.into();
        Key::checked(key.kind, key.id, &bytes)?;
        Ok(Self { key, bytes })
    }
    pub(crate) fn runtime(&self) -> RuntimeObject<'_> {
        RuntimeObject {
            key: route(self.key),
            bytes: &self.bytes,
        }
    }
}

pub struct Store {
    database: crate::storage::sharechain::SharechainDb,
    native: Option<(Arc<grin_chain::Chain>, crate::native::Profile)>,
    reader_deadline: Option<std::time::Instant>,
    path: PathBuf,
    runtime: RuntimeStore,
    pins: PinRegistry,
    snapshot: Option<Arc<RuntimeSnapshot>>,
    selected_head: Option<Arc<PublishedHead>>,
    pool_id: Id,
    limits: StorageLimits,
}
pub(crate) struct PublishedHead {
    binding: Id,
    generation: u64,
    required: Vec<Key>,
}
impl PublishedHead {
    pub(crate) fn contains(&self, key: Key) -> bool {
        self.required.binary_search(&key).is_ok()
    }
    pub(crate) fn keys(&self) -> impl Iterator<Item = Key> + '_ {
        self.required.iter().copied()
    }
}
pub(crate) fn retain_solution(
    runtime: &RuntimeStore,
    tx: &mut heed::RwTxn<'_>,
    owner: Id,
    parent: Option<&PublishedHead>,
    added: &[RoutingKey],
) -> sharechain::Result<()> {
    let Some(parent) = parent else {
        return runtime.retain_in(tx, owner, added);
    };
    if runtime.retention_fits(parent.required.len() + added.len())
        && runtime.retained_in(tx, parent.binding)?
    {
        return runtime.retain_manifest_in(
            tx,
            &DependencyManifest {
                id: owner,
                parent: Some(parent.binding),
                added,
                removed: &[],
            },
        );
    }
    // Late jobs can outlive the publication. Rebuild their retained keys.
    let mut keys: Vec<_> = parent.keys().map(route).chain(added.iter().copied()).collect();
    keys.sort_unstable();
    keys.dedup();
    runtime.retain_in(tx, owner, &keys)
}

/// Compare two sorted, unique sets.
pub(super) fn delta<K: Copy + Ord>(mut previous: &[K], mut next: &[K]) -> (Vec<K>, Vec<K>) {
    let mut added = Vec::new();
    let mut removed = Vec::new();
    while let (Some((old, rest_old)), Some((new, rest_new))) =
        (previous.split_first(), next.split_first())
    {
        match old.cmp(new) {
            Ordering::Less => {
                removed.push(*old);
                previous = rest_old;
            }
            Ordering::Greater => {
                added.push(*new);
                next = rest_new;
            }
            Ordering::Equal => {
                previous = rest_old;
                next = rest_new;
            }
        }
    }
    added.extend_from_slice(next);
    removed.extend_from_slice(previous);
    (added, removed)
}

#[derive(Clone)]
pub(crate) struct ReadSource {
    database: crate::storage::sharechain::SharechainDb,
    path: PathBuf,
    pool_id: Id,
    limits: StorageLimits,
    runtime: RuntimeStore,
    pins: PinRegistry,
    pinned: Option<(Arc<RuntimeSnapshot>, std::time::Instant)>,
}
impl ReadSource {
    #[cfg(test)]
    pub(crate) fn snapshot_probe(&self) -> std::sync::Weak<RuntimeSnapshot> {
        Arc::downgrade(&self.pinned.as_ref().expect("pinned reader").0)
    }

    #[cfg(test)]
    pub(crate) fn expire(&mut self) {
        self.pinned.as_mut().expect("pinned reader").1 = std::time::Instant::now();
    }

    pub(crate) fn open(&self) -> Result<Store> {
        let now = std::time::Instant::now();
        let (snapshot, deadline) = match &self.pinned {
            Some((_, deadline)) if *deadline <= now => return Err(Error::EvaluationTime),
            Some((snapshot, deadline)) => (snapshot.clone(), *deadline),
            None => (
                Arc::new(self.runtime.snapshot().map_err(runtime_error)?),
                now + Duration::from_secs(30),
            ),
        };
        Ok(Store {
            database: self.database.clone(),
            native: None,
            reader_deadline: Some(deadline),
            path: self.path.clone(),
            runtime: self.runtime.clone(),
            pins: self.pins.clone(),
            snapshot: Some(snapshot),
            selected_head: None,
            pool_id: self.pool_id,
            limits: self.limits.clone(),
        })
    }
}
pub(crate) fn route(key: Key) -> RoutingKey {
    RoutingKey {
        kind: key.kind as u8,
        id: key.id,
    }
}
fn route_key(routing: RoutingKey) -> Result<Key> {
    Ok(Key::new(Kind::from_byte(routing.kind)?, routing.id))
}
pub(crate) fn runtime_error(error: crate::storage::sharechain::Error) -> Error {
    use crate::storage::sharechain::Error as E;
    match error {
        E::Stale => Error::View,
        E::Io(error) => Error::Io(error),
        E::Quota(message) => Error::Capacity(message),
        E::Database(heed::Error::Mdb(heed::MdbError::MapFull)) => Error::Capacity("LMDB map full"),
        E::Database(error) => Error::Storage(error),
        E::Invalid(message) => Error::Invalid(message),
        E::Missing => Error::Invalid("missing sharechain object"),
        E::MissingDependency(key) => route_key(key).map_or_else(|error| error, Error::Unavailable),
    }
}
fn runtime_revision(revision: &Revision) -> RuntimeRevision {
    RuntimeRevision {
        generation: revision.generation,
        anchor_height: revision.anchor.height,
        anchor_hash: revision.anchor.hash,
        tip: revision.tip,
    }
}
fn revision(value: RuntimeRevision) -> Revision {
    Revision {
        generation: value.generation,
        anchor: Anchor {
            height: value.anchor_height,
            hash: value.anchor_hash,
        },
        tip: value.tip,
    }
}
impl Store {
    pub fn open(path: &Path, pool_id: Id, limits: StorageLimits) -> Result<Self> {
        let map_bytes = usize::try_from(
            limits
                .bytes
                .checked_add(2 * sharechain::SOLUTION_RESERVE_BYTES)
                .ok_or(Error::Capacity("storage map size"))?,
        )
        .map_err(|_| Error::Capacity("storage map size"))?
        .max(sharechain::MIN_MAP_BYTES);
        let mut index = crate::storage::sharechain::SharechainDb::open(
            &path.with_extension("sharechain"),
            map_bytes,
            pool_id,
        )
        .map_err(runtime_error)?;
        index.set_byte_limit(limits.bytes);
        let runtime = index
            .runtime_store(RuntimeLimits {
                max_objects: limits.objects,
                max_object_bytes: Kind::Transaction
                    .ceiling()
                    .max(Kind::RewardAppend.ceiling()) as u64,
                max_solution_keys: limits.objects.min(MAX_SOLUTION_RETENTION_KEYS),
                max_head_keys: limits.objects.min(MAX_RUNTIME_HEAD_KEYS),
                max_heads: limits.heads as u64,
            })
            .map_err(runtime_error)?;
        Ok(Self {
            database: index,
            native: None,
            reader_deadline: None,
            path: path.to_owned(),
            runtime,
            pins: PinRegistry::default(),
            snapshot: None,
            selected_head: None,
            pool_id,
            limits,
        })
    }
    pub(crate) fn runtime(&self) -> RuntimeStore {
        self.runtime.clone()
    }
    pub(crate) fn pins(&self) -> &PinRegistry {
        &self.pins
    }
    pub(crate) fn pin_key_limit(&self) -> usize {
        self.limits.objects.min(MAX_PIN_KEYS as u64) as usize
    }
    pub(crate) fn database(&self) -> crate::storage::sharechain::SharechainDb {
        self.database.clone()
    }
    fn check_reader(&self) -> Result<()> {
        if self
            .reader_deadline
            .is_some_and(|deadline| std::time::Instant::now() >= deadline)
        {
            return Err(Error::EvaluationTime);
        }
        Ok(())
    }
    fn check_writer(&self) -> Result<()> {
        self.check_reader()?;
        if self.snapshot.is_some() {
            return Err(Error::Invalid("immutable reader"));
        }
        Ok(())
    }
    pub(crate) fn read_source(&self) -> Result<ReadSource> {
        Ok(ReadSource {
            pinned: Some((
                self.snapshot()?,
                self.reader_deadline
                    .unwrap_or_else(|| std::time::Instant::now() + Duration::from_secs(30)),
            )),
            ..self.serving_source()
        })
    }
    pub(crate) fn serving_source(&self) -> ReadSource {
        // A serving worker opens its own short-lived snapshot for each reply.
        ReadSource {
            database: self.database.clone(),
            path: self.path.clone(),
            pool_id: self.pool_id,
            limits: self.limits.clone(),
            runtime: self.runtime.clone(),
            pins: self.pins.clone(),
            pinned: None,
        }
    }
    fn snapshot(&self) -> Result<Arc<RuntimeSnapshot>> {
        self.check_reader()?;
        match &self.snapshot {
            Some(snapshot) => Ok(snapshot.clone()),
            None => Ok(Arc::new(self.runtime.snapshot().map_err(runtime_error)?)),
        }
    }
    fn physical(
        &self,
        key: Key,
        reserve: impl FnOnce(usize) -> Result<()>,
    ) -> Result<PhysicalObject> {
        self.snapshot()?
            .inspect_object(route(key), |object| {
                if object.bytes.len() > key.kind.ceiling() {
                    return Err(Error::Invalid("stored object ceiling"));
                }
                reserve(object.bytes.len())?;
                Ok(object.into_owned())
            })
            .map_err(runtime_error)?
            .ok_or(Error::Unavailable(key))?
    }
    fn object_metadata(&self, key: Key) -> Result<(Id, usize)> {
        let (digest, length) = self
            .snapshot()?
            .inspect_object(route(key), |object| (object.digest, object.bytes.len()))
            .map_err(runtime_error)?
            .ok_or(Error::Unavailable(key))?;
        if length > key.kind.ceiling() {
            return Err(Error::Invalid("stored object ceiling"));
        }
        Ok((digest, length))
    }
    pub(crate) fn binding(&self, key: Key) -> Result<Id> {
        Ok(self.object_metadata(key)?.0)
    }
    /// Admission/scheduling reads existing occupancy, not a second ledger.
    /// Leave headroom for accepted acquisitions and local winning solutions.
    pub(crate) fn under_pressure(&self) -> Result<bool> {
        let StorageLimits { bytes, objects, .. } = self.limits;
        self.at_capacity(bytes - bytes / 5, objects - objects / 5)
    }
    fn at_capacity(&self, bytes: u64, objects: u64) -> Result<bool> {
        self.check_reader()?;
        Ok(
            self.snapshot()?.object_count().map_err(runtime_error)? >= objects
                || self.database.used_bytes().map_err(runtime_error)? >= bytes,
        )
    }
    pub fn path(&self) -> &Path {
        &self.path
    }
    pub fn pool_id(&self) -> Id {
        self.pool_id
    }
    pub fn attach_native(
        &mut self,
        chain: Arc<grin_chain::Chain>,
        profile: crate::native::Profile,
    ) -> Result<()> {
        if profile.pool_id != self.pool_id {
            return Err(Error::Invalid("native store pool identity"));
        }
        self.native = Some((chain, profile));
        Ok(())
    }
    fn check_native(&self, anchor: &Anchor) -> Result<()> {
        if let Some((chain, profile)) = &self.native {
            let view =
                crate::native::View::pin(chain, profile.clone(), crate::unix_now_i64())?;
            if &view.head != anchor {
                return Err(Error::View);
            }
        }
        Ok(())
    }
    pub fn revision(&self) -> Result<Option<Revision>> {
        let value = self.snapshot()?.revision().map_err(runtime_error)?;
        Ok((value.generation != 0).then(|| revision(value)))
    }
    pub(crate) fn recovery_tip(&self) -> Result<Option<Id>> {
        self.snapshot()?.recovery_tip().map_err(runtime_error)
    }
    pub(crate) fn rollback_tip(&self) -> Result<Option<Id>> {
        self.snapshot()?.rollback_tip().map_err(runtime_error)
    }
    #[cfg(test)]
    pub fn fence(&mut self, anchor: &Anchor) -> Result<Revision> {
        self.fence_for_native_view(anchor, false)
    }
    pub(crate) fn fence_for_native_view(
        &mut self,
        anchor: &Anchor,
        checkpoint: bool,
    ) -> Result<Revision> {
        self.check_writer()?;
        let snapshot = self.snapshot()?;
        let before = snapshot.revision().map_err(runtime_error)?;
        if before.generation != 0
            && before.anchor_height == anchor.height
            && before.anchor_hash == anchor.hash
        {
            return Ok(revision(before));
        }
        let next = RuntimeRevision {
            generation: before
                .generation
                .checked_add(1)
                .ok_or(Error::Capacity("generation"))?,
            anchor_height: anchor.height,
            anchor_hash: anchor.hash,
            tip: None,
        };
        let rollback = match before.tip {
            Some(tip) if checkpoint && !self.under_pressure()? => {
                let binding = snapshot
                    .head_binding(tip)
                    .map_err(runtime_error)?
                    .ok_or(Error::Invalid("checkpoint head binding"))?;
                Some((tip, binding))
            }
            _ => None,
        };
        drop(snapshot);
        self.runtime
            .apply_with(
                crate::unix_now(),
                RuntimeBatch {
                    selection: Some((before, next)),
                    ..Default::default()
                },
                |tx| {
                    if rollback.is_some() {
                        self.runtime.replace_rollback_in(tx, rollback)?;
                    }
                    Ok(())
                },
            )
            .map(revision)
            .map_err(runtime_error)
    }
    pub(crate) fn drop_rollback_checkpoint(&mut self) -> Result<bool> {
        self.check_writer()?;
        if !self.snapshot()?.has_rollback_checkpoint().map_err(runtime_error)? {
            return Ok(false);
        }
        self.runtime
            .apply_with(crate::unix_now(), RuntimeBatch::default(), |tx| {
                self.runtime.replace_rollback_in(tx, None)
            })
            .map_err(runtime_error)?;
        Ok(true)
    }
    pub fn clear_selection(&mut self) -> Result<()> {
        self.check_writer()?;
        let before = self.snapshot()?.revision().map_err(runtime_error)?;
        if before.generation == 0 {
            return Err(Error::Invalid("selection missing"));
        }
        let next = RuntimeRevision {
            generation: before
                .generation
                .checked_add(1)
                .ok_or(Error::Capacity("generation"))?,
            tip: None,
            ..before
        };
        self.runtime
            .apply(
                crate::unix_now(),
                RuntimeBatch {
                    selection: Some((before, next)),
                    ..Default::default()
                },
            )
            .map_err(runtime_error)?;
        Ok(())
    }
    pub(crate) fn stage_checked(&mut self, objects: &[Object]) -> Result<()> {
        self.stage_with(objects, |_| Ok(()))
    }
    fn stage_with(
        &mut self,
        objects: &[Object],
        finish: impl FnOnce(&mut heed::RwTxn<'_>) -> sharechain::Result<()>,
    ) -> Result<()> {
        self.check_writer()?;
        let objects: Vec<_> = objects.iter().map(Object::runtime).collect();
        self.runtime
            .apply_with(
                crate::unix_now(),
                RuntimeBatch {
                    objects: &objects,
                    ..Default::default()
                },
                finish,
            )
            .map_err(runtime_error)?;
        Ok(())
    }
    pub fn heads(&self) -> Result<Vec<Head>> {
        self.snapshot()?
            .heads(self.limits.heads + 1)
            .map_err(runtime_error)?
            .into_iter()
            .map(|(tip, bytes)| {
                if bytes.len() != 40 {
                    return Err(Error::Invalid("stored head metadata"));
                }
                Ok(Head {
                    tip,
                    anchor: Anchor {
                        height: u64::from_be_bytes(bytes[..8].try_into().unwrap()),
                        hash: bytes[8..40].try_into().unwrap(),
                    },
                })
            })
            .collect()
    }

    pub(crate) fn head_limit(&self) -> usize {
        self.limits.heads
    }

    pub(crate) fn promote_replacing(
        &mut self,
        expected: &Revision,
        result: &Evaluation,
        choose: bool,
        replaced: Option<Id>,
    ) -> Result<Revision> {
        self.check_writer()?;
        self.check_native(&expected.anchor)?;
        let snap = self.snapshot()?;
        if result.anchor != expected.anchor
            || snap.revision().map_err(runtime_error)? != runtime_revision(expected)
        {
            return Err(Error::View);
        }
        let heads = snap.heads(self.limits.heads + 1).map_err(runtime_error)?;
        let ancestors = || {
            heads.iter().rev().filter_map(|(id, _)| {
                (*id != result.tip && result.primary.contains(id)).then_some(*id)
            })
        };
        let mut covered: Vec<Id> = heads
            .iter()
            .filter(|(id, _)| {
                *id != result.tip
                    && ((choose && result.primary.contains(id)) || Some(*id) == replaced)
            })
            .map(|(id, _)| *id)
            .collect();
        if !choose && expected.tip.is_some_and(|tip| covered.contains(&tip)) {
            return Err(Error::Invalid("retire incumbent"));
        }
        if !heads.iter().any(|(id, _)| *id == result.tip)
            && heads.len().saturating_sub(covered.len()) >= self.limits.heads
        {
            // A verified extension can roll its own alternative forward
            // while the selected branch still has more work. Keep older
            // candidates (including potential uncles) when slots permit.
            let replaced = match (choose, expected.tip) {
                (true, Some(tip)) => heads
                    .iter()
                    .find_map(|(id, _)| (*id == tip && !covered.contains(id)).then_some(tip)),
                (true, None) => {
                    // The first verified mining parent must have room even
                    // when all slots are held by unresolved recovery heads.
                    let recovering = snap.recovery_tip().map_err(runtime_error)?;
                    heads
                        .iter()
                        .map(|(id, _)| *id)
                        .filter(|id| !covered.contains(id))
                        .min_by_key(|&id| Some(id) == recovering)
                }
                (false, _) => {
                    ancestors().find(|id| Some(*id) != expected.tip && !covered.contains(id))
                }
            };
            covered.push(replaced.ok_or(Error::Capacity("materialized heads"))?);
        }
        // Re-evaluation of a retained tip normally changes only the oldest
        // live dependencies. Its own closure is the best delta base.
        let parent = heads
            .iter()
            .find_map(|(id, _)| (*id == result.tip).then_some(*id))
            .or_else(|| ancestors().next())
            .or_else(|| {
                heads
                    .iter()
                    .find(|(id, _)| *id != result.tip && Some(*id) == expected.tip)
                    .map(|(id, _)| *id)
            })
            .or_else(|| {
                heads
                    .iter()
                    .find(|(id, _)| *id != result.tip)
                    .map(|(id, _)| *id)
            });
        let parent_binding = parent
            .map(|id| {
                snap.head_binding(id)
                    .map_err(runtime_error)?
                    .ok_or(Error::Invalid("missing retained closure"))
            })
            .transpose()?;
        let loaded;
        let old: &[Key] = match &self.selected_head {
            Some(cached) if Some(cached.binding) == parent_binding => &cached.required,
            _ => {
                loaded = match parent {
                    Some(id) => snap
                        .head_keys(id)
                        .map_err(runtime_error)?
                        .ok_or(Error::Invalid("missing retained closure"))?
                        .into_iter()
                        .map(route_key)
                        .collect::<Result<Vec<_>>>()?,
                    None => Vec::new(),
                };
                &loaded
            }
        };
        let required: Vec<_> = result.required.iter().copied().collect();
        let (added, removed) = delta(old, &required);
        let mut metadata = result.anchor.height.to_be_bytes().to_vec();
        metadata.extend(result.anchor.hash);
        let mut binding_bytes = metadata.clone();
        binding_bytes.extend(result.tip);
        binding_bytes.push(u8::from(parent_binding.is_some()));
        binding_bytes.extend(parent_binding.unwrap_or([0; 32]));
        // The base binding and the delta identify the complete set.
        for keys in [&added, &removed] {
            binding_bytes.extend((keys.len() as u64).to_be_bytes());
            for key in keys {
                binding_bytes.push(key.kind as u8);
                binding_bytes.extend(key.id);
            }
        }
        let binding = hash("RUNTIME_HEAD_BINDING", &binding_bytes);
        let mut next = expected.clone();
        if choose {
            next.generation = next
                .generation
                .checked_add(1)
                .ok_or(Error::Capacity("generation"))?;
            next.tip = Some(result.tip);
        }
        let routes = |keys: Vec<Key>| keys.into_iter().map(route).collect::<Vec<_>>();
        let added = routes(added);
        let removed = routes(removed);
        drop(snap);
        self.check_native(&expected.anchor)?;
        self.runtime
            .apply(
                crate::unix_now(),
                RuntimeBatch {
                    heads: &[RuntimeHead {
                        id: result.tip,
                        binding,
                        parent,
                        added: &added,
                        removed: &removed,
                        metadata: &metadata,
                    }],
                    release_heads: &covered,
                    expect_revision: Some(runtime_revision(expected)),
                    selection: choose
                        .then(|| (runtime_revision(expected), runtime_revision(&next))),
                    ..Default::default()
                },
            )
            .map_err(runtime_error)?;
        if choose {
            self.selected_head = Some(Arc::new(PublishedHead {
                binding,
                generation: next.generation,
                required,
            }));
        }
        Ok(next)
    }
    pub(crate) fn selected_head(&self, revision: &Revision) -> Result<Option<Arc<PublishedHead>>> {
        if revision.tip.is_none() {
            return Ok(None);
        }
        self.selected_head
            .as_ref()
            .filter(|head| head.generation == revision.generation)
            .cloned()
            .map(Some)
            .ok_or(Error::View)
    }
    #[cfg(test)]
    pub(crate) fn retained_head_keys(&self, tip: Id) -> Result<BTreeSet<Key>> {
        self.snapshot()?
            .head_keys(tip)
            .map_err(runtime_error)?
            .ok_or(Error::Invalid("missing retained head"))?
            .into_iter()
            .map(route_key)
            .collect()
    }
    #[cfg(test)]
    pub(crate) fn semantic_head_keys(&self, tip: Id) -> Result<BTreeSet<Key>> {
        self.semantic_keys(&self.retained_head_keys(tip)?)
    }
    #[cfg(test)]
    pub(crate) fn semantic_keys(&self, keys: &BTreeSet<Key>) -> Result<BTreeSet<Key>> {
        let mut closure = keys.clone();
        for &key in keys.iter().filter(|key| key.kind == Kind::Inventory) {
            closure.extend(decode::<Inventory>(&self.read(key)?)?.page_keys());
        }
        Ok(closure)
    }
    pub fn retire(&mut self, tip: Id) -> Result<()> {
        self.check_writer()?;
        let expected = self.snapshot()?.revision().map_err(runtime_error)?;
        if expected.tip == Some(tip) {
            return Err(Error::Invalid("retire incumbent"));
        }
        self.runtime
            .retire_head(crate::unix_now(), expected, tip)
            .map_err(runtime_error)
    }
    #[cfg(test)]
    pub fn collect(&mut self, keep: &BTreeSet<Key>, older_than: i64) -> Result<usize> {
        self.collect_stats(&|key| keep.contains(&key), older_than)
            .map(|stats| stats.removed)
    }
    pub(crate) fn collect_stats(
        &mut self,
        keep: &dyn Fn(Key) -> bool,
        older_than: i64,
    ) -> Result<sharechain::RuntimeGc> {
        self.check_writer()?;
        let now = crate::unix_now();
        let age = now.saturating_sub(older_than.max(0) as u64);
        self.runtime
            .collect_keep(now, age, 256, &|routing| {
                route_key(routing).is_ok_and(|key| self.pins.contains(key) || keep(key))
            })
            .map_err(runtime_error)
    }
    pub fn byte_length(&self, key: Key) -> Result<usize> {
        Ok(self.object_metadata(key)?.1)
    }
    pub fn parent_hint(&self, work: Id) -> Result<Parent> {
        let physical = self.physical(Key::new(Kind::Core, work), |_| Ok(()))?;
        if physical_digest(&physical.bytes) != physical.digest {
            return Err(Error::Invalid("stored core digest"));
        }
        let core: Core = decode(&physical.bytes)?;
        if core.work_id() != work {
            return Err(Error::Invalid("stored core identity"));
        }
        Ok(decode::<Job>(&core.job.0)?.parent)
    }
}

impl Store {
    pub(crate) fn read_reserving(
        &self,
        key: Key,
        reserve: impl FnOnce(usize) -> Result<()>,
    ) -> Result<(Arc<[u8]>, Id)> {
        let physical = self.physical(key, reserve)?;
        // Check stored bytes before classifying candidate-owned data errors.
        if physical_digest(&physical.bytes) != physical.digest {
            return Err(Error::Invalid("stored object digest"));
        }
        Key::checked(key.kind, key.id, &physical.bytes)?;
        self.check_reader()?;
        Ok((physical.bytes, physical.digest))
    }

    fn inspect_certified<T>(
        &self,
        key: Key,
        digest: Id,
        inspect: impl FnOnce(&[u8]) -> T,
    ) -> Result<T> {
        let result = self
            .snapshot()?
            .inspect_object(route(key), |object| {
                if object.bytes.len() > key.kind.ceiling() {
                    return Err(Error::Invalid("stored object ceiling"));
                }
                // The original read checked the routing key and encoding.
                if object.digest != digest || physical_digest(object.bytes) != digest {
                    return Err(Error::Invalid("stored object digest"));
                }
                Ok(inspect(object.bytes))
            })
            .map_err(runtime_error)?
            .ok_or(Error::Unavailable(key))??;
        self.check_reader()?;
        Ok(result)
    }
}

impl Source for Store {
    fn read_certified(&self, key: Key, digest: Id) -> Result<Arc<[u8]>> {
        self.inspect_certified(key, digest, |bytes| Arc::from(bytes))
    }

    fn check_certified(&self, key: Key, digest: Id) -> Result<usize> {
        self.inspect_certified(key, digest, <[u8]>::len)
    }

    fn read(&self, key: Key) -> Result<Arc<[u8]>> {
        self.read_with_digest(key).map(|(bytes, _)| bytes)
    }
    fn read_with_digest(&self, key: Key) -> Result<(Arc<[u8]>, Id)> {
        self.read_reserving(key, |_| Ok(()))
    }
}

#[cfg(test)]
#[path = "mod_tests.rs"]
mod tests;
