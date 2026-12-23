use crate::{
    codec::*,
    consensus::Evaluation,
    objects::{Key, Kind, Source, StoredObject},
    Error, Result,
};
use heed::{types::Bytes, Database, DatabaseStat, Env, EnvOpenOptions, RoTxn, RwTxn, WithoutTls};
use std::{
    collections::{BTreeMap, BTreeSet, HashSet},
    path::{Path, PathBuf},
    sync::{Arc, Mutex},
    time::{Duration, Instant},
};
mod auxiliary;

pub(crate) const ACQUISITION_LIFETIME: u64 = 900;
pub(crate) const UNREFERENCED_GRACE_SECONDS: u64 = 180;
pub(crate) const MAX_ACQUISITIONS: usize = 8;
const COLLECT_BATCH_KEYS: usize = 256;
pub const MIN_MAP_BYTES: usize = 1 << 30;
pub(crate) const SOLUTION_RECORDS: usize = 1024;
pub(crate) const SOLUTION_OBJECTS: u64 = (SOLUTION_RECORDS * 6) as u64;
pub(crate) const SOLUTION_RESERVE_BYTES: u64 = 512 * 1024 * 1024;
pub(crate) const MAX_PACKAGE_BYTES: usize = 64 * 1024 * 1024;
const MAX_SOLUTION_KEYS: u64 = 1_000_000;
const MAX_HEAD_KEYS: u64 = 100_000;
const STORAGE_FORMAT: u32 = 1;
const REVISION: &[u8] = b"revision";
const SOLUTION_PREFIX: &[u8] = b"solution/";
const UNREFERENCED: &[u8] = b"unreferenced/";
const PEERS: &[u8] = b"peers";
const OBJECT_HEADER_BYTES: usize = 32;
const KEY_BYTES: usize = 33;

type Table = Database<Bytes, Bytes>;

pub(crate) fn physical_digest(bytes: &[u8]) -> Id {
    hash("PHYSICAL_OBJECT", bytes)
}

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
impl Revision {
    fn encode(&self) -> Vec<u8> {
        let mut bytes = Vec::with_capacity(81);
        bytes.extend(self.generation.to_be_bytes());
        bytes.extend(self.anchor.height.to_be_bytes());
        bytes.extend(self.anchor.hash);
        bytes.push(u8::from(self.tip.is_some()));
        bytes.extend(self.tip.unwrap_or([0; 32]));
        bytes
    }
    fn decode(bytes: &[u8]) -> Result<Self> {
        if bytes.len() != 81 || bytes[48] > 1 || (bytes[48] == 0 && bytes[49..] != [0; 32]) {
            return Err(Error::Invalid("stored revision"));
        }
        Ok(Self {
            generation: u64::from_be_bytes(bytes[..8].try_into().unwrap()),
            anchor: Anchor {
                height: u64::from_be_bytes(bytes[8..16].try_into().unwrap()),
                hash: bytes[16..48].try_into().unwrap(),
            },
            tip: (bytes[48] == 1).then(|| bytes[49..].try_into().unwrap()),
        })
    }
    fn advance(previous: Option<&Self>, anchor: Anchor, tip: Option<Id>) -> Result<Self> {
        Ok(Self {
            generation: previous
                .map_or(0, |revision| revision.generation)
                .checked_add(1)
                .ok_or(Error::Capacity("generation"))?,
            anchor,
            tip,
        })
    }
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
        Ok(Self {
            key: Key::new(T::KIND, hash(T::DOMAIN, &bytes)),
            bytes: bytes.into(),
        })
    }
    pub fn new(key: Key, bytes: impl Into<Arc<[u8]>>) -> Result<Self> {
        let bytes = bytes.into();
        Key::checked(key.kind, key.id, &bytes)?;
        Ok(Self { key, bytes })
    }
}

#[derive(Clone)]
pub struct Store {
    reader: SnapshotReader,
    path: PathBuf,
    limits: StorageLimits,
}

pub(crate) struct CollectPlan {
    mark: Vec<Key>,
    clear: Vec<Key>,
    remove: Vec<Key>,
}

#[derive(Clone)]
pub struct SnapshotReader {
    env: Env<WithoutTls>,
    meta: Table,
    objects: Table,
    heads: Table,
    aux: Table,
    pool_id: Id,
    byte_limit: u64,
}

pub struct Snapshot {
    reader: SnapshotReader,
    txn: Mutex<RoTxn<'static, WithoutTls>>,
    deadline: Instant,
}

fn key_bytes(key: Key) -> [u8; KEY_BYTES] {
    let mut bytes = [0; KEY_BYTES];
    bytes[0] = key.kind as u8;
    bytes[1..].copy_from_slice(&key.id);
    bytes
}
fn decode_key(bytes: &[u8]) -> Result<Key> {
    if bytes.len() != KEY_BYTES {
        return Err(Error::Invalid("stored object key"));
    }
    Ok(Key::new(
        Kind::from_byte(bytes[0])?,
        bytes[1..].try_into().unwrap(),
    ))
}
fn keys(bytes: &[u8]) -> Result<impl Iterator<Item = Result<Key>> + '_> {
    let (chunks, remainder) = bytes.as_chunks::<KEY_BYTES>();
    if !remainder.is_empty() {
        return Err(Error::Invalid("stored key list"));
    }
    Ok(chunks.iter().map(|chunk| decode_key(chunk)))
}
fn prefixed_key(prefix: &[u8], tail: &[u8]) -> Vec<u8> {
    [prefix, tail].concat()
}
fn unreferenced_key(key: &[u8]) -> [u8; UNREFERENCED.len() + KEY_BYTES] {
    let mut row = [0; UNREFERENCED.len() + KEY_BYTES];
    row[..UNREFERENCED.len()].copy_from_slice(UNREFERENCED);
    row[UNREFERENCED.len()..].copy_from_slice(key);
    row
}
fn head_record(bytes: &[u8]) -> Result<(Anchor, &[u8])> {
    if bytes.len() < 40 {
        return Err(Error::Invalid("stored head"));
    }
    Ok((
        Anchor {
            height: u64::from_be_bytes(bytes[..8].try_into().unwrap()),
            hash: bytes[8..40].try_into().unwrap(),
        },
        &bytes[40..],
    ))
}
fn solution_record(bytes: &[u8]) -> Result<(&[u8], &[u8])> {
    let count = bytes.get(..4).ok_or(Error::Invalid("solution key count"))?;
    let length = (u32::from_be_bytes(count.try_into().unwrap()) as usize)
        .checked_mul(KEY_BYTES)
        .ok_or(Error::Invalid("solution key count"))?;
    bytes[4..]
        .split_at_checked(length)
        .ok_or(Error::Invalid("solution key list"))
}
fn page_bytes(stat: DatabaseStat) -> u64 {
    (stat.branch_pages as u64 + stat.leaf_pages as u64 + stat.overflow_pages as u64)
        * u64::from(stat.page_size)
}
fn object_record(key: Key, value: &[u8]) -> Result<(Id, &[u8])> {
    let (digest, bytes) = value
        .split_at_checked(OBJECT_HEADER_BYTES)
        .ok_or(Error::Invalid("stored object header"))?;
    if bytes.len() > key.kind.ceiling() {
        return Err(Error::Invalid("stored object ceiling"));
    }
    Ok((digest.try_into().unwrap(), bytes))
}
fn verified_bytes(key: Key, value: &[u8]) -> Result<&[u8]> {
    let (digest, bytes) = object_record(key, value)?;
    if physical_digest(bytes) != digest {
        return Err(Error::Invalid("stored object digest"));
    }
    Ok(bytes)
}

fn verify_core_id(work: Id, digest: Id, bytes: &[u8]) -> Result<()> {
    if physical_digest(bytes) != digest {
        return Err(Error::Invalid("stored object digest"));
    }
    if Core::encoded_work_id(bytes)? != work {
        return Err(Error::Invalid("object identity"));
    }
    Ok(())
}

fn verify_core(work: Id, digest: Id, bytes: &[u8]) -> Result<Core> {
    if physical_digest(bytes) != digest {
        return Err(Error::Invalid("stored object digest"));
    }
    let core: Core = decode(bytes)?;
    if core.work_id() != work {
        return Err(Error::Invalid("object identity"));
    }
    Ok(core)
}

fn verify_object(key: Key, digest: Id, bytes: &[u8]) -> Result<()> {
    if key.kind == Kind::Core {
        verify_core_id(key.id, digest, bytes)?;
    } else if hash(key.kind.domain(), bytes) != key.id {
        return Err(Error::Invalid("stored object digest"));
    }
    Ok(())
}

impl Store {
    pub fn open(path: &Path, pool_id: Id, limits: StorageLimits) -> Result<Self> {
        if limits.bytes == 0 || limits.objects == 0 || limits.heads == 0 {
            return Err(Error::Invalid("zero storage limit"));
        }
        let map_bytes = usize::try_from(
            limits
                .bytes
                .checked_add(2 * SOLUTION_RESERVE_BYTES)
                .ok_or(Error::Capacity("storage map size"))?,
        )
        .map_err(|_| Error::Capacity("storage map size"))?
        .max(MIN_MAP_BYTES);
        #[cfg(all(unix, target_pointer_width = "64"))]
        let map_bytes = map_bytes.max(16 << 30);
        std::fs::create_dir_all(path)?;
        if std::fs::symlink_metadata(path)?.file_type().is_symlink() {
            return Err(Error::Invalid("symlink environment"));
        }
        let env = unsafe {
            EnvOpenOptions::new()
                .read_txn_without_tls()
                .map_size(map_bytes)
                .max_dbs(4)
                .open(std::fs::canonicalize(path)?)?
        };
        let mut tx = env.write_txn()?;
        let catalog: Table = env
            .open_database(&tx, None)?
            .ok_or(Error::Invalid("database catalog missing"))?;
        let initializing = catalog.is_empty(&tx)?;
        let meta: Table = env.create_database(&mut tx, Some("meta"))?;
        if initializing {
            meta.put(&mut tx, b"storage_format", &STORAGE_FORMAT.to_be_bytes())?;
            meta.put(&mut tx, b"pool_id", &pool_id)?;
        } else {
            if meta.get(&tx, b"storage_format")? != Some(STORAGE_FORMAT.to_be_bytes().as_slice()) {
                return Err(Error::Invalid("storage format"));
            }
            if meta.get(&tx, b"pool_id")? != Some(pool_id.as_slice()) {
                return Err(Error::Invalid("pool identity mismatch"));
            }
        }
        let objects: Table = env.create_database(&mut tx, Some("objects"))?;
        let heads: Table = env.create_database(&mut tx, Some("heads"))?;
        let aux: Table = env.create_database(&mut tx, Some("aux"))?;
        let stat = objects.stat(&tx)?;
        if stat.entries as u64 > limits.objects.saturating_add(SOLUTION_OBJECTS)
            || page_bytes(stat) > limits.bytes.saturating_add(SOLUTION_RESERVE_BYTES)
            || heads.len(&tx)? > limits.heads as u64
        {
            return Err(Error::Capacity(
                "configured storage limits below existing usage",
            ));
        }
        for row in heads.iter(&tx)? {
            let (_, bytes) = row?;
            let (_, required) = head_record(bytes)?;
            if keys(required)?.count() as u64 > limits.objects.min(MAX_HEAD_KEYS) {
                return Err(Error::Capacity(
                    "configured storage limits below retained heads",
                ));
            }
        }
        tx.commit()?;
        Ok(Self {
            reader: SnapshotReader {
                env,
                meta,
                objects,
                heads,
                aux,
                pool_id,
                byte_limit: limits.bytes,
            },
            path: path.to_owned(),
            limits,
        })
    }
    pub fn reader(&self) -> SnapshotReader {
        self.reader.clone()
    }
    pub fn snapshot(&self) -> Result<Snapshot> {
        self.reader.open()
    }
    pub fn path(&self) -> &Path {
        &self.path
    }
    pub fn pool_id(&self) -> Id {
        self.reader.pool_id
    }
    pub(crate) fn acquisition_key_limit(&self) -> usize {
        self.limits.objects.min(MAX_SOLUTION_KEYS) as usize
    }
    pub(crate) fn head_limit(&self) -> usize {
        self.limits.heads
    }
    pub(crate) fn above_collection_threshold(&self) -> Result<bool> {
        let tx = self.reader.env.read_txn()?;
        let stat = self.reader.objects.stat(&tx)?;
        Ok(
            u128::from(stat.entries as u64) * 5 > u128::from(self.limits.objects) * 4
                || u128::from(page_bytes(stat)) * 5 > u128::from(self.limits.bytes) * 4,
        )
    }
    pub fn revision(&self) -> Result<Option<Revision>> {
        let tx = self.reader.env.read_txn()?;
        self.reader.revision(&tx)
    }
    /// Publish the native root once validation has ruled out every stored head.
    pub(crate) fn set_empty_selection(
        &mut self,
        expected: Option<&Revision>,
        anchor: &Anchor,
        check_anchor: impl FnOnce(&Anchor) -> Result<()>,
    ) -> Result<Revision> {
        let mut tx = self.reader.env.write_txn()?;
        if self.reader.revision(&tx)?.as_ref() != expected {
            return Err(Error::View);
        }
        if let Some(previous) = expected {
            if previous.tip.is_none()
                && previous.anchor == *anchor
                && self.reader.heads.is_empty(&tx)?
            {
                return Ok(previous.clone());
            }
        }
        let next = Revision::advance(expected, anchor.clone(), None)?;
        self.reader.heads.clear(&mut tx)?;
        self.reader.meta.put(&mut tx, REVISION, &next.encode())?;
        check_anchor(anchor)?;
        tx.commit()?;
        Ok(next)
    }
    pub(crate) fn stage_checked(&mut self, objects: &[Object]) -> Result<()> {
        let mut tx = self.reader.env.write_txn()?;
        self.stage_in(&mut tx, objects, false, true)?;
        tx.commit()?;
        Ok(())
    }
    fn stage_in(
        &self,
        tx: &mut RwTxn<'_>,
        objects: &[Object],
        solution: bool,
        preverified: bool,
    ) -> Result<()> {
        let extra_objects = if solution { SOLUTION_OBJECTS } else { 0 };
        let extra_bytes = if solution { SOLUTION_RESERVE_BYTES } else { 0 };
        let mut inserted = false;
        for object in objects {
            let key = key_bytes(object.key);
            let digest = physical_digest(&object.bytes);
            if let Some(previous) = self.reader.objects.get(tx, &key)? {
                if previous.get(..OBJECT_HEADER_BYTES) != Some(digest.as_slice())
                    || previous.get(OBJECT_HEADER_BYTES..) != Some(object.bytes.as_ref())
                {
                    return Err(Error::Invalid("immutable object collision"));
                }
                let unreferenced = unreferenced_key(&key);
                if self.reader.aux.get(tx, &unreferenced)?.is_some() {
                    self.reader.aux.delete(tx, &unreferenced)?;
                }
                continue;
            }
            if !preverified {
                Key::checked(object.key.kind, object.key.id, &object.bytes)?;
            }
            let mut value = Vec::with_capacity(OBJECT_HEADER_BYTES + object.bytes.len());
            value.extend(digest);
            value.extend_from_slice(&object.bytes);
            self.reader.objects.put(tx, &key, &value)?;
            inserted = true;
        }
        if inserted {
            let stat = self.reader.objects.stat(tx)?;
            if stat.entries as u64 > self.limits.objects.saturating_add(extra_objects) {
                return Err(Error::Capacity("storage object quota"));
            }
            if page_bytes(stat) > self.limits.bytes.saturating_add(extra_bytes) {
                return Err(Error::Capacity("pool database bytes"));
            }
        }
        Ok(())
    }
    pub fn heads(&self) -> Result<Vec<Head>> {
        let tx = self.reader.env.read_txn()?;
        self.reader.heads(&tx)
    }
    pub(crate) fn head_keys(&self, revision: &Revision) -> Result<BTreeSet<Key>> {
        let tx = self.reader.env.read_txn()?;
        if self.reader.revision(&tx)?.as_ref() != Some(revision) {
            return Err(Error::View);
        }
        let Some(tip) = revision.tip else {
            return Ok(BTreeSet::new());
        };
        self.reader.head_keys(&tx, tip)
    }
    pub(crate) fn promote(
        &mut self,
        expected: Option<&Revision>,
        result: &Evaluation,
        choose: bool,
        retire: &[Id],
        check_anchor: impl FnOnce(&Anchor) -> Result<()>,
    ) -> Result<Revision> {
        if !choose
            && expected
                .is_none_or(|revision| revision.anchor != result.anchor || revision.tip.is_none())
        {
            return Err(Error::View);
        }
        let mut tx = self.reader.env.write_txn()?;
        if self.reader.revision(&tx)?.as_ref() != expected {
            return Err(Error::View);
        }
        let selected = expected.and_then(|revision| revision.tip);
        if result.required.len() as u64 > self.limits.objects.min(MAX_HEAD_KEYS) {
            return Err(Error::Capacity("head keys"));
        }
        if !choose && selected.is_some_and(|tip| retire.contains(&tip)) {
            return Err(Error::Invalid("retire incumbent"));
        }
        if retire.contains(&result.tip) {
            return Err(Error::Invalid("retire promoted head"));
        }
        self.check_closure(&mut tx, &result.required)?;
        let mut value = Vec::with_capacity(40 + KEY_BYTES * result.required.len());
        value.extend(result.anchor.height.to_be_bytes());
        value.extend(result.anchor.hash);
        for &key in &result.required {
            value.extend(key_bytes(key));
        }
        self.reader.heads.put(&mut tx, &result.tip, &value)?;
        for tip in retire {
            self.reader.heads.delete(&mut tx, tip)?;
        }
        if self.reader.heads.len(&tx)? > self.limits.heads as u64 {
            return Err(Error::Capacity("materialized heads"));
        }
        let next = if choose {
            let next = Revision::advance(expected, result.anchor.clone(), Some(result.tip))?;
            self.reader.meta.put(&mut tx, REVISION, &next.encode())?;
            next
        } else {
            expected.ok_or(Error::View)?.clone()
        };
        check_anchor(&result.anchor)?;
        tx.commit()?;
        Ok(next)
    }
    pub(crate) fn retire_batch(&mut self, tips: &[Id]) -> Result<usize> {
        let mut tx = self.reader.env.write_txn()?;
        if self
            .reader
            .revision(&tx)?
            .and_then(|revision| revision.tip)
            .is_some_and(|tip| tips.contains(&tip))
        {
            return Err(Error::Invalid("retire incumbent"));
        }
        let mut retired = 0;
        for tip in tips {
            retired += usize::from(self.reader.heads.delete(&mut tx, tip)?);
        }
        tx.commit()?;
        Ok(retired)
    }
    fn inventory_pages(&self, tx: &RoTxn<'_>, key: Key) -> Result<Option<Inventory>> {
        self.reader
            .objects
            .get(tx, &key_bytes(key))?
            .map(|value| decode(verified_bytes(key, value)?))
            .transpose()
    }
    fn inventory_pages_unchecked(&self, tx: &RoTxn<'_>, key: Key) -> Result<Option<Inventory>> {
        self.reader
            .objects
            .get(tx, &key_bytes(key))?
            .map(|value| decode(object_record(key, value)?.1))
            .transpose()
    }
    fn check_closure(&self, tx: &mut RwTxn<'_>, required: &BTreeSet<Key>) -> Result<()> {
        let mut pages = HashSet::new();
        for &key in required {
            let encoded = key_bytes(key);
            if key.kind == Kind::Inventory {
                let inventory = self
                    .inventory_pages(tx, key)?
                    .ok_or(Error::Unavailable(key))?;
                pages.extend(inventory.page_keys());
            } else if self.reader.objects.get(tx, &encoded)?.is_none() {
                return Err(Error::Unavailable(key));
            }
            self.reader.aux.delete(tx, &unreferenced_key(&encoded))?;
        }
        for key in pages {
            let encoded = key_bytes(key);
            if self.reader.objects.get(tx, &encoded)?.is_none() {
                return Err(Error::Unavailable(key));
            }
            self.reader.aux.delete(tx, &unreferenced_key(&encoded))?;
        }
        Ok(())
    }
    fn live_keys(&self, tx: &RoTxn<'_>, roots: &BTreeSet<Key>) -> Result<HashSet<Key>> {
        let mut live: HashSet<Key> = roots.iter().copied().collect();
        for row in self.reader.heads.iter(tx)? {
            let (_, bytes) = row?;
            for key in keys(head_record(bytes)?.1)? {
                live.insert(key?);
            }
        }
        for row in self.reader.aux.prefix_iter(tx, SOLUTION_PREFIX)? {
            let (_, bytes) = row?;
            for key in keys(solution_record(bytes)?.0)? {
                live.insert(key?);
            }
        }
        let mut pages = HashSet::new();
        for &key in live.iter().filter(|key| key.kind == Kind::Inventory) {
            // An acquisition root can name an inventory it is still fetching.
            if let Some(inventory) = self.inventory_pages_unchecked(tx, key)? {
                pages.extend(inventory.page_keys());
            }
        }
        live.extend(pages);
        Ok(live)
    }
    pub(crate) fn plan_collect(&self, roots: &BTreeSet<Key>, now: u64) -> Result<CollectPlan> {
        let tx = self.reader.env.read_txn()?;
        let live = self.live_keys(&tx, roots)?;
        let mut mark = Vec::new();
        let mut clear = Vec::new();
        let mut remove = Vec::new();
        for row in self.reader.objects.iter(&tx)? {
            let (encoded, _) = row?;
            let key = decode_key(encoded)?;
            let timestamp = self.reader.aux.get(&tx, &unreferenced_key(encoded))?;
            if live.contains(&key) {
                if timestamp.is_some() {
                    clear.push(key);
                }
            } else if let Some(timestamp) = timestamp {
                let since = u64::from_be_bytes(
                    timestamp
                        .try_into()
                        .map_err(|_| Error::Invalid("unreferenced timestamp"))?,
                );
                if now.saturating_sub(since) >= UNREFERENCED_GRACE_SECONDS {
                    remove.push(key);
                }
            } else {
                mark.push(key);
            }
        }
        Ok(CollectPlan {
            mark,
            clear,
            remove,
        })
    }
    pub(crate) fn apply_collect(
        &self,
        plan: CollectPlan,
        now: u64,
        mut with_roots: impl FnMut(&mut dyn FnMut(&BTreeSet<Key>) -> Result<usize>) -> Result<usize>,
    ) -> Result<usize> {
        for chunk in plan.mark.chunks(COLLECT_BATCH_KEYS) {
            let mut tx = self.reader.env.write_txn()?;
            for &key in chunk {
                let encoded = key_bytes(key);
                let unref = unreferenced_key(&encoded);
                if self.reader.objects.get(&tx, &encoded)?.is_some()
                    && self.reader.aux.get(&tx, &unref)?.is_none()
                {
                    self.reader.aux.put(&mut tx, &unref, &now.to_be_bytes())?;
                }
            }
            tx.commit()?;
        }
        for chunk in plan.clear.chunks(COLLECT_BATCH_KEYS) {
            let mut tx = self.reader.env.write_txn()?;
            for &key in chunk {
                self.reader
                    .aux
                    .delete(&mut tx, &unreferenced_key(&key_bytes(key)))?;
            }
            tx.commit()?;
        }
        let mut removed = 0;
        for chunk in plan.remove.chunks(COLLECT_BATCH_KEYS) {
            // Re-check live roots and commit deletions while holding the caller's
            // node lock so no concurrent job or task can adopt a key mid-batch.
            removed += with_roots(&mut |roots| {
                let mut tx = self.reader.env.write_txn()?;
                let live = self.live_keys(&tx, roots)?;
                let mut deleted = 0;
                for &key in chunk {
                    if live.contains(&key) {
                        continue;
                    }
                    let encoded = key_bytes(key);
                    let unref = unreferenced_key(&encoded);
                    let Some(timestamp) = self.reader.aux.get(&tx, &unref)? else {
                        continue;
                    };
                    let since = u64::from_be_bytes(
                        timestamp
                            .try_into()
                            .map_err(|_| Error::Invalid("unreferenced timestamp"))?,
                    );
                    if now.saturating_sub(since) < UNREFERENCED_GRACE_SECONDS {
                        continue;
                    }
                    if self.reader.objects.delete(&mut tx, &encoded)? {
                        deleted += 1;
                    }
                    self.reader.aux.delete(&mut tx, &unref)?;
                }
                tx.commit()?;
                Ok(deleted)
            })?;
        }
        Ok(removed)
    }
    pub fn collect(&mut self, roots: &BTreeSet<Key>, now: u64) -> Result<usize> {
        let plan = self.plan_collect(roots, now)?;
        self.apply_collect(plan, now, |commit| commit(roots))
    }
    pub(crate) fn binding(&self, key: Key) -> Result<Id> {
        let tx = self.reader.env.read_txn()?;
        Ok(self.reader.get_object(&tx, key)?.0)
    }
    pub fn byte_length(&self, key: Key) -> Result<usize> {
        let tx = self.reader.env.read_txn()?;
        Ok(self.reader.get_object(&tx, key)?.1.len())
    }
    pub fn parent_hint(&self, work: Id) -> Result<Parent> {
        let tx = self.reader.env.read_txn()?;
        self.reader.parent_hint(&tx, work)
    }
}

impl SnapshotReader {
    pub fn open(&self) -> Result<Snapshot> {
        Ok(Snapshot {
            reader: self.clone(),
            txn: Mutex::new(self.env.clone().static_read_txn()?),
            deadline: Instant::now() + Duration::from_secs(30),
        })
    }
    fn revision(&self, tx: &RoTxn<'_>) -> Result<Option<Revision>> {
        self.meta
            .get(tx, REVISION)?
            .map(Revision::decode)
            .transpose()
    }
    fn heads(&self, tx: &RoTxn<'_>) -> Result<Vec<Head>> {
        self.heads
            .iter(tx)?
            .map(|row| {
                let (tip, bytes) = row?;
                Ok(Head {
                    tip: tip
                        .try_into()
                        .map_err(|_| Error::Invalid("stored head ID"))?,
                    anchor: head_record(bytes)?.0,
                })
            })
            .collect()
    }
    fn head_keys(&self, tx: &RoTxn<'_>, tip: Id) -> Result<BTreeSet<Key>> {
        let bytes = self
            .heads
            .get(tx, &tip)?
            .ok_or(Error::Invalid("missing retained head"))?;
        keys(head_record(bytes)?.1)?.collect()
    }
    fn get_object<'a>(&self, tx: &'a RoTxn<'_>, key: Key) -> Result<(Id, &'a [u8])> {
        let value = self
            .objects
            .get(tx, &key_bytes(key))?
            .ok_or(Error::Unavailable(key))?;
        object_record(key, value)
    }
    fn read_reserving(
        &self,
        tx: &RoTxn<'_>,
        key: Key,
        reserve: impl FnOnce(usize) -> Result<()>,
    ) -> Result<(Arc<[u8]>, Id)> {
        let (digest, bytes) = self.get_object(tx, key)?;
        reserve(bytes.len())?;
        verify_object(key, digest, bytes)?;
        Ok((Arc::from(bytes), digest))
    }
    fn parent_hint(&self, tx: &RoTxn<'_>, work: Id) -> Result<Parent> {
        let (digest, bytes) = self.get_object(tx, Key::new(Kind::Core, work))?;
        Ok(verify_core(work, digest, bytes)?.job.parent)
    }
    fn check_present(&self, tx: &RoTxn<'_>, key: Key, expected_digest: Option<Id>) -> Result<()> {
        let (digest, bytes) = self.get_object(tx, key)?;
        if expected_digest.is_some_and(|expected| expected != digest) {
            return Err(Error::Invalid("stored object digest"));
        }
        verify_object(key, digest, bytes)
    }
    pub(crate) fn used_bytes(&self) -> Result<u64> {
        let tx = self.env.read_txn()?;
        Ok(page_bytes(self.objects.stat(&tx)?))
    }
    pub(crate) fn allocated_bytes(&self) -> Result<u64> {
        Ok(self.env.real_disk_size()?)
    }
    pub(crate) fn byte_limit(&self) -> u64 {
        self.byte_limit
    }
}
impl Snapshot {
    pub(crate) fn check_deadline(&self) -> Result<()> {
        if Instant::now() >= self.deadline {
            return Err(Error::EvaluationTime);
        }
        Ok(())
    }
    fn inspect<T>(&self, operation: impl FnOnce(&RoTxn<'_>) -> Result<T>) -> Result<T> {
        self.check_deadline()?;
        let tx = self
            .txn
            .lock()
            .map_err(|_| Error::Invalid("snapshot poisoned"))?;
        let result = operation(&tx)?;
        self.check_deadline()?;
        Ok(result)
    }
    pub fn revision(&self) -> Result<Option<Revision>> {
        self.inspect(|tx| self.reader.revision(tx))
    }
    pub fn heads(&self) -> Result<Vec<Head>> {
        self.inspect(|tx| self.reader.heads(tx))
    }
    pub(crate) fn bindings(&self, keys: &BTreeSet<Key>) -> Result<BTreeMap<Key, Id>> {
        self.inspect(|tx| {
            keys.iter()
                .map(|&key| Ok((key, self.reader.get_object(tx, key)?.0)))
                .collect()
        })
    }
    pub fn byte_length(&self, key: Key) -> Result<usize> {
        self.inspect(|tx| Ok(self.reader.get_object(tx, key)?.1.len()))
    }
    pub fn parent_hint(&self, work: Id) -> Result<Parent> {
        self.inspect(|tx| self.reader.parent_hint(tx, work))
    }
}
impl Source for Snapshot {
    fn read_reserving(
        &self,
        key: Key,
        reserve: impl FnOnce(usize) -> Result<()>,
    ) -> Result<(Arc<[u8]>, Id)> {
        self.inspect(|tx| self.reader.read_reserving(tx, key, reserve))
    }
    fn read(&self, key: Key) -> Result<Arc<[u8]>> {
        self.read_with_digest(key).map(|(bytes, _)| bytes)
    }
    fn read_with_digest(&self, key: Key) -> Result<(Arc<[u8]>, Id)> {
        self.read_reserving(key, |_| Ok(()))
    }
    fn check_present(&self, key: Key, expected_digest: Option<Id>) -> Result<()> {
        self.inspect(|tx| self.reader.check_present(tx, key, expected_digest))
    }
}
impl Source for Store {
    fn read_reserving(
        &self,
        key: Key,
        reserve: impl FnOnce(usize) -> Result<()>,
    ) -> Result<(Arc<[u8]>, Id)> {
        let tx = self.reader.env.read_txn()?;
        self.reader.read_reserving(&tx, key, reserve)
    }
    fn read(&self, key: Key) -> Result<Arc<[u8]>> {
        self.read_with_digest(key).map(|(bytes, _)| bytes)
    }
    fn read_with_digest(&self, key: Key) -> Result<(Arc<[u8]>, Id)> {
        self.read_reserving(key, |_| Ok(()))
    }
    fn check_present(&self, key: Key, expected_digest: Option<Id>) -> Result<()> {
        let tx = self.reader.env.read_txn()?;
        self.reader.check_present(&tx, key, expected_digest)
    }
}

#[cfg(test)]
#[path = "mod_tests.rs"]
mod tests;
