use crate::codec::{self, Inventory};
use crate::objects::Kind;
use crate::storage::sharechain::{physical_digest as digest, Error, Id, Result, RoutingKey};
use heed::{types::Bytes, Database, Env, RoTxn, RwTxn, WithoutTls};
use std::{collections::BTreeSet, ops::Bound, sync::Arc};

const OBJECT_HEADER_BYTES: usize = 32;
const RECOVERY_TIP: &[u8] = b"RECOVERY-TIP";
const ROLLBACK_TIP: &[u8] = b"ROLLBACK-TIP";

fn rollback_owner() -> Id {
    codec::hash("NATIVE_ROLLBACK_CHECKPOINT", &[0])
}

pub struct RuntimeObject<'a> {
    pub key: RoutingKey,
    pub bytes: &'a [u8],
}
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct StoredObject<Bytes = Arc<[u8]>> {
    pub digest: Id,
    pub seen: u64,
    pub bytes: Bytes,
}
impl StoredObject<&[u8]> {
    pub(in crate::storage) fn into_owned(self) -> StoredObject {
        StoredObject {
            digest: self.digest,
            seen: self.seen,
            bytes: Arc::from(self.bytes),
        }
    }
}
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct RuntimeLimits {
    pub max_objects: u64,
    pub max_object_bytes: u64,
    pub max_solution_keys: u64,
    pub max_head_keys: u64,
    pub max_heads: u64,
}
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct RuntimeRevision {
    pub generation: u64,
    pub anchor_height: u64,
    pub anchor_hash: Id,
    pub tip: Option<Id>,
}
impl RuntimeRevision {
    fn encode(self) -> Vec<u8> {
        let mut v = Vec::new();
        v.extend(self.generation.to_be_bytes());
        v.extend(self.anchor_height.to_be_bytes());
        v.extend(self.anchor_hash);
        v.push(self.tip.is_some() as u8);
        v.extend(self.tip.unwrap_or([0; 32]));
        v
    }
    fn decode(v: &[u8]) -> Result<Self> {
        if v.len() != 81 || v[48] > 1 || (v[48] == 0 && v[49..] != [0; 32]) {
            return Err(Error::Invalid("runtime revision"));
        }
        Ok(Self {
            generation: u64::from_be_bytes(v[..8].try_into().unwrap()),
            anchor_height: u64::from_be_bytes(v[8..16].try_into().unwrap()),
            anchor_hash: v[16..48].try_into().unwrap(),
            tip: (v[48] == 1).then(|| v[49..].try_into().unwrap()),
        })
    }
}
pub struct RuntimeHead<'a> {
    pub id: Id,
    pub binding: Id,
    pub metadata: &'a [u8],
    pub parent: Option<Id>,
    pub added: &'a [RoutingKey],
    pub removed: &'a [RoutingKey],
}
pub struct DependencyManifest<'a> {
    pub id: Id,
    pub parent: Option<Id>,
    pub added: &'a [RoutingKey],
    pub removed: &'a [RoutingKey],
}
#[derive(Default)]
pub struct RuntimeBatch<'a> {
    pub objects: &'a [RuntimeObject<'a>],
    pub heads: &'a [RuntimeHead<'a>],
    pub release_heads: &'a [Id],
    pub selection: Option<(RuntimeRevision, RuntimeRevision)>,
    pub expect_revision: Option<RuntimeRevision>,
}
#[derive(Clone)]
pub struct RuntimeStore {
    env: Env<WithoutTls>,
    budget: super::budget::DatabaseBudget,
    db: Database<Bytes, Bytes>,
    limits: RuntimeLimits,
}
#[derive(Clone)]
pub struct RuntimeSnapshot {
    store: RuntimeStore,
    txn: std::sync::Arc<std::sync::Mutex<RoTxn<'static, WithoutTls>>>,
}
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct RuntimeGc {
    pub examined: usize,
    pub removed: usize,
    pub cursor_pending: bool,
}
impl RuntimeGc {
    pub fn pending(&self) -> bool {
        self.cursor_pending
    }
}

fn key(prefix: u8, tail: &[u8]) -> Vec<u8> {
    let mut v = vec![prefix];
    v.extend(tail);
    v
}

fn load_manifest(
    db: Database<Bytes, Bytes>,
    tx: &RoTxn<'_, WithoutTls>,
    id: &Id,
) -> Result<Vec<RoutingKey>> {
    let bytes = db.get(tx, &key(b'm', id))?.ok_or(Error::Missing)?;
    let (keys, remainder) = bytes.as_chunks::<33>();
    if !remainder.is_empty() {
        return Err(Error::Invalid("dependency manifest encoding"));
    }
    keys.iter().map(|key| RoutingKey::decode(key)).collect()
}

fn manifest_retained(
    db: Database<Bytes, Bytes>,
    tx: &RoTxn<'_, WithoutTls>,
    id: &Id,
) -> Result<bool> {
    Ok(db.get(tx, &key(b'm', id))?.is_some())
}

fn protected_key(
    db: Database<Bytes, Bytes>,
    tx: &RoTxn<'_, WithoutTls>,
    routing: RoutingKey,
) -> Result<bool> {
    Ok(db.get(tx, &key(b'r', &routing.bytes()))?.is_some())
}

fn change_key_refs(
    db: Database<Bytes, Bytes>,
    tx: &mut RwTxn<'_>,
    keys: &[RoutingKey],
    add: bool,
) -> Result<()> {
    for routing in keys {
        let row = key(b'r', &routing.bytes());
        let count = match db.get(tx, &row)? {
            None => 0,
            Some(value) if value.len() == 4 => u32::from_be_bytes(value.try_into().unwrap()),
            _ => return Err(Error::Invalid("dependency refcount encoding")),
        };
        let next = if add {
            count.checked_add(1)
        } else {
            count.checked_sub(1)
        }
        .ok_or(Error::Invalid("dependency refcount overflow or underflow"))?;
        if next == 0 {
            db.delete(tx, &row)?;
        } else {
            db.put(tx, &row, &next.to_be_bytes())?;
        }
    }
    Ok(())
}

fn publish_manifest(
    db: Database<Bytes, Bytes>,
    tx: &mut RwTxn<'_>,
    m: &DependencyManifest<'_>,
    transfer_parent: bool,
) -> Result<()> {
    let mut added = m.added.to_vec();
    let mut removed = m.removed.to_vec();
    added.sort_unstable();
    removed.sort_unstable();
    if m.parent == Some(m.id)
        || added.windows(2).any(|pair| pair[0] == pair[1])
        || removed.windows(2).any(|pair| pair[0] == pair[1])
        || added.iter().any(|key| removed.binary_search(key).is_ok())
    {
        return Err(Error::Invalid("invalid dependency delta"));
    }

    let mut raw = b"dependency-manifest".to_vec();
    raw.push(u8::from(m.parent.is_some()));
    raw.extend(m.parent.unwrap_or([0; 32]));
    for keys in [&added, &removed] {
        raw.extend((keys.len() as u64).to_be_bytes());
        for key in keys {
            raw.extend(key.bytes());
        }
    }
    let digest = codec::hash("DEPENDENCY_MANIFEST", &raw);
    let digest_row = key(b'd', &m.id);
    if let Some(stored) = db.get(tx, &digest_row)? {
        if stored != digest {
            return Err(Error::Invalid("immutable dependency manifest changed"));
        }
        if manifest_retained(db, tx, &m.id)? {
            return Ok(());
        }
    }

    let base = match m.parent {
        Some(parent) => load_manifest(db, tx, &parent)?,
        None => Vec::new(),
    };
    if removed.iter().any(|key| base.binary_search(key).is_err())
        || added.iter().any(|key| base.binary_search(key).is_ok())
    {
        return Err(Error::Invalid("invalid dependency delta"));
    }

    let mut next = Vec::with_capacity(base.len() - removed.len() + added.len());
    let mut added_iter = added.iter().copied().peekable();
    let mut removed_iter = removed.iter().copied().peekable();
    for key in base {
        if removed_iter.next_if_eq(&key).is_some() {
            continue;
        }
        while let Some(added_key) = added_iter.next_if(|added_key| *added_key < key) {
            next.push(added_key);
        }
        next.push(key);
    }
    next.extend(added_iter);
    let mut packed = Vec::with_capacity(next.len() * 33);
    for key in &next {
        packed.extend(key.bytes());
    }
    db.put(tx, &digest_row, &digest)?;
    db.put(tx, &key(b'm', &m.id), &packed)?;
    if transfer_parent {
        change_key_refs(db, tx, &added, true)?;
        change_key_refs(db, tx, &removed, false)
    } else {
        change_key_refs(db, tx, &next, true)
    }
}

fn delete_manifest(db: Database<Bytes, Bytes>, tx: &mut RwTxn<'_>, id: &Id) -> Result<()> {
    db.delete(tx, &key(b'm', id))?;
    db.delete(tx, &key(b'd', id))?;
    Ok(())
}

fn release_manifest(db: Database<Bytes, Bytes>, tx: &mut RwTxn<'_>, id: &Id) -> Result<()> {
    let keys =
        load_manifest(db, tx, id).map_err(|_| Error::Invalid("dependency root not retained"))?;
    delete_manifest(db, tx, id)?;
    change_key_refs(db, tx, &keys, false)
}

fn manifest_difference(
    db: Database<Bytes, Bytes>,
    tx: &RoTxn<'_, WithoutTls>,
    left: &Id,
    right: &Id,
) -> Result<Vec<RoutingKey>> {
    let mut left = load_manifest(db, tx, left)?;
    let mut right = load_manifest(db, tx, right)?.into_iter().peekable();
    left.retain(|key| {
        while right.next_if(|candidate| candidate < key).is_some() {}
        right.next_if_eq(key).is_none()
    });
    Ok(left)
}

fn num(v: Option<&[u8]>) -> Result<u64> {
    match v {
        None => Ok(0),
        Some(v) if v.len() == 8 => Ok(u64::from_be_bytes(v.try_into().unwrap())),
        _ => Err(Error::Invalid("runtime counter")),
    }
}
fn inventory_pages(bytes: &[u8]) -> Result<Vec<Id>> {
    let mut pages = codec::decode::<Inventory>(bytes)
        .map_err(|_| Error::Invalid("runtime inventory encoding"))?
        .pages
        .to_vec();
    pages.sort_unstable();
    pages.dedup();
    Ok(pages)
}

fn stored_inventory_pages(value: &[u8]) -> Result<Vec<Id>> {
    inventory_pages(
        value
            .get(OBJECT_HEADER_BYTES..)
            .ok_or(Error::Invalid("runtime object encoding"))?,
    )
}

fn change_page_refs(
    db: Database<Bytes, Bytes>,
    tx: &mut RwTxn<'_>,
    pages: Vec<Id>,
    add: bool,
) -> Result<()> {
    for id in pages {
        let row = key(b'c', &id);
        let count = match db.get(tx, &row)? {
            None => 0,
            Some(value) if value.len() == 4 => u32::from_be_bytes(value.try_into().unwrap()),
            _ => return Err(Error::Invalid("runtime page refcount encoding")),
        };
        let next = if add {
            count.checked_add(1)
        } else {
            count.checked_sub(1)
        }
        .ok_or(Error::Invalid(
            "runtime page refcount overflow or underflow",
        ))?;
        if next == 0 {
            db.delete(tx, &row)?;
        } else {
            db.put(tx, &row, &next.to_be_bytes())?;
        }
    }
    Ok(())
}

impl RuntimeStore {
    #[cfg(test)]
    pub(crate) fn corrupt_object_payload_for_test(
        &self,
        routing: RoutingKey,
        payload_offset: Option<usize>,
    ) -> Result<()> {
        let mut tx = self.env.write_txn()?;
        let row = key(b'o', &routing.bytes());
        let mut bytes = self.db.get(&tx, &row)?.ok_or(Error::Missing)?.to_vec();
        let index = match payload_offset {
            Some(offset) => OBJECT_HEADER_BYTES.checked_add(offset),
            None => bytes.len().checked_sub(1),
        }
        .filter(|index| *index >= OBJECT_HEADER_BYTES && *index < bytes.len())
        .ok_or(Error::Invalid("test payload offset"))?;
        bytes[index] ^= 1;
        self.db.put(&mut tx, &row, &bytes)?;
        tx.commit()?;
        Ok(())
    }

    pub(crate) fn open(
        env: Env<WithoutTls>,
        limits: RuntimeLimits,
        budget: super::budget::DatabaseBudget,
    ) -> Result<Self> {
        if [
            limits.max_objects,
            limits.max_object_bytes,
            limits.max_solution_keys,
            limits.max_head_keys,
            limits.max_heads,
        ]
        .contains(&0)
        {
            return Err(Error::Invalid("runtime zero limit"));
        }
        let mut tx = env.write_txn()?;
        let previous_bytes = budget.used(&tx)?;
        let db: Database<Bytes, Bytes> = env.create_database(&mut tx, Some("runtime_atomic"))?;
        if num(db.get(&tx, b"COUNT")?)?
            > limits
                .max_objects
                .saturating_add(super::budget::SOLUTION_OBJECTS)
        {
            return Err(Error::Quota(
                "configured runtime limits below existing usage",
            ));
        }
        let mut heads = 0u64;
        for row in db.prefix_iter(&tx, b"h")? {
            let (_, value) = row?;
            if value.len() != 40 {
                return Err(Error::Invalid("runtime head"));
            }
            heads += 1;
            if heads > limits.max_heads || num(Some(&value[..8]))? > limits.max_head_keys {
                return Err(Error::Quota(
                    "configured runtime limits below retained heads",
                ));
            }
        }
        budget.check(&tx, previous_bytes, 0)?;
        tx.commit()?;
        Ok(Self {
            env,
            budget,
            db,
            limits,
        })
    }
    pub fn snapshot(&self) -> Result<RuntimeSnapshot> {
        Ok(RuntimeSnapshot {
            store: self.clone(),
            txn: std::sync::Arc::new(std::sync::Mutex::new(self.env.clone().static_read_txn()?)),
        })
    }
    fn revision(&self, tx: &RoTxn<'_, WithoutTls>) -> Result<RuntimeRevision> {
        self.db
            .get(tx, b"REVISION")?
            .map(RuntimeRevision::decode)
            .transpose()
            .map(|v| v.unwrap_or_default())
    }
    fn seen(&self, tx: &RoTxn<'_, WithoutTls>, route: &[u8]) -> Result<u64> {
        num(Some(
            self.db
                .get(tx, &key(b't', route))?
                .ok_or(Error::Missing)?,
        ))
    }
    pub fn apply(&self, now: u64, batch: RuntimeBatch<'_>) -> Result<RuntimeRevision> {
        self.apply_with(now, batch, |_| Ok(()))
    }

    pub(crate) fn retire_head(&self, now: u64, expected: RuntimeRevision, id: Id) -> Result<()> {
        let mut tx = self.env.write_txn()?;
        self.apply_in(
            &mut tx,
            now,
            RuntimeBatch {
                release_heads: &[id],
                expect_revision: Some(expected),
                ..Default::default()
            },
            false,
        )?;
        tx.commit()?;
        Ok(())
    }

    pub(crate) fn apply_with(
        &self,
        now: u64,
        batch: RuntimeBatch<'_>,
        finish: impl FnOnce(&mut RwTxn<'_>) -> Result<()>,
    ) -> Result<RuntimeRevision> {
        let mut tx = self.env.write_txn()?;
        let previous_bytes = self.budget.used(&tx)?;
        let next = self.apply_in(&mut tx, now, batch, false)?;
        finish(&mut tx)?;
        self.budget.check(&tx, previous_bytes, 0)?;
        tx.commit()?;
        Ok(next)
    }
    pub(crate) fn apply_in(
        &self,
        tx: &mut RwTxn<'_>,
        now: u64,
        batch: RuntimeBatch<'_>,
        solution: bool,
    ) -> Result<RuntimeRevision> {
        let max_objects = self.limits.max_objects.saturating_add(if solution {
            super::budget::SOLUTION_OBJECTS
        } else {
            0
        });
        if batch.objects.len() as u64 > max_objects
            || batch.heads.len() as u64 > self.limits.max_heads
            || batch.release_heads.len() as u64 > self.limits.max_heads
            || batch.heads.iter().any(|h| {
                h.added.len() as u64 > self.limits.max_head_keys
                    || h.removed.len() as u64 > self.limits.max_head_keys
            })
        {
            return Err(Error::Quota("runtime batch quota"));
        }
        let previous = self.revision(tx)?;
        if batch
            .expect_revision
            .is_some_and(|expected| expected != previous)
        {
            return Err(Error::Stale);
        }
        if let Some((expected, next)) = batch.selection {
            if expected != previous {
                return Err(Error::Stale);
            }
            if next.generation
                != previous
                    .generation
                    .checked_add(1)
                    .ok_or(Error::Invalid("runtime generation overflow"))?
            {
                return Err(Error::Invalid("runtime generation"));
            }
        }
        let previous_count = num(self.db.get(tx, b"COUNT")?)?;
        let mut count = previous_count;
        for object in batch.objects {
            if object.bytes.len() as u64 > self.limits.max_object_bytes {
                return Err(Error::Quota("runtime object quota"));
            }
            let d = digest(object.bytes);
            let route = object.key.bytes();
            let row = key(b'o', &route);
            if let Some(old) = self.db.get(tx, &row)? {
                if old.get(..OBJECT_HEADER_BYTES) != Some(d.as_slice())
                    || old[OBJECT_HEADER_BYTES..] != *object.bytes
                {
                    return Err(Error::Invalid("runtime immutable collision"));
                }
                continue;
            }
            let mut value = d.to_vec();
            value.extend(object.bytes);
            count = count
                .checked_add(1)
                .ok_or(Error::Invalid("runtime count overflow"))?;
            if count > max_objects {
                return Err(Error::Quota("runtime object quota"));
            }
            if object.key.kind == Kind::Inventory as u8 {
                change_page_refs(self.db, tx, inventory_pages(object.bytes)?, true)?;
            }
            self.db.put(tx, &row, &value)?;
            self.db.put(tx, &key(b't', &route), &now.to_be_bytes())?;
        }
        let mut released: BTreeSet<RoutingKey> = batch
            .heads
            .iter()
            .flat_map(|head| head.removed.iter().copied())
            .collect();
        let replacement = match batch.heads {
            [head] => Some(head.binding),
            _ => None,
        };
        let retire_manifest = |tx: &mut RwTxn<'_>,
                               released: &mut BTreeSet<RoutingKey>,
                               binding: &Id,
                               transferred: bool| {
            if transferred {
                // The successor owns the inherited refs. Its removals are already in `released`.
                return delete_manifest(self.db, tx, binding);
            }
            released.extend(match replacement {
                Some(kept) => manifest_difference(self.db, tx, binding, &kept)?,
                None => load_manifest(self.db, tx, binding)?,
            });
            release_manifest(self.db, tx, binding)
        };
        let mut transferred_releases = BTreeSet::new();
        for (index, head) in batch.heads.iter().enumerate() {
            if head.metadata.len() > 4096 {
                return Err(Error::Invalid("runtime head metadata"));
            }
            let old_binding = self
                .db
                .get(tx, &key(b'h', &head.id))?
                .map(|v| {
                    if v.len() != 40 {
                        return Err(Error::Invalid("runtime head"));
                    }
                    Ok::<Id, Error>(v[8..].try_into().unwrap())
                })
                .transpose()?;
            for row in self.db.prefix_iter(tx, b"h")? {
                let (id, v) = row?;
                if v.len() != 40 {
                    return Err(Error::Invalid("runtime head"));
                }
                if id[1..] != head.id && v[8..] == head.binding {
                    return Err(Error::Invalid("runtime shared head binding"));
                }
            }
            let (parent_count, parent_binding) = match head.parent {
                Some(parent) => {
                    let value = self
                        .db
                        .get(tx, &key(b'h', &parent))?
                        .ok_or(Error::Missing)?;
                    if value.len() != 40 {
                        return Err(Error::Invalid("runtime head"));
                    }
                    (
                        num(Some(&value[..8]))?,
                        Some(value[8..].try_into().unwrap()),
                    )
                }
                None => (0, None),
            };
            let size = parent_count
                .checked_sub(head.removed.len() as u64)
                .and_then(|n| n.checked_add(head.added.len() as u64))
                .ok_or(Error::Invalid("runtime membership size"))?;
            if size > self.limits.max_head_keys {
                return Err(Error::Quota("runtime head quota"));
            }
            let released_parent = head.parent.filter(|id| batch.release_heads.contains(id));
            let transfer_parent = head.parent.is_some()
                && parent_binding != Some(head.binding)
                && (old_binding == parent_binding || released_parent.is_some())
                && !batch.heads.iter().enumerate().any(|(other_index, other)| {
                    (other_index != index && other.parent == head.parent)
                        || released_parent == Some(other.id)
                })
                && !manifest_retained(self.db, tx, &head.binding)?;
            self.retain_manifest(
                tx,
                &DependencyManifest {
                    id: head.binding,
                    parent: parent_binding,
                    added: head.added,
                    removed: head.removed,
                },
                transfer_parent,
            )?;
            if let Some(old) = old_binding.filter(|old| *old != head.binding) {
                retire_manifest(
                    tx,
                    &mut released,
                    &old,
                    transfer_parent && Some(old) == parent_binding,
                )?;
            }
            if transfer_parent {
                transferred_releases.extend(released_parent);
            }
            let mut value = size.to_be_bytes().to_vec();
            value.extend(head.binding);
            self.db.put(tx, &key(b'h', &head.id), &value)?;
            self.db.put(tx, &key(b'j', &head.id), head.metadata)?;
        }
        for id in batch.release_heads {
            if let Some(value) = self.db.get(tx, &key(b'h', id))? {
                if value.len() != 40 {
                    return Err(Error::Invalid("runtime head"));
                }
                let binding: Id = value[8..].try_into().unwrap();
                retire_manifest(
                    tx,
                    &mut released,
                    &binding,
                    transferred_releases.contains(id),
                )?;
                self.db.delete(tx, &key(b'h', id))?;
                self.db.delete(tx, &key(b'j', id))?;
                if self.db.get(tx, RECOVERY_TIP)? == Some(id.as_slice()) {
                    self.db.delete(tx, RECOVERY_TIP)?;
                }
            }
        }
        // With one publication, its own removals and the manifest differences
        // above already exclude every key it keeps.
        if let Some(binding) = replacement {
            if !manifest_retained(self.db, tx, &binding)? {
                return Err(Error::Missing);
            }
        } else {
            for head in batch.heads {
                for routing in load_manifest(self.db, tx, &head.binding)? {
                    released.remove(&routing);
                }
            }
        }
        for routing in released {
            let route = routing.bytes();
            let released_at = now.max(self.seen(tx, &route)?);
            self.db
                .put(tx, &key(b't', &route), &released_at.to_be_bytes())?;
        }
        let mut heads = 0u64;
        for row in self.db.prefix_iter(tx, b"h")? {
            row?;
            heads = heads
                .checked_add(1)
                .ok_or(Error::Invalid("runtime heads overflow"))?;
        }
        if heads > self.limits.max_heads {
            return Err(Error::Quota("runtime head quota"));
        }
        let next = batch.selection.map(|(_, n)| n).unwrap_or(previous);
        if let Some(tip) = next.tip {
            if self.db.get(tx, &key(b'h', &tip))?.is_none() {
                return Err(Error::Missing);
            }
        }
        if count != previous_count {
            self.db.put(tx, b"COUNT", &count.to_be_bytes())?;
        }
        if next != previous {
            match (previous.tip, next.tip) {
                (Some(tip), None) if self.db.get(tx, &key(b'h', &tip))?.is_some() => {
                    self.db.put(tx, RECOVERY_TIP, &tip)?;
                }
                (None, Some(_)) => {
                    self.db.delete(tx, RECOVERY_TIP)?;
                }
                _ => {}
            }
            self.db.put(tx, b"REVISION", &next.encode())?;
        }
        Ok(next)
    }
    pub(in crate::storage) fn retention_fits(&self, keys: usize) -> bool {
        keys as u64 <= self.limits.max_solution_keys
    }
    pub(in crate::storage) fn retain_in(
        &self,
        tx: &mut RwTxn<'_>,
        id: Id,
        keys: &[RoutingKey],
    ) -> Result<()> {
        if !self.retention_fits(keys.len()) {
            return Err(Error::Quota("retained dependency keys"));
        }
        if keys.len() <= 1 {
            return self.retain_from_in(tx, id, keys, None);
        }
        let parent = self
            .revision(tx)?
            .tip
            .map(|tip| {
                let head = self.db.get(tx, &key(b'h', &tip))?.ok_or(Error::Missing)?;
                if head.len() != 40 {
                    return Err(Error::Invalid("runtime head"));
                }
                Ok::<Id, Error>(head[8..].try_into().unwrap())
            })
            .transpose()?;
        self.retain_from_in(tx, id, keys, parent)
    }
    /// Derive an independent retained owner from an existing immutable manifest.
    /// The parent is only a construction base: it may be released afterwards.
    fn retain_from_in(
        &self,
        tx: &mut RwTxn<'_>,
        id: Id,
        keys: &[RoutingKey],
        parent: Option<Id>,
    ) -> Result<()> {
        if !self.retention_fits(keys.len()) {
            return Err(Error::Quota("retained dependency keys"));
        }
        let previous: BTreeSet<_> = match parent {
            Some(parent) => load_manifest(self.db, tx, &parent)?.into_iter().collect(),
            None => BTreeSet::new(),
        };
        let required: BTreeSet<_> = keys.iter().copied().collect();
        let added: Vec<_> = required.difference(&previous).copied().collect();
        let removed: Vec<_> = previous.difference(&required).copied().collect();
        self.retain_manifest_in(
            tx,
            &DependencyManifest {
                id,
                parent,
                added: &added,
                removed: &removed,
            },
        )
    }
    pub(in crate::storage) fn retain_manifest_in(
        &self,
        tx: &mut RwTxn<'_>,
        manifest: &DependencyManifest<'_>,
    ) -> Result<()> {
        self.retain_manifest(tx, manifest, false)
    }

    fn retain_manifest(
        &self,
        tx: &mut RwTxn<'_>,
        manifest: &DependencyManifest<'_>,
        transfer_parent: bool,
    ) -> Result<()> {
        // The parent manifest already protects its objects from collection.
        for &routing in manifest.added {
            let value = self
                .db
                .get(tx, &key(b'o', &routing.bytes()))?
                .ok_or(Error::MissingDependency(routing))?;
            if routing.kind == Kind::Inventory as u8 {
                for id in stored_inventory_pages(value)? {
                    let page = RoutingKey {
                        kind: Kind::CouponPage as u8,
                        id,
                    };
                    if self.db.get(tx, &key(b'o', &page.bytes()))?.is_none() {
                        return Err(Error::MissingDependency(page));
                    }
                }
            }
        }
        publish_manifest(self.db, tx, manifest, transfer_parent)
    }
    pub(crate) fn release_in(&self, tx: &mut RwTxn<'_>, id: Id) -> Result<()> {
        release_manifest(self.db, tx, &id)
    }
    pub(crate) fn retained_in(&self, tx: &RoTxn<'_, WithoutTls>, id: Id) -> Result<bool> {
        manifest_retained(self.db, tx, &id)
    }

    pub(in crate::storage) fn replace_rollback_in(
        &self,
        tx: &mut RwTxn<'_>,
        checkpoint: Option<(Id, Id)>,
    ) -> Result<()> {
        let id = rollback_owner();
        if manifest_retained(self.db, tx, &id)? {
            release_manifest(self.db, tx, &id)?;
        }
        if let Some((tip, binding)) = checkpoint {
            self.retain_manifest_in(
                tx,
                &DependencyManifest {
                    id,
                    parent: Some(binding),
                    added: &[],
                    removed: &[],
                },
            )?;
            self.db.put(tx, ROLLBACK_TIP, &tip)?;
        } else {
            self.db.delete(tx, ROLLBACK_TIP)?;
        }
        Ok(())
    }

    pub fn collect_keep(
        &self,
        now: u64,
        min_age: u64,
        limit: usize,
        keep: &dyn Fn(RoutingKey) -> bool,
    ) -> Result<RuntimeGc> {
        if limit == 0 {
            return Ok(RuntimeGc::default());
        }
        let mut tx = self.env.write_txn()?;
        let cursor = self.db.get(&tx, b"GC-CURSOR")?.map(ToOwned::to_owned);
        let start = cursor
            .as_deref()
            .map_or(Bound::Included(b"o".as_slice()), Bound::Excluded);
        let mut stats = RuntimeGc::default();
        let mut removals = Vec::new();
        let mut last_examined = None;
        {
            // Most rows belong to the live history. Scan ahead without
            // copying them so that protected rows do not spend the deletion
            // budget. Bound the read work separately from the writes.
            let scan_limit = limit.saturating_mul(8);
            let deadline = std::time::Instant::now() + std::time::Duration::from_millis(20);
            for row in self.db.range(&tx, &(start, Bound::Excluded(b"p".as_slice())))? {
                if stats.examined == scan_limit
                    || removals.len() == limit
                    || stats.examined > 0 && std::time::Instant::now() >= deadline
                {
                    stats.cursor_pending = true;
                    break;
                }
                let (key, value) = row?;
                let key: [u8; 34] = key
                    .try_into()
                    .map_err(|_| Error::Invalid("runtime object encoding"))?;
                if value.len() < OBJECT_HEADER_BYTES {
                    return Err(Error::Invalid("runtime object encoding"));
                }
                let routing = RoutingKey::decode(&key[1..])?;
                let seen = self.seen(&tx, &key[1..])?;
                if now.checked_sub(seen).is_some_and(|age| age >= min_age)
                    && !(routing.kind == Kind::CouponPage as u8
                        && self.db.get(&tx, &self::key(b'c', &routing.id))?.is_some())
                    && !protected_key(self.db, &tx, routing)?
                    && !keep(routing)
                {
                    removals.push(key);
                }
                stats.examined += 1;
                last_examined = Some(key);
            }
        }
        for row in &removals {
            if row[1] == Kind::Inventory as u8 {
                let value = self.db.get(&tx, row)?.ok_or(Error::Missing)?;
                let pages = stored_inventory_pages(value)?;
                change_page_refs(self.db, &mut tx, pages, false)?;
            }
            self.db.delete(&mut tx, row)?;
            self.db.delete(&mut tx, &key(b't', &row[1..]))?;
        }
        stats.removed = removals.len();
        if stats.cursor_pending {
            self.db.put(&mut tx, b"GC-CURSOR", &last_examined.unwrap())?;
        } else if cursor.is_some() {
            self.db.delete(&mut tx, b"GC-CURSOR")?;
        }
        if !removals.is_empty() {
            let count = num(self.db.get(&tx, b"COUNT")?)?
                .checked_sub(removals.len() as u64)
                .ok_or(Error::Invalid("runtime count underflow"))?;
            self.db.put(&mut tx, b"COUNT", &count.to_be_bytes())?;
        }
        tx.commit()?;
        Ok(stats)
    }
}
impl RuntimeSnapshot {
    pub(in crate::storage) fn has_rollback_checkpoint(&self) -> Result<bool> {
        self.read(|reader| manifest_retained(reader.store.db, reader.txn, &rollback_owner()))
    }
    pub(in crate::storage) fn rollback_tip(&self) -> Result<Option<Id>> {
        self.read(|reader| {
            reader.store.db.get(reader.txn, ROLLBACK_TIP)?
                .map(|bytes| bytes.try_into().map_err(|_| Error::Invalid("rollback tip")))
                .transpose()
        })
    }
    fn read<T>(&self, f: impl FnOnce(RuntimeReader<'_>) -> Result<T>) -> Result<T> {
        let txn = self
            .txn
            .lock()
            .map_err(|_| Error::Invalid("runtime snapshot mutex poisoned"))?;
        f(RuntimeReader {
            store: &self.store,
            txn: &txn,
        })
    }
    pub fn revision(&self) -> Result<RuntimeRevision> {
        self.read(|reader| reader.revision())
    }
    pub(in crate::storage) fn recovery_tip(&self) -> Result<Option<Id>> {
        self.read(|reader| {
            Ok(reader
                .store
                .db
                .get(reader.txn, RECOVERY_TIP)?
                .and_then(|bytes| bytes.try_into().ok()))
        })
    }
    pub fn object_count(&self) -> Result<u64> {
        self.read(|reader| num(reader.store.db.get(reader.txn, b"COUNT")?))
    }
    pub fn heads(&self, limit: usize) -> Result<Vec<(Id, Vec<u8>)>> {
        self.read(|reader| reader.heads(limit))
    }
    #[cfg(test)]
    pub fn object(&self, routing: RoutingKey) -> Result<Option<StoredObject>> {
        self.inspect_object(routing, |object| object.into_owned())
    }
    pub(in crate::storage) fn inspect_object<T>(
        &self,
        routing: RoutingKey,
        inspect: impl FnOnce(StoredObject<&[u8]>) -> T,
    ) -> Result<Option<T>> {
        self.read(|reader| Ok(reader.object(routing)?.map(inspect)))
    }
    pub fn head_keys(&self, id: Id) -> Result<Option<Vec<RoutingKey>>> {
        self.read(|reader| reader.head_keys(id))
    }
    #[cfg(test)]
    pub(in crate::storage) fn retained_keys(&self, id: Id) -> Result<Vec<RoutingKey>> {
        self.read(|reader| load_manifest(reader.store.db, reader.txn, &id))
    }
    pub fn head_binding(&self, id: Id) -> Result<Option<Id>> {
        self.read(|reader| reader.head_binding(id))
    }
}
struct RuntimeReader<'a> {
    store: &'a RuntimeStore,
    txn: &'a RoTxn<'static, WithoutTls>,
}
impl RuntimeReader<'_> {
    pub fn revision(&self) -> Result<RuntimeRevision> {
        self.store.revision(self.txn)
    }
    pub fn heads(&self, limit: usize) -> Result<Vec<(Id, Vec<u8>)>> {
        self.store
            .db
            .prefix_iter(self.txn, b"h")?
            .take(limit.min(usize::try_from(self.store.limits.max_heads).unwrap_or(usize::MAX)))
            .map(|row| {
                let (k, v) = row?;
                if k.len() != 33 || v.len() != 40 {
                    return Err(Error::Invalid("runtime head"));
                }
                let id: Id = k[1..].try_into().unwrap();
                let metadata = self
                    .store
                    .db
                    .get(self.txn, &key(b'j', &id))?
                    .ok_or(Error::Missing)?;
                if metadata.len() > 4096 {
                    return Err(Error::Invalid("runtime head metadata"));
                }
                Ok((id, metadata.to_vec()))
            })
            .collect()
    }
    fn object(&self, routing: RoutingKey) -> Result<Option<StoredObject<&[u8]>>> {
        let route = routing.bytes();
        let Some(value) = self.store.db.get(self.txn, &key(b'o', &route))? else {
            return Ok(None);
        };
        let (stored_digest, bytes) = value
            .split_first_chunk::<OBJECT_HEADER_BYTES>()
            .ok_or(Error::Invalid("runtime object"))?;
        Ok(Some(StoredObject {
            digest: *stored_digest,
            seen: self.store.seen(self.txn, &route)?,
            bytes,
        }))
    }
    pub fn head_binding(&self, id: Id) -> Result<Option<Id>> {
        self.store
            .db
            .get(self.txn, &key(b'h', &id))?
            .map(|value| {
                if value.len() != 40 {
                    return Err(Error::Invalid("runtime head"));
                }
                Ok(value[8..].try_into().unwrap())
            })
            .transpose()
    }
    pub fn head_keys(&self, id: Id) -> Result<Option<Vec<RoutingKey>>> {
        let Some(value) = self.store.db.get(self.txn, &key(b'h', &id))? else {
            return Ok(None);
        };
        if value.len() != 40 {
            return Err(Error::Invalid("runtime head"));
        }
        let binding: Id = value[8..].try_into().unwrap();
        load_manifest(self.store.db, self.txn, &binding).map(Some)
    }
}

#[cfg(test)]
#[path = "runtime_store_tests.rs"]
mod tests;
