use super::*;
use crate::storage::sharechain::SharechainDb;
fn limits() -> RuntimeLimits {
    RuntimeLimits {
        max_objects: 10,
        max_object_bytes: 1000,
        max_solution_keys: 10,
        max_head_keys: 10,
        max_heads: 10,
    }
}
fn open(path: &std::path::Path) -> SharechainDb {
    SharechainDb::open(path, 16 * 1024 * 1024, [7; 32]).unwrap()
}

fn rk(n: u8) -> RoutingKey {
    RoutingKey {
        kind: Kind::Transaction as u8,
        id: [n; 32],
    }
}
fn object(k: RoutingKey) -> RuntimeObject<'static> {
    RuntimeObject {
        key: k,

        bytes: b"payload",
    }
}
#[test]
fn head_quota_failure_rolls_back_objects_and_selection() {
    let dir = tempfile::tempdir().unwrap();
    let db = open(dir.path());
    let store = db
        .runtime_store(RuntimeLimits {
            max_heads: 1,
            ..limits()
        })
        .unwrap();
    let existing = RuntimeRevision {
        generation: 1,
        tip: Some([2; 32]),
        ..Default::default()
    };
    store
        .apply(
            0,
            RuntimeBatch {
                objects: &[object(rk(2))],
                heads: &[RuntimeHead {
                    id: [2; 32],
                    binding: [2; 32],
                    metadata: b"existing",
                    parent: None,
                    added: &[rk(2)],
                    removed: &[],
                }],
                selection: Some((RuntimeRevision::default(), existing)),
                ..Default::default()
            },
        )
        .unwrap();
    let next = RuntimeRevision {
        generation: 2,
        tip: Some([1; 32]),
        ..existing
    };
    assert!(matches!(
        store.apply(
            5,
            RuntimeBatch {
                objects: &[object(rk(1))],
                heads: &[RuntimeHead {
                    id: [1; 32],
                    binding: [1; 32],
                    metadata: b"new",
                    parent: None,
                    added: &[rk(1)],
                    removed: &[],
                }],
                selection: Some((existing, next)),
                ..Default::default()
            }
        ),
        Err(Error::Quota("runtime head quota"))
    ));
    let snapshot = store.snapshot().unwrap();
    assert_eq!(snapshot.object_count().unwrap(), 1);
    assert!(snapshot.object(rk(1)).unwrap().is_none());
    assert_eq!(snapshot.revision().unwrap(), existing);
    assert_eq!(snapshot.head_keys([2; 32]).unwrap(), Some(vec![rk(2)]));
    assert!(snapshot.head_binding([1; 32]).unwrap().is_none());
    let tx = store.env.read_txn().unwrap();
    assert!(!store.retained_in(&tx, [1; 32]).unwrap());
}

#[test]
fn forks_cas_restart_and_snapshot() {
    let dir = tempfile::tempdir().unwrap();
    let db = open(dir.path());
    let s = db.runtime_store(limits()).unwrap();
    let k = rk(1);
    let w = rk(2);
    s.apply(
        0,
        RuntimeBatch {
            objects: &[object(k), object(w)],
            ..Default::default()
        },
    )
    .unwrap();
    let parent = RuntimeHead {
        id: [10; 32],
        binding: [10; 32],
        metadata: &[],
        parent: None,
        added: &[k, w],
        removed: &[],
    };
    let selected = RuntimeRevision {
        generation: 1,
        anchor_height: 9,
        anchor_hash: [9; 32],
        tip: Some([10; 32]),
    };
    s.apply(
        1,
        RuntimeBatch {
            heads: &[parent],
            selection: Some((RuntimeRevision::default(), selected)),
            ..Default::default()
        },
    )
    .unwrap();
    let old = s.snapshot().unwrap();
    let fork = RuntimeHead {
        id: [11; 32],
        binding: [11; 32],
        metadata: &[],
        parent: Some([10; 32]),
        added: &[],
        removed: &[w],
    };
    s.apply(
        2,
        RuntimeBatch {
            heads: &[fork],
            ..Default::default()
        },
    )
    .unwrap();
    assert_eq!(s.snapshot().unwrap().ref_count(k).unwrap(), 2);
    assert_eq!(old.ref_count(k).unwrap(), 1);
    drop(old);
    assert!(matches!(
        s.apply(
            3,
            RuntimeBatch {
                release_heads: &[[11; 32]],
                selection: Some((RuntimeRevision::default(), selected)),
                ..Default::default()
            }
        ),
        Err(Error::Stale)
    ));
    assert_eq!(s.collect(1000, 10, 10).unwrap().removed, 0);
    drop(s);
    drop(db);
    let db = open(dir.path());
    let s = db.runtime_store(limits()).unwrap();
    assert_eq!(s.snapshot().unwrap().revision().unwrap(), selected);
    assert_eq!(
        s.snapshot()
            .unwrap()
            .object(w)
            .unwrap()
            .unwrap()
            .bytes
            .as_ref(),
        b"payload"
    );
    let next = RuntimeRevision {
        generation: 2,
        tip: None,
        ..selected
    };
    s.apply(
        1001,
        RuntimeBatch {
            release_heads: &[[10; 32], [11; 32]],
            selection: Some((selected, next)),
            ..Default::default()
        },
    )
    .unwrap();
    assert_eq!(s.collect(1001, 10, 10).unwrap().removed, 0);
    assert_eq!(s.collect(1011, 10, 10).unwrap().removed, 2);
}
#[test]
fn immutable_routes_allow_idempotent_staging_and_reject_other_bytes() {
    let dir = tempfile::tempdir().unwrap();
    let db = open(dir.path());
    let s = db.runtime_store(limits()).unwrap();
    let k = rk(1);
    s.apply(
        0,
        RuntimeBatch {
            objects: &[object(k)],
            heads: &[RuntimeHead {
                id: [10; 32],
                binding: [20; 32],
                metadata: &[],
                parent: None,
                added: &[k],
                removed: &[],
            }],
            ..Default::default()
        },
    )
    .unwrap();
    assert!(s
        .apply(
            2,
            RuntimeBatch {
                objects: &[RuntimeObject {
                    key: k,

                    bytes: b"changed",
                }],
                ..Default::default()
            }
        )
        .is_err());
    let old = s.snapshot().unwrap();
    assert_eq!(old.object_count().unwrap(), 1);
    assert_eq!(old.ref_count(k).unwrap(), 1);
    s.apply(
        3,
        RuntimeBatch {
            objects: &[object(k)],
            ..Default::default()
        },
    )
    .unwrap();
    assert_eq!(
        s.snapshot()
            .unwrap()
            .object(k)
            .unwrap()
            .unwrap()
            .bytes
            .as_ref(),
        b"payload"
    );
    s.apply(
        4,
        RuntimeBatch {
            release_heads: &[[10; 32]],
            ..Default::default()
        },
    )
    .unwrap();
    assert_eq!(s.collect(5, 0, 10).unwrap().removed, 1);
    s.apply(
        7,
        RuntimeBatch {
            objects: &[RuntimeObject {
                bytes: b"new",
                ..object(k)
            }],
            ..Default::default()
        },
    )
    .unwrap();
    assert_eq!(
        s.snapshot()
            .unwrap()
            .object(k)
            .unwrap()
            .unwrap()
            .bytes
            .as_ref(),
        b"new"
    );
    assert_eq!(old.object(k).unwrap().unwrap().bytes.as_ref(), b"payload");
}
impl RuntimeStore {
    pub fn collect(&self, now: u64, min_age: u64, limit: usize) -> Result<RuntimeGc> {
        self.collect_keep(now, min_age, limit, &|_| false)
    }
}

impl RuntimeSnapshot {
    pub fn ref_count(&self, routing: RoutingKey) -> Result<u32> {
        self.read(|reader| {
            Ok(reader
                .store
                .db
                .get(reader.txn, &key(b'r', &routing.bytes()))?
                .map_or(0, |value| u32::from_be_bytes(value.try_into().unwrap())))
        })
    }

    pub fn object(&self, routing: RoutingKey) -> Result<Option<StoredObject>> {
        self.inspect_object(routing, |object| object.into_owned())
    }

    pub(in crate::storage) fn retained_keys(&self, id: Id) -> Result<Vec<RoutingKey>> {
        self.read(|reader| load_manifest(reader.store.db, reader.txn, &id))
    }
}

#[test]
fn flat_manifests_enforce_strict_deltas_and_idempotent_publication() {
    let dir = tempfile::tempdir().unwrap();
    let db = open(dir.path());
    let store = db.runtime_store(limits()).unwrap();
    store
        .apply(
            1,
            RuntimeBatch {
                objects: &[object(rk(1)), object(rk(2)), object(rk(3)), object(rk(4))],
                ..Default::default()
            },
        )
        .unwrap();
    let parent = [10; 32];
    db.auxiliary_transaction::<_, Error>(|tx, _| {
        store.retain_manifest_in(
            tx,
            &DependencyManifest {
                id: parent,
                parent: None,
                added: &[rk(3), rk(1)],
                removed: &[],
            },
        )
    })
    .unwrap();

    let child = [11; 32];
    for (base, added, removed) in [
        (parent, &[rk(2), rk(2)][..], &[][..]),
        (parent, &[][..], &[rk(1), rk(1)][..]),
        (parent, &[rk(1)][..], &[rk(1)][..]),
        (parent, &[rk(3)][..], &[][..]),
        (parent, &[][..], &[rk(2)][..]),
        (child, &[][..], &[][..]),
    ] {
        let result = db.auxiliary_transaction::<_, Error>(|tx, _| {
            store.retain_manifest_in(
                tx,
                &DependencyManifest {
                    id: child,
                    parent: Some(base),
                    added,
                    removed,
                },
            )
        });
        assert!(matches!(
            result,
            Err(Error::Invalid("invalid dependency delta"))
        ));
        let retained = db
            .auxiliary_transaction::<_, Error>(|tx, _| store.retained_in(tx, child))
            .unwrap();
        assert!(!retained);
    }

    db.auxiliary_transaction::<_, Error>(|tx, _| {
        store.retain_manifest_in(
            tx,
            &DependencyManifest {
                id: child,
                parent: Some(parent),
                added: &[rk(4), rk(2)],
                removed: &[rk(1)],
            },
        )
    })
    .unwrap();
    assert_eq!(
        store.snapshot().unwrap().retained_keys(child).unwrap(),
        [rk(2), rk(3), rk(4)]
    );
    db.auxiliary_transaction::<_, Error>(|tx, _| store.release_in(tx, parent))
        .unwrap();
    let sorted_added = [rk(2), rk(4)];
    db.auxiliary_transaction::<_, Error>(|tx, _| {
        store.retain_manifest_in(
            tx,
            &DependencyManifest {
                id: child,
                parent: Some(parent),
                added: &sorted_added,
                removed: &[rk(1)],
            },
        )
    })
    .unwrap();
    let changed = db.auxiliary_transaction::<_, Error>(|tx, _| {
        store.retain_manifest_in(
            tx,
            &DependencyManifest {
                id: child,
                parent: Some(parent),
                added: &sorted_added,
                removed: &[],
            },
        )
    });
    assert!(matches!(
        changed,
        Err(Error::Invalid("immutable dependency manifest changed"))
    ));
    db.auxiliary_transaction::<_, Error>(|tx, _| store.release_in(tx, child))
        .unwrap();
    let retained = db
        .auxiliary_transaction::<_, Error>(|tx, _| store.retained_in(tx, child))
        .unwrap();
    assert!(!retained);
    assert_eq!(store.collect(1000, 0, 10).unwrap().removed, 4);
    assert_eq!(store.snapshot().unwrap().object_count().unwrap(), 0);
}

#[test]
fn winning_solution_objects_use_reserved_capacity_without_admitting_peer_growth() {
    let dir = tempfile::tempdir().unwrap();
    let db = open(dir.path());
    let mut policy = limits();
    policy.max_objects = 1;
    let store = db.runtime_store(policy).unwrap();
    store
        .apply(
            0,
            RuntimeBatch {
                objects: &[object(rk(1))],
                ..Default::default()
            },
        )
        .unwrap();
    assert!(matches!(
        store.apply(
            0,
            RuntimeBatch {
                objects: &[object(rk(2))],
                ..Default::default()
            }
        ),
        Err(Error::Quota(_))
    ));
    db.solution_transaction::<_, Error>(|tx, table| {
        store.apply_in(
            tx,
            0,
            RuntimeBatch {
                objects: &[object(rk(2))],
                ..Default::default()
            },
            true,
        )?;
        store.retain_in(tx, [50; 32], &[rk(1), rk(2)])?;
        table.put(tx, b"test-solution", b"block")?;
        Ok(())
    })
    .unwrap();
    assert_eq!(store.snapshot().unwrap().object_count().unwrap(), 2);
    assert!(matches!(
        store.apply(
            0,
            RuntimeBatch {
                objects: &[object(rk(3))],
                ..Default::default()
            }
        ),
        Err(Error::Quota(_))
    ));
}

fn inventory_bytes(owner: u8, pages: [Id; codec::COUPON_LEAVES_PER_ROW]) -> Vec<u8> {
    codec::encode(&Inventory {
        owner: [owner; 33],
        epoch: codec::Anchor {
            height: 0,
            hash: [0; 32],
        },
        pages,
    })
    .unwrap()
}

fn inventory_key(id: u8) -> RoutingKey {
    RoutingKey {
        kind: Kind::Inventory as u8,
        id: [id; 32],
    }
}

fn coupon_page_key(id: u8) -> RoutingKey {
    RoutingKey {
        kind: Kind::CouponPage as u8,
        id: [id; 32],
    }
}

#[test]
fn inventory_ownership_keeps_shared_and_duplicate_pages_through_serving_grace() {
    let dir = tempfile::tempdir().unwrap();
    let db = open(dir.path());
    let store = db.runtime_store(limits()).unwrap();
    let [first, shared, last] = [1, 2, 3].map(coupon_page_key);
    let [a, b] = [10, 11].map(inventory_key);
    let mut a_pages = [first.id; codec::COUPON_LEAVES_PER_ROW];
    let mut b_pages = [last.id; codec::COUPON_LEAVES_PER_ROW];
    a_pages[0] = shared.id;
    b_pages[0] = shared.id;
    let a_bytes = inventory_bytes(1, a_pages);
    let b_bytes = inventory_bytes(2, b_pages);
    let objects = [
        object(first),
        object(shared),
        object(last),
        RuntimeObject {
            key: a,
            bytes: &a_bytes,
        },
        RuntimeObject {
            key: b,
            bytes: &b_bytes,
        },
    ];
    let heads = [&a, &b].map(|routing| RuntimeHead {
        id: routing.id,
        binding: routing.id,
        metadata: &[],
        parent: None,
        added: std::slice::from_ref(routing),
        removed: &[],
    });
    store
        .apply(
            1,
            RuntimeBatch {
                objects: &objects,
                heads: &heads,
                ..Default::default()
            },
        )
        .unwrap();
    store
        .apply(
            2,
            RuntimeBatch {
                objects: &objects,
                ..Default::default()
            },
        )
        .unwrap();
    for inventory in [a, b] {
        assert_eq!(
            store
                .snapshot()
                .unwrap()
                .head_keys(inventory.id)
                .unwrap()
                .unwrap(),
            [inventory]
        );
    }

    assert_eq!(
        store
            .collect_keep(999, 900, 10, &|_| false)
            .unwrap()
            .removed,
        0
    );
    store
        .retire_head(1000, RuntimeRevision::default(), a.id)
        .unwrap();
    assert_eq!(
        store
            .collect_keep(1899, 900, 10, &|_| false)
            .unwrap()
            .removed,
        0
    );
    assert_eq!(
        store
            .collect_keep(1900, 900, 10, &|_| false)
            .unwrap()
            .removed,
        1
    );
    let snapshot = store.snapshot().unwrap();
    assert!(snapshot.object(a).unwrap().is_none());
    assert!(snapshot.object(first).unwrap().is_some());
    drop(snapshot);

    assert_eq!(
        store
            .collect_keep(1900, 900, 10, &|_| false)
            .unwrap()
            .removed,
        1
    );
    let snapshot = store.snapshot().unwrap();
    assert!(snapshot.object(first).unwrap().is_none());
    assert!(snapshot.object(shared).unwrap().is_some());
    assert!(snapshot.object(last).unwrap().is_some());
    assert!(snapshot.object(b).unwrap().is_some());
}

#[test]
fn collection_reports_cursor_continuation_and_refcount_protection() {
    let dir = tempfile::tempdir().unwrap();
    let db = open(dir.path());
    let store = db
        .runtime_store(RuntimeLimits {
            max_objects: 400,
            max_solution_keys: 400,
            max_head_keys: 400,
            ..limits()
        })
        .unwrap();
    let keys: Vec<_> = (0..300u16)
        .map(|n| {
            let mut id = [0; 32];
            id[..2].copy_from_slice(&n.to_be_bytes());
            RoutingKey {
                kind: Kind::Transaction as u8,
                id,
            }
        })
        .collect();
    let objects: Vec<_> = keys.iter().map(|key| object(*key)).collect();
    store
        .apply(
            1,
            RuntimeBatch {
                objects: &objects,
                ..Default::default()
            },
        )
        .unwrap();
    let owners = [[77; 32], [78; 32]];
    db.auxiliary_transaction::<_, Error>(|tx, _| {
        store.retain_in(tx, owners[0], &keys[..1])?;
        store.retain_in(tx, owners[1], &keys[..280])
    })
    .unwrap();
    db.auxiliary_transaction::<_, Error>(|tx, _| store.release_in(tx, owners[0]))
        .unwrap();

    let first = store.collect(2, 0, 16).unwrap();
    assert!((1..=128).contains(&first.examined));
    assert!(first.cursor_pending);
    assert!(first.pending());
    // The scan may yield on its wall-clock budget before it spends the
    // deletion budget. Check cursor progress across every such turn.
    let complete = |mut stats: RuntimeGc, now| {
        let (mut examined, mut removed) = (stats.examined, stats.removed);
        while stats.cursor_pending {
            stats = store.collect_keep(now, 0, 256, &|_| false).unwrap();
            assert!(stats.examined > 0);
            examined += stats.examined;
            removed += stats.removed;
            assert!(examined <= keys.len());
        }
        assert!(!stats.pending());
        (examined, removed)
    };
    assert_eq!(complete(first, 2), (300, 20));
    let snapshot = store.snapshot().unwrap();
    assert_eq!(snapshot.object_count().unwrap(), 280);
    assert!(snapshot.object(keys[0]).unwrap().is_some());
    assert!(snapshot.object(keys[280]).unwrap().is_none());
    drop(snapshot);

    db.auxiliary_transaction::<_, Error>(|tx, _| store.release_in(tx, owners[1]))
        .unwrap();
    let stats = store.collect(3, 0, 256).unwrap();
    assert_eq!(complete(stats, 3), (280, 280));
    assert_eq!(store.snapshot().unwrap().object_count().unwrap(), 0);
    let follow_up = store.collect(4, 0, 256).unwrap();
    assert_eq!(follow_up.examined, 0);
}
