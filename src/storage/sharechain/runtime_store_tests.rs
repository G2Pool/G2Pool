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

#[test]
fn runtime_limits_are_startup_policy_and_smaller_limits_preserve_retained_data() {
    let dir = tempfile::tempdir().unwrap();
    let db = open(dir.path());
    let original = limits();
    let runtime = db.runtime_store(original).unwrap();
    runtime
        .apply(
            0,
            RuntimeBatch {
                objects: &[object(rk(1))],
                heads: &[RuntimeHead {
                    id: [1; 32],
                    binding: [2; 32],
                    metadata: b"head",
                    parent: None,
                    added: &[rk(1)],
                    removed: &[],
                }],
                ..Default::default()
            },
        )
        .unwrap();
    drop(runtime);
    let smaller = RuntimeLimits {
        max_objects: 1,
        max_heads: 1,
        max_head_keys: 1,
        max_solution_keys: 1,
        ..original
    };
    let runtime = db.runtime_store(smaller).unwrap();
    assert!(runtime
        .snapshot()
        .unwrap()
        .object(rk(1))
        .unwrap()
        .is_some());
    assert!(runtime
        .apply(
            1,
            RuntimeBatch {
                objects: &[object(rk(2))],
                ..Default::default()
            }
        )
        .is_err());
    assert!(runtime
        .snapshot()
        .unwrap()
        .object(rk(2))
        .unwrap()
        .is_none());
    assert_eq!(
        runtime
            .snapshot()
            .unwrap()
            .head_keys([1; 32])
            .unwrap()
            .unwrap(),
        vec![rk(1)]
    );
    assert!(runtime
        .db
        .get(&runtime.env.read_txn().unwrap(), b"LIMITS")
        .unwrap()
        .is_none());
    drop(runtime);
    let runtime = db.runtime_store(original).unwrap();
    runtime
        .apply(
            2,
            RuntimeBatch {
                heads: &[RuntimeHead {
                    id: [3; 32],
                    binding: [4; 32],
                    metadata: b"second",
                    parent: None,
                    added: &[rk(1)],
                    removed: &[],
                }],
                ..Default::default()
            },
        )
        .unwrap();
    assert!(matches!(db.runtime_store(smaller), Err(Error::Quota(_))));
    assert_eq!(runtime.snapshot().unwrap().heads(10).unwrap().len(), 2);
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
    assert_eq!(
        old.object(k).unwrap().unwrap().bytes.as_ref(),
        b"payload"
    );
}
#[test]
fn owned_snapshot_head_binding_replacement_metadata_and_gc_keep() {
    let dir = tempfile::tempdir().unwrap();
    let db = open(dir.path());
    let s = db.runtime_store(limits()).unwrap();
    let k = rk(1);
    let extra = rk(2);
    let inherited = rk(3);
    s.apply(
        0,
        RuntimeBatch {
            objects: &[object(k), object(extra), object(inherited)],
            heads: &[RuntimeHead {
                id: [10; 32],
                binding: [20; 32],
                metadata: b"first",
                parent: None,
                added: &[k, inherited],
                removed: &[],
            }],
            ..Default::default()
        },
    )
    .unwrap();
    let old = s.snapshot().unwrap();
    let cloned = old.clone();
    s.apply(
        1,
        RuntimeBatch {
            heads: &[RuntimeHead {
                id: [10; 32],
                binding: [21; 32],
                metadata: b"second",
                parent: Some([10; 32]),
                added: &[extra],
                removed: &[k],
            }],
            expect_revision: Some(RuntimeRevision::default()),
            ..Default::default()
        },
    )
    .unwrap();
    let current = s.snapshot().unwrap();
    assert_eq!(current.head_binding([10; 32]).unwrap(), Some([21; 32]));
    assert_eq!(current.retained_keys([21; 32]).unwrap(), [extra, inherited]);
    assert_manifest_released(&current, [20; 32]);
    assert_eq!(
        current.heads(10).unwrap(),
        vec![([10; 32], b"second".to_vec())]
    );
    assert_eq!(
        cloned.head_keys([10; 32]).unwrap(),
        Some(vec![k, inherited])
    );
    assert_routes(
        &current,
        &[
            (k, 0, Some(1)),
            (extra, 1, Some(0)),
            (inherited, 1, Some(0)),
        ],
    );
    drop(current);
    assert_eq!(s.collect(900, 900, 10).unwrap().removed, 0);
    assert_eq!(s.collect(901, 900, 10).unwrap().removed, 1);
    assert_routes(
        &s.snapshot().unwrap(),
        &[(k, 0, None), (extra, 1, Some(0)), (inherited, 1, Some(0))],
    );
    s.apply(
        902,
        RuntimeBatch {
            release_heads: &[[10; 32]],
            ..Default::default()
        },
    )
    .unwrap();
    assert_eq!(
        s.collect_keep(903, 0, 10, &|key| key == extra)
            .unwrap()
            .removed,
        1
    );
    assert!(s.snapshot().unwrap().object(extra).unwrap().is_some());
    drop(s);
    drop(db);
    assert!(old.object(k).unwrap().is_some());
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
}

fn assert_routes(snapshot: &RuntimeSnapshot, expected: &[(RoutingKey, u32, Option<u64>)]) {
    for &(routing, refs, seen) in expected {
        assert_eq!(snapshot.ref_count(routing).unwrap(), refs, "{routing:?}");
        assert_eq!(
            snapshot.object(routing).unwrap().map(|object| object.seen),
            seen,
            "{routing:?}"
        );
    }
}

fn assert_manifest_released(snapshot: &RuntimeSnapshot, binding: Id) {
    snapshot
        .read(|reader| {
            for prefix in *b"md" {
                assert!(reader
                    .store
                    .db
                    .get(reader.txn, &key(prefix, &binding))?
                    .is_none());
            }
            Ok(())
        })
        .unwrap();
}

#[test]
fn flat_manifests_enforce_strict_deltas_and_idempotent_publication() {
    let dir = tempfile::tempdir().unwrap();
    let db = open(dir.path());
    let store = db.runtime_store(limits()).unwrap();
    let mut tx = store.env.write_txn().unwrap();
    let parent = [10; 32];
    publish_manifest(
        store.db,
        &mut tx,
        &DependencyManifest {
            id: parent,
            parent: None,
            added: &[rk(3), rk(1)],
            removed: &[],
        },
        false,
    )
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
        assert!(matches!(
            publish_manifest(
                store.db,
                &mut tx,
                &DependencyManifest {
                    id: child,
                    parent: Some(base),
                    added,
                    removed,
                },
                false,
            ),
            Err(Error::Invalid("invalid dependency delta"))
        ));
        assert!(!manifest_retained(store.db, &tx, &child).unwrap());
        assert!(store.db.get(&tx, &key(b'd', &child)).unwrap().is_none());
    }

    let mut manifest = DependencyManifest {
        id: child,
        parent: Some(parent),
        added: &[rk(4), rk(2)],
        removed: &[rk(1)],
    };
    publish_manifest(store.db, &mut tx, &manifest, false).unwrap();
    assert_eq!(
        load_manifest(store.db, &tx, &child).unwrap(),
        [rk(2), rk(3), rk(4)]
    );
    release_manifest(store.db, &mut tx, &parent).unwrap();
    let sorted_added = [rk(2), rk(4)];
    manifest.added = &sorted_added;
    publish_manifest(store.db, &mut tx, &manifest, false).unwrap();
    manifest.removed = &[];
    assert!(matches!(
        publish_manifest(store.db, &mut tx, &manifest, false),
        Err(Error::Invalid("immutable dependency manifest changed"))
    ));
    release_manifest(store.db, &mut tx, &child).unwrap();
    assert_eq!(store.db.prefix_iter(&tx, b"r").unwrap().count(), 0);
}

#[test]
fn collecting_immutable_objects_also_reclaims_their_metadata() {
    let dir = tempfile::tempdir().unwrap();
    let db = open(dir.path());
    let store = db.runtime_store(limits()).unwrap();
    for round in 0..20 {
        let object = object(rk(round));
        store
            .apply(
                0,
                RuntimeBatch {
                    objects: &[object],
                    ..Default::default()
                },
            )
            .unwrap();
        assert_eq!(store.collect(1000, 0, 10).unwrap().removed, 1);
    }
    assert_eq!(store.snapshot().unwrap().object_count().unwrap(), 0);
    let tx = store.env.read_txn().unwrap();
    for prefix in [b"o", b"t"] {
        assert_eq!(store.db.prefix_iter(&tx, prefix).unwrap().count(), 0);
    }
}

#[test]
fn durable_retention_shares_head_dependencies_and_releases_atomically() {
    let dir = tempfile::tempdir().unwrap();
    let db = open(dir.path());
    let store = db.runtime_store(limits()).unwrap();
    let keys = [rk(1), rk(2), rk(3)];
    let selected = RuntimeRevision {
        generation: 1,
        tip: Some([10; 32]),
        ..Default::default()
    };
    store
        .apply(
            0,
            RuntimeBatch {
                objects: &[object(keys[0]), object(keys[1]), object(keys[2])],
                heads: &[RuntimeHead {
                    id: [10; 32],
                    binding: [20; 32],
                    metadata: &[],
                    parent: None,
                    added: &keys[..2],
                    removed: &[],
                }],
                selection: Some((RuntimeRevision::default(), selected)),
                ..Default::default()
            },
        )
        .unwrap();
    let retain = [30; 32];
    let result: Result<()> = db.solution_transaction(|tx, table| {
        store.retain_in(tx, retain, &[keys[0], keys[2]])?;
        table.put(tx, b"test-intent", b"block")?;
        Err(Error::Quota("injected failure"))
    });
    assert!(result.is_err());
    assert!(db.auxiliary_read(b"test-intent").unwrap().is_none());
    assert!(!store
        .retained_in(&db.env.read_txn().unwrap(), retain)
        .unwrap());
    db.solution_transaction::<_, Error>(|tx, table| {
        store.retain_in(tx, retain, &[keys[0], keys[2]])?;
        table.put(tx, b"test-intent", b"block")?;
        Ok(())
    })
    .unwrap();
    store
        .apply(
            1,
            RuntimeBatch {
                release_heads: &[[10; 32]],
                selection: Some((
                    selected,
                    RuntimeRevision {
                        generation: 2,
                        tip: None,
                        ..selected
                    },
                )),
                ..Default::default()
            },
        )
        .unwrap();
    for _ in 0..20 {
        store.collect(3600, 0, 10).unwrap();
    }
    let snapshot = store.snapshot().unwrap();
    assert!(snapshot.object(keys[0]).unwrap().is_some());
    assert!(snapshot.object(keys[1]).unwrap().is_none());
    assert!(snapshot.object(keys[2]).unwrap().is_some());
    drop(snapshot);
    db.solution_transaction::<_, Error>(|tx, table| {
        store.release_in(tx, retain)?;
        table.delete(tx, b"test-intent")?;
        Ok(())
    })
    .unwrap();
    for _ in 0..20 {
        store.collect(7200, 0, 10).unwrap();
    }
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

#[test]
fn collection_keeps_up_with_sustained_head_updates() {
    let dir = tempfile::tempdir().unwrap();
    let db = open(dir.path());
    let mut bounds = limits();
    bounds.max_objects = 10000;
    bounds.max_head_keys = 10000;
    let store = db.runtime_store(bounds).unwrap();
    let route = |n: u64| RoutingKey {
        kind: Kind::Transaction as u8,
        id: digest(&n.to_be_bytes()),
    };
    let initial: Vec<_> = (0..2000u64).map(route).collect();
    let initial_objects: Vec<_> = initial.iter().copied().map(object).collect();
    let mut previous = digest(b"initial");
    store
        .apply(
            0,
            RuntimeBatch {
                objects: &initial_objects,
                heads: &[RuntimeHead {
                    id: previous,
                    binding: previous,
                    metadata: &[],
                    parent: None,
                    added: &initial,
                    removed: &[],
                }],
                ..Default::default()
            },
        )
        .unwrap();
    for minute in 0..20u64 {
        for share in 0..6u64 {
            let offset = (minute * 6 + share) * 6;
            let start = 2000 + offset;
            let added: Vec<_> = (start..start + 6).map(route).collect();
            let objects: Vec<_> = added.iter().copied().map(object).collect();
            let next = digest(&(start + 1000000).to_be_bytes());
            store
                .apply(
                    minute * 60,
                    RuntimeBatch {
                        objects: &objects,
                        heads: &[RuntimeHead {
                            id: next,
                            binding: next,
                            metadata: &[],
                            parent: Some(previous),
                            added: &added,
                            removed: &initial[offset as usize..(offset + 6) as usize],
                        }],
                        release_heads: &[previous],
                        ..Default::default()
                    },
                )
                .unwrap();
            previous = next;
        }
        let mut reclaimed = 0;
        loop {
            let stats = store.collect(minute * 60, 0, 256).unwrap();
            reclaimed += stats.removed;
            if !stats.pending() {
                break;
            }
        }
        assert_eq!(reclaimed, 36);
        let tx = store.env.read_txn().unwrap();
        assert_eq!(store.db.prefix_iter(&tx, b"m").unwrap().count(), 1);
        assert_eq!(store.db.prefix_iter(&tx, b"d").unwrap().count(), 1);
        let refs = store.db.prefix_iter(&tx, b"r").unwrap();
        let mut live = 0;
        for row in refs {
            let (_, count) = row.unwrap();
            assert_eq!(count, 1u32.to_be_bytes());
            live += 1;
        }
        assert_eq!(live, initial.len());
        drop(tx);
        assert_eq!(store.snapshot().unwrap().object_count().unwrap(), 2000);
    }
}

#[test]
fn extending_and_releasing_a_head_transfers_refs_and_preserves_serving_grace() {
    let dir = tempfile::tempdir().unwrap();
    let db = open(dir.path());
    let runtime = db.runtime_store(limits()).unwrap();
    let [removed, inherited, added, covered] = [rk(1), rk(2), rk(3), rk(4)];
    let parent = [1; 32];
    let parent_binding = [3; 32];
    let child = [2; 32];
    let child_binding = [4; 32];
    let other_head = [5; 32];
    let other_binding = [6; 32];
    let selected = RuntimeRevision {
        generation: 1,
        tip: Some(parent),
        ..Default::default()
    };
    runtime
        .apply(
            1,
            RuntimeBatch {
                objects: &[removed, inherited, covered].map(object),
                heads: &[
                    RuntimeHead {
                        id: parent,
                        binding: parent_binding,
                        parent: None,
                        added: &[removed, inherited],
                        removed: &[],
                        metadata: b"parent",
                    },
                    RuntimeHead {
                        id: other_head,
                        binding: other_binding,
                        parent: None,
                        added: &[inherited, covered],
                        removed: &[],
                        metadata: b"covered",
                    },
                ],
                selection: Some((RuntimeRevision::default(), selected)),
                ..Default::default()
            },
        )
        .unwrap();
    assert_routes(
        &runtime.snapshot().unwrap(),
        &[
            (removed, 1, Some(1)),
            (inherited, 2, Some(1)),
            (covered, 1, Some(1)),
        ],
    );
    let next = RuntimeRevision {
        generation: 2,
        tip: Some(child),
        ..selected
    };
    runtime
        .apply(
            1000,
            RuntimeBatch {
                objects: &[object(added)],
                heads: &[RuntimeHead {
                    id: child,
                    binding: child_binding,
                    parent: Some(parent),
                    added: &[added],
                    removed: &[removed],
                    metadata: b"child",
                }],
                release_heads: &[parent, other_head],
                selection: Some((selected, next)),
                ..Default::default()
            },
        )
        .unwrap();
    let snapshot = runtime.snapshot().unwrap();
    assert_eq!(snapshot.revision().unwrap(), next);
    assert_eq!(snapshot.heads(10).unwrap(), [(child, b"child".to_vec())]);
    assert_eq!(
        snapshot.retained_keys(child_binding).unwrap(),
        [inherited, added]
    );
    assert_manifest_released(&snapshot, parent_binding);
    assert_manifest_released(&snapshot, other_binding);
    assert_eq!(
        snapshot
            .read(|reader| Ok(reader.store.db.prefix_iter(reader.txn, b"j")?.count()))
            .unwrap(),
        1
    );
    assert_routes(
        &snapshot,
        &[
            (removed, 0, Some(1000)),
            (inherited, 1, Some(1)),
            (added, 1, Some(1000)),
            (covered, 0, Some(1000)),
        ],
    );
    drop(snapshot);
    assert_eq!(runtime.collect(1899, 900, 10).unwrap().removed, 0);
    assert_eq!(runtime.collect(1900, 900, 10).unwrap().removed, 2);
    assert_routes(
        &runtime.snapshot().unwrap(),
        &[
            (removed, 0, None),
            (inherited, 1, Some(1)),
            (added, 1, Some(1000)),
            (covered, 0, None),
        ],
    );
}

#[test]
fn shared_parent_in_a_release_batch_leaves_independent_branch_refs() {
    let dir = tempfile::tempdir().unwrap();
    let db = open(dir.path());
    let runtime = db.runtime_store(limits()).unwrap();
    let [shared, left_only, right_only, obsolete] = [rk(1), rk(2), rk(3), rk(4)];
    let [parent, left, right] = [[1; 32], [2; 32], [3; 32]];
    runtime
        .apply(
            1,
            RuntimeBatch {
                objects: &[shared, left_only, right_only, obsolete].map(object),
                heads: &[RuntimeHead {
                    id: parent,
                    binding: parent,
                    parent: None,
                    added: &[shared, left_only, right_only, obsolete],
                    removed: &[],
                    metadata: &[],
                }],
                ..Default::default()
            },
        )
        .unwrap();
    runtime
        .apply(
            1000,
            RuntimeBatch {
                heads: &[
                    RuntimeHead {
                        id: left,
                        binding: left,
                        parent: Some(parent),
                        added: &[],
                        removed: &[right_only, obsolete],
                        metadata: &[],
                    },
                    RuntimeHead {
                        id: right,
                        binding: right,
                        parent: Some(parent),
                        added: &[],
                        removed: &[left_only, obsolete],
                        metadata: &[],
                    },
                ],
                release_heads: &[parent],
                ..Default::default()
            },
        )
        .unwrap();
    let snapshot = runtime.snapshot().unwrap();
    assert_eq!(snapshot.retained_keys(left).unwrap(), [shared, left_only]);
    assert_eq!(snapshot.retained_keys(right).unwrap(), [shared, right_only]);
    assert_manifest_released(&snapshot, parent);
    assert_routes(
        &snapshot,
        &[
            (shared, 2, Some(1)),
            (left_only, 1, Some(1)),
            (right_only, 1, Some(1)),
            (obsolete, 0, Some(1000)),
        ],
    );
    drop(snapshot);
    runtime
        .apply(
            1010,
            RuntimeBatch {
                release_heads: &[left],
                ..Default::default()
            },
        )
        .unwrap();
    assert_routes(
        &runtime.snapshot().unwrap(),
        &[
            (shared, 1, Some(1010)),
            (left_only, 0, Some(1010)),
            (right_only, 1, Some(1)),
            (obsolete, 0, Some(1000)),
        ],
    );
    assert_eq!(runtime.collect(1900, 900, 10).unwrap().removed, 1);
    assert_eq!(runtime.collect(1910, 900, 10).unwrap().removed, 1);
    assert_routes(
        &runtime.snapshot().unwrap(),
        &[
            (shared, 1, Some(1010)),
            (left_only, 0, None),
            (right_only, 1, Some(1)),
            (obsolete, 0, None),
        ],
    );
}

#[test]
fn transferring_a_recovery_head_preserves_the_rollback_checkpoint() {
    let dir = tempfile::tempdir().unwrap();
    let db = open(dir.path());
    let runtime = db.runtime_store(limits()).unwrap();
    let [inherited, checkpoint_only, added] = [rk(1), rk(2), rk(3)];
    let [parent, child] = [[1; 32], [2; 32]];
    let selected = RuntimeRevision {
        generation: 1,
        tip: Some(parent),
        ..Default::default()
    };
    runtime
        .apply(
            1,
            RuntimeBatch {
                objects: &[inherited, checkpoint_only, added].map(object),
                heads: &[RuntimeHead {
                    id: parent,
                    binding: parent,
                    parent: None,
                    added: &[inherited, checkpoint_only],
                    removed: &[],
                    metadata: &[],
                }],
                selection: Some((RuntimeRevision::default(), selected)),
                ..Default::default()
            },
        )
        .unwrap();
    let deselected = RuntimeRevision {
        generation: 2,
        tip: None,
        ..selected
    };
    runtime
        .apply_with(
            10,
            RuntimeBatch {
                selection: Some((selected, deselected)),
                ..Default::default()
            },
            |tx| runtime.replace_rollback_in(tx, Some((parent, parent))),
        )
        .unwrap();
    let snapshot = runtime.snapshot().unwrap();
    assert_eq!(snapshot.recovery_tip().unwrap(), Some(parent));
    assert_eq!(snapshot.rollback_tip().unwrap(), Some(parent));
    assert_routes(
        &snapshot,
        &[
            (inherited, 2, Some(1)),
            (checkpoint_only, 2, Some(1)),
            (added, 0, Some(1)),
        ],
    );
    drop(snapshot);
    runtime
        .apply(
            1000,
            RuntimeBatch {
                heads: &[RuntimeHead {
                    id: child,
                    binding: child,
                    parent: Some(parent),
                    added: &[added],
                    removed: &[checkpoint_only],
                    metadata: &[],
                }],
                release_heads: &[parent],
                ..Default::default()
            },
        )
        .unwrap();
    let snapshot = runtime.snapshot().unwrap();
    assert_eq!(snapshot.revision().unwrap(), deselected);
    assert_eq!(snapshot.recovery_tip().unwrap(), None);
    assert_eq!(snapshot.rollback_tip().unwrap(), Some(parent));
    assert_manifest_released(&snapshot, parent);
    assert_eq!(
        snapshot.retained_keys(rollback_owner()).unwrap(),
        [inherited, checkpoint_only]
    );
    assert_eq!(snapshot.retained_keys(child).unwrap(), [inherited, added]);
    assert_routes(
        &snapshot,
        &[
            (inherited, 2, Some(1)),
            (checkpoint_only, 1, Some(1000)),
            (added, 1, Some(1)),
        ],
    );
    drop(snapshot);
    assert_eq!(runtime.collect(1900, 900, 10).unwrap().removed, 0);
    runtime
        .apply_with(1900, RuntimeBatch::default(), |tx| {
            runtime.replace_rollback_in(tx, None)
        })
        .unwrap();
    assert_routes(
        &runtime.snapshot().unwrap(),
        &[
            (inherited, 1, Some(1)),
            (checkpoint_only, 0, Some(1000)),
            (added, 1, Some(1)),
        ],
    );
    assert_eq!(runtime.collect(1900, 900, 10).unwrap().removed, 1);
    let snapshot = runtime.snapshot().unwrap();
    assert_eq!(snapshot.rollback_tip().unwrap(), None);
    assert_manifest_released(&snapshot, rollback_owner());
    assert_routes(
        &snapshot,
        &[
            (inherited, 1, Some(1)),
            (checkpoint_only, 0, None),
            (added, 1, Some(1)),
        ],
    );
}

#[test]
fn release_grace_excludes_keys_kept_by_any_head_in_the_batch() {
    let dir = tempfile::tempdir().unwrap();
    let db = open(dir.path());
    let runtime = db.runtime_store(limits()).unwrap();
    let keys = [rk(1), rk(2), rk(3)];
    runtime
        .apply(
            1,
            RuntimeBatch {
                objects: &keys.map(object),
                heads: &[RuntimeHead {
                    id: [1; 32],
                    binding: [11; 32],
                    parent: None,
                    added: &keys,
                    removed: &[],
                    metadata: &[],
                }],
                ..Default::default()
            },
        )
        .unwrap();
    runtime
        .apply(
            1000,
            RuntimeBatch {
                heads: &[
                    RuntimeHead {
                        id: [1; 32],
                        binding: [12; 32],
                        parent: Some([1; 32]),
                        added: &[],
                        removed: &keys[1..],
                        metadata: &[],
                    },
                    RuntimeHead {
                        id: [2; 32],
                        binding: [13; 32],
                        parent: None,
                        added: &keys[1..2],
                        removed: &[],
                        metadata: &[],
                    },
                ],
                ..Default::default()
            },
        )
        .unwrap();
    let snapshot = runtime.snapshot().unwrap();
    let seen = keys.map(|key| snapshot.object(key).unwrap().unwrap().seen);
    assert_eq!(seen, [1, 1, 1000]);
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

fn page_refcount(store: &RuntimeStore, id: Id) -> Option<u32> {
    let tx = store.env.read_txn().unwrap();
    store
        .db
        .get(&tx, &key(b'c', &id))
        .unwrap()
        .map(|value| u32::from_be_bytes(value.try_into().unwrap()))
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
    assert_eq!(
        [first, shared, last].map(|page| page_refcount(&store, page.id)),
        [Some(1), Some(2), Some(1)]
    );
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
    assert_eq!(
        [first, shared, last].map(|page| page_refcount(&store, page.id)),
        [None, Some(1), Some(1)]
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
fn retaining_inventory_requires_all_pages_in_the_same_transaction() {
    let dir = tempfile::tempdir().unwrap();
    let db = open(dir.path());
    let store = db.runtime_store(limits()).unwrap();
    let page = coupon_page_key(2);
    let inventory = inventory_key(3);
    let bytes = inventory_bytes(1, [page.id; codec::COUPON_LEAVES_PER_ROW]);
    let inventory_object = || RuntimeObject {
        key: inventory,
        bytes: &bytes,
    };
    let head = || RuntimeHead {
        id: inventory.id,
        binding: inventory.id,
        metadata: &[],
        parent: None,
        added: std::slice::from_ref(&inventory),
        removed: &[],
    };
    assert!(matches!(
        store.apply(1, RuntimeBatch {
            objects: &[inventory_object()],
            heads: &[head()],
            ..Default::default()
        }),
        Err(Error::MissingDependency(missing)) if missing == page
    ));
    assert_eq!(page_refcount(&store, page.id), None);
    let snapshot = store.snapshot().unwrap();
    assert_eq!(snapshot.object_count().unwrap(), 0);
    assert!(snapshot.head_binding(inventory.id).unwrap().is_none());
    drop(snapshot);

    store
        .apply(
            2,
            RuntimeBatch {
                objects: &[inventory_object(), object(page)],
                heads: &[head()],
                ..Default::default()
            },
        )
        .unwrap();
    assert_eq!(page_refcount(&store, page.id), Some(1));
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

#[test]
fn collection_ignores_absent_keep_routes_and_retains_owned_objects() {
    let dir = tempfile::tempdir().unwrap();
    let db = open(dir.path());
    let mut policy = limits();
    policy.max_objects = 3;
    policy.max_head_keys = 1;
    let store = db.runtime_store(policy).unwrap();
    store
        .apply(
            0,
            RuntimeBatch {
                objects: &[object(rk(1)), object(rk(2)), object(rk(3))],
                heads: &[RuntimeHead {
                    id: [1; 32],
                    binding: [1; 32],
                    metadata: &[],
                    parent: None,
                    added: &[rk(2)],
                    removed: &[],
                }],
                ..Default::default()
            },
        )
        .unwrap();
    let keep = [rk(1), rk(4), rk(5), rk(6), rk(7)];
    assert_eq!(
        store
            .collect_keep(1, 0, 256, &|key| keep.contains(&key))
            .unwrap()
            .removed,
        1
    );
    let snapshot = store.snapshot().unwrap();
    for key in [rk(1), rk(2)] {
        assert!(snapshot.object(key).unwrap().is_some());
    }
    assert!(snapshot.object(rk(3)).unwrap().is_none());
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
    assert_eq!(store.snapshot().unwrap().ref_count(keys[0]).unwrap(), 2);
    db.auxiliary_transaction::<_, Error>(|tx, _| store.release_in(tx, owners[0]))
        .unwrap();
    let tx = store.env.read_txn().unwrap();
    assert!(protected_key(store.db, &tx, keys[0]).unwrap());
    assert!(!protected_key(store.db, &tx, keys[280]).unwrap());
    drop(tx);
    assert_eq!(store.snapshot().unwrap().ref_count(keys[0]).unwrap(), 1);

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
    let tx = store.env.read_txn().unwrap();
    assert!(!protected_key(store.db, &tx, keys[0]).unwrap());
    drop(tx);
    let stats = store.collect(3, 0, 256).unwrap();
    assert_eq!(complete(stats, 3), (280, 280));
    assert_eq!(store.snapshot().unwrap().object_count().unwrap(), 0);
}
