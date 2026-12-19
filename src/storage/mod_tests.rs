use super::*;

impl Store {
    pub(crate) fn test_coupon(&self, slot: CouponSlot) -> Coupon {
        let page: CouponPage =
            decode(&self.read(Key::new(Kind::CouponPage, slot.page)).unwrap()).unwrap();
        page.coupons.0[slot.index].clone()
    }
}

#[test]
fn quota_errors_are_retryable_without_hiding_corrupt_metadata_or_database_errors() {
    use crate::storage::sharechain::Error as E;
    assert!(matches!(
        runtime_error(E::Quota("runtime head quota")),
        Error::Capacity(_)
    ));
    assert!(matches!(
        runtime_error(E::Invalid("runtime limits")),
        Error::Invalid("runtime limits")
    ));
    assert!(matches!(
        runtime_error(E::Database(heed::Error::Mdb(heed::MdbError::Corrupted))),
        Error::Storage(_)
    ));
    assert!(matches!(
        runtime_error(E::Database(heed::Error::Mdb(heed::MdbError::MapFull))),
        Error::Capacity(_)
    ));
    assert!(matches!(
        runtime_error(E::Missing),
        Error::Invalid("missing sharechain object")
    ));
}

#[test]
fn snapshots_isolate_reads_and_acquisition_pins_clear_on_reopen() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("pool");
    let limits = StorageLimits::default();
    let mut store = Store::open(&path, [1; 32], limits.clone()).unwrap();
    let object = Object::content(&Inventory {
        owner: [2; 33],
        epoch: Anchor {
            height: 0,
            hash: [0; 32],
        },
        pages: [[0; 32]; COUPON_LEAVES_PER_ROW],
    })
    .unwrap();
    let key = object.key;
    store.stage(std::slice::from_ref(&object)).unwrap();
    let source = store.read_source().unwrap();
    let extra = Object::content(&TxOnly { native: Blob(vec![2]) }).unwrap();
    store.stage(std::slice::from_ref(&extra)).unwrap();
    let mut snapshot = source.open().unwrap();
    assert_eq!(snapshot.read(key).unwrap(), object.bytes);
    assert!(matches!(snapshot.read(extra.key), Err(Error::Unavailable(_))));
    assert_eq!(store.read(extra.key).unwrap(), extra.bytes);
    snapshot.reader_deadline = Some(std::time::Instant::now());
    assert!(matches!(snapshot.read(key), Err(Error::EvaluationTime)));
    drop(snapshot);
    let tip = [8; 32];
    let guard = store.pins().pin(tip, &BTreeSet::from([key]), 2).unwrap();
    assert!(store.pins().tips().contains(&tip));
    store
        .collect(&BTreeSet::new(), crate::unix_now_i64() + 1)
        .unwrap();
    assert_eq!(store.read(key).unwrap(), object.bytes);
    drop(source);
    drop(store);
    let mut store = Store::open(&path, [1; 32], limits).unwrap();
    assert!(store.pins().tips().is_empty());
    assert_eq!(store.read(key).unwrap(), object.bytes);
    store
        .collect(&BTreeSet::new(), crate::unix_now_i64() + 1)
        .unwrap();
    assert!(matches!(store.read(key), Err(Error::Unavailable(_))));
    drop(guard);
}

#[test]
fn downloaded_page_stays_pinned_until_the_last_acquisition_guard_drops() {
    let dir = tempfile::tempdir().unwrap();
    let mut store =
        Store::open(&dir.path().join("pool"), [1; 32], StorageLimits::default()).unwrap();
    let (inventory, page) = inventory_with_page();
    let first = store
        .pins()
        .pin([8; 32], &BTreeSet::from([page.key]), 10)
        .unwrap();
    let second = store
        .pins()
        .pin([9; 32], &BTreeSet::from([inventory.key, page.key]), 10)
        .unwrap();
    store
        .stage_checked(std::slice::from_ref(&page))
        .unwrap();
    let cutoff = crate::unix_now_i64() + 1;
    store.collect(&BTreeSet::new(), cutoff).unwrap();
    assert_eq!(store.read(page.key).unwrap(), page.bytes);
    drop(first);
    store.collect(&BTreeSet::new(), cutoff).unwrap();
    assert_eq!(store.read(page.key).unwrap(), page.bytes);

    drop(second);
    assert!(store.pins().tips().is_empty());
    store.collect(&BTreeSet::new(), cutoff).unwrap();
    assert!(matches!(
        store.read(page.key),
        Err(Error::Unavailable(key)) if key == page.key
    ));
}

#[test]
fn winning_disconnected_head_replaces_only_the_incumbent_at_capacity() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("pool");
    let limits = StorageLimits::default();
    let mut store = Store::open(&path, [1; 32], limits.clone()).unwrap();
    let object = Object::content(&TxOnly { native: Blob(vec![1]) }).unwrap();
    store.stage(std::slice::from_ref(&object)).unwrap();
    let anchor = Anchor {
        height: 7,
        hash: [7; 32],
    };
    let evaluation = |tip| Evaluation {
        tip,
        anchor: anchor.clone(),
        primary: [tip].into_iter().collect(),
        required: [object.key].into_iter().collect(),
    };
    let expected = store.fence(&anchor).unwrap();
    let incumbent = [1; 32];
    let expected = store
        .promote_replacing(&expected, &evaluation(incumbent), true, None)
        .unwrap();
    for n in 2..=limits.heads {
        store
            .promote_replacing(&expected, &evaluation([n as u8; 32]), false, None)
            .unwrap();
    }
    let before: BTreeSet<_> = store.heads().unwrap().iter().map(|h| h.tip).collect();
    assert_eq!(before.len(), limits.heads);
    let mut candidate = evaluation([255; 32]);
    assert!(matches!(
        store.promote_replacing(&expected, &candidate, false, None),
        Err(Error::Capacity("materialized heads"))
    ));
    let absent = Key::new(Kind::Inventory, [254; 32]);
    candidate.required.insert(absent);
    assert!(matches!(
        store.promote_replacing(&expected, &candidate, true, None),
        Err(Error::Unavailable(key)) if key == absent
    ));
    assert_eq!(store.revision().unwrap().unwrap(), expected);
    assert_eq!(
        store
            .heads()
            .unwrap()
            .iter()
            .map(|h| h.tip)
            .collect::<BTreeSet<_>>(),
        before
    );
    candidate.required.remove(&absent);
    let selected = store
        .promote_replacing(&expected, &candidate, true, None)
        .unwrap();
    let mut after = before;
    after.remove(&incumbent);
    after.insert(candidate.tip);
    drop(store);
    let store = Store::open(&path, [1; 32], limits).unwrap();
    assert_eq!(store.revision().unwrap().unwrap(), selected);
    assert_eq!(selected.tip, Some(candidate.tip));
    assert_eq!(
        store
            .heads()
            .unwrap()
            .iter()
            .map(|h| h.tip)
            .collect::<BTreeSet<_>>(),
        after
    );
    assert_eq!(store.read(object.key).unwrap(), object.bytes);
}

#[test]
fn losing_branch_rolls_its_own_head_at_capacity() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("pool");
    let limits = StorageLimits {
        heads: 2,
        ..Default::default()
    };
    let mut store = Store::open(&path, [1; 32], limits.clone()).unwrap();
    let shared = Object::content(&TxOnly { native: Blob(vec![1]) }).unwrap();
    let retired = Object::content(&Reward {
        output: Blob(vec![1]),
        kernel: Blob(vec![]),
    })
    .unwrap();
    store.stage(&[shared.clone(), retired.clone()]).unwrap();
    let anchor = Anchor {
        height: 7,
        hash: [7; 32],
    };
    let revision = store.fence(&anchor).unwrap();
    let evaluation = |tip, primary, required| Evaluation {
        tip,
        anchor: anchor.clone(),
        primary,
        required,
    };
    let (incumbent, alternative, child) = ([1; 32], [2; 32], [3; 32]);
    let revision = store
        .promote_replacing(
            &revision,
            &evaluation(
                incumbent,
                BTreeSet::from([incumbent]),
                BTreeSet::from([shared.key]),
            ),
            true,
            None,
        )
        .unwrap();
    store
        .promote_replacing(
            &revision,
            &evaluation(
                alternative,
                BTreeSet::from([alternative]),
                BTreeSet::from([shared.key, retired.key]),
            ),
            false,
            None,
        )
        .unwrap();

    let absent = Key::new(Kind::Finder, [4; 32]);
    let mut child = evaluation(
        child,
        BTreeSet::from([alternative, child]),
        BTreeSet::from([shared.key, absent]),
    );
    assert!(
        matches!(store.promote_replacing(&revision, &child, false, None),
        Err(Error::Unavailable(key)) if key == absent)
    );
    assert_eq!(
        store
            .heads()
            .unwrap()
            .into_iter()
            .map(|head| head.tip)
            .collect::<Vec<_>>(),
        vec![incumbent, alternative]
    );

    child.required.remove(&absent);
    assert_eq!(
        store
            .promote_replacing(&revision, &child, false, None)
            .unwrap(),
        revision
    );
    let now = crate::unix_now_i64();
    store
        .collect(
            &BTreeSet::new(),
            now - sharechain::ACQUISITION_LIFETIME as i64,
        )
        .unwrap();
    assert_eq!(store.read(retired.key).unwrap(), retired.bytes);
    store.collect(&BTreeSet::new(), now + 1).unwrap();
    drop(store);
    let store = Store::open(&path, [1; 32], limits).unwrap();
    assert_eq!(store.revision().unwrap(), Some(revision));
    assert_eq!(
        store
            .heads()
            .unwrap()
            .into_iter()
            .map(|head| head.tip)
            .collect::<Vec<_>>(),
        vec![incumbent, child.tip]
    );
    assert_eq!(store.read(shared.key).unwrap(), shared.bytes);
    assert!(matches!(
        store.read(retired.key),
        Err(Error::Unavailable(_))
    ));
}

impl Store {
    pub(crate) fn stage(&mut self, objects: &[Object]) -> Result<()> {
        for object in objects {
            Key::checked(object.key.kind, object.key.id, &object.bytes)?;
        }
        self.stage_checked(objects)
    }
}

#[test]
fn different_pool_or_regenerated_alpha_cannot_rebind_existing_state() {
    use crate::{native::Profile, pool::Pool};
    use grin_core::global::ChainTypes;

    let dir = tempfile::tempdir().unwrap();
    let custom = serde_json::json!({"name":"private", "key":"42".repeat(32), "bootstrap_peers":{"mainnet":[],"testnet":[]}});
    crate::secure_file::publish_atomic(
        &dir.path().join("pool.json"),
        &serde_json::to_vec(&custom).unwrap(),
        false,
    )
    .unwrap();
    let custom = Pool::load(dir.path(), None).unwrap();
    let path = dir.path().join("pool");
    let pool_id = |genesis, pool: &Pool| Profile::new(genesis, ChainTypes::Mainnet, pool).pool_id;
    let custom_id = pool_id([1; 32], &custom);
    let store = Store::open(&path, custom_id, StorageLimits::default()).unwrap();
    drop(store);
    std::fs::remove_file(dir.path().join("pool.json")).unwrap();
    let alpha = Pool::load(dir.path(), None).unwrap();
    assert!(Store::open(&path, pool_id([1; 32], &alpha), StorageLimits::default()).is_err());
    assert!(Store::open(&path, pool_id([2; 32], &custom), StorageLimits::default()).is_err());
    assert!(Store::open(&path, custom_id, StorageLimits::default()).is_ok());
}

fn inventory_with_page() -> (Object, Object) {
    let coupon = Object::content(&CouponPage {
        coupons: List(vec![Coupon {
            reward: Reward {
                output: Blob(vec![1]),
                kernel: Blob(vec![2]),
            },
            owner_auth: [3; 64],
        }]),
    })
    .unwrap();
    let inventory = Object::content(&Inventory {
        owner: [4; 33],
        epoch: Anchor {
            height: 0,
            hash: [0; 32],
        },
        pages: [coupon.key.id; COUPON_LEAVES_PER_ROW],
    })
    .unwrap();
    (inventory, coupon)
}

#[test]
fn shared_inventory_keeps_its_page_until_last_head_retires() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("evidence");
    let limits = StorageLimits::default();
    let mut store = Store::open(&path, [1; 32], limits.clone()).unwrap();
    let (inventory, coupon) = inventory_with_page();
    store.stage(&[coupon.clone(), inventory.clone()]).unwrap();
    let anchor = Anchor {
        height: 7,
        hash: [7; 32],
    };
    let expected = store.fence(&anchor).unwrap();
    let evaluation = |tip| Evaluation {
        tip,
        anchor: anchor.clone(),
        primary: BTreeSet::from([tip]),
        required: BTreeSet::from([inventory.key]),
    };
    let expected = store
        .promote_replacing(&expected, &evaluation([10; 32]), true, None)
        .unwrap();
    store
        .promote_replacing(&expected, &evaluation([20; 32]), false, None)
        .unwrap();
    drop(store);
    let mut store = Store::open(&path, [1; 32], limits.clone()).unwrap();
    for tip in [[10; 32], [20; 32]] {
        assert_eq!(
            store.retained_head_keys(tip).unwrap(),
            BTreeSet::from([inventory.key])
        );
        assert_eq!(
            store.semantic_head_keys(tip).unwrap(),
            BTreeSet::from([inventory.key, coupon.key])
        );
    }
    store.retire([20; 32]).unwrap();
    for _ in 0..4 {
        store
            .collect(&BTreeSet::new(), crate::unix_now_i64() + 1)
            .unwrap();
    }
    assert!(
        store.read(coupon.key).is_ok(),
        "the remaining head still retains the Inventory"
    );
    // Clear selection before retiring the last head; snapshots still protect
    // old readers, but new readers must see eventual physical reclamation.
    store.clear_selection().unwrap();
    store.retire([10; 32]).unwrap();
    for _ in 0..4 {
        store
            .collect(&BTreeSet::new(), crate::unix_now_i64() + 1)
            .unwrap();
    }
    assert!(matches!(store.read(coupon.key), Err(Error::Unavailable(_))));
    drop(store);
    let store = Store::open(&path, [1; 32], limits).unwrap();
    assert!(store.heads().unwrap().is_empty());
}

#[test]
fn head_publication_rolls_back_on_missing_inventory_page() {
    let dir = tempfile::tempdir().unwrap();
    let mut store = Store::open(
        &dir.path().join("missing-evidence"),
        [1; 32],
        StorageLimits::default(),
    )
    .unwrap();
    let (inventory, page) = inventory_with_page();
    store.stage(std::slice::from_ref(&inventory)).unwrap();
    let anchor = Anchor {
        height: 7,
        hash: [7; 32],
    };
    let expected = store.fence(&anchor).unwrap();
    let evaluation = Evaluation {
        tip: [10; 32],
        anchor,
        primary: BTreeSet::from([[10; 32]]),
        required: BTreeSet::from([inventory.key]),
    };
    assert!(matches!(
        store.promote_replacing(&expected, &evaluation, true, None),
        Err(Error::Unavailable(missing)) if missing == page.key
    ));
    assert!(store.heads().unwrap().is_empty());
    assert_eq!(store.revision().unwrap().unwrap(), expected);

    store.stage(std::slice::from_ref(&page)).unwrap();
    let next = store
        .promote_replacing(&expected, &evaluation, true, None)
        .unwrap();
    assert_eq!(next.tip, Some(evaluation.tip));
    assert_eq!(
        store.retained_head_keys(evaluation.tip).unwrap(),
        evaluation.required
    );
}

#[test]
fn full_receipt_window_retains_inventory_keys_without_coupon_pages() {
    use crate::native::Profile;
    use grin_core::global::{self, ChainTypes};

    global::set_local_chain_type(ChainTypes::Mainnet);
    let profile = Profile::new([0; 32], ChainTypes::Mainnet, &crate::pool::Pool::alpha());
    let live = profile.receipt_window();
    let depth = usize::from(profile.uncle_depth);
    let uncles = usize::from(profile.max_uncles);
    let inventories = 2 * (live - 1) + (depth + 1) * (uncles + 1);
    assert_eq!((live, inventories), (2_048, 4_175));
    let dir = tempfile::tempdir().unwrap();
    let mut store = Store::open(
        &dir.path().join("pool"),
        profile.pool_id,
        Default::default(),
    )
    .unwrap();
    let anchor = Anchor {
        height: 7,
        hash: [7; 32],
    };
    let mut required = BTreeSet::new();
    let mut tip = [0; 32];

    // Stage the full storage envelope with lightweight, distinct payloads.
    // Each position has its own core and inventory, and the live receipts
    // also retain the finder reward and append witness for full validation.
    for batch in (0..inventories).step_by(256) {
        let mut objects = Vec::new();
        for position in batch..(batch + 256).min(inventories) {
            let bytes = (position as u64).to_be_bytes();
            let pages = std::array::from_fn(|slot| {
                let page = Object::content(&CouponPage {
                    coupons: List(vec![Coupon {
                        reward: Reward {
                            output: Blob(bytes.to_vec()),
                            kernel: Blob(vec![slot as u8]),
                        },
                        owner_auth: [0; 64],
                    }]),
                })
                .unwrap();
                let id = page.key.id;
                objects.push(page);
                id
            });
            let retained_start = objects.len();
            objects.push(
                Object::content(&Inventory {
                    owner: [2; 33],
                    epoch: anchor.clone(),
                    pages,
                })
                .unwrap(),
            );
            let core = Core {
                header: Blob(bytes.to_vec()),
                job: Job {
                    pool_id: profile.pool_id,
                    anchor: anchor.clone(),
                    timestamp: 0,
                    parent: Parent::Root,
                    account: [2; 33],
                    inventory: objects.last().unwrap().key.id,
                    inventory_revision: 0,
                    difficulty: 1,
                    uncles: List(vec![]),
                    transaction_only: [0; 32],
                    finder_reward: [0; 32],
                    reward_append: [0; 32],
                },
                signature: [0; 64],
                bind_nonce: 0,
                binding_path: List(vec![]),
            };
            tip = core.work_id();
            objects.push(Object::new(Key::new(Kind::Core, tip), encode(&core).unwrap()).unwrap());
            if position >= inventories - live {
                objects.push(
                    Object::content(&Reward {
                        output: Blob(bytes.to_vec()),
                        kernel: Blob(vec![]),
                    })
                    .unwrap(),
                );
                objects.push(
                    Object::content(&RewardAppend {
                        bitmap_root: tip,
                        output_slots: List(vec![0]),
                        hidden_outputs: List(vec![]),
                        hidden_kernels: Blob(0u16.to_be_bytes().to_vec()),
                    })
                    .unwrap(),
                );
            }
            required.extend(objects[retained_start..].iter().map(|object| object.key));
        }
        store.stage_checked(&objects).unwrap();
    }

    let revision = store.fence(&anchor).unwrap();
    let evaluation = Evaluation {
        tip,
        anchor,
        primary: BTreeSet::from([tip]),
        required,
    };
    store
        .promote_replacing(&revision, &evaluation, true, None)
        .unwrap();
    let keys = store.retained_head_keys(tip).unwrap();
    assert_eq!(keys.len(), 2 * inventories + 2 * live);
    assert!(keys.len() < 20_000);
    assert!(keys.iter().all(|key| key.kind != Kind::CouponPage));
    assert_eq!(keys, evaluation.required);
    assert_eq!(
        store.snapshot().unwrap().object_count().unwrap(),
        (keys.len() + inventories * COUPON_LEAVES_PER_ROW) as u64
    );
}

#[test]
fn head_refresh_keeps_current_inventory_and_page_after_restart() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("refresh");
    let mut store = Store::open(&path, [1; 32], StorageLimits::default()).unwrap();
    let mut menus = Vec::new();
    let mut coupons = Vec::new();
    for n in 1..=2 {
        let coupon = Object::content(&CouponPage {
            coupons: List(vec![Coupon {
                reward: Reward {
                    output: Blob(vec![n]),
                    kernel: Blob(vec![n]),
                },
                owner_auth: [n; 64],
            }]),
        })
        .unwrap();
        let inv = Object::content(&Inventory {
            owner: [n; 33],
            epoch: Anchor {
                height: 0,
                hash: [0; 32],
            },
            pages: [coupon.key.id; COUPON_LEAVES_PER_ROW],
        })
        .unwrap();
        store.stage(&[coupon.clone(), inv.clone()]).unwrap();
        coupons.push(coupon.key);
        menus.push(inv.key);
    }
    let anchor = Anchor {
        height: 1,
        hash: [1; 32],
    };
    let revision = store.fence(&anchor).unwrap();
    let evaluate = |index: usize, anchor: Anchor| Evaluation {
        tip: [20; 32],
        anchor,
        primary: BTreeSet::from([[20; 32]]),
        required: BTreeSet::from([menus[index]]),
    };
    store
        .promote_replacing(&revision, &evaluate(0, anchor), true, None)
        .unwrap();
    let first = store
        .snapshot()
        .unwrap()
        .head_binding([20; 32])
        .unwrap()
        .unwrap();
    let anchor = Anchor {
        height: 2,
        hash: [2; 32],
    };
    let revision = store.fence(&anchor).unwrap();
    store
        .promote_replacing(&revision, &evaluate(0, anchor), true, None)
        .unwrap();
    let rebuilt = store
        .snapshot()
        .unwrap()
        .head_binding([20; 32])
        .unwrap()
        .unwrap();
    assert_ne!(first, rebuilt);
    store
        .database
        .auxiliary_transaction::<_, sharechain::Error>(|tx, _| {
            assert!(!store.runtime.retained_in(tx, first)?);
            assert!(store.runtime.retained_in(tx, rebuilt)?);
            Ok(())
        })
        .unwrap();
    let anchor = Anchor {
        height: 3,
        hash: [3; 32],
    };
    drop(store);
    let mut store = Store::open(&path, [1; 32], StorageLimits::default()).unwrap();
    let revision = store.fence(&anchor).unwrap();
    store
        .promote_replacing(&revision, &evaluate(1, anchor), true, None)
        .unwrap();
    drop(store);
    let mut store = Store::open(&path, [1; 32], StorageLimits::default()).unwrap();
    for _ in 0..10 {
        store
            .collect(&BTreeSet::new(), crate::unix_now_i64() + 1)
            .unwrap();
    }
    assert!(store.read(coupons[1]).is_ok());
    assert!(matches!(store.read(coupons[0]), Err(Error::Unavailable(_))));
    assert!(store.read(menus[1]).is_ok());
    assert!(matches!(store.read(menus[0]), Err(Error::Unavailable(_))));
}

#[test]
fn solution_owns_live_parent_and_rebuilds_retired_parent_membership() {
    let dir = tempfile::tempdir().unwrap();
    let mut store = Store::open(&dir.path().join("pool"), [1; 32], Default::default()).unwrap();
    let (inventory, page) = inventory_with_page();
    let extra = Key::new(Kind::Finder, [5; 32]);
    let append = Object::content(&RewardAppend {
        bitmap_root: [6; 32],
        output_slots: List(vec![0]),
        hidden_outputs: List(vec![]),
        hidden_kernels: Blob(0u16.to_be_bytes().to_vec()),
    })
    .unwrap();
    let transaction = Object::content(&TxOnly {
        native: Blob(vec![1]),
    })
    .unwrap();
    let runtime = store.runtime();
    store.stage_checked(&[inventory.clone(), page, append.clone()]).unwrap();
    runtime
        .apply(0, RuntimeBatch {
            objects: &[RuntimeObject {
                key: route(extra),
                bytes: b"stored fixture bytes",
            }],
            ..Default::default()
        })
        .unwrap();
    let anchor = Anchor {
        height: 1,
        hash: [6; 32],
    };
    let tip = [7; 32];
    let revision = store.fence(&anchor).unwrap();
    let revision = store
        .promote_replacing(
            &revision,
            &Evaluation {
                tip,
                anchor,
                primary: [tip].into(),
                required: [inventory.key, append.key].into(),
                },
            true,
            None,
        )
        .unwrap();
    let parent = store.selected_head(&revision).unwrap().unwrap();
    assert!(parent.contains(append.key));
    assert_eq!(store.read(append.key).unwrap(), append.bytes);
    assert!(!parent.contains(transaction.key));
    assert!(
        matches!(store.read(transaction.key), Err(crate::Error::Unavailable(key)) if key == transaction.key)
    );
    store
        .stage_checked(std::slice::from_ref(&transaction))
        .unwrap();
    let live = [8; 32];
    let late = [9; 32];
    let db = store.database();
    let save = |owner| {
        db.auxiliary_transaction(|tx, _| {
            retain_solution(
                &runtime,
                tx,
                owner,
                Some(&parent),
                &[route(transaction.key), route(extra)],
            )
        })
        .unwrap();
    };
    save(live);
    store.clear_selection().unwrap();
    store.retire(tip).unwrap();
    save(late);
    let snapshot = runtime.snapshot().unwrap();
    assert_eq!(
        snapshot.retained_keys(live).unwrap(),
        [inventory.key, transaction.key, extra, append.key].map(route)
    );
    assert_eq!(
        snapshot.retained_keys(late).unwrap(),
        [inventory.key, transaction.key, extra, append.key].map(route)
    );
    drop(snapshot);
    db.auxiliary_transaction::<_, sharechain::Error>(|tx, _| {
        runtime.release_in(tx, live)?;
        runtime.release_in(tx, late)?;
        assert!(!runtime.retained_in(tx, live)?);
        assert!(!runtime.retained_in(tx, late)?);
        Ok(())
    })
    .unwrap();
}
