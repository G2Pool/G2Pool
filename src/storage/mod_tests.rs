use super::*;
use std::collections::BTreeSet;

impl Store {
    pub(crate) fn test_coupon(&self, slot: CouponSlot) -> Coupon {
        let page: CouponPage =
            decode(&self.read(Key::new(Kind::CouponPage, slot.page)).unwrap()).unwrap();
        page.coupons.0[slot.index].clone()
    }
}

impl ReadSource {
    pub(crate) fn snapshot_probe(&self) -> std::sync::Weak<RuntimeSnapshot> {
        Arc::downgrade(&self.pinned.as_ref().expect("pinned reader").0)
    }

    pub(crate) fn expire(&mut self) {
        self.pinned.as_mut().expect("pinned reader").1 = std::time::Instant::now();
    }
}

impl Store {
    pub fn fence(&mut self, anchor: &Anchor) -> Result<Revision> {
        self.fence_for_native_view(anchor, false)
    }

    pub(crate) fn retained_head_keys(&self, tip: Id) -> Result<BTreeSet<Key>> {
        self.snapshot()?
            .head_keys(tip)
            .map_err(runtime_error)?
            .ok_or(Error::Invalid("missing retained head"))?
            .into_iter()
            .map(route_key)
            .collect()
    }
    pub(crate) fn semantic_head_keys(&self, tip: Id) -> Result<BTreeSet<Key>> {
        self.semantic_keys(&self.retained_head_keys(tip)?)
    }
    pub(crate) fn semantic_keys(&self, keys: &BTreeSet<Key>) -> Result<BTreeSet<Key>> {
        let mut closure = keys.clone();
        for &key in keys.iter().filter(|key| key.kind == Kind::Inventory) {
            closure.extend(decode::<Inventory>(&self.read(key)?)?.page_keys());
        }
        Ok(closure)
    }
    pub fn collect(&mut self, keep: &BTreeSet<Key>, older_than: i64) -> Result<usize> {
        self.collect_stats(&|key| keep.contains(&key), older_than)
            .map(|stats| stats.removed)
    }
}

#[test]
fn snapshots_isolate_and_pin_guards_clear_on_reopen_at_exhausted_capacity() {
    use crate::storage::sharechain::MAX_ACQUISITIONS;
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
    drop(source);

    let cutoff = crate::unix_now_i64() + 1;
    let first = store
        .pins()
        .pin([8; 32], &BTreeSet::from([key, extra.key]), 10)
        .unwrap();
    let second = store
        .pins()
        .pin([9; 32], &BTreeSet::from([key]), 10)
        .unwrap();
    store.collect(&BTreeSet::new(), cutoff).unwrap();
    assert_eq!(store.read(key).unwrap(), object.bytes);
    assert_eq!(store.read(extra.key).unwrap(), extra.bytes);
    drop(first);
    store.collect(&BTreeSet::new(), cutoff).unwrap();
    assert_eq!(store.read(key).unwrap(), object.bytes);
    assert!(matches!(store.read(extra.key), Err(Error::Unavailable(_))));

    let mut guards = Vec::new();
    while store.pins().tips().len() < MAX_ACQUISITIONS {
        let tip = [guards.len() as u8 + 20; 32];
        guards.push(store.pins().pin(tip, &BTreeSet::new(), 10).unwrap());
    }
    assert!(matches!(
        store.pins().pin([255; 32], &BTreeSet::new(), 10),
        Err(Error::Capacity(_))
    ));
    drop(store);
    let mut store = Store::open(&path, [1; 32], limits).unwrap();
    assert!(store.pins().tips().is_empty());
    assert_eq!(store.read(key).unwrap(), object.bytes);
    store.collect(&BTreeSet::new(), cutoff).unwrap();
    assert!(matches!(store.read(key), Err(Error::Unavailable(_))));
    drop(second);
    drop(guards);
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
fn missing_inventory_page_rolls_back_then_shared_heads_retire_and_reclaim() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("evidence");
    let limits = StorageLimits {
        heads: 2,
        ..StorageLimits::default()
    };
    let mut store = Store::open(&path, [1; 32], limits.clone()).unwrap();
    let (inventory, coupon) = inventory_with_page();
    store.stage(std::slice::from_ref(&inventory)).unwrap();
    let anchor = Anchor {
        height: 7,
        hash: [7; 32],
    };
    let evaluation = |tip| Evaluation {
        tip,
        anchor: anchor.clone(),
        primary: BTreeSet::from([tip]),
        required: BTreeSet::from([inventory.key]),
    };
    let expected = store.fence(&anchor).unwrap();
    assert!(matches!(
        store.promote_replacing(&expected, &evaluation([10; 32]), true, None),
        Err(Error::Unavailable(missing)) if missing == coupon.key
    ));
    assert!(store.heads().unwrap().is_empty());
    assert_eq!(store.revision().unwrap().unwrap(), expected);

    store.stage(std::slice::from_ref(&coupon)).unwrap();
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
