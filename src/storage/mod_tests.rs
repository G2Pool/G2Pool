use super::*;

impl Snapshot {
    pub(crate) fn expire(&mut self) {
        self.deadline = Instant::now();
    }
    pub(crate) fn object_count(&self) -> Result<u64> {
        self.inspect(|tx| Ok(self.reader.objects.len(tx)?))
    }
}

impl Store {
    pub(crate) fn test_coupon(&self, slot: CouponSlot) -> Coupon {
        let page: CouponPage =
            decode(&self.read(Key::new(Kind::CouponPage, slot.page)).unwrap()).unwrap();
        page.coupons.0[slot.index].clone()
    }
    pub(crate) fn semantic_head_keys(&self, tip: Id) -> Result<BTreeSet<Key>> {
        let tx = self.reader.env.read_txn()?;
        self.semantic_keys(&self.reader.head_keys(&tx, tip)?)
    }
    pub(crate) fn semantic_keys(&self, keys: &BTreeSet<Key>) -> Result<BTreeSet<Key>> {
        let mut closure = keys.clone();
        for &key in keys.iter().filter(|key| key.kind == Kind::Inventory) {
            closure.extend(decode::<Inventory>(&self.read(key)?)?.page_keys());
        }
        Ok(closure)
    }
    pub(crate) fn corrupt_object_payload_for_test(
        &self,
        key: Key,
        offset: Option<usize>,
    ) -> Result<()> {
        let mut tx = self.reader.env.write_txn()?;
        let row = key.to_bytes();
        let mut value = self
            .reader
            .objects
            .get(&tx, &row)?
            .ok_or(Error::Unavailable(key))?
            .to_vec();
        let index = match offset {
            Some(offset) => OBJECT_HEADER_BYTES.checked_add(offset),
            None => value.len().checked_sub(1),
        }
        .filter(|&i| i >= OBJECT_HEADER_BYTES && i < value.len())
        .ok_or(Error::Invalid("test payload offset"))?;
        value[index] ^= 1;
        self.reader.objects.put(&mut tx, &row, &value)?;
        tx.commit()?;
        Ok(())
    }
    pub(crate) fn solution_keys_for_test(&self, id: Id) -> Result<Option<BTreeSet<Key>>> {
        let tx = self.reader.env.read_txn()?;
        self.reader
            .aux
            .get(&tx, &prefixed_key(SOLUTION_PREFIX, &id))?
            .map(|bytes| keys(solution_record(bytes)?.0)?.collect())
            .transpose()
    }
}

#[test]
fn snapshots_and_unreferenced_grace_are_independent() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("pool");
    let mut store = Store::open(&path, [1; 32], Default::default()).unwrap();
    let (inventory, page) = inventory_with_page();
    store
        .stage_checked(&[inventory.clone(), page.clone()])
        .unwrap();
    let mut snapshot = store.snapshot().unwrap();
    let extra = Object::content(&TxOnly {
        native: Blob(vec![2]),
    })
    .unwrap();
    store.stage_checked(std::slice::from_ref(&extra)).unwrap();
    assert_eq!(snapshot.read(inventory.key).unwrap(), inventory.bytes);
    assert!(matches!(
        snapshot.check_present(extra.key, None),
        Err(Error::Unavailable(_))
    ));
    let digest = physical_digest(&extra.bytes);
    store.check_present(extra.key, Some(digest)).unwrap();
    let roots = BTreeSet::from([inventory.key]);
    let grace = UNREFERENCED_GRACE_SECONDS;
    assert_eq!(store.collect(&roots, 100).unwrap(), 0);
    assert_eq!(store.collect(&roots, 100 + grace - 1).unwrap(), 0);
    store.stage_checked(std::slice::from_ref(&extra)).unwrap();
    assert_eq!(store.collect(&roots, 100 + grace).unwrap(), 0);
    assert!(store.read(page.key).is_ok());
    assert_eq!(store.read(extra.key).unwrap(), extra.bytes);
    store.collect(&BTreeSet::new(), 100 + grace).unwrap();
    // Renew liveness and verify a fresh grace period starts at the next sweep.
    store.collect(&roots, 100 + grace + 50).unwrap();
    assert_eq!(store.collect(&BTreeSet::new(), 100 + 2 * grace).unwrap(), 1);
    assert!(matches!(store.read(extra.key), Err(Error::Unavailable(_))));
    assert_eq!(
        store.collect(&BTreeSet::new(), 100 + 3 * grace - 1).unwrap(),
        0
    );
    assert!(snapshot.read(page.key).is_ok());
    snapshot.expire();
    assert!(matches!(
        snapshot.check_present(page.key, None),
        Err(Error::EvaluationTime)
    ));
    drop(snapshot);
    drop(store);
    let mut store = Store::open(&path, [1; 32], Default::default()).unwrap();
    let snapshot = store.snapshot().unwrap();
    assert_eq!(store.collect(&BTreeSet::new(), 100 + 3 * grace).unwrap(), 2);
    assert!(snapshot.read(page.key).is_ok());
    assert!(matches!(store.read(page.key), Err(Error::Unavailable(_))));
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
    let open = |id| Store::open(&path, id, StorageLimits::default());
    let pool_id = |genesis, pool: &Pool| Profile::new(genesis, ChainTypes::Mainnet, pool).pool_id;
    let custom_id = pool_id([1; 32], &custom);
    drop(open(custom_id).unwrap());
    std::fs::remove_file(dir.path().join("pool.json")).unwrap();
    let alpha = Pool::load(dir.path(), None).unwrap();
    for id in [pool_id([1; 32], &alpha), pool_id([2; 32], &custom)] {
        assert!(open(id).is_err());
    }
    assert!(open(custom_id).is_ok());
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
    store
        .stage_checked(std::slice::from_ref(&inventory))
        .unwrap();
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
    let expected = store
        .set_empty_selection(None, &anchor, |_| Ok(()))
        .unwrap();
    assert!(matches!(
        store.promote(Some(&expected), &evaluation([10; 32]), true, &[], |_| Ok(())),
        Err(Error::Unavailable(missing)) if missing == coupon.key
    ));
    assert!(store.heads().unwrap().is_empty());
    assert_eq!(store.revision().unwrap().unwrap(), expected);

    store.stage_checked(std::slice::from_ref(&coupon)).unwrap();
    let expected = store
        .promote(
            Some(&expected),
            &evaluation([10; 32]),
            true,
            &[],
            |_| Ok(()),
        )
        .unwrap();
    store
        .promote(Some(&expected), &evaluation([20; 32]), false, &[], |_| {
            Ok(())
        })
        .unwrap();
    let mut next = evaluation([10; 32]);
    next.anchor = Anchor {
        height: 8,
        hash: [8; 32],
    };
    assert!(matches!(
        store.promote(Some(&expected), &next, false, &[], |_| Ok(())),
        Err(Error::View)
    ));
    let missing = Key::new(Kind::Transaction, [123; 32]);
    next.required.insert(missing);
    assert!(matches!(
        store.promote(Some(&expected), &next, true, &[], |_| Ok(())),
        Err(Error::Unavailable(key)) if key == missing
    ));
    assert_eq!(store.revision().unwrap().as_ref(), Some(&expected));
    next.required.remove(&missing);
    let advanced = store
        .promote(Some(&expected), &next, true, &[], |_| Ok(()))
        .unwrap();
    assert_eq!(advanced.anchor, next.anchor);
    assert_eq!(advanced.tip, expected.tip);
    assert_eq!(advanced.generation, expected.generation + 1);
    assert!(matches!(
        store.promote(Some(&expected), &next, true, &[], |_| Ok(())),
        Err(Error::View)
    ));
    drop(store);
    let mut store = Store::open(&path, [1; 32], limits.clone()).unwrap();
    for tip in [[10; 32], [20; 32]] {
        assert_eq!(
            store
                .reader
                .head_keys(&store.reader.env.read_txn().unwrap(), tip)
                .unwrap(),
            BTreeSet::from([inventory.key])
        );
        assert_eq!(
            store.semantic_head_keys(tip).unwrap(),
            BTreeSet::from([inventory.key, coupon.key])
        );
    }
    assert_eq!(store.revision().unwrap(), Some(advanced.clone()));
    assert!(matches!(
        store.retire_batch(&[[20; 32], [10; 32]]),
        Err(Error::Invalid("retire incumbent"))
    ));
    assert_eq!(store.heads().unwrap().len(), 2);
    assert_eq!(store.retire_batch(&[[20; 32]]).unwrap(), 1);
    let now = 1000;
    store.collect(&BTreeSet::new(), now).unwrap();
    store
        .collect(&BTreeSet::new(), now + ACQUISITION_LIFETIME)
        .unwrap();
    assert!(
        store.read(coupon.key).is_ok(),
        "the remaining head still retains the Inventory"
    );
    // Validation rules out the last stored head. Retirement and the empty
    // selection now commit together and start the ordinary reclamation grace.
    assert!(matches!(
        store.set_empty_selection(Some(&expected), &advanced.anchor, |_| Ok(())),
        Err(Error::View)
    ));
    let empty = store
        .set_empty_selection(Some(&advanced), &advanced.anchor, |_| Ok(()))
        .unwrap();
    assert_eq!(empty.tip, None);
    store
        .collect(&BTreeSet::new(), now + ACQUISITION_LIFETIME)
        .unwrap();
    assert!(store.read(coupon.key).is_ok());
    store
        .collect(&BTreeSet::new(), now + 2 * ACQUISITION_LIFETIME)
        .unwrap();
    assert!(matches!(store.read(coupon.key), Err(Error::Unavailable(_))));
    drop(store);
    let store = Store::open(&path, [1; 32], limits).unwrap();
    assert!(store.heads().unwrap().is_empty());
    assert_eq!(store.revision().unwrap(), Some(empty));
}

#[test]
fn solution_closure_and_headroom_are_atomic() {
    let dir = tempfile::tempdir().unwrap();
    let mut store = Store::open(
        dir.path(),
        [1; 32],
        StorageLimits {
            bytes: 4096,
            objects: 2,
            ..Default::default()
        },
    )
    .unwrap();
    assert!(!store.above_collection_threshold().unwrap());
    let (inventory, page) = inventory_with_page();
    let large = Object::content(&TxOnly {
        native: Blob(vec![1; 16 * 1024]),
    })
    .unwrap();
    let id = [8; 32];
    // Missing coupon page rolls back the staged inventory and journal.
    assert!(
        matches!(store.save_solution(id, b"winner", std::slice::from_ref(&inventory), &BTreeSet::from([inventory.key])), Err(Error::Unavailable(key)) if key == page.key)
    );
    assert!(store.solution(id).unwrap().is_none());
    assert!(matches!(
        store.read(inventory.key),
        Err(Error::Unavailable(_))
    ));
    assert!(matches!(
        store.stage_checked(std::slice::from_ref(&large)),
        Err(Error::Capacity(_))
    ));
    // Saving the winner can exceed both ordinary object and byte caps.
    assert!(store
        .save_solution(
            id,
            b"winner",
            &[inventory.clone(), page.clone(), large.clone()],
            &BTreeSet::from([inventory.key])
        )
        .unwrap());
    assert!(store.reader().used_bytes().unwrap() > 4096);
    assert_eq!(store.snapshot().unwrap().object_count().unwrap(), 3);
    assert!(store.above_collection_threshold().unwrap());
    assert!(!store
        .save_solution(id, b"winner", &[], &BTreeSet::new())
        .unwrap());
    assert_eq!(
        store.solution(id).unwrap().map(|intent| intent.bytes).as_deref(),
        Some(b"winner".as_slice())
    );
    assert_eq!(store.collect(&BTreeSet::new(), 1000).unwrap(), 0);
    assert_eq!(store.collect(&BTreeSet::new(), 1900).unwrap(), 0);
    store.finish_solution(id).unwrap();
    store.collect(&BTreeSet::new(), 1900).unwrap();
    assert_eq!(store.collect(&BTreeSet::new(), 2800).unwrap(), 3);
    assert!(
        matches!(store.save_solution(id, b"late", &[], &BTreeSet::from([inventory.key])), Err(Error::Unavailable(key)) if key == inventory.key)
    );
    assert!(store
        .save_solution(id, b"large", std::slice::from_ref(&large), &BTreeSet::new())
        .unwrap());
    assert_eq!(store.read(large.key).unwrap(), large.bytes);
    assert!(store.reader().used_bytes().unwrap() > 4096);
}
