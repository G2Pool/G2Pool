use super::*;

fn fill_to_object_count(node: &mut Node, target_count: u64) {
    let existing = node
        .store
        .runtime()
        .snapshot()
        .unwrap()
        .object_count()
        .unwrap();
    let epoch = node.view().unwrap().head;
    let filler: Vec<_> = (0..target_count - existing)
        .map(|n| {
            let mut owner = [0; 33];
            owner[..8].copy_from_slice(&n.to_le_bytes());
            Object::content(&Inventory {
                owner,
                epoch: epoch.clone(),
                pages: [[0; 32]; COUPON_LEAVES_PER_ROW],
            })
            .unwrap()
        })
        .collect();
    node.store.stage(&filler).unwrap();
}

#[test]
fn collection_lifecycle_protects_pins_across_advance_sync_and_pressure_then_reclaims_expired_tasks() {
    let (mut node, dir) = test_node(None);
    node.store = Store::open(
        &dir.path().join("pressure-collection"),
        node.profile.pool_id,
        StorageLimits {
            objects: 10,
            ..StorageLimits::default()
        },
    )
    .unwrap();
    let anchor = node.view().unwrap().head;
    node.store.fence(&anchor).unwrap();
    let objects: Vec<_> = (0..9u16)
        .map(|n| {
            let mut owner = [0; 33];
            owner[..2].copy_from_slice(&n.to_le_bytes());
            Object::content(&Inventory {
                owner,
                epoch: Anchor {
                    height: 0,
                    hash: [0; 32],
                },
                pages: [[0; 32]; COUPON_LEAVES_PER_ROW],
            })
            .unwrap()
        })
        .collect();
    node.store.stage(&objects).unwrap();
    let keep = BTreeSet::from([objects[0].key]);
    let acquisition = node
        .store
        .pins()
        .pin(
            [8; 32],
            &BTreeSet::from([objects[1].key]),
            node.store.pin_key_limit(),
        )
        .unwrap();
    let block = native_block(&node, &node.chain.head_header().unwrap(), 654_322);
    node.chain
        .process_block(block, grin_chain::Options::MINE)
        .unwrap();
    node.native_sync.update(grin_chain::SyncStatus::Initial);
    assert!(node.store.under_pressure().unwrap());
    let first_permit = node.peer_work.acquire().unwrap();
    let second_permit = node.peer_work.acquire().unwrap();
    let first = node
        .collect_turn(crate::unix_now_i64() + 1, &|key| keep.contains(&key))
        .unwrap();
    assert!(first.removed > 0 && first.removed <= 256);
    drop(first_permit);
    drop(second_permit);
    node.collect_turn(crate::unix_now_i64() + 1, &|key| keep.contains(&key))
        .unwrap();
    assert!(!node.store.under_pressure().unwrap());
    assert!(node.store.read(objects[0].key).is_ok());
    assert!(node.store.read(objects[1].key).is_ok());
    assert!(matches!(
        node.store.read(objects[3].key),
        Err(Error::Unavailable(_))
    ));
    drop(acquisition);

    node.native_sync.reset();
    let expired = Object::content(&TxOnly { native: Blob(vec![7]) }).unwrap();
    node.store.stage(std::slice::from_ref(&expired)).unwrap();
    let tip = [77; 32];
    let turn = node.take_turn(tip).unwrap().unwrap();
    node.finish_turn(turn, Ok(EvaluationProgress::Pending))
        .unwrap();
    node.tasks[&tip]
        .pins
        .extend(&BTreeSet::from([expired.key]), node.store.pin_key_limit())
        .unwrap();
    assert!(node.store.pins().contains(expired.key));
    node.expire_acquisition_for_test(tip);
    node.collect_turn(crate::unix_now_i64() + 1, &|_| false)
        .unwrap();
    assert!(!node.active_acquisition_pins().contains(&tip));
    assert!(matches!(
        node.store.read(expired.key),
        Err(Error::Unavailable(_))
    ));
}

#[test]
fn collection_releases_idle_alternative_head_under_pressure_after_grace() {
    // Owned data can keep storage under pressure until an idle alternative
    // branch is released and its serving grace expires.
    let (mut node, dir) = test_node(None);
    let old = node.view().unwrap().head;
    let block = native_block(&node, &node.chain.head_header().unwrap(), 7_003);
    node.chain
        .process_block(block, grin_chain::Options::MINE)
        .unwrap();
    let current = node.view().unwrap().head;
    node.store = Store::open(
        &dir.path().join("pressure-alternatives"),
        node.profile.pool_id,
        StorageLimits {
            objects: 10,
            ..Default::default()
        },
    )
    .unwrap();
    let objects: Vec<_> = (0..9)
        .map(|n| Object::content(&TxOnly { native: Blob(vec![n]) }).unwrap())
        .collect();
    node.store.stage(&objects).unwrap();
    let (selected, dormant, current_alternative) = ([1; 32], [2; 32], [3; 32]);
    // Exercise three real ownership closures independently of PoW. The
    // selected and dormant branches share one dependency.
    for (tip, anchor, owned, choose) in [
        (dormant, old, &objects[3..7], false),
        (selected, current.clone(), &objects[..4], true),
        (current_alternative, current, &objects[7..], false),
    ] {
        let expected = node.store.fence(&anchor).unwrap();
        node.store
            .promote_replacing(
                &expected,
                &crate::consensus::Evaluation {
                    tip,
                    anchor,
                    primary: BTreeSet::from([tip]),
                    required: owned.iter().map(|object| object.key).collect(),
                },
                choose,
                None,
            )
            .unwrap();
    }
    node.best = Some(selected);
    node.validated.extend([selected, current_alternative]);
    node.publish_snapshot().unwrap();

    let cutoff =
        crate::unix_now_i64() - crate::storage::sharechain::ACQUISITION_LIFETIME as i64;
    let next = [4; 32];
    assert!(matches!(
        node.take_turn(next),
        Err(Error::Capacity("storage pressure"))
    ));
    node.native_sync.update(grin_chain::SyncStatus::Initial);
    node.collect_turn(cutoff, &|_| false).unwrap();
    assert_eq!(node.store.heads().unwrap().len(), 3);
    node.native_sync.reset();
    for _ in 0..2 {
        let stats = node.collect_turn(cutoff, &|_| false).unwrap();
        assert_eq!(stats.removed, 0, "released objects retain serving grace");
    }
    let remaining = node.store.heads().unwrap();
    assert_eq!(remaining.len(), 2);
    assert!(remaining.iter().all(|head| head.tip != dormant));
    assert_eq!(node.parent().unwrap(), Parent::Receipt(selected));

    let then = crate::unix_now_i64() + 1;
    node.collect_turn(then, &|_| false).unwrap();
    assert!(!node.store.under_pressure().unwrap());
    assert!(node.take_turn(next).unwrap().is_some());
    for object in objects.iter().take(4).chain(&objects[7..]) {
        node.store.read(object.key).unwrap();
    }
    for object in &objects[4..7] {
        assert!(matches!(
            node.store.read(object.key),
            Err(Error::Unavailable(_))
        ));
    }
}

#[test]
fn storage_pressure_refuses_new_remote_work_but_preserves_accepted_and_local_work() {
    let (mut node, dir) = test_node(None);
    node.store = Store::open(
        &dir.path().join("pressure-admission"),
        node.profile.pool_id,
        StorageLimits {
            objects: 10,
            ..StorageLimits::default()
        },
    )
    .unwrap();
    let anchor = node.view().unwrap().head;
    node.store.fence(&anchor).unwrap();
    let existing = [9; 32];
    let turn = node.take_turn(existing).unwrap().unwrap();
    let (turn, result) = turn.run();
    node.finish_turn(turn, result).unwrap();
    let objects: Vec<_> = (0..8)
        .map(|n| {
            Object::content(&Inventory {
                owner: [n; 33],
                epoch: Anchor {
                    height: 0,
                    hash: [0; 32],
                },
                pages: [[0; 32]; COUPON_LEAVES_PER_ROW],
            })
            .unwrap()
        })
        .collect();
    node.store.stage(&objects).unwrap();
    assert!(node.store.under_pressure().unwrap());
    assert!(matches!(
        node.take_turn([10; 32]),
        Err(Error::Capacity("storage pressure"))
    ));
    assert!(matches!(
        node.reserve_download(
            [10; 32],
            "192.0.2.1:3417".parse().unwrap(),
            vec![Key::new(Kind::Core, [10; 32])]
        ),
        Err(Error::Capacity("storage pressure"))
    ));
    assert!(
        node.reserve_download(
            existing,
            "192.0.2.1:3417".parse().unwrap(),
            vec![Key::new(Kind::Core, existing)]
        )
        .unwrap()
        .is_some(),
        "admitted dependency can finish"
    );
    let turn = node.take_turn(existing).unwrap().unwrap();
    let (turn, result) = turn.run();
    node.finish_turn(turn, result).unwrap();
    let local = node
        .take_local_turn([11; 32])
        .unwrap()
        .expect("local reserve remains available");
    drop(local);
    node.release_abandoned();
    node.collect_turn(crate::unix_now_i64() + 1, &|_| false)
        .unwrap();
    assert!(!node.store.under_pressure().unwrap());
    assert!(
        node.take_turn([10; 32]).unwrap().is_some(),
        "reclamation resumes new work"
    );
}

#[test]
fn storage_pressure_continues_from_the_common_receipt_window_boundary() {
    let (mut donor, signer, payments, dir) = setup_with_difficulty(Some(1_024));
    donor.profile.overrides.score_receipts = Some(donor.profile.receipt_window());
    let object_limit = 500;
    let store = Store::open(
        &dir.path().join("pressure-boundary"),
        donor.profile.pool_id,
        StorageLimits {
            objects: object_limit,
            heads: 1,
            ..Default::default()
        },
    )
    .unwrap();
    let mut receiver = Node::start(
        donor.chain.clone(),
        donor.profile.clone(),
        store,
        Limits::default(),
        synchronized(),
    )
    .unwrap();
    let stamp = crate::unix_now_i64() - 240;
    let common = share_at(&mut donor, &signer, &payments, Some(stamp)).0;
    copy_fixture_history(&donor, &mut receiver, common);
    let mut remote_tip = common;
    let mut incumbent = common;
    for index in 1..=3 {
        remote_tip = share_at(&mut donor, &signer, &payments, Some(stamp + index)).0;
        incumbent = share_at(&mut receiver, &signer, &payments, Some(stamp + 60 * index)).0;
    }
    let anchor = donor.view().unwrap().head;
    let remote = donor.verified_facts(&anchor).unwrap().branch().unwrap();
    let local = receiver.verified_facts(&anchor).unwrap().branch().unwrap();
    assert_eq!(remote.boundary, Some(common));
    assert_eq!(local.boundary, Some(common));
    assert!(!remote.contains(&common) && !local.contains(&common));
    let window = donor.profile.receipt_window();
    assert_eq!(remote.recent(window, 0).count(), window);
    assert_eq!(local.recent(window, 0).count(), window);
    assert!(remote.anchored_work(0) > local.anchored_work(0));
    assert!(receiver.continuation_parents(incumbent).contains(&common));
    assert!(!receiver.knows_head(common));
    fill_to_object_count(&mut receiver, 9 * object_limit / 10);
    assert!(receiver.store.under_pressure().unwrap());

    let receiver = Arc::new(std::sync::Mutex::new(receiver));
    crate::network::synchronize_over_loopback(donor, &receiver, remote_tip);
    assert_eq!(
        receiver.lock().unwrap().parent().unwrap(),
        Parent::Receipt(remote_tip)
    );
}
