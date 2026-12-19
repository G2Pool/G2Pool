use super::*;

#[test]
fn collection_during_native_advancement_and_sync_preserves_pins() {
    let (mut node, _signer, _payments, _dir) = setup();
    let objects: Vec<_> = (1..=4)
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
    node.store.stage(&objects[..3]).unwrap();
    let pins = BTreeSet::from([objects[1].key]);
    let _acquisition = node
        .store
        .pins()
        .pin(
            [9; 32],
            &BTreeSet::from([objects[2].key]),
            node.store.pin_key_limit(),
        )
        .unwrap();
    let block = native_block(&node, &node.chain.head_header().unwrap(), 654322);
    node.chain
        .process_block(block, grin_chain::Options::MINE)
        .unwrap();
    node.collect_turn(crate::unix_now_i64() + 1, &|key| pins.contains(&key))
        .unwrap();
    assert!(matches!(
        node.store.read(objects[0].key),
        Err(Error::Unavailable(_))
    ));
    assert!(node.store.read(objects[1].key).is_ok());
    assert!(node.store.read(objects[2].key).is_ok());

    node.store.stage(&objects[3..]).unwrap();
    let _first = node.peer_work.acquire().unwrap();
    let _second = node.peer_work.acquire().unwrap();
    node.collect_turn(crate::unix_now_i64() + 1, &|key| pins.contains(&key))
        .unwrap();
    assert!(matches!(
        node.store.read(objects[3].key),
        Err(Error::Unavailable(_))
    ));
    node.store.stage(&objects[..1]).unwrap();
    node.native_sync.update(grin_chain::SyncStatus::Initial);
    node.collect_turn(crate::unix_now_i64() + 1, &|key| pins.contains(&key))
        .unwrap();
    assert!(matches!(
        node.store.read(objects[0].key),
        Err(Error::Unavailable(_))
    ));
    assert!(node.store.read(objects[1].key).is_ok());
    assert!(node.store.read(objects[2].key).is_ok());
}

#[test]
fn collection_unblocks_root_after_the_last_missing_head_expires() {
    let (mut node, _dir, incumbent, expired, equal) = expiry_metadata_fixture();
    node.store.clear_selection().unwrap();
    assert_eq!(node.store.recovery_tip().unwrap(), Some(incumbent));
    node.store.retire(incumbent).unwrap();
    assert_eq!(node.store.recovery_tip().unwrap(), None);
    node.store.retire(equal).unwrap();
    node.begin_refresh().unwrap();

    let turn = node.prepare_recovery().unwrap().unwrap();
    node.finish_recovery(turn.run()).unwrap();
    assert!(node.published.read().unwrap().recovering);
    assert_eq!(
        node.waiting_for(expired).unwrap(),
        Some(Key::new(Kind::Core, expired))
    );
    assert!(node.parent().is_err());

    node.collect_turn(crate::unix_now_i64(), &|_| false)
        .unwrap();
    assert!(node.recovery.is_empty());
    assert!(!node.published.read().unwrap().recovering);
    assert_eq!(node.parent().unwrap(), Parent::Root);
    assert_eq!(node.revision().unwrap().anchor, node.view().unwrap().head);
}

#[test]
fn storage_pressure_refuses_new_remote_work_but_preserves_accepted_and_local_work() {
    let (mut node, _signer, _payments, dir) = setup();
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
fn required_download_falls_back_from_oversized_lookahead_at_capacity() {
    let (mut source, signer, payments, dir) = setup();
    let (tip, template) = share(&mut source, &signer, &payments);
    for include_lookahead in [false, true] {
        let store = Store::open(
            &dir.path().join(format!("required-download-{include_lookahead}")),
            source.profile.pool_id,
            StorageLimits {
                objects: 3,
                ..Default::default()
            },
        )
        .unwrap();
        let mut target = Node::start(
            source.chain.clone(),
            source.profile.clone(),
            store,
            Limits::default(),
            synchronized(),
        )
        .unwrap();
        let object = |key| Object::new(key, source.store.read(key).unwrap()).unwrap();
        let core = object(Key::new(Kind::Core, tip));
        let filler = Object::content(&Inventory {
            owner: signer.account(),
            epoch: template.job.anchor.clone(),
            pages: [[0; 32]; COUPON_LEAVES_PER_ROW],
        })
        .unwrap();
        target.store.stage(&[core, filler]).unwrap();
        let turn = target.take_turn(tip).unwrap().unwrap();
        let (turn, outcome) = turn.run();
        let EvaluationProgress::Missing(required) = target.finish_turn(turn, outcome).unwrap() else {
            panic!("expected an authenticated share to request a dependency");
        };
        let optional = Key::new(Kind::Finder, template.job.finder_reward);
        assert_ne!(required, optional);
        let lease = target
            .reserve_download(
                tip,
                "192.0.2.1:3417".parse().unwrap(),
                vec![required, optional],
            )
            .unwrap()
            .unwrap();
        assert_eq!(lease.keys(), &[required, optional]);
        assert!(!target.tasks[&tip].pins.contains(&optional));

        let mut reply = vec![object(required)];
        if include_lookahead {
            reply.insert(0, object(optional));
        }
        let checked = target
            .prepare_download_stage(reply, tip, &lease)
            .unwrap()
            .run()
            .unwrap();
        assert_eq!(target.finish_download(checked, tip, &lease).unwrap(), Some(tip));
        assert!(target.store.read(required).is_ok());
        assert!(matches!(
            target.store.read(optional),
            Err(Error::Unavailable(_))
        ));
        assert!(!target.tasks[&tip].pins.contains(&optional));
        assert!(target.waiting_for(tip).unwrap().is_none());
    }
}

fn published_continuation(node: &Node, parents: &[Id]) -> Vec<Key> {
    node.published
        .read()
        .unwrap()
        .continuation
        .as_ref()
        .unwrap()
        .keys(parents)
}

#[test]
fn storage_pressure_catches_up_on_a_competing_branch_across_batches() {
    use crate::network::Message;

    let (mut donor, signer, payments, dir) = setup_with_difficulty(Some(10_240));
    // Keep the fork point in the locator horizon beyond a full reply.
    donor.profile.set_receipt_windows(crate::network::CONTINUATION_CORES + 2);
    let mut root = prepare_template(&mut donor, &signer, &payments, Transaction::empty()).unwrap();
    let (unrelated, mut objects) = mine_template(&mut root);
    let unrelated_core = Key::new(Kind::Core, unrelated);
    objects.retain(|object| object.key == unrelated_core);

    let start = crate::unix_now_i64() - 10 * (crate::network::CONTINUATION_CORES as i64 + 3);
    let common = share_at(&mut donor, &signer, &payments, Some(start)).0;
    let object_limit = 350;
    let store = Store::open(
        &dir.path().join("pressure-receiver"),
        donor.profile.pool_id,
        StorageLimits {
            objects: object_limit,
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
    copy_fixture_material(&donor, &mut receiver.store, common);
    acquire(&donor, &mut receiver, common);
    share_at(&mut receiver, &signer, &payments, Some(start + 10));
    let incumbent = share_at(&mut receiver, &signer, &payments, Some(start + 20)).0;
    let alternative = share_at(&mut donor, &signer, &payments, Some(start + 10)).0;
    acquire(&donor, &mut receiver, alternative);
    assert_eq!(receiver.parent().unwrap(), Parent::Receipt(incumbent));
    fill_to_storage_pressure(&mut receiver, object_limit);

    let peer = "192.0.2.1:3417".parse().unwrap();
    let (Message::GetContinuation(parents), lease) = receiver
        .request_missing(unrelated, peer, unrelated_core)
        .unwrap()
        .unwrap()
    else {
        panic!("expected a bounded lineage probe under pressure");
    };
    assert_eq!(parents[0], incumbent);
    assert!(parents.contains(&alternative));
    assert!(parents.contains(&common));
    let staged = receiver.prepare_stage(objects).unwrap().run().unwrap();
    assert_eq!(
        receiver.finish_download(staged, unrelated, &lease).unwrap(),
        None
    );
    assert!(matches!(
        receiver.store.read(unrelated_core),
        Err(Error::Unavailable(_))
    ));
    drop(lease);

    let descendants: Vec<_> = (0..=crate::network::CONTINUATION_CORES)
        .map(|i| {
            let timestamp = start + 10 * (i as i64 + 2);
            share_at(&mut donor, &signer, &payments, Some(timestamp)).0
        })
        .collect();
    let tip = *descendants.last().unwrap();
    assert_eq!(
        published_continuation(&donor, &parents)[0].id,
        descendants[crate::network::CONTINUATION_CORES - 1]
    );
    let receiver = Arc::new(std::sync::Mutex::new(receiver));
    crate::network::synchronize_over_loopback(donor, &receiver, tip);
    let receiver = receiver.lock().unwrap();
    assert_eq!(receiver.parent().unwrap(), Parent::Receipt(tip));
    assert!(receiver.store.under_pressure().unwrap());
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
    assert!(remote.window_score(window, 0) > local.window_score(window, 0));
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

#[test]
fn collection_cadence_and_turn_protect_pins_without_native_availability() {
    use std::time::Duration;
    assert!(!super::collection_due(Duration::from_millis(999), true));
    assert!(super::collection_due(Duration::from_secs(1), true));
    assert!(!super::collection_due(Duration::from_secs(59), false));
    assert!(super::collection_due(Duration::from_secs(60), false));
    let (mut node, _signer, _payments, dir) = setup();
    node.store = Store::open(
        &dir.path().join("pressure-collection"),
        node.profile.pool_id,
        StorageLimits {
            objects: 400,
            ..StorageLimits::default()
        },
    )
    .unwrap();
    let anchor = node.view().unwrap().head;
    node.store.fence(&anchor).unwrap();
    let objects: Vec<_> = (0..330u16)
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
    let _acquisition = node
        .store
        .pins()
        .pin(
            [8; 32],
            &BTreeSet::from([objects[1].key]),
            node.store.pin_key_limit(),
        )
        .unwrap();
    node.native_sync.update(grin_chain::SyncStatus::Initial);
    assert!(node.store.under_pressure().unwrap());
    let first = node
        .collect_turn(crate::unix_now_i64() + 1, &|key| keep.contains(&key))
        .unwrap();
    assert!(first.removed <= 256);
    node.collect_turn(crate::unix_now_i64() + 1, &|key| keep.contains(&key))
        .unwrap();
    assert!(!node.store.under_pressure().unwrap());
    assert!(node.store.read(objects[0].key).is_ok());
    assert!(node.store.read(objects[1].key).is_ok());
}

#[test]
fn collection_releases_an_idle_alternative_when_owned_data_keeps_storage_under_pressure() {
    let (mut node, _signer, _payments, dir) = setup();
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

    let then = node.pressure_release_at.unwrap() + 1;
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
fn collection_reclaims_objects_after_acquisition_pins_expire() {
    let (mut node, _signer, _payments, dir) = setup();
    node.store = Store::open(
        &dir.path().join("expired-collection-owner"),
        node.profile.pool_id,
        StorageLimits {
            objects: 1,
            ..StorageLimits::default()
        },
    )
    .unwrap();
    node.store.fence(&node.view().unwrap().head).unwrap();
    let object = Object::content(&Inventory {
        owner: [9; 33],
        epoch: Anchor {
            height: 0,
            hash: [0; 32],
        },
        pages: [[0; 32]; COUPON_LEAVES_PER_ROW],
    })
    .unwrap();
    let tip = [77; 32];
    let turn = node.take_turn(tip).unwrap().unwrap();
    node.finish_turn(turn, Ok(EvaluationProgress::Pending))
        .unwrap();
    node.store.stage(std::slice::from_ref(&object)).unwrap();
    node.tasks[&tip]
        .pins
        .extend(&BTreeSet::from([object.key]), node.store.pin_key_limit())
        .unwrap();
    assert!(node.store.pins().contains(object.key));
    node.tasks.get_mut(&tip).unwrap().deadline = 0;

    node.collect_turn(crate::unix_now_i64() + 1, &|_| false)
        .unwrap();
    assert!(!node.tasks.contains_key(&tip));
    assert!(!node.active_acquisition_pins().contains(&tip));
    assert!(matches!(
        node.store.read(object.key),
        Err(Error::Unavailable(_))
    ));
}

#[test]
fn admitted_churn_reclaims_at_pressure_instead_of_running_into_object_quota() {
    use std::time::Duration;
    let (mut node, _s, _p, dir) = setup();
    node.store = Store::open(
        &dir.path().join("churn-service"),
        node.profile.pool_id,
        StorageLimits {
            objects: 400,
            ..StorageLimits::default()
        },
    )
    .unwrap();
    node.store.fence(&node.view().unwrap().head).unwrap();
    let mut last = 0u64;
    let mut refused = 0;
    let mut reclaimed = 0;
    for second in 1..=180u64 {
        if node.store.under_pressure().unwrap() {
            refused += 1;
        } else {
            let objects: Vec<_> = (0..16u64)
                .map(|n| {
                    let mut owner = [0; 33];
                    owner[..8].copy_from_slice(&(second * 16 + n).to_le_bytes());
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
        }
        if super::collection_due(
            Duration::from_secs(second - last),
            node.store.under_pressure().unwrap(),
        ) {
            reclaimed += node
                .collect_turn(crate::unix_now_i64() + 1, &|_| false)
                .unwrap()
                .removed;
            last = second;
        }
    }
    assert!(
        reclaimed > 400,
        "cadence must service multiple whole capacities, not postpone one quota hit"
    );
    assert!(!node.store.under_pressure().unwrap());
    // With zero-age eligible objects the scheduled service keeps pace before
    // admission needs to refuse. Protected/grace-delayed load is covered by the
    // separate admission test, not falsely modeled as reclaimable here.
    assert_eq!(refused, 0);
}
