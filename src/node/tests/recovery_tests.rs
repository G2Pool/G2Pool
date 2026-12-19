use super::*;

#[test]
fn reorg_retires_invalid_root_after_restart_and_allows_new_work() {
    let (mut node, wallet, payments, _dir) = setup();
    let parent = node.chain.head_header().unwrap();
    let block = native_block(&node, &parent, 1);
    node.chain
        .process_block(block, grin_chain::Options::MINE)
        .unwrap();
    share(&mut node, &wallet, &payments);
    reorg(&node, &parent);
    let chain = node.chain.clone();
    let profile = node.profile.clone();
    let path = node.store.path().to_owned();
    drop(node);
    let store = Store::open(&path, profile.pool_id, StorageLimits::default()).unwrap();
    let mut node = Node::start(chain, profile, store, Limits::default(), synchronized()).unwrap();
    recover(&mut node);
    assert!(node.store.heads().unwrap().is_empty());
    assert_eq!(node.parent().unwrap(), Parent::Root);
    prepare_template(&mut node, &wallet, &payments, Transaction::empty()).unwrap();
}

#[test]
fn shorter_heavier_native_fork_retires_displaced_pool_root() {
    let (mut node, wallet, payments, _dir) = setup_with_difficulty(Some(128));
    let genesis = node.chain.head_header().unwrap();
    let mut slow = genesis.clone();
    for child in 1..=3 {
        let block = native_block_after(&node, &slow, child, 600);
        slow = block.header.clone();
        node.chain
            .process_block(block, grin_chain::Options::MINE)
            .unwrap();
    }
    let (tip, template) = share(&mut node, &wallet, &payments);
    assert_eq!(node.parent().unwrap(), Parent::Receipt(tip));
    assert_eq!(template.job.anchor, node.view().unwrap().head);

    let mut fast = genesis;
    for child in 4..=5 {
        let block = native_block_after(&node, &fast, child, 1);
        fast = block.header.clone();
        node.chain
            .process_block(block, grin_chain::Options::MINE)
            .unwrap();
    }
    assert!(fast.height < slow.height);
    assert!(fast.total_difficulty() > slow.total_difficulty());
    let current = node.view().unwrap().head;
    assert_eq!(current.hash, crate::native::hash_bytes(fast.hash()));

    recover(&mut node);
    assert!(node.store.heads().unwrap().is_empty());
    assert_eq!(node.parent().unwrap(), Parent::Root);
    let template = prepare_template(&mut node, &wallet, &payments, Transaction::empty()).unwrap();
    assert_eq!(template.job.anchor, current);
}

#[test]
fn previous_native_selection_recovers_offline_after_collection() {
    use crate::mining::submission::Solutions;

    let (mut node, signer, wallet, _dir) = setup_with_difficulty(Some(128));
    let (_, first) = share(&mut node, &signer, &wallet);
    let missing_without_checkpoint = Key::new(Kind::Finder, first.job.finder_reward);
    wallet.forget_finder_reward();
    let stamp = first.job.timestamp;
    let survivor = share_at(&mut node, &signer, &wallet, Some(stamp + 10)).0;
    let chain = node.chain.clone();
    let common = chain.head_header().unwrap();
    let displaced = native_block(&node, &common, 874_000);
    chain.process_block(displaced, grin_chain::Options::MINE).unwrap();
    share_at(&mut node, &signer, &wallet, Some(stamp + 20));
    let tip = share_at(&mut node, &signer, &wallet, Some(stamp + 30)).0;
    assert!(!node.store.retained_head_keys(tip).unwrap().contains(&missing_without_checkpoint));
    Solutions::new(&node.store).discard_test_intents().unwrap();
    let keep = node.collection_keep().unwrap();
    let cutoff = crate::unix_now_i64() + 1;
    for _ in 0..16 {
        node.store.collect(&keep, cutoff).unwrap();
    }
    assert!(node.store.byte_length(missing_without_checkpoint).is_ok());

    let path = node.store.path().to_owned();
    let profile = node.profile.clone();
    drop(node);
    let open = || {
        Node::start(
            chain.clone(),
            profile.clone(),
            Store::open(&path, profile.pool_id, StorageLimits::default()).unwrap(),
            Limits::default(),
            synchronized(),
        )
        .unwrap()
    };
    let mut node = open();
    recover(&mut node);
    assert_eq!(node.parent().unwrap(), Parent::Receipt(tip));
    let mut fast = common;
    for child in 874_001..=874_002 {
        let block = native_block_after(&node, &fast, child, 1);
        fast = block.header.clone();
        chain.process_block(block, grin_chain::Options::MINE).unwrap();
    }
    assert_eq!(chain.head_header().unwrap().hash(), fast.hash());
    recover(&mut node);
    assert_eq!(node.parent().unwrap(), Parent::Receipt(survivor));
    assert!(node.acquisition_heads().unwrap().is_empty());
    let template = prepare_template(&mut node, &signer, &wallet, Transaction::empty()).unwrap();
    assert_eq!(template.job.parent, Parent::Receipt(survivor));
    assert_eq!(template.job.anchor, node.view().unwrap().head);

    assert!(node.store.drop_rollback_checkpoint().unwrap());
    assert!(!node.store.drop_rollback_checkpoint().unwrap());
    assert!(node.store.byte_length(missing_without_checkpoint).is_ok());
}

#[test]
fn collection_reclaims_the_rollback_checkpoint_before_verified_heads() {
    use crate::{
        mining::submission::Solutions,
        wallet::payments::{tests::Offline, Payments},
    };

    let storage = StorageLimits {
        objects: 100,
        ..StorageLimits::default()
    };
    let (mut node, signer, wallet, dir) = setup_with_limits(Some(128), storage.clone());
    let (_, first) = share(&mut node, &signer, &wallet);
    let historical_finder = Key::new(Kind::Finder, first.job.finder_reward);
    wallet.forget_finder_reward();
    let stamp = first.job.timestamp;
    share_at(&mut node, &signer, &wallet, Some(stamp + 10));
    let block = native_block(&node, &node.chain.head_header().unwrap(), 875_000);
    node.chain
        .process_block(block, grin_chain::Options::MINE)
        .unwrap();
    share_at(&mut node, &signer, &wallet, Some(stamp + 20));
    let tip = share_at(&mut node, &signer, &wallet, Some(stamp + 30)).0;

    let other_wallet =
        Payments::create(&dir.path().join("checkpoint-alternative-wallet"), Offline).unwrap();
    let other_signer = other_wallet.signer().unwrap();
    let mut other = Node::start(
        node.chain.clone(),
        node.profile.clone(),
        Store::open(
            &dir.path().join("checkpoint-alternative"),
            node.profile.pool_id,
            StorageLimits::default(),
        )
        .unwrap(),
        Limits::default(),
        synchronized(),
    )
    .unwrap();
    let alternative = share_at(&mut other, &other_signer, &other_wallet, Some(stamp + 25)).0;
    acquire(&other, &mut node, alternative);
    assert_eq!(node.parent().unwrap(), Parent::Receipt(tip));
    let expected = BTreeSet::from([tip, alternative]);
    let heads = |node: &Node| {
        node.store.heads().unwrap().into_iter().map(|head| head.tip).collect::<BTreeSet<_>>()
    };
    assert_eq!(heads(&node), expected);
    Solutions::new(&node.store).discard_test_intents().unwrap();

    let cutoff = crate::unix_now_i64() + 1;
    assert!((0..16).any(|_| !node.collect_turn(cutoff, &|_| false).unwrap().pending()));
    for head in &expected {
        assert!(!node
            .store
            .retained_head_keys(*head)
            .unwrap()
            .contains(&historical_finder));
    }
    assert!(node.store.byte_length(historical_finder).is_ok());
    fill_to_storage_pressure(&mut node, storage.objects);

    // Keep filler ineligible for this sweep to model pressure from owned
    // objects. The historical finder belongs only to the rollback checkpoint.
    let filler = |key: Key| key.kind == Kind::Inventory;
    let first = node.collect_turn(cutoff, &filler).unwrap();
    assert!(!first.pending());
    assert_eq!(first.removed, 0);
    assert!(node.store.byte_length(historical_finder).is_ok());
    assert_eq!(node.store.heads().unwrap().len(), 2);

    let second = node.collect_turn(cutoff, &filler).unwrap();
    assert!(second.removed > 0);
    assert!(matches!(
        node.store.byte_length(historical_finder),
        Err(Error::Unavailable(_))
    ));
    assert!(!node.store.under_pressure().unwrap());
    assert_eq!(heads(&node), expected);
    let template = prepare_template(&mut node, &signer, &wallet, Transaction::empty()).unwrap();
    assert_eq!(template.job.parent, Parent::Receipt(tip));
    assert_eq!(template.job.anchor, node.view().unwrap().head);
}

#[test]
fn reorg_replaces_invalid_head_with_valid_ancestor_at_head_limit() {
    let (mut node, wallet, payments, _dir) = setup();
    let (ancestor, _) = share(&mut node, &wallet, &payments);
    let parent = node.chain.head_header().unwrap();
    let block = native_block(&node, &parent, 1);
    node.chain
        .process_block(block, grin_chain::Options::MINE)
        .unwrap();
    let (invalid, _) = share(&mut node, &wallet, &payments);
    assert_eq!(node.store.heads().unwrap().len(), 1);
    reorg(&node, &parent);
    recover(&mut node);
    assert_eq!(node.parent().unwrap(), Parent::Receipt(ancestor));
    let heads = node.store.heads().unwrap();
    assert_eq!(heads.len(), 1);
    assert_eq!(heads[0].tip, ancestor);
    assert_ne!(heads[0].tip, invalid);
}

#[test]
fn pruned_branch_bootstraps_across_native_extension_and_restart() {
    let (source, signer, payments, source_dir) = setup();
    let mut profile = source.profile.clone();
    profile.extend_finance_fixture(8);
    // All of the pre-join work uses one anchor. Use a small evidence cap so
    // the receiver has to bootstrap after the original core is collected.
    profile.overrides.score_receipts = Some(profile.receipt_window());

    let chain = source.chain.clone();
    drop(source);
    let mut store = Store::open(
        &source_dir.path().join("rolling"),
        profile.pool_id,
        StorageLimits {
            heads: 1,
            ..StorageLimits::default()
        },
    )
    .unwrap();
    store.bind_wallet(signer.account()).unwrap();
    let mut source = Node::start(chain, profile, store, Limits::default(), synchronized()).unwrap();
    let mut origin = None;
    let mut tip = [0; 32];
    let window = source.profile.receipt_window();
    let shares = 4 * (window + usize::from(source.profile.uncle_depth()));
    let growth = 2 * (window + usize::from(source.profile.uncle_depth()));
    let start = crate::unix_now_i64() - (shares + growth) as i64 * 10;
    for i in 0..shares {
        tip = share_at(&mut source, &signer, &payments, Some(start + i as i64 * 10)).0;
        origin.get_or_insert(tip);
    }
    // This fixture examines share pruning with a fixed native anchor. Native
    // winner durability has separate submission/journal tests.
    crate::mining::submission::Solutions::new(&source.store)
        .discard_test_intents()
        .unwrap();
    let keep = source.collection_keep().unwrap();
    for _ in 0..32 {
        source
            .store
            .collect(&keep, crate::unix_now_i64() + 1)
            .unwrap();
    }
    assert!(matches!(
        source.store.read(Key::new(Kind::Core, origin.unwrap())),
        Err(Error::Unavailable(_))
    ));
    let cold = tempfile::tempdir().unwrap();
    let path = cold.path().join("pool");
    let store = Store::open(&path, source.profile.pool_id, StorageLimits::default()).unwrap();
    let mut target = Node::start(
        source.chain.clone(),
        source.profile.clone(),
        store,
        Limits::default(),
        synchronized(),
    )
    .unwrap();
    let mut advanced = false;
    let mut fetched = 0;
    let mut first_displaced = None;
    loop {
        let turn = target.take_turn(tip).unwrap().unwrap();
        let (turn, outcome) = turn.run();
        match target.finish_turn(turn, outcome).unwrap() {
            EvaluationProgress::Known => panic!("bootstrap already completed"),
            EvaluationProgress::Ready(result) => {
                assert_eq!(result.primary.len(), window);
                break;
            }
            EvaluationProgress::Pending => {}
            EvaluationProgress::Missing(key) => {
                fetch_missing(&source, &mut target, tip, key);
                fetched += 1;
                assert!(fetched < 1000);
                if !advanced && target.tasks[&tip].session.facts().work(tip).is_some() {
                    for child in 300..305 {
                        let parent = source.chain.head_header().unwrap();
                        let block = native_block(&source, &parent, child);
                        source
                            .chain
                            .process_block(block, grin_chain::Options::MINE)
                            .unwrap();
                    }
                    target.ensure_view().unwrap();
                    assert!(target.tasks.contains_key(&tip));
                    let anchor = source.view().unwrap().head;
                    for i in shares..shares + growth {
                        let (id, template) = share_at(
                            &mut source,
                            &signer,
                            &payments,
                            Some(start + i as i64 * 10),
                        );
                        assert_eq!(template.job.anchor, anchor);
                        first_displaced.get_or_insert(id);
                    }
                    let keep = source.collection_keep().unwrap();
                    source
                        .store
                        .collect(
                            &keep,
                            crate::unix_now_i64()
                                - crate::storage::sharechain::ACQUISITION_LIFETIME as i64,
                        )
                        .unwrap();
                    advanced = true;
                }
            }
        }
    }
    assert!(advanced);
    assert_ne!(source.parent().unwrap(), Parent::Receipt(tip));
    assert_eq!(target.parent().unwrap(), Parent::Receipt(tip));
    let warm = target.evaluate_cached(tip).unwrap();
    let low = source
        .profile
        .work_low(source.chain.head_header().unwrap().height);
    assert_eq!(
        warm.1.branch().unwrap().window_score(window, low),
        source
            .evaluate_cached(tip)
            .unwrap()
            .1
            .branch()
            .unwrap()
            .window_score(window, low)
    );
    drop(target);
    let store = Store::open(&path, source.profile.pool_id, StorageLimits::default()).unwrap();
    let mut target = Node::start(
        source.chain.clone(),
        source.profile.clone(),
        store,
        Limits::default(),
        synchronized(),
    )
    .unwrap();
    recover(&mut target);
    assert_eq!(target.parent().unwrap(), Parent::Receipt(tip));
    let Parent::Receipt(parent_tip) = source.parent().unwrap() else {
        panic!("source has no selected head");
    };
    let child = share(&mut source, &signer, &payments).0;
    assert_ne!(child, tip);
    let (child_result, child_facts) = source.evaluate_cached(child).unwrap();
    let (parent_result, parent_facts) = source.evaluate_cached(parent_tip).unwrap();
    let view = source.view().unwrap();
    let cold_parent = Validator::bounded(
        &source.store,
        &view,
        source.limits.clone(),
        source.cancel.clone(),
    )
    .evaluate_with_facts(parent_tip)
    .unwrap();
    assert_eq!(parent_result.primary.len(), source.profile.receipt_window());
    assert_eq!(
        parent_facts.branch().unwrap().window_score(window, low),
        cold_parent.1.branch().unwrap().window_score(window, low)
    );
    assert_eq!(
        source
            .compare_verified_branches(
                source.chain.head().unwrap().height,
                child_result.tip,
                &child_facts,
                parent_result.tip,
                &parent_facts
            )
            .unwrap(),
        ForkComparison::PreferLeft
    );
    let inflight = loop {
        let turn = target.take_turn(child).unwrap().unwrap();
        let (turn, outcome) = turn.run();
        match target.finish_turn(turn, outcome).unwrap() {
            EvaluationProgress::Missing(key) => {
                fetch_missing(&source, &mut target, child, key);
            }
            EvaluationProgress::Pending => {}
            EvaluationProgress::Known | EvaluationProgress::Ready(_) => {
                panic!("child was published before the reorg")
            }
        }
        if target.tasks[&child].session.facts().work(child).is_some() {
            break target.take_turn(child).unwrap().unwrap().run();
        }
    };
    crate::mining::submission::Solutions::new(&source.store)
        .discard_test_intents()
        .unwrap();
    let keep = source.collection_keep().unwrap();
    for _ in 0..32 {
        source
            .store
            .collect(&keep, crate::unix_now_i64() + 1)
            .unwrap();
    }
    assert!(matches!(
        source.store.read(Key::new(Kind::Core, first_displaced.unwrap())),
        Err(Error::Unavailable(_))
    ));
    assert_eq!(source.store.rollback_tip().unwrap(), Some(tip));
    let parent = source
        .chain
        .get_header_by_height(source.chain.head_header().unwrap().height - 1)
        .unwrap();
    reorg(&source, &parent);
    assert!(matches!(
        target.finish_turn(inflight.0, inflight.1),
        Err(Error::View)
    ));
    recover(&mut target);
    assert_eq!(target.parent().unwrap(), Parent::Receipt(tip));
    let turn = target.take_turn(child).unwrap().unwrap();
    let (turn, outcome) = turn.run();
    assert!(matches!(
        target.finish_turn(turn, outcome),
        Err(Error::View)
    ));
    assert!(!target.tasks.contains_key(&child));
    assert!(!target.acquisition_heads().unwrap().contains(&child));
    let chain = source.chain.clone();
    let profile = source.profile.clone();
    let path = source.store.path().to_owned();
    drop(source);
    let store = Store::open(
        &path,
        profile.pool_id,
        StorageLimits {
            heads: 1,
            ..StorageLimits::default()
        },
    )
    .unwrap();
    let mut source = Node::start(chain, profile, store, Limits::default(), synchronized()).unwrap();
    recover(&mut source);
    // The checkpoint is reachable even without a complete path from the
    // displaced head, and it can replace that head with one retained slot.
    assert_eq!(source.parent().unwrap(), Parent::Receipt(tip));
    let heads = source.store.heads().unwrap();
    assert_eq!(heads.len(), 1);
    assert_eq!(heads[0].tip, tip);
    assert!(!source.acquisition_heads().unwrap().contains(&child));
    let template = prepare_template(&mut source, &signer, &payments, Transaction::empty()).unwrap();
    assert_eq!(template.job.parent, Parent::Receipt(tip));
    assert_eq!(template.job.anchor, source.view().unwrap().head);
}

#[test]
fn low_hash_root_remains_joinable_within_finance_history_after_a_pause() {
    let (mut source, signer, payments, dir) = setup_with_difficulty(Some(10_240));
    source.profile.extend_finance_fixture(10);
    source
        .store
        .attach_native(source.chain.clone(), source.profile.clone())
        .unwrap();
    let tip = share(&mut source, &signer, &payments).0;
    for child in 800..805 {
        let block = native_block(&source, &source.chain.head_header().unwrap(), child);
        source
            .chain
            .process_block(block, grin_chain::Options::MINE)
            .unwrap();
    }
    let store = Store::open(
        &dir.path().join("paused-join"),
        source.profile.pool_id,
        StorageLimits::default(),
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
    acquire(&source, &mut target, tip);
    assert_eq!(target.parent().unwrap(), Parent::Receipt(tip));
}

#[test]
fn recovery_waits_for_native_sync_and_keeps_anchors_ahead_of_local_chain() {
    let (mut source, signer, payments, _source_dir) = setup();
    let block = native_block(&source, &source.chain.head_header().unwrap(), 654321);
    source
        .chain
        .process_block(block.clone(), grin_chain::Options::MINE)
        .unwrap();
    let tip = share(&mut source, &signer, &payments).0;
    let path = source.store.path().to_owned();
    let profile = source.profile.clone();
    drop(source);
    let (behind, _keys, _wallet, _behind_dir) = setup();
    assert_eq!(behind.profile.pool_id, profile.pool_id);
    let sync = Arc::new(grin_chain::SyncState::new());
    let store = Store::open(&path, profile.pool_id, StorageLimits::default()).unwrap();
    let mut node = Node::start(
        behind.chain.clone(),
        profile,
        store,
        Limits::default(),
        sync.clone(),
    )
    .unwrap();
    assert!(matches!(
        node.prepare_recovery(),
        Err(Error::NativeUnavailable(_))
    ));
    assert!(matches!(
        node.take_turn(tip),
        Err(Error::NativeUnavailable(_))
    ));
    assert!(matches!(
        node.prepare_stage(vec![Object::new(
            Key::new(Kind::Core, tip),
            node.store.read(Key::new(Kind::Core, tip)).unwrap(),
        )
        .unwrap()]),
        Err(Error::NativeUnavailable(_))
    ));
    sync.reset();
    let recovery = node.prepare_recovery().unwrap().unwrap().run();
    assert!(matches!(
        node.finish_recovery(recovery),
        Err(Error::NativeUnavailable(_))
    ));
    assert!(node
        .store
        .heads()
        .unwrap()
        .iter()
        .any(|head| head.tip == tip));
    behind
        .chain
        .process_block(block, grin_chain::Options::MINE)
        .unwrap();
    let recovery = node.prepare_recovery().unwrap().unwrap().run();
    sync.update(grin_chain::SyncStatus::Initial);
    assert!(matches!(
        node.finish_recovery(recovery),
        Err(Error::NativeUnavailable(_))
    ));
    assert!(node
        .store
        .heads()
        .unwrap()
        .iter()
        .any(|head| head.tip == tip));
    sync.reset();
    recover(&mut node);
    assert_eq!(node.parent().unwrap(), Parent::Receipt(tip));
    assert!(node.acquisition_heads().unwrap().is_empty());
}

#[test]
fn timed_out_recovery_yields_and_leaves_the_mining_parent_lane_available() {
    let (mut source, signer, payments, dir) = setup_with_difficulty(Some(10_240));
    let start = source.view().unwrap().now - 30;
    let smaller = share_at(&mut source, &signer, &payments, Some(start)).0;
    let larger = share_at(&mut source, &signer, &payments, Some(start + 10)).0;
    let path = dir.path().join("exhausted-recovery");
    let open = |limits| {
        Node::start(
            source.chain.clone(),
            source.profile.clone(),
            Store::open(&path, source.profile.pool_id, StorageLimits::default()).unwrap(),
            limits,
            synchronized(),
        )
        .unwrap()
    };
    let mut node = open(Limits::default());
    copy_fixture_history(&source, &mut node, larger);
    drop(node);

    let mut node = open(Limits {
        duration: std::time::Duration::ZERO,
    });
    let recovery = node.prepare_recovery().unwrap().unwrap().run();
    assert!(!recovery.progressed());
    node.finish_recovery(recovery).unwrap();
    assert!(node.tasks.contains_key(&larger));
    assert!(node.running.is_empty());

    node.limits = Limits::default();
    for _ in 0..8 {
        let PeerTurn::Validate(turn) = node.prepare_peer_turn(smaller).unwrap() else {
            panic!("deferred recovery blocked an independent evaluation");
        };
        let (turn, outcome) = (*turn).run();
        if matches!(node.finish_turn(turn, outcome).unwrap(), EvaluationProgress::Ready(_)) {
            break;
        }
    }
    assert_eq!(node.parent().unwrap(), Parent::Receipt(smaller));
}

#[test]
fn preauthenticated_native_waits_resume_without_a_peer_redrive() {
    let (mut node, _signer, _payments, _dir) = setup();
    let tip = [1; 32];
    let turn = node.take_turn(tip).unwrap().unwrap();
    assert!(matches!(
        node.finish_turn(turn, Err(Error::NativeUnavailable("fixture".into()))),
        Err(Error::NativeUnavailable(_))
    ));
    assert!(node.tasks.contains_key(&tip));

    assert!(node.prepare_acquisition_continuation().unwrap().is_none());
    assert!(node.take_turn(tip).unwrap().is_none());
    std::thread::sleep(
        super::acquisition::NATIVE_RETRY_INITIAL + std::time::Duration::from_millis(10),
    );
    let turn = node
        .prepare_acquisition_continuation()
        .unwrap()
        .expect("a retained native wait must be retried locally");
    assert!(matches!(
        node.finish_turn(turn, Err(Error::NativeUnavailable("fixture".into()))),
        Err(Error::NativeUnavailable(_))
    ));

    let block = native_block(&node, &node.chain.head_header().unwrap(), 401_204);
    node.chain
        .process_block(block, grin_chain::Options::MINE)
        .unwrap();
    let turn = node
        .prepare_acquisition_continuation()
        .unwrap()
        .expect("a native advance must wake a retained pre-authentication wait");
    assert!(matches!(
        node.finish_turn(turn, Err(Error::EvaluationTime)),
        Err(Error::EvaluationTime)
    ));
}

#[test]
fn restart_discards_acquisition_pins_without_losing_staged_objects() {
    use crate::storage::sharechain::MAX_ACQUISITIONS;
    let (mut node, _signer, _payments, dir) = setup();
    let object = Object::content(&Inventory {
        owner: [7; 33],
        epoch: Anchor {
            height: 0,
            hash: [0; 32],
        },
        pages: [[0; 32]; COUPON_LEAVES_PER_ROW],
    })
    .unwrap();
    node.store.stage(std::slice::from_ref(&object)).unwrap();
    let keys = BTreeSet::from([object.key]);
    let pins: Vec<_> = (1..=MAX_ACQUISITIONS)
        .map(|n| {
            node.store
                .pins()
                .pin([n as u8; 32], &keys, node.store.pin_key_limit())
                .unwrap()
        })
        .collect();
    assert_eq!(node.active_acquisition_pins().len(), MAX_ACQUISITIONS);
    assert!(node.store.pins().contains(object.key));
    let chain = node.chain.clone();
    let profile = node.profile.clone();
    drop(node);
    let store = Store::open(
        &dir.path().join("pool"),
        profile.pool_id,
        StorageLimits {
            objects: 2,
            ..StorageLimits::default()
        },
    )
    .unwrap();
    let mut node = Node::start(chain, profile, store, Limits::default(), synchronized()).unwrap();
    assert!(node.tasks.is_empty());
    assert!(node.active_acquisition_pins().is_empty());
    assert!(!node.store.pins().contains(object.key));
    assert_eq!(node.store.read(object.key).unwrap(), object.bytes);
    drop(pins);

    let turn = node.take_turn([99; 32]).unwrap().unwrap();
    let (turn, outcome) = turn.run();
    node.finish_turn(turn, outcome).unwrap();
    let pins = node.active_acquisition_pins();
    assert_eq!(pins, vec![[99; 32]]);
    let owner = node.tasks[&[99; 32]].owner.clone();
    let keys = BTreeSet::from([
        Key::new(Kind::Core, [100; 32]),
        Key::new(Kind::Core, [101; 32]),
    ]);
    assert!(node
        .install_acquisition_pins([100; 32], &keys, false, false)
        .is_err());
    assert_eq!(node.active_acquisition_pins(), pins);
    assert!(Arc::ptr_eq(&owner, &node.tasks[&[99; 32]].owner));
}

#[test]
fn expiry_and_native_rebase_clear_missing_key_waits() {
    let (mut node, _signer, _payments, _dir) = setup();
    let (expired, retained) = ([41; 32], [42; 32]);
    for tip in [expired, retained] {
        let key = Key::new(Kind::Core, tip);
        let (turn, outcome) = node.take_turn(tip).unwrap().unwrap().run();
        assert!(matches!(
            node.finish_turn(turn, outcome).unwrap(),
            EvaluationProgress::Missing(missing) if missing == key
        ));
        assert_eq!(node.waiting_keys[&key], BTreeSet::from([tip]));
    }
    node.assert_waiting_index_consistent();

    node.tasks.get_mut(&expired).unwrap().deadline = 0;
    node.release_abandoned();
    assert!(!node.tasks.contains_key(&expired));
    assert_eq!(
        node.waiting_keys,
        BTreeMap::from([(
            Key::new(Kind::Core, retained),
            BTreeSet::from([retained])
        )])
    );
    node.assert_waiting_index_consistent();

    let block = native_block(&node, &node.chain.head_header().unwrap(), 7123);
    node.chain
        .process_block(block, grin_chain::Options::MINE)
        .unwrap();
    node.ensure_view().unwrap();
    assert!(node.tasks[&retained].waiting.is_none());
    assert!(node.waiting_keys.is_empty());
    node.assert_waiting_index_consistent();
}

#[test]
fn native_refresh_releases_expired_or_incompatible_waiting_acquisitions() {
    for reorganize in [false, true] {
        let (mut source, signer, payments, dir) = setup();
        let original = source.chain.head_header().unwrap();
        let block = native_block(&source, &original, 7123);
        source
            .chain
            .process_block(block, grin_chain::Options::MINE)
            .unwrap();
        let tip = share(&mut source, &signer, &payments).0;
        let store = Store::open(
            &dir.path().join("target"),
            source.profile.pool_id,
            StorageLimits::default(),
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
        let key = Key::new(Kind::Core, tip);
        target
            .store
            .stage(&[Object::new(key, source.store.read(key).unwrap()).unwrap()])
            .unwrap();
        let turn = target.take_turn(tip).unwrap().unwrap();
        let (turn, outcome) = turn.run();
        assert!(matches!(
            target.finish_turn(turn, outcome).unwrap(),
            EvaluationProgress::Missing(_)
        ));
        if reorganize {
            reorg(&source, &original);
        } else {
            for child in 7124..7127 {
                let block = native_block(&source, &source.chain.head_header().unwrap(), child);
                source
                    .chain
                    .process_block(block, grin_chain::Options::MINE)
                    .unwrap();
            }
        }
        target.ensure_view().unwrap();
        assert!(target.tasks.is_empty());
        assert!(target.active_acquisition_pins().is_empty());
        assert!(target.store.read(Key::new(Kind::Core, tip)).is_ok());
    }
}

#[test]
fn selected_only_relay_survives_collection_and_serves_a_cold_restart() {
    let (mut source, signer, payments, dir) = setup();
    let tip = share(&mut source, &signer, &payments).0;
    let open = |name: &str| {
        Node::start(
            source.chain.clone(),
            source.profile.clone(),
            Store::open(
                &dir.path().join(name),
                source.profile.pool_id,
                StorageLimits::default(),
            )
            .unwrap(),
            Limits::default(),
            synchronized(),
        )
        .unwrap()
    };
    let mut relay = open("selected-relay");
    acquire(&source, &mut relay, tip);
    let required = relay.evaluate_cached(tip).unwrap().0.required;
    let inventory = required
        .iter()
        .find(|key| key.kind == Kind::Inventory)
        .copied()
        .unwrap();
    let catalogue: Inventory = decode(&relay.store.read(inventory).unwrap()).unwrap();
    let coupons: BTreeSet<_> = catalogue.page_keys().collect();
    assert!(
        coupons.iter().any(|key| !required.contains(key)),
        "closure must actually be selected-only"
    );
    let chain = relay.chain.clone();
    let profile = relay.profile.clone();
    let path = relay.store.path().to_owned();
    drop(relay);
    let mut relay = Node::start(
        chain,
        profile.clone(),
        Store::open(&path, profile.pool_id, StorageLimits::default()).unwrap(),
        Limits::default(),
        synchronized(),
    )
    .unwrap();
    recover(&mut relay);
    let keep = relay.collection_keep().unwrap();
    for _ in 0..8 {
        relay
            .store
            .collect(&keep, crate::unix_now_i64() + 1)
            .unwrap();
    }
    for key in &coupons {
        assert!(
            relay.store.read(*key).is_ok(),
            "relay lost catalogue evidence {key}"
        );
    }
    let mut cold = open("selected-cold");
    acquire(&relay, &mut cold, tip);
    assert!(cold.knows_head(tip));
}

#[test]
fn dormant_expiry_is_strict_and_independent_of_background_recovery() {
    let (mut node, _dir, incumbent, expired, equal) = expiry_metadata_fixture();
    node.native_sync.update(grin_chain::SyncStatus::Initial);
    assert!(
        node.view().is_ok(),
        "sync guard is independent of readable head"
    );
    assert_eq!(node.expire_dormant_heads().unwrap(), 0);
    node.native_sync.reset();
    node.recovery.extend([(expired, expired), (equal, equal)]);
    assert_eq!(node.expire_dormant_heads().unwrap(), 1);
    assert_eq!(node.recovery, VecDeque::from([(equal, equal)]));
    let heads: BTreeSet<_> = node
        .store
        .heads()
        .unwrap()
        .iter()
        .map(|head| head.tip)
        .collect();
    assert_eq!(heads, BTreeSet::from([incumbent, equal]));
    assert!(!node.validated.contains(&expired));
}

#[test]
fn dormant_expiry_preserves_active_tasks_and_running_validation() {
    let (mut node, _dir, _incumbent, expired, _equal) = expiry_metadata_fixture();
    // Clear only the notification cache so a real acquisition turn can own the
    // synthetic head. Expiry must respect its actual task/running lifecycle.
    node.validated.remove(&expired);
    let turn = node.take_turn(expired).unwrap().unwrap();
    assert_eq!(node.expire_dormant_heads().unwrap(), 0);
    let (turn, result) = turn.run();
    node.finish_turn(turn, result).unwrap();
    assert!(node.tasks.contains_key(&expired));
    assert_eq!(node.expire_dormant_heads().unwrap(), 0);
    node.tasks.get_mut(&expired).unwrap().deadline = 0;
    node.release_abandoned();
    assert_eq!(node.expire_dormant_heads().unwrap(), 1);
}

#[test]
fn native_refresh_preserves_selection_on_failure_and_repairs_a_late_publication() {
    let (mut node, signer, payments, _dir) = setup_with_difficulty(Some(10_240));
    let (tip, _) = share(&mut node, &signer, &payments);
    let previous = node.revision().unwrap();
    let publication = node.published.read().unwrap().clone();
    let block = native_block(&node, &node.chain.head_header().unwrap(), 401_207);
    node.chain
        .process_block(block, grin_chain::Options::MINE)
        .unwrap();

    node.native_sync.update(grin_chain::SyncStatus::Initial);
    assert!(matches!(
        node.ensure_view(),
        Err(Error::NativeUnavailable(_))
    ));
    assert_eq!(node.revision().unwrap(), previous);
    assert_eq!(node.best, Some(tip));
    assert!(node.verified_facts(&previous.anchor).is_some());
    assert!(node.recovery.is_empty());
    assert!(node.published.read().unwrap().selects(&previous));

    node.native_sync.reset();
    node.ensure_view().unwrap();
    let current = node.revision().unwrap();
    assert_eq!(current.anchor, node.view().unwrap().head);
    assert_eq!(current.tip, None);

    // Simulate a commit whose publication did not complete. View checking
    // must retry it even though LMDB already names the current Grin anchor.
    *node.published.write().unwrap() = publication;
    node.ensure_view().unwrap();
    {
        let published = node.published.read().unwrap();
        assert_eq!(published.revision.as_ref(), Some(&current));
        assert!(published.recovering);
        assert!(published.heads.is_empty());
    }
    recover(&mut node);
    assert_eq!(node.parent().unwrap(), Parent::Receipt(tip));
    assert!(node
        .published
        .read()
        .unwrap()
        .selects(&node.revision().unwrap()));
}

#[test]
fn incumbent_first_refresh_then_expires_dormant_roots() {
    let (mut left, signer, payments, dir) = setup();
    let open = |name: &str| {
        Node::start(
            left.chain.clone(),
            left.profile.clone(),
            Store::open(
                &dir.path().join(name),
                left.profile.pool_id,
                StorageLimits::default(),
            )
            .unwrap(),
            Limits::default(),
            synchronized(),
        )
        .unwrap()
    };
    let mut right = open("incumbent-right");
    let mut target = open("incumbent-target");
    let stamp = left.chain.genesis().timestamp.timestamp() + 60;
    let a = share_at(&mut left, &signer, &payments, Some(stamp)).0;
    let b = share_at(&mut right, &signer, &payments, Some(stamp + 10)).0;
    acquire(&left, &mut target, a);
    acquire(&right, &mut target, b);
    let selected = target.store.revision().unwrap().unwrap().tip.unwrap();
    let dormant = if selected == a { b } else { a };
    let lifetime = target.profile.lifetime();
    for round in 1..=lifetime {
        let before = target.store.revision().unwrap().unwrap().tip.unwrap();
        let block = native_block(
            &left,
            &left.chain.head_header().unwrap(),
            80000 + round as u32,
        );
        left.chain
            .process_block(block, grin_chain::Options::MINE)
            .unwrap();
        target.ensure_view().unwrap();
        assert!(target
            .store
            .heads()
            .unwrap()
            .iter()
            .any(|head| head.tip == dormant));
        assert_eq!(target.recovery.front(), Some(&(before, before)));
        assert_eq!(target.store.recovery_tip().unwrap(), Some(before));
        recover(&mut target);
        assert!(target.recovery.is_empty());
        assert_eq!(target.best, Some(before));
        assert_eq!(target.store.recovery_tip().unwrap(), None);
        let retained = target
            .store
            .heads()
            .unwrap()
            .iter()
            .any(|head| head.tip == dormant);
        assert_eq!(retained, round < lifetime, "strict finance expiry boundary");
        if round < lifetime {
            assert!(target.knows_retained_head(dormant));
            assert!(target.published.read().unwrap().heads.contains(&dormant));
            let source = if selected == a { &mut left } else { &mut right };
            let tip = share_at(source, &signer, &payments, Some(stamp + 60 * round as i64)).0;
            acquire(source, &mut target, tip);
        }
    }
    assert!(!target.knows_retained_head(dormant));
}

#[test]
fn restarting_with_a_missing_head_recovers_and_compares_complete_alternatives() {
    let (mut left, signer, payments, dir) = setup();
    let path = dir.path().join("incomplete-restart");
    let chain = left.chain.clone();
    let profile = left.profile.clone();
    let open = |path: &std::path::Path| {
        Node::start(
            chain.clone(),
            profile.clone(),
            Store::open(path, profile.pool_id, StorageLimits::default()).unwrap(),
            Limits::default(),
            synchronized(),
        )
        .unwrap()
    };
    let mut right = open(&dir.path().join("other-source"));
    let mut target = open(&path);
    let stamp = left.chain.genesis().timestamp.timestamp() + 60;
    let a = share_at(&mut left, &signer, &payments, Some(stamp)).0;
    let b = share_at(&mut right, &signer, &payments, Some(stamp + 10)).0;
    acquire(&left, &mut target, a);
    acquire(&right, &mut target, b);
    let missing = [255; 32];
    let revision = target.revision().unwrap();
    // Simulate an incomplete stored head. Both alternatives are real shares
    // and must pass the usual checks after reopening the store.
    target
        .store
        .promote_replacing(
            &revision,
            &Evaluation {
                tip: missing,
                anchor: revision.anchor.clone(),
                primary: BTreeSet::from([missing]),
                required: BTreeSet::new(),
            },
            true,
            None,
        )
        .unwrap();
    drop(target);

    let target = open(&path);
    assert_eq!(target.recovery.front(), Some(&(missing, missing)));
    assert_eq!(target.revision().unwrap().tip, None);
    assert!(target.published.read().unwrap().recovering);
    assert_ne!(target.store.heads().unwrap()[0].tip, missing);
    drop(target);

    let mut target = open(&path);
    assert_eq!(target.recovery.front(), Some(&(missing, missing)));
    assert_eq!(target.revision().unwrap().tip, None);
    assert!(target.parent().is_err());
    recover(&mut target);

    let Parent::Receipt(selected) = target.parent().unwrap() else {
        panic!("a complete retained branch should restore mining");
    };
    assert!([a, b].contains(&selected));
    assert_eq!(target.validated, BTreeSet::from([a, b]));
    assert_eq!(target.recovery, VecDeque::from([(missing, missing)]));
    assert_eq!(
        target.waiting_for(missing).unwrap(),
        Some(Key::new(Kind::Core, missing))
    );
}

#[test]
fn dormant_native_fork_expires_after_incumbent_recovers_its_ancestor() {
    let (mut left, signer, payments, dir) = setup();
    let open = |name: &str| {
        Node::start(
            left.chain.clone(),
            left.profile.clone(),
            Store::open(
                &dir.path().join(name),
                left.profile.pool_id,
                StorageLimits::default(),
            )
            .unwrap(),
            Limits::default(),
            synchronized(),
        )
        .unwrap()
    };
    let mut right = open("fork-expiry-right");
    let mut target = open("fork-expiry-target");
    let fork_parent = left.chain.head_header().unwrap();
    let stamp = fork_parent.timestamp.timestamp();
    let ancestor = share_at(&mut left, &signer, &payments, Some(stamp + 60)).0;
    acquire(&left, &mut right, ancestor);
    acquire(&left, &mut target, ancestor);
    let block = native_block(&left, &fork_parent, 94001);
    left.chain
        .process_block(block, grin_chain::Options::MINE)
        .unwrap();
    let fork_anchor = left.view().unwrap().head;
    let a = share_at(&mut left, &signer, &payments, Some(stamp + 120)).0;
    let b = share_at(&mut right, &signer, &payments, Some(stamp + 130)).0;
    // The native extension fences target's old selection. Service its retained
    // ancestor first, as the daemon does, before asking for unrelated peer work.
    recover(&mut target);
    assert_eq!(target.best, Some(ancestor));
    acquire(&left, &mut target, a);
    acquire(&right, &mut target, b);
    let selected = target.best.unwrap();
    let dormant = if selected == a { b } else { a };
    reorg(&target, &fork_parent);
    recover(&mut target);
    assert_eq!(target.best, Some(ancestor));
    assert!(target.recovery.is_empty());
    assert!(target
        .store
        .heads()
        .unwrap()
        .iter()
        .any(|h| h.tip == dormant));
    assert!(matches!(
        target.view().unwrap().anchor(&fork_anchor),
        Err(Error::View)
    ));

    // Keep extending a valid incumbent while the old fork ages out. Its stored
    // evaluation height remains an age bound despite the noncanonical hash.
    while target
        .profile
        .finance_low(target.view().unwrap().head.height)
        <= fork_anchor.height
    {
        let height = target.view().unwrap().head.height;
        share_at(
            &mut target,
            &signer,
            &payments,
            Some(stamp + 60 * height as i64 + 30),
        );
        let block = native_block(
            &target,
            &target.chain.head_header().unwrap(),
            94010 + height as u32,
        );
        target
            .chain
            .process_block(block, grin_chain::Options::MINE)
            .unwrap();
        recover(&mut target);
    }
    assert!(!target
        .store
        .heads()
        .unwrap()
        .iter()
        .any(|h| h.tip == dormant));
    let selected = target.best.unwrap();
    let required = target.evaluate_cached(selected).unwrap().0.required;
    // Retirement releases an owner; it does not remove shared ancestry or the
    // wallet's independent catalogue working set during physical collection.
    for _ in 0..20 {
        target
            .collect_turn(crate::unix_now_i64() + 1, &|_| false)
            .unwrap();
    }
    for key in required {
        target.store.read(key).unwrap();
    }
    let registration: WalletCatalogue =
        decode(&target.store.wallet_catalogue().unwrap().unwrap()).unwrap();
    let inventory: Inventory = decode(
        &target
            .store
            .read(Key::new(Kind::Inventory, registration.inventory))
            .unwrap(),
    )
    .unwrap();
    for key in inventory.page_keys() {
        target.store.read(key).unwrap();
    }
    prepare_template(&mut target, &signer, &payments, Transaction::empty()).unwrap();
}

#[test]
fn startup_rejects_finance_history_beyond_native_snapshot_replay() {
    let (node, _, _, dir) = setup();
    global::set_local_chain_type(ChainTypes::UserTesting);
    let mut profile = node.profile.clone();
    profile.network = ChainTypes::UserTesting;
    profile.extend_finance_fixture(12);
    assert!(profile.required_native_history() <= u64::from(global::cut_through_horizon()));
    assert!(profile.required_native_history() > u64::from(global::state_sync_threshold()));
    let store = Store::open(
        &dir.path().join("unsafe-finance"),
        profile.pool_id,
        StorageLimits::default(),
    )
    .unwrap();
    assert!(matches!(
        Node::start(node.chain.clone(), profile, store, Limits::default(), synchronized()),
        Err(Error::NativeUnavailable(message)) if message.contains("fresh-sync history")
    ));
}
