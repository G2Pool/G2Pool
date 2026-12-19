use super::*;

#[test]
fn shorter_heavier_reorg_retires_displaced_root_after_restart_and_allows_new_work() {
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

    let chain = node.chain.clone();
    let profile = node.profile.clone();
    let path = node.store.path().to_owned();
    drop(node);
    let store = Store::open(&path, profile.pool_id, StorageLimits::default()).unwrap();
    let mut node = Node::start(chain, profile, store, Limits::default(), synchronized()).unwrap();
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
    let shares = 3 * window;
    let growth = 3 * window;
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
                if !advanced && key != Key::new(Kind::Core, tip) {
                    for child in 300..305 {
                        let parent = source.chain.head_header().unwrap();
                        let block = native_block(&source, &parent, child);
                        source
                            .chain
                            .process_block(block, grin_chain::Options::MINE)
                            .unwrap();
                    }
                    target.ensure_view().unwrap();
                    assert!(target.active_acquisition_pins().contains(&tip));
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
    let warm_branch = warm.1.branch().unwrap();
    let source_cold = source.evaluate_cached(tip).unwrap();
    let source_branch = source_cold.1.branch().unwrap();
    assert_eq!(warm_branch.boundary, source_branch.boundary);
    assert_eq!(
        warm_branch
            .recent(window, low)
            .map(|entry| (entry.id, entry.height, entry.difficulty, entry.class))
            .collect::<Vec<_>>(),
        source_branch
            .recent(window, low)
            .map(|entry| (entry.id, entry.height, entry.difficulty, entry.class))
            .collect::<Vec<_>>()
    );
    assert_eq!(
        warm_branch.anchored_work(low),
        source_branch.anchored_work(low)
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
    assert!(matches!(source.parent().unwrap(), Parent::Receipt(_)));
    let child = share(&mut source, &signer, &payments).0;
    assert_ne!(child, tip);
    let child_core = Key::new(Kind::Core, child);
    let mut core_ready = false;
    let inflight = loop {
        let turn = target.take_turn(child).unwrap().unwrap();
        let (turn, outcome) = turn.run();
        match target.finish_turn(turn, outcome).unwrap() {
            EvaluationProgress::Missing(key) => {
                if key != child_core {
                    core_ready = true;
                }
                fetch_missing(&source, &mut target, child, key);
            }
            EvaluationProgress::Pending => {}
            EvaluationProgress::Known | EvaluationProgress::Ready(_) => {
                panic!("child was published before the reorg")
            }
        }
        if core_ready {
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
    assert!(!target.active_acquisition_pins().contains(&child));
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
    let (behind, _behind_dir) = test_node(None);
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
fn recovery_yields_at_budget_without_blocking_peer_turns() {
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
    assert!(node.acquisition_heads().unwrap().contains(&larger));
    assert!(node.active_acquisition_pins().contains(&larger));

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

/// Metadata-only fixture for the expiry predicate, not fake validation success.
/// Empty closures isolate age/selection/ownership guards; real tip validity and
/// the evaluation-anchor upper bound are exercised by integration tests.
fn expiry_metadata_fixture() -> (Node, tempfile::TempDir, Id, Id, Id) {
    let (mut node, dir) = test_node(None);
    let old = node.view().unwrap().head;
    let block = native_block(&node, &node.chain.head_header().unwrap(), 70001);
    node.chain
        .process_block(block, grin_chain::Options::MINE)
        .unwrap();
    let boundary = node.view().unwrap().head;
    for n in 0..2 {
        let block = native_block(&node, &node.chain.head_header().unwrap(), 70002 + n);
        node.chain
            .process_block(block, grin_chain::Options::MINE)
            .unwrap();
    }
    node.ensure_view().unwrap();
    let current = node.view().unwrap().head;
    assert_eq!(node.profile.finance_low(current.height), boundary.height);
    // A plain metadata store has no attached native candidate reconstruction;
    // the Node still uses the real chain for canonical age classification.
    node.store = Store::open(
        &dir.path().join("expiry-metadata"),
        node.profile.pool_id,
        StorageLimits::default(),
    )
    .unwrap();
    let incumbent = [200; 32];
    let expired = [201; 32];
    let equal = [202; 32];
    // Publish synthetic metadata at authentic canonical native anchors.
    for (tip, anchor, choose) in [
        (expired, old, false),
        (equal, boundary, false),
        (incumbent, current, true),
    ] {
        let expected = node.store.fence(&anchor).unwrap();
        node.store
            .promote_replacing(
                &expected,
                &crate::consensus::Evaluation {
                    tip,
                    anchor,
                    primary: BTreeSet::from([tip]),
                    required: BTreeSet::new(),
                },
                choose,
                None,
            )
            .unwrap();
    }
    node.best = Some(incumbent);
    node.validated.extend([incumbent, expired, equal]);
    (node, dir, incumbent, expired, equal)
}

#[test]
fn dormant_expiry_is_strict_and_preserves_active_tasks_and_running_validation() {
    let (mut node, _dir, incumbent, expired, equal) = expiry_metadata_fixture();
    node.native_sync.update(grin_chain::SyncStatus::Initial);
    assert!(
        node.view().is_ok(),
        "sync guard is independent of readable head"
    );
    assert_eq!(node.expire_dormant_heads().unwrap(), 0);
    node.native_sync.reset();

    // Clear only the notification cache so a real acquisition turn can own the
    // synthetic head. Expiry must respect its actual task/running lifecycle.
    node.validated.remove(&expired);
    let turn = node.take_turn(expired).unwrap().unwrap();
    assert!(node.active_acquisition_pins().contains(&expired));
    assert_eq!(node.expire_dormant_heads().unwrap(), 0);
    let (turn, result) = turn.run();
    node.finish_turn(turn, result).unwrap();
    assert!(node.active_acquisition_pins().contains(&expired));
    assert_eq!(node.expire_dormant_heads().unwrap(), 0);
    assert!(node
        .store
        .heads()
        .unwrap()
        .iter()
        .any(|head| head.tip == expired));

    node.recovery.extend([(expired, expired), (equal, equal)]);
    node.expire_acquisition_for_test(expired);
    node.release_abandoned();
    node.collect_turn(crate::unix_now_i64() + 1, &|_| false)
        .unwrap();
    let heads: BTreeSet<_> = node
        .store
        .heads()
        .unwrap()
        .iter()
        .map(|head| head.tip)
        .collect();
    assert_eq!(heads, BTreeSet::from([incumbent, equal]));
    assert!(matches!(
        node.prepare_peer_turn(expired).unwrap(),
        PeerTurn::Fetch(key) if key == Key::new(Kind::Core, expired)
    ));
    let recovery = node
        .prepare_recovery()
        .unwrap()
        .expect("an unrelated dormant branch stays queued for recovery");
    assert!(node.active_acquisition_pins().contains(&equal));
    assert!(!node.active_acquisition_pins().contains(&expired));
    node.finish_recovery(recovery.run()).unwrap();
    assert!(node.prepare_recovery().unwrap().is_none());
}
