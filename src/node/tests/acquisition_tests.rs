use super::*;

#[test]
fn authenticated_acquisition_completes_offline_after_last_dependency_arrives() {
    let (mut source, signer, wallet, dir) = setup_with_difficulty(Some(10_240));
    let mut template =
        prepare_template(&mut source, &signer, &wallet, Transaction::empty()).unwrap();
    let (tip, mut objects) = mine_losing_template(&mut template);
    let finder_key = Key::new(Kind::Finder, template.job.finder_reward);
    let append_key = Key::new(Kind::RewardAppend, template.job.reward_append);
    let finder_index = objects
        .iter()
        .position(|object| object.key == finder_key)
        .unwrap();
    let finder = objects.swap_remove(finder_index);
    let append_index = objects
        .iter()
        .position(|object| object.key == append_key)
        .unwrap();
    let append = objects.swap_remove(append_index);
    let supplied = objects.iter().map(|object| object.key).collect();
    objects.extend(
        source
            .store
            .semantic_keys(&template.pins())
            .unwrap()
            .difference(&supplied)
            .filter(|key| **key != finder_key && **key != append_key)
            .map(|key| Object::new(*key, source.store.read(*key).unwrap()).unwrap()),
    );

    let store = Store::open(
        &dir.path().join("offline-acquisition"),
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
    assert!(
        matches!(target.prepare_peer_turn(tip).unwrap(), PeerTurn::Fetch(key)
        if key == Key::new(Kind::Core, tip))
    );
    for batch in objects.chunks(crate::network::REQUEST_KEYS) {
        let staged = target
            .prepare_staging(batch.to_vec(), crate::node::StageOrigin::Local)
            .unwrap()
            .unwrap()
            .run()
            .unwrap();
        target.finish_stage(staged).unwrap();
    }
    assert!(target.prepare_acquisition_continuation().unwrap().is_none());

    let PeerTurn::Validate(turn) = target.prepare_peer_turn(tip).unwrap() else {
        panic!("local core must start validation");
    };
    let (turn, outcome) = (*turn).run();
    let first_missing = match target.finish_turn(turn, outcome).unwrap() {
        EvaluationProgress::Missing(key) if key == finder.key || key == append.key => key,
        _ => panic!("expected withheld dependency"),
    };
    let (first_dep, second_dep) = if first_missing == finder.key {
        (finder, append)
    } else {
        (append, finder)
    };
    assert!(target.published.read().unwrap().heads.is_empty());
    assert!(
        matches!(target.prepare_peer_turn(tip).unwrap(), PeerTurn::Fetch(key)
        if key == first_dep.key)
    );
    assert!(target.prepare_acquisition_continuation().unwrap().is_none());

    let request = target
        .reserve_download(
            tip,
            "127.0.0.1:3417".parse().unwrap(),
            vec![first_dep.key],
            &crate::network::download::Cooldowns::default(),
        )
        .unwrap()
        .unwrap();
    let staged = target
        .prepare_staging(vec![first_dep], crate::node::StageOrigin::Local)
        .unwrap()
        .unwrap()
        .run()
        .unwrap();
    target.check_download(tip, &request).unwrap();
    // Idle-waiting dependency arrival wakes the task via wake_waiting_keys.
    assert!(target.indexed_dependency(tip).is_some());
    target.finish_stage(staged).unwrap();
    assert!(target.indexed_dependency(tip).is_none());
    drop(request);

    // Dependency arriving while validation runs off-lock reconciles to Pending.
    let turn = target.prepare_acquisition_continuation().unwrap().unwrap();
    let staged = target
        .prepare_staging(vec![second_dep.clone()], crate::node::StageOrigin::Local)
        .unwrap()
        .unwrap()
        .run()
        .unwrap();
    target.finish_stage(staged).unwrap();
    let (turn, outcome) = turn.run();
    assert!(matches!(
        outcome,
        Ok(EvaluationProgress::Missing(key)) if key == second_dep.key
    ));
    assert!(matches!(
        target.finish_turn(turn, outcome).unwrap(),
        EvaluationProgress::Pending
    ));
    assert!(target.indexed_dependency(tip).is_none());

    let first_slot = target.peer_work.acquire().unwrap();
    let second_slot = target.peer_work.acquire().unwrap();
    assert!(target.prepare_acquisition_continuation().unwrap().is_none());
    drop(second_slot);

    for _ in 0..8 {
        let turn = target.prepare_acquisition_continuation().unwrap().unwrap();
        assert!(target.peer_work.acquire().is_none());
        assert!(target.start_turn(tip, false, None).unwrap().is_none());
        let (turn, outcome) = turn.run();
        match target.finish_turn(turn, outcome).unwrap() {
            EvaluationProgress::Ready(_) => break,
            EvaluationProgress::Pending => {}
            EvaluationProgress::Known => panic!("tip was validated by another turn"),
            EvaluationProgress::Missing(key) => panic!("missing {key}"),
        }
    }
    assert_eq!(target.parent().unwrap(), Parent::Receipt(tip));
    assert_eq!(target.published.read().unwrap().heads, vec![tip]);
    assert!(matches!(
        target.prepare_peer_turn(tip).unwrap(),
        PeerTurn::Idle
    ));
    assert!(!target.acquisition_heads().contains(&tip));
    assert!(target.peer_work.acquire().is_some());
    drop(first_slot);
}

fn donor_share() -> (
    Node,
    Signer,
    crate::wallet::payments::Payments<crate::wallet::payments::tests::Offline>,
    tempfile::TempDir,
    Id,
    Key,
) {
    let (mut source, signer, payments, dir) = setup();
    let tip = share(&mut source, &signer, &payments).0;
    let key = Key::new(Kind::Core, tip);
    (source, signer, payments, dir, tip, key)
}

#[test]
fn fresh_hints_evict_lower_ranked_tasks_before_authenticated_acquisitions() {
    let (source, _signer, _payments, _donor_dir, tip, key) = donor_share();
    // Fresh hints evict lower-ranked idle tasks before an authenticated cold join.
    let dir = tempfile::tempdir().unwrap();
    let mut target = Node::start(
        source.chain.clone(),
        source.profile.clone(),
        Store::open(
            &dir.path().join("cold-join-priority"),
            source.profile.pool_id,
            StorageLimits::default(),
        )
        .unwrap(),
        Limits::default(),
        synchronized(),
    )
    .unwrap();
    let core = Object::new(key, source.store.read(key).unwrap()).unwrap();
    target.store.stage_checked(&[core]).unwrap();
    let (turn, outcome) = target.start_turn(tip, false, None).unwrap().unwrap().run();
    let EvaluationProgress::Missing(inventory) = target.finish_turn(turn, outcome).unwrap() else {
        panic!("the cold join needs the inventory");
    };
    assert_eq!(inventory.kind, Kind::Inventory);

    let (_, download) = target
        .request_missing(
            tip,
            "192.0.2.1:3417".parse().unwrap(),
            inventory,
            &crate::network::download::Cooldowns::default(),
        )
        .unwrap()
        .unwrap();
    target.check_download(tip, &download).unwrap();
    let finish_missing = |target: &mut Node, fresh| {
        let (turn, outcome) = target
            .start_turn(fresh, false, None)
            .unwrap()
            .unwrap()
            .run();
        assert!(matches!(
            target.finish_turn(turn, outcome).unwrap(),
            EvaluationProgress::Missing(key) if key == Key::new(Kind::Core, fresh)
        ));
    };
    let ordinary_slots = crate::storage::MAX_ACQUISITIONS;
    for id in 1..ordinary_slots {
        finish_missing(&mut target, [id as u8; 32]);
    }
    assert_eq!(target.acquisition_heads().len(), ordinary_slots);

    finish_missing(&mut target, [99; 32]);
    assert_eq!(target.acquisition_heads().len(), ordinary_slots);
    assert!(target.active_acquisition_pins().contains(&tip));
    target.check_download(tip, &download).unwrap();

    assert!(!target.active_acquisition_pins().contains(&[1; 32]));
    finish_missing(&mut target, [100; 32]);
    assert!(target.active_acquisition_pins().contains(&tip));
    assert!(!target.active_acquisition_pins().contains(&[2; 32]));

    target.expire_acquisition_for_test(tip);
    finish_missing(&mut target, [101; 32]);
    assert_eq!(target.acquisition_heads().len(), ordinary_slots);
    assert!(!target.active_acquisition_pins().contains(&tip));
    assert!(matches!(
        target.check_download(tip, &download),
        Err(Error::Cancelled)
    ));
    drop(download);
}

#[test]
fn expired_download_cannot_restart_or_attach_to_a_replaced_acquisition() {
    let (source, _signer, _payments, _donor_dir, tip, key) = donor_share();
    // An expired download cannot restart or attach to a replaced acquisition.
    let dir = tempfile::tempdir().unwrap();
    let mut target = Node::start(
        source.chain.clone(),
        source.profile.clone(),
        Store::open(
            &dir.path().join("late-download"),
            source.profile.pool_id,
            StorageLimits::default(),
        )
        .unwrap(),
        Limits::default(),
        synchronized(),
    )
    .unwrap();
    let (turn, outcome) = target.start_turn(tip, false, None).unwrap().unwrap().run();
    assert!(matches!(
        target.finish_turn(turn, outcome).unwrap(),
        EvaluationProgress::Missing(missing) if missing == key
    ));
    let address = "127.0.0.1:3417".parse().unwrap();
    let (_, request) = target
        .request_missing(
            tip,
            address,
            key,
            &crate::network::download::Cooldowns::default(),
        )
        .unwrap()
        .unwrap();
    target
        .store
        .stage_checked(&[Object::new(key, source.store.read(key).unwrap()).unwrap()])
        .unwrap();
    let resumed = target.start_turn(tip, false, None).unwrap().unwrap();
    let alternate = "127.0.0.2:3417".parse().unwrap();
    assert!(target
        .request_missing(
            tip,
            alternate,
            key,
            &crate::network::download::Cooldowns::default()
        )
        .unwrap()
        .is_none());
    target.check_download(tip, &request).unwrap();
    let (resumed, outcome) = resumed.run();
    assert!(matches!(
        target.finish_turn(resumed, outcome).unwrap(),
        EvaluationProgress::Missing(key) if key.kind == Kind::Inventory
    ));
    target.expire_acquisition_for_test(tip);
    target.release_abandoned();
    let required = source.evaluate_cached(tip).unwrap().0.required;
    let material: Vec<_> = source
        .store
        .semantic_keys(&required)
        .unwrap()
        .into_iter()
        .map(|key| Object::new(key, source.store.read(key).unwrap()).unwrap())
        .collect();
    target.store.stage_checked(&material).unwrap();
    let replacement = target.start_turn(tip, false, None).unwrap().unwrap();
    let missing = Key::new(Kind::Inventory, [42; 32]);
    assert!(matches!(
        target.check_download(tip, &request),
        Err(Error::Cancelled)
    ));
    drop(replacement);
    target.release_abandoned();
    assert!(target.active_acquisition_pins().is_empty());
    drop(request);
    acquire(&source, &mut target, tip);
    assert!(target.published.read().unwrap().heads.contains(&tip));
    assert!(matches!(
        target.reserve_download(
            tip,
            address,
            vec![missing],
            &crate::network::download::Cooldowns::default()
        ),
        Err(Error::Cancelled)
    ));
    assert!(target.active_acquisition_pins().is_empty());
    assert!(target.acquisition_heads().is_empty());
}

#[test]
fn stalled_headers_cannot_fence_local_accounting_or_recovery() {
    use crate::storage::MAX_ACQUISITIONS;
    let (mut node, signer, payments, _dir) = setup();
    let template =
        crate::mining::submission::tests::winning_template(&mut node, &signer, &payments);
    let mut probe = prepare_template(&mut node, &signer, &payments, Transaction::empty()).unwrap();
    let mut stalled = Vec::new();
    for n in 1..=MAX_ACQUISITIONS {
        rebind_template(&node, &signer, &mut probe, |template| {
            template.job.parent = Parent::Receipt([n as u8; 32]);
        });
        let (tip, objects) = mine_template(&mut probe);
        let core = objects
            .into_iter()
            .find(|obj| obj.key.kind == Kind::Core)
            .unwrap();
        let checked = node
            .prepare_staging(vec![core], crate::node::StageOrigin::Local)
            .unwrap()
            .unwrap()
            .run()
            .unwrap();
        node.finish_stage(checked).unwrap();
        let turn = node.start_turn(tip, false, None).unwrap().unwrap();
        let (turn, outcome) = turn.run();
        assert!(matches!(
            node.finish_turn(turn, outcome).unwrap(),
            EvaluationProgress::Missing(_)
        ));
        let missing = node.indexed_dependency(tip).unwrap();
        assert_eq!(missing, Key::new(Kind::Core, [n as u8; 32]));
        stalled.push(tip);
    }
    let address = "127.0.0.1:3417".parse().unwrap();
    let request = node
        .reserve_download(
            stalled[0],
            address,
            vec![Key::new(Kind::Core, [1; 32])],
            &crate::network::download::Cooldowns::default(),
        )
        .unwrap()
        .unwrap();
    // All slots are held by authenticated headers. Local accounting can
    // evict the oldest idle acquisition.
    assert_eq!(node.active_acquisition_pins().len(), MAX_ACQUISITIONS);
    node.check_download(stalled[0], &request).unwrap();

    let _first = node.peer_work.acquire().unwrap();
    let _second = node.peer_work.acquire().unwrap();
    let solutions = node.store.clone();
    let chain = node.chain.clone();
    let node = Arc::new(std::sync::Mutex::new(node));
    let result = solutions
        .submit(
            &chain,
            &node,
            &template,
            template.block.header.pow.nonce,
            template.block.header.pow.proof.clone(),
        )
        .unwrap();
    assert!(result.native_accepted && result.pool_accepted);
    let mut node = node.lock().unwrap();
    assert!(matches!(
        node.check_download(stalled[0], &request),
        Err(Error::Cancelled)
    ));
    drop(request);
    let block = native_block(&node, &node.chain.head_header().unwrap(), 555555);
    node.chain
        .process_block(block, grin_chain::Options::MINE)
        .unwrap();
    let previous = node.revision().unwrap();
    let turn = node.prepare_pending_head().unwrap().unwrap();
    assert_eq!(node.revision().unwrap(), previous);
    let (turn, outcome) = turn.run();
    node.finish_turn(turn, outcome).unwrap();
    assert!(node.parent().is_ok());
}

#[test]
fn publication_releases_satisfied_acquisitions_and_preserves_competing_work() {
    let (mut source, signer, payments, dir) = setup();
    let ancestor = share(&mut source, &signer, &payments).0;
    let intermediate = share(&mut source, &signer, &payments).0;
    let descendant = share(&mut source, &signer, &payments).0;
    let open = |name| {
        let store = Store::open(
            &dir.path().join(name),
            source.profile.pool_id,
            StorageLimits::default(),
        )
        .unwrap();
        Node::start(
            source.chain.clone(),
            source.profile.clone(),
            store,
            Limits::default(),
            synchronized(),
        )
        .unwrap()
    };
    let mut competing = open("competing");
    let competitor = share(&mut competing, &signer, &payments).0;
    let mut target = open("target");
    for (tip, from) in [
        (ancestor, &source),
        (intermediate, &source),
        (competitor, &competing),
    ] {
        let key = Key::new(Kind::Core, tip);
        target
            .store
            .stage_checked(&[Object::new(key, from.store.read(key).unwrap()).unwrap()])
            .unwrap();
        let turn = target.start_turn(tip, false, None).unwrap().unwrap();
        let (turn, outcome) = turn.run();
        assert!(matches!(
            target.finish_turn(turn, outcome).unwrap(),
            EvaluationProgress::Missing(_)
        ));
    }
    let missing = target.indexed_dependency(ancestor).unwrap();
    let request = target
        .reserve_download(
            ancestor,
            "127.0.0.1:3417".parse().unwrap(),
            vec![missing],
            &crate::network::download::Cooldowns::default(),
        )
        .unwrap()
        .unwrap();
    let running = target.take_local_turn(intermediate).unwrap().unwrap().run();
    let turn = target.start_turn(descendant, false, None).unwrap().unwrap();
    let (turn, outcome) = turn.run();
    assert!(matches!(
        target.finish_turn(turn, outcome).unwrap(),
        EvaluationProgress::Missing(_)
    ));
    let required = source.evaluate_cached(descendant).unwrap().0.required;
    let material: Vec<_> = source
        .store
        .semantic_keys(&required)
        .unwrap()
        .into_iter()
        .map(|key| Object::new(key, source.store.read(key).unwrap()).unwrap())
        .collect();
    target.store.stage_checked(&material).unwrap();
    acquire(&source, &mut target, descendant);
    assert!(!target.active_acquisition_pins().contains(&ancestor));
    assert!(matches!(
        target.check_download(ancestor, &request),
        Err(Error::Cancelled)
    ));
    assert!(target.active_acquisition_pins().contains(&competitor));
    let revision = target.revision().unwrap();
    assert!(matches!(
        target.finish_turn(running.0, running.1).unwrap(),
        EvaluationProgress::Known
    ));
    assert_eq!(target.revision().unwrap(), revision);
    assert_eq!(
        target
            .store
            .heads()
            .unwrap()
            .iter()
            .map(|head| head.tip)
            .collect::<Vec<_>>(),
        vec![descendant]
    );
    assert!(!target.active_acquisition_pins().contains(&intermediate));
    assert!(matches!(
        target.check_download(ancestor, &request),
        Err(Error::Cancelled)
    ));
    drop(request);
    let keep = target.collection_keep().unwrap();
    let now = crate::unix_now();
    for now in [now, now + crate::storage::ACQUISITION_LIFETIME] {
        target.store.collect(&keep, now).unwrap();
    }
    for tip in [ancestor, intermediate, descendant, competitor] {
        assert!(target.store.read(Key::new(Kind::Core, tip)).is_ok());
    }
}
