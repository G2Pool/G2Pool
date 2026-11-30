use super::*;

#[test]
fn authenticated_acquisition_completes_offline_after_last_dependency_arrives() {
    let (mut source, signer, wallet, dir) = setup_with_difficulty(Some(10_240));
    let mut template =
        prepare_template(&mut source, &signer, &wallet, Transaction::empty()).unwrap();
    let native_target = source
        .view()
        .unwrap()
        .target(&template.job.anchor)
        .unwrap()
        .difficulty;
    let share_target = Difficulty::from_num(template.job.difficulty);
    assert!(share_target < native_target);
    let header = &mut template.block.header;
    for _ in 0..8 {
        pow::pow_size(
            header,
            share_target,
            global::proofsize(),
            global::min_edge_bits(),
        )
        .unwrap();
        if header.pow.to_difficulty(header.height) < native_target {
            break;
        }
        header.pow.nonce += 1;
    }
    assert!(header.pow.to_difficulty(header.height) < native_target);
    let (tip, mut objects) = share_objects(&template);
    let finder_key = Key::new(Kind::Finder, template.job.finder_reward);
    let finder_index = objects
        .iter()
        .position(|object| object.key == finder_key)
        .unwrap();
    let finder = objects.swap_remove(finder_index);
    let supplied = objects.iter().map(|object| object.key).collect();
    objects.extend(
        source
            .store
            .semantic_keys(&template.pins())
            .unwrap()
            .difference(&supplied)
            .filter(|key| **key != finder_key)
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
        let staged = target.prepare_stage(batch.to_vec()).unwrap().run().unwrap();
        target.finish_stage(staged).unwrap();
    }
    let checked = {
        let bytes = target.store.read(Key::new(Kind::Core, tip)).unwrap();
        let view = target
            .view()
            .unwrap()
            .with_staged_cores(target.staged_cores.clone());
        let checked = view.authenticate_core(tip, &bytes).unwrap();
        let mut altered: Core = decode(&bytes).unwrap();
        altered.signature = [0; 64];
        assert!(matches!(
            view.authenticate_core(tip, &encode(&altered).unwrap()),
            Err(Error::CandidateRejected("job signature"))
        ));
        checked
    };
    assert!(target.prepare_acquisition_continuation().unwrap().is_none());

    let PeerTurn::Validate(turn) = target.prepare_peer_turn(tip).unwrap() else {
        panic!("local core must start validation");
    };
    let (turn, outcome) = (*turn).run();
    assert!(matches!(
        target.finish_turn(turn, outcome).unwrap(),
        EvaluationProgress::Missing(key) if key == finder.key
    ));
    assert!(target.published.read().unwrap().heads.is_empty());
    assert!(target.tasks[&tip].session.tip_anchor().is_some());
    let facts = target.tasks[&tip].session.facts();
    assert!(std::ptr::eq(facts.work(tip).unwrap(), checked.as_ref()));
    assert!(
        matches!(target.prepare_peer_turn(tip).unwrap(), PeerTurn::Fetch(key)
        if key == finder.key)
    );
    let deadline = target.tasks[&tip].deadline;
    assert!(target.prepare_acquisition_continuation().unwrap().is_none());
    assert_eq!(target.tasks[&tip].deadline, deadline);

    let request = target
        .reserve_download(tip, "127.0.0.1:3417".parse().unwrap(), vec![finder.key])
        .unwrap()
        .unwrap();
    let staged = target.prepare_stage(vec![finder]).unwrap().run().unwrap();
    target.check_download(tip, &request).unwrap();
    target.finish_stage(staged).unwrap();
    drop(request);
    assert!(target.transport.is_none());

    let first_slot = target.peer_work.acquire().unwrap();
    let second_slot = target.peer_work.acquire().unwrap();
    assert!(target.prepare_acquisition_continuation().unwrap().is_none());
    assert_eq!(target.tasks[&tip].deadline, deadline);
    drop(second_slot);

    for _ in 0..8 {
        let turn = target.prepare_acquisition_continuation().unwrap().unwrap();
        assert!(target.peer_work.acquire().is_none());
        assert!(target.take_turn(tip).unwrap().is_none());
        let (turn, outcome) = turn.run();
        assert!(!turn.has_native_winner());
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
    assert!(!target.acquisition_heads().unwrap().contains(&tip));
    assert!(target.peer_work.acquire().is_some());
    drop(first_slot);
}

#[test]
fn native_refresh_preserves_running_acquisition_pins_until_restart() {
    use crate::storage::sharechain::{RuntimeBatch, RuntimeObject};
    let (mut source, signer, payments, dir) = setup();
    let tip = share(&mut source, &signer, &payments).0;
    let store = Store::open(
        &dir.path().join("refresh-acquisition"),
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
    let core = Key::new(Kind::Core, tip);
    let bytes = source.store.read(core).unwrap();
    target
        .store
        .runtime()
        .apply(
            0,
            RuntimeBatch {
                objects: &[RuntimeObject {
                    key: crate::storage::route(core),
                    bytes: &bytes,
                }],
                ..Default::default()
            },
        )
        .unwrap();
    let turn = target.take_turn(tip).unwrap().unwrap();
    let (turn, outcome) = turn.run();
    assert!(matches!(outcome, Ok(EvaluationProgress::Missing(_))));
    let block = native_block(&source, &source.chain.head_header().unwrap(), 1299);
    source
        .chain
        .process_block(block, grin_chain::Options::MINE)
        .unwrap();
    assert!(matches!(
        target.finish_turn(turn, outcome).unwrap(),
        EvaluationProgress::Pending
    ));
    assert!(target.tasks[&tip].pins.contains(&core));
    let deadline = target.tasks[&tip].deadline;
    let running = target.take_turn(tip).unwrap().unwrap();
    let other = [123; 32];
    // A critical local turn may run while the peer acquisition remains
    // pinned. Ordinary peer acquisitions are deliberately serialized.
    let turn = target.take_local_turn(other).unwrap().unwrap();
    let (turn, outcome) = turn.run();
    assert!(matches!(
        target.finish_turn(turn, outcome).unwrap(),
        EvaluationProgress::Missing(_)
    ));
    let block = native_block(&source, &source.chain.head_header().unwrap(), 1300);
    source
        .chain
        .process_block(block, grin_chain::Options::MINE)
        .unwrap();
    target.ensure_view().unwrap();
    assert!(target.running.contains_key(&tip));
    assert!(target.active_acquisition_pins().contains(&tip));
    assert!(target.store.pins().contains(core));
    let keep = target.collection_keep().unwrap();
    let removed = target
        .store
        .collect(&keep, crate::unix_now_i64() - 900)
        .unwrap();
    assert_eq!(removed, 0);
    assert_eq!(target.store.read(core).unwrap(), bytes);
    let (running, outcome) = running.run();
    assert!(matches!(
        target.finish_turn(running, outcome).unwrap(),
        EvaluationProgress::Pending
    ));
    assert_eq!(target.tasks[&tip].deadline, deadline);
    let path = target.store.path().to_owned();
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
    assert!(target.tasks.is_empty());
    assert!(target.active_acquisition_pins().is_empty());
    assert!(!target.store.pins().contains(core));
    assert_eq!(target.store.read(core).unwrap(), bytes);
    let PeerTurn::Validate(turn) = target.prepare_peer_turn(tip).unwrap() else {
        panic!("the peer's re-announced tip has its core cached");
    };
    let (turn, outcome) = (*turn).run();
    assert!(matches!(
        target.finish_turn(turn, outcome).unwrap(),
        EvaluationProgress::Missing(_)
    ));
    assert!(target.tasks[&tip].pins.contains(&core));
}

#[test]
fn interrupted_acquisitions_release_their_slots() {
    let (mut node, _signer, _payments, _dir) = setup_with_limits(
        None,
        StorageLimits {
            objects: 1,
            ..StorageLimits::default()
        },
    );
    for n in 1..=8 {
        let turn = node.take_turn([n; 32]).unwrap().unwrap();
        node.native_sync.update(grin_chain::SyncStatus::Initial);
        assert!(matches!(
            node.finish_turn(turn, Ok(EvaluationProgress::Pending)),
            Err(Error::NativeUnavailable(_))
        ));
        node.native_sync.reset();
    }
    assert!(node.tasks.is_empty());
    assert!(node.active_acquisition_pins().is_empty());
    assert!(node.acquisition_heads().unwrap().is_empty());
    let tip = [9; 32];
    let turn = node.take_turn(tip).unwrap().unwrap();
    assert_eq!(node.acquisition_heads().unwrap(), vec![tip]);
    let occupied = node
        .store
        .pins()
        .pin([8; 32], &BTreeSet::from([Key::new(Kind::Core, [8; 32])]), 1)
        .unwrap();
    assert!(matches!(
        node.finish_turn(turn, Ok(EvaluationProgress::Missing(Key::new(Kind::Core, tip)))),
        Err(Error::Capacity("acquisition pins"))
    ));
    drop(occupied);
    assert!(node.running.is_empty());
    assert!(node.active_acquisition_pins().is_empty());
    assert!(node.acquisition_heads().unwrap().is_empty());
    assert!(node.take_turn(tip).unwrap().is_some());
}

#[test]
fn fresh_hints_can_replace_stalled_but_not_progressing_cold_joins() {
    let (mut source, signer, payments, dir) = setup();
    let tip = share(&mut source, &signer, &payments).0;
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
    let key = Key::new(Kind::Core, tip);
    let core = Object::new(key, source.store.read(key).unwrap()).unwrap();
    target.store.stage(&[core]).unwrap();
    let (turn, outcome) = target.take_turn(tip).unwrap().unwrap().run();
    let EvaluationProgress::Missing(inventory) = target.finish_turn(turn, outcome).unwrap() else {
        panic!("the cold join needs the inventory");
    };
    assert_eq!(inventory.kind, Kind::Inventory);
    assert!(target.tasks[&tip].session.tip_has_assigned_target());
    assert_eq!(target.waiting_keys[&inventory], BTreeSet::from([tip]));
    target.assert_waiting_index_consistent();

    let (_, download) = target
        .request_missing(tip, "192.0.2.1:3417".parse().unwrap(), inventory)
        .unwrap()
        .unwrap();
    let finish_missing = |target: &mut Node, fresh| {
        let (turn, outcome) = target.take_turn(fresh).unwrap().unwrap().run();
        assert!(matches!(
            target.finish_turn(turn, outcome).unwrap(),
            EvaluationProgress::Missing(key) if key == Key::new(Kind::Core, fresh)
        ));
    };
    let ordinary_slots = crate::storage::sharechain::MAX_ACQUISITIONS - 1;
    for id in 1..ordinary_slots {
        finish_missing(&mut target, [id as u8; 32]);
    }
    assert_eq!(target.tasks.len(), ordinary_slots);

    finish_missing(&mut target, [99; 32]);
    assert_eq!(target.tasks.len(), ordinary_slots);
    assert!(target.tasks.contains_key(&tip));
    assert!(target.active_acquisition_pins().contains(&tip));

    let idle_grace = crate::network::BASE_BULK_REQUEST_TIMEOUT * 2;
    target.tasks.get_mut(&tip).unwrap().last_progress -= idle_grace;
    finish_missing(&mut target, [100; 32]);
    assert_eq!(target.tasks.len(), ordinary_slots);
    assert!(target.tasks.contains_key(&tip));

    target.tasks.get_mut(&tip).unwrap().last_progress -=
        crate::network::BULK_REQUEST_TIMEOUT * 2 - idle_grace;
    finish_missing(&mut target, [101; 32]);
    assert_eq!(target.tasks.len(), ordinary_slots);
    assert!(!target.tasks.contains_key(&tip));
    assert!(!target.active_acquisition_pins().contains(&tip));
    assert!(!target.waiting_keys.contains_key(&inventory));
    target.assert_waiting_index_consistent();
    drop(download);
}

#[test]
fn stalled_headers_cannot_fence_local_accounting_or_recovery() {
    use crate::storage::sharechain::MAX_ACQUISITIONS;
    let (mut node, signer, payments, _dir) = setup();
    let template =
        crate::mining::submission::tests::winning_template(&mut node, &signer, &payments);
    let mut stalled = Vec::new();
    for n in 1..MAX_ACQUISITIONS {
        let mut job = template.job.clone();
        job.parent = Parent::Receipt([n as u8; 32]);
        let mut header = template.block.header.clone();
        let signature = signer.sign_job(&job).unwrap();
        header.total_kernel_offset =
            grin_keychain::BlindingFactor::from_slice(&job.offset(&signature).unwrap());
        pow::pow_size(
            &mut header,
            Difficulty::from_num(job.difficulty),
            global::proofsize(),
            global::min_edge_bits(),
        )
        .unwrap();
        let bytes = crate::native::native_bytes(&header).unwrap();
        let tip = hash("WORK_ID", &bytes);
        let checked = node
            .prepare_stage(vec![Object::new(
                Key::new(Kind::Core, tip),
                encode(&Core {
                    header: Blob(bytes),
                    job: Blob(encode(&job).unwrap()),
                    signature,
                })
                .unwrap(),
            )
            .unwrap()])
            .unwrap()
            .run()
            .unwrap();
        node.finish_stage(checked).unwrap();
        let turn = node.take_turn(tip).unwrap().unwrap();
        let (turn, outcome) = turn.run();
        assert!(matches!(
            node.finish_turn(turn, outcome).unwrap(),
            EvaluationProgress::Missing(_)
        ));
        let progress = node.tasks[&tip].session.progress();
        let missing = node.waiting_for(tip).unwrap().unwrap();
        assert_eq!(missing, Key::new(Kind::Core, [n as u8; 32]));
        assert_eq!(node.waiting_for(tip).unwrap(), Some(missing));
        assert_eq!(node.tasks[&tip].session.progress(), progress);
        stalled.push(tip);
    }
    let address = "127.0.0.1:3417".parse().unwrap();
    let request = node
        .reserve_download(stalled[0], address, vec![Key::new(Kind::Core, [1; 32])])
        .unwrap()
        .unwrap();
    let replacement = node.take_turn([99; 32]).unwrap().unwrap();
    let (replacement, outcome) = replacement.run();
    node.finish_turn(replacement, outcome).unwrap();
    assert!(
        !node.tasks.contains_key(&stalled[0]),
        "an outstanding request must not make the oldest waiting evaluator unevictable"
    );
    assert!(node.tasks.contains_key(&stalled[1]));
    assert!(!node.active_acquisition_pins().contains(&stalled[0]));
    assert!(matches!(
        node.check_download(stalled[0], &request),
        Err(Error::Cancelled)
    ));
    assert_eq!(
        node.active_acquisition_pins().len(),
        MAX_ACQUISITIONS - 1
    );

    let _first = node.peer_work.acquire().unwrap();
    let _second = node.peer_work.acquire().unwrap();
    let solutions = crate::mining::submission::Solutions::new(&node.store);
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
    drop(request);
    let mut node = node.lock().unwrap();
    assert!(node.running.is_empty());
    assert!(node.tasks.values().all(|task| !task.critical));
    let block = native_block(&node, &node.chain.head_header().unwrap(), 555555);
    node.chain
        .process_block(block, grin_chain::Options::MINE)
        .unwrap();
    let recovery = node.prepare_recovery().unwrap().unwrap();
    node.finish_recovery(recovery.run()).unwrap();
    assert!(node.parent().is_ok());
}

#[test]
fn useful_progress_renews_a_healthy_or_cold_acquisition() {
    let (mut source, signer, payments, dir) = setup();
    let tip = share(&mut source, &signer, &payments).0;
    for (name, pressure, age, renews) in [
        ("fresh", false, 20, false),
        ("healthy", false, 800, true),
        ("cold-at-pressure", true, 800, true),
    ] {
        let capacity = if pressure { 2 } else { 1000 };
        let store = Store::open(
            &dir.path().join(name),
            source.profile.pool_id,
            StorageLimits {
                objects: capacity,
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
        let turn = target.take_turn(tip).unwrap().unwrap();
        let (turn, outcome) = turn.run();
        target.finish_turn(turn, outcome).unwrap();
        let owner = target.tasks[&tip].owner.clone();
        let request = target
            .reserve_download(
                tip,
                "127.0.0.1:3417".parse().unwrap(),
                vec![Key::new(Kind::Core, tip)],
            )
            .unwrap()
            .unwrap();
        // Age the in-memory deadline without changing its owner.
        let deadline = age_acquisition(&mut target, tip, age);
        let key = Key::new(Kind::Core, tip);
        let mut objects = vec![Object::new(key, source.store.read(key).unwrap()).unwrap()];
        if pressure {
            objects.push(
                Object::content(&Inventory {
                    owner: signer.account(),
                    epoch: Anchor {
                        height: 0,
                        hash: [0; 32],
                    },
                    pages: [[0; 32]; COUPON_LEAVES_PER_ROW],
                })
                .unwrap(),
            );
        }
        target.store.stage(&objects).unwrap();
        assert_eq!(target.store.under_pressure().unwrap(), pressure);
        assert_eq!(
            target.tasks[&tip].deadline, deadline,
            "arrivals cannot renew"
        );
        let turn = target.take_turn(tip).unwrap().unwrap();
        let (turn, outcome) = turn.run();
        target.finish_turn(turn, outcome).unwrap();
        let task = &target.tasks[&tip];
        assert!(Arc::ptr_eq(&owner, &task.owner));
        assert_eq!(task.deadline > deadline, renews, "{name}");
        assert!(task.pins.contains(&key));
        assert!(target.store.pins().contains(key));
        target.check_download(tip, &request).unwrap();
        let retained_deadline = task.deadline;
        let progress = task.session.progress();
        let turn = target.take_turn(tip).unwrap().unwrap();
        let (turn, outcome) = turn.run();
        target.finish_turn(turn, outcome).unwrap();
        assert_eq!(target.tasks[&tip].session.progress(), progress);
        assert_eq!(
            target.tasks[&tip].deadline, retained_deadline,
            "stalled retry cannot renew"
        );
        target.tasks.get_mut(&tip).unwrap().deadline = 0;
        target.release_abandoned();
        assert!(!target.tasks.contains_key(&tip));
        assert!(!target.active_acquisition_pins().contains(&tip));
        assert!(!target.store.pins().contains(key));
        assert!(matches!(
            target.check_download(tip, &request),
            Err(Error::Cancelled)
        ));
    }
}

#[test]
fn expired_download_cannot_restart_or_attach_to_a_replaced_acquisition() {
    let (mut source, signer, payments, dir) = setup();
    let tip = share(&mut source, &signer, &payments).0;
    let store = Store::open(
        &dir.path().join("late-download"),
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
    let (turn, outcome) = target.take_turn(tip).unwrap().unwrap().run();
    assert!(matches!(
        target.finish_turn(turn, outcome).unwrap(),
        EvaluationProgress::Missing(missing) if missing == key
    ));
    let address = "127.0.0.1:3417".parse().unwrap();
    let (_, request) = target.request_missing(tip, address, key).unwrap().unwrap();
    target
        .store
        .stage(&[Object::new(key, source.store.read(key).unwrap()).unwrap()])
        .unwrap();
    let resumed = target.take_turn(tip).unwrap().unwrap();
    let alternate = "127.0.0.2:3417".parse().unwrap();
    assert!(target
        .request_missing(tip, alternate, key)
        .unwrap()
        .is_none());
    target.check_download(tip, &request).unwrap();
    let (resumed, outcome) = resumed.run();
    assert!(
        matches!(target.finish_turn(resumed, outcome).unwrap(), EvaluationProgress::Missing(key) if key.kind == Kind::Inventory)
    );
    target.tasks.get_mut(&tip).unwrap().deadline = 0;
    target.release_abandoned();
    let required = source.evaluate_cached(tip).unwrap().0.required;
    let material: Vec<_> = source
        .store
        .semantic_keys(&required)
        .unwrap()
        .into_iter()
        .map(|key| Object::new(key, source.store.read(key).unwrap()).unwrap())
        .collect();
    target.store.stage(&material).unwrap();
    let replacement = target.take_turn(tip).unwrap().unwrap();
    let missing = Key::new(Kind::Inventory, [42; 32]);
    assert!(matches!(
        target.check_download(tip, &request),
        Err(Error::Cancelled)
    ));
    drop(replacement);
    assert!(target.active_acquisition_pins().is_empty());
    target.release_abandoned();
    drop(request);
    acquire(&source, &mut target, tip);
    assert!(target.published.read().unwrap().heads.contains(&tip));
    assert!(target.tasks.is_empty() && target.running.is_empty());
    assert!(matches!(
        target.reserve_download(tip, address, vec![missing]),
        Err(Error::Cancelled)
    ));
    assert!(target.acquisition_heads().unwrap().is_empty());
}

fn run_cached_acquisition(node: &mut Node, id: Id) -> EvaluationProgress {
    for _ in 0..8 {
        let PeerTurn::Validate(turn) = node.prepare_peer_turn(id).unwrap() else {
            panic!("cached tip must be evaluated");
        };
        let (turn, outcome) = (*turn).run();
        let progress = node.finish_turn(turn, outcome).unwrap();
        if !matches!(progress, EvaluationProgress::Pending) {
            return progress;
        }
    }
    panic!("evaluation must publish or ask for the withheld object");
}

#[test]
fn cold_descendant_reuses_completed_checks_from_an_unfinished_acquisition() {
    descendant_reuses_completed_acquisition_checks(false);
}

#[test]
fn competing_descendant_reuses_completed_checks_while_mining() {
    descendant_reuses_completed_acquisition_checks(true);
}

fn descendant_reuses_completed_acquisition_checks(has_incumbent: bool) {
    let (mut donor, signer, payments, dir) = setup();
    let (_, first) = share(&mut donor, &signer, &payments);
    payments.forget_finder_reward();
    let (parent, second) = share(&mut donor, &signer, &payments);
    let (tip, _) = share(&mut donor, &signer, &payments);
    assert_eq!(first.job.anchor, second.job.anchor);
    assert_ne!(first.job.finder_reward, second.job.finder_reward);
    // Replay checks the earlier receipt first at a shared anchor.
    let missing = Key::new(Kind::Finder, second.job.finder_reward);
    let native = native_block(&donor, &donor.chain.head_header().unwrap(), 70_304);
    donor
        .chain
        .process_block(native, grin_chain::Options::MINE)
        .unwrap();
    let (expected, facts) = donor.evaluate_cached(tip).unwrap();
    let material = |key| Object::new(key, donor.store.read(key).unwrap()).unwrap();
    let store = Store::open(
        &dir.path().join("cold-descendant-reuse"),
        donor.profile.pool_id,
        StorageLimits::default(),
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
    let incumbent = has_incumbent.then(|| {
        receiver.store.bind_wallet(signer.account()).unwrap();
        let (id, _) = share(&mut receiver, &signer, &payments);
        assert_eq!(receiver.selected_tip(), Some(id));
        id
    });
    let local_objects = donor
        .store
        .semantic_keys(&expected.required)
        .unwrap()
        .into_iter()
        .filter(|&key| key != missing)
        .map(material)
        .collect::<Vec<_>>();
    receiver.store.stage(&local_objects).unwrap();
    let EvaluationProgress::Missing(key) = run_cached_acquisition(&mut receiver, parent)
    else {
        panic!("parent must pause at the missing finder");
    };
    assert_eq!(key, missing);
    assert_eq!(receiver.selected_tip(), incumbent);
    let (_, request) = receiver
        .request_missing(parent, "127.0.0.1:3417".parse().unwrap(), missing)
        .unwrap()
        .unwrap();

    let EvaluationProgress::Missing(key) = run_cached_acquisition(&mut receiver, tip) else {
        panic!("child must pause at the missing finder");
    };
    assert_eq!(key, missing);
    receiver.tasks.get_mut(&parent).unwrap().deadline = 0;
    receiver.release_abandoned();
    assert!(matches!(
        receiver.check_download(parent, &request),
        Err(Error::Cancelled)
    ));
    assert!(matches!(
        receiver.prepare_download_stage(vec![material(missing)], parent, &request),
        Err(Error::Cancelled)
    ));
    drop(request);
    assert!(!receiver.tasks.contains_key(&parent));
    let (_, tip_request) = receiver
        .request_missing(tip, "127.0.0.1:3417".parse().unwrap(), missing)
        .unwrap()
        .unwrap();
    let staged = receiver
        .prepare_download_stage(vec![material(missing)], tip, &tip_request)
        .unwrap()
        .run()
        .unwrap();
    assert_eq!(
        receiver.finish_download(staged, tip, &tip_request).unwrap(),
        Some(tip)
    );
    assert!(receiver.tasks[&tip].pins.contains(&missing));
    let EvaluationProgress::Ready(result) = run_cached_acquisition(&mut receiver, tip)
    else {
        panic!("the descendant must publish once the final dependency arrives");
    };
    assert_eq!(result.required, expected.required);
    let (_, replayed) = receiver.evaluate_cached(tip).unwrap();
    assert_eq!(replayed.zero_fee_payout(), facts.zero_fee_payout());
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
            .stage(&[Object::new(key, from.store.read(key).unwrap()).unwrap()])
            .unwrap();
        let turn = target.take_turn(tip).unwrap().unwrap();
        let (turn, outcome) = turn.run();
        assert!(matches!(
            target.finish_turn(turn, outcome).unwrap(),
            EvaluationProgress::Missing(_)
        ));
    }
    let missing = target.waiting_for(ancestor).unwrap().unwrap();
    assert!(target.waiting_keys[&missing].contains(&ancestor));
    target.assert_waiting_index_consistent();
    let request = target
        .reserve_download(ancestor, "127.0.0.1:3417".parse().unwrap(), vec![missing])
        .unwrap()
        .unwrap();
    let running = target.take_local_turn(intermediate).unwrap().unwrap().run();
    let turn = target.take_turn(descendant).unwrap().unwrap();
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
    target.store.stage(&material).unwrap();
    acquire(&source, &mut target, descendant);
    assert!(!target.tasks.contains_key(&ancestor));
    assert!(!target.active_acquisition_pins().contains(&ancestor));
    assert!(target.tasks.contains_key(&competitor));
    assert!(target
        .waiting_keys
        .get(&missing)
        .is_none_or(|tips| !tips.contains(&ancestor)));
    target.assert_waiting_index_consistent();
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
    for _ in 0..8 {
        target
            .store
            .collect(&keep, crate::unix_now_i64() + 1)
            .unwrap();
    }
    for tip in [ancestor, intermediate, descendant, competitor] {
        assert!(target.store.read(Key::new(Kind::Core, tip)).is_ok());
    }
}

#[test]
fn publication_retries_the_same_checked_candidate_after_a_native_advance() {
    let (mut donor, signer, payments, _donor_dir) = setup();
    let (tip, _) = share(&mut donor, &signer, &payments);
    let (mut target, _, _, _target_dir) = setup();
    let (fence, _, _, _fence_dir) = setup();
    copy_fixture_material(&donor, &mut target.store, tip);

    let (turn, outcome) = loop {
        let (turn, outcome) = target.take_turn(tip).unwrap().unwrap().run();
        if matches!(outcome, Ok(EvaluationProgress::Ready(_))) {
            break (turn, outcome);
        }
        assert!(matches!(
            target.finish_turn(turn, outcome).unwrap(),
            EvaluationProgress::Pending
        ));
    };

    // Model the publication check seeing the new Grin head after the node
    // has taken its last view, without depending on thread timing.
    let advance = native_block(&fence, &fence.chain.head_header().unwrap(), 97_201);
    fence.chain.process_block(advance.clone(), grin_chain::Options::MINE).unwrap();
    target.store.attach_native(fence.chain.clone(), target.profile.clone()).unwrap();
    assert!(matches!(target.finish_turn(turn, outcome), Err(Error::View)));
    assert!(target.active_acquisition_pins().contains(&tip));
    assert!(target.store.heads().unwrap().is_empty());

    target.chain.process_block(advance, grin_chain::Options::MINE).unwrap();
    let (turn, outcome) = target.take_turn(tip).unwrap().unwrap().run();
    assert!(matches!(
        target.finish_turn(turn, outcome).unwrap(),
        EvaluationProgress::Ready(_)
    ));
    assert!(!target.active_acquisition_pins().contains(&tip));
    assert_eq!(target.parent().unwrap(), Parent::Receipt(tip));
}

#[test]
fn transient_branch_comparison_failure_keeps_the_candidate_for_retry() {
    let (mut left, signer, payments, dir) = setup();
    let (left_tip, _) = share(&mut left, &signer, &payments);
    let mut right = Node::start(
        left.chain.clone(),
        left.profile.clone(),
        Store::open(
            &dir.path().join("comparison-candidate"),
            left.profile.pool_id,
            StorageLimits::default(),
        )
        .unwrap(),
        Limits::default(),
        synchronized(),
    )
    .unwrap();
    let candidate_time = right.view().unwrap().now + 1;
    let (right_tip, _) = share_at(&mut right, &signer, &payments, Some(candidate_time));
    assert_ne!(left_tip, right_tip);
    let (left, incumbent, right, candidate) = if left_tip < right_tip {
        (left, left_tip, right, right_tip)
    } else {
        (right, right_tip, left, left_tip)
    };
    let mut target = Node::start(
        left.chain.clone(),
        left.profile.clone(),
        Store::open(
            &dir.path().join("comparison-target"),
            left.profile.pool_id,
            StorageLimits::default(),
        )
        .unwrap(),
        Limits::default(),
        synchronized(),
    )
    .unwrap();
    acquire(&left, &mut target, incumbent);
    assert_eq!(target.best, Some(incumbent));

    let warm = target.warm.clone();
    target.warm = None;
    assert!(target
        .verified_facts(&target.revision().unwrap().anchor)
        .is_none());
    assert!(!target.knows_head(candidate));
    let error = loop {
        let turn = target.take_turn(candidate).unwrap().unwrap();
        let (turn, outcome) = turn.run();
        match target.finish_turn(turn, outcome) {
            Err(error) => break error,
            Ok(EvaluationProgress::Missing(key)) => {
                fetch_missing(&right, &mut target, candidate, key)
            }
            Ok(EvaluationProgress::Pending) => {}
            Ok(EvaluationProgress::Ready(_)) | Ok(EvaluationProgress::Known) => {
                panic!("comparison unexpectedly completed")
            }
        }
    };
    assert!(matches!(error, Error::View), "error: {error:?}");
    assert!(target.tasks.contains_key(&candidate));
    assert!(target.active_acquisition_pins().contains(&candidate));

    target.warm = warm;
    let turn = target.take_turn(candidate).unwrap().unwrap();
    let (turn, outcome) = turn.run();
    assert!(matches!(
        target.finish_turn(turn, outcome),
        Ok(EvaluationProgress::Ready(_)) | Ok(EvaluationProgress::Known)
    ));

    assert_eq!(target.best, Some(incumbent));
    assert!(target.validated.remove(&candidate));
    target.recovery.push_back((candidate, candidate));
    let warm = target.warm.take();
    let deferred = (0..8).any(|_| {
        let result = target.prepare_recovery().unwrap().unwrap().run();
        match target.finish_recovery(result) {
            Err(Error::View) => true,
            Ok(()) => {
                assert_eq!(target.recovery.front(), Some(&(candidate, candidate)));
                false
            }
            Err(error) => panic!("unexpected recovery error: {error}"),
        }
    });
    assert!(deferred);
    assert_eq!(target.recovery.front(), Some(&(candidate, candidate)));
    assert!(target.active_acquisition_pins().contains(&candidate));

    target.warm = warm;
    recover(&mut target);
    assert!(target.recovery.is_empty());
    assert!(target.validated.contains(&candidate));
}

#[test]
fn publication_resumes_after_collection_removes_a_checked_dependency() {
    let (mut source, signer, payments, dir) = setup_with_difficulty(Some(10_240));
    let mut template = prepare_template(&mut source, &signer, &payments, Transaction::empty())
        .unwrap();
    let view = source.view().unwrap();
    let native_target = view.target(&template.job.anchor).unwrap().difficulty;
    let (tip, objects) = loop {
        let material = mine_template(&mut template);
        let header = &mut template.block.header;
        if header.pow.to_difficulty(header.height) < native_target {
            break material;
        }
        header.pow.nonce += 1;
    };
    admit_mined_template(&mut source, tip, objects);
    let mut target = Node::start(
        source.chain.clone(),
        source.profile.clone(),
        Store::open(
            &dir.path().join("publication-receiver"),
            source.profile.pool_id,
            StorageLimits::default(),
        )
        .unwrap(),
        Limits::default(),
        synchronized(),
    )
    .unwrap();
    let key = Key::new(Kind::Finder, template.job.finder_reward);
    let mut keys = source.store.semantic_keys(&template.pins()).unwrap();
    keys.insert(Key::new(Kind::Core, tip));
    let objects: Vec<_> = keys
        .iter().copied()
        .map(|key| Object::new(key, source.store.read(key).unwrap()).unwrap())
        .collect();
    for chunk in objects.chunks(32) {
        let checked = target.prepare_stage(chunk.to_vec()).unwrap().run().unwrap();
        target.finish_stage(checked).unwrap();
    }
    let expected = target.revision().unwrap();
    let (turn, outcome) = target.take_turn(tip).unwrap().unwrap().run();
    assert!(matches!(outcome, Ok(EvaluationProgress::Ready(_))));
    keys.remove(&key);
    target
        .store
        .collect(&keys, crate::unix_now_i64() + 1)
        .unwrap();
    assert!(matches!(
        target.finish_turn(turn, outcome),
        Ok(EvaluationProgress::Missing(missing)) if missing == key
    ));
    assert!(matches!(target.store.read(key), Err(Error::Unavailable(_))));
    assert!(target.store.heads().unwrap().is_empty());
    assert_eq!(target.revision().unwrap(), expected);
    assert_eq!(target.waiting_for(tip).unwrap(), Some(key));

    let (_, lease) = target
        .request_missing(tip, "192.0.2.1:3417".parse().unwrap(), key)
        .unwrap()
        .unwrap();
    let object = Object::new(key, source.store.read(key).unwrap()).unwrap();
    let stage = target
        .prepare_download_stage(vec![object], tip, &lease)
        .unwrap()
        .run()
        .unwrap();
    assert_eq!(target.finish_download(stage, tip, &lease).unwrap(), Some(tip));

    let (turn, outcome) = target.take_turn(tip).unwrap().unwrap().run();
    assert!(matches!(
        target.finish_turn(turn, outcome),
        Ok(EvaluationProgress::Ready(_))
    ));
    assert_eq!(target.parent().unwrap(), Parent::Receipt(tip));
    assert!(target.active_acquisition_pins().is_empty());
}

#[test]
fn unread_tip_probes_cannot_reserve_committed_dependency_capacity() {
    let (mut source, signer, payments, _dir) = setup();
    let (tip, _) = share(&mut source, &signer, &payments);
    let (mut target, _s, _p, _target_dir) = setup();
    let key = Key::new(Kind::Core, tip);
    let objects = vec![Object::new(key, source.store.read(key).unwrap()).unwrap()];
    let checked = target.prepare_stage(objects).unwrap().run().unwrap();
    target.finish_stage(checked).unwrap();
    let turn = target.take_turn(tip).unwrap().unwrap();
    let (turn, outcome) = turn.run();
    let missing = match target.finish_turn(turn, outcome).unwrap() {
        EvaluationProgress::Missing(key) => key,
        _ => panic!("tip needs a committed dependency"),
    };
    let mut probes = Vec::new();
    for n in 0..=255u8 {
        let probe = [n; 32];
        probes.push(
            target
                .reserve_download(
                    probe,
                    format!("192.0.2.{n}:3417").parse().unwrap(),
                    vec![Key::new(Kind::Core, probe)],
                )
                .unwrap()
                .unwrap(),
        );
    }
    let committed = target
        .reserve_download(tip, "198.51.100.1:3417".parse().unwrap(), vec![missing])
        .unwrap()
        .expect("authenticated acquisition uses separate capacity");
    drop(committed);
    drop(probes);
}

#[test]
fn live_remote_requests_do_not_exclude_remote_or_critical_progress() {
    let (mut node, _signer, _payments, _dir) = setup();
    let mut downloads = Vec::new();
    for n in 1..=7u8 {
        let tip = [n; 32];
        let turn = node.take_turn(tip).unwrap().unwrap();
        let (turn, outcome) = turn.run();
        assert!(matches!(
            node.finish_turn(turn, outcome).unwrap(),
            EvaluationProgress::Missing(_)
        ));
        downloads.push((
            tip,
            node.reserve_download(
                tip,
                format!("192.0.2.{n}:3417").parse().unwrap(),
                vec![Key::new(Kind::Core, tip)],
            )
            .unwrap()
            .unwrap(),
        ));
    }
    let turn = node
        .take_turn([99; 32])
        .unwrap()
        .expect("replace waiting computation despite live request");
    let (turn, outcome) = turn.run();
    node.finish_turn(turn, outcome).unwrap();
    let (victim, lease) = downloads
        .iter()
        .find(|(tip, _)| !node.tasks.contains_key(tip))
        .unwrap();
    assert!(matches!(
        node.check_download(*victim, lease),
        Err(Error::Cancelled)
    ));
    // A first critical task occupies the reserve; another critical request may
    // still reclaim waiting ordinary work rather than fail behind its owners.
    for tip in [[100; 32], [101; 32]] {
        let turn = node.take_local_turn(tip).unwrap().unwrap();
        let (turn, outcome) = turn.run();
        assert!(matches!(
            node.finish_turn(turn, outcome).unwrap(),
            EvaluationProgress::Missing(_)
        ));
    }
    assert!(node.tasks.contains_key(&[100; 32]));
    assert!(node.tasks.contains_key(&[101; 32]));
    drop(downloads);
}
