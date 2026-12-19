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
    {
        let bytes = target.store.read(Key::new(Kind::Core, tip)).unwrap();
        let view = target
            .view()
            .unwrap()
            .with_staged_cores(target.staged_cores.clone());
        let mut altered: Core = decode(&bytes).unwrap();
        altered.signature = [0; 64];
        assert!(matches!(
            view.authenticate_core(tip, &encode(&altered).unwrap()),
            Err(Error::CandidateRejected("job signature"))
        ));
    }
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
    assert!(
        matches!(target.prepare_peer_turn(tip).unwrap(), PeerTurn::Fetch(key)
        if key == finder.key)
    );
    assert!(target.prepare_acquisition_continuation().unwrap().is_none());

    let request = target
        .reserve_download(tip, "127.0.0.1:3417".parse().unwrap(), vec![finder.key])
        .unwrap()
        .unwrap();
    let staged = target.prepare_stage(vec![finder]).unwrap().run().unwrap();
    target.check_download(tip, &request).unwrap();
    target.finish_stage(staged).unwrap();
    drop(request);

    let first_slot = target.peer_work.acquire().unwrap();
    let second_slot = target.peer_work.acquire().unwrap();
    assert!(target.prepare_acquisition_continuation().unwrap().is_none());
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

fn age_acquisition(node: &mut Node, tip: Id, age: u64) -> u64 {
    let earlier = crate::unix_now().saturating_sub(age);
    let deadline = earlier + crate::storage::sharechain::ACQUISITION_LIFETIME;
    node.tasks.get_mut(&tip).unwrap().deadline = deadline;
    deadline
}

#[test]
fn fresh_hints_do_not_replace_a_progressing_cold_join_before_grace_expires() {
    let (source, _signer, _payments, _donor_dir, tip, key) = donor_share();
    // Fresh hints cannot replace a progressing cold join, but replace it once
    // its progress grace expires.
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
    target.store.stage(&[core]).unwrap();
    let (turn, outcome) = target.take_turn(tip).unwrap().unwrap().run();
    let EvaluationProgress::Missing(inventory) = target.finish_turn(turn, outcome).unwrap() else {
        panic!("the cold join needs the inventory");
    };
    assert_eq!(inventory.kind, Kind::Inventory);

    let (_, download) = target
        .request_missing(tip, "192.0.2.1:3417".parse().unwrap(), inventory)
        .unwrap()
        .unwrap();
    target.check_download(tip, &download).unwrap();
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
    assert_eq!(target.acquisition_heads().unwrap().len(), ordinary_slots);

    finish_missing(&mut target, [99; 32]);
    assert_eq!(target.acquisition_heads().unwrap().len(), ordinary_slots);
    assert!(target.active_acquisition_pins().contains(&tip));
    target.check_download(tip, &download).unwrap();

    let idle_grace = crate::network::BASE_BULK_REQUEST_TIMEOUT * 2;
    target.tasks.get_mut(&tip).unwrap().last_progress -= idle_grace;
    finish_missing(&mut target, [100; 32]);
    assert_eq!(target.acquisition_heads().unwrap().len(), ordinary_slots);
    assert!(target.active_acquisition_pins().contains(&tip));

    target.tasks.get_mut(&tip).unwrap().last_progress -=
        crate::network::BULK_REQUEST_TIMEOUT * 2 - idle_grace;
    finish_missing(&mut target, [101; 32]);
    assert_eq!(target.acquisition_heads().unwrap().len(), ordinary_slots);
    assert!(!target.active_acquisition_pins().contains(&tip));
    assert!(matches!(
        target.check_download(tip, &download),
        Err(Error::Cancelled)
    ));
    drop(download);
}

#[test]
fn useful_progress_renews_healthy_and_cold_at_pressure_acquisitions() {
    let (source, signer, _payments, _donor_dir, tip, key) = donor_share();
    // Useful progress renews healthy and cold-at-pressure acquisitions, while
    // arrivals and stalled retries keep the deadline.
    for (name, pressure, age, renews) in [
        ("fresh", false, 20, false),
        ("healthy", false, 800, true),
        ("cold-at-pressure", true, 800, true),
    ] {
        let dir = tempfile::tempdir().unwrap();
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
        let request = target
            .reserve_download(tip, "127.0.0.1:3417".parse().unwrap(), vec![key])
            .unwrap()
            .unwrap();
        // Age the in-memory deadline without changing its owner.
        let deadline = age_acquisition(&mut target, tip, age);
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
        assert_eq!(target.tasks[&tip].deadline > deadline, renews, "{name}");
        assert!(target.store.pins().contains(key));
        target.check_download(tip, &request).unwrap();
        let retained_deadline = target.tasks[&tip].deadline;
        let turn = target.take_turn(tip).unwrap().unwrap();
        let (turn, outcome) = turn.run();
        target.finish_turn(turn, outcome).unwrap();
        assert_eq!(
            target.tasks[&tip].deadline, retained_deadline,
            "stalled retry cannot renew"
        );
        target.expire_acquisition_for_test(tip);
        target.release_abandoned();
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
    assert!(target.request_missing(tip, alternate, key).unwrap().is_none());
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
    assert!(matches!(
        target.reserve_download(tip, address, vec![missing]),
        Err(Error::Cancelled)
    ));
    assert!(target.active_acquisition_pins().is_empty());
    assert!(target.acquisition_heads().unwrap().is_empty());
}

#[test]
fn unread_tip_probes_are_speculative_until_the_tip_is_authenticated() {
    let (source, _signer, _payments, _donor_dir, tip, key) = donor_share();
    // Unread tip probes are speculative; only the authenticated tip owns
    // committed dependency capacity.
    let dir = tempfile::tempdir().unwrap();
    let mut target = Node::start(
        source.chain.clone(),
        source.profile.clone(),
        Store::open(
            &dir.path().join("speculative-probes"),
            source.profile.pool_id,
            StorageLimits::default(),
        )
        .unwrap(),
        Limits::default(),
        synchronized(),
    )
    .unwrap();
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
    assert!(matches!(
        target.reserve_download([7; 32], "192.0.2.2:3417".parse().unwrap(), vec![missing]),
        Err(Error::Cancelled)
    ));
    let committed = target
        .reserve_download(tip, "198.51.100.1:3417".parse().unwrap(), vec![missing])
        .unwrap()
        .expect("authenticated acquisition uses committed capacity");
    drop(committed);
    drop(probes);
}

#[test]
fn stalled_headers_cannot_fence_local_accounting_or_recovery() {
    use crate::storage::sharechain::MAX_ACQUISITIONS;
    let (mut node, signer, payments, _dir) = setup();
    let template =
        crate::mining::submission::tests::winning_template(&mut node, &signer, &payments);
    let mut probe = prepare_template(&mut node, &signer, &payments, Transaction::empty()).unwrap();
    let mut stalled = Vec::new();
    for n in 1..MAX_ACQUISITIONS {
        rebind_template(&node, &signer, &mut probe, |template| {
            template.job.parent = Parent::Receipt([n as u8; 32]);
        });
        let (tip, objects) = mine_template(&mut probe);
        let core = objects
            .into_iter()
            .find(|obj| obj.key.kind == Kind::Core)
            .unwrap();
        let checked = node.prepare_stage(vec![core]).unwrap().run().unwrap();
        node.finish_stage(checked).unwrap();
        let turn = node.take_turn(tip).unwrap().unwrap();
        let (turn, outcome) = turn.run();
        assert!(matches!(
            node.finish_turn(turn, outcome).unwrap(),
            EvaluationProgress::Missing(_)
        ));
        let missing = node.waiting_for(tip).unwrap().unwrap();
        assert_eq!(missing, Key::new(Kind::Core, [n as u8; 32]));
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
        !node.active_acquisition_pins().contains(&stalled[0]),
        "an outstanding request must not make the oldest waiting evaluator unevictable"
    );
    assert!(node.active_acquisition_pins().contains(&stalled[1]));
    assert!(!node.acquisition_heads().unwrap().contains(&stalled[0]));
    assert!(node.acquisition_heads().unwrap().contains(&stalled[1]));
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
    let block = native_block(&node, &node.chain.head_header().unwrap(), 555555);
    node.chain
        .process_block(block, grin_chain::Options::MINE)
        .unwrap();
    let recovery = node.prepare_recovery().unwrap().unwrap();
    node.finish_recovery(recovery.run()).unwrap();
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
