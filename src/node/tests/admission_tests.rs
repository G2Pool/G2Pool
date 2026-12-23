use super::*;

#[test]
fn speculative_tip_screening_precedes_peer_work_and_acquisition_pins() {
    let (mut donor, signer, payments, dir) = setup_with_difficulty(Some(1_024));
    let (stale, stale_job) = share(&mut donor, &signer, &payments);
    let stale_key = Key::new(Kind::Core, stale);
    let stale_core = Object::new(stale_key, donor.store.read(stale_key).unwrap()).unwrap();
    let mut receiver = Node::start(
        donor.chain.clone(),
        donor.profile.clone(),
        Store::open(
            &dir.path().join("screening-receiver"),
            donor.profile.pool_id,
            StorageLimits {
                objects: 300,
                ..StorageLimits::default()
            },
        )
        .unwrap(),
        Limits::default(),
        synchronized(),
    )
    .unwrap();
    receiver.profile.extend_finance_fixture(70);
    receiver.profile.overrides.unit_budget = Some(8);
    let (old_incumbent, _) = share_at(
        &mut receiver,
        &signer,
        &payments,
        Some(stale_job.job.timestamp + 1),
    );
    for i in 0..65 {
        let block = native_block(&donor, &donor.chain.head_header().unwrap(), 82_100 + i);
        donor
            .chain
            .process_block(block, grin_chain::Options::MINE)
            .unwrap();
    }
    let head = receiver.view().unwrap().head;
    let low = receiver.profile.work_low(head.height);
    assert_eq!(head.height, 65);
    assert_eq!(receiver.profile.finance_low(head.height), 0);
    assert!(low > 0);
    receiver.ensure_view().unwrap();
    let (_, stale_lease) = receiver
        .request_missing(
            stale,
            "192.0.2.1:3417".parse().unwrap(),
            stale_key,
            &crate::network::download::Cooldowns::default(),
        )
        .unwrap()
        .unwrap();
    let prepare_stale = |receiver: &Node| {
        receiver.prepare_staging(
            vec![stale_core.clone()],
            StageOrigin::Download {
                tip: stale,
                lease: &stale_lease,
            },
        )
    };
    for incumbent in [None, Some(old_incumbent)] {
        if incumbent.is_some() {
            recover(&mut receiver);
        }
        assert_eq!(receiver.best, incumbent);
        let staged = prepare_stale(&receiver).unwrap().unwrap().run().unwrap();
        assert!(receiver.finish_stage(staged).unwrap());
        assert!(matches!(
            receiver.prepare_peer_turn(stale).unwrap(),
            PeerTurn::Validate(_)
        ));
        receiver.release_abandoned();
    }
    let (work, _) = receiver.retained_scores[&old_incumbent].at(low).unwrap();
    assert_eq!(work, 0);
    let staged = prepare_stale(&receiver).unwrap().unwrap().run().unwrap();
    let (incumbent, _) = share(&mut receiver, &signer, &payments);
    assert_eq!(receiver.parent().unwrap(), Parent::Receipt(incumbent));
    assert!(!receiver.finish_stage(staged).unwrap());
    assert!(prepare_stale(&receiver).unwrap().is_none());
    assert!(matches!(
        receiver.prepare_peer_turn(stale).unwrap(),
        PeerTurn::Idle
    ));
    assert!(receiver.active_acquisition_pins().is_empty());
}

#[test]
fn speculative_forks_need_work_or_a_recent_uncle_relationship() {
    let (mut receiver, signer, payments, dir) =
        setup_with_limits(Some(10_240), StorageLimits::default());
    let open = |name| {
        peer_node(
            receiver.chain.clone(),
            receiver.profile.clone(),
            Limits::default(),
            &dir.path().join(name),
        )
    };
    let mut sibling_donor = open("sibling");
    let mut later_donor = open("later-root");
    let base = receiver.chain.genesis().timestamp.timestamp();
    let sibling = share_at(&mut sibling_donor, &signer, &payments, Some(base + 5)).0;
    let incumbent = (1..=6)
        .map(|step| share_at(&mut receiver, &signer, &payments, Some(base + 10 * step)).0)
        .last()
        .unwrap();

    let block = native_block(&receiver, &receiver.chain.head_header().unwrap(), 82_200);
    receiver
        .chain
        .process_block(block, grin_chain::Options::MINE)
        .unwrap();
    recover(&mut receiver);
    let base = receiver.chain.head_header().unwrap().timestamp.timestamp();
    let root = share_at(&mut later_donor, &signer, &payments, Some(base + 10)).0;
    let root_key = Key::new(Kind::Core, root);
    {
        let (_, lease) = receiver
            .request_missing(
                root,
                "192.0.2.1:3417".parse().unwrap(),
                root_key,
                &crate::network::download::Cooldowns::default(),
            )
            .unwrap()
            .unwrap();
        let root_core = Object::new(root_key, later_donor.store.read(root_key).unwrap()).unwrap();
        assert!(receiver
            .prepare_staging(
                vec![root_core],
                StageOrigin::Download {
                    tip: root,
                    lease: &lease
                }
            )
            .unwrap()
            .is_none());
    }

    let weak = share_at(&mut later_donor, &signer, &payments, Some(base + 20)).0;
    fetch_missing(
        &later_donor,
        &mut receiver,
        weak,
        Key::new(Kind::Core, weak),
    );
    loop {
        let PeerTurn::Validate(turn) = receiver.prepare_peer_turn(weak).unwrap() else {
            panic!("weak tip must be ranked");
        };
        let (turn, outcome) = turn.run();
        match receiver.finish_turn(turn, outcome).unwrap() {
            EvaluationProgress::Missing(key) if key == root_key => {
                fetch_missing(&later_donor, &mut receiver, weak, key);
            }
            EvaluationProgress::Known => break,
            progress => assert!(matches!(progress, EvaluationProgress::Pending)),
        }
    }
    assert!(matches!(
        receiver.prepare_peer_turn(weak).unwrap(),
        PeerTurn::Idle
    ));
    assert_eq!(
        receiver
            .store
            .heads()
            .unwrap()
            .iter()
            .map(|head| head.tip)
            .collect::<Vec<_>>(),
        [incumbent]
    );

    acquire(&sibling_donor, &mut receiver, sibling);
    assert!(receiver
        .store
        .heads()
        .unwrap()
        .iter()
        .any(|head| head.tip == sibling));
    let stronger = (3..=5)
        .map(|step| share_at(&mut later_donor, &signer, &payments, Some(base + 10 * step)).0)
        .last()
        .unwrap();
    acquire(&later_donor, &mut receiver, stronger);
    assert_eq!(receiver.parent().unwrap(), Parent::Receipt(stronger));
}

#[test]
fn mined_work_and_signed_wallet_statements_cannot_be_relabelled_for_another_pool() {
    let (mut node, wallet, payments, _dir) = setup();
    let (tip, template) = share(&mut node, &wallet, &payments);
    let bytes = node.store.read(Key::new(Kind::Core, tip)).unwrap();
    let view = node.view().unwrap();
    assert_eq!(Work::verify(&bytes, &view).unwrap().id(), tip);
    let mut harder: Core = decode(&bytes).unwrap();
    let header = &template.block.header;
    harder.job.difficulty = header.pow.to_difficulty(header.height).to_num() + 1;
    harder.signature = wallet.sign_job(&harder.job).unwrap().1;
    assert!(matches!(
        Work::verify(&encode(&harder).unwrap(), &view),
        Err(Error::CandidateRejected("proof difficulty"))
    ));
    let mut other_profile = node.profile.clone();
    other_profile.pool_id[0] ^= 1;
    let other = View::pin(&node.chain, other_profile, view.now).unwrap();
    assert!(Work::verify(&bytes, &other).is_err());
    let mut core: Core = decode(&bytes).unwrap();
    core.job.pool_id = other.profile.pool_id;
    assert!(matches!(
        Work::verify(&encode(&core).unwrap(), &other),
        Err(Error::CandidateRejected("job signature"))
    ));
    core.signature = wallet.sign_job(&core.job).unwrap().1;
    assert!(matches!(
        Work::verify(&encode(&core).unwrap(), &other),
        Err(Error::CandidateRejected("binding proof root"))
    ));

    let mut core: Core = decode(&bytes).unwrap();
    core.job.inventory[0] ^= 1;
    assert!(matches!(
        Work::verify(&encode(&core).unwrap(), &view),
        Err(Error::CandidateRejected("job signature"))
    ));
    core.job.inventory = template.job.inventory;
    core.job.inventory_revision += 1;
    assert!(matches!(
        Work::verify(&encode(&core).unwrap(), &view),
        Err(Error::CandidateRejected("job signature"))
    ));
    let mut changed: Core = decode(&bytes).unwrap();
    changed.job.reward_append[0] ^= 1;
    changed.signature = wallet.sign_job(&changed.job).unwrap().1;
    assert_eq!(changed.work_id(), tip);
    assert!(matches!(
        Work::verify(&encode(&changed).unwrap(), &view),
        Err(Error::CandidateRejected("binding proof root"))
    ));
    let inventory: Inventory = decode(
        &node
            .store
            .read(Key::new(Kind::Inventory, template.job.inventory))
            .unwrap(),
    )
    .unwrap();
    let coupon = node
        .store
        .test_coupon(inventory.row_slots(0).next().unwrap());
    let kernel = crate::native::reward(&coupon).unwrap().1;
    let public = kernel
        .excess
        .to_pubkey(&grin_util::static_secp_instance().lock())
        .unwrap();
    let mut fields = CouponAuth {
        pool_id: view.profile.pool_id,
        owner: wallet.account(),
        epoch: inventory.epoch,
        reward_id: id(&coupon.reward).unwrap(),
    };
    assert!(crate::native::signature_valid(
        coupon.owner_auth,
        id(&fields).unwrap(),
        &public
    ));
    fields.pool_id = other.profile.pool_id;
    assert!(!crate::native::signature_valid(
        coupon.owner_auth,
        id(&fields).unwrap(),
        &public
    ));
}
