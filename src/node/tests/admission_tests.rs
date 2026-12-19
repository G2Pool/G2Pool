use super::*;

fn stage_speculative_tip(source: &Node, target: &mut Node, tip: Id) {
    let key = Key::new(Kind::Core, tip);
    let (_, lease) = target
        .request_missing(tip, "192.0.2.1:3417".parse().unwrap(), key)
        .unwrap()
        .unwrap();
    let core = Object::new(key, source.store.read(key).unwrap()).unwrap();
    let stage = target
        .prepare_download_stage(vec![core], tip, &lease)
        .unwrap();
    assert_eq!(
        target
            .finish_download(stage.run().unwrap(), tip, &lease)
            .unwrap(),
        Some(tip)
    );
}

#[test]
fn downloaded_core_checks_work_id_before_decoding_job() {
    let (mut node, _dir) = test_node(None);
    let core = Core {
        header: Blob(vec![]),
        job: Job {
            pool_id: node.profile.pool_id,
            anchor: Anchor {
                height: 0,
                hash: [0; 32],
            },
            timestamp: 0,
            parent: Parent::Root,
            account: [0; 33],
            inventory: [0; 32],
            inventory_revision: 0,
            difficulty: 0,
            uncles: List(vec![]),
            transaction_only: [0; 32],
            finder_reward: [0; 32],
            reward_append: [0; 32],
        },
        signature: [0; 64],
        bind_nonce: 0,
        binding_path: List(vec![]),
    };
    let mut requested = core.work_id();
    requested[0] ^= 1;
    let key = Key::new(Kind::Core, requested);
    let (_, lease) = node
        .request_missing(requested, "192.0.2.1:3417".parse().unwrap(), key)
        .unwrap()
        .unwrap();
    let mut bytes = encode(&core).unwrap();
    assert!(matches!(
        Object::new(key, bytes.clone()),
        Err(Error::Invalid("object identity"))
    ));
    let parent_tag = size_of::<u32>() + core.header.0.len()
        + size_of::<Id>() + size_of::<u64>() + size_of::<Id>() + size_of::<i64>();
    bytes[parent_tag] = 2;
    let object = Object {
        key,
        bytes: Arc::from(bytes.clone()),
    };
    let stage = node
        .prepare_download_stage(vec![object], requested, &lease)
        .unwrap();
    assert!(matches!(stage.run(), Err(Error::Invalid("core WorkID"))));
    assert!(matches!(
        Work::verify(&bytes, &node.view().unwrap()),
        Err(Error::CandidateRejected("parent tag"))
    ));
}

#[test]
fn speculative_tip_screening_precedes_peer_work_and_acquisition_pins() {
    let objects = 300;
    let (mut donor, signer, payments, dir) = setup_with_difficulty(Some(1_024));
    let (stale, _) = share(&mut donor, &signer, &payments);
    let stale_key = Key::new(Kind::Core, stale);
    let stale_core = Object::new(stale_key, donor.store.read(stale_key).unwrap()).unwrap();
    let mut receiver = Node::start(
        donor.chain.clone(),
        donor.profile.clone(),
        Store::open(
            &dir.path().join("screening-receiver"),
            donor.profile.pool_id,
            StorageLimits {
                objects,
                ..StorageLimits::default()
            },
        )
        .unwrap(),
        Limits::default(),
        synchronized(),
    )
    .unwrap();
    receiver.profile.extend_finance_fixture(9);
    receiver
        .store
        .attach_native(receiver.chain.clone(), receiver.profile.clone())
        .unwrap();
    let peer = "192.0.2.1:3417".parse().unwrap();
    for i in 0..9 {
        let block = native_block(&donor, &donor.chain.head_header().unwrap(), 82_100 + i);
        donor
            .chain
            .process_block(block, grin_chain::Options::MINE)
            .unwrap();
        if i == 7 {
            share(&mut receiver, &signer, &payments);
            assert_eq!(receiver.view().unwrap().head.height, 8);
            let (_, lease) = receiver
                .request_missing(stale, peer, stale_key)
                .unwrap()
                .unwrap();
            receiver
                .prepare_download_stage(vec![stale_core.clone()], stale, &lease)
                .unwrap()
                .run()
                .unwrap();
        }
    }
    let (incumbent, template) = share(&mut receiver, &signer, &payments);
    assert_eq!(receiver.view().unwrap().head.height, 9);
    assert_eq!(receiver.parent().unwrap(), Parent::Receipt(incumbent));
    let minimum = template.job.difficulty;
    assert_eq!(minimum % 2, 0);
    let probe = |nonce, difficulty| {
        let mut job = template.job.clone();
        job.parent = Parent::Receipt(incumbent);
        job.difficulty = difficulty;
        let core = Core {
            header: Blob(vec![nonce]),
            job,
            signature: [0; 64],
            bind_nonce: 0,
            binding_path: List(vec![]),
        };
        Object::new(Key::new(Kind::Core, core.work_id()), encode(&core).unwrap()).unwrap()
    };
    let half = probe(41, minimum / 2);
    assert_eq!(
        receiver.peer_tip_priority(&half.bytes).unwrap(),
        PeerTipPriority::Ordinary
    );
    let spam_core = probe(42, minimum / 2 - 1);
    let spam_key = spam_core.key;
    assert_eq!(
        receiver.peer_tip_priority(&spam_core.bytes).unwrap(),
        PeerTipPriority::Low
    );
    let permit = receiver.peer_work.acquire_probe().unwrap();
    let (_, spam_lease) = receiver
        .request_missing(spam_key.id, peer, spam_key)
        .unwrap()
        .unwrap();
    let stage = receiver
        .prepare_download_stage(vec![spam_core.clone()], spam_key.id, &spam_lease)
        .unwrap();
    assert!(matches!(
        receiver.prepare_download_stage(vec![spam_core], spam_key.id, &spam_lease),
        Err(Error::Cancelled)
    ));
    assert!(matches!(stage.run(), Err(Error::CandidateRejected(_))));

    let (_, stale_lease) = receiver
        .request_missing(stale, peer, stale_key)
        .unwrap()
        .unwrap();
    assert!(matches!(
        receiver.prepare_download_stage(vec![stale_core.clone()], stale, &stale_lease),
        Err(Error::Cancelled)
    ));
    drop(permit);

    // Check the horizon again at commit, even after the core passed PoW checks.
    let stage = receiver
        .prepare_stage(vec![stale_core.clone()])
        .unwrap()
        .run()
        .unwrap();
    assert_eq!(
        receiver.finish_download(stage, stale, &stale_lease).unwrap(),
        None
    );
    assert!(matches!(receiver.store.read(stale_key), Err(Error::Unavailable(_))));
    receiver.store.stage(std::slice::from_ref(&stale_core)).unwrap();
    assert!(matches!(
        receiver.prepare_peer_turn(stale).unwrap(),
        PeerTurn::Idle
    ));
    assert!(receiver.active_acquisition_pins().is_empty());

    receiver.profile.extend_finance_fixture(10);
    assert_eq!(
        receiver.peer_tip_priority(&stale_core.bytes).unwrap(),
        PeerTipPriority::Low
    );
}

#[test]
fn idle_decay_prioritizes_low_target_tips_and_admits_recovery_below_half() {
    let (mut donor, signer, payments, dir) = setup_with_difficulty(Some(1_024));
    let mut receiver = Node::start(
        donor.chain.clone(),
        donor.profile.clone(),
        Store::open(
            &dir.path().join("idle-recovery-probe"),
            donor.profile.pool_id,
            StorageLimits::default(),
        )
        .unwrap(),
        Limits::default(),
        synchronized(),
    )
    .unwrap();
    for node in [&mut donor, &mut receiver] {
        node.profile.extend_finance_fixture(20);
        node.profile.overrides.share_divisor = Some(4);
        node.store
            .attach_native(node.chain.clone(), node.profile.clone())
            .unwrap();
    }
    let (before, template) = share(&mut donor, &signer, &payments);
    acquire(&donor, &mut receiver, before);

    // One idle period halves D, leaving lower-target tips in the low-priority lane.
    for i in 0..crate::native::IDLE_RETARGET_BLOCKS {
        let block = native_block(
            &donor,
            &donor.chain.head_header().unwrap(),
            82_200 + i as u32,
        );
        donor
            .chain
            .process_block(block, grin_chain::Options::MINE)
            .unwrap();
    }
    recover(&mut receiver);
    let mut spam = Profile::new(
        donor.profile.genesis,
        donor.profile.network,
        &crate::pool::Pool::alpha(),
    );
    spam.overrides.share_divisor = Some(64);
    let mut spammer = Node::start(
        donor.chain.clone(),
        spam,
        Store::open(
            &dir.path().join("idle-spam-donor"),
            donor.profile.pool_id,
            StorageLimits::default(),
        )
        .unwrap(),
        Limits::default(),
        synchronized(),
    )
    .unwrap();
    let (spam_tip, spam_template) = share(&mut spammer, &signer, &payments);
    assert!(
        u128::from(spam_template.job.difficulty) * 2 < u128::from(template.job.difficulty >> 1)
    );
    let bytes = spammer.store.read(Key::new(Kind::Core, spam_tip)).unwrap();
    assert_eq!(receiver.peer_tip_priority(&bytes).unwrap(), PeerTipPriority::Low);

    // A second idle period decays strictly below half the original target.
    for i in 0..crate::native::IDLE_RETARGET_BLOCKS {
        let block = native_block(
            &donor,
            &donor.chain.head_header().unwrap(),
            82_300 + i as u32,
        );
        donor
            .chain
            .process_block(block, grin_chain::Options::MINE)
            .unwrap();
    }
    recover(&mut receiver);
    assert_eq!(receiver.parent().unwrap(), Parent::Receipt(before));
    let (resumed, resumed_template) = share(&mut donor, &signer, &payments);
    assert_eq!(resumed_template.job.parent, Parent::Receipt(before));
    assert!(u128::from(resumed_template.job.difficulty) * 2 < u128::from(template.job.difficulty));
    stage_speculative_tip(&donor, &mut receiver, resumed);
    acquire(&donor, &mut receiver, resumed);
    assert_eq!(receiver.parent().unwrap(), Parent::Receipt(resumed));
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
