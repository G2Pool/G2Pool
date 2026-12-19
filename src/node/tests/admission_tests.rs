use super::*;

#[test]
fn downloaded_core_checks_work_id_before_decoding_job() {
    let (mut node, wallet, payments, _dir) = setup();
    let mut template = prepare_template(&mut node, &wallet, &payments, Transaction::empty()).unwrap();
    let (_, objects) = mine_template(&mut template);
    let bytes = &objects
        .iter()
        .find(|object| object.key.kind == Kind::Core)
        .unwrap()
        .bytes;
    let core: Core = decode(bytes).unwrap();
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
    assert_eq!(bytes[parent_tag], 0);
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
pub(crate) fn speculative_tip_screening_precedes_peer_work_and_acquisition_pins() {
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
    let minimum = receiver.retained_scores[&incumbent]
        .min_receipt_difficulty
        .unwrap();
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
fn idle_recovery_tip_below_half_the_incumbent_target_is_admitted() {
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
    // The fixture needs two idle periods to decay strictly below half.
    // Every native block remains available in these test chains.
    for node in [&mut donor, &mut receiver] {
        node.profile.extend_finance_fixture(20);
        node.profile.overrides.share_divisor = Some(4);
        node.store
            .attach_native(node.chain.clone(), node.profile.clone())
            .unwrap();
    }
    let (before, template) = share(&mut donor, &signer, &payments);
    acquire(&donor, &mut receiver, before);
    for i in 0..2 * crate::native::IDLE_RETARGET_BLOCKS {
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
    assert_eq!(receiver.parent().unwrap(), Parent::Receipt(before));
    let (resumed, resumed_template) = share(&mut donor, &signer, &payments);
    assert_eq!(resumed_template.job.parent, Parent::Receipt(before));
    assert!(u128::from(resumed_template.job.difficulty) * 2 < u128::from(template.job.difficulty));
    stage_speculative_tip(&donor, &mut receiver, resumed);
    acquire(&donor, &mut receiver, resumed);
    assert_eq!(receiver.parent().unwrap(), Parent::Receipt(resumed));
}

#[test]
fn idle_adjusted_admission_prioritizes_low_target_tips_separately() {
    let (mut donor, signer, payments, dir) = setup_with_difficulty(Some(1_024));
    let mut receiver = Node::start(
        donor.chain.clone(),
        donor.profile.clone(),
        Store::open(
            &dir.path().join("idle-halved-screen"),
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
    // One idle period halves D, leaving tips below D/4 in the low-priority lane.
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
    let mut spam = Profile::new(
        donor.profile.genesis,
        donor.profile.network,
        &crate::pool::Pool::alpha(),
    );
    spam.overrides.share_divisor = Some(64);
    let spam_node_dir = dir.path().join("idle-spam-donor");
    let mut spammer = Node::start(
        donor.chain.clone(),
        spam,
        Store::open(&spam_node_dir, donor.profile.pool_id, StorageLimits::default()).unwrap(),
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
}

#[test]
fn downloaded_core_survives_native_extension_during_staging() {
    let (mut source, signer, payments, dir) = setup();
    let (tip, template) = share(&mut source, &signer, &payments);
    let mut target = Node::start(
        source.chain.clone(),
        source.profile.clone(),
        Store::open(
            &dir.path().join("staging-target"),
            source.profile.pool_id,
            StorageLimits::default(),
        )
        .unwrap(),
        Limits::default(),
        synchronized(),
    )
    .unwrap();
    let core = Key::new(Kind::Core, tip);
    let bytes = source.store.read(core).unwrap();
    let object = Object::new(core, bytes.clone()).unwrap();
    let lease = target
        .reserve_download(tip, "127.0.0.1:3417".parse().unwrap(), vec![core])
        .unwrap()
        .unwrap();
    let stage = target
        .prepare_download_stage(vec![object.clone()], tip, &lease)
        .unwrap();

    let advance = |child| {
        let head = source.chain.head_header().unwrap();
        let block = native_block(&source, &head, child);
        let header = block.header.clone();
        source.chain
            .process_block(block, grin_chain::Options::MINE)
            .unwrap();
        header
    };
    let common = advance(82_001);
    let stage = stage.run().unwrap();
    advance(82_002);
    assert_eq!(target.finish_download(stage, tip, &lease).unwrap(), Some(tip));
    assert_eq!(target.store.read(core).unwrap(), bytes);
    let view = target
        .view()
        .unwrap()
        .with_staged_cores(target.staged_cores.clone());
    let cached = view.authenticate_core(tip, &bytes).unwrap();
    assert!(Arc::ptr_eq(&cached, &view.authenticate_core(tip, &bytes).unwrap()));
    drop(view);

    let registration = Key::new(Kind::Inventory, template.job.inventory);
    let registration = Object::new(registration, source.store.read(registration).unwrap()).unwrap();
    let with_core = target
        .prepare_stage(vec![object, registration.clone()])
        .unwrap()
        .run()
        .unwrap();
    let without_core = target
        .prepare_stage(vec![registration.clone()])
        .unwrap()
        .run()
        .unwrap();
    reorg(&source, &common);
    assert!(matches!(target.finish_stage(with_core), Err(Error::View)));
    assert!(matches!(
        target.store.read(registration.key),
        Err(Error::Unavailable(_))
    ));
    target.finish_stage(without_core).unwrap();
    assert_eq!(target.store.read(registration.key).unwrap(), registration.bytes);
}

#[test]
fn staging_a_parent_core_wakes_both_waiting_siblings_immediately() {
    let (mut source, signer, payments, dir) = setup_with_difficulty(Some(10_240));
    let parent = share(&mut source, &signer, &payments).0;
    let mut sibling =
        prepare_template(&mut source, &signer, &payments, Transaction::empty()).unwrap();
    assert_eq!(sibling.job.parent, Parent::Receipt(parent));
    let (left, left_objects) = mine_losing_template(&mut sibling);
    sibling.block.header.pow.nonce += 1;
    let (right, right_objects) = mine_losing_template(&mut sibling);
    assert_ne!(left, right);
    let cores: Vec<_> = left_objects
        .into_iter()
        .chain(right_objects)
        .filter(|object| object.key.kind == Kind::Core)
        .collect();
    let parent = Key::new(Kind::Core, parent);
    let parent_core = Object::new(parent, source.store.read(parent).unwrap()).unwrap();

    for download in [false, true] {
        let store = Store::open(
            &dir.path().join(format!("shared-parent-{download}")),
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
        let checked = target.prepare_stage(cores.clone()).unwrap().run().unwrap();
        target.finish_stage(checked).unwrap();
        for tip in [left, right] {
            let (turn, outcome) = target.take_turn(tip).unwrap().unwrap().run();
            assert!(matches!(
                target.finish_turn(turn, outcome).unwrap(),
                EvaluationProgress::Missing(key) if key == parent
            ));
        }
        assert_eq!(target.waiting_keys[&parent], BTreeSet::from([left, right]));
        target.assert_waiting_index_consistent();

        let objects = vec![parent_core.clone()];
        if download {
            let lease = target
                .reserve_download(left, "127.0.0.1:3417".parse().unwrap(), vec![parent])
                .unwrap()
                .unwrap();
            let checked = target
                .prepare_download_stage(objects, left, &lease)
                .unwrap()
                .run()
                .unwrap();
            assert_eq!(
                target.finish_download(checked, left, &lease).unwrap(),
                Some(left)
            );
        } else {
            let checked = target.prepare_stage(objects).unwrap().run().unwrap();
            target.finish_stage(checked).unwrap();
        }

        // Inspect the tasks directly, before any scheduling or store probe.
        assert!(target.waiting_keys.is_empty());
        for tip in [left, right] {
            assert!(target.tasks[&tip].waiting.is_none());
        }
        target.assert_waiting_index_consistent();
    }
}

#[test]
fn staging_before_turn_finishes_does_not_reintroduce_a_wait() {
    let (mut source, signer, payments, dir) = setup();
    let tip = share(&mut source, &signer, &payments).0;
    let key = Key::new(Kind::Core, tip);
    let store = Store::open(
        &dir.path().join("stage-before-finish"),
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
    let (turn, outcome) = target.take_turn(tip).unwrap().unwrap().run();
    assert!(matches!(
        outcome,
        Ok(EvaluationProgress::Missing(missing)) if missing == key
    ));

    let core = Object::new(key, source.store.read(key).unwrap()).unwrap();
    let checked = target.prepare_stage(vec![core]).unwrap().run().unwrap();
    target.finish_stage(checked).unwrap();
    assert!(matches!(
        target.finish_turn(turn, outcome).unwrap(),
        EvaluationProgress::Pending
    ));

    assert!(target.tasks[&tip].waiting.is_none());
    assert!(target.waiting_keys.is_empty());
    target.assert_waiting_index_consistent();
    assert!(target.prepare_acquisition_continuation().unwrap().is_some());
}

#[test]
fn prepared_template_does_not_publish_after_native_head_changes() {
    let (mut node, wallet, payments, _dir) = setup();
    let prepared = crate::mining::WalletPreparation::new(&mut node, wallet.account())
        .unwrap()
        .run(&wallet, &payments)
        .unwrap()
        .resume(&mut node)
        .unwrap()
        .run(&wallet, &payments, |_, _, _, _| Ok(Transaction::empty()))
        .unwrap();
    let saved = node.store.wallet_catalogue().unwrap().unwrap();
    let head = node.chain.head_header().unwrap();
    let block = native_block(&node, &head, 200);
    node.chain
        .process_block(block, grin_chain::Options::MINE)
        .unwrap();
    assert!(matches!(prepared.finish(&mut node), Err(Error::View)));
    assert_eq!(node.store.wallet_catalogue().unwrap(), Some(saved.clone()));
    let refreshed = prepare_template(&mut node, &wallet, &payments, Transaction::empty()).unwrap();
    assert_eq!(refreshed.job.anchor.height, 1);
    assert_ne!(node.store.wallet_catalogue().unwrap(), Some(saved));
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

#[test]
fn native_winner_admitted_while_waiting_for_transaction_needs_no_download() {
    let (mut node, signer, payments, _dir) = setup();
    let winner = crate::mining::submission::tests::winning_template(&mut node, &signer, &payments);
    let transaction = Key::new(Kind::Transaction, winner.job.transaction_only);
    let (tip, mut objects) = share_objects(&winner);
    assert!(objects.iter().any(|object| object.key == transaction));
    objects.retain(|object| object.key != transaction);
    let staged = node.prepare_stage(objects).unwrap().run().unwrap();
    node.finish_stage(staged).unwrap();

    let missing = (0..16)
        .find_map(|_| {
            let (turn, outcome) = node.take_turn(tip).unwrap().unwrap().run();
            match node.finish_turn(turn, outcome).unwrap() {
                EvaluationProgress::Pending => None,
                EvaluationProgress::Missing(key) => Some(key),
                _ => panic!("noncanonical winner needs its transaction body"),
            }
        })
        .unwrap();
    assert_eq!(missing, transaction);

    node.chain
        .process_block(winner.block, grin_chain::Options::MINE)
        .unwrap();
    let peer = "192.0.2.1:3417".parse().unwrap();
    assert!(node.request_missing(tip, peer, missing).unwrap().is_none());

    let evaluation = (0..16)
        .find_map(|_| {
            let (turn, outcome) = node.take_turn(tip).unwrap().unwrap().run();
            assert!(!turn.has_native_winner());
            match node.finish_turn(turn, outcome).unwrap() {
                EvaluationProgress::Pending => None,
                EvaluationProgress::Ready(result) => Some(result),
                _ => panic!("canonical winner should complete using the Grin body"),
            }
        })
        .unwrap();
    assert!(evaluation
        .required
        .contains(&Key::new(Kind::RewardAppend, winner.job.reward_append)));
    assert!(!evaluation.required.contains(&transaction));
    assert_eq!(node.selected_tip(), Some(tip));
}
