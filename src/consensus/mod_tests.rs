use super::*;

impl Facts {
    pub(crate) fn financial(&self) -> Option<&Financial> {
        self.payout.as_ref().map(|state| &state.financial)
    }
}

pub(super) fn seed_payout_work(
    facts: &mut Facts,
    pool_id: Id,
    n: u8,
    anchor: &Anchor,
    parent: Parent,
    difficulty: u64,
    uncles: Vec<Id>,
) {
    let id = [n; 32];
    let work = Work {
        id,
        job: Job {
            pool_id,
            anchor: anchor.clone(),
            timestamp: 0,
            parent,
            account: [n; 33],
            inventory: id,
            inventory_revision: 0,
            difficulty,
            uncles: List(uncles),
            transaction_only: [0; 32],
            tx_offset: [0; 32],
            reward_append: [0; 32],
            finder_value: 1,
            finder_reward: [0; 32],
        },
        header: Default::default(),
        native_target: difficulty,
    };
    facts.work.insert(id, Arc::new(work));
    facts.targets.insert(
        id,
        Trace::target(
            id,
            native::RetargetEvidence {
                primaries: 1,
                uncle_frames: 0,
            },
        ),
    );
    let key = Key::new(Kind::Core, id);
    facts.loaded.insert(key, Arc::from([n]));
    facts.leaves.insert(key, Trace::leaf(key, id));
    facts.payload_bytes += 1;
}

#[test]
fn payout_boundary_clips_primaries_and_uncles() {
    let (node, _signer, _payments, _dir) = crate::node::tests::setup();
    let view = node.view().unwrap();
    let mut facts = Facts::default();
    for (n, difficulty) in [(1, 7), (2, 4), (3, 6)] {
        seed_payout_work(
            &mut facts,
            view.profile.pool_id,
            n,
            &view.head,
            if n == 3 {
                Parent::Receipt([1; 32])
            } else {
                Parent::Root(view.head.clone())
            },
            difficulty,
            if n == 3 { vec![[2; 32]] } else { vec![] },
        );
    }
    for (slots, work, expected) in [
        (4, 0, vec![]),
        (8, 10, vec![([3; 32], 0, 6), ([2; 32], 1, 4)]),
        (3, 9, vec![([3; 32], 0, 6), ([2; 32], 1, 3)]),
        (
            3,
            12,
            vec![([3; 32], 0, 6), ([2; 32], 1, 4), ([1; 32], 0, 2)],
        ),
    ] {
        let mut validator =
            Validator::bounded(&node.store, &view, node.limits.clone(), node.cancel.clone());
        validator.seed(&facts);
        let entries = validator
            .payout_contributions(&Parent::Receipt([3; 32]), view.head.height, slots, work)
            .unwrap();
        assert_eq!(
            entries
                .iter()
                .map(|(work, class, credited)| (work.id(), *class, *credited))
                .collect::<Vec<_>>(),
            expected
        );
    }
}

#[test]
fn catalogue_scan_does_not_cache_or_pin_unselected_coupon_material() {
    let (mut node, signer, payments, _dir) = crate::node::tests::setup();
    let (tip, _) = crate::node::tests::share(&mut node, &signer, &payments);
    let view = node.view().unwrap();
    let work = Work::verify(&node.store.read(Key::new(Kind::Core, tip)).unwrap(), &view).unwrap();
    let mut validator =
        Validator::bounded(&node.store, &view, node.limits.clone(), node.cancel.clone());
    let checked = validator.inventory(&work).unwrap();
    assert!(validator
        .facts
        .catalogues
        .contains_key(&id(&checked.inventory).unwrap()));
    assert!(validator.facts.catalogue_scan.is_none());
    assert!(validator.facts.material.is_empty());
    assert!(!validator
        .facts
        .loaded
        .keys()
        .any(|key| key.kind == Kind::CouponPage));
    assert!(!validator
        .required
        .iter()
        .any(|key| key.kind == Kind::CouponPage));
    assert!(
        validator
            .acquired
            .iter()
            .any(|key| key.kind == Kind::CouponPage),
        "scanned pages remain tracked until relay publication"
    );
    // Payout still records the pages it actually uses for replay.
    let payout = validator
        .plan(&Parent::Receipt(tip), &view.head, 0)
        .unwrap();
    assert_eq!(payout.record.accounts[0].inventory, work.job.inventory);
    assert!(validator
        .required
        .iter()
        .any(|key| key.kind == Kind::CouponPage));
    assert!(validator
        .retention_keys()
        .all(|key| key.kind != Kind::CouponPage));
}

#[test]
fn interrupted_and_revised_catalogues_reuse_verified_page_points() {
    use std::cell::Cell;
    let (mut node, signer, payments, _dir) = crate::node::tests::setup();
    let (tip, _) = crate::node::tests::share(&mut node, &signer, &payments);
    let view = node.view().unwrap();
    let work = Work::verify(&node.store.read(Key::new(Kind::Core, tip)).unwrap(), &view).unwrap();
    struct Interrupted<'a> {
        store: &'a crate::storage::Store,
        revisions: BTreeMap<Key, Arc<[u8]>>,
        reads: Cell<usize>,
        stop: Cell<bool>,
    }
    impl Source for Interrupted<'_> {
        fn read(&self, key: Key) -> Result<Arc<[u8]>> {
            if key.kind == Kind::CouponPage {
                if self.stop.get() && self.reads.get() == 5 {
                    return Err(Error::Unavailable(key));
                }
                self.reads.set(self.reads.get() + 1);
            }
            match self.revisions.get(&key) {
                Some(bytes) => Ok(bytes.clone()),
                None => self.store.read(key),
            }
        }
    }
    let key = Key::new(Kind::Inventory, work.job.inventory);
    let mut renewed_work = work.clone();
    renewed_work.job.inventory_revision += 1;
    let mut revised: Inventory = decode(&node.store.read(key).unwrap()).unwrap();
    revised.pages.rotate_left(1);
    let inventory = crate::storage::Object::content(&revised).unwrap();
    let mut revised_work = work.clone();
    revised_work.job.inventory = inventory.key.id;
    let source = Interrupted {
        store: &node.store,
        revisions: [(inventory.key, inventory.bytes)].into(),
        reads: Cell::new(0),
        stop: Cell::new(true),
    };
    let mut validator =
        Validator::bounded(&source, &view, node.limits.clone(), node.cancel.clone());
    assert!(matches!(
        validator.inventory(&work),
        Err(Error::Unavailable(_))
    ));
    assert_eq!(validator.facts.catalogue_scan.as_ref().unwrap().next, 5);
    assert!(validator.facts.material.is_empty());
    source.stop.set(false);
    let original = validator.inventory(&work).unwrap();
    let pages = original.inventory.pages.len();
    assert_eq!(
        source.reads.get(),
        pages,
        "completed scratch pages must not be read again"
    );
    assert!(validator.facts.catalogue_scan.is_none());
    assert!(validator.facts.material.is_empty());
    assert_eq!(validator.facts.coupon_pages.len(), pages);
    validator.acquired.clear();
    let revised_facts = validator.inventory(&revised_work).unwrap();
    let reused = &revised_facts.inventory;
    assert_eq!(reused, &revised);
    assert!(reused.page_keys().all(|key| validator.acquired.contains(&key)));
    assert_eq!(
        source.reads.get(),
        pages,
        "a new catalogue scans the reused pages' points without reading their payloads"
    );

    let slot = CouponSlot {
        page: reused.pages[0],
        index: 0,
    };
    let key = Key::new(Kind::CouponPage, slot.page);
    let material = validator.coupon(slot).unwrap();
    assert_eq!(validator.facts.material.len(), 1);
    assert_eq!(source.reads.get(), pages + 1);
    validator.facts.drop_payloads(Kind::CouponPage, None);
    assert!(Arc::ptr_eq(&material, &validator.coupon(slot).unwrap()));
    assert_eq!(source.reads.get(), pages + 1);

    // A new dependency set must still certify the page before using the leaf.
    validator.reset_dependencies();
    assert!(Arc::ptr_eq(&material, &validator.coupon(slot).unwrap()));
    assert_eq!(source.reads.get(), pages + 2);
    assert!(validator.required.contains(&key));
    assert!(!validator.facts.loaded.contains_key(&key));

    validator.reset_dependencies();
    validator.facts.drop_payloads(Kind::Inventory, None);
    let renewed = validator.inventory(&renewed_work).unwrap();
    assert!(Arc::ptr_eq(&original, &renewed));
    let descriptor = Key::new(Kind::Inventory, renewed_work.job.inventory);
    assert!(validator.required.contains(&descriptor));
    assert!(!validator.facts.loaded.contains_key(&descriptor));
    assert_eq!(
        validator.retention_keys().collect::<BTreeSet<_>>(),
        BTreeSet::from([descriptor])
    );
}

#[test]
fn catalogue_scratch_still_rejects_duplicate_commitments() {
    let (mut node, signer, payments, _dir) = crate::node::tests::setup();
    let (tip, _) = crate::node::tests::share(&mut node, &signer, &payments);
    let view = node.view().unwrap();
    let mut work =
        Work::verify(&node.store.read(Key::new(Kind::Core, tip)).unwrap(), &view).unwrap();
    let mut inventory: Inventory = decode(
        &node
            .store
            .read(Key::new(Kind::Inventory, work.job.inventory))
            .unwrap(),
    )
    .unwrap();
    inventory.pages[1] = inventory.pages[0];
    let object = crate::storage::Object::content(&inventory).unwrap();
    work.job.inventory = object.key.id;
    struct Overlay<'a> {
        store: &'a crate::storage::Store,
        entries: BTreeMap<Key, Arc<[u8]>>,
    }
    impl Source for Overlay<'_> {
        fn read(&self, key: Key) -> Result<Arc<[u8]>> {
            self.entries
                .get(&key)
                .cloned()
                .map(Ok)
                .unwrap_or_else(|| self.store.read(key))
        }
    }
    let overlay = Overlay {
        store: &node.store,
        entries: [(object.key, object.bytes)].into(),
    };
    let mut validator =
        Validator::bounded(&overlay, &view, node.limits.clone(), node.cancel.clone());
    assert!(matches!(
        validator.inventory(&work),
        Err(Error::CandidateRejected("inventory C/E uniqueness"))
    ));
    assert!(validator.facts.catalogues.is_empty());
}

#[test]
fn optional_candidate_closures_are_scoped() {
    use std::cell::Cell;
    let (mut left, signer, payments, dir) = crate::node::tests::setup();
    let mut right = crate::node::Node::start(
        left.chain.clone(),
        left.profile.clone(),
        crate::storage::Store::open(
            &dir.path().join("scope-right"),
            left.profile.pool_id,
            crate::storage::StorageLimits::default(),
        )
        .unwrap(),
        left.limits.clone(),
        crate::node::tests::synchronized(),
    )
    .unwrap();
    let (a, left_job) = crate::node::tests::share(&mut left, &signer, &payments);
    let b = crate::node::tests::share(&mut right, &signer, &payments).0;
    struct Both<'a> {
        left: &'a crate::storage::Store,
        right: &'a crate::storage::Store,
        missing: Cell<Option<Key>>,
    }
    impl Source for Both<'_> {
        fn read(&self, key: Key) -> Result<Arc<[u8]>> {
            if self.missing.get() == Some(key) {
                return Err(Error::Unavailable(key));
            }
            match self.left.read(key) {
                Err(Error::Unavailable(_)) => self.right.read(key),
                result => result,
            }
        }
    }
    let source = Both {
        left: &left.store,
        right: &right.store,
        missing: Cell::new(None),
    };
    let view = left.view().unwrap();
    let fresh = |tip| {
        Validator::bounded(&source, &view, left.limits.clone(), left.cancel.clone())
            .evaluate(tip)
            .unwrap()
    };
    let expected_a = fresh(a).required;
    let expected_b = fresh(b).required;
    assert!(
        expected_a.intersection(&expected_b).next().is_some(),
        "exercise shared dependencies"
    );
    let mut validator =
        Validator::bounded(&source, &view, left.limits.clone(), left.cancel.clone());
    assert_eq!(
        validator.evaluate_candidate(a).unwrap().required,
        expected_a
    );
    assert_eq!(
        validator.evaluate_candidate(b).unwrap().required,
        expected_b
    );
    assert_eq!(
        validator.evaluate_candidate(a).unwrap().required,
        expected_a,
        "reverse order replays shared trace dependencies"
    );

    // Fail after reading authentic candidate material; a later candidate must
    // not retain even one dependency unique to this failed attempt.
    let missing = Key::new(Kind::Finder, left_job.job.finder_reward);
    source.missing.set(Some(missing));
    let mut validator =
        Validator::bounded(&source, &view, left.limits.clone(), left.cancel.clone());
    assert!(matches!(validator.evaluate_candidate(a),Err(Error::Unavailable(key)) if key==missing));
    assert!(validator.required.contains(&Key::new(Kind::Core, a)));
    source.missing.set(None);
    assert_eq!(
        validator.evaluate_candidate(b).unwrap().required,
        expected_b
    );
    assert!(
        validator.required.is_empty(),
        "result owns the completed closure"
    );
}

#[test]
fn historical_overrun_caches_completed_results_before_yielding() {
    let (node, _signer, _payments, _dir) = crate::node::tests::setup();
    let view = node.view().unwrap();
    let tree = node.chain.txhashset();
    let (send, receive) = std::sync::mpsc::sync_channel(1);
    let blocker = std::thread::spawn(move || {
        let _lock = tree.write();
        send.send(()).unwrap();
        std::thread::sleep(std::time::Duration::from_millis(180));
    });
    receive.recv().unwrap();
    let limits = Limits {
        duration: std::time::Duration::from_millis(50),
    };
    let mut validator = Validator::bounded(&node.store, &view, limits, node.cancel.clone());
    let commitment = grin_util::secp::pedersen::Commitment([7; 33]);
    assert!(matches!(
        validator.historical_unspent_many(&view.head, &[commitment]),
        Err(Error::EvaluationTime)
    ));
    blocker.join().unwrap();
    assert!(validator.facts.historical.contains_key(&(
        view.head.height,
        view.head.hash,
        commitment.0
    )));
    validator.budget.resume();
    validator
        .historical_unspent_many(&view.head, &[commitment])
        .unwrap();
}

#[test]
fn typed_candidate_rejection_does_not_reclassify_source_integrity() {
    struct Data {
        bytes: Option<Arc<[u8]>>,
    }
    impl Source for Data {
        fn read(&self, key: Key) -> Result<Arc<[u8]>> {
            match key.kind {
                Kind::Core => self
                    .bytes
                    .clone()
                    .ok_or(Error::Invalid("stored object corruption")),
                _ => Err(Error::Unavailable(key)),
            }
        }
    }
    let malformed = Core {
        header: Blob(vec![1]),
        job: Blob(vec![1]),
        signature: [0; 64],
    };
    let work_id = malformed.work_id();
    let (node, _, _, _dir) = crate::node::tests::setup();
    let view = node.view().unwrap();
    let local = Validator::bounded(
        &Data { bytes: None },
        &view,
        node.limits.clone(),
        node.cancel.clone(),
    )
    .evaluate(work_id);
    assert!(matches!(
        local,
        Err(Error::Invalid("stored object corruption"))
    ));
    let candidate = Validator::bounded(
        &Data {
            bytes: Some(encode(&malformed).unwrap().into()),
        },
        &view,
        node.limits.clone(),
        node.cancel.clone(),
    )
    .evaluate(work_id);
    assert!(matches!(candidate, Err(Error::CandidateRejected(_))));
    for error in [
        Error::View,
        Error::NativeUnavailable("history".into()),
        Error::Capacity("budget"),
        Error::Cancelled,
    ] {
        assert!(!matches!(
            native::candidate_data_error(error),
            Error::CandidateRejected(_)
        ));
    }
}

#[test]
fn wrong_assigned_target_is_candidate_owned_but_its_source_binding_is_not() {
    let (mut node, signer, payments, _dir) = crate::node::tests::setup();
    let template = crate::node::tests::prepare_template(
        &mut node,
        &signer,
        &payments,
        grin_core::core::Transaction::empty(),
    )
    .unwrap();
    let mut job = template.job;
    job.difficulty += 1;
    let signature = signer.sign_job(&job).unwrap();
    let mut header = template.block.header;
    header.total_kernel_offset =
        grin_keychain::BlindingFactor::from_slice(&job.offset(&signature).unwrap());
    grin_core::pow::pow_size(
        &mut header,
        grin_core::pow::Difficulty::from_num(job.difficulty),
        grin_core::global::proofsize(),
        grin_core::global::min_edge_bits(),
    )
    .unwrap();
    let header = native::native_bytes(&header).unwrap();
    let tip = hash("WORK_ID", &header);
    let core = encode(&Core {
        header: Blob(header),
        job: Blob(encode(&job).unwrap()),
        signature,
    })
    .unwrap();
    Work::verify(&core, &node.view().unwrap()).unwrap();
    let stage = node
        .prepare_stage(vec![crate::storage::Object::new(
            Key::new(Kind::Core, tip),
            core,
        )
        .unwrap()])
        .unwrap()
        .run()
        .unwrap();
    node.finish_stage(stage).unwrap();
    let view = node.view().unwrap();
    let evaluate = || {
        Validator::bounded(&node.store, &view, node.limits.clone(), node.cancel.clone())
            .evaluate(tip)
    };
    assert!(matches!(
        evaluate(),
        Err(Error::CandidateRejected("assigned target"))
    ));
    node.store
        .runtime()
        .corrupt_object_payload_for_test(
            crate::storage::sharechain::RoutingKey {
                kind: Kind::Core as u8,
                id: tip,
            },
            None,
        )
        .unwrap();
    assert!(matches!(
        evaluate(),
        Err(Error::Invalid("stored object digest"))
    ));
}

#[test]
fn completed_check_reloads_the_exact_finder_reward() {
    let (mut source, signer, payments, _dir) =
        crate::node::tests::setup_with_difficulty(Some(10_240));
    let (tip, _) = crate::node::tests::losing_share_with_transaction(
        &mut source,
        &signer,
        &payments,
        grin_core::core::Transaction::empty(),
        None,
    );
    let (mut target, _, _, _target_dir) = crate::node::tests::setup_with_difficulty(Some(10_240));
    let view = source.view().unwrap();
    let (evaluation, _) = Validator::bounded(
        &source.store,
        &view,
        source.limits.clone(),
        source.cancel.clone(),
    )
    .evaluate_with_facts(tip)
    .unwrap();
    let objects: Vec<_> = evaluation
        .required
        .iter()
        .map(|key| crate::storage::Object::new(*key, source.store.read(*key).unwrap()).unwrap())
        .collect();
    target.store.stage_checked(&objects).unwrap();
    // Transfer the pages that each required inventory owns.
    for inventory in evaluation
        .required
        .iter()
        .filter(|key| key.kind == Kind::Inventory)
    {
        let inventory: Inventory = decode(&source.store.read(*inventory).unwrap()).unwrap();
        for key in inventory.page_keys() {
            target
                .store
                .stage_checked(&[
                    crate::storage::Object::new(key, source.store.read(key).unwrap()).unwrap(),
                ])
                .unwrap();
        }
    }
    let view = target.view().unwrap();
    let mut validator = Validator::bounded(
        &target.store,
        &view,
        target.limits.clone(),
        target.cancel.clone(),
    );
    validator.full_check(tip).unwrap();
    let certificate = Trace::join(validator.traces.iter().cloned());
    let job = validator.facts.work(tip).unwrap().job();
    let transaction = Key::new(Kind::Transaction, job.transaction_only);
    let finder = Key::new(Kind::Finder, job.finder_reward);
    let witness = Key::new(Kind::RewardAppend, job.reward_append);
    let core = Key::new(Kind::Core, tip);
    let before = validator.facts.payload_bytes;
    let exact = validator.facts.loaded[&finder].clone();
    let digest = crate::storage::sharechain::physical_digest(&exact);
    let witness_bytes = validator.facts.loaded[&witness].len();
    let anchors = validator.facts.parent_peaks.clone();
    validator.compact_after_check(tip);
    assert_eq!(
        validator.facts.payload_bytes,
        before - exact.len() - witness_bytes
    );
    assert!(!validator.facts.loaded.contains_key(&finder));
    assert!(validator.facts.leaves.contains_key(&finder));
    assert!(!validator.facts.loaded.contains_key(&witness));
    assert!(validator.facts.leaves.contains_key(&witness));
    assert!(!validator.facts.leaves.contains_key(&transaction));
    validator.full_check(tip).unwrap();
    assert_eq!(anchors.len(), 1);
    let (key, parent) = anchors.iter().next().unwrap();
    assert!(Arc::ptr_eq(parent, &validator.facts.parent_peaks[key]));
    assert!(validator.facts.loaded.contains_key(&core));
    assert_eq!(validator.facts.object_digest(finder), Some(digest));
    validator.compact_after_check(tip);
    let facts = validator.facts.clone();
    drop(validator);
    drop(view);
    assert_eq!(target.store.read_certified(finder, digest).unwrap(), exact);
    let view = target.view().unwrap();
    let mut validator = Validator::bounded(
        &target.store,
        &view,
        target.limits.clone(),
        target.cancel.clone(),
    );
    validator.seed(&facts);
    validator.require(&certificate).unwrap();
    assert!(validator.required.contains(&finder));
    assert!(!validator.facts.loaded.contains_key(&finder));
    assert_eq!(validator.read(finder).unwrap(), exact);
}

#[test]
fn stale_native_view_keeps_completed_checks_for_the_next_extension() {
    use crate::node::tests::{native_block, setup, share};

    let (mut node, signer, payments, _dir) = setup();
    let tip = share(&mut node, &signer, &payments).0;
    let origin = node.view().unwrap().head;
    let facts = node.verified_facts(&origin).unwrap();
    let certificate = facts.completed.get(&tip).unwrap();
    let mut session = Session::new(tip, origin, node.profile.pool_id);
    session.seed(facts);

    let advance = |child| {
        let parent = node.chain.head_header().unwrap();
        let block = native_block(&node, &parent, child);
        node.chain
            .process_block(block, grin_chain::Options::MINE)
            .unwrap();
    };
    advance(97_001);
    let stale = node.view().unwrap();
    advance(97_002);
    assert!(matches!(
        session.rebase(&stale),
        Err(Error::NativeUnavailable(_))
    ));
    assert!(Arc::ptr_eq(
        session.facts().completed.get(&tip).unwrap(),
        certificate
    ));

    let current = node.view().unwrap();
    assert!(matches!(
        session
            .poll(&node.store, &current, node.limits.clone(), node.cancel.clone(), 64)
            .unwrap(),
        EvaluationProgress::Ready(_)
    ));
}

#[test]
fn session_rebases_and_publishes_after_a_later_native_fork() {
    let (mut node, signer, payments, _dir) = crate::node::tests::setup();
    node.profile.extend_finance_fixture(10);
    let (tip, template) = crate::node::tests::share(&mut node, &signer, &payments);
    let genesis = node.chain.genesis().clone();
    let mut parent = genesis.clone();
    for child in 300..302 {
        let block = crate::node::tests::native_block(&node, &parent, child);
        parent = block.header.clone();
        node.chain
            .process_block(block, grin_chain::Options::MINE)
            .unwrap();
    }
    let view = node.view().unwrap();
    let mut session = Session::new(tip, view.head.clone(), view.profile.pool_id);
    let limits = node.limits.clone();
    for _ in 0..3 {
        assert!(matches!(
            session
                .poll(
                    &node.store,
                    &view,
                    limits.clone(),
                    node.cancel.clone(),
                    1
                )
                .unwrap(),
            EvaluationProgress::Pending
        ));
    }
    let finder = Key::new(Kind::Finder, template.job.finder_reward);
    let digest = session.facts().object_digest(finder).unwrap();
    session.clear_native_winner();
    let old = view.head.clone();
    drop(view);
    parent = genesis;
    for child in 400..403 {
        let block = crate::node::tests::native_block(&node, &parent, child);
        parent = block.header.clone();
        node.chain
            .process_block(block, grin_chain::Options::MINE)
            .unwrap();
    }
    let view = node.view().unwrap();
    assert!(matches!(view.anchor(&old), Err(Error::View)));
    session.rebase(&view).unwrap();
    assert_eq!(session.facts().object_digest(finder), Some(digest));
    let evaluation = loop {
        match session
            .poll(
                &node.store,
                &view,
                limits.clone(),
                node.cancel.clone(),
                1,
            )
            .unwrap()
        {
            EvaluationProgress::Ready(result) => break result,
            EvaluationProgress::Pending => session.clear_native_winner(),
            _ => panic!("cached common-ancestor share could not be evaluated"),
        }
    };
    assert!(evaluation.required.contains(&finder));
    let anchor = view.head.clone();
    drop(view);
    let revision = node.store.fence(&anchor).unwrap();
    node.store
        .promote_replacing(&revision, &evaluation, true, None)
        .unwrap();
    assert_eq!(node.store.revision().unwrap().unwrap().tip, Some(tip));
}

#[test]
fn completed_certificates_replay_without_retaining_historical_bodies() {
    let (mut node, signer, payments, _dir) =
        crate::node::tests::setup_with_difficulty(Some(10_240));
    let (tip, _) = crate::node::tests::losing_share_with_transaction(
        &mut node,
        &signer,
        &payments,
        grin_core::core::Transaction::empty(),
        None,
    );
    let view = node.view().unwrap();
    let (evaluation, facts) =
        Validator::bounded(&node.store, &view, node.limits.clone(), node.cancel.clone())
            .evaluate_with_facts(tip)
            .unwrap();
    assert!(!facts.loaded.keys().any(|key| matches!(
        key.kind,
        Kind::Transaction | Kind::Finder | Kind::RewardAppend
    )));
    let mut replay =
        Validator::bounded(&node.store, &view, node.limits.clone(), node.cancel.clone());
    replay.seed(&facts);
    let result = replay.evaluate_candidate(tip).unwrap();
    assert_eq!(result.required, evaluation.required);
    assert!(!replay.facts.loaded.keys().any(|key| matches!(
        key.kind,
        Kind::Transaction | Kind::Finder | Kind::RewardAppend
    )));

    let witness = Key::new(
        Kind::RewardAppend,
        facts.work(tip).unwrap().job().reward_append,
    );
    let (bytes, digest) = node.store.read_with_digest(witness).unwrap();
    assert_eq!(
        node.store.check_certified(witness, digest).unwrap(),
        bytes.len()
    );
    assert_eq!(node.store.read_certified(witness, digest).unwrap(), bytes);
    assert!(matches!(
        node.store.check_certified(witness, [0; 32]),
        Err(Error::Invalid("stored object digest"))
    ));
    node.store
        .runtime()
        .corrupt_object_payload_for_test(crate::storage::route(witness), None)
        .unwrap();
    replay.seed(&facts);
    assert!(matches!(
        replay.load(witness),
        Err(Error::Invalid("stored object digest"))
    ));
    assert!(matches!(
        replay.evaluate_candidate(tip),
        Err(Error::Invalid("stored object digest"))
    ));
}

#[test]
fn cached_payout_replays_retarget_cores_outside_its_receipts() {
    let (mut node, signer, payments, _dir) = crate::node::tests::setup();
    let (older, _) = crate::node::tests::share(&mut node, &signer, &payments);
    let (tip, _) = crate::node::tests::share(&mut node, &signer, &payments);
    // The current share occupies the only receipt position in this plan.
    node.profile.set_receipt_windows(1);
    let view = node.view().unwrap();
    let parent = Parent::Receipt(tip);
    let validator =
        || Validator::bounded(&node.store, &view, node.limits.clone(), node.cancel.clone());
    let mut original = validator();
    let expected = original.plan(&parent, &view.head, 0).unwrap();
    assert!(expected.record.receipts.is_empty());
    assert_eq!(
        original.required,
        BTreeSet::from([Key::new(Kind::Core, older), Key::new(Kind::Core, tip)])
    );

    original.facts.drop_payloads(Kind::Core, None);
    let mut replay = validator();
    replay.seed(&original.facts);
    assert_eq!(
        replay.plan(&parent, &view.head, 0).unwrap().record,
        expected.record
    );
    assert_eq!(replay.required, original.required);
}
