use super::*;

impl Facts {
    pub(crate) fn financial(&self) -> Option<&Financial> {
        self.payout.as_ref().map(|state| &state.financial)
    }

    pub(crate) fn zero_fee_payout(&self) -> Option<&PayoutRecord> {
        self.zero_fee_plan().map(|plan| &plan.record)
    }

    pub(crate) fn replay_pins(&self) -> BTreeSet<Key> {
        self.leaves
            .keys()
            .copied()
            .chain(
                self.catalogues
                    .values()
                    .flat_map(|catalogue| catalogue.inventory.page_keys()),
            )
            .collect()
    }
}

impl<'a, 'v, S: Source> Validator<'a, 'v, S> {
    pub(crate) fn share_difficulty(&mut self, parent: &Parent, anchor: &Anchor) -> Result<u64> {
        let target = self.view.target(anchor)?.difficulty.to_num();
        self.share_difficulty_at(parent, anchor.height, target)
            .map(|(difficulty, _)| difficulty)
    }

    pub fn evaluate(self, tip: Id) -> Result<Evaluation> {
        self.evaluate_with_facts(tip)
            .map(|(evaluation, _)| evaluation)
    }

    pub(crate) fn evaluate_with_facts(mut self, tip: Id) -> Result<(Evaluation, Facts)> {
        let mut session = Session::new(tip, self.view.head.clone(), self.view.profile.pool_id);
        loop {
            if let Some(result) = session.advance(&mut self, usize::MAX)? {
                self.required.clear();
                return Ok((result, self.facts));
            }
        }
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
            reward_append: [0; 32],
            finder_reward: [0; 32],
        },
        header: Default::default(),
        native_target: difficulty,
        binding_job: [0; 32],
        bind_nonce: 0,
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
    let (node, _dir) = crate::node::tests::test_node(None);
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
                Parent::Root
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

struct Overlay<'a> {
    store: &'a crate::storage::Store,
    entries: BTreeMap<Key, Arc<[u8]>>,
    unavailable: std::cell::Cell<Option<Key>>,
    deny_pages: std::cell::Cell<bool>,
}
impl Source for Overlay<'_> {
    fn read(&self, key: Key) -> Result<Arc<[u8]>> {
        if key.kind == Kind::CouponPage
            && (self.deny_pages.get() || self.unavailable.get() == Some(key))
        {
            return Err(Error::Unavailable(key));
        }
        match self.entries.get(&key) {
            Some(bytes) => Ok(bytes.clone()),
            None => self.store.read(key),
        }
    }
}

#[test]
fn catalogue_scan_retains_descriptors_without_pages_and_resumes_interrupted_scans() {
    let (mut node, signer, payments, _dir) = crate::node::tests::setup();
    let (tip, _) = crate::node::tests::share(&mut node, &signer, &payments);
    let view = node.view().unwrap();
    let work =
        Work::verify(&node.store.read(Key::new(Kind::Core, tip)).unwrap(), &view).unwrap();
    let inventory: Inventory = decode(
        &node
            .store
            .read(Key::new(Kind::Inventory, work.job.inventory))
            .unwrap(),
    )
    .unwrap();
    let interrupted = Key::new(Kind::CouponPage, inventory.pages[1]);
    let completed = Key::new(Kind::CouponPage, inventory.pages[0]);
    let overlay = Overlay {
        store: &node.store,
        entries: BTreeMap::new(),
        unavailable: std::cell::Cell::new(Some(interrupted)),
        deny_pages: std::cell::Cell::new(false),
    };
    let mut validator =
        Validator::bounded(&overlay, &view, node.limits.clone(), node.cancel.clone());
    assert!(matches!(
        validator.inventory(&work),
        Err(Error::Unavailable(key)) if key == interrupted
    ));
    overlay.unavailable.set(Some(completed));
    let checked = validator.inventory(&work).unwrap();
    assert_eq!(checked.inventory, inventory);
    let retained: BTreeSet<_> = validator.retention_keys().collect();
    assert!(retained.contains(&Key::new(Kind::Inventory, work.job.inventory)));
    assert!(retained.iter().all(|key| key.kind != Kind::CouponPage));

    overlay.unavailable.set(None);
    let payout = validator
        .plan(&Parent::Receipt(tip), &view.head, 0)
        .unwrap();
    assert_eq!(payout.record.accounts[0].inventory, work.job.inventory);
    assert!(validator
        .dependencies()
        .unwrap()
        .iter()
        .all(|key| key.kind != Kind::CouponPage));
}

#[test]
fn revised_catalogue_reuses_page_points_and_recertifies_evicted_payloads() {
    let (mut node, signer, payments, _dir) = crate::node::tests::setup();
    let (tip, _) = crate::node::tests::share(&mut node, &signer, &payments);
    let view = node.view().unwrap();
    let work =
        Work::verify(&node.store.read(Key::new(Kind::Core, tip)).unwrap(), &view).unwrap();
    let mut renewed_work = work.clone();
    renewed_work.job.inventory_revision += 1;
    let mut revised: Inventory = decode(
        &node
            .store
            .read(Key::new(Kind::Inventory, work.job.inventory))
            .unwrap(),
    )
    .unwrap();
    revised.pages.rotate_left(1);
    let inventory = crate::storage::Object::content(&revised).unwrap();
    let mut revised_work = work.clone();
    revised_work.job.inventory = inventory.key.id;
    let overlay = Overlay {
        store: &node.store,
        entries: BTreeMap::from([(inventory.key, inventory.bytes)]),
        unavailable: std::cell::Cell::new(None),
        deny_pages: std::cell::Cell::new(false),
    };
    let mut validator =
        Validator::bounded(&overlay, &view, node.limits.clone(), node.cancel.clone());
    let original = validator.inventory(&work).unwrap();
    overlay.deny_pages.set(true);
    let reused = validator.inventory(&revised_work).unwrap();
    assert_eq!(reused.inventory, revised);
    assert!(reused
        .inventory
        .page_keys()
        .all(|key| validator.acquired.contains(&key)));

    overlay.deny_pages.set(false);
    let slot = CouponSlot {
        page: revised.pages[0],
        index: 0,
    };
    let page_key = Key::new(Kind::CouponPage, slot.page);
    let material = validator.coupon(slot).unwrap();
    validator.facts.drop_payloads(Kind::CouponPage, None);
    validator.reset_dependencies();
    assert_eq!(
        validator.coupon(slot).unwrap().coupon_id,
        material.coupon_id
    );
    overlay.deny_pages.set(true);
    validator.reset_dependencies();
    assert!(matches!(
        validator.coupon(slot),
        Err(Error::Unavailable(key)) if key == page_key
    ));

    validator.reset_dependencies();
    validator.facts.drop_payloads(Kind::Inventory, None);
    let renewed = validator.inventory(&renewed_work).unwrap();
    assert_eq!(renewed.inventory, original.inventory);
    let descriptor = Key::new(Kind::Inventory, renewed_work.job.inventory);
    let retained: BTreeSet<_> = validator.retention_keys().collect();
    assert!(retained.contains(&descriptor));
    assert!(retained.iter().all(|key| key.kind != Kind::CouponPage));
}

#[test]
fn catalogue_rejects_duplicate_commitments() {
    let (mut node, signer, payments, _dir) = crate::node::tests::setup();
    let (tip, _) = crate::node::tests::share(&mut node, &signer, &payments);
    let view = node.view().unwrap();
    let work =
        Work::verify(&node.store.read(Key::new(Kind::Core, tip)).unwrap(), &view).unwrap();
    let mut duplicate_work = work;
    let mut inventory: Inventory = decode(
        &node
            .store
            .read(Key::new(Kind::Inventory, duplicate_work.job.inventory))
            .unwrap(),
    )
    .unwrap();
    inventory.pages[1] = inventory.pages[0];
    let object = crate::storage::Object::content(&inventory).unwrap();
    duplicate_work.job.inventory = object.key.id;
    let overlay = Overlay {
        store: &node.store,
        entries: BTreeMap::from([(object.key, object.bytes)]),
        unavailable: std::cell::Cell::new(None),
        deny_pages: std::cell::Cell::new(false),
    };
    let mut validator =
        Validator::bounded(&overlay, &view, node.limits.clone(), node.cancel.clone());
    assert!(matches!(
        validator.inventory(&duplicate_work),
        Err(Error::CandidateRejected("inventory C/E uniqueness"))
    ));
}

#[test]
fn candidate_data_errors_do_not_reclassify_source_integrity_or_assigned_targets() {
    struct Data(Option<Arc<[u8]>>);
    impl Source for Data {
        fn read(&self, key: Key) -> Result<Arc<[u8]>> {
            match key.kind {
                Kind::Core => self
                    .0
                    .clone()
                    .ok_or(Error::Invalid("stored object corruption")),
                _ => Err(Error::Unavailable(key)),
            }
        }
    }
    let (mut node, _dir) = crate::node::tests::test_node(None);
    let parent = node.chain.head_header().unwrap();
    let mut header =
        crate::native::native_bytes(&crate::node::tests::native_block(&node, &parent, 1).header)
            .unwrap();
    header.truncate(1);
    let job = Job {
        pool_id: node.profile.pool_id,
        anchor: node.view().unwrap().head,
        timestamp: 0,
        parent: Parent::Root,
        account: [0; 33],
        inventory: [0; 32],
        inventory_revision: 0,
        difficulty: 1,
        uncles: List(vec![]),
        transaction_only: [0; 32],
        finder_reward: [0; 32],
        reward_append: [0; 32],
    };
    let malformed = Core {
        header: Blob(header),
        job,
        signature: [0; 64],
        bind_nonce: 0,
        binding_path: List(vec![]),
    };
    let work_id = malformed.work_id();
    let view = node.view().unwrap();
    let local = Validator::bounded(
        &Data(None),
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
        &Data(Some(encode(&malformed).unwrap().into())),
        &view,
        node.limits.clone(),
        node.cancel.clone(),
    )
    .evaluate(work_id);
    assert!(matches!(candidate, Err(Error::CandidateRejected(_))));
    drop(view);

    let wallet_dir = tempfile::tempdir().unwrap();
    let payments =
        crate::wallet::payments::Payments::create(wallet_dir.path(), crate::wallet::payments::tests::Offline)
            .unwrap();
    let signer = payments.signer().unwrap();
    node.store.bind_wallet(signer.account()).unwrap();
    node.publish_snapshot().unwrap();
    use crate::node::tests::{mine_template, prepare_template, rebind_template};
    let mut template = prepare_template(
        &mut node,
        &signer,
        &payments,
        grin_core::core::Transaction::empty(),
    )
    .unwrap();
    rebind_template(&node, &signer, &mut template, |template| {
        template.job.difficulty += 1
    });
    let (tip, objects) = mine_template(&mut template);
    let core = objects
        .into_iter()
        .find(|obj| obj.key.kind == Kind::Core)
        .unwrap()
        .bytes;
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
fn sessions_keep_completed_checks_across_native_extensions_and_rebase_after_forks() {
    use crate::node::tests::{native_block, share};

    let (mut node, signer, payments, _dir) = crate::node::tests::setup();
    node.profile.extend_finance_fixture(10);
    let (tip, template) = share(&mut node, &signer, &payments);
    let origin = node.view().unwrap().head;
    let facts = node.verified_facts(&origin).unwrap();
    let mut session = Session::new(tip, origin, node.profile.pool_id);
    session.seed(facts);
    let advance = |node: &crate::node::Node,
                   parent: &mut grin_core::core::BlockHeader,
                   child: u32| {
        let block = native_block(node, parent, child);
        *parent = block.header.clone();
        node.chain
            .process_block(block, grin_chain::Options::MINE)
            .unwrap();
    };
    let mut parent = node.chain.genesis().clone();
    advance(&node, &mut parent, 97_001);
    let stale = node.view().unwrap();
    advance(&node, &mut parent, 97_002);
    assert!(matches!(
        session.rebase(&stale),
        Err(Error::NativeUnavailable(_))
    ));
    assert!(session.facts().completed.contains_key(&tip));
    let current = node.view().unwrap();
    assert!(matches!(
        session
            .poll(&node.store, &current, node.limits.clone(), node.cancel.clone(), 64)
            .unwrap(),
        EvaluationProgress::Ready(_)
    ));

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
    let genesis = node.chain.genesis().clone();
    parent = genesis;
    for child in 400..403 {
        advance(&node, &mut parent, child);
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
