use super::*;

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

    pub(crate) fn evaluate_with_facts(self, tip: Id) -> Result<(Evaluation, Facts)> {
        self.state.budget().check()?;
        let mut session = Session::new(tip, self.view.head.clone(), self.view.profile.pool_id);
        session.seed(&self.state.facts);
        loop {
            match session.poll(
                self.source,
                self.view,
                Limits::default(),
                Arc::default(),
                usize::MAX,
            )? {
                EvaluationProgress::Ready(result) => {
                    return Ok((*result, session.facts().clone()));
                }
                EvaluationProgress::Pending => {
                    if session.take_native_winner().is_none() {
                        return Err(Error::EvaluationTime);
                    }
                }
                EvaluationProgress::Missing(key) => return Err(Error::Unavailable(key)),
                EvaluationProgress::Known => unreachable!(),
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
    facts.work.insert(
        id,
        AuthenticatedWork {
            work: Arc::new(work),
            digest: id,
        },
    );
    facts.targets.insert(
        id,
        RetargetEvidence {
            primaries: 1,
            uncle_frames: 0,
        },
    );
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
fn catalogue_resumes_with_warm_page_points_and_recertifies_payloads() {
    let (mut node, signer, payments, _dir) = crate::node::tests::setup();
    let (tip, _) = crate::node::tests::share(&mut node, &signer, &payments);
    let view = node.view().unwrap();
    let work = Work::verify(&node.store.read(Key::new(Kind::Core, tip)).unwrap(), &view).unwrap();
    let descriptor = Key::new(Kind::Inventory, work.job.inventory);
    let inventory: Inventory = decode(&node.store.read(descriptor).unwrap()).unwrap();
    let mut revised = inventory.clone();
    revised.pages.rotate_left(1);
    let object = crate::storage::Object::content(&revised).unwrap();
    let mut revised_work = work.clone();
    revised_work.job.inventory = object.key.id;
    let interrupted = Key::new(Kind::CouponPage, inventory.pages[1]);
    let completed = Key::new(Kind::CouponPage, inventory.pages[0]);
    let overlay = Overlay {
        store: &node.store,
        entries: BTreeMap::from([(object.key, object.bytes)]),
        unavailable: std::cell::Cell::new(Some(interrupted)),
        deny_pages: std::cell::Cell::new(false),
    };
    let mut state = EvalState::default();
    let mut validator = Validator::bounded(
        &overlay,
        &view,
        node.limits.clone(),
        node.cancel.clone(),
        &mut state,
    );
    assert!(matches!(
        validator.inventory(&work),
        Err(Error::Unavailable(key)) if key == interrupted
    ));
    overlay.unavailable.set(Some(completed));
    assert_eq!(*validator.inventory(&work).unwrap(), inventory);

    overlay.deny_pages.set(true);
    validator.state.acquired.clear();
    let reused = validator.inventory(&revised_work).unwrap();
    assert_eq!(*reused, revised);
    assert!(reused
        .page_keys()
        .all(|key| validator.state.acquired.contains(&key)));

    overlay.unavailable.set(None);
    overlay.deny_pages.set(false);
    let slot = CouponSlot {
        page: revised.pages[0],
        index: 0,
    };
    let material = validator.coupon(slot).unwrap();
    validator.reset_dependencies();
    assert_eq!(
        validator.coupon(slot).unwrap().coupon_id,
        material.coupon_id
    );

    overlay.deny_pages.set(true);
    validator.reset_dependencies();
    assert!(matches!(
        validator.coupon(slot),
        Err(Error::Unavailable(key)) if key == Key::new(Kind::CouponPage, slot.page)
    ));
    let mut renewed_work = work.clone();
    renewed_work.job.inventory_revision += 1;
    assert_eq!(*validator.inventory(&renewed_work).unwrap(), inventory);

    overlay.deny_pages.set(false);
    let payout = validator
        .plan(&Parent::Receipt(tip), &view.head, 0)
        .unwrap();
    assert_eq!(payout.record.accounts[0].inventory, work.job.inventory);
    let retained = validator.dependencies().unwrap();
    assert!(retained.contains(&descriptor));
    assert!(retained.iter().all(|key| key.kind != Kind::CouponPage));
}

#[test]
fn catalogue_rejects_duplicate_commitments() {
    let (mut node, signer, payments, _dir) = crate::node::tests::setup();
    let (tip, _) = crate::node::tests::share(&mut node, &signer, &payments);
    let view = node.view().unwrap();
    let work = Work::verify(&node.store.read(Key::new(Kind::Core, tip)).unwrap(), &view).unwrap();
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
    let mut state = EvalState::default();
    let mut validator = Validator::bounded(
        &overlay,
        &view,
        node.limits.clone(),
        node.cancel.clone(),
        &mut state,
    );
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
        &mut EvalState::default(),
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
        &mut EvalState::default(),
    )
    .evaluate(work_id);
    assert!(matches!(candidate, Err(Error::CandidateRejected(_))));
    drop(view);

    let wallet_dir = tempfile::tempdir().unwrap();
    let payments = crate::wallet::payments::Payments::create(
        wallet_dir.path(),
        crate::wallet::payments::tests::Offline,
    )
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
        .prepare_staging(
            vec![crate::storage::Object::new(Key::new(Kind::Core, tip), core).unwrap()],
            crate::node::StageOrigin::Local,
        )
        .unwrap()
        .unwrap()
        .run()
        .unwrap();
    node.finish_stage(stage).unwrap();
    let view = node.view().unwrap();
    let evaluate = || {
        Validator::bounded(
            &node.store,
            &view,
            node.limits.clone(),
            node.cancel.clone(),
            &mut EvalState::default(),
        )
        .evaluate(tip)
    };
    assert!(matches!(
        evaluate(),
        Err(Error::CandidateRejected("assigned target"))
    ));
    // The WorkID alone cannot identify the authenticated inline job and seal.
    let core_key = Key::new(Kind::Core, tip);
    let bytes = node.store.read(core_key).unwrap();
    let mut state = EvalState::default();
    let mut validator = Validator::bounded(
        &node.store,
        &view,
        node.limits.clone(),
        node.cancel.clone(),
        &mut state,
    );
    validator.authenticated(tip).unwrap();
    let mut altered: Core = decode(&bytes).unwrap();
    altered.signature[0] ^= 1;
    assert_eq!(altered.work_id(), tip);
    let changed = Data(Some(encode(&altered).unwrap().into()));
    let mut validator = Validator::bounded(
        &changed,
        &view,
        node.limits.clone(),
        node.cancel.clone(),
        &mut state,
    );
    assert!(matches!(
        validator.authenticated(tip),
        Err(Error::Invalid("stored object digest"))
    ));
    node.store
        .corrupt_object_payload_for_test(core_key, None)
        .unwrap();
    assert!(matches!(
        node.store.check_present(core_key, None),
        Err(Error::Invalid("stored object digest"))
    ));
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
    let advance =
        |node: &crate::node::Node, parent: &mut grin_core::core::BlockHeader, child: u32| {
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
            .poll(
                &node.store,
                &current,
                node.limits.clone(),
                node.cancel.clone(),
                64
            )
            .unwrap(),
        EvaluationProgress::Ready(_)
    ));

    let view = node.view().unwrap();
    let mut session = Session::new(tip, view.head.clone(), view.profile.pool_id);
    let limits = node.limits.clone();
    for _ in 0..3 {
        assert!(matches!(
            session
                .poll(&node.store, &view, limits.clone(), node.cancel.clone(), 1)
                .unwrap(),
            EvaluationProgress::Pending
        ));
    }
    let finder = Key::new(Kind::Finder, template.job.finder_reward);
    assert!(session.facts().pins().contains(&finder));
    session.take_native_winner();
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
    assert!(!session.facts().completed.contains_key(&tip));
    let evaluation = loop {
        match session
            .poll(&node.store, &view, limits.clone(), node.cancel.clone(), 1)
            .unwrap()
        {
            EvaluationProgress::Ready(result) => break result,
            EvaluationProgress::Pending => {
                session.take_native_winner();
            }
            _ => panic!("cached common-ancestor share could not be evaluated"),
        }
    };
    assert!(evaluation.required.contains(&finder));
    drop(view);
    let revision = node.store.revision().unwrap();
    node.store
        .promote(revision.as_ref(), &evaluation, true, &[], |_| Ok(()))
        .unwrap();
    assert_eq!(node.store.revision().unwrap().unwrap().tip, Some(tip));
}
