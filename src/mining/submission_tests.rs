use super::*;
use crate::{storage::ACQUISITION_LIFETIME, wallet::Signer};

impl Solutions {
    pub(crate) fn discard_test_intents(&self) -> Result<()> {
        for id in self.pending()? {
            self.done(id)?;
        }
        Ok(())
    }

    fn save(&self, template: &Template, block: &Block) -> Result<Id> {
        self.save_local(template, block, |_| {})
    }

    pub(crate) fn submit(
        &self,
        chain: &grin_chain::Chain,
        node: &Arc<Mutex<Node>>,
        template: &Template,
        nonce: u64,
        proof: Proof,
    ) -> Result<Submitted> {
        self.submit_verified(chain, node, VerifiedProof::new(template, nonce, proof)?)
            .map(|(submitted, _)| submitted)
    }

    pub(crate) fn replay(&self, node: &Arc<Mutex<Node>>) -> Result<()> {
        self.replay_with(node, || Ok(()))
    }
}

#[test]
fn native_rejections_preserve_duplicates_orphans_and_shutdown_correctly() {
    use grin_chain::Error as E;
    assert_eq!(
        submission_result(Ok(())).unwrap(),
        NativeSubmission::Accepted
    );
    assert_eq!(
        submission_result(Err(E::Unfit("duplicate block".into()))).unwrap(),
        NativeSubmission::Known
    );
    assert_eq!(
        submission_result(Err(E::OldBlock)).unwrap(),
        NativeSubmission::Known
    );
    assert_eq!(
        submission_result(Err(E::InvalidPow)).unwrap(),
        NativeSubmission::Rejected
    );
    for error in [
        E::InvalidRoot,
        E::WrongTotalDifficulty,
        E::InvalidScaling,
        E::AlreadySpent(grin_util::secp::pedersen::Commitment([0; 33])),
        E::Committed {
            source: grin_core::core::committed::Error::KernelSumMismatch,
        },
        E::Orphan,
        E::Stopped,
        E::TxHashSetErr("disk unavailable".into()),
        E::Other("unknown failure".into()),
    ] {
        assert_eq!(submission_result(Err(error.clone())).unwrap_err(), error);
    }
}

pub(crate) fn winning_template(
    node: &mut Node,
    wallet: &Signer,
    payments: &crate::wallet::payments::Payments<crate::wallet::payments::tests::Offline>,
) -> Template {
    use grin_core::{
        global,
        pow::{self, Difficulty},
    };
    let mut template = crate::node::tests::prepare_template(
        node,
        wallet,
        payments,
        grin_core::core::Transaction::empty(),
    )
    .unwrap();
    let parent = node
        .chain
        .get_block_header(&template.block.header.prev_hash)
        .unwrap();
    let target =
        template.block.header.total_difficulty().to_num() - parent.total_difficulty().to_num();
    pow::pow_size(
        &mut template.block.header,
        Difficulty::from_num(target),
        global::proofsize(),
        global::min_edge_bits(),
    )
    .unwrap();
    template
}

fn mine_below_pool_target(template: &mut Template, target: u64) {
    use grin_core::{global, pow, pow::Difficulty};

    let header = &mut template.block.header;
    for _ in 0..100 {
        pow::pow_size(
            header,
            Difficulty::from_num(target),
            global::proofsize(),
            global::min_edge_bits(),
        )
        .unwrap();
        if header.pow.to_difficulty(header.height).to_num() < template.job.difficulty {
            return;
        }
        header.pow.nonce += 1;
    }
    panic!("no native winner below retargeted pool difficulty");
}

fn drive_acquisition(
    source: &Node,
    target: &mut Node,
    tip: Id,
    mut on_native_winner: impl FnMut(&mut Node, &Solutions),
) -> Result<crate::consensus::EvaluationProgress> {
    let solutions = Solutions::new(&target.store);
    for _ in 0..1000 {
        let turn = target.start_turn(tip, false, None).unwrap().unwrap();
        let (turn, outcome) = turn.run();
        let winner = solutions.pending().unwrap().contains(&tip);
        if winner {
            on_native_winner(target, &solutions);
        }
        let progress = target.finish_turn(turn, outcome)?;
        if winner {
            return Ok(progress);
        }
        if let crate::consensus::EvaluationProgress::Missing(key) = progress {
            let keys = vec![key];
            let _lease = target
                .reserve_download(tip, "127.0.0.1:3417".parse().unwrap(), keys.clone())
                .unwrap()
                .unwrap();
            let objects = keys
                .into_iter()
                .map(|key| Object::new(key, source.store.read(key).unwrap()).unwrap())
                .collect();
            let staged = target
                .prepare_staging(objects, crate::node::StageOrigin::Local)
                .unwrap()
                .unwrap()
                .run()
                .unwrap();
            target.finish_stage(staged).unwrap();
        }
    }
    panic!("acquisition did not reach a native winner");
}

#[test]
fn native_winner_below_retargeted_pool_target_is_submitted_without_pool_credit() {
    use crate::{
        node::tests::{acquire, prepare_template, share_at, synchronized},
        wallet::payments::{tests::Offline, Payments},
    };
    use grin_core::core::{hash::Hashed, Transaction, TxKernel};

    let (mut source, contributor, wallet, dir) = crate::node::tests::setup();
    let start = crate::unix_now_i64() - 2;
    share_at(&mut source, &contributor, &wallet, Some(start));
    let (tip, history) = share_at(&mut source, &contributor, &wallet, Some(start + 1));
    let data = dir.path().join("finder");
    let payments = Payments::create(&data, Offline).unwrap();
    let signer = payments.signer().unwrap();
    assert_ne!(signer.account(), contributor.account());
    let mut store = Store::open(
        &data.join("pool"),
        source.profile.pool_id,
        Default::default(),
    )
    .unwrap();
    store.bind_wallet(signer.account()).unwrap();
    let mut node = Node::start(
        source.chain.clone(),
        source.profile.clone(),
        store,
        source.limits.clone(),
        synchronized(),
    )
    .unwrap();
    acquire(&source, &mut node, tip);
    let solutions = Solutions::new(&node.store);
    solutions.discard_test_intents().unwrap();
    let mut template =
        prepare_template(&mut node, &signer, &payments, Transaction::empty()).unwrap();
    assert_eq!(template.job.parent, codec::Parent::Receipt(tip));
    let view = node.view().unwrap();
    let target = view.target(&view.head).unwrap().difficulty.to_num();
    assert!(target < history.job.difficulty && history.job.difficulty < template.job.difficulty);

    // The newest primary alone crosses the remaining work budget and is clipped
    // to it. The only historical account gets the first rounding interval.
    let precision = u128::from(node.profile.unit_budget());
    let historical_weight = 5 * u128::from(target);
    let digest = codec::hash("PAYOUT_ROUNDING", &view.head.hash);
    let draw = u128::from_be_bytes(digest[..16].try_into().unwrap());
    let contributor_units = |current_difficulty| {
        let total_weight = historical_weight + 5 * u128::from(current_difficulty);
        ((precision * historical_weight + draw % total_weight) / total_weight) as u64
    };
    let units = contributor_units(target);
    assert!(units > contributor_units(template.job.difficulty));
    let expected_finder = node.profile.subsidy() - units * node.profile.payout_unit();
    crate::node::tests::assert_finder_amount(&template, expected_finder);
    drop(view);

    let inventory: codec::Inventory = codec::decode(
        &source
            .store
            .read(Key::new(Kind::Inventory, history.job.inventory))
            .unwrap(),
    )
    .unwrap();
    mine_below_pool_target(&mut template, target);
    let hash = template.block.hash();
    let chain = node.chain.clone();
    let node = Arc::new(Mutex::new(node));
    let result = solutions
        .submit(
            &chain,
            &node,
            &template,
            template.block.header.pow.nonce,
            template.block.header.pow.proof.clone(),
        )
        .unwrap();
    assert!(result.native_accepted);
    assert!(!result.pool_accepted);
    let mut node = node.lock().unwrap();
    assert_eq!(node.chain.head_header().unwrap().hash(), hash);
    let block = node.chain.get_block(&hash).unwrap();
    assert_eq!(block.outputs().len(), 1 + units.count_ones() as usize);
    for row in (0..source.profile.coupon_rows()).filter(|row| units & (1 << row) != 0) {
        let coupon = source
            .store
            .test_coupon(inventory.row_slots(row).next().unwrap());
        let (output, kernel) = native::reward(&coupon).unwrap();
        assert!(block.outputs().contains(&output));
        assert!(block.kernels().contains(&kernel));
    }
    let finder_key = Key::new(Kind::Finder, template.job.finder_reward);
    let finder = template
        .material
        .iter()
        .find(|object| object.key == finder_key)
        .unwrap();
    let reward: codec::Reward = codec::decode(&finder.bytes).unwrap();
    assert!(matches!(
        node.store.read(finder_key),
        Err(Error::Unavailable(key)) if key == finder_key
    ));
    let finder_kernel: TxKernel = native::parse(&reward.kernel.0).unwrap();
    assert!(block.kernels().contains(&finder_kernel));
    assert!(solutions.pending().unwrap().is_empty());
    assert!(node
        .store
        .heads()
        .unwrap()
        .iter()
        .all(|head| head.tip != result.work_id));
    for _ in 0..200 {
        let Some(turn) = node.prepare_pending_head().unwrap() else {
            break;
        };
        let (turn, outcome) = turn.run();
        node.finish_turn(turn, outcome).unwrap();
    }
    let parent = node.parent().unwrap();
    assert_eq!(parent, codec::Parent::Receipt(tip));
    let view = node.view().unwrap();
    let next = crate::consensus::Validator::bounded(
        &node.store,
        &view,
        node.limits.clone(),
        node.cancel.clone(),
    )
    .plan(&parent, &view.head, 0)
    .unwrap();
    assert_eq!(next.record.receipts.len(), 1);
    assert_eq!(next.record.receipts[0].work_id, tip);
}

#[test]
fn remote_native_winner_is_journaled_before_view_fencing() {
    use crate::node::tests::{native_block, setup_with_difficulty, test_node};
    use grin_core::core::hash::Hashed;

    let (mut source, signer, payments, _source_dir) = setup_with_difficulty(None);
    let template = winning_template(&mut source, &signer, &payments);
    let hash = template.block.hash();
    let id = Solutions::new(&source.store)
        .save(&template, &template.block)
        .unwrap();
    assert!(
        source.chain.get_block(&hash).is_err(),
        "origin never submitted its winner"
    );
    let (mut target, _target_dir) = test_node(None);
    let solutions = Solutions::new(&target.store);
    drive_acquisition(&source, &mut target, id, |target, _| {
        let block = native_block(target, &target.chain.head_header().unwrap(), 901);
        target
            .chain
            .process_block(block, grin_chain::Options::MINE)
            .unwrap();
    })
    .unwrap();
    assert_eq!(solutions.pending().unwrap(), vec![id]);
    assert!(!target
        .store
        .heads()
        .unwrap()
        .iter()
        .any(|head| head.tip == id));
    assert!(target.chain.get_block(&hash).is_err());
    let target = Arc::new(Mutex::new(target));
    solutions.replay(&target).unwrap();
    assert!(target.lock().unwrap().chain.get_block(&hash).is_ok());
    assert!(solutions.pending().unwrap().is_empty());
}

#[test]
fn difficulty_bound_remote_winner_replay_waits_for_parent_dependency() {
    use crate::consensus::EvaluationProgress;
    use crate::node::tests::{
        acquire, native_block, prepare_template, setup_with_difficulty, test_node,
    };
    use grin_core::core::hash::Hashed;

    let native_difficulty = Some(1_024);
    let (mut source, signer, payments, _source_dir) = setup_with_difficulty(native_difficulty);
    let parent = {
        let mut parent = prepare_template(
            &mut source,
            &signer,
            &payments,
            grin_core::core::Transaction::empty(),
        )
        .unwrap();
        let target = source
            .view()
            .unwrap()
            .target(&parent.job.anchor)
            .unwrap()
            .difficulty
            .to_num();
        loop {
            grin_core::pow::pow_size(
                &mut parent.block.header,
                grin_core::pow::Difficulty::from_num(parent.job.difficulty),
                grin_core::global::proofsize(),
                grin_core::global::min_edge_bits(),
            )
            .unwrap();
            if parent
                .block
                .header
                .pow
                .to_difficulty(parent.block.header.height)
                .to_num()
                < target
            {
                break;
            }
            parent.block.header.pow.nonce += 1;
        }
        let id = codec::hash(
            "WORK_ID",
            &native::native_bytes(&parent.block.header).unwrap(),
        );
        let objects = material(&parent, &parent.block.header).unwrap();
        let staged = source
            .prepare_staging(objects, crate::node::StageOrigin::Local)
            .unwrap()
            .unwrap()
            .run()
            .unwrap();
        source.finish_stage(staged).unwrap();
        loop {
            let turn = source.start_turn(id, false, None).unwrap().unwrap();
            let (turn, outcome) = turn.run();
            match source.finish_turn(turn, outcome).unwrap() {
                EvaluationProgress::Ready(_) | EvaluationProgress::Known => break,
                EvaluationProgress::Pending => {}
                EvaluationProgress::Missing(key) => {
                    panic!("missing parent dependency {key:?}")
                }
            }
        }
        assert!(
            Solutions::new(&source.store).pending().unwrap().is_empty(),
            "parent is share work, not a native winner"
        );
        (id, Key::new(Kind::Finder, parent.job.finder_reward))
    };
    let advanced = {
        let block = native_block(&source, &source.chain.head_header().unwrap(), 902);
        source
            .chain
            .process_block(block.clone(), grin_chain::Options::MINE)
            .unwrap();
        block
    };
    let template = winning_template(&mut source, &signer, &payments);
    let hash = template.block.hash();
    let id = Solutions::new(&source.store)
        .save(&template, &template.block)
        .unwrap();
    let (mut target, _target_dir) = test_node(native_difficulty);
    target
        .chain
        .process_block(advanced, grin_chain::Options::MINE)
        .unwrap();
    let (send, submissions) = std::sync::mpsc::sync_channel(1);
    target.native_submissions = Some(send);
    let solutions = Solutions::new(&target.store);
    drive_acquisition(&source, &mut target, id, |_, _| {}).unwrap();
    assert_eq!(solutions.pending().unwrap(), vec![id]);
    assert!(!target
        .store
        .heads()
        .unwrap()
        .iter()
        .any(|head| head.tip == id));
    assert!(target.chain.get_block(&hash).is_err());
    {
        let critical = target.critical.clone();
        let _accounting_busy = critical.lock().unwrap();
        drop(target.native_submissions.take());
        submit_peer_winners(&target.chain, submissions, &AtomicBool::new(false));
        assert!(target.chain.get_block(&hash).is_ok());
        assert!(target.store.heads().unwrap().is_empty());
        assert_eq!(solutions.pending().unwrap(), vec![id]);
    }
    let target = Arc::new(Mutex::new(target));
    let replay = solutions.replay(&target);
    let (_, finder) = parent;
    assert!(matches!(replay, Err(Error::Unavailable(key)) if key == finder));
    assert!(target.lock().unwrap().chain.get_block(&hash).is_ok());
    assert_eq!(solutions.pending().unwrap(), vec![id]);
    acquire(&source, &mut target.lock().unwrap(), id);
    solutions.replay(&target).unwrap();
    assert!(target.lock().unwrap().chain.get_block(&hash).is_ok());
    assert!(solutions.pending().unwrap().is_empty());
}

#[test]
fn pending_solution_retains_dependencies_through_collection_and_restart() {
    use crate::{
        codec::Inventory,
        node::tests::{acquire, setup, share, synchronized},
        storage::StorageLimits,
    };
    let (mut donor, donor_signer, donor_wallet, _donor_dir) = setup();
    let (mut node, signer, payments, _dir) = setup();
    let (parent, job) = share(&mut donor, &donor_signer, &donor_wallet);
    assert!(submit_native(&node.chain, job.block.clone()).unwrap());
    acquire(&donor, &mut node, parent);
    let foreign_inventory = Key::new(Kind::Inventory, job.job.inventory);
    let inventory: Inventory = codec::decode(&node.store.read(foreign_inventory).unwrap()).unwrap();
    let page = inventory.page_keys().next().unwrap();
    let old_body = Key::new(Kind::Finder, job.job.finder_reward);
    let solutions = Solutions::new(&node.store);
    solutions.discard_test_intents().unwrap();
    let template = winning_template(&mut node, &signer, &payments);
    assert!(template.pins().contains(&foreign_inventory));
    assert!(!template.pins().contains(&page));
    assert!(template.pins().contains(&old_body));
    let new_finder = Key::new(Kind::Finder, template.job.finder_reward);
    assert!(matches!(
        node.store.read(new_finder),
        Err(Error::Unavailable(key)) if key == new_finder
    ));
    let id = solutions.save(&template, &template.block).unwrap();
    for object in &template.material {
        assert_eq!(node.store.read(object.key).unwrap(), object.bytes);
    }
    assert!(submit_native(&node.chain, template.block.clone()).unwrap());
    crate::node::tests::prepare_template(
        &mut node,
        &signer,
        &payments,
        grin_core::core::Transaction::empty(),
    )
    .unwrap();
    // Simulate the winner losing its ordinary head owners before restarting.
    // The pending solution is the only owner for the foreign evidence.
    let revision = node.revision().unwrap();
    let anchor = node.view().unwrap().head;
    node.store
        .set_empty_selection(Some(&revision), &anchor, |_| Ok(()))
        .unwrap();
    let chain = node.chain.clone();
    let profile = node.profile.clone();
    let path = node.store.path().to_owned();
    drop(node);
    drop(solutions);
    let store = Store::open(&path, profile.pool_id, StorageLimits::default()).unwrap();
    let mut node = Node::start(
        chain,
        profile,
        store,
        crate::limits::Limits::default(),
        synchronized(),
    )
    .unwrap();
    let now = crate::unix_now();
    node.collect_turn(now, &BTreeSet::new()).unwrap();
    node.collect_turn(now + ACQUISITION_LIFETIME, &BTreeSet::new())
        .unwrap();
    let registration = Key::new(Kind::Inventory, template.job.inventory);
    assert!(node.store.read(registration).is_ok());
    assert!(node.store.read(foreign_inventory).is_ok());
    assert!(node.store.read(page).is_ok());
    assert!(node.store.read(old_body).is_ok());
    let solutions = Solutions::new(&node.store);
    assert_eq!(solutions.pending().unwrap(), vec![id]);
    let parent_core = Key::new(Kind::Core, parent);
    let binding = node.store.binding(parent_core).unwrap();
    let parent_intent = solutions.save(&job, &job.block).unwrap();
    assert_eq!(parent_intent, parent);
    assert_eq!(node.store.binding(parent_core).unwrap(), binding);
    solutions.done(parent_intent).unwrap();
    let node = Arc::new(Mutex::new(node));
    solutions.replay(&node).unwrap();
    assert!(solutions.pending().unwrap().is_empty());
    assert!(solutions
        .store
        .solution_keys_for_test(id)
        .unwrap()
        .is_none());
    assert!(node
        .lock()
        .unwrap()
        .store
        .heads()
        .unwrap()
        .iter()
        .any(|head| head.tip == id));
}

#[test]
fn corrupt_solution_material_keeps_the_journal_entry_for_replay() {
    use grin_core::core::hash::Hashed;
    for core_corruption in [false, true] {
        let (mut node, wallet, payments, _dir) = crate::node::tests::setup();
        let template = winning_template(&mut node, &wallet, &payments);
        let solutions = Solutions::new(&node.store);
        let id = solutions.save(&template, &template.block).unwrap();
        let original = solutions.store.solution(id).unwrap().unwrap();
        let (material, offset) = if core_corruption {
            // Core is header Blob then inline Job. Flip the first job byte (pool id),
            // keeping valid outer encoding, WorkID, seal, and physical digest header.
            (
                Key::new(Kind::Core, id),
                Some(4 + native::native_bytes(&template.block.header).unwrap().len()),
            )
        } else {
            (Key::new(Kind::Finder, template.job.finder_reward), None)
        };
        solutions
            .store
            .corrupt_object_payload_for_test(material, offset)
            .unwrap();
        let node = Arc::new(Mutex::new(node));
        assert!(matches!(
            solutions.replay(&node),
            Err(Error::Invalid("stored object digest"))
        ));
        assert_eq!(solutions.store.solution(id).unwrap().unwrap(), original);
        assert!(node
            .lock()
            .unwrap()
            .chain
            .get_block(&template.block.hash())
            .is_ok());
        assert!(solutions
            .store
            .solution_keys_for_test(id)
            .unwrap()
            .is_some());
        assert!(matches!(
            solutions.replay(&node),
            Err(Error::Invalid("stored object digest"))
        ));
        assert_eq!(solutions.store.solution(id).unwrap().unwrap(), original);
    }
}

#[test]
fn rejected_pool_accounting_removes_entry_and_does_not_block_a_valid_saved_winner() {
    use grin_core::core::hash::Hashed;
    let (mut node, wallet, payments, _dir) = crate::node::tests::setup();
    let valid = winning_template(&mut node, &wallet, &payments);
    let solutions = Solutions::new(&node.store);
    let save = |template: &Template| solutions.save(template, &template.block).unwrap();
    let good_id = save(&valid);
    // Both intents refer to the same accepted native header but different pool
    // jobs. Work ID is header-addressed, so use a separately mined successor
    // for the rejected intent rather than overwriting the valid Core binding.
    assert!(submit_native(&node.chain, valid.block.clone()).unwrap());
    let mut bad = winning_template(&mut node, &wallet, &payments);
    bad.job.pool_id[0] ^= 1;
    // Unbound metadata cannot turn this rejected job into the terminal
    // native-winner-below-pool-target case.
    bad.job.difficulty = u64::MAX;
    let bad_hash = bad.block.hash();
    let bad_id = save(&bad);
    assert_ne!(bad_id, good_id);
    let node = Arc::new(Mutex::new(node));
    solutions.replay(&node).unwrap();
    assert!(solutions.pending().unwrap().is_empty());
    assert!(node.lock().unwrap().chain.get_block(&bad_hash).is_ok());
    for id in [good_id, bad_id] {
        assert!(solutions
            .store
            .solution_keys_for_test(id)
            .unwrap()
            .is_none());
    }
    assert!(node
        .lock()
        .unwrap()
        .store
        .heads()
        .unwrap()
        .iter()
        .any(|head| head.tip == good_id));
    solutions.replay(&node).unwrap();
    assert!(solutions.pending().unwrap().is_empty());
}
