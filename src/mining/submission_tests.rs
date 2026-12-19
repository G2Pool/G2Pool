use super::*;
use crate::wallet::Signer;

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

pub(crate) fn winner_below_pool_target(
    node: &mut Node,
    signer: &Signer,
    payments: &crate::wallet::payments::Payments<crate::wallet::payments::tests::Offline>,
) -> Template {
    use grin_core::core::Transaction;
    // Real, fully admitted shares with compressed timestamps raise the next
    // assigned target; the job and its first-kernel binding stay intact.
    for _ in 0..8 {
        crate::node::tests::share(node, signer, payments);
        let mut template =
            crate::node::tests::prepare_template(node, signer, payments, Transaction::empty())
                .unwrap();
        let view = node.view().unwrap();
        let target = view
            .target(&template.job.anchor)
            .unwrap()
            .difficulty
            .to_num();
        let graph = grin_core::consensus::graph_weight(
            template.block.header.height,
            node.profile.edge_bits(),
        );
        if template.job.difficulty <= target.max(graph) {
            continue;
        }
        let mut validator = crate::consensus::Validator::bounded(
            &node.store,
            &view,
            node.limits.clone(),
            node.cancel.clone(),
        );
        assert_eq!(
            validator
                .share_difficulty(&template.job.parent, &template.job.anchor)
                .unwrap(),
            template.job.difficulty
        );
        mine_below_pool_target(&mut template, target);
        // The fixture's direct Node turns intentionally did not run daemon
        // replay for earlier native-winning shares.
        Solutions::new(&node.store).discard_test_intents().unwrap();
        return template;
    }
    panic!("share history did not raise the assigned target above native difficulty");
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
    let finder_commitment = {
        let handle = grin_util::static_secp_instance();
        let secp = handle.lock();
        let value = secp.commit_value(expected_finder).unwrap();
        secp.commit_sum(vec![finder_kernel.excess, value], vec![])
            .unwrap()
    };
    assert!(block
        .outputs()
        .iter()
        .any(|output| output.commitment() == finder_commitment));
    assert!(solutions.pending().unwrap().is_empty());
    assert!(node
        .store
        .heads()
        .unwrap()
        .iter()
        .all(|head| head.tip != result.work_id));
    for _ in 0..200 {
        let Some(recovery) = node.prepare_recovery().unwrap() else {
            break;
        };
        node.finish_recovery(recovery.run()).unwrap();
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
fn saved_native_winner_below_pool_target_completes_replay() {
    use grin_core::core::hash::Hashed;
    let (mut source, signer, payments, dir) = crate::node::tests::setup();
    let template = winner_below_pool_target(&mut source, &signer, &payments);
    // The retarget history may already have stored the empty transaction.
    // Replay from a fresh store to exercise a winner with no prior material.
    let node = Node::start(
        source.chain.clone(),
        source.profile.clone(),
        Store::open(
            &dir.path().join("below-target-replay"),
            source.profile.pool_id,
            Default::default(),
        )
        .unwrap(),
        source.limits.clone(),
        crate::node::tests::synchronized(),
    )
    .unwrap();
    let tx = Key::new(Kind::Transaction, template.job.transaction_only);
    assert!(matches!(node.store.read(tx), Err(Error::Unavailable(key)) if key == tx));
    let solutions = Solutions::new(&node.store);
    let id = solutions.save(&template, &template.block).unwrap();
    assert_eq!(solutions.pending().unwrap(), vec![id]);
    assert!(matches!(node.store.read(tx), Err(Error::Unavailable(key)) if key == tx));
    let bytes = node.store.read(Key::new(Kind::Core, id)).unwrap();
    let mut core: codec::Core = codec::decode(&bytes).unwrap();
    let header = native::parse(&core.header.0).unwrap();
    assert!(below_pool_target(&core, &header, &template.native_parent).unwrap());
    core.binding_path.0.push([0; 32]);
    assert!(!below_pool_target(&core, &header, &template.native_parent).unwrap());
    let hash = template.block.hash();
    let node = Arc::new(Mutex::new(node));
    solutions.replay(&node).unwrap();
    assert!(node.lock().unwrap().chain.get_block(&hash).is_ok());
    assert!(solutions.pending().unwrap().is_empty());
    assert!(!solutions
        .db
        .auxiliary_snapshot::<_, Error>(|tx, _| Ok(solutions
            .runtime
            .retained_in(tx, retention(id))?))
        .unwrap());
    assert!(matches!(node.lock().unwrap().store.read(tx), Err(Error::Unavailable(key)) if key == tx));
    assert!(node
        .lock()
        .unwrap()
        .store
        .heads()
        .unwrap()
        .iter()
        .all(|head| head.tip != id));
    solutions.replay(&node).unwrap();
}

#[test]
fn remote_native_winner_is_journaled_before_pool_promotion_or_view_fencing() {
    use grin_core::core::hash::Hashed;
    for scenario in 1..5 {
        let move_view = scenario == 2;
        let native_difficulty = (scenario == 3).then_some(1_024);
        let (mut source, signer, payments, _source_dir) =
            crate::node::tests::setup_with_difficulty(native_difficulty);
        let parent = (scenario == 3).then(|| {
            let mut parent = crate::node::tests::prepare_template(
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
            let staged = source.prepare_stage(objects).unwrap().run().unwrap();
            source.finish_stage(staged).unwrap();
            loop {
                let turn = source.take_turn(id).unwrap().unwrap();
                let (turn, outcome) = turn.run();
                match source.finish_turn(turn, outcome).unwrap() {
                    crate::consensus::EvaluationProgress::Ready(_)
                    | crate::consensus::EvaluationProgress::Known => break,
                    crate::consensus::EvaluationProgress::Pending => {}
                    crate::consensus::EvaluationProgress::Missing(key) => {
                        panic!("missing parent dependency {key:?}")
                    }
                }
            }
            assert!(
                Solutions::new(&source.store).pending().unwrap().is_empty(),
                "parent is share work, not a native winner"
            );
            (id, Key::new(Kind::Finder, parent.job.finder_reward))
        });
        let advanced = parent.map(|_| {
            let block = crate::node::tests::native_block(
                &source,
                &source.chain.head_header().unwrap(),
                902,
            );
            source
                .chain
                .process_block(block.clone(), grin_chain::Options::MINE)
                .unwrap();
            block
        });
        let template = winning_template(&mut source, &signer, &payments);
        let source_solutions = Solutions::new(&source.store);
        let id = source_solutions.save(&template, &template.block).unwrap();
        let hash = template.block.hash();
        assert!(
            source.chain.get_block(&hash).is_err(),
            "origin never submitted its winner"
        );
        let (mut target, _, _, _target_dir) =
            crate::node::tests::setup_with_difficulty(native_difficulty);
        if let Some(block) = advanced {
            target
                .chain
                .process_block(block, grin_chain::Options::MINE)
                .unwrap();
        }
        let submissions = (scenario == 3).then(|| {
            let (send, receive) = std::sync::mpsc::sync_channel(1);
            target.native_submissions = Some(send);
            receive
        });
        let solutions = Solutions::new(&target.store);
        let absent = Key::new(Kind::CouponPage, [197; 32]);
        let mut reserved_absent = false;
        for _ in 0..1000 {
            let turn = target.take_turn(id).unwrap().unwrap();
            let (mut turn, outcome) = turn.validate();
            if matches!(scenario, 1 | 4) && turn.has_native_winner() {
                // Native submission is the fallback for a full journal.
                let blocked: Vec<Id> = (0..MAX_RECORDS)
                    .map(|index| codec::hash("FULL_JOURNAL_TEST", &index.to_be_bytes()))
                    .collect();
                solutions
                    .db
                    .solution_transaction::<_, Error>(|tx, db| {
                        for other in &blocked {
                            db.put(tx, &key(*other), b"occupied")?;
                        }
                        Ok(())
                    })
                    .unwrap();
                let parent = template.block.header.prev_hash;
                let parent_block = target.chain.get_block(&parent).unwrap();
                let parent_sums = target.chain.get_block_sums(&parent).unwrap();
                if scenario == 1 {
                    // Remove native sums only after the complete block passed
                    // validation, making the submission fallback fail locally.
                    let store = target.chain.store();
                    let mut batch = store.batch().unwrap();
                    batch.delete_block(&parent).unwrap();
                    batch.commit().unwrap();
                }
                let finished = if scenario == 4 {
                    let node = Arc::new(Mutex::new(target));
                    let mut guard = node.lock().unwrap();
                    turn.handoff_native_winner();
                    assert!(guard.chain.get_block(&hash).is_ok());
                    let finished = guard.finish_turn(turn, outcome);
                    drop(guard);
                    target = Arc::try_unwrap(node).ok().unwrap().into_inner().unwrap();
                    finished
                } else {
                    turn.handoff_native_winner();
                    target.finish_turn(turn, outcome)
                };
                if scenario == 1 {
                    assert!(matches!(finished, Err(Error::Capacity("solution journal"))));
                } else {
                    assert!(matches!(
                        finished,
                        Ok(crate::consensus::EvaluationProgress::Pending)
                    ));
                }
                solutions
                    .db
                    .solution_transaction::<_, Error>(|tx, db| {
                        for other in &blocked {
                            db.delete(tx, &key(*other))?;
                        }
                        Ok(())
                    })
                    .unwrap();
                if scenario == 4 {
                    assert!(target.chain.get_block(&hash).is_ok());
                    assert!(solutions.pending().unwrap().is_empty());
                    assert!(target.acquisition_heads().unwrap().contains(&id));
                    assert!(!target.has_pending_native_winner(id));
                    let share = crate::node::tests::acquire(&source, &mut target, id);
                    assert_eq!(share.tip, id);
                    break;
                }
                assert!(target.chain.get_block(&hash).is_err());
                let store = target.chain.store();
                let mut batch = store.batch().unwrap();
                batch.save_block(&parent_block).unwrap();
                batch.save_block_sums(&parent, parent_sums).unwrap();
                batch.commit().unwrap();
                target.expire_acquisition_for_test(id);
                assert!(target.has_pending_native_winner(id));
                assert!(target.acquisition_heads().unwrap().contains(&id));
                assert!(target.waiting_for(id).unwrap().is_none());
                let fresh = target
                    .take_turn([198; 32])
                    .unwrap()
                    .expect("deferred native winner must leave room for new share work");
                drop(fresh);
                // The daemon retry uses the same acquisition handoff without
                // a lease or a connected pool-peer session.
                let node = Arc::new(Mutex::new(target));
                Node::retry_native_winners(&node).unwrap();
                target = Arc::try_unwrap(node).ok().unwrap().into_inner().unwrap();
                assert!(!target.has_pending_native_winner(id));
                break;
            }
            if scenario == 3 && turn.has_native_winner() {
                let (parent, finder) = parent.unwrap();
                let routing = route(Key::new(Kind::Core, parent));
                assert!(
                    solutions
                        .runtime
                        .snapshot()
                        .unwrap()
                        .object(routing)
                        .unwrap()
                        .is_some(),
                    "the parent's signed core is immutable after staging"
                );
                assert!(reserved_absent);
                assert!(matches!(
                    target.store.read(finder),
                    Err(Error::Unavailable(_))
                ));
                assert!(
                    target.store.read(absent).is_err(),
                    "requested prefetch key never arrived"
                );
            }
            if move_view && turn.has_native_winner() {
                let block = crate::node::tests::native_block(
                    &target,
                    &target.chain.head_header().unwrap(),
                    901,
                );
                target
                    .chain
                    .process_block(block, grin_chain::Options::MINE)
                    .unwrap();
            }
            turn.handoff_native_winner();
            let progress = target.finish_turn(turn, outcome).unwrap();
            if scenario == 3
                && !reserved_absent
                && matches!(progress, crate::consensus::EvaluationProgress::Missing(_))
            {
                let _lease = target
                    .reserve_download(id, "127.0.0.1:3417".parse().unwrap(), vec![absent])
                    .unwrap()
                    .unwrap();
                reserved_absent = true;
            }
            if solutions.pending().unwrap().contains(&id) {
                assert!(!target
                    .store
                    .heads()
                    .unwrap()
                    .iter()
                    .any(|head| head.tip == id));
                break;
            }
            if let crate::consensus::EvaluationProgress::Missing(key) = progress {
                let keys = vec![key];
                let _lease = target
                    .reserve_download(id, "127.0.0.1:3417".parse().unwrap(), keys.clone())
                    .unwrap()
                    .unwrap();
                let objects = keys
                    .into_iter()
                    .map(|key| Object::new(key, source.store.read(key).unwrap()).unwrap())
                    .collect();
                let staged = target.prepare_stage(objects).unwrap().run().unwrap();
                target.finish_stage(staged).unwrap();
            }
        }
        if scenario == 4 {
            assert!(target.knows_head(id));
            continue;
        }
        assert_eq!(solutions.pending().unwrap(), vec![id]);
        assert!(target.chain.get_block(&hash).is_err());
        if let Some(submissions) = submissions {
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
        if let Some((_, finder)) = parent {
            assert!(matches!(replay, Err(Error::Unavailable(key)) if key == finder));
            assert!(target.lock().unwrap().chain.get_block(&hash).is_ok());
            assert_eq!(solutions.pending().unwrap(), vec![id]);
            crate::node::tests::acquire(&source, &mut target.lock().unwrap(), id);
            solutions.replay(&target).unwrap();
        } else {
            replay.unwrap();
        }
        assert!(target.lock().unwrap().chain.get_block(&hash).is_ok());
        assert!(solutions.pending().unwrap().is_empty());
    }
}

#[test]
fn malformed_remote_cycle_cannot_create_a_native_solution_intent() {
    let (mut source, signer, payments, _source_dir) = crate::node::tests::setup();
    let mut template = winning_template(&mut source, &signer, &payments);
    template.block.header.pow.proof.nonces.fill(0);
    let id = codec::hash(
        "WORK_ID",
        &native::native_bytes(&template.block.header).unwrap(),
    );
    let objects = material(&template, &template.block.header).unwrap();
    let (target, _, _, _target_dir) = crate::node::tests::setup();
    let solutions = Solutions::new(&target.store);
    let result = target.prepare_stage(objects).unwrap().run();
    assert!(matches!(result, Err(Error::CandidateRejected(_))));
    assert!(solutions.pending().unwrap().is_empty());
    assert!(target.store.read(Key::new(Kind::Core, id)).is_err());
}

#[test]
fn full_journal_rejects_new_intents_but_local_winner_still_submits() {
    use crate::mining::stratum::{Mining, Retention};
    use grin_core::core::hash::Hashed;
    use serde_json::json;

    let (mut node, signer, payments, _dir) = crate::node::tests::setup();
    let template = winning_template(&mut node, &signer, &payments);
    let solutions = Solutions::new(&node.store);
    solutions
        .db
        .solution_transaction::<_, Error>(|tx, db| {
            for index in 0..MAX_RECORDS {
                db.put(
                    tx,
                    &key(codec::hash("FULL_JOURNAL_TEST", &index.to_be_bytes())),
                    b"occupied",
                )?;
            }
            Ok(())
        })
        .unwrap();
    let header = &template.block.header;
    let hash = template.block.hash();
    let id = codec::hash("WORK_ID", &native::native_bytes(header).unwrap());
    assert!(matches!(
        solutions.save(&template, &template.block),
        Err(Error::Capacity("solution journal"))
    ));
    assert_eq!(solutions.pending().unwrap().len(), MAX_RECORDS);

    let request = json!({"method":"submit","params":{
        "height":header.height,"job_id":0,"nonce":header.pow.nonce,
        "edge_bits":header.pow.proof.edge_bits,"pow":header.pow.proof.nonces
    }});
    let node = Arc::new(Mutex::new(node));
    let mining = Mining::bounded(node.clone(), Retention::default(), || 0).unwrap();
    assert_eq!(mining.publish(template).unwrap(), 0);
    let response = mining.handle(&request).unwrap();
    assert_eq!(response["block"], true);
    assert_eq!(response["pool"], true);
    assert_eq!(
        response["block_hash"],
        crate::objects::hex(&native::hash_bytes(hash))
    );
    let node = node.lock().unwrap();
    assert!(node.chain.get_block(&hash).is_ok());
    assert!(node.knows_head(id));
    assert!(solutions.db.auxiliary_read(&key(id)).unwrap().is_none());
    assert_eq!(solutions.pending().unwrap().len(), MAX_RECORDS);
}
#[test]
fn winning_block_survives_native_acceptance_and_pool_failure() {
    use grin_core::core::hash::Hashed;
    let (mut node, wallet, payments, _dir) = crate::node::tests::setup();
    let template = winning_template(&mut node, &wallet, &payments);
    let solutions = Solutions::new(&node.store);
    let hash = template.block.hash();
    let chain = node.chain.clone();
    let node = Arc::new(Mutex::new(node));
    node.lock().unwrap().limits.duration = std::time::Duration::ZERO;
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
    assert!(node.lock().unwrap().chain.get_block(&hash).is_ok());
    assert_eq!(solutions.pending().unwrap(), vec![result.work_id]);
    std::thread::scope(|scope| {
        let header_pmmr = chain.header_pmmr();
        let reader = header_pmmr.read();
        let (send, receive) = std::sync::mpsc::sync_channel(1);
        let journal = &solutions;
        let chain = &chain;
        scope.spawn(move || {
            grin_core::global::set_local_chain_type(grin_core::global::ChainTypes::AutomatedTesting);
            send.send(journal.relay_saved(chain, result.work_id)).unwrap();
        });
        let replay = receive.recv_timeout(std::time::Duration::from_secs(3));
        drop(reader);
        assert_eq!(replay.unwrap().unwrap().unwrap().hash(), hash);
    });
    node.lock().unwrap().limits = crate::limits::Limits::default();
    let reopened = Solutions::new(&node.lock().unwrap().store);
    reopened.replay(&node).unwrap();
    assert!(reopened.pending().unwrap().is_empty());
    assert!(node
        .lock()
        .unwrap()
        .store
        .heads()
        .unwrap()
        .iter()
        .any(|head| head.tip == result.work_id));
}
#[test]
fn full_peer_winner_queue_still_submits_the_journaled_block() {
    use grin_core::core::hash::Hashed;

    let (mut node, wallet, payments, _dir) = crate::node::tests::setup();
    let template = winning_template(&mut node, &wallet, &payments);
    let solutions = Solutions::new(&node.store);
    let id = solutions.save(&template, &template.block).unwrap();
    let (send, receive) = std::sync::mpsc::sync_channel(1);
    let genesis = node.chain.genesis().hash();
    send.try_send(node.chain.get_block(&genesis).unwrap())
        .unwrap();
    let hash = template.block.hash();
    forward_peer_winner(&node.chain, &send, template.block);

    assert_eq!(node.chain.head().unwrap().last_block_h, hash);
    assert_eq!(receive.try_recv().unwrap().hash(), genesis);
    assert_eq!(solutions.pending().unwrap(), vec![id]);
    assert!(node.store.heads().unwrap().is_empty());
}

#[test]
fn saved_winning_block_is_relayed_by_runtime_replay() {
    use grin_core::core::hash::Hashed;
    let (mut node, wallet, payments, _dir) = crate::node::tests::setup();
    let template = winning_template(&mut node, &wallet, &payments);
    let solutions = Solutions::new(&node.store);
    let id = solutions.save(&template, &template.block).unwrap();
    let hash = template.block.hash();
    assert!(node.chain.get_block(&hash).is_err());
    drop(solutions);
    let node = Arc::new(Mutex::new(node));
    let reopened = Solutions::new(&node.lock().unwrap().store);
    reopened.replay(&node).unwrap();
    assert!(node.lock().unwrap().chain.get_block(&hash).is_ok());
    assert!(reopened.pending().unwrap().is_empty());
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
fn saved_winner_completes_accounting_while_header_fork_leads_the_body_chain() {
    use crate::node::tests::{native_block, setup};

    let (mut node, wallet, payments, _dir) = setup();
    let genesis = node.chain.genesis();
    let parent = native_block(&node, &genesis, 200);
    assert!(submit_native(&node.chain, parent).unwrap());
    let winner = winning_template(&mut node, &wallet, &payments);
    let journal = Solutions::new(&node.store);
    let id = journal.save(&winner, &winner.block).unwrap();
    assert!(submit_native(&node.chain, winner.block.clone()).unwrap());
    assert_eq!(journal.pending().unwrap(), vec![id]);

    let mut side_parent = genesis;
    for child in 201..=202 {
        let side = native_block(&node, &side_parent, child);
        side_parent = side.header.clone();
        node.chain
            .process_block(side, grin_chain::Options::MINE)
            .unwrap();
    }
    let lead = native_block(&node, &side_parent, 203);
    node.chain
        .process_block_header(&lead.header, grin_chain::Options::MINE)
        .unwrap();
    assert_eq!(node.chain.header_head().unwrap().hash(), lead.hash());
    assert_eq!(node.chain.head().unwrap().hash(), winner.block.hash());

    let node = Arc::new(Mutex::new(node));
    journal.replay(&node).unwrap();
    assert!(journal.pending().unwrap().is_empty());
    assert_eq!(node.lock().unwrap().revision().unwrap().tip, Some(id));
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
    node.store.clear_selection().unwrap();
    node.store.retire(parent).unwrap();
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
    for _ in 0..4 {
        node.collect_turn(crate::unix_now_i64() + 3600, &|_| false)
            .unwrap();
    }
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
    solutions
        .db
        .solution_transaction::<_, Error>(|tx, _| {
            assert!(!solutions.runtime.retained_in(tx, retention(id))?);
            Ok(())
        })
        .unwrap();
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
fn transient_native_orphan_is_retained_but_pruned_parent_releases_the_intent() {
    use grin_core::core::hash::Hashed;
    let (mut node, signer, payments, _dir) = crate::node::tests::setup();
    let first = winning_template(&mut node, &signer, &payments);
    assert!(submit_native(&node.chain, first.block.clone()).unwrap());
    let stale = winning_template(&mut node, &signer, &payments);
    let solutions = Solutions::new(&node.store);
    let id = solutions.save(&stale, &stale.block).unwrap();
    for _ in 0..5 {
        let next = winning_template(&mut node, &signer, &payments);
        assert!(submit_native(&node.chain, next.block).unwrap());
    }
    assert!(node.profile.finance_low(node.chain.head().unwrap().height) > stale.job.anchor.height);
    let store = node.chain.store();
    let mut batch = store.batch().unwrap();
    batch.delete_block(&first.block.hash()).unwrap();
    batch.commit().unwrap();
    let node = Arc::new(Mutex::new(node));
    let error = solutions.replay(&node).unwrap_err();
    assert!(matches!(error, Error::NativeUnavailable(_)));
    assert_eq!(solutions.pending().unwrap(), vec![id]);
    let chain = node.lock().unwrap().chain.clone();
    let head = chain.head().unwrap();
    let mut batch = store.batch().unwrap();
    batch.save_body_tail(&head).unwrap();
    batch.commit().unwrap();
    solutions.replay(&node).unwrap();
    assert!(solutions.pending().unwrap().is_empty());
    solutions
        .db
        .solution_transaction::<_, Error>(|tx, _| {
            assert!(!solutions.runtime.retained_in(tx, retention(id))?);
            Ok(())
        })
        .unwrap();
}


#[test]
fn journal_relays_saved_winners_before_replaying_pool_accounting() {
    use crate::{node::tests::setup_with_limits, storage::StorageLimits};
    use grin_core::core::hash::Hashed;

    let (mut node, signer, payments, _dir) = setup_with_limits(None, StorageLimits::default());
    let first = winning_template(&mut node, &signer, &payments);
    let second = winning_template(&mut node, &signer, &payments);
    let hashes = [first.block.hash(), second.block.hash()];
    assert_ne!(hashes[0], hashes[1]);
    let node = Arc::new(Mutex::new(node));
    let solutions = Solutions::new(&node.lock().unwrap().store);
    let bad = [0; 32];
    solutions
        .db
        .auxiliary_write(&key(bad), b"bad original record")
        .unwrap();
    for template in [&first, &second] {
        solutions.save(template, &template.block).unwrap();
    }
    let pending = solutions.pending().unwrap();
    assert_eq!(pending.len(), 3);
    assert_eq!(pending[0], bad);
    let mut boundaries = 0;
    solutions
        .replay_with(&node, || {
            boundaries += 1;
            assert!(solutions.db.auxiliary_read(&key(bad)).unwrap().is_none());
            assert_eq!(solutions.pending().unwrap().len(), 1);
            let guard = node.lock().unwrap();
            for hash in &hashes {
                assert!(guard.chain.get_block(hash).is_ok());
            }
            Ok(())
        })
        .unwrap();
    assert_eq!(boundaries, 1);
    assert!(solutions.pending().unwrap().is_empty());
}

#[test]
fn mismatched_solution_identity_removes_journal_entry_and_releases_retention() {
    let (mut node, signer, payments, _dir) = crate::node::tests::setup();
    let template = winning_template(&mut node, &signer, &payments);
    let solutions = Solutions::new(&node.store);
    let id = solutions.save(&template, &template.block).unwrap();
    let mut other = template.block.clone();
    other.header.pow.nonce ^= 1;
    assert_ne!(
        codec::hash("WORK_ID", &native::native_bytes(&other.header).unwrap()),
        id
    );
    solutions
        .db
        .auxiliary_write(&key(id), &native::native_bytes(&other).unwrap())
        .unwrap();

    let node = Arc::new(Mutex::new(node));
    solutions.replay(&node).unwrap();
    assert!(solutions.pending().unwrap().is_empty());
    assert!(!solutions
        .db
        .auxiliary_snapshot::<_, Error>(|tx, _| Ok(solutions
            .runtime
            .retained_in(tx, retention(id))?))
        .unwrap());
    solutions.replay(&node).unwrap();
}

#[test]
fn rejected_pool_accounting_removes_the_journal_entry_after_native_acceptance() {
    use grin_core::core::hash::Hashed;
    let (mut node, wallet, payments, _dir) = crate::node::tests::setup();
    let mut template = winning_template(&mut node, &wallet, &payments);
    template.job.pool_id[0] ^= 1;
    let solutions = Solutions::new(&node.store);
    let id = solutions.save(&template, &template.block).unwrap();
    let native_hash = template.block.hash();
    let node = Arc::new(Mutex::new(node));

    solutions.replay(&node).unwrap();
    assert!(node.lock().unwrap().chain.get_block(&native_hash).is_ok());
    assert!(solutions.pending().unwrap().is_empty());
    assert!(!solutions
        .db
        .auxiliary_snapshot::<_, Error>(|tx, _| Ok(solutions
            .runtime
            .retained_in(tx, retention(id))?))
        .unwrap());
    solutions.replay(&node).unwrap();
}

#[test]
fn corrupt_local_solution_material_keeps_the_journal_entry_for_replay() {
    use grin_core::core::hash::Hashed;
    let (mut node, wallet, payments, _dir) = crate::node::tests::setup();
    let template = winning_template(&mut node, &wallet, &payments);
    let solutions = Solutions::new(&node.store);
    let id = solutions.save(&template, &template.block).unwrap();
    let original = solutions.db.auxiliary_read(&key(id)).unwrap().unwrap();
    let material = Key::new(Kind::Finder, template.job.finder_reward);
    solutions
        .runtime
        .corrupt_object_payload_for_test(
            route(material),
            None,
        )
        .unwrap();
    let node = Arc::new(Mutex::new(node));
    assert!(matches!(
        solutions.replay(&node),
        Err(Error::Invalid("stored object digest"))
    ));
    assert_eq!(
        solutions.db.auxiliary_read(&key(id)).unwrap().unwrap(),
        original
    );
    assert!(node
        .lock()
        .unwrap()
        .chain
        .get_block(&template.block.hash())
        .is_ok());
    assert!(solutions
        .db
        .auxiliary_snapshot::<_, Error>(|tx, _| Ok(solutions
            .runtime
            .retained_in(tx, retention(id))?))
        .unwrap());
    assert!(matches!(
        solutions.replay(&node),
        Err(Error::Invalid("stored object digest"))
    ));
    assert_eq!(
        solutions.db.auxiliary_read(&key(id)).unwrap().unwrap(),
        original
    );
}

#[test]
fn corrupt_work_addressed_core_keeps_the_journal_entry_for_replay() {
    use grin_core::core::hash::Hashed;
    let (mut node, wallet, payments, _dir) = crate::node::tests::setup();
    let template = winning_template(&mut node, &wallet, &payments);
    let solutions = Solutions::new(&node.store);
    let id = solutions.save(&template, &template.block).unwrap();
    let original = solutions.db.auxiliary_read(&key(id)).unwrap().unwrap();
    let material = Key::new(Kind::Core, id);
    // Core is header Blob then inline Job. Flip the first job byte (pool id),
    // keeping valid outer encoding, WorkID, seal, and physical digest header.
    let payload_offset = 4 + native::native_bytes(&template.block.header).unwrap().len();
    solutions
        .runtime
        .corrupt_object_payload_for_test(
            route(material),
            Some(payload_offset),
        )
        .unwrap();
    let node = Arc::new(Mutex::new(node));
    assert!(matches!(
        solutions.replay(&node),
        Err(Error::Invalid("stored object digest"))
    ));
    assert_eq!(
        solutions.db.auxiliary_read(&key(id)).unwrap().unwrap(),
        original
    );
    assert!(node
        .lock()
        .unwrap()
        .chain
        .get_block(&template.block.hash())
        .is_ok());
    assert!(solutions
        .db
        .auxiliary_snapshot::<_, Error>(|tx, _| Ok(solutions
            .runtime
            .retained_in(tx, retention(id))?))
        .unwrap());
    assert!(matches!(
        solutions.replay(&node),
        Err(Error::Invalid("stored object digest"))
    ));
    assert_eq!(
        solutions.db.auxiliary_read(&key(id)).unwrap().unwrap(),
        original
    );
}

#[test]
fn rejected_pool_accounting_does_not_block_a_valid_saved_winner() {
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
    let bad_id = save(&bad);
    assert_ne!(bad_id, good_id);
    let node = Arc::new(Mutex::new(node));
    solutions.replay(&node).unwrap();
    assert!(solutions.pending().unwrap().is_empty());
    assert!(node
        .lock()
        .unwrap()
        .store
        .heads()
        .unwrap()
        .iter()
        .any(|head| head.tip == good_id));
}
