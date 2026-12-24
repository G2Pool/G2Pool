use super::*;

#[test]
fn disconnected_incomplete_forks_prefer_higher_proven_work() {
    let (mut left, signer, payments, dir) =
        setup_with_limits(Some(1_024), StorageLimits::default());
    left.profile.extend_finance_fixture(4);
    left.profile.set_receipt_windows(4);
    left.profile.overrides.score_receipts = Some(4);
    let mut store = Store::open(
        &dir.path().join("undecided-right"),
        left.profile.pool_id,
        StorageLimits::default(),
    )
    .unwrap();
    store.bind_wallet(signer.account()).unwrap();
    let mut right = Node::start(
        left.chain.clone(),
        left.profile.clone(),
        store,
        Limits::default(),
        synchronized(),
    )
    .unwrap();

    let advance_grin = |node: &Node, child| {
        let parent = node.chain.head_header().unwrap();
        let block = native_block(node, &parent, child);
        node.chain
            .process_block(block, grin_chain::Options::MINE)
            .unwrap();
    };
    let mine = |node: &mut Node, offset, count| {
        let start = node.chain.head_header().unwrap().timestamp.timestamp() + offset;
        (0..count)
            .map(|step| share_at(node, &signer, &payments, Some(start + 10 * step)).0)
            .last()
            .unwrap()
    };

    // A disjoint higher-work chain beats an incomplete low-difficulty spam
    // fork immediately, without waiting for its capped boundary to age out.
    advance_grin(&left, 1);
    mine(&mut left, 5, 5);
    mine(&mut right, 10, 5);
    advance_grin(&left, 2);
    let a = mine(&mut left, 5, 1);
    let b = mine(&mut right, 10, 2);

    let assert_comparisons = |left: &Node, right: &Node, ab, ba| {
        let height = left.view().unwrap().head.height;
        let (_, a_facts) = left.evaluate_cached(a).unwrap();
        let (_, b_facts) = right.evaluate_cached(b).unwrap();
        let a_branch = a_facts.branch().unwrap();
        let b_branch = b_facts.branch().unwrap();
        assert!(a_branch.common_primary(b_branch).is_none());
        assert_eq!(
            compare_fork_scores(&left.profile, height, a, &a_facts, b, &b_facts).unwrap(),
            ab
        );
        assert_eq!(
            compare_fork_scores(&right.profile, height, b, &b_facts, a, &a_facts).unwrap(),
            ba
        );
    };
    let assert_incumbent = |node: &Node, incumbent, rival| {
        assert_eq!(node.parent().unwrap(), Parent::Receipt(incumbent));
        let heads = &node.published.read().unwrap().heads;
        assert_eq!(heads.len(), 2);
        assert!(heads.contains(&incumbent) && heads.contains(&rival));
    };

    let low = left.profile.work_low(2);
    assert_eq!(low, 0);
    let height = left.view().unwrap().head.height;
    for (node, tip) in [(&left, a), (&right, b)] {
        let (_, facts) = node.evaluate_cached(tip).unwrap();
        let score = ForkScore::new(
            facts.branch().unwrap(),
            &facts,
            &node.profile,
            height,
            0,
        )
        .unwrap();
        assert!(!score.at(low).unwrap().1);
    }
    assert_comparisons(&left, &right, false, true);
    acquire(&right, &mut left, b);
    acquire(&left, &mut right, a);
    assert_incumbent(&left, b, a);
    assert_incumbent(&right, b, a);

    // The lower edge of the scoring window still includes height 1.
    advance_grin(&left, 3);
    advance_grin(&left, 4);
    recover(&mut left);
    recover(&mut right);
    let low = left.profile.work_low(left.view().unwrap().head.height);
    assert_eq!(low, 1);
    assert_incumbent(&left, b, a);
    assert_incumbent(&right, b, a);
    assert_comparisons(&left, &right, false, true);

    advance_grin(&left, 5);
    recover(&mut left);
    recover(&mut right);
    let low = left.profile.work_low(left.view().unwrap().head.height);
    assert_eq!(low, 2);
    assert_comparisons(&left, &right, false, true);
    for node in [&left, &right] {
        assert_eq!(node.parent().unwrap(), Parent::Receipt(b));
    }
}

#[test]
fn child_extending_capped_parent_beats_parent_after_difficulty_drop() {
    let (mut branch, signer, payments, _dir) =
        setup_with_limits(Some(1_024), StorageLimits::default());
    branch.profile.extend_finance_fixture(4);
    branch.profile.set_receipt_windows(4);
    branch.profile.overrides.score_receipts = Some(4);
    branch.profile.overrides.share_divisor = Some(2);
    let parent = branch.chain.head_header().unwrap();
    let block = native_block(&branch, &parent, 1);
    branch
        .chain
        .process_block(block, grin_chain::Options::MINE)
        .unwrap();
    let base = branch.chain.head_header().unwrap().timestamp.timestamp();
    let mut parent_tip = [0; 32];
    for timestamp in [10, 20, 30, 40, 5_000] {
        parent_tip = share_at(&mut branch, &signer, &payments, Some(base + timestamp)).0;
    }
    let (_, parent_facts) = branch.evaluate_cached(parent_tip).unwrap();
    let (child, _) = share_at(&mut branch, &signer, &payments, Some(base + 5_010));
    let (_, child_facts) = branch.evaluate_cached(child).unwrap();
    let height = branch.view().unwrap().head.height;
    let low = branch.profile.work_low(height);
    let parent_score = ForkScore::new(
        parent_facts.branch().unwrap(),
        &parent_facts,
        &branch.profile,
        height,
        0,
    )
    .unwrap();
    let child_score = ForkScore::new(
        child_facts.branch().unwrap(),
        &child_facts,
        &branch.profile,
        height,
        0,
    )
    .unwrap();
    let (parent_work, parent_complete) = parent_score.at(low).unwrap();
    let (child_work, child_complete) = child_score.at(low).unwrap();
    assert!(parent_complete && !child_complete);
    assert!(child_work < parent_work);
    assert!(compare_fork_scores(
        &branch.profile,
        height,
        child,
        &child_facts,
        parent_tip,
        &parent_facts
    )
    .unwrap());
    assert!(!compare_fork_scores(
        &branch.profile,
        height,
        parent_tip,
        &parent_facts,
        child,
        &child_facts
    )
    .unwrap());
}

#[test]
fn full_head_set_keeps_the_stronger_disconnected_alternatives() {
    let (source, signer, payments, dir) = setup_with_difficulty(Some(10_240));
    let open = |name: &str, limits| {
        Node::start(
            source.chain.clone(),
            source.profile.clone(),
            Store::open(&dir.path().join(name), source.profile.pool_id, limits).unwrap(),
            Limits::default(),
            synchronized(),
        )
        .unwrap()
    };
    let base = source.chain.genesis().timestamp.timestamp();
    let branches: Vec<_> = (1..=5)
        .map(|length| {
            let mut donor = open(&format!("branch-{length}"), StorageLimits::default());
            let tip = (1..=length)
                .map(|i| {
                    share_at(
                        &mut donor,
                        &signer,
                        &payments,
                        Some(base + 100 * length + 10 * i),
                    )
                    .0
                })
                .last()
                .unwrap();
            (donor, tip)
        })
        .collect();
    let [weakest, weak, stronger, incumbent, winner] = std::array::from_fn(|i| branches[i].1);
    let mut receiver = open(
        "receiver",
        StorageLimits {
            heads: 3,
            ..Default::default()
        },
    );
    let retained = |node: &Node| {
        node.store
            .heads()
            .unwrap()
            .into_iter()
            .map(|head| head.tip)
            .collect::<BTreeSet<_>>()
    };
    for index in [3, 0, 1] {
        let (donor, tip) = &branches[index];
        acquire(donor, &mut receiver, *tip);
    }
    assert_eq!(receiver.parent().unwrap(), Parent::Receipt(incumbent));
    assert_eq!(
        retained(&receiver),
        BTreeSet::from([weakest, weak, incumbent])
    );

    acquire(&branches[2].0, &mut receiver, stronger);
    assert_eq!(receiver.parent().unwrap(), Parent::Receipt(incumbent));
    assert_eq!(
        retained(&receiver),
        BTreeSet::from([weak, stronger, incumbent])
    );

    acquire(&branches[4].0, &mut receiver, winner);
    assert_eq!(receiver.parent().unwrap(), Parent::Receipt(winner));
    assert_eq!(
        retained(&receiver),
        BTreeSet::from([stronger, incumbent, winner])
    );
    assert_eq!(receiver.published.read().unwrap().heads[0], winner);
}

#[test]
fn mined_branch_recovers_after_six_native_blocks_without_a_share() {
    let (mut source, signer, wallet, dir) = setup_with_difficulty(Some(1_024));
    source.profile.extend_finance_fixture(10);
    source.profile.set_receipt_windows(8);
    // Put the fixture's initial target above the graph floor without making
    // its six real Grin blocks more expensive to mine.
    source.profile.overrides.share_divisor = Some(16);
    let base = source.chain.genesis().timestamp.timestamp();
    let (first, _) = share_at(&mut source, &signer, &wallet, Some(base + 10));
    let (second, _) = share_at(&mut source, &signer, &wallet, Some(base + 12));
    let (before, submitted) = share_at(&mut source, &signer, &wallet, Some(base + 22));
    assert_eq!(submitted.job.difficulty, 66);
    for height in 1..=6 {
        let block = native_block(&source, &source.chain.head_header().unwrap(), 810 + height);
        source
            .chain
            .process_block(block, grin_chain::Options::NONE)
            .unwrap();
        if height >= 5 {
            let view = source.view().unwrap();
            let mut state = crate::consensus::EvalState::default();
            let mut validator = Validator::bounded(
                &source.store,
                &view,
                source.limits.clone(),
                source.cancel.clone(),
                &mut state,
            );
            assert_eq!(
                validator
                    .share_difficulty(&Parent::Receipt(before), &view.head)
                    .unwrap(),
                if height == 5 { 66 } else { 33 }
            );
            let mut required = BTreeSet::from([Key::new(Kind::Core, before)]);
            if height == 5 {
                required.extend([first, second].map(|id| Key::new(Kind::Core, id)));
            }
            assert_eq!(validator.dependencies().unwrap(), required);
        }
    }

    // A cold receiver can still join the pre-gap root within finance history
    // before mining resumes.
    let paused_dir = tempfile::tempdir().unwrap();
    let paused_store = Store::open(
        &paused_dir.path().join("paused-join"),
        source.profile.pool_id,
        StorageLimits::default(),
    )
    .unwrap();
    let mut paused = Node::start(
        source.chain.clone(),
        source.profile.clone(),
        paused_store,
        Limits::default(),
        synchronized(),
    )
    .unwrap();
    acquire(&source, &mut paused, before);
    assert_eq!(paused.parent().unwrap(), Parent::Receipt(before));

    let anchor = source.chain.head_header().unwrap().timestamp.timestamp();
    let (resumed, job) = share_at(&mut source, &signer, &wallet, Some(anchor + 10));
    assert_eq!(job.job.parent, Parent::Receipt(before));
    assert_eq!(job.job.anchor.height, 6);
    assert_eq!(job.job.difficulty, 33);
    let (next, job) = share_at(&mut source, &signer, &wallet, Some(anchor + 11));
    assert_eq!(job.job.parent, Parent::Receipt(resumed));
    assert_eq!(job.job.difficulty, 33);
    let (tip, job) = share_at(&mut source, &signer, &wallet, Some(anchor + 30));
    assert_eq!(job.job.parent, Parent::Receipt(next));
    assert_eq!(job.job.difficulty, 34);

    let store = Store::open(
        &dir.path().join("cold-restart-after-gap"),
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
    let cold = acquire(&source, &mut target, tip);
    assert_eq!(target.parent().unwrap(), Parent::Receipt(tip));
    let (warm, _) = source.evaluate_cached(tip).unwrap();
    assert_eq!(warm.required, cold.required);
    let (_, facts) = target.evaluate_cached(tip).unwrap();
    let record = &facts.zero_fee_plan().unwrap().record;
    assert_eq!(
        record
            .receipts
            .iter()
            .map(|row| row.work_id)
            .collect::<Vec<_>>(),
        vec![tip, next, resumed, before, second, first]
    );
    assert_eq!(record.difficulty, 33);
}

#[test]
fn slow_rolling_window_matches_cold_recovery_and_reorg() {
    let (original, signer, payments, dir) = setup();
    let mut profile = original.profile.clone();
    profile.set_receipt_windows(12);
    profile.extend_finance_fixture(8);

    let chain = original.chain.clone();
    drop(original);
    let path = dir.path().join("slow");
    let limits = StorageLimits {
        heads: 1,
        ..Default::default()
    };
    let mut store = Store::open(&path, profile.pool_id, limits.clone()).unwrap();
    store.bind_wallet(signer.account()).unwrap();
    let mut node = Node::start(
        chain.clone(),
        profile.clone(),
        store,
        Limits::default(),
        synchronized(),
    )
    .unwrap();
    let mut tip = [0; 32];
    let mut finder_rewards = Vec::new();
    let mut shares = Vec::new();
    for round in 0..5 {
        if round > 0 {
            for child in 0..6 {
                let parent = chain.head_header().unwrap();
                let block = native_block(&node, &parent, 1000 + round * 6 + child);
                chain
                    .process_block(block, grin_chain::Options::MINE)
                    .unwrap();
            }
        }
        let timestamp = chain.head_header().unwrap().timestamp.timestamp() + 1;
        let (next, template) = share_at(&mut node, &signer, &payments, Some(timestamp));
        tip = next;
        shares.push(tip);
        finder_rewards.push(template.job.finder_reward);
        assert_eq!(node.parent().unwrap(), Parent::Receipt(tip));
    }
    assert_eq!(chain.head_header().unwrap().height, 24);
    let (evaluation, warm) = node.evaluate_cached(tip).unwrap();
    let full = warm.branch().unwrap().full(
        node.profile.receipt_window(),
        node.profile.finance_low(evaluation.anchor.height),
    );
    assert_eq!(full, [shares[3], shares[4]].into_iter().collect());
    let low = profile.work_low(chain.head_header().unwrap().height);
    let expected_score = warm.branch().unwrap().anchored_work(low);
    node.store.discard_test_intents().unwrap();
    let keep = node.collection_keep().unwrap();
    let now = crate::unix_now();
    for now in [now, now + crate::storage::ACQUISITION_LIFETIME] {
        node.store.collect(&keep, now).unwrap();
    }
    assert!(matches!(
        node.store.read(Key::new(Kind::Finder, finder_rewards[0])),
        Err(Error::Unavailable(_))
    ));
    drop(node);
    let store = Store::open(&path, profile.pool_id, limits).unwrap();
    let mut cold = Node::start(chain, profile, store, Limits::default(), synchronized()).unwrap();
    let (turn, outcome) = cold.prepare_pending_head().unwrap().unwrap().run();
    let result = cold.finish_turn(turn, outcome);
    assert!(result.is_ok());
    recover(&mut cold);
    assert_eq!(cold.parent().unwrap(), Parent::Receipt(tip));
    let (evaluation, facts) = cold.evaluate_cached(tip).unwrap();
    assert_eq!(
        facts.branch().unwrap().full(
            cold.profile.receipt_window(),
            cold.profile.finance_low(evaluation.anchor.height)
        ),
        full
    );
    assert_eq!(
        facts.zero_fee_plan().unwrap().record,
        warm.zero_fee_plan().unwrap().record
    );
    assert_eq!(facts.branch().unwrap().anchored_work(low), expected_score);
    let parent = cold.chain.get_header_by_height(23).unwrap();
    reorg(&cold, &parent);
    recover(&mut cold);
    assert_eq!(cold.parent().unwrap(), Parent::Receipt(shares[3]));
}
