use super::*;

#[test]
fn disconnected_undecided_forks_converge_after_their_boundaries_age_out() {
    use ForkComparison::{PreferLeft, PreferRight, Undecided};

    let (mut left, signer, payments, dir) =
        setup_with_limits(Some(1_024), StorageLimits::default());
    left.profile.extend_finance_fixture(4);
    left.profile.set_receipt_windows(4);
    left.profile.overrides.score_receipts = Some(4);
    left.store
        .attach_native(left.chain.clone(), left.profile.clone())
        .unwrap();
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

    // Both branches exhaust the cap at height 1. B has more work at height 2.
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
            left.compare_verified_branches(height, a, &a_facts, b, &b_facts)
                .unwrap(),
            ab
        );
        assert_eq!(
            right
                .compare_verified_branches(height, b, &b_facts, a, &a_facts)
                .unwrap(),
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
    assert_comparisons(&left, &right, Undecided, Undecided);
    acquire(&right, &mut left, b);
    acquire(&left, &mut right, a);
    assert_incumbent(&left, a, b);
    assert_incumbent(&right, b, a);

    // The lower edge of the scoring window still includes height 1.
    advance_grin(&left, 3);
    advance_grin(&left, 4);
    recover(&mut left);
    recover(&mut right);
    let low = left.profile.work_low(left.view().unwrap().head.height);
    assert_eq!(low, 1);
    assert_incumbent(&left, a, b);
    assert_incumbent(&right, b, a);
    assert_comparisons(&left, &right, Undecided, Undecided);

    advance_grin(&left, 5);
    recover(&mut left);
    recover(&mut right);
    let low = left.profile.work_low(left.view().unwrap().head.height);
    assert_eq!(low, 2);
    assert_comparisons(&left, &right, PreferRight, PreferLeft);
    for node in [&left, &right] {
        assert_eq!(node.parent().unwrap(), Parent::Receipt(b));
    }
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
    assert_eq!(retained(&receiver), BTreeSet::from([weakest, weak, incumbent]));

    acquire(&branches[2].0, &mut receiver, stronger);
    assert_eq!(receiver.parent().unwrap(), Parent::Receipt(incumbent));
    assert_eq!(retained(&receiver), BTreeSet::from([weak, stronger, incumbent]));

    acquire(&branches[4].0, &mut receiver, winner);
    assert_eq!(receiver.parent().unwrap(), Parent::Receipt(winner));
    assert_eq!(retained(&receiver), BTreeSet::from([stronger, incumbent, winner]));
    assert_eq!(receiver.published.read().unwrap().heads[0], winner);
    assert!(receiver.can_continue_from(incumbent));
}

#[test]
fn mined_branch_recovers_after_six_native_blocks_without_a_share() {
    let (mut source, signer, wallet, dir) = setup_with_difficulty(Some(1_024));
    source.profile.extend_finance_fixture(10);
    source.profile.set_receipt_windows(8);
    // Put the fixture's initial target above the graph floor without making
    // its six real Grin blocks more expensive to mine.
    source.profile.overrides.share_divisor = Some(16);
    source
        .store
        .attach_native(source.chain.clone(), source.profile.clone())
        .unwrap();
    let base = source.chain.genesis().timestamp.timestamp();
    let (first, _) = share_at(&mut source, &signer, &wallet, Some(base + 10));
    let (second, _) = share_at(&mut source, &signer, &wallet, Some(base + 12));
    let (before, submitted) = share_at(&mut source, &signer, &wallet, Some(base + 22));
    assert_eq!(submitted.job.difficulty, 76);
    for height in 1..=6 {
        let block = native_block(&source, &source.chain.head_header().unwrap(), 810 + height);
        source
            .chain
            .process_block(block, grin_chain::Options::NONE)
            .unwrap();
        if height >= 5 {
            let view = source.view().unwrap();
            let mut validator = Validator::bounded(
                &source.store,
                &view,
                source.limits.clone(),
                source.cancel.clone(),
            );
            assert_eq!(
                validator
                    .share_difficulty(&Parent::Receipt(before), &view.head)
                    .unwrap(),
                if height == 5 { 76 } else { 38 }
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
    assert_eq!(job.job.difficulty, 38);
    let (next, job) = share_at(&mut source, &signer, &wallet, Some(anchor + 11));
    assert_eq!(job.job.parent, Parent::Receipt(resumed));
    assert_eq!(job.job.difficulty, 38);
    let (tip, job) = share_at(&mut source, &signer, &wallet, Some(anchor + 30));
    assert_eq!(job.job.parent, Parent::Receipt(next));
    assert_eq!(job.job.difficulty, 46);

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
    let record = facts.zero_fee_payout().unwrap();
    assert_eq!(
        record
            .receipts
            .iter()
            .map(|row| row.work_id)
            .collect::<Vec<_>>(),
        vec![tip, next, resumed, before, second, first]
    );
    assert_eq!(record.difficulty, 39);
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
    crate::mining::submission::Solutions::new(&node.store)
        .discard_test_intents()
        .unwrap();
    let keep = node.collection_keep().unwrap();
    for _ in 0..32 {
        node.store
            .collect(&keep, crate::unix_now_i64() + 1)
            .unwrap();
    }
    assert!(matches!(
        node.store.read(Key::new(Kind::Finder, finder_rewards[0])),
        Err(Error::Unavailable(_))
    ));
    drop(node);
    let store = Store::open(&path, profile.pool_id, limits).unwrap();
    let mut cold = Node::start(chain, profile, store, Limits::default(), synchronized()).unwrap();
    let result = cold.prepare_recovery().unwrap().unwrap().run();
    let result = cold.finish_recovery(result);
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
        facts.financial().unwrap().record,
        warm.financial().unwrap().record
    );
    assert_eq!(
        facts.branch().unwrap().anchored_work(low),
        expected_score
    );
    let parent = cold.chain.get_header_by_height(23).unwrap();
    reorg(&cold, &parent);
    recover(&mut cold);
    assert_eq!(cold.parent().unwrap(), Parent::Receipt(shares[3]));
}

#[test]
fn equal_disconnected_scores_converge_on_the_smaller_tip_id() {
    let (mut left, signer, payments, dir) =
        setup_with_limits(Some(10_240), StorageLimits::default());
    let mut right = Node::start(
        left.chain.clone(),
        left.profile.clone(),
        Store::open(
            &dir.path().join("tied-right"),
            left.profile.pool_id,
            StorageLimits::default(),
        )
        .unwrap(),
        Limits::default(),
        synchronized(),
    )
    .unwrap();
    let base = left.chain.genesis().timestamp.timestamp();
    let a = share_at(&mut left, &signer, &payments, Some(base + 10)).0;
    let b = share_at(&mut right, &signer, &payments, Some(base + 110)).0;
    let (_, a_facts) = left.evaluate_cached(a).unwrap();
    let (_, b_facts) = right.evaluate_cached(b).unwrap();
    let a_branch = a_facts.branch().unwrap();
    let b_branch = b_facts.branch().unwrap();
    assert!(a_branch.boundary.is_none() && b_branch.boundary.is_none());
    assert_eq!(a_branch.anchored_work(0), b_branch.anchored_work(0));
    let (winner, winning_tip, winning_facts, loser, losing_tip, losing_facts) = if a < b {
        (&left, a, &a_facts, &mut right, b, &b_facts)
    } else {
        (&right, b, &b_facts, &mut left, a, &a_facts)
    };
    assert_eq!(
        winner
            .compare_verified_branches(
                winner.chain.head().unwrap().height,
                losing_tip,
                losing_facts,
                winning_tip,
                winning_facts
            )
            .unwrap(),
        ForkComparison::PreferRight
    );
    assert_eq!(
        loser
            .compare_verified_branches(
                loser.chain.head().unwrap().height,
                winning_tip,
                winning_facts,
                losing_tip,
                losing_facts
            )
            .unwrap(),
        ForkComparison::PreferLeft
    );
    acquire(winner, loser, winning_tip);
    assert_eq!(loser.parent().unwrap(), Parent::Receipt(winning_tip));
    assert_eq!(loser.store.heads().unwrap().len(), 2);
}
