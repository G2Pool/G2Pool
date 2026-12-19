use super::*;

#[test]
fn lower_target_tip_can_win_after_ordinary_sync() {
    let (mut candidate, signer, payments, dir) = setup_with_difficulty(Some(1_024));
    candidate.profile.overrides.share_divisor = Some(16);
    candidate
        .store
        .attach_native(candidate.chain.clone(), candidate.profile.clone())
        .unwrap();
    let open = |name| {
        let profile = candidate.profile.clone();
        let store = Store::open(&dir.path().join(name), profile.pool_id, Default::default()).unwrap();
        Node::start(
            candidate.chain.clone(),
            profile,
            store,
            Limits::default(),
            synchronized(),
        )
        .unwrap()
    };
    let mut receiver = open("low-target-receiver");
    let mut ordinary = open("ordinary-donor");
    let base = candidate.chain.genesis().timestamp.timestamp();
    let (incumbent, _) = share_at(&mut receiver, &signer, &payments, Some(base + 5));
    let (ordinary_tip, _) = share_at(&mut ordinary, &signer, &payments, Some(base + 15));
    // The long interval lowers the fourth share's target after three solid shares.
    let (tip, template) = [10, 20, 120, 130]
        .into_iter()
        .map(|offset| share_at(&mut candidate, &signer, &payments, Some(base + offset)))
        .last()
        .unwrap();
    let incumbent_score = &receiver.retained_scores[&incumbent];
    assert!(template.job.difficulty * 2 < incumbent_score.min_receipt_difficulty.unwrap());
    let low = receiver.profile.work_low(receiver.view().unwrap().head.height);
    let ((candidate_work, _), _) = candidate.retained_scores[&tip].at(low).unwrap();
    let ((incumbent_work, _), _) = incumbent_score.at(low).unwrap();
    assert!(candidate_work > incumbent_work);

    stage_speculative_tip(&candidate, &mut receiver, tip);
    assert!(receiver.peer_tip_is_low_priority(tip).unwrap());
    let PeerTurn::Validate(turn) = receiver.prepare_peer_turn(tip).unwrap() else {
        panic!("low-priority candidate should get a validation turn");
    };

    // An in-flight low-priority turn leaves ordinary staging and acquisition available.
    stage_speculative_tip(&ordinary, &mut receiver, ordinary_tip);
    acquire(&ordinary, &mut receiver, ordinary_tip);
    assert!(receiver.knows_head(ordinary_tip));

    let (turn, outcome) = (*turn).run();
    match receiver.finish_turn(turn, outcome).unwrap() {
        EvaluationProgress::Missing(key) => fetch_missing(&candidate, &mut receiver, tip, key),
        EvaluationProgress::Pending => {}
        _ => panic!("the speculative tip still needs its branch"),
    }
    acquire(&candidate, &mut receiver, tip);
    assert_eq!(receiver.parent().unwrap(), Parent::Receipt(tip));
}

#[test]
fn disconnected_branch_can_return_when_its_newest_receipt_is_trimmed() {
    let (mut returning, signer, wallet, dir) = setup_with_difficulty(Some(1_024));
    returning.profile.extend_finance_fixture(10);
    returning.profile.set_receipt_windows(11);
    returning.profile.overrides.score_receipts = Some(11);
    returning
        .store
        .attach_native(returning.chain.clone(), returning.profile.clone())
        .unwrap();
    let start = returning.chain.genesis().timestamp.timestamp();
    for step in 0..12 {
        share_at(&mut returning, &signer, &wallet, Some(start + 1 + 5 * step));
    }
    for height in 1..=6 {
        let parent = returning.chain.head_header().unwrap();
        let block = native_block(&returning, &parent, 1810 + height);
        returning
            .chain
            .process_block(block, grin_chain::Options::MINE)
            .unwrap();
    }
    let head = returning.chain.head_header().unwrap();
    let still_running = |name| {
        let profile = returning.profile.clone();
        let mut store =
            Store::open(&dir.path().join(name), profile.pool_id, Default::default()).unwrap();
        store.bind_wallet(signer.account()).unwrap();
        Node::start(
            returning.chain.clone(),
            profile,
            store,
            Limits::default(),
            synchronized(),
        )
        .unwrap()
    };
    let mut incumbent = still_running("disconnected-incumbent");
    let old = share_at(
        &mut incumbent,
        &signer,
        &wallet,
        Some(head.timestamp.timestamp() + 5),
    )
    .0;
    let resumed = share_at(
        &mut returning,
        &signer,
        &wallet,
        Some(head.timestamp.timestamp() + 10),
    )
    .0;
    let anchor = returning.view().unwrap().head;
    let candidate = returning.verified_facts(&anchor).unwrap();
    let retained = incumbent.verified_facts(&anchor).unwrap();
    let branch = candidate.branch().unwrap();
    let low = returning.profile.work_low(head.height);
    assert!(branch.boundary.is_some());
    let mut samples: Vec<_> = branch
        .recent(11, low)
        .map(|receipt| (receipt.timestamp, receipt.height))
        .collect();
    samples.sort_unstable();
    assert_eq!(samples.len(), 11);
    assert_eq!((samples[1].1, samples[9].1, samples[10].1), (0, 0, 6));
    assert_eq!(samples[9].0 - samples[1].0, 40);
    assert!(branch.window_score(11, low) > retained.branch().unwrap().window_score(11, low));
    assert_eq!(
        incumbent
            .compare_verified_branches(head.height, resumed, candidate, old, retained)
            .unwrap(),
        ForkComparison::PreferLeft
    );
    acquire(&returning, &mut incumbent, resumed);
    assert_eq!(incumbent.parent().unwrap(), Parent::Receipt(resumed));
    assert_eq!(
        incumbent.warm.as_ref().unwrap().1.zero_fee_payout(),
        candidate.zero_fee_payout()
    );
}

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
    for tip in [a, b] {
        let score = &left.retained_scores[&tip];
        assert_eq!(score.incomplete_at, Some(1));
        assert!(!score.at(low).unwrap().1);
    }

    // The lower edge of the scoring window still includes height 1.
    advance_grin(&left, 3);
    advance_grin(&left, 4);
    recover(&mut left);
    recover(&mut right);
    let low = left.profile.work_low(left.view().unwrap().head.height);
    assert_eq!(low, 1);
    assert_incumbent(&left, a, b);
    assert_incumbent(&right, b, a);
    assert!(!left.retained_scores[&a].at(low).unwrap().1);
    assert!(!left.retained_scores[&b].at(low).unwrap().1);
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
fn short_branches_preserve_the_preferred_tip_across_refresh_and_restart() {
    let (mut left, signer, payments, dir) = setup();
    let object_limit = 500;
    let peer = |name: &str| {
        let store = Store::open(
            &dir.path().join(name),
            left.profile.pool_id,
            StorageLimits {
                objects: object_limit,
                ..Default::default()
            },
        )
        .unwrap();
        Node::start(
            left.chain.clone(),
            left.profile.clone(),
            store,
            Limits::default(),
            synchronized(),
        )
        .unwrap()
    };
    let mut right = peer("right");
    let mut target = peer("target");
    let timestamp = left.chain.genesis().timestamp.timestamp() + 60;
    let a = share_at(&mut left, &signer, &payments, Some(timestamp)).0;
    let b = share_at(&mut right, &signer, &payments, Some(timestamp + 10)).0;
    let (first, second, incumbent, alternative) = if a < b {
        (&left, &right, a, b)
    } else {
        (&right, &left, b, a)
    };
    acquire(first, &mut target, incumbent);
    acquire(second, &mut target, alternative);
    assert_eq!(target.parent().unwrap(), Parent::Receipt(incumbent));
    assert_eq!(target.store.heads().unwrap().len(), 2);
    fill_to_storage_pressure(&mut target, object_limit);
    target.recovery.push_back((alternative, alternative));
    let first = target.peer_work.acquire().unwrap();
    let second = target.peer_work.acquire().unwrap();
    assert!(target.prepare_recovery().unwrap().is_none());
    drop(first);
    let background = target.prepare_recovery().unwrap().unwrap();
    assert!(!background.needs_mining_parent());
    assert!(target.peer_work.acquire().is_none());
    let local = target.take_local_turn([99; 32]).unwrap().unwrap();
    drop(local);
    drop(second);
    let background = background.run();
    let block = native_block(&left, &left.chain.head_header().unwrap(), 600);
    left.chain
        .process_block(block, grin_chain::Options::MINE)
        .unwrap();
    target.ensure_view().unwrap();
    assert!(target.take_turn(alternative).unwrap().is_none());
    target.finish_recovery(background).unwrap();
    assert_eq!(target.recovery.front().unwrap().0, incumbent);
    let initial = target.prepare_recovery().unwrap().unwrap();
    assert!(initial.needs_mining_parent());
    let initial = initial.run();
    let block = native_block(&left, &left.chain.head_header().unwrap(), 601);
    left.chain
        .process_block(block, grin_chain::Options::MINE)
        .unwrap();
    assert!(target.take_turn(alternative).unwrap().is_none());
    target.finish_recovery(initial).unwrap();
    recover(&mut target);
    assert_eq!(target.parent().unwrap(), Parent::Receipt(incumbent));
    let path = target.store.path().to_owned();
    drop(target);
    let store = Store::open(&path, left.profile.pool_id, StorageLimits::default()).unwrap();
    let mut target = Node::start(
        left.chain.clone(),
        left.profile.clone(),
        store,
        Limits::default(),
        synchronized(),
    )
    .unwrap();
    recover(&mut target);
    assert_eq!(target.parent().unwrap(), Parent::Receipt(incumbent));

    let timestamp = right.chain.head_header().unwrap().timestamp.timestamp() + 10;
    let stronger = share_at(&mut right, &signer, &payments, Some(timestamp)).0;
    let a_facts = &left.warm.as_ref().unwrap().1;
    let b_facts = &right.warm.as_ref().unwrap().1;
    assert!(a_facts.branch().unwrap().boundary.is_none());
    assert!(b_facts.branch().unwrap().boundary.is_none());
    assert_eq!(
        right
            .compare_verified_branches(
                right.chain.head().unwrap().height,
                stronger,
                b_facts,
                a,
                a_facts
            )
            .unwrap(),
        ForkComparison::PreferLeft
    );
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
    let mine = |node: &mut Node, offset| {
        (1..=4)
            .map(|step| share_at(node, &signer, &payments, Some(base + offset + step * 10)).0)
            .last()
            .unwrap()
    };
    let a = mine(&mut left, 0);
    let b = mine(&mut right, 100);
    let a_facts = &left.warm.as_ref().unwrap().1;
    let b_facts = &right.warm.as_ref().unwrap().1;
    let a_branch = a_facts.branch().unwrap();
    let b_branch = b_facts.branch().unwrap();
    assert!(a_branch.boundary.is_none() && b_branch.boundary.is_none());
    assert_eq!(a_branch.anchored_work(0), b_branch.anchored_work(0));
    let (winner, winning_tip, loser, losing_tip) = if a < b {
        (&left, a, &mut right, b)
    } else {
        (&right, b, &mut left, a)
    };
    let winning_facts = &winner.warm.as_ref().unwrap().1;
    let losing_facts = &loser.warm.as_ref().unwrap().1;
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
    let genesis = loser.chain.head_header().unwrap();
    let block = native_block(loser, &genesis, 90_100);
    loser
        .chain
        .process_block(block, grin_chain::Options::MINE)
        .unwrap();
    let restore = loser.prepare_recovery().unwrap().unwrap();
    assert!(restore.needs_mining_parent());
    loser.finish_recovery(restore.run()).unwrap();
    assert!(loser.prepare_recovery().unwrap().is_none());
    assert_eq!(loser.parent().unwrap(), Parent::Receipt(winning_tip));
    assert_eq!(
        loser.published.read().unwrap().heads,
        vec![winning_tip, losing_tip]
    );
    assert!(matches!(
        loser.prepare_peer_turn(losing_tip).unwrap(),
        PeerTurn::Idle
    ));
    assert!(loser.can_continue_from(losing_tip));
    assert!(loser.continuation_parents(winning_tip).contains(&losing_tip));
    let retained = loser.store.heads().unwrap();
    assert_eq!(
        retained.iter().find(|head| head.tip == losing_tip).unwrap().anchor.height,
        genesis.height
    );
    reorg(loser, &genesis);
    loser.ensure_view().unwrap();
    assert!(loser.retained_scores.is_empty());
    assert!(loser.published.read().unwrap().heads.is_empty());
    recover(loser);
    assert_eq!(loser.parent().unwrap(), Parent::Receipt(winning_tip));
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
    let work = |(donor, tip): &(Node, Id)| {
        let ((work, _), complete) = donor.retained_scores[tip].at(0).unwrap();
        assert!(complete);
        work
    };
    assert!(branches.windows(2).all(|pair| work(&pair[0]) < work(&pair[1])));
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
fn disconnected_branches_compare_certified_work_at_different_cadences() {
    let (node, signer, payments, dir) = setup_with_difficulty(Some(10_240));
    let mut profile = node.profile.clone();
    profile.set_receipt_windows(6);
    let anchor_time = node.chain.genesis().timestamp.timestamp();
    let branch = |name: &str, start: i64, interval: i64| {
        let store = Store::open(
            &dir.path().join(name),
            profile.pool_id,
            StorageLimits {
                heads: 1,
                ..StorageLimits::default()
            },
        )
        .unwrap();
        let mut branch = Node::start(
            node.chain.clone(),
            profile.clone(),
            store,
            Limits::default(),
            synchronized(),
        )
        .unwrap();
        let mut tip = [0; 32];
        for i in 0..=profile.retarget_receipts() as i64 {
            let timestamp = anchor_time + start + i * interval;
            tip = share_at(&mut branch, &signer, &payments, Some(timestamp)).0;
        }
        (branch, tip)
    };
    let (mut incumbent, a) = branch("incumbent", 10, 10);
    let (candidate, b) = branch("candidate", 100, 2);
    let a_facts = &incumbent.warm.as_ref().unwrap().1;
    let b_facts = &candidate.warm.as_ref().unwrap().1;
    let a_branch = a_facts.branch().unwrap();
    let b_branch = b_facts.branch().unwrap();
    assert!(b_branch.anchored_work(0) > a_branch.anchored_work(0));
    assert_eq!(
        candidate
            .compare_verified_branches(
                candidate.chain.head().unwrap().height,
                b,
                b_facts,
                a,
                a_facts
            )
            .unwrap(),
        ForkComparison::PreferLeft
    );
    stage_speculative_tip(&candidate, &mut incumbent, b);
    acquire(&candidate, &mut incumbent, b);
    assert_eq!(incumbent.parent().unwrap(), Parent::Receipt(b));
    assert_eq!(incumbent.store.heads().unwrap().len(), 1);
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
    let facts = &target.warm.as_ref().unwrap().1;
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
