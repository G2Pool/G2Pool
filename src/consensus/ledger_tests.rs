use super::*;

fn frame(id: u8, height: u64, parent: Option<u8>, uncle: Option<(u8, u64)>) -> Arc<Frame> {
    let primary = Contribution {
        id: [id; 32],
        height,
        timestamp: height,
        difficulty: u64::from(id) + 1,
        class: 0,
    };
    let uncles = uncle
        .into_iter()
        .map(|(id, height)| Contribution {
            id: [id; 32],
            height,
            timestamp: height,
            difficulty: u64::from(id) + 1,
            class: 1,
        })
        .collect();
    Arc::new(Frame {
        primary,
        uncles,
        parent: parent.map(|id| [id; 32]),
        trace: Trace::join([]),
        checked_at: 0,
        uncle_depth: 8,
    })
}

#[test]
fn rolling_pruning_matches_cold_recomputation() {
    for window in 1..=12 {
        let mut warm = Ledger::default();
        let mut chain = Vec::new();
        for n in 0..48u8 {
            let next = frame(
                n,
                u64::from(n),
                n.checked_sub(1),
                Some((n + 128, u64::from(n.saturating_sub(2)))),
            );
            warm.prepend(next.clone()).unwrap();
            chain.insert(0, next);
            warm.trim(window);
            let mut cold = Ledger::default();
            for frame in &chain {
                if cold.receipt_count() >= window {
                    cold.boundary = Some(frame.id());
                    break;
                }
                cold.append(frame.clone()).unwrap();
            }
            assert!(warm.spine.keys().eq(cold.spine.keys()));
            assert_eq!(warm.seen, cold.seen);
            assert_eq!(warm.boundary, cold.boundary);
            assert_eq!(warm.receipt_count(), cold.receipt_count());
            for low in [0, u64::from(n.saturating_sub(2))] {
                assert_eq!(
                    warm.window_score(window, low),
                    cold.window_score(window, low)
                );
                assert_eq!(warm.full(window, low), cold.full(window, low));
            }
        }
    }
}

#[test]
fn uncle_still_blocks_duplicates_until_its_frame_is_removed() {
    let mut ledger = Ledger::default();
    ledger.append(frame(1, 5, None, Some((2, 1)))).unwrap();
    assert_eq!(ledger.full(2, 0), BTreeSet::from([[1; 32], [2; 32]]));
    let before = (ledger.seen.clone(), ledger.full(2, 0));
    assert!(matches!(
        ledger.prepend(frame(3, 6, Some(1), Some((2, 1)))),
        Err(Error::Invalid("duplicate contribution"))
    ));
    assert_eq!((ledger.seen.clone(), ledger.full(2, 0)), before);
    ledger.trim(0);
    assert!(ledger.frames.is_empty());
    assert!(!ledger.seen.contains(&[2; 32]));
    ledger.prepend(frame(3, 8, Some(1), Some((2, 1)))).unwrap();
    assert_eq!(ledger.full(2, 0), BTreeSet::from([[3; 32], [2; 32]]));
}

#[test]
fn continuation_starts_after_the_requested_parent_across_batches() {
    let mut ledger = Ledger::default();
    for n in 1..=19u8 {
        ledger
            .prepend(frame(n, u64::from(n), (n > 1).then_some(n - 1), None))
            .unwrap();
    }
    ledger.trim(18);
    let mut parent = [1; 32];
    for expected in [2..=9, 10..=17, 18..=19] {
        let batch: Vec<_> = ledger
            .continuation(&[[1; 32], [99; 32], parent], 8, 18, 0)
            .collect();
        parent = batch[0];
        assert_eq!(batch, expected.rev().map(|n| [n; 32]).collect::<Vec<_>>());
    }
    assert_eq!(ledger.continuation(&[[1; 32], parent], 8, 18, 0).count(), 0);
    assert_eq!(ledger.continuation(&[[0; 32]], 8, 18, 0).count(), 0);
    assert_eq!(ledger.continuation(&[[1; 32]], 8, 17, 0).count(), 0);
    assert_eq!(ledger.continuation(&[[1; 32]], 8, 18, 3).count(), 0);
    assert_eq!(ledger.continuation(&[[12; 32]], 8, 3, 0).next(), Some([19; 32]));
}

#[test]
fn expired_uncle_occupies_a_position_before_older_primaries() {
    let mut ledger = Ledger::default();
    ledger
        .append(frame(6, 100, Some(5), Some((200, 94))))
        .unwrap();
    ledger.append(frame(5, 98, Some(4), None)).unwrap();
    ledger.append(frame(4, 97, None, None)).unwrap();
    assert_eq!(ledger.window_score(2, 95), 7);
    assert_eq!(ledger.full(2, 95), BTreeSet::from([[6; 32]]));
    assert_eq!(ledger.full(3, 95), BTreeSet::from([[6; 32], [5; 32]]));
    assert_eq!(ledger.full(2, 90), BTreeSet::from([[6; 32], [200; 32]]));
    assert_eq!(ledger.suffix_score(1, 3, 90), 208);
    assert_eq!(ledger.anchored_work(95), 81);
    assert_eq!(ledger.anchored_work(94), 300);

    ledger.trim(1);
    assert_eq!(ledger.boundary, Some([5; 32]));
    assert_eq!(ledger.full(1, 90), BTreeSet::from([[6; 32]]));
    assert_eq!(ledger.frames.len(), 1);
}

#[test]
fn a_child_can_lower_the_rolling_score_even_with_a_verified_boundary() {
    let mut parent = Ledger::default();
    parent.append(frame(20, 10, Some(19), None)).unwrap();
    parent.append(frame(19, 10, Some(99), None)).unwrap();
    parent.append(frame(99, 10, None, None)).unwrap();

    let mut child = parent.clone();
    child.prepend(frame(21, 10, Some(20), None)).unwrap();
    assert_eq!(parent.anchored_work(10), 141);
    assert_eq!(child.anchored_work(10), 163);
    child.trim(3);
    assert_eq!(child.boundary, Some([99; 32]));
    assert_eq!(child.common_primary(&parent), Some((1, 0)));
    assert_eq!(child.window_score(3, 10), 63);
    assert_eq!(parent.window_score(3, 10), 141);
    assert_eq!(child.suffix_score(1, 3, 10), 22);

    parent.rewind_to([99; 32]);
    assert_eq!(child.common_primary(&parent), Some((3, 0)));
    assert_eq!(parent.common_primary(&child), Some((0, 3)));
}

#[test]
fn fixed_anchor_ranking_converges_across_all_arrival_orders() {
    use crate::node::ForkComparison;
    use std::cmp::Reverse;

    let (mut node, _, _, _dir) = crate::node::tests::setup();
    node.profile.extend_finance_fixture(64);
    let anchor = node.view().unwrap().head;
    let window = node.profile.receipt_window();
    assert_eq!(window, 3);
    let stamp = node.chain.head_header().unwrap().timestamp.timestamp();
    let branch = |history: &[u8], anchor: &Anchor| {
        let mut facts = Facts::default();
        let mut ledger = Ledger::default();
        for (index, &n) in history.iter().enumerate() {
            let parent = history.get(index + 1).copied();
            let timestamp = stamp + 10 * (history.len() - index) as i64;
            let id = [n; 32];
            let mut entry = frame(n, anchor.height, parent, None);
            let primary = &mut Arc::get_mut(&mut entry).unwrap().primary;
            primary.timestamp = timestamp as u64;
            primary.difficulty = 20;
            ledger.append(entry).unwrap();
            // Model the comparison's inputs after admission. No body, signature
            // or PoW assertion is made about these synthetic receipts.
            facts.work.insert(
                id,
                Arc::new(Work {
                    id,
                    job: Job {
                        pool_id: node.profile.pool_id,
                        anchor: anchor.clone(),
                        timestamp,
                        parent: parent.map_or_else(
                            || Parent::Root(anchor.clone()),
                            |n| Parent::Receipt([n; 32]),
                        ),
                        account: [0; 33],
                        inventory: [0; 32],
                        inventory_revision: 0,
                        difficulty: 20,
                        uncles: List(vec![]),
                        tx_offset: [0; 32],
                        transaction_only: [0; 32],
                        finder_value: 0,
                        finder_reward: [0; 32],
                        reward_append: [0; 32],
                    },
                    header: grin_core::core::BlockHeader::default(),
                    native_target: 20,
                    binding_job: [0; 32],
                    bind_nonce: 0,
                }),
            );
        }
        facts.topology = Some(Arc::new(ledger));
        ([history[0]; 32], facts)
    };
    let branches = [
        branch(&[1, 8, 10], &anchor),
        branch(&[4, 5, 8, 10], &anchor),
        branch(&[2, 9, 11], &anchor),
    ];
    let arrives = |left: usize, right: usize| {
        let (a, a_facts) = &branches[left];
        let (b, b_facts) = &branches[right];
        node.compare_verified_branches(anchor.height, *a, a_facts, *b, b_facts)
            .unwrap()
    };
    for order in [[0, 1, 2], [0, 2, 1], [1, 0, 2], [1, 2, 0], [2, 0, 1], [2, 1, 0]] {
        let selected = order.into_iter().reduce(|incumbent, candidate| {
            if arrives(candidate, incumbent) == ForkComparison::PreferLeft {
                candidate
            } else {
                incumbent
            }
        });
        assert_eq!(selected, Some(1));
    }
    let (old_tip, old_facts) = &branches[1];
    let newer = Anchor {
        height: anchor.height + 1,
        hash: [99; 32],
    };
    let (new_tip, new_facts) = branch(&[9], &newer);
    let (same_work_tip, same_work_facts) = branch(&[3], &anchor);
    assert_eq!(
        node.compare_verified_branches(
            anchor.height + 21,
            new_tip,
            &new_facts,
            same_work_tip,
            &same_work_facts,
        )
        .unwrap(),
        ForkComparison::PreferLeft
    );
    // Four older shares keep their advantage across the old 20-block cutoff.
    // Once their anchor leaves the scoring interval, the newer share wins.
    for (head, prefer_new) in [(anchor.height + 21, false), (anchor.height + 64, true)] {
        let (forward, reversed) = if prefer_new {
            (ForkComparison::PreferLeft, ForkComparison::PreferRight)
        } else {
            (ForkComparison::PreferRight, ForkComparison::PreferLeft)
        };
        assert_eq!(
            node.compare_verified_branches(head, new_tip, &new_facts, *old_tip, old_facts)
                .unwrap(),
            forward
        );
        assert_eq!(
            node.compare_verified_branches(head, *old_tip, old_facts, new_tip, &new_facts)
                .unwrap(),
            reversed
        );
    }
    let rolling = branches.iter().max_by_key(|(_, facts)| {
        let branch = facts.branch().unwrap();
        (
            branch.window_score(window, anchor.height),
            Reverse(branch.full_window_minimum(window, anchor.height).unwrap()),
        )
    });
    assert_eq!(rolling.unwrap().0, branches[0].0);
    // All receipts are on a single fixed native anchor. Including the
    // complete history here counts B's extra receipt after the fork.
    let anchored = branches.iter().max_by_key(|(_, facts)| {
        facts
            .work
            .values()
            .map(|work| work.job.difficulty)
            .sum::<u64>()
    });
    assert_eq!(anchored.unwrap().0, branches[1].0);
}

#[test]
fn plateau_taper_scoring_eliminates_recent_anchor_timing_bonus_and_decays_tail() {
    // Full 64-block window: low = 100, head = 163.
    // Heights 116..=163 (newest 48 blocks) share equal flat weight 16.
    // Heights 100..=115 (oldest 16 blocks) taper smoothly from 1..=16.
    let mut earlier = Ledger::default();
    earlier.append(frame(10, 120, None, None)).unwrap();
    let mut later = Ledger::default();
    later.append(frame(10, 163, None, None)).unwrap();
    // Equal difficulty across a 43-block spread inside the plateau scores identically.
    assert_eq!(earlier.anchored_work(100), 11 * 16);
    assert_eq!(later.anchored_work(100), 11 * 16);

    // Tail decay: height 115 -> weight 16, height 105 -> weight 6, height 100 -> weight 1, height 99 -> 0.
    let mut tail = Ledger::default();
    tail.append(frame(9, 115, Some(8), None)).unwrap();
    tail.append(frame(8, 105, Some(7), None)).unwrap();
    tail.append(frame(7, 100, Some(6), None)).unwrap();
    tail.append(frame(6, 99, None, None)).unwrap();
    assert_eq!(tail.anchored_work(100), 10 * 16 + 9 * 6 + 8);
    assert_eq!(tail.anchored_work(101), 10 * 15 + 9 * 5);
}
