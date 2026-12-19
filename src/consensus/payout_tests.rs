use super::*;

#[test]
fn payout_clips_boundary_work_before_splitting_uncle_credit() {
    use crate::{
        consensus::tests::seed_payout_work,
        node::tests::{native_block, test_node},
    };

    let (node, _dir) = test_node(None);
    let block = native_block(&node, &node.chain.head_header().unwrap(), 1);
    node.chain
        .process_block(block, grin_chain::Options::MINE)
        .unwrap();
    let mut view = node.view().unwrap();
    view.profile.overrides.lifetime = Some(1);
    view.profile.overrides.payout_receipts = Some(5);
    // A one-to-one match between units and weighted work removes rounding.
    view.profile.overrides.maturity = Some(grin_core::consensus::COINBASE_MATURITY);
    view.profile.overrides.unit_budget = Some(100);
    let head = &view.head;
    let genesis = Anchor {
        height: 0,
        hash: view.profile.genesis,
    };
    let ancestor = Parent::Receipt([0; 32]);
    let parent = Parent::Receipt([4; 32]);
    let mut facts = Facts::default();
    for (n, anchor, parent, difficulty, uncles) in [
        (0, &genesis, Parent::Root, 7, vec![]),
        (1, head, ancestor.clone(), 7, vec![]),
        (2, &genesis, ancestor.clone(), 9, vec![]),
        (3, head, ancestor, 9, vec![]),
        (
            4,
            head,
            Parent::Receipt([1; 32]),
            12,
            vec![[2; 32], [3; 32]],
        ),
    ] {
        seed_payout_work(
            &mut facts,
            view.profile.pool_id,
            n,
            anchor,
            parent,
            difficulty,
            uncles,
        );
    }
    // Seed spent coupons so allocation can be checked without generating rewards.
    let page = [0; 32];
    let point = [0; 33];
    facts.coupon_pages.insert(
        page,
        vec![(point, point); usize::from(view.profile.coupon_rows())].into(),
    );
    facts
        .historical
        .insert((head.height, head.hash, point), true);
    for n in [3, 4] {
        facts.catalogues.insert(
            [n; 32],
            Arc::new(CheckedInventory {
                inventory: Inventory {
                    owner: [n; 33],
                    epoch: head.clone(),
                    pages: [page; COUPON_LEAVES_PER_ROW],
                },
                trace: Trace::join([]),
            }),
        );
    }
    let mut validator =
        Validator::bounded(&node.store, &view, node.limits.clone(), node.cancel.clone());
    validator.seed(&facts);

    let target = 10;
    let work_limit = view.profile.payout_work_limit(target);
    for (current, expected_receipts, expected_weights) in [
        (10, vec![(4, 0, 12)], vec![(4, 50)]),
        // The clipped uncle credits 3 work, split into 12 and 3 weight.
        (5, vec![(4, 0, 12), (3, 1, 9)], vec![(3, 12), (4, 63)]),
    ] {
        let mut record = PayoutRecord {
            anchor: head.clone(),
            parent: parent.clone(),
            difficulty: current,
            current_units: 0,
            receipts: Vec::new(),
            accounts: Vec::new(),
            paid: 0,
            finder: 0,
        };
        validator
            .distribute_payout(
                &parent,
                head,
                (target, current),
                Some(&mut record),
                |_, _, _, _| {},
            )
            .unwrap();
        let receipts: Vec<_> = record
            .receipts
            .iter()
            .map(|row| (row.work_id[0], row.class, row.difficulty))
            .collect();
        let weights: Vec<_> = record
            .accounts
            .iter()
            .map(|row| (row.account[0], row.units))
            .collect();
        assert_eq!(receipts, expected_receipts);
        assert_eq!(weights, expected_weights);
        let total = record.current_units + weights.iter().map(|&(_, weight)| weight).sum::<u16>();
        assert_eq!(u128::from(total), 5 * work_limit);
    }
}

#[test]
fn batched_presence_visits_exactly_the_scalar_planners_queries() {
    use grin_util::secp::pedersen::Commitment;
    let head = Anchor {
        height: 100,
        hash: [100; 32],
    };
    let birth = Anchor {
        height: 90,
        hash: [90; 32],
    };
    let second_birth = Anchor {
        height: 85,
        hash: [85; 32],
    };
    let unused_birth = Anchor {
        height: 1,
        hash: [1; 32],
    };
    let rows = vec![
        (
            birth.clone(),
            (1..=12).map(|n| Commitment([n; 33])).collect::<Vec<_>>(),
        ),
        (
            second_birth,
            (20..32).map(|n| Commitment([n; 33])).collect::<Vec<_>>(),
        ),
        (
            unused_birth,
            (40..52).map(|n| Commitment([n; 33])).collect::<Vec<_>>(),
        ),
    ];
    let is_present =
        |anchor: &Anchor, c: Commitment| anchor == &head && c.0[0] != 2 && c.0[0] != 20;
    let mut oracle = BTreeSet::new();
    for (birth, commitments) in &rows {
        for commitment in commitments {
            oracle.insert((head.height, commitment.0));
            if !is_present(&head, *commitment) {
                oracle.insert((birth.height, commitment.0));
                break;
            }
        }
    }
    let mut actual = BTreeSet::new();
    let mut batches = 0;
    let ids: Vec<_> = rows
        .iter()
        .map(|(anchor, commitments)| (anchor.clone(), commitments.iter().map(|c| c.0).collect()))
        .collect();
    let selected = first_unspent_coupons(&ids, |commitments| {
        batches += 1;
        for c in commitments {
            actual.insert((head.height, *c));
        }
        Ok(commitments
            .iter()
            .map(|c| is_present(&head, Commitment(*c)))
            .collect())
    })
    .unwrap();
    assert_eq!(
        selected,
        [(&ids[1].0, 0, [20; 33]), (&ids[0].0, 1, [2; 33])]
    );
    actual.extend(
        selected
            .into_iter()
            .map(|(anchor, _, commitment)| (anchor.height, commitment)),
    );
    assert_eq!(actual, oracle);
    assert!(batches < oracle.len());
}

#[test]
fn owner_apportionment_conserves_units_and_rotates_rounding() {
    fn allocate(units: u16, anchor: u8, weights: &[u128]) -> Vec<u16> {
        let total = weights.iter().sum();
        weights
            .iter()
            .copied()
            .map(apportion(units, &[anchor; 32], total))
            .collect()
    }

    const UNITS: u16 = crate::codec::PUBLIC_UNIT_BUDGET;
    let mut even = allocate(UNITS, 1, &[250 * 5, 250 * 5]);
    even.sort_unstable();
    assert_eq!(even, [UNITS / 2, UNITS / 2 + 1]);
    assert_eq!(allocate(9, 1, &[5; 4]), [2, 2, 2, 3]);
    assert_eq!(allocate(9, 2, &[5; 4]), [2, 2, 3, 2]);
    let allocations = allocate(UNITS, 1, &[5; UNITS as usize + 1]);
    assert_eq!(allocations.iter().sum::<u16>(), UNITS);
    assert_eq!(
        allocations
            .iter()
            .map(|units| units.count_ones())
            .sum::<u32>(),
        u32::from(UNITS)
    );

    // Adjacent accounts cover the same cumulative interval as one owner.
    for anchor in 0..=u8::MAX {
        let unsplit = allocate(9, anchor, &[1, 14, 2, 3]);
        let split = allocate(9, anchor, &[1, 4, 10, 2, 3]);
        assert_eq!(unsplit, [split[0], split[1] + split[2], split[3], split[4]]);
    }
}
