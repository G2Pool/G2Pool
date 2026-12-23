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
    view.profile.overrides.unit_budget = Some(400);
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
            Arc::new(Inventory {
                owner: [n; 33],
                epoch: head.clone(),
                pages: [page; COUPON_LEAVES_PER_ROW],
            }),
        );
    }
    let mut state = EvalState::default();
    let target = 10;
    for (current, budget, expected_receipts, expected_weights) in [
        (10, 400u16, vec![(4, 0, 12)], vec![(4, 200)]),
        // The clipped uncle credits 3 work, split into 48 uncle weight and
        // 3 inclusion bonus (391 total weighted work including current).
        (5, 391u16, vec![(4, 0, 12), (3, 1, 9)], vec![(3, 48), (4, 243)]),
    ] {
        view.profile.overrides.unit_budget = Some(budget);
        let head = &view.head;
        let mut validator = Validator::bounded(
            &node.store,
            &view,
            node.limits.clone(),
            node.cancel.clone(),
            &mut state,
        );
        validator.seed(&facts);
        validator.present.extend(facts.pins());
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
        assert_eq!(total, budget);
    }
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
