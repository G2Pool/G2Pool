use super::*;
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

    assert_eq!(allocate(832, 1, &[250 * 5, 250 * 5]), [416, 416]);
    assert_eq!(allocate(9, 1, &[5; 4]), [2, 2, 3, 2]);
    assert_eq!(allocate(9, 2, &[5; 4]), [2, 2, 2, 3]);
    let allocations = allocate(832, 1, &[5; 2048]);
    assert_eq!(allocations.iter().sum::<u16>(), 832);
    assert_eq!(
        allocations
            .iter()
            .map(|units| units.count_ones())
            .sum::<u32>(),
        832
    );

    // Adjacent accounts cover the same cumulative interval as one owner.
    for anchor in 0..=u8::MAX {
        let unsplit = allocate(9, anchor, &[1, 14, 2, 3]);
        let split = allocate(9, anchor, &[1, 4, 10, 2, 3]);
        assert_eq!(unsplit, [split[0], split[1] + split[2], split[3], split[4]]);
    }
}
