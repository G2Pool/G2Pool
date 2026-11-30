use super::*;
use crate::codec::{Anchor, Parent};
use crate::consensus::PayoutRecord;
use grin_core::core::{Output, OutputFeatures, TxKernel};
use grin_util::secp::pedersen::{Commitment, RangeProof};

#[test]
fn local_projection_separates_payable_forfeited_and_absent_accounts() {
    let account = [1; 33];
    let record = PayoutRecord {
        anchor: Anchor {
            height: 10,
            hash: [2; 32],
        },
        parent: Parent::Receipt([3; 32]),
        receipts: vec![],
        difficulty: 20,
        current_units: 1,
        accounts: vec![AccountRow {
            account,
            inventory: [4; 32],
            units: 15,
            outcomes: vec![
                Outcome {
                    row: 0,
                    selected: Some((2, [5; 32])),
                    verdict: CouponVerdict::Payable,
                    value: 1,
                },
                Outcome {
                    row: 1,
                    selected: None,
                    verdict: CouponVerdict::Exhausted,
                    value: 2,
                },
                Outcome {
                    row: 2,
                    selected: Some((0, [6; 32])),
                    verdict: CouponVerdict::InvalidAuthorization,
                    value: 4,
                },
                Outcome {
                    row: 3,
                    selected: Some((0, [7; 32])),
                    verdict: CouponVerdict::DuplicateCommitment,
                    value: 8,
                },
            ],
        }],
        paid: 1,
        finder: 9,
    };
    let plan = Financial {
        record,
        coupons: vec![(
            account,
            Output::new(OutputFeatures::Coinbase, Commitment([10; 33]), RangeProof::zero()),
            TxKernel::empty(),
        )],
    };
    let estimate = Estimate::from_plan(&plan, account);
    assert_eq!(
        (estimate.allocated, estimate.payable, estimate.forfeited),
        (15, 1, 14)
    );
    assert_eq!(estimate.inventory, Some(hex(&[4; 32])));
    assert_eq!(estimate.payable_commitments, [hex(&[10; 33])]);
    assert_eq!(estimate.outcomes[1].leaf, None);
    assert_eq!(
        estimate.outcomes[1].reason,
        "all leaves unspent at the native anchor"
    );
    assert_eq!(estimate.outcomes[2].reason, "invalid owner authorization");
    assert_eq!(estimate.outcomes[3].reason, "duplicate output commitment");
    let absent = Estimate::from_plan(&plan, [9; 33]);
    assert_eq!(
        (absent.allocated, absent.payable, absent.forfeited),
        (0, 0, 0)
    );
    assert_eq!(absent.inventory, None);
    assert!(absent.payable_commitments.is_empty());
    assert!(absent.outcomes.is_empty());
    let encoded = serde_json::to_value(&estimate).unwrap();
    assert!(encoded.get("remaining_leaves").is_none());
    assert_eq!(encoded["outcomes"][0]["code"], 0);
    assert_eq!(encoded["outcomes"][1]["code"], 1);
    assert_eq!(encoded["outcomes"][2]["code"], 7);
    assert_eq!(encoded["outcomes"][3]["code"], 8);
    assert_eq!(
        serde_json::from_value::<Estimate>(encoded).unwrap(),
        estimate
    );
}
