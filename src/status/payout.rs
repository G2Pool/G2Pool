use crate::{
    codec::Point,
    consensus::{AccountRow, CouponVerdict, Financial, Outcome},
    objects::hex,
};
use serde::{Deserialize, Serialize};

/// This account's historical coupon allocation if another account finds the
/// next block at the published parent and native anchor.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Estimate {
    pub parent_tip: String,
    pub native_height: u64,
    pub native_head: String,
    pub account: String,
    pub inventory: Option<String>,
    pub units: u16,
    pub allocated: u64,
    pub payable: u64,
    pub forfeited: u64,
    pub payable_commitments: Vec<String>,
    pub outcomes: Vec<Row>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Row {
    pub row: u8,
    pub leaf: Option<u8>,
    pub coupon: Option<String>,
    pub code: u8,
    pub reason: String,
    pub value: u64,
}

impl Estimate {
    pub(crate) fn from_plan(plan: &Financial, account: Point) -> Self {
        let record = &plan.record;
        let allocation = record.accounts.iter().find(|row| row.account == account);
        let outcomes: Vec<_> = allocation
            .into_iter()
            .flat_map(|row| &row.outcomes)
            .map(Row::from)
            .collect();
        let allocated = outcomes.iter().map(|row| row.value).sum::<u64>();
        let payable = allocation.map_or(0, AccountRow::payable);
        Self {
            parent_tip: match record.parent {
                crate::codec::Parent::Receipt(tip) => hex(&tip),
                crate::codec::Parent::Root(_) => {
                    unreachable!("selected payout has a receipt parent")
                }
            },
            native_height: record.anchor.height,
            native_head: hex(&record.anchor.hash),
            account: hex(&account),
            inventory: allocation.map(|row| hex(&row.inventory)),
            units: allocation.map_or(0, |row| row.units),
            allocated,
            payable,
            forfeited: allocated - payable,
            payable_commitments: plan
                .coupons
                .iter()
                .filter(|(owner, _, _)| *owner == account)
                .map(|(_, output, _)| hex(&output.commitment().0))
                .collect(),
            outcomes,
        }
    }
}

impl From<&Outcome> for Row {
    fn from(outcome: &Outcome) -> Self {
        let reason = match outcome.verdict {
            CouponVerdict::Payable => "payable",
            CouponVerdict::Exhausted => "all leaves unspent at the native anchor",
            CouponVerdict::PresentAtBirth => "unspent at the contributing receipt's Grin anchor",
            CouponVerdict::WrongAmount => "wrong denomination amount",
            CouponVerdict::WrongFeatures => "wrong coinbase features",
            CouponVerdict::InvalidProof => "invalid range proof",
            CouponVerdict::InvalidKernel => "invalid kernel signature",
            CouponVerdict::InvalidAuthorization => "invalid owner authorization",
            CouponVerdict::DuplicateCommitment => "duplicate output commitment",
            CouponVerdict::DuplicateExcess => "duplicate kernel excess",
        };
        Self {
            row: outcome.row,
            leaf: outcome.selected.map(|(leaf, _)| leaf),
            coupon: outcome.selected.map(|(_, id)| hex(&id)),
            code: outcome.verdict as u8,
            reason: reason.into(),
            value: outcome.value,
        }
    }
}

#[cfg(test)]
#[path = "payout_tests.rs"]
mod tests;
