use super::*;
use crate::codec::PUBLIC_UNIT_BUDGET;

pub const NATIVE_CODEC: u32 = 1000;
// Bump whenever pool consensus rules change.
pub const CONSENSUS_VERSION: u32 = 1;
pub(crate) const IDLE_RETARGET_BLOCKS: u64 = 6;
pub(super) const MAX_PAYOUT_RECEIPTS: usize = 2048;

const PAYOUT_OUTPUT_WEIGHT: u64 = consensus::OUTPUT_WEIGHT + consensus::KERNEL_WEIGHT;
const PAYOUT_OVERHEAD_WEIGHT: u64 =
    consensus::OUTPUT_WEIGHT + (1 + BINDING_KERNEL_COUNT) * consensus::KERNEL_WEIGHT;
const TESTING_UNIT_BUDGET: u16 =
    ((global::TESTING_MAX_BLOCK_WEIGHT - PAYOUT_OVERHEAD_WEIGHT) / PAYOUT_OUTPUT_WEIGHT) as u16;

const _: () = {
    assert!(PUBLIC_UNIT_BUDGET > 0);
    assert!(TESTING_UNIT_BUDGET > 0);
    assert!(PUBLIC_UNIT_BUDGET as u64 * PAYOUT_OUTPUT_WEIGHT + PAYOUT_OVERHEAD_WEIGHT <= consensus::MAX_BLOCK_WEIGHT);
    assert!((PUBLIC_UNIT_BUDGET.ilog2() as usize + 1) <= MAX_COUPON_ROWS);
};

// Grin 5.5.2 allows four times its compact message estimate. Compact
// blocks carry full coinbase outputs and kernels, with short IDs for other kernels.
#[cfg(test)]
const COMPACT_BLOCK_LIMIT: u64 =
    4 * (consensus::MAX_BLOCK_WEIGHT / consensus::OUTPUT_WEIGHT * 708 / 10);

pub(crate) fn derive_pool_id(version: u32, pool_key: Id, genesis: Id) -> Id {
    let mut input = [0u8; 68];
    input[..4].copy_from_slice(&version.to_be_bytes());
    input[4..36].copy_from_slice(&pool_key);
    input[36..].copy_from_slice(&genesis);
    crate::codec::hash("POOL_ID", &input)
}

#[cfg(test)]
#[derive(Debug, Clone, Default, PartialEq)]
pub(crate) struct ProfileOverrides {
    pub(crate) subsidy: Option<u64>,
    pub(crate) unit_budget: Option<u16>,
    pub(crate) share_divisor: Option<u64>,
    pub(crate) retarget_receipts: Option<usize>,
    pub(crate) payout_receipts: Option<usize>,
    pub(crate) lifetime: Option<u64>,
    pub(crate) score_receipts: Option<usize>,
    pub(crate) maturity: Option<u64>,
    pub(crate) uncle_depth: Option<u8>,
}

#[derive(Debug, Clone, PartialEq)]
pub struct Profile {
    pub pool_id: Id,
    pub network: global::ChainTypes,
    pub genesis: Id,
    #[cfg(test)]
    pub(crate) overrides: ProfileOverrides,
}
impl Profile {
    pub fn new(genesis: Id, kind: global::ChainTypes, pool: &crate::pool::Pool) -> Self {
        Self {
            pool_id: derive_pool_id(CONSENSUS_VERSION, pool.key(), genesis),
            network: kind,
            genesis,
            #[cfg(test)]
            overrides: ProfileOverrides::default(),
        }
    }

    fn public_network(&self) -> bool {
        matches!(
            self.network,
            global::ChainTypes::Mainnet | global::ChainTypes::Testnet
        )
    }

    pub fn subsidy(&self) -> u64 {
        #[cfg(test)]
        if let Some(subsidy) = self.overrides.subsidy {
            return subsidy;
        }
        60_000_000_000
    }

    pub fn finder_floor(&self) -> u64 {
        1
    }

    pub fn unit_budget(&self) -> u16 {
        #[cfg(test)]
        if let Some(units) = self.overrides.unit_budget {
            return units;
        }
        if self.public_network() {
            PUBLIC_UNIT_BUDGET
        } else {
            TESTING_UNIT_BUDGET
        }
    }

    pub fn share_divisor(&self) -> u64 {
        #[cfg(test)]
        if let Some(divisor) = self.overrides.share_divisor {
            return divisor;
        }
        4_096
    }

    pub fn share_target_seconds(&self) -> u16 {
        10
    }

    pub(crate) fn retarget_receipts(&self) -> usize {
        #[cfg(test)]
        if let Some(receipts) = self.overrides.retarget_receipts {
            return receipts;
        }
        if self.public_network() {
            2160
        } else {
            3
        }
    }

    pub fn receipt_window(&self) -> usize {
        #[cfg(test)]
        if let Some(receipts) = self.overrides.payout_receipts {
            return receipts;
        }
        if self.public_network() {
            MAX_PAYOUT_RECEIPTS
        } else {
            3
        }
    }

    pub fn lifetime(&self) -> u64 {
        #[cfg(test)]
        if let Some(lifetime) = self.overrides.lifetime {
            return lifetime;
        }
        // Reserve six nominal hours of maturity for inventory reuse.
        if self.public_network() {
            consensus::COINBASE_MATURITY - 360
        } else {
            3
        }
    }

    pub fn uncle_depth(&self) -> u8 {
        #[cfg(test)]
        if let Some(depth) = self.overrides.uncle_depth {
            return depth;
        }
        8
    }

    pub fn future_seconds(&self) -> u32 {
        300
    }

    pub fn edge_bits(&self) -> u8 {
        match self.network {
            global::ChainTypes::Mainnet | global::ChainTypes::Testnet => MAINNET_POOL_EDGE_BITS,
            global::ChainTypes::AutomatedTesting => 10,
            global::ChainTypes::UserTesting => 15,
        }
    }

    pub fn proof_size(&self) -> u16 {
        match self.network {
            global::ChainTypes::Mainnet | global::ChainTypes::Testnet => consensus::PROOFSIZE as u16,
            global::ChainTypes::AutomatedTesting => global::AUTOMATED_TESTING_PROOF_SIZE as u16,
            global::ChainTypes::UserTesting => global::USER_TESTING_PROOF_SIZE as u16,
        }
    }

    #[cfg(test)]
    pub(crate) fn set_receipt_windows(&mut self, receipts: usize) {
        self.overrides.retarget_receipts = Some(receipts);
        self.overrides.payout_receipts = Some(receipts.min(MAX_PAYOUT_RECEIPTS));
    }
    pub fn payout_work_limit(&self, network_difficulty: u64) -> u128 {
        2 * u128::from(network_difficulty)
    }
    pub fn finance_low(&self, anchor: u64) -> u64 {
        anchor.saturating_sub(self.lifetime() - 1)
    }
    fn coinbase_maturity(&self) -> u64 {
        #[cfg(test)]
        if let Some(maturity) = self.overrides.maturity {
            return maturity;
        }
        match self.network {
            global::ChainTypes::AutomatedTesting => global::AUTOMATED_TESTING_COINBASE_MATURITY,
            global::ChainTypes::UserTesting => global::USER_TESTING_COINBASE_MATURITY,
            _ => consensus::COINBASE_MATURITY,
        }
    }
    #[cfg(test)]
    pub(crate) fn extend_finance_fixture(&mut self, lifetime: u64) {
        // Fixtures that never spend pool rewards can exercise longer receipt
        // histories than the testing networks' real three-block maturity.
        self.overrides.maturity = None;
        self.overrides.maturity = Some(lifetime.saturating_add(self.coinbase_maturity()));
        self.overrides.lifetime = Some(lifetime);
    }
    pub fn required_native_history(&self) -> u64 {
        // The oldest job and its oldest allocated receipt each contribute at
        // most one finance window. The latter determines the birth UTXO check.
        self.lifetime().saturating_sub(1).saturating_mul(2)
    }
    pub fn coupon_epoch_valid(&self, epoch: u64, birth: u64) -> bool {
        // Reserve the receipt's entire finance horizon before maturity.
        self.lifetime() != 0
            && birth
                .checked_sub(epoch)
                .zip(self.coinbase_maturity().checked_sub(self.lifetime()))
                .is_some_and(|(age, allowed)| age <= allowed)
    }
    pub fn work_low(&self, anchor: u64) -> u64 {
        const SCORE_ANCHORS: u64 = 64;
        self.finance_low(anchor)
            .max(anchor.saturating_sub(SCORE_ANCHORS - 1))
    }
    pub(crate) fn score_weight(offset: u64) -> u128 {
        const SCORE_TAPER_ANCHORS: u64 = 16;
        (u128::from(offset) + 1).min(u128::from(SCORE_TAPER_ANCHORS))
    }
    pub(crate) fn score_receipt_limit(&self) -> usize {
        #[cfg(test)]
        if let Some(limit) = self.overrides.score_receipts {
            return limit;
        }
        8_192
    }
    pub fn assigned(&self, network: u64, height: u64) -> Result<u64> {
        if network == 0 {
            return Err(Error::Invalid("zero network target"));
        }
        let divisor = self.share_divisor();
        let ceil = network / divisor + u64::from(!network.is_multiple_of(divisor));
        Ok(ceil.max(consensus::graph_weight(height, self.edge_bits())))
    }

    pub fn retargeted(
        &self,
        network: u64,
        height: u64,
        history: &[(u64, u128)],
        target_seconds: u64,
        starting_target: Option<u64>,
    ) -> Result<u64> {
        let graph = consensus::graph_weight(height, self.edge_bits());
        if target_seconds == 0 || history.len() < 2 {
            return match starting_target {
                Some(seed) => Ok(seed.max(graph)),
                None => self.assigned(network, height),
            };
        }
        let cut = history.len().div_ceil(10);
        let low_index = cut - 1;
        let high_index = history.len() - cut;
        let (first, last) = if history.is_sorted_by_key(|(timestamp, _)| *timestamp) {
            (history[low_index].0, history[high_index].0)
        } else {
            let mut timestamps: Vec<u64> = history.iter().map(|(time, _)| *time).collect();
            let (_, first, upper) = timestamps.select_nth_unstable(low_index);
            // The upper partition starts at rank `cut`.
            let last = upper.select_nth_unstable(high_index - cut).1;
            (*first, *last)
        };
        let delta_index = high_index.saturating_sub(low_index).max(1) as u64;
        let delta_t = last.saturating_sub(first).max(delta_index);
        let (low_work, high_work) = history
            .iter()
            .filter(|(timestamp, _)| *timestamp >= first && *timestamp <= last)
            .fold((u128::MAX, 0u128), |(low, high), (_, work)| {
                (low.min(*work), high.max(*work))
            });
        if low_work == u128::MAX {
            return Err(Error::Invalid("share timestamp window"));
        }
        let work = high_work
            .checked_sub(low_work)
            .ok_or(Error::Invalid("share work regression"))?;
        let scaled_work = u128::from(target_seconds)
            .checked_mul(work)
            .ok_or(Error::Invalid("share retarget overflow"))?;
        let elapsed = u128::from(delta_t);
        let expected = scaled_work / elapsed;
        let expected = match starting_target.map(u128::from) {
            Some(seed) if expected > seed => {
                // Four target intervals at the first assigned difficulty
                // restrain upward estimates from very short samples.
                seed + (scaled_work - seed * elapsed) / (elapsed + 4 * u128::from(target_seconds))
            }
            _ => expected,
        };
        Ok(expected.max(u128::from(graph)).min(u128::from(u64::MAX)) as u64)
    }
    pub fn payout_unit(&self) -> u64 {
        self.subsidy()
            .checked_sub(self.finder_floor())
            .and_then(|reward| reward.checked_div(u64::from(self.unit_budget())))
            .unwrap_or(0)
    }
    pub fn coupon_rows(&self) -> u8 {
        self.unit_budget()
            .checked_ilog2()
            .map_or(0, |bits| bits as u8 + 1)
    }
    pub fn face(&self, row: u8) -> Result<u64> {
        let unit = self.payout_unit();
        if row >= self.coupon_rows() || unit == 0 {
            return Err(Error::Invalid("denomination row"));
        }
        unit.checked_mul(1u64 << row)
            .ok_or(Error::Invalid("denomination overflow"))
    }
}

#[cfg(test)]
#[path = "profile_tests.rs"]
mod tests;
