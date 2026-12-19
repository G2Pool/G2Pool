use super::*;

pub const NATIVE_CODEC: u32 = 1000;
// Bump when consensus rules outside Profile's fields change, such as the scoring horizon,
// catalogue dimensions, append ceiling, binding proof limits, or kernel floor.
pub const CONSENSUS_VERSION: u32 = 1;
pub(crate) const IDLE_RETARGET_BLOCKS: u64 = 6;
pub(super) const MAX_PAYOUT_RECEIPTS: usize = 2048;

const PAYOUT_OUTPUT_WEIGHT: u64 = consensus::OUTPUT_WEIGHT + consensus::KERNEL_WEIGHT;
const PAYOUT_OVERHEAD_WEIGHT: u64 =
    consensus::OUTPUT_WEIGHT + (1 + BINDING_KERNEL_COUNT) * consensus::KERNEL_WEIGHT;
pub(crate) const PUBLIC_UNIT_BUDGET: u16 = 511; // 2^9 - 1
const PUBLIC_PAYOUT_RESERVATION: u64 = (PUBLIC_UNIT_BUDGET as u64 + 1) * PAYOUT_OUTPUT_WEIGHT
    + BINDING_KERNEL_COUNT * consensus::KERNEL_WEIGHT;

// Grin 5.5.2 allows four times its compact message estimate. Compact
// blocks carry full coinbase outputs and kernels, with short IDs for other kernels.
#[cfg(test)]
const COMPACT_BLOCK_LIMIT: u64 =
    4 * (consensus::MAX_BLOCK_WEIGHT / consensus::OUTPUT_WEIGHT * 708 / 10);

fn network_tag(network: global::ChainTypes) -> u8 {
    match network {
        global::ChainTypes::Mainnet => 0,
        global::ChainTypes::Testnet => 1,
        global::ChainTypes::UserTesting => 2,
        global::ChainTypes::AutomatedTesting => 3,
    }
}

fn payout_reservation(network: global::ChainTypes) -> u64 {
    match network {
        global::ChainTypes::Mainnet | global::ChainTypes::Testnet => PUBLIC_PAYOUT_RESERVATION,
        _ => global::TESTING_MAX_BLOCK_WEIGHT,
    }
}

pub fn payout_precision(reserved_weight: u64) -> Result<u16> {
    let units = reserved_weight
        .checked_sub(PAYOUT_OVERHEAD_WEIGHT)
        .ok_or(Error::Invalid("native payout reservation too small"))?
        / PAYOUT_OUTPUT_WEIGHT;
    u16::try_from(units)
        .ok()
        .filter(|units| *units > 0)
        .ok_or(Error::Invalid("native payout precision"))
}

#[derive(Debug, Clone, PartialEq)]
pub struct Profile {
    pub pool_id: Id,
    pub network: global::ChainTypes,
    pub genesis: Id,
    pub subsidy: u64,
    pub finder_floor: u64,
    pub unit_budget: u16,
    pub share_divisor: u64,
    pub share_target_seconds: u16,
    pub(crate) retarget_receipts: usize,
    pub(crate) payout_receipts: usize,
    pub lifetime: u64,
    #[cfg(test)]
    pub(crate) fixture_score_receipts: Option<usize>,
    #[cfg(test)]
    fixture_maturity: Option<u64>,
    pub uncle_depth: u8,
    pub max_uncles: u8,
    pub future_seconds: u32,
    pub edge_bits: u8,
    pub proof_size: u16,
}
impl Profile {
    pub fn new(genesis: Id, kind: global::ChainTypes, pool: &crate::pool::Pool) -> Self {
        let (retarget_receipts, payout_receipts, lifetime, edge_bits, proof_size) = match kind {
            global::ChainTypes::Mainnet | global::ChainTypes::Testnet => {
                // Reserve six nominal hours of maturity for inventory reuse.
                (
                    2160,
                    MAX_PAYOUT_RECEIPTS,
                    consensus::COINBASE_MATURITY - 360,
                    MAINNET_POOL_EDGE_BITS,
                    consensus::PROOFSIZE as u16,
                )
            }
            global::ChainTypes::AutomatedTesting => {
                (3, 3, 3, 10, global::AUTOMATED_TESTING_PROOF_SIZE as u16)
            }
            global::ChainTypes::UserTesting => {
                (3, 3, 3, 15, global::USER_TESTING_PROOF_SIZE as u16)
            }
        };
        let mut profile = Self {
            pool_id: [0; 32],
            network: kind,
            genesis,
            subsidy: 60_000_000_000,
            finder_floor: 1,
            unit_budget: payout_precision(payout_reservation(kind))
                .expect("supported native payout reservation"),
            share_divisor: 4_096,
            share_target_seconds: 10,
            retarget_receipts,
            payout_receipts,
            lifetime,
            #[cfg(test)]
            fixture_score_receipts: None,
            #[cfg(test)]
            fixture_maturity: None,
            uncle_depth: 8,
            max_uncles: MAX_JOB_UNCLES as u8,
            future_seconds: 300,
            edge_bits,
            proof_size,
        };
        profile.pool_id = profile.derive_pool_id(pool.key(), CONSENSUS_VERSION);
        profile
    }

    fn derive_pool_id(&self, pool_key: [u8; 32], version: u32) -> Id {
        let retarget_receipts =
            u32::try_from(self.retarget_receipts).expect("retarget_receipts fits u32");
        let payout_receipts = u32::try_from(self.payout_receipts).expect("payout_receipts fits u32");
        let input = [
            version.to_be_bytes().as_slice(),
            &pool_key,
            &self.genesis,
            &[network_tag(self.network)],
            &self.subsidy.to_be_bytes(),
            &self.finder_floor.to_be_bytes(),
            &self.unit_budget.to_be_bytes(),
            &self.share_divisor.to_be_bytes(),
            &self.share_target_seconds.to_be_bytes(),
            &retarget_receipts.to_be_bytes(),
            &payout_receipts.to_be_bytes(),
            &self.lifetime.to_be_bytes(),
            &[self.uncle_depth],
            &[self.max_uncles],
            &self.future_seconds.to_be_bytes(),
            &[self.edge_bits],
            &self.proof_size.to_be_bytes(),
        ]
        .concat();
        crate::codec::hash("POOL_ID", &input)
    }

    pub fn receipt_window(&self) -> usize {
        self.payout_receipts
    }
    #[cfg(test)]
    pub(crate) fn set_receipt_windows(&mut self, receipts: usize) {
        self.retarget_receipts = receipts;
        self.payout_receipts = receipts.min(MAX_PAYOUT_RECEIPTS);
    }
    pub fn payout_work_limit(&self, network_difficulty: u64) -> Result<u128> {
        u128::from(network_difficulty)
            .checked_mul(2)
            .ok_or(Error::Invalid("payout work window overflow"))
    }
    pub fn payout_weight_reservation(&self) -> u64 {
        payout_reservation(self.network)
    }
    pub fn finance_low(&self, anchor: u64) -> u64 {
        anchor.saturating_sub(self.lifetime - 1)
    }
    fn coinbase_maturity(&self) -> u64 {
        #[cfg(test)]
        if let Some(maturity) = self.fixture_maturity {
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
        self.fixture_maturity = None;
        self.fixture_maturity = Some(lifetime.saturating_add(self.coinbase_maturity()));
        self.lifetime = lifetime;
    }
    pub fn required_native_history(&self) -> u64 {
        // The oldest job and its oldest allocated receipt each contribute at
        // most one finance window. The latter determines the birth UTXO check.
        self.lifetime.saturating_sub(1).saturating_mul(2)
    }
    pub fn coupon_epoch_valid(&self, epoch: u64, birth: u64) -> bool {
        // Reserve the receipt's entire finance horizon before maturity.
        self.lifetime != 0
            && birth
                .checked_sub(epoch)
                .zip(self.coinbase_maturity().checked_sub(self.lifetime))
                .is_some_and(|(age, allowed)| age <= allowed)
    }
    pub fn work_low(&self, anchor: u64) -> u64 {
        const SCORE_ANCHORS: u64 = 64;
        self.finance_low(anchor)
            .max(anchor.saturating_sub(SCORE_ANCHORS - 1))
    }
    pub(crate) fn score_weight(offset: u64) -> u128 {
        const SCORE_TAPER_ANCHORS: u64 = 16;
        u128::from(offset)
            .saturating_add(1)
            .min(u128::from(SCORE_TAPER_ANCHORS))
    }
    pub(crate) fn score_receipt_limit(&self) -> usize {
        #[cfg(test)]
        if let Some(limit) = self.fixture_score_receipts {
            return limit;
        }
        8_192
    }
    pub fn assigned(&self, network: u64, height: u64) -> Result<u64> {
        if network == 0 {
            return Err(Error::Invalid("zero network target"));
        }
        let divisor = self.share_divisor;
        let ceil = network / divisor + u64::from(!network.is_multiple_of(divisor));
        Ok(ceil.max(consensus::graph_weight(height, self.edge_bits)))
    }

    pub fn retargeted(
        &self,
        network: u64,
        height: u64,
        history: &[(u64, u128)],
        target_seconds: u64,
        starting_target: Option<u64>,
    ) -> Result<u64> {
        let graph = consensus::graph_weight(height, self.edge_bits);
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
    pub fn payout_units(&self) -> Result<u16> {
        if self.unit_budget > payout_precision(self.payout_weight_reservation())?
            || self.payout_unit() == 0
            || usize::from(self.coupon_rows()) > MAX_COUPON_ROWS
        {
            return Err(Error::Invalid("native payout precision"));
        }
        Ok(self.unit_budget)
    }
    pub fn payout_unit(&self) -> u64 {
        self.subsidy
            .checked_sub(self.finder_floor)
            .and_then(|reward| reward.checked_div(u64::from(self.unit_budget)))
            .unwrap_or(0)
    }
    pub fn coupon_rows(&self) -> u8 {
        self.unit_budget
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
