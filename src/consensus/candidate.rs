use super::*;
use grin_core::core::{hash::Hash, Block, BlockHeader, Transaction};

pub(super) struct AppendParent {
    header: BlockHeader,
    peaks: native::ParentPeaks,
}

impl<S: Source> Validator<'_, '_, S> {
    fn append_parent(&mut self, anchor: &Anchor) -> Result<Arc<AppendParent>> {
        let key = (anchor.height, anchor.hash);
        if let Some(cached) = self.facts.parent_peaks.get(&key) {
            return Ok(cached.clone());
        }
        self.budget.check()?;
        let header = self.view.anchor(anchor)?;
        let peaks = self.view.parent_peaks(&header)?;
        let parent = Arc::new(AppendParent { header, peaks });
        self.facts.parent_peaks.insert(key, parent.clone());
        Ok(parent)
    }

    fn check_finder(&mut self, work: &Work, minimum: u64) -> Result<(Output, TxKernel)> {
        let reward: Reward = self.object(work.job.finder_reward)?;
        let (finder, kernel) = native::reward_bytes(&reward.output.0, &reward.kernel.0)
            .map_err(native::candidate_data_error)?;
        if !finder.is_coinbase() || !kernel.is_coinbase() {
            return Err(Error::CandidateRejected("finder reward features"));
        }
        if !native::kernel_passes_floor(&kernel) {
            return Err(Error::CandidateRejected("finder kernel floor"));
        }
        if work.job.finder_value < minimum {
            return Err(Error::CandidateRejected("finder allocation"));
        }
        let key = (work.job.finder_reward, work.job.finder_value);
        if !self.facts.finder_rewards.contains_key(&key) {
            self.budget.check()?;
            if !native::coupon_amount_valid(&finder, &kernel, work.job.finder_value)
                .map_err(native::candidate_data_error)?
                || !native::output_proof_valid(&finder)
                || !native::kernel_signature_valid(
                    &kernel,
                    &native::commitment_key(kernel.excess).map_err(native::candidate_data_error)?,
                )
            {
                return Err(Error::CandidateRejected("finder reward"));
            }
            self.facts.finder_rewards.insert(key, ());
        }
        Ok((finder, kernel))
    }
    pub fn full_check(&mut self, id: Id) -> Result<Option<Block>> {
        let work = self.work(id)?;
        self.parent(&work)?;
        self.uncles(&work)?;
        self.inventory(&work)?;
        let settlement = self.settlement_for(&work)?;
        let finder = self.check_finder(&work, settlement.finder)?;
        let parent = self.append_parent(&work.job.anchor)?;
        let counts = native::appended_counts(&work.header, &parent.header)?;
        let binding = native::Binding::from_job(work.binding_job)
            .and_then(|binding| Ok([binding.positive(work.bind_nonce)?, binding.negative()?]))
            .map_err(native::candidate_data_error)?;
        let proof: RewardAppend = self.object(work.job.reward_append)?;
        let expected: Vec<_> = std::iter::once(finder)
            .chain(settlement.coupons.iter().copied())
            .collect();
        let outputs: Vec<_> = expected.iter().map(|(output, _)| *output).collect();
        let kernels: Vec<_> = binding
            .into_iter()
            .chain(expected.iter().map(|(_, kernel)| *kernel))
            .collect();
        let append = proof.verify(
            &parent.header,
            &parent.peaks,
            &work.header,
            &outputs,
            &kernels,
        )?;
        if settlement
            .finder_with_fees(append.hidden_fees)
            .map_err(native::candidate_data_error)?
            != work.job.finder_value
        {
            return Err(Error::CandidateRejected("finder allocation"));
        }
        if !work.meets_native_target() {
            self.budget.check()?;
            if !append.nrd_lookbacks.is_empty()
                && self.view.has_nrd_conflict(
                    Some(&parent.header),
                    &append.nrd_lookbacks,
                    Some(&self.budget),
                )?
            {
                return Err(Error::CandidateRejected("NRD kernel"));
            }
            return Ok(None);
        }

        let bitmap = Hash::from_vec(&proof.bitmap_root);
        if let Some(canonical) = self.view.canonical_candidate(&work.header)? {
            if RewardAppend::from_block(&parent.header, &canonical, &expected, &binding, bitmap)?
                != proof
            {
                return Err(Error::CandidateRejected("canonical native rewards"));
            }
            self.budget.check()?;
            return Ok(None);
        }

        let tx_key = Key::new(Kind::Transaction, work.job.transaction_only);
        let tx_bytes = self.read(tx_key)?;
        let tx: Transaction = TxOnly::payload(&tx_bytes)
            .and_then(native::parse)
            .map_err(native::candidate_data_error)?;
        if tx.offset.as_ref() != work.job.tx_offset {
            return Err(Error::CandidateRejected("transaction offset"));
        }
        if settlement
            .finder_with_fees(tx.fee())
            .map_err(native::candidate_data_error)?
            != work.job.finder_value
        {
            return Err(Error::CandidateRejected("finder allocation"));
        }
        let reward_pairs = expected.len() as u64;
        if counts
            != (
                tx.outputs().len() as u64 + reward_pairs,
                tx.kernels().len() as u64 + reward_pairs + BINDING_KERNEL_COUNT,
            )
        {
            return Err(Error::CandidateRejected("native sizes"));
        }
        self.budget.check()?;
        let block = Block {
            header: work.header.clone(),
            body: native::add_pool_rewards(tx.body, binding, finder, settlement.coupons)?,
        };
        if RewardAppend::from_block(&parent.header, &block, &expected, &binding, bitmap)? != proof {
            return Err(Error::CandidateRejected("reward append roots"));
        }
        self.budget.check()?;
        self.view.candidate(&block)?;
        Ok(Some(block))
    }
}

#[cfg(test)]
#[path = "candidate_tests.rs"]
mod tests;
