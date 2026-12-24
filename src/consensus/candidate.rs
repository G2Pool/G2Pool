use super::*;
use grin_core::core::{Block, BlockHeader, Transaction};

pub(super) struct AppendParent {
    header: BlockHeader,
    peaks: native::ParentPeaks,
}

impl<S: Source> Validator<'_, '_, S> {
    fn append_parent(&mut self, anchor: &Anchor) -> Result<Arc<AppendParent>> {
        let key = (anchor.height, anchor.hash);
        if let Some(cached) = self.state.facts.parent_peaks.get(&key) {
            return Ok(cached.clone());
        }
        self.state.budget().check()?;
        let header = self.view.anchor(anchor)?;
        let peaks = self.view.parent_peaks(&header)?;
        let parent = Arc::new(AppendParent { header, peaks });
        self.state.facts.parent_peaks.insert(key, parent.clone());
        Ok(parent)
    }

    fn load_finder(&mut self, work: &Work) -> Result<(Output, TxKernel)> {
        let reward: Reward = self.object(work.job.finder_reward)?;
        let (finder, kernel) = native::reward_bytes(&reward.output.0, &reward.kernel.0)
            .map_err(native::candidate_data_error)?;
        if !finder.is_coinbase() || !kernel.is_coinbase() {
            return Err(Error::CandidateRejected("finder reward features"));
        }
        if !native::kernel_passes_floor(&kernel) {
            return Err(Error::CandidateRejected("finder kernel floor"));
        }
        Ok((finder, kernel))
    }

    fn verify_finder(
        &mut self,
        reward_id: Id,
        finder_value: u64,
        (finder, kernel): &(Output, TxKernel),
    ) -> Result<()> {
        let key = (reward_id, finder_value);
        if !self.state.facts.finder_rewards.contains(&key) {
            self.state.budget().check()?;
            if !native::coupon_amount_valid(finder, kernel, finder_value)
                .map_err(native::candidate_data_error)?
                || !native::output_proof_valid(finder)
                || !native::kernel_signature_valid(
                    kernel,
                    &native::commitment_key(kernel.excess).map_err(native::candidate_data_error)?,
                )
            {
                return Err(Error::CandidateRejected("finder reward"));
            }
            self.state.facts.finder_rewards.insert(key);
        }
        Ok(())
    }

    pub fn full_check(&mut self, id: Id) -> Result<Option<Block>> {
        let work = self.work(id)?;
        self.parent(&work)?;
        self.uncles(&work)?;
        self.inventory(&work)?;
        let settlement = self.settlement_for(&work)?;
        let finder = self.load_finder(&work)?;
        let parent = self.append_parent(&work.job.anchor)?;
        let counts = native::appended_counts(&work.header, &parent.header)?;
        let binding = native::Binding::from_job(work.binding_job)
            .and_then(|binding| Ok([binding.positive(work.bind_nonce)?, binding.negative()?]))
            .map_err(native::candidate_data_error)?;
        let proof: RewardAppend = self.object(work.job.reward_append)?;
        let outputs: Vec<_> = std::iter::once(finder.0)
            .chain(settlement.coupons.iter().map(|(output, _)| *output))
            .collect();
        let kernels: Vec<_> = binding
            .into_iter()
            .chain(std::iter::once(finder.1))
            .chain(settlement.coupons.iter().map(|(_, kernel)| *kernel))
            .collect();
        self.state.budget().check()?;
        let append = proof.verify(
            &parent.header,
            &parent.peaks,
            &work.header,
            &outputs,
            &kernels,
        )?;
        let finder_value = settlement
            .finder_with_fees(append.hidden_fees)
            .map_err(native::candidate_data_error)?;
        self.verify_finder(work.job.finder_reward, finder_value, &finder)?;
        self.state.budget().check()?;
        if !work.meets_native_target() {
            return Ok(None);
        }

        let tx_key = Key::new(Kind::Transaction, work.job.transaction_only);
        let tx_bytes = self.read(tx_key)?;
        let tx: Transaction = TxOnly::payload(&tx_bytes)
            .and_then(native::parse)
            .map_err(native::candidate_data_error)?;
        tx.body
            .verify_features()
            .map_err(|_| Error::CandidateRejected("transaction features"))?;
        let offset = native::cumulative_offset(
            &parent.header.total_kernel_offset,
            tx.offset.as_ref().try_into().unwrap(),
        )
        .map_err(native::candidate_data_error)?;
        if offset.as_ref() != Some(&work.header.total_kernel_offset) {
            return Err(Error::CandidateRejected("transaction offset"));
        }
        let reward_pairs = outputs.len() as u64;
        if counts
            != (
                tx.outputs().len() as u64 + reward_pairs,
                tx.kernels().len() as u64 + reward_pairs + BINDING_KERNEL_COUNT,
            )
        {
            return Err(Error::CandidateRejected("native sizes"));
        }
        self.state.budget().check()?;
        let block = Block {
            header: work.header.clone(),
            body: native::add_pool_rewards(tx.body, binding, finder, settlement.coupons)?,
        };
        append.check_body(&parent.header, &block, &outputs)?;
        self.state.budget().check()?;
        if let Some(canonical) = self.view.canonical_candidate(&work.header)? {
            if native::native_bytes(&block.body)? != native::native_bytes(&canonical.body)? {
                return Err(Error::CandidateRejected("canonical native body"));
            }
            self.state.budget().check()?;
            return Ok(None);
        }
        self.view.candidate(&block)?;
        let head_total_difficulty = self.view.anchor(&self.view.head)?.total_difficulty();
        if work.header.height >= self.view.head.height
            || work.header.total_difficulty() >= head_total_difficulty
        {
            Ok(Some(block))
        } else {
            Ok(None)
        }
    }
}

#[cfg(test)]
#[path = "candidate_tests.rs"]
mod tests;
