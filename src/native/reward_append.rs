use super::{appended_counts, hash_bytes, nrd_lookbacks, profile::NATIVE_CODEC, NrdLookback};
use crate::{codec::*, Error, Result};
use grin_chain::types::{OutputRoots, TxHashSetRoots};
use grin_core::{
    core::{
        hash::{Hash, Hashed, ZERO_HASH},
        merkle_proof::MerkleProof,
        pmmr::{insertion_to_pmmr_index, n_leaves},
        Block, BlockHeader, KernelFeatures, Output, TxKernel,
    },
    ser::{self, DeserializationMode, PMMRIndexHashable, ProtocolVersion},
};

pub(crate) struct ParentPeaks {
    pub(super) outputs: Vec<Hash>,
    pub(super) rangeproofs: Vec<Hash>,
    pub(super) kernels: Vec<Hash>,
    pub(super) kernel_size: u64,
}

pub(crate) struct VerifiedAppend<'a> {
    pub(crate) hidden_fees: u64,
    pub(crate) nrd_lookbacks: Vec<NrdLookback>,
    reward_slots: &'a [u16],
    output_leaves: Vec<[Id; 2]>,
    kernel_leaves: Vec<(Hash, TxKernel)>,
}

impl VerifiedAppend<'_> {
    pub(crate) fn check_body(
        &self,
        parent: &BlockHeader,
        block: &Block,
        expected_outputs: &[Output],
    ) -> Result<()> {
        let outputs = block.outputs();
        let kernels = block.kernels();
        if appended_counts(&block.header, parent)? != (outputs.len() as u64, kernels.len() as u64)
            || outputs.len() != self.output_leaves.len()
            || kernels.len() != self.kernel_leaves.len()
            || outputs.windows(2).any(|pair| pair[0] >= pair[1])
        {
            return Err(rejected());
        }

        let mut rewards: Vec<_> = expected_outputs.iter().collect();
        rewards.sort_unstable();
        if rewards.len() != self.reward_slots.len()
            || self
                .reward_slots
                .iter()
                .zip(rewards)
                .any(|(&slot, reward)| {
                    let output = &outputs[usize::from(slot)];
                    // Grin's output comparison omits the rangeproof.
                    output != reward || output.proof.as_ref() != reward.proof.as_ref()
                })
        {
            return Err(rejected());
        }

        let parent_leaves = n_leaves(parent.output_mmr_size);
        if outputs
            .iter()
            .zip(&self.output_leaves)
            .enumerate()
            .any(|(slot, (output, leaf))| {
                let pos = insertion_to_pmmr_index(parent_leaves + slot as u64);
                output_hashes(pos, output) != *leaf
            })
            || kernels
                .iter()
                .zip(&self.kernel_leaves)
                .any(|(kernel, (_, expected))| {
                    kernel.features != expected.features
                        || kernel.excess != expected.excess
                        || kernel.excess_sig != expected.excess_sig
                })
        {
            return Err(rejected());
        }
        Ok(())
    }
}

pub(super) fn bag_peaks(size: u64, peaks: &[Hash]) -> Hash {
    bag_hashes(size, peaks.iter().copied())
}

fn bag_hashes(size: u64, peaks: impl DoubleEndedIterator<Item = Hash>) -> Hash {
    peaks
        .rev()
        .reduce(|right, left| (left, right).hash_with_index(size))
        .unwrap_or(ZERO_HASH)
}

struct Peak {
    hash: Hash,
    contains_binding: bool,
}

pub(super) fn append_root(size: u64, peaks: &[Hash], leaves: impl Iterator<Item = Hash>) -> Hash {
    let (size, frontier) = append_peaks(size, peaks, leaves, None);
    bag_hashes(size, frontier.iter().map(|peak| peak.hash))
}

// A new leaf merges with one peak for each trailing 1 in the old leaf
// count. Grin hashes each resulting node at its zero-based PMMR position.
fn append_peaks(
    size: u64,
    peaks: &[Hash],
    leaves: impl Iterator<Item = Hash>,
    mut path: Option<&mut Vec<Hash>>,
) -> (u64, Vec<Peak>) {
    let mut position = size;
    let mut frontier: Vec<_> = peaks
        .iter()
        .map(|&hash| Peak {
            hash,
            contains_binding: false,
        })
        .collect();
    for (slot, (count, hash)) in (n_leaves(size)..).zip(leaves).enumerate() {
        let mut peak = Peak {
            hash,
            contains_binding: path.is_some() && slot == 0,
        };
        position += 1;
        for _ in 0..count.trailing_ones() {
            let left = frontier.pop().expect("complete parent peaks");
            if let Some(path) = path.as_deref_mut() {
                if peak.contains_binding {
                    path.push(left.hash);
                } else if left.contains_binding {
                    path.push(peak.hash);
                }
            }
            peak = Peak {
                hash: (left.hash, peak.hash).hash_with_index(position),
                contains_binding: left.contains_binding || peak.contains_binding,
            };
            position += 1;
        }
        frontier.push(peak);
    }
    (position, frontier)
}

pub(crate) fn kernel_first_leaf_proof(
    parent_peaks: &ParentPeaks,
    sorted_kernels: &[TxKernel],
) -> Result<(Hash, u64, Vec<Id>)> {
    let first = sorted_kernels.first().ok_or_else(rejected)?;
    let size = parent_peaks.kernel_size;
    let parent_leaves = n_leaves(size);
    let mut path = Vec::new();
    let (child_size, frontier) = append_peaks(
        size,
        &parent_peaks.kernels,
        sorted_kernels.iter().enumerate().map(|(slot, kernel)| {
            kernel.hash_with_index(insertion_to_pmmr_index(parent_leaves + slot as u64))
        }),
        Some(&mut path),
    );
    let index = frontier
        .iter()
        .position(|peak| peak.contains_binding)
        .ok_or_else(rejected)?;
    let right = &frontier[index + 1..];
    if !right.is_empty() {
        path.push(bag_hashes(child_size, right.iter().map(|peak| peak.hash)));
    }
    path.extend(frontier[..index].iter().rev().map(|peak| peak.hash));

    let root = bag_hashes(child_size, frontier.iter().map(|peak| peak.hash));
    let proof = MerkleProof {
        mmr_size: child_size,
        path,
    };
    proof
        .verify(root, first, insertion_to_pmmr_index(parent_leaves))
        .map_err(|_| rejected())?;
    Ok((
        root,
        child_size,
        proof.path.into_iter().map(hash_bytes).collect(),
    ))
}

fn output_hashes(position: u64, output: &Output) -> [Id; 2] {
    [
        hash_bytes(output.identifier().hash_with_index(position)),
        hash_bytes(output.proof.hash_with_index(position)),
    ]
}

fn rejected() -> Error {
    Error::CandidateRejected("reward append roots")
}

fn checked_slots(slots: &[u16], total: usize) -> Result<()> {
    if slots.windows(2).any(|pair| pair[0] >= pair[1])
        || slots.last().is_some_and(|&slot| usize::from(slot) >= total)
    {
        return Err(rejected());
    }
    Ok(())
}

fn hide_outputs(
    size: u64,
    body: &[Output],
    rewards: &[Output],
) -> Result<(Vec<u16>, Vec<[Id; 2]>)> {
    let mut slots: Vec<_> = rewards
        .iter()
        .map(|reward| {
            let slot = body.binary_search(reward).map_err(|_| rejected())?;
            // Grin's output ordering compares only the identifier.
            if body[slot].proof.as_ref() != reward.proof.as_ref() {
                return Err(rejected());
            }
            u16::try_from(slot).map_err(|_| rejected())
        })
        .collect::<Result<_>>()?;
    slots.sort_unstable();
    checked_slots(&slots, body.len())?;

    let parent_leaves = n_leaves(size);
    let mut visible = slots.iter().copied().peekable();
    let hidden = body
        .iter()
        .enumerate()
        .filter(|(slot, _)| {
            if visible.peek().is_some_and(|&n| usize::from(n) == *slot) {
                visible.next();
                false
            } else {
                true
            }
        })
        .map(|(slot, item)| {
            output_hashes(insertion_to_pmmr_index(parent_leaves + slot as u64), item)
        })
        .collect();
    Ok((slots, hidden))
}

fn reveal_outputs(
    size: u64,
    total: usize,
    slots: &[u16],
    hidden: &[[Id; 2]],
    rewards: &[Output],
) -> Result<Vec<[Id; 2]>> {
    if slots.len() != rewards.len() || slots.len() + hidden.len() != total {
        return Err(rejected());
    }
    checked_slots(slots, total)?;

    let parent_leaves = n_leaves(size);
    let mut rewards: Vec<_> = rewards.iter().collect();
    rewards.sort_unstable_by_key(|output| output.identifier().hash());
    if rewards.windows(2).any(|pair| {
        pair[0].identifier().hash() >= pair[1].identifier().hash()
            || pair[0].commitment() == pair[1].commitment()
    }) {
        return Err(rejected());
    }
    let mut leaves = Vec::with_capacity(total);
    let mut hidden = hidden.iter().copied();
    for (&slot, reward) in slots.iter().zip(rewards) {
        leaves.extend(hidden.by_ref().take(usize::from(slot) - leaves.len()));
        let position = insertion_to_pmmr_index(parent_leaves + u64::from(slot));
        leaves.push(output_hashes(position, reward));
    }
    leaves.extend(hidden);
    Ok(leaves)
}

fn encode_kernels(kernels: &[TxKernel]) -> Result<Blob<MAX_HIDDEN_KERNELS_BYTES>> {
    if kernels.len() > MAX_APPENDED_KERNELS {
        return Err(rejected());
    }
    let mut bytes = (kernels.len() as u16).to_be_bytes().to_vec();
    let mut previous = None;
    for kernel in kernels {
        let hash = kernel.hash();
        if kernel.is_coinbase() || previous.is_some_and(|old| old >= hash) {
            return Err(rejected());
        }
        previous = Some(hash);
        ser::serialize(&mut bytes, ProtocolVersion(NATIVE_CODEC), kernel)
            .map_err(|_| rejected())?;
    }
    Ok(Blob(bytes))
}

fn hidden_kernel_fee(kernel: &TxKernel) -> u64 {
    match kernel.features {
        KernelFeatures::Coinbase => 0,
        KernelFeatures::Plain { fee }
        | KernelFeatures::HeightLocked { fee, .. }
        | KernelFeatures::NoRecentDuplicate { fee, .. } => fee.fee(),
    }
}

fn sum_hidden_fees(kernels: &[(Hash, TxKernel)]) -> Result<u64> {
    kernels.iter().try_fold(0u64, |total, (_, kernel)| {
        total
            .checked_add(hidden_kernel_fee(kernel))
            .ok_or_else(rejected)
    })
}

fn decode_kernels(bytes: &[u8]) -> Result<Vec<(Hash, TxKernel)>> {
    let count = RewardAppend::kernel_count(bytes).map_err(|_| rejected())?;
    let mut remaining = &bytes[size_of::<u16>()..];
    let mut kernels: Vec<(Hash, TxKernel)> = Vec::with_capacity(count);
    let mut canonical = [0u8; MAX_NATIVE_KERNEL_BYTES];
    for _ in 0..count {
        let before = remaining;
        let version = ProtocolVersion(NATIVE_CODEC);
        let kernel: TxKernel = ser::deserialize(&mut remaining, version, DeserializationMode::Full)
            .map_err(|_| rejected())?;
        let tail = &mut canonical[..];
        let mut writer = tail;
        ser::serialize(&mut writer, version, &kernel).map_err(|_| rejected())?;
        let written = MAX_NATIVE_KERNEL_BYTES - writer.len();
        let hash = kernel.hash();
        if kernel.is_coinbase()
            || before[..before.len() - remaining.len()] != canonical[..written]
            || kernels
                .last()
                .is_some_and(|(previous, _)| *previous >= hash)
        {
            return Err(rejected());
        }
        kernels.push((hash, kernel));
    }
    if !remaining.is_empty() {
        return Err(rejected());
    }
    Ok(kernels)
}

impl RewardAppend {
    pub(crate) fn hidden_fees(&self) -> Result<u64> {
        sum_hidden_fees(&decode_kernels(&self.hidden_kernels.0)?)
    }

    pub(crate) fn from_parts(
        parent: &BlockHeader,
        sorted_outputs: &[Output],
        expected_outputs: &[Output],
        hidden_kernels: &[TxKernel],
        bitmap_root: Hash,
    ) -> Result<Self> {
        if expected_outputs.len() > MAX_REWARD_SLOTS
            || sorted_outputs.len() > MAX_APPENDED_OUTPUTS
            || sorted_outputs.windows(2).any(|pair| pair[0] >= pair[1])
        {
            return Err(rejected());
        }
        let (output_slots, hidden_outputs) =
            hide_outputs(parent.output_mmr_size, sorted_outputs, expected_outputs)?;
        let hidden_kernels = encode_kernels(hidden_kernels)?;
        Self::check_weight(output_slots.len(), hidden_outputs.len(), &hidden_kernels.0)
            .map_err(|_| rejected())?;
        Ok(Self {
            bitmap_root: hash_bytes(bitmap_root),
            output_slots: List(output_slots),
            hidden_outputs: List(hidden_outputs),
            hidden_kernels,
        })
    }

    pub(crate) fn verify(
        &self,
        parent: &BlockHeader,
        peaks: &ParentPeaks,
        child: &BlockHeader,
        expected_outputs: &[Output],
        expected_kernels: &[TxKernel],
    ) -> Result<VerifiedAppend<'_>> {
        let (outputs, kernels) = appended_counts(child, parent)?;
        let hidden_count = Self::kernel_count(&self.hidden_kernels.0).map_err(|_| rejected())?;
        if expected_kernels.len() != expected_outputs.len() + BINDING_KERNEL_COUNT as usize
            || expected_kernels.len() + hidden_count != kernels as usize
        {
            return Err(rejected());
        }
        let mut kernel_leaves = decode_kernels(&self.hidden_kernels.0)?;
        let nrd_lookbacks = nrd_lookbacks(
            kernel_leaves.iter().map(|(_, kernel)| kernel),
            child.version,
        )
        .ok_or(Error::CandidateRejected("NRD kernel"))?;
        for (_, kernel) in &kernel_leaves {
            if let KernelFeatures::HeightLocked { lock_height, .. } = kernel.features {
                if lock_height > child.height {
                    return Err(Error::CandidateRejected("kernel lock height"));
                }
            }
        }
        let hidden_fees = sum_hidden_fees(&kernel_leaves)?;
        kernel_leaves.extend(
            expected_kernels
                .iter()
                .map(|kernel| (kernel.hash(), *kernel)),
        );
        kernel_leaves.sort_unstable_by_key(|(hash, _)| *hash);
        if kernel_leaves[0].1 != expected_kernels[0]
            || kernel_leaves.windows(2).any(|pair| pair[0].0 >= pair[1].0)
        {
            return Err(rejected());
        }
        let output_leaves = reveal_outputs(
            parent.output_mmr_size,
            outputs as usize,
            &self.output_slots.0,
            &self.hidden_outputs.0,
            expected_outputs,
        )?;

        let roots = self.compute_roots(parent, peaks, &output_leaves, &kernel_leaves);
        if roots.output_root(child) != child.output_root
            || roots.rproof_root != child.range_proof_root
            || roots.kernel_root != child.kernel_root
        {
            return Err(rejected());
        }
        Ok(VerifiedAppend {
            hidden_fees,
            nrd_lookbacks,
            reward_slots: &self.output_slots.0,
            output_leaves,
            kernel_leaves,
        })
    }

    fn compute_roots(
        &self,
        parent: &BlockHeader,
        peaks: &ParentPeaks,
        output_leaves: &[[Id; 2]],
        kernel_leaves: &[(Hash, TxKernel)],
    ) -> TxHashSetRoots {
        let output_roots = OutputRoots {
            pmmr_root: append_root(
                parent.output_mmr_size,
                &peaks.outputs,
                output_leaves.iter().map(|pair| Hash::from_vec(&pair[0])),
            ),
            bitmap_root: Hash::from_vec(&self.bitmap_root),
        };
        let rproof_root = append_root(
            parent.output_mmr_size,
            &peaks.rangeproofs,
            output_leaves.iter().map(|pair| Hash::from_vec(&pair[1])),
        );
        let parent_kernel_leaves = n_leaves(parent.kernel_mmr_size);
        let kernel_root = append_root(
            parent.kernel_mmr_size,
            &peaks.kernels,
            kernel_leaves.iter().enumerate().map(|(slot, (_, kernel))| {
                kernel.hash_with_index(insertion_to_pmmr_index(parent_kernel_leaves + slot as u64))
            }),
        );
        TxHashSetRoots {
            output_roots,
            rproof_root,
            kernel_root,
        }
    }

    #[cfg(test)]
    pub(crate) fn apply_roots_for_test(
        &self,
        parent: &BlockHeader,
        peaks: &ParentPeaks,
        child: &mut BlockHeader,
        expected_outputs: &[Output],
        expected_kernels: &[TxKernel],
    ) {
        let mut kernel_leaves = decode_kernels(&self.hidden_kernels.0).unwrap();
        kernel_leaves.extend(
            expected_kernels
                .iter()
                .map(|kernel| (kernel.hash(), *kernel)),
        );
        kernel_leaves.sort_unstable_by_key(|(hash, _)| *hash);
        let output_leaves = reveal_outputs(
            parent.output_mmr_size,
            expected_outputs.len() + self.hidden_outputs.0.len(),
            &self.output_slots.0,
            &self.hidden_outputs.0,
            expected_outputs,
        )
        .unwrap();
        let roots = self.compute_roots(parent, peaks, &output_leaves, &kernel_leaves);
        child.output_root = roots.output_root(child);
        child.range_proof_root = roots.rproof_root;
        child.kernel_root = roots.kernel_root;
    }
}

#[cfg(test)]
#[path = "reward_append_tests.rs"]
mod tests;
