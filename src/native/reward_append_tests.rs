use super::super::{
    add_pool_rewards,
    candidate_tests::{nrd_features, NrdEnabled},
    cumulative_offset,
    replay_tests::anchor,
    Binding, View,
};
use super::*;
use crate::node::{
    tests::{native_block, native_reward_key, setup},
    Node,
};
use grin_core::{
    consensus::REWARD,
    core::{FeeFields, HeaderVersion, KernelFeatures, NRDRelativeHeight, Transaction},
    global,
    libtx::{build, reward, tx_fee, ProofBuilder},
    pow,
};
use grin_util::secp::key::ONE_KEY;

impl RewardAppend {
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

#[test]
fn empty_transaction_proof_authenticates_every_reward_leaf() {
    let (node, signer, _, _dir) = setup();
    let parent = node.chain.head_header().unwrap();
    let view = node.view().unwrap();
    let target = view.target(&anchor(&parent)).unwrap();
    let (_, finder_key) = native_reward_key(101);
    let (_, coupon_key) = native_reward_key(102);
    let (_, other_key) = native_reward_key(103);
    let finder = signer.reward(3 * REWARD / 4, finder_key).unwrap();
    let coupon = signer.reward(REWARD / 4, coupon_key).unwrap();
    let other = signer.reward(REWARD / 4, other_key).unwrap();
    let finder = (finder.output, finder.kernel);
    let coupon = (coupon.output, coupon.kernel);
    let tx = Transaction::empty();
    let mut block = Block::new(&parent, &[], target.difficulty, finder).unwrap();
    let binding = binding_pair(101, &[finder.1, coupon.1]);
    block.body = add_pool_rewards(tx.body, binding, finder, vec![coupon]).unwrap();
    let (bitmap_root, peaks) = set_child_roots(&view, &parent, &mut block);
    let outputs = [finder.0, coupon.0];
    let kernels = [binding[0], binding[1], finder.1, coupon.1];
    let proof =
        RewardAppend::from_parts(&parent, block.outputs(), &outputs, &[], bitmap_root).unwrap();

    let verify = |proof: &RewardAppend, outputs: &[Output], kernels: &[TxKernel]| {
        proof
            .verify(&parent, &peaks, &block.header, outputs, kernels)
            .map(|_| ())
    };
    let rejects = |proof: &RewardAppend, outputs: &[Output], kernels: &[TxKernel]| {
        assert!(matches!(
            verify(proof, outputs, kernels),
            Err(Error::CandidateRejected("reward append roots"))
        ));
    };
    assert_eq!(
        proof,
        RewardAppend::from_parts(
            &parent,
            block.outputs(),
            &[coupon.0, finder.0],
            &[],
            bitmap_root,
        )
        .unwrap()
    );
    assert!(proof.hidden_outputs.0.is_empty());
    assert_eq!(proof.hidden_kernels.0, [0, 0]);
    let verified = proof
        .verify(&parent, &peaks, &block.header, &outputs, &kernels)
        .unwrap();
    verified.check_body(&parent, &block, &outputs).unwrap();
    rejects(&proof, &outputs[..1], &kernels[..2]);
    rejects(&proof, &[finder.0, other.output], &kernels);
    assert!(verified
        .check_body(&parent, &block, &[finder.0, other.output])
        .is_err());

    let mut changed = outputs;
    changed[1].proof.proof[0] ^= 1;
    rejects(&proof, &changed, &kernels);
    assert!(verified.check_body(&parent, &block, &changed).is_err());
    let mut changed = kernels;
    changed[2].excess = other.kernel.excess;
    rejects(&proof, &outputs, &changed);
    let mut changed = kernels;
    changed[0] = changed[1];
    rejects(&proof, &outputs, &changed);
    rejects(&proof, &outputs, &[binding[0], finder.1, coupon.1]);
    let kernel_binding = Binding::new(hash("TEST_JOB", &101u32.to_be_bytes()), &[0; 64]).unwrap();
    let misplaced = (0u32..)
        .map(|nonce| kernel_binding.positive(nonce).unwrap())
        .find(|kernel| kernel.hash() > binding[1].hash())
        .unwrap();
    let mut header = block.header.clone();
    let misplaced_kernels = [misplaced, binding[1], finder.1, coupon.1];
    proof.apply_roots_for_test(&parent, &peaks, &mut header, &outputs, &misplaced_kernels);
    assert!(matches!(
        proof.verify(&parent, &peaks, &header, &outputs, &misplaced_kernels),
        Err(Error::CandidateRejected("reward append roots"))
    ));
    let mut miscounted = block.header.clone();
    miscounted.output_mmr_size = insertion_to_pmmr_index(n_leaves(miscounted.output_mmr_size) + 1);
    assert!(matches!(
        proof.verify(&parent, &peaks, &miscounted, &outputs, &kernels),
        Err(Error::CandidateRejected("reward append roots"))
    ));

    let mut changed = proof.clone();
    changed.output_slots.0.swap(0, 1);
    rejects(&changed, &outputs, &kernels);
    let mut changed = proof.clone();
    changed.output_slots.0[1] = changed.output_slots.0[0];
    rejects(&changed, &outputs, &kernels);
    let mut changed = proof.clone();
    changed.output_slots.0[1] = 2;
    rejects(&changed, &outputs, &kernels);
    rejects(&proof, &[finder.0, finder.0], &kernels);
}

#[test]
fn transaction_kernel_codec_requires_complete_sorted_non_coinbase_kernels() {
    let a = TxKernel::with_features(KernelFeatures::Plain {
        fee: FeeFields::new(0, 1).unwrap(),
    });
    let b = TxKernel::with_features(KernelFeatures::HeightLocked {
        fee: FeeFields::new(0, 2).unwrap(),
        lock_height: 3,
    });
    let mut sorted = [a, b];
    sorted.sort_unstable();
    let encoded = encode_kernels(&sorted).unwrap();
    let decoded: Vec<_> = decode_kernels(&encoded.0)
        .unwrap()
        .into_iter()
        .map(|(_, kernel)| kernel)
        .collect();
    // Decoding is independent of signature validity.
    assert_eq!(decoded, sorted);
    assert!(decoded.iter().all(|kernel| kernel.verify().is_err()));
    assert!(decode_kernels(&encoded.0[..encoded.0.len() - 1]).is_err());
    let mut trailing = encoded.0.clone();
    trailing.push(0);
    assert!(decode_kernels(&trailing).is_err());

    let invalid = |kernels: &[TxKernel]| {
        let mut bytes = (kernels.len() as u16).to_be_bytes().to_vec();
        for kernel in kernels {
            ser::serialize(&mut bytes, ProtocolVersion(NATIVE_CODEC), kernel).unwrap();
        }
        assert!(decode_kernels(&bytes).is_err());
    };
    invalid(&[sorted[1], sorted[0]]);
    invalid(&[a, a]);
    invalid(&[TxKernel::with_features(KernelFeatures::Coinbase)]);
}

#[test]
fn append_checks_nrd_kernels_and_rejects_duplicate_excesses_at_relative_height_one() {
    let _nrd = NrdEnabled::new();
    let (node, _, _, _dir) = setup();
    let parent = node.chain.head_header().unwrap();
    let (block, empty, reward, _) = native_child(&node, &parent, 104, None);
    let peaks = node.view().unwrap().parent_peaks(&parent).unwrap();
    let once = crate::wallet::kernel(ONE_KEY, nrd_features(1)).unwrap();
    let twice = crate::wallet::kernel(ONE_KEY, nrd_features(2)).unwrap();
    let duplicate_once = crate::wallet::kernel(
        ONE_KEY,
        KernelFeatures::NoRecentDuplicate {
            fee: FeeFields::zero(),
            relative_height: NRDRelativeHeight::new(1).unwrap(),
        },
    )
    .unwrap();
    let plain = crate::wallet::kernel(
        ONE_KEY,
        KernelFeatures::Plain {
            fee: FeeFields::zero(),
        },
    )
    .unwrap();
    let verify = |mut hidden: Vec<TxKernel>, version| {
        hidden.sort_unstable();
        let proof = RewardAppend::from_parts(
            &parent,
            block.outputs(),
            &[reward.0],
            &hidden,
            Hash::from_vec(&empty.bitmap_root),
        )
        .unwrap();
        let mut header = block.header.clone();
        header.version = version;
        header.kernel_mmr_size =
            insertion_to_pmmr_index(n_leaves(header.kernel_mmr_size) + hidden.len() as u64);
        let outputs = [reward.0];
        let binding = binding_pair(104, &[hidden.as_slice(), &[reward.1]].concat());
        let kernels = [binding[0], binding[1], reward.1];
        proof.apply_roots_for_test(&parent, &peaks, &mut header, &outputs, &kernels);
        proof
            .verify(&parent, &peaks, &header, &outputs, &kernels)
            .map(|append| append.hidden_fees)
    };
    let fees = verify(vec![once], HeaderVersion(4)).unwrap();
    assert_eq!(fees, tx_fee(1, 1, 1));
    assert!(verify(vec![twice, plain], HeaderVersion(4)).is_ok());
    for result in [
        verify(vec![once], HeaderVersion(3)),
        verify(vec![once, duplicate_once], HeaderVersion(4)),
    ] {
        assert!(matches!(
            result,
            Err(Error::CandidateRejected("NRD kernel"))
        ));
    }
    let locked = crate::wallet::kernel(
        ONE_KEY,
        KernelFeatures::HeightLocked {
            fee: FeeFields::zero(),
            lock_height: block.header.height + 1,
        },
    )
    .unwrap();
    assert!(matches!(
        verify(vec![locked], HeaderVersion(4)),
        Err(Error::CandidateRejected("kernel lock height"))
    ));
}

fn native_child(
    node: &Node,
    parent: &BlockHeader,
    child_key: u32,
    spend_key: Option<u32>,
) -> (Block, RewardAppend, (Output, TxKernel), [TxKernel; 2]) {
    let (keys, reward_key) = native_reward_key(child_key);
    let builder = ProofBuilder::new(&keys);
    let tx = match spend_key {
        Some(spend_key) => {
            let (_, input) = native_reward_key(spend_key);
            let (_, output) = native_reward_key(1_000_000 + child_key);
            let fee = tx_fee(1, 1, 1);
            build::transaction(
                KernelFeatures::Plain {
                    fee: FeeFields::new(0, fee).unwrap(),
                },
                &[
                    build::coinbase_input(REWARD, input),
                    build::output(REWARD - fee, output),
                ],
                &keys,
                &builder,
            )
            .unwrap()
        }
        None => Transaction::empty(),
    };
    let reward = reward::output(&keys, &builder, &reward_key, tx.fee(), false).unwrap();
    let view = node.view().unwrap();
    let target = view.target(&anchor(parent)).unwrap();
    let mut block = Block::new(parent, &[], target.difficulty, reward).unwrap();
    block.header.total_kernel_offset = cumulative_offset(
        &parent.total_kernel_offset,
        tx.offset.as_ref().try_into().unwrap(),
    )
    .unwrap()
    .unwrap();
    let binding = binding_pair(child_key, &[tx.kernels(), &[reward.1]].concat());
    let tx_kernels = tx.kernels().to_vec();
    block.body = add_pool_rewards(tx.body, binding, reward, Vec::new()).unwrap();
    block.header.timestamp = parent.timestamp + chrono::Duration::seconds(60);
    block.header.pow.secondary_scaling = target.secondary_scaling;
    let (bitmap, peaks) = set_child_roots(&view, parent, &mut block);
    let proof = RewardAppend::from_parts(parent, block.outputs(), &[reward.0], &tx_kernels, bitmap)
        .unwrap();
    let kernels = [binding[0], binding[1], reward.1];
    proof
        .verify(parent, &peaks, &block.header, &[reward.0], &kernels)
        .unwrap()
        .check_body(parent, &block, &[reward.0])
        .unwrap();
    (block, proof, reward, binding)
}

fn set_child_roots(
    view: &View<'_>,
    parent: &BlockHeader,
    block: &mut Block,
) -> (Hash, ParentPeaks) {
    let (prev_root, output_roots, rproof_root, output_size) = view
        .preview_outputs(
            parent,
            &block.body.inputs,
            block.outputs(),
            block.header.height,
        )
        .unwrap();
    let peaks = view.parent_peaks(parent).unwrap();
    let (kernel_root, kernel_size, _) = kernel_first_leaf_proof(&peaks, block.kernels()).unwrap();
    block.header.prev_root = prev_root;
    block.header.output_mmr_size = output_size;
    block.header.output_root = output_roots.root(&block.header);
    block.header.range_proof_root = rproof_root;
    block.header.kernel_mmr_size = kernel_size;
    block.header.kernel_root = kernel_root;
    (output_roots.bitmap_root, peaks)
}

#[test]
fn historical_parent_peaks_verify_spends_across_the_native_window_and_reorg() {
    let (node, _dir) = crate::node::tests::test_node(None);
    let mine = |parent: &BlockHeader, block: &mut Block| {
        let difficulty = block.header.total_difficulty() - parent.total_difficulty();
        pow::pow_size(
            &mut block.header,
            difficulty,
            global::proofsize(),
            global::min_edge_bits(),
        )
        .unwrap();
    };
    let mut history = Vec::new();
    let mut parent = node.chain.head_header().unwrap();
    for height in 1..=7 {
        // Spend mature, previously unspent coinbases as the chain grows.
        let spend = (height >= 6).then_some(200 + height - 5);
        let (mut block, proof, reward, binding) = native_child(&node, &parent, 200 + height, spend);
        if height < 7 {
            mine(&parent, &mut block);
        }
        history.push((parent, block.header.clone(), proof, reward, binding));
        parent = block.header.clone();
        if height < 7 {
            node.chain
                .process_block(block, grin_chain::Options::MINE)
                .unwrap();
        }
    }
    let view = node.view().unwrap();
    assert_eq!(view.head.height, 6);
    for (parent, child, proof, (output, kernel), binding) in &history[2..] {
        let peaks = view.parent_peaks(parent).unwrap();
        proof
            .verify(
                parent,
                &peaks,
                child,
                &[*output],
                &[binding[0], binding[1], *kernel],
            )
            .unwrap();
        if !proof.hidden_outputs.0.is_empty() {
            assert!(child.version >= HeaderVersion(3));
            assert_eq!(proof.hidden_outputs.0.len(), 1);
            assert_eq!(decode_kernels(&proof.hidden_kernels.0).unwrap().len(), 1);
            let mut changed = proof.clone();
            changed.bitmap_root[0] ^= 1;
            assert!(matches!(
                changed.verify(
                    parent,
                    &peaks,
                    child,
                    &[*output],
                    &[binding[0], binding[1], *kernel]
                ),
                Err(Error::CandidateRejected("reward append roots"))
            ));
        }
    }
    let stale_child = &history[6];
    let common_child = &history[5];
    let old_head = &stale_child.0;
    let common = &common_child.0;
    let (mut fork, _, _, _) = native_child(&node, common, 501, Some(202));
    mine(common, &mut fork);
    node.chain
        .process_block(fork.clone(), grin_chain::Options::MINE)
        .unwrap();
    let new_head = native_block(&node, &fork.header, 502);
    node.chain
        .process_block(new_head, grin_chain::Options::MINE)
        .unwrap();

    assert!(view.parent_peaks(old_head).is_err());
    let view = node.view().unwrap();
    assert!(matches!(view.parent_peaks(old_head), Err(Error::View)));
    let fork_peaks = view.parent_peaks(&fork.header).unwrap();
    let (parent, child, proof, (output, kernel), binding) = stale_child;
    assert!(matches!(
        proof.verify(
            parent,
            &fork_peaks,
            child,
            &[*output],
            &[binding[0], binding[1], *kernel]
        ),
        Err(Error::CandidateRejected("reward append roots"))
    ));
    let (parent, child, proof, (output, kernel), binding) = common_child;
    let common_peaks = view.parent_peaks(parent).unwrap();
    proof
        .verify(
            parent,
            &common_peaks,
            child,
            &[*output],
            &[binding[0], binding[1], *kernel],
        )
        .unwrap();
}

fn binding_pair(tag: u32, others: &[TxKernel]) -> [TxKernel; 2] {
    let binding = Binding::new(hash("TEST_JOB", &tag.to_be_bytes()), &[0; 64]).unwrap();
    crate::node::tests::grind_test_binding(&binding, others).1
}

#[test]
fn first_appended_kernel_proof_matches_stock_pmmr() {
    use grin_core::core::pmmr::{ReadablePMMR, VecBackend, PMMR};

    let kernels: Vec<_> = (1..=35)
        .map(|fee| {
            TxKernel::with_features(KernelFeatures::Plain {
                fee: FeeFields::new(0, fee).unwrap(),
            })
        })
        .collect();
    for parent_count in [0, 1, 2, 3, 7, 8, 15, 16] {
        for append_count in [1, 3, 7, 16, 19] {
            let mut backend = VecBackend::new();
            let mut stock = PMMR::new(&mut backend);
            for kernel in &kernels[..parent_count] {
                stock.push(kernel).unwrap();
            }
            let peaks = ParentPeaks {
                outputs: vec![],
                rangeproofs: vec![],
                kernels: stock.peaks(),
                kernel_size: stock.unpruned_size(),
            };
            let mut appended = kernels[parent_count..parent_count + append_count].to_vec();
            appended.sort_unstable();
            let first = stock.unpruned_size();
            let (root, size, path) = kernel_first_leaf_proof(&peaks, &appended).unwrap();
            for kernel in &appended {
                stock.push(kernel).unwrap();
            }
            let proof = stock.merkle_proof(first).unwrap();
            assert_eq!(root, stock.root().unwrap());
            assert_eq!(size, proof.mmr_size);
            assert_eq!(
                path,
                proof.path.into_iter().map(hash_bytes).collect::<Vec<_>>()
            );
        }
    }
}
