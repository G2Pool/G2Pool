use super::*;
use crate::node::{tests::native_reward_key, Node};
use grin_core::{
    core::{FeeFields, NRDRelativeHeight},
    libtx::{build, reward, tx_fee, ProofBuilder},
};
use secp::key::ONE_KEY;

pub(crate) struct NrdEnabled(bool);

impl NrdEnabled {
    pub(crate) fn new() -> Self {
        let previous = global::is_nrd_enabled();
        global::set_local_nrd_enabled(true);
        Self(previous)
    }
}

impl Drop for NrdEnabled {
    fn drop(&mut self) {
        global::set_local_nrd_enabled(self.0);
    }
}

pub(crate) fn nrd_features(relative_height: u64) -> KernelFeatures {
    KernelFeatures::NoRecentDuplicate {
        fee: FeeFields::new(0, tx_fee(1, 1, 1)).unwrap(),
        relative_height: NRDRelativeHeight::new(relative_height).unwrap(),
    }
}

pub(crate) fn transfer_with_shared_excess(input: u32, features: KernelFeatures) -> Transaction {
    let (keys, input_key) = native_reward_key(input);
    let (_, output_key) = native_reward_key(input + 1_000_000);
    let fee = tx_fee(1, 1, 1);
    let kernel = crate::wallet::kernel(ONE_KEY, features).unwrap();
    let builder = ProofBuilder::new(&keys);
    let transfer = [
        build::coinbase_input(consensus::REWARD, input_key),
        build::output(consensus::REWARD - fee, output_key),
    ];
    build::transaction_with_kernel(
        &transfer,
        kernel,
        BlindingFactor::from_secret_key(ONE_KEY),
        &keys,
        &builder,
    )
    .unwrap()
}

pub(crate) fn low_floor_kernel(
    keys: &grin_keychain::ExtKeychain,
    value: u64,
    features: KernelFeatures,
) -> (grin_keychain::Identifier, TxKernel) {
    use grin_keychain::{Keychain, SwitchCommitmentType};

    (0..4096u32)
        .find_map(|counter| {
            let path = <grin_keychain::ExtKeychain as Keychain>::derive_key_id(
                3, 1, 0, counter, 0,
            );
            let secret = keys
                .derive_key(value, &path, SwitchCommitmentType::Regular)
                .unwrap();
            let nonce = public_scalar(&hash(
                "LOW_FLOOR_KERNEL_NONCE",
                &counter.to_be_bytes(),
            ))?;
            let signer = KernelSigner::new(&PUBLIC_SECP, secret, features).unwrap();
            let kernel = signer.sign(&PUBLIC_SECP, Some(&nonce)).unwrap();
            (!kernel_passes_floor(&kernel)).then_some((path, kernel))
        })
        .expect("low-floor deterministic kernel within 4096 attempts")
}

pub(crate) fn chain_kernel_test_block(
    chain: &grin_chain::Chain,
    parent: &BlockHeader,
    key: u32,
    txs: &[Transaction],
) -> BlockHeader {
    let (keys, path) = native_reward_key(key);
    let fees = txs.iter().map(Transaction::fee).sum();
    let reward = reward::output(&keys, &ProofBuilder::new(&keys), &path, fees, false).unwrap();
    let target = consensus::next_difficulty(
        parent.height + 1,
        grin_chain::store::DifficultyIter::from(parent.hash(), chain.store()),
    );
    let mut block = Block::new(parent, txs, target.difficulty, reward).unwrap();
    block.header.timestamp = parent.timestamp + chrono::Duration::seconds(60);
    block.header.pow.secondary_scaling = target.secondary_scaling;
    chain.set_txhashset_roots(&mut block).unwrap();
    pow::pow_size(
        &mut block.header,
        target.difficulty,
        global::proofsize(),
        global::min_edge_bits(),
    )
    .unwrap();
    let header = block.header.clone();
    chain
        .process_block(block, grin_chain::Options::MINE)
        .unwrap();
    header
}

pub(crate) fn mine_kernel_test_block(
    node: &Node,
    parent: &BlockHeader,
    key: u32,
    txs: &[Transaction],
) -> BlockHeader {
    chain_kernel_test_block(&node.chain, parent, key, txs)
}

#[test]
fn nrd_index_and_kernel_history_agree_at_canonical_boundaries() {
    let _nrd = NrdEnabled::new();
    let (node, _, _, _dir) = crate::node::tests::setup();
    let funding = 96_200;
    let mut parent = node.chain.head_header().unwrap();
    for key in funding..funding + 8 {
        parent = mine_kernel_test_block(&node, &parent, key, &[]);
    }
    let before_nrd = parent;
    let nrd = transfer_with_shared_excess(funding, nrd_features(2));
    let excess = nrd.kernels()[0].excess;
    let first = mine_kernel_test_block(&node, &before_nrd, funding + 8, &[nrd]);
    let fee = FeeFields::new(0, tx_fee(1, 1, 1)).unwrap();
    let plain = transfer_with_shared_excess(funding + 1, KernelFeatures::Plain { fee });
    let locked = transfer_with_shared_excess(
        funding + 2,
        KernelFeatures::HeightLocked {
            fee,
            lock_height: 10,
        },
    );
    let between = mine_kernel_test_block(&node, &first, funding + 9, &[plain, locked]);
    let again = transfer_with_shared_excess(funding + 3, nrd_features(2));
    let second = mine_kernel_test_block(&node, &between, funding + 10, &[again]);
    let once = transfer_with_shared_excess(funding + 4, nrd_features(1));
    let view = node.view().unwrap();
    assert!(view.transaction_eligible(&once).unwrap());
    assert!(node.chain.validate_tx(&once).is_ok());
    let last = mine_kernel_test_block(&node, &second, funding + 11, &[once]);
    assert!(matches!(
        view.has_nrd_conflict(None, &[(excess, 2)], None),
        Err(Error::View)
    ));

    let view = node.view().unwrap();
    let store = node.chain.store();
    // Remove bodies like a pruned node would. The headers and kernel leaves remain.
    let mut batch = store.batch().unwrap();
    assert!(matches!(
        nrd_recent_kernel_index().get_list(&batch, excess).unwrap(),
        Some(ListWrapper::Multi { .. })
    ));
    for header in [&first, &between, &second] {
        batch.delete_block(&header.hash()).unwrap();
    }
    batch.commit().unwrap();

    let other_key = public_scalar(&[2; 32]).unwrap();
    let unrelated = crate::wallet::kernel(other_key, nrd_features(2))
        .unwrap()
        .excess;
    let cases = [
        (&before_nrd, vec![(excess, 10)], false),
        (&first, vec![(excess, 2)], true),
        (&between, vec![(excess, 2), (unrelated, 12)], false),
        (&between, vec![(excess, 3)], true),
        (&second, vec![(excess, 2)], true),
        (&last, vec![(unrelated, 2)], false),
    ];
    for (parent, lookbacks, expected) in cases {
        assert_eq!(
            view.has_nrd_conflict(Some(parent), &lookbacks, None)
                .unwrap(),
            expected
        );
        let headers = node.chain.header_pmmr();
        let tree = node.chain.txhashset();
        let headers = headers.read();
        let tree = tree.read();
        let cutoffs = lookbacks
            .iter()
            .map(|&(commitment, relative_height)| {
                (
                    commitment,
                    parent.height.saturating_sub(relative_height - 2),
                )
            })
            .collect();
        assert_eq!(
            view.scan_nrd_history(&headers, &tree, parent, cutoffs, &|| Ok(()))
                .unwrap(),
            expected
        );
    }
    let prior =
        Transaction::empty().with_kernel(crate::wallet::kernel(ONE_KEY, nrd_features(2)).unwrap());
    assert!(!view.transaction_eligible(&prior).unwrap());
}

#[test]
fn public_binding_is_deterministic_and_cancels_while_grin_signing_is_busy() {
    use std::{sync::mpsc, thread, time::Duration};

    let pair = || {
        let binding = Binding::new([1; 32], &[3; 64]).unwrap();
        [binding.positive(42).unwrap(), binding.negative().unwrap()]
    };
    let expected = pair();
    let (send, receive) = mpsc::channel();
    let shared = grin_util::static_secp_instance();
    let hold = shared.lock();
    let worker = thread::spawn(move || send.send(pair()).unwrap());
    let actual = receive.recv_timeout(Duration::from_secs(5));
    drop(hold);
    worker.join().unwrap();
    let actual = actual.unwrap();
    assert_eq!(actual, expected);
    assert!(kernel_passes_floor(&actual[1]));
    for kernel in actual {
        assert!(kernel.is_coinbase());
        kernel.verify().unwrap();
    }
    let secp = &*PUBLIC_SECP;
    let test_excess = secp.commit(0, ONE_KEY).unwrap();
    assert_eq!(
        secp.commit_sum(
            vec![test_excess, actual[0].excess, actual[1].excess],
            vec![]
        )
        .unwrap(),
        test_excess,
    );
    let mut inverse = ONE_KEY;
    inverse.neg_assign(secp).unwrap();
    assert_eq!(
        cumulative_offset(&BlindingFactor::from_secret_key(ONE_KEY), &inverse.0).unwrap(),
        None
    );
}

#[test]
fn assembling_rewards_preserves_grin_order_and_rejects_collisions() {
    use grin_core::core::OutputFeatures;
    use grin_util::secp::pedersen::{Commitment, RangeProof};

    let pair = |tag| {
        let excess = Commitment([tag; 33]);
        let output = Output::new(OutputFeatures::Coinbase, excess, RangeProof::zero());
        let mut kernel = TxKernel::empty();
        kernel.excess = excess;
        (output, kernel)
    };
    let mut body = TransactionBody::empty();
    for tag in 1..=40 {
        let (output, kernel) = pair(tag);
        body = body.with_output(output).with_kernel(kernel);
    }
    let finder = pair(101);
    let binding = [pair(249).1, pair(250).1];
    for coupons in [vec![], (41..=100).map(pair).collect()] {
        let expected = coupons.iter().fold(
            body.clone()
                .with_kernel(binding[0])
                .with_kernel(binding[1])
                .with_output(finder.0)
                .with_kernel(finder.1),
            |body, &(output, kernel)| body.with_output(output).with_kernel(kernel),
        );
        let assembled =
            add_pool_rewards(body.clone(), binding, finder, coupons.clone()).unwrap();
        assert_eq!(
            native_bytes(&assembled).unwrap(),
            native_bytes(&expected).unwrap()
        );
        let mut duplicate = pair(10);
        duplicate.0.proof.plen = 1;
        duplicate.0.proof.proof[0] = 7;
        assert!(matches!(
            add_pool_rewards(body.clone(), binding, duplicate, coupons),
            Err(Error::CandidateRejected("pool reward collision"))
        ));
    }
}

#[test]
fn template_application_sets_grin_roots_and_rolls_back() {
    let (mut node, signer, payments, _dir) = crate::node::tests::setup();
    let mut template = crate::node::tests::prepare_template(
        &mut node,
        &signer,
        &payments,
        grin_core::core::Transaction::empty(),
    )
    .unwrap();
    let view = node.view().unwrap();
    let key = CandidateChecks::digest(&template.block).unwrap().unwrap();
    assert!(view.candidate_checks.as_ref().unwrap().contains(key));
    crate::node::tests::mine_template(&mut template);
    assert_eq!(CandidateChecks::digest(&template.block).unwrap(), Some(key));
    view.candidate(&template.block).unwrap();

    let mut expected = template.block.clone();
    node.chain.set_txhashset_roots(&mut expected).unwrap();
    let mut actual = template.block.clone();
    actual.header.prev_root = Hash::default();
    actual.header.output_root = Hash::default();
    actual.header.range_proof_root = Hash::default();
    actual.header.kernel_root = Hash::default();
    actual.header.output_mmr_size = 0;
    actual.header.kernel_mmr_size = 0;
    view.finish_template(&mut actual).unwrap();
    assert_eq!(
        native_bytes(&actual).unwrap(),
        native_bytes(&expected).unwrap()
    );
    assert_eq!(
        node.chain.head_header().unwrap().hash(),
        actual.header.prev_hash
    );
    view.candidate(&actual).unwrap();

    actual.body.outputs[0].proof.proof[0] ^= 1;
    assert!(matches!(
        view.finish_template(&mut actual),
        Err(Error::CandidateRejected("native body"))
    ));
    assert_eq!(
        node.chain.head_header().unwrap().hash(),
        actual.header.prev_hash
    );
}

#[test]
fn cancelling_coinbases_hydrate_with_stock_grin_and_survive_a_reorg() {
    use crate::node::tests::{mine_winning_template, native_block, prepare_template, setup};
    use grin_chain::Options;
    use grin_core::core::CompactBlock;
    use grin_pool::{Pool, PoolEntry, TxSource};
    use grin_servers::common::adapters::PoolToChainAdapter;

    let (mut node, signer, payments, _dir) = setup();
    let chain = node.chain.clone();
    let adapter = Arc::new(PoolToChainAdapter::new());
    adapter.set_chain(chain.clone());
    let mut mempool = Pool::new(adapter, "compact relay".into());
    let funding = 95_100;
    for key in funding..funding + global::coinbase_maturity() as u32 {
        let block = native_block(&node, &chain.head_header().unwrap(), key);
        chain.process_block(block, Options::NONE).unwrap();
    }
    let common = chain.head_header().unwrap();
    let fee = tx_fee(1, 1, 1);
    let transfer = transfer_with_shared_excess(
        funding,
        KernelFeatures::Plain {
            fee: FeeFields::new(0, fee).unwrap(),
        },
    );

    let mut original = common.clone();
    for transaction in [Transaction::empty(), transfer] {
        let kernel_count = transaction.kernels().len();
        if kernel_count != 0 {
            mempool
                .add_to_pool(
                    PoolEntry::new(transaction.clone(), TxSource::PushApi),
                    None,
                    &original,
                )
                .unwrap();
        }
        let offset = cumulative_offset(
            &original.total_kernel_offset,
            transaction.offset.as_ref().try_into().unwrap(),
        )
        .unwrap()
        .unwrap();
        let mut template = prepare_template(&mut node, &signer, &payments, transaction).unwrap();
        mine_winning_template(&mut template);
        let block = template.block;
        assert_eq!(block.header.total_kernel_offset, offset);
        let compact = CompactBlock::from(block.clone());
        let compact: CompactBlock = parse(&native_bytes(&compact).unwrap()).unwrap();
        assert_eq!(compact.kern_full().len(), 3);
        assert_eq!(compact.out_full().len(), 1);
        assert_eq!(compact.kern_ids().len(), kernel_count);
        let (transactions, missing) =
            mempool.retrieve_transactions(compact.hash(), compact.nonce, compact.kern_ids());
        assert!(missing.is_empty());
        let hydrated = Block::hydrate_from(compact, &transactions).unwrap();
        assert_eq!(
            native_bytes(&hydrated).unwrap(),
            native_bytes(&block).unwrap()
        );
        original = hydrated.header.clone();
        chain.process_block(hydrated, Options::NONE).unwrap();
        assert_eq!(chain.head().unwrap().hash(), original.hash());
    }

    let mut fork = common;
    let mut key = funding + 100;
    while fork.total_difficulty() <= original.total_difficulty() {
        let block = native_block(&node, &fork, key);
        key += 1;
        fork = block.header.clone();
        chain.process_block(block, Options::NONE).unwrap();
    }
    assert_eq!(chain.head().unwrap().hash(), fork.hash());

    let mut restored = original.clone();
    while restored.total_difficulty() <= fork.total_difficulty() {
        let block = native_block(&node, &restored, key);
        key += 1;
        restored = block.header.clone();
        chain.process_block(block, Options::NONE).unwrap();
    }
    assert_eq!(chain.head().unwrap().hash(), restored.hash());
    assert_eq!(
        chain.get_header_by_height(original.height).unwrap().hash(),
        original.hash()
    );
}

#[test]
fn candidate_checks_survive_a_reorg_only_for_exact_bodies_with_common_parents() {
    use crate::node::tests::{native_block, test_node};

    let (node, _dir) = test_node(None);
    let genesis = node.chain.head_header().unwrap();
    let common_candidate = native_block(&node, &genesis, 96_010);
    let old_parent = native_block(&node, &genesis, 96_011);
    node.chain
        .process_block(old_parent.clone(), grin_chain::Options::MINE)
        .unwrap();
    let orphaned_candidate = native_block(&node, &old_parent.header, 96_012);
    let old = node.view().unwrap();
    let checks = old.candidate_checks.as_ref().unwrap();
    for candidate in [&common_candidate, &orphaned_candidate] {
        let digest = CandidateChecks::digest(candidate).unwrap().unwrap();
        assert!(!checks.contains(digest));
        old.candidate(candidate).unwrap();
        assert!(checks.contains(digest));
    }

    let replacement = native_block(&node, &genesis, 96_013);
    node.chain
        .process_block(replacement.clone(), grin_chain::Options::MINE)
        .unwrap();
    let extension = native_block(&node, &replacement.header, 96_014);
    node.chain
        .process_block(extension, grin_chain::Options::MINE)
        .unwrap();
    let current = node.view().unwrap();
    assert!(old.candidate(&common_candidate).is_err());
    current.candidate(&common_candidate).unwrap();
    assert!(matches!(
        current.candidate(&orphaned_candidate),
        Err(Error::View)
    ));

    let mut altered = common_candidate;
    altered.body.outputs[0].proof.proof[0] ^= 1;
    let digest = CandidateChecks::digest(&altered).unwrap().unwrap();
    assert!(!checks.contains(digest));
    assert!(matches!(
        current.candidate(&altered),
        Err(Error::CandidateRejected("native body"))
    ));
    assert!(!checks.contains(digest));
}
