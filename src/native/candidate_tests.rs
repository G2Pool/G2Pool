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

pub(crate) fn mine_kernel_test_block(
    node: &Node,
    parent: &BlockHeader,
    key: u32,
    txs: &[Transaction],
) -> BlockHeader {
    let (keys, path) = native_reward_key(key);
    let fees = txs.iter().map(Transaction::fee).sum();
    let reward = reward::output(&keys, &ProofBuilder::new(&keys), &path, fees, false).unwrap();
    let target = consensus::next_difficulty(
        parent.height + 1,
        grin_chain::store::DifficultyIter::from(parent.hash(), node.chain.store()),
    );
    let mut block = Block::new(parent, txs, target.difficulty, reward).unwrap();
    block.header.timestamp = parent.timestamp + chrono::Duration::seconds(60);
    block.header.pow.secondary_scaling = target.secondary_scaling;
    node.chain.set_txhashset_roots(&mut block).unwrap();
    pow::pow_size(
        &mut block.header,
        target.difficulty,
        global::proofsize(),
        global::min_edge_bits(),
    )
    .unwrap();
    let header = block.header.clone();
    node.chain
        .process_block(block, grin_chain::Options::MINE)
        .unwrap();
    header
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
fn coupon_checks_do_not_wait_for_grin_signing() {
    use grin_core::libtx::{reward, ProofBuilder};
    use grin_util::static_secp_instance;
    use std::{sync::mpsc, thread, time::Duration};

    let (keys, path) = crate::node::tests::native_reward_key(95_002);
    let (output, kernel) =
        reward::output(&keys, &ProofBuilder::new(&keys), &path, 0, false).unwrap();
    let value = grin_core::consensus::REWARD;
    let mut changed = output;
    changed.proof.proof[0] ^= 1;
    assert!(output.verify_proof().is_ok());
    assert!(changed.verify_proof().is_err());
    assert!(kernel.verify().is_ok());
    let mut changed_kernel = kernel;
    changed_kernel.features = KernelFeatures::Plain {
        fee: FeeFields::zero(),
    };
    assert!(changed_kernel.verify().is_err());

    let (send, receive) = mpsc::channel();
    let shared = static_secp_instance();
    let hold = shared.lock();
    let worker = thread::spawn(move || {
        let public = commitment_key(kernel.excess).unwrap();
        send.send([
            coupon_amount_valid(&output, &kernel, value).unwrap(),
            coupon_amount_valid(&output, &kernel, value - 1).unwrap(),
            output_proof_valid(&output),
            output_proof_valid(&changed),
            kernel_signature_valid(&kernel, &public),
            kernel_signature_valid(&changed_kernel, &public),
        ])
        .unwrap();
    });
    let verdicts = receive.recv_timeout(Duration::from_secs(5));
    drop(hold);
    worker.join().unwrap();
    assert_eq!(verdicts.unwrap(), [true, false, true, false, true, false]);
}

#[test]
fn public_binding_is_deterministic_and_cancels_while_grin_signing_is_busy() {
    use std::{sync::mpsc, thread, time::Duration};

    let pair = || {
        let binding = Binding::new(b"test job", &[3; 64]).unwrap();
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
fn candidate_verdicts_keep_a_window_across_rotation() {
    let checks = CandidateChecks::default();
    let window = profile::MAX_PAYOUT_RECEIPTS;
    let digest = |sequence: usize| {
        let mut id = [0; 32];
        id[24..].copy_from_slice(&(sequence as u64).to_be_bytes());
        id
    };
    for sequence in 0..2 * window {
        checks.insert(digest(sequence));
    }
    assert!((0..2 * window).all(|sequence| checks.contains(digest(sequence))));
    checks.insert(digest(0));
    assert!(checks.contains(digest(0)));

    checks.insert(digest(2 * window));
    assert!((0..window).all(|sequence| !checks.contains(digest(sequence))));
    assert!((window..=2 * window).all(|sequence| checks.contains(digest(sequence))));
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
    let (id, objects) = crate::node::tests::mine_template(&mut template);
    let core = objects.iter().find(|object| object.key.id == id).unwrap();
    assert_eq!(Work::verify(&core.bytes, &view).unwrap().id(), id);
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
fn candidate_body_and_roots_are_rejections_but_native_faults_are_not() {
    let (node, _, _, _dir) = crate::node::tests::setup();
    let mut block =
        crate::node::tests::native_block(&node, &node.chain.head_header().unwrap(), 95001);
    let view = node.view().unwrap();
    view.candidate(&block).unwrap();
    let original_root = block.header.output_root;
    block.header.output_root = Hash::from_vec(&[7; 32]);
    assert!(matches!(
        view.candidate(&block),
        Err(Error::CandidateRejected("native roots"))
    ));
    block.header.output_root = original_root;
    block.body = TransactionBody::empty();
    assert!(matches!(
        view.candidate(&block),
        Err(Error::CandidateRejected("native body"))
    ));
    assert!(matches!(
        candidate_context_error(grin_chain::Error::ImmatureCoinbase),
        Error::CandidateRejected("native context")
    ));
    for error in [
        grin_chain::Error::Other("output_pos index mismatch".into()),
        grin_chain::Error::TxHashSetErr("native I/O".into()),
        grin_chain::Error::InvalidRoot,
    ] {
        assert!(matches!(candidate_context_error(error), Error::Invalid(_)));
    }
}

#[test]
fn candidate_application_rejects_an_already_unspent_output() {
    let (node, _, _, _dir) = crate::node::tests::setup();
    let parent =
        crate::node::tests::native_block(&node, &node.chain.head_header().unwrap(), 95_003);
    let reward = (parent.outputs()[0], parent.kernels()[0]);
    let commitment = reward.0.commitment();
    let header = parent.header.clone();
    node.chain
        .process_block(parent, grin_chain::Options::MINE)
        .unwrap();
    let view = node.view().unwrap();
    let duplicate = Block::new(
        &header,
        &[],
        view.target(&view.head).unwrap().difficulty,
        reward,
    )
    .unwrap();
    assert!(matches!(
        view.candidate(&duplicate),
        Err(Error::CandidateRejected("native context"))
    ));
    view.check().unwrap();
    assert!(view.unspent(&view.head, commitment).unwrap());
}

#[test]
fn canonical_candidate_reuse_requires_the_pinned_chain_and_complete_body() {
    let (node, _, _, _dir) = crate::node::tests::setup();
    let mine = |parent, child| crate::node::tests::native_block(&node, parent, child);
    let genesis = node.chain.head_header().unwrap();
    let canonical = mine(&genesis, 95_010);
    let child = mine(&genesis, 95_011);
    let digest = |block: &Block| CandidateChecks::digest(block).unwrap().unwrap();
    let matches = |view: &View<'_>, block: &Block| {
        view.matches_canonical_candidate(&block.header, digest(block))
            .unwrap()
    };
    assert!(!matches(&node.view().unwrap(), &canonical));
    node.chain
        .process_block(canonical.clone(), grin_chain::Options::MINE)
        .unwrap();
    let successor = mine(&canonical.header, 95_012);
    node.chain
        .process_block(successor, grin_chain::Options::MINE)
        .unwrap();
    node.chain
        .process_block(child.clone(), grin_chain::Options::MINE)
        .unwrap();
    assert!(node.chain.block_exists(child.hash()).unwrap());

    let view = node.view().unwrap();
    assert!(matches(&view, &canonical));
    assert!(!matches(&view, &child));
    let mut sibling = canonical.clone();
    sibling.header.pow.nonce += 1;
    pow::pow_size(
        &mut sibling.header,
        pow::Difficulty::min_dma(),
        global::proofsize(),
        global::min_edge_bits(),
    )
    .unwrap();
    assert_ne!(sibling.hash(), canonical.hash());
    pow::verify_size(&sibling.header).unwrap();
    assert!(matches(&view, &sibling));
    let checks = view.candidate_checks.as_ref().unwrap();
    assert!(!checks.contains(digest(&sibling)));
    view.candidate(&sibling).unwrap();
    assert!(checks.contains(digest(&sibling)));

    let mut different = sibling;
    different.body.outputs[0].proof.proof[0] ^= 1;
    assert_eq!(different.outputs(), canonical.outputs());
    assert!(!matches(&view, &different));
    assert!(matches!(
        view.candidate(&different),
        Err(Error::CandidateRejected("native body"))
    ));
}

#[test]
fn candidate_checks_survive_a_reorg_only_for_exact_bodies_with_common_parents() {
    use crate::node::tests::{native_block, setup};

    let (node, _, _, _dir) = setup();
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
    assert!(Arc::ptr_eq(checks, current.candidate_checks.as_ref().unwrap()));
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
