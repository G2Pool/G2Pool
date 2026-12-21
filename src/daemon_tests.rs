use crate::{
    mining::{Template, TransactionSelection},
    native::{self, View},
    node::{
        tests::{prepare_template, setup_with_difficulty},
        Node,
    },
    wallet::{
        payments::{tests::Offline, Payments},
        Signer,
    },
    Error,
};
use grin_core::{
    core::{hash::Hashed, transaction::aggregate, Transaction},
    global,
};
use grin_pool::{Pool, PoolEntry, TxSource};
use grin_servers::common::adapters::PoolToChainAdapter;
use std::{
    collections::BTreeSet,
    sync::{Arc, Mutex},
};

type TxPool = Pool<PoolToChainAdapter>;

#[test]
fn transaction_selection() {
    let (mut node, signer, wallet, _dir) = setup_with_difficulty(Some(128));
    let adapter = Arc::new(PoolToChainAdapter::new());
    adapter.set_chain(node.chain.clone());
    let mut pool = Pool::new(adapter, "test transactions".into());

    mining_omits_immature_and_height_locked_transfers_after_a_shorter_reorg(
        &mut node, &signer, &wallet, &mut pool,
    );
    pool.entries.clear();
    transaction_selection_rechecks_nrd_eligibility_after_a_reorg(&node, &mut pool);
    pool.entries.clear();
    binding_reselection_skips_low_kernels_and_their_dependents(&node, &mut pool);
    pool.entries.clear();
    transaction_selection_keeps_fitting_transfers_and_skips_spent_entries(
        &mut node, &signer, &wallet, &mut pool,
    );
    pool.entries.clear();
    transaction_selection_uses_the_body_maturity_cutoff_during_a_header_fork(
        node, &signer, &wallet, &mut pool,
    );
}

fn transaction_selection_keeps_fitting_transfers_and_skips_spent_entries(
    node: &mut Node,
    signer: &Signer,
    wallet: &Payments<Offline>,
    pool: &mut TxPool,
) {
    use crate::node::tests::{native_block, native_reward_key};
    use grin_core::{
        core::{FeeFields, KernelFeatures},
        libtx::{build, tx_fee, ProofBuilder},
        pow,
    };
    use grin_pool::BlockChain;

    let funding = 93_700;
    for child in funding..funding + 5 {
        let block = native_block(node, &node.chain.head_header().unwrap(), child);
        node.chain
            .process_block(block, grin_chain::Options::MINE)
            .unwrap();
    }
    let head = pool.blockchain.chain_head().unwrap();
    let transactions = [0, 1].map(|index| {
        let (keys, input) = native_reward_key(funding + index);
        let (_, output) = native_reward_key(funding + 10 + index);
        let value = node.profile.subsidy();
        let fee = tx_fee(1, 1, 1) * u64::from(index + 1);
        let transaction = build::transaction(
            KernelFeatures::Plain {
                fee: FeeFields::new(0, fee).unwrap(),
            },
            &[
                build::coinbase_input(value, input),
                build::output(value - fee, output),
            ],
            &keys,
            &ProofBuilder::new(&keys),
        )
        .unwrap();
        pool.add_to_pool(
            PoolEntry::new(transaction.clone(), TxSource::PushApi),
            None,
            &head,
        )
        .unwrap();
        transaction
    });

    let limit = global::max_block_weight();
    let expected = native::native_bytes(&aggregate(&transactions).unwrap()).unwrap();
    let mut selection = TransactionSelection::default();
    let reserved = BTreeSet::new();
    let selected = selection
        .select(&*pool, &node.view().unwrap(), limit, 1, false, &reserved)
        .unwrap();
    assert_eq!(native::native_bytes(&selected).unwrap(), expected);
    let repeated = selection
        .select(&*pool, &node.view().unwrap(), limit, 1, false, &reserved)
        .unwrap();
    assert_eq!(native::native_bytes(&repeated).unwrap(), expected);

    let remaining = selection
        .select(
            &*pool,
            &node.view().unwrap(),
            limit,
            1,
            false,
            &BTreeSet::from([transactions[0].outputs()[0].commitment()]),
        )
        .unwrap();
    assert_eq!(remaining, transactions[1]);

    // Grin's equality still considers this the same output. The selector
    // must see the altered proof and keep only the unaffected transfer.
    pool.entries[0].tx.body.outputs[0].proof.proof[0] ^= 1;
    assert_eq!(pool.entries[0].tx, transactions[0]);
    let remaining = selection
        .select(&*pool, &node.view().unwrap(), limit, 1, false, &reserved)
        .unwrap();
    assert_eq!(remaining.kernels(), transactions[1].kernels());
    pool.entries[0].tx = transactions[0].clone();

    pool.entries[0].tx = transactions[1].clone();
    assert!(aggregate(&pool.all_transactions()).is_err());
    assert_eq!(
        selection
            .select(&*pool, &node.view().unwrap(), limit, 1, false, &reserved)
            .unwrap(),
        Transaction::empty()
    );
    pool.entries[0].tx = transactions[0].clone();

    let narrow = Transaction::weight_by_iok(0, 1, 1) + transactions[0].weight();
    let higher_fee = selection
        .select(&*pool, &node.view().unwrap(), narrow, 1, false, &reserved)
        .unwrap();
    assert_eq!(higher_fee.kernels(), transactions[1].kernels());
    let mut template = prepare_template(node, signer, wallet, higher_fee).unwrap();
    let view = node.view().unwrap();
    let target = view.target(&view.head).unwrap().difficulty;
    pow::pow_size(
        &mut template.block.header,
        target,
        global::proofsize(),
        global::min_edge_bits(),
    )
    .unwrap();
    node.chain
        .process_block(template.block, grin_chain::Options::MINE)
        .unwrap();
    assert_eq!(pool.entries.len(), 2);

    let remaining = selection
        .select(&*pool, &node.view().unwrap(), limit, 1, false, &reserved)
        .unwrap();
    assert_eq!(remaining.kernels(), transactions[0].kernels());
}

fn transaction_selection_rechecks_nrd_eligibility_after_a_reorg(node: &Node, pool: &mut TxPool) {
    use crate::native::candidate_tests::{
        chain_kernel_test_block, nrd_features, transfer_with_shared_excess, NrdEnabled,
    };
    use crate::node::tests::chain_block;

    let _nrd = NrdEnabled::new();
    let chain = &node.chain;
    let profile = &node.profile;
    let funding = 93_950;
    let mut common = chain.head_header().unwrap();
    for key in funding..funding + 8 {
        common = chain_kernel_test_block(chain, &common, key, &[]);
    }
    let old_head = chain_kernel_test_block(chain, &common, funding + 8, &[]);
    let tx = transfer_with_shared_excess(funding, nrd_features(3));
    pool.add_to_pool(
        PoolEntry::new(tx.clone(), TxSource::PushApi),
        None,
        &old_head,
    )
    .unwrap();
    let view_for = || View::pin(chain, profile.clone(), crate::unix_now_i64()).unwrap();
    let mut selection = TransactionSelection::default();
    let limit = global::max_block_weight();
    let old_view = view_for();
    let reserved = BTreeSet::new();
    assert_eq!(
        selection
            .select(&*pool, &old_view, limit, 1, false, &reserved)
            .unwrap()
            .kernels(),
        tx.kernels()
    );
    assert_eq!(
        selection
            .select(&*pool, &old_view, limit, 1, false, &reserved)
            .unwrap()
            .kernels(),
        tx.kernels()
    );
    global::set_local_nrd_enabled(false);
    assert_eq!(
        selection
            .select(&*pool, &old_view, limit, 1, false, &reserved)
            .unwrap(),
        Transaction::empty()
    );
    global::set_local_nrd_enabled(true);

    let same_excess = transfer_with_shared_excess(funding + 1, nrd_features(1));
    let competing = chain_kernel_test_block(chain, &common, funding + 9, &[same_excess]);
    let head = chain_block(chain, &competing, funding + 10);
    let header = head.header.clone();
    chain
        .process_block(head, grin_chain::Options::MINE)
        .unwrap();
    let view = view_for();
    assert_eq!(view.head.hash, native::hash_bytes(header.hash()));
    let lookback = [(tx.kernels()[0].excess, 3)];
    assert!(matches!(
        view.has_nrd_conflict(Some(&old_head), &lookback, None),
        Err(Error::View)
    ));
    assert!(chain.validate_inputs(&tx.inputs()).is_ok());
    assert!(!view.transaction_eligible(&tx).unwrap());
    assert_eq!(
        selection
            .select(&*pool, &view, limit, 1, false, &reserved)
            .unwrap(),
        Transaction::empty()
    );

    chain_kernel_test_block(chain, &header, funding + 11, &[]);
    let view = view_for();
    assert!(view.transaction_eligible(&tx).unwrap());
    assert_eq!(
        selection
            .select(&*pool, &view, limit, 1, false, &reserved)
            .unwrap()
            .kernels(),
        tx.kernels()
    );
    assert_eq!(pool.entries.len(), 1);
}

fn binding_reselection_skips_low_kernels_and_their_dependents(node: &Node, pool: &mut TxPool) {
    use crate::{
        node::tests::{chain_block, native_reward_key},
        wallet,
    };
    use grin_core::{
        core::{FeeFields, KernelFeatures},
        libtx::{build, tx_fee, ProofBuilder},
    };
    use grin_keychain::BlindingFactor;
    use grin_util::secp::key::ONE_KEY;

    let chain = &node.chain;
    let profile = &node.profile;
    let funding = 94_700;
    for key in funding..funding + 7 {
        let block = chain_block(chain, &chain.head_header().unwrap(), key);
        chain
            .process_block(block, grin_chain::Options::NONE)
            .unwrap();
    }
    let value = profile.subsidy();
    let fee = tx_fee(1, 1, 1);
    let features = KernelFeatures::Plain {
        fee: FeeFields::new(0, fee).unwrap(),
    };
    let transfer = |input, output, coinbase, low| {
        let (keys, input) = native_reward_key(input);
        let (_, output) = native_reward_key(output);
        let kernel = loop {
            let kernel = wallet::kernel(ONE_KEY, features).unwrap();
            let hash = kernel.hash();
            let bytes = hash.as_bytes();
            let grindable = !(bytes[0] == 0x00 && bytes[1] == 0x00 && bytes[2] < 0x10);
            if native::kernel_passes_floor(&kernel) != low && grindable {
                break kernel;
            }
        };
        let (input, value) = if coinbase {
            (build::coinbase_input(value, input), value)
        } else {
            (build::input(value - fee, input), value - fee)
        };
        let builder = ProofBuilder::new(&keys);
        let parts = [input, build::output(value - fee, output)];
        build::transaction_with_kernel(
            &parts,
            kernel,
            BlindingFactor::from_secret_key(ONE_KEY),
            &keys,
            &builder,
        )
        .unwrap()
    };
    let parent = transfer(funding, funding + 10, true, true);
    let child = transfer(funding + 10, funding + 11, false, false);
    let independent = transfer(funding + 1, funding + 12, true, false);
    let second = transfer(funding + 2, funding + 13, true, false);
    let head = chain.head_header().unwrap();
    for tx in [parent, child, independent.clone()] {
        pool.add_to_pool(PoolEntry::new(tx, TxSource::PushApi), None, &head)
            .unwrap();
    }
    let view = crate::native::View::pin(chain, profile.clone(), crate::unix_now_i64()).unwrap();
    let limit = global::max_block_weight()
        - crate::codec::BINDING_KERNEL_COUNT * grin_core::consensus::KERNEL_WEIGHT;
    let mut selector = TransactionSelection::default();
    let reserved = BTreeSet::new();
    assert_eq!(
        selector
            .select(&*pool, &view, limit, 1, false, &reserved)
            .unwrap()
            .kernels()
            .len(),
        3
    );
    assert_eq!(
        selector
            .select(&*pool, &view, limit, 1, true, &reserved)
            .unwrap(),
        independent
    );
    assert_eq!(
        selector
            .select(&*pool, &view, limit, 1, false, &reserved)
            .unwrap(),
        independent
    );

    // Fallback persists across mempool changes on the same native anchor.
    pool.add_to_pool(
        PoolEntry::new(second.clone(), TxSource::PushApi),
        None,
        &head,
    )
    .unwrap();
    let both = aggregate(&[independent, second]).unwrap();
    assert_eq!(
        selector
            .select(&*pool, &view, limit, 1, false, &reserved)
            .unwrap(),
        both
    );
    // The next native block clears the anchor-scoped fallback.
    let next = chain_block(chain, &head, funding + 20);
    chain
        .process_block(next, grin_chain::Options::NONE)
        .unwrap();
    let next_view =
        crate::native::View::pin(chain, profile.clone(), crate::unix_now_i64()).unwrap();
    assert_eq!(
        selector
            .select(&*pool, &next_view, limit, 1, false, &reserved)
            .unwrap()
            .kernels()
            .len(),
        4
    );
}

fn mining_omits_immature_and_height_locked_transfers_after_a_shorter_reorg(
    node: &mut Node,
    signer: &Signer,
    wallet: &Payments<Offline>,
    pool: &mut TxPool,
) {
    use crate::node::tests::{native_block_after, native_reward_key};
    use grin_core::{
        core::{FeeFields, KernelFeatures},
        libtx::{build, tx_fee, ProofBuilder},
    };

    let genesis = node.chain.head_header().unwrap();
    let funding = 93_900;
    let extend = |mut parent: grin_core::core::BlockHeader, children, seconds| {
        for child in children {
            let block = native_block_after(node, &parent, child, seconds);
            parent = block.header.clone();
            node.chain
                .process_block(block, grin_chain::Options::MINE)
                .unwrap();
        }
        parent
    };
    let tall = extend(genesis.clone(), funding..funding + 4, 600);
    let fee = tx_fee(1, 1, 1);
    let fields = FeeFields::new(0, fee).unwrap();
    let value = node.profile.subsidy();
    let transactions = [
        KernelFeatures::HeightLocked {
            fee: fields,
            lock_height: 5,
        },
        KernelFeatures::Plain { fee: fields },
    ]
    .into_iter()
    .enumerate()
    .map(|(index, features)| {
        let child = funding + index as u32;
        let (keys, input) = native_reward_key(child);
        let (_, output) = native_reward_key(child + 100);
        let tx = build::transaction(
            features,
            &[
                build::coinbase_input(value, input),
                build::output(value - fee, output),
            ],
            &keys,
            &ProofBuilder::new(&keys),
        )
        .unwrap();
        assert!(node.view().unwrap().transaction_eligible(&tx).unwrap());
        pool.add_to_pool(PoolEntry::new(tx.clone(), TxSource::PushApi), None, &tall)
            .unwrap();
        tx
    })
    .collect::<Vec<_>>();

    let limit = global::max_block_weight();
    let mut selection = TransactionSelection::default();
    let reserved = BTreeSet::new();
    assert_eq!(
        selection
            .select(&*pool, &node.view().unwrap(), limit, 1, false, &reserved)
            .unwrap()
            .kernels()
            .len(),
        2
    );

    let shorter = extend(genesis, funding..funding + 3, 1);
    assert_eq!(shorter.height, tall.height - 1);
    assert!(shorter.total_difficulty() > tall.total_difficulty());
    assert_eq!(node.chain.head_header().unwrap().hash(), shorter.hash());
    assert!(node
        .chain
        .verify_coinbase_maturity(&transactions[0].inputs())
        .is_ok());
    assert!(node.chain.verify_tx_lock_height(&transactions[0]).is_err());
    assert!(node.chain.verify_tx_lock_height(&transactions[1]).is_ok());
    assert!(node
        .chain
        .verify_coinbase_maturity(&transactions[1].inputs())
        .is_err());
    assert_eq!(pool.prepare_mineable_transactions(limit).unwrap().len(), 2);

    let tx = selection
        .select(&*pool, &node.view().unwrap(), limit, 1, false, &reserved)
        .unwrap();
    assert_eq!(tx, Transaction::empty());
    let template = prepare_template(node, signer, wallet, tx).unwrap();
    assert_eq!(template.block.header.prev_hash, shorter.hash());
    assert_eq!(pool.entries.len(), 2);
}

fn transaction_selection_uses_the_body_maturity_cutoff_during_a_header_fork(
    node: Node,
    signer: &Signer,
    wallet: &Payments<Offline>,
    pool: &mut TxPool,
) {
    use crate::node::tests::{native_block, native_reward_key};
    use grin_core::{
        core::{FeeFields, KernelFeatures, TransactionBody},
        libtx::{build, tx_fee, ProofBuilder},
        pow,
    };

    let genesis = node.chain.head_header().unwrap();
    let funding = 94_000;
    let (keys, first) = native_reward_key(funding);
    let (_, second) = native_reward_key(funding + 1);
    let owner = crate::wallet::Signer::from_keychain(keys.clone()).unwrap();
    let value = node.profile.subsidy() / 2;
    let left = owner.reward(value, first.clone()).unwrap();
    let right = owner.reward(value, second.clone()).unwrap();
    let mut split = native_block(&node, &genesis, funding + 2);
    split.body = TransactionBody::default()
        .with_output(left.output)
        .with_output(right.output)
        .with_kernel(left.kernel)
        .with_kernel(right.kernel);
    let input = if split.outputs()[1] == left.output {
        first
    } else {
        second
    };
    node.chain.set_txhashset_roots(&mut split).unwrap();
    let view = node.view().unwrap();
    let target = view.target(&view.head).unwrap().difficulty;
    pow::pow_size(
        &mut split.header,
        target,
        global::proofsize(),
        global::min_edge_bits(),
    )
    .unwrap();
    node.chain
        .process_block(split, grin_chain::Options::MINE)
        .unwrap();
    for child in funding + 3..funding + 5 {
        let block = native_block(&node, &node.chain.head_header().unwrap(), child);
        node.chain
            .process_block(block, grin_chain::Options::MINE)
            .unwrap();
    }
    let body_head = node.chain.head_header().unwrap();
    let (_, output) = native_reward_key(funding + 100);
    let fee = tx_fee(1, 1, 1);
    let tx = build::transaction(
        KernelFeatures::Plain {
            fee: FeeFields::new(0, fee).unwrap(),
        },
        &[
            build::coinbase_input(value, input),
            build::output(value - fee, output),
        ],
        &keys,
        &ProofBuilder::new(&keys),
    )
    .unwrap();
    assert!(node.chain.verify_coinbase_maturity(&tx.inputs()).is_ok());
    pool.add_to_pool(
        PoolEntry::new(tx.clone(), TxSource::PushApi),
        None,
        &body_head,
    )
    .unwrap();

    let mut side = genesis;
    for child in funding + 5..funding + 8 {
        let block = native_block(&node, &side, child);
        side = block.header.clone();
        node.chain
            .process_block(block, grin_chain::Options::MINE)
            .unwrap();
    }
    let announced = native_block(&node, &side, funding + 8);
    node.chain
        .process_block_header(&announced.header, grin_chain::Options::MINE)
        .unwrap();
    assert_eq!(node.chain.header_head().unwrap().hash(), announced.hash());
    assert_eq!(node.chain.head_header().unwrap().hash(), body_head.hash());
    assert!(matches!(
        node.chain.verify_coinbase_maturity(&tx.inputs()),
        Err(grin_chain::Error::ImmatureCoinbase)
    ));

    let node = Arc::new(Mutex::new(node));
    let mut selection = TransactionSelection::default();
    let prepared = Template::prepare_unpublished(
        &node,
        signer,
        wallet,
        None,
        |view, limit, reward_count, floor, reserved_commitments| {
            selection.select(
                &*pool,
                view,
                limit,
                reward_count,
                floor,
                reserved_commitments,
            )
        },
    )
    .unwrap()
    .unwrap();
    let template = prepared.finish(&mut node.lock().unwrap()).unwrap();
    assert_eq!(template.block.header.prev_hash, body_head.hash());
    assert!(template.block.kernels().contains(&tx.kernels()[0]));
}
