use super::*;
use grin_core::{
    core::pmmr::{insertion_to_pmmr_index, ReadablePMMR},
    core::{FeeFields, KernelFeatures, Transaction},
    libtx::{build, reward, ProofBuilder},
};
use grin_keychain::{ExtKeychain, ExtKeychainPath, Keychain};
use std::collections::BTreeMap;

#[test]
fn native_parse_requires_the_exact_grin_encoding() {
    type Proof = secp::pedersen::RangeProof;
    let proof = Proof {
        plen: secp::constants::MAX_PROOF_SIZE,
        proof: [1; secp::constants::MAX_PROOF_SIZE],
    };
    let mut canonical = native_bytes(&proof).unwrap();
    assert_eq!(parse::<Proof>(&canonical).unwrap().proof, proof.proof);

    // Grin consumes a short proof and expands it on serialization.
    let mut short = 1u64.to_be_bytes().to_vec();
    short.push(1);
    assert!(matches!(
        parse::<Proof>(&short),
        Err(Error::Invalid("noncanonical native bytes"))
    ));

    canonical.push(0);
    assert!(matches!(
        parse::<Proof>(&canonical),
        Err(Error::Invalid("noncanonical native bytes"))
    ));
}

pub(super) fn coinbase_kernel_positions(
    chain: &Chain,
    header: &BlockHeader,
) -> BTreeMap<Point, u64> {
    let handle = chain.txhashset();
    let tree = handle.read();
    let pmmr = tree.kernel_pmmr_at(header);
    let mut positions = BTreeMap::new();
    for index in 0..header.kernel_mmr_count() {
        let position = insertion_to_pmmr_index(index);
        let kernel = pmmr.get_data(position).expect("non-prunable kernel leaf");
        if kernel.is_coinbase() {
            positions.entry(kernel.excess.0).or_insert(position);
        }
    }
    positions
}

pub(super) fn anchor(header: &BlockHeader) -> Anchor {
    Anchor {
        height: header.height,
        hash: hash_bytes(header.hash()),
    }
}

#[test]
fn sparse_and_dense_output_queries_apply_the_same_block_delta() {
    let mut changes: Vec<_> = (1..=128).map(|n| ([n; 33], false)).collect();
    changes.extend([([1; 33], true), ([129; 33], true)]);
    changes.sort_unstable();
    let delta = OutputDelta {
        hash: Hash::default(),
        parent: Hash::default(),
        changes: changes.into_boxed_slice(),
    };
    let mut sparse = HashMap::from([
        ([0; 33], true),
        ([1; 33], false),
        ([2; 33], true),
        ([129; 33], false),
    ]);
    let mut dense: HashMap<_, _> = (1..=128).map(|n| ([n; 33], true)).collect();
    dense.extend(sparse.clone());
    delta.rewind(&mut sparse);
    delta.rewind(&mut dense);

    assert_eq!(
        sparse,
        HashMap::from([
            ([0; 33], true),
            ([1; 33], true),
            ([2; 33], false),
            ([129; 33], true),
        ])
    );
    assert!(sparse.iter().all(|(key, value)| dense[key] == *value));
    assert!(!dense[&[128; 33]]);
}

#[test]
fn native_difficulty_only_pads_history_that_reaches_genesis() {
    global::set_local_chain_type(global::ChainTypes::AutomatedTesting);
    let history = || {
        (1..=100).rev().map(|index| {
            consensus::HeaderDifficultyInfo::from_ts_diff(index * 60, pow::Difficulty::unit())
        })
    };
    for (height, needed) in [(1, 1), (5, 5), (12, 2)] {
        assert!(matches!(
            native_difficulty(height, history().take(needed - 1)),
            Err(Error::NativeUnavailable(_))
        ));
        assert_eq!(
            native_difficulty(height, history().take(needed)).unwrap(),
            consensus::next_difficulty(height, history().take(needed)),
        );
    }
}

#[test]
fn pinned_body_anchors_and_roots_survive_header_only_forks() {
    let (node, _, _, _dir) = crate::node::tests::setup();
    let mut issued = Vec::new();
    for child in 1..=4 {
        let parent = node.chain.head_header().unwrap();
        let block = crate::node::tests::native_block(&node, &parent, 70_000 + child);
        issued.push(block.header.clone());
        node.chain
            .process_block(block, grin_chain::Options::MINE)
            .unwrap();
    }
    let chain = &node.chain;
    let initial_tip = chain.head_header().unwrap();
    let extension = crate::node::tests::native_block(&node, &initial_tip, 70_005);
    let old_tip = extension.header.clone();
    chain
        .process_block(extension.clone(), grin_chain::Options::MINE)
        .unwrap();
    let next = crate::node::tests::native_block(&node, &old_tip, 70_006);
    let side = crate::node::tests::native_block(&node, &initial_tip, 70_100);
    let replacement_anchor = anchor(&side.header);
    chain
        .process_block(side.clone(), grin_chain::Options::MINE)
        .unwrap();
    assert_eq!(chain.head_header().unwrap(), old_tip);
    let side_child = crate::node::tests::native_block(&node, &side.header, 70_101);
    chain
        .process_block_header(&side_child.header, grin_chain::Options::MINE)
        .unwrap();
    assert_eq!(chain.header_head().unwrap().hash(), side_child.hash());
    assert_eq!(chain.head_header().unwrap(), old_tip);
    let view = node.view().unwrap();
    view.candidate(&extension).unwrap();
    view.candidate(&next).unwrap();
    assert_eq!(chain.header_head().unwrap().hash(), side_child.hash());
    assert_eq!(chain.head_header().unwrap(), old_tip);
    for parent in [&issued[0], &initial_tip, &old_tip] {
        assert_eq!(
            view.target(&anchor(parent)).unwrap(),
            consensus::next_difficulty(
                parent.height + 1,
                grin_chain::store::DifficultyIter::from(parent.hash(), chain.store())
            ),
        );
        let mut child = BlockHeader {
            prev_hash: parent.hash(),
            ..Default::default()
        };
        chain.set_prev_root_only(&mut child).unwrap();
        let first = view.work_anchor(&anchor(parent)).unwrap();
        assert_eq!(first.root(&view).unwrap(), child.prev_root);
        let again = view.work_anchor(&anchor(parent)).unwrap();
        assert!(Arc::ptr_eq(&first, &again));
        assert_eq!(again.root.get(), Some(&child.prev_root));
    }
    assert_eq!(view.anchor(&anchor(&old_tip)).unwrap(), old_tip);
    assert_eq!(view.anchor(&anchor(&issued[0])).unwrap(), issued[0]);
    assert!(matches!(view.anchor(&replacement_anchor), Err(Error::View)));
    assert!(matches!(
        view.work_anchor(&replacement_anchor),
        Err(Error::View)
    ));
    chain
        .process_block(side_child, grin_chain::Options::MINE)
        .unwrap();
    assert!(matches!(
        view.anchor(&anchor(&old_tip)),
        Err(Error::NativeUnavailable(_))
    ));
    assert!(matches!(
        view.work_anchor(&anchor(&old_tip)),
        Err(Error::NativeUnavailable(_))
    ));
    let view = node.view().unwrap();
    assert_eq!(view.anchor(&replacement_anchor).unwrap(), side.header);
    assert!(matches!(view.anchor(&anchor(&old_tip)), Err(Error::View)));
}

// The same native semantics apply to a preconstructed pool coupon. Reissuing
// its spent commitment revives an old spend; no new owner signature is needed.
#[test]
fn reissued_coinbase_can_be_spent_again_by_replaying_its_old_transaction() {
    let (node, _, _, _dir) = crate::node::tests::setup();
    let keys = ExtKeychain::from_seed(&[17; 32], false).unwrap();
    let builder = ProofBuilder::new(&keys);
    let path = |child| ExtKeychainPath::new(1, child, 0, 0, 0).to_identifier();
    let amount = node.profile.subsidy();
    let original = crate::node::tests::native_block(&node, &node.chain.genesis(), 777);
    let coinbase = (original.outputs()[0], original.kernels()[0]);
    let commitment = coinbase.0.commitment();
    let excess = coinbase.1.excess.0;
    let birth = node.chain.genesis();
    node.chain
        .process_block(original, grin_chain::Options::NONE)
        .unwrap();
    let issued = node.chain.head_header().unwrap();
    let issued_position = coinbase_kernel_positions(&node.chain, &issued)[&excess];
    assert!(issued_position >= birth.kernel_mmr_size);
    assert!(issued_position < issued.kernel_mmr_size);
    let spend = build::transaction(
        KernelFeatures::Plain {
            fee: FeeFields::new(0, 1).unwrap(),
        },
        &[
            build::coinbase_input(amount, path(777)),
            build::output(amount - 1, path(888)),
        ],
        &keys,
        &builder,
    )
    .unwrap();
    let downstream = build::transaction(
        KernelFeatures::Plain {
            fee: FeeFields::new(0, 1).unwrap(),
        },
        &[
            build::input(amount - 1, path(888)),
            build::output(amount - 2, path(999)),
        ],
        &keys,
        &builder,
    )
    .unwrap();
    let mine = |transactions: &[Transaction], reused: Option<(Output, TxKernel)>| {
        let parent = node.chain.head_header().unwrap();
        let target = consensus::next_difficulty(
            parent.height + 1,
            grin_chain::store::DifficultyIter::from(parent.hash(), node.chain.store()),
        );
        let fees = transactions.iter().map(Transaction::fee).sum();
        let coinbase = reused.unwrap_or_else(|| {
            reward::output(
                &keys,
                &builder,
                &path(10_000 + parent.height as u32),
                fees,
                false,
            )
            .unwrap()
        });
        let mut block = Block::new(&parent, transactions, target.difficulty, coinbase).unwrap();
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
        node.chain
            .process_block(block, grin_chain::Options::NONE)
            .unwrap();
    };
    while node.chain.head_header().unwrap().height < global::coinbase_maturity() {
        mine(&[], None);
    }
    mine(std::slice::from_ref(&spend), None);
    let spent = node.chain.head_header().unwrap();
    let view = node.view().unwrap();
    assert!(!view.unspent(&view.head, commitment).unwrap());
    assert_eq!(
        coinbase_kernel_positions(&node.chain, &node.chain.head_header().unwrap())[&excess],
        issued_position
    );
    assert!(!coinbase_kernel_positions(&node.chain, &birth).contains_key(&excess));
    assert!(view
        .unspent(&view.head, spend.outputs()[0].commitment())
        .unwrap());
    drop(view);
    // The recipient spends its first payment, making its old output absent.
    mine(&[downstream], None);
    let spent_payment = node.chain.head_header().unwrap();
    mine(&[], Some(coinbase));
    assert_eq!(
        coinbase_kernel_positions(&node.chain, &node.chain.head_header().unwrap())[&excess],
        issued_position
    );
    let reissued = node.chain.head_header().unwrap();
    let view = node.view().unwrap();
    assert!(view.unspent(&view.head, commitment).unwrap());
    assert!(!view
        .unspent(&view.head, spend.outputs()[0].commitment())
        .unwrap());
    drop(view);
    while node.chain.head_header().unwrap().height + 1
        < reissued.height + global::coinbase_maturity()
    {
        mine(&[], None);
    }
    // Reuse exactly the original transaction, including its signature/offset.
    mine(std::slice::from_ref(&spend), None);
    let view = node.view().unwrap();
    assert!(!view.unspent(&view.head, commitment).unwrap());
    assert!(view
        .unspent(&view.head, spend.outputs()[0].commitment())
        .unwrap());
    let tip = node.chain.head_header().unwrap();
    let payment = spend.outputs()[0].commitment();
    let samples = [
        (anchor(&spent), [false, true, false]),
        (anchor(&birth), [false, false, false]),
        (anchor(&reissued), [true, false, true]),
        (anchor(&spent_payment), [false, false, false]),
        (anchor(&tip), [false, true, false]),
        (anchor(&issued), [true, false, true]),
    ];
    let keys = [commitment, payment, commitment];
    let groups: Vec<_> = samples
        .iter()
        .map(|(anchor, _)| (anchor, keys.as_slice()))
        .collect();
    let mut history = OutputHistory::default();
    let expected: Vec<_> = samples.iter().flat_map(|(_, expected)| *expected).collect();
    for _ in 0..2 {
        assert_eq!(
            view.unspent_groups(&groups, &mut history).unwrap(),
            expected
        );
        assert_eq!(history.current_reads, 2);
    }
    for (anchor, expected) in &samples {
        assert_eq!(view.unspent_many(anchor, &keys).unwrap(), *expected);
        assert_eq!(
            view.rewind_unspent_for_test(anchor, &keys).unwrap(),
            *expected
        );
    }
    let mut many_keys: Vec<_> = (0..OUTPUT_LOOKUP_BATCH as u16)
        .map(|index| {
            let mut bytes = [0; 33];
            bytes[1..3].copy_from_slice(&index.to_be_bytes());
            secp::pedersen::Commitment(bytes)
        })
        .collect();
    many_keys.extend(keys);
    let historical = [
        (&samples[0].0, many_keys.as_slice()),
        (&samples[2].0, &keys),
    ];
    let expected = [
        view.rewind_unspent_for_test(historical[0].0, historical[0].1)
            .unwrap(),
        samples[2].1.to_vec(),
    ]
    .concat();
    let original = history.blocks.clone();
    assert_eq!(
        view.unspent_groups(&historical, &mut history).unwrap(),
        expected
    );
    assert!(history.blocks.ptr_eq(&original));
    assert_eq!(history.blocks[&tip.height].hash, tip.hash());

    let orphaned = node
        .chain
        .get_block(&tip.hash())
        .unwrap()
        .kernels()
        .iter()
        .find(|kernel| kernel.is_coinbase())
        .unwrap()
        .excess
        .0;
    assert!(coinbase_kernel_positions(&node.chain, &tip).contains_key(&orphaned));
    let fork = view.chain.get_block_header(&tip.prev_hash).unwrap();
    let side = crate::node::tests::native_block(&node, &fork, 60_001);
    node.chain
        .process_block(side.clone(), grin_chain::Options::MINE)
        .unwrap();
    let next = crate::node::tests::native_block(&node, &side.header, 60_002);
    node.chain
        .process_block(next.clone(), grin_chain::Options::MINE)
        .unwrap();
    assert_eq!(node.chain.head_header().unwrap(), next.header);
    assert!(matches!(
        view.unspent_groups(&groups, &mut history),
        Err(Error::View)
    ));
    let new_view = node.view().unwrap();
    let common = anchor(&fork);
    let reads = history.current_reads;
    assert_eq!(
        new_view
            .unspent_groups(&[(&common, &keys)], &mut history)
            .unwrap(),
        [true, false, true]
    );
    assert_eq!(history.current_reads, reads + 2);
    assert_eq!(history.blocks[&tip.height].hash, side.hash());

    let displaced = anchor(&tip);
    assert!(matches!(
        new_view.unspent_groups(&[(&common, &keys), (&displaced, &keys)], &mut history),
        Err(Error::View)
    ));
    let ahead = Anchor {
        height: new_view.head.height + 1,
        hash: [0; 32],
    };
    assert!(matches!(
        new_view.unspent_groups(&[(&common, &keys), (&ahead, &keys)], &mut history),
        Err(Error::NativeUnavailable(_))
    ));
    let positions = coinbase_kernel_positions(&node.chain, &next.header);
    assert_eq!(positions[&excess], issued_position);
    assert!(!positions.contains_key(&orphaned));
    assert!(positions.contains_key(&side.kernels()[0].excess.0));
}
