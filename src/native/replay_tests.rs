use super::*;
use grin_core::{
    core::{FeeFields, KernelFeatures, Transaction},
    libtx::{build, reward, ProofBuilder},
};
use grin_keychain::{ExtKeychain, ExtKeychainPath, Keychain};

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

pub(super) fn anchor(header: &BlockHeader) -> Anchor {
    Anchor {
        height: header.height,
        hash: hash_bytes(header.hash()),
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
        assert_eq!(
            view.work_anchor(&anchor(parent), |context| context.root(&view))
                .unwrap(),
            child.prev_root,
        );
    }
    assert_eq!(view.anchor(&anchor(&old_tip)).unwrap(), old_tip);
    assert_eq!(view.anchor(&anchor(&issued[0])).unwrap(), issued[0]);
    assert!(matches!(view.anchor(&replacement_anchor), Err(Error::View)));
    assert!(matches!(
        view.work_anchor(&replacement_anchor, |_| Ok(())),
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
        view.work_anchor(&anchor(&old_tip), |_| Ok(())),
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
    let (node, _dir) = crate::node::tests::test_node(None);
    let keys = ExtKeychain::from_seed(&[17; 32], false).unwrap();
    let builder = ProofBuilder::new(&keys);
    let path = |child| ExtKeychainPath::new(1, child, 0, 0, 0).to_identifier();
    let amount = node.profile.subsidy();
    let birth = node.chain.genesis();
    let original = crate::node::tests::native_block(&node, &birth, 777);
    let coinbase = (original.outputs()[0], original.kernels()[0]);
    let commitment = coinbase.0.commitment();
    let issued = original.header.clone();
    node.chain
        .process_block(original, grin_chain::Options::NONE)
        .unwrap();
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
        let header = block.header.clone();
        node.chain
            .process_block(block, grin_chain::Options::NONE)
            .unwrap();
        header
    };
    for _ in 1..global::coinbase_maturity() {
        mine(&[], None);
    }
    let spent = mine(std::slice::from_ref(&spend), None);
    // The recipient spends its first payment, making its old output absent.
    let spent_payment = mine(&[downstream], None);
    let reissued = mine(&[], Some(coinbase));
    for _ in 1..global::coinbase_maturity() {
        mine(&[], None);
    }
    // Reuse exactly the original transaction, including its signature/offset.
    let tip = mine(std::slice::from_ref(&spend), None);
    let view = node.view().unwrap();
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
    let expected: Vec<_> = samples.iter().flat_map(|(_, expected)| *expected).collect();
    assert_eq!(view.unspent_groups(&groups).unwrap(), expected);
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
        vec![false; OUTPUT_LOOKUP_BATCH],
        samples[0].1.to_vec(),
        samples[2].1.to_vec(),
    ]
    .concat();
    assert_eq!(view.unspent_groups(&historical).unwrap(), expected);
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
    assert!(matches!(view.unspent_groups(&groups), Err(Error::View)));
    let new_view = node.view().unwrap();
    let common = anchor(&fork);
    assert_eq!(
        new_view.unspent_groups(&[(&common, &keys)]).unwrap(),
        [true, false, true]
    );

    let displaced = anchor(&tip);
    assert!(matches!(
        new_view.unspent_groups(&[(&common, &keys), (&displaced, &keys)]),
        Err(Error::View)
    ));
    let ahead = Anchor {
        height: new_view.head.height + 1,
        hash: [0; 32],
    };
    assert!(matches!(
        new_view.unspent_groups(&[(&common, &keys), (&ahead, &keys)]),
        Err(Error::NativeUnavailable(_))
    ));
}

impl View<'_> {
    pub fn unspent(&self, a: &Anchor, c: secp::pedersen::Commitment) -> Result<bool> {
        Ok(self.unspent_many(a, &[c])?[0])
    }
}

impl Work {
    pub fn verify(bytes: &[u8], view: &View<'_>) -> Result<Self> {
        let core: Core = decode(bytes).map_err(candidate_data_error)?;
        let work_id = core.work_id();
        Self::verify_core(core, work_id, view)
    }
}
