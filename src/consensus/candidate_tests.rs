use super::*;
use crate::{mining::Template, node::Node, storage::Object, wallet::Signer};

#[test]
fn wrong_native_counts_are_rejected_before_charging_full_validation() {
    use crate::node::tests::{mine_template, prepare_template, setup};
    use grin_core::core::pmmr::{insertion_to_pmmr_index, n_leaves};

    let (mut node, signer, payments, _dir) = setup();
    let mut template =
        prepare_template(&mut node, &signer, &payments, Transaction::empty()).unwrap();
    let size = &mut template.block.header.output_mmr_size;
    *size = insertion_to_pmmr_index(n_leaves(*size) + 1);
    let (tip, objects) = mine_template(&mut template);
    let staged = node.prepare_stage(objects).unwrap().run().unwrap();
    node.finish_stage(staged).unwrap();

    let view = node.view().unwrap();
    let mut validator =
        Validator::bounded(&node.store, &view, node.limits.clone(), node.cancel.clone());
    assert!(matches!(
        validator.full_check(tip),
        Err(Error::CandidateRejected("reward append roots"))
    ));
}

#[test]
fn reconstructed_winner_rejects_a_transaction_offset_mismatch() {
    use crate::node::tests::{
        mine_winning_template, prepare_template, rebind_template, setup_with_difficulty,
    };
    use grin_keychain::BlindingFactor;
    use grin_util::secp::key::ONE_KEY;

    let (mut node, signer, payments, _dir) = setup_with_difficulty(Some(10_240));
    let mut template =
        prepare_template(&mut node, &signer, &payments, Transaction::empty()).unwrap();
    let transaction = Transaction {
        offset: BlindingFactor::from_secret_key(ONE_KEY),
        ..Transaction::empty()
    };
    let object = Object::content(&TxOnly {
        native: Blob(native::native_bytes(&transaction).unwrap()),
    })
    .unwrap();
    rebind_template(&node, &signer, &mut template, |template| {
        template
            .material
            .retain(|object| object.key.kind != Kind::Transaction);
        template.job.transaction_only = object.key.id;
        template.material.push(object);
    });
    let (tip, objects) = mine_winning_template(&mut template);
    let staged = node.prepare_stage(objects).unwrap().run().unwrap();
    node.finish_stage(staged).unwrap();

    let view = node.view().unwrap();
    let mut validator =
        Validator::bounded(&node.store, &view, node.limits.clone(), node.cancel.clone());
    assert!(matches!(
        validator.full_check(tip),
        Err(Error::CandidateRejected("transaction offset"))
    ));
}

#[test]
fn losing_share_rejects_inflated_finder_fees_without_matching_hidden_kernels() {
    use crate::node::tests::{
        mine_losing_template, native_reward_key, prepare_template, setup_with_difficulty,
    };
    use grin_core::core::Transaction;

    let (mut node, signer, payments, _dir) = setup_with_difficulty(Some(10_240));
    let mut template =
        prepare_template(&mut node, &signer, &payments, Transaction::empty()).unwrap();
    let original_proof: RewardAppend = decode(
        &template
            .material
            .iter()
            .find(|object| object.key.kind == Kind::RewardAppend)
            .unwrap()
            .bytes,
    )
    .unwrap();
    let bitmap = Hash::from_vec(&original_proof.bitmap_root);
    let (_, key) = native_reward_key(96_500);
    let inflated_value = node.profile.subsidy() + 1_000;
    let inflated = signer.reward(inflated_value, key).unwrap();
    let finder_obj = Object::content(&Reward {
        output: Blob(native::native_bytes(&inflated.output).unwrap()),
        kernel: Blob(native::native_bytes(&inflated.kernel).unwrap()),
    })
    .unwrap();
    let view = node.view().unwrap();
    let parent = view.anchor(&template.job.anchor).unwrap();
    let peaks = view.parent_peaks(&parent).unwrap();
    let proof = RewardAppend::from_parts(
        &parent,
        &[inflated.output],
        &[inflated.output],
        &[],
        bitmap,
    )
    .unwrap();
    let proof_obj = Object::content(&proof).unwrap();

    template.material.retain(|object| {
        !matches!(object.key.kind, Kind::Finder | Kind::RewardAppend)
    });
    template.job.finder_reward = finder_obj.key.id;
    template.job.reward_append = proof_obj.key.id;
    template.material.push(finder_obj);
    template.material.push(proof_obj);
    bind_losing_header(
        &signer,
        &mut template,
        &proof,
        (&parent, &peaks),
        &[inflated.output],
        inflated.kernel,
        &[],
    );

    let (tip, objects) = mine_losing_template(&mut template);
    let staged = node.prepare_stage(objects).unwrap().run().unwrap();
    node.finish_stage(staged).unwrap();

    let view = node.view().unwrap();
    let mut validator =
        Validator::bounded(&node.store, &view, node.limits.clone(), node.cancel.clone());
    assert!(matches!(
        validator.full_check(tip),
        Err(Error::CandidateRejected("finder reward"))
    ));
}

#[test]
fn losing_share_rejects_a_revealed_kernel_locked_past_its_height() {
    use crate::node::tests::{prepare_template, setup_with_difficulty};
    use grin_core::core::{FeeFields, KernelFeatures};
    use grin_util::secp::key::ONE_KEY;

    let (mut node, signer, payments, _dir) = setup_with_difficulty(Some(10_240));
    let mut template =
        prepare_template(&mut node, &signer, &payments, Transaction::empty()).unwrap();
    let hidden = crate::wallet::kernel(
        ONE_KEY,
        KernelFeatures::HeightLocked {
            fee: FeeFields::zero(),
            lock_height: template.block.header.height + 1,
        },
    )
    .unwrap();
    let tip = stage_losing_share_with_hidden_kernel(&mut node, &signer, &mut template, hidden);

    let view = node.view().unwrap();
    let mut validator =
        Validator::bounded(&node.store, &view, node.limits.clone(), node.cancel.clone());
    assert!(matches!(
        validator.full_check(tip),
        Err(Error::CandidateRejected("kernel lock height"))
    ));
}

fn stage_losing_share_with_hidden_kernel(
    node: &mut Node,
    signer: &Signer,
    template: &mut Template,
    hidden: TxKernel,
) -> Id {
    use crate::node::tests::mine_losing_template;

    let view = node.view().unwrap();
    let parent = view.anchor(&template.job.anchor).unwrap();
    let peaks = view.parent_peaks(&parent).unwrap();
    let old_append = template
        .material
        .iter_mut()
        .find(|object| object.key.kind == Kind::RewardAppend)
        .unwrap();
    let previous: RewardAppend = decode(&old_append.bytes).unwrap();
    let outputs = template.block.outputs().to_vec();
    let proof = RewardAppend::from_parts(
        &parent,
        &outputs,
        &outputs,
        &[hidden],
        Hash::from_vec(&previous.bitmap_root),
    )
    .unwrap();
    *old_append = Object::content(&proof).unwrap();
    template.job.reward_append = old_append.key.id;
    let reward: Reward = decode(
        &template
            .material
            .iter()
            .find(|obj| obj.key.kind == Kind::Finder)
            .unwrap()
            .bytes,
    )
    .unwrap();
    let finder = native::parse(&reward.kernel.0).unwrap();
    bind_losing_header(
        signer,
        template,
        &proof,
        (&parent, &peaks),
        &outputs,
        finder,
        &[hidden],
    );
    let (tip, objects) = mine_losing_template(template);
    let staged = node.prepare_stage(objects).unwrap().run().unwrap();
    node.finish_stage(staged).unwrap();
    tip
}

fn bind_losing_header(
    signer: &Signer,
    template: &mut Template,
    proof: &RewardAppend,
    (parent, peaks): (&BlockHeader, &native::ParentPeaks),
    outputs: &[Output],
    finder: TxKernel,
    hidden: &[TxKernel],
) {
    let mut kernels = [hidden, &[finder]].concat();
    let (signature, nonce, binding) =
        crate::node::tests::sign_test_binding(signer, &template.job, &kernels);
    template.job_signature = signature;
    template.bind_nonce = nonce;
    kernels.extend(binding);
    kernels.sort_unstable();
    let header = &mut template.block.header;
    let (_, size, path) = native::kernel_first_leaf_proof(peaks, &kernels).unwrap();
    header.kernel_mmr_size = size;
    template.binding_path = path;
    proof.apply_roots_for_test(
        parent,
        peaks,
        header,
        outputs,
        &[binding[0], binding[1], finder],
    );
}

#[test]
fn losing_share_checks_nrd_against_its_native_parent() {
    use crate::native::candidate_tests::{
        mine_kernel_test_block, nrd_features, transfer_with_shared_excess, NrdEnabled,
    };
    use crate::node::tests::{prepare_template, setup_with_difficulty};
    use grin_core::core::{FeeFields, KernelFeatures, NRDRelativeHeight};
    use grin_util::secp::key::ONE_KEY;

    let _nrd = NrdEnabled::new();
    let (mut node, signer, payments, _dir) = setup_with_difficulty(Some(10_240));
    let first_key = 96_600;
    let mut parent = node.chain.head_header().unwrap();
    for key in first_key..first_key + 8 {
        parent = mine_kernel_test_block(&node, &parent, key, &[]);
    }
    let tx = transfer_with_shared_excess(first_key, nrd_features(2));
    mine_kernel_test_block(&node, &parent, first_key + 8, &[tx]);

    for relative_height in [1, 2] {
        let mut template =
            prepare_template(&mut node, &signer, &payments, Transaction::empty()).unwrap();
        let hidden = crate::wallet::kernel(
            ONE_KEY,
            KernelFeatures::NoRecentDuplicate {
                fee: FeeFields::zero(),
                relative_height: NRDRelativeHeight::new(relative_height).unwrap(),
            },
        )
        .unwrap();
        let tip = stage_losing_share_with_hidden_kernel(&mut node, &signer, &mut template, hidden);
        let view = node.view().unwrap();
        let mut validator =
            Validator::bounded(&node.store, &view, node.limits.clone(), node.cancel.clone());
        if relative_height == 1 {
            assert!(matches!(validator.full_check(tip), Ok(None)));
        } else {
            assert!(matches!(
                validator.full_check(tip),
                Err(Error::CandidateRejected("NRD kernel"))
            ));
        }
    }
}

#[test]
fn mined_template_preserves_grin_kernels_with_shared_excess() {
    use crate::node::tests::{
        mine_winning_template, native_block, native_reward_key, prepare_template, setup,
    };
    use grin_core::{
        core::{transaction::aggregate, FeeFields, KernelFeatures, Weighting},
        libtx::{build, tx_fee, ProofBuilder},
    };
    use grin_keychain::BlindingFactor;
    use grin_util::secp::key::ONE_KEY;

    let (mut node, signer, payments, _dir) = setup();
    let funding = 96_000;
    for child in funding..funding + 5 {
        let block = native_block(&node, &node.chain.head_header().unwrap(), child);
        node.chain
            .process_block(block, grin_chain::Options::MINE)
            .unwrap();
    }
    let subsidy = node.profile.subsidy();
    let spend = |index| {
        let (keys, input) = native_reward_key(funding + index);
        let (_, output) = native_reward_key(funding + 10 + index);
        let builder = ProofBuilder::new(&keys);
        let fee = tx_fee(1, 1, 1) + u64::from(index);
        let kernel = crate::wallet::kernel(
            ONE_KEY,
            KernelFeatures::Plain {
                fee: FeeFields::new(0, fee).unwrap(),
            },
        )
        .unwrap();
        let transfer = [
            build::coinbase_input(subsidy, input),
            build::output(subsidy - fee, output),
        ];
        build::transaction_with_kernel(
            &transfer,
            kernel,
            BlindingFactor::from_secret_key(ONE_KEY),
            &keys,
            &builder,
        )
        .unwrap()
    };
    let tx = aggregate(&[spend(0), spend(1)]).unwrap();
    tx.validate(Weighting::AsTransaction).unwrap();
    let kernels: [TxKernel; 2] = tx.kernels().try_into().unwrap();
    assert_eq!(kernels[0].excess, kernels[1].excess);
    assert_ne!(kernels[0], kernels[1]);
    let mut template = prepare_template(&mut node, &signer, &payments, tx).unwrap();
    let (tip, objects) = mine_winning_template(&mut template);
    let staged = node.prepare_stage(objects).unwrap().run().unwrap();
    node.finish_stage(staged).unwrap();
    let view = node.view().unwrap();
    let mut validator =
        Validator::bounded(&node.store, &view, node.limits.clone(), node.cancel.clone());
    let reconstructed = validator.full_check(tip).unwrap().expect("native winner");
    assert!(kernels
        .iter()
        .all(|kernel| reconstructed.kernels().contains(kernel)));
    assert_eq!(
        native::native_bytes(&reconstructed).unwrap(),
        native::native_bytes(&template.block).unwrap()
    );
}

#[test]
fn binding_rejects_noncanonical_evidence_and_low_finder_kernels() {
    use crate::node::tests::{mine_template, native_reward_key, prepare_template, setup};
    use grin_core::{
        core::KernelFeatures,
        libtx::{reward, ProofBuilder},
    };
    use grin_keychain::{Keychain, SwitchCommitmentType};

    let (mut node, signer, payments, _dir) = setup();
    let mut template =
        prepare_template(&mut node, &signer, &payments, Transaction::empty()).unwrap();
    let (_, objects) = mine_template(&mut template);
    let core: Core = decode(
        &objects
            .iter()
            .find(|obj| obj.key.kind == Kind::Core)
            .unwrap()
            .bytes,
    )
    .unwrap();
    let view = node.view().unwrap();
    let mut work = Work::verify(&encode(&core).unwrap(), &view).unwrap();
    let verify = |core: &Core| Work::verify(&encode(core).unwrap(), &view);
    let mut changed = core.clone();
    changed.binding_path.0.push([0; 32]);
    assert!(matches!(
        verify(&changed),
        Err(Error::CandidateRejected("binding proof length"))
    ));
    let mut changed = core.clone();
    changed.bind_nonce ^= 1;
    assert!(matches!(
        verify(&changed),
        Err(Error::CandidateRejected("binding proof root"))
    ));
    let (keys, path) = native_reward_key(96_900);
    let (output, _) = reward::output(&keys, &ProofBuilder::new(&keys), &path, 0, false).unwrap();
    let value = node.profile.subsidy();
    let secret = keys
        .derive_key(value, &path, SwitchCommitmentType::Regular)
        .unwrap();
    let kernel = loop {
        let kernel = crate::wallet::kernel(secret.clone(), KernelFeatures::Coinbase).unwrap();
        if !native::kernel_passes_floor(&kernel) {
            break kernel;
        }
    };
    kernel.verify().unwrap();
    let reward = Object::content(&Reward {
        output: Blob(native::native_bytes(&output).unwrap()),
        kernel: Blob(native::native_bytes(&kernel).unwrap()),
    })
    .unwrap();
    work.job.finder_reward = reward.key.id;
    drop(view);
    let staged = node.prepare_stage(vec![reward]).unwrap().run().unwrap();
    node.finish_stage(staged).unwrap();
    let view = node.view().unwrap();
    let mut validator =
        Validator::bounded(&node.store, &view, node.limits.clone(), node.cancel.clone());
    assert!(matches!(
        validator.load_finder(&work),
        Err(Error::CandidateRejected("finder kernel floor"))
    ));
}

#[test]
fn root_uncle_siblings_share_a_native_anchor() {
    use crate::node::tests::{prepare_template, setup};

    let (mut node, signer, payments, _dir) = setup();
    let mut primary = prepare_template(&mut node, &signer, &payments, Transaction::empty())
        .unwrap()
        .job;
    assert_eq!(primary.parent, Parent::Root);
    let mut uncle = primary.clone();
    let including_height = primary.anchor.height + 1;

    assert!(primary.matches_uncle(&uncle, including_height));
    uncle.anchor.hash[0] ^= 1;
    assert!(!primary.matches_uncle(&uncle, including_height));
    uncle.anchor.hash = primary.anchor.hash;
    uncle.anchor.height += 1;
    assert!(!primary.matches_uncle(&uncle, including_height));

    uncle.anchor.hash[0] ^= 1;
    uncle.parent = Parent::Receipt([1; 32]);
    assert!(!primary.matches_uncle(&uncle, including_height));
    primary.parent = uncle.parent.clone();
    assert!(primary.matches_uncle(&uncle, including_height));
    assert!(!primary.matches_uncle(&uncle, including_height - 1));
}
