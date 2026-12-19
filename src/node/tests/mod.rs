use super::*;
use crate::{
    consensus::{Evaluation, Validator},
    mining::Template,
    native::Work,
    storage::StorageLimits,
    wallet::Signer,
};
use grin_core::{
    core::{hash::Hashed, Block, BlockHeader, Transaction, TransactionBody, TxKernel},
    global::{self, ChainTypes},
    libtx::{reward, ProofBuilder},
    pow::{self, Difficulty},
};
use grin_keychain::{ExtKeychain, ExtKeychainPath, Keychain};

mod acquisition_tests;
mod admission_tests;
mod cold_join_tests;
mod fork_choice_tests;
mod pressure_tests;
mod recovery_tests;

pub(crate) use admission_tests::speculative_tip_screening_precedes_peer_work_and_acquisition_pins;

pub(crate) fn synchronized() -> Arc<grin_chain::SyncState> {
    let state = Arc::new(grin_chain::SyncState::new());
    state.reset();
    state
}

pub(crate) fn assert_waiting_index_consistent(node: &Node) {
    node.assert_waiting_index_consistent();
}

pub(crate) fn setup() -> (
    Node,
    Signer,
    crate::wallet::payments::Payments<crate::wallet::payments::tests::Offline>,
    tempfile::TempDir,
) {
    setup_with_difficulty(None)
}

pub(crate) fn setup_with_difficulty(
    difficulty: Option<u64>,
) -> (
    Node,
    Signer,
    crate::wallet::payments::Payments<crate::wallet::payments::tests::Offline>,
    tempfile::TempDir,
) {
    setup_with_limits(
        difficulty,
        StorageLimits {
            heads: 1,
            ..Default::default()
        },
    )
}

pub(crate) fn setup_with_limits(
    difficulty: Option<u64>,
    storage: StorageLimits,
) -> (
    Node,
    Signer,
    crate::wallet::payments::Payments<crate::wallet::payments::tests::Offline>,
    tempfile::TempDir,
) {
    global::set_local_chain_type(ChainTypes::AutomatedTesting);
    let dir = tempfile::tempdir().unwrap();
    let mut genesis = pow::mine_genesis_block().unwrap();
    if let Some(difficulty) = difficulty {
        // Genesis is the trusted native-network parameter. Its difficulty also
        // supplies Grin's padded pre-genesis retarget history.
        genesis.header.pow.total_difficulty = Difficulty::from_num(difficulty);
    }
    let chain = Arc::new(
        Chain::init(
            dir.path().join("grin").to_str().unwrap().to_owned(),
            Arc::new(grin_chain::types::NoopAdapter {}),
            genesis,
            pow::verify_size,
            false,
            None,
        )
        .unwrap(),
    );
    if difficulty.is_some() {
        // Grin's absent-PIBD fallback uses the standard network genesis.
        // Custom trusted test genesis needs its own explicit native head.
        let native_store = chain.store();
        let mut batch = native_store.batch().unwrap();
        batch.save_pibd_head(&chain.genesis().into()).unwrap();
        batch.commit().unwrap();
    }
    let profile = Profile::new(
        crate::native::hash_bytes(chain.genesis().hash()),
        ChainTypes::AutomatedTesting,
        &crate::pool::Pool::alpha(),
    );
    let payments = crate::wallet::payments::Payments::create(
        dir.path(),
        crate::wallet::payments::tests::Offline,
    )
    .unwrap();
    let wallet = payments.signer().unwrap();
    let mut store = Store::open(&dir.path().join("pool"), profile.pool_id, storage).unwrap();
    store.bind_wallet(wallet.account()).unwrap();
    (
        Node::start(chain, profile, store, Limits::default(), synchronized()).unwrap(),
        wallet,
        payments,
        dir,
    )
}

pub(crate) fn prepare_template(
    node: &mut Node,
    wallet: &Signer,
    payments: &crate::wallet::payments::Payments<crate::wallet::payments::tests::Offline>,
    transaction: Transaction,
) -> Result<Template> {
    recover(node);
    crate::mining::WalletPreparation::new(node, wallet.account())?
        .run(wallet, payments)?
        .resume(node)?
        .run(wallet, payments, |_, _, _, _| Ok(transaction.clone()))?
        .finish(node)
}

pub(crate) fn native_block(node: &Node, parent: &BlockHeader, child: u32) -> Block {
    native_block_after(node, parent, child, 60)
}

pub(crate) fn native_block_after(
    node: &Node,
    parent: &BlockHeader,
    child: u32,
    seconds: i64,
) -> Block {
    let (keychain, path) = native_reward_key(child);
    let reward = reward::output(&keychain, &ProofBuilder::new(&keychain), &path, 0, false).unwrap();
    let target = grin_core::consensus::next_difficulty(
        parent.height + 1,
        grin_chain::store::DifficultyIter::from(parent.hash(), node.chain.store()),
    );
    let mut block = Block::new(parent, &[], target.difficulty, reward).unwrap();
    block.header.timestamp = parent.timestamp + chrono::Duration::seconds(seconds);
    block.header.pow.secondary_scaling = target.secondary_scaling;
    node.chain.set_txhashset_roots(&mut block).unwrap();
    pow::pow_size(
        &mut block.header,
        target.difficulty,
        global::proofsize(),
        global::min_edge_bits(),
    )
    .unwrap();
    block
}

pub(crate) fn native_reward_key(child: u32) -> (ExtKeychain, grin_keychain::Identifier) {
    (
        ExtKeychain::from_seed(&[17; 32], false).unwrap(),
        ExtKeychainPath::new(1, child, 0, 0, 0).to_identifier(),
    )
}

pub(crate) fn share(
    node: &mut Node,
    wallet: &Signer,
    payments: &crate::wallet::payments::Payments<crate::wallet::payments::tests::Offline>,
) -> (Id, Template) {
    share_at(node, wallet, payments, None)
}

pub(crate) fn share_at(
    node: &mut Node,
    wallet: &Signer,
    payments: &crate::wallet::payments::Payments<crate::wallet::payments::tests::Offline>,
    timestamp: Option<i64>,
) -> (Id, Template) {
    share_with_transaction(node, wallet, payments, Transaction::empty(), timestamp)
}

pub(crate) fn share_with_transaction(
    node: &mut Node,
    wallet: &Signer,
    payments: &crate::wallet::payments::Payments<crate::wallet::payments::tests::Offline>,
    transaction: Transaction,
    timestamp: Option<i64>,
) -> (Id, Template) {
    let template = template_with_transaction(node, wallet, payments, transaction, timestamp);
    admit_template(node, template)
}

pub(crate) fn losing_share_with_transaction(
    node: &mut Node,
    wallet: &Signer,
    payments: &crate::wallet::payments::Payments<crate::wallet::payments::tests::Offline>,
    transaction: Transaction,
    timestamp: Option<i64>,
) -> (Id, Template) {
    let mut template = template_with_transaction(node, wallet, payments, transaction, timestamp);
    let (id, objects) = mine_losing_template(&mut template);
    admit_mined_template(node, id, objects);
    (id, template)
}

fn template_with_transaction(
    node: &mut Node,
    wallet: &Signer,
    payments: &crate::wallet::payments::Payments<crate::wallet::payments::tests::Offline>,
    transaction: Transaction,
    timestamp: Option<i64>,
) -> Template {
    let mut template = prepare_template(node, wallet, payments, transaction).unwrap();
    if let Some(timestamp) = timestamp {
        rebind_template(node, wallet, &mut template, |template| {
            template.job.timestamp = timestamp;
            template.block.header.timestamp =
                chrono::DateTime::from_timestamp(timestamp, 0).unwrap();
        });
    }
    template
}

pub(crate) fn grind_test_binding(
    binding: &crate::native::Binding,
    other_kernels: &[TxKernel],
) -> (u32, [TxKernel; 2]) {
    let e2 = binding.negative().unwrap();
    let smallest = other_kernels
        .iter()
        .map(Hashed::hash)
        .fold(e2.hash(), std::cmp::min);
    let (nonce, e1) = (0u32..)
        .find_map(|nonce| {
            let kernel = binding.positive(nonce).unwrap();
            (kernel.hash() < smallest).then_some((nonce, kernel))
        })
        .unwrap();
    (nonce, [e1, e2])
}

pub(crate) fn finder_reward(template: &Template) -> (grin_core::core::Output, TxKernel) {
    let key = Key::new(Kind::Finder, template.job.finder_reward);
    let object = template
        .material
        .iter()
        .find(|object| object.key == key)
        .unwrap();
    let reward: Reward = decode(&object.bytes).unwrap();
    crate::native::reward_bytes(&reward.output.0, &reward.kernel.0).unwrap()
}

pub(crate) fn assert_finder_amount(template: &Template, amount: u64) {
    let (output, kernel) = finder_reward(template);
    assert!(crate::native::coupon_amount_valid(&output, &kernel, amount).unwrap());
}

pub(crate) fn sign_test_binding(
    wallet: &Signer,
    job: &Job,
    other_kernels: &[TxKernel],
) -> (Sig, u32, [TxKernel; 2]) {
    let (job_id, signature) = wallet.sign_job(job).unwrap();
    let binding = crate::native::Binding::new(job_id, &signature).unwrap();
    let (nonce, pair) = grind_test_binding(&binding, other_kernels);
    (signature, nonce, pair)
}

pub(crate) fn rebind_template(
    node: &Node,
    wallet: &Signer,
    template: &mut Template,
    change: impl FnOnce(&mut Template),
) {
    let old =
        crate::native::Binding::new(id(&template.job).unwrap(), &template.job_signature).unwrap();
    let old = [
        old.positive(template.bind_nonce).unwrap(),
        old.negative().unwrap(),
    ];
    change(template);
    let mut kernels: Vec<_> = template
        .block
        .kernels()
        .iter()
        .copied()
        .filter(|kernel| !old.contains(kernel))
        .collect();
    let (signature, nonce, binding) = sign_test_binding(wallet, &template.job, &kernels);
    template.job_signature = signature;
    template.bind_nonce = nonce;
    kernels.extend(binding);
    let view = node.view().unwrap();
    let parent = view.anchor(&template.job.anchor).unwrap();
    let peaks = view.parent_peaks(&parent).unwrap();
    kernels.sort_unstable();
    template.block.body = TransactionBody::init(
        template.block.inputs(),
        template.block.outputs(),
        &kernels,
        true,
    )
    .unwrap();
    let (root, size, path) = crate::native::kernel_first_leaf_proof(&peaks, &kernels).unwrap();
    template.block.header.kernel_root = root;
    template.block.header.kernel_mmr_size = size;
    template.binding_path = path;
}

fn mine_template_header(template: &mut Template, target: u64) {
    pow::pow_size(
        &mut template.block.header,
        Difficulty::from_num(target),
        global::proofsize(),
        global::min_edge_bits(),
    )
    .unwrap();
}

pub(crate) fn mine_template(template: &mut Template) -> (Id, Vec<Object>) {
    mine_template_header(template, template.job.difficulty);
    share_objects(template)
}

pub(crate) fn mine_winning_template(template: &mut Template) -> (Id, Vec<Object>) {
    mine_template_header(
        template,
        template.job.difficulty.max(template.native_target()),
    );
    share_objects(template)
}

pub(crate) fn mine_losing_template(template: &mut Template) -> (Id, Vec<Object>) {
    assert!(template.job.difficulty < template.native_target());
    loop {
        mine_template_header(template, template.job.difficulty);
        if !template.meets_native_target(&template.block.header) {
            return share_objects(template);
        }
        template.block.header.pow.nonce += 1;
    }
}

fn admit_template(node: &mut Node, mut template: Template) -> (Id, Template) {
    let (id, objects) = mine_template(&mut template);
    admit_mined_template(node, id, objects);
    (id, template)
}

pub(crate) fn admit_mined_template(node: &mut Node, id: Id, objects: Vec<Object>) {
    let verified = node.prepare_local_stage(objects).unwrap().run().unwrap();
    node.finish_stage(verified).unwrap();
    loop {
        let turn = node.take_local_turn(id).unwrap().unwrap();
        let (turn, outcome) = turn.run();
        match node.finish_turn(turn, outcome).unwrap() {
            EvaluationProgress::Known | EvaluationProgress::Ready(_) => break,
            EvaluationProgress::Pending => {}
            EvaluationProgress::Missing(key) => panic!("missing {key:?}"),
        }
    }
    node.release_critical(id).unwrap();
}

fn share_objects(template: &Template) -> (Id, Vec<Object>) {
    let objects = crate::mining::submission::material(template, &template.block.header).unwrap();
    let id = objects
        .iter()
        .find(|object| object.key.kind == Kind::Core)
        .unwrap()
        .key
        .id;
    (id, objects)
}

fn reorg(node: &Node, parent: &BlockHeader) {
    let fork = native_block(node, parent, 100);
    node.chain
        .process_block(fork.clone(), grin_chain::Options::MINE)
        .unwrap();
    let next = native_block(node, &fork.header, 101);
    node.chain
        .process_block(next, grin_chain::Options::MINE)
        .unwrap();
}

pub(crate) fn recover(node: &mut Node) {
    for _ in 0..200 {
        let Some(recovery) = node.prepare_recovery().unwrap() else {
            return;
        };
        node.finish_recovery(recovery.run()).unwrap();
    }
    panic!("recovery did not finish");
}

fn fetch_missing(source: &Node, target: &mut Node, tip: Id, key: Key) {
    let keys = vec![key];
    let _request = target
        .reserve_download(tip, "127.0.0.1:3417".parse().unwrap(), keys.clone())
        .unwrap()
        .unwrap();
    let objects = keys
        .into_iter()
        .map(|key| Object::new(key, source.store.read(key).unwrap()).unwrap())
        .collect();
    let checked = target.prepare_stage(objects).unwrap().run().unwrap();
    target.finish_stage(checked).unwrap();
}

pub(crate) fn acquire(source: &Node, target: &mut Node, tip: Id) -> Evaluation {
    for _ in 0..1000 {
        let Some(turn) = target.take_turn(tip).unwrap() else {
            recover(target);
            continue;
        };
        let (turn, outcome) = turn.run();
        match target.finish_turn(turn, outcome).unwrap() {
            EvaluationProgress::Known => return target.evaluate_cached(tip).unwrap().0,
            EvaluationProgress::Ready(result) => return *result,
            EvaluationProgress::Pending => {}
            EvaluationProgress::Missing(key) => fetch_missing(source, target, tip, key),
        }
    }
    panic!("acquisition did not finish");
}

fn stage_speculative_tip(source: &Node, target: &mut Node, tip: Id) {
    let key = Key::new(Kind::Core, tip);
    let (_, lease) = target
        .request_missing(tip, "192.0.2.1:3417".parse().unwrap(), key)
        .unwrap()
        .unwrap();
    let core = Object::new(key, source.store.read(key).unwrap()).unwrap();
    let stage = target
        .prepare_download_stage(vec![core], tip, &lease)
        .unwrap();
    assert_eq!(
        target
            .finish_download(stage.run().unwrap(), tip, &lease)
            .unwrap(),
        Some(tip)
    );
}

impl Node {
    pub(crate) fn evaluate_cached(&self, tip: Id) -> Result<(Evaluation, Facts)> {
        let view = self.view()?;
        let mut validator =
            Validator::bounded(&self.store, &view, self.limits.clone(), self.cancel.clone());
        if let Some((anchor, facts)) = &self.warm {
            if *anchor == view.head {
                validator.seed(facts);
            }
        }
        validator.evaluate_with_facts(tip)
    }
}

fn age_acquisition(node: &mut Node, tip: Id, age: u64) -> u64 {
    let earlier = crate::unix_now().saturating_sub(age);
    let deadline = earlier + crate::storage::sharechain::ACQUISITION_LIFETIME;
    node.tasks.get_mut(&tip).unwrap().deadline = deadline;
    deadline
}

pub(crate) fn fill_to_storage_pressure(node: &mut Node, object_limit: u64) {
    fill_to_object_count(node, object_limit * 4 / 5);
    assert!(node.store.under_pressure().unwrap());
}

fn fill_to_object_count(node: &mut Node, target_count: u64) {
    let existing = node
        .store
        .runtime()
        .snapshot()
        .unwrap()
        .object_count()
        .unwrap();
    let epoch = node.view().unwrap().head;
    let filler: Vec<_> = (0..target_count - existing)
        .map(|n| {
            let mut owner = [0; 33];
            owner[..8].copy_from_slice(&n.to_le_bytes());
            Object::content(&Inventory {
                owner,
                epoch: epoch.clone(),
                pages: [[0; 32]; COUPON_LEAVES_PER_ROW],
            })
            .unwrap()
        })
        .collect();
    node.store.stage(&filler).unwrap();
}

/// Metadata-only fixture for the expiry predicate, not fake validation success.
/// Empty closures isolate age/selection/ownership guards; real tip validity and
/// the evaluation-anchor upper bound are exercised by integration tests.
fn expiry_metadata_fixture() -> (Node, tempfile::TempDir, Id, Id, Id) {
    let (mut node, _signer, _payments, dir) = setup();
    let old = node.view().unwrap().head;
    let block = native_block(&node, &node.chain.head_header().unwrap(), 70001);
    node.chain
        .process_block(block, grin_chain::Options::MINE)
        .unwrap();
    let boundary = node.view().unwrap().head;
    for n in 0..2 {
        let block = native_block(&node, &node.chain.head_header().unwrap(), 70002 + n);
        node.chain
            .process_block(block, grin_chain::Options::MINE)
            .unwrap();
    }
    node.ensure_view().unwrap();
    let current = node.view().unwrap().head;
    assert_eq!(node.profile.finance_low(current.height), boundary.height);
    // A plain metadata store has no attached native candidate reconstruction;
    // the Node still uses the real chain for canonical age classification.
    node.store = Store::open(
        &dir.path().join("expiry-metadata"),
        node.profile.pool_id,
        StorageLimits::default(),
    )
    .unwrap();
    let incumbent = [200; 32];
    let expired = [201; 32];
    let equal = [202; 32];
    // Publish synthetic metadata at authentic canonical native anchors.
    for (tip, anchor, choose) in [
        (expired, old, false),
        (equal, boundary, false),
        (incumbent, current, true),
    ] {
        let expected = node.store.fence(&anchor).unwrap();
        node.store
            .promote_replacing(
                &expected,
                &crate::consensus::Evaluation {
                    tip,
                    anchor,
                    primary: BTreeSet::from([tip]),
                    required: BTreeSet::new(),
                },
                choose,
                None,
            )
            .unwrap();
    }
    node.best = Some(incumbent);
    node.validated.extend([incumbent, expired, equal]);
    (node, dir, incumbent, expired, equal)
}

pub(super) fn copy_fixture_material(source: &Node, target: &mut Store, tip: Id) {
    let mut keys = source.evaluate_cached(tip).unwrap().0.required;
    let inventories: Vec<_> = keys
        .iter()
        .filter(|key| key.kind == Kind::Inventory)
        .copied()
        .collect();
    for inventory in inventories {
        let inventory: Inventory = decode(&source.store.read(inventory).unwrap()).unwrap();
        keys.extend(inventory.page_keys());
    }
    let objects: Vec<_> = keys
        .into_iter()
        .map(|key| Object::new(key, source.store.read(key).unwrap()).unwrap())
        .collect();
    // Populate the ordinary untrusted object cache without seeding facts.
    target.stage_checked(&objects).unwrap();
}

pub(crate) fn copy_fixture_history(source: &Node, target: &mut Node, tip: Id) {
    copy_fixture_material(source, &mut target.store, tip);
    acquire(source, target, tip);
    crate::mining::submission::Solutions::new(&target.store)
        .discard_test_intents()
        .unwrap();
}
