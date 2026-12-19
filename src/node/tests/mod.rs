use super::*;
use super::{
    acquisition::Turn,
    staging::Stage,
};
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

pub(crate) fn synchronized() -> Arc<grin_chain::SyncState> {
    let state = Arc::new(grin_chain::SyncState::new());
    state.reset();
    state
}

fn default_genesis() -> &'static Block {
    static GENESIS: std::sync::OnceLock<Block> = std::sync::OnceLock::new();
    GENESIS.get_or_init(|| pow::mine_genesis_block().unwrap())
}

pub(crate) fn test_chain(
    difficulty: Option<u64>,
) -> (Arc<Chain>, Profile, tempfile::TempDir) {
    global::set_local_chain_type(ChainTypes::AutomatedTesting);
    let dir = tempfile::tempdir().unwrap();
    let mut genesis = default_genesis().clone();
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
    (chain, profile, dir)
}

pub(crate) fn test_node_with_limits(
    difficulty: Option<u64>,
    storage: StorageLimits,
) -> (Node, tempfile::TempDir) {
    let (chain, profile, dir) = test_chain(difficulty);
    let store = Store::open(&dir.path().join("pool"), profile.pool_id, storage).unwrap();
    let node = Node::start(chain, profile, store, Limits::default(), synchronized()).unwrap();
    (node, dir)
}

pub(crate) fn test_node(difficulty: Option<u64>) -> (Node, tempfile::TempDir) {
    test_node_with_limits(difficulty, StorageLimits::default())
}

pub(crate) fn peer_node(
    chain: Arc<Chain>,
    profile: Profile,
    limits: Limits,
    dir_path: &std::path::Path,
) -> Node {
    let store = Store::open(dir_path, profile.pool_id, StorageLimits::default()).unwrap();
    Node::start(chain, profile, store, limits, synchronized()).unwrap()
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
    let (mut node, dir) = test_node_with_limits(difficulty, storage);
    let payments = crate::wallet::payments::Payments::create(
        dir.path(),
        crate::wallet::payments::tests::Offline,
    )
    .unwrap();
    let wallet = payments.signer().unwrap();
    node.store.bind_wallet(wallet.account()).unwrap();
    node.publish_snapshot().unwrap();
    (node, wallet, payments, dir)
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

pub(crate) fn chain_block(chain: &Chain, parent: &BlockHeader, child: u32) -> Block {
    chain_block_after(chain, parent, child, 60)
}

fn chain_block_after(chain: &Chain, parent: &BlockHeader, child: u32, seconds: i64) -> Block {
    let (keychain, path) = native_reward_key(child);
    let reward = reward::output(&keychain, &ProofBuilder::new(&keychain), &path, 0, false).unwrap();
    let target = grin_core::consensus::next_difficulty(
        parent.height + 1,
        grin_chain::store::DifficultyIter::from(parent.hash(), chain.store()),
    );
    let mut block = Block::new(parent, &[], target.difficulty, reward).unwrap();
    block.header.timestamp = parent.timestamp + chrono::Duration::seconds(seconds);
    block.header.pow.secondary_scaling = target.secondary_scaling;
    chain.set_txhashset_roots(&mut block).unwrap();
    pow::pow_size(
        &mut block.header,
        target.difficulty,
        global::proofsize(),
        global::min_edge_bits(),
    )
    .unwrap();
    block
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
    chain_block_after(&node.chain, parent, child, seconds)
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

impl Node {
    pub(crate) fn compare_verified_branches(
        &self,
        native_height: u64,
        left: Id,
        left_facts: &Facts,
        right: Id,
        right_facts: &Facts,
    ) -> Result<ForkComparison> {
        compare_fork_scores(
            &self.profile,
            native_height,
            left,
            left_facts,
            right,
            right_facts,
        )
    }

    pub(crate) fn prepare_stage(&self, objects: Vec<Object>) -> Result<Stage> {
        self.prepare_peer_stage(objects, false, PeerTipPriority::Ordinary)
    }

    pub(crate) fn take_turn(&mut self, tip: Id) -> Result<Option<Turn>> {
        self.take_turn_inner(tip, false, None)
    }

    pub(crate) fn active_acquisition_pins(&self) -> Vec<Id> {
        self.store.pins().tips()
    }

    pub(crate) fn expire_acquisition_for_test(&mut self, tip: Id) {
        if let Some(task) = self.tasks.get_mut(&tip) {
            task.deadline = 0;
        }
    }

    pub(crate) fn waiting_for(&mut self, tip: Id) -> Result<Option<Key>> {
        self.release_abandoned();
        if self.has_pending_native_winner(tip) {
            return Ok(None);
        }
        self.ensure_view()?;
        self.waiting_dependency(tip)
    }
}

pub(crate) fn compare_fork_scores(
    profile: &Profile,
    native_height: u64,
    left: Id,
    left_facts: &Facts,
    right: Id,
    right_facts: &Facts,
) -> Result<ForkComparison> {
    let low = profile.work_low(native_height);
    let a = left_facts.branch().ok_or(Error::View)?;
    let b = right_facts.branch().ok_or(Error::View)?;
    let a_score = ForkScore::new(a, left_facts, profile, native_height, 0)?;
    let b_score = ForkScore::new(b, right_facts, profile, native_height, 0)?;
    assert_eq!((a_score.tip, b_score.tip), (left, right));
    a_score.compare(a, &b_score, b, low)
}

impl Turn {
    pub(crate) fn has_native_winner(&self) -> bool {
        self.task.session.native_winner().is_some()
    }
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
