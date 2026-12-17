use super::{
    check_payment_weight, load_passphrase, wallet_mnemonic, wallet_restore, Payments, MAX_NATIVE_FEE,
};
use grin_core::{
    core::{FeeFields, Transaction},
    global,
};

#[test]
fn omitted_passphrase_file_uses_an_empty_passphrase() {
    assert!(load_passphrase(None).unwrap().is_empty());
}

#[test]
fn payment_weight_counts_receiver_at_native_boundary() {
    for chain in [
        global::ChainTypes::AutomatedTesting,
        global::ChainTypes::Mainnet,
    ] {
        global::set_local_chain_type(chain);
        let limit = global::max_block_weight() / 2;
        let base = Transaction::weight_by_iok(0, 2, 1);
        let input_weight = Transaction::weight_by_iok(1, 2, 1) - base;
        let inputs = (limit - base) / input_weight;
        assert!(Transaction::weight_by_iok(inputs, 2, 1) <= limit);
        assert!(check_payment_weight(inputs, 1).is_ok());
        assert!(Transaction::weight_by_iok(inputs + 1, 2, 1) > limit);
        assert!(check_payment_weight(inputs + 1, 1).is_err());
        assert!(check_payment_weight(u64::MAX, 1).is_err());
        assert!(check_payment_weight(1, u64::MAX).is_err());
    }
}

#[test]
fn reserved_fee_headroom_matches_native_fee_limit() {
    assert_eq!(
        FeeFields::new(0, MAX_NATIVE_FEE).unwrap().fee(),
        MAX_NATIVE_FEE
    );
    assert!(FeeFields::new(0, MAX_NATIVE_FEE + 1).is_err());
}

use grin_core::core::{Transaction as NativeTransaction, TxKernel};
use grin_util::secp::pedersen::{Commitment, RangeProof};
use grin_util::ZeroingString;
use grin_wallet_libwallet::{Error, NodeClient, NodeVersionInfo};
use std::collections::HashMap;
use std::sync::{
    atomic::{AtomicBool, Ordering},
    Arc,
};

struct WalletProxyGuard(Arc<AtomicBool>, Vec<std::thread::JoinHandle<()>>);

impl Drop for WalletProxyGuard {
    fn drop(&mut self) {
        self.0.store(false, Ordering::Relaxed);
        for thread in self.1.drain(..) {
            thread.join().unwrap();
        }
    }
}

#[derive(Clone)]
pub(crate) struct Offline;
impl NodeClient for Offline {
    fn node_url(&self) -> &str {
        "offline"
    }
    fn set_node_url(&mut self, _: &str) {}
    fn node_api_secret(&self) -> Option<String> {
        None
    }
    fn set_node_api_secret(&mut self, _: Option<String>) {}
    fn post_tx(&self, _: &NativeTransaction, _: bool) -> Result<(), Error> {
        unreachable!()
    }
    fn get_version_info(&mut self) -> Option<NodeVersionInfo> {
        None
    }
    fn get_chain_tip(&self) -> Result<(u64, String), Error> {
        unreachable!()
    }
    fn get_kernel(
        &mut self,
        _: &Commitment,
        _: Option<u64>,
        _: Option<u64>,
    ) -> Result<Option<(TxKernel, u64, u64)>, Error> {
        unreachable!()
    }
    fn get_outputs_from_node(
        &self,
        _: Vec<Commitment>,
    ) -> Result<HashMap<Commitment, (String, u64, u64)>, Error> {
        unreachable!()
    }
    fn get_outputs_by_pmmr_index(
        &self,
        _: u64,
        _: Option<u64>,
        _: u64,
    ) -> Result<(u64, u64, Vec<(Commitment, RangeProof, bool, u64, u64)>), Error> {
        unreachable!()
    }
    fn height_range_to_pmmr_indices(&self, _: u64, _: Option<u64>) -> Result<(u64, u64), Error> {
        unreachable!()
    }
}

#[test]
fn wallet_passphrase_protects_the_seed_on_reopen() {
    global::set_local_chain_type(global::ChainTypes::AutomatedTesting);
    let dir = tempfile::tempdir().unwrap();
    let passphrase = || ZeroingString::from("wallet test passphrase");
    let wallet = Payments::create_with_passphrase(dir.path(), Offline, passphrase()).unwrap();
    let account = wallet.signer().unwrap().account();
    drop(wallet);

    assert!(Payments::open_with_passphrase(
        dir.path(),
        Offline,
        ZeroingString::from("wrong passphrase"),
    )
    .is_err());
    assert!(Payments::open(dir.path(), Offline).is_err());
    let wallet = Payments::open_with_passphrase(dir.path(), Offline, passphrase()).unwrap();
    assert_eq!(wallet.signer().unwrap().account(), account);
}

#[test]
fn mnemonic_restore_preserves_the_signing_account_with_a_new_passphrase() {
    global::set_local_chain_type(global::ChainTypes::AutomatedTesting);
    let dir = tempfile::tempdir().unwrap();
    let original = dir.path().join("original");
    let restored = dir.path().join("restored");
    let original_passphrase = || ZeroingString::from("original wallet passphrase");
    let restored_passphrase = || ZeroingString::from("restored wallet passphrase");
    let wallet =
        Payments::create_with_passphrase(&original, Offline, original_passphrase()).unwrap();
    let account = wallet.signer().unwrap().account();
    drop(wallet);

    assert!(wallet_mnemonic(&original, restored_passphrase()).is_err());
    let mnemonic = wallet_mnemonic(&original, original_passphrase()).unwrap();
    assert_eq!(mnemonic.split_whitespace().count(), 24);
    wallet_restore(&restored, mnemonic, restored_passphrase()).unwrap();

    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        let metadata = std::fs::metadata(crate::wallet::seed_path(&restored)).unwrap();
        assert_eq!(metadata.permissions().mode() & 0o777, 0o600);
    }
    assert!(Payments::open_with_passphrase(&restored, Offline, original_passphrase()).is_err());
    let wallet = Payments::open_with_passphrase(&restored, Offline, restored_passphrase()).unwrap();
    assert_eq!(wallet.signer().unwrap().account(), account);
}

#[test]
fn wallet_restore_preserves_existing_directories_and_seeds() {
    global::set_local_chain_type(global::ChainTypes::AutomatedTesting);
    let dir = tempfile::tempdir().unwrap();
    let existing = dir.path().join("existing");
    let wallet = crate::wallet::dir(&existing);
    std::fs::create_dir_all(&wallet).unwrap();
    let mnemonic = || ZeroingString::from(format!("{}art", "abandon ".repeat(23)));
    let passphrase = || ZeroingString::from("restore test passphrase");

    assert!(wallet_restore(&existing, mnemonic(), passphrase()).is_err());
    assert!(std::fs::read_dir(&wallet).unwrap().next().is_none());

    let restored = dir.path().join("restored");
    wallet_restore(&restored, mnemonic(), passphrase()).unwrap();
    let seed_path = crate::wallet::seed_path(&restored);
    let before = std::fs::read(&seed_path).unwrap();
    assert!(wallet_restore(&restored, mnemonic(), ZeroingString::from("replacement")).is_err());
    assert_eq!(std::fs::read(seed_path).unwrap(), before);
}

#[test]
fn wallet_restore_rejects_invalid_mnemonics_without_leaving_a_wallet() {
    global::set_local_chain_type(global::ChainTypes::AutomatedTesting);
    let dir = tempfile::tempdir().unwrap();
    let restored = dir.path().join("restored");
    for invalid in [
        format!("{}about", "abandon ".repeat(11)),
        format!("{}abandon", "abandon ".repeat(23)),
    ] {
        assert!(wallet_restore(
            &restored,
            ZeroingString::from(invalid),
            ZeroingString::from(""),
        )
        .is_err());
        assert!(!crate::wallet::dir(&restored).exists());
    }
}

#[test]
fn wallet_mnemonic_requires_an_existing_seed() {
    let dir = tempfile::tempdir().unwrap();
    let missing = dir.path().join("missing");
    assert!(wallet_mnemonic(&missing, ZeroingString::from("")).is_err());
    assert!(!missing.exists());
}

#[test]
fn rewards_and_grin_change_share_the_persisted_default_allocator() {
    global::set_local_chain_type(global::ChainTypes::AutomatedTesting);
    let dir = tempfile::tempdir().unwrap();
    let payments = super::Payments::create(dir.path(), Offline).unwrap();
    let signer = payments.signer().unwrap();
    let first = payments.reward(&signer, 123).unwrap();
    let change = {
        let mut lock = payments.wallet.lock();
        lock.lc_provider()
            .unwrap()
            .wallet_inst()
            .unwrap()
            .next_child(payments.mask.as_ref())
            .unwrap()
    };
    let second = payments.reward(&signer, 123).unwrap();
    assert_ne!(first.path, change);
    assert_ne!(change, second.path);
    assert_ne!(first.output.commitment(), second.output.commitment());
    assert_eq!(
        first.path.parent_path(),
        grin_wallet_libwallet::WalletBackend::<Offline, grin_keychain::ExtKeychain>::default_path()
    );
    let reserved = payments.reserve_reward_paths(3).unwrap();
    let child = |id: &grin_keychain::Identifier| {
        let path = id.to_path();
        u32::from(path.path[usize::from(path.depth) - 1])
    };
    assert_eq!(
        reserved.iter().map(child).collect::<Vec<_>>(),
        [
            child(&second.path) + 1,
            child(&second.path) + 2,
            child(&second.path) + 3,
        ]
    );
    // The reservation survives restart even if the process never made proofs.
    drop(payments);
    let payments = super::Payments::open(dir.path(), Offline).unwrap();
    let next = payments.reward(&signer, 123).unwrap();
    assert_ne!(next.path, first.path);
    assert_ne!(next.path, change);
    assert_ne!(next.path, second.path);
    assert_eq!(child(&next.path), child(&reserved[2]) + 1);
    let mut lock = payments.wallet.lock();
    let backend = lock.lc_provider().unwrap().wallet_inst().unwrap();
    let parent = backend.parent_key_id();
    let mut batch = backend.batch(payments.mask.as_ref()).unwrap();
    batch.save_child_index(&parent, u32::MAX - 1).unwrap();
    batch.commit().unwrap();
    drop(lock);
    assert!(payments.reserve_reward_paths(2).is_err());
    assert_eq!(
        child(&payments.reserve_reward_paths(1).unwrap()[0]),
        u32::MAX - 1
    );
    assert!(payments.reward(&signer, 123).is_err());
    assert!(payments.offer(1_000_000_000).is_err());
}

#[test]
fn coinbases_follow_reorgs_without_losing_pending_withdrawal_locks() {
    use crate::node::tests::{native_block, setup};
    use grin_chain::{Chain, Options};
    use grin_core::{
        core::{hash::Hashed, Block, BlockHeader},
        pow,
    };
    use grin_servers::common::adapters::{PoolToChainAdapter, PoolToNetAdapter};
    use grin_wallet_libwallet::OutputStatus;
    use std::sync::Arc;

    fn mine_reward(
        chain: &Chain,
        parent: &BlockHeader,
        reward: &crate::wallet::Reward,
    ) -> BlockHeader {
        let target = grin_core::consensus::next_difficulty(
            parent.height + 1,
            grin_chain::store::DifficultyIter::from(parent.hash(), chain.store()),
        );
        let mut block = Block::new(
            parent,
            &[],
            target.difficulty,
            (reward.output, reward.kernel),
        )
        .unwrap();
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
        chain.process_block(block, Options::MINE).unwrap();
        header
    }

    let (node, signer, offline, dir) = setup();
    drop(offline);
    let chain = &node.chain;
    let pool = Arc::new(grin_util::RwLock::new(grin_pool::TransactionPool::new(
        Default::default(),
        Arc::new(PoolToChainAdapter::new()),
        Arc::new(PoolToNetAdapter::new(Default::default())),
    )));
    let client = super::DirectNodeClient::new(chain.clone(), pool, Arc::default());
    let wallet = Payments::open(dir.path(), client).unwrap();
    let rewards: Vec<_> = (0..3)
        .map(|_| {
            wallet
                .reward(&signer, grin_core::consensus::REWARD)
                .unwrap()
        })
        .collect();
    let parent = chain.head_header().unwrap();
    let mut original = parent.clone();
    for reward in &rewards {
        original = mine_reward(chain, &original, reward);
    }
    let maturity = global::coinbase_maturity();
    for child in 0..maturity as u32 {
        let block = native_block(&node, &original, 96_000 + child);
        original = block.header.clone();
        chain.process_block(block, Options::MINE).unwrap();
    }
    wallet.refresh().unwrap();
    let read_output = |reward: &crate::wallet::Reward| {
        let mut lock = wallet.wallet.lock();
        let backend = lock.lc_provider().unwrap().wallet_inst().unwrap();
        let mut outputs = backend
            .iter()
            .unwrap()
            .filter(|out| out.key_id == reward.path);
        let output = outputs.next().unwrap();
        assert!(outputs.next().is_none());
        output
    };
    assert!(rewards
        .iter()
        .all(|reward| read_output(reward).eligible_to_spend(original.height, 1)));
    wallet.offer(1_000_000_000).unwrap();
    let (locked, unspent): (Vec<_>, Vec<_>) = rewards
        .iter()
        .partition(|reward| read_output(reward).status == OutputStatus::Locked);
    let [locked] = locked.as_slice() else {
        panic!("one locked coinbase expected")
    };
    let [orphaned, moved] = unspent.as_slice() else {
        panic!("two unspent coinbases expected")
    };
    let old_lock = read_output(locked);
    let old_position = read_output(moved).mmr_index;

    let mut replacement = parent;
    for child in 0..original.height as u32 {
        let block = native_block(&node, &replacement, 97_000 + child);
        replacement = block.header.clone();
        chain.process_block(block, Options::MINE).unwrap();
    }
    let replacement = mine_reward(chain, &replacement, moved);
    let tip = mine_reward(chain, &replacement, locked);
    assert_eq!(chain.head().unwrap().last_block_h, tip.hash());
    wallet.refresh().unwrap();

    assert!(chain
        .get_unspent(orphaned.output.commitment())
        .unwrap()
        .is_none());
    assert!(!read_output(orphaned).eligible_to_spend(tip.height, 1));
    let relocated = read_output(moved);
    assert_eq!(relocated.height, replacement.height);
    assert_eq!(relocated.lock_height, replacement.height + maturity);
    assert_ne!(relocated.mmr_index, old_position);
    assert_eq!(
        relocated.mmr_index,
        Some(chain.get_output_pos(&moved.output.commitment()).unwrap() + 1)
    );
    assert!(!relocated.eligible_to_spend(tip.height, 1));
    assert!(relocated.eligible_to_spend(relocated.lock_height, 1));
    let still_locked = read_output(locked);
    assert_eq!(still_locked.status, OutputStatus::Locked);
    assert_eq!(still_locked.tx_log_entry, old_lock.tx_log_entry);
    assert_eq!(still_locked.lock_height, tip.height + maturity);
    assert_eq!(
        still_locked.mmr_index,
        Some(chain.get_output_pos(&locked.output.commitment()).unwrap() + 1)
    );
    assert!(wallet.cancel().unwrap());
    let cancelled = read_output(locked);
    assert_eq!(cancelled.status, OutputStatus::Unspent);
    assert!(!cancelled.eligible_to_spend(tip.height, 1));
}

#[test]
fn reorged_confirmed_withdrawal_keeps_its_coinbase_locked_and_rebroadcasts() {
    use crate::node::tests::{native_block, setup};
    use grin_chain::Options;
    use grin_core::core::hash::Hashed;
    use grin_wallet_impls::test_framework::{
        add_block_with_reward, LocalWalletClient, WalletProxy,
    };
    use grin_wallet_libwallet::{OutputStatus, TxLogEntryType};

    let (node, signer, offline, dir) = setup();
    drop(offline);
    global::set_local_accept_fee_base(1);
    let chain = &node.chain;
    let mut proxy = WalletProxy::new(dir.path().to_str().unwrap());
    proxy.chain = chain.clone();
    let sender_client = LocalWalletClient::new("sender", proxy.tx.clone());
    let receiver_client = LocalWalletClient::new("receiver", proxy.tx.clone());
    let sender = Payments::open(dir.path(), sender_client.clone()).unwrap();
    let receiver = Payments::create(&dir.path().join("receiver"), receiver_client.clone()).unwrap();
    proxy.add_wallet(
        "sender",
        sender_client.get_send_instance(),
        sender.wallet.clone(),
        sender.mask.clone(),
    );
    proxy.add_wallet(
        "receiver",
        receiver_client.get_send_instance(),
        receiver.wallet.clone(),
        receiver.mask.clone(),
    );
    let running = proxy.running.clone();
    let thread = std::thread::spawn(move || proxy.run().unwrap());
    let _proxy = WalletProxyGuard(running, vec![thread]);
    let reward = sender
        .reward(&signer, grin_core::consensus::REWARD)
        .unwrap();
    add_block_with_reward(chain, &[], reward.output, reward.kernel);
    for child in 98_000..98_000 + global::coinbase_maturity() as u32 {
        let block = native_block(&node, &chain.head_header().unwrap(), child);
        chain.process_block(block, Options::MINE).unwrap();
    }
    sender.refresh().unwrap();
    let fork = chain.head_header().unwrap();
    let offer = sender.offer(1_000_000_000).unwrap();
    let slate = sender
        .owner
        .slate_from_slatepack_message(sender.mask.as_ref(), offer, vec![])
        .unwrap();
    let foreign = grin_wallet_api::Foreign::new(
        receiver.wallet.clone(),
        receiver.directory.join("grin-wallet.toml"),
        receiver.mask.clone(),
        None,
        false,
    );
    let reply = foreign.receive_tx(&slate, None, None).unwrap();
    let packed = receiver
        .owner
        .create_slatepack_message(receiver.mask.as_ref(), &reply, None, vec![])
        .unwrap();
    sender.finalize(&packed, &AtomicBool::new(false)).unwrap();
    let tx = sender
        .stored_transaction(&slate.id.to_string())
        .unwrap()
        .unwrap()
        .tx
        .unwrap();
    let canonical_kernel = || {
        chain
            .get_kernel_height(&tx.kernels()[0].excess, None, None)
            .unwrap()
    };
    assert!(canonical_kernel().is_some());
    let entry = || {
        let (_, mut entries) = sender
            .owner
            .retrieve_txs(sender.mask.as_ref(), false, None, Some(slate.id), None)
            .unwrap();
        assert_eq!(entries.len(), 1);
        entries.remove(0)
    };
    let input_status = || {
        let mut wallet = sender.wallet.lock();
        wallet
            .lc_provider()
            .unwrap()
            .wallet_inst()
            .unwrap()
            .iter()
            .unwrap()
            .find(|output| output.key_id == reward.path)
            .unwrap()
            .status
    };
    sender.refresh().unwrap();
    assert!(entry().confirmed);
    assert_eq!(input_status(), OutputStatus::Spent);

    let replacement = native_block(&node, &fork, 98_101);
    let replacement_header = replacement.header.clone();
    chain.process_block(replacement, Options::MINE).unwrap();
    let tip = native_block(&node, &replacement_header, 98_102);
    let tip_hash = tip.hash();
    chain.process_block(tip, Options::MINE).unwrap();
    assert_eq!(chain.head().unwrap().last_block_h, tip_hash);
    assert!(chain
        .get_unspent(reward.output.commitment())
        .unwrap()
        .is_some());
    assert!(canonical_kernel().is_none());
    sender.refresh().unwrap();
    assert!(!entry().confirmed);
    assert_eq!(entry().tx_type, TxLogEntryType::TxSent);
    assert_eq!(input_status(), OutputStatus::Locked);
    assert!(sender.offer(1_000_000_000).is_err());
    sender.rebroadcast().unwrap();
    assert!(
        canonical_kernel().is_some(),
        "the wallet proxy mines each post"
    );
    sender.refresh().unwrap();
    assert!(entry().confirmed);
    assert_eq!(entry().tx_type, TxLogEntryType::TxSent);
    assert_eq!(input_status(), OutputStatus::Spent);
}

#[test]
fn shared_finder_reward_remains_spendable_after_reorg_moves_its_output() {
    use crate::{
        mining::Template,
        node::tests::{native_block, native_reward_key, setup},
        wallet::payments::{DirectNodeClient, Payments},
    };
    use grin_chain::Options;
    use grin_core::{
        core::{hash::Hashed, KernelFeatures, OutputFeatures, OutputIdentifier},
        libtx::{self, build, ProofBuilder},
        pow::{self, Difficulty},
    };
    use grin_keychain::{Keychain, SwitchCommitmentType};
    use grin_servers::common::adapters::{PoolToChainAdapter, PoolToNetAdapter};
    use std::sync::{Arc, Mutex};

    let (node, signer, offline, dir) = setup();
    drop(offline);
    let chain = node.chain.clone();
    let funding = 91_000;
    for height in 0..global::coinbase_maturity() as u32 {
        let block = native_block(&node, &chain.head_header().unwrap(), funding + height);
        chain.process_block(block, Options::MINE).unwrap();
    }
    let parent = chain.head_header().unwrap();
    let node = Arc::new(Mutex::new(node));
    // The wallet uses the embedded Grin client. The test mines the signed
    // payment directly into Grin after constructing it with the owner API.
    let pool = Arc::new(grin_util::RwLock::new(grin_pool::TransactionPool::new(
        Default::default(),
        Arc::new(PoolToChainAdapter::new()),
        Arc::new(PoolToNetAdapter::new(Default::default())),
    )));
    let client = DirectNodeClient::new(chain.clone(), pool, Arc::default());
    let wallet = Payments::open(dir.path(), client.clone()).unwrap();
    wallet.refresh().unwrap();
    let subsidy = grin_core::consensus::REWARD;
    let fee = libtx::tx_fee(1, 1, 1);
    let (keys, input) = native_reward_key(funding);
    let transfer = |output| {
        build::transaction(
            KernelFeatures::Plain {
                fee: FeeFields::new(0, fee).unwrap(),
            },
            &[
                build::coinbase_input(subsidy, input.clone()),
                build::output(subsidy - fee, output),
            ],
            &keys,
            &ProofBuilder::new(&keys),
        )
        .unwrap()
    };
    let prepare = |transaction: Transaction| {
        let mut job = Template::prepare_unpublished(&node, &signer, &wallet, None, |_, _, _, _| {
            Ok(transaction.clone())
        })
        .unwrap()
        .unwrap()
        .finish(&mut node.lock().unwrap())
        .unwrap();
        let target =
            job.block.header.total_difficulty().to_num() - parent.total_difficulty().to_num();
        pow::pow_size(
            &mut job.block.header,
            Difficulty::from_num(target),
            global::proofsize(),
            global::min_edge_bits(),
        )
        .unwrap();
        job
    };
    let (_, output) = native_reward_key(92_000);
    let first = prepare(transfer(output));
    let outputs = first.block.outputs();
    let finder = outputs.iter().find(|output| output.is_coinbase()).unwrap();
    let finder_first = outputs[0].is_coinbase();
    let other_output = (92_001..)
        .map(|child| native_reward_key(child).1)
        .find(|path| {
            let commitment = keys
                .commit(subsidy - fee, path, SwitchCommitmentType::Regular)
                .unwrap();
            let output = OutputIdentifier::new(OutputFeatures::Plain, &commitment);
            (finder.identifier < output) != finder_first
        })
        .unwrap();
    let second = prepare(transfer(other_output));
    assert_eq!(first.job.finder_reward, second.job.finder_reward);
    assert_ne!(first.block.hash(), second.block.hash());
    assert_ne!(
        first.block.outputs()[0].is_coinbase(),
        second.block.outputs()[0].is_coinbase()
    );
    let commitment = finder.commitment();
    let first_hash = first.block.hash();
    let second_header = second.block.header.clone();

    chain.process_block(first.block, Options::MINE).unwrap();
    wallet.refresh().unwrap();
    let first_position = chain.get_output_pos(&commitment).unwrap();
    let balance = || {
        wallet
            .owner
            .retrieve_summary_info(wallet.mask.as_ref(), false, 1)
            .unwrap()
            .1
    };
    assert_eq!(balance().total, subsidy + fee);
    assert_eq!(balance().amount_currently_spendable, 0);
    chain.process_block(second.block, Options::MINE).unwrap();
    assert_eq!(chain.head().unwrap().hash(), first_hash);
    let mut tip = second_header.clone();
    for child in 93_000..93_000 + global::coinbase_maturity() as u32 {
        let block = native_block(&node.lock().unwrap(), &tip, child);
        tip = block.header.clone();
        chain.process_block(block, Options::MINE).unwrap();
    }
    assert_eq!(chain.head().unwrap().hash(), tip.hash());
    assert_eq!(
        chain
            .get_header_by_height(second_header.height)
            .unwrap()
            .hash(),
        second_header.hash()
    );
    assert_ne!(chain.get_output_pos(&commitment).unwrap(), first_position);
    wallet.refresh().unwrap();
    assert_eq!(balance().total, subsidy + fee);
    assert_eq!(balance().amount_currently_spendable, subsidy + fee);

    let receiver = Payments::create(&dir.path().join("receiver"), client).unwrap();
    let amount = 1_000_000_000;
    let offer = wallet.offer(amount).unwrap();
    let slate = wallet
        .owner
        .slate_from_slatepack_message(wallet.mask.as_ref(), offer, vec![])
        .unwrap();
    let foreign = grin_wallet_api::Foreign::new(
        receiver.wallet.clone(),
        receiver.directory.join("grin-wallet.toml"),
        receiver.mask.clone(),
        None,
        false,
    );
    let reply = foreign.receive_tx(&slate, None, None).unwrap();
    let payment = wallet
        .owner
        .finalize_tx(wallet.mask.as_ref(), &reply)
        .unwrap();
    let tx = payment.tx.unwrap();
    let (keys, path) = native_reward_key(94_000);
    let reward =
        libtx::reward::output(&keys, &ProofBuilder::new(&keys), &path, tx.fee(), false).unwrap();
    grin_wallet_impls::test_framework::add_block_with_reward(&chain, &[tx], reward.0, reward.1);
    assert!(chain.get_unspent(commitment).unwrap().is_none());
    receiver.refresh().unwrap();
    assert_eq!(
        receiver
            .owner
            .retrieve_summary_info(receiver.mask.as_ref(), false, 1)
            .unwrap()
            .1
            .total,
        amount
    );
}

#[test]
fn withdrawal_recovers_signing_and_unconfirmed_broadcasts_without_unlocking_inputs() {
    use grin_keychain::ExtKeychain;
    use grin_wallet_impls::{
        test_framework::{self, LocalWalletClient, WalletProxy},
        DefaultLCProvider,
    };
    global::set_local_chain_type(global::ChainTypes::AutomatedTesting);
    global::set_local_accept_fee_base(1);
    let dir = tempfile::tempdir().unwrap();
    let mut proxy: WalletProxy<
        'static,
        DefaultLCProvider<LocalWalletClient, ExtKeychain>,
        LocalWalletClient,
        ExtKeychain,
    > = WalletProxy::new(dir.path().to_str().unwrap());
    let sender_dir = dir.path().join("sender");
    let receiver_dir = dir.path().join("receiver");
    std::fs::create_dir_all(&sender_dir).unwrap();
    std::fs::create_dir_all(&receiver_dir).unwrap();
    let (relay, incoming) = std::sync::mpsc::channel();
    let sender_client = LocalWalletClient::new("sender", relay);
    let receiver_client = LocalWalletClient::new("receiver", proxy.tx.clone());
    let sender = super::Payments::create(&sender_dir, sender_client.clone()).unwrap();
    let receiver = super::Payments::create(&receiver_dir, receiver_client.clone()).unwrap();
    let signer = sender.signer().unwrap();
    proxy.add_wallet(
        "sender",
        sender_client.get_send_instance(),
        sender.wallet.clone(),
        sender.mask.clone(),
    );
    proxy.add_wallet(
        "receiver",
        receiver_client.get_send_instance(),
        receiver.wallet.clone(),
        receiver.mask.clone(),
    );
    let chain = proxy.chain.clone();
    let running = proxy.running.clone();
    let backend = proxy.tx.clone();
    let sender_response = sender_client.get_send_instance();
    let thread = std::thread::spawn(move || proxy.run().unwrap());
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(5);
    while !running.load(Ordering::Relaxed) {
        assert!(std::time::Instant::now() < deadline);
        std::thread::yield_now();
    }
    let posts = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let observed = posts.clone();
    let kernel_lookups = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let observed_lookups = kernel_lookups.clone();
    let alive = running.clone();
    let broadcast = Arc::new(AtomicBool::new(false));
    let relay_broadcast = broadcast.clone();
    let forwarding = std::thread::spawn(move || {
        while alive.load(Ordering::Relaxed) {
            match incoming.recv_timeout(std::time::Duration::from_millis(10)) {
                Ok(mut message)
                    if message.method == "post_tx" && !relay_broadcast.load(Ordering::Acquire) =>
                {
                    observed.fetch_add(1, Ordering::SeqCst);
                    message.dest = std::mem::replace(&mut message.sender_id, "node".into());
                    message.body.clear();
                    sender_response.send(message).unwrap();
                }
                Ok(message) if message.method == "get_kernel" => {
                    observed_lookups.fetch_add(1, Ordering::SeqCst);
                    backend.send(message).unwrap();
                }
                Ok(message) => backend.send(message).unwrap(),
                Err(_) => {}
            }
        }
    });
    let _proxy = WalletProxyGuard(running, vec![thread, forwarding]);
    let reward = sender
        .reward(&signer, grin_core::consensus::REWARD)
        .unwrap();
    test_framework::add_block_with_reward(&chain, &[], reward.output, reward.kernel);
    test_framework::award_blocks_to_wallet(
        &chain,
        sender.wallet.clone(),
        sender.mask.as_ref(),
        5,
        false,
    )
    .unwrap();
    sender.refresh().unwrap();
    let before = sender.status_snapshot([7; 32], "ready", None).unwrap();
    assert!(before.balance.unwrap().amount_currently_spendable > 0);
    let offer = sender.offer(1_000_000_000).unwrap();
    let offer_slate = sender
        .owner
        .slate_from_slatepack_message(sender.mask.as_ref(), offer, vec![])
        .unwrap();
    let intent_before = std::fs::read(sender.directory.join("intent.json")).unwrap();
    let wallet_before = sender
        .owner
        .retrieve_summary_info(sender.mask.as_ref(), false, 1)
        .unwrap()
        .1;
    for _ in 0..2 {
        let status = sender.status_snapshot([7; 32], "refreshing", None).unwrap();
        let pending = status.withdrawal.unwrap();
        assert_eq!(pending.amount, 1_000_000_000);
        assert_eq!(pending.fee, offer_slate.fee_fields.fee());
        assert_eq!(pending.stage, super::Phase::AwaitingResponse);
        assert_eq!(pending.id, offer_slate.id.to_string());
        assert_eq!(
            std::fs::read(sender.directory.join("intent.json")).unwrap(),
            intent_before
        );
    }
    assert_eq!(
        sender
            .owner
            .retrieve_summary_info(sender.mask.as_ref(), false, 1)
            .unwrap()
            .1,
        wallet_before
    );
    assert_eq!(posts.load(Ordering::SeqCst), 0);
    let mut intent = sender.load_intent().unwrap().unwrap().0;
    intent.response = Some("\0".repeat(super::MAX_SLATEPACK_BYTES));
    sender.save(&intent).unwrap();
    assert_eq!(
        sender.load_intent().unwrap().unwrap().0.response.unwrap().len(),
        super::MAX_SLATEPACK_BYTES
    );
    intent.response.as_mut().unwrap().push('\0');
    assert!(sender.save(&intent).is_err());
    intent.response = None;
    sender.save(&intent).unwrap();
    let partial_path = sender
        .directory
        .join("wallet_data/saved_txs")
        .join(format!("{}.grintx", offer_slate.id));
    let partial = std::fs::read(&partial_path).unwrap();
    std::fs::remove_file(&partial_path).unwrap();
    sender.refresh().unwrap();
    sender.rebroadcast().unwrap();
    std::fs::write(&partial_path, b"invalid encoding").unwrap();
    sender.refresh().unwrap();
    assert!(!sender.rebroadcast().unwrap_err().retry);
    std::fs::write(&partial_path, partial).unwrap();
    std::fs::remove_file(&partial_path).unwrap();
    assert!(sender.cancel().unwrap());
    assert!(!sender.directory.join("intent.json").exists());
    assert!(sender
        .status_snapshot([7; 32], "refreshing", None)
        .unwrap()
        .withdrawal
        .is_none());
    sender.refresh().unwrap();
    let offer = sender.offer(1_000_000_000).unwrap();
    let offer_slate = sender
        .owner
        .slate_from_slatepack_message(sender.mask.as_ref(), offer, vec![])
        .unwrap();
    let foreign = grin_wallet_api::Foreign::new(
        receiver.wallet.clone(),
        receiver.directory.join("grin-wallet.toml"),
        receiver.mask.clone(),
        None,
        false,
    );
    let reply = foreign.receive_tx(&offer_slate, None, None).unwrap();
    let mut invalid = reply.clone();
    invalid.participant_data[0].public_blind_excess =
        offer_slate.participant_data[0].public_blind_excess;
    let invalid = receiver
        .owner
        .create_slatepack_message(receiver.mask.as_ref(), &invalid, None, vec![])
        .unwrap();
    assert!(sender.finalize(&invalid, &AtomicBool::new(false)).is_err());
    assert!(!sender.directory.join("intent.json").exists());
    sender.refresh().unwrap();
    let offer = sender.offer(1_000_000_000).unwrap();
    let offer_slate = sender
        .owner
        .slate_from_slatepack_message(sender.mask.as_ref(), offer, vec![])
        .unwrap();
    let reply = foreign.receive_tx(&offer_slate, None, None).unwrap();
    let packed = receiver
        .owner
        .create_slatepack_message(receiver.mask.as_ref(), &reply, None, vec![])
        .unwrap();
    let mut intent = sender.load_intent().unwrap().unwrap().0;
    intent.response = Some(packed.clone());
    intent.stage = super::Phase::Finalizing;
    sender.save(&intent).unwrap();
    let stored_path = sender
        .directory
        .join("wallet_data/saved_txs")
        .join(format!("{}.grintx", reply.id));
    std::fs::write(&stored_path, b"interrupted native transaction write").unwrap();
    let (disconnected, receive) = std::sync::mpsc::channel();
    drop(receive);
    let relay = std::mem::replace(&mut *sender_client.proxy_tx.lock(), disconnected);
    assert!(sender.finalize(&packed, &AtomicBool::new(false)).is_err());
    assert!(sender.load_intent().unwrap().unwrap().0.stage == super::Phase::ReadyToPost);
    assert!(super::is_signed(
        &sender
            .stored_transaction(&reply.id.to_string())
            .unwrap()
            .unwrap()
    ));
    assert!(sender.cancel().is_err());
    let pending_intent = std::fs::read(sender.directory.join("intent.json")).unwrap();
    let first_payment_id = reply.id;
    let error = sender.rebroadcast().unwrap_err();
    assert!(error.retry);
    let error = error.to_string();
    assert_eq!(
        std::fs::read(sender.directory.join("intent.json")).unwrap(),
        pending_intent,
        "failed rebroadcast must preserve the signed handoff"
    );
    *sender_client.proxy_tx.lock() = relay;
    assert!(error.starts_with("withdrawal "));
    assert!(error.contains("post_tx send"));
    sender.refresh().unwrap();
    let mut mismatch = sender.load_intent().unwrap().unwrap().0;
    mismatch.finalized = Some("different transaction".into());
    sender.save(&mismatch).unwrap();
    assert!(sender
        .rebroadcast()
        .unwrap_err()
        .to_string()
        .contains("does not match payment intent"));
    assert!(
        sender.directory.join("intent.json").exists(),
        "posting must not clear a handoff with mismatched signed identity"
    );
    crate::secure_file::publish_atomic(&sender.directory.join("intent.json"), &pending_intent, true)
        .unwrap();
    sender.rebroadcast().unwrap();
    assert!(
        !sender.directory.join("intent.json").exists(),
        "automatic rebroadcast must complete the handoff without interactive finalize"
    );
    // Repeating the interactive response remains idempotent after reconciliation.
    sender.finalize(&packed, &AtomicBool::new(false)).unwrap();
    let first_signed_path = stored_path;
    let (_, entries) = sender
        .owner
        .retrieve_txs(sender.mask.as_ref(), false, None, Some(reply.id), None)
        .unwrap();
    assert_eq!(
        entries[0].tx_slate_state,
        Some(grin_wallet_libwallet::SlateState::Standard3)
    );
    posts.store(0, Ordering::SeqCst);
    let offer = sender.offer(1_000_000_000).unwrap();
    let offer_slate = sender
        .owner
        .slate_from_slatepack_message(sender.mask.as_ref(), offer, vec![])
        .unwrap();
    let reply = foreign.receive_tx(&offer_slate, None, None).unwrap();
    let packed = receiver
        .owner
        .create_slatepack_message(receiver.mask.as_ref(), &reply, None, vec![])
        .unwrap();
    let mut intent = sender.load_intent().unwrap().unwrap().0;
    intent.response = Some(packed.clone());
    intent.stage = super::Phase::Finalizing;
    sender.save(&intent).unwrap();
    let intent_path = sender.directory.join("intent.json");
    let finalizing_intent = std::fs::read(&intent_path).unwrap();
    let second_signed_path = sender
        .directory
        .join("wallet_data/saved_txs")
        .join(format!("{}.grintx", reply.id));
    sender.rebroadcast().unwrap();
    assert_eq!(std::fs::read(&intent_path).unwrap(), finalizing_intent);
    assert_eq!(
        posts.load(Ordering::SeqCst),
        1,
        "only the earlier signed withdrawal is posted"
    );
    let (_, mut txs) = sender
        .owner
        .retrieve_txs(sender.mask.as_ref(), false, None, Some(reply.id), None)
        .unwrap();
    let unfinished = txs.remove(0);
    let context = {
        let mut wallet = sender.wallet.lock();
        wallet
            .lc_provider()
            .unwrap()
            .wallet_inst()
            .unwrap()
            .get_private_context(sender.mask.as_ref(), reply.id.as_bytes())
            .unwrap()
    };
    sender
        .owner
        .finalize_tx(sender.mask.as_ref(), &reply)
        .unwrap();
    {
        let parent = unfinished.parent_key_id.clone();
        let mut wallet = sender.wallet.lock();
        let backend = wallet.lc_provider().unwrap().wallet_inst().unwrap();
        let mut batch = backend.batch(sender.mask.as_ref()).unwrap();
        batch.save_tx_log_entry(unfinished, &parent).unwrap();
        batch
            .save_private_context(reply.id.as_bytes(), &context)
            .unwrap();
        batch.commit().unwrap();
    }
    assert!(sender.cancel().is_err());
    drop(sender);
    let sender = super::Payments::open(&sender_dir, sender_client.clone()).unwrap();
    let second_signed = std::fs::read(&second_signed_path).unwrap();
    std::fs::copy(&first_signed_path, &second_signed_path).unwrap();
    let before_posts = posts.load(Ordering::SeqCst);
    assert!(sender
        .rebroadcast()
        .unwrap_err()
        .to_string()
        .contains("does not match payment intent"));
    assert_eq!(std::fs::read(&intent_path).unwrap(), finalizing_intent);
    assert_eq!(posts.load(Ordering::SeqCst), before_posts + 1);
    std::fs::write(&second_signed_path, second_signed).unwrap();

    let before_lookups = kernel_lookups.load(Ordering::SeqCst);
    let before_posts = posts.load(Ordering::SeqCst);
    sender.rebroadcast().unwrap();
    assert_eq!(kernel_lookups.load(Ordering::SeqCst), before_lookups);
    assert!(
        !intent_path.exists(),
        "automatic recovery completes interrupted signing"
    );
    assert_eq!(posts.load(Ordering::SeqCst), before_posts + 2);
    sender.finalize(&packed, &AtomicBool::new(false)).unwrap();
    assert_eq!(posts.load(Ordering::SeqCst), before_posts + 2);
    assert!(std::fs::read_dir(&sender.directory).unwrap().all(|entry| {
        let name = entry.unwrap().file_name();
        let name = name.to_string_lossy();
        !name.ends_with(".posted.json") && !name.ends_with(".cancelled.json")
    }));
    sender.refresh().unwrap();
    let signed_bytes = std::fs::read(&first_signed_path).unwrap();
    std::fs::write(&first_signed_path, b"invalid encoding").unwrap();
    let before_posts = posts.load(Ordering::SeqCst);
    let error = sender.rebroadcast().unwrap_err();
    assert!(!error.retry);
    let error = error.to_string();
    assert!(posts.load(Ordering::SeqCst) > before_posts);
    let ready = sender
        .status_snapshot([7; 32], "ready", Some(error.clone()))
        .unwrap();
    assert_eq!(ready.state, "ready");
    assert!(ready.balance.is_some());
    assert_eq!(ready.error.as_deref(), Some(error.as_str()));

    let (disconnected, receive) = std::sync::mpsc::channel();
    drop(receive);
    let relay = std::mem::replace(&mut *sender_client.proxy_tx.lock(), disconnected);
    let mixed_failure = sender.rebroadcast().unwrap_err();
    *sender_client.proxy_tx.lock() = relay;
    assert!(mixed_failure.retry);
    assert_eq!(mixed_failure.to_string(), error);
    std::fs::write(&first_signed_path, signed_bytes).unwrap();
    assert!(sender
        .stored_transaction(&reply.id.to_string())
        .unwrap()
        .is_some());
    let before_posts = posts.load(Ordering::SeqCst);
    let before_retry = chain.head().unwrap().last_block_h;
    sender.rebroadcast().unwrap();
    assert!(posts.load(Ordering::SeqCst) > before_posts);
    assert_eq!(chain.head().unwrap().last_block_h, before_retry);
    {
        let (_, txs) = sender
            .owner
            .retrieve_txs(sender.mask.as_ref(), false, None, Some(reply.id), None)
            .unwrap();
        assert_eq!(
            txs[0].tx_slate_state,
            Some(grin_wallet_libwallet::SlateState::Standard3)
        );
        let mut wallet = sender.wallet.lock();
        assert!(wallet
            .lc_provider()
            .unwrap()
            .wallet_inst()
            .unwrap()
            .get_private_context(sender.mask.as_ref(), reply.id.as_bytes())
            .is_err());
    }
    let (_, info) = sender
        .owner
        .retrieve_summary_info(sender.mask.as_ref(), false, 1)
        .unwrap();
    assert!(info.amount_locked > 0);
    assert!(!sender.cancel().unwrap());
    drop(sender);
    let sender = super::Payments::open(&sender_dir, sender_client).unwrap();
    assert_eq!(
        sender.resume(&AtomicBool::new(false)).unwrap()["state"],
        "idle"
    );
    sender.refresh().unwrap();
    sender.rebroadcast().unwrap();
    assert!(posts.load(Ordering::SeqCst) >= 3);
    broadcast.store(true, Ordering::Release);
    sender.refresh().unwrap();
    sender.rebroadcast().unwrap();
    assert!(!sender.directory.join("intent.json").exists());
    // Restore the earlier signed handoff to model a restart after confirmation
    // but before its local intent cleanup. It is no longer outstanding.
    sender.refresh().unwrap();
    let (_, confirmed) = sender
        .owner
        .retrieve_txs(
            sender.mask.as_ref(),
            false,
            None,
            Some(first_payment_id),
            None,
        )
        .unwrap();
    assert!(confirmed.iter().any(|entry| entry.confirmed));
    crate::secure_file::publish_atomic(
        &sender.directory.join("intent.json"),
        &pending_intent,
        false,
    )
    .unwrap();
    broadcast.store(false, Ordering::Release);
    let before_posts = posts.load(Ordering::SeqCst);
    sender.rebroadcast().unwrap();
    assert_eq!(posts.load(Ordering::SeqCst), before_posts);
    assert!(
        !sender.directory.join("intent.json").exists(),
        "confirmed handoff must reconcile even outside the rebroadcast set"
    );
    crate::secure_file::publish_atomic(&intent_path, &finalizing_intent, false).unwrap();
    sender.rebroadcast().unwrap();
    assert_eq!(posts.load(Ordering::SeqCst), before_posts);
    assert!(
        !intent_path.exists(),
        "confirmed signing crash is recovered without reposting"
    );
    assert_eq!(
        sender.resume(&AtomicBool::new(false)).unwrap()["state"],
        "idle"
    );
    receiver.refresh().unwrap();
    let received = receiver.status_snapshot([7; 32], "ready", None).unwrap();
    assert_eq!(received.balance.unwrap().total, 2_000_000_000);
    sender.refresh().unwrap();
    let checkpoint = sender.status_snapshot([7; 32], "ready", None).unwrap();
    test_framework::award_block_to_wallet(
        &chain,
        &[],
        receiver.wallet.clone(),
        receiver.mask.as_ref(),
    )
    .unwrap();
    let unchanged = sender.status_snapshot([7; 32], "ready", None).unwrap();
    assert_eq!(unchanged.native_height, checkpoint.native_height);
    assert!(unchanged.native_height < chain.head().unwrap().height);
    assert!(sender
        .offer(1_000_000_000)
        .unwrap_err()
        .to_string()
        .contains("waiting to scan the current block"));
    assert!(sender.withdrawal().unwrap().is_none());
    sender.refresh().unwrap();
    {
        let mut lock = sender.wallet.lock();
        let backend = lock.lc_provider().unwrap().wallet_inst().unwrap();
        let parent = backend.parent_key_id();
        let mut batch = backend.batch(sender.mask.as_ref()).unwrap();
        batch.save_child_index(&parent, u32::MAX - 1).unwrap();
        batch.commit().unwrap();
    }
    let start = std::sync::Barrier::new(2);
    let (reward, offer) = std::thread::scope(|scope| {
        let reward = scope.spawn(|| {
            global::set_local_chain_type(global::ChainTypes::AutomatedTesting);
            start.wait();
            sender.reward(&signer, grin_core::consensus::REWARD)
        });
        let offer = scope.spawn(|| {
            global::set_local_chain_type(global::ChainTypes::AutomatedTesting);
            global::set_local_accept_fee_base(1);
            start.wait();
            sender.offer(1_000_000_000)
        });
        (reward.join().unwrap(), offer.join().unwrap())
    });
    assert_ne!(reward.is_ok(), offer.is_ok());
}

#[test]
fn rebuilding_grin_wallet_database_blocks_allocation_until_the_scan_finishes() {
    use grin_keychain::ExtKeychain;
    use grin_wallet_impls::{
        test_framework::{self, LocalWalletClient, WalletProxy},
        DefaultLCProvider,
    };
    use grin_wallet_libwallet::{ScannedBlockInfo, WalletInitStatus};
    use std::sync::{
        atomic::{AtomicBool, Ordering},
        Arc,
    };
    global::set_local_chain_type(global::ChainTypes::AutomatedTesting);
    let dir = tempfile::tempdir().unwrap();
    let mut proxy: WalletProxy<
        'static,
        DefaultLCProvider<LocalWalletClient, ExtKeychain>,
        LocalWalletClient,
        ExtKeychain,
    > = WalletProxy::new(dir.path().to_str().unwrap());
    let original_dir = dir.path().join("original");
    let restored_dir = dir.path().join("rebuilt");
    let original_client = LocalWalletClient::new("original", proxy.tx.clone());
    let original = super::Payments::create(&original_dir, original_client).unwrap();
    let signer = original.signer().unwrap();
    let existing = original
        .reward(&signer, grin_core::consensus::REWARD)
        .unwrap();
    test_framework::add_block_with_reward(&proxy.chain, &[], existing.output, existing.kernel);
    std::fs::create_dir_all(crate::wallet::dir(&restored_dir).join("wallet_data")).unwrap();
    std::fs::copy(
        crate::wallet::seed_path(&original_dir),
        crate::wallet::seed_path(&restored_dir),
    )
    .unwrap();
    drop(original);
    let restored_client = LocalWalletClient::new("rebuilt", proxy.tx.clone());
    let restored = super::Payments::open(&restored_dir, restored_client.clone()).unwrap();
    proxy.add_wallet(
        "rebuilt",
        restored_client.get_send_instance(),
        restored.wallet.clone(),
        restored.mask.clone(),
    );
    let running = proxy.running.clone();
    struct ProxyGuard(Arc<AtomicBool>, Option<std::thread::JoinHandle<()>>);
    impl Drop for ProxyGuard {
        fn drop(&mut self) {
            self.0.store(false, Ordering::Relaxed);
            self.1.take().unwrap().join().unwrap();
        }
    }
    let chain = proxy.chain.clone();
    let thread = std::thread::spawn(move || proxy.run().unwrap());
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(5);
    while !running.load(Ordering::Relaxed) {
        assert!(std::time::Instant::now() < deadline);
        std::thread::yield_now();
    }
    let _proxy = ProxyGuard(running, Some(thread));
    assert_eq!(restored.signer().unwrap().account(), signer.account());
    assert!(restored
        .reward(&signer, grin_core::consensus::REWARD)
        .is_err());
    assert!(restored.offer(1_000_000_000).is_err());
    {
        let mut wallet = restored.wallet.lock();
        let backend = wallet.lc_provider().unwrap().wallet_inst().unwrap();
        assert!(matches!(
            backend.init_status().unwrap(),
            WalletInitStatus::InitComplete
        ));
        assert!(backend.last_scanned_block().unwrap().hash.is_empty());
        let mut batch = backend.batch(restored.mask.as_ref()).unwrap();
        batch
            .save_init_status(WalletInitStatus::InitComplete)
            .unwrap();
        batch
            .save_last_scanned_block(ScannedBlockInfo {
                height: 0,
                hash: String::new(),
                start_pmmr_index: 0,
                last_pmmr_index: 0,
            })
            .unwrap();
        batch.commit().unwrap();
    }
    assert!(restored
        .reward(&signer, grin_core::consensus::REWARD)
        .is_err());
    restored.refresh().unwrap();
    let recovered = restored.status_snapshot([7; 32], "ready", None).unwrap();
    assert_eq!(
        recovered.balance.unwrap().total,
        grin_core::consensus::REWARD
    );
    let next = restored
        .reward(&signer, grin_core::consensus::REWARD)
        .unwrap();
    assert_ne!(next.path, existing.path);
    assert_ne!(next.output.commitment(), existing.output.commitment());
    assert!(chain
        .get_unspent(next.output.commitment())
        .unwrap()
        .is_none());
}

#[test]
fn interrupted_scan_reconciles_committed_outputs_for_each_parent() {
    use grin_keychain::{ExtKeychain, Keychain};
    use grin_servers::common::adapters::{PoolToChainAdapter, PoolToNetAdapter};
    use grin_util::ToHex;
    use grin_wallet_libwallet::{
        OutputData, OutputStatus, TxLogEntry, TxLogEntryType, WalletInitStatus,
    };

    let (node, _, _, dir) = crate::node::tests::setup();
    let pool = Arc::new(grin_util::RwLock::new(grin_pool::TransactionPool::new(
        Default::default(),
        Arc::new(PoolToChainAdapter::new()),
        Arc::new(PoolToNetAdapter::new(Default::default())),
    )));
    let client = super::DirectNodeClient::new(node.chain.clone(), pool, Arc::default());
    let data = dir.path().join("interrupted");
    let wallet = Payments::create(&data, client.clone()).unwrap();
    let signer = wallet.signer().unwrap();
    let value = grin_core::consensus::REWARD;
    let path = ExtKeychain::derive_key_id(3, 0, 0, 49, 0);
    let parent = path.parent_path();
    let reward = signer.reward(value, path.clone()).unwrap();
    let commit = reward.output.commitment();
    grin_wallet_impls::test_framework::add_block_with_reward(
        &node.chain,
        &[],
        reward.output,
        reward.kernel,
    );
    let position = node.chain.get_unspent(commit).unwrap().unwrap().1;
    let spent = ExtKeychain::derive_key_id(3, 1, 0, 23, 0);
    let ahead = ExtKeychain::derive_key_id(3, 2, 0, 31, 0);
    {
        let mut lock = wallet.wallet.lock();
        let backend = lock.lc_provider().unwrap().wallet_inst().unwrap();
        assert_eq!(backend.current_child_index(&parent).unwrap(), 0);
        let mut batch = backend.batch(wallet.mask.as_ref()).unwrap();
        batch
            .save_init_status(WalletInitStatus::InitNeedsScanning)
            .unwrap();
        let log_id = batch.next_tx_log_id(&parent).unwrap();
        let mut entry = TxLogEntry::new(parent.clone(), TxLogEntryType::ConfirmedCoinbase, log_id);
        entry.confirmed = true;
        entry.amount_credited = value;
        entry.num_outputs = 1;
        entry.update_confirmation_ts();
        batch.save_tx_log_entry(entry, &parent).unwrap();
        // Match Grin's committed output batch, with the child-index write still pending.
        batch
            .save(OutputData {
                root_key_id: parent.clone(),
                key_id: path,
                n_child: 49,
                mmr_index: Some(position.pos),
                commit: Some(commit.0.to_vec().to_hex()),
                value,
                status: OutputStatus::Unspent,
                height: position.height,
                lock_height: position.height + global::coinbase_maturity(),
                is_coinbase: true,
                tx_log_entry: Some(log_id),
            })
            .unwrap();
        for key in [&spent, &ahead] {
            batch
                .save(OutputData {
                    root_key_id: key.parent_path(),
                    key_id: key.clone(),
                    n_child: key.to_path().last_path_index(),
                    mmr_index: None,
                    commit: None,
                    value,
                    status: OutputStatus::Spent,
                    height: 1,
                    lock_height: 0,
                    is_coinbase: false,
                    tx_log_entry: None,
                })
                .unwrap();
        }
        batch.save_child_index(&ahead.parent_path(), 100).unwrap();
        batch.commit().unwrap();
    }
    drop(wallet);

    let resumed = Payments::open(&data, client).unwrap();
    assert!(resumed.reward(&signer, value).is_err());
    resumed.refresh().unwrap();
    let next = resumed.reward(&signer, value).unwrap();
    assert!(next.path.to_path().last_path_index() >= 50);
    let mut lock = resumed.wallet.lock();
    let backend = lock.lc_provider().unwrap().wallet_inst().unwrap();
    assert_eq!(
        backend.current_child_index(&spent.parent_path()).unwrap(),
        24
    );
    assert_eq!(
        backend.current_child_index(&ahead.parent_path()).unwrap(),
        100
    );
}

#[test]
fn wallet_checkpoint_status_does_not_require_native_history() {
    global::set_local_chain_type(global::ChainTypes::AutomatedTesting);
    let dir = tempfile::tempdir().unwrap();
    let payments = super::Payments::create(dir.path(), Offline).unwrap();
    {
        let mut wallet = payments.wallet.lock();
        let backend = wallet.lc_provider().unwrap().wallet_inst().unwrap();
        let mut batch = backend.batch(payments.mask.as_ref()).unwrap();
        batch
            .save_last_scanned_block(grin_wallet_libwallet::ScannedBlockInfo {
                height: 100,
                hash: "11".repeat(32),
                start_pmmr_index: 1,
                last_pmmr_index: 200,
            })
            .unwrap();
        batch.commit().unwrap();
    }
    let snapshot = payments
        .status_snapshot([7; 32], "refreshing", None)
        .unwrap();
    assert_eq!(snapshot.native_height, 100);
    assert_eq!(snapshot.native_head, "11".repeat(32));
    assert_eq!(snapshot.scanned_pmmr_position, 200);
    assert!(snapshot.balance.is_none());
}

#[test]
fn malformed_withdrawal_intent_is_reported_in_status_without_blocking_startup() {
    global::set_local_chain_type(global::ChainTypes::AutomatedTesting);
    let dir = tempfile::tempdir().unwrap();
    let payments = super::Payments::create(dir.path(), Offline).unwrap();
    crate::secure_file::publish_atomic(
        &payments.directory.join("intent.json"),
        b"not a withdrawal",
        false,
    )
    .unwrap();
    let snapshot = payments
        .status_snapshot([7; 32], "refreshing", None)
        .unwrap();
    assert_eq!(
        snapshot.error.as_deref(),
        Some("decode withdrawal intent: expected ident at line 1 column 2")
    );
    assert!(snapshot.withdrawal.is_none());
}
