impl<C: NodeClient + 'static> Payments<C> {
    pub(crate) fn create(data: &std::path::Path, client: C) -> crate::Result<Self> {
        Self::create_with_passphrase(data, client, ZeroingString::from(""))
    }
    pub(crate) fn open(data: &std::path::Path, client: C) -> crate::Result<Self> {
        Self::open_with_passphrase(data, client, ZeroingString::from(""))
    }
}

use super::{wallet_mnemonic, wallet_restore, DirectNodeClient, Payments, WithdrawalResult};
use grin_core::{
    core::{hash::Hashed, Block, BlockHeader, Output, Transaction},
    global, pow,
};

use grin_core::core::{Transaction as NativeTransaction, TxKernel};
use grin_util::secp::pedersen::{Commitment, RangeProof};
use grin_util::ZeroingString;
use grin_wallet_libwallet::{
    api_impl::{foreign, owner},
    Error, NodeClient, NodeVersionInfo,
};
use std::collections::HashMap;
use std::sync::{
    atomic::{AtomicBool, AtomicUsize, Ordering},
    Arc,
};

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
fn wallet_seed_lifecycle_preserves_account_and_files_under_passphrases() {
    use crate::wallet::lifecycle::WalletSeed;

    global::set_local_chain_type(global::ChainTypes::AutomatedTesting);
    let dir = tempfile::tempdir().unwrap();
    let missing = dir.path().join("missing");
    assert!(wallet_mnemonic(&missing, ZeroingString::from("")).is_err());
    assert!(!missing.exists());

    let original = dir.path().join("original");
    let restored = dir.path().join("restored");
    let original_passphrase = || ZeroingString::from("original wallet passphrase");
    let restored_passphrase = || ZeroingString::from("restored wallet passphrase");
    let wallet =
        Payments::create_with_passphrase(&original, Offline, original_passphrase()).unwrap();
    let account = wallet.signer().unwrap().account();
    drop(wallet);

    assert!(Payments::open_with_passphrase(
        &original,
        Offline,
        ZeroingString::from("wrong passphrase"),
    )
    .is_err());
    assert!(Payments::open(&original, Offline).is_err());
    let wallet = Payments::open_with_passphrase(&original, Offline, original_passphrase()).unwrap();
    assert_eq!(wallet.signer().unwrap().account(), account);
    drop(wallet);

    assert!(wallet_mnemonic(&original, restored_passphrase()).is_err());
    let mnemonic = wallet_mnemonic(&original, original_passphrase()).unwrap();
    wallet_restore(&restored, mnemonic, restored_passphrase()).unwrap();
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        let metadata = std::fs::metadata(crate::wallet::seed_path(&restored)).unwrap();
        assert_eq!(metadata.permissions().mode() & 0o777, 0o600);
    }
    assert!(Payments::open_with_passphrase(&restored, Offline, original_passphrase()).is_err());
    let reopened =
        Payments::open_with_passphrase(&restored, Offline, restored_passphrase()).unwrap();
    assert_eq!(reopened.signer().unwrap().account(), account);
    let existing = dir.path().join("existing");
    let existing_wallet = crate::wallet::dir(&existing);
    std::fs::create_dir_all(&existing_wallet).unwrap();
    let mnemonic = || ZeroingString::from(format!("{}art", "abandon ".repeat(23)));
    let passphrase = || ZeroingString::from("restore test passphrase");
    // Grin Wallet 5.5.1 reads this seed file as the zero-entropy mnemonic.
    let fixture = br#"{
  "encrypted_seed": "c743df07b8b3d55d671eea46aae64eb6335f2c7020617d480c7ab42a41c9bb776fe70151002adfe2ac18c65a7b6e82c7",
  "salt": "0001020304050607",
  "nonce": "08090a0b0c0d0e0f10111213"
}"#;
    let seed = WalletSeed::from_mnemonic(&mnemonic()).unwrap();
    let salt = [0, 1, 2, 3, 4, 5, 6, 7];
    let nonce = [8, 9, 10, 11, 12, 13, 14, 15, 16, 17, 18, 19];
    assert_eq!(seed.encrypt(&passphrase(), salt, nonce).unwrap(), fixture);
    let imported = dir.path().join("imported");
    let seed_path = crate::wallet::seed_path(&imported);
    std::fs::create_dir_all(seed_path.parent().unwrap()).unwrap();
    crate::secure_file::publish_atomic(&seed_path, fixture, false).unwrap();
    assert_eq!(
        &*wallet_mnemonic(&imported, passphrase()).unwrap(),
        &*mnemonic()
    );

    assert!(wallet_restore(&existing, mnemonic(), passphrase()).is_err());
    assert!(std::fs::read_dir(&existing_wallet)
        .unwrap()
        .next()
        .is_none());

    let fresh = dir.path().join("fresh");
    wallet_restore(&fresh, mnemonic(), passphrase()).unwrap();
    let seed_path = crate::wallet::seed_path(&fresh);
    let before = std::fs::read(&seed_path).unwrap();
    assert!(wallet_restore(&fresh, mnemonic(), ZeroingString::from("replacement")).is_err());
    assert_eq!(std::fs::read(seed_path).unwrap(), before);
}

#[test]
fn coinbases_follow_reorgs_without_losing_pending_withdrawal_locks() {
    use crate::node::tests::{native_block, setup};
    use grin_chain::Options;
    use grin_wallet_libwallet::OutputStatus;

    let (node, signer, offline, dir) = setup();
    drop(offline);
    let chain = &node.chain;
    let client = direct_client(chain.clone());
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
        original = mine_reward(chain, &original, (reward.output, reward.kernel), &[]);
    }
    let maturity = global::coinbase_maturity();
    for child in 0..maturity as u32 {
        let block = native_block(&node, &original, 96_000 + child);
        original = block.header.clone();
        chain.process_block(block, Options::MINE).unwrap();
    }
    wallet.refresh(chain).unwrap();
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
    wallet.offer(1_000_000_000, false, None).unwrap();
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
    let replacement = mine_reward(chain, &replacement, (moved.output, moved.kernel), &[]);
    let tip = mine_reward(chain, &replacement, (locked.output, locked.kernel), &[]);
    assert_eq!(chain.head().unwrap().last_block_h, tip.hash());
    wallet.refresh(chain).unwrap();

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
    assert!(wallet.cancel(None).unwrap());
    let cancelled = read_output(locked);
    assert_eq!(cancelled.status, OutputStatus::Unspent);
    assert!(!cancelled.eligible_to_spend(tip.height, 1));
}

fn direct_client(chain: Arc<grin_chain::Chain>) -> DirectNodeClient {
    use grin_servers::common::adapters::{PoolToChainAdapter, PoolToNetAdapter};
    let pool = Arc::new(grin_util::RwLock::new(grin_pool::TransactionPool::new(
        Default::default(),
        Arc::new(PoolToChainAdapter::new()),
        Arc::new(PoolToNetAdapter::new(Default::default())),
    )));
    DirectNodeClient::new(chain, pool, Arc::default())
}

fn mine_reward(
    chain: &grin_chain::Chain,
    parent: &BlockHeader,
    reward: (Output, TxKernel),
    txs: &[Transaction],
) -> BlockHeader {
    let target = grin_core::consensus::next_difficulty(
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

fn fund_wallet<C: NodeClient + 'static>(chain: &grin_chain::Chain, wallet: &Payments<C>) {
    let signer = wallet.signer().unwrap();
    for _ in 0..6 {
        let reward = wallet
            .reward(&signer, grin_core::consensus::REWARD)
            .unwrap();
        mine_reward(
            chain,
            &chain.head_header().unwrap(),
            (reward.output, reward.kernel),
            &[],
        );
    }
    wallet.refresh(chain).unwrap();
}

fn mine_payment(chain: &grin_chain::Chain, tx: &Transaction) {
    let parent = chain.head_header().unwrap();
    let (keychain, path) = crate::node::tests::native_reward_key(100_000 + parent.height as u32);
    let reward = grin_core::libtx::reward::output(
        &keychain,
        &grin_core::libtx::ProofBuilder::new(&keychain),
        &path,
        tx.fee(),
        false,
    )
    .unwrap();
    mine_reward(chain, &parent, reward, std::slice::from_ref(tx));
}

// Simulate the post result while all wallet reads use the embedded chain.
#[derive(Clone)]
struct PostClient {
    direct: DirectNodeClient,
    posts: Arc<AtomicUsize>,
    blocked: Arc<AtomicBool>,
}

impl PostClient {
    fn new(chain: Arc<grin_chain::Chain>) -> Self {
        Self {
            direct: direct_client(chain),
            posts: Arc::default(),
            blocked: Arc::default(),
        }
    }
}

impl NodeClient for PostClient {
    fn node_url(&self) -> &str {
        self.direct.node_url()
    }
    fn set_node_url(&mut self, url: &str) {
        self.direct.set_node_url(url);
    }
    fn node_api_secret(&self) -> Option<String> {
        self.direct.node_api_secret()
    }
    fn set_node_api_secret(&mut self, secret: Option<String>) {
        self.direct.set_node_api_secret(secret);
    }
    fn post_tx(&self, _: &Transaction, _: bool) -> Result<(), Error> {
        if self.blocked.load(Ordering::SeqCst) {
            return Err(Error::ClientCallback("post blocked".into()));
        }
        self.posts.fetch_add(1, Ordering::SeqCst);
        Ok(())
    }
    fn get_version_info(&mut self) -> Option<NodeVersionInfo> {
        self.direct.get_version_info()
    }
    fn get_chain_tip(&self) -> Result<(u64, String), Error> {
        self.direct.get_chain_tip()
    }
    fn get_kernel(
        &mut self,
        excess: &Commitment,
        min: Option<u64>,
        max: Option<u64>,
    ) -> Result<Option<(TxKernel, u64, u64)>, Error> {
        self.direct.get_kernel(excess, min, max)
    }
    fn get_outputs_from_node(
        &self,
        outputs: Vec<Commitment>,
    ) -> Result<HashMap<Commitment, (String, u64, u64)>, Error> {
        self.direct.get_outputs_from_node(outputs)
    }
    fn get_outputs_by_pmmr_index(
        &self,
        start: u64,
        end: Option<u64>,
        max: u64,
    ) -> Result<(u64, u64, Vec<(Commitment, RangeProof, bool, u64, u64)>), Error> {
        self.direct.get_outputs_by_pmmr_index(start, end, max)
    }
    fn height_range_to_pmmr_indices(
        &self,
        start: u64,
        end: Option<u64>,
    ) -> Result<(u64, u64), Error> {
        self.direct.height_range_to_pmmr_indices(start, end)
    }
}

fn offer_receive_pack<S: NodeClient + 'static, R: NodeClient + 'static>(
    sender: &Payments<S>,
    receiver: &Payments<R>,
    amount: u64,
) -> (
    grin_wallet_libwallet::Slate,
    grin_wallet_libwallet::Slate,
    String,
) {
    let WithdrawalResult::AwaitingResponse {
        slatepack: offer, ..
    } = sender.offer(amount, false, None).unwrap()
    else {
        panic!("expected withdrawal offer");
    };
    let offer_slate = owner::slate_from_slatepack_message(
        sender.wallet.clone(),
        sender.mask.as_ref(),
        offer,
        vec![],
    )
    .unwrap();
    let reply = {
        let mut wallet = receiver.wallet.lock();
        let backend = wallet.lc_provider().unwrap().wallet_inst().unwrap();
        foreign::receive_tx(backend, receiver.mask.as_ref(), &offer_slate, None, false).unwrap()
    };
    let packed = owner::create_slatepack_message(
        receiver.wallet.clone(),
        receiver.mask.as_ref(),
        &reply,
        None,
        vec![],
    )
    .unwrap();
    (offer_slate, reply, packed)
}

#[test]
fn max_withdrawal_spends_the_largest_batch_at_the_weight_limit_without_change() {
    use grin_keychain::{ExtKeychain, Keychain};
    use grin_wallet_libwallet::{OutputData, OutputStatus};

    let (chain, _, dir) = crate::node::tests::test_chain(None);
    global::set_local_accept_fee_base(1);
    let wallet = Payments::create(dir.path(), direct_client(chain.clone())).unwrap();
    wallet.refresh(&chain).unwrap();
    let max_inputs = super::max_payment_inputs() as u32;
    assert!(
        grin_core::core::Transaction::weight_by_iok(u64::from(max_inputs), 1, 1)
            <= global::max_block_weight() / 2
    );
    assert!(
        grin_core::core::Transaction::weight_by_iok(u64::from(max_inputs) + 1, 1, 1)
            > global::max_block_weight() / 2
    );
    let value = |child| 1_000_000_000 + u64::from(child);
    wallet
        .with_backend(|backend| {
            let parent = backend.parent_key_id();
            let mut batch = backend.batch(wallet.mask.as_ref())?;
            for child in 0..=max_inputs {
                batch.save(OutputData {
                    root_key_id: parent.clone(),
                    key_id: ExtKeychain::derive_key_id(3, 0, 0, child, 0),
                    n_child: child,
                    mmr_index: None,
                    commit: None,
                    value: value(child),
                    status: OutputStatus::Unspent,
                    height: 0,
                    lock_height: 0,
                    is_coinbase: false,
                    tx_log_entry: None,
                })?;
            }
            batch.save_child_index(&parent, max_inputs + 1)?;
            batch.commit()?;
            Ok(())
        })
        .unwrap();

    let gross = (1..=max_inputs).map(value).sum::<u64>();
    let fee = grin_core::libtx::tx_fee(max_inputs as usize, 1, 1);
    assert_eq!(
        wallet.estimate(None).unwrap(),
        WithdrawalResult::Estimate {
            amount: gross - fee,
            fee,
            truncated: true
        },
    );
    assert!(wallet.load_intent().unwrap().is_none());
    assert!(wallet.offer(gross, true, Some(fee + 1)).is_err());
    let offer = wallet.offer(gross, true, Some(fee)).unwrap();
    assert_eq!(wallet.resume().unwrap(), offer);
    assert_eq!(wallet.offer(gross, true, Some(fee)).unwrap(), offer);
    let (intent, slate) = wallet.load_intent().unwrap().unwrap();
    assert_eq!(intent.amount, gross - fee);
    assert_eq!(slate.fee_fields.fee(), fee);
    wallet
        .with_backend(|backend| {
            let context = backend.get_private_context(wallet.mask.as_ref(), slate.id.as_bytes())?;
            assert_eq!(context.input_ids.len(), max_inputs as usize);
            assert!(context.output_ids.is_empty());
            let remaining: Vec<_> = backend
                .iter()?
                .filter(|output| output.status == OutputStatus::Unspent)
                .map(|output| output.value)
                .collect();
            assert_eq!(remaining, [value(0)]);
            Ok(())
        })
        .unwrap();
}

#[test]
fn withdrawal_round_trip_recovers_crashes_and_guards_stale_head() {
    use grin_wallet_libwallet::{retrieve_txs, SlateState, TxLogEntryType};

    global::set_local_accept_fee_base(1);
    let (chain, _, dir) = crate::node::tests::test_chain(None);
    let sender_dir = dir.path().join("sender");
    let client = PostClient::new(chain.clone());
    let mut sender = Payments::create(&sender_dir, client.clone()).unwrap();
    let receiver =
        Payments::create(&dir.path().join("receiver"), direct_client(chain.clone())).unwrap();
    fund_wallet(&chain, &sender);

    let amount = 1_000_000_000;
    let block = crate::node::tests::chain_block(&chain, &chain.head_header().unwrap(), 99_001);
    chain
        .process_block(block, grin_chain::Options::MINE)
        .unwrap();
    assert!(sender.offer(amount, false, None).is_err());
    assert!(sender.withdrawal().unwrap().is_none());
    sender.refresh(&chain).unwrap();

    let intent_path = sender.directory.join("intent.json");
    let entry = |sender: &Payments<PostClient>, slate: &grin_wallet_libwallet::Slate| {
        sender
            .with_backend(|backend| {
                let parent = backend.parent_key_id();
                Ok(
                    retrieve_txs(backend, None, Some(slate.id), None, Some(&parent), false)?
                        .remove(0),
                )
            })
            .unwrap()
    };

    // A crash after locking inputs but before publishing the offer leaves an orphan.
    sender.offer(amount, false, None).unwrap();
    let (_, orphan) = sender.load_intent().unwrap().unwrap();
    std::fs::remove_file(&intent_path).unwrap();
    drop(sender);
    sender = Payments::open(&sender_dir, client.clone()).unwrap();
    assert_eq!(sender.resume().unwrap(), WithdrawalResult::Idle);
    assert_eq!(
        entry(&sender, &orphan).tx_type,
        TxLogEntryType::TxSentCancelled
    );

    sender.offer(amount, false, None).unwrap();
    let (_, orphan) = sender.load_intent().unwrap().unwrap();
    std::fs::remove_file(&intent_path).unwrap();
    let (first, _, packed) = offer_receive_pack(&sender, &receiver, amount);
    assert_eq!(
        entry(&sender, &orphan).tx_type,
        TxLogEntryType::TxSentCancelled
    );
    let pending = sender.withdrawal().unwrap().unwrap();
    assert_eq!(pending.id, first.id.to_string());
    assert_eq!(pending.amount, amount);
    assert_eq!(pending.fee, first.fee_fields.fee());
    assert_eq!(
        sender.resume().unwrap(),
        sender.offer(amount, false, None).unwrap()
    );
    assert!(sender.finalize("invalid reply").is_err());
    assert_eq!(sender.withdrawal().unwrap(), Some(pending));

    client.blocked.store(true, Ordering::SeqCst);
    assert_eq!(
        sender.finalize(&packed).unwrap(),
        WithdrawalResult::Completed
    );
    assert!(!intent_path.exists());
    assert!(!sender.cancel(None).unwrap());
    assert_eq!(
        sender.finalize(&packed).unwrap(),
        WithdrawalResult::NoPendingWithdrawal
    );
    assert!(sender.rebroadcast().unwrap_err().1);
    assert_eq!(
        entry(&sender, &first).tx_slate_state,
        Some(SlateState::Standard3)
    );
    client.blocked.store(false, Ordering::SeqCst);
    sender.rebroadcast().unwrap();
    let first_tx = sender
        .stored_transaction(&first.id.to_string())
        .unwrap()
        .unwrap();
    assert!(super::is_signed(&first_tx));
    mine_payment(&chain, &first_tx);
    sender.refresh(&chain).unwrap();
    assert!(entry(&sender, &first).confirmed);

    let (_, reply, _) = offer_receive_pack(&sender, &receiver, amount);
    let intent = sender.load_intent().unwrap().unwrap().0;
    let pre_finalization_excess = entry(&sender, &reply).kernel_excess;
    // Interrupt the SDK after writing the signed transaction, before updating
    // its log entry and deleting the signing context.
    sender
        .with_backend(|backend| {
            let context = backend.get_private_context(sender.mask.as_ref(), reply.id.as_bytes())?;
            owner::finalize_tx(backend, sender.mask.as_ref(), &reply)?;
            let parent = backend.parent_key_id();
            let mut entry =
                retrieve_txs(backend, None, Some(reply.id), None, Some(&parent), false)?.remove(0);
            assert_ne!(entry.kernel_excess, pre_finalization_excess);
            entry.kernel_excess = pre_finalization_excess;
            entry.tx_slate_state = Some(SlateState::Standard1);
            let mut batch = backend.batch(sender.mask.as_ref())?;
            batch.save_tx_log_entry(entry, &parent)?;
            batch.save_private_context(reply.id.as_bytes(), &context)?;
            batch.commit()?;
            Ok(())
        })
        .unwrap();
    assert!(sender.cancel(None).is_err());
    drop(sender);
    sender = Payments::open(&sender_dir, client.clone()).unwrap();
    let before_posts = client.posts.load(Ordering::SeqCst);
    assert_eq!(sender.resume().unwrap(), WithdrawalResult::Completed);
    assert!(!intent_path.exists());
    assert_eq!(client.posts.load(Ordering::SeqCst), before_posts + 1);
    assert_eq!(
        entry(&sender, &reply).tx_slate_state,
        Some(SlateState::Standard3)
    );
    assert!(sender
        .with_backend(|backend| Ok(
            backend.get_private_context(sender.mask.as_ref(), reply.id.as_bytes())?
        ))
        .is_err());

    let tx = sender
        .stored_transaction(&reply.id.to_string())
        .unwrap()
        .unwrap();
    assert_eq!(
        entry(&sender, &reply).kernel_excess,
        Some(tx.kernels()[0].excess)
    );
    let stored_path = sender
        .directory
        .join("wallet_data/saved_txs")
        .join(format!("{}.grintx", reply.id));
    let signed_bytes = std::fs::read(&stored_path).unwrap();
    std::fs::write(&stored_path, b"invalid encoding").unwrap();
    assert!(!sender.rebroadcast().unwrap_err().1);
    std::fs::write(&stored_path, signed_bytes).unwrap();
    mine_payment(&chain, &tx);
    sender.refresh(&chain).unwrap();
    assert!(entry(&sender, &reply).confirmed);
    sender.save(&intent).unwrap();
    let before_posts = client.posts.load(Ordering::SeqCst);
    sender.rebroadcast().unwrap();
    assert!(!intent_path.exists());
    assert_eq!(client.posts.load(Ordering::SeqCst), before_posts);
    receiver.refresh(&chain).unwrap();
    let received = receiver.status_snapshot([7; 32], "ready", None).unwrap();
    assert_eq!(received.balance.unwrap().total, 2 * amount);

    sender
        .with_backend(|backend| {
            let parent = backend.parent_key_id();
            let mut batch = backend.batch(sender.mask.as_ref())?;
            batch.save_child_index(&parent, u32::MAX)?;
            batch.commit()?;
            Ok(())
        })
        .unwrap();
    let signer = sender.signer().unwrap();
    assert!(sender
        .reward(&signer, grin_core::consensus::REWARD)
        .is_err());
    assert!(sender.offer(amount, false, None).is_err());
    assert!(sender.withdrawal().unwrap().is_none());
}

#[test]
fn reorged_confirmed_withdrawal_keeps_its_coinbase_locked_and_rebroadcasts() {
    use crate::node::tests::{native_block, setup};
    use grin_chain::Options;
    use grin_wallet_libwallet::{OutputStatus, TxLogEntryType};

    let (node, signer, offline, dir) = setup();
    drop(offline);
    global::set_local_accept_fee_base(1);
    let chain = &node.chain;
    let client = PostClient::new(chain.clone());
    let sender = Payments::open(dir.path(), client.clone()).unwrap();
    let receiver =
        Payments::create(&dir.path().join("receiver"), direct_client(chain.clone())).unwrap();
    let reward = sender
        .reward(&signer, grin_core::consensus::REWARD)
        .unwrap();
    mine_reward(
        chain,
        &chain.head_header().unwrap(),
        (reward.output, reward.kernel),
        &[],
    );
    for child in 98_000..98_000 + global::coinbase_maturity() as u32 {
        let block = native_block(&node, &chain.head_header().unwrap(), child);
        chain.process_block(block, Options::MINE).unwrap();
    }
    sender.refresh(chain).unwrap();
    let output = |key: &grin_keychain::Identifier| {
        sender
            .with_backend(|backend| {
                Ok(backend
                    .iter()?
                    .find(|output| output.key_id == *key)
                    .unwrap())
            })
            .unwrap()
    };
    let scanned = chain.head_header().unwrap();
    let orphan = sender
        .reward(&signer, grin_core::consensus::REWARD)
        .unwrap();
    let height = mine_reward(chain, &scanned, (orphan.output, orphan.kernel), &[]).height;
    // The SDK committed the output, but refresh has yet to save the scan checkpoint.
    grin_wallet_libwallet::scan(
        sender.wallet.clone(),
        sender.mask.as_ref(),
        false,
        height,
        height,
        height,
        height,
        None,
        &None,
    )
    .unwrap();
    assert_eq!(output(&orphan.path).status, OutputStatus::Unspent);
    assert_eq!(output(&orphan.path).height, height);
    assert_eq!(
        sender
            .with_backend(|backend| Ok(backend.last_scanned_block()?.height))
            .unwrap(),
        scanned.height
    );
    let replacement = native_block(&node, &scanned, 98_103);
    let replacement_header = replacement.header.clone();
    chain.process_block(replacement, Options::MINE).unwrap();
    chain
        .process_block(
            native_block(&node, &replacement_header, 98_104),
            Options::MINE,
        )
        .unwrap();
    assert!(chain
        .get_unspent(orphan.output.commitment())
        .unwrap()
        .is_none());
    sender.refresh(chain).unwrap();
    assert_eq!(output(&orphan.path).status, OutputStatus::Spent);

    let fork = chain.head_header().unwrap();
    let (slate, _, packed) = offer_receive_pack(&sender, &receiver, 1_000_000_000);
    sender.finalize(&packed).unwrap();
    let tx = sender
        .stored_transaction(&slate.id.to_string())
        .unwrap()
        .unwrap();
    let canonical_kernel = || {
        chain
            .get_kernel_height(&tx.kernels()[0].excess, None, None)
            .unwrap()
    };
    assert_eq!(client.posts.load(Ordering::SeqCst), 1);
    mine_payment(chain, &tx);
    assert!(canonical_kernel().is_some());
    let entry = || {
        let (_, mut entries) = owner::retrieve_txs(
            sender.wallet.clone(),
            sender.mask.as_ref(),
            &None,
            false,
            None,
            Some(slate.id),
            None,
        )
        .unwrap();
        assert_eq!(entries.len(), 1);
        entries.remove(0)
    };
    let input_status = || output(&reward.path).status;
    sender.refresh(chain).unwrap();
    assert!(entry().confirmed);
    assert_eq!(input_status(), OutputStatus::Spent);
    let original_id = entry().id;
    let change_key = sender
        .with_backend(|backend| {
            Ok(backend
                .iter()?
                .find(|output| !output.is_coinbase && output.tx_log_entry == Some(original_id))
                .unwrap()
                .key_id)
        })
        .unwrap();
    sender.offer(1_000_000_000, false, None).unwrap();
    assert_eq!(output(&change_key).status, OutputStatus::Locked);
    assert!(sender.cancel(None).unwrap());
    assert_eq!(output(&change_key).status, OutputStatus::Unspent);
    assert!(output(&change_key)
        .tx_log_entry
        .is_some_and(|id| id != original_id));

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
    sender.refresh(chain).unwrap();
    assert!(!entry().confirmed);
    assert_eq!(entry().tx_type, TxLogEntryType::TxSent);
    assert_eq!(input_status(), OutputStatus::Locked);
    assert_eq!(output(&change_key).status, OutputStatus::Reverted);
    assert_eq!(output(&change_key).tx_log_entry, None);
    assert!(sender.offer(1_000_000_000, false, None).is_err());
    sender.rebroadcast().unwrap();
    assert_eq!(client.posts.load(Ordering::SeqCst), 2);
    mine_payment(chain, &tx);
    assert!(canonical_kernel().is_some());
    sender.refresh(chain).unwrap();
    assert!(entry().confirmed);
    assert_eq!(entry().tx_type, TxLogEntryType::TxSent);
    assert_eq!(input_status(), OutputStatus::Spent);
    assert_eq!(output(&change_key).status, OutputStatus::Unspent);
}

#[test]
fn interrupted_scan_reconciles_committed_outputs_for_each_parent() {
    use grin_keychain::{ExtKeychain, Keychain};
    use grin_util::ToHex;
    use grin_wallet_libwallet::{
        OutputData, OutputStatus, TxLogEntry, TxLogEntryType, WalletInitStatus,
    };

    global::set_local_chain_type(global::ChainTypes::AutomatedTesting);
    let (chain, _profile, dir) = crate::node::tests::test_chain(None);
    let client = direct_client(chain.clone());
    let original_dir = dir.path().join("original");
    let data = dir.path().join("interrupted");
    let original = Payments::create(&original_dir, client.clone()).unwrap();
    let signer = original.signer().unwrap();
    std::fs::create_dir_all(crate::wallet::dir(&data).join("wallet_data")).unwrap();
    std::fs::copy(
        crate::wallet::seed_path(&original_dir),
        crate::wallet::seed_path(&data),
    )
    .unwrap();
    drop(original);
    let wallet = Payments::open(&data, client.clone()).unwrap();
    assert_eq!(wallet.signer().unwrap().account(), signer.account());
    let value = grin_core::consensus::REWARD;
    let path = ExtKeychain::derive_key_id(3, 0, 0, 49, 0);
    let parent = path.parent_path();
    let reward = signer.reward(value, path.clone()).unwrap();
    let commit = reward.output.commitment();
    mine_reward(
        &chain,
        &chain.head_header().unwrap(),
        (reward.output, reward.kernel),
        &[],
    );
    assert!(wallet.reward(&signer, value).is_err());
    assert!(wallet.offer(1_000_000_000, false, None).is_err());
    let position = chain.get_unspent(commit).unwrap().unwrap().1;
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
    assert!(resumed.offer(1_000_000_000, false, None).is_err());
    resumed.refresh(&chain).unwrap();
    let recovered = resumed.status_snapshot([7; 32], "ready", None).unwrap();
    assert_eq!(recovered.balance.unwrap().total, value);
    let next = resumed.reward(&signer, value).unwrap();
    assert!(next.path.to_path().last_path_index() >= 50);
    assert_ne!(next.output.commitment(), commit);
    assert!(chain
        .get_unspent(next.output.commitment())
        .unwrap()
        .is_none());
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
