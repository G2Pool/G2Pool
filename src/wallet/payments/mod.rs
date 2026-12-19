use crate::status::wallet::Snapshot;
use anyhow::{anyhow, bail, Context, Result};
use grin_core::core::hash::Hashed;
use grin_keychain::{ExtKeychain, Identifier, Keychain, SwitchCommitmentType};
use grin_util::ToHex;
use grin_util::{secp::key::SecretKey, ZeroingString};
use grin_wallet_api::Owner;
use grin_wallet_impls::{DefaultLCProvider, DefaultWalletImpl, HTTPNodeClient};
use grin_wallet_libwallet::{
    InitTxArgs, NodeClient, OutputStatus, SlateState, TxLogEntryType, WalletBackend,
    WalletInitStatus, WalletInst, WalletLCProvider,
};
use serde::{Deserialize, Serialize};
use std::{
    collections::{HashMap, HashSet},
    fs::{self, OpenOptions},
    path::{Path, PathBuf},
    sync::{
        atomic::{AtomicBool, Ordering},
        Arc, Mutex, MutexGuard,
    },
    time::Duration,
};

pub mod cli;
mod direct;
mod worker;
pub use direct::DirectNodeClient;
pub use worker::{PaymentWorker, WorkerAction};

pub(crate) const MAX_SLATEPACK_BYTES: usize = 2_000_000;
const MAX_INTENT_BYTES: u64 = (2 * 6 * MAX_SLATEPACK_BYTES + 1024) as u64;
const MAX_STORED_TX_BYTES: u64 = 2_000_000;

pub type Wallet<C> = Arc<
    grin_util::Mutex<
        Box<dyn WalletInst<'static, DefaultLCProvider<C, ExtKeychain>, C, ExtKeychain>>,
    >,
>;
pub type DaemonPayments = Payments<crate::wallet::payments::DirectNodeClient>;
pub struct Payments<C: NodeClient + 'static> {
    pub wallet: Wallet<C>,
    pub owner: Owner<DefaultLCProvider<C, ExtKeychain>, C, ExtKeychain>,
    pub mask: Option<SecretKey>,
    directory: PathBuf,
    account: [u8; 33],
    child_indices_reconciled: AtomicBool,
    unpublished_rewards: Arc<Mutex<UnpublishedRewards>>,
    pending_catalogue: Arc<AtomicBool>,
    finder_reward: Mutex<Option<(crate::codec::Anchor, u64, super::Reward)>>,
}

#[derive(Default)]
pub(super) struct UnpublishedRewards {
    pub(super) entries: Vec<(u64, super::Reward)>,
    floors: HashMap<Identifier, u32>,
}

impl UnpublishedRewards {
    fn discard_below(&mut self, floors: HashMap<Identifier, u32>) {
        self.entries
            .retain(|(_, reward)| !reward_below_floor(reward, &floors));
        for (parent, floor) in floors {
            let previous = self.floors.entry(parent).or_default();
            *previous = (*previous).max(floor);
        }
    }
}

fn reward_below_floor(reward: &super::Reward, floors: &HashMap<Identifier, u32>) -> bool {
    floors
        .get(&reward.path.parent_path())
        .is_some_and(|&floor| reward.path.to_path().last_path_index() < floor)
}

pub(crate) struct RewardReservation {
    cache: Arc<Mutex<UnpublishedRewards>>,
    rewards: Vec<(u64, super::Reward)>,
    pending_catalogue: Arc<AtomicBool>,
}
impl RewardReservation {
    pub(crate) fn commit(mut self) {
        self.rewards.clear();
        self.pending_catalogue.store(false, Ordering::Release);
    }
}
impl Drop for RewardReservation {
    fn drop(&mut self) {
        if self.rewards.is_empty() {
            return;
        }
        if let Ok(mut cache) = self.cache.lock() {
            self.rewards
                .retain(|(_, reward)| !reward_below_floor(reward, &cache.floors));
            let limit = crate::codec::MAX_COUPON_ROWS * crate::codec::COUPON_LEAVES_PER_ROW;
            let room = limit
                .saturating_sub(cache.entries.len())
                .min(self.rewards.len());
            cache.entries.extend(self.rewards.drain(..room));
        }
    }
}
#[derive(Debug, thiserror::Error)]
#[error("{error}")]
struct RebroadcastError {
    error: anyhow::Error,
    retry: bool,
}
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum Phase {
    Locking,
    AwaitingResponse,
    Finalizing,
    ReadyToPost,
}
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Withdrawal {
    pub id: String,
    pub amount: u64,
    pub fee: u64,
    pub stage: Phase,
    pub outgoing: String,
}
#[derive(Serialize, Deserialize)]
struct Intent {
    id: String,
    amount: u64,
    stage: Phase,
    outgoing: String,
    finalized: Option<String>,
    response: Option<String>,
}
impl Intent {
    fn check_size(&self) -> Result<()> {
        if self.outgoing.len() > MAX_SLATEPACK_BYTES
            || self
                .response
                .as_ref()
                .is_some_and(|response| response.len() > MAX_SLATEPACK_BYTES)
        {
            bail!("payment Slatepack is too large");
        }
        Ok(())
    }
}
pub(crate) fn load_passphrase(path: Option<&Path>) -> crate::Result<ZeroingString> {
    let passphrase = if let Some(path) = path {
        let bytes = crate::secure_file::read_regular(path, 1024, true)?;
        let mut text = String::from_utf8(bytes)
            .map_err(|_| crate::Error::Invalid("wallet passphrase file must be UTF-8"))?;
        text.truncate(text.trim_end_matches(['\r', '\n']).len());
        text
    } else {
        String::new()
    };
    Ok(ZeroingString::from(passphrase))
}

fn offline_lifecycle(data: &Path) -> Result<DefaultLCProvider<HTTPNodeClient, ExtKeychain>> {
    // The lifecycle operations below only read and write local wallet files.
    let client = HTTPNodeClient::new("http://127.0.0.1:0", None, Duration::from_secs(1))?;
    let mut lifecycle = DefaultLCProvider::new(client);
    let directory = super::dir(data);
    lifecycle.set_top_level_directory(directory.to_str().context("non-UTF8 data directory")?)?;
    Ok(lifecycle)
}

pub(crate) fn wallet_mnemonic(data: &Path, passphrase: ZeroingString) -> Result<ZeroingString> {
    if !super::exists(data)? {
        bail!("Grin wallet seed is missing");
    }
    let mnemonic = offline_lifecycle(data)?.get_mnemonic(None, passphrase)?;
    if mnemonic.split_whitespace().count() != 24 {
        bail!("the wallet seed does not have a 24-word recovery phrase");
    }
    Ok(mnemonic)
}

pub(crate) fn wallet_restore(
    data: &Path,
    mnemonic: ZeroingString,
    passphrase: ZeroingString,
) -> Result<()> {
    let words: Vec<_> = mnemonic.split_whitespace().take(25).collect();
    if words.len() != 24 {
        bail!("enter a 24-word wallet recovery phrase");
    }
    let phrase = ZeroingString::from(words.join(" "));
    drop(mnemonic);
    let mut lifecycle = offline_lifecycle(data)?;
    lifecycle
        .validate_mnemonic(phrase.clone())
        .context("invalid 24-word wallet recovery phrase")?;

    let mut builder = fs::DirBuilder::new();
    #[cfg(unix)]
    {
        use std::os::unix::fs::DirBuilderExt;
        builder.mode(0o700);
    }
    builder.recursive(true).create(data)?;
    let lock_path = data.join("node.lock");
    let lock = crate::secure_file::open_lock(&lock_path)?;
    fs2::FileExt::try_lock_exclusive(&lock).context("another node owns this data directory")?;

    let directory = super::dir(data);
    match builder.recursive(false).create(&directory) {
        Ok(()) => {}
        Err(error) if error.kind() == std::io::ErrorKind::AlreadyExists => {
            bail!("refusing to restore into an existing wallet directory");
        }
        Err(error) => return Err(error.into()),
    }
    let result = (|| {
        lifecycle.create_wallet(None, Some(phrase), 32, passphrase, false)?;
        sync_seed(data)?;
        crate::secure_file::sync_directory(&directory)?;
        crate::secure_file::sync_directory(data)?;
        Ok(())
    })();
    if result.is_err() {
        fs::remove_dir_all(&directory).context("removing incomplete wallet restore")?;
    }
    result
}

fn sync_seed(data: &Path) -> Result<()> {
    let seed = super::seed_path(data);
    let mut options = OpenOptions::new();
    options.write(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        options.custom_flags(libc::O_NOFOLLOW | libc::O_NONBLOCK);
    }
    let file = options.open(&seed)?;
    if !file.metadata()?.is_file() {
        bail!("Grin wallet seed must be a regular file");
    }
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        file.set_permissions(fs::Permissions::from_mode(0o600))?;
    }
    file.sync_all()?;
    crate::secure_file::sync_directory(seed.parent().context("wallet seed parent")?)?;
    Ok(())
}

impl<C: NodeClient + 'static> Payments<C> {
    #[cfg(test)]
    pub fn create(data: &Path, client: C) -> Result<Self> {
        Self::create_with_passphrase(data, client, ZeroingString::from(""))
    }
    #[cfg(test)]
    pub fn open(data: &Path, client: C) -> Result<Self> {
        Self::open_with_passphrase(data, client, ZeroingString::from(""))
    }
    pub fn create_with_passphrase(data: &Path, client: C, passphrase: ZeroingString) -> Result<Self> {
        Self::initialize(data, client, true, passphrase)
    }
    pub fn open_with_passphrase(data: &Path, client: C, passphrase: ZeroingString) -> Result<Self> {
        Self::initialize(data, client, false, passphrase)
    }
    fn initialize(data: &Path, client: C, create: bool, passphrase: ZeroingString) -> Result<Self> {
        let directory = super::dir(data);
        fs::create_dir_all(&directory)?;
        let meta = fs::symlink_metadata(&directory)?;
        if !meta.is_dir() || meta.file_type().is_symlink() {
            bail!("invalid wallet directory");
        }
        #[cfg(unix)]
        fs::set_permissions(&directory, {
            use std::os::unix::fs::PermissionsExt;
            fs::Permissions::from_mode(0o700)
        })?;
        let mut wallet = Box::new(DefaultWalletImpl::<C>::new(client)?)
            as Box<dyn WalletInst<'static, DefaultLCProvider<C, ExtKeychain>, C, ExtKeychain>>;
        let lc = wallet.lc_provider()?;
        lc.set_top_level_directory(directory.to_str().context("non-UTF8 data directory")?)?;
        if create {
            if lc.wallet_exists(None)? {
                bail!("Grin wallet already exists");
            }
            if fs::read_dir(&directory)?.next().is_some() {
                bail!("refusing to create a new seed in an existing wallet directory");
            }
            lc.create_wallet(None, None, 32, passphrase.clone(), false)?;
            sync_seed(data)?;
        } else if !lc.wallet_exists(None)? {
            bail!("Grin wallet seed missing; refusing to generate a replacement");
        }
        let mask = lc.open_wallet(None, passphrase, true, false)?;
        let backend = lc.wallet_inst()?;
        let signer = super::Signer::from_keychain(backend.keychain(mask.as_ref())?)?;
        let account = signer.account();
        let child_indices_reconciled = !Self::init_scan_pending(backend)?;
        if child_indices_reconciled {
            Self::reconcile_child_indices(backend, mask.as_ref())?;
        }
        let wallet = Arc::new(grin_util::Mutex::new(wallet));
        let (status_send, _status_receive) = std::sync::mpsc::channel();
        let owner = Owner::new(
            wallet.clone(),
            Some(status_send),
            directory.join("grin-wallet.toml"),
        );
        Ok(Self {
            wallet,
            owner,
            mask,
            directory,
            account,
            child_indices_reconciled: AtomicBool::new(child_indices_reconciled),
            unpublished_rewards: Arc::default(),
            pending_catalogue: Arc::default(),
            finder_reward: Mutex::new(None),
        })
    }
    pub fn signer(&self) -> Result<super::Signer> {
        let mut lock = self.wallet.lock();
        let backend = lock.lc_provider()?.wallet_inst()?;
        Ok(super::Signer::from_keychain(
            backend.keychain(self.mask.as_ref())?,
        )?)
    }
    fn init_scan_pending(backend: &mut WalletBackend<C, ExtKeychain>) -> Result<bool> {
        Ok(match backend.init_status()? {
            WalletInitStatus::InitNeedsScanning => true,
            WalletInitStatus::InitComplete => backend.last_scanned_block()?.hash.is_empty(),
            WalletInitStatus::InitNoScanning => false,
        })
    }

    fn reconcile_child_indices(
        backend: &mut WalletBackend<C, ExtKeychain>,
        mask: Option<&SecretKey>,
    ) -> Result<HashMap<Identifier, u32>> {
        // The SDK commits recovered outputs before committing their child counters.
        // A resumed scan skips those rows, so recover the floors from every status.
        let mut floors = HashMap::<Identifier, u32>::new();
        for output in backend.iter()? {
            let next = output
                .n_child
                .checked_add(1)
                .context("wallet derivation capacity exhausted")?;
            let floor = floors.entry(output.root_key_id).or_default();
            *floor = (*floor).max(next);
        }
        let mut updates = Vec::new();
        for (parent, &floor) in &floors {
            if floor > backend.current_child_index(parent)? {
                updates.push((parent, floor));
            }
        }
        if !updates.is_empty() {
            let mut batch = backend.batch(mask)?;
            for (parent, floor) in updates {
                batch.save_child_index(parent, floor)?;
            }
            batch.commit()?;
        }
        Ok(floors)
    }

    fn require_child_indices_reconciled(&self) -> Result<()> {
        if !self.child_indices_reconciled.load(Ordering::Acquire) {
            bail!("Grin wallet scan and child index reconciliation are incomplete");
        }
        Ok(())
    }

    fn require_allocation_ready(
        &self,
        backend: &mut WalletBackend<C, ExtKeychain>,
    ) -> Result<(Identifier, u32)> {
        if Self::init_scan_pending(backend)? {
            bail!("Grin wallet initialization scan is incomplete");
        }
        self.require_child_indices_reconciled()?;
        let parent = backend.parent_key_id();
        let index = backend.current_child_index(&parent)?;
        if index == u32::MAX {
            bail!("wallet derivation capacity exhausted");
        }
        Ok((parent, index))
    }
    pub(super) fn refresh(&self) -> Result<()> {
        let tip = {
            let mut lock = self.wallet.lock();
            let backend = lock.lc_provider()?.wallet_inst()?;
            let tip = backend.w2n_client().get_chain_tip()?;
            self.reconcile_coinbases(backend, &tip)?;
            tip
        };
        let (updated, _) = self
            .owner
            .retrieve_summary_info(self.mask.as_ref(), true, 1)?;
        if !updated {
            bail!("wallet refresh could not validate the native chain");
        }
        if !self.child_indices_reconciled.load(Ordering::Acquire) {
            // Both reward caches can be held by callers that are about to allocate.
            let mut rewards = self.unpublished_rewards(self.account)?;
            let mut finder = self.finder_reward.lock().unwrap_or_else(|e| e.into_inner());
            let mut lock = self.wallet.lock();
            let backend = lock.lc_provider()?.wallet_inst()?;
            if Self::init_scan_pending(backend)? {
                bail!("Grin wallet initialization scan is incomplete");
            }
            let floors = Self::reconcile_child_indices(backend, self.mask.as_ref())?;
            Self::discard_rewards_below(&mut rewards, &mut finder, floors);
            self.child_indices_reconciled.store(true, Ordering::Release);
            if backend.w2n_client().get_chain_tip()? != tip {
                bail!("Grin head changed during wallet refresh");
            }
            return Ok(());
        }
        let mut lock = self.wallet.lock();
        let backend = lock.lc_provider()?.wallet_inst()?;
        if Self::init_scan_pending(backend)? {
            bail!("Grin wallet initialization scan is incomplete");
        }
        if backend.w2n_client().get_chain_tip()? != tip {
            bail!("Grin head changed during wallet refresh");
        }
        Ok(())
    }

    fn discard_rewards_below(
        rewards: &mut UnpublishedRewards,
        finder: &mut Option<(crate::codec::Anchor, u64, super::Reward)>,
        floors: HashMap<Identifier, u32>,
    ) {
        if finder
            .as_ref()
            .is_some_and(|(_, _, reward)| reward_below_floor(reward, &floors))
        {
            *finder = None;
        }
        rewards.discard_below(floors);
    }
    fn reconcile_coinbases(
        &self,
        backend: &mut WalletBackend<C, ExtKeychain>,
        tip: &(u64, String),
    ) -> Result<()> {
        use grin_util::secp::pedersen::Commitment;

        // The SDK refresh skips confirmed coinbase logs, and its PMMR scan
        // matches existing rows by commitment without updating maturity or position.
        let keychain = backend.keychain(self.mask.as_ref())?;
        let recorded = backend
            .iter()?
            .filter(|output| output.is_coinbase && output.status != OutputStatus::Unconfirmed)
            .map(|output| {
                let commitment = match &output.commit {
                    Some(hex) => {
                        let bytes = grin_util::from_hex(hex).map_err(anyhow::Error::msg)?;
                        Commitment(
                            bytes
                                .try_into()
                                .map_err(|_| anyhow!("invalid wallet commitment"))?,
                        )
                    }
                    None => keychain.commit(
                        output.value,
                        &output.key_id,
                        SwitchCommitmentType::Regular,
                    )?,
                };
                Ok((commitment, output))
            })
            .collect::<Result<Vec<_>>>()?;
        if recorded.is_empty() {
            return Ok(());
        }
        let canonical = backend
            .w2n_client()
            .get_outputs_from_node(recorded.iter().map(|(commitment, _)| *commitment).collect())?;
        let affected: HashSet<_> = recorded
            .iter()
            .filter(|(commitment, output)| {
                output.status == OutputStatus::Spent && canonical.contains_key(commitment)
            })
            .filter_map(|(_, output)| {
                output
                    .tx_log_entry
                    .map(|id| (output.root_key_id.clone(), id))
            })
            .collect();
        let mut pending = HashSet::new();
        let mut reverted = HashMap::new();
        if !affected.is_empty() {
            let mut client = backend.w2n_client().clone();
            for entry in backend.tx_log_iter()? {
                let mut entry = entry?;
                let key = (entry.parent_key_id.clone(), entry.id);
                if !affected.contains(&key) {
                    continue;
                }
                match entry.tx_type {
                    TxLogEntryType::TxSent if entry.confirmed => {
                        let excess = entry
                            .kernel_excess
                            .context("confirmed withdrawal has no kernel excess")?;
                        if client.get_kernel(&excess, None, None)?.is_some() {
                            continue;
                        }
                        // The SDK reserves TxReverted for incoming transactions.
                        entry.confirmed = false;
                        entry.confirmation_ts = None;
                        reverted.insert(key.clone(), entry);
                    }
                    TxLogEntryType::TxSent | TxLogEntryType::TxReverted if !entry.confirmed => {}
                    _ => continue,
                }
                pending.insert(key);
            }
        }
        let mut updates = Vec::new();
        for (commitment, mut output) in recorded {
            let old_index = output.mmr_index;
            if let Some((_, height, position)) = canonical.get(&commitment) {
                let lock_height = height + grin_core::global::coinbase_maturity();
                if output.height == *height
                    && output.lock_height == lock_height
                    && old_index == Some(*position)
                    && matches!(output.status, OutputStatus::Unspent | OutputStatus::Locked)
                {
                    continue;
                }
                if output.status == OutputStatus::Spent {
                    let locked = output
                        .tx_log_entry
                        .is_some_and(|id| pending.contains(&(output.root_key_id.clone(), id)));
                    output.status = if locked {
                        OutputStatus::Locked
                    } else {
                        OutputStatus::Unspent
                    };
                } else if output.status != OutputStatus::Locked {
                    output.mark_unspent();
                }
                output.height = *height;
                output.lock_height = lock_height;
                output.mmr_index = Some(*position);
            } else if output.status == OutputStatus::Unspent {
                output.mark_spent();
            } else {
                continue;
            }
            updates.push((old_index, output));
        }
        if !reverted.is_empty() {
            let mut spent = Vec::new();
            for mut output in backend.iter()?.filter(|output| {
                !output.is_coinbase
                    && output
                        .tx_log_entry
                        .is_some_and(|id| reverted.contains_key(&(output.root_key_id.clone(), id)))
            }) {
                match output.status {
                    OutputStatus::Unspent => {
                        // Let the SDK reconfirm the send when its change reappears.
                        output.mark_reverted();
                        updates.push((output.mmr_index, output));
                    }
                    OutputStatus::Spent => {
                        let commitment = keychain.commit(
                            output.value,
                            &output.key_id,
                            SwitchCommitmentType::Regular,
                        )?;
                        spent.push((commitment, output));
                    }
                    _ => {}
                }
            }
            if !spent.is_empty() {
                let restored = backend.w2n_client().get_outputs_from_node(
                    spent.iter().map(|(commitment, _)| *commitment).collect(),
                )?;
                for (commitment, mut output) in spent {
                    if let Some((_, height, position)) = restored.get(&commitment) {
                        let old_index = output.mmr_index;
                        output.status = OutputStatus::Locked;
                        output.height = *height;
                        output.mmr_index = Some(*position);
                        updates.push((old_index, output));
                    }
                }
            }
        }
        if &backend.w2n_client().get_chain_tip()? != tip {
            bail!("Grin head changed during coinbase reconciliation");
        }
        if !updates.is_empty() {
            let mut batch = backend.batch(self.mask.as_ref())?;
            for ((parent, _), entry) in reverted {
                batch.save_tx_log_entry(entry, &parent)?;
            }
            for (old_index, output) in updates {
                // The SDK keys outputs by both derivation path and one-based PMMR index.
                if old_index != output.mmr_index {
                    batch.delete(&output.key_id, &old_index)?;
                }
                batch.save(output)?;
            }
            batch.commit()?;
        }
        Ok(())
    }
    fn rebroadcast(&self) -> Result<(), RebroadcastError> {
        let (_, pending) = self
            .owner
            .retrieve_txs(
                self.mask.as_ref(),
                false,
                None,
                None,
                Some(grin_wallet_libwallet::RetrieveTxQueryArgs {
                    include_outstanding_only: Some(true),
                    exclude_cancelled: Some(true),
                    ..Default::default()
                }),
            )
            .map_err(|error| RebroadcastError {
                error: error.into(),
                retry: false,
            })?;
        let mut first_error = None;
        let mut retry = false;
        for entry in pending {
            if !matches!(
                entry.tx_type,
                grin_wallet_libwallet::TxLogEntryType::TxSent
                    | grin_wallet_libwallet::TxLogEntryType::TxReverted
            ) {
                continue;
            }
            let id = entry.id;
            let result = self.recover_signed_transaction(entry).and_then(|signed| {
                if let Some(slate) = signed {
                    self.owner
                        .post_tx(self.mask.as_ref(), &slate, false)
                        .inspect_err(|error| {
                            // DirectNodeClient wraps mempool failures in ClientCallback.
                            retry |=
                                matches!(error, grin_wallet_libwallet::Error::ClientCallback(_));
                        })?;
                    self.reconcile_posted_intent(&slate)?;
                }
                Ok(())
            });
            if let Err(error) = result {
                first_error.get_or_insert_with(|| anyhow!("withdrawal {id}: {error}"));
            }
        }
        // A restart may find this transaction already confirmed, so it no
        // longer appears in the outstanding rebroadcast set.
        if let Err(error) = self.reconcile_confirmed_intent() {
            first_error.get_or_insert(error);
        }
        match first_error {
            Some(error) => Err(RebroadcastError { error, retry }),
            None => Ok(()),
        }
    }
    fn reconcile_confirmed_intent(&self) -> Result<()> {
        let Some((intent, original)) = self.load_intent()? else {
            return Ok(());
        };
        if !matches!(intent.stage, Phase::Finalizing | Phase::ReadyToPost) {
            return Ok(());
        }
        let (_, entries) =
            self.owner
                .retrieve_txs(self.mask.as_ref(), false, None, Some(original.id), None)?;
        if let Some(entry) = entries
            .into_iter()
            .find(|entry| entry.confirmed && entry.tx_type == TxLogEntryType::TxSent)
        {
            let slate = self
                .recover_signed_transaction(entry)?
                .context("confirmed SDK transaction is missing or unsigned")?;
            self.reconcile_posted_intent(&slate)?;
        }
        Ok(())
    }
    fn recover_signed_transaction(
        &self,
        mut entry: grin_wallet_libwallet::TxLogEntry,
    ) -> Result<Option<grin_wallet_libwallet::Slate>> {
        let id = entry
            .tx_slate_id
            .context("signed Grin transaction has no slate ID")?;
        let Some(slate) = self.stored_transaction(&id.to_string())? else {
            if entry.tx_slate_state == Some(SlateState::Standard3) {
                bail!("signed Grin transaction is missing");
            }
            return Ok(None);
        };
        if is_signed(&slate) {
            // Report unreadable intents during cleanup while still rebroadcasting saved sends.
            if let Ok(Some((intent, original))) = self.load_intent() {
                self.prepare_signed_intent(intent, original, &slate)?;
            }
            let excess = slate.tx_or_err()?.kernels()[0].excess;
            if entry.kernel_excess != Some(excess)
                || entry.tx_slate_state != Some(SlateState::Standard3)
            {
                entry.kernel_excess = Some(excess);
                entry.tx_slate_state = Some(SlateState::Standard3);
                let parent = entry.parent_key_id.clone();
                let mut wallet = self.wallet.lock();
                let backend = wallet.lc_provider()?.wallet_inst()?;
                let mut batch = backend.batch(self.mask.as_ref())?;
                batch.save_tx_log_entry(entry, &parent)?;
                batch.delete_private_context(id.as_bytes())?;
                batch.commit()?;
            }
            return Ok(Some(slate));
        }
        Ok(None)
    }
    fn prepare_signed_intent(
        &self,
        mut intent: Intent,
        original: grin_wallet_libwallet::Slate,
        slate: &grin_wallet_libwallet::Slate,
    ) -> Result<()> {
        use grin_core::core::KernelFeatures;

        if intent.id != slate.id.to_string()
            || !matches!(intent.stage, Phase::Finalizing | Phase::ReadyToPost)
        {
            return Ok(());
        }
        let tx = slate.tx_or_err()?;
        let hash = tx.hash().to_hex();
        if intent.stage == Phase::Finalizing {
            let packed = intent
                .response
                .as_deref()
                .context("missing saved payment response")?;
            let mut response = self.decode_response(packed, &intent, &original)?;
            Self::check_response(&response, &original)?;
            let recipient = &response.tx_or_err()?.outputs()[0];
            if !tx.outputs().contains(recipient) {
                bail!("stored finalized transaction does not match payment intent");
            }
            // The SDK assigns the requested slate ID to the file it reads. Verify
            // the stored kernel against the combined sender and recipient keys.
            response.participant_data.extend(original.participant_data);
            let expected = response.calc_excess(&grin_util::static_secp_instance().lock())?;
            let kernel = &tx.kernels()[0];
            if kernel.excess != expected
                || kernel.features
                    != (KernelFeatures::Plain {
                        fee: original.fee_fields,
                    })
            {
                bail!("stored finalized transaction does not match payment intent");
            }
            intent.finalized.get_or_insert_with(|| hash.clone());
        }
        if intent.finalized.as_ref() != Some(&hash) {
            bail!("stored finalized transaction does not match payment intent");
        }
        if intent.stage == Phase::Finalizing {
            intent.stage = Phase::ReadyToPost;
            self.save(&intent)?;
        }
        Ok(())
    }
    fn reconcile_posted_intent(&self, slate: &grin_wallet_libwallet::Slate) -> Result<()> {
        let Some((intent, _)) = self.load_intent()? else {
            return Ok(());
        };
        if intent.id != slate.id.to_string() || intent.stage != Phase::ReadyToPost {
            return Ok(());
        }
        // Posting an SDK transaction completes only its matching signed handoff.
        // Never clear another withdrawal or an unsigned/signing recovery state.
        if intent.finalized.as_ref() != Some(&slate.tx_or_err()?.hash().to_hex()) {
            bail!("stored finalized transaction does not match payment intent");
        }
        self.clear_intent()
    }
    pub(super) fn unpublished_rewards(
        &self,
        account: [u8; 33],
    ) -> crate::Result<MutexGuard<'_, UnpublishedRewards>> {
        if account != self.account {
            return Err(crate::Error::Invalid("reward signer account"));
        }
        self.unpublished_rewards
            .lock()
            .map_err(|_| crate::Error::Invalid("unpublished rewards poisoned"))
    }

    pub(super) fn hold_unpublished_rewards(
        &self,
        rewards: Vec<(u64, super::Reward)>,
    ) -> RewardReservation {
        RewardReservation {
            cache: self.unpublished_rewards.clone(),
            rewards,
            pending_catalogue: self.pending_catalogue.clone(),
        }
    }

    pub(super) fn wait_for_catalogue_recovery(&self) {
        self.pending_catalogue.store(true, Ordering::Release);
    }

    pub(crate) fn catalogue_recovery_pending(&self) -> bool {
        self.pending_catalogue.load(Ordering::Acquire)
    }

    fn require_catalogue_ready(&self) -> Result<()> {
        if self.catalogue_recovery_pending() {
            bail!("wallet is waiting to recover its coupon catalogue");
        }
        Ok(())
    }

    pub(super) fn preserve_catalogue_derivation(
        &self,
        account: [u8; 33],
        floor: u32,
        recovered_floor: Option<u32>,
    ) -> crate::Result<()> {
        let mut rewards = self.unpublished_rewards(account)?;
        let mut finder = self.finder_reward.lock().unwrap_or_else(|e| e.into_inner());
        (|| -> Result<()> {
            let mut lock = self.wallet.lock();
            let backend = lock.lc_provider()?.wallet_inst()?;
            let parent = WalletBackend::<C, ExtKeychain>::default_path();
            let next = backend.current_child_index(&parent)?;
            let invalidate_below = if next < floor {
                let mut batch = backend.batch(self.mask.as_ref())?;
                batch.save_child_index(&parent, floor)?;
                batch.commit()?;
                Some(floor)
            } else {
                recovered_floor
            };
            if let Some(floor) = invalidate_below {
                // A draft may have reserved proofs before these keys were recovered.
                Self::discard_rewards_below(
                    &mut rewards,
                    &mut finder,
                    HashMap::from([(parent, floor)]),
                );
            }
            Ok(())
        })()
        .map_err(|error| crate::Error::NativeUnavailable(format!("catalogue derivation: {error}")))
    }

    pub(super) fn catalogue_next_child(&self) -> crate::Result<u32> {
        (|| -> Result<u32> {
            let mut lock = self.wallet.lock();
            let backend = lock.lc_provider()?.wallet_inst()?;
            Ok(backend.current_child_index(&WalletBackend::<C, ExtKeychain>::default_path())?)
        })()
        .map_err(|error| crate::Error::NativeUnavailable(format!("catalogue derivation: {error}")))
    }

    pub(super) fn prepare_unpublished_rewards(
        &self,
        signer: &super::Signer,
        amounts: &[u64],
        mut check: impl FnMut() -> crate::Result<()>,
    ) -> crate::Result<MutexGuard<'_, UnpublishedRewards>> {
        let mut rewards = self.unpublished_rewards(signer.account())?;
        self.require_child_indices_reconciled()
            .map_err(|error| crate::Error::NativeUnavailable(error.to_string()))?;
        let entries = &mut rewards.entries;
        let mut missing = amounts.to_vec();
        for (value, _) in entries.iter() {
            if let Some(index) = missing.iter().position(|needed| needed == value) {
                missing.swap_remove(index);
            }
        }
        let paths = self.reserve_reward_paths(missing.len())?;
        let mut work = missing.iter().copied().zip(paths);
        // Limit catalogue generation to one helper and leave CPU capacity
        // for Grin and pool recovery. Only this thread checks the native view.
        let parallel = std::thread::available_parallelism().is_ok_and(|cpus| cpus.get() > 2);
        let build = |(value, path)| signer.reward(value, path).map(|reward| (value, reward));
        while let Some(first) = work.next() {
            check()?;
            let second = if parallel { work.next() } else { None };
            let Some(second) = second else {
                entries.push(build(first)?);
                continue;
            };
            let (first, second) = std::thread::scope(|scope| {
                let worker = scope.spawn(|| build(second));
                (
                    build(first),
                    worker.join().expect("reward proof worker panicked"),
                )
            });
            // Keep a successful proof even if building its peer failed.
            let first = first.map(|reward| entries.push(reward));
            let second = second.map(|reward| entries.push(reward));
            first.and(second)?;
        }
        check()?;
        for (used, &value) in amounts.iter().enumerate() {
            let offset = entries[used..]
                .iter()
                .position(|(amount, _)| *amount == value)
                .ok_or(crate::Error::Invalid("unpublished reward count"))?;
            entries.swap(used, used + offset);
        }
        Ok(rewards)
    }

    pub(super) fn reserve_reward_paths(&self, count: usize) -> crate::Result<Vec<Identifier>> {
        if count == 0 {
            return Ok(Vec::new());
        }
        let (mut path, child, indices) = (|| -> Result<_> {
            let mut lock = self.wallet.lock();
            let backend = lock.lc_provider()?.wallet_inst()?;
            let (parent, start) = self.require_allocation_ready(backend)?;
            let end = start
                .checked_add(u32::try_from(count)?)
                .context("wallet derivation capacity exhausted")?;
            let mut path = parent.to_path();
            let child = usize::from(path.depth);
            if child >= path.path.len() {
                bail!("wallet derivation path is full");
            }
            path.depth += 1;
            // Use the same default allocator as Grin's change outputs.
            // Commit every reservation before any proof can leave the wallet.
            let mut batch = backend.batch(self.mask.as_ref())?;
            batch.save_child_index(&parent, end)?;
            batch.commit()?;
            Ok((path, child, start..end))
        })()
        .map_err(|error| crate::Error::NativeUnavailable(format!("reward key: {error}")))?;
        Ok(indices
            .map(|index| {
                path.path[child] = index.into();
                Identifier::from_path(&path)
            })
            .collect())
    }
    pub fn reward(&self, signer: &super::Signer, value: u64) -> crate::Result<super::Reward> {
        self.require_catalogue_ready()
            .map_err(|error| crate::Error::NativeUnavailable(error.to_string()))?;
        let path = self
            .reserve_reward_paths(1)?
            .pop()
            .expect("one reward path");
        signer.reward(value, path)
    }
    pub(crate) fn finder_reward(
        &self,
        signer: &super::Signer,
        anchor: &crate::codec::Anchor,
        value: u64,
    ) -> crate::Result<super::Reward> {
        if signer.account() != self.account {
            return Err(crate::Error::Invalid("finder signer and wallet differ"));
        }
        let mut cached = self.finder_reward.lock().unwrap_or_else(|e| e.into_inner());
        self.require_child_indices_reconciled()
            .map_err(|error| crate::Error::NativeUnavailable(error.to_string()))?;
        if let Some((parent, amount, reward)) = cached.as_ref() {
            if parent == anchor && *amount == value {
                return Ok(reward.clone());
            }
        }
        // Every job using this reward extends the same native parent. Only
        // one of those sibling blocks can pay it on a given Grin chain.
        let reward = self.reward(signer, value)?;
        *cached = Some((anchor.clone(), value, reward.clone()));
        Ok(reward)
    }
    #[cfg(test)]
    pub(crate) fn forget_finder_reward(&self) {
        self.finder_reward
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .take();
    }
    pub(super) fn status_snapshot(
        &self,
        profile: [u8; 32],
        state: &str,
        error: Option<String>,
    ) -> Result<Snapshot> {
        let scanned = {
            let mut lock = self.wallet.lock();
            lock.lc_provider()?.wallet_inst()?.last_scanned_block()?
        };
        let head = if scanned.hash.is_empty() {
            None
        } else {
            let hash = grin_core::core::hash::Hash::from_hex(&scanned.hash)?;
            Some((scanned.height, crate::native::hash_bytes(hash)))
        };
        let balance = if state == "ready" {
            let (_, info) = self
                .owner
                .retrieve_summary_info(self.mask.as_ref(), false, 1)?;
            let (_, outputs) =
                self.owner
                    .retrieve_outputs(self.mask.as_ref(), false, false, None)?;
            Some((info, outputs.len()))
        } else {
            None
        };
        let mut snapshot = crate::status::wallet::snapshot(
            &self.account,
            &profile,
            head,
            scanned.last_pmmr_index,
            state,
            balance,
            error,
        );
        match self.withdrawal() {
            Ok(withdrawal) => snapshot.withdrawal = withdrawal,
            Err(error) => {
                snapshot.error.get_or_insert_with(|| format!("{error:#}"));
            }
        }
        Ok(snapshot)
    }
    fn stored_transaction(&self, id: &str) -> Result<Option<grin_wallet_libwallet::Slate>> {
        let id = id.parse()?;
        let path = self
            .directory
            .join("wallet_data/saved_txs")
            .join(format!("{id}.grintx"));
        let bytes = match crate::secure_file::read_regular(&path, MAX_STORED_TX_BYTES, false) {
            Ok(bytes) => bytes,
            Err(crate::Error::Io(error)) if error.kind() == std::io::ErrorKind::NotFound => {
                return Ok(None)
            }
            Err(error) => return Err(error.into()),
        };
        let hex = String::from_utf8(bytes)?;
        let bytes = grin_util::from_hex(&hex)
            .map_err(|_| anyhow!("invalid stored native transaction encoding"))?;
        let tx: grin_core::core::Transaction = grin_core::ser::deserialize(
            &mut bytes.as_slice(),
            grin_core::ser::ProtocolVersion(1),
            grin_core::ser::DeserializationMode::Full,
        )?;
        if tx.kernels().len() != 1 || tx.aggregate_fee_fields().is_err() {
            bail!("invalid stored native transaction structure");
        }
        Ok(self
            .owner
            .get_stored_tx(self.mask.as_ref(), None, Some(&id))?)
    }
    fn require_signing_context(&self, slate: &grin_wallet_libwallet::Slate) -> Result<()> {
        let mut wallet = self.wallet.lock();
        wallet
            .lc_provider()?
            .wallet_inst()?
            .get_private_context(self.mask.as_ref(), slate.id.as_bytes())
            .context("SDK signing context unavailable; withdrawal preserved")?;
        Ok(())
    }
    fn resume_output_locks(&self, slate: &grin_wallet_libwallet::Slate) -> Result<()> {
        let mut lock = self.wallet.lock();
        let backend = lock.lc_provider()?.wallet_inst()?;
        let tip = backend.w2n_client().get_chain_tip()?;
        let scanned = backend.last_scanned_block()?;
        if (scanned.height, scanned.hash) != tip {
            bail!("Grin wallet is waiting to scan the current block; retry the withdrawal after it refreshes");
        }
        self.reconcile_coinbases(backend, &tip)?;
        let slate_id = slate.id.as_bytes();
        let mut context = backend.get_private_context(self.mask.as_ref(), slate_id)?;
        let mut moved = false;
        for (id, index, value) in &mut context.input_ids {
            let output = match backend.get(id, index) {
                Ok(output) => output,
                Err(error) => backend
                    .iter()?
                    .find(|output| {
                        &output.key_id == id && output.value == *value && output.is_coinbase
                    })
                    .ok_or(error)?,
            };
            if !output.eligible_to_spend(tip.0, 1) {
                bail!("pending withdrawal input is unavailable or immature");
            }
            moved |= *index != output.mmr_index;
            *index = output.mmr_index;
        }
        if moved {
            // Grin's lock step looks up the exact PMMR positions saved in the context.
            let mut batch = backend.batch(self.mask.as_ref())?;
            batch.save_private_context(slate_id, &context)?;
            batch.commit()?;
        }
        grin_wallet_libwallet::api_impl::owner::tx_lock_outputs(
            backend,
            self.mask.as_ref(),
            slate,
        )?;
        Ok(())
    }
    fn save(&self, i: &Intent) -> Result<()> {
        i.check_size()?;
        crate::secure_file::publish_atomic(
            &self.directory.join("intent.json"),
            &serde_json::to_vec(i)?,
            true,
        )?;
        Ok(())
    }
    fn load_intent(&self) -> Result<Option<(Intent, grin_wallet_libwallet::Slate)>> {
        let bytes = match crate::secure_file::read_regular(
            &self.directory.join("intent.json"),
            MAX_INTENT_BYTES,
            true,
        ) {
            Ok(bytes) => bytes,
            Err(crate::Error::Io(error)) if error.kind() == std::io::ErrorKind::NotFound => {
                return Ok(None);
            }
            Err(error) => return Err(error).context("read withdrawal intent"),
        };
        let i: Intent = serde_json::from_slice(&bytes).context("decode withdrawal intent")?;
        i.check_size().context("withdrawal intent")?;
        let original = self
            .owner
            .slate_from_slatepack_message(self.mask.as_ref(), i.outgoing.clone(), vec![])
            .context("decode withdrawal intent Slatepack")?;
        if original.id.to_string() != i.id
            || original.amount != i.amount
            || original.state != SlateState::Standard1
        {
            bail!("invalid payment intent");
        }
        Ok(Some((i, original)))
    }
    fn withdrawal(&self) -> Result<Option<Withdrawal>> {
        let Some((intent, original)) = self.load_intent()? else {
            return Ok(None);
        };
        Ok(Some(Withdrawal {
            id: intent.id,
            amount: intent.amount,
            fee: original.fee_fields.fee(),
            stage: intent.stage,
            outgoing: intent.outgoing,
        }))
    }
    pub(super) fn resume(
        &self,
        cancelled: &std::sync::atomic::AtomicBool,
    ) -> Result<serde_json::Value> {
        let Some((intent, _)) = self.load_intent()? else {
            return Ok(serde_json::json!({"state": "idle"}));
        };
        if matches!(intent.stage, Phase::Locking | Phase::AwaitingResponse) {
            let slatepack = self.offer(intent.amount)?;
            return Ok(
                serde_json::json!({"state": "awaiting_response", "amount": intent.amount, "slatepack": slatepack}),
            );
        }
        let response = intent
            .response
            .context("pending signed payment has no saved response")?;
        self.finalize(&response, cancelled)?;
        Ok(serde_json::json!({"state": "completed"}))
    }
    pub(super) fn offer(&self, amount: u64) -> Result<String> {
        check_amount(amount)?;
        if let Some((mut previous, original)) = self.load_intent()? {
            if previous.amount == amount
                && matches!(previous.stage, Phase::Locking | Phase::AwaitingResponse)
            {
                if previous.stage == Phase::Locking {
                    let (_, txs) = self.owner.retrieve_txs(
                        self.mask.as_ref(),
                        false,
                        None,
                        Some(original.id),
                        None,
                    )?;
                    if txs.is_empty() {
                        self.resume_output_locks(&original)?;
                    }
                    previous.stage = Phase::AwaitingResponse;
                    self.save(&previous)?;
                }
                return Ok(previous.outgoing);
            } else {
                bail!(
                    "pending payment {} exists; finalize its response before a different send",
                    previous.id
                );
            }
        }
        let args = InitTxArgs {
            amount,
            minimum_confirmations: 1,
            max_outputs: 500,
            num_change_outputs: 1,
            selection_strategy_is_use_all: false,
            refresh_outputs_from_node: false,
            ..Default::default()
        };
        let slate = {
            self.require_catalogue_ready()?;
            let mut lock = self.wallet.lock();
            let backend = lock.lc_provider()?.wallet_inst()?;
            self.require_allocation_ready(backend)?;
            let scanned = backend.last_scanned_block()?;
            let tip = backend.w2n_client().get_chain_tip()?;
            if (scanned.height, scanned.hash) != tip {
                bail!("Grin wallet is waiting to scan the current block; retry the withdrawal after it refreshes");
            }
            self.reconcile_coinbases(backend, &tip)?;
            let slate = grin_wallet_libwallet::api_impl::owner::init_send_tx(
                backend,
                self.mask.as_ref(),
                args,
                false,
            )?;
            if backend.w2n_client().get_chain_tip()? != tip {
                bail!("Grin head changed during withdrawal input selection");
            }
            let context = backend.get_private_context(self.mask.as_ref(), slate.id.as_bytes())?;
            check_payment_weight(
                context.input_ids.len() as u64,
                context.output_ids.len() as u64,
            )?;
            slate
        };
        let outgoing =
            self.owner
                .create_slatepack_message(self.mask.as_ref(), &slate, None, vec![])?;
        let mut i = Intent {
            id: slate.id.to_string(),
            amount,
            stage: Phase::Locking,
            outgoing,
            finalized: None,
            response: None,
        };
        self.save(&i)?;
        self.owner.tx_lock_outputs(self.mask.as_ref(), &slate)?;
        i.stage = Phase::AwaitingResponse;
        self.save(&i)?;
        Ok(i.outgoing)
    }
    fn clear_intent(&self) -> Result<()> {
        fs::remove_file(self.directory.join("intent.json"))?;
        crate::secure_file::sync_directory(&self.directory)?;
        Ok(())
    }
    fn check_response(
        response: &grin_wallet_libwallet::Slate,
        original: &grin_wallet_libwallet::Slate,
    ) -> Result<()> {
        use grin_core::core::{KernelFeatures, OutputFeatures};
        if original.kernel_features != 0
            || original.kernel_features_args.is_some()
            || original.payment_proof.is_some()
            || response.kernel_features != 0
            || response.kernel_features_args.is_some()
            || response.payment_proof.is_some()
            || response.participant_data.len() != 1
            || response.participant_data[0].part_sig.is_none()
        {
            bail!("unsupported or incomplete recipient response");
        }
        let body = response
            .tx
            .as_ref()
            .context("recipient transaction missing")?;
        if !body.inputs().is_empty()
            || body.outputs().len() != 1
            || body.outputs()[0].features() != OutputFeatures::Plain
            || body.kernels().len() != 1
            || body.kernels()[0].features
                != (KernelFeatures::Plain {
                    fee: response.fee_fields,
                })
        {
            bail!("recipient response must contain one plain output and no inputs");
        }

        Ok(())
    }
    fn decode_response(
        &self,
        packed: &str,
        intent: &Intent,
        original: &grin_wallet_libwallet::Slate,
    ) -> Result<grin_wallet_libwallet::Slate> {
        if self
            .owner
            .decode_slatepack_message(self.mask.as_ref(), packed.to_owned(), vec![])?
            .mode
            != 0
        {
            bail!("only plaintext manual Slatepacks are supported");
        }
        let slate = self.owner.slate_from_slatepack_message(
            self.mask.as_ref(),
            packed.to_owned(),
            vec![],
        )?;
        if slate.id != original.id
            || slate.state != SlateState::Standard2
            || (slate.amount != 0 && slate.amount != intent.amount)
            || (slate.fee_fields.fee() != 0 && slate.fee_fields != original.fee_fields)
            || slate.num_participants != original.num_participants
            || slate.ttl_cutoff_height != original.ttl_cutoff_height
        {
            bail!("response does not match pending payment");
        }
        Ok(slate)
    }
    pub fn finalize(
        &self,
        response: &str,
        cancelled: &std::sync::atomic::AtomicBool,
    ) -> Result<()> {
        if response.len() > MAX_SLATEPACK_BYTES {
            bail!("response Slatepack is too large");
        }
        let Some((mut i, original)) = self.load_intent()? else {
            let packed = response.to_owned();
            if self
                .owner
                .decode_slatepack_message(self.mask.as_ref(), packed.clone(), vec![])?
                .mode
                != 0
            {
                bail!("only plaintext manual Slatepacks are supported");
            }
            let slate = self.owner.slate_from_slatepack_message(
                self.mask.as_ref(),
                packed.clone(),
                vec![],
            )?;
            let (_, txs) =
                self.owner
                    .retrieve_txs(self.mask.as_ref(), false, None, Some(slate.id), None)?;
            if slate.state == SlateState::Standard2
                && txs.iter().any(|tx| {
                    matches!(
                        tx.tx_type,
                        grin_wallet_libwallet::TxLogEntryType::TxSent
                            | grin_wallet_libwallet::TxLogEntryType::TxReverted
                    )
                })
                && self
                    .stored_transaction(&slate.id.to_string())?
                    .as_ref()
                    .is_some_and(is_signed)
            {
                return Ok(());
            }
            bail!("response does not match a completed payment");
        };
        if let Some(saved) = i.response.as_ref() {
            if response != saved {
                bail!("supplied response differs from the saved payment response");
            }
        }
        let slate = if i.finalized.is_some() {
            self.stored_transaction(&i.id)?
                .context("finalized SDK transaction is missing")?
        } else {
            let packed = if let Some(ref saved) = i.response {
                saved.clone()
            } else {
                response.to_owned()
            };
            let slate = self.decode_response(&packed, &i, &original)?;
            if i.stage == Phase::Locking {
                let (_, txs) = self.owner.retrieve_txs(
                    self.mask.as_ref(),
                    false,
                    None,
                    Some(original.id),
                    None,
                )?;
                if txs.is_empty() {
                    self.resume_output_locks(&original)?;
                }
            }
            if i.response.is_none() && matches!(i.stage, Phase::Locking | Phase::AwaitingResponse) {
                Self::check_response(&slate, &original)?;
            }
            let recovered = if i.stage == Phase::Finalizing {
                match self.stored_transaction(&i.id) {
                    Ok(Some(stored)) if is_signed(&stored) => Some(stored),
                    Err(error) if error.downcast_ref::<crate::Error>().is_some() => {
                        return Err(error)
                    }
                    _ => {
                        self.require_signing_context(&slate)?;
                        None
                    }
                }
            } else {
                None
            };
            if i.response.is_none() && cancelled.load(std::sync::atomic::Ordering::Acquire) {
                bail!("withdrawal cancelled before signing");
            }
            i.response = Some(packed);
            i.stage = Phase::Finalizing;
            self.save(&i)?;
            let finalized = if let Some(s) = recovered {
                s
            } else {
                match self.owner.finalize_tx(self.mask.as_ref(), &slate) {
                    Ok(signed) => signed,
                    Err(error) => match self.cancel() {
                        Ok(_) => bail!("Grin rejected the reply; unsigned withdrawal cancelled: {error}"),
                        Err(cancel_error) => bail!("finalization failed; withdrawal preserved for retry: {error}; {cancel_error}"),
                    },
                }
            };
            i.finalized = Some(
                finalized
                    .tx
                    .as_ref()
                    .context("finalized SDK transaction missing")?
                    .hash()
                    .to_hex(),
            );
            i.stage = Phase::ReadyToPost;
            self.save(&i)?;
            finalized
        };
        if slate.id.to_string() != i.id || slate.state != SlateState::Standard3 {
            bail!("invalid finalized payment");
        }
        let tx = slate
            .tx
            .as_ref()
            .context("finalized payment has no transaction")?;
        tx.validate(grin_core::core::Weighting::AsTransaction)?;
        if i.finalized.as_ref() != Some(&tx.hash().to_hex()) {
            bail!("stored finalized transaction does not match payment intent");
        }
        if tx.kernels().len() != 1 {
            bail!("payment must have exactly one kernel");
        }
        if let Err(error) = self.owner.post_tx(self.mask.as_ref(), &slate, false) {
            // A prior submission may already be mined. Looking for its kernel
            // is a linear scan in Grin, so do it only after a rejected post.
            let mut client = {
                let mut lock = self.wallet.lock();
                lock.lc_provider()?.wallet_inst()?.w2n_client().clone()
            };
            let failure = format!(
                "withdrawal {} is signed and saved for automatic retry; Grin submission failed: {error}",
                i.id
            );
            if client
                .get_kernel(&tx.kernels()[0].excess, None, None)
                .with_context(|| failure.clone())?
                .is_none()
            {
                bail!("{failure}");
            }
        }
        self.clear_intent()?;
        Ok(())
    }
    pub fn cancel(&self) -> Result<bool> {
        let Some((i, original)) = self.load_intent()? else {
            return Ok(false);
        };
        if i.stage == Phase::ReadyToPost || i.finalized.is_some() {
            bail!("cannot cancel a payment after finalization began");
        }
        let (_, txs) =
            self.owner
                .retrieve_txs(self.mask.as_ref(), false, None, Some(original.id), None)?;
        if i.response.is_some()
            && (txs.is_empty()
                || !txs
                    .iter()
                    .all(|tx| tx.tx_type == grin_wallet_libwallet::TxLogEntryType::TxSentCancelled))
        {
            match self.stored_transaction(&i.id) {
                Ok(Some(stored)) if is_signed(&stored) => bail!("cannot cancel a signed payment"),
                Ok(Some(_)) => {}
                Err(error) if error.downcast_ref::<crate::Error>().is_some() => return Err(error),
                _ => self.require_signing_context(&original)?,
            }
        }
        if txs
            .iter()
            .any(|tx| tx.tx_type != grin_wallet_libwallet::TxLogEntryType::TxSentCancelled)
        {
            self.owner
                .cancel_tx(self.mask.as_ref(), None, Some(original.id))?;
        }
        {
            let mut lock = self.wallet.lock();
            let backend = lock.lc_provider()?.wallet_inst()?;
            let mut batch = backend.batch(self.mask.as_ref())?;
            batch.delete_private_context(original.id.as_bytes())?;
            batch.commit()?;
        }
        self.clear_intent()?;
        Ok(true)
    }
}
fn is_signed(slate: &grin_wallet_libwallet::Slate) -> bool {
    slate.tx.as_ref().is_some_and(|tx| {
        tx.validate(grin_core::core::Weighting::AsTransaction)
            .is_ok()
    })
}
fn check_payment_weight(inputs: u64, change_outputs: u64) -> Result<()> {
    let outputs = change_outputs
        .checked_add(1)
        .context("payment output count overflow")?;
    if grin_core::core::Transaction::weight_by_iok(inputs, outputs, 1)
        > grin_core::global::max_block_weight() / 2
    {
        bail!("payment exceeds native transaction weight limit");
    }
    Ok(())
}

const MAX_NATIVE_FEE: u64 = (1u64 << 40) - 1;

fn check_amount(amount: u64) -> Result<()> {
    if amount == 0 {
        bail!("amount must be positive");
    }
    amount
        .checked_add(MAX_NATIVE_FEE)
        .context("amount leaves insufficient headroom for a native fee")?;
    Ok(())
}

pub fn parse_amount(s: &str) -> Result<u64> {
    let mut parts = s.split('.');
    let whole = parts.next().unwrap_or("");
    let fraction = parts.next().unwrap_or("");
    if whole.is_empty()
        || !whole.bytes().all(|b| b.is_ascii_digit())
        || !fraction.bytes().all(|b| b.is_ascii_digit())
        || fraction.len() > 9
        || parts.next().is_some()
    {
        bail!("amount must be a positive decimal with at most nine fractional digits");
    }
    let amount = whole
        .parse::<u64>()?
        .checked_mul(1_000_000_000)
        .and_then(|v| {
            v.checked_add(if fraction.is_empty() {
                0
            } else {
                fraction.parse::<u64>().unwrap() * 10u64.pow(9 - fraction.len() as u32)
            })
        })
        .context("amount overflow")?;
    check_amount(amount)?;
    Ok(amount)
}

#[cfg(test)]
#[path = "mod_tests.rs"]
pub(crate) mod tests;
