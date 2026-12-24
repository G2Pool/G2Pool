use super::{
    lifecycle::{self, Wallet},
    FinderReward,
};
use crate::status::runtime::{wallet_snapshot, WalletSnapshot};
use crate::{Error, Result};
use grin_core::{
    consensus::INPUT_WEIGHT,
    core::{committed::Committed, hash::Hashed, Transaction, Weighting},
    global,
};
use grin_keychain::{ExtKeychain, Identifier, Keychain, SwitchCommitmentType};
use grin_util::{
    secp::pedersen::Commitment,
    ToHex, ZeroingString,
};
use grin_wallet_libwallet::api_impl::owner;
use grin_wallet_libwallet::{
    retrieve_info, retrieve_outputs, retrieve_txs, InitTxArgs, NodeClient, OutputData, OutputStatus,
    SlateState, Slatepacker, SlatepackerArgs, TxLogEntry, TxLogEntryType, WalletBackend,
    WalletInitStatus,
};
use serde::{Deserialize, Serialize};
use std::{
    collections::{BTreeSet, HashMap, HashSet},
    fs,
    path::{Path, PathBuf},
    sync::{
        atomic::{AtomicBool, Ordering},
        Mutex,
    },
};

pub mod cli;
mod direct;
mod worker;
pub use direct::DirectNodeClient;
pub use worker::{PaymentWorker, WorkerAction};

pub(crate) const MAX_SLATEPACK_BYTES: usize = 2_000_000;
const MAX_INTENT_BYTES: u64 = (MAX_SLATEPACK_BYTES + 1024) as u64;
const MAX_STORED_TX_BYTES: u64 = 2_000_000;
const REBROADCAST_SAFE_DEPTH: u64 = 60;

pub type DaemonPayments = Payments<crate::wallet::payments::DirectNodeClient>;
pub struct Payments<C: NodeClient + 'static> {
    pub(crate) wallet: Wallet<C>,
    directory: PathBuf,
    pub(super) account: [u8; 33],
    child_indices_reconciled: AtomicBool,
    pub(super) finder: Mutex<Option<FinderReward>>,
    pub(crate) pending_catalogue: AtomicBool,
    pub(crate) restore_gap_applied: AtomicBool,
    missing_since: Mutex<HashMap<u32, u64>>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Withdrawal {
    pub id: String,
    pub amount: u64,
    pub fee: u64,
    pub outgoing: String,
}
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "state", rename_all = "snake_case")]
pub enum WithdrawalResult {
    Idle,
    Estimate {
        amount: u64,
        fee: u64,
        truncated: bool,
    },
    AwaitingResponse {
        id: String,
        amount: u64,
        fee: u64,
        slatepack: String,
    },
    Completed,
    Cancelled,
    NoPendingWithdrawal,
}
#[derive(Serialize, Deserialize)]
struct Intent {
    id: String,
    amount: u64,
    outgoing: String,
}
impl Intent {
    fn check_size(&self) -> Result<()> {
        if self.outgoing.len() > MAX_SLATEPACK_BYTES {
            return Err(Error::Invalid("payment Slatepack is too large"));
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
        if text.is_empty() {
            return Err(Error::Invalid("wallet passphrase file is empty"));
        }
        text
    } else {
        String::new()
    };
    Ok(ZeroingString::from(passphrase))
}

pub(crate) fn wallet_mnemonic(data: &Path, passphrase: ZeroingString) -> Result<ZeroingString> {
    let mnemonic = lifecycle::mnemonic(data, &passphrase)?;
    if mnemonic.split_whitespace().count() != 24 {
        return Err(Error::Invalid(
            "the wallet seed does not have a 24-word recovery phrase",
        ));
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
        return Err(Error::Invalid("enter a 24-word wallet recovery phrase"));
    }
    let seed = lifecycle::WalletSeed::from_mnemonic(&ZeroingString::from(words.join(" ")))?;
    drop(mnemonic);

    let mut builder = fs::DirBuilder::new();
    #[cfg(unix)]
    {
        use std::os::unix::fs::DirBuilderExt;
        builder.mode(0o700);
    }
    builder.recursive(true).create(data)?;
    let lock_path = data.join("node.lock");
    let lock = crate::secure_file::open_lock(&lock_path)?;
    fs2::FileExt::try_lock_exclusive(&lock).map_err(|error| {
        Error::Message(format!("another node owns this data directory: {error}"))
    })?;

    let directory = super::dir(data);
    match builder.recursive(false).create(&directory) {
        Ok(()) => {}
        Err(error) if error.kind() == std::io::ErrorKind::AlreadyExists => {
            return Err(Error::Invalid(
                "refusing to restore into an existing wallet directory",
            ));
        }
        Err(error) => return Err(error.into()),
    }
    let result = (|| {
        seed.save(data, &passphrase)?;
        crate::secure_file::sync_directory(&directory)?;
        crate::secure_file::sync_directory(data)?;
        Ok(())
    })();
    if result.is_err() {
        let _ = fs::remove_dir_all(&directory);
    }
    result
}

impl<C: NodeClient + 'static> Payments<C> {
    pub fn create_with_passphrase(
        data: &Path,
        client: C,
        passphrase: ZeroingString,
    ) -> Result<Self> {
        Self::initialize(data, client, true, passphrase)
    }
    pub fn open_with_passphrase(data: &Path, client: C, passphrase: ZeroingString) -> Result<Self> {
        Self::initialize(data, client, false, passphrase)
    }
    fn initialize(data: &Path, client: C, create: bool, passphrase: ZeroingString) -> Result<Self> {
        let directory = super::dir(data);
        if create {
            fs::create_dir_all(&directory)?;
        }
        let meta = fs::symlink_metadata(&directory)?;
        if !meta.is_dir() || meta.file_type().is_symlink() {
            return Err(Error::Invalid("invalid wallet directory"));
        }
        #[cfg(unix)]
        fs::set_permissions(&directory, {
            use std::os::unix::fs::PermissionsExt;
            fs::Permissions::from_mode(0o700)
        })?;
        let wallet = lifecycle::open(data, client, create, passphrase)?;
        let mut lock = wallet.lock();
        let backend = lock.lc_provider()?.wallet_inst()?;
        let signer = super::Signer::from_keychain(backend.keychain(None)?)?;
        let account = signer.account();
        let child_indices_reconciled = !Self::init_scan_pending(backend)?;
        if child_indices_reconciled {
            Self::reconcile_child_indices(backend)?;
        }
        drop(lock);
        Ok(Self {
            wallet,
            directory,
            account,
            child_indices_reconciled: AtomicBool::new(child_indices_reconciled),
            finder: Mutex::default(),
            pending_catalogue: AtomicBool::new(false),
            restore_gap_applied: AtomicBool::new(false),
            missing_since: Mutex::default(),
        })
    }
    pub fn signer(&self) -> Result<super::Signer> {
        self.with_backend(|backend| super::Signer::from_keychain(backend.keychain(None)?))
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
    ) -> Result<HashMap<Identifier, u32>> {
        // The SDK commits recovered outputs before committing their child counters.
        // A resumed scan skips those rows, so recover the floors from every status.
        let mut floors = HashMap::<Identifier, u32>::new();
        for output in backend.iter()? {
            let next = output
                .n_child
                .checked_add(1)
                .ok_or(Error::Invalid("wallet derivation capacity exhausted"))?;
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
            let mut batch = backend.batch(None)?;
            for (parent, floor) in updates {
                batch.save_child_index(parent, floor)?;
            }
            batch.commit()?;
        }
        Ok(floors)
    }

    pub(super) fn require_child_indices_reconciled(&self) -> Result<()> {
        if !self.child_indices_reconciled.load(Ordering::Acquire) {
            return Err(Error::Invalid(
                "Grin wallet scan and child index reconciliation are incomplete",
            ));
        }
        Ok(())
    }

    pub(super) fn require_allocation_ready(
        &self,
        backend: &mut WalletBackend<C, ExtKeychain>,
    ) -> Result<(Identifier, u32)> {
        if Self::init_scan_pending(backend)? {
            return Err(Error::Invalid(
                "Grin wallet initialization scan is incomplete",
            ));
        }
        self.require_child_indices_reconciled()?;
        let parent = backend.parent_key_id();
        let index = backend.current_child_index(&parent)?;
        if index == u32::MAX {
            return Err(Error::Invalid("wallet derivation capacity exhausted"));
        }
        Ok((parent, index))
    }
    pub(super) fn refresh(&self, chain: &grin_chain::Chain) -> Result<()> {
        let (tip, incremental_start, at_tip) = self.with_backend(|backend| {
            let tip = backend.w2n_client().get_chain_tip()?;
            let head = direct::wallet_head(chain)?;
            if tip.0 != head.height || tip.1 != head.last_block_h.to_hex() {
                return Err(Error::Invalid("Grin head changed during wallet refresh"));
            }
            let scanned = backend.last_scanned_block()?;
            let canonical = !scanned.hash.is_empty()
                && scanned.height <= tip.0
                && chain
                    .get_header_by_height(scanned.height)
                    .map_err(|error| Error::NativeUnavailable(error.to_string()))?
                    .hash()
                    .to_hex()
                    == scanned.hash;
            let incomplete_refresh = !self.child_indices_reconciled.load(Ordering::Acquire)
                || backend.last_confirmed_height()? != scanned.height
                || backend.iter()?.any(|output| {
                    output.status != OutputStatus::Spent && output.height > scanned.height
                });
            if (!scanned.hash.is_empty() && !canonical) || incomplete_refresh {
                self.reconcile_reorg(backend, &tip)?;
            }
            let advance = tip.0.saturating_sub(scanned.height);
            let ready = canonical
                && matches!(backend.init_status()?, WalletInitStatus::InitComplete)
                && backend.last_confirmed_height()? == scanned.height
                && !has_pending_transactions(backend)?;
            let incremental = ready && (1..=10_000).contains(&advance);
            let at_tip = ready && advance == 0;
            if incremental {
                let parent = backend.parent_key_id();
                grin_wallet_libwallet::refresh_outputs(
                    backend,
                    None,
                    &parent,
                    false,
                )?;
            }
            Ok((tip, incremental.then(|| scanned.height + 1), at_tip))
        })?;
        if let Some(start) = incremental_start {
            let (mut info, _) = grin_wallet_libwallet::scan(
                self.wallet.clone(),
                None,
                false,
                start,
                tip.0,
                start,
                tip.0,
                None,
                &None,
            )?;
            info.hash = tip.1.clone();
            self.with_backend(|backend| {
                if backend.w2n_client().get_chain_tip()? != tip {
                    return Err(Error::Invalid("Grin head changed during wallet refresh"));
                }
                self.reconcile_outputs(backend, &tip, false)?;
                let mut batch = backend.batch(None)?;
                batch.save_last_scanned_block(info)?;
                batch.commit()?;
                Ok(())
            })?;
        } else if !at_tip {
            let (updated, _) = owner::retrieve_summary_info(
                self.wallet.clone(),
                None,
                &None,
                true,
                1,
            )?;
            if !updated {
                return Err(Error::Invalid(
                    "wallet refresh could not validate the native chain",
                ));
            }
            self.with_backend(|backend| {
                Self::require_refreshed_tip(backend, &tip)?;
                self.reconcile_outputs(backend, &tip, false)
            })?;
        }
        if !self.child_indices_reconciled.load(Ordering::Acquire) {
            // Keep finder allocation and cache invalidation under the same lock.
            let mut finder = self.finder.lock().unwrap_or_else(|e| e.into_inner());
            self.with_backend(|backend| {
                Self::require_refreshed_tip(backend, &tip)?;
                let floors = Self::reconcile_child_indices(backend)?;
                Self::require_refreshed_tip(backend, &tip)?;
                if finder.as_ref().is_some_and(|(_, _, reward)| {
                    floors
                        .get(&reward.path.parent_path())
                        .is_some_and(|&floor| reward.path.to_path().last_path_index() < floor)
                }) {
                    *finder = None;
                }
                self.child_indices_reconciled.store(true, Ordering::Release);
                Ok(())
            })?;
        }
        self.with_backend(|backend| {
            Self::require_refreshed_tip(backend, &tip)?;
            if incremental_start.is_none() {
                self.confirm_sends_by_kernel(backend, &tip)?;
            }
            Ok(())
        })
    }

    fn require_refreshed_tip(
        backend: &mut WalletBackend<C, ExtKeychain>,
        tip: &(u64, String),
    ) -> Result<()> {
        if Self::init_scan_pending(backend)? {
            return Err(Error::Invalid(
                "Grin wallet initialization scan is incomplete",
            ));
        }
        let scanned = backend.last_scanned_block()?;
        if scanned.height != tip.0
            || scanned.hash != tip.1
            || &backend.w2n_client().get_chain_tip()? != tip
        {
            return Err(Error::Invalid("Grin head changed during wallet refresh"));
        }
        Ok(())
    }

    fn confirm_sends_by_kernel(
        &self,
        backend: &mut WalletBackend<C, ExtKeychain>,
        tip: &(u64, String),
    ) -> Result<()> {
        // The SDK skips kernel confirmation for sends with change. Reconciliation
        // can detach their change and clears their minimum kernel lookup height.
        let mut client = backend.w2n_client().clone();
        let mut confirmed = Vec::new();
        for entry in backend.tx_log_iter()? {
            let mut entry = entry.map_err(grin_wallet_libwallet::Error::from)?;
            if entry.tx_type == TxLogEntryType::TxSent
                && !entry.confirmed
                && entry.tx_slate_state == Some(SlateState::Standard3)
                && entry.kernel_lookup_min_height.is_none()
                && entry.amount_credited != 0
            {
                let excess = entry
                    .kernel_excess
                    .ok_or(Error::Invalid("signed withdrawal has no kernel excess"))?;
                if client.get_kernel(&excess, None, Some(tip.0))?.is_some() {
                    entry.update_confirmation_ts();
                    entry.confirmed = true;
                    confirmed.push(entry);
                }
            }
        }
        if !confirmed.is_empty() {
            Self::require_refreshed_tip(backend, tip)?;
            let mut batch = backend.batch(None)?;
            for entry in confirmed {
                let parent = entry.parent_key_id.clone();
                batch.save_tx_log_entry(entry, &parent)?;
            }
            batch.commit()?;
        }
        Ok(())
    }

    fn reconcile_reorg(
        &self,
        backend: &mut WalletBackend<C, ExtKeychain>,
        tip: &(u64, String),
    ) -> Result<()> {
        self.reconcile_outputs(backend, tip, true)
    }

    fn reconcile_outputs(
        &self,
        backend: &mut WalletBackend<C, ExtKeychain>,
        tip: &(u64, String),
        reconcile_reorg: bool,
    ) -> Result<()> {
        // Recheck all confirmed sends against the canonical kernels. A confirmed
        // send may have no surviving outputs (including its change).
        let mut client = backend.w2n_client().clone();
        let mut sent = HashSet::new();
        let mut pending = HashSet::new();
        let mut reverted = Vec::new();
        if reconcile_reorg {
            for entry in backend.tx_log_iter()? {
                let mut entry = entry.map_err(grin_wallet_libwallet::Error::from)?;
                let key = (entry.parent_key_id.clone(), entry.id);
                if entry.tx_type == TxLogEntryType::TxSent {
                    sent.insert(key.clone());
                }
                match entry.tx_type {
                    TxLogEntryType::TxSent if entry.confirmed => {
                        let excess = entry
                            .kernel_excess
                            .ok_or(Error::Invalid("confirmed withdrawal has no kernel excess"))?;
                        if client.get_kernel(&excess, None, None)?.is_some() {
                            continue;
                        }
                        entry.confirmed = false;
                        entry.confirmation_ts = None;
                        // Plain kernels can reappear below their preparation height.
                        entry.kernel_lookup_min_height = None;
                        pending.insert(key);
                        reverted.push(entry);
                    }
                    TxLogEntryType::TxSent | TxLogEntryType::TxReverted if !entry.confirmed => {
                        pending.insert(key);
                    }
                    _ => {}
                }
            }
        }

        let keychain = backend.keychain(None)?;
        let recorded = backend
            .iter()?
            .filter(|output| {
                output.status != OutputStatus::Unconfirmed
                    && (reconcile_reorg || output.status != OutputStatus::Spent)
            })
            .map(|output| Ok((output_commitment(&keychain, &output)?, output)))
            .collect::<Result<Vec<_>>>()?;
        let canonical = client
            .get_outputs_from_node(recorded.iter().map(|(commitment, _)| *commitment).collect())?;
        let mut updates = Vec::new();
        for (commitment, mut output) in recorded {
            let old_index = output.mmr_index;
            let old_status = output.status.clone();
            let old_height = output.height;
            let old_lock_height = output.lock_height;
            let tx_key = output
                .tx_log_entry
                .map(|id| (output.root_key_id.clone(), id));
            let locked = tx_key.as_ref().is_some_and(|key| pending.contains(key));
            if let Some((_, height, position)) = canonical.get(&commitment) {
                if reconcile_reorg {
                    if output.status == OutputStatus::Spent {
                        output.status = if locked {
                            OutputStatus::Locked
                        } else {
                            OutputStatus::Unspent
                        };
                    } else if output.is_coinbase {
                        output.mark_unspent();
                    }
                }
                output.height = *height;
                if output.is_coinbase {
                    output.lock_height = height + grin_core::global::coinbase_maturity();
                } else {
                    output.lock_height = output.lock_height.min(*height);
                }
                output.mmr_index = Some(*position);
            } else if reconcile_reorg && output.status == OutputStatus::Unspent {
                if output.is_coinbase {
                    output.mark_spent();
                } else if locked {
                    // Allow the SDK to reconfirm the send when its change reappears.
                    output.mark_reverted();
                } else if tx_key.as_ref().is_some_and(|key| sent.contains(key)) {
                    output.mark_spent();
                } else {
                    // A cancelled follow-up can overwrite the change's log ID.
                    // Detach it to remove phantom balance and let the SDK restore
                    // the change if the original send re-confirms.
                    output.tx_log_entry = None;
                    output.mark_reverted();
                }
            }
            if old_index != output.mmr_index
                || old_status != output.status
                || old_height != output.height
                || old_lock_height != output.lock_height
            {
                updates.push((old_index, output));
            }
        }
        if &client.get_chain_tip()? != tip {
            return Err(Error::Invalid(
                "Grin head changed during wallet reconciliation",
            ));
        }
        let parent = backend.parent_key_id();
        let lower_height = backend.last_confirmed_height()? > tip.0;
        if !updates.is_empty() || !reverted.is_empty() || lower_height {
            let mut batch = backend.batch(None)?;
            for entry in reverted {
                let parent = entry.parent_key_id.clone();
                batch.save_tx_log_entry(entry, &parent)?;
            }
            for (old_index, output) in updates {
                // Outputs are keyed by both derivation path and one-based PMMR index.
                if old_index != output.mmr_index {
                    batch.delete(&output.key_id, &old_index)?;
                }
                batch.save(output)?;
            }
            if lower_height {
                batch.save_last_confirmed_height(&parent, tip.0)?;
            }
            batch.commit()?;
        }
        Ok(())
    }
    pub(super) fn with_backend<T>(
        &self,
        f: impl FnOnce(&mut WalletBackend<C, ExtKeychain>) -> Result<T>,
    ) -> Result<T> {
        let mut lock = self.wallet.lock();
        f(lock.lc_provider()?.wallet_inst()?)
    }

    fn rebroadcast(&self) -> std::result::Result<(), (Error, bool)> {
        let entries = self
            .with_backend(|backend| {
                let parent = backend.parent_key_id();
                Ok(retrieve_txs(
                    backend,
                    None,
                    None,
                    None,
                    Some(&parent),
                    false,
                )?)
            })
            .map_err(|error| (error, false))?;
        let mut first_error = None;
        let mut retry = false;
        let intent_id = match self.load_intent() {
            Ok(intent) => intent.map(|(_, slate)| slate.id),
            Err(error) => {
                first_error = Some(error);
                None
            }
        };
        let mut active_intent_entry = false;
        for mut entry in entries {
            if !matches!(
                entry.tx_type,
                TxLogEntryType::TxSent | TxLogEntryType::TxReverted
            ) {
                continue;
            }
            let id = entry.id;
            let matches_intent = intent_id.is_some() && entry.tx_slate_id == intent_id;
            if matches_intent && entry.tx_type == TxLogEntryType::TxSent {
                active_intent_entry = true;
            }
            let finalized = entry.tx_slate_state == Some(SlateState::Standard3);
            let result: Result<()> = (|| {
                if matches_intent && (entry.confirmed || finalized) {
                    self.clear_intent()?;
                }
                if entry.confirmed {
                    self.missing_since
                        .lock()
                        .unwrap_or_else(|error| error.into_inner())
                        .remove(&id);
                    return Ok(());
                }
                if let Some(tx) = self.recover_signed_transaction(&mut entry)? {
                    if matches_intent && !finalized {
                        self.clear_intent()?;
                    }
                    let mut client = self.with_backend(|backend| Ok(backend.w2n_client().clone()))?;
                    if let Err(error) = owner::post_tx(&client, &tx, false) {
                        if !matches!(error, grin_wallet_libwallet::Error::ClientCallback(_)) {
                            return Err(error.into());
                        }
                        enum Check {
                            Confirmed,
                            Transient,
                            MissingWait,
                            Invalidated(HashMap<Commitment, (String, u64, u64)>),
                        }
                        let check = (|| -> Result<Check> {
                            let tip_before = client.get_chain_tip()?;
                            let excess = entry
                                .kernel_excess
                                .ok_or(Error::Invalid("signed withdrawal has no kernel excess"))?;
                            if client.get_kernel(&excess, None, None)?.is_some() {
                                return Ok(Check::Confirmed);
                            }
                            let inputs = tx.inputs_committed();
                            let unspent = client.get_outputs_from_node(inputs.clone())?;
                            if client.get_chain_tip()? != tip_before {
                                return Ok(Check::Transient);
                            }
                            let missing_input =
                                inputs.iter().any(|commit| !unspent.contains_key(commit));
                            let expired = entry.ttl_cutoff_height.is_some_and(|cutoff| {
                                tip_before.0 >= cutoff.saturating_add(REBROADCAST_SAFE_DEPTH)
                            });
                            if expired {
                                return Ok(Check::Invalidated(unspent));
                            }
                            if !missing_input {
                                self.missing_since
                                    .lock()
                                    .unwrap_or_else(|error| error.into_inner())
                                    .remove(&id);
                                return Ok(Check::Transient);
                            }
                            let first_missing = {
                                let mut map = self
                                    .missing_since
                                    .lock()
                                    .unwrap_or_else(|error| error.into_inner());
                                let since = map.entry(id).or_insert(tip_before.0);
                                if tip_before.0 < *since {
                                    *since = tip_before.0;
                                }
                                *since
                            };
                            if tip_before.0 >= first_missing.saturating_add(REBROADCAST_SAFE_DEPTH) {
                                Ok(Check::Invalidated(unspent))
                            } else {
                                Ok(Check::MissingWait)
                            }
                        })();
                        match check {
                            Ok(Check::Confirmed) => {
                                self.missing_since
                                    .lock()
                                    .unwrap_or_else(|error| error.into_inner())
                                    .remove(&id);
                                return Ok(());
                            }
                            Ok(Check::Invalidated(unspent)) => {
                                self.missing_since
                                    .lock()
                                    .unwrap_or_else(|error| error.into_inner())
                                    .remove(&id);
                                log::warn!(
                                    "withdrawal {id}: transaction is expired or its inputs were spent past safe depth; stopping rebroadcast"
                                );
                                self.cancel_invalidated_entry(&entry, &unspent)?;
                                return Ok(());
                            }
                            Ok(Check::MissingWait) => {
                                return Err(error.into());
                            }
                            Ok(Check::Transient) => {
                                retry = true;
                                return Err(error.into());
                            }
                            Err(check_error) => {
                                log::warn!(
                                    "withdrawal {id}: rebroadcast check failed: {check_error}"
                                );
                                retry = true;
                                return Err(error.into());
                            }
                        }
                    }
                    self.missing_since
                        .lock()
                        .unwrap_or_else(|error| error.into_inner())
                        .remove(&id);
                }
                Ok(())
            })();
            if let Err(error) = result {
                first_error
                    .get_or_insert_with(|| Error::Message(format!("withdrawal {id}: {error}")));
            }
        }
        if intent_id.is_some() && !active_intent_entry {
            let _ = self.clear_intent();
        }
        match first_error {
            Some(error) => Err((error, retry)),
            None => Ok(()),
        }
    }

    fn matching_signed_transaction(&self, entry: &TxLogEntry) -> Result<Option<Transaction>> {
        self.with_backend(|backend| self.matching_signed_transaction_in_backend(backend, entry))
    }

    fn matching_signed_transaction_in_backend(
        &self,
        backend: &mut WalletBackend<C, ExtKeychain>,
        entry: &TxLogEntry,
    ) -> Result<Option<Transaction>> {
        let Some(id) = entry.tx_slate_id else {
            return Ok(None);
        };
        let tx = match self.stored_transaction(&id.to_string()) {
            Ok(tx) => tx,
            Err(Error::Message(_)) if entry.tx_slate_state != Some(SlateState::Standard3) => None,
            Err(error) => return Err(error),
        };
        if entry.tx_slate_state == Some(SlateState::Standard3) {
            return Ok(
                tx.filter(|tx| entry.kernel_excess == Some(tx.kernels()[0].excess) && is_signed(tx))
            );
        }
        let Some(tx) = tx.filter(is_signed) else {
            return Ok(None);
        };
        if entry.kernel_excess == Some(tx.kernels()[0].excess) {
            return Ok(Some(tx));
        }
        if entry.fee.map(|fee| fee.fee()) != Some(tx.fee()) {
            return Ok(None);
        }
        let keychain = backend.keychain(None)?;
        let locked = backend
            .iter()?
            .filter(|output| {
                output.root_key_id == entry.parent_key_id
                    && output.tx_log_entry == Some(entry.id)
                    && output.status != OutputStatus::Unconfirmed
            })
            .map(|output| output_commitment(&keychain, &output))
            .collect::<Result<BTreeSet<_>>>()?;
        Ok(
            (!locked.is_empty() && locked == tx.inputs_committed().into_iter().collect())
                .then_some(tx),
        )
    }

    fn recover_signed_transaction(&self, entry: &mut TxLogEntry) -> Result<Option<Transaction>> {
        let tx = self.matching_signed_transaction(entry)?;
        if tx.is_none() && entry.tx_slate_state == Some(SlateState::Standard3) {
            return Err(Error::Invalid(
                "stored signed transaction does not match its wallet log",
            ));
        }
        if let Some(tx) = tx
            .as_ref()
            .filter(|_| entry.tx_slate_state != Some(SlateState::Standard3))
        {
            let id = entry
                .tx_slate_id
                .ok_or(Error::Invalid("signed transaction has no slate ID"))?;
            entry.tx_slate_state = Some(SlateState::Standard3);
            entry.kernel_excess = Some(tx.kernels()[0].excess);
            entry.kernel_lookup_min_height = None;
            let parent = entry.parent_key_id.clone();
            self.with_backend(|backend| {
                let mut batch = backend.batch(None)?;
                batch.save_tx_log_entry(entry.clone(), &parent)?;
                batch.delete_private_context(id.as_bytes())?;
                batch.commit()?;
                Ok(())
            })?;
        }
        Ok(tx)
    }

    fn cancel_orphaned(&self, intent: Option<&Intent>) -> Result<()> {
        let entries = self.with_backend(|backend| {
            let parent = backend.parent_key_id();
            Ok(retrieve_txs(
                backend,
                None,
                None,
                None,
                Some(&parent),
                true,
            )?)
        })?;
        for entry in entries {
            if entry.tx_type == TxLogEntryType::TxSent
                && entry.tx_slate_state != Some(SlateState::Standard3)
                && !intent.is_some_and(|intent| {
                    entry
                        .tx_slate_id
                        .is_some_and(|id| id.to_string() == intent.id)
                })
                && self.matching_signed_transaction(&entry)?.is_none()
            {
                self.cancel_entry(&entry)?;
            }
        }
        Ok(())
    }

    fn cancel_entry_batch(
        backend: &mut WalletBackend<C, ExtKeychain>,
        mut entry: TxLogEntry,
        unspent_filter: Option<&HashMap<Commitment, (String, u64, u64)>>,
    ) -> Result<()> {
        let parent = backend.parent_key_id();
        let outputs = backend
            .iter()?
            .filter(|output| {
                output.root_key_id == parent
                    && output.tx_log_entry == Some(entry.id)
                    && output.status != OutputStatus::Spent
            })
            .collect::<Vec<_>>();
        let keychain = unspent_filter
            .map(|_| backend.keychain(None))
            .transpose()?;
        entry.tx_type = TxLogEntryType::TxSentCancelled;
        let mut batch = backend.batch(None)?;
        for mut output in outputs {
            if matches!(
                output.status,
                OutputStatus::Unconfirmed | OutputStatus::Reverted
            ) {
                batch.delete(&output.key_id, &output.mmr_index)?;
            } else if output.status == OutputStatus::Locked {
                let keep_unspent = match (unspent_filter, keychain.as_ref()) {
                    (Some(unspent), Some(keychain)) => {
                        unspent.contains_key(&output_commitment(keychain, &output)?)
                    }
                    _ => true,
                };
                output.status = if keep_unspent {
                    OutputStatus::Unspent
                } else {
                    OutputStatus::Spent
                };
                batch.save(output)?;
            }
        }
        batch.save_tx_log_entry(entry.clone(), &parent)?;
        if let Some(id) = entry.tx_slate_id {
            batch.delete_private_context(id.as_bytes())?;
        }
        batch.commit()?;
        Ok(())
    }

    fn cancel_entry(&self, entry: &TxLogEntry) -> Result<()> {
        self.with_backend(|backend| {
            let parent = backend.parent_key_id();
            let current = retrieve_txs(
                backend,
                Some(entry.id),
                None,
                None,
                Some(&parent),
                false,
            )?
            .into_iter()
            .next()
            .ok_or(Error::Invalid("cannot cancel a signed payment"))?;
            if current.confirmed
                || current.tx_type != TxLogEntryType::TxSent
                || current.tx_slate_state == Some(SlateState::Standard3)
                || self
                    .matching_signed_transaction_in_backend(backend, &current)?
                    .is_some()
            {
                return Err(Error::Invalid("cannot cancel a signed payment"));
            }
            Self::cancel_entry_batch(backend, current, None)
        })
    }

    fn cancel_invalidated_entry(
        &self,
        entry: &TxLogEntry,
        unspent: &HashMap<Commitment, (String, u64, u64)>,
    ) -> Result<()> {
        self.with_backend(|backend| {
            let parent = backend.parent_key_id();
            let Some(current) = retrieve_txs(
                backend,
                Some(entry.id),
                None,
                None,
                Some(&parent),
                false,
            )?
            .into_iter()
            .next()
            else {
                return Ok(());
            };
            if current.confirmed
                || !matches!(
                    current.tx_type,
                    TxLogEntryType::TxSent | TxLogEntryType::TxReverted
                )
                || current.tx_slate_state != Some(SlateState::Standard3)
            {
                return Ok(());
            }
            Self::cancel_entry_batch(backend, current, Some(unspent))
        })
    }
    pub(super) fn status_snapshot(
        &self,
        profile: [u8; 32],
        state: &str,
        error: Option<String>,
    ) -> Result<WalletSnapshot> {
        let state = if state == "ready" && self.catalogue_recovery_pending() {
            "recovering"
        } else {
            state
        };
        let scanned = self.with_backend(|backend| Ok(backend.last_scanned_block()?))?;
        let head = if scanned.hash.is_empty() {
            None
        } else {
            let hash = grin_core::core::hash::Hash::from_hex(&scanned.hash)
                .map_err(|_| Error::Invalid("wallet native head hash"))?;
            Some((scanned.height, crate::native::hash_bytes(hash)))
        };
        let balance = if matches!(state, "ready" | "recovering") {
            Some(self.with_backend(|backend| {
                let parent = backend.parent_key_id();
                let info = retrieve_info(backend, &parent, 1)?;
                let outputs =
                    retrieve_outputs(backend, None, false, None, Some(&parent))?;
                Ok((info, outputs.len()))
            })?)
        } else {
            None
        };
        let mut snapshot = wallet_snapshot(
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
    fn stored_transaction(&self, id: &str) -> Result<Option<Transaction>> {
        // Only canonical UUIDs from slates and logs may name stored transactions.
        let path = self
            .directory
            .join("wallet_data/saved_txs")
            .join(format!("{id}.grintx"));
        let bytes = match crate::secure_file::read_regular(&path, MAX_STORED_TX_BYTES, false) {
            Ok(bytes) => bytes,
            Err(Error::Io(error)) if error.kind() == std::io::ErrorKind::NotFound => {
                return Ok(None)
            }
            Err(error) => return Err(error),
        };
        let malformed = || Error::Message("invalid stored native transaction encoding".into());
        if !bytes.iter().all(u8::is_ascii_hexdigit) {
            return Err(malformed());
        }
        let hex = std::str::from_utf8(&bytes).map_err(|_| malformed())?;
        let bytes = grin_util::from_hex(hex).map_err(|_| malformed())?;
        let mut encoded = bytes.as_slice();
        let tx: Transaction = grin_core::ser::deserialize(
            &mut encoded,
            grin_core::ser::ProtocolVersion(1),
            grin_core::ser::DeserializationMode::Full,
        )
        .map_err(|_| malformed())?;
        if !encoded.is_empty() || tx.kernels().len() != 1 || tx.aggregate_fee_fields().is_err() {
            return Err(Error::Message(
                "invalid stored native transaction structure".into(),
            ));
        }
        Ok(Some(tx))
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
            Err(error) => return Err(error),
        };
        let i: Intent = serde_json::from_slice(&bytes)?;
        i.check_size()?;
        let original = decode_slatepack(&i.outgoing)?;
        if original.id.to_string() != i.id
            || original.amount != i.amount
            || original.state != SlateState::Standard1
        {
            return Err(Error::Invalid("invalid payment intent"));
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
            outgoing: intent.outgoing,
        }))
    }
    pub(super) fn resume(&self) -> Result<WithdrawalResult> {
        let intent = self.load_intent()?;
        if let Some((_, original)) = &intent {
            let stale = self.with_backend(|backend| {
                let parent = backend.parent_key_id();
                let entries = retrieve_txs(
                    backend,
                    None,
                    Some(original.id),
                    None,
                    Some(&parent),
                    false,
                )?;
                Ok(!entries
                    .iter()
                    .any(|entry| entry.tx_type == TxLogEntryType::TxSent))
            })?;
            if stale {
                self.clear_intent()?;
                return Ok(WithdrawalResult::Idle);
            }
        }
        self.cancel_orphaned(intent.as_ref().map(|(intent, _)| intent))?;
        if let Err((error, retry)) = self.rebroadcast() {
            if !retry {
                return Err(error);
            }
            log::warn!("transaction rebroadcast: {error}");
        }
        let pending = self.load_intent()?;
        match pending {
            Some((intent, original)) => Ok(WithdrawalResult::AwaitingResponse {
                id: intent.id,
                amount: intent.amount,
                fee: original.fee_fields.fee(),
                slatepack: intent.outgoing,
            }),
            None if intent.is_some() => Ok(WithdrawalResult::Completed),
            None => Ok(WithdrawalResult::Idle),
        }
    }
    pub(super) fn estimate(&self, amount: Option<u64>) -> Result<WithdrawalResult> {
        self.require_catalogue_ready()?;
        if self.load_intent()?.is_some() {
            return Err(Error::Invalid("a withdrawal is already pending"));
        }
        self.cancel_orphaned(None)?;
        self.with_backend(|backend| {
            let tip = self.require_withdrawal_tip(backend)?;
            let amount_includes_fee = amount.is_none();
            let (amount, truncated) = match amount {
                Some(amount) => (amount, false),
                None => max_payment_amount(backend, tip.0)?,
            };
            check_amount(amount)?;
            let args = payment_args(amount, amount_includes_fee, true);
            let slate = owner::init_send_tx(backend, None, args, false)?;
            let fee = slate.fee_fields.fee();
            let amount = if amount_includes_fee {
                amount
                    .checked_sub(fee)
                    .filter(|&net| net > 0)
                    .ok_or(Error::Invalid(
                        "spendable balance is too small to cover the withdrawal fee",
                    ))?
            } else {
                amount
            };
            check_estimated_payment_weight(fee)?;
            check_withdrawal_tip(backend, &tip)?;
            Ok(WithdrawalResult::Estimate {
                amount,
                fee,
                truncated,
            })
        })
    }

    fn require_withdrawal_tip(
        &self,
        backend: &mut WalletBackend<C, ExtKeychain>,
    ) -> Result<(u64, String)> {
        self.require_allocation_ready(backend)?;
        let scanned = backend.last_scanned_block()?;
        let tip = backend.w2n_client().get_chain_tip()?;
        if (scanned.height, scanned.hash) != tip {
            return Err(Error::Invalid(
                "Grin wallet is waiting to scan the current block. Retry after it refreshes.",
            ));
        }
        Ok(tip)
    }

    pub(super) fn offer(
        &self,
        amount: u64,
        amount_includes_fee: bool,
        expected_fee: Option<u64>,
    ) -> Result<WithdrawalResult> {
        check_amount(amount)?;
        if let Some((previous, original)) = self.load_intent()? {
            let fee = original.fee_fields.fee();
            let matches = if amount_includes_fee {
                previous.amount.checked_add(fee) == Some(amount)
            } else {
                previous.amount == amount
            };
            if matches {
                return Ok(WithdrawalResult::AwaitingResponse {
                    id: previous.id,
                    amount: previous.amount,
                    fee,
                    slatepack: previous.outgoing,
                });
            }
            return Err(Error::Message(format!(
                "pending payment {} exists; finalize its response before a different send",
                previous.id
            )));
        }
        self.cancel_orphaned(None)?;
        self.require_catalogue_ready()?;
        let slate = self.with_backend(|backend| {
            let tip = self.require_withdrawal_tip(backend)?;
            if amount_includes_fee && max_payment_amount(backend, tip.0)?.0 != amount {
                return Err(Error::Invalid(
                    "spendable balance changed. Preview the withdrawal again.",
                ));
            }
            let args = payment_args(amount, amount_includes_fee, false);
            let slate = owner::init_send_tx(backend, None, args, false)?;
            let checked = (|| {
                check_withdrawal_tip(backend, &tip)?;
                if expected_fee.is_some_and(|fee| slate.fee_fields.fee() != fee) {
                    return Err(Error::Invalid(
                        "withdrawal fee changed. Preview the withdrawal again.",
                    ));
                }
                let context =
                    backend.get_private_context(None, slate.id.as_bytes())?;
                if amount_includes_fee && !context.output_ids.is_empty() {
                    return Err(Error::Invalid(
                        "spendable balance changed. Preview the withdrawal again.",
                    ));
                }
                check_payment_weight(
                    context.input_ids.len() as u64,
                    context.output_ids.len() as u64,
                )
            })();
            if let Err(error) = checked {
                // Input selection saved a context, but outputs are still unlocked.
                let mut batch = backend.batch(None)?;
                batch.delete_private_context(slate.id.as_bytes())?;
                batch.commit()?;
                return Err(error);
            }
            owner::tx_lock_outputs(backend, None, &slate)?;
            Ok(slate)
        })?;
        let packer = plaintext_packer();
        let outgoing = packer.armor_slatepack(&packer.create_slatepack(&slate)?)?;
        let i = Intent {
            id: slate.id.to_string(),
            amount: slate.amount,
            outgoing,
        };
        self.save(&i)?;
        Ok(WithdrawalResult::AwaitingResponse {
            id: i.id,
            amount: i.amount,
            fee: slate.fee_fields.fee(),
            slatepack: i.outgoing,
        })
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
            return Err(Error::Invalid(
                "unsupported or incomplete recipient response",
            ));
        }
        let body = response
            .tx
            .as_ref()
            .ok_or(Error::Invalid("recipient transaction missing"))?;
        if !body.inputs().is_empty()
            || body.outputs().len() != 1
            || body.outputs()[0].features() != OutputFeatures::Plain
            || body.kernels().len() != 1
            || body.kernels()[0].features
                != (KernelFeatures::Plain {
                    fee: response.fee_fields,
                })
        {
            return Err(Error::Invalid(
                "recipient response must contain one plain output and no inputs",
            ));
        }

        Ok(())
    }
    fn decode_response(
        &self,
        packed: &str,
        intent: &Intent,
        original: &grin_wallet_libwallet::Slate,
    ) -> Result<grin_wallet_libwallet::Slate> {
        let slate = decode_slatepack(packed)?;
        if slate.id != original.id
            || slate.state != SlateState::Standard2
            || (slate.amount != 0 && slate.amount != intent.amount)
            || (slate.fee_fields.fee() != 0 && slate.fee_fields != original.fee_fields)
            || slate.num_participants != original.num_participants
            || slate.ttl_cutoff_height != original.ttl_cutoff_height
        {
            return Err(Error::Invalid("response does not match pending payment"));
        }
        Ok(slate)
    }
    pub fn finalize(&self, response: &str) -> Result<WithdrawalResult> {
        if response.len() > MAX_SLATEPACK_BYTES {
            return Err(Error::Invalid("response Slatepack is too large"));
        }
        let Some((intent, original)) = self.load_intent()? else {
            return Ok(WithdrawalResult::NoPendingWithdrawal);
        };
        let slate = self.decode_response(response, &intent, &original)?;
        Self::check_response(&slate, &original)?;
        let (tx, client) = self.with_backend(|backend| {
            let finalized = owner::finalize_tx(backend, None, &slate)?;
            let tx = finalized
                .tx
                .ok_or(Error::Invalid("finalized SDK transaction missing"))?;
            Ok((tx, backend.w2n_client().clone()))
        })?;
        self.clear_intent()?;
        if let Err(error) = owner::post_tx(&client, &tx, false) {
            if !matches!(error, grin_wallet_libwallet::Error::ClientCallback(_)) {
                return Err(error.into());
            }
            log::warn!(
                "withdrawal {} saved for automatic retry: {error}",
                intent.id
            );
        }
        Ok(WithdrawalResult::Completed)
    }

    pub fn cancel(&self, expected_id: Option<&str>) -> Result<bool> {
        let Some((intent, original)) = self.load_intent()? else {
            return Ok(false);
        };
        if expected_id.is_some_and(|expected| expected != intent.id) {
            return Ok(false);
        }
        self.with_backend(|backend| {
            let parent = backend.parent_key_id();
            let entry = retrieve_txs(
                backend,
                None,
                Some(original.id),
                None,
                Some(&parent),
                false,
            )?
            .into_iter()
            .find(|entry| entry.tx_type == TxLogEntryType::TxSent);
            let Some(entry) = entry else {
                return Ok(());
            };
            if entry.confirmed
                || entry.tx_slate_state == Some(SlateState::Standard3)
                || self
                    .matching_signed_transaction_in_backend(backend, &entry)?
                    .is_some()
            {
                return Err(Error::Invalid("cannot cancel a signed payment"));
            }
            Self::cancel_entry_batch(backend, entry, None)
        })?;
        self.clear_intent()?;
        Ok(true)
    }
}

fn plaintext_packer() -> Slatepacker<'static> {
    Slatepacker::new(SlatepackerArgs {
        sender: None,
        recipients: vec![],
        dec_key: None,
    })
}

fn decode_slatepack(packed: &str) -> Result<grin_wallet_libwallet::Slate> {
    let packer = plaintext_packer();
    let sp = packer.deser_slatepack(packed.as_bytes(), false)?;
    if sp.mode != 0 {
        return Err(Error::Invalid(
            "only plaintext manual Slatepacks are supported",
        ));
    }
    Ok(packer.get_slate(&sp)?)
}
fn has_pending_transactions<C: NodeClient>(
    backend: &WalletBackend<C, ExtKeychain>,
) -> Result<bool> {
    for entry in backend.tx_log_iter()? {
        let entry = entry.map_err(grin_wallet_libwallet::Error::from)?;
        if !entry.confirmed
            && matches!(
                entry.tx_type,
                TxLogEntryType::TxSent | TxLogEntryType::TxReceived | TxLogEntryType::TxReverted
            )
        {
            return Ok(true);
        }
    }
    Ok(false)
}

fn output_commitment(keychain: &ExtKeychain, output: &OutputData) -> Result<Commitment> {
    match &output.commit {
        Some(hex) if hex.bytes().all(|byte| byte.is_ascii_hexdigit()) => Ok(Commitment(
            grin_util::from_hex(hex)
                .map_err(|_| Error::Invalid("invalid wallet commitment"))?
                .try_into()
                .map_err(|_| Error::Invalid("invalid wallet commitment"))?,
        )),
        Some(_) => Err(Error::Invalid("invalid wallet commitment")),
        None => keychain
            .commit(output.value, &output.key_id, SwitchCommitmentType::Regular)
            .map_err(|error| Error::Message(error.to_string())),
    }
}

fn is_signed(tx: &Transaction) -> bool {
    tx.validate(Weighting::AsTransaction).is_ok()
}
fn max_payment_inputs() -> usize {
    ((global::max_block_weight() / 2 - Transaction::weight_by_iok(0, 1, 1)) / INPUT_WEIGHT) as usize
}

fn max_payment_amount<C: NodeClient>(
    backend: &mut WalletBackend<C, ExtKeychain>,
    height: u64,
) -> Result<(u64, bool)> {
    let parent = backend.parent_key_id();
    let mut values: Vec<_> = backend
        .iter()?
        .filter(|output| output.root_key_id == parent && output.eligible_to_spend(height, 1))
        .map(|output| output.value)
        .collect();
    values.sort_unstable();
    let max_inputs = max_payment_inputs();
    let truncated = values.len() > max_inputs;
    // With this gross debit Grin's final ascending window matches the largest batch exactly.
    let gross = values
        .into_iter()
        .rev()
        .take(max_inputs)
        .try_fold(0u64, |sum, value| {
            sum.checked_add(value)
                .ok_or(Error::Invalid("withdrawal total debit overflow"))
        })?;
    if gross == 0 {
        return Err(Error::Invalid("no spendable balance to withdraw"));
    }
    Ok((gross, truncated))
}

fn payment_args(amount: u64, amount_includes_fee: bool, estimate_only: bool) -> InitTxArgs {
    InitTxArgs {
        amount,
        minimum_confirmations: 1,
        max_outputs: if amount_includes_fee {
            max_payment_inputs() as u32
        } else {
            500
        },
        num_change_outputs: 1,
        selection_strategy_is_use_all: false,
        refresh_outputs_from_node: false,
        amount_includes_fee: Some(amount_includes_fee),
        estimate_only: Some(estimate_only),
        ..Default::default()
    }
}

fn check_withdrawal_tip<C: NodeClient>(
    backend: &mut WalletBackend<C, ExtKeychain>,
    tip: &(u64, String),
) -> Result<()> {
    if &backend.w2n_client().get_chain_tip()? != tip {
        return Err(Error::Invalid(
            "Grin head changed during withdrawal input selection",
        ));
    }
    Ok(())
}

fn check_estimated_payment_weight(fee: u64) -> Result<()> {
    // Grin's estimate exposes the fee, which is transaction weight times the fee base.
    check_payment_weight_limit(fee / global::get_accept_fee_base())
}

fn check_payment_weight(inputs: u64, change_outputs: u64) -> Result<()> {
    let outputs = change_outputs
        .checked_add(1)
        .ok_or(Error::Invalid("payment output count overflow"))?;
    check_payment_weight_limit(Transaction::weight_by_iok(inputs, outputs, 1))
}

fn check_payment_weight_limit(weight: u64) -> Result<()> {
    if weight > global::max_block_weight() / 2 {
        return Err(Error::Invalid(
            "payment exceeds native transaction weight limit",
        ));
    }
    Ok(())
}

const MAX_NATIVE_FEE: u64 = (1u64 << 40) - 1;

fn check_amount(amount: u64) -> Result<()> {
    if amount == 0 {
        return Err(Error::Invalid("amount must be positive"));
    }
    amount.checked_add(MAX_NATIVE_FEE).ok_or(Error::Invalid(
        "amount leaves insufficient headroom for a native fee",
    ))?;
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
        return Err(Error::Invalid(
            "amount must be a positive decimal with at most nine fractional digits",
        ));
    }
    let amount = whole
        .parse::<u64>()
        .map_err(|_| Error::Invalid("amount overflow"))?
        .checked_mul(1_000_000_000)
        .and_then(|v| {
            v.checked_add(if fraction.is_empty() {
                0
            } else {
                fraction.parse::<u64>().unwrap() * 10u64.pow(9 - fraction.len() as u32)
            })
        })
        .ok_or(Error::Invalid("amount overflow"))?;
    check_amount(amount)?;
    Ok(amount)
}

pub(crate) fn parse_withdrawal_amount(input: &str) -> Result<Option<u64>> {
    let input = input.trim();
    if input.is_empty() {
        Ok(None)
    } else {
        parse_amount(input).map(Some)
    }
}

#[cfg(test)]
#[path = "mod_tests.rs"]
pub(crate) mod tests;
