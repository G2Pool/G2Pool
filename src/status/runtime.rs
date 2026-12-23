use crate::{
    node::{Node, Published},
    objects::hex,
    Error, Result,
};
use grin_chain::SyncStatus;
use grin_core::core::hash::Hashed;
use serde::{Deserialize, Serialize};
use std::{
    net::SocketAddr,
    path::PathBuf,
    sync::{
        atomic::{AtomicUsize, Ordering},
        Arc, RwLock,
    },
};
pub(crate) const RESERVE: u64 = 1024 * 1024 * 1024;

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct WorkerSnapshot {
    pub name: String,
    pub online: bool,
    pub connections: usize,
    pub reporting_difficulty: Option<u64>,
    pub accepted_pool_shares: u64,
    pub accepted_local_shares: u64,
    pub blocks_found: u64,
    pub rejected_shares: u64,
    pub stale_shares: u64,
    pub estimated_gps_5m: f64,
    pub estimated_gps_15m: f64,
    pub last_share_secs_ago: Option<u64>,
    pub offline_secs: Option<u64>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct StratumSnapshot {
    pub connected_workers: usize,
    pub connections: usize,
    pub accepted_pool_shares: u64,
    pub accepted_local_shares: u64,
    pub blocks_found: u64,
    pub rejected_shares: u64,
    pub stale_shares: u64,
    pub estimated_gps_5m: f64,
    pub estimated_gps_15m: f64,
    pub workers: Vec<WorkerSnapshot>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ConditionSnapshot {
    pub component: String,
    pub message: String,
    pub secs: u64,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(tag = "state", rename_all = "snake_case", deny_unknown_fields)]
pub enum MiningSnapshot {
    Ready {
        last_publication_age_seconds: Option<u64>,
        job_id: u64,
        height: u64,
        difficulty: u64,
        pool_difficulty: u64,
        native_parent: String,
        pool_parent: Option<String>,
    },
    Waiting {
        last_publication_age_seconds: Option<u64>,
        reason: String,
    },
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Snapshot {
    pub pool_name: String,
    pub pool_id: String,
    pub updated_at: i64,
    pub state: String,
    pub native_height: u64,
    pub native_head: String,
    pub native_peer_count: usize,
    pub pool_peer_count: usize,
    pub verified_outbound: Vec<SocketAddr>,
    pub native_syncing: bool,
    pub native_sync_status: String,
    pub pool_recovering: bool,
    pub pool_tip: Option<String>,
    pub payout_estimate: Option<super::payout::Estimate>,
    pub free_disk_bytes: Option<u64>,
    pub database_bytes: u64,
    pub database_limit_bytes: u64,
    pub database_allocated_bytes: u64,
}
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct WalletSnapshot {
    pub account: String,
    pub pool_id: String,
    pub native_height: u64,
    pub native_head: String,
    pub updated_at: i64,
    pub state: String,
    pub scanned_pmmr_position: u64,
    pub balance: Option<grin_wallet_libwallet::WalletInfo>,
    pub output_count: usize,
    pub error: Option<String>,
    pub withdrawal: Option<crate::wallet::payments::Withdrawal>,
}

pub fn wallet_snapshot(
    account: &[u8; 33],
    pool_id: &[u8; 32],
    head: Option<(u64, [u8; 32])>,
    scanned_pmmr_position: u64,
    state: &str,
    balance: Option<(grin_wallet_libwallet::WalletInfo, usize)>,
    error: Option<String>,
) -> WalletSnapshot {
    let (native_height, native_head) = head
        .map(|(height, hash)| (height, hex(&hash)))
        .unwrap_or_default();
    let (balance, output_count) =
        balance.map_or((None, 0), |(balance, count)| (Some(balance), count));
    WalletSnapshot {
        account: hex(account),
        pool_id: hex(pool_id),
        native_height,
        native_head,
        updated_at: crate::unix_now_i64(),
        state: state.into(),
        scanned_pmmr_position,
        balance,
        output_count,
        error,
        withdrawal: None,
    }
}

fn sync_label(status: SyncStatus) -> String {
    match status {
        SyncStatus::Initial => "Initializing".into(),
        SyncStatus::NoSync => "Synchronized".into(),
        SyncStatus::AwaitingPeers(_) => "Waiting for Grin peers".into(),
        SyncStatus::HeaderSync {
            sync_head,
            highest_height: 0,
            ..
        } => format!("Headers: {}", sync_head.height),
        SyncStatus::HeaderSync {
            sync_head,
            highest_height,
            ..
        } => format!("Headers: {} / {highest_height}", sync_head.height),
        SyncStatus::TxHashsetPibd {
            completed_leaves,
            leaves_required,
            errored,
            aborted,
            ..
        } => format!(
            "State reconstruction: {completed_leaves} / {leaves_required}{}",
            if errored || aborted {
                " (restarting)"
            } else {
                ""
            }
        ),
        SyncStatus::TxHashsetDownload(stats) => format!(
            "State download: {} / {} bytes",
            stats.downloaded_size, stats.total_size
        ),
        SyncStatus::TxHashsetSetup { .. } => "Preparing state validation".into(),
        SyncStatus::TxHashsetKernelsValidation {
            kernels,
            kernels_total,
        } => format!("Validating kernels: {kernels} / {kernels_total}"),
        SyncStatus::TxHashsetRangeProofsValidation {
            rproofs,
            rproofs_total,
        } => format!("Validating range proofs: {rproofs} / {rproofs_total}"),
        SyncStatus::TxHashsetSave => "Saving validated state".into(),
        SyncStatus::TxHashsetDone => "State synchronized".into(),
        SyncStatus::BodySync {
            current_height,
            highest_height,
        } => format!("Blocks: {current_height} / {highest_height}"),
        SyncStatus::Shutdown => "Stopping Grin".into(),
    }
}

fn state(
    syncing: bool,
    recovering: bool,
    native_peers: usize,
    require_native_peers: bool,
    pool_peers: usize,
    pool_ready: bool,
    pressure: bool,
) -> &'static str {
    if pressure {
        "degraded"
    } else if syncing {
        "syncing"
    } else if recovering {
        "recovering"
    } else if (require_native_peers && native_peers == 0) || pool_peers == 0 {
        "disconnected"
    } else if !pool_ready {
        "warming"
    } else {
        "connected"
    }
}
#[derive(Clone)]
pub struct Status {
    pool_name: String,
    pool_id: String,
    pub(crate) chain: Arc<grin_chain::Chain>,
    pub(crate) profile: crate::native::Profile,
    native_peer_count: Arc<dyn Fn() -> usize + Send + Sync>,
    published: Arc<RwLock<Published>>,
    pool_peer_count: Arc<AtomicUsize>,
    verified_outbound: Arc<RwLock<Vec<SocketAddr>>>,
    sync: Arc<grin_chain::SyncState>,
    path: PathBuf,
    pub(crate) database: crate::storage::SnapshotReader,
}
impl Status {
    pub fn new(
        node: &Node,
        pool_name: String,
        path: PathBuf,
        native_peer_count: impl Fn() -> usize + Send + Sync + 'static,
    ) -> Self {
        Self {
            pool_name,
            pool_id: crate::objects::hex(&node.profile.pool_id),
            chain: node.chain.clone(),
            profile: node.profile.clone(),
            native_peer_count: Arc::new(native_peer_count),
            published: node.published.clone(),
            pool_peer_count: node.connected.clone(),
            verified_outbound: node.verified_outbound.clone(),
            sync: node.native_sync.clone(),
            path,
            database: node.store.reader(),
        }
    }
    pub fn snapshot(&self) -> Result<Snapshot> {
        self.snapshot_with_publication()
            .map(|(snapshot, _, _)| snapshot)
    }

    pub(crate) fn snapshot_with_publication(
        &self,
    ) -> Result<(
        Snapshot,
        Option<crate::storage::Revision>,
        Option<Arc<crate::consensus::PayoutRecord>>,
    )> {
        let publication = self
            .published
            .read()
            .map_err(|_| Error::Invalid("publication snapshot poisoned"))?
            .clone();
        let pool_peer_count = self.pool_peer_count.load(Ordering::Acquire);
        let verified_outbound = self
            .verified_outbound
            .read()
            .unwrap_or_else(|e| e.into_inner())
            .clone();
        let sync_status = self.sync.status();
        let syncing = sync_status != SyncStatus::NoSync;
        let head = self
            .chain
            .head_header()
            .map_err(|error| Error::NativeUnavailable(error.to_string()))?;
        let free = fs2::available_space(&self.path).ok();
        let pressure = free.is_none_or(|bytes| bytes < RESERVE);
        let native_hash = crate::native::hash_bytes(head.hash());
        let native_head = crate::objects::hex(&native_hash);
        let pool_ready = publication.matches_native(head.height, native_hash);
        let current_pool = !syncing && !publication.recovering && pool_ready;
        let payout_estimate = publication.payout_estimate.filter(|estimate| {
            current_pool
                && estimate.native_height == head.height
                && estimate.native_head == native_head
        });
        let native_peer_count = (self.native_peer_count)();
        let require_native_peers = matches!(
            self.profile.network,
            grin_core::global::ChainTypes::Mainnet | grin_core::global::ChainTypes::Testnet
        );
        let snapshot = Snapshot {
            pool_name: self.pool_name.clone(),
            pool_id: self.pool_id.clone(),
            updated_at: crate::unix_now_i64(),
            state: state(
                syncing,
                publication.recovering,
                native_peer_count,
                require_native_peers,
                pool_peer_count,
                pool_ready,
                pressure,
            )
            .into(),
            native_height: head.height,
            native_head,
            payout_estimate,
            native_peer_count,
            pool_peer_count,
            verified_outbound,
            native_syncing: syncing,
            native_sync_status: sync_label(sync_status),
            pool_recovering: publication.recovering,
            pool_tip: publication
                .revision
                .as_ref()
                .filter(|_| current_pool)
                .and_then(|revision| revision.tip)
                .map(|tip| crate::objects::hex(&tip)),
            free_disk_bytes: free,
            database_bytes: self.database.used_bytes()?,
            database_limit_bytes: self.database.byte_limit(),
            database_allocated_bytes: self.database.allocated_bytes()?,
        };
        Ok((snapshot, publication.revision, publication.payout_record))
    }
}

#[cfg(test)]
#[path = "runtime_tests.rs"]
mod tests;
