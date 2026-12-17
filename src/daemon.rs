use crate::{
    codec::{decode, hash, Id, RewardAppend, WalletCatalogue},
    limits::Limits,
    mining::{
        stratum::{self, Mining},
        Template,
    },
    native::{self, Profile},
    network::{
        peers::SharedBook,
        seeds::{self, Seed},
    },
    node::Node,
    objects::hex,
    storage::{StorageLimits, Store},
    wallet::{
        payments::{load_passphrase, DirectNodeClient, Payments},
        Signer,
    },
    Error, Result,
};
use grin_core::{
    consensus::BLOCK_TIME_SEC,
    core::{hash::Hashed, transaction::aggregate, Transaction, Weighting},
    global::{self, ChainTypes},
};
use grin_servers::{Server, ServerConfig};
use grin_util::ZeroingString;
use std::io::IsTerminal;
use std::{
    fs,
    net::{IpAddr, SocketAddr, TcpListener},
    path::{Path, PathBuf},
    sync::{atomic::{AtomicBool, Ordering}, mpsc, Arc, Mutex},
    thread,
    time::{Duration, Instant},
};

use tokio::{
    runtime::{Handle, Runtime as TokioRuntime},
    sync::{watch, Notify},
    task::JoinHandle,
};

// The mempool, native head and pool selection already trigger new work.
// Refresh the signed timestamp once per Grin target interval even when idle.
const JOB_REFRESH_INTERVAL: Duration = Duration::from_secs(BLOCK_TIME_SEC);

pub struct Config {
    pub data: PathBuf,
    pub network: ChainTypes,
    pub wallet_passphrase_file: Option<PathBuf>,
    pub pool_file: Option<PathBuf>,
    pub pool_seeds: Vec<Seed>,
    pub stratum: SocketAddr,
    pub pool_listeners: Vec<SocketAddr>,
    pub grin_host: IpAddr,
    pub grin_port: u16,
    pub grin_api: Option<SocketAddr>,
    pub pool_api: Option<SocketAddr>,
    pub evaluation: Limits,
    pub storage: StorageLimits,
    pub jobs: stratum::Retention,
}
fn default_grin_host() -> IpAddr {
    IpAddr::V4(std::net::Ipv4Addr::UNSPECIFIED)
}
pub fn private_api_secret(path: &Path) -> Result<String> {
    let secret = hex(&rand::random::<[u8; 32]>());
    crate::secure_file::publish_atomic(path, format!("{secret}\n").as_bytes(), true)?;
    Ok(secret)
}

fn ensure_owner_api_secret(path: &Path) -> Result<String> {
    let bytes = match crate::secure_file::read_regular(path, 4096, true) {
        Ok(bytes) => bytes,
        Err(Error::Io(error)) if error.kind() == std::io::ErrorKind::NotFound => {
            let secret = hex(&rand::random::<[u8; 32]>());
            crate::secure_file::publish_atomic(path, format!("{secret}\n").as_bytes(), false)?;
            return Ok(secret);
        }
        Err(error) => return Err(error),
    };
    let contents = std::str::from_utf8(&bytes)
        .map_err(|_| Error::Invalid("Grin Owner API secret must be UTF-8"))?;
    let line = contents
        .lines()
        .next()
        .filter(|line| !line.trim().is_empty())
        .ok_or(Error::Invalid("Grin Owner API secret is empty"))?;
    Ok(line.to_owned())
}

impl Config {
    pub(crate) fn load(
        base: PathBuf,
        network: ChainTypes,
        pool_file: Option<PathBuf>,
        stratum: Option<SocketAddr>,
        mut pool_listeners: Vec<SocketAddr>,
        grin: Option<SocketAddr>,
    ) -> Result<Self> {
        let testnet = network == ChainTypes::Testnet;
        let data = base.join(if testnet { "testnet" } else { "mainnet" });
        if pool_listeners.is_empty() {
            pool_listeners.push(([0, 0, 0, 0], if testnet { 13417 } else { 3417 }).into());
        }
        pool_listeners.sort_unstable();
        pool_listeners.dedup();
        let config = Self {
            data,
            network,
            wallet_passphrase_file: None,
            pool_file,
            pool_seeds: Vec::new(),
            stratum: stratum
                .unwrap_or_else(|| ([127, 0, 0, 1], if testnet { 13420 } else { 3420 }).into()),
            pool_listeners,
            grin_host: grin.map(|a| a.ip()).unwrap_or_else(default_grin_host),
            grin_port: grin
                .map(|a| a.port())
                .unwrap_or(if testnet { 13418 } else { 3418 }),
            grin_api: None,
            pool_api: None,
            evaluation: Limits::default(),
            storage: StorageLimits::default(),
            jobs: stratum::Retention::default(),
        };
        config.validate_listeners()?;
        Ok(config)
    }

    pub(crate) fn validate_listeners(&self) -> Result<()> {
        let (first, remaining) = self
            .pool_listeners
            .split_first()
            .ok_or(Error::Invalid("pool listener address is required"))?;
        let pool_port = first.port();
        if remaining.iter().any(|address| address.port() != pool_port) {
            return Err(Error::Invalid("pool listeners must use the same port"));
        }
        let ports = [self.stratum.port(), pool_port, self.grin_port];
        if ports.contains(&0) || self.pool_api.is_some_and(|address| address.port() == 0) {
            return Err(Error::Invalid("listener port must not be zero"));
        }
        for (index, port) in ports.iter().enumerate() {
            if ports[..index].contains(port) {
                return Err(Error::Invalid(
                    "listener ports must be distinct (Stratum, pool peer, and Grin P2P)",
                ));
            }
        }
        if let Some(address) = self.grin_api {
            if address.port() == 0 {
                return Err(Error::Invalid(
                    "Grin HTTP API listener port must not be zero",
                ));
            }
            if ports.contains(&address.port()) {
                return Err(Error::Invalid(
                    "Grin HTTP API listener port must be distinct from other listener ports",
                ));
            }
        }
        if self.pool_api.is_some_and(|address| {
            ports.contains(&address.port())
                || self
                    .grin_api
                    .is_some_and(|grin| grin.port() == address.port())
        }) {
            return Err(Error::Invalid("pool API listener port must be distinct"));
        }
        Ok(())
    }

    pub(crate) fn bootstrap_peers(&self, pool: &crate::pool::Pool) -> Result<Vec<Seed>> {
        let mut peers = pool.peers(self.network);
        peers.extend_from_slice(&self.pool_seeds);
        seeds::validate(peers)
    }
}
pub fn open_node_lock(data: &std::path::Path) -> Result<fs::File> {
    crate::secure_file::open_lock(&data.join("node.lock"))
}
fn initialize_wallet<C: grin_wallet_libwallet::NodeClient + 'static>(
    data: &std::path::Path,
    existed: bool,
    client: C,
    passphrase: ZeroingString,
) -> Result<Payments<C>> {
    if crate::wallet::exists(data)? != existed {
        return Err(Error::Invalid("wallet changed during startup"));
    }
    (if existed {
        Payments::open_with_passphrase(data, client, passphrase)
    } else {
        Payments::create_with_passphrase(data, client, passphrase)
    })
    .map_err(|error| Error::NativeUnavailable(format!("wallet service: {error}")))
}

type PreparationResult = Result<Option<crate::mining::Prepared>>;

/// One owned preparation at a time. The next task captures current state
/// only after the previous result is consumed or discarded.
#[derive(Default)]
struct PreparationTask(Option<JoinHandle<PreparationResult>>);

impl PreparationTask {
    fn start(
        &mut self,
        runtime: &Handle,
        wake: &Arc<Notify>,
        work: impl FnOnce() -> PreparationResult + Send + 'static,
    ) -> bool {
        if self.0.is_some() {
            return false;
        }
        let wake = wake.clone();
        self.0 = Some(runtime.spawn_blocking(move || {
            let result = work();
            wake.notify_one();
            result
        }));
        true
    }

    fn refill_catalogue<C: grin_wallet_libwallet::NodeClient + 'static>(
        &mut self,
        runtime: &Handle,
        wake: &Arc<Notify>,
        wallet: Arc<Signer>,
        payments: Arc<Payments<C>>,
        profile: Profile,
        check: impl FnMut() -> Result<()> + Send + 'static,
    ) -> bool {
        self.start(runtime, wake, move || {
            if let Err(error) = wallet.prepare_catalogue_rewards(&payments, &profile, check) {
                if !matches!(error, Error::Cancelled | Error::View) {
                    log::warn!("catalogue reserve refill deferred: {error}");
                }
            }
            Ok(None)
        })
    }

    async fn wait(&mut self, wake: &Notify) -> Result<Option<PreparationResult>> {
        let completion = async {
            match self.0.as_mut() {
                Some(worker) => worker.await,
                None => std::future::pending().await,
            }
        };
        tokio::select! {
            biased;
            result = completion => {
                self.0 = None;
                result.map(Some).map_err(|_| Error::Invalid("template preparation panicked"))
            },
            _ = tokio::time::timeout(Duration::from_millis(100), wake.notified()) => Ok(None),
        }
    }

    async fn join(&mut self) -> PreparationResult {
        match self.0.take() {
            Some(worker) => worker
                .await
                .map_err(|_| Error::Invalid("template preparation panicked"))?,
            None => Ok(None),
        }
    }
}

fn preparation_deferred(error: &Error) -> bool {
    matches!(
        error,
        Error::View
            | Error::Expired
            | Error::Future
            | Error::Capacity(_)
            | Error::EvaluationTime
            | Error::Unavailable(_)
            | Error::NativeUnavailable(_)
    )
}

fn transaction_mark(
    pool: &grin_servers::ServerTxPool,
) -> Option<(usize, Option<grin_util::secp::pedersen::Commitment>)> {
    // Grin appends to its public transaction pool. The size and the newest
    // entry's first kernel detect arrivals even when an older entry is evicted.
    pool.try_read().map(|pool| {
        let entries = &pool.txpool.entries;
        let newest = entries
            .last()
            .and_then(|entry| entry.tx.kernels().first())
            .map(|kernel| kernel.excess);
        (entries.len(), newest)
    })
}

#[derive(Default)]
struct TransactionSelection {
    checked: Option<(Id, Id, bool)>,
    binding_fallback: Option<Id>,
}

impl TransactionSelection {
    fn select<B: grin_pool::BlockChain>(
        &mut self,
        pool: impl std::ops::Deref<Target = grin_pool::Pool<B>>,
        view: &native::View<'_>,
        limit: u64,
        reward_count: usize,
        exclude_low_kernels: bool,
    ) -> Result<Transaction> {
        if exclude_low_kernels {
            self.binding_fallback = Some(view.head.hash);
        }
        let exclude = self.binding_fallback == Some(view.head.hash);
        if pool.entries.is_empty() {
            return Ok(Transaction::empty());
        }
        // Including every entry makes fee ordering unnecessary. The sum of
        // their weights plus Grin's coinbase is an upper bound before cut-through.
        let coinbase = Transaction::weight_by_iok(0, 1, 1);
        let native_limit = global::max_block_weight();
        let weight = pool.entries.iter().try_fold(coinbase, |weight, entry| {
            weight
                .checked_add(entry.tx.weight())
                .filter(|sum| *sum <= native_limit)
        });
        let Some(weight) = weight else {
            // Avoid copying an unbounded number of native blocks' worth of
            // transactions just to release the read lock in this case.
            return Self::select_ordered(&pool, view, limit, reward_count, exclude);
        };
        let snapshot = grin_pool::Pool {
            entries: if exclude {
                // Filter before Grin builds dependency buckets. Its native input
                // validation will also drop children of skipped parents.
                pool.entries
                    .iter()
                    .filter(|entry| entry.tx.kernels().iter().all(native::kernel_passes_floor))
                    .cloned()
                    .collect()
            } else {
                pool.entries.clone()
            },
            blockchain: pool.blockchain.clone(),
            name: pool.name.clone(),
        };
        // The caller can pass a mapped mempool read guard. Drop it before
        // aggregating, verifying proofs or taking native chain locks.
        drop(pool);
        if snapshot.entries.is_empty() {
            return Ok(Transaction::empty());
        }
        let weight = if exclude {
            snapshot
                .entries
                .iter()
                .fold(coinbase, |sum, entry| sum + entry.tx.weight())
        } else {
            weight
        };
        if weight <= limit {
            let candidate = match aggregate(&snapshot.all_transactions()) {
                Ok(candidate) => candidate,
                Err(error) => return Self::empty_fallback(view, error),
            };
            if !RewardAppend::fits_transaction(reward_count, &candidate) {
                return Self::select_ordered(&snapshot, view, limit, reward_count, false);
            }
            // Bind the complete bytes and the NRD feature state to the body
            // head. The current weight and append bounds apply even on a hit.
            let key = if native::cacheable_body(&candidate.body) {
                let digest = hash("MINEABLE_TRANSACTIONS", &native::native_bytes(&candidate)?);
                Some((view.head.hash, digest, global::is_nrd_enabled()))
            } else {
                None
            };
            if key.is_some() && self.checked == key {
                return Ok(candidate);
            }
            if view.transaction_eligible(&candidate)? {
                let header = view.anchor(&view.head)?;
                let mut selected = match snapshot.validate_raw_txs(
                    &[candidate],
                    None,
                    &header,
                    Weighting::AsLimitedTransaction(limit),
                ) {
                    Ok(selected) => selected,
                    Err(error) => return Self::empty_fallback(view, error),
                };
                if let Some(transaction) = selected.pop() {
                    view.check()?;
                    self.checked = key;
                    return Ok(transaction);
                }
            }
        }
        Self::select_ordered(&snapshot, view, limit, reward_count, false)
    }

    fn select_ordered<B: grin_pool::BlockChain>(
        pool: &grin_pool::Pool<B>,
        view: &native::View<'_>,
        limit: u64,
        reward_count: usize,
        exclude_low_kernels: bool,
    ) -> Result<Transaction> {
        let transactions = match pool.prepare_mineable_transactions(limit) {
            Ok(transactions) => transactions,
            Err(error) => return Self::empty_fallback(view, error),
        };
        let selected = match aggregate(&transactions) {
            Ok(selected) => selected,
            Err(error) => return Self::empty_fallback(view, error),
        };
        if (!exclude_low_kernels || selected.kernels().iter().all(native::kernel_passes_floor))
            && RewardAppend::fits_transaction(reward_count, &selected)
            && view.transaction_eligible(&selected)?
        {
            return Ok(selected);
        }

        // Grin's mempool can retain next-block constraints from a taller
        // branch. Filter in dependency order for kernel floor, eligibility, and
        // append size. Check the cut-through inputs so children can spend a
        // retained parent's output without requiring that output in the UTXO set.
        let weighting = Weighting::AsLimitedTransaction(limit);
        let mut retained = Vec::new();
        let mut selected = Transaction::empty();
        for tx in transactions {
            if exclude_low_kernels && !tx.kernels().iter().all(native::kernel_passes_floor) {
                continue;
            }
            retained.push(tx);
            let candidate = match aggregate(&retained) {
                Ok(candidate) => candidate,
                Err(error) => return Self::empty_fallback(view, error),
            };
            if RewardAppend::fits_transaction(reward_count, &candidate)
                && candidate.body.validate_read(weighting).is_ok()
                && view.transaction_eligible(&candidate)?
                && pool.blockchain.validate_tx(&candidate).is_ok()
            {
                selected = candidate;
                continue;
            }
            retained.pop();
        }
        Ok(selected)
    }

    fn empty_fallback(view: &native::View<'_>, error: impl std::fmt::Display) -> Result<Transaction> {
        view.check()?;
        log::warn!("Grin mempool selection failed ({error}), mining without transactions");
        Ok(Transaction::empty())
    }
}

async fn continue_acquisitions(
    node: Arc<Mutex<Node>>,
    mut stop_rx: watch::Receiver<bool>,
    wake: Arc<Notify>,
) -> Result<()> {
    while !*stop_rx.borrow() {
        let node = node.clone();
        let result = tokio::task::spawn_blocking(move || {
            let turn = node
                .lock()
                .map_err(|_| Error::Invalid("node poisoned"))?
                .prepare_acquisition_continuation()?;
            let Some(turn) = turn else {
                return Ok(false);
            };
            let (turn, outcome) = turn.run();
            let progressed = turn.progressed(&outcome);
            node.lock()
                .map_err(|_| Error::Invalid("node poisoned"))?
                .finish_turn(turn, outcome)
                .map(|_| progressed)
        })
        .await
        .map_err(|_| Error::Invalid("pool acquisition worker panicked"))?;
        match result {
            Ok(true) => continue,
            Ok(false) => {}
            Err(Error::Cancelled) if *stop_rx.borrow() => break,
            Err(error @ Error::Invalid("node poisoned")) => return Err(error),
            Err(error) if preparation_deferred(&error) => {}
            Err(error) => log::warn!("pool acquisition continuation: {error}"),
        }
        tokio::select! {
            biased;
            changed = stop_rx.changed() => {
                if changed.is_err() {
                    break;
                }
            },
            _ = tokio::time::timeout(Duration::from_millis(100), wake.notified()) => {},
        }
    }
    Ok(())
}

async fn maintain_recovery(
    node: Arc<Mutex<Node>>,
    solutions: crate::mining::submission::Solutions,
    reporting: Arc<crate::status::reporting::Reporting>,
    stop: Arc<AtomicBool>,
    stop_rx: watch::Receiver<bool>,
) -> Result<()> {
    let (critical, native_sync) = {
        let node = node.clone();
        tokio::task::spawn_blocking(move || {
            let node = node.lock().map_err(|_| Error::Invalid("node poisoned"))?;
            Ok::<_, Error>((node.critical.clone(), node.native_sync.clone()))
        })
        .await
        .map_err(|_| Error::Invalid("recovery initialization panicked"))??
    };
    let mut recovery_retry = Instant::now();
    let mut solution_retry = Instant::now();
    let turn = move || {
        let mut recover_head = || -> Result<()> {
            if stop.load(Ordering::Acquire) || Instant::now() < recovery_retry {
                return Ok(());
            }
            let result = (|| -> Result<bool> {
                let critical_guard = match critical.try_lock() {
                    Ok(guard) => guard,
                    Err(std::sync::TryLockError::WouldBlock) => return Ok(false),
                    Err(_) => return Err(Error::Invalid("critical validation poisoned")),
                };
                let recovery = node
                    .lock()
                    .map_err(|_| Error::Invalid("node poisoned"))?
                    .prepare_recovery()?;
                let Some(recovery) = recovery else {
                    return Ok(false);
                };
                // Once mining has a parent, ordinary peer slots bound the
                // investigation of saved alternatives.
                let _critical = recovery.needs_mining_parent().then_some(critical_guard);
                let result = recovery.run();
                let progressed = result.progressed();
                node.lock()
                    .map_err(|_| Error::Invalid("node poisoned"))?
                    .finish_recovery(result)?;
                Ok(progressed)
            })();
            let delay = match result {
                Ok(true) => {
                    reporting.condition("Pool recovery", None);
                    recovery_retry = Instant::now();
                    return Ok(());
                }
                Ok(false) | Err(Error::View) => {
                    reporting.condition("Pool recovery", None);
                    Duration::from_millis(100)
                }
                Err(Error::NativeUnavailable(_)) if native_sync.is_syncing() => {
                    reporting.condition("Pool recovery", None);
                    Duration::from_secs(1)
                }
                Err(error) if preparation_deferred(&error) => {
                    let message = error.to_string();
                    if reporting.condition("Pool recovery", Some(message)) {
                        log::info!("pool recovery retryable: {error}");
                    }
                    Duration::from_secs(1)
                }
                Err(Error::Cancelled) if stop.load(Ordering::Acquire) => return Ok(()),
                Err(error) => return Err(error),
            };
            recovery_retry = Instant::now() + delay;
            Ok(())
        };
        if stop.load(Ordering::Acquire) {
            return Ok(None);
        }
        if Instant::now() >= solution_retry {
            let rescue = Node::retry_native_winners(&node);
            // Replay must still drain the journal when rescuing a remote
            // winner failed because that same journal was full.
            let replay = solutions.replay_with(&node, &mut recover_head);
            let mut outcome = Ok(());
            for result in [rescue, replay] {
                if let Err(error) = result {
                    if !preparation_deferred(&error) {
                        outcome = Err(error);
                        break;
                    }
                    if outcome.is_ok() {
                        outcome = Err(error);
                    }
                }
            }
            match outcome {
                Ok(()) => {
                    reporting.condition("Solution recovery", None);
                }
                Err(error) if preparation_deferred(&error) => {
                    let message = error.to_string();
                    if reporting.condition("Solution recovery", Some(message.clone())) {
                        log::warn!("solution recovery pending: {message}");
                    }
                }
                Err(Error::Cancelled) if stop.load(Ordering::Acquire) => return Ok(None),
                Err(error) => return Err(error),
            }
            solution_retry = Instant::now() + Duration::from_secs(1);
        }
        // Recovery releases the critical lock between bounded turns. Keep
        // progressing, while still checking the native solution deadline.
        recover_head()?;
        Ok(Some(recovery_retry.min(solution_retry)))
    };
    run_maintenance(turn, stop_rx).await
}

async fn maintain_storage(
    node: Arc<Mutex<Node>>,
    mining: Arc<Mining>,
    peer_book: SharedBook,
    reporting: Arc<crate::status::reporting::Reporting>,
    stop: Arc<AtomicBool>,
    stop_rx: watch::Receiver<bool>,
) -> Result<()> {
    let mut last_collection = Instant::now() - crate::node::collection_interval(false);
    let mut next_collection_check = Instant::now();
    let mut collection_followup = None;
    let mut storage_pressure = false;
    let save_interval = Duration::from_secs(30);
    let mut next_save = Instant::now();
    let turn = move || {
        if stop.load(Ordering::Acquire) {
            return Ok(None);
        }
        if Instant::now() >= next_save {
            match persist_peer_book(&peer_book) {
                Ok(()) => {
                    reporting.condition("Address book", None);
                }
                Err(error) => {
                    if reporting.condition("Address book", Some(error.to_string())) {
                        log::warn!("peer persistence retryable: {error}");
                    }
                }
            }
            next_save = Instant::now() + save_interval;
        }
        let now = Instant::now();
        if now >= next_collection_check {
            next_collection_check = now + Duration::from_secs(1);
            storage_pressure = node
                .lock()
                .map_err(|_| Error::Invalid("node poisoned"))?
                .store
                .under_pressure()?;
            let message = "Pool database is under pressure. Peer acquisition is restricted.";
            if reporting.condition(
                "Pool database",
                storage_pressure.then(|| message.to_owned()),
            ) && storage_pressure
            {
                log::warn!("{message}");
            }
        }
        if collection_followup.map_or_else(
            || crate::node::collection_due(last_collection.elapsed(), storage_pressure),
            |followup| now >= followup,
        ) {
            let started = Instant::now();
            let result = {
                // Publication holds the node lock while it registers a job.
                // Take the retention snapshot under that same lock.
                let mut node = node.lock().map_err(|_| Error::Invalid("node poisoned"))?;
                let pinned_by_job = mining.job_pin_check()?;
                node.collect_turn(
                    crate::unix_now_i64()
                        - crate::storage::sharechain::ACQUISITION_LIFETIME as i64,
                    &pinned_by_job,
                )
            };
            let finished = Instant::now();
            collection_followup = match result {
                Ok(stats) => {
                    reporting.condition("Storage collection", None);
                    stats.pending().then(|| {
                        finished + crate::node::collection_followup_delay(finished - started)
                    })
                }
                Err(Error::Cancelled) if stop.load(Ordering::Acquire) => return Ok(None),
                Err(error) => {
                    if reporting.condition("Storage collection", Some(error.to_string())) {
                        log::warn!("storage collection retryable: {error}");
                    }
                    Some(finished + Duration::from_secs(1))
                }
            };
            last_collection = finished;
        }
        let next_collection = collection_followup.unwrap_or_else(|| {
            last_collection + crate::node::collection_interval(storage_pressure)
        });
        Ok(Some(next_save.min(next_collection_check).min(next_collection)))
    };
    run_maintenance(turn, stop_rx).await
}

async fn run_maintenance(
    mut turn: impl FnMut() -> Result<Option<Instant>> + Send + 'static,
    mut stop_rx: watch::Receiver<bool>,
) -> Result<()> {
    // The runtime's thread-start hook sets the Grin chain type on blocking workers.
    while !*stop_rx.borrow() {
        let (next_turn, deadline) = tokio::task::spawn_blocking(move || {
            let deadline = turn();
            (turn, deadline)
        })
        .await
        .map_err(|_| Error::Invalid("maintenance worker panicked"))?;
        turn = next_turn;
        let Some(deadline) = deadline? else {
            break;
        };
        tokio::select! {
            biased;
            changed = stop_rx.changed() => {
                if changed.is_err() {
                    break;
                }
            },
            _ = tokio::time::sleep_until(deadline.into()) => {},
        }
    }
    Ok(())
}

fn persist_peer_book(book: &SharedBook) -> Result<()> {
    let pending = book.read().unwrap_or_else(|e| e.into_inner()).persistence();
    if let Some(pending) = pending {
        let generation = pending.write()?;
        book.write()
            .unwrap_or_else(|e| e.into_inner())
            .persisted(generation);
    }
    Ok(())
}

fn service_runtime(network: ChainTypes) -> std::io::Result<TokioRuntime> {
    tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .max_blocking_threads(32)
        .thread_name("g2pool-rt")
        .on_thread_start(move || global::set_local_chain_type(network))
        .enable_all()
        .build()
}

struct Runtime {
    server: Option<Server>,
    stop: Arc<AtomicBool>,
    stop_tx: watch::Sender<bool>,
    services: Option<TokioRuntime>,
    workers: Vec<thread::JoinHandle<Result<()>>>,
    async_workers: Vec<JoinHandle<Result<()>>>,
    background: Vec<JoinHandle<()>>,
    preparation: PreparationTask,
    peer_book: Option<SharedBook>,
}
impl Runtime {
    fn new(services: TokioRuntime, stop: Arc<AtomicBool>, stop_tx: watch::Sender<bool>) -> Self {
        Self {
            server: None,
            stop,
            stop_tx,
            services: Some(services),
            workers: Vec::new(),
            async_workers: Vec::new(),
            background: Vec::new(),
            preparation: PreparationTask::default(),
            peer_book: None,
        }
    }

    fn service_finished(&self) -> bool {
        self.workers.iter().any(|worker| worker.is_finished())
            || self.async_workers.iter().any(|worker| worker.is_finished())
    }

    fn finish(&mut self) -> Result<()> {
        request_shutdown(&self.stop, &self.stop_tx);
        let mut failure = None;
        let services = self.services.take();
        if let Some(services) = services.as_ref() {
            for task in &self.background {
                task.abort();
            }
            services.block_on(async {
                for task in self.background.drain(..) {
                    if let Err(error) = task.await {
                        if !error.is_cancelled() {
                            log::warn!("background network task: {error}");
                        }
                    }
                }
                // Validation and payment work observe stop. Join before
                // releasing any wallet or embedded Grin handles.
                if let Err(error) = self.preparation.join().await {
                    if !matches!(error, Error::Cancelled) && !preparation_deferred(&error) {
                        failure = Some(error);
                    }
                }
                for task in self.async_workers.drain(..) {
                    let result = task
                        .await
                        .unwrap_or(Err(Error::Invalid("runtime service panicked")));
                    if let Err(error) = result {
                        failure.get_or_insert(error);
                    }
                }
            });
        }
        for worker in self.workers.drain(..) {
            let result = worker
                .join()
                .unwrap_or(Err(Error::Invalid("runtime service panicked")));
            if let Err(error) = result {
                failure.get_or_insert(error);
            }
        }
        if let Some(services) = services {
            services.shutdown_timeout(Duration::from_secs(5));
        }
        if let Some(server) = self.server.take() {
            server.stop();
        }
        if let Some(book) = self.peer_book.take() {
            if let Err(error) = persist_peer_book(&book) {
                failure.get_or_insert(error);
            }
        }
        failure.map_or(Ok(()), Err)
    }
}
impl Drop for Runtime {
    fn drop(&mut self) {
        if let Err(error) = self.finish() {
            log::error!("runtime shutdown: {error}");
        }
    }
}

fn request_shutdown(stop: &AtomicBool, stop_tx: &watch::Sender<bool>) {
    stop.store(true, Ordering::Release);
    let _ = stop_tx.send(true);
}

pub fn run(config: Config, interactive: bool) -> Result<()> {
    config.validate_listeners()?;
    let interactive =
        interactive && std::io::stdin().is_terminal() && std::io::stdout().is_terminal();
    let reporting = Arc::new(crate::status::reporting::Reporting::new(interactive)?);
    let stop = Arc::new(AtomicBool::new(false));
    let (stop_tx, stop_rx) = watch::channel(false);
    let (signal, signal_tx) = (stop.clone(), stop_tx.clone());
    ctrlc::set_handler(move || request_shutdown(&signal, &signal_tx))
        .map_err(|_| Error::Invalid("signal handler"))?;
    global::set_local_chain_type(config.network);
    if interactive {
        struct Shutdown<'a>(&'a AtomicBool, &'a watch::Sender<bool>);
        impl Drop for Shutdown<'_> {
            fn drop(&mut self) {
                request_shutdown(self.0, self.1);
            }
        }
        return thread::scope(|scope| {
            let worker_stop = stop.clone();
            let worker_tx = stop_tx.clone();
            let worker = scope.spawn(|| {
                run_node(&config, reporting.clone(), worker_stop, worker_tx, stop_rx)
            });
            let ui = {
                let _shutdown = Shutdown(&stop, &stop_tx);
                crate::tui::run(
                    &config,
                    &reporting,
                    &stop,
                    || request_shutdown(&stop, &stop_tx),
                    || worker.is_finished(),
                )
            };
            worker
                .join()
                .unwrap_or(Err(Error::Invalid("daemon panicked")))
                .and(ui)
        });
    }
    run_node(&config, reporting, stop, stop_tx, stop_rx)
}

fn check_tcp_bind(address: SocketAddr, label: &str) -> Result<()> {
    TcpListener::bind(address).map_err(|error| {
        Error::NativeUnavailable(format!("{label} listen address {address}: {error}"))
    })?;
    Ok(())
}

fn create_private_dir(path: &Path) -> Result<()> {
    let mut directories = fs::DirBuilder::new();
    directories.recursive(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::DirBuilderExt;
        directories.mode(0o700);
    }
    directories.create(path)?;
    Ok(())
}

fn run_node(
    config: &Config,
    reporting: Arc<crate::status::reporting::Reporting>,
    stop: Arc<AtomicBool>,
    stop_tx: watch::Sender<bool>,
    mut stop_rx: watch::Receiver<bool>,
) -> Result<()> {
    config.validate_listeners()?;
    create_private_dir(&config.data)?;
    let process_lock = open_node_lock(&config.data)?;
    fs2::FileExt::try_lock_exclusive(&process_lock)
        .map_err(|_| Error::Capacity("another node owns this data directory"))?;
    let pool_api = config.pool_api.map(TcpListener::bind).transpose()?;
    if let Some(listener) = &pool_api {
        listener.set_nonblocking(true)?;
    }
    let wallet_existed = crate::wallet::exists(&config.data)?;
    let wallet_passphrase = load_passphrase(config.wallet_passphrase_file.as_deref())?;
    let wallet_unprotected = wallet_passphrase.is_empty();
    let pool = crate::pool::Pool::load(
        config
            .data
            .parent()
            .ok_or(Error::Invalid("data directory"))?,
        config.pool_file.as_deref(),
    )?;
    let bootstrap_peers = config.bootstrap_peers(&pool)?;
    let mut fixed_seeds = Vec::new();
    let mut dns_seeds = Vec::new();
    for seed in bootstrap_peers {
        match seed {
            Seed::Address(address) => fixed_seeds.push(address),
            Seed::Dns(host, port) => dns_seeds.push((host, port)),
        }
    }

    global::init_global_chain_type(config.network);
    global::set_local_chain_type(config.network);
    global::init_global_nrd_enabled(config.network != ChainTypes::Mainnet);
    let grin_dir = config.data.join("grin");
    let grin_chain_dir = grin_dir.join("chain_data");
    let owner_secret_path = grin_dir.join(".api_secret");
    let path = owner_secret_path
        .to_str()
        .ok_or(Error::Invalid("Grin Owner API secret path must be UTF-8"))?;
    create_private_dir(&grin_dir)?;
    create_private_dir(&grin_chain_dir)?;
    ensure_owner_api_secret(&owner_secret_path)?;
    let api_address = config
        .grin_api
        .unwrap_or_else(|| ([127, 0, 0, 1], 0).into());
    let foreign_api_secret_path = if config.grin_api.is_none() {
        let path = grin_dir.join(".foreign_api_secret");
        private_api_secret(&path)?;
        Some(path.to_string_lossy().into_owned())
    } else {
        None
    };
    let mut native = ServerConfig {
        chain_type: config.network,
        db_root: grin_chain_dir.to_string_lossy().into_owned(),
        api_http_addr: api_address.to_string(),
        api_secret_path: Some(path.to_owned()),
        foreign_api_secret_path,
        run_tui: Some(false),
        run_test_miner: Some(false),
        stratum_mining_config: None,
        ..Default::default()
    };
    native.p2p_config.host = config.grin_host;
    native.p2p_config.port = config.grin_port;
    #[cfg(test)]
    if config.network == ChainTypes::AutomatedTesting {
        native.skip_sync_wait = Some(true);
        native.p2p_config.seeding_type = serde_json::from_str("\"Programmatic\"")?;
    }
    global::init_global_accept_fee_base(native.pool_config.accept_fee_base);
    global::init_global_future_time_limit(native.future_time_limit);
    let channel = tokio::sync::mpsc::channel(1);
    if stop.load(Ordering::Acquire) {
        return Ok(());
    }
    let services = service_runtime(config.network)?;
    let handle = services.handle().clone();
    reporting.phase("Starting embedded Grin node");
    // Grin binds listeners on detached threads and reports failures there.
    check_tcp_bind(
        SocketAddr::new(config.grin_host, config.grin_port),
        "Grin P2P",
    )?;
    check_tcp_bind(api_address, "Grin HTTP API")?;
    let grin = Server::start(native, None, None, channel)
        .map_err(|e| Error::NativeUnavailable(format!("native server: {e:?}")))?;
    let chain = grin.chain.clone();
    let native_peers = grin.p2p.peers.clone();
    let native_sync = grin.sync_state.clone();
    let transaction_pool = grin.tx_pool.clone();
    let payment_client =
        DirectNodeClient::new(chain.clone(), transaction_pool.clone(), stop.clone());
    let mut runtime = Runtime::new(services, stop.clone(), stop_tx);
    runtime.server = Some(grin);
    #[cfg(test)]
    if config.network == ChainTypes::AutomatedTesting {
        let store = chain.store();
        if chain.head().unwrap().height == 0 {
            // Grin's missing-PIBD default is unmined genesis_dev. Persist the
            // actual mined genesis so an AutomatedTesting node can reopen it.
            let mut batch = store.batch().unwrap();
            batch.save_pibd_head(&chain.genesis().into()).unwrap();
            batch.commit().unwrap();
        }
    }
    if stop.load(Ordering::Acquire) {
        return Ok(());
    }
    reporting.phase("Opening pool and wallet");
    let genesis = native::hash_bytes(chain.genesis().hash());
    let profile = Profile::new(genesis, config.network, &pool);
    let mut store = Store::open(
        &config.data.join("sharechain"),
        profile.pool_id,
        config.storage.clone(),
    )?;
    if !wallet_existed && store.wallet_account()?.is_some() {
        return Err(Error::Invalid(
            "Grin wallet seed missing from established pool data; refusing to generate a replacement",
        ));
    }
    let payment_service = Arc::new(initialize_wallet(
        &config.data,
        wallet_existed,
        payment_client,
        wallet_passphrase,
    )?);
    if wallet_unprotected {
        log::warn!("G2Pool wallet seed is unprotected by a passphrase. Use --wallet-passphrase-file when creating or restoring a wallet.");
    }
    let wallet = Arc::new(
        payment_service
            .signer()
            .map_err(|error| Error::NativeUnavailable(format!("wallet signer: {error}")))?,
    );
    store.bind_wallet(wallet.account())?;
    wallet.resume_catalogue_allocator(&store, &payment_service, wallet_existed)?;
    if !wallet_existed {
        log::info!("Created G2Pool wallet");
    }
    let mut node = Node::start(
        chain.clone(),
        profile,
        store,
        config.evaluation.clone(),
        native_sync.clone(),
    )?;
    let job_wake = node.job_wake.clone();
    let acquisition_wake = node.acquisition_wake.clone();
    if !wallet_existed && native_sync.is_syncing() {
        // Reward proofs need no native state. Registration still waits for
        // the validated head and consumes the unpublished reserve there.
        let cancel = stop.clone();
        runtime.preparation.refill_catalogue(
            &handle,
            &job_wake,
            wallet.clone(),
            payment_service.clone(),
            node.profile.clone(),
            move || {
                if cancel.load(Ordering::Acquire) {
                    return Err(Error::Cancelled);
                }
                Ok(())
            },
        );
    }
    let (submit_native, native_winners) = mpsc::sync_channel(1);
    node.native_submissions = Some(submit_native);
    node.cancel = stop.clone();
    let book = crate::network::peers::Book::open_store(
        &node.store,
        node.profile.pool_id,
        false,
        &fixed_seeds,
    )?;
    *node.peers.write().unwrap_or_else(|e| e.into_inner()) = book;
    log::info!(
        "pool={} pool-id={} account={}",
        pool.name,
        hex(&node.profile.pool_id),
        hex(&wallet.account())
    );
    log::info!(
        "network={:?} pool-listeners={:?} stratum={} embedded-grin-p2p={} bootstrap-peers={}",
        config.network,
        config.pool_listeners,
        config.stratum,
        SocketAddr::new(config.grin_host, config.grin_port),
        fixed_seeds.len() + dns_seeds.len()
    );
    let peer_book = node.peers.clone();
    runtime.peer_book = Some(peer_book.clone());
    let node = Arc::new(Mutex::new(node));
    let (payment_worker, payment_thread) = crate::wallet::payments::PaymentWorker::new(
        payment_service.clone(),
        runtime
            .server
            .as_ref()
            .ok_or(Error::Invalid("native server stopped"))?,
        node.lock()
            .map_err(|_| Error::Invalid("node poisoned"))?
            .profile
            .pool_id,
        stop.clone(),
    )
    .map_err(|error| Error::NativeUnavailable(format!("wallet service: {error}")))?;
    runtime.workers.push(payment_thread);

    let mining = Arc::new(Mining::bounded(
        node.clone(),
        config.jobs.clone(),
        {
            let native_peers = native_peers.clone();
            move || native_peers.iter().connected().count()
        },
    )?);
    let (status, published) = {
        let guard = node.lock().map_err(|_| Error::Invalid("node poisoned"))?;
        (
            crate::status::runtime::Status::new(
                &guard,
                pool.name.clone(),
                config.data.clone(),
                move || native_peers.iter().connected().count(),
            ),
            guard.published.clone(),
        )
    };

    if let Some(listener) = pool_api {
        let address = listener.local_addr()?;
        let (cache, refresh_state, reader) = crate::api::initial_cache(&node, &status)?;
        runtime.async_workers.push(handle.spawn(crate::api::serve(
            listener,
            reader,
            cache,
            stop_rx.clone(),
        )));
        runtime.async_workers.push(handle.spawn(crate::api::refresh(
            node.clone(),
            status.clone(),
            refresh_state,
            stop_rx.clone(),
            config.network,
        )));
        log::info!("Pool API listening on {address}");
    }

    let control_listener = crate::control::Listener::bind(&config.data)?;
    let control_service = Arc::new(crate::control::Service::new(
        status.clone(),
        payment_worker.clone(),
        mining.clone(),
    ));
    runtime.async_workers.push(handle.spawn(crate::control::serve_async(
        control_listener,
        stop_rx.clone(),
        move |request| control_service.handle(request),
    )));
    let sources = crate::status::reporting::Sources {
        node: status,
        wallet: payment_worker,
        mining: mining.clone(),
    };
    *reporting.sources.write().unwrap_or_else(|e| e.into_inner()) = Some(sources);

    let miner_listener = TcpListener::bind(config.stratum)?;
    runtime.background.extend(crate::network::start_on(
        &handle,
        &config.pool_listeners,
        node.clone(),
        stop.clone(),
        crate::network::INBOUND_PEERS,
    )?);
    runtime.async_workers.push(handle.spawn(stratum::serve_async(
        miner_listener,
        mining.clone(),
        stop_rx.clone(),
        32,
    )));
    let mut next_job_refresh = Instant::now();
    let mut next_preparation = Instant::now();
    let mut next_transaction_check = Instant::now();
    let mut next_catalogue_refill = None::<Instant>;
    let mut attempted_revision = None;
    let mut attempted_heads = Vec::new();
    let mut attempted_transactions = None;
    let transaction_selection = Arc::new(Mutex::new(TransactionSelection::default()));
    runtime.async_workers.push(handle.spawn(crate::network::outbound::maintain_async(
        node.clone(),
        stop.clone(),
    )));
    if !dns_seeds.is_empty() {
        runtime.async_workers.push(handle.spawn(seeds::maintain_async(
            peer_book.clone(),
            stop_rx.clone(),
            fixed_seeds,
            dns_seeds,
        )));
    }
    runtime.async_workers.push(handle.spawn(continue_acquisitions(
        node.clone(),
        stop_rx.clone(),
        acquisition_wake,
    )));
    let network = config.network;
    let native_stop = stop.clone();
    runtime.workers.push(
        thread::Builder::new()
            .name("pool-native-submission".into())
            .spawn(move || {
                global::set_local_chain_type(network);
                crate::mining::submission::submit_peer_winners(
                    &chain,
                    native_winners,
                    &native_stop,
                );
                Ok(())
            })?,
    );
    runtime.async_workers.push(handle.spawn(maintain_recovery(
        node.clone(),
        mining.solutions.clone(),
        reporting.clone(),
        stop.clone(),
        stop_rx.clone(),
    )));
    runtime.async_workers.push(handle.spawn(maintain_storage(
        node.clone(),
        mining.clone(),
        peer_book,
        reporting.clone(),
        stop.clone(),
        stop_rx.clone(),
    )));
    reporting.phase("Running");
    let mut service_failed = false;
    let mut completed: Option<PreparationResult> = None;
    while !stop.load(Ordering::Acquire) {
        if runtime.service_finished() {
            service_failed = !stop.load(Ordering::Acquire);
            if service_failed {
                request_shutdown(&stop, &runtime.stop_tx);
                log::error!("a runtime service stopped unexpectedly; shutting down");
            }
            break;
        }
        if let Some(result) = completed.take() {
            // The worker owns proofs, never publication. Re-check revision,
            // native view, bindings and saved registration on this thread.
            let result = result.and_then(|prepared| {
                let Some(prepared) = prepared else {
                    return Ok(None);
                };
                let mut guard = node.lock().map_err(|_| Error::Invalid("node poisoned"))?;
                let template = prepared.finish(&mut guard)?;
                mining.publish(template).map(Some)
            });
            if !matches!(&result, Ok(None)) {
                next_preparation = Instant::now() + Duration::from_secs(1);
            }
            match result {
                Ok(Some(job)) => {
                    log::debug!("mining job {job} published");
                    reporting.condition("Mining", None);
                    let now = Instant::now();
                    next_job_refresh = now + JOB_REFRESH_INTERVAL.min(config.jobs.duration);
                    next_catalogue_refill = Some(now);
                }
                Ok(None) => {}
                Err(Error::View) => {}
                Err(Error::Cancelled) if stop.load(Ordering::Acquire) => break,
                Err(error) if preparation_deferred(&error) => {
                    if reporting.condition("Mining", Some(error.to_string())) {
                        log::warn!("mining waiting: {error}");
                    }
                    // The separate next_preparation gate also covers no-job errors.
                }
                Err(error) => return Err(error),
            }
        }
        if runtime.preparation.0.is_none() && mining.native_mining_head().is_ok() {
            let (recovering, heads, revision) = {
                let snapshot = published
                    .read()
                    .map_err(|_| Error::Invalid("publication snapshot poisoned"))?;
                (
                    snapshot.recovering,
                    snapshot.heads.clone(),
                    snapshot.revision.clone(),
                )
            };
            let transactions = transaction_mark(&transaction_pool);
            let transactions_changed = Instant::now() >= next_transaction_check
                && transactions.is_some()
                && transactions != attempted_transactions;
            let heads_changed = heads.iter().any(|tip| !attempted_heads.contains(tip));
            let current = if recovering || Instant::now() >= next_job_refresh {
                None
            } else {
                mining.current_work().ok()
            };
            // A selection change makes the advertised job unusable. Apply the
            // cooldown only while the selection we last attempted is current.
            // A newly verified alternative may be useful as an uncle without
            // invalidating the current job. Check eligibility in the worker.
            let prepare = if revision == attempted_revision && Instant::now() < next_preparation {
                false
            } else if recovering {
                if payment_service.catalogue_recovery_pending() {
                    false
                } else {
                    // The wallet can finish while we are still verifying a pool
                    // parent. Once its registration is saved, wait for that parent.
                    let guard = node.lock().map_err(|_| Error::Invalid("node poisoned"))?;
                    let anchor = revision.as_ref().map(|revision| &revision.anchor);
                    guard
                        .store
                        .wallet_catalogue()?
                        .as_deref()
                        .map(decode::<WalletCatalogue>)
                        .transpose()?
                        .is_none_or(|registration| Some(&registration.birth) != anchor)
                }
            } else {
                heads_changed || transactions_changed || current.is_none()
            };
            if prepare {
                let pool = transaction_pool.clone();
                let transaction_selection = transaction_selection.clone();
                let node = node.clone();
                let wallet = wallet.clone();
                let payments = payment_service.clone();
                runtime.preparation.start(&handle, &job_wake, move || {
                    let current = current.as_deref().map(|work| (work, next_job_refresh));
                    Template::prepare_unpublished(
                        &node,
                        &wallet,
                        &payments,
                        current,
                        |view, limit, reward_count, exclude_low_kernels| {
                            let pool =
                                grin_util::RwLockReadGuard::map(pool.read(), |pool| &pool.txpool);
                            transaction_selection
                                .lock()
                                .map_err(|_| Error::Invalid("transaction selection poisoned"))?
                                .select(pool, view, limit, reward_count, exclude_low_kernels)
                        },
                    )
                });
                // Arrivals during this attempt coalesce into the next attempt.
                attempted_revision = revision;
                attempted_heads = heads;
                attempted_transactions = transactions.or(attempted_transactions);
                next_transaction_check = Instant::now() + Duration::from_secs(5);
            } else if let Some(work) = current.filter(|_| {
                !heads_changed
                    && !transactions_changed
                    && next_catalogue_refill.is_some_and(|at| Instant::now() >= at)
            }) {
                let profile = node
                    .lock()
                    .map_err(|_| Error::Invalid("node poisoned"))?
                    .profile
                    .clone();
                if !wallet.catalogue_rewards_needed(&payment_service, &profile)? {
                    next_catalogue_refill = None;
                    continue;
                }
                // Keep the refill due across an interruption, including a
                // template check that ends up keeping the current work.
                next_catalogue_refill = Some(Instant::now() + Duration::from_secs(1));
                let revision = work.revision.clone();
                let (wallet, payments) = (wallet.clone(), payment_service.clone());
                let (published, stop) = (published.clone(), stop.clone());
                let mining = mining.clone();
                let pool = transaction_pool.clone();
                let transactions = attempted_transactions;
                runtime.preparation.refill_catalogue(
                    &handle,
                    &job_wake,
                    wallet,
                    payments,
                    profile,
                    move || {
                        if stop.load(Ordering::Acquire) {
                            return Err(Error::Cancelled);
                        }
                        let now = Instant::now();
                        if now >= next_job_refresh
                            || (now >= next_transaction_check
                                && transaction_mark(&pool)
                                    .is_some_and(|mark| Some(mark) != transactions))
                        {
                            return Err(Error::View);
                        }
                        {
                            let snapshot = published
                                .read()
                                .map_err(|_| Error::Invalid("publication snapshot poisoned"))?;
                            if !snapshot.selects(&revision)
                                || snapshot.heads.iter().any(|tip| !heads.contains(tip))
                            {
                                return Err(Error::View);
                            }
                        }
                        let head = mining.native_mining_head().map_err(|_| Error::View)?;
                        if head.height != revision.anchor.height
                            || native::hash_bytes(head.last_block_h) != revision.anchor.hash
                        {
                            return Err(Error::View);
                        }
                        Ok(())
                    },
                );
            }
        }
        completed = runtime
            .services
            .as_ref()
            .expect("daemon runtime is active")
            .block_on(async {
                tokio::select! {
                    biased;
                    _ = stop_rx.changed() => Ok(None),
                    result = runtime.preparation.wait(&job_wake) => result,
                }
            })?;
    }
    reporting.phase("Stopping runtime services");
    runtime.finish()?;
    if service_failed {
        return Err(Error::Invalid("runtime service stopped unexpectedly"));
    }
    Ok(())
}

#[cfg(test)]
#[path = "daemon_tests.rs"]
pub(crate) mod tests;
