use crate::{
    codec::{decode, hash, Id, WalletCatalogue},
    limits::Limits,
    mining::{
        stratum::{self, Mining},
        submission::Solutions,
        Template,
    },
    native::{self, Profile},
    network::{
        peers::SharedBook,
        seeds::{self, Seed},
    },
    node::Node,
    objects::hex,
    pool::Pool,
    status::{reporting::Reporting, runtime::Status},
    storage::{StorageLimits, Store},
    wallet::{
        payments::{load_passphrase, DirectNodeClient, Payments},
        Signer,
    },
    Error, Result,
};
use grin_core::{
    consensus::BLOCK_TIME_SEC,
    core::{hash::Hashed, transaction::aggregate, Block, Transaction, Weighting},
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
    pub evaluation: Limits,
    pub storage: StorageLimits,
    pub jobs: stratum::Retention,
}

/// Configuration for an embedded Grin and sharechain node.
pub struct NodeConfig {
    pub data: PathBuf,
    pub network: ChainTypes,
    pub pool_file: Option<PathBuf>,
    pub pool_seeds: Vec<Seed>,
    pub pool_listeners: Vec<SocketAddr>,
    pub grin_host: IpAddr,
    pub grin_port: u16,
    pub evaluation: Limits,
    pub storage: StorageLimits,
}

impl NodeConfig {
    /// Resolve the network's data subdirectory and default listener addresses.
    pub fn load(
        base: PathBuf,
        network: ChainTypes,
        pool_file: Option<PathBuf>,
        pool_listeners: Vec<SocketAddr>,
        grin: Option<SocketAddr>,
    ) -> Result<Self> {
        let config = Self::with_defaults(base, network, pool_file, pool_listeners, grin);
        config.validate_listeners()?;
        Ok(config)
    }

    fn with_defaults(
        base: PathBuf,
        network: ChainTypes,
        pool_file: Option<PathBuf>,
        mut pool_listeners: Vec<SocketAddr>,
        grin: Option<SocketAddr>,
    ) -> Self {
        let testnet = network == ChainTypes::Testnet;
        let data = base.join(if testnet { "testnet" } else { "mainnet" });
        if pool_listeners.is_empty() {
            pool_listeners.push(([0, 0, 0, 0], if testnet { 13417 } else { 3417 }).into());
        }
        pool_listeners.sort_unstable();
        pool_listeners.dedup();
        let grin = grin.unwrap_or_else(|| ([0, 0, 0, 0], if testnet { 13418 } else { 3418 }).into());
        Self {
            data,
            network,
            pool_file,
            pool_seeds: Vec::new(),
            pool_listeners,
            grin_host: grin.ip(),
            grin_port: grin.port(),
            evaluation: Limits::default(),
            storage: StorageLimits::default(),
        }
    }

    fn pool_port(&self) -> Result<u16> {
        let (first, remaining) = self
            .pool_listeners
            .split_first()
            .ok_or(Error::Invalid("pool listener address is required"))?;
        if remaining.iter().any(|address| address.port() != first.port()) {
            return Err(Error::Invalid("pool listeners must use the same port"));
        }
        Ok(first.port())
    }

    fn validate_listeners(&self) -> Result<()> {
        validate_listener_ports(
            &[self.pool_port()?, self.grin_port],
            "listener ports must be distinct (pool peer and Grin P2P)",
        )
    }

    pub fn bootstrap_peers(&self, pool: &Pool) -> Result<Vec<Seed>> {
        bootstrap_peers(pool, self.network, &self.pool_seeds)
    }
}

fn bootstrap_peers(pool: &Pool, network: ChainTypes, extra: &[Seed]) -> Result<Vec<Seed>> {
    let mut peers = pool.peers(network);
    peers.extend_from_slice(extra);
    seeds::validate(peers)
}

fn validate_listener_ports(ports: &[u16], distinct_error: &'static str) -> Result<()> {
    if ports.contains(&0) {
        return Err(Error::Invalid("listener port must not be zero"));
    }
    for (index, port) in ports.iter().enumerate() {
        if ports[..index].contains(port) {
            return Err(Error::Invalid(distinct_error));
        }
    }
    Ok(())
}

impl Config {
    pub(crate) fn load(
        base: PathBuf,
        network: ChainTypes,
        pool_file: Option<PathBuf>,
        stratum: Option<SocketAddr>,
        pool_listeners: Vec<SocketAddr>,
        grin: Option<SocketAddr>,
    ) -> Result<Self> {
        let node = NodeConfig::with_defaults(base, network, pool_file, pool_listeners, grin);
        let stratum = stratum.unwrap_or_else(|| {
            let port = if network == ChainTypes::Testnet { 13420 } else { 3420 };
            ([127, 0, 0, 1], port).into()
        });
        validate_listener_ports(
            &[stratum.port(), node.pool_port()?, node.grin_port],
            "listener ports must be distinct (Stratum, pool peer, and Grin P2P)",
        )?;
        Ok(Self {
            data: node.data,
            network: node.network,
            wallet_passphrase_file: None,
            pool_file: node.pool_file,
            pool_seeds: node.pool_seeds,
            stratum,
            pool_listeners: node.pool_listeners,
            grin_host: node.grin_host,
            grin_port: node.grin_port,
            evaluation: node.evaluation,
            storage: node.storage,
            jobs: stratum::Retention::default(),
        })
    }

    pub fn bootstrap_peers(&self, pool: &Pool) -> Result<Vec<Seed>> {
        bootstrap_peers(pool, self.network, &self.pool_seeds)
    }

    pub fn node_config(&self) -> NodeConfig {
        NodeConfig {
            data: self.data.clone(),
            network: self.network,
            pool_file: self.pool_file.clone(),
            pool_seeds: self.pool_seeds.clone(),
            pool_listeners: self.pool_listeners.clone(),
            grin_host: self.grin_host,
            grin_port: self.grin_port,
            evaluation: self.evaluation.clone(),
            storage: self.storage.clone(),
        }
    }
}

pub fn private_api_secret(path: &Path) -> Result<String> {
    let secret = hex(&rand::random::<[u8; 32]>());
    crate::secure_file::publish_atomic(path, format!("{secret}\n").as_bytes(), true)?;
    Ok(secret)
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
}

impl TransactionSelection {
    fn select<B: grin_pool::BlockChain>(
        &mut self,
        pool: impl std::ops::Deref<Target = grin_pool::Pool<B>>,
        view: &native::View<'_>,
        limit: u64,
    ) -> Result<Transaction> {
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
            return Self::select_ordered(&pool, view, limit);
        };
        let snapshot = grin_pool::Pool {
            entries: pool.entries.clone(),
            blockchain: pool.blockchain.clone(),
            name: pool.name.clone(),
        };
        // The caller can pass a mapped mempool read guard. Drop it before
        // aggregating, verifying proofs or taking native chain locks.
        drop(pool);
        if weight <= limit {
            let candidate = match aggregate(&snapshot.all_transactions()) {
                Ok(candidate) => candidate,
                Err(error) => return Self::empty_fallback(view, error),
            };
            // Bind the complete bytes and the NRD feature state to the body
            // head. Check the current weight bound even on a hit.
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
        Self::select_ordered(&snapshot, view, limit)
    }

    fn select_ordered<B: grin_pool::BlockChain>(
        pool: &grin_pool::Pool<B>,
        view: &native::View<'_>,
        limit: u64,
    ) -> Result<Transaction> {
        let transactions = match pool.prepare_mineable_transactions(limit) {
            Ok(transactions) => transactions,
            Err(error) => return Self::empty_fallback(view, error),
        };
        let selected = match aggregate(&transactions) {
            Ok(selected) => selected,
            Err(error) => return Self::empty_fallback(view, error),
        };
        if view.transaction_eligible(&selected)? {
            return Ok(selected);
        }

        // Grin's mempool can retain next-block constraints from a taller
        // branch. Filter in dependency order against the new body head.
        // Check the cut-through inputs so children can spend a retained
        // parent's output without requiring that output in the UTXO set.
        let weighting = Weighting::AsLimitedTransaction(limit);
        let mut retained = Vec::new();
        let mut selected = Transaction::empty();
        for tx in transactions {
            retained.push(tx);
            let candidate = match aggregate(&retained) {
                Ok(candidate) => candidate,
                Err(error) => return Self::empty_fallback(view, error),
            };
            if candidate.body.validate_read(weighting).is_ok()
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
    solutions: Option<Arc<Solutions>>,
    reporting: Arc<Reporting>,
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
            let replay = solutions
                .as_ref()
                .map_or(Ok(()), |solutions| solutions.replay_with(&node, &mut recover_head));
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
    mining: Option<Arc<Mining>>,
    peer_book: SharedBook,
    reporting: Arc<Reporting>,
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
                let job_pins;
                let pinned_by_job: &dyn Fn(_) -> bool = match &mining {
                    Some(mining) => {
                        job_pins = mining.job_pin_check()?;
                        &job_pins
                    }
                    None => &|_| false,
                };
                node.collect_turn(
                    crate::unix_now_i64()
                        - crate::storage::sharechain::ACQUISITION_LIFETIME as i64,
                    pinned_by_job,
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

    fn handle(&self) -> Handle {
        self.services
            .as_ref()
            .expect("runtime is active")
            .handle()
            .clone()
    }

    fn service_finished(&self) -> bool {
        self.workers.iter().any(|worker| worker.is_finished())
            || self.async_workers.iter().any(|worker| worker.is_finished())
    }

    fn stop(&self) {
        request_shutdown(&self.stop, &self.stop_tx);
    }

    fn finish(&mut self) -> Result<()> {
        if self.services.is_none() {
            return Ok(());
        }
        if Handle::try_current().is_ok() {
            // Joining this runtime must work even when its owner is in Tokio.
            return thread::scope(|scope| {
                scope
                    .spawn(|| self.finish_blocking())
                    .join()
                    .unwrap_or(Err(Error::Invalid("runtime shutdown panicked")))
            });
        }
        self.finish_blocking()
    }

    fn finish_blocking(&mut self) -> Result<()> {
        self.stop();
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
    let interactive =
        interactive && std::io::stdin().is_terminal() && std::io::stdout().is_terminal();
    let reporting = Arc::new(Reporting::new(interactive)?);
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

fn check_grin_p2p_bind(address: SocketAddr) -> Result<()> {
    // Grin 5.5.2 binds its listener on a detached thread and logs failures
    // there. Probe the configured address before handing it to Grin.
    TcpListener::bind(address).map_err(|error| {
        Error::NativeUnavailable(format!("Grin P2P listen address {address}: {error}"))
    })?;
    Ok(())
}

fn lock_node(data: &Path) -> Result<fs::File> {
    let mut directories = fs::DirBuilder::new();
    directories.recursive(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::DirBuilderExt;
        directories.mode(0o700);
    }
    directories.create(data)?;
    let process_lock = open_node_lock(data)?;
    fs2::FileExt::try_lock_exclusive(&process_lock)
        .map_err(|_| Error::Capacity("another node owns this data directory"))?;
    Ok(process_lock)
}

#[derive(Default)]
struct BootstrapPeers {
    fixed: Vec<SocketAddr>,
    dns: Vec<(String, u16)>,
}

/// An embedded Grin server and its sharechain services.
pub struct NodeRuntime {
    runtime: Runtime,
    node: Arc<Mutex<Node>>,
    chain: Arc<grin_chain::Chain>,
    status: Status,
    pool: Pool,
    // Release after shutdown and after dropping the node and status handles.
    _process_lock: fs::File,
}

impl NodeRuntime {
    /// Start the node using the process-wide Grin chain type. An existing
    /// Grin initialization must use the same network.
    pub fn start(config: NodeConfig, stop: Arc<AtomicBool>) -> Result<Self> {
        config.validate_listeners()?;
        let process_lock = lock_node(&config.data)?;
        let reporting = Arc::new(Reporting::detached());
        let (stop_tx, stop_rx) = watch::channel(false);
        let (mut node, (), bootstrap) = Self::open(
            &config,
            process_lock,
            &reporting,
            "Opening pool",
            stop,
            stop_tx,
            |_, _| Ok(()),
        )?
        .ok_or(Error::Cancelled)?;
        let native_winners = node.start_pool_listeners(&config.pool_listeners)?;
        node.start_workers(bootstrap, native_winners, None, reporting.clone(), stop_rx)?;
        reporting.phase("Running");
        Ok(node)
    }

    pub fn node(&self) -> &Arc<Mutex<Node>> {
        &self.node
    }

    pub fn chain(&self) -> &Arc<grin_chain::Chain> {
        &self.chain
    }

    pub fn status(&self) -> &Status {
        &self.status
    }

    pub fn pool(&self) -> &Pool {
        &self.pool
    }

    pub fn service_finished(&self) -> bool {
        self.runtime.service_finished()
    }

    /// Signal the runtime's services to stop.
    pub fn stop(&self) {
        self.runtime.stop();
    }

    /// Stop the services, wait for shutdown, and release the data directory lock.
    pub fn finish(mut self) -> Result<()> {
        self.runtime.finish()
    }

    fn open<T>(
        config: &NodeConfig,
        process_lock: fs::File,
        reporting: &Reporting,
        opening_phase: &'static str,
        stop: Arc<AtomicBool>,
        stop_tx: watch::Sender<bool>,
        prepare_store: impl FnOnce(&Server, &mut Store) -> Result<T>,
    ) -> Result<Option<(Self, T, BootstrapPeers)>> {
        let pool = Pool::load(
            config
                .data
                .parent()
                .ok_or(Error::Invalid("data directory"))?,
            config.pool_file.as_deref(),
        )?;
        let mut bootstrap = BootstrapPeers::default();
        for seed in config.bootstrap_peers(&pool)? {
            match seed {
                Seed::Address(address) => bootstrap.fixed.push(address),
                Seed::Dns(host, port) => bootstrap.dns.push((host, port)),
            }
        }

        if !global::init_global_chain_type(config.network)
            && global::GLOBAL_CHAIN_TYPE.borrow() != config.network
        {
            return Err(Error::Invalid(
                "embedded Grin network differs from the process chain type",
            ));
        }
        global::set_local_chain_type(config.network);
        global::init_global_nrd_enabled(config.network != ChainTypes::Mainnet);
        let mut native = ServerConfig {
            chain_type: config.network,
            db_root: config.data.join("grin").to_string_lossy().into_owned(),
            api_http_addr: "127.0.0.1:0".into(),
            api_secret_path: Some(
                config
                    .data
                    .join(".g2pool-node-api-secret")
                    .to_string_lossy()
                    .into_owned(),
            ),
            foreign_api_secret_path: Some(
                config
                    .data
                    .join(".g2pool-node-foreign-api-secret")
                    .to_string_lossy()
                    .into_owned(),
            ),
            run_tui: Some(false),
            run_test_miner: Some(false),
            stratum_mining_config: None,
            ..Default::default()
        };
        private_api_secret(&config.data.join(".g2pool-node-api-secret"))?;
        private_api_secret(&config.data.join(".g2pool-node-foreign-api-secret"))?;
        native.p2p_config.host = config.grin_host;
        native.p2p_config.port = config.grin_port;
        if config.network == ChainTypes::AutomatedTesting {
            native.skip_sync_wait = Some(true);
            native.p2p_config.seeding_type = serde_json::from_str("\"Programmatic\"")?;
        }
        global::init_global_accept_fee_base(native.pool_config.accept_fee_base);
        global::init_global_future_time_limit(native.future_time_limit);
        if stop.load(Ordering::Acquire) {
            return Ok(None);
        }
        let services = service_runtime(config.network)?;
        let mut runtime = Runtime::new(services, stop.clone(), stop_tx);
        reporting.phase("Starting embedded Grin node");
        check_grin_p2p_bind(SocketAddr::new(config.grin_host, config.grin_port))?;
        let stop_state = Arc::new(grin_util::StopState::new());
        let grin = Server::start(
            native,
            Some(stop_state.clone()),
            None,
            tokio::sync::mpsc::channel(1),
        )
        .map_err(|error| {
            stop_state.stop();
            Error::NativeUnavailable(format!("native server: {error:?}"))
        })?;
        let grin = runtime.server.insert(grin);
        let chain = grin.chain.clone();
        let native_peers = grin.p2p.peers.clone();
        let native_sync = grin.sync_state.clone();

        if config.network == ChainTypes::AutomatedTesting {
            let persist_genesis = || {
                if chain.head()?.height == 0 {
                    // Grin's missing PIBD head defaults to the unmined genesis.
                    let store = chain.store();
                    let mut batch = store.batch()?;
                    batch.save_pibd_head(&chain.genesis().into())?;
                    batch.commit()?;
                }
                Ok::<_, grin_chain::Error>(())
            };
            persist_genesis()
                .map_err(|error| Error::NativeUnavailable(format!("Grin genesis: {error}")))?;
        }
        if stop.load(Ordering::Acquire) {
            return Ok(None);
        }
        reporting.phase(opening_phase);
        let genesis = native::hash_bytes(chain.genesis().hash());
        let profile = Profile::new(genesis, config.network, &pool);
        let mut store = Store::open(
            &config.data.join("pool"),
            profile.pool_id,
            config.storage.clone(),
        )?;
        // The miner binds and restores its wallet state before the node reads the store.
        let prepared = prepare_store(grin, &mut store)?;
        let mut node = Node::start(
            chain.clone(),
            profile,
            store,
            config.evaluation.clone(),
            native_sync,
        )?;
        node.cancel = stop;
        let book = crate::network::peers::Book::open_store(
            &node.store,
            node.profile.pool_id,
            false,
            &bootstrap.fixed,
        )?;
        *node.peers.write().unwrap_or_else(|e| e.into_inner()) = book;
        runtime.peer_book = Some(node.peers.clone());
        let status = Status::new(&node, pool.name.clone(), config.data.clone(), move || {
            native_peers.iter().connected().count()
        });
        Ok(Some((
            Self {
                runtime,
                node: Arc::new(Mutex::new(node)),
                chain,
                status,
                pool,
                _process_lock: process_lock,
            },
            prepared,
            bootstrap,
        )))
    }

    fn start_pool_listeners(&mut self, addresses: &[SocketAddr]) -> Result<mpsc::Receiver<Block>> {
        let (submit_native, native_winners) = mpsc::sync_channel(1);
        self.node
            .lock()
            .map_err(|_| Error::Invalid("node poisoned"))?
            .native_submissions = Some(submit_native);
        let handle = self.runtime.handle();
        self.runtime.background.extend(crate::network::start_on(
            &handle,
            addresses,
            self.node.clone(),
            self.runtime.stop.clone(),
            crate::network::INBOUND_PEERS,
        )?);
        Ok(native_winners)
    }

    fn start_workers(
        &mut self,
        bootstrap: BootstrapPeers,
        native_winners: mpsc::Receiver<Block>,
        mining: Option<Arc<Mining>>,
        reporting: Arc<Reporting>,
        stop_rx: watch::Receiver<bool>,
    ) -> Result<()> {
        let runtime = &mut self.runtime;
        let handle = runtime.handle();
        let stop = &runtime.stop;
        let peer_book = runtime.peer_book.as_ref().expect("peer book is open");
        let (network, acquisition_wake) = {
            let node = self.node.lock().map_err(|_| Error::Invalid("node poisoned"))?;
            (node.profile.network, node.acquisition_wake.clone())
        };
        let node = &self.node;
        let chain = self.chain.clone();
        runtime.async_workers.push(handle.spawn(crate::network::outbound::maintain_async(
            node.clone(),
            stop.clone(),
        )));
        if !bootstrap.dns.is_empty() {
            runtime.async_workers.push(handle.spawn(seeds::maintain_async(
                peer_book.clone(),
                stop_rx.clone(),
                bootstrap.fixed,
                bootstrap.dns,
            )));
        }
        runtime.async_workers.push(handle.spawn(continue_acquisitions(
            node.clone(),
            stop_rx.clone(),
            acquisition_wake,
        )));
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
            mining.as_ref().map(|mining| Arc::new(mining.solutions.clone())),
            reporting.clone(),
            stop.clone(),
            stop_rx.clone(),
        )));
        runtime.async_workers.push(handle.spawn(maintain_storage(
            node.clone(),
            mining,
            peer_book.clone(),
            reporting,
            stop.clone(),
            stop_rx,
        )));
        Ok(())
    }
}

fn run_node(
    config: &Config,
    reporting: Arc<Reporting>,
    stop: Arc<AtomicBool>,
    stop_tx: watch::Sender<bool>,
    mut stop_rx: watch::Receiver<bool>,
) -> Result<()> {
    let process_lock = lock_node(&config.data)?;
    let wallet_existed = crate::wallet::exists(&config.data)?;
    let wallet_passphrase = load_passphrase(config.wallet_passphrase_file.as_deref())?;
    let wallet_unprotected = wallet_passphrase.is_empty();
    let node_config = config.node_config();
    let Some((mut node_runtime, (wallet, payment_service), bootstrap)) = NodeRuntime::open(
        &node_config,
        process_lock,
        &reporting,
        "Opening pool and wallet",
        stop.clone(),
        stop_tx,
        |grin, store| {
            let payment_client = DirectNodeClient::new(
                grin.chain.clone(),
                grin.tx_pool.clone(),
                stop.clone(),
            );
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
            wallet.resume_catalogue_allocator(store, &payment_service, wallet_existed)?;
            if !wallet_existed {
                log::info!("Created G2Pool wallet");
            }
            Ok((wallet, payment_service))
        },
    )? else {
        return Ok(());
    };
    let node = node_runtime.node().clone();
    let handle = node_runtime.runtime.handle();
    let (job_wake, profile, native_sync, published) = {
        let node = node.lock().map_err(|_| Error::Invalid("node poisoned"))?;
        (
            node.job_wake.clone(),
            node.profile.clone(),
            node.native_sync.clone(),
            node.published.clone(),
        )
    };
    if !wallet_existed && native_sync.is_syncing() {
        // Reward proofs need no native state. Registration still waits for
        // the validated head and consumes the unpublished reserve there.
        let cancel = stop.clone();
        node_runtime.runtime.preparation.refill_catalogue(
            &handle,
            &job_wake,
            wallet.clone(),
            payment_service.clone(),
            profile.clone(),
            move || {
                if cancel.load(Ordering::Acquire) {
                    return Err(Error::Cancelled);
                }
                Ok(())
            },
        );
    }
    log::info!(
        "pool={} pool-id={} account={}",
        node_runtime.pool.name,
        hex(&profile.pool_id),
        hex(&wallet.account())
    );
    log::info!(
        "network={:?} pool-listeners={:?} stratum={} embedded-grin-p2p={} bootstrap-peers={}",
        config.network,
        config.pool_listeners,
        config.stratum,
        SocketAddr::new(config.grin_host, config.grin_port),
        bootstrap.fixed.len() + bootstrap.dns.len()
    );
    let runtime = &mut node_runtime.runtime;
    let grin = runtime.server.as_ref().ok_or(Error::Invalid("native server stopped"))?;
    let transaction_pool = grin.tx_pool.clone();
    let native_peers = grin.p2p.peers.clone();
    let (payment_worker, payment_thread) = crate::wallet::payments::PaymentWorker::new(
        payment_service.clone(),
        grin,
        profile.pool_id,
        stop.clone(),
    )
    .map_err(|error| Error::NativeUnavailable(format!("wallet service: {error}")))?;
    runtime.workers.push(payment_thread);

    let mining = Arc::new(Mining::bounded(
        node.clone(),
        config.jobs.clone(),
        move || native_peers.iter().connected().count(),
    )?);
    let status = node_runtime.status.clone();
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
    let native_winners = node_runtime.start_pool_listeners(&config.pool_listeners)?;
    node_runtime.runtime.async_workers.push(handle.spawn(stratum::serve_async(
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
    node_runtime.start_workers(
        bootstrap,
        native_winners,
        Some(mining.clone()),
        reporting.clone(),
        stop_rx.clone(),
    )?;
    let runtime = &mut node_runtime.runtime;
    reporting.phase("Running");
    let mut service_failed = false;
    let mut completed: Option<PreparationResult> = None;
    while !stop.load(Ordering::Acquire) {
        if runtime.service_finished() {
            service_failed = !stop.load(Ordering::Acquire);
            if service_failed {
                runtime.stop();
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
                        |view, limit| {
                            let pool =
                                grin_util::RwLockReadGuard::map(pool.read(), |pool| &pool.txpool);
                            transaction_selection
                                .lock()
                                .map_err(|_| Error::Invalid("transaction selection poisoned"))?
                                .select(pool, view, limit)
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
