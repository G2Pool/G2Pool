use crate::{
    limits::Limits,
    mining::{
        stratum::{self, Mining},
        Template, TransactionSelection,
    },
    native::{self, Profile},
    network::{
        peers::SharedBook,
        seeds::{self, Seed},
    },
    node::Node,
    objects::hex,
    storage::{StorageLimits, Store},
    wallet::payments::{load_passphrase, DirectNodeClient, Payments},
    Error, Result,
};
use grin_core::{
    consensus::BLOCK_TIME_SEC,
    core::hash::Hashed,
    global::{self, ChainTypes},
};
use grin_servers::{Server, ServerConfig};
use grin_util::ZeroingString;
use std::io::IsTerminal;
use std::{
    fs,
    net::{IpAddr, SocketAddr, TcpListener},
    path::{Path, PathBuf},
    sync::{
        atomic::{AtomicBool, Ordering},
        Arc, Mutex,
    },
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
    pub max_inbound: usize,
    pub grin_host: IpAddr,
    pub grin_port: u16,
    pub grin_api: Option<SocketAddr>,
    pub pool_api: Option<SocketAddr>,
    pub storage: StorageLimits,
}
pub(crate) fn network_dir(base: PathBuf, network: ChainTypes) -> PathBuf {
    base.join(if network == ChainTypes::Testnet {
        "testnet"
    } else {
        "mainnet"
    })
}
fn default_grin_host() -> IpAddr {
    IpAddr::V4(std::net::Ipv4Addr::UNSPECIFIED)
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
    ) -> Self {
        let testnet = network == ChainTypes::Testnet;
        let data = network_dir(base, network);
        if pool_listeners.is_empty() {
            pool_listeners.push(([0, 0, 0, 0], crate::network::default_port(network)).into());
        }
        pool_listeners.sort_unstable();
        pool_listeners.dedup();
        Self {
            data,
            network,
            wallet_passphrase_file: None,
            pool_file,
            pool_seeds: Vec::new(),
            stratum: stratum
                .unwrap_or_else(|| ([0, 0, 0, 0], if testnet { 13420 } else { 3420 }).into()),
            pool_listeners,
            max_inbound: crate::network::INBOUND_PEERS,
            grin_host: grin.map(|a| a.ip()).unwrap_or_else(default_grin_host),
            grin_port: grin
                .map(|a| a.port())
                .unwrap_or(if testnet { 13418 } else { 3418 }),
            grin_api: None,
            pool_api: None,
            storage: StorageLimits::default(),
        }
    }

    pub(crate) fn validate_listeners(&self) -> Result<()> {
        let pool_port = if self.max_inbound > 0 {
            let port = self
                .pool_listeners
                .first()
                .ok_or(Error::Invalid("pool listener address is required"))?
                .port();
            if self
                .pool_listeners
                .iter()
                .any(|address| address.port() != port)
            {
                return Err(Error::Invalid("pool listeners must use the same port"));
            }
            Some(port)
        } else {
            None
        };
        let mut seen = std::collections::BTreeSet::new();
        for port in [
            Some(self.stratum.port()),
            pool_port,
            Some(self.grin_port),
            self.grin_api.map(|a| a.port()),
            self.pool_api.map(|a| a.port()),
        ]
        .into_iter()
        .flatten()
        {
            if port == 0 {
                return Err(Error::Invalid("listener port must not be zero"));
            }
            if !seen.insert(port) {
                return Err(Error::Invalid("listener ports must be distinct"));
            }
        }
        Ok(())
    }

    pub(crate) fn bootstrap_peers(&self, pool: &crate::pool::Pool) -> Result<Vec<Seed>> {
        let mut peers = pool.peers(self.network);
        peers.extend_from_slice(&self.pool_seeds);
        seeds::validate(peers, crate::network::default_port(self.network))
    }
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

type PreparationResult = Result<Option<u64>>;
type TransactionMark = (usize, Option<grin_util::secp::pedersen::Commitment>);

struct PreparationAttempt {
    catalogue_only: bool,
    validation_anchor: Option<crate::codec::Anchor>,
    revision: Option<crate::storage::Revision>,
    native_head: Option<grin_core::core::hash::Hash>,
    heads: Vec<crate::codec::Id>,
    transactions: Option<TransactionMark>,
}

struct PreparationState {
    next_job_refresh: Instant,
    next_attempt: Instant,
    next_transaction_check: Instant,
    last_revision: Option<crate::storage::Revision>,
    last_native_head: Option<grin_core::core::hash::Hash>,
    attempted_heads: Vec<crate::codec::Id>,
    attempted_transactions: Option<TransactionMark>,
    catalogue_anchor: Option<crate::codec::Anchor>,
    in_flight: Option<PreparationAttempt>,
}

impl PreparationState {
    fn new(now: Instant) -> Self {
        Self {
            next_job_refresh: now,
            next_attempt: now,
            next_transaction_check: now,
            last_revision: None,
            last_native_head: None,
            attempted_heads: Vec::new(),
            attempted_transactions: None,
            catalogue_anchor: None,
            in_flight: None,
        }
    }

    fn in_cooldown(
        &self,
        revision: &Option<crate::storage::Revision>,
        head: Option<grin_core::core::hash::Hash>,
        now: Instant,
    ) -> bool {
        *revision == self.last_revision && head == self.last_native_head && now < self.next_attempt
    }

    fn start(&mut self, attempt: PreparationAttempt) {
        self.last_revision = attempt.revision.clone();
        self.last_native_head = attempt.native_head;
        self.in_flight = Some(attempt);
    }

    fn finish_ok(&mut self, published_job: bool, refresh_interval: Duration, now: Instant) {
        let Some(attempt) = self.in_flight.take() else {
            return;
        };
        if published_job {
            self.next_job_refresh = now + refresh_interval;
            self.next_transaction_check = now + Duration::from_secs(5);
            self.attempted_heads = attempt.heads;
            self.attempted_transactions = attempt.transactions.or(self.attempted_transactions);
        } else if attempt.catalogue_only {
            self.catalogue_anchor = attempt.validation_anchor;
        } else {
            self.next_transaction_check = now + Duration::from_secs(5);
            self.attempted_heads = attempt.heads;
            self.attempted_transactions = attempt.transactions.or(self.attempted_transactions);
        }
    }

    fn finish_view_error(
        &mut self,
        current_revision: &Option<crate::storage::Revision>,
        head: Option<grin_core::core::hash::Hash>,
        now: Instant,
    ) {
        let unchanged = self.in_flight.take().is_some_and(|attempt| {
            attempt.native_head == head && attempt.revision == *current_revision
        });
        if unchanged {
            self.next_attempt = now + Duration::from_millis(50);
        }
    }

    fn finish_deferred(&mut self, now: Instant) {
        self.in_flight = None;
        self.next_attempt = now + Duration::from_secs(1);
    }
}

/// One owned preparation at a time. The next task captures current state
/// only after the previous result is consumed or discarded.
#[derive(Default)]
struct PreparationTask {
    worker: Option<JoinHandle<(TransactionSelection, PreparationResult)>>,
    selection: TransactionSelection,
}

impl PreparationTask {
    fn start(
        &mut self,
        work: impl FnOnce(&mut TransactionSelection) -> PreparationResult + Send + 'static,
    ) {
        assert!(self.worker.is_none(), "preparation already running");
        let mut selection = std::mem::take(&mut self.selection);
        self.worker = Some(tokio::task::spawn_blocking(move || {
            let result = work(&mut selection);
            (selection, result)
        }));
    }

    async fn wait(&mut self, wake: &Notify) -> Result<Option<PreparationResult>> {
        let completion = async {
            match self.worker.as_mut() {
                Some(worker) => worker.await,
                None => std::future::pending().await,
            }
        };
        tokio::select! {
            biased;
            result = completion => {
                self.worker = None;
                let (selection, result) =
                    result.map_err(|_| Error::Invalid("template preparation panicked"))?;
                self.selection = selection;
                Ok(Some(result))
            },
            _ = wake.notified() => Ok(None),
            _ = tokio::time::sleep(Duration::from_millis(100)) => Ok(None),
        }
    }

    async fn join(&mut self) -> PreparationResult {
        match self.worker.take() {
            Some(worker) => {
                worker
                    .await
                    .map_err(|_| Error::Invalid("template preparation panicked"))?
                    .1
            }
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

async fn maintain(
    node: Arc<Mutex<Node>>,
    mining: Arc<Mining>,
    peer_book: SharedBook,
    reporting: Arc<crate::status::reporting::Reporting>,
    stop: Arc<AtomicBool>,
    mut stop_rx: watch::Receiver<bool>,
) -> Result<()> {
    let (critical, native_sync, heads_wake, acquisition_wake) = {
        let node = node.clone();
        tokio::task::spawn_blocking(move || {
            let node = node.lock().map_err(|_| Error::Invalid("node poisoned"))?;
            Ok::<_, Error>((
                node.critical.clone(),
                node.native_sync.clone(),
                node.heads_wake.clone(),
                node.acquisition_wake.clone(),
            ))
        })
        .await
        .map_err(|_| Error::Invalid("recovery initialization panicked"))??
    };
    let mut recovery_retry = Some(Instant::now());
    let mut acquisition_retry = Some(Instant::now());
    let mut solution_retry = Some(Instant::now());
    let mut next_collection = Instant::now();
    let mut next_save = Instant::now();
    let store = mining.store.clone();
    let mut turn = move |woke_heads, woke_acquisition| {
        if stop.load(Ordering::Acquire) {
            return Ok(None);
        }
        let now = Instant::now();
        if woke_heads || recovery_retry.is_some_and(|retry| now >= retry) {
            let result = (|| -> Result<Option<bool>> {
                let critical_guard = match critical.try_lock() {
                    Ok(guard) => guard,
                    Err(std::sync::TryLockError::WouldBlock) => return Ok(None),
                    Err(_) => return Err(Error::Invalid("critical validation poisoned")),
                };
                let turn = node
                    .lock()
                    .map_err(|_| Error::Invalid("node poisoned"))?
                    .prepare_pending_head()?;
                let Some(turn) = turn else {
                    return Ok(Some(false));
                };
                // Once mining has a parent, ordinary peer slots bound the
                // investigation of saved alternatives.
                let _critical = turn.needs_mining_parent().then_some(critical_guard);
                let (mut turn, outcome) = turn.run();
                let ready = turn.take_ready_block();
                let progressed = turn.progressed(&outcome);
                if let Some((chain, block)) = ready {
                    crate::mining::submission::submit_journaled_winner(&chain, block);
                }
                node.lock()
                    .map_err(|_| Error::Invalid("node poisoned"))?
                    .finish_turn(turn, outcome)?;
                Ok(Some(progressed))
            })();
            recovery_retry = match result {
                Ok(Some(true)) => {
                    reporting.condition("Pool recovery", None);
                    Some(Instant::now())
                }
                Ok(None) => {
                    reporting.condition("Pool recovery", None);
                    Some(Instant::now() + Duration::from_secs(1))
                }
                Ok(Some(false)) | Err(Error::View) => {
                    reporting.condition("Pool recovery", None);
                    node.lock()
                        .map_err(|_| Error::Invalid("node poisoned"))?
                        .has_pending_heads()
                        .then(|| Instant::now() + Duration::from_secs(1))
                }
                Err(Error::NativeUnavailable(_)) if native_sync.is_syncing() => {
                    reporting.condition("Pool recovery", None);
                    Some(Instant::now() + Duration::from_secs(1))
                }
                Err(error) if preparation_deferred(&error) => {
                    let message = error.to_string();
                    if reporting.condition("Pool recovery", Some(message)) {
                        log::info!("pool recovery retryable: {error}");
                    }
                    Some(Instant::now() + Duration::from_secs(1))
                }
                Err(Error::Cancelled) if stop.load(Ordering::Acquire) => return Ok(None),
                Err(error) => return Err(error),
            };
        }
        if (woke_acquisition || acquisition_retry.is_some_and(|retry| Instant::now() >= retry))
            && !stop.load(Ordering::Acquire)
        {
            let result = (|| -> Result<bool> {
                let turn = node
                    .lock()
                    .map_err(|_| Error::Invalid("node poisoned"))?
                    .prepare_acquisition_continuation()?;
                let Some(turn) = turn else {
                    return Ok(false);
                };
                let (mut turn, outcome) = turn.run();
                let ready = turn.take_ready_block();
                let progressed = turn.progressed(&outcome);
                if let Some((chain, block)) = ready {
                    crate::mining::submission::submit_journaled_winner(&chain, block);
                }
                node.lock()
                    .map_err(|_| Error::Invalid("node poisoned"))?
                    .finish_turn(turn, outcome)
                    .map(|_| progressed)
            })();
            match result {
                Ok(true) => acquisition_retry = Some(Instant::now()),
                Ok(false) => {
                    acquisition_retry = node
                        .lock()
                        .map_err(|_| Error::Invalid("node poisoned"))?
                        .next_acquisition_retry()
                        .map(|retry| retry.max(Instant::now() + Duration::from_millis(200)));
                }
                Err(Error::Cancelled) if stop.load(Ordering::Acquire) => return Ok(None),
                Err(error @ Error::Invalid("node poisoned")) => return Err(error),
                Err(error) => {
                    if !preparation_deferred(&error) {
                        log::warn!("pool acquisition continuation: {error}");
                    }
                    acquisition_retry = Some(Instant::now() + Duration::from_secs(1));
                }
            }
        }
        if stop.load(Ordering::Acquire) {
            return Ok(None);
        }
        // Finish pending-head and acquisition turns before replay, which can
        // require a recovered parent for pool accounting.
        if woke_heads
            || woke_acquisition
            || solution_retry.is_some_and(|retry| Instant::now() >= retry)
        {
            match store.replay_solutions(&node) {
                Ok(()) => {
                    reporting.condition("Solution recovery", None);
                    solution_retry = (!store.pending_solutions()?.is_empty())
                        .then(|| Instant::now() + Duration::from_secs(1));
                }
                Err(error) if preparation_deferred(&error) => {
                    let message = error.to_string();
                    if reporting.condition("Solution recovery", Some(message.clone())) {
                        log::warn!("solution recovery pending: {message}");
                    }
                    solution_retry = Some(Instant::now() + Duration::from_secs(1));
                }
                Err(Error::Cancelled) if stop.load(Ordering::Acquire) => return Ok(None),
                Err(error) => return Err(error),
            }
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
            next_save = Instant::now() + Duration::from_secs(30);
        }
        let now = Instant::now();
        if now >= next_collection {
            let result = (|| -> Result<usize> {
                let collect_now = crate::unix_now();
                let (store, keep) = {
                    // Publication holds the node lock while it registers a job.
                    // Take the live job roots under that same lock.
                    let mut guard = node.lock().map_err(|_| Error::Invalid("node poisoned"))?;
                    let job_roots = mining.job_roots()?;
                    guard.prepare_collect(&job_roots)?
                };
                let plan = store.plan_collect(&keep, collect_now)?;
                let removed = store.apply_collect(plan, collect_now, |commit| {
                    let guard = node.lock().map_err(|_| Error::Invalid("node poisoned"))?;
                    let job_roots = mining.job_roots()?;
                    let roots = guard.live_collection_roots(&job_roots)?;
                    commit(&roots)
                })?;
                node.lock()
                    .map_err(|_| Error::Invalid("node poisoned"))?
                    .finish_collect()?;
                Ok(removed)
            })();
            let finished = Instant::now();
            next_collection = match result {
                Ok(_) => {
                    reporting.condition("Storage collection", None);
                    finished + Duration::from_secs(60)
                }
                Err(Error::Cancelled) if stop.load(Ordering::Acquire) => return Ok(None),
                Err(error) => {
                    if reporting.condition("Storage collection", Some(error.to_string())) {
                        log::warn!("storage collection retryable: {error}");
                    }
                    finished + Duration::from_secs(1)
                }
            };
        }
        Ok([
            recovery_retry,
            acquisition_retry,
            solution_retry,
            Some(next_save),
            Some(next_collection),
        ]
        .into_iter()
        .flatten()
        .min())
    };

    // The runtime's thread-start hook sets the Grin chain type on blocking workers.
    let (mut woke_heads, mut woke_acquisition) = (true, true);
    let heads = heads_wake.notified();
    let acquisitions = acquisition_wake.notified();
    tokio::pin!(heads, acquisitions);
    while !*stop_rx.borrow() {
        heads.as_mut().enable();
        acquisitions.as_mut().enable();
        let (next_turn, deadline) = tokio::task::spawn_blocking(move || {
            let deadline = turn(woke_heads, woke_acquisition);
            (turn, deadline)
        })
        .await
        .map_err(|_| Error::Invalid("maintenance worker panicked"))?;
        turn = next_turn;
        let Some(deadline) = deadline? else {
            break;
        };
        (woke_heads, woke_acquisition) = tokio::select! {
            biased;
            changed = stop_rx.changed() => {
                if changed.is_err() || *stop_rx.borrow_and_update() {
                    break;
                }
                (false, false)
            },
            _ = &mut heads => (true, false),
            _ = &mut acquisitions => (false, true),
            _ = tokio::time::sleep_until(deadline.into()) => (false, false),
        };
        // Both notifications can arrive during the blocking turn.
        woke_heads = woke_heads || heads.as_mut().enable();
        woke_acquisition = woke_acquisition || acquisitions.as_mut().enable();
        if woke_heads {
            heads.set(heads_wake.notified());
        }
        if woke_acquisition {
            acquisitions.set(acquisition_wake.notified());
        }
    }
    Ok(())
}

fn persist_peer_book(book: &SharedBook) -> Result<()> {
    let snapshot = book
        .read()
        .unwrap_or_else(|e| e.into_inner())
        .snapshot_for_persist()?;
    if let Some((store, bytes)) = snapshot {
        store.write_peers(&bytes)?;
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

// The atomic flag is shared with synchronous wallet and validation workers.
// Sending true wakes services waiting in async selects.
struct Shutdown {
    stop: Arc<AtomicBool>,
    notification: watch::Sender<bool>,
}

impl Shutdown {
    fn new() -> (Arc<Self>, watch::Receiver<bool>) {
        let (sender, receiver) = watch::channel(false);
        (
            Arc::new(Self {
                stop: Arc::new(AtomicBool::new(false)),
                notification: sender,
            }),
            receiver,
        )
    }

    fn request(&self) {
        self.stop.store(true, Ordering::Release);
        self.notification.send_replace(true);
    }
}

struct Runtime {
    server: Option<Server>,
    shutdown: Arc<Shutdown>,
    workers: Option<thread::JoinHandle<Result<()>>>,
    async_workers: Vec<JoinHandle<Result<()>>>,
    preparation: PreparationTask,
    peer_book: Option<SharedBook>,
}
impl Runtime {
    fn new(shutdown: Arc<Shutdown>) -> Self {
        Self {
            server: None,
            shutdown,
            workers: None,
            async_workers: Vec::new(),
            preparation: PreparationTask::default(),
            peer_book: None,
        }
    }

    fn service_finished(&self) -> bool {
        self.workers
            .as_ref()
            .is_some_and(|worker| worker.is_finished())
            || self.async_workers.iter().any(|worker| worker.is_finished())
    }

    async fn finish(&mut self) -> Result<()> {
        self.shutdown.request();
        let mut failure = None;
        // Join wallet preparation, validation and admitted submissions before
        // stopping the embedded Grin server.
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
        failure.map_or(Ok(()), Err)
    }

    fn finish_native(&mut self) -> Result<()> {
        let mut failure = None;
        if let Some(worker) = self.workers.take() {
            let result = worker
                .join()
                .unwrap_or(Err(Error::Invalid("runtime service panicked")));
            if let Err(error) = result {
                failure.get_or_insert(error);
            }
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
        self.shutdown.request();
        if let Err(error) = self.finish_native() {
            log::error!("runtime shutdown: {error}");
        }
    }
}

pub fn run(config: Config, interactive: bool) -> Result<()> {
    config.validate_listeners()?;
    let interactive =
        interactive && std::io::stdin().is_terminal() && std::io::stdout().is_terminal();
    let reporting = Arc::new(crate::status::reporting::Reporting::new(interactive)?);
    let (shutdown, stop_rx) = Shutdown::new();
    let signal = shutdown.clone();
    ctrlc::set_handler(move || signal.request()).map_err(|_| Error::Invalid("signal handler"))?;
    global::set_local_chain_type(config.network);
    if interactive {
        struct ShutdownOnDrop<'a>(&'a Shutdown);
        impl Drop for ShutdownOnDrop<'_> {
            fn drop(&mut self) {
                self.0.request();
            }
        }
        return thread::scope(|scope| {
            let worker_shutdown = shutdown.clone();
            let worker =
                scope.spawn(|| run_node(&config, reporting.clone(), worker_shutdown, stop_rx));
            let ui = {
                let _shutdown = ShutdownOnDrop(&shutdown);
                crate::tui::run(
                    &config,
                    &reporting,
                    &shutdown.stop,
                    || shutdown.request(),
                    || worker.is_finished(),
                )
            };
            worker
                .join()
                .unwrap_or(Err(Error::Invalid("daemon panicked")))
                .and(ui)
        });
    }
    run_node(&config, reporting, shutdown, stop_rx)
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
    shutdown: Arc<Shutdown>,
    stop_rx: watch::Receiver<bool>,
) -> Result<()> {
    create_private_dir(&config.data)?;
    let process_lock = crate::secure_file::open_lock(&config.data.join("node.lock"))?;
    fs2::FileExt::try_lock_exclusive(&process_lock)
        .map_err(|_| Error::Capacity("another node owns this data directory"))?;
    let services = service_runtime(config.network)?;
    let mut runtime = Runtime::new(shutdown);
    let (result, async_result) = services.block_on(async {
        let result = run_services(config, reporting.clone(), &mut runtime, stop_rx).await;
        (result, runtime.finish().await)
    });
    *reporting.sources.write().unwrap_or_else(|e| e.into_inner()) = None;
    services.shutdown_timeout(Duration::from_secs(5));
    let native_result = runtime.finish_native();
    let service_failed = result?;
    async_result.and(native_result)?;
    if service_failed {
        return Err(Error::Invalid("runtime service stopped unexpectedly"));
    }
    Ok(())
}

async fn run_services(
    config: &Config,
    reporting: Arc<crate::status::reporting::Reporting>,
    runtime: &mut Runtime,
    mut stop_rx: watch::Receiver<bool>,
) -> Result<bool> {
    let stop = runtime.shutdown.stop.clone();
    let handle = Handle::current();
    let pool_api = config.pool_api.map(TcpListener::bind).transpose()?;
    if let Some(listener) = &pool_api {
        listener.set_nonblocking(true)?;
    }
    let miner_listener = TcpListener::bind(config.stratum)?;
    let pool_listeners = if config.max_inbound > 0 {
        config
            .pool_listeners
            .iter()
            .copied()
            .map(crate::network::bind)
            .collect::<std::io::Result<Vec<_>>>()?
    } else {
        Vec::new()
    };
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
    let default_port = crate::network::default_port(config.network);
    let mut fixed_seeds = Vec::new();
    let mut dns_seeds = Vec::new();
    for seed in bootstrap_peers {
        match seed {
            Seed::Address(ip, port) => {
                fixed_seeds.push(SocketAddr::new(ip, port.unwrap_or(default_port)));
            }
            Seed::Dns(host, port) => dns_seeds.push((host, port.unwrap_or(default_port))),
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
        let secret = hex(&rand::random::<[u8; 32]>());
        crate::secure_file::publish_atomic(&path, format!("{secret}\n").as_bytes(), true)?;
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
    global::init_global_accept_fee_base(native.pool_config.accept_fee_base);
    global::init_global_future_time_limit(native.future_time_limit);
    let channel = tokio::sync::mpsc::channel(1);
    if stop.load(Ordering::Acquire) {
        return Ok(false);
    }
    reporting.phase("Starting embedded Grin node");
    // Grin binds listeners on detached threads and reports failures there.
    check_tcp_bind(
        SocketAddr::new(config.grin_host, config.grin_port),
        "Grin P2P",
    )?;
    if let Some(grin_api) = config.grin_api {
        check_tcp_bind(grin_api, "Grin HTTP API")?;
    }
    let grin = tokio::task::spawn_blocking(move || Server::start(native, None, None, channel))
        .await
        .map_err(|_| Error::Invalid("native server startup panicked"))?
        .map_err(|e| Error::NativeUnavailable(format!("native server: {e:?}")))?;
    let chain = grin.chain.clone();
    let native_peers = grin.p2p.peers.clone();
    let native_sync = grin.sync_state.clone();
    let transaction_pool = grin.tx_pool.clone();
    let payment_client =
        DirectNodeClient::new(chain.clone(), transaction_pool.clone(), stop.clone());
    runtime.server = Some(grin);
    if stop.load(Ordering::Acquire) {
        return Ok(false);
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
        Limits::default(),
        native_sync.clone(),
    )?;
    let job_wake = node.job_wake.clone();
    let heads_wake = node.heads_wake.clone();
    let mut native_syncing = native_sync.is_syncing();
    let mut native_head = chain.head().ok().map(|head| head.last_block_h);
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
    let pool_listeners_display = if config.max_inbound > 0 {
        format!("{:?}", config.pool_listeners)
    } else {
        "outbound-only".into()
    };
    log::info!(
        "network={:?} pool-listeners={} stratum={} embedded-grin-p2p={} bootstrap-peers={}",
        config.network,
        pool_listeners_display,
        config.stratum,
        SocketAddr::new(config.grin_host, config.grin_port),
        fixed_seeds.len() + dns_seeds.len()
    );
    let peer_book = node.peers.clone();
    let verified_outbound = node.verified_outbound.clone();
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
    runtime.workers = Some(payment_thread);

    let refresh_interval = JOB_REFRESH_INTERVAL.min(stratum::JOB_RETENTION);
    let mining = Arc::new(Mining::new(node.clone(), {
        let native_peers = native_peers.clone();
        move || native_peers.iter().connected().count()
    })?);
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
        let service = Arc::new(crate::api::Service::new(node.clone(), status.clone())?);
        runtime.async_workers.push(handle.spawn(crate::api::serve(
            listener,
            service,
            stop_rx.clone(),
        )));
        log::info!("Pool API listening on {address}");
    }

    let control_listener = crate::control::Listener::bind(&config.data)?;
    let control_service = Arc::new(crate::control::Service::new(
        status.clone(),
        payment_worker.clone(),
        mining.clone(),
        {
            let reporting = reporting.clone();
            move || reporting.conditions_snapshot()
        },
    ));
    runtime
        .async_workers
        .push(handle.spawn(crate::control::serve_async(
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

    runtime.async_workers.extend(crate::network::start_bound_on(
        &handle,
        pool_listeners,
        node.clone(),
        stop.clone(),
        stop_rx.clone(),
        config.max_inbound,
    )?);
    runtime
        .async_workers
        .push(handle.spawn(stratum::serve_async(
            miner_listener,
            mining.clone(),
            stop_rx.clone(),
        )));
    let mut prep = PreparationState::new(Instant::now());
    if !dns_seeds.is_empty() {
        runtime
            .async_workers
            .push(handle.spawn(seeds::maintain_async(
                peer_book.clone(),
                stop_rx.clone(),
                dns_seeds,
                verified_outbound,
                native_sync.clone(),
                heads_wake.clone(),
            )));
    }
    runtime.async_workers.push(handle.spawn(maintain(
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
    let mut native_ready = mining.native_mining_head().is_ok();
    while !stop.load(Ordering::Acquire) {
        let syncing = native_sync.is_syncing();
        let mining_head = mining.native_mining_head().ok();
        let head = mining_head
            .as_ref()
            .map(|tip| tip.last_block_h)
            .or_else(|| chain.head().ok().map(|head| head.last_block_h));
        if syncing != native_syncing || head != native_head {
            native_syncing = syncing;
            native_head = head;
            heads_wake.notify_waiters();
        }
        let ready = mining_head.is_some();
        if ready && !native_ready {
            mining.notify_updates();
        }
        native_ready = ready;
        if runtime.service_finished() {
            service_failed = !stop.load(Ordering::Acquire);
            if service_failed {
                runtime.shutdown.request();
                log::error!("a runtime service stopped unexpectedly; shutting down");
            }
            break;
        }
        if let Some(result) = completed.take() {
            let now = Instant::now();
            match result {
                Ok(Some(job)) => {
                    log::debug!("mining job {job} published");
                    reporting.condition("Mining", None);
                    prep.finish_ok(true, refresh_interval, now);
                }
                Ok(None) => prep.finish_ok(false, refresh_interval, now),
                Err(Error::View) => {
                    let current_revision = published
                        .read()
                        .map_err(|_| Error::Invalid("publication snapshot poisoned"))?
                        .revision
                        .clone();
                    prep.finish_view_error(&current_revision, head, now);
                }
                Err(Error::Cancelled) if stop.load(Ordering::Acquire) => break,
                Err(error) if preparation_deferred(&error) => {
                    prep.finish_deferred(now);
                    if reporting.condition("Mining", Some(error.to_string())) {
                        log::warn!("mining waiting: {error}");
                    }
                }
                Err(error) => return Err(error),
            }
        }
        if runtime.preparation.worker.is_none() {
            if let Some(mining_head) = mining_head {
                let now = Instant::now();
                let (recovering, heads, revision, validation_anchor, current) = {
                    let snapshot = published
                        .read()
                        .map_err(|_| Error::Invalid("publication snapshot poisoned"))?;
                    let current = if snapshot.recovering || now >= prep.next_job_refresh {
                        None
                    } else {
                        mining.current_work_on(&mining_head, &snapshot).ok()
                    };
                    (
                        snapshot.recovering,
                        snapshot.heads.clone(),
                        snapshot.revision.clone(),
                        snapshot.validation_anchor.clone(),
                        current,
                    )
                };
                let transactions = transaction_mark(&transaction_pool);
                let transactions_changed = now >= prep.next_transaction_check
                    && transactions.is_some()
                    && transactions != prep.attempted_transactions;
                let heads_changed = heads.iter().any(|tip| !prep.attempted_heads.contains(tip));
                let revision_matches_head = revision.as_ref().is_some_and(|revision| {
                    revision.anchor.height == mining_head.height
                        && revision.anchor.hash == native::hash_bytes(mining_head.last_block_h)
                });
                if !prep.in_cooldown(&revision, head, now) {
                    if recovering {
                        if !payment_service.catalogue_recovery_pending()
                            && validation_anchor.is_some()
                            && prep.catalogue_anchor != validation_anchor
                        {
                            let node = node.clone();
                            let wallet = wallet.clone();
                            let payments = payment_service.clone();
                            runtime.preparation.start(move |_| {
                                Template::prepare_catalogue_unpublished(&node, &wallet, &payments)?;
                                Ok(None)
                            });
                            prep.start(PreparationAttempt {
                                catalogue_only: true,
                                validation_anchor,
                                revision,
                                native_head: head,
                                heads,
                                transactions,
                            });
                        }
                    } else if revision_matches_head
                        && (heads_changed || transactions_changed || current.is_none())
                    {
                        let pool = transaction_pool.clone();
                        let node = node.clone();
                        let wallet = wallet.clone();
                        let payments = payment_service.clone();
                        let mining = mining.clone();
                        let next_job_refresh = prep.next_job_refresh;
                        runtime.preparation.start(move |transaction_selection| {
                            let current = current.as_deref().map(|work| (work, next_job_refresh));
                            let Some(prepared) = Template::prepare_unpublished(
                                &node,
                                &wallet,
                                &payments,
                                current,
                                |view,
                                 limit,
                                 reward_count,
                                 exclude_low_kernels,
                                 reserved_commitments| {
                                    let pool = grin_util::RwLockReadGuard::map(
                                        pool.read(),
                                        |pool| &pool.txpool,
                                    );
                                    transaction_selection.select(
                                        pool,
                                        view,
                                        limit,
                                        reward_count,
                                        exclude_low_kernels,
                                        reserved_commitments,
                                    )
                                },
                            )?
                            else {
                                return Ok(None);
                            };
                            let mut guard = node
                                .lock()
                                .map_err(|_| Error::Invalid("node poisoned"))?;
                            let template = prepared.finish(&mut guard)?;
                            mining.publish(template).map(Some)
                        });
                        prep.start(PreparationAttempt {
                            catalogue_only: false,
                            validation_anchor,
                            revision,
                            native_head: head,
                            heads,
                            transactions,
                        });
                    }
                }
            }
        }
        completed = tokio::select! {
            biased;
            changed = stop_rx.changed() => {
                if changed.is_err() || *stop_rx.borrow_and_update() {
                    break;
                }
                Ok(None)
            },
            result = runtime.preparation.wait(&job_wake) => result,
        }?;
    }
    reporting.phase("Stopping runtime services");
    Ok(service_failed)
}

#[cfg(test)]
#[path = "daemon_tests.rs"]
pub(crate) mod tests;
