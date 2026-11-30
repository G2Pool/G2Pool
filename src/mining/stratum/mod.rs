mod retention;
use retention::Leases;
pub use retention::Retention;

use crate::{
    codec::{Id, Parent},
    mining::{submission::VerifiedProof, Submitted, Template},
    node::Node,
    objects::{hex, Key},
    status::runtime::{StratumSnapshot, WorkerSnapshot},
    Error, Result,
};
use grin_core::pow::Proof;
use serde::Deserialize;
use serde_json::{json, Value};
#[cfg(test)]
use std::sync::atomic::{AtomicBool, Ordering};
use std::{
    collections::{BTreeMap, HashSet, VecDeque},
    net::TcpListener,
    sync::{Arc, Condvar, Mutex},
    time::{Duration, Instant},
};
use tokio::{
    io::{AsyncBufRead, AsyncBufReadExt, AsyncWrite, AsyncWriteExt, BufReader},
    net::TcpStream,
    sync::watch,
    task::JoinSet,
};
const LINE: usize = 16 * 1024;
const INITIAL_REQUEST_TIMEOUT: Duration = Duration::from_secs(5);
const CONNECTION_IDLE_TIMEOUT: Duration = Duration::from_secs(5 * 60);
const BUCKET_SECS: u64 = 15;
const GPS_BUCKETS: usize = 60;
const GPS_5M: u64 = 5 * 60;
const GPS_15M: u64 = 15 * 60;
const MAX_TRACKED_RIGS: usize = 256;
const OFFLINE_RETENTION: Duration = Duration::from_secs(24 * 60 * 60);
const UNNAMED_RIG: &str = "unnamed";
const VARDIFF_TARGET_SECS: f64 = 15.0;
const VARDIFF_RETARGET_SHARES: u32 = 4;
const VARDIFF_IDLE_DECAY_SECS: u64 = 45;
const VARDIFF_CHECK_INTERVAL: Duration = Duration::from_secs(5);
const CONNECTION_JOB_HISTORY: usize = 64;
const CREDITED_SHARE_HISTORY: usize = 65_536;
const MAX_WORKER_NAME_LEN: usize = 64;

#[derive(Clone, Copy, Default)]
struct WorkBucket {
    index: u64,
    graphs: u128,
}

fn record_work(
    work: &mut [WorkBucket; GPS_BUCKETS],
    elapsed_secs: u64,
    reporting_difficulty: u64,
    proof_size: u64,
) {
    let index = elapsed_secs / BUCKET_SECS;
    let bucket = &mut work[(index % GPS_BUCKETS as u64) as usize];
    if bucket.index != index {
        *bucket = WorkBucket { index, graphs: 0 };
    }
    // Grin's hashrate estimate converts unscaled difficulty to expected graphs
    // by multiplying by the cycle proof size (42 on mainnet and testnet).
    let graphs = u128::from(reporting_difficulty).saturating_mul(u128::from(proof_size));
    bucket.graphs = bucket.graphs.saturating_add(graphs);
}

fn estimated_gps(
    work: &[WorkBucket; GPS_BUCKETS],
    now: Instant,
    origin: Instant,
    window_secs: u64,
) -> f64 {
    let elapsed = now.duration_since(origin);
    let now_bucket = elapsed.as_secs() / BUCKET_SECS;
    let graphs = work
        .iter()
        .filter(|bucket| now_bucket.saturating_sub(bucket.index) < window_secs / BUCKET_SECS)
        .map(|bucket| bucket.graphs as f64)
        .sum::<f64>();
    if graphs == 0.0 {
        return 0.0;
    }
    graphs
        / elapsed
            .as_secs_f64()
            .clamp(BUCKET_SECS as f64, window_secs as f64)
}

struct ShareTotals {
    accepted_pool: u64,
    accepted_local: u64,
    rejected: u64,
    stale: u64,
    work: [WorkBucket; GPS_BUCKETS],
}

impl ShareTotals {
    fn new() -> Self {
        Self {
            accepted_pool: 0,
            accepted_local: 0,
            rejected: 0,
            stale: 0,
            work: [WorkBucket::default(); GPS_BUCKETS],
        }
    }

    fn accept(&mut self, pool_share: bool, elapsed_secs: u64, difficulty: u64, proof_size: u64) {
        let counter = if pool_share {
            &mut self.accepted_pool
        } else {
            &mut self.accepted_local
        };
        *counter = counter.saturating_add(1);
        record_work(&mut self.work, elapsed_secs, difficulty, proof_size);
    }

    fn fail(&mut self, error: &Error) {
        let counter = if matches!(error, Error::Expired) {
            &mut self.stale
        } else {
            &mut self.rejected
        };
        *counter = counter.saturating_add(1);
    }
}

struct RigTotals {
    started: Instant,
    connections: usize,
    reporting_difficulty: Option<u64>,
    last_share: Option<Instant>,
    last_disconnected: Option<Instant>,
    shares: ShareTotals,
}

impl RigTotals {
    fn new(now: Instant) -> Self {
        Self {
            started: now,
            connections: 0,
            reporting_difficulty: None,
            last_share: None,
            last_disconnected: None,
            shares: ShareTotals::new(),
        }
    }

    fn snapshot(&self, name: &str, now: Instant) -> WorkerSnapshot {
        WorkerSnapshot {
            name: name.to_owned(),
            online: self.connections > 0,
            connections: self.connections,
            reporting_difficulty: self.reporting_difficulty,
            accepted_pool_shares: self.shares.accepted_pool,
            accepted_local_shares: self.shares.accepted_local,
            rejected_shares: self.shares.rejected,
            stale_shares: self.shares.stale,
            estimated_gps_5m: estimated_gps(&self.shares.work, now, self.started, GPS_5M),
            estimated_gps_15m: estimated_gps(&self.shares.work, now, self.started, GPS_15M),
            last_share_secs_ago: self
                .last_share
                .map(|last| now.duration_since(last).as_secs()),
            offline_secs: self
                .last_disconnected
                .map(|last| now.duration_since(last).as_secs()),
        }
    }
}

struct StratumTotals {
    next_connection_id: u64,
    connections: usize,
    shares: ShareTotals,
    rigs: BTreeMap<String, RigTotals>,
}

impl StratumTotals {
    fn prune(&mut self, now: Instant) {
        self.rigs.retain(|_, rig| {
            rig.last_disconnected
                .is_none_or(|last| now.duration_since(last) < OFFLINE_RETENTION)
        });
    }

    fn rig_name(&mut self, name: String) -> String {
        if self.rigs.contains_key(&name) {
            return name;
        }
        // Reserve one slot for overflow, even when the unnamed rig is absent.
        let limit = MAX_TRACKED_RIGS
            - usize::from(name != UNNAMED_RIG && !self.rigs.contains_key(UNNAMED_RIG));
        if self.rigs.len() < limit {
            return name;
        }
        let oldest = self
            .rigs
            .iter()
            .filter(|(name, _)| name.as_str() != UNNAMED_RIG)
            .filter_map(|(name, rig)| rig.last_disconnected.map(|last| (last, name)))
            .min()
            .map(|(_, name)| name.clone());
        if let Some(oldest) = oldest {
            self.rigs.remove(&oldest);
            name
        } else {
            UNNAMED_RIG.to_owned()
        }
    }

    fn detach(&mut self, name: &str, now: Instant) -> bool {
        let rig = self.rigs.get_mut(name).expect("attached Stratum rig");
        rig.connections -= 1;
        if rig.connections == 0 {
            rig.last_disconnected = Some(now);
            true
        } else {
            false
        }
    }
}

pub(crate) struct Telemetry {
    started: Instant,
    totals: Mutex<StratumTotals>,
}

impl Telemetry {
    fn new(started: Instant) -> Self {
        Self {
            started,
            totals: Mutex::new(StratumTotals {
                next_connection_id: 0,
                connections: 0,
                shares: ShareTotals::new(),
                rigs: BTreeMap::new(),
            }),
        }
    }

    fn totals(&self) -> std::sync::MutexGuard<'_, StratumTotals> {
        self.totals
            .lock()
            .unwrap_or_else(|error| error.into_inner())
    }

    fn connected(&self) -> ConnectionTelemetry<'_> {
        let mut totals = self.totals();
        let id = totals.next_connection_id;
        totals.next_connection_id += 1;
        totals.connections += 1;
        ConnectionTelemetry {
            telemetry: self,
            id,
            rig: None,
        }
    }

    fn accepted_for(
        &self,
        rig: Option<&str>,
        pool_share: bool,
        reporting_difficulty: u64,
        proof_size: u64,
        now: impl FnOnce() -> Instant,
    ) {
        let mut totals = self.totals();
        let now = now();
        totals.shares.accept(
            pool_share,
            now.duration_since(self.started).as_secs(),
            reporting_difficulty,
            proof_size,
        );
        if let Some(rig) = rig.and_then(|name| totals.rigs.get_mut(name)) {
            rig.shares.accept(
                pool_share,
                now.duration_since(rig.started).as_secs(),
                reporting_difficulty,
                proof_size,
            );
            rig.last_share = Some(now);
        }
    }

    fn failed_for(&self, rig: Option<&str>, error: &Error) {
        let mut totals = self.totals();
        totals.shares.fail(error);
        if let Some(rig) = rig.and_then(|name| totals.rigs.get_mut(name)) {
            rig.shares.fail(error);
        }
    }

    pub(crate) fn snapshot(&self) -> StratumSnapshot {
        self.snapshot_at(Instant::now)
    }

    fn snapshot_at(&self, now: impl FnOnce() -> Instant) -> StratumSnapshot {
        let mut totals = self.totals();
        let now = now();
        totals.prune(now);
        let mut workers: Vec<_> = totals
            .rigs
            .iter()
            .map(|(name, rig)| rig.snapshot(name, now))
            .collect();
        workers.sort_unstable_by(|a, b| (a.offline_secs, &a.name).cmp(&(b.offline_secs, &b.name)));
        StratumSnapshot {
            connected_workers: workers.iter().filter(|worker| worker.online).count(),
            connections: totals.connections,
            accepted_pool_shares: totals.shares.accepted_pool,
            accepted_local_shares: totals.shares.accepted_local,
            rejected_shares: totals.shares.rejected,
            stale_shares: totals.shares.stale,
            estimated_gps_5m: estimated_gps(&totals.shares.work, now, self.started, GPS_5M),
            estimated_gps_15m: estimated_gps(&totals.shares.work, now, self.started, GPS_15M),
            workers,
        }
    }
}

struct ConnectionTelemetry<'a> {
    telemetry: &'a Telemetry,
    id: u64,
    rig: Option<String>,
}

impl ConnectionTelemetry<'_> {
    fn attach(&mut self, name: String, now: Instant) -> Option<u64> {
        let mut totals = self.telemetry.totals();
        totals.prune(now);
        if self.rig.as_ref() == Some(&name) {
            return None;
        }
        let offline = self
            .rig
            .as_deref()
            .filter(|previous| totals.detach(previous, now));
        let name = totals.rig_name(name);
        // An overflow login can resolve to the same tracked rig.
        if let Some(previous) = offline.filter(|previous| *previous != name) {
            log::info!("Stratum rig '{previous}' disconnected");
        }
        let rig = totals
            .rigs
            .entry(name.clone())
            .or_insert_with(|| RigTotals::new(now));
        rig.connections += 1;
        rig.last_disconnected = None;
        let difficulty = rig.reporting_difficulty.unwrap_or(1);
        let changed = self.rig.as_ref() != Some(&name);
        if changed && rig.connections == 1 {
            log::info!("Stratum rig '{name}' connected");
        }
        self.rig = Some(name);
        changed.then_some(difficulty)
    }

    fn set_difficulty(&self, difficulty: u64) {
        let mut totals = self.telemetry.totals();
        if let Some(rig) = self.rig.as_ref().and_then(|name| totals.rigs.get_mut(name)) {
            rig.reporting_difficulty = Some(difficulty);
        }
    }
}

impl Drop for ConnectionTelemetry<'_> {
    fn drop(&mut self) {
        let mut totals = self.telemetry.totals();
        totals.connections -= 1;
        if let Some(name) = &self.rig {
            if totals.detach(name, Instant::now()) {
                log::info!("Stratum rig '{name}' disconnected");
            }
        }
    }
}

struct Vardiff {
    current: u64,
    window_start: tokio::time::Instant,
    last_share: tokio::time::Instant,
    window_shares: u32,
    window_work: u128,
}

impl Vardiff {
    fn new(now: tokio::time::Instant) -> Self {
        Self {
            current: 1,
            window_start: now,
            last_share: now,
            window_shares: 0,
            window_work: 0,
        }
    }

    fn seed(&mut self, difficulty: u64) {
        self.current = difficulty;
    }

    fn effective_difficulty(&self, pool_miner_diff: u64) -> u64 {
        self.current.clamp(1, pool_miner_diff)
    }

    fn record_accepted(
        &mut self,
        advertised_diff: u64,
        pool_miner_diff: u64,
        now: tokio::time::Instant,
    ) -> bool {
        self.last_share = now;
        self.window_shares = self.window_shares.saturating_add(1);
        self.window_work = self.window_work.saturating_add(u128::from(advertised_diff));
        if self.window_shares < VARDIFF_RETARGET_SHARES {
            return false;
        }
        let elapsed = now
            .duration_since(self.window_start)
            .as_secs_f64()
            .max(0.25);
        let prev = self.effective_difficulty(pool_miner_diff);
        let target_window = VARDIFF_TARGET_SECS * f64::from(self.window_shares);
        let next = if elapsed >= 0.5 * target_window && elapsed <= 2.0 * target_window {
            prev
        } else {
            let ideal = ((self.window_work as f64) / elapsed * VARDIFF_TARGET_SECS)
                .round()
                .clamp(1.0, u64::MAX as f64) as u64;
            let low_step = (prev / 2).max(1);
            let high_step = prev.saturating_mul(2).max(1);
            ideal.clamp(low_step, high_step).clamp(1, pool_miner_diff)
        };
        self.window_start = now;
        self.window_shares = 0;
        self.window_work = 0;
        self.current = next;
        next != prev
    }

    fn check_idle(&mut self, pool_miner_diff: u64, now: tokio::time::Instant) -> bool {
        let prev = self.effective_difficulty(pool_miner_diff);
        if prev == 1
            || now.duration_since(self.last_share) < Duration::from_secs(VARDIFF_IDLE_DECAY_SECS)
        {
            return false;
        }
        let next = (prev / 2).max(1);
        self.last_share = now;
        self.window_start = now;
        self.window_shares = 0;
        self.window_work = 0;
        self.current = next;
        next != prev
    }
}

struct ConnectionState<'a> {
    telemetry: ConnectionTelemetry<'a>,
    vardiff: Vardiff,
    advertised: VecDeque<AdvertisedJob>,
    accepted: u64,
    rejected: u64,
    stale: u64,
}

#[derive(Clone, Copy)]
struct AdvertisedJob {
    id: u64,
    template_id: u64,
    difficulty: u64,
}

impl<'a> ConnectionState<'a> {
    fn new(telemetry: &'a Telemetry) -> Self {
        Self {
            telemetry: telemetry.connected(),
            vardiff: Vardiff::new(tokio::time::Instant::now()),
            advertised: VecDeque::new(),
            accepted: 0,
            rejected: 0,
            stale: 0,
        }
    }

    fn attach(&mut self, name: String, now: Instant) {
        if let Some(difficulty) = self.telemetry.attach(name, now) {
            self.vardiff = Vardiff::new(tokio::time::Instant::now());
            self.vardiff.seed(difficulty);
            if self
                .advertised
                .back()
                .is_some_and(|job| job.difficulty == difficulty)
            {
                self.telemetry.set_difficulty(difficulty);
            }
        }
    }

    fn adjust_vardiff(&mut self, pool: u64, update: impl FnOnce(&mut Vardiff) -> bool) {
        let old = self.vardiff.current;
        if update(&mut self.vardiff) {
            log::debug!(
                "Vardiff difficulty for '{}' adjusted from {} to {}",
                self.telemetry.rig.as_deref().unwrap_or(UNNAMED_RIG),
                old.clamp(1, pool),
                self.vardiff.current,
            );
        }
    }

    fn advertise(&mut self, template_id: u64, difficulty: u64) -> Result<(u64, bool)> {
        // In-flight shares must retain the exact difficulty their wire ID
        // advertised, even when Vardiff retargets the same template.
        let id = match self.advertised.back() {
            Some(job) if (job.template_id, job.difficulty) == (template_id, difficulty) => {
                return Ok((job.id, false));
            }
            Some(job) => job
                .id
                .checked_add(1)
                .ok_or(Error::Capacity("wire job IDs"))?,
            None => 0,
        };
        if self.advertised.len() == CONNECTION_JOB_HISTORY {
            self.advertised.pop_front();
        }
        self.advertised.push_back(AdvertisedJob {
            id,
            template_id,
            difficulty,
        });
        self.telemetry.set_difficulty(difficulty);
        Ok((id, true))
    }

    fn advertised_job(&self, id: u64) -> Result<AdvertisedJob> {
        let first = self.advertised.front().ok_or(Error::Expired)?;
        let index = id.checked_sub(first.id).ok_or(Error::Expired)?;
        self.advertised
            .get(usize::try_from(index).map_err(|_| Error::Expired)?)
            .copied()
            .ok_or(Error::Expired)
    }
}

fn sanitize_worker_name(request: &Value) -> Option<String> {
    let raw = request
        .get("params")
        .and_then(|params| params.get("login"))
        .and_then(Value::as_str)?;
    let cleaned: String = raw
        .chars()
        .filter(|ch| ch.is_ascii_graphic() || *ch == ' ')
        .take(MAX_WORKER_NAME_LEN)
        .collect();
    let trimmed = cleaned.trim();
    (!trimmed.is_empty()).then(|| trimmed.to_owned())
}

fn valid_request_id(id: &Value) -> bool {
    id.is_null() || id.is_string() || id.is_number()
}

fn request_method(request: &Value) -> Result<&str> {
    let method = request
        .get("method")
        .and_then(Value::as_str)
        .ok_or(Error::Invalid("Stratum request"))?;
    if request
        .get("jsonrpc")
        .is_some_and(|version| version != "2.0")
        || request.get("id").is_some_and(|id| !valid_request_id(id))
    {
        return Err(Error::Invalid("Stratum request"));
    }
    if let Some(params) = request.get("params").filter(|params| !params.is_null()) {
        let valid = match method {
            "login" => {
                params.is_object()
                    && ["login", "pass", "agent"]
                        .into_iter()
                        .all(|field| params.get(field).is_none_or(Value::is_string))
            }
            "getjobtemplate" | "status" | "keepalive" => {
                params.as_object().is_some_and(serde_json::Map::is_empty)
                    || params.as_array().is_some_and(Vec::is_empty)
            }
            // Submission parameter validation belongs to submission admission
            // so malformed shares also reach the rejection counters.
            "submit" => true,
            _ => params.is_object() || params.is_array(),
        };
        if !valid {
            return Err(Error::Invalid("Stratum request"));
        }
    }
    Ok(method)
}

fn rpc_error(error: &Error) -> Value {
    let (code, message) = match error {
        Error::Invalid("submitted difficulty") => (-32501, "Share rejected due to low difficulty"),
        Error::Invalid(
            "submitted cycle"
            | "submit profile"
            | "proof length"
            | "proof order"
            | "proof edge bits"
            | "proof nonce range"
            | "native solution rejected",
        )
        | Error::CandidateRejected(_) => (-32502, "Failed to validate solution"),
        Error::Expired => (-32503, "Solution submitted too late"),
        Error::Invalid("Stratum request" | "submit params") => (-32600, "Invalid Request"),
        Error::Invalid("unknown Stratum method") => (-32601, "Method not found"),
        _ => return json!({"code":-32000,"message":error.to_string()}),
    };
    json!({"code":code,"message":message})
}

fn pool_parent(template: &Template) -> Option<String> {
    match &template.job.parent {
        Parent::Receipt(id) => Some(hex(id)),
        Parent::Root(_) => None,
    }
}

#[derive(Deserialize)]
struct Submission {
    height: u64,
    job_id: u64,
    nonce: u64,
    edge_bits: u8,
    pow: Vec<u64>,
}
impl Submission {
    fn proof(self, template: &Template) -> Result<Proof> {
        let expected = &template.block.header;
        if self.height != expected.height {
            return Err(Error::Expired);
        }
        if self.edge_bits != expected.pow.edge_bits() {
            return Err(Error::Invalid("submit profile"));
        }
        if self.pow.len() != expected.pow.proof.proof_size() {
            return Err(Error::Invalid("proof length"));
        }
        if self.pow.windows(2).any(|pair| pair[0] >= pair[1]) {
            return Err(Error::Invalid("proof order"));
        }
        let limit = 1u64
            .checked_shl(u32::from(self.edge_bits))
            .ok_or(Error::Invalid("proof edge bits"))?;
        if self.pow.iter().any(|nonce| *nonce >= limit) {
            return Err(Error::Invalid("proof nonce range"));
        }
        Ok(Proof {
            edge_bits: self.edge_bits,
            nonces: self.pow,
        })
    }
}
struct AdmittedSubmission {
    template: Arc<Template>,
    nonce: u64,
    proof: Proof,
}

struct SubmitReply {
    submitted: Submitted,
    block_found: bool,
    accepted_at: Option<(u64, u64)>,
}

#[derive(Default)]
struct ShareCredits {
    entries: Mutex<CreditEntries>,
    changed: Condvar,
}

#[derive(Default)]
struct CreditEntries {
    pending: HashSet<Id>,
    credited: HashSet<Id>,
    order: VecDeque<Id>,
}

impl ShareCredits {
    fn reserve(&self, id: Id) -> Option<ShareCredit<'_>> {
        let mut entries = self
            .entries
            .lock()
            .unwrap_or_else(|error| error.into_inner());
        // Keep simultaneous retries of one proof out of accounting. A failed
        // attempt releases its reservation so a waiting retry can try again.
        while entries.pending.contains(&id) {
            entries = self
                .changed
                .wait(entries)
                .unwrap_or_else(|error| error.into_inner());
        }
        if entries.credited.contains(&id) {
            return None;
        }
        entries.pending.insert(id);
        Some(ShareCredit {
            credits: self,
            id,
            accepted: false,
        })
    }
}

struct ShareCredit<'a> {
    credits: &'a ShareCredits,
    id: Id,
    accepted: bool,
}

impl Drop for ShareCredit<'_> {
    fn drop(&mut self) {
        let mut entries = self
            .credits
            .entries
            .lock()
            .unwrap_or_else(|error| error.into_inner());
        entries.pending.remove(&self.id);
        if self.accepted {
            if entries.order.len() == CREDITED_SHARE_HISTORY {
                let oldest = entries.order.pop_front().expect("full credit history");
                entries.credited.remove(&oldest);
            }
            entries.credited.insert(self.id);
            entries.order.push_back(self.id);
        }
        self.credits.changed.notify_all();
    }
}
fn miner_difficulty(assigned: u64, native: u64, weight: u64) -> Result<u64> {
    if weight == 0 || assigned < weight || native == 0 {
        return Err(Error::Invalid("miner difficulty scale"));
    }
    // Miners filter unscaled proofs before sending them. Preserve every native
    // winner even when share retargeting requires more work for pool credit.
    Ok((assigned.min(native) / weight).max(1))
}
struct Jobs {
    next: u64,
    current: Option<(u64, Instant)>,
    active: std::collections::BTreeMap<u64, std::sync::Weak<Template>>,
    templates: Leases<Arc<Template>>,
}
struct CurrentTemplate {
    id: u64,
    published_at: Instant,
    template: Option<Arc<Template>>,
}
pub struct Mining {
    native: Arc<grin_chain::Chain>,
    native_sync: Arc<grin_chain::SyncState>,
    native_connected_peers: Box<dyn Fn() -> usize + Send + Sync>,
    network: grin_core::global::ChainTypes,
    published: Arc<std::sync::RwLock<crate::node::Published>>,
    pub node: Arc<Mutex<Node>>,
    jobs: Mutex<Jobs>,
    updates: watch::Sender<()>,
    telemetry: Telemetry,
    credits: ShareCredits,
    pub(crate) solutions: crate::mining::submission::Solutions,
}
impl Mining {
    pub fn bounded(
        node: Arc<Mutex<Node>>,
        retention: Retention,
        native_connected_peers: impl Fn() -> usize + Send + Sync + 'static,
    ) -> Result<Self> {
        if retention.duration.is_zero() || retention.max_jobs == 0 {
            return Err(Error::Invalid("job retention policy must be positive"));
        }
        let guard = node
            .lock()
            .map_err(|_| Error::Invalid("node sequencer poisoned"))?;
        let native = guard.chain.clone();
        let native_sync = guard.native_sync.clone();
        let network = guard.profile.network;
        let published = guard.published.clone();
        let solutions = crate::mining::submission::Solutions::new(&guard.store);
        drop(guard);
        Ok(Self {
            native,
            native_sync,
            native_connected_peers: Box::new(native_connected_peers),
            network,
            published,
            solutions,
            node,
            jobs: Mutex::new(Jobs {
                next: 0,
                current: None,
                active: Default::default(),
                templates: Leases::new(retention),
            }),
            updates: watch::channel(()).0,
            telemetry: Telemetry::new(Instant::now()),
            credits: ShareCredits::default(),
        })
    }

    pub(crate) fn telemetry(&self) -> &Telemetry {
        &self.telemetry
    }

    fn pool_miner_difficulty(&self, template: &Template) -> Result<(u64, u64)> {
        let header = &template.block.header;
        let weight = grin_core::consensus::graph_weight(header.height, header.pow.edge_bits());
        let pool = miner_difficulty(template.job.difficulty, template.native_target, weight)?;
        Ok((pool, weight))
    }

    fn reporting_difficulty(
        &self,
        template: &Template,
        target: Option<u64>,
    ) -> Result<(u64, u64, u64)> {
        let (pool, weight) = self.pool_miner_difficulty(template)?;
        let difficulty = target.map_or(pool, |target| target.clamp(1, pool));
        Ok((difficulty, pool, weight))
    }
    pub fn publish(&self, template: Template) -> Result<u64> {
        let mut jobs = self
            .jobs
            .lock()
            .map_err(|_| Error::Invalid("job registry poisoned"))?;
        let id = jobs.next;
        let next = id.checked_add(1).ok_or(Error::Capacity("job IDs"))?;
        let published_at = Instant::now();
        jobs.templates
            .insert(id, Arc::new(template), published_at)?;
        jobs.next = next;
        jobs.current = Some((id, published_at));
        self.updates.send_replace(());
        Ok(id)
    }
    fn current_template(&self) -> Result<Option<CurrentTemplate>> {
        let mut jobs = self
            .jobs
            .lock()
            .map_err(|_| Error::Invalid("job registry poisoned"))?;
        jobs.templates.expire(Instant::now());
        Ok(jobs.current.map(|(id, published_at)| CurrentTemplate {
            id,
            published_at,
            template: jobs.templates.get(id).cloned(),
        }))
    }
    pub(crate) fn native_mining_head(&self) -> Result<grin_chain::Tip> {
        if self.native_sync.is_syncing() {
            return Err(Error::NativeUnavailable(
                "Grin node is synchronizing".into(),
            ));
        }
        let unavailable = |error: grin_chain::Error| Error::NativeUnavailable(error.to_string());
        let head = self.native.head().map_err(unavailable)?;
        // Grin can exit sync when it loses its last peer during catch-up.
        // The header chain still records the better work already seen.
        if self.native.header_head().map_err(unavailable)?.total_difficulty > head.total_difficulty
            && (self.native_connected_peers)() == 0
        {
            return Err(Error::NativeUnavailable(
                "Grin has newer headers but no connected peers to fetch the blocks".into(),
            ));
        }
        Ok(head)
    }
    fn usable_job(
        &self,
        current: Option<CurrentTemplate>,
        target: Option<u64>,
    ) -> Result<(u64, Arc<Template>, u64, u64)> {
        let head = self.native_mining_head()?;
        let current = current.ok_or(Error::Capacity("no prepared mining job"))?;
        let template = current
            .template
            .ok_or(Error::Capacity("current mining job expired"))?;
        {
            let snapshot = self
                .published
                .read()
                .map_err(|_| Error::Invalid("publication snapshot poisoned"))?;
            if !snapshot.selects(&template.revision) {
                return Err(Error::View);
            }
        }
        if head.height != template.job.anchor.height
            || crate::native::hash_bytes(head.last_block_h) != template.job.anchor.hash
        {
            return Err(Error::View);
        }
        let (difficulty, pool, _) = self.reporting_difficulty(&template, target)?;
        Ok((current.id, template, difficulty, pool))
    }
    pub fn job(&self) -> Result<Value> {
        let (id, template, difficulty, _) = self.usable_job(self.current_template()?, None)?;
        // The pool display needs the assigned sharechain difficulty alongside the miner target.
        Ok(json!({
            "job_id": id,
            "height": template.block.header.height,
            "difficulty": difficulty,
            "edge_bits": template.block.header.pow.proof.edge_bits,
            "pool_difficulty": template.job.difficulty,
            "pre_pow": template.pre_pow(),
        }))
    }
    pub(crate) fn current_work(&self) -> Result<Arc<Template>> {
        let (_, template, _, _) = self.usable_job(self.current_template()?, None)?;
        Ok(template)
    }

    pub(crate) fn status(&self) -> Value {
        let current = self.current_template();
        let age = current
            .as_ref()
            .ok()
            .and_then(Option::as_ref)
            .map(|job| job.published_at.elapsed().as_secs());
        match current.and_then(|current| self.usable_job(current, None)) {
            Ok((id, template, difficulty, _)) => json!({
                "state": "ready",
                "last_publication_age_seconds": age,
                "job_id": id,
                "height": template.block.header.height,
                "difficulty": difficulty,
                "pool_difficulty": template.job.difficulty,
                "native_parent": hex(&template.job.anchor.hash),
                "pool_parent": pool_parent(&template),
            }),
            Err(error) => json!({
                "state": "waiting",
                "last_publication_age_seconds": age,
                "reason": error.to_string(),
            }),
        }
    }

    pub(crate) fn job_pin_check(&self) -> Result<impl Fn(Key) -> bool + use<>> {
        let mut jobs = self
            .jobs
            .lock()
            .map_err(|_| Error::Invalid("job registry poisoned"))?;
        jobs.templates.expire(Instant::now());
        jobs.active.retain(|_, job| job.strong_count() > 0);
        // Keep a submission's template alive through the collection turn,
        // including when its advertised lease has already expired.
        let mut templates: Vec<_> = jobs.templates.values().cloned().collect();
        templates.extend(
            jobs.active
                .iter()
                .filter(|(id, _)| jobs.templates.get(**id).is_none())
                .filter_map(|(_, job)| job.upgrade()),
        );
        Ok(move |key| templates.iter().any(|job| job.pins_key(key)))
    }
    #[cfg(test)]
    fn admit_submission(&self, request: &Value) -> Result<AdmittedSubmission> {
        self.admit_submission_for(request, None)
            .map(|(admitted, _)| admitted)
    }

    fn admit_submission_for(
        &self,
        request: &Value,
        state: Option<&ConnectionState<'_>>,
    ) -> Result<(AdmittedSubmission, Option<u64>)> {
        self.prepare_submission(request, state)
            .inspect_err(|error| {
                self.telemetry.failed_for(
                    state.and_then(|state| state.telemetry.rig.as_deref()),
                    error,
                )
            })
    }

    fn prepare_submission(
        &self,
        request: &Value,
        state: Option<&ConnectionState<'_>>,
    ) -> Result<(AdmittedSubmission, Option<u64>)> {
        let params = request
            .get("params")
            .filter(|params| params.is_object())
            .ok_or(Error::Invalid("submit params"))?;
        let submission =
            Submission::deserialize(params).map_err(|_| Error::Invalid("submit params"))?;
        let Submission { job_id, nonce, .. } = submission;
        let (job_id, advertised_difficulty) = match state {
            Some(state) => {
                let advertised = state.advertised_job(job_id)?;
                (advertised.template_id, Some(advertised.difficulty))
            }
            None => (job_id, None),
        };
        let mut jobs = self
            .jobs
            .lock()
            .map_err(|_| Error::Invalid("job registry poisoned"))?;
        jobs.templates.expire(Instant::now());
        let template = jobs.templates.get(job_id).cloned().ok_or(Error::Expired)?;
        let proof = submission.proof(&template)?;
        jobs.active.retain(|_, job| job.strong_count() > 0);
        jobs.active.insert(job_id, Arc::downgrade(&template));
        Ok((
            AdmittedSubmission {
                template,
                nonce,
                proof,
            },
            advertised_difficulty,
        ))
    }
    #[cfg(test)]
    fn submit(&self, submission: AdmittedSubmission) -> Result<Value> {
        let reply = self.submit_for(submission, None, None)?;
        Ok(json!({
            "work_id": hex(&reply.submitted.work_id),
            "block": reply.block_found,
            "pool": reply.submitted.pool_accepted,
            "block_hash": hex(&reply.submitted.block_hash),
        }))
    }

    fn submit_for(
        &self,
        submission: AdmittedSubmission,
        rig: Option<&str>,
        advertised_difficulty: Option<u64>,
    ) -> Result<SubmitReply> {
        (|| {
            let template = &submission.template;
            let proof = VerifiedProof::new(template, submission.nonce, submission.proof)?;
            let (difficulty, pool, weight) =
                self.reporting_difficulty(template, advertised_difficulty)?;
            let pool_share = proof.meets_pool_target();
            let consensus_share = pool_share || proof.meets_native_target();
            let mut submitted = Submitted {
                work_id: proof.submitted.work_id,
                block_hash: proof.submitted.block_hash,
                native_accepted: false,
                pool_accepted: false,
            };
            let mut accepted_at = None;
            let mut block_found = false;
            if let Some(mut credit) = self.credits.reserve(submitted.work_id) {
                if !consensus_share
                    && (advertised_difficulty.is_none()
                        || proof.difficulty < difficulty.saturating_mul(weight))
                {
                    return Err(Error::Invalid("submitted difficulty"));
                }
                if consensus_share {
                    (submitted, block_found) =
                        self.solutions
                            .submit_verified(&self.native, &self.node, proof)?;
                    if !submitted.pool_accepted && !submitted.native_accepted {
                        return Err(Error::Invalid("native solution rejected"));
                    }
                }
                self.telemetry.accepted_for(
                    rig,
                    submitted.pool_accepted,
                    difficulty,
                    template.block.header.pow.proof.proof_size() as u64,
                    Instant::now,
                );
                credit.accepted = true;
                accepted_at = Some((difficulty, pool));
                if submitted.pool_accepted {
                    log::info!(
                        "pool share accepted from '{}' ({})",
                        rig.unwrap_or(UNNAMED_RIG),
                        hex(&submitted.work_id[..6]),
                    );
                } else if !consensus_share {
                    log::debug!(
                        "local Vardiff share accepted from '{}' (diff {difficulty})",
                        rig.unwrap_or(UNNAMED_RIG),
                    );
                }
            }
            Ok(SubmitReply {
                submitted,
                block_found,
                accepted_at,
            })
        })()
        .inspect_err(|error| self.telemetry.failed_for(rig, error))
    }
    #[cfg(test)]
    pub(crate) fn handle(&self, request: &Value) -> Result<Value> {
        match request_method(request)? {
            "login" => Ok(json!("ok")),
            "keepalive" => Ok(json!("ok")),
            "getjobtemplate" => {
                let (id, template, difficulty, _) =
                    self.usable_job(self.current_template()?, None)?;
                Ok(job_message(id, &template, difficulty))
            }
            "status" => {
                let (height, difficulty) = self.miner_status_work(None);
                let totals = self.telemetry.totals();
                Ok(
                    json!({"id":env!("CARGO_PKG_NAME"),"height":height,"difficulty":difficulty,
                    "accepted":totals.shares.accepted_pool.saturating_add(totals.shares.accepted_local),
                    "rejected":totals.shares.rejected,"stale":totals.shares.stale}),
                )
            }
            "submit" => self.submit(self.admit_submission(request)?),
            _ => Err(Error::Invalid("unknown Stratum method")),
        }
    }

    fn miner_status_work(&self, target: Option<u64>) -> (u64, u64) {
        self.current_template()
            .and_then(|current| self.usable_job(current, target))
            .map_or((0, 0), |(_, template, difficulty, _)| {
                (template.block.header.height, difficulty)
            })
    }
}
#[cfg(test)]
pub(crate) fn serve(
    listener: TcpListener,
    mining: Arc<Mining>,
    stop: Arc<AtomicBool>,
    max_connections: usize,
) -> Result<()> {
    grin_core::global::set_local_chain_type(mining.network);
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()?
        .block_on(async {
            let result =
                serve_async(listener, mining, crate::watch_test_stop(stop.clone()), max_connections)
                    .await;
            stop.store(true, Ordering::Release);
            result
        })
}

pub(crate) async fn serve_async(
    listener: TcpListener,
    mining: Arc<Mining>,
    mut stop: watch::Receiver<bool>,
    max_connections: usize,
) -> Result<()> {
    listener.set_nonblocking(true)?;
    let listener = tokio::net::TcpListener::from_std(listener)?;
    let mut workers = JoinSet::new();
    let mut result = async {
        while !*stop.borrow() {
            tokio::select! {
                changed = stop.changed() => {
                    if changed.is_err() {
                        break;
                    }
                },
                Some(worker) = workers.join_next(), if !workers.is_empty() => {
                    worker.map_err(|_| Error::Invalid("Stratum worker panicked"))?;
                },
                accepted = listener.accept() => match accepted {
                    Ok((stream, _)) => {
                        if workers.len() < max_connections {
                            let mining = mining.clone();
                            workers.spawn(async move {
                                let _ = connection(stream, &mining).await;
                            });
                        }
                    },
                    Err(error) if error.kind() == std::io::ErrorKind::Interrupted => {},
                    Err(error) => return Err(error.into()),
                },
            }
        }
        Ok(())
    }
    .await;
    workers.abort_all();
    while let Some(worker) = workers.join_next().await {
        if worker.is_err_and(|error| error.is_panic()) && result.is_ok() {
            result = Err(Error::Invalid("Stratum worker panicked"));
        }
    }
    result
}
async fn write_message(writer: &mut (impl AsyncWrite + Unpin), message: &Value) -> Result<()> {
    let mut bytes = serde_json::to_vec(message)?;
    bytes.push(b'\n');
    tokio::time::timeout(Duration::from_secs(5), writer.write_all(&bytes))
        .await
        .map_err(|_| std::io::Error::from(std::io::ErrorKind::TimedOut))??;
    Ok(())
}
fn job_message(id: u64, template: &Template, difficulty: u64) -> Value {
    json!({
        "height": template.block.header.height,
        "job_id": id,
        "difficulty": difficulty,
        "pre_pow": template.pre_pow(),
    })
}
#[cfg(test)]
async fn send_job(
    writer: &mut (impl AsyncWrite + Unpin),
    mining: &Mining,
    updates: &mut watch::Receiver<()>,
    last_job: &mut Option<u64>,
) -> Result<()> {
    updates.borrow_and_update();
    let current = mining.current_template()?;
    if current.as_ref().map(|job| job.id) == *last_job {
        return Ok(());
    }
    let Ok((id, template, difficulty, _)) = mining.usable_job(current, None) else {
        return Ok(());
    };
    let job = job_message(id, &template, difficulty);
    write_message(
        writer,
        &json!({"id":"Stratum","jsonrpc":"2.0","method":"job","params":job}),
    )
    .await?;
    *last_job = Some(id);
    Ok(())
}

async fn send_job_for(
    writer: &mut (impl AsyncWrite + Unpin),
    mining: &Mining,
    updates: &mut watch::Receiver<()>,
    state: &mut ConnectionState<'_>,
) -> Result<()> {
    updates.borrow_and_update();
    let current = mining.current_template()?;
    // Keep the session during the gap between a view change and publication
    // of a usable job. A submission already admitted keeps its own template.
    let Ok((template_id, template, difficulty, _)) =
        mining.usable_job(current, Some(state.vardiff.current))
    else {
        return Ok(());
    };
    let (id, changed) = state.advertise(template_id, difficulty)?;
    if !changed {
        return Ok(());
    }
    let job = job_message(id, &template, difficulty);
    write_message(
        writer,
        &json!({"id":"Stratum","jsonrpc":"2.0","method":"job","params":job}),
    )
    .await?;
    Ok(())
}

async fn connection(stream: TcpStream, mining: &Arc<Mining>) -> Result<()> {
    stream.set_nodelay(true)?;
    let (reader, writer) = stream.into_split();
    connection_io(BufReader::new(reader), writer, mining).await
}

async fn connection_io(
    mut reader: impl AsyncBufRead + Unpin,
    mut writer: impl AsyncWrite + Unpin,
    mining: &Arc<Mining>,
) -> Result<()> {
    let mut updates = mining.updates.subscribe();
    let mut state = ConnectionState::new(&mining.telemetry);
    let mut subscribed = false;
    let start = tokio::time::Instant::now();
    let mut request_deadline = start + INITIAL_REQUEST_TIMEOUT;
    let mut vardiff_tick =
        tokio::time::interval_at(start + VARDIFF_CHECK_INTERVAL, VARDIFF_CHECK_INTERVAL);
    vardiff_tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    loop {
        let read = read_line(&mut reader, request_deadline);
        tokio::pin!(read);
        let line = loop {
            if subscribed {
                send_job_for(&mut writer, mining, &mut updates, &mut state).await?;
            }
            tokio::select! {
                line = &mut read => break line?,
                _ = updates.changed(), if subscribed => {},
                _ = vardiff_tick.tick(), if subscribed => {
                    if let Ok((_, _, _, pool)) = mining.current_template()
                        .and_then(|current| mining.usable_job(current, Some(state.vardiff.current)))
                    {
                        state.adjust_vardiff(pool, |vardiff| {
                            vardiff.check_idle(pool, tokio::time::Instant::now())
                        });
                    }
                },
            }
        };
        let Some(line) = line else {
            return Ok(());
        };
        if line.is_empty() {
            return Ok(());
        }
        let request: Value = serde_json::from_slice(&line).unwrap_or(Value::Null);
        let id = request.get("id").filter(|id| valid_request_id(id)).cloned();
        let method = request_method(&request);
        let response_method = method.as_ref().ok().copied();
        if method.is_ok() {
            request_deadline = tokio::time::Instant::now() + CONNECTION_IDLE_TIMEOUT;
            if matches!(method, Ok("getjobtemplate" | "submit")) && state.telemetry.rig.is_none() {
                state.attach(UNNAMED_RIG.to_owned(), Instant::now());
            }
        }
        let result = match method {
            Err(error) => Err(error),
            Ok("login") => {
                state.attach(
                    sanitize_worker_name(&request).unwrap_or_else(|| UNNAMED_RIG.to_owned()),
                    Instant::now(),
                );
                Ok(json!("ok"))
            }
            Ok("getjobtemplate") => mining
                .current_template()
                .and_then(|current| mining.usable_job(current, Some(state.vardiff.current)))
                .and_then(|(template_id, template, difficulty, _)| {
                    let (id, _) = state.advertise(template_id, difficulty)?;
                    Ok(job_message(id, &template, difficulty))
                }),
            Ok("status") => {
                let (height, difficulty) = mining.miner_status_work(Some(state.vardiff.current));
                Ok(
                    json!({"id":state.telemetry.id.to_string(),"height":height,"difficulty":difficulty,
                    "accepted":state.accepted,"rejected":state.rejected,"stale":state.stale}),
                )
            }
            Ok("submit") => match mining.admit_submission_for(&request, Some(&state)) {
                Ok((admitted, advertised_diff)) => {
                    let rig = state.telemetry.rig.clone();
                    let service = mining.clone();
                    let mut submission = tokio::task::spawn_blocking(move || {
                        grin_core::global::set_local_chain_type(service.network);
                        service.submit_for(admitted, rig.as_deref(), advertised_diff)
                    });
                    let mut delivery = Ok(());
                    let result = loop {
                        tokio::select! {
                            result = &mut submission => break result,
                            _ = updates.changed(), if subscribed && delivery.is_ok() => {
                                // Keep the connection slot until its submission finishes,
                                // even if this socket can no longer receive a job.
                                delivery = send_job_for(&mut writer, mining, &mut updates, &mut state).await;
                            },
                        }
                    }
                    .unwrap_or_else(|error| std::panic::resume_unwind(error.into_panic()));
                    delivery?;
                    result.map(|reply| {
                        if let Some((used_diff, pool_diff)) = reply.accepted_at {
                            state.accepted = state.accepted.saturating_add(1);
                            state.adjust_vardiff(pool_diff, |vardiff| {
                                vardiff.record_accepted(
                                    used_diff,
                                    pool_diff,
                                    tokio::time::Instant::now(),
                                )
                            });
                        }
                        if reply.block_found {
                            json!(format!("blockfound - {}", hex(&reply.submitted.block_hash)))
                        } else {
                            json!("ok")
                        }
                    })
                }
                Err(error) => Err(error),
            },
            Ok("keepalive") => Ok(json!("ok")),
            Ok(_) => Err(Error::Invalid("unknown Stratum method")),
        };
        let response = match result {
            Ok(result) => {
                json!({"jsonrpc":"2.0","id":id,"method":response_method,"result":result,"error":null})
            }
            Err(error) => {
                if response_method == Some("submit") {
                    if matches!(error, Error::Expired) {
                        state.stale = state.stale.saturating_add(1);
                    } else {
                        state.rejected = state.rejected.saturating_add(1);
                    }
                }
                json!({"jsonrpc":"2.0","id":id,"method":response_method,"result":null,"error":rpc_error(&error)})
            }
        };
        write_message(&mut writer, &response).await?;
        // Reply first even when getjobtemplate arrives before work is ready.
        if matches!(response_method, Some("login" | "getjobtemplate")) {
            subscribed = true;
        }
    }
}

async fn read_line(
    reader: &mut (impl AsyncBufRead + Unpin),
    deadline: tokio::time::Instant,
) -> Result<Option<Vec<u8>>> {
    let mut line = Vec::new();
    loop {
        if tokio::time::Instant::now() >= deadline {
            break;
        }
        match tokio::time::timeout_at(deadline, reader.fill_buf()).await {
            Ok(Ok([])) => return Ok(None),
            Ok(Ok(bytes)) => {
                let take = bytes
                    .iter()
                    .position(|byte| *byte == b'\n')
                    .map_or(bytes.len(), |position| position + 1);
                if line.len() + take > LINE {
                    return Err(Error::Capacity("Stratum line"));
                }
                let done = bytes[take - 1] == b'\n';
                line.extend_from_slice(&bytes[..take]);
                reader.consume(take);
                if done {
                    return Ok(Some(line));
                }
            }
            Err(_) => break,
            Ok(Err(error)) => return Err(error.into()),
        }
    }
    if line.is_empty() {
        Ok(Some(line))
    } else {
        Err(Error::Capacity("partial Stratum line"))
    }
}

#[cfg(test)]
#[path = "mod_tests.rs"]
mod tests;
