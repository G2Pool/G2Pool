use crate::{
    codec::{Id, Parent},
    mining::{submission::VerifiedProof, Submitted, Template},
    node::Node,
    objects::{hex, Key},
    status::runtime::{StratumSnapshot, WorkerSnapshot},
    Error, Result,
};
use grin_core::{global::ChainTypes, pow::Proof};
use serde::Deserialize;
use serde_json::{json, Map, Value};
use std::{
    collections::{BTreeMap, BTreeSet, HashSet, VecDeque},
    io,
    net::TcpListener,
    sync::{Arc, Mutex},
    time::Duration,
};
use tokio::{
    io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader},
    net::{
        tcp::{OwnedReadHalf, OwnedWriteHalf},
        TcpStream,
    },
    sync::watch,
    task::JoinSet,
    time::Instant,
};
const LINE: usize = 16 * 1024;
const INITIAL_REQUEST_TIMEOUT: Duration = Duration::from_secs(5);
const CONNECTION_IDLE_TIMEOUT: Duration = Duration::from_secs(15 * 60);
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
pub(crate) const JOB_RETENTION: Duration = Duration::from_secs(120);
const MAX_JOBS: usize = 64;
const CONNECTION_JOB_HISTORY: usize = 64;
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
    let buckets = window_secs / BUCKET_SECS;
    let graphs = work
        .iter()
        .filter(|bucket| now_bucket.saturating_sub(bucket.index) < buckets)
        .map(|bucket| bucket.graphs as f64)
        .sum::<f64>();
    if graphs == 0.0 {
        return 0.0;
    }
    let oldest = now_bucket.saturating_sub(buckets - 1);
    let span = elapsed.as_secs_f64() - (oldest * BUCKET_SECS) as f64;
    graphs / span.max(BUCKET_SECS as f64)
}

struct ShareTotals {
    accepted_pool: u64,
    accepted_local: u64,
    blocks_found: u64,
    rejected: u64,
    stale: u64,
    work: [WorkBucket; GPS_BUCKETS],
}

impl Default for ShareTotals {
    fn default() -> Self {
        Self {
            accepted_pool: 0,
            accepted_local: 0,
            blocks_found: 0,
            rejected: 0,
            stale: 0,
            work: [WorkBucket::default(); GPS_BUCKETS],
        }
    }
}

impl ShareTotals {
    fn accept(
        &mut self,
        pool_share: bool,
        consensus_share: bool,
        block_found: bool,
        elapsed_secs: u64,
        difficulty: u64,
        proof_size: u64,
    ) {
        if pool_share {
            self.accepted_pool = self.accepted_pool.saturating_add(1);
        } else if !consensus_share {
            self.accepted_local = self.accepted_local.saturating_add(1);
        }
        if block_found {
            self.blocks_found = self.blocks_found.saturating_add(1);
        }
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
            shares: ShareTotals::default(),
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
            blocks_found: self.shares.blocks_found,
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

#[derive(Default)]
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
        let cap = if name == UNNAMED_RIG || self.rigs.contains_key(UNNAMED_RIG) {
            MAX_TRACKED_RIGS
        } else {
            MAX_TRACKED_RIGS - 1
        };
        if self.rigs.len() < cap {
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
            totals: Mutex::default(),
        }
    }

    fn totals(&self) -> std::sync::MutexGuard<'_, StratumTotals> {
        self.totals
            .lock()
            .unwrap_or_else(|error| error.into_inner())
    }

    fn accepted_for(
        &self,
        rig: Option<&str>,
        pool_share: bool,
        consensus_share: bool,
        block_found: bool,
        reporting_difficulty: u64,
        proof_size: u64,
    ) {
        let mut totals = self.totals();
        let now = Instant::now();
        totals.shares.accept(
            pool_share,
            consensus_share,
            block_found,
            now.duration_since(self.started).as_secs(),
            reporting_difficulty,
            proof_size,
        );
        if let Some(rig) = rig.and_then(|name| totals.rigs.get_mut(name)) {
            rig.shares.accept(
                pool_share,
                consensus_share,
                block_found,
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
        self.snapshot_at(Instant::now())
    }

    fn snapshot_at(&self, now: Instant) -> StratumSnapshot {
        let mut totals = self.totals();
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
            blocks_found: totals.shares.blocks_found,
            rejected_shares: totals.shares.rejected,
            stale_shares: totals.shares.stale,
            estimated_gps_5m: estimated_gps(&totals.shares.work, now, self.started, GPS_5M),
            estimated_gps_15m: estimated_gps(&totals.shares.work, now, self.started, GPS_15M),
            workers,
        }
    }
}

struct Vardiff {
    current: u64,
    window_start: Instant,
    last_share: Instant,
    window_shares: u32,
    window_work: u128,
}

impl Vardiff {
    fn new(now: Instant) -> Self {
        Self {
            current: 1,
            window_start: now,
            last_share: now,
            window_shares: 0,
            window_work: 0,
        }
    }

    #[cfg(test)]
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
        now: Instant,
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

    fn check_idle(&mut self, pool_miner_diff: u64, now: Instant) -> bool {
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

pub(crate) struct ConnectionState<'a> {
    telemetry: &'a Telemetry,
    id: u64,
    rig: Option<String>,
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
    pub(super) fn new(telemetry: &'a Telemetry) -> Self {
        let mut totals = telemetry.totals();
        let id = totals.next_connection_id;
        totals.next_connection_id += 1;
        totals.connections += 1;
        Self {
            telemetry,
            id,
            rig: None,
            vardiff: Vardiff::new(Instant::now()),
            advertised: VecDeque::new(),
            accepted: 0,
            rejected: 0,
            stale: 0,
        }
    }

    fn attach(&mut self, name: String, now: Instant) {
        let mut totals = self.telemetry.totals();
        totals.prune(now);
        if self.rig.as_ref() == Some(&name) {
            return;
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
        let changed = self.rig.as_ref() != Some(&name);
        if changed && rig.connections == 1 {
            log::info!("Stratum rig '{name}' connected");
        }
        self.rig = Some(name);
        if changed {
            self.vardiff = Vardiff::new(now);
            if let Some(job) = self.advertised.back() {
                rig.reporting_difficulty = Some(job.difficulty);
            }
        }
    }

    fn set_difficulty(&self, difficulty: u64) {
        let mut totals = self.telemetry.totals();
        if let Some(rig) = self.rig.as_ref().and_then(|name| totals.rigs.get_mut(name)) {
            rig.reporting_difficulty = Some(difficulty);
        }
    }

    pub(super) fn advertise(&mut self, template_id: u64, difficulty: u64) -> Result<(u64, bool)> {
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
        self.set_difficulty(difficulty);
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

impl Drop for ConnectionState<'_> {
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

fn sanitize_worker_name(raw: &str) -> Option<String> {
    let cleaned: String = raw
        .chars()
        .filter(|ch| ch.is_ascii_graphic() || *ch == ' ')
        .take(MAX_WORKER_NAME_LEN)
        .collect();
    let trimmed = cleaned.trim();
    (!trimmed.is_empty()).then(|| trimmed.to_owned())
}

fn request_call(request: &Map<String, Value>) -> Result<(&str, Option<String>)> {
    let invalid = || Error::Invalid("Stratum request");
    if request
        .get("id")
        .is_some_and(|id| !id.is_null() && !id.is_number() && !id.is_string())
        || request
            .get("jsonrpc")
            .is_some_and(|version| version != "2.0")
    {
        return Err(invalid());
    }
    let method = request
        .get("method")
        .and_then(Value::as_str)
        .ok_or_else(invalid)?;
    let Some(params) = request.get("params").filter(|params| !params.is_null()) else {
        return Ok((method, None));
    };
    match method {
        "login" => {
            let params = params.as_object().ok_or_else(invalid)?;
            for field in ["login", "pass", "agent"] {
                if params
                    .get(field)
                    .is_some_and(|value| !value.is_null() && !value.is_string())
                {
                    return Err(invalid());
                }
            }
            Ok((
                method,
                params
                    .get("login")
                    .and_then(Value::as_str)
                    .and_then(sanitize_worker_name),
            ))
        }
        "submit" | "getjobtemplate" | "status" | "keepalive" => Ok((method, None)),
        _ if params.is_object() || params.is_array() => Ok((method, None)),
        _ => Err(invalid()),
    }
}

fn rpc_error(error: &Error) -> Value {
    let (code, message) = match error {
        Error::Invalid("submitted difficulty") => (-32501, "Share rejected due to low difficulty"),
        Error::Invalid(
            "submitted cycle"
            | "duplicate share"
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
        Parent::Root => None,
    }
}

#[derive(Deserialize)]
pub(crate) struct Submission {
    pub(crate) height: u64,
    pub(crate) job_id: u64,
    pub(crate) nonce: u64,
    pub(crate) edge_bits: u8,
    pub(crate) pow: Vec<u64>,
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
pub(crate) struct AdmittedSubmission {
    template: Arc<Template>,
    seen: Arc<Mutex<HashSet<Id>>>,
    nonce: u64,
    proof: Proof,
}

pub(crate) struct SubmitReply {
    pub(crate) submitted: Submitted,
    pub(crate) block_found: bool,
    accepted_at: (u64, u64),
}

fn miner_difficulty(assigned: u64, native: u64, weight: u64) -> Result<u64> {
    if weight == 0 || assigned < weight || native == 0 {
        return Err(Error::Invalid("miner difficulty scale"));
    }
    // Miners filter unscaled proofs before sending them. Preserve every native
    // winner even when share retargeting requires more work for pool credit.
    Ok((assigned.min(native) / weight).max(1))
}
struct JobLease {
    id: u64,
    expires: Instant,
    template: Arc<Template>,
    seen: Arc<Mutex<HashSet<Id>>>,
}

struct Jobs {
    next: u64,
    current: Option<(u64, Instant)>,
    active: Vec<std::sync::Weak<Template>>,
    templates: VecDeque<JobLease>,
}

impl Jobs {
    fn expire(&mut self, now: Instant) {
        while self.templates.front().is_some_and(|job| job.expires <= now) {
            self.templates.pop_front();
        }
    }

    fn lease(&self, id: u64) -> Option<&JobLease> {
        let index = id.checked_sub(self.templates.front()?.id)?;
        self.templates.get(usize::try_from(index).ok()?)
    }

    fn template(&self, id: u64) -> Option<&Arc<Template>> {
        self.lease(id).map(|job| &job.template)
    }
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
    node: Arc<Mutex<Node>>,
    jobs: Mutex<Jobs>,
    updates: watch::Sender<()>,
    telemetry: Telemetry,
    pub(crate) store: crate::storage::Store,
}
impl Mining {
    pub fn new(
        node: Arc<Mutex<Node>>,
        native_connected_peers: impl Fn() -> usize + Send + Sync + 'static,
    ) -> Result<Self> {
        let guard = node
            .lock()
            .map_err(|_| Error::Invalid("node sequencer poisoned"))?;
        let native = guard.chain.clone();
        let native_sync = guard.native_sync.clone();
        let network = guard.profile.network;
        let published = guard.published.clone();
        let store = guard.store.clone();
        drop(guard);
        Ok(Self {
            native,
            native_sync,
            native_connected_peers: Box::new(native_connected_peers),
            network,
            published,
            store,
            node,
            jobs: Mutex::new(Jobs {
                next: 0,
                current: None,
                active: Default::default(),
                templates: VecDeque::new(),
            }),
            updates: watch::channel(()).0,
            telemetry: Telemetry::new(Instant::now()),
        })
    }

    pub(crate) fn telemetry(&self) -> &Telemetry {
        &self.telemetry
    }

    pub(crate) fn notify_updates(&self) {
        self.updates.send_replace(());
    }

    fn pool_miner_difficulty(&self, template: &Template) -> Result<(u64, u64)> {
        let header = &template.block.header;
        let weight = grin_core::consensus::graph_weight(header.height, header.pow.edge_bits());
        let pool = miner_difficulty(template.job.difficulty, template.native_target, weight)?;
        Ok((pool, weight))
    }

    fn reporting_difficulty(&self, template: &Template, target: u64) -> Result<(u64, u64, u64)> {
        let (pool, weight) = self.pool_miner_difficulty(template)?;
        let difficulty = target.clamp(1, pool);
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
        let expires = published_at + JOB_RETENTION;
        jobs.expire(published_at);
        if jobs.templates.len() == MAX_JOBS {
            jobs.templates.pop_front();
        }
        jobs.templates.push_back(JobLease {
            id,
            expires,
            template: Arc::new(template),
            seen: Arc::new(Mutex::new(HashSet::new())),
        });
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
        jobs.expire(Instant::now());
        Ok(jobs.current.map(|(id, published_at)| CurrentTemplate {
            id,
            published_at,
            template: jobs.template(id).cloned(),
        }))
    }
    pub(crate) fn native_mining_head(&self) -> Result<grin_chain::Tip> {
        if self.native_sync.is_syncing() {
            return Err(Error::NativeUnavailable(
                "Grin node is synchronizing".into(),
            ));
        }
        let connected = (self.native_connected_peers)();
        if matches!(self.network, ChainTypes::Mainnet | ChainTypes::Testnet) && connected == 0 {
            return Err(Error::NativeUnavailable(
                "Grin node has no connected peers".into(),
            ));
        }
        let unavailable = |error: grin_chain::Error| Error::NativeUnavailable(error.to_string());
        self.native.head().map_err(unavailable)
    }
    fn usable_job(
        &self,
        current: Option<CurrentTemplate>,
        target: u64,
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
    pub(crate) fn current_work_on(
        &self,
        head: &grin_chain::Tip,
        snapshot: &crate::node::Published,
    ) -> Result<Arc<Template>> {
        let current = self
            .current_template()?
            .ok_or(Error::Capacity("no prepared mining job"))?;
        let template = current
            .template
            .ok_or(Error::Capacity("current mining job expired"))?;
        if !snapshot.selects(&template.revision)
            || head.height != template.job.anchor.height
            || crate::native::hash_bytes(head.last_block_h) != template.job.anchor.hash
        {
            return Err(Error::View);
        }
        Ok(template)
    }

    pub(crate) fn status(&self) -> crate::status::runtime::MiningSnapshot {
        let current = self.current_template();
        let age = current
            .as_ref()
            .ok()
            .and_then(Option::as_ref)
            .map(|job| job.published_at.elapsed().as_secs());
        match current.and_then(|current| self.usable_job(current, u64::MAX)) {
            Ok((id, template, difficulty, _)) => crate::status::runtime::MiningSnapshot::Ready {
                last_publication_age_seconds: age,
                job_id: id,
                height: template.block.header.height,
                difficulty,
                pool_difficulty: template.job.difficulty,
                native_parent: hex(&template.job.anchor.hash),
                pool_parent: pool_parent(&template),
            },
            Err(error) => crate::status::runtime::MiningSnapshot::Waiting {
                last_publication_age_seconds: age,
                reason: error.to_string(),
            },
        }
    }

    pub(crate) fn job_roots(&self) -> Result<BTreeSet<Key>> {
        let mut jobs = self
            .jobs
            .lock()
            .map_err(|_| Error::Invalid("job registry poisoned"))?;
        jobs.expire(Instant::now());
        jobs.active.retain(|job| job.strong_count() > 0);
        // Include active submissions whose advertised lease has already expired.
        let mut roots: BTreeSet<_> = jobs
            .templates
            .iter()
            .flat_map(|job| job.template.dependencies.iter().copied())
            .collect();
        for job in jobs.active.iter().filter_map(std::sync::Weak::upgrade) {
            roots.extend(job.dependencies.iter().copied());
        }
        Ok(roots)
    }
    pub(crate) fn admit_submission_for(
        &self,
        submission: Result<Submission>,
        state: &ConnectionState<'_>,
    ) -> Result<(AdmittedSubmission, u64)> {
        submission
            .and_then(|submission| self.prepare_submission(submission, state))
            .inspect_err(|error| self.telemetry.failed_for(state.rig.as_deref(), error))
    }

    fn prepare_submission(
        &self,
        submission: Submission,
        state: &ConnectionState<'_>,
    ) -> Result<(AdmittedSubmission, u64)> {
        let Submission { job_id, nonce, .. } = submission;
        let advertised = state.advertised_job(job_id)?;
        let mut jobs = self
            .jobs
            .lock()
            .map_err(|_| Error::Invalid("job registry poisoned"))?;
        jobs.expire(Instant::now());
        let lease = jobs.lease(advertised.template_id).ok_or(Error::Expired)?;
        let template = lease.template.clone();
        let seen = lease.seen.clone();
        let proof = submission.proof(&template)?;
        jobs.active.retain(|job| job.strong_count() > 0);
        let weak = Arc::downgrade(&template);
        if !jobs.active.iter().any(|existing| existing.ptr_eq(&weak)) {
            jobs.active.push(weak);
        }
        Ok((
            AdmittedSubmission {
                template,
                seen,
                nonce,
                proof,
            },
            advertised.difficulty,
        ))
    }
    pub(crate) fn submit_for(
        &self,
        submission: AdmittedSubmission,
        rig: Option<&str>,
        advertised_difficulty: u64,
    ) -> Result<SubmitReply> {
        (|| {
            let template = &submission.template;
            let (header, work_id) =
                VerifiedProof::candidate(template, submission.nonce, submission.proof)?;
            if submission
                .seen
                .lock()
                .unwrap_or_else(|error| error.into_inner())
                .contains(&work_id)
            {
                return Err(Error::Invalid("duplicate share"));
            }
            let proof = VerifiedProof::verify(template, header, work_id)?;
            let (difficulty, pool, weight) =
                self.reporting_difficulty(template, advertised_difficulty)?;
            let pool_share = proof.meets_pool_target();
            let consensus_share = pool_share || proof.meets_native_target();
            if !consensus_share && proof.difficulty < difficulty.saturating_mul(weight) {
                return Err(Error::Invalid("submitted difficulty"));
            }
            if !submission
                .seen
                .lock()
                .unwrap_or_else(|error| error.into_inner())
                .insert(work_id)
            {
                return Err(Error::Invalid("duplicate share"));
            }
            let mut submitted = Submitted {
                work_id: proof.submitted.work_id,
                block_hash: proof.submitted.block_hash,
                native_accepted: false,
                pool_accepted: false,
            };
            let mut block_found = false;
            if consensus_share {
                let result = self
                    .store
                    .submit_verified(&self.native, &self.node, proof)
                    .and_then(|(submitted, block_found)| {
                        if submitted.pool_accepted || submitted.native_accepted {
                            Ok((submitted, block_found))
                        } else {
                            Err(Error::Invalid("native solution rejected"))
                        }
                    });
                (submitted, block_found) = result.inspect_err(|error| {
                    if !matches!(error, Error::Invalid("native solution rejected")) {
                        submission
                            .seen
                            .lock()
                            .unwrap_or_else(|error| error.into_inner())
                            .remove(&work_id);
                    }
                })?;
            }
            self.telemetry.accepted_for(
                rig,
                submitted.pool_accepted,
                consensus_share,
                block_found,
                difficulty,
                template.block.header.pow.proof.proof_size() as u64,
            );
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
            Ok(SubmitReply {
                submitted,
                block_found,
                accepted_at: (difficulty, pool),
            })
        })()
        .inspect_err(|error| self.telemetry.failed_for(rig, error))
    }
    fn miner_status_work(&self, target: u64) -> (u64, u64) {
        self.current_template()
            .and_then(|current| self.usable_job(current, target))
            .map_or((0, 0), |(_, template, difficulty, _)| {
                (template.block.header.height, difficulty)
            })
    }
}
pub(crate) async fn serve_async(
    listener: TcpListener,
    mining: Arc<Mining>,
    mut stop: watch::Receiver<bool>,
) -> Result<()> {
    const MAX_CONNECTIONS: usize = 128;

    listener.set_nonblocking(true)?;
    let listener = tokio::net::TcpListener::from_std(listener)?;
    let (shutdown, _) = watch::channel(false);
    let mut workers = JoinSet::new();
    let mut result = async {
        while !*stop.borrow() {
            tokio::select! {
                biased;
                changed = stop.changed() => {
                    if changed.is_err() || *stop.borrow_and_update() {
                        break;
                    }
                },
                Some(worker) = workers.join_next(), if !workers.is_empty() => {
                    worker.map_err(|_| Error::Invalid("Stratum worker panicked"))?;
                },
                accepted = listener.accept() => match accepted {
                    Ok((stream, _)) if workers.len() < MAX_CONNECTIONS => {
                        let mining = mining.clone();
                        let stop = shutdown.subscribe();
                        workers.spawn(async move {
                            let _ = connection(stream, &mining, stop).await;
                        });
                    },
                    Ok(_) => {},
                    Err(error) if matches!(
                        error.kind(),
                        io::ErrorKind::Interrupted | io::ErrorKind::ConnectionAborted | io::ErrorKind::ConnectionReset
                    ) => {},
                    Err(error) => {
                        log::warn!("Stratum accept failed: {error}");
                        tokio::select! {
                            changed = stop.changed() => {
                                if changed.is_err() || *stop.borrow_and_update() {
                                    break;
                                }
                            }
                            _ = tokio::time::sleep(Duration::from_millis(50)) => {}
                        }
                    },
                },
            }
        }
        Ok(())
    }
    .await;
    drop(listener);
    // Stop reading new work, then wait for sessions to finish admitted submissions.
    shutdown.send_replace(true);
    while let Some(worker) = workers.join_next().await {
        if worker.is_err_and(|error| error.is_panic()) && result.is_ok() {
            result = Err(Error::Invalid("Stratum worker panicked"));
        }
    }
    result
}
async fn write_message(writer: &mut OwnedWriteHalf, message: &Value) -> Result<()> {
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
async fn send_job_for(
    writer: &mut OwnedWriteHalf,
    mining: &Mining,
    updates: &mut watch::Receiver<()>,
    state: &mut ConnectionState<'_>,
) -> Result<()> {
    updates.borrow_and_update();
    let current = mining.current_template()?;
    // Keep the session during the gap between a view change and publication
    // of a usable job. A submission already admitted keeps its own template.
    let Ok((template_id, template, difficulty, _)) =
        mining.usable_job(current, state.vardiff.current)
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

async fn connection(
    stream: TcpStream,
    mining: &Arc<Mining>,
    mut stop: watch::Receiver<bool>,
) -> Result<()> {
    stream.set_nodelay(true)?;
    let (reader, mut writer) = stream.into_split();
    let mut reader = BufReader::new(reader);
    let mut updates = mining.updates.subscribe();
    let mut state = ConnectionState::new(&mining.telemetry);
    let mut subscribed = false;
    let start = Instant::now();
    let mut request_deadline = start + INITIAL_REQUEST_TIMEOUT;
    let mut vardiff_tick =
        tokio::time::interval_at(start + VARDIFF_CHECK_INTERVAL, VARDIFF_CHECK_INTERVAL);
    vardiff_tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    while !*stop.borrow() {
        let read = read_line(&mut reader, request_deadline);
        tokio::pin!(read);
        let line = loop {
            if subscribed {
                send_job_for(&mut writer, mining, &mut updates, &mut state).await?;
            }
            tokio::select! {
                biased;
                _ = stop.changed() => return Ok(()),
                line = &mut read => break line?,
                _ = updates.changed(), if subscribed => {},
                _ = vardiff_tick.tick(), if subscribed && (state.vardiff.current > 1 || state.advertised.is_empty()) => {
                    if state.vardiff.current > 1 {
                        if let Ok((_, _, _, pool)) = mining.current_template()
                            .and_then(|current| mining.usable_job(current, state.vardiff.current))
                        {
                            state.vardiff.check_idle(pool, Instant::now());
                        }
                    }
                },
            }
        };
        let Some(line) = line else {
            return Ok(());
        };
        let request = serde_json::from_slice::<Value>(&line).ok();
        let request = request.as_ref().and_then(Value::as_object);
        let id = request
            .and_then(|request| request.get("id"))
            .filter(|id| id.is_number() || id.is_string());
        let call = request
            .ok_or(Error::Invalid("Stratum request"))
            .and_then(request_call);
        let response_method = call.as_ref().ok().map(|(method, _)| *method);
        if matches!(response_method, Some("getjobtemplate" | "submit")) && state.rig.is_none() {
            state.attach(UNNAMED_RIG.to_owned(), Instant::now());
        }
        let result = match call {
            Err(error) => Err(error),
            Ok(("login", name)) => {
                state.attach(
                    name.unwrap_or_else(|| UNNAMED_RIG.to_owned()),
                    Instant::now(),
                );
                Ok(json!("ok"))
            }
            Ok(("getjobtemplate", _)) => mining
                .current_template()
                .and_then(|current| mining.usable_job(current, state.vardiff.current))
                .and_then(|(template_id, template, difficulty, _)| {
                    let (id, _) = state.advertise(template_id, difficulty)?;
                    Ok(job_message(id, &template, difficulty))
                }),
            Ok(("status", _)) => {
                let (height, difficulty) = mining.miner_status_work(state.vardiff.current);
                Ok(
                    json!({"id":state.id.to_string(),"height":height,"difficulty":difficulty,
                    "accepted":state.accepted,"rejected":state.rejected,"stale":state.stale}),
                )
            }
            Ok(("submit", _)) => match mining.admit_submission_for(
                request
                    .and_then(|request| request.get("params"))
                    .filter(|params| params.is_object())
                    .and_then(|params| serde_json::from_value(params.clone()).ok())
                    .ok_or(Error::Invalid("submit params")),
                &state,
            ) {
                Ok((admitted, advertised_diff)) => {
                    let rig = state.rig.clone();
                    let service = mining.clone();
                    let mut submission = tokio::task::spawn_blocking(move || {
                        grin_core::global::set_local_chain_type(service.network);
                        service.submit_for(admitted, rig.as_deref(), advertised_diff)
                    });
                    let mut delivery = Ok(());
                    let result = loop {
                        tokio::select! {
                            biased;
                            _ = stop.changed() => {
                                let _ = submission.await
                                    .unwrap_or_else(|error| std::panic::resume_unwind(error.into_panic()));
                                return Ok(());
                            },
                            result = &mut submission => break result,
                            _ = updates.changed(), if subscribed && delivery.is_ok() => {
                                // Finish the submission even if the socket can no longer receive a job.
                                delivery = send_job_for(&mut writer, mining, &mut updates, &mut state).await;
                            },
                        }
                    }
                    .unwrap_or_else(|error| std::panic::resume_unwind(error.into_panic()));
                    delivery?;
                    result.map(|reply| {
                        let (used_diff, pool_diff) = reply.accepted_at;
                        state.accepted = state.accepted.saturating_add(1);
                        state
                            .vardiff
                            .record_accepted(used_diff, pool_diff, Instant::now());
                        if reply.block_found {
                            json!(format!("blockfound - {}", hex(&reply.submitted.block_hash)))
                        } else {
                            json!("ok")
                        }
                    })
                }
                Err(error) => Err(error),
            },
            Ok(("keepalive", _)) => Ok(json!("ok")),
            Ok(_) => Err(Error::Invalid("unknown Stratum method")),
        };
        if match response_method {
            Some("login" | "getjobtemplate" | "status" | "keepalive") => true,
            Some("submit") => result.is_ok() || matches!(result, Err(Error::Expired)),
            _ => false,
        } {
            request_deadline = Instant::now() + CONNECTION_IDLE_TIMEOUT;
        }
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
    Ok(())
}

async fn read_line(
    reader: &mut BufReader<OwnedReadHalf>,
    deadline: Instant,
) -> Result<Option<Vec<u8>>> {
    let mut line = Vec::new();
    let mut limited = reader.take(LINE as u64);
    tokio::time::timeout_at(deadline, limited.read_until(b'\n', &mut line))
        .await
        .map_err(|_| std::io::Error::from(std::io::ErrorKind::TimedOut))??;
    if line.last() == Some(&b'\n') {
        return Ok(Some(line));
    }
    if line.len() == LINE {
        return Err(Error::Capacity("Stratum line"));
    }
    Ok(None)
}

#[cfg(test)]
#[path = "mod_tests.rs"]
mod tests;
