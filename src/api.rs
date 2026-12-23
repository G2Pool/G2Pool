//! Opt-in read-only HTTP JSON endpoints for the pool node.

use crate::{
    codec::{decode, hash, Anchor, Core, Id, Job, Parent, Point, RewardAppend},
    consensus::{CouponVerdict, EvalState, PayoutRecord, Validator},
    limits::Limits,
    native::{self, Profile, View},
    node::Node,
    objects::{hex, unhex, Key, Kind, Source},
    status::{payout::Row, runtime::Status},
    storage::Snapshot,
    Error, Result,
};
use grin_chain::Chain;
use grin_core::{
    consensus::{graph_weight, BLOCK_TIME_SEC},
    core::{hash::Hashed, BlockHeader},
    global::{self, ChainTypes},
};
use serde::Serialize;
use std::{
    cmp::Reverse,
    collections::{BTreeMap, BTreeSet},
    fmt::Write as _,
    io, str,
    sync::{atomic::AtomicBool, Arc, Mutex},
    time::Duration,
};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::TcpStream,
    sync::{watch, Mutex as AsyncMutex, Semaphore},
    time::{timeout, Instant},
};

const MAX_REQUEST_HEAD: usize = 8 * 1024;
const MAX_CONNECTIONS: usize = 64;
const MAX_COLD_LOOKUPS: usize = 4;
const MAX_HEADER_SPAN: u64 = 2_000;
const READ_TIMEOUT: Duration = Duration::from_secs(5);
const WRITE_TIMEOUT: Duration = Duration::from_secs(10);
const CACHE_TTL: Duration = Duration::from_secs(2);

type JsonBody = Arc<(Vec<u8>, Option<String>)>;
type HotBodies = BTreeMap<&'static str, JsonBody>;
type HttpResult<T> = std::result::Result<T, (&'static str, &'static [u8])>;

fn cached_body(value: impl Serialize) -> Result<JsonBody> {
    let bytes = serde_json::to_vec(&value)?;
    let etag = format!("\"{}\"", hex(&hash("API_ETAG", &bytes)));
    Ok(Arc::new((bytes, Some(etag))))
}

fn parse_request(head: &[u8]) -> Option<(&str, &str, Vec<&str>)> {
    let head = str::from_utf8(head).ok()?.strip_suffix("\r\n\r\n")?;
    let mut lines = head.split("\r\n");
    let mut parts = lines.next()?.split(' ');
    let method = parts.next()?;
    let target = parts.next()?;
    let require_host = match parts.next()? {
        "HTTP/1.1" => true,
        "HTTP/1.0" => false,
        _ => return None,
    };
    if method.is_empty()
        || parts.next().is_some()
        || !target.starts_with('/')
        || target.contains('#')
    {
        return None;
    }
    let mut if_none_match = Vec::new();
    let mut host_seen = false;
    for line in lines {
        let (name, value) = line.split_once(':')?;
        if name.is_empty() || name.contains(char::is_whitespace) {
            return None;
        }
        if name.eq_ignore_ascii_case("if-none-match") {
            if_none_match.push(value.trim());
        } else if name.eq_ignore_ascii_case("host") {
            if host_seen || value.trim().is_empty() {
                return None;
            }
            host_seen = true;
        }
    }
    (!require_host || host_seen).then_some((method, target, if_none_match))
}

fn etag_matches(if_none_match: &[&str], etag: &str) -> bool {
    let target = etag.strip_prefix("W/").unwrap_or(etag);
    if_none_match.iter().any(|header| {
        let trimmed = header.trim();
        if trimmed == "*" {
            return true;
        }
        trimmed.split(',').any(|candidate| {
            let candidate = candidate.trim();
            candidate.strip_prefix("W/").unwrap_or(candidate) == target
        })
    })
}

async fn read_head(stream: &mut TcpStream) -> io::Result<Vec<u8>> {
    let mut head = Vec::new();
    let mut chunk = [0u8; 1024];
    while head.len() < MAX_REQUEST_HEAD {
        let limit = chunk.len().min(MAX_REQUEST_HEAD - head.len());
        let count = stream.read(&mut chunk[..limit]).await?;
        if count == 0 {
            break;
        }
        let lookback = head.len().saturating_sub(3);
        head.extend_from_slice(&chunk[..count]);
        if let Some(end) = head[lookback..]
            .windows(4)
            .position(|window| window == b"\r\n\r\n")
        {
            head.truncate(lookback + end + 4);
            break;
        }
    }
    Ok(head)
}

fn parse_work_id(input: &str) -> HttpResult<Id> {
    let invalid = (
        "400 Bad Request",
        br#"{"error":"invalid work ID"}"#.as_slice(),
    );
    if input.len() != 64 {
        return Err(invalid);
    }
    unhex(&input.to_ascii_lowercase())
        .map_err(|_| invalid)?
        .try_into()
        .map_err(|_| invalid)
}

fn check_query(query: Option<&str>) -> HttpResult<()> {
    if query.is_some() {
        return Err(("400 Bad Request", br#"{"error":"unexpected query"}"#));
    }
    Ok(())
}

fn parse_header_range(query: Option<&str>) -> Option<(u64, u64)> {
    let (mut from, mut to) = (None, None);
    for param in query?.split('&') {
        let (name, value) = param.split_once('=')?;
        if !value.bytes().all(|byte| byte.is_ascii_digit()) {
            return None;
        }
        let slot = match name {
            "from" if from.is_none() => &mut from,
            "to" if to.is_none() => &mut to,
            _ => return None,
        };
        *slot = Some(value.parse::<u64>().ok()?);
    }
    let (from, to) = (from?, to?);
    (to.checked_sub(from)? < MAX_HEADER_SPAN).then_some((from, to))
}

async fn write_response(
    stream: &mut TcpStream,
    status: &str,
    bytes: &[u8],
    etag: Option<&str>,
    head_only: bool,
) -> io::Result<()> {
    if status == "204 No Content" {
        let headers = "HTTP/1.1 204 No Content\r\n\
            Allow: GET, HEAD, OPTIONS\r\n\
            Access-Control-Allow-Origin: *\r\n\
            Access-Control-Allow-Methods: GET, HEAD, OPTIONS\r\n\
            Access-Control-Allow-Headers: If-None-Match\r\n\
            Access-Control-Max-Age: 86400\r\n\
            X-Content-Type-Options: nosniff\r\n\
            Connection: close\r\n\r\n";
        stream.write_all(headers.as_bytes()).await?;
        return stream.shutdown().await;
    }
    let mut headers = format!(
        "HTTP/1.1 {status}\r\nContent-Type: application/json\r\nContent-Length: {}\r\n\
         Access-Control-Allow-Origin: *\r\nX-Content-Type-Options: nosniff\r\nConnection: close\r\n",
        bytes.len(),
    );
    match status {
        "405 Method Not Allowed" => headers.push_str("Allow: GET, HEAD, OPTIONS\r\n"),
        "503 Service Unavailable" => headers.push_str("Retry-After: 1\r\n"),
        _ => {}
    }
    if let Some(etag) = etag {
        write!(
            headers,
            "ETag: {etag}\r\nAccess-Control-Expose-Headers: ETag\r\nCache-Control: public, max-age=2\r\n"
        )
        .expect("writing to a string is infallible");
    }
    headers.push_str("\r\n");
    stream.write_all(headers.as_bytes()).await?;
    if !head_only && status != "304 Not Modified" {
        stream.write_all(bytes).await?;
    }
    stream.shutdown().await
}

pub(crate) struct Service {
    node: Arc<Mutex<Node>>,
    status: Status,
    limits: Limits,
    cancel: Arc<AtomicBool>,
    cache: Arc<AsyncMutex<Refresher>>,
    cold_slots: Arc<Semaphore>,
}

impl Service {
    pub(crate) fn new(node: Arc<Mutex<Node>>, status: Status) -> Result<Self> {
        let (limits, cancel) = {
            let node = node.lock().map_err(|_| Error::Invalid("node poisoned"))?;
            (node.limits.clone(), node.cancel.clone())
        };
        Ok(Self {
            node,
            status,
            limits,
            cancel,
            cache: Arc::new(AsyncMutex::new(Refresher::default())),
            cold_slots: Arc::new(Semaphore::new(MAX_COLD_LOOKUPS)),
        })
    }

    async fn hot(self: &Arc<Self>, path: &str) -> Result<JsonBody> {
        // A single request refreshes the cache while other hot requests wait
        // asynchronously. Cold lookups and the node continue independently.
        let mut cache = self.cache.clone().lock_owned().await;
        if cache
            .cached
            .as_ref()
            .is_none_or(|(refreshed_at, _)| refreshed_at.elapsed() >= CACHE_TTL)
        {
            let service = self.clone();
            cache = tokio::task::spawn_blocking(move || {
                global::set_local_chain_type(service.status.profile.network);
                let bodies = cache.snapshot(&service)?;
                cache.cached = Some((Instant::now(), bodies));
                Ok::<_, Error>(cache)
            })
            .await
            .map_err(|_| Error::Invalid("pool API snapshot task panicked"))??;
        }
        Ok(cache.cached.as_ref().expect("hot cache initialized").1[path].clone())
    }

    async fn respond(self: &Arc<Self>, method: &str, target: &str) -> HttpResult<JsonBody> {
        if method == "OPTIONS" {
            return Ok(Arc::new((Vec::new(), None)));
        }
        if !matches!(method, "GET" | "HEAD") {
            return Err((
                "405 Method Not Allowed",
                br#"{"error":"method not allowed"}"#,
            ));
        }
        let (path, query) = target
            .split_once('?')
            .map_or((target, None), |(path, query)| (path, Some(query)));
        if matches!(path, "/v1/health" | "/v1/pool" | "/v1/window") {
            check_query(query)?;
            return self.hot(path).await.map_err(|error| {
                log::debug!("pool API snapshot: {error}");
                (
                    "500 Internal Server Error",
                    br#"{"error":"snapshot failed"}"#.as_slice(),
                )
            });
        }
        let bytes = if path == "/v1/grin/headers" {
            let (from, to) = parse_header_range(query).ok_or((
                "400 Bad Request",
                br#"{"error":"invalid header range"}"#.as_slice(),
            ))?;
            self.lookup(move |service| {
                Ok(serde_json::to_vec(&headers(
                    &service.status.chain,
                    from,
                    to,
                )?)?)
            })
            .await?
        } else if let Some(id) = path.strip_prefix("/v1/share/") {
            let id = parse_work_id(id)?;
            check_query(query)?;
            self.lookup(move |service| serialize_found(share(&service.status, id)?))
                .await?
                .ok_or((
                    "404 Not Found",
                    br#"{"error":"share not found"}"#.as_slice(),
                ))?
        } else if let Some(id) = path
            .strip_prefix("/v1/block/")
            .and_then(|path| path.strip_suffix("/payouts"))
        {
            let id = parse_work_id(id)?;
            check_query(query)?;
            self.lookup(move |service| serialize_found(payouts(service, id)?))
                .await?
                .ok_or((
                    "404 Not Found",
                    br#"{"error":"block payouts unavailable"}"#.as_slice(),
                ))?
        } else {
            return Err(("404 Not Found", br#"{"error":"route not found"}"#));
        };
        Ok(Arc::new((bytes, None)))
    }

    async fn lookup<T: Send + 'static>(
        self: &Arc<Self>,
        read: impl FnOnce(&Self) -> Result<T> + Send + 'static,
    ) -> HttpResult<T> {
        let Ok(slot) = self.cold_slots.clone().try_acquire_owned() else {
            return Err((
                "503 Service Unavailable",
                br#"{"error":"lookup capacity reached"}"#,
            ));
        };
        let service = self.clone();
        match tokio::task::spawn_blocking(move || {
            let _slot = slot;
            global::set_local_chain_type(service.status.profile.network);
            read(&service)
        })
        .await
        {
            Ok(Ok(value)) => return Ok(value),
            Ok(Err(error)) => log::debug!("pool API lookup: {error}"),
            Err(error) => log::warn!("pool API lookup task: {error}"),
        }
        Err(("500 Internal Server Error", br#"{"error":"lookup failed"}"#))
    }
}

fn serialize_found(value: Option<impl Serialize>) -> Result<Option<Vec<u8>>> {
    Ok(value.map(|value| serde_json::to_vec(&value)).transpose()?)
}

async fn serve_connection(mut stream: TcpStream, service: Arc<Service>) {
    let Ok(Ok(head)) = timeout(READ_TIMEOUT, read_head(&mut stream)).await else {
        return;
    };
    let (response, is_options, head_only, if_none_match) = match parse_request(&head) {
        Some((method, target, if_none_match)) => (
            service.respond(method, target).await,
            method == "OPTIONS",
            method == "HEAD",
            if_none_match,
        ),
        None => (
            Err((
                "400 Bad Request",
                br#"{"error":"malformed request"}"#.as_slice(),
            )),
            false,
            head.starts_with(b"HEAD "),
            Vec::new(),
        ),
    };
    let (status, bytes, etag) = match &response {
        Ok(_) if is_options => ("204 No Content", &[][..], None),
        Ok(body) => {
            let (bytes, etag) = body.as_ref();
            let status = if etag
                .as_deref()
                .is_some_and(|etag| etag_matches(&if_none_match, etag))
            {
                "304 Not Modified"
            } else {
                "200 OK"
            };
            (status, bytes.as_slice(), etag.as_deref())
        }
        Err((status, bytes)) => (*status, *bytes, None),
    };
    let _ = timeout(
        WRITE_TIMEOUT,
        write_response(&mut stream, status, bytes, etag, head_only),
    )
    .await;
}

pub(crate) async fn serve(
    listener: std::net::TcpListener,
    service: Arc<Service>,
    stop: watch::Receiver<bool>,
) -> Result<()> {
    crate::tcp::serve(
        listener,
        stop,
        MAX_CONNECTIONS,
        "pool API connection panicked",
        move |stream| serve_connection(stream, service.clone()),
    )
    .await
}

#[derive(Serialize)]
struct Health {
    state: String,
    native_syncing: bool,
    native_sync_status: String,
    pool_recovering: bool,
    native_peers: usize,
    pool_peers: usize,
}

#[derive(Serialize)]
struct Pool {
    name: String,
    pool_id: String,
    network: &'static str,
    subsidy: u64,
    tip_id: Option<String>,
    share_difficulty: Option<u64>,
    share_graphs: Option<f64>,
    grin_height: Option<u64>,
    grin_hash: Option<String>,
    grin_prev_hash: Option<String>,
    grin_canonical_head: bool,
    grin_difficulty: Option<u64>,
    pool_gps: Option<f64>,
    grin_gps: Option<f64>,
    network_pct: Option<f64>,
    uncle_rate_pct: Option<f64>,
    avg_share_interval_secs: Option<f64>,
}

#[derive(Serialize)]
struct Window {
    available: bool,
    receipts: usize,
    receipt_limit: usize,
    total_units: u16,
    next_finder_units: u16,
    accounts: Vec<WindowAccount>,
}

impl Window {
    fn unavailable(profile: &Profile) -> Self {
        Self {
            available: false,
            receipts: 0,
            receipt_limit: profile.receipt_window().saturating_sub(1),
            total_units: 0,
            next_finder_units: 0,
            accounts: Vec::new(),
        }
    }
}

#[derive(Serialize)]
struct WindowAccount {
    account: String,
    shares: u32,
    units: u16,
    window_pct: f64,
    payable_pct: f64,
    payable: u64,
    estimated_gps: Option<f64>,
    forfeitures: Vec<String>,
}

struct WindowMetrics {
    window: Window,
    share_difficulty: u64,
    pool_gps: Option<f64>,
    uncle_rate_pct: Option<f64>,
    avg_share_interval_secs: Option<f64>,
}

impl WindowMetrics {
    fn empty(profile: &Profile, share_difficulty: u64) -> Self {
        let total_units = profile.unit_budget();
        Self {
            window: Window {
                available: true,
                receipts: 0,
                receipt_limit: profile.receipt_window().saturating_sub(1),
                total_units,
                next_finder_units: total_units,
                accounts: Vec::new(),
            },
            share_difficulty,
            pool_gps: None,
            uncle_rate_pct: None,
            avg_share_interval_secs: None,
        }
    }

    fn calculate(record: &PayoutRecord, profile: &Profile) -> Self {
        let mut shares = BTreeMap::<Point, u32>::new();
        let mut uncles = 0;
        for receipt in &record.receipts {
            *shares.entry(receipt.account).or_default() += 1;
            uncles += usize::from(receipt.class != 0);
        }
        let receipts = record.receipts.len();
        let rates = WindowRates::calculate(record, profile);
        let total_units = profile.unit_budget();
        let mut accounts = record
            .accounts
            .iter()
            .map(|row| {
                let payable = row.payable();
                WindowAccount {
                    account: hex(&row.account),
                    shares: shares.get(&row.account).copied().unwrap_or(0),
                    units: row.units,
                    window_pct: percent(row.units.into(), total_units.into()),
                    payable_pct: percent(payable as f64, profile.subsidy() as f64),
                    payable,
                    estimated_gps: rates
                        .as_ref()
                        .and_then(|rates| rates.accounts.get(&row.account).copied()),
                    forfeitures: row
                        .outcomes
                        .iter()
                        .filter(|outcome| outcome.verdict != CouponVerdict::Payable)
                        .map(|outcome| {
                            let row = Row::from(outcome);
                            format!("Coupon row {}: {}", row.row, row.reason)
                        })
                        .collect(),
                }
            })
            .collect::<Vec<_>>();
        accounts.sort_by(|a, b| {
            (Reverse(a.units), Reverse(a.payable), &a.account).cmp(&(
                Reverse(b.units),
                Reverse(b.payable),
                &b.account,
            ))
        });
        Self {
            window: Window {
                available: true,
                receipts,
                receipt_limit: profile.receipt_window().saturating_sub(1),
                total_units,
                next_finder_units: record.current_units,
                accounts,
            },
            share_difficulty: record.difficulty,
            pool_gps: rates.as_ref().and_then(|rates| rates.pool),
            uncle_rate_pct: (receipts > 0).then(|| percent(uncles as f64, receipts as f64)),
            avg_share_interval_secs: rates.map(|rates| rates.interval),
        }
    }
}

struct WindowRates {
    pool: Option<f64>,
    interval: f64,
    accounts: BTreeMap<Point, f64>,
}

impl WindowRates {
    fn calculate(record: &PayoutRecord, profile: &Profile) -> Option<Self> {
        let primaries = record.receipts.iter().filter(|row| row.class == 0).count();
        if primaries < 2 {
            return None;
        }
        let mut samples = BTreeMap::<Point, f64>::new();
        let mut measured = 0;
        let mut earliest = i64::MAX;
        let mut latest = i64::MIN;
        for receipt in &record.receipts {
            if receipt.class == 0 {
                earliest = earliest.min(receipt.timestamp);
                latest = latest.max(receipt.timestamp);
            }
            let weight = graph_weight(receipt.height, receipt.edge_bits);
            if weight == 0 {
                continue;
            }
            *samples.entry(receipt.account).or_default() +=
                receipt.difficulty as f64 / weight as f64 * f64::from(profile.proof_size());
            measured += 1;
        }
        if earliest >= latest {
            return None;
        }
        let interval = latest.abs_diff(earliest) as f64 / (primaries - 1) as f64;
        // Count one mean interval per primary for the exposure of all work, including uncles.
        let exposure = interval * primaries as f64;
        let mut rates = Self {
            pool: None,
            interval,
            accounts: BTreeMap::new(),
        };
        if measured == record.receipts.len() {
            rates.pool = Some(samples.values().sum::<f64>() / exposure);
            rates.accounts = samples
                .into_iter()
                .map(|(owner, graphs)| (owner, graphs / exposure))
                .collect();
        }
        Some(rates)
    }
}

fn percent(part: f64, total: f64) -> f64 {
    if total > 0.0 {
        100.0 * part / total
    } else {
        0.0
    }
}

fn network_name(network: ChainTypes) -> &'static str {
    match network {
        ChainTypes::Mainnet => "mainnet",
        ChainTypes::Testnet => "testnet",
        ChainTypes::AutomatedTesting => "automated-testing",
        ChainTypes::UserTesting => "user-testing",
    }
}

#[derive(Default)]
struct Refresher {
    cached: Option<(Instant, HotBodies)>,
    last: Option<(Anchor, Parent, WindowMetrics)>,
}

impl Refresher {
    fn snapshot(&mut self, service: &Service) -> Result<HotBodies> {
        let (status, revision, payout_record) = service.status.snapshot_with_publication()?;
        let health = Health {
            state: status.state,
            native_syncing: status.native_syncing,
            native_sync_status: status.native_sync_status,
            pool_recovering: status.pool_recovering,
            native_peers: status.native_peer_count,
            pool_peers: status.pool_peer_count,
        };
        let revision = revision.filter(|_| !health.pool_recovering);
        let can_plan = !health.native_syncing && !health.pool_recovering;
        let profile = &service.status.profile;
        let chain = &service.status.chain;
        let view = View::pin(chain, profile.clone(), crate::unix_now_i64()).ok();
        let head = view.as_ref().map(|view| &view.head);
        let next_target = view
            .as_ref()
            .and_then(|view| view.target(&view.head).ok())
            .map(|target| target.difficulty.to_num());
        let head_header = view.as_ref().and_then(|view| view.anchor(&view.head).ok());
        let canonical = head.is_some_and(|head| {
            chain
                .get_header_by_height(head.height)
                .is_ok_and(|header| native::hash_bytes(header.hash()) == head.hash)
        });

        let mut metrics = None;
        let mut selected_tip = None;
        if let Some((view, revision)) = view
            .as_ref()
            .zip(revision.as_ref())
            .filter(|(view, revision)| view.head == revision.anchor)
        {
            let parent = revision.tip.map_or(Parent::Root, Parent::Receipt);
            if can_plan
                && self
                    .last
                    .as_ref()
                    .is_none_or(|(head, old, _)| *head != view.head || *old != parent)
            {
                let plan = if revision.tip.is_none() {
                    next_target
                        .and_then(|target| {
                            profile
                                .assigned(target, view.head.height.saturating_add(1))
                                .ok()
                        })
                        .map(|difficulty| WindowMetrics::empty(profile, difficulty))
                } else {
                    payout_record
                        .as_ref()
                        .filter(|record| record.anchor == view.head && record.parent == parent)
                        .map(|record| WindowMetrics::calculate(record, profile))
                };
                self.last = plan.map(|metrics| (view.head.clone(), parent.clone(), metrics));
            }
            if view.check().is_ok() {
                selected_tip = revision.tip;
                if can_plan {
                    metrics = self
                        .last
                        .as_ref()
                        .filter(|(head, old, _)| *head == view.head && *old == parent)
                        .map(|(_, _, metrics)| metrics);
                }
            }
        }
        let weight = head
            .map(|head| graph_weight(head.height.saturating_add(1), profile.edge_bits()))
            .filter(|&weight| weight > 0);
        let share_difficulty = metrics.map(|metrics| metrics.share_difficulty);
        let share_graphs = share_difficulty.zip(weight).map(|(assigned, weight)| {
            assigned as f64 / weight as f64 * f64::from(profile.proof_size())
        });
        let grin_gps = next_target.zip(weight).map(|(native, weight)| {
            f64::from(profile.proof_size()) * (native as f64 / weight as f64)
                / BLOCK_TIME_SEC as f64
        });
        let pool_gps = metrics.and_then(|metrics| metrics.pool_gps);
        let pool = Pool {
            name: status.pool_name,
            pool_id: status.pool_id,
            network: network_name(profile.network),
            subsidy: profile.subsidy(),
            tip_id: selected_tip.map(|tip| hex(&tip)),
            share_difficulty,
            share_graphs,
            grin_height: head.map(|head| head.height),
            grin_hash: head.map(|head| hex(&head.hash)),
            grin_prev_hash: head_header.map(|header| hex(header.prev_hash.as_bytes())),
            grin_canonical_head: canonical,
            grin_difficulty: next_target,
            pool_gps,
            grin_gps,
            network_pct: pool_gps
                .zip(grin_gps)
                .map(|(pool, grin)| percent(pool, grin)),
            uncle_rate_pct: metrics.and_then(|metrics| metrics.uncle_rate_pct),
            avg_share_interval_secs: metrics.and_then(|metrics| metrics.avg_share_interval_secs),
        };
        let unavailable = Window::unavailable(profile);
        Ok(BTreeMap::from([
            ("/v1/health", cached_body(health)?),
            ("/v1/pool", cached_body(pool)?),
            (
                "/v1/window",
                cached_body(metrics.map_or(&unavailable, |metrics| &metrics.window))?,
            ),
        ]))
    }
}

fn read_work(
    store: &Snapshot,
    chain: &Chain,
    profile: &Profile,
    id: Id,
) -> Result<Option<(Job, BlockHeader, u64)>> {
    let work = (|| {
        let core: Core = decode(&store.read(Key::new(Kind::Core, id))?)?;
        let job = core.job;
        let header = native::parse(&core.header.0)?;
        native::check_work_proof_shape(&header, profile)?;
        // A retained share may reference a fork. Use its own parent header to read
        // the per-block target encoded in the two cumulative difficulties.
        let parent = chain
            .get_block_header(&header.prev_hash)
            .map_err(|error| Error::NativeUnavailable(error.to_string()))?;
        let native_target = header
            .total_difficulty()
            .to_num()
            .checked_sub(parent.total_difficulty().to_num())
            .filter(|&target| target != 0)
            .ok_or(Error::Invalid("native target"))?;
        Ok((job, header, native_target))
    })();
    match work {
        Err(Error::Unavailable(_) | Error::NativeUnavailable(_) | Error::CandidateRejected(_)) => {
            Ok(None)
        }
        result => result.map(Some),
    }
}

fn work_fees(
    store: &Snapshot,
    chain: &Chain,
    job: &Job,
    header: &BlockHeader,
    is_block: bool,
) -> Result<Option<u64>> {
    match store.read(Key::new(Kind::RewardAppend, job.reward_append)) {
        Ok(bytes) => decode::<RewardAppend>(&bytes)?.hidden_fees().map(Some),
        Err(Error::Unavailable(_)) => Ok(is_block
            .then(|| chain.get_block(&header.hash()).ok())
            .flatten()
            .map(|block| block.body.fee())),
        Err(error) => Err(error),
    }
}

#[derive(Serialize)]
struct Share {
    work_id: String,
    parent_id: Option<String>,
    uncles: Vec<String>,
    anchor_height: u64,
    anchor_hash: String,
    timestamp: i64,
    share_difficulty: u64,
    grin_difficulty: u64,
    account: String,
    is_block: bool,
    grin_hash: String,
    fees: Option<u64>,
}

fn share(status: &Status, id: Id) -> Result<Option<Share>> {
    let store = status.database.open()?;
    let Some((job, header, native_target)) = read_work(&store, &status.chain, &status.profile, id)?
    else {
        return Ok(None);
    };
    let is_block = header.pow.to_difficulty(header.height).to_num() >= native_target;
    Ok(Some(Share {
        work_id: hex(&id),
        parent_id: match job.parent {
            Parent::Root => None,
            Parent::Receipt(id) => Some(hex(&id)),
        },
        uncles: job.uncles.0.iter().map(|id| hex(id)).collect(),
        anchor_height: job.anchor.height,
        anchor_hash: hex(&job.anchor.hash),
        timestamp: header.timestamp.timestamp(),
        share_difficulty: job.difficulty,
        grin_difficulty: native_target,
        account: hex(&job.account),
        is_block,
        grin_hash: hex(header.hash().as_bytes()),
        fees: work_fees(&store, &status.chain, &job, &header, is_block)?,
    }))
}

#[derive(Serialize)]
struct Payouts {
    work_id: String,
    fees: u64,
    total_reward: u64,
    winners_count: u32,
    payouts: Vec<PayoutRow>,
}

#[derive(Serialize)]
struct PayoutRow {
    row_index: u32,
    account: String,
    payable: u64,
    forfeited: u64,
    verdict_code: u8,
    verdict_reason: String,
}

fn payouts(service: &Service, id: Id) -> Result<Option<Payouts>> {
    let status = &service.status;
    let store = status.database.open()?;
    let Some((job, header, native_target)) = read_work(&store, &status.chain, &status.profile, id)?
    else {
        return Ok(None);
    };
    if header.pow.to_difficulty(header.height).to_num() < native_target {
        return Ok(None);
    }
    let Some(known_fees) = work_fees(&store, &status.chain, &job, &header, true)? else {
        return Ok(None);
    };
    let facts = service
        .node
        .try_lock()
        .ok()
        .and_then(|node| node.verified_facts(&job.anchor).cloned());
    let plan = (|| {
        let view = View::pin(&status.chain, status.profile.clone(), crate::unix_now_i64())?;
        let mut state = EvalState::default();
        let mut validator = Validator::bounded(
            &store,
            &view,
            service.limits.clone(),
            service.cancel.clone(),
            &mut state,
        );
        if let Some(facts) = &facts {
            validator.seed(facts);
        }
        let plan = validator.plan(&job.parent, &job.anchor, 0)?;
        view.check()?;
        Ok::<_, Error>(plan)
    })();
    let plan = match plan {
        Ok(plan) if plan.record.difficulty == job.difficulty => plan,
        _ => return Ok(None),
    };

    let Some(total_reward) = status.profile.subsidy().checked_add(known_fees) else {
        return Ok(None);
    };
    let mut payouts = vec![PayoutRow {
        row_index: 0,
        account: hex(&job.account),
        payable: 0,
        forfeited: 0,
        verdict_code: CouponVerdict::Payable as u8,
        verdict_reason: "finder reward".into(),
    }];
    let mut winners = BTreeSet::from([job.account]);
    let mut paid = 0;
    for account in &plan.record.accounts {
        let address = hex(&account.account);
        for outcome in &account.outcomes {
            let payable = outcome.verdict == CouponVerdict::Payable;
            if payable {
                if account.account == job.account {
                    continue;
                }
                paid += outcome.value;
                winners.insert(account.account);
            }
            let row = Row::from(outcome);
            payouts.push(PayoutRow {
                row_index: payouts.len() as u32,
                account: address.clone(),
                payable: if payable { row.value } else { 0 },
                forfeited: if payable { 0 } else { row.value },
                verdict_code: row.code,
                verdict_reason: row.reason,
            });
        }
    }
    let Some(finder_value) = total_reward.checked_sub(paid) else {
        return Ok(None);
    };
    payouts[0].payable = finder_value;
    Ok(Some(Payouts {
        work_id: hex(&id),
        fees: known_fees,
        total_reward,
        winners_count: winners.len() as u32,
        payouts,
    }))
}

#[derive(Serialize)]
struct Headers {
    headers: Vec<Header>,
}

#[derive(Serialize)]
struct Header {
    height: u64,
    hash: String,
}

fn headers(chain: &Chain, from: u64, to: u64) -> Result<Headers> {
    let unavailable = |error: grin_chain::Error| Error::NativeUnavailable(error.to_string());
    let tip = chain.header_head().map_err(unavailable)?;
    let to = to.min(tip.height);
    if from > to {
        return Ok(Headers {
            headers: Vec::new(),
        });
    }
    // Pin the range at its upper header and follow only that header's fork.
    let mut header = if to == tip.height {
        chain.get_block_header(&tip.last_block_h)
    } else {
        chain.get_header_by_height(to)
    }
    .map_err(unavailable)?;
    let mut headers = Vec::new();
    for height in (from..=to).rev() {
        if header.height != height {
            return Err(Error::Invalid("native header height"));
        }
        headers.push(Header {
            height,
            hash: hex(header.hash().as_bytes()),
        });
        if height > from {
            header = chain.get_previous_header(&header).map_err(unavailable)?;
        }
    }
    headers.reverse();
    Ok(Headers { headers })
}

#[cfg(test)]
#[path = "api_tests.rs"]
mod tests;
