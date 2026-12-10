mod bans;
pub(crate) mod download;
pub(crate) mod outbound;
pub mod peers;
pub(crate) mod seeds;
pub(crate) mod transport;
mod wire;
#[cfg(test)]
mod wan_sim_tests;
use crate::{
    codec::{decode, Anchor, Core, Id, Job},
    consensus::EvaluationProgress,
    node::{Node, PeerTurn},
    objects::{Key, Kind, Source},
    storage::Object,
    Error, Result,
};
use std::{
    collections::{BTreeSet, VecDeque},
    net::SocketAddr,
    sync::{atomic::AtomicBool, Arc, Mutex},
    time::{Duration, Instant},
};
#[cfg(test)]
use std::thread;
use transport::ConnectionId;
pub(crate) use transport::{
    DEADLINE as BASE_BULK_REQUEST_TIMEOUT, MAX_BULK_TIMEOUT as BULK_REQUEST_TIMEOUT,
};
pub use wire::Message;
pub(crate) use wire::{CONTINUATION_CORES, CONTINUATION_PARENTS, MAX_TIPS, REQUEST_KEYS};
use wire::LINEAGE_CORES;
pub const OUTBOUND_PEERS: usize = 12;
pub const OUTBOUND_PENDING: usize = 8;
pub const INBOUND_PEERS: usize = 64;
const HEADS_REPAIR_INTERVAL: Duration = Duration::from_secs(30);
const HEADS_RETRY_INTERVAL: Duration = Duration::from_secs(3);

fn peer_interval() -> Duration {
    Duration::from_secs(rand::random_range(60..=120))
}

fn lock(node: &Arc<Mutex<Node>>) -> Result<std::sync::MutexGuard<'_, Node>> {
    node.lock()
        .map_err(|_| Error::Invalid("node sequencer poisoned"))
}
#[cfg(test)]
fn chain_type(node: &Arc<Mutex<Node>>) -> Result<grin_core::global::ChainTypes> {
    Ok(lock(node)?.profile.network)
}

fn observe_native_reorg(
    chain: &grin_chain::Chain,
    profile: &crate::native::Profile,
    last_anchor: &mut Option<Anchor>,
) -> Result<bool> {
    use crate::native::{hash_bytes, View};
    let tip = chain
        .head()
        .map_err(|error| Error::NativeUnavailable(error.to_string()))?;
    let anchor = Anchor {
        height: tip.height,
        hash: hash_bytes(tip.last_block_h),
    };
    let reorg = match last_anchor.as_ref() {
        None => false,
        Some(previous) if *previous == anchor => false,
        Some(previous) if previous.height >= anchor.height => true,
        Some(previous) if previous.height + 1 == anchor.height => {
            previous.hash != hash_bytes(tip.prev_block_h)
        }
        Some(previous) => {
            let view = View::pin(chain, profile.clone(), crate::unix_now_i64())?;
            if view.head != anchor {
                return Err(Error::View);
            }
            !view.extends(previous)?
        }
    };
    *last_anchor = Some(anchor);
    Ok(reorg)
}
pub(crate) fn normalize(address: SocketAddr) -> SocketAddr {
    let ip = match address.ip() {
        std::net::IpAddr::V6(ip) => ip
            .to_ipv4_mapped()
            .map(std::net::IpAddr::V4)
            .unwrap_or(std::net::IpAddr::V6(ip)),
        ip => ip,
    };
    SocketAddr::new(ip, address.port())
}

#[cfg(test)]
pub fn start(
    addresses: &[SocketAddr],
    node: Arc<Mutex<Node>>,
    stop: Arc<AtomicBool>,
    max_sessions: usize,
) -> Result<thread::JoinHandle<Result<()>>> {
    let (handle, worker) = transport::start(addresses, node.clone(), stop, max_sessions)?;
    lock(&node)?.transport = Some(handle);
    Ok(worker)
}

pub(crate) fn start_on(
    runtime: &tokio::runtime::Handle,
    addresses: &[SocketAddr],
    node: Arc<Mutex<Node>>,
    stop: Arc<AtomicBool>,
    max_sessions: usize,
) -> Result<Vec<tokio::task::JoinHandle<()>>> {
    let (handle, workers) = transport::start_on(runtime, addresses, node.clone(), stop, max_sessions)?;
    lock(&node)?.transport = Some(handle);
    Ok(workers)
}

#[derive(Clone, Copy, Default)]
struct RouteProgress {
    download: Option<(ConnectionId, Instant)>,
    bulk_until: Option<(ConnectionId, Instant)>,
    heads: Option<(ConnectionId, HeadsReply)>,
}

#[derive(Clone, Copy)]
enum HeadsReply {
    Tips(Instant),
    Busy,
}
impl RouteProgress {
    fn bulk_in_flight(&self, connection: Option<ConnectionId>, now: Instant) -> bool {
        self.bulk_until
            .is_some_and(|(id, expires)| Some(id) == connection && now < expires)
    }

    fn last_download(&self, connection: Option<ConnectionId>) -> Option<Instant> {
        self.download
            .filter(|(id, _)| Some(*id) == connection)
            .map(|(_, time)| time)
    }

    fn heads_busy(&self, connection: Option<ConnectionId>) -> bool {
        matches!(self.heads, Some((id, HeadsReply::Busy)) if Some(id) == connection)
    }

    fn heads_recent(&self, connection: Option<ConnectionId>, now: Instant) -> bool {
        // Allow a scheduled refresh and a control timeout before using
        // an old observation as a rotation preference.
        let allowance = 2 * HEADS_REPAIR_INTERVAL + transport::CONTROL_TIMEOUT;
        matches!(self.heads, Some((id, HeadsReply::Tips(at)))
            if Some(id) == connection && now.saturating_duration_since(at) < allowance)
    }
}

struct BulkFlight(Arc<Mutex<RouteProgress>>);
impl Drop for BulkFlight {
    fn drop(&mut self) {
        self.0
            .lock()
            .unwrap_or_else(|error| error.into_inner())
            .bulk_until = None;
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum HeadsRefresh {
    Scheduled(Instant),
    Retry(Instant),
}

impl HeadsRefresh {
    fn due(self, now: Instant, noticed: bool) -> bool {
        match self {
            Self::Scheduled(at) => noticed || now >= at,
            Self::Retry(at) => now >= at,
        }
    }
}

pub struct Client {
    address: SocketAddr,
    pool_id: Id,
    lifetime: Arc<()>,
    handle: Option<transport::Handle>,
    heads_refresh: HeadsRefresh,
    last_local_anchor: Option<Anchor>,
    last_local_selected: bool,
    generation: Option<ConnectionId>,
    pinned_connection: Option<ConnectionId>,
    observed_selection: Option<(ConnectionId, Option<Id>)>,
    pending: VecDeque<Id>,
    sync_cursor: Option<Id>,
    progress: Arc<Mutex<RouteProgress>>,
}
impl Drop for Client {
    fn drop(&mut self) {
        if let (Some(handle), Some(generation)) = (&self.handle, self.generation) {
            // Inbound sockets were accepted before their client existed.
            if handle.inbound_generation(self.address) == Some(generation) {
                handle.disconnect(self.address, generation);
            }
        }
    }
}
impl Client {
    pub fn new(address: SocketAddr, pool_id: Id) -> Self {
        Self {
            address: normalize(address),
            pool_id,
            lifetime: Arc::new(()),
            handle: None,
            generation: None,
            pinned_connection: None,
            last_local_anchor: None,
            last_local_selected: false,
            observed_selection: None,
            pending: VecDeque::new(),
            sync_cursor: None,
            progress: Arc::new(Mutex::new(RouteProgress::default())),
            heads_refresh: HeadsRefresh::Scheduled(Instant::now()),
        }
    }
    #[cfg(test)]
    pub fn synchronize(&mut self, node: &Arc<Mutex<Node>>, stop: &AtomicBool) -> Result<usize> {
        self.synchronize_turns(node, stop, 256)
    }

    pub(super) async fn synchronize_async(
        &mut self,
        node: &Arc<Mutex<Node>>,
        stop: &AtomicBool,
    ) -> Result<usize> {
        self.synchronize_turns_async(node, stop, 256).await
    }

    fn remember_tip(&mut self, tip: Id) {
        self.pending.retain(|old| *old != tip);
        self.pending.push_front(tip);
        self.pending.truncate(MAX_TIPS);
    }

    #[cfg(test)]
    pub fn synchronize_turns(
        &mut self,
        node: &Arc<Mutex<Node>>,
        stop: &AtomicBool,
        turns: usize,
    ) -> Result<usize> {
        grin_core::global::set_local_chain_type(chain_type(node)?);
        tokio::runtime::Builder::new_current_thread()
            .enable_time()
            .build()?
            .block_on(self.synchronize_turns_async(node, stop, turns))
    }

    async fn synchronize_turns_async(
        &mut self,
        node: &Arc<Mutex<Node>>,
        stop: &AtomicBool,
        turns: usize,
    ) -> Result<usize> {
        let pool_id = self.pool_id;
        let needs_handle = self.handle.is_none();
        let mut anchor = self.last_local_anchor.clone();
        let local = node.clone();
        let (kind, handle, selected, reorg, anchor) = tokio::task::spawn_blocking(move || {
            let guard = lock(&local)?;
            if guard.profile.pool_id != pool_id {
                return Err(Error::Invalid("client pool identity"));
            }
            let handle = if needs_handle {
                Some(
                    guard
                        .transport
                        .clone()
                        .ok_or(Error::Capacity("pool transport is not running"))?,
                )
            } else {
                None
            };
            let kind = guard.profile.network;
            grin_core::global::set_local_chain_type(kind);
            let selected = guard.selected_tip().is_some();
            let reorg =
                observe_native_reorg(&guard.chain, &guard.profile, &mut anchor).unwrap_or(false);
            Ok((kind, handle, selected, reorg, anchor))
        })
        .await
        .expect("pool peer work failed")?;
        if let Some(handle) = handle {
            self.handle = Some(handle);
        }
        self.last_local_anchor = anchor;
        let lost_selection =
            std::mem::replace(&mut self.last_local_selected, selected) && !selected;
        if lost_selection || reorg {
            self.heads_refresh = HeadsRefresh::Scheduled(Instant::now());
        }
        let result = acquire_turns_async(self, node, stop, turns, kind).await;
        if matches!(
            result,
            Err(Error::CandidateRejected(_) | Error::Invalid(_))
        ) {
            self.disconnect();
            self.observed_selection = None;
            self.heads_refresh = HeadsRefresh::Scheduled(Instant::now());
        }
        result
    }
    fn route_progress(&self) -> RouteProgress {
        *self
            .progress
            .lock()
            .unwrap_or_else(|error| error.into_inner())
    }
    fn current_observation(&self) -> Option<(ConnectionId, Option<Id>)> {
        self.observed_selection
            .filter(|(connection, _)| self.generation == Some(*connection))
    }
    #[cfg(test)]
    fn verified_connection(&self, node: &Arc<Mutex<Node>>) -> Result<Option<ConnectionId>> {
        let Some((connection, tip)) = self.current_observation() else {
            return Ok(None);
        };
        Ok(match tip {
            Some(tip) => lock(node)?.knows_head(tip).then_some(connection),
            None => Some(connection),
        })
    }
    async fn verified_connection_async(
        &self,
        node: &Arc<Mutex<Node>>,
    ) -> Result<Option<ConnectionId>> {
        let Some((connection, tip)) = self.current_observation() else {
            return Ok(None);
        };
        let Some(tip) = tip else {
            return Ok(Some(connection));
        };
        let node = node.clone();
        tokio::task::spawn_blocking(move || Ok(lock(&node)?.knows_head(tip).then_some(connection)))
            .await
            .expect("pool peer work failed")
    }
    fn disconnect(&self) {
        if let (Some(handle), Some(connection)) = (&self.handle, self.generation) {
            handle.disconnect(self.address, connection);
        }
    }
    fn has_live_generation(&self) -> bool {
        self.generation
            .zip(self.handle.as_ref())
            .is_some_and(|(id, handle)| handle.has_connection(self.address, id))
    }
    fn track_bulk(&self, request: &Message) -> Option<BulkFlight> {
        let connection = self.generation?;
        let timeout = transport::bulk_timeout(request.response_ceiling().ok()?);
        if timeout <= transport::DEADLINE {
            return None;
        }
        self.progress
            .lock()
            .unwrap_or_else(|error| error.into_inner())
            .bulk_until = Some((connection, Instant::now() + timeout));
        Some(BulkFlight(self.progress.clone()))
    }

    #[cfg(test)]
    fn request(&mut self, message: Message, stop: &AtomicBool) -> Result<transport::Packet> {
        tokio::runtime::Builder::new_current_thread()
            .enable_time()
            .build()?
            .block_on(self.request_async(message, stop))
    }

    async fn request_async(
        &mut self,
        message: Message,
        stop: &AtomicBool,
    ) -> Result<transport::Packet> {
        let handle = self.handle.as_ref().ok_or(Error::Cancelled)?;
        let result = handle
            .request_async(
                self.address,
                self.pinned_connection,
                message,
                &self.lifetime,
                stop,
            )
            .await;
        let same_connection = match &result {
            Ok(packet) => self.generation == packet.origin,
            Err(Error::Capacity(_) | Error::PoolRpcTimeout) => self.has_live_generation(),
            Err(_) => false,
        };
        if !same_connection {
            self.observed_selection = None;
            self.pending.clear();
            self.sync_cursor = None;
            self.heads_refresh = HeadsRefresh::Scheduled(Instant::now());
        }
        if let Ok(packet) = &result {
            self.generation = packet.origin;
        }
        result
    }

    async fn refresh_heads_async(&mut self, stop: &AtomicBool) -> Result<Vec<Id>> {
        let heads = match self.request_async(Message::Heads, stop).await {
            Ok(heads) => heads,
            Err(Error::Capacity(_) | Error::PoolRpcTimeout) if self.has_live_generation() => {
                // Keep queued work while waiting for a fresh selection to
                // qualify the route.
                self.defer_heads_refresh();
                return Ok(vec![]);
            }
            Err(error) => return Err(error),
        };
        let origin = heads.origin;
        match heads.message() {
            Message::Tips(tips) => {
                let now = Instant::now();
                self.record_heads(origin, HeadsReply::Tips(now));
                self.heads_refresh = HeadsRefresh::Scheduled(now + HEADS_REPAIR_INTERVAL);
                // The selected tip qualifies the route. Alternate tips are
                // acquisition hints and may not fit local head capacity.
                self.observed_selection = self.generation.map(|id| (id, tips.first().copied()));
                Ok(tips)
            }
            Message::Busy => {
                self.record_heads(origin, HeadsReply::Busy);
                self.defer_heads_refresh();
                Ok(vec![])
            }
            _ => Err(Error::Invalid("peer heads response")),
        }
    }

    fn record_heads(&self, connection: Option<ConnectionId>, reply: HeadsReply) {
        self.progress
            .lock()
            .unwrap_or_else(|error| error.into_inner())
            .heads = connection.map(|id| (id, reply));
    }

    fn defer_heads_refresh(&mut self) {
        self.observed_selection = None;
        self.heads_refresh = HeadsRefresh::Retry(Instant::now() + HEADS_RETRY_INTERVAL);
    }
}
fn stage_download(
    node: &Arc<Mutex<Node>>,
    objects: Vec<Object>,
    download: (Id, &download::Lease),
) -> Result<Option<Id>> {
    if objects.is_empty() {
        return Ok(None);
    }
    check_stage_disk(node)?;
    let task = lock(node)?.prepare_download_stage(objects, download.0, download.1)?;
    let checked = task.run()?;
    let mut guard = lock(node)?;
    let staged = guard.finish_download(checked, download.0, download.1)?;
    if staged.is_none() {
        download.1.busy();
    }
    Ok(staged)
}

fn check_stage_disk(node: &Arc<Mutex<Node>>) -> Result<()> {
    let path = { lock(node)?.store.path().to_owned() };
    if path.parent().is_some_and(|p| {
        fs2::available_space(p).is_ok_and(|free| free < crate::status::runtime::RESERVE)
    }) {
        return Err(Error::Capacity("disk reserve"));
    }
    Ok(())
}
struct Serving {
    published: Arc<std::sync::RwLock<crate::node::Published>>,
    source: crate::storage::ReadSource,
    native: Arc<grin_chain::Chain>,
    native_sync: Arc<grin_chain::SyncState>,
}

impl Serving {
    fn new(node: &Node) -> Self {
        Self {
            published: node.published.clone(),
            source: node.store.serving_source(),
            native: node.chain.clone(),
            native_sync: node.native_sync.clone(),
        }
    }

    fn can_advertise(&self, snapshot: &crate::node::Published) -> bool {
        !snapshot.recovering
            && !self.native_sync.is_syncing()
            && self.native.head().is_ok_and(|head| {
                snapshot.matches_native(head.height, crate::native::hash_bytes(head.last_block_h))
            })
    }

    fn heads(&self) -> Option<Vec<Id>> {
        let snapshot = self.published.read().ok()?;
        self.can_advertise(&snapshot)
            .then(|| snapshot.heads.clone())
    }

    fn notification(&self, previous: &[Id]) -> Option<(Vec<Id>, Option<Message>)> {
        let snapshot = self.published.read().ok()?;
        if snapshot.heads == previous || !self.can_advertise(&snapshot) {
            return None;
        }
        let heads = snapshot.heads.clone();
        drop(snapshot);
        let message = (!heads.is_empty()).then(|| {
            self.source.open().map_or_else(
                |_| Message::Notice(heads.clone()),
                |source| {
                    head_notification(heads.clone(), |key, cap| {
                        source
                            .read_reserving(key, |len| {
                                if len > cap {
                                    return Err(Error::Capacity("share push frame"));
                                }
                                Ok(())
                            })
                            .map(|(bytes, _)| bytes)
                    })
                },
            )
        });
        Some((heads, message))
    }

    fn serve_bulk(&self, request: Message) -> Result<Message> {
        let source = self.source.open()?;
        match request {
            Message::Get(keys) => {
                // Keep control latency bounded between batch frames. A single
                // requested object retains the full wire envelope.
                let budget = if keys.len() == 1 {
                    wire::FRAME
                } else {
                    download::BULK_BATCH_BYTES
                };
                serve_keyed(&source, keys, budget)
            }
            Message::GetLineage(first) => serve_lineage(&source, first),
            Message::GetContinuation(parents) => {
                let Some(revision) = source.revision()? else {
                    return Ok(Message::Busy);
                };
                let snapshot = self
                    .published
                    .read()
                    .map_err(|_| Error::Invalid("publication snapshot poisoned"))?;
                if !snapshot.selects(&revision) || !self.can_advertise(&snapshot) {
                    return Ok(Message::Busy);
                }
                let continuation = snapshot.continuation.clone();
                drop(snapshot);
                let keys = continuation.map_or_else(Vec::new, |branch| branch.keys(&parents));
                if keys.is_empty() {
                    Ok(Message::Tips(revision.tip.into_iter().collect()))
                } else {
                    serve_continuation(&source, keys)
                }
            }
            _ => Err(Error::Invalid("bulk request")),
        }
    }
}

fn head_notification(
    heads: Vec<Id>,
    mut read: impl FnMut(Key, usize) -> Result<Arc<[u8]>>,
) -> Message {
    let compact = (|| {
        let tip = *heads.first().ok_or(Error::Invalid("empty pushed heads"))?;
        let mut remaining = transport::CONTROL
            .checked_sub(2 + 32 * heads.len() + 3 * wire::OBJECT_HEADER_BYTES)
            .ok_or(Error::Capacity("share push frame"))?;
        let mut load = |kind, id| -> Result<Object> {
            let key = Key::new(kind, id);
            let bytes = read(key, remaining)?;
            remaining = remaining
                .checked_sub(bytes.len())
                .ok_or(Error::Capacity("share push frame"))?;
            Ok(Object { key, bytes })
        };
        let core = load(Kind::Core, tip)?;
        let decoded: Core = decode(&core.bytes)?;
        if decoded.work_id() != tip {
            return Err(Error::Invalid("pushed WorkID"));
        }
        let job: Job = decode(&decoded.job.0)?;
        let finder = load(Kind::Finder, job.finder_reward)?;
        let reward_append = load(Kind::RewardAppend, job.reward_append)?;
        let message = Message::SharePush {
            tips: heads.clone(),
            core,
            finder,
            reward_append,
        };
        message.request_size()?;
        Ok(message)
    })();
    compact.unwrap_or(Message::Notice(heads))
}

fn serve_keyed(
    source: &crate::storage::Store,
    keys: Vec<Key>,
    max_bytes: usize,
) -> Result<Message> {
    // Every key is accounted for even if it is missing or deferred. An
    // object adds only its length field and the bytes read from the snapshot.
    let mut size = wire::keyed_reply_base(keys.len());
    if size > max_bytes {
        return Err(Error::Capacity("network serve bytes"));
    }
    serve_objects_from(keys, |key| {
        let (bytes, _) = source.read_reserving(key, |len| {
            let next = size + wire::OBJECT_LENGTH_BYTES + len;
            if next > max_bytes {
                return Err(Error::Capacity("network serve bytes"));
            }
            Ok(())
        })?;
        size += wire::OBJECT_LENGTH_BYTES + bytes.len();
        Ok(bytes)
    })
}
fn serve_continuation(source: &impl Source, keys: Vec<Key>) -> Result<Message> {
    let reply = serve_objects_from(keys, |key| source.read(key))?;
    match &reply {
        Message::Reply {
            missing, deferred, ..
        } if missing.is_empty() && deferred.is_empty() => Ok(reply),
        _ => Ok(Message::Busy),
    }
}
fn serve_lineage(source: &impl Source, first: Id) -> Result<Message> {
    let mut key = Key::new(Kind::Core, first);
    let mut objects = Vec::with_capacity(LINEAGE_CORES);
    let mut missing = Vec::new();
    let mut deferred = Vec::new();
    for _ in 0..LINEAGE_CORES {
        let bytes = match source.read(key) {
            Ok(bytes) => bytes,
            Err(Error::Unavailable(_)) => {
                if objects.is_empty() {
                    missing.push(key);
                }
                break;
            }
            Err(
                Error::View | Error::NativeUnavailable(_) | Error::Capacity(_) | Error::EvaluationTime,
            ) => {
                if objects.is_empty() {
                    deferred.push(key);
                }
                break;
            }
            Err(error) => return Err(error),
        };
        let parent = wire::core_parent(key, &bytes)?;
        objects.push(Object { key, bytes });
        let Some(parent) = parent else { break };
        key = parent;
    }
    Ok(Message::Reply {
        objects,
        missing,
        deferred,
    })
}
fn serve_objects_from(
    keys: Vec<Key>,
    mut read: impl FnMut(Key) -> Result<Arc<[u8]>>,
) -> Result<Message> {
    let mut objects = Vec::new();
    let mut missing = Vec::new();
    let mut deferred = Vec::new();
    for key in keys {
        match read(key) {
            Ok(bytes) => objects.push(Object { key, bytes }),
            Err(Error::Unavailable(_)) => missing.push(key),
            Err(
                Error::Capacity(_) | Error::View | Error::NativeUnavailable(_) | Error::EvaluationTime,
            ) => deferred.push(key),
            Err(error) => return Err(error),
        }
    }
    Ok(Message::Reply {
        objects,
        missing,
        deferred,
    })
}
async fn run_peer_work<T: Send + 'static>(
    kind: grin_core::global::ChainTypes,
    work: impl FnOnce() -> T + Send + 'static,
) -> T {
    tokio::task::spawn_blocking(move || {
        grin_core::global::set_local_chain_type(kind);
        work()
    })
    .await
    .expect("pool peer work failed")
}

enum PeerTurnOutcome {
    Idle,
    Fetch(Key),
    Validated(Result<EvaluationProgress>),
}

async fn acquire_turns_async(
    session: &mut Client,
    node: &Arc<Mutex<Node>>,
    stop: &AtomicBool,
    max_turns: usize,
    kind: grin_core::global::ChainTypes,
) -> Result<usize> {
    let (mut tips, pushed) = session.handle.as_ref().unwrap().notices(session.generation);
    let noticed = !tips.is_empty();
    // Only a qualified connection can suggest a tip between state polls.
    // The hint does not update its qualification or the repair deadline.
    let use_notice = noticed
        && matches!(session.heads_refresh, HeadsRefresh::Scheduled(_))
        && session.has_live_generation()
        && session.verified_connection_async(node).await?.is_some();
    let mut staged = None;
    if let Some(pushed) = pushed.filter(|_| use_notice) {
        let tip = pushed.core.key.id;
        let node = node.clone();
        let outcome = run_peer_work(kind, move || {
            let pushed = pushed;
            check_stage_disk(&node)?;
            let stage = {
                let node = lock(&node)?;
                if node.knows_head(tip) {
                    return Ok(true);
                }
                node.prepare_push_stage(pushed.core, pushed.finder, pushed.reward_append)?
            };
            let Some(stage) = stage else { return Ok(false) };
            let checked = stage.run()?;
            lock(&node)?.finish_push_stage(checked)
        })
        .await;
        match outcome {
            Ok(true) => staged = Some(tip),
            Ok(false)
            | Err(
                Error::CandidateRejected(_) | Error::Invalid(_) | Error::Expired | Error::Future,
            ) => {
                tips.retain(|id| *id != tip);
            }
            Err(
                Error::Capacity(_)
                | Error::NativeUnavailable(_)
                | Error::EvaluationTime
                | Error::View,
            ) => {}
            Err(error) => return Err(error),
        }
    }
    if session
        .heads_refresh
        .due(Instant::now(), noticed && !use_notice)
    {
        tips = session.refresh_heads_async(stop).await?;
        if let Some(tip) = staged.filter(|tip| !tips.contains(tip)) {
            tips.push(tip);
        }
    } else if use_notice {
        let node = node.clone();
        tips = run_peer_work(kind, move || -> Result<_> {
            let node = lock(&node)?;
            let mut probe = None;
            for (index, &tip) in tips.iter().enumerate() {
                if node.knows_head(tip) {
                    continue;
                }
                probe.get_or_insert(index);
                if !node.peer_tip_is_low_priority(tip)? {
                    probe = Some(index);
                    break;
                }
            }
            if let Some(index) = probe {
                tips.swap(0, index);
            }
            // A notice may start one probe. Prefer an ordinary tip when possible.
            tips.truncate(usize::from(probe.is_some()));
            Ok(tips)
        })
        .await?;
    } else {
        tips.clear();
    }
    let preferred = tips
        .first()
        .copied()
        .or_else(|| session.observed_selection.and_then(|(_, tip)| tip));
    for tip in tips.into_iter().rev() {
        session.remember_tip(tip);
    }
    let local = node.clone();
    let mut pending = session.pending.clone();
    let (mut queue, pending) = run_peer_work(kind, move || -> Result<_> {
        let guard = lock(&local)?;
        let active = guard.acquisition_heads()?;
        let mut seen = BTreeSet::new();
        // Try this peer's selection before acquisitions from other branches.
        let mut queue: VecDeque<_> = preferred
            .into_iter()
            .chain(active)
            .chain(pending.iter().copied())
            .filter(|&tip| seen.insert(tip))
            .collect();
        queue.retain(|tip| !guard.knows_head(*tip) || guard.has_pending_native_winner(*tip));
        pending.retain(|tip| !guard.knows_head(*tip));
        Ok((queue, pending))
    })
    .await?;
    session.pending = pending;
    if let Some(cursor) = session.sync_cursor {
        if let Some(pivot) = queue.iter().position(|tip| *tip == cursor) {
            queue.rotate_left((pivot + 1) % queue.len());
        }
    }

    let mut admitted = 0;
    let started = Instant::now();
    let mut turns = 0;
    let mut requested_continuation = false;
    let mut low_priority = VecDeque::new();
    let mut used_low_turn = false;
    while let Some((tip, low)) = queue
        .pop_front()
        .map(|tip| (tip, false))
        .or_else(|| {
            if used_low_turn {
                None
            } else {
                low_priority.pop_front().map(|tip| (tip, true))
            }
        })
    {
        if stop.load(std::sync::atomic::Ordering::Acquire) {
            return Err(Error::Cancelled);
        }
        if turns >= max_turns.min(256) || started.elapsed() > Duration::from_secs(3) {
            break;
        }
        let local = node.clone();
        let outcome = run_peer_work(kind, move || -> Result<_> {
            let turn = {
                let mut guard = lock(&local)?;
                // A just-fetched core can land here again with its priority known.
                // Spend time on its branch only after the ordinary queue drains.
                if !low && guard.peer_tip_is_low_priority(tip)? {
                    return Ok(None);
                }
                guard.prepare_peer_turn(tip)?
            };
            Ok(Some(match turn {
                PeerTurn::Idle => PeerTurnOutcome::Idle,
                PeerTurn::Fetch(key) => PeerTurnOutcome::Fetch(key),
                PeerTurn::Validate(turn) => {
                    let (turn, outcome) = (*turn).run();
                    // Complete the owned turn even if the peer task is dropped.
                    PeerTurnOutcome::Validated(
                        lock(&local).and_then(|mut guard| guard.finish_turn(turn, outcome)),
                    )
                }
            }))
        })
        .await?;
        let Some(outcome) = outcome else {
            low_priority.push_back(tip);
            continue;
        };
        session.sync_cursor = Some(tip);
        turns += 1;
        let missing = match outcome {
            PeerTurnOutcome::Idle => continue,
            PeerTurnOutcome::Fetch(key) => key,
            PeerTurnOutcome::Validated(outcome) => {
                used_low_turn |= low;
                match outcome {
                    Ok(EvaluationProgress::Known) => continue,
                    Ok(EvaluationProgress::Ready(_)) => {
                        admitted += 1;
                        continue;
                    }
                    Ok(EvaluationProgress::Pending) => {
                        queue.push_back(tip);
                        tokio::task::yield_now().await;
                        continue;
                    }
                    Ok(EvaluationProgress::Missing(key)) => key,
                    Err(Error::Cancelled) => return Err(Error::Cancelled),
                    Err(Error::View) => return Err(Error::View),
                    Err(
                        Error::Capacity(_)
                        | Error::EvaluationTime
                        | Error::NativeUnavailable(_),
                    ) => {
                        continue;
                    }
                    Err(Error::CandidateRejected(_) | Error::Expired) => {
                        // The turn reads shared local material. The peer
                        // driving it may never have supplied this candidate.
                        session.pending.retain(|pending| *pending != tip);
                        continue;
                    }
                    Err(error) => return Err(error),
                }
            }
        };
        let local = node.clone();
        let address = session.address;
        let request = run_peer_work(kind, move || {
            lock(&local)?.request_missing(tip, address, missing)
        })
        .await;
        let (request, lease) = match request {
            Ok(Some(request)) => request,
            Ok(None) | Err(Error::Cancelled) => continue,
            Err(error) => return Err(error),
        };
        let continuation = matches!(request, Message::GetContinuation(_));
        if continuation && std::mem::replace(&mut requested_continuation, true) {
            continue;
        }
        used_low_turn |= low;
        let flight = session.track_bulk(&request);
        let packet = session.request_async(request, stop).await?;
        drop(flight);
        let mut origin = packet.origin;
        let (mut objects, mut absent, mut deferred) = match packet.message() {
            Message::Reply {
                objects,
                missing: absent,
                deferred,
            } => (objects, absent, deferred),
            Message::Busy => {
                lease.busy();
                continue;
            }
            Message::Tips(tips) if continuation => {
                lease.absent(lease.keys());
                if let Some(selected) = tips.first().copied() {
                    session.observed_selection = origin.map(|id| (id, Some(selected)));
                    session.remember_tip(selected);
                    queue.push_front(selected);
                }
                continue;
            }
            _ => return Err(Error::Invalid("object reply")),
        };
        if let Some(key) = lease.oversized_retry(&deferred) {
            let request = Message::Get(vec![key]);
            let _flight = session.track_bulk(&request);
            match session.request_async(request, stop).await {
                Ok(packet) => {
                    let single_origin = packet.origin;
                    if let Message::Reply {
                        objects: single,
                        missing,
                        deferred: still_deferred,
                    } = packet.message()
                    {
                        if !single.is_empty() {
                            origin = single_origin;
                        }
                        objects.extend(single);
                        absent.extend(missing);
                        deferred.retain(|&pending| pending != key);
                        deferred.extend(still_deferred);
                    }
                }
                // Keep useful batch data when a live peer cannot finish the retry.
                Err(Error::Capacity(_) | Error::PoolRpcTimeout) if session.has_live_generation() => {}
                Err(error) => return Err(error),
            }
        }
        lease.absent(&absent);
        let received_tip = objects
            .first()
            .filter(|_| continuation)
            .map_or(tip, |object| object.key.id);
        let (lease, staged) = {
            let node = node.clone();
            run_peer_work(kind, move || {
                let staged = stage_download(&node, objects, (received_tip, &lease));
                (lease, staged)
            })
            .await
        };
        let staged_tip = match staged {
            Ok(staged_tip) => staged_tip,
            Err(Error::Cancelled) if continuation => None,
            Err(Error::Cancelled) => continue,
            Err(error) => return Err(error),
        };
        let progress = staged_tip.is_some();
        // A partial reply can fill the serving allowance. Retry the rest
        // promptly when it advanced the acquisition past its blocking key.
        if !progress || deferred.contains(&lease.required()) {
            lease.deferred(&deferred);
        }
        if let Some(connection) = origin.filter(|_| progress && lease.committed()) {
            let mut route = session
                .progress
                .lock()
                .unwrap_or_else(|error| error.into_inner());
            route.download = Some((connection, Instant::now()));
        }
        drop(lease);
        if continuation && !progress {
            queue.push_back(tip);
            continue;
        }
        if let Some(staged_tip) = staged_tip {
            if continuation && staged_tip != tip {
                queue.push_back(tip);
                session.remember_tip(staged_tip);
                queue.push_front(staged_tip);
            } else {
                queue.push_back(staged_tip);
            }
        }
    }
    Ok(admitted)
}

#[cfg(test)]
#[path = "discovery_tests.rs"]
mod discovery_tests;

#[cfg(test)]
#[path = "serving_tests.rs"]
mod serving_tests;

#[cfg(test)]
mod partition_tests;
#[cfg(test)]
pub(crate) use partition_tests::synchronize_over_loopback;
