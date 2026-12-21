mod bans;
pub(crate) mod download;
pub mod peers;
pub(crate) mod seeds;
mod supervisor;
pub(crate) mod transport;
mod wire;
use crate::{
    codec::Id,
    consensus::EvaluationProgress,
    native::{IntrinsicWork, Work},
    node::{Node, PeerTurn, StageOrigin},
    objects::{Key, Kind, Source},
    storage::Object,
    Error, Result,
};
use std::{
    collections::{BTreeMap, BTreeSet, VecDeque},
    net::SocketAddr,
    sync::{atomic::AtomicBool, Arc, Mutex},
    time::{Duration, Instant},
};
pub use wire::Message;
pub(crate) use wire::{LINEAGE_CORES, MAX_TIPS, REQUEST_KEYS};
pub const OUTBOUND_PEERS: usize = 8;
pub const INBOUND_PEERS: usize = 128;
const HEADS_REPAIR_INTERVAL: Duration = Duration::from_secs(30);
const HEADS_RETRY_INTERVAL: Duration = Duration::from_secs(3);

pub(crate) fn default_port(network: grin_core::global::ChainTypes) -> u16 {
    if network == grin_core::global::ChainTypes::Testnet {
        13417
    } else {
        3417
    }
}

fn peer_interval() -> Duration {
    Duration::from_secs(rand::random_range(60..=120))
}

fn lock(node: &Arc<Mutex<Node>>) -> Result<std::sync::MutexGuard<'_, Node>> {
    node.lock()
        .map_err(|_| Error::Invalid("node sequencer poisoned"))
}
pub(crate) fn normalize(address: SocketAddr) -> SocketAddr {
    SocketAddr::new(address.ip().to_canonical(), address.port())
}

pub(crate) use supervisor::start_on;

#[derive(Clone, Copy)]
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

struct Peer {
    address: SocketAddr,
    heads_refresh: HeadsRefresh,
    reorg_epoch: Option<u64>,
    last_local_selected: bool,
    observed_selection: Option<Option<Id>>,
    pending: VecDeque<Id>,
    sync_cursor: Option<Id>,
    cooldowns: download::Cooldowns,
}

impl Peer {
    fn new(address: SocketAddr) -> Self {
        Self {
            address,
            heads_refresh: HeadsRefresh::Scheduled(Instant::now()),
            reorg_epoch: None,
            last_local_selected: false,
            observed_selection: None,
            pending: VecDeque::new(),
            sync_cursor: None,
            cooldowns: Default::default(),
        }
    }

    fn idle_delay(&self, inbound: bool) -> Duration {
        if !self.pending.is_empty() {
            return Duration::from_millis(500);
        }
        let (HeadsRefresh::Scheduled(at) | HeadsRefresh::Retry(at)) = self.heads_refresh;
        let until_refresh = at.saturating_duration_since(Instant::now());
        if inbound {
            until_refresh.max(Duration::from_millis(100))
        } else {
            until_refresh.min(Duration::from_secs(2))
        }
    }

    async fn refresh_heads(&mut self, connection: &transport::Connection) -> Result<Vec<Id>> {
        match connection.request(Message::Heads).await? {
            Message::Tips(tips) => {
                self.heads_refresh =
                    HeadsRefresh::Scheduled(Instant::now() + HEADS_REPAIR_INTERVAL);
                self.observed_selection = Some(tips.first().copied());
                Ok(tips)
            }
            Message::Busy => {
                self.observed_selection = None;
                self.heads_refresh = HeadsRefresh::Retry(Instant::now() + HEADS_RETRY_INTERVAL);
                Ok(vec![])
            }
            _ => Err(Error::Invalid("peer heads response")),
        }
    }
}

fn stage_download(
    node: &Arc<Mutex<Node>>,
    objects: Vec<Object>,
    checked_cores: BTreeMap<Id, IntrinsicWork>,
    download: (Id, &download::Lease),
    store_path: &std::path::Path,
) -> Result<bool> {
    if objects.is_empty() {
        return Ok(false);
    }
    if store_path.parent().is_some_and(|p| {
        fs2::available_space(p).is_ok_and(|free| free < crate::status::runtime::RESERVE)
    }) {
        return Err(Error::Capacity("disk reserve"));
    }
    let (tip, lease) = download;
    let stage = lock(node)?.prepare_staging(objects, StageOrigin::Download { tip, lease })?;
    let Some(stage) = stage else { return Ok(false) };
    let checked = stage.run_with_intrinsic(checked_cores)?;
    lock(node)?.finish_stage(checked)
}
struct Serving {
    published: Arc<std::sync::RwLock<crate::node::Published>>,
    store: crate::storage::Store,
    profile: crate::native::Profile,
    heads_wake: Arc<tokio::sync::Notify>,
    native: Arc<grin_chain::Chain>,
    native_sync: Arc<grin_chain::SyncState>,
}

impl Serving {
    fn new(node: &Node) -> Self {
        Self {
            published: node.published.clone(),
            store: node.store.clone(),
            profile: node.profile.clone(),
            heads_wake: node.heads_wake.clone(),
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

    fn serve_bulk(&self, request: Message) -> Result<Message> {
        let source = self.store.snapshot()?;
        match request {
            Message::Get(keys) => serve_keyed(&source, keys),
            Message::GetLineage(first) => serve_lineage(&source, first),
            _ => Err(Error::Invalid("bulk request")),
        }
    }
}

fn serve_keyed(source: &crate::storage::Snapshot, keys: Vec<Key>) -> Result<Message> {
    let mut size = wire::keyed_reply_base(keys.len());
    let mut objects = Vec::new();
    let mut missing = Vec::new();
    let mut deferred = Vec::new();
    for key in keys {
        let result = source.read_reserving(key, |len| {
            let next = size + wire::OBJECT_LENGTH_BYTES + len;
            // Only the first available object may exceed the normal batch budget.
            let budget = if objects.is_empty() {
                wire::FRAME
            } else {
                download::BULK_BATCH_BYTES
            };
            if next > budget {
                return Err(Error::Capacity("network serve bytes"));
            }
            Ok(())
        });
        match result {
            Ok((bytes, _)) => {
                size += wire::OBJECT_LENGTH_BYTES + bytes.len();
                objects.push(Object { key, bytes });
            }
            Err(Error::Unavailable(_)) => missing.push(key),
            Err(
                Error::Capacity(_)
                | Error::View
                | Error::NativeUnavailable(_)
                | Error::EvaluationTime,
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
                Error::View
                | Error::NativeUnavailable(_)
                | Error::Capacity(_)
                | Error::EvaluationTime,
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
    Fetch(Box<Message>, download::Lease),
    Ready,
    Pending,
    Rejected,
}

fn prepare_peer_request(
    node: &Arc<Mutex<Node>>,
    tip: Id,
    address: SocketAddr,
    cooldowns: &download::Cooldowns,
    heads_wake: &tokio::sync::Notify,
) -> Result<PeerTurnOutcome> {
    let turn = lock(node)?.prepare_peer_turn(tip)?;
    let missing = match turn {
        PeerTurn::Idle => return Ok(PeerTurnOutcome::Idle),
        PeerTurn::Fetch(key) => key,
        PeerTurn::Validate(turn) => {
            let (mut turn, outcome) = (*turn).run();
            let ready = turn.take_ready_block();
            // Complete owned validation even if the peer disconnects.
            let result = lock(node)?.finish_turn(turn, outcome);
            if let Some((chain, block)) = ready {
                crate::mining::submission::submit_journaled_winner(&chain, block);
                heads_wake.notify_waiters();
            }
            match result {
                Ok(EvaluationProgress::Known) => return Ok(PeerTurnOutcome::Idle),
                Ok(EvaluationProgress::Ready(_)) => return Ok(PeerTurnOutcome::Ready),
                Ok(EvaluationProgress::Pending) => return Ok(PeerTurnOutcome::Pending),
                Ok(EvaluationProgress::Missing(key)) => key,
                Err(Error::Capacity(_) | Error::EvaluationTime | Error::NativeUnavailable(_)) => {
                    return Ok(PeerTurnOutcome::Idle);
                }
                Err(Error::CandidateRejected(_) | Error::Expired) => {
                    return Ok(PeerTurnOutcome::Rejected);
                }
                Err(error) => return Err(error),
            }
        }
    };
    match lock(node)?.request_missing(tip, address, missing, cooldowns) {
        Ok(Some((request, lease))) => Ok(PeerTurnOutcome::Fetch(Box::new(request), lease)),
        Ok(None) | Err(Error::Cancelled) => Ok(PeerTurnOutcome::Idle),
        Err(error) => Err(error),
    }
}

fn build_peer_queue(
    guard: &Node,
    tips: Vec<Id>,
    pending: &mut VecDeque<Id>,
    observation: Option<Option<Id>>,
    probe: bool,
) -> (VecDeque<Id>, bool) {
    let tips = if probe {
        // A notice may start one probe. Task admission handles priority.
        tips.into_iter()
            .find(|&tip| !guard.knows_head(tip))
            .into_iter()
            .collect()
    } else {
        tips
    };
    let preferred = tips.first().copied().or(observation.flatten());
    let verified =
        observation.is_some_and(|tip| tip.is_none_or(|tip| guard.knows_verified_head(tip)));
    for tip in tips.into_iter().rev() {
        pending.retain(|old| *old != tip);
        pending.push_front(tip);
    }
    pending.truncate(MAX_TIPS);
    let mut seen = BTreeSet::new();
    let mut queue: VecDeque<_> = preferred
        .into_iter()
        .chain(guard.acquisition_heads())
        .chain(pending.iter().copied())
        .filter(|&tip| seen.insert(tip))
        .collect();
    queue.retain(|tip| !guard.knows_head(*tip));
    pending.retain(|tip| !guard.knows_head(*tip));
    (queue, verified)
}

async fn acquire_turns_async(
    session: &mut Peer,
    connection: &transport::Connection,
    node: &Arc<Mutex<Node>>,
    stop: &AtomicBool,
    serving: &Arc<Serving>,
    bans: &bans::IpBans,
    feeler: bool,
) -> Result<(bool, bool)> {
    let kind = serving.profile.network;
    let notice_tips = connection.notices();
    let noticed = !notice_tips.is_empty();
    let observed = session.observed_selection;
    let prev_epoch = session.reorg_epoch;
    let prev_selected = session.last_local_selected;
    let heads_refresh = session.heads_refresh;
    let local = node.clone();
    let mut pending = std::mem::take(&mut session.pending);
    let (selected, epoch, needs_refresh, queue_and_verified, pending) =
        run_peer_work(kind, move || {
            let guard = lock(&local)?;
            let selected = guard.selected_tip().is_some();
            let epoch = guard.reorg_epoch();
            let reorg = prev_epoch.is_some_and(|old| old != epoch);
            let verified = noticed
                && observed.is_some_and(|tip| tip.is_none_or(|tip| guard.knows_verified_head(tip)));
            let refresh_schedule = if (prev_selected && !selected) || reorg {
                HeadsRefresh::Scheduled(Instant::now())
            } else {
                heads_refresh
            };
            let use_notice =
                noticed && verified && matches!(refresh_schedule, HeadsRefresh::Scheduled(_));
            let needs_refresh = refresh_schedule.due(Instant::now(), noticed && !use_notice);
            let queue_and_verified = if needs_refresh {
                None
            } else {
                let tips = if use_notice { notice_tips } else { Vec::new() };
                Some(build_peer_queue(
                    &guard,
                    tips,
                    &mut pending,
                    observed,
                    use_notice,
                ))
            };
            Ok::<_, Error>((selected, epoch, needs_refresh, queue_and_verified, pending))
        })
        .await?;
    session.reorg_epoch = Some(epoch);
    session.last_local_selected = selected;
    session.pending = pending;
    let (mut queue, verified) = if let Some(ready) = queue_and_verified {
        ready
    } else {
        debug_assert!(needs_refresh);
        let tips = session.refresh_heads(connection).await?;
        let local = node.clone();
        let mut pending = std::mem::take(&mut session.pending);
        let observation = session.observed_selection;
        let (queue, verified, pending) = run_peer_work(kind, move || -> Result<_> {
            let guard = lock(&local)?;
            let (queue, verified) =
                build_peer_queue(&guard, tips, &mut pending, observation, false);
            Ok((queue, verified, pending))
        })
        .await?;
        session.pending = pending;
        (queue, verified)
    };
    if feeler && verified {
        return Ok((false, true));
    }
    if let Some(pivot) = queue
        .iter()
        .position(|tip| Some(*tip) == session.sync_cursor)
    {
        queue.rotate_left((pivot + 1) % queue.len());
    }

    let mut progress = false;
    let started = Instant::now();
    for _ in 0..256 {
        let Some(tip) = queue.pop_front() else { break };
        if stop.load(std::sync::atomic::Ordering::Acquire) {
            return Err(Error::Cancelled);
        }
        if started.elapsed() > Duration::from_secs(3) {
            break;
        }
        let local = node.clone();
        let address = session.address;
        let cooldowns = std::mem::take(&mut session.cooldowns);
        let heads_wake = serving.heads_wake.clone();
        let (cooldowns, outcome) = run_peer_work(kind, move || {
            let outcome = prepare_peer_request(&local, tip, address, &cooldowns, &heads_wake);
            (cooldowns, outcome)
        })
        .await;
        session.cooldowns = cooldowns;
        let outcome = outcome?;
        session.sync_cursor = Some(tip);
        let (request, lease) = match outcome {
            PeerTurnOutcome::Idle => continue,
            PeerTurnOutcome::Ready => {
                progress = true;
                continue;
            }
            PeerTurnOutcome::Pending => {
                queue.push_back(tip);
                tokio::task::yield_now().await;
                continue;
            }
            PeerTurnOutcome::Rejected => {
                session.pending.retain(|pending| *pending != tip);
                continue;
            }
            PeerTurnOutcome::Fetch(request, lease) => (*request, lease),
        };
        let (objects, absent, deferred) = match connection.request(request).await? {
            Message::Reply {
                objects,
                missing,
                deferred,
            } => (objects, missing, deferred),
            Message::Busy => {
                session.cooldowns.deferred(lease.keys());
                continue;
            }
            _ => return Err(Error::Invalid("object reply")),
        };
        session.cooldowns.absent(&absent);
        if objects.is_empty() {
            session.cooldowns.deferred(&deferred);
            continue;
        }
        let (lease, staged) = {
            let node = node.clone();
            let serving = serving.clone();
            let bans = bans.clone();
            run_peer_work(kind, move || {
                let mut checked_cores = BTreeMap::new();
                for object in &objects {
                    let checked = if object.key.kind == Kind::Core {
                        Work::check_intrinsic(&object.bytes, object.key.id, &serving.profile).map(
                            |core| {
                                checked_cores.insert(object.key.id, core);
                            },
                        )
                    } else {
                        Key::checked(object.key.kind, object.key.id, &object.bytes).map(drop)
                    };
                    if let Err(error) = checked {
                        if let Error::Invalid(reason) | Error::CandidateRejected(reason) = error {
                            bans.record_protocol_violation(address.ip(), reason);
                        }
                        return (lease, Err(error));
                    }
                }
                let staged = stage_download(
                    &node,
                    objects,
                    checked_cores,
                    (tip, &lease),
                    serving.store.path(),
                );
                (lease, staged)
            })
            .await
        };
        match staged {
            Ok(true) => {
                if deferred.contains(&lease.required()) {
                    session.cooldowns.deferred(&deferred);
                }
                progress = true;
                queue.push_back(tip);
            }
            Ok(false) => session.cooldowns.deferred(lease.keys()),
            Err(Error::Cancelled) => continue,
            Err(error) => return Err(error),
        }
    }
    Ok((progress, verified))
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
mod test_support;
