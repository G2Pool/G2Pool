use super::{
    lock, observe_native_reorg, peer_interval, peers::route, transport, Client,
    RouteProgress, INBOUND_PEERS, OUTBOUND_PEERS, OUTBOUND_PENDING,
};
use crate::{codec::Anchor, native::Profile, node::Node, Error, Result};
#[cfg(test)]
use super::chain_type;
use super::transport::ConnectionId;
use std::{
    collections::BTreeMap,
    net::SocketAddr,
    sync::{
        atomic::{AtomicBool, Ordering},
        Arc, Mutex, RwLock,
    },
    time::{Duration, Instant},
};
use tokio::{sync::mpsc, task::JoinHandle};

const PROBE_LIFETIME: Duration = Duration::from_secs(15 * 60);
const UNRESPONSIVE_PROBE_DELAY: Duration = Duration::from_secs(5);
const RECONNECT_PROBE_DELAY: Duration = Duration::from_secs(2);
const SYNC_RETRY: Duration = Duration::from_millis(500);
const NOTICE_WAKE_INTERVAL: Duration = Duration::from_millis(100);

struct Connection {
    stop: Arc<AtomicBool>,
    worker: Option<JoinHandle<()>>,
    generation: Option<ConnectionId>,
    started: Instant,
    progress: Arc<Mutex<RouteProgress>>,
}
impl Connection {
    fn stop(&self) {
        self.stop.store(true, Ordering::Release);
    }
    fn retire(&mut self, workers: &mut Vec<JoinHandle<()>>, transport: &transport::Handle) {
        self.stop();
        transport.wake_stopped();
        workers.extend(self.worker.take());
    }
    fn route_progress(&self) -> RouteProgress {
        *self
            .progress
            .lock()
            .unwrap_or_else(|error| error.into_inner())
    }
}
fn recent(now: Instant, activity: Instant) -> bool {
    now.saturating_duration_since(activity) < transport::DEADLINE
}
impl Drop for Connection {
    fn drop(&mut self) {
        self.stop();
        if let Some(worker) = &self.worker {
            worker.abort();
        }
    }
}

async fn join_worker(worker: &mut JoinHandle<()>) {
    if let Err(error) = worker.await {
        if !error.is_cancelled() {
            log::error!("pool peer task: {error}");
        }
    }
}

type Ready = (SocketAddr, ConnectionId, Arc<AtomicBool>);

struct Connections {
    node: Arc<Mutex<Node>>,
    chain: Arc<grin_chain::Chain>,
    profile: Profile,
    last_local_anchor: Option<Anchor>,
    transport: transport::Handle,
    book: super::peers::SharedBook,
    verified_outbound: Arc<RwLock<Vec<SocketAddr>>>,
    peers: BTreeMap<SocketAddr, Connection>,
    inbound: BTreeMap<SocketAddr, Connection>,
    retired_outbound: Vec<JoinHandle<()>>,
    retired_inbound: Vec<JoinHandle<()>>,
    send: mpsc::Sender<Ready>,
    ready: mpsc::Receiver<Ready>,
    next_probe: Instant,
}
impl Connections {
    fn new(node: Arc<Mutex<Node>>, now: Instant) -> Result<Self> {
        let (chain, profile, transport, book, verified_outbound) = {
            let guard = lock(&node)?;
            let transport = guard
                .transport
                .clone()
                .ok_or(Error::Invalid("outbound transport missing"))?;
            (
                guard.chain.clone(),
                guard.profile.clone(),
                transport,
                guard.peers.clone(),
                guard.verified_outbound.clone(),
            )
        };
        let (send, ready) = mpsc::channel(OUTBOUND_PENDING);
        Ok(Self {
            node,
            chain,
            profile,
            last_local_anchor: None,
            transport,
            book,
            verified_outbound,
            peers: BTreeMap::new(),
            inbound: BTreeMap::new(),
            retired_outbound: Vec::new(),
            retired_inbound: Vec::new(),
            send,
            ready,
            next_probe: now + peer_interval(),
        })
    }

    async fn tick(&mut self, now: Instant) -> Result<()> {
        let reorg = observe_native_reorg(&self.chain, &self.profile, &mut self.last_local_anchor)
            .unwrap_or(false);
        let inbound = self
            .transport
            .inbound
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .clone();
        self.inbound.retain(|address, peer| {
            let keep = inbound.get(address) == peer.generation.as_ref();
            if !keep {
                peer.retire(&mut self.retired_inbound, &self.transport);
            }
            keep
        });
        self.peers.retain(|address, peer| {
            let keep = peer
                .worker
                .as_ref()
                .is_some_and(|worker| !worker.is_finished())
                && peer.generation.is_none_or(|generation| {
                    self.transport.dialed_generation(*address) == Some(generation)
                });
            if !keep {
                peer.retire(&mut self.retired_outbound, &self.transport);
            }
            keep
        });
        // Consume completed qualifications before expiring pending workers.
        while let Ok((address, generation, stop)) = self.ready.try_recv() {
            if stop.load(Ordering::Acquire) || !self.peers.contains_key(&address) {
                continue;
            }
            let retained = self
                .peers
                .values()
                .filter(|peer| peer.generation.is_some())
                .count();
            let previous = if retained >= OUTBOUND_PEERS {
                let retained = || {
                    self.peers
                        .iter()
                        .filter(|(_, peer)| peer.generation.is_some())
                };
                let candidate_route = route(address);
                let mut routes = BTreeMap::<_, usize>::new();
                for (address, _) in retained() {
                    *routes.entry(route(*address)).or_default() += 1;
                }
                // Stay within the represented routes without reducing their
                // diversity. Leave long replies alone until they finish.
                let replacement = retained()
                    .filter_map(|(&address, peer)| {
                        let victim_route = route(address);
                        let preserves_diversity = !routes.contains_key(&candidate_route)
                            || victim_route == candidate_route
                            || routes[&victim_route] > 1;
                        let progress = peer.route_progress();
                        if !preserves_diversity || progress.bulk_in_flight(peer.generation, now) {
                            return None;
                        }
                        let downloading = progress
                            .last_download(peer.generation)
                            .is_some_and(|last| recent(now, last));
                        let priority = (
                            victim_route == candidate_route,
                            routes[&victim_route] > 1,
                            !downloading,
                            !progress.heads_recent(peer.generation, now),
                            rand::random::<u64>(),
                        );
                        Some((priority, address, peer))
                    })
                    .max_by_key(|(priority, _, _)| *priority)
                    .map(|(_, address, peer)| (address, peer.generation.unwrap(), peer.stop.clone()));
                let Some(replacement) = replacement else {
                    self.retire_outbound(address, Some(generation));
                    continue;
                };
                Some(replacement)
            } else {
                None
            };
            let old = previous.as_ref().map(|(address, _, _)| *address);
            if self.transport.promote((address, generation), previous).await {
                if let Some(old) = old {
                    self.retire_outbound(old, None);
                }
                self.peers.get_mut(&address).unwrap().generation = Some(generation);
            } else {
                self.retire_outbound(address, Some(generation));
            }
        }
        let mut expired = Vec::new();
        for (&address, peer) in self
            .peers
            .iter()
            .filter(|(_, peer)| peer.generation.is_none())
        {
            let generation = self.transport.dialed_generation(address);
            let progress = peer.route_progress();
            let download = progress.last_download(generation);
            let in_flight = progress.bulk_in_flight(generation, now);
            let active = recent(now, download.unwrap_or(peer.started)) || in_flight;
            if active && now.saturating_duration_since(peer.started) < PROBE_LIFETIME {
                continue;
            }
            expired.push((address, generation, progress.heads_busy(generation)));
        }
        for &(address, generation, _) in &expired {
            self.retire_outbound(address, generation);
        }
        if !expired.is_empty() {
            let verified = self
                .peers
                .values()
                .filter(|peer| peer.generation.is_some())
                .count();
            let mut book = self.book.write().unwrap_or_else(|e| e.into_inner());
            let now = crate::unix_now_i64();
            for (address, _, busy) in expired {
                if busy {
                    book.defer_busy(address, now);
                } else {
                    book.failed(address, now, verified < OUTBOUND_PEERS);
                }
            }
        }

        for workers in [&mut self.retired_inbound, &mut self.retired_outbound] {
            for mut worker in workers.extract_if(.., |worker| worker.is_finished()) {
                join_worker(&mut worker).await;
            }
        }
        let inbound_slots =
            INBOUND_PEERS.saturating_sub(self.inbound.len() + self.retired_inbound.len());
        let arrivals: Vec<_> = inbound
            .into_iter()
            .filter(|(address, _)| !self.inbound.contains_key(address))
            .take(inbound_slots)
            .collect();
        for (address, generation) in arrivals {
            self.connect(address, now, Some(generation))?;
        }

        let verified = {
            let mut verified = self.verified_outbound.write().unwrap_or_else(|e| e.into_inner());
            verified.clear();
            verified.extend(
                self.peers
                    .iter()
                    .filter_map(|(&address, peer)| peer.generation.map(|_| address)),
            );
            verified.len()
        };
        let reconnecting = verified == 0 || (reorg && verified < OUTBOUND_PEERS);
        if reconnecting {
            self.next_probe = self.next_probe.min(now + RECONNECT_PROBE_DELAY);
        }
        let pending = self.peers.len() - verified;
        // Leave room for a replacement while a retired worker completes its
        // local validation turn. Inbound churn uses a separate worker budget.
        let worker_slots = (OUTBOUND_PEERS + 2 * OUTBOUND_PENDING)
            .saturating_sub(self.peers.len() + self.retired_outbound.len());
        let slots = OUTBOUND_PENDING.saturating_sub(pending).min(worker_slots);
        if slots == 0 {
            return Ok(());
        }
        let mut attempts = OUTBOUND_PEERS.saturating_sub(self.peers.len());
        if attempts == 0
            && pending == 0
            && !self.peers.values().any(|peer| {
                let progress = peer.route_progress();
                progress.heads_recent(peer.generation, now)
                    || progress.bulk_in_flight(peer.generation, now)
                    || progress
                        .last_download(peer.generation)
                        .is_some_and(|last| recent(now, last))
            })
        {
            // A full but unresponsive set still has room for one replacement
            // probe. Shorten the discovery interval without dropping a route.
            self.next_probe = self.next_probe.min(now + UNRESPONSIVE_PROBE_DELAY);
        }
        if now >= self.next_probe {
            self.next_probe = now
                + if reconnecting {
                    RECONNECT_PROBE_DELAY
                } else {
                    peer_interval()
                };
            attempts = attempts.max(1);
        }
        // An inbound socket can share its public IP with an independent
        // listener. Keep outbound route selection independent of inbound.
        let outbound: Vec<_> = self.peers.keys().copied().collect();
        let targets = self
            .book
            .read()
            .unwrap_or_else(|e| e.into_inner())
            .targets(crate::unix_now_i64(), &outbound, attempts.min(slots), verified == 0);
        for address in targets {
            self.connect(address, now, None)?;
        }
        Ok(())
    }

    fn retire_outbound(&mut self, address: SocketAddr, generation: Option<ConnectionId>) {
        if let Some(mut peer) = self.peers.remove(&address) {
            peer.retire(&mut self.retired_outbound, &self.transport);
        }
        if let Some(generation) = generation {
            self.transport.disconnect(address, generation);
        }
    }

    fn connect(
        &mut self,
        address: SocketAddr,
        now: Instant,
        inbound: Option<ConnectionId>,
    ) -> Result<()> {
        let pool_id = lock(&self.node)?.profile.pool_id;
        if inbound.is_none() {
            self.book
                .write()
                .unwrap_or_else(|e| e.into_inner())
                .attempted(address, crate::unix_now_i64());
        }
        let node = self.node.clone();
        let ready = self.send.clone();
        let stop = Arc::new(AtomicBool::new(false));
        let signal = stop.clone();
        let mut client = Client::new(address, pool_id);
        let transport = self.transport.clone();
        let book = self.book.clone();
        let verified_outbound = self.verified_outbound.clone();
        client.handle = Some(transport.clone());
        client.pinned_connection = inbound;
        client.generation = inbound;
        let progress = client.progress.clone();
        let worker = tokio::spawn(async move {
            let mut next_notice_wake = Instant::now();
            while !signal.load(Ordering::Acquire) && !transport.is_stopped() {
                let previous_download = client.route_progress().last_download(client.generation);
                let result = client.synchronize_async(&node, &signal).await;
                if signal.load(Ordering::Acquire) || transport.is_stopped() {
                    break;
                }
                let downloaded = client
                    .route_progress()
                    .last_download(client.generation)
                    .is_some_and(|downloaded| Some(downloaded) != previous_download);
                let verified = match result {
                    Ok(_)
                    | Err(Error::Capacity(_) | Error::EvaluationTime) => {
                        client.verified_connection(&node).ok().flatten()
                    }
                    _ => None,
                };
                if client.pinned_connection.is_none() {
                    if let Some(connection) = verified {
                        if ready
                            .try_send((address, connection, signal.clone()))
                            .is_err()
                        {
                            break;
                        }
                        client.pinned_connection = Some(connection);
                    }
                }
                if inbound.is_none() {
                    let mut book = book.write().unwrap_or_else(|e| e.into_inner());
                    let now = crate::unix_now_i64();
                    if verified.is_some() {
                        book.outcome(address, true, now);
                    } else if matches!(&result, Err(error) if !retryable(error)) {
                        let live = verified_outbound.read().unwrap_or_else(|e| e.into_inner());
                        let remaining = live.len() - usize::from(live.contains(&address));
                        book.failed(address, now, remaining < OUTBOUND_PEERS);
                    }
                }
                let idle = result.is_ok();
                match result {
                    Ok(_) if downloaded => continue,
                    Err(error) if !retryable(&error) => {
                        log::info!("peer {address}: {error}");
                        break;
                    }
                    _ => {}
                }
                // Re-enable notice wakes as soon as the cooldown ends, even
                // when the ordinary synchronization retry is still pending.
                let now = Instant::now();
                let deadline = now + SYNC_RETRY;
                let connection = client.generation.filter(|_| idle);
                if connection.is_some() && now < next_notice_wake {
                    transport
                        .wait_for_notice_async(None, &signal, next_notice_wake - now)
                        .await;
                }
                if transport
                    .wait_for_notice_async(
                        connection,
                        &signal,
                        deadline.saturating_duration_since(Instant::now()),
                    )
                    .await
                {
                    next_notice_wake = Instant::now() + NOTICE_WAKE_INTERVAL;
                }
            }
        });
        let peers = if inbound.is_some() {
            &mut self.inbound
        } else {
            &mut self.peers
        };
        peers.insert(
            address,
            Connection {
                stop,
                worker: Some(worker),
                generation: inbound,
                started: now,
                progress,
            },
        );
        Ok(())
    }

    fn stop_all(&self) {
        self.verified_outbound
            .write()
            .unwrap_or_else(|e| e.into_inner())
            .clear();
        for peer in self.peers.values().chain(self.inbound.values()) {
            peer.stop();
        }
        self.transport.wake_stopped();
    }

    async fn shutdown(&mut self) {
        self.stop_all();
        for peer in self.peers.values_mut().chain(self.inbound.values_mut()) {
            if let Some(worker) = &mut peer.worker {
                join_worker(worker).await;
                peer.worker = None;
            }
        }
        self.peers.clear();
        self.inbound.clear();
        for workers in [&mut self.retired_inbound, &mut self.retired_outbound] {
            while let Some(worker) = workers.last_mut() {
                join_worker(worker).await;
                workers.pop();
            }
        }
    }
}

impl Drop for Connections {
    fn drop(&mut self) {
        self.stop_all();
        for worker in self.retired_inbound.iter().chain(&self.retired_outbound) {
            worker.abort();
        }
    }
}

fn retryable(error: &Error) -> bool {
    matches!(
        error,
        Error::Capacity(_)
            | Error::EvaluationTime
            | Error::View
            | Error::Future
            | Error::Unavailable(_)
            | Error::NativeUnavailable(_)
            | Error::Cancelled
            | Error::PoolRpcTimeout
    )
}

#[cfg(test)]
fn peer_runtime(kind: grin_core::global::ChainTypes) -> std::io::Result<tokio::runtime::Runtime> {
    tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .max_blocking_threads(16)
        .thread_name("pool-peer")
        .on_thread_start(move || grin_core::global::set_local_chain_type(kind))
        .enable_all()
        .build()
}

#[cfg(test)]
pub(crate) fn maintain(node: Arc<Mutex<Node>>, stop: Arc<AtomicBool>) -> Result<()> {
    let kind = chain_type(&node)?;
    grin_core::global::set_local_chain_type(kind);
    peer_runtime(kind)?.block_on(maintain_async(node, stop))
}

pub(crate) async fn maintain_async(node: Arc<Mutex<Node>>, stop: Arc<AtomicBool>) -> Result<()> {
    let mut connections = Connections::new(node, Instant::now())?;
    let mut interval = tokio::time::interval(Duration::from_millis(100));
    interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    let result = loop {
        interval.tick().await;
        if stop.load(Ordering::Acquire) {
            break Ok(());
        }
        if let Err(error) = connections.tick(Instant::now()).await {
            break Err(error);
        }
    };
    connections.shutdown().await;
    result
}

#[cfg(test)]
#[path = "outbound_tests.rs"]
mod tests;
