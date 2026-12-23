use super::{normalize, peers, transport, OUTBOUND_PEERS};
use crate::{node::Node, Error, Result};
use std::{
    cmp::Reverse,
    collections::HashMap,
    io,
    net::SocketAddr,
    sync::{
        atomic::{AtomicBool, AtomicI64, Ordering},
        Arc, Mutex,
    },
    time::{Duration, Instant},
};
use tokio::{
    net::{TcpListener, TcpStream},
    runtime::Handle,
    sync::{mpsc, watch},
    task::{AbortHandle, Id, JoinError, JoinHandle, JoinSet},
};

#[derive(Clone, Copy, PartialEq, Eq)]
enum Role {
    Inbound,
    Outbound,
    Feeler,
}

struct Peer {
    address: SocketAddr,
    role: Role,
    open: Arc<AtomicBool>,
    last_useful: Arc<AtomicI64>,
    started: Instant,
    task: AbortHandle,
}

struct InboundCandidate {
    address: SocketAddr,
    started: Instant,
    last_useful: i64,
}

fn inbound_victim(
    peers: impl IntoIterator<Item = InboundCandidate>,
    max_inbound: usize,
) -> Option<usize> {
    let mut candidates: Vec<_> = peers.into_iter().enumerate().collect();
    if candidates.len() <= 1 {
        return None;
    }
    let mut subnet_counts = HashMap::new();
    for (_, peer) in &candidates {
        *subnet_counts.entry(peers::route(peer.address)).or_insert(0) += 1;
    }

    candidates.sort_unstable_by_key(|(_, peer)| (Reverse(peer.last_useful), peer.started));
    let useful = candidates.partition_point(|(_, peer)| peer.last_useful > 0);
    let remaining = &mut candidates[useful.min(max_inbound / 8)..];
    remaining.sort_unstable_by_key(|(_, peer)| peer.started);
    remaining[remaining.len() / 2..]
        .iter()
        .max_by_key(|(_, peer)| (subnet_counts[&peers::route(peer.address)], peer.started))
        .map(|(index, _)| *index)
}

fn rotation_interval() -> Duration {
    Duration::from_secs(rand::random_range(600..=900))
}

fn feeler_interval() -> Duration {
    Duration::from_secs(rand::random_range(30..=60))
}

struct Network {
    server: Arc<transport::Server>,
    stop: Arc<AtomicBool>,
    tasks: JoinSet<Result<()>>,
    active: HashMap<Id, Peer>,
    max_inbound: usize,
    last_eviction: Option<Instant>,
    next_rotation: Instant,
    next_feeler: Instant,
}

impl Network {
    fn new(
        node: Arc<Mutex<Node>>,
        stop: Arc<AtomicBool>,
        listen_port: u16,
        max_inbound: usize,
    ) -> Result<Self> {
        let server = Arc::new(transport::Server::new(node, listen_port)?);
        Ok(Self {
            server,
            stop,
            tasks: JoinSet::new(),
            active: HashMap::new(),
            max_inbound,
            last_eviction: None,
            next_rotation: Instant::now() + rotation_interval(),
            next_feeler: Instant::now() + feeler_interval(),
        })
    }

    fn spawn(&mut self, address: SocketAddr, socket: Option<TcpStream>, role: Role) {
        if self.stop.load(Ordering::Acquire) || self.server.bans.contains(address.ip()) {
            return;
        }
        if role != Role::Inbound {
            self.server
                .peers
                .write()
                .unwrap_or_else(|e| e.into_inner())
                .attempted(address, crate::unix_now_i64());
        }
        let open = Arc::new(AtomicBool::new(true));
        let last_useful = Arc::new(AtomicI64::new(0));
        let task = self.tasks.spawn(transport::run_peer(
            socket,
            address,
            self.server.clone(),
            self.stop.clone(),
            open.clone(),
            last_useful.clone(),
            role == Role::Feeler,
        ));
        self.active.insert(
            task.id(),
            Peer {
                address,
                role,
                open,
                last_useful,
                started: Instant::now(),
                task,
            },
        );
    }

    fn inbound(&mut self, socket: TcpStream, address: SocketAddr) {
        if self.max_inbound == 0 {
            return;
        }
        let address = normalize(address);
        let ip = address.ip();
        let subnet = peers::route(address);
        let inbound = || {
            self.active
                .values()
                .filter(|peer| peer.role == Role::Inbound && peer.open.load(Ordering::Acquire))
        };
        if inbound().any(|peer| peer.address == address)
            || (!ip.is_loopback()
                && (inbound().filter(|peer| peer.address.ip() == ip).count() >= 2
                    || inbound()
                        .filter(|peer| peers::route(peer.address) == subnet)
                        .count()
                        >= 4))
        {
            return;
        }
        if inbound().count() >= self.max_inbound {
            let now = Instant::now();
            if self
                .last_eviction
                .is_some_and(|at| now.duration_since(at) < Duration::from_secs(1))
                || self.stop.load(Ordering::Acquire)
                || self.server.bans.contains(ip)
            {
                return;
            }
            let active: Vec<_> = inbound().collect();
            if active.len() >= self.max_inbound {
                let candidates = active.iter().map(|peer| InboundCandidate {
                    address: peer.address,
                    started: peer.started,
                    last_useful: peer.last_useful.load(Ordering::Relaxed),
                });
                let Some(index) = inbound_victim(candidates, self.max_inbound) else {
                    return;
                };
                let victim = active[index];
                victim.open.store(false, Ordering::Release);
                victim.task.abort();
                self.last_eviction = Some(now);
            }
        }
        self.spawn(address, Some(socket), Role::Inbound);
    }

    fn fill(&mut self, now: Instant, just_aborted: Option<SocketAddr>) {
        for peer in self.active.values() {
            if self.server.bans.contains(peer.address.ip()) {
                peer.task.abort();
            }
        }
        if self.server.data.native_sync.is_syncing() {
            return;
        }
        let slots = OUTBOUND_PEERS.saturating_sub(
            self.active
                .values()
                .filter(|peer| peer.role == Role::Outbound)
                .count(),
        );
        let mut addresses: Vec<_> = self
            .active
            .values()
            .filter(|peer| peer.role != Role::Inbound)
            .map(|peer| peer.address)
            .collect();
        let unix_now = crate::unix_now_i64();
        if slots > 0 {
            addresses.extend(just_aborted);
            let targets = self
                .server
                .peers
                .read()
                .unwrap_or_else(|e| e.into_inner())
                .targets(unix_now, &addresses, slots);
            for address in targets {
                self.spawn(address, None, Role::Outbound);
                addresses.push(address);
            }
        }
        if slots == 0 && now >= self.next_rotation {
            self.next_rotation = now + rotation_interval();
            let book = self.server.peers.read().unwrap_or_else(|e| e.into_inner());
            if !book.targets(unix_now, &addresses, 1).is_empty() {
                let verified = self
                    .server
                    .verified_outbound
                    .read()
                    .unwrap_or_else(|e| e.into_inner());
                let outbound = || {
                    self.active
                        .values()
                        .filter(|peer| peer.role == Role::Outbound)
                };
                let has_verified_non_seed = outbound().any(|peer| {
                    peer.open.load(Ordering::Acquire)
                        && verified.contains(&peer.address)
                        && !book.is_seed(peer.address)
                });
                let victim = outbound()
                    .filter(|peer| peer.open.load(Ordering::Acquire))
                    .min_by_key(|peer| {
                        let priority = if !verified.contains(&peer.address)
                            && now.duration_since(peer.started) >= Duration::from_secs(60)
                        {
                            0
                        } else if has_verified_non_seed && book.is_seed(peer.address) {
                            1
                        } else {
                            2
                        };
                        (priority, peer.started)
                    });
                if let Some(victim) = victim {
                    victim.task.abort();
                    self.next_feeler = now + feeler_interval();
                    return;
                }
            }
        }
        if now >= self.next_feeler && !self.active.values().any(|peer| peer.role == Role::Feeler) {
            self.next_feeler = now + feeler_interval();
            let target = self
                .server
                .peers
                .read()
                .unwrap_or_else(|e| e.into_inner())
                .feeler_target(unix_now, &addresses);
            if let Some(address) = target {
                self.spawn(address, None, Role::Feeler);
            }
        }
    }

    fn joined(
        &mut self,
        result: std::result::Result<(Id, Result<()>), JoinError>,
    ) -> Result<Option<SocketAddr>> {
        let id = match &result {
            Ok((id, _)) => *id,
            Err(error) => error.id(),
        };
        let peer = self
            .active
            .remove(&id)
            .expect("joined unknown pool peer task");
        let cancelled = matches!(&result, Err(error) if error.is_cancelled());
        if peer.role == Role::Outbound {
            self.server
                .verified_outbound
                .write()
                .unwrap_or_else(|e| e.into_inner())
                .retain(|&address| address != peer.address);
        }
        let failed = match peer.role {
            Role::Inbound => false,
            Role::Outbound => !cancelled,
            Role::Feeler => matches!(&result, Ok((_, Err(_)))),
        };
        if failed
            && !self.stop.load(Ordering::Acquire)
            && !self.server.data.native_sync.is_syncing()
        {
            self.server
                .peers
                .write()
                .unwrap_or_else(|e| e.into_inner())
                .outcome(peer.address, false, crate::unix_now_i64());
        }
        match result {
            Ok((_, Err(error))) => log::debug!("peer {}: {error}", peer.address),
            Err(error) if !error.is_cancelled() => {
                log::error!("pool peer {} task: {error}", peer.address);
                return Err(Error::Invalid("pool peer task panicked"));
            }
            _ => {}
        }
        Ok((peer.role == Role::Outbound && cancelled).then_some(peer.address))
    }

    async fn supervise(
        &mut self,
        mut accepted: Option<mpsc::Receiver<(TcpStream, SocketAddr)>>,
        mut shutdown: watch::Receiver<bool>,
    ) -> Result<()> {
        let mut refill = tokio::time::interval(Duration::from_secs(1));
        refill.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        loop {
            tokio::select! {
                biased;
                _ = stopped(&mut shutdown) => return Ok(()),
                joined = self.tasks.join_next_with_id(), if !self.tasks.is_empty() => {
                    let just_aborted = self.joined(joined.expect("nonempty pool peer set"))?;
                    self.fill(Instant::now(), just_aborted);
                }
                _ = refill.tick() => self.fill(Instant::now(), None),
                accepted = async {
                    match accepted.as_mut() {
                        Some(receiver) => receiver.recv().await,
                        None => std::future::pending().await,
                    }
                } => {
                    let Some((socket, address)) = accepted else {
                        if *shutdown.borrow() || shutdown.has_changed().is_err() {
                            return Ok(());
                        }
                        return Err(Error::Invalid("pool listeners stopped"));
                    };
                    self.inbound(socket, address);
                }
            }
        }
    }

    async fn run(
        mut self,
        accepted: Option<mpsc::Receiver<(TcpStream, SocketAddr)>>,
        shutdown: watch::Receiver<bool>,
    ) -> Result<()> {
        let result = self.supervise(accepted, shutdown).await;
        self.tasks.shutdown().await;
        self.server
            .verified_outbound
            .write()
            .unwrap_or_else(|e| e.into_inner())
            .clear();
        result
    }
}

pub(super) async fn stopped(shutdown: &mut watch::Receiver<bool>) {
    while !*shutdown.borrow_and_update() {
        if shutdown.changed().await.is_err() {
            break;
        }
    }
}

async fn listen(
    listener: TcpListener,
    accepted: mpsc::Sender<(TcpStream, SocketAddr)>,
    mut shutdown: watch::Receiver<bool>,
) -> Result<()> {
    let accept = async {
        loop {
            let socket = match listener.accept().await {
                Ok(socket) => socket,
                Err(error)
                    if matches!(
                        error.kind(),
                        io::ErrorKind::Interrupted
                            | io::ErrorKind::ConnectionAborted
                            | io::ErrorKind::ConnectionReset
                    ) =>
                {
                    continue
                }
                Err(error) => {
                    log::warn!("pool listener accept failed: {error}");
                    tokio::time::sleep(Duration::from_millis(50)).await;
                    continue;
                }
            };
            accepted
                .send(socket)
                .await
                .map_err(|_| Error::Invalid("pool supervisor stopped"))?;
        }
    };
    tokio::select! {
        biased;
        _ = stopped(&mut shutdown) => Ok(()),
        result = accept => match result {
            Err(Error::Invalid("pool supervisor stopped"))
                if *shutdown.borrow() || shutdown.has_changed().is_err() => Ok(()),
            result => result,
        },
    }
}

pub(crate) fn bind(address: SocketAddr) -> io::Result<std::net::TcpListener> {
    use socket2::{Domain, Protocol, Socket, Type};
    let socket = Socket::new(
        Domain::for_address(address),
        Type::STREAM,
        Some(Protocol::TCP),
    )?;
    if address.is_ipv6() {
        socket.set_only_v6(true)?;
    }
    #[cfg(unix)]
    socket.set_reuse_address(true)?;
    socket.set_nonblocking(true)?;
    socket.bind(&address.into())?;
    socket.listen(512)?;
    Ok(socket.into())
}

pub(crate) fn start_bound_on(
    runtime: &Handle,
    listeners: Vec<std::net::TcpListener>,
    node: Arc<Mutex<Node>>,
    stop: Arc<AtomicBool>,
    shutdown: watch::Receiver<bool>,
    max_inbound: usize,
) -> Result<Vec<JoinHandle<Result<()>>>> {
    let listen_port = if let Some(first) = listeners.first() {
        first.local_addr()?.port()
    } else if max_inbound == 0 {
        0
    } else {
        return Err(Error::Invalid("pool listener address is required"));
    };
    let listeners = {
        let _runtime = runtime.enter();
        listeners
            .into_iter()
            .map(TcpListener::from_std)
            .collect::<io::Result<Vec<_>>>()?
    };
    let network = Network::new(node, stop, listen_port, max_inbound)?;
    let (mut workers, receiver) = if listeners.is_empty() {
        (Vec::new(), None)
    } else {
        let (accepted, receiver) = mpsc::channel(1);
        let workers = listeners
            .into_iter()
            .map(|listener| runtime.spawn(listen(listener, accepted.clone(), shutdown.clone())))
            .collect();
        (workers, Some(receiver))
    };
    workers.push(runtime.spawn(network.run(receiver, shutdown)));
    Ok(workers)
}

#[cfg(test)]
#[path = "outbound_tests.rs"]
mod tests;
