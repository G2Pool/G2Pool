use super::{normalize, peer_interval, peers, transport, INBOUND_PEERS, OUTBOUND_PEERS};
use crate::{node::Node, Error, Result};
use std::{
    collections::HashMap,
    io,
    net::SocketAddr,
    sync::{
        atomic::{AtomicBool, Ordering},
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

struct Peer {
    address: SocketAddr,
    inbound: bool,
    open: Arc<AtomicBool>,
    started: Instant,
    task: AbortHandle,
}

struct Network {
    server: Arc<transport::Server>,
    stop: Arc<AtomicBool>,
    tasks: JoinSet<Result<()>>,
    active: HashMap<Id, Peer>,
    max_inbound: usize,
    next_rotation: Instant,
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
            max_inbound: max_inbound.min(INBOUND_PEERS),
            next_rotation: Instant::now() + peer_interval(),
        })
    }

    fn spawn(&mut self, address: SocketAddr, socket: Option<TcpStream>) {
        let inbound = socket.is_some();
        if self.stop.load(Ordering::Acquire) || self.server.bans.contains(address.ip()) {
            return;
        }
        if !inbound {
            self.server
                .peers
                .write()
                .unwrap_or_else(|e| e.into_inner())
                .attempted(address, crate::unix_now_i64());
        }
        let open = Arc::new(AtomicBool::new(true));
        let task = self.tasks.spawn(transport::run_peer(
            socket,
            address,
            self.server.clone(),
            self.stop.clone(),
            open.clone(),
        ));
        self.active.insert(
            task.id(),
            Peer {
                address,
                inbound,
                open,
                started: Instant::now(),
                task,
            },
        );
    }

    fn inbound(&mut self, socket: TcpStream, address: SocketAddr) {
        let address = normalize(address);
        let ip = address.ip();
        let inbound = || {
            self.active
                .values()
                .filter(|peer| peer.inbound && peer.open.load(Ordering::Acquire))
        };
        if inbound().count() >= self.max_inbound
            || inbound().any(|peer| peer.address == address)
            || (!ip.is_loopback()
                && (inbound().filter(|peer| peer.address.ip() == ip).count() >= 2
                    || inbound()
                        .filter(|peer| peers::route(peer.address) == peers::route(address))
                        .count()
                        >= 4))
        {
            return;
        }
        self.spawn(address, Some(socket));
    }

    fn fill(&mut self, now: Instant) {
        for peer in self.active.values() {
            if self.server.bans.contains(peer.address.ip()) {
                peer.task.abort();
            }
        }
        let outbound = || self.active.values().filter(|peer| !peer.inbound);
        let slots = OUTBOUND_PEERS.saturating_sub(outbound().count());
        let addresses: Vec<_> = outbound().map(|peer| peer.address).collect();
        if slots == 0 && now >= self.next_rotation {
            self.next_rotation = now + peer_interval();
            if let Some(victim) = outbound().min_by_key(|peer| peer.started) {
                victim.task.abort();
            }
            return;
        }
        let targets = self
            .server
            .peers
            .read()
            .unwrap_or_else(|e| e.into_inner())
            .targets(crate::unix_now_i64(), &addresses, slots);
        for address in targets {
            self.spawn(address, None);
        }
    }

    fn joined(&mut self, result: std::result::Result<(Id, Result<()>), JoinError>) -> Result<()> {
        let id = match &result {
            Ok((id, _)) => *id,
            Err(error) => error.id(),
        };
        let peer = self
            .active
            .remove(&id)
            .expect("joined unknown pool peer task");
        if !peer.inbound {
            self.server
                .verified_outbound
                .write()
                .unwrap_or_else(|e| e.into_inner())
                .retain(|&address| address != peer.address);
            if !self.stop.load(Ordering::Acquire)
                && !matches!(&result, Err(error) if error.is_cancelled())
            {
                self.server
                    .peers
                    .write()
                    .unwrap_or_else(|e| e.into_inner())
                    .outcome(peer.address, false, crate::unix_now_i64());
            }
        }
        match result {
            Ok((_, Err(error))) => log::debug!("peer {}: {error}", peer.address),
            Err(error) if !error.is_cancelled() => {
                log::error!("pool peer {} task: {error}", peer.address);
                return Err(Error::Invalid("pool peer task panicked"));
            }
            _ => {}
        }
        Ok(())
    }

    async fn supervise(
        &mut self,
        mut accepted: mpsc::Receiver<(TcpStream, SocketAddr)>,
        mut shutdown: watch::Receiver<bool>,
    ) -> Result<()> {
        let mut refill = tokio::time::interval(Duration::from_secs(1));
        refill.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        loop {
            tokio::select! {
                biased;
                _ = stopped(&mut shutdown) => return Ok(()),
                joined = self.tasks.join_next_with_id(), if !self.tasks.is_empty() => {
                    self.joined(joined.expect("nonempty pool peer set"))?;
                    self.fill(Instant::now());
                }
                _ = refill.tick() => self.fill(Instant::now()),
                accepted = accepted.recv() => {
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
        accepted: mpsc::Receiver<(TcpStream, SocketAddr)>,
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

pub(super) fn bind(address: SocketAddr) -> io::Result<std::net::TcpListener> {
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
    socket.listen(128)?;
    Ok(socket.into())
}

pub(crate) fn start_on(
    runtime: &Handle,
    addresses: &[SocketAddr],
    node: Arc<Mutex<Node>>,
    stop: Arc<AtomicBool>,
    shutdown: watch::Receiver<bool>,
    max_inbound: usize,
) -> Result<Vec<JoinHandle<Result<()>>>> {
    let listeners = addresses
        .iter()
        .copied()
        .map(bind)
        .collect::<io::Result<Vec<_>>>()?;
    start_bound_on(runtime, listeners, node, stop, shutdown, max_inbound)
}

pub(super) fn start_bound_on(
    runtime: &Handle,
    listeners: Vec<std::net::TcpListener>,
    node: Arc<Mutex<Node>>,
    stop: Arc<AtomicBool>,
    shutdown: watch::Receiver<bool>,
    max_inbound: usize,
) -> Result<Vec<JoinHandle<Result<()>>>> {
    let listen_port = listeners
        .first()
        .ok_or(Error::Invalid("pool listener address is required"))?
        .local_addr()?
        .port();
    let listeners = {
        let _runtime = runtime.enter();
        listeners
            .into_iter()
            .map(TcpListener::from_std)
            .collect::<io::Result<Vec<_>>>()?
    };
    let network = Network::new(node, stop, listen_port, max_inbound)?;
    let (accepted, receiver) = mpsc::channel(1);
    let mut workers: Vec<_> = listeners
        .into_iter()
        .map(|listener| runtime.spawn(listen(listener, accepted.clone(), shutdown.clone())))
        .collect();
    workers.push(runtime.spawn(network.run(receiver, shutdown)));
    Ok(workers)
}

#[cfg(test)]
#[path = "outbound_tests.rs"]
mod tests;
