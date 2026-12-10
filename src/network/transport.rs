use super::{
    bans::IpBans,
    lock, normalize, peers,
    wire::{self, Message},
    Serving,
};
use crate::{codec::Id, node::Node, storage::Object, Error, Result};
use std::{
    collections::{BTreeMap, BTreeSet, VecDeque},
    io,
    net::{IpAddr, SocketAddr},
    sync::{
        atomic::{AtomicBool, AtomicU32, AtomicU64, AtomicUsize, Ordering},
        Arc, Mutex, MutexGuard, TryLockError, Weak,
    },
    time::Duration,
};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::{tcp::OwnedReadHalf, TcpListener, TcpStream},
    sync::{mpsc, oneshot, Notify, OwnedSemaphorePermit, Semaphore},
    time::{sleep, timeout, timeout_at, Instant},
};

pub(super) const CONTROL: usize = 8 * 1024;
pub(super) const CONTROL_TIMEOUT: Duration = Duration::from_secs(10);
pub(crate) const DEADLINE: Duration = Duration::from_secs(40);
pub(crate) const MAX_BULK_TIMEOUT: Duration = Duration::from_secs(240);
const HANDSHAKE_TIMEOUT: Duration = Duration::from_secs(5);
const DIAL_TIMEOUT: Duration = Duration::from_secs(10);
const KEEPALIVE: Duration = Duration::from_secs(15);
const IDLE: Duration = Duration::from_secs(90);
const MAX_LATE_REPLIES: usize = 32;
const MAGIC: [u8; 4] = *b"G2P1";
const CONTROL_REQ: u8 = 0;
const CONTROL_RESP: u8 = 1;
const BULK_REQ: u8 = 2;
const BULK_RESP: u8 = 3;
const PING: u8 = 4;
const PONG: u8 = 5;
type NodeId = [u8; 16];

pub(super) fn bulk_timeout(response_ceiling: usize) -> Duration {
    Duration::from_secs(10 + response_ceiling.div_ceil(16 * 1024) as u64)
        .clamp(DEADLINE, MAX_BULK_TIMEOUT)
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub(crate) struct ConnectionId(pub(crate) u64);

#[derive(Debug)]
pub(super) struct Packet {
    message: Message,
    pub(super) origin: Option<ConnectionId>,
}

impl Packet {
    pub(super) fn message(self) -> Message {
        self.message
    }
}

fn guard<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(|error| error.into_inner())
}

fn greeting(pool_id: &Id, node_id: NodeId) -> [u8; 52] {
    let mut bytes = [0; 52];
    bytes[..4].copy_from_slice(&MAGIC);
    bytes[4..36].copy_from_slice(pool_id);
    bytes[36..].copy_from_slice(&node_id);
    bytes
}

#[derive(Debug, thiserror::Error)]
enum HandshakeError {
    #[error("malformed handshake")]
    Malformed,
    #[error("wrong pool in handshake")]
    WrongPool,
    #[error("self-dial")]
    SelfDial,
    #[error("{0}")]
    Io(#[from] io::Error),
    #[error("handshake timed out")]
    Timeout,
}

async fn handshake(
    socket: &mut TcpStream,
    pool_id: &Id,
    node_id: NodeId,
) -> std::result::Result<(), HandshakeError> {
    timeout(HANDSHAKE_TIMEOUT, async {
        socket.write_all(&greeting(pool_id, node_id)).await?;
        let mut peer_hello = [0; 52];
        socket.read_exact(&mut peer_hello).await?;
        if peer_hello[..4] != MAGIC {
            return Err(HandshakeError::Malformed);
        }
        if peer_hello[4..36] != *pool_id {
            return Err(HandshakeError::WrongPool);
        }
        if peer_hello[36..] == node_id {
            return Err(HandshakeError::SelfDial);
        }
        Ok(())
    })
    .await
    .map_err(|_| HandshakeError::Timeout)?
}

async fn dial(address: SocketAddr, pool_id: Id, node_id: NodeId) -> Result<TcpStream> {
    let mut socket = TcpStream::connect(address).await?;
    socket.set_nodelay(true)?;
    handshake(&mut socket, &pool_id, node_id).await.map_err(|error| match error {
        HandshakeError::Malformed => Error::Invalid("malformed handshake"),
        HandshakeError::WrongPool => Error::Invalid("wrong pool in handshake"),
        HandshakeError::SelfDial => Error::Invalid("self-dial"),
        HandshakeError::Io(error) => error.into(),
        HandshakeError::Timeout => Error::PoolRpcTimeout,
    })?;
    Ok(socket)
}

#[derive(Default)]
struct NoticeInbox {
    tips: Vec<Id>,
    pushed: Option<PushedShare>,
    accepted: VecDeque<Instant>,
}

pub(super) struct PushedShare {
    pub(super) core: Object,
    pub(super) finder: Object,
    pub(super) reward_append: Object,
}

impl NoticeInbox {
    fn record(&mut self, tips: Vec<Id>, pushed: Option<PushedShare>, now: Instant) -> bool {
        const WINDOWS: [(u64, usize); 3] = [(1, 10), (60, 60), (600, 180)];
        while self.accepted.front().is_some_and(|&at| now - at >= Duration::from_secs(600)) {
            self.accepted.pop_front();
        }
        let count = self.accepted.len();
        if WINDOWS.iter().any(|&(seconds, limit)| {
            count >= limit && now - self.accepted[count - limit] < Duration::from_secs(seconds)
        }) {
            return false;
        }
        self.accepted.push_back(now);
        if tips.is_empty() {
            return false;
        }
        self.tips = tips;
        self.pushed = pushed;
        true
    }
}

struct Frame {
    kind: u8,
    id: u32,
    message: Option<Message>,
    deadline: Option<Instant>,
    // Keep bulk slots reserved until the reply is written or dropped.
    _slots: Option<(OwnedSemaphorePermit, OwnedSemaphorePermit)>,
}

impl Frame {
    fn new(kind: u8, id: u32, message: impl Into<Option<Message>>) -> Self {
        Self { kind, id, message: message.into(), deadline: None, _slots: None }
    }
}

struct Flight {
    request: Message,
    ceiling: usize,
    reply: oneshot::Sender<Result<Packet>>,
    reply_started: bool,
}

struct LateReply {
    id: u32,
    bulk: bool,
    ceiling: usize,
    until: Instant,
}

#[derive(Default)]
struct PendingRequests {
    active: BTreeMap<u32, Flight>,
    late: VecDeque<LateReply>,
}

impl PendingRequests {
    fn take_late(&mut self, id: u32) -> Option<LateReply> {
        let index = self.late.iter().position(|reply| reply.id == id)?;
        self.late.remove(index)
    }

    fn reply_is_pending(&mut self, id: u32, kind: u8, len: usize) -> Result<bool> {
        let (bulk, ceiling, pending) = if let Some(flight) = self.active.get_mut(&id) {
            flight.reply_started = true;
            (flight.request.is_bulk(), flight.ceiling, true)
        } else if let Some(reply) = self.take_late(id).filter(|reply| Instant::now() < reply.until) {
            (reply.bulk, reply.ceiling, false)
        } else {
            return Err(Error::Invalid("unmatched pool response"));
        };
        if (kind == BULK_RESP) != bulk || len > ceiling {
            return Err(Error::Invalid("pool response lane or length"));
        }
        Ok(pending)
    }
}

struct Connection {
    id: ConnectionId,
    address: SocketAddr,
    inbound: bool,
    control: mpsc::Sender<Frame>,
    bulk: mpsc::Sender<Frame>,
    serving: Arc<Semaphore>,
    pending: Mutex<PendingRequests>,
    next_request: AtomicU32,
    closed: AtomicBool,
    close: Notify,
    inbox: Mutex<NoticeInbox>,
    notice: Arc<Notify>,
}

struct Pending<'a>(&'a Connection, u32);
impl Drop for Pending<'_> {
    fn drop(&mut self) {
        let mut pending = guard(&self.0.pending);
        if let Some(flight) = pending.active.remove(&self.1).filter(|flight| !flight.reply_started) {
            if pending.late.len() == MAX_LATE_REPLIES {
                pending.late.pop_front();
            }
            pending.late.push_back(LateReply {
                id: self.1,
                bulk: flight.request.is_bulk(),
                ceiling: flight.ceiling,
                // A preceding bulk frame can delay this reply.
                until: Instant::now() + MAX_BULK_TIMEOUT,
            });
        }
    }
}

impl Connection {
    async fn request(&self, message: Message) -> Result<Packet> {
        let ceiling = message.response_ceiling()?;
        if message.request_size()? > CONTROL {
            return Err(Error::Capacity("pool request frame"));
        }
        let bulk = message.is_bulk();
        let id = self.next_request.fetch_add(1, Ordering::Relaxed);
        let (reply, receive) = oneshot::channel();
        {
            let mut pending = guard(&self.pending);
            if self.closed.load(Ordering::Acquire) {
                return Err(Error::Cancelled);
            }
            if pending.active.contains_key(&id)
                || pending.active.values().filter(|f| f.request.is_bulk() == bulk).count()
                    >= if bulk { 2 } else { 16 }
            {
                return Err(Error::Capacity("peer requests"));
            }
            pending.take_late(id);
            pending.active.insert(
                id,
                Flight { request: message.clone(), ceiling, reply, reply_started: false },
            );
        }
        let _pending = Pending(self, id);
        let duration = if bulk { bulk_timeout(ceiling) } else { CONTROL_TIMEOUT };
        let deadline = Instant::now() + duration;
        let mut frame = Frame::new(if bulk { BULK_REQ } else { CONTROL_REQ }, id, message);
        frame.deadline = Some(deadline);
        timeout_at(deadline, async {
            self.control.send(frame).await.map_err(|_| Error::Cancelled)?;
            receive.await.map_err(|_| Error::Cancelled)?
        })
        .await
        .map_err(|_| Error::PoolRpcTimeout)?
    }

    fn close(&self) {
        self.closed.store(true, Ordering::Release);
        *guard(&self.pending) = PendingRequests::default();
        self.notice.notify_waiters();
        self.close.notify_one();
    }
}

#[derive(Clone)]
pub(crate) struct Handle {
    runtime: tokio::runtime::Handle,
    server: Arc<Server>,
    connections: Arc<Mutex<BTreeMap<ConnectionId, Arc<Connection>>>>,
    pub(super) inbound: Arc<Mutex<BTreeMap<SocketAddr, ConnectionId>>>,
    outbound_slots: Arc<Semaphore>,
    pub(crate) connected: Arc<AtomicUsize>,
}

impl Handle {
    fn connection(
        &self,
        address: SocketAddr,
        pinned: Option<ConnectionId>,
    ) -> Option<Arc<Connection>> {
        let connections = guard(&self.connections);
        match pinned {
            Some(id) => connections.get(&id).filter(|peer| peer.address == address),
            None => connections.values().find(|peer| !peer.inbound && peer.address == address),
        }
        .filter(|peer| !peer.closed.load(Ordering::Acquire))
        .cloned()
    }

    pub(super) fn dialed_generation(&self, address: SocketAddr) -> Option<ConnectionId> {
        self.connection(normalize(address), None).map(|peer| peer.id)
    }

    #[cfg(test)]
    pub(super) fn listen_port(&self) -> u16 {
        self.server.listen_port
    }

    pub(super) fn inbound_generation(&self, address: SocketAddr) -> Option<ConnectionId> {
        guard(&self.inbound).get(&normalize(address)).copied()
    }

    pub(super) fn has_connection(&self, address: SocketAddr, id: ConnectionId) -> bool {
        self.connection(normalize(address), Some(id)).is_some()
    }

    pub(super) fn disconnect(&self, address: SocketAddr, id: ConnectionId) {
        let mut connections = guard(&self.connections);
        if connections.get(&id).is_some_and(|peer| peer.address == normalize(address)) {
            self.remove_locked(&mut connections, id);
        }
    }

    pub(super) async fn promote(
        &self,
        candidate: (SocketAddr, ConnectionId),
        previous: Option<(SocketAddr, ConnectionId, Arc<AtomicBool>)>,
    ) -> bool {
        let mut connections = guard(&self.connections);
        let (address, id) = candidate;
        if !connections.get(&id).is_some_and(|peer| {
            !peer.inbound
                && peer.address == normalize(address)
                && !peer.closed.load(Ordering::Acquire)
        }) || self.server.bans.contains(address.ip())
        {
            return false;
        }
        if let Some((address, id, stop)) = previous {
            if let Some(peer) =
                connections.get(&id).filter(|peer| peer.address == normalize(address))
            {
                let pending = guard(&peer.pending);
                if pending.active.values().any(|flight| flight.request.is_bulk()) {
                    return false;
                }
                peer.closed.store(true, Ordering::Release);
                drop(pending);
                self.remove_locked(&mut connections, id);
            }
            stop.store(true, Ordering::Release);
            self.wake_stopped();
        }
        true
    }

    fn remove_locked(
        &self,
        connections: &mut BTreeMap<ConnectionId, Arc<Connection>>,
        id: ConnectionId,
    ) {
        if let Some(peer) = connections.remove(&id) {
            peer.close();
            if peer.inbound {
                guard(&self.inbound).remove(&peer.address);
            }
            self.connected.fetch_sub(1, Ordering::Release);
            log::debug!(
                "{} peer {} disconnected",
                if peer.inbound { "inbound" } else { "outbound" },
                peer.address,
            );
        }
    }

    fn record_protocol_violation(&self, ip: IpAddr, reason: &str) {
        if !self.server.bans.record_protocol_violation(ip, reason) {
            return;
        }
        let mut connections = guard(&self.connections);
        let banned: Vec<_> = connections
            .values()
            .filter(|peer| self.server.bans.contains(peer.address.ip()))
            .map(|peer| peer.id)
            .collect();
        for id in banned {
            self.remove_locked(&mut connections, id);
        }
    }

    pub(super) fn notices(&self, id: Option<ConnectionId>) -> (Vec<Id>, Option<PushedShare>) {
        let connections = guard(&self.connections);
        id.and_then(|id| connections.get(&id)).map_or_else(Default::default, |peer| {
            let mut inbox = guard(&peer.inbox);
            (std::mem::take(&mut inbox.tips), inbox.pushed.take())
        })
    }

    pub(super) fn wake_stopped(&self) {
        self.server.shutdown.notify_waiters();
    }

    pub(super) fn is_stopped(&self) -> bool {
        self.server.stop.load(Ordering::Acquire)
    }

    async fn stopped(&self, stop: &AtomicBool) {
        loop {
            let shutdown = self.server.shutdown.notified();
            tokio::pin!(shutdown);
            shutdown.as_mut().enable();
            if self.server.stop.load(Ordering::Acquire) || stop.load(Ordering::Acquire) {
                return;
            }
            shutdown.await;
        }
    }

    pub(super) async fn wait_for_notice_async(
        &self,
        id: Option<ConnectionId>,
        stop: &AtomicBool,
        duration: Duration,
    ) -> bool {
        let peer = id.and_then(|id| guard(&self.connections).get(&id).cloned());
        let wait = async {
            let Some(peer) = peer else {
                return std::future::pending().await;
            };
            loop {
                let arrival = peer.notice.notified();
                tokio::pin!(arrival);
                arrival.as_mut().enable();
                if peer.closed.load(Ordering::Acquire) {
                    return false;
                }
                if !guard(&peer.inbox).tips.is_empty() {
                    return true;
                }
                arrival.await;
            }
        };
        tokio::select! {
            biased;
            _ = self.stopped(stop) => false,
            result = timeout(duration, wait) => !duration.is_zero() && result.unwrap_or(false),
        }
    }

    pub(super) async fn request_async(
        &self,
        address: SocketAddr,
        pinned: Option<ConnectionId>,
        message: Message,
        lifetime: &Arc<()>,
        stop: &AtomicBool,
    ) -> Result<Packet> {
        let address = normalize(address);
        if self.server.bans.contains(address.ip()) {
            return Err(Error::Capacity("peer IP banned"));
        }
        tokio::select! {
            biased;
            _ = self.stopped(stop) => Err(Error::Cancelled),
            result = async {
                let peer = match self.connection(address, pinned) {
                    Some(peer) => peer,
                    None if pinned.is_none() => self.dial_on_demand(address, Arc::downgrade(lifetime)).await?,
                    None => return Err(Error::Cancelled),
                };
                peer.request(message).await
            } => result,
        }
    }

    async fn dial_on_demand(
        &self,
        address: SocketAddr,
        owner: Weak<()>,
    ) -> Result<Arc<Connection>> {
        let (mut reply, receive) = oneshot::channel();
        let handle = self.clone();
        // The socket belongs to the transport runtime even when the caller's
        // RPC runtime is short-lived.
        self.runtime.spawn(async move {
            let result = tokio::select! {
                biased;
                _ = reply.closed() => return,
                result = timeout(DIAL_TIMEOUT, handle.connect(address, owner)) => result,
            };
            let _ = reply.send(result.map_err(|_| Error::PoolRpcTimeout).and_then(|result| result));
        });
        receive.await.map_err(|_| Error::Cancelled)?
    }

    async fn connect(&self, address: SocketAddr, owner: Weak<()>) -> Result<Arc<Connection>> {
        let gate = {
            let mut dialing = guard(&self.server.dialing);
            dialing.retain(|_, entry| entry.strong_count() > 0);
            dialing.entry(address).or_default().upgrade().unwrap_or_else(|| {
                let gate = Arc::new(tokio::sync::Mutex::new(()));
                dialing.insert(address, Arc::downgrade(&gate));
                gate
            })
        };
        let _dial = gate.lock().await;
        if self.server.bans.contains(address.ip()) {
            return Err(Error::Capacity("peer IP banned"));
        }
        if let Some(peer) = self.connection(address, None) {
            return Ok(peer);
        }
        let slot = self
            .outbound_slots
            .clone()
            .try_acquire_owned()
            .map_err(|_| Error::Capacity("outbound pool connections"))?;
        let socket = dial(address, self.server.pool_id, self.server.node_id).await?;
        if owner.strong_count() == 0 {
            return Err(Error::Cancelled);
        }
        self.attach(socket, address, false, slot)
    }

    #[cfg(test)]
    pub(super) fn request(
        &self,
        address: SocketAddr,
        pinned: Option<ConnectionId>,
        message: Message,
        lifetime: &Arc<()>,
        stop: &AtomicBool,
    ) -> Result<Packet> {
        tokio::runtime::Builder::new_current_thread()
            .enable_time()
            .build()?
            .block_on(self.request_async(address, pinned, message, lifetime, stop))
    }
}

type DialGate = Weak<tokio::sync::Mutex<()>>;

struct Server {
    pool_id: Id,
    node_id: NodeId,
    peers: peers::SharedBook,
    bans: IpBans,
    listen_port: u16,
    data: Serving,
    heads_wake: Arc<Notify>,
    stop: Arc<AtomicBool>,
    shutdown: Notify,
    chain_type: grin_core::global::ChainTypes,
    serving: Arc<Semaphore>,
    dialing: Mutex<BTreeMap<SocketAddr, DialGate>>,
}

#[cfg(test)]
pub(super) fn start(
    addresses: &[SocketAddr],
    node: Arc<Mutex<Node>>,
    stop: Arc<AtomicBool>,
    max_inbound: usize,
) -> Result<(Handle, std::thread::JoinHandle<Result<()>>)> {
    let kind = super::chain_type(&node)?;
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .max_blocking_threads(4)
        .build()?;
    let (handle, workers) = start_on(runtime.handle(), addresses, node, stop, max_inbound)?;
    let worker = std::thread::spawn(move || {
        grin_core::global::set_local_chain_type(kind);
        runtime.block_on(async {
            for worker in workers {
                worker.await.map_err(|_| Error::Invalid("pool listener panicked"))?;
            }
            Ok(())
        })
    });
    Ok((handle, worker))
}

pub(super) fn start_on(
    runtime: &tokio::runtime::Handle,
    addresses: &[SocketAddr],
    node: Arc<Mutex<Node>>,
    stop: Arc<AtomicBool>,
    max_inbound: usize,
) -> Result<(Handle, Vec<tokio::task::JoinHandle<()>>)> {
    if addresses.is_empty() {
        return Err(Error::Invalid("pool listener address is required"));
    }
    let listeners = addresses.iter().copied().map(bind).collect::<io::Result<Vec<_>>>()?;
    let listen_port = listeners[0].local_addr()?.port();
    let listeners = {
        let _runtime = runtime.enter();
        listeners.into_iter().map(TcpListener::from_std).collect::<io::Result<Vec<_>>>()?
    };
    let node_id = rand::random();

    let node = lock(&node)?;
    let server = Arc::new(Server {
        pool_id: node.profile.pool_id,
        node_id,
        peers: node.peers.clone(),
        bans: node.peers.read().unwrap_or_else(|e| e.into_inner()).bans.clone(),
        listen_port,
        data: Serving::new(&node),
        heads_wake: node.heads_wake.clone(),
        stop,
        shutdown: Notify::new(),
        chain_type: node.profile.network,
        serving: Arc::new(Semaphore::new(4)),
        dialing: Mutex::default(),
    });
    let handle = Handle {
        runtime: runtime.clone(),
        server,
        connections: Arc::default(),
        inbound: Arc::default(),
        connected: node.connected.clone(),
        outbound_slots: Arc::new(Semaphore::new(super::OUTBOUND_PEERS + super::OUTBOUND_PENDING)),
    };
    drop(node);
    let server = handle.server.clone();
    runtime.spawn(async move {
        let mut syncing = server.data.native_sync.is_syncing();
        // Grin's sync state has no notification API. Recheck it here so a
        // published head can be sent when the listener becomes ready again.
        while !server.stop.load(Ordering::Acquire) {
            sleep(Duration::from_millis(25)).await;
            let was_syncing = std::mem::replace(&mut syncing, server.data.native_sync.is_syncing());
            if was_syncing && !syncing {
                server.heads_wake.notify_waiters();
            }
        }
        server.shutdown.notify_waiters();
    });
    let admitted = Arc::new(Mutex::new(BTreeSet::new()));
    let cap = max_inbound.min(super::INBOUND_PEERS);
    let workers = listeners
        .into_iter()
        .map(|listener| {
            runtime.spawn(handle.clone().accept(listener, admitted.clone(), cap))
        })
        .collect();
    Ok((handle, workers))
}

fn bind(address: SocketAddr) -> io::Result<std::net::TcpListener> {
    use socket2::{Domain, Protocol, Socket, Type};
    let socket = Socket::new(Domain::for_address(address), Type::STREAM, Some(Protocol::TCP))?;
    if address.is_ipv6() {
        // A separate IPv4 listener may share this port.
        socket.set_only_v6(true)?;
    }
    #[cfg(unix)]
    socket.set_reuse_address(true)?;
    socket.set_nonblocking(true)?;
    socket.bind(&address.into())?;
    socket.listen(128)?;
    Ok(socket.into())
}

struct Admission(Arc<Mutex<BTreeSet<SocketAddr>>>, SocketAddr);
impl Drop for Admission {
    fn drop(&mut self) {
        guard(&self.0).remove(&self.1);
    }
}

struct Registration(Handle, Arc<Connection>);
impl Drop for Registration {
    fn drop(&mut self) {
        self.0.remove_locked(&mut guard(&self.0.connections), self.1.id);
    }
}

impl Handle {
    async fn accept(
        self,
        listener: TcpListener,
        admitted: Arc<Mutex<BTreeSet<SocketAddr>>>,
        cap: usize,
    ) {
        loop {
            let accepted = tokio::select! {
                biased;
                _ = self.stopped(&self.server.stop) => break,
                result = listener.accept() => result,
            };
            let Ok((mut socket, address)) = accepted else {
                sleep(Duration::from_millis(25)).await;
                continue;
            };
            let address = normalize(address);
            let ip = address.ip();
            if self.server.bans.contains(ip) || socket.set_nodelay(true).is_err() {
                continue;
            }
            {
                let mut active = guard(&admitted);
                if active.len() >= cap
                    || (!ip.is_loopback()
                        && (active.iter().filter(|addr| addr.ip() == ip).count() >= 2
                            || active
                                .iter()
                                .filter(|&&addr| peers::route(addr) == peers::route(address))
                                .count()
                                >= 4))
                {
                    continue;
                }
                if !active.insert(address) {
                    continue;
                }
            }
            let slot = Admission(admitted.clone(), address);
            let handle = self.clone();
            tokio::spawn(async move {
                match handshake(&mut socket, &handle.server.pool_id, handle.server.node_id).await {
                    Ok(()) => {
                        let _ = handle.attach(socket, address, true, slot);
                    }
                    Err(HandshakeError::Malformed) => {
                        handle.record_protocol_violation(ip, "malformed handshake");
                    }
                    Err(error) => log::debug!("inbound peer {address}: {error}"),
                }
            });
        }
    }

    fn attach(
        &self,
        socket: TcpStream,
        address: SocketAddr,
        inbound: bool,
        slot: impl Send + 'static,
    ) -> Result<Arc<Connection>> {
        static NEXT: AtomicU64 = AtomicU64::new(1);
        let id = ConnectionId(NEXT.fetch_add(1, Ordering::Relaxed));
        let (control, control_rx) = mpsc::channel(16);
        let (bulk, bulk_rx) = mpsc::channel(4);
        let peer = Arc::new(Connection {
            id,
            address,
            inbound,
            control,
            bulk,
            serving: Arc::new(Semaphore::new(2)),
            pending: Mutex::default(),
            next_request: AtomicU32::default(),
            closed: AtomicBool::default(),
            close: Notify::new(),
            inbox: Mutex::default(),
            notice: Arc::default(),
        });
        {
            let mut connections = guard(&self.connections);
            // A ban imposed during the handshake must also apply at registration.
            if self.server.bans.contains(address.ip()) {
                return Err(Error::Capacity("peer IP banned"));
            }
            connections.insert(id, peer.clone());
            if inbound {
                guard(&self.inbound).insert(address, id);
            }
            self.connected.fetch_add(1, Ordering::Release);
            log::debug!(
                "{} peer {address} connected",
                if inbound { "inbound" } else { "outbound" },
            );
        }
        let registration = Registration(self.clone(), peer.clone());
        self.runtime.spawn(async move {
            let (handle, peer) = (&registration.0, &registration.1);
            let (read, mut write) = socket.into_split();
            tokio::select! {
                biased;
                _ = peer.close.notified() => {},
                _ = writer(&mut write, control_rx, bulk_rx) => {},
                result = handle.reader(peer, read) => {
                    if let Err(Error::Invalid(reason)) = result {
                        handle.record_protocol_violation(address.ip(), reason);
                    }
                },
                _ = handle.gossip(peer) => {},
                _ = handle.broadcast(peer) => {},
                _ = keepalive(peer) => {},
            }
            drop(registration);
            drop(slot);
        });
        Ok(peer)
    }

    async fn reader(&self, peer: &Connection, mut read: OwnedReadHalf) -> Result<()> {
        loop {
            let mut header = [0; 9];
            timeout(IDLE, read.read_exact(&mut header))
                .await
                .map_err(|_| Error::PoolRpcTimeout)??;
            let len = u32::from_be_bytes(header[..4].try_into().unwrap()) as usize;
            let id = u32::from_be_bytes(header[4..8].try_into().unwrap());
            let kind = header[8];
            match kind {
                PING | PONG if len == 0 => {
                    if kind == PING {
                        queue(&peer.control, Frame::new(PONG, id, None))?;
                    }
                    continue;
                }
                BULK_RESP if len > 0 && len <= wire::FRAME => {}
                CONTROL_REQ | CONTROL_RESP | BULK_REQ if len > 0 && len <= CONTROL => {}
                _ => return Err(Error::Invalid("pool frame header")),
            }
            let response = matches!(kind, BULK_RESP | CONTROL_RESP);
            let deadline = if kind == BULK_RESP { bulk_timeout(len) } else { CONTROL_TIMEOUT };
            if response && !guard(&peer.pending).reply_is_pending(id, kind, len)? {
                let mut body = (&mut read).take(len as u64);
                let discarded = timeout(deadline, tokio::io::copy(&mut body, &mut tokio::io::sink()))
                    .await
                    .map_err(|_| Error::PoolRpcTimeout)??;
                if discarded != len as u64 {
                    return Err(io::Error::from(io::ErrorKind::UnexpectedEof).into());
                }
                continue;
            }
            let mut payload = vec![0; len];
            timeout(deadline, read.read_exact(&mut payload))
                .await
                .map_err(|_| Error::PoolRpcTimeout)??;
            if response && !guard(&peer.pending).active.contains_key(&id) {
                // The request ended while its reply body was being read.
                continue;
            }
            let message =
                Message::decode(&payload).map_err(|_| Error::Invalid("pool message decode"))?;
            match kind {
                BULK_RESP | CONTROL_RESP => {
                    if let Some(flight) = guard(&peer.pending).active.remove(&id) {
                        if !flight.request.accepts_tag(payload[0])
                            || message.validate_reply(&flight.request).is_err()
                        {
                            let _ = flight.reply.send(Err(Error::Invalid("pool response")));
                            return Err(Error::Invalid("pool response"));
                        }
                        let _ = flight.reply.send(Ok(Packet { message, origin: Some(peer.id) }));
                    }
                }
                BULK_REQ if message.is_bulk() && message.response_ceiling().is_ok() => {
                    self.serve(peer, id, message)?
                }
                CONTROL_REQ if !message.is_bulk() => {
                    let reply = self.control_reply(peer, message)?;
                    queue(&peer.control, Frame::new(CONTROL_RESP, id, reply))?;
                }
                _ => return Err(Error::Invalid("pool request lane")),
            }
        }
    }

    fn control_reply(&self, peer: &Connection, message: Message) -> Result<Message> {
        let (tips, pushed) = match message {
            Message::Notice(tips) => (tips, None),
            Message::SharePush { tips, core, finder, reward_append } => {
                (tips, Some(PushedShare { core, finder, reward_append }))
            }
            Message::Heads => {
                return Ok(self.server.data.heads().map_or(Message::Busy, Message::Tips));
            }
            Message::Peers(port) => return Ok(self.peer_addresses(peer, port)),
            _ => return Err(Error::Invalid("pool control request")),
        };
        if guard(&peer.inbox).record(tips, pushed, Instant::now()) {
            peer.notice.notify_one();
        }
        Ok(Message::Ack)
    }

    fn peer_addresses(&self, peer: &Connection, port: u16) -> Message {
        let mut addresses = if peer.inbound && port != 0 {
            let mut book = match self.server.peers.try_write() {
                Ok(book) => book,
                Err(TryLockError::Poisoned(error)) => error.into_inner(),
                Err(TryLockError::WouldBlock) => return Message::Busy,
            };
            book.learn_from(SocketAddr::new(peer.address.ip(), port), peer.address);
            book.addresses()
        } else {
            let book = match self.server.peers.try_read() {
                Ok(book) => book,
                Err(TryLockError::Poisoned(error)) => error.into_inner(),
                Err(TryLockError::WouldBlock) => return Message::Busy,
            };
            book.addresses()
        };
        addresses.retain(|address| *address != peer.address);
        Message::Addresses(addresses)
    }

    fn serve(&self, peer: &Connection, id: u32, message: Message) -> Result<()> {
        let slots = (
            peer.serving.clone().try_acquire_owned(),
            self.server.serving.clone().try_acquire_owned(),
        );
        let (Ok(local), Ok(global)) = slots else {
            return queue(&peer.control, Frame::new(BULK_RESP, id, Message::Busy));
        };
        let server = self.server.clone();
        let bulk = peer.bulk.clone();
        let control = peer.control.clone();
        tokio::task::spawn_blocking(move || {
            grin_core::global::set_local_chain_type(server.chain_type);
            if bulk.is_closed() {
                return;
            }
            let message = server.data.serve_bulk(message).unwrap_or_else(|error| {
                if !matches!(
                    error,
                    Error::Capacity(_)
                        | Error::View
                        | Error::NativeUnavailable(_)
                        | Error::EvaluationTime
                ) {
                    log::warn!("object serving failed locally: {error}");
                }
                Message::Busy
            });
            let mut frame = Frame::new(BULK_RESP, id, message);
            frame._slots = Some((local, global));
            let _ = if matches!(frame.message, Some(Message::Busy)) { &control } else { &bulk }
                .blocking_send(frame);
        });
        Ok(())
    }

    async fn gossip(&self, peer: &Connection) {
        loop {
            let reply = peer.request(Message::Peers(self.server.listen_port)).await;
            let book = match self.server.peers.try_write() {
                Ok(book) => Some(book),
                Err(TryLockError::Poisoned(error)) => Some(error.into_inner()),
                Err(TryLockError::WouldBlock) => None,
            };
            let delay = match (reply.map(Packet::message), book) {
                (Ok(Message::Addresses(addresses)), Some(mut book)) => {
                    for address in addresses {
                        book.learn_from(address, peer.address);
                    }
                    super::peer_interval()
                }
                _ => Duration::from_millis(rand::random_range(2_000..=4_000)),
            };
            sleep(delay).await;
        }
    }

    async fn broadcast(&self, peer: &Connection) {
        let mut previous = Vec::new();
        loop {
            let published = self.server.heads_wake.notified();
            tokio::pin!(published);
            published.as_mut().enable();
            let Some((heads, message)) = self.server.data.notification(&previous) else {
                published.await;
                continue;
            };
            if let Some(message) = message {
                match peer.request(message).await {
                    Ok(_) => {}
                    Err(Error::Capacity(_) | Error::PoolRpcTimeout) => {
                        sleep(Duration::from_millis(250)).await;
                        continue;
                    }
                    Err(_) => return,
                }
            }
            previous = heads;
        }
    }
}

fn queue(queue: &mpsc::Sender<Frame>, frame: Frame) -> Result<()> {
    queue.try_send(frame).map_err(|_| Error::Capacity("pool write queue"))
}

async fn keepalive(peer: &Connection) -> Result<()> {
    loop {
        sleep(KEEPALIVE).await;
        queue(&peer.control, Frame::new(PING, 0, None))?;
    }
}

async fn writer(
    mut write: impl tokio::io::AsyncWrite + Unpin,
    mut control: mpsc::Receiver<Frame>,
    mut bulk: mpsc::Receiver<Frame>,
) -> Result<()> {
    loop {
        let frame = tokio::select! {
            biased;
            frame = control.recv() => frame,
            frame = bulk.recv() => frame,
        };
        let Some(frame) = frame else {
            return Ok(());
        };
        // A timed-out request can be dropped before any of its frame reaches TCP.
        if frame.deadline.is_some_and(|deadline| Instant::now() >= deadline) {
            continue;
        }
        write_frame(&mut write, &frame).await?;
    }
}

async fn write_frame(
    write: &mut (impl tokio::io::AsyncWrite + Unpin),
    frame: &Frame,
) -> Result<()> {
    let reply = frame.message.as_ref().map(Message::reply_frame).transpose()?.flatten();
    let payload = if reply.is_none() {
        frame.message.as_ref().map(Message::encode).transpose()?.unwrap_or_default()
    } else {
        Vec::new()
    };
    let len = reply.as_ref().map_or(payload.len(), |reply| reply.len);
    let mut header = [0; 9];
    header[..4].copy_from_slice(&(len as u32).to_be_bytes());
    header[4..8].copy_from_slice(&frame.id.to_be_bytes());
    header[8] = frame.kind;
    let deadline = if frame.kind == BULK_RESP { bulk_timeout(len) } else { CONTROL_TIMEOUT };
    timeout(deadline, async {
        write.write_all(&header).await?;
        if let Some(reply) = &reply {
            for part in reply.parts() {
                write.write_all(part).await?;
            }
        } else {
            write.write_all(&payload).await?;
        }
        Ok(())
    })
    .await
    .map_err(|_| Error::PoolRpcTimeout)?
}

#[cfg(test)]
#[path = "transport_tests.rs"]
pub(super) mod tests;
