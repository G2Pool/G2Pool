use super::{
    acquire_turns_async,
    bans::IpBans,
    normalize, peers,
    wire::{self, Message},
    Peer, Serving,
};
use crate::{codec::Id, node::Node, Error, Result};
use std::{
    collections::VecDeque,
    io,
    net::SocketAddr,
    sync::{
        atomic::{AtomicBool, AtomicI64, AtomicUsize, Ordering},
        Arc, Mutex, RwLock,
    },
    time::Duration,
};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::TcpStream,
    sync::{mpsc, oneshot, Notify, OwnedSemaphorePermit, Semaphore},
    time::{sleep, timeout, Instant},
};

const CONTROL_TIMEOUT: Duration = Duration::from_secs(10);
pub(crate) const DEADLINE: Duration = Duration::from_secs(40);
pub(crate) const MAX_BULK_TIMEOUT: Duration = Duration::from_secs(240);
const HANDSHAKE_TIMEOUT: Duration = Duration::from_secs(5);
const DIAL_TIMEOUT: Duration = Duration::from_secs(10);
const FEELER_TIMEOUT: Duration = Duration::from_secs(30);
const KEEPALIVE: Duration = Duration::from_secs(15);
const IDLE: Duration = Duration::from_secs(90);
const READ_PROGRESS_TIMEOUT: Duration = Duration::from_secs(10);
const WRITE_PROGRESS_TIMEOUT: Duration = Duration::from_secs(10);
const READ_CHUNK_BYTES: usize = 16 * 1024;
const MAGIC: [u8; 4] = *b"G2P1";
pub(super) const REQ: u8 = 0;
pub(super) const RESP: u8 = 1;
pub(super) const ONE_WAY: u8 = 2;
type NodeId = [u8; 16];

fn bulk_timeout(response_ceiling: usize) -> Duration {
    Duration::from_secs(10 + response_ceiling.div_ceil(16 * 1024) as u64)
        .clamp(DEADLINE, MAX_BULK_TIMEOUT)
}

pub(super) fn greeting(pool_id: &Id, node_id: NodeId) -> [u8; 52] {
    let mut bytes = [0; 52];
    bytes[..4].copy_from_slice(&MAGIC);
    bytes[4..36].copy_from_slice(pool_id);
    bytes[36..].copy_from_slice(&node_id);
    bytes
}

async fn handshake(socket: &mut TcpStream, pool_id: &Id, node_id: NodeId) -> Result<()> {
    timeout(HANDSHAKE_TIMEOUT, async {
        socket.write_all(&greeting(pool_id, node_id)).await?;
        let mut hello = [0; 52];
        socket.read_exact(&mut hello).await?;
        if hello[..4] != MAGIC {
            return Err(Error::Invalid("malformed handshake"));
        }
        if hello[4..36] != *pool_id {
            return Err(Error::Invalid("wrong pool in handshake"));
        }
        if hello[36..] == node_id {
            return Err(Error::Invalid("self-dial"));
        }
        Ok(())
    })
    .await
    .map_err(|_| Error::PoolRpcTimeout)?
}

#[derive(Default)]
struct NoticeInbox {
    tips: Vec<Id>,
    accepted: VecDeque<Instant>,
}

impl NoticeInbox {
    fn record(&mut self, tips: Vec<Id>, now: Instant) -> bool {
        while self
            .accepted
            .front()
            .is_some_and(|&at| now - at >= Duration::from_secs(1))
        {
            self.accepted.pop_front();
        }
        if self.accepted.len() >= 10 {
            return false;
        }
        self.accepted.push_back(now);
        if tips.is_empty() {
            return false;
        }
        self.tips = tips;
        true
    }
}

#[derive(Default)]
struct ControlQueue {
    notice: Option<Message>,
    peer_addrs: Option<Message>,
    ping: bool,
    pong: bool,
}

impl ControlQueue {
    fn pop(&mut self) -> Option<Message> {
        if self.pong {
            self.pong = false;
            return Some(Message::Pong);
        }
        if self.ping {
            self.ping = false;
            return Some(Message::Ping);
        }
        if let Some(message) = self.notice.take() {
            return Some(message);
        }
        self.peer_addrs.take()
    }
}

struct Frame {
    lane: u8,
    message: Message,
    // Keep the peer's bulk slot until the entire response is written.
    _bulk: Option<OwnedSemaphorePermit>,
}

struct Flight {
    request: Message,
    ceiling: usize,
    reply: oneshot::Sender<Message>,
}

pub(super) struct Connection {
    address: SocketAddr,
    pub(super) inbound: bool,
    send: mpsc::Sender<Frame>,
    control: Arc<Mutex<ControlQueue>>,
    control_wake: Arc<Notify>,
    bulk: Arc<Semaphore>,
    pending: Mutex<Option<Flight>>,
    inbox: Mutex<NoticeInbox>,
    notice: Notify,
}

impl Connection {
    fn new(
        address: SocketAddr,
        inbound: bool,
        send: mpsc::Sender<Frame>,
        control: Arc<Mutex<ControlQueue>>,
        control_wake: Arc<Notify>,
    ) -> Self {
        Self {
            address,
            inbound,
            send,
            control,
            control_wake,
            bulk: Arc::new(Semaphore::new(1)),
            pending: Mutex::default(),
            inbox: Mutex::default(),
            notice: Notify::new(),
        }
    }

    fn queue(&self, lane: u8, message: Message) -> Result<()> {
        self.send
            .try_send(Frame {
                lane,
                message,
                _bulk: None,
            })
            .map_err(|_| Error::Capacity("pool write queue"))
    }

    fn queue_notice(&self, heads: Vec<Id>) {
        self.control.lock().unwrap().notice = Some(Message::Notice(heads));
        self.control_wake.notify_one();
    }

    fn queue_peer_addrs(&self, port: u16, addresses: Vec<SocketAddr>) {
        self.control.lock().unwrap().peer_addrs = Some(Message::PeerAddrs { port, addresses });
        self.control_wake.notify_one();
    }

    fn queue_ping(&self) {
        self.control.lock().unwrap().ping = true;
        self.control_wake.notify_one();
    }

    fn queue_pong(&self) {
        self.control.lock().unwrap().pong = true;
        self.control_wake.notify_one();
    }

    pub(super) async fn request(&self, request: Message) -> Result<Message> {
        let ceiling = request.response_ceiling()?;
        let bulk = request.is_bulk();
        let (reply, receive) = oneshot::channel();
        {
            let mut pending = self.pending.lock().unwrap();
            if pending.is_some() {
                return Err(Error::Invalid("concurrent peer request"));
            }
            *pending = Some(Flight {
                request: request.clone(),
                ceiling,
                reply,
            });
        }
        self.queue(REQ, request)?;
        // The synchronization future returns on timeout, closing the entire
        // socket. There is no way to distinguish an abandoned reply from a new one.
        timeout(
            if bulk {
                bulk_timeout(ceiling)
            } else {
                CONTROL_TIMEOUT
            },
            receive,
        )
        .await
        .map_err(|_| Error::PoolRpcTimeout)?
        .map_err(|_| Error::Cancelled)
    }

    fn reply_limits(&self, len: usize) -> Result<(usize, Duration)> {
        let pending = self.pending.lock().unwrap();
        let flight = pending
            .as_ref()
            .ok_or(Error::Invalid("unmatched pool response"))?;
        Ok(if flight.request.is_bulk() {
            (flight.ceiling.min(wire::FRAME), bulk_timeout(len))
        } else {
            (flight.ceiling.min(wire::CONTROL), CONTROL_TIMEOUT)
        })
    }

    pub(super) fn notices(&self) -> Vec<Id> {
        std::mem::take(&mut self.inbox.lock().unwrap().tips)
    }
}

pub(super) struct Server {
    node: Arc<Mutex<Node>>,
    node_id: NodeId,
    pub(super) peers: peers::SharedBook,
    pub(super) bans: IpBans,
    listen_port: u16,
    pub(super) data: Arc<Serving>,
    serving: Arc<Semaphore>,
    connected: Arc<AtomicUsize>,
    pub(super) verified_outbound: Arc<RwLock<Vec<SocketAddr>>>,
}

impl Server {
    pub(super) fn new(node: Arc<Mutex<Node>>, listen_port: u16) -> Result<Self> {
        let guard = super::lock(&node)?;
        let server = Self {
            node: node.clone(),
            node_id: rand::random(),
            peers: guard.peers.clone(),
            bans: guard
                .peers
                .read()
                .unwrap_or_else(|e| e.into_inner())
                .bans
                .clone(),
            listen_port,
            data: Arc::new(Serving::new(&guard)),
            serving: Arc::new(Semaphore::new(4)),
            connected: guard.connected.clone(),
            verified_outbound: guard.verified_outbound.clone(),
        };
        Ok(server)
    }

    async fn reader(
        &self,
        peer: &Connection,
        read: impl tokio::io::AsyncRead + Unpin,
        req_tx: mpsc::Sender<Message>,
    ) -> Result<()> {
        let result = self.read_loop(peer, read, req_tx).await;
        if let Err(Error::Invalid(reason)) = &result {
            // Record the IP ban before returning and letting select! drop the socket write half.
            self.bans
                .record_protocol_violation(peer.address.ip(), reason);
        }
        result
    }

    async fn read_loop(
        &self,
        peer: &Connection,
        mut read: impl tokio::io::AsyncRead + Unpin,
        req_tx: mpsc::Sender<Message>,
    ) -> Result<()> {
        loop {
            let mut header = [0; 5];
            timeout(IDLE, read.read_exact(&mut header))
                .await
                .map_err(|_| Error::PoolRpcTimeout)??;
            let len = u32::from_be_bytes(header[..4].try_into().unwrap()) as usize;
            let lane = header[4];
            let (ceiling, duration) = match lane {
                REQ | ONE_WAY => (wire::CONTROL, CONTROL_TIMEOUT),
                RESP => peer.reply_limits(len)?,
                _ => return Err(Error::Invalid("pool frame lane")),
            };
            if len == 0 || len > ceiling {
                return Err(Error::Invalid("pool frame length"));
            }
            let payload = read_payload(&mut read, len, duration).await?;
            let message =
                Message::decode(&payload).map_err(|_| Error::Invalid("pool message decode"))?;
            match lane {
                RESP => {
                    let flight = peer
                        .pending
                        .lock()
                        .unwrap()
                        .take()
                        .ok_or(Error::Invalid("unmatched pool response"))?;
                    message.validate_reply(&flight.request)?;
                    flight.reply.send(message).map_err(|_| Error::Cancelled)?;
                }
                REQ => {
                    message.validate_request()?;
                    req_tx
                        .try_send(message)
                        .map_err(|_| Error::Invalid("pipelined pool requests"))?;
                }
                ONE_WAY => self.receive_notice(peer, message)?,
                _ => return Err(Error::Invalid("pool request lane")),
            }
        }
    }

    async fn responder(
        &self,
        peer: &Connection,
        mut requests: mpsc::Receiver<Message>,
    ) -> Result<()> {
        while let Some(request) = requests.recv().await {
            if request.is_bulk() {
                self.serve(peer, request).await?;
            } else {
                peer.queue(RESP, self.data.heads().map_or(Message::Busy, Message::Tips))?;
            }
        }
        Ok(())
    }

    fn receive_notice(&self, peer: &Connection, message: Message) -> Result<()> {
        let tips = match message {
            Message::Notice(tips) => tips,
            Message::Ping => {
                peer.queue_pong();
                return Ok(());
            }
            Message::Pong => return Ok(()),
            Message::PeerAddrs { port, addresses } => {
                if let Ok(mut book) = self.peers.try_write() {
                    if peer.inbound && port != 0 {
                        book.learn_from(SocketAddr::new(peer.address.ip(), port), peer.address);
                    }
                    for address in addresses {
                        book.learn_from(normalize(address), peer.address);
                    }
                }
                return Ok(());
            }
            _ => return Err(Error::Invalid("pool unsolicited message")),
        };
        if peer.inbox.lock().unwrap().record(tips, Instant::now()) {
            peer.notice.notify_one();
        }
        Ok(())
    }

    async fn serve(&self, peer: &Connection, request: Message) -> Result<()> {
        let Ok(bulk) = peer.bulk.clone().try_acquire_owned() else {
            return peer.queue(RESP, Message::Busy);
        };
        let message = if let Ok(permit) = self.serving.clone().try_acquire_owned() {
            let data = self.data.clone();
            super::run_peer_work(self.data.profile.network, move || {
                let _permit = permit;
                data.serve_bulk(request).unwrap_or_else(|error| {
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
                })
            })
            .await
        } else {
            Message::Busy
        };
        peer.send
            .try_send(Frame {
                lane: RESP,
                message,
                _bulk: Some(bulk),
            })
            .map_err(|_| Error::Capacity("pool write queue"))
    }

    async fn gossip(&self, peer: &Connection) -> Result<()> {
        loop {
            let addresses = self.peers.try_read().ok().map(|book| book.addresses());
            let delay = if let Some(mut addresses) = addresses {
                addresses.retain(|address| *address != peer.address);
                peer.queue_peer_addrs(self.listen_port, addresses);
                super::peer_interval()
            } else {
                Duration::from_secs(3)
            };
            sleep(delay).await;
        }
    }

    async fn broadcast(&self, peer: &Connection) -> Result<()> {
        let mut previous = Vec::new();
        loop {
            let published = self.data.heads_wake.notified();
            tokio::pin!(published);
            published.as_mut().enable();
            if let Some(heads) = self.data.heads().filter(|heads| *heads != previous) {
                peer.queue_notice(heads.clone());
                previous = heads;
            }
            published.await;
        }
    }

    async fn synchronize(
        &self,
        peer: &Connection,
        stop: &AtomicBool,
        last_useful: &AtomicI64,
        feeler: bool,
    ) -> Result<()> {
        let mut session = Peer::new(peer.address);
        let mut verified = false;
        loop {
            let outcome = acquire_turns_async(
                &mut session,
                peer,
                &self.node,
                stop,
                &self.data,
                &self.bans,
                feeler,
            )
            .await;
            // Request failures must close the socket, including a queue failure
            // after the sole response slot was allocated.
            if peer.pending.lock().unwrap().is_some() {
                return outcome.map(|_| ());
            }
            if !peer.inbound && matches!(outcome, Ok((_, true))) {
                self.peers
                    .write()
                    .unwrap_or_else(|e| e.into_inner())
                    .outcome(peer.address, true, crate::unix_now_i64());
                if feeler {
                    return Ok(());
                }
                if !verified {
                    self.verified_outbound
                        .write()
                        .unwrap_or_else(|e| e.into_inner())
                        .push(peer.address);
                    verified = true;
                }
            } else if verified
                && (session.observed_selection.is_none() || matches!(outcome, Ok((_, false))))
            {
                self.verified_outbound
                    .write()
                    .unwrap_or_else(|e| e.into_inner())
                    .retain(|&address| address != peer.address);
                verified = false;
            }
            match outcome {
                Ok((true, _)) => {
                    last_useful.store(crate::unix_now_i64(), Ordering::Relaxed);
                    continue;
                }
                Ok((false, _)) => {}
                Err(
                    Error::Capacity(_)
                    | Error::EvaluationTime
                    | Error::View
                    | Error::Future
                    | Error::Unavailable(_)
                    | Error::NativeUnavailable(_),
                ) => {
                    sleep(Duration::from_millis(500)).await;
                    continue;
                }
                Err(Error::Cancelled) if !stop.load(Ordering::Acquire) => {
                    sleep(Duration::from_millis(500)).await;
                    continue;
                }
                Err(error) => return Err(error),
            }
            tokio::select! {
                _ = peer.notice.notified() => {},
                _ = sleep(session.idle_delay(peer.inbound)) => {},
            }
        }
    }
}

struct Connected(Arc<AtomicUsize>);
impl Drop for Connected {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Ordering::Release);
    }
}

struct Open(Arc<AtomicBool>);
impl Drop for Open {
    fn drop(&mut self) {
        self.0.store(false, Ordering::Release);
    }
}

pub(super) async fn run_peer(
    socket: Option<TcpStream>,
    address: SocketAddr,
    server: Arc<Server>,
    stop: Arc<AtomicBool>,
    open: Arc<AtomicBool>,
    last_useful: Arc<AtomicI64>,
    feeler: bool,
) -> Result<()> {
    let inbound = socket.is_some();
    let mut socket = match socket {
        Some(socket) => socket,
        None => timeout(DIAL_TIMEOUT, TcpStream::connect(address))
            .await
            .map_err(|_| Error::PoolRpcTimeout)??,
    };
    // Declared after `socket` so the inbound slot is released before TCP FIN.
    let _open = Open(open);
    socket.set_nodelay(true)?;
    if let Err(error) = handshake(&mut socket, &server.data.profile.pool_id, server.node_id).await {
        if matches!(error, Error::Invalid("malformed handshake")) {
            server
                .bans
                .record_protocol_violation(address.ip(), "malformed handshake");
        }
        return Err(error);
    }
    if server.bans.contains(address.ip()) {
        return Err(Error::Capacity("peer IP banned"));
    }
    let _connected = (!feeler).then(|| {
        server.connected.fetch_add(1, Ordering::Release);
        Connected(server.connected.clone())
    });
    let (send, receive) = mpsc::channel(16);
    let (req_tx, req_rx) = mpsc::channel(2);
    let control = Arc::new(Mutex::new(ControlQueue::default()));
    let control_wake = Arc::new(Notify::new());
    let peer = Connection::new(
        address,
        inbound,
        send,
        control.clone(),
        control_wake.clone(),
    );
    let (read, write) = socket.split();
    if feeler {
        let session = async {
            tokio::select! {
                result = server.reader(&peer, read, req_tx) => result,
                result = server.responder(&peer, req_rx) => result,
                result = writer(write, receive, control, control_wake) => result,
                result = server.synchronize(&peer, &stop, &last_useful, true) => result,
            }
        };
        timeout(FEELER_TIMEOUT, session)
            .await
            .map_err(|_| Error::PoolRpcTimeout)?
    } else {
        tokio::select! {
            result = server.reader(&peer, read, req_tx) => result,
            result = server.responder(&peer, req_rx) => result,
            result = writer(write, receive, control, control_wake) => result,
            result = server.gossip(&peer) => result,
            result = server.broadcast(&peer) => result,
            result = keepalive(&peer) => result,
            result = server.synchronize(&peer, &stop, &last_useful, false) => result,
        }
    }
}

async fn read_payload(
    read: &mut (impl tokio::io::AsyncRead + Unpin),
    len: usize,
    duration: Duration,
) -> Result<Vec<u8>> {
    let deadline = Instant::now() + duration;
    let mut payload = Vec::with_capacity(len.min(READ_CHUNK_BYTES));
    while payload.len() < len {
        let start = payload.len();
        let step = (len - start).min(READ_CHUNK_BYTES);
        payload.resize(start + step, 0);
        let step_deadline = deadline.min(Instant::now() + READ_PROGRESS_TIMEOUT);
        let read_bytes =
            tokio::time::timeout_at(step_deadline, read.read(&mut payload[start..start + step]))
                .await
                .map_err(|_| Error::PoolRpcTimeout)??;
        if read_bytes == 0 {
            return Err(io::Error::from(io::ErrorKind::UnexpectedEof).into());
        }
        payload.truncate(start + read_bytes);
    }
    Ok(payload)
}

async fn keepalive(peer: &Connection) -> Result<()> {
    loop {
        sleep(KEEPALIVE).await;
        peer.queue_ping();
    }
}

async fn writer(
    mut write: impl tokio::io::AsyncWrite + Unpin,
    mut receive: mpsc::Receiver<Frame>,
    control: Arc<Mutex<ControlQueue>>,
    control_wake: Arc<Notify>,
) -> Result<()> {
    loop {
        if let Ok(frame) = receive.try_recv() {
            write_frame(&mut write, frame.lane, &frame.message).await?;
            continue;
        }
        let message = control.lock().unwrap().pop();
        if let Some(message) = message {
            write_frame(&mut write, ONE_WAY, &message).await?;
            continue;
        }
        let notified = control_wake.notified();
        tokio::pin!(notified);
        notified.as_mut().enable();
        let message = control.lock().unwrap().pop();
        if let Some(message) = message {
            write_frame(&mut write, ONE_WAY, &message).await?;
            continue;
        }
        tokio::select! {
            biased;
            frame = receive.recv() => {
                let Some(frame) = frame else { return Ok(()); };
                write_frame(&mut write, frame.lane, &frame.message).await?;
            }
            _ = notified => {}
        }
    }
}

pub(super) async fn write_frame(
    write: &mut (impl tokio::io::AsyncWrite + Unpin),
    lane: u8,
    message: &Message,
) -> Result<()> {
    let payload = message.encode()?;
    let mut header = [0; 5];
    header[..4].copy_from_slice(&(payload.len() as u32).to_be_bytes());
    header[4] = lane;
    for mut bytes in [&header[..], &payload[..]] {
        while !bytes.is_empty() {
            let written = timeout(WRITE_PROGRESS_TIMEOUT, write.write(bytes))
                .await
                .map_err(|_| Error::PoolRpcTimeout)??;
            if written == 0 {
                return Err(io::Error::from(io::ErrorKind::WriteZero).into());
            }
            bytes = &bytes[written..];
        }
    }
    Ok(())
}

#[cfg(test)]
#[path = "transport_tests.rs"]
mod tests;
