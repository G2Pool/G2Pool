use super::*;
use std::thread;
use crate::objects::{Key, Kind};
use std::net::{IpAddr, Ipv4Addr, UdpSocket};

impl Handle {
    pub(in crate::network) fn listen_port(&self) -> u16 {
        self.server.listen_port
    }
}

pub(in crate::network) fn start(
    addresses: &[SocketAddr],
    node: Arc<Mutex<Node>>,
    stop: Arc<AtomicBool>,
    max_inbound: usize,
) -> Result<(Handle, std::thread::JoinHandle<Result<()>>)> {
    let kind = super::super::partition_tests::chain_type(&node)?;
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

struct TestServer {
    address: SocketAddr,
    handle: Handle,
    stop: Arc<AtomicBool>,
    worker: Option<thread::JoinHandle<Result<()>>>,
    _dir: tempfile::TempDir,
}

impl TestServer {
    fn new(ip: IpAddr) -> Self {
        let (node, dir) = crate::node::tests::test_node(None);
        let address = vacant(ip);
        let stop = Arc::new(AtomicBool::new(false));
        let (handle, worker) =
            start(&[address], Arc::new(Mutex::new(node)), stop.clone(), 8).unwrap();
        Self {
            address,
            handle,
            stop,
            worker: Some(worker),
            _dir: dir,
        }
    }

    fn loopback() -> Self {
        Self::new(Ipv4Addr::LOCALHOST.into())
    }

    fn pool(&self) -> Id {
        self.handle.server.pool_id
    }

    fn bans(&self) -> &IpBans {
        &self.handle.server.bans
    }
}

impl Drop for TestServer {
    fn drop(&mut self) {
        self.stop.store(true, Ordering::Release);
        self.worker.take().unwrap().join().unwrap().unwrap();
    }
}

fn vacant(ip: IpAddr) -> SocketAddr {
    std::net::TcpListener::bind((ip, 0))
        .unwrap()
        .local_addr()
        .unwrap()
}

fn local_ip() -> IpAddr {
    // UDP connect selects a local interface without sending a packet.
    let socket = UdpSocket::bind("0.0.0.0:0").unwrap();
    socket
        .connect("192.0.2.15:9")
        .ok()
        .and_then(|_| socket.local_addr().ok())
        .map_or(Ipv4Addr::LOCALHOST.into(), |address| address.ip())
}

async fn closed(socket: &mut TcpStream) {
    let mut buffer = [0; 1024];
    timeout(Duration::from_secs(8), async {
        loop {
            match socket.read(&mut buffer).await {
                Ok(0) => return,
                Err(error) if error.kind() == io::ErrorKind::ConnectionReset => return,
                result => {
                    result.unwrap();
                }
            }
        }
    })
    .await
    .expect("socket remained open");
}

async fn raw_client(server: &TestServer) -> TcpStream {
    let node_id = rand::random();
    let mut socket = TcpStream::connect(server.address).await.unwrap();
    socket.write_all(&greeting(&server.pool(), node_id)).await.unwrap();
    let mut reply = [0; 52];
    socket.read_exact(&mut reply).await.unwrap();
    assert_eq!(
        reply,
        greeting(&server.pool(), server.handle.server.node_id)
    );
    let source = socket.local_addr().unwrap();
    timeout(Duration::from_secs(3), async {
        while server.handle.inbound_generation(source).is_none() {
            sleep(Duration::from_millis(1)).await;
        }
    })
    .await
    .unwrap();
    socket
}

#[tokio::test]
async fn malformed_greetings_ban_the_ip_and_close_established_connections() {
    let server = TestServer::new(local_ip());
    let ip = server.address.ip();
    let mut established = raw_client(&server).await;
    let address = established.local_addr().unwrap();
    let id = server.handle.inbound_generation(address).unwrap();
    for violation in 1..=3 {
        let mut socket = TcpStream::connect(server.address).await.unwrap();
        let mut invalid = greeting(&server.pool(), rand::random());
        invalid[0] ^= 1;
        socket.write_all(&invalid).await.unwrap();
        closed(&mut socket).await;
        if violation < 3 {
            assert!(!server.bans().contains(ip));
            assert!(server.handle.has_connection(address, id));
        }
    }

    assert_eq!(server.bans().contains(ip), !ip.is_loopback());
    if ip.is_loopback() {
        assert!(server.handle.has_connection(address, id));
    } else {
        assert_eq!(server.handle.inbound_generation(address), None);
        assert_eq!(server.handle.connected.load(Ordering::Acquire), 0);
        closed(&mut established).await;

        let mut socket = TcpStream::connect(server.address).await.unwrap();
        assert_eq!(socket.read(&mut [0; 52]).await.unwrap(), 0);
    }
}

#[tokio::test]
async fn malformed_headers_and_unmatched_or_oversized_responses_count_toward_ip_ban() {
    let server = TestServer::new(local_ip());
    let ip = server.address.ip();
    let oversized = Message::Peers(0).response_ceiling().unwrap() + 1;
    // Exercise malformed request decoding, unknown frame kind, oversized header,
    // unmatched response ID, and oversized response ceiling.
    for (kind, len, bytes, id_offset) in [
        (CONTROL_REQ, 1usize, &[0xff][..], 0u32),
        (0xff, 0, &[][..], 0),
        (BULK_RESP, u32::MAX as usize, &[][..], 0),
    ] {
        let mut socket = raw_client(&server).await;
        let (request_kind, id, _) = read_frame(&mut socket).await;
        assert_eq!(request_kind, CONTROL_REQ);
        write_header(&mut socket, kind, id.wrapping_add(id_offset), len).await;
        if !bytes.is_empty() {
            socket.write_all(bytes).await.unwrap();
        }
        closed(&mut socket).await;
    }
    assert_eq!(server.bans().contains(ip), !ip.is_loopback());

    let server = TestServer::new(local_ip());
    let ip = server.address.ip();
    for (kind, len, id_offset) in [
        (BULK_RESP, wire::FRAME, 1u32),
        (CONTROL_RESP, 1, 1),
        (CONTROL_RESP, oversized, 0),
    ] {
        let mut socket = raw_client(&server).await;
        let (request_kind, id, _) = read_frame(&mut socket).await;
        assert_eq!(request_kind, CONTROL_REQ);
        // Only the header is sent, so rejection must happen before a body read.
        write_header(&mut socket, kind, id.wrapping_add(id_offset), len).await;
        closed(&mut socket).await;
    }
    assert_eq!(server.bans().contains(ip), !ip.is_loopback());
}

async fn write_header(socket: &mut TcpStream, kind: u8, id: u32, len: usize) {
    let mut header = [0; 9];
    header[..4].copy_from_slice(&(len as u32).to_be_bytes());
    header[4..8].copy_from_slice(&id.to_be_bytes());
    header[8] = kind;
    socket.write_all(&header).await.unwrap();
}

#[tokio::test]
async fn bidirectional_control_and_bulk_rpcs_share_one_connection() {
    let left = TestServer::loopback();
    let right = TestServer::loopback();
    let owner = Arc::new(());
    let first = left
        .handle
        .request_async(right.address, None, Message::Peers(0), &owner, &left.stop)
        .await
        .unwrap();
    assert_eq!(first.origin, left.handle.dialed_generation(right.address));
    assert!(matches!(first.message(), Message::Addresses(_)));

    let (source, id) = guard(&right.handle.inbound)
        .first_key_value()
        .map(|(&address, &id)| (address, id))
        .unwrap();
    let key = Key::new(Kind::Core, [41; 32]);
    let (forward, backward) = tokio::join!(
        left.handle.request_async(
            right.address,
            None,
            Message::Get(vec![key]),
            &owner,
            &left.stop
        ),
        right.handle.request_async(
            source,
            Some(id),
            Message::Get(vec![key]),
            &owner,
            &right.stop
        ),
    );
    assert_eq!(backward.as_ref().unwrap().origin, Some(id));
    for response in [forward, backward] {
        assert!(
            matches!(response.unwrap().message(), Message::Reply { missing, .. } if missing == [key])
        );
    }
    right.handle.disconnect(source, id);
    assert_eq!(right.handle.inbound_generation(source), None);
    timeout(Duration::from_secs(3), async {
        while left.handle.dialed_generation(right.address).is_some() {
            sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .unwrap();
    assert!(matches!(
        right
            .handle
            .request_async(source, Some(id), Message::Heads, &owner, &right.stop)
            .await,
        Err(Error::Cancelled)
    ));
}

#[tokio::test(start_paused = true)]
async fn queued_control_preempts_bulk_and_writer_discards_expired_requests() {
    let (control, control_rx) = mpsc::channel(16);
    let (bulk, bulk_rx) = mpsc::channel(4);
    let (write, mut read) = tokio::io::duplex(256);
    bulk.try_send(Frame::new(BULK_RESP, 42, Message::Busy))
        .ok()
        .unwrap();
    control
        .try_send(Frame::new(CONTROL_RESP, 43, Message::Ack))
        .ok()
        .unwrap();
    control.try_send(Frame::new(PING, 0, None)).ok().unwrap();
    let mut expired = Frame::new(CONTROL_REQ, 44, Message::Heads);
    expired.deadline = Some(Instant::now() + CONTROL_TIMEOUT);
    assert!(control.try_send(expired).is_ok());
    tokio::time::advance(CONTROL_TIMEOUT).await;
    let mut live = Frame::new(CONTROL_REQ, 45, Message::Heads);
    live.deadline = Some(Instant::now() + CONTROL_TIMEOUT);
    assert!(control.try_send(live).is_ok());
    let task = tokio::spawn(writer(write, control_rx, bulk_rx));
    assert_eq!(read_frame(&mut read).await, (CONTROL_RESP, 43, vec![9]));
    assert_eq!(read_frame(&mut read).await, (PING, 0, vec![]));
    assert_eq!(read_frame(&mut read).await, (CONTROL_REQ, 45, vec![0]));
    assert_eq!(read_frame(&mut read).await, (BULK_RESP, 42, vec![10]));
    drop(control);
    assert_eq!(read.read(&mut [0; 1]).await.unwrap(), 0);
    task.await.unwrap().unwrap();
}

async fn read_frame(read: &mut (impl tokio::io::AsyncRead + Unpin)) -> (u8, u32, Vec<u8>) {
    let len = read.read_u32().await.unwrap() as usize;
    let id = read.read_u32().await.unwrap();
    let kind = read.read_u8().await.unwrap();
    let mut body = vec![0; len];
    read.read_exact(&mut body).await.unwrap();
    (kind, id, body)
}

#[tokio::test]
async fn late_replies_after_timeout_or_abandonment_keep_connection_open() {
    let server = TestServer::loopback();
    let mut socket = raw_client(&server).await;
    let id = *guard(&server.handle.inbound).values().next().unwrap();
    let peer = guard(&server.handle.connections)[&id].clone();

    // Answer the automatic discovery request before measuring caller flights.
    let (kind, id, _) = read_frame(&mut socket).await;
    assert_eq!(kind, CONTROL_REQ);
    write_frame(
        &mut socket,
        &Frame::new(CONTROL_RESP, id, Message::Addresses(vec![])),
    )
    .await
    .unwrap();

    // Abandon a request mid-body after the response header has been read.
    let request = tokio::spawn({
        let peer = peer.clone();
        async move { peer.request(Message::Heads).await }
    });
    let (kind, abandoned_id, body) = read_frame(&mut socket).await;
    assert_eq!((kind, body), (CONTROL_REQ, vec![0]));
    write_header(&mut socket, CONTROL_RESP, abandoned_id, 1).await;
    timeout(Duration::from_secs(3), async {
        while !guard(&peer.pending).active[&abandoned_id].reply_started {
            sleep(Duration::from_millis(1)).await;
        }
    })
    .await
    .unwrap();
    request.abort();
    assert!(request.await.unwrap_err().is_cancelled());
    socket.write_all(&[0xff]).await.unwrap();

    // Abandon a second request before its response header arrives.
    let request = tokio::spawn({
        let peer = peer.clone();
        async move { peer.request(Message::Heads).await }
    });
    let (kind, pre_header_id, body) = read_frame(&mut socket).await;
    assert_eq!((kind, body), (CONTROL_REQ, vec![0]));
    request.abort();
    assert!(request.await.unwrap_err().is_cancelled());
    write_header(&mut socket, CONTROL_RESP, pre_header_id, 1).await;
    socket.write_all(&[0xff]).await.unwrap();

    let message = Message::GetContinuation(vec![[0; 32]]);
    let ceiling = message.response_ceiling().unwrap();
    let request = tokio::spawn({
        let peer = peer.clone();
        async move { peer.request(message).await }
    });
    let (kind, expired_id, body) = read_frame(&mut socket).await;
    assert_eq!(kind, BULK_REQ);
    assert_eq!(&body[..2], &[5, 1]);
    tokio::time::pause();
    tokio::time::advance(bulk_timeout(ceiling)).await;
    assert!(matches!(request.await.unwrap(), Err(Error::PoolRpcTimeout)));
    tokio::time::resume();

    // A body that would fail decoding must be drained, including across buffer boundaries.
    let len = CONTROL + 1;
    assert!(len <= ceiling);
    write_header(&mut socket, BULK_RESP, expired_id, len).await;
    socket.write_all(&[0xff; CONTROL + 1]).await.unwrap();

    let request = tokio::spawn(async move { peer.request(Message::Heads).await });
    let (kind, live_id, body) = read_frame(&mut socket).await;
    assert_eq!((kind, body), (CONTROL_REQ, vec![0]));
    write_frame(&mut socket, &Frame::new(CONTROL_RESP, live_id, Message::Tips(vec![])))
        .await
        .unwrap();
    let reply = request.await.unwrap().unwrap();
    assert!(matches!(reply.message(), Message::Tips(tips) if tips.is_empty()));

    write_header(&mut socket, BULK_RESP, expired_id, len).await;
    closed(&mut socket).await;
}

#[test]
fn notice_inbox_record_enforces_window_boundaries() {
    let now = Instant::now();
    for (seconds, limit, spacing_ms) in [(1, 10, 0), (60, 60, 200), (600, 180, 2_000)] {
        let mut inbox = NoticeInbox::default();
        for i in 0..limit {
            assert!(inbox.record(
                vec![[i as u8; 32]],
                None,
                now + Duration::from_millis(i * spacing_ms)
            ));
        }
        let deadline = now + Duration::from_secs(seconds);
        assert!(!inbox.record(vec![[254; 32]], None, deadline - Duration::from_nanos(1)));
        assert!(inbox.record(vec![[255; 32]], None, deadline));
    }
}

#[tokio::test]
async fn share_push_and_notice_throttle_apply_to_a_connection() {
    let server = TestServer::loopback();
    let mut socket = raw_client(&server).await;
    let generation = guard(&server.handle.inbound)
        .values()
        .next()
        .copied()
        .unwrap();
    let tenth = wire::tests::share_push_fixture(0, 0);
    let throttled = match tenth.clone() {
        Message::SharePush {
            core,
            finder,
            reward_append,
            ..
        } => {
            let mut decoded: crate::codec::Core = crate::codec::decode(&core.bytes).unwrap();
            decoded.header.0[0] ^= 1;
            let key = Key::new(Kind::Core, decoded.work_id());
            let core = Object::new(key, crate::codec::encode(&decoded).unwrap()).unwrap();
            Message::SharePush {
                tips: vec![key.id],
                core,
                finder,
                reward_append,
            }
        }
        _ => unreachable!(),
    };
    let tenth_id = match &tenth {
        Message::SharePush { core, .. } => core.key.id,
        _ => unreachable!(),
    };
    let throttled_id = match &throttled {
        Message::SharePush { core, .. } => core.key.id,
        _ => unreachable!(),
    };
    assert_ne!(tenth_id, throttled_id);
    let send = async {
        for n in 0..12u32 {
            let request = match n {
                9 => tenth.clone(),
                11 => throttled.clone(),
                _ => Message::Notice(vec![[n as u8; 32]]),
            };
            write_frame(&mut socket, &Frame::new(CONTROL_REQ, 200 + n, request))
                .await
                .unwrap();
        }
        let mut acks = 0;
        while acks < 12 {
            let (kind, id, body) = read_frame(&mut socket).await;
            if kind == CONTROL_RESP && (200..212).contains(&id) && body == [9] {
                acks += 1;
            }
        }
    };
    let (woke, ()) = tokio::join!(
        server
            .handle
            .wait_for_notice_async(Some(generation), &server.stop, Duration::from_secs(2)),
        send
    );
    assert!(woke);
    let (tips, pushed) = server.handle.notices(Some(generation));
    assert_eq!(pushed.unwrap().core.key.id, tenth_id);
    assert_eq!(tips, vec![tenth_id]);
}

#[test]
fn head_notification_falls_back_when_bundle_exceeds_control_limit() {
    let base = wire::tests::share_push_fixture(116, 0)
        .encode()
        .unwrap()
        .len();
    let exact = wire::tests::share_push_fixture(116, CONTROL - base);
    for (fixture, compact) in [
        (exact, true),
        (wire::tests::share_push_fixture(128, 16), false),
    ] {
        let Message::SharePush {
            tips,
            core,
            finder,
            reward_append,
        } = fixture
        else {
            unreachable!()
        };
        let source = [core, finder, reward_append];
        let message = super::super::head_notification(tips.clone(), |key, cap| {
            let object = source.iter().find(|object| object.key == key).unwrap();
            if object.bytes.len() > cap {
                return Err(Error::Capacity("test source frame"));
            }
            Ok(object.bytes.clone())
        });
        if compact {
            assert_eq!(message.encode().unwrap().len(), CONTROL);
            assert!(matches!(message, Message::SharePush { tips: got, .. } if got == tips));
        } else {
            assert!(matches!(message, Message::Notice(got) if got == tips));
        }
    }
}
