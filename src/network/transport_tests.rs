use super::*;
use std::thread;
use crate::{
    network::head_notification,
    objects::{Key, Kind},
};
use std::net::{IpAddr, Ipv4Addr, UdpSocket};

struct TestServer {
    address: SocketAddr,
    handle: Handle,
    stop: Arc<AtomicBool>,
    worker: Option<thread::JoinHandle<Result<()>>>,
    _dir: tempfile::TempDir,
}

impl TestServer {
    fn new(ip: IpAddr) -> Self {
        let (node, _, _, dir) = crate::node::tests::setup();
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
async fn benign_handshake_exits_leave_ip_unpenalized() {
    let server = TestServer::new(local_ip());
    let ip = server.address.ip();
    let mut other = server.pool();
    other[0] ^= 1;

    let wrong_pool = greeting(&other, rand::random());
    let self_dial = greeting(&server.pool(), server.handle.server.node_id);
    for reply in [wrong_pool, self_dial] {
        let mut socket = TcpStream::connect(server.address).await.unwrap();
        socket.write_all(&reply).await.unwrap();
        closed(&mut socket).await;
        assert_eq!(server.bans().pending_violations(ip), 0);
        assert!(!server.bans().contains(ip));
    }

    let mut partial = TcpStream::connect(server.address).await.unwrap();
    partial.write_all(&MAGIC).await.unwrap();
    partial.shutdown().await.unwrap();
    closed(&mut partial).await;
    assert_eq!(server.bans().pending_violations(ip), 0);
    assert!(!server.bans().contains(ip));

    let mut stalled = TcpStream::connect(server.address).await.unwrap();
    let mut hello = [0; 52];
    stalled.read_exact(&mut hello).await.unwrap();
    closed(&mut stalled).await;
    assert_eq!(server.bans().pending_violations(ip), 0);
    assert!(!server.bans().contains(ip));
    let result = server
        .handle
        .request_async(
            server.address,
            None,
            Message::Heads,
            &Arc::new(()),
            &server.stop,
        )
        .await;
    assert!(matches!(result, Err(Error::Invalid("self-dial"))));
    assert_eq!(server.bans().pending_violations(ip), 0);
    assert!(!server.bans().contains(ip));
    assert!(server.handle.dialed_generation(server.address).is_none());
    assert_eq!(server.handle.connected.load(Ordering::Acquire), 0);
    let _valid = raw_client(&server).await;
}

#[tokio::test]
async fn malformed_greetings_ban_the_ip_and_close_established_connections() {
    let server = TestServer::new(local_ip());
    let ip = server.address.ip();
    let mut established = raw_client(&server).await;
    let address = established.local_addr().unwrap();
    let id = server.handle.inbound_generation(address).unwrap();
    for count in [1, 2, 0] {
        let mut socket = TcpStream::connect(server.address).await.unwrap();
        let mut invalid = greeting(&server.pool(), rand::random());
        invalid[0] ^= 1;
        socket.write_all(&invalid).await.unwrap();
        closed(&mut socket).await;
        assert_eq!(server.bans().pending_violations(ip), count);
        if count != 0 {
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
async fn oversized_or_malformed_frames_close_and_count_toward_ip_ban() {
    let server = TestServer::new(local_ip());
    for (kind, len, bytes, count) in [
        (BULK_RESP, u32::MAX as usize, &[][..], 1),
        (CONTROL_REQ, 1, &[0xff][..], 2),
        (0xff, 0, &[][..], 0),
    ] {
        let mut socket = raw_client(&server).await;
        write_header(&mut socket, kind, 0, len).await;
        socket.write_all(bytes).await.unwrap();
        // Only the oversized header was sent, so waiting for the body fails this test.
        closed(&mut socket).await;
        assert_eq!(server.bans().pending_violations(server.address.ip()), count);
    }
    assert_eq!(
        server.bans().contains(server.address.ip()),
        !server.address.ip().is_loopback()
    );
}

#[tokio::test]
async fn reader_bans_close_established_connections_by_mapped_ipv4_and_ipv6_prefix() {
    let server = TestServer::loopback();
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let endpoint = listener.local_addr().unwrap();
    // Register test addresses on real sockets so no external IPs need to be bound here.
    let connect = |ip: &'static str| {
        let handle = &server.handle;
        let listener = &listener;
        async move {
            let (client, (socket, source)) =
                tokio::try_join!(TcpStream::connect(endpoint), listener.accept()).unwrap();
            let address = SocketAddr::new(ip.parse().unwrap(), source.port());
            let peer = handle.attach(socket, address, false, ()).unwrap();
            (client, peer)
        }
    };

    for (offender, covered, unaffected) in [
        ("192.0.2.4", "::ffff:192.0.2.4", "192.0.2.5"),
        ("2001:db8:1:2::1", "2001:db8:1:2::2", "2001:db8:1:3::1"),
    ] {
        let (mut established, peer) = connect(covered).await;
        let (_unaffected_socket, other) = connect(unaffected).await;
        for _ in 0..3 {
            let (mut socket, _) = connect(offender).await;
            write_header(&mut socket, 0xff, 0, 0).await;
            closed(&mut socket).await;
        }

        assert!(server.bans().contains(peer.address.ip()));
        assert!(!guard(&server.handle.connections).contains_key(&peer.id));
        closed(&mut established).await;
        assert!(server.handle.has_connection(other.address, other.id));
    }
}

async fn write_header(socket: &mut TcpStream, kind: u8, id: u32, len: usize) {
    let mut header = [0; 9];
    header[..4].copy_from_slice(&(len as u32).to_be_bytes());
    header[4..8].copy_from_slice(&id.to_be_bytes());
    header[8] = kind;
    socket.write_all(&header).await.unwrap();
}

#[tokio::test]
async fn unmatched_or_oversized_responses_are_rejected_from_the_header() {
    let server = TestServer::loopback();
    for (kind, len, id_offset, violations) in [
        (BULK_RESP, wire::FRAME, 1, 1),
        (CONTROL_RESP, 1, 1, 2),
        (CONTROL_RESP, 307, 0, 0),
    ] {
        let mut socket = raw_client(&server).await;
        let (request_kind, id, _) = read_frame(&mut socket).await;
        assert_eq!(request_kind, CONTROL_REQ);

        // Withhold the body to exercise rejection before reading it.
        write_header(&mut socket, kind, id + id_offset, len).await;
        closed(&mut socket).await;
        assert_eq!(server.bans().pending_violations(server.address.ip()), violations);
    }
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

#[tokio::test]
async fn queued_control_preempts_bulk_replies() {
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
    let task = tokio::spawn(writer(write, control_rx, bulk_rx));
    assert_eq!(read_frame(&mut read).await, (CONTROL_RESP, 43, vec![9]));
    assert_eq!(read_frame(&mut read).await, (PING, 0, vec![]));
    assert_eq!(read_frame(&mut read).await, (BULK_RESP, 42, vec![10]));
    drop(control);
    task.await.unwrap().unwrap();
}

#[tokio::test(start_paused = true)]
async fn writer_discards_expired_queued_requests() {
    let (control, control_rx) = mpsc::channel(2);
    let (_bulk, bulk_rx) = mpsc::channel(1);
    let (write, mut read) = tokio::io::duplex(32);
    let mut expired = Frame::new(CONTROL_REQ, 1, Message::Heads);
    expired.deadline = Some(Instant::now() + CONTROL_TIMEOUT);
    assert!(control.try_send(expired).is_ok());

    tokio::time::advance(CONTROL_TIMEOUT).await;
    let mut live = Frame::new(CONTROL_REQ, 2, Message::Heads);
    live.deadline = Some(Instant::now() + CONTROL_TIMEOUT);
    assert!(control.try_send(live).is_ok());
    drop(control);

    writer(write, control_rx, bulk_rx).await.unwrap();
    assert_eq!(read_frame(&mut read).await, (CONTROL_REQ, 2, vec![0]));
    assert_eq!(read.read(&mut [0; 1]).await.unwrap(), 0);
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
    timeout(Duration::from_secs(3), async {
        while !guard(&peer.pending).active.is_empty() {
            sleep(Duration::from_millis(1)).await;
        }
    })
    .await
    .unwrap();

    let next = peer.next_request.load(Ordering::Relaxed);
    let key = Key::new(Kind::CouponPage, [0; 32]);
    assert!(peer.request(Message::Get(vec![key, key])).await.is_err());
    assert_eq!(peer.next_request.load(Ordering::Relaxed), next);
    assert!(guard(&peer.pending).active.is_empty());

    let request = tokio::spawn({
        let peer = peer.clone();
        async move { peer.request(Message::Heads).await }
    });
    let (kind, abandoned_id, body) = read_frame(&mut socket).await;
    assert_eq!((kind, body), (CONTROL_REQ, vec![0]));
    assert_eq!(guard(&peer.pending).active.len(), 1);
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
    assert!(guard(&peer.pending).active.is_empty());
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
    assert_eq!(guard(&peer.pending).active.len(), 1);
    tokio::time::pause();
    tokio::time::advance(bulk_timeout(ceiling)).await;
    assert!(matches!(request.await.unwrap(), Err(Error::PoolRpcTimeout)));
    tokio::time::resume();
    assert!(guard(&peer.pending).active.is_empty());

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
    assert_eq!(server.bans().pending_violations(server.address.ip()), 0);

    write_header(&mut socket, BULK_RESP, expired_id, len).await;
    closed(&mut socket).await;
    assert_eq!(server.bans().pending_violations(server.address.ip()), 1);
}

#[tokio::test]
async fn abandoning_a_dial_releases_the_socket() {
    let server = TestServer::loopback();
    let target = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = target.local_addr().unwrap();
    let handle = server.handle.clone();
    let stop = server.stop.clone();
    let request = tokio::spawn(async move {
        handle
            .request_async(address, None, Message::Heads, &Arc::new(()), &stop)
            .await
    });
    let (mut socket, _) = target.accept().await.unwrap();
    request.abort();
    assert!(request.await.unwrap_err().is_cancelled());
    closed(&mut socket).await;
    assert!(server.handle.dialed_generation(address).is_none());
}

#[test]
fn failed_bind_releases_earlier_listeners() {
    let (node, _, _, _dir) = crate::node::tests::setup();
    let node = Arc::new(Mutex::new(node));
    let occupied = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let first = vacant(Ipv4Addr::LOCALHOST.into());
    let result = start(
        &[first, occupied.local_addr().unwrap()],
        node,
        Arc::default(),
        8,
    );
    assert!(matches!(result, Err(Error::Io(error)) if error.kind() == io::ErrorKind::AddrInUse));
    std::net::TcpListener::bind(first).unwrap();
}

#[test]
fn ipv4_and_ipv6_wildcard_listeners_can_share_a_port() {
    let ipv6 = match bind("[::]:0".parse().unwrap()) {
        Ok(listener) => listener,
        Err(error)
            if matches!(
                error.kind(),
                io::ErrorKind::AddrNotAvailable | io::ErrorKind::Unsupported
            ) =>
        {
            return
        }
        Err(error) => panic!("binding IPv6 listener: {error}"),
    };
    let port = ipv6.local_addr().unwrap().port();
    bind(SocketAddr::from(([0, 0, 0, 0], port))).unwrap();
}

#[tokio::test]
async fn notice_and_share_push_share_throttle_and_wake_waiter() {
    let server = TestServer::loopback();
    let mut socket = raw_client(&server).await;
    let generation = guard(&server.handle.inbound)
        .values()
        .next()
        .copied()
        .unwrap();
    let message = wire::tests::share_push_fixture(0, 0);
    assert_eq!(message.encode().unwrap()[0], 11);
    let send = async {
        for n in 0..12u32 {
            let request = if n == 9 || n == 11 {
                message.clone()
            } else {
                Message::Notice(vec![[n as u8; 32]])
            };
            let id = 200 + n;
            write_frame(&mut socket, &Frame::new(CONTROL_REQ, id, request))
                .await
                .unwrap();
            loop {
                if read_frame(&mut socket).await == (CONTROL_RESP, id, vec![9]) {
                    break;
                }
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
    assert_eq!(tips, vec![pushed.unwrap().core.key.id]);
    assert_eq!(
        guard(&guard(&server.handle.connections)[&generation].inbox)
            .accepted
            .len(),
        10
    );
}

#[test]
fn notice_windows_roll_at_each_boundary() {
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
        assert_eq!(inbox.tips, vec![[(limit - 1) as u8; 32]]);
        assert!(inbox.record(vec![[255; 32]], None, deadline));
    }
}

#[test]
fn head_notification_falls_back_when_bundle_exceeds_control_limit() {
    for (fixture, compact) in [
        (wire::tests::largest_share_push(), true),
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
        let message = head_notification(tips.clone(), |key, cap| {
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

pub(in crate::network) fn wan_notice_rejections() -> usize {
    let now = Instant::now();
    let mut inbox = NoticeInbox::default();
    (0..40)
        .filter(|&n| {
            !inbox.record(
                vec![[n as u8; 32]],
                None,
                now + Duration::from_millis(n * 20),
            )
        })
        .count()
}
