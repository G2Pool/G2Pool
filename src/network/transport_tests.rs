use super::*;
use crate::objects::{Key, Kind};
use std::net::{IpAddr, Ipv4Addr, UdpSocket};

struct TestServer {
    address: SocketAddr,
    pool: Id,
    bans: IpBans,
    connected: Arc<AtomicUsize>,
    _network: super::super::test_support::TestNetwork,
    _dir: tempfile::TempDir,
}

impl TestServer {
    fn new(ip: IpAddr) -> Self {
        let (node, dir) = crate::node::tests::test_node(None);
        Self::start(node, dir, ip)
    }

    fn start(node: Node, dir: tempfile::TempDir, ip: IpAddr) -> Self {
        let pool = node.profile.pool_id;
        let bans = node.peers.read().unwrap().bans.clone();
        let connected = node.connected.clone();
        let mut network = super::super::test_support::TestNetwork::new();
        let address = network.start(Arc::new(Mutex::new(node)), ip);
        Self {
            address,
            pool,
            bans,
            connected,
            _network: network,
            _dir: dir,
        }
    }

    fn loopback() -> Self {
        Self::new(Ipv4Addr::LOCALHOST.into())
    }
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
    let mut socket = TcpStream::connect(server.address).await.unwrap();
    socket
        .write_all(&greeting(&server.pool, rand::random()))
        .await
        .unwrap();
    let mut reply = [0; 52];
    socket.read_exact(&mut reply).await.unwrap();
    assert_eq!(&reply[..36], &greeting(&server.pool, [0; 16])[..36]);
    socket
}

#[tokio::test]
async fn malformed_greetings_ban_the_ip_and_close_established_connections() {
    let server = TestServer::new(local_ip());
    let ip = server.address.ip();
    let mut established = raw_client(&server).await;
    expect_heads(&mut established).await;
    write_frame(&mut established, RESP, &Message::Tips(vec![]))
        .await
        .unwrap();
    for violation in 1..=3 {
        let mut socket = TcpStream::connect(server.address).await.unwrap();
        let mut invalid = greeting(&server.pool, rand::random());
        invalid[0] ^= 1;
        socket.write_all(&invalid).await.unwrap();
        closed(&mut socket).await;
        if violation < 3 {
            assert!(!server.bans.contains(ip));
            assert_eq!(server.connected.load(Ordering::Acquire), 1);
        }
    }
    assert_eq!(server.bans.contains(ip), !ip.is_loopback());
    if !ip.is_loopback() {
        closed(&mut established).await;
        timeout(Duration::from_secs(3), async {
            while server.connected.load(Ordering::Acquire) != 0 {
                sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .unwrap();
        let mut socket = TcpStream::connect(server.address).await.unwrap();
        assert_eq!(socket.read(&mut [0; 52]).await.unwrap(), 0);
    }
}

#[tokio::test]
async fn malformed_headers_and_unmatched_or_oversized_responses_count_toward_ip_ban() {
    let server = TestServer::new(local_ip());
    let ip = server.address.ip();
    for (lane, len, bytes) in [
        (REQ, 1usize, &[0xff][..]),
        (0xff, 0, &[][..]),
        (RESP, u32::MAX as usize, &[][..]),
    ] {
        let mut socket = raw_client(&server).await;
        expect_heads(&mut socket).await;
        write_header(&mut socket, lane, len).await;
        if !bytes.is_empty() {
            socket.write_all(bytes).await.unwrap();
        }
        closed(&mut socket).await;
    }
    assert_eq!(server.bans.contains(ip), !ip.is_loopback());

    let server = TestServer::new(local_ip());
    let ip = server.address.ip();
    let oversized = Message::Heads.response_ceiling().unwrap() + 1;
    for (lane, len, answered) in [
        (RESP, wire::FRAME, false),
        (RESP, 1, true),
        (RESP, oversized, false),
    ] {
        let mut socket = raw_client(&server).await;
        expect_heads(&mut socket).await;
        if answered {
            write_frame(&mut socket, RESP, &Message::Tips(vec![]))
                .await
                .unwrap();
        }
        // No body follows. The header must be rejected before allocating or reading it.
        write_header(&mut socket, lane, len).await;
        closed(&mut socket).await;
    }
    assert_eq!(server.bans.contains(ip), !ip.is_loopback());
}

#[tokio::test]
async fn corrupted_reply_objects_count_toward_ip_ban() {
    use crate::{
        codec::{decode, encode, Core},
        node::tests::{mine_template, prepare_template, setup},
        storage::Object,
    };
    use grin_core::core::Transaction;

    let (mut node, signer, payments, dir) = setup();
    let mut template =
        prepare_template(&mut node, &signer, &payments, Transaction::empty()).unwrap();
    let (tip, objects) = mine_template(&mut template);
    let key = Key::new(Kind::Core, tip);
    let mut core: Core = decode(
        &objects
            .iter()
            .find(|object| object.key == key)
            .unwrap()
            .bytes,
    )
    .unwrap();
    core.signature = [0; 64];
    let bad_signature = Object::new(key, encode(&core).unwrap()).unwrap();

    let server = TestServer::start(node, dir, local_ip());
    let ip = server.address.ip();
    let malformed = [1, 2].map(|byte| Object {
        key: Key::new(Kind::Core, [byte; 32]),
        bytes: vec![0xff].into(),
    });
    for object in malformed.into_iter().chain([bad_signature]) {
        let key = object.key;
        let mut socket = raw_client(&server).await;
        expect_heads(&mut socket).await;
        write_frame(&mut socket, RESP, &Message::Tips(vec![key.id]))
            .await
            .unwrap();
        timeout(Duration::from_secs(5), async {
            loop {
                let (lane, message) = read_frame(&mut socket).await;
                if lane == REQ {
                    assert!(matches!(message, Message::Get(keys) if keys == [key]));
                    break;
                }
                assert_eq!(lane, ONE_WAY);
            }
        })
        .await
        .unwrap();
        let reply = Message::Reply {
            objects: vec![object],
            missing: vec![],
            deferred: vec![],
        };
        write_frame(&mut socket, RESP, &reply).await.unwrap();
        closed(&mut socket).await;
        assert_eq!(server.bans.contains(ip), key.id == tip && !ip.is_loopback());
    }
}

async fn write_header(socket: &mut TcpStream, lane: u8, len: usize) {
    socket.write_u32(len as u32).await.unwrap();
    socket.write_u8(lane).await.unwrap();
}

async fn read_frame(read: &mut (impl tokio::io::AsyncRead + Unpin)) -> (u8, Message) {
    let len = read.read_u32().await.unwrap() as usize;
    let lane = read.read_u8().await.unwrap();
    let mut body = vec![0; len];
    read.read_exact(&mut body).await.unwrap();
    (lane, Message::decode(&body).unwrap())
}

async fn expect_heads(socket: &mut TcpStream) {
    loop {
        let (lane, message) = read_frame(socket).await;
        if lane == REQ {
            assert!(matches!(message, Message::Heads));
            return;
        }
        assert_eq!(lane, ONE_WAY);
    }
}

#[tokio::test]
async fn bidirectional_control_and_bulk_rpcs_share_one_connection() {
    let server = TestServer::loopback();
    let mut socket = raw_client(&server).await;
    expect_heads(&mut socket).await;
    let key = Key::new(Kind::Core, [41; 32]);
    // Serve a request while waiting for the other direction's Heads response.
    write_frame(&mut socket, REQ, &Message::Get(vec![key]))
        .await
        .unwrap();
    loop {
        let (lane, message) = read_frame(&mut socket).await;
        if lane == RESP {
            assert!(matches!(message, Message::Reply { missing, .. } if missing == [key]));
            break;
        }
        assert_eq!(lane, ONE_WAY);
    }
    write_frame(&mut socket, RESP, &Message::Tips(vec![]))
        .await
        .unwrap();
    write_frame(&mut socket, ONE_WAY, &Message::Ping)
        .await
        .unwrap();
    loop {
        if matches!(read_frame(&mut socket).await, (ONE_WAY, Message::Pong)) {
            break;
        }
    }
    assert_eq!(server.connected.load(Ordering::Acquire), 1);
    drop(socket);
    timeout(Duration::from_secs(3), async {
        while server.connected.load(Ordering::Acquire) != 0 {
            sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .unwrap();
}

#[test]
fn notice_inbox_record_enforces_window_boundaries() {
    let now = Instant::now();
    let mut inbox = NoticeInbox::default();
    for i in 0..10 {
        assert!(inbox.record(vec![[i; 32]], now));
    }
    let deadline = now + Duration::from_secs(1);
    assert!(!inbox.record(vec![[254; 32]], deadline - Duration::from_nanos(1)));
    assert!(inbox.record(vec![[255; 32]], deadline));
}
