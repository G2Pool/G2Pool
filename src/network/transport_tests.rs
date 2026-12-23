use super::super::test_support::{
    closed, expect_heads, handshake, loopback_pair, read_frame, TestNetwork,
};
use super::*;
use crate::objects::{Key, Kind};
use std::net::{IpAddr, Ipv4Addr};
use tokio::task::JoinSet;

const REMOTE_IP: IpAddr = IpAddr::V4(Ipv4Addr::new(198, 51, 100, 1));

struct TestServer {
    address: SocketAddr,
    pool: Id,
    connected: Arc<AtomicUsize>,
    _network: TestNetwork,
    _dir: tempfile::TempDir,
}

impl TestServer {
    fn loopback() -> Self {
        let (node, dir) = crate::node::tests::test_node(None);
        let pool = node.profile.pool_id;
        let connected = node.connected.clone();
        let mut network = TestNetwork::new();
        let address = network.start(Arc::new(Mutex::new(node)), Ipv4Addr::LOCALHOST);
        Self {
            address,
            pool,
            connected,
            _network: network,
            _dir: dir,
        }
    }
}

struct PeerHarness {
    server: Arc<Server>,
    pool: Id,
    bans: IpBans,
    stop: Arc<AtomicBool>,
    tasks: JoinSet<Result<()>>,
    next_port: u16,
    _dir: tempfile::TempDir,
}

impl PeerHarness {
    fn new() -> Self {
        let (node, dir) = crate::node::tests::test_node(None);
        Self::start(node, dir)
    }

    fn start(node: Node, dir: tempfile::TempDir) -> Self {
        let pool = node.profile.pool_id;
        let server = Arc::new(Server::new(Arc::new(Mutex::new(node)), 0).unwrap());
        let bans = server.bans.clone();
        Self {
            server,
            pool,
            bans,
            stop: Arc::default(),
            tasks: JoinSet::new(),
            next_port: 40_000,
            _dir: dir,
        }
    }

    async fn connect(&mut self) -> TcpStream {
        let (client, server_socket) = loopback_pair().await;
        let port = self.next_port;
        self.next_port += 1;
        self.tasks.spawn(run_peer(
            Some(server_socket),
            SocketAddr::new(REMOTE_IP, port),
            self.server.clone(),
            self.stop.clone(),
            Arc::new(AtomicBool::new(true)),
            Arc::new(AtomicI64::new(0)),
            false,
        ));
        client
    }

    async fn raw_client(&mut self) -> TcpStream {
        let mut socket = self.connect().await;
        handshake(&mut socket, &self.pool).await;
        socket
    }

    async fn shutdown(mut self) {
        self.stop.store(true, Ordering::Release);
        self.tasks.shutdown().await;
    }
}

async fn raw_client(server: &TestServer) -> TcpStream {
    let mut socket = TcpStream::connect(server.address).await.unwrap();
    handshake(&mut socket, &server.pool).await;
    socket
}

#[tokio::test]
async fn malformed_headers_and_unmatched_or_oversized_responses_count_toward_ip_ban() {
    let mut harness = PeerHarness::new();
    for (lane, len, bytes) in [
        (REQ, 1usize, &[0xff][..]),
        (0xff, 0, &[][..]),
        (RESP, u32::MAX as usize, &[][..]),
    ] {
        let mut socket = harness.raw_client().await;
        expect_heads(&mut socket).await;
        write_header(&mut socket, lane, len).await;
        if !bytes.is_empty() {
            socket.write_all(bytes).await.unwrap();
        }
        closed(&mut socket).await;
    }
    assert!(harness.bans.contains(REMOTE_IP));
    harness.shutdown().await;

    let mut harness = PeerHarness::new();
    let oversized = Message::Heads.response_ceiling().unwrap() + 1;
    for (lane, len, answered) in [
        (RESP, wire::FRAME, false),
        (RESP, 1, true),
        (RESP, oversized, false),
    ] {
        let mut socket = harness.raw_client().await;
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
    assert!(harness.bans.contains(REMOTE_IP));
    harness.shutdown().await;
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

    let mut harness = PeerHarness::start(node, dir);
    let malformed = [1, 2].map(|byte| Object {
        key: Key::new(Kind::Core, [byte; 32]),
        bytes: vec![0xff].into(),
    });
    for object in malformed.into_iter().chain([bad_signature]) {
        let key = object.key;
        let mut socket = harness.raw_client().await;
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
        assert_eq!(harness.bans.contains(REMOTE_IP), key.id == tip);
    }
    harness.shutdown().await;
}

async fn write_header(socket: &mut TcpStream, lane: u8, len: usize) {
    socket.write_u32(len as u32).await.unwrap();
    socket.write_u8(lane).await.unwrap();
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
