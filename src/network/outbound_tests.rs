use super::*;
use crate::{codec::Id, network::Message};
use std::thread;
use tokio::io::{AsyncReadExt, AsyncWriteExt};

use super::super::test_support::{
    closed, expect_heads, handshake, loopback_pair, TestNetwork as Servers,
};

#[test]
fn inbound_eviction_protects_useful_and_older_peers_and_targets_crowded_subnets() {
    let start = Instant::now();
    let choose = |subnets: [u8; 8], useful: [i64; 8]| {
        let candidates = subnets
            .into_iter()
            .enumerate()
            .map(|(index, subnet)| InboundCandidate {
                address: ([11, subnet, 0, index as u8], 3417).into(),
                started: start + Duration::from_secs(index as u64),
                last_useful: useful[index],
            });
        inbound_victim(candidates, subnets.len())
    };

    // The four peers in subnet 1 are protected by progress or uptime.
    assert_eq!(
        choose([1, 1, 1, 2, 2, 2, 3, 1], [0, 0, 0, 0, 0, 0, 0, 2]),
        Some(5)
    );
    // Subnet 1 has one candidate and four peers. Subnet 2 has two candidates and three peers.
    assert_eq!(
        choose([1, 1, 2, 3, 2, 1, 2, 1], [0, 0, 0, 0, 0, 1, 0, 2]),
        Some(5)
    );
}

impl Servers {
    fn connect(&self, address: SocketAddr, pool_id: Id) -> TcpStream {
        self.runtime.block_on(async {
            let mut socket = TcpStream::connect(address).await.unwrap();
            socket
                .write_all(&transport::greeting(&pool_id, rand::random()))
                .await
                .unwrap();
            let mut hello = [0; 52];
            tokio::time::timeout(Duration::from_secs(5), socket.read_exact(&mut hello))
                .await
                .unwrap()
                .unwrap();
            assert_eq!(hello[4..36], pool_id);
            socket
        })
    }

    fn request(&self, socket: &mut TcpStream, request: Message) -> Message {
        self.runtime.block_on(async {
            tokio::time::timeout(Duration::from_secs(10), async {
                transport::write_frame(socket, transport::REQ, &request)
                    .await
                    .unwrap();
                loop {
                    let mut header = [0; 5];
                    socket.read_exact(&mut header).await.unwrap();
                    let len = u32::from_be_bytes(header[..4].try_into().unwrap()) as usize;
                    assert!(len <= super::super::wire::FRAME);
                    let mut body = vec![0; len];
                    socket.read_exact(&mut body).await.unwrap();
                    let message = Message::decode(&body).unwrap();
                    if header[4] == transport::RESP {
                        return message;
                    }
                    match message {
                        Message::Heads => {
                            transport::write_frame(socket, transport::RESP, &Message::Tips(vec![]))
                                .await
                                .unwrap()
                        }
                        Message::Ping => {
                            transport::write_frame(socket, transport::ONE_WAY, &Message::Pong)
                                .await
                                .unwrap()
                        }
                        Message::PeerAddrs { .. } | Message::Notice(_) | Message::Pong => {}
                        _ => panic!("unexpected message: {message:?}"),
                    }
                }
            })
            .await
            .expect("peer request timed out")
        })
    }
}

fn wait_until(mut condition: impl FnMut() -> bool) {
    let deadline = Instant::now() + Duration::from_secs(15);
    while !condition() {
        assert!(Instant::now() < deadline, "network condition timed out");
        thread::sleep(Duration::from_millis(25));
    }
}

fn seed(node: &Arc<Mutex<Node>>, address: SocketAddr) {
    node.lock().peers.write().seed(address).unwrap();
}

fn verified(node: &Arc<Mutex<Node>>, address: SocketAddr) -> bool {
    node.lock().verified_outbound.read().contains(&address)
}

#[test]
fn syncing_or_stale_provider_cannot_qualify_and_answers_busy() {
    use crate::node::tests::native_block;
    let (left, _left_dir) = crate::node::tests::test_node(None);
    let (provider, _provider_dir) = crate::node::tests::test_node(None);
    let pool_id = left.profile.pool_id;
    provider.native_sync.update(grin_chain::SyncStatus::Initial);
    let left = Arc::new(Mutex::new(left));
    let provider = Arc::new(Mutex::new(provider));
    let mut servers = Servers::new();
    let address = servers.start(provider.clone(), [127, 45, 0, 1]);
    seed(&left, address);
    servers.start(left.clone(), [127, 0, 0, 1]);
    let mut socket = servers.connect(address, pool_id);
    assert!(matches!(
        servers.request(&mut socket, Message::Heads),
        Message::Busy
    ));
    assert!(!verified(&left, address));
    {
        let provider = provider.lock();
        let parent = provider.chain.head_header().unwrap();
        let block = native_block(&provider, &parent, 98_700);
        provider
            .chain
            .process_block(block, grin_chain::Options::MINE)
            .unwrap();
        // Finish sync after advancing the native chain. Otherwise a peer can
        // qualify in the interval where the old publication still matches.
        provider.native_sync.reset();
    }
    assert!(matches!(
        servers.request(&mut socket, Message::Heads),
        Message::Busy
    ));
    assert!(!verified(&left, address));
    provider.lock().ensure_view().unwrap();
    assert!(
        matches!(servers.request(&mut socket, Message::Heads), Message::Tips(tips) if tips.is_empty())
    );
    wait_until(|| verified(&left, address));
}

#[test]
fn newcomer_follows_new_work_over_a_discovered_route_after_its_only_seed_stops() {
    use crate::{
        codec::Parent,
        node::tests::{prepare_template, setup, share},
    };
    use grin_core::core::Transaction;
    let (mut seed_node, signer, wallet, _seed_dir) = setup();
    let (relay, relay_signer, relay_wallet, _relay_dir) = setup();
    let (newcomer, newcomer_signer, newcomer_wallet, _newcomer_dir) = setup();
    let tip = share(&mut seed_node, &signer, &wallet).0;
    let seed_node = Arc::new(Mutex::new(seed_node));
    let relay = Arc::new(Mutex::new(relay));
    let newcomer = Arc::new(Mutex::new(newcomer));
    let mut bootstrap = Servers::new();
    let mut servers = Servers::new();
    let seed_address = bootstrap.start(seed_node.clone(), [127, 50, 0, 1]);
    let relay_address = servers.start(relay.clone(), [127, 51, 0, 1]);
    seed(&seed_node, relay_address);
    wait_until(|| verified(&seed_node, relay_address) && relay.lock().selected_tip() == Some(tip));
    seed(&newcomer, seed_address);
    servers.start(newcomer.clone(), [127, 52, 0, 1]);
    wait_until(|| {
        verified(&newcomer, seed_address)
            && verified(&newcomer, relay_address)
            && newcomer.lock().selected_tip() == Some(tip)
    });
    drop(bootstrap);
    wait_until(|| !verified(&newcomer, seed_address));
    let (child, template) = share(&mut relay.lock(), &relay_signer, &relay_wallet);
    assert_eq!(template.job.parent, Parent::Receipt(tip));
    wait_until(|| newcomer.lock().selected_tip() == Some(child));
    assert!(verified(&newcomer, relay_address));
    let job = prepare_template(
        &mut newcomer.lock(),
        &newcomer_signer,
        &newcomer_wallet,
        Transaction::empty(),
    )
    .unwrap();
    assert_eq!(job.job.parent, Parent::Receipt(child));
}

#[test]
fn concurrent_inbound_and_outbound_peer_tasks_sync_and_stop_promptly() {
    use crate::node::tests::{setup, share};
    let (mut seed_node, signer, wallet, _seed_dir) = setup();
    let (relay, _relay_dir) = crate::node::tests::test_node(None);
    let (leaf, leaf_signer, leaf_wallet, _leaf_dir) = setup();
    let tip = share(&mut seed_node, &signer, &wallet).0;
    let relay = Arc::new(Mutex::new(relay));
    let leaf = Arc::new(Mutex::new(leaf));
    let mut servers = Servers::new();
    let seed_address = servers.start(Arc::new(Mutex::new(seed_node)), [127, 45, 0, 1]);
    seed(&relay, seed_address);
    let mut relay_server = Servers::new();
    let relay_address = relay_server.start(relay.clone(), [127, 45, 0, 2]);
    wait_until(|| verified(&relay, seed_address));
    assert!(relay.lock().knows_head(tip));
    seed(&leaf, relay_address);
    servers.start(leaf.clone(), [127, 45, 0, 3]);
    wait_until(|| leaf.lock().knows_head(tip));
    let child = share(&mut leaf.lock(), &leaf_signer, &leaf_wallet).0;
    wait_until(|| relay.lock().knows_head(child));
    assert!(relay.lock().connected.load(Ordering::Acquire) >= 2);
    assert!(verified(&relay, seed_address));
    relay_server.shutdown();
    let relay = relay.lock();
    assert_eq!(relay.connected.load(Ordering::Acquire), 0);
    assert!(relay.verified_outbound.read().is_empty());
}

#[test]
fn serving_worker_returns_linked_lineage_without_the_node_mutex() {
    use crate::node::tests::{setup, share_at};
    let (mut provider, signer, payments, _provider_dir) = setup();
    let time = crate::unix_now_i64();
    let parent = share_at(&mut provider, &signer, &payments, Some(time - 10)).0;
    let tip = share_at(&mut provider, &signer, &payments, Some(time)).0;
    let pool_id = provider.profile.pool_id;
    let provider = Arc::new(Mutex::new(provider));
    let mut servers = Servers::new();
    let address = servers.start(provider.clone(), [127, 0, 0, 1]);
    let _guard = provider.lock();
    let mut socket = servers.connect(address, pool_id);
    let Message::Reply {
        objects,
        missing,
        deferred,
    } = servers.request(&mut socket, Message::GetLineage(tip))
    else {
        panic!("expected linked cores");
    };
    assert!(missing.is_empty() && deferred.is_empty());
    assert_eq!(
        objects
            .iter()
            .map(|object| object.key.id)
            .collect::<Vec<_>>(),
        [tip, parent]
    );
}

#[tokio::test]
async fn malformed_greetings_ban_the_ip_and_close_established_connections() {
    use std::net::{IpAddr, Ipv4Addr};
    use tokio::time::{sleep, timeout};

    let (node, _dir) = crate::node::tests::test_node(None);
    let pool = node.profile.pool_id;
    let bans = node.peers.read().bans.clone();
    let connected = node.connected.clone();
    let stop = Arc::new(AtomicBool::new(false));
    let (shutdown_tx, shutdown_rx) = watch::channel(false);
    let (accepted_tx, accepted_rx) = mpsc::channel(8);
    let network = Network::new(
        Arc::new(Mutex::new(node)),
        stop.clone(),
        0,
        super::super::INBOUND_PEERS,
    )
    .unwrap();
    let supervisor = tokio::spawn(network.run(Some(accepted_rx), shutdown_rx));

    let ip = IpAddr::V4(Ipv4Addr::new(198, 51, 100, 1));
    let accept_from = |port: u16| {
        let accepted_tx = accepted_tx.clone();
        async move {
            let (client, server_socket) = loopback_pair().await;
            accepted_tx
                .send((server_socket, SocketAddr::new(ip, port)))
                .await
                .unwrap();
            client
        }
    };

    let mut established = accept_from(40_000).await;
    handshake(&mut established, &pool).await;
    expect_heads(&mut established).await;
    transport::write_frame(&mut established, transport::RESP, &Message::Tips(vec![]))
        .await
        .unwrap();

    for violation in 1..=3 {
        let mut socket = accept_from(40_000 + violation).await;
        let mut invalid = transport::greeting(&pool, rand::random());
        invalid[0] ^= 1;
        socket.write_all(&invalid).await.unwrap();
        closed(&mut socket).await;
        if violation < 3 {
            assert!(!bans.contains(ip));
            assert_eq!(connected.load(Ordering::Acquire), 1);
        }
    }
    assert!(bans.contains(ip));
    closed(&mut established).await;
    timeout(Duration::from_secs(3), async {
        while connected.load(Ordering::Acquire) != 0 {
            sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .unwrap();
    let mut socket = accept_from(40_004).await;
    assert_eq!(socket.read(&mut [0; 52]).await.unwrap(), 0);

    stop.store(true, Ordering::Release);
    shutdown_tx.send_replace(true);
    supervisor.await.unwrap().unwrap();
}
