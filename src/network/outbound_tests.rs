use super::super::lock;
use super::*;
use crate::{codec::Id, network::Message};
use std::thread;
use tokio::io::{AsyncReadExt, AsyncWriteExt};

use super::super::test_support::TestNetwork as Servers;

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
    lock(node)
        .unwrap()
        .peers
        .write()
        .unwrap()
        .seed(address)
        .unwrap();
}

fn verified(node: &Arc<Mutex<Node>>, address: SocketAddr) -> bool {
    lock(node)
        .unwrap()
        .verified_outbound
        .read()
        .unwrap()
        .contains(&address)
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
        let provider = lock(&provider).unwrap();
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
    lock(&provider).unwrap().ensure_view().unwrap();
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
    wait_until(|| {
        verified(&seed_node, relay_address) && lock(&relay).unwrap().selected_tip() == Some(tip)
    });
    seed(&newcomer, seed_address);
    servers.start(newcomer.clone(), [127, 52, 0, 1]);
    wait_until(|| {
        verified(&newcomer, seed_address)
            && verified(&newcomer, relay_address)
            && lock(&newcomer).unwrap().selected_tip() == Some(tip)
    });
    drop(bootstrap);
    wait_until(|| !verified(&newcomer, seed_address));
    let (child, template) = share(&mut lock(&relay).unwrap(), &relay_signer, &relay_wallet);
    assert_eq!(template.job.parent, Parent::Receipt(tip));
    wait_until(|| lock(&newcomer).unwrap().selected_tip() == Some(child));
    assert!(verified(&newcomer, relay_address));
    let job = prepare_template(
        &mut lock(&newcomer).unwrap(),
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
    assert!(lock(&relay).unwrap().knows_head(tip));
    seed(&leaf, relay_address);
    servers.start(leaf.clone(), [127, 45, 0, 3]);
    wait_until(|| lock(&leaf).unwrap().knows_head(tip));
    let child = share(&mut lock(&leaf).unwrap(), &leaf_signer, &leaf_wallet).0;
    wait_until(|| lock(&relay).unwrap().knows_head(child));
    assert!(lock(&relay).unwrap().connected.load(Ordering::Acquire) >= 2);
    assert!(verified(&relay, seed_address));
    relay_server.shutdown();
    let relay = lock(&relay).unwrap();
    assert_eq!(relay.connected.load(Ordering::Acquire), 0);
    assert!(relay.verified_outbound.read().unwrap().is_empty());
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
    let _guard = lock(&provider).unwrap();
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
