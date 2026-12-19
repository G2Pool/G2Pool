use super::super::partition_tests::{chain_type, start};
use super::*;
use crate::network::HeadsRefresh;
use std::{
    ops::{Deref, DerefMut},
    thread,
};

fn peer_runtime(kind: grin_core::global::ChainTypes) -> std::io::Result<tokio::runtime::Runtime> {
    tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .max_blocking_threads(16)
        .thread_name("pool-peer")
        .on_thread_start(move || grin_core::global::set_local_chain_type(kind))
        .enable_all()
        .build()
}

fn qualified_connection(client: &Client, node: &Arc<Mutex<Node>>) -> Result<Option<ConnectionId>> {
    tokio::runtime::Builder::new_current_thread()
        .build()?
        .block_on(client.verified_connection_async(node))
}

struct Servers {
    stop: Arc<AtomicBool>,
    workers: Vec<thread::JoinHandle<Result<()>>>,
}
impl Servers {
    fn new() -> Self {
        Self {
            stop: Arc::new(AtomicBool::new(false)),
            workers: Vec::new(),
        }
    }
    fn start(&mut self, node: Arc<Mutex<Node>>, ip: [u8; 4]) -> SocketAddr {
        let address = SocketAddr::from((ip, 0));
        self.workers
            .push(start(&[address], node.clone(), self.stop.clone(), 4).unwrap());
        let port = lock(&node)
            .unwrap()
            .transport
            .as_ref()
            .unwrap()
            .listen_port();
        SocketAddr::new(address.ip(), port)
    }
}
impl Drop for Servers {
    fn drop(&mut self) {
        self.stop.store(true, Ordering::Release);
        for worker in self.workers.drain(..) {
            worker.join().unwrap().unwrap();
        }
    }
}
fn wait_until(mut condition: impl FnMut() -> bool) {
    let deadline = Instant::now() + Duration::from_secs(15);
    while !condition() {
        assert!(Instant::now() < deadline, "network condition timed out");
        thread::sleep(Duration::from_millis(25));
    }
}

struct TestConnections {
    manager: Connections,
    runtime: tokio::runtime::Runtime,
}

impl TestConnections {
    fn new(node: Arc<Mutex<Node>>, now: Instant) -> Result<Self> {
        let runtime = peer_runtime(chain_type(&node)?)?;
        Ok(Self {
            manager: Connections::new(node, now)?,
            runtime,
        })
    }

    fn tick(&mut self, now: Instant) {
        self.runtime.block_on(self.manager.tick(now))
    }

    fn probe(&mut self) {
        let now = Instant::now();
        self.next_probe = now;
        self.tick(now);
    }

    fn connect(&mut self, address: SocketAddr, now: Instant, inbound: Option<ConnectionId>) {
        let _runtime = self.runtime.enter();
        self.manager.connect(address, now, inbound)
    }

    fn recv_ready(&mut self, expected: SocketAddr) -> Ready {
        let result = self.runtime.block_on(async {
            tokio::time::timeout(Duration::from_secs(15), self.manager.ready.recv()).await
        });
        let ready = match result {
            Ok(Some(ready)) => ready,
            Ok(None) => panic!("qualification channel closed while waiting for {expected}"),
            Err(_) => {
                let dialed = self.manager.transport.dialed_generation(expected);
                let peer = self.manager.peers.get(&expected);
                let finished = peer
                    .and_then(|peer| peer.worker.as_ref())
                    .map(JoinHandle::is_finished);
                let busy = peer.is_some_and(|peer| peer.route_progress().heads_busy(dialed));
                panic!(
                    "qualification timed out for {expected} \
                     (dialed {dialed:?}, task finished {finished:?}, heads busy {busy})"
                );
            }
        };
        assert_eq!(ready.0, expected);
        ready
    }
}

impl Deref for TestConnections {
    type Target = Connections;

    fn deref(&self) -> &Self::Target {
        &self.manager
    }
}

impl DerefMut for TestConnections {
    fn deref_mut(&mut self) -> &mut Self::Target {
        &mut self.manager
    }
}

#[test]
fn full_outbound_set_survives_busy_candidates_then_rotates_after_valid_state_exchange() {
    let (left, _left_dir) = crate::node::tests::test_node(None);
    let (right, _right_dir) = crate::node::tests::test_node(None);
    let (mut honest, honest_signer, honest_wallet, _honest_dir) = crate::node::tests::setup();
    let (tip, _) = crate::node::tests::share(&mut honest, &honest_signer, &honest_wallet);
    *left.peers.write().unwrap() = super::super::peers::Book::memory(true);
    let left = Arc::new(Mutex::new(left));
    let right = Arc::new(Mutex::new(right));
    let mut servers = Servers::new();
    servers.start(left.clone(), [127, 0, 0, 1]);
    let addresses: Vec<_> = (1..=OUTBOUND_PEERS + OUTBOUND_PENDING)
        .map(|index| servers.start(right.clone(), [127, 42, 0, index as u8]))
        .collect();
    let honest_address = servers.start(Arc::new(Mutex::new(honest)), [127, 43, 0, 1]);
    let mut connections = TestConnections::new(left.clone(), Instant::now()).unwrap();
    connections.next_probe = Instant::now();
    connections.tick(Instant::now());
    assert!(connections.verified_outbound.read().unwrap().is_empty());
    assert!(connections.next_probe > Instant::now());
    lock(&left)
        .unwrap()
        .peers
        .write()
        .unwrap()
        .seed(addresses[0])
        .unwrap();
    wait_until(|| {
        connections.probe();
        connections
            .verified_outbound
            .read()
            .unwrap()
            .contains(&addresses[0])
    });
    connections.next_probe = Instant::now();
    connections.tick(Instant::now());
    assert_eq!(
        connections.verified_outbound.read().unwrap().as_slice(),
        &[addresses[0]]
    );
    for address in &addresses[1..OUTBOUND_PEERS] {
        lock(&left)
            .unwrap()
            .peers
            .write()
            .unwrap()
            .seed(*address)
            .unwrap();
    }
    wait_until(|| {
        connections.probe();
        connections.verified_outbound.read().unwrap().len() == OUTBOUND_PEERS
    });
    let original = connections.verified_outbound.read().unwrap().clone();
    assert_eq!(original.len(), OUTBOUND_PEERS);
    assert!(original
        .iter()
        .all(|address| addresses[..OUTBOUND_PEERS].contains(address)));
    for address in &addresses[OUTBOUND_PEERS..] {
        lock(&left)
            .unwrap()
            .peers
            .write()
            .unwrap()
            .seed(*address)
            .unwrap();
    }
    // Head replies use the published snapshot even while the node is locked.
    lock(&right).unwrap().published.write().unwrap().recovering = true;
    wait_until(|| {
        connections.probe();
        connections.transport.connected.load(Ordering::Acquire) == OUTBOUND_PEERS + OUTBOUND_PENDING
    });
    assert_eq!(
        connections.verified_outbound.read().unwrap().as_slice(),
        original.as_slice()
    );
    // Pending probes expire after their lifetime without disturbing qualified routes.
    let expired = Instant::now() + PROBE_LIFETIME;
    connections.next_probe = expired + peer_interval();
    connections.tick(expired);
    wait_until(|| connections.transport.connected.load(Ordering::Acquire) == OUTBOUND_PEERS);
    assert_eq!(
        connections.verified_outbound.read().unwrap().as_slice(),
        original.as_slice()
    );
    lock(&right).unwrap().published.write().unwrap().recovering = false;

    *lock(&left).unwrap().peers.write().unwrap() = {
        let mut book = super::super::peers::Book::memory(true);
        for address in original.iter().copied().chain([honest_address]) {
            book.seed(address).unwrap();
        }
        book
    };
    connections.probe();
    let ready = connections.recv_ready(honest_address);
    connections.send.try_send(ready).unwrap();
    let now = Instant::now();
    connections.next_probe = now + peer_interval();
    connections.tick(now);
    let verified = connections.verified_outbound.read().unwrap().clone();
    assert_eq!(verified.len(), OUTBOUND_PEERS);
    assert!(verified.contains(&honest_address));
    assert_eq!(
        verified
            .iter()
            .filter(|address| original.contains(address))
            .count(),
        OUTBOUND_PEERS - 1
    );
    wait_until(|| connections.transport.connected.load(Ordering::Acquire) == OUTBOUND_PEERS);
    assert!(lock(&left)
        .unwrap()
        .published
        .read()
        .unwrap()
        .heads
        .contains(&tip));

    let new_route = servers.start(right, [127, 44, 0, 1]);
    let same_route = addresses[OUTBOUND_PEERS];
    for candidate in [same_route, new_route] {
        connections.connect(candidate, Instant::now(), None);
        let ready = connections.recv_ready(candidate);
        connections.send.try_send(ready).unwrap();
        let now = Instant::now();
        connections.next_probe = now + peer_interval();
        connections.tick(now);
        let verified = connections.verified_outbound.read().unwrap().clone();
        assert_eq!(verified.len(), OUTBOUND_PEERS);
        assert!(verified.contains(&candidate));
        assert!(verified.contains(&honest_address));
        wait_until(|| connections.transport.connected.load(Ordering::Acquire) == OUTBOUND_PEERS);
    }
}

#[test]
fn learned_hints_do_not_displace_seeded_routes_from_bootstrap_targets() {
    let original: Vec<SocketAddr> = (1..=OUTBOUND_PEERS)
        .map(|index| SocketAddr::from(([127, 42, 0, index as u8], 3417)))
        .collect();
    let honest: SocketAddr = "127.43.0.1:3417".parse().unwrap();
    let mut book = super::super::peers::Book::memory(true);
    for address in original.iter().copied().chain([honest]) {
        book.seed(address).unwrap();
    }
    let mut hints = Vec::new();
    for subnet in 50..58 {
        let hint: SocketAddr = format!("127.{subnet}.0.1:3417").parse().unwrap();
        assert!(book.learn_from(hint, honest));
        hints.push(hint);
    }
    let now = crate::unix_now_i64();
    let expected: Vec<_> = original.iter().copied().chain([honest]).collect();
    let targets = book.targets(now, &[], expected.len() + hints.len(), false);
    assert!(expected.iter().all(|address| targets.contains(address)));
}

#[test]
fn route_qualification_checks_remote_selection_and_recovery() {
    use crate::node::tests::share;

    let (left, _left_dir) = crate::node::tests::test_node(None);
    let (right, right_signer, right_wallet, _right_dir) = crate::node::tests::setup();
    let pool_id = left.profile.pool_id;
    let left = Arc::new(Mutex::new(left));
    let right = Arc::new(Mutex::new(right));
    let mut servers = Servers::new();
    servers.start(left.clone(), [127, 0, 0, 1]);
    let address = servers.start(right.clone(), [127, 44, 0, 1]);

    // Selected remote tips must be available locally; recovery also disqualifies.
    let (ancestor, _) = share(&mut lock(&right).unwrap(), &right_signer, &right_wallet);
    let unavailable = [99; 32];
    let published = lock(&right).unwrap().published.clone();
    published.write().unwrap().heads.push(unavailable);
    let mut client = Client::new(address, pool_id);
    client.synchronize_turns(&left, &servers.stop, 1).unwrap();
    client.synchronize_turns(&left, &servers.stop, 2).unwrap();
    assert!(qualified_connection(&client, &left).unwrap().is_none());

    client.synchronize(&left, &servers.stop).unwrap();
    assert!(!lock(&left).unwrap().knows_head(unavailable));
    assert!(qualified_connection(&client, &left).unwrap().is_some());
    let (descendant, _) = share(&mut lock(&right).unwrap(), &right_signer, &right_wallet);
    client.heads_refresh = HeadsRefresh::Scheduled(Instant::now());
    wait_until(|| {
        client.synchronize(&left, &servers.stop).unwrap();
        lock(&left).unwrap().knows_head(descendant)
    });
    assert_ne!(ancestor, descendant);
    assert!(lock(&left).unwrap().knows_head(ancestor));
    assert_eq!(
        lock(&left).unwrap().published.read().unwrap().heads,
        vec![descendant]
    );
    assert!(qualified_connection(&client, &left).unwrap().is_some());
    published.write().unwrap().heads = vec![unavailable, descendant];
    client.heads_refresh = HeadsRefresh::Scheduled(Instant::now());
    client.synchronize_turns(&left, &servers.stop, 0).unwrap();
    assert!(qualified_connection(&client, &left).unwrap().is_none());

    published.write().unwrap().heads.clear();
    client.heads_refresh = HeadsRefresh::Scheduled(Instant::now());
    client.synchronize_turns(&left, &servers.stop, 0).unwrap();
    assert!(qualified_connection(&client, &left).unwrap().is_some());

    published.write().unwrap().recovering = true;
    client.heads_refresh = HeadsRefresh::Scheduled(Instant::now());
    client.synchronize_turns(&left, &servers.stop, 0).unwrap();
    assert!(qualified_connection(&client, &left).unwrap().is_none());
    published.write().unwrap().recovering = false;
    client.heads_refresh = HeadsRefresh::Retry(Instant::now());
    client.synchronize_turns(&left, &servers.stop, 0).unwrap();
    assert!(qualified_connection(&client, &left).unwrap().is_some());
}

#[test]
fn syncing_or_stale_provider_cannot_qualify_and_answers_busy() {
    use crate::{network::Message, node::tests::native_block};

    let (left, _left_dir) = crate::node::tests::test_node(None);
    let (provider, _provider_dir) = crate::node::tests::test_node(None);
    provider.native_sync.update(grin_chain::SyncStatus::Initial);
    let pool_id = left.profile.pool_id;
    let left = Arc::new(Mutex::new(left));
    let provider = Arc::new(Mutex::new(provider));
    let mut servers = Servers::new();
    servers.start(left.clone(), [127, 0, 0, 1]);
    let provider_address = servers.start(provider.clone(), [127, 45, 0, 1]);
    let continuation = Message::GetContinuation(vec![[42; 32]]);
    let mut busy_client = Client::new(provider_address, pool_id);
    let assert_busy = |client: &mut Client| {
        client.synchronize_turns(&left, &servers.stop, 0).unwrap();
        assert!(qualified_connection(client, &left).unwrap().is_none());
        assert!(matches!(client.heads_refresh, HeadsRefresh::Retry(_)));
        let reply = client.request(continuation.clone(), &servers.stop).unwrap();
        assert!(matches!(reply.message(), Message::Busy));
    };
    assert_busy(&mut busy_client);
    let generation = busy_client.generation.unwrap();
    {
        let provider = lock(&provider).unwrap();
        provider.native_sync.reset();
        let parent = provider.chain.head_header().unwrap();
        let block = native_block(&provider, &parent, 98_700);
        provider
            .chain
            .process_block(block, grin_chain::Options::MINE)
            .unwrap();
    }
    busy_client.heads_refresh = HeadsRefresh::Retry(Instant::now());
    assert_busy(&mut busy_client);
    lock(&provider).unwrap().ensure_view().unwrap();
    busy_client.heads_refresh = HeadsRefresh::Retry(Instant::now());
    busy_client
        .synchronize_turns(&left, &servers.stop, 0)
        .unwrap();
    assert_eq!(
        qualified_connection(&busy_client, &left).unwrap(),
        Some(generation)
    );
    let reply = busy_client.request(continuation, &servers.stop).unwrap();
    assert!(matches!(reply.message(), Message::Tips(tips) if tips.is_empty()));
}
#[test]
fn newcomer_follows_new_work_over_a_discovered_route_after_its_only_seed_stops() {
    use crate::{
        codec::Parent,
        node::tests::{prepare_template, setup, share},
    };
    use grin_core::core::Transaction;

    let (mut seed, seed_signer, seed_wallet, _seed_dir) = setup();
    let (relay, relay_signer, relay_wallet, _relay_dir) = setup();
    let (newcomer, newcomer_signer, newcomer_wallet, _newcomer_dir) = setup();
    let tip = share(&mut seed, &seed_signer, &seed_wallet).0;
    for node in [&seed, &relay, &newcomer] {
        *node.peers.write().unwrap() = super::super::peers::Book::memory(true);
    }
    let seed = Arc::new(Mutex::new(seed));
    let relay = Arc::new(Mutex::new(relay));
    let newcomer = Arc::new(Mutex::new(newcomer));
    let mut bootstrap = Servers::new();
    let mut servers = Servers::new();
    let seed_address = bootstrap.start(seed.clone(), [127, 50, 0, 1]);
    let relay_address = servers.start(relay.clone(), [127, 51, 0, 1]);
    lock(&seed)
        .unwrap()
        .peers
        .write()
        .unwrap()
        .seed(relay_address)
        .unwrap();
    let mut seed_connections = TestConnections::new(seed, Instant::now()).unwrap();
    let mut relay_connections = TestConnections::new(relay.clone(), Instant::now()).unwrap();
    wait_until(|| {
        seed_connections.tick(Instant::now());
        relay_connections.tick(Instant::now());
        seed_connections
            .verified_outbound
            .read()
            .unwrap()
            .contains(&relay_address)
            && lock(&relay).unwrap().selected_tip() == Some(tip)
    });

    servers.start(newcomer.clone(), [127, 52, 0, 1]);
    lock(&newcomer)
        .unwrap()
        .peers
        .write()
        .unwrap()
        .seed(seed_address)
        .unwrap();
    let mut newcomer_connections = TestConnections::new(newcomer.clone(), Instant::now()).unwrap();
    wait_until(|| {
        seed_connections.tick(Instant::now());
        relay_connections.tick(Instant::now());
        newcomer_connections.tick(Instant::now());
        let routes = newcomer_connections.verified_outbound.read().unwrap();
        routes.contains(&seed_address)
            && routes.contains(&relay_address)
            && lock(&newcomer).unwrap().selected_tip() == Some(tip)
    });
    let relay_connection = newcomer_connections.peers[&relay_address]
        .generation
        .unwrap();

    drop(seed_connections);
    drop(bootstrap);
    wait_until(|| {
        newcomer_connections.tick(Instant::now());
        !newcomer_connections
            .verified_outbound
            .read()
            .unwrap()
            .contains(&seed_address)
    });
    let (child, template) = share(&mut lock(&relay).unwrap(), &relay_signer, &relay_wallet);
    assert_eq!(template.job.parent, Parent::Receipt(tip));
    wait_until(|| {
        relay_connections.tick(Instant::now());
        newcomer_connections.tick(Instant::now());
        lock(&newcomer).unwrap().selected_tip() == Some(child)
    });
    assert_eq!(
        newcomer_connections.peers[&relay_address].generation,
        Some(relay_connection)
    );
    let mut newcomer = lock(&newcomer).unwrap();
    let job = prepare_template(
        &mut newcomer,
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

    let (mut seed, seed_signer, seed_wallet, _seed_dir) = setup();
    let (relay, _relay_dir) = crate::node::tests::test_node(None);
    let (leaf, leaf_signer, leaf_wallet, _leaf_dir) = setup();
    let tip = share(&mut seed, &seed_signer, &seed_wallet).0;
    let pool_id = relay.profile.pool_id;
    *relay.peers.write().unwrap() = super::super::peers::Book::memory(true);
    let relay = Arc::new(Mutex::new(relay));
    let leaf = Arc::new(Mutex::new(leaf));
    let mut servers = Servers::new();
    let seed_address = servers.start(Arc::new(Mutex::new(seed)), [127, 45, 0, 1]);
    let relay_address = servers.start(relay.clone(), [127, 45, 0, 2]);
    servers.start(leaf.clone(), [127, 45, 0, 3]);
    lock(&relay)
        .unwrap()
        .peers
        .write()
        .unwrap()
        .seed(seed_address)
        .unwrap();

    let mut connections = TestConnections::new(relay.clone(), Instant::now()).unwrap();
    wait_until(|| {
        connections.tick(Instant::now());
        connections
            .verified_outbound
            .read()
            .unwrap()
            .contains(&seed_address)
    });
    assert!(lock(&relay).unwrap().knows_head(tip));

    // The relay's outbound task learned the parent. Its inbound task must
    // now acquire the child while that outbound session is still active.
    let mut client = Client::new(relay_address, pool_id);
    wait_until(|| {
        client.synchronize(&leaf, &servers.stop).unwrap();
        lock(&leaf).unwrap().knows_head(tip)
    });
    let child = share(&mut lock(&leaf).unwrap(), &leaf_signer, &leaf_wallet).0;
    wait_until(|| {
        connections.tick(Instant::now());
        lock(&relay).unwrap().knows_head(child)
    });
    wait_until(|| {
        connections.tick(Instant::now());
        connections.transport.connected.load(Ordering::Acquire) == 2
    });
    assert!(connections
        .verified_outbound
        .read()
        .unwrap()
        .contains(&seed_address));
    connections.runtime.block_on(async {
        tokio::time::timeout(Duration::from_secs(2), connections.manager.shutdown())
            .await
            .expect("peer task shutdown timed out");
    });
    assert!(connections.verified_outbound.read().unwrap().is_empty());
}

#[test]
fn missing_material_and_unknown_hints_can_come_from_another_peer() {
    use crate::{
        node::tests::share,
        objects::{Key, Kind, Source},
        storage::Object,
    };

    let (mut source, signer, payments, _source_dir) = crate::node::tests::setup();
    let (tip, template) = share(&mut source, &signer, &payments);
    let source = Arc::new(Mutex::new(source));

    let (mut partial, _partial_dir) = crate::node::tests::test_node(None);
    let core = Key::new(Kind::Core, tip);
    partial
        .store
        .stage_checked(&[
            Object::new(core, source.lock().unwrap().store.read(core).unwrap()).unwrap(),
        ])
        .unwrap();
    partial.published.write().unwrap().heads = vec![[99; 32]];
    let (left, _left_dir) = crate::node::tests::test_node(None);
    let pool_id = left.profile.pool_id;
    let left = Arc::new(Mutex::new(left));
    let partial = Arc::new(Mutex::new(partial));
    let mut servers = Servers::new();
    servers.start(left.clone(), [127, 0, 0, 1]);
    let partial_address = servers.start(partial.clone(), [127, 60, 0, 1]);
    let source_address = servers.start(source.clone(), [127, 61, 0, 1]);
    let mut first = Client::new(partial_address, pool_id);
    assert_eq!(first.synchronize(&left, &servers.stop).unwrap(), 0);
    assert!(lock(&left).unwrap().acquisition_heads().is_empty());
    partial.lock().unwrap().published.write().unwrap().heads = vec![tip];
    first.heads_refresh = HeadsRefresh::Scheduled(Instant::now());
    assert_eq!(first.synchronize(&left, &servers.stop).unwrap(), 0);
    let missing = Key::new(Kind::Inventory, template.job.inventory);
    assert_eq!(lock(&left).unwrap().indexed_dependency(tip), Some(missing));
    let generation = first.generation;
    assert_eq!(first.synchronize(&left, &servers.stop).unwrap(), 0);
    assert_eq!(first.generation, generation);
    let mut second = Client::new(source_address, pool_id);
    wait_until(|| {
        second.synchronize(&left, &servers.stop).unwrap();
        lock(&left).unwrap().knows_head(tip)
    });
    assert_eq!(
        lock(&left).unwrap().published.read().unwrap().heads,
        vec![tip]
    );
}

#[test]
fn serving_worker_returns_linked_lineage_and_continuation_without_the_node_mutex() {
    use crate::{
        network::Message,
        node::tests::{setup, share_at},
        objects::{Key, Kind},
    };
    let (mut provider, signer, payments, _provider_dir) = setup();
    let time = crate::unix_now_i64();
    let parent = share_at(&mut provider, &signer, &payments, Some(time - 10)).0;
    let tip = share_at(&mut provider, &signer, &payments, Some(time)).0;
    let (target, _target_dir) = crate::node::tests::test_node(None);
    let pool_id = provider.profile.pool_id;
    let provider = Arc::new(Mutex::new(provider));
    let target = Arc::new(Mutex::new(target));
    let mut servers = Servers::new();
    let address = servers.start(provider.clone(), [127, 0, 0, 1]);
    servers.start(target.clone(), [127, 0, 0, 1]);
    let mut client = Client::new(address, pool_id);
    client.handle = target.lock().unwrap().transport.clone();

    let mut guard = provider.lock().unwrap();
    let packet = client
        .request(Message::GetLineage(tip), &servers.stop)
        .unwrap();
    let Message::Reply {
        objects,
        missing,
        deferred,
    } = packet.message()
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

    let request = Message::GetContinuation(vec![parent]);
    let packet = client.request(request.clone(), &servers.stop).unwrap();
    assert!(matches!(
        packet.message(),
        Message::Reply { objects, missing, deferred }
            if objects.iter().map(|object| object.key).eq([Key::new(Kind::Core, tip)])
                && missing.is_empty() && deferred.is_empty()
    ));
    let packet = client
        .request(Message::GetContinuation(vec![tip]), &servers.stop)
        .unwrap();
    assert!(matches!(packet.message(), Message::Tips(tips) if tips == [tip]));

    // Advance LMDB without updating publication, as in the interval between a
    // committed selection and its in-memory publication.
    let revision = guard.store.revision().unwrap().unwrap();
    guard
        .store
        .set_empty_selection(Some(&revision), &revision.anchor, |_| Ok(()))
        .unwrap();
    let packet = client.request(request, &servers.stop).unwrap();
    assert!(matches!(packet.message(), Message::Busy));
}
