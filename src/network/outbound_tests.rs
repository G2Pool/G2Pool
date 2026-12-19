use super::*;
use crate::network::{HeadsRefresh, HeadsReply};
use std::{
    ops::{Deref, DerefMut},
    thread,
};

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
        self.workers.push(
            super::super::start(&[address], node.clone(), self.stop.clone(), 4).unwrap(),
        );
        let port = lock(&node).unwrap().transport.as_ref().unwrap().listen_port();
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
fn peer_sync_leaves_tokio_worker_responsive_while_node_is_locked() {
    let (node, _signer, _wallet, _dir) = crate::node::tests::setup();
    let pool_id = node.profile.pool_id;
    let node = Arc::new(Mutex::new(node));
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(1)
        .enable_time()
        .build()
        .unwrap();
    let guard = node.lock().unwrap();
    let (started, start) = std::sync::mpsc::channel();
    let sync = runtime.spawn({
        let node = node.clone();
        async move {
            let mut client = Client::new("127.0.0.1:3417".parse().unwrap(), pool_id);
            let stop = AtomicBool::new(false);
            started.send(()).unwrap();
            client.synchronize_async(&node, &stop).await
        }
    });
    let timeout = Duration::from_secs(2);
    start.recv_timeout(timeout).unwrap();

    // Sync starts in the same poll that signals readiness. If it parks the sole
    // worker, the lock-holding thread can still time out and report the failure.
    let (timer, fired) = std::sync::mpsc::channel();
    runtime.spawn(async move {
        tokio::time::sleep(Duration::from_millis(10)).await;
        let _ = timer.send(());
    });
    let responsive = fired.recv_timeout(timeout);
    let sync_pending = !sync.is_finished();
    drop(guard);

    responsive.expect("Tokio timer stalled while peer sync waited for the node lock");
    assert!(sync_pending);
    assert!(matches!(
        runtime.block_on(sync).unwrap(),
        Err(Error::Capacity("pool transport is not running"))
    ));
}

#[test]
fn full_outbound_set_survives_busy_candidates_then_rotates_after_valid_state_exchange() {
    let (left, _left_signer, _left_wallet, _left_dir) = crate::node::tests::setup();
    let (right, _right_signer, _right_wallet, _right_dir) = crate::node::tests::setup();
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
    let honest = servers.start(Arc::new(Mutex::new(honest)), [127, 43, 0, 1]);
    let mut connections = TestConnections::new(left.clone(), Instant::now()).unwrap();
    connections.next_probe = Instant::now();
    connections.tick(Instant::now());
    assert!(connections.peers.is_empty());
    assert!(connections.next_probe > Instant::now());
    lock(&left).unwrap().peers.write().unwrap().seed(addresses[0]).unwrap();
    wait_until(|| {
        connections.tick(Instant::now());
        connections
            .peers
            .get(&addresses[0])
            .is_some_and(|peer| peer.generation.is_some())
    });
    let first = connections.peers[&addresses[0]].generation;
    connections.next_probe = Instant::now();
    connections.tick(Instant::now());
    assert_eq!(connections.peers.len(), 1);
    assert_eq!(connections.peers[&addresses[0]].generation, first);
    for address in &addresses[1..OUTBOUND_PEERS] {
        lock(&left).unwrap().peers.write().unwrap().seed(*address).unwrap();
    }
    wait_until(|| {
        connections.tick(Instant::now());
        assert!(
            connections
                .peers
                .values()
                .filter(|peer| peer.generation.is_none())
                .count()
                <= OUTBOUND_PENDING
        );
        connections
            .peers
            .values()
            .filter(|peer| peer.generation.is_some())
            .count()
            == OUTBOUND_PEERS
    });
    let original: Vec<_> = connections.peers.keys().copied().collect();
    connections.next_probe = Instant::now();
    connections.tick(Instant::now());
    assert_eq!(
        connections.peers.keys().copied().collect::<Vec<_>>(),
        original
    );
    assert_eq!(connections.peers[&addresses[0]].generation, first);
    let busy = right.lock().unwrap();
    // Head replies use the published snapshot even while the node is locked.
    busy.published.write().unwrap().recovering = true;
    for address in &addresses[OUTBOUND_PEERS..] {
        lock(&left).unwrap().peers.write().unwrap().seed(*address).unwrap();
    }
    for _ in 0..OUTBOUND_PENDING {
        let now = Instant::now();
        connections.next_probe = now;
        connections.tick(now);
    }
    // A periodic probe that comes due with every pending slot occupied stays due.
    let due = Instant::now();
    connections.next_probe = due;
    connections.tick(due);
    assert_eq!(connections.next_probe, due);
    wait_until(|| {
        connections.transport.connected.load(Ordering::Acquire) == OUTBOUND_PEERS + OUTBOUND_PENDING
    });
    assert_eq!(connections.peers.len(), OUTBOUND_PEERS + OUTBOUND_PENDING);
    assert_eq!(
        connections
            .peers
            .values()
            .filter(|peer| peer.generation.is_some())
            .count(),
        OUTBOUND_PEERS
    );
    for address in &original {
        assert!(!connections.peers[address].stop.load(Ordering::Acquire));
    }
    let expired = Instant::now() + PROBE_LIFETIME;
    let first_probe = addresses[OUTBOUND_PEERS];
    let second_probe = addresses[OUTBOUND_PEERS + 1];
    let started = expired - PROBE_LIFETIME;
    for (address, started) in [
        (first_probe, started - Duration::from_secs(1)),
        (second_probe, started),
    ] {
        let generation = connections.transport.dialed_generation(address).unwrap();
        let peer = connections.peers.get_mut(&address).unwrap();
        peer.started = started;
        peer.progress.lock().unwrap().download = Some((generation, expired));
    }
    connections.next_probe = expired + peer_interval();
    connections.tick(expired);
    assert_eq!(
        connections.peers.keys().copied().collect::<Vec<_>>(),
        original
    );
    busy.published.write().unwrap().recovering = false;
    drop(busy);

    let eligible = lock(&left).unwrap().peers.read().unwrap().targets(
        crate::unix_now_i64() + 2,
        &[],
        OUTBOUND_PEERS + OUTBOUND_PENDING,
        false,
    );
    assert!(addresses.iter().all(|address| eligible.contains(address)));
    let mut book = super::super::peers::Book::memory(true);
    for address in original.iter().copied().chain([honest]) {
        book.seed(address).unwrap();
    }
    let hint_subnets = 50..58;
    for subnet in hint_subnets.clone() {
        let hint = format!("127.{subnet}.0.1:3417").parse().unwrap();
        assert!(book.learn_from(hint, honest));
    }
    *lock(&left).unwrap().peers.write().unwrap() = book;

    let now = Instant::now();
    connections.next_probe = now + peer_interval();
    let scheduled = connections.next_probe;
    for address in &original {
        let peer = &connections.peers[address];
        let generation = peer.generation.unwrap();
        peer.progress.lock().unwrap().heads = Some((generation, HeadsReply::Busy));
    }
    let peer = &connections.peers[&addresses[0]];
    let generation = peer.generation.unwrap();
    peer.progress.lock().unwrap().heads = Some((generation, HeadsReply::Tips(now)));
    connections.tick(now);
    assert_eq!(connections.next_probe, scheduled);
    let peer = &connections.peers[&addresses[0]];
    peer.progress.lock().unwrap().heads = Some((generation, HeadsReply::Busy));
    connections.tick(now);
    let expedited = now + UNRESPONSIVE_PROBE_DELAY;
    assert_eq!(connections.next_probe, expedited);
    assert!(!connections.peers.contains_key(&honest));
    let now = expedited;
    connections.tick(now);
    assert_eq!(connections.verified_outbound.read().unwrap().len(), OUTBOUND_PEERS);
    let ready = connections.recv_ready(honest);
    let generation = ready.1;
    connections.send.try_send(ready).unwrap();
    // A delayed manager tick should see the completed qualification
    // before applying the candidate's deadline.
    let now = now + PROBE_LIFETIME;
    assert!(!connections.peers[&honest]
        .route_progress()
        .last_download(Some(generation))
        .is_some_and(|last| recent(now, last)));
    let silent = original[0];
    let responsive_idle = original[1];
    for address in &original {
        let peer = &connections.peers[address];
        let generation = peer.generation.unwrap();
        let mut progress = peer.progress.lock().unwrap();
        let checked = if *address == silent {
            now - PROBE_LIFETIME
        } else {
            now
        };
        progress.heads = Some((generation, HeadsReply::Tips(checked)));
        progress.download = (*address != silent && *address != responsive_idle)
            .then_some((generation, now));
    }
    connections.next_probe = now + peer_interval();
    connections.tick(now);
    assert_eq!(connections.peers[&honest].generation, Some(generation));
    assert_eq!(connections.peers.len(), OUTBOUND_PEERS);
    assert!(!connections.peers.contains_key(&silent));
    assert!(connections.peers.contains_key(&responsive_idle));
    wait_until(|| connections.transport.connected.load(Ordering::Acquire) == OUTBOUND_PEERS);
    assert!(lock(&left)
        .unwrap()
        .published
        .read()
        .unwrap()
        .heads
        .contains(&tip));
    let eligible = lock(&left).unwrap().peers.read().unwrap().targets(
        crate::unix_now_i64(),
        &[],
        original.len() + 1 + hint_subnets.len(),
        false,
    );
    assert!(original.iter().all(|address| eligible.contains(address)));

    let new_route = servers.start(right, [127, 44, 0, 1]);
    let honest_generation = connections.peers[&honest].generation;
    let same_route = addresses[OUTBOUND_PEERS];
    for (address, peer) in &connections.peers {
        peer.progress.lock().unwrap().bulk_until = (*address != honest)
            .then(|| (peer.generation.unwrap(), now + super::super::transport::MAX_BULK_TIMEOUT));
    }
    connections.connect(same_route, now, None);
    let ready = connections.recv_ready(same_route);
    connections.send.try_send(ready).unwrap();
    connections.tick(now);
    assert!(!connections.peers.contains_key(&same_route));
    assert_eq!(connections.peers[&honest].generation, honest_generation);
    assert_eq!(connections.peers.len(), OUTBOUND_PEERS);
    wait_until(|| connections.transport.connected.load(Ordering::Acquire) == OUTBOUND_PEERS);
    for peer in connections.peers.values() {
        peer.progress.lock().unwrap().bulk_until = None;
    }

    for candidate in [same_route, new_route] {
        // The sole connection on its route is idle. Every peer on the
        // original route has recent download progress.
        for (address, peer) in &connections.peers {
            peer.progress.lock().unwrap().download =
                (*address != honest).then(|| (peer.generation.unwrap(), now));
        }
        connections.connect(candidate, now, None);
        let ready = connections.recv_ready(candidate);
        let generation = ready.1;
        connections.send.try_send(ready).unwrap();
        connections.tick(now);
        assert_eq!(connections.peers[&candidate].generation, Some(generation));
        assert_eq!(connections.peers[&honest].generation, honest_generation);
        assert_eq!(connections.peers.len(), OUTBOUND_PEERS);
        wait_until(|| connections.transport.connected.load(Ordering::Acquire) == OUTBOUND_PEERS);
    }
}

#[test]
fn busy_bootstrap_seeds_make_room_for_a_known_alternate() {
    let (target, _, _, target_dir) = crate::node::tests::setup();
    let (busy, _, _, _busy_dir) = crate::node::tests::setup();
    let (honest, _, _, _honest_dir) = crate::node::tests::setup();
    busy.native_sync.update(grin_chain::SyncStatus::Initial);
    let status =
        crate::status::runtime::Status::new(&target, "test".into(), target_dir.path().into(), || 0);
    *target.peers.write().unwrap() = super::super::peers::Book::memory(true);
    let target = Arc::new(Mutex::new(target));
    let busy = Arc::new(Mutex::new(busy));
    let mut servers = Servers::new();
    servers.start(target.clone(), [127, 0, 0, 1]);
    let seeds: Vec<_> = (0..OUTBOUND_PENDING)
        .map(|index| servers.start(busy.clone(), [127, 30 + index as u8, 0, 1]))
        .collect();
    let alternate = servers.start(Arc::new(Mutex::new(honest)), [127, 39, 0, 1]);
    {
        let target = lock(&target).unwrap();
        for seed in &seeds {
            target.peers.write().unwrap().seed(*seed).unwrap();
        }
        assert!(target.peers.write().unwrap().learn_from(alternate, seeds[0]));
    }
    let started = Instant::now();
    let mut connections = TestConnections::new(target, started).unwrap();
    connections.tick(started);
    assert!(seeds
        .iter()
        .all(|seed| connections.peers.contains_key(seed)));
    assert!(!connections.peers.contains_key(&alternate));
    wait_until(|| {
        seeds.iter().all(|address| {
            connections.peers[address]
                .route_progress()
                .heads_busy(connections.transport.dialed_generation(*address))
        })
    });
    let snapshot = status.snapshot().unwrap();
    assert_eq!(snapshot.pool_peer_count, seeds.len());
    assert!(snapshot.verified_outbound.is_empty());

    let idle_at = started + super::super::transport::DEADLINE;
    let slow = seeds[0];
    let mut slow_client = Client::new(slow, [0; 32]);
    slow_client.generation = connections.transport.dialed_generation(slow);
    slow_client.progress = connections.peers[&slow].progress.clone();
    let request = super::super::Message::Get(
        (0..11)
            .map(|n| crate::objects::Key::new(crate::objects::Kind::Transaction, [n; 32]))
            .collect(),
    );
    let flight = slow_client.track_bulk(&request).unwrap();
    connections.tick(idle_at);
    assert!(connections.peers.contains_key(&slow));
    assert!(connections.peers.contains_key(&alternate));
    drop(flight);
    connections.tick(idle_at);
    assert!(!connections.peers.contains_key(&slow));
    wait_until(|| {
        connections.tick(Instant::now());
        connections
            .peers
            .get(&alternate)
            .is_some_and(|peer| peer.generation.is_some())
    });
    assert_eq!(
        status.snapshot().unwrap().verified_outbound,
        [alternate]
    );
    drop(connections);
    assert!(status.snapshot().unwrap().verified_outbound.is_empty());
}

#[test]
fn inbound_miner_sharing_the_seed_ip_leaves_the_seed_reachable() {
    let (target, _, _, _target_dir) = crate::node::tests::setup();
    let (visitor, _, _, _visitor_dir) = crate::node::tests::setup();
    let (mut seed, signer, wallet, _seed_dir) = crate::node::tests::setup();
    let (tip, _) = crate::node::tests::share(&mut seed, &signer, &wallet);
    let pool_id = target.profile.pool_id;
    let target = Arc::new(Mutex::new(target));
    let visitor = Arc::new(Mutex::new(visitor));
    let mut servers = Servers::new();
    let target_address = servers.start(target.clone(), [127, 0, 0, 1]);
    let seed_address = servers.start(Arc::new(Mutex::new(seed)), [127, 0, 0, 1]);
    servers.start(visitor.clone(), [127, 0, 0, 1]);
    lock(&target).unwrap().peers.write().unwrap().seed(seed_address).unwrap();

    // The inbound miner connects from the same IP as the seed.
    let mut client = Client::new(target_address, pool_id);
    client.synchronize_turns(&visitor, &servers.stop, 0).unwrap();
    let mut connections = TestConnections::new(target.clone(), Instant::now()).unwrap();
    let inbound = connections.transport.inbound.lock().unwrap().clone();
    assert_eq!(inbound.len(), 1);
    let (&source, &generation) = inbound.iter().next().unwrap();
    assert_eq!(source.ip(), seed_address.ip());
    assert_ne!(source, seed_address);

    connections.tick(Instant::now());
    assert!(connections.peers.contains_key(&seed_address));
    wait_until(|| {
        connections.tick(Instant::now());
        connections.peers[&seed_address].generation.is_some()
            && lock(&target).unwrap().selected_tip() == Some(tip)
    });
    assert_eq!(connections.inbound[&source].generation, Some(generation));
    assert_eq!(connections.transport.connected.load(Ordering::Acquire), 2);
}

#[test]
fn route_qualification_checks_the_remote_selection() {
    let (left, _left_signer, _left_wallet, _left_dir) = crate::node::tests::setup();
    let (mut right, right_signer, right_wallet, _right_dir) = crate::node::tests::setup();
    let (ancestor, _) = crate::node::tests::share(&mut right, &right_signer, &right_wallet);
    let unavailable = [99; 32];
    let published = right.published.clone();
    published.write().unwrap().heads.push(unavailable);
    let pool_id = left.profile.pool_id;
    let left = Arc::new(Mutex::new(left));
    let right = Arc::new(Mutex::new(right));
    let mut servers = Servers::new();
    servers.start(left.clone(), [127, 0, 0, 1]);
    let address = servers.start(right.clone(), [127, 44, 0, 1]);
    let mut client = Client::new(address, pool_id);
    let started = Instant::now();
    let idle_timeout = super::super::transport::DEADLINE;
    client.synchronize_turns(&left, &servers.stop, 1).unwrap();
    let generation = client.generation.unwrap();
    assert_eq!(
        client.route_progress().last_download(Some(generation)),
        None
    );

    client.synchronize_turns(&left, &servers.stop, 2).unwrap();
    assert!(client.verified_connection(&left).unwrap().is_none());
    let progress = client.route_progress();
    let downloaded_at = progress.last_download(Some(generation)).unwrap();
    assert!(recent(started + idle_timeout, downloaded_at));
    assert!(!recent(downloaded_at + idle_timeout, downloaded_at));
    assert_eq!(progress.last_download(None), None);

    client.synchronize(&left, &servers.stop).unwrap();
    assert!(!lock(&left).unwrap().knows_head(unavailable));
    assert!(client.verified_connection(&left).unwrap().is_some());
    let observed = client.observed_selection;
    let (descendant, _) =
        crate::node::tests::share(&mut lock(&right).unwrap(), &right_signer, &right_wallet);
    client.heads_refresh = HeadsRefresh::Scheduled(Instant::now());
    wait_until(|| {
        client.synchronize(&left, &servers.stop).unwrap();
        lock(&left).unwrap().knows_head(descendant)
    });
    client.observed_selection = observed;
    assert_ne!(ancestor, descendant);
    assert!(lock(&left).unwrap().knows_head(ancestor));
    assert_eq!(
        lock(&left).unwrap().published.read().unwrap().heads,
        vec![descendant]
    );
    assert!(client.verified_connection(&left).unwrap().is_some());
    published.write().unwrap().heads = vec![unavailable, descendant];
    client.heads_refresh = HeadsRefresh::Scheduled(Instant::now());
    client.synchronize_turns(&left, &servers.stop, 0).unwrap();
    assert!(client.verified_connection(&left).unwrap().is_none());

    published.write().unwrap().heads.clear();
    client.heads_refresh = HeadsRefresh::Scheduled(Instant::now());
    client.synchronize_turns(&left, &servers.stop, 0).unwrap();
    assert!(client.verified_connection(&left).unwrap().is_some());

    published.write().unwrap().recovering = true;
    client.heads_refresh = HeadsRefresh::Scheduled(Instant::now());
    client.synchronize_turns(&left, &servers.stop, 0).unwrap();
    assert!(client.verified_connection(&left).unwrap().is_none());
    published.write().unwrap().recovering = false;
    client.heads_refresh = HeadsRefresh::Retry(Instant::now());
    client.synchronize_turns(&left, &servers.stop, 0).unwrap();
    assert!(client.verified_connection(&left).unwrap().is_some());
}

#[test]
fn syncing_or_stale_listener_cannot_qualify_as_an_empty_pool() {
    use crate::{
        network::Message,
        node::tests::{native_block, setup},
    };

    let (consumer, _, _, _consumer_dir) = setup();
    let (provider, _, _, _provider_dir) = setup();
    let pool_id = provider.profile.pool_id;
    provider.native_sync.update(grin_chain::SyncStatus::Initial);
    let consumer = Arc::new(Mutex::new(consumer));
    let provider = Arc::new(Mutex::new(provider));
    let mut servers = Servers::new();
    servers.start(consumer.clone(), [127, 0, 0, 1]);
    let address = servers.start(provider.clone(), [127, 48, 0, 1]);
    let mut client = Client::new(address, pool_id);
    let continuation = Message::GetContinuation(vec![[42; 32]]);
    let assert_busy = |client: &mut Client| {
        client
            .synchronize_turns(&consumer, &servers.stop, 0)
            .unwrap();
        assert!(client.verified_connection(&consumer).unwrap().is_none());
        assert!(matches!(client.heads_refresh, HeadsRefresh::Retry(_)));
        let reply = client.request(continuation.clone(), &servers.stop).unwrap();
        assert!(matches!(reply.message(), Message::Busy));
    };
    assert_busy(&mut client);
    let generation = client.generation.unwrap();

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
    client.heads_refresh = HeadsRefresh::Retry(Instant::now());
    assert_busy(&mut client);

    lock(&provider).unwrap().ensure_view().unwrap();
    client.heads_refresh = HeadsRefresh::Retry(Instant::now());
    client
        .synchronize_turns(&consumer, &servers.stop, 0)
        .unwrap();
    assert_eq!(
        client.verified_connection(&consumer).unwrap(),
        Some(generation)
    );
    let reply = client.request(continuation, &servers.stop).unwrap();
    assert!(matches!(reply.message(), Message::Tips(tips) if tips.is_empty()));
}

#[test]
fn idle_verified_outbound_routes_qualify_without_winning_a_share() {
    let (left, _left_signer, _left_wallet, _left_dir) = crate::node::tests::setup();
    let (right, _right_signer, _right_wallet, _right_dir) = crate::node::tests::setup();
    *left.peers.write().unwrap() = super::super::peers::Book::memory(true);
    let left = Arc::new(Mutex::new(left));
    let right = Arc::new(Mutex::new(right));
    let mut servers = Servers::new();
    servers.start(left.clone(), [127, 0, 0, 1]);
    let address = servers.start(right.clone(), [127, 47, 0, 1]);
    lock(&left).unwrap().peers.write().unwrap().learn_from(address, address);
    let mut connections = TestConnections::new(left.clone(), Instant::now()).unwrap();
    wait_until(|| {
        connections.tick(Instant::now());
        // A learned route with transport reachability alone expires after a
        // day. The verified exchange also earns the longer success lifetime,
        // which lets us observe qualification using real loopback transport
        // without making private routes eligible for production gossip.
        lock(&left)
            .unwrap()
            .peers.read().unwrap()
            .targets(crate::unix_now_i64() + 2 * 86400, &[], 1, false)
            .contains(&address)
    });
    assert!(lock(&left)
        .unwrap()
        .published
        .read()
        .unwrap()
        .heads
        .is_empty());
    assert!(lock(&right)
        .unwrap()
        .published
        .read()
        .unwrap()
        .heads
        .is_empty());
}

#[test]
fn unverified_outbound_announcements_do_not_qualify_the_route() {
    let (left, _left_signer, _left_wallet, _left_dir) = crate::node::tests::setup();
    let (right, _right_signer, _right_wallet, _right_dir) = crate::node::tests::setup();
    *left.peers.write().unwrap() = super::super::peers::Book::memory(true);
    right.published.write().unwrap().heads = vec![[99; 32]];
    let left = Arc::new(Mutex::new(left));
    let right = Arc::new(Mutex::new(right));
    let mut servers = Servers::new();
    servers.start(left.clone(), [127, 0, 0, 1]);
    let address = servers.start(right, [127, 48, 0, 1]);
    lock(&left).unwrap().peers.write().unwrap().learn_from(address, address);
    let mut connections = TestConnections::new(left.clone(), Instant::now()).unwrap();
    wait_until(|| {
        connections.tick(Instant::now());
        connections.transport.dialed_generation(address).is_some()
    });
    // Let a complete synchronization return after the unverified tip's
    // missing Core reply, rather than checking only the dial.
    thread::sleep(Duration::from_millis(750));
    assert!(!lock(&left)
        .unwrap()
        .peers.read().unwrap()
        .targets(crate::unix_now_i64() + 2 * 86400, &[], 1, false)
        .contains(&address));
    assert!(connections.peers[&address].generation.is_none());
}

#[test]
fn inbound_listener_hint_is_gossiped_after_outbound_verification() {
    use crate::network::Message;

    let (center, _, _, _center_dir) = crate::node::tests::setup();
    let (leaf, _, _, _leaf_dir) = crate::node::tests::setup();
    let (watcher, _, _, _watcher_dir) = crate::node::tests::setup();
    *center.peers.write().unwrap() = super::super::peers::Book::memory(true);
    let center = Arc::new(Mutex::new(center));
    let book = lock(&center).unwrap().peers.clone();
    let leaf = Arc::new(Mutex::new(leaf));
    let watcher = Arc::new(Mutex::new(watcher));
    let mut servers = Servers::new();
    let center_address = servers.start(center.clone(), [127, 49, 0, 1]);
    let leaf_address = servers.start(leaf.clone(), [127, 0, 0, 1]);
    servers.start(watcher.clone(), [127, 49, 0, 2]);
    let watcher = lock(&watcher).unwrap().transport.clone().unwrap();
    let owner = Arc::new(());
    let advertised = || {
        let packet = watcher
            .request(center_address, None, Message::Peers(0), &owner, &servers.stop)
            .unwrap();
        match packet.message() {
            Message::Addresses(addresses) => Some(addresses.contains(&leaf_address)),
            Message::Busy => None,
            other => panic!("unexpected discovery response: {other:?}"),
        }
    };
    let pool_id = lock(&leaf).unwrap().profile.pool_id;
    let mut client = Client::new(center_address, pool_id);
    client.synchronize_turns(&leaf, &servers.stop, 0).unwrap();
    wait_until(|| {
        book.read().unwrap()
            .targets(crate::unix_now_i64(), &[], OUTBOUND_PEERS, false)
            .contains(&leaf_address)
    });
    wait_until(|| match advertised() {
        Some(shared) => {
            assert!(!shared);
            true
        }
        None => false,
    });

    let mut connections = TestConnections::new(center, Instant::now()).unwrap();
    wait_until(|| {
        connections.tick(Instant::now());
        connections.verified_outbound.read().unwrap().contains(&leaf_address)
    });
    wait_until(|| advertised() == Some(true));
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
    lock(&seed).unwrap().peers.write().unwrap().seed(relay_address).unwrap();
    let mut seed_connections = TestConnections::new(seed, Instant::now()).unwrap();
    let mut relay_connections = TestConnections::new(relay.clone(), Instant::now()).unwrap();
    wait_until(|| {
        seed_connections.tick(Instant::now());
        relay_connections.tick(Instant::now());
        seed_connections.verified_outbound.read().unwrap().contains(&relay_address)
            && lock(&relay).unwrap().selected_tip() == Some(tip)
    });

    servers.start(newcomer.clone(), [127, 52, 0, 1]);
    lock(&newcomer).unwrap().peers.write().unwrap().seed(seed_address).unwrap();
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
    let relay_connection = newcomer_connections.peers[&relay_address].generation.unwrap();

    drop(seed_connections);
    drop(bootstrap);
    wait_until(|| {
        newcomer_connections.tick(Instant::now());
        !newcomer_connections.verified_outbound.read().unwrap().contains(&seed_address)
    });
    let (child, template) = share(&mut lock(&relay).unwrap(), &relay_signer, &relay_wallet);
    assert_eq!(template.job.parent, Parent::Receipt(tip));
    wait_until(|| {
        relay_connections.tick(Instant::now());
        newcomer_connections.tick(Instant::now());
        lock(&newcomer).unwrap().selected_tip() == Some(child)
    });
    assert_eq!(newcomer_connections.peers[&relay_address].generation, Some(relay_connection));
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
fn outbound_only_miner_exchanges_shares_over_its_single_connection() {
    let (mut left, left_signer, left_wallet, _left_dir) = crate::node::tests::setup();
    let (mut right, right_signer, right_wallet, _right_dir) = crate::node::tests::setup();
    crate::node::tests::prepare_template(
        &mut left,
        &left_signer,
        &left_wallet,
        grin_core::core::Transaction::empty(),
    )
    .unwrap();
    crate::node::tests::prepare_template(
        &mut right,
        &right_signer,
        &right_wallet,
        grin_core::core::Transaction::empty(),
    )
    .unwrap();
    *left.peers.write().unwrap() = super::super::peers::Book::memory(true);
    // Use public-network address rules so the loopback announcement cannot open a return route.
    *right.peers.write().unwrap() = super::super::peers::Book::memory(false);
    let left = Arc::new(Mutex::new(left));
    let right = Arc::new(Mutex::new(right));
    let mut servers = Servers::new();
    servers.start(left.clone(), [127, 0, 0, 1]);
    let right_address = servers.start(right.clone(), [127, 46, 0, 1]);
    lock(&left).unwrap().peers.write().unwrap().seed(right_address).unwrap();
    let mut outgoing = TestConnections::new(left.clone(), Instant::now()).unwrap();
    let mut incoming = TestConnections::new(right.clone(), Instant::now()).unwrap();
    wait_until(|| {
        outgoing.tick(Instant::now());
        incoming.tick(Instant::now());
        outgoing
            .peers
            .values()
            .any(|worker| worker.generation.is_some())
            && incoming.inbound.len() == 1
    });
    let tip = crate::node::tests::share(&mut lock(&left).unwrap(), &left_signer, &left_wallet).0;
    wait_until(|| {
        outgoing.tick(Instant::now());
        incoming.tick(Instant::now());
        lock(&right).unwrap().knows_head(tip)
    });
    let child =
        crate::node::tests::share(&mut lock(&right).unwrap(), &right_signer, &right_wallet).0;
    wait_until(|| {
        outgoing.tick(Instant::now());
        incoming.tick(Instant::now());
        lock(&left).unwrap().knows_head(child)
    });
    assert!(incoming.peers.is_empty());
    assert_eq!(incoming.transport.connected.load(Ordering::Acquire), 1);
    assert_eq!(outgoing.transport.connected.load(Ordering::Acquire), 1);
    let (&address, worker) = incoming.inbound.iter().next().unwrap();
    let connection = worker.generation.unwrap();
    incoming.transport.disconnect(address, connection);
    wait_until(|| {
        incoming.tick(Instant::now());
        incoming.inbound.is_empty()
    });
    assert!(incoming.transport.inbound.lock().unwrap().is_empty());
}

#[test]
fn concurrent_inbound_and_outbound_peer_tasks_sync_and_stop_promptly() {
    use crate::node::tests::{setup, share};

    let (mut seed, seed_signer, seed_wallet, _seed_dir) = setup();
    let (relay, _, _, _relay_dir) = setup();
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
        .write().unwrap()
        .seed(seed_address)
        .unwrap();

    let mut connections = TestConnections::new(relay.clone(), Instant::now()).unwrap();
    wait_until(|| {
        connections.tick(Instant::now());
        connections.verified_outbound.read().unwrap().contains(&seed_address)
    });
    assert!(lock(&relay).unwrap().knows_head(tip));
    let outbound = &connections.peers[&seed_address];
    assert!(outbound
        .route_progress()
        .last_download(outbound.generation)
        .is_some());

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
    assert_eq!(connections.inbound.len(), 1);
    let inbound = connections.inbound.values().next().unwrap();
    assert!(inbound
        .route_progress()
        .last_download(inbound.generation)
        .is_some());

    let tasks: Vec<_> = connections
        .peers
        .values()
        .chain(connections.inbound.values())
        .map(|peer| {
            (
                peer.stop.clone(),
                peer.worker.as_ref().unwrap().abort_handle(),
            )
        })
        .collect();
    assert_eq!(tasks.len(), 2);
    assert!(tasks.iter().all(|(_, task)| !task.is_finished()));
    connections.runtime.block_on(async {
        tokio::time::timeout(Duration::from_secs(2), connections.manager.shutdown())
            .await
            .expect("peer task shutdown timed out");
    });
    assert!(tasks
        .iter()
        .all(|(stop, task)| stop.load(Ordering::Acquire) && task.is_finished()));
    assert!(connections.verified_outbound.read().unwrap().is_empty());
    assert!(connections.peers.is_empty());
    assert!(connections.inbound.is_empty());
}

#[test]
fn unknown_hints_allocate_no_session_and_missing_material_can_come_from_another_peer() {
    use crate::objects::{Key, Kind, Source};
    let (left, _left_keys, _left_wallet, _left_dir) = crate::node::tests::setup();
    let (mut partial, _partial_keys, _partial_wallet, _partial_dir) = crate::node::tests::setup();
    let (mut complete, signer, payments, _complete_dir) = crate::node::tests::setup();
    let (tip, template) = crate::node::tests::share(&mut complete, &signer, &payments);
    let key = Key::new(Kind::Core, tip);
    partial
        .store
        .stage(&[crate::storage::Object::new(key, complete.store.read(key).unwrap()).unwrap()])
        .unwrap();
    partial.published.write().unwrap().heads = vec![[99; 32]];
    let pool_id = left.profile.pool_id;
    let left = Arc::new(Mutex::new(left));
    let partial = Arc::new(Mutex::new(partial));
    let mut servers = Servers::new();
    servers.start(left.clone(), [127, 0, 0, 1]);
    let partial_address = servers.start(partial.clone(), [127, 60, 0, 1]);
    let complete_address = servers.start(Arc::new(Mutex::new(complete)), [127, 61, 0, 1]);
    let mut first = Client::new(partial_address, pool_id);
    assert_eq!(first.synchronize(&left, &servers.stop).unwrap(), 0);
    assert!(lock(&left).unwrap().acquisition_heads().unwrap().is_empty());
    partial.lock().unwrap().published.write().unwrap().heads = vec![tip];
    first.heads_refresh = HeadsRefresh::Scheduled(Instant::now());
    assert_eq!(first.synchronize(&left, &servers.stop).unwrap(), 0);
    let missing = Key::new(Kind::Inventory, template.job.inventory);
    assert_eq!(
        lock(&left).unwrap().waiting_for(tip).unwrap(),
        Some(missing)
    );
    let generation = first.generation;
    assert_eq!(first.synchronize(&left, &servers.stop).unwrap(), 0);
    assert_eq!(first.generation, generation);
    let mut second = Client::new(complete_address, pool_id);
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
fn committed_objects_are_served_while_the_node_mutex_is_held() {
    use crate::network::Message;
    use crate::{
        codec::{Inventory, COUPON_LEAVES_PER_ROW},
        objects::{Key, Kind, Source},
        storage::{Object, StorageLimits, Store},
    };
    let (mut provider, signer, payments, dir) = crate::node::tests::setup();
    let tip = crate::node::tests::share(&mut provider, &signer, &payments).0;
    let core = Key::new(Kind::Core, tip);
    let expected = provider.store.read(core).unwrap();
    let good = Object::content(&Inventory {
        owner: [7; 33],
        epoch: provider.view().unwrap().head,
        pages: [[0; 32]; COUPON_LEAVES_PER_ROW],
    })
    .unwrap();
    let path = provider.store.path().to_owned();
    let pool_id = provider.profile.pool_id;
    let temporary = Store::open(
        &dir.path().join("temporary-store"),
        pool_id,
        StorageLimits::default(),
    )
    .unwrap();
    drop(std::mem::replace(&mut provider.store, temporary));
    provider.store = Store::open(&path, pool_id, StorageLimits::default()).unwrap();
    provider.native_sync.update(grin_chain::SyncStatus::Initial);
    let _first = provider.peer_work.acquire().unwrap();
    let _second = provider.peer_work.acquire().unwrap();
    assert!(provider.peer_work.acquire().is_none());
    let (consumer, _, _, _consumer_dir) = crate::node::tests::setup();
    let provider = Arc::new(Mutex::new(provider));
    let consumer = Arc::new(Mutex::new(consumer));
    let mut servers = Servers::new();
    servers.start(consumer.clone(), [127, 0, 0, 1]);
    let address = servers.start(provider.clone(), [127, 0, 0, 1]);
    // A new reply sees commits made after the transport started, even while
    // the node remains locked and Grin cannot validate anything.
    let mut guard = provider.lock().unwrap();
    guard.store.stage(std::slice::from_ref(&good)).unwrap();
    let stop = AtomicBool::new(false);
    let mut client = Client::new(address, pool_id);
    client.handle = consumer.lock().unwrap().transport.clone();
    let packet = client
        .request(Message::Get(vec![core, good.key]), &stop)
        .unwrap();
    let Message::Reply {
        objects,
        missing,
        deferred,
    } = packet.message()
    else {
        panic!("expected object reply")
    };
    assert_eq!(objects.len(), 2);
    assert!(objects
        .iter()
        .any(|object| object.key == core && object.bytes == expected));
    assert!(objects
        .iter()
        .any(|object| object.key == good.key && object.bytes == good.bytes));
    assert!(missing.is_empty());
    assert!(deferred.is_empty());
    drop(guard);
}

#[test]
fn forward_continuation_requires_a_matching_storage_revision_without_the_node_mutex() {
    use crate::{
        network::Message,
        node::tests::{setup, share_at},
        objects::{Key, Kind},
    };
    let (mut provider, signer, payments, _provider_dir) = setup();
    let time = crate::unix_now_i64();
    let parent = share_at(&mut provider, &signer, &payments, Some(time - 10)).0;
    let tip = share_at(&mut provider, &signer, &payments, Some(time)).0;
    let (consumer, _, _, _consumer_dir) = setup();
    let pool_id = provider.profile.pool_id;
    let provider = Arc::new(Mutex::new(provider));
    let consumer = Arc::new(Mutex::new(consumer));
    let mut servers = Servers::new();
    servers.start(consumer.clone(), [127, 0, 0, 1]);
    let address = servers.start(provider.clone(), [127, 0, 0, 1]);
    let mut client = Client::new(address, pool_id);
    client.handle = consumer.lock().unwrap().transport.clone();

    let mut guard = provider.lock().unwrap();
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
    guard.store.clear_selection().unwrap();
    let packet = client.request(request, &servers.stop).unwrap();
    assert!(matches!(packet.message(), Message::Busy));
}

#[test]
fn downloads_the_committed_finder_reward_over_real_transport() {
    use crate::{
        codec::{self, Blob, Reward},
        objects::{Key, Kind, Source},
        storage::Object,
    };
    let (mut source, signer, payments, _source_dir) = crate::node::tests::setup();
    let (tip, template) = crate::node::tests::share(&mut source, &signer, &payments);
    let key = Key::new(Kind::Finder, template.job.finder_reward);
    let mut changed: Reward = codec::decode(&source.store.read(key).unwrap()).unwrap();
    changed.kernel = Blob(vec![1]);
    assert!(matches!(
        Object::new(key, codec::encode(&changed).unwrap()),
        Err(Error::Invalid("object identity"))
    ));
    let (target, _ts, _tp, _target_dir) = crate::node::tests::setup();
    let target = Arc::new(Mutex::new(target));
    let source = Arc::new(Mutex::new(source));
    let mut servers = Servers::new();
    servers.start(target.clone(), [127, 0, 0, 1]);
    let address = servers.start(source.clone(), [127, 0, 0, 1]);
    // Stage everything except the committed finder reward.
    let objects = {
        let provider = source.lock().unwrap();
        let mut keys = provider.store.semantic_keys(&template.pins()).unwrap();
        keys.insert(Key::new(Kind::Core, tip));
        keys.remove(&key);
        keys.into_iter()
            .map(|key| Object::new(key, provider.store.read(key).unwrap()).unwrap())
            .collect::<Vec<_>>()
    };
    for chunk in objects.chunks(32) {
        let stage = target
            .lock()
            .unwrap()
            .prepare_stage(chunk.to_vec())
            .unwrap();
        let checked = stage.run().unwrap();
        target.lock().unwrap().finish_stage(checked).unwrap();
    }
    let pool_id = target.lock().unwrap().profile.pool_id;
    let mut client = Client::new(address, pool_id);
    let stop = AtomicBool::new(false);
    let deadline = Instant::now() + Duration::from_secs(30);
    while !target.lock().unwrap().knows_head(tip) {
        assert!(Instant::now() < deadline, "finder reward acquisition failed to finish");
        match client.synchronize(&target, &stop) {
            Ok(_) | Err(Error::Capacity(_) | Error::EvaluationTime | Error::View) => {}
            Err(error) => panic!("finder reward acquisition failed: {error}"),
        }
    }
    assert_eq!(
        target.lock().unwrap().store.read(key).unwrap(),
        source.lock().unwrap().store.read(key).unwrap()
    );
}

#[test]
fn cached_candidate_rejection_preserves_the_honest_provider_connection() {
    use crate::{
        native,
        node::{tests, PeerTurn},
        objects::{Key, Kind, Source},
        storage::Object,
    };
    use crate::codec::{decode, RewardAppend};
    use grin_core::core::Transaction;

    let (mut donor, signer, payments, _donor_dir) = tests::setup();
    let mut rejected =
        tests::prepare_template(&mut donor, &signer, &payments, Transaction::empty()).unwrap();
    tests::rebind_template(&donor, &signer, &mut rejected, |template| {
        let index = template
            .material
            .iter()
            .position(|object| object.key.kind == Kind::RewardAppend)
            .unwrap();
        let mut append: RewardAppend = decode(&template.material[index].bytes).unwrap();
        append.output_slots.0[0] = 1;
        let object = Object::content(&append).unwrap();
        template.job.reward_append = object.key.id;
        template.material[index] = object;
    });
    let (rejected_tip, mut objects) = tests::mine_template(&mut rejected);
    let supplied = objects.iter().map(|object| object.key).collect();
    objects.extend(
        donor
            .store
            .semantic_keys(&rejected.pins())
            .unwrap()
            .difference(&supplied)
            .map(|key| Object::new(*key, donor.store.read(*key).unwrap()).unwrap()),
    );
    let (honest_tip, _) = tests::share(&mut donor, &signer, &payments);

    let (mut receiver, _, _, _receiver_dir) = tests::setup();
    for chunk in objects.chunks(super::super::REQUEST_KEYS) {
        let verified = receiver.prepare_stage(chunk.to_vec()).unwrap().run().unwrap();
        receiver.finish_stage(verified).unwrap();
    }
    let core = Key::new(Kind::Core, rejected_tip);
    native::Work::verify(&receiver.store.read(core).unwrap(), &receiver.view().unwrap()).unwrap();
    receiver.prepare_ordinary_acquisition(rejected_tip).unwrap();

    let pool_id = receiver.profile.pool_id;
    let receiver = Arc::new(Mutex::new(receiver));
    let mut servers = Servers::new();
    servers.start(receiver.clone(), [127, 0, 0, 1]);
    let address = servers.start(Arc::new(Mutex::new(donor)), [127, 0, 0, 1]);
    let mut client = Client::new(address, pool_id);
    client
        .synchronize_turns(&receiver, &servers.stop, 0)
        .unwrap();
    let generation = client.generation.unwrap();

    // Resume round-robin after the donor's selection so the queued local
    // acquisition gets this turn. The donor never served its package.
    client.sync_cursor = Some(honest_tip);
    assert_eq!(
        client.synchronize_turns(&receiver, &servers.stop, 1).unwrap(),
        0
    );
    {
        let mut node = receiver.lock().unwrap();
        assert!(!node.active_acquisition_pins().contains(&rejected_tip));
        assert!(matches!(
            node.prepare_peer_turn(rejected_tip).unwrap(),
            PeerTurn::Idle
        ));
        assert!(!node.knows_head(rejected_tip));
    }
    assert_eq!(client.generation, Some(generation));
    wait_until(|| {
        client.synchronize(&receiver, &servers.stop).unwrap();
        assert_eq!(client.generation, Some(generation));
        client.verified_connection(&receiver).unwrap() == Some(generation)
    });
    assert!(receiver.lock().unwrap().knows_head(honest_tip));
}
