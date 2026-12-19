use super::{lock, outbound, start, Id, Key, Kind, Node, Result};
use crate::{
    codec::Parent,
    mining::{submission::Solutions, Template},
    native::IDLE_RETARGET_BLOCKS,
    node::tests,
    wallet::{payments::tests::Offline, payments::Payments, Signer},
};
use grin_core::{
    core::{hash::Hashed, Block, Transaction},
    global::{self, ChainTypes},
};
use std::{
    collections::BTreeSet,
    io::{self, Read, Write},
    net::{Ipv4Addr, SocketAddr},
    sync::{
        atomic::{AtomicBool, AtomicU64, Ordering},
        Arc, Barrier, Mutex,
    },
    thread,
    time::{Duration, Instant},
};
use tokio::{
    io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt},
    net::{TcpListener, TcpStream},
    runtime::Runtime,
    sync::{mpsc, watch},
    task::{JoinHandle, JoinSet},
};

const POLL: Duration = Duration::from_millis(2);
const TIMEOUT: Duration = Duration::from_secs(45);

#[derive(Clone)]
struct WanCut {
    cut: Arc<AtomicBool>,
    changes: watch::Sender<()>,
}

impl WanCut {
    fn new() -> Self {
        Self {
            cut: Arc::new(AtomicBool::new(false)),
            changes: watch::channel(()).0,
        }
    }

    fn set(&self, cut: bool) {
        if self.cut.swap(cut, Ordering::AcqRel) != cut {
            self.changes.send_replace(());
        }
    }
}

#[derive(Default)]
struct LinkCounters {
    bytes_tx: AtomicU64,
    bytes_rx: AtomicU64,
    connections_opened: AtomicU64,
    frames_forwarded: AtomicU64,
}

#[derive(Clone, Copy, Debug, Default)]
struct Traffic {
    tx: u64,
    rx: u64,
    connections: u64,
    frames: u64,
}

impl Traffic {
    fn since(self, start: Self) -> Self {
        Self {
            tx: self.tx - start.tx,
            rx: self.rx - start.rx,
            connections: self.connections - start.connections,
            frames: self.frames - start.frames,
        }
    }

    fn report(self, label: &str) {
        eprintln!(
            "{label}: bytes={} (tx={} rx={}) connections={} frames={}",
            self.tx + self.rx,
            self.tx,
            self.rx,
            self.connections,
            self.frames
        );
    }
}

struct WanLink {
    address: SocketAddr,
    counters: Arc<LinkCounters>,
    worker: JoinHandle<io::Result<()>>,
}

#[derive(Clone, Copy)]
struct Delay {
    one_way_delay: Duration,
    jitter_ms: u64,
}

impl WanLink {
    fn start(runtime: &Runtime, target: SocketAddr, delay: Delay, cut: WanCut) -> Self {
        let listener = std::net::TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).unwrap();
        let address = listener.local_addr().unwrap();
        listener.set_nonblocking(true).unwrap();
        let counters = Arc::new(LinkCounters::default());
        let counts = counters.clone();
        let worker = runtime.spawn(async move {
            let listener = TcpListener::from_std(listener)?;
            let mut connections = JoinSet::new();
            loop {
                tokio::select! {
                    accepted = listener.accept() => {
                        let (socket, _) = accepted?;
                        let mut changes = cut.changes.subscribe();
                        if cut.cut.load(Ordering::Acquire) {
                            continue;
                        }
                        let counts = counts.clone();
                        connections.spawn(async move {
                            tokio::select! {
                                biased;
                                _ = changes.changed() => {}
                                _ = relay(socket, target, delay, &counts) => {}
                            }
                        });
                    }
                    finished = connections.join_next(), if !connections.is_empty() => {
                        finished.unwrap().expect("WAN connection task panicked");
                    }
                }
            }
        });
        Self {
            address,
            counters,
            worker,
        }
    }

    fn traffic(&self) -> Traffic {
        let counters = &self.counters;
        Traffic {
            tx: counters.bytes_tx.load(Ordering::Relaxed),
            rx: counters.bytes_rx.load(Ordering::Relaxed),
            connections: counters.connections_opened.load(Ordering::Relaxed),
            frames: counters.frames_forwarded.load(Ordering::Relaxed),
        }
    }
}

impl Drop for WanLink {
    fn drop(&mut self) {
        self.worker.abort();
    }
}

async fn relay(
    client: TcpStream,
    target: SocketAddr,
    delay: Delay,
    counters: &LinkCounters,
) -> io::Result<()> {
    let server = TcpStream::connect(target).await?;
    client.set_nodelay(true)?;
    server.set_nodelay(true)?;
    counters.connections_opened.fetch_add(1, Ordering::Relaxed);
    let (from_client, to_client) = client.into_split();
    let (from_server, to_server) = server.into_split();
    tokio::try_join!(
        forward(
            from_client,
            to_server,
            delay,
            &counters.bytes_tx,
            &counters.frames_forwarded
        ),
        forward(
            from_server,
            to_client,
            delay,
            &counters.bytes_rx,
            &counters.frames_forwarded
        )
    )?;
    Ok(())
}

async fn forward(
    mut reader: impl AsyncRead + Unpin,
    mut writer: impl AsyncWrite + Unpin,
    delay: Delay,
    bytes: &AtomicU64,
    frames: &AtomicU64,
) -> io::Result<()> {
    let (queue, mut pending) = mpsc::channel::<(tokio::time::Instant, Vec<u8>)>(64);
    let read = async move {
        let mut buffer = [0; 8192];
        let mut scheduled = tokio::time::Instant::now();
        let mut sequence = 0u64;
        loop {
            let len = reader.read(&mut buffer).await?;
            if len == 0 {
                return Ok(());
            }
            let jitter = sequence.wrapping_mul(0x9e37_79b9_7f4a_7c15).rotate_left(31)
                % delay.jitter_ms.saturating_add(1);
            sequence = sequence.wrapping_add(1);
            scheduled = scheduled.max(
                tokio::time::Instant::now() + delay.one_way_delay + Duration::from_millis(jitter),
            );
            queue
                .send((scheduled, buffer[..len].to_vec()))
                .await
                .map_err(io::Error::other)?;
        }
    };
    let write = async {
        while let Some((at, data)) = pending.recv().await {
            tokio::time::sleep_until(at).await;
            writer.write_all(&data).await?;
            bytes.fetch_add(data.len() as u64, Ordering::Relaxed);
            frames.fetch_add(1, Ordering::Relaxed);
        }
        writer.shutdown().await
    };
    tokio::try_join!(read, write)?;
    Ok(())
}

fn proxy_runtime() -> Runtime {
    tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .unwrap()
}

#[test]
fn wan_link_enforces_rtt_delay_fifo_order_and_partition_cut() {
    let runtime = proxy_runtime();
    let echo = runtime
        .block_on(TcpListener::bind((Ipv4Addr::LOCALHOST, 0)))
        .unwrap();
    let delay = Delay {
        one_way_delay: Duration::from_millis(18),
        jitter_ms: 9,
    };
    let cut = WanCut::new();
    let link = WanLink::start(&runtime, echo.local_addr().unwrap(), delay, cut.clone());
    runtime.spawn(async move {
        let mut echoes = JoinSet::new();
        loop {
            tokio::select! {
                accepted = echo.accept() => {
                    let (stream, _) = accepted.unwrap();
                    let (mut input, mut output) = stream.into_split();
                    echoes.spawn(async move {
                        tokio::io::copy(&mut input, &mut output).await.unwrap();
                    });
                }
                _ = echoes.join_next(), if !echoes.is_empty() => {}
            }
        }
    });

    let connect = || {
        let stream = std::net::TcpStream::connect(link.address).unwrap();
        stream.set_nodelay(true).unwrap();
        stream
            .set_read_timeout(Some(Duration::from_secs(2)))
            .unwrap();
        stream
    };
    let mut stream = connect();
    let started = Instant::now();
    stream.write_all(b"?").unwrap();
    let mut response = [0];
    stream.read_exact(&mut response).unwrap();
    assert_eq!(&response, b"?");
    assert!(started.elapsed() >= 2 * delay.one_way_delay);

    let payload = (0..32_768).map(|i| (i % 251) as u8).collect::<Vec<_>>();
    for part in payload.chunks(4096) {
        stream.write_all(part).unwrap();
        thread::sleep(Duration::from_millis(1));
    }
    let mut received = vec![0; payload.len()];
    stream.read_exact(&mut received).unwrap();
    assert_eq!(received, payload);

    let expect_closed = |socket: &mut std::net::TcpStream| match socket.read(&mut [0]) {
        Ok(0) => {}
        Err(error)
            if matches!(
                error.kind(),
                io::ErrorKind::ConnectionReset | io::ErrorKind::ConnectionAborted
            ) => {}
        result => panic!("expected partition to close socket, got {result:?}"),
    };
    cut.set(true);
    expect_closed(&mut stream);
    expect_closed(&mut connect());
    assert_eq!(link.traffic().connections, 1);
    cut.set(false);

    let mut healed = connect();
    healed.write_all(b"healed").unwrap();
    let mut response = [0; 6];
    healed.read_exact(&mut response).unwrap();
    assert_eq!(&response, b"healed");
    healed.shutdown(std::net::Shutdown::Write).unwrap();
    expect_closed(&mut healed);
    let traffic = link.traffic();
    assert_eq!(traffic.connections, 2);
    assert_eq!(traffic.tx, payload.len() as u64 + response.len() as u64 + 1);
    assert_eq!(traffic.rx, traffic.tx);
    assert!(traffic.frames > 4);
}

struct Miner {
    node: Arc<Mutex<Node>>,
    signer: Signer,
    wallet: Payments<Offline>,
    _dir: tempfile::TempDir,
}

struct Share {
    tip: Id,
    transaction: Key,
    difficulty: u64,
    committed: Instant,
}

struct Sim {
    miners: Vec<Miner>,
    listeners: Vec<SocketAddr>,
    links: Vec<WanLink>,
    routes: Vec<(usize, usize)>,
    stop: Arc<AtomicBool>,
    workers: Vec<thread::JoinHandle<Result<()>>>,
    runtime: Runtime,
    delay: Delay,
    // Avoid measuring contention between scenarios in the same test binary.
    _serial: std::sync::MutexGuard<'static, ()>,
}

impl Sim {
    fn new(count: usize, rtt_ms: u64, native_difficulty: u64, share_divisor: u64) -> Self {
        static SERIAL: Mutex<()> = Mutex::new(());
        let serial = SERIAL.lock().unwrap_or_else(|error| error.into_inner());
        let mut sim = Self {
            miners: vec![],
            listeners: vec![],
            links: vec![],
            routes: vec![],
            stop: Arc::new(AtomicBool::new(false)),
            workers: vec![],
            runtime: proxy_runtime(),
            delay: Delay {
                one_way_delay: Duration::from_millis(rtt_ms / 2),
                jitter_ms: 0,
            },
            _serial: serial,
        };
        for _ in 0..count {
            let (mut node, signer, wallet, dir) = tests::setup_with_limits(
                Some(native_difficulty),
                crate::storage::StorageLimits {
                    heads: 12,
                    ..Default::default()
                },
            );
            // Keep finance history available for the 12-block idle fixture.
            node.profile.extend_finance_fixture(24);
            node.profile.overrides.share_divisor = Some(share_divisor);
            node.store
                .attach_native(node.chain.clone(), node.profile.clone())
                .unwrap();
            // Keep verified loopback seeds from being gossiped into shortcuts.
            *node.peers.write().unwrap() = super::peers::Book::memory(false);

            let (announce, blocks) = std::sync::mpsc::sync_channel(8);
            let chain = node.chain.clone();
            let stop = sim.stop.clone();
            node.native_submissions = Some(announce);
            sim.workers.push(thread::spawn(move || {
                global::set_local_chain_type(ChainTypes::AutomatedTesting);
                crate::mining::submission::submit_peer_winners(&chain, blocks, &stop);
                Ok(())
            }));

            let node = Arc::new(Mutex::new(node));
            let address = std::net::TcpListener::bind((Ipv4Addr::LOCALHOST, 0))
                .unwrap()
                .local_addr()
                .unwrap();
            sim.workers.push(
                start(
                    &[address],
                    node.clone(),
                    sim.stop.clone(),
                    12,
                )
                .unwrap(),
            );
            sim.listeners.push(address);
            sim.miners.push(Miner {
                node,
                signer,
                wallet,
                _dir: dir,
            });
        }
        sim
    }

    fn add_link(&mut self, from: usize, to: usize, cut: WanCut) {
        let link = WanLink::start(&self.runtime, self.listeners[to], self.delay, cut);
        lock(self.node(from))
            .unwrap()
            .peers
            .write().unwrap()
            .seed(link.address)
            .unwrap();
        self.links.push(link);
        self.routes.push((from, to));
    }

    fn start(&mut self) {
        for miner in &self.miners {
            let (node, stop) = (miner.node.clone(), self.stop.clone());
            self.workers
                .push(thread::spawn(move || outbound::maintain(node, stop)));
        }
        self.qualify();
    }

    fn qualify(&self) {
        self.wait("qualifying all configured links", || {
            self.routes
                .iter()
                .zip(&self.links)
                .all(|(&(from, _), link)| {
                    lock(self.node(from))
                        .unwrap()
                        .verified_outbound
                        .read().unwrap()
                        .contains(&link.address)
                })
        });
    }

    fn node(&self, index: usize) -> &Arc<Mutex<Node>> {
        &self.miners[index].node
    }

    fn wait(&self, label: &str, mut condition: impl FnMut() -> bool) {
        let deadline = Instant::now() + TIMEOUT;
        while !condition() {
            assert!(
                self.workers.iter().all(|worker| !worker.is_finished()),
                "worker stopped while {label}"
            );
            assert!(
                Instant::now() < deadline,
                "{label} timed out\n{}",
                self.state()
            );
            thread::sleep(POLL);
        }
    }

    fn state(&self) -> String {
        self.miners.iter().enumerate().map(|(index, miner)| {
            let node = lock(&miner.node).unwrap();
            format!(
                "N{index} native={} selected={:?} heads={:?} pins={:?} connected={} verified={:?}\n",
                node.chain.head().unwrap().height,
                node.selected_tip().map(|id| crate::objects::hex(&id)),
                node.published.read().unwrap().heads.iter().map(|id| crate::objects::hex(id)).collect::<Vec<_>>(),
                node.active_acquisition_pins().iter().map(|id| crate::objects::hex(id)).collect::<Vec<_>>(),
                node.connected.load(Ordering::Acquire),
                *node.verified_outbound.read().unwrap(),
            )
        }).collect()
    }

    fn propagation(&self, share: &Share, targets: &[usize]) -> Vec<Duration> {
        let mut elapsed = vec![None; targets.len()];
        self.wait("waiting for first knows_head observations", || {
            for (&index, observed) in targets.iter().zip(&mut elapsed) {
                if observed.is_none() && lock(self.node(index)).unwrap().knows_head(share.tip) {
                    *observed = Some(share.committed.elapsed());
                }
            }
            elapsed.iter().all(Option::is_some)
        });
        elapsed.into_iter().map(Option::unwrap).collect()
    }

    fn selected(&self, nodes: &[usize], tip: Id) {
        self.wait("waiting for selected tip", || {
            nodes
                .iter()
                .all(|&index| lock(self.node(index)).unwrap().selected_tip() == Some(tip))
        });
    }

    fn consensus(&self, nodes: &[usize], tip: Id) {
        self.selected(nodes, tip);
        self.wait("draining acquisition pins", || {
            nodes.iter().all(|&index| {
                lock(self.node(index))
                    .unwrap()
                    .active_acquisition_pins()
                    .is_empty()
            })
        });
        let mut expected = None;
        for &index in nodes {
            let node = lock(self.node(index)).unwrap();
            assert_eq!(node.selected_tip(), Some(tip), "N{index}");
            tests::assert_waiting_index_consistent(&node);
            let (_, facts) = node.evaluate_cached(tip).unwrap();
            let payout = facts.zero_fee_payout().unwrap();
            if let Some(expected) = &expected {
                assert_eq!(payout, expected, "N{index}");
            } else {
                expected = Some(payout.clone());
            }
        }
    }

    fn mine(&self, miner: usize, timestamp: i64) -> Share {
        self.miners[miner].losing_share(timestamp)
    }

    fn traffic(&self) -> Traffic {
        self.links
            .iter()
            .map(WanLink::traffic)
            .fold(Traffic::default(), |mut total, next| {
                total.tx += next.tx;
                total.rx += next.rx;
                total.connections += next.connections;
                total.frames += next.frames;
                total
            })
    }

    fn assert_no_losing_transactions(&self, shares: &[Share]) {
        for (index, miner) in self.miners.iter().enumerate() {
            let node = lock(&miner.node).unwrap();
            for share in shares {
                // Store::read may reconstruct data from canonical Grin. Use
                // the runtime snapshot to test whether the pool stored TxOnly.
                assert!(
                    !stored_transaction(&node, share.transaction),
                    "N{index} stored TxOnly for losing share {}",
                    crate::objects::hex(&share.tip)
                );
            }
        }
    }

    fn native_block(&self, miner: usize, reward: u32) -> Block {
        let node = lock(self.node(miner)).unwrap();
        tests::native_block(&node, &node.chain.head_header().unwrap(), reward)
    }

    fn apply_native(&self, nodes: &[usize], block: &Block) {
        for &index in nodes {
            let chain = lock(self.node(index)).unwrap().chain.clone();
            chain
                .process_block(block.clone(), grin_chain::Options::NONE)
                .unwrap();
        }
    }

    fn refresh(&self, nodes: &[usize]) {
        for &index in nodes {
            tests::recover(&mut lock(self.node(index)).unwrap());
        }
    }
}

impl Drop for Sim {
    fn drop(&mut self) {
        self.stop.store(true, Ordering::Release);
        self.links.clear();
        for worker in self.workers.drain(..) {
            let result = worker.join();
            if !thread::panicking() {
                result.unwrap().unwrap();
            }
        }
    }
}

impl Miner {
    fn losing_share(&self, timestamp: i64) -> Share {
        global::set_local_chain_type(ChainTypes::AutomatedTesting);
        let mut node = lock(&self.node).unwrap();
        let (tip, template) = tests::losing_share_with_transaction(
            &mut node,
            &self.signer,
            &self.wallet,
            Transaction::empty(),
            Some(timestamp),
        );
        let committed = Instant::now();
        Share {
            tip,
            transaction: Key::new(Kind::Transaction, template.job.transaction_only),
            difficulty: template.job.difficulty,
            committed,
        }
    }

    fn template(&self) -> Template {
        tests::prepare_template(
            &mut lock(&self.node).unwrap(),
            &self.signer,
            &self.wallet,
            Transaction::empty(),
        )
        .unwrap()
    }
}

fn ms(duration: Duration) -> f64 {
    duration.as_secs_f64() * 1000.0
}

fn sample_report(label: &str, samples: &mut [Duration], rtt_ms: f64) {
    samples.sort_unstable();
    let min = ms(samples[0]);
    let median = (ms(samples[(samples.len() - 1) / 2]) + ms(samples[samples.len() / 2])) / 2.0;
    let max = ms(*samples.last().unwrap());
    eprintln!(
        "{label}: n={} min/median/max={min:.3}/{median:.3}/{max:.3} ms, implied RTTs={:.3}/{:.3}/{:.3}",
        samples.len(), min / rtt_ms, median / rtt_ms, max / rtt_ms
    );
}

fn share_epoch() -> i64 {
    crate::unix_now_i64() - 240
}

fn stored_transaction(node: &Node, key: Key) -> bool {
    assert_eq!(key.kind, Kind::Transaction);
    node.store
        .runtime()
        .snapshot()
        .unwrap()
        .object(crate::storage::route(key))
        .unwrap()
        .is_some()
}

#[test]
#[ignore = "WAN multi-node simulation; run with --ignored --nocapture"]
fn wan_multihop_propagation_and_uncle_rate() {
    let mut sim = Sim::new(6, 120, 1024, 4096);
    for index in 0..5 {
        sim.add_link(index, index + 1, WanCut::new());
    }
    sim.start();
    let start = sim.traffic();
    let stamp = share_epoch();
    let mut samples = [const { Vec::new() }; 4];
    let hops = [1, 2, 3, 5];
    let all = [0, 1, 2, 3, 4, 5];
    let mut shares = Vec::new();
    for step in 0..5 {
        let share = sim.mine(0, stamp + step * 10);
        for (samples, elapsed) in samples.iter_mut().zip(sim.propagation(&share, &hops)) {
            samples.push(elapsed);
        }
        sim.selected(&all, share.tip);
        shares.push(share);
    }
    for (hop, samples) in hops.into_iter().zip(&mut samples) {
        sample_report(&format!("multihop hop={hop}"), samples, 120.0);
    }
    sim.traffic().since(start).report("multihop sequential");

    sim.add_link(5, 2, WanCut::new());
    sim.qualify();
    let concurrent_start = sim.traffic();
    let mut selected = shares.last().unwrap().tip;
    for round in 0..6 {
        let start = Barrier::new(3);
        let templates = [(0, 0), (2, 1), (5, 2)].map(|(index, offset)| {
            let miner = &sim.miners[index];
            let mut template = miner.template();
            assert_eq!(template.job.parent, Parent::Receipt(selected));
            // Three miners contribute per round. Space the logical receipt
            // timestamps to keep their combined rate near the pool target.
            let timestamp = stamp + 50 + round * 30 + offset;
            tests::rebind_template(
                &lock(&miner.node).unwrap(),
                &miner.signer,
                &mut template,
                |template| {
                    template.job.timestamp = timestamp;
                    template.block.header.timestamp =
                        chrono::DateTime::from_timestamp(timestamp, 0).unwrap();
                },
            );
            (miner, template)
        });
        let round_shares = thread::scope(|scope| {
            templates
                .into_iter()
                .enumerate()
                .map(|(offset, (miner, mut template))| {
                    let start = &start;
                    scope.spawn(move || {
                        global::set_local_chain_type(ChainTypes::AutomatedTesting);
                        start.wait();
                        thread::sleep(Duration::from_millis(65 * offset as u64));
                        let (tip, objects) = tests::mine_losing_template(&mut template);
                        let mut node = lock(&miner.node).unwrap();
                        tests::admit_mined_template(&mut node, tip, objects);
                        Share {
                            tip,
                            transaction: Key::new(Kind::Transaction, template.job.transaction_only),
                            difficulty: template.job.difficulty,
                            committed: Instant::now(),
                        }
                    })
                })
                .collect::<Vec<_>>()
                .into_iter()
                .map(|worker| worker.join().unwrap())
                .collect::<Vec<_>>()
        });
        sim.wait("exchanging all concurrent sibling shares", || {
            all.iter().all(|&index| {
                let node = lock(sim.node(index)).unwrap();
                round_shares.iter().all(|share| node.knows_head(share.tip))
            })
        });
        selected = lock(sim.node(0)).unwrap().selected_tip().unwrap();
        assert!(round_shares.iter().any(|share| share.tip == selected));
        sim.selected(&all, selected);
        shares.extend(round_shares);
    }
    sim.consensus(&all, selected);
    sim.assert_no_losing_transactions(&shares);
    let node = lock(sim.node(0)).unwrap();
    let (_, facts) = node.evaluate_cached(selected).unwrap();
    let branch = facts.branch().unwrap();
    let primary: BTreeSet<_> = branch.frames.iter().map(|frame| frame.id()).collect();
    let credited: BTreeSet<_> = branch
        .frames
        .iter()
        .flat_map(|frame| frame.contributions().map(|entry| entry.id))
        .collect();
    let concurrent = &shares[5..];
    let concurrent_primary = concurrent
        .iter()
        .filter(|share| primary.contains(&share.tip))
        .count();
    let uncles = concurrent
        .iter()
        .filter(|share| credited.contains(&share.tip) && !primary.contains(&share.tip))
        .count();
    let stale = concurrent.len() - concurrent_primary - uncles;
    eprintln!(
        "multihop concurrent: mined={} total_primary={} concurrent_primary={concurrent_primary} uncles={uncles} stale={stale} uncle_rate={:.2}% converged=6/6 payout_equal=true losing_tx=0 pins=0 waiting_index=consistent",
        concurrent.len(),
        primary.len(),
        100.0 * uncles as f64 / concurrent.len() as f64,
    );
    sim.traffic()
        .since(concurrent_start)
        .report("multihop concurrent");
    sim.traffic().report("multihop whole run");
}

#[test]
#[ignore = "WAN multi-node simulation; run with --ignored --nocapture"]
fn wan_split_brain_partition_reorg_and_heal() {
    let mut sim = Sim::new(6, 100, 128, 4096);
    let bridge = WanCut::new();
    for index in 0..5 {
        let cut = if index == 2 {
            bridge.clone()
        } else {
            WanCut::new()
        };
        sim.add_link(index, index + 1, cut);
    }
    sim.start();
    let all = [0, 1, 2, 3, 4, 5];
    let a = [0, 1, 2];
    let b = [3, 4, 5];
    let mut shares = Vec::new();
    let stamp = share_epoch();
    for index in 0..4 {
        let share = sim.mine(0, stamp + index * 10);
        sim.selected(&all, share.tip);
        shares.push(share);
    }
    sim.consensus(&all, shares.last().unwrap().tip);
    bridge.set(true);
    sim.wait("closing the bridge connection", || {
        !lock(sim.node(2))
            .unwrap()
            .verified_outbound
            .read().unwrap()
            .contains(&sim.links[2].address)
            && lock(sim.node(3)).unwrap().connected.load(Ordering::Acquire) == 1
    });
    let cut_traffic = sim.links[2].traffic();
    let a_first = sim.native_block(0, 400_001);
    sim.apply_native(&a, &a_first);
    let a_second = sim.native_block(0, 400_002);
    sim.apply_native(&a, &a_second);
    let b_first = sim.native_block(3, 400_003);
    sim.apply_native(&b, &b_first);
    assert_ne!(a_first.hash(), b_first.hash());
    assert!(a_second.header.total_difficulty() > b_first.header.total_difficulty());
    sim.refresh(&all);

    let (winning, losing) = thread::scope(|scope| {
        let grow = |nodes: &[usize], count| {
            let mut branch = Vec::new();
            for step in 0..count {
                let share = sim.mine(nodes[0], stamp + 40 + step * 10);
                sim.selected(nodes, share.tip);
                branch.push(share);
            }
            branch
        };
        let left = scope.spawn(move || grow(&a, 8));
        let right = scope.spawn(move || grow(&b, 4));
        (left.join().unwrap(), right.join().unwrap())
    });
    let a_tip = winning.last().unwrap().tip;
    let b_tip = losing.last().unwrap().tip;
    sim.consensus(&a, a_tip);
    sim.consensus(&b, b_tip);
    for (&index, other) in a
        .iter()
        .zip(std::iter::repeat(b_tip))
        .chain(b.iter().zip(std::iter::repeat(a_tip)))
    {
        assert!(!lock(sim.node(index)).unwrap().knows_head(other));
    }
    let cut_delta = sim.links[2].traffic().since(cut_traffic);
    assert_eq!(cut_delta.tx + cut_delta.rx + cut_delta.connections, 0);

    let heal_traffic = sim.traffic();
    let healed = Instant::now();
    bridge.set(false);
    sim.apply_native(&b, &a_first);
    sim.apply_native(&b, &a_second);
    for index in b {
        let node = lock(sim.node(index)).unwrap();
        assert_eq!(node.chain.head_header().unwrap().hash(), a_second.hash());
        assert_eq!(
            node.chain
                .get_header_by_height(b_first.header.height)
                .unwrap()
                .hash(),
            a_first.hash()
        );
    }
    let native_ms = ms(healed.elapsed());
    sim.refresh(&b);
    sim.selected(&all, a_tip);
    let heal_ms = ms(healed.elapsed());
    let heal_delta = sim.traffic().since(heal_traffic);
    sim.consensus(&all, a_tip);
    for index in all {
        let node = lock(sim.node(index)).unwrap();
        assert!(!node.knows_head(b_tip));
    }
    shares.extend(winning);
    shares.extend(losing);
    sim.assert_no_losing_transactions(&shares);
    eprintln!(
        "split brain: base=4 branch_a=8 branch_b=4 orphaned=4 native_reorg={native_ms:.3} ms heal={heal_ms:.3} ms converged=6/6 payout_equal=true losing_tx=0 pins=0 waiting_index=consistent bridge_cut_bytes=0"
    );
    heal_delta.report("split brain heal");
    sim.traffic().report("split brain whole run");
}

#[test]
#[ignore = "WAN multi-node simulation; run with --ignored --nocapture"]
fn wan_idle_collapse_recovery_and_native_winner_race() {
    use grin_core::{
        core::{FeeFields, KernelFeatures},
        libtx::{build, tx_fee, ProofBuilder},
    };

    let mut sim = Sim::new(4, 100, 1024, 4);
    for index in 0..4 {
        sim.add_link(index, (index + 1) % 4, WanCut::new());
    }
    sim.start();
    let all = [0, 1, 2, 3];
    let peers = [1, 2, 3];
    let stamp = share_epoch();
    let mut shares = Vec::new();
    for step in 0..4 {
        let share = sim.mine(0, stamp + step * 10);
        sim.selected(&all, share.tip);
        shares.push(share);
    }
    sim.consensus(&all, shares.last().unwrap().tip);
    let minimum = shares.iter().map(|share| share.difficulty).min().unwrap();
    let funding = 401_000;
    for offset in 0..2 * IDLE_RETARGET_BLOCKS {
        let block = sim.native_block(0, funding + offset as u32);
        sim.apply_native(&all, &block);
    }
    sim.refresh(&all);
    let recovery_traffic = sim.traffic();
    let resumed = sim.mine(0, stamp + 40);
    assert!(
        u128::from(resumed.difficulty) * 2 < u128::from(minimum),
        "recovery {}, incumbent min {minimum}",
        resumed.difficulty
    );
    let recovery = sim.propagation(&resumed, &peers);
    let recovery_delta = sim.traffic().since(recovery_traffic);
    sim.consensus(&all, resumed.tip);
    eprintln!(
        "idle recovery: blocks=12 incumbent_min={minimum} target={} peers_ms={:?}",
        resumed.difficulty,
        recovery.iter().copied().map(ms).collect::<Vec<_>>()
    );
    recovery_delta.report("idle recovery");
    shares.push(resumed);
    sim.assert_no_losing_transactions(&shares);

    let miner = &sim.miners[0];
    let (chain, solutions, mut template) = {
        let mut node = lock(&miner.node).unwrap();
        let subsidy = node.profile.subsidy();
        let (keys, input) = tests::native_reward_key(funding);
        let (_, output) = tests::native_reward_key(funding + 100);
        let fee = tx_fee(1, 1, 1);
        let spend = build::transaction(
            KernelFeatures::Plain {
                fee: FeeFields::new(0, fee).unwrap(),
            },
            &[
                build::coinbase_input(subsidy, input),
                build::output(subsidy - fee, output),
            ],
            &keys,
            &ProofBuilder::new(&keys),
        )
        .unwrap();
        let template =
            tests::prepare_template(&mut node, &miner.signer, &miner.wallet, spend).unwrap();
        (node.chain.clone(), Solutions::new(&node.store), template)
    };
    let (tip, _) = tests::mine_winning_template(&mut template);
    assert!(template.meets_native_target(&template.block.header));
    let winner = template.block.hash();
    let transaction = Key::new(Kind::Transaction, template.job.transaction_only);
    for index in peers {
        let node = lock(sim.node(index)).unwrap();
        assert!(!node.chain.block_exists(winner).unwrap());
        assert!(!stored_transaction(&node, transaction));
    }
    let winner_traffic = sim.traffic();
    let submitted = solutions
        .submit(
            &chain,
            &miner.node,
            &template,
            template.block.header.pow.nonce,
            template.block.header.pow.proof.clone(),
        )
        .unwrap();
    let committed = Instant::now();
    assert!(submitted.pool_accepted && submitted.native_accepted);
    assert_eq!(submitted.work_id, tip);

    let mut received = [None; 3];
    let mut accepted = [None; 3];
    sim.wait("waiting for the native winner over pool transport", || {
        for (slot, index) in peers.into_iter().enumerate() {
            let node = lock(sim.node(index)).unwrap();
            if received[slot].is_none() && node.knows_head(tip) {
                received[slot] = Some(ms(committed.elapsed()));
            }
            if accepted[slot].is_none() && node.chain.head_header().unwrap().hash() == winner {
                assert!(stored_transaction(&node, transaction));
                accepted[slot] = Some(ms(committed.elapsed()));
            }
        }
        received.iter().chain(&accepted).all(Option::is_some)
    });
    let winner_delta = sim.traffic().since(winner_traffic);
    sim.consensus(&all, tip);
    sim.assert_no_losing_transactions(&shares);
    eprintln!(
        "native winner: knows_head_ms={:?} grin_accept_ms={:?} tx_fetched=3/3 converged=4/4 payout_equal=true losing_tx=0 pins=0 waiting_index=consistent",
        received.map(Option::unwrap), accepted.map(Option::unwrap)
    );
    winner_delta.report("native winner");
    sim.traffic().report("idle and native whole run");
}

#[test]
#[ignore = "WAN multi-node simulation; run with --ignored --nocapture"]
fn wan_hostile_attack_storm_preserves_honest_pool() {
    let mut sim = Sim::new(4, 80, 128, 4096);
    for index in 0..4 {
        sim.add_link(index, (index + 1) % 4, WanCut::new());
    }
    sim.start();
    let all = [0, 1, 2, 3];
    let traffic = sim.traffic();
    let stamp = share_epoch();
    let (shares, mut latency) = thread::scope(|scope| {
        let checks = scope.spawn(|| {
            // Drive defensive entry points with local inputs while the honest
            // mesh uses production RPCs.
            let bans = lock(sim.node(0)).unwrap().peers.read().unwrap().bans.clone();
            let ip = "192.0.2.15".parse().unwrap();
            for count in 1..=20 {
                bans.record_protocol_violation(ip, "WAN test fixture");
                assert_eq!(bans.pending_violations(ip), count % 3);
            }
            assert!(bans.contains(ip));
            assert_eq!(super::transport::tests::wan_notice_rejections(), 30);
            tests::speculative_tip_screening_precedes_peer_work_and_acquisition_pins();
            invalid_native_candidates();
        });
        let mut shares = Vec::new();
        let mut latency = Vec::new();
        for step in 0..8 {
            let miner = if step % 2 == 0 { 0 } else { 2 };
            let share = sim.mine(miner, stamp + step * 10);
            let targets: Vec<_> = all.into_iter().filter(|&index| index != miner).collect();
            latency.extend(sim.propagation(&share, &targets));
            sim.selected(&all, share.tip);
            shares.push(share);
        }
        checks.join().unwrap();
        (shares, latency)
    });
    sim.consensus(&all, shares.last().unwrap().tip);
    sim.assert_no_losing_transactions(&shares);
    sample_report(
        "defensive fixtures honest propagation (all peers)",
        &mut latency,
        80.0,
    );
    eprintln!(
        "defensive fixtures: honest=8 stale=0 protocol_violations=20 notices_throttled=30 stale_root_rejected=1 low_diff_rejected=1 reward_append_rejected=1 tx_offset_rejected=1 converged=4/4 payout_equal=true losing_tx=0 pins=0 waiting_index=consistent"
    );
    sim.traffic()
        .since(traffic)
        .report("defensive fixtures honest traffic");
    sim.traffic().report("defensive fixtures whole run");
}

fn invalid_native_candidates() {
    use crate::{
        codec::{decode, Blob, RewardAppend, TxOnly},
        consensus::Validator,
        native,
        storage::Object,
        Error,
    };
    use grin_keychain::BlindingFactor;
    use grin_util::secp::key::ONE_KEY;

    let (mut node, signer, payments, _dir) = tests::setup_with_difficulty(Some(128));
    let initial_head = node.chain.head_header().unwrap().hash();
    for reason in ["reward append roots", "transaction offset"] {
        let mut template =
            tests::prepare_template(&mut node, &signer, &payments, Transaction::empty()).unwrap();
        tests::rebind_template(&node, &signer, &mut template, |template| {
            let replacement = if reason == "reward append roots" {
                let append = template
                    .material
                    .iter()
                    .find(|item| item.key.kind == Kind::RewardAppend)
                    .unwrap();
                let mut append: RewardAppend = decode(&append.bytes).unwrap();
                append.output_slots.0[0] = u16::MAX;
                let object = Object::content(&append).unwrap();
                template.job.reward_append = object.key.id;
                object
            } else {
                let transaction = Transaction {
                    offset: BlindingFactor::from_secret_key(ONE_KEY),
                    ..Transaction::empty()
                };
                let object = Object::content(&TxOnly {
                    native: Blob(native::native_bytes(&transaction).unwrap()),
                })
                .unwrap();
                template.job.transaction_only = object.key.id;
                object
            };
            template
                .material
                .retain(|item| item.key.kind != replacement.key.kind);
            template.material.push(replacement);
        });
        let (tip, objects) = tests::mine_winning_template(&mut template);
        let checked = node.prepare_stage(objects).unwrap().run().unwrap();
        node.finish_stage(checked).unwrap();

        let view = node.view().unwrap();
        let mut validator =
            Validator::bounded(&node.store, &view, node.limits.clone(), node.cancel.clone());
        let result = validator.full_check(tip);
        assert!(
            matches!(&result, Err(Error::CandidateRejected(actual)) if *actual == reason),
            "expected {reason:?}, got {result:?}"
        );
        assert!(node
            .store
            .heads()
            .unwrap()
            .iter()
            .all(|head| head.tip != tip));
        assert!(node.active_acquisition_pins().is_empty());
        assert_eq!(node.chain.head_header().unwrap().hash(), initial_head);
    }
}
