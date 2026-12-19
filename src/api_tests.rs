use super::{
    data::{Reader, WindowMetrics},
    initial_cache, serve, serve_connection, Cache, HotCache, HotRoute, Service, MAX_COLD_LOOKUPS,
};
use crate::{
    codec::{decode, encode, hash, Core, Parent, RewardAppend},
    consensus::{CouponVerdict, Outcome, Validator},
    node::{
        tests::{
            acquire, losing_share_with_transaction, mine_winning_template, native_block,
            native_reward_key, prepare_template, setup, setup_with_difficulty, synchronized,
        },
        Node,
    },
    objects::{hex, Key, Kind, Source},
    pool::Pool,
    status::{payout::Row, runtime::Status},
    storage::{Object, StorageLimits, Store},
    wallet::payments::{tests::Offline, Payments},
    Error, Result,
};
use grin_core::{
    consensus::graph_weight,
    core::{
        hash::{Hash, Hashed},
        FeeFields, KernelFeatures, Transaction,
    },
    libtx::{build, tx_fee, ProofBuilder},
};
use serde_json::{json, Value};
use std::{
    collections::{BTreeMap, BTreeSet},
    net::{Ipv4Addr, SocketAddr, TcpListener},
    sync::{
        atomic::{AtomicUsize, Ordering},
        mpsc, Arc, Mutex, RwLock,
    },
    time::Duration,
};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::TcpStream,
    sync::{oneshot, watch, Semaphore},
    task::JoinHandle,
    time::timeout,
};

struct TestServer {
    addr: SocketAddr,
    stop: watch::Sender<bool>,
    task: JoinHandle<Result<()>>,
}

impl TestServer {
    fn start(reader: Arc<Reader>, cache: Cache) -> Self {
        let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).unwrap();
        listener.set_nonblocking(true).unwrap();
        let addr = listener.local_addr().unwrap();
        let (stop, stop_rx) = watch::channel(false);
        let task = tokio::spawn(serve(listener, reader, cache, stop_rx));
        Self { addr, stop, task }
    }

    async fn request(&self, request: &str) -> HttpResponse {
        request_to(self.addr, request).await
    }

    async fn get(&self, target: &str) -> HttpResponse {
        get(self.addr, target).await
    }

    async fn stop(self) {
        self.stop.send(true).unwrap();
        timeout(Duration::from_secs(5), self.task)
            .await
            .expect("API did not shut down")
            .unwrap()
            .unwrap();
    }
}

async fn get(addr: SocketAddr, target: &str) -> HttpResponse {
    request_to(
        addr,
        &format!("GET {target} HTTP/1.1\r\nHost: localhost\r\n\r\n"),
    )
    .await
}

async fn request_to(addr: SocketAddr, request: &str) -> HttpResponse {
    timeout(Duration::from_secs(5), async {
        let mut stream = TcpStream::connect(addr).await.unwrap();
        stream.write_all(request.as_bytes()).await.unwrap();
        let mut bytes = Vec::new();
        stream.read_to_end(&mut bytes).await.unwrap();
        HttpResponse::parse(std::str::from_utf8(&bytes).unwrap())
    })
    .await
    .expect("API did not answer the request")
}

#[derive(Debug)]
struct HttpResponse {
    status: u16,
    headers: BTreeMap<String, String>,
    body: String,
}

impl HttpResponse {
    fn parse(wire: &str) -> Self {
        let (head, body) = wire.split_once("\r\n\r\n").unwrap();
        let mut lines = head.split("\r\n");
        let mut status_line = lines.next().unwrap().splitn(3, ' ');
        assert_eq!(status_line.next(), Some("HTTP/1.1"));
        let status = status_line.next().unwrap().parse().unwrap();
        let headers: BTreeMap<_, _> = lines
            .map(|line| {
                let (name, value) = line.split_once(':').unwrap();
                (name.to_ascii_lowercase(), value.trim().to_owned())
            })
            .collect();
        assert_eq!(headers["content-type"], "application/json");
        assert_eq!(headers["x-content-type-options"], "nosniff");
        assert_eq!(headers["connection"], "close");
        assert!(headers["content-length"].parse::<usize>().is_ok());
        Self {
            status,
            headers,
            body: body.to_owned(),
        }
    }

    fn json(&self, status: u16) -> Value {
        assert_eq!(self.status, status, "{self:?}");
        assert_eq!(
            self.headers["content-length"].parse::<usize>().unwrap(),
            self.body.len()
        );
        serde_json::from_str(&self.body).unwrap()
    }

    fn assert_error(&self, status: u16) {
        let body = self.json(status);
        assert_eq!(body.as_object().unwrap().len(), 1);
        assert!(!body["error"].as_str().unwrap().is_empty());
    }
}

fn sample_cache() -> Cache {
    let hot = HotCache::new(
        json!({"state": "testing"}),
        json!({"name": "testing"}),
        json!({"available": false}),
    )
    .unwrap();
    Arc::new(RwLock::new(Arc::new(hot)))
}

#[tokio::test]
async fn http_contract_and_routes_without_node_lock() {
    let (node, _, _, _dir) = setup();
    let server = TestServer::start(Arc::new(Reader::new(&node)), sample_cache());
    let node = Arc::new(Mutex::new(node));

    // Hold the consensus lock while serving requests, including cold lookups.
    let (locked, ready) = oneshot::channel();
    let (release, held) = mpsc::channel();
    let holder = std::thread::spawn(move || {
        let _guard = node.lock().unwrap();
        locked.send(()).unwrap();
        let _ = held.recv();
    });
    ready.await.unwrap();

    for (route, expected) in [
        ("/v1/health", json!({"state": "testing"})),
        ("/v1/pool", json!({"name": "testing"})),
        ("/v1/window", json!({"available": false})),
    ] {
        let response = server.get(route).await;
        assert_eq!(response.json(200), expected);
        let etag = &response.headers["etag"];
        assert_eq!(
            *etag,
            format!(
                "\"{}\"",
                hex(&hash("API_ETAG", response.body.as_bytes()))
            )
        );
        assert_eq!(response.headers["cache-control"], "public, max-age=2");
        let head = server
            .request(&format!("HEAD {route} HTTP/1.1\r\nHost: localhost\r\n\r\n"))
            .await;
        assert_eq!(head.status, 200);
        assert_eq!(head.headers, response.headers);
        assert!(head.body.is_empty());

        for (method, validator) in [
            ("GET", etag.clone()),
            ("GET", format!("\"other\", W/{etag}")),
            ("HEAD", "*".into()),
        ] {
            let reply = server
                .request(&format!(
                    "{method} {route} HTTP/1.1\r\nHost: localhost\r\nif-none-match: {validator}\r\n\r\n"
                ))
                .await;
            assert_eq!(reply.status, 304);
            assert_eq!(reply.headers["etag"], *etag);
            assert_eq!(reply.headers["cache-control"], "public, max-age=2");
            assert!(reply.body.is_empty());
        }
        let unmatched = server
            .request(&format!(
                "GET {route} HTTP/1.1\r\nHost: localhost\r\nIf-None-Match: \"different\"\r\n\r\n"
            ))
            .await;
        assert_eq!(unmatched.json(200), expected);
    }

    assert_eq!(
        server
            .request("GET http://localhost/v1/health HTTP/1.1\r\nHost: localhost\r\n\r\n")
            .await
            .json(200),
        json!({"state": "testing"})
    );

    for request in [
        "POST /v1/health HTTP/1.1\r\nHost: localhost\r\n\r\n",
        "OPTIONS * HTTP/1.1\r\nHost: localhost\r\n\r\n",
        "CONNECT localhost:3417 HTTP/1.1\r\nHost: localhost:3417\r\n\r\n",
    ] {
        let denied = server.request(request).await;
        denied.assert_error(405);
        assert_eq!(denied.headers["allow"], "GET, HEAD");
    }

    for target in [
        "/v1/share/01",
        &format!("/v1/share/{}", "g".repeat(64)),
        "/v1/block/not-a-work-id/payouts",
        "/v1/grin/headers",
        "/v1/grin/headers?from=-1&to=0",
        "/v1/grin/headers?from=2&to=1",
        "/v1/grin/headers?from=0&to=2000",
        "/v1/grin/headers?from=0&to=18446744073709551616",
        "/v1/grin/headers?from=0&from=1&to=1",
    ] {
        server.get(target).await.assert_error(400);
    }
    for request in [
        "GET HTTP/1.1\r\nHost: localhost\r\n\r\n",
        "GET /v1/health HTTP/1.1\r\nHost: localhost\r\nInvalid Header: value\r\n\r\n",
        "GET /v1/health#fragment HTTP/1.1\r\nHost: localhost\r\n\r\n",
        "GET /v1/health HTTP/1.1\r\n\r\n",
        "GET /v1/health HTTP/1.1\r\nHost: localhost\r\nhost: localhost\r\n\r\n",
    ] {
        server.request(request).await.assert_error(400);
    }
    let prefix = "GET /v1/health HTTP/1.1\r\nHost: localhost\r\nX-Fill: ";
    let oversized = format!("{prefix}{}", "x".repeat(8 * 1024 - prefix.len()));
    server.request(&oversized).await.assert_error(400);
    server.get("/v1/unknown").await.assert_error(404);
    server
        .get(&format!("/v1/share/{}", "FF".repeat(32)))
        .await
        .assert_error(404);
    server
        .get(&format!("/v1/block/{}/payouts", "FF".repeat(32)))
        .await
        .assert_error(404);
    assert_eq!(
        server
            .get("/v1/grin/headers?from=18446744073709551615&to=18446744073709551615")
            .await
            .json(200),
        json!({"headers": []})
    );
    release.send(()).unwrap();
    holder.join().unwrap();
    server.stop().await;
}

#[tokio::test]
async fn headers_use_the_header_tip_and_report_missing_ancestors() {
    let (node, _, _, _dir) = setup();
    let genesis = node.chain.head_header().unwrap();
    let first = native_block(&node, &genesis, 150_000);
    let first_header = first.header.clone();
    node.chain
        .process_block(first, grin_chain::Options::MINE)
        .unwrap();
    let announced = native_block(&node, &first_header, 150_001);
    node.chain
        .process_block_header(&announced.header, grin_chain::Options::MINE)
        .unwrap();
    let server = TestServer::start(Arc::new(Reader::new(&node)), sample_cache());
    let range = "/v1/grin/headers?from=0&to=9";
    assert_eq!(
        server.get(range).await.json(200),
        json!({"headers": [
            {"height": 0, "hash": hex(genesis.hash().as_bytes())},
            {"height": 1, "hash": hex(first_header.hash().as_bytes())},
            {"height": 2, "hash": hex(announced.hash().as_bytes())},
        ]})
    );

    // Break a parent link in the native store while leaving the height index intact.
    let mut missing_parent = announced.header;
    missing_parent.prev_hash = Hash::from_vec(&[0xff; 32]);
    let store = node.chain.store();
    let mut batch = store.batch().unwrap();
    batch.save_block_header(&missing_parent).unwrap();
    batch.commit().unwrap();
    server.get(range).await.assert_error(500);
    server.stop().await;
}

#[tokio::test]
async fn cold_lookup_limit_is_shared_and_validation_precedes_it() {
    let (node, _, _, _dir) = setup();
    let cold_slots = Arc::new(Semaphore::new(MAX_COLD_LOOKUPS));
    let full = cold_slots.try_acquire_many(4).unwrap();
    let service = Arc::new(Service {
        reader: Arc::new(Reader::new(&node)),
        cache: sample_cache(),
        cold_slots: cold_slots.clone(),
    });
    let listener = tokio::net::TcpListener::bind((Ipv4Addr::LOCALHOST, 0))
        .await
        .unwrap();
    let addr = listener.local_addr().unwrap();
    let (_stop, stop_rx) = watch::channel(false);
    let targets = [
        (format!("/v1/share/{}", "00".repeat(32)), 503),
        (format!("/v1/block/{}/payouts", "00".repeat(32)), 503),
        ("/v1/grin/headers?from=0&to=0".into(), 503),
        ("/v1/share/zz".into(), 400),
        ("/v1/block/zz/payouts".into(), 400),
        ("/v1/grin/headers?from=0&to=2000".into(), 400),
    ];
    let requests = targets.len() + 2;
    let task = tokio::spawn(async move {
        for _ in 0..requests {
            let (stream, _) = listener.accept().await.unwrap();
            serve_connection(stream, service.clone(), stop_rx.clone()).await;
        }
    });
    for (target, status) in targets {
        let reply = get(addr, &target).await;
        reply.assert_error(status);
        if status == 503 {
            assert_eq!(reply.headers["retry-after"], "1");
        }
    }
    assert_eq!(
        get(addr, "/v1/health").await.json(200),
        json!({"state": "testing"})
    );
    drop(full);
    assert_eq!(
        get(addr, "/v1/grin/headers?from=0&to=0").await.json(200)["headers"][0]["height"],
        0
    );
    task.await.unwrap();
}

#[tokio::test]
async fn hot_refresher_publishes_a_new_etag_when_peer_count_changes() {
    let (node, _, _, dir) = setup();
    let peers = Arc::new(AtomicUsize::new(0));
    let peer_count = peers.clone();
    let status = Status::new(
        &node,
        Pool::alpha().name,
        dir.path().to_owned(),
        move || peer_count.load(Ordering::Relaxed),
    );
    let network = node.profile.network;
    let node = Arc::new(Mutex::new(node));
    let (cache, state, reader) = initial_cache(&node, &status).unwrap();
    let (stop, stop_rx) = watch::channel(false);
    let refresher = tokio::spawn(super::refresh(
        node.clone(),
        status,
        state,
        stop_rx,
        network,
    ));
    let server = TestServer::start(reader, cache);

    let initial = server.get("/v1/health").await;
    assert_eq!(initial.json(200)["native_peers"], 0);
    peers.store(3, Ordering::Relaxed);
    let updated = timeout(super::REFRESH_INTERVAL * 3, async {
        loop {
            let reply = server.get("/v1/health").await;
            if reply.json(200)["native_peers"] == 3 {
                break reply;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    .expect("hot snapshot did not refresh");
    assert_ne!(updated.headers["etag"], initial.headers["etag"]);
    stop.send(true).unwrap();
    timeout(super::REFRESH_INTERVAL, refresher)
        .await
        .expect("refresher did not shut down")
        .unwrap()
        .unwrap();
    server.stop().await;
}

#[test]
fn window_refresh_retries_a_failed_plan_at_the_same_tip() {
    let (mut node, signer, wallet, dir) = setup_with_difficulty(Some(10_240));
    let (tip, _) =
        losing_share_with_transaction(&mut node, &signer, &wallet, Transaction::empty(), None);
    let status = Status::new(&node, Pool::alpha().name, dir.path().to_owned(), || 0);
    let cancel = node.cancel.clone();
    let node = Mutex::new(node);
    cancel.store(true, Ordering::Release);
    let (cache, mut state, _) = initial_cache(&node, &status).unwrap();
    let window = cache.read().unwrap().get(HotRoute::Window);
    let window: Value = serde_json::from_slice(&window.bytes).unwrap();
    assert_eq!(window["available"], false);
    let pool = cache.read().unwrap().get(HotRoute::Pool);
    let pool: Value = serde_json::from_slice(&pool.bytes).unwrap();
    assert_eq!(pool["tip_id"], hex(&tip));
    assert!(pool["share_difficulty"].is_null());
    assert!(pool["share_graphs"].is_null());

    cancel.store(false, Ordering::Release);
    let snapshot = state.data.snapshot(&node, &status).unwrap();
    let window: Value = serde_json::from_slice(&snapshot.get(HotRoute::Window).bytes).unwrap();
    assert_eq!(window["available"], true);
    assert_eq!(window["receipts"], 1);
}

#[tokio::test]
async fn active_window_and_winning_share_report_consensus_payouts() {
    let (mut prior, prior_signer, prior_wallet, dir) = setup_with_difficulty(Some(10_240));
    let funding = 530_100;
    for child in funding..funding + 3 {
        let block = native_block(&prior, &prior.chain.head_header().unwrap(), child);
        prior
            .chain
            .process_block(block, grin_chain::Options::MINE)
            .unwrap();
    }
    let (keys, input) = native_reward_key(funding);
    let (_, output) = native_reward_key(funding + 10);
    let fee = tx_fee(1, 1, 1);
    let subsidy = prior.profile.subsidy();
    let transfer = build::transaction(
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
    let first_timestamp = crate::unix_now_i64() - 60;
    let (first, first_template) = losing_share_with_transaction(
        &mut prior,
        &prior_signer,
        &prior_wallet,
        transfer.clone(),
        Some(first_timestamp),
    );
    let append: RewardAppend = decode(
        &prior
            .store
            .read(Key::new(
                Kind::RewardAppend,
                first_template.job.reward_append,
            ))
            .unwrap(),
    )
    .unwrap();
    assert_eq!(append.hidden_fees().unwrap(), fee);

    let wallet = Payments::create(&dir.path().join("newcomer"), Offline).unwrap();
    let signer = wallet.signer().unwrap();
    let mut node = Node::start(
        prior.chain.clone(),
        prior.profile.clone(),
        Store::open(
            &dir.path().join("newcomer-pool"),
            prior.profile.pool_id,
            StorageLimits::default(),
        )
        .unwrap(),
        prior.limits.clone(),
        synchronized(),
    )
    .unwrap();
    acquire(&prior, &mut node, first);
    let elapsed = 7;
    let (tip, second_template) = losing_share_with_transaction(
        &mut node,
        &signer,
        &wallet,
        Transaction::empty(),
        Some(first_timestamp + elapsed),
    );
    let mut winner = prepare_template(&mut node, &signer, &wallet, transfer).unwrap();
    assert_eq!(winner.job.parent, Parent::Receipt(tip));
    let (work_id, objects) = mine_winning_template(&mut winner);
    // Stage the proof without the fee data or a change to the active window.
    let (appends, staged): (Vec<_>, Vec<_>) = objects
        .into_iter()
        .partition(|object| object.key.kind == Kind::RewardAppend);
    node.store.stage_checked(&staged).unwrap();

    let block_plan = Validator::bounded(
        &node.store,
        &node.view().unwrap(),
        node.limits.clone(),
        node.cancel.clone(),
    )
    .plan(&winner.job.parent, &winner.job.anchor, fee)
    .unwrap()
    .record;
    assert_eq!(block_plan.receipts.len(), 2);
    assert!(block_plan.receipts.iter().all(|row| row.class == 0));
    let profile = &node.profile;
    let graphs = |template: &crate::mining::Template| {
        let weight = graph_weight(template.block.header.height, profile.edge_bits());
        template.job.difficulty as f64 / weight as f64 * f64::from(profile.proof_size())
    };
    let exposure = 2.0 * elapsed as f64;
    let first_gps = graphs(&first_template) / exposure;
    let second_gps = graphs(&second_template) / exposure;
    let share_graphs = graphs(&winner);
    assert_ne!(share_graphs.fract(), 0.0);
    let payout_unit = profile.payout_unit();
    let receipt_limit = profile.receipt_window() - 1;
    let total_units = profile.unit_budget();

    // Use the later winning header as an uncle in a receipt fixture to separate its
    // contribution to the work estimate from its effect on the primary interval.
    let header_timestamp = winner.block.header.timestamp.timestamp();
    assert!(header_timestamp > second_template.block.header.timestamp.timestamp());
    let mut sampled = block_plan.clone();
    let mut uncle = sampled.receipts[0].clone();
    uncle.work_id = work_id;
    uncle.account = signer.account();
    uncle.class = 1;
    let weight = graph_weight(winner.block.header.height, profile.edge_bits());
    uncle.difficulty = winner.native_target().div_ceil(weight) * weight + weight / 2;
    let uncle_gps =
        uncle.difficulty as f64 / weight as f64 * f64::from(profile.proof_size()) / exposure;
    sampled.receipts.push(uncle);
    let forfeiting = &mut sampled.accounts[0];
    let forfeiting_account = hex(&forfeiting.account);
    forfeiting.outcomes.push(Outcome {
        row: 1,
        selected: None,
        verdict: CouponVerdict::Exhausted,
        value: profile.face(1).unwrap(),
    });
    // The reported budget is fixed even when the sampled allocations do not sum to it.
    sampled.current_units = 0;
    let metrics = WindowMetrics::calculate(&sampled, profile, &node.store, &node.chain);
    assert_eq!(metrics.avg_share_interval_secs, Some(elapsed as f64));
    assert!((metrics.pool_gps.unwrap() - (first_gps + second_gps + uncle_gps)).abs() < 1e-10);
    let measured_window = serde_json::to_value(metrics.window).unwrap();
    assert_eq!(measured_window["total_units"], total_units);
    let measured_accounts = measured_window["accounts"].as_array().unwrap();
    let find = |account: &str| {
        measured_accounts
            .iter()
            .find(|row| row["account"] == account)
            .unwrap()
    };
    let gps = find(&hex(&signer.account()))["estimated_gps"]
        .as_f64()
        .unwrap();
    assert!((gps - (second_gps + uncle_gps)).abs() < 1e-10);
    assert!(find(&forfeiting_account)["forfeitures"]
        .as_array()
        .unwrap()
        .contains(&json!(
            "Coupon row 1: all leaves unspent at the native anchor"
        )));
    sampled.receipts.last_mut().unwrap().work_id = [0; 32];
    let partial = WindowMetrics::calculate(&sampled, profile, &node.store, &node.chain);
    assert_eq!(partial.avg_share_interval_secs, Some(elapsed as f64));
    assert_eq!(partial.pool_gps, None);
    let partial_window = serde_json::to_value(partial.window).unwrap();
    assert!(partial_window["accounts"]
        .as_array()
        .unwrap()
        .iter()
        .all(|row| row["estimated_gps"].is_null()));

    let pool = Pool::alpha();
    let status = Status::new(&node, pool.name, dir.path().to_owned(), || 3);
    let node = Arc::new(Mutex::new(node));
    let (cache, _, reader) = initial_cache(&node, &status).unwrap();
    let server = TestServer::start(reader, cache);

    let window = server.get("/v1/window").await.json(200);
    assert_eq!(window["available"], true);
    assert_eq!(window["receipts"], 2);
    assert_eq!(window["receipt_limit"], receipt_limit);
    assert_eq!(window["total_units"], total_units);
    assert_eq!(window["next_finder_units"], block_plan.current_units);
    let mut accounts = block_plan.accounts.iter().collect::<Vec<_>>();
    accounts.sort_by_key(|row| {
        (
            std::cmp::Reverse(row.units),
            std::cmp::Reverse(row.payable()),
            row.account,
        )
    });
    assert_eq!(accounts.len(), 2);
    let actual_accounts = window["accounts"].as_array().unwrap();
    assert_eq!(actual_accounts.len(), accounts.len());
    for (actual, row) in actual_accounts.iter().zip(accounts) {
        let forfeitures = row
            .outcomes
            .iter()
            .filter(|outcome| outcome.verdict != CouponVerdict::Payable)
            .map(|outcome| {
                let row = Row::from(outcome);
                format!("Coupon row {}: {}", row.row, row.reason)
            })
            .collect::<Vec<_>>();
        let estimated_gps = if row.account == prior_signer.account() {
            first_gps
        } else {
            second_gps
        };
        assert_eq!(actual["account"], hex(&row.account));
        assert_eq!(actual["shares"], 1);
        assert_eq!(actual["units"], row.units);
        assert_eq!(actual["payable"], row.payable());
        assert_eq!(actual["estimated_gps"], estimated_gps);
        assert_eq!(actual["forfeitures"], json!(forfeitures));
        let window_pct = f64::from(row.units) / f64::from(total_units) * 100.0;
        let payable_pct = row.payable() as f64 / subsidy as f64 * 100.0;
        assert!((actual["window_pct"].as_f64().unwrap() - window_pct).abs() < 1e-10);
        assert!((actual["payable_pct"].as_f64().unwrap() - payable_pct).abs() < 1e-10);
    }

    let pool = server.get("/v1/pool").await.json(200);
    assert_eq!(pool["tip_id"], hex(&tip));
    assert_eq!(pool["avg_share_interval_secs"], elapsed as f64);
    assert!((pool["pool_gps"].as_f64().unwrap() - (first_gps + second_gps)).abs() < 1e-10);
    assert_eq!(pool["uncle_rate_pct"], 0.0);
    assert_eq!(pool["share_graphs"], share_graphs);

    let losing = server
        .get(&format!("/v1/share/{}", hex(&first).to_ascii_uppercase()))
        .await
        .json(200);
    assert_eq!(losing["work_id"], hex(&first));
    assert!(losing["parent_id"].is_null());
    assert_eq!(losing["is_block"], false);
    assert_eq!(losing["fees"], fee);
    server
        .get(&format!("/v1/block/{}/payouts", hex(&first)))
        .await
        .assert_error(404);

    let payout_route = format!("/v1/block/{}/payouts", hex(&work_id).to_ascii_uppercase());
    server.get(&payout_route).await.assert_error(404);
    node.lock().unwrap().store.stage_checked(&appends).unwrap();

    let winner_hash = hex(winner.block.hash().as_bytes());
    let winning = server.get(&format!("/v1/share/{}", hex(&work_id))).await;
    assert_eq!(
        winning.json(200),
        json!({
            "work_id": hex(&work_id),
            "parent_id": hex(&tip),
            "uncles": [],
            "anchor_height": winner.job.anchor.height,
            "anchor_hash": hex(&winner.job.anchor.hash),
            "timestamp": header_timestamp,
            "share_difficulty": winner.job.difficulty,
            "grin_difficulty": winner.native_target(),
            "account": hex(&signer.account()),
            "is_block": true,
            "grin_hash": winner_hash,
            "fees": fee,
        })
    );

    let finder_value = block_plan.finder
        + block_plan
            .accounts
            .iter()
            .filter(|row| row.account == signer.account())
            .map(|row| row.payable())
            .sum::<u64>();
    crate::node::tests::assert_finder_amount(&winner, finder_value);
    let payouts = server.get(&payout_route).await.json(200);
    let mut expected_rows = vec![json!({
        "row_index": 0,
        "account": hex(&signer.account()),
        "payable": finder_value,
        "forfeited": 0,
        "verdict_code": CouponVerdict::Payable as u8,
        "verdict_reason": "finder reward",
    })];
    let mut paid_accounts = BTreeSet::from([signer.account()]);
    let mut total_paid = finder_value;
    for row in block_plan.accounts {
        for outcome in row.outcomes {
            let payable = outcome.verdict == CouponVerdict::Payable;
            if payable && row.account == signer.account() {
                continue;
            }
            if payable {
                paid_accounts.insert(row.account);
                total_paid += outcome.value;
            }
            let verdict = Row::from(&outcome);
            expected_rows.push(json!({
                "row_index": expected_rows.len(),
                "account": hex(&row.account),
                "payable": if payable { outcome.value } else { 0 },
                "forfeited": if payable { 0 } else { outcome.value },
                "verdict_code": verdict.code,
                "verdict_reason": verdict.reason,
            }));
        }
    }
    assert!(expected_rows.len() > 1);
    assert!(block_plan.paid > payout_unit);
    assert_eq!(total_paid, subsidy + fee);
    assert_eq!(
        payouts,
        json!({
            "work_id": hex(&work_id),
            "fees": fee,
            "total_reward": subsidy + fee,
            "winners_count": paid_accounts.len(),
            "payouts": expected_rows,
        })
    );
    server.stop().await;

    // A retained core can outlive its append and the material for its payout plan.
    prior
        .chain
        .process_block(winner.block, grin_chain::Options::MINE)
        .unwrap();
    let mut pruned = Node::start(
        prior.chain.clone(),
        prior.profile.clone(),
        Store::open(
            &dir.path().join("pruned-pool"),
            prior.profile.pool_id,
            StorageLimits::default(),
        )
        .unwrap(),
        prior.limits.clone(),
        synchronized(),
    )
    .unwrap();
    let retained = staged
        .iter()
        .find(|object| object.key.kind == Kind::Core)
        .unwrap();
    // The read API uses the header timestamp even if the retained job disagrees.
    let mut core: Core = decode(&retained.bytes).unwrap();
    core.job.timestamp = header_timestamp - 1;
    let core = Object::new(retained.key, encode(&core).unwrap()).unwrap();
    pruned.store.stage_checked(&[core]).unwrap();
    assert!(matches!(
        pruned
            .store
            .read(Key::new(Kind::RewardAppend, winner.job.reward_append)),
        Err(Error::Unavailable(_))
    ));
    let mut revision = pruned.revision().unwrap();
    revision.tip = Some(work_id);
    pruned.published.write().unwrap().revision = Some(revision);
    let status = Status::new(&pruned, Pool::alpha().name, dir.path().to_owned(), || 0);
    let pruned = Arc::new(Mutex::new(pruned));
    let (cache, _, reader) = initial_cache(&pruned, &status).unwrap();
    let server = TestServer::start(reader, cache);
    let window = server.get("/v1/window").await.json(200);
    assert_eq!(window["available"], false);
    assert_eq!(window["receipt_limit"], receipt_limit);
    let pool = server.get("/v1/pool").await.json(200);
    assert_eq!(pool["tip_id"], hex(&work_id));
    assert!(pool["share_difficulty"].is_null());
    assert!(pool["share_graphs"].is_null());
    let fallback = server
        .get(&format!("/v1/share/{}", hex(&work_id)))
        .await
        .json(200);
    assert_eq!(fallback["fees"], fee);
    assert_eq!(fallback["timestamp"], header_timestamp);
    server
        .get(&format!("/v1/block/{}/payouts", hex(&work_id)))
        .await
        .assert_error(404);
    server.stop().await;
}
