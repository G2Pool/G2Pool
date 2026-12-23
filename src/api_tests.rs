use super::{serve, Service};
use crate::{
    codec::{decode, encode, Core, Parent, RewardAppend},
    consensus::Validator,
    node::{
        tests::{
            acquire, losing_share_with_transaction, mine_winning_template, native_block,
            native_reward_key, prepare_template, setup_with_difficulty, synchronized,
        },
        Node,
    },
    objects::{hex, Key, Kind, Source},
    pool::Pool,
    status::runtime::Status,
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
    collections::BTreeMap,
    net::{Ipv4Addr, SocketAddr, TcpListener},
    sync::{mpsc, Arc, Mutex},
    time::Duration,
};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::TcpStream,
    sync::{oneshot, watch},
    task::JoinHandle,
    time::timeout,
};

struct TestServer {
    addr: SocketAddr,
    stop: watch::Sender<bool>,
    task: JoinHandle<Result<()>>,
}

impl TestServer {
    fn start(service: Service) -> Self {
        let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).unwrap();
        listener.set_nonblocking(true).unwrap();
        let addr = listener.local_addr().unwrap();
        let (stop, stop_rx) = watch::channel(false);
        let task = tokio::spawn(serve(listener, Arc::new(service), stop_rx));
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

#[tokio::test]
async fn http_contract_and_routes_without_node_lock() {
    let (node, dir) = crate::node::tests::test_node(None);
    let genesis = hex(&node.profile.genesis);
    let status = Status::new(&node, "testing".into(), dir.path().to_owned(), || 1);
    let expected_health = status.snapshot().unwrap();
    let node = Arc::new(Mutex::new(node));
    let server = TestServer::start(Service::new(node.clone(), status).unwrap());

    // Hold the consensus lock while serving requests, including cold lookups.
    let (locked, ready) = oneshot::channel();
    let (release, held) = mpsc::channel();
    let holder = std::thread::spawn(move || {
        let _guard = node.lock().unwrap();
        locked.send(()).unwrap();
        let _ = held.recv();
    });
    ready.await.unwrap();

    for route in ["/v1/health", "/v1/pool", "/v1/window"] {
        let response = server.get(route).await;
        let expected = response.json(200);
        match route {
            "/v1/health" => assert_eq!(
                expected,
                json!({
                    "state": expected_health.state,
                    "native_syncing": expected_health.native_syncing,
                    "native_sync_status": expected_health.native_sync_status,
                    "pool_recovering": expected_health.pool_recovering,
                    "native_peers": expected_health.native_peer_count,
                    "pool_peers": expected_health.pool_peer_count,
                })
            ),
            "/v1/pool" => assert_eq!(expected["name"], "testing"),
            "/v1/window" => assert!(expected["available"].is_boolean()),
            _ => unreachable!(),
        }
        let etag = &response.headers["etag"];
        assert_eq!(response.headers["cache-control"], "public, max-age=2");
        let reply = server
            .request(&format!(
                "GET {route} HTTP/1.1\r\nHost: localhost\r\nif-none-match: {etag}\r\n\r\n"
            ))
            .await;
        assert_eq!(reply.status, 304);
        assert_eq!(reply.headers, response.headers);
        assert!(reply.body.is_empty());
    }

    let response = server.get("/v1/health").await;
    let etag = &response.headers["etag"];
    let head = server
        .request("HEAD /v1/health HTTP/1.1\r\nHost: localhost\r\n\r\n")
        .await;
    assert_eq!(head.status, 200);
    assert_eq!(head.headers, response.headers);
    assert!(head.body.is_empty());
    let unchanged = server
        .request(&format!(
            "HEAD /v1/health HTTP/1.1\r\nHost: localhost\r\nIf-None-Match: {etag}\r\n\r\n"
        ))
        .await;
    assert_eq!(unchanged.status, 304);
    assert!(unchanged.body.is_empty());
    let unmatched = server
        .request(
            "GET /v1/health HTTP/1.1\r\nHost: localhost\r\nIf-None-Match: \"different\"\r\n\r\n",
        )
        .await;
    assert_eq!(unmatched.json(200), response.json(200));

    let denied = server
        .request("POST /v1/health HTTP/1.1\r\nHost: localhost\r\n\r\n")
        .await;
    denied.assert_error(405);
    assert_eq!(denied.headers["allow"], "GET, HEAD, OPTIONS");

    for target in [
        "/v1/share/01",
        &format!("/v1/share/{}", "g".repeat(64)),
        "/v1/block/not-a-work-id/payouts",
        "/v1/grin/headers",
        "/v1/grin/headers?from=2&to=1",
        "/v1/grin/headers?from=0&to=2000",
        "/v1/grin/headers?from=0&from=1&to=1",
    ] {
        server.get(target).await.assert_error(400);
    }
    for request in [
        "GET HTTP/1.1\r\nHost: localhost\r\n\r\n",
        "GET /v1/health#fragment HTTP/1.1\r\nHost: localhost\r\n\r\n",
        "GET /v1/health HTTP/1.1\r\n\r\n",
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
    assert_eq!(
        server.get("/v1/grin/headers?from=0&to=0").await.json(200),
        json!({"headers":[{"height":0,"hash":genesis}]})
    );
    release.send(()).unwrap();
    holder.join().unwrap();
    server.stop().await;
}

#[tokio::test]
async fn active_window_and_winning_share_report_consensus_payouts() {
    let (mut prior, prior_signer, prior_wallet, dir) = setup_with_difficulty(Some(10_240));
    prior.profile.overrides.share_divisor = Some(400);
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
        &mut crate::consensus::EvalState::default(),
    )
    .plan(&winner.job.parent, &winner.job.anchor, fee)
    .unwrap();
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
    let receipt_limit = profile.receipt_window() - 1;
    let total_units = profile.unit_budget();

    let header_timestamp = winner.block.header.timestamp.timestamp();
    assert!(header_timestamp > second_template.block.header.timestamp.timestamp());

    let pool = Pool::alpha();
    let status = Status::new(&node, pool.name, dir.path().to_owned(), || 3);
    let node = Arc::new(Mutex::new(node));
    let server = TestServer::start(Service::new(node.clone(), status).unwrap());

    let window = server.get("/v1/window").await.json(200);
    assert_eq!(window["available"], true);
    assert_eq!(window["receipts"], 2);
    assert_eq!(window["receipt_limit"], receipt_limit);
    assert_eq!(window["total_units"], total_units);
    assert_eq!(window["next_finder_units"], block_plan.record.current_units);
    let accounts = window["accounts"].as_array().unwrap();
    assert_eq!(accounts.len(), 2);
    let first_account = hex(&prior_signer.account());
    let second_account = hex(&signer.account());
    let prior_row = accounts
        .iter()
        .find(|row| row["account"] == first_account)
        .unwrap();
    let newcomer_row = accounts
        .iter()
        .find(|row| row["account"] == second_account)
        .unwrap();
    assert_eq!(prior_row["shares"], 1);
    assert_eq!(newcomer_row["shares"], 1);
    assert_eq!(prior_row["estimated_gps"], first_gps);
    assert_eq!(newcomer_row["estimated_gps"], second_gps);
    assert_eq!(prior_row["forfeitures"], json!([]));
    assert_eq!(newcomer_row["forfeitures"], json!([]));
    assert_eq!(
        prior_row["units"].as_u64().unwrap()
            + newcomer_row["units"].as_u64().unwrap()
            + window["next_finder_units"].as_u64().unwrap(),
        u64::from(total_units)
    );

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

    let finder_value = block_plan.settle(signer.account()).finder;
    crate::node::tests::assert_finder_amount(&winner, finder_value);
    let payouts = server.get(&payout_route).await.json(200);
    assert_eq!(payouts["work_id"], hex(&work_id));
    assert_eq!(payouts["fees"], fee);
    assert_eq!(payouts["total_reward"], subsidy + fee);
    assert_eq!(payouts["winners_count"], 2);
    let rows = payouts["payouts"].as_array().unwrap();
    assert_eq!(
        rows[0],
        json!({
            "row_index": 0,
            "account": second_account,
            "payable": finder_value,
            "forfeited": 0,
            "verdict_code": 0,
            "verdict_reason": "finder reward",
        })
    );
    assert!(rows[1..]
        .iter()
        .all(|row| row["account"] == first_account && row["verdict_code"] == 0));
    let other_paid: u64 = rows[1..]
        .iter()
        .map(|row| row["payable"].as_u64().unwrap())
        .sum();
    assert_eq!(other_paid, prior_row["payable"].as_u64().unwrap());
    assert_eq!(finder_value + other_paid, subsidy + fee);
    assert_eq!(
        block_plan.record.finder + newcomer_row["payable"].as_u64().unwrap(),
        finder_value
    );
    server.stop().await;

    // Retain the winning core without its reward append.
    let retained = staged
        .iter()
        .find(|object| object.key.kind == Kind::Core)
        .unwrap();
    let reward_append = Key::new(Kind::RewardAppend, winner.job.reward_append);
    let mut orphan_header = winner.block.header.clone();
    orphan_header.prev_hash = Hash::from_vec(&[0xff; 32]);
    prior
        .chain
        .process_block(winner.block, grin_chain::Options::MINE)
        .unwrap();
    let mut core: Core = decode(&retained.bytes).unwrap();
    // The read API uses the header timestamp even if the retained job disagrees.
    core.job.timestamp = header_timestamp - 1;
    let retained = Object::new(retained.key, encode(&core).unwrap()).unwrap();
    core.header.0 = crate::native::native_bytes(&orphan_header).unwrap();
    let orphan = Key::new(Kind::Core, core.work_id());
    let orphan_core = Object::new(orphan, encode(&core).unwrap()).unwrap();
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
    pruned.store.stage_checked(&[retained, orphan_core]).unwrap();
    assert!(matches!(
        pruned.store.read(reward_append),
        Err(Error::Unavailable(_))
    ));
    pruned.publish_snapshot().unwrap();
    let status = Status::new(&pruned, Pool::alpha().name, dir.path().to_owned(), || 0);
    let pruned = Arc::new(Mutex::new(pruned));
    let server = TestServer::start(Service::new(pruned, status).unwrap());
    let fallback = server
        .get(&format!("/v1/share/{}", hex(&work_id)))
        .await
        .json(200);
    assert_eq!(fallback["fees"], fee);
    assert_eq!(fallback["timestamp"], header_timestamp);
    server
        .get(&format!("/v1/share/{}", hex(&orphan.id)))
        .await
        .assert_error(404);
    server
        .get(&format!("/v1/block/{}/payouts", hex(&work_id)))
        .await
        .assert_error(404);
    server.stop().await;
}
