use super::{
    data::{Reader, WindowMetrics},
    initial_cache, serve, serve_connection, Cache, HotCache, Service, MAX_COLD_LOOKUPS,
};
use crate::{
    codec::{decode, encode, Core, Parent, RewardAppend},
    consensus::{CouponVerdict, Validator},
    node::{
        tests::{
            acquire, losing_share_with_transaction, mine_winning_template, native_block,
            native_reward_key, prepare_template, setup_with_difficulty, synchronized,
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
        hash::Hashed,
        FeeFields, KernelFeatures, Transaction,
    },
    libtx::{build, tx_fee, ProofBuilder},
};
use serde_json::{json, Value};
use std::{
    collections::{BTreeMap, BTreeSet},
    net::{Ipv4Addr, SocketAddr, TcpListener},
    sync::{mpsc, Arc, Mutex, RwLock},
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

    fn start_with_slots(
        reader: Arc<Reader>,
        cache: Cache,
        cold_slots: Arc<Semaphore>,
    ) -> Self {
        let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).unwrap();
        listener.set_nonblocking(true).unwrap();
        let addr = listener.local_addr().unwrap();
        let (stop, stop_rx) = watch::channel(false);
        let task = tokio::spawn(serve_with_slots(
            listener, reader, cache, cold_slots, stop_rx,
        ));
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

async fn serve_with_slots(
    listener: TcpListener,
    reader: Arc<Reader>,
    cache: Cache,
    cold_slots: Arc<Semaphore>,
    mut stop: watch::Receiver<bool>,
) -> Result<()> {
    let listener = tokio::net::TcpListener::from_std(listener)?;
    let service = Arc::new(Service {
        reader,
        cache,
        cold_slots,
    });
    while !*stop.borrow() {
        let stream = tokio::select! {
            biased;
            changed = stop.changed() => {
                if changed.is_err() {
                    break;
                }
                continue;
            }
            accepted = listener.accept() => accepted?.0,
        };
        serve_connection(stream, service.clone(), stop.clone()).await;
    }
    Ok(())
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
    let (node, _dir) = crate::node::tests::test_node(None);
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
async fn cold_lookup_limit_is_shared_and_validation_precedes_it() {
    let (node, _dir) = crate::node::tests::test_node(None);
    let cold_slots = Arc::new(Semaphore::new(MAX_COLD_LOOKUPS));
    let full = cold_slots.try_acquire_many(MAX_COLD_LOOKUPS as u32).unwrap();
    let server = TestServer::start_with_slots(
        Arc::new(Reader::new(&node)),
        sample_cache(),
        cold_slots.clone(),
    );
    let targets = [
        (format!("/v1/share/{}", "00".repeat(32)), 503),
        (format!("/v1/block/{}/payouts", "00".repeat(32)), 503),
        ("/v1/grin/headers?from=0&to=0".into(), 503),
        ("/v1/share/zz".into(), 400),
        ("/v1/block/zz/payouts".into(), 400),
        ("/v1/grin/headers?from=0&to=2000".into(), 400),
    ];
    for (target, status) in targets {
        let reply = server.get(&target).await;
        reply.assert_error(status);
        if status == 503 {
            assert_eq!(reply.headers["retry-after"], "1");
        }
    }
    assert_eq!(
        server.get("/v1/health").await.json(200),
        json!({"state": "testing"})
    );
    drop(full);
    assert_eq!(
        server
            .get("/v1/grin/headers?from=0&to=0")
            .await
            .json(200)["headers"][0]["height"],
        0
    );
    server.stop().await;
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
        &mut crate::consensus::EvalState::default(),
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

    let header_timestamp = winner.block.header.timestamp.timestamp();
    assert!(header_timestamp > second_template.block.header.timestamp.timestamp());

    // Uncle work contributes to pool/account GPS without changing primary
    // interval, and missing material suppresses GPS estimates.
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
    let metrics = WindowMetrics::calculate(&sampled, profile, &node.store.snapshot().unwrap(), &node.chain);
    assert_eq!(metrics.avg_share_interval_secs, Some(elapsed as f64));
    assert!((metrics.pool_gps.unwrap() - (first_gps + second_gps + uncle_gps)).abs() < 1e-10);
    let measured = serde_json::to_value(metrics.window).unwrap();
    let signer_gps = measured["accounts"]
        .as_array()
        .unwrap()
        .iter()
        .find(|row| row["account"] == hex(&signer.account()))
        .unwrap()["estimated_gps"]
        .as_f64()
        .unwrap();
    assert!((signer_gps - (second_gps + uncle_gps)).abs() < 1e-10);
    sampled.receipts.last_mut().unwrap().work_id = [0; 32];
    let partial = WindowMetrics::calculate(&sampled, profile, &node.store.snapshot().unwrap(), &node.chain);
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
    assert_eq!(payouts["work_id"], hex(&work_id));
    assert_eq!(payouts["fees"].as_u64(), Some(fee));
    assert_eq!(payouts["total_reward"].as_u64(), Some(subsidy + fee));
    let mut expected_rows = vec![(
        hex(&signer.account()),
        finder_value,
        0u64,
        u64::from(CouponVerdict::Payable as u8),
    )];
    let mut paid_accounts = BTreeSet::from([signer.account()]);
    let mut total_paid = finder_value;
    for row in &block_plan.accounts {
        for outcome in &row.outcomes {
            let payable = outcome.verdict == CouponVerdict::Payable;
            if payable && row.account == signer.account() {
                continue;
            }
            if payable {
                paid_accounts.insert(row.account);
                total_paid += outcome.value;
            }
            expected_rows.push((
                hex(&row.account),
                if payable { outcome.value } else { 0 },
                if payable { 0 } else { outcome.value },
                u64::from(outcome.verdict as u8),
            ));
        }
    }
    assert!(expected_rows.len() > 1);
    assert_eq!(total_paid, subsidy + fee);
    assert_eq!(
        payouts["winners_count"].as_u64(),
        Some(paid_accounts.len() as u64)
    );
    let rows = payouts["payouts"].as_array().unwrap();
    assert_eq!(rows.len(), expected_rows.len());
    for (index, (actual, expected)) in rows.iter().zip(expected_rows).enumerate() {
        assert_eq!(actual["row_index"].as_u64(), Some(index as u64));
        assert_eq!(
            (
                actual["account"].as_str().unwrap().to_owned(),
                actual["payable"].as_u64().unwrap(),
                actual["forfeited"].as_u64().unwrap(),
                actual["verdict_code"].as_u64().unwrap(),
            ),
            expected
        );
        assert!(actual["verdict_reason"]
            .as_str()
            .is_some_and(|reason| !reason.is_empty()));
    }
    assert!(block_plan.paid > payout_unit);
    server.stop().await;
}

#[tokio::test]
async fn pruned_core_share_lookup_falls_back_to_chain_block_fees() {
    let (mut prior, signer, wallet, dir) = setup_with_difficulty(Some(10_240));
    let funding = 530_100;
    for child in funding..funding + 3 {
        let block = native_block(&prior, &prior.chain.head_header().unwrap(), child);
        prior
            .chain
            .process_block(block, grin_chain::Options::MINE)
            .unwrap();
    }
    let _ = crate::node::tests::share(&mut prior, &signer, &wallet);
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
    let mut winner = prepare_template(&mut prior, &signer, &wallet, transfer).unwrap();
    let header_timestamp = winner.block.header.timestamp.timestamp();
    let (work_id, objects) = mine_winning_template(&mut winner);
    let retained = objects
        .into_iter()
        .find(|object| object.key.kind == Kind::Core)
        .unwrap();
    let reward_append = Key::new(Kind::RewardAppend, winner.job.reward_append);
    let receipt_limit = prior.profile.receipt_window() - 1;
    prior
        .chain
        .process_block(winner.block, grin_chain::Options::MINE)
        .unwrap();

    let mut core: Core = decode(&retained.bytes).unwrap();
    // The read API uses the header timestamp even if the retained job disagrees.
    core.job.timestamp = header_timestamp - 1;
    let core = Object::new(retained.key, encode(&core).unwrap()).unwrap();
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
    pruned.store.stage_checked(&[core]).unwrap();
    assert!(matches!(
        pruned.store.read(reward_append),
        Err(Error::Unavailable(_))
    ));
    pruned.publish_snapshot().unwrap();
    let status = Status::new(&pruned, Pool::alpha().name, dir.path().to_owned(), || 0);
    let pruned = Arc::new(Mutex::new(pruned));
    let (cache, _, reader) = initial_cache(&pruned, &status).unwrap();
    let server = TestServer::start(reader, cache);
    let window = server.get("/v1/window").await.json(200);
    assert_eq!(window["receipt_limit"], receipt_limit);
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
