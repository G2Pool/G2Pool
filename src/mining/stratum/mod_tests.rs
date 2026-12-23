use super::*;

#[test]
fn pool_target_submissions_are_kept_across_selection_and_native_advances() {
    use crate::node::tests::{native_block, prepare_template, setup_with_limits};
    use crate::objects::Source;
    use grin_core::{
        core::{hash::Hashed, BlockHeader, Transaction},
        global,
        pow::{self, Difficulty},
    };

    let (mut node, signer, payments, _dir) = setup_with_limits(Some(10_240), Default::default());
    let template = prepare_template(&mut node, &signer, &payments, Transaction::empty()).unwrap();
    let material = template.material.clone();
    let view = node.view().unwrap();
    let target = view
        .target(&template.job.anchor)
        .unwrap()
        .difficulty
        .to_num();
    assert_eq!(template.native_target, target);
    assert!(template.job.difficulty < target);
    let solve = |mut header: BlockHeader| {
        for _ in 0..8 {
            pow::pow_size(
                &mut header,
                Difficulty::from_num(template.job.difficulty),
                global::proofsize(),
                global::min_edge_bits(),
            )
            .unwrap();
            if header.pow.to_difficulty(header.height).to_num() < target {
                return header;
            }
            header.pow.nonce += 1;
        }
        panic!("test needs a pool share below the native target");
    };
    let first = solve(template.block.header.clone());
    let mut next_nonce = first.clone();
    next_nonce.pow.nonce += 1;
    let late = solve(next_nonce);
    let mut next_nonce = late.clone();
    next_nonce.pow.nonce += 1;
    let after_native_advance = solve(next_nonce);
    let node = Arc::new(Mutex::new(node));
    let mining = Mining::new(node.clone(), || 0).unwrap();
    let (difficulty, _) = mining.pool_miner_difficulty(&template).unwrap();
    let template_id = mining.publish(template).unwrap();
    let mut state = ConnectionState::new(mining.telemetry());
    let (job_id, _) = state.advertise(template_id, difficulty).unwrap();
    let request = |header: &BlockHeader| Submission {
        height: header.height,
        job_id,
        nonce: header.pow.nonce,
        edge_bits: header.pow.proof.edge_bits,
        pow: header.pow.proof.nonces.clone(),
    };
    for object in &material {
        assert!(matches!(
            node.lock().unwrap().store.read(object.key),
            Err(Error::Unavailable(key)) if key == object.key
        ));
    }
    let submit = |header: &BlockHeader| {
        let (admitted, advertised) = mining.admit_submission_for(Ok(request(header)), &state)?;
        mining.submit_for(admitted, None, advertised)
    };
    let result = submit(&first).unwrap();
    assert!(!result.block_found);
    assert!(result.submitted.pool_accepted);
    for object in &material {
        let stored = node.lock().unwrap().store.read(object.key);
        if object.key.kind == crate::objects::Kind::Transaction {
            assert!(matches!(stored, Err(Error::Unavailable(key)) if key == object.key));
        } else {
            assert_eq!(stored.unwrap(), object.bytes);
        }
    }
    assert_eq!(
        result.submitted.block_hash,
        crate::native::hash_bytes(first.hash())
    );
    let tip = node.lock().unwrap().revision().unwrap().tip.unwrap();
    assert_eq!(result.submitted.work_id, tip);
    assert!(matches!(
        mining.current_work_on(
            &mining.native_mining_head().unwrap(),
            &node.lock().unwrap().published.read().unwrap(),
        ),
        Err(Error::View)
    ));

    let result = submit(&late).unwrap();
    assert!(!result.block_found);
    assert!(result.submitted.pool_accepted);
    let late = result.submitted.work_id;
    {
        let node = node.lock().unwrap();
        assert_eq!(node.chain.head().unwrap().height, 0);
        let block = native_block(&node, &node.chain.head_header().unwrap(), 83_001);
        node.chain
            .process_block(block, grin_chain::Options::MINE)
            .unwrap();
    }
    node.lock().unwrap().ensure_view().unwrap();
    let result = submit(&after_native_advance).unwrap();
    assert!(!result.block_found);
    assert!(result.submitted.pool_accepted);
    let after_native_advance = result.submitted.work_id;
    let mut node = node.lock().unwrap();
    let next = prepare_template(&mut node, &signer, &payments, Transaction::empty()).unwrap();
    // The three jobs contributed equal work on the same anchor. Local
    // first-seen tie-breaking keeps the first admitted receipt as parent.
    let expected_parent = tip;
    let uncles = [late, after_native_advance];
    let crate::codec::Parent::Receipt(parent) = next.job.parent else {
        panic!("the next job should build on a submitted share");
    };
    assert_eq!(parent, expected_parent);
    assert_eq!(
        next.job
            .uncles
            .0
            .iter()
            .copied()
            .collect::<std::collections::BTreeSet<_>>(),
        uncles.into_iter().collect()
    );
}

#[test]
fn vardiff_ramps_clamps_and_decays_to_one() {
    let start = Instant::now();
    let mut vardiff = Vardiff::new(start);
    assert_eq!(vardiff.effective_difficulty(3), 1);
    for _ in 0..3 {
        assert!(!vardiff.record_accepted(1, 3, start));
    }
    assert!(vardiff.record_accepted(1, 3, start));
    assert_eq!(vardiff.effective_difficulty(3), 2);
    for _ in 0..3 {
        assert!(!vardiff.record_accepted(2, 3, start));
    }
    assert!(vardiff.record_accepted(2, 3, start));
    assert_eq!(vardiff.effective_difficulty(3), 3);
    for _ in 0..4 {
        assert!(!vardiff.record_accepted(3, 3, start));
    }
    assert_eq!(vardiff.effective_difficulty(3), 3);

    let mut seeded = Vardiff::new(start);
    seeded.seed(8);
    assert_eq!(seeded.effective_difficulty(4), 4);
    assert_eq!(seeded.effective_difficulty(10), 8);

    let mut steady = Vardiff::new(start);
    steady.seed(2);
    for _ in 0..3 {
        assert!(!steady.record_accepted(2, 3, start));
    }
    let window = Duration::from_secs_f64(VARDIFF_TARGET_SECS * f64::from(VARDIFF_RETARGET_SHARES));
    assert!(!steady.record_accepted(2, 3, start + window));
    assert_eq!(steady.effective_difficulty(3), 2);

    let mut vardiff = Vardiff::new(start);
    vardiff.seed(8);
    let idle_after = Duration::from_secs(VARDIFF_IDLE_DECAY_SECS);
    assert!(!vardiff.check_idle(10, start + idle_after - Duration::from_secs(1)));
    let now = start + idle_after;
    assert!(vardiff.check_idle(10, now));
    assert_eq!(vardiff.effective_difficulty(10), 4);
    assert!(!vardiff.check_idle(10, now + idle_after - Duration::from_secs(1)));
    let mut minimum = Vardiff::new(start);
    minimum.seed(2);
    assert!(minimum.check_idle(10, start + idle_after));
    assert_eq!(minimum.effective_difficulty(10), 1);
    assert!(!minimum.check_idle(10, start + idle_after * 2));
}

async fn stratum_line(reader: &mut BufReader<tokio::net::tcp::OwnedReadHalf>) -> Value {
    let line = read_line(reader, Instant::now() + Duration::from_secs(5))
        .await
        .unwrap()
        .unwrap();
    serde_json::from_slice(&line).unwrap()
}

async fn stratum_request(
    reader: &mut BufReader<tokio::net::tcp::OwnedReadHalf>,
    writer: &mut tokio::net::tcp::OwnedWriteHalf,
    request: Value,
) -> Value {
    write_message(writer, &request).await.unwrap();
    stratum_line(reader).await
}

fn spawn_connection(
    socket: TcpStream,
    mining: &Arc<Mining>,
) -> tokio::task::JoinHandle<Result<()>> {
    let mining = mining.clone();
    tokio::spawn(async move {
        let (_stop, signal) = watch::channel(false);
        connection(socket, &mining, signal).await
    })
}

async fn stratum_connect(
    listener: &tokio::net::TcpListener,
    mining: &Arc<Mining>,
    login: &str,
) -> (
    BufReader<tokio::net::tcp::OwnedReadHalf>,
    tokio::net::tcp::OwnedWriteHalf,
    tokio::task::JoinHandle<Result<()>>,
    u64,
) {
    let client = TcpStream::connect(listener.local_addr().unwrap())
        .await
        .unwrap();
    let (socket, _) = listener.accept().await.unwrap();
    let handle = spawn_connection(socket, mining);
    let (reader, mut writer) = client.into_split();
    let mut reader = BufReader::new(reader);
    let reply = stratum_request(
        &mut reader,
        &mut writer,
        json!({"id": 0, "method": "login", "params": {"login": login}}),
    )
    .await;
    assert_eq!(reply["result"], "ok");
    let job = stratum_line(&mut reader).await;
    assert_eq!(job["method"], "job");
    assert_eq!(job["params"]["difficulty"], 1);
    let job_id = job["params"]["job_id"].as_u64().unwrap();
    (reader, writer, handle, job_id)
}

#[tokio::test]
async fn per_connection_vardiff_and_worker_telemetry_isolate_fast_and_slow_rigs() {
    use crate::node::tests::{prepare_template, setup_with_difficulty};
    use grin_core::{
        consensus::graph_weight,
        core::Transaction,
        global,
        pow::{self, Difficulty},
    };

    let (mut node, signer, payments, _dir) = setup_with_difficulty(Some(512));
    node.profile.overrides.share_divisor = Some(4);
    let template = prepare_template(&mut node, &signer, &payments, Transaction::empty()).unwrap();
    let mut header = template.block.header.clone();
    let weight = graph_weight(header.height, header.pow.edge_bits());
    let pool_target = template.job.difficulty;
    assert!(miner_difficulty(pool_target, template.native_target(), weight).unwrap() >= 4);
    let mut proofs = Vec::new();
    while proofs.len() < 4 {
        pow::pow_size(
            &mut header,
            Difficulty::from_num(2 * weight),
            global::proofsize(),
            global::min_edge_bits(),
        )
        .unwrap();
        let difficulty = header.pow.to_difficulty(header.height).to_num();
        if difficulty >= 2 * weight && difficulty < pool_target {
            proofs.push(header.clone());
        }
        header.pow.nonce += 1;
    }
    let low_proof = loop {
        pow::pow_size(
            &mut header,
            Difficulty::from_num(weight),
            global::proofsize(),
            global::min_edge_bits(),
        )
        .unwrap();
        if header.pow.to_difficulty(header.height).to_num() < 2 * weight {
            break header;
        }
        header.pow.nonce += 1;
    };
    let node = Arc::new(Mutex::new(node));
    let mining = Arc::new(Mining::new(node, || 0).unwrap());
    mining.publish(template).unwrap();
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let (mut fast_r, mut fast_w, fast_task, fast_job_id) =
        stratum_connect(&listener, &mining, "asic-fast").await;
    let (mut slow_r, mut slow_w, slow_task, slow_job_id) =
        stratum_connect(&listener, &mining, "gpu-slow").await;
    for (index, header) in proofs.iter().enumerate() {
        let reply = stratum_request(
            &mut fast_r,
            &mut fast_w,
            json!({"id": index + 1, "method": "submit", "params": {
                "height": header.height, "job_id": fast_job_id, "nonce": header.pow.nonce,
                "edge_bits": header.pow.proof.edge_bits, "pow": header.pow.proof.nonces
            }}),
        )
        .await;
        assert_eq!(reply["result"], "ok", "unexpected submit error: {reply}");
    }
    let pushed = stratum_line(&mut fast_r).await;
    assert_eq!(pushed["method"], "job");
    let new_job_id = pushed["params"]["job_id"].as_u64().unwrap();
    assert!(new_job_id > fast_job_id);
    assert_eq!(pushed["params"]["difficulty"], 2);
    let submit_low = |job_id: u64| {
        json!({"id": 5, "method": "submit", "params": {
            "height": low_proof.height, "job_id": job_id, "nonce": low_proof.pow.nonce,
            "edge_bits": low_proof.pow.proof.edge_bits, "pow": low_proof.pow.proof.nonces
        }})
    };
    let low = stratum_request(&mut fast_r, &mut fast_w, submit_low(new_job_id)).await;
    assert_eq!(low["error"]["code"], -32501);
    let mut malformed = submit_low(new_job_id);
    malformed["params"]["pow"] = json!([]);
    let invalid = stratum_request(&mut fast_r, &mut fast_w, malformed).await;
    assert_eq!(invalid["error"]["code"], -32502);
    let accepted = stratum_request(&mut fast_r, &mut fast_w, submit_low(fast_job_id)).await;
    assert_eq!(accepted["result"], "ok");
    let measured_at = Instant::now();
    let before_retry = mining.telemetry().snapshot_at(measured_at);
    let duplicate_slow =
        stratum_request(&mut slow_r, &mut slow_w, submit_low(slow_job_id)).await;
    assert_eq!(duplicate_slow["error"]["code"], -32502);
    let duplicate_fast =
        stratum_request(&mut fast_r, &mut fast_w, submit_low(new_job_id)).await;
    assert_eq!(duplicate_fast["error"]["code"], -32502);
    let fast_status = stratum_request(
        &mut fast_r,
        &mut fast_w,
        json!({"id": 6, "method": "status"}),
    )
    .await;
    assert_eq!(fast_status["result"]["height"], low_proof.height);
    assert_eq!(fast_status["result"]["difficulty"], 2);
    assert_eq!(fast_status["result"]["accepted"], 5);
    assert_eq!(fast_status["result"]["rejected"], 3);
    let slow_status = stratum_request(
        &mut slow_r,
        &mut slow_w,
        json!({"id": 7, "method": "status"}),
    )
    .await;
    assert_eq!(slow_status["result"]["height"], low_proof.height);
    assert_eq!(slow_status["result"]["difficulty"], 1);
    assert_eq!(slow_status["result"]["accepted"], 0);
    assert_eq!(slow_status["result"]["rejected"], 1);
    let snap = mining.telemetry().snapshot_at(measured_at);
    assert_eq!(snap.accepted_pool_shares, 0);
    assert_eq!(snap.accepted_local_shares, 5);
    assert_eq!(snap.rejected_shares, 4);
    assert_eq!(snap.stale_shares, 0);
    assert_eq!(snap.estimated_gps_5m, before_retry.estimated_gps_5m);
    assert_eq!(snap.estimated_gps_15m, before_retry.estimated_gps_15m);
    assert_eq!(snap.connected_workers, 2);
    let fast = snap.workers.iter().find(|w| w.name == "asic-fast").unwrap();
    let slow = snap.workers.iter().find(|w| w.name == "gpu-slow").unwrap();
    assert_eq!(fast.reporting_difficulty, Some(2));
    assert_eq!(fast.accepted_local_shares, 5);
    assert!(fast.estimated_gps_5m > 0.0);
    assert_eq!(slow.reporting_difficulty, Some(1));
    assert_eq!(slow.accepted_local_shares, 0);
    assert_eq!(slow.estimated_gps_15m, 0.0);
    drop(fast_w);
    drop(slow_w);
    fast_task.await.unwrap().unwrap();
    slow_task.await.unwrap().unwrap();
}

#[test]
fn estimated_gps_uses_exact_bucket_span() {
    let origin = Instant::now();
    let mut work = [WorkBucket::default(); GPS_BUCKETS];
    let mut recorded = 0;
    for millis in [
        0, 15_000, 299_000, 300_000, 301_000, 314_000, 314_500, 315_000, 900_000,
    ] {
        let half_seconds = millis / 500;
        for half_second in recorded..half_seconds {
            record_work(&mut work, half_second / 2, 1, 42);
        }
        recorded = half_seconds;
        let expected = if millis == 0 { 0.0 } else { 84.0 };
        let now = origin + Duration::from_millis(millis);
        for window in [GPS_5M, GPS_15M] {
            assert_eq!(estimated_gps(&work, now, origin, window), expected);
        }
    }
}
