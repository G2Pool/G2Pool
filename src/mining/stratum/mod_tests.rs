use super::*;

#[test]
fn gps_counts_proof_size_and_expires_work_in_each_window() {
    let start = Instant::now();
    let telemetry = Telemetry::new(start);
    let at = |secs| start + Duration::from_secs(secs);
    let mut connection = telemetry.connected();
    connection.attach("rig".into(), at(150));
    telemetry.accepted_for(Some("rig"), false, 12, 42, || at(150));
    telemetry.accepted_for(Some("rig"), true, 18, 42, || at(150));

    let early = telemetry.snapshot_at(|| at(152));
    assert_eq!(early.estimated_gps_5m, 1260.0 / 152.0);
    assert_eq!(early.estimated_gps_15m, 1260.0 / 152.0);
    assert_eq!(early.workers[0].estimated_gps_5m, 1260.0 / 15.0);
    assert_eq!(early.workers[0].estimated_gps_15m, 1260.0 / 15.0);
    let early = telemetry.snapshot_at(|| start + Duration::from_millis(172_500));
    assert_eq!(early.workers[0].estimated_gps_5m, 1260.0 / 22.5);

    let before = telemetry.snapshot_at(|| at(449));
    assert_eq!(before.estimated_gps_5m, 1260.0 / 300.0);
    assert_eq!(before.workers[0].estimated_gps_5m, 1260.0 / 299.0);
    let after_5m = telemetry.snapshot_at(|| at(450));
    assert_eq!(after_5m.estimated_gps_5m, 0.0);
    assert_eq!(after_5m.workers[0].estimated_gps_5m, 0.0);
    assert_eq!(after_5m.estimated_gps_15m, 1260.0 / 450.0);
    assert_eq!(after_5m.workers[0].estimated_gps_15m, 1260.0 / 300.0);

    let before = telemetry.snapshot_at(|| at(1049));
    assert_eq!(before.estimated_gps_15m, 1260.0 / 900.0);
    assert_eq!(before.workers[0].estimated_gps_15m, 1260.0 / 899.0);
    let idle = telemetry.snapshot_at(|| at(1050));
    assert_eq!(idle.estimated_gps_15m, 0.0);
    assert_eq!(idle.workers[0].estimated_gps_15m, 0.0);
    assert_eq!(idle.accepted_local_shares, 1);
    assert_eq!(idle.accepted_pool_shares, 1);
    assert_eq!(idle.workers[0].accepted_local_shares, 1);
    assert_eq!(idle.workers[0].accepted_pool_shares, 1);

    // Reusing the same slot replaces expired work and supports other profiles.
    telemetry.accepted_for(Some("rig"), true, 5, 8, || at(1050));
    let wrapped = telemetry.snapshot_at(|| at(1050));
    assert_eq!(wrapped.estimated_gps_5m, 40.0 / 300.0);
    assert_eq!(wrapped.estimated_gps_15m, 40.0 / 900.0);
    assert_eq!(wrapped.workers[0].estimated_gps_15m, 40.0 / 900.0);
}

#[test]
fn unscaled_miner_target_cannot_hide_a_scaled_eligible_proof() {
    let base = 1u128 << 64;
    for weight in [20u64, 16384] {
        for assigned in [
            weight,
            weight + 1,
            2 * weight - 1,
            2 * weight,
            10 * weight + 7,
            u64::MAX,
        ] {
            for native in [1, weight, weight + 1, assigned, u64::MAX] {
                let target = miner_difficulty(assigned, native, weight).unwrap();
                let boundary = ((weight as u128) * base) / (assigned.min(native) as u128);
                for hash in [
                    1u128,
                    boundary.saturating_sub(1),
                    boundary,
                    boundary + 1,
                    base - 1,
                ] {
                    if hash == 0 || hash >= base {
                        continue;
                    }
                    let scaled = ((weight as u128) * base / hash).min(u64::MAX as u128) as u64;
                    let raw = (base / hash).min(u64::MAX as u128) as u64;
                    if scaled >= assigned || scaled >= native {
                        assert!(raw >= target);
                    }
                }
            }
        }
    }
    assert_eq!(miner_difficulty(10 * 16384, 2 * 16384, 16384).unwrap(), 2);
    assert_eq!(miner_difficulty(20, 3, 20).unwrap(), 1);
}

#[test]
fn local_reporting_accepts_only_verified_proofs_and_keeps_pool_threshold() {
    use crate::node::tests::{prepare_template, setup_with_difficulty};
    use grin_core::{
        consensus::graph_weight,
        core::{BlockHeader, Transaction},
        global,
        pow::{self, Difficulty},
    };

    let (mut node, signer, payments, _dir) = setup_with_difficulty(Some(256));
    node.profile.overrides.share_divisor = Some(4);
    let template = prepare_template(&mut node, &signer, &payments, Transaction::empty()).unwrap();
    let mut header = template.block.header.clone();
    let weight = graph_weight(header.height, header.pow.edge_bits());
    let local_target = 2 * weight;
    let pool_target = template.job.difficulty;
    let native_target = template.native_target();
    assert!(miner_difficulty(pool_target, native_target, weight).unwrap() > 2);
    assert!(local_target < pool_target && pool_target < native_target);

    let mut below_local = None;
    let mut local_only = None;
    let mut pool_share = None;
    for _ in 0..128 {
        pow::pow_size(
            &mut header,
            Difficulty::from_num(weight),
            global::proofsize(),
            global::min_edge_bits(),
        )
        .unwrap();
        let difficulty = header.pow.to_difficulty(header.height).to_num();
        if difficulty < local_target {
            below_local.get_or_insert_with(|| header.clone());
        } else if difficulty < pool_target {
            local_only.get_or_insert_with(|| header.clone());
        } else if difficulty < native_target {
            pool_share.get_or_insert_with(|| header.clone());
        }
        if below_local.is_some() && local_only.is_some() && pool_share.is_some() {
            break;
        }
        header.pow.nonce += 1;
    }

    let node = Arc::new(Mutex::new(node));
    let started_min = Instant::now();
    let mining = Mining::bounded(node.clone(), Retention::default(), || 0).unwrap();
    let started_max = Instant::now();
    let id = mining.publish(template).unwrap();
    let job = mining.job().unwrap();
    assert_eq!(
        job["difficulty"],
        miner_difficulty(pool_target, native_target, weight).unwrap()
    );
    assert_eq!(job["pool_difficulty"], pool_target);
    let request = |header: &BlockHeader| {
        json!({"method":"submit","params":{
            "height":header.height,"job_id":id,"nonce":header.pow.nonce,
            "edge_bits":header.pow.proof.edge_bits,"pow":header.pow.proof.nonces
        }})
    };
    let chain_state = || {
        let node = node.lock().unwrap();
        let revision = node.revision().unwrap();
        let head = node.chain.head().unwrap().last_block_h;
        let objects = node.store.snapshot().unwrap().object_count().unwrap();
        (revision, head, objects)
    };
    let before = chain_state();
    let local_only = local_only.expect("proof below both consensus targets");
    let mut invalid = request(&local_only);
    invalid["params"]["pow"] = json!([]);
    assert!(matches!(
        mining.admit_submission_for(&invalid, None),
        Err(Error::Invalid(_))
    ));
    let mut invalid_cycle = local_only.clone();
    invalid_cycle.pow.nonce += 1;
    while pow::verify_size(&invalid_cycle).is_ok() {
        invalid_cycle.pow.nonce += 1;
    }
    let (admitted, advertised) = mining
        .admit_submission_for(&request(&invalid_cycle), None)
        .unwrap();
    assert!(matches!(
        mining.submit_for(admitted, None, advertised),
        Err(Error::Invalid(_))
    ));
    let (admitted, _) = mining
        .admit_submission_for(
            &request(&below_local.expect("proof below local difficulty")),
            None,
        )
        .unwrap();
    assert!(matches!(
        mining.submit_for(admitted, None, Some(2)),
        Err(Error::Invalid(_))
    ));

    let (admitted, _) = mining
        .admit_submission_for(&request(&local_only), None)
        .unwrap();
    assert!(matches!(
        mining.submit_for(admitted, None, None),
        Err(Error::Invalid(_))
    ));
    let submit_at_two = |header: &BlockHeader| {
        let (admitted, _) = mining.admit_submission_for(&request(header), None)?;
        mining.submit_for(admitted, None, Some(2))
    };
    let result = submit_at_two(&local_only).unwrap();
    assert!(!result.submitted.pool_accepted);
    assert!(!result.block_found);
    assert_eq!(chain_state(), before);
    let measured_at = Instant::now();
    let telemetry = mining.telemetry().snapshot_at(|| measured_at);
    assert_eq!(telemetry.accepted_local_shares, 1);
    assert_eq!(telemetry.accepted_pool_shares, 0);
    assert_eq!(telemetry.rejected_shares, 4);
    assert_eq!(telemetry.stale_shares, 0);
    let proof_size = local_only.pow.proof.proof_size() as f64;
    let gps_bounds = |at: Instant, difficulty: f64| {
        let min_window = at
            .duration_since(started_max)
            .as_secs_f64()
            .clamp(15.0, 300.0);
        let max_window = at
            .duration_since(started_min)
            .as_secs_f64()
            .clamp(15.0, 300.0);
        (
            difficulty * proof_size / max_window - 1e-9,
            difficulty * proof_size / min_window + 1e-9,
        )
    };
    let (low, high) = gps_bounds(measured_at, 2.0);
    assert!(
        (low..=high).contains(&telemetry.estimated_gps_5m),
        "gps {} outside [{low}, {high}]",
        telemetry.estimated_gps_5m
    );
    assert_eq!(telemetry.estimated_gps_15m, telemetry.estimated_gps_5m);

    let result = submit_at_two(&pool_share.expect("pool share below native target")).unwrap();
    assert!(result.submitted.pool_accepted);
    assert!(!result.block_found);
    let (revision, head, _) = chain_state();
    assert_eq!(Some(result.submitted.work_id), revision.tip);
    assert_eq!(head, before.1);
    let measured_at = Instant::now();
    let telemetry = mining.telemetry().snapshot_at(|| measured_at);
    assert_eq!(telemetry.accepted_local_shares, 1);
    assert_eq!(telemetry.accepted_pool_shares, 1);
    assert_eq!(telemetry.rejected_shares, 4);
    assert_eq!(telemetry.stale_shares, 0);
    let (low, high) = gps_bounds(measured_at, 4.0);
    assert!(
        (low..=high).contains(&telemetry.estimated_gps_5m),
        "gps {} outside [{low}, {high}]",
        telemetry.estimated_gps_5m
    );
    assert_eq!(telemetry.estimated_gps_15m, telemetry.estimated_gps_5m);
}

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
    let mining = Mining::bounded(node.clone(), Retention::default(), || 0).unwrap();
    let job_id = mining.publish(template).unwrap();
    let request = |header: &BlockHeader| {
        json!({"method":"submit","params":{
            "height":header.height,"job_id":job_id,"nonce":header.pow.nonce,
            "edge_bits":header.pow.proof.edge_bits,"pow":header.pow.proof.nonces
        }})
    };
    for object in &material {
        assert!(matches!(
            node.lock().unwrap().store.read(object.key),
            Err(Error::Unavailable(key)) if key == object.key
        ));
    }
    let submit = |header: &BlockHeader| {
        let (admitted, advertised) = mining.admit_submission_for(&request(header), None)?;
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
    assert!(matches!(mining.job(), Err(Error::View)));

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
    // The three jobs contributed equal work on the same anchor. Arrival
    // order does not decide which receipt becomes the next parent.
    let mut receipts = [tip, late, after_native_advance];
    receipts.sort_unstable();
    let [expected_parent, uncles @ ..] = receipts;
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
fn mining_status_tracks_stratum_across_selection_changes_native_advance_and_expiry() {
    use crate::node::tests::{native_block, prepare_template, setup, share};
    use grin_core::core::Transaction;

    let (mut node, signer, payments, _dir) = setup();
    let first = prepare_template(&mut node, &signer, &payments, Transaction::empty()).unwrap();
    let anchor = first.job.anchor.clone();
    let node = Arc::new(Mutex::new(node));
    let mining = Mining::bounded(node.clone(), Retention::default(), || 0).unwrap();
    let waiting = || {
        let status = mining.status();
        assert_eq!(status["state"], "waiting");
        assert!(mining.job().is_err());
        status
    };
    let ready = |id, parent: Value| {
        let status = mining.status();
        let job = mining.job().unwrap();
        assert_eq!(status["state"], "ready");
        assert_eq!(status["job_id"], id);
        assert_eq!(status["native_parent"], hex(&anchor.hash));
        assert_eq!(status.get("pool_parent"), Some(&parent));
        for key in ["job_id", "height", "difficulty", "pool_difficulty"] {
            assert_eq!(status[key], job[key]);
        }
        assert!(status["last_publication_age_seconds"].is_u64());
        assert!(status.get("pre_pow").is_none());
    };

    assert!(waiting()["last_publication_age_seconds"].is_null());
    ready(mining.publish(first).unwrap(), Value::Null);
    let (tip, next) = {
        let mut node = node.lock().unwrap();
        assert_eq!(node.revision().unwrap().tip, None);
        let (tip, _) = share(&mut node, &signer, &payments);
        let revision = node.revision().unwrap();
        assert_eq!(revision.tip, Some(tip));
        assert_eq!(revision.anchor, anchor);
        let next = prepare_template(&mut node, &signer, &payments, Transaction::empty()).unwrap();
        (tip, next)
    };
    assert!(waiting()["last_publication_age_seconds"].is_u64());
    ready(mining.publish(next).unwrap(), json!(hex(&tip)));

    // Expiry must move a ready job back to waiting before any native advance.
    mining
        .jobs
        .lock()
        .unwrap()
        .templates
        .expire(Instant::now() + Retention::default().duration);
    let expired = waiting();
    assert!(expired["last_publication_age_seconds"].is_u64());
    let fresh = {
        let mut node = node.lock().unwrap();
        prepare_template(&mut node, &signer, &payments, Transaction::empty()).unwrap()
    };
    ready(mining.publish(fresh).unwrap(), json!(hex(&tip)));

    {
        let node = node.lock().unwrap();
        let parent = node.chain.head_header().unwrap();
        let block = native_block(&node, &parent, 37);
        node.chain
            .process_block(block, grin_chain::Options::MINE)
            .unwrap();
        assert_eq!(node.revision().unwrap().anchor, anchor);
    }
    waiting();
}

#[tokio::test]
// Hold the pool node lock to verify that Grin can advance independently.
#[allow(clippy::await_holding_lock)]
async fn stratum_session_delivers_submission_response_and_next_job_across_recovery() {
    use grin_core::core::hash::Hashed;

    let (mut node, signer, payments, _dir) = crate::node::tests::setup();
    let template =
        crate::mining::submission::tests::winning_template(&mut node, &signer, &payments);
    let block_hash = template.block.hash();
    let height = template.block.header.height;
    let nonce = template.block.header.pow.nonce;
    let edge_bits = template.block.header.pow.proof.edge_bits;
    let pow = template.block.header.pow.proof.nonces.clone();
    let node = Arc::new(Mutex::new(node));
    let mining = Arc::new(Mining::bounded(node.clone(), Retention::default(), || 0).unwrap());
    let telemetry = mining.telemetry();
    assert_eq!(telemetry.snapshot().connected_workers, 0);
    let job_id = mining.publish(template).unwrap();
    let submission = json!({"id":1,"method":"submit","params":{
        "height":height,"job_id":job_id,"nonce":nonce,
        "edge_bits":edge_bits,"pow":pow
    }});
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let client = TcpStream::connect(listener.local_addr().unwrap())
        .await
        .unwrap();
    let (socket, _) = listener.accept().await.unwrap();
    let worker = tokio::spawn({
        let mining = mining.clone();
        async move { connection(socket, &mining).await }
    });
    let (reader, mut writer) = client.into_split();
    let mut reader = BufReader::new(reader);
    write_message(&mut writer, &json!({"id":0,"method":"login"}))
        .await
        .unwrap();
    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    let reply = read_line(&mut reader, deadline).await.unwrap().unwrap();
    let reply: Value = serde_json::from_slice(&reply).unwrap();
    assert_eq!(reply["id"], 0);
    assert_eq!(reply["method"], "login");
    assert_eq!(reply["result"], "ok");
    assert_eq!(telemetry.snapshot().connected_workers, 1);
    let line = read_line(
        &mut reader,
        tokio::time::Instant::now() + Duration::from_secs(5),
    )
    .await
    .unwrap()
    .unwrap();
    assert_eq!(
        serde_json::from_slice::<Value>(&line).unwrap()["method"],
        "job"
    );

    // Native synchronization must not close an established session or emit a
    // bogus job while the native view is unavailable.
    mining.native_sync.update(grin_chain::SyncStatus::Initial);
    write_message(&mut writer, &json!({"id": 10, "method": "keepalive"}))
        .await
        .unwrap();
    let reply = read_line(
        &mut reader,
        tokio::time::Instant::now() + Duration::from_secs(5),
    )
    .await
    .unwrap()
    .unwrap();
    let reply: Value = serde_json::from_slice(&reply).unwrap();
    assert_eq!(reply["id"], 10);
    assert_eq!(reply["result"], "ok");
    mining.native_sync.reset();

    let guard = node.lock().unwrap();
    write_message(&mut writer, &submission).await.unwrap();
    tokio::time::timeout(Duration::from_secs(5), async {
        while mining.jobs.lock().unwrap().active.is_empty() {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
    mining.updates.send_replace(());
    let accepted = tokio::time::timeout(Duration::from_secs(5), async {
        while mining.native.head().unwrap().height == 0 {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await;
    drop(guard);
    accepted.expect("native submission must advance Grin while the pool node is locked");
    let response = read_line(
        &mut reader,
        tokio::time::Instant::now() + Duration::from_secs(30),
    )
    .await
    .unwrap()
    .unwrap();
    let response: Value = serde_json::from_slice(&response).unwrap();
    let result = format!(
        "blockfound - {}",
        hex(&crate::native::hash_bytes(block_hash))
    );
    assert_eq!(
        response,
        json!({"jsonrpc":"2.0","id":1,"method":"submit","result":result,"error":null})
    );
    assert_eq!(mining.native.head().unwrap().last_block_h, block_hash);
    assert_eq!(telemetry.snapshot().accepted_pool_shares, 1);

    // A late joiner must not receive the now-stale job, but must stay connected
    // to receive the next publication once the native view is usable again.
    let late_client = TcpStream::connect(listener.local_addr().unwrap())
        .await
        .unwrap();
    let (late_socket, _) = listener.accept().await.unwrap();
    let late_task = tokio::spawn({
        let mining = mining.clone();
        async move { connection(late_socket, &mining).await }
    });
    let (late_reader, mut late_writer) = late_client.into_split();
    let mut late_reader = BufReader::new(late_reader);
    write_message(&mut late_writer, &json!({"id": 0, "method": "login"}))
        .await
        .unwrap();
    let reply = read_line(
        &mut late_reader,
        tokio::time::Instant::now() + Duration::from_secs(5),
    )
    .await
    .unwrap()
    .unwrap();
    let reply: Value = serde_json::from_slice(&reply).unwrap();
    assert_eq!(reply["method"], "login");
    assert_eq!(reply["result"], "ok");
    write_message(&mut late_writer, &json!({"id": 11, "method": "keepalive"}))
        .await
        .unwrap();
    let reply = read_line(
        &mut late_reader,
        tokio::time::Instant::now() + Duration::from_secs(5),
    )
    .await
    .unwrap()
    .unwrap();
    let reply: Value = serde_json::from_slice(&reply).unwrap();
    assert_eq!(reply["id"], 11);
    assert_eq!(reply["result"], "ok");

    let next = crate::node::tests::prepare_template(
        &mut node.lock().unwrap(),
        &signer,
        &payments,
        grin_core::core::Transaction::empty(),
    )
    .unwrap();
    let id = mining.publish(next).unwrap();
    let line = read_line(
        &mut reader,
        tokio::time::Instant::now() + Duration::from_secs(5),
    )
    .await
    .unwrap()
    .unwrap();
    let job: Value = serde_json::from_slice(&line).unwrap();
    assert_eq!(job["method"], "job");
    assert_eq!(job["params"]["job_id"], id);
    assert_eq!(job["params"]["height"], 2);
    let line = read_line(
        &mut late_reader,
        tokio::time::Instant::now() + Duration::from_secs(5),
    )
    .await
    .unwrap()
    .unwrap();
    let late_job: Value = serde_json::from_slice(&line).unwrap();
    assert_eq!(late_job["method"], "job");
    assert_eq!(late_job["params"]["job_id"], job_id);
    assert_eq!(late_job["params"]["height"], 2);
    drop(late_writer);
    late_task.await.unwrap().unwrap();

    let revision = node.lock().unwrap().revision().unwrap();
    let before_retry = telemetry.snapshot();
    let mut retry = submission;
    retry["id"] = json!(2);
    write_message(&mut writer, &retry).await.unwrap();
    let reply = stratum_line(&mut reader).await;
    assert_eq!(
        reply,
        json!({"jsonrpc":"2.0","id":2,"method":"submit","result":"ok","error":null})
    );
    let after_retry = telemetry.snapshot();
    assert_eq!(
        after_retry.accepted_pool_shares,
        before_retry.accepted_pool_shares
    );
    assert_eq!(
        after_retry.accepted_local_shares,
        before_retry.accepted_local_shares
    );
    assert_eq!(after_retry.rejected_shares, before_retry.rejected_shares);
    assert_eq!(after_retry.stale_shares, before_retry.stale_shares);
    assert_eq!(node.lock().unwrap().revision().unwrap(), revision);

    mining
        .jobs
        .lock()
        .unwrap()
        .templates
        .expire(Instant::now() + Retention::default().duration);
    retry["id"] = json!(3);
    write_message(&mut writer, &retry).await.unwrap();
    let reply = stratum_line(&mut reader).await;
    assert_eq!(reply["id"], 3);
    assert_eq!(reply["error"]["code"], -32503);
    assert_eq!(node.lock().unwrap().revision().unwrap(), revision);

    retry["id"] = json!(4);
    retry["params"]["job_id"] = json!(id + 1);
    write_message(&mut writer, &retry).await.unwrap();
    let reply = stratum_line(&mut reader).await;
    assert_eq!(reply["id"], 4);
    assert_eq!(reply["error"]["code"], -32503);
    let snapshot = telemetry.snapshot();
    assert_eq!(snapshot.stale_shares, 2);
    assert_eq!(snapshot.rejected_shares, 0);

    drop(writer);
    worker.await.unwrap().unwrap();
    assert_eq!(telemetry.snapshot().connected_workers, 0);
}

#[tokio::test(start_paused = true)]
async fn vardiff_ramps_and_clamps_to_pool_difficulty() {
    let start = tokio::time::Instant::now();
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
}

#[tokio::test(start_paused = true)]
async fn vardiff_check_idle_decays_to_one_on_virtual_clock() {
    let start = tokio::time::Instant::now();
    let mut vardiff = Vardiff::new(start);
    vardiff.seed(8);
    let idle_after = Duration::from_secs(VARDIFF_IDLE_DECAY_SECS);
    assert!(!vardiff.check_idle(10, start + idle_after - Duration::from_secs(1)));
    tokio::time::advance(idle_after).await;
    let now = tokio::time::Instant::now();
    assert!(vardiff.check_idle(10, now));
    assert_eq!(vardiff.effective_difficulty(10), 4);
    assert!(!vardiff.check_idle(10, now + idle_after - Duration::from_secs(1)));
    let mut minimum = Vardiff::new(start);
    minimum.seed(2);
    assert!(minimum.check_idle(10, start + idle_after));
    assert_eq!(minimum.effective_difficulty(10), 1);
    assert!(!minimum.check_idle(10, start + idle_after * 2));
}

#[test]
fn worker_names_are_sanitized_and_bounded() {
    let login = |name: &str| sanitize_worker_name(&json!({"params": {"login": name}}));
    assert_eq!(login("  asic-fast  "), Some("asic-fast".into()));
    assert_eq!(login("rig\tname\n"), Some("rigname".into()));
    assert_eq!(login(" \t\n"), None);
    assert_eq!(sanitize_worker_name(&json!({})), None);
    let long = "x".repeat(MAX_WORKER_NAME_LEN + 8);
    assert_eq!(login(&long).unwrap().len(), MAX_WORKER_NAME_LEN);
}

#[test]
fn telemetry_groups_multiple_connections_for_one_rig() {
    let start = Instant::now();
    let telemetry = Telemetry::new(start);
    let mut first = telemetry.connected();
    let mut second = telemetry.connected();
    assert_eq!(first.attach("asic-fast".into(), start), Some(1));
    assert_eq!(second.attach("asic-fast".into(), start), Some(1));
    assert_eq!(first.attach("asic-fast".into(), start), None);
    telemetry.accepted_for(Some("asic-fast"), true, 2, 42, || {
        start + Duration::from_secs(15)
    });
    let snapshot = telemetry.snapshot_at(|| start + Duration::from_secs(15));
    assert_eq!(snapshot.connected_workers, 1);
    assert_eq!(snapshot.connections, 2);
    assert_eq!(snapshot.workers.len(), 1);
    let rig = snapshot
        .workers
        .iter()
        .find(|worker| worker.name == "asic-fast")
        .unwrap();
    assert_eq!(rig.connections, 2);
    assert_eq!(rig.accepted_pool_shares, 1);
    assert!(rig.online);
}

#[test]
fn telemetry_retains_and_evicts_offline_rigs() {
    let telemetry = Telemetry::new(Instant::now());
    {
        let mut connection = telemetry.connected();
        connection.attach("asic-fast".into(), Instant::now());
        connection.set_difficulty(2);
    }
    let dropped = Instant::now();
    let retained = telemetry.snapshot_at(|| dropped);
    assert_eq!(retained.connected_workers, 0);
    assert_eq!(retained.connections, 0);
    let rig = retained
        .workers
        .iter()
        .find(|worker| worker.name == "asic-fast")
        .unwrap();
    assert!(!rig.online);
    assert!(rig.offline_secs.is_some());
    assert_eq!(rig.reporting_difficulty, Some(2));
    assert!(telemetry
        .snapshot_at(|| dropped + OFFLINE_RETENTION)
        .workers
        .is_empty());
}

#[tokio::test(start_paused = true)]
async fn reconnecting_rig_is_seeded_with_its_last_difficulty() {
    let start = Instant::now();
    let telemetry = Telemetry::new(start);
    {
        let mut first = ConnectionState::new(&telemetry);
        first.attach("asic-fast".into(), start);
        first.vardiff.seed(4);
        first.telemetry.set_difficulty(4);
    }
    let mut second = ConnectionState::new(&telemetry);
    second.attach("asic-fast".into(), Instant::now());
    assert_eq!(second.vardiff.effective_difficulty(8), 4);
    let mut fresh = ConnectionState::new(&telemetry);
    fresh.attach("fresh-rig".into(), Instant::now());
    assert_eq!(fresh.vardiff.effective_difficulty(8), 1);
}

async fn stratum_line(reader: &mut BufReader<tokio::net::tcp::OwnedReadHalf>) -> Value {
    let line = read_line(reader, tokio::time::Instant::now() + Duration::from_secs(5))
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

async fn stratum_connect(
    listener: &tokio::net::TcpListener,
    mining: &Arc<Mining>,
    login: &str,
) -> (
    BufReader<tokio::net::tcp::OwnedReadHalf>,
    tokio::net::tcp::OwnedWriteHalf,
    tokio::task::JoinHandle<Result<()>>,
) {
    let client = TcpStream::connect(listener.local_addr().unwrap())
        .await
        .unwrap();
    let (socket, _) = listener.accept().await.unwrap();
    let service = mining.clone();
    let handle = tokio::spawn(async move { connection(socket, &service).await });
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
    (reader, writer, handle)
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
    let mining = Arc::new(Mining::bounded(node, Retention::default(), || 0).unwrap());
    let job_id = mining.publish(template).unwrap();
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let (mut fast_r, mut fast_w, fast_task) =
        stratum_connect(&listener, &mining, "asic-fast").await;
    let (mut slow_r, mut slow_w, slow_task) = stratum_connect(&listener, &mining, "gpu-slow").await;
    for (index, header) in proofs.iter().enumerate() {
        let reply = stratum_request(
            &mut fast_r,
            &mut fast_w,
            json!({"id": index + 1, "method": "submit", "params": {
                "height": header.height, "job_id": job_id, "nonce": header.pow.nonce,
                "edge_bits": header.pow.proof.edge_bits, "pow": header.pow.proof.nonces
            }}),
        )
        .await;
        assert_eq!(reply["result"], "ok", "unexpected submit error: {reply}");
    }
    let pushed = stratum_line(&mut fast_r).await;
    assert_eq!(pushed["method"], "job");
    let new_job_id = pushed["params"]["job_id"].as_u64().unwrap();
    assert!(new_job_id > job_id);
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
    let accepted = stratum_request(&mut fast_r, &mut fast_w, submit_low(job_id)).await;
    assert_eq!(accepted["result"], "ok");
    let measured_at = Instant::now();
    let before_retry = mining.telemetry().snapshot_at(|| measured_at);
    assert_eq!(
        stratum_request(&mut slow_r, &mut slow_w, submit_low(job_id)).await,
        accepted
    );
    assert_eq!(
        stratum_request(&mut fast_r, &mut fast_w, submit_low(new_job_id)).await,
        accepted
    );
    let fast_status = stratum_request(
        &mut fast_r,
        &mut fast_w,
        json!({"id": 6, "method": "status"}),
    )
    .await;
    assert_eq!(fast_status["result"]["height"], low_proof.height);
    assert_eq!(fast_status["result"]["difficulty"], 2);
    assert_eq!(fast_status["result"]["accepted"], 5);
    assert_eq!(fast_status["result"]["rejected"], 2);
    let slow_status = stratum_request(
        &mut slow_r,
        &mut slow_w,
        json!({"id": 7, "method": "status"}),
    )
    .await;
    assert_eq!(slow_status["result"]["height"], low_proof.height);
    assert_eq!(slow_status["result"]["difficulty"], 1);
    assert_eq!(slow_status["result"]["accepted"], 0);
    let snap = mining.telemetry().snapshot_at(|| measured_at);
    assert_eq!(snap.accepted_pool_shares, 0);
    assert_eq!(snap.accepted_local_shares, 5);
    assert_eq!(snap.rejected_shares, 2);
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
