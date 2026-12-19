use super::*;
use std::thread;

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
fn rig_liveness_survives_renames_and_expires_after_last_disconnect() {
    let start = Instant::now() - Duration::from_secs(60);
    let telemetry = Telemetry::new(start);
    let at = |secs| start + Duration::from_secs(secs);
    let mut first = ConnectionState::new(&telemetry);
    let mut second = ConnectionState::new(&telemetry);
    let raw = telemetry.snapshot_at(|| start);
    assert_eq!(raw.connections, 2);
    assert_eq!(raw.connected_workers, 0);
    assert!(raw.workers.is_empty());

    first.attach("gpu".into(), start);
    first.telemetry.set_difficulty(8);
    second.attach("gpu".into(), at(2));
    assert_eq!(second.vardiff.effective_difficulty(10), 8);
    telemetry.accepted_for(first.telemetry.rig.as_deref(), true, 8, 42, || at(3));
    telemetry.accepted_for(second.telemetry.rig.as_deref(), false, 8, 42, || at(5));
    let grouped = telemetry.snapshot_at(|| at(9));
    assert_eq!(grouped.connected_workers, 1);
    assert_eq!(grouped.workers[0].connections, 2);
    assert_eq!(grouped.workers[0].accepted_pool_shares, 1);
    assert_eq!(grouped.workers[0].accepted_local_shares, 1);
    assert_eq!(grouped.workers[0].last_share_secs_ago, Some(4));

    first.attach("another".into(), at(10));
    assert_eq!(first.vardiff.effective_difficulty(10), 1);
    let renamed = telemetry.snapshot_at(|| at(10));
    assert_eq!(renamed.workers[0].name, "another");
    assert_eq!(renamed.workers[1].name, "gpu");
    assert_eq!(renamed.workers[1].connections, 1);
    first.attach("third".into(), at(11));
    second.attach("third".into(), at(12));
    let offline = telemetry.snapshot_at(|| at(14));
    assert_eq!(offline.workers[0].name, "third");
    assert_eq!(offline.workers[1].name, "gpu");
    assert!(!offline.workers[1].online);
    assert_eq!(offline.workers[1].offline_secs, Some(2));
    assert_eq!(offline.workers[2].name, "another");

    let mut resumed = ConnectionState::new(&telemetry);
    resumed.attach("gpu".into(), at(15));
    assert_eq!(resumed.vardiff.effective_difficulty(10), 8);
    let online = telemetry.snapshot_at(|| at(15));
    assert_eq!(online.workers[0].name, "gpu");
    assert_eq!(online.workers[0].offline_secs, None);
    assert_eq!(online.workers[0].accepted_pool_shares, 1);
    assert_eq!(online.workers[0].accepted_local_shares, 1);

    drop(resumed);
    let last = telemetry.totals().rigs["gpu"].last_disconnected.unwrap();
    let before = telemetry.snapshot_at(|| last + OFFLINE_RETENTION - Duration::from_secs(1));
    assert!(before.workers.iter().any(|rig| rig.name == "gpu"));
    let expired = telemetry.snapshot_at(|| last + OFFLINE_RETENTION);
    assert!(expired.workers.iter().all(|rig| rig.name != "gpu"));
    assert_eq!(expired.accepted_pool_shares, 1);
    assert_eq!(expired.accepted_local_shares, 1);
}

#[test]
fn rig_capacity_groups_overflow_and_evicts_the_oldest_offline_rig() {
    let start = Instant::now();
    let telemetry = Telemetry::new(start);
    let mut connections: Vec<_> = (0..MAX_TRACKED_RIGS - 1)
        .map(|i| {
            let mut connection = telemetry.connected();
            connection.attach(format!("rig-{i:03}"), start);
            connection
        })
        .collect();
    let mut overflow = telemetry.connected();
    overflow.attach("overflow".into(), start);
    let mut extra = telemetry.connected();
    extra.attach("extra".into(), start);
    let full = telemetry.snapshot_at(|| start);
    assert_eq!(full.workers.len(), MAX_TRACKED_RIGS);
    assert_eq!(full.connected_workers, MAX_TRACKED_RIGS);
    assert_eq!(full.connections, MAX_TRACKED_RIGS + 1);
    assert_eq!(full.workers.last().unwrap().name, UNNAMED_RIG);
    assert_eq!(full.workers.last().unwrap().connections, 2);

    let mut oldest = connections.remove(0);
    oldest.attach(UNNAMED_RIG.into(), start + Duration::from_secs(1));
    let mut newer = connections.remove(0);
    newer.attach(UNNAMED_RIG.into(), start + Duration::from_secs(2));
    extra.attach("replacement".into(), start + Duration::from_secs(3));
    let replaced = telemetry.snapshot_at(|| start + Duration::from_secs(3));
    assert_eq!(replaced.workers.len(), MAX_TRACKED_RIGS);
    assert!(replaced.workers.iter().all(|rig| rig.name != "rig-000"));
    assert!(replaced.workers.iter().any(|rig| rig.name == "replacement"));
    assert_eq!(replaced.workers.last().unwrap().name, "rig-001");
    assert_eq!(replaced.workers.last().unwrap().offline_secs, Some(1));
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
    assert_eq!(miner_difficulty(16385, u64::MAX, 16384).unwrap(), 1);
    let hash = base * 3 / 4;
    assert!(16384 * base / hash >= 16385);
    assert_eq!(base / hash, 1);
}

#[test]
fn advertised_target_preserves_native_winners_below_the_pool_target() {
    let (mut node, signer, payments, _dir) = crate::node::tests::setup();
    let template =
        crate::mining::submission::tests::winner_below_pool_target(&mut node, &signer, &payments);
    let pool_target = template.job.difficulty;
    let raw = template.block.header.pow.to_unscaled_difficulty().to_num();
    let height = template.block.header.height;
    let nonce = template.block.header.pow.nonce;
    let proof = template.block.header.pow.proof.clone();
    let mining = Mining::bounded(Arc::new(Mutex::new(node)), Retention::default(), || 0).unwrap();
    let id = mining.publish(template).unwrap();
    let job = mining.job().unwrap();
    assert_eq!(job["pool_difficulty"], pool_target);
    assert!(
        job["difficulty"].as_u64().unwrap() <= raw,
        "miner must submit this native winner"
    );
    assert_eq!(miner_difficulty(10 * 16384, 2 * 16384, 16384).unwrap(), 2);
    assert_eq!(miner_difficulty(20, 3, 20).unwrap(), 1);
    let result = mining
        .handle(&json!({"method":"submit","params":{
            "height":height,"job_id":id,"nonce":nonce,"edge_bits":proof.edge_bits,"pow":proof.nonces
        }}))
        .unwrap();
    assert_eq!(result["block"], true);
    assert_eq!(result["pool"], false);
    let telemetry = mining.telemetry().snapshot();
    assert_eq!(telemetry.accepted_local_shares, 1);
    assert_eq!(telemetry.accepted_pool_shares, 0);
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
    node.store
        .attach_native(node.chain.clone(), node.profile.clone())
        .unwrap();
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
    let mining = Mining::bounded(node.clone(), Retention::default(), || 0).unwrap();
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
        let objects = node
            .store
            .runtime()
            .snapshot()
            .unwrap()
            .object_count()
            .unwrap();
        (revision, head, objects)
    };
    let before = chain_state();
    let local_only = local_only.expect("proof below both consensus targets");
    let mut invalid = request(&local_only);
    invalid["params"]["pow"] = json!([]);
    assert!(matches!(
        mining.handle(&invalid),
        Err(Error::Invalid("proof length"))
    ));
    let mut invalid_cycle = local_only.clone();
    invalid_cycle.pow.nonce += 1;
    while pow::verify_size(&invalid_cycle).is_ok() {
        invalid_cycle.pow.nonce += 1;
    }
    assert!(matches!(
        mining.handle(&request(&invalid_cycle)),
        Err(Error::Invalid("submitted cycle"))
    ));
    assert!(matches!(
        mining.submit_for(
            mining
                .admit_submission(&request(
                    &below_local.expect("proof below local difficulty")
                ))
                .unwrap(),
            None,
            Some(2),
        ),
        Err(Error::Invalid("submitted difficulty"))
    ));

    assert!(matches!(
        mining.handle(&request(&local_only)),
        Err(Error::Invalid("submitted difficulty"))
    ));
    let submit_at_two = |header: &BlockHeader| {
        mining.submit_for(mining.admit_submission(&request(header))?, None, Some(2))
    };
    let result = submit_at_two(&local_only).unwrap();
    assert!(!result.submitted.pool_accepted);
    assert!(!result.block_found);
    assert_eq!(chain_state(), before);
    let telemetry = mining.telemetry().snapshot();
    assert_eq!(telemetry.accepted_local_shares, 1);
    assert_eq!(telemetry.accepted_pool_shares, 0);
    assert_eq!(telemetry.rejected_shares, 4);
    assert_eq!(telemetry.stale_shares, 0);
    let proof_size = local_only.pow.proof.proof_size() as f64;
    assert_eq!(telemetry.estimated_gps_5m, 2.0 * proof_size / 15.0);
    assert_eq!(telemetry.estimated_gps_15m, telemetry.estimated_gps_5m);

    let result = submit_at_two(&pool_share.expect("pool share below native target")).unwrap();
    assert!(result.submitted.pool_accepted);
    assert!(!result.block_found);
    let (revision, head, _) = chain_state();
    assert_eq!(Some(result.submitted.work_id), revision.tip);
    assert_eq!(head, before.1);
    let telemetry = mining.telemetry().snapshot();
    assert_eq!(telemetry.accepted_local_shares, 1);
    assert_eq!(telemetry.accepted_pool_shares, 1);
    assert_eq!(telemetry.rejected_shares, 4);
    assert_eq!(telemetry.stale_shares, 0);
    assert_eq!(telemetry.estimated_gps_5m, 4.0 * proof_size / 15.0);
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
    let request = |header: &BlockHeader| {
        json!({"method":"submit","params":{
            "height":header.height,"job_id":0,"nonce":header.pow.nonce,
            "edge_bits":header.pow.proof.edge_bits,"pow":header.pow.proof.nonces
        }})
    };
    let node = Arc::new(Mutex::new(node));
    let mining = Mining::bounded(node.clone(), Retention::default(), || 0).unwrap();
    assert_eq!(mining.publish(template).unwrap(), 0);
    for object in &material {
        assert!(matches!(
            node.lock().unwrap().store.read(object.key),
            Err(Error::Unavailable(key)) if key == object.key
        ));
        assert!(!mining.job_pin_check().unwrap()(object.key));
    }
    let result = mining.handle(&request(&first)).unwrap();
    assert_eq!(result["block"], false);
    assert_eq!(result["pool"], true);
    for object in &material {
        let stored = node.lock().unwrap().store.read(object.key);
        if object.key.kind == crate::objects::Kind::Transaction {
            assert!(matches!(stored, Err(Error::Unavailable(key)) if key == object.key));
        } else {
            assert_eq!(stored.unwrap(), object.bytes);
        }
    }
    assert_eq!(
        result["block_hash"],
        crate::objects::hex(&crate::native::hash_bytes(first.hash()))
    );
    let tip = node.lock().unwrap().revision().unwrap().tip.unwrap();
    assert_eq!(result["work_id"], crate::objects::hex(&tip));
    assert!(matches!(mining.job(), Err(Error::View)));

    let result = mining.handle(&request(&late)).unwrap();
    assert_eq!(result["block"], false);
    assert_eq!(result["pool"], true);
    let late = result["work_id"].as_str().unwrap();
    {
        let node = node.lock().unwrap();
        assert_eq!(node.chain.head().unwrap().height, 0);
        let block = native_block(&node, &node.chain.head_header().unwrap(), 83_001);
        node.chain
            .process_block(block, grin_chain::Options::MINE)
            .unwrap();
    }
    node.lock().unwrap().ensure_view().unwrap();
    assert!(mining.published.read().unwrap().recovering);
    let result = mining.handle(&request(&after_native_advance)).unwrap();
    assert_eq!(result["block"], false);
    assert_eq!(result["pool"], true);
    let after_native_advance = result["work_id"].as_str().unwrap();
    let mut node = node.lock().unwrap();
    assert!(!mining.published.read().unwrap().recovering);
    let next = prepare_template(&mut node, &signer, &payments, Transaction::empty()).unwrap();
    // The three jobs contributed equal work on the same anchor. Arrival
    // order does not decide which receipt becomes the next parent.
    let mut receipts = [
        crate::objects::hex(&tip),
        late.to_owned(),
        after_native_advance.to_owned(),
    ];
    receipts.sort_unstable();
    let [expected_parent, uncles @ ..] = receipts;
    let crate::codec::Parent::Receipt(parent) = next.job.parent else {
        panic!("the next job should build on a submitted share");
    };
    assert_eq!(crate::objects::hex(&parent), expected_parent);
    assert_eq!(
        next.job
            .uncles
            .0
            .iter()
            .map(|id| crate::objects::hex(id))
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
    let waiting = |error: Error| {
        let status = mining.status();
        assert_eq!(status["state"], "waiting");
        assert_eq!(status["reason"], error.to_string());
        assert_eq!(mining.job().unwrap_err().to_string(), error.to_string());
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

    assert!(
        waiting(Error::Capacity("no prepared mining job"))["last_publication_age_seconds"]
            .is_null()
    );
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
    assert!(waiting(Error::View)["last_publication_age_seconds"].is_u64());
    ready(mining.publish(next).unwrap(), json!(hex(&tip)));

    {
        let node = node.lock().unwrap();
        let parent = node.chain.head_header().unwrap();
        let block = native_block(&node, &parent, 37);
        node.chain
            .process_block(block, grin_chain::Options::MINE)
            .unwrap();
        assert_eq!(node.revision().unwrap().anchor, anchor);
    }
    waiting(Error::View);
    mining
        .jobs
        .lock()
        .unwrap()
        .templates
        .expire(Instant::now() + Retention::default().duration);
    assert!(
        waiting(Error::Capacity("current mining job expired"))["last_publication_age_seconds"]
            .is_u64()
    );
}

#[tokio::test]
async fn stale_stratum_job_is_not_advertised_after_native_view_change() {
    use crate::node::tests::{native_block, prepare_template, setup};
    use grin_core::core::Transaction;

    let (mut node, signer, payments, _dir) = setup();
    let template = prepare_template(&mut node, &signer, &payments, Transaction::empty()).unwrap();
    let mining = Mining::bounded(Arc::new(Mutex::new(node)), Retention::default(), || 0).unwrap();
    mining.publish(template).unwrap();

    let mut updates = mining.updates.subscribe();
    let mut writer = tokio::io::sink();
    let mut last_job = None;
    send_job(&mut writer, &mining, &mut updates, &mut last_job)
        .await
        .unwrap();
    assert!(last_job.is_some());

    {
        let node = mining.node.lock().unwrap();
        let parent = node.chain.head_header().unwrap();
        let block = native_block(&node, &parent, 37);
        node.chain
            .process_block(block, grin_chain::Options::MINE)
            .unwrap();
    }

    assert!(matches!(mining.job(), Err(Error::View)));
    send_job(&mut writer, &mining, &mut updates, &mut last_job)
        .await
        .unwrap();
    let mut late_joiner_job = None;
    send_job(&mut writer, &mining, &mut updates, &mut late_joiner_job)
        .await
        .unwrap();
    assert!(late_joiner_job.is_none());
}

#[tokio::test]
async fn native_sync_keeps_existing_stratum_session_alive() {
    use crate::node::tests::{prepare_template, setup};
    use grin_core::core::Transaction;

    let (mut node, signer, payments, _dir) = setup();
    let template = prepare_template(&mut node, &signer, &payments, Transaction::empty()).unwrap();
    let mining = Mining::bounded(Arc::new(Mutex::new(node)), Retention::default(), || 0).unwrap();
    mining.publish(template).unwrap();

    let mut updates = mining.updates.subscribe();
    let mut writer = tokio::io::sink();
    let mut last_job = None;
    send_job(&mut writer, &mining, &mut updates, &mut last_job)
        .await
        .unwrap();
    mining.native_sync.update(grin_chain::SyncStatus::Initial);
    assert!(send_job(&mut writer, &mining, &mut updates, &mut last_job)
        .await
        .is_ok());
    mining.native_sync.reset();
}

#[test]
fn mining_waits_when_grin_loses_peers_with_a_heavier_header_chain() {
    use crate::node::tests::{native_block, prepare_template, setup};
    use grin_core::core::Transaction;
    use std::sync::atomic::AtomicUsize;

    let (mut node, signer, payments, _dir) = setup();
    let template = prepare_template(&mut node, &signer, &payments, Transaction::empty()).unwrap();
    let chain = node.chain.clone();
    let block = native_block(&node, &chain.head_header().unwrap(), 190_027);
    let node = Arc::new(Mutex::new(node));
    let peers = Arc::new(AtomicUsize::new(0));
    let mining = Mining::bounded(node.clone(), Retention::default(), {
        let peers = peers.clone();
        move || peers.load(Ordering::Acquire)
    })
    .unwrap();
    assert_eq!(mining.publish(template).unwrap(), 0);
    let request = json!({"method":"getjobtemplate"});
    assert_eq!(mining.handle(&request).unwrap()["height"], 1);

    chain.process_block_header(&block.header, grin_chain::Options::NONE).unwrap();
    assert!(chain.header_head().unwrap().total_difficulty > chain.head().unwrap().total_difficulty);
    // Grin's sync runner can return to NoSync when its last peer leaves.
    assert!(!mining.native_sync.is_syncing());
    let status = mining.status();
    assert_eq!(status["state"], "waiting");
    assert_eq!(status["reason"], mining.handle(&request).unwrap_err().to_string());

    peers.store(1, Ordering::Release);
    assert_eq!(mining.handle(&request).unwrap()["job_id"], 0);
    peers.store(0, Ordering::Release);
    chain.process_block(block, grin_chain::Options::NONE).unwrap();
    assert!(matches!(mining.handle(&request), Err(Error::View)));
    let next = prepare_template(
        &mut node.lock().unwrap(),
        &signer,
        &payments,
        Transaction::empty(),
    )
    .unwrap();
    assert_eq!(mining.publish(next).unwrap(), 1);
    assert_eq!(mining.handle(&request).unwrap()["height"], 2);
}

#[tokio::test]
async fn silent_initial_connection_does_not_consume_a_stratum_slot() {
    let (node, _signer, _payments, _dir) = crate::node::tests::setup();
    let mining =
        Arc::new(Mining::bounded(Arc::new(Mutex::new(node)), Retention::default(), || 0).unwrap());
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let address = listener.local_addr().unwrap();
    let stop = Arc::new(AtomicBool::new(false));
    let signal = stop.clone();
    let worker = thread::spawn(move || serve(listener, mining, signal, 1));
    let silent = TcpStream::connect(address).await.unwrap();
    tokio::time::sleep(INITIAL_REQUEST_TIMEOUT + Duration::from_millis(100)).await;
    let active = TcpStream::connect(address).await.unwrap();
    let (reader, mut writer) = active.into_split();
    writer
        .write_all(b"{\"id\":1,\"method\":\"keepalive\"}\n")
        .await
        .unwrap();
    let mut reader = BufReader::new(reader);
    let mut line = Vec::new();
    tokio::time::timeout(Duration::from_secs(1), reader.read_until(b'\n', &mut line))
        .await
        .expect("replacement connection was admitted")
        .unwrap();
    assert_eq!(
        serde_json::from_slice::<Value>(&line).unwrap()["result"],
        "ok"
    );
    drop(silent);
    stop.store(true, Ordering::Release);
    worker.join().unwrap().unwrap();
}

#[tokio::test]
async fn slow_partial_request_cannot_extend_its_deadline() {
    let (reader, mut writer) = tokio::io::duplex(LINE);
    let sender = tokio::spawn(async move {
        for byte in b"{}\n" {
            if writer.write_all(&[*byte]).await.is_err() {
                break;
            }
            tokio::time::sleep(Duration::from_millis(70)).await;
        }
    });
    let mut reader = BufReader::new(reader);
    assert!(matches!(
        read_line(
            &mut reader,
            tokio::time::Instant::now() + Duration::from_millis(100)
        )
        .await,
        Err(Error::Capacity("partial Stratum line"))
    ));
    drop(reader);
    sender.await.unwrap();
}

#[tokio::test(start_paused = true)]
async fn keepalives_do_not_delay_share_decay_and_silent_connections_close() {
    let (mut node, signer, payments, _dir) = crate::node::tests::setup_with_difficulty(Some(512));
    node.profile.overrides.share_divisor = Some(4);
    node.store
        .attach_native(node.chain.clone(), node.profile.clone())
        .unwrap();
    let template = crate::node::tests::prepare_template(
        &mut node,
        &signer,
        &payments,
        grin_core::core::Transaction::empty(),
    )
    .unwrap();
    let mining =
        Arc::new(Mining::bounded(Arc::new(Mutex::new(node)), Retention::default(), || 0).unwrap());
    assert!(mining.pool_miner_difficulty(&template).unwrap().0 >= 4);
    mining.publish(template).unwrap();
    {
        let mut existing = mining.telemetry.connected();
        existing.attach("idle".to_owned(), Instant::now());
        existing.set_difficulty(4);
    }

    let (client, server) = tokio::io::duplex(LINE);
    let (reader, writer) = tokio::io::split(server);
    let worker =
        tokio::spawn(async move { connection_io(BufReader::new(reader), writer, &mining).await });
    let (reader, mut writer) = tokio::io::split(client);
    let mut reader = BufReader::new(reader);
    async fn receive(reader: &mut (impl AsyncBufRead + Unpin)) -> Value {
        let mut line = Vec::new();
        assert!(reader.read_until(b'\n', &mut line).await.unwrap() > 0);
        serde_json::from_slice(&line).unwrap()
    }

    write_message(
        &mut writer,
        &json!({"id": 0, "method": "login", "params": {"login": "idle"}}),
    )
    .await
    .unwrap();
    assert_eq!(receive(&mut reader).await["result"], "ok");
    let initial_job = receive(&mut reader).await;
    assert_eq!(initial_job["params"]["difficulty"], 4);

    for id in 1..=11 {
        tokio::time::advance(Duration::from_secs(4)).await;
        write_message(&mut writer, &json!({"id": id, "method": "keepalive"}))
            .await
            .unwrap();
        assert_eq!(receive(&mut reader).await["id"], id);
    }
    tokio::time::advance(Duration::from_secs(4)).await;
    let decayed = receive(&mut reader).await;
    assert_eq!(decayed["method"], "job");
    assert_eq!(decayed["params"]["job_id"], 1);
    assert_eq!(decayed["params"]["difficulty"], 2);

    tokio::time::advance(CONNECTION_IDLE_TIMEOUT - Duration::from_secs(5)).await;
    assert!(!worker.is_finished());
    tokio::time::advance(Duration::from_secs(5)).await;
    worker.await.unwrap().unwrap();
}

#[tokio::test]
async fn publications_reach_miners_during_idle_reads_partial_requests_and_submissions() {
    use grin_core::core::{hash::Hashed, Transaction};
    let (mut node, signer, payments, _dir) = crate::node::tests::setup();
    let first = crate::mining::submission::tests::winning_template(&mut node, &signer, &payments);
    let block_hash = first.block.hash();
    let pre_pow = first.pre_pow();
    let height = first.block.header.height;
    let submission = json!({"id":2,"method":"submit","params":{
        "height":first.block.header.height,"job_id":0,"nonce":first.block.header.pow.nonce,
        "edge_bits":first.block.header.pow.proof.edge_bits,"pow":first.block.header.pow.proof.nonces
    }});
    let second =
        crate::node::tests::prepare_template(&mut node, &signer, &payments, Transaction::empty())
            .unwrap();
    let third =
        crate::node::tests::prepare_template(&mut node, &signer, &payments, Transaction::empty())
            .unwrap();
    let mining =
        Arc::new(Mining::bounded(Arc::new(Mutex::new(node)), Retention::default(), || 0).unwrap());
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let address = listener.local_addr().unwrap();
    let service = mining.clone();
    let stop = Arc::new(AtomicBool::new(false));
    let signal = stop.clone();
    struct Server(Arc<AtomicBool>, Option<thread::JoinHandle<Result<()>>>);
    impl Drop for Server {
        fn drop(&mut self) {
            self.0.store(true, Ordering::Release);
            self.1.take().unwrap().join().unwrap().unwrap();
        }
    }
    let server = Server(
        stop,
        Some(thread::spawn(move || serve(listener, service, signal, 2))),
    );
    let client = TcpStream::connect(address).await.unwrap();
    let (reader, mut writer) = client.into_split();
    let mut reader = BufReader::new(reader);
    let request = b"{\"id\":1,\"method\":\"keepalive\"}\n";
    writer
        .write_all(b"{\"id\":0,\"method\":\"getjobtemplate\"}\n")
        .await
        .unwrap();
    async fn receive(reader: &mut (impl AsyncBufRead + Unpin)) -> Value {
        let line = read_line(reader, tokio::time::Instant::now() + Duration::from_secs(1))
            .await
            .unwrap()
            .unwrap();
        serde_json::from_slice::<Value>(&line).unwrap()
    }
    let waiting = receive(&mut reader).await;
    assert_eq!(waiting["id"], 0);
    assert_eq!(waiting["error"]["code"], -32000);
    writer.write_all(b"{broken json}\n").await.unwrap();
    assert_eq!(receive(&mut reader).await["error"]["code"], -32600);
    for (request, code) in [
        (json!({"id": 10, "method": "unknown"}), -32601),
        (json!({"id": 11, "method": "submit", "params": []}), -32600),
    ] {
        write_message(&mut writer, &request).await.unwrap();
        assert_eq!(receive(&mut reader).await["error"]["code"], code);
    }
    write_message(&mut writer, &json!({"id": 12, "method": "status"}))
        .await
        .unwrap();
    assert_eq!(
        receive(&mut reader).await["result"],
        json!({
            "id":"0","height":0,"difficulty":0,"accepted":0,"rejected":1,"stale":0
        })
    );
    let first = mining.publish(first).unwrap();
    let params = json!({"height":height,"job_id":first,"difficulty":1,"pre_pow":pre_pow});
    let job = receive(&mut reader).await;
    assert_eq!(
        job,
        json!({"jsonrpc":"2.0","id":"Stratum","method":"job","params":params})
    );
    write_message(&mut writer, &json!({"id": 13, "method": "getjobtemplate"}))
        .await
        .unwrap();
    assert_eq!(
        receive(&mut reader).await,
        json!({"jsonrpc":"2.0","id":13,"method":"getjobtemplate","result":params,"error":null})
    );

    writer.write_all(&request[..12]).await.unwrap();
    tokio::time::sleep(Duration::from_millis(50)).await;
    let second = mining.publish(second).unwrap();
    let job = receive(&mut reader).await;
    assert_eq!(job["method"], "job");
    assert_eq!(job["params"]["job_id"], second);
    writer.write_all(&request[12..]).await.unwrap();
    let response = receive(&mut reader).await;
    assert_eq!(response["id"], 1);
    assert_eq!(response["result"], "ok");

    let (release, wait) = std::sync::mpsc::channel::<()>();
    let (locked, ready) = std::sync::mpsc::sync_channel(1);
    let database = mining.node.lock().unwrap().store.database();
    struct BlockedWriter(
        Option<std::sync::mpsc::Sender<()>>,
        Option<thread::JoinHandle<()>>,
    );
    impl Drop for BlockedWriter {
        fn drop(&mut self) {
            self.0.take();
            self.1.take().unwrap().join().unwrap();
        }
    }
    let blocked = BlockedWriter(
        Some(release),
        Some(thread::spawn(move || {
            database
                .auxiliary_transaction::<_, crate::storage::sharechain::Error>(|_, _| {
                    locked.send(()).unwrap();
                    let _ = wait.recv();
                    Ok(())
                })
                .unwrap();
        })),
    );
    ready.recv_timeout(Duration::from_secs(1)).unwrap();
    write_message(&mut writer, &submission).await.unwrap();
    tokio::time::timeout(Duration::from_secs(1), async {
        while mining.jobs.lock().unwrap().active.is_empty() {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
    let third = mining.publish(third).unwrap();
    let job = receive(&mut reader).await;
    assert_eq!(job["method"], "job");
    assert_eq!(job["params"]["job_id"], third);
    drop(blocked);
    let line = read_line(
        &mut reader,
        tokio::time::Instant::now() + Duration::from_secs(30),
    )
    .await
    .unwrap()
    .unwrap();
    let response: Value = serde_json::from_slice(&line).unwrap();
    let result = format!(
        "blockfound - {}",
        hex(&crate::native::hash_bytes(block_hash))
    );
    assert_eq!(
        response,
        json!({"jsonrpc":"2.0","id":2,"method":"submit","result":result,"error":null})
    );
    assert_eq!(mining.native.head().unwrap().last_block_h, block_hash);
    writer.write_all(b"{").await.unwrap();
    let stopped = Instant::now();
    drop(server);
    assert!(stopped.elapsed() < Duration::from_secs(1));
    let mut line = String::new();
    assert_eq!(reader.read_line(&mut line).await.unwrap(), 0);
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
    let proof = &template.block.header.pow.proof;
    let submission = json!({"id":1,"method":"submit","params":{
        "height":template.block.header.height,"job_id":0,"nonce":template.block.header.pow.nonce,
        "edge_bits":proof.edge_bits,"pow":proof.nonces
    }});
    let node = Arc::new(Mutex::new(node));
    let mining = Arc::new(Mining::bounded(node.clone(), Retention::default(), || 0).unwrap());
    let telemetry = mining.telemetry();
    assert_eq!(telemetry.snapshot().connected_workers, 0);
    assert_eq!(mining.publish(template).unwrap(), 0);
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

    let guard = node.lock().unwrap();
    write_message(&mut writer, &submission).await.unwrap();
    tokio::time::timeout(Duration::from_secs(5), async {
        while mining.jobs.lock().unwrap().active.is_empty() {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
    mining.published.write().unwrap().recovering = true;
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

    let revision = node.lock().unwrap().revision().unwrap();
    let before_retry = telemetry.snapshot();
    let mut retry = submission;
    retry["id"] = json!(2);
    write_message(&mut writer, &retry).await.unwrap();
    let reply = read_line(
        &mut reader,
        tokio::time::Instant::now() + Duration::from_secs(5),
    )
    .await
    .unwrap()
    .unwrap();
    let reply: Value = serde_json::from_slice(&reply).unwrap();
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
    let reply = read_line(
        &mut reader,
        tokio::time::Instant::now() + Duration::from_secs(5),
    )
    .await
    .unwrap()
    .unwrap();
    let reply: Value = serde_json::from_slice(&reply).unwrap();
    assert_eq!(reply["id"], 3);
    assert_eq!(reply["error"]["code"], -32503);
    assert_eq!(node.lock().unwrap().revision().unwrap(), revision);
    assert_eq!(telemetry.snapshot().stale_shares, 1);
    assert_eq!(telemetry.snapshot().rejected_shares, 0);

    retry["id"] = json!(4);
    retry["params"]["job_id"] = json!(id + 1);
    write_message(&mut writer, &retry).await.unwrap();
    let reply = read_line(
        &mut reader,
        tokio::time::Instant::now() + Duration::from_secs(5),
    )
    .await
    .unwrap()
    .unwrap();
    let reply: Value = serde_json::from_slice(&reply).unwrap();
    assert_eq!(reply["id"], 4);
    assert_eq!(reply["error"]["code"], -32503);
    let snapshot = telemetry.snapshot();
    assert_eq!(snapshot.stale_shares, 2);
    assert_eq!(snapshot.rejected_shares, 0);

    drop(writer);
    worker.await.unwrap().unwrap();
    assert_eq!(telemetry.snapshot().connected_workers, 0);
}

#[test]
fn job_retention_rejects_a_zero_slot_policy() {
    let (node, _signer, _payments, _dir) = crate::node::tests::setup();
    assert!(matches!(
        Mining::bounded(
            Arc::new(Mutex::new(node)),
            Retention {
                max_jobs: 0,
                ..Retention::default()
            },
            || 0,
        ),
        Err(Error::Invalid("job retention policy must be positive"))
    ));
}

#[test]
fn admitted_submission_keeps_foreign_dependencies_through_collection() {
    use crate::{
        codec::{self, Inventory},
        mining::submission::{submit_native, tests::winning_template},
        node::tests::{acquire, setup, share},
        objects::{Kind, Source},
    };
    use std::cell::Cell;

    let (mut donor, donor_signer, donor_payments, _donor_dir) = setup();
    let (mut node, signer, payments, _dir) = setup();
    let (parent, donor_template) = share(&mut donor, &donor_signer, &donor_payments);
    assert!(submit_native(&node.chain, donor_template.block.clone()).unwrap());
    acquire(&donor, &mut node, parent);
    let foreign_inventory = Key::new(Kind::Inventory, donor_template.job.inventory);
    let inventory: Inventory = codec::decode(&node.store.read(foreign_inventory).unwrap()).unwrap();
    let page = inventory.page_keys().next().unwrap();
    let old_finder = Key::new(Kind::Finder, donor_template.job.finder_reward);
    let template = winning_template(&mut node, &signer, &payments);
    assert_eq!(template.job.parent, codec::Parent::Receipt(parent));
    let proof = template.block.header.pow.proof.clone();
    let height = template.block.header.height;
    let nonce = template.block.header.pow.nonce;
    let node = Arc::new(Mutex::new(node));
    let mining = Mining::bounded(node.clone(), Retention::default(), || 0).unwrap();
    mining.solutions.discard_test_intents().unwrap();
    let job = mining.publish(template).unwrap();
    let request = json!({"method": "submit", "params": {"height": height, "job_id": job,
        "nonce": nonce, "edge_bits": proof.edge_bits, "pow": proof.nonces}});
    let admitted = mining.admit_submission(&request).unwrap();
    mining
        .jobs
        .lock()
        .unwrap()
        .templates
        .expire(Instant::now() + Duration::from_secs(3600));
    assert!(matches!(mining.handle(&request), Err(Error::Expired)));

    {
        let mut node = node.lock().unwrap();
        node.store.clear_selection().unwrap();
        node.store.retire(parent).unwrap();
        let pinned = mining.job_pin_check().unwrap();
        let reached_finder = Cell::new(false);
        let reached_inventory = Cell::new(false);
        let reached_page = Cell::new(false);
        for _ in 0..4 {
            let stats = node
                .collect_turn(crate::unix_now_i64(), &|key| {
                    if key == old_finder {
                        reached_finder.set(true);
                    }
                    if key == foreign_inventory {
                        reached_inventory.set(true);
                    }
                    if key == page {
                        reached_page.set(true);
                    }
                    pinned(key)
                })
                .unwrap();
            if !stats.pending() {
                break;
            }
        }
        // Collection asks the job predicate only after all other owners are gone.
        assert!(reached_finder.get());
        assert!(reached_inventory.get());
        assert!(!reached_page.get());
        assert!(node.store.read(old_finder).is_ok());
        assert!(node.store.read(foreign_inventory).is_ok());
        assert!(node.store.read(page).is_ok());
    }
    let response = mining.submit(admitted).unwrap();
    assert_eq!(response["block"], true);
    assert_eq!(response["pool"], true);
    let pinned = mining.job_pin_check().unwrap();
    assert!(!pinned(old_finder));
    assert!(!pinned(foreign_inventory));
    assert!(!pinned(page));
}

#[test]
fn vardiff_scales_up_respects_deadband_clamps_ceiling_and_decays_when_idle() {
    let start = tokio::time::Instant::now();
    let mut vardiff = Vardiff::new(start);
    assert_eq!(vardiff.effective_difficulty(100), 1);
    vardiff.seed(2);
    assert_eq!(vardiff.effective_difficulty(100), 2);
    // Four fast shares in 4 seconds -> step up by at most 2x (2 -> 4).
    for i in 1..4 {
        assert!(!vardiff.record_accepted(2, 100, start + Duration::from_secs(i)));
    }
    assert!(vardiff.record_accepted(2, 100, start + Duration::from_secs(4)));
    assert_eq!(vardiff.effective_difficulty(100), 4);

    // Four shares inside the deadband (60s total, 15s/share) -> unchanged.
    for i in 1..=4 {
        assert!(!vardiff.record_accepted(4, 100, start + Duration::from_secs(4 + i * 15)));
    }
    assert_eq!(vardiff.effective_difficulty(100), 4);

    // Ceiling clamp: even with rapid shares, never exceeds pool_miner_diff.
    let mut t = start + Duration::from_secs(64);
    for _ in 0..8 {
        t += Duration::from_secs(1);
        let _ = vardiff.record_accepted(vardiff.effective_difficulty(6), 6, t);
    }
    assert_eq!(vardiff.effective_difficulty(6), 6);

    // Idle decay: after 45s without shares, halves smoothly back toward floor.
    assert!(!vardiff.check_idle(6, t + Duration::from_secs(44)));
    assert!(vardiff.check_idle(6, t + Duration::from_secs(45)));
    assert_eq!(vardiff.effective_difficulty(6), 3);
    assert!(vardiff.check_idle(6, t + Duration::from_secs(90)));
    assert_eq!(vardiff.effective_difficulty(6), 1);
    assert!(!vardiff.check_idle(6, t + Duration::from_secs(135)));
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
    node.store
        .attach_native(node.chain.clone(), node.profile.clone())
        .unwrap();
    let template = prepare_template(&mut node, &signer, &payments, Transaction::empty()).unwrap();
    let mut header = template.block.header.clone();
    let weight = graph_weight(header.height, header.pow.edge_bits());
    let pool_target = template.job.difficulty;
    let pool_miner_diff = miner_difficulty(pool_target, template.native_target(), weight).unwrap();
    assert!(pool_miner_diff >= 4);

    // Pre-mine 4 distinct local proofs >= 2*weight and < pool_target.
    let mut proofs = Vec::new();
    while proofs.len() < 4 {
        pow::pow_size(
            &mut header,
            Difficulty::from_num(2 * weight),
            global::proofsize(),
            global::min_edge_bits(),
        )
        .unwrap();
        let diff = header.pow.to_difficulty(header.height).to_num();
        if diff >= 2 * weight && diff < pool_target {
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
    let addr = listener.local_addr().unwrap();

    async fn connect(
        listener: &tokio::net::TcpListener,
        addr: std::net::SocketAddr,
        mining: &Arc<Mining>,
        login: &str,
        difficulty: u64,
    ) -> (
        BufReader<tokio::net::tcp::OwnedReadHalf>,
        tokio::net::tcp::OwnedWriteHalf,
        tokio::task::JoinHandle<Result<()>>,
    ) {
        let client = TcpStream::connect(addr).await.unwrap();
        let (socket, _) = listener.accept().await.unwrap();
        let service = mining.clone();
        let handle = tokio::spawn(async move { connection(socket, &service).await });
        let (reader, mut writer) = client.into_split();
        let mut reader = BufReader::new(reader);
        write_message(&mut writer, &json!({"id": 0, "method": "keepalive"}))
            .await
            .unwrap();
        let reply = read_line(
            &mut reader,
            tokio::time::Instant::now() + Duration::from_secs(5),
        )
        .await
        .unwrap()
        .unwrap();
        assert_eq!(
            serde_json::from_slice::<Value>(&reply).unwrap()["result"],
            "ok"
        );
        let raw = mining.telemetry().snapshot();
        assert!(
            raw.connections
                > raw.workers.iter().map(|rig| rig.connections).sum::<usize>()
        );
        write_message(
            &mut writer,
            &json!({"id": 0, "method": "login", "params": {"login": login}}),
        )
        .await
        .unwrap();
        let reply = read_line(
            &mut reader,
            tokio::time::Instant::now() + Duration::from_secs(5),
        )
        .await
        .unwrap()
        .unwrap();
        assert_eq!(
            serde_json::from_slice::<Value>(&reply).unwrap()["result"],
            "ok"
        );
        let job = read_line(
            &mut reader,
            tokio::time::Instant::now() + Duration::from_secs(5),
        )
        .await
        .unwrap()
        .unwrap();
        let job: Value = serde_json::from_slice(&job).unwrap();
        assert_eq!(job["method"], "job");
        assert_eq!(job["params"]["difficulty"], difficulty);
        (reader, writer, handle)
    }

    let (mut fast_r, mut fast_w, fast_task) =
        connect(&listener, addr, &mining, "asic-fast", 1).await;
    let (mut slow_r, mut slow_w, slow_task) =
        connect(&listener, addr, &mining, "gpu-slow", 1).await;

    async fn exchange(
        reader: &mut (impl AsyncBufRead + Unpin),
        writer: &mut (impl AsyncWrite + Unpin),
        request: &Value,
    ) -> Value {
        write_message(writer, request).await.unwrap();
        let reply = read_line(reader, tokio::time::Instant::now() + Duration::from_secs(5))
            .await
            .unwrap()
            .unwrap();
        serde_json::from_slice(&reply).unwrap()
    }

    // Submit 4 rapid local shares on asic-fast -> triggers Vardiff ramp from 1 -> 2.
    for (idx, h) in proofs.iter().enumerate() {
        write_message(
            &mut fast_w,
            &json!({"id": idx + 1, "method": "submit", "params": {
                "height": h.height,
                "job_id": job_id,
                "nonce": h.pow.nonce,
                "edge_bits": h.pow.proof.edge_bits,
                "pow": h.pow.proof.nonces
            }}),
        )
        .await
        .unwrap();
        let reply = read_line(
            &mut fast_r,
            tokio::time::Instant::now() + Duration::from_secs(5),
        )
        .await
        .unwrap()
        .unwrap();
        let reply: Value = serde_json::from_slice(&reply).unwrap();
        assert!(reply["error"].is_null(), "unexpected submit error: {reply}");
        assert_eq!(reply["result"], "ok");
    }

    // After the 4th share, asic-fast receives a pushed job with raised difficulty (2).
    let pushed = read_line(
        &mut fast_r,
        tokio::time::Instant::now() + Duration::from_secs(5),
    )
    .await
    .unwrap()
    .unwrap();
    let pushed: Value = serde_json::from_slice(&pushed).unwrap();
    assert_eq!(pushed["method"], "job");
    let new_job_id = pushed["params"]["job_id"].as_u64().unwrap();
    assert!(new_job_id > job_id);
    assert_eq!(pushed["params"]["difficulty"], 2);

    let mut low_share = json!({"id": 5, "method": "submit", "params": {
        "height": low_proof.height,
        "job_id": new_job_id,
        "nonce": low_proof.pow.nonce,
        "edge_bits": low_proof.pow.proof.edge_bits,
        "pow": low_proof.pow.proof.nonces
    }});
    let low_reply = exchange(&mut fast_r, &mut fast_w, &low_share).await;
    assert_eq!(low_reply["error"]["code"], -32501);
    let mut malformed_proof = low_share.clone();
    malformed_proof["params"]["pow"] = json!([]);
    let invalid_reply = exchange(&mut fast_r, &mut fast_w, &malformed_proof).await;
    assert_eq!(invalid_reply["error"]["code"], -32502);
    low_share["params"]["job_id"] = json!(job_id);
    let accepted = exchange(&mut fast_r, &mut fast_w, &low_share).await;
    assert_eq!(accepted["result"], "ok");
    let measured_at = Instant::now();
    let before_retry = mining.telemetry().snapshot_at(|| measured_at);
    assert_eq!(before_retry.accepted_pool_shares, 0);
    let duplicate = exchange(&mut slow_r, &mut slow_w, &low_share).await;
    assert_eq!(duplicate, accepted);
    low_share["params"]["job_id"] = json!(new_job_id);
    let duplicate = exchange(&mut fast_r, &mut fast_w, &low_share).await;
    assert_eq!(duplicate, accepted);
    let status = exchange(
        &mut fast_r,
        &mut fast_w,
        &json!({"id": 6, "method": "status"}),
    )
    .await;
    assert_eq!(
        status["result"],
        json!({
            "id":"0","height":low_proof.height,"difficulty":2,"accepted":5,"rejected":2,"stale":0
        })
    );
    let status = exchange(
        &mut slow_r,
        &mut slow_w,
        &json!({"id": 7, "method": "status"}),
    )
    .await;
    assert_eq!(
        status["result"],
        json!({
            "id":"1","height":low_proof.height,"difficulty":1,"accepted":0,"rejected":0,"stale":0
        })
    );

    let snap = mining.telemetry().snapshot_at(|| measured_at);
    assert_eq!(snap.accepted_pool_shares, before_retry.accepted_pool_shares);
    assert_eq!(
        snap.accepted_local_shares,
        before_retry.accepted_local_shares
    );
    assert_eq!(snap.rejected_shares, before_retry.rejected_shares);
    assert_eq!(snap.stale_shares, before_retry.stale_shares);
    assert_eq!(snap.estimated_gps_5m, before_retry.estimated_gps_5m);
    assert_eq!(snap.estimated_gps_15m, before_retry.estimated_gps_15m);
    assert_eq!(snap.connected_workers, 2);
    assert_eq!(snap.workers.len(), 2);
    let fast = snap.workers.iter().find(|w| w.name == "asic-fast").unwrap();
    let slow = snap.workers.iter().find(|w| w.name == "gpu-slow").unwrap();
    assert_eq!(fast.reporting_difficulty, Some(2));
    assert_eq!(fast.accepted_local_shares, 5);
    assert!(fast.estimated_gps_5m > 0.0);
    assert_eq!(slow.reporting_difficulty, Some(1));
    assert_eq!(slow.accepted_local_shares, 0);
    assert_eq!(slow.estimated_gps_15m, 0.0);

    let (_same_r, same_w, same_task) = connect(&listener, addr, &mining, " asic-fast ", 2).await;
    let grouped = mining.telemetry().snapshot();
    assert_eq!(grouped.connected_workers, 2);
    assert_eq!(grouped.connections, 3);
    assert_eq!(grouped.workers[0].connections, 2);
    assert_eq!(grouped.workers[0].accepted_local_shares, 5);
    drop(same_w);
    same_task.await.unwrap().unwrap();

    drop(fast_w);
    drop(slow_w);
    fast_task.await.unwrap().unwrap();
    slow_task.await.unwrap().unwrap();
    let after = mining.telemetry().snapshot();
    assert_eq!(after.connected_workers, 0);
    assert_eq!(after.connections, 0);
    assert_eq!(after.workers.len(), 2);
    assert!(after
        .workers
        .iter()
        .all(|rig| !rig.online && rig.offline_secs.is_some()));

    let (_resumed_r, resumed_w, resumed_task) =
        connect(&listener, addr, &mining, "asic-fast", 2).await;
    let resumed = mining.telemetry().snapshot();
    assert_eq!(resumed.connected_workers, 1);
    assert_eq!(resumed.workers[0].name, "asic-fast");
    assert_eq!(resumed.workers[0].accepted_local_shares, 5);
    assert_eq!(resumed.workers[0].offline_secs, None);
    drop(resumed_w);
    resumed_task.await.unwrap().unwrap();
}
