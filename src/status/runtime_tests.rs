use super::*;
#[test]
fn connectivity_is_never_a_mainnet_readiness_certificate() {
    assert_eq!(state(false, false, 0, false, false), "disconnected");
    assert_eq!(state(false, false, 1, true, false), "connected");
    assert_eq!(state(false, false, 1, false, false), "warming");
    assert_eq!(state(true, false, 1, false, false), "syncing");
    assert_eq!(state(false, true, 1, false, false), "recovering");
    assert_eq!(state(false, false, 1, true, true), "degraded");
}

#[test]
fn status_reports_header_progress_separately_from_native_block_height() {
    let (node, _, _, dir) = crate::node::tests::setup();
    let native_peers = Arc::new(AtomicUsize::new(0));
    let status = Status::new(&node, "test".into(), dir.path().to_owned(), {
        let native_peers = native_peers.clone();
        move || native_peers.load(Ordering::Acquire)
    });
    assert_eq!(status.snapshot().unwrap().native_peer_count, 0);
    native_peers.store(2, Ordering::Release);
    let peer = "127.0.0.1:3417".parse().unwrap();
    node.connected.store(1, Ordering::Release);
    node.verified_outbound.write().unwrap().push(peer);
    let sync_head = grin_chain::Tip {
        height: 190_000,
        ..Default::default()
    };
    for (stage, label, syncing) in [
        (
            SyncStatus::HeaderSync {
                sync_head,
                highest_height: 0,
                highest_diff: sync_head.total_difficulty,
            },
            "Headers: 190000",
            true,
        ),
        (
            SyncStatus::HeaderSync {
                sync_head,
                highest_height: 200_000,
                highest_diff: sync_head.total_difficulty,
            },
            "Headers: 190000 / 200000",
            true,
        ),
        (
            SyncStatus::BodySync {
                current_height: 0,
                highest_height: 200_000,
            },
            "Blocks: 0 / 200000",
            true,
        ),
        (SyncStatus::NoSync, "Synchronized", false),
    ] {
        node.native_sync.update(stage);
        let json = serde_json::to_value(status.snapshot().unwrap()).unwrap();
        assert_eq!(json["native_height"], 0);
        assert_eq!(json["native_peer_count"], 2);
        assert_eq!(json["pool_peer_count"], 1);
        assert_eq!(json["verified_outbound"], serde_json::json!([peer]));
        assert_eq!(json["native_syncing"], syncing);
        assert_eq!(json["native_sync_status"], label);
    }
}

#[test]
fn payout_status_uses_the_published_plan_and_hides_stale_native_context() {
    use crate::{
        node::tests::{native_block, setup_with_difficulty, share},
        objects::hex,
    };
    let (mut node, signer, payments, dir) = setup_with_difficulty(Some(10_240));
    let status = Status::new(&node, "test".into(), dir.path().to_owned(), || 0);
    node.connected.store(1, Ordering::Release);
    assert!(status.snapshot().unwrap().payout_estimate.is_none());
    let tip = share(&mut node, &signer, &payments).0;
    let snapshot = status.snapshot().unwrap();
    let expected_state = |snapshot: &Snapshot, state| {
        if snapshot
            .free_disk_bytes
            .is_some_and(|bytes| bytes >= RESERVE)
        {
            assert_eq!(snapshot.state, state);
        } else {
            assert_eq!(snapshot.state, "degraded");
        }
    };
    expected_state(&snapshot, "connected");
    assert_eq!(snapshot.pool_tip, Some(hex(&tip)));
    let estimate = snapshot.payout_estimate.unwrap();
    assert_eq!(estimate.parent_tip, hex(&tip));
    assert_eq!(estimate.account, hex(&signer.account()));
    assert!(matches!(estimate.units, 4 | 5));
    assert_eq!(
        estimate.allocated,
        u64::from(estimate.units) * node.profile.payout_unit()
    );
    assert_eq!(estimate.payable, estimate.allocated);
    assert_eq!(estimate.forfeited, 0);
    node.native_sync.update(grin_chain::SyncStatus::Initial);
    let snapshot = status.snapshot().unwrap();
    assert!(snapshot.pool_tip.is_none());
    assert!(snapshot.payout_estimate.is_none());
    node.native_sync.reset();
    assert_eq!(
        status.snapshot().unwrap().payout_estimate,
        Some(estimate.clone())
    );
    node.published.write().unwrap().recovering = true;
    assert!(status.snapshot().unwrap().payout_estimate.is_none());
    node.published.write().unwrap().recovering = false;
    let block = native_block(&node, &node.chain.head_header().unwrap(), 99421);
    node.chain
        .process_block(block, grin_chain::Options::MINE)
        .unwrap();
    // Native status can advance before pool publication catches up.
    let snapshot = status.snapshot().unwrap();
    assert_eq!(snapshot.pool_peer_count, 1);
    expected_state(&snapshot, "warming");
    assert!(snapshot.pool_tip.is_none());
    assert!(snapshot.payout_estimate.is_none());
    node.ensure_view().unwrap();
    // Rebasing the warm anchor alone does not authenticate a new payout record.
    assert!(node.published.read().unwrap().payout_estimate.is_none());
}
