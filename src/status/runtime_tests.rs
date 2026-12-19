use super::*;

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
    assert!(status.snapshot().unwrap().payout_estimate.is_none());
}
