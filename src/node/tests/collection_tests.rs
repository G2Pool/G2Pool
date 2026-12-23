use super::*;
use crate::storage::ACQUISITION_LIFETIME;

#[test]
fn collection_protects_active_acquisitions_and_jobs_across_native_sync() {
    let (mut node, _dir) = test_node(None);
    let objects: Vec<_> = (0..3u8)
        .map(|n| {
            Object::content(&TxOnly {
                native: Blob(vec![n]),
            })
            .unwrap()
        })
        .collect();
    node.store.stage_checked(&objects).unwrap();

    let tip = [8; 32];
    let turn = node.start_turn(tip, false, None).unwrap().unwrap();
    node.commit_stage_objects(Some(tip), &objects[1..2])
        .unwrap();
    let keep = BTreeSet::from([objects[0].key]);
    let block = native_block(&node, &node.chain.head_header().unwrap(), 654_322);
    node.chain
        .process_block(block, grin_chain::Options::MINE)
        .unwrap();
    node.native_sync.update(grin_chain::SyncStatus::Initial);
    let now = crate::unix_now();
    assert_eq!(node.collect_turn(now, &keep).unwrap(), 0);
    assert_eq!(
        node.collect_turn(now + ACQUISITION_LIFETIME, &keep)
            .unwrap(),
        1
    );
    assert!(node.store.read(objects[0].key).is_ok());
    assert!(node.store.read(objects[1].key).is_ok());
    assert!(matches!(
        node.store.read(objects[2].key),
        Err(Error::Unavailable(_))
    ));
    drop(turn);
    let now = now + ACQUISITION_LIFETIME;
    assert_eq!(node.collect_turn(now, &keep).unwrap(), 0);
    assert_eq!(
        node.collect_turn(now + ACQUISITION_LIFETIME, &keep)
            .unwrap(),
        1
    );
    assert!(matches!(
        node.store.read(objects[1].key),
        Err(Error::Unavailable(_))
    ));

    node.native_sync.reset();
    let expired = Object::content(&TxOnly {
        native: Blob(vec![7]),
    })
    .unwrap();
    node.store
        .stage_checked(std::slice::from_ref(&expired))
        .unwrap();
    let tip = [77; 32];
    let turn = node.start_turn(tip, false, None).unwrap().unwrap();
    node.finish_turn(turn, Ok(EvaluationProgress::Pending))
        .unwrap();
    node.commit_stage_objects(Some(tip), std::slice::from_ref(&expired))
        .unwrap();
    assert!(node.collection_keep().unwrap().contains(&expired.key));
    node.expire_acquisition_for_test(tip);
    let now = now + ACQUISITION_LIFETIME;
    node.collect_turn(now, &BTreeSet::new()).unwrap();
    assert!(!node.active_acquisition_pins().contains(&tip));
    assert!(node.store.read(expired.key).is_ok());
    node.collect_turn(now + ACQUISITION_LIFETIME, &BTreeSet::new())
        .unwrap();
    assert!(matches!(
        node.store.read(expired.key),
        Err(Error::Unavailable(_))
    ));
}

#[test]
fn dormant_head_expiry_and_oldest_head_trimming() {
    let (mut node, _dir) = test_node_with_limits(
        None,
        StorageLimits {
            objects: 6,
            heads: 4,
            ..Default::default()
        },
    );
    let anchor0 = node.view().unwrap().head;
    let oldest = [1; 32];
    let dormant = [2; 32];
    let selected = [3; 32];
    let eval = |tip: Id, anchor: Anchor| Evaluation {
        tip,
        anchor,
        primary: BTreeSet::from([tip]),
        required: BTreeSet::new(),
    };
    let rev = node.store.revision().unwrap();
    let rev = node
        .store
        .promote(rev.as_ref(), &eval(oldest, anchor0.clone()), true, &[], |_| {
            Ok(())
        })
        .unwrap();
    node.store
        .promote(Some(&rev), &eval(dormant, anchor0), false, &[], |_| Ok(()))
        .unwrap();

    let steps = node.profile.lifetime().max(1);
    for step in 0..steps {
        let parent = node.chain.head_header().unwrap();
        let block = native_block(&node, &parent, 700_000 + step as u32);
        node.chain
            .process_block(block, grin_chain::Options::MINE)
            .unwrap();
    }
    let current = node.view().unwrap().head;
    assert!(node.profile.finance_low(current.height) > 0);
    node.store
        .promote(Some(&rev), &eval(selected, current), true, &[], |_| Ok(()))
        .unwrap();
    node.best = Some(selected);

    let fillers: Vec<_> = (0..5u8)
        .map(|n| {
            Object::content(&TxOnly {
                native: Blob(vec![n]),
            })
            .unwrap()
        })
        .collect();
    node.store.stage_checked(&fillers).unwrap();
    let now = crate::unix_now();
    node.native_sync.update(grin_chain::SyncStatus::Initial);
    // While syncing, collect_turn trims the oldest head under pressure without expiring dormant heads.
    node.collect_turn(now, &BTreeSet::new()).unwrap();
    let tips: BTreeSet<_> = node.store.heads().unwrap().into_iter().map(|h| h.tip).collect();
    assert_eq!(tips, BTreeSet::from([dormant, selected]));

    node.native_sync.reset();
    // Once synced, collect_turn expires the remaining dormant head.
    node.collect_turn(now, &BTreeSet::new()).unwrap();
    let tips: BTreeSet<_> = node.store.heads().unwrap().into_iter().map(|h| h.tip).collect();
    assert_eq!(tips, BTreeSet::from([selected]));
}
