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
