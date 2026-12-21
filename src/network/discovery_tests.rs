use super::*;

#[test]
fn evicted_acquisition_cannot_stage_a_late_download_reply() {
    use crate::objects::Source;
    let (mut node, _dir) = crate::node::tests::test_node(None);
    let address = "127.0.0.1:3417".parse().unwrap();
    for n in 1..=crate::storage::MAX_ACQUISITIONS as u8 {
        let tip = [n; 32];
        let turn = node.start_turn(tip, false, None).unwrap().unwrap();
        let (turn, result) = turn.run();
        node.finish_turn(turn, result).unwrap();
    }
    let lease = node
        .reserve_download(
            [1; 32],
            address,
            vec![Key::new(Kind::Core, [1; 32])],
            &download::Cooldowns::default(),
        )
        .unwrap()
        .unwrap();
    let turn = node.take_local_turn([99; 32]).unwrap().unwrap();
    let (turn, result) = turn.run();
    node.finish_turn(turn, result).unwrap();
    assert!(matches!(
        node.check_download([1; 32], &lease),
        Err(Error::Cancelled)
    ));
    let store_path = node.store.path().to_owned();
    let node = Arc::new(Mutex::new(node));
    let object = Object::content(&crate::codec::Inventory {
        owner: [2; 33],
        epoch: crate::codec::Anchor {
            height: 0,
            hash: [0; 32],
        },
        pages: [[0; 32]; crate::codec::COUPON_LEAVES_PER_ROW],
    })
    .unwrap();
    let key = object.key;
    assert!(matches!(
        stage_download(
            &node,
            vec![object],
            BTreeMap::new(),
            ([1; 32], &lease),
            &store_path
        ),
        Err(Error::Cancelled)
    ));
    assert!(matches!(
        lock(&node).unwrap().store.read(key),
        Err(Error::Unavailable(_))
    ));
}
