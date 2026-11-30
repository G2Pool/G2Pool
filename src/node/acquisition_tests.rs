use super::*;

#[test]
fn acquisition_turn_releases_its_reader_before_handoff() {
    let (mut node, _signer, _payments, _dir) = crate::node::tests::setup();
    let turn = node.take_turn([1; 32]).unwrap().unwrap();
    let reader = turn.source.as_ref().unwrap().snapshot_probe();
    assert!(reader.upgrade().is_some());
    let (turn, outcome) = turn.run();
    assert!(reader.upgrade().is_none());
    node.finish_turn(turn, outcome).unwrap();
}

#[test]
fn expired_reader_yields_without_releasing_the_acquisition() {
    let (mut node, _signer, _payments, _dir) = crate::node::tests::setup();
    let tip = [1; 32];
    let mut turn = node.take_turn(tip).unwrap().unwrap();
    turn.source.as_mut().unwrap().expire();
    let owner = turn.task.owner.clone();
    let (turn, outcome) = turn.run();
    assert!(matches!(
        node.finish_turn(turn, outcome).unwrap(),
        EvaluationProgress::Pending
    ));
    let turn = node.take_turn(tip).unwrap().unwrap();
    assert!(Arc::ptr_eq(&turn.task.owner, &owner));
    let (turn, outcome) = turn.run();
    assert!(matches!(
        node.finish_turn(turn, outcome).unwrap(),
        EvaluationProgress::Missing(key) if key == Key::new(Kind::Core, tip)
    ));
}

#[test]
fn native_deferral_releases_expired_and_unretainable_acquisitions() {
    let (mut node, _signer, _payments, _dir) = crate::node::tests::setup_with_limits(
        None,
        crate::storage::StorageLimits {
            objects: 1,
            ..Default::default()
        },
    );
    let unavailable = || Err(Error::NativeUnavailable("fixture".into()));

    let tip = [1; 32];
    let mut turn = node.take_turn(tip).unwrap().unwrap();
    let deadline = crate::unix_now();
    turn.task.deadline = deadline;
    node.running.get_mut(&tip).unwrap().deadline = deadline;
    assert!(matches!(
        node.finish_turn(turn, unavailable()),
        Err(Error::Capacity("acquisition lifetime"))
    ));
    assert!(node.tasks.is_empty() && node.running.is_empty());
    assert!(node.active_acquisition_pins().is_empty());

    let tip = [2; 32];
    let turn = node.take_turn(tip).unwrap().unwrap();
    let keys = BTreeSet::from([
        Key::new(Kind::Core, tip),
        Key::new(Kind::Core, [3; 32]),
    ]);
    turn.task.pins.extend(&keys, 2).unwrap();
    assert!(matches!(
        node.finish_turn(turn, unavailable()),
        Err(Error::Capacity("acquisition pins"))
    ));
    assert!(node.tasks.is_empty() && node.running.is_empty());
    assert!(node.active_acquisition_pins().is_empty());
}
