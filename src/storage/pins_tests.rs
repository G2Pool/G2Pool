use super::*;
use crate::objects::Kind;

#[test]
fn overlapping_pins_drop_with_their_last_guard() {
    let pins = PinRegistry::default();
    let shared = Key::new(Kind::CouponPage, [1; 32]);
    let inventory = Key::new(Kind::Inventory, [1; 32]);
    let first = pins
        .pin([1; 32], &BTreeSet::from([shared, inventory]), 3)
        .unwrap();
    let second = pins.pin([2; 32], &BTreeSet::from([shared]), 3).unwrap();
    let clone = first.clone();

    drop(first);
    assert!(pins.contains(inventory));
    assert!(pins.contains(shared));
    drop(clone);
    assert!(!pins.contains(inventory));
    assert!(pins.contains(shared));
    drop(second);
    assert!(!pins.contains(shared));
    assert!(pins.tips().is_empty());
}

#[test]
fn membership_limits_count_overlap_and_failed_updates_leave_pins_intact() {
    let pins = PinRegistry::default();
    let shared = Key::new(Kind::Core, [1; 32]);
    let another = Key::new(Kind::Core, [2; 32]);
    let extra = Key::new(Kind::Core, [3; 32]);
    let members = BTreeSet::from([shared]);
    let first = pins.pin([1; 32], &members, 2).unwrap();
    let second = pins.pin([2; 32], &members, 2).unwrap();
    first.extend(&members, 2).unwrap();
    assert!(matches!(
        first.extend(&BTreeSet::from([another]), 2),
        Err(Error::Capacity(_))
    ));
    assert!(matches!(
        pins.check_replacing([3; 32], &BTreeSet::from([another, extra]), 2, &[[2; 32]]),
        Err(Error::Capacity(_))
    ));
    assert_eq!(pins.tips(), vec![[1; 32], [2; 32]]);
    assert!(first.contains(&shared));
    assert_eq!(pins.lock().owners[&[1; 32]].len(), 1);
    assert!(!pins.contains(another));
    assert!(!pins.contains(extra));

    let new_keys = BTreeSet::from([another]);
    pins.check_replacing([3; 32], &new_keys, 2, &[[2; 32]])
        .unwrap();
    drop(second);
    let third = pins.pin([3; 32], &new_keys, 2).unwrap();
    assert!(third.contains(&another));
    assert_eq!(pins.tips(), vec![[1; 32], [3; 32]]);
}

#[test]
fn caps_acquisition_owners_and_rejects_duplicate_guards() {
    let pins = PinRegistry::default();
    let keys = BTreeSet::new();
    let mut owners: Vec<_> = (0..MAX_ACQUISITIONS)
        .map(|slot| pins.pin([slot as u8; 32], &keys, 0).unwrap())
        .collect();
    assert!(matches!(
        pins.pin([0; 32], &keys, 0),
        Err(Error::Invalid(_))
    ));
    let new = [MAX_ACQUISITIONS as u8; 32];
    assert!(matches!(pins.pin(new, &keys, 0), Err(Error::Capacity(_))));
    pins.check_replacing(new, &keys, 0, &[[0; 32]]).unwrap();
    drop(owners.swap_remove(0));
    owners.push(pins.pin(new, &keys, 0).unwrap());
    assert_eq!(pins.tips().len(), MAX_ACQUISITIONS);
    drop(owners);
    assert!(pins.tips().is_empty());
}
