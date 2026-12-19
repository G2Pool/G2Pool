use super::*;
use crate::objects::Kind;

impl PinRegistry {
    pub(crate) fn tips(&self) -> Vec<Id> {
        let mut tips: Vec<_> = self.lock().owners.keys().copied().collect();
        tips.sort_unstable();
        tips
    }
}

impl PinGuard {
    pub(crate) fn contains(&self, key: &Key) -> bool {
        self.registry.lock().owners[&self.tip].contains(key)
    }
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
