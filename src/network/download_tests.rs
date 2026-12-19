use super::*;
use crate::objects::Kind;

fn stall_active_flights(state: &Arc<Mutex<Downloads>>) {
    for providers in state.lock().unwrap().active.values_mut() {
        for flight in providers.values_mut() {
            flight.started = Instant::now() - ALTERNATE_AFTER;
        }
    }
}

#[test]
fn duplicate_requests_are_shared_and_cooldowns_stay_per_provider() {
    let state = Arc::new(Mutex::new(Downloads::default()));
    let key = Key::new(Kind::CouponPage, [7; 32]);
    let a = "8.8.8.8:3417".parse().unwrap();
    let b = "9.9.9.9:3417".parse().unwrap();
    let lease = Downloads::reserve(&state, a, vec![key], true).unwrap();
    assert!(Downloads::reserve(&state, b, vec![key], true).is_none());
    lease.absent(&[key]);
    drop(lease);
    assert!(Downloads::reserve(&state, a, vec![key], true).is_none());
    assert!(Downloads::reserve(&state, b, vec![key], true).is_some());
    assert!(!state.lock().unwrap().has_lease(key));

    let first = "192.0.2.1:3417".parse().unwrap();
    let key_at = |n: u16| {
        let mut id = [0; 32];
        id[..2].copy_from_slice(&n.to_be_bytes());
        Key::new(Kind::Core, id)
    };
    for n in 0..=COOLDOWN_KEYS_PER_PEER as u16 {
        let key = key_at(n);
        let lease = Downloads::reserve(&state, first, vec![key], true).unwrap();
        lease.absent(&[key]);
    }
    assert!(
        Downloads::reserve(&state, first, vec![key_at(0)], true).is_some(),
        "the oldest cooled key is evicted once the per-peer cap is exceeded"
    );
    assert!(
        Downloads::reserve(
            &state,
            first,
            vec![key_at(COOLDOWN_KEYS_PER_PEER as u16)],
            true
        )
        .is_none()
    );
}

#[test]
fn speculative_capacity_is_shared_and_never_excludes_committed_work() {
    let state = Arc::new(Mutex::new(Downloads::default()));
    let key = |n: usize| {
        let mut id = [0; 32];
        id[..8].copy_from_slice(&(n as u64).to_be_bytes());
        Key::new(Kind::Core, id)
    };
    let mut probes = Vec::new();
    for n in 0..SPECULATIVE_KEYS {
        let peer = SocketAddr::from((
            [192, 0, (n / 256) as u8, (n % 256) as u8],
            3417,
        ));
        probes.push(Downloads::reserve(&state, peer, vec![key(n)], false).unwrap());
    }
    let peer = "198.51.100.1:3417".parse().unwrap();
    assert!(Downloads::reserve(&state, peer, vec![key(SPECULATIVE_KEYS)], false).is_none());
    let shared = key(0);
    let committed = Downloads::reserve(&state, peer, vec![shared], true).unwrap();
    assert!(Downloads::reserve(&state, peer, vec![shared], false).is_none());
    drop(probes);
    assert!(state.lock().unwrap().has_lease(shared));
    assert!(!state.lock().unwrap().has_lease(key(1)));
    drop(committed);
    assert!(!state.lock().unwrap().has_lease(shared));
    assert!(!state.lock().unwrap().has_lease(key(1)));
}

#[test]
fn speculative_capacity_is_provider_specific_and_tracks_shared_keys() {
    let state = Arc::new(Mutex::new(Downloads::default()));
    let a = "192.0.2.1:3417".parse().unwrap();
    let b = "192.0.2.2:3417".parse().unwrap();
    let keys: Vec<_> = (0..4).map(|n| Key::new(Kind::Core, [n; 32])).collect();
    let first = Downloads::reserve(&state, a, keys.clone(), false).unwrap();
    assert!(Downloads::reserve(&state, a, vec![Key::new(Kind::Core, [9; 32])], false).is_none());
    let second = Downloads::reserve(&state, b, keys.clone(), false).unwrap();
    drop(first);
    assert!(state.lock().unwrap().has_lease(keys[0]));
    let replacement = Downloads::reserve(&state, a, keys.clone(), false)
        .expect("dropping one provider releases only its speculative keys");
    drop(second);
    assert!(state.lock().unwrap().has_lease(keys[0]));
    drop(replacement);
    assert!(!state.lock().unwrap().has_lease(keys[0]));
}

#[test]
fn committed_alternates_follow_stall_and_provider_share_limits() {
    let state = Arc::new(Mutex::new(Downloads::default()));
    let keys: Vec<_> = (0..65)
        .map(|n| Key::new(Kind::CouponPage, [n; 32]))
        .collect();
    let a = "192.0.2.1:3417".parse().unwrap();
    let b = "192.0.2.2:3417".parse().unwrap();
    let c = "192.0.2.3:3417".parse().unwrap();
    let primary = Downloads::reserve(&state, a, keys[..16].to_vec(), true).unwrap();
    assert!(Downloads::reserve(&state, b, vec![keys[0]], true).is_none());
    stall_active_flights(&state);
    let alternate = Downloads::reserve(&state, b, keys[..31].to_vec(), true)
        .expect("stalled provider must not monopolize committed key");
    assert_eq!(alternate.keys()[0], keys[0]);
    assert_eq!(alternate.keys()[1..], keys[16..31]);
    assert!(Downloads::reserve(&state, c, vec![keys[0]], true).is_none());
    assert!(Downloads::reserve(&state, a, vec![keys[0]], true).is_none());
    assert!(Downloads::reserve(&state, b, vec![keys[31]], true).is_none());
    drop(primary);
    assert!(
        Downloads::reserve(&state, b, vec![keys[31]], true).is_none(),
        "old owner drop cannot release alternate"
    );
    drop(alternate);
    assert!(Downloads::reserve(&state, b, vec![keys[31]], true).is_some());
}

#[test]
fn lineage_reserves_full_reply_capacity_through_saturation_and_stalled_retry() {
    let state = Arc::new(Mutex::new(Downloads::default()));
    let key = |n: u8| Key::new(Kind::Core, [n; 32]);
    let a = "192.0.2.1:3417".parse().unwrap();
    let b = "192.0.2.2:3417".parse().unwrap();
    assert!(Downloads::reserve(&state, a, vec![], true).is_none());
    assert!(Downloads::reserve(&state, a, vec![key(0), key(0)], true).is_none());
    let primary = Downloads::reserve_lineage(&state, a, key(0)).unwrap();
    let full: Vec<_> = (1..(PRIMARY_KEYS / LINEAGE_CORES) as u8)
        .map(|n| {
            let peer = format!("198.51.100.{n}:3417").parse().unwrap();
            Downloads::reserve_lineage(&state, peer, key(n)).unwrap()
        })
        .collect();
    assert!(Downloads::reserve(&state, b, vec![key(99)], true).is_none());
    assert!(Downloads::reserve_lineage(&state, b, key(0)).is_none());
    stall_active_flights(&state);
    let alternate = Downloads::reserve_lineage(&state, b, key(0)).unwrap();
    let spare = "192.0.2.3:3417".parse().unwrap();
    assert!(Downloads::reserve_lineage(&state, spare, key(1)).is_none());
    drop(primary);
    assert!(
        Downloads::reserve(&state, b, vec![key(99)], true).is_none(),
        "primary drop leaves the alternate's provider share"
    );
    assert!(Downloads::reserve_lineage(&state, spare, key(1)).is_some());
    drop(alternate);
    assert!(Downloads::reserve_lineage(&state, a, key(99)).is_some());
    drop(full);
    assert!(!state.lock().unwrap().has_lease(key(0)));
    assert!(!state.lock().unwrap().has_lease(key(1)));
    assert!(Downloads::reserve(&state, b, vec![key(200)], true).is_some());
}

#[test]
fn continuation_reserves_the_entire_batch_separately_from_committed_work() {
    let state = Arc::new(Mutex::new(Downloads::default()));
    let first = Key::new(Kind::Core, [0; 32]);
    let other = Key::new(Kind::Core, [99; 32]);
    let peers = (1..=SPECULATIVE_KEYS / CONTINUATION_CORES + 1)
        .map(|n| format!("192.0.2.{n}:3417").parse().unwrap())
        .collect::<Vec<_>>();
    let leases: Vec<_> = peers[..peers.len() - 1]
        .iter()
        .map(|peer| Downloads::reserve_continuation(&state, *peer, first).unwrap())
        .collect();
    assert!(Downloads::reserve_continuation(&state, peers[0], other).is_none());
    assert!(Downloads::reserve(&state, peers[0], vec![other], false).is_none());
    assert!(Downloads::reserve_continuation(&state, *peers.last().unwrap(), first).is_none());
    assert!(Downloads::reserve_lineage(&state, peers[0], other).is_some());
    drop(leases);
    assert!(Downloads::reserve_continuation(&state, peers[0], first).is_some());
}
