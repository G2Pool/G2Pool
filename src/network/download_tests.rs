use super::*;
use crate::objects::Kind;

fn stall_active_flights(state: &Arc<Mutex<Downloads>>) {
    for started in state.lock().unwrap().active.values_mut() {
        *started = Instant::now() - ALTERNATE_AFTER;
    }
}

#[test]
fn duplicate_requests_are_shared_and_cooldowns_stay_per_provider() {
    let state = Arc::new(Mutex::new(Downloads::default()));
    let key = Key::new(Kind::CouponPage, [7; 32]);
    let a = "8.8.8.8:3417".parse().unwrap();
    let b = "9.9.9.9:3417".parse().unwrap();
    let mut a_cooldowns = Cooldowns::default();
    let b_cooldowns = Cooldowns::default();
    let lease = Downloads::reserve(&state, a, vec![key], &a_cooldowns).unwrap();
    assert!(Downloads::reserve(&state, b, vec![key], &b_cooldowns).is_none());
    a_cooldowns.absent(&[key]);
    drop(lease);
    assert!(Downloads::reserve(&state, a, vec![key], &a_cooldowns).is_none());
    assert!(Downloads::reserve(&state, b, vec![key], &b_cooldowns).is_some());
    assert!(state.lock().unwrap().active.is_empty());

    let first = "192.0.2.1:3417".parse().unwrap();
    let mut cooldowns = Cooldowns::default();
    let key_at = |n: u16| {
        let mut id = [0; 32];
        id[..2].copy_from_slice(&n.to_be_bytes());
        Key::new(Kind::Core, id)
    };
    for n in 0..=COOLDOWN_KEYS_PER_PEER as u16 {
        let key = key_at(n);
        let _lease = Downloads::reserve(&state, first, vec![key], &cooldowns).unwrap();
        cooldowns.absent(&[key]);
    }
    assert!(
        Downloads::reserve(&state, first, vec![key_at(0)], &cooldowns).is_some(),
        "the oldest cooled key is evicted once the per-peer cap is exceeded"
    );
    assert!(Downloads::reserve(
        &state,
        first,
        vec![key_at(COOLDOWN_KEYS_PER_PEER as u16)],
        &cooldowns,
    )
    .is_none());
}

#[test]
fn global_capacity_and_provider_capacity_are_released_by_leases() {
    let state = Arc::new(Mutex::new(Downloads::default()));
    let cooldowns = Cooldowns::default();
    let key = |n: usize| {
        let mut id = [0; 32];
        id[..8].copy_from_slice(&(n as u64).to_be_bytes());
        Key::new(Kind::Core, id)
    };
    let mut leases = Vec::new();
    for n in 0..IN_FLIGHT_KEYS / KEYS_PER_PROVIDER {
        let peer = SocketAddr::from(([192, 0, 2, n as u8], 3417));
        let keys = (n * KEYS_PER_PROVIDER..(n + 1) * KEYS_PER_PROVIDER)
            .map(key)
            .collect();
        leases.push(Downloads::reserve(&state, peer, keys, &cooldowns).unwrap());
        assert!(Downloads::reserve(&state, peer, vec![key(IN_FLIGHT_KEYS)], &cooldowns).is_none());
    }
    let peer = "198.51.100.1:3417".parse().unwrap();
    assert!(Downloads::reserve(&state, peer, vec![key(IN_FLIGHT_KEYS)], &cooldowns).is_none());
    drop(leases.pop());
    assert!(Downloads::reserve(&state, peer, vec![key(IN_FLIGHT_KEYS)], &cooldowns).is_some());
}

#[test]
fn alternates_follow_stall_and_provider_limits() {
    let state = Arc::new(Mutex::new(Downloads::default()));
    let cooldowns = Cooldowns::default();
    let keys: Vec<_> = (0..65)
        .map(|n| Key::new(Kind::CouponPage, [n; 32]))
        .collect();
    let a = "192.0.2.1:3417".parse().unwrap();
    let b = "192.0.2.2:3417".parse().unwrap();
    let c = "192.0.2.3:3417".parse().unwrap();
    let primary = Downloads::reserve(&state, a, keys[..16].to_vec(), &cooldowns).unwrap();
    assert!(Downloads::reserve(&state, b, vec![keys[0]], &cooldowns).is_none());
    stall_active_flights(&state);
    let alternate = Downloads::reserve(&state, b, keys[..31].to_vec(), &cooldowns)
        .expect("stalled provider must not monopolize required key");
    assert_eq!(alternate.keys()[0], keys[0]);
    assert_eq!(alternate.keys()[1..], keys[16..31]);
    assert!(Downloads::reserve(&state, c, vec![keys[0]], &cooldowns).is_none());
    assert!(Downloads::reserve(&state, a, vec![keys[0]], &cooldowns).is_none());
    assert!(Downloads::reserve(&state, b, vec![keys[31]], &cooldowns).is_none());
    drop(primary);
    assert!(
        Downloads::reserve(&state, b, vec![keys[31]], &cooldowns).is_none(),
        "old owner drop cannot release alternate"
    );
    drop(alternate);
    assert!(Downloads::reserve(&state, b, vec![keys[31]], &cooldowns).is_some());
}
