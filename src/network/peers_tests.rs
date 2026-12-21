use super::*;
use crate::network::OUTBOUND_PEERS;

#[test]
fn full_book_evicts_the_oldest_of_the_most_failed_unverified_routes() {
    let mut book = Book::memory(false);
    let address = |subnet| format!("[2001:db8:{subnet:x}::1]:3417").parse().unwrap();
    let now = crate::unix_now_i64();
    let seed = address(0);
    book.seed(seed).unwrap();
    for subnet in 1..MAX_PEERS {
        let peer = address(subnet);
        assert!(book.learn_from(peer, seed));
        if subnet >= 4 {
            book.outcome(peer, true, now);
        }
    }
    for (subnet, failures, age) in [(0, 5, 0), (1, 1, 30), (2, 2, 20), (3, 2, 10), (4, 5, 0)] {
        let peer = book.peers.get_mut(&address(subnet)).unwrap();
        peer.failures = failures;
        peer.heard = now - age;
    }

    let mut expected: BTreeSet<_> = book.peers.keys().copied().collect();
    let newcomer = address(MAX_PEERS);
    expected.remove(&address(2));
    expected.insert(newcomer);
    assert!(book.learn_from(newcomer, seed));
    assert_eq!(
        book.peers.keys().copied().collect::<BTreeSet<_>>(),
        expected
    );
}

#[test]
fn bans_filter_seed_targets_and_gossip_without_persisting() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("pool");
    let seed: SocketAddr = "8.8.8.8:3417".parse().unwrap();
    let other: SocketAddr = "9.9.9.9:3417".parse().unwrap();
    let hint = "51.83.197.245:3417".parse().unwrap();
    let store = Store::open(&path, [1; 32], crate::storage::StorageLimits::default()).unwrap();
    let mut book = Book::open_store(&store, [1; 32], false, &[seed, other]).unwrap();
    let now = crate::unix_now_i64();
    book.outcome(seed, true, now);
    book.learn_from(hint, other);
    let stale = now + 86405;
    assert!(book.targets(now, &[], OUTBOUND_PEERS).contains(&hint));
    assert!(!book.targets(stale, &[], OUTBOUND_PEERS).contains(&hint));
    assert!(book.targets(stale, &[], OUTBOUND_PEERS).contains(&other));
    for _ in 0..3 {
        book.bans.record_protocol_violation(seed.ip(), "test");
    }
    let targets = book.targets(now, &[], OUTBOUND_PEERS);
    assert!(!targets.contains(&seed));
    assert!(targets.contains(&other));
    assert!(book.addresses().is_empty());
    book.persist().unwrap();
    drop(book);
    let reopened = Book::open_store(&store, [1; 32], false, &[seed, other]).unwrap();
    let targets = reopened.targets(now, &[], OUTBOUND_PEERS);
    assert!(targets.contains(&seed));
    assert!(targets.contains(&hint));
}

#[test]
fn public_discovery_excludes_private_routes_but_allows_explicit_seeds() {
    for ip in [
        "10.0.0.1",
        "127.0.0.1",
        "169.254.1.2",
        "::ffff:127.0.0.1",
        "::1",
        "fc00::1",
        "fe80::1",
    ] {
        let address = SocketAddr::new(ip.parse().unwrap(), 3417);
        let mut book = Book::memory(false);
        assert!(!book.learn_from(address, address));
        book.seed(address).unwrap();
        assert_eq!(
            book.targets(0, &[], OUTBOUND_PEERS),
            vec![super::super::normalize(address)]
        );
    }
    for ip in ["8.8.8.8", "::ffff:8.8.8.8", "2001:4860:4860::8888"] {
        assert!(routable(SocketAddr::new(ip.parse().unwrap(), 3417)));
    }
    for ip in ["0.0.0.0", "224.0.0.1", "::", "ff02::1"] {
        assert!(validate_seed(SocketAddr::new(ip.parse().unwrap(), 3417)).is_err());
    }
}

#[test]
fn hint_source_quota_bounds_learned_routes() {
    let origin = "8.8.8.8:3417".parse().unwrap();
    let mut hostile = Book::memory(false);
    let mut accepted = 0usize;
    for subnet in 0..128 {
        if hostile.learn_from(format!("11.{subnet}.1.1:3417").parse().unwrap(), origin) {
            accepted += 1;
        }
    }
    assert_eq!(accepted, MAX_HINTS_PER_SOURCE);
    let now = crate::unix_now_i64();
    let targets: BTreeSet<SocketAddr> = hostile.targets(now, &[], usize::MAX).into_iter().collect();
    let expected: BTreeSet<SocketAddr> = (0..MAX_HINTS_PER_SOURCE)
        .map(|subnet| format!("11.{subnet}.1.1:3417").parse().unwrap())
        .collect();
    assert_eq!(targets, expected);
    assert!(hostile.addresses().is_empty());
}

#[test]
fn malformed_peer_records_do_not_recreate_wallet_state() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("pool");
    let mut store =
        crate::storage::Store::open(&path, [1; 32], crate::storage::StorageLimits::default())
            .unwrap();
    store.bind_wallet([7; 33]).unwrap();
    let bytes = serde_json::to_vec(&serde_json::json!({
        "8.8.8.8:3417": "broken",
        "9.9.9.9:3417": 7,
    }))
    .unwrap();
    store.write_peers(&bytes).unwrap();
    let book = Book::open_store(&store, [1; 32], false, &[]).unwrap();
    assert!(book.peers.is_empty());
    drop(book);
    assert_eq!(store.wallet_account().unwrap(), Some([7; 33]));
}

#[test]
fn failure_backoff_success_reset_and_quick_reconnect_lifecycle() {
    let peer = "8.8.8.8:3417".parse().unwrap();
    let mut book = Book::memory(false);
    book.seed(peer).unwrap();
    let now = crate::unix_now_i64();
    assert!(!book.addresses().contains(&peer));
    book.outcome(peer, false, now);
    assert!(!book.targets(now + 1, &[], 1).contains(&peer));
    assert_eq!(book.targets(now + 2, &[], 1), vec![peer]);
    for _ in 0..MAX_FAILURE_BACKOFF_EXPONENT {
        book.outcome(peer, false, now);
    }
    assert!(!book.targets(now + 255, &[], 1).contains(&peer));
    assert_eq!(book.targets(now + 256, &[], 1), vec![peer]);
    book.outcome(peer, true, now);
    assert_eq!(book.addresses(), vec![peer]);
    assert_eq!(book.targets(now, &[], 1), vec![peer]);
}

#[test]
fn targets_prefer_unused_subnets_and_exclude_connected_ips() {
    let first = "8.8.8.8:3417".parse().unwrap();
    let same_subnet = "8.8.4.4:3417".parse().unwrap();
    let diverse = "9.9.9.9:3417".parse().unwrap();
    let mut book = Book::memory(false);
    for address in [first, same_subnet, diverse] {
        book.seed(address).unwrap();
    }
    let now = crate::unix_now_i64();
    let targets = book.targets(now, &[], 2);
    assert_eq!(targets.len(), 2);
    assert_ne!(route(targets[0]), route(targets[1]));
    assert_eq!(book.targets(now, &[first], 1), vec![diverse]);
    assert_eq!(book.targets(now, &[first, diverse], 1), vec![same_subnet]);
}
