use super::*;
use crate::network::OUTBOUND_PEERS;

fn reopen_case(
    path: &std::path::Path,
    before: (bool, &[SocketAddr]),
    after: (bool, &[SocketAddr]),
    prepare: impl FnOnce(&mut Book),
) -> Book {
    let mut book = Book::open(path.to_path_buf(), [1; 32], before.0, before.1).unwrap();
    prepare(&mut book);
    book.flush().unwrap();
    drop(book);
    Book::open(path.to_path_buf(), [1; 32], after.0, after.1).unwrap()
}

#[test]
fn bans_filter_seed_targets_and_gossip_without_persisting() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("pool");
    let seed: SocketAddr = "8.8.8.8:3417".parse().unwrap();
    let other: SocketAddr = "9.9.9.9:3417".parse().unwrap();
    let hint = "51.83.197.245:3417".parse().unwrap();
    let mut book = Book::open(path.clone(), [1; 32], false, &[seed, other]).unwrap();
    let now = crate::unix_now_i64();
    book.outcome(seed, true, now);
    book.learn(hint);
    let stale = now + 86405;
    assert!(book
        .targets(now, &[], OUTBOUND_PEERS, false)
        .contains(&hint));
    assert!(!book
        .targets(stale, &[], OUTBOUND_PEERS, false)
        .contains(&hint));
    assert!(book
        .targets(stale, &[], OUTBOUND_PEERS, false)
        .contains(&other));
    book.bans.ban(seed.ip(), super::super::bans::DEFAULT_BAN);
    let targets = book.targets(now, &[], OUTBOUND_PEERS, false);
    assert!(!targets.contains(&seed));
    assert!(targets.contains(&other));
    assert!(book.addresses().is_empty());
    book.flush().unwrap();
    drop(book);
    let reopened = Book::open(path, [1; 32], false, &[seed, other]).unwrap();
    let targets = reopened.targets(now, &[], OUTBOUND_PEERS, false);
    assert!(targets.contains(&seed));
    assert!(targets.contains(&hint));
}

#[test]
fn public_discovery_excludes_special_routes_but_allows_explicit_seeds() {
    for ip in [
        "100.64.0.1",
        "100.127.255.254",
        "198.18.0.1",
        "198.19.255.254",
        "192.0.0.8",
        "192.88.99.1",
        "::ffff:100.64.0.1",
        "::127.0.0.1",
        "64:ff9b::7f00:1",
        "64:ff9b:1::a00:1",
        "100::1",
        "2001::a00:1",
        "2001:2::1",
        "2001:db8::1",
        "2002:7f00:1::1",
        "3fff::1",
        "3fff:fff::1",
        "fc00::1",
        "fe80::1",
        "fec0::1",
    ] {
        let address = SocketAddr::new(ip.parse().unwrap(), 3417);
        let mut book = Book::memory(false);
        assert!(!book.learn(address), "learned {ip}");
        book.seed(address).unwrap();
        assert_eq!(
            book.targets(0, &[], OUTBOUND_PEERS, false),
            vec![crate::network::normalize(address)]
        );
    }
    for ip in [
        "100.63.255.254",
        "100.128.0.1",
        "198.17.255.254",
        "198.20.0.1",
        "192.0.0.9",
        "192.0.0.10",
        "8.8.8.8",
        "::ffff:8.8.8.8",
        "2001:4860:4860::8888",
        "2606:4700:4700::1111",
    ] {
        assert!(routable(SocketAddr::new(ip.parse().unwrap(), 3417)), "{ip}");
    }
}

#[test]
fn reopening_preserves_routable_state_and_rechecks_learned_routes() {
    let dir = tempfile::tempdir().unwrap();

    let default = "188.119.24.7:3417".parse().unwrap();
    let custom = "51.83.197.245:5555".parse().unwrap();
    let private = "127.0.0.1:3417".parse().unwrap();
    let retired = "8.8.0.1:3417".parse().unwrap();
    let known = "8.8.0.2:3417".parse().unwrap();
    let new = "8.8.0.3:3417".parse().unwrap();
    let book = reopen_case(
        &dir.path().join("overrides"),
        (false, &[custom, private, retired]),
        (false, &[default, new]),
        |book| {
            assert!(book.learn(known));
            book.outcome(known, true, crate::unix_now_i64());
        },
    );
    let now = crate::unix_now_i64();
    let targets = book.targets(now, &[], OUTBOUND_PEERS, false);
    for address in [custom, retired, default, new, known] {
        assert!(targets.contains(&address), "missing {address} in {targets:?}");
    }
    assert!(!targets.contains(&private));
    assert_eq!(book.addresses(), vec![known]);
    let stale = now + 86405;
    let stale_targets = book.targets(stale, &[], OUTBOUND_PEERS, false);
    for address in [custom, retired] {
        assert!(
            !stale_targets.contains(&address),
            "retired seed hint did not expire: {address}"
        );
    }
    for address in [default, new, known] {
        assert!(
            stale_targets.contains(&address),
            "missing persistent route {address} in {stale_targets:?}"
        );
    }

    let learned = "100.64.0.1:3417".parse().unwrap();
    let seed = "[2001:db8::1]:3417".parse().unwrap();
    let book = reopen_case(
        &dir.path().join("rechecked"),
        (true, &[seed]),
        (false, &[seed]),
        |book| {
            assert!(book.learn(learned));
        },
    );
    let now = crate::unix_now_i64();
    assert_eq!(
        book.targets(now, &[], OUTBOUND_PEERS, false),
        vec![seed]
    );
    assert!(book.addresses().is_empty());
}

#[test]
fn reopened_full_book_retains_quotas_and_caps_gossip_to_verified_routes() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("pool");
    let seeds = [
        "2.2.2.2:3417".parse().unwrap(),
        "3.3.3.3:3417".parse().unwrap(),
    ];
    let mut book = Book::open(path.clone(), [1; 32], false, &seeds).unwrap();
    let now = crate::unix_now_i64();
    book.outcome(seeds[0], true, now);
    let mut verified = BTreeSet::new();
    for index in 0..MAX_VERIFIED {
        let address = format!("5.{index}.1.1:3417").parse().unwrap();
        assert!(book.learn(address));
        book.outcome(address, true, now);
        verified.insert(address);
    }
    let response = book.addresses();
    assert_eq!(response.len(), MAX_PEER_ADDRESSES);
    assert!(response
        .iter()
        .all(|address| *address == seeds[0] || verified.contains(address)));
    let mut hints = BTreeSet::new();
    for index in 0..MAX_HINTS {
        let address = format!("6.{index}.1.1:3417").parse().unwrap();
        assert!(book.learn(address));
        hints.insert(address);
    }
    let expected: BTreeSet<_> = seeds
        .iter()
        .copied()
        .chain(verified.iter().copied())
        .chain(hints.iter().copied())
        .collect();
    book.flush().unwrap();
    drop(book);

    let book = Book::open(path, [1; 32], false, &seeds).unwrap();
    let now = crate::unix_now_i64();
    let all: BTreeSet<_> = book
        .targets(now, &[], usize::MAX, false)
        .into_iter()
        .collect();
    assert_eq!(all, expected);
    let stale = now + 86405;
    let persistent: BTreeSet<_> = seeds
        .iter()
        .copied()
        .chain(verified.iter().copied())
        .collect();
    let stale_targets: BTreeSet<_> = book
        .targets(stale, &[], usize::MAX, false)
        .into_iter()
        .collect();
    assert_eq!(stale_targets, persistent);
    let advertised = book.addresses();
    assert_eq!(advertised.len(), MAX_PEER_ADDRESSES);
    assert!(advertised
        .iter()
        .all(|address| *address == seeds[0] || verified.contains(address)));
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
    let targets: BTreeSet<SocketAddr> = hostile
        .targets(now, &[], usize::MAX, false)
        .into_iter()
        .collect();
    let expected: BTreeSet<SocketAddr> = (0..MAX_HINTS_PER_SOURCE)
        .map(|subnet| format!("11.{subnet}.1.1:3417").parse().unwrap())
        .collect();
    assert_eq!(targets, expected);
    assert!(hostile.addresses().is_empty());
}

#[test]
fn cooled_failed_replacement_frees_saturated_source_and_subnet() {
    let origin = "8.8.8.8:3417".parse().unwrap();
    let mut book = Book::memory(false);
    let stale = "11.0.1.1:3417".parse().unwrap();
    let unrelated = "11.1.1.1:3417".parse().unwrap();
    let verified = "11.0.1.2:3417".parse().unwrap();
    let replacement = "11.0.1.3:3417".parse().unwrap();
    for subnet in 0..MAX_HINTS_PER_SOURCE {
        let address = format!("11.{subnet}.1.1:3417").parse().unwrap();
        assert!(book.learn_from(address, origin));
    }
    assert!(book.learn(verified));
    let now = crate::unix_now_i64();
    book.outcome(verified, true, now);
    assert!(book.learn("11.0.1.4:3417".parse().unwrap()));
    book.outcome(unrelated, false, now - 10);
    assert!(!book.learn_from(replacement, origin));

    // The only failed hint that could free space in both groups is cooling.
    book.outcome(stale, false, now + 60);
    assert!(!book.learn_from(replacement, origin));
    book.outcome(stale, false, now - 100);
    assert!(book.learn_from(replacement, origin));
    let targets: BTreeSet<SocketAddr> = book
        .targets(now, &[], usize::MAX, false)
        .into_iter()
        .collect();
    let mut expected: BTreeSet<SocketAddr> = (0..MAX_HINTS_PER_SOURCE)
        .map(|subnet| format!("11.{subnet}.1.1:3417").parse().unwrap())
        .collect();
    expected.remove(&stale);
    expected.extend([
        verified,
        "11.0.1.4:3417".parse().unwrap(),
        replacement,
    ]);
    assert_eq!(targets, expected);
    assert!(targets.contains(&unrelated));
    assert!(!targets.contains(&stale));
    assert_eq!(book.addresses(), vec![verified]);

    book.outcome(verified, false, now - 10);
    assert!(!book.learn_from(stale, origin));
    let targets: BTreeSet<SocketAddr> = book
        .targets(crate::unix_now_i64(), &[], usize::MAX, false)
        .into_iter()
        .collect();
    assert!(targets.contains(&verified));
}

#[test]
fn malformed_routing_rows_do_not_recreate_wallet_state() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("pool");
    let mut store =
        crate::storage::Store::open(&path, [1; 32], crate::storage::StorageLimits::default())
            .unwrap();
    store.bind_wallet([7; 33]).unwrap();
    drop(store);
    let sharechain = crate::storage::sharechain::SharechainDb::open(
        &path,
        crate::storage::sharechain::MIN_MAP_BYTES,
        [1; 32],
    )
    .unwrap();
    let runtime = &sharechain;
    runtime
        .replace_peers(&[
            (b"peers/8.8.8.8:3417".to_vec(), b"broken".to_vec()),
            (b"peers/9.9.9.9:3417".to_vec(), vec![7]),
        ])
        .unwrap();
    drop(sharechain);
    let book = Book::open(path.clone(), [1; 32], false, &[]).unwrap();
    assert!(book.known().is_empty());
    drop(book);
    let store =
        crate::storage::Store::open(&path, [1; 32], crate::storage::StorageLimits::default())
            .unwrap();
    assert_eq!(store.wallet_account().unwrap(), Some([7; 33]));
}

#[test]
fn failure_backoff_success_reset_and_quick_reconnect_lifecycle() {
    let peer = "8.8.8.8:3417".parse().unwrap();
    let mut book = Book::memory(false);
    book.seed(peer).unwrap();
    assert!(!book.addresses().contains(&peer));
    book.outcome(peer, true, 99);
    book.outcome(peer, false, 100);
    assert!(!book.addresses().contains(&peer));
    assert!(!book.targets(101, &[], OUTBOUND_PEERS, false).contains(&peer));
    assert!(book.targets(102, &[], OUTBOUND_PEERS, false).contains(&peer));
    book.outcome(peer, true, 102);
    assert!(book.addresses().contains(&peer));
    assert!(book.targets(102, &[], OUTBOUND_PEERS, false).contains(&peer));

    let unverified = "10.0.0.1:3417".parse().unwrap();
    book.seed(unverified).unwrap();
    let now = crate::unix_now_i64();
    book.outcome(peer, true, now);
    book.failed(peer, now, true);
    book.failed(unverified, now, true);
    assert!(book.targets(now + 1, &[], 2, true).contains(&peer));
    assert!(!book.targets(now + 1, &[], 2, true).contains(&unverified));
    assert!(book.targets(now + 2, &[], 2, true).contains(&unverified));
    for _ in 0..MAX_FAILURE_BACKOFF_EXPONENT as usize + 1 {
        book.failed(peer, now, true);
        book.failed(unverified, now, true);
    }
    assert!(book.targets(now + 4, &[], 2, true).contains(&peer));
    assert!(!book.targets(now + 4, &[], 2, true).contains(&unverified));
    assert!(book
        .targets(now + MAX_RETRY_SECONDS, &[], 2, true)
        .contains(&unverified));
    book.failed(peer, now, false);
    assert!(!book
        .targets(now + MAX_RETRY_SECONDS - 1, &[], 2, true)
        .contains(&peer));
    assert!(book
        .targets(now + MAX_RETRY_SECONDS, &[], 2, true)
        .contains(&peer));

    let untested = "9.9.9.9:3417".parse().unwrap();
    assert!(book.learn(untested));
    book.attempted(peer, now);
    book.outcome(peer, true, now);
    book.attempted(peer, now + 1);
    assert_eq!(book.targets(now + 1, &[], 1, true), vec![untested]);
    book.outcome(peer, true, now + 2);
    assert_eq!(book.targets(now + 2, &[], 1, true), vec![peer]);
}

#[test]
fn bootstrap_uses_seeds_and_verified_routes_before_untested_gossip() {
    let seed = "8.8.8.8:3417".parse().unwrap();
    let alternate = "11.0.1.1:3417".parse().unwrap();
    let mut book = Book::memory(false);
    book.seed(seed).unwrap();
    assert!(book.learn_from(alternate, seed));
    let now = crate::unix_now_i64();
    assert_eq!(book.targets(now, &[], 1, true), vec![seed]);
    book.outcome(seed, false, now);
    assert_eq!(book.targets(now + 2, &[], 1, true), vec![alternate]);
    assert_eq!(
        book.targets(now + 2, &[alternate], 1, true),
        vec![seed]
    );

    book.outcome(seed, true, now);
    let second = "9.9.9.9:3417".parse().unwrap();
    book.seed(second).unwrap();
    let verified = "12.0.0.1:3417".parse().unwrap();
    assert!(book.learn(verified));
    book.outcome(verified, true, now);
    for subnet in 1..MAX_HINTS {
        assert!(book.learn(format!("11.{subnet}.1.1:3417").parse().unwrap()));
    }
    let targets = book.targets(now, &[], super::super::OUTBOUND_PENDING, true);
    assert_eq!(targets.len(), super::super::OUTBOUND_PENDING);
    assert!(targets[..2].contains(&seed) && targets[..2].contains(&second));
    assert_eq!(targets[2], verified);
    book.outcome(seed, false, now);
    let targets = book.targets(now, &[], super::super::OUTBOUND_PENDING, true);
    assert_eq!(targets.first(), Some(&second));
    assert!(!targets.contains(&seed));
    book.outcome(second, false, now);
    assert_eq!(book.targets(now + 2, &[], 1, true), vec![verified]);
    book.outcome(verified, false, now);
    let target = book.targets(now + 2, &[], 1, true)[0];
    assert!(![seed, second].contains(&target) && target != verified);
}

impl Book {
    fn open(
        path: std::path::PathBuf,
        pool_id: Id,
        local: bool,
        seeds: &[SocketAddr],
    ) -> Result<Self> {
        let sharechain = crate::storage::sharechain::SharechainDb::open(
            &path,
            crate::storage::sharechain::MIN_MAP_BYTES,
            pool_id,
        )
        .map_err(crate::storage::runtime_error)?;
        Self::from_database(sharechain, local, seeds)
    }

    fn learn(&mut self, addr: SocketAddr) -> bool {
        self.learn_from(addr, addr)
    }

    fn known(&self) -> Vec<SocketAddr> {
        self.peers.keys().copied().collect()
    }

    fn flush(&mut self) -> Result<()> {
        if let Some(snapshot) = self.persistence() {
            let generation = snapshot.write()?;
            self.persisted(generation);
        }
        Ok(())
    }
}
