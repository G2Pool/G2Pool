use super::*;
use crate::network::OUTBOUND_PEERS;

#[test]
fn bans_filter_seed_targets_and_gossip_without_persisting() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("pool");
    let seed: SocketAddr = "8.8.8.8:3417".parse().unwrap();
    let other: SocketAddr = "9.9.9.9:3417".parse().unwrap();
    let mut book = Book::open(path.clone(), [1; 32], false, &[seed, other]).unwrap();
    let now = crate::unix_now_i64();
    book.outcome(seed, true, now);
    book.bans.ban(seed.ip(), super::super::bans::DEFAULT_BAN);
    assert!(!book
        .targets(now, &[], OUTBOUND_PEERS, false)
        .contains(&seed));
    assert!(book
        .targets(now, &[], OUTBOUND_PEERS, false)
        .contains(&other));
    assert!(!book.addresses().contains(&seed));
    book.flush().unwrap();
    drop(book);
    let reopened = Book::open(path, [1; 32], false, &[seed, other]).unwrap();
    assert!(reopened
        .targets(now, &[], OUTBOUND_PEERS, false)
        .contains(&seed));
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
fn startup_overrides_preserve_routable_peers_without_preserving_seed_privileges() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("pool");
    let default = "188.119.24.7:3417".parse().unwrap();
    let custom = "51.83.197.245:5555".parse().unwrap();
    let private = "127.0.0.1:3417".parse().unwrap();
    Book::open(path.clone(), [1; 32], false, &[custom, private])
        .unwrap()
        .flush()
        .unwrap();
    let book = Book::open(path, [1; 32], false, &[default]).unwrap();
    assert!(book.known().contains(&custom));
    assert!(book.known().contains(&default));
    assert!(!book.known().contains(&private));
    assert!(!book.peers[&custom].seed);
    assert!(book.peers[&default].seed);
}

#[test]
fn replacing_resolved_seeds_keeps_verified_old_routes_and_qualifies_new_routes_by_dial() {
    let fixed = "188.119.24.7:3417".parse().unwrap();
    let old = "51.83.197.245:3417".parse().unwrap();
    let unverified = "8.8.8.8:3417".parse().unwrap();
    let new = "9.9.9.9:3417".parse().unwrap();
    let mut book = Book::memory(false);
    for address in [fixed, old, unverified] {
        book.seed(address).unwrap();
    }
    let now = crate::unix_now_i64();
    book.outcome(old, true, now);
    book.set_seeds(BTreeSet::from([fixed, new])).unwrap();

    assert!(book.peers[&fixed].seed);
    assert!(book.peers[&new].seed);
    assert!(!book.peers[&old].seed);
    assert!(!book.peers.contains_key(&unverified));
    assert_eq!(book.addresses(), vec![old]);
    book.outcome(new, true, now);
    assert_eq!(
        book.addresses().into_iter().collect::<BTreeSet<_>>(),
        BTreeSet::from([old, new])
    );
}

#[test]
fn reopening_a_full_book_keeps_seeds_out_of_the_learned_quotas() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("pool");
    let seeds = ["2.2.2.2:3417".parse().unwrap(), "3.3.3.3:3417".parse().unwrap()];
    let mut book = Book::open(path.clone(), [1; 32], false, &seeds).unwrap();
    let now = crate::unix_now_i64();
    book.outcome(seeds[0], true, now);
    for index in 0..MAX_VERIFIED {
        let address = format!("5.{index}.1.1:3417").parse().unwrap();
        assert!(book.learn(address));
        book.outcome(address, true, now);
    }
    for index in 0..MAX_HINTS {
        let address = format!("6.{index}.1.1:3417").parse().unwrap();
        assert!(book.learn(address));
    }
    let expected = book.known();
    book.flush().unwrap();
    drop(book);

    let book = Book::open(path, [1; 32], false, &seeds).unwrap();
    assert_eq!(book.known(), expected);
    assert_eq!(book.learned_count(true), MAX_VERIFIED);
    assert_eq!(book.learned_count(false), MAX_HINTS);
    assert_eq!(book.peers[&seeds[0]].last_success, now);
    assert!(seeds.iter().all(|seed| book.peers[seed].seed));
}

#[test]
fn reopening_keeps_the_old_seed_as_a_hint_beside_a_verified_route() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("pool");
    let old = "8.8.0.1:3417".parse().unwrap();
    let known = "8.8.0.2:3417".parse().unwrap();
    let new = "8.8.0.3:3417".parse().unwrap();
    let mut book = Book::open(path.clone(), [1; 32], false, &[old]).unwrap();
    assert!(book.learn(known));
    book.outcome(known, true, crate::unix_now_i64());
    book.flush().unwrap();
    drop(book);

    let book = Book::open(path, [1; 32], false, &[new]).unwrap();
    assert_eq!(book.known(), vec![old, known, new]);
    assert!(book.peers[&new].seed);
    assert!(book.peers[&known].last_success > 0);
    assert!(!book.peers[&old].seed);
    assert_eq!(book.peers[&old].last_success, 0);
}

#[test]
fn reopened_peer_book_preserves_verified_routes_after_a_clock_correction() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("pool");
    let verified = "8.8.0.1:3417".parse().unwrap();
    let failed = "9.9.0.1:3417".parse().unwrap();
    let now = crate::unix_now_i64();
    let ahead = now + 3_600;
    let mut book = Book::open(path.clone(), [1; 32], false, &[]).unwrap();
    assert!(book.learn(verified));
    assert!(book.learn(failed));
    book.outcome(verified, true, ahead);
    book.outcome(failed, true, now);
    book.outcome(failed, false, ahead);

    // The process can still try an address when its old deadline is
    // farther away than a fresh failure could ever set it.
    assert_eq!(book.targets(now, &[verified], 1, true), vec![failed]);
    book.flush().unwrap();
    drop(book);

    let book = Book::open(path, [1; 32], false, &[]).unwrap();
    let now = crate::unix_now_i64();
    assert_eq!(book.known(), vec![verified, failed]);
    assert_eq!(book.targets(now, &[], 2, true), vec![verified, failed]);
    assert_eq!(book.addresses(), vec![verified]);
    assert!((1..=now).contains(&book.peers[&verified].last_success));
    assert_eq!(book.peers[&failed].failures, 1);
}

#[test]
fn reopening_rechecks_learned_routes_without_removing_configured_seeds() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("pool");
    let learned = "100.64.0.1:3417".parse().unwrap();
    let seed = "[2001:db8::1]:3417".parse().unwrap();
    let mut book = Book::open(path.clone(), [1; 32], true, &[seed]).unwrap();
    assert!(book.learn(learned));
    book.flush().unwrap();
    drop(book);
    let book = Book::open(path, [1; 32], false, &[seed]).unwrap();
    assert_eq!(book.known(), vec![seed]);
}
#[test]
fn hostile_rumours_cannot_gossip_private_routes_or_fence_other_sources() {
    let mut book = Book::memory(false);
    let origin = "8.8.8.8:3417".parse().unwrap();
    for subnet in 0..128 {
        let _ = book.learn_from(format!("11.{subnet}.1.1:3417").parse().unwrap(), origin);
    }
    assert_eq!(book.known().len(), 16);
    assert!(book.addresses().is_empty());
    let honest = "51.83.197.245:3417".parse().unwrap();
    assert!(book.learn_from(honest, "9.9.9.9:3417".parse().unwrap()));
    book.outcome(honest, true, crate::unix_now_i64());
    let private = "127.0.0.1:3417".parse().unwrap();
    book.seed(private).unwrap();
    book.outcome(private, true, crate::unix_now_i64());
    assert_eq!(book.addresses(), vec![honest]);
}

#[test]
fn fresh_hints_can_replace_failed_routes_only_within_the_full_quotas() {
    let mut book = Book::memory(false);
    let origin = "8.8.8.8:3417".parse().unwrap();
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
    book.peers.get_mut(&stale).unwrap().retry = now;
    assert!(book.learn_from(replacement, origin));
    assert!(!book.peers.contains_key(&stale));
    assert!(book.peers.contains_key(&unrelated));
    assert!(!book.source_has_room(route(origin)));
    assert_eq!(book.learned_count(false), MAX_HINTS_PER_SOURCE + 1);
    assert_eq!(book.addresses(), vec![verified]);

    book.outcome(verified, false, now - 10);
    assert!(!book.learn_from(stale, origin));
    assert!(book.peers.contains_key(&verified));
}

#[test]
fn moved_listener_survives_restart_as_a_hint_and_replaces_a_failed_verified_route() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("pool");
    let seed = "11.0.1.9:3417".parse().unwrap();
    let old = "11.0.1.1:3417".parse().unwrap();
    let healthy = "11.0.1.2:3417".parse().unwrap();
    let moved = "11.0.1.1:443".parse().unwrap();
    let now = crate::unix_now_i64();
    let mut book = Book::open(path.clone(), [1; 32], false, &[seed]).unwrap();
    for address in [old, healthy] {
        assert!(book.learn_from(address, seed));
        book.outcome(address, true, now);
    }
    book.outcome(old, false, now);
    assert!(book.learn_from(moved, seed));
    assert!(book.peers.contains_key(&old));
    assert_eq!(book.addresses(), vec![healthy]);
    book.flush().unwrap();
    drop(book);

    let mut book = Book::open(path.clone(), [1; 32], false, &[seed]).unwrap();
    assert_eq!(book.subnet_count(moved, true), MAX_ROUTES_PER_SUBNET);
    assert_eq!(book.subnet_count(moved, false), 1);
    assert_eq!(book.targets(now, &[seed, healthy], 1, true), vec![moved]);
    book.outcome(moved, true, now);
    assert!(!book.peers.contains_key(&old));
    assert_eq!(book.subnet_count(moved, true), MAX_ROUTES_PER_SUBNET);
    assert_eq!(book.subnet_count(moved, false), 0);
    book.flush().unwrap();
    drop(book);

    let book = Book::open(path, [1; 32], false, &[seed]).unwrap();
    assert_eq!(
        book.addresses().into_iter().collect::<BTreeSet<_>>(),
        BTreeSet::from([healthy, moved])
    );
}

#[test]
fn local_discovery_gossips_verified_local_routes_only_when_enabled() {
    let address = "10.0.0.2:3417".parse().unwrap();
    for local in [false, true] {
        let mut book = Book::memory(local);
        book.seed(address).unwrap();
        assert!(book.addresses().is_empty());
        book.outcome(address, true, crate::unix_now_i64());
        assert_eq!(book.addresses().contains(&address), local);
        book.bans.ban(address.ip(), super::super::bans::DEFAULT_BAN);
        assert!(book.addresses().is_empty());
    }
}

#[test]
fn a_full_reply_contains_only_verified_routes_up_to_the_limit() {
    let mut book = Book::memory(false);
    let now = crate::unix_now_i64();
    let saved: BTreeSet<_> = (0..=MAX_PEER_ADDRESSES)
        .map(|index| format!("11.{index}.1.1:3417").parse().unwrap())
        .collect();
    for &address in &saved {
        assert!(book.learn(address));
        book.outcome(address, true, now);
    }
    assert!(book.learn("12.0.1.1:3417".parse().unwrap()));

    let response = book.addresses();
    assert_eq!(response.len(), MAX_PEER_ADDRESSES);
    let response: BTreeSet<_> = response.into_iter().collect();
    assert_eq!(response.len(), MAX_PEER_ADDRESSES);
    assert!(response.is_subset(&saved));
}

#[test]
fn expired_hints_leave_the_routing_set_without_a_restart() {
    let mut book = Book::memory(false);
    let hint = "8.8.8.8:3417".parse().unwrap();
    let seed = "51.83.197.245:3417".parse().unwrap();
    book.learn(hint);
    book.seed(seed).unwrap();
    let heard = book.peers[&hint].heard;
    assert!(book
        .targets(heard, &[], OUTBOUND_PEERS, false)
        .contains(&hint));
    assert!(!book
        .targets(heard + 86401, &[], OUTBOUND_PEERS, false)
        .contains(&hint));
    assert!(book
        .targets(heard + 86401, &[], OUTBOUND_PEERS, false)
        .contains(&seed));
    assert!(book.addresses().is_empty());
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
        &path.with_extension("sharechain"),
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
fn hints_are_dialed_and_require_verification_before_gossip() {
    let mut book = Book::memory(false);
    let peer = "8.8.8.8:3417".parse().unwrap();
    book.learn(peer);
    assert!(book
        .targets(100, &[], OUTBOUND_PEERS, false)
        .contains(&peer));
    assert!(book.addresses().is_empty());
    book.outcome(peer, true, 100);
    assert!(book.addresses().contains(&peer));
}

#[test]
fn verified_routes_are_gossiped() {
    let seed = "8.8.8.8:3417".parse().unwrap();
    let first = "9.9.9.9:3417".parse().unwrap();
    let second = "51.83.197.245:3417".parse().unwrap();
    let rumor = "1.1.1.1:3417".parse().unwrap();
    let now = crate::unix_now_i64();
    let mut center = Book::memory(false);
    for leaf in [first, second] {
        assert!(center.learn_from(leaf, leaf));
    }
    assert!(center.addresses().is_empty());
    assert!(center.learn_from(rumor, first));
    for leaf in [first, second] {
        center.outcome(leaf, true, now);
    }
    assert!(!center.addresses().contains(&rumor));
    let mut leaf = Book::memory(false);
    leaf.seed(seed).unwrap();
    for address in center.addresses() {
        leaf.learn_from(address, seed);
    }
    assert!(leaf
        .targets(now, &[seed, first], 1, false)
        .contains(&second));
}

impl Book {
    fn open(
        path: std::path::PathBuf,
        pool_id: Id,
        local: bool,
        seeds: &[SocketAddr],
    ) -> Result<Self> {
        let sharechain = crate::storage::sharechain::SharechainDb::open(
            &path.with_extension("sharechain"),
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

#[test]
fn failed_connections_back_off_but_successes_have_no_probe_cooldown() {
    let peer = "8.8.8.8:3417".parse().unwrap();
    let mut book = Book::memory(false);
    book.seed(peer).unwrap();
    assert!(!book.addresses().contains(&peer));
    book.outcome(peer, true, 99);
    book.outcome(peer, false, 100);
    assert!(!book.addresses().contains(&peer));
    assert!(!book
        .targets(101, &[], OUTBOUND_PEERS, false)
        .contains(&peer));
    assert!(book
        .targets(102, &[], OUTBOUND_PEERS, false)
        .contains(&peer));
    book.outcome(peer, true, 102);
    assert_eq!(book.peers[&peer].failures, 0);
    assert!(book.addresses().contains(&peer));
    assert!(book
        .targets(102, &[], OUTBOUND_PEERS, false)
        .contains(&peer));
}

#[test]
fn underfilled_reconnect_backoff_is_short_only_for_previously_verified_routes() {
    let verified = "8.8.8.8:3417".parse().unwrap();
    let unverified = "9.9.9.9:3417".parse().unwrap();
    let mut book = Book::memory(false);
    book.seed(verified).unwrap();
    book.seed(unverified).unwrap();
    let now = crate::unix_now_i64();
    book.outcome(verified, true, now);

    for (verified_delay, unverified_delay) in [1, 2, 4, 4, 4, 4, 4, 4, 4]
        .into_iter()
        .zip([2, 4, 8, 16, 32, 64, 128, 256, 256])
    {
        book.failed(verified, now, true);
        book.failed(unverified, now, true);
        assert_eq!(book.peers[&verified].retry, now + verified_delay);
        assert_eq!(book.peers[&unverified].retry, now + unverified_delay);
    }

    book.failed(verified, now, false);
    assert_eq!(book.peers[&verified].retry, now + MAX_RETRY_SECONDS);
}

#[test]
fn busy_probe_yields_briefly_and_preserves_verified_gossip() {
    let verified = "8.8.8.8:3417".parse().unwrap();
    let unverified = "9.9.9.9:3417".parse().unwrap();
    let mut book = Book::memory(false);
    assert!(book.learn(verified));
    assert!(book.learn(unverified));
    let now = crate::unix_now_i64();
    book.outcome(verified, true, now);
    book.seed(unverified).unwrap();
    assert_eq!(book.targets(now, &[], 1, true), vec![unverified]);

    for elapsed in [40, 80, 120, 160] {
        let now = now + elapsed;
        book.attempted(unverified, now);
        book.defer_busy(verified, now);
        book.defer_busy(unverified, now);
        assert!(book.targets(now + 1, &[], 2, true).is_empty());
        assert_eq!(book.targets(now + 2, &[], 2, true), vec![verified, unverified]);
        assert_eq!(book.addresses(), vec![verified]);
    }

    let hint = "11.0.0.1:3417".parse().unwrap();
    assert!(book.learn_from(hint, verified));
    book.attempted(verified, now + 200);
    book.defer_busy(verified, now + 200);
    assert_eq!(
        book.targets(now + 202, &[], 3, true),
        vec![hint, unverified, verified]
    );
}

#[test]
fn bootstrap_uses_seeds_and_verified_routes_before_untested_gossip() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("pool");
    let seeds: [SocketAddr; 2] = [
        "8.8.8.8:3417".parse().unwrap(),
        "9.9.9.9:3417".parse().unwrap(),
    ];
    let verified = "12.0.0.1:3417".parse().unwrap();
    let mut book = Book::open(path.clone(), [1; 32], false, &seeds).unwrap();
    assert!(book.learn(verified));
    book.outcome(verified, true, crate::unix_now_i64());
    for subnet in 0..256 {
        assert!(book.learn(format!("11.{subnet}.1.1:3417").parse().unwrap()));
    }
    book.flush().unwrap();
    drop(book);
    let mut book = Book::open(path, [1; 32], false, &seeds).unwrap();
    assert_eq!(book.known().len(), 259);
    let now = crate::unix_now_i64();
    let targets = book.targets(now, &[], super::super::OUTBOUND_PENDING, true);
    assert_eq!(targets.len(), super::super::OUTBOUND_PENDING);
    assert!(seeds.iter().all(|seed| targets[..2].contains(seed)));
    assert_eq!(targets[2], verified);
    book.outcome(seeds[0], false, now);
    let targets = book.targets(now, &[], super::super::OUTBOUND_PENDING, true);
    assert_eq!(targets.first(), Some(&seeds[1]));
    assert!(!targets.contains(&seeds[0]));
    book.outcome(seeds[1], false, now);
    assert_eq!(book.targets(now + 2, &[], 1, true), vec![verified]);
    book.outcome(verified, false, now);
    let target = book.targets(now + 2, &[], 1, true)[0];
    assert_eq!(book.peers[&target].failures, 0);
    assert_eq!(book.peers[&target].last_success, 0);
}

#[test]
fn configured_seed_gets_its_first_dial_before_diverse_gossip() {
    let connected = "11.0.1.1:3417".parse().unwrap();
    let seed = "11.0.1.2:3417".parse().unwrap();
    let gossip = "12.0.1.1:3417".parse().unwrap();
    let now = crate::unix_now_i64();
    let mut book = Book::memory(false);
    book.seed(seed).unwrap();
    assert!(book.learn_from(gossip, connected));

    for bootstrapping in [false, true] {
        assert_eq!(book.targets(now, &[connected], 1, bootstrapping), vec![seed]);
    }
    book.attempted(seed, now);
    for bootstrapping in [false, true] {
        assert_eq!(book.targets(now, &[connected], 1, bootstrapping), vec![gossip]);
    }
}

#[test]
fn cold_bootstrap_tries_an_alternate_after_a_seed_fails() {
    let mut book = Book::memory(false);
    let seed = "8.8.8.8:3417".parse().unwrap();
    let alternate = "9.9.9.9:3417".parse().unwrap();
    book.seed(seed).unwrap();
    assert!(book.learn_from(alternate, seed));
    let now = crate::unix_now_i64();
    assert_eq!(book.targets(now, &[], 1, true), vec![seed]);

    book.outcome(seed, false, now);
    let after_retry = now + 2;
    assert_eq!(book.targets(after_retry, &[], 1, true), vec![alternate]);
    assert_eq!(book.targets(after_retry, &[alternate], 1, true), vec![seed]);
}

#[test]
fn a_quick_reconnect_restores_verified_bootstrap_priority() {
    let mut book = Book::memory(false);
    let verified = "8.8.8.8:3417".parse().unwrap();
    let untested = "9.9.9.9:3417".parse().unwrap();
    assert!(book.learn(verified));
    assert!(book.learn(untested));
    let now = crate::unix_now_i64();
    book.attempted(verified, now);
    book.outcome(verified, true, now);

    book.attempted(verified, now + 1);
    assert_eq!(book.targets(now + 1, &[], 1, true), vec![untested]);
    book.outcome(verified, true, now + 2);
    assert_eq!(book.targets(now + 2, &[], 1, true), vec![verified]);
}

#[test]
fn established_peers_rotate_through_eligible_dials_after_trying_a_new_seed() {
    let mut book = Book::memory(false);
    let seed = "8.8.8.8:3417".parse().unwrap();
    let known = "9.9.9.9:3417".parse().unwrap();
    let hint = "11.0.1.1:3417".parse().unwrap();
    assert!(book.learn(known));
    assert!(book.learn(hint));
    let now = crate::unix_now_i64();
    book.attempted(known, now - 120);
    book.outcome(known, true, now - 120);
    book.seed(seed).unwrap();

    assert_eq!(book.targets(now, &[], 1, false), vec![seed]);
    book.attempted(seed, now);
    assert_eq!(book.targets(now + 1, &[], 1, false), vec![known]);
    book.attempted(known, now + 1);
    book.outcome(seed, false, now + 1);
    assert_eq!(book.targets(now + 2, &[], 1, false), vec![hint]);
    book.attempted(hint, now + 2);
    assert_eq!(book.targets(now + 3, &[], 1, false), vec![seed]);
}

#[test]
fn outbound_candidates_prefer_unused_networks_and_exclude_connected_ips() {
    let mut book = Book::memory(false);
    let connected: Vec<SocketAddr> = (0..OUTBOUND_PEERS)
        .map(|index| format!("11.{index}.1.1:3417").parse().unwrap())
        .collect();
    for address in &connected {
        book.seed(*address).unwrap();
    }
    let diverse = "12.0.1.1:3417".parse().unwrap();
    let same_network = "11.0.1.2:3417".parse().unwrap();
    let same_ip = "11.0.1.1:3418".parse().unwrap();
    for address in [diverse, same_network, same_ip] {
        book.seed(address).unwrap();
    }
    assert_eq!(book.targets(0, &connected, 1, false), vec![diverse]);
    let connected = &connected[..connected.len() - 1];
    let targets = book.targets(0, connected, 1, false);
    assert_eq!(targets.len(), 1);
    assert!(!connected.contains(&targets[0]));
    assert!(![same_network, same_ip].contains(&targets[0]));
    book.peers.remove(&diverse);
    book.peers.retain(|address, _| {
        connected.contains(address) || *address == same_network || *address == same_ip
    });
    assert_eq!(book.targets(0, connected, 1, false), vec![same_network]);
    book.peers.remove(&same_network);
    assert!(book.targets(0, connected, 1, false).is_empty());
}
