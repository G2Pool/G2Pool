use super::*;

fn ban_at(bans: &IpBans, ip: IpAddr, now: Instant) {
    for _ in 0..PROTOCOL_VIOLATION_BAN_THRESHOLD {
        bans.record_at(ip, now);
    }
}

#[test]
fn normalized_prefixes_expiry_extension_and_loopback() {
    let bans = IpBans::default();
    let now = Instant::now();
    let duration = Duration::from_secs(600);
    ban_at(&bans, "::ffff:8.8.8.8".parse().unwrap(), now);
    assert!(bans.contains_at("8.8.8.8".parse().unwrap(), now));
    assert!(!bans.contains_at("8.8.8.9".parse().unwrap(), now));
    ban_at(&bans, "2001:db8:1:2::1".parse().unwrap(), now);
    assert!(bans.contains_at("2001:db8:1:2::ffff".parse().unwrap(), now));
    assert!(!bans.contains_at("2001:db8:1:3::1".parse().unwrap(), now));
    for ip in ["127.0.0.1", "::1", "::ffff:127.0.0.1"] {
        ban_at(&bans, ip.parse().unwrap(), now);
        assert!(!bans.contains_at(ip.parse().unwrap(), now));
    }
    ban_at(
        &bans,
        "8.8.8.8".parse().unwrap(),
        now + Duration::from_secs(1),
    );
    assert!(bans.contains_at("8.8.8.8".parse().unwrap(), now + duration));
    assert!(!bans.contains_at(
        "8.8.8.8".parse().unwrap(),
        now + duration + Duration::from_secs(1)
    ));
}

#[test]
fn full_table_protects_active_bans_and_evicts_warnings() {
    let bans = IpBans::default();
    let now = Instant::now();
    let ip = |n: u64| IpAddr::from([10, 0, (n / 256) as u8, n as u8]);
    for n in 0..MAX_BANS as u64 {
        ban_at(&bans, ip(n), now + Duration::from_nanos(n));
    }
    assert!(!bans.record_at(ip(MAX_BANS as u64), now + Duration::from_secs(1)));
    assert!(bans.contains_at(ip(0), now));
    assert!(!bans.contains_at(ip(MAX_BANS as u64), now));

    // A sub-threshold warning is evicted to make room when the table is full.
    let bans = IpBans::default();
    for n in 0..(MAX_BANS - 1) as u64 {
        ban_at(&bans, ip(n), now + Duration::from_nanos(n));
    }
    let warning = ip(MAX_BANS as u64);
    assert!(!bans.record_at(warning, now));
    ban_at(&bans, ip(MAX_BANS as u64 + 1), now + Duration::from_secs(1));
    assert!(bans.contains_at(ip(0), now));
    assert!(bans.contains_at(ip(MAX_BANS as u64 + 1), now));
}
