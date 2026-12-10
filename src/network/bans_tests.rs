use super::*;

#[test]
fn normalized_prefixes_expiry_extension_and_loopback() {
    let bans = IpBans::default();
    let now = Instant::now();
    let duration = Duration::from_secs(600);
    bans.ban_at("::ffff:8.8.8.8".parse().unwrap(), duration, now);
    assert!(bans.contains_at("8.8.8.8".parse().unwrap(), now));
    assert!(!bans.contains_at("8.8.8.9".parse().unwrap(), now));
    bans.ban_at("2001:db8:1:2::1".parse().unwrap(), duration, now);
    assert!(bans.contains_at("2001:db8:1:2::ffff".parse().unwrap(), now));
    assert!(!bans.contains_at("2001:db8:1:3::1".parse().unwrap(), now));
    for ip in ["127.0.0.1", "::1", "::ffff:127.0.0.1"] {
        bans.ban_at(ip.parse().unwrap(), duration, now);
        assert!(!bans.contains_at(ip.parse().unwrap(), now));
    }
    bans.ban_at("8.8.8.8".parse().unwrap(), Duration::from_secs(1), now);
    assert!(bans.contains_at("8.8.8.8".parse().unwrap(), now + Duration::from_secs(599)));
    assert!(!bans.contains_at("8.8.8.8".parse().unwrap(), now + duration));
    assert!(!IpBans::default().contains("8.8.8.8".parse().unwrap()));
}

#[test]
fn protocol_violations_report_active_bans_and_exempt_loopback() {
    let bans = IpBans::default();
    let ip = "8.8.8.8".parse().unwrap();
    let mapped = "::ffff:8.8.8.8".parse().unwrap();
    assert!(!bans.record_protocol_violation(ip, "malformed handshake"));
    assert!(!bans.record_protocol_violation(mapped, "malformed handshake"));
    assert!(bans.record_protocol_violation(ip, "malformed handshake"));
    assert!(bans.contains(mapped));
    assert_eq!(bans.pending_violations(ip), 0);

    for loopback in ["127.0.0.1", "::1", "::ffff:127.0.0.1"] {
        let loopback = loopback.parse().unwrap();
        for _ in 0..PROTOCOL_VIOLATION_BAN_THRESHOLD {
            assert!(!bans.record_protocol_violation(loopback, "malformed handshake"));
        }
        assert!(!bans.contains(loopback));
    }
}

#[test]
fn full_table_remains_bounded_and_accepts_new_bans() {
    let bans = IpBans::default();
    let now = Instant::now();
    for n in 0..MAX_BANS + 1 {
        bans.ban_at(
            IpAddr::from([10, 0, (n / 256) as u8, n as u8]),
            DEFAULT_BAN,
            now,
        );
    }
    assert_eq!(bans.0.lock().unwrap().entries.len(), MAX_BANS);
    assert!(bans.contains_at(IpAddr::from([10, 0, 1, 192]), now));
}
