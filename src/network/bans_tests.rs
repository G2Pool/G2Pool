use super::*;

impl IpBans {
    pub(crate) fn ban(&self, ip: IpAddr, duration: Duration) {
        self.ban_at(ip, duration, Instant::now());
    }

    fn ban_at(&self, ip: IpAddr, duration: Duration, now: Instant) {
        self.0.lock().unwrap().ban(ip, duration, now);
    }

    pub(in crate::network) fn pending_violations(&self, ip: IpAddr) -> u8 {
        self.0
            .lock()
            .unwrap()
            .violations
            .get(&ip)
            .map_or(0, |(count, _)| *count)
    }
}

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
    let ip = |n: u64| IpAddr::from([10, 0, (n / 256) as u8, n as u8]);
    for n in 0..=MAX_BANS as u64 {
        bans.ban_at(ip(n), DEFAULT_BAN + Duration::from_nanos(n), now);
    }
    assert!(!bans.contains_at(ip(0), now));
    assert!(bans.contains_at(ip(MAX_BANS as u64), now));
}
