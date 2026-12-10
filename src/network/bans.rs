use std::{
    collections::BTreeMap,
    net::{IpAddr, SocketAddr},
    sync::{Arc, Mutex},
    time::{Duration, Instant},
};

pub(super) const DEFAULT_BAN: Duration = Duration::from_secs(600);
const MAX_BANS: usize = 448;
const PROTOCOL_VIOLATION_WINDOW: Duration = Duration::from_secs(60);
const PROTOCOL_VIOLATION_BAN_THRESHOLD: u8 = 3;
const MAX_PROTOCOL_VIOLATIONS: usize = 448;

fn normalize(ip: IpAddr) -> IpAddr {
    super::normalize(SocketAddr::new(ip, 0)).ip()
}

fn key(ip: IpAddr) -> IpAddr {
    match normalize(ip) {
        IpAddr::V4(ip) => IpAddr::V4(ip),
        IpAddr::V6(ip) => {
            let mut octets = ip.octets();
            octets[8..].fill(0);
            IpAddr::V6(octets.into())
        }
    }
}

#[derive(Clone, Default)]
pub(crate) struct IpBans(Arc<Mutex<BanState>>);

#[derive(Default)]
struct BanState {
    entries: BTreeMap<IpAddr, Instant>,
    violations: BTreeMap<IpAddr, (u8, Instant)>,
}

impl IpBans {
    pub(crate) fn contains(&self, ip: IpAddr) -> bool {
        self.contains_at(ip, Instant::now())
    }

    fn contains_at(&self, ip: IpAddr, now: Instant) -> bool {
        let ip = normalize(ip);
        if ip.is_loopback() {
            return false;
        }
        let mut state = self.0.lock().unwrap_or_else(|e| e.into_inner());
        let entries = &mut state.entries;
        entries.retain(|_, deadline| *deadline > now);
        entries.contains_key(&key(ip))
    }

    #[cfg(test)]
    pub(crate) fn ban(&self, ip: IpAddr, duration: Duration) {
        self.ban_at(ip, duration, Instant::now());
    }

    #[cfg(test)]
    fn ban_at(&self, ip: IpAddr, duration: Duration, now: Instant) {
        self.0.lock().unwrap().ban(ip, duration, now);
    }

    pub(super) fn record_protocol_violation(&self, ip: IpAddr, reason: &str) -> bool {
        let ip = normalize(ip);
        let mut state = self.0.lock().unwrap_or_else(|e| e.into_inner());
        let now = Instant::now();
        let violations = &mut state.violations;
        violations.retain(|_, (_, first)| now.duration_since(*first) < PROTOCOL_VIOLATION_WINDOW);
        let (count, _) = violations.entry(ip).or_insert((0, now));
        *count += 1;
        let count = *count;
        if count >= PROTOCOL_VIOLATION_BAN_THRESHOLD {
            violations.remove(&ip);
            let banned = state.ban(ip, DEFAULT_BAN, now);
            if banned {
                log::warn!("peer {ip}: repeated pool protocol violations ({reason}); IP prefix banned for 600 seconds");
            } else {
                log::warn!("peer {ip}: repeated pool protocol violations ({reason}); connection closed");
            }
            return banned;
        }
        if violations.len() > MAX_PROTOCOL_VIOLATIONS {
            if let Some(oldest) = violations
                .iter()
                .min_by_key(|(address, (_, first))| (*first, **address))
                .map(|(address, _)| *address)
            {
                violations.remove(&oldest);
            }
        }
        log::warn!("peer {ip}: {reason}; connection closed ({count}/{PROTOCOL_VIOLATION_BAN_THRESHOLD})");
        false
    }

    #[cfg(test)]
    pub(super) fn pending_violations(&self, ip: IpAddr) -> u8 {
        self.0
            .lock()
            .unwrap()
            .violations
            .get(&ip)
            .map_or(0, |(count, _)| *count)
    }
}

impl BanState {
    fn ban(&mut self, ip: IpAddr, duration: Duration, now: Instant) -> bool {
        let ip = normalize(ip);
        if ip.is_loopback() || duration.is_zero() {
            return false;
        }
        let Some(deadline) = now.checked_add(duration) else {
            return false;
        };
        let entries = &mut self.entries;
        entries.retain(|_, deadline| *deadline > now);
        let ip = key(ip);
        if entries.len() >= MAX_BANS && !entries.contains_key(&ip) {
            if let Some(oldest) = entries
                .iter()
                .min_by_key(|(ip, end)| (**end, **ip))
                .map(|(ip, _)| *ip)
            {
                entries.remove(&oldest);
            }
        }
        entries
            .entry(ip)
            .and_modify(|end| *end = (*end).max(deadline))
            .or_insert(deadline);
        true
    }
}

#[cfg(test)]
#[path = "bans_tests.rs"]
mod tests;
