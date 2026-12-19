use std::{
    collections::BTreeMap,
    net::{IpAddr, SocketAddr},
    sync::{Arc, Mutex},
    time::{Duration, Instant},
};

const DEFAULT_BAN: Duration = Duration::from_secs(600);
const MAX_BANS: usize = 256;
const PROTOCOL_VIOLATION_WINDOW: Duration = Duration::from_secs(60);
const PROTOCOL_VIOLATION_BAN_THRESHOLD: u8 = 3;

fn key(ip: IpAddr) -> IpAddr {
    match super::normalize(SocketAddr::new(ip, 0)).ip() {
        IpAddr::V4(ip) => IpAddr::V4(ip),
        IpAddr::V6(ip) if ip.is_loopback() => IpAddr::V6(ip),
        IpAddr::V6(ip) => {
            let mut octets = ip.octets();
            octets[8..].fill(0);
            IpAddr::V6(octets.into())
        }
    }
}

struct Entry {
    count: u8,
    expires: Instant,
}

#[derive(Clone, Default)]
pub(crate) struct IpBans(Arc<Mutex<BTreeMap<IpAddr, Entry>>>);

impl IpBans {
    pub(crate) fn contains(&self, ip: IpAddr) -> bool {
        self.contains_at(ip, Instant::now())
    }

    fn contains_at(&self, ip: IpAddr, now: Instant) -> bool {
        let ip = key(ip);
        !ip.is_loopback()
            && self
                .0
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .get(&ip)
                .is_some_and(|entry| {
                    entry.count >= PROTOCOL_VIOLATION_BAN_THRESHOLD && entry.expires > now
                })
    }

    pub(super) fn record_protocol_violation(&self, ip: IpAddr, reason: &str) -> bool {
        let banned = self.record_at(ip, Instant::now());
        if banned {
            log::warn!("peer {ip}: repeated pool protocol violations ({reason}); IP prefix banned for 600 seconds");
        } else {
            log::warn!("peer {ip}: {reason}; connection closed");
        }
        banned
    }

    fn record_at(&self, ip: IpAddr, now: Instant) -> bool {
        let ip = key(ip);
        if ip.is_loopback() {
            return false;
        }
        let mut entries = self.0.lock().unwrap_or_else(|e| e.into_inner());
        entries.retain(|_, entry| entry.expires > now);
        if entries.len() == MAX_BANS && !entries.contains_key(&ip) {
            // Prefer to drop expiring warnings before any active ban.
            let oldest = entries
                .iter()
                .min_by_key(|(_, entry)| {
                    (
                        entry.count >= PROTOCOL_VIOLATION_BAN_THRESHOLD,
                        entry.expires,
                    )
                })
                .map(|(ip, _)| *ip)
                .expect("full ban table");
            entries.remove(&oldest);
        }
        let entry = entries.entry(ip).or_insert(Entry {
            count: 0,
            expires: now + PROTOCOL_VIOLATION_WINDOW,
        });
        if entry.count < PROTOCOL_VIOLATION_BAN_THRESHOLD {
            entry.count += 1;
        }
        if entry.count == PROTOCOL_VIOLATION_BAN_THRESHOLD {
            entry.expires = entry.expires.max(now + DEFAULT_BAN);
            true
        } else {
            false
        }
    }
}

#[cfg(test)]
#[path = "bans_tests.rs"]
mod tests;
