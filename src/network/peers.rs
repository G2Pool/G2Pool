use super::wire::MAX_PEER_ADDRESSES;
use crate::{codec::Id, Error, Result};
use serde::{Deserialize, Serialize};
use std::{
    cmp::Reverse,
    collections::{BTreeMap, BTreeSet},
    net::{IpAddr, SocketAddr},
    sync::{Arc, RwLock},
};
pub(crate) const MAX_SEEDS: usize = 64;
const MAX_VERIFIED: usize = 128;
const MAX_HINTS: usize = 256;
const MAX_HINTS_PER_SOURCE: usize = 16;
const BUSY_RETRY_SECONDS: i64 = 2;
const MAX_VERIFIED_BACKOFF_EXPONENT: u8 = 2;
const MAX_FAILURE_BACKOFF_EXPONENT: u8 = 8;
const MAX_RETRY_SECONDS: i64 = 1 << MAX_FAILURE_BACKOFF_EXPONENT;
// Apply the subnet limit independently to verified routes and hints.
const MAX_ROUTES_PER_SUBNET: usize = 2;

pub(crate) fn validate_seed(addr: SocketAddr) -> Result<SocketAddr> {
    let addr = crate::network::normalize(addr);
    if addr.port() == 0 || addr.ip().is_unspecified() || addr.ip().is_multicast() {
        return Err(Error::Invalid("seed address"));
    }
    Ok(addr)
}

pub(crate) fn validate_seeds(seeds: impl IntoIterator<Item = SocketAddr>) -> Result<Vec<SocketAddr>> {
    let mut distinct = BTreeSet::new();
    for seed in seeds {
        distinct.insert(validate_seed(seed)?);
        if distinct.len() > MAX_SEEDS {
            return Err(Error::Capacity("peer seeds"));
        }
    }
    Ok(distinct.into_iter().collect())
}
#[derive(Debug, Clone, Serialize, Deserialize)]
struct Peer {
    heard: i64,
    source: [u8; 7],
    #[serde(skip)]
    seed: bool,
    #[serde(skip)]
    last_attempt: Option<i64>,
    // A verified outbound state exchange qualifies this route for durable gossip.
    last_success: i64,
    retry: i64,
    failures: u8,
}

impl Peer {
    fn retry_beyond_backoff(&self, now: i64) -> bool {
        self.retry > now.saturating_add(MAX_RETRY_SECONDS)
    }

    fn retry_due(&self, now: i64) -> bool {
        self.retry <= now || self.retry_beyond_backoff(now)
    }

    fn restore(&mut self, now: i64) -> bool {
        let reset_retry = self.retry_beyond_backoff(now);
        let observations = [&mut self.heard, &mut self.last_success];
        if self.retry < 0 || observations.iter().any(|time| **time < 0) {
            return false;
        }
        if reset_retry || observations.iter().any(|time| **time > now) {
            // Preserve locally observed routes across wall-clock corrections.
            for time in observations {
                *time = (*time).min(now);
            }
            self.retry = now;
        }
        self.fresh(now)
    }

    fn fresh(&self, now: i64) -> bool {
        self.seed
            || now.saturating_sub(self.heard.max(self.last_success))
                <= if self.last_success == 0 {
                    86400
                } else {
                    30 * 86400
                }
    }
}
pub struct Book {
    generation: u64,
    saved: u64,
    local: bool,
    database: Option<crate::storage::sharechain::SharechainDb>,
    peers: BTreeMap<SocketAddr, Peer>,
    pub(crate) bans: super::bans::IpBans,
}
pub type SharedBook = Arc<RwLock<Book>>;

pub(crate) fn route(addr: SocketAddr) -> [u8; 7] {
    let addr = crate::network::normalize(addr);
    match addr.ip() {
        IpAddr::V4(ip) => {
            let b = ip.octets();
            [0, b[0], b[1], 0, 0, 0, 0]
        }
        IpAddr::V6(ip) => {
            let b = ip.octets();
            [1, b[0], b[1], b[2], b[3], b[4], b[5]]
        }
    }
}

fn routable(addr: SocketAddr) -> bool {
    match addr.ip() {
        IpAddr::V4(ip) => {
            let [a, b, c, d] = ip.octets();
            !ip.is_private()
                && !ip.is_loopback()
                && !ip.is_link_local()
                && !ip.is_unspecified()
                && !ip.is_multicast()
                && !ip.is_broadcast()
                && !ip.is_documentation()
                && a != 0
                && a < 240
                && !(a == 100 && (64..=127).contains(&b))
                && !(a == 198 && (18..=19).contains(&b))
                && !(a == 192 && b == 0 && c == 0 && ![9, 10].contains(&d))
                && !(a == 192 && b == 88 && c == 99)
        }
        IpAddr::V6(ip) => {
            if let Some(mapped) = ip.to_ipv4_mapped() {
                return routable(SocketAddr::new(IpAddr::V4(mapped), addr.port()));
            }
            let segments = ip.segments();
            segments[0] & 0xe000 == 0x2000
                && !(segments[0] == 0x2001 && segments[1] < 0x0200)
                && !(segments[0] == 0x2001 && segments[1] == 0x0db8)
                && segments[0] != 0x2002
                && !(segments[0] == 0x3fff && segments[1] & 0xf000 == 0)
        }
    }
}
impl Book {
    pub fn memory(local: bool) -> Self {
        Self {
            generation: 1,
            saved: 0,
            local,
            database: None,
            peers: BTreeMap::new(),
            bans: super::bans::IpBans::default(),
        }
    }

    fn from_database(
        sharechain: crate::storage::sharechain::SharechainDb,
        local: bool,
        seeds: &[SocketAddr],
    ) -> Result<Self> {
        let seeds = validate_seeds(seeds.iter().copied())?;
        let rows = sharechain
            .read_peers()
            .map_err(crate::storage::runtime_error)?;
        let mut book = Self::memory(local);
        book.database = Some(sharechain);
        for &seed in &seeds {
            book.seed(seed)?;
        }
        let now = crate::unix_now_i64();
        let mut learned = Vec::new();
        for (key, bytes) in rows {
            let Ok(text) = std::str::from_utf8(key.strip_prefix(b"peers/").unwrap_or_default())
            else {
                continue;
            };
            let Ok(address) = text.parse::<SocketAddr>() else {
                continue;
            };
            let address = crate::network::normalize(address);
            let Ok(mut peer) = serde_json::from_slice::<Peer>(&bytes) else {
                continue;
            };
            peer.seed = seeds.binary_search(&address).is_ok();
            if !peer.restore(now) {
                continue;
            }
            if peer.seed {
                book.peers.insert(address, peer);
            } else if learnable(address, local) {
                learned.push((address, peer));
            }
        }
        // Prefer verified, recently observed peers within each quota.
        learned.sort_unstable_by_key(|(address, peer)| {
            (
                peer.last_success == 0,
                peer.failures != 0,
                Reverse(peer.last_success),
                Reverse(peer.heard.max(peer.last_success)),
                *address,
            )
        });
        for (address, peer) in learned {
            let verified = peer.last_success != 0;
            if book.peers.contains_key(&address) || !book.subnet_has_room(address, verified) {
                continue;
            }
            if verified && book.learned_count(true) < MAX_VERIFIED
                || !verified
                    && book.learned_count(false) < MAX_HINTS
                    && book.source_has_room(peer.source)
            {
                book.peers.insert(address, peer);
            }
        }

        Ok(book)
    }
    pub fn open_store(
        store: &crate::storage::Store,
        pool_id: Id,
        local: bool,
        seeds: &[SocketAddr],
    ) -> Result<Self> {
        if store.pool_id() != pool_id {
            return Err(Error::Invalid("peer database identity"));
        }
        Self::from_database(store.database(), local, seeds)
    }
    pub fn seed(&mut self, addr: SocketAddr) -> Result<()> {
        let addr = validate_seed(addr)?;
        if !self.peers.get(&addr).is_some_and(|p| p.seed)
            && self.peers.values().filter(|p| p.seed).count() >= MAX_SEEDS
        {
            return Err(Error::Capacity("peer seeds"));
        }
        self.peers
            .entry(addr)
            .and_modify(|p| {
                if !p.seed {
                    p.seed = true;
                    p.last_attempt = None;
                }
            })
            .or_insert(Peer {
                heard: crate::unix_now_i64(),
                source: route(addr),
                seed: true,
                last_attempt: None,
                last_success: 0,
                retry: 0,
                failures: 0,
            });
        self.changed();
        Ok(())
    }
    pub(super) fn set_seeds(&mut self, seeds: BTreeSet<SocketAddr>) -> Result<()> {
        let seeds: BTreeSet<_> = validate_seeds(seeds)?.into_iter().collect();
        let mut retired = Vec::new();
        self.peers.retain(|&address, peer| {
            let keep = !peer.seed || seeds.contains(&address);
            if !keep {
                retired.push((address, peer.clone()));
            }
            keep
        });
        if !retired.is_empty() {
            self.changed();
        }
        for address in seeds {
            if !self.peers.get(&address).is_some_and(|peer| peer.seed) {
                self.seed(address)?;
            }
        }
        let now = crate::unix_now_i64();
        for (address, mut peer) in retired {
            peer.seed = false;
            if peer.last_success != 0
                && peer.fresh(now)
                && learnable(address, self.local)
                && self.subnet_has_room(address, true)
                && self.learned_count(true) < MAX_VERIFIED
            {
                self.peers.insert(address, peer);
            }
        }
        Ok(())
    }
    fn learned_count(&self, verified: bool) -> usize {
        self.peers
            .values()
            .filter(|peer| !peer.seed && (peer.last_success != 0) == verified)
            .count()
    }
    fn subnet_count(&self, address: SocketAddr, verified: bool) -> usize {
        let subnet = route(address);
        self.peers
            .iter()
            .filter(|(addr, peer)| {
                !peer.seed && (peer.last_success != 0) == verified && route(**addr) == subnet
            })
            .count()
    }
    fn subnet_has_room(&self, address: SocketAddr, verified: bool) -> bool {
        self.subnet_count(address, verified) < MAX_ROUTES_PER_SUBNET
    }
    fn source_has_room(&self, source: [u8; 7]) -> bool {
        self.peers
            .values()
            .filter(|peer| peer.source == source && peer.last_success == 0 && !peer.seed)
            .count() < MAX_HINTS_PER_SOURCE
    }
    pub fn learn_from(&mut self, addr: SocketAddr, from: SocketAddr) -> bool {
        let addr = crate::network::normalize(addr);
        let origin = route(from);
        let now = crate::unix_now_i64();
        self.expire(now);
        if !learnable(addr, self.local) || self.peers.contains_key(&addr) {
            return false;
        }
        let source_full = !self.source_has_room(origin);
        let subnet_full = !self.subnet_has_room(addr, false);
        let replace_failed_only = source_full || subnet_full;
        if replace_failed_only || self.learned_count(false) >= MAX_HINTS {
            let subnet = route(addr);
            // A new hint may replace a failed, cooled hint if removing it
            // frees room in each saturated group. Keep every verified route.
            let Some(victim) = self
                .peers
                .iter()
                .filter(|(_, p)| !p.seed && p.last_success == 0)
                .filter(|(address, p)| {
                    (!source_full || p.source == origin)
                        && (!subnet_full || route(**address) == subnet)
                        && (!replace_failed_only || p.failures > 0 && p.retry_due(now))
                })
                .min_by_key(|(a, p)| (Reverse(p.failures), p.heard, **a))
                .map(|(a, _)| *a)
            else {
                return false;
            };
            self.peers.remove(&victim);
        }
        self.peers.insert(
            addr,
            Peer {
                heard: now,
                source: origin,
                seed: false,
                last_attempt: None,
                last_success: 0,
                retry: 0,
                failures: 0,
            },
        );
        self.changed();
        true
    }
    pub fn addresses(&self) -> Vec<SocketAddr> {
        let now = crate::unix_now_i64();
        let shareable = |address: SocketAddr| {
            learnable(address, self.local) && !self.bans.contains(address.ip())
        };
        let mut addresses: Vec<_> = self
            .peers
            .iter()
            .filter(|(addr, p)| {
                p.last_success > 0 && p.failures == 0 && p.fresh(now) && shareable(**addr)
            })
            .map(|(addr, _)| *addr)
            .collect();
        use rand::seq::SliceRandom;
        addresses.shuffle(&mut rand::rng());
        addresses.truncate(MAX_PEER_ADDRESSES);
        addresses
    }
    pub fn targets(
        &self,
        now: i64,
        outbound: &[SocketAddr],
        available: usize,
        bootstrapping: bool,
    ) -> Vec<SocketAddr> {
        if available == 0 {
            return Vec::new();
        }
        let mut ips: BTreeSet<_> = outbound
            .iter()
            .map(|address| crate::network::normalize(*address).ip())
            .collect();
        let mut routes: BTreeSet<_> = outbound.iter().map(|address| route(*address)).collect();
        let mut peers: Vec<_> = self
            .peers
            .iter()
            .filter(|(addr, p)| {
                p.retry_due(now)
                    && p.fresh(now)
                    && !ips.contains(&addr.ip())
                    && !self.bans.contains(addr.ip())
            })
            .map(|(address, _)| *address)
            .collect();
        use rand::seq::SliceRandom;
        peers.shuffle(&mut rand::rng());
        let first_seed = |address: &SocketAddr| {
            let peer = &self.peers[address];
            peer.seed && peer.last_attempt.is_none() && peer.failures == 0
        };
        if bootstrapping {
            // Try seeds first once. Then prefer known working routes and give
            // untried alternatives a turn before retrying busy listeners.
            peers.sort_by_key(|address| {
                let peer = &self.peers[address];
                let verified = peer.last_success > 0
                    && peer.last_attempt.is_none_or(|attempt| peer.last_success >= attempt);
                (
                    !first_seed(address),
                    peer.failures != 0,
                    !verified,
                    peer.last_attempt.map(|attempt| attempt.min(now)),
                )
            });
        } else {
            // Give a newly configured seed a first dial. Then rotate through
            // eligible routes so a stream of newer hints cannot keep older
            // routes waiting behind repeated random probes.
            peers.sort_by_key(|address| {
                let peer = &self.peers[address];
                (!first_seed(address), peer.last_attempt.unwrap_or(peer.heard).min(now))
            });
        }
        // Give untried seeds an attempt even when gossip offers routes in
        // unused subnets. Diversity still orders each group of dials.
        let (first, rest) = peers.split_at(peers.partition_point(first_seed));
        let mut targets = Vec::new();
        for (peers, diverse) in [(first, true), (first, false), (rest, true), (rest, false)] {
            for address in peers {
                if ips.contains(&address.ip()) || (diverse && routes.contains(&route(*address))) {
                    continue;
                }
                targets.push(*address);
                ips.insert(address.ip());
                routes.insert(route(*address));
                if targets.len() == available {
                    return targets;
                }
            }
        }
        targets
    }
    pub(super) fn attempted(&mut self, addr: SocketAddr, now: i64) {
        if let Some(peer) = self.peers.get_mut(&crate::network::normalize(addr)) {
            peer.last_attempt = Some(now);
        }
    }
    pub(super) fn defer_busy(&mut self, addr: SocketAddr, now: i64) {
        if let Some(peer) = self.peers.get_mut(&crate::network::normalize(addr)) {
            // Free the slot for another route while the listener is busy.
            peer.retry = now.saturating_add(BUSY_RETRY_SECONDS);
            self.changed();
        }
    }

    pub fn outcome(&mut self, addr: SocketAddr, success: bool, now: i64) {
        if !success {
            self.failed(addr, now, false);
            return;
        }
        let addr = crate::network::normalize(addr);
        let Some(peer) = self.peers.get_mut(&addr) else {
            return;
        };
        let newly_verified = !peer.seed && peer.last_success == 0;
        // Bootstrap ranking checks whether the latest dial qualified.
        let persist = peer.last_success == 0
            || peer.failures != 0
            || peer
                .last_attempt
                .is_some_and(|attempt| peer.last_success < attempt && attempt <= now)
            || now.saturating_sub(peer.last_success) >= 30;
        peer.failures = 0;
        peer.retry = now;
        if !persist {
            return;
        }
        peer.last_success = now;
        if newly_verified {
            let subnet = route(addr);
            let subnet_full = self.subnet_count(addr, true) > MAX_ROUTES_PER_SUBNET;
            if subnet_full || self.learned_count(true) > MAX_VERIFIED {
                let victim = self
                    .peers
                    .iter()
                    .filter(|(_, p)| !p.seed && p.last_success != 0)
                    .filter(|(a, _)| !subnet_full || route(**a) == subnet)
                    .min_by_key(|(a, p)| (p.failures == 0, p.last_success, **a))
                    .map(|(a, _)| *a)
                    .expect("verified route quota exceeded");
                self.peers.remove(&victim);
            }
        }
        self.changed();
    }

    pub(super) fn failed(&mut self, addr: SocketAddr, now: i64, underfilled: bool) {
        let Some(peer) = self.peers.get_mut(&crate::network::normalize(addr)) else {
            return;
        };
        peer.failures = peer.failures.saturating_add(1);
        let exponent = if underfilled && peer.last_success != 0 {
            (peer.failures - 1).min(MAX_VERIFIED_BACKOFF_EXPONENT)
        } else {
            peer.failures.min(MAX_FAILURE_BACKOFF_EXPONENT)
        };
        peer.retry = now.saturating_add(1i64 << exponent);
        self.changed();
    }
    fn changed(&mut self) {
        self.generation = self.generation.saturating_add(1);
    }
    pub fn expire(&mut self, now: i64) {
        let previous = self.peers.len();
        self.peers.retain(|_, peer| peer.fresh(now));
        if self.peers.len() != previous {
            self.changed();
        }
    }
    pub fn persistence(&self) -> Option<Persistence> {
        if self.generation == self.saved {
            return None;
        }
        Some(Persistence {
            database: self.database.clone()?,
            generation: self.generation,
            peers: self.peers.clone(),
        })
    }
    pub fn persisted(&mut self, generation: u64) {
        self.saved = self.saved.max(generation);
    }
}

pub struct Persistence {
    database: crate::storage::sharechain::SharechainDb,
    generation: u64,
    peers: BTreeMap<SocketAddr, Peer>,
}
impl Persistence {
    pub fn write(self) -> Result<u64> {
        let runtime = &self.database;
        let mut desired = Vec::with_capacity(self.peers.len());
        for (address, peer) in self.peers {
            let endpoint = address.to_string();
            let record = serde_json::to_vec(&peer)?;
            let mut key = b"peers/".to_vec();
            key.extend_from_slice(endpoint.as_bytes());
            desired.push((key, record));
        }
        runtime
            .replace_peers(&desired)
            .map_err(crate::storage::runtime_error)?;
        Ok(self.generation)
    }
}

fn learnable(addr: SocketAddr, local: bool) -> bool {
    addr.port() != 0
        && (local || routable(addr))
        && !addr.ip().is_unspecified()
        && !addr.ip().is_multicast()
}

#[cfg(test)]
#[path = "peers_tests.rs"]
mod tests;
