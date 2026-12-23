use super::wire::MAX_PEER_ADDRESSES;
use crate::{codec::Id, storage::Store, Error, Result};
use grin_util::RwLock;
use rand::seq::SliceRandom;
use serde::{Deserialize, Serialize};
use std::{
    cmp::Reverse,
    collections::{BTreeMap, BTreeSet},
    net::{IpAddr, SocketAddr},
    sync::Arc,
};
pub(crate) const MAX_SEEDS: usize = 64;
const MAX_PEERS: usize = 256;
const MAX_HINTS_PER_SOURCE: usize = 16;
const MAX_FAILURE_BACKOFF_EXPONENT: u8 = 8;
const MAX_UNVERIFIED_FAILURE_BACKOFF_EXPONENT: u8 = 10;
const MAX_ROUTES_PER_SUBNET: usize = 2;

pub(crate) fn validate_seed(addr: SocketAddr) -> Result<SocketAddr> {
    let addr = crate::network::normalize(addr);
    if addr.port() == 0 || addr.ip().is_unspecified() || addr.ip().is_multicast() {
        return Err(Error::Invalid("seed address"));
    }
    Ok(addr)
}

pub(crate) fn validate_seeds(
    seeds: impl IntoIterator<Item = SocketAddr>,
) -> Result<Vec<SocketAddr>> {
    let mut distinct = BTreeSet::new();
    for seed in seeds {
        let seed = validate_seed(seed)?;
        if distinct.insert(seed)
            && distinct
                .iter()
                .filter(|&&addr| route(addr) == route(seed))
                .count()
                > MAX_ROUTES_PER_SUBNET
        {
            return Err(Error::Capacity("peer seed subnet"));
        }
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
    local: bool,
    store: Option<Store>,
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
    let ip = super::normalize(addr).ip();
    !ip.is_loopback()
        && !ip.is_multicast()
        && !ip.is_unspecified()
        && match ip {
            IpAddr::V4(ip) => !ip.is_private() && !ip.is_link_local() && !ip.is_broadcast(),
            IpAddr::V6(ip) => !ip.is_unique_local() && !ip.is_unicast_link_local(),
        }
}
impl Book {
    pub fn memory(local: bool) -> Self {
        Self {
            local,
            store: None,
            peers: BTreeMap::new(),
            bans: super::bans::IpBans::default(),
        }
    }

    pub fn open_store(
        store: &Store,
        pool_id: Id,
        local: bool,
        seeds: &[SocketAddr],
    ) -> Result<Self> {
        if store.pool_id() != pool_id {
            return Err(Error::Invalid("peer database identity"));
        }
        let seeds = validate_seeds(seeds.iter().copied())?;
        let bytes = store.reader().read_peers()?.unwrap_or_default();
        let records: BTreeMap<SocketAddr, Peer> =
            serde_json::from_slice(&bytes).unwrap_or_default();
        let mut book = Self::memory(local);
        book.store = Some(store.clone());
        let now = crate::unix_now_i64();
        for seed in seeds {
            book.seed(seed)?;
        }
        let mut records: Vec<_> = records.into_iter().collect();
        records.sort_unstable_by_key(|(_, peer)| (Reverse(peer.last_success), Reverse(peer.heard)));
        for (addr, mut peer) in records {
            let addr = super::normalize(addr);
            peer.seed = book.peers.get(&addr).is_some_and(|peer| peer.seed);
            if peer.seed
                || (book.peers.len() < MAX_PEERS
                    && peer.fresh(now)
                    && learnable(addr, local)
                    && book.subnet_count(addr) < MAX_ROUTES_PER_SUBNET
                    && (peer.last_success != 0 || book.source_has_room(peer.source)))
            {
                book.peers.insert(addr, peer);
            }
        }
        Ok(book)
    }
    pub fn seed(&mut self, addr: SocketAddr) -> Result<()> {
        let addr = validate_seed(addr)?;
        if self.is_seed(addr) {
            return Ok(());
        }
        if self.peers.values().filter(|peer| peer.seed).count() >= MAX_SEEDS {
            return Err(Error::Capacity("peer seeds"));
        }
        if self
            .peers
            .iter()
            .filter(|(address, peer)| peer.seed && route(**address) == route(addr))
            .count()
            >= MAX_ROUTES_PER_SUBNET
        {
            return Err(Error::Capacity("peer seed subnet"));
        }
        if !self.peers.contains_key(&addr) && self.peers.len() >= MAX_PEERS {
            let victim = self
                .peers
                .iter()
                .filter(|(_, peer)| !peer.seed)
                .min_by_key(|(_, peer)| (peer.last_success != 0, peer.heard))
                .map(|(&address, _)| address)
                .ok_or(Error::Capacity("peer book"))?;
            self.peers.remove(&victim);
        }
        self.peers
            .entry(addr)
            .and_modify(|peer| {
                peer.seed = true;
                peer.last_attempt = None;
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
        Ok(())
    }

    pub(super) fn is_seed(&self, addr: SocketAddr) -> bool {
        self.peers
            .get(&super::normalize(addr))
            .is_some_and(|peer| peer.seed)
    }

    pub(super) fn contains(&self, addr: SocketAddr) -> bool {
        self.peers.contains_key(&super::normalize(addr))
    }

    pub(super) fn has_verified(&self) -> bool {
        let now = crate::unix_now_i64();
        self.peers
            .values()
            .any(|peer| peer.last_success > 0 && peer.failures == 0 && peer.fresh(now))
    }

    fn subnet_count(&self, address: SocketAddr) -> usize {
        let subnet = route(address);
        self.peers
            .keys()
            .filter(|addr| route(**addr) == subnet)
            .count()
    }

    fn source_has_room(&self, source: [u8; 7]) -> bool {
        self.peers
            .values()
            .filter(|peer| peer.source == source && peer.last_success == 0 && !peer.seed)
            .count()
            < MAX_HINTS_PER_SOURCE
    }
    pub fn learn_from(&mut self, addr: SocketAddr, from: SocketAddr) -> bool {
        let addr = crate::network::normalize(addr);
        let origin = route(from);
        let now = crate::unix_now_i64();
        self.expire(now);
        if !learnable(addr, self.local) || self.peers.contains_key(&addr) {
            return false;
        }
        if !self.source_has_room(origin) || self.subnet_count(addr) >= MAX_ROUTES_PER_SUBNET {
            return false;
        }
        if self.peers.len() >= MAX_PEERS {
            let Some(victim) = self
                .peers
                .iter()
                .filter(|(_, peer)| !peer.seed && (peer.last_success == 0 || peer.failures >= 3))
                .max_by_key(|(_, peer)| {
                    (
                        peer.last_success == 0,
                        peer.failures,
                        Reverse(peer.last_success.max(peer.heard)),
                    )
                })
                .map(|(&address, _)| address)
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
        true
    }

    pub fn learn_dns(&mut self, addr: SocketAddr) -> bool {
        let addr = super::normalize(addr);
        let now = crate::unix_now_i64();
        self.expire(now);
        if !learnable(addr, self.local) || self.peers.contains_key(&addr) {
            return false;
        }
        let subnet_full = self.subnet_count(addr) >= MAX_ROUTES_PER_SUBNET;
        let mut source = route(addr);
        if subnet_full || self.peers.len() >= MAX_PEERS {
            let Some(victim) = self
                .peers
                .iter()
                .filter(|(address, peer)| {
                    !peer.seed && peer.failures > 0 && (!subnet_full || route(**address) == source)
                })
                .max_by_key(|(_, peer)| {
                    (
                        peer.last_success == 0,
                        peer.failures,
                        Reverse(peer.last_success.max(peer.heard)),
                    )
                })
                .map(|(&address, _)| address)
            else {
                return false;
            };
            self.peers.remove(&victim);
        }
        // Tag DNS routes separately so gossip source quotas do not drop them on reload.
        source[0] |= 2;
        self.peers.insert(
            addr,
            Peer {
                heard: now,
                source,
                seed: false,
                last_attempt: None,
                last_success: 0,
                retry: 0,
                failures: 0,
            },
        );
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
        addresses.shuffle(&mut rand::thread_rng());
        addresses.truncate(MAX_PEER_ADDRESSES);
        addresses
    }
    pub fn targets(&self, now: i64, outbound: &[SocketAddr], available: usize) -> Vec<SocketAddr> {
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
                p.retry <= now
                    && p.fresh(now)
                    && !ips.contains(&addr.ip())
                    && !self.bans.contains(addr.ip())
            })
            .collect();
        peers.shuffle(&mut rand::thread_rng());
        peers.sort_by_key(|(_, peer)| {
            let verified = peer.last_success > 0;
            // Prefer configured seeds before verification and independent routes afterward.
            (
                peer.failures > 0,
                !verified,
                peer.seed == verified,
                peer.last_attempt,
            )
        });
        let mut targets = Vec::new();
        for diverse in [true, false] {
            for &(&address, _) in &peers {
                if ips.contains(&address.ip()) || (diverse && routes.contains(&route(address))) {
                    continue;
                }
                targets.push(address);
                ips.insert(address.ip());
                routes.insert(route(address));
                if targets.len() == available {
                    return targets;
                }
            }
        }
        targets
    }

    pub(super) fn feeler_target(&self, now: i64, connected: &[SocketAddr]) -> Option<SocketAddr> {
        let connected_ips: BTreeSet<_> = connected
            .iter()
            .map(|address| super::normalize(*address).ip())
            .collect();
        let mut candidates: Vec<_> = self
            .peers
            .iter()
            .filter(|(addr, peer)| {
                peer.retry <= now
                    && peer.fresh(now)
                    && !connected_ips.contains(&addr.ip())
                    && !self.bans.contains(addr.ip())
            })
            .collect();
        candidates.shuffle(&mut rand::thread_rng());
        candidates
            .into_iter()
            .min_by_key(|(_, peer)| peer.last_attempt)
            .map(|(&address, _)| address)
    }

    pub(super) fn attempted(&mut self, addr: SocketAddr, now: i64) {
        if let Some(peer) = self.peers.get_mut(&crate::network::normalize(addr)) {
            peer.last_attempt = Some(now);
        }
    }
    pub fn outcome(&mut self, addr: SocketAddr, success: bool, now: i64) {
        let addr = crate::network::normalize(addr);
        let Some(peer) = self.peers.get_mut(&addr) else {
            return;
        };
        if !success {
            peer.failures = peer.failures.saturating_add(1);
            let cap = if peer.seed || peer.last_success > 0 {
                MAX_FAILURE_BACKOFF_EXPONENT
            } else {
                MAX_UNVERIFIED_FAILURE_BACKOFF_EXPONENT
            };
            peer.retry = now.saturating_add(1i64 << peer.failures.min(cap));
            return;
        }
        peer.failures = 0;
        peer.retry = now;
        peer.last_success = now;
    }
    pub fn expire(&mut self, now: i64) {
        self.peers.retain(|_, peer| peer.fresh(now));
    }

    pub fn snapshot_for_persist(&self) -> Result<Option<(Store, Vec<u8>)>> {
        let Some(store) = &self.store else {
            return Ok(None);
        };
        Ok(Some((store.clone(), serde_json::to_vec(&self.peers)?)))
    }

    pub fn persist(&self) -> Result<()> {
        if let Some((store, bytes)) = self.snapshot_for_persist()? {
            store.write_peers(&bytes)?;
        }
        Ok(())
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
