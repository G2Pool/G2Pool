#[cfg(test)]
use super::wire::CONTINUATION_CORES;
use super::wire::{
    keyed_reply_base, reply_entry_ceiling, FRAME, LINEAGE_CORES, REPLY_HEADER_BYTES,
};
use crate::objects::Key;
use std::{
    collections::{BTreeMap, BTreeSet},
    net::SocketAddr,
    sync::{Arc, Mutex},
    time::{Duration, Instant},
};
const COMMITTED_KEYS: usize = 128;
pub(super) const BULK_BATCH_BYTES: usize = 256 * 1024;
pub(crate) const COMMITTED_KEYS_PER_PROVIDER: usize = 16;
pub(crate) const DEPENDENCY_LOOKAHEAD: usize = 2 * COMMITTED_KEYS_PER_PROVIDER;
const PRIMARY_KEYS: usize = COMMITTED_KEYS - LINEAGE_CORES;
pub(super) const ALTERNATE_AFTER: Duration = Duration::from_secs(2);
const SPECULATIVE_KEYS: usize = 256;
const SPECULATIVE_KEYS_PER_PEER: usize = 4;
const COOLDOWN_KEYS_PER_PEER: usize = 2 * super::REQUEST_KEYS;
// Leave room for recent disconnects as well as current connections.
const COOLDOWN_PEERS: usize =
    2 * (super::INBOUND_PEERS + super::OUTBOUND_PEERS + super::OUTBOUND_PENDING);

#[derive(Default)]
pub(crate) struct Downloads {
    active: BTreeMap<Key, BTreeMap<SocketAddr, Flight>>,
    speculative: BTreeMap<(SocketAddr, Key), usize>,
    cooldowns: BTreeMap<SocketAddr, BTreeMap<Key, Instant>>,
}
struct Flight {
    started: Instant,
    slots: usize,
}
pub(crate) struct Lease {
    shared: Arc<Mutex<Downloads>>,
    keys: Vec<Key>,
    required: Key,
    address: SocketAddr,
    speculative: bool,
    pub(crate) lineage: bool,
    pub(crate) owner: Option<Arc<()>>,
}
impl Downloads {
    #[cfg(test)]
    pub(crate) fn has_lease(&self, key: Key) -> bool {
        self.active.contains_key(&key)
            || self.speculative.keys().any(|(_, pending)| *pending == key)
    }

    pub(crate) fn reserve(
        shared: &Arc<Mutex<Self>>,
        address: SocketAddr,
        keys: Vec<Key>,
        committed: bool,
    ) -> Option<Lease> {
        Self::reserve_slots(shared, address, keys, committed, 0)
    }
    pub(crate) fn reserve_lineage(
        shared: &Arc<Mutex<Self>>,
        address: SocketAddr,
        first: Key,
    ) -> Option<Lease> {
        Self::reserve_slots(shared, address, vec![first], true, LINEAGE_CORES - 1)
    }
    #[cfg(test)]
    pub(crate) fn reserve_continuation(
        shared: &Arc<Mutex<Self>>,
        address: SocketAddr,
        first: Key,
    ) -> Option<Lease> {
        Self::reserve_slots(shared, address, vec![first], false, CONTINUATION_CORES - 1)
    }
    fn reserve_slots(
        shared: &Arc<Mutex<Self>>,
        address: SocketAddr,
        mut keys: Vec<Key>,
        committed: bool,
        mut extra_slots: usize,
    ) -> Option<Lease> {
        if keys.is_empty() || keys.iter().copied().collect::<BTreeSet<_>>().len() != keys.len() {
            return None;
        }
        let mut state = shared.lock().unwrap_or_else(|e| e.into_inner());
        let now = Instant::now();
        let cooldowns = state.cooldowns.get(&address);
        let cooling_down = |key: &Key| {
            cooldowns
                .and_then(|keys| keys.get(key))
                .is_some_and(|until| *until > now)
        };
        let required = keys[0];
        if committed {
            let active: usize = state
                .active
                .values()
                .flat_map(|providers| providers.values())
                .map(|flight| flight.slots)
                .sum();
            let provider_keys = state
                .active
                .values()
                .filter_map(|providers| providers.get(&address))
                .map(|flight| flight.slots)
                .sum::<usize>();
            let eligible = |key: &Key| {
                !cooling_down(key)
                    && !state.active.get(key).is_some_and(|providers| {
                        providers.contains_key(&address)
                            || providers.len() >= 2
                            || providers
                                .values()
                                .all(|flight| now.duration_since(flight.started) < ALTERNATE_AFTER)
                    })
            };
            let fetch_required = eligible(&required);
            let alternate = fetch_required && state.active.contains_key(&required);
            let ordinary_room = PRIMARY_KEYS.saturating_sub(active);
            let room = |required_slots| {
                // Only the required retry can use the reserve. Prefetch
                // shares the ordinary budget even when bundled with a retry.
                let global_room = if alternate {
                    ordinary_room.max(required_slots)
                } else {
                    ordinary_room
                };
                COMMITTED_KEYS_PER_PROVIDER
                    .max(required_slots)
                    .saturating_sub(provider_keys)
                    .min(global_room)
                    .min(COMMITTED_KEYS.saturating_sub(active))
            };
            // A full lineage reply saves round trips. If it does not fit,
            // fetch the blocking core with an ordinary keyed request.
            if extra_slots != 0 && room(1 + extra_slots) <= extra_slots {
                extra_slots = 0;
            }
            let available = room(1 + extra_slots);
            let available_for_keys = available.saturating_sub(extra_slots);
            if available_for_keys == 0 {
                return None;
            }
            let mut selected = Vec::with_capacity(available_for_keys);
            let mut remaining_bytes = FRAME - REPLY_HEADER_BYTES;
            if fetch_required {
                remaining_bytes =
                    remaining_bytes.checked_sub(reply_entry_ceiling(required.kind))?;
                selected.push(required);
            } else if !cooling_down(&required)
                && !state
                    .active
                    .get(&required)
                    .is_some_and(|providers| providers.keys().any(|provider| *provider != address))
            {
                return None;
            }
            // A peer can supply distinct dependencies while another request
            // owns the required key or this peer has reported it unavailable.
            // Only the required key can race an in-flight request.
            for &key in keys.iter().skip(1) {
                if selected.len() == available_for_keys {
                    break;
                }
                let bytes = reply_entry_ceiling(key.kind);
                if bytes <= remaining_bytes
                    && !state.active.contains_key(&key)
                    && !cooling_down(&key)
                {
                    selected.push(key);
                    remaining_bytes -= bytes;
                }
            }
            if selected.is_empty() {
                return None;
            }
            for (index, &key) in selected.iter().enumerate() {
                let slots = if index == 0 { 1 + extra_slots } else { 1 };
                state.active.entry(key).or_default().insert(
                    address,
                    Flight {
                        started: now,
                        slots,
                    },
                );
            }
            keys = selected;
        } else {
            if keys
                .iter()
                .any(|key| state.active.contains_key(key) || cooling_down(key))
            {
                return None;
            }
            let per_peer = state
                .speculative
                .iter()
                .filter_map(|((peer, _), slots)| (*peer == address).then_some(*slots))
                .sum::<usize>();
            let slots = keys.len() + extra_slots;
            if per_peer + slots > SPECULATIVE_KEYS_PER_PEER.max(1 + extra_slots)
                || state.speculative.values().sum::<usize>() + slots > SPECULATIVE_KEYS
                || keys
                    .iter()
                    .any(|key| state.speculative.contains_key(&(address, *key)))
            {
                return None;
            }
            state
                .speculative
                .extend(keys.iter().enumerate().map(|(index, key)| {
                    (
                        (address, *key),
                        if index == 0 { 1 + extra_slots } else { 1 },
                    )
                }));
        }
        Some(Lease {
            shared: shared.clone(),
            keys,
            required,
            address,
            speculative: !committed,
            lineage: extra_slots != 0,
            owner: None,
        })
    }
}
impl Lease {
    pub(crate) fn keys(&self) -> &[Key] {
        &self.keys
    }
    pub(crate) fn required(&self) -> Key {
        self.required
    }
    pub(super) fn oversized_retry(&self, deferred: &[Key]) -> Option<Key> {
        // A blocking key goes first. If its body was too large for a batch,
        // a solo request makes progress while preserving batching for small bodies.
        let (first, rest) = self.keys.split_first()?;
        (!rest.is_empty()
            && *first == self.required
            && deferred.contains(first)
            && keyed_reply_base(rest.len()) + reply_entry_ceiling(first.kind) > BULK_BATCH_BYTES)
            .then_some(*first)
    }
    pub(super) fn committed(&self) -> bool {
        !self.speculative
    }
    pub(super) fn busy(&self) {
        self.deferred(&self.keys);
    }
    pub(crate) fn absent(&self, keys: &[Key]) {
        self.cooldown(keys, Duration::from_secs(10));
    }
    pub(super) fn deferred(&self, keys: &[Key]) {
        self.cooldown(keys, Duration::from_secs(1));
    }
    fn cooldown(&self, keys: &[Key], duration: Duration) {
        if keys.is_empty() {
            return;
        }
        let mut state = self.shared.lock().unwrap_or_else(|e| e.into_inner());
        let now = Instant::now();
        if !state.cooldowns.contains_key(&self.address) && state.cooldowns.len() == COOLDOWN_PEERS {
            state.cooldowns.retain(|_, keys| {
                keys.retain(|_, until| *until > now);
                !keys.is_empty()
            });
            if state.cooldowns.len() == COOLDOWN_PEERS {
                let oldest = *state
                    .cooldowns
                    .iter()
                    .min_by_key(|(_, keys)| keys.values().max())
                    .unwrap()
                    .0;
                state.cooldowns.remove(&oldest);
            }
        }
        let cooldowns = state.cooldowns.entry(self.address).or_default();
        cooldowns.retain(|_, until| *until > now);
        let expires = now + duration;
        for key in keys {
            if let Some(until) = cooldowns.get_mut(key) {
                *until = (*until).max(expires);
                continue;
            }
            if cooldowns.len() == COOLDOWN_KEYS_PER_PEER {
                let soonest = *cooldowns.iter().min_by_key(|(_, until)| **until).unwrap().0;
                cooldowns.remove(&soonest);
            }
            cooldowns.insert(*key, expires);
        }
    }
}
impl Drop for Lease {
    fn drop(&mut self) {
        let mut state = self.shared.lock().unwrap_or_else(|e| e.into_inner());
        for key in &self.keys {
            if self.speculative {
                state.speculative.remove(&(self.address, *key));
            } else if let Some(providers) = state.active.get_mut(key) {
                providers.remove(&self.address);
                if providers.is_empty() {
                    state.active.remove(key);
                }
            }
        }
    }
}

#[cfg(test)]
#[path = "download_tests.rs"]
mod tests;
