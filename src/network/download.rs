use super::wire::{reply_entry_ceiling, FRAME, REPLY_HEADER_BYTES};
use crate::objects::Key;
use std::{
    collections::{BTreeMap, BTreeSet},
    net::SocketAddr,
    sync::{Arc, Mutex},
    time::{Duration, Instant},
};
const IN_FLIGHT_KEYS: usize = 384;
pub(super) const BULK_BATCH_BYTES: usize = 256 * 1024;
pub(crate) const KEYS_PER_PROVIDER: usize = 16;
pub(crate) const DEPENDENCY_LOOKAHEAD: usize = 2 * KEYS_PER_PROVIDER;
const ALTERNATE_AFTER: Duration = Duration::from_secs(2);
const COOLDOWN_KEYS_PER_PEER: usize = 2 * super::REQUEST_KEYS;

#[derive(Default)]
pub(crate) struct Cooldowns {
    keys: BTreeMap<Key, Instant>,
}

impl Cooldowns {
    fn contains(&self, key: &Key, now: Instant) -> bool {
        self.keys.get(key).is_some_and(|until| *until > now)
    }

    pub(super) fn absent(&mut self, keys: &[Key]) {
        self.cooldown(keys, Duration::from_secs(10));
    }

    pub(super) fn deferred(&mut self, keys: &[Key]) {
        self.cooldown(keys, Duration::from_secs(1));
    }

    fn cooldown(&mut self, keys: &[Key], duration: Duration) {
        let now = Instant::now();
        self.keys.retain(|_, until| *until > now);
        let expires = now + duration;
        for key in keys {
            if let Some(until) = self.keys.get_mut(key) {
                *until = (*until).max(expires);
                continue;
            }
            if self.keys.len() == COOLDOWN_KEYS_PER_PEER {
                let soonest = *self.keys.iter().min_by_key(|(_, until)| **until).unwrap().0;
                self.keys.remove(&soonest);
            }
            self.keys.insert(*key, expires);
        }
    }
}

#[derive(Default)]
pub(crate) struct Downloads {
    active: BTreeMap<(Key, SocketAddr), Instant>,
}
pub(crate) struct Lease {
    shared: Arc<Mutex<Downloads>>,
    keys: Vec<Key>,
    required: Key,
    address: SocketAddr,
    pub(crate) owner: Option<Arc<()>>,
}
impl Downloads {
    pub(crate) fn reserve(
        shared: &Arc<Mutex<Self>>,
        address: SocketAddr,
        keys: Vec<Key>,
        cooldowns: &Cooldowns,
    ) -> Option<Lease> {
        let required = *keys.first()?;
        if keys.iter().copied().collect::<BTreeSet<_>>().len() != keys.len() {
            return None;
        }
        let mut state = shared.lock().unwrap_or_else(|e| e.into_inner());
        let now = Instant::now();
        let provider_keys = state
            .active
            .keys()
            .filter(|(_, peer)| *peer == address)
            .count();
        let room = KEYS_PER_PROVIDER
            .saturating_sub(provider_keys)
            .min(IN_FLIGHT_KEYS.saturating_sub(state.active.len()));
        let mut remaining_bytes = FRAME - REPLY_HEADER_BYTES;
        let mut selected = Vec::new();
        for key in keys {
            if selected.len() == room {
                break;
            }
            if cooldowns.contains(&key, now) || state.active.contains_key(&(key, address)) {
                continue;
            }
            let mut flights = state
                .active
                .iter()
                .filter(|((pending, _), _)| *pending == key);
            if let Some((_, started)) = flights.next() {
                // Only a stalled required key can be fetched from a second provider.
                if key != required
                    || now.duration_since(*started) < ALTERNATE_AFTER
                    || flights.next().is_some()
                {
                    continue;
                }
            }
            let bytes = reply_entry_ceiling(key.kind);
            if bytes <= remaining_bytes {
                selected.push(key);
                remaining_bytes -= bytes;
            }
        }
        if selected.is_empty() {
            return None;
        }
        for &key in &selected {
            state.active.insert((key, address), now);
        }
        Some(Lease {
            shared: shared.clone(),
            keys: selected,
            required,
            address,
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
}
impl Drop for Lease {
    fn drop(&mut self) {
        let mut state = self.shared.lock().unwrap_or_else(|e| e.into_inner());
        for key in &self.keys {
            state.active.remove(&(*key, self.address));
        }
    }
}

#[cfg(test)]
#[path = "download_tests.rs"]
mod tests;
