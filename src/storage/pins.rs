use super::sharechain::MAX_ACQUISITIONS;
use crate::{codec::Id, objects::Key, Error, Result};
use std::{
    collections::{BTreeSet, HashMap, HashSet},
    sync::{Arc, Mutex, MutexGuard},
};

pub(crate) const MAX_PIN_KEYS: usize = 1_000_000;

#[derive(Clone, Default)]
pub(crate) struct PinRegistry(Arc<Mutex<PinState>>);

#[derive(Default)]
struct PinState {
    owners: HashMap<Id, HashSet<Key>>,
    refs: HashMap<Key, usize>,
    memberships: usize,
}

impl PinState {
    fn check_replacing(
        &self,
        tip: Id,
        keys: &BTreeSet<Key>,
        max_keys: usize,
        replaced: &[Id],
    ) -> Result<()> {
        let mut owners = self.owners.len();
        let mut memberships = self.memberships;
        for (id, owned) in &self.owners {
            if *id != tip && replaced.contains(id) {
                owners -= 1;
                memberships -= owned.len();
            }
        }
        let current = self.owners.get(&tip);
        if owners + usize::from(current.is_none()) > MAX_ACQUISITIONS {
            return Err(Error::Capacity("acquisition tasks"));
        }
        let added = keys
            .iter()
            .filter(|key| current.is_none_or(|owned| !owned.contains(*key)))
            .count();
        if memberships.saturating_add(added) > max_keys.min(MAX_PIN_KEYS) {
            return Err(Error::Capacity("acquisition pins"));
        }
        Ok(())
    }

    fn extend(&mut self, tip: Id, keys: &BTreeSet<Key>) {
        let owned = self.owners.entry(tip).or_default();
        for &key in keys {
            if owned.insert(key) {
                *self.refs.entry(key).or_default() += 1;
                self.memberships += 1;
            }
        }
    }
}

impl PinRegistry {
    fn lock(&self) -> MutexGuard<'_, PinState> {
        self.0.lock().unwrap_or_else(|error| error.into_inner())
    }

    pub(crate) fn pin(
        &self,
        tip: Id,
        keys: &BTreeSet<Key>,
        max_keys: usize,
    ) -> Result<Arc<PinGuard>> {
        let mut state = self.lock();
        if state.owners.contains_key(&tip) {
            return Err(Error::Invalid("acquisition already pinned"));
        }
        state.check_replacing(tip, keys, max_keys, &[])?;
        state.extend(tip, keys);
        Ok(Arc::new(PinGuard {
            registry: self.clone(),
            tip,
        }))
    }

    /// Check admission before staging bytes or dropping the replaced guards.
    pub(crate) fn check_replacing(
        &self,
        tip: Id,
        keys: &BTreeSet<Key>,
        max_keys: usize,
        replaced: &[Id],
    ) -> Result<()> {
        self.lock().check_replacing(tip, keys, max_keys, replaced)
    }

    pub(crate) fn contains(&self, key: Key) -> bool {
        self.lock().refs.contains_key(&key)
    }

    #[cfg(test)]
    pub(crate) fn tips(&self) -> Vec<Id> {
        let mut tips: Vec<_> = self.lock().owners.keys().copied().collect();
        tips.sort_unstable();
        tips
    }
}

pub(crate) struct PinGuard {
    registry: PinRegistry,
    tip: Id,
}

impl PinGuard {
    pub(crate) fn extend(&self, keys: &BTreeSet<Key>, max_keys: usize) -> Result<()> {
        let mut state = self.registry.lock();
        state.check_replacing(self.tip, keys, max_keys, &[])?;
        state.extend(self.tip, keys);
        Ok(())
    }

    #[cfg(test)]
    pub(crate) fn contains(&self, key: &Key) -> bool {
        self.registry.lock().owners[&self.tip].contains(key)
    }
}

impl Drop for PinGuard {
    fn drop(&mut self) {
        let mut state = self.registry.lock();
        let owned = state.owners.remove(&self.tip).expect("live pin owner");
        state.memberships -= owned.len();
        for key in owned {
            let count = state.refs.get_mut(&key).expect("pin refcount");
            *count -= 1;
            if *count == 0 {
                state.refs.remove(&key);
            }
        }
    }
}

#[cfg(test)]
#[path = "pins_tests.rs"]
mod tests;
