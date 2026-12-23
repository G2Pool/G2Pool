use super::*;

impl Node {
    /// Expiry uses the stored evaluation anchor as a conservative upper bound
    /// on the tip's job anchor, including when that evaluation was on a native
    /// fork. A synchronized, settled current view supplies the age evidence.
    pub(crate) fn expire_dormant_heads(&mut self) -> Result<usize> {
        if self.native_sync.is_syncing() {
            return Ok(0);
        }
        let view = match self.view() {
            Ok(view) => view,
            Err(Error::View | Error::NativeUnavailable(_)) => return Ok(0),
            Err(error) => return Err(error),
        };
        if self.revision()?.anchor != view.head {
            return Ok(0);
        }
        let low = self.profile.finance_low(view.head.height);
        let candidates: Vec<_> = self
            .store
            .heads()?
            .into_iter()
            .filter(|head| {
                if head.anchor.height >= low || self.best == Some(head.tip) {
                    return false;
                }
                let Some(task) = self.tasks.get(&head.tip) else {
                    return true;
                };
                !task.in_flight
                    && (task.waiting.is_some() || task.native_retry_at.is_some())
                    && self.pending_heads.contains(&(head.tip, head.tip))
            })
            .map(|head| head.tip)
            .collect();
        if candidates.is_empty() {
            return Ok(0);
        }
        match view.check() {
            Ok(()) => {}
            Err(Error::View | Error::NativeUnavailable(_)) => return Ok(0),
            Err(error) => return Err(error),
        }
        let retired = self.store.retire_batch(&candidates)?;
        for tip in candidates {
            self.tasks.remove(&tip);
            self.validated.remove(&tip);
            self.retained_scores.remove(&tip);
            self.pending_heads.retain(|(origin, _)| *origin != tip);
        }
        Ok(retired)
    }

    fn trim_oldest_head_if_full(&mut self) -> Result<bool> {
        if !self.store.above_collection_threshold()? {
            return Ok(false);
        }
        let heads = self.store.heads()?;
        if self.best.is_none() && heads.len() <= 1 {
            return Ok(false);
        }
        let selected = self.store.revision()?.and_then(|revision| revision.tip);
        let Some(victim) = heads
            .into_iter()
            .filter(|head| {
                Some(head.tip) != self.best
                    && Some(head.tip) != selected
                    && !self.tasks.contains_key(&head.tip)
            })
            .min_by_key(|head| (head.anchor.height, head.tip))
        else {
            return Ok(false);
        };
        self.store.retire_batch(&[victim.tip])?;
        self.validated.remove(&victim.tip);
        self.retained_scores.remove(&victim.tip);
        self.pending_heads
            .retain(|(origin, _)| *origin != victim.tip);
        Ok(true)
    }

    pub(crate) fn prepare_collect(
        &mut self,
        job_roots: &BTreeSet<Key>,
    ) -> Result<(Store, BTreeSet<Key>)> {
        if self.cancel.load(std::sync::atomic::Ordering::Acquire) {
            return Err(Error::Cancelled);
        }
        self.release_abandoned();
        let published = match self.expire_dormant_heads() {
            Ok(count) => count > 0,
            Err(error) => {
                log::warn!("dormant head expiry deferred: {error}");
                false
            }
        };
        if published {
            self.publish_snapshot()?;
        }
        let keep = self.live_collection_roots(job_roots)?;
        Ok((self.store.clone(), keep))
    }

    pub(crate) fn live_collection_roots(&self, job_roots: &BTreeSet<Key>) -> Result<BTreeSet<Key>> {
        let mut keep = self.collection_keep()?;
        keep.extend(job_roots.iter().copied());
        Ok(keep)
    }

    pub(crate) fn finish_collect(&mut self) -> Result<()> {
        if self.trim_oldest_head_if_full()? {
            self.publish_snapshot()?;
        }
        Ok(())
    }

    /// Reclaim unowned objects even when the native chain is syncing.
    #[cfg(test)]
    pub(crate) fn collect_turn(&mut self, now: u64, job_roots: &BTreeSet<Key>) -> Result<usize> {
        let (store, keep) = self.prepare_collect(job_roots)?;
        let plan = store.plan_collect(&keep, now)?;
        let removed = store.apply_collect(plan, now, |commit| commit(&keep))?;
        self.finish_collect()?;
        Ok(removed)
    }
}
