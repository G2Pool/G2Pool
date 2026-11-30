use super::*;
use std::time::Duration;

pub(crate) fn collection_due(elapsed: Duration, pressure: bool) -> bool {
    elapsed >= collection_interval(pressure)
}

pub(crate) fn collection_interval(pressure: bool) -> Duration {
    Duration::from_secs(if pressure { 1 } else { 60 })
}

pub(crate) fn collection_followup_delay(turn: Duration) -> Duration {
    // While a sweep is pending, leave at least four times the last turn's
    // cost available to the rest of the daemon. Cheap turns can run again
    // on the next main-loop tick.
    turn.saturating_mul(4).max(Duration::from_millis(100))
}

impl Node {
    /// Expiry uses the stored evaluation anchor as a conservative upper bound
    /// on the tip's job anchor, including when that evaluation was on a native
    /// fork. A synchronized, settled current view supplies the age evidence.
    pub(crate) fn expire_dormant_heads(&mut self) -> Result<usize> {
        if self.native_sync.is_syncing() {
            return Ok(0);
        }
        let (anchor, candidates) = {
            let view = match self.view() {
                Ok(view) => view,
                Err(Error::View | Error::NativeUnavailable(_)) => return Ok(0),
                Err(error) => return Err(error),
            };
            if self.revision()?.anchor != view.head {
                return Ok(0);
            }
            let low = self.profile.finance_low(view.head.height);
            let mut candidates = Vec::new();
            for head in self.store.heads()? {
                let waiting_recovery = self.recovery.contains(&(head.tip, head.tip))
                    && self.tasks.get(&head.tip).is_some_and(|task| {
                        task.waiting.is_some() && task.session.native_winner().is_none()
                    });
                if head.anchor.height >= low
                    || self.best == Some(head.tip)
                    || self.tasks.contains_key(&head.tip) && !waiting_recovery
                    || self.running.contains_key(&head.tip)
                {
                    continue;
                }
                candidates.push(head.tip);
            }
            match view.check() {
                Ok(()) => {}
                Err(Error::View | Error::NativeUnavailable(_)) => return Ok(0),
                Err(error) => return Err(error),
            }
            (view.head.clone(), candidates)
        };
        let mut retired = 0;
        for tip in candidates {
            if self.native_sync.is_syncing() {
                break;
            }
            let view = match self.view() {
                Ok(view) if view.head == anchor => view,
                Ok(_) | Err(Error::View | Error::NativeUnavailable(_)) => break,
                Err(error) => return Err(error),
            };
            match view.check() {
                Ok(()) => {}
                Err(Error::View | Error::NativeUnavailable(_)) => break,
                Err(error) => return Err(error),
            }
            if self.revision()?.anchor != anchor {
                break;
            }
            self.remove_task(tip);
            self.store.retire(tip)?;
            self.validated.remove(&tip);
            self.retained_scores.remove(&tip);
            self.recovery.retain(|(origin, _)| *origin != tip);
            retired += 1;
        }
        Ok(retired)
    }

    /// Reclaim unowned objects even when the native chain is syncing.
    pub(crate) fn collect_turn(
        &mut self,
        older_than: i64,
        pinned_by_job: &dyn Fn(Key) -> bool,
    ) -> Result<crate::storage::sharechain::RuntimeGc> {
        if self.cancel.load(std::sync::atomic::Ordering::Acquire) {
            return Err(Error::Cancelled);
        }
        self.release_abandoned();
        // Enqueue expiry releases before the bounded collector turn so its
        // returned backlog includes the work produced by this duty.
        match self.expire_dormant_heads() {
            Ok(0) => {}
            Ok(_) => self.publish_snapshot()?,
            Err(error) => log::warn!("dormant head expiry deferred: {error}"),
        }
        let keep = self.collection_keep()?;
        let stats = self
            .store
            .collect_stats(&|key| keep.contains(&key) || pinned_by_job(key), older_than)?;
        // Give ordinary reclamation a complete pass first. Optional heads
        // can otherwise keep the store under pressure until native expiry.
        if !stats.pending()
            && self.store.under_pressure()?
            && !self.store.drop_rollback_checkpoint()?
            && self.pressure_release_at.is_none_or(|at| at < older_than)
        {
            self.release_alternative_at_pressure()?;
        }
        Ok(stats)
    }

    fn release_alternative_at_pressure(&mut self) -> Result<()> {
        let Some(best) = self.best else {
            return Ok(());
        };
        if self.native_sync.is_syncing() {
            return Ok(());
        }
        let view = self.view()?;
        let revision = self.revision()?;
        if revision.tip != Some(best) || revision.anchor != view.head {
            return Ok(());
        }
        let candidate = self
            .store
            .heads()?
            .into_iter()
            .filter(|head| {
                head.tip != best
                    && !self.tasks.contains_key(&head.tip)
                    && !self.running.contains_key(&head.tip)
                    && !self.recovery.iter().any(|(origin, _)| *origin == head.tip)
            })
            .min_by_key(|head| (head.anchor == view.head, head.anchor.height, head.tip));
        if let Some(head) = candidate {
            view.check()?;
            self.store.retire(head.tip)?;
            // Retiring starts the ordinary serving grace. Give that release
            // time to reclaim space before removing another alternative.
            self.pressure_release_at = Some(crate::unix_now_i64());
            self.publish_snapshot()?;
        }
        Ok(())
    }
}
