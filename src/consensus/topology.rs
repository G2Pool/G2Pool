use super::*;
use grin_util::secp;

#[derive(Clone, Copy)]
pub(crate) struct RetargetEvidence {
    pub primaries: usize,
    pub uncle_frames: usize,
}

pub(crate) type AuthenticatedHistory = (Vec<(u64, u128)>, Option<u64>, RetargetEvidence);

pub(crate) fn authenticated_history<F>(
    profile: &native::Profile,
    parent: &Parent,
    anchor_height: u64,
    mut load: F,
) -> Result<AuthenticatedHistory>
where
    F: FnMut(Id, Option<&Work>) -> Result<Arc<Work>>,
{
    let mut cursor = match parent {
        Parent::Root => None,
        Parent::Receipt(id) => Some(*id),
    };
    let depth = usize::from(profile.uncle_depth());
    let mut remaining = profile.retarget_receipts();
    let mut sampled = 0;
    let mut uncle_support = 0;
    let mut spine: Vec<Arc<Work>> = Vec::new();
    let mut credited = HashSet::new();
    let mut newer_height = anchor_height;
    let mut restart = None;
    // Also read the primary just outside the samples for an idle-gap witness.
    while spine.len() <= sampled || spine.len() < uncle_support {
        let Some(id) = cursor else { break };
        if !credited.insert(id) {
            return Err(Error::CandidateRejected("retarget ancestry cycle"));
        }
        let work = load(id, None)?;
        let height = work.job.anchor.height;
        let gap = newer_height
            .checked_sub(height)
            .ok_or(Error::CandidateRejected("retarget anchor regression"))?;
        let index = spine.len();
        if index == sampled {
            if gap >= native::IDLE_RETARGET_BLOCKS {
                let seed = if index == 0 {
                    let halvings = (gap / native::IDLE_RETARGET_BLOCKS).min(u64::from(u64::BITS));
                    work.job
                        .difficulty
                        .checked_shr(halvings as u32)
                        .unwrap_or(0)
                } else {
                    spine[index - 1].job.difficulty
                };
                restart = Some((newer_height, seed));
            } else if remaining > 0 {
                let uncles = work.job.uncles.0.len();
                remaining = remaining.saturating_sub(1 + uncles);
                sampled += 1;
                if uncles != 0 {
                    // Keep the oldest eligible sibling and its parent.
                    uncle_support = index + depth + 2;
                }
            }
        }
        newer_height = height;
        cursor = match work.job.parent {
            Parent::Root => None,
            Parent::Receipt(id) => Some(id),
        };
        spine.push(work);
    }
    let oldest_height = restart.map_or(0, |(height, _)| height);

    let mut cumulative = vec![0u128; sampled + 1];
    let mut samples = Vec::with_capacity(sampled);
    for (index, work) in spine[..sampled].iter().enumerate().rev() {
        let job = work.job();
        let ancestors = &spine[index + 1..(index + 1 + depth).min(spine.len())];
        let primary = samples.len();
        let mut primary_work = cumulative[index + 1]
            .checked_add(u128::from(job.difficulty))
            .ok_or(Error::CandidateRejected("retarget work overflow"))?;
        samples.push((
            u64::try_from(job.timestamp).map_err(|_| Error::CandidateRejected("timestamp"))?,
            primary_work,
        ));
        for uncle in job.uncles.0.iter().copied() {
            if !credited.insert(uncle) {
                return Err(Error::CandidateRejected("retarget duplicate uncle"));
            }
            let uw = load(uncle, Some(work))?;
            let uj = uw.job();
            let Some(sibling) = ancestors
                .iter()
                .position(|ancestor| ancestor.job.matches_uncle(uj, job.anchor.height))
            else {
                return Err(Error::CandidateRejected("retarget uncle relation"));
            };
            // These cores have authenticated PoW but do not have their
            // assigned targets certified here. Check the uncle's edge.
            let parent_index = index + 2 + sibling;
            if matches!(uj.parent, Parent::Receipt(_))
                && !spine
                    .get(parent_index)
                    .is_some_and(|p| p.job.anchor.height <= uj.anchor.height)
            {
                return Err(Error::CandidateRejected("retarget uncle parent"));
            }
            if ancestors
                .iter()
                .any(|ancestor| ancestor.job.uncles.0.contains(&uncle))
            {
                return Err(Error::CandidateRejected("retarget uncle relation"));
            }
            if uj.anchor.height < oldest_height {
                continue;
            }
            // The sibling is at index + 1 + sibling. Its parent is one
            // position older and may lie outside the sampled window.
            let uncle_parent = cumulative.get(parent_index).copied().unwrap_or(0);
            let uncle_cumulative = uncle_parent
                .checked_add(u128::from(uj.difficulty))
                .ok_or(Error::CandidateRejected("retarget work overflow"))?;
            samples.push((
                u64::try_from(uj.timestamp).map_err(|_| Error::CandidateRejected("timestamp"))?,
                uncle_cumulative,
            ));
            primary_work = primary_work
                .checked_add(u128::from(uj.difficulty))
                .ok_or(Error::CandidateRejected("retarget work overflow"))?;
        }
        cumulative[index] = primary_work;
        samples[primary].1 = primary_work;
    }
    let starting_target = restart.map(|(_, seed)| seed).or_else(|| {
        // A full retarget window has enough work to drop the root prior.
        if remaining > 0 {
            spine.last().map(|root| root.job.difficulty)
        } else {
            None
        }
    });
    let evidence = RetargetEvidence {
        primaries: spine.len(),
        uncle_frames: sampled,
    };
    Ok((samples, starting_target, evidence))
}

impl<S: Source> Validator<'_, '_, S> {
    pub(super) fn parent(&mut self, core: &Work) -> Result<Option<Arc<Work>>> {
        match &core.job.parent {
            Parent::Root => Ok(None),
            Parent::Receipt(id) => {
                let p = self.work(*id)?;
                if p.job.anchor.height > core.job.anchor.height || p.id == core.id {
                    return Err(Error::CandidateRejected("primary edge"));
                }
                Ok(Some(p))
            }
        }
    }
    pub(super) fn uncles(&mut self, core: &Work) -> Result<Vec<Arc<Work>>> {
        if core.job.uncles.0.is_empty() {
            return Ok(vec![]);
        }
        if let Some(frame) = self
            .state
            .facts
            .branch()
            .and_then(|branch| branch.frame(&core.id))
            .cloned()
        {
            self.require_keys(&frame.keys)?;
            return frame
                .uncles
                .iter()
                .map(|uncle| {
                    self.state
                        .facts
                        .work
                        .get(&uncle.id)
                        .map(|core| core.work.clone())
                        .ok_or(Error::Invalid("missing verified uncle"))
                })
                .collect();
        }
        let mut ancestors = Vec::new();
        let mut cursor = self.parent(core)?;
        let mut ids = BTreeSet::new();
        let depth = usize::from(self.view.profile.uncle_depth());
        for _ in 0..depth {
            let ancestor = match cursor {
                Some(a) => a,
                None => break,
            };
            if !ids.insert(ancestor.id) {
                return Err(Error::CandidateRejected("support cycle"));
            }
            cursor = if ancestors.len() + 1 < depth {
                self.parent(&ancestor)?
            } else {
                None
            };
            ancestors.push(ancestor);
        }
        let mut uncles = Vec::new();
        for id in &core.job.uncles.0 {
            let u = self.load_uncle(core, *id, Self::work)?;
            if u.id == core.id
                || ancestors
                    .iter()
                    .any(|a| a.id == u.id || a.job.uncles.0.contains(id))
            {
                return Err(Error::CandidateRejected("recent duplicate uncle"));
            }
            if !ancestors
                .iter()
                .any(|a| a.job.matches_uncle(&u.job, core.job.anchor.height))
            {
                return Err(Error::CandidateRejected("uncle sibling relation"));
            }
            uncles.push(u);
        }
        Ok(uncles)
    }
    pub(super) fn payout_contributions(
        &mut self,
        parent: &Parent,
        anchor: u64,
        mut slots: usize,
        work_limit: u128,
    ) -> Result<Vec<(Arc<Work>, u8, u128)>> {
        let mut remaining = work_limit;
        if remaining == 0 {
            return Ok(Vec::new());
        }
        let mut out = Vec::new();
        let mut seen = BTreeSet::new();
        let mut cursor = parent.clone();
        let low = self.view.profile.finance_low(anchor);
        let mut previous = anchor;
        while slots > 0 {
            let core = match cursor {
                Parent::Root => break,
                Parent::Receipt(id) => self.work(id)?,
            };
            let height = core.job.anchor.height;
            if height > previous {
                return Err(Error::CandidateRejected("spine cycle/regression"));
            }
            if height < low {
                break;
            }
            previous = height;
            let uncles = self.uncles(&core)?;
            let candidates = std::iter::once((core.clone(), 0))
                .chain(uncles.into_iter().map(|uncle| (uncle, 1)));
            for (item, class) in candidates.take(slots) {
                if !seen.insert(item.id) {
                    return Err(Error::CandidateRejected("duplicate contribution"));
                }
                slots -= 1;
                if item.job.anchor.height < low {
                    continue;
                }
                let credited = remaining.min(u128::from(item.job.difficulty));
                remaining -= credited;
                out.push((item, class, credited));
                if remaining == 0 {
                    return Ok(out);
                }
            }
            cursor = core.job.parent.clone();
        }
        Ok(out)
    }
    pub(super) fn historical_unspent(
        &mut self,
        anchor: &Anchor,
        c: secp::pedersen::Commitment,
    ) -> Result<bool> {
        let key = (anchor.height, anchor.hash, c.0);
        if let Some(value) = self.state.facts.historical.get(&key) {
            return Ok(*value);
        }
        self.historical_unspent_points([(anchor, c)])?;
        Ok(self.state.facts.historical[&key])
    }

    pub(super) fn historical_unspent_points<'p>(
        &mut self,
        points: impl IntoIterator<Item = (&'p Anchor, secp::pedersen::Commitment)>,
    ) -> Result<()> {
        let mut missing: Vec<_> = points
            .into_iter()
            .filter(|(anchor, key)| {
                !self
                    .state
                    .facts
                    .historical
                    .contains_key(&(anchor.height, anchor.hash, key.0))
            })
            .collect();
        missing.sort_unstable_by_key(|(anchor, key)| (anchor.height, anchor.hash, key.0));
        missing.dedup();
        if missing.is_empty() {
            return Ok(());
        }
        self.state.budget().check()?;
        // Rewind native history once for the whole group of missing points.
        let first = missing[0].0;
        let values = if first == missing.last().unwrap().0 {
            let keys: Vec<_> = missing.iter().map(|(_, key)| *key).collect();
            self.view.unspent_groups(&[(first, &keys)])?
        } else {
            let groups: Vec<_> = missing
                .iter()
                .map(|(anchor, key)| (*anchor, std::slice::from_ref(key)))
                .collect();
            self.view.unspent_groups(&groups)?
        };
        if values.len() != missing.len() {
            return Err(Error::Invalid("historical output result shape"));
        }
        for ((anchor, key), value) in missing.iter().zip(values) {
            self.state
                .facts
                .historical
                .insert((anchor.height, anchor.hash, key.0), value);
        }
        self.state.budget().check()
    }
    pub(super) fn inventory(&mut self, work: &Work) -> Result<Arc<Inventory>> {
        let job = work.job();
        let inventory = job.inventory;
        self.view.anchor(&job.anchor)?;
        if let Some(known) = self.state.facts.catalogues.get(&inventory).cloned() {
            self.inventory_context(job, &known)?;
            self.require_key(Key::new(Kind::Inventory, inventory))?;
            return Ok(known);
        }
        let inv: Inventory = self.object(inventory)?;
        self.inventory_context(job, &inv)?;
        let rows = usize::from(self.view.profile.coupon_rows());
        let mut commitments = HashSet::new();
        let mut excesses = HashSet::new();
        for page in inv.pages {
            self.state.budget().check()?;
            let key = Key::new(Kind::CouponPage, page);
            let points = self.coupon_page_points(key)?;
            // Promotion still needs the exact payload of every page,
            // including pages whose points came from a warm cache.
            self.state.acquired.insert(key);
            if points.len() != rows {
                return Err(Error::CandidateRejected("inventory page width"));
            }
            for &(commitment, excess) in points.iter() {
                if !commitments.insert(commitment) || !excesses.insert(excess) {
                    return Err(Error::CandidateRejected("inventory C/E uniqueness"));
                }
            }
        }
        let checked = Arc::new(inv);
        self.state
            .facts
            .catalogues
            .insert(inventory, checked.clone());
        Ok(checked)
    }

    fn inventory_context(&mut self, job: &Job, inventory: &Inventory) -> Result<()> {
        if inventory.owner != job.account
            || !self
                .view
                .profile
                .coupon_epoch_valid(inventory.epoch.height, job.anchor.height)
        {
            return Err(Error::CandidateRejected("inventory context"));
        }
        self.view.anchor(&inventory.epoch)?;
        Ok(())
    }

    fn coupon_page_points(&mut self, key: Key) -> Result<Arc<[(Point, Point)]>> {
        if let Some(points) = self.state.facts.coupon_pages.get(&key.id) {
            return Ok(points.clone());
        }
        let bytes = self.source.read(key)?;
        self.state.budget().check()?;
        let points = CouponPage::encoded_coupons(&bytes)?
            .into_iter()
            .map(|coupon| {
                let (output, kernel) = native::reward_bytes(coupon.output, coupon.kernel)
                    .map_err(native::candidate_data_error)?;
                Ok((output.commitment().0, kernel.excess.0))
            })
            .collect::<Result<Arc<[_]>>>()?;
        self.state.facts.coupon_pages.insert(key.id, points.clone());
        Ok(points)
    }
}
