use super::*;
use grin_util::secp;

impl<S: Source> Validator<'_, '_, S> {
    pub(super) fn parent(&mut self, core: &Work) -> Result<Option<Arc<Work>>> {
        match &core.job.parent {
            Parent::Root(a) => {
                if a != &core.job.anchor {
                    return Err(Error::CandidateRejected("root anchor"));
                }
                Ok(None)
            }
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
        if core.job.uncles.0.len() > usize::from(self.view.profile.max_uncles) {
            return Err(Error::CandidateRejected("too many uncles"));
        }
        if let Some(frame) = self
            .facts
            .branch()
            .and_then(|branch| branch.frame(&core.id))
            .filter(|frame| {
                frame.checked_at <= self.view.now
                    && frame.uncle_depth == self.view.profile.uncle_depth
            })
            .cloned()
        {
            self.require(&frame.trace)?;
            return frame
                .uncles
                .iter()
                .map(|uncle| {
                    self.facts
                        .work
                        .get(&uncle.id)
                        .cloned()
                        .ok_or(Error::Invalid("missing verified uncle"))
                })
                .collect();
        }
        let mut ancestors = Vec::new();
        let mut cursor = self.parent(core)?;
        let mut ids = BTreeSet::new();
        let depth = usize::from(self.view.profile.uncle_depth);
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
                Parent::Root(anchor) => {
                    self.view.anchor(&anchor)?;
                    break;
                }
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
        if let Some(value) = self.facts.historical.get(&key) {
            return Ok(*value);
        }
        self.historical_unspent_points([(anchor, c)])?;
        Ok(self.facts.historical[&key])
    }

    pub(super) fn historical_unspent_many(
        &mut self,
        anchor: &Anchor,
        commitments: &[secp::pedersen::Commitment],
    ) -> Result<()> {
        self.historical_unspent_points(commitments.iter().copied().map(|key| (anchor, key)))
    }

    pub(super) fn historical_unspent_points<'p>(
        &mut self,
        points: impl IntoIterator<Item = (&'p Anchor, secp::pedersen::Commitment)>,
    ) -> Result<()> {
        let mut missing: Vec<_> = points
            .into_iter()
            .filter(|(anchor, key)| {
                !self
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
        self.budget.check()?;
        // Rewind native history once for the whole group of missing points.
        let first = missing[0].0;
        let values = if first == missing.last().unwrap().0 {
            let keys: Vec<_> = missing.iter().map(|(_, key)| *key).collect();
            self.view
                .unspent_groups(&[(first, &keys)], &mut self.facts.output_history)?
        } else {
            let groups: Vec<_> = missing
                .iter()
                .map(|(anchor, key)| (*anchor, std::slice::from_ref(key)))
                .collect();
            self.view.unspent_groups(&groups, &mut self.facts.output_history)?
        };
        if values.len() != missing.len() {
            return Err(Error::Invalid("historical output result shape"));
        }
        for ((anchor, key), value) in missing.iter().zip(values) {
            self.facts
                .historical
                .insert((anchor.height, anchor.hash, key.0), value);
        }
        self.budget.check()
    }
    fn check_inventory_anchor(&mut self, anchor: &Anchor) -> Result<()> {
        let key = (anchor.height, anchor.hash);
        if !self.checked_inventory_anchors.contains(&key) {
            self.view.anchor(anchor)?;
            self.checked_inventory_anchors.insert(key);
        }
        Ok(())
    }

    pub(super) fn inventory(&mut self, work: &Work) -> Result<Arc<CheckedInventory>> {
        let job = work.job();
        let inventory = job.inventory;
        self.check_inventory_anchor(&job.anchor)?;
        if let Some(known) = self.facts.catalogues.get(&inventory).cloned() {
            self.inventory_context(job, &known.inventory)?;
            self.require(&known.trace)?;
            return Ok(known);
        }
        let inv: Inventory = self.object(inventory)?;
        self.inventory_context(job, &inv)?;
        let rows = usize::from(self.view.profile.coupon_rows());
        if self
            .facts
            .catalogue_scan
            .as_ref()
            .is_none_or(|scan| scan.inventory != inventory)
        {
            self.facts.catalogue_scan = Some(CatalogueScan {
                inventory,
                pages: inv.pages.into(),
                next: 0,
                commitments: BTreeSet::new(),
                excesses: BTreeSet::new(),
            });
        }
        loop {
            self.budget.check()?;
            let next = self.facts.catalogue_scan.as_ref().unwrap().next;
            if next == inv.pages.len() {
                break;
            }
            let key = Key::new(Kind::CouponPage, inv.pages[next]);
            let points = self.coupon_page_points(key)?;
            // Promotion still needs the exact payload of every page,
            // including pages whose points came from a warm cache.
            self.acquired.insert(key);
            if points.len() != rows {
                return Err(Error::CandidateRejected("inventory page width"));
            }
            let scan = self.facts.catalogue_scan.as_mut().unwrap();
            for &(commitment, excess) in points.iter() {
                if !scan.commitments.insert(commitment) || !scan.excesses.insert(excess) {
                    return Err(Error::CandidateRejected("inventory C/E uniqueness"));
                }
            }
            scan.next += 1;
        }
        self.facts.catalogue_scan = None;
        let trace = self.facts.leaves[&Key::new(Kind::Inventory, inventory)].clone();
        let checked = Arc::new(CheckedInventory {
            inventory: inv,
            trace,
        });
        self.facts.catalogues.insert(inventory, checked.clone());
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
        self.check_inventory_anchor(&inventory.epoch)
    }

    fn coupon_page_points(&mut self, key: Key) -> Result<Arc<[(Point, Point)]>> {
        if let Some(points) = self.facts.coupon_pages.get(&key.id) {
            return Ok(points.clone());
        }
        let bytes = self.source.read(key)?;
        self.budget.check()?;
        let points = CouponPage::encoded_coupons(&bytes)?
            .into_iter()
            .map(|coupon| {
                let (output, kernel) = native::reward_bytes(coupon.output, coupon.kernel)
                    .map_err(native::candidate_data_error)?;
                Ok((output.commitment().0, kernel.excess.0))
            })
            .collect::<Result<Arc<[_]>>>()?;
        self.facts.coupon_pages.insert(key.id, points.clone());
        Ok(points)
    }
}
