use super::*;

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PayoutRecord {
    pub anchor: Anchor,
    pub parent: Parent,
    pub receipts: Vec<ReceiptRow>,
    pub accounts: Vec<AccountRow>,
    pub difficulty: u64,
    pub current_units: u16,
    pub paid: u64,
    pub finder: u64,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ReceiptRow {
    pub work_id: Id,
    pub account: Point,
    pub class: u8,
    pub difficulty: u64,
    pub(crate) timestamp: i64,
    pub(crate) height: u64,
    pub(crate) edge_bits: u8,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct AccountRow {
    pub account: Point,
    pub inventory: Id,
    pub units: u16,
    pub outcomes: Vec<Outcome>,
}

impl AccountRow {
    pub(crate) fn payable(&self) -> u64 {
        self.outcomes
            .iter()
            .filter(|row| row.verdict == CouponVerdict::Payable)
            .map(|row| row.value)
            .sum()
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Outcome {
    pub row: u8,
    pub selected: Option<(u8, Id)>,
    pub verdict: CouponVerdict,
    pub value: u64,
}

// Discriminants are the codes exposed by local status.
#[repr(u8)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum CouponVerdict {
    Payable = 0,
    Exhausted = 1,
    PresentAtBirth = 2,
    WrongAmount = 3,
    WrongFeatures = 4,
    InvalidProof = 5,
    InvalidKernel = 6,
    InvalidAuthorization = 7,
    DuplicateCommitment = 8,
    DuplicateExcess = 9,
}

// The bounded receipt count and u64 difficulty leave room for all u128 products.
fn apportion(units: u16, anchor: &Id, total: u128) -> impl FnMut(u128) -> u16 {
    let digest = hash("PAYOUT_ROUNDING", anchor);
    let offset = u128::from_be_bytes(digest[..16].try_into().unwrap()) % total;
    let mut scaled_prefix = offset;
    let mut previous = 0;
    move |work| {
        scaled_prefix += u128::from(units) * work;
        let cumulative_units = (scaled_prefix / total) as u16;
        let allocated = cumulative_units - previous;
        previous = cumulative_units;
        allocated
    }
}

impl Financial {
    /// Coupon choices are made for the historical window in account order.
    /// Settle the finder's historical entitlement in its native reward.
    pub(crate) fn settle(&self, account: Point) -> Settlement {
        let own_coupons = self
            .record
            .accounts
            .iter()
            .find(|row| row.account == account)
            .map_or(0, AccountRow::payable);
        Settlement {
            finder: self.record.finder + own_coupons,
            coupons: self
                .coupons
                .iter()
                .filter_map(|&(owner, output, kernel)| {
                    (owner != account).then_some((output, kernel))
                })
                .collect(),
        }
    }
}

fn first_unspent_coupons<K, C: Copy + Ord>(
    rows: &[(K, Vec<C>)],
    mut query: impl FnMut(&[C]) -> Result<Vec<bool>>,
) -> Result<Vec<(&K, u8, C)>> {
    let mut unresolved = vec![true; rows.len()];
    let mut selected = Vec::new();
    for leaf in 0..crate::codec::COUPON_LEAVES_PER_ROW {
        let needed: BTreeSet<_> = rows
            .iter()
            .zip(&unresolved)
            .filter(|(_, pending)| **pending)
            .filter_map(|((_, commitments), _)| commitments.get(leaf).copied())
            .collect();
        if needed.is_empty() {
            break;
        }
        let commitments: Vec<_> = needed.into_iter().collect();
        let values = query(&commitments)?;
        if values.len() != commitments.len() {
            return Err(Error::Invalid("historical output result shape"));
        }
        let present: BTreeMap<_, _> = commitments.iter().copied().zip(values).collect();
        for ((row, commitments), pending) in rows.iter().zip(&mut unresolved) {
            if !*pending {
                continue;
            }
            if let Some(commitment) = commitments.get(leaf) {
                if !present[commitment] {
                    *pending = false;
                    selected.push((row, leaf as u8, *commitment));
                }
            }
        }
    }
    Ok(selected)
}

impl<S: Source> Validator<'_, '_, S> {
    fn coupon_check(
        &mut self,
        slot: CouponSlot,
        material: &CouponMaterial,
        owner: Point,
        epoch: &Anchor,
        value: u64,
    ) -> Result<CouponVerdict> {
        let (output, kernel) = (&material.output, &material.kernel);
        let key = (slot, owner, epoch.height, epoch.hash, value);
        if let Some(verdict) = self.state.facts.coupons.get(&key) {
            return Ok(*verdict);
        }
        self.state.budget().check()?;
        let verdict = if !native::coupon_amount_valid(output, kernel, value)? {
            CouponVerdict::WrongAmount
        } else if !output.is_coinbase() || !kernel.is_coinbase() {
            CouponVerdict::WrongFeatures
        } else if !native::kernel_passes_floor(kernel) {
            CouponVerdict::InvalidKernel
        } else if !native::output_proof_valid(output) {
            CouponVerdict::InvalidProof
        } else {
            match native::commitment_key(kernel.excess) {
                Ok(public) if native::kernel_signature_valid(kernel, &public) => {
                    let auth = CouponAuth {
                        pool_id: self.view.profile.pool_id,
                        owner,
                        epoch: epoch.clone(),
                        reward_id: material.reward_id,
                    };
                    if native::signature_valid(material.owner_auth, id(&auth)?, &public) {
                        CouponVerdict::Payable
                    } else {
                        CouponVerdict::InvalidAuthorization
                    }
                }
                _ => CouponVerdict::InvalidKernel,
            }
        };
        self.state.facts.coupons.insert(key, verdict);
        Ok(verdict)
    }

    pub fn plan(&mut self, parent: &Parent, anchor: &Anchor, fees: u64) -> Result<Financial> {
        let subsidy = self.view.profile.subsidy();
        let reward = subsidy
            .checked_add(fees)
            .ok_or(Error::Invalid("reward overflow"))?;
        if let Some(state) = self.cached_plan(parent, anchor)? {
            let mut financial = state.financial.clone();
            if fees > 0 {
                let finder = reward
                    .checked_sub(financial.record.paid)
                    .ok_or(Error::Invalid("overpayment"))?;
                Arc::make_mut(&mut financial.record).finder = finder;
            }
            return Ok(financial);
        }
        self.keys.clear();
        let target = self.view.target(anchor)?.difficulty.to_num();
        let (difficulty, evidence) = self.share_difficulty_at(parent, anchor.height, target)?;
        let mut record = PayoutRecord {
            anchor: anchor.clone(),
            parent: parent.clone(),
            difficulty,
            current_units: 0,
            receipts: Vec::new(),
            accounts: Vec::new(),
            paid: 0,
            finder: 0,
        };
        let mut coupons = Vec::new();
        record.finder = self.distribute_payout(
            parent,
            anchor,
            (target, difficulty),
            Some(&mut record),
            |owner, _, output, kernel| coupons.push((owner, output, kernel)),
        )?;
        record.paid = subsidy - record.finder;
        let mut financial = Financial {
            record: Arc::new(record),
            coupons,
        };
        self.state.facts.payout = Some(Arc::new(PayoutState {
            financial: financial.clone(),
            keys: std::mem::take(&mut self.keys),
            retarget: evidence,
            checked_at: self.view.now,
        }));
        if fees > 0 {
            Arc::make_mut(&mut financial.record).finder = reward - financial.record.paid;
        }
        Ok(financial)
    }

    pub(super) fn settlement_for(&mut self, work: &Work) -> Result<Settlement> {
        let job = work.job();
        if let Some(state) = self.cached_plan(&job.parent, &job.anchor)? {
            return Ok(state.financial.settle(job.account));
        }
        let mut settlement = Settlement {
            finder: self.view.profile.subsidy(),
            coupons: Vec::new(),
        };
        self.distribute_payout(
            &job.parent,
            &job.anchor,
            (work.native_target, job.difficulty),
            None,
            |owner, value, output, kernel| {
                if owner != job.account {
                    settlement.finder -= value;
                    settlement.coupons.push((output, kernel));
                }
            },
        )?;
        Ok(settlement)
    }

    fn cached_plan(
        &mut self,
        parent: &Parent,
        anchor: &Anchor,
    ) -> Result<Option<Arc<PayoutState>>> {
        let state = self.state.facts.payout.clone().filter(|state| {
            self.reuse_plans
                && state.financial.record.parent == *parent
                && state.financial.record.anchor == *anchor
        });
        if let Some(state) = &state {
            self.view.anchor(anchor)?;
            self.require_history(parent, state.retarget)?;
            self.require_keys(&state.keys)?;
        }
        Ok(state)
    }

    /// Emit payable coupons in account and denomination order. Return the
    /// subsidy left after those payments, before redirecting the finder's own.
    fn distribute_payout(
        &mut self,
        parent: &Parent,
        anchor: &Anchor,
        (target, difficulty): (u64, u64),
        mut report: Option<&mut PayoutRecord>,
        mut pay: impl FnMut(Point, u64, Output, TxKernel),
    ) -> Result<u64> {
        let current = u128::from(difficulty.min(target));
        let contributions = self.payout_contributions(
            parent,
            anchor.height,
            self.view.profile.receipt_window().saturating_sub(1),
            self.view.profile.payout_work_limit(target) - current,
        )?;
        let units = self.view.profile.unit_budget();
        let mut accounts: BTreeMap<Point, AccountAllocation> = BTreeMap::new();
        let mut primary_owner = None;
        for (w, class, credited) in contributions {
            self.state.budget().check()?;
            let inventory = self.inventory(&w)?;
            let birth = w.job().anchor.height;
            let expires = birth
                .checked_add(self.view.profile.lifetime())
                .ok_or(Error::Invalid("expiry overflow"))?;
            if !(birth <= anchor.height && anchor.height < expires) {
                return Err(Error::Invalid("receipt payout expiry"));
            }
            if let Some(report) = &mut report {
                report.receipts.push(ReceiptRow {
                    work_id: w.id,
                    account: w.job.account,
                    class,
                    difficulty: w.job.difficulty,
                    timestamp: w.header.timestamp.timestamp(),
                    height: w.header.height,
                    edge_bits: w.header.pow.edge_bits(),
                });
            }
            let a = accounts
                .entry(w.job.account)
                .and_modify(|allocation| allocation.renew(&w, &inventory))
                .or_insert_with(|| AccountAllocation::new(w.clone(), inventory));
            a.work += credited * if class == 0 { 20 } else { 16 };
            if class == 0 {
                primary_owner = Some(w.job.account);
            } else {
                accounts
                    .get_mut(&primary_owner.ok_or(Error::Invalid("uncle without primary"))?)
                    .ok_or(Error::Invalid("primary allocation"))?
                    .work += credited;
            }
        }
        // Current work has a fixed final interval independent of the
        // finder's account and the uncles named by the current job.
        let current_weight = 20 * current;
        let total = current_weight + accounts.values().map(|account| account.work).sum::<u128>();
        let mut allocate = apportion(units, &anchor.hash, total);
        for account in accounts.values_mut() {
            account.units = allocate(account.work);
        }
        if let Some(report) = &mut report {
            report.current_units = allocate(current_weight);
        }
        let mut rows = Vec::new();
        for (&owner, allocation) in &accounts {
            for row in 0..self.view.profile.coupon_rows() {
                if allocation.units & (1 << row) == 0 {
                    continue;
                }
                let slots = allocation.inventory.row_slots(row).collect();
                rows.push(((owner, row), slots));
            }
        }
        let selected = first_unspent_coupons(&rows, |coupons| {
            let commitments = coupons
                .iter()
                .map(|slot| {
                    self.state
                        .facts
                        .coupon_pages
                        .get(&slot.page)
                        .and_then(|points| points.get(slot.index))
                        .map(|&(commitment, _)| grin_util::secp::pedersen::Commitment(commitment))
                        .ok_or(Error::Invalid("missing verified coupon point"))
                })
                .collect::<Result<Vec<_>>>()?;
            self.historical_unspent_points(commitments.iter().copied().map(|key| (anchor, key)))?;
            Ok(commitments
                .iter()
                .map(|key| self.state.facts.historical[&(anchor.height, anchor.hash, key.0)])
                .collect())
        })?;
        let mut selected = selected
            .into_iter()
            .map(|(&row, leaf, slot)| Ok((row, (leaf, slot, self.coupon(slot)?))))
            .collect::<Result<BTreeMap<_, _>>>()?;
        self.historical_unspent_points(selected.iter().map(|((owner, _), (_, _, material))| {
            (
                &accounts[owner].receipt.job().anchor,
                material.output.commitment(),
            )
        }))?;
        let mut cs = BTreeSet::new();
        let mut es = BTreeSet::new();
        let mut remaining = self.view.profile.subsidy();
        for (owner, allocation) in accounts {
            let AccountAllocation {
                units: allocated,
                receipt,
                inventory,
                ..
            } = allocation;
            let birth = &receipt.job().anchor;
            let epoch = &inventory.epoch;
            let mut outcomes = Vec::new();
            for row in 0..self.view.profile.coupon_rows() {
                if allocated & (1 << row) == 0 {
                    continue;
                }
                let value = self.view.profile.face(row)?;
                let (selected, verdict) = if let Some((leaf, slot, material)) =
                    selected.remove(&(owner, row))
                {
                    self.state.budget().check()?;
                    let (output, kernel) = (&material.output, &material.kernel);
                    let verdict = if self.historical_unspent(birth, output.commitment())? {
                        CouponVerdict::PresentAtBirth
                    } else {
                        let intrinsic = self.coupon_check(slot, &material, owner, epoch, value)?;
                        if intrinsic != CouponVerdict::Payable {
                            intrinsic
                        } else if cs.contains(&output.commitment().0) {
                            CouponVerdict::DuplicateCommitment
                        } else if es.contains(&kernel.excess.0) {
                            CouponVerdict::DuplicateExcess
                        } else {
                            CouponVerdict::Payable
                        }
                    };
                    if verdict == CouponVerdict::Payable {
                        cs.insert(output.commitment().0);
                        es.insert(kernel.excess.0);
                        remaining = remaining
                            .checked_sub(value)
                            .ok_or(Error::Invalid("overpayment"))?;
                        pay(owner, value, *output, *kernel);
                    }
                    (Some((leaf, material.coupon_id)), verdict)
                } else {
                    (None, CouponVerdict::Exhausted)
                };
                if report.is_some() {
                    outcomes.push(Outcome {
                        row,
                        selected,
                        verdict,
                        value,
                    });
                }
            }
            if let Some(report) = &mut report {
                report.accounts.push(AccountRow {
                    account: owner,
                    inventory: receipt.job().inventory,
                    units: allocated,
                    outcomes,
                });
            }
        }
        // Binary encoding pays k units with at most k outputs.
        if cs.len() > usize::from(units) {
            return Err(Error::Invalid("payout output envelope"));
        }
        Ok(remaining)
    }
}

#[cfg(test)]
#[path = "payout_tests.rs"]
mod tests;

#[cfg(test)]
#[path = "economic_tests.rs"]
mod economic_tests;

#[cfg(test)]
#[path = "coupon_tests.rs"]
mod coupon_tests;
