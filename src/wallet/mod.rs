mod lifecycle;
pub mod payments;

const RESTORE_DERIVATION_GAP: u32 = 2048;

pub(crate) fn format_amount(value: u64) -> String {
    format!(
        "{}.{:09} GRIN",
        value / 1_000_000_000,
        value % 1_000_000_000
    )
}

pub(crate) fn dir(data: &std::path::Path) -> std::path::PathBuf {
    data.join("wallet")
}
pub(crate) fn seed_path(data: &std::path::Path) -> std::path::PathBuf {
    dir(data).join("wallet_data/wallet.seed")
}
pub(crate) fn exists(data: &std::path::Path) -> Result<bool> {
    let wallet = dir(data);
    for directory in [&wallet, &wallet.join("wallet_data")] {
        match std::fs::symlink_metadata(directory) {
            Ok(metadata) if !metadata.is_dir() || metadata.file_type().is_symlink() => {
                return Err(Error::Invalid("wallet directory must be a real directory"))
            }
            Ok(_) => {}
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
            Err(error) => return Err(error.into()),
        }
    }
    match std::fs::symlink_metadata(seed_path(data)) {
        Ok(metadata) if metadata.is_file() && !metadata.file_type().is_symlink() => Ok(true),
        Ok(_) => Err(Error::Invalid("Grin wallet seed must be a regular file")),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(false),
        Err(error) => Err(error.into()),
    }
}

use crate::{
    codec::*,
    native::{self, View},
    objects::{Key, Kind, Source},
    storage::{Object, Snapshot, Store},
    Error, Result,
};
use grin_core::{
    core::{KernelFeatures, Output, OutputFeatures, TxKernel},
    libtx::{aggsig, proof},
};
use grin_keychain::{ExtKeychain, Identifier, Keychain, SwitchCommitmentType};
use grin_util::{secp, static_secp_instance};
use grin_wallet_libwallet::{NodeClient, WalletBackend};
use std::{
    collections::BTreeSet,
    sync::{atomic::Ordering, Mutex},
};

pub struct Signer {
    keychain: ExtKeychain,
    account_secret: secp::key::SecretKey,
    account: Point,
    rewound_pages: Mutex<(BTreeSet<Id>, Option<u32>)>,
}
#[derive(Clone)]
pub struct Reward {
    pub output: Output,
    pub kernel: TxKernel,
    pub path: Identifier,
}
type FinderReward = (Anchor, u64, Reward);

impl<C: NodeClient + 'static> payments::Payments<C> {
    pub(crate) fn catalogue_recovery_pending(&self) -> bool {
        self.pending_catalogue.load(Ordering::Acquire)
    }

    fn require_catalogue_ready(&self) -> Result<()> {
        if self.catalogue_recovery_pending() {
            return Err(Error::Invalid(
                "wallet is waiting to recover its coupon catalogue",
            ));
        }
        Ok(())
    }

    fn preserve_catalogue_derivation(
        &self,
        account: [u8; 33],
        floor: u32,
        recovered_floor: Option<u32>,
    ) -> crate::Result<()> {
        if account != self.account {
            return Err(Error::Invalid("reward signer account"));
        }
        let mut finder = self.finder.lock().unwrap_or_else(|e| e.into_inner());
        self.with_backend(|backend| {
            let parent = WalletBackend::<C, ExtKeychain>::default_path();
            let next = backend.current_child_index(&parent)?;
            let invalidate_below = if next < floor {
                let mut batch = backend.batch(self.mask.as_ref())?;
                batch.save_child_index(&parent, floor)?;
                batch.commit()?;
                Some(floor)
            } else {
                recovered_floor
            };
            if finder.as_ref().is_some_and(|(_, _, reward)| {
                reward.path.parent_path() == parent
                    && invalidate_below
                        .is_some_and(|floor| reward.path.to_path().last_path_index() < floor)
            }) {
                *finder = None;
            }
            Ok(())
        })
        .map_err(|error| crate::Error::NativeUnavailable(format!("catalogue derivation: {error}")))
    }

    fn catalogue_next_child(&self) -> crate::Result<u32> {
        self.with_backend(|backend| {
            Ok(backend.current_child_index(&WalletBackend::<C, ExtKeychain>::default_path())?)
        })
        .map_err(|error| crate::Error::NativeUnavailable(format!("catalogue derivation: {error}")))
    }

    fn reserve_reward_paths(&self, count: usize) -> crate::Result<Vec<Identifier>> {
        if count == 0 {
            return Ok(Vec::new());
        }
        let (mut path, child, indices) = self
            .with_backend(|backend| {
                let (parent, start) = self.require_allocation_ready(backend)?;
                let end = start
                    .checked_add(
                        u32::try_from(count).map_err(|_| Error::Capacity("wallet derivation"))?,
                    )
                    .ok_or(Error::Invalid("wallet derivation capacity exhausted"))?;
                let mut path = parent.to_path();
                let child = usize::from(path.depth);
                if child >= path.path.len() {
                    return Err(Error::Invalid("wallet derivation path is full"));
                }
                path.depth += 1;
                // Use the same default allocator as Grin's change outputs.
                // Commit every reservation before any proof can leave the wallet.
                let mut batch = backend.batch(self.mask.as_ref())?;
                batch.save_child_index(&parent, end)?;
                batch.commit()?;
                Ok((path, child, start..end))
            })
            .map_err(|error| crate::Error::NativeUnavailable(format!("reward key: {error}")))?;
        Ok(indices
            .map(|index| {
                path.path[child] = index.into();
                Identifier::from_path(&path)
            })
            .collect())
    }
    pub fn reward(&self, signer: &Signer, value: u64) -> crate::Result<Reward> {
        self.require_catalogue_ready()
            .map_err(|error| crate::Error::NativeUnavailable(error.to_string()))?;
        let path = self
            .reserve_reward_paths(1)?
            .pop()
            .expect("one reward path");
        signer.reward(value, path)
    }
    pub(crate) fn finder_reward(
        &self,
        signer: &Signer,
        anchor: &crate::codec::Anchor,
        value: u64,
    ) -> crate::Result<Reward> {
        if signer.account() != self.account {
            return Err(crate::Error::Invalid("finder signer and wallet differ"));
        }
        let mut cached = self.finder.lock().unwrap_or_else(|e| e.into_inner());
        self.require_child_indices_reconciled()
            .map_err(|error| crate::Error::NativeUnavailable(error.to_string()))?;
        if let Some((parent, amount, reward)) = cached.as_ref() {
            if parent == anchor && *amount == value {
                return Ok(reward.clone());
            }
        }
        // Every job using this reward extends the same native parent. Only
        // one of those sibling blocks can pay it on a given Grin chain.
        let reward = self.reward(signer, value)?;
        *cached = Some((anchor.clone(), value, reward.clone()));
        Ok(reward)
    }
}

pub(crate) struct CataloguePlan {
    pub inventory: Id,
    pub previous: Option<Vec<u8>>,
    pub bytes: Vec<u8>,
    pub objects: Vec<Object>,
    pub(crate) derivation_floor: Option<u32>,
}

#[derive(Default, PartialEq, Eq)]
pub(crate) struct CatalogueHistory {
    pub(crate) reusable: Option<WalletCatalogue>,
    pub(crate) payable_pages: BTreeSet<Id>,
}

#[derive(Clone)]
pub(crate) struct CatalogueFreshness {
    reusable: Option<WalletCatalogue>,
    uses_history_registration: bool,
    covered_pages: BTreeSet<Id>,
}

impl CatalogueFreshness {
    pub(crate) fn invalidated_by(&self, current: &CatalogueHistory) -> bool {
        (self.uses_history_registration && current.reusable != self.reusable)
            || !current.payable_pages.is_subset(&self.covered_pages)
    }
}

/// Owned wallet work. The source snapshot must be released before materializing
/// the requested proofs; a draft is never a publishable registration.
pub(crate) struct CatalogueDraft {
    owner: Point,
    stored_floor: Option<u32>,
    recovered_floor: Option<u32>,
    freshness: CatalogueFreshness,
    previous: Option<Vec<u8>>,
    restore_pages: bool,
    pool_id: Id,
    birth: Anchor,
    revision: u64,
    inventory: Inventory,
    pages: Option<Vec<CouponPage>>,
    replacements: Vec<(usize, usize, u64)>,
}
impl CatalogueDraft {
    pub(crate) fn freshness(&self) -> CatalogueFreshness {
        self.freshness.clone()
    }

    pub(crate) fn materialize<C: grin_wallet_libwallet::NodeClient + 'static>(
        self,
        signer: &Signer,
        payments: &payments::Payments<C>,
        mut check: impl FnMut() -> Result<()>,
    ) -> Result<CataloguePlan> {
        if signer.account != self.owner || payments.account != self.owner {
            return Err(Error::Invalid("registration draft owner"));
        }
        check()?;
        if let Some(floor) = self.stored_floor.max(self.recovered_floor) {
            payments.preserve_catalogue_derivation(self.owner, floor, self.recovered_floor)?;
        }
        let Some(mut pages) = self.pages else {
            let bytes = self.previous.ok_or(Error::View)?;
            let mut derivation_floor = self
                .recovered_floor
                .filter(|&floor| self.stored_floor.is_none_or(|previous| floor > previous));
            if self.stored_floor.is_none() || payments.catalogue_recovery_pending() {
                derivation_floor = Some(payments.catalogue_next_child()?);
            }
            return Ok(CataloguePlan {
                inventory: decode::<WalletCatalogue>(&bytes)?.inventory,
                previous: Some(bytes.clone()),
                bytes,
                objects: Vec::new(),
                derivation_floor,
            });
        };
        payments
            .require_child_indices_reconciled()
            .map_err(|error| Error::NativeUnavailable(error.to_string()))?;
        if payments.catalogue_recovery_pending()
            && self.stored_floor.is_none()
            && self.recovered_floor.is_none()
            && !payments.restore_gap_applied.load(Ordering::Acquire)
        {
            // Unpublished coupons can still be live beyond the scanned floor.
            let gap = RESTORE_DERIVATION_GAP + rand::random_range(0..RESTORE_DERIVATION_GAP);
            let floor = payments
                .catalogue_next_child()?
                .checked_add(gap)
                .ok_or(Error::Invalid("wallet derivation capacity exhausted"))?;
            payments.preserve_catalogue_derivation(self.owner, floor, None)?;
            payments.restore_gap_applied.store(true, Ordering::Release);
        }
        let CatalogueDraft {
            previous,
            restore_pages,
            pool_id,
            birth,
            revision,
            mut inventory,
            replacements,
            ..
        } = self;
        let paths = payments.reserve_reward_paths(replacements.len())?;
        let mut changed = BTreeSet::new();
        for ((page, index, value), path) in replacements.into_iter().zip(paths) {
            check()?;
            let reward = signer.reward(value, path)?;
            let coupon = signer.coupon(&reward, pool_id, &inventory.epoch, value)?;
            let coupons = &mut pages[page].coupons.0;
            if index == coupons.len() {
                coupons.push(coupon);
            } else {
                coupons[index] = coupon;
            }
            changed.insert(page);
        }
        check()?;
        if restore_pages {
            // This store has no wallet record pinning the recovered pages.
            // Publish the whole catalogue atomically with that record.
            changed.extend(0..pages.len());
        }
        let mut objects = Vec::with_capacity(changed.len() + 1);
        for page in changed {
            let object = Object::content(&pages[page])?;
            inventory.pages[page] = object.key.id;
            objects.push(object);
        }
        let descriptor = Object::content(&inventory)?;
        let iid = descriptor.key.id;
        let bytes = encode(&WalletCatalogue {
            pool_id,
            owner: signer.account,
            birth,
            revision,
            inventory: iid,
        })?;
        if previous.is_none() || !objects.is_empty() {
            objects.push(descriptor);
        }
        let next_child = payments.catalogue_next_child()?;
        Ok(CataloguePlan {
            inventory: iid,
            previous,
            bytes,
            objects,
            derivation_floor: Some(next_child),
        })
    }
}
pub fn sign(secret: &secp::key::SecretKey, message: Id) -> Result<Sig> {
    let handle = static_secp_instance();
    let secp = handle.lock();
    let public = secp::key::PublicKey::from_secret_key(&secp, secret)
        .map_err(|_| Error::Invalid("signing key"))?;
    let msg = secp::Message::from_slice(&message).map_err(|_| Error::Invalid("signing message"))?;
    let signature = aggsig::sign_single(&secp, &msg, secret, None, Some(&public))
        .map_err(|_| Error::Invalid("native signature"))?;
    native::native_bytes(&signature)?
        .try_into()
        .map_err(|_| Error::Invalid("signature width"))
}
impl Signer {
    pub(crate) fn resume_catalogue_allocator<C: grin_wallet_libwallet::NodeClient + 'static>(
        &self,
        store: &Store,
        payments: &payments::Payments<C>,
        wallet_existed: bool,
    ) -> Result<()> {
        let mut floor = store.wallet_derivation_floor()?;
        let registration = store.wallet_catalogue()?;
        if let Some(bytes) = &registration {
            let registration: WalletCatalogue = decode(bytes)?;
            if registration.owner != self.account {
                return Err(Error::Invalid("wallet catalogue owner"));
            }
            if floor.is_none() {
                let rewind = (|| {
                    let inventory: Inventory =
                        decode(&store.read(Key::new(Kind::Inventory, registration.inventory))?)?;
                    let pages = inventory.pages.into_iter().collect();
                    self.rewind_catalogue_floor(store, &pages, &BTreeSet::new())
                })();
                match rewind {
                    Ok(rewound) => floor = Some(rewound.unwrap_or(0)),
                    Err(Error::Unavailable(_)) => {}
                    Err(error) => return Err(error),
                }
            }
        }
        if let Some(floor) = floor {
            payments.preserve_catalogue_derivation(self.account, floor, None)?;
            if registration.is_some() {
                return Ok(());
            }
        }
        if wallet_existed {
            // Verified pool history can recover a catalogue even if the local store was lost.
            payments.pending_catalogue.store(true, Ordering::Release);
        }
        Ok(())
    }

    fn rewind_catalogue_floor(
        &self,
        store: &impl Source,
        pages: &BTreeSet<Id>,
        trusted_local: &BTreeSet<Id>,
    ) -> Result<Option<u32>> {
        let mut rewound = self
            .rewound_pages
            .lock()
            .map_err(|_| Error::Invalid("wallet catalogue rewind cache poisoned"))?;
        let parent = ExtKeychain::derive_key_id(2, 0, 0, 0, 0);
        let builder = proof::ProofBuilder::new(&self.keychain);
        // Consecutive inventories can share most of their pages. Keep the
        // proof-recovered floor separate from locally trusted durable floors.
        let mut floor = rewound.1;
        for &id in pages
            .iter()
            .filter(|id| !rewound.0.contains(*id) && !trusted_local.contains(*id))
        {
            let page: CouponPage = decode(&store.read(Key::new(Kind::CouponPage, id))?)?;
            for coupon in &page.coupons.0 {
                let (output, _) = native::reward(coupon)?;
                // An unpublished coupon is invisible to the SDK's UTXO scan.
                let info = proof::rewind(
                    self.keychain.secp(),
                    &builder,
                    output.commitment(),
                    None,
                    output.proof,
                )
                .map_err(|_| Error::Invalid("coupon rangeproof rewind"))?;
                if let Some((_, path, _)) = info.filter(|(_, path, _)| path.parent_path() == parent)
                {
                    let next = path
                        .to_path()
                        .last_path_index()
                        .checked_add(1)
                        .ok_or(Error::Capacity("wallet derivation"))?;
                    floor = Some(floor.unwrap_or(0).max(next));
                }
            }
        }
        let mut covered = pages.clone();
        covered.extend(trusted_local);
        *rewound = (covered, floor);
        Ok(floor)
    }

    pub(crate) fn from_keychain(keychain: ExtKeychain) -> Result<Self> {
        let account_secret = keychain
            .derive_key(
                0,
                &ExtKeychain::derive_key_id(2, 1, 0, 0, 0),
                SwitchCommitmentType::Regular,
            )
            .map_err(|_| Error::Invalid("account derivation"))?;
        let account = secp::key::PublicKey::from_secret_key(keychain.secp(), &account_secret)
            .map_err(|_| Error::Invalid("account public"))?
            .serialize_vec(keychain.secp(), true)
            .as_slice()
            .try_into()
            .map_err(|_| Error::Invalid("account width"))?;
        Ok(Self {
            keychain,
            account_secret,
            account,
            rewound_pages: Mutex::default(),
        })
    }
    pub fn account(&self) -> Point {
        self.account
    }
    pub(crate) fn sign_job(&self, job: &Job) -> Result<(Id, Sig)> {
        if job.account != self.account {
            return Err(Error::Invalid("job signer account"));
        }
        let job_id = id(job)?;
        Ok((job_id, sign(&self.account_secret, job_id)?))
    }
    pub(crate) fn reward(&self, value: u64, path: Identifier) -> Result<Reward> {
        let switch = SwitchCommitmentType::Regular;
        let commitment = self
            .keychain
            .commit(value, &path, switch)
            .map_err(|_| Error::Invalid("reward commitment"))?;
        let builder = proof::ProofBuilder::new(&self.keychain);
        let proof = proof::create(
            &self.keychain,
            &builder,
            value,
            &path,
            switch,
            commitment,
            None,
        )
        .map_err(|_| Error::Invalid("rangeproof creation"))?;
        let secret = self
            .keychain
            .derive_key(value, &path, switch)
            .map_err(|_| Error::Invalid("reward derivation"))?;
        let secp = static_secp_instance();
        let secp = secp.lock();
        let signer = native::KernelSigner::new(&secp, secret, KernelFeatures::Coinbase)?;
        let kernel = (0..native::MAX_KERNEL_FLOOR_ATTEMPTS)
            .find_map(|_| match signer.sign(&secp, None) {
                Ok(kernel) if native::kernel_passes_floor(&kernel) => Some(Ok(kernel)),
                Ok(_) => None,
                Err(error) => Some(Err(error)),
            })
            .transpose()?
            .ok_or_else(|| {
                Error::NativeUnavailable("reward kernel floor search exhausted".into())
            })?;
        let reward = Reward {
            output: Output::new(OutputFeatures::Coinbase, commitment, proof),
            kernel,
            path,
        };
        Ok(reward)
    }
    fn coupon(&self, reward: &Reward, pool_id: Id, epoch: &Anchor, value: u64) -> Result<Coupon> {
        let secret = self
            .keychain
            .derive_key(value, &reward.path, SwitchCommitmentType::Regular)
            .map_err(|_| Error::Invalid("coupon key"))?;
        let reward = crate::codec::Reward {
            output: Blob(native::native_bytes(&reward.output)?),
            kernel: Blob(native::native_bytes(&reward.kernel)?),
        };
        let fields = CouponAuth {
            pool_id,
            owner: self.account,
            epoch: epoch.clone(),
            reward_id: id(&reward)?,
        };
        Ok(Coupon {
            reward,
            owner_auth: sign(&secret, id(&fields)?)?,
        })
    }
    pub(crate) fn plan_catalogue(
        &self,
        store: &Snapshot,
        view: &View<'_>,
        history: &CatalogueHistory,
    ) -> Result<CatalogueDraft> {
        let previous_bytes = store.wallet_catalogue()?;
        let stored_floor = store.wallet_derivation_floor()?;
        let local_registration = previous_bytes
            .as_deref()
            .map(decode::<WalletCatalogue>)
            .transpose()?;
        let uses_history_registration = local_registration.is_none();
        let mut rewind_pages = history.payable_pages.clone();
        let mut trusted_local_pages = BTreeSet::new();
        let previous = local_registration.or_else(|| history.reusable.clone());
        let mut replacements = Vec::new();
        let mut revision = 0;
        let mut inventory = None;
        if let Some(previous) = &previous {
            if previous.pool_id == view.profile.pool_id && previous.owner == self.account {
                let bytes = store.read(Key::new(Kind::Inventory, previous.inventory))?;
                let candidate: Inventory = decode(&bytes)?;
                // Local registration pages are already covered by the durable
                // floor even after their coupon epoch closes to new jobs.
                if !uses_history_registration && stored_floor.is_some() {
                    trusted_local_pages.extend(candidate.pages);
                }
                // A reorg can displace the last preparation anchor while
                // leaving the coupon epoch on the canonical chain.
                if view
                    .profile
                    .coupon_epoch_valid(candidate.epoch.height, view.head.height)
                {
                    match view.anchor(&candidate.epoch) {
                        Ok(_) => {
                            if uses_history_registration || stored_floor.is_none() {
                                rewind_pages.extend(candidate.pages);
                            }
                            inventory = Some(candidate);
                        }
                        Err(Error::View) => {}
                        Err(error) => return Err(error),
                    }
                }
                if previous.birth == view.head {
                    revision = previous.revision;
                }
            }
        }
        let recovered_floor =
            self.rewind_catalogue_floor(store, &rewind_pages, &trusted_local_pages)?;
        let mut covered_pages = rewind_pages;
        covered_pages.extend(trusted_local_pages);
        let freshness = CatalogueFreshness {
            reusable: history.reusable.clone(),
            uses_history_registration,
            covered_pages,
        };
        let rows = view.profile.coupon_rows();
        let (inventory, pages) = if let Some(inventory) = inventory {
            let same_head = previous
                .as_ref()
                .is_some_and(|registration| registration.birth == view.head);
            // The previous registration already refreshed every present coupon at
            // this exact native anchor. Pending transactions do not change its UTXOs.
            if same_head && previous_bytes.is_some() {
                (inventory, None)
            } else {
                let pages = inventory
                    .page_keys()
                    .map(|key| decode::<CouponPage>(&store.read(key)?))
                    .collect::<Result<Vec<_>>>()?;
                if pages
                    .iter()
                    .any(|page| page.coupons.0.len() != usize::from(rows))
                {
                    return Err(Error::Invalid("wallet inventory page shape"));
                }
                let commitments = pages
                    .iter()
                    .flat_map(|page| &page.coupons.0)
                    .map(|coupon| Ok(native::reward(coupon)?.0.commitment()))
                    .collect::<Result<Vec<_>>>()?;
                let mut presence = view.unspent_many(&view.head, &commitments)?.into_iter();
                for index in 0..pages.len() {
                    for row in 0..rows {
                        if presence
                            .next()
                            .ok_or(Error::Invalid("wallet presence shape"))?
                        {
                            replacements.push((index, usize::from(row), view.profile.face(row)?));
                        }
                    }
                }
                (inventory, Some(pages))
            }
        } else {
            let count = COUPON_LEAVES_PER_ROW;
            let pages = vec![
                CouponPage {
                    coupons: List(vec![])
                };
                count
            ];
            for index in 0..count {
                for row in 0..rows {
                    replacements.push((index, usize::from(row), view.profile.face(row)?));
                }
            }
            (
                Inventory {
                    owner: self.account,
                    epoch: view.head.clone(),
                    pages: [[0; 32]; COUPON_LEAVES_PER_ROW],
                },
                Some(pages),
            )
        };
        if !replacements.is_empty() && previous.as_ref().is_some_and(|r| r.birth == view.head) {
            revision = revision
                .checked_add(1)
                .ok_or(Error::Capacity("registration revision"))?;
        }
        view.check()?;
        Ok(CatalogueDraft {
            owner: self.account,
            stored_floor,
            recovered_floor,
            freshness,
            restore_pages: previous_bytes.is_none() && previous.is_some(),
            previous: previous_bytes,
            pool_id: view.profile.pool_id,
            birth: view.head.clone(),
            revision,
            inventory,
            pages,
            replacements,
        })
    }
}

#[cfg(test)]
#[path = "mod_tests.rs"]
mod tests;

#[cfg(test)]
pub(crate) use tests::kernel;
