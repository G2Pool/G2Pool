pub mod payments;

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
    storage::{Object, Store},
    Error, Result,
};
use grin_core::{
    core::{KernelFeatures, Output, OutputFeatures, TxKernel},
    libtx::{aggsig, proof},
};
use grin_keychain::{ExtKeychain, Identifier, Keychain, SwitchCommitmentType};
use grin_util::{secp, static_secp_instance};

pub struct Signer {
    keychain: ExtKeychain,
    account_secret: secp::key::SecretKey,
    account: Point,
}
#[derive(Clone)]
pub struct Reward {
    pub output: Output,
    pub kernel: TxKernel,
    pub path: Identifier,
}
pub(crate) struct CataloguePlan {
    pub inventory: Id,
    pub previous: Option<Vec<u8>>,
    pub bytes: Vec<u8>,
    pub objects: Vec<Object>,
    pub(crate) reserved_rewards: Option<payments::RewardReservation>,
}
/// Owned wallet work. The source snapshot must be released before materializing
/// the requested proofs; a draft is never a publishable registration.
pub(crate) struct CatalogueDraft {
    owner: Point,
    stored_floor: Option<u32>,
    recovered_floor: Option<u32>,
    work: CatalogueWork,
}
enum CatalogueWork {
    Existing(Vec<u8>),
    Generate(Box<CatalogueGeneration>),
}
struct CatalogueGeneration {
    previous: Option<Vec<u8>>,
    restore_pages: bool,
    pool_id: Id,
    birth: Anchor,
    revision: u64,
    inventory: Inventory,
    pages: Vec<CouponPage>,
    replacements: Vec<(usize, usize, u64)>,
}
impl CatalogueDraft {
    pub(crate) fn materialize<C: grin_wallet_libwallet::NodeClient + 'static>(
        self,
        signer: &Signer,
        payments: &payments::Payments<C>,
        mut check: impl FnMut() -> Result<()>,
    ) -> Result<CataloguePlan> {
        if signer.account != self.owner {
            return Err(Error::Invalid("registration draft owner"));
        }
        check()?;
        if let Some(floor) = self.stored_floor.max(self.recovered_floor) {
            payments.preserve_catalogue_derivation(self.owner, floor, self.recovered_floor)?;
        }
        let generation = match self.work {
            CatalogueWork::Existing(bytes) => {
                let mut plan = CataloguePlan::existing(bytes)?;
                if self.stored_floor.is_none() || payments.catalogue_recovery_pending() {
                    plan.reserved_rewards = Some(
                        payments
                            .hold_unpublished_rewards(Vec::new(), payments.catalogue_next_child()?),
                    );
                }
                return Ok(plan);
            }
            CatalogueWork::Generate(generation) => generation,
        };
        let CatalogueGeneration {
            previous,
            restore_pages,
            pool_id,
            birth,
            revision,
            mut inventory,
            mut pages,
            replacements,
        } = *generation;
        // Grin proofs commit amounts and wallet keys. Coupon authorization
        // binds them to the epoch only when the catalogue is assembled.
        let amounts: Vec<_> = replacements.iter().map(|&(_, _, value)| value).collect();
        let mut rewards =
            payments.prepare_unpublished_rewards(signer, &amounts, &mut check)?;
        let mut changed = std::collections::BTreeSet::new();
        for ((page, index, value), (_, reward)) in replacements.into_iter().zip(rewards.iter()) {
            let coupon = signer.coupon(reward, pool_id, &inventory.epoch, value)?;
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
        let reserved_rewards = Some(
            payments.hold_unpublished_rewards(rewards.drain(..amounts.len()).collect(), next_child),
        );
        Ok(CataloguePlan {
            inventory: iid,
            previous,
            bytes,
            objects,
            reserved_rewards,
        })
    }
}
impl CataloguePlan {
    fn existing(bytes: Vec<u8>) -> Result<Self> {
        Ok(Self {
            inventory: decode::<WalletCatalogue>(&bytes)?.inventory,
            previous: Some(bytes.clone()),
            bytes,
            objects: Vec::new(),
            reserved_rewards: None,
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
#[cfg(test)]
pub(crate) fn kernel(secret: secp::key::SecretKey, features: KernelFeatures) -> Result<TxKernel> {
    let secp = static_secp_instance();
    let secp = secp.lock();
    native::KernelSigner::new(&secp, secret, features)?.sign(&secp, None)
}
impl Signer {
    pub(crate) fn resume_catalogue_allocator<C: grin_wallet_libwallet::NodeClient + 'static>(
        &self,
        store: &Store,
        payments: &payments::Payments<C>,
        wallet_existed: bool,
    ) -> Result<()> {
        if let Some(bytes) = store.wallet_catalogue()? {
            let registration: WalletCatalogue = decode(&bytes)?;
            if registration.owner != self.account {
                return Err(Error::Invalid("wallet catalogue owner"));
            }
            let mut floor = store.wallet_derivation_floor()?;
            if floor.is_none() {
                let rewind = (|| {
                    let inventory =
                        decode(&store.read(Key::new(Kind::Inventory, registration.inventory))?)?;
                    self.rewind_catalogue_floor(store, &inventory)
                })();
                match rewind {
                    Ok(rewound) => floor = Some(rewound),
                    Err(Error::Unavailable(_)) => {}
                    Err(error) => return Err(error),
                }
            }
            if let Some(floor) = floor {
                payments.preserve_catalogue_derivation(self.account, floor, None)?;
                return Ok(());
            }
        }
        if wallet_existed {
            // Verified pool history can recover a catalogue even if the local store was lost.
            payments.wait_for_catalogue_recovery();
        }
        Ok(())
    }

    fn rewind_catalogue_floor(&self, store: &Store, inventory: &Inventory) -> Result<u32> {
        let parent = ExtKeychain::derive_key_id(2, 0, 0, 0, 0);
        let builder = proof::ProofBuilder::new(&self.keychain);
        let mut floor = 0;
        for key in inventory.page_keys() {
            let page: CouponPage = decode(&store.read(key)?)?;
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
                    floor = floor.max(next);
                }
            }
        }
        Ok(floor)
    }

    pub(crate) fn catalogue_rewards_needed<C: grin_wallet_libwallet::NodeClient + 'static>(
        &self,
        payments: &payments::Payments<C>,
        profile: &native::Profile,
    ) -> Result<bool> {
        // Both the registration draft and refill request use at most one
        // catalogue of the daemon's fixed denominations.
        Ok(payments.unpublished_rewards(self.account)?.len()
            < usize::from(profile.coupon_rows()) * COUPON_LEAVES_PER_ROW)
    }

    pub(crate) fn prepare_catalogue_rewards<C: grin_wallet_libwallet::NodeClient + 'static>(
        &self,
        payments: &payments::Payments<C>,
        profile: &native::Profile,
        mut check: impl FnMut() -> Result<()>,
    ) -> Result<()> {
        check()?;
        let amounts = (0..profile.coupon_rows())
            .map(|row| profile.face(row))
            .collect::<Result<Vec<_>>>()?
            .repeat(COUPON_LEAVES_PER_ROW);
        drop(payments.prepare_unpublished_rewards(self, &amounts, check)?);
        Ok(())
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
        })
    }
    pub fn account(&self) -> Point {
        self.account
    }
    pub(crate) fn sign_job(&self, job: &Job) -> Result<Sig> {
        if job.account != self.account {
            return Err(Error::Invalid("job signer account"));
        }
        sign(&self.account_secret, id(job)?)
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
        store: &Store,
        view: &View<'_>,
        recovered: Option<WalletCatalogue>,
    ) -> Result<CatalogueDraft> {
        let previous_bytes = store.wallet_catalogue()?;
        let stored_floor = store.wallet_derivation_floor()?;
        let mut recovered_floor = None;
        let previous = previous_bytes
            .as_deref()
            .map(decode::<WalletCatalogue>)
            .transpose()?
            .or(recovered);
        let mut replacements = Vec::new();
        let mut revision = 0;
        let mut inventory = None;
        if let Some(previous) = &previous {
            if previous.pool_id == view.profile.pool_id && previous.owner == self.account {
                let bytes = store.read(Key::new(Kind::Inventory, previous.inventory))?;
                let candidate: Inventory = decode(&bytes)?;
                // A reorg can displace the last preparation anchor while
                // leaving the coupon epoch on the canonical chain.
                if view
                    .profile
                    .coupon_epoch_valid(candidate.epoch.height, view.head.height)
                {
                    match view.anchor(&candidate.epoch) {
                        Ok(_) => {
                            if previous_bytes.is_none() || stored_floor.is_none() {
                                recovered_floor =
                                    Some(self.rewind_catalogue_floor(store, &candidate)?);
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
        let rows = view.profile.coupon_rows();
        let pages;
        let inventory = if let Some(inventory) = inventory {
            let same_head = previous
                .as_ref()
                .is_some_and(|registration| registration.birth == view.head);
            // The previous registration already refreshed every present coupon at
            // this exact native anchor. Pending transactions do not change its UTXOs.
            if same_head && previous_bytes.is_some() {
                return Ok(CatalogueDraft {
                    owner: self.account,
                    stored_floor,
                    recovered_floor,
                    work: CatalogueWork::Existing(previous_bytes.ok_or(Error::View)?),
                });
            }
            pages = inventory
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
            inventory
        } else {
            let count = COUPON_LEAVES_PER_ROW;
            pages = vec![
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
            Inventory {
                owner: self.account,
                epoch: view.head.clone(),
                pages: [[0; 32]; COUPON_LEAVES_PER_ROW],
            }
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
            work: CatalogueWork::Generate(Box::new(CatalogueGeneration {
                restore_pages: previous_bytes.is_none() && previous.is_some(),
                previous: previous_bytes,
                pool_id: view.profile.pool_id,
                birth: view.head.clone(),
                revision,
                inventory,
                pages,
                replacements,
            })),
        })
    }
}

#[cfg(test)]
#[path = "mod_tests.rs"]
mod tests;
