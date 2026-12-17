pub mod stratum;
pub mod submission;
use crate::{
    codec::*,
    consensus::Validator,
    native,
    node::Node,
    objects::{Key, Kind, Source},
    storage::{Object, Revision},
    wallet::Signer,
    Error, Result,
};
use grin_core::{
    consensus,
    core::{hash::Hashed, Block, BlockHeader, Transaction, TxKernel, Weighting},
    pow::{Proof, ProofOfWork},
};
use std::collections::BTreeSet;

pub struct Template {
    pub revision: Revision,
    pub job: Job,
    pub(crate) job_signature: Sig,
    pub(crate) bind_nonce: u32,
    pub(crate) binding_path: Vec<Id>,
    pub(crate) native_parent: BlockHeader,
    // This target belongs to the template's fixed native parent.
    native_target: u64,
    pub block: Block,
    pub material: Vec<Object>,
    parent_dependencies: Option<std::sync::Arc<crate::storage::PublishedHead>>,
    dependencies: std::collections::BTreeSet<Key>,
}
/// The only phase that owns the initial wallet-read snapshot.
pub(crate) struct WalletPreparation {
    source: crate::storage::ReadSource,
    chain: std::sync::Arc<grin_chain::Chain>,
    profile: native::Profile,
    anchor: Anchor,
    recovered_catalogue: Option<WalletCatalogue>,
    watch_catalogue: Option<std::sync::Arc<std::sync::RwLock<crate::node::Published>>>,
    cancel: std::sync::Arc<std::sync::atomic::AtomicBool>,
}
/// Proofs and signed objects, with no database snapshot retained.
pub(crate) struct WalletReady {
    registration: crate::wallet::CataloguePlan,
    fresh_catalogue: bool,
}
impl WalletPreparation {
    pub(crate) fn new(node: &mut Node, account: Point) -> Result<Self> {
        node.ensure_view()?;
        let anchor = node.revision()?.anchor;
        let new_registration = node.store.wallet_catalogue()?.is_none();
        let recovered_catalogue = if new_registration {
            node.verified_facts(&anchor)
                .and_then(|facts| facts.reusable_catalogue(account, &node.profile, anchor.height))
        } else {
            None
        };
        Ok(Self {
            source: node.store.read_source()?,
            chain: node.chain.clone(),
            profile: node.profile.clone(),
            anchor,
            watch_catalogue: (new_registration && recovered_catalogue.is_none())
                .then(|| node.published.clone()),
            recovered_catalogue,
            cancel: node.cancel.clone(),
        })
    }
    pub(crate) fn run<C: grin_wallet_libwallet::NodeClient + 'static>(
        self,
        wallet: &Signer,
        payments: &crate::wallet::payments::Payments<C>,
    ) -> Result<WalletReady> {
        let store = self.source.open()?;
        let view = native::View::pin(&self.chain, self.profile, crate::unix_now_i64())?;
        if view.head != self.anchor {
            return Err(Error::View);
        }
        let draft = wallet.plan_catalogue(&store, &view, self.recovered_catalogue)?;
        view.check()?;
        drop(store);
        drop(self.source);
        // No reader clone survives into local proof generation.
        let registration = draft.materialize(wallet, payments, || {
            if self.cancel.load(std::sync::atomic::Ordering::Acquire) {
                return Err(Error::Cancelled);
            }
            if let Some(published) = &self.watch_catalogue {
                let snapshot = published
                    .read()
                    .map_err(|_| Error::Invalid("publication snapshot poisoned"))?;
                if snapshot.reusable_wallet_account == Some(wallet.account())
                    && snapshot
                        .revision
                        .as_ref()
                        .is_some_and(|r| r.anchor == self.anchor)
                {
                    // Let the next draft use the recovered catalogue.
                    return Err(Error::View);
                }
            }
            view.check()
        })?;
        Ok(WalletReady {
            registration,
            fresh_catalogue: self.watch_catalogue.is_some(),
        })
    }
}
impl WalletReady {
    pub(crate) fn resume(mut self, node: &mut Node) -> Result<Preparation> {
        node.ensure_view()?;
        let view = node.view()?;
        let registration: WalletCatalogue = decode(&self.registration.bytes)?;
        let revision = node.revision()?;
        // Wallet proofs only need the native state and previous registration.
        // Commit them before choosing a sharechain parent.
        if view.head != revision.anchor
            || registration.birth != view.head
            || registration.pool_id != view.profile.pool_id
            || node.store.wallet_catalogue()? != self.registration.previous
            || (self.fresh_catalogue
                && node.verified_facts(&view.head).is_some_and(|facts| {
                    facts
                        .reusable_catalogue(registration.owner, &view.profile, view.head.height)
                        .is_some()
                }))
        {
            return Err(Error::View);
        }
        view.anchor(&registration.birth)?;
        view.check()?;
        if node.cancel.load(std::sync::atomic::Ordering::Acquire) {
            return Err(Error::Cancelled);
        }
        if self.registration.previous.as_deref() != Some(self.registration.bytes.as_slice())
            || self.registration.reserved_rewards.is_some()
        {
            node.store
                .publish_wallet_catalogue(&mut self.registration)?;
            node.wake_waiting_keys(self.registration.objects.iter().map(|object| object.key));
        }
        Preparation::new(node, revision, self.registration)
    }
}
pub(crate) struct Preparation {
    source: crate::storage::ReadSource,
    chain: std::sync::Arc<grin_chain::Chain>,
    profile: native::Profile,
    revision: Revision,
    registration: crate::wallet::CataloguePlan,
    parent: Parent,
    parent_dependencies: Option<std::sync::Arc<crate::storage::PublishedHead>>,
    facts: Option<crate::consensus::Facts>,
    limits: crate::limits::Limits,
    cancel: std::sync::Arc<std::sync::atomic::AtomicBool>,
    candidate_checks: std::sync::Arc<native::CandidateChecks>,
    published: std::sync::Arc<std::sync::RwLock<crate::node::Published>>,
    native_sync: std::sync::Arc<grin_chain::SyncState>,
}
pub(crate) struct Prepared {
    template: Template,
    registration: Vec<u8>,
    bindings: std::collections::BTreeMap<Key, Id>,
    checked_at: i64,
}
impl Prepared {
    pub(crate) fn finish(self, node: &mut Node) -> Result<Template> {
        node.ensure_view()?;
        let view = node.view()?;
        if node.revision()? != self.template.revision
            || view.head != self.template.job.anchor
            || view.now < self.checked_at
            || node.store.wallet_catalogue()?.as_deref() != Some(self.registration.as_slice())
        {
            return Err(Error::View);
        }
        if node.cancel.load(std::sync::atomic::Ordering::Acquire) {
            return Err(Error::Cancelled);
        }
        for (key, binding) in self.bindings {
            if node.store.binding(key)? != binding {
                return Err(Error::View);
            }
        }
        Ok(self.template)
    }
}
impl Preparation {
    fn new(
        node: &Node,
        revision: Revision,
        registration: crate::wallet::CataloguePlan,
    ) -> Result<Self> {
        Ok(Self {
            source: node.store.read_source()?,
            chain: node.chain.clone(),
            profile: node.profile.clone(),
            parent: node.parent()?,
            parent_dependencies: node.store.selected_head(&revision)?,
            registration,
            facts: node.verified_facts(&revision.anchor).cloned(),
            revision,
            limits: node.limits.clone(),
            cancel: node.cancel.clone(),
            candidate_checks: node.candidate_checks.clone(),
            published: node.published.clone(),
            native_sync: node.native_sync.clone(),
        })
    }
    #[cfg(test)]
    pub(crate) fn run<C: grin_wallet_libwallet::NodeClient + 'static>(
        self,
        wallet: &Signer,
        payments: &crate::wallet::payments::Payments<C>,
        select_transactions: impl FnMut(&native::View<'_>, u64, usize, bool) -> Result<Transaction>,
    ) -> Result<Prepared> {
        Ok(self
            .prepare(wallet, payments, None, select_transactions)?
            .expect("a new template was requested"))
    }

    fn prepare<C: grin_wallet_libwallet::NodeClient + 'static>(
        self,
        wallet: &Signer,
        payments: &crate::wallet::payments::Payments<C>,
        current: Option<(&Template, std::time::Instant)>,
        mut select_transactions: impl FnMut(
            &native::View<'_>,
            u64,
            usize,
            bool,
        ) -> Result<Transaction>,
    ) -> Result<Option<Prepared>> {
        let chain = self.chain;
        let profile = self.profile;
        let revision = self.revision;
        let parent = self.parent;
        let check_selection = || {
            if self.cancel.load(std::sync::atomic::Ordering::Acquire) {
                return Err(Error::Cancelled);
            }
            if self.native_sync.is_syncing()
                || !self
                    .published
                    .read()
                    .map_err(|_| Error::Invalid("publication snapshot poisoned"))?
                    .selects(&revision)
            {
                return Err(Error::View);
            }
            Ok(())
        };
        check_selection()?;
        let store = self.source.open()?;
        let view = native::View::pin(&chain, profile.clone(), crate::unix_now_i64())?
            .with_candidate_checks(self.candidate_checks);
        if view.head != revision.anchor {
            return Err(Error::View);
        }
        let registration = self.registration;
        let own_registration: WalletCatalogue = decode(&registration.bytes)?;
        let inventory_id = registration.inventory;
        let inventory = Key::new(Kind::Inventory, inventory_id);
        let own_inventory: Inventory = decode(&store.read(inventory)?)?;
        for page in own_inventory.page_keys() {
            store.byte_length(page)?;
        }
        // The selected revision already owns the payout's replay closure.
        // Only a plan computed here needs to supply its own dependencies.
        let published_payout = self
            .parent_dependencies
            .as_ref()
            .and(self.facts.as_ref())
            .and_then(|facts| facts.published_payout(&parent, &view));
        let (difficulty, settlement, mut dependencies) = if let Some(financial) = published_payout {
            (
                financial.record.difficulty,
                financial.settle(wallet.account()),
                BTreeSet::new(),
            )
        } else {
            let mut validator =
                Validator::bounded(&store, &view, self.limits.clone(), self.cancel.clone());
            if let Some(facts) = &self.facts {
                validator.seed(facts);
            }
            let financial = validator.plan(&parent, &view.head, 0)?;
            (
                financial.record.difficulty,
                financial.settle(wallet.account()),
                validator.dependencies()?,
            )
        };
        dependencies.insert(inventory);
        // Mandatory planning finishes before optional selection.
        check_selection()?;
        let evaluated_uncles = uncles(
            &store,
            &view,
            &parent,
            UncleBudget {
                limits: &self.limits,
                cancel: &self.cancel,
                facts: self.facts.as_ref(),
            },
            &check_selection,
        )?;
        let mut uncles = Vec::with_capacity(evaluated_uncles.len());
        for evaluation in evaluated_uncles {
            uncles.push(evaluation.tip);
            dependencies.extend(evaluation.required);
        }
        // Keep the verified parent's full replay closure with this job.
        // The parent can lose its head owner before the job or its solution
        // lease ends. Its material already belongs to this revision.
        let parent_dependencies = self.parent_dependencies;
        if let Some(parent) = &parent_dependencies {
            dependencies.retain(|key| !parent.contains(*key));
        }
        let mut bindings = std::collections::BTreeMap::new();
        for key in &dependencies {
            bindings.insert(*key, store.binding(*key)?);
        }
        check_selection()?;
        view.check()?;
        drop(store);
        drop(self.source);
        // Grin reserves the ordinary finder output/kernel in its transaction selector.
        // Only foreign coupon pairs and the binding kernels need extra space.
        let reward_count = 1 + settlement.coupons.len();
        let pairs = settlement.coupons.len() as u64;
        let native_limit = grin_core::global::max_block_weight();
        let selector_limit = native_limit
            .checked_sub(Transaction::weight_by_iok(
                0,
                pairs,
                pairs + BINDING_KERNEL_COUNT,
            ))
            .ok_or(Error::Invalid("payout exceeds native block weight"))?;
        let native_parent = view.anchor(&view.head)?;
        let target = view.target(&view.head)?;
        let timestamp = view.now.max(
            native_parent
                .timestamp
                .timestamp()
                .checked_add(1)
                .ok_or(Error::Invalid("timestamp overflow"))?,
        );
        let height = native_parent.height + 1;
        let mut selection = Some(false);
        loop {
            let transaction = match selection {
                Some(exclude_low_kernels) => {
                    select_transactions(&view, selector_limit, reward_count, exclude_low_kernels)?
                }
                None => Transaction::empty(),
            };
            let empty = transaction == Transaction::empty();
            let tx_offset = transaction.offset.as_ref().try_into().unwrap();
            let Some(offset) =
                native::cumulative_offset(&native_parent.total_kernel_offset, &tx_offset)?
            else {
                if !empty {
                    selection = None;
                    continue;
                }
                return Err(Error::NativeUnavailable(
                    "cumulative offset cancellation".into(),
                ));
            };
            check_selection()?;
            view.check()?;
            if !RewardAppend::fits_transaction(reward_count, &transaction) {
                return Err(Error::Invalid("reward append size"));
            }
            if transaction != Transaction::empty() {
                // Grin checks signatures and proofs in the completed block.
                transaction
                    .body
                    .verify_features()
                    .and_then(|_| {
                        transaction
                            .body
                            .validate_read(Weighting::AsLimitedTransaction(selector_limit))
                    })
                    .map_err(|_| Error::Invalid("template transaction body"))?;
            }
            let finder_value = settlement.finder_with_fees(transaction.fee())?;
            let tx = Object::content(&TxOnly {
                native: Blob(native::native_bytes(&transaction)?),
            })?;
            // The revision fixes the native anchor and pool parent. Keep their
            // existing signed work if the optional inputs did not change it.
            if current.is_some_and(|(template, refresh)| {
                std::time::Instant::now() < refresh
                    && template.revision == revision
                    && template.job.inventory == inventory_id
                    && template.job.inventory_revision == own_registration.revision
                    && template.job.difficulty == difficulty
                    && template.job.uncles.0 == uncles
                    && template.job.transaction_only == tx.key.id
                    && template.job.finder_value == finder_value
            }) {
                return Ok(None);
            }
            // The selector and finder proof generation hold no pool database snapshot.
            let reward = payments.finder_reward(wallet, &view.head, finder_value)?;
            let finder = Object::content(&Reward {
                output: Blob(native::native_bytes(&reward.output)?),
                kernel: Blob(native::native_bytes(&reward.kernel)?),
            })?;
            let expected_outputs: Vec<_> = std::iter::once(reward.output)
                .chain(settlement.coupons.iter().map(|(output, _)| *output))
                .collect();
            let mut block_outputs = transaction.outputs().to_vec();
            block_outputs.extend_from_slice(&expected_outputs);
            block_outputs.sort_unstable();
            let bitmap_root = view.preview_bitmap_root(
                &native_parent,
                &transaction.body.inputs,
                &block_outputs,
                height,
            )?;
            let reward_append = RewardAppend::from_parts(
                &native_parent,
                &block_outputs,
                &expected_outputs,
                transaction.kernels(),
                bitmap_root,
            )?;
            let append = Object::content(&reward_append)?;
            let job = Job {
                pool_id: profile.pool_id,
                anchor: view.head.clone(),
                timestamp,
                parent: parent.clone(),
                account: wallet.account(),
                inventory: inventory_id,
                inventory_revision: own_registration.revision,
                difficulty,
                uncles: List(uncles.clone()),
                tx_offset,
                transaction_only: tx.key.id,
                finder_value,
                finder_reward: finder.key.id,
                reward_append: append.key.id,
            };
            check_selection()?;
            let job_signature = wallet.sign_job(&job)?;
            let binding = native::Binding::new(&encode(&job)?, &job_signature)?;
            let e2 = binding.negative()?;
            let smallest = transaction
                .kernels()
                .first()
                .into_iter()
                .chain(settlement.coupons.iter().map(|(_, kernel)| kernel))
                .chain([&reward.kernel, &e2])
                .map(Hashed::hash)
                .min()
                .expect("finder and negative binding kernel");
            let Some((bind_nonce, e1)) = grind_binding(&binding, smallest, check_selection)? else {
                if empty {
                    return Err(Error::NativeUnavailable(
                        "binding nonce search exhausted".into(),
                    ));
                }
                selection = if selection == Some(false)
                    && transaction
                        .kernels()
                        .iter()
                        .any(|kernel| !native::kernel_passes_floor(kernel))
                {
                    Some(true)
                } else {
                    None
                };
                continue;
            };
            let mut block = Block {
                header: BlockHeader {
                    version: consensus::header_version(height),
                    height,
                    timestamp: chrono::DateTime::from_timestamp(timestamp, 0)
                        .ok_or(Error::Invalid("timestamp"))?,
                    prev_hash: native_parent.hash(),
                    total_kernel_offset: offset,
                    pow: ProofOfWork {
                        total_difficulty: native_parent.total_difficulty() + target.difficulty,
                        secondary_scaling: target.secondary_scaling,
                        nonce: 0,
                        proof: Proof {
                            edge_bits: profile.edge_bits,
                            nonces: vec![0; profile.proof_size as usize],
                        },
                    },
                    ..BlockHeader::default()
                },
                body: native::add_pool_rewards(
                    transaction.body,
                    [e1, e2],
                    (reward.output, reward.kernel),
                    settlement.coupons,
                )?,
            };
            check_selection()?;
            if native::hash_bytes(view.finish_template(&mut block)?) != reward_append.bitmap_root {
                return Err(Error::Invalid("template bitmap preview mismatch"));
            }
            if block.kernels().first() != Some(&e1) {
                return Err(Error::Invalid("template binding kernel position"));
            }
            let parent_peaks = view.parent_peaks(&native_parent)?;
            let (kernel_root, kernel_size, binding_path) =
                native::kernel_first_leaf_proof(&parent_peaks, block.kernels())?;
            if (kernel_root, kernel_size)
                != (block.header.kernel_root, block.header.kernel_mmr_size)
            {
                return Err(Error::Invalid("template kernel proof mismatch"));
            }
            let material = vec![tx, finder, append];
            // The job owns these bytes and hands them to submission. A match
            // with historical material needs no separate storage pin or binding.
            for object in &material {
                bindings.remove(&object.key);
                dependencies.remove(&object.key);
            }
            view.check()?;
            let template = Template {
                revision,
                job,
                job_signature,
                bind_nonce,
                binding_path,
                native_parent,
                native_target: target.difficulty.to_num(),
                block,
                material,
                parent_dependencies,
                dependencies,
            };
            return Ok(Some(Prepared {
                template,
                registration: registration.bytes,
                bindings,
                checked_at: view.now,
            }));
        }
    }
}

const MAX_BIND_NONCES: u32 = 4_096;

pub(crate) fn grind_binding(
    binding: &native::Binding,
    smallest: grin_core::core::hash::Hash,
    check_selection: impl Fn() -> Result<()>,
) -> Result<Option<(u32, TxKernel)>> {
    for nonce in 0..MAX_BIND_NONCES {
        if nonce % 64 == 0 {
            check_selection()?;
        }
        let kernel = binding.positive(nonce)?;
        if kernel.hash() < smallest {
            return Ok(Some((nonce, kernel)));
        }
    }
    Ok(None)
}

impl Template {
    pub(crate) fn meets_native_target(&self, header: &BlockHeader) -> bool {
        header.pow.to_difficulty(header.height).to_num() >= self.native_target
    }

    fn share_material(&self, header: &BlockHeader) -> impl Iterator<Item = &Object> {
        let winner = self.meets_native_target(header);
        self.material
            .iter()
            .filter(move |object| winner || object.key.kind != Kind::Transaction)
    }

    #[cfg(test)]
    pub(crate) fn native_target(&self) -> u64 {
        self.native_target
    }

    pub(crate) fn prepare_unpublished<C: grin_wallet_libwallet::NodeClient + 'static>(
        node: &std::sync::Arc<std::sync::Mutex<Node>>,
        wallet: &Signer,
        payments: &crate::wallet::payments::Payments<C>,
        current: Option<(&Template, std::time::Instant)>,
        select_transactions: impl FnMut(&native::View<'_>, u64, usize, bool) -> Result<Transaction>,
    ) -> Result<Option<Prepared>> {
        let preparation = WalletPreparation::new(
            &mut *node.lock().map_err(|_| Error::Invalid("node poisoned"))?,
            wallet.account(),
        )?;
        let ready = preparation.run(wallet, payments)?;
        let preparation =
            ready.resume(&mut *node.lock().map_err(|_| Error::Invalid("node poisoned"))?)?;
        preparation.prepare(wallet, payments, current, select_transactions)
    }
    pub fn pre_pow(&self) -> String {
        let bytes = self.block.header.pre_pow();
        crate::objects::hex(&bytes[..bytes.len() - 8])
    }
    fn pins_key(&self, key: Key) -> bool {
        self.dependencies.contains(&key)
            || self
                .parent_dependencies
                .as_ref()
                .is_some_and(|head| head.contains(key))
    }
    #[cfg(test)]
    pub fn pins(&self) -> BTreeSet<Key> {
        self.parent_dependencies
            .iter()
            .flat_map(|head| head.keys())
            .chain(self.dependencies.iter().copied())
            .chain(self.share_material(&self.block.header).map(|object| object.key))
            .collect()
    }
}
#[derive(Debug)]
pub struct Submitted {
    pub work_id: Id,
    pub block_hash: Id,
    pub native_accepted: bool,
    pub pool_accepted: bool,
}

struct Uncle {
    tip: Id,
    required: BTreeSet<Key>,
}

struct UncleBudget<'a> {
    limits: &'a crate::limits::Limits,
    cancel: &'a std::sync::Arc<std::sync::atomic::AtomicBool>,
    facts: Option<&'a crate::consensus::Facts>,
}

fn uncles(
    store: &crate::storage::Store,
    view: &native::View<'_>,
    parent: &Parent,
    budget: UncleBudget<'_>,
    check_selection: &impl Fn() -> Result<()>,
) -> Result<Vec<Uncle>> {
    let Parent::Receipt(tip) = parent else {
        return Ok(vec![]);
    };
    let mut heads = store.heads()?;
    heads.retain(|head| head.tip != *tip);
    if heads.is_empty() {
        return Ok(vec![]);
    }
    let mut uncles = Vec::new();
    let mut validator =
        Validator::bounded(store, view, budget.limits.clone(), budget.cancel.clone());
    if let Some(facts) = budget.facts {
        validator.seed(facts);
    }
    match validator.check_budget() {
        Ok(()) => {}
        Err(Error::EvaluationTime) => return Ok(uncles),
        Err(error) => return Err(error),
    }
    let mut cursor = Some(*tip);
    let mut ancestors = Vec::new();
    let mut forbidden = BTreeSet::new();
    let depth = usize::from(view.profile.uncle_depth);
    for _ in 0..depth {
        let Some(id) = cursor else { break };
        let work = match validator.authenticated(id) {
            Ok(work) => work,
            Err(Error::Unavailable(_)) => break,
            Err(Error::EvaluationTime | Error::Capacity(_)) => {
                return Ok(uncles)
            }
            Err(error) => return Err(error),
        };
        forbidden.insert(id);
        forbidden.extend(work.job().uncles.0.iter().copied());
        cursor = match work.job().parent {
            Parent::Receipt(id) => Some(id),
            Parent::Root(_) => None,
        };
        ancestors.push(work);
    }
    heads.sort_by_key(|head| head.tip);
    let mut candidates = BTreeSet::new();
    'heads: for head in heads {
        check_selection()?;
        let mut next = Some(head.tip);
        for _ in 0..depth {
            match validator.check_budget() {
                Ok(()) => {}
                Err(Error::EvaluationTime) => break 'heads,
                Err(error) => return Err(error),
            }
            let Some(id) = next else { break };
            if forbidden.contains(&id) || candidates.contains(&id) {
                break;
            }
            let parent = match store.parent_hint(id) {
                Ok(parent) => parent,
                Err(Error::Unavailable(_)) => break,
                Err(error) => return Err(error),
            };
            // Only the first divergent receipt can be a sibling. An eligible
            // sibling may be behind a newer head of the alternative branch.
            if ancestors.iter().any(|work| work.job().parent == parent) {
                candidates.insert(id);
                break;
            }
            next = match parent {
                Parent::Receipt(id) => Some(id),
                Parent::Root(_) => None,
            };
        }
    }
    for id in candidates {
        // Candidates are in canonical order. Stop once the list is full.
        if uncles.len() == usize::from(view.profile.max_uncles) {
            break;
        }
        check_selection()?;
        if let Err(error) = validator.check_budget() {
            match error {
                Error::EvaluationTime => break,
                error => return Err(error),
            }
        }
        let required = match validator.uncle_dependencies(id, |job| {
            job.anchor.height >= view.profile.finance_low(view.head.height)
                && job.uncles.0.len() <= usize::from(view.profile.max_uncles)
                && ancestors
                    .iter()
                    .any(|ancestor| ancestor.job().matches_uncle(job, view.head.height))
        }) {
            Ok(Some(required)) => required,
            Ok(None) => continue,
            // Optional work can stop at its budget and still yield a job.
            Err(Error::EvaluationTime | Error::Capacity(_)) => break,
            Err(
                Error::View
                | Error::Expired
                | Error::Future
                | Error::CandidateRejected(_)
                | Error::Unavailable(_)
                | Error::NativeUnavailable(_),
            ) => continue,
            Err(error) => return Err(error),
        };
        uncles.push(Uncle { tip: id, required });
    }
    Ok(uncles)
}

#[cfg(test)]
#[path = "mod_tests.rs"]
mod tests;
