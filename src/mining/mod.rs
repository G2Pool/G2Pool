pub mod stratum;
pub mod submission;
use crate::{
    codec::*,
    consensus::{Facts, Validator},
    limits::Limits,
    native,
    node::Node,
    objects::{Key, Kind, Source},
    storage::{Object, Revision, Snapshot},
    wallet::{CatalogueFreshness, CataloguePlan, Signer},
    Error, Result,
};
use grin_core::{
    consensus,
    core::{
        hash::Hashed, transaction::aggregate, Block, BlockHeader, Transaction, TxKernel, Weighting,
    },
    pow::{Proof, ProofOfWork},
};
use grin_util::secp::pedersen::Commitment;
use std::{
    collections::BTreeSet,
    sync::{
        atomic::{AtomicBool, Ordering},
        Arc, Mutex,
    },
    time::{Duration, Instant},
};

const SELECTION_FALLBACK_BUDGET: Duration = Duration::from_secs(1);

pub struct Template {
    pub revision: Revision,
    pub job: Job,
    pub(crate) job_signature: Sig,
    pub(crate) bind_nonce: u32,
    pub(crate) binding_path: Vec<Id>,
    // This target belongs to the template's fixed native parent.
    native_target: u64,
    pub block: Block,
    pub material: Vec<Object>,
    dependencies: BTreeSet<Key>,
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
        if node.cancel.load(Ordering::Acquire) {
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
#[derive(Default)]
pub(crate) struct TransactionSelection {
    binding_fallback: Option<Id>,
}

impl TransactionSelection {
    pub(crate) fn select<B: grin_pool::BlockChain>(
        &mut self,
        pool: impl std::ops::Deref<Target = grin_pool::Pool<B>>,
        view: &native::View<'_>,
        limit: u64,
        reward_count: usize,
        exclude_low_kernels: bool,
        reserved_commitments: &BTreeSet<Commitment>,
    ) -> Result<Transaction> {
        if exclude_low_kernels {
            self.binding_fallback = Some(view.head.hash);
        }
        let exclude = self.binding_fallback == Some(view.head.hash);
        let blockchain = pool.blockchain.clone();
        let transactions = pool.prepare_mineable_transactions(limit);
        drop(pool);
        let mut transactions = match transactions {
            Ok(transactions) => transactions,
            Err(error) => return Self::empty_fallback(view, error),
        };
        let collides = |tx: &Transaction| {
            tx.outputs()
                .iter()
                .any(|output| reserved_commitments.contains(&output.commitment()))
        };
        transactions.retain(|tx| {
            !collides(tx)
                && tx.kernels().iter().all(|kernel| {
                    if exclude {
                        native::kernel_passes_floor(kernel)
                    } else {
                        // Skip ungrindable kernels before they can trigger the anchor's fallback.
                        let hash = kernel.hash();
                        let bytes = hash.as_bytes();
                        !(bytes[0] == 0x00 && bytes[1] == 0x00 && bytes[2] < 0x10)
                    }
                })
        });
        let selected = match aggregate(&transactions) {
            Ok(selected) => selected,
            Err(error) => return Self::empty_fallback(view, error),
        };
        if RewardAppend::fits_transaction(reward_count, &selected)
            && view.transaction_eligible(&selected)?
        {
            return Ok(selected);
        }

        // Grin's mempool can retain next-block constraints from a taller
        // branch. Filter in dependency order for eligibility and append size.
        // Check the cut-through inputs so children can spend a retained
        // parent's output without requiring that output in the UTXO set.
        let weighting = Weighting::AsLimitedTransaction(limit);
        let mut retained = Vec::new();
        let mut selected = Transaction::empty();
        let fallback_started = Instant::now();
        for tx in transactions {
            if fallback_started.elapsed() >= SELECTION_FALLBACK_BUDGET {
                break;
            }
            retained.push(tx);
            let candidate = match aggregate(&retained) {
                Ok(candidate) => candidate,
                Err(error) => return Self::empty_fallback(view, error),
            };
            if RewardAppend::fits_transaction(reward_count, &candidate)
                && candidate.body.verify_features().is_ok()
                && candidate.body.validate_read(weighting).is_ok()
                && view.transaction_eligible(&candidate)?
                && blockchain.validate_tx(&candidate).is_ok()
            {
                selected = candidate;
                continue;
            }
            retained.pop();
        }
        Ok(selected)
    }

    fn empty_fallback(
        view: &native::View<'_>,
        error: impl std::fmt::Display,
    ) -> Result<Transaction> {
        view.check()?;
        log::warn!("Grin mempool selection failed ({error}), mining without transactions");
        Ok(Transaction::empty())
    }
}

enum NodeAccess<'a> {
    Mutex(&'a Mutex<Node>),
    #[cfg(test)]
    Mut(&'a mut Node),
}

impl NodeAccess<'_> {
    fn with<T>(&mut self, f: impl FnOnce(&mut Node) -> Result<T>) -> Result<T> {
        match self {
            Self::Mutex(node) => {
                let mut node = node.lock().map_err(|_| Error::Invalid("node poisoned"))?;
                f(&mut node)
            }
            #[cfg(test)]
            Self::Mut(node) => f(node),
        }
    }
}

fn prepare_catalogue<C: grin_wallet_libwallet::NodeClient + 'static>(
    node: &mut NodeAccess<'_>,
    wallet: &Signer,
    payments: &crate::wallet::payments::Payments<C>,
) -> Result<(CataloguePlan, CatalogueFreshness)> {
    let (store, chain, profile, anchor, history, published, cancel) = node.with(|node| {
        node.ensure_view()?;
        let anchor = node.view()?.head;
        let history = node.wallet_catalogue_history(wallet.account(), &anchor);
        Ok((
            node.store.snapshot()?,
            node.chain.clone(),
            node.profile.clone(),
            anchor,
            history,
            node.published.clone(),
            node.cancel.clone(),
        ))
    })?;
    store.check_deadline()?;
    let view = native::View::pin(&chain, profile.clone(), crate::unix_now_i64())?;
    if view.head != anchor {
        return Err(Error::View);
    }
    let draft = wallet.plan_catalogue(&store, &view, &history)?;
    let freshness = draft.freshness();
    view.check()?;
    drop(store);
    // Generate wallet proofs after releasing the LMDB reader and Node guard.
    let registration = draft.materialize(wallet, payments, || {
        if cancel.load(Ordering::Acquire) {
            return Err(Error::Cancelled);
        }
        {
            let snapshot = published
                .read()
                .map_err(|_| Error::Invalid("publication snapshot poisoned"))?;
            if snapshot.validation_anchor.as_ref() == Some(&anchor)
                && snapshot
                    .wallet_catalogue_history
                    .as_ref()
                    .is_some_and(|(account, history)| {
                        *account == wallet.account() && freshness.invalidated_by(history)
                    })
            {
                return Err(Error::View);
            }
        }
        view.check()
    })?;

    Ok((registration, freshness))
}

fn publish_catalogue<C: grin_wallet_libwallet::NodeClient + 'static>(
    node: &mut Node,
    payments: &crate::wallet::payments::Payments<C>,
    registration: &CataloguePlan,
    freshness: &CatalogueFreshness,
) -> Result<(WalletCatalogue, Revision, bool)> {
    let catalogue: WalletCatalogue = decode(&registration.bytes)?;
    node.ensure_view()?;
    let view = node.view()?;
    let revision = node.revision()?;
    // Wallet proofs only need the native state and previous registration.
    // Commit them before choosing a sharechain parent.
    if catalogue.birth != view.head
        || catalogue.pool_id != view.profile.pool_id
        || node.store.wallet_catalogue()? != registration.previous
        || freshness.invalidated_by(&node.wallet_catalogue_history(catalogue.owner, &view.head))
    {
        return Err(Error::View);
    }
    let revision_is_current = view.head == revision.anchor;
    view.anchor(&catalogue.birth)?;
    view.check()?;
    if node.cancel.load(Ordering::Acquire) {
        return Err(Error::Cancelled);
    }
    if registration.previous.as_deref() != Some(registration.bytes.as_slice())
        || payments.catalogue_recovery_pending()
        || registration.derivation_floor.is_some()
    {
        node.store.publish_wallet_catalogue(registration)?;
        payments.pending_catalogue.store(false, Ordering::Release);
        node.wake_waiting_keys(registration.objects.iter().map(|object| object.key));
    }
    Ok((catalogue, revision, revision_is_current))
}

fn prepare_template<C: grin_wallet_libwallet::NodeClient + 'static>(
    mut node: NodeAccess<'_>,
    wallet: &Signer,
    payments: &crate::wallet::payments::Payments<C>,
    current: Option<(&Template, Instant)>,
    mut select_transactions: impl FnMut(
        &native::View<'_>,
        u64,
        usize,
        bool,
        &BTreeSet<Commitment>,
    ) -> Result<Transaction>,
) -> Result<Option<Prepared>> {
    let (registration, freshness) = prepare_catalogue(&mut node, wallet, payments)?;
    let (
        chain,
        profile,
        revision,
        published,
        cancel,
        native_sync,
        output_deltas,
        inventory_revision,
        store,
        parent,
        parent_dependencies,
        facts,
        limits,
    ) = node.with(|node| {
        let (catalogue, revision, revision_is_current) =
            publish_catalogue(node, payments, &registration, &freshness)?;
        if !revision_is_current {
            return Err(Error::View);
        }
        let parent = node.parent()?;
        let parent_dependencies = node.store.head_keys(&revision)?;
        let facts = node.verified_facts(&revision.anchor).cloned();
        Ok((
            node.chain.clone(),
            node.profile.clone(),
            revision,
            node.published.clone(),
            node.cancel.clone(),
            node.native_sync.clone(),
            node.output_deltas.clone(),
            catalogue.revision,
            node.store.snapshot()?,
            parent,
            parent_dependencies,
            facts,
            node.limits.clone(),
        ))
    })?;
    let check_selection = || {
        if cancel.load(Ordering::Acquire) {
            return Err(Error::Cancelled);
        }
        if native_sync.is_syncing()
            || !published
                .read()
                .map_err(|_| Error::Invalid("publication snapshot poisoned"))?
                .selects(&revision)
        {
            return Err(Error::View);
        }
        Ok(())
    };
    check_selection()?;
    store.check_deadline()?;
    let view = native::View::pin(&chain, profile.clone(), crate::unix_now_i64())?
        .with_output_deltas(output_deltas.clone());
    if view.head != revision.anchor {
        return Err(Error::View);
    }
    let inventory_id = registration.inventory;
    let inventory = Key::new(Kind::Inventory, inventory_id);
    let own_inventory: Inventory = decode(&store.read(inventory)?)?;
    for page in own_inventory.page_keys() {
        store.byte_length(page)?;
    }
    // The selected revision already owns the payout's replay closure.
    // Only a plan computed here needs to supply its own dependencies.
    let published_payout = revision
        .tip
        .and(facts.as_ref())
        .and_then(|facts| facts.published_payout(&parent, &view));
    let (difficulty, settlement, mut dependencies) = if let Some(financial) = published_payout {
        (
            financial.record.difficulty,
            financial.settle(wallet.account()),
            BTreeSet::new(),
        )
    } else {
        let mut state = crate::consensus::EvalState::default();
        let mut validator =
            Validator::bounded(&store, &view, limits.clone(), cancel.clone(), &mut state);
        if let Some(facts) = &facts {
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
        &limits,
        &cancel,
        facts.as_ref(),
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
    dependencies.retain(|key| !parent_dependencies.contains(key));
    let mut bindings = store.bindings(&dependencies)?;
    check_selection()?;
    view.check()?;
    drop(store);
    check_selection()?;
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
    if timestamp > view.now.saturating_add(i64::from(view.profile.future_seconds())) {
        return Err(Error::Future);
    }
    let height = native_parent.height + 1;
    let reserved_commitments = settlement
        .coupons
        .iter()
        .map(|(output, _)| output.commitment())
        .collect();
    let mut selection = Some(false);
    loop {
        // Selection validates the aggregate body, native eligibility and append size.
        let transaction = match selection {
            Some(exclude_low_kernels) => select_transactions(
                &view,
                selector_limit,
                reward_count,
                exclude_low_kernels,
                &reserved_commitments,
            )?,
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
        let finder_value = settlement.finder_with_fees(transaction.fee())?;
        let tx = Object::content(&TxOnly {
            native: Blob(native::native_bytes(&transaction)?),
        })?;
        // The revision fixes the native anchor and pool parent. Keep their
        // existing signed work if the optional inputs did not change it.
        if current.is_some_and(|(template, refresh)| {
            Instant::now() < refresh
                && template.revision == revision
                && template.job.inventory == inventory_id
                && template.job.inventory_revision == inventory_revision
                && template.job.difficulty == difficulty
                && template.job.uncles.0 == uncles
                && template.job.transaction_only == tx.key.id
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
        let (prev_root, output_roots, rproof_root, output_mmr_size) = match view.preview_outputs(
            &native_parent,
            &transaction.body.inputs,
            &block_outputs,
            height,
        ) {
            Err(Error::CandidateRejected(_)) if !empty => {
                selection = None;
                continue;
            }
            result => result?,
        };
        let reward_append = RewardAppend::from_parts(
            &native_parent,
            &block_outputs,
            &expected_outputs,
            transaction.kernels(),
            output_roots.bitmap_root,
        )?;
        let append = Object::content(&reward_append)?;
        let job = Job {
            pool_id: profile.pool_id,
            anchor: view.head.clone(),
            timestamp,
            parent: parent.clone(),
            account: wallet.account(),
            inventory: inventory_id,
            inventory_revision,
            difficulty,
            uncles: List(uncles.clone()),
            transaction_only: tx.key.id,
            finder_reward: finder.key.id,
            reward_append: append.key.id,
        };
        check_selection()?;
        let (job_id, job_signature) = wallet.sign_job(&job)?;
        let binding = native::Binding::new(job_id, &job_signature)?;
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
        let max_nonces = if selection == Some(false) && smallest.as_bytes()[0] == 0x00 {
            512
        } else {
            MAX_BIND_NONCES
        };
        let Some((bind_nonce, e1)) = grind_binding(&binding, smallest, max_nonces, check_selection)?
        else {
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
                prev_root,
                output_mmr_size,
                range_proof_root: rproof_root,
                total_kernel_offset: offset,
                pow: ProofOfWork {
                    total_difficulty: native_parent.total_difficulty() + target.difficulty,
                    secondary_scaling: target.secondary_scaling,
                    nonce: 0,
                    proof: Proof {
                        edge_bits: profile.edge_bits(),
                        nonces: vec![0; profile.proof_size() as usize],
                    },
                },
                ..BlockHeader::default()
            },
            body: native::add_pool_rewards(
                transaction.body,
                [e1, e2],
                (reward.output, reward.kernel),
                settlement.coupons.clone(),
            )?,
        };
        check_selection()?;
        let binding_path = match finish_block(&view, &native_parent, &mut block, output_roots, &e1)
        {
            Err(Error::CandidateRejected(_)) if !empty => {
                selection = None;
                continue;
            }
            result => result?,
        };
        let material = vec![tx, finder, append];
        // The job owns these bytes and hands them to submission. A match
        // with historical material needs no separate storage pin or binding.
        for object in &material {
            bindings.remove(&object.key);
            dependencies.remove(&object.key);
        }
        view.check()?;
        dependencies.extend(parent_dependencies);
        let template = Template {
            revision: revision.clone(),
            job,
            job_signature,
            bind_nonce,
            binding_path,
            native_target: target.difficulty.to_num(),
            block,
            material,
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

fn finish_block(
    view: &native::View<'_>,
    native_parent: &BlockHeader,
    block: &mut Block,
    output_roots: grin_chain::types::OutputRoots,
    binding_kernel: &TxKernel,
) -> Result<Vec<Id>> {
    block.header.output_root = output_roots.root(&block.header);
    if block.kernels().first() != Some(binding_kernel) {
        return Err(Error::Invalid("template binding kernel position"));
    }
    let parent_peaks = view.parent_peaks(native_parent)?;
    let (kernel_root, kernel_size, binding_path) =
        native::kernel_first_leaf_proof(&parent_peaks, block.kernels())?;
    block.header.kernel_root = kernel_root;
    block.header.kernel_mmr_size = kernel_size;
    view.validate_candidate_body(block, native_parent)?;
    let lookbacks = native::nrd_lookbacks(block.kernels(), block.header.version)
        .ok_or(Error::CandidateRejected("native context"))?;
    if view.has_nrd_conflict(Some(native_parent), &lookbacks, None)? {
        return Err(Error::CandidateRejected("native context"));
    }
    Ok(binding_path)
}

impl Template {
    pub(crate) fn prepare_catalogue_unpublished<
        C: grin_wallet_libwallet::NodeClient + 'static,
    >(
        node: &Mutex<Node>,
        wallet: &Signer,
        payments: &crate::wallet::payments::Payments<C>,
    ) -> Result<()> {
        let mut access = NodeAccess::Mutex(node);
        let already_current = access.with(|node| {
            node.ensure_view()?;
            let head = node.view()?.head;
            Ok(node
                .store
                .wallet_catalogue()?
                .as_deref()
                .map(decode::<WalletCatalogue>)
                .transpose()?
                .is_some_and(|registration| registration.birth == head))
        })?;
        if already_current {
            return Ok(());
        }
        let (registration, freshness) = prepare_catalogue(&mut access, wallet, payments)?;
        access.with(|node| {
            publish_catalogue(node, payments, &registration, &freshness)?;
            Ok(())
        })
    }

    pub(crate) fn prepare_unpublished<C: grin_wallet_libwallet::NodeClient + 'static>(
        node: &Mutex<Node>,
        wallet: &Signer,
        payments: &crate::wallet::payments::Payments<C>,
        current: Option<(&Template, Instant)>,
        select_transactions: impl FnMut(
            &native::View<'_>,
            u64,
            usize,
            bool,
            &BTreeSet<Commitment>,
        ) -> Result<Transaction>,
    ) -> Result<Option<Prepared>> {
        prepare_template(
            NodeAccess::Mutex(node),
            wallet,
            payments,
            current,
            select_transactions,
        )
    }

    #[cfg(test)]
    pub(crate) fn prepare_for_test<C: grin_wallet_libwallet::NodeClient + 'static>(
        node: &mut Node,
        wallet: &Signer,
        payments: &crate::wallet::payments::Payments<C>,
        transaction: Transaction,
    ) -> Result<Prepared> {
        prepare_template(
            NodeAccess::Mut(node),
            wallet,
            payments,
            None,
            |_, _, _, _, _| Ok(transaction.clone()),
        )?
        .ok_or(Error::Invalid("a new template was requested"))
    }
}

const MAX_BIND_NONCES: u32 = 4_096;

pub(crate) fn grind_binding(
    binding: &native::Binding,
    smallest: grin_core::core::hash::Hash,
    max_nonces: u32,
    check_selection: impl Fn() -> Result<()>,
) -> Result<Option<(u32, TxKernel)>> {
    for nonce in 0..max_nonces {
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

    pub fn pre_pow(&self) -> String {
        let bytes = self.block.header.pre_pow();
        crate::objects::hex(&bytes[..bytes.len() - 8])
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

fn uncles(
    store: &Snapshot,
    view: &native::View<'_>,
    parent: &Parent,
    limits: &Limits,
    cancel: &Arc<AtomicBool>,
    facts: Option<&Facts>,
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
    let mut state = crate::consensus::EvalState::default();
    let mut validator =
        Validator::bounded(store, view, limits.clone(), cancel.clone(), &mut state);
    if let Some(facts) = facts {
        validator.seed(facts);
    }
    let mut cursor = Some(*tip);
    let mut ancestors = Vec::new();
    let mut forbidden = BTreeSet::new();
    let depth = usize::from(view.profile.uncle_depth());
    for _ in 0..depth {
        let Some(id) = cursor else { break };
        let work = match validator.authenticated(id) {
            Ok(work) => work,
            Err(Error::Unavailable(_)) => break,
            Err(Error::EvaluationTime | Error::Capacity(_)) => return Ok(uncles),
            Err(error) => return Err(error),
        };
        forbidden.insert(id);
        forbidden.extend(work.job().uncles.0.iter().copied());
        cursor = match work.job().parent {
            Parent::Receipt(id) => Some(id),
            Parent::Root => None,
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
                Parent::Root => None,
            };
        }
    }
    let cap = MAX_JOB_UNCLES;
    for id in candidates {
        // Candidates are in canonical order. Stop once the list is full.
        if uncles.len() == cap {
            break;
        }
        check_selection()?;
        let required = match validator.uncle_dependencies(id, |job| {
            job.anchor.height >= view.profile.finance_low(view.head.height)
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
