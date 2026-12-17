use crate::{
    codec::{self, Id},
    mining::{Submitted, Template},
    native,
    node::Node,
    objects::{Key, Kind, Source},
    storage::{
        retain_solution, route,
        sharechain::{RuntimeBatch, RuntimeStore, SharechainDb},
        Object, PublishedHead, Store,
    },
    Error, Result,
};
use grin_core::{
    core::{hash::Hashed, Block, BlockHeader},
    pow::Proof,
};
use std::{
    sync::{
        atomic::{AtomicBool, Ordering},
        mpsc::{Receiver, RecvTimeoutError, SyncSender, TrySendError},
        Arc, Mutex,
    },
    time::Duration,
};
const PREFIX: &[u8] = b"aux/native/submission/";
const MAX_RECORD: usize = 64 * 1024 * 1024;
const MAX_BYTES: u64 = crate::storage::sharechain::SOLUTION_RESERVE_BYTES;
const MAX_RECORDS: usize = crate::storage::sharechain::SOLUTION_RECORDS;

pub(super) struct VerifiedProof<'a> {
    template: &'a Template,
    header: BlockHeader,
    pub(super) difficulty: u64,
    pub(super) submitted: Submitted,
}

impl<'a> VerifiedProof<'a> {
    pub(super) fn new(template: &'a Template, nonce: u64, proof: Proof) -> Result<Self> {
        let mut header = template.block.header.clone();
        header.pow.nonce = nonce;
        header.pow.proof = proof;
        grin_core::pow::verify_size(&header).map_err(|_| Error::Invalid("submitted cycle"))?;
        let difficulty = header.pow.to_difficulty(header.height).to_num();
        let submitted = Submitted {
            work_id: codec::hash("WORK_ID", &native::native_bytes(&header)?),
            block_hash: native::hash_bytes(header.hash()),
            native_accepted: false,
            pool_accepted: false,
        };
        Ok(Self {
            template,
            header,
            difficulty,
            submitted,
        })
    }

    pub(super) fn meets_pool_target(&self) -> bool {
        self.difficulty >= self.template.job.difficulty
    }

    pub(super) fn meets_native_target(&self) -> bool {
        self.template.meets_native_target(&self.header)
    }
}

#[derive(Clone)]
pub struct Solutions {
    db: SharechainDb,
    runtime: RuntimeStore,
}
fn key(id: Id) -> Vec<u8> {
    let mut key = PREFIX.to_vec();
    key.extend(id);
    key
}
pub(crate) fn submit_native(
    chain: &grin_chain::Chain,
    block: Block,
) -> std::result::Result<bool, grin_chain::Error> {
    process_native(chain, block).map(|result| result != NativeSubmission::Rejected)
}

fn process_native(
    chain: &grin_chain::Chain,
    block: Block,
) -> std::result::Result<NativeSubmission, grin_chain::Error> {
    submission_result(
        chain
            .process_block(block, grin_chain::Options::MINE)
            .map(|_| ()),
    )
}

pub(crate) fn submit_peer_winners(
    chain: &grin_chain::Chain,
    winners: Receiver<Block>,
    stop: &AtomicBool,
) {
    while !stop.load(Ordering::Acquire) {
        match winners.recv_timeout(Duration::from_millis(100)) {
            Ok(block) => submit_journaled_winner(chain, block),
            Err(RecvTimeoutError::Timeout) => {}
            Err(RecvTimeoutError::Disconnected) => break,
        }
    }
}

pub(crate) fn forward_peer_winner(
    chain: &grin_chain::Chain,
    submissions: &SyncSender<Block>,
    block: Block,
) {
    if let Err(TrySendError::Full(block) | TrySendError::Disconnected(block)) =
        submissions.try_send(block)
    {
        submit_journaled_winner(chain, block);
    }
}

fn submit_journaled_winner(chain: &grin_chain::Chain, block: Block) {
    if let Err(error) = submit_native(chain, block) {
        log::warn!("submission of journaled peer solution deferred: {error}");
    }
}

#[derive(Debug, PartialEq, Eq)]
enum NativeSubmission {
    Accepted,
    Known,
    Rejected,
}

fn submission_result(
    result: std::result::Result<(), grin_chain::Error>,
) -> std::result::Result<NativeSubmission, grin_chain::Error> {
    use grin_chain::Error as E;
    match result {
        Ok(()) => Ok(NativeSubmission::Accepted),
        // Grin reports already-stored blocks as Unfit or OldBlock. They can
        // complete journal accounting but must never announce a new block.
        Err(E::Unfit(_) | E::OldBlock) => Ok(NativeSubmission::Known),
        Err(
            E::DifficultyTooLow
            | E::LowEdgebits
            | E::InvalidPow
            | E::InvalidBlockProof { .. }
            | E::InvalidBlockTime
            | E::InvalidBlockHeight
            | E::InvalidMMRSize
            | E::DuplicateCommitment(_)
            | E::ImmatureCoinbase
            | E::TxLockHeight
            | E::NRDRelativeHeight
            | E::InvalidBlockVersion(_)
            | E::Transaction { .. }
            | E::Block(_),
        ) => Ok(NativeSubmission::Rejected),
        // Root, spent-input, difficulty/scaling and aggregate-sum failures can
        // also originate in Grin's local PMMR/header/block-sum state. They do
        // not establish that this checked winner is permanently unusable.
        Err(error) => Err(error),
    }
}
impl Solutions {
    #[cfg(test)]
    pub(crate) fn discard_test_intents(&self) -> Result<()> {
        for id in self.pending()? {
            self.done(id)?;
        }
        Ok(())
    }
    pub(crate) fn new(store: &Store) -> Self {
        Self {
            db: store.database(),
            runtime: store.runtime(),
        }
    }
    #[cfg(test)]
    fn save(&self, template: &Template, block: &Block) -> Result<Id> {
        self.save_local(template, block, |_| {})
    }

    fn save_local(
        &self,
        template: &Template,
        block: &Block,
        wake: impl FnOnce(&[Object]),
    ) -> Result<Id> {
        let core = signed_core(template, &block.header)?;
        let below_target =
            below_pool_target(&core, &template.job, &block.header, &template.native_parent)?;
        let core = core_object(&core)?;
        let objects = if below_target {
            // Replay needs the signed binding to classify this winner, but
            // there is no pool share to reconstruct.
            let tx_key = Key::new(Kind::Transaction, template.job.transaction_only);
            let tx = template
                .material
                .iter()
                .find(|object| object.key == tx_key)
                .ok_or(Error::Unavailable(tx_key))?;
            vec![core, tx.clone()]
        } else {
            share_objects(template, &block.header, core)
        };
        let (id, staged) = self.save_block(
            block,
            &objects,
            (!below_target).then_some(&template.dependencies).into_iter().flatten().copied(),
            template.parent_dependencies.as_deref().filter(|_| !below_target),
        )?;
        if staged {
            wake(&objects);
        }
        Ok(id)
    }

    pub(crate) fn save_verified(&self, winner: &crate::consensus::NativeWinner) -> Result<bool> {
        let (_, staged) = self.save_block(
            &winner.block,
            &winner.objects,
            winner.pins.iter().copied(),
            None,
        )?;
        Ok(staged)
    }
    fn save_block(
        &self,
        block: &Block,
        objects: &[Object],
        pins: impl IntoIterator<Item = Key>,
        parent: Option<&PublishedHead>,
    ) -> Result<(Id, bool)> {
        let id = codec::hash("WORK_ID", &native::native_bytes(&block.header)?);
        let bytes = native::native_bytes(block)?;
        if bytes.len() > MAX_RECORD {
            return Err(Error::Capacity("solution intent"));
        }
        let added: Vec<_> = pins
            .into_iter()
            .chain(objects.iter().map(|object| object.key))
            .filter(|key| key.kind != Kind::CouponPage)
            .filter(|key| parent.is_none_or(|parent| !parent.contains(*key)))
            .map(route)
            .collect::<std::collections::BTreeSet<_>>()
            .into_iter()
            .collect();
        let staged: Vec<_> = objects.iter().map(Object::runtime).collect();
        self.db.solution_transaction(|tx, db| {
            let key = key(id);
            if let Some(previous) = db.get(tx, &key)? {
                if previous != bytes || !self.runtime.retained_in(tx, retention(id))? {
                    return Err(Error::Invalid(
                        "solution intent changed or retention missing",
                    ));
                }
                return Ok((id, false));
            }
            let mut count = 0;
            let mut used = 0u64;
            for row in db.prefix_iter(tx, PREFIX)? {
                let (_, value) = row?;
                count += 1;
                used = used.saturating_add(value.len() as u64);
            }
            let used = used.saturating_add(bytes.len() as u64);
            if count >= MAX_RECORDS || used > MAX_BYTES {
                return Err(Error::Capacity("solution journal"));
            }
            self.runtime.apply_in(
                tx,
                crate::unix_now(),
                RuntimeBatch {
                    objects: &staged,
                    ..Default::default()
                },
                true,
            )?;
            retain_solution(&self.runtime, tx, retention(id), parent, &added)?;
            db.put(tx, &key, &bytes)?;
            Ok((id, true))
        })
    }
    fn done(&self, id: Id) -> Result<()> {
        self.db.solution_transaction(|tx, db| {
            let retained = retention(id);
            // Damaged journal entries may have no dependency root to release.
            if db.delete(tx, &key(id))? && self.runtime.retained_in(tx, retained)? {
                self.runtime.release_in(tx, retained)?;
            }
            Ok(())
        })
    }
    fn pending(&self) -> Result<Vec<Id>> {
        // Drain any extra intent written by an older node.
        let (keys, used) = self
            .db
            .auxiliary_keys(PREFIX, MAX_RECORDS + 1, MAX_RECORD)
            .map_err(crate::storage::runtime_error)?;
        if used > MAX_BYTES + MAX_RECORD as u64 {
            return Err(Error::Capacity("solution journal"));
        }
        keys.into_iter()
            .map(|key| {
                key[PREFIX.len()..]
                    .try_into()
                    .map_err(|_| Error::Invalid("solution key"))
            })
            .collect()
    }
    #[cfg(test)]
    pub(crate) fn submit(
        &self,
        chain: &grin_chain::Chain,
        node: &Arc<Mutex<Node>>,
        template: &Template,
        nonce: u64,
        proof: Proof,
    ) -> Result<Submitted> {
        self.submit_verified(chain, node, VerifiedProof::new(template, nonce, proof)?)
            .map(|(submitted, _)| submitted)
    }

    pub(super) fn submit_verified(
        &self,
        chain: &grin_chain::Chain,
        node: &Arc<Mutex<Node>>,
        proof: VerifiedProof<'_>,
    ) -> Result<(Submitted, bool)> {
        // Share retargeting can exceed the native target. A native winner
        // still belongs on Grin even when it earns no pool share credit.
        let pool_share = proof.meets_pool_target();
        let native_winner = proof.meets_native_target();
        if !native_winner && !pool_share {
            return Err(Error::Invalid("submitted difficulty"));
        }
        let VerifiedProof {
            template,
            header,
            mut submitted,
            ..
        } = proof;
        let id = submitted.work_id;
        if !native_winner {
            account(node, id, material(template, &header)?)?;
            submitted.pool_accepted = true;
            return Ok((submitted, false));
        }

        let block = Block {
            header: header.clone(),
            body: template.block.body.clone(),
        };
        let mut staged_keys = Vec::new();
        let saved = self.save_local(template, &block, |objects| {
            let keys = objects.iter().map(|object| object.key);
            if let Ok(mut node) = node.try_lock() {
                node.wake_waiting_keys(keys);
            } else {
                staged_keys.extend(keys);
            }
        });
        // A busy pool sequencer must not delay submission to Grin.
        let native = process_native(chain, block);
        if !staged_keys.is_empty() {
            node.lock()
                .unwrap_or_else(|error| error.into_inner())
                .wake_waiting_keys(staged_keys);
        }
        let solution = crate::objects::hex(&id);
        if let Err(error) = &saved {
            log::error!("could not journal native solution {solution}: {error}");
        }
        let native = native.map_err(|error| Error::NativeUnavailable(error.to_string()))?;
        submitted.native_accepted = native != NativeSubmission::Rejected;
        let block_found = native == NativeSubmission::Accepted;
        if block_found {
            log::info!(
                "Grin block found at height {}: {} (work {:.12})",
                header.height,
                crate::objects::hex(&submitted.block_hash),
                solution,
            );
        }
        if submitted.native_accepted && pool_share {
            let accounting =
                material(template, &header).and_then(|objects| account(node, id, objects));
            match accounting {
                Ok(()) => submitted.pool_accepted = true,
                Err(Error::Expired) => {}
                Err(error) => {
                    log::warn!(
                        "native solution {solution} accepted; pool accounting failed: {error}"
                    );
                    return Ok((submitted, block_found));
                }
            }
        }
        if saved.is_ok() {
            if let Err(error) = self.done(id) {
                log::error!("could not clear native solution {solution} from the journal: {error}");
            }
        }
        Ok((submitted, block_found))
    }
    #[cfg(test)]
    pub(crate) fn replay(&self, node: &Arc<Mutex<Node>>) -> Result<()> {
        self.replay_with(node, || Ok(()))
    }
    pub(crate) fn replay_with(
        &self,
        node: &Arc<Mutex<Node>>,
        mut between_accounts: impl FnMut() -> Result<()>,
    ) -> Result<()> {
        let (chain, cancel) = {
            let node = node.lock().map_err(|_| Error::Invalid("node poisoned"))?;
            (node.chain.clone(), node.cancel.clone())
        };
        let mut pending_error = None;
        let mut accepted = Vec::new();
        // Pool accounting can wait on recovery or on missing share objects.
        // Give each saved block its native submission before entering that path.
        for id in self.pending()? {
            if cancel.load(Ordering::Acquire) {
                return Err(Error::Cancelled);
            }
            match self.relay_saved(&chain, id) {
                Ok(Some(header)) => accepted.push((id, header)),
                Ok(None) => {}
                Err(error @ Error::NativeUnavailable(_)) => {
                    pending_error.get_or_insert(error);
                }
                Err(error) => return Err(error),
            }
        }
        for (index, (id, header)) in accepted.into_iter().enumerate() {
            if index != 0 {
                between_accounts()?;
            }
            if cancel.load(Ordering::Acquire) {
                return Err(Error::Cancelled);
            }
            // Local materialization errors leave the journal entry for replay.
            let accounting = match self.accounting_objects(node, &chain, id, &header) {
                Ok(None) => {
                    // Native acceptance completes a winner that never met the
                    // pool target. Retrying pool accounting cannot credit it.
                    self.done(id)?;
                    continue;
                }
                Ok(Some(objects)) => account(node, id, objects),
                Err(Error::Cancelled) => return Err(Error::Cancelled),
                Err(error) => {
                    pending_error.get_or_insert(error);
                    continue;
                }
            };
            match accounting {
                Err(Error::CandidateRejected(reason)) => {
                    log::error!(
                        "saved solution {} pool accounting rejected: {reason}",
                        crate::objects::hex(&id)
                    );
                    self.done(id)?;
                }
                Ok(()) | Err(Error::Expired) => self.done(id)?,
                Err(Error::Cancelled) => return Err(Error::Cancelled),
                Err(Error::View) => {
                    let parent_height = header.height.saturating_sub(1);
                    let parent_hash = native::hash_bytes(header.prev_hash);
                    let guard = node.lock().map_err(|_| Error::Invalid("node poisoned"))?;
                    let view = guard.view()?;
                    if parent_height <= view.head.height {
                        match view.body_header(parent_height) {
                            Ok(anchor) if native::hash_bytes(anchor.hash()) != parent_hash => {
                                self.done(id)?;
                                continue;
                            }
                            Ok(_) => {}
                            Err(error) => {
                                pending_error.get_or_insert(error);
                                continue;
                            }
                        }
                    }
                    pending_error.get_or_insert(Error::View);
                }
                Err(error) => {
                    pending_error.get_or_insert(error);
                }
            }
        }
        pending_error.map_or(Ok(()), Err)
    }
    fn relay_saved(&self, chain: &grin_chain::Chain, id: Id) -> Result<Option<BlockHeader>> {
        let bytes = self.db.auxiliary_snapshot::<_, Error>(|tx, db| {
            Ok(db.get(tx, &key(id))?.map(ToOwned::to_owned))
        })?;
        let Some(bytes) = bytes else {
            return Ok(None);
        };
        let block: Block = match native::parse(&bytes) {
            Ok(block) => block,
            Err(Error::Invalid(reason)) => {
                log::error!(
                    "saved solution {} decode rejected: {reason}",
                    crate::objects::hex(&id)
                );
                self.done(id)?;
                return Ok(None);
            }
            Err(error) => return Err(error),
        };
        if codec::hash("WORK_ID", &native::native_bytes(&block.header)?) != id {
            log::error!(
                "saved solution {} rejected: identity mismatch",
                crate::objects::hex(&id)
            );
            self.done(id)?;
            return Ok(None);
        }
        let header = block.header.clone();
        // Pool accounting may need several attempts after Grin already has
        // the block. Grin's duplicate check only needs the body head or store.
        let submission = match chain.is_known(&header) {
            Err(grin_chain::Error::Unfit(_)) => Ok(true),
            Ok(()) => submit_native(chain, block),
            Err(error) => Err(error),
        };
        match submission {
            Ok(true) => return Ok(Some(header)),
            Ok(false) => {}
            Err(grin_chain::Error::Orphan)
                if header.height.saturating_sub(1)
                    < chain
                        .tail()
                        .map_err(|error| Error::NativeUnavailable(error.to_string()))?
                        .height => {}
            Err(error) => return Err(Error::NativeUnavailable(error.to_string())),
        }
        self.done(id)?;
        Ok(None)
    }
    fn accounting_objects(
        &self,
        node: &Arc<Mutex<Node>>,
        chain: &grin_chain::Chain,
        id: Id,
        header: &grin_core::core::BlockHeader,
    ) -> Result<Option<Vec<Object>>> {
        let source = node
            .lock()
            .map_err(|_| Error::Invalid("node poisoned"))?
            .store
            .read_source()?
            .open()?;
        let core = Key::new(Kind::Core, id);
        let bytes = source.read(core)?;
        let decoded: codec::Core = codec::decode(&bytes)?;
        let job: codec::Job = codec::decode(&decoded.job.0)?;
        // Only a job bound to this accepted native header can establish the
        // terminal below-target case. Other semantic failures go to accounting.
        if header.pow.to_difficulty(header.height).to_num() < job.difficulty
            && decoded.header.0 == native::native_bytes(header)?
        {
            let parent = chain
                .get_previous_header(header)
                .map_err(|error| Error::NativeUnavailable(error.to_string()))?;
            if below_pool_target(&decoded, &job, header, &parent)? {
                return Ok(None);
            }
        }
        let mut objects = vec![Object::new(core, bytes)?];
        for key in [
            Key::new(Kind::Finder, job.finder_reward),
            Key::new(Kind::RewardAppend, job.reward_append),
        ] {
            objects.push(Object::new(key, source.read(key)?)?);
        }
        Ok(Some(objects))
    }
}
fn retention(id: Id) -> Id {
    codec::hash("SOLUTION_RETENTION", &id)
}
fn below_pool_target(
    core: &codec::Core,
    job: &codec::Job,
    header: &BlockHeader,
    parent: &BlockHeader,
) -> Result<bool> {
    if header.pow.to_difficulty(header.height).to_num() >= job.difficulty {
        return Ok(false);
    }
    let Ok(account) = native::public_key(job.account) else {
        return Ok(false);
    };
    if !native::signature_valid(core.signature, codec::id(job)?, &account) {
        return Ok(false);
    }
    match native::verify_header_binding(
        header,
        parent,
        &core.job.0,
        job,
        &core.signature,
        core.bind_nonce,
        &core.binding_path.0,
    ) {
        Ok(_) => Ok(true),
        Err(Error::CandidateRejected(_)) => Ok(false),
        Err(error) => Err(error),
    }
}

fn signed_core(template: &Template, header: &BlockHeader) -> Result<codec::Core> {
    Ok(codec::Core {
        header: codec::Blob(native::native_bytes(header)?),
        job: codec::Blob(codec::encode(&template.job)?),
        signature: template.job_signature,
        bind_nonce: template.bind_nonce,
        binding_path: codec::List(template.binding_path.clone()),
    })
}

fn core_object(core: &codec::Core) -> Result<Object> {
    Object::new(Key::new(Kind::Core, core.work_id()), codec::encode(core)?)
}

fn share_objects(template: &Template, header: &BlockHeader, core: Object) -> Vec<Object> {
    let mut objects: Vec<_> = template.share_material(header).cloned().collect();
    objects.push(core);
    objects
}

pub(crate) fn material(template: &Template, header: &BlockHeader) -> Result<Vec<Object>> {
    let core = core_object(&signed_core(template, header)?)?;
    Ok(share_objects(template, header, core))
}

fn account(node: &Arc<Mutex<Node>>, id: Id, objects: Vec<Object>) -> Result<()> {
    let critical = node
        .lock()
        .map_err(|_| Error::Invalid("node poisoned"))?
        .critical
        .clone();
    loop {
        let _critical = critical
            .lock()
            .map_err(|_| Error::Invalid("critical validation poisoned"))?;
        let recovery = node
            .lock()
            .map_err(|_| Error::Invalid("node poisoned"))?
            .prepare_submission_recovery()?;
        let Some(recovery) = recovery else {
            let result = account_inner(node, id, objects);
            node.lock()
                .map_err(|_| Error::Invalid("node poisoned"))?
                .release_critical(id)?;
            return result;
        };
        let result = recovery.run();
        let progressed = result.progressed();
        node.lock()
            .map_err(|_| Error::Invalid("node poisoned"))?
            .finish_recovery(result)?;
        if !progressed {
            return Err(Error::View);
        }
    }
}
fn account_inner(node: &Arc<Mutex<Node>>, id: Id, objects: Vec<Object>) -> Result<()> {
    let stage = {
        let mut guard = node.lock().map_err(|_| Error::Invalid("node poisoned"))?;
        guard.ensure_view()?;
        guard.prepare_local_stage(objects)?
    };
    let checked = stage.run()?;
    node.lock()
        .map_err(|_| Error::Invalid("node poisoned"))?
        .finish_stage(checked)?;
    loop {
        let turn = {
            let mut guard = node.lock().map_err(|_| Error::Invalid("node poisoned"))?;
            guard.ensure_view()?;
            if guard.cancel.load(std::sync::atomic::Ordering::Acquire) {
                return Err(Error::Cancelled);
            }
            guard.take_local_turn(id)?
        };
        let Some(turn) = turn else {
            std::thread::sleep(std::time::Duration::from_millis(5));
            continue;
        };
        let (turn, outcome) = turn.run();
        match node
            .lock()
            .map_err(|_| Error::Invalid("node poisoned"))?
            .finish_turn(turn, outcome)?
        {
            crate::consensus::EvaluationProgress::Known
            | crate::consensus::EvaluationProgress::Ready(_) => return Ok(()),
            crate::consensus::EvaluationProgress::Pending => std::thread::yield_now(),
            crate::consensus::EvaluationProgress::Missing(key) => {
                return Err(Error::Unavailable(key))
            }
        }
    }
}

#[cfg(test)]
#[path = "submission_tests.rs"]
pub(crate) mod tests;
