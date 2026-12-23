use crate::{
    codec::{self, Id},
    mining::{Submitted, Template},
    native,
    node::Node,
    objects::{Key, Kind, Source},
    storage::{Object, Store},
    Error, Result,
};
use grin_core::{
    core::{hash::Hashed, Block, BlockHeader},
    pow::Proof,
};
use std::{
    collections::BTreeSet,
    sync::{atomic::Ordering, Arc, Mutex},
};

pub(super) struct VerifiedProof<'a> {
    template: &'a Template,
    header: BlockHeader,
    pub(super) difficulty: u64,
    pub(super) submitted: Submitted,
}

impl<'a> VerifiedProof<'a> {
    pub(super) fn candidate(template: &Template, nonce: u64, proof: Proof) -> Result<(BlockHeader, Id)> {
        let mut header = template.block.header.clone();
        header.pow.nonce = nonce;
        header.pow.proof = proof;
        let work_id = codec::hash("WORK_ID", &native::native_bytes(&header)?);
        Ok((header, work_id))
    }

    pub(super) fn verify(template: &'a Template, header: BlockHeader, work_id: Id) -> Result<Self> {
        grin_core::pow::verify_size(&header).map_err(|_| Error::Invalid("submitted cycle"))?;
        let difficulty = header.pow.to_difficulty(header.height).to_num();
        let submitted = Submitted {
            work_id,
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

pub(crate) fn submit_journaled_winner(chain: &grin_chain::Chain, block: Block) {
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
impl Store {
    fn save_local(
        &self,
        template: &Template,
        block: &Block,
        pool_share: bool,
    ) -> Result<(Id, Vec<Key>)> {
        let objects = if pool_share {
            material(template, &block.header)?
        } else {
            // A verified native-only intent pins just its Core for replay.
            vec![core_object(template, &block.header)?]
        };
        let (id, staged) = self.save_block(
            block,
            &objects,
            pool_share
                .then_some(&template.dependencies)
                .into_iter()
                .flatten()
                .copied(),
        )?;
        let staged_keys = if staged {
            objects.into_iter().map(|object| object.key).collect()
        } else {
            Vec::new()
        };
        Ok((id, staged_keys))
    }

    pub(crate) fn save_verified_solution(
        &self,
        winner: &crate::consensus::NativeWinner,
    ) -> Result<bool> {
        let (_, staged) =
            self.save_block(&winner.block, &winner.objects, winner.pins.iter().copied())?;
        Ok(staged)
    }
    fn save_block(
        &self,
        block: &Block,
        objects: &[Object],
        dependencies: impl IntoIterator<Item = Key>,
    ) -> Result<(Id, bool)> {
        let id = codec::hash("WORK_ID", &native::native_bytes(&block.header)?);
        let bytes = native::native_bytes(block)?;
        let required: BTreeSet<_> = dependencies
            .into_iter()
            .chain(objects.iter().map(|object| object.key))
            .collect();
        let staged = self.save_solution(id, &bytes, objects, &required)?;
        Ok((id, staged))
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
        // Broadcast to Grin first so LMDB fsync never delays winning-block propagation.
        let native = process_native(chain, block.clone());
        let needs_journal = native.is_err()
            || (matches!(native, Ok(NativeSubmission::Accepted | NativeSubmission::Known))
                && pool_share);
        let solution = crate::objects::hex(&id);
        let saved = if needs_journal {
            let saved = self.save_local(template, &block, pool_share);
            match &saved {
                Ok((_, keys)) if !keys.is_empty() => {
                    node.lock()
                        .unwrap_or_else(|error| error.into_inner())
                        .wake_waiting_keys(keys.iter().copied());
                }
                Ok(_) => {}
                Err(error) => {
                    log::error!("could not journal native solution {solution}: {error}");
                }
            }
            saved.is_ok()
        } else {
            false
        };
        let native = native.map_err(|error| {
            if saved {
                node.lock()
                    .unwrap_or_else(|e| e.into_inner())
                    .heads_wake
                    .notify_waiters();
            }
            Error::NativeUnavailable(error.to_string())
        })?;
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
                    if saved {
                        node.lock()
                            .unwrap_or_else(|e| e.into_inner())
                            .heads_wake
                            .notify_waiters();
                    }
                    return Ok((submitted, block_found));
                }
            }
        }
        if saved {
            if let Err(error) = self.finish_solution(id) {
                log::error!("could not clear native solution {solution} from the journal: {error}");
                node.lock()
                    .unwrap_or_else(|e| e.into_inner())
                    .heads_wake
                    .notify_waiters();
            }
        }
        Ok((submitted, block_found))
    }
    pub(crate) fn replay_solutions(&self, node: &Arc<Mutex<Node>>) -> Result<()> {
        let (chain, cancel) = {
            let node = node.lock().map_err(|_| Error::Invalid("node poisoned"))?;
            (node.chain.clone(), node.cancel.clone())
        };
        let mut pending_error = None;
        let mut accepted = Vec::new();
        // Pool accounting can wait on recovery or on missing share objects.
        // Give each saved block its native submission before entering that path.
        for id in self.pending_solutions()? {
            if cancel.load(Ordering::Acquire) {
                return Err(Error::Cancelled);
            }
            match self.relay_saved(&chain, id) {
                Ok(Some((header, native_only))) => accepted.push((id, header, native_only)),
                Ok(None) => {}
                Err(error @ Error::NativeUnavailable(_)) => {
                    pending_error.get_or_insert(error);
                }
                Err(error) => return Err(error),
            }
        }
        for (id, header, native_only) in accepted {
            if cancel.load(Ordering::Acquire) {
                return Err(Error::Cancelled);
            }
            // Local materialization errors leave the journal entry for replay.
            let accounting = match self.accounting_objects(id, &header, native_only) {
                Ok(None) => {
                    // Native acceptance completes a winner that never met the
                    // pool target. Retrying pool accounting cannot credit it.
                    self.finish_solution(id)?;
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
                    self.finish_solution(id)?;
                }
                Ok(()) | Err(Error::Expired) => self.finish_solution(id)?,
                Err(Error::Cancelled) => return Err(Error::Cancelled),
                Err(Error::View) => {
                    let parent_height = header.height.saturating_sub(1);
                    let parent_hash = native::hash_bytes(header.prev_hash);
                    let guard = node.lock().map_err(|_| Error::Invalid("node poisoned"))?;
                    let view = guard.view()?;
                    if parent_height <= view.head.height {
                        match view.body_header(parent_height) {
                            Ok(anchor) if native::hash_bytes(anchor.hash()) != parent_hash => {
                                self.finish_solution(id)?;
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
    fn relay_saved(
        &self,
        chain: &grin_chain::Chain,
        id: Id,
    ) -> Result<Option<(BlockHeader, bool)>> {
        let Some(intent) = self.solution(id)? else {
            return Ok(None);
        };
        let block: Block = match native::parse(&intent.bytes) {
            Ok(block) => block,
            Err(Error::Invalid(reason)) => {
                log::error!(
                    "saved solution {} decode rejected: {reason}",
                    crate::objects::hex(&id)
                );
                self.finish_solution(id)?;
                return Ok(None);
            }
            Err(error) => return Err(error),
        };
        if codec::hash("WORK_ID", &native::native_bytes(&block.header)?) != id {
            log::error!(
                "saved solution {} rejected: identity mismatch",
                crate::objects::hex(&id)
            );
            self.finish_solution(id)?;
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
            Ok(true) => return Ok(Some((header, intent.native_only))),
            Ok(false) => {}
            Err(grin_chain::Error::Orphan)
                if header.height.saturating_sub(1)
                    < chain
                        .tail()
                        .map_err(|error| Error::NativeUnavailable(error.to_string()))?
                        .height => {}
            Err(error) => return Err(Error::NativeUnavailable(error.to_string())),
        }
        self.finish_solution(id)?;
        Ok(None)
    }
    fn accounting_objects(
        &self,
        id: Id,
        header: &BlockHeader,
        native_only: bool,
    ) -> Result<Option<Vec<Object>>> {
        let source = self.snapshot()?;
        let core = Key::new(Kind::Core, id);
        // Verify the stored digest and decode the Core once for identity and accounting.
        let bytes = source.read(core)?;
        let decoded: codec::Core = codec::decode(&bytes)?;
        if decoded.work_id() != id {
            return Err(Error::Invalid("object identity"));
        }
        if native_only {
            if decoded.header.0 != native::native_bytes(header)?
                || header.pow.to_difficulty(header.height).to_num() >= decoded.job.difficulty
            {
                return Err(Error::Invalid("native-only solution intent"));
            }
            return Ok(None);
        }
        let job = &decoded.job;
        let mut objects = vec![Object { key: core, bytes }];
        for key in [
            Key::new(Kind::Finder, job.finder_reward),
            Key::new(Kind::RewardAppend, job.reward_append),
        ] {
            objects.push(Object {
                key,
                bytes: source.read(key)?,
            });
        }
        Ok(Some(objects))
    }
}
fn core_object(template: &Template, header: &BlockHeader) -> Result<Object> {
    let core = codec::Core {
        header: codec::Blob(native::native_bytes(header)?),
        job: template.job.clone(),
        signature: template.job_signature,
        bind_nonce: template.bind_nonce,
        binding_path: codec::List(template.binding_path.clone()),
    };
    Ok(Object {
        key: Key::new(Kind::Core, core.work_id()),
        bytes: codec::encode(&core)?.into(),
    })
}

pub(crate) fn material(template: &Template, header: &BlockHeader) -> Result<Vec<Object>> {
    let mut objects: Vec<_> = template.share_material(header).cloned().collect();
    objects.push(core_object(template, header)?);
    Ok(objects)
}

fn account(node: &Arc<Mutex<Node>>, id: Id, objects: Vec<Object>) -> Result<()> {
    use crate::consensus::EvaluationProgress;

    let critical = node
        .lock()
        .map_err(|_| Error::Invalid("node poisoned"))?
        .critical
        .clone();
    let mut objects = Some(objects);
    loop {
        let critical_guard = critical
            .lock()
            .map_err(|_| Error::Invalid("critical validation poisoned"))?;
        let recovery = {
            let mut guard = node.lock().map_err(|_| Error::Invalid("node poisoned"))?;
            guard.ensure_view()?;
            match guard.parent() {
                Ok(_) => None,
                Err(Error::View | Error::Capacity("pool recovery is incomplete")) => {
                    Some(guard.prepare_pending_head()?.ok_or(Error::View)?)
                }
                Err(error) => return Err(error),
            }
        };
        if let Some(turn) = recovery {
            let (turn, outcome) = turn.run();
            let progressed = turn.progressed(&outcome);
            let mut guard = node.lock().map_err(|_| Error::Invalid("node poisoned"))?;
            guard.finish_turn(turn, outcome)?;
            if !progressed && guard.parent().is_err() {
                return Err(Error::View);
            }
            continue;
        }

        if let Some(objects) = objects.take() {
            let stage = node
                .lock()
                .map_err(|_| Error::Invalid("node poisoned"))?
                .prepare_staging(objects, crate::node::StageOrigin::Local)?
                .ok_or(Error::Cancelled)?;
            let checked = stage.run()?;
            node.lock()
                .map_err(|_| Error::Invalid("node poisoned"))?
                .finish_stage(checked)?;
        }

        let turn = {
            let mut guard = node.lock().map_err(|_| Error::Invalid("node poisoned"))?;
            if guard.cancel.load(Ordering::Acquire) {
                return Err(Error::Cancelled);
            }
            match guard.take_local_turn(id)? {
                Some(turn) => Ok(turn),
                None => Err(guard.turn_completion(id).ok_or(Error::View)?),
            }
        };
        let turn = match turn {
            Ok(turn) => turn,
            Err(completion) => {
                drop(critical_guard);
                completion.wait();
                continue;
            }
        };
        let (turn, outcome) = turn.run();
        match node
            .lock()
            .map_err(|_| Error::Invalid("node poisoned"))?
            .finish_turn(turn, outcome)?
        {
            EvaluationProgress::Known | EvaluationProgress::Ready(_) => return Ok(()),
            EvaluationProgress::Pending => {}
            EvaluationProgress::Missing(key) => return Err(Error::Unavailable(key)),
        }
        drop(critical_guard);
        std::thread::yield_now();
    }
}

#[cfg(test)]
#[path = "submission_tests.rs"]
pub(crate) mod tests;
