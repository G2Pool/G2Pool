#[cfg(test)]
mod bootstrap_tests;
mod profile;
#[cfg(test)]
mod replay_tests;
mod reward_append;
pub use profile::Profile;
pub(crate) use profile::IDLE_RETARGET_BLOCKS;
pub(crate) use reward_append::{kernel_first_leaf_proof, ParentPeaks};

use crate::{codec::*, limits::Budget, Error, Result};
use grin_chain::{
    linked_list::{ListEntry, ListIndex, ListWrapper},
    pipe,
    store::{nrd_recent_kernel_index, Batch},
    txhashset::{self, PMMRHandle},
    types::{CommitPos, TxHashSetRoots},
    Chain,
};
use grin_core::core::committed::Committed;
use grin_core::core::hash::{Hash, Hashed};
use grin_core::core::merkle_proof::MerkleProof;
use grin_core::core::pmmr::{
    family_branch, insertion_to_pmmr_index, n_leaves, peaks, ReadablePMMR, ReadonlyPMMR,
};
use grin_core::core::{
    Block, BlockHeader, HeaderVersion, Inputs, KernelFeatures, Output, Transaction,
    TransactionBody, TxKernel,
};
use grin_core::ser::{
    DeserializationMode, PMMRIndexHashable, ProtocolVersion, Readable, Writeable,
};
use grin_core::{consensus, global, pow, ser};
use grin_keychain::BlindingFactor;
use grin_util::secp::{self, pedersen::Commitment};
use std::{
    collections::{hash_map::Entry, BTreeMap, HashMap, HashSet},
    io::{self, Cursor},
    sync::{Arc, LazyLock, Mutex, OnceLock},
};

pub(crate) const OUTPUT_LOOKUP_BATCH: usize = 256;

// Only relative heights requiring an ancestor lookup are collected.
type NrdLookback = (Commitment, u64);

fn nrd_lookbacks<'a>(
    kernels: impl IntoIterator<Item = &'a TxKernel>,
    version: HeaderVersion,
) -> Option<Vec<NrdLookback>> {
    let mut excesses = HashSet::new();
    let mut lookbacks = Vec::new();
    for kernel in kernels {
        if let KernelFeatures::NoRecentDuplicate {
            relative_height, ..
        } = kernel.features
        {
            if version < HeaderVersion(4)
                || !global::is_nrd_enabled()
                || !excesses.insert(kernel.excess)
            {
                return None;
            }
            let relative_height = u64::from(relative_height);
            if relative_height > 1 {
                lookbacks.push((kernel.excess, relative_height));
            }
        }
    }
    Some(lookbacks)
}

// Verification and operations on public scalars share an immutable context.
// Creating a value commitment requires Grin's Commit capability.
static PUBLIC_SECP: LazyLock<secp::Secp256k1> =
    LazyLock::new(|| secp::Secp256k1::with_caps(secp::ContextFlag::Commit));

pub(crate) fn public_scalar(bytes: &[u8]) -> Option<secp::key::SecretKey> {
    secp::key::SecretKey::from_slice(&PUBLIC_SECP, bytes).ok()
}

pub fn hash_bytes(hash: Hash) -> Id {
    hash.as_bytes().try_into().unwrap()
}
pub fn native_bytes<T: Writeable>(value: &T) -> Result<Vec<u8>> {
    ser::ser_vec(value, ProtocolVersion(profile::NATIVE_CODEC))
        .map_err(|_| Error::Invalid("native encoding"))
}
pub fn parse<T: Readable + Writeable>(bytes: &[u8]) -> Result<T> {
    struct ExpectedBytes<'a>(Option<&'a [u8]>);

    impl io::Write for ExpectedBytes<'_> {
        fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
            self.0 = self.0.and_then(|remaining| remaining.strip_prefix(bytes));
            Ok(bytes.len())
        }

        fn flush(&mut self) -> io::Result<()> {
            Ok(())
        }
    }

    let version = ProtocolVersion(profile::NATIVE_CODEC);
    let mut cursor = Cursor::new(bytes);
    let value: T = ser::deserialize(&mut cursor, version, DeserializationMode::Full)
        .map_err(|_| Error::Invalid("native decoding"))?;
    if cursor.position() != bytes.len() as u64 {
        return Err(Error::Invalid("noncanonical native bytes"));
    }
    // Grin normalizes some encodings when reading. Compare its writer's
    // output in place to avoid allocating a second copy of the payload.
    let mut expected = ExpectedBytes(Some(bytes));
    value
        .write(&mut ser::BinWriter::new(&mut expected, version))
        .map_err(|_| Error::Invalid("native encoding"))?;
    if expected.0 != Some(&[]) {
        return Err(Error::Invalid("noncanonical native bytes"));
    }
    Ok(value)
}
pub fn public_key(bytes: Point) -> Result<secp::key::PublicKey> {
    let key = secp::key::PublicKey::from_slice(&PUBLIC_SECP, &bytes)
        .map_err(|_| Error::Invalid("account key"))?;
    if key.serialize_vec(&PUBLIC_SECP, true).as_slice() != bytes {
        return Err(Error::Invalid("account encoding"));
    }
    Ok(key)
}
pub fn commitment(bytes: Point) -> Result<secp::pedersen::Commitment> {
    let c = secp::pedersen::Commitment(bytes);
    commitment_key(c).map_err(|_| Error::Invalid("commitment encoding"))?;
    Ok(c)
}
pub(crate) fn commitment_key(c: secp::pedersen::Commitment) -> Result<secp::key::PublicKey> {
    c.to_pubkey(&PUBLIC_SECP)
        .map_err(|_| Error::Invalid("commitment public key"))
}
pub(crate) fn output_proof_valid(output: &Output) -> bool {
    PUBLIC_SECP
        .verify_bullet_proof(output.commitment(), output.proof, None)
        .is_ok()
}
pub(crate) fn coupon_amount_valid(output: &Output, kernel: &TxKernel, value: u64) -> Result<bool> {
    let amount = PUBLIC_SECP
        .commit_value(value)
        .map_err(|_| Error::Invalid("amount commitment"))?;
    Ok(PUBLIC_SECP.verify_commit_sum(
        vec![output.commitment()],
        vec![kernel.excess, amount],
    ))
}

pub(crate) fn kernel_signature_valid(kernel: &TxKernel, public: &secp::key::PublicKey) -> bool {
    kernel
        .msg_to_sign()
        .is_ok_and(|message| verify_signature(&kernel.excess_sig, &message, public))
}

pub fn signature_valid(sig: Sig, digest: Id, public: &secp::key::PublicKey) -> bool {
    let signature = match secp::Signature::from_raw_data(&sig) {
        Ok(s) => s,
        Err(_) => return false,
    };
    let message = secp::Message::from_slice(&digest).unwrap();
    verify_signature(&signature, &message, public)
}

fn verify_signature(
    signature: &secp::Signature,
    message: &secp::Message,
    public: &secp::key::PublicKey,
) -> bool {
    grin_core::libtx::aggsig::verify_single(
        &PUBLIC_SECP,
        signature,
        message,
        None,
        public,
        Some(public),
        false,
    )
}

struct CandidateState {
    prev_root: Hash,
    roots: TxHashSetRoots,
    sizes: (u64, u64, u64),
}

// Rotate by a receipt window so the newest window survives every rotation.
#[derive(Default)]
pub(crate) struct CandidateChecks(Mutex<CandidateVerdicts>);

#[derive(Default)]
struct CandidateVerdicts {
    generations: [HashSet<Id>; 2],
}

pub(crate) fn cacheable_body(body: &TransactionBody) -> bool {
    // Wire encoding can normalize legacy input features and order. The
    // batch proof verifier also uses the first proof's length.
    matches!(body.inputs, grin_core::core::Inputs::CommitOnly(_))
        && body
            .outputs()
            .iter()
            .all(|output| output.proof.plen == secp::constants::SINGLE_BULLET_PROOF_SIZE)
}

impl CandidateChecks {
    fn digest(block: &Block) -> Result<Option<Id>> {
        if !cacheable_body(&block.body) {
            return Ok(None);
        }
        // The verdict binds the parent, all committed roots and
        // the complete body. Work checks the nonce and cycle independently.
        let mut digest = blake2::blake2b::Blake2b::new(32);
        digest.update(b"G2POOL_CHECKED_NATIVE_CANDIDATE\0");
        digest.update(&[
            global::get_chain_type() as u8,
            u8::from(global::is_nrd_enabled()),
        ]);
        let mut writer = ser::BinWriter::new(&mut digest, ProtocolVersion(profile::NATIVE_CODEC));
        block
            .header
            .write_pre_pow(&mut writer)
            .and_then(|_| block.header.pow.write_pre_pow(&mut writer))
            .and_then(|_| block.body.write(&mut writer))
            .map_err(|_| Error::Invalid("native encoding"))?;
        Ok(Some(digest.finalize().as_bytes().try_into().unwrap()))
    }

    fn contains(&self, key: Id) -> bool {
        self.0
            .lock()
            .unwrap_or_else(|error| error.into_inner())
            .generations
            .iter()
            .any(|generation| generation.contains(&key))
    }

    fn insert(&self, key: Id) {
        let mut checks = self.0.lock().unwrap_or_else(|error| error.into_inner());
        let [current, previous] = &mut checks.generations;
        if current.contains(&key) || previous.contains(&key) {
            return;
        }
        if current.len() == profile::MAX_PAYOUT_RECEIPTS {
            std::mem::swap(current, previous);
            current.clear();
        }
        current.insert(key);
    }
}

const OUTPUT_HISTORY_CHANGES: usize = 240_000;
const OUTPUT_HISTORY_BLOCKS: usize = 16_384;
const CURRENT_OUTPUT_POINTS: usize = 8_192;

struct OutputDelta {
    hash: Hash,
    parent: Hash,
    // Each change records membership just before this block applied.
    changes: Box<[(Point, bool)]>,
}

impl OutputDelta {
    fn rewind(&self, presence: &mut HashMap<Point, bool>) {
        let probes = (usize::BITS - self.changes.len().leading_zeros()) as usize;
        if presence.len().saturating_mul(probes) < self.changes.len() {
            for (commitment, unspent) in presence {
                let end = self.changes.partition_point(|(key, _)| key <= commitment);
                if let Some((_, previous)) = self.changes[..end]
                    .last()
                    .filter(|(key, _)| key == commitment)
                {
                    *unspent = *previous;
                }
            }
        } else {
            for (commitment, previous) in &*self.changes {
                if let Some(unspent) = presence.get_mut(commitment) {
                    *unspent = *previous;
                }
            }
        }
    }
}

#[derive(Clone, Default)]
pub(crate) struct OutputHistory {
    blocks: imbl::OrdMap<u64, Arc<OutputDelta>>,
    current_head: Option<Anchor>,
    current: imbl::OrdMap<Point, bool>,
    #[cfg(test)]
    current_reads: usize,
}

impl OutputHistory {
    fn pin_current(&mut self, head: &Anchor) {
        if self.current_head.as_ref() != Some(head) {
            self.current.clear();
            self.current_head = Some(head.clone());
        }
    }

    fn delta(&mut self, chain: &Chain, height: u64, hash: Hash) -> Result<Arc<OutputDelta>> {
        use grin_core::core::Inputs;

        if let Some(delta) = self.blocks.get(&height).filter(|delta| delta.hash == hash) {
            return Ok(delta.clone());
        }
        let block = chain.get_block(&hash).map_err(unavailable)?;
        if block.header.height != height || block.hash() != hash {
            return Err(Error::NativeUnavailable("incorrect historical body".into()));
        }
        let mut changes = Vec::with_capacity(block.outputs().len() + block.body.inputs.len());
        changes.extend(
            block
                .outputs()
                .iter()
                .map(|output| (output.commitment().0, false)),
        );
        match &block.body.inputs {
            Inputs::CommitOnly(inputs) => {
                changes.extend(inputs.iter().map(|input| (input.commitment().0, true)));
            }
            Inputs::FeaturesAndCommit(inputs) => {
                changes.extend(inputs.iter().map(|input| (input.commitment().0, true)));
            }
        }
        // Undo creations before restoring spends for the same commitment.
        changes.sort_unstable();
        let delta = Arc::new(OutputDelta {
            hash,
            parent: block.header.prev_hash,
            changes: changes.into_boxed_slice(),
        });
        // Prefer recent deltas. A deeper walk can stream older blocks
        // without evicting the suffix that the next query will repeat.
        if delta.changes.len() <= OUTPUT_HISTORY_CHANGES {
            self.blocks.remove(&height);
            let mut changes: usize = self.blocks.values().map(|block| block.changes.len()).sum();
            while changes + delta.changes.len() > OUTPUT_HISTORY_CHANGES
                || self.blocks.len() >= OUTPUT_HISTORY_BLOCKS
            {
                let &(oldest, ref previous) =
                    self.blocks.get_min().expect("nonempty output history");
                if oldest > height {
                    return Ok(delta);
                }
                changes -= previous.changes.len();
                self.blocks.remove(&oldest);
            }
            self.blocks.insert(height, delta.clone());
        }
        Ok(delta)
    }
}

struct WorkAnchor {
    view_head: Anchor,
    anchor: Anchor,
    header: BlockHeader,
    target: consensus::HeaderDifficultyInfo,
    root: OnceLock<Hash>,
}
impl WorkAnchor {
    fn root(&self, view: &View<'_>) -> Result<Hash> {
        if let Some(root) = self.root.get() {
            return Ok(*root);
        }
        let root = view.header_root(&self.header)?;
        Ok(*self.root.get_or_init(|| root))
    }
}

pub struct View<'a> {
    pub chain: &'a Chain,
    pub profile: Profile,
    pub head: Anchor,
    pub now: i64,
    work_anchor: Mutex<Option<Arc<WorkAnchor>>>,
    staged_cores: Option<Arc<VerifiedCores>>,
    candidate_checks: Option<Arc<CandidateChecks>>,
}
impl<'a> View<'a> {
    pub fn pin(chain: &'a Chain, profile: Profile, now: i64) -> Result<Self> {
        if hash_bytes(chain.genesis().hash()) != profile.genesis {
            return Err(Error::View);
        }
        let head = chain.head_header().map_err(unavailable)?;
        Ok(Self {
            chain,
            profile,
            head: Anchor {
                height: head.height,
                hash: hash_bytes(head.hash()),
            },
            now,
            work_anchor: Mutex::new(None),
            staged_cores: None,
            candidate_checks: None,
        })
    }
    pub(crate) fn with_staged_cores(mut self, cores: Option<Arc<VerifiedCores>>) -> Self {
        self.staged_cores = cores;
        self
    }
    pub(crate) fn with_candidate_checks(mut self, checks: Arc<CandidateChecks>) -> Self {
        self.candidate_checks = Some(checks);
        self
    }
    pub(crate) fn authenticate_core(&self, id: Id, bytes: &[u8]) -> Result<Arc<Work>> {
        if let Some((_, work)) = self
            .staged_cores
            .as_ref()
            .filter(|batch| batch.matches(self))
            .and_then(|batch| batch.cores.get(&id))
            .filter(|(staged, _)| staged.as_ref() == bytes)
        {
            self.check()?;
            return Ok(work.clone());
        }
        let core = decode(bytes).map_err(candidate_data_error)?;
        Ok(Arc::new(Work::verify_keyed(core, id, self)?))
    }
    pub fn check(&self) -> Result<()> {
        let h = self.chain.head().map_err(unavailable)?;
        if h.height != self.head.height || hash_bytes(h.hash()) != self.head.hash {
            return Err(Error::View);
        }
        Ok(())
    }
    pub(crate) fn extends(&self, previous: &Anchor) -> Result<bool> {
        if previous.height >= self.head.height {
            self.check()?;
            return Ok(previous == &self.head);
        }
        // An unavailable native read cannot establish a reorg.
        match self.anchor(previous) {
            Ok(_) => Ok(true),
            Err(Error::View) => Ok(false),
            Err(error) => Err(error),
        }
    }
    pub fn anchor(&self, a: &Anchor) -> Result<BlockHeader> {
        // A shorter body fork can win by cumulative work. A known higher
        // header with less work has been displaced, even above our height.
        if a.height > self.head.height {
            if let Ok(header) = self.chain.get_block_header(&Hash::from_vec(&a.hash)) {
                let head = self.chain.head().map_err(unavailable)?;
                if header.height == a.height
                    && head.height == self.head.height
                    && hash_bytes(head.hash()) == self.head.hash
                    && header.total_difficulty() < head.total_difficulty
                {
                    return Err(Error::View);
                }
            }
        }
        let header = self.body_header(a.height)?;
        if hash_bytes(header.hash()) != a.hash {
            return Err(Error::View);
        }
        Ok(header)
    }
    pub(crate) fn body_header(&self, height: u64) -> Result<BlockHeader> {
        let header = if height == self.head.height {
            self.chain
                .get_block_header(&Hash::from_vec(&self.head.hash))
                .map_err(unavailable)?
        } else {
            let index = self.chain.header_pmmr();
            let index = index.read();
            self.body_header_locked(&index, height, &|| Ok(()))?
        };
        self.check_anchor_view()?;
        Ok(header)
    }

    fn body_header_locked(
        &self,
        headers: &PMMRHandle<BlockHeader>,
        height: u64,
        check: &impl Fn() -> Result<()>,
    ) -> Result<BlockHeader> {
        if height > self.head.height {
            return Err(Error::NativeUnavailable(
                "Grin anchor is ahead of the validated body chain".into(),
            ));
        }
        let mut cursor_height = self.head.height;
        let mut hash = Hash::from_vec(&self.head.hash);
        let low = cursor_height.saturating_sub(global::cut_through_horizon() as u64);
        while cursor_height > height {
            check()?;
            // A matching ancestor lets us use the header index for the
            // shared prefix, even while Grin downloads a competing body.
            if insertion_to_pmmr_index(cursor_height) < headers.size
                && headers
                    .get_header_hash_by_height(cursor_height)
                    .map_err(unavailable)?
                    == hash
            {
                hash = headers
                    .get_header_hash_by_height(height)
                    .map_err(unavailable)?;
                break;
            }
            if cursor_height == low {
                return Err(Error::NativeUnavailable(
                    "Grin header and body forks diverge beyond the rewind horizon".into(),
                ));
            }
            hash = self
                .chain
                .get_block_header(&hash)
                .map_err(unavailable)?
                .prev_hash;
            cursor_height -= 1;
        }
        self.chain.get_block_header(&hash).map_err(unavailable)
    }
    pub(crate) fn check_anchor_view(&self) -> Result<()> {
        // A moving body tip cannot establish that the requested anchor was
        // orphaned. Recovery treats an anchor mismatch as evidence of a fork.
        match self.check() {
            Err(Error::View) => Err(Error::NativeUnavailable(
                "Grin body head changed during anchor lookup".into(),
            )),
            result => result,
        }
    }
    fn work_anchor(&self, anchor: &Anchor) -> Result<Arc<WorkAnchor>> {
        // Lineage batches commonly verify several cores on the same native
        // anchor. One entry avoids repeated Grin reads with fixed memory.
        let mut cached = self
            .work_anchor
            .lock()
            .unwrap_or_else(|error| error.into_inner());
        if let Some(context) = &*cached {
            if context.anchor == *anchor && context.view_head == self.head {
                self.check_anchor_view()?;
                return Ok(context.clone());
            }
        }
        let header = self.anchor(anchor)?;
        let context = Arc::new(WorkAnchor {
            view_head: self.head.clone(),
            anchor: anchor.clone(),
            target: self.target_after(&header)?,
            header,
            root: OnceLock::new(),
        });
        *cached = Some(context.clone());
        Ok(context)
    }
    fn header_root(&self, parent: &BlockHeader) -> Result<Hash> {
        let headers = self.chain.header_pmmr();
        let headers = headers.read();
        let mut cursor = std::borrow::Cow::Borrowed(parent);
        let mut suffix = Vec::new();
        let low = self
            .head
            .height
            .saturating_sub(global::cut_through_horizon() as u64);
        loop {
            let position = insertion_to_pmmr_index(cursor.height);
            if position < headers.size
                && headers
                    .get_header_hash_by_height(cursor.height)
                    .map_err(unavailable)?
                    == cursor.hash()
            {
                let next = cursor
                    .height
                    .checked_add(1)
                    .ok_or(Error::Invalid("height overflow"))?;
                let size = insertion_to_pmmr_index(next);
                let prefix = ReadonlyPMMR::at(&headers.backend, size);
                let frontier = prefix.peaks();
                if frontier.len() != peaks(size).len() {
                    return Err(unavailable("incomplete native header PMMR peaks"));
                }
                return Ok(reward_append::append_root(
                    size,
                    &frontier,
                    suffix.into_iter().rev(),
                ));
            }
            // A header-only fork can displace the validated body suffix in the
            // index. Rebuild those leaves from the pinned body's headers.
            if cursor.height <= low {
                return Err(unavailable(
                    "native header PMMR has no retained body fork point",
                ));
            }
            suffix.push(cursor.hash_with_index(position));
            let previous = self
                .chain
                .get_block_header(&cursor.prev_hash)
                .map_err(unavailable)?;
            if previous.height != cursor.height - 1 || previous.hash() != cursor.prev_hash {
                return Err(unavailable("inconsistent native header history"));
            }
            cursor = std::borrow::Cow::Owned(previous);
        }
    }
    fn history(&self, anchor: &Anchor) -> Result<()> {
        if self
            .chain
            .tail()
            .is_ok_and(|tail| anchor.height < tail.height.saturating_sub(1))
            || self.head.height.saturating_sub(anchor.height) > global::cut_through_horizon() as u64
        {
            return Err(Error::NativeUnavailable("anchor is outside retained native rewind history; recover native history before pool admission".into()));
        }
        Ok(())
    }
    pub fn target(&self, a: &Anchor) -> Result<consensus::HeaderDifficultyInfo> {
        Ok(self.work_anchor(a)?.target.clone())
    }
    fn target_after(&self, parent: &BlockHeader) -> Result<consensus::HeaderDifficultyInfo> {
        let height = parent
            .height
            .checked_add(1)
            .ok_or(Error::Invalid("height overflow"))?;
        native_difficulty(
            height,
            grin_chain::store::DifficultyIter::from(parent.hash(), self.chain.store()),
        )
    }
    #[cfg(test)]
    pub fn unspent(&self, a: &Anchor, c: secp::pedersen::Commitment) -> Result<bool> {
        Ok(self.unspent_many(a, &[c])?[0])
    }
    pub fn unspent_many(
        &self,
        a: &Anchor,
        commitments: &[secp::pedersen::Commitment],
    ) -> Result<Vec<bool>> {
        self.unspent_groups(&[(a, commitments)], &mut OutputHistory::default())
    }
    #[cfg(test)]
    fn rewind_unspent_for_test(
        &self,
        a: &Anchor,
        commitments: &[secp::pedersen::Commitment],
    ) -> Result<Vec<bool>> {
        self.check()?;
        let parent = self.anchor(a)?;
        self.history(a)?;
        let hh = self.chain.header_pmmr();
        let th = self.chain.txhashset();
        let result = {
            let mut headers = hh.write();
            let mut tree = th.write();
            txhashset::extending_readonly(&mut headers, &mut tree, |ext, batch| {
                pipe::rewind_and_apply_fork(&parent, ext, batch, &|_| Ok(()))?;
                commitments
                    .iter()
                    .map(|c| match batch.get_output_pos_height(c)? {
                        None => Ok(false),
                        Some(pos) => {
                            let output = ext
                                .extension
                                .utxo_view(ext.header_extension)
                                .get_unspent_output_at(pos.pos - 1)?;
                            if output.commitment() != *c {
                                return Err(grin_chain::Error::Other(
                                    "historical index mismatch".into(),
                                ));
                            }
                            Ok(true)
                        }
                    })
                    .collect::<std::result::Result<Vec<_>, grin_chain::Error>>()
            })
            .map_err(unavailable)?
        };
        self.check()?;
        Ok(result)
    }
    /// Return membership in request order, walking the pinned body chain once.
    pub(crate) fn unspent_groups(
        &self,
        groups: &[(&Anchor, &[secp::pedersen::Commitment])],
        history: &mut OutputHistory,
    ) -> Result<Vec<bool>> {
        use std::cmp::Reverse;

        if groups.is_empty() {
            return Ok(Vec::new());
        }
        if let [(anchor, commitments)] = groups {
            if **anchor == self.head {
                return self.current_unspent(commitments, history);
            }
        }
        self.check()?;
        let mut order = Vec::with_capacity(groups.len());
        let mut commitments = Vec::new();
        for &(anchor, keys) in groups {
            order.push((anchor, commitments.len(), keys));
            commitments.extend_from_slice(keys);
        }
        order.sort_unstable_by_key(|&(anchor, _, _)| (Reverse(anchor.height), anchor.hash));
        let newest = order[0].0;
        if newest.height > self.head.height {
            self.body_header(newest.height)?;
        }
        let oldest = order.last().unwrap().0;
        self.anchor(oldest)?;
        self.history(oldest)?;

        let mut result = vec![false; commitments.len()];
        commitments.sort_unstable_by_key(|key| key.0);
        commitments.dedup();
        let mut presence: HashMap<_, _> = commitments
            .iter()
            .map(|key| key.0)
            .zip(self.current_unspent(&commitments, history)?)
            .collect();
        let mut height = self.head.height;
        let mut hash = Hash::from_vec(&self.head.hash);
        for (anchor, offset, keys) in order {
            while height > anchor.height {
                // Stop obsolete work on a moving Grin head. Hash links in
                // this walk establish the intermediate anchors themselves.
                if (self.head.height - height).is_multiple_of(64) {
                    self.check()?;
                }
                let delta = history.delta(self.chain, height, hash)?;
                delta.rewind(&mut presence);
                hash = delta.parent;
                height -= 1;
            }
            if hash_bytes(hash) != anchor.hash {
                self.check()?;
                return Err(Error::View);
            }
            for (value, commitment) in result[offset..].iter_mut().zip(keys) {
                *value = presence[&commitment.0];
            }
        }
        self.check()?;
        Ok(result)
    }

    // Call with both native locks held. PIBD can apply individual PMMR
    // segments before publishing a new body head and output index.
    fn checked_body_state(&self, tree: &txhashset::TxHashSet) -> Result<BlockHeader> {
        let head = self.chain.head_header().map_err(unavailable)?;
        if head.height != self.head.height || hash_bytes(head.hash()) != self.head.hash {
            return Err(Error::View);
        }
        if (
            tree.output_mmr_size(),
            tree.rangeproof_mmr_size(),
            tree.kernel_mmr_size(),
        ) != (
            head.output_mmr_size,
            head.output_mmr_size,
            head.kernel_mmr_size,
        ) {
            return Err(Error::NativeUnavailable(
                "Grin PMMR sizes do not match the validated body head".into(),
            ));
        }
        Ok(head)
    }

    pub(crate) fn parent_peaks(&self, parent: &BlockHeader) -> Result<ParentPeaks> {
        let anchor = Anchor {
            height: parent.height,
            hash: hash_bytes(parent.hash()),
        };
        let canonical = self.anchor(&anchor)?;
        if native_bytes(&canonical)? != native_bytes(parent)? {
            return Err(unavailable(
                "parent header differs from pinned native history",
            ));
        }
        let headers = self.chain.header_pmmr();
        let tree = self.chain.txhashset();
        let _headers = headers.read();
        let tree = tree.read();
        self.checked_body_state(&tree)?;
        self.history(&anchor)?;
        let parent_peaks = ParentPeaks {
            outputs: tree.output_pmmr_at(parent).peaks(),
            rangeproofs: tree.rangeproof_pmmr_at(parent).peaks(),
            kernels: tree.kernel_pmmr_at(parent).peaks(),
            kernel_size: parent.kernel_mmr_size,
        };
        let bag = reward_append::bag_peaks;
        if parent_peaks.outputs.len() != peaks(parent.output_mmr_size).len()
            || parent_peaks.rangeproofs.len() != parent_peaks.outputs.len()
            || parent_peaks.kernels.len() != peaks(parent.kernel_mmr_size).len()
            || bag(parent.output_mmr_size, &parent_peaks.rangeproofs) != parent.range_proof_root
            || bag(parent.kernel_mmr_size, &parent_peaks.kernels) != parent.kernel_root
        {
            return Err(unavailable("parent PMMR peaks do not match native history"));
        }
        Ok(parent_peaks)
    }

    pub(crate) fn canonical_candidate(&self, header: &BlockHeader) -> Result<Option<Block>> {
        if header.height > self.head.height {
            return Ok(None);
        }
        let hash = header.hash();
        if self.body_header(header.height)?.hash() != hash
            || !self.chain.block_exists(hash).map_err(unavailable)?
        {
            return Ok(None);
        }
        let block = self.chain.get_block(&hash).map_err(unavailable)?;
        self.check()?;
        if native_bytes(&block.header)? != native_bytes(header)? {
            return Err(Error::CandidateRejected("canonical native header"));
        }
        Ok(Some(block))
    }

    // Without an explicit parent, check eligibility for the next block on this view.
    pub(crate) fn has_nrd_conflict(
        &self,
        parent: Option<&BlockHeader>,
        lookbacks: &[NrdLookback],
        budget: Option<&Budget>,
    ) -> Result<bool> {
        if lookbacks.is_empty() || !global::is_nrd_enabled() {
            return Ok(false);
        }
        let check = || budget.map_or(Ok(()), Budget::check);
        check()?;
        let headers = self.chain.header_pmmr();
        let tree = self.chain.txhashset();
        let headers = headers.read();
        let tree = tree.read();
        let head = self.checked_body_state(&tree)?;
        let canonical = parent
            .filter(|parent| parent.height != head.height)
            .map(|parent| self.body_header_locked(&headers, parent.height, &check))
            .transpose()?;
        let canonical = canonical.as_ref().unwrap_or(&head);
        if let Some(parent) = parent {
            if canonical.hash() != parent.hash() {
                return Err(Error::View);
            }
            if native_bytes(canonical)? != native_bytes(parent)? {
                return Err(unavailable(
                    "parent header differs from pinned native history",
                ));
            }
        }
        let parent = canonical;
        // The index may have been rebuilt before a reorg to a shorter chain.
        let indexed_window =
            (consensus::WEEK_HEIGHT * 2).saturating_sub(u64::from(global::cut_through_horizon()));
        let index_cutoff = head.height.saturating_sub(indexed_window);
        let store = self.chain.store();
        let mut batch = None;
        let mut scan = HashMap::new();
        for &(excess, relative_height) in lookbacks {
            check()?;
            // The lookback excludes ancestors at exactly the relative height.
            let min_h = parent.height.saturating_sub(relative_height - 2);
            if min_h >= index_cutoff {
                // Stock Grin's UTXO view opens its batch under the same read locks.
                let batch = match &mut batch {
                    Some(batch) => batch,
                    empty => empty.insert(store.batch().map_err(unavailable)?),
                };
                if Self::indexed_nrd_conflict(batch, parent, excess, min_h, &check)? {
                    return Ok(true);
                }
            } else {
                scan.insert(excess, min_h);
            }
        }
        drop(batch);
        self.scan_nrd_history(&headers, &tree, parent, scan, &check)
    }

    fn indexed_nrd_conflict(
        batch: &Batch<'_>,
        parent: &BlockHeader,
        excess: Commitment,
        min_h: u64,
        check: &impl Fn() -> Result<()>,
    ) -> Result<bool> {
        let in_range = |pos: CommitPos| {
            (min_h..=parent.height).contains(&pos.height)
                && (1..=parent.kernel_mmr_size).contains(&pos.pos)
        };
        let index = nrd_recent_kernel_index();
        match index.get_list(batch, excess).map_err(unavailable)? {
            None => Ok(false),
            Some(ListWrapper::Single { pos }) => Ok(in_range(pos)),
            Some(ListWrapper::Multi { head, .. }) => {
                // Grin links from the highest PMMR position to older entries.
                let mut current = head;
                loop {
                    check()?;
                    let entry = index
                        .get_entry(batch, excess, current)
                        .map_err(unavailable)?;
                    let (pos, next) = match entry {
                        Some(
                            ListEntry::Head { pos, next } | ListEntry::Middle { pos, next, .. },
                        ) => (pos, Some(next)),
                        Some(ListEntry::Tail { pos, .. }) => (pos, None),
                        None => return Err(unavailable("missing NRD index entry")),
                    };
                    if pos.pos != current || next.is_some_and(|next| next >= current) {
                        return Err(unavailable("invalid NRD index link"));
                    }
                    if pos.height <= parent.height {
                        return Ok(in_range(pos));
                    }
                    let Some(next) = next else {
                        return Ok(false);
                    };
                    current = next;
                }
            }
        }
    }

    fn scan_nrd_history(
        &self,
        headers: &PMMRHandle<BlockHeader>,
        tree: &txhashset::TxHashSet,
        parent: &BlockHeader,
        mut cutoffs: HashMap<Commitment, u64>,
        check: &impl Fn() -> Result<()>,
    ) -> Result<bool> {
        // Translate each inclusive minimum height into a zero-based PMMR
        // position. Reuse headers for equal heights and scan the leaves once.
        let mut sizes = HashMap::new();
        for cutoff in cutoffs.values_mut() {
            check()?;
            *cutoff = if let Some(prev_height) = cutoff.checked_sub(1) {
                match sizes.entry(prev_height) {
                    Entry::Occupied(entry) => *entry.get(),
                    Entry::Vacant(entry) => *entry.insert(
                        self.body_header_locked(headers, prev_height, check)?
                            .kernel_mmr_size,
                    ),
                }
            } else {
                0
            };
        }
        let Some(&start) = cutoffs.values().min() else {
            return Ok(false);
        };
        let kernels = tree.kernel_pmmr_at(parent);
        if kernels.root().map_err(unavailable)? != parent.kernel_root {
            return Err(unavailable("kernel PMMR does not match native history"));
        }
        for index in n_leaves(start)..n_leaves(parent.kernel_mmr_size) {
            if index.is_multiple_of(256) {
                check()?;
            }
            let pos = insertion_to_pmmr_index(index);
            let kernel = kernels
                .get_data(pos)
                .ok_or_else(|| unavailable("missing kernel PMMR leaf"))?;
            if kernel.is_nrd()
                && cutoffs
                    .get(&kernel.excess)
                    .is_some_and(|&cutoff| pos >= cutoff)
            {
                return Ok(true);
            }
        }
        check()?;
        Ok(false)
    }

    pub(crate) fn transaction_eligible(&self, tx: &Transaction) -> Result<bool> {
        let height = self
            .head
            .height
            .checked_add(1)
            .ok_or(Error::Invalid("height overflow"))?;
        if tx.lock_height() > height {
            return Ok(false);
        }
        let Some(lookbacks) = nrd_lookbacks(tx.kernels(), consensus::header_version(height)) else {
            return Ok(false);
        };
        if self.has_nrd_conflict(None, &lookbacks, None)? {
            return Ok(false);
        }
        let inputs = tx.inputs();
        if inputs.is_empty() {
            return Ok(true);
        }
        let headers = self.chain.header_pmmr();
        let tree = self.chain.txhashset();
        let spent = {
            let headers = headers.read();
            let tree = tree.read();
            self.checked_body_state(&tree)?;
            txhashset::utxo_view(&headers, &tree, |view, batch| {
                view.validate_inputs(&inputs, batch)
            })
        };
        self.check()?;
        let spent = match spent {
            Ok(outputs) => outputs,
            Err(grin_chain::Error::AlreadySpent(_) | grin_chain::Error::OutputNotFound) => {
                return Ok(false);
            }
            Err(error) => return Err(unavailable(error)),
        };
        let Some(newest_coinbase) = spent
            .iter()
            .filter(|(output, _)| output.is_coinbase())
            .map(|(_, pos)| pos.pos)
            .max()
        else {
            return Ok(true);
        };
        // The header index can point at a competing branch with different
        // outputs. Use the cutoff from the same validated body prefix.
        let Some(cutoff) = height.checked_sub(global::coinbase_maturity()) else {
            return Ok(false);
        };
        Ok(newest_coinbase <= self.body_header(cutoff)?.output_mmr_size)
    }

    fn current_unspent(
        &self,
        commitments: &[secp::pedersen::Commitment],
        history: &mut OutputHistory,
    ) -> Result<Vec<bool>> {
        let headers = self.chain.header_pmmr();
        let tree = self.chain.txhashset();
        let store = self.chain.store();
        let mut result = Vec::with_capacity(commitments.len());
        for batch in commitments.chunks(OUTPUT_LOOKUP_BATCH) {
            // The header lock also fences Grin's snapshot installation.
            let _headers = headers.read();
            let tree = tree.read();
            let head = self.checked_body_state(&tree)?;
            history.pin_current(&self.head);
            let outputs = tree.output_pmmr_at(&head);
            let proofs = tree.rangeproof_pmmr_at(&head);
            for commitment in batch {
                if let Some(&unspent) = history.current.get(&commitment.0) {
                    result.push(unspent);
                    continue;
                }
                #[cfg(test)]
                {
                    history.current_reads += 1;
                }
                let entry = store
                    .get_output_pos_height(commitment)
                    .map_err(unavailable)?;
                if let Some(entry) = entry {
                    let matches_index = entry.pos.checked_sub(1).is_some_and(|position| {
                        outputs
                            .get_data(position)
                            .is_some_and(|output| output.commitment() == *commitment)
                            && proofs.get_data(position).is_some()
                    });
                    if !matches_index {
                        return Err(Error::NativeUnavailable(
                            "current output index mismatch".into(),
                        ));
                    }
                }
                let unspent = entry.is_some();
                // Keep the existing entries useful to subsequent queries
                // even when a batch spans more points than we can retain.
                if history.current.len() < CURRENT_OUTPUT_POINTS {
                    history.current.insert(commitment.0, unspent);
                }
                result.push(unspent);
            }
        }
        self.check()?;
        Ok(result)
    }
    /// Grin has already validated the body if the same candidate was mined
    /// on the pinned body chain, possibly under a different proof of work.
    fn matches_canonical_candidate(&self, header: &BlockHeader, digest: Id) -> Result<bool> {
        if header.height == 0 || header.height > self.head.height {
            return Ok(false);
        }
        let canonical = self.body_header(header.height)?;
        let hash = canonical.hash();
        if canonical.kernel_root != header.kernel_root
            || !self.chain.block_exists(hash).map_err(unavailable)?
        {
            return Ok(false);
        }
        let accepted = self.chain.get_block(&hash).map_err(unavailable)?;
        // Grin's Output equality ignores its rangeproof. Compare the
        // canonical encoding of every input, output, kernel and header.
        let matches = CandidateChecks::digest(&accepted)? == Some(digest);
        self.check()?;
        Ok(matches)
    }

    pub fn candidate(&self, block: &Block) -> Result<()> {
        let digest = CandidateChecks::digest(block)?;
        let check = self.candidate_checks.as_deref().zip(digest);
        if check.is_some_and(|(checks, digest)| checks.contains(digest)) {
            self.candidate_parent(block)?;
            self.check()?;
            return Ok(());
        }
        let header = &block.header;
        let canonical = match digest {
            Some(digest) => self.matches_canonical_candidate(header, digest)?,
            None => false,
        };
        if !canonical {
            let parent = self.candidate_parent(block)?;
            let state = self.apply_candidate(block, &parent)?;
            state
                .roots
                .validate(header)
                .map_err(|_| Error::CandidateRejected("native roots"))?;
            if state.sizes
                != (
                    header.output_mmr_size,
                    header.output_mmr_size,
                    header.kernel_mmr_size,
                )
            {
                return Err(Error::CandidateRejected("native sizes"));
            }
        }
        if let Some((checks, digest)) = check {
            checks.insert(digest);
        }
        Ok(())
    }

    pub(crate) fn finish_template(&self, block: &mut Block) -> Result<Hash> {
        let parent = self.candidate_parent(block)?;
        let CandidateState {
            prev_root,
            roots,
            sizes: (outputs, rangeproofs, kernels),
        } = self.apply_candidate(block, &parent)?;
        if outputs != rangeproofs {
            return Err(Error::Invalid("native output and rangeproof sizes differ"));
        }
        let header = &mut block.header;
        header.output_mmr_size = outputs;
        header.kernel_mmr_size = kernels;
        header.prev_root = prev_root;
        header.output_root = roots.output_root(header);
        header.range_proof_root = roots.rproof_root;
        header.kernel_root = roots.kernel_root;
        if let Some(checks) = &self.candidate_checks {
            if let Some(digest) = CandidateChecks::digest(block)? {
                checks.insert(digest);
            }
        }
        Ok(roots.output_roots.bitmap_root)
    }

    pub(crate) fn preview_bitmap_root(
        &self,
        parent: &BlockHeader,
        inputs: &Inputs,
        sorted_outputs: &[Output],
        height: u64,
    ) -> Result<Hash> {
        let preview = Block {
            header: BlockHeader {
                height,
                prev_hash: parent.hash(),
                ..BlockHeader::default()
            },
            body: TransactionBody::init(inputs.clone(), sorted_outputs, &[], true)
                .map_err(|_| Error::Invalid("preview block order"))?,
        };
        let canonical = self.candidate_parent(&preview)?;
        Ok(self
            .apply_to_state(&preview, &canonical)?
            .roots
            .output_roots
            .bitmap_root)
    }

    fn candidate_parent(&self, block: &Block) -> Result<BlockHeader> {
        let anchor = Anchor {
            height: block
                .header
                .height
                .checked_sub(1)
                .ok_or(Error::CandidateRejected("candidate height"))?,
            hash: hash_bytes(block.header.prev_hash),
        };
        let parent = self.anchor(&anchor)?;
        self.history(&anchor)?;
        Ok(parent)
    }

    fn apply_candidate(&self, block: &Block, parent: &BlockHeader) -> Result<CandidateState> {
        block
            .validate(&parent.total_kernel_offset)
            .map_err(|_| Error::CandidateRejected("native body"))?;
        // The parent is on the pinned body chain. Its persisted sums are
        // keyed by block hash, so this check needs neither PMMR write lock.
        let sums = self
            .chain
            .get_block_sums(&parent.hash())
            .map_err(unavailable)?;
        let body: &dyn Committed = block;
        (sums, body)
            .verify_kernel_sums(block.header.overage(), block.header.total_kernel_offset())
            .map_err(|_| Error::Invalid("native kernel sums"))?;
        self.apply_to_state(block, parent)
    }

    fn apply_to_state(&self, block: &Block, parent: &BlockHeader) -> Result<CandidateState> {
        let hh = self.chain.header_pmmr();
        let th = self.chain.txhashset();
        let mut headers = hh.write();
        let mut tree = th.write();
        let rewind_body = self.checked_body_state(&tree)?.hash() != parent.hash();
        // The extension manages native state; only the inner result describes
        // candidate validation. Native setup/read errors must not become a
        // candidate rejection merely because they occurred after the rewind.
        let result = txhashset::extending_readonly(&mut headers, &mut tree, |ext, batch| {
            Ok((|| {
                // The header index can need fork replay even at the body tip.
                pipe::rewind_and_apply_header_fork(parent, ext.header_extension, batch, &|_| {
                    Ok(())
                })
                .map_err(unavailable)?;
                // The extension already has the checked body's PMMRs and
                // bitmap. Rewind only for a historical parent.
                if rewind_body {
                    ext.extension.rewind(parent, batch).map_err(unavailable)?;
                }
                let prev_root = ext.header_extension.root().map_err(unavailable)?;
                let view = ext.extension.utxo_view(ext.header_extension);
                view.verify_coinbase_maturity(&block.inputs(), block.header.height, batch)
                    .map_err(candidate_context_error)?;
                // Grin checks output uniqueness and resolves inputs in
                // apply_block. The body check above already enforced cut-through.
                ext.extension
                    .apply_block(block, ext.header_extension, batch)
                    .map_err(candidate_context_error)?;
                Ok(CandidateState {
                    prev_root,
                    roots: ext
                        .extension
                        .roots()
                        .map_err(|_| Error::Invalid("native roots"))?,
                    sizes: ext.extension.sizes(),
                })
            })())
        })
        .map_err(unavailable)?;
        self.check()?;
        result
    }
}
// Grin's generic errors also cover damaged indices and native I/O. Restrict
// rejection to the explicit consensus failures of candidate application.
fn candidate_context_error(error: grin_chain::Error) -> Error {
    match error {
        grin_chain::Error::AlreadySpent(_)
        | grin_chain::Error::DuplicateCommitment(_)
        | grin_chain::Error::ImmatureCoinbase
        | grin_chain::Error::NRDRelativeHeight => Error::CandidateRejected("native context"),
        grin_chain::Error::StoreErr(error, _) => Error::NativeUnavailable(error.to_string()),
        _ => Error::Invalid("native context"),
    }
}

fn native_difficulty(
    height: u64,
    history: impl Iterator<Item = consensus::HeaderDifficultyInfo>,
) -> Result<consensus::HeaderDifficultyInfo> {
    let wtema = consensus::header_version(height) >= grin_core::core::HeaderVersion(5);
    let needed = if wtema {
        2
    } else {
        height.min(consensus::DMA_WINDOW + 1) as usize
    };
    let samples: Vec<_> = history.take(needed).collect();
    // Grin's iterator also ends on failed reads. DMA may pad only at
    // genesis, and WTEMA requires two headers before it can calculate.
    if samples.is_empty() || samples.len() != needed {
        return Err(Error::NativeUnavailable(
            "incomplete Grin difficulty history".into(),
        ));
    }
    Ok(consensus::next_difficulty(height, samples))
}

fn unavailable(e: impl std::fmt::Display) -> Error {
    Error::NativeUnavailable(e.to_string())
}
fn leaves(size: u64) -> Result<u64> {
    let n = n_leaves(size);
    let canonical = 2u128 * n as u128 - n.count_ones() as u128;
    if canonical != size as u128 {
        return Err(Error::Invalid("noncanonical PMMR size"));
    }
    Ok(n)
}

pub(crate) fn appended_counts(header: &BlockHeader, parent: &BlockHeader) -> Result<(u64, u64)> {
    let outputs = leaves(header.output_mmr_size)
        .map_err(candidate_data_error)?
        .checked_sub(leaves(parent.output_mmr_size)?)
        .ok_or(Error::CandidateRejected("output MMR regression"))?;
    let kernels = leaves(header.kernel_mmr_size)
        .map_err(candidate_data_error)?
        .checked_sub(leaves(parent.kernel_mmr_size)?)
        .ok_or(Error::CandidateRejected("kernel MMR regression"))?;
    if outputs == 0
        || kernels < 1 + BINDING_KERNEL_COUNT
        || TransactionBody::weight_by_iok(0, outputs, kernels) > global::max_block_weight()
    {
        return Err(Error::CandidateRejected("native count weight"));
    }
    Ok((outputs, kernels))
}

#[derive(Debug, Clone)]
pub struct Work {
    pub(crate) id: Id,
    pub(crate) job: Job,
    pub(crate) header: BlockHeader,
    pub(crate) native_target: u64,
    pub(crate) binding_job: Id,
    pub(crate) bind_nonce: u32,
}

impl Core {
    pub(crate) fn job_and_header(&self) -> Result<(Job, BlockHeader)> {
        Ok((decode(&self.job.0)?, parse(&self.header.0)?))
    }
}

pub(crate) fn check_work_proof_shape(header: &BlockHeader, profile: &Profile) -> Result<()> {
    if header.pow.edge_bits() != profile.edge_bits
        || header.pow.proof.proof_size() != usize::from(profile.proof_size)
    {
        return Err(Error::CandidateRejected("proof profile"));
    }
    Ok(())
}

#[derive(Debug)]
pub(crate) struct VerifiedCores {
    head: Anchor,
    profile: Profile,
    checked_at: i64,
    cores: BTreeMap<Id, (Arc<[u8]>, Arc<Work>)>,
}
impl VerifiedCores {
    pub(crate) fn new(view: &View<'_>) -> Self {
        Self {
            head: view.head.clone(),
            profile: view.profile.clone(),
            checked_at: view.now,
            cores: BTreeMap::new(),
        }
    }
    fn matches(&self, view: &View<'_>) -> bool {
        self.profile == view.profile && self.head == view.head && view.now >= self.checked_at
    }
    pub(crate) fn ids(&self) -> impl Iterator<Item = Id> + '_ {
        self.cores.keys().copied()
    }
    pub(crate) fn rebase(&mut self, view: &View<'_>) -> Result<()> {
        if self.profile != view.profile || view.now < self.checked_at {
            return Err(Error::View);
        }
        if self.head != view.head {
            // Core checks depend on the canonical prefix through each job's
            // anchor. An extension preserves that entire prefix.
            if !view.extends(&self.head)? {
                return Err(Error::View);
            }
        }
        view.check()?;
        self.head = view.head.clone();
        Ok(())
    }
    pub(crate) fn check(&mut self, id: Id, bytes: Arc<[u8]>, view: &View<'_>) -> Result<()> {
        if !self.matches(view) {
            return Err(Error::View);
        }
        let work = Work::verify_keyed(decode(&bytes).map_err(candidate_data_error)?, id, view)?;
        self.cores.insert(id, (bytes, Arc::new(work)));
        Ok(())
    }
}

#[derive(Clone, Copy)]
pub(crate) struct RetargetEvidence {
    pub primaries: usize,
    pub uncle_frames: usize,
}

pub(crate) type AuthenticatedHistory = (Vec<(u64, u128)>, Option<u64>, RetargetEvidence);

pub(crate) fn authenticated_history<F>(
    view: &View<'_>,
    parent: &Parent,
    anchor_height: u64,
    mut load: F,
) -> Result<AuthenticatedHistory>
where
    F: FnMut(Id, Option<&Work>) -> Result<Arc<Work>>,
{
    let mut cursor = match parent {
        Parent::Root(anchor) => {
            view.anchor(anchor)?;
            None
        }
        Parent::Receipt(id) => Some(*id),
    };
    let depth = usize::from(view.profile.uncle_depth);
    let mut remaining = view.profile.retarget_receipts;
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
            if gap >= profile::IDLE_RETARGET_BLOCKS {
                let seed = if index == 0 {
                    let halvings = (gap / profile::IDLE_RETARGET_BLOCKS).min(u64::from(u64::BITS));
                    work.job.difficulty.checked_shr(halvings as u32).unwrap_or(0)
                } else {
                    spine[index - 1].job.difficulty
                };
                restart = Some((newer_height, seed));
            } else if remaining > 0 {
                let uncles = work.job.uncles.0.len();
                if uncles > usize::from(view.profile.max_uncles) {
                    return Err(Error::CandidateRejected("too many uncles"));
                }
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
            Parent::Root(_) => None,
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
impl Work {
    pub fn id(&self) -> Id {
        self.id
    }
    pub fn job(&self) -> &Job {
        &self.job
    }
    pub(crate) fn meets_native_target(&self) -> bool {
        self.header.pow.to_difficulty(self.header.height).to_num() >= self.native_target
    }
    #[cfg(test)]
    pub fn verify(bytes: &[u8], view: &View<'_>) -> Result<Self> {
        let core: Core = decode(bytes).map_err(candidate_data_error)?;
        let work_id = core.work_id();
        Self::verify_core(core, work_id, view)
    }

    fn verify_keyed(core: Core, expected: Id, view: &View<'_>) -> Result<Self> {
        if core.work_id() != expected {
            return Err(Error::Invalid("core WorkID"));
        }
        Self::verify_core(core, expected, view)
    }

    fn verify_core(core: Core, work_id: Id, view: &View<'_>) -> Result<Self> {
        let (job, header) = core.job_and_header().map_err(candidate_data_error)?;
        if job.pool_id != view.profile.pool_id {
            return Err(Error::CandidateRejected("pool identity mismatch"));
        }
        if job.timestamp < 0 {
            return Err(Error::CandidateRejected("timestamp"));
        }
        check_work_proof_shape(&header, &view.profile)?;
        if job.difficulty < consensus::graph_weight(header.height, view.profile.edge_bits) {
            return Err(Error::CandidateRejected("assigned graph weight"));
        }
        if header.pow.to_difficulty(header.height).to_num() < job.difficulty {
            return Err(Error::CandidateRejected("proof difficulty"));
        }
        let account = public_key(job.account).map_err(candidate_data_error)?;
        if !signature_valid(core.signature, id(&job)?, &account) {
            return Err(Error::CandidateRejected("job signature"));
        }
        if job.finder_value == 0 {
            return Err(Error::CandidateRejected("finder zero"));
        }
        let anchor = view.work_anchor(&job.anchor)?;
        let parent = &anchor.header;
        let target = &anchor.target;
        let native_target = target.difficulty.to_num();
        if header.prev_hash != parent.hash()
            || header.height
                != parent
                    .height
                    .checked_add(1)
                    .ok_or(Error::Invalid("height overflow"))?
        {
            return Err(Error::CandidateRejected("candidate anchor"));
        }
        if !consensus::valid_header_version(header.height, header.version) {
            return Err(Error::CandidateRejected("header version"));
        }
        let total = parent
            .pow
            .total_difficulty
            .to_num()
            .checked_add(native_target)
            .ok_or(Error::Invalid("total difficulty overflow"))?;
        if header.pow.total_difficulty.to_num() != total
            || header.pow.secondary_scaling != target.secondary_scaling
        {
            return Err(Error::CandidateRejected("native target/scaling"));
        }
        if header.timestamp.timestamp() != job.timestamp || header.timestamp <= parent.timestamp {
            return Err(Error::CandidateRejected("timestamp"));
        }
        if job.timestamp
            > view
                .now
                .checked_add(i64::from(view.profile.future_seconds))
                .ok_or(Error::Invalid("clock overflow"))?
        {
            return Err(Error::Future);
        }
        if job.uncles.0.windows(2).any(|pair| pair[0] >= pair[1]) {
            return Err(Error::CandidateRejected("uncle ordering"));
        }
        if let Parent::Root(a) = &job.parent {
            if a != &job.anchor || !job.uncles.0.is_empty() {
                return Err(Error::CandidateRejected("root parent"));
            }
        }
        let binding_job = verify_header_binding(
            &header,
            parent,
            &core.job.0,
            &job,
            &core.signature,
            core.bind_nonce,
            &core.binding_path.0,
        )?;
        pow::verify_size(&header).map_err(|_| Error::CandidateRejected("native cycle"))?;
        if header.prev_root != anchor.root(view)? {
            return Err(Error::CandidateRejected("header PMMR root"));
        }
        let work = Self {
            id: work_id,
            job,
            header,
            native_target,
            binding_job,
            bind_nonce: core.bind_nonce,
        };
        view.check()?;
        Ok(work)
    }
}
// Use only at candidate-owned byte decoding boundaries, never around a
// source read, database call, or native state extension.
pub(crate) fn candidate_data_error(error: Error) -> Error {
    match error {
        Error::Invalid(reason) => Error::CandidateRejected(reason),
        error => error,
    }
}
pub fn reward(c: &Coupon) -> Result<(Output, TxKernel)> {
    reward_bytes(&c.reward.output.0, &c.reward.kernel.0)
}

pub(crate) fn reward_bytes(output: &[u8], kernel: &[u8]) -> Result<(Output, TxKernel)> {
    let output: Output = parse(output)?;
    let kernel: TxKernel = parse(kernel)?;
    commitment(output.commitment().0)?;
    commitment(kernel.excess.0)?;
    Ok((output, kernel))
}

pub(crate) fn cumulative_offset(
    parent: &BlindingFactor,
    tx_offset: &[u8; 32],
) -> Result<Option<BlindingFactor>> {
    if tx_offset == &[0; 32] {
        return Ok(Some(parent.clone()));
    }
    let tx = public_scalar(tx_offset).ok_or(Error::Invalid("transaction offset scalar"))?;
    if parent.is_zero() {
        return Ok(Some(BlindingFactor::from_slice(tx_offset)));
    }
    let parent = parent
        .secret_key(&PUBLIC_SECP)
        .map_err(|_| Error::Invalid("parent offset scalar"))?;
    // With two validated scalars the only invalid sum is zero.
    Ok(PUBLIC_SECP
        .blind_sum(vec![parent, tx], vec![])
        .ok()
        .map(BlindingFactor::from_secret_key))
}

const MIN_KERNEL_HASH_FIRST_BYTE: u8 = 0x01;
pub(crate) const MAX_KERNEL_FLOOR_ATTEMPTS: u32 = 256;

pub(crate) fn kernel_passes_floor(kernel: &TxKernel) -> bool {
    kernel.hash().as_bytes()[0] >= MIN_KERNEL_HASH_FIRST_BYTE
}

pub(crate) struct KernelSigner {
    secret: secp::key::SecretKey,
    public: secp::key::PublicKey,
    message: secp::Message,
    excess: Commitment,
    features: KernelFeatures,
}

impl KernelSigner {
    pub(crate) fn new(
        secp: &secp::Secp256k1,
        secret: secp::key::SecretKey,
        features: KernelFeatures,
    ) -> Result<Self> {
        let excess = secp
            .commit(0, secret.clone())
            .map_err(|_| Error::Invalid("kernel excess"))?;
        let public = excess
            .to_pubkey(secp)
            .map_err(|_| Error::Invalid("kernel public"))?;
        let message = features
            .kernel_sig_msg()
            .map_err(|_| Error::Invalid("kernel message"))?;
        Ok(Self {
            secret,
            public,
            message,
            excess,
            features,
        })
    }

    pub(crate) fn sign(
        &self,
        secp: &secp::Secp256k1,
        nonce: Option<&secp::key::SecretKey>,
    ) -> Result<TxKernel> {
        let excess_sig = grin_core::libtx::aggsig::sign_single(
            secp,
            &self.message,
            &self.secret,
            nonce,
            Some(&self.public),
        )
        .map_err(|_| Error::Invalid("kernel signing"))?;
        Ok(TxKernel {
            features: self.features,
            excess: self.excess,
            excess_sig,
        })
    }
}

pub(crate) struct Binding {
    pub(crate) job: Id,
    positive: KernelSigner,
}

pub(crate) fn binding_job(job_bytes: &[u8], signature: &Sig) -> Id {
    hash("BINDING_JOB", &[job_bytes, signature].concat())
}

impl Binding {
    pub(crate) fn new(job_bytes: &[u8], signature: &Sig) -> Result<Self> {
        Self::from_job(binding_job(job_bytes, signature))
    }

    pub(crate) fn from_job(job: Id) -> Result<Self> {
        let secret = scalar(hash("BINDING_SCALAR", &job))?;
        let secret = public_scalar(&secret).ok_or(Error::Invalid("binding scalar"))?;
        let positive = KernelSigner::new(&PUBLIC_SECP, secret, KernelFeatures::Coinbase)?;
        Ok(Self { job, positive })
    }

    pub(crate) fn positive(&self, bind_nonce: u32) -> Result<TxKernel> {
        self.sign(&self.positive, "BINDING_POS_NONCE", bind_nonce)
    }

    pub(crate) fn negative(&self) -> Result<TxKernel> {
        let mut secret = self.positive.secret.clone();
        secret
            .neg_assign(&PUBLIC_SECP)
            .map_err(|_| Error::Invalid("binding negation"))?;
        let negative = KernelSigner::new(&PUBLIC_SECP, secret, KernelFeatures::Coinbase)?;
        for attempt in 0..MAX_KERNEL_FLOOR_ATTEMPTS {
            let kernel = self.sign(&negative, "BINDING_NEG_NONCE", attempt)?;
            if kernel_passes_floor(&kernel) {
                return Ok(kernel);
            }
        }
        Err(Error::Invalid("binding negative nonce bound"))
    }

    fn sign(&self, signer: &KernelSigner, domain: &str, attempt: u32) -> Result<TxKernel> {
        let mut payload = [0u8; 36];
        payload[..32].copy_from_slice(&self.job);
        payload[32..].copy_from_slice(&attempt.to_be_bytes());
        let nonce = scalar(hash(domain, &payload))?;
        let nonce = public_scalar(&nonce).ok_or(Error::Invalid("binding nonce"))?;
        signer.sign(&PUBLIC_SECP, Some(&nonce))
    }
}

pub(crate) fn verify_header_binding(
    header: &BlockHeader,
    parent: &BlockHeader,
    job_bytes: &[u8],
    job: &Job,
    signature: &Sig,
    bind_nonce: u32,
    binding_path: &[Id],
) -> Result<Id> {
    appended_counts(header, parent)?;
    let offset = cumulative_offset(&parent.total_kernel_offset, &job.tx_offset)
        .map_err(candidate_data_error)?
        .ok_or(Error::CandidateRejected("cumulative offset"))?;
    if header.total_kernel_offset != offset {
        return Err(Error::CandidateRejected("cumulative offset"));
    }

    let first_pos = insertion_to_pmmr_index(parent.kernel_mmr_count());
    let child_size = header.kernel_mmr_size;
    if first_pos >= child_size || binding_path.len() > MAX_BINDING_PATH {
        return Err(Error::CandidateRejected("binding proof length"));
    }
    let branch = family_branch(first_pos, child_size);
    let peak_pos = branch.last().map_or(first_pos, |(parent, _)| *parent);
    let peaks = peaks(child_size);
    let index = peaks
        .binary_search(&peak_pos)
        .map_err(|_| Error::CandidateRejected("binding proof peak"))?;
    let expected_len = branch.len() + index + usize::from(index + 1 < peaks.len());
    if binding_path.len() != expected_len {
        return Err(Error::CandidateRejected("binding proof length"));
    }

    let binding = Binding::new(job_bytes, signature).map_err(candidate_data_error)?;
    let expected_e1 = binding.positive(bind_nonce).map_err(candidate_data_error)?;
    let proof = MerkleProof {
        mmr_size: child_size,
        path: binding_path
            .iter()
            .map(|hash| Hash::from_vec(hash))
            .collect(),
    };
    proof
        .verify(header.kernel_root, &expected_e1, first_pos)
        .map_err(|_| Error::CandidateRejected("binding proof root"))?;
    Ok(binding.job)
}

pub(crate) fn add_pool_rewards(
    mut body: TransactionBody,
    binding: [TxKernel; 2],
    finder: (Output, TxKernel),
    coupons: Vec<(Output, TxKernel)>,
) -> Result<TransactionBody> {
    let added = 1 + coupons.len();
    let added_kernels = added + binding.len();
    let outputs = body.outputs.len() + added;
    let kernels = body.kernels.len() + added_kernels;
    let rewards = std::iter::once(finder).chain(coupons);
    let existing = body.outputs.len().max(body.kernels.len());
    // Sparse additions need only a few binary searches. For dense payouts,
    // hash each entry once for sorting and move the large outputs in place.
    if added_kernels * ((existing + added_kernels).ilog2() as usize) < existing {
        body = binding.into_iter().fold(body, TransactionBody::with_kernel);
        body = rewards.fold(body, |body, (output, kernel)| {
            body.with_output(output).with_kernel(kernel)
        });
    } else {
        body.outputs.reserve(added);
        body.kernels.reserve(added_kernels);
        body.kernels.extend(binding);
        for (output, kernel) in rewards {
            body.outputs.push(output);
            body.kernels.push(kernel);
        }
        body.outputs
            .sort_by_cached_key(|output| output.identifier.hash());
        body.outputs.dedup_by_key(|output| output.identifier.hash());
        body.kernels.sort_by_cached_key(|kernel| kernel.hash());
        body.kernels.dedup_by_key(|kernel| kernel.hash());
    }
    // Grin's insertion helpers collapse equal entries. The signed job
    // commits to every entry, so assembly must fail if one disappeared.
    if body.outputs.len() != outputs || body.kernels.len() != kernels {
        return Err(Error::CandidateRejected("pool reward collision"));
    }
    Ok(body)
}

#[cfg(test)]
#[path = "candidate_tests.rs"]
pub(crate) mod candidate_tests;
