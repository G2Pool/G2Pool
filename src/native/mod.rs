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
    types::{CommitPos, OutputRoots, TxHashSetRoots},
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
    sync::{Arc, LazyLock, Mutex},
};

pub(crate) const OUTPUT_LOOKUP_BATCH: usize = 256;

// Only relative heights requiring an ancestor lookup are collected.
type NrdLookback = (Commitment, u64);

pub(crate) fn nrd_lookbacks<'a>(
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
    Ok(PUBLIC_SECP.verify_commit_sum(vec![output.commitment()], vec![kernel.excess, amount]))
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

const OUTPUT_HISTORY_CHANGES: usize = 240_000;

struct OutputDelta {
    hash: Hash,
    parent: Hash,
    // Each change records membership just before this block applied.
    changes: Box<[(Point, bool)]>,
}

impl OutputDelta {
    fn rewind(&self, presence: &mut HashMap<Point, bool>) {
        for (commitment, previous) in &*self.changes {
            if let Some(unspent) = presence.get_mut(commitment) {
                *unspent = *previous;
            }
        }
    }
}

#[derive(Default)]
pub(crate) struct OutputDeltas {
    blocks: BTreeMap<u64, Arc<OutputDelta>>,
    changes: usize,
}

impl OutputDeltas {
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
        // Preserve the spend (true) when undoing both changes to a commitment.
        changes.sort_unstable_by_key(|change| std::cmp::Reverse(*change));
        changes.dedup_by_key(|(commitment, _)| *commitment);
        let delta = Arc::new(OutputDelta {
            hash,
            parent: block.header.prev_hash,
            changes: changes.into_boxed_slice(),
        });
        // Prefer recent deltas. A deeper walk can stream older blocks
        // without evicting the suffix that the next query will repeat.
        if delta.changes.len() <= OUTPUT_HISTORY_CHANGES {
            if let Some(previous) = self.blocks.remove(&height) {
                self.changes -= previous.changes.len();
            }
            while self.changes + delta.changes.len() > OUTPUT_HISTORY_CHANGES
                || self.blocks.len() >= consensus::WEEK_HEIGHT as usize
            {
                let (&oldest, _) = self
                    .blocks
                    .first_key_value()
                    .expect("nonempty output history");
                if oldest > height {
                    return Ok(delta);
                }
                let (_, previous) = self.blocks.pop_first().expect("nonempty output history");
                self.changes -= previous.changes.len();
            }
            self.changes += delta.changes.len();
            self.blocks.insert(height, delta.clone());
        }
        Ok(delta)
    }
}

struct WorkAnchor {
    anchor: Anchor,
    header: BlockHeader,
    target: consensus::HeaderDifficultyInfo,
    root: Option<Hash>,
}
impl WorkAnchor {
    fn root(&mut self, view: &View<'_>) -> Result<Hash> {
        if let Some(root) = self.root {
            return Ok(root);
        }
        let root = view.header_root(&self.header)?;
        self.root = Some(root);
        Ok(root)
    }
}

pub struct View<'a> {
    pub chain: &'a Chain,
    pub profile: Profile,
    pub head: Anchor,
    pub now: i64,
    work_anchor: Mutex<Option<WorkAnchor>>,
    output_deltas: Arc<Mutex<OutputDeltas>>,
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
            output_deltas: Arc::default(),
        })
    }
    pub(crate) fn with_output_deltas(mut self, deltas: Arc<Mutex<OutputDeltas>>) -> Self {
        self.output_deltas = deltas;
        self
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
    fn work_anchor<T>(
        &self,
        anchor: &Anchor,
        use_anchor: impl FnOnce(&mut WorkAnchor) -> Result<T>,
    ) -> Result<T> {
        // Lineage batches commonly verify several cores on the same native
        // anchor. One entry avoids repeated Grin reads with fixed memory.
        let mut cached = self
            .work_anchor
            .lock()
            .unwrap_or_else(|error| error.into_inner());
        if let Some(context) = &mut *cached {
            if context.anchor == *anchor {
                self.check_anchor_view()?;
                return use_anchor(context);
            }
        }
        let header = self.anchor(anchor)?;
        let context = cached.insert(WorkAnchor {
            anchor: anchor.clone(),
            target: self.target_after(&header)?,
            header,
            root: None,
        });
        use_anchor(context)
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
        self.work_anchor(a, |context| Ok(context.target.clone()))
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
    pub fn unspent_many(
        &self,
        a: &Anchor,
        commitments: &[secp::pedersen::Commitment],
    ) -> Result<Vec<bool>> {
        self.unspent_groups(&[(a, commitments)])
    }
    /// Return membership in request order, walking the pinned body chain once.
    pub(crate) fn unspent_groups(
        &self,
        groups: &[(&Anchor, &[secp::pedersen::Commitment])],
    ) -> Result<Vec<bool>> {
        use std::cmp::Reverse;

        if groups.is_empty() {
            return Ok(Vec::new());
        }
        if let [(anchor, commitments)] = groups {
            if **anchor == self.head {
                return self.current_unspent(commitments);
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
            .zip(self.current_unspent(&commitments)?)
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
                let delta = self
                    .output_deltas
                    .lock()
                    .unwrap_or_else(|error| error.into_inner())
                    .delta(self.chain, height, hash)?;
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
        let headers = self.chain.header_pmmr();
        let tree = self.chain.txhashset();
        let spent = {
            let headers = headers.read();
            let tree = tree.read();
            self.checked_body_state(&tree)?;
            txhashset::utxo_view(&headers, &tree, |view, batch| view.validate_tx(tx, batch))
        };
        self.check()?;
        let spent = match spent {
            Ok(outputs) => outputs,
            Err(
                grin_chain::Error::AlreadySpent(_)
                | grin_chain::Error::OutputNotFound
                | grin_chain::Error::DuplicateCommitment(_),
            ) => {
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

    fn current_unspent(&self, commitments: &[secp::pedersen::Commitment]) -> Result<Vec<bool>> {
        let headers = self.chain.header_pmmr();
        let tree = self.chain.txhashset();
        let store = self.chain.store();
        let mut result = Vec::with_capacity(commitments.len());
        for batch in commitments.chunks(OUTPUT_LOOKUP_BATCH) {
            // The header lock also fences Grin's snapshot installation.
            let _headers = headers.read();
            let tree = tree.read();
            let head = self.checked_body_state(&tree)?;
            let outputs = tree.output_pmmr_at(&head);
            let proofs = tree.rangeproof_pmmr_at(&head);
            for commitment in batch {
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
                result.push(entry.is_some());
            }
        }
        self.check()?;
        Ok(result)
    }
    pub fn candidate(&self, block: &Block) -> Result<()> {
        let parent = self.candidate_parent(block)?;
        self.validate_candidate_body(block, &parent)?;
        let state = self.apply_to_state(block, &parent)?;
        let header = &block.header;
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
        Ok(())
    }

    pub(crate) fn preview_outputs(
        &self,
        parent: &BlockHeader,
        inputs: &Inputs,
        sorted_outputs: &[Output],
        height: u64,
    ) -> Result<(Hash, OutputRoots, Hash, u64)> {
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
        let CandidateState {
            prev_root,
            roots,
            sizes: (outputs, rangeproofs, _),
        } = self.apply_to_state(&preview, &canonical)?;
        if outputs != rangeproofs {
            return Err(Error::Invalid("native output and rangeproof sizes differ"));
        }
        Ok((prev_root, roots.output_roots, roots.rproof_root, outputs))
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

    pub(crate) fn validate_candidate_body(
        &self,
        block: &Block,
        parent: &BlockHeader,
    ) -> Result<()> {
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
        Ok(())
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
                pipe::rewind_and_apply_header_fork(
                    parent,
                    ext.header_extension,
                    batch,
                    &|_| Ok(()),
                )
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
                // apply_block. The completed block also undergoes cut-through checks.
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

pub(crate) struct IntrinsicWork {
    core: Core,
    work_id: Id,
    header: BlockHeader,
    job_id: Id,
}

pub(crate) fn check_work_proof_shape(header: &BlockHeader, profile: &Profile) -> Result<()> {
    if header.pow.edge_bits() != profile.edge_bits()
        || header.pow.proof.proof_size() != usize::from(profile.proof_size())
    {
        return Err(Error::CandidateRejected("proof profile"));
    }
    Ok(())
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
    pub(crate) fn verify_keyed(bytes: &[u8], expected: Id, view: &View<'_>) -> Result<Self> {
        Self::verify_core(Self::decode_keyed(bytes, expected)?, expected, view)
    }

    pub(crate) fn check_intrinsic(
        bytes: &[u8],
        expected: Id,
        profile: &Profile,
    ) -> Result<IntrinsicWork> {
        IntrinsicWork::check(Self::decode_keyed(bytes, expected)?, expected, profile)
    }

    fn decode_keyed(bytes: &[u8], expected: Id) -> Result<Core> {
        // Check routing before decoding the inline candidate job.
        if Core::encoded_work_id(bytes).map_err(candidate_data_error)? != expected {
            return Err(Error::Invalid("core WorkID"));
        }
        decode(bytes).map_err(candidate_data_error)
    }

    fn verify_core(core: Core, work_id: Id, view: &View<'_>) -> Result<Self> {
        IntrinsicWork::check(core, work_id, &view.profile)?.verify(view)
    }
}

impl IntrinsicWork {
    fn check(core: Core, work_id: Id, profile: &Profile) -> Result<Self> {
        let job = &core.job;
        let header: BlockHeader = parse(&core.header.0).map_err(candidate_data_error)?;
        if job.pool_id != profile.pool_id {
            return Err(Error::CandidateRejected("pool identity mismatch"));
        }
        if job.timestamp < 0 {
            return Err(Error::CandidateRejected("timestamp"));
        }
        check_work_proof_shape(&header, profile)?;
        if job.difficulty < consensus::graph_weight(header.height, profile.edge_bits()) {
            return Err(Error::CandidateRejected("assigned graph weight"));
        }
        if header.pow.to_difficulty(header.height).to_num() < job.difficulty {
            return Err(Error::CandidateRejected("proof difficulty"));
        }
        pow::verify_size(&header).map_err(|_| Error::CandidateRejected("native cycle"))?;
        let account = public_key(job.account).map_err(candidate_data_error)?;
        let job_id = id(job).map_err(candidate_data_error)?;
        if !signature_valid(core.signature, job_id, &account) {
            return Err(Error::CandidateRejected("job signature"));
        }
        if job.uncles.0.windows(2).any(|pair| pair[0] >= pair[1]) {
            return Err(Error::CandidateRejected("uncle ordering"));
        }
        if job.parent == Parent::Root && !job.uncles.0.is_empty() {
            return Err(Error::CandidateRejected("root parent"));
        }
        Ok(Self {
            core,
            work_id,
            header,
            job_id,
        })
    }

    pub(crate) fn verify(self, view: &View<'_>) -> Result<Work> {
        let Self {
            core,
            work_id,
            header,
            job_id,
        } = self;
        let job = core.job;
        let (parent, target) = view.work_anchor(&job.anchor, |context| {
            Ok((context.header.clone(), context.target.clone()))
        })?;
        let parent = &parent;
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
                .checked_add(i64::from(view.profile.future_seconds()))
                .ok_or(Error::Invalid("clock overflow"))?
        {
            return Err(Error::Future);
        }
        let binding_job = verify_header_binding(
            &header,
            parent,
            job_id,
            &core.signature,
            core.bind_nonce,
            &core.binding_path.0,
        )?;
        if header.prev_root != view.work_anchor(&job.anchor, |context| context.root(view))? {
            return Err(Error::CandidateRejected("header PMMR root"));
        }
        let work = Work {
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
    commitment_key(output.commitment())?;
    commitment_key(kernel.excess)?;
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

pub(crate) fn binding_job(job_id: Id, signature: &Sig) -> Id {
    let mut preimage = [0; 96];
    preimage[..32].copy_from_slice(&job_id);
    preimage[32..].copy_from_slice(signature);
    hash("BINDING_JOB", &preimage)
}

impl Binding {
    pub(crate) fn new(job_id: Id, signature: &Sig) -> Result<Self> {
        Self::from_job(binding_job(job_id, signature))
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
    job_id: Id,
    signature: &Sig,
    bind_nonce: u32,
    binding_path: &[Id],
) -> Result<Id> {
    appended_counts(header, parent)?;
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

    let binding = Binding::new(job_id, signature).map_err(candidate_data_error)?;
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
    body.outputs.reserve(added);
    body.kernels.reserve(added_kernels);
    body.kernels.extend(binding);
    for (output, kernel) in std::iter::once(finder).chain(coupons) {
        body.outputs.push(output);
        body.kernels.push(kernel);
    }
    body.outputs
        .sort_by_cached_key(|output| output.identifier.hash());
    body.kernels.sort_by_cached_key(|kernel| kernel.hash());
    if body.outputs.windows(2).any(|pair| pair[0] == pair[1])
        || body.kernels.windows(2).any(|pair| pair[0] == pair[1])
    {
        return Err(Error::CandidateRejected("pool reward collision"));
    }
    Ok(body)
}

#[cfg(test)]
#[path = "candidate_tests.rs"]
pub(crate) mod candidate_tests;
