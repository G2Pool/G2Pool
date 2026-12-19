use crate::{Error, Result};
use grin_core::core::{KernelFeatures, Transaction};
pub type Id = [u8; 32];
pub type Point = [u8; 33];
pub type Sig = [u8; 64];

pub struct Reader<'a> {
    bytes: &'a [u8],
    offset: usize,
}
impl<'a> Reader<'a> {
    pub fn take(&mut self, count: usize) -> Result<&'a [u8]> {
        let end = self
            .offset
            .checked_add(count)
            .ok_or(Error::Invalid("length overflow"))?;
        let bytes = self
            .bytes
            .get(self.offset..end)
            .ok_or(Error::Invalid("truncation"))?;
        self.offset = end;
        Ok(bytes)
    }
}
pub trait Field: Sized {
    fn read(r: &mut Reader<'_>) -> Result<Self>;
    fn write(&self, out: &mut Vec<u8>) -> Result<()>;
}
macro_rules! integer {
    ($($t:ty),*) => {$ (impl Field for $t {
        fn read(r: &mut Reader<'_>) -> Result<Self> {
            Ok(<$t>::from_be_bytes(r.take(std::mem::size_of::<$t>())?.try_into().unwrap()))
        }
        fn write(&self, out: &mut Vec<u8>) -> Result<()> { out.extend(self.to_be_bytes()); Ok(()) }
    })*};
}
integer!(u8, u16, u32, u64, i64);
impl<const N: usize> Field for [u8; N] {
    fn read(r: &mut Reader<'_>) -> Result<Self> {
        Ok(r.take(N)?.try_into().unwrap())
    }
    fn write(&self, out: &mut Vec<u8>) -> Result<()> {
        out.extend(self);
        Ok(())
    }
}
impl<const N: usize> Field for [Id; N] {
    fn read(r: &mut Reader<'_>) -> Result<Self> {
        let (ids, _) = r.take(N * std::mem::size_of::<Id>())?.as_chunks::<32>();
        Ok(ids.try_into().expect("fixed ID array length"))
    }
    fn write(&self, out: &mut Vec<u8>) -> Result<()> {
        out.extend_from_slice(self.as_flattened());
        Ok(())
    }
}
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Blob<const M: usize>(pub Vec<u8>);
impl<const M: usize> Blob<M> {
    fn read_bytes<'a>(r: &mut Reader<'a>) -> Result<&'a [u8]> {
        let count = u32::read(r)? as usize;
        if count > M {
            return Err(Error::Invalid("blob ceiling"));
        }
        r.take(count)
    }
}
impl<const M: usize> Field for Blob<M> {
    fn read(r: &mut Reader<'_>) -> Result<Self> {
        Ok(Self(Self::read_bytes(r)?.to_vec()))
    }
    fn write(&self, out: &mut Vec<u8>) -> Result<()> {
        if self.0.len() > M {
            return Err(Error::Invalid("blob ceiling"));
        }
        (self.0.len() as u32).write(out)?;
        out.extend(&self.0);
        Ok(())
    }
}
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct List<T, const M: usize>(pub Vec<T>);
impl<T, const M: usize> List<T, M> {
    fn read_count(r: &mut Reader<'_>) -> Result<usize> {
        let count = u16::read(r)? as usize;
        if count > M {
            return Err(Error::Invalid("list ceiling"));
        }
        Ok(count)
    }
}
impl<T: Field, const M: usize> Field for List<T, M> {
    fn read(r: &mut Reader<'_>) -> Result<Self> {
        let count = Self::read_count(r)?;
        let mut items = Vec::with_capacity(count);
        for _ in 0..count {
            items.push(T::read(r)?);
        }
        Ok(Self(items))
    }
    fn write(&self, out: &mut Vec<u8>) -> Result<()> {
        if self.0.len() > M {
            return Err(Error::Invalid("list ceiling"));
        }
        (self.0.len() as u16).write(out)?;
        for item in &self.0 {
            item.write(out)?;
        }
        Ok(())
    }
}
macro_rules! record {
    ($name:ident { $($field:ident: $t:ty),* $(,)? }) => {
        #[derive(Debug, Clone, PartialEq, Eq)]
        pub struct $name { $(pub $field: $t),* }
        impl Field for $name {
            fn read(r: &mut Reader<'_>) -> Result<Self> { Ok(Self { $($field: <$t>::read(r)?),* }) }
            fn write(&self, out: &mut Vec<u8>) -> Result<()> { $(self.$field.write(out)?;)* Ok(()) }
        }
    }
}
record!(Anchor {
    height: u64,
    hash: Id
});
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Parent {
    Root,
    Receipt(Id),
}
impl Field for Parent {
    fn read(r: &mut Reader<'_>) -> Result<Self> {
        match u8::read(r)? {
            0 => Ok(Self::Root),
            1 => Ok(Self::Receipt(Id::read(r)?)),
            _ => Err(Error::Invalid("parent tag")),
        }
    }
    fn write(&self, o: &mut Vec<u8>) -> Result<()> {
        match self {
            Self::Root => 0u8.write(o),
            Self::Receipt(id) => {
                1u8.write(o)?;
                id.write(o)
            }
        }
    }
}
pub const COUPON_LEAVES_PER_ROW: usize = 12;
pub const MAX_COUPON_ROWS: usize = 9;
pub(crate) const PUBLIC_UNIT_BUDGET: u16 = 511;
const MAX_REWARD_OUTPUT: usize = MAX_NATIVE_OUTPUT_BYTES;
const MAX_REWARD_KERNEL: usize = MAX_NATIVE_KERNEL_BYTES;
record!(Reward { output:Blob<MAX_REWARD_OUTPUT>, kernel:Blob<MAX_REWARD_KERNEL> });

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Coupon {
    pub reward: Reward,
    pub owner_auth: Sig,
}
impl Field for Coupon {
    fn read(r: &mut Reader<'_>) -> Result<Self> {
        let coupon = EncodedCoupon::read(r)?;
        Ok(Self {
            reward: Reward {
                output: Blob(coupon.output.to_vec()),
                kernel: Blob(coupon.kernel.to_vec()),
            },
            owner_auth: *coupon.owner_auth,
        })
    }
    fn write(&self, out: &mut Vec<u8>) -> Result<()> {
        self.reward.write(out)?;
        self.owner_auth.write(out)
    }
}

pub(crate) struct EncodedCoupon<'a> {
    pub(crate) output: &'a [u8],
    pub(crate) kernel: &'a [u8],
    pub(crate) owner_auth: &'a Sig,
    bytes: &'a [u8],
}
impl<'a> EncodedCoupon<'a> {
    fn read(r: &mut Reader<'a>) -> Result<Self> {
        let start = r.offset;
        let output = Blob::<MAX_REWARD_OUTPUT>::read_bytes(r)?;
        let kernel = Blob::<MAX_REWARD_KERNEL>::read_bytes(r)?;
        let owner_auth = r.take(size_of::<Sig>())?.try_into().unwrap();
        Ok(Self {
            output,
            kernel,
            owner_auth,
            bytes: &r.bytes[start..r.offset],
        })
    }

    pub(crate) fn ids(&self) -> (Id, Id) {
        let reward = &self.bytes[..self.bytes.len() - size_of::<Sig>()];
        (hash(Coupon::DOMAIN, self.bytes), hash(Reward::DOMAIN, reward))
    }
}
record!(CouponPage { coupons:List<Coupon,MAX_COUPON_ROWS> });
impl CouponPage {
    pub(crate) fn encoded_coupons(bytes: &[u8]) -> Result<Vec<EncodedCoupon<'_>>> {
        decode_with(bytes, Self::MAX, |r| {
            let count = List::<Coupon, MAX_COUPON_ROWS>::read_count(r)?;
            (0..count).map(|_| EncodedCoupon::read(r)).collect()
        })
    }
}
record!(Inventory {
    owner: Point,
    epoch: Anchor,
    pages: [Id; COUPON_LEAVES_PER_ROW]
});

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub(crate) struct CouponSlot {
    pub page: Id,
    pub index: usize,
}

impl Inventory {
    pub(crate) fn row_slots(&self, row: u8) -> impl Iterator<Item = CouponSlot> + '_ {
        self.pages.iter().map(move |&page| CouponSlot {
            page,
            index: usize::from(row),
        })
    }
}
record!(WalletCatalogue {
    pool_id: Id,
    owner: Point,
    inventory: Id,
    birth: Anchor,
    revision: u64
});
record!(CouponAuth {
    pool_id: Id,
    owner: Point,
    epoch: Anchor,
    reward_id: Id
});
const MAX_NATIVE_OUTPUT_BYTES: usize = {
    use grin_util::secp::constants::{MAX_PROOF_SIZE, PEDERSEN_COMMITMENT_SIZE};
    1 + PEDERSEN_COMMITMENT_SIZE + size_of::<u64>() + MAX_PROOF_SIZE
};
// Grin's canonical transaction encoding (NATIVE_CODEC) writes a blinding
// factor, three item counts, and the input, output and kernel vectors.
const MAX_NATIVE_TX_BYTES: usize = {
    use grin_core::consensus::{INPUT_WEIGHT, KERNEL_WEIGHT, MAX_BLOCK_WEIGHT, OUTPUT_WEIGHT};
    use grin_util::secp::constants::{PEDERSEN_COMMITMENT_SIZE, SECRET_KEY_SIZE};

    let word = std::mem::size_of::<u64>();
    let input = PEDERSEN_COMMITMENT_SIZE;
    let bytes_per_weight = MAX_NATIVE_KERNEL_BYTES.div_ceil(KERNEL_WEIGHT as usize);
    assert!(input <= bytes_per_weight * INPUT_WEIGHT as usize);
    assert!(MAX_NATIVE_OUTPUT_BYTES <= bytes_per_weight * OUTPUT_WEIGHT as usize);
    SECRET_KEY_SIZE + 3 * word + bytes_per_weight * MAX_BLOCK_WEIGHT as usize
};
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TxOnly {
    pub native: Blob<MAX_NATIVE_TX_BYTES>,
}
impl TxOnly {
    pub(crate) fn payload(bytes: &[u8]) -> Result<&[u8]> {
        if bytes.len() > Self::MAX {
            return Err(Error::Invalid("object ceiling"));
        }
        Ok(bytes)
    }
}
impl Field for TxOnly {
    fn read(r: &mut Reader<'_>) -> Result<Self> {
        let native = Self::payload(&r.bytes[r.offset..])?;
        r.offset = r.bytes.len();
        Ok(Self {
            native: Blob(native.to_vec()),
        })
    }

    fn write(&self, out: &mut Vec<u8>) -> Result<()> {
        out.extend_from_slice(Self::payload(&self.native.0)?);
        Ok(())
    }
}
pub const MAX_REWARD_SLOTS: usize = PUBLIC_UNIT_BUDGET as usize + 1;
pub const MAX_APPENDED_OUTPUTS: usize =
    (grin_core::consensus::MAX_BLOCK_WEIGHT / grin_core::consensus::OUTPUT_WEIGHT) as usize;
pub const MAX_APPENDED_KERNELS: usize =
    (grin_core::consensus::MAX_BLOCK_WEIGHT / grin_core::consensus::KERNEL_WEIGHT) as usize;
// The largest kernel feature carries both a fee and a lock height.
pub const MAX_NATIVE_KERNEL_BYTES: usize = {
    use grin_util::secp::constants::{AGG_SIGNATURE_SIZE, PEDERSEN_COMMITMENT_SIZE};
    1 + 2 * size_of::<u64>() + PEDERSEN_COMMITMENT_SIZE + AGG_SIGNATURE_SIZE
};
// A plain kernel carries the fee field without the lock height.
const MIN_HIDDEN_KERNEL_BYTES: usize = MAX_NATIVE_KERNEL_BYTES - size_of::<u64>();
pub const MAX_HIDDEN_KERNELS_BYTES: usize =
    size_of::<u16>() + MAX_APPENDED_KERNELS * MAX_NATIVE_KERNEL_BYTES;
const REWARD_APPEND_FIXED_BYTES: usize = size_of::<Id>() + 3 * size_of::<u16>();
pub(crate) const BINDING_KERNEL_COUNT: u64 = 2;
// This envelope covers every stock-weight-valid Grin block with at least
// one ordinary output per ordinary kernel. Matched pairs maximize bytes
// per weight after reserving space for the finder and binding kernels.
pub(crate) const MAX_REWARD_APPEND_BYTES: usize = {
    use grin_core::consensus::{KERNEL_WEIGHT, MAX_BLOCK_WEIGHT, OUTPUT_WEIGHT};

    let min_reward_weight = OUTPUT_WEIGHT + (1 + BINDING_KERNEL_COUNT) * KERNEL_WEIGHT;
    let pair_weight = OUTPUT_WEIGHT + KERNEL_WEIGHT;
    let max_matched_pairs = ((MAX_BLOCK_WEIGHT - min_reward_weight) / pair_weight) as usize;
    REWARD_APPEND_FIXED_BYTES
        + size_of::<u16>()
        + max_matched_pairs * (size_of::<[Id; 2]>() + MAX_NATIVE_KERNEL_BYTES)
};

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RewardAppend {
    pub bitmap_root: Id,
    /// Reward positions in Grin's canonical output order.
    pub output_slots: List<u16, MAX_REWARD_SLOTS>,
    /// The positional identifier and rangeproof hashes for each hidden output.
    pub hidden_outputs: List<[Id; 2], MAX_APPENDED_OUTPUTS>,
    /// The remaining bytes contain the count and canonical kernels in Grin's kernel order.
    pub hidden_kernels: Blob<MAX_HIDDEN_KERNELS_BYTES>,
}

impl RewardAppend {
    pub(crate) fn encoded_bytes(
        rewards: usize,
        hidden_outputs: usize,
        hidden_kernels_payload_bytes: usize,
    ) -> Option<usize> {
        REWARD_APPEND_FIXED_BYTES
            .checked_add(rewards.checked_mul(size_of::<u16>())?)?
            .checked_add(hidden_outputs.checked_mul(size_of::<[Id; 2]>())?)?
            .checked_add(hidden_kernels_payload_bytes)
    }

    fn native_kernel_bytes(features: KernelFeatures) -> usize {
        // NATIVE_CODEC uses Grin's variable-width kernel features (protocol v2+).
        match features {
            KernelFeatures::Plain { .. } => MIN_HIDDEN_KERNEL_BYTES,
            KernelFeatures::NoRecentDuplicate { .. } => MIN_HIDDEN_KERNEL_BYTES + size_of::<u16>(),
            KernelFeatures::HeightLocked { .. } => MAX_NATIVE_KERNEL_BYTES,
            KernelFeatures::Coinbase => MIN_HIDDEN_KERNEL_BYTES - size_of::<u64>(),
        }
    }

    pub(crate) fn fits_transaction(rewards: usize, transaction: &Transaction) -> bool {
        let payload_bytes = transaction
            .kernels()
            .iter()
            .try_fold(0usize, |sum, kernel| {
                sum.checked_add(Self::native_kernel_bytes(kernel.features))
            });
        payload_bytes
            .and_then(|bytes| Self::encoded_bytes(rewards, transaction.outputs().len(), bytes))
            .is_some_and(|bytes| bytes <= MAX_REWARD_APPEND_BYTES)
    }

    pub(crate) fn kernel_count(bytes: &[u8]) -> Result<usize> {
        let mut reader = Reader { bytes, offset: 0 };
        let count = usize::from(u16::read(&mut reader)?);
        let payload_bytes = bytes.len() - reader.offset;
        if count > MAX_APPENDED_KERNELS
            || !(count * MIN_HIDDEN_KERNEL_BYTES..=count * MAX_NATIVE_KERNEL_BYTES)
                .contains(&payload_bytes)
        {
            return Err(Error::Invalid("reward append kernel count"));
        }
        Ok(count)
    }

    pub(crate) fn check_weight(
        rewards: usize,
        hidden_outputs: usize,
        hidden_kernels: &[u8],
    ) -> Result<()> {
        use grin_core::{consensus::MAX_BLOCK_WEIGHT, core::TransactionBody};

        let hidden_kernel_count = Self::kernel_count(hidden_kernels)?;
        let payload_bytes = hidden_kernels.len() - size_of::<u16>();
        if Self::encoded_bytes(rewards, hidden_outputs, payload_bytes)
            .is_none_or(|bytes| bytes > MAX_REWARD_APPEND_BYTES)
        {
            return Err(Error::Invalid("reward append size"));
        }
        let outputs = (rewards + hidden_outputs) as u64;
        let kernels = (rewards + hidden_kernel_count) as u64 + BINDING_KERNEL_COUNT;
        if TransactionBody::weight_by_iok(0, outputs, kernels) > MAX_BLOCK_WEIGHT {
            return Err(Error::Invalid("reward append weight"));
        }
        Ok(())
    }
}

impl Field for RewardAppend {
    fn read(r: &mut Reader<'_>) -> Result<Self> {
        let bitmap_root = Id::read(r)?;
        let output_slots: List<u16, MAX_REWARD_SLOTS> = List::read(r)?;
        let hidden_outputs: List<[Id; 2], MAX_APPENDED_OUTPUTS> = List::read(r)?;
        let hidden_kernels = &r.bytes[r.offset..];
        Self::check_weight(output_slots.0.len(), hidden_outputs.0.len(), hidden_kernels)?;
        r.offset = r.bytes.len();
        Ok(Self {
            bitmap_root,
            output_slots,
            hidden_outputs,
            hidden_kernels: Blob(hidden_kernels.to_vec()),
        })
    }

    fn write(&self, out: &mut Vec<u8>) -> Result<()> {
        Self::check_weight(
            self.output_slots.0.len(),
            self.hidden_outputs.0.len(),
            &self.hidden_kernels.0,
        )?;
        self.bitmap_root.write(out)?;
        self.output_slots.write(out)?;
        self.hidden_outputs.write(out)?;
        out.extend_from_slice(&self.hidden_kernels.0);
        Ok(())
    }
}
pub(crate) const MAINNET_POOL_EDGE_BITS: u8 = 32;
pub(crate) const MAX_JOB_UNCLES: usize = 8;
pub(crate) const MAX_SHARE_HEADER_BYTES: usize = {
    use grin_core::consensus::PROOFSIZE;
    use grin_core::core::hash::Hash;
    use grin_util::secp::constants::SECRET_KEY_SIZE;
    use std::mem::size_of;

    // Grin writes the version, height, timestamp, five hashes, kernel
    // offset and two PMMR sizes, then the proof of work.
    let header = size_of::<u16>() + 4 * size_of::<u64>() + 5 * Hash::LEN + SECRET_KEY_SIZE;
    let proof = 1 + (MAINNET_POOL_EDGE_BITS as usize * PROOFSIZE).div_ceil(8);
    header + 2 * size_of::<u64>() + size_of::<u32>() + proof
};
const MAX_JOB_BYTES: usize = {
    use std::mem::size_of;

    let anchor = size_of::<Id>() + size_of::<u64>();
    let parent = size_of::<u8>() + size_of::<Id>();
    let uncles = size_of::<u16>() + MAX_JOB_UNCLES * size_of::<Id>();
    5 * size_of::<Id>() + anchor + parent + 3 * size_of::<u64>() + size_of::<Point>() + uncles
};
// A u64-indexed MMR has at most 64 peak heights and therefore at most 64 proof hashes.
pub const MAX_BINDING_PATH: usize = 64;
const MAX_CORE_BYTES: usize = size_of::<u32>()
    + MAX_SHARE_HEADER_BYTES
    + MAX_JOB_BYTES
    + size_of::<Sig>()
    + size_of::<u32>()
    + size_of::<u16>()
    + MAX_BINDING_PATH * size_of::<Id>();
record!(Job { pool_id:Id, anchor:Anchor, timestamp:i64, parent:Parent, account:Point,
    inventory:Id, inventory_revision:u64, difficulty:u64, uncles:List<Id,MAX_JOB_UNCLES>,
    transaction_only:Id, finder_reward:Id, reward_append:Id });
record!(Core {
    header: Blob<MAX_SHARE_HEADER_BYTES>,
    job: Job,
    signature: Sig,
    bind_nonce: u32,
    binding_path: List<Id, MAX_BINDING_PATH>,
});
impl Core {
    pub(crate) fn encoded_work_id(bytes: &[u8]) -> Result<Id> {
        if bytes.len() > Self::MAX {
            return Err(Error::Invalid("object ceiling"));
        }
        let header = Blob::<MAX_SHARE_HEADER_BYTES>::read_bytes(&mut Reader { bytes, offset: 0 })?;
        Ok(hash("WORK_ID", header))
    }

    pub(crate) fn work_id(&self) -> Id {
        hash("WORK_ID", &self.header.0)
    }
}

pub trait Bounded: Field {
    const MAX: usize;
}
pub trait Object: Bounded {
    const DOMAIN: &'static str;
}
macro_rules! object {
    ($($t:ty => ($d:literal, $m:expr)),* $(,)?) => {$ (
        impl Bounded for $t { const MAX: usize = $m; }
        impl Object for $t { const DOMAIN: &'static str = $d; }
    )*};
}
object!(
    Reward => ("REWARD", 2 * size_of::<u32>() + MAX_REWARD_OUTPUT + MAX_REWARD_KERNEL),
    Coupon => ("COUPON", Reward::MAX + size_of::<Sig>()),
    CouponPage => ("COUPON_PAGE", size_of::<u16>() + MAX_COUPON_ROWS * Coupon::MAX),
    Inventory => ("INVENTORY", 73 + COUPON_LEAVES_PER_ROW * size_of::<Id>()),
    CouponAuth => ("COUPON_AUTH", 3 * size_of::<Id>() + size_of::<Point>() + size_of::<u64>()),
    TxOnly => ("TX_ONLY", MAX_NATIVE_TX_BYTES),
    RewardAppend => ("REWARD_APPEND", MAX_REWARD_APPEND_BYTES),
    Job => ("JOB", MAX_JOB_BYTES),
    Core => ("CORE", MAX_CORE_BYTES),
);
impl Bounded for WalletCatalogue {
    const MAX: usize = 145;
}
pub fn encode<T: Bounded>(value: &T) -> Result<Vec<u8>> {
    let mut out = Vec::new();
    value.write(&mut out)?;
    if out.len() > T::MAX {
        return Err(Error::Invalid("object ceiling"));
    }
    Ok(out)
}
pub fn decode<T: Bounded>(bytes: &[u8]) -> Result<T> {
    decode_with(bytes, T::MAX, T::read)
}
pub(crate) fn decode_with<'a, T>(
    bytes: &'a [u8],
    max: usize,
    read: impl FnOnce(&mut Reader<'a>) -> Result<T>,
) -> Result<T> {
    if bytes.len() > max {
        return Err(Error::Invalid("object ceiling"));
    }
    let mut r = Reader { bytes, offset: 0 };
    let value = read(&mut r)?;
    if r.offset != bytes.len() {
        return Err(Error::Invalid("trailing bytes"));
    }
    Ok(value)
}
pub fn hash(domain: &str, bytes: &[u8]) -> Id {
    debug_assert!(!domain.contains('\0'));
    let mut state = blake2::blake2b::Blake2b::new(32);
    state.update(b"G2POOL_");
    state.update(domain.as_bytes());
    state.update(b"\0");
    state.update(bytes);
    state.finalize().as_bytes().try_into().unwrap()
}
pub fn id<T: Object>(value: &T) -> Result<Id> {
    Ok(hash(T::DOMAIN, &encode(value)?))
}
impl Job {
    pub(crate) fn matches_uncle(&self, uncle: &Self, including_height: u64) -> bool {
        let siblings = match (&self.parent, &uncle.parent) {
            (Parent::Root, Parent::Root) => self.anchor == uncle.anchor,
            (Parent::Receipt(a), Parent::Receipt(b)) => a == b,
            _ => false,
        };
        siblings && uncle.anchor.height <= including_height
    }
}
pub fn scalar(job: Id) -> Result<[u8; 32]> {
    for counter in 0u32..256 {
        let payload = [job.as_slice(), &counter.to_be_bytes()].concat();
        let digest = hash("JOB_SCALAR", &payload);
        if crate::native::public_scalar(&digest).is_some() {
            return Ok(digest);
        }
    }
    Err(Error::Invalid("scalar rejection bound"))
}

pub fn validate(domain: &str, bytes: &[u8]) -> Result<()> {
    macro_rules! go {
        ($t:ty) => {
            decode::<$t>(bytes).map(|_| ())
        };
    }
    match domain {
        CouponPage::DOMAIN => CouponPage::encoded_coupons(bytes).map(|_| ()),
        Inventory::DOMAIN => go!(Inventory),
        TxOnly::DOMAIN => TxOnly::payload(bytes).map(|_| ()),
        Reward::DOMAIN => go!(Reward),
        RewardAppend::DOMAIN => go!(RewardAppend),
        Core::DOMAIN => go!(Core),
        _ => Err(Error::Invalid("unknown object domain")),
    }
}

#[cfg(test)]
#[path = "codec_tests.rs"]
mod tests;
