use crate::{codec::*, Error, Result};
use std::{fmt, sync::Arc};

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
#[repr(u8)]
pub enum Kind {
    CouponPage = 0,
    Inventory = 1,
    Transaction = 2,
    Finder = 3,
    Core = 4,
    RewardAppend = 5,
}

impl Kind {
    pub fn from_byte(byte: u8) -> Result<Self> {
        match byte {
            0 => Ok(Self::CouponPage),
            1 => Ok(Self::Inventory),
            2 => Ok(Self::Transaction),
            3 => Ok(Self::Finder),
            4 => Ok(Self::Core),
            5 => Ok(Self::RewardAppend),
            _ => Err(Error::Invalid("object kind")),
        }
    }
    pub fn domain(self) -> &'static str {
        match self {
            Self::CouponPage => <CouponPage as Object>::DOMAIN,
            Self::Inventory => <Inventory as Object>::DOMAIN,
            Self::Transaction => <TxOnly as Object>::DOMAIN,
            Self::Finder => <Reward as Object>::DOMAIN,
            Self::Core => <Core as Object>::DOMAIN,
            Self::RewardAppend => <RewardAppend as Object>::DOMAIN,
        }
    }
    pub const fn ceiling(self) -> usize {
        match self {
            Self::CouponPage => <CouponPage as Bounded>::MAX,
            Self::Inventory => <Inventory as Bounded>::MAX,
            Self::Transaction => <TxOnly as Bounded>::MAX,
            Self::Finder => <Reward as Bounded>::MAX,
            Self::Core => <Core as Bounded>::MAX,
            Self::RewardAppend => <RewardAppend as Bounded>::MAX,
        }
    }
    pub fn addressed_by_work(self) -> bool {
        self == Self::Core
    }
}
mod sealed {
    pub trait Sealed {}
}

pub trait StoredObject: Object + sealed::Sealed {
    const KIND: Kind;
}
macro_rules! stored {
    ($($record:ty => $kind:ident),* $(,)?) => {$ (
        impl sealed::Sealed for $record {}
        impl StoredObject for $record { const KIND: Kind=Kind::$kind; }
    )*};
}
stored!(CouponPage=>CouponPage,Inventory=>Inventory,
    TxOnly=>Transaction,Reward=>Finder,RewardAppend=>RewardAppend);

impl Inventory {
    pub(crate) fn page_keys(&self) -> impl Iterator<Item = Key> + '_ {
        self.pages.iter().map(|id| Key::new(Kind::CouponPage, *id))
    }
}

impl Job {
    pub(crate) fn ordinary_dependencies(&self) -> [Key; 3] {
        [
            Key::new(Kind::Inventory, self.inventory),
            Key::new(Kind::Finder, self.finder_reward),
            Key::new(Kind::RewardAppend, self.reward_append),
        ]
    }
}

pub const KEY_BYTES: usize = 33;

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct Key {
    pub kind: Kind,
    pub id: Id,
}
impl Key {
    pub const fn new(kind: Kind, id: Id) -> Self {
        Self { kind, id }
    }
    pub fn to_bytes(self) -> [u8; KEY_BYTES] {
        let mut bytes = [0; KEY_BYTES];
        bytes[0] = self.kind as u8;
        bytes[1..].copy_from_slice(&self.id);
        bytes
    }
    pub fn from_bytes(bytes: &[u8]) -> Result<Self> {
        if bytes.len() != KEY_BYTES {
            return Err(Error::Invalid("object key length"));
        }
        Ok(Self::new(
            Kind::from_byte(bytes[0])?,
            bytes[1..].try_into().unwrap(),
        ))
    }
    pub fn checked(kind: Kind, id: Id, bytes: &[u8]) -> Result<Self> {
        if bytes.len() > kind.ceiling() {
            return Err(Error::Invalid("object ceiling"));
        }
        match kind {
            Kind::CouponPage => {
                CouponPage::encoded_coupons(bytes)?;
            }
            Kind::Inventory => {
                decode::<Inventory>(bytes)?;
            }
            Kind::Transaction => {
                TxOnly::payload(bytes)?;
            }
            Kind::Finder => {
                decode::<Reward>(bytes)?;
            }
            Kind::Core => {
                let core: Core = decode(bytes)?;
                if core.work_id() != id {
                    return Err(Error::Invalid("object identity"));
                }
                return Ok(Self { kind, id });
            }
            Kind::RewardAppend => {
                decode::<RewardAppend>(bytes)?;
            }
        }
        if hash(kind.domain(), bytes) != id {
            return Err(Error::Invalid("object identity"));
        }
        Ok(Self { kind, id })
    }
}
impl fmt::Display for Key {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}:{}", self.kind.domain(), hex(&self.id))
    }
}
pub fn hex(bytes: &[u8]) -> String {
    grin_util::ToHex::to_hex(&bytes)
}
pub fn unhex(input: &str) -> Result<Vec<u8>> {
    if !input.len().is_multiple_of(2)
        || !input
            .bytes()
            .all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte))
    {
        return Err(Error::Invalid("hex"));
    }
    grin_util::from_hex(input).map_err(|_| Error::Invalid("hex"))
}

pub trait Source {
    /// Read canonical bytes for this routing key. Verify the content ID when
    /// the key is content-addressed and report local integrity failures here.
    fn read(&self, key: Key) -> Result<Arc<[u8]>>;
    /// Return the checked bytes and their storage digest for binding cached data.
    fn read_with_digest(&self, key: Key) -> Result<(Arc<[u8]>, Id)> {
        let bytes = self.read(key)?;
        let digest = crate::storage::physical_digest(&bytes);
        Ok((bytes, digest))
    }
    /// Reserve space for a payload and return its checked bytes and digest.
    fn read_reserving(
        &self,
        key: Key,
        reserve: impl FnOnce(usize) -> Result<()>,
    ) -> Result<(Arc<[u8]>, Id)>
    where
        Self: Sized,
    {
        let (bytes, digest) = self.read_with_digest(key)?;
        reserve(bytes.len())?;
        Ok((bytes, digest))
    }
    /// Check a stored payload's integrity and optionally match its storage digest.
    fn check_present(&self, key: Key, expected_digest: Option<Id>) -> Result<()> {
        let (_, digest) = self.read_with_digest(key)?;
        if expected_digest.is_some_and(|expected| expected != digest) {
            return Err(Error::Invalid("stored object digest"));
        }
        Ok(())
    }
}
