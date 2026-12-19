use crate::{
    codec::{decode, Core, Id, Parent},
    objects::{Key, Kind},
    storage::Object,
    Error, Result,
};
use std::{
    collections::BTreeSet,
    net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr},
};
pub(super) const FRAME: usize = 16 * 1024 * 1024;
pub(super) const REPLY_HEADER_BYTES: usize = 4;
const KEY_BYTES: usize = 33;
pub(super) const OBJECT_LENGTH_BYTES: usize = std::mem::size_of::<u32>();
pub(super) const OBJECT_HEADER_BYTES: usize = KEY_BYTES + OBJECT_LENGTH_BYTES;
pub(crate) const REQUEST_KEYS: usize = 32;
pub(crate) const MAX_TIPS: usize = 64;
pub(super) const MAX_PEER_ADDRESSES: usize = 16;
pub(crate) const LINEAGE_CORES: usize = REQUEST_KEYS;
const LINEAGE_REPLY_BYTES: usize =
    REPLY_HEADER_BYTES + LINEAGE_CORES * reply_entry_ceiling(Kind::Core);
pub(crate) const CONTINUATION_CORES: usize = 16;
pub(crate) const CONTINUATION_PARENTS: usize = MAX_TIPS + 20;

pub(super) fn core_parent(key: Key, bytes: &[u8]) -> Result<Option<Key>> {
    let core: Core = decode(bytes)?;
    if key.kind != Kind::Core || core.work_id() != key.id {
        return Err(Error::Invalid("lineage WorkID"));
    }
    Ok(match core.job.parent {
        Parent::Root => None,
        Parent::Receipt(parent) => Some(Key::new(Kind::Core, parent)),
    })
}

pub(super) const fn reply_entry_ceiling(kind: Kind) -> usize {
    OBJECT_HEADER_BYTES + kind.ceiling()
}

pub(super) fn keyed_reply_base(keys: usize) -> usize {
    REPLY_HEADER_BYTES + keys * KEY_BYTES
}

fn get_reply_ceiling(keys: &[Key]) -> Result<usize> {
    if keys.len() > REQUEST_KEYS {
        return Err(Error::Capacity("key list"));
    }
    let size = keys.iter().fold(REPLY_HEADER_BYTES, |size, key| {
        size + reply_entry_ceiling(key.kind)
    });
    if size > FRAME {
        return Err(Error::Capacity("request reply envelope"));
    }
    Ok(size)
}

#[derive(Debug, Clone)]
pub enum Message {
    Heads,
    Peers(u16),
    Addresses(Vec<SocketAddr>),
    Tips(Vec<Id>),
    Get(Vec<Key>),
    GetLineage(Id),
    GetContinuation(Vec<Id>),
    Reply {
        objects: Vec<Object>,
        missing: Vec<Key>,
        deferred: Vec<Key>,
    },
    Notice(Vec<Id>),
    SharePush {
        tips: Vec<Id>,
        core: Object,
        finder: Object,
        reward_append: Object,
    },
    Ack,
    Busy,
}
fn key_bytes(key: Key) -> [u8; KEY_BYTES] {
    let mut bytes = [0; KEY_BYTES];
    bytes[0] = key.kind as u8;
    bytes[1..].copy_from_slice(&key.id);
    bytes
}

pub(super) fn share_push_overhead(tips: usize) -> usize {
    2 + tips * 32 + 2 * OBJECT_LENGTH_BYTES
}

fn share_push_size(tips: &[Id], core: &Object, finder: &Object, append: &Object) -> Result<usize> {
    if !(1..=MAX_TIPS).contains(&tips.len())
        || core.key != Key::new(Kind::Core, tips[0])
        || finder.key.kind != Kind::Finder
        || append.key.kind != Kind::RewardAppend
    {
        return Err(Error::Invalid("share push keys or tips"));
    }
    let mut size = share_push_overhead(tips.len());
    for object in [core, finder, append] {
        if object.bytes.len() > object.key.kind.ceiling() {
            return Err(Error::Invalid("object frame ceiling"));
        }
        size += object.bytes.len();
    }
    if size > super::transport::CONTROL {
        return Err(Error::Capacity("share push frame"));
    }
    let decoded: Core = decode(&core.bytes)?;
    if decoded.work_id() != tips[0]
        || finder.key != Key::new(Kind::Finder, decoded.job.finder_reward)
        || append.key != Key::new(Kind::RewardAppend, decoded.job.reward_append)
    {
        return Err(Error::Invalid("share push keys"));
    }
    Ok(size)
}

pub(super) fn decode_key(bytes: [u8; KEY_BYTES]) -> Result<Key> {
    Ok(Key::new(
        Kind::from_byte(bytes[0])?,
        bytes[1..].try_into().unwrap(),
    ))
}

pub(super) fn reply_count(count: u8) -> Result<usize> {
    let count = usize::from(count);
    if count > REQUEST_KEYS {
        return Err(Error::Invalid("reply item count"));
    }
    Ok(count)
}

pub(super) fn object_header(bytes: [u8; OBJECT_HEADER_BYTES]) -> Result<(Key, usize)> {
    let key = decode_key(bytes[..KEY_BYTES].try_into().unwrap())?;
    let len = u32::from_be_bytes(bytes[KEY_BYTES..].try_into().unwrap()) as usize;
    if len > key.kind.ceiling() {
        return Err(Error::Invalid("object frame ceiling"));
    }
    Ok((key, len))
}

pub(super) struct ReplyFrame<'a> {
    prefix: [u8; 2],
    entries: Vec<([u8; OBJECT_HEADER_BYTES], &'a [u8])>,
    footer: Vec<u8>,
    pub(super) len: usize,
}

impl<'a> ReplyFrame<'a> {
    fn new(objects: &'a [Object], missing: &[Key], deferred: &[Key]) -> Result<Self> {
        let keys = objects.len() + missing.len() + deferred.len();
        if keys > REQUEST_KEYS {
            return Err(Error::Capacity("reply partition"));
        }
        let mut len = keyed_reply_base(keys);
        let mut entries = Vec::with_capacity(objects.len());
        for object in objects {
            let payload = object.bytes.as_ref();
            if payload.len() > object.key.kind.ceiling() {
                return Err(Error::Invalid("object frame ceiling"));
            }
            len += OBJECT_LENGTH_BYTES + payload.len();
            let mut header = [0; OBJECT_HEADER_BYTES];
            header[..KEY_BYTES].copy_from_slice(&key_bytes(object.key));
            header[KEY_BYTES..].copy_from_slice(&(payload.len() as u32).to_be_bytes());
            entries.push((header, payload));
        }
        if len > FRAME {
            return Err(Error::Capacity("wire frame"));
        }
        let mut footer = Vec::with_capacity(2 + (missing.len() + deferred.len()) * KEY_BYTES);
        for keys in [missing, deferred] {
            footer.push(keys.len() as u8);
            footer.extend(keys.iter().flat_map(|&key| key_bytes(key)));
        }
        Ok(Self {
            prefix: [3, objects.len() as u8],
            entries,
            footer,
            len,
        })
    }

    pub(super) fn parts(&self) -> impl Iterator<Item = &[u8]> {
        std::iter::once(self.prefix.as_slice())
            .chain(
                self.entries
                    .iter()
                    .flat_map(|(header, payload)| [header.as_slice(), *payload]),
            )
            .chain(std::iter::once(self.footer.as_slice()))
    }

    pub(super) fn encode(&self) -> Result<Vec<u8>> {
        let mut out = Vec::new();
        out.try_reserve_exact(self.len)
            .map_err(|_| Error::Capacity("wire frame memory"))?;
        for bytes in self.parts() {
            out.extend_from_slice(bytes);
        }
        Ok(out)
    }
}
struct Reader<'a> {
    bytes: &'a [u8],
    offset: usize,
}
impl<'a> Reader<'a> {
    fn take(&mut self, n: usize) -> Result<&'a [u8]> {
        let end = self
            .offset
            .checked_add(n)
            .ok_or(Error::Invalid("frame overflow"))?;
        let bytes = self
            .bytes
            .get(self.offset..end)
            .ok_or(Error::Invalid("frame truncation"))?;
        self.offset = end;
        Ok(bytes)
    }
    fn byte(&mut self) -> Result<u8> {
        Ok(self.take(1)?[0])
    }
    fn id(&mut self) -> Result<Id> {
        Ok(self.take(32)?.try_into().unwrap())
    }
    fn key(&mut self) -> Result<Key> {
        decode_key(self.take(KEY_BYTES)?.try_into().unwrap())
    }
    fn object(&mut self) -> Result<Object> {
        let (key, size) = object_header(self.take(OBJECT_HEADER_BYTES)?.try_into().unwrap())?;
        Ok(Object {
            key,
            bytes: self.take(size)?.into(),
        })
    }
    fn sized_payload(&mut self, kind: Kind) -> Result<&'a [u8]> {
        let size = u32::from_be_bytes(self.take(OBJECT_LENGTH_BYTES)?.try_into().unwrap()) as usize;
        if size > kind.ceiling() {
            return Err(Error::Invalid("object frame ceiling"));
        }
        self.take(size)
    }
}
impl Message {
    pub(super) fn reply_frame(&self) -> Result<Option<ReplyFrame<'_>>> {
        if let Self::Reply {
            objects,
            missing,
            deferred,
        } = self
        {
            Ok(Some(ReplyFrame::new(objects, missing, deferred)?))
        } else {
            Ok(None)
        }
    }

    pub fn encode(&self) -> Result<Vec<u8>> {
        if let Some(reply) = self.reply_frame()? {
            return reply.encode();
        }
        let mut out = Vec::new();
        match self {
            Self::Heads => out.push(0),
            Self::Peers(port) => {
                out.push(6);
                out.extend(port.to_be_bytes());
            }
            Self::Addresses(addresses) => {
                if addresses.len() > MAX_PEER_ADDRESSES {
                    return Err(Error::Capacity("peer addresses"));
                }
                out.extend([7, addresses.len() as u8]);
                for address in addresses {
                    let address = super::normalize(*address);
                    if address.port() == 0 {
                        return Err(Error::Invalid("peer address port"));
                    }
                    match address.ip() {
                        IpAddr::V4(ip) => {
                            out.push(4);
                            out.extend(ip.octets());
                        }
                        IpAddr::V6(ip) => {
                            out.push(6);
                            out.extend(ip.octets());
                        }
                    }
                    out.extend(address.port().to_be_bytes());
                }
            }
            Self::Tips(ids) | Self::Notice(ids) => {
                if ids.len() > MAX_TIPS {
                    return Err(Error::Capacity("tip list"));
                }
                out.extend([
                    if matches!(self, Self::Tips(_)) { 1 } else { 8 },
                    ids.len() as u8,
                ]);
                for id in ids {
                    out.extend(id);
                }
            }
            Self::Get(keys) => {
                check_request_keys(keys)?;
                out.extend([2, keys.len() as u8]);
                for key in keys {
                    out.extend(key_bytes(*key));
                }
            }
            Self::GetLineage(id) => {
                out.push(4);
                out.extend(id);
            }
            Self::GetContinuation(parents) => {
                check_continuation_parents(parents)?;
                out.extend([5, parents.len() as u8]);
                for id in parents {
                    out.extend(id);
                }
            }
            Self::SharePush {
                tips,
                core,
                finder,
                reward_append,
            } => {
                out.reserve_exact(share_push_size(tips, core, finder, reward_append)?);
                out.extend([11, tips.len() as u8]);
                for tip in tips {
                    out.extend(tip);
                }
                for object in [core, finder] {
                    out.extend((object.bytes.len() as u32).to_be_bytes());
                    out.extend_from_slice(&object.bytes);
                }
                out.extend_from_slice(&reward_append.bytes);
            }
            Self::Reply { .. } => unreachable!("reply encoded above"),
            Self::Ack => out.push(9),
            Self::Busy => out.push(10),
        }
        if out.len() > FRAME {
            return Err(Error::Capacity("wire frame"));
        }
        Ok(out)
    }
    pub fn decode(bytes: &[u8]) -> Result<Self> {
        if bytes.len() > FRAME {
            return Err(Error::Capacity("wire frame"));
        }
        let mut r = Reader { bytes, offset: 0 };
        let tag = r.byte()?;
        let result = match tag {
            0 => Self::Heads,
            6 => Self::Peers(u16::from_be_bytes(r.take(2)?.try_into().unwrap())),
            7 => {
                let count = r.byte()?;
                if usize::from(count) > MAX_PEER_ADDRESSES {
                    return Err(Error::Invalid("peer address count"));
                }
                let mut addresses = Vec::new();
                for _ in 0..count {
                    let ip = match r.byte()? {
                        4 => IpAddr::V4(Ipv4Addr::from(<[u8; 4]>::try_from(r.take(4)?).unwrap())),
                        6 => {
                            let ip = Ipv6Addr::from(<[u8; 16]>::try_from(r.take(16)?).unwrap());
                            if ip.to_ipv4_mapped().is_some() {
                                return Err(Error::Invalid("mapped IPv6 peer address"));
                            }
                            IpAddr::V6(ip)
                        }
                        _ => return Err(Error::Invalid("peer address family")),
                    };
                    let port = u16::from_be_bytes(r.take(2)?.try_into().unwrap());
                    if port == 0 {
                        return Err(Error::Invalid("peer address port"));
                    }
                    addresses.push(SocketAddr::new(ip, port));
                }
                Self::Addresses(addresses)
            }
            1 | 8 => {
                let n = r.byte()?;
                if usize::from(n) > MAX_TIPS {
                    return Err(Error::Invalid("tip count"));
                }
                let mut tips = Vec::new();
                for _ in 0..n {
                    tips.push(r.id()?);
                }
                if tag == 1 {
                    Self::Tips(tips)
                } else {
                    Self::Notice(tips)
                }
            }
            2 => {
                let n = r.byte()?;
                if n as usize > REQUEST_KEYS {
                    return Err(Error::Invalid("key count"));
                }
                let mut keys = Vec::new();
                for _ in 0..n {
                    keys.push(r.key()?);
                }
                check_request_keys(&keys)?;
                Self::Get(keys)
            }
            3 => {
                let n = reply_count(r.byte()?)?;
                let mut objects = Vec::with_capacity(n);
                for _ in 0..n {
                    objects.push(r.object()?);
                }
                let mut lists = [Vec::new(), Vec::new()];
                for keys in &mut lists {
                    let n = reply_count(r.byte()?)?;
                    for _ in 0..n {
                        keys.push(r.key()?);
                    }
                }
                let [missing, deferred] = lists;
                Self::Reply {
                    objects,
                    missing,
                    deferred,
                }
            }
            4 => Self::GetLineage(r.id()?),
            5 => {
                let count = usize::from(r.byte()?);
                if !(1..=CONTINUATION_PARENTS).contains(&count) {
                    return Err(Error::Invalid("continuation locator count"));
                }
                let parents = (0..count).map(|_| r.id()).collect::<Result<Vec<_>>>()?;
                check_continuation_parents(&parents)?;
                Self::GetContinuation(parents)
            }
            9 => Self::Ack,
            10 => Self::Busy,
            11 => {
                if bytes.len() > super::transport::CONTROL {
                    return Err(Error::Invalid("share push frame"));
                }
                let count = usize::from(r.byte()?);
                if !(1..=MAX_TIPS).contains(&count) {
                    return Err(Error::Invalid("share push tips"));
                }
                let tips = (0..count).map(|_| r.id()).collect::<Result<Vec<_>>>()?;
                let core_bytes = r.sized_payload(Kind::Core)?;
                let core: Core = decode(core_bytes)?;
                if core.work_id() != tips[0] {
                    return Err(Error::Invalid("pushed WorkID"));
                }
                let finder_bytes = r.sized_payload(Kind::Finder)?;
                let append_len = bytes.len() - r.offset;
                if append_len > Kind::RewardAppend.ceiling() {
                    return Err(Error::Invalid("object frame ceiling"));
                }
                Self::SharePush {
                    core: Object {
                        key: Key::new(Kind::Core, tips[0]),
                        bytes: core_bytes.into(),
                    },
                    finder: Object {
                        key: Key::new(Kind::Finder, core.job.finder_reward),
                        bytes: finder_bytes.into(),
                    },
                    reward_append: Object {
                        key: Key::new(Kind::RewardAppend, core.job.reward_append),
                        bytes: r.take(append_len)?.into(),
                    },
                    tips,
                }
            }
            _ => return Err(Error::Invalid("message tag")),
        };
        if r.offset != bytes.len() {
            return Err(Error::Invalid("frame trailing bytes"));
        }
        Ok(result)
    }
}

impl Message {
    pub(super) fn validate_reply(&self, request: &Message) -> Result<()> {
        match (request, self) {
            (_, Self::Busy) => Ok(()),
            (Self::Heads, Self::Tips(_))
            | (Self::Peers(_), Self::Addresses(_))
            | (Self::Notice(_) | Self::SharePush { .. }, Self::Ack) => Ok(()),
            (Self::GetContinuation(_), Self::Tips(tips)) if tips.len() <= 1 => Ok(()),
            (
                Self::Get(keys),
                Self::Reply {
                    objects,
                    missing,
                    deferred,
                },
            ) => {
                let mut covered = BTreeSet::new();
                for key in objects
                    .iter()
                    .map(|o| o.key)
                    .chain(missing.iter().copied())
                    .chain(deferred.iter().copied())
                {
                    if !covered.insert(key) {
                        return Err(Error::Invalid("duplicate reply key"));
                    }
                }
                if covered != keys.iter().copied().collect() {
                    return Err(Error::Invalid("reply key coverage"));
                }
                Ok(())
            }
            (
                Self::GetLineage(_) | Self::GetContinuation(_),
                Self::Reply {
                    objects,
                    missing,
                    deferred,
                },
            ) => {
                let (head, locator) = match request {
                    Self::GetLineage(head) => (*head, None),
                    Self::GetContinuation(parents) => {
                        let Some(head) = parents.first() else {
                            return Err(Error::Invalid("empty continuation locator"));
                        };
                        (*head, Some(parents))
                    }
                    _ => unreachable!(),
                };
                let requested = Key::new(Kind::Core, head);
                if objects.is_empty() && locator.is_none() {
                    return match (missing.as_slice(), deferred.as_slice()) {
                        ([key], []) | ([], [key]) if *key == requested => Ok(()),
                        _ => Err(Error::Invalid("empty lineage reply")),
                    };
                }
                let limit = if locator.is_some() {
                    CONTINUATION_CORES
                } else {
                    LINEAGE_CORES
                };
                if objects.is_empty()
                    || objects.len() > limit
                    || !missing.is_empty()
                    || !deferred.is_empty()
                {
                    return Err(Error::Invalid("lineage reply count"));
                }
                let mut next = Some(if locator.is_some() {
                    objects[0].key
                } else {
                    requested
                });
                let mut seen = BTreeSet::new();
                for object in objects {
                    if Some(object.key) != next || !seen.insert(object.key) {
                        return Err(Error::Invalid("lineage reply order"));
                    }
                    next = core_parent(object.key, &object.bytes)?;
                }
                if let Some(parents) = locator {
                    if !next.is_some_and(|key| parents.contains(&key.id) && !seen.contains(&key)) {
                        return Err(Error::Invalid("continuation parent"));
                    }
                }
                Ok(())
            }
            _ => Err(Error::Invalid("unexpected message role")),
        }
    }
    pub(super) fn validate_request(&self) -> Result<()> {
        match self {
            Self::Heads | Self::Peers(_) | Self::GetLineage(_) => Ok(()),
            Self::Notice(ids) if ids.len() <= MAX_TIPS => Ok(()),
            Self::SharePush {
                tips,
                core,
                finder,
                reward_append,
            } => share_push_size(tips, core, finder, reward_append).map(|_| ()),
            Self::Get(keys) => check_request_keys(keys),
            Self::GetContinuation(parents) => check_continuation_parents(parents),
            _ => Err(Error::Invalid("not an RPC request")),
        }
    }
    pub(super) fn response_ceiling(&self) -> Result<usize> {
        Ok(match self {
            Self::Heads => 2 + MAX_TIPS * 32,
            Self::Peers(_) => 2 + MAX_PEER_ADDRESSES * 19,
            Self::Notice(_) | Self::SharePush { .. } => 1,
            Self::Get(keys) => get_reply_ceiling(keys)?,
            Self::GetLineage(_) => LINEAGE_REPLY_BYTES,
            Self::GetContinuation(_) => {
                REPLY_HEADER_BYTES + CONTINUATION_CORES * reply_entry_ceiling(Kind::Core)
            }
            _ => return Err(Error::Invalid("request role")),
        })
    }
    pub(super) fn is_bulk(&self) -> bool {
        matches!(
            self,
            Self::Get(_) | Self::GetLineage(_) | Self::GetContinuation(_)
        )
    }
}

fn check_request_keys(keys: &[Key]) -> Result<()> {
    if keys.len() > REQUEST_KEYS {
        return Err(Error::Capacity("key list"));
    }
    if keys.iter().collect::<BTreeSet<_>>().len() != keys.len() {
        return Err(Error::Invalid("duplicate request key"));
    }
    Ok(())
}

fn check_continuation_parents(parents: &[Id]) -> Result<()> {
    if !(1..=CONTINUATION_PARENTS).contains(&parents.len()) {
        return Err(Error::Invalid("continuation locator count"));
    }
    if parents.iter().collect::<BTreeSet<_>>().len() != parents.len() {
        return Err(Error::Invalid("duplicate continuation locator"));
    }
    Ok(())
}

#[cfg(test)]
#[path = "wire_tests.rs"]
pub(super) mod tests;
