use crate::{
    codec::{decode, decode_with, Core, Field, Id, Parent, Reader},
    objects::{Key, Kind},
    storage::Object,
    Error, Result,
};
use std::{
    collections::BTreeSet,
    net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr},
};

pub(super) const FRAME: usize = 16 * 1024 * 1024;
pub(super) const CONTROL: usize = 8 * 1024;
pub(super) const REPLY_HEADER_BYTES: usize = 4;
const KEY_BYTES: usize = 33;
pub(super) const OBJECT_LENGTH_BYTES: usize = std::mem::size_of::<u32>();
const OBJECT_HEADER_BYTES: usize = KEY_BYTES + OBJECT_LENGTH_BYTES;
pub(crate) const REQUEST_KEYS: usize = 32;
pub(crate) const MAX_TIPS: usize = 64;
pub(super) const MAX_PEER_ADDRESSES: usize = 16;
pub(crate) const LINEAGE_CORES: usize = REQUEST_KEYS;
const LINEAGE_REPLY_BYTES: usize =
    REPLY_HEADER_BYTES + LINEAGE_CORES * reply_entry_ceiling(Kind::Core);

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
    check_request_keys(keys)?;
    let size = keys.iter().fold(REPLY_HEADER_BYTES, |size, key| {
        size + reply_entry_ceiling(key.kind)
    });
    Ok(size.min(FRAME))
}

#[derive(Debug, Clone)]
pub enum Message {
    Heads,
    PeerAddrs {
        port: u16,
        addresses: Vec<SocketAddr>,
    },
    Tips(Vec<Id>),
    Get(Vec<Key>),
    GetLineage(Id),
    Reply {
        objects: Vec<Object>,
        missing: Vec<Key>,
        deferred: Vec<Key>,
    },
    Notice(Vec<Id>),
    Busy,
    Ping,
    Pong,
}

fn key_bytes(key: Key) -> [u8; KEY_BYTES] {
    let mut bytes = [0; KEY_BYTES];
    bytes[0] = key.kind as u8;
    bytes[1..].copy_from_slice(&key.id);
    bytes
}

fn read_key(r: &mut Reader<'_>) -> Result<Key> {
    Ok(Key::new(Kind::from_byte(u8::read(r)?)?, Id::read(r)?))
}

fn read_count(r: &mut Reader<'_>, ceiling: usize) -> Result<usize> {
    let count = usize::from(u8::read(r)?);
    if count > ceiling {
        return Err(Error::Invalid("message item count"));
    }
    Ok(count)
}

fn read_payload<'a>(r: &mut Reader<'a>, kind: Kind) -> Result<&'a [u8]> {
    let size = u32::read(r)? as usize;
    if size > kind.ceiling() {
        return Err(Error::Invalid("object frame ceiling"));
    }
    r.take(size)
}

fn reply_size(objects: &[Object], missing: &[Key], deferred: &[Key]) -> Result<usize> {
    let keys = objects.len() + missing.len() + deferred.len();
    if keys > REQUEST_KEYS {
        return Err(Error::Capacity("reply partition"));
    }
    let mut size = keyed_reply_base(keys);
    for object in objects {
        if object.bytes.len() > object.key.kind.ceiling() {
            return Err(Error::Invalid("object frame ceiling"));
        }
        size += OBJECT_LENGTH_BYTES + object.bytes.len();
    }
    if size > FRAME {
        return Err(Error::Capacity("wire frame"));
    }
    Ok(size)
}

impl Message {
    pub fn encode(&self) -> Result<Vec<u8>> {
        let mut out = Vec::new();
        match self {
            Self::Heads => out.push(0),
            Self::PeerAddrs { port, addresses } => {
                if addresses.len() > MAX_PEER_ADDRESSES {
                    return Err(Error::Capacity("peer addresses"));
                }
                out.push(7);
                out.extend(port.to_be_bytes());
                out.push(addresses.len() as u8);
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
            Self::Reply {
                objects,
                missing,
                deferred,
            } => {
                let size = reply_size(objects, missing, deferred)?;
                out.try_reserve_exact(size)
                    .map_err(|_| Error::Capacity("wire frame memory"))?;
                out.extend([3, objects.len() as u8]);
                for object in objects {
                    out.extend(key_bytes(object.key));
                    out.extend((object.bytes.len() as u32).to_be_bytes());
                    out.extend_from_slice(&object.bytes);
                }
                for keys in [missing, deferred] {
                    out.push(keys.len() as u8);
                    out.extend(keys.iter().flat_map(|&key| key_bytes(key)));
                }
            }
            Self::Busy => out.push(10),
            Self::Ping => out.push(12),
            Self::Pong => out.push(13),
        }
        Ok(out)
    }

    pub fn decode(bytes: &[u8]) -> Result<Self> {
        decode_with(bytes, FRAME, |r| {
            let tag = u8::read(r)?;
            if tag != 3 && bytes.len() > CONTROL {
                return Err(Error::Invalid("control frame ceiling"));
            }
            Ok(match tag {
                0 => Self::Heads,
                7 => {
                    let port = u16::read(r)?;
                    let count = read_count(r, MAX_PEER_ADDRESSES)?;
                    let mut addresses = Vec::with_capacity(count);
                    for _ in 0..count {
                        let ip = match u8::read(r)? {
                            4 => IpAddr::V4(Ipv4Addr::from(<[u8; 4]>::read(r)?)),
                            6 => {
                                let ip = Ipv6Addr::from(<[u8; 16]>::read(r)?);
                                if ip.to_ipv4_mapped().is_some() {
                                    return Err(Error::Invalid("mapped IPv6 peer address"));
                                }
                                IpAddr::V6(ip)
                            }
                            _ => return Err(Error::Invalid("peer address family")),
                        };
                        let port = u16::read(r)?;
                        if port == 0 {
                            return Err(Error::Invalid("peer address port"));
                        }
                        addresses.push(SocketAddr::new(ip, port));
                    }
                    Self::PeerAddrs { port, addresses }
                }
                1 | 8 => {
                    let count = read_count(r, MAX_TIPS)?;
                    let tips = (0..count).map(|_| Id::read(r)).collect::<Result<_>>()?;
                    if tag == 1 {
                        Self::Tips(tips)
                    } else {
                        Self::Notice(tips)
                    }
                }
                2 => {
                    let count = read_count(r, REQUEST_KEYS)?;
                    let keys = (0..count)
                        .map(|_| read_key(r))
                        .collect::<Result<Vec<_>>>()?;
                    check_request_keys(&keys)?;
                    Self::Get(keys)
                }
                3 => {
                    let count = read_count(r, REQUEST_KEYS)?;
                    let mut objects = Vec::with_capacity(count);
                    for _ in 0..count {
                        let key = read_key(r)?;
                        let bytes = read_payload(r, key.kind)?.into();
                        objects.push(Object { key, bytes });
                    }
                    let missing_count = read_count(r, REQUEST_KEYS - count)?;
                    let missing = (0..missing_count)
                        .map(|_| read_key(r))
                        .collect::<Result<_>>()?;
                    let deferred_count = read_count(r, REQUEST_KEYS - count - missing_count)?;
                    let deferred = (0..deferred_count)
                        .map(|_| read_key(r))
                        .collect::<Result<_>>()?;
                    Self::Reply {
                        objects,
                        missing,
                        deferred,
                    }
                }
                4 => Self::GetLineage(Id::read(r)?),
                10 => Self::Busy,
                12 => Self::Ping,
                13 => Self::Pong,
                _ => return Err(Error::Invalid("message tag")),
            })
        })
    }

    pub(super) fn validate_reply(&self, request: &Message) -> Result<()> {
        match (request, self) {
            (Self::Heads | Self::Get(_) | Self::GetLineage(_), Self::Busy) => Ok(()),
            (Self::Heads, Self::Tips(_)) => Ok(()),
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
                Self::GetLineage(head),
                Self::Reply {
                    objects,
                    missing,
                    deferred,
                },
            ) => {
                let requested = Key::new(Kind::Core, *head);
                if objects.is_empty() {
                    return match (missing.as_slice(), deferred.as_slice()) {
                        ([key], []) | ([], [key]) if *key == requested => Ok(()),
                        _ => Err(Error::Invalid("empty lineage reply")),
                    };
                }
                if objects.len() > LINEAGE_CORES || !missing.is_empty() || !deferred.is_empty() {
                    return Err(Error::Invalid("lineage reply count"));
                }
                let mut next = Some(requested);
                let mut seen = BTreeSet::new();
                for object in objects {
                    if Some(object.key) != next || !seen.insert(object.key) {
                        return Err(Error::Invalid("lineage reply order"));
                    }
                    next = core_parent(object.key, &object.bytes)?;
                }
                Ok(())
            }
            _ => Err(Error::Invalid("unexpected message role")),
        }
    }

    pub(super) fn validate_request(&self) -> Result<()> {
        match self {
            Self::Heads | Self::GetLineage(_) => Ok(()),
            Self::Get(keys) => check_request_keys(keys),
            _ => Err(Error::Invalid("request role")),
        }
    }

    pub(super) fn response_ceiling(&self) -> Result<usize> {
        Ok(match self {
            Self::Heads => 2 + MAX_TIPS * 32,
            Self::Get(keys) => get_reply_ceiling(keys)?,
            Self::GetLineage(_) => LINEAGE_REPLY_BYTES,
            _ => return Err(Error::Invalid("request role")),
        })
    }

    pub(super) fn is_bulk(&self) -> bool {
        matches!(self, Self::Get(_) | Self::GetLineage(_))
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

#[cfg(test)]
#[path = "wire_tests.rs"]
pub(super) mod tests;
