use super::*;
use crate::codec::Job;

pub(in crate::network) fn share_push_fixture(
    hidden_outputs: usize,
    finder_padding: usize,
) -> Message {
    use crate::codec::{encode, Anchor, Blob, List, Reward, RewardAppend};

    let finder = Object::content(&Reward {
        output: Blob(vec![4; finder_padding]),
        kernel: Blob(vec![5]),
    })
    .unwrap();
    let reward_append = Object::content(&RewardAppend {
        bitmap_root: [6; 32],
        output_slots: List(vec![0]),
        hidden_outputs: List(vec![[[7; 32]; 2]; hidden_outputs]),
        hidden_kernels: Blob(vec![0, 0]),
    })
    .unwrap();
    let anchor = Anchor {
        height: 0,
        hash: [0; 32],
    };
    let job = Job {
        pool_id: [0; 32],
        anchor,
        timestamp: 1,
        parent: Parent::Root,
        account: [0; 33],
        inventory: [0; 32],
        inventory_revision: 0,
        difficulty: 1,
        uncles: List(vec![]),
        transaction_only: [0; 32],
        reward_append: reward_append.key.id,
        finder_reward: finder.key.id,
    };
    let core = Core {
        header: Blob(vec![8]),
        job,
        signature: [0; 64],
        bind_nonce: 0,
        binding_path: List(vec![]),
    };
    let key = Key::new(Kind::Core, core.work_id());
    let core = Object::new(key, encode(&core).unwrap()).unwrap();
    Message::SharePush {
        tips: vec![key.id],
        core,
        finder,
        reward_append,
    }
}

#[test]
fn share_push_rejects_invalid_framing_and_mismatched_keys() {
    let message = share_push_fixture(0, 16);
    let Message::SharePush {
        core,
        finder,
        reward_append,
        ..
    } = &message
    else {
        unreachable!();
    };
    let bytes = message.encode().unwrap();
    let core_offset = 2 + 32;
    let finder_offset = core_offset + OBJECT_LENGTH_BYTES + core.bytes.len();
    for (offset, value) in [(1, 0), (1, (MAX_TIPS + 1) as u8), (2, bytes[2] ^ 1)] {
        let mut invalid = bytes.clone();
        invalid[offset] = value;
        assert!(Message::decode(&invalid).is_err(), "byte {offset}");
    }
    for (offset, kind) in [(core_offset, Kind::Core), (finder_offset, Kind::Finder)] {
        let mut invalid = bytes.clone();
        invalid[offset..offset + 4].copy_from_slice(&((kind.ceiling() + 1) as u32).to_be_bytes());
        assert!(Message::decode(&invalid).is_err());
    }
    let mut invalid = bytes.clone();
    invalid[core_offset..core_offset + 4]
        .copy_from_slice(&((core.bytes.len() + 1) as u32).to_be_bytes());
    assert!(Message::decode(&invalid).is_err());
    assert!(Message::decode(&bytes[..finder_offset + 3]).is_err());

    for kind in [Kind::Core, Kind::Finder, Kind::RewardAppend] {
        let mut bad = share_push_fixture(0, 16);
        let Message::SharePush {
            core,
            finder,
            reward_append,
            ..
        } = &mut bad
        else {
            unreachable!()
        };
        let object = match kind {
            Kind::Core => core,
            Kind::Finder => finder,
            Kind::RewardAppend => reward_append,
            _ => unreachable!(),
        };
        object.key.id[0] ^= 1;
        assert!(bad.validate_request().is_err());
        assert!(bad.encode().is_err());
    }

    // Payload identity verification stays in peer staging, not the socket reader.
    let mut mutated = bytes;
    let finder_payload = finder_offset + OBJECT_LENGTH_BYTES;
    let append_offset = finder_payload + finder.bytes.len();
    mutated[finder_payload + 4] ^= 1;
    mutated[append_offset] ^= 1;
    let Message::SharePush {
        finder: got_finder,
        reward_append: got_append,
        ..
    } = Message::decode(&mutated).unwrap()
    else {
        panic!("expected share push")
    };
    for (got, sent) in [(&got_finder, finder), (&got_append, reward_append)] {
        assert_eq!(got.key, sent.key);
        assert!(Key::checked(got.key.kind, got.key.id, &got.bytes).is_err());
    }
}

#[test]
fn replies_partition_the_exact_request_including_negative_results() {
    let a = Key::new(Kind::CouponPage, [1; 32]);
    let b = Key::new(Kind::CouponPage, [2; 32]);
    let request = Message::Get(vec![a, b]);
    for reply in [
        Message::Reply {
            objects: vec![],
            missing: vec![],
            deferred: vec![],
        },
        Message::Reply {
            objects: vec![],
            missing: vec![a, a],
            deferred: vec![b],
        },
        Message::Reply {
            objects: vec![],
            missing: vec![a],
            deferred: vec![Key::new(Kind::CouponPage, [3; 32])],
        },
    ] {
        assert!(reply.validate_reply(&request).is_err());
    }
    let reply = Message::Reply {
        objects: vec![],
        missing: vec![a],
        deferred: vec![b],
    };
    reply.validate_reply(&request).unwrap();
    Message::decode(&reply.encode().unwrap())
        .unwrap()
        .validate_reply(&request)
        .unwrap();
    assert!(Message::Ack.validate_reply(&request).is_err());
}

#[test]
fn lineage_reply_accepts_only_a_linked_prefix_from_the_requested_core() {
    use super::super::download::BULK_BATCH_BYTES;
    use crate::codec::{encode, hash, Anchor, Blob, List};
    for request in [Message::GetLineage([0; 32]), Message::GetContinuation(vec![[0; 32]])] {
        assert!(request.response_ceiling().unwrap() <= BULK_BATCH_BYTES);
    }

    let anchor = Anchor {
        height: 0,
        hash: [0; 32],
    };
    let object = |tag, parent| {
        let header = Blob(vec![tag]);
        let key = Key::new(Kind::Core, hash("WORK_ID", &header.0));
        let job = Job {
            pool_id: [0; 32],
            anchor: anchor.clone(),
            timestamp: 1,
            parent,
            account: [0; 33],
            inventory: [0; 32],
            inventory_revision: 0,
            difficulty: 1,
            uncles: List(vec![]),
            transaction_only: [0; 32],
            reward_append: [0; 32],
            finder_reward: [0; 32],
        };
        Object::new(
            key,
            encode(&Core {
                header,
                job,
                signature: [0; 64],
                bind_nonce: 0,
                binding_path: List(vec![]),
            })
            .unwrap(),
        )
        .unwrap()
    };
    let root = object(0, Parent::Root);
    let child = object(1, Parent::Receipt(root.key.id));
    let other = object(2, Parent::Root);
    let request = Message::GetLineage(child.key.id);
    let reply = |objects, missing| Message::Reply {
        objects,
        missing,
        deferred: vec![],
    };
    for reply in [
        reply(vec![child.clone(), root.clone()], vec![]),
        reply(vec![child.clone()], vec![]),
        reply(vec![], vec![child.key]),
    ] {
        Message::decode(&reply.encode().unwrap())
            .unwrap()
            .validate_reply(&request)
            .unwrap();
    }
    for reply in [
        reply(vec![root.clone()], vec![]),
        reply(vec![child.clone(), other.clone()], vec![]),
        reply(vec![child.clone(), root.clone(), other.clone()], vec![]),
        reply(vec![child.clone()], vec![child.key]),
        reply(vec![], vec![]),
    ] {
        assert!(reply.validate_reply(&request).is_err());
    }
    let grandchild = object(3, Parent::Receipt(child.key.id));
    let preferred = [7; 32];
    let request = Message::GetContinuation(vec![preferred, root.key.id]);
    for reply in [
        reply(vec![grandchild.clone(), child.clone()], vec![]),
        reply(vec![child.clone()], vec![]),
        Message::Tips(vec![]),
        Message::Tips(vec![grandchild.key.id]),
    ] {
        let bytes = reply.encode().unwrap();
        assert!(bytes.len() <= request.response_ceiling().unwrap());
        Message::decode(&bytes)
            .unwrap()
            .validate_reply(&request)
            .unwrap();
    }
    for reply in [
        reply(vec![grandchild.clone()], vec![]),
        reply(vec![grandchild, other], vec![]),
        reply(vec![child.clone(), root.clone()], vec![]),
        reply(vec![], vec![child.key]),
        reply(vec![], vec![Key::new(Kind::Core, preferred)]),
        Message::Tips(vec![child.key.id, root.key.id]),
    ] {
        assert!(reply.validate_reply(&request).is_err());
    }

    let mut ancestry = vec![root];
    for tag in 1..=LINEAGE_CORES {
        let parent = ancestry.last().unwrap().key.id;
        ancestry.push(object(tag as u8, Parent::Receipt(parent)));
    }
    ancestry.reverse();
    struct StoredCores<'a>(&'a [Object]);
    impl crate::objects::Source for StoredCores<'_> {
        fn read(&self, key: Key) -> Result<std::sync::Arc<[u8]>> {
            self.0
                .iter()
                .find(|object| object.key == key)
                .map(|object| object.bytes.clone())
                .ok_or(Error::Unavailable(key))
        }
    }
    let request = Message::GetLineage(ancestry[0].key.id);
    let batch = super::super::serve_lineage(&StoredCores(&ancestry), ancestry[0].key.id).unwrap();
    let bytes = batch.encode().unwrap();
    assert_eq!(
        bytes,
        reply(ancestry[..LINEAGE_CORES].to_vec(), vec![])
            .encode()
            .unwrap()
    );
    assert!(bytes.len() <= request.response_ceiling().unwrap());
    Message::decode(&bytes)
        .unwrap()
        .validate_reply(&request)
        .unwrap();
    assert!(reply(ancestry.clone(), vec![])
        .validate_reply(&request)
        .is_err());
    let root = ancestry.len() - 1;
    let request = Message::GetContinuation(vec![ancestry[root].key.id]);
    let first = root - CONTINUATION_CORES;
    let batch = reply(ancestry[first..root].to_vec(), vec![]);
    assert!(batch.encode().unwrap().len() <= request.response_ceiling().unwrap());
    batch.validate_reply(&request).unwrap();
    assert!(reply(ancestry[first - 1..root].to_vec(), vec![])
        .validate_reply(&request)
        .is_err());
}
#[test]
fn maximum_object_batches_include_envelope_overhead() {
    for (kind, count) in [
        (Kind::Transaction, 11),
        (Kind::RewardAppend, REQUEST_KEYS),
        (Kind::Core, REQUEST_KEYS),
    ] {
        let mut keys: Vec<_> = (0..count).map(|n| Key::new(kind, [n as u8; 32])).collect();
        let ceiling = get_reply_ceiling(&keys).unwrap();
        let objects = keys
            .iter()
            .map(|&key| Object {
                key,
                bytes: vec![0; key.kind.ceiling()].into(),
            })
            .collect();
        let batch = Message::Reply {
            objects,
            missing: vec![],
            deferred: vec![],
        };
        assert_eq!(batch.encode().unwrap().len(), ceiling);
        assert!(ceiling <= FRAME);
        keys.push(Key::new(kind, [count as u8; 32]));
        assert!(get_reply_ceiling(&keys).is_err());
    }
    let lineage_ceiling = Message::GetLineage([0; 32]).response_ceiling().unwrap();
    let objects = (0..LINEAGE_CORES)
        .map(|n| Object {
            key: Key::new(Kind::Core, [n as u8; 32]),
            bytes: vec![0; Kind::Core.ceiling()].into(),
        })
        .collect();
    let batch = Message::Reply {
        objects,
        missing: vec![],
        deferred: vec![],
    };
    assert_eq!(batch.encode().unwrap().len(), lineage_ceiling);
    assert!(lineage_ceiling <= FRAME);
}
#[test]
fn deterministic_wire_fuzz_never_panics_or_accepts_trailing_bytes() {
    let mut state = 17u64;
    for length in 0..2048 {
        let bytes: Vec<_> = (0..length)
            .map(|_| {
                state ^= state << 13;
                state ^= state >> 7;
                state ^= state << 17;
                state as u8
            })
            .collect();
        let _ = Message::decode(&bytes);
    }
    for message in [
        Message::Heads,
        Message::Peers(3417),
        Message::Peers(0),
        Message::Ack,
        Message::Busy,
        Message::Notice(vec![[1; 32]]),
    ] {
        let mut wire = message.encode().unwrap();
        Message::decode(&wire).unwrap();
        wire.push(0);
        assert!(Message::decode(&wire).is_err());
    }
}

#[test]
fn addresses_use_canonical_binary_entries() {
    use std::net::SocketAddrV6;

    let ipv4: SocketAddr = "192.0.2.1:3417".parse().unwrap();
    let ipv6: SocketAddr = "[2001:db8::1]:3417".parse().unwrap();
    let mapped: SocketAddr = "[::ffff:192.0.2.1]:3417".parse().unwrap();
    let scoped = SocketAddrV6::new("2001:db8::1".parse().unwrap(), 3417, 1, 2).into();
    let bytes = Message::Addresses(vec![ipv4, ipv6]).encode().unwrap();
    assert_eq!(
        bytes,
        Message::Addresses(vec![mapped, scoped]).encode().unwrap()
    );
    let decoded = Message::decode(&bytes).unwrap();
    assert!(matches!(&decoded, Message::Addresses(addresses) if *addresses == [ipv4, ipv6]));
    decoded.validate_reply(&Message::Peers(0)).unwrap();
    let ceiling = Message::Peers(0).response_ceiling().unwrap();
    assert_eq!(
        Message::Addresses(vec![ipv6; MAX_PEER_ADDRESSES])
            .encode()
            .unwrap()
            .len(),
        ceiling
    );

    let mut mapped_wire = vec![7, 1, 6];
    mapped_wire.extend("::ffff:192.0.2.1".parse::<Ipv6Addr>().unwrap().octets());
    mapped_wire.extend([0, 1]);
    for invalid in [
        mapped_wire,
        vec![7, 1, 5, 192, 0, 2, 1, 0, 1],
        vec![7, 1, 4, 192, 0, 2, 1, 0],
        vec![7, 1, 4, 192, 0, 2, 1, 0, 0],
        vec![7, (MAX_PEER_ADDRESSES + 1) as u8],
    ] {
        assert!(Message::decode(&invalid).is_err());
    }
    for address in ["192.0.2.1:0", "[2001:db8::1]:0"] {
        assert!(Message::Addresses(vec![address.parse().unwrap()])
            .encode()
            .is_err());
    }
}
