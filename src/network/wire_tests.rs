use super::*;

pub(in crate::network) fn share_push_fixture(hidden_outputs: usize, finder_padding: usize) -> Message {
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
        anchor: anchor.clone(),
        timestamp: 1,
        parent: Parent::Root(anchor),
        account: [0; 33],
        inventory: [0; 32],
        inventory_revision: 0,
        difficulty: 1,
        uncles: List(vec![]),
        tx_offset: [0; 32],
        transaction_only: [0; 32],
        reward_append: reward_append.key.id,
        finder_value: 0,
        finder_reward: finder.key.id,
    };
    let core = Core {
        header: Blob(vec![8]),
        job: Blob(encode(&job).unwrap()),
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

pub(in crate::network) fn largest_share_push() -> Message {
    let base = share_push_fixture(110, 0).encode().unwrap().len();
    share_push_fixture(110, super::super::transport::CONTROL - base)
}

#[test]
fn share_push_round_trips_as_a_control_request_with_an_ack() {
    let message = share_push_fixture(0, 16);
    let bytes = message.encode().unwrap();
    assert_eq!(bytes[0], 11);
    assert!(!message.is_bulk());
    assert_eq!(message.request_size().unwrap(), bytes.len());
    let decoded = Message::decode(&bytes).unwrap();
    assert!(matches!(decoded, Message::SharePush { .. }));
    assert_eq!(decoded.encode().unwrap(), bytes);
    assert!(message.accepts_tag(Message::Ack.encode().unwrap()[0]));
    Message::Ack.validate_reply(&message).unwrap();
}

#[test]
fn share_push_rejects_invalid_tip_lists_keys_and_oversized_frames() {
    let message = share_push_fixture(0, 16);
    let Message::SharePush { core, finder, .. } = &message else {
        unreachable!();
    };
    let bytes = message.encode().unwrap();
    let core_offset = 2 + 32;
    let finder_offset = core_offset + OBJECT_HEADER_BYTES + core.bytes.len();
    let append_offset = finder_offset + OBJECT_HEADER_BYTES + finder.bytes.len();
    for (offset, value) in [
        (1, 0),
        (1, (MAX_TIPS + 1) as u8),
        (2, bytes[2] ^ 1),
        (core_offset, Kind::Finder as u8),
        (finder_offset, Kind::RewardAppend as u8),
        (append_offset, Kind::Finder as u8),
    ] {
        let mut invalid = bytes.clone();
        invalid[offset] = value;
        assert!(Message::decode(&invalid).is_err(), "byte {offset}");
    }

    let limit = super::super::transport::CONTROL;
    let bytes = largest_share_push().encode().unwrap();
    assert_eq!(bytes.len(), limit);
    assert!(matches!(
        Message::decode(&bytes),
        Ok(Message::SharePush { .. })
    ));

    // Construct the oversized frame directly so the receiver is tested even
    // when the sender rejects it before encoding.
    let Message::SharePush {
        tips,
        core,
        finder,
        reward_append,
    } = share_push_fixture(128, 0)
    else {
        unreachable!();
    };
    let mut oversized = vec![11, tips.len() as u8];
    oversized.extend(tips.iter().flatten());
    for object in [&core, &finder, &reward_append] {
        oversized.extend(key_bytes(object.key));
        oversized.extend((object.bytes.len() as u32).to_be_bytes());
        oversized.extend(object.bytes.iter());
    }
    assert!(oversized.len() > limit);
    assert!(Message::decode(&oversized).is_err());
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
    use crate::codec::{encode, hash, Anchor, Blob, List};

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
            tx_offset: [0; 32],
            transaction_only: [0; 32],
            reward_append: [0; 32],
            finder_value: 0,
            finder_reward: [0; 32],
        };
        Object::new(
            key,
            encode(&Core {
                header,
                job: Blob(encode(&job).unwrap()),
                signature: [0; 64],
                bind_nonce: 0,
                binding_path: List(vec![]),
            })
            .unwrap(),
        )
        .unwrap()
    };
    let root = object(0, Parent::Root(anchor.clone()));
    let child = object(1, Parent::Receipt(root.key.id));
    let other = object(2, Parent::Root(anchor.clone()));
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
        assert!(request.accepts_tag(bytes[0]));
        assert!(bytes.len() <= request.response_ceiling().unwrap());
        Message::decode(&bytes).unwrap().validate_reply(&request).unwrap();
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
    assert!(request.accepts_tag(bytes[0]));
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
    assert!(reply(ancestry.clone(), vec![]).validate_reply(&request).is_err());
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
    use crate::codec::Object as _;

    for (kind, count) in [
        (Kind::Transaction, 11),
        (Kind::RewardAppend, REQUEST_KEYS),
        (Kind::Core, REQUEST_KEYS),
    ] {
        let mut keys: Vec<_> = (0..count).map(|n| Key::new(kind, [n as u8; 32])).collect();
        let ceiling = get_reply_ceiling(&keys).unwrap();
        assert_eq!(ceiling, 4 + keys.len() * (37 + kind.ceiling()));
        assert!(ceiling <= FRAME);
        keys.push(Key::new(kind, [count as u8; 32]));
        assert!(get_reply_ceiling(&keys).is_err());
    }
    let lineage_ceiling = Message::GetLineage([0; 32]).response_ceiling().unwrap();
    assert_eq!(lineage_ceiling, 4 + LINEAGE_CORES * (37 + Core::MAX));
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
fn request_size_matches_wire_encoding_for_all_request_variants() {
    for message in [
        Message::Heads,
        Message::Peers(1234),
        Message::Notice(vec![[1; 32]; MAX_TIPS]),
        Message::GetLineage([1; 32]),
        Message::GetContinuation((0..CONTINUATION_PARENTS).map(|n| [n as u8; 32]).collect()),
        Message::Get(
            (0..REQUEST_KEYS)
                .map(|n| Key::new(Kind::CouponPage, [n as u8; 32]))
                .collect(),
        ),
    ] {
        assert_eq!(
            message.request_size().unwrap(),
            message.encode().unwrap().len()
        );
    }
}
