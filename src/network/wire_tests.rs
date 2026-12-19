use super::*;
use crate::codec::Job;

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
    assert!(Message::Notice(vec![]).validate_reply(&request).is_err());
}

#[test]
fn lineage_reply_accepts_only_a_linked_prefix_from_the_requested_core() {
    use super::super::download::BULK_BATCH_BYTES;
    use crate::codec::{encode, hash, Anchor, Blob, List};
    assert!(Message::GetLineage([0; 32]).response_ceiling().unwrap() <= BULK_BATCH_BYTES);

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
}
#[test]
fn addresses_use_canonical_binary_entries() {
    use std::net::SocketAddrV6;

    let ipv4: SocketAddr = "192.0.2.1:3417".parse().unwrap();
    let ipv6: SocketAddr = "[2001:db8::1]:3417".parse().unwrap();
    let mapped: SocketAddr = "[::ffff:192.0.2.1]:3417".parse().unwrap();
    let scoped = SocketAddrV6::new("2001:db8::1".parse().unwrap(), 3417, 1, 2).into();
    let peer_addrs = |addresses| Message::PeerAddrs {
        port: 3417,
        addresses,
    };
    let bytes = peer_addrs(vec![ipv4, ipv6]).encode().unwrap();
    assert_eq!(bytes, peer_addrs(vec![mapped, scoped]).encode().unwrap());
    let decoded = Message::decode(&bytes).unwrap();
    assert!(
        matches!(&decoded, Message::PeerAddrs { port: 3417, addresses } if *addresses == [ipv4, ipv6])
    );
    assert!(decoded.response_ceiling().is_err());
    assert!(decoded.validate_request().is_err());
    assert!(decoded.validate_reply(&Message::Heads).is_err());
    assert_eq!(
        peer_addrs(vec![ipv6; MAX_PEER_ADDRESSES])
            .encode()
            .unwrap()
            .len(),
        4 + MAX_PEER_ADDRESSES * 19
    );

    let mut mapped_wire = vec![7, 0, 0, 1, 6];
    mapped_wire.extend("::ffff:192.0.2.1".parse::<Ipv6Addr>().unwrap().octets());
    mapped_wire.extend([0, 1]);
    for invalid in [
        mapped_wire,
        vec![7, 0, 0, 1, 5, 192, 0, 2, 1, 0, 1],
        vec![7, 0, 0, 1, 4, 192, 0, 2, 1, 0],
        vec![7, 0, 0, 1, 4, 192, 0, 2, 1, 0, 0],
        vec![7, 0, 0, (MAX_PEER_ADDRESSES + 1) as u8],
    ] {
        assert!(Message::decode(&invalid).is_err());
    }
    for address in ["192.0.2.1:0", "[2001:db8::1]:0"] {
        assert!(peer_addrs(vec![address.parse().unwrap()]).encode().is_err());
    }
}
