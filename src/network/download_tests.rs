use super::*;
use crate::objects::Kind;
#[test]
fn duplicate_requests_are_shared_and_missing_is_source_specific() {
    let state = Arc::new(Mutex::new(Downloads::default()));
    let key = Key::new(Kind::CouponPage, [7; 32]);
    let a = "8.8.8.8:3417".parse().unwrap();
    let b = "9.9.9.9:3417".parse().unwrap();
    let lease = Downloads::reserve(&state, a, vec![key], true).unwrap();
    assert!(Downloads::reserve(&state, b, vec![key], true).is_none());
    lease.absent(&[key]);
    drop(lease);
    assert!(Downloads::reserve(&state, a, vec![key], true).is_none());
    assert!(Downloads::reserve(&state, b, vec![key], true).is_some());
    assert!(state.lock().unwrap().active.is_empty());
}

#[test]
fn each_provider_keeps_room_for_its_own_cooldowns() {
    let state = Arc::new(Mutex::new(Downloads::default()));
    let first = "192.0.2.1:3417".parse().unwrap();
    let second = "192.0.2.2:3417".parse().unwrap();
    let third = "192.0.2.3:3417".parse().unwrap();

    for n in 0..512u16 {
        let mut id = [0; 32];
        id[..2].copy_from_slice(&n.to_be_bytes());
        let key = Key::new(Kind::Core, id);
        let lease = Downloads::reserve(&state, first, vec![key], true).unwrap();
        lease.absent(&[key]);
    }
    assert_eq!(
        state.lock().unwrap().cooldowns[&first].len(),
        COOLDOWN_KEYS_PER_PEER
    );
    let waiting = Key::new(Kind::CouponPage, [7; 32]);
    let lease = Downloads::reserve(&state, second, vec![waiting], true).unwrap();
    lease.absent(&[waiting]);
    drop(lease);
    assert!(Downloads::reserve(&state, second, vec![waiting], true).is_none());
    assert!(Downloads::reserve(&state, third, vec![waiting], true).is_some());
}

#[test]
fn speculative_capacity_cannot_exclude_committed_work_or_its_keys() {
    let state = Arc::new(Mutex::new(Downloads::default()));
    let mut probes = Vec::new();
    for n in 0..=255u8 {
        let peer = format!("192.0.2.{n}:3417").parse().unwrap();
        probes.push(
            Downloads::reserve(&state, peer, vec![Key::new(Kind::Core, [n; 32])], false).unwrap(),
        );
    }
    assert_eq!(state.lock().unwrap().speculative.len(), 256);
    let peer = "198.51.100.1:3417".parse().unwrap();
    assert!(
        Downloads::reserve(&state, peer, vec![Key::new(Kind::Core, [255; 32])], false).is_none()
    );
    let shared = Key::new(Kind::Core, [0; 32]);
    let committed = Downloads::reserve(&state, peer, vec![shared], true).unwrap();
    assert!(Downloads::reserve(&state, peer, vec![shared], false).is_none());
    drop(probes);
    assert!(state.lock().unwrap().active.contains_key(&shared));
    drop(committed);
    assert!(state.lock().unwrap().active.is_empty());
    assert!(state.lock().unwrap().speculative.is_empty());
}

#[test]
fn speculative_quota_is_provider_specific_and_released_by_its_lease() {
    let state = Arc::new(Mutex::new(Downloads::default()));
    let a = "192.0.2.1:3417".parse().unwrap();
    let b = "192.0.2.2:3417".parse().unwrap();
    let keys: Vec<_> = (0..4).map(|n| Key::new(Kind::Core, [n; 32])).collect();
    let first = Downloads::reserve(&state, a, keys.clone(), false).unwrap();
    assert!(Downloads::reserve(&state, a, vec![Key::new(Kind::Core, [9; 32])], false).is_none());
    let second = Downloads::reserve(&state, b, keys.clone(), false).unwrap();
    drop(first);
    assert_eq!(state.lock().unwrap().speculative.len(), 4);
    assert!(Downloads::reserve(&state, a, keys, false).is_some());
    drop(second);
    assert!(state.lock().unwrap().speculative.is_empty());
}

#[test]
fn stalled_committed_key_allows_only_one_independent_alternate() {
    let state = Arc::new(Mutex::new(Downloads::default()));
    let key = Key::new(Kind::CouponPage, [99; 32]);
    let a = "192.0.2.1:3417".parse().unwrap();
    let b = "192.0.2.2:3417".parse().unwrap();
    let c = "192.0.2.3:3417".parse().unwrap();
    let first = Downloads::reserve(&state, a, vec![key], true).unwrap();
    assert!(Downloads::reserve(&state, b, vec![key], true).is_none());
    std::thread::sleep(Duration::from_millis(2100));
    let alternate = Downloads::reserve(&state, b, vec![key], true)
        .expect("stalled provider must not monopolize committed key");
    assert!(Downloads::reserve(&state, c, vec![key], true).is_none());
    assert!(Downloads::reserve(&state, a, vec![key], true).is_none());
    drop(first);
    assert!(
        Downloads::reserve(&state, b, vec![key], true).is_none(),
        "old owner drop cannot release alternate"
    );
    drop(alternate);
    assert!(Downloads::reserve(&state, c, vec![key], true).is_some());
}

#[test]
fn saturation_leaves_room_for_one_stalled_lineage_retry() {
    let state = Arc::new(Mutex::new(Downloads::default()));
    let key = |n| Key::new(Kind::Core, [n; 32]);
    let a = "192.0.2.1:3417".parse().unwrap();
    let b = "192.0.2.2:3417".parse().unwrap();
    assert!(Downloads::reserve(&state, a, vec![], true).is_none());
    assert!(Downloads::reserve(&state, a, vec![key(0), key(0)], true).is_none());
    let primary = Downloads::reserve_lineage(&state, a, key(0)).unwrap();
    let full: Vec<_> = (1..PRIMARY_KEYS / LINEAGE_CORES)
        .map(|n| {
            let peer = format!("198.51.100.{n}:3417").parse().unwrap();
            Downloads::reserve_lineage(&state, peer, key(n as u8)).unwrap()
        })
        .collect();
    assert!(Downloads::reserve(&state, b, vec![key(99)], true).is_none());
    assert!(Downloads::reserve_lineage(&state, b, key(0)).is_none());
    for providers in state.lock().unwrap().active.values_mut() {
        for flight in providers.values_mut() {
            flight.started = Instant::now() - ALTERNATE_AFTER;
        }
    }
    let alternate = Downloads::reserve_lineage(&state, b, key(0)).unwrap();
    let spare = "192.0.2.3:3417".parse().unwrap();
    assert!(Downloads::reserve_lineage(&state, spare, key(1)).is_none());
    drop(primary);
    assert_eq!(state.lock().unwrap().active[&key(0)].len(), 1);
    assert!(Downloads::reserve_lineage(&state, spare, key(1)).is_some());
    drop(alternate);
    assert!(Downloads::reserve_lineage(&state, a, key(99)).is_some());
    drop(full);
    assert!(state.lock().unwrap().active.is_empty());
}

#[test]
fn saturated_retries_leave_room_for_other_blocking_keys() {
    let state = Arc::new(Mutex::new(Downloads::default()));
    let core = |n| Key::new(Kind::Core, [n; 32]);
    let origin = |n| format!("192.0.2.{n}:3417").parse().unwrap();
    let _lineage = Downloads::reserve_lineage(&state, origin(1), core(1)).unwrap();
    let batches: Vec<_> = (2..=5)
        .map(|n| {
            let keys = (0..COMMITTED_KEYS_PER_PROVIDER)
                .map(|i| {
                    let id = (n * COMMITTED_KEYS_PER_PROVIDER + i) as u8;
                    Key::new(Kind::CouponPage, [id; 32])
                })
                .collect::<Vec<_>>();
            Downloads::reserve(&state, origin(n), keys, true).unwrap()
        })
        .collect();
    for providers in state.lock().unwrap().active.values_mut() {
        for flight in providers.values_mut() {
            flight.started = Instant::now() - ALTERNATE_AFTER;
        }
    }

    let required = batches[0].required();
    let retry = Downloads::reserve(&state, origin(6), vec![required, core(6)], true).unwrap();
    assert_eq!(retry.keys(), &[required]);
    let lineage = Downloads::reserve_lineage(&state, origin(7), core(1)).unwrap();
    assert_eq!(lineage.keys(), &[core(1)]);
    assert!(!lineage.lineage);
    assert!(Downloads::reserve(&state, origin(8), vec![core(8)], true).is_none());
}

#[test]
fn committed_provider_share_leaves_room_for_other_providers() {
    let state = Arc::new(Mutex::new(Downloads::default()));
    let a = "192.0.2.1:3417".parse().unwrap();
    let b = "192.0.2.2:3417".parse().unwrap();
    let keys: Vec<_> = (0..16)
        .map(|n| Key::new(Kind::CouponPage, [n; 32]))
        .collect();
    let first = Downloads::reserve(&state, a, keys, true).unwrap();
    assert!(
        Downloads::reserve(&state, a, vec![Key::new(Kind::CouponPage, [17; 32])], true).is_none(),
        "one provider cannot monopolize the committed table"
    );
    let honest =
        Downloads::reserve(&state, b, vec![Key::new(Kind::CouponPage, [18; 32])], true).unwrap();
    drop(first);
    assert!(
        Downloads::reserve(&state, a, vec![Key::new(Kind::CouponPage, [17; 32])], true).is_some()
    );
    drop(honest);
}

#[test]
fn committed_batch_keeps_the_required_key_and_fits_remaining_provider_slots() {
    let state = Arc::new(Mutex::new(Downloads::default()));
    let address = "192.0.2.1:3417".parse().unwrap();
    let keys: Vec<_> = (0..20)
        .map(|n| Key::new(Kind::CouponPage, [n; 32]))
        .collect();
    let _active = Downloads::reserve(&state, address, keys[..14].to_vec(), true).unwrap();
    assert!(Downloads::reserve(&state, address, vec![keys[0], keys[16]], true).is_none());
    let batch = Downloads::reserve(
        &state,
        address,
        vec![keys[14], keys[0], keys[15], keys[16]],
        true,
    )
    .unwrap();
    assert_eq!(batch.keys(), &keys[14..16]);
    assert!(Downloads::reserve(&state, address, vec![keys[16]], true).is_none());
}

#[test]
fn another_provider_fills_a_frame_from_dependencies_beyond_the_first_batch() {
    let state = Arc::new(Mutex::new(Downloads::default()));
    let a = "192.0.2.1:3417".parse().unwrap();
    let b = "192.0.2.2:3417".parse().unwrap();
    let keys: Vec<_> = (0..32)
        .map(|n| Key::new(Kind::Transaction, [n; 32]))
        .collect();
    let first = Downloads::reserve(&state, a, keys.clone(), true).unwrap();
    let second = Downloads::reserve(&state, b, keys.clone(), true).unwrap();
    assert_eq!(first.keys(), &keys[..11]);
    assert_eq!(second.keys(), &keys[11..22]);
    for lease in [&first, &second] {
        assert!(crate::network::Message::Get(lease.keys().to_vec())
            .response_ceiling()
            .is_ok());
    }
    drop(second);
    // A full reply can be on the wire long after a second source is
    // allowed to retry its blocking key. Use the rest of the frame for new
    // bodies so that the two connections still make independent progress.
    for providers in state.lock().unwrap().active.values_mut() {
        providers.get_mut(&a).unwrap().started = Instant::now() - ALTERNATE_AFTER;
    }
    let second = Downloads::reserve(&state, b, keys.clone(), true).unwrap();
    assert_eq!(second.keys()[0], first.required());
    assert_eq!(second.keys()[1..], keys[11..21]);
    assert!(crate::network::Message::Get(second.keys().to_vec())
        .response_ceiling()
        .is_ok());
    drop((first, second));

    let first = Downloads::reserve(&state, a, vec![keys[0]], true).unwrap();
    first.absent(first.keys());
    drop(first);
    let supplemental = Downloads::reserve(&state, a, keys.clone(), true)
        .expect("a partial provider can still supply other dependencies");
    assert_eq!(supplemental.required(), keys[0]);
    assert_eq!(supplemental.keys(), &keys[1..12]);
    let next = Downloads::reserve(&state, b, keys, true).unwrap();
    assert_eq!(next.keys()[0].id, [0; 32]);
    assert!(!next
        .keys()
        .iter()
        .any(|key| supplemental.keys().contains(key)));
}

#[test]
fn keyed_replies_limit_batches_and_transfer_a_large_transaction_individually() {
    use crate::{
        codec::{Blob, TxOnly},
        network::{Message, Serving},
        storage::Object,
    };

    let (mut node, _, _, _dir) = crate::node::tests::setup();
    let transaction = |byte, len| {
        Object::content(&TxOnly {
            native: Blob(vec![byte; len]),
        })
        .unwrap()
    };
    let [large, half, spill, small] = [
        transaction(1, 2 * BULK_BATCH_BYTES),
        transaction(2, BULK_BATCH_BYTES / 2),
        transaction(3, BULK_BATCH_BYTES / 2),
        transaction(4, 64),
    ];
    let keys = vec![large.key, half.key, spill.key, small.key];
    let served = [half.key, small.key];
    let skipped = [large.key, spill.key];
    node.store.stage(&[large.clone(), half, spill, small]).unwrap();

    let downloads = Arc::new(Mutex::new(Downloads::default()));
    let address = "192.0.2.1:3417".parse().unwrap();
    let lease = Downloads::reserve(&downloads, address, keys, true).unwrap();
    let request = Message::Get(lease.keys().to_vec());
    let serving = Serving::new(&node);
    let reply = serving.serve_bulk(request.clone()).unwrap();
    reply.validate_reply(&request).unwrap();
    assert!(reply.encode().unwrap().len() <= BULK_BATCH_BYTES);
    let Message::Reply { objects, deferred, .. } = reply else {
        panic!("expected a keyed reply");
    };
    assert!(objects.iter().map(|object| object.key).eq(served));
    assert_eq!(deferred, skipped);

    let request = Message::Get(vec![lease.oversized_retry(&deferred).unwrap()]);
    let encoded = serving.serve_bulk(request.clone()).unwrap().encode().unwrap();
    assert!(encoded.len() > BULK_BATCH_BYTES && encoded.len() <= FRAME);
    let reply = Message::decode(&encoded).unwrap();
    reply.validate_reply(&request).unwrap();
    assert!(matches!(reply, Message::Reply { objects, .. }
        if objects.len() == 1 && objects[0].key == large.key && objects[0].bytes == large.bytes));
}

#[test]
fn core_batches_fit_the_bulk_frame_budget() {
    use crate::network::Message;

    for request in [Message::GetLineage([0; 32]), Message::GetContinuation(vec![[0; 32]])] {
        assert!(request.response_ceiling().unwrap() <= BULK_BATCH_BYTES);
    }
}

#[test]
fn lineage_reserves_its_full_reply_capacity() {
    let state = Arc::new(Mutex::new(Downloads::default()));
    let address = "192.0.2.1:3417".parse().unwrap();
    let alternate = "192.0.2.2:3417".parse().unwrap();
    let first = Key::new(Kind::Core, [0; 32]);
    let lineage = Downloads::reserve_lineage(&state, address, first).unwrap();
    let key = Key::new(Kind::Core, [99; 32]);
    assert!(Downloads::reserve(&state, address, vec![key], true).is_none());
    assert!(Downloads::reserve(&state, alternate, vec![key], true).is_some());
    drop(lineage);
    assert!(Downloads::reserve(&state, address, vec![key], true).is_some());
}

#[test]
fn continuation_reserves_the_entire_batch_separately_from_committed_work() {
    let state = Arc::new(Mutex::new(Downloads::default()));
    let first = Key::new(Kind::Core, [0; 32]);
    let other = Key::new(Kind::Core, [99; 32]);
    let peers = (1..=SPECULATIVE_KEYS / CONTINUATION_CORES + 1)
        .map(|n| format!("192.0.2.{n}:3417").parse().unwrap())
        .collect::<Vec<_>>();
    let leases: Vec<_> = peers[..peers.len() - 1]
        .iter()
        .map(|peer| Downloads::reserve_continuation(&state, *peer, first).unwrap())
        .collect();
    assert!(Downloads::reserve_continuation(&state, peers[0], other).is_none());
    assert!(Downloads::reserve(&state, peers[0], vec![other], false).is_none());
    assert!(Downloads::reserve_continuation(&state, *peers.last().unwrap(), first).is_none());
    assert!(Downloads::reserve_lineage(&state, peers[0], other).is_some());
    drop(leases);
    assert!(Downloads::reserve_continuation(&state, peers[0], first).is_some());
}

#[test]
fn committed_share_counts_alternates_against_the_provider_limit() {
    let keys: Vec<_> = (0..65)
        .map(|n| Key::new(Kind::CouponPage, [n; 32]))
        .collect();
    let state = Arc::new(Mutex::new(Downloads::default()));
    let a = "192.0.2.1:3417".parse().unwrap();
    let b = "192.0.2.2:3417".parse().unwrap();
    let primary = Downloads::reserve(&state, a, keys[..16].to_vec(), true).unwrap();
    for providers in state.lock().unwrap().active.values_mut() {
        providers.get_mut(&a).unwrap().started = Instant::now() - ALTERNATE_AFTER;
    }
    let alternate = Downloads::reserve(&state, b, keys[..31].to_vec(), true).unwrap();
    assert_eq!(alternate.keys()[0], primary.required());
    assert_eq!(alternate.keys()[1..], keys[16..31]);
    assert!(Downloads::reserve(&state, b, vec![keys[31]], true).is_none());
    drop(primary);
    assert!(
        Downloads::reserve(&state, b, vec![keys[31]], true).is_none(),
        "primary drop must not release alternate's share"
    );
    drop(alternate);
    assert!(Downloads::reserve(&state, b, vec![keys[31]], true).is_some());
}
