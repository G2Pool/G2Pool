use super::*;

#[test]
fn peer_discovery_retries_while_share_exchange_stays_available() {
    let (left, _left_keys, _left_wallet, _left_dir) = crate::node::tests::setup();
    let (right, _right_keys, _right_wallet, _right_dir) = crate::node::tests::setup();
    assert_eq!(left.profile.pool_id, right.profile.pool_id);
    let pool_id = left.profile.pool_id;
    let left = Arc::new(Mutex::new(left));
    let right = Arc::new(Mutex::new(right));
    let stop = Arc::new(AtomicBool::new(false));
    struct Servers(Arc<AtomicBool>, Vec<thread::JoinHandle<Result<()>>>);
    impl Drop for Servers {
        fn drop(&mut self) {
            self.0.store(true, std::sync::atomic::Ordering::Release);
            for handle in self.1.drain(..) {
                handle.join().unwrap().unwrap();
            }
        }
    }
    let mut servers = Servers(stop.clone(), Vec::new());
    let bind = "127.0.0.1:0".parse().unwrap();
    let mut start_peer = |node: &Arc<Mutex<Node>>| {
        servers.1.push(start(&[bind], node.clone(), stop.clone(), 4).unwrap());
        let port = lock(node).unwrap().transport.as_ref().unwrap().listen_port();
        SocketAddr::new(bind.ip(), port)
    };
    let left_address = start_peer(&left);
    let right_address = start_peer(&right);
    let alternate = "8.8.8.8:3417".parse().unwrap();
    let receiver = right.lock().unwrap();
    let mut busy_book = receiver.peers.write().unwrap();
    busy_book.seed(alternate).unwrap();
    busy_book.outcome(alternate, true, crate::unix_now_i64());

    let mut client = Client::new(right_address, pool_id);
    client.synchronize_turns(&left, &stop, 0).unwrap();
    let connection = client.generation.unwrap();
    assert_eq!(client.verified_connection(&left).unwrap(), Some(connection));
    let response = client.request(Message::Peers(left_address.port()), &stop).unwrap();
    assert_eq!(response.origin, Some(connection));
    assert!(matches!(response.message(), Message::Busy));
    let left_book = left.lock().unwrap().peers.clone();
    let learned = || {
        left_book.read().unwrap().targets(crate::unix_now_i64(), &[], OUTBOUND_PEERS, false)
            .contains(&alternate)
    };
    assert!(!learned());
    drop(busy_book);

    // The transport retries independently while the receiver's node is locked.
    let deadline = Instant::now() + Duration::from_secs(8);
    while !learned() && Instant::now() < deadline {
        thread::sleep(Duration::from_millis(25));
    }
    assert!(learned());
    let response = client.request(Message::Heads, &stop).unwrap();
    assert_eq!(response.origin, Some(connection));
    assert!(matches!(response.message(), Message::Tips(tips) if tips.is_empty()));
    drop(receiver);
}

#[test]
fn unowned_probes_leave_a_validation_slot_for_active_acquisitions() {
    let (mut node, _signer, _payments, _dir) = crate::node::tests::setup();
    let address = "127.0.0.1:3417".parse().unwrap();
    let active = [1; 32];
    let (turn, outcome) = node.take_turn(active).unwrap().unwrap().run();
    let EvaluationProgress::Missing(required) = node.finish_turn(turn, outcome).unwrap() else {
        panic!("expected an active acquisition waiting for its core");
    };
    let owned = node
        .reserve_download(active, address, vec![required])
        .unwrap()
        .unwrap();
    assert!(!owned.committed());
    let first_tip = [2; 32];
    let second_tip = [3; 32];
    let mut reserve_probe = |tip| {
        node.reserve_download(tip, address, vec![Key::new(Kind::Core, tip)])
            .unwrap()
            .unwrap()
    };
    let first = reserve_probe(first_tip);
    let second = reserve_probe(second_tip);
    // This fixture only reserves staging, before the bytes are decoded.
    let core = |tip| {
        vec![Object {
            key: Key::new(Kind::Core, tip),
            bytes: Arc::from([]),
        }]
    };

    let probe = node
        .prepare_download_stage(core(first_tip), first_tip, &first)
        .unwrap();
    assert!(matches!(
        node.prepare_download_stage(core(second_tip), second_tip, &second),
        Err(Error::Capacity("peer native work slots"))
    ));
    let reply = node
        .prepare_download_stage(core(active), active, &owned)
        .unwrap();
    assert!(node.take_turn(active).unwrap().is_none());
    assert!(node.prepare_local_stage(core(active)).is_ok());

    drop(reply);
    let turn = node.take_turn(active).unwrap().unwrap();
    drop(probe);
    assert!(node
        .prepare_download_stage(core(second_tip), second_tip, &second)
        .is_ok());
    drop(turn);
}

#[test]
fn evicted_acquisition_cannot_stage_a_late_download_reply() {
    use crate::objects::Source;
    let (mut node, _signer, _payments, _dir) = crate::node::tests::setup();
    let address = "127.0.0.1:3417".parse().unwrap();
    for n in 1..=7u8 {
        let tip = [n; 32];
        let turn = node.take_turn(tip).unwrap().unwrap();
        let (turn, result) = turn.run();
        node.finish_turn(turn, result).unwrap();
    }
    let lease = node
        .reserve_download([1; 32], address, vec![Key::new(Kind::Core, [1; 32])])
        .unwrap()
        .unwrap();
    let turn = node.take_turn([99; 32]).unwrap().unwrap();
    let (turn, result) = turn.run();
    node.finish_turn(turn, result).unwrap();
    assert!(matches!(
        node.check_download([1; 32], &lease),
        Err(Error::Cancelled)
    ));
    let node = Arc::new(Mutex::new(node));
    let object = Object::content(&crate::codec::Inventory {
        owner: [2; 33],
        epoch: crate::codec::Anchor {
            height: 0,
            hash: [0; 32],
        },
        pages: [[0; 32]; crate::codec::COUPON_LEAVES_PER_ROW],
    })
    .unwrap();
    let key = object.key;
    assert!(matches!(
        stage_download(&node, vec![object], ([1; 32], &lease)),
        Err(Error::Cancelled)
    ));
    assert!(matches!(
        lock(&node).unwrap().store.read(key),
        Err(Error::Unavailable(_))
    ));
}
