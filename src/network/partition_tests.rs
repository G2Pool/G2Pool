use super::*;
use crate::{
    codec::Parent,
    limits::Limits,
    storage::{StorageLimits, Store},
};

struct Link {
    stop: Arc<AtomicBool>,
    workers: Vec<thread::JoinHandle<Result<()>>>,
}
impl Link {
    fn new() -> Self {
        Self {
            stop: Arc::new(AtomicBool::new(false)),
            workers: vec![],
        }
    }
    fn listen(&mut self, node: &Arc<Mutex<Node>>) -> SocketAddr {
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let address = listener.local_addr().unwrap();
        drop(listener);
        self.workers.push(
            start(
                &[address],
                node.clone(),
                self.stop.clone(),
                4,
            )
            .unwrap(),
        );
        address
    }
}
impl Drop for Link {
    fn drop(&mut self) {
        self.stop.store(true, std::sync::atomic::Ordering::Release);
        for worker in self.workers.drain(..) {
            worker.join().unwrap().unwrap();
        }
    }
}

#[test]
fn serving_worker_returns_linked_lineage_over_transport() {
    let (mut donor, signer, wallet, _donor_dir) = crate::node::tests::setup();
    let parent = crate::node::tests::share(&mut donor, &signer, &wallet).0;
    let tip = crate::node::tests::share(&mut donor, &signer, &wallet).0;
    let (target, _, _, _target_dir) = crate::node::tests::setup();
    let pool_id = donor.profile.pool_id;
    let donor = Arc::new(Mutex::new(donor));
    let target = Arc::new(Mutex::new(target));
    let mut link = Link::new();
    let address = link.listen(&donor);
    link.listen(&target);
    let mut client = Client::new(address, pool_id);
    client.handle = lock(&target).unwrap().transport.clone();
    let packet = client.request(Message::GetLineage(tip), &link.stop).unwrap();
    let Message::Reply {
        objects,
        missing,
        deferred,
    } = packet.message()
    else {
        panic!("expected linked cores");
    };
    assert!(missing.is_empty() && deferred.is_empty());
    assert_eq!(
        objects.iter().map(|object| object.key.id).collect::<Vec<_>>(),
        [tip, parent]
    );
}

#[test]
fn a_cold_node_follows_a_moving_branch_from_an_independent_root() {
    use crate::{node::tests, wallet::payments::{tests::Offline, Payments}};
    use grin_core::core::Transaction;

    let initial = 40;
    let receipts = 12;
    let (mut donor, signer, wallet, dir) = tests::setup_with_difficulty(Some(163_840));
    donor.profile.set_receipt_windows(32);
    let profile = donor.profile.clone();
    let chain = donor.chain.clone();
    donor
        .store
        .attach_native(chain.clone(), profile.clone())
        .unwrap();
    let open = |name: &str, account| {
        let mut store = Store::open(
            &dir.path().join(name),
            profile.pool_id,
            StorageLimits::default(),
        )
        .unwrap();
        store.bind_wallet(account).unwrap();
        Node::start(
            chain.clone(),
            profile.clone(),
            store,
            Limits::default(),
            tests::synchronized(),
        )
        .unwrap()
    };
    let other_wallet = Payments::create(&dir.path().join("other-wallet"), Offline).unwrap();
    let other_signer = other_wallet.signer().unwrap();
    let mut other = open("other-root", other_signer.account());
    let target = Arc::new(Mutex::new(open("cold", other_signer.account())));
    let stamp = chain.genesis().timestamp.timestamp() + 60;
    let (incumbent, first) = tests::share_at(&mut other, &other_signer, &other_wallet, Some(stamp));
    assert_eq!(first.job.difficulty, initial);
    synchronize_over_loopback(other, &target, incumbent);
    assert_eq!(
        lock(&target).unwrap().parent().unwrap(),
        Parent::Receipt(incumbent)
    );

    // Mine the branch up front and advertise progressively newer tips
    // while the receiver is acquiring it.
    let mut tips = Vec::with_capacity(receipts);
    for index in 0..receipts {
        let time = stamp + (10 * index / receipts) as i64;
        let (tip, prepared) = tests::share_at(&mut donor, &signer, &wallet, Some(time));
        if let Some(previous) = tips.last() {
            assert_eq!(prepared.job.parent, Parent::Receipt(*previous));
        } else {
            assert_ne!(tip, incumbent);
            assert_eq!(prepared.job.parent, Parent::Root);
        }
        match index {
            0 | 1 => assert_eq!(prepared.job.difficulty, initial),
            2 => assert_eq!(prepared.job.difficulty, initial + 9 * initial / 41),
            _ => {}
        }
        tips.push(tip);
    }
    let first_advertised = tips[receipts / 2 - 1];
    let middle_advertised = tips[3 * receipts / 4 - 1];
    let tip = *tips.last().unwrap();
    let anchor = donor.view().unwrap().head;
    let payout = donor
        .verified_facts(&anchor)
        .unwrap()
        .zero_fee_payout()
        .unwrap()
        .clone();
    let published = donor.published.clone();
    published.write().unwrap().heads = vec![first_advertised];
    let donor = Arc::new(Mutex::new(donor));
    let mut link = Link::new();
    link.listen(&target);
    let mut client = Client::new(link.listen(&donor), profile.pool_id);
    client.synchronize_turns(&target, &link.stop, 1).unwrap();
    {
        let target = lock(&target).unwrap();
        assert!(target
            .store
            .byte_length(Key::new(Kind::Core, first_advertised))
            .is_ok());
        assert_eq!(target.parent().unwrap(), Parent::Receipt(incumbent));
    }

    published.write().unwrap().heads = vec![middle_advertised];
    client.heads_refresh = HeadsRefresh::Scheduled(Instant::now());
    client.synchronize_turns(&target, &link.stop, 3).unwrap();
    published.write().unwrap().heads = vec![tip];
    client.heads_refresh = HeadsRefresh::Scheduled(Instant::now());
    synchronize(&mut client, &target, tip, &link.stop);
    let mut target = lock(&target).unwrap();
    assert_eq!(target.parent().unwrap(), Parent::Receipt(tip));
    assert_eq!(
        target.verified_facts(&anchor).unwrap().zero_fee_payout(),
        Some(&payout)
    );
    let next = tests::prepare_template(
        &mut target,
        &other_signer,
        &other_wallet,
        Transaction::empty(),
    )
    .unwrap();
    assert_eq!(next.job.parent, Parent::Receipt(tip));
    assert_eq!(next.job.difficulty, payout.difficulty);
}

#[test]
fn cold_join_resumes_after_learning_the_advertised_tips_native_anchor() {
    use crate::{consensus::EvaluationProgress, node::tests};

    let (mut donor, signer, wallet, dir) = tests::setup();
    let native = replay_native_chain(&donor.chain, &dir.path().join("waiting-grin"));
    let store = Store::open(
        &dir.path().join("waiting-pool"),
        donor.profile.pool_id,
        StorageLimits::default(),
    )
    .unwrap();
    let mut target = Node::start(
        native,
        donor.profile.clone(),
        store,
        Limits::default(),
        tests::synchronized(),
    )
    .unwrap();
    let next = tests::native_block(&donor, &donor.chain.head_header().unwrap(), 351_001);
    donor
        .chain
        .process_block(next.clone(), grin_chain::Options::MINE)
        .unwrap();
    let (tip, template) = tests::share(&mut donor, &signer, &wallet);

    let turn = target.take_turn(tip).unwrap().unwrap();
    let (turn, outcome) = turn.run();
    assert!(matches!(
        target.finish_turn(turn, outcome).unwrap(),
        EvaluationProgress::Missing(key) if key == Key::new(Kind::Core, tip)
    ));

    target
        .chain
        .process_block(next, grin_chain::Options::MINE)
        .unwrap();
    let result = tests::acquire(&donor, &mut target, tip);
    assert_eq!(result.anchor, template.job.anchor);
    assert_eq!(target.parent().unwrap(), Parent::Receipt(tip));
}

#[test]
fn cold_join_losing_shares_without_transaction_objects() {
    use crate::{mining::submission::Solutions, node::tests};
    use grin_core::{
        core::{FeeFields, KernelFeatures, Transaction},
        libtx::{build, tx_fee, ProofBuilder},
    };

    let (donor, signer, wallet, dir) = tests::setup_with_difficulty(Some(10_240));
    let chain = donor.chain.clone();
    let profile = donor.profile.clone();
    let funding = 351_100;
    for child in funding..funding + 5 {
        let block = tests::native_block(&donor, &chain.head_header().unwrap(), child);
        chain
            .process_block(block, grin_chain::Options::MINE)
            .unwrap();
    }
    let native = replay_native_chain(&chain, &dir.path().join("losing-grin"));
    let store = Store::open(
        &dir.path().join("losing-pool"),
        profile.pool_id,
        StorageLimits::default(),
    )
    .unwrap();
    assert_eq!(
        store.runtime().snapshot().unwrap().object_count().unwrap(),
        0
    );
    let target = Arc::new(Mutex::new(
        Node::start(
            native,
            profile.clone(),
            store,
            Limits::default(),
            tests::synchronized(),
        )
        .unwrap(),
    ));

    let (keys, input) = tests::native_reward_key(funding);
    let (_, output) = tests::native_reward_key(funding + 5);
    let fee = tx_fee(1, 1, 1);
    let spend = build::transaction(
        KernelFeatures::Plain {
            fee: FeeFields::new(0, fee).unwrap(),
        },
        &[
            build::coinbase_input(profile.subsidy(), input),
            build::output(profile.subsidy() - fee, output),
        ],
        &keys,
        &ProofBuilder::new(&keys),
    )
    .unwrap();
    let solutions = Solutions::new(&donor.store);
    let donor = Arc::new(Mutex::new(donor));
    let mut tip = None;
    let mut transactions = BTreeSet::new();
    for transaction in [Transaction::empty(), spend] {
        let inputs = transaction.inputs().len();
        let mut template =
            tests::prepare_template(&mut lock(&donor).unwrap(), &signer, &wallet, transaction)
                .unwrap();
        assert_eq!(template.block.inputs().len(), inputs);
        let (id, _) = tests::mine_losing_template(&mut template);
        let submitted = solutions
            .submit(
                &chain,
                &donor,
                &template,
                template.block.header.pow.nonce,
                template.block.header.pow.proof.clone(),
            )
            .unwrap();
        assert!(submitted.pool_accepted && !submitted.native_accepted);
        assert_eq!(submitted.work_id, id);
        transactions.insert(template.job.transaction_only);
        tip = Some(id);
    }
    assert_eq!(transactions.len(), 2);
    let tip = tip.unwrap();
    let (anchor, expected_payout, expected_keys) = {
        let donor = lock(&donor).unwrap();
        for &id in &transactions {
            assert_no_transaction(&donor.store, id);
        }
        let anchor = donor.view().unwrap().head;
        let payout = donor
            .verified_facts(&anchor)
            .unwrap()
            .zero_fee_payout()
            .unwrap()
            .clone();
        let required = donor.store.semantic_head_keys(tip).unwrap();
        assert_eq!(
            required
                .iter()
                .filter(|key| key.kind == Kind::RewardAppend)
                .count(),
            2
        );
        assert!(required.iter().all(|key| key.kind != Kind::Transaction));
        (anchor, payout, required)
    };

    let mut link = Link::new();
    link.listen(&target);
    let mut client = Client::new(link.listen(&donor), profile.pool_id);
    synchronize(&mut client, &target, tip, &link.stop);

    let target = lock(&target).unwrap();
    assert_eq!(target.parent().unwrap(), Parent::Receipt(tip));
    assert_eq!(
        target.verified_facts(&anchor).unwrap().zero_fee_payout(),
        Some(&expected_payout)
    );
    assert_eq!(target.store.semantic_head_keys(tip).unwrap(), expected_keys);
    for id in transactions {
        assert_no_transaction(&target.store, id);
    }
}

fn synchronize(client: &mut Client, target: &Arc<Mutex<Node>>, tip: Id, stop: &AtomicBool) {
    let deadline = Instant::now() + Duration::from_secs(60);
    while !lock(target).unwrap().knows_head(tip) {
        if Instant::now() >= deadline {
            let guard = lock(target).unwrap();
            panic!(
                "partition synchronization timed out for tip {} selected {:?} acquisitions {:?}",
                crate::objects::hex(&tip),
                guard.parent(),
                guard.acquisition_heads()
            );
        }
        client.synchronize(target, stop).unwrap_or_else(|error| {
            let guard = lock(target).unwrap();
            panic!(
                "partition synchronize tip {} selected {:?} acquisitions {:?}: {error}",
                crate::objects::hex(&tip),
                guard.parent(),
                guard.acquisition_heads()
            );
        });
    }
}

pub(crate) fn synchronize_over_loopback(source: Node, target: &Arc<Mutex<Node>>, tip: Id) {
    let pool_id = source.profile.pool_id;
    let source = Arc::new(Mutex::new(source));
    let mut link = Link::new();
    link.listen(target);
    let address = link.listen(&source);
    synchronize(&mut Client::new(address, pool_id), target, tip, &link.stop);
}

fn assert_no_transaction(store: &Store, id: Id) {
    let key = Key::new(Kind::Transaction, id);
    assert!(
        matches!(store.byte_length(key), Err(Error::Unavailable(missing)) if missing == key),
        "losing-share transaction {key} unexpectedly present in {}",
        store.path().display()
    );
}

fn replay_native_chain(
    source: &grin_chain::Chain,
    path: &std::path::Path,
) -> Arc<grin_chain::Chain> {
    use grin_core::{core::hash::Hashed, pow};

    let genesis = source.get_block(&source.genesis().hash()).unwrap();
    let chain = grin_chain::Chain::init(
        path.to_str().unwrap().into(),
        Arc::new(grin_chain::types::NoopAdapter {}),
        genesis,
        pow::verify_size,
        false,
        None,
    )
    .unwrap();
    // AutomatedTesting's fallback PIBD tip uses the default genesis.
    let native_store = chain.store();
    let mut batch = native_store.batch().unwrap();
    batch.save_pibd_head(&chain.genesis().into()).unwrap();
    batch.commit().unwrap();
    for height in 1..=source.head().unwrap().height {
        let header = source.get_header_by_height(height).unwrap();
        let block = source.get_block(&header.hash()).unwrap();
        chain.process_block(block, grin_chain::Options::MINE).unwrap();
    }
    Arc::new(chain)
}

fn recover(node: &mut Node) {
    for _ in 0..200 {
        let Some(recovery) = node.prepare_recovery().unwrap() else {
            if matches!(
                node.parent(),
                Err(crate::Error::Capacity("pool recovery is incomplete"))
            ) {
                let waiting: Vec<_> = node
                    .acquisition_heads()
                    .unwrap()
                    .into_iter()
                    .map(|tip| (tip, node.waiting_for(tip)))
                    .collect();
                panic!("partition recovery stalled: {waiting:?}");
            }
            return;
        };
        node.finish_recovery(recovery.run()).unwrap();
    }
    panic!("partition recovery did not finish");
}

#[test]
fn rolled_back_pool_branch_resumes_from_peer_objects() {
    use crate::{mining::submission::Solutions, node::tests, storage::Object};
    use grin_core::core::{hash::Hashed, Transaction};

    let (mut source, signer, wallet, dir) = tests::setup_with_difficulty(Some(128));
    let (oldest, first) = tests::share(&mut source, &signer, &wallet);
    wallet.forget_finder_reward();
    let stamped_share = |source: &mut Node, index: i64| {
        tests::share_at(source, &signer, &wallet, Some(first.job.timestamp + index * 10)).0
    };
    let survivor = stamped_share(&mut source, 1);
    let chain = source.chain.clone();
    let profile = source.profile.clone();
    let pool_id = profile.pool_id;
    let open = |name: &str| {
        Node::start(
            chain.clone(),
            profile.clone(),
            Store::open(&dir.path().join(name), pool_id, StorageLimits::default()).unwrap(),
            Limits::default(),
            tests::synchronized(),
        )
        .unwrap()
    };
    let mut relay = open("rollback-witness-relay");
    let material: Vec<_> = source
        .store
        .semantic_head_keys(survivor)
        .unwrap()
        .into_iter()
        .map(|key| Object::new(key, source.store.read(key).unwrap()).unwrap())
        .collect();
    relay.store.stage(&material).unwrap();
    assert!(relay.published.read().unwrap().heads.is_empty());

    let genesis = chain.head_header().unwrap();
    let displaced = tests::native_block(&source, &genesis, 873_000);
    chain
        .process_block(displaced, grin_chain::Options::MINE)
        .unwrap();
    stamped_share(&mut source, 2);
    let tip = stamped_share(&mut source, 3);
    let mut target = open("rollback-witness-target");
    let acquired = tests::acquire(&source, &mut target, tip);
    let missing = Key::new(Kind::Finder, first.job.finder_reward);
    assert!(!acquired.required.contains(&missing));
    assert!(matches!(
        target.store.byte_length(missing),
        Err(Error::Unavailable(_))
    ));
    drop(source);

    let mut fast = genesis;
    for child in 873_001..=873_002 {
        let block = tests::native_block_after(&target, &fast, child, 1);
        fast = block.header.clone();
        chain
            .process_block(block, grin_chain::Options::MINE)
            .unwrap();
    }
    assert_eq!(chain.head_header().unwrap().hash(), fast.hash());
    recover(&mut target);
    assert!(target.store.heads().unwrap().is_empty());
    assert_eq!(target.waiting_for(survivor).unwrap(), Some(missing));
    assert_eq!(target.acquisition_heads().unwrap(), vec![survivor]);
    assert!(!target.published.read().unwrap().recovering);
    let template =
        tests::prepare_template(&mut target, &signer, &wallet, Transaction::empty()).unwrap();
    assert_eq!(template.job.parent, Parent::Root);
    assert_eq!(template.job.anchor, target.view().unwrap().head);
    assert!(!target.knows_head(oldest));

    let target = Arc::new(Mutex::new(target));
    synchronize_over_loopback(relay, &target, survivor);
    let mut target = lock(&target).unwrap();
    assert!(target.acquisition_heads().unwrap().is_empty());
    assert!(target.store.byte_length(missing).is_ok());
    assert!(target.knows_head(oldest));
    let template =
        tests::prepare_template(&mut target, &signer, &wallet, Transaction::empty()).unwrap();
    assert_eq!(template.job.parent, Parent::Receipt(survivor));
    Solutions::new(&target.store).discard_test_intents().unwrap();
}

#[test]
fn partition_heals_to_stronger_branch_over_transport_and_survives_restart_collection() {
    let (mut strong, signer, payments, dir) = crate::node::tests::setup();
    let common = crate::node::tests::share(&mut strong, &signer, &payments).0;
    let profile = strong.profile.clone();
    let chain = strong.chain.clone();
    let weak_path = dir.path().join("partition-weak");
    let weak = Node::start(
        chain.clone(),
        profile.clone(),
        Store::open(&weak_path, profile.pool_id, StorageLimits::default()).unwrap(),
        Limits::default(),
        crate::node::tests::synchronized(),
    )
    .unwrap();
    let strong = Arc::new(Mutex::new(strong));
    let weak = Arc::new(Mutex::new(weak));

    // Establish common history using the production transport and acquisition
    // path. Dropping the listeners below creates the pool-network partition.
    {
        let mut link = Link::new();
        link.listen(&weak);
        let address = link.listen(&strong);
        let mut client = Client::new(address, profile.pool_id);
        synchronize(&mut client, &weak, common, &link.stop);
        assert_eq!(
            lock(&weak).unwrap().parent().unwrap(),
            Parent::Receipt(common)
        );
    }

    let weak_tip = crate::node::tests::share(&mut lock(&weak).unwrap(), &signer, &payments).0;
    let strong_first = crate::node::tests::share(&mut lock(&strong).unwrap(), &signer, &payments).0;
    assert_ne!(weak_tip, strong_first);

    // Both pool nodes follow the same advancing Grin chain while their pool
    // branches remain disconnected. Native P2P healing is outside this test.
    let block = {
        let node = lock(&strong).unwrap();
        crate::node::tests::native_block(&node, &chain.head_header().unwrap(), 95_001)
    };
    chain
        .process_block(block, grin_chain::Options::MINE)
        .unwrap();
    recover(&mut lock(&weak).unwrap());
    let strong_tip = crate::node::tests::share(&mut lock(&strong).unwrap(), &signer, &payments).0;
    assert_eq!(
        lock(&weak).unwrap().parent().unwrap(),
        Parent::Receipt(weak_tip)
    );
    assert!(!lock(&weak).unwrap().knows_head(strong_tip));
    assert!(!lock(&strong).unwrap().knows_head(weak_tip));

    {
        let mut link = Link::new();
        link.listen(&weak);
        let strong_address = link.listen(&strong);
        let mut to_strong = Client::new(strong_address, profile.pool_id);
        synchronize(&mut to_strong, &weak, strong_tip, &link.stop);
        assert_eq!(
            lock(&weak).unwrap().parent().unwrap(),
            Parent::Receipt(strong_tip)
        );
        assert_eq!(
            lock(&strong).unwrap().parent().unwrap(),
            Parent::Receipt(strong_tip)
        );
    }

    let mut weak = Arc::try_unwrap(weak).ok().unwrap().into_inner().unwrap();
    weak.transport = None;
    drop(weak);
    let reopen = || {
        Node::start(
            chain.clone(),
            profile.clone(),
            Store::open(&weak_path, profile.pool_id, StorageLimits::default()).unwrap(),
            Limits::default(),
            crate::node::tests::synchronized(),
        )
        .unwrap()
    };
    let mut restarted = reopen();
    recover(&mut restarted);
    for _ in 0..8 {
        restarted
            .collect_turn(crate::unix_now_i64() + 1, &|_| false)
            .unwrap();
    }
    assert_eq!(restarted.parent().unwrap(), Parent::Receipt(strong_tip));
    assert!(restarted.knows_head(strong_tip));
    drop(restarted);
    let mut collected = reopen();
    recover(&mut collected);
    assert_eq!(collected.parent().unwrap(), Parent::Receipt(strong_tip));
}

#[test]
fn independent_native_forks_converge_before_pool_transport_recovers() {
    use grin_core::{core::hash::Hashed, core::Transaction};

    let (mut local, local_signer, local_payments, _local_dir) = crate::node::tests::setup();
    let (remote, remote_signer, remote_payments, _remote_dir) = crate::node::tests::setup();
    let local_chain = local.chain.clone();
    let remote_chain = remote.chain.clone();
    assert!(!Arc::ptr_eq(&local_chain, &remote_chain));
    assert_ne!(local.store.path(), remote.store.path());
    assert_eq!(local_chain.genesis().hash(), remote_chain.genesis().hash());
    assert_eq!(local.profile.pool_id, remote.profile.pool_id);
    let pool_id = local.profile.pool_id;
    let genesis = local_chain.head_header().unwrap();
    let common = crate::node::tests::share(&mut local, &local_signer, &local_payments).0;
    assert_eq!(local_chain.head_header().unwrap().hash(), genesis.hash());
    let local = Arc::new(Mutex::new(local));
    let remote = Arc::new(Mutex::new(remote));
    {
        let mut link = Link::new();
        link.listen(&remote);
        let address = link.listen(&local);
        synchronize(
            &mut Client::new(address, pool_id),
            &remote,
            common,
            &link.stop,
        );
        assert_eq!(
            lock(&remote).unwrap().parent().unwrap(),
            Parent::Receipt(common)
        );
    }
    let mut local = Arc::try_unwrap(local).ok().unwrap().into_inner().unwrap();
    let mut remote = Arc::try_unwrap(remote).ok().unwrap().into_inner().unwrap();
    local.transport = None;
    remote.transport = None;

    // Both native stores and pool stores now evolve independently. These are
    // real AutomatedTesting blocks, mined and admitted with PoW verification.
    let local_fork = crate::node::tests::native_block(&local, &genesis, 96_001);
    local_chain
        .process_block(local_fork.clone(), grin_chain::Options::NONE)
        .unwrap();
    let (orphaned_share, orphaned_template) =
        crate::node::tests::share(&mut local, &local_signer, &local_payments);
    assert_eq!(local_chain.head_header().unwrap().hash(), local_fork.hash());

    let remote_first = crate::node::tests::native_block(&remote, &genesis, 96_002);
    assert_ne!(local_fork.hash(), remote_first.hash());
    remote_chain
        .process_block(remote_first.clone(), grin_chain::Options::NONE)
        .unwrap();
    let remote_share = crate::node::tests::share(&mut remote, &remote_signer, &remote_payments).0;
    assert_eq!(
        remote_chain.head_header().unwrap().hash(),
        remote_first.hash()
    );
    let remote_second = crate::node::tests::native_block(&remote, &remote_first.header, 96_003);
    remote_chain
        .process_block(remote_second.clone(), grin_chain::Options::NONE)
        .unwrap();
    let remote_tip = crate::node::tests::share(&mut remote, &remote_signer, &remote_payments).0;
    assert_eq!(
        remote_chain.head_header().unwrap().hash(),
        remote_second.hash()
    );
    assert_eq!(local.parent().unwrap(), Parent::Receipt(orphaned_share));
    assert_eq!(remote.parent().unwrap(), Parent::Receipt(remote_tip));
    assert!(!local.knows_head(remote_tip));
    assert!(!remote.knows_head(orphaned_share));
    assert!(!local_chain.block_exists(remote_first.hash()).unwrap());
    assert!(!local_chain.block_exists(remote_second.hash()).unwrap());
    assert!(!remote_chain.block_exists(local_fork.hash()).unwrap());
    assert!(remote_second.header.total_difficulty() > local_fork.header.total_difficulty());

    // Native convergence deliberately replays full blocks through each real
    // Chain's validation pipeline. This does not exercise Grin P2P discovery
    // or synchronization; pool convergence below uses production transport.
    for block in [remote_first, remote_second] {
        local_chain
            .process_block(block, grin_chain::Options::NONE)
            .unwrap();
    }
    assert_eq!(
        local_chain.head_header().unwrap().hash(),
        remote_chain.head_header().unwrap().hash()
    );
    assert!(matches!(
        local.view().unwrap().anchor(&orphaned_template.job.anchor),
        Err(crate::Error::View)
    ));
    recover(&mut local);
    assert_eq!(local.parent().unwrap(), Parent::Receipt(common));
    assert!(local.knows_head(common));
    assert!(!local.knows_head(orphaned_share));
    assert!(local
        .store
        .heads()
        .unwrap()
        .iter()
        .all(|head| head.tip != orphaned_share));

    let local = Arc::new(Mutex::new(local));
    let remote = Arc::new(Mutex::new(remote));
    {
        let mut link = Link::new();
        link.listen(&local);
        let address = link.listen(&remote);
        synchronize(
            &mut Client::new(address, pool_id),
            &local,
            remote_tip,
            &link.stop,
        );
        assert_eq!(
            lock(&local).unwrap().parent().unwrap(),
            Parent::Receipt(remote_tip)
        );
        assert!(lock(&local).unwrap().knows_head(remote_share));
        assert_eq!(
            lock(&remote).unwrap().parent().unwrap(),
            Parent::Receipt(remote_tip)
        );
    }
    let mut local = Arc::try_unwrap(local).ok().unwrap().into_inner().unwrap();
    local.transport = None;
    let template = crate::node::tests::prepare_template(
        &mut local,
        &local_signer,
        &local_payments,
        Transaction::empty(),
    )
    .unwrap();
    assert_eq!(template.job.parent, Parent::Receipt(remote_tip));
    local.view().unwrap().candidate(&template.block).unwrap();
    assert_eq!(
        local_chain.head_header().unwrap().hash(),
        remote_chain.head_header().unwrap().hash()
    );
}
