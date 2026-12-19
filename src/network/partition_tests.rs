use super::*;
use crate::{
    codec::Parent,
    limits::Limits,
    storage::{StorageLimits, Store},
};
use std::thread;

pub(super) fn chain_type(node: &Arc<Mutex<Node>>) -> Result<grin_core::global::ChainTypes> {
    Ok(lock(node)?.profile.network)
}

pub(super) fn start(
    addresses: &[SocketAddr],
    node: Arc<Mutex<Node>>,
    stop: Arc<AtomicBool>,
    max_sessions: usize,
) -> Result<thread::JoinHandle<Result<()>>> {
    let (handle, worker) = transport::tests::start(addresses, node.clone(), stop, max_sessions)?;
    lock(&node)?.transport = Some(handle);
    Ok(worker)
}

impl Client {
    pub(super) fn synchronize(
        &mut self,
        node: &Arc<Mutex<Node>>,
        stop: &AtomicBool,
    ) -> Result<usize> {
        self.synchronize_turns(node, stop, 256)
    }

    pub(super) fn synchronize_turns(
        &mut self,
        node: &Arc<Mutex<Node>>,
        stop: &AtomicBool,
        turns: usize,
    ) -> Result<usize> {
        grin_core::global::set_local_chain_type(chain_type(node)?);
        tokio::runtime::Builder::new_current_thread()
            .enable_time()
            .build()?
            .block_on(self.synchronize_turns_async(node, stop, turns))
    }

    pub(super) fn request(
        &mut self,
        message: Message,
        stop: &AtomicBool,
    ) -> Result<transport::Packet> {
        tokio::runtime::Builder::new_current_thread()
            .enable_time()
            .build()?
            .block_on(self.request_async(message, stop))
    }
}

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
fn a_cold_node_follows_a_moving_branch_from_an_independent_root() {
    use crate::{node::tests, wallet::payments::{tests::Offline, Payments}};
    use grin_core::core::Transaction;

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
    let (incumbent, _) = tests::share_at(&mut other, &other_signer, &other_wallet, Some(stamp));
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
fn cold_join_losing_shares_without_transaction_objects() {
    use crate::{mining::submission::Solutions, node::tests};
    use grin_core::{
        core::{hash::Hashed, FeeFields, KernelFeatures, Transaction},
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
    let target_chain = native.clone();
    let (native_submissions, native_blocks) = std::sync::mpsc::sync_channel(8);
    let mut target_node = Node::start(
        native,
        profile.clone(),
        store,
        Limits::default(),
        tests::synchronized(),
    )
    .unwrap();
    target_node.native_submissions = Some(native_submissions);
    let target = Arc::new(Mutex::new(target_node));
    let submit_stop = Arc::new(AtomicBool::new(false));
    let submit_worker = thread::spawn({
        let stop = submit_stop.clone();
        move || {
            grin_core::global::set_local_chain_type(grin_core::global::ChainTypes::AutomatedTesting);
            crate::mining::submission::submit_peer_winners(&target_chain, native_blocks, &stop);
        }
    });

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

    {
        let target = lock(&target).unwrap();
        assert_eq!(target.parent().unwrap(), Parent::Receipt(tip));
        assert_eq!(
            target.verified_facts(&anchor).unwrap().zero_fee_payout(),
            Some(&expected_payout)
        );
        assert_eq!(target.store.semantic_head_keys(tip).unwrap(), expected_keys);
        for id in &transactions {
            assert_no_transaction(&target.store, *id);
        }
    }

    // A subsequent native winner carries a spending transaction. The cold
    // receiver must fetch its TxOnly object over the real transport and accept
    // the Grin block, while the earlier losing shares remain transaction-free.
    let (winner_keys, winner_input) = tests::native_reward_key(funding + 1);
    let (_, winner_output) = tests::native_reward_key(funding + 101);
    let winner_spend = build::transaction(
        KernelFeatures::Plain {
            fee: FeeFields::new(0, fee).unwrap(),
        },
        &[
            build::coinbase_input(profile.subsidy(), winner_input),
            build::output(profile.subsidy() - fee, winner_output),
        ],
        &winner_keys,
        &ProofBuilder::new(&winner_keys),
    )
    .unwrap();
    let (winner_tip, winner_template) = {
        let mut donor = lock(&donor).unwrap();
        let mut template =
            tests::prepare_template(&mut donor, &signer, &wallet, winner_spend).unwrap();
        let (id, _) = tests::mine_winning_template(&mut template);
        assert!(template.meets_native_target(&template.block.header));
        (id, template)
    };
    let winner = winner_template.block.hash();
    let winner_transaction = Key::new(Kind::Transaction, winner_template.job.transaction_only);
    {
        let target = lock(&target).unwrap();
        assert!(!target.chain.block_exists(winner).unwrap());
        assert!(matches!(
            target.store.byte_length(winner_transaction),
            Err(Error::Unavailable(key)) if key == winner_transaction
        ));
    }
    let submitted = solutions
        .submit(
            &chain,
            &donor,
            &winner_template,
            winner_template.block.header.pow.nonce,
            winner_template.block.header.pow.proof.clone(),
        )
        .unwrap();
    assert!(submitted.pool_accepted && submitted.native_accepted);
    assert_eq!(submitted.work_id, winner_tip);

    client.heads_refresh = super::HeadsRefresh::Scheduled(Instant::now());
    let deadline = Instant::now() + Duration::from_secs(60);
    while {
        let target = lock(&target).unwrap();
        !(target.knows_head(winner_tip)
            && target.chain.head_header().unwrap().hash() == winner)
    } {
        assert!(
            Instant::now() < deadline,
            "native winner synchronization timed out"
        );
        client.synchronize(&target, &link.stop).unwrap();
    }
    let target = lock(&target).unwrap();
    assert_eq!(target.selected_tip(), Some(winner_tip));
    assert!(target.store.byte_length(winner_transaction).is_ok());
    for id in transactions {
        assert_no_transaction(&target.store, id);
    }

    // Historical losing-share cold validation must finish while both Grin
    // read locks are held (never requiring a native write lock).
    let source = target.store.read_source().unwrap();
    let target_chain = target.chain.clone();
    let target_profile = target.profile.clone();
    let headers = target_chain.header_pmmr();
    let tree = target_chain.txhashset();
    let evaluation = std::thread::scope(|scope| {
        let headers_read = headers.read();
        let tree_read = tree.read();
        let (send, receive) = std::sync::mpsc::sync_channel(1);
        scope.spawn(move || {
            grin_core::global::set_local_chain_type(target_profile.network);
            let store = source.open().unwrap();
            let view = crate::native::View::pin(
                &target_chain,
                target_profile,
                crate::unix_now_i64(),
            )
            .unwrap();
            let evaluation = crate::consensus::Validator::bounded(
                &store,
                &view,
                Limits::default(),
                Default::default(),
            )
            .evaluate(tip)
            .unwrap();
            send.send(evaluation).unwrap();
        });
        let result = receive.recv_timeout(Duration::from_secs(10));
        drop(tree_read);
        drop(headers_read);
        result.expect("losing replay must finish while both Grin read locks are held")
    });
    assert!(evaluation
        .required
        .iter()
        .all(|key| key.kind != Kind::Transaction));
    drop(target);
    submit_stop.store(true, std::sync::atomic::Ordering::Release);
    submit_worker.join().unwrap();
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
fn partition_heals_to_stronger_branch_over_transport_and_survives_restart_collection() {
    let (mut strong, signer, payments, dir) = crate::node::tests::setup();
    let common = crate::node::tests::share(&mut strong, &signer, &payments).0;
    let profile = strong.profile.clone();
    let chain = strong.chain.clone();
    let weak_path = dir.path().join("partition-weak");
    let weak = crate::node::tests::peer_node(
        chain.clone(),
        profile.clone(),
        Limits::default(),
        &weak_path,
    );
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
