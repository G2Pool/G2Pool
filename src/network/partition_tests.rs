use super::*;
use crate::{
    codec::Parent,
    limits::Limits,
    storage::{StorageLimits, Store},
};
use std::thread;

use super::test_support::TestNetwork as Link;

impl Link {
    fn connect_nodes(&mut self, target: &Arc<Mutex<Node>>, donor: &Arc<Mutex<Node>>) {
        let address = self.start(donor.clone(), [127, 0, 0, 1]);
        lock(target)
            .unwrap()
            .peers
            .write()
            .unwrap()
            .seed(address)
            .unwrap();
        self.start(target.clone(), [127, 0, 0, 1]);
    }
}

#[test]
fn a_cold_node_follows_a_moving_branch_from_an_independent_root() {
    use crate::{
        node::tests,
        wallet::payments::{tests::Offline, Payments},
    };
    use grin_core::core::Transaction;

    let receipts = 12;
    let (mut donor, signer, wallet, dir) = tests::setup_with_difficulty(Some(163_840));
    donor.profile.set_receipt_windows(32);
    let profile = donor.profile.clone();
    let chain = donor.chain.clone();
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
        .zero_fee_plan()
        .unwrap()
        .record
        .clone();
    let published = donor.published.clone();
    let heads_wake = donor.heads_wake.clone();
    let advertise = |tip| {
        let mut snapshot = published.write().unwrap();
        snapshot.heads = vec![tip];
        drop(snapshot);
        heads_wake.notify_waiters();
    };
    advertise(first_advertised);
    let donor = Arc::new(Mutex::new(donor));
    let mut link = Link::new();
    link.connect_nodes(&target, &donor);
    let wait_core = |tip| {
        let deadline = Instant::now() + Duration::from_secs(60);
        while lock(&target)
            .unwrap()
            .store
            .byte_length(Key::new(Kind::Core, tip))
            .is_err()
        {
            assert!(
                Instant::now() < deadline,
                "moving branch core was not acquired"
            );
            thread::sleep(Duration::from_millis(10));
        }
    };
    wait_core(first_advertised);
    advertise(middle_advertised);
    wait_core(middle_advertised);
    advertise(tip);
    synchronize(&target, tip);
    let mut target = lock(&target).unwrap();
    assert_eq!(target.parent().unwrap(), Parent::Receipt(tip));
    assert_eq!(
        target
            .verified_facts(&anchor)
            .unwrap()
            .zero_fee_plan()
            .map(|plan| &plan.record),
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
    use crate::node::tests;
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
    let target_node = Node::start(
        native,
        profile.clone(),
        store,
        Limits::default(),
        tests::synchronized(),
    )
    .unwrap();
    let target = Arc::new(Mutex::new(target_node));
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
    let solutions = donor.store.clone();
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
            .zero_fee_plan()
            .unwrap()
            .record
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
    link.connect_nodes(&target, &donor);
    synchronize(&target, tip);

    {
        let target = lock(&target).unwrap();
        assert_eq!(target.parent().unwrap(), Parent::Receipt(tip));
        assert_eq!(
            target
                .verified_facts(&anchor)
                .unwrap()
                .zero_fee_plan()
                .map(|plan| &plan.record),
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

    let deadline = Instant::now() + Duration::from_secs(60);
    while {
        let target = lock(&target).unwrap();
        !(target.knows_head(winner_tip) && target.chain.head_header().unwrap().hash() == winner)
    } {
        assert!(
            Instant::now() < deadline,
            "native winner synchronization timed out"
        );
        thread::sleep(Duration::from_millis(10));
    }
    let target = lock(&target).unwrap();
    assert_eq!(target.selected_tip(), Some(winner_tip));
    assert!(target.store.byte_length(winner_transaction).is_ok());
    for id in transactions {
        assert_no_transaction(&target.store, id);
    }

    // Historical losing-share cold validation must finish while both Grin
    // read locks are held (never requiring a native write lock).
    let store = target.store.snapshot().unwrap();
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
            let view =
                crate::native::View::pin(&target_chain, target_profile, crate::unix_now_i64())
                    .unwrap();
            let evaluation = crate::consensus::Validator::bounded(
                &store,
                &view,
                Limits::default(),
                Default::default(),
                &mut crate::consensus::EvalState::default(),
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
}

fn synchronize(target: &Arc<Mutex<Node>>, tip: Id) {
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
        thread::sleep(Duration::from_millis(10));
    }
}

pub(crate) fn synchronize_over_loopback(source: Node, target: &Arc<Mutex<Node>>, tip: Id) {
    let source = Arc::new(Mutex::new(source));
    let mut link = Link::new();
    link.connect_nodes(target, &source);
    synchronize(target, tip);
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
        chain
            .process_block(block, grin_chain::Options::MINE)
            .unwrap();
    }
    Arc::new(chain)
}

fn recover(node: &mut Node) {
    for _ in 0..200 {
        let Some(turn) = node.prepare_pending_head().unwrap() else {
            if matches!(
                node.parent(),
                Err(crate::Error::View | crate::Error::Capacity("pool recovery is incomplete"))
            ) {
                let heads = node.acquisition_heads();
                panic!("partition recovery stalled: {heads:?}");
            }
            return;
        };
        let (turn, outcome) = turn.run();
        node.finish_turn(turn, outcome).unwrap();
    }
    panic!("partition recovery did not finish");
}

#[test]
fn partition_heals_to_stronger_branch_over_transport_and_survives_restart_collection() {
    use crate::node::tests::{losing_share_with_transaction, setup_with_difficulty};
    use grin_core::core::Transaction;

    let (mut strong, signer, payments, dir) = setup_with_difficulty(Some(1_024));
    // Keep the native advance below explicit even when peer validation submits winners.
    let share = |node: &mut Node| {
        losing_share_with_transaction(node, &signer, &payments, Transaction::empty(), None).0
    };
    let common = share(&mut strong);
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
        link.connect_nodes(&weak, &strong);
        synchronize(&weak, common);
        assert_eq!(
            lock(&weak).unwrap().parent().unwrap(),
            Parent::Receipt(common)
        );
    }

    let weak_tip = share(&mut lock(&weak).unwrap());
    let strong_first = share(&mut lock(&strong).unwrap());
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
    let strong_tip = share(&mut lock(&strong).unwrap());
    assert_eq!(
        lock(&weak).unwrap().parent().unwrap(),
        Parent::Receipt(weak_tip)
    );
    assert!(!lock(&weak).unwrap().knows_head(strong_tip));
    assert!(!lock(&strong).unwrap().knows_head(weak_tip));

    {
        let mut link = Link::new();
        link.connect_nodes(&weak, &strong);
        synchronize(&weak, strong_tip);
        assert_eq!(
            lock(&weak).unwrap().parent().unwrap(),
            Parent::Receipt(strong_tip)
        );
        assert_eq!(
            lock(&strong).unwrap().parent().unwrap(),
            Parent::Receipt(strong_tip)
        );
    }

    let weak = Arc::try_unwrap(weak).ok().unwrap().into_inner().unwrap();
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
    let now = crate::unix_now();
    let job_roots = Default::default();
    restarted.collect_turn(now, &job_roots).unwrap();
    restarted
        .collect_turn(now + crate::storage::ACQUISITION_LIFETIME, &job_roots)
        .unwrap();
    assert_eq!(restarted.parent().unwrap(), Parent::Receipt(strong_tip));
    assert!(restarted.knows_head(strong_tip));
    drop(restarted);
    let mut collected = reopen();
    recover(&mut collected);
    assert_eq!(collected.parent().unwrap(), Parent::Receipt(strong_tip));
}
