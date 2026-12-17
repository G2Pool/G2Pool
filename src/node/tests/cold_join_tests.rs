use super::*;

#[test]
fn cold_join_rescues_a_native_winner_below_the_advertised_tip() {
    use crate::consensus::Session;

    struct Withheld<'a>(&'a Store, Key);
    impl Source for Withheld<'_> {
        fn read(&self, key: Key) -> Result<Arc<[u8]>> {
            if key == self.1 {
                return Err(Error::Unavailable(key));
            }
            self.0.read(key)
        }
    }

    let (mut node, signer, wallet, _dir) = setup_with_difficulty(Some(1_024));
    let (_, old) = share(&mut node, &signer, &wallet);
    let absent = Key::new(Kind::Finder, old.job.finder_reward);
    let block = native_block(&node, &node.chain.head_header().unwrap(), 522_001);
    node.chain
        .process_block(block, grin_chain::Options::MINE)
        .unwrap();
    let winner = crate::mining::submission::tests::winning_template(&mut node, &signer, &wallet);
    let (winner_id, objects) = share_objects(&winner);
    let native_target = node.view().unwrap().target(&winner.job.anchor).unwrap();
    assert!(winner.job.difficulty <= native_target.difficulty.to_num());
    admit_mined_template(&mut node, winner_id, objects);
    let mut child = prepare_template(&mut node, &signer, &wallet, Transaction::empty()).unwrap();
    assert_eq!(child.job.parent, Parent::Receipt(winner_id));
    assert_eq!(child.job.anchor, winner.job.anchor);
    assert!(child.job.difficulty < native_target.difficulty.to_num());
    let (tip, objects) = loop {
        let material = mine_template(&mut child);
        if child.block.header.pow.to_difficulty(child.block.header.height) < native_target.difficulty
        {
            break material;
        }
        child.block.header.pow.nonce += 1;
    };
    let staged = node.prepare_stage(objects).unwrap().run().unwrap();
    node.finish_stage(staged).unwrap();

    let view = node.view().unwrap();
    let mut session = Session::new(tip, view.head.clone(), node.profile.pool_id);
    let source = Withheld(&node.store, absent);
    // One step reads the advertised tip and the second reaches the winner.
    // Hand off its block before ranking the older primary.
    assert!(matches!(
        session.poll(&source, &view, node.limits.clone(), node.cancel.clone(), 2),
        Ok(EvaluationProgress::Pending)
    ));
    assert_eq!(
        session.native_winner().unwrap().block.hash(),
        winner.block.hash()
    );
    session.clear_native_winner();
    assert!(matches!(
        session.poll(&source, &view, node.limits.clone(), node.cancel.clone(), 64),
        Ok(EvaluationProgress::Missing(key)) if key == absent
    ));
}

fn cold_catalogue_churn_window(window: usize) {
    use crate::mining::submission::Solutions;
    let started = std::time::Instant::now();
    let (mut source, signer, payments, _dir) = setup_with_difficulty(Some(10_240));
    assert_eq!(
        source
            .view()
            .unwrap()
            .target(&source.view().unwrap().head)
            .unwrap()
            .difficulty
            .to_num(),
        10_240
    );
    source.profile.set_receipt_windows(window);
    // Native height stays zero, so a ten-block finance horizon retains the
    // same entire share window and fits AutomatedTesting's rewind horizon.
    source.profile.extend_finance_fixture(10);
    // Exercise mainnet catalogue/allocation policy with cheap AutomatedTesting
    // proofs. Native body checks still enforce the testing weight limit; this
    // one-account fixture is not a mainnet-sized output workload.
    source.profile.network = ChainTypes::Mainnet;
    source.profile.unit_budget = Profile::new(
        source.profile.genesis,
        ChainTypes::Mainnet,
        &crate::pool::Pool::alpha(),
    )
    .unit_budget;
    source
        .store
        .attach_native(source.chain.clone(), source.profile.clone())
        .unwrap();
    let start = crate::unix_now_i64() - window as i64 * 10;
    let (mut tip, _) = share_at(&mut source, &signer, &payments, Some(start));
    // Keep the native anchor fixed while examining share bootstrap. Rare
    // native winners are verified and journaled, then their test-only intents
    // are discarded; winner preservation/submission has separate tests.
    Solutions::new(&source.store)
        .discard_test_intents()
        .unwrap();
    let previous = source.store.wallet_catalogue().unwrap().unwrap();
    let registration: WalletCatalogue = decode(&previous).unwrap();
    let base: Inventory = decode(
        &source
            .store
            .read(Key::new(Kind::Inventory, registration.inventory))
            .unwrap(),
    )
    .unwrap();
    let mut catalogues = BTreeSet::from([registration.inventory]);
    for index in 1..window {
        let mut inventory = base.clone();
        let mut permutation = index;
        for position in 0..COUPON_LEAVES_PER_ROW {
            let remaining = COUPON_LEAVES_PER_ROW - position;
            inventory
                .pages
                .swap(position, position + permutation % remaining);
            permutation /= remaining;
        }
        let iid = id(&inventory).unwrap();
        assert!(catalogues.insert(iid));
        let mut fields = registration.clone();
        fields.inventory = iid;
        fields.revision = index as u64;
        let bytes = encode(&fields).unwrap();
        let mut plan = crate::wallet::CataloguePlan {
            inventory: iid,
            previous: source.store.wallet_catalogue().unwrap(),
            bytes,
            objects: vec![Object::content(&inventory).unwrap()],
            derivation_floor: None,
            reserved_rewards: None,
        };
        source
            .store
            .publish_wallet_catalogue(&mut plan)
            .unwrap();
        tip = share_at(
            &mut source,
            &signer,
            &payments,
            Some(start + index as i64 * 10),
        )
        .0;
        Solutions::new(&source.store)
            .discard_test_intents()
            .unwrap();
        if index % 256 == 0 {
            eprintln!("built {index}/{window} shares in {:?}", started.elapsed());
        }
    }
    assert_eq!(catalogues.len(), window);
    cold_fixture_join(&source, tip, window, catalogues.len(), started);
}

fn cold_fixture_join(
    source: &Node,
    tip: Id,
    window: usize,
    catalogues: usize,
    started: std::time::Instant,
) {
    use crate::mining::submission::Solutions;
    let warm = source
        .warm
        .as_ref()
        .unwrap()
        .1
        .financial()
        .unwrap()
        .record
        .clone();
    assert!(
        warm.receipts.len() >= window.saturating_sub(1).min(512),
        "fixture must exercise a broad PPLNS plan"
    );
    let dir = tempfile::tempdir().unwrap();
    let store = Store::open(
        &dir.path().join("cold"),
        source.profile.pool_id,
        StorageLimits::default(),
    )
    .unwrap();
    let mut target = Node::start(
        source.chain.clone(),
        source.profile.clone(),
        store,
        Limits::default(),
        synchronized(),
    )
    .unwrap();
    let joining = std::time::Instant::now();
    let mut turns = 0;
    loop {
        turns += 1;
        assert!(
            turns
                < window
                    * (usize::from(source.profile.coupon_rows())
                        * crate::codec::COUPON_LEAVES_PER_ROW
                        + 32)
                    + 1000,
            "cold join stopped progressing"
        );
        let turn = target.take_turn(tip).unwrap().unwrap();
        let (turn, outcome) = turn.run();
        match target.finish_turn(turn, outcome).unwrap() {
            EvaluationProgress::Ready(result) => {
                assert_eq!(result.primary.len(), source.profile.receipt_window());
                break;
            }
            EvaluationProgress::Known => panic!("cold target already knew tip"),
            EvaluationProgress::Missing(key) => fetch_missing(source, &mut target, tip, key),
            EvaluationProgress::Pending => {}
        }
        Solutions::new(&target.store)
            .discard_test_intents()
            .unwrap();
    }
    assert_eq!(
        target.warm.as_ref().unwrap().1.financial().unwrap().record,
        warm
    );
    let replayed = std::time::Instant::now();
    let (again, facts) = target.evaluate_cached(tip).unwrap();
    assert_eq!(again.primary.len(), source.profile.receipt_window());
    assert_eq!(facts.financial().unwrap().record, warm);
    eprintln!("warm replay={:?}", replayed.elapsed());
    let stats = (
        target
            .store
            .runtime()
            .snapshot()
            .unwrap()
            .object_count()
            .unwrap(),
        target.store.database().used_bytes().unwrap(),
        target.store.database().allocated_bytes().unwrap(),
    );
    let pages = stats.2.div_ceil(4096);
    eprintln!("cold join window={window}, catalogues={}, build={:?}, join={:?}, turns={turns}, store objects={}, pages={pages}, used_bytes={}, allocated_bytes={}",
        catalogues, joining.duration_since(started), joining.elapsed(), stats.0, stats.1, stats.2);
}

#[test]
fn cold_join_streams_completed_checks_with_catalogue_churn() {
    cold_catalogue_churn_window(24);
}

#[test]
fn cold_join_verifies_distinct_accounts_and_coupon_catalogues() {
    cold_contributor_window(false);
}

#[test]
fn cold_join_recovers_independent_contributors_after_native_advancement() {
    cold_contributor_window(true);
}

fn cold_contributor_window(advance_native: bool) {
    let started = std::time::Instant::now();
    let (mut source, signer, payments, _dir) = setup_with_difficulty(Some(10_240));
    source.profile.set_receipt_windows(12);
    source.profile.extend_finance_fixture(10);
    // Keep the genuine testing precision: its small native block cannot
    // accommodate twelve accounts at mainnet payout precision.
    source
        .store
        .attach_native(source.chain.clone(), source.profile.clone())
        .unwrap();
    let start = crate::unix_now_i64() - 120;
    let mut tip = share_at(&mut source, &signer, &payments, Some(start)).0;
    crate::mining::submission::Solutions::new(&source.store)
        .discard_test_intents()
        .unwrap();
    for participant in 1..12 {
        if advance_native && participant % 3 == 0 {
            let block = native_block(
                &source,
                &source.chain.head_header().unwrap(),
                90_000 + participant as u32,
            );
            source
                .chain
                .process_block(block, grin_chain::Options::NONE)
                .unwrap();
            recover(&mut source);
        }
        let dir = tempfile::tempdir().unwrap();
        let payments = crate::wallet::payments::Payments::create(
            dir.path(),
            crate::wallet::payments::tests::Offline,
        )
        .unwrap();
        let signer = payments.signer().unwrap();
        let mut store = Store::open(
            &dir.path().join("pool"),
            source.profile.pool_id,
            StorageLimits::default(),
        )
        .unwrap();
        store.bind_wallet(signer.account()).unwrap();
        let mut miner = Node::start(
            source.chain.clone(),
            source.profile.clone(),
            store,
            Limits::default(),
            synchronized(),
        )
        .unwrap();
        copy_fixture_history(&source, &mut miner, tip);
        tip = share_at(
            &mut miner,
            &signer,
            &payments,
            Some(start + participant * 10),
        )
        .0;
        copy_fixture_history(&miner, &mut source, tip);
    }
    if advance_native {
        assert_eq!(source.view().unwrap().head.height, 3);
        let block = native_block(&source, &source.chain.head_header().unwrap(), 90_100);
        source
            .chain
            .process_block(block, grin_chain::Options::NONE)
            .unwrap();
        recover(&mut source);
    }
    let record = source
        .warm
        .as_ref()
        .unwrap()
        .1
        .financial()
        .unwrap()
        .record
        .clone();
    assert_eq!(record.accounts.len(), 11);
    assert_eq!(
        record
            .accounts
            .iter()
            .map(|account| account.inventory)
            .collect::<BTreeSet<_>>()
            .len(),
        11
    );
    if advance_native {
        assert_eq!(record.anchor.height, 4);
        let units = usize::from(source.profile.unit_budget);
        assert!(record
            .receipts
            .windows(2)
            .all(|w| w[0].difficulty == w[1].difficulty));
        assert!(record
            .accounts
            .windows(2)
            .all(|w| w[0].account < w[1].account));
        let weight = u128::from(record.receipts[0].difficulty) * 5;
        let view = source.view().unwrap();
        let native = view.target(&view.head).unwrap().difficulty.to_num();
        let total =
            weight * record.accounts.len() as u128 + 5 * u128::from(record.difficulty.min(native));
        let digest = hash("PAYOUT_ROUNDING", &record.anchor.hash);
        let offset = u128::from_be_bytes(digest[..16].try_into().unwrap()) % total;
        let mut previous = 0;
        for (index, account) in record.accounts.iter().enumerate() {
            let cumulative = (units as u128 * (index as u128 + 1) * weight + offset) / total;
            let allocated = cumulative - previous;
            previous = cumulative;
            assert_eq!(u128::from(account.units), allocated);
            assert!(account
                .outcomes
                .iter()
                .all(|o| o.verdict == crate::consensus::CouponVerdict::Payable));
        }
        assert_eq!(units - previous as usize, usize::from(record.current_units));
        assert_eq!(
            record.paid,
            (units - usize::from(record.current_units)) as u64 * source.profile.payout_unit()
        );

        crate::mining::submission::Solutions::new(&source.store)
            .discard_test_intents()
            .unwrap();
        for _ in 0..16 {
            source
                .collect_turn(crate::unix_now_i64() + 1, &|_| false)
                .unwrap();
        }
        let path = source.store.path().to_owned();
        let chain = source.chain.clone();
        let profile = source.profile.clone();
        let limits = source.limits.clone();
        drop(source);
        source = Node::start(
            chain,
            profile.clone(),
            Store::open(
                &path,
                profile.pool_id,
                StorageLimits {
                    heads: 1,
                    ..Default::default()
                },
            )
            .unwrap(),
            limits,
            synchronized(),
        )
        .unwrap();
        recover(&mut source);
        assert_eq!(source.parent().unwrap(), Parent::Receipt(tip));
        assert_eq!(
            source.warm.as_ref().unwrap().1.financial().unwrap().record,
            record
        );
    }
    cold_fixture_join(&source, tip, 12, 12, started);
}
