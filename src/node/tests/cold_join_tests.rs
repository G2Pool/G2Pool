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
    // A bounded poll reads the advertised tip and reaches the winner before
    // ranking the older primary.
    assert!(matches!(
        session.poll(&source, &view, node.limits.clone(), node.cancel.clone(), 64),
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

#[test]
fn cold_join_recovers_independent_contributors_after_native_advancement() {
    let (mut source, signer, payments, _dir) = setup_with_difficulty(Some(10_240));
    source.profile.set_receipt_windows(5);
    source.profile.extend_finance_fixture(10);
    source
        .store
        .attach_native(source.chain.clone(), source.profile.clone())
        .unwrap();
    let start = crate::unix_now_i64() - 50;
    let mut tip = share_at(&mut source, &signer, &payments, Some(start)).0;
    crate::mining::submission::Solutions::new(&source.store)
        .discard_test_intents()
        .unwrap();
    for participant in 1..5 {
        if participant % 2 == 0 {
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
    assert_eq!(source.view().unwrap().head.height, 2);
    let block = native_block(&source, &source.chain.head_header().unwrap(), 90_100);
    source
        .chain
        .process_block(block, grin_chain::Options::NONE)
        .unwrap();
    recover(&mut source);

    let record = source
        .evaluate_cached(tip)
        .unwrap()
        .1
        .financial()
        .unwrap()
        .record
        .clone();
    assert_eq!(record.anchor.height, 3);
    assert_eq!(record.accounts.len(), 4);
    assert_eq!(
        record
            .accounts
            .iter()
            .map(|account| account.inventory)
            .collect::<BTreeSet<_>>()
            .len(),
        4
    );
    let units = usize::from(source.profile.unit_budget());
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
    assert!(
        record
            .accounts
            .iter()
            .filter(|account| account.units > 0)
            .count()
            > 1,
        "rounding must leave multiple payable accounts"
    );
    assert_eq!(
        record
            .accounts
            .iter()
            .map(|account| u128::from(account.units))
            .sum::<u128>()
            + u128::from(record.current_units),
        units as u128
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
        source
            .evaluate_cached(tip)
            .unwrap()
            .1
            .financial()
            .unwrap()
            .record,
        record
    );
    let window: usize = 5;
    assert!(
        record.receipts.len() >= window.saturating_sub(1),
        "fixture must exercise a broad PPLNS plan"
    );
    let cold_dir = tempfile::tempdir().unwrap();
    let store = Store::open(
        &cold_dir.path().join("cold"),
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
            EvaluationProgress::Missing(key) => fetch_missing(&source, &mut target, tip, key),
            EvaluationProgress::Pending => {}
        }
        crate::mining::submission::Solutions::new(&target.store)
            .discard_test_intents()
            .unwrap();
    }
    let (again, facts) = target.evaluate_cached(tip).unwrap();
    assert_eq!(again.primary.len(), source.profile.receipt_window());
    assert_eq!(facts.financial().unwrap().record, record);
    assert!(turns > 1, "cold join must span multiple evaluation turns");
}
