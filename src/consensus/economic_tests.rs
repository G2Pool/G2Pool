use super::*;
use crate::{
    node::Node,
    storage::{StorageLimits, Store},
};
use grin_core::core::Transaction;

#[test]
fn first_share_credits_the_newcomer_and_can_be_verified_by_the_prior_owner() {
    use crate::node::tests::{acquire, setup_with_difficulty, share, synchronized};
    use crate::wallet::payments::{tests::Offline, Payments};

    let (mut prior, prior_signer, prior_wallet, dir) = setup_with_difficulty(Some(10_240));
    let (parent, _) = share(&mut prior, &prior_signer, &prior_wallet);
    let wallet = Payments::create(&dir.path().join("newcomer"), Offline).unwrap();
    let signer = wallet.signer().unwrap();
    let mut newcomer = Node::start(
        prior.chain.clone(),
        prior.profile.clone(),
        Store::open(
            &dir.path().join("newcomer-pool"),
            prior.profile.pool_id,
            StorageLimits::default(),
        )
        .unwrap(),
        prior.limits.clone(),
        synchronized(),
    )
    .unwrap();
    acquire(&prior, &mut newcomer, parent);
    assert!(newcomer.store.wallet_catalogue().unwrap().is_none());
    let (tip, template) = share(&mut newcomer, &signer, &wallet);
    let unit = newcomer.profile.payout_unit();
    let subsidy = newcomer.profile.subsidy();
    let (finder, kernel) = crate::node::tests::finder_reward(&template);
    assert!([4, 5].into_iter().any(|units| {
        native::coupon_amount_valid(&finder, &kernel, subsidy - units * unit).unwrap()
    }));
    assert_eq!(template.job.parent, Parent::Receipt(parent));
    assert_eq!(template.job.account, signer.account());
    assert!(template.block.outputs().len() > 1);
    assert_eq!(
        template.block.kernels().len(),
        template.block.outputs().len() + crate::codec::BINDING_KERNEL_COUNT as usize
    );
    acquire(&newcomer, &mut prior, tip);
    assert_eq!(prior.parent().unwrap(), Parent::Receipt(tip));
    let view = prior.view().unwrap();
    let plan = Validator::bounded(
        &prior.store,
        &view,
        prior.limits.clone(),
        prior.cancel.clone(),
    )
    .plan(&Parent::Receipt(tip), &view.head, 0)
    .unwrap()
    .record;
    assert_eq!(
        plan.receipts
            .iter()
            .filter(|row| row.work_id == tip)
            .count(),
        1
    );
    assert_eq!(plan.receipts.len(), 2);
}

#[test]
fn real_uncle_payout_apportions_adjusted_owner_work() {
    // Native target 10,240 keeps all three graph-minimum shares inside the
    // payout work cap; AutomatedTesting's ordinary target can admit only one.
    let (mut left, signer, payments, dir) = crate::node::tests::setup_with_difficulty(Some(10_240));
    // Payout keeps four positions while retarget uses three receipts.
    left.profile.overrides.payout_receipts = Some(4);
    left.store
        .attach_native(left.chain.clone(), left.profile.clone())
        .unwrap();
    let open = |name: &str| {
        Node::start(
            left.chain.clone(),
            left.profile.clone(),
            Store::open(
                &dir.path().join(name),
                left.profile.pool_id,
                StorageLimits::default(),
            )
            .unwrap(),
            left.limits.clone(),
            crate::node::tests::synchronized(),
        )
        .unwrap()
    };
    let mut right = open("economic-right");
    let mut target = open("economic-target");
    let other_wallet = tempfile::tempdir().unwrap();
    let other_payments = crate::wallet::payments::Payments::create(
        other_wallet.path(),
        crate::wallet::payments::tests::Offline,
    )
    .unwrap();
    let other_signer = other_payments.signer().unwrap();
    let a = crate::node::tests::share(&mut left, &signer, &payments).0;
    let b = crate::node::tests::share(&mut right, &other_signer, &other_payments).0;
    crate::node::tests::acquire(&left, &mut target, a);
    crate::node::tests::acquire(&right, &mut target, b);
    let primary = target.revision().unwrap().tip.unwrap();
    let uncle = if primary == a { b } else { a };
    payments.forget_finder_reward();
    let (child, included) = crate::node::tests::share(&mut target, &signer, &payments);
    assert_eq!(included.job.uncles.0, vec![uncle]);
    let view = target.view().unwrap();
    let validator =
        || Validator::bounded(&target.store, &view, target.limits.clone(), target.cancel.clone());
    let parent = Parent::Receipt(child);
    let mut cold = validator();
    let financial = cold.plan(&parent, &view.head, 0).unwrap();
    let mut ranked = validator();
    ranked.seed(target.verified_facts(&view.head).unwrap());
    // Force a payout walk so it must replay the ranked frame.
    ranked.reuse_plans = false;
    let replay = ranked.plan(&parent, &view.head, 0).unwrap();
    assert_eq!(replay.record, financial.record);
    assert_eq!(ranked.dependencies().unwrap(), cold.dependencies().unwrap());
    let rows = &financial.record.receipts;
    assert_eq!(rows.len(), 3);
    assert!(rows.iter().all(|row| row.difficulty == rows[0].difficulty));
    assert_eq!(
        rows.iter()
            .map(|row| (row.work_id, row.class))
            .collect::<Vec<_>>(),
        vec![(child, 0), (uncle, 1), (primary, 0)]
    );
    let accounts = &financial.record.accounts;
    assert_eq!(accounts.len(), 2);
    // The child contributes six to the signer (five own work and one
    // inclusion bonus). The prospective primary takes the last interval.
    let signer_weight = if primary == a { 11 } else { 10 };
    let difficulty = u128::from(rows[0].difficulty);
    let historical = 15 * difficulty;
    let native = view.target(&view.head).unwrap().difficulty.to_num();
    let total = historical + 5 * u128::from(financial.record.difficulty.min(native));
    let digest = hash("PAYOUT_ROUNDING", &view.head.hash);
    let offset = u128::from_be_bytes(digest[..16].try_into().unwrap()) % total;
    let signer_first = signer.account() < other_signer.account();
    let first_weight = if signer_first {
        signer_weight
    } else {
        15 - signer_weight
    };
    let first_units = ((9 * first_weight * difficulty + offset) / total) as u16;
    let historical_units = ((9 * historical + offset) / total) as u16;
    assert_eq!(financial.record.current_units, 9 - historical_units);
    let (signer_units, other_units) = if signer_first {
        (first_units, historical_units - first_units)
    } else {
        (historical_units - first_units, first_units)
    };
    let expected = BTreeMap::from([
        (signer.account(), signer_units),
        (other_signer.account(), other_units),
    ]);
    assert_eq!(
        accounts
            .iter()
            .map(|account| (account.account, account.units))
            .collect::<BTreeMap<_, _>>(),
        expected
    );
    let unit = target.profile.payout_unit();
    for account in accounts {
        assert!(account
            .outcomes
            .iter()
            .all(|outcome| outcome.verdict == CouponVerdict::Payable));
        assert_eq!(
            account
                .outcomes
                .iter()
                .map(|outcome| outcome.value)
                .sum::<u64>(),
            u64::from(account.units) * unit
        );
    }
    assert_eq!(financial.record.paid, u64::from(historical_units) * unit);
    assert_eq!(
        financial.record.paid + financial.record.finder,
        target.profile.subsidy()
    );
    let fees = 2 * unit;
    let with_fees = Validator::bounded(
        &target.store,
        &view,
        target.limits.clone(),
        target.cancel.clone(),
    )
    .plan(&Parent::Receipt(child), &view.head, fees)
    .unwrap();
    assert_eq!(with_fees.record.accounts, financial.record.accounts);
    assert_eq!(with_fees.record.finder, financial.record.finder + fees);
    let template =
        crate::node::tests::prepare_template(&mut target, &signer, &payments, Transaction::empty())
            .unwrap();
    crate::node::tests::assert_finder_amount(
        &template,
        target.profile.subsidy() - u64::from(other_units) * unit,
    );
    for (owner, output, kernel) in &financial.coupons {
        let included = *owner != signer.account();
        assert_eq!(template.block.outputs().contains(output), included);
        assert_eq!(template.block.kernels().contains(kernel), included);
    }
    target.view().unwrap().candidate(&template.block).unwrap();

    // The two extensions push the original primary's body out. Its core
    // still authenticates the uncle's placement and older job payouts.
    let (grandchild, _) = crate::node::tests::share(&mut target, &signer, &payments);
    let view = target.view().unwrap();
    let bytes = target.store.read(Key::new(Kind::Core, grandchild)).unwrap();
    let work = Work::verify(&bytes, &view).unwrap();
    struct Interrupted<'a> {
        store: &'a Store,
        missing: std::cell::Cell<Option<Key>>,
    }
    impl Source for Interrupted<'_> {
        fn read(&self, key: Key) -> Result<Arc<[u8]>> {
            if self.missing.get() == Some(key) {
                return Err(Error::Unavailable(key));
            }
            self.store.read(key)
        }
    }
    let other_inventory = accounts
        .iter()
        .find(|account| account.account == other_signer.account())
        .unwrap()
        .inventory;
    let missing = Key::new(Kind::Inventory, other_inventory);
    let interrupted = Interrupted {
        store: &target.store,
        missing: std::cell::Cell::new(Some(missing)),
    };
    let mut validator =
        Validator::bounded(&interrupted, &view, target.limits.clone(), target.cancel.clone());
    assert!(matches!(
        validator.settlement_for(&work),
        Err(Error::Unavailable(key)) if key == missing
    ));
    let inputs = validator.payout_inputs.as_ref().unwrap();
    assert_eq!(inputs.entries.len(), rows.len());
    assert!(!inputs.inventories.is_empty());
    assert!(inputs.inventories.len() < inputs.entries.len());
    validator.traces.clear();
    interrupted.missing.set(None);
    let settlement = validator.settlement_for(&work).unwrap();
    assert!(validator.payout_inputs.is_none());
    let certificate = Trace::join(validator.traces.iter().cloned());
    let mut replay =
        Validator::bounded(&target.store, &view, target.limits.clone(), target.cancel.clone());
    replay.seed(&validator.facts);
    replay.require(&certificate).unwrap();
    assert_eq!(
        replay.dependencies().unwrap(),
        validator.dependencies().unwrap()
    );
    let expected = financial.settle(work.job.account);
    assert_eq!(settlement.finder, expected.finder);
    // Grin's Output equality ignores rangeproof bytes.
    for ((actual_output, actual_kernel), (expected_output, expected_kernel)) in
        settlement.coupons.iter().zip(&expected.coupons)
    {
        assert_eq!(
            native::native_bytes(actual_output).unwrap(),
            native::native_bytes(expected_output).unwrap()
        );
        assert_eq!(actual_kernel, expected_kernel);
    }
    assert_eq!(settlement.coupons.len(), expected.coupons.len());
    let (tip, _) = crate::node::tests::share(&mut target, &signer, &payments);
    let view = target.view().unwrap();
    let mut warm = Validator::bounded(
        &target.store,
        &view,
        target.limits.clone(),
        target.cancel.clone(),
    );
    warm.seed(target.verified_facts(&view.head).unwrap());
    let (warm, warm_facts) = warm.evaluate_with_facts(tip).unwrap();
    let (cold, cold_facts) = Validator::bounded(
        &target.store,
        &view,
        target.limits.clone(),
        target.cancel.clone(),
    )
    .evaluate_with_facts(tip)
    .unwrap();
    assert_eq!(warm.required, cold.required);
    assert_eq!(warm_facts.replay_pins(), cold_facts.replay_pins());
    assert!(cold.required.contains(&Key::new(Kind::Core, primary)));
    let finder = |id| Key::new(Kind::Finder, cold_facts.work(id).unwrap().job().finder_reward);
    assert!(!cold.required.contains(&finder(primary)));
    assert!(cold.required.contains(&finder(uncle)));
    assert_eq!(
        cold_facts.branch().unwrap().full(4, 0),
        BTreeSet::from([tip, grandchild, child, uncle])
    );
    let warm = &warm_facts.financial().unwrap().record;
    let cold = &cold_facts.financial().unwrap().record;
    assert_eq!(warm, cold);
    assert_eq!(
        cold.receipts
            .iter()
            .map(|row| row.work_id)
            .collect::<Vec<_>>(),
        vec![tip, grandchild, child]
    );
}
