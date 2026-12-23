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
        &mut EvalState::default(),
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
    // Ensure `child` allocates a distinct finder reward from `primary` on the same Grin head.
    payments
        .finder_reward(&signer, &target.view().unwrap().head, 1)
        .unwrap();
    let (child, included) = crate::node::tests::share(&mut target, &signer, &payments);
    assert_eq!(included.job.uncles.0, vec![uncle]);
    let view = target.view().unwrap();
    let parent = Parent::Receipt(child);
    let mut cold_state = EvalState::default();
    let mut cold = Validator::bounded(
        &target.store,
        &view,
        target.limits.clone(),
        target.cancel.clone(),
        &mut cold_state,
    );
    let financial = cold.plan(&parent, &view.head, 0).unwrap();
    let mut ranked_state = EvalState::default();
    let mut ranked = Validator::bounded(
        &target.store,
        &view,
        target.limits.clone(),
        target.cancel.clone(),
        &mut ranked_state,
    );
    ranked.seed(target.verified_facts(&view.head).unwrap());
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
    // The child contributes 21 to the signer (20 own work and one inclusion
    // bonus) when it extends the signer's primary. The prospective primary
    // takes the last interval.
    let signer_weight = if primary == a { 41 } else { 37 };
    let difficulty = u128::from(rows[0].difficulty);
    let native = view.target(&view.head).unwrap().difficulty.to_num();
    let current_weight = 20 * u128::from(financial.record.difficulty.min(native));
    let weights = BTreeMap::from([
        (signer.account(), signer_weight * difficulty),
        (other_signer.account(), (57 - signer_weight) * difficulty),
    ]);
    let mut allocate = apportion(9, &view.head.hash, 57 * difficulty + current_weight);
    let expected: BTreeMap<_, _> = weights
        .into_iter()
        .map(|(owner, weight)| (owner, allocate(weight)))
        .collect();
    assert_eq!(financial.record.current_units, allocate(current_weight));
    let historical_units = expected.values().sum::<u16>();
    assert_eq!(historical_units + financial.record.current_units, 9);
    let other_units = expected[&other_signer.account()];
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
        &mut EvalState::default(),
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
    let (tip, _) = crate::node::tests::share(&mut target, &signer, &payments);
    let view = target.view().unwrap();
    let mut state = EvalState::default();
    let mut warm = Validator::bounded(
        &target.store,
        &view,
        target.limits.clone(),
        target.cancel.clone(),
        &mut state,
    );
    warm.seed(target.verified_facts(&view.head).unwrap());
    let (warm, warm_facts) = warm.evaluate_with_facts(tip).unwrap();
    let (cold, cold_facts) = Validator::bounded(
        &target.store,
        &view,
        target.limits.clone(),
        target.cancel.clone(),
        &mut EvalState::default(),
    )
    .evaluate_with_facts(tip)
    .unwrap();
    assert_eq!(warm.required, cold.required);
    assert_eq!(warm_facts.pins(), cold_facts.pins());
    assert!(cold.required.contains(&Key::new(Kind::Core, primary)));
    let finder = |id| {
        Key::new(
            Kind::Finder,
            cold_facts.work(id).unwrap().job().finder_reward,
        )
    };
    assert!(!cold.required.contains(&finder(primary)));
    assert!(cold.required.contains(&finder(uncle)));
    assert_eq!(
        cold_facts.branch().unwrap().full(4, 0),
        BTreeSet::from([tip, grandchild, child, uncle])
    );
    let warm = &warm_facts.zero_fee_plan().unwrap().record;
    let cold = &cold_facts.zero_fee_plan().unwrap().record;
    assert_eq!(warm, cold);
    assert_eq!(
        cold.receipts
            .iter()
            .map(|row| row.work_id)
            .collect::<Vec<_>>(),
        vec![tip, grandchild, child]
    );
}
