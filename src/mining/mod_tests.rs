use super::*;

impl Preparation {
    pub(crate) fn run<C: grin_wallet_libwallet::NodeClient + 'static>(
        self,
        wallet: &Signer,
        payments: &crate::wallet::payments::Payments<C>,
        select_transactions: impl FnMut(&native::View<'_>, u64, usize, bool) -> Result<Transaction>,
    ) -> Result<Prepared> {
        Ok(self
            .prepare(wallet, payments, None, select_transactions)?
            .expect("a new template was requested"))
    }
}

impl Template {
    pub(crate) fn native_target(&self) -> u64 {
        self.native_target
    }

    pub fn pins(&self) -> BTreeSet<Key> {
        self.dependencies
            .iter()
            .copied()
            .chain(
                self.share_material(&self.block.header)
                    .map(|object| object.key),
            )
            .collect()
    }
}

#[test]
fn cross_anchor_uncle_is_paid_after_collection_and_cold_join() {
    use crate::node::tests::{
        acquire, native_block, setup_with_difficulty, share_at, synchronized,
    };
    use crate::storage::{StorageLimits, Store};
    use crate::wallet::payments::{tests::Offline, Payments};

    let (mut left, old_signer, old_wallet, dir) = setup_with_difficulty(Some(10_240));
    let chain = left.chain.clone();
    let profile = left.profile.clone();
    let open = |name| {
        Node::start(
            chain.clone(),
            profile.clone(),
            Store::open(
                &dir.path().join(name),
                profile.pool_id,
                StorageLimits::default(),
            )
            .unwrap(),
            crate::limits::Limits::default(),
            synchronized(),
        )
        .unwrap()
    };
    let new_wallet = Payments::create(&dir.path().join("new-wallet"), Offline).unwrap();
    let new_signer = new_wallet.signer().unwrap();
    let mut right = open("new-branch");
    // Keep assigned targets independent of fixture speed. At a burst
    // target the uncle's small allocation can round down to zero.
    let start = crate::unix_now_i64() - 60;
    let (parent, _) = share_at(&mut left, &old_signer, &old_wallet, Some(start));
    acquire(&left, &mut right, parent);
    let (older, old_job) = share_at(&mut left, &old_signer, &old_wallet, Some(start + 10));
    let (old_tip, _) = share_at(&mut left, &old_signer, &old_wallet, Some(start + 20));

    let block = native_block(&left, &chain.head_header().unwrap(), 91001);
    chain
        .process_block(block, grin_chain::Options::MINE)
        .unwrap();
    let (_, new_job) = share_at(&mut right, &new_signer, &new_wallet, Some(start + 10));
    assert_eq!(old_job.job.parent, new_job.job.parent);
    assert_eq!(new_job.job.anchor.height, old_job.job.anchor.height + 1);
    share_at(&mut right, &new_signer, &new_wallet, Some(start + 20));
    let (extended, _) = share_at(&mut right, &new_signer, &new_wallet, Some(start + 30));
    acquire(&left, &mut right, old_tip);
    assert_eq!(right.parent().unwrap(), Parent::Receipt(extended));
    assert!(right
        .store
        .heads()
        .unwrap()
        .iter()
        .all(|head| head.tip != older));
    let (included, job) = share_at(&mut right, &new_signer, &new_wallet, Some(start + 40));
    assert_eq!(job.job.uncles.0, vec![older]);

    // Relay the uncle from the selected history's own dependency closure.
    right.store.retire_batch(&[old_tip]).unwrap();
    let now = crate::unix_now();
    right.collect_turn(now, &BTreeSet::new()).unwrap();
    right
        .collect_turn(now + crate::storage::ACQUISITION_LIFETIME, &BTreeSet::new())
        .unwrap();
    let mut joining = open("cold-branch");
    let result = acquire(&right, &mut joining, included);
    assert!(result
        .required
        .contains(&Key::new(Kind::Finder, old_job.job.finder_reward)));
    let payout = |node: &Node, warm| {
        let view = node.view().unwrap();
        let mut validator =
            Validator::bounded(&node.store, &view, node.limits.clone(), node.cancel.clone());
        if warm {
            validator.seed(node.verified_facts(&view.head).unwrap());
        }
        validator
            .plan(&Parent::Receipt(included), &view.head, 0)
            .unwrap()
            .record
    };
    let record = payout(&right, true);
    assert_eq!(payout(&joining, false), record);
    assert!(record
        .receipts
        .iter()
        .any(|r| r.work_id == older && r.class == 1));
    assert!(record
        .accounts
        .iter()
        .any(|a| a.account == old_signer.account() && a.payable() > 0));
}

#[test]
fn selected_uncle_dependencies_are_covered_by_branch_evaluation_and_template_pins() {
    use crate::node::tests::{
        acquire, losing_share_with_transaction, setup_with_difficulty, synchronized,
    };
    let (first, signer, payments, dir) = setup_with_difficulty(Some(10_240));
    let mut producers = vec![first];
    let mut tips = Vec::new();
    for i in 0..3 {
        if i > 0 {
            let node = Node::start(
                producers[0].chain.clone(),
                producers[0].profile.clone(),
                crate::storage::Store::open(
                    &dir.path().join(format!("producer-{i}")),
                    producers[0].profile.pool_id,
                    crate::storage::StorageLimits::default(),
                )
                .unwrap(),
                crate::limits::Limits::default(),
                synchronized(),
            )
            .unwrap();
            producers.push(node);
        }
        // Keep historical finder objects distinct even at one Grin anchor.
        payments.forget_finder_reward();
        let (tip, _) = losing_share_with_transaction(
            &mut producers[i],
            &signer,
            &payments,
            Transaction::empty(),
            None,
        );
        tips.push(tip);
    }
    let mut target = Node::start(
        producers[0].chain.clone(),
        producers[0].profile.clone(),
        crate::storage::Store::open(
            &dir.path().join("target"),
            producers[0].profile.pool_id,
            crate::storage::StorageLimits::default(),
        )
        .unwrap(),
        crate::limits::Limits::default(),
        synchronized(),
    )
    .unwrap();
    // Reverse arrival order exercises a different incumbent from the stored
    // ID order; truncation must still return a sorted, exact selected set.
    for i in (0..3).rev() {
        acquire(&producers[i], &mut target, tips[i]);
    }
    for seeded in [false, true] {
        let view = target.view().unwrap();
        let facts = if seeded {
            target.verified_facts(&view.head)
        } else {
            None
        };
        let parent = target.parent().unwrap();
        let Parent::Receipt(selected_tip) = parent else {
            panic!("target should select a receipt");
        };
        let selected = uncles(
            &target.store.snapshot().unwrap(),
            &view,
            &parent,
            UncleBudget {
                limits: &target.limits,
                cancel: &target.cancel,
                facts,
            },
            &|| Ok(()),
        )
        .unwrap();
        let expected_tips: BTreeSet<_> = tips
            .iter()
            .copied()
            .filter(|tip| *tip != selected_tip)
            .collect();
        assert_eq!(
            selected
                .iter()
                .map(|uncle| uncle.tip)
                .collect::<BTreeSet<_>>(),
            expected_tips
        );
        assert!(selected.windows(2).all(|w| w[0].tip < w[1].tip));
        for uncle in selected {
            let mut validator = Validator::bounded(
                &target.store,
                &view,
                target.limits.clone(),
                target.cancel.clone(),
            );
            if let Some(facts) = facts {
                validator.seed(facts);
            }
            let (_, expected) = validator.evaluate_with_facts(uncle.tip).unwrap();
            assert!(uncle.required.is_subset(&expected.replay_pins()));
            for other in tips.iter().filter(|id| **id != uncle.tip) {
                assert!(
                    !uncle.required.contains(&Key::new(Kind::Core, *other)),
                    "unselected root is not a dependency"
                );
            }
        }
    }

    let template = WalletPreparation::new(&mut target, signer.account())
        .unwrap()
        .run(&signer, &payments)
        .unwrap()
        .resume(&mut target)
        .unwrap()
        .run(&signer, &payments, |_, _, _, _| Ok(Transaction::empty()))
        .unwrap()
        .finish(&mut target)
        .unwrap();
    assert_eq!(template.job.uncles.0.len(), 2);
    let pins = template.pins();
    assert!(pins.contains(&Key::new(Kind::Inventory, template.job.inventory)));
    assert!(pins.iter().all(|key| key.kind != Kind::CouponPage));
    let view = target.view().unwrap();
    view.candidate(&template.block).unwrap();
    for tip in &template.job.uncles.0 {
        let required = Validator::bounded(
            &target.store,
            &view,
            target.limits.clone(),
            target.cancel.clone(),
        )
        .uncle_dependencies(*tip, |_| true)
        .unwrap()
        .unwrap();
        assert!(required.is_subset(&pins));
    }
    target.limits.duration = std::time::Duration::ZERO;
    let basic = WalletPreparation::new(&mut target, signer.account())
        .unwrap()
        .run(&signer, &payments)
        .unwrap()
        .resume(&mut target)
        .unwrap()
        .run(&signer, &payments, |_, _, _, _| Ok(Transaction::empty()))
        .unwrap()
        .finish(&mut target)
        .unwrap();
    assert!(
        basic.job.uncles.0.is_empty(),
        "optional exhaustion preserves basic template"
    );
    target.view().unwrap().candidate(&basic.block).unwrap();
}

#[test]
fn failed_uncle_candidate_does_not_leak_dependencies_into_later_checks() {
    use crate::node::tests::{
        acquire, losing_share_with_transaction, setup_with_difficulty, synchronized,
    };
    use crate::objects::Source;
    use std::cell::Cell;
    use std::sync::Arc;

    let (first, signer, payments, dir) = setup_with_difficulty(Some(10_240));
    let mut producers = vec![first];
    let mut tips = Vec::new();
    let mut finder_keys = Vec::new();
    for i in 0..2 {
        if i > 0 {
            let node = Node::start(
                producers[0].chain.clone(),
                producers[0].profile.clone(),
                crate::storage::Store::open(
                    &dir.path().join(format!("producer-{i}")),
                    producers[0].profile.pool_id,
                    crate::storage::StorageLimits::default(),
                )
                .unwrap(),
                crate::limits::Limits::default(),
                synchronized(),
            )
            .unwrap();
            producers.push(node);
        }
        payments.forget_finder_reward();
        let (tip, template) = losing_share_with_transaction(
            &mut producers[i],
            &signer,
            &payments,
            Transaction::empty(),
            None,
        );
        tips.push(tip);
        finder_keys.push(Key::new(Kind::Finder, template.job.finder_reward));
    }
    let mut target = Node::start(
        producers[0].chain.clone(),
        producers[0].profile.clone(),
        crate::storage::Store::open(
            &dir.path().join("target"),
            producers[0].profile.pool_id,
            crate::storage::StorageLimits::default(),
        )
        .unwrap(),
        crate::limits::Limits::default(),
        synchronized(),
    )
    .unwrap();
    for i in (0..2).rev() {
        acquire(&producers[i], &mut target, tips[i]);
    }
    struct Failing<'a> {
        store: &'a crate::storage::Store,
        missing: Cell<Option<Key>>,
    }
    impl Source for Failing<'_> {
        fn read(&self, key: Key) -> Result<Arc<[u8]>> {
            if self.missing.get() == Some(key) {
                return Err(Error::Unavailable(key));
            }
            self.store.read(key)
        }
    }
    let view = target.view().unwrap();
    let source = Failing {
        store: &target.store,
        missing: Cell::new(None),
    };
    let missing = finder_keys[0];
    let mut validator =
        Validator::bounded(&source, &view, target.limits.clone(), target.cancel.clone());
    source.missing.set(Some(missing));
    assert!(matches!(
        validator.uncle_dependencies(tips[0], |_| true),
        Err(Error::Unavailable(key)) if key == missing
    ));
    source.missing.set(None);
    let required = validator
        .uncle_dependencies(tips[1], |_| true)
        .unwrap()
        .unwrap();
    let mut fresh =
        Validator::bounded(&source, &view, target.limits.clone(), target.cancel.clone());
    assert_eq!(
        fresh
            .uncle_dependencies(tips[1], |_| true)
            .unwrap()
            .unwrap(),
        required
    );
    assert!(!required.contains(&Key::new(Kind::Core, tips[0])));
}

#[test]
fn sparse_payout_fills_native_weight_and_pays_all_transaction_fees() {
    use crate::node::tests::setup;
    use crate::node::tests::{native_block, native_reward_key};
    use grin_core::{
        core::{FeeFields, KernelFeatures},
        libtx::{build, tx_fee, ProofBuilder},
    };

    let (node, signer, payments, _dir) = setup();
    let funding = 92_000;
    for child in funding..funding + 12 {
        let block = native_block(&node, &node.chain.head_header().unwrap(), child);
        node.chain
            .process_block(block, grin_chain::Options::MINE)
            .unwrap();
    }
    let subsidy = node.profile.subsidy();
    let fee = tx_fee(7, 10, 1);
    let (keys, _) = native_reward_key(funding);
    let mut transfers = Vec::new();
    for index in 0..7 {
        let (_, input) = native_reward_key(funding + index);
        transfers.push(build::coinbase_input(subsidy, input));
    }
    for index in 0..10 {
        let (_, output) = native_reward_key(funding + 100 + index);
        let value = (7 * subsidy - fee) / 10;
        let remainder = (7 * subsidy - fee) % 10;
        transfers.push(build::output(
            value + if index == 0 { remainder } else { 0 },
            output,
        ));
    }
    let transaction = build::transaction(
        KernelFeatures::Plain {
            fee: FeeFields::new(0, fee).unwrap(),
        },
        &transfers,
        &keys,
        &ProofBuilder::new(&keys),
    )
    .unwrap();
    let kernel = transaction.kernels()[0];
    let node = std::sync::Arc::new(std::sync::Mutex::new(node));
    let prepared =
        Template::prepare_unpublished(&node, &signer, &payments, None, |_, limit, _, _| {
            transaction
                .body
                .validate_read(Weighting::AsLimitedTransaction(limit))
                .unwrap();
            assert!(transaction
                .body
                .validate_read(Weighting::AsLimitedTransaction(limit - 1))
                .is_err());
            Ok(transaction.clone())
        })
        .unwrap()
        .unwrap();
    let mut node = node.lock().unwrap();
    let template = prepared.finish(&mut node).unwrap();
    assert_eq!(
        template.block.body.weight(),
        grin_core::global::max_block_weight()
    );
    assert!(template.block.kernels().contains(&kernel));
    crate::node::tests::assert_finder_amount(&template, subsidy + fee);
    node.view().unwrap().candidate(&template.block).unwrap();
}

#[test]
fn published_wallet_catalogue_invalidates_ready_preparation() {
    use crate::node::tests::setup;

    let (mut node, wallet, payments, _dir) = setup();
    let mut ready = WalletPreparation::new(&mut node, wallet.account())
        .unwrap()
        .run(&wallet, &payments)
        .unwrap();
    node.store
        .publish_wallet_catalogue(&mut ready.registration)
        .unwrap();
    assert!(matches!(ready.resume(&mut node), Err(Error::View)));
}

#[test]
fn catalogue_renews_when_view_advances_before_resume() {
    use crate::node::tests::{native_block, setup};

    let (mut node, wallet, payments, _dir) = setup();
    let prepare = |node: &mut Node| {
        WalletPreparation::new(node, wallet.account())
            .unwrap()
            .run(&wallet, &payments)
            .unwrap()
    };
    let catalogue = |ready: &WalletReady| {
        ready
            .registration
            .objects
            .iter()
            .filter(|object| object.key.kind == Kind::CouponPage)
            .flat_map(|object| decode::<CouponPage>(&object.bytes).unwrap().coupons.0)
            .collect::<Vec<_>>()
    };
    let ready = prepare(&mut node);
    let before = catalogue(&ready);
    assert_eq!(
        before.len(),
        usize::from(node.profile.coupon_rows()) * COUPON_LEAVES_PER_ROW
    );
    let old = ready.registration.inventory;
    let parent = node.chain.head_header().unwrap();
    let block = native_block(&node, &parent, 89_002);
    node.chain
        .process_block(block, grin_chain::Options::MINE)
        .unwrap();
    assert!(matches!(ready.resume(&mut node), Err(Error::View)));
    assert!(node.store.wallet_catalogue().unwrap().is_none());

    let ready = prepare(&mut node);
    let after = catalogue(&ready);
    assert_ne!(ready.registration.inventory, old);
    assert_eq!(before.len(), after.len());
    for (previous, current) in before.iter().zip(after) {
        assert_eq!(previous.reward, current.reward);
        assert_ne!(previous.owner_auth, current.owner_auth);
    }
    ready.resume(&mut node).unwrap();
}

#[test]
fn prepared_template_is_fenced_by_native_view_advance() {
    use crate::node::tests::{native_block, prepare_template, setup};

    let (mut node, wallet, payments, _dir) = setup();
    let prepared = WalletPreparation::new(&mut node, wallet.account())
        .unwrap()
        .run(&wallet, &payments)
        .unwrap()
        .resume(&mut node)
        .unwrap()
        .run(&wallet, &payments, |_, _, _, _| Ok(Transaction::empty()))
        .unwrap();
    let saved = node.store.wallet_catalogue().unwrap().unwrap();
    let head = node.chain.head_header().unwrap();
    let block = native_block(&node, &head, 200);
    node.chain
        .process_block(block, grin_chain::Options::MINE)
        .unwrap();
    assert!(matches!(prepared.finish(&mut node), Err(Error::View)));
    assert_eq!(node.store.wallet_catalogue().unwrap(), Some(saved.clone()));
    let refreshed = prepare_template(&mut node, &wallet, &payments, Transaction::empty()).unwrap();
    assert_eq!(refreshed.job.anchor.height, 1);
    assert_ne!(node.store.wallet_catalogue().unwrap(), Some(saved));
}
