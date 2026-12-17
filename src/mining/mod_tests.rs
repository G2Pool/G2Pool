use super::*;

#[test]
fn unpublished_job_retries_a_zero_binding_offset() {
    use crate::node::tests::{prepare_template, setup};

    let (mut node, wallet, payments, _dir) = setup();
    let template = prepare_template(&mut node, &wallet, &payments, Transaction::empty()).unwrap();
    let job = template.job;
    let parent_offset = template.block.header.total_kernel_offset;
    let tx_offset = BlindingFactor::zero();
    assert!(matches!(
        native::binding_kernel(&parent_offset, &parent_offset, &tx_offset),
        Err(Error::Invalid("binding offset"))
    ));

    let replacement = wallet.sign_job(&job).unwrap();
    let mut signatures = [template.job_signature, replacement].into_iter();
    let (signature, offset, binding) = bind_job(&job, &parent_offset, &tx_offset, || {
        Ok(signatures
            .next()
            .expect("a fresh signature resolves the collision"))
    })
    .unwrap();
    assert_eq!(signature, replacement);
    assert_eq!(offset.as_ref(), job.offset(&signature).unwrap());
    assert_eq!(
        binding,
        native::binding_kernel(&offset, &parent_offset, &tx_offset).unwrap()
    );
}

#[test]
fn dormant_sibling_remains_eligible_under_one_optional_budget() {
    let (mut left, signer, payments, dir) = crate::node::tests::setup();
    let mut right = Node::start(
        left.chain.clone(),
        left.profile.clone(),
        crate::storage::Store::open(
            &dir.path().join("uncle-right"),
            left.profile.pool_id,
            crate::storage::StorageLimits::default(),
        )
        .unwrap(),
        crate::limits::Limits::default(),
        crate::node::tests::synchronized(),
    )
    .unwrap();
    let (shared, shared_job) = crate::node::tests::share(&mut left, &signer, &payments);
    crate::node::tests::acquire(&left, &mut right, shared);
    // Both siblings build on the same primary at the same native anchor.
    payments.forget_finder_reward();
    let (a, left_job) = crate::node::tests::share(&mut left, &signer, &payments);
    let (b, right_job) = crate::node::tests::share(&mut right, &signer, &payments);
    let mut target = Node::start(
        left.chain.clone(),
        left.profile.clone(),
        crate::storage::Store::open(
            &dir.path().join("uncle-target"),
            left.profile.pool_id,
            crate::storage::StorageLimits::default(),
        )
        .unwrap(),
        crate::limits::Limits::default(),
        crate::node::tests::synchronized(),
    )
    .unwrap();
    crate::node::tests::acquire(&left, &mut target, a);
    crate::node::tests::acquire(&right, &mut target, b);
    let selected = target.revision().unwrap().tip.unwrap();
    let (sibling, sibling_job) = if selected == a { (b, right_job) } else { (a, left_job) };
    let block =
        crate::node::tests::native_block(&left, &left.chain.head_header().unwrap(), 91000);
    left.chain
        .process_block(block, grin_chain::Options::MINE)
        .unwrap();
    // The daemon can start preparing once it has a parent, before it
    // finishes comparing the other retained heads in the background.
    for _ in 0..200 {
        if target.parent().is_ok() {
            break;
        }
        let Some(recovery) = target.prepare_recovery().unwrap() else {
            break;
        };
        target.finish_recovery(recovery.run()).unwrap();
    }
    assert_eq!(target.revision().unwrap().tip, Some(selected));
    let view = target.view().unwrap();
    assert!(
        target
            .store
            .heads()
            .unwrap()
            .iter()
            .any(|head| head.tip == sibling && head.anchor != view.head),
        "test must exercise an actually dormant, old-view sibling"
    );
    let parent = Parent::Receipt(selected);
    let limits = target.limits.clone();
    let result = uncles(
        &target.store,
        &view,
        &parent,
        UncleBudget {
            limits: &limits,
            cancel: &target.cancel,
            facts: None,
        },
        &|| Ok(()),
    )
    .unwrap();
    assert_eq!(result.len(), 1);
    assert_eq!(result[0].tip, sibling);
    assert!(result[0].required.contains(&Key::new(Kind::Core, shared)));
    assert!(result[0]
        .required
        .contains(&Key::new(Kind::Finder, sibling_job.job.finder_reward)));
    assert!(!result[0]
        .required
        .contains(&Key::new(Kind::Finder, shared_job.job.finder_reward)));
    let select = |facts| {
        uncles(
            &target.store,
            &view,
            &parent,
            UncleBudget {
                limits: &limits,
                cancel: &target.cancel,
                facts,
            },
            &|| Ok(()),
        )
        .unwrap()
    };
    let warm = select(target.verified_facts(&view.head));
    assert_eq!(warm.len(), 1);
    assert_eq!(warm[0].tip, sibling);
    assert_eq!(warm[0].required, result[0].required);
    let exhausted = crate::limits::Limits {
        duration: std::time::Duration::ZERO,
    };
    assert!(
        uncles(
            &target.store,
            &view,
            &parent,
            UncleBudget {
                limits: &exhausted,
                cancel: &target.cancel,
                facts: None,
            },
            &|| Ok(()),
        )
        .unwrap()
        .is_empty(),
        "optional resource exhaustion omits uncle rather than failing template"
    );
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
    right.store.retire(old_tip).unwrap();
    let cutoff = crate::unix_now_i64() + 1;
    assert!((0..32).any(|_| !right.collect_turn(cutoff, &|_| false).unwrap().pending()));
    let mut joining = open("cold-branch");
    let result = acquire(&right, &mut joining, included);
    assert!(result.required.contains(&Key::new(Kind::Finder, old_job.job.finder_reward)));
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

mod reuse_tests {
    use super::*;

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
        for cap in [1, 2] {
            for seeded in [false, true] {
                let mut profile = target.profile.clone();
                profile.max_uncles = cap;
                let view =
                    native::View::pin(&target.chain, profile, crate::unix_now_i64())
                        .unwrap();
                let facts = if seeded {
                    target.verified_facts(&view.head)
                } else {
                    None
                };
                let selected = uncles(
                    &target.store,
                    &view,
                    &target.parent().unwrap(),
                    UncleBudget {
                        limits: &target.limits,
                        cancel: &target.cancel,
                        facts,
                    },
                    &|| Ok(()),
                )
                .unwrap();
                assert_eq!(selected.len(), usize::from(cap));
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
        }
        let parent_pins = target
            .verified_facts(&target.revision().unwrap().anchor)
            .unwrap()
            .replay_pins()
            .into_iter()
            .filter(|key| key.kind != Kind::CouponPage)
            .collect::<BTreeSet<_>>();
        let prepared = WalletPreparation::new(&mut target, signer.account())
            .unwrap()
            .run(&signer, &payments)
            .unwrap()
            .resume(&mut target)
            .unwrap()
            .run(&signer, &payments, |_, _, _| Ok(Transaction::empty()))
            .unwrap();
        let supplied: std::collections::BTreeSet<_> = prepared
            .template
            .material
            .iter()
            .map(|object| object.key)
            .collect();
        let parent = prepared.template.parent_dependencies.as_ref().unwrap();
        assert_eq!(parent.keys().collect::<BTreeSet<_>>(), parent_pins);
        assert!(prepared.template.dependencies.is_disjoint(&parent_pins));
        assert!(prepared.template.dependencies.is_disjoint(&supplied));
        assert_eq!(
            prepared
                .bindings
                .keys()
                .copied()
                .collect::<std::collections::BTreeSet<_>>(),
            prepared.template.dependencies
        );
        assert!(
            prepared
                .template
                .material
                .iter()
                .any(|object| object.key.kind == Kind::RewardAppend
                    && parent.contains(object.key)),
            "empty append proof overlaps a historical selected dependency"
        );
        assert!(parent_pins.iter().all(|key| key.kind != Kind::Transaction));
        assert!(
            prepared.bindings.keys().any(|key| key.kind == Kind::Finder),
            "distinct historical material keeps its binding"
        );
        let template = prepared.finish(&mut target).unwrap();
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
            .run(&signer, &payments, |_, _, _| Ok(Transaction::empty()))
            .unwrap()
            .finish(&mut target)
            .unwrap();
        assert!(
            basic.job.uncles.0.is_empty(),
            "optional exhaustion preserves basic template"
        );
        assert!(std::sync::Arc::ptr_eq(
            template.parent_dependencies.as_ref().unwrap(),
            basic.parent_dependencies.as_ref().unwrap(),
        ));
        target.view().unwrap().candidate(&basic.block).unwrap();
    }
}

mod phase_tests {
    use super::*;
    use crate::node::tests::setup;

    #[test]
    fn unchanged_mining_inputs_keep_the_signed_job_until_refresh() {
        use crate::node::tests::{native_block, prepare_template};
        use std::{
            sync::{Arc, Mutex},
            time::{Duration, Instant},
        };

        let (mut node, signer, payments, _dir) = setup();
        let current =
            prepare_template(&mut node, &signer, &payments, Transaction::empty()).unwrap();
        let node = Arc::new(Mutex::new(node));
        let prepare = |refresh| {
            Template::prepare_unpublished(
                &node,
                &signer,
                &payments,
                Some((&current, refresh)),
                |_, _, _| Ok(Transaction::empty()),
            )
            .unwrap()
        };
        assert!(prepare(Instant::now() + Duration::from_secs(60)).is_none());
        let replacement = prepare(Instant::now())
            .unwrap()
            .finish(&mut node.lock().unwrap())
            .unwrap();
        assert_eq!(replacement.revision, current.revision);
        assert_eq!(replacement.job.transaction_only, current.job.transaction_only);
        assert_eq!(replacement.job.finder_reward, current.job.finder_reward);
        assert_ne!(replacement.job_signature, current.job_signature);
        assert_ne!(
            replacement.block.header.total_kernel_offset,
            current.block.header.total_kernel_offset
        );

        let mut node = node.lock().unwrap();
        let block = native_block(&node, &node.chain.head_header().unwrap(), 92_000);
        node.chain
            .process_block(block, grin_chain::Options::MINE)
            .unwrap();
        let next = prepare_template(&mut node, &signer, &payments, Transaction::empty()).unwrap();
        assert_eq!(next.job.finder_value, current.job.finder_value);
        assert_ne!(next.job.finder_reward, current.job.finder_reward);
    }

    #[test]
    fn sparse_payout_fills_native_weight_and_pays_all_transaction_fees() {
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
        let subsidy = node.profile.subsidy;
        let fee = tx_fee(10, 10, 1);
        let (keys, _) = native_reward_key(funding);
        let mut transfers = Vec::new();
        for index in 0..10 {
            let (_, input) = native_reward_key(funding + index);
            let (_, output) = native_reward_key(funding + 100 + index);
            transfers.push(build::coinbase_input(subsidy, input));
            transfers.push(build::output(
                if index == 0 { subsidy - fee } else { subsidy },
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
        let prepared = Template::prepare_unpublished(&node, &signer, &payments, None, |_, limit, _| {
            assert_eq!(transaction.weight(), 223);
            assert_eq!(limit, 247);
            transaction
                .body
                .validate_read(Weighting::AsLimitedTransaction(limit))
                .unwrap();
            assert!(transaction
                .body
                .validate_read(Weighting::AsLimitedTransaction(limit - 1))
                .is_err());
            Ok(transaction)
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
        assert_eq!(template.job.finder_value, subsidy + fee);
        node.view().unwrap().candidate(&template.block).unwrap();
    }

    #[test]
    fn wallet_and_validation_snapshots_do_not_cross_owned_phase_boundaries() {
        let (mut node, wallet, payments, _dir) = setup();
        let preparation = WalletPreparation::new(&mut node, wallet.account()).unwrap();
        let wallet_snapshot = preparation.source.snapshot_probe();
        let ready = preparation.run(&wallet, &payments).unwrap();
        assert!(
            wallet_snapshot.upgrade().is_none(),
            "wallet proof output must not retain its read snapshot"
        );
        let preparation = ready.resume(&mut node).unwrap();
        let validation_snapshot = preparation.source.snapshot_probe();
        let prepared = preparation
            .run(&wallet, &payments, |_, _, _| {
                assert!(validation_snapshot.upgrade().is_none());
                Ok(Transaction::empty())
            })
            .unwrap();
        assert!(
            validation_snapshot.upgrade().is_none(),
            "reward/publication output must not retain validation snapshot"
        );
        prepared.finish(&mut node).unwrap();
    }

    #[test]
    fn template_preparation_stops_when_transaction_selection_outlives_its_pool_parent() {
        let (mut node, wallet, payments, _dir) = setup();
        let preparation = WalletPreparation::new(&mut node, wallet.account())
            .unwrap()
            .run(&wallet, &payments)
            .unwrap()
            .resume(&mut node)
            .unwrap();
        let anchor = preparation.revision.anchor.clone();
        let mut selected = None;
        let result = preparation.run(&wallet, &payments, |_, _, _| {
            selected = Some(crate::node::tests::share(&mut node, &wallet, &payments).0);
            Ok(Transaction::empty())
        });
        assert!(matches!(result, Err(Error::View)));
        assert!(selected.is_some());
        let revision = node.revision().unwrap();
        assert_eq!(revision.anchor, anchor);
        assert_eq!(revision.tip, selected);
    }

    #[test]
    fn wallet_ready_rejects_registration_changed_during_materialization_gap() {
        let (mut node, wallet, payments, _dir) = setup();
        let mut ready = WalletPreparation::new(&mut node, wallet.account())
            .unwrap()
            .run(&wallet, &payments)
            .unwrap();
        assert!(ready.registration.previous.is_none());
        node.store
            .publish_wallet_catalogue(&mut ready.registration)
            .unwrap();
        assert!(matches!(ready.resume(&mut node), Err(Error::View)));
    }

    #[test]
    fn completed_unpublished_catalogue_reuses_proofs_after_grin_advances() {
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
        let block = crate::node::tests::native_block(&node, &parent, 89_002);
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
        let preparation = ready.resume(&mut node).unwrap();
        assert!(preparation.registration.reserved_rewards.is_none());
    }

    #[test]
    fn discovered_wallet_catalogue_takes_priority_over_a_fresh_draft() {
        use crate::node::tests::{acquire, setup_with_difficulty, share, synchronized};
        use crate::storage::{StorageLimits, Store};

        let (mut donor, wallet, payments, dir) = setup_with_difficulty(Some(10_240));
        let (tip, template) = share(&mut donor, &wallet, &payments);
        let mut store = Store::open(
            &dir.path().join("returning-pool"),
            donor.profile.pool_id,
            StorageLimits::default(),
        )
        .unwrap();
        store.bind_wallet(wallet.account()).unwrap();
        let mut returning = Node::start(
            donor.chain.clone(),
            donor.profile.clone(),
            store,
            donor.limits.clone(),
            synchronized(),
        )
        .unwrap();
        let ready = WalletPreparation::new(&mut returning, wallet.account())
            .unwrap()
            .run(&wallet, &payments)
            .unwrap();
        assert_ne!(ready.registration.inventory, template.job.inventory);
        let draft = WalletPreparation::new(&mut returning, wallet.account()).unwrap();

        acquire(&donor, &mut returning, tip);
        assert!(matches!(draft.run(&wallet, &payments), Err(Error::View)));
        assert!(matches!(ready.resume(&mut returning), Err(Error::View)));
        assert!(returning.store.wallet_catalogue().unwrap().is_none());

        let recovered = WalletPreparation::new(&mut returning, wallet.account())
            .unwrap()
            .run(&wallet, &payments)
            .unwrap()
            .resume(&mut returning)
            .unwrap();
        assert_eq!(recovered.parent, Parent::Receipt(tip));
        assert_eq!(recovered.registration.inventory, template.job.inventory);
        let stored: WalletCatalogue =
            decode(&returning.store.wallet_catalogue().unwrap().unwrap()).unwrap();
        assert_eq!(stored.inventory, template.job.inventory);
    }

    #[test]
    fn saved_wallet_proofs_survive_discarding_a_job_at_the_same_native_anchor() {
        use crate::node::tests::{acquire, setup_with_difficulty, share, synchronized};
        use crate::storage::{StorageLimits, Store};
        use crate::wallet::payments::{tests::Offline, Payments};

        let (mut donor, donor_signer, donor_wallet, dir) = setup_with_difficulty(Some(10_240));
        let payments = Payments::create(&dir.path().join("joining-wallet"), Offline).unwrap();
        let signer = payments.signer().unwrap();
        let profile = donor.profile.clone();
        let mut store = Store::open(
            &dir.path().join("joining-pool"),
            profile.pool_id,
            StorageLimits::default(),
        )
        .unwrap();
        store.bind_wallet(signer.account()).unwrap();
        let mut joining = Node::start(
            donor.chain.clone(),
            profile,
            store,
            donor.limits.clone(),
            synchronized(),
        )
        .unwrap();
        let original = joining.revision().unwrap();
        let ready = WalletPreparation::new(&mut joining, signer.account())
            .unwrap()
            .run(&signer, &payments)
            .unwrap();
        assert!(!ready.registration.objects.is_empty());
        let registration = ready.registration.inventory;
        let obsolete = ready
            .resume(&mut joining)
            .unwrap()
            .run(&signer, &payments, |_, _, _| Ok(Transaction::empty()))
            .unwrap();

        let (parent, _) = share(&mut donor, &donor_signer, &donor_wallet);
        acquire(&donor, &mut joining, parent);
        let updated = joining.revision().unwrap();
        assert_eq!(updated.anchor, original.anchor);
        assert_ne!(updated, original);
        assert!(matches!(obsolete.finish(&mut joining), Err(Error::View)));

        let expected = {
            let view = joining.view().unwrap();
            Validator::bounded(&joining.store, &view, joining.limits.clone(), joining.cancel.clone())
                .plan(&Parent::Receipt(parent), &view.head, 0)
                .unwrap()
                .settle(signer.account())
        };
        // A published payout and its retention root are sufficient to build
        // a job even without allowance for another historical object read.
        joining.limits.duration = std::time::Duration::ZERO;
        let ready = WalletPreparation::new(&mut joining, signer.account())
            .unwrap()
            .run(&signer, &payments)
            .unwrap();
        assert!(ready.registration.objects.is_empty());
        let template = ready
            .resume(&mut joining)
            .unwrap()
            .run(&signer, &payments, |_, _, _| Ok(Transaction::empty()))
            .unwrap()
            .finish(&mut joining)
            .unwrap();
        assert_eq!(template.job.parent, Parent::Receipt(parent));
        assert_eq!(template.job.inventory, registration);
        assert_eq!(template.revision, updated);
        assert_eq!(template.job.finder_value, expected.finder);
        for (output, kernel) in expected.coupons {
            assert!(template.block.outputs().contains(&output));
            assert!(template.block.kernels().contains(&kernel));
        }
    }

    #[test]
    fn wallet_can_save_registration_before_recovering_the_pool_parent() {
        use crate::node::tests::{acquire, recover, setup_with_difficulty, share, synchronized};
        use crate::storage::{StorageLimits, Store};
        use crate::wallet::payments::{tests::Offline, Payments};

        let (mut donor, donor_signer, donor_wallet, dir) = setup_with_difficulty(Some(10_240));
        let payments = Payments::create(&dir.path().join("recovery-wallet"), Offline).unwrap();
        let signer = payments.signer().unwrap();
        let profile = donor.profile.clone();
        let mut store = Store::open(
            &dir.path().join("recovery-pool"),
            profile.pool_id,
            StorageLimits::default(),
        )
        .unwrap();
        store.bind_wallet(signer.account()).unwrap();
        let chain = donor.chain.clone();
        let limits = donor.limits.clone();
        let start = |store| {
            Node::start(
                chain.clone(),
                profile.clone(),
                store,
                limits.clone(),
                synchronized(),
            )
            .unwrap()
        };
        let mut joining = start(store);
        let (tip, _) = share(&mut donor, &donor_signer, &donor_wallet);
        acquire(&donor, &mut joining, tip);
        let mut joining = start(joining.store);
        assert!(joining.published.read().unwrap().recovering);

        let ready = WalletPreparation::new(&mut joining, signer.account())
            .unwrap()
            .run(&signer, &payments)
            .unwrap();
        let registration = ready.registration.inventory;
        assert!(matches!(
            ready.resume(&mut joining),
            Err(Error::Capacity("pool recovery is incomplete"))
        ));
        let stored: WalletCatalogue =
            decode(&joining.store.wallet_catalogue().unwrap().unwrap()).unwrap();
        assert_eq!(stored.inventory, registration);
        recover(&mut joining);
        let ready = WalletPreparation::new(&mut joining, signer.account())
            .unwrap()
            .run(&signer, &payments)
            .unwrap();
        assert!(ready.registration.objects.is_empty());
        let template = ready
            .resume(&mut joining)
            .unwrap()
            .run(&signer, &payments, |_, _, _| Ok(Transaction::empty()))
            .unwrap()
            .finish(&mut joining)
            .unwrap();
        assert_eq!(template.job.parent, Parent::Receipt(tip));
        assert_eq!(template.job.inventory, registration);
    }

}

mod optional_rejection_tests {
    use super::*;

    #[test]
    fn optional_rule_rejection_is_omitted_but_stored_corruption_is_visible() {
        let (mut left, signer, payments, dir) = crate::node::tests::setup();
        let open = |name: &str| {
            Node::start(
                left.chain.clone(),
                left.profile.clone(),
                crate::storage::Store::open(
                    &dir.path().join(name),
                    left.profile.pool_id,
                    crate::storage::StorageLimits::default(),
                )
                .unwrap(),
                crate::limits::Limits::default(),
                crate::node::tests::synchronized(),
            )
            .unwrap()
        };
        let mut right = open("optional-rejection-right");
        let mut target = open("optional-rejection-target");
        let a = crate::node::tests::share(&mut left, &signer, &payments).0;
        let b = crate::node::tests::share(&mut right, &signer, &payments).0;
        crate::node::tests::acquire(&left, &mut target, a);
        crate::node::tests::acquire(&right, &mut target, b);
        let parent = target.parent().unwrap();
        let selected = target.revision().unwrap().tip.unwrap();
        let sibling = if selected == a { b } else { a };
        let mut view = target.view().unwrap();
        let select = |view: &native::View<'_>| {
            uncles(
                &target.store,
                view,
                &parent,
                UncleBudget {
                    limits: &target.limits,
                    cancel: &target.cancel,
                    facts: None,
                },
                &|| Ok(()),
            )
        };
        assert_eq!(select(&view).unwrap()[0].tip, sibling);
        // Explicit rule incompatibility, not a native reorg: these authentic
        // retained shares were validated with the original subsidy.
        view.profile.subsidy -= 1;
        assert!(matches!(
            Validator::bounded(
                &target.store,
                &view,
                target.limits.clone(),
                target.cancel.clone()
            )
            .evaluate(sibling),
            Err(Error::CandidateRejected("finder allocation"))
        ));
        assert!(select(&view).unwrap().is_empty());
        target
            .store
            .runtime()
            .corrupt_object_payload_for_test(
                crate::storage::sharechain::RoutingKey {
                    kind: Kind::Core as u8,
                    id: sibling,
                },
                None,
            )
            .unwrap();
        assert!(matches!(
            select(&view),
            Err(Error::Invalid("stored core digest"))
        ));
    }
}
