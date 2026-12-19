use super::*;

#[test]
fn fresh_catalogue_covers_every_public_unit_bit() {
    let (node, signer, _payments, _dir) = crate::node::tests::setup();
    let mut view = node.view().unwrap();
    view.profile.overrides.unit_budget = Some(crate::codec::PUBLIC_UNIT_BUDGET);
    view.profile.overrides.maturity = Some(grin_core::consensus::COINBASE_MATURITY);
    let draft = signer
        .plan_catalogue(&node.store, &view, &CatalogueHistory::default())
        .unwrap();
    let CatalogueWork::Generate(generation) = draft.work else {
        panic!("fresh wallet must generate a catalogue");
    };
    let CatalogueGeneration {
        inventory,
        replacements,
        ..
    } = *generation;
    assert_eq!(inventory.epoch, view.head);
    assert!(inventory.pages.iter().all(|page| *page == [0; 32]));
    let expected: Vec<_> = (0..COUPON_LEAVES_PER_ROW)
        .flat_map(|page| (0..9).map(move |row| (page, row)))
        .map(|(page, row)| (page, row, view.profile.payout_unit() * (1 << row)))
        .collect();
    assert_eq!(replacements, expected);
}

fn direct_node_client(
    chain: std::sync::Arc<grin_chain::Chain>,
) -> payments::DirectNodeClient {
    use grin_servers::common::adapters::{PoolToChainAdapter, PoolToNetAdapter};
    let pool = std::sync::Arc::new(grin_util::RwLock::new(grin_pool::TransactionPool::new(
        Default::default(),
        std::sync::Arc::new(PoolToChainAdapter::new()),
        std::sync::Arc::new(PoolToNetAdapter::new(Default::default())),
    )));
    payments::DirectNodeClient::new(chain, pool, std::sync::Arc::default())
}

fn restore_wallet(
    source_dir: &std::path::Path,
    target_dir: &std::path::Path,
    client: payments::DirectNodeClient,
    store: &Store,
) -> (payments::Payments<payments::DirectNodeClient>, Signer) {
    use grin_util::ZeroingString;
    let phrase = payments::wallet_mnemonic(source_dir, ZeroingString::from("")).unwrap();
    payments::wallet_restore(target_dir, phrase, ZeroingString::from("")).unwrap();
    let wallet = payments::Payments::open(target_dir, client).unwrap();
    let signer = wallet.signer().unwrap();
    signer
        .resume_catalogue_allocator(store, &wallet, true)
        .unwrap();
    wallet.refresh().unwrap();
    (wallet, signer)
}

#[test]
fn mnemonic_restore_reserves_unmined_catalogue_keys_before_allocating() {
    let (mut node, signer, original, dir) = crate::node::tests::setup();
    let plan = {
        let view = node.view().unwrap();
        signer
            .plan_catalogue(&node.store, &view, &CatalogueHistory::default())
            .unwrap()
            .materialize(&signer, &original, || view.check())
            .unwrap()
    };
    let source: WalletCatalogue = decode(&plan.bytes).unwrap();
    let expected_child = original.catalogue_next_child().unwrap();
    assert!(expected_child > 1);
    assert_eq!(node.chain.head().unwrap().height, 0);
    node.store.stage_checked(&plan.objects).unwrap();
    assert!(node.store.wallet_catalogue().unwrap().is_none());
    let client = direct_node_client(node.chain.clone());
    let (recovered, recovered_signer) = restore_wallet(
        dir.path(),
        &dir.path().join("recovered"),
        client.clone(),
        &node.store,
    );
    let face = node.profile.face(0).unwrap();
    assert!(recovered.reward(&recovered_signer, face).is_err());
    // An interrupted fresh draft may have made a proof before peers recovered the old catalogue.
    let stale_child = {
        let cache = recovered
            .prepare_unpublished_rewards(&recovered_signer, &[face], || Ok(()))
            .unwrap();
        cache.entries[0].1.path.to_path().last_path_index()
    };
    assert!(stale_child < expected_child);
    let mut recovered_plan = {
        let view = node.view().unwrap();
        recovered_signer
            .plan_catalogue(
                &node.store,
                &view,
                &CatalogueHistory {
                    reusable: Some(source.clone()),
                    payable_pages: BTreeSet::new(),
                },
            )
            .unwrap()
            .materialize(&recovered_signer, &recovered, || view.check())
            .unwrap()
    };
    assert_eq!(recovered_plan.inventory, source.inventory);
    assert!(recovered
        .unpublished_rewards(recovered_signer.account())
        .unwrap()
        .entries
        .is_empty());
    node.store
        .publish_wallet_catalogue(&mut recovered_plan)
        .unwrap();
    assert_eq!(
        node.store.wallet_derivation_floor().unwrap(),
        Some(expected_child)
    );
    let mut wallet = recovered.wallet.lock();
    let change = wallet
        .lc_provider()
        .unwrap()
        .wallet_inst()
        .unwrap()
        .next_child(recovered.mask.as_ref())
        .unwrap();
    assert_eq!(change.to_path().last_path_index(), expected_child);
    drop(wallet);
    let next = recovered.reward(&recovered_signer, face).unwrap();
    assert_eq!(next.path.to_path().last_path_index(), expected_child + 1);

    // A second seed-only restore can read the high-water mark from the retained catalogue state.
    let (retained, retained_signer) = restore_wallet(
        dir.path(),
        &dir.path().join("retained"),
        client,
        &node.store,
    );
    let next = retained.reward(&retained_signer, face).unwrap();
    assert_eq!(next.path.to_path().last_path_index(), expected_child);
}

#[test]
fn recovery_reserves_children_from_an_expired_but_payable_catalogue() {
    use crate::{
        mining::WalletPreparation,
        node::tests::{acquire, native_block, setup_with_difficulty, share, synchronized},
    };

    let (mut donor, signer, original, dir) = setup_with_difficulty(Some(10_240));
    // Give the testing network separate reuse and finance windows.
    donor.profile.extend_finance_fixture(8);
    let new_rewards = u32::from(donor.profile.coupon_rows()) * COUPON_LEAVES_PER_ROW as u32;
    // Place the historical catalogue above any fresh replacement catalogue.
    original
        .preserve_catalogue_derivation(signer.account(), new_rewards + 1, None)
        .unwrap();
    let (tip, old) = share(&mut donor, &signer, &original);
    let old_floor = donor.store.wallet_derivation_floor().unwrap().unwrap();
    assert!(old_floor > new_rewards);
    for child in 90_001..=90_004 {
        let block = native_block(&donor, &donor.chain.head_header().unwrap(), child);
        donor
            .chain
            .process_block(block, grin_chain::Options::MINE)
            .unwrap();
    }

    let open_restored = |name: &str| {
        let data = dir.path().join(name);
        let mut store = Store::open(
            &data.join("pool"),
            donor.profile.pool_id,
            Default::default(),
        )
        .unwrap();
        let (restored, signer) = restore_wallet(
            dir.path(),
            &data,
            direct_node_client(donor.chain.clone()),
            &store,
        );
        store.bind_wallet(signer.account()).unwrap();
        assert_eq!(restored.catalogue_next_child().unwrap(), 0);
        let node = crate::node::Node::start(
            donor.chain.clone(),
            donor.profile.clone(),
            store,
            donor.limits.clone(),
            synchronized(),
        )
        .unwrap();
        (node, restored, signer)
    };

    let (mut node, restored, signer) = open_restored("recovered");
    let stale = WalletPreparation::new(&mut node, signer.account()).unwrap();
    acquire(&donor, &mut node, tip);
    let anchor = node.revision().unwrap().anchor;
    let history = node.wallet_catalogue_history(signer.account(), &anchor);
    assert!(history.reusable.is_none());
    assert!(!history.payable_pages.is_empty());
    assert!(matches!(stale.run(&signer, &restored), Err(Error::View)));

    WalletPreparation::new(&mut node, signer.account())
        .unwrap()
        .run(&signer, &restored)
        .unwrap()
        .resume(&mut node)
        .unwrap();
    let registration: WalletCatalogue =
        decode(&node.store.wallet_catalogue().unwrap().unwrap()).unwrap();
    assert_ne!(registration.inventory, old.job.inventory);
    let floor = old_floor + new_rewards;
    assert_eq!(node.store.wallet_derivation_floor().unwrap(), Some(floor));
    let next = restored
        .reward(&signer, node.profile.face(0).unwrap())
        .unwrap();
    assert_eq!(next.path.to_path().last_path_index(), floor);

    // Late-arriving expired-but-payable history after publishing a replacement
    // still advances the local allocator and persisted floor.
    let (mut late_node, late_wallet, late_signer) = open_restored("late");
    WalletPreparation::new(&mut late_node, late_signer.account())
        .unwrap()
        .run(&late_signer, &late_wallet)
        .unwrap()
        .resume(&mut late_node)
        .unwrap();
    let replacement_floor = late_node.store.wallet_derivation_floor().unwrap().unwrap();
    assert!(replacement_floor < old_floor);
    acquire(&donor, &mut late_node, tip);
    let anchor = late_node.revision().unwrap().anchor;
    let history = late_node.wallet_catalogue_history(late_signer.account(), &anchor);
    assert!(history.reusable.is_none());
    assert!(!history.payable_pages.is_empty());
    WalletPreparation::new(&mut late_node, late_signer.account())
        .unwrap()
        .run(&late_signer, &late_wallet)
        .unwrap()
        .resume(&mut late_node)
        .unwrap();
    assert!(late_node.store.wallet_derivation_floor().unwrap().unwrap() >= old_floor);
    assert!(late_wallet.catalogue_next_child().unwrap() >= old_floor);
    let next = late_wallet
        .reward(&late_signer, late_node.profile.face(0).unwrap())
        .unwrap();
    assert!(next.path.to_path().last_path_index() >= old_floor);
}

#[test]
fn interrupted_inventory_build_reuses_only_unpublished_proofs_at_the_new_epoch() {
    use grin_core::core::hash::Hashed;

    let (node, signer, payments, _dir) = crate::node::tests::setup();
    let view = node.view().unwrap();
    let parent = node.chain.head_header().unwrap();
    let block = crate::node::tests::native_block(&node, &parent, 89_001);
    let expected = block.hash();
    let mut block = Some(block);
    let draft = signer
        .plan_catalogue(&node.store, &view, &CatalogueHistory::default())
        .unwrap();
    let mut checks = 0;
    let result = draft.materialize(&signer, &payments, || {
        checks += 1;
        // Advance after the first batch of coupon proofs.
        if checks == 3 {
            node.chain
                .process_block(block.take().unwrap(), grin_chain::Options::MINE)
                .unwrap();
        }
        view.check()
    });
    assert!(matches!(result, Err(Error::View)));
    assert_eq!(checks, 3);
    assert_eq!(node.chain.head_header().unwrap().hash(), expected);
    assert!(node.store.wallet_catalogue().unwrap().is_none());

    let cached = {
        let rewards = payments.unpublished_rewards(signer.account()).unwrap();
        let rewards = &rewards.entries;
        assert!((1..=2).contains(&rewards.len()));
        rewards
            .iter()
            .map(|(_, reward)| native::native_bytes(&reward.output).unwrap())
            .collect::<Vec<_>>()
    };
    let new_view = node.view().unwrap();
    let plan = signer
        .plan_catalogue(&node.store, &new_view, &CatalogueHistory::default())
        .unwrap()
        .materialize(&signer, &payments, || new_view.check())
        .unwrap();
    let inventory: Inventory = decode(
        &plan
            .objects
            .iter()
            .find(|object| object.key.kind == Kind::Inventory)
            .unwrap()
            .bytes,
    )
    .unwrap();
    assert_eq!(inventory.epoch, new_view.head);
    let page: CouponPage = decode(
        &plan
            .objects
            .iter()
            .find(|object| object.key == Key::new(Kind::CouponPage, inventory.pages[0]))
            .unwrap()
            .bytes,
    )
    .unwrap();
    for (coupon, output) in page.coupons.0.iter().zip(cached) {
        assert_eq!(coupon.reward.output.0, output);
    }
    let coupon = &page.coupons.0[0];
    let (_, kernel) = native::reward(coupon).unwrap();
    let public = kernel
        .excess
        .to_pubkey(&static_secp_instance().lock())
        .unwrap();
    let mut auth = CouponAuth {
        pool_id: new_view.profile.pool_id,
        owner: signer.account(),
        epoch: new_view.head.clone(),
        reward_id: id(&coupon.reward).unwrap(),
    };
    assert!(native::signature_valid(
        coupon.owner_auth,
        id(&auth).unwrap(),
        &public
    ));
    auth.epoch = view.head;
    assert!(!native::signature_valid(
        coupon.owner_auth,
        id(&auth).unwrap(),
        &public
    ));
    assert!(payments
        .unpublished_rewards(signer.account())
        .unwrap()
        .entries
        .is_empty());
}

#[test]
fn native_payment_refreshes_only_used_coupon_leaves() {
    use crate::node::tests::{acquire, prepare_template, setup, share, synchronized};

    let (mut node, signer, payments, dir) = setup();
    node.profile.overrides.lifetime = Some(2);
    node.store
        .attach_native(node.chain.clone(), node.profile.clone())
        .unwrap();
    let (tip, _) = share(&mut node, &signer, &payments);
    let own = prepare_template(
        &mut node,
        &signer,
        &payments,
        grin_core::core::Transaction::empty(),
    )
    .unwrap();
    assert_eq!(own.block.outputs().len(), 1);
    crate::node::tests::assert_finder_amount(&own, node.profile.subsidy());

    let finder_data = dir.path().join("finder");
    let finder = payments::Payments::create(&finder_data, payments::tests::Offline).unwrap();
    let finder_signer = finder.signer().unwrap();
    let mut peer = crate::node::Node::start(
        node.chain.clone(),
        node.profile.clone(),
        crate::storage::Store::open(
            &finder_data.join("pool"),
            node.profile.pool_id,
            Default::default(),
        )
        .unwrap(),
        node.limits.clone(),
        synchronized(),
    )
    .unwrap();
    acquire(&node, &mut peer, tip);
    let template =
        crate::mining::submission::tests::winning_template(&mut peer, &finder_signer, &finder);
    let previous = node.store.wallet_catalogue().unwrap().unwrap();
    let registration: WalletCatalogue = decode(&previous).unwrap();
    let inventory: Inventory = decode(
        &node
            .store
            .read(Key::new(Kind::Inventory, registration.inventory))
            .unwrap(),
    )
    .unwrap();
    let unchanged = signer
        .plan_catalogue(
            &node.store,
            &node.view().unwrap(),
            &CatalogueHistory::default(),
        )
        .unwrap()
        .materialize(&signer, &payments, || Ok(()))
        .unwrap();
    assert_eq!(unchanged.bytes, previous);
    assert!(unchanged.objects.is_empty());
    let amounts = (0..node.profile.coupon_rows())
        .map(|row| node.profile.face(row).unwrap())
        .collect::<Vec<_>>();
    let mut unpublished: std::collections::BTreeSet<_> = payments
        .prepare_unpublished_rewards(&signer, &amounts, || Ok(()))
        .unwrap()
        .entries
        .iter()
        .map(|(_, reward)| reward.output.commitment().0)
        .collect();
    let paid: std::collections::BTreeSet<_> = template
        .block
        .outputs()
        .iter()
        .map(|output| output.commitment().0)
        .collect();
    node.chain
        .process_block(template.block, grin_chain::Options::MINE)
        .unwrap();
    let view = node.view().unwrap();
    let refreshed = signer
        .plan_catalogue(&node.store, &view, &CatalogueHistory::default())
        .unwrap()
        .materialize(&signer, &payments, || Ok(()))
        .unwrap();
    let renewed: WalletCatalogue = decode(&refreshed.bytes).unwrap();
    assert_eq!(renewed.birth, view.head);
    assert_eq!(renewed.owner, signer.account());
    assert_eq!(renewed.pool_id, view.profile.pool_id);
    let catalogue = refreshed
        .objects
        .iter()
        .find(|object| object.key.kind == Kind::Inventory)
        .unwrap();
    let renewed_inventory: Inventory = decode(&catalogue.bytes).unwrap();
    assert_eq!(renewed.inventory, catalogue.key.id);
    assert_eq!(renewed_inventory.epoch, inventory.epoch);
    let builder = proof::ProofBuilder::new(&signer.keychain);
    let mut replaced = 0;
    let mut changed_pages = 0;
    for (old, new) in inventory.page_keys().zip(renewed_inventory.page_keys()) {
        let old_page: CouponPage = decode(&node.store.read(old).unwrap()).unwrap();
        let new_page: CouponPage = if old == new {
            old_page.clone()
        } else {
            changed_pages += 1;
            let object = refreshed
                .objects
                .iter()
                .find(|object| object.key == new)
                .unwrap();
            decode(&object.bytes).unwrap()
        };
        assert_eq!(old_page.coupons.0.len(), new_page.coupons.0.len());
        for (row, (coupon, replacement)) in old_page
            .coupons
            .0
            .iter()
            .zip(&new_page.coupons.0)
            .enumerate()
        {
            let (output, _) = native::reward(coupon).unwrap();
            if !paid.contains(&output.commitment().0) {
                assert_eq!(coupon, replacement);
                continue;
            }
            assert_ne!(coupon, replacement);
            replaced += 1;
            let (output, kernel) = native::reward(replacement).unwrap();
            assert!(unpublished.remove(&output.commitment().0));
            let (value, _, _) = proof::rewind(
                signer.keychain.secp(),
                &builder,
                output.commitment(),
                None,
                output.proof,
            )
            .unwrap()
            .unwrap();
            assert_eq!(value, view.profile.payout_unit() * (1 << row));
            let auth = CouponAuth {
                pool_id: view.profile.pool_id,
                owner: signer.account(),
                epoch: renewed_inventory.epoch.clone(),
                reward_id: id(&replacement.reward).unwrap(),
            };
            let public = kernel
                .excess
                .to_pubkey(&static_secp_instance().lock())
                .unwrap();
            assert!(native::signature_valid(
                replacement.owner_auth,
                id(&auth).unwrap(),
                &public
            ));
        }
    }
    // A sole account receives all nine units using the one- and eight-unit rows.
    assert!(replaced > 0);
    assert_eq!(replaced + 1, paid.len());
    assert_eq!(refreshed.objects.len(), changed_pages + 1);
    assert!(!unpublished.is_empty());
    assert_eq!(
        payments
            .unpublished_rewards(signer.account())
            .unwrap()
            .entries
            .iter()
            .map(|(_, reward)| reward.output.commitment().0)
            .collect::<std::collections::BTreeSet<_>>(),
        unpublished,
    );
}

#[test]
fn catalogue_renews_when_the_next_receipt_would_outlive_its_epoch() {
    let (mut node, signer, payments, _dir) = crate::node::tests::setup();
    node.profile.overrides.lifetime = Some(2);
    let mut plan = signer
        .plan_catalogue(
            &node.store,
            &node.view().unwrap(),
            &CatalogueHistory::default(),
        )
        .unwrap()
        .materialize(&signer, &payments, || Ok(()))
        .unwrap();
    let initial: Inventory = decode(
        &plan
            .objects
            .iter()
            .find(|object| object.key.kind == Kind::Inventory)
            .unwrap()
            .bytes,
    )
    .unwrap();
    node.store
        .publish_wallet_catalogue(&mut plan)
        .unwrap();
    assert_eq!(initial.epoch.height, 0);
    let original: std::collections::BTreeSet<_> = initial.pages.iter().copied().collect();
    let mut expected_epoch = initial.epoch.clone();
    let mut expected_ids = original.clone();
    let mut prepared_output = None;
    for height in 1..=3 {
        let block = crate::node::tests::native_block(
            &node,
            &node.chain.head_header().unwrap(),
            99000 + height as u32,
        );
        node.chain
            .process_block(block, grin_chain::Options::MINE)
            .unwrap();
        let view = node.view().unwrap();
        let mut refreshed = signer
            .plan_catalogue(&node.store, &view, &CatalogueHistory::default())
            .unwrap()
            .materialize(&signer, &payments, || Ok(()))
            .unwrap();
        let registration: WalletCatalogue = decode(&refreshed.bytes).unwrap();
        let inventory: Inventory = match refreshed
            .objects
            .iter()
            .find(|object| object.key.kind == Kind::Inventory)
        {
            Some(object) => decode(&object.bytes).unwrap(),
            None => decode(
                &node
                    .store
                    .read(Key::new(Kind::Inventory, registration.inventory))
                    .unwrap(),
            )
            .unwrap(),
        };
        assert_eq!(registration.birth, view.head);
        assert_eq!(registration.revision, 0);
        let current: std::collections::BTreeSet<_> = inventory.pages.iter().copied().collect();
        if height != 2 {
            assert_eq!(inventory.epoch, expected_epoch);
            assert_eq!(
                current, expected_ids,
                "unused leaves keep their epoch while the finance horizon fits"
            );
            assert!(refreshed.objects.is_empty());
        } else {
            assert_eq!(inventory.epoch, view.head);
            assert!(
                current.is_disjoint(&original),
                "renewal regenerates every leaf, including unused ones"
            );
            assert_eq!(refreshed.objects.len(), original.len() + 1);
            expected_epoch = inventory.epoch.clone();
            expected_ids = current;
            let page: CouponPage = decode(
                &refreshed
                    .objects
                    .iter()
                    .find(|object| object.key.kind == Kind::CouponPage)
                    .unwrap()
                    .bytes,
            )
            .unwrap();
            let coupon = &page.coupons.0[0];
            assert_eq!(
                Some(coupon.reward.output.0.as_slice()),
                prepared_output.as_deref()
            );
            let (_, kernel) = native::reward(coupon).unwrap();
            let public = kernel
                .excess
                .to_pubkey(&static_secp_instance().lock())
                .unwrap();
            let mut auth = CouponAuth {
                pool_id: view.profile.pool_id,
                owner: signer.account(),
                epoch: inventory.epoch.clone(),
                reward_id: id(&coupon.reward).unwrap(),
            };
            assert!(native::signature_valid(
                coupon.owner_auth,
                id(&auth).unwrap(),
                &public
            ));
            auth.epoch = initial.epoch.clone();
            assert!(
                !native::signature_valid(coupon.owner_auth, id(&auth).unwrap(), &public),
                "coupon authorization cannot be transplanted into another epoch"
            );
        }
        node.store
            .publish_wallet_catalogue(&mut refreshed)
            .unwrap();
        if height == 1 {
            let view = node.view().unwrap();
            let mut checks = 0;
            assert!(matches!(
                signer.prepare_catalogue_rewards(&payments, &view.profile, || {
                    checks += 1;
                    if checks == 3 {
                        return Err(Error::View);
                    }
                    Ok(())
                }),
                Err(Error::View)
            ));
            assert!(signer.catalogue_rewards_needed(&payments, &view.profile).unwrap());
            let first = {
                let rewards = payments.unpublished_rewards(signer.account()).unwrap();
                let rewards = &rewards.entries;
                assert!((1..=2).contains(&rewards.len()));
                native::native_bytes(&rewards[0].1.output).unwrap()
            };
            signer
                .prepare_catalogue_rewards(&payments, &view.profile, || view.check())
                .unwrap();
            assert!(!signer.catalogue_rewards_needed(&payments, &view.profile).unwrap());
            let rewards = payments.unpublished_rewards(signer.account()).unwrap();
            let rewards = &rewards.entries;
            assert_eq!(
                rewards.len(),
                usize::from(view.profile.coupon_rows()) * COUPON_LEAVES_PER_ROW
            );
            assert_eq!(native::native_bytes(&rewards[0].1.output).unwrap(), first);
            prepared_output = Some(first);
        }
    }
}

#[test]
fn reorg_reuses_the_catalogue_when_its_preparation_anchor_is_displaced() {
    use crate::node::tests::native_block;
    use grin_core::core::Transaction;

    let (mut node, signer, payments, _dir) = crate::node::tests::setup();
    node.profile.overrides.lifetime = Some(1);
    let genesis = node.chain.genesis();
    let save_registration = |node: &mut crate::node::Node| {
        let mut plan = signer
            .plan_catalogue(
                &node.store,
                &node.view().unwrap(),
                &CatalogueHistory::default(),
            )
            .unwrap()
            .materialize(&signer, &payments, || Ok(()))
            .unwrap();
        let registration: WalletCatalogue = decode(&plan.bytes).unwrap();
        let objects = plan.objects.len();
        node.store
            .publish_wallet_catalogue(&mut plan)
            .unwrap();
        (registration, objects)
    };
    let (initial, _) = save_registration(&mut node);
    let original = native_block(&node, &genesis, 99_101);
    node.chain
        .process_block(original, grin_chain::Options::MINE)
        .unwrap();
    let (displaced, objects) = save_registration(&mut node);
    assert_eq!(displaced.inventory, initial.inventory);
    assert_eq!(objects, 0);

    let sibling = native_block(&node, &genesis, 99_102);
    let header = sibling.header.clone();
    node.chain
        .process_block(sibling, grin_chain::Options::MINE)
        .unwrap();
    let replacement = native_block(&node, &header, 99_103);
    node.chain
        .process_block(replacement, grin_chain::Options::MINE)
        .unwrap();
    let view = node.view().unwrap();
    assert!(matches!(view.anchor(&displaced.birth), Err(Error::View)));
    let expected_birth = view.head;
    let template =
        crate::node::tests::prepare_template(&mut node, &signer, &payments, Transaction::empty())
            .unwrap();
    let current: WalletCatalogue =
        decode(&node.store.wallet_catalogue().unwrap().unwrap()).unwrap();
    assert_eq!(current.birth, expected_birth);
    assert_eq!(current.inventory, initial.inventory);
    assert_eq!(template.job.inventory, initial.inventory);
    assert_eq!(template.job.anchor, expected_birth);
}

#[test]
fn noncanonical_catalogue_epoch_cannot_reuse_even_an_unused_leaf() {
    let (mut node, signer, payments, _dir) = crate::node::tests::setup();
    let plan = signer
        .plan_catalogue(
            &node.store,
            &node.view().unwrap(),
            &CatalogueHistory::default(),
        )
        .unwrap()
        .materialize(&signer, &payments, || Ok(()))
        .unwrap();
    let mut inventory: Inventory = decode(
        &plan
            .objects
            .iter()
            .find(|object| object.key.kind == Kind::Inventory)
            .unwrap()
            .bytes,
    )
    .unwrap();
    inventory.epoch.hash[0] ^= 1;
    let mut registration: WalletCatalogue = decode(&plan.bytes).unwrap();
    registration.inventory = id(&inventory).unwrap();
    let bytes = encode(&registration).unwrap();
    let objects = vec![Object::content(&inventory).unwrap()];
    let mut altered = CataloguePlan {
        inventory: registration.inventory,
        previous: None,
        bytes,
        objects,
        derivation_floor: None,
        reserved_rewards: None,
    };
    node.store.publish_wallet_catalogue(&mut altered).unwrap();
    let view = node.view().unwrap();
    let draft = signer
        .plan_catalogue(&node.store, &view, &CatalogueHistory::default())
        .unwrap();
    let CatalogueWork::Generate(generation) = draft.work else {
        panic!("noncanonical epoch must regenerate the entire catalogue");
    };
    let CatalogueGeneration {
        inventory: fresh,
        replacements,
        revision,
        ..
    } = *generation;
    assert_eq!(fresh.epoch, view.head);
    assert_eq!(revision, 1);
    assert_eq!(
        replacements.len(),
        usize::from(view.profile.coupon_rows()) * COUPON_LEAVES_PER_ROW
    );
    assert!(fresh.pages.iter().all(|id| *id == [0; 32]));
}
