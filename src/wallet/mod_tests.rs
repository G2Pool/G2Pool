use super::*;

#[test]
fn fresh_catalogue_covers_every_unit_bit_for_non_binary_precision() {
    let (node, signer, _payments, _dir) = crate::node::tests::setup();
    let mut view = node.view().unwrap();
    view.profile.network = grin_core::global::ChainTypes::Mainnet;
    view.profile.unit_budget = 597;
    let draft = signer.plan_catalogue(&node.store, &view, None).unwrap();
    let CatalogueWork::Generate(generation) = draft.work else {
        panic!("fresh wallet must generate a catalogue");
    };
    let CatalogueGeneration {
        inventory,
        replacements,
        ..
    } = *generation;
    // The 597-unit allocation requires bit 9.
    assert_eq!(inventory.epoch, view.head);
    assert!(inventory.pages.iter().all(|page| *page == [0; 32]));
    let expected: Vec<_> = (0..COUPON_LEAVES_PER_ROW)
        .flat_map(|page| (0..10).map(move |row| (page, row)))
        .map(|(page, row)| (page, row, view.profile.payout_unit() * (1 << row)))
        .collect();
    assert_eq!(replacements, expected);
}

#[test]
fn mnemonic_restore_reserves_unmined_catalogue_keys_before_allocating() {
    use grin_servers::common::adapters::{PoolToChainAdapter, PoolToNetAdapter};
    use grin_util::ZeroingString;
    use payments::{wallet_mnemonic, wallet_restore, DirectNodeClient, Payments};
    use std::sync::Arc;

    let (mut node, signer, original, dir) = crate::node::tests::setup();
    let plan = {
        let view = node.view().unwrap();
        signer
            .plan_catalogue(&node.store, &view, None)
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
    let phrase = wallet_mnemonic(dir.path(), ZeroingString::from("")).unwrap();
    let pool = Arc::new(grin_util::RwLock::new(grin_pool::TransactionPool::new(
        Default::default(),
        Arc::new(PoolToChainAdapter::new()),
        Arc::new(PoolToNetAdapter::new(Default::default())),
    )));
    let client = DirectNodeClient::new(node.chain.clone(), pool, Arc::default());
    let restore = |name, store: &Store| {
        let data = dir.path().join(name);
        wallet_restore(&data, phrase.clone(), ZeroingString::from("")).unwrap();
        let wallet = Payments::open(&data, client.clone()).unwrap();
        let signer = wallet.signer().unwrap();
        signer
            .resume_catalogue_allocator(store, &wallet, true)
            .unwrap();
        wallet.refresh().unwrap();
        (wallet, signer)
    };
    let (recovered, recovered_signer) = restore("recovered", &node.store);
    let face = node.profile.face(0).unwrap();
    assert!(recovered.reward(&recovered_signer, face).is_err());
    // An interrupted fresh draft may have made a proof before peers recovered the old catalogue.
    let stale_child = {
        let cache = recovered
            .prepare_unpublished_rewards(&recovered_signer, &[face], || Ok(()))
            .unwrap();
        cache[0].1.path.to_path().last_path_index()
    };
    assert!(stale_child < expected_child);
    let mut recovered_plan = {
        let view = node.view().unwrap();
        recovered_signer
            .plan_catalogue(&node.store, &view, Some(source.clone()))
            .unwrap()
            .materialize(&recovered_signer, &recovered, || view.check())
            .unwrap()
    };
    assert_eq!(recovered_plan.inventory, source.inventory);
    assert!(recovered
        .unpublished_rewards(recovered_signer.account())
        .unwrap()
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
    let (retained, retained_signer) = restore("retained", &node.store);
    let next = retained.reward(&retained_signer, face).unwrap();
    assert_eq!(next.path.to_path().last_path_index(), expected_child);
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
    let draft = signer.plan_catalogue(&node.store, &view, None).unwrap();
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
        assert!((1..=2).contains(&rewards.len()));
        rewards
            .iter()
            .map(|(_, reward)| native::native_bytes(&reward.output).unwrap())
            .collect::<Vec<_>>()
    };
    let new_view = node.view().unwrap();
    let plan = signer
        .plan_catalogue(&node.store, &new_view, None)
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
        .is_empty());
}

#[test]
fn native_payment_refreshes_only_used_coupon_leaves() {
    use crate::node::tests::{acquire, prepare_template, setup, share, synchronized};

    let (mut node, signer, payments, dir) = setup();
    node.profile.lifetime = 2;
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
    assert_eq!(own.job.finder_value, node.profile.subsidy);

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
        .plan_catalogue(&node.store, &node.view().unwrap(), None)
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
        .plan_catalogue(&node.store, &view, None)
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
            .iter()
            .map(|(_, reward)| reward.output.commitment().0)
            .collect::<std::collections::BTreeSet<_>>(),
        unpublished,
    );
}

#[test]
fn catalogue_renews_when_the_next_receipt_would_outlive_its_epoch() {
    let (mut node, signer, payments, _dir) = crate::node::tests::setup();
    node.profile.lifetime = 2;
    let mut plan = signer
        .plan_catalogue(&node.store, &node.view().unwrap(), None)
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
            .plan_catalogue(&node.store, &view, None)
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
                assert!((1..=2).contains(&rewards.len()));
                native::native_bytes(&rewards[0].1.output).unwrap()
            };
            signer
                .prepare_catalogue_rewards(&payments, &view.profile, || view.check())
                .unwrap();
            assert!(!signer.catalogue_rewards_needed(&payments, &view.profile).unwrap());
            let rewards = payments.unpublished_rewards(signer.account()).unwrap();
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
    node.profile.lifetime = 1;
    let genesis = node.chain.genesis();
    let save_registration = |node: &mut crate::node::Node| {
        let mut plan = signer
            .plan_catalogue(&node.store, &node.view().unwrap(), None)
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
        .plan_catalogue(&node.store, &node.view().unwrap(), None)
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
        reserved_rewards: None,
    };
    node.store
        .publish_wallet_catalogue(&mut altered)
        .unwrap();
    let view = node.view().unwrap();
    let draft = signer.plan_catalogue(&node.store, &view, None).unwrap();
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
