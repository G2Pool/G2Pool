use super::*;

pub(crate) fn kernel(secret: secp::key::SecretKey, features: KernelFeatures) -> Result<TxKernel> {
    let secp = static_secp_instance();
    let secp = secp.lock();
    native::KernelSigner::new(&secp, secret, features)?.sign(&secp, None)
}

fn direct_node_client(chain: std::sync::Arc<grin_chain::Chain>) -> payments::DirectNodeClient {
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
            .plan_catalogue(
                &node.store.snapshot().unwrap(),
                &view,
                &CatalogueHistory::default(),
            )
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
                &node.store.snapshot().unwrap(),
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
fn native_payment_refreshes_only_used_coupon_leaves() {
    use crate::node::tests::{acquire, prepare_template, setup, share, synchronized};

    let (mut node, signer, payments, dir) = setup();
    node.profile.overrides.lifetime = Some(2);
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
            &node.store.snapshot().unwrap(),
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
        .plan_catalogue(
            &node.store.snapshot().unwrap(),
            &view,
            &CatalogueHistory::default(),
        )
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
            &node.store.snapshot().unwrap(),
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
    node.store.publish_wallet_catalogue(&mut plan).unwrap();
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
            .plan_catalogue(
                &node.store.snapshot().unwrap(),
                &view,
                &CatalogueHistory::default(),
            )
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
        node.store.publish_wallet_catalogue(&mut refreshed).unwrap();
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
            assert!(signer
                .catalogue_rewards_needed(&payments, &view.profile)
                .unwrap());
            let total = usize::from(view.profile.coupon_rows()) * COUPON_LEAVES_PER_ROW;
            let first = {
                let rewards = payments.unpublished_rewards(signer.account()).unwrap();
                let rewards = &rewards.entries;
                assert!(!rewards.is_empty() && rewards.len() < total);
                native::native_bytes(&rewards[0].1.output).unwrap()
            };
            signer
                .prepare_catalogue_rewards(&payments, &view.profile, || view.check())
                .unwrap();
            assert!(!signer
                .catalogue_rewards_needed(&payments, &view.profile)
                .unwrap());
            let rewards = payments.unpublished_rewards(signer.account()).unwrap();
            let rewards = &rewards.entries;
            assert_eq!(rewards.len(), total);
            assert_eq!(native::native_bytes(&rewards[0].1.output).unwrap(), first);
            prepared_output = Some(first);
        }
    }
}
