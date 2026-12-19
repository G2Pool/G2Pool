use super::*;
use crate::{
    node::Node,
    storage::{Object, StorageLimits, Store},
    wallet::{payments::Payments, CataloguePlan, Signer},
};
use grin_core::{
    consensus,
    core::{hash::Hashed, Block, Transaction, TransactionBody},
    global, pow,
};

type Wallet = Payments<crate::wallet::payments::tests::Offline>;

fn catalogue(node: &Node, inventory: Id) -> Inventory {
    decode(
        &node
            .store
            .read(Key::new(Kind::Inventory, inventory))
            .unwrap(),
    )
    .unwrap()
}

fn mint_coupons(node: &Node, signer: &Signer, wallet: &Wallet, slots: &[CouponSlot], value: u64) {
    let parent = node.chain.head_header().unwrap();
    let target = consensus::next_difficulty(
        parent.height + 1,
        grin_chain::store::DifficultyIter::from(parent.hash(), node.chain.store()),
    );
    let remainder = wallet
        .reward(signer, node.profile.subsidy() - slots.len() as u64 * value)
        .unwrap();
    let mut block = Block::new(
        &parent,
        &[],
        target.difficulty,
        (remainder.output, remainder.kernel),
    )
    .unwrap();
    let mut outputs = block.outputs().to_vec();
    let mut kernels = block.kernels().to_vec();
    for slot in slots {
        let coupon = node.store.test_coupon(*slot);
        let (output, kernel) = native::reward(&coupon).unwrap();
        outputs.push(output);
        kernels.push(kernel);
    }
    block.body = TransactionBody::init(block.inputs(), &outputs, &kernels, false).unwrap();
    block.header.timestamp = parent.timestamp + chrono::Duration::seconds(60);
    block.header.pow.secondary_scaling = target.secondary_scaling;
    node.chain.set_txhashset_roots(&mut block).unwrap();
    pow::pow_size(
        &mut block.header,
        target.difficulty,
        global::proofsize(),
        global::min_edge_bits(),
    )
    .unwrap();
    node.chain
        .process_block(block, grin_chain::Options::MINE)
        .unwrap();
}

fn payout(node: &Node, tip: Id) -> Financial {
    let view = node.view().unwrap();
    Validator::bounded(&node.store, &view, node.limits.clone(), node.cancel.clone())
        .plan(&Parent::Receipt(tip), &view.head, 0)
        .unwrap()
}

fn join_with_wallet(source: &Node, data: &std::path::Path, tip: Id) -> (Node, Signer, Wallet) {
    let wallet = Wallet::create(data, crate::wallet::payments::tests::Offline).unwrap();
    let signer = wallet.signer().unwrap();
    assert_ne!(
        source.store.wallet_account().unwrap(),
        Some(signer.account())
    );
    let mut store = Store::open(
        &data.join("pool"),
        source.profile.pool_id,
        StorageLimits::default(),
    )
    .unwrap();
    store.bind_wallet(signer.account()).unwrap();
    let mut peer = Node::start(
        source.chain.clone(),
        source.profile.clone(),
        store,
        source.limits.clone(),
        crate::node::tests::synchronized(),
    )
    .unwrap();
    crate::node::tests::acquire(source, &mut peer, tip);
    (peer, signer, wallet)
}

fn confirm_payout(node: &mut Node, signer: &Signer, wallet: &Wallet, financial: &Financial) {
    let settlement = financial.settle(signer.account());
    let template = crate::mining::submission::tests::winning_template(node, signer, wallet);
    crate::node::tests::assert_finder_amount(&template, settlement.finder);
    assert_eq!(template.block.outputs().len(), 1 + settlement.coupons.len());
    assert_eq!(
        template.block.kernels().len(),
        1 + settlement.coupons.len() + BINDING_KERNEL_COUNT as usize
    );
    for (output, kernel) in &settlement.coupons {
        assert!(template.block.outputs().contains(output));
        assert!(template.block.kernels().contains(kernel));
    }
    node.chain
        .process_block(template.block, grin_chain::Options::MINE)
        .unwrap();
}

#[test]
fn renewed_inventory_keeps_new_work_payable_after_registration_cap() {
    let (mut source, signer, wallet, dir) = crate::node::tests::setup();
    source.profile.overrides.lifetime = Some(2);
    source
        .store
        .attach_native(source.chain.clone(), source.profile.clone())
        .unwrap();
    let initial =
        crate::node::tests::prepare_template(&mut source, &signer, &wallet, Transaction::empty())
            .unwrap();
    let old_inventory = catalogue(&source, initial.job.inventory);
    assert_eq!(old_inventory.epoch.height, 0);
    for height in 1..=2 {
        let block = crate::node::tests::native_block(
            &source,
            &source.chain.head_header().unwrap(),
            81_000 + height,
        );
        source
            .chain
            .process_block(block, grin_chain::Options::MINE)
            .unwrap();
    }
    let (tip, share) = crate::node::tests::share(&mut source, &signer, &wallet);
    let renewed = catalogue(&source, share.job.inventory);
    assert_eq!(renewed.epoch.height, 2);
    let old_coupons: BTreeSet<_> = old_inventory.pages.iter().collect();
    assert!(renewed.pages.iter().all(|cid| !old_coupons.contains(cid)));

    // The contributor publishes no more work. A different wallet cold-joins
    // after the former epoch has expired and constructs the payment itself.
    let block =
        crate::node::tests::native_block(&source, &source.chain.head_header().unwrap(), 81_003);
    source
        .chain
        .process_block(block, grin_chain::Options::MINE)
        .unwrap();
    let (mut peer, peer_signer, peer_wallet) =
        join_with_wallet(&source, &dir.path().join("finder"), tip);
    let financial = payout(&peer, tip);
    assert_eq!(financial.record.anchor.height, 3);
    assert!(!peer
        .profile
        .coupon_epoch_valid(old_inventory.epoch.height, 3));
    assert_eq!(financial.record.receipts.len(), 1);
    assert_eq!(financial.record.accounts.len(), 1);
    let account = &financial.record.accounts[0];
    assert_eq!(account.account, signer.account());
    assert!(account.units > 0 && financial.record.current_units > 0);
    assert_eq!(account.units + financial.record.current_units, 9);
    assert_eq!(
        financial.record.paid,
        u64::from(account.units) * peer.profile.payout_unit()
    );
    assert!(account
        .outcomes
        .iter()
        .all(|o| o.verdict == CouponVerdict::Payable));
    confirm_payout(&mut peer, &peer_signer, &peer_wallet, &financial);
}

#[test]
fn cold_finder_pays_an_offline_receipt_at_its_last_eligible_anchor() {
    let (mut node, signer, wallet, dir) = crate::node::tests::setup();
    node.profile.overrides.lifetime = Some(2);
    node.store
        .attach_native(node.chain.clone(), node.profile.clone())
        .unwrap();
    let initial =
        crate::node::tests::prepare_template(&mut node, &signer, &wallet, Transaction::empty())
            .unwrap();
    let original = catalogue(&node, initial.job.inventory);
    assert_eq!(original.epoch.height, 0);

    let advance = |node: &Node, child| {
        let parent = node.chain.head_header().unwrap();
        let block = crate::node::tests::native_block(node, &parent, child);
        node.chain
            .process_block(block, grin_chain::Options::MINE)
            .unwrap();
    };
    advance(&node, 80_001);
    let (tip, work) = crate::node::tests::share(&mut node, &signer, &wallet);
    let inventory = catalogue(&node, work.job.inventory);
    assert_eq!(inventory, original);
    assert_eq!(work.job.anchor.height, 1);
    assert!(node.profile.coupon_epoch_valid(inventory.epoch.height, 1));
    assert!(!node.profile.coupon_epoch_valid(inventory.epoch.height, 2));

    advance(&node, 80_002);
    let (mut peer, finder, finder_wallet) =
        join_with_wallet(&node, &dir.path().join("finder"), tip);
    let account_key = signer.account();
    drop(wallet);
    let financial = payout(&peer, tip);
    assert_eq!(financial.record.anchor.height, work.job.anchor.height + 1);
    assert_eq!(financial.record.receipts.len(), 1);
    let account = &financial.record.accounts[0];
    assert_eq!(account.account, account_key);
    assert!(account.units > 0);
    assert_eq!(
        financial.record.paid,
        u64::from(account.units) * peer.profile.payout_unit()
    );
    assert!(account
        .outcomes
        .iter()
        .all(|outcome| outcome.verdict == CouponVerdict::Payable));
    confirm_payout(&mut peer, &finder, &finder_wallet, &financial);

    let next = payout(&peer, tip);
    assert_eq!(next.record.anchor.height, work.job.anchor.height + 2);
    assert!(next.record.receipts.is_empty());
    assert_eq!(next.record.paid, 0);
}

#[test]
fn coupon_authorization_cache_binds_the_full_inventory_epoch() {
    let (mut node, signer, wallet, _dir) = crate::node::tests::setup();
    let (_, template) = crate::node::tests::share(&mut node, &signer, &wallet);
    let inventory = catalogue(&node, template.job.inventory);
    let slot = inventory.row_slots(0).next().unwrap();
    let view = node.view().unwrap();
    let mut validator =
        Validator::bounded(&node.store, &view, node.limits.clone(), node.cancel.clone());
    let material = validator.coupon(slot).unwrap();
    let check = |validator: &mut Validator<'_, '_, Store>, epoch: &Anchor| {
        validator
            .coupon_check(
                slot,
                &material,
                signer.account(),
                epoch,
                node.profile.payout_unit(),
            )
            .unwrap()
    };
    assert_eq!(
        check(&mut validator, &inventory.epoch),
        CouponVerdict::Payable
    );
    let mut other = inventory.epoch.clone();
    other.height += 1;
    assert_eq!(
        check(&mut validator, &other),
        CouponVerdict::InvalidAuthorization
    );
    other = inventory.epoch.clone();
    other.hash[0] ^= 1;
    assert_eq!(
        check(&mut validator, &other),
        CouponVerdict::InvalidAuthorization
    );
    assert_eq!(
        check(&mut validator, &inventory.epoch),
        CouponVerdict::Payable
    );
}

#[test]
fn inventory_epoch_must_precede_registration_and_remain_canonical_when_cached() {
    let (mut node, signer, wallet, _dir) = crate::node::tests::setup();
    let parent = node.chain.head_header().unwrap();
    let block = crate::node::tests::native_block(&node, &parent, 81_000);
    node.chain
        .process_block(block, grin_chain::Options::NONE)
        .unwrap();
    let (tip, template) = crate::node::tests::share(&mut node, &signer, &wallet);
    let mut inventory = catalogue(&node, template.job.inventory);
    let view = node.view().unwrap();
    let mut validator =
        Validator::bounded(&node.store, &view, node.limits.clone(), node.cancel.clone());
    let work = validator.work(tip).unwrap();
    validator.inventory(&work).unwrap();
    let facts = validator.facts;
    drop(view);

    inventory.epoch.height += 1;
    let inventory = Object::content(&inventory).unwrap();
    let mut future = (*work).clone();
    future.job.inventory = inventory.key.id;
    node.store.stage(&[inventory]).unwrap();
    let view = node.view().unwrap();
    let mut validator =
        Validator::bounded(&node.store, &view, node.limits.clone(), node.cancel.clone());
    assert!(matches!(
        validator.inventory(&future),
        Err(Error::CandidateRejected("inventory context"))
    ));
    drop(validator);
    drop(view);

    let fork = crate::node::tests::native_block(&node, &parent, 81_001);
    node.chain
        .process_block(fork.clone(), grin_chain::Options::NONE)
        .unwrap();
    let extension = crate::node::tests::native_block(&node, &fork.header, 81_002);
    node.chain
        .process_block(extension, grin_chain::Options::NONE)
        .unwrap();
    let view = node.view().unwrap();
    let mut validator =
        Validator::bounded(&node.store, &view, node.limits.clone(), node.cancel.clone());
    validator.seed(&facts);
    assert!(matches!(validator.inventory(&work), Err(Error::View)));
}

#[test]
fn twelve_real_native_utxos_exhaust_a_row_and_forfeit_it_to_the_finder() {
    let (mut node, signer, wallet, dir) = crate::node::tests::setup_with_difficulty(Some(10_240));
    let (first, first_template) = crate::node::tests::share(&mut node, &signer, &wallet);
    let (mut other, other_signer, other_wallet) =
        join_with_wallet(&node, &dir.path().join("offline-contributor"), first);
    let (middle, middle_template) = crate::node::tests::share_at(
        &mut other,
        &other_signer,
        &other_wallet,
        Some(first_template.job.timestamp + 10),
    );
    crate::node::tests::acquire(&other, &mut node, middle);
    let (tip, _) = crate::node::tests::share_at(
        &mut node,
        &signer,
        &wallet,
        Some(first_template.job.timestamp + 20),
    );
    let inventory = catalogue(&node, middle_template.job.inventory);
    let birth = &middle_template.job.anchor;
    let leaves: Vec<_> = inventory.row_slots(0).collect();
    assert_eq!(leaves.len(), COUPON_LEAVES_PER_ROW);
    let unit = node.profile.payout_unit();
    for batch in leaves.chunks(6) {
        mint_coupons(&node, &signer, &wallet, batch, unit);
    }
    // All twelve outputs exist in Grin, but none existed at registration birth.
    // Two native blocks stay inside the genuine three-block finance lifetime.
    let view = node.view().unwrap();
    assert_eq!(view.head.height - birth.height, 2);
    for slot in leaves {
        let coupon = node.store.test_coupon(slot);
        let (output, _) = native::reward(&coupon).unwrap();
        assert!(view.unspent(&view.head, output.commitment()).unwrap());
        assert!(!view.unspent(birth, output.commitment()).unwrap());
    }
    let financial = payout(&node, tip);
    assert_eq!(financial.record.receipts.len(), 2);
    assert_eq!(financial.record.current_units, 3);
    let account = financial
        .record
        .accounts
        .iter()
        .find(|account| account.account == other_signer.account())
        .unwrap();
    assert_eq!(account.units, 3);
    let exhausted = &account.outcomes[0];
    assert_eq!(
        (exhausted.row, exhausted.verdict),
        (0, CouponVerdict::Exhausted)
    );
    assert_eq!(exhausted.selected, None);
    assert_eq!(exhausted.value, unit);
    assert_eq!(account.outcomes[1].verdict, CouponVerdict::Payable);
    assert_eq!(account.outcomes[1].value, 2 * unit);
    assert_eq!(financial.record.paid, 5 * unit);
    assert_eq!(financial.record.finder, node.profile.subsidy() - 5 * unit);
    let settlement = financial.settle(signer.account());
    assert_eq!(settlement.finder, node.profile.subsidy() - 2 * unit);
    assert_eq!(settlement.coupons.len(), 1);
    drop(view);
    confirm_payout(&mut node, &signer, &wallet, &financial);
}

#[test]
fn first_available_invalid_leaf_forfeits_despite_a_usable_later_leaf() {
    let (mut node, signer, wallet, dir) = crate::node::tests::setup_with_difficulty(Some(40));
    // Leave one native block of inventory age within the testing maturity.
    node.profile.overrides.lifetime = Some(2);
    node.store
        .attach_native(node.chain.clone(), node.profile.clone())
        .unwrap();
    let initial =
        crate::node::tests::prepare_template(&mut node, &signer, &wallet, Transaction::empty())
            .unwrap();
    let mut inventory = catalogue(&node, initial.job.inventory);
    let epoch = inventory.epoch.clone();
    let mut leaves = inventory.row_slots(1);
    let used = leaves.next().unwrap();
    let invalid = leaves.next().unwrap();
    let later = leaves.next().unwrap();
    drop(leaves);
    let unit = node.profile.payout_unit();
    mint_coupons(&node, &signer, &wallet, &[used], 2 * unit);
    let mut page: CouponPage = decode(
        &node
            .store
            .read(Key::new(Kind::CouponPage, invalid.page))
            .unwrap(),
    )
    .unwrap();
    page.coupons.0[invalid.index].owner_auth = [0; 64];
    let invalid_id = id(&page.coupons.0[invalid.index]).unwrap();
    let page = Object::content(&page).unwrap();
    let position = inventory
        .pages
        .iter()
        .position(|id| *id == invalid.page)
        .unwrap();
    inventory.pages[position] = page.key.id;
    let inventory = Object::content(&inventory).unwrap();
    let birth = node.view().unwrap().head;
    assert!(node.profile.coupon_epoch_valid(epoch.height, birth.height));
    let record = WalletCatalogue {
        pool_id: node.profile.pool_id,
        owner: signer.account(),
        inventory: inventory.key.id,
        birth,
        revision: 0,
    };
    let mut plan = CataloguePlan {
        inventory: inventory.key.id,
        previous: node.store.wallet_catalogue().unwrap(),
        bytes: encode(&record).unwrap(),
        objects: vec![page, inventory],
        derivation_floor: None,
        reserved_rewards: None,
    };
    node.store
        .publish_wallet_catalogue(&mut plan)
        .unwrap();
    // Two equal-weight receipts commit the owner-signed catalogue. Together
    // they earn six of nine units against the prospective primary's three.
    let start = crate::unix_now_i64() - 20;
    crate::node::tests::share_at(&mut node, &signer, &wallet, Some(start));
    let (tip, template) =
        crate::node::tests::share_at(&mut node, &signer, &wallet, Some(start + 10));
    assert_eq!(template.job.inventory, plan.inventory);
    let view = node.view().unwrap();
    let used_coupon = node.store.test_coupon(used);
    let (used_output, _) = native::reward(&used_coupon).unwrap();
    assert!(view.unspent(&view.head, used_output.commitment()).unwrap());
    let later_coupon = node.store.test_coupon(later);
    let (later_output, _) = native::reward(&later_coupon).unwrap();
    assert!(!view.unspent(&view.head, later_output.commitment()).unwrap());
    let mut validator =
        Validator::bounded(&node.store, &view, node.limits.clone(), node.cancel.clone());
    let material = validator.coupon(later).unwrap();
    assert_eq!(
        validator
            .coupon_check(later, &material, signer.account(), &epoch, 2 * unit)
            .unwrap(),
        CouponVerdict::Payable
    );
    let financial = validator
        .plan(&Parent::Receipt(tip), &view.head, 0)
        .unwrap();
    assert_eq!(financial.record.receipts.len(), 2);
    assert_eq!(financial.record.current_units, 3);
    let account = &financial.record.accounts[0];
    assert_eq!(account.units, 6);
    let outcomes = &account.outcomes;
    assert_eq!(
        (outcomes[0].row, outcomes[0].verdict, outcomes[0].selected),
        (
            1,
            CouponVerdict::InvalidAuthorization,
            Some((1, invalid_id))
        )
    );
    assert_eq!(outcomes[0].value, 2 * unit);
    assert_eq!(
        (outcomes[1].row, outcomes[1].verdict),
        (2, CouponVerdict::Payable)
    );
    assert_eq!(outcomes[1].value, 4 * unit);
    assert_eq!(financial.record.paid, 4 * unit);
    assert_eq!(financial.record.finder, node.profile.subsidy() - 4 * unit);
    drop(validator);
    drop(view);
    let (mut peer, finder, finder_wallet) =
        join_with_wallet(&node, &dir.path().join("finder"), tip);
    confirm_payout(&mut peer, &finder, &finder_wallet, &financial);
}

#[test]
fn coupon_rejects_kernel_below_binding_floor() {
    use crate::node::tests::{native_reward_key, setup};
    use grin_core::{
        core::KernelFeatures,
        libtx::{reward, ProofBuilder},
    };
    use grin_keychain::{Keychain, SwitchCommitmentType};

    let (node, signer, _payments, _dir) = setup();
    let view = node.view().unwrap();
    let (keys, path) = native_reward_key(96_901);
    let (output, _) = reward::output(&keys, &ProofBuilder::new(&keys), &path, 0, false).unwrap();
    let value = view.profile.subsidy();
    let secret = keys
        .derive_key(value, &path, SwitchCommitmentType::Regular)
        .unwrap();
    let kernel = loop {
        let kernel = crate::wallet::kernel(secret.clone(), KernelFeatures::Coinbase).unwrap();
        if !native::kernel_passes_floor(&kernel) {
            break kernel;
        }
    };
    kernel.verify().unwrap();
    let reward = Reward {
        output: Blob(native::native_bytes(&output).unwrap()),
        kernel: Blob(native::native_bytes(&kernel).unwrap()),
    };
    let reward_id = id(&reward).unwrap();
    let owner = signer.account();
    let epoch = view.head.clone();
    let auth = CouponAuth {
        pool_id: view.profile.pool_id,
        owner,
        epoch: epoch.clone(),
        reward_id,
    };
    let material = CouponMaterial {
        coupon_id: [0; 32],
        reward_id,
        owner_auth: crate::wallet::sign(&secret, id(&auth).unwrap()).unwrap(),
        output,
        kernel,
    };
    let mut validator =
        Validator::bounded(&node.store, &view, node.limits.clone(), node.cancel.clone());
    assert_eq!(
        validator
            .coupon_check(
                CouponSlot {
                    page: [1; 32],
                    index: 0,
                },
                &material,
                owner,
                &epoch,
                value,
            )
            .unwrap(),
        CouponVerdict::InvalidKernel
    );
}
