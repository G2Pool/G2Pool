use super::*;

#[test]
fn pool_id_commits_to_consensus_inputs() {
    use crate::pool::{BootstrapPeers, Pool};
    use global::ChainTypes;

    let mut pool: Pool = serde_json::from_value(serde_json::json!({
        "name": "synthetic",
        "key": "01".repeat(32),
    }))
    .unwrap();
    let profile_for = |pool: &Pool| Profile::new([2; 32], ChainTypes::Mainnet, pool);
    let profile = profile_for(&pool);
    let pool_id = profile.pool_id;
    let pool_key = pool.key();
    let derive = |profile: &Profile| profile.derive_pool_id(pool_key, CONSENSUS_VERSION);

    assert_eq!(profile_for(&pool).pool_id, pool_id);
    assert_eq!(derive(&profile), pool_id);
    assert_eq!(
        crate::objects::hex(&pool_id),
        "080f3fd256ddd3006291e718ae5bc3c631d4ca34ebae198e29ba52781aa89264"
    );
    assert_ne!(
        profile.derive_pool_id(pool_key, CONSENSUS_VERSION + 1),
        pool_id
    );
    assert_ne!(profile.derive_pool_id([2; 32], CONSENSUS_VERSION), pool_id);

    type ProfileChange = (&'static str, fn(&mut Profile));
    let changes: &[ProfileChange] = &[
        ("genesis", |p| p.genesis = [3; 32]),
        ("network", |p| p.network = ChainTypes::Testnet),
        ("subsidy", |p| p.subsidy += 1),
        ("finder_floor", |p| p.finder_floor += 1),
        ("unit_budget", |p| p.unit_budget -= 1),
        ("share_divisor", |p| p.share_divisor += 1),
        ("share_target_seconds", |p| p.share_target_seconds += 1),
        ("retarget_receipts", |p| p.retarget_receipts += 1),
        ("payout_receipts", |p| p.payout_receipts -= 1),
        ("lifetime", |p| p.lifetime -= 1),
        ("uncle_depth", |p| p.uncle_depth -= 1),
        ("max_uncles", |p| p.max_uncles -= 1),
        ("future_seconds", |p| p.future_seconds += 1),
        ("edge_bits", |p| p.edge_bits += 1),
        ("proof_size", |p| p.proof_size += 1),
    ];
    for (field, change) in changes {
        let mut changed = profile.clone();
        change(&mut changed);
        assert_ne!(derive(&changed), pool_id, "{field}");
    }

    pool.name = "renamed".into();
    assert_eq!(profile_for(&pool).pool_id, pool_id);
    pool.bootstrap_peers = Some(BootstrapPeers {
        mainnet: vec!["9.9.9.9:3417".parse().unwrap()],
        testnet: vec![],
    });
    assert_eq!(profile_for(&pool).pool_id, pool_id);
    assert_eq!(
        derive(&Profile {
            fixture_score_receipts: Some(5),
            fixture_maturity: Some(12),
            ..profile
        }),
        pool_id
    );
}

#[test]
fn live_payout_history_fits_a_fresh_native_snapshot_at_every_archive_phase() {
    for network in [
        global::ChainTypes::Mainnet,
        global::ChainTypes::Testnet,
        global::ChainTypes::AutomatedTesting,
        global::ChainTypes::UserTesting,
    ] {
        global::set_local_chain_type(network);
        let profile = Profile::new([0; 32], network, &crate::pool::Pool::alpha());
        let threshold = u64::from(global::state_sync_threshold());
        let interval = global::txhashset_archive_interval();
        assert!(profile.required_native_history() <= threshold);
        assert!(profile.required_native_history() <= u64::from(global::cut_through_horizon()));
        for height in 0..=threshold + 2 * interval {
            let archive = height.saturating_sub(threshold);
            let archive = archive - archive % interval;
            let oldest_job = profile.finance_low(height);
            let oldest_birth = profile.finance_low(oldest_job);
            assert!(oldest_birth >= archive, "{network:?} at {height}");
        }
        if matches!(
            network,
            global::ChainTypes::Mainnet | global::ChainTypes::Testnet
        ) {
            assert_eq!(profile.retarget_receipts, 2160);
            assert_eq!(profile.receipt_window(), 2048);
            assert_eq!(profile.share_target_seconds, 10);
            assert_eq!(profile.lifetime, 1080);
            assert_eq!(profile.required_native_history(), 2158);
            let mut previous = profile;
            previous.lifetime = 2160;
            assert!(previous.required_native_history() > threshold);
        }
    }
}

#[test]
fn registration_reserves_its_full_finance_horizon_before_maturity() {
    // Lifetime follows the profile, not ambient thread-local Grin settings.
    global::set_local_chain_type(global::ChainTypes::AutomatedTesting);
    for (network, maturity) in [
        (global::ChainTypes::Mainnet, consensus::COINBASE_MATURITY),
        (global::ChainTypes::Testnet, consensus::COINBASE_MATURITY),
        (global::ChainTypes::AutomatedTesting, 3),
        (global::ChainTypes::UserTesting, 3),
    ] {
        let mut profile = Profile::new([0; 32], network, &crate::pool::Pool::alpha());
        let allowed = maturity - profile.lifetime;
        let epoch = 10;
        let birth = epoch + allowed;
        assert!(!profile.coupon_epoch_valid(epoch, epoch - 1));
        assert!(profile.coupon_epoch_valid(epoch, birth));
        assert!(!profile.coupon_epoch_valid(epoch, birth + 1));
        let last = birth + profile.lifetime - 1;
        assert_eq!(profile.finance_low(last), birth);
        assert_eq!(profile.finance_low(last + 1), birth + 1);
        assert_eq!(last, epoch + maturity - 1);
        profile.lifetime = maturity + 1;
        assert!(!profile.coupon_epoch_valid(epoch, epoch));
        profile.lifetime = 0;
        assert!(!profile.coupon_epoch_valid(epoch, epoch));
    }
}
#[test]
fn precision_reserves_an_output_per_unit_without_binary_rounding() {
    assert_eq!(
        payout_precision(consensus::MAX_BLOCK_WEIGHT / 2).unwrap(),
        832
    );
    assert_eq!(
        payout_precision(global::TESTING_MAX_BLOCK_WEIGHT).unwrap(),
        9
    );
    for units in [1u16, 3, 4, 7, 127, 416, 1023, 32768] {
        let weight = PAYOUT_OVERHEAD_WEIGHT + PAYOUT_OUTPUT_WEIGHT * u64::from(units);
        assert_eq!(payout_precision(weight).unwrap(), units);
        assert_eq!(
            payout_precision(weight + PAYOUT_OUTPUT_WEIGHT - 1).unwrap(),
            units
        );
    }
    assert!(payout_precision(PAYOUT_OVERHEAD_WEIGHT + PAYOUT_OUTPUT_WEIGHT - 1).is_err());
    assert!(payout_precision(u64::MAX).is_err());
}

#[test]
fn payout_work_limit_is_twice_the_locally_derived_native_target() {
    global::set_local_chain_type(global::ChainTypes::AutomatedTesting);
    let profile = Profile::new(
        [0; 32],
        global::ChainTypes::AutomatedTesting,
        &crate::pool::Pool::alpha(),
    );
    assert_eq!(profile.payout_work_limit(64).unwrap(), 128);
}

#[test]
fn share_workload_adapts_only_from_authenticated_native_difficulty() {
    global::set_local_chain_type(global::ChainTypes::Mainnet);
    let genesis = hash_bytes(grin_core::genesis::genesis_main().hash());
    let profile = Profile::new(
        genesis,
        global::ChainTypes::Mainnet,
        &crate::pool::Pool::alpha(),
    );
    assert_eq!(profile.assigned(512, 100).unwrap(), 16_384);
    assert_eq!(profile.assigned(67_108_865, 100).unwrap(), 16_385);
    assert_eq!(profile.assigned(134_217_728, 100).unwrap(), 32_768);
    assert!(profile.assigned(0, 100).is_err());
}
#[test]
fn retarget_trims_outliers_and_adapts_to_arrival_rate() {
    global::set_local_chain_type(global::ChainTypes::Mainnet);
    let profile = Profile::new(
        [0; 32],
        global::ChainTypes::Mainnet,
        &crate::pool::Pool::alpha(),
    );
    for (seconds, expected) in [(100, 16_384), (20, 50_000), (2, 500_000)] {
        let mut history: Vec<_> = (0..20)
            .map(|i| (i * seconds, (i as u128 + 1) * 100_000))
            .collect();
        history[0].1 = u128::MAX;
        history[19] = (u64::MAX, u128::MAX);
        assert_eq!(
            profile
                .retargeted(1_000_000, 100, &history, 10, None)
                .unwrap(),
            expected
        );
    }
}

#[test]
fn retarget_receipt_budget_preserves_uncle_placement_and_work() {
    let (mut node, _, _, _dir) = crate::node::tests::setup();
    let id = |n| [n; 32];
    let anchor = node.view().unwrap().head;
    let mut shares = std::collections::BTreeMap::new();
    let mut insert = |n, parent: Option<Id>, height, difficulty, uncles| {
        shares.insert(
            id(n),
            Arc::new(super::super::Work {
                id: id(n),
                job: Job {
                    pool_id: node.profile.pool_id,
                    anchor: Anchor {
                        height,
                        ..anchor.clone()
                    },
                    timestamp: i64::from(n),
                    parent: parent.map_or_else(|| Parent::Root(anchor.clone()), Parent::Receipt),
                    account: [0; 33],
                    inventory: [0; 32],
                    inventory_revision: 0,
                    difficulty,
                    uncles: List(uncles),
                    tx_offset: [0; 32],
                    transaction_only: [0; 32],
                    finder_value: 1,
                    finder_reward: [0; 32],
                    reward_append: [0; 32],
                },
                header: BlockHeader::default(),
                native_target: difficulty,
                binding_job: [0; 32],
                bind_nonce: 0,
            }),
        );
    };
    for n in 1..=5 {
        let uncles = match n {
            4 => vec![id(6)],
            5 => vec![id(7), id(8)],
            _ => vec![],
        };
        let height = [1, 2, 2, 3, 4][usize::from(n) - 1];
        insert(
            n,
            (n > 1).then(|| id(n - 1)),
            height,
            u64::from(n) * 10,
            uncles,
        );
    }
    insert(6, Some(id(1)), 1, 2, vec![]);
    insert(7, Some(id(3)), 4, 4, vec![]);
    insert(8, Some(id(2)), 3, 3, vec![]);

    node.profile.uncle_depth = 2;
    for (budget, primaries, frames, expected) in [
        (2, 4, 1, vec![(5, 57), (7, 4), (8, 3)]),
        (4, 5, 2, vec![(4, 42), (6, 2), (5, 99), (7, 4), (8, 3)]),
        (6, 5, 3, vec![(3, 30), (4, 72), (6, 2), (5, 129), (7, 34), (8, 3)]),
        (
            8,
            5,
            5,
            vec![
                (1, 10),
                (2, 30),
                (3, 60),
                (4, 102),
                (6, 12),
                (5, 159),
                (7, 64),
                (8, 33),
            ],
        ),
    ] {
        node.profile.retarget_receipts = budget;
        let view = node.view().unwrap();
        let (samples, seed, evidence) =
            authenticated_history(&view, &Parent::Receipt(id(5)), 4, |key, _| {
                // The two-receipt budget samples the complete newest
                // frame. The preceding frame supplies placement only.
                assert!(budget > 2 || key != id(6));
                Ok(shares[&key].clone())
            })
            .unwrap();
        assert_eq!((samples, seed), (expected, None));
        assert_eq!((evidence.primaries, evidence.uncle_frames), (primaries, frames));
    }

    node.profile.retarget_receipts = 4;
    let view = node.view().unwrap();
    // The oldest supported sibling's parent is just beyond the old spine
    // limit. A later including share cannot authorize work below it.
    for (uncle, height, reason) in [
        (6, 0, "retarget uncle parent"),
        (7, 5, "retarget uncle relation"),
    ] {
        let result = authenticated_history(&view, &Parent::Receipt(id(5)), 4, |key, _| {
            let mut work = shares[&key].clone();
            if key == id(uncle) {
                Arc::make_mut(&mut work).job.anchor.height = height;
            }
            Ok(work)
        });
        assert!(matches!(result, Err(Error::CandidateRejected(message)) if message == reason));
    }
}

#[test]
fn retarget_accepts_nonmonotonic_branch_samples() {
    global::set_local_chain_type(global::ChainTypes::Mainnet);
    let profile = Profile::new(
        [0; 32],
        global::ChainTypes::Mainnet,
        &crate::pool::Pool::alpha(),
    );
    let history = [(1, 100_000u128), (2, 90_000u128), (3, 120_000u128)];
    assert_eq!(
        profile.retargeted(1_000, 100, &history, 10, None).unwrap(),
        150_000
    );
}

#[test]
fn retarget_checks_multiplication_overflow() {
    global::set_local_chain_type(global::ChainTypes::Mainnet);
    let profile = Profile::new(
        [0; 32],
        global::ChainTypes::Mainnet,
        &crate::pool::Pool::alpha(),
    );
    let history = [(1, 0u128), (2, u128::MAX)];
    assert!(profile
        .retargeted(1_000, 100, &history, u64::MAX, None)
        .is_err());
}

#[test]
fn retarget_uses_one_second_floor_for_identical_timestamps() {
    global::set_local_chain_type(global::ChainTypes::Mainnet);
    let profile = Profile::new(
        [0; 32],
        global::ChainTypes::Mainnet,
        &crate::pool::Pool::alpha(),
    );
    let history = [(42, 0u128), (42, 100_000u128)];
    assert_eq!(
        profile.retargeted(1_000, 100, &history, 10, None).unwrap(),
        1_000_000
    );
}

#[test]
fn retarget_restarts_after_native_progress_without_a_share() {
    let (mut node, signer, payments, _dir) = crate::node::tests::setup();
    let template = crate::node::tests::prepare_template(
        &mut node,
        &signer,
        &payments,
        grin_core::core::Transaction::empty(),
    )
    .unwrap();
    let view = node.view().unwrap();
    let work = |id, parent: Option<Id>, height, timestamp, difficulty, uncles| {
        let mut job = template.job.clone();
        job.anchor.height = height;
        job.parent = parent.map_or_else(|| Parent::Root(job.anchor.clone()), Parent::Receipt);
        job.timestamp = timestamp;
        job.difficulty = difficulty;
        job.uncles = List(uncles);
        (
            id,
            Arc::new(Work {
                id,
                job,
                native_target: difficulty,
                binding_job: [0; 32],
                bind_nonce: 0,
                header: Default::default(),
            }),
        )
    };
    let (root, before, resumed, followup, old_uncle) =
        ([1; 32], [2; 32], [3; 32], [4; 32], [5; 32]);
    let (root_sibling, steady, steady_child, steady_tip) = ([6; 32], [7; 32], [8; 32], [9; 32]);
    // An authenticated history with an uncle whose sibling lies across the
    // quiet interval. The old work still supports placement.
    let works = std::collections::BTreeMap::from([
        work(root, None, 9, 10, 80, vec![]),
        work(before, Some(root), 9, 20, 80, vec![]),
        work(resumed, Some(before), 15, 30, 40, vec![old_uncle]),
        work(followup, Some(resumed), 15, 40, 40, vec![]),
        work(old_uncle, Some(root), 9, 21, 80, vec![]),
        work(root_sibling, None, 9, 11, 80, vec![]),
        work(steady, Some(root), 10, 20, 80, vec![root_sibling]),
        work(steady_child, Some(steady), 11, 30, 80, vec![]),
        work(steady_tip, Some(steady_child), 12, 40, 80, vec![]),
    ]);
    let history = |parent, height| {
        let (samples, seed, _) =
            authenticated_history(&view, &Parent::Receipt(parent), height, |id, _| {
                Ok(works[&id].clone())
            })
            .unwrap();
        (samples, seed)
    };
    let target = |height, parent| {
        let (samples, bootstrap) = history(parent, height);
        view.profile
            .retargeted(40_960, height + 1, &samples, 10, bootstrap)
            .unwrap()
    };
    assert_eq!(target(14, before), 80);
    assert_eq!(target(15, before), 40);
    assert_eq!(target(21, before), 20);
    let (samples, seed, evidence) =
        authenticated_history(&view, &Parent::Receipt(before), 15, |id, _| {
            assert_eq!(id, before, "a second pre-gap core is outside the retarget");
            Ok(works[&id].clone())
        })
        .unwrap();
    assert!(samples.is_empty());
    assert_eq!(seed, Some(40));
    assert_eq!((evidence.primaries, evidence.uncle_frames), (1, 0));
    let mut reads = Vec::new();
    let (samples, seed, evidence) =
        authenticated_history(&view, &Parent::Receipt(resumed), 16, |id, _| {
            reads.push(id);
            let mut work = works[&id].clone();
            if id == before {
                Arc::make_mut(&mut work).job.uncles = List(vec![root_sibling]);
            }
            Ok(work)
        })
        .unwrap();
    assert_eq!((samples, seed), (vec![(30, 40)], Some(40)));
    assert_eq!(reads, [resumed, before, root, old_uncle]);
    assert_eq!((evidence.primaries, evidence.uncle_frames), (3, 1));
    assert_eq!(target(16, resumed), 40);
    assert_eq!(history(followup, 16).0, vec![(30, 40), (40, 80)]);
    assert_eq!(target(16, followup), 40);
    // One sample reuses the root target. A full window releases that prior
    // while still sampling eligible older uncles without a quiet interval.
    assert_eq!(history(root, 10), (vec![(10, 80)], Some(80)));
    assert_eq!(
        history(steady_tip, 12),
        (vec![(20, 160), (11, 80), (30, 240), (40, 320)], None)
    );

    node.profile.retarget_receipts = 2;
    let view = node.view().unwrap();
    let mut reads = Vec::new();
    let (samples, seed, evidence) =
        authenticated_history(&view, &Parent::Receipt(steady_tip), 12, |id, _| {
            reads.push(id);
            Ok(works[&id].clone())
        })
        .unwrap();
    assert_eq!((samples, seed), (vec![(30, 80), (40, 160)], None));
    assert_eq!(reads, [steady_tip, steady_child, steady]);
    assert_eq!((evidence.primaries, evidence.uncle_frames), (3, 2));
}

#[test]
fn base_allocation_fits_each_profiles_subsidy_and_reservation() {
    for network in [
        global::ChainTypes::Mainnet,
        global::ChainTypes::Testnet,
        global::ChainTypes::AutomatedTesting,
        global::ChainTypes::UserTesting,
    ] {
        let profile = Profile::new([1; 32], network, &crate::pool::Pool::alpha());
        let units = profile.payout_units().unwrap();
        let unit = profile.payout_unit();
        let allocated = u64::from(units) * unit;
        assert_eq!(units, profile.unit_budget);
        assert!(usize::from(profile.coupon_rows()) <= MAX_COUPON_ROWS);
        if matches!(
            network,
            global::ChainTypes::Mainnet | global::ChainTypes::Testnet
        ) {
            assert_eq!(units, 511);
            assert_eq!(unit, 117_416_829);
        }
        assert!(allocated <= profile.subsidy - profile.finder_floor);
        assert!(profile.subsidy - profile.finder_floor - allocated < unit);
        assert!(
            u64::from(units) * PAYOUT_OUTPUT_WEIGHT + PAYOUT_OVERHEAD_WEIGHT
                <= profile.payout_weight_reservation()
        );
    }
}

#[test]
fn maximum_payout_fits_grin_compact_relay_with_a_full_block() {
    use grin_core::core::{CompactBlock, FeeFields, Inputs};
    use grin_core::libtx::{reward, ProofBuilder};

    global::set_local_chain_type(global::ChainTypes::Mainnet);
    let profile = Profile::new(
        [1; 32],
        global::ChainTypes::Mainnet,
        &crate::pool::Pool::alpha(),
    );
    let (keys, path) = crate::node::tests::native_reward_key(92_001);
    let (output, kernel) =
        reward::output(&keys, &ProofBuilder::new(&keys), &path, 0, false).unwrap();
    let pairs = u64::from(profile.unit_budget) + 1;
    let compact_bytes = {
        // This fixture measures serialization. Copy one genuine proof and
        // signature at the right widths, and vary the encoded commitments.
        let mut outputs = Vec::new();
        let mut kernels = Vec::new();
        for index in 0..pairs {
            let mut output = output;
            let mut kernel = kernel;
            let commitment = &index.to_be_bytes();
            output.identifier.commit.0[1..9].copy_from_slice(commitment);
            kernel.excess.0[1..9].copy_from_slice(commitment);
            outputs.push(output);
            kernels.push(kernel);
        }
        for index in pairs..pairs + BINDING_KERNEL_COUNT {
            let mut kernel = kernel;
            kernel.excess.0[1..9].copy_from_slice(&index.to_be_bytes());
            kernels.push(kernel);
        }
        let plain = (consensus::MAX_BLOCK_WEIGHT
            - PAYOUT_OUTPUT_WEIGHT * pairs
            - BINDING_KERNEL_COUNT * consensus::KERNEL_WEIGHT)
            / consensus::KERNEL_WEIGHT;
        kernels.extend((1..=plain).map(|fee| TxKernel {
            features: KernelFeatures::Plain {
                fee: FeeFields::new(0, fee).unwrap(),
            },
            ..kernel
        }));
        let mut header = BlockHeader::default();
        header.pow.proof = pow::Proof::zero(consensus::PROOFSIZE);
        header.pow.proof.edge_bits = profile.edge_bits;
        let body = TransactionBody::init(Inputs::CommitOnly(vec![]), &outputs, &kernels, false)
            .unwrap();
        assert!(body.weight() <= consensus::MAX_BLOCK_WEIGHT);
        native_bytes(&CompactBlock::from(Block { header, body }))
            .unwrap()
            .len() as u64
    };
    assert_eq!(COMPACT_BLOCK_LIMIT, 539_212);
    assert!(compact_bytes <= COMPACT_BLOCK_LIMIT);
}

#[test]
fn denomination_rows_cover_the_fixed_budget() {
    global::set_local_chain_type(global::ChainTypes::Mainnet);
    let mut profile = Profile::new(
        [1; 32],
        global::ChainTypes::Mainnet,
        &crate::pool::Pool::alpha(),
    );
    for (precision, rows) in [(3, 2), (4, 3), (511, 9)] {
        profile.unit_budget = precision;
        assert_eq!(profile.coupon_rows(), rows);
        for row in 0..rows {
            assert_eq!(
                profile.face(row).unwrap(),
                profile.payout_unit() * (1u64 << row)
            );
        }
        assert!(profile.face(rows).is_err());
        let maximum = u32::from(precision);
        assert!(1u32 << (rows - 1) <= maximum);
        assert!(maximum < 1u32 << rows);
        assert_eq!(profile.payout_units().unwrap(), precision);
    }
}

#[test]
fn invalid_profile_cannot_reduce_subsidy_units_to_make_weight_fit() {
    global::set_local_chain_type(global::ChainTypes::AutomatedTesting);
    let mut profile = Profile::new(
        [1; 32],
        global::ChainTypes::AutomatedTesting,
        &crate::pool::Pool::alpha(),
    );
    assert_eq!(profile.unit_budget, 9);
    assert_eq!(profile.coupon_rows(), 4);
    assert_eq!(profile.payout_units().unwrap(), 9);
    profile.unit_budget = 10;
    assert!(profile.payout_units().is_err());
    profile.unit_budget = 0;
    assert!(profile.payout_units().is_err());
    assert!(profile.face(0).is_err());
    profile.unit_budget = 9;
    profile.subsidy = profile.finder_floor;
    assert!(profile.payout_units().is_err());
    assert!(profile.face(0).is_err());
    profile.subsidy = 0;
    assert!(profile.payout_units().is_err());
}
