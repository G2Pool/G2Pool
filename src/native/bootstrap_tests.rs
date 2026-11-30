use super::replay_tests::anchor;
use super::*;
use crate::{
    consensus::Validator,
    limits::Limits,
    node::Node,
    objects::{Kind, Source},
    storage::{Object, Store},
    wallet::{payments::Payments, Signer},
};
use grin_core::core::pmmr::segment::{Segment, SegmentIdentifier};
use std::path::Path;

type Wallet = Payments<crate::wallet::payments::tests::Offline>;

fn open_chain(path: &Path, genesis: Block) -> Arc<Chain> {
    Arc::new(
        Chain::init(
            path.to_str().unwrap().into(),
            Arc::new(grin_chain::types::NoopAdapter {}),
            genesis,
            pow::verify_size,
            false,
            None,
        )
        .unwrap(),
    )
}

fn source(chain: Arc<Chain>, path: &Path, lifetime: u64) -> (Node, Signer, Wallet) {
    std::fs::create_dir_all(path).unwrap();
    let wallet = Payments::create(path, crate::wallet::payments::tests::Offline).unwrap();
    let signer = wallet.signer().unwrap();
    let mut profile = Profile::new(
        hash_bytes(chain.genesis().hash()),
        global::ChainTypes::UserTesting,
        &crate::pool::Pool::alpha(),
    );
    profile.extend_finance_fixture(11);
    let mut store = Store::open(&path.join("pool"), profile.pool_id, Default::default()).unwrap();
    store.bind_wallet(signer.account()).unwrap();
    let mut node = Node::start(
        chain.clone(),
        profile,
        store,
        Limits::default(),
        crate::node::tests::synchronized(),
    )
    .unwrap();
    // Build the legacy, unsafe finance policy only inside this fixture. The
    // production startup guard correctly prevents starting it after fast sync.
    node.profile.extend_finance_fixture(lifetime);
    node.store
        .attach_native(chain, node.profile.clone())
        .unwrap();
    (node, signer, wallet)
}

fn validator<'a, 'v>(store: &'a Store, view: &'a View<'v>) -> Validator<'a, 'v, Store> {
    Validator::bounded(
        store,
        view,
        Limits::default(),
        Arc::new(std::sync::atomic::AtomicBool::new(false)),
    )
}

#[test]
fn partial_native_segments_defer_body_state_reads() {
    let (node, _, _, dir) = crate::node::tests::setup();
    let genesis = node.chain.genesis();
    let first = crate::node::tests::native_block(&node, &genesis, 500_001);
    let restored = open_chain(
        &dir.path().join("partial-grin"),
        node.chain.get_block(&genesis.hash()).unwrap(),
    );
    for chain in [&node.chain, &restored] {
        chain
            .process_block(first.clone(), grin_chain::Options::MINE)
            .unwrap();
    }
    let second = crate::node::tests::native_block(&node, &first.header, 500_002);
    node.chain
        .process_block(second.clone(), grin_chain::Options::MINE)
        .unwrap();
    restored
        .process_block_header(&second.header, grin_chain::Options::SYNC)
        .unwrap();
    let view = View::pin(&restored, node.profile.clone(), 0).unwrap();
    let commitment = first.outputs()[0].commitment();
    let groups = [(&view.head, std::slice::from_ref(&commitment))];
    let mut history = OutputHistory::default();
    assert_eq!(view.unspent_groups(&groups, &mut history).unwrap(), [true]);
    assert_eq!(history.current_reads, 1);
    view.candidate(&second).unwrap();

    // PIBD appends authenticated kernel data before it installs the body
    // head. The first block supplies the leaf at zero in this test chain.
    let handles = node.chain.txhashset();
    let segment = Segment::from_pmmr(
        SegmentIdentifier { height: 1, idx: 0 },
        &handles.read().kernel_pmmr_at(&second.header),
        false,
    )
    .unwrap();
    segment
        .validate(
            second.header.kernel_mmr_size,
            None,
            second.header.kernel_root,
        )
        .unwrap();
    {
        // Use the same native extension as the desegmenter. Its bitmap
        // setup assumes an archive with more outputs than this fixture.
        let headers = restored.header_pmmr();
        let tree = restored.txhashset();
        let store = restored.store();
        let mut batch = store.batch().unwrap();
        txhashset::extending(
            &mut headers.write(),
            &mut tree.write(),
            &mut batch,
            |ext, _| ext.extension.apply_kernel_segment(segment),
        )
        .unwrap();
    }
    assert_eq!(restored.head_header().unwrap(), first.header);
    assert_eq!(
        restored.txhashset().read().kernel_mmr_size(),
        second.header.kernel_mmr_size
    );
    assert!(matches!(
        view.unspent_groups(&groups, &mut history),
        Err(Error::NativeUnavailable(_))
    ));
    assert!(matches!(
        view.candidate(&second),
        Err(Error::NativeUnavailable(_))
    ));
}

#[test]
fn snapshot_bootstrap_cold_validation_requires_the_full_nested_finance_horizon() {
    global::set_local_chain_type(global::ChainTypes::UserTesting);
    let dir = tempfile::tempdir().unwrap();
    let genesis = pow::mine_genesis_block().unwrap();
    let chain = open_chain(&dir.path().join("source-grin"), genesis.clone());
    let (mut unsafe_source, unsafe_signer, unsafe_wallet) =
        source(chain.clone(), &dir.path().join("unsafe"), 12);
    let (mut safe_source, safe_signer, safe_wallet) =
        source(chain.clone(), &dir.path().join("safe"), 11);
    assert_eq!(unsafe_source.profile.required_native_history(), 22);
    assert_eq!(safe_source.profile.required_native_history(), 20);
    let mut unsafe_tip = None;
    let mut safe_tip = None;
    for height in 1..=100 {
        let parent = chain.head_header().unwrap();
        let block = crate::node::tests::native_block(&safe_source, &parent, 500_000 + height);
        chain
            .process_block(block, grin_chain::Options::MINE)
            .unwrap();
        if [79, 90, 100].contains(&height) {
            let (tip, template) =
                crate::node::tests::share(&mut unsafe_source, &unsafe_signer, &unsafe_wallet);
            assert_eq!(template.job.anchor.height, u64::from(height));
            if let Some(parent) = unsafe_tip {
                assert_eq!(template.job.parent, Parent::Receipt(parent));
            }
            unsafe_tip = Some(tip);
        }
        if [80, 90, 100].contains(&height) {
            let (tip, template) =
                crate::node::tests::share(&mut safe_source, &safe_signer, &safe_wallet);
            assert_eq!(template.job.anchor.height, u64::from(height));
            if let Some(parent) = safe_tip {
                assert_eq!(template.job.parent, Parent::Receipt(parent));
            }
            safe_tip = Some(tip);
        }
    }

    // Use Grin's real archive calculation, snapshot serialization, validation,
    // tail reset, and subsequent ordinary full-block application.
    let archive = chain.txhashset_archive_header().unwrap();
    assert_eq!(archive.height, 80);
    let restored = open_chain(&dir.path().join("restored-grin"), genesis);
    let headers: Vec<_> = (1..=100)
        .map(|height| chain.get_header_by_height(height).unwrap())
        .collect();
    restored
        .sync_block_headers(
            &headers,
            restored.header_head().unwrap(),
            grin_chain::Options::SYNC,
        )
        .unwrap();
    let (_, _, snapshot) = chain.txhashset_read(archive.hash()).unwrap();
    assert!(!restored
        .txhashset_write(archive.hash(), snapshot, &grin_chain::types::NoStatus)
        .unwrap());
    assert_eq!(restored.head().unwrap().height, 80);
    assert_eq!(restored.tail().unwrap().height, 80);
    assert!(!restored.block_exists(archive.hash()).unwrap());
    for header in &headers[80..] {
        restored
            .process_block(
                chain.get_block(&header.hash()).unwrap(),
                grin_chain::Options::SYNC,
            )
            .unwrap();
    }
    assert_eq!(restored.head().unwrap(), chain.head().unwrap());
    assert_eq!(restored.tail().unwrap().height, 80);

    let view = safe_source.view().unwrap();
    let oldest = view.head.height - u64::from(global::cut_through_horizon());
    let sample_anchors: Vec<_> = headers
        .iter()
        .filter(|header| header.height >= oldest)
        .step_by(3)
        .map(anchor)
        .collect();
    let keys = [37, 75].map(|height| {
        chain
            .get_block(&headers[height - 1].hash())
            .unwrap()
            .outputs()[0]
            .commitment()
    });
    let groups: Vec<_> = sample_anchors
        .iter()
        .map(|anchor| (anchor, keys.as_slice()))
        .collect();
    let mut cached = OutputHistory::default();
    view.unspent_groups(&groups, &mut cached).unwrap();
    let mut timings = [Vec::new(), Vec::new(), Vec::new(), Vec::new()];
    for _ in 0..3 {
        let started = std::time::Instant::now();
        let rewind: Vec<_> = groups
            .iter()
            .flat_map(|(anchor, keys)| view.rewind_unspent_for_test(anchor, keys).unwrap())
            .collect();
        timings[0].push(started.elapsed());
        let started = std::time::Instant::now();
        let separate: Vec<_> = groups
            .iter()
            .flat_map(|(anchor, keys)| view.unspent_many(anchor, keys).unwrap())
            .collect();
        timings[1].push(started.elapsed());
        let started = std::time::Instant::now();
        let grouped = view
            .unspent_groups(&groups, &mut OutputHistory::default())
            .unwrap();
        timings[2].push(started.elapsed());
        let started = std::time::Instant::now();
        let warm = view.unspent_groups(&groups, &mut cached).unwrap();
        timings[3].push(started.elapsed());
        assert_eq!(rewind, separate);
        assert_eq!(rewind, grouped);
        assert_eq!(rewind, warm);
    }
    for sample in &mut timings {
        sample.sort_unstable();
    }
    eprintln!(
        "native history: {} points at {} heights, {} separate body steps, {} grouped body steps; median rewind {:?}, separate {:?}, grouped cold {:?}, grouped cached {:?}",
        groups.len() * keys.len(),
        groups.len(),
        sample_anchors.iter().map(|a| view.head.height - a.height).sum::<u64>(),
        view.head.height - sample_anchors[0].height,
        timings[0][1],
        timings[1][1],
        timings[2][1],
        timings[3][1],
    );

    for (source, tip, succeeds) in [
        (&unsafe_source, unsafe_tip.unwrap(), false),
        (&safe_source, safe_tip.unwrap(), true),
    ] {
        let view = source.view().unwrap();
        // Each validation starts with empty facts, including on the full source.
        let expected = validator(&source.store, &view).evaluate(tip).unwrap();
        let mut keys = expected.required.clone();
        let inventories: Vec<Inventory> = keys
            .iter()
            .filter(|key| key.kind == Kind::Inventory)
            .map(|key| decode(&source.store.read(*key).unwrap()).unwrap())
            .collect();
        for inventory in inventories {
            keys.extend(inventory.page_keys());
        }
        let objects: Vec<_> = keys
            .into_iter()
            .map(|key| Object::new(key, source.store.read(key).unwrap()).unwrap())
            .collect();
        let mut store = Store::open(
            &dir.path()
                .join(if succeeds { "safe-cold" } else { "unsafe-cold" }),
            source.profile.pool_id,
            Default::default(),
        )
        .unwrap();
        store.stage(&objects).unwrap();
        let cold = View::pin(&restored, source.profile.clone(), view.now).unwrap();
        let anchor = |height| Anchor {
            height,
            hash: hash_bytes(restored.get_header_by_height(height).unwrap().hash()),
        };
        // Both paths use the retained native bodies. At the archive boundary
        // they succeed. The preceding anchor would require the unavailable
        // archive block itself.
        cold.unspent_many(&anchor(80), &[]).unwrap();
        cold.rewind_unspent_for_test(&anchor(80), &[]).unwrap();
        for result in [
            cold.unspent_many(&anchor(79), &[]),
            cold.rewind_unspent_for_test(&anchor(79), &[]),
        ] {
            assert!(matches!(result, Err(Error::NativeUnavailable(_))));
        }
        let result = validator(&store, &cold).evaluate(tip);
        if succeeds {
            let actual = result.unwrap();
            assert_eq!(actual.tip, expected.tip);
            assert_eq!(actual.required, expected.required);
            let parent = Parent::Receipt(tip);
            let expected_payout = validator(&source.store, &view)
                .plan(&parent, &view.head, 0)
                .unwrap();
            let actual_payout = validator(&store, &cold)
                .plan(&parent, &cold.head, 0)
                .unwrap();
            assert_eq!(actual_payout.record, expected_payout.record);
        } else {
            assert!(
                matches!(result, Err(Error::NativeUnavailable(_))),
                "{result:?}"
            );
        }
    }
}
