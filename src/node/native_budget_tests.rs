use super::*;
use crate::{
    consensus::{Evaluation, PayoutRecord, Session},
};
use grin_core::global;

fn cold_session(
    store: &impl Source,
    view: &View<'_>,
    tip: Id,
    limits: Limits,
) -> (Evaluation, PayoutRecord) {
    let mut session = Session::new(tip, view.head.clone(), view.profile.pool_id);
    for _ in 0..128 {
        match session
            .poll(
                store,
                view,
                limits.clone(),
                Arc::new(AtomicBool::new(false)),
                1,
            )
            .unwrap()
        {
            EvaluationProgress::Ready(result) => {
                return (
                    *result,
                    session.facts().financial().unwrap().record.clone(),
                );
            }
            EvaluationProgress::Pending => assert!(session.native_winner().is_none()),
            EvaluationProgress::Missing(key) => panic!("incomplete fixture material: {key}"),
            EvaluationProgress::Known => panic!("fresh session already knows tip"),
        }
    }
    panic!("cold validation did not finish");
}

#[test]
fn cold_validation_of_losing_shares_reads_reward_appends_without_native_writes() {
    use grin_core::{
        core::{FeeFields, KernelFeatures, Transaction},
        libtx::{self, build, ProofBuilder},
    };
    use std::cell::RefCell;

    struct CountMaterial<'a>(&'a Store, RefCell<Vec<Key>>);
    impl Source for CountMaterial<'_> {
        fn read(&self, key: Key) -> Result<Arc<[u8]>> {
            if matches!(key.kind, Kind::Transaction | Kind::RewardAppend) {
                self.1.borrow_mut().push(key);
            }
            self.0.read(key)
        }
    }

    let (mut node, signer, wallet, _dir) = tests::setup_with_difficulty(Some(10_240));
    node.profile.set_receipt_windows(6);
    node.store
        .attach_native(node.chain.clone(), node.profile.clone())
        .unwrap();
    let funding = 520_100;
    for child in funding..funding + 3 {
        let block = tests::native_block(&node, &node.chain.head_header().unwrap(), child);
        node.chain
            .process_block(block, grin_chain::Options::MINE)
            .unwrap();
    }
    let (keys, input) = tests::native_reward_key(funding);
    let (_, output) = tests::native_reward_key(funding + 10);
    let value = node.profile.subsidy();
    let fee = libtx::tx_fee(1, 1, 1);
    let body = build::transaction(
        KernelFeatures::Plain {
            fee: FeeFields::new(0, fee).unwrap(),
        },
        &[
            build::coinbase_input(value, input),
            build::output(value - fee, output),
        ],
        &keys,
        &ProofBuilder::new(&keys),
    )
    .unwrap();

    let mut tip = None;
    let mut transactions = BTreeSet::new();
    let mut appends = BTreeSet::new();
    let start = crate::unix_now_i64() - 60;
    for index in 0..6 {
        let tx = if index % 2 == 0 {
            Transaction::empty()
        } else {
            body.clone()
        };
        let (next, template) = tests::losing_share_with_transaction(
            &mut node,
            &signer,
            &wallet,
            tx,
            Some(start + index * 10),
        );
        if let Some(previous) = tip {
            assert_eq!(template.job.parent, Parent::Receipt(previous));
        }
        assert_eq!(template.job.anchor.height, 3);
        assert_eq!(template.block.inputs().len(), index as usize % 2);
        transactions.insert(Key::new(Kind::Transaction, template.job.transaction_only));
        appends.insert(Key::new(Kind::RewardAppend, template.job.reward_append));
        tip = Some(next);
    }
    assert_eq!(transactions.len(), 2);
    assert!((2..=6).contains(&appends.len()));
    for key in transactions {
        assert!(matches!(node.store.read(key), Err(Error::Unavailable(missing)) if missing == key));
    }

    // All six proofs now use the same historical native parent.
    let block = tests::native_block(&node, &node.chain.head_header().unwrap(), funding + 3);
    node.chain
        .process_block(block, grin_chain::Options::MINE)
        .unwrap();
    tests::recover(&mut node);
    let tip = tip.unwrap();
    let source = node.store.read_source().unwrap();
    let chain = node.chain.clone();
    let profile = node.profile.clone();
    let headers = chain.header_pmmr();
    let tree = chain.txhashset();
    let (evaluation, payout, reads) = std::thread::scope(|scope| {
        let headers_read = headers.read();
        let tree_read = tree.read();
        let (send, receive) = std::sync::mpsc::sync_channel(1);
        scope.spawn(move || {
            global::set_local_chain_type(global::ChainTypes::AutomatedTesting);
            let store = source.open().unwrap();
            let source = CountMaterial(&store, RefCell::new(Vec::new()));
            let view = View::pin(&chain, profile, crate::unix_now_i64()).unwrap();
            let (evaluation, payout) = cold_session(&source, &view, tip, Limits::default());
            send.send((evaluation, payout, source.1.into_inner()))
                .unwrap();
        });
        let result = receive.recv_timeout(std::time::Duration::from_secs(10));
        drop(tree_read);
        drop(headers_read);
        result.expect("losing replay must finish while both Grin read locks are held")
    });
    assert_eq!(reads.into_iter().collect::<BTreeSet<_>>(), appends);
    assert!(appends.is_subset(&evaluation.required));
    assert!(!evaluation
        .required
        .iter()
        .any(|key| key.kind == Kind::Transaction));
    let view = node.view().unwrap();
    assert_eq!(
        &payout,
        node.verified_facts(&view.head)
            .unwrap()
            .zero_fee_payout()
            .unwrap()
    );
}
