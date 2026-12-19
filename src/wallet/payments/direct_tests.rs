use super::*;
use crate::node::tests::{chain_block, test_chain};
use grin_servers::common::adapters::{PoolToChainAdapter, PoolToNetAdapter};

#[test]
fn wallet_scans_wait_for_validated_bodies_and_page_through_pmmr_outputs() {
    let (chain, _profile, _dir) = test_chain(None);
    let pool = Arc::new(grin_util::RwLock::new(grin_pool::TransactionPool::new(
        Default::default(),
        Arc::new(PoolToChainAdapter::new()),
        Arc::new(PoolToNetAdapter::new(Default::default())),
    )));
    let mut client = DirectNodeClient::new(chain.clone(), pool.clone(), Arc::default());
    let block = chain_block(&chain, &chain.head_header().unwrap(), 62_701);
    let commitment = block.outputs()[0].commitment();
    let excess = block.kernels()[0].excess;
    assert!(with_wallet_head(&chain, || {
        chain
            .process_block_header(&block.header, grin_chain::Options::NONE)
            .unwrap();
        Ok(())
    })
    .is_err());
    assert!(client.get_chain_tip().is_err());
    assert!(client.height_range_to_pmmr_indices(0, Some(1)).is_err());
    assert!(client.get_outputs_by_pmmr_index(1, None, 20).is_err());
    assert!(client.get_kernel(&excess, None, None).is_err());

    chain.process_block(block, grin_chain::Options::MINE).unwrap();
    let (_, end) = client.height_range_to_pmmr_indices(0, Some(1)).unwrap();
    let (_, _, outputs) = client.get_outputs_by_pmmr_index(1, Some(end), 20).unwrap();
    let output = outputs.iter().find(|output| output.0 == commitment).unwrap();
    assert_eq!(output.3, 1);
    assert_eq!(output.4, chain.get_output_pos(&commitment).unwrap() + 1);
    assert_eq!(
        client.get_kernel(&excess, None, None).unwrap().unwrap().1,
        1
    );

    let client = DirectNodeClient::new(chain.clone(), pool, Arc::default());
    let mut expected = Vec::new();
    for child in 62_710..62_714 {
        let block = chain_block(&chain, &chain.head_header().unwrap(), child);
        expected.push(block.outputs()[0].commitment());
        chain
            .process_block(block, grin_chain::Options::MINE)
            .unwrap();
    }
    let (mut start, end) = client.height_range_to_pmmr_indices(2, Some(5)).unwrap();
    let mut recovered = Vec::new();
    let mut pages = 0;
    loop {
        let (highest, last, outputs) = client
            .get_outputs_by_pmmr_index(start, Some(end), 1)
            .unwrap();
        assert_eq!(highest, end);
        assert!(last >= start);
        recovered.extend(outputs.into_iter().map(|output| output.0));
        pages += 1;
        if last >= highest {
            break;
        }
        start = last + 1;
    }
    assert!(pages > 1);
    assert_eq!(recovered, expected);
}
