use super::*;
use crate::node::tests::{native_block, setup};
use grin_servers::common::adapters::{PoolToChainAdapter, PoolToNetAdapter};

#[test]
fn wallet_scans_wait_for_validated_bodies_and_return_sdk_positions() {
    let (node, _signer, _payments, _dir) = setup();
    let chain = &node.chain;
    let pool = Arc::new(grin_util::RwLock::new(grin_pool::TransactionPool::new(
        Default::default(),
        Arc::new(PoolToChainAdapter::new()),
        Arc::new(PoolToNetAdapter::new(Default::default())),
    )));
    let mut client = DirectNodeClient::new(chain.clone(), pool, Arc::default());
    let block = native_block(&node, &chain.head_header().unwrap(), 62_701);
    let commitment = block.outputs()[0].commitment();
    let excess = block.kernels()[0].excess;
    assert!(with_wallet_head(chain, || {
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
}

#[test]
fn wallet_scan_recovers_every_output_across_pmmr_pages() {
    let (node, _signer, _payments, _dir) = setup();
    let chain = &node.chain;
    let pool = Arc::new(grin_util::RwLock::new(grin_pool::TransactionPool::new(
        Default::default(),
        Arc::new(PoolToChainAdapter::new()),
        Arc::new(PoolToNetAdapter::new(Default::default())),
    )));
    let client = DirectNodeClient::new(chain.clone(), pool, Arc::default());
    let mut expected = Vec::new();
    for child in 62_710..62_714 {
        let block = native_block(&node, &chain.head_header().unwrap(), child);
        expected.push(block.outputs()[0].commitment());
        chain
            .process_block(block, grin_chain::Options::MINE)
            .unwrap();
    }
    let (mut start, end) = client.height_range_to_pmmr_indices(1, Some(4)).unwrap();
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
