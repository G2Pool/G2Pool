use super::*;
use crate::{storage::ACQUISITION_LIFETIME, wallet::Signer};

impl Store {
    pub(crate) fn discard_test_intents(&self) -> Result<()> {
        for id in self.pending_solutions()? {
            self.finish_solution(id)?;
        }
        Ok(())
    }

    fn save(&self, template: &Template, block: &Block) -> Result<Id> {
        self.save_local(template, block, true).map(|(id, _)| id)
    }

    pub(crate) fn submit(
        &self,
        chain: &grin_chain::Chain,
        node: &Arc<Mutex<Node>>,
        template: &Template,
        nonce: u64,
        proof: Proof,
    ) -> Result<Submitted> {
        let (header, work_id) = VerifiedProof::candidate(template, nonce, proof)?;
        self.submit_verified(chain, node, VerifiedProof::verify(template, header, work_id)?)
            .map(|(submitted, _)| submitted)
    }
}

pub(crate) fn winning_template(
    node: &mut Node,
    wallet: &Signer,
    payments: &crate::wallet::payments::Payments<crate::wallet::payments::tests::Offline>,
) -> Template {
    use grin_core::{
        global,
        pow::{self, Difficulty},
    };
    let mut template = crate::node::tests::prepare_template(
        node,
        wallet,
        payments,
        grin_core::core::Transaction::empty(),
    )
    .unwrap();
    let parent = node
        .chain
        .get_block_header(&template.block.header.prev_hash)
        .unwrap();
    let target =
        template.block.header.total_difficulty().to_num() - parent.total_difficulty().to_num();
    pow::pow_size(
        &mut template.block.header,
        Difficulty::from_num(target),
        global::proofsize(),
        global::min_edge_bits(),
    )
    .unwrap();
    template
}

fn drive_acquisition(source: &Node, target: &mut Node, tip: Id) {
    let solutions = target.store.clone();
    for _ in 0..1000 {
        let turn = target.start_turn(tip, false, None).unwrap().unwrap();
        let (turn, outcome) = turn.run();
        let progress = target.finish_turn(turn, outcome).unwrap();
        if solutions.pending_solutions().unwrap().contains(&tip) {
            return;
        }
        if let crate::consensus::EvaluationProgress::Missing(key) = progress {
            let keys = vec![key];
            let lease = target
                .reserve_download(
                    tip,
                    "127.0.0.1:3417".parse().unwrap(),
                    keys.clone(),
                    &crate::network::download::Cooldowns::default(),
                )
                .unwrap()
                .unwrap();
            let objects = keys
                .into_iter()
                .map(|key| Object::new(key, source.store.read(key).unwrap()).unwrap())
                .collect();
            let staged = target
                .prepare_staging(
                    objects,
                    crate::node::StageOrigin::Download { tip, lease: &lease },
                )
                .unwrap()
                .unwrap()
                .run()
                .unwrap();
            target.finish_stage(staged).unwrap();
        }
    }
    panic!("acquisition did not reach a native winner");
}

#[test]
fn remote_native_winner_is_journaled_before_view_fencing() {
    use crate::node::tests::{setup_with_difficulty, test_node};
    use grin_core::core::hash::Hashed;

    let (mut source, signer, payments, _source_dir) = setup_with_difficulty(None);
    let template = winning_template(&mut source, &signer, &payments);
    let hash = template.block.hash();
    let id = source.store.save(&template, &template.block).unwrap();
    assert!(
        source.chain.get_block(&hash).is_err(),
        "origin never submitted its winner"
    );
    let (mut target, _target_dir) = test_node(None);
    let solutions = target.store.clone();
    drive_acquisition(&source, &mut target, id);
    assert_eq!(solutions.pending_solutions().unwrap(), vec![id]);
    let target = Arc::new(Mutex::new(target));
    solutions.replay_solutions(&target).unwrap();
    assert!(target.lock().unwrap().chain.get_block(&hash).is_ok());
    assert!(solutions.pending_solutions().unwrap().is_empty());
}

#[test]
fn pending_solution_retains_dependencies_through_collection_and_restart() {
    use crate::{
        codec::Inventory,
        node::tests::{acquire, setup, share, synchronized},
        storage::StorageLimits,
    };
    let (mut donor, donor_signer, donor_wallet, _donor_dir) = setup();
    let (mut node, signer, payments, _dir) = setup();
    let (parent, job) = share(&mut donor, &donor_signer, &donor_wallet);
    assert!(submit_native(&node.chain, job.block.clone()).unwrap());
    acquire(&donor, &mut node, parent);
    let foreign_inventory = Key::new(Kind::Inventory, job.job.inventory);
    let inventory: Inventory = codec::decode(&node.store.read(foreign_inventory).unwrap()).unwrap();
    let page = inventory.page_keys().next().unwrap();
    let old_body = Key::new(Kind::Finder, job.job.finder_reward);
    let solutions = node.store.clone();
    solutions.discard_test_intents().unwrap();
    let template = winning_template(&mut node, &signer, &payments);
    assert!(template.pins().contains(&foreign_inventory));
    assert!(!template.pins().contains(&page));
    assert!(template.pins().contains(&old_body));
    let new_finder = Key::new(Kind::Finder, template.job.finder_reward);
    assert!(matches!(
        node.store.read(new_finder),
        Err(Error::Unavailable(key)) if key == new_finder
    ));
    let id = solutions.save(&template, &template.block).unwrap();
    for object in &template.material {
        assert_eq!(node.store.read(object.key).unwrap(), object.bytes);
    }
    assert!(submit_native(&node.chain, template.block.clone()).unwrap());
    crate::node::tests::prepare_template(
        &mut node,
        &signer,
        &payments,
        grin_core::core::Transaction::empty(),
    )
    .unwrap();
    // Simulate the winner losing its ordinary head owners before restarting.
    // The pending solution is the only owner for the foreign evidence.
    let revision = node.revision().unwrap();
    let anchor = node.view().unwrap().head;
    node.store
        .set_empty_selection(Some(&revision), &anchor, |_| Ok(()))
        .unwrap();
    let chain = node.chain.clone();
    let profile = node.profile.clone();
    let path = node.store.path().to_owned();
    drop(node);
    drop(solutions);
    let store = Store::open(&path, profile.pool_id, StorageLimits::default()).unwrap();
    let mut node = Node::start(
        chain,
        profile,
        store,
        crate::limits::Limits::default(),
        synchronized(),
    )
    .unwrap();
    let now = crate::unix_now();
    node.collect_turn(now, &BTreeSet::new()).unwrap();
    node.collect_turn(now + ACQUISITION_LIFETIME, &BTreeSet::new())
        .unwrap();
    let registration = Key::new(Kind::Inventory, template.job.inventory);
    assert!(node.store.read(registration).is_ok());
    assert!(node.store.read(foreign_inventory).is_ok());
    assert!(node.store.read(page).is_ok());
    assert!(node.store.read(old_body).is_ok());
    let solutions = node.store.clone();
    assert_eq!(solutions.pending_solutions().unwrap(), vec![id]);
    let parent_core = Key::new(Kind::Core, parent);
    let binding = node.store.binding(parent_core).unwrap();
    let parent_intent = solutions.save(&job, &job.block).unwrap();
    assert_eq!(parent_intent, parent);
    assert_eq!(node.store.binding(parent_core).unwrap(), binding);
    solutions.finish_solution(parent_intent).unwrap();
    let node = Arc::new(Mutex::new(node));
    solutions.replay_solutions(&node).unwrap();
    assert!(solutions.pending_solutions().unwrap().is_empty());
    assert!(solutions.solution_keys_for_test(id).unwrap().is_none());
    assert!(node
        .lock()
        .unwrap()
        .store
        .heads()
        .unwrap()
        .iter()
        .any(|head| head.tip == id));
}

#[test]
fn corrupt_solution_material_keeps_the_journal_entry_for_replay() {
    use grin_core::core::hash::Hashed;
    for core_corruption in [false, true] {
        let (mut node, wallet, payments, _dir) = crate::node::tests::setup();
        let template = winning_template(&mut node, &wallet, &payments);
        let solutions = node.store.clone();
        let id = solutions.save(&template, &template.block).unwrap();
        let original = solutions.solution(id).unwrap().unwrap();
        let (material, offset) = if core_corruption {
            // Core is header Blob then inline Job. Flip the first job byte (pool id),
            // keeping valid outer encoding, WorkID, seal, and physical digest header.
            (
                Key::new(Kind::Core, id),
                Some(4 + native::native_bytes(&template.block.header).unwrap().len()),
            )
        } else {
            (Key::new(Kind::Finder, template.job.finder_reward), None)
        };
        solutions
            .corrupt_object_payload_for_test(material, offset)
            .unwrap();
        let node = Arc::new(Mutex::new(node));
        assert!(matches!(
            solutions.replay_solutions(&node),
            Err(Error::Invalid("stored object digest"))
        ));
        assert_eq!(solutions.solution(id).unwrap().unwrap(), original);
        assert!(node
            .lock()
            .unwrap()
            .chain
            .get_block(&template.block.hash())
            .is_ok());
        assert!(solutions.solution_keys_for_test(id).unwrap().is_some());
        assert!(matches!(
            solutions.replay_solutions(&node),
            Err(Error::Invalid("stored object digest"))
        ));
        assert_eq!(solutions.solution(id).unwrap().unwrap(), original);
    }
}

#[test]
fn rejected_pool_accounting_removes_entry_and_does_not_block_a_valid_saved_winner() {
    use grin_core::core::hash::Hashed;
    let (mut node, wallet, payments, _dir) = crate::node::tests::setup();
    let valid = winning_template(&mut node, &wallet, &payments);
    let solutions = node.store.clone();
    let save = |template: &Template| solutions.save(template, &template.block).unwrap();
    let good_id = save(&valid);
    // Mine a successor for the rejected intent so its header-addressed WorkID
    // does not overwrite the valid intent's Core binding.
    assert!(submit_native(&node.chain, valid.block.clone()).unwrap());
    let mut bad = winning_template(&mut node, &wallet, &payments);
    bad.job.pool_id[0] ^= 1;
    // Journal the malformed bundle as an accounting intent.
    bad.job.difficulty = u64::MAX;
    let bad_hash = bad.block.hash();
    let bad_id = save(&bad);
    assert_ne!(bad_id, good_id);
    let node = Arc::new(Mutex::new(node));
    solutions.replay_solutions(&node).unwrap();
    assert!(solutions.pending_solutions().unwrap().is_empty());
    assert!(node.lock().unwrap().chain.get_block(&bad_hash).is_ok());
    for id in [good_id, bad_id] {
        assert!(solutions.solution_keys_for_test(id).unwrap().is_none());
    }
    assert!(node
        .lock()
        .unwrap()
        .store
        .heads()
        .unwrap()
        .iter()
        .any(|head| head.tip == good_id));
    solutions.replay_solutions(&node).unwrap();
    assert!(solutions.pending_solutions().unwrap().is_empty());
}
