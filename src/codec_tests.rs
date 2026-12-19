use super::*;

#[test]
fn signed_core_ceiling_covers_each_native_share_profile() {
    use grin_core::{
        core::BlockHeader,
        global::{self, ChainTypes},
    };

    let anchor = Anchor {
        height: 1,
        hash: [2; 32],
    };
    let job = Job {
        pool_id: [1; 32],
        anchor,
        timestamp: 3,
        parent: Parent::Receipt([3; 32]),
        account: [4; 33],
        inventory: [5; 32],
        inventory_revision: 0,
        difficulty: 6,
        uncles: List(vec![[7; 32]; MAX_JOB_UNCLES]),
        transaction_only: [8; 32],
        finder_reward: [11; 32],
        reward_append: [12; 32],
    };
    assert_eq!(encode(&job).unwrap().len(), MAX_JOB_BYTES);
    for network in [
        ChainTypes::Mainnet,
        ChainTypes::Testnet,
        ChainTypes::AutomatedTesting,
        ChainTypes::UserTesting,
    ] {
        global::set_local_chain_type(network);
        let profile = crate::native::Profile::new([0; 32], network, &crate::pool::Pool::alpha());
        let mut header = BlockHeader::default();
        header.pow.proof.edge_bits = profile.edge_bits();
        let bytes = crate::native::native_bytes(&header).unwrap();
        assert!(bytes.len() <= MAX_SHARE_HEADER_BYTES);
        if matches!(network, ChainTypes::Mainnet | ChainTypes::Testnet) {
            assert_eq!(bytes.len(), MAX_SHARE_HEADER_BYTES);
        }
        let core = Core {
            header: Blob(bytes),
            job: job.clone(),
            signature: [0; 64],
            bind_nonce: 12,
            binding_path: List(vec![[7; 32]; MAX_BINDING_PATH]),
        };
        let encoded = encode(&core).unwrap();
        assert_eq!(decode::<Core>(&encoded).unwrap(), core);
        if network == ChainTypes::Mainnet {
            assert_eq!(encoded.len(), MAX_CORE_BYTES);
        }
    }
}

#[test]
fn reward_append_codec_enforces_each_field_ceiling_and_content_id() {
    use crate::objects::{Key, Kind};

    let proof = RewardAppend {
        bitmap_root: [1; 32],
        output_slots: List(vec![0]),
        hidden_outputs: List(vec![[[2; 32], [3; 32]]]),
        hidden_kernels: Blob(vec![0, 0]),
    };
    let mut bytes = encode(&proof).unwrap();
    assert_eq!(bytes.len(), 104);
    assert_eq!(decode::<RewardAppend>(&bytes).unwrap(), proof);
    let kind = Kind::RewardAppend;
    assert_eq!(kind.ceiling(), RewardAppend::MAX);
    let proof_id = id(&proof).unwrap();
    assert_eq!(Key::checked(kind, proof_id, &bytes).unwrap().id, proof_id);
    assert!(Key::checked(kind, [0; 32], &bytes).is_err());
    assert!(decode::<RewardAppend>(&bytes[..bytes.len() - 1]).is_err());
    bytes.push(0);
    assert!(decode::<RewardAppend>(&bytes).is_err());

    let mut oversized = proof.clone();
    oversized.output_slots.0.resize(MAX_REWARD_SLOTS + 1, 0);
    assert!(encode(&oversized).is_err());
    let mut oversized = proof.clone();
    oversized
        .hidden_outputs
        .0
        .resize(MAX_APPENDED_OUTPUTS + 1, [[0; 32]; 2]);
    assert!(encode(&oversized).is_err());
    let mut oversized = proof.clone();
    oversized
        .hidden_kernels
        .0
        .resize(MAX_HIDDEN_KERNELS_BYTES + 1, 0);
    assert!(encode(&oversized).is_err());
    let mut oversized = proof;
    oversized
        .hidden_outputs
        .0
        .resize(MAX_APPENDED_OUTPUTS, [[0; 32]; 2]);
    // Both lists and the whole encoding fit their ceilings, but the body
    // cannot fit Grin's combined output and kernel weight limit.
    assert!(matches!(
        encode(&oversized),
        Err(Error::Invalid("reward append weight"))
    ));
    let mut raw = Vec::new();
    oversized.bitmap_root.write(&mut raw).unwrap();
    oversized.output_slots.write(&mut raw).unwrap();
    oversized.hidden_outputs.write(&mut raw).unwrap();
    raw.extend_from_slice(&oversized.hidden_kernels.0);
    assert!(raw.len() <= RewardAppend::MAX);
    assert!(matches!(
        decode::<RewardAppend>(&raw),
        Err(Error::Invalid("reward append weight"))
    ));
}

#[test]
fn reward_append_accepts_the_byte_ceiling_and_rejects_weight_valid_oversize() {
    use grin_core::{
        consensus::MAX_BLOCK_WEIGHT,
        core::{FeeFields, TransactionBody, TxKernel},
    };

    let kernel = crate::native::native_bytes(&TxKernel::with_features(
        KernelFeatures::HeightLocked {
            fee: FeeFields::new(0, 1).unwrap(),
            lock_height: 1,
        },
    ))
    .unwrap();
    let pairs = 1_665u16;
    let mut proof = RewardAppend {
        bitmap_root: [0; 32],
        output_slots: List(vec![0]),
        hidden_outputs: List(vec![[[0; 32]; 2]; usize::from(pairs)]),
        hidden_kernels: Blob([pairs.to_be_bytes().to_vec(), kernel.repeat(pairs.into())].concat()),
    };
    assert_eq!(MAX_REWARD_APPEND_BYTES, 296_410);
    let bytes = encode(&proof).unwrap();
    assert_eq!(bytes.len(), MAX_REWARD_APPEND_BYTES);
    assert_eq!(decode::<RewardAppend>(&bytes).unwrap(), proof);

    let kernels = pairs + 1;
    proof.hidden_kernels.0[..size_of::<u16>()].copy_from_slice(&kernels.to_be_bytes());
    proof.hidden_kernels.0.extend_from_slice(&kernel);
    assert!(
        TransactionBody::weight_by_iok(
            0,
            u64::from(pairs) + 1,
            u64::from(kernels) + 1 + BINDING_KERNEL_COUNT,
        ) <= MAX_BLOCK_WEIGHT
    );
    assert!(matches!(
        encode(&proof),
        Err(Error::Invalid("reward append size"))
    ));
}

#[test]
fn reward_append_size_matches_mixed_native_kernel_encodings() {
    use grin_core::core::{FeeFields, NRDRelativeHeight, TxKernel};

    let fee = FeeFields::new(0, 1).unwrap();
    let features = [
        KernelFeatures::Plain { fee },
        KernelFeatures::NoRecentDuplicate {
            fee,
            relative_height: NRDRelativeHeight::new(1).unwrap(),
        },
        KernelFeatures::HeightLocked {
            fee,
            lock_height: 1,
        },
    ];
    let mut kernels = (features.len() as u16).to_be_bytes().to_vec();
    let mut payload_bytes = 0;
    for feature in features.into_iter().chain([KernelFeatures::Coinbase]) {
        let bytes = crate::native::native_bytes(&TxKernel::with_features(feature)).unwrap();
        let size = RewardAppend::native_kernel_bytes(feature);
        assert_eq!(bytes.len(), size);
        if feature != KernelFeatures::Coinbase {
            payload_bytes += size;
            kernels.extend(bytes);
        }
    }
    let proof = RewardAppend {
        bitmap_root: [0; 32],
        output_slots: List(vec![0, 2]),
        hidden_outputs: List(vec![[[0; 32]; 2]; 3]),
        hidden_kernels: Blob(kernels),
    };
    assert_eq!(
        RewardAppend::encoded_bytes(2, 3, payload_bytes),
        Some(encode(&proof).unwrap().len())
    );
}

#[test]
fn native_transaction_ceiling_covers_grins_largest_item_per_weight() {
    use grin_core::{
        consensus::{KERNEL_WEIGHT, MAX_BLOCK_WEIGHT},
        core::{FeeFields, KernelFeatures, Transaction, TxKernel},
    };

    let tx = Transaction::empty();
    let header_bytes = crate::native::native_bytes(&tx).unwrap().len();
    let tx = tx.with_kernel(TxKernel::with_features(KernelFeatures::HeightLocked {
        fee: FeeFields::new(0, 1).unwrap(),
        lock_height: 1,
    }));
    let kernel_bytes = crate::native::native_bytes(&tx).unwrap().len() - header_bytes;
    assert_eq!(kernel_bytes, 114);
    assert_eq!(
        MAX_NATIVE_TX_BYTES,
        header_bytes + kernel_bytes * MAX_BLOCK_WEIGHT as usize / KERNEL_WEIGHT as usize,
    );
}

#[test]
fn transaction_payload_borrows_the_encoding_and_checks_its_boundary() {
    let mut transaction = TxOnly {
        native: Blob(vec![7, 8, 9]),
    };
    let bytes = encode(&transaction).unwrap();
    assert_eq!(bytes, [7, 8, 9]);
    assert_eq!(TxOnly::payload(&bytes).unwrap().as_ptr(), bytes.as_ptr());

    transaction.native.0.resize(MAX_NATIVE_TX_BYTES, 0);
    let mut bytes = encode(&transaction).unwrap();
    assert_eq!(bytes.len(), MAX_NATIVE_TX_BYTES);
    assert_eq!(decode::<TxOnly>(&bytes).unwrap(), transaction);
    assert!(validate(TxOnly::DOMAIN, &bytes).is_ok());
    bytes.push(0);
    assert!(decode::<TxOnly>(&bytes).is_err());
    assert!(validate(TxOnly::DOMAIN, &bytes).is_err());
    assert!(encode(&TxOnly { native: Blob(bytes) }).is_err());
}

#[test]
fn borrowed_coupon_pages_preserve_leaf_ids_and_encoding_checks() {
    let page = CouponPage {
        coupons: List(
            [1, 2]
                .into_iter()
                .map(|tag| Coupon {
                    reward: Reward {
                        output: Blob(vec![tag; tag as usize]),
                        kernel: Blob(vec![tag + 2; 3]),
                    },
                    owner_auth: [tag + 4; 64],
                })
                .collect(),
        ),
    };
    let mut bytes = encode(&page).unwrap();
    {
        let borrowed = CouponPage::encoded_coupons(&bytes).unwrap();
        assert_eq!(borrowed.len(), page.coupons.0.len());
        assert_eq!(borrowed[0].output.as_ptr(), bytes[6..].as_ptr());
        for (encoded, coupon) in borrowed.iter().zip(&page.coupons.0) {
            assert_eq!(encoded.output, coupon.reward.output.0);
            assert_eq!(encoded.kernel, coupon.reward.kernel.0);
            assert_eq!(encoded.owner_auth, &coupon.owner_auth);
            assert_eq!(
                encoded.ids(),
                (id(coupon).unwrap(), id(&coupon.reward).unwrap())
            );
        }
    }
    assert!(CouponPage::encoded_coupons(&bytes[..bytes.len() - 1]).is_err());
    bytes.push(0);
    assert!(validate(CouponPage::DOMAIN, &bytes).is_err());
    bytes.pop();
    bytes[2..6].copy_from_slice(&((MAX_REWARD_OUTPUT + 1) as u32).to_be_bytes());
    assert!(validate(CouponPage::DOMAIN, &bytes).is_err());
}

#[test]
fn native_coupon_page_fits_two_lmdb_overflow_pages() {
    use crate::native::native_bytes;
    use grin_core::{
        core::{FeeFields, TxKernel},
        libtx::{reward, ProofBuilder},
    };

    let (keys, path) = crate::node::tests::native_reward_key(92_001);
    let (output, kernel) =
        reward::output(&keys, &ProofBuilder::new(&keys), &path, 0, false).unwrap();
    let output = native_bytes(&output).unwrap();
    assert_eq!(output.len(), MAX_REWARD_OUTPUT);
    let mut coupon = Coupon {
        reward: Reward {
            output: Blob(output),
            kernel: Blob(native_bytes(&kernel).unwrap()),
        },
        owner_auth: [0; 64],
    };
    let page = CouponPage {
        coupons: List(vec![coupon.clone(); MAX_COUPON_ROWS]),
    };
    // The stored object is 8,017 bytes including its 32-byte header.
    let stored_bytes = encode(&page).unwrap().len() + 32;
    let lmdb_overflow_header_bytes = 16;
    assert!(stored_bytes + lmdb_overflow_header_bytes <= 2 * 4096);

    // A non-coinbase kernel must still fit the structural coupon codec.
    coupon.reward.kernel = Blob(
        native_bytes(&TxKernel::with_features(KernelFeatures::HeightLocked {
            fee: FeeFields::new(0, 1).unwrap(),
            lock_height: 1,
        }))
        .unwrap(),
    );
    assert_eq!(encode(&coupon.reward).unwrap().len(), Reward::MAX);
    assert_eq!(encode(&coupon).unwrap().len(), Coupon::MAX);
    let page = CouponPage {
        coupons: List(vec![coupon; MAX_COUPON_ROWS]),
    };
    let bytes = encode(&page).unwrap();
    assert_eq!(bytes.len(), CouponPage::MAX);
    assert_eq!(decode::<CouponPage>(&bytes).unwrap(), page);
}

#[test]
fn inventory_pages_are_bounded_and_slots_preserve_fallback_order() {
    let inventory = Inventory {
        owner: [2; 33],
        epoch: Anchor {
            height: 7,
            hash: [3; 32],
        },
        pages: std::array::from_fn(|page| [page as u8; 32]),
    };
    let bytes = encode(&inventory).unwrap();
    assert_eq!(bytes.len(), 457);
    assert_eq!(decode::<Inventory>(&bytes).unwrap(), inventory);
    assert_eq!(
        inventory.row_slots(4).nth(1),
        Some(CouponSlot {
            page: [1; 32],
            index: 4
        })
    );
    assert_eq!(
        inventory.row_slots(8).nth(1),
        Some(CouponSlot {
            page: [1; 32],
            index: 8
        })
    );
    assert!(decode::<Inventory>(&bytes[..bytes.len() - 32]).is_err());
    assert!(decode::<Inventory>(&[bytes.as_slice(), &[0; 32]].concat()).is_err());
}
