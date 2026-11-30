use crate::Error;
use super::*;

#[test]
fn alpha_default_and_public_configuration_selection() {
    let dir = tempfile::tempdir().unwrap();
    let base = dir.path().join("data");
    let default = base.join("pool.json");
    let alpha = Pool::load(&base, None).unwrap();
    assert_eq!(alpha.id([1; 32]), Pool::alpha().id([1; 32]));
    assert!(!base.exists());
    assert!(Pool::load(&base, Some(&default)).is_err());

    fs::create_dir(&base).unwrap();
    let mut custom = alpha.clone();
    custom.name = "custom".into();
    custom.key = [42; 32];
    let bytes = serde_json::to_vec(&custom).unwrap();
    fs::write(&default, &bytes).unwrap();
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        fs::set_permissions(&default, fs::Permissions::from_mode(0o644)).unwrap();
    }
    assert_eq!(Pool::load(&base, None).unwrap().id([1; 32]), custom.id([1; 32]));

    let explicit = dir.path().join("explicit.json");
    fs::write(&explicit, serde_json::to_vec(&alpha).unwrap()).unwrap();
    assert_eq!(
        Pool::load(&base, Some(&explicit)).unwrap().id([1; 32]),
        alpha.id([1; 32])
    );
    assert!(Pool::load(&base, Some(&base.join("missing"))).is_err());
    fs::write(&default, b"invalid").unwrap();
    assert!(Pool::load(&base, None).is_err());
    assert_eq!(fs::read(&default).unwrap(), b"invalid");
}

#[test]
fn identity_uses_key_and_native_genesis_and_excludes_discovery_metadata() {
    let mut pool = Pool::alpha();
    pool.key = [1; 32];
    assert_eq!(
        crate::objects::hex(&pool.id([2; 32])),
        "c3cdb96d41163cab8a9ee523534c107bff2de53dd11bf027649865caada63e8c"
    );
    let id = pool.id([2; 32]);
    pool.name = "renamed".into();
    pool.bootstrap_peers = Some(BootstrapPeers {
        mainnet: vec![],
        testnet: vec!["9.9.9.9:13417".parse().unwrap()],
    });
    assert_eq!(pool.id([2; 32]), id);
    assert_ne!(pool.id([3; 32]), id);
    pool.key = [2; 32];
    assert_ne!(pool.id([1; 32]), id);
    assert!(pool.peers(ChainTypes::Mainnet).is_empty());
    assert!(pool
        .peers(ChainTypes::Testnet)
        .iter()
        .all(|seed| matches!(seed, Seed::Address(address) if address.port() == 13417)));
}

#[test]
fn configuration_rejects_malformed_keys_fields_and_endpoints() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("custom.json");
    let original = serde_json::to_value(Pool::alpha()).unwrap();
    for (field, value) in [
        ("key", serde_json::json!("00")),
        ("key", serde_json::json!("zz".repeat(32))),
        (
            "bootstrap_peers",
            serde_json::json!({"mainnet": ["1.2.3.4:0"], "testnet": []}),
        ),
        (
            "bootstrap_peers",
            serde_json::json!({"mainnet": [], "testnet": [], "other": []}),
        ),
        ("unknown", serde_json::json!(true)),
    ] {
        let mut value_json = original.clone();
        value_json[field] = value;
        secure_file::publish_atomic(&path, &serde_json::to_vec(&value_json).unwrap(), true)
            .unwrap();
        assert!(Pool::load(dir.path(), Some(&path)).is_err(), "{field}");
    }
    let mut value = original;
    value.as_object_mut().unwrap().remove("name");
    assert!(serde_json::from_value::<Pool>(value).is_err());
}

#[test]
fn bootstrap_overrides_replace_defaults_and_custom_pools_cannot_inherit_alpha_peers() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("pool.json");
    let mut config = serde_json::to_value(Pool::alpha()).unwrap();
    config["name"] = serde_json::json!("renamed Alpha");
    secure_file::publish_atomic(&path, &serde_json::to_vec(&config).unwrap(), false).unwrap();
    let alpha = Pool::load(dir.path(), None).unwrap();
    for network in [ChainTypes::Mainnet, ChainTypes::Testnet] {
        assert_eq!(alpha.peers(network), Pool::alpha().peers(network));
    }
    config["bootstrap_peers"] = serde_json::json!({"mainnet":["9.9.9.9:4500"],"testnet":[]});
    secure_file::publish_atomic(&path, &serde_json::to_vec(&config).unwrap(), true).unwrap();
    let overridden = Pool::load(dir.path(), None).unwrap();
    assert_eq!(overridden.id([1; 32]), alpha.id([1; 32]));
    assert_eq!(
        overridden.peers(ChainTypes::Mainnet),
        vec!["9.9.9.9:4500".parse::<Seed>().unwrap()]
    );
    assert!(overridden.peers(ChainTypes::Testnet).is_empty());
    config["key"] = serde_json::json!("42".repeat(32));
    secure_file::publish_atomic(&path, &serde_json::to_vec(&config).unwrap(), true).unwrap();
    assert_eq!(
        Pool::load(dir.path(), None)
            .unwrap()
            .peers(ChainTypes::Mainnet),
        overridden.peers(ChainTypes::Mainnet)
    );
    config.as_object_mut().unwrap().remove("bootstrap_peers");
    secure_file::publish_atomic(&path, &serde_json::to_vec(&config).unwrap(), true).unwrap();
    let isolated = Pool::load(dir.path(), None).unwrap();
    for network in [ChainTypes::Mainnet, ChainTypes::Testnet] {
        assert!(isolated.peers(network).is_empty());
    }
}

#[test]
fn bootstrap_validation_counts_distinct_normalized_endpoints() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("custom.json");
    let mut pool = Pool::alpha();
    pool.bootstrap_peers = Some(BootstrapPeers {
        mainnet: (0..=crate::network::peers::MAX_SEEDS)
            .map(|n| format!("11.0.{n}.1:3417").parse().unwrap())
            .collect(),
        testnet: vec![],
    });
    secure_file::publish_atomic(&path, &serde_json::to_vec(&pool).unwrap(), false).unwrap();
    assert!(matches!(
        Pool::load(dir.path(), Some(&path)),
        Err(Error::Capacity("peer seeds"))
    ));
    pool.bootstrap_peers.as_mut().unwrap().mainnet =
        vec!["11.0.0.1:3417".parse().unwrap(); crate::network::peers::MAX_SEEDS + 1];
    secure_file::publish_atomic(&path, &serde_json::to_vec(&pool).unwrap(), true).unwrap();
    assert!(Pool::load(dir.path(), Some(&path)).is_ok());
}
