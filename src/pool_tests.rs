use super::*;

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
    assert_eq!(overridden.key(), alpha.key());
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
