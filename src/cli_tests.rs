use super::*;
#[test]
fn global_options_work_on_either_side_of_subcommands() {
    let options = [
        "--network",
        "testnet",
        "--data-dir",
        "wallet-backup",
        "--wallet-passphrase-file",
        "wallet.pass",
    ];
    for subcommand in [
        &["status"][..],
        &["wallet", "withdraw"],
        &["wallet", "mnemonic"],
        &["wallet", "restore"],
    ] {
        for index in 0..=subcommand.len() {
            let args = std::iter::once("g2pool")
                .chain(subcommand[..index].iter().copied())
                .chain(options)
                .chain(subcommand[index..].iter().copied());
            let matches = command().try_get_matches_from(args).unwrap();
            validate_daemon_options(&matches).unwrap();
            assert_eq!(matches.subcommand_name(), Some(subcommand[0]));
            if let ["wallet", action] = subcommand {
                assert_eq!(
                    matches
                        .subcommand_matches("wallet")
                        .unwrap()
                        .subcommand_name(),
                    Some(*action)
                );
            }
            assert_eq!(
                data_dir(&matches),
                PathBuf::from("wallet-backup").join("testnet")
            );
            assert_eq!(
                wallet_passphrase_file(&matches),
                Some(Path::new("wallet.pass"))
            );
        }
    }
}

#[test]
fn daemon_only_options_are_rejected_with_every_subcommand() {
    let address = "127.0.0.1:3417";
    for option in [
        &["--stratum-listen", address][..],
        &["--pool-listen", address],
        &["--pool-api-listen", address],
        &["--pool-seed", address],
        &["--pool-database-gib", "2"],
        &["--grin-listen", address],
        &["--grin-api-listen", address],
        &["--pool-file", "pool.json"],
        &["--no-tui"],
    ] {
        for subcommand in [
            &["status"][..],
            &["wallet", "withdraw"],
            &["wallet", "mnemonic"],
            &["wallet", "restore"],
        ] {
            let matches = command()
                .try_get_matches_from(
                    std::iter::once("g2pool")
                        .chain(option.iter().copied())
                        .chain(subcommand.iter().copied()),
                )
                .unwrap();
            assert!(validate_daemon_options(&matches).is_err());
            let args = std::iter::once("g2pool")
                .chain(subcommand.iter().copied())
                .chain(option.iter().copied());
            assert!(command().try_get_matches_from(args).is_err());
        }
    }
}

#[test]
fn grin_api_listener_reaches_daemon_config_and_requires_a_distinct_nonzero_port() {
    let parse = |args: &[&str]| config(&command().try_get_matches_from(args).unwrap());
    assert!(parse(&["g2pool"]).unwrap().grin_api.is_none());
    let address = "127.0.0.1:3513";
    let config = parse(&["g2pool", "--grin-api-listen", address]).unwrap();
    assert_eq!(config.grin_api, Some(address.parse().unwrap()));

    for listener in ["--grin-listen", "--pool-listen", "--stratum-listen"] {
        let args = [
            "g2pool",
            "--grin-api-listen",
            address,
            listener,
            "0.0.0.0:3513",
        ];
        assert!(
            matches!(parse(&args), Err(crate::Error::Invalid(_))),
            "{listener}"
        );
    }
    assert!(matches!(
        parse(&["g2pool", "--grin-api-listen", "127.0.0.1:0"]),
        Err(crate::Error::Invalid(_))
    ));
}

#[test]
fn pool_api_listener_reaches_daemon_config_and_requires_a_distinct_nonzero_port() {
    let parse = |args: &[&str]| config(&command().try_get_matches_from(args).unwrap());
    assert!(parse(&["g2pool"]).unwrap().pool_api.is_none());
    let address = "127.0.0.1:3419";
    let config = parse(&["g2pool", "--pool-api-listen", address]).unwrap();
    assert_eq!(config.pool_api, Some(address.parse().unwrap()));

    for listener in [
        "--grin-listen",
        "--pool-listen",
        "--stratum-listen",
        "--grin-api-listen",
    ] {
        let args = [
            "g2pool",
            "--pool-api-listen",
            address,
            listener,
            "0.0.0.0:3419",
        ];
        assert!(
            matches!(parse(&args), Err(crate::Error::Invalid(_))),
            "{listener}"
        );
    }
    assert!(matches!(
        parse(&["g2pool", "--pool-api-listen", "127.0.0.1:0"]),
        Err(crate::Error::Invalid(_))
    ));
}

#[test]
fn wallet_passphrase_file_requires_a_path_and_reaches_daemon_config() {
    assert!(command()
        .try_get_matches_from(["g2pool", "--wallet-passphrase-file"])
        .is_err());
    let default = command().try_get_matches_from(["g2pool"]).unwrap();
    assert!(config(&default).unwrap().wallet_passphrase_file.is_none());

    let dir = tempfile::tempdir().unwrap();
    let missing = dir.path().join("missing.pass");
    let matches = command()
        .try_get_matches_from([
            "g2pool",
            "--wallet-passphrase-file",
            missing.to_str().unwrap(),
        ])
        .unwrap();
    assert_eq!(
        config(&matches).unwrap().wallet_passphrase_file,
        Some(missing)
    );
    assert!(wallet::payments::load_passphrase(wallet_passphrase_file(&matches)).is_err());
}

#[test]
fn wallet_passphrase_file_preserves_spaces_and_requires_private_permissions() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("wallet.pass");
    crate::secure_file::publish_atomic(&path, b"  spaced passphrase  \r\n", false).unwrap();
    let matches = command()
        .try_get_matches_from([
            "g2pool",
            "wallet",
            "mnemonic",
            "--wallet-passphrase-file",
            path.to_str().unwrap(),
        ])
        .unwrap();
    let read = || wallet::payments::load_passphrase(wallet_passphrase_file(&matches));
    assert_eq!(&*read().unwrap(), "  spaced passphrase  ");

    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;

        std::fs::set_permissions(path, std::fs::Permissions::from_mode(0o644)).unwrap();
        assert!(matches!(
            read(),
            Err(crate::Error::Invalid("private file permissions"))
        ));
    }
}

#[test]
fn wallet_restore_reads_a_terminal_line_or_piped_phrase_with_a_byte_limit() {
    let input = b"first line\r\nsecond line\n";
    assert_eq!(
        &*read_mnemonic(input.as_slice(), true).unwrap(),
        "first line\r\n"
    );
    assert_eq!(
        &*read_mnemonic(input.as_slice(), false).unwrap(),
        "first line\r\nsecond line\n"
    );
    let oversized = vec![b'a'; MAX_MNEMONIC_INPUT_BYTES as usize + 1];
    for terminal in [false, true] {
        assert!(read_mnemonic(oversized.as_slice(), terminal).is_err());
    }
}

#[test]
fn explicit_pool_path_is_a_startup_input() {
    let dir = tempfile::tempdir().unwrap();
    let matches = command()
        .try_get_matches_from([
            "g2pool",
            "--data-dir",
            dir.path().to_str().unwrap(),
            "--pool-file",
            "private.json",
        ])
        .unwrap();
    let config = config(&matches).unwrap();
    assert_eq!(
        config.pool_file.as_deref(),
        Some(std::path::Path::new("private.json"))
    );
    assert!(!dir.path().join("pool.json").exists());
}

#[test]
fn pool_seed_adds_distinct_routes_to_the_selected_network() {
    use crate::pool::{BootstrapPeers, Pool};

    let parse = |args: &[&str]| {
        config(&command().try_get_matches_from(args).unwrap()).unwrap()
    };
    let seed: Seed = "127.0.0.1:13417".parse().unwrap();
    let config = parse(&[
        "g2pool",
        "--network",
        "testnet",
        "--pool-seed",
        "[::ffff:127.0.0.1]:13417",
        "--pool-seed",
        "127.0.0.2:13417",
        "--pool-seed",
        "SEED.Example.org.:13417",
    ]);
    let mut pool = Pool::alpha();
    pool.bootstrap_peers = Some(BootstrapPeers {
        mainnet: vec!["127.0.0.3:3417".parse().unwrap()],
        testnet: vec![seed.clone(), "seed.example.org:13417".parse().unwrap()],
    });
    assert_eq!(
        config.bootstrap_peers(&pool).unwrap(),
        vec![
            seed,
            "127.0.0.2:13417".parse().unwrap(),
            "seed.example.org:13417".parse().unwrap(),
        ]
    );
    for bad in ["127.0.0.1:0", "invalid..example.org:3417", "host.example.org:0"] {
        assert!(command().try_get_matches_from(["g2pool", "--pool-seed", bad]).is_err());
    }
}

#[test]
fn pool_listeners_share_one_port() {
    let parse = |addresses: [&str; 2]| {
        config(
            &command()
                .try_get_matches_from([
                    "g2pool",
                    "--pool-listen",
                    addresses[0],
                    "--pool-listen",
                    addresses[1],
                ])
                .unwrap(),
        )
    };
    let config = parse(["0.0.0.0:13417", "[::]:13417"]).unwrap();
    assert_eq!(
        config.pool_listeners,
        [
            "0.0.0.0:13417".parse::<SocketAddr>().unwrap(),
            "[::]:13417".parse().unwrap()
        ]
    );
    assert!(matches!(
        parse(["0.0.0.0:13417", "[::]:13419"]),
        Err(crate::Error::Invalid(
            "pool listeners must use the same port"
        ))
    ));
}

#[test]
fn pool_database_budget_can_be_changed_on_restart() {
    use crate::storage::{StorageLimits, Store};

    let dir = tempfile::tempdir().unwrap();
    let default = config(&command().try_get_matches_from(["g2pool"]).unwrap()).unwrap();
    assert_eq!(default.storage.bytes, StorageLimits::default().bytes);
    assert!(command()
        .try_get_matches_from(["g2pool", "--pool-database-gib", "0"])
        .is_err());
    let matches = command()
        .try_get_matches_from(["g2pool", "--pool-database-gib", "12"])
        .unwrap();
    let expanded = config(&matches).unwrap().storage;
    assert!(expanded.bytes > default.storage.bytes);
    assert_eq!(expanded.bytes, 12 << 30);
    assert_eq!(expanded.objects, default.storage.objects);
    assert_eq!(expanded.heads, default.storage.heads);

    let path = dir.path().join("pool");
    let mut store = Store::open(&path, [1; 32], default.storage).unwrap();
    store.bind_wallet([2; 33]).unwrap();
    drop(store);
    let store = Store::open(&path, [1; 32], expanded.clone()).unwrap();
    assert_eq!(store.database().byte_limit(), expanded.bytes);
    assert_eq!(store.wallet_account().unwrap(), Some([2; 33]));
}

