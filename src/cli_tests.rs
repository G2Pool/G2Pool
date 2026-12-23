use super::*;
#[test]
fn global_options_work_on_either_side_of_subcommands() {
    let version = command()
        .try_get_matches_from(["g2pool", "--version"])
        .unwrap_err();
    assert_eq!(version.kind(), clap::error::ErrorKind::DisplayVersion);
    assert_eq!(
        version.to_string().trim(),
        format!("g2pool {}", crate::VERSION)
    );

    let options = [
        "--network",
        "testnet",
        "--data-dir",
        "wallet-backup",
        "--wallet-passphrase-file",
        "wallet.pass",
    ];
    let subcommand = ["wallet", "mnemonic"];
    for index in 0..=subcommand.len() {
        let args = std::iter::once("g2pool")
            .chain(subcommand[..index].iter().copied())
            .chain(options)
            .chain(subcommand[index..].iter().copied());
        let matches = command().try_get_matches_from(args).unwrap();
        validate_daemon_options(&matches).unwrap();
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

#[test]
fn daemon_only_options_are_rejected_with_subcommands() {
    let address = "127.0.0.1:3417";
    for option in [
        &["--stratum-listen", address][..],
        &["--pool-listen", address],
        &["--pool-max-inbound", "256"],
        &["--pool-api-listen", address],
        &["--pool-seed", address],
        &["--pool-database-gib", "2"],
        &["--grin-listen", address],
        &["--grin-api-listen", address],
        &["--pool-file", "pool.json"],
        &["--no-tui"],
    ] {
        let matches = command()
            .try_get_matches_from(
                std::iter::once("g2pool")
                    .chain(option.iter().copied())
                    .chain(["status"]),
            )
            .unwrap();
        assert!(validate_daemon_options(&matches).is_err());
    }
    for subcommand in ["withdraw", "mnemonic", "restore"] {
        let matches = command()
            .try_get_matches_from(["g2pool", "--no-tui", "wallet", subcommand])
            .unwrap();
        assert!(validate_daemon_options(&matches).is_err());
    }
    for args in [
        &["g2pool", "--wallet-passphrase-file", "wallet.pass", "status"][..],
        &[
            "g2pool",
            "--wallet-passphrase-file",
            "wallet.pass",
            "wallet",
            "withdraw",
        ],
    ] {
        let matches = command().try_get_matches_from(args).unwrap();
        assert!(validate_daemon_options(&matches).is_err());
    }
}

#[test]
fn api_listeners_reach_daemon_config_and_require_distinct_nonzero_ports() {
    let parse = |args: &[&str]| config(&command().try_get_matches_from(args).unwrap());
    let default = parse(&["g2pool"]).unwrap();
    assert!(default.grin_api.is_none());
    assert!(default.pool_api.is_none());
    for (option, getter, port, others) in [
        (
            "--grin-api-listen",
            0usize,
            3513usize,
            &["--grin-listen", "--pool-listen", "--stratum-listen"][..],
        ),
        (
            "--pool-api-listen",
            1usize,
            3419usize,
            &[
                "--grin-listen",
                "--pool-listen",
                "--stratum-listen",
                "--grin-api-listen",
            ][..],
        ),
    ] {
        let address = format!("127.0.0.1:{port}");
        let parsed = parse(&["g2pool", option, &address]).unwrap();
        let actual = if getter == 0 {
            parsed.grin_api
        } else {
            parsed.pool_api
        };
        assert_eq!(actual, Some(address.parse().unwrap()));
        let port_arg = format!("0.0.0.0:{port}");
        for listener in others {
            let args = ["g2pool", option, &address, listener, &port_arg];
            assert!(
                matches!(parse(&args), Err(crate::Error::Invalid(_))),
                "{option} vs {listener}"
            );
        }
        assert!(matches!(
            parse(&["g2pool", option, "127.0.0.1:0"]),
            Err(crate::Error::Invalid(_))
        ));
    }
}

#[test]
fn wallet_passphrase_file_reaches_config_and_preserves_private_content() {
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
    crate::secure_file::publish_atomic(&path, b"\r\n", true).unwrap();
    assert!(matches!(read(), Err(crate::Error::Invalid(_))));
    crate::secure_file::publish_atomic(&path, b"passphrase", true).unwrap();

    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        std::fs::set_permissions(path, std::fs::Permissions::from_mode(0o644)).unwrap();
        assert!(matches!(read(), Err(crate::Error::Invalid(_))));
    }
}
