use super::*;
use crate::wallet::payments::tests::Offline;

#[test]
fn transaction_selection_keeps_fitting_transfers_and_skips_spent_entries() {
    use crate::node::tests::{native_block, native_reward_key, prepare_template, setup};
    use grin_core::{
        core::{FeeFields, KernelFeatures},
        libtx::{build, tx_fee, ProofBuilder},
        pow,
    };
    use grin_pool::{BlockChain, PoolEntry, TxSource};
    use grin_servers::common::adapters::PoolToChainAdapter;

    let (mut node, signer, wallet, _dir) = setup();
    let funding = 93_700;
    for child in funding..funding + 5 {
        let block = native_block(&node, &node.chain.head_header().unwrap(), child);
        node.chain
            .process_block(block, grin_chain::Options::MINE)
            .unwrap();
    }
    let adapter = Arc::new(PoolToChainAdapter::new());
    adapter.set_chain(node.chain.clone());
    let mut pool = grin_pool::Pool::new(adapter, "test transactions".into());
    let head = pool.blockchain.chain_head().unwrap();
    let transactions = [0, 1].map(|index| {
        let (keys, input) = native_reward_key(funding + index);
        let (_, output) = native_reward_key(funding + 10 + index);
        let value = node.profile.subsidy();
        let fee = tx_fee(1, 1, 1) * u64::from(index + 1);
        let transaction = build::transaction(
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
        pool.add_to_pool(
            PoolEntry::new(transaction.clone(), TxSource::PushApi),
            None,
            &head,
        )
        .unwrap();
        transaction
    });

    let limit = global::max_block_weight();
    let expected = native::native_bytes(&aggregate(&transactions).unwrap()).unwrap();
    let mut selection = TransactionSelection::default();
    let shared_pool = grin_util::RwLock::new(pool);
    let selected = thread::scope(|scope| {
        let (pinned, ready) = mpsc::sync_channel(0);
        let (resume, resumed) = mpsc::sync_channel(0);
        let pool = &shared_pool;
        let selector = &mut selection;
        let node = &node;
        let prepare = scope.spawn(move || {
            global::set_local_chain_type(node.profile.network);
            let view = node.view().unwrap();
            let read = pool.read();
            pinned.send(()).unwrap();
            resumed.recv().unwrap();
            selector.select(read, &view, limit, 1, false).unwrap()
        });
        ready.recv().unwrap();
        // Hold native validation in the worker long enough to observe whether
        // transaction intake can take Grin's mempool write lock.
        let tree = node.chain.txhashset();
        let native_writer = tree.write();
        resume.send(()).unwrap();
        let unlocked = shared_pool.try_write_for(Duration::from_secs(5)).is_some();
        drop(native_writer);
        assert!(
            unlocked,
            "transaction selection held the mempool read lock during native validation"
        );
        prepare.join().unwrap()
    });
    let mut pool = shared_pool.into_inner();
    assert_eq!(native::native_bytes(&selected).unwrap(), expected);
    let repeated = selection
        .select(&pool, &node.view().unwrap(), limit, 1, false)
        .unwrap();
    assert_eq!(native::native_bytes(&repeated).unwrap(), expected);

    // Grin's equality still considers this the same output. The selector
    // must see the altered proof and keep only the unaffected transfer.
    pool.entries[0].tx.body.outputs[0].proof.proof[0] ^= 1;
    assert_eq!(pool.entries[0].tx, transactions[0]);
    let remaining = selection
        .select(&pool, &node.view().unwrap(), limit, 1, false)
        .unwrap();
    assert_eq!(remaining.kernels(), transactions[1].kernels());
    pool.entries[0].tx = transactions[0].clone();

    pool.entries[0].tx = transactions[1].clone();
    assert!(aggregate(&pool.all_transactions()).is_err());
    assert_eq!(
        selection
            .select(&pool, &node.view().unwrap(), limit, 1, false)
            .unwrap(),
        Transaction::empty()
    );
    pool.entries[0].tx = transactions[0].clone();

    let narrow = Transaction::weight_by_iok(0, 1, 1) + transactions[0].weight();
    let higher_fee = selection
        .select(&pool, &node.view().unwrap(), narrow, 1, false)
        .unwrap();
    assert_eq!(higher_fee.kernels(), transactions[1].kernels());
    let mut template = prepare_template(&mut node, &signer, &wallet, higher_fee).unwrap();
    let view = node.view().unwrap();
    let target = view.target(&view.head).unwrap().difficulty;
    pow::pow_size(
        &mut template.block.header,
        target,
        global::proofsize(),
        global::min_edge_bits(),
    )
    .unwrap();
    node.chain
        .process_block(template.block, grin_chain::Options::MINE)
        .unwrap();
    assert_eq!(pool.entries.len(), 2);

    let remaining = selection
        .select(&pool, &node.view().unwrap(), limit, 1, false)
        .unwrap();
    assert_eq!(remaining.kernels(), transactions[0].kernels());
}

#[test]
fn transaction_selection_rechecks_cached_nrd_eligibility_after_a_reorg() {
    use crate::native::{
        candidate_tests::{chain_kernel_test_block, nrd_features, transfer_with_shared_excess, NrdEnabled},
        View,
    };
    use crate::node::tests::{chain_block, test_chain};
    use grin_pool::{PoolEntry, TxSource};
    use grin_servers::common::adapters::PoolToChainAdapter;

    let _nrd = NrdEnabled::new();
    let (chain, profile, _dir) = test_chain(None);
    let funding = 93_950;
    let mut common = chain.head_header().unwrap();
    for key in funding..funding + 8 {
        common = chain_kernel_test_block(&chain, &common, key, &[]);
    }
    let old_head = chain_kernel_test_block(&chain, &common, funding + 8, &[]);
    let tx = transfer_with_shared_excess(funding, nrd_features(3));
    let adapter = Arc::new(PoolToChainAdapter::new());
    adapter.set_chain(chain.clone());
    let mut pool = grin_pool::Pool::new(adapter, "reorg NRD".into());
    pool.add_to_pool(
        PoolEntry::new(tx.clone(), TxSource::PushApi),
        None,
        &old_head,
    )
    .unwrap();
    let view_for = || View::pin(&chain, profile.clone(), crate::unix_now_i64()).unwrap();
    let mut selection = TransactionSelection::default();
    let limit = global::max_block_weight();
    let old_view = view_for();
    assert_eq!(
        selection
            .select(&pool, &old_view, limit, 1, false)
            .unwrap()
            .kernels(),
        tx.kernels()
    );
    assert_eq!(
        selection
            .select(&pool, &old_view, limit, 1, false)
            .unwrap()
            .kernels(),
        tx.kernels()
    );
    global::set_local_nrd_enabled(false);
    assert_eq!(
        selection.select(&pool, &old_view, limit, 1, false).unwrap(),
        Transaction::empty()
    );
    global::set_local_nrd_enabled(true);

    let same_excess = transfer_with_shared_excess(funding + 1, nrd_features(1));
    let competing = chain_kernel_test_block(&chain, &common, funding + 9, &[same_excess]);
    let head = chain_block(&chain, &competing, funding + 10);
    let header = head.header.clone();
    chain
        .process_block(head, grin_chain::Options::MINE)
        .unwrap();
    let view = view_for();
    assert_eq!(view.head.hash, native::hash_bytes(header.hash()));
    let lookback = [(tx.kernels()[0].excess, 3)];
    assert!(matches!(
        view.has_nrd_conflict(Some(&old_head), &lookback, None),
        Err(Error::View)
    ));
    assert!(chain.validate_inputs(&tx.inputs()).is_ok());
    assert!(!view.transaction_eligible(&tx).unwrap());
    assert_eq!(
        selection.select(&pool, &view, limit, 1, false).unwrap(),
        Transaction::empty()
    );

    chain_kernel_test_block(&chain, &header, funding + 11, &[]);
    let view = view_for();
    assert!(view.transaction_eligible(&tx).unwrap());
    assert_eq!(
        selection
            .select(&pool, &view, limit, 1, false)
            .unwrap()
            .kernels(),
        tx.kernels()
    );
    assert_eq!(pool.entries.len(), 1);
}

#[test]
fn locked_startup_seed_matrix_preserves_seed_and_rejects_existing_wallet_state() {
    global::set_local_chain_type(ChainTypes::AutomatedTesting);
    for existing_wallet in [false, true] {
        let dir = tempfile::tempdir().unwrap();
        let lock = open_node_lock(dir.path()).unwrap();
        fs2::FileExt::try_lock_exclusive(&lock).unwrap();
        if existing_wallet {
            fs::create_dir(dir.path().join("wallet")).unwrap();
            fs::write(dir.path().join("wallet/intent.json"), b"existing payment").unwrap();
            assert!(initialize_wallet(dir.path(), false, Offline, "".into()).is_err());
            assert!(!crate::wallet::exists(dir.path()).unwrap());
        } else {
            fs::write(dir.path().join("private.json"), b"unrelated configuration").unwrap();
            let wallet = initialize_wallet(dir.path(), false, Offline, "".into()).unwrap();
            let account = wallet.signer().unwrap().account();
            let path = crate::wallet::seed_path(dir.path());
            let seed = fs::read(&path).unwrap();
            #[cfg(unix)]
            {
                use std::os::unix::fs::PermissionsExt;
                assert_eq!(
                    fs::metadata(&path).unwrap().permissions().mode() & 0o777,
                    0o600
                );
            }
            drop(wallet);
            let wallet = initialize_wallet(dir.path(), true, Offline, "".into()).unwrap();
            assert_eq!(wallet.signer().unwrap().account(), account);
            assert_eq!(fs::read(&path).unwrap(), seed);
            drop(wallet);
            fs::remove_file(&path).unwrap();
            assert!(initialize_wallet(dir.path(), true, Offline, "".into()).is_err());
            assert!(!path.exists());
        }
    }
}

#[test]
fn shutdown_joins_preparation_and_reports_failure_or_discards_retryable_work() {
    fn shutdown(
        work: impl FnOnce(Arc<AtomicBool>) -> Result<Option<crate::mining::Prepared>> + Send + 'static,
    ) -> Result<()> {
        let services = service_runtime(ChainTypes::AutomatedTesting).unwrap();
        let handle = services.handle().clone();
        let wake = Arc::new(Notify::new());
        let (stop_tx, _stop_rx) = watch::channel(false);
        let mut runtime = Runtime::new(services, Arc::new(AtomicBool::new(false)), stop_tx);
        let stopped = runtime.stop.clone();
        runtime.preparation.start(&handle, &wake, move || work(stopped));
        runtime.finish()
    }

    for panic in [false, true] {
        let result = shutdown(move |stopped| {
            while !stopped.load(Ordering::Acquire) {
                thread::yield_now();
            }
            if panic {
                panic!("proof worker failed");
            }
            Err(Error::Invalid("preparation failed"))
        });
        assert!(matches!(result, Err(Error::Invalid(_))));
    }
    for error in [Error::Cancelled, Error::View, Error::EvaluationTime] {
        shutdown(move |_| Err(error)).unwrap();
    }
}

const SHIPPING_WORKER: &str = "daemon::tests::shipping_daemon_publishes_jobs_after_restart";
const SHIPPING_DATA: &str = "G2POOL_DAEMON_TEST_DATA";
const SHIPPING_LISTENERS: &str = "G2POOL_DAEMON_TEST_LISTENERS";
const SHIPPING_SEEDS: &str = "G2POOL_DAEMON_TEST_SEEDS";

struct ShippingDaemon {
    child: std::process::Child,
    log_path: PathBuf,
    stratum: SocketAddr,
}

impl ShippingDaemon {
    fn launch(
        data: &std::path::Path,
        host: std::net::Ipv4Addr,
        pool_seeds: &[Seed],
        grin_api: Option<TcpListener>,
    ) -> Self {
        use std::process::{Command, Stdio};

        let sockets = std::array::from_fn::<_, 3, _>(|_| TcpListener::bind((host, 0)).unwrap());
        let addresses = sockets
            .each_ref()
            .map(|socket| socket.local_addr().unwrap());
        let api_address = grin_api.as_ref().map(|socket| socket.local_addr().unwrap());
        let [stratum, ..] = addresses;
        let log_path = data.with_extension("log");
        let log = fs::OpenOptions::new()
            .create(true)
            .truncate(true)
            .write(true)
            .open(&log_path)
            .unwrap();
        let mut command = Command::new(std::env::current_exe().unwrap());
        command
            .args(["--exact", SHIPPING_WORKER, "--nocapture"])
            .env(SHIPPING_DATA, data)
            .env(
                SHIPPING_LISTENERS,
                serde_json::to_string(&(addresses, api_address)).unwrap(),
            )
            .env(SHIPPING_SEEDS, serde_json::to_string(pool_seeds).unwrap())
            .stdin(Stdio::piped())
            .stdout(Stdio::from(log.try_clone().unwrap()))
            .stderr(Stdio::from(log));
        drop((sockets, grin_api));
        let child = command.spawn().unwrap();
        Self {
            child,
            log_path,
            stratum,
        }
    }

    fn wait_for<T>(
        &mut self,
        description: &str,
        mut probe: impl FnMut(&Self) -> Option<T>,
    ) -> T {
        let deadline = Instant::now() + Duration::from_secs(90);
        loop {
            self.assert_running();
            if let Some(result) = probe(self) {
                return result;
            }
            assert!(Instant::now() < deadline, "{description}\n{}", self.log());
            thread::sleep(Duration::from_millis(50));
        }
    }

    fn job(&self) -> Option<serde_json::Value> {
        use std::{
            io::{BufRead, Write},
            net::TcpStream,
        };

        let mut stream = TcpStream::connect_timeout(&self.stratum, Duration::from_millis(100)).ok()?;
        stream
            .set_read_timeout(Some(Duration::from_millis(200)))
            .unwrap();
        stream
            .write_all(b"{\"id\":1,\"method\":\"getjobtemplate\"}\n")
            .ok()?;
        let mut line = Vec::new();
        if std::io::BufReader::new(stream)
            .read_until(b'\n', &mut line)
            .ok()?
            == 0
        {
            return None;
        }
        let message: serde_json::Value = serde_json::from_slice(&line).unwrap();
        assert_eq!(message["jsonrpc"], "2.0", "{message}");
        assert_eq!(message["id"], 1, "{message}");
        assert_eq!(message["method"], "getjobtemplate", "{message}");
        message["error"]
            .is_null()
            .then(|| message["result"].clone())
    }

    fn log(&self) -> String {
        fs::read_to_string(&self.log_path).unwrap()
    }

    fn assert_running(&mut self) {
        assert_eq!(self.child.try_wait().unwrap(), None, "{}", self.log());
    }

    fn stop(&mut self) {
        use std::io::Write;

        self.child.stdin.take().unwrap().write_all(b"stop").unwrap();
        let status = self.wait_for_exit();
        assert!(
            status.success(),
            "daemon shutdown: {status}\n{}",
            self.log()
        );
    }

    fn wait_for_exit(&mut self) -> std::process::ExitStatus {
        let deadline = Instant::now() + Duration::from_secs(30);
        loop {
            if let Some(status) = self.child.try_wait().unwrap() {
                return status;
            }
            assert!(
                Instant::now() < deadline,
                "daemon did not stop\n{}",
                self.log()
            );
            thread::sleep(Duration::from_millis(50));
        }
    }
}

impl Drop for ShippingDaemon {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
        if thread::panicking() {
            eprintln!("{}", self.log());
        }
    }
}

#[test]
fn shipping_daemon_publishes_jobs_after_restart() {
    if let Some(data) = std::env::var_os(SHIPPING_DATA) {
        use std::io::Read;

        let ([stratum, peer, grin], grin_api): ([SocketAddr; 3], Option<SocketAddr>) =
            serde_json::from_str(&std::env::var(SHIPPING_LISTENERS).unwrap()).unwrap();
        let config = Config {
            data: data.into(),
            network: ChainTypes::AutomatedTesting,
            wallet_passphrase_file: None,
            pool_file: None,
            pool_seeds: serde_json::from_str(&std::env::var(SHIPPING_SEEDS).unwrap()).unwrap(),
            stratum,
            pool_listeners: vec![peer],
            grin_host: grin.ip(),
            grin_port: grin.port(),
            grin_api,
            pool_api: None,
            evaluation: Limits::default(),
            storage: StorageLimits::default(),
            jobs: stratum::Retention::default(),
        };
        let stop = Arc::new(AtomicBool::new(false));
        let (stop_tx, stop_rx) = watch::channel(false);
        let (signal, signal_tx) = (stop.clone(), stop_tx.clone());
        thread::spawn(move || {
            let _ = std::io::stdin().read(&mut [0]);
            request_shutdown(&signal, &signal_tx);
        });
        let reporting = Arc::new(crate::status::reporting::Reporting::new(false).unwrap());
        run_node(&config, reporting, stop, stop_tx, stop_rx).unwrap();
        return;
    }

    let temp = tempfile::tempdir().unwrap();
    let data = temp.path().join("node");
    let seed = crate::wallet::seed_path(&data);
    let mut original_seed = None;
    for _ in 0..2 {
        let mut daemon = ShippingDaemon::launch(&data, std::net::Ipv4Addr::LOCALHOST, &[], None);
        let job = daemon.wait_for("no automatic Stratum job", ShippingDaemon::job);
        assert_eq!(job["height"], 1, "{job}");
        assert!(job["difficulty"].as_u64().unwrap() > 0);
        assert!(!job["pre_pow"].as_str().unwrap().is_empty());
        let status = crate::control::call(&data, crate::control::Command::Status).unwrap();
        let crate::control::ResponseResult::Ok { value } = status.result else {
            panic!("daemon status was unavailable: {status:?}");
        };
        let node = &value["node"];
        assert!(node["native_peer_count"].is_u64());
        assert!(node["pool_peer_count"].is_u64());
        assert!(node["verified_outbound"].is_array());
        let mining = &value["mining"];
        assert_eq!(mining["state"], "ready");
        assert_eq!(mining["height"], job["height"]);
        assert!(mining["pool_difficulty"].as_u64().unwrap() > 0);
        let stratum = &value["stratum"];
        assert!(stratum["connected_workers"].is_u64());
        assert!(stratum["connections"].is_u64());
        let workers = stratum["workers"].as_array().unwrap();
        assert_eq!(workers.len(), 1);
        assert_eq!(workers[0]["name"], "unnamed");
        assert_eq!(workers[0]["reporting_difficulty"], 1);
        if let Some(expected) = &original_seed {
            assert!(&fs::read(&seed).unwrap() == expected, "wallet seed changed");
        } else {
            original_seed = Some(fs::read(&seed).unwrap());
        }
        assert!(data.join("sharechain").is_dir());
        assert!(data.join("grin").join("chain_data").is_dir());
        assert!(data.join("grin").join(".foreign_api_secret").is_file());
        daemon.stop();
    }
}

#[test]
fn grin_api_serves_foreign_requests_and_protects_owner_requests() {
    use std::{
        io::{Read, Write},
        net::{Ipv4Addr, TcpStream},
    };

    let base = tempfile::tempdir().unwrap();
    let data = base.path().join("mainnet");
    let grin_dir = data.join("grin");
    let secret_path = grin_dir.join(".api_secret");

    let api = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).unwrap();
    let api_address = api.local_addr().unwrap();

    let post = |api_address, path, method, authorization: Option<&str>| {
        let request = format!(r#"{{"jsonrpc":"2.0","method":"{method}","params":[],"id":1}}"#);
        let authorization = authorization
            .map(|value| format!("Authorization: Basic {value}\r\n"))
            .unwrap_or_default();
        let timeout = Duration::from_secs(2);
        let mut stream = TcpStream::connect_timeout(&api_address, timeout).ok()?;
        stream.set_read_timeout(Some(timeout)).unwrap();
        stream.set_write_timeout(Some(timeout)).unwrap();
        write!(
            stream,
            "POST {path} HTTP/1.1\r\nHost: {api_address}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n{authorization}\r\n{request}",
            request.len()
        )
        .unwrap();
        let mut response = String::new();
        stream.read_to_string(&mut response).unwrap();
        let (headers, body) = response.split_once("\r\n\r\n").unwrap();
        let status = headers
            .split_whitespace()
            .nth(1)
            .unwrap()
            .parse::<u16>()
            .unwrap();
        Some((status, body.to_owned()))
    };
    let check_foreign = |daemon: &mut ShippingDaemon, address| {
        let (status, body) = daemon.wait_for("Grin HTTP API did not start", |_| {
            post(address, "/v2/foreign", "get_tip", None)
        });
        assert_eq!(status, 200, "{body}");
        let response: serde_json::Value = serde_json::from_str(&body).unwrap();
        assert_eq!(response["id"], 1);
        assert_eq!(response["result"]["Ok"]["height"], 0);
    };
    let mut daemon = ShippingDaemon::launch(&data, Ipv4Addr::LOCALHOST, &[], Some(api));
    check_foreign(&mut daemon, api_address);
    let secret = fs::read_to_string(&secret_path).unwrap();
    let chain_dir = grin_dir.join("chain_data");
    assert!(chain_dir.is_dir());
    assert!(!grin_dir.join(".foreign_api_secret").exists());
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        for (path, mode) in [(&grin_dir, 0o700), (&chain_dir, 0o700), (&secret_path, 0o600)] {
            assert_eq!(
                fs::metadata(path).unwrap().permissions().mode() & 0o777,
                mode
            );
        }
    }
    assert_eq!(
        post(api_address, "/v2/owner", "get_status", None)
            .unwrap()
            .0,
        401
    );

    let auth = grin_util::to_base64(&format!("grin:{}", secret.strip_suffix('\n').unwrap()));
    let check_owner = |address| {
        let (status, body) = post(address, "/v2/owner", "get_status", Some(&auth)).unwrap();
        assert_eq!(status, 200, "{body}");
        let response: serde_json::Value = serde_json::from_str(&body).unwrap();
        assert_eq!(response["result"]["Ok"]["tip"]["height"], 0);
    };
    check_owner(api_address);
    daemon.stop();

    assert_eq!(
        ensure_owner_api_secret(&secret_path).unwrap(),
        secret.strip_suffix('\n').unwrap()
    );
    assert_eq!(fs::read_to_string(&secret_path).unwrap(), secret);
}

#[test]
fn binding_reselection_skips_low_kernels_and_their_dependents() {
    use crate::{
        node::tests::{chain_block, native_reward_key, test_chain},
        wallet,
    };
    use grin_core::{
        core::{FeeFields, KernelFeatures},
        libtx::{build, tx_fee, ProofBuilder},
    };
    use grin_keychain::BlindingFactor;
    use grin_pool::{PoolEntry, TxSource};
    use grin_servers::common::adapters::PoolToChainAdapter;
    use grin_util::secp::key::ONE_KEY;

    let (chain, profile, _dir) = test_chain(None);
    let funding = 94_700;
    for key in funding..funding + 7 {
        let block = chain_block(&chain, &chain.head_header().unwrap(), key);
        chain
            .process_block(block, grin_chain::Options::NONE)
            .unwrap();
    }
    let value = profile.subsidy();
    let fee = tx_fee(1, 1, 1);
    let features = KernelFeatures::Plain {
        fee: FeeFields::new(0, fee).unwrap(),
    };
    let transfer = |input, output, coinbase, low| {
        let (keys, input) = native_reward_key(input);
        let (_, output) = native_reward_key(output);
        let kernel = loop {
            let kernel = wallet::kernel(ONE_KEY, features).unwrap();
            if native::kernel_passes_floor(&kernel) != low {
                break kernel;
            }
        };
        let (input, value) = if coinbase {
            (build::coinbase_input(value, input), value)
        } else {
            (build::input(value - fee, input), value - fee)
        };
        let builder = ProofBuilder::new(&keys);
        let parts = [input, build::output(value - fee, output)];
        build::transaction_with_kernel(
            &parts,
            kernel,
            BlindingFactor::from_secret_key(ONE_KEY),
            &keys,
            &builder,
        )
        .unwrap()
    };
    let parent = transfer(funding, funding + 10, true, true);
    let child = transfer(funding + 10, funding + 11, false, false);
    let independent = transfer(funding + 1, funding + 12, true, false);
    let second = transfer(funding + 2, funding + 13, true, false);
    let adapter = Arc::new(PoolToChainAdapter::new());
    adapter.set_chain(chain.clone());
    let mut pool = grin_pool::Pool::new(adapter, "binding reselection".into());
    let head = chain.head_header().unwrap();
    for tx in [parent, child, independent.clone()] {
        pool.add_to_pool(PoolEntry::new(tx, TxSource::PushApi), None, &head)
            .unwrap();
    }
    let view = crate::native::View::pin(&chain, profile.clone(), crate::unix_now_i64()).unwrap();
    let limit = global::max_block_weight()
        - crate::codec::BINDING_KERNEL_COUNT * grin_core::consensus::KERNEL_WEIGHT;
    let mut selector = TransactionSelection::default();
    assert_eq!(
        selector
            .select(&pool, &view, limit, 1, false)
            .unwrap()
            .kernels()
            .len(),
        3
    );
    assert_eq!(
        selector.select(&pool, &view, limit, 1, true).unwrap(),
        independent
    );
    assert_eq!(
        selector.select(&pool, &view, limit, 1, false).unwrap(),
        independent
    );

    // Fallback persists across mempool changes on the same native anchor.
    pool.add_to_pool(
        PoolEntry::new(second.clone(), TxSource::PushApi),
        None,
        &head,
    )
    .unwrap();
    let both = aggregate(&[independent, second]).unwrap();
    assert_eq!(
        selector.select(&pool, &view, limit, 1, false).unwrap(),
        both
    );
    // Ordered selection also skips low kernels and their children without cloning.
    assert_eq!(
        TransactionSelection::select_ordered(&pool, &view, limit, 1, true).unwrap(),
        both
    );

    // The next native block clears the anchor-scoped fallback.
    let next = chain_block(&chain, &head, funding + 20);
    chain
        .process_block(next, grin_chain::Options::NONE)
        .unwrap();
    let next_view = crate::native::View::pin(&chain, profile.clone(), crate::unix_now_i64()).unwrap();
    assert_eq!(
        selector
            .select(&pool, &next_view, limit, 1, false)
            .unwrap()
            .kernels()
            .len(),
        4
    );
}

#[test]
fn mining_omits_immature_and_height_locked_transfers_after_a_shorter_reorg() {
    use crate::node::tests::{
        native_block_after, native_reward_key, prepare_template, setup_with_difficulty,
    };
    use grin_core::{
        core::{FeeFields, KernelFeatures},
        libtx::{build, tx_fee, ProofBuilder},
    };
    use grin_pool::{PoolEntry, TxSource};
    use grin_servers::common::adapters::PoolToChainAdapter;

    let (mut node, signer, wallet, _dir) = setup_with_difficulty(Some(128));
    let genesis = node.chain.head_header().unwrap();
    let funding = 93_900;
    let extend = |mut parent: grin_core::core::BlockHeader, children, seconds| {
        for child in children {
            let block = native_block_after(&node, &parent, child, seconds);
            parent = block.header.clone();
            node.chain
                .process_block(block, grin_chain::Options::MINE)
                .unwrap();
        }
        parent
    };
    let tall = extend(genesis.clone(), funding..funding + 4, 600);
    let adapter = Arc::new(PoolToChainAdapter::new());
    adapter.set_chain(node.chain.clone());
    let mut pool = grin_pool::Pool::new(adapter, "reorg transactions".into());
    let fee = tx_fee(1, 1, 1);
    let fields = FeeFields::new(0, fee).unwrap();
    let value = node.profile.subsidy();
    let transactions = [
        KernelFeatures::HeightLocked {
            fee: fields,
            lock_height: 5,
        },
        KernelFeatures::Plain { fee: fields },
    ]
    .into_iter()
    .enumerate()
    .map(|(index, features)| {
        let child = funding + index as u32;
        let (keys, input) = native_reward_key(child);
        let (_, output) = native_reward_key(child + 100);
        let tx = build::transaction(
            features,
            &[
                build::coinbase_input(value, input),
                build::output(value - fee, output),
            ],
            &keys,
            &ProofBuilder::new(&keys),
        )
        .unwrap();
        assert!(node.view().unwrap().transaction_eligible(&tx).unwrap());
        pool.add_to_pool(PoolEntry::new(tx.clone(), TxSource::PushApi), None, &tall)
            .unwrap();
        tx
    })
    .collect::<Vec<_>>();

    let limit = global::max_block_weight();
    let mut selection = TransactionSelection::default();
    assert_eq!(
        selection
            .select(&pool, &node.view().unwrap(), limit, 1, false)
            .unwrap()
            .kernels()
            .len(),
        2
    );

    let shorter = extend(genesis, funding..funding + 3, 1);
    assert_eq!(shorter.height, tall.height - 1);
    assert!(shorter.total_difficulty() > tall.total_difficulty());
    assert_eq!(node.chain.head_header().unwrap().hash(), shorter.hash());
    assert!(node
        .chain
        .verify_coinbase_maturity(&transactions[0].inputs())
        .is_ok());
    assert!(node.chain.verify_tx_lock_height(&transactions[0]).is_err());
    assert!(node.chain.verify_tx_lock_height(&transactions[1]).is_ok());
    assert!(node
        .chain
        .verify_coinbase_maturity(&transactions[1].inputs())
        .is_err());
    assert_eq!(pool.prepare_mineable_transactions(limit).unwrap().len(), 2);

    let tx = selection
        .select(&pool, &node.view().unwrap(), limit, 1, false)
        .unwrap();
    assert_eq!(tx, Transaction::empty());
    let template = prepare_template(&mut node, &signer, &wallet, tx).unwrap();
    assert_eq!(template.block.header.prev_hash, shorter.hash());
    assert_eq!(pool.entries.len(), 2);
}

#[test]
fn transaction_selection_uses_the_body_maturity_cutoff_during_a_header_fork() {
    use crate::node::tests::{native_block, native_reward_key, setup};
    use grin_core::{
        core::{FeeFields, KernelFeatures, TransactionBody},
        libtx::{build, tx_fee, ProofBuilder},
        pow,
    };
    use grin_pool::{PoolEntry, TxSource};
    use grin_servers::common::adapters::PoolToChainAdapter;

    let (node, signer, wallet, _dir) = setup();
    let genesis = node.chain.head_header().unwrap();
    let funding = 94_000;
    let (keys, first) = native_reward_key(funding);
    let (_, second) = native_reward_key(funding + 1);
    let owner = crate::wallet::Signer::from_keychain(keys.clone()).unwrap();
    let value = node.profile.subsidy() / 2;
    let left = owner.reward(value, first.clone()).unwrap();
    let right = owner.reward(value, second.clone()).unwrap();
    let mut split = native_block(&node, &genesis, funding + 2);
    split.body = TransactionBody::default()
        .with_output(left.output)
        .with_output(right.output)
        .with_kernel(left.kernel)
        .with_kernel(right.kernel);
    let input = if split.outputs()[1] == left.output {
        first
    } else {
        second
    };
    node.chain.set_txhashset_roots(&mut split).unwrap();
    let view = node.view().unwrap();
    let target = view.target(&view.head).unwrap().difficulty;
    pow::pow_size(
        &mut split.header,
        target,
        global::proofsize(),
        global::min_edge_bits(),
    )
    .unwrap();
    node.chain
        .process_block(split, grin_chain::Options::MINE)
        .unwrap();
    for child in funding + 3..funding + 5 {
        let block = native_block(&node, &node.chain.head_header().unwrap(), child);
        node.chain
            .process_block(block, grin_chain::Options::MINE)
            .unwrap();
    }
    let body_head = node.chain.head_header().unwrap();
    let (_, output) = native_reward_key(funding + 100);
    let fee = tx_fee(1, 1, 1);
    let tx = build::transaction(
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
    let adapter = Arc::new(PoolToChainAdapter::new());
    adapter.set_chain(node.chain.clone());
    let mut pool = grin_pool::Pool::new(adapter, "header fork transactions".into());
    assert!(node.chain.verify_coinbase_maturity(&tx.inputs()).is_ok());
    pool.add_to_pool(
        PoolEntry::new(tx.clone(), TxSource::PushApi),
        None,
        &body_head,
    )
    .unwrap();

    let mut side = genesis;
    for child in funding + 5..funding + 8 {
        let block = native_block(&node, &side, child);
        side = block.header.clone();
        node.chain
            .process_block(block, grin_chain::Options::MINE)
            .unwrap();
    }
    let announced = native_block(&node, &side, funding + 8);
    node.chain
        .process_block_header(&announced.header, grin_chain::Options::MINE)
        .unwrap();
    assert_eq!(node.chain.header_head().unwrap().hash(), announced.hash());
    assert_eq!(node.chain.head_header().unwrap().hash(), body_head.hash());
    assert!(matches!(
        node.chain.verify_coinbase_maturity(&tx.inputs()),
        Err(grin_chain::Error::ImmatureCoinbase)
    ));

    let node = Arc::new(Mutex::new(node));
    let mut selection = TransactionSelection::default();
    let prepared = Template::prepare_unpublished(
        &node,
        &signer,
        &wallet,
        None,
        |view, limit, reward_count, floor| {
            selection.select(&pool, view, limit, reward_count, floor)
        },
    )
    .unwrap()
    .unwrap();
    let template = prepared.finish(&mut node.lock().unwrap()).unwrap();
    assert_eq!(template.block.header.prev_hash, body_head.hash());
    assert!(template.block.kernels().contains(&tx.kernels()[0]));
}
