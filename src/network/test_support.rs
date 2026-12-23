use super::*;
use std::{
    io,
    net::{IpAddr, Ipv4Addr},
    sync::atomic::Ordering,
    thread,
};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::{TcpListener, TcpStream},
    runtime::{Handle, Runtime},
    sync::watch,
    task::JoinHandle,
    time::timeout,
};

pub(super) async fn loopback_pair() -> (TcpStream, TcpStream) {
    let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
    let local = listener.local_addr().unwrap();
    let (client, server_side) = tokio::join!(TcpStream::connect(local), listener.accept());
    (client.unwrap(), server_side.unwrap().0)
}

pub(super) async fn handshake(socket: &mut TcpStream, pool: &Id) {
    socket
        .write_all(&transport::greeting(pool, rand::random()))
        .await
        .unwrap();
    let mut reply = [0; 52];
    socket.read_exact(&mut reply).await.unwrap();
    assert_eq!(&reply[..36], &transport::greeting(pool, [0; 16])[..36]);
}

pub(super) async fn read_frame(read: &mut (impl tokio::io::AsyncRead + Unpin)) -> (u8, Message) {
    let len = read.read_u32().await.unwrap() as usize;
    let lane = read.read_u8().await.unwrap();
    let mut body = vec![0; len];
    read.read_exact(&mut body).await.unwrap();
    (lane, Message::decode(&body).unwrap())
}

pub(super) async fn expect_heads(socket: &mut TcpStream) {
    loop {
        let (lane, message) = read_frame(socket).await;
        if lane == transport::REQ {
            assert!(matches!(message, Message::Heads));
            return;
        }
        assert_eq!(lane, transport::ONE_WAY);
    }
}

pub(super) async fn closed(socket: &mut TcpStream) {
    let mut buffer = [0; 1024];
    timeout(Duration::from_secs(8), async {
        loop {
            match socket.read(&mut buffer).await {
                Ok(0) => return,
                Err(error) if error.kind() == io::ErrorKind::ConnectionReset => return,
                result => {
                    result.unwrap();
                }
            }
        }
    })
    .await
    .expect("socket remained open");
}

pub(super) struct TestNetwork {
    pub(super) runtime: Handle,
    owner: Option<Runtime>,
    stop: Arc<AtomicBool>,
    shutdown: watch::Sender<bool>,
    workers: Vec<JoinHandle<Result<()>>>,
}

impl TestNetwork {
    pub(super) fn new() -> Self {
        let (shutdown, _) = watch::channel(false);
        let runtime = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .max_blocking_threads(16)
            .on_thread_start(|| {
                grin_core::global::set_local_chain_type(
                    grin_core::global::ChainTypes::AutomatedTesting,
                );
            })
            .enable_all()
            .build()
            .unwrap();
        Self {
            runtime: runtime.handle().clone(),
            owner: Some(runtime),
            stop: Arc::default(),
            shutdown,
            workers: Vec::new(),
        }
    }

    pub(super) fn start(&mut self, node: Arc<Mutex<Node>>, ip: impl Into<IpAddr>) -> SocketAddr {
        let listener = supervisor::bind(SocketAddr::new(ip.into(), 0)).unwrap();
        let address = listener.local_addr().unwrap();
        self.workers.extend(
            supervisor::start_bound_on(
                &self.runtime,
                vec![listener],
                node,
                self.stop.clone(),
                self.shutdown.subscribe(),
                INBOUND_PEERS,
            )
            .unwrap(),
        );
        address
    }

    pub(super) fn shutdown(&mut self) {
        self.stop.store(true, Ordering::Release);
        self.shutdown.send_replace(true);
        if let Some(runtime) = self.owner.take() {
            let workers = std::mem::take(&mut self.workers);
            // Also usable by async transport tests, which cannot drop a runtime
            // or block on it from within their Tokio runtime.
            thread::spawn(move || {
                runtime.block_on(async {
                    tokio::time::timeout(Duration::from_secs(5), async {
                        for worker in workers {
                            worker.await.unwrap().unwrap();
                        }
                    })
                    .await
                    .expect("peer task shutdown timed out");
                });
            })
            .join()
            .unwrap();
        }
    }
}

impl Drop for TestNetwork {
    fn drop(&mut self) {
        self.shutdown();
    }
}
