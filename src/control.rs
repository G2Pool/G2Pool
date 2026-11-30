use crate::Result;
use serde::{Deserialize, Serialize};
#[cfg(test)]
use std::sync::atomic::AtomicBool;
use std::{
    fs,
    io::{self, BufRead, BufReader, Write},
    net::{TcpListener, TcpStream},
    path::{Path, PathBuf},
    sync::Arc,
    time::{Duration, Instant},
};
use tokio::{
    io::{AsyncBufReadExt, AsyncRead, AsyncReadExt, AsyncWriteExt},
    sync::{watch, Semaphore},
    task::JoinSet,
    time::timeout,
};

pub const SOCKET_FILE: &str = "g2pool.control";
const MAX_FRAME: usize = 6 * crate::wallet::payments::MAX_SLATEPACK_BYTES + 1024;
const MAX_CONNECTIONS: usize = 64;
#[derive(Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Request {
    pub token: String,
    pub command: Command,
}
#[derive(Debug, Serialize, Deserialize)]
#[serde(tag = "command", rename_all = "snake_case", deny_unknown_fields)]
pub enum Command {
    Status,
    Withdraw { amount: Option<u64> },
    WithdrawalReply { slatepack: String },
    CancelWithdrawal,
}
#[derive(Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Response {
    pub result: ResponseResult,
}
#[derive(Debug, Serialize, Deserialize)]
#[serde(tag = "status", rename_all = "snake_case", deny_unknown_fields)]
pub enum ResponseResult {
    Ok { value: serde_json::Value },
    Err { code: String, message: String },
}
#[derive(Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Endpoint {
    address: String,
    token: String,
}
pub fn socket_path(data: &Path) -> PathBuf {
    data.join(SOCKET_FILE)
}
pub struct Listener {
    listener: TcpListener,
    endpoint: PublishedEndpoint,
    token: String,
}
impl Listener {
    pub fn bind(data: &Path) -> Result<Self> {
        let path = socket_path(data);
        let listener = TcpListener::bind((std::net::Ipv4Addr::LOCALHOST, 0))?;
        listener.set_nonblocking(true)?;
        let token = crate::objects::hex(&rand::random::<[u8; 32]>());
        let endpoint = Endpoint {
            address: listener.local_addr()?.to_string(),
            token: token.clone(),
        };
        let bytes = serde_json::to_vec(&endpoint)?;
        crate::secure_file::publish_atomic(&path, &bytes, true)?;
        Ok(Self {
            listener,
            endpoint: PublishedEndpoint(path),
            token,
        })
    }
}

struct PublishedEndpoint(PathBuf);
impl Drop for PublishedEndpoint {
    fn drop(&mut self) {
        let _ = fs::remove_file(&self.0);
    }
}

fn read_frame(reader: &mut impl BufRead, deadline: Option<Instant>) -> Result<Vec<u8>> {
    let mut line = Vec::new();
    loop {
        let buffer = reader.fill_buf()?;
        if deadline.is_some_and(|deadline| Instant::now() >= deadline) {
            return Err(std::io::Error::from(std::io::ErrorKind::TimedOut).into());
        }
        if buffer.is_empty() {
            break;
        }
        let newline = buffer.iter().position(|byte| *byte == b'\n');
        let count = newline.unwrap_or(buffer.len());
        if line.len().saturating_add(count) > MAX_FRAME {
            return Err(crate::Error::Invalid("control frame"));
        }
        line.extend_from_slice(&buffer[..count]);
        reader.consume(count + usize::from(newline.is_some()));
        if newline.is_some() {
            break;
        }
    }
    Ok(line)
}
fn token_matches(expected: &[u8], received: &[u8]) -> bool {
    if expected.len() != received.len() {
        return false;
    }
    let difference = expected
        .iter()
        .zip(received)
        .fold(0, |difference, (&a, &b)| {
            difference | std::hint::black_box(a ^ b)
        });
    std::hint::black_box(difference) == 0
}

async fn read_request(stream: &mut (impl AsyncRead + Unpin)) -> Result<Request> {
    let mut reader = tokio::io::BufReader::new(stream.take(MAX_FRAME as u64 + 1));
    let mut line = Vec::new();
    timeout(Duration::from_secs(5), reader.read_until(b'\n', &mut line))
        .await
        .map_err(|_| io::Error::from(io::ErrorKind::TimedOut))??;
    if line.last() == Some(&b'\n') {
        line.pop();
    }
    if line.len() > MAX_FRAME {
        return Err(crate::Error::Invalid("control frame"));
    }
    Ok(serde_json::from_slice(&line)?)
}

async fn serve_connection(
    mut stream: tokio::net::TcpStream,
    token: &str,
    handler: Arc<impl Fn(Request) -> Response + Send + Sync + 'static>,
) -> Result<()> {
    let request = read_request(&mut stream).await?;
    let response = if token_matches(token.as_bytes(), request.token.as_bytes()) {
        tokio::task::spawn_blocking(move || handler(request))
            .await
            .expect("control handler panicked")
    } else {
        Response {
            result: ResponseResult::Err {
                code: "auth".into(),
                message: "invalid control token".into(),
            },
        }
    };
    let mut bytes = serde_json::to_vec(&response)?;
    if bytes.len() > MAX_FRAME {
        return Err(crate::Error::Capacity("control response"));
    }
    bytes.push(b'\n');
    timeout(Duration::from_secs(5), stream.write_all(&bytes))
        .await
        .map_err(|_| io::Error::from(io::ErrorKind::TimedOut))??;
    Ok(())
}

#[cfg(test)]
pub fn serve(
    listener: Listener,
    stop: Arc<AtomicBool>,
    handler: impl Fn(Request) -> Response + Send + Sync + 'static,
) -> Result<()> {
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()?
        .block_on(async { serve_async(listener, crate::watch_test_stop(stop), handler).await })
}

pub(crate) async fn serve_async(
    listener: Listener,
    mut stop: watch::Receiver<bool>,
    handler: impl Fn(Request) -> Response + Send + Sync + 'static,
) -> Result<()> {
    let Listener {
        listener,
        endpoint: _endpoint,
        token,
    } = listener;
    let listener = tokio::net::TcpListener::from_std(listener)?;
    let token = Arc::<str>::from(token);
    let handler = Arc::new(handler);
    let slots = Arc::new(Semaphore::new(MAX_CONNECTIONS));
    let mut workers = JoinSet::new();
    let mut result = async {
        while !*stop.borrow() {
            tokio::select! {
                changed = stop.changed() => {
                    if changed.is_err() {
                        break;
                    }
                },
                Some(worker) = workers.join_next(), if !workers.is_empty() => {
                    worker.map_err(|_| crate::Error::Invalid("control handler panicked"))?;
                },
                accepted = listener.accept() => match accepted {
                    Ok((stream, _)) => {
                        if let Ok(slot) = slots.clone().try_acquire_owned() {
                            let (token, handler) = (token.clone(), handler.clone());
                            workers.spawn(async move {
                                let _slot = slot;
                                let _ = serve_connection(stream, &token, handler).await;
                            });
                        }
                    },
                    Err(error) if error.kind() == io::ErrorKind::Interrupted => {},
                    Err(error) => return Err(error.into()),
                },
            }
        }
        Ok(())
    }
    .await;
    workers.abort_all();
    while let Some(worker) = workers.join_next().await {
        if worker.is_err_and(|error| error.is_panic()) && result.is_ok() {
            result = Err(crate::Error::Invalid("control handler panicked"));
        }
    }
    result
}
fn read_endpoint(path: &Path) -> Result<Endpoint> {
    let bytes = crate::secure_file::read_regular(path, 4096, true)?;
    Ok(serde_json::from_slice(&bytes)?)
}
pub fn call(data: &Path, command: Command) -> Result<Response> {
    let endpoint = read_endpoint(&socket_path(data))?;
    let mut stream = TcpStream::connect(&endpoint.address)?;
    let timeout = if matches!(command, Command::Status) {
        Some(std::time::Duration::from_secs(5))
    } else {
        None
    };
    stream.set_read_timeout(timeout)?;
    stream.set_write_timeout(Some(std::time::Duration::from_secs(5)))?;
    let request = Request {
        token: endpoint.token,
        command,
    };
    let bytes = serde_json::to_vec(&request)?;
    if bytes.len() > MAX_FRAME {
        return Err(crate::Error::Capacity("control request"));
    }
    stream.write_all(&bytes)?;
    stream.write_all(b"\n")?;
    stream.flush()?;
    let line = read_frame(
        &mut BufReader::new(stream),
        timeout.map(|timeout| Instant::now() + timeout),
    )?;
    let response: Response = serde_json::from_slice(&line)?;
    Ok(response)
}

pub struct Service {
    status: crate::status::runtime::Status,
    payments: Arc<crate::wallet::payments::PaymentWorker>,
    mining: Arc<crate::mining::stratum::Mining>,
}
impl Service {
    pub fn new(
        status: crate::status::runtime::Status,
        payments: Arc<crate::wallet::payments::PaymentWorker>,
        mining: Arc<crate::mining::stratum::Mining>,
    ) -> Self {
        Self {
            status,
            payments,
            mining,
        }
    }
    pub fn handle(&self, request: Request) -> Response {
        let result = match request.command {
            Command::Status => {
                let node = self.status.snapshot();
                let wallet = self.payments.snapshot();
                match (node, wallet) {
                    (Ok(node), Ok(wallet)) => ResponseResult::Ok {
                        value: serde_json::json!({
                            "node": node,
                            "wallet": wallet,
                            "mining": self.mining.status(),
                            "stratum": self.mining.telemetry().snapshot(),
                        }),
                    },
                    (Err(error), _) => Self::error("status_unavailable", error),
                    (_, Err(error)) => Self::error("status_unavailable", error),
                }
            }
            command => {
                use crate::wallet::payments::WorkerAction;
                let action = match command {
                    Command::Withdraw { amount: None } => WorkerAction::Resume,
                    Command::Withdraw {
                        amount: Some(amount),
                    } => WorkerAction::Offer(amount),
                    Command::WithdrawalReply { slatepack } => WorkerAction::Finalize(slatepack),
                    Command::CancelWithdrawal => WorkerAction::Cancel,
                    Command::Status => unreachable!(),
                };
                match self.payments.call(action) {
                    Ok(value) => ResponseResult::Ok { value },
                    Err(error) => Self::error("withdrawal", error),
                }
            }
        };
        Response { result }
    }
    fn error(code: &str, error: impl std::fmt::Display) -> ResponseResult {
        ResponseResult::Err {
            code: code.into(),
            message: error.to_string(),
        }
    }
}

#[cfg(test)]
#[path = "control_tests.rs"]
mod tests;
