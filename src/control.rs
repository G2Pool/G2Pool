use crate::{status::runtime, wallet::payments::WithdrawalResult, Result};
use serde::{Deserialize, Serialize};
use std::{
    fs,
    io::{self, BufRead, BufReader, Read, Write},
    net::{TcpListener, TcpStream},
    path::{Path, PathBuf},
    sync::Arc,
    time::Duration,
};
use tokio::{
    io::{AsyncBufReadExt, AsyncRead, AsyncReadExt, AsyncWriteExt},
    sync::watch,
    time::timeout,
};

pub const ENDPOINT_FILE: &str = "g2pool.control";
// Slatepack line breaks may double in JSON, with room for status metadata.
const MAX_FRAME: usize = 2 * crate::wallet::payments::MAX_SLATEPACK_BYTES + 64 * 1024;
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
    EstimateWithdrawal {
        #[serde(default)]
        amount: Option<u64>,
    },
    Withdraw {
        amount: Option<u64>,
        #[serde(default)]
        amount_includes_fee: bool,
        #[serde(default)]
        expected_fee: Option<u64>,
    },
    WithdrawalReply {
        slatepack: String,
    },
    CancelWithdrawal {
        #[serde(default)]
        id: Option<String>,
    },
}
#[derive(Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Response {
    pub result: ResponseResult,
}
#[derive(Debug, Serialize, Deserialize)]
#[serde(tag = "status", rename_all = "snake_case", deny_unknown_fields)]
pub enum ResponseResult {
    Ok { value: ResponseValue },
    Err { code: String, message: String },
}
#[derive(Debug, Serialize, Deserialize)]
#[serde(untagged)]
pub enum ResponseValue {
    Status(Box<StatusValue>),
    Withdrawal(WithdrawalResult),
}
#[derive(Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct StatusValue {
    pub node: runtime::Snapshot,
    pub wallet: runtime::WalletSnapshot,
    pub mining: runtime::MiningSnapshot,
    pub stratum: runtime::StratumSnapshot,
    #[serde(default)]
    pub conditions: Vec<runtime::ConditionSnapshot>,
}
#[derive(Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Endpoint {
    address: String,
    token: String,
}
pub fn endpoint_path(data: &Path) -> PathBuf {
    data.join(ENDPOINT_FILE)
}
struct EndpointGuard(PathBuf);

impl Drop for EndpointGuard {
    fn drop(&mut self) {
        let _ = fs::remove_file(&self.0);
    }
}

pub struct Listener {
    listener: TcpListener,
    endpoint: EndpointGuard,
    token: String,
}
impl Listener {
    pub fn bind(data: &Path) -> Result<Self> {
        let path = endpoint_path(data);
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
            endpoint: EndpointGuard(path),
            token,
        })
    }
}

fn read_frame(reader: &mut impl BufRead) -> Result<Vec<u8>> {
    let mut line = Vec::new();
    reader
        .take(MAX_FRAME as u64 + 1)
        .read_until(b'\n', &mut line)?;
    if line.last() == Some(&b'\n') {
        line.pop();
    }
    if line.len() > MAX_FRAME {
        return Err(crate::Error::Invalid("control frame"));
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

pub(crate) async fn serve_async(
    listener: Listener,
    stop: watch::Receiver<bool>,
    handler: impl Fn(Request) -> Response + Send + Sync + 'static,
) -> Result<()> {
    let Listener {
        listener,
        endpoint: _endpoint,
        token,
    } = listener;
    let token = Arc::<str>::from(token);
    let handler = Arc::new(handler);
    crate::tcp::serve(
        listener,
        stop,
        MAX_CONNECTIONS,
        "control handler panicked",
        move |stream| {
            let (token, handler) = (token.clone(), handler.clone());
            async move {
                let _ = serve_connection(stream, &token, handler).await;
            }
        },
    )
    .await
}
fn read_endpoint(path: &Path) -> Result<Endpoint> {
    let bytes = crate::secure_file::read_regular(path, 4096, true)?;
    Ok(serde_json::from_slice(&bytes)?)
}
pub fn call(data: &Path, command: Command) -> Result<Response> {
    let endpoint = match read_endpoint(&endpoint_path(data)) {
        Ok(endpoint) => endpoint,
        Err(crate::Error::Io(error)) if error.kind() == io::ErrorKind::NotFound => {
            return Err(crate::Error::Message(
                "G2Pool daemon is not running (no control endpoint found)".into(),
            ));
        }
        Err(error) => return Err(error),
    };
    let mut stream = TcpStream::connect(&endpoint.address).map_err(|error| {
        if error.kind() == io::ErrorKind::ConnectionRefused {
            crate::Error::Message("G2Pool daemon is not running".into())
        } else {
            error.into()
        }
    })?;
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
    let line = read_frame(&mut BufReader::new(stream))?;
    let response: Response = serde_json::from_slice(&line)?;
    Ok(response)
}

pub struct Service {
    status: crate::status::runtime::Status,
    payments: Arc<crate::wallet::payments::PaymentWorker>,
    mining: Arc<crate::mining::stratum::Mining>,
    conditions: Box<dyn Fn() -> Vec<runtime::ConditionSnapshot> + Send + Sync>,
}
impl Service {
    pub fn new(
        status: crate::status::runtime::Status,
        payments: Arc<crate::wallet::payments::PaymentWorker>,
        mining: Arc<crate::mining::stratum::Mining>,
        conditions: impl Fn() -> Vec<runtime::ConditionSnapshot> + Send + Sync + 'static,
    ) -> Self {
        Self {
            status,
            payments,
            mining,
            conditions: Box::new(conditions),
        }
    }
    pub fn handle(&self, request: Request) -> Response {
        let result = match request.command {
            Command::Status => {
                let node = self.status.snapshot();
                let wallet = self.payments.snapshot();
                match (node, wallet) {
                    (Ok(node), Ok(wallet)) => ResponseResult::Ok {
                        value: ResponseValue::Status(Box::new(StatusValue {
                            node,
                            wallet,
                            mining: self.mining.status(),
                            stratum: self.mining.telemetry().snapshot(),
                            conditions: (self.conditions)(),
                        })),
                    },
                    (Err(error), _) => Self::error("status_unavailable", error),
                    (_, Err(error)) => Self::error("status_unavailable", error),
                }
            }
            command => {
                use crate::wallet::payments::WorkerAction;
                let action = match command {
                    Command::EstimateWithdrawal { amount } => WorkerAction::Estimate(amount),
                    Command::Withdraw { amount: None, .. } => WorkerAction::Resume,
                    Command::Withdraw {
                        amount: Some(amount),
                        amount_includes_fee,
                        expected_fee,
                    } => WorkerAction::Offer {
                        amount,
                        amount_includes_fee,
                        expected_fee,
                    },
                    Command::WithdrawalReply { slatepack } => WorkerAction::Finalize(slatepack),
                    Command::CancelWithdrawal { id } => WorkerAction::Cancel(id),
                    Command::Status => unreachable!(),
                };
                match self.payments.call(action) {
                    Ok(value) => ResponseResult::Ok {
                        value: ResponseValue::Withdrawal(value),
                    },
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
