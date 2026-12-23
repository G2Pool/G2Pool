#![deny(unsafe_op_in_unsafe_fn)]

mod api;
mod secure_file;
mod tcp;
#[cfg(feature = "tui")]
mod tui;

pub mod cli;
pub mod codec;
pub mod consensus;
pub mod control;
pub mod daemon;
pub mod limits;
pub mod mining;
pub mod native;
pub mod network;
pub mod node;
pub mod objects;
pub mod pool;
pub mod status;
pub mod storage;
pub mod wallet;

pub const VERSION: &str = env!("CARGO_PKG_VERSION");

pub(crate) fn unix_now_i64() -> i64 {
    chrono::Utc::now().timestamp()
}

pub(crate) fn unix_now() -> u64 {
    unix_now_i64().max(0) as u64
}

#[derive(Debug, thiserror::Error)]
pub enum Error {
    #[error("invalid: {0}")]
    Invalid(&'static str),
    #[error("candidate rejected: {0}")]
    CandidateRejected(&'static str),
    #[error("required object unavailable: {0}")]
    Unavailable(objects::Key),
    #[error("native data unavailable: {0}")]
    NativeUnavailable(String),
    #[error("native view incompatible or changed")]
    View,
    #[error("candidate timestamp is in the future")]
    Future,
    #[error("tip expired")]
    Expired,
    #[error("local resource limit: {0}")]
    Capacity(&'static str),
    #[error("local resource limit: evaluation time")]
    EvaluationTime,
    #[error("evaluation cancelled")]
    Cancelled,
    #[error("pool RPC timed out")]
    PoolRpcTimeout,
    #[error("storage: {0}")]
    Storage(heed::Error),
    #[error("I/O: {0}")]
    Io(#[from] std::io::Error),
    #[error("JSON: {0}")]
    Json(#[from] serde_json::Error),
    #[error("wallet: {0}")]
    Wallet(#[from] grin_wallet_libwallet::Error),
    #[error("{0}")]
    Message(String),
}
impl From<heed::Error> for Error {
    fn from(error: heed::Error) -> Self {
        match error {
            heed::Error::Mdb(heed::MdbError::MapFull) => Self::Capacity("LMDB map full"),
            error => Self::Storage(error),
        }
    }
}
pub type Result<T> = std::result::Result<T, Error>;

pub fn default_data_dir() -> std::path::PathBuf {
    directories::ProjectDirs::from("org", "G2Pool", "G2Pool")
        .map(|dirs| dirs.data_local_dir().to_owned())
        .unwrap_or_else(|| std::path::PathBuf::from(".g2pool"))
}
