use super::peers;
use crate::{Error, Result};
use serde::{Deserialize, Serialize};
use std::{
    collections::BTreeSet,
    net::SocketAddr,
    str::FromStr,
    sync::{Arc, RwLock},
    time::Duration,
};

use tokio::sync::watch;

const REFRESH_INTERVAL: Duration = Duration::from_secs(60);

#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(try_from = "String", into = "String")]
pub enum Seed {
    Address(SocketAddr),
    Dns(String, u16),
}

impl FromStr for Seed {
    type Err = Error;

    fn from_str(text: &str) -> Result<Self> {
        if let Ok(address) = text.parse() {
            return peers::validate_seed(address).map(Self::Address);
        }
        let (host, port) = text
            .rsplit_once(':')
            .ok_or(Error::Invalid("seed address"))?;
        let port = port
            .parse()
            .ok()
            .filter(|port| *port != 0)
            .ok_or(Error::Invalid("seed port"))?;
        let host = host.strip_suffix('.').unwrap_or(host);
        if host.len() > 253
            || !host.split('.').all(|label| {
                let bytes = label.as_bytes();
                bytes.len() <= 63
                    && bytes.first().is_some_and(u8::is_ascii_alphanumeric)
                    && bytes.last().is_some_and(u8::is_ascii_alphanumeric)
                    && bytes
                        .iter()
                        .all(|byte| byte.is_ascii_alphanumeric() || *byte == b'-')
            })
        {
            return Err(Error::Invalid("seed hostname"));
        }
        Ok(Self::Dns(host.to_ascii_lowercase(), port))
    }
}

impl TryFrom<String> for Seed {
    type Error = Error;

    fn try_from(text: String) -> Result<Self> {
        text.parse()
    }
}

impl From<Seed> for String {
    fn from(seed: Seed) -> Self {
        match seed {
            Seed::Address(address) => address.to_string(),
            Seed::Dns(host, port) => format!("{host}:{port}"),
        }
    }
}

pub(crate) fn validate(seeds: impl IntoIterator<Item = Seed>) -> Result<Vec<Seed>> {
    let mut distinct = BTreeSet::new();
    for seed in seeds {
        let seed = match seed {
            Seed::Address(address) => Seed::Address(peers::validate_seed(address)?),
            seed => seed,
        };
        distinct.insert(seed);
        if distinct.len() > peers::MAX_SEEDS {
            return Err(Error::Capacity("peer seeds"));
        }
    }
    peers::validate_seeds(distinct.iter().filter_map(|seed| match seed {
        Seed::Address(address) => Some(*address),
        Seed::Dns(_, _) => None,
    }))?;
    Ok(distinct.into_iter().collect())
}

pub(crate) async fn maintain_async(
    book: peers::SharedBook,
    mut stop: watch::Receiver<bool>,
    names: Vec<(String, u16)>,
    verified_outbound: Arc<RwLock<Vec<SocketAddr>>>,
) -> Result<()> {
    let refresh = async {
        loop {
            for (host, port) in &names {
                if !verified_outbound
                    .read()
                    .unwrap_or_else(|e| e.into_inner())
                    .is_empty()
                {
                    break;
                }
                match tokio::time::timeout(
                    Duration::from_secs(5),
                    tokio::net::lookup_host((host.as_str(), *port)),
                )
                .await
                {
                    Ok(Ok(addresses)) => {
                        let mut book = book.write().unwrap_or_else(|e| e.into_inner());
                        for address in addresses {
                            if let Err(error) = book.seed(address) {
                                log::debug!("pool DNS seed {address}: {error}");
                            }
                        }
                    }
                    _ => log::debug!("bootstrap DNS lookup failed for {host}"),
                }
            }
            tokio::time::sleep(REFRESH_INTERVAL).await;
        }
    };
    tokio::select! {
        biased;
        _ = super::supervisor::stopped(&mut stop) => {},
        _ = refresh => {},
    }
    Ok(())
}
