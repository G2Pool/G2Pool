use super::peers;
use crate::{Error, Result};
use rand::seq::SliceRandom;
use serde::{Deserialize, Serialize};
use std::{
    collections::BTreeSet,
    net::{IpAddr, SocketAddr},
    str::FromStr,
    sync::{Arc, RwLock},
    time::Duration,
};

use tokio::{
    sync::{watch, Notify},
    time::Instant,
};

#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(try_from = "String", into = "String")]
pub enum Seed {
    Address(IpAddr, Option<u16>),
    Dns(String, Option<u16>),
}

impl FromStr for Seed {
    type Err = Error;

    fn from_str(text: &str) -> Result<Self> {
        if let Ok(address) = text.parse::<SocketAddr>() {
            let address = peers::validate_seed(address)?;
            return Ok(Self::Address(address.ip(), Some(address.port())));
        }
        if let Ok(ip) = text.parse::<IpAddr>() {
            let ip = ip.to_canonical();
            if ip.is_unspecified() || ip.is_multicast() {
                return Err(Error::Invalid("seed address"));
            }
            return Ok(Self::Address(ip, None));
        }
        let (host, port) = if let Some((host, port)) = text.rsplit_once(':') {
            let port = port
                .parse()
                .ok()
                .filter(|port| *port != 0)
                .ok_or(Error::Invalid("seed port"))?;
            (host, Some(port))
        } else {
            (text, None)
        };
        let host = host.strip_suffix('.').unwrap_or(host);
        if host.len() > 253
            || host
                .rsplit('.')
                .next()
                .is_some_and(|label| label.bytes().all(|byte| byte.is_ascii_digit()))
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
            Seed::Address(ip, None) => ip.to_string(),
            Seed::Address(ip, Some(port)) => SocketAddr::new(ip, port).to_string(),
            Seed::Dns(host, None) => host,
            Seed::Dns(host, Some(port)) => format!("{host}:{port}"),
        }
    }
}

pub(crate) fn validate(
    seeds: impl IntoIterator<Item = Seed>,
    default_port: u16,
) -> Result<Vec<Seed>> {
    let mut distinct = BTreeSet::new();
    let mut addresses = BTreeSet::new();
    let mut dns = BTreeSet::new();
    for seed in seeds {
        let seed = match seed {
            Seed::Address(ip, port) => {
                let address =
                    peers::validate_seed(SocketAddr::new(ip, port.unwrap_or(default_port)))?;
                if !addresses.insert(address) {
                    continue;
                }
                Seed::Address(address.ip(), port)
            }
            Seed::Dns(host, port) => {
                if !dns.insert((host.clone(), port.unwrap_or(default_port))) {
                    continue;
                }
                Seed::Dns(host, port)
            }
        };
        distinct.insert(seed);
        if distinct.len() > peers::MAX_SEEDS {
            return Err(Error::Capacity("peer seeds"));
        }
    }
    peers::validate_seeds(addresses)?;
    Ok(distinct.into_iter().collect())
}

fn underconnected_interval() -> Duration {
    Duration::from_secs(rand::random_range(300..=450))
}

pub(crate) async fn maintain_async(
    book: peers::SharedBook,
    mut stop: watch::Receiver<bool>,
    mut names: Vec<(String, u16)>,
    verified_outbound: Arc<RwLock<Vec<SocketAddr>>>,
    native_sync: Arc<grin_chain::SyncState>,
    sync_wake: Arc<Notify>,
) -> Result<()> {
    let refresh = async {
        if book.read().unwrap_or_else(|e| e.into_inner()).has_verified() {
            tokio::time::sleep(Duration::from_secs(rand::random_range(10..=20))).await;
        }
        let mut next_underconnected = Instant::now() + underconnected_interval();
        loop {
            while native_sync.is_syncing() {
                let wake = sync_wake.notified();
                tokio::pin!(wake);
                wake.as_mut().enable();
                if !native_sync.is_syncing() {
                    break;
                }
                wake.await;
            }
            let verified = verified_outbound
                .read()
                .unwrap_or_else(|e| e.into_inner())
                .len();
            if verified == 0
                || (verified < super::OUTBOUND_PEERS / 2 && Instant::now() >= next_underconnected)
            {
                names.shuffle(&mut rand::rng());
                for (host, port) in &names {
                    if verified_outbound
                        .read()
                        .unwrap_or_else(|e| e.into_inner())
                        .len()
                        >= super::OUTBOUND_PEERS / 2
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
                            let mut addresses: Vec<_> = addresses.collect();
                            addresses.shuffle(&mut rand::rng());
                            let mut book = book.write().unwrap_or_else(|e| e.into_inner());
                            addresses.retain(|address| !book.contains(*address));
                            for address in addresses {
                                book.learn_dns(address);
                            }
                        }
                        _ => log::debug!("bootstrap DNS lookup failed for {host}"),
                    }
                }
                next_underconnected = Instant::now() + underconnected_interval();
            }
            tokio::time::sleep(Duration::from_secs(rand::random_range(45..=75))).await;
        }
    };
    tokio::select! {
        biased;
        _ = super::supervisor::stopped(&mut stop) => {},
        _ = refresh => {},
    }
    Ok(())
}
