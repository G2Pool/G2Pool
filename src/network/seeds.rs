use super::peers;
use crate::{Error, Result};
use serde::{Deserialize, Serialize};
use std::{
    collections::BTreeSet,
    future::Future,
    io,
    net::SocketAddr,
    str::FromStr,
    time::{Duration, Instant},
};

use tokio::sync::watch;

const REFRESH_INTERVAL: Duration = Duration::from_secs(60);
const ANSWER_GRACE: Duration = Duration::from_secs(5 * 60);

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
    Ok(distinct.into_iter().collect())
}

type Answer = Option<(Vec<SocketAddr>, Instant)>;

fn selected_addresses(
    answers: &mut [Answer],
    fixed: &[SocketAddr],
    now: Instant,
) -> BTreeSet<SocketAddr> {
    for answer in answers.iter_mut() {
        if answer
            .as_ref()
            .is_some_and(|(_, observed)| now.duration_since(*observed) >= ANSWER_GRACE)
        {
            *answer = None;
        }
    }
    let mut seeds = BTreeSet::new();
    let resolved = answers.iter().flatten().flat_map(|(addresses, _)| addresses);
    for &address in fixed.iter().chain(resolved) {
        if seeds.len() == peers::MAX_SEEDS {
            break;
        }
        seeds.insert(address);
    }
    seeds
}

async fn resolve_with<F>(
    names: &[(String, u16)],
    answers: &mut [Answer],
    now: Instant,
    resolver: impl Fn(String, u16) -> F,
) where
    F: Future<Output = io::Result<Vec<SocketAddr>>> + Send + 'static,
{
    let mut queries = tokio::task::JoinSet::new();
    for (index, (host, port)) in names.iter().enumerate() {
        let lookup = resolver(host.clone(), *port);
        queries.spawn(async move {
            (
                index,
                tokio::time::timeout(Duration::from_secs(5), lookup).await,
            )
        });
    }
    while let Some(result) = queries.join_next().await {
        let Ok((index, lookup)) = result else {
            continue;
        };
        let Ok(Ok(resolved)) = lookup else {
            log::debug!("bootstrap DNS lookup failed for {}", names[index].0);
            continue;
        };
        let addresses: BTreeSet<_> = resolved
            .into_iter()
            .filter_map(|addr| peers::validate_seed(addr).ok())
            .collect();
        answers[index] = Some((addresses.into_iter().take(peers::MAX_SEEDS).collect(), now));
    }
}

pub(crate) async fn maintain_async(
    book: peers::SharedBook,
    mut stop: watch::Receiver<bool>,
    fixed: Vec<SocketAddr>,
    names: Vec<(String, u16)>,
) -> Result<()> {
    let refresh = async {
        let mut answers = vec![None; names.len()];
        loop {
            let now = Instant::now();
            resolve_with(&names, &mut answers, now, |host, port| async move {
                Ok(tokio::net::lookup_host((host.as_str(), port))
                    .await?
                    .collect())
            })
            .await;
            let seeds = selected_addresses(&mut answers, &fixed, now);
            if let Err(error) = book.write().unwrap_or_else(|e| e.into_inner()).set_seeds(seeds) {
                log::warn!("pool DNS seed refresh failed: {error}");
            }
            tokio::time::sleep(REFRESH_INTERVAL).await;
        }
    };
    let stopped = async {
        while !*stop.borrow() && stop.changed().await.is_ok() {}
    };
    tokio::select! {
        biased;
        _ = stopped => {},
        _ = refresh => {},
    }
    Ok(())
}

#[cfg(test)]
#[path = "seeds_tests.rs"]
mod tests;
