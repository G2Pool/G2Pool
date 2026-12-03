//! Opt-in read-only HTTP JSON endpoints for the pool node.

use crate::{
    codec::{hash, Id},
    node::Node,
    objects::{hex, unhex},
    status::runtime::Status,
    Error, Result,
};
use grin_core::global::{self, ChainTypes};
use serde::Serialize;
use std::{
    fmt::Write as _,
    io,
    net::Ipv6Addr,
    str,
    sync::{Arc, Mutex, RwLock},
    time::Duration,
};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::{TcpListener, TcpStream},
    sync::{watch, Semaphore},
    task::JoinSet,
    time::{interval_at, timeout, Instant, MissedTickBehavior},
};

mod data;

const MAX_REQUEST_HEAD: usize = 8 * 1024;
const MAX_CONNECTIONS: usize = 64;
const MAX_COLD_LOOKUPS: usize = 4;
const MAX_HEADER_SPAN: u64 = 2_000;
const READ_TIMEOUT: Duration = Duration::from_secs(5);
const WRITE_TIMEOUT: Duration = Duration::from_secs(10);
const REFRESH_INTERVAL: Duration = Duration::from_secs(2);

struct Json {
    bytes: Vec<u8>,
    etag: Option<String>,
}

impl Json {
    fn new(value: impl Serialize) -> Result<Self> {
        Ok(Self {
            bytes: serde_json::to_vec(&value)?,
            etag: None,
        })
    }

    fn cached(value: impl Serialize) -> Result<Arc<Self>> {
        let mut json = Self::new(value)?;
        json.etag = Some(format!(
            "\"{}\"",
            hex(&hash("G2POOL_API_ETAG", &json.bytes))
        ));
        Ok(Arc::new(json))
    }
}

pub(crate) struct HotCache {
    health: Arc<Json>,
    pool: Arc<Json>,
    window: Arc<Json>,
}

impl HotCache {
    fn new(health: impl Serialize, pool: impl Serialize, window: impl Serialize) -> Result<Self> {
        Ok(Self {
            health: Json::cached(health)?,
            pool: Json::cached(pool)?,
            window: Json::cached(window)?,
        })
    }

    fn get(&self, route: HotRoute) -> Arc<Json> {
        match route {
            HotRoute::Health => self.health.clone(),
            HotRoute::Pool => self.pool.clone(),
            HotRoute::Window => self.window.clone(),
        }
    }
}

pub(crate) type Cache = Arc<RwLock<Arc<HotCache>>>;

pub(crate) struct RefreshState {
    cache: Cache,
    data: data::Refresher,
}

pub(crate) fn initial_cache(
    node: &Mutex<Node>,
    status: &Status,
) -> Result<(Cache, RefreshState, Arc<data::Reader>)> {
    let mut data = data::Refresher::new(node)?;
    let cache = Arc::new(RwLock::new(Arc::new(data.snapshot(node, status)?)));
    let reader = data.reader.clone();
    let state = RefreshState {
        cache: cache.clone(),
        data,
    };
    Ok((cache, state, reader))
}

pub(crate) async fn refresh(
    node: Arc<Mutex<Node>>,
    status: Status,
    state: RefreshState,
    mut stop: watch::Receiver<bool>,
    network: ChainTypes,
) -> Result<()> {
    let RefreshState { cache, mut data } = state;
    let mut ticks = interval_at(Instant::now() + REFRESH_INTERVAL, REFRESH_INTERVAL);
    ticks.set_missed_tick_behavior(MissedTickBehavior::Skip);
    while !*stop.borrow() {
        tokio::select! {
            biased;
            changed = stop.changed() => {
                if changed.is_err() {
                    break;
                }
            },
            _ = ticks.tick() => {
                let node = node.clone();
                let status = status.clone();
                let (next_data, result) = tokio::task::spawn_blocking(move || {
                    global::set_local_chain_type(network);
                    let snapshot = data.snapshot(&node, &status);
                    (data, snapshot)
                })
                .await
                .map_err(|_| Error::Invalid("pool API refresher panicked"))?;
                data = next_data;
                match result {
                    Ok(snapshot) => {
                        *cache.write().unwrap_or_else(|e| e.into_inner()) = Arc::new(snapshot);
                    }
                    Err(error) => log::debug!("pool API snapshot: {error}"),
                }
            },
        }
    }
    Ok(())
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Method {
    Get,
    Head,
    Other,
}

struct Request<'a> {
    method: Method,
    path: &'a str,
    query: Option<&'a str>,
    if_none_match: Vec<&'a [u8]>,
}

impl<'a> Request<'a> {
    fn parse(head: &'a [u8]) -> Option<Self> {
        if !head.ends_with(b"\r\n\r\n") {
            return None;
        }
        let mut lines = head.strip_suffix(b"\n")?.split(|&byte| byte == b'\n');
        let request_line = str::from_utf8(lines.next()?.strip_suffix(b"\r")?).ok()?;
        let mut parts = request_line.split(' ');
        let method = parts.next()?;
        let target = parts.next()?;
        if parts.next() != Some("HTTP/1.1")
            || parts.next().is_some()
            || !is_token(method.as_bytes())
        {
            return None;
        }
        let (path, query) = request_target(method, target)?;
        let method = match method {
            "GET" => Method::Get,
            "HEAD" => Method::Head,
            _ => Method::Other,
        };
        let mut if_none_match = Vec::new();
        let mut host_seen = false;
        for line in lines {
            let line = line.strip_suffix(b"\r")?;
            if line.is_empty() {
                break;
            }
            let separator = line.iter().position(|&byte| byte == b':')?;
            let (name, value) = line.split_at(separator);
            let value = &value[1..];
            if !is_token(name)
                || value
                    .iter()
                    .any(|&byte| (byte < b' ' && byte != b'\t') || byte == 0x7f)
            {
                return None;
            }
            if name.eq_ignore_ascii_case(b"if-none-match") {
                if_none_match.push(value);
            } else if name.eq_ignore_ascii_case(b"host") {
                let host = str::from_utf8(value.trim_ascii()).ok()?;
                if host_seen || !valid_authority(host, false) {
                    return None;
                }
                host_seen = true;
            }
        }
        host_seen.then_some(Self {
            method,
            path,
            query,
            if_none_match,
        })
    }
}

fn request_target<'a>(method: &str, target: &'a str) -> Option<(&'a str, Option<&'a str>)> {
    if method == "CONNECT" {
        return valid_authority(target, true).then_some((target, None));
    }
    if method == "OPTIONS" && target == "*" {
        return Some((target, None));
    }
    let target = if target.starts_with('/') {
        target
    } else {
        let (scheme, address) = target.split_once("://")?;
        if !scheme.eq_ignore_ascii_case("http") && !scheme.eq_ignore_ascii_case("https") {
            return None;
        }
        let end = address.find(['/', '?']).unwrap_or(address.len());
        let (authority, path) = address.split_at(end);
        if !valid_authority(authority, false) {
            return None;
        }
        path
    };
    if !valid_uri_chars(target, b"-._~!$&'()*+,;=:@/?") {
        return None;
    }
    let (path, query) = target
        .split_once('?')
        .map_or((target, None), |(path, query)| (path, Some(query)));
    Some((if path.is_empty() { "/" } else { path }, query))
}

fn is_token(bytes: &[u8]) -> bool {
    !bytes.is_empty()
        && bytes
            .iter()
            .all(|&byte| byte.is_ascii_alphanumeric() || b"!#$%&'*+-.^_`|~".contains(&byte))
}

fn valid_uri_chars(value: &str, punctuation: &[u8]) -> bool {
    let mut bytes = value.bytes();
    while let Some(byte) = bytes.next() {
        if byte == b'%' {
            if !bytes.next().is_some_and(|byte| byte.is_ascii_hexdigit())
                || !bytes.next().is_some_and(|byte| byte.is_ascii_hexdigit())
            {
                return false;
            }
        } else if !byte.is_ascii_alphanumeric() && !punctuation.contains(&byte) {
            return false;
        }
    }
    true
}

fn valid_authority(authority: &str, require_port: bool) -> bool {
    let (host, port) = if authority.ends_with(']') {
        (authority, None)
    } else {
        authority
            .rsplit_once(':')
            .map_or((authority, None), |(host, port)| (host, Some(port)))
    };
    let valid_host = if let Some(address) = host
        .strip_prefix('[')
        .and_then(|host| host.strip_suffix(']'))
    {
        address.parse::<Ipv6Addr>().is_ok()
    } else {
        !host.is_empty() && valid_uri_chars(host, b"-._~!$&'()*+,;=")
    };
    valid_host
        && port.map_or(!require_port, |port| {
            (!require_port || !port.is_empty()) && port.bytes().all(|byte| byte.is_ascii_digit())
        })
}

async fn read_head(stream: &mut TcpStream) -> io::Result<Vec<u8>> {
    let mut head = Vec::new();
    let mut chunk = [0u8; 1024];
    while head.len() < MAX_REQUEST_HEAD {
        let limit = chunk.len().min(MAX_REQUEST_HEAD - head.len());
        let count = stream.read(&mut chunk[..limit]).await?;
        if count == 0 {
            break;
        }
        let lookback = head.len().saturating_sub(3);
        head.extend_from_slice(&chunk[..count]);
        if let Some(end) = head[lookback..]
            .windows(4)
            .position(|window| window == b"\r\n\r\n")
        {
            head.truncate(lookback + end + 4);
            break;
        }
    }
    Ok(head)
}

#[derive(Clone, Copy)]
enum HotRoute {
    Health,
    Pool,
    Window,
}

enum ColdRoute {
    Share(Id),
    Payouts(Id),
    Headers { from: u64, to: u64 },
}

enum Route {
    Hot(HotRoute),
    Cold(ColdRoute),
}

impl Route {
    fn parse(path: &str, query: Option<&str>) -> std::result::Result<Self, (Code, &'static str)> {
        let route = match path {
            "/v1/health" => Self::Hot(HotRoute::Health),
            "/v1/pool" => Self::Hot(HotRoute::Pool),
            "/v1/window" => Self::Hot(HotRoute::Window),
            "/v1/grin/headers" => {
                return parse_header_range(query)
                    .map(|(from, to)| Self::Cold(ColdRoute::Headers { from, to }))
                    .ok_or((Code::BadRequest, "invalid header range"));
            }
            _ => {
                if let Some(id) = path.strip_prefix("/v1/share/") {
                    Self::Cold(ColdRoute::Share(parse_work_id(id)?))
                } else if let Some(id) = path
                    .strip_prefix("/v1/block/")
                    .and_then(|path| path.strip_suffix("/payouts"))
                {
                    Self::Cold(ColdRoute::Payouts(parse_work_id(id)?))
                } else {
                    return Err((Code::NotFound, "route not found"));
                }
            }
        };
        if query.is_some() {
            return Err((Code::BadRequest, "unexpected query"));
        }
        Ok(route)
    }
}

fn parse_work_id(input: &str) -> std::result::Result<Id, (Code, &'static str)> {
    let invalid = (Code::BadRequest, "invalid work ID");
    if input.len() != 64 {
        return Err(invalid);
    }
    unhex(&input.to_ascii_lowercase())
        .map_err(|_| invalid)?
        .try_into()
        .map_err(|_| invalid)
}

fn parse_header_range(query: Option<&str>) -> Option<(u64, u64)> {
    let (mut from, mut to) = (None, None);
    for param in query?.split('&') {
        let (name, value) = param.split_once('=')?;
        if !value.bytes().all(|byte| byte.is_ascii_digit()) {
            return None;
        }
        let slot = match name {
            "from" if from.is_none() => &mut from,
            "to" if to.is_none() => &mut to,
            _ => return None,
        };
        *slot = Some(value.parse::<u64>().ok()?);
    }
    let (from, to) = (from?, to?);
    (to.checked_sub(from)? < MAX_HEADER_SPAN).then_some((from, to))
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Code {
    Ok,
    NotModified,
    BadRequest,
    NotFound,
    MethodNotAllowed,
    InternalServerError,
    ServiceUnavailable,
}

impl Code {
    fn status_line(self) -> &'static str {
        match self {
            Self::Ok => "200 OK",
            Self::NotModified => "304 Not Modified",
            Self::BadRequest => "400 Bad Request",
            Self::NotFound => "404 Not Found",
            Self::MethodNotAllowed => "405 Method Not Allowed",
            Self::InternalServerError => "500 Internal Server Error",
            Self::ServiceUnavailable => "503 Service Unavailable",
        }
    }
}

struct Response {
    code: Code,
    json: Arc<Json>,
}

impl Response {
    fn error(code: Code, error: &'static str) -> Self {
        let json = Json::new(serde_json::json!({ "error": error }))
            .expect("serializing a string is infallible");
        Self {
            code,
            json: Arc::new(json),
        }
    }

    fn ok(value: impl Serialize) -> Result<Self> {
        Ok(Self {
            code: Code::Ok,
            json: Arc::new(Json::new(value)?),
        })
    }

    fn found(value: Option<impl Serialize>, missing: &'static str) -> Result<Self> {
        match value {
            Some(value) => Self::ok(value),
            None => Ok(Self::error(Code::NotFound, missing)),
        }
    }

    async fn write(&self, stream: &mut TcpStream, head_only: bool) -> io::Result<()> {
        let mut headers = format!(
            "HTTP/1.1 {}\r\nContent-Type: application/json\r\nContent-Length: {}\r\n\
             X-Content-Type-Options: nosniff\r\nConnection: close\r\n",
            self.code.status_line(),
            self.json.bytes.len(),
        );
        match self.code {
            Code::MethodNotAllowed => headers.push_str("Allow: GET, HEAD\r\n"),
            Code::ServiceUnavailable => headers.push_str("Retry-After: 1\r\n"),
            _ => {}
        }
        if let Some(etag) = &self.json.etag {
            write!(
                headers,
                "ETag: {etag}\r\nCache-Control: public, max-age=2\r\n"
            )
            .expect("writing to a string is infallible");
        }
        headers.push_str("\r\n");
        stream.write_all(headers.as_bytes()).await?;
        if !head_only && self.code != Code::NotModified {
            stream.write_all(&self.json.bytes).await?;
        }
        stream.shutdown().await
    }
}

fn matches_etag(value: &[u8], etag: &str) -> bool {
    let mut quoted = false;
    value
        .split(|&byte| {
            if byte == b'"' {
                quoted = !quoted;
            }
            byte == b',' && !quoted
        })
        .any(|entry| {
            let entry = entry.trim_ascii();
            entry == b"*" || entry.strip_prefix(b"W/").unwrap_or(entry) == etag.as_bytes()
        })
}

struct Service {
    reader: Arc<data::Reader>,
    cache: Cache,
    cold_slots: Arc<Semaphore>,
}

impl Service {
    async fn respond(self: Arc<Self>, request: &Request<'_>) -> Response {
        if request.method == Method::Other {
            return Response::error(Code::MethodNotAllowed, "method not allowed");
        }
        match Route::parse(request.path, request.query) {
            Ok(Route::Hot(route)) => {
                let json = self
                    .cache
                    .read()
                    .unwrap_or_else(|e| e.into_inner())
                    .get(route);
                let etag = json.etag.as_deref().expect("cached response has an ETag");
                let code = if request
                    .if_none_match
                    .iter()
                    .any(|value| matches_etag(value, etag))
                {
                    Code::NotModified
                } else {
                    Code::Ok
                };
                Response { code, json }
            }
            Ok(Route::Cold(route)) => self.respond_cold(route).await,
            Err((code, message)) => Response::error(code, message),
        }
    }

    async fn respond_cold(self: Arc<Self>, route: ColdRoute) -> Response {
        let Ok(slot) = self.cold_slots.clone().try_acquire_owned() else {
            return Response::error(Code::ServiceUnavailable, "lookup capacity reached");
        };
        let result = tokio::task::spawn_blocking(move || {
            let _slot = slot;
            global::set_local_chain_type(self.reader.profile.network);
            match route {
                ColdRoute::Share(id) => {
                    Response::found(data::share(&self.reader, id)?, "share not found")
                }
                ColdRoute::Payouts(id) => Response::found(
                    data::payouts(&self.reader, id)?,
                    "block payouts unavailable",
                ),
                ColdRoute::Headers { from, to } => {
                    Response::ok(data::headers(&self.reader.chain, from, to)?)
                }
            }
        })
        .await;
        match result {
            Ok(Ok(response)) => response,
            Ok(Err(error)) => {
                log::debug!("pool API lookup: {error}");
                Response::error(Code::InternalServerError, "lookup failed")
            }
            Err(error) => {
                log::warn!("pool API lookup task: {error}");
                Response::error(Code::InternalServerError, "lookup failed")
            }
        }
    }
}

async fn serve_connection(
    mut stream: TcpStream,
    service: Arc<Service>,
    mut stop: watch::Receiver<bool>,
) {
    let head = tokio::select! {
        biased;
        _ = stop.changed() => return,
        result = timeout(READ_TIMEOUT, read_head(&mut stream)) => match result {
            Ok(Ok(head)) => head,
            _ => return,
        },
    };
    let (response, head_only) = match Request::parse(&head) {
        Some(request) => {
            let head_only = request.method == Method::Head;
            (service.respond(&request).await, head_only)
        }
        None => (
            Response::error(Code::BadRequest, "malformed request"),
            head.starts_with(b"HEAD "),
        ),
    };
    tokio::select! {
        biased;
        _ = stop.changed() => {},
        _ = timeout(WRITE_TIMEOUT, response.write(&mut stream, head_only)) => {},
    }
}

pub(crate) async fn serve(
    listener: std::net::TcpListener,
    reader: Arc<data::Reader>,
    cache: Cache,
    mut stop: watch::Receiver<bool>,
) -> Result<()> {
    let listener = TcpListener::from_std(listener)?;
    let service = Arc::new(Service {
        reader,
        cache,
        cold_slots: Arc::new(Semaphore::new(MAX_COLD_LOOKUPS)),
    });
    let slots = Arc::new(Semaphore::new(MAX_CONNECTIONS));
    let (connection_stop, connection_stop_rx) = watch::channel(false);
    let mut workers = JoinSet::new();
    let mut result = async {
        while !*stop.borrow() {
            tokio::select! {
                biased;
                changed = stop.changed() => {
                    if changed.is_err() {
                        break;
                    }
                },
                Some(worker) = workers.join_next(), if !workers.is_empty() => {
                    worker.map_err(|_| Error::Invalid("pool API connection panicked"))?;
                },
                accepted = listener.accept() => match accepted {
                    Ok((stream, _)) => {
                        if let Ok(slot) = slots.clone().try_acquire_owned() {
                            let service = service.clone();
                            let stop = connection_stop_rx.clone();
                            workers.spawn(async move {
                                let _slot = slot;
                                serve_connection(stream, service, stop).await;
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
    drop(listener);
    let _ = connection_stop.send(true);
    while let Some(worker) = workers.join_next().await {
        if worker.is_err() && result.is_ok() {
            result = Err(Error::Invalid("pool API connection panicked"));
        }
    }
    result
}

#[cfg(test)]
#[path = "api_tests.rs"]
mod tests;
