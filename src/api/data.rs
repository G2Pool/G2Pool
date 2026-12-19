use super::HotCache;
use crate::{
    codec::{self, decode, Anchor, Core, Id, Parent, Point, RewardAppend},
    consensus::{CouponVerdict, EvalState, PayoutRecord, Validator},
    limits::Limits,
    native::{self, Profile, View, Work},
    node::{Node, Published},
    objects::{hex, Key, Kind, Source},
    status::{payout::Row, runtime::Status},
    storage::{Snapshot, SnapshotReader},
    Error, Result,
};
use grin_chain::{Chain, SyncState};
use grin_core::{
    consensus::{graph_weight, BLOCK_TIME_SEC},
    core::hash::Hashed,
    global::ChainTypes,
};
use serde::Serialize;
use std::{
    cmp::Reverse,
    collections::{BTreeMap, BTreeSet},
    sync::{atomic::AtomicBool, Arc, Mutex, RwLock},
};

#[derive(Serialize)]
struct Health {
    state: String,
    native_syncing: bool,
    native_sync_status: String,
    pool_recovering: bool,
    native_peers: usize,
    pool_peers: usize,
}

#[derive(Serialize)]
struct Pool {
    name: String,
    pool_id: String,
    network: &'static str,
    subsidy: u64,
    tip_id: Option<String>,
    share_difficulty: Option<u64>,
    share_graphs: Option<f64>,
    grin_height: Option<u64>,
    grin_hash: Option<String>,
    grin_prev_hash: Option<String>,
    grin_canonical_head: bool,
    grin_difficulty: Option<u64>,
    pool_gps: Option<f64>,
    grin_gps: Option<f64>,
    network_pct: Option<f64>,
    uncle_rate_pct: Option<f64>,
    avg_share_interval_secs: Option<f64>,
}

#[derive(Serialize)]
pub(super) struct Window {
    available: bool,
    receipts: usize,
    receipt_limit: usize,
    total_units: u16,
    next_finder_units: u16,
    accounts: Vec<WindowAccount>,
}

impl Window {
    fn unavailable(profile: &Profile) -> Self {
        Self {
            available: false,
            receipts: 0,
            receipt_limit: profile.receipt_window().saturating_sub(1),
            total_units: 0,
            next_finder_units: 0,
            accounts: Vec::new(),
        }
    }
}

#[derive(Serialize)]
struct WindowAccount {
    account: String,
    shares: u32,
    units: u16,
    window_pct: f64,
    payable_pct: f64,
    payable: u64,
    estimated_gps: Option<f64>,
    forfeitures: Vec<String>,
}

pub(super) struct WindowMetrics {
    pub(super) window: Window,
    share_difficulty: u64,
    pub(super) pool_gps: Option<f64>,
    uncle_rate_pct: Option<f64>,
    pub(super) avg_share_interval_secs: Option<f64>,
}

impl WindowMetrics {
    pub(super) fn calculate(
        record: &PayoutRecord,
        profile: &Profile,
        store: &Snapshot,
        chain: &Chain,
    ) -> Self {
        let mut shares = BTreeMap::<Point, u32>::new();
        let mut uncles = 0;
        for receipt in &record.receipts {
            *shares.entry(receipt.account).or_default() += 1;
            uncles += usize::from(receipt.class != 0);
        }
        let receipts = record.receipts.len();
        let rates = WindowRates::calculate(record, profile, store, chain);
        let total_units = profile.unit_budget();
        let mut accounts = record
            .accounts
            .iter()
            .map(|row| {
                let payable = row.payable();
                WindowAccount {
                    account: hex(&row.account),
                    shares: shares.get(&row.account).copied().unwrap_or(0),
                    units: row.units,
                    window_pct: percent(row.units.into(), total_units.into()),
                    payable_pct: percent(payable as f64, profile.subsidy() as f64),
                    payable,
                    estimated_gps: rates
                        .as_ref()
                        .and_then(|rates| rates.accounts.get(&row.account).copied()),
                    forfeitures: row
                        .outcomes
                        .iter()
                        .filter(|outcome| outcome.verdict != CouponVerdict::Payable)
                        .map(|outcome| {
                            let row = Row::from(outcome);
                            format!("Coupon row {}: {}", row.row, row.reason)
                        })
                        .collect(),
                }
            })
            .collect::<Vec<_>>();
        accounts.sort_by(|a, b| {
            (Reverse(a.units), Reverse(a.payable), &a.account).cmp(&(
                Reverse(b.units),
                Reverse(b.payable),
                &b.account,
            ))
        });
        Self {
            window: Window {
                available: true,
                receipts,
                receipt_limit: profile.receipt_window().saturating_sub(1),
                total_units,
                next_finder_units: record.current_units,
                accounts,
            },
            share_difficulty: record.difficulty,
            pool_gps: rates.as_ref().and_then(|rates| rates.pool),
            uncle_rate_pct: (receipts > 0).then(|| percent(uncles as f64, receipts as f64)),
            avg_share_interval_secs: rates.map(|rates| rates.interval),
        }
    }
}

struct WindowRates {
    pool: Option<f64>,
    interval: f64,
    accounts: BTreeMap<Point, f64>,
}

impl WindowRates {
    fn calculate(
        record: &PayoutRecord,
        profile: &Profile,
        store: &Snapshot,
        chain: &Chain,
    ) -> Option<Self> {
        let primaries = record.receipts.iter().filter(|row| row.class == 0).count();
        if primaries < 2 {
            return None;
        }
        let mut samples = BTreeMap::<Point, f64>::new();
        let mut measured = 0;
        let mut earliest = i64::MAX;
        let mut latest = i64::MIN;
        for receipt in &record.receipts {
            let primary = receipt.class == 0;
            let Ok(work) = read_work(store, chain, profile, receipt.work_id) else {
                if primary {
                    return None;
                }
                continue;
            };
            if primary {
                let timestamp = work.header.timestamp.timestamp();
                earliest = earliest.min(timestamp);
                latest = latest.max(timestamp);
            }
            let weight = graph_weight(work.header.height, work.header.pow.edge_bits());
            if weight == 0 {
                continue;
            }
            *samples.entry(receipt.account).or_default() +=
                receipt.difficulty as f64 / weight as f64 * f64::from(profile.proof_size());
            measured += 1;
        }
        if earliest >= latest {
            return None;
        }
        let interval = latest.abs_diff(earliest) as f64 / (primaries - 1) as f64;
        // Count one mean interval per primary for the exposure of all work, including uncles.
        let exposure = interval * primaries as f64;
        let mut rates = Self {
            pool: None,
            interval,
            accounts: BTreeMap::new(),
        };
        if measured == record.receipts.len() {
            rates.pool = Some(samples.values().sum::<f64>() / exposure);
            rates.accounts = samples
                .into_iter()
                .map(|(owner, graphs)| (owner, graphs / exposure))
                .collect();
        }
        Some(rates)
    }
}

fn percent(part: f64, total: f64) -> f64 {
    if total > 0.0 {
        100.0 * part / total
    } else {
        0.0
    }
}

fn network_name(network: ChainTypes) -> &'static str {
    match network {
        ChainTypes::Mainnet => "mainnet",
        ChainTypes::Testnet => "testnet",
        ChainTypes::AutomatedTesting => "automated-testing",
        ChainTypes::UserTesting => "user-testing",
    }
}

pub(crate) struct Reader {
    pub(super) chain: Arc<Chain>,
    pub(super) profile: Profile,
    source: SnapshotReader,
    limits: Limits,
    cancel: Arc<AtomicBool>,
}

impl Reader {
    pub(super) fn new(node: &Node) -> Self {
        Self {
            chain: node.chain.clone(),
            profile: node.profile.clone(),
            source: node.store.reader(),
            limits: node.limits.clone(),
            cancel: node.cancel.clone(),
        }
    }

    fn view(&self) -> Result<View<'_>> {
        View::pin(&self.chain, self.profile.clone(), crate::unix_now_i64())
    }

    fn validator<'a, 'v>(
        &self,
        store: &'a Snapshot,
        view: &'a View<'v>,
        state: &'a mut EvalState,
    ) -> Validator<'a, 'v, Snapshot> {
        Validator::bounded(store, view, self.limits.clone(), self.cancel.clone(), state)
    }
}

pub(super) struct Refresher {
    pub(super) reader: Arc<Reader>,
    published: Arc<RwLock<Published>>,
    native_sync: Arc<SyncState>,
    last: Option<(Anchor, Parent, WindowMetrics)>,
}

impl Refresher {
    pub(super) fn new(node: &Mutex<Node>) -> Result<Self> {
        let node = node.lock().map_err(|_| Error::Invalid("node poisoned"))?;
        Ok(Self {
            reader: Arc::new(Reader::new(&node)),
            published: node.published.clone(),
            native_sync: node.native_sync.clone(),
            last: None,
        })
    }

    pub(super) fn snapshot(&mut self, node: &Mutex<Node>, status: &Status) -> Result<HotCache> {
        let status = status.snapshot()?;
        let health = Health {
            state: status.state,
            native_syncing: status.native_syncing,
            native_sync_status: status.native_sync_status,
            pool_recovering: status.pool_recovering,
            native_peers: status.native_peer_count,
            pool_peers: status.pool_peer_count,
        };
        let (revision, can_plan) = {
            let published = self
                .published
                .read()
                .map_err(|_| Error::Invalid("publication snapshot poisoned"))?;
            (
                published.revision.clone(),
                !health.native_syncing && !self.native_sync.is_syncing() && !published.recovering,
            )
        };
        let reader = &self.reader;
        let profile = &reader.profile;
        let view = reader.view().ok();
        let head = view.as_ref().map(|view| &view.head);
        let next_target = view
            .as_ref()
            .and_then(|view| view.target(&view.head).ok())
            .map(|target| target.difficulty.to_num());
        let head_header = view.as_ref().and_then(|view| view.anchor(&view.head).ok());
        let canonical = head.is_some_and(|head| {
            reader
                .chain
                .get_header_by_height(head.height)
                .is_ok_and(|header| native::hash_bytes(header.hash()) == head.hash)
        });

        let mut metrics = None;
        let mut selected_tip = None;
        if let Some((view, revision)) = view
            .as_ref()
            .zip(revision.as_ref())
            .filter(|(view, revision)| view.head == revision.anchor)
        {
            let parent = revision.tip.map_or(Parent::Root, Parent::Receipt);
            if can_plan
                && self
                    .last
                    .as_ref()
                    .is_none_or(|(head, old, _)| *head != view.head || *old != parent)
            {
                // Warm facts speed up a new plan. A busy node can leave the
                // refresher to evaluate against its own read snapshot.
                let facts = node
                    .try_lock()
                    .ok()
                    .and_then(|node| node.verified_facts(&view.head).cloned());
                let plan = (|| {
                    let store = reader.source.open()?;
                    let mut state = EvalState::default();
                    let mut validator = reader.validator(&store, view, &mut state);
                    if let Some(facts) = &facts {
                        validator.seed(facts);
                    }
                    let plan = validator.plan(&parent, &view.head, 0)?;
                    view.check()?;
                    Ok::<_, Error>(WindowMetrics::calculate(
                        &plan.record,
                        profile,
                        &store,
                        &reader.chain,
                    ))
                })();
                self.last = plan
                    .ok()
                    .map(|metrics| (view.head.clone(), parent, metrics));
            }
            if self
                .published
                .read()
                .map_err(|_| Error::Invalid("publication snapshot poisoned"))?
                .selects(revision)
                && view.check().is_ok()
            {
                selected_tip = revision.tip;
                if can_plan && !self.native_sync.is_syncing() {
                    metrics = self.last.as_ref().map(|(_, _, metrics)| metrics);
                }
            }
        }
        let weight = head
            .map(|head| graph_weight(head.height.saturating_add(1), profile.edge_bits()))
            .filter(|&weight| weight > 0);
        let share_difficulty = metrics.map(|metrics| metrics.share_difficulty);
        let share_graphs = share_difficulty.zip(weight).map(|(assigned, weight)| {
            assigned as f64 / weight as f64 * f64::from(profile.proof_size())
        });
        let grin_gps = next_target.zip(weight).map(|(native, weight)| {
            f64::from(profile.proof_size()) * (native as f64 / weight as f64) / BLOCK_TIME_SEC as f64
        });
        let pool_gps = metrics.and_then(|metrics| metrics.pool_gps);
        let pool = Pool {
            name: status.pool_name,
            pool_id: status.pool_id,
            network: network_name(profile.network),
            subsidy: profile.subsidy(),
            tip_id: selected_tip.map(|tip| hex(&tip)),
            share_difficulty,
            share_graphs,
            grin_height: head.map(|head| head.height),
            grin_hash: head.map(|head| hex(&head.hash)),
            grin_prev_hash: head_header.map(|header| hex(header.prev_hash.as_bytes())),
            grin_canonical_head: canonical,
            grin_difficulty: next_target,
            pool_gps,
            grin_gps,
            network_pct: pool_gps
                .zip(grin_gps)
                .map(|(pool, grin)| percent(pool, grin)),
            uncle_rate_pct: metrics.and_then(|metrics| metrics.uncle_rate_pct),
            avg_share_interval_secs: metrics.and_then(|metrics| metrics.avg_share_interval_secs),
        };
        let unavailable = Window::unavailable(profile);
        HotCache::new(
            health,
            pool,
            metrics.map_or(&unavailable, |metrics| &metrics.window),
        )
    }
}

fn read_work(store: &Snapshot, chain: &Chain, profile: &Profile, id: Id) -> Result<Work> {
    let core: Core = decode(&store.read(Key::new(Kind::Core, id))?)?;
    let job = core.job;
    let header = native::parse(&core.header.0)?;
    native::check_work_proof_shape(&header, profile)?;
    // A retained share may reference a fork. Use its own parent header to read
    // the per-block target encoded in the two cumulative difficulties.
    let parent = chain
        .get_block_header(&header.prev_hash)
        .map_err(|error| Error::NativeUnavailable(error.to_string()))?;
    let native_target = header
        .total_difficulty()
        .to_num()
        .checked_sub(parent.total_difficulty().to_num())
        .filter(|&target| target != 0)
        .ok_or(Error::Invalid("native target"))?;
    let binding_job = native::binding_job(codec::id(&job)?, &core.signature);
    Ok(Work {
        id,
        job,
        header,
        native_target,
        binding_job,
        bind_nonce: core.bind_nonce,
    })
}

fn work_fees(store: &Snapshot, chain: &Chain, work: &Work, is_block: bool) -> Result<Option<u64>> {
    match store.read(Key::new(Kind::RewardAppend, work.job.reward_append)) {
        Ok(bytes) => decode::<RewardAppend>(&bytes)?.hidden_fees().map(Some),
        Err(Error::Unavailable(_)) => Ok(is_block
            .then(|| chain.get_block(&work.header.hash()).ok())
            .flatten()
            .map(|block| block.body.fee())),
        Err(error) => Err(error),
    }
}

#[derive(Serialize)]
pub(super) struct Share {
    work_id: String,
    parent_id: Option<String>,
    uncles: Vec<String>,
    anchor_height: u64,
    anchor_hash: String,
    timestamp: i64,
    share_difficulty: u64,
    grin_difficulty: u64,
    account: String,
    is_block: bool,
    grin_hash: String,
    fees: Option<u64>,
}

pub(super) fn share(reader: &Reader, id: Id) -> Result<Option<Share>> {
    let store = reader.source.open()?;
    let work = match read_work(&store, &reader.chain, &reader.profile, id) {
        Ok(work) => work,
        Err(Error::Unavailable(_)) => return Ok(None),
        Err(error) => return Err(error),
    };
    let job = &work.job;
    let is_block = work.meets_native_target();
    Ok(Some(Share {
        work_id: hex(&id),
        parent_id: match job.parent {
            Parent::Root => None,
            Parent::Receipt(id) => Some(hex(&id)),
        },
        uncles: job.uncles.0.iter().map(|id| hex(id)).collect(),
        anchor_height: job.anchor.height,
        anchor_hash: hex(&job.anchor.hash),
        timestamp: work.header.timestamp.timestamp(),
        share_difficulty: job.difficulty,
        grin_difficulty: work.native_target,
        account: hex(&job.account),
        is_block,
        grin_hash: hex(work.header.hash().as_bytes()),
        fees: work_fees(&store, &reader.chain, &work, is_block)?,
    }))
}

#[derive(Serialize)]
pub(super) struct Payouts {
    work_id: String,
    fees: u64,
    total_reward: u64,
    winners_count: u32,
    payouts: Vec<PayoutRow>,
}

#[derive(Serialize)]
struct PayoutRow {
    row_index: u32,
    account: String,
    payable: u64,
    forfeited: u64,
    verdict_code: u8,
    verdict_reason: String,
}

pub(super) fn payouts(reader: &Reader, id: Id) -> Result<Option<Payouts>> {
    let store = reader.source.open()?;
    let work = match read_work(&store, &reader.chain, &reader.profile, id) {
        Ok(work) if work.meets_native_target() => work,
        Ok(_)
        | Err(Error::Unavailable(_) | Error::NativeUnavailable(_) | Error::CandidateRejected(_)) => {
            return Ok(None);
        }
        Err(error) => return Err(error),
    };
    let Some(known_fees) = work_fees(&store, &reader.chain, &work, true)? else {
        return Ok(None);
    };
    let job = &work.job;
    let plan = (|| {
        let view = reader.view()?;
        let plan = reader
            .validator(&store, &view, &mut EvalState::default())
            .plan(&job.parent, &job.anchor, 0)?;
        view.check()?;
        Ok::<_, Error>(plan)
    })();
    let plan = match plan {
        Ok(plan) if plan.record.difficulty == job.difficulty => plan,
        _ => return Ok(None),
    };

    let Some(total_reward) = reader.profile.subsidy().checked_add(known_fees) else {
        return Ok(None);
    };
    let mut payouts = vec![PayoutRow {
        row_index: 0,
        account: hex(&job.account),
        payable: 0,
        forfeited: 0,
        verdict_code: CouponVerdict::Payable as u8,
        verdict_reason: "finder reward".into(),
    }];
    let mut winners = BTreeSet::from([job.account]);
    let mut paid = 0;
    for account in &plan.record.accounts {
        let address = hex(&account.account);
        for outcome in &account.outcomes {
            let payable = outcome.verdict == CouponVerdict::Payable;
            if payable {
                if account.account == job.account {
                    continue;
                }
                paid += outcome.value;
                winners.insert(account.account);
            }
            let row = Row::from(outcome);
            payouts.push(PayoutRow {
                row_index: payouts.len() as u32,
                account: address.clone(),
                payable: if payable { row.value } else { 0 },
                forfeited: if payable { 0 } else { row.value },
                verdict_code: row.code,
                verdict_reason: row.reason,
            });
        }
    }
    let Some(finder_value) = total_reward.checked_sub(paid) else {
        return Ok(None);
    };
    payouts[0].payable = finder_value;
    Ok(Some(Payouts {
        work_id: hex(&id),
        fees: known_fees,
        total_reward,
        winners_count: winners.len() as u32,
        payouts,
    }))
}

#[derive(Serialize)]
pub(super) struct Headers {
    headers: Vec<Header>,
}

#[derive(Serialize)]
struct Header {
    height: u64,
    hash: String,
}

pub(super) fn headers(chain: &Chain, from: u64, to: u64) -> Result<Headers> {
    let unavailable = |error: grin_chain::Error| Error::NativeUnavailable(error.to_string());
    let tip = chain.header_head().map_err(unavailable)?;
    let to = to.min(tip.height);
    if from > to {
        return Ok(Headers {
            headers: Vec::new(),
        });
    }
    // Pin the range at its upper header and follow only that header's fork.
    let mut header = if to == tip.height {
        chain.get_block_header(&tip.last_block_h)
    } else {
        chain.get_header_by_height(to)
    }
    .map_err(unavailable)?;
    let mut headers = Vec::new();
    for height in (from..=to).rev() {
        if header.height != height {
            return Err(Error::Invalid("native header height"));
        }
        headers.push(Header {
            height,
            hash: hex(header.hash().as_bytes()),
        });
        if height > from {
            header = chain.get_previous_header(&header).map_err(unavailable)?;
        }
    }
    headers.reverse();
    Ok(Headers { headers })
}
