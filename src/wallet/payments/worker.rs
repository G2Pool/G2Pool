use super::{direct::wallet_head, DaemonPayments, WithdrawalResult};
use crate::{Error, Result};
use std::{
    sync::{
        atomic::{AtomicBool, Ordering},
        mpsc, Arc, Mutex, RwLock,
    },
    thread::{self, JoinHandle},
    time::{Duration, Instant},
};

pub enum WorkerAction {
    Resume,
    Estimate(Option<u64>),
    Offer {
        amount: u64,
        amount_includes_fee: bool,
        expected_fee: Option<u64>,
    },
    Finalize(String),
    Cancel(Option<String>),
}
struct Request {
    action: WorkerAction,
    reply: mpsc::SyncSender<Result<WithdrawalResult>>,
}
pub struct PaymentWorker {
    send: mpsc::SyncSender<Request>,
    active: Mutex<()>,
    snapshot: Arc<RwLock<crate::status::runtime::WalletSnapshot>>,
}
impl PaymentWorker {
    pub fn new(
        payments: Arc<DaemonPayments>,
        native: &grin_servers::Server,
        profile: [u8; 32],
        stop: Arc<AtomicBool>,
    ) -> Result<(Arc<Self>, JoinHandle<Result<()>>)> {
        let chain = native.chain.clone();
        let sync = native.sync_state.clone();
        let kind = native.config.chain_type;
        let (send, receive) = mpsc::sync_channel(1);
        let snapshot = Arc::new(RwLock::new(payments.status_snapshot(
            profile,
            "refreshing",
            None,
        )?));
        let worker = Arc::new(Self {
            send,
            active: Mutex::new(()),
            snapshot: snapshot.clone(),
        });
        let handle = thread::spawn(move || {
            grin_core::global::set_local_chain_type(kind);
            run(payments, (chain, sync), profile, receive, snapshot, stop).map_err(|error| {
                crate::Error::NativeUnavailable(format!("payment service: {error}"))
            })
        });
        Ok((worker, handle))
    }
    pub fn call(&self, action: WorkerAction) -> Result<WithdrawalResult> {
        let _active = if matches!(action, WorkerAction::Cancel(_)) {
            self.active
                .lock()
                .map_err(|_| Error::Invalid("withdrawal service poisoned"))?
        } else {
            self.active
                .try_lock()
                .map_err(|_| Error::Invalid("withdrawal service is busy"))?
        };
        self.exchange(action)
    }
    fn exchange(&self, action: WorkerAction) -> Result<WithdrawalResult> {
        let (reply, result) = mpsc::sync_channel(1);
        self.send
            .send(Request { action, reply })
            .map_err(|_| Error::Invalid("payment worker stopped"))?;
        result
            .recv()
            .map_err(|_| Error::Invalid("payment worker stopped"))?
    }
    pub fn snapshot(&self) -> Result<crate::status::runtime::WalletSnapshot> {
        Ok(self
            .snapshot
            .read()
            .map_err(|_| Error::Invalid("wallet status poisoned"))?
            .clone())
    }
}
fn run(
    payments: Arc<DaemonPayments>,
    (chain, sync): (Arc<grin_chain::Chain>, Arc<grin_chain::SyncState>),
    profile: [u8; 32],
    receive: mpsc::Receiver<Request>,
    snapshot: Arc<RwLock<crate::status::runtime::WalletSnapshot>>,
    stop: Arc<AtomicBool>,
) -> Result<()> {
    let mut last_head = None;
    let mut last_recovering = payments.catalogue_recovery_pending();
    let mut refresh_retry = Instant::now();
    let mut rebroadcast_retry = None;
    let mut last_failure = None;
    let publish =
        |state: &str, error: Option<String>, last_failure: &mut Option<String>| -> Result<()> {
            let status = payments.status_snapshot(profile, state, error.clone())?;
            if let Some(error) = &error {
                if last_failure.as_ref() != Some(error) {
                    log::warn!("wallet service: {error}");
                }
                *last_failure = Some(error.clone());
            } else if matches!(status.state.as_str(), "ready" | "recovering") {
                *last_failure = None;
            }
            *snapshot
                .write()
                .map_err(|_| Error::Invalid("wallet status poisoned"))? = status;
            Ok(())
        };
    while !stop.load(Ordering::Acquire) {
        let head = if sync.is_syncing() {
            None
        } else {
            wallet_head(&chain).ok().map(|tip| tip.last_block_h)
        };
        let now = Instant::now();
        let refreshed = if head.is_none() {
            if last_head.is_some() {
                publish("refreshing", None, &mut last_failure)?;
            }
            last_head = None;
            rebroadcast_retry = None;
            false
        } else if head != last_head && now >= refresh_retry {
            last_head = None;
            publish("refreshing", None, &mut last_failure)?;
            match payments.refresh(&chain) {
                Ok(()) => true,
                Err(error) => {
                    publish("unavailable", Some(error.to_string()), &mut last_failure)?;
                    refresh_retry = Instant::now() + Duration::from_secs(1);
                    false
                }
            }
        } else {
            false
        };
        let retry_due = head.is_some()
            && head == last_head
            && rebroadcast_retry.is_some_and(|retry| now >= retry);
        let same_head = || {
            !sync.is_syncing()
                && wallet_head(&chain).is_ok_and(|tip| Some(tip.last_block_h) == head)
        };
        if (refreshed || retry_due) && !stop.load(Ordering::Acquire) && same_head() {
            let failure = payments.rebroadcast().err();
            rebroadcast_retry = failure
                .as_ref()
                .filter(|(_, retry)| *retry)
                .map(|_| Instant::now() + Duration::from_secs(5));
            if same_head() {
                publish(
                    "ready",
                    failure.map(|(error, _)| format!("transaction rebroadcast: {error}")),
                    &mut last_failure,
                )?;
                last_head = head;
                last_recovering = payments.catalogue_recovery_pending();
            }
        } else if head.is_some()
            && head == last_head
            && payments.catalogue_recovery_pending() != last_recovering
            && !stop.load(Ordering::Acquire)
        {
            publish("ready", last_failure.clone(), &mut last_failure)?;
            last_recovering = payments.catalogue_recovery_pending();
        }
        match receive.recv_timeout(Duration::from_secs(1)) {
            Ok(request) => {
                let mutating = matches!(
                    request.action,
                    WorkerAction::Estimate(_)
                        | WorkerAction::Offer { .. }
                        | WorkerAction::Finalize(_)
                        | WorkerAction::Cancel(_)
                );
                let recheck_rebroadcast = matches!(
                    request.action,
                    WorkerAction::Finalize(_) | WorkerAction::Resume
                );
                let result = (|| {
                    if !matches!(request.action, WorkerAction::Cancel(_)) {
                        if sync.is_syncing() {
                            return Err(Error::Invalid("Grin node is synchronizing"));
                        }
                        wallet_head(&chain)?;
                    }
                    match request.action {
                        WorkerAction::Resume => payments.resume(),
                        WorkerAction::Estimate(amount) => payments.estimate(amount),
                        WorkerAction::Offer {
                            amount,
                            amount_includes_fee,
                            expected_fee,
                        } => payments.offer(amount, amount_includes_fee, expected_fee),
                        WorkerAction::Finalize(slatepack) => payments.finalize(&slatepack),
                        WorkerAction::Cancel(expected_id) => {
                            payments.cancel(expected_id.as_deref()).map(|cancelled| {
                                if cancelled {
                                    WithdrawalResult::Cancelled
                                } else {
                                    WithdrawalResult::NoPendingWithdrawal
                                }
                            })
                        }
                    }
                })();
                if mutating
                    || matches!(
                        &result,
                        Ok(WithdrawalResult::AwaitingResponse { .. }
                            | WithdrawalResult::Completed
                            | WithdrawalResult::Cancelled)
                    )
                {
                    if last_head.is_some() {
                        if recheck_rebroadcast
                            || rebroadcast_retry.is_some()
                            || last_failure.is_some()
                        {
                            rebroadcast_retry = Some(Instant::now());
                        }
                        publish("ready", last_failure.clone(), &mut last_failure)?;
                    } else {
                        publish("refreshing", None, &mut last_failure)?;
                        rebroadcast_retry = None;
                    }
                }
                let _ = request.reply.send(result);
            }
            Err(mpsc::RecvTimeoutError::Disconnected) => break,
            Err(mpsc::RecvTimeoutError::Timeout) => {}
        }
    }
    Ok(())
}
