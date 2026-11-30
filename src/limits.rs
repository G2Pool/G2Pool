use crate::{Error, Result};
use std::{
    sync::{
        atomic::{AtomicBool, Ordering},
        Arc,
    },
    time::{Duration, Instant},
};
use tokio::sync::{OwnedSemaphorePermit, Semaphore};

pub(crate) struct PeerWork {
    reserved: Arc<Semaphore>,
    shared: Arc<Semaphore>,
}
impl PeerWork {
    pub(crate) fn new() -> Self {
        Self {
            reserved: Arc::new(Semaphore::new(1)),
            shared: Arc::new(Semaphore::new(1)),
        }
    }
    pub(crate) fn acquire(&self) -> Option<OwnedSemaphorePermit> {
        self.reserved
            .clone()
            .try_acquire_owned()
            .ok()
            .or_else(|| self.acquire_probe())
    }
    pub(crate) fn acquire_probe(&self) -> Option<OwnedSemaphorePermit> {
        self.shared.clone().try_acquire_owned().ok()
    }
}

#[derive(Debug, Clone)]
pub struct Limits {
    pub duration: Duration,
}
impl Default for Limits {
    fn default() -> Self {
        Self {
            duration: Duration::from_secs(30),
        }
    }
}

pub struct Budget {
    duration: Duration,
    deadline: Instant,
    cancel: Arc<AtomicBool>,
}
impl Budget {
    pub fn new(limits: Limits, cancel: Arc<AtomicBool>) -> Self {
        let mut budget = Self {
            duration: limits.duration,
            deadline: Instant::now(),
            cancel,
        };
        budget.resume();
        budget
    }
    pub(crate) fn resume(&mut self) {
        self.deadline = Instant::now()
            .checked_add(self.duration)
            .unwrap_or_else(Instant::now);
    }
    pub fn check(&self) -> Result<()> {
        if self.cancel.load(Ordering::Acquire) {
            return Err(Error::Cancelled);
        }
        if Instant::now() >= self.deadline {
            return Err(Error::EvaluationTime);
        }
        Ok(())
    }
}
