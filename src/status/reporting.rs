use crate::{mining::stratum::Mining, status::runtime::Status, wallet::payments::PaymentWorker};
use grin_util::{Mutex, RwLock};
use log::{Level, LevelFilter, Log, Metadata, Record};
use std::{
    collections::{BTreeMap, VecDeque},
    sync::Arc,
    time::Instant,
};

#[derive(Clone)]
#[cfg_attr(not(feature = "tui"), allow(dead_code))]
pub(crate) struct Sources {
    pub node: Status,
    pub wallet: Arc<PaymentWorker>,
    pub mining: Arc<Mining>,
}

#[derive(Clone)]
#[cfg_attr(not(feature = "tui"), allow(dead_code))]
pub(crate) struct Condition {
    pub message: String,
    pub since: Instant,
}

#[derive(Clone)]
#[cfg_attr(not(feature = "tui"), allow(dead_code))]
pub(crate) struct Event {
    pub time: chrono::DateTime<chrono::Local>,
    pub level: Level,
    pub source: String,
    pub message: String,
}

pub(crate) struct Reporting {
    pub phase: RwLock<&'static str>,
    pub sources: RwLock<Option<Sources>>,
    pub conditions: Mutex<BTreeMap<&'static str, Condition>>,
    #[cfg_attr(not(feature = "tui"), allow(dead_code))]
    pub events: Arc<Mutex<VecDeque<Event>>>,
}

impl Reporting {
    pub fn new(interactive: bool) -> crate::Result<Self> {
        let events = Arc::new(Mutex::new(VecDeque::new()));
        let filter = LogFilter::parse(&std::env::var("RUST_LOG").unwrap_or_default());
        let max_level = filter.max_level();
        log::set_boxed_logger(Box::new(Logger {
            events: events.clone(),
            interactive,
            filter,
        }))
        .map_err(|_| crate::Error::Invalid("logger already initialized"))?;
        log::set_max_level(max_level);
        Ok(Self {
            phase: RwLock::new("Starting G2Pool"),
            sources: RwLock::new(None),
            conditions: Mutex::new(BTreeMap::new()),
            events,
        })
    }

    pub fn phase(&self, phase: &'static str) {
        *self.phase.write() = phase;
        log::info!("{phase}");
    }

    pub fn condition(&self, component: &'static str, message: Option<String>) -> bool {
        let mut conditions = self.conditions.lock();
        match message {
            Some(message) => {
                if conditions
                    .get(component)
                    .is_some_and(|old| old.message == message)
                {
                    return false;
                }
                conditions.insert(
                    component,
                    Condition {
                        message,
                        since: Instant::now(),
                    },
                );
                true
            }
            None => conditions.remove(component).is_some(),
        }
    }

    pub fn conditions_snapshot(&self) -> Vec<crate::status::runtime::ConditionSnapshot> {
        let conditions = self.conditions.lock();
        let now = Instant::now();
        conditions
            .iter()
            .map(|(component, condition)| crate::status::runtime::ConditionSnapshot {
                component: (*component).to_owned(),
                message: condition.message.clone(),
                secs: now.duration_since(condition.since).as_secs(),
            })
            .collect()
    }
}

struct LogFilter {
    default: LevelFilter,
    targets: BTreeMap<String, LevelFilter>,
}

impl LogFilter {
    fn parse(spec: &str) -> Self {
        let mut default = None;
        let mut targets = BTreeMap::new();
        for directive in spec.split(',').map(str::trim) {
            if let Some((target, level)) = directive.split_once('=') {
                let target = target.trim();
                let Ok(level) = level.trim().parse() else {
                    continue;
                };
                if !target.is_empty() && !target.contains(char::is_whitespace) {
                    targets.insert(target.to_owned(), level);
                }
            } else if let Ok(level) = directive.parse() {
                default = Some(level);
            }
        }
        if default.is_none() {
            targets.entry("g2pool".to_owned()).or_insert(LevelFilter::Info);
        }
        Self {
            default: default.unwrap_or(LevelFilter::Warn),
            targets,
        }
    }

    fn level(&self, target: &str) -> LevelFilter {
        self.targets
            .iter()
            .filter(|(prefix, _)| {
                target
                    .strip_prefix(prefix.as_str())
                    .is_some_and(|rest| rest.is_empty() || rest.starts_with("::"))
            })
            .max_by_key(|(prefix, _)| prefix.len())
            .map_or(self.default, |(_, level)| *level)
    }

    fn max_level(&self) -> LevelFilter {
        self.targets
            .values()
            .copied()
            .fold(self.default, std::cmp::max)
    }
}

struct Logger {
    events: Arc<Mutex<VecDeque<Event>>>,
    interactive: bool,
    filter: LogFilter,
}

impl Log for Logger {
    fn enabled(&self, metadata: &Metadata<'_>) -> bool {
        metadata.level() <= self.filter.level(metadata.target())
    }

    fn log(&self, record: &Record<'_>) {
        if !self.enabled(record.metadata()) {
            return;
        }
        let time = chrono::Local::now();
        let message = record.args().to_string();
        if self.interactive {
            let clean = |text: &str| {
                text.chars()
                    .take(2048)
                    .map(|c| if c.is_control() { ' ' } else { c })
                    .collect()
            };
            let mut events = self.events.lock();
            if events.len() == 200 {
                events.pop_front();
            }
            events.push_back(Event {
                time,
                level: record.level(),
                source: clean(record.target()),
                message: clean(&message),
            });
            return;
        }
        eprintln!(
            "{} {} {}: {}",
            time.format("%H:%M:%S"),
            record.level(),
            record.target(),
            message
        );
    }

    fn flush(&self) {}
}

#[cfg(test)]
#[path = "reporting_tests.rs"]
mod tests;
