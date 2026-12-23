use crate::{
    daemon::Config,
    status::{
        self,
        reporting::Reporting,
        runtime::{MiningSnapshot, StratumSnapshot},
    },
    wallet::payments::WithdrawalResult,
    Error, Result,
};
use crossterm::{
    event::{
        self, DisableBracketedPaste, EnableBracketedPaste, Event, KeyCode, KeyEventKind,
        KeyModifiers,
    },
    execute,
};
use std::{
    sync::atomic::{AtomicBool, Ordering},
    time::{Duration, Instant},
};

const TABS: [&str; 4] = ["Pool", "Workers", "Wallet", "Events"];
const WORKERS_TAB: usize = 1;
const WALLET_TAB: usize = 2;
const EVENTS_TAB: usize = 3;
mod render;
mod withdrawal;

struct Snapshot {
    node: std::result::Result<status::runtime::Snapshot, String>,
    wallet: std::result::Result<status::runtime::WalletSnapshot, String>,
    mining: MiningSnapshot,
    stratum: StratumSnapshot,
}

impl Snapshot {
    fn pending_withdrawal(&self) -> Option<&crate::wallet::payments::Withdrawal> {
        self.wallet.as_ref().ok()?.withdrawal.as_ref()
    }
}

struct Screen {
    snapshot: Option<Snapshot>,
    tab: usize,
    scroll: (u16, u16),
    events_follow: bool,
    withdrawal: withdrawal::Panel,
}

impl Screen {
    fn select_tab(&mut self, tab: usize) {
        self.tab = tab;
        self.scroll = (0, 0);
        self.events_follow = true;
    }

    fn handle_navigation(&mut self, code: KeyCode) {
        match code {
            KeyCode::Tab => self.select_tab((self.tab + 1) % TABS.len()),
            KeyCode::BackTab => self.select_tab((self.tab + TABS.len() - 1) % TABS.len()),
            KeyCode::Char(c @ '1'..='4') => self.select_tab(c as usize - '1' as usize),
            KeyCode::Up => {
                self.scroll.0 = self.scroll.0.saturating_sub(1);
                if self.tab == EVENTS_TAB {
                    self.events_follow = false;
                }
            }
            KeyCode::Down => self.scroll.0 = self.scroll.0.saturating_add(1),
            KeyCode::Left => self.scroll.1 = self.scroll.1.saturating_sub(4),
            KeyCode::Right => self.scroll.1 = self.scroll.1.saturating_add(4),
            KeyCode::PageUp => {
                self.scroll.0 = self.scroll.0.saturating_sub(10);
                if self.tab == EVENTS_TAB {
                    self.events_follow = false;
                }
            }
            KeyCode::PageDown => self.scroll.0 = self.scroll.0.saturating_add(10),
            KeyCode::Home => {
                self.scroll = (0, 0);
                if self.tab == EVENTS_TAB {
                    self.events_follow = false;
                }
            }
            KeyCode::End => {
                self.scroll.0 = u16::MAX;
                if self.tab == EVENTS_TAB {
                    self.events_follow = true;
                }
            }
            _ => {}
        }
    }
}

pub(crate) fn run(
    config: &Config,
    reporting: &Reporting,
    stop: &AtomicBool,
    shutdown: impl Fn(),
    finished: impl Fn() -> bool,
) -> Result<()> {
    let mut screen = Screen {
        snapshot: None,
        tab: 0,
        scroll: (0, 0),
        events_follow: true,
        withdrawal: withdrawal::Panel::default(),
    };
    let mut next = Instant::now();
    ratatui::run(|terminal| {
        struct Paste;
        impl Drop for Paste {
            fn drop(&mut self) {
                let _ = execute!(std::io::stdout(), DisableBracketedPaste);
            }
        }
        execute!(std::io::stdout(), EnableBracketedPaste)?;
        let _paste = Paste;
        std::thread::scope(|scope| {
            struct Shutdown<F: Fn()>(F);
            impl<F: Fn()> Drop for Shutdown<F> {
                fn drop(&mut self) {
                    (self.0)();
                }
            }
            let _shutdown = Shutdown(&shutdown);
            let mut pending: Option<std::thread::ScopedJoinHandle<'_, Result<WithdrawalResult>>> =
                None;
            let mut dirty = true;
            let mut last_event: Option<(chrono::DateTime<chrono::Local>, usize)> = None;
            while !finished() {
                if pending.as_ref().is_some_and(|worker| worker.is_finished()) {
                    let result = pending.take().unwrap().join().unwrap_or_else(|_| {
                        Err(Error::Message("withdrawal request panicked".into()))
                    });
                    screen.withdrawal.complete(result);
                    next = Instant::now();
                    dirty = true;
                }
                if Instant::now() >= next {
                    let sources = reporting
                        .sources
                        .read()
                        .unwrap_or_else(|e| e.into_inner())
                        .clone();
                    screen.snapshot = sources.map(|sources| Snapshot {
                        node: sources.node.snapshot().map_err(|error| error.to_string()),
                        wallet: sources.wallet.snapshot().map_err(|error| error.to_string()),
                        mining: sources.mining.status(),
                        stratum: sources.mining.telemetry().snapshot(),
                    });
                    screen.withdrawal.sync_pending(
                        screen
                            .snapshot
                            .as_ref()
                            .and_then(Snapshot::pending_withdrawal),
                    );
                    next = Instant::now() + Duration::from_secs(1);
                    dirty = true;
                }
                if screen.tab == EVENTS_TAB {
                    let latest_event = {
                        let events = reporting.events.lock().unwrap_or_else(|e| e.into_inner());
                        events.back().map(|event| (event.time, events.len()))
                    };
                    if latest_event != last_event {
                        last_event = latest_event;
                        dirty = true;
                    }
                }
                if dirty {
                    terminal.draw(|frame| {
                        screen.draw(frame, config, reporting, stop.load(Ordering::Acquire))
                    })?;
                    dirty = false;
                }
                if event::poll(Duration::from_millis(200))? {
                    let event = event::read()?;
                    if matches!(&event, Event::Key(key) if key.kind == KeyEventKind::Release) {
                        continue;
                    }
                    dirty = true;
                    if matches!(&event, Event::Key(key) if key.code == KeyCode::Char('c') && key.modifiers.contains(KeyModifiers::CONTROL))
                    {
                        shutdown();
                        continue;
                    }
                    if stop.load(Ordering::Acquire) {
                        continue;
                    }
                    let editing = screen.tab == WALLET_TAB && screen.withdrawal.editing();
                    if screen.tab == WALLET_TAB {
                        let withdrawal = screen
                            .snapshot
                            .as_ref()
                            .and_then(Snapshot::pending_withdrawal);
                        if let Some(action) = screen.withdrawal.event(&event, withdrawal) {
                            let sources = reporting
                                .sources
                                .read()
                                .unwrap_or_else(|e| e.into_inner())
                                .clone();
                            if let Some(sources) = sources {
                                pending = Some(scope.spawn(move || sources.wallet.call(action)));
                                screen.withdrawal.busy = true;
                            } else {
                                screen.withdrawal.complete(Err(Error::Message(
                                    "Wallet service is starting".into(),
                                )));
                            }
                        }
                    }
                    if editing {
                        continue;
                    }
                    if let Event::Key(key) = event {
                        if key.code == KeyCode::Char('q') {
                            shutdown();
                        } else {
                            screen.handle_navigation(key.code);
                        }
                    }
                }
            }
            Ok(())
        })
    })
}

#[cfg(test)]
#[path = "mod_tests.rs"]
mod tests;
