use super::*;
use crate::status::reporting::Event as LogEvent;
use grin_util::{Mutex, RwLock};
use ratatui::{backend::TestBackend, Terminal};
use std::{
    collections::{BTreeMap, VecDeque},
    sync::Arc,
};

fn reporting() -> Reporting {
    Reporting {
        phase: RwLock::new("Starting G2Pool"),
        sources: RwLock::new(None),
        conditions: Mutex::new(BTreeMap::new()),
        events: Arc::new(Mutex::new(VecDeque::new())),
    }
}

fn screen() -> Screen {
    Screen {
        snapshot: Some(Snapshot {
            node: Ok(status::runtime::Snapshot {
                pool_name: "Alpha".into(),
                pool_id: "ab".repeat(32),
                updated_at: crate::unix_now_i64(),
                state: "disconnected".into(),
                native_height: 10,
                native_head: "cd".repeat(32),
                native_peer_count: 1,
                pool_peer_count: 0,
                verified_outbound: Vec::new(),
                native_syncing: false,
                native_sync_status: "Synchronized".into(),
                pool_recovering: false,
                pool_tip: None,
                payout_estimate: None,
                free_disk_bytes: Some(10 * status::runtime::RESERVE),
                database_bytes: 4096,
                database_limit_bytes: 4 * 1024 * 1024 * 1024,
                database_allocated_bytes: 8192,
            }),
            wallet: Ok(status::runtime::wallet_snapshot(
                &[0; 33],
                &[0; 32],
                None,
                0,
                "refreshing",
                None,
                None,
            )),
            mining: MiningSnapshot::Ready {
                height: 11,
                job_id: 1,
                difficulty: 3,
                pool_difficulty: 3,
                native_parent: "cd".repeat(32),
                pool_parent: None,
                last_publication_age_seconds: Some(0),
            },
            stratum: StratumSnapshot {
                connected_workers: 0,
                connections: 0,
                accepted_pool_shares: 0,
                accepted_local_shares: 0,
                blocks_found: 0,
                rejected_shares: 0,
                stale_shares: 0,
                estimated_gps_5m: 0.0,
                estimated_gps_15m: 0.0,
                workers: Vec::new(),
            },
        }),
        tab: 0,
        scroll: (0, 0),
        events_follow: true,
        withdrawal: withdrawal::Panel::default(),
    }
}

fn compact(text: &str) -> String {
    text.split_whitespace().collect::<Vec<_>>().join(" ")
}

fn render(screen: &mut Screen, reporting: &Reporting, width: u16, height: u16) -> String {
    let config = Config::load(
        std::path::PathBuf::from("unused"),
        grin_core::global::ChainTypes::Testnet,
        None,
        None,
        Vec::new(),
        None,
    );
    let mut terminal = Terminal::new(TestBackend::new(width, height)).unwrap();
    terminal
        .draw(|frame| screen.draw(frame, &config, reporting, false))
        .unwrap();
    terminal
        .backend()
        .buffer()
        .content
        .chunks(width as usize)
        .map(|row| row.iter().map(|cell| cell.symbol()).collect::<String>())
        .collect::<Vec<_>>()
        .join("\n")
}

#[test]
fn conditions_survive_repeated_retries_and_all_tabs_render_at_both_sizes() {
    let reporting = reporting();
    assert!(reporting.condition("Storage", Some("database capacity".into())));
    assert!(!reporting.condition("Storage", Some("database capacity".into())));
    reporting.events.lock().push_back(LogEvent {
        time: chrono::Local::now(),
        level: log::Level::Warn,
        source: "g2pool::storage".into(),
        message: "database capacity".into(),
    });
    let mut screen = screen();
    for (width, height) in [(80, 24), (40, 12)] {
        let mut rendered_tabs = std::collections::BTreeSet::new();
        for tab in 0..4 {
            screen.select_tab(tab);
            let rendered = render(&mut screen, &reporting, width, height);
            assert_eq!(rendered.lines().count(), height as usize);
            assert!(rendered
                .lines()
                .all(|line| line.chars().count() <= width as usize));
            let text = compact(&rendered);
            assert!(
                text.contains("Storage: database capacity"),
                "missing warning on tab {tab} at {width}x{height}\n{rendered}"
            );
            assert!(
                rendered_tabs.insert(text),
                "tab {tab} rendered identically to another tab at {width}x{height}"
            );
        }
    }
    screen.tab = 0;
    screen.scroll.0 = u16::MAX;
    let rendered = render(&mut screen, &reporting, 40, 12);
    assert_eq!(rendered.lines().count(), 12);
    assert!(compact(&rendered).contains("Storage: database capacity"));
    assert!(reporting.condition("Storage", None));
    assert!(!reporting.condition("Storage", None));
}

#[test]
fn withdrawal_input_requires_explicit_actions_and_preserves_the_saved_offer() {
    use crate::wallet::payments::{Withdrawal, WorkerAction, MAX_SLATEPACK_BYTES};
    use crossterm::event::KeyEvent;
    let key = |code, modifiers| Event::Key(KeyEvent::new(code, modifiers));
    let plain = |code| key(code, KeyModifiers::NONE);
    let mut panel = withdrawal::Panel::default();
    assert!(panel.event(&plain(KeyCode::Char('w')), None).is_none());
    assert!(panel.event(&Event::Paste("1.25".into()), None).is_none());
    assert!(matches!(
        panel.event(&plain(KeyCode::Enter), None),
        Some(WorkerAction::Estimate(Some(1_250_000_000)))
    ));
    panel.complete(Ok(WithdrawalResult::Estimate {
        amount: 1_250_000_000,
        fee: 7,
        truncated: false,
    }));
    assert!(matches!(
        panel.event(&plain(KeyCode::Enter), None),
        Some(WorkerAction::Offer {
            amount: 1_250_000_000,
            amount_includes_fee: false,
            expected_fee: Some(7),
        })
    ));
    panel.complete(Ok(WithdrawalResult::AwaitingResponse {
        id: "test".into(),
        amount: 1_250_000_000,
        fee: 7,
        slatepack: "offer".into(),
    }));
    let pending = Withdrawal {
        id: "test".into(),
        amount: 1_250_000_000,
        fee: 7,
        outgoing: "offer".into(),
    };
    assert!(panel
        .event(&plain(KeyCode::Char('p')), Some(&pending))
        .is_none());
    assert!(panel
        .event(
            &Event::Paste("reply\r\nENDSLATEPACK.".into()),
            Some(&pending)
        )
        .is_none());
    assert!(
        matches!(panel.event(&key(KeyCode::Char('s'), KeyModifiers::CONTROL), Some(&pending)), Some(WorkerAction::Finalize(reply)) if reply == "reply\nENDSLATEPACK.")
    );
    assert!(panel.event(&plain(KeyCode::Esc), Some(&pending)).is_none());
    assert!(!panel.editing());
    assert!(panel
        .event(&plain(KeyCode::Char('x')), Some(&pending))
        .is_none());
    assert!(panel.editing());
    assert!(matches!(
        panel.event(&plain(KeyCode::Char('y')), Some(&pending)),
        Some(WorkerAction::Cancel(Some(id))) if id == pending.id
    ));
    assert!(panel
        .event(&plain(KeyCode::Char('r')), Some(&pending))
        .is_none());
    panel.event(&plain(KeyCode::Char('p')), Some(&pending));
    panel.event(
        &Event::Paste("a".repeat(MAX_SLATEPACK_BYTES + 1)),
        Some(&pending),
    );
    assert!(panel
        .event(
            &key(KeyCode::Char('s'), KeyModifiers::CONTROL),
            Some(&pending)
        )
        .is_none());
    panel.busy = true;
    assert!(!panel.editing());
    assert!(panel
        .event(&plain(KeyCode::Char('x')), Some(&pending))
        .is_none());
}

