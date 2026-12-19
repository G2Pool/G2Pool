use super::*;
use crate::status::reporting::Event as LogEvent;
use ratatui::{backend::TestBackend, Terminal};
use std::{
    collections::{BTreeMap, VecDeque},
    sync::{Arc, Mutex, RwLock},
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
            wallet: Ok(status::wallet::snapshot(
                &[0; 33],
                &[0; 32],
                None,
                0,
                "refreshing",
                None,
                None,
            )),
            job: Ok(serde_json::json!({"height":11,"job_id":1,"difficulty":3,"pool_difficulty":3})),
            stratum: StratumSnapshot {
                connected_workers: 0,
                connections: 0,
                accepted_pool_shares: 0,
                accepted_local_shares: 0,
                rejected_shares: 0,
                stale_shares: 0,
                estimated_gps_5m: 0.0,
                estimated_gps_15m: 0.0,
                workers: Vec::new(),
            },
            sync: SyncStatus::NoSync,
        }),
        tab: 0,
        scroll: (0, 0),
        warnings_scroll: 0,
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
    )
    .unwrap();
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
    reporting.events.lock().unwrap().push_back(LogEvent {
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
    use crate::wallet::payments::{Phase, Withdrawal, WorkerAction, MAX_SLATEPACK_BYTES};
    use crossterm::event::KeyEvent;
    let key = |code, modifiers| Event::Key(KeyEvent::new(code, modifiers));
    let plain = |code| key(code, KeyModifiers::NONE);
    let mut panel = withdrawal::Panel::default();
    assert!(panel.event(&plain(KeyCode::Char('w')), None).is_none());
    assert!(panel.event(&Event::Paste("1.25".into()), None).is_none());
    assert!(matches!(
        panel.event(&plain(KeyCode::Enter), None),
        Some(WorkerAction::Offer(1_250_000_000))
    ));
    panel.complete(Ok(serde_json::json!({"state":"awaiting_response"})));
    let mut pending = Withdrawal {
        id: "test".into(),
        amount: 1_250_000_000,
        fee: 7,
        stage: Phase::AwaitingResponse,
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
    assert!(matches!(
        panel.event(&plain(KeyCode::Char('x')), Some(&pending)),
        Some(WorkerAction::Cancel)
    ));
    pending.stage = Phase::ReadyToPost;
    assert!(panel
        .event(&plain(KeyCode::Char('x')), Some(&pending))
        .is_none());
    assert!(matches!(
        panel.event(&plain(KeyCode::Char('r')), Some(&pending)),
        Some(WorkerAction::Resume)
    ));
    pending.stage = Phase::AwaitingResponse;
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
        .event(&plain(KeyCode::Char('r')), Some(&pending))
        .is_none());
}

#[test]
fn warnings_box_measures_word_wrapping_and_scrolls_when_overflowing() {
    const WARNINGS: [&str; 8] = [
        "Warn00", "Warn01", "Warn02", "Warn03", "Warn04", "Warn05", "Warn06", "Warn07",
    ];
    let reporting = reporting();
    // At width 24 (inner width 22), naive character div_ceil(22) yields 2 lines,
    // while word wrapping requires 3 lines so "tailtoken" must not be clipped.
    reporting.condition(
        "Disk",
        Some("alpha longword1234567890 tailtoken".into()),
    );
    let mut screen = screen();
    let wrapped = compact(&render(&mut screen, &reporting, 24, 24));
    assert!(wrapped.contains("Disk: alpha"), "{wrapped}");
    assert!(wrapped.contains("tailtoken"), "{wrapped}");

    for (i, component) in WARNINGS.into_iter().enumerate() {
        reporting.condition(component, Some(format!("issue-{i:02}")));
    }
    let top = compact(&render(&mut screen, &reporting, 60, 15));
    assert!(top.contains("Disk: alpha"), "{top}");
    assert!(top.contains("Warn00: issue-00"), "{top}");
    assert!(!top.contains("Warn07: issue-07"), "{top}");

    for _ in 0..20 {
        screen.handle_navigation(KeyCode::Char(']'));
    }
    let bottom = compact(&render(&mut screen, &reporting, 60, 15));
    assert!(bottom.contains("Warn07: issue-07"), "{bottom}");
    assert!(!bottom.contains("Disk: alpha"), "{bottom}");

    screen.handle_key_navigation(KeyCode::Up, KeyModifiers::SHIFT);
    let up_one = compact(&render(&mut screen, &reporting, 60, 15));
    assert!(up_one.contains("Warn06: issue-06"), "{up_one}");
    assert!(!up_one.contains("Warn07: issue-07"), "{up_one}");

    assert!(reporting.condition("Disk", None));
    for component in WARNINGS {
        assert!(reporting.condition(component, None));
    }
    let cleared = compact(&render(&mut screen, &reporting, 60, 15));
    assert!(!cleared.contains("issue-"), "{cleared}");
    assert!(!cleared.contains("Disk: alpha"), "{cleared}");
}
