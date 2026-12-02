use super::*;
use crate::status::{reporting::Event as LogEvent, runtime::WorkerSnapshot};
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
fn pool_view_shows_mining_sharechain_and_grin_at_80x24() {
    let reporting = reporting();
    let mut screen = screen();
    let pool = render(&mut screen, &reporting, 80, 24);
    assert!(pool.contains("Height 11 | Diff 3"));
    assert!(!pool.contains("(pool 3)"));
    assert!(pool.contains("0 connected"));
    assert!(!pool.contains("GPS"));
    assert!(pool.contains("0 pool | 0 stale | 0 rejected"));
    assert!(pool.contains("0 (isolated)"));
    assert!(pool.contains("Next payout     Not yet available"));

    let snapshot = screen.snapshot.as_mut().unwrap();
    snapshot.job.as_mut().unwrap()["difficulty"] = 2.into();
    snapshot.stratum.connections = 2;
    snapshot.stratum.estimated_gps_5m = 12.3456;
    snapshot.stratum.estimated_gps_15m = 10.125;
    snapshot.stratum.accepted_pool_shares = 7;
    snapshot.stratum.accepted_local_shares = 4;
    snapshot.stratum.stale_shares = 1;
    snapshot.stratum.rejected_shares = 3;
    let node = snapshot.node.as_mut().unwrap();
    node.pool_peer_count = 2;
    node.verified_outbound
        .push("127.0.0.1:13417".parse().unwrap());
    node.pool_tip = Some(format!("{}{}", "ab".repeat(16), "ef".repeat(16)));
    let pool = render(&mut screen, &reporting, 80, 24);
    for expected in [
        "Height 11 | Diff 2 (pool 3)",
        "0 online (12.35 / 10.12 GPS)",
        "7 pool | 4 local | 1 stale | 3 rejected",
        "Sharechain",
        "Alpha (Testnet)",
        "2 (1 verified outbound)",
        "abababab…efefefef",
        "0.0 / 4096 MiB",
        "Pool 0.0.0.0:13417 | Stratum",
        "Synchronized",
        "10 (cdcdcdcd…cdcdcdcd)",
        "1 connected | P2P",
    ] {
        assert!(pool.contains(expected), "missing {expected:?}\n{pool}");
    }
}

#[test]
fn workers_tab_renders_and_scrolls_online_and_offline_rigs_at_both_sizes() {
    let reporting = reporting();
    let mut screen = screen();
    let stratum = &mut screen.snapshot.as_mut().unwrap().stratum;
    stratum.connected_workers = 1;
    stratum.connections = 2;
    stratum.estimated_gps_5m = 12.35;
    stratum.estimated_gps_15m = 6.75;
    let online = WorkerSnapshot {
        name: "asic-fast-rig-extra".into(),
        online: true,
        connections: 2,
        reporting_difficulty: Some(14),
        accepted_pool_shares: 7,
        accepted_local_shares: 9,
        rejected_shares: 1,
        stale_shares: 2,
        estimated_gps_5m: 12.35,
        estimated_gps_15m: 6.75,
        last_share_secs_ago: Some(45),
        offline_secs: None,
    };
    let offline = WorkerSnapshot {
        name: "gpu".into(),
        online: false,
        connections: 0,
        reporting_difficulty: None,
        accepted_pool_shares: 2,
        accepted_local_shares: 0,
        rejected_shares: 0,
        stale_shares: 0,
        estimated_gps_5m: 0.0,
        estimated_gps_15m: 0.0,
        last_share_secs_ago: Some(3 * 3600),
        offline_secs: Some(12 * 60),
    };
    stratum.workers = vec![online.clone(), offline.clone()];
    let summary = render(&mut screen, &reporting, 80, 24);
    assert!(summary.contains("1 online (12.35 / 6.75 GPS), 1 offline"));

    screen.select_tab(WORKERS_TAB);
    let table = render(&mut screen, &reporting, 80, 24);
    for expected in [
        "Name",
        "5m GPS",
        "15m GPS",
        "Stale",
        "asic-fast-rig-e… on(2)      12.35    6.75    14     7      9     2    1  45s",
        "gpu              off 12m     0.00    0.00     -     2      0     0    0   3h",
    ] {
        assert!(table.contains(expected), "missing {expected:?}\n{table}");
    }

    let stratum = &mut screen.snapshot.as_mut().unwrap().stratum;
    stratum.workers.extend((0..250).map(|i| WorkerSnapshot {
        name: format!("offline-{i:03}"),
        ..offline.clone()
    }));
    screen.handle_navigation(KeyCode::End);
    let bottom = render(&mut screen, &reporting, 40, 12);
    assert!(bottom.contains("offline-249      off 12m"), "{bottom}");
}

#[test]
fn events_tab_follows_latest_messages_and_pauses_when_scrolled_up() {
    let reporting = reporting();
    {
        let mut events = reporting.events.lock().unwrap();
        for i in 0..30 {
            events.push_back(LogEvent {
                time: chrono::Local::now(),
                level: log::Level::Info,
                source: "g2pool::daemon".into(),
                message: format!("event-{i:02}"),
            });
        }
    }
    let mut screen = screen();
    screen.select_tab(EVENTS_TAB);
    let latest = render(&mut screen, &reporting, 80, 14);
    assert!(latest.contains("daemon: event-29"), "{latest}");
    assert!(!latest.contains("event-00"), "{latest}");

    screen.handle_navigation(KeyCode::Home);
    let oldest = render(&mut screen, &reporting, 80, 14);
    assert!(oldest.contains("daemon: event-00"), "{oldest}");
    assert!(!oldest.contains("event-29"), "{oldest}");

    reporting.events.lock().unwrap().push_back(LogEvent {
        time: chrono::Local::now(),
        level: log::Level::Info,
        source: "g2pool::daemon".into(),
        message: "event-30".into(),
    });
    let paused = render(&mut screen, &reporting, 80, 14);
    assert!(paused.contains("daemon: event-00"), "{paused}");
    assert!(!paused.contains("event-30"), "{paused}");

    screen.handle_navigation(KeyCode::End);
    let resumed = render(&mut screen, &reporting, 80, 14);
    assert!(resumed.contains("daemon: event-30"), "{resumed}");
}

#[test]
fn pool_view_shows_waiting_and_grin_sync_when_node_status_is_unavailable() {
    let reporting = reporting();
    let mut screen = screen();
    let snapshot = screen.snapshot.as_mut().unwrap();
    snapshot.job = Err("Grin is syncing".into());
    snapshot.node = Err("Status unavailable".into());
    snapshot.sync = SyncStatus::Initial;
    let pool = render(&mut screen, &reporting, 80, 24);
    assert!(pool.contains("Waiting (Grin is syncing)"));
    assert!(pool.contains("Initializing"));
    assert!(pool.contains("Peers           P2P"));
    assert!(!pool.contains("Head"));
}

#[test]
fn wallet_view_shows_unavailable_balance_and_pending_withdrawal() {
    let reporting = reporting();
    let mut screen = screen();
    screen.select_tab(WALLET_TAB);
    let wallet = render(&mut screen, &reporting, 80, 24);
    assert!(wallet.contains("Verified height       Not yet available"));
    assert!(wallet.contains("Balance               Not yet available"));
    assert!(!wallet.contains("0.000000000 GRIN"));
    assert!(wallet.contains("Withdrawal"));
    assert!(wallet.contains("w: withdraw"));
    let pending = crate::wallet::payments::Withdrawal {
        id: "test".into(),
        amount: 1_250_000_000,
        fee: 7,
        stage: crate::wallet::payments::Phase::AwaitingResponse,
        outgoing: "BEGINSLATEPACK. offer ENDSLATEPACK.".into(),
    };
    screen
        .snapshot
        .as_mut()
        .unwrap()
        .wallet
        .as_mut()
        .unwrap()
        .withdrawal = Some(pending.clone());
    let wallet = render(&mut screen, &reporting, 100, 28);
    assert!(wallet.contains("1.250000000 GRIN"));
    assert!(wallet.contains("0.000000007 GRIN"));
    assert!(wallet.contains("p: paste reply"));
    assert_eq!(
        screen
            .snapshot
            .as_ref()
            .unwrap()
            .wallet
            .as_ref()
            .unwrap()
            .withdrawal,
        Some(pending)
    );
}

#[test]
fn wallet_view_shows_transient_balances_only_when_nonzero() {
    let reporting = reporting();
    let mut screen = screen();
    screen.select_tab(WALLET_TAB);
    let wallet = screen.snapshot.as_mut().unwrap().wallet.as_mut().unwrap();
    wallet.native_height = 10;
    wallet.native_head = "cd".repeat(32);
    wallet.output_count = 6;
    wallet.balance = Some(grin_wallet_libwallet::WalletInfo {
        last_confirmed_height: 10,
        minimum_confirmations: 1,
        total: 3_000_000_000,
        amount_awaiting_finalization: 0,
        amount_awaiting_confirmation: 0,
        amount_immature: 1_000_000_000,
        amount_currently_spendable: 2_000_000_000,
        amount_locked: 0,
        amount_reverted: 0,
    });
    let wallet = render(&mut screen, &reporting, 80, 24);
    for expected in [
        "Verified height       10",
        "Spendable             2.000000000 GRIN",
        "Immature              1.000000000 GRIN",
        "Total                 3.000000000 GRIN",
        "Tracked outputs       6",
    ] {
        assert!(wallet.contains(expected), "missing {expected:?}\n{wallet}");
    }
    for hidden in [
        "Locked",
        "Awaiting finalization",
        "Awaiting confirmation",
        "Reverted",
    ] {
        assert!(!wallet.contains(hidden), "found {hidden:?}\n{wallet}");
    }
    let balance = screen
        .snapshot
        .as_mut()
        .unwrap()
        .wallet
        .as_mut()
        .unwrap()
        .balance
        .as_mut()
        .unwrap();
    balance.amount_locked = 4;
    balance.amount_awaiting_finalization = 5;
    balance.amount_awaiting_confirmation = 6;
    balance.amount_reverted = 7;
    let wallet = render(&mut screen, &reporting, 80, 24);
    for expected in [
        "Locked                0.000000004 GRIN",
        "Awaiting finalization 0.000000005 GRIN",
        "Awaiting confirmation 0.000000006 GRIN",
        "Reverted              0.000000007 GRIN",
    ] {
        assert!(wallet.contains(expected), "missing {expected:?}\n{wallet}");
    }
}

#[test]
fn conditions_survive_repeated_retries_and_all_tabs_render_at_both_sizes() {
    let reporting = reporting();
    assert!(reporting.condition("Storage", Some("database capacity".into())));
    let since = reporting.conditions.lock().unwrap()["Storage"].since;
    assert!(!reporting.condition("Storage", Some("database capacity".into())));
    assert_eq!(reporting.conditions.lock().unwrap()["Storage"].since, since);
    reporting.events.lock().unwrap().push_back(LogEvent {
        time: chrono::Local::now(),
        level: log::Level::Warn,
        source: "g2pool::storage".into(),
        message: "database capacity".into(),
    });
    let mut screen = screen();
    for (width, height) in [(80, 24), (40, 12)] {
        for (tab, expected) in [
            "│Mining",
            "No miners connected yet.",
            "Verified height",
            "storage: database",
        ]
        .into_iter()
        .enumerate()
        {
            screen.select_tab(tab);
            let text = render(&mut screen, &reporting, width, height);
            assert!(text.contains("Warnings"));
            assert!(text.contains("Storage: database capacity"));
            assert!(text.contains(expected), "missing {expected:?}\n{text}");
        }
    }
    screen.tab = 0;
    screen.scroll.0 = u16::MAX;
    assert!(render(&mut screen, &reporting, 40, 12).contains("1 connected | P2P"));
    assert!(reporting.condition("Storage", None));
    assert!(reporting.conditions.lock().unwrap().is_empty());
    assert!(!reporting.events.lock().unwrap().is_empty());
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
fn pool_view_labels_payout_estimates_and_explains_forfeiture() {
    let reporting = reporting();
    let mut screen = screen();
    screen
        .snapshot
        .as_mut()
        .unwrap()
        .node
        .as_mut()
        .unwrap()
        .payout_estimate = Some(status::payout::Estimate {
        parent_tip: "ab".repeat(32),
        native_height: 10,
        native_head: "cd".repeat(32),
        account: "ef".repeat(33),
        inventory: None,
        units: 7,
        allocated: 7_000_000_000,
        payable: 7_000_000_000,
        forfeited: 0,
        payable_commitments: vec![],
        outcomes: vec![status::payout::Row {
            row: 1,
            leaf: Some(0),
            coupon: None,
            code: 0,
            reason: "payable".into(),
            value: 3_000_000_000,
        }],
    });
    let pool = render(&mut screen, &reporting, 80, 24);
    assert!(pool.contains("7.000000000 GRIN (if peer wins)"));
    assert!(!pool.contains("forfeited"));
    assert!(!pool.contains("Coupon row"));

    let estimate = screen
        .snapshot
        .as_mut()
        .unwrap()
        .node
        .as_mut()
        .unwrap()
        .payout_estimate
        .as_mut()
        .unwrap();
    estimate.payable = 3_000_000_000;
    estimate.forfeited = 4_000_000_000;
    estimate.outcomes.push(status::payout::Row {
        row: 2,
        leaf: Some(1),
        coupon: None,
        code: 7,
        reason: "invalid owner authorization".into(),
        value: 4_000_000_000,
    });
    let pool = render(&mut screen, &reporting, 80, 24);
    assert!(pool.contains("3.000000000 GRIN payable | 4.000000000 GRIN forfeited"));
    assert!(pool.contains("Coupon row 2    4.000000000 GRIN (invalid owner authorization)"));
    assert!(!pool.contains("Coupon row 1"));
}

#[test]
fn warnings_box_measures_word_wrapping_and_scrolls_when_overflowing() {
    let reporting = reporting();
    // At width 24 (inner width 22), naive character div_ceil(22) yields 2 lines,
    // while word wrapping requires 3 lines so "tailtoken" must not be clipped.
    reporting.condition(
        "Disk",
        Some("alpha longword1234567890 tailtoken".into()),
    );
    let mut screen = screen();
    let wrapped = render(&mut screen, &reporting, 24, 24);
    assert!(wrapped.contains("Warnings"), "{wrapped}");
    assert!(wrapped.contains("tailtoken"), "{wrapped}");
    assert!(!wrapped.contains("[/] scroll"), "{wrapped}");

    for (i, component) in [
        "Warn00", "Warn01", "Warn02", "Warn03", "Warn04", "Warn05", "Warn06", "Warn07",
    ]
    .into_iter()
    .enumerate()
    {
        reporting.condition(component, Some(format!("issue-{i:02}")));
    }
    let top = render(&mut screen, &reporting, 60, 15);
    assert!(top.contains("Warnings (1-3/9, [/] scroll)"), "{top}");
    assert!(top.contains("Disk: alpha"), "{top}");
    assert!(!top.contains("Warn07: issue-07"), "{top}");

    for _ in 0..20 {
        screen.handle_navigation(KeyCode::Char(']'));
    }
    let bottom = render(&mut screen, &reporting, 60, 15);
    assert!(bottom.contains("Warnings (7-9/9, [/] scroll)"), "{bottom}");
    assert!(bottom.contains("Warn07: issue-07"), "{bottom}");
    assert_eq!(screen.warnings_scroll, 6);

    screen.handle_key_navigation(KeyCode::Up, KeyModifiers::SHIFT);
    let up_one = render(&mut screen, &reporting, 60, 15);
    assert!(up_one.contains("Warnings (6-8/9, [/] scroll)"), "{up_one}");

    reporting.conditions.lock().unwrap().clear();
    let cleared = render(&mut screen, &reporting, 60, 15);
    assert!(!cleared.contains("Warnings"), "{cleared}");
    assert_eq!(screen.warnings_scroll, 0);
}

#[test]
fn wallet_offer_view_scrolls_independently_on_small_terminals() {
    use crate::wallet::payments::{Phase, Withdrawal};
    use crossterm::event::KeyEvent;
    let key = |code| Event::Key(KeyEvent::new(code, KeyModifiers::NONE));

    let reporting = reporting();
    let mut screen = screen();
    screen.select_tab(WALLET_TAB);
    let body = (0..16)
        .map(|i| format!("chunk-{i:02}-abcdefghijkl"))
        .collect::<Vec<_>>()
        .join(" ");
    let pending = Withdrawal {
        id: "scroll-test".into(),
        amount: 2_000_000_000,
        fee: 10,
        stage: Phase::AwaitingResponse,
        outgoing: format!("BEGINSLATEPACK. {body} ENDSLATEPACK."),
    };
    screen
        .snapshot
        .as_mut()
        .unwrap()
        .wallet
        .as_mut()
        .unwrap()
        .withdrawal = Some(pending.clone());

    assert!(screen
        .withdrawal
        .event(&key(KeyCode::Char('v')), Some(&pending))
        .is_none());
    let top = render(&mut screen, &reporting, 80, 18);
    assert!(top.contains("Withdrawal (offer 1-"), "{top}");
    assert!(top.contains("BEGINSLATEPACK."), "{top}");
    assert!(!top.contains("ENDSLATEPACK."), "{top}");
    assert!(top.contains("↑/↓: scroll"), "{top}");
    assert!(top.contains("v: hide"), "{top}");
    assert!(screen
        .withdrawal
        .captures_navigation(KeyCode::Down, KeyModifiers::NONE, Some(&pending)));
    assert!(!screen
        .withdrawal
        .captures_navigation(KeyCode::Down, KeyModifiers::SHIFT, Some(&pending)));

    assert!(screen
        .withdrawal
        .event(&key(KeyCode::End), Some(&pending))
        .is_none());
    let bottom = render(&mut screen, &reporting, 80, 18);
    assert!(bottom.contains("ENDSLATEPACK."), "{bottom}");
    assert!(!bottom.contains("BEGINSLATEPACK."), "{bottom}");
    assert_eq!(screen.scroll, (0, 0));

    assert!(screen
        .withdrawal
        .event(&key(KeyCode::Home), Some(&pending))
        .is_none());
    let back_top = render(&mut screen, &reporting, 80, 18);
    assert!(back_top.contains("BEGINSLATEPACK."), "{back_top}");

    assert!(screen
        .withdrawal
        .event(&key(KeyCode::Char('v')), Some(&pending))
        .is_none());
    let hidden = render(&mut screen, &reporting, 80, 18);
    assert!(!hidden.contains("BEGINSLATEPACK."), "{hidden}");
    assert!(!hidden.contains("Withdrawal (offer"), "{hidden}");
}
