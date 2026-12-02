use super::{Screen, Snapshot, EVENTS_TAB, TABS, WALLET_TAB, WORKERS_TAB};
use crate::{
    daemon::Config,
    status::{
        self,
        reporting::Reporting,
        runtime::{sync_label, WorkerSnapshot},
    },
};
use ratatui::{
    layout::{Constraint, Layout, Rect},
    style::{Color, Modifier, Style},
    text::{Line, Span},
    widgets::{Block, Padding, Paragraph, Tabs, Wrap},
    Frame,
};
use std::collections::VecDeque;

pub(super) fn wrapped_line_count(lines: &[Line<'_>], width: u16, trim: bool) -> usize {
    let max_width = usize::from(width);
    if max_width == 0 {
        return 0;
    }
    let mut total = 0;
    let mut pending_ws = VecDeque::new();
    for line in lines {
        let mut wrapped = 0usize;
        let mut line_has_content = false;
        let mut line_width = 0usize;
        let mut word_has_content = false;
        let mut word_width = 0usize;
        let mut whitespace_width = 0usize;
        let mut non_whitespace_previous = false;
        pending_ws.clear();

        for grapheme in line.styled_graphemes(Style::default()) {
            let is_whitespace = grapheme.symbol != "\u{00a0}"
                && grapheme.symbol.chars().all(char::is_whitespace);
            let symbol_width = Span::raw(grapheme.symbol).width();
            if symbol_width > max_width {
                continue;
            }

            let word_found = non_whitespace_previous && is_whitespace;
            let trimmed_overflow =
                !line_has_content && trim && word_width + symbol_width > max_width;
            let whitespace_overflow =
                !line_has_content && trim && whitespace_width + symbol_width > max_width;
            let untrimmed_overflow = !line_has_content
                && !trim
                && word_width + whitespace_width + symbol_width > max_width;

            if word_found || trimmed_overflow || whitespace_overflow || untrimmed_overflow {
                if line_has_content || !trim {
                    if !pending_ws.is_empty() {
                        line_has_content = true;
                    }
                    line_width += whitespace_width;
                }
                if word_has_content {
                    line_has_content = true;
                }
                line_width += word_width;
                pending_ws.clear();
                whitespace_width = 0;
                word_width = 0;
                word_has_content = false;
            }

            let line_full = line_width >= max_width;
            let pending_word_overflow =
                symbol_width > 0 && line_width + whitespace_width + word_width >= max_width;
            if line_full || pending_word_overflow {
                let mut remaining_width = max_width.saturating_sub(line_width);
                wrapped += 1;
                line_has_content = false;
                line_width = 0;
                while let Some(&w) = pending_ws.front() {
                    if w > remaining_width {
                        break;
                    }
                    whitespace_width -= w;
                    remaining_width -= w;
                    pending_ws.pop_front();
                }
                if is_whitespace && pending_ws.is_empty() {
                    continue;
                }
            }

            if is_whitespace {
                whitespace_width += symbol_width;
                pending_ws.push_back(symbol_width);
            } else {
                word_width += symbol_width;
                word_has_content = true;
            }
            non_whitespace_previous = !is_whitespace;
        }

        if !line_has_content && !word_has_content && !pending_ws.is_empty() && trim {
            wrapped += 1;
        }
        if (line_has_content || !trim) && !pending_ws.is_empty() {
            line_has_content = true;
        }
        if word_has_content {
            line_has_content = true;
        }
        if line_has_content {
            wrapped += 1;
        }
        total += wrapped.max(1);
    }
    total
}

fn field(label: &str, value: impl std::fmt::Display) -> Line<'static> {
    aligned_field(23, label, value)
}

pub(super) fn aligned_field(
    width: usize,
    label: &str,
    value: impl std::fmt::Display,
) -> Line<'static> {
    Line::from(vec![
        Span::styled(format!("{label:<width$}"), Style::default().fg(Color::Cyan)),
        Span::raw(value.to_string()),
    ])
}

pub(super) fn amount(value: u64) -> String {
    format!(
        "{}.{:09} GRIN",
        value / 1_000_000_000,
        value % 1_000_000_000
    )
}

fn short_hash(hex: &str) -> String {
    if hex.len() > 16 {
        format!("{}…{}", &hex[..8], &hex[hex.len() - 8..])
    } else {
        hex.to_owned()
    }
}

fn section(title: &str) -> Line<'static> {
    Line::styled(
        title.to_owned(),
        Style::default().add_modifier(Modifier::BOLD),
    )
}

fn pool_field(label: &str, value: impl std::fmt::Display) -> Line<'static> {
    aligned_field(16, label, value)
}

fn format_age(secs: u64) -> String {
    match secs {
        0..=59 => format!("{secs}s"),
        60..=3599 => format!("{}m", secs / 60),
        _ => format!("{}h", secs / 3600),
    }
}

fn worker_line(worker: &WorkerSnapshot) -> Line<'static> {
    const NAME_WIDTH: usize = 16;
    let name = if worker.name.chars().count() > NAME_WIDTH {
        let prefix: String = worker.name.chars().take(NAME_WIDTH - 1).collect();
        format!("{prefix}…")
    } else {
        worker.name.clone()
    };
    let state = if worker.online {
        let label = if worker.connections > 1 {
            format!("on({})", worker.connections)
        } else {
            "on".to_owned()
        };
        Span::raw(format!("{label:<8}"))
    } else {
        let age = worker.offline_secs.map_or_else(|| "-".into(), format_age);
        Span::styled(
            format!("{:<8}", format!("off {age}")),
            Style::default().fg(Color::Yellow),
        )
    };
    let difficulty = worker
        .reporting_difficulty
        .map_or_else(|| "-".into(), |difficulty| difficulty.to_string());
    let age = worker
        .last_share_secs_ago
        .map_or_else(|| "-".into(), format_age);
    Line::from(vec![
        Span::raw(format!("{name:<NAME_WIDTH$} ")),
        state,
        Span::raw(format!(
            " {:>7.2} {:>7.2} {:>5} {:>5} {:>6} {:>5} {:>4} {:>4}",
            worker.estimated_gps_5m,
            worker.estimated_gps_15m,
            difficulty,
            worker.accepted_pool_shares,
            worker.accepted_local_shares,
            worker.stale_shares,
            worker.rejected_shares,
            age,
        )),
    ])
}

fn workers_lines(config: &Config, snapshot: &Snapshot) -> Vec<Line<'static>> {
    let stratum = &snapshot.stratum;
    if stratum.workers.is_empty() {
        return vec![
            Line::raw("No miners connected yet."),
            Line::raw(""),
            pool_field("Stratum", config.stratum),
        ];
    }
    let mut lines = vec![Line::styled(
        format!(
            "{:<16} {:<8} {:>7} {:>7} {:>5} {:>5} {:>6} {:>5} {:>4} {:>4}",
            "Name", "State", "5m GPS", "15m GPS", "Diff", "Pool", "Local", "Stale", "Rej", "Last"
        ),
        Style::default()
            .fg(Color::Cyan)
            .add_modifier(Modifier::BOLD),
    )];
    lines.extend(stratum.workers.iter().map(worker_line));
    lines
}

fn pool_lines(config: &Config, snapshot: &Snapshot) -> Vec<Line<'static>> {
    let job = match &snapshot.job {
        Ok(job) => {
            let difficulty = &job["difficulty"];
            let pool_difficulty = &job["pool_difficulty"];
            let mut work = format!("Height {} | Diff {difficulty}", job["height"]);
            if difficulty != pool_difficulty {
                work.push_str(&format!(" (pool {pool_difficulty})"));
            }
            work
        }
        Err(reason) => format!("Waiting ({reason})"),
    };
    let stratum = &snapshot.stratum;
    let workers = if stratum.workers.is_empty() && stratum.connections == 0 {
        "0 connected".into()
    } else {
        let mut summary = format!(
            "{} online ({:.2} / {:.2} GPS)",
            stratum.connected_workers, stratum.estimated_gps_5m, stratum.estimated_gps_15m
        );
        let offline = stratum
            .workers
            .iter()
            .filter(|worker| !worker.online)
            .count();
        if offline > 0 {
            summary.push_str(&format!(", {offline} offline"));
        }
        summary
    };
    let mut shares = format!("{} pool", stratum.accepted_pool_shares);
    if stratum.accepted_local_shares > 0 {
        shares.push_str(&format!(" | {} local", stratum.accepted_local_shares));
    }
    shares.push_str(&format!(
        " | {} stale | {} rejected",
        stratum.stale_shares, stratum.rejected_shares
    ));
    let mut lines = vec![
        section("Mining"),
        pool_field("Job", job),
        pool_field("Workers", workers),
        pool_field("Shares", shares),
    ];

    let node = snapshot.node.as_ref().ok();
    match node.and_then(|node| node.payout_estimate.as_ref()) {
        Some(est) if est.forfeited == 0 => lines.push(pool_field(
            "Next payout",
            format!("{} (if peer wins)", amount(est.payable)),
        )),
        Some(est) => {
            lines.push(pool_field(
                "Next payout",
                format!(
                    "{} payable | {} forfeited",
                    amount(est.payable),
                    amount(est.forfeited)
                ),
            ));
            for row in est.outcomes.iter().filter(|row| row.code != 0) {
                lines.push(pool_field(
                    &format!("Coupon row {}", row.row),
                    format!("{} ({})", amount(row.value), row.reason),
                ));
            }
        }
        None => lines.push(pool_field("Next payout", "Not yet available")),
    }

    lines.extend([Line::raw(""), section("Sharechain")]);
    if let Some(node) = node {
        let peers = if node.pool_peer_count == 0 {
            "0 (isolated)".into()
        } else {
            format!(
                "{} ({} verified outbound)",
                node.pool_peer_count,
                node.verified_outbound.len()
            )
        };
        let tip = if node.pool_recovering {
            "Recovering".into()
        } else {
            node.pool_tip
                .as_deref()
                .map_or_else(|| "None".into(), short_hash)
        };
        lines.extend([
            pool_field("Pool", format!("{} ({:?})", node.pool_name, config.network)),
            pool_field("Peers", peers),
            pool_field("Tip", tip),
            pool_field(
                "Database",
                format!(
                    "{:.1} / {:.0} MiB",
                    node.database_bytes as f64 / 1048576.0,
                    node.database_limit_bytes as f64 / 1048576.0
                ),
            ),
        ]);
    } else {
        lines.push(pool_field("Network", format!("{:?}", config.network)));
    }
    let pool_listeners = config
        .pool_listeners
        .iter()
        .map(ToString::to_string)
        .collect::<Vec<_>>()
        .join(", ");
    lines.push(pool_field(
        "Listeners",
        format!("Pool {pool_listeners} | Stratum {}", config.stratum),
    ));

    let grin_p2p = std::net::SocketAddr::new(config.grin_host, config.grin_port);
    lines.extend([Line::raw(""), section("Grin")]);
    if let Some(node) = node {
        lines.extend([
            pool_field("Sync", &node.native_sync_status),
            pool_field(
                "Head",
                format!("{} ({})", node.native_height, short_hash(&node.native_head)),
            ),
            pool_field(
                "Peers",
                format!("{} connected | P2P {grin_p2p}", node.native_peer_count),
            ),
        ]);
    } else {
        lines.extend([
            pool_field("Sync", sync_label(snapshot.sync)),
            pool_field("Peers", format!("P2P {grin_p2p}")),
        ]);
    }
    lines
}

fn wallet_field(label: &str, value: impl std::fmt::Display) -> Line<'static> {
    aligned_field(22, label, value)
}

fn wallet_lines(snapshot: &Snapshot) -> Vec<Line<'static>> {
    let wallet = match &snapshot.wallet {
        Ok(wallet) => wallet,
        Err(error) => return vec![wallet_field("Wallet unavailable", error)],
    };
    let mut lines = vec![wallet_field(
        "Verified height",
        if wallet.native_head.is_empty() {
            "Not yet available".into()
        } else {
            wallet.native_height.to_string()
        },
    )];
    if let Some(balance) = &wallet.balance {
        lines.push(Line::raw(""));
        for (name, value) in [
            ("Spendable", balance.amount_currently_spendable),
            ("Immature", balance.amount_immature),
            ("Total", balance.total),
        ] {
            lines.push(wallet_field(name, amount(value)));
        }
        for (name, value) in [
            ("Locked", balance.amount_locked),
            (
                "Awaiting finalization",
                balance.amount_awaiting_finalization,
            ),
            (
                "Awaiting confirmation",
                balance.amount_awaiting_confirmation,
            ),
            ("Reverted", balance.amount_reverted),
        ] {
            if value > 0 {
                lines.push(wallet_field(name, amount(value)));
            }
        }
        lines.push(wallet_field("Tracked outputs", wallet.output_count));
    } else {
        lines.push(wallet_field("Balance", "Not yet available"));
    }
    if let Some(error) = &wallet.error {
        lines.push(wallet_field("Attention", error));
    }
    lines
}

impl Screen {
    pub(super) fn draw(
        &mut self,
        frame: &mut Frame<'_>,
        config: &Config,
        reporting: &Reporting,
        stopping: bool,
    ) {
        let snapshot = self.snapshot.as_ref();
        let tab = self.tab;
        let scroll = &mut self.scroll;
        let conditions = reporting
            .conditions
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .clone();
        let mut attention: Vec<Line<'static>> = conditions
            .iter()
            .map(|(component, condition)| {
                Line::raw(format!(
                    "{component}: {} ({}s)",
                    condition.message,
                    condition.since.elapsed().as_secs()
                ))
            })
            .collect();
        if let Some(snapshot) = snapshot {
            if let Err(error) = &snapshot.node {
                attention.push(field("Node status", error));
            }
            match &snapshot.wallet {
                Ok(wallet) => {
                    if let Some(error) = &wallet.error {
                        attention.push(field("Wallet", error));
                    }
                }
                Err(error) => attention.push(field("Wallet", error)),
            }
            if let Ok(node) = &snapshot.node {
                match node.free_disk_bytes {
                    Some(bytes) if bytes < status::runtime::RESERVE => {
                        attention.push(Line::raw("Disk space is below the free-space reserve"))
                    }
                    None => attention.push(Line::raw("Free disk space is unavailable")),
                    _ => {}
                }
            }
        }
        let tabs_width = TABS
            .iter()
            .map(|title| Line::from(*title).width())
            .sum::<usize>()
            + 3 * TABS.len()
            + 1;
        let attention_width = frame.area().width.saturating_sub(2);
        let attention_wrapped = if attention.is_empty() {
            0
        } else {
            wrapped_line_count(&attention, attention_width.max(1), true)
        };
        let attention_height = if attention.is_empty() {
            0
        } else {
            let cap = usize::from(frame.area().height / 3).max(3);
            (attention_wrapped + 2).min(cap).min(u16::MAX as usize) as u16
        };
        let [top, mut body, attention_area] = Layout::vertical([
            Constraint::Length(3),
            Constraint::Min(0),
            Constraint::Length(attention_height),
        ])
        .areas(frame.area());
        let [header, statuses] = Layout::horizontal([Constraint::Min(0), Constraint::Length(41)])
            .spacing(2)
            .areas(top);
        if usize::from(header.width) >= tabs_width && body.height > 0 {
            body = body.union(Rect {
                x: header.x,
                y: top.bottom().saturating_sub(1),
                width: tabs_width as u16,
                height: 1,
            });
        }
        let [mining_area, wallet_area] =
            Layout::horizontal([Constraint::Length(20), Constraint::Length(20)])
                .spacing(1)
                .areas(statuses);
        frame.render_widget(
            Paragraph::new(Line::styled(
                format!("G2Pool {}", crate::VERSION),
                Style::default().add_modifier(Modifier::BOLD),
            ))
            .wrap(Wrap { trim: true }),
            header,
        );
        let (mining, wallet) = if stopping {
            ("stopping", "stopping")
        } else if let Some(snapshot) = snapshot {
            (
                if snapshot.job.is_ok() {
                    "work available"
                } else {
                    "waiting"
                },
                snapshot
                    .wallet
                    .as_ref()
                    .map(|wallet| wallet.state.as_str())
                    .unwrap_or("unavailable"),
            )
        } else {
            ("starting", "starting")
        };
        for (title, value, area) in [
            ("Mining", mining, mining_area),
            ("Wallet", wallet, wallet_area),
        ] {
            frame.render_widget(
                Paragraph::new(value).block(
                    Block::bordered()
                        .title(title)
                        .padding(Padding::horizontal(1)),
                ),
                area,
            );
        }
        let lines = if tab == EVENTS_TAB {
            reporting
                .events
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .iter()
                .map(|event| {
                    let color = match event.level {
                        log::Level::Error => Color::Red,
                        log::Level::Warn => Color::Yellow,
                        _ => Color::Reset,
                    };
                    let source = event
                        .source
                        .strip_prefix("g2pool::")
                        .unwrap_or(&event.source);
                    Line::styled(
                        format!(
                            "{} {:5} {source}: {}",
                            event.time.format("%H:%M:%S"),
                            event.level,
                            event.message
                        ),
                        Style::default().fg(color),
                    )
                })
                .collect()
        } else if let Some(snapshot) = snapshot {
            match tab {
                WORKERS_TAB => workers_lines(config, snapshot),
                WALLET_TAB => wallet_lines(snapshot),
                _ => pool_lines(config, snapshot),
            }
        } else {
            vec![Line::raw(*reporting.phase.read().unwrap_or_else(|e| e.into_inner()))]
        };
        let tabs_area = Rect {
            width: (tabs_width as u16).min(body.width),
            height: body.height.min(3),
            ..body
        };
        let [_, body] = Layout::vertical([Constraint::Length(2), Constraint::Min(0)]).areas(body);
        let content = Block::bordered();
        let inner = content.inner(body);
        frame.render_widget(content, body);
        let details = if tab == WALLET_TAB {
            let [details, withdrawal] =
                Layout::horizontal([Constraint::Percentage(51), Constraint::Percentage(49)])
                    .spacing(1)
                    .areas(inner);
            let pending = snapshot
                .and_then(|snapshot| snapshot.wallet.as_ref().ok())
                .and_then(|wallet| wallet.withdrawal.as_ref());
            self.withdrawal.draw(frame, withdrawal, pending);
            details
        } else {
            inner
        };
        let max_y = lines
            .len()
            .saturating_sub(details.height as usize)
            .min(u16::MAX as usize) as u16;
        if tab == EVENTS_TAB && self.events_follow {
            scroll.0 = max_y;
        } else {
            scroll.0 = scroll.0.min(max_y);
            if tab == EVENTS_TAB && scroll.0 == max_y {
                self.events_follow = true;
            }
        }
        scroll.1 = scroll.1.min(
            lines
                .iter()
                .map(Line::width)
                .max()
                .unwrap_or(0)
                .saturating_sub(details.width as usize)
                .min(u16::MAX as usize) as u16,
        );
        frame.render_widget(Paragraph::new(lines).scroll(*scroll), details);
        frame.render_widget(
            Tabs::new(TABS.to_vec())
                .select(tab)
                .divider("│")
                .highlight_style(
                    Style::default()
                        .fg(Color::Cyan)
                        .add_modifier(Modifier::BOLD),
                )
                .block(Block::bordered().border_set(ratatui::symbols::border::Set {
                    bottom_left: "├",
                    bottom_right: if tabs_area.width == body.width {
                        "┤"
                    } else {
                        "┴"
                    },
                    ..ratatui::symbols::border::PLAIN
                })),
            tabs_area,
        );
        if attention.is_empty() {
            self.warnings_scroll = 0;
        } else {
            let inner_height = usize::from(attention_area.height.saturating_sub(2));
            let max_warnings_scroll = attention_wrapped
                .saturating_sub(inner_height)
                .min(u16::MAX as usize) as u16;
            self.warnings_scroll = self.warnings_scroll.min(max_warnings_scroll);
            let title = if max_warnings_scroll == 0 || inner_height == 0 {
                "Warnings".to_owned()
            } else {
                let first = usize::from(self.warnings_scroll) + 1;
                let last =
                    (usize::from(self.warnings_scroll) + inner_height).min(attention_wrapped);
                format!("Warnings ({first}-{last}/{attention_wrapped}, [/] scroll)")
            };
            frame.render_widget(
                Paragraph::new(attention)
                    .wrap(Wrap { trim: true })
                    .scroll((self.warnings_scroll, 0))
                    .style(Style::default().fg(Color::Yellow))
                    .block(Block::bordered().title(title)),
                attention_area,
            );
        }
    }
}
