use super::render::aligned_field;
use crate::{
    wallet::{
        format_amount,
        payments::{
            parse_withdrawal_amount, Withdrawal, WithdrawalResult, WorkerAction,
            MAX_SLATEPACK_BYTES,
        },
    },
    Result,
};
use crossterm::{
    clipboard::CopyToClipboard,
    event::{Event, KeyCode, KeyEventKind, KeyModifiers},
    execute,
};
use ratatui::{
    layout::{Constraint, Layout, Rect},
    style::{Color, Style},
    text::{Line, Text},
    widgets::{Block, Padding, Paragraph, Wrap},
    Frame,
};

enum Editor {
    Amount(String),
    Reply { id: String, input: String },
}

struct Preview {
    amount: u64,
    fee: u64,
    truncated: bool,
    amount_includes_fee: bool,
}

#[derive(Default)]
pub(super) struct Panel {
    editor: Option<Editor>,
    preview: Option<Preview>,
    confirm_cancel: Option<String>,
    estimating_max: bool,
    pub busy: bool,
    message: Option<Line<'static>>,
    show_offer: bool,
    offer_scroll: u16,
}

impl Panel {
    pub fn sync_pending(&mut self, pending: Option<&Withdrawal>) {
        if matches!(&self.editor, Some(Editor::Reply { id, .. }) if pending.is_none_or(|p| p.id != *id))
            || (pending.is_some() && matches!(self.editor, Some(Editor::Amount(_))))
        {
            self.editor = None;
        }
        if matches!(&self.confirm_cancel, Some(id) if pending.is_none_or(|p| p.id != *id)) {
            self.confirm_cancel = None;
        }
        if pending.is_some() {
            self.preview = None;
        } else {
            self.confirm_cancel = None;
            self.show_offer = false;
            self.offer_scroll = 0;
        }
    }

    pub fn viewing_offer(&self) -> bool {
        self.show_offer
    }

    pub fn editing(&self) -> bool {
        (self.editor.is_some()
            || self.preview.is_some()
            || self.confirm_cancel.is_some()
            || self.show_offer)
            && !self.busy
    }

    fn copy_offer(&mut self, pending: &Withdrawal) {
        self.message = Some(
            match execute!(
                std::io::stdout(),
                CopyToClipboard::to_clipboard_from(&pending.outgoing)
            ) {
                Ok(()) => Line::raw(
                    "Copy requested. Your terminal must support clipboard access (OSC 52).",
                ),
                Err(error) => Line::styled(
                    format!("Could not copy offer: {error}"),
                    Style::default().fg(Color::Red),
                ),
            },
        );
    }

    pub fn complete(&mut self, result: Result<WithdrawalResult>) {
        self.busy = false;
        self.confirm_cancel = None;
        self.offer_scroll = 0;
        match result {
            Ok(value) => {
                self.editor = None;
                self.message = match value {
                    WithdrawalResult::Estimate { amount, fee, truncated } => {
                        self.preview = Some(Preview {
                            amount,
                            fee,
                            truncated,
                            amount_includes_fee: self.estimating_max,
                        });
                        None
                    }
                    WithdrawalResult::Completed => Some("Withdrawal finalized and saved. G2Pool will retry broadcast until confirmed."),
                    WithdrawalResult::Cancelled => Some("Unsigned withdrawal cancelled."),
                    WithdrawalResult::NoPendingWithdrawal | WithdrawalResult::Idle => Some("No pending withdrawal."),
                    WithdrawalResult::AwaitingResponse { .. } => None,
                }.map(Line::raw);
            }
            Err(error) => {
                self.message = Some(Line::styled(
                    error.to_string(),
                    Style::default().fg(Color::Red),
                ))
            }
        }
    }

    pub fn event(&mut self, event: &Event, pending: Option<&Withdrawal>) -> Option<WorkerAction> {
        self.sync_pending(pending);
        if self.busy {
            return None;
        }
        let key = match event {
            Event::Key(key) => Some(key),
            _ => None,
        };
        if key.is_some_and(|key| key.code == KeyCode::Esc) {
            self.editor = None;
            self.preview = None;
            self.confirm_cancel = None;
            self.show_offer = false;
            self.offer_scroll = 0;
            self.message = None;
            return None;
        }
        if let Some(id) = self.confirm_cancel.clone() {
            match key.map(|key| key.code) {
                Some(KeyCode::Char('y' | 'Y')) => {
                    self.confirm_cancel = None;
                    return Some(WorkerAction::Cancel(Some(id)));
                }
                Some(KeyCode::Char('n' | 'N')) => {
                    self.confirm_cancel = None;
                    self.message = None;
                }
                _ => {}
            }
            return None;
        }
        if self.show_offer {
            match key.map(|key| key.code) {
                Some(KeyCode::Char('v')) => {
                    self.show_offer = false;
                    self.offer_scroll = 0;
                    self.message = None;
                }
                Some(KeyCode::Char('k') | KeyCode::Up) => {
                    self.offer_scroll = self.offer_scroll.saturating_sub(1);
                }
                Some(KeyCode::Char('j') | KeyCode::Down) => {
                    self.offer_scroll = self.offer_scroll.saturating_add(1);
                }
                Some(KeyCode::PageUp) => {
                    self.offer_scroll = self.offer_scroll.saturating_sub(10);
                }
                Some(KeyCode::PageDown) => {
                    self.offer_scroll = self.offer_scroll.saturating_add(10);
                }
                Some(KeyCode::Home) => self.offer_scroll = 0,
                Some(KeyCode::End) => self.offer_scroll = u16::MAX,
                Some(KeyCode::Char('c')) => {
                    if let Some(pending) = pending {
                        self.copy_offer(pending);
                    }
                }
                _ => {}
            }
            return None;
        }
        if self.preview.is_some() {
            if key.is_some_and(|key| key.code == KeyCode::Enter && key.kind == KeyEventKind::Press)
            {
                if let Some(preview) = self.preview.take() {
                    return Some(WorkerAction::Offer {
                        amount: if preview.amount_includes_fee {
                            preview.amount + preview.fee
                        } else {
                            preview.amount
                        },
                        amount_includes_fee: preview.amount_includes_fee,
                        expected_fee: Some(preview.fee),
                    });
                }
            }
            return None;
        }
        if let Some(editor) = &mut self.editor {
            let (input, is_amount) = match editor {
                Editor::Amount(input) => (input, true),
                Editor::Reply { input, .. } => (input, false),
            };
            if key.is_some_and(|key| {
                (is_amount && key.code == KeyCode::Enter)
                    || (!is_amount
                        && key.code == KeyCode::Char('s')
                        && key.modifiers.contains(KeyModifiers::CONTROL))
            }) {
                let value = input.trim();
                let action = if is_amount {
                    match parse_withdrawal_amount(value) {
                        Ok(amount) => {
                            self.estimating_max = amount.is_none();
                            WorkerAction::Estimate(amount)
                        }
                        Err(error) => {
                            self.message = Some(Line::styled(
                                error.to_string(),
                                Style::default().fg(Color::Red),
                            ));
                            return None;
                        }
                    }
                } else if value.is_empty() {
                    self.message = Some(Line::styled(
                        "Paste the recipient's reply before submitting.",
                        Style::default().fg(Color::Red),
                    ));
                    return None;
                } else {
                    WorkerAction::Finalize(value.to_owned())
                };
                self.message = None;
                return Some(action);
            }
            let extra = match event {
                Event::Paste(text) => text.replace("\r\n", "\n").replace('\r', "\n"),
                Event::Key(key) if key.code == KeyCode::Backspace => {
                    input.pop();
                    return None;
                }
                Event::Key(key)
                    if key.code == KeyCode::Char('u')
                        && key.modifiers.contains(KeyModifiers::CONTROL) =>
                {
                    input.clear();
                    return None;
                }
                Event::Key(key)
                    if !key
                        .modifiers
                        .intersects(KeyModifiers::CONTROL | KeyModifiers::ALT) =>
                {
                    match key.code {
                        KeyCode::Char(c) => c.to_string(),
                        KeyCode::Enter => "\n".into(),
                        _ => return None,
                    }
                }
                _ => return None,
            };
            if input.len().saturating_add(extra.len()) > MAX_SLATEPACK_BYTES {
                self.message = Some(Line::styled(
                    "Input exceeds the Slatepack size limit.",
                    Style::default().fg(Color::Red),
                ));
            } else {
                input.push_str(&extra);
                self.message = None;
            }
            return None;
        }
        match key.map(|key| key.code) {
            Some(KeyCode::Char('w')) if pending.is_none() => {
                self.editor = Some(Editor::Amount(String::new()));
                self.message = None;
            }
            Some(KeyCode::Char('p')) if pending.is_some() => {
                self.editor = Some(Editor::Reply {
                    id: pending.unwrap().id.clone(),
                    input: String::new(),
                });
                self.show_offer = false;
                self.offer_scroll = 0;
                self.message = None;
            }
            Some(KeyCode::Char('c')) if pending.is_some() => {
                self.copy_offer(pending.unwrap());
            }
            Some(KeyCode::Char('v')) if pending.is_some() => {
                self.show_offer = true;
                self.offer_scroll = 0;
                self.message = None;
            }
            Some(KeyCode::Char('x')) if pending.is_some() => {
                self.confirm_cancel = pending.map(|pending| pending.id.clone());
                self.message = None;
            }
            _ => {}
        }
        None
    }

    pub fn draw_offer(&mut self, frame: &mut Frame<'_>, area: Rect, pending: &Withdrawal) {
        let mut footer = vec![Line::styled(
            "j/k/Up/Down/PgUp/PgDn: scroll   c: copy   v/Esc: close",
            Style::default().fg(Color::Cyan),
        )];
        footer.extend(self.message.clone());
        let footer = Paragraph::new(footer).wrap(Wrap { trim: true });
        let footer_height = footer.line_count(area.width.max(1)).min(u16::MAX as usize) as u16;
        let [offer_area, footer_area] =
            Layout::vertical([Constraint::Min(1), Constraint::Length(footer_height)]).areas(area);
        let offer = Paragraph::new(pending.outgoing.as_str()).wrap(Wrap { trim: false });
        let max_scroll = offer
            .line_count(offer_area.width.max(1))
            .saturating_sub(usize::from(offer_area.height))
            .min(u16::MAX as usize) as u16;
        self.offer_scroll = self.offer_scroll.min(max_scroll);
        frame.render_widget(offer.scroll((self.offer_scroll, 0)), offer_area);
        frame.render_widget(footer, footer_area);
    }

    pub fn draw(&mut self, frame: &mut Frame<'_>, area: Rect, pending: Option<&Withdrawal>) {
        self.sync_pending(pending);
        let inner = Block::bordered()
            .padding(Padding::horizontal(1))
            .inner(area);
        let mut lines = Vec::new();
        let amounts = pending
            .map(|pending| (pending.amount, pending.fee))
            .or_else(|| {
                self.preview
                    .as_ref()
                    .map(|preview| (preview.amount, preview.fee))
            });
        if let Some((amount, fee)) = amounts {
            lines.extend([
                aligned_field(8, "Amount", format_amount(amount)),
                aligned_field(8, "Fee", format_amount(fee)),
                aligned_field(8, "Total", format_amount(amount.saturating_add(fee))),
            ]);
        }
        if pending.is_some() {
            lines.push(Line::raw(
                "Copy the offer into your receiving wallet, then paste its reply.",
            ));
        } else if let Some(preview) = &self.preview {
            if preview.truncated {
                lines.push(Line::raw("This transfer reaches the single-transaction weight limit. Send the rest separately."));
            }
        } else if self.editor.is_none() {
            lines.push(Line::raw("Send GRIN to another wallet using Slatepack."));
        }
        let feedback = if self.busy {
            Some(Line::styled("Working…", Style::default().fg(Color::Cyan)))
        } else {
            self.message.clone()
        };
        let help = if self.busy {
            "You can change tabs while the wallet finishes."
        } else if self.confirm_cancel.is_some() {
            "Cancel unsigned withdrawal? y: confirm   Esc/n: keep"
        } else if self.preview.is_some() {
            "Enter: create offer   Esc: cancel"
        } else {
            match (&self.editor, pending) {
                (Some(Editor::Amount(_)), _) => "Enter: preview fee   Esc: cancel",
                (Some(Editor::Reply { .. }), _) => "Ctrl+S: submit reply   Esc: close",
                (None, Some(_)) => "c: copy   v: view   p: paste reply   x: cancel",
                (None, None) => "w: withdraw",
            }
        };
        let mut footer = vec![Line::styled(help, Style::default().fg(Color::Cyan))];
        footer.extend(feedback);
        let summary = Paragraph::new(lines).wrap(Wrap { trim: true });
        let footer = Paragraph::new(footer).wrap(Wrap { trim: true });
        let [summary_area, editor, footer_area] = Layout::vertical([
            Constraint::Max(
                summary
                    .line_count(inner.width.max(1))
                    .min(u16::MAX as usize) as u16,
            ),
            Constraint::Min(if self.editor.is_some() { 3 } else { 0 }),
            Constraint::Length(footer.line_count(inner.width.max(1)).min(u16::MAX as usize) as u16),
        ])
        .areas(inner);
        frame.render_widget(
            Block::bordered()
                .title("Withdrawal")
                .padding(Padding::horizontal(1)),
            area,
        );
        frame.render_widget(summary, summary_area);
        if let Some(input) = &self.editor {
            let (text, title, placeholder) = match input {
                Editor::Amount(input) => {
                    (input, "Amount in GRIN", "Amount, or leave empty for max")
                }
                Editor::Reply { input, .. } => {
                    (input, "Recipient reply", "Paste the reply Slatepack here")
                }
            };
            let block = if editor.height >= 3 && editor.width >= 3 {
                Block::bordered().title(title)
            } else {
                Block::default()
            };
            let content = block.inner(editor);
            let text = if text.is_empty() {
                Text::styled(placeholder, Style::default().fg(Color::DarkGray))
            } else {
                Text::raw(format!("{text}▏"))
            };
            let paragraph = Paragraph::new(text).wrap(Wrap { trim: false });
            let scroll = paragraph
                .line_count(content.width.max(1))
                .saturating_sub(usize::from(content.height))
                .min(u16::MAX as usize) as u16;
            frame.render_widget(paragraph.block(block).scroll((scroll, 0)), editor);
        }
        frame.render_widget(footer, footer_area);
    }
}
