use super::render::aligned_field;
use crate::{
    wallet::{
        format_amount,
        payments::{parse_amount, Withdrawal, WithdrawalResult, WorkerAction, MAX_SLATEPACK_BYTES},
    },
    Result,
};
use crossterm::{
    clipboard::CopyToClipboard,
    event::{Event, KeyCode, KeyModifiers},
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

#[derive(Default)]
pub(super) struct Panel {
    editor: Option<Editor>,
    pub busy: bool,
    message: Option<Line<'static>>,
    show_offer: bool,
    offer_scroll: u16,
}

impl Panel {
    fn clear_stale_reply(&mut self, pending: Option<&Withdrawal>) {
        if matches!(&self.editor, Some(Editor::Reply { id, .. }) if pending.is_none_or(|p| p.id != *id))
        {
            self.editor = None;
        }
    }

    pub fn editing(&self) -> bool {
        self.editor.is_some() && !self.busy
    }

    pub fn complete(&mut self, result: Result<WithdrawalResult>) {
        self.busy = false;
        self.offer_scroll = 0;
        match result {
            Ok(value) => {
                self.editor = None;
                self.message = match value {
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
        self.clear_stale_reply(pending);
        if self.busy {
            return None;
        }
        let key = match event {
            Event::Key(key) => Some(key),
            _ => None,
        };
        if key.is_some_and(|key| key.code == KeyCode::Esc) {
            self.editor = None;
            self.show_offer = false;
            self.offer_scroll = 0;
            self.message = None;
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
                    match parse_amount(value) {
                        Ok(value) => WorkerAction::Offer(value),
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
                self.message = Some(
                    match execute!(
                        std::io::stdout(),
                        CopyToClipboard::to_clipboard_from(&pending.unwrap().outgoing)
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
            Some(KeyCode::Char('v')) if pending.is_some() => {
                self.show_offer = !self.show_offer;
                self.offer_scroll = 0;
            }
            Some(KeyCode::Char('k')) if self.show_offer && pending.is_some() => {
                self.offer_scroll = self.offer_scroll.saturating_sub(1);
            }
            Some(KeyCode::Char('j')) if self.show_offer && pending.is_some() => {
                self.offer_scroll = self.offer_scroll.saturating_add(1);
            }
            Some(KeyCode::Char('x')) => {
                return pending.map(|pending| WorkerAction::Cancel(Some(pending.id.clone())));
            }
            _ => {}
        }
        None
    }

    pub fn draw(&mut self, frame: &mut Frame<'_>, area: Rect, pending: Option<&Withdrawal>) {
        self.clear_stale_reply(pending);
        self.show_offer &= pending.is_some();
        if !self.show_offer {
            self.offer_scroll = 0;
        }
        let inner = Block::bordered()
            .padding(Padding::horizontal(1))
            .inner(area);
        let mut lines = Vec::new();
        if let Some(pending) = pending {
            lines.extend([
                aligned_field(8, "Amount", format_amount(pending.amount)),
                aligned_field(8, "Fee", format_amount(pending.fee)),
                aligned_field(
                    8,
                    "Total",
                    format_amount(pending.amount.saturating_add(pending.fee)),
                ),
            ]);
            lines.push(Line::raw(
                "Copy the offer into your receiving wallet, then paste its reply.",
            ));
        } else {
            lines.push(Line::raw("Send GRIN to another wallet using Slatepack."));
        }
        let feedback = if self.busy {
            Some(Line::styled("Working…", Style::default().fg(Color::Cyan)))
        } else {
            self.message.clone()
        };
        let help = if self.busy {
            "You can change tabs while the wallet finishes."
        } else {
            match (&self.editor, pending) {
                (Some(Editor::Amount(_)), _) => "Enter: create offer   Esc: close",
                (Some(Editor::Reply { .. }), _) => "Ctrl+S: submit reply   Esc: close",
                (None, Some(_)) if self.show_offer => {
                    "j/k: scroll   c: copy   v: hide   p: paste reply   x: cancel"
                }
                (None, Some(_)) => "c: copy   v: view   p: paste reply   x: cancel",
                (None, None) => "w: withdraw",
            }
        };
        let mut footer = vec![Line::styled(help, Style::default().fg(Color::Cyan))];
        footer.extend(feedback);
        let summary = Paragraph::new(lines).wrap(Wrap { trim: true });
        let footer = Paragraph::new(footer).wrap(Wrap { trim: true });
        let [summary_area, editor, footer_area] = Layout::vertical([
            Constraint::Max(summary.line_count(inner.width).min(u16::MAX as usize) as u16),
            Constraint::Min(if self.editor.is_some() || self.show_offer {
                3
            } else {
                0
            }),
            Constraint::Length(footer.line_count(inner.width).min(u16::MAX as usize) as u16),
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
                    (input, "Amount in GRIN", "Amount, excluding transaction fee")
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
                .line_count(content.width)
                .saturating_sub(usize::from(content.height))
                .min(u16::MAX as usize) as u16;
            frame.render_widget(paragraph.block(block).scroll((scroll, 0)), editor);
        } else if let Some(pending) = pending.filter(|_| self.show_offer) {
            let offer = Paragraph::new(pending.outgoing.as_str()).wrap(Wrap { trim: false });
            let max_scroll = offer
                .line_count(editor.width)
                .saturating_sub(usize::from(editor.height))
                .min(u16::MAX as usize) as u16;
            self.offer_scroll = self.offer_scroll.min(max_scroll);
            frame.render_widget(offer.scroll((self.offer_scroll, 0)), editor);
        }
        frame.render_widget(footer, footer_area);
    }
}
