//! The Workspace: every session in one stable, keyboard-driven list with
//! its status and attention, and the selected session alongside.
//!
//! Rows keep creation order; updates change a row's text, never its place,
//! and the selection follows its session, not its row number. Narrow
//! terminals show the list or the selected session, one at a time.

use std::collections::BTreeMap;

use ratatui::layout::{Constraint, Layout, Rect};
use ratatui::style::{Modifier, Style};
use ratatui::text::{Line, Span};
use ratatui::widgets::{Block, Borders, Paragraph, Wrap};
use ratatui::Frame;
use unicode_width::UnicodeWidthStr;

use super::inspector::{escape_inline, truncate};
use crate::protocol::SessionSummary;

/// Below this width the list and the selected session share the screen.
pub const TWO_PANES_MIN: u16 = 100;
/// Longest filter kept, in characters.
const FILTER_MAX: usize = 120;

#[derive(Clone, Copy, Debug, Default, PartialEq)]
pub enum Pane {
    #[default]
    List,
    Detail,
}

#[derive(Debug, PartialEq)]
pub enum Outcome {
    None,
    /// Leave the Workspace for the session that was focused before.
    Close,
    /// Open this session's conversation.
    Open(String),
    /// Start a new session and open it.
    New,
}

#[derive(Default)]
pub struct Workspace {
    /// Sessions by creation order, with the high-water seq each summary
    /// was read at (an older read never replaces a newer one).
    sessions: BTreeMap<i64, (i64, SessionSummary)>,
    orders: std::collections::HashMap<String, i64>,
    pub filter: String,
    /// `/` was pressed: printable keys edit the filter.
    pub editing: bool,
    /// The selected session, by id.
    pub selected: Option<String>,
    pub pane: Pane,
    /// The selected row's distance from the top of the list area at the
    /// last draw: kept when rows above it come or go.
    offset: std::cell::Cell<usize>,
    /// The filter the list was last drawn with, and whether the view was
    /// just opened: a view the user changed (opened, filter edited) is
    /// fitted to the screen; asynchronous updates keep the selected row's
    /// place instead.
    drawn_filter: std::cell::RefCell<Option<String>>,
    /// List rows that fit, and whether both panes fit, for the terminal
    /// size (set by `resize` before keys are handled, and by each draw).
    height: std::cell::Cell<usize>,
    wide: std::cell::Cell<bool>,
    /// Drafts in this client, by session (bounded text): the filter matches
    /// any part, rows and detail show the first line.
    pub drafts: std::collections::HashMap<String, String>,
    /// The sessions list finished loading at least once.
    pub loaded: bool,
    /// On screen (between `open` and `close`): every change reconciles the
    /// selection, also from none to a new match.
    shown: bool,
}

impl Workspace {
    /// First list row to draw with the selection at row `at` of `len`
    /// visible rows in a list `h` rows high. The selected row keeps its
    /// place on screen when rows above it come or go (`offset` holds it);
    /// keys that move the selection update `offset` as they scroll.
    fn top_for(&self, at: usize, len: usize, h: usize) -> usize {
        let h1 = h.max(1);
        let offset = self.offset.get().min(h1 - 1).min(at);
        let mut top = at - offset;
        // A view the user just changed fills the screen. Otherwise no clamp
        // to the list's end: like the Inspector, the list may end above the
        // bottom so the selected row stays where it was; it moves only when
        // fewer rows exist above it than its place on screen.
        let refit = self.drawn_filter.borrow().as_deref() != Some(self.filter.as_str());
        if refit {
            top = top.min(len.saturating_sub(h1));
            *self.drawn_filter.borrow_mut() = Some(self.filter.clone());
        }
        self.offset.set(at - top);
        top
    }

    /// Move the selection to `index` of the visible rows, scrolling only as
    /// far as needed to keep it on screen.
    fn move_to(&mut self, index: usize) {
        let Some(from) = self.selection_index() else {
            return;
        };
        let len = self.visible().len();
        if len == 0 {
            return;
        }
        let to = index.min(len - 1);
        let h1 = self.height.get().max(1);
        let top = from.saturating_sub(self.offset.get().min(from));
        let top = if to < top {
            to
        } else if to >= top + h1 {
            to + 1 - h1
        } else {
            top
        };
        self.offset.set(to - top);
        self.select(to);
    }

    /// Drafts in this client changed: rows, detail and the filter follow.
    pub fn set_drafts(&mut self, drafts: std::collections::HashMap<String, String>) {
        self.drafts = drafts;
        self.reconcile();
    }

    /// The terminal's size, so keys act the same before and after a draw.
    pub fn resize(&self, width: u16, height: u16) {
        self.wide.set(width >= TWO_PANES_MIN);
        // Header, filter line and footer take three rows.
        self.height.set((height as usize).saturating_sub(3).max(1));
    }

    /// Add or update summaries read at `high_water`.
    pub fn update(&mut self, high_water: i64, list: Vec<SessionSummary>) {
        for s in list {
            if let Some(&(h, _)) = self.sessions.get(&s.order) {
                if h > high_water {
                    continue;
                }
            }
            self.orders.insert(s.session.clone(), s.order);
            self.sessions.insert(s.order, (high_water, s));
        }
        self.reconcile();
    }

    /// The single place the selection is made to agree with what is
    /// visible, after any change of sessions, filter or drafts: a hidden
    /// selected session gives way to the first visible one, and with
    /// nothing selected a new match is selected while the Workspace is
    /// shown (closed, `open` picks the current session).
    fn reconcile(&mut self) {
        if self.selected.is_some() || self.shown {
            self.selection_index();
        }
    }

    /// The Workspace left the screen.
    pub fn close(&mut self) {
        self.shown = false;
        self.editing = false;
    }

    pub fn get(&self, session: &str) -> Option<&SessionSummary> {
        let order = self.orders.get(session)?;
        self.sessions.get(order).map(|(_, s)| s)
    }

    pub fn len(&self) -> usize {
        self.sessions.len()
    }

    pub fn is_empty(&self) -> bool {
        self.sessions.is_empty()
    }

    /// Sessions with an unseen answer, and sessions that need the user,
    /// leaving out `except` (the one being read).
    pub fn attention(&self, except: Option<&str>) -> (usize, usize) {
        let mut unread = 0;
        let mut needs = 0;
        for (_, s) in self.sessions.values() {
            if Some(s.session.as_str()) == except {
                continue;
            }
            unread += s.unread() as usize;
            needs += s.needs_you.is_some() as usize;
        }
        (unread, needs)
    }

    /// The rows the filter lets through, in creation order. The filter
    /// matches the title, the latest prompt, the id and the attention words,
    /// case-insensitively.
    pub fn visible(&self) -> Vec<&SessionSummary> {
        let needle = self.filter.to_lowercase();
        self.sessions
            .values()
            .map(|(_, s)| s)
            .filter(|s| {
                let draft = self.drafts.get(&s.session);
                needle.is_empty()
                    || [&s.title, &s.last_prompt, &s.session]
                        .iter()
                        .any(|t| t.to_lowercase().contains(&needle))
                    || draft.is_some_and(|d| d.to_lowercase().contains(&needle))
                    || row_words(s, draft.is_some()).contains(&needle)
            })
            .collect()
    }

    /// Open on `current`: it is selected unless the selection is still a
    /// session the filter shows (returning keeps the place in the list).
    pub fn open(&mut self, current: Option<&str>) {
        self.shown = true;
        *self.drawn_filter.borrow_mut() = None;
        self.editing = false;
        self.pane = Pane::List;
        let keep = self
            .selected
            .as_deref()
            .is_some_and(|s| self.visible().iter().any(|v| v.session == s));
        if !keep {
            self.selected = current
                .filter(|c| self.visible().iter().any(|v| v.session == *c))
                .map(str::to_string)
                .or_else(|| self.visible().first().map(|s| s.session.clone()));
        }
    }

    /// The selected session, made valid for the current filter: what the
    /// list highlights and Enter or Ctrl+O act on.
    pub fn selected_visible(&mut self) -> Option<String> {
        self.selection_index()?;
        self.selected.clone()
    }

    /// The selection, made valid for the current filter: a hidden selected
    /// session gives way to the first visible one.
    fn selection_index(&mut self) -> Option<usize> {
        let visible = self.visible();
        let at = self
            .selected
            .as_deref()
            .and_then(|s| visible.iter().position(|v| v.session == s));
        match at {
            Some(i) => Some(i),
            None => {
                let first = visible.first().map(|s| s.session.clone());
                let found = first.is_some();
                self.selected = first;
                found.then_some(0)
            }
        }
    }

    fn select(&mut self, index: usize) {
        if let Some(s) = self.visible().get(index) {
            self.selected = Some(s.session.clone());
        }
    }

    pub fn paste(&mut self, text: &str) -> bool {
        if !self.editing {
            return false;
        }
        for c in text.chars().filter(|c| !c.is_control()) {
            if self.filter.chars().count() < FILTER_MAX {
                self.filter.push(c);
            }
        }
        self.selection_index();
        true
    }

    pub fn key(&mut self, key: crossterm::event::KeyEvent) -> Outcome {
        use crossterm::event::{KeyCode, KeyModifiers};
        let ctrl = key.modifiers.contains(KeyModifiers::CONTROL);
        if ctrl {
            return match key.code {
                KeyCode::Char('n') => Outcome::New,
                KeyCode::Char('u') if self.editing => {
                    self.filter.clear();
                    self.selection_index();
                    Outcome::None
                }
                _ => Outcome::None,
            };
        }
        if self.editing {
            match key.code {
                // Enter keeps the filter and returns to the list.
                KeyCode::Enter => self.editing = false,
                // Esc clears the filter it was typing.
                KeyCode::Esc => {
                    self.filter.clear();
                    self.editing = false;
                }
                KeyCode::Backspace => {
                    self.filter.pop();
                }
                KeyCode::Char(c) if !c.is_control() => {
                    if self.filter.chars().count() < FILTER_MAX {
                        self.filter.push(c);
                    }
                }
                KeyCode::Up | KeyCode::Down => {
                    self.editing = false;
                    return self.key(key);
                }
                _ => {}
            }
            self.selection_index();
            return Outcome::None;
        }
        let narrow = !self.wide.get();
        match (self.pane, key.code) {
            (_, KeyCode::Char('/')) => {
                self.editing = true;
                self.pane = Pane::List;
                Outcome::None
            }
            (Pane::Detail, KeyCode::Esc | KeyCode::Left) => {
                self.pane = Pane::List;
                Outcome::None
            }
            (Pane::Detail, KeyCode::Enter | KeyCode::Right) => match self.selection_index() {
                Some(_) => Outcome::Open(self.selected.clone().unwrap_or_default()),
                None => Outcome::None,
            },
            (Pane::List, KeyCode::Esc) => {
                if self.filter.is_empty() {
                    Outcome::Close
                } else {
                    // The first Esc clears the filter; the next one leaves.
                    self.filter.clear();
                    self.selection_index();
                    Outcome::None
                }
            }
            (Pane::List, KeyCode::Enter | KeyCode::Right) => {
                if self.selection_index().is_some() {
                    self.pane = Pane::Detail;
                }
                Outcome::None
            }
            (_, KeyCode::Up) if self.pane == Pane::List || !narrow => {
                if let Some(i) = self.selection_index() {
                    self.move_to(i.saturating_sub(1));
                }
                Outcome::None
            }
            (_, KeyCode::Down) if self.pane == Pane::List || !narrow => {
                if let Some(i) = self.selection_index() {
                    self.move_to(i + 1);
                }
                Outcome::None
            }
            (Pane::List, KeyCode::PageUp) => {
                if let Some(i) = self.selection_index() {
                    let step = self.height.get().saturating_sub(1).max(1);
                    self.move_to(i.saturating_sub(step));
                }
                Outcome::None
            }
            (Pane::List, KeyCode::PageDown) => {
                if let Some(i) = self.selection_index() {
                    let step = self.height.get().saturating_sub(1).max(1);
                    self.move_to(i + step);
                }
                Outcome::None
            }
            (Pane::List, KeyCode::Home) => {
                self.move_to(0);
                Outcome::None
            }
            (Pane::List, KeyCode::End) => {
                self.move_to(usize::MAX);
                Outcome::None
            }
            _ => Outcome::None,
        }
    }

    /// Draw over `area`. `current` is the session the conversation shows;
    /// `status` goes in the footer.
    /// Draw over `area`. `current` is the session the conversation shows;
    /// `status` goes in the footer, before the key hints when `urgent`.
    pub fn draw(
        &self,
        f: &mut Frame,
        area: Rect,
        current: Option<&str>,
        status: &str,
        urgent: bool,
    ) {
        let [header, filter, body, footer] = Layout::vertical([
            Constraint::Length(1),
            Constraint::Length(1),
            Constraint::Min(1),
            Constraint::Length(1),
        ])
        .areas(area);
        let (unread, needs) = self.attention(None);
        let mut title = format!(
            "Workspace · {} session{}",
            self.len(),
            if self.len() == 1 { "" } else { "s" }
        );
        if unread > 0 {
            title.push_str(&format!(" · {unread} unread"));
        }
        if needs > 0 {
            title.push_str(&format!(
                " · {needs} need{} you",
                if needs == 1 { "s" } else { "" }
            ));
        }
        f.render_widget(
            Paragraph::new(Span::styled(
                truncate(&title, header.width as usize),
                Style::default().add_modifier(Modifier::REVERSED),
            )),
            header,
        );
        let filter_line = if self.editing {
            format!("/{}▏", escape_inline(&self.filter))
        } else if self.filter.is_empty() {
            "/ to filter".to_string()
        } else {
            format!("filter: {} · Esc clears", escape_inline(&self.filter))
        };
        f.render_widget(
            Paragraph::new(Span::styled(
                truncate(&filter_line, filter.width as usize),
                Style::default().add_modifier(Modifier::DIM),
            )),
            filter,
        );

        let wide = area.width >= TWO_PANES_MIN;
        self.wide.set(wide);
        let (list_area, detail_area) = if wide {
            let [l, d] =
                Layout::horizontal([Constraint::Percentage(45), Constraint::Percentage(55)])
                    .areas(body);
            (Some(l), Some(d))
        } else if self.pane == Pane::List {
            (Some(body), None)
        } else {
            (None, Some(body))
        };
        if let Some(a) = list_area {
            self.draw_list(f, a, current);
        }
        if let Some(a) = detail_area {
            self.draw_detail(f, a, current);
        }

        // Long and short forms; the short one when the status needs room.
        let (long, short) = match (self.editing, self.pane) {
            (true, _) => (
                "type to filter · Enter keep · Esc clear",
                "Enter keep · Esc clear",
            ),
            (false, Pane::List) => (
                "↑↓ move · Enter select · / filter · Ctrl+O inspect · Ctrl+N new · Esc back",
                "Enter select · / filter · Ctrl+O · Ctrl+N · Esc",
            ),
            (false, Pane::Detail) => (
                "Enter open · Ctrl+O inspect · ← list · Ctrl+N new · Esc list",
                "Enter open · Ctrl+O · Esc list",
            ),
        };
        let width = footer.width as usize;
        // An urgent status (a quit warning, a lost daemon) is never the part
        // cut off: the hints give way to it. Otherwise the status keeps at
        // least 24 columns.
        let need = if urgent { status.width() } else { 24 };
        let hints = [long, short, ""]
            .into_iter()
            .find(|h| h.width() + 2 + need.min(width) <= width || h.is_empty())
            .unwrap_or("");
        let room = width.saturating_sub(hints.width() + 2);
        let status = truncate(status, room);
        let pad = width.saturating_sub(status.width() + hints.width());
        f.render_widget(
            Paragraph::new(Line::from(vec![
                Span::styled(status, Style::default().add_modifier(Modifier::DIM)),
                Span::raw(" ".repeat(pad)),
                Span::raw(hints),
            ])),
            footer,
        );
    }

    fn draw_list(&self, f: &mut Frame, area: Rect, current: Option<&str>) {
        let focused = self.pane == Pane::List;
        let block = Block::default().borders(Borders::RIGHT);
        let inner = if self.wide.get() {
            let i = block.inner(area);
            f.render_widget(block, area);
            i
        } else {
            area
        };
        let visible = self.visible();
        let h = inner.height as usize;
        self.height.set(h);
        if visible.is_empty() {
            let text = if self.sessions.is_empty() {
                if self.loaded {
                    "No sessions yet. Ctrl+N starts one."
                } else {
                    "Loading sessions..."
                }
            } else {
                "No session matches the filter."
            };
            f.render_widget(
                Paragraph::new(Span::styled(
                    text,
                    Style::default().add_modifier(Modifier::DIM),
                )),
                inner,
            );
            return;
        }
        let at = self
            .selected
            .as_deref()
            .and_then(|s| visible.iter().position(|v| v.session == s))
            .unwrap_or(0);
        let top = self.top_for(at, visible.len(), h);
        let width = inner.width as usize;
        let lines: Vec<Line> = visible
            .iter()
            .enumerate()
            .skip(top)
            .take(h)
            .map(|(i, s)| {
                let here = Some(s.session.as_str()) == current;
                let draft = self.drafts.get(&s.session).map(String::as_str);
                let row = row_text(s, here, draft, width);
                let mut style = Style::default();
                if i == at {
                    style = if focused {
                        style.add_modifier(Modifier::REVERSED)
                    } else {
                        style.add_modifier(Modifier::UNDERLINED)
                    };
                }
                if s.needs_you.is_some() || s.unread() {
                    style = style.add_modifier(Modifier::BOLD);
                }
                Line::styled(row, style)
            })
            .collect();
        f.render_widget(Paragraph::new(lines), inner);
    }

    fn draw_detail(&self, f: &mut Frame, area: Rect, current: Option<&str>) {
        let Some(s) = self.selected.as_deref().and_then(|id| {
            self.visible()
                .into_iter()
                .find(|v| v.session == id)
                .cloned()
        }) else {
            // Nothing selected (an empty or filtered-out list): say so rather
            // than leave a blank pane Enter could act behind.
            let inner = Rect {
                x: area.x + 1,
                width: area.width.saturating_sub(1),
                ..area
            };
            f.render_widget(
                Paragraph::new(Span::styled(
                    "No session selected.",
                    Style::default().add_modifier(Modifier::DIM),
                )),
                inner,
            );
            return;
        };
        let bold = Style::default().add_modifier(Modifier::BOLD);
        let dim = Style::default().add_modifier(Modifier::DIM);
        let mut lines: Vec<Line> = Vec::new();
        let head = if self.pane == Pane::Detail {
            "▸ selected session"
        } else {
            "selected session"
        };
        lines.push(Line::styled(head, dim));
        let draft = self.drafts.get(&s.session);
        lines.push(Line::from(vec![
            Span::styled("title: ", bold),
            Span::raw(escape_inline(&title_of(&s))),
        ]));
        let mut state = vec![status_word(&s).to_string()];
        if s.unread() {
            state.push("unread answer".into());
        }
        if Some(s.session.as_str()) == current {
            state.push("open in the conversation".into());
        }
        if draft.is_some() {
            state.push("unsent draft".into());
        }
        lines.push(Line::from(vec![
            Span::styled("status: ", bold),
            Span::raw(format!(
                "{} · {} turn{}",
                state.join(" · "),
                s.turns,
                if s.turns == 1 { "" } else { "s" }
            )),
        ]));
        if let Some(n) = &s.needs_you {
            lines.push(Line::from(vec![
                Span::styled("needs you: ", bold),
                Span::raw(escape_inline(n)),
            ]));
        }
        lines.push(Line::styled(
            format!("id: {}", escape_inline(&s.session)),
            dim,
        ));
        if !s.last_prompt.is_empty() {
            lines.push(Line::raw(""));
            lines.push(Line::from(vec![
                Span::styled("you: ", bold),
                Span::raw(escape_inline(&s.last_prompt)),
            ]));
        }
        if let Some(d) = draft {
            lines.push(Line::raw(""));
            lines.push(Line::from(vec![
                Span::styled("draft: ", bold),
                Span::raw(escape_inline(first_line(d))),
            ]));
        }
        if !s.last_reply.is_empty() {
            lines.push(Line::raw(""));
            lines.push(Line::from(vec![
                Span::styled("latest answer: ", bold),
                Span::raw(format!("…{}", escape_inline(&s.last_reply))),
            ]));
        }
        lines.push(Line::raw(""));
        lines.push(Line::styled(
            if self.pane == Pane::Detail {
                "Enter opens the conversation."
            } else {
                "Enter selects; Enter again opens the conversation."
            },
            dim,
        ));
        let inner = Rect {
            x: area.x + 1,
            width: area.width.saturating_sub(1),
            ..area
        };
        f.render_widget(Paragraph::new(lines).wrap(Wrap { trim: false }), inner);
    }
}

/// The attention and state words of a row, as shown: attention first, and
/// the latest turn's state beside it when it is running (a session can
/// hold an unread answer while a newer turn runs).
fn row_words(s: &SessionSummary, draft: bool) -> String {
    let mut w = Vec::new();
    if s.needs_you.is_some() {
        w.push("needs you");
    }
    if s.unread() {
        w.push("unread");
    }
    if w.is_empty() || s.running() {
        w.push(status_word(s));
    }
    if draft {
        w.push("draft");
    }
    w.join(" · ")
}

fn status_word(s: &SessionSummary) -> &'static str {
    match s.status.as_str() {
        "new" => "new",
        "admitted" | "running" => "running",
        "done" => "done",
        "failed" => "failed",
        "cancelled" => "cancelled",
        _ => "interrupted",
    }
}

/// The first non-blank line of a draft.
fn first_line(d: &str) -> &str {
    d.lines().find(|l| !l.trim().is_empty()).unwrap_or("")
}

/// A session without a prompt yet is named by its draft, if any.
fn title_or_draft(s: &SessionSummary, draft: Option<&str>) -> String {
    match draft {
        Some(d) if s.title.trim().is_empty() => {
            let d = first_line(d)
                .split_whitespace()
                .collect::<Vec<_>>()
                .join(" ");
            format!("(draft) {d}")
        }
        _ => title_of(s),
    }
}

fn title_of(s: &SessionSummary) -> String {
    let t = s.title.split_whitespace().collect::<Vec<_>>().join(" ");
    if t.is_empty() {
        "(no prompt yet)".into()
    } else {
        t
    }
}

/// One list row: a text marker (`!` needs you, `*` unread, `>` running),
/// the title and the state words, cut to `width`.
fn row_text(s: &SessionSummary, here: bool, draft: Option<&str>, width: usize) -> String {
    let mark = if s.needs_you.is_some() {
        '!'
    } else if s.unread() {
        '*'
    } else if s.running() {
        '>'
    } else {
        ' '
    };
    let here = if here { '·' } else { ' ' };
    let words = format!(" {} · {}t", row_words(s, draft.is_some()), s.turns);
    let title_room = width.saturating_sub(3 + words.width()).max(8);
    let title = truncate(&escape_inline(&title_or_draft(s, draft)), title_room);
    let pad = title_room.saturating_sub(title.width());
    truncate(
        &format!("{mark}{here} {title}{}{words}", " ".repeat(pad)),
        width,
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use crossterm::event::{KeyCode, KeyEvent, KeyModifiers};

    fn summary(order: i64, id: &str, title: &str, status: &str) -> SessionSummary {
        SessionSummary {
            session: id.into(),
            order,
            title: title.into(),
            status: status.into(),
            turns: 1,
            ..Default::default()
        }
    }

    fn key(c: KeyCode) -> KeyEvent {
        KeyEvent::new(c, KeyModifiers::NONE)
    }

    #[test]
    fn an_older_read_never_replaces_a_newer_one() {
        let mut w = Workspace::default();
        w.update(10, vec![summary(1, "s-a", "a", "done")]);
        w.update(5, vec![summary(1, "s-a", "a", "running")]);
        assert_eq!(w.get("s-a").unwrap().status, "done");
    }

    #[test]
    fn the_selection_follows_its_session_through_filters() {
        let mut w = Workspace::default();
        w.update(
            1,
            vec![
                summary(1, "s-a", "alpha", "done"),
                summary(2, "s-b", "beta", "done"),
                summary(3, "s-c", "alphabet", "done"),
            ],
        );
        w.open(Some("s-c"));
        assert_eq!(w.selected.as_deref(), Some("s-c"));
        w.key(key(KeyCode::Char('/')));
        for c in "beta".chars() {
            w.key(key(KeyCode::Char(c)));
        }
        // The selected session is filtered out: the first match takes over.
        assert_eq!(w.selected.as_deref(), Some("s-b"));
        w.key(key(KeyCode::Esc));
        assert!(w.filter.is_empty() && !w.editing);
        assert_eq!(w.selected.as_deref(), Some("s-b"));
        // A filter of control characters and a too long paste stay bounded.
        w.key(key(KeyCode::Char('/')));
        assert!(w.paste(&format!("\u{1b}[2J{}", "x".repeat(500))));
        assert_eq!(w.filter.chars().count(), FILTER_MAX);
        assert!(!w.filter.contains('\u{1b}'));
    }

    #[test]
    fn rows_say_their_state_in_text() {
        let mut s = summary(1, "s-a", "t\u{1b}[31mitle", "failed");
        s.needs_you = Some("the reply failed".into());
        let row = row_text(&s, true, Some("d"), 60);
        assert!(row.starts_with("!·"), "{row}");
        assert!(row.contains("needs you") && row.contains("draft"), "{row}");
        assert!(!row.contains('\u{1b}'), "{row}");
        s.needs_you = None;
        s.answer_seq = 5;
        assert!(row_text(&s, false, None, 60).starts_with("* "));
        assert!(row_text(&s, false, None, 60).width() <= 60);
        // Very narrow: still within the width.
        assert!(row_text(&s, false, None, 4).width() <= 4);
    }
}
