//! Client state and rendering, kept free of terminal and socket IO so it can
//! be tested with ratatui's `TestBackend`.
//!
//! The transcript is rebuilt only from committed events the daemon sends.

use ratatui::layout::{Constraint, Layout, Position};
use ratatui::style::{Modifier, Style};
use ratatui::text::{Line, Span};
use ratatui::widgets::{Block, Borders, Paragraph, Wrap};
use ratatui::Frame;
use serde_json::Value;
use unicode_width::UnicodeWidthStr;

use super::inspector::{Inspector, Outcome as InspectorOutcome, TurnHead};
use crate::protocol::TurnSummary;
use crate::store::Event;

#[derive(Clone, Debug, PartialEq)]
pub enum Link {
    Starting,
    Connected { build: String },
    Reconnecting(String),
    Failed(String),
}

#[derive(Clone, Debug, PartialEq)]
pub enum TurnState {
    Waiting,
    Streaming,
    Done,
    Failed(String),
    Cancelled,
    Interrupted,
}

#[derive(Clone, Debug)]
pub struct Turn {
    pub turn: i64,
    pub prompt: String,
    pub attempt: i64,
    pub reply: String,
    pub reasoning_bytes: usize,
    pub state: TurnState,
    /// Earlier attempts' visible text, kept for honesty about retries.
    pub superseded: Vec<(i64, String, TurnState)>,
}

#[derive(Debug, PartialEq)]
pub enum Action {
    None,
    Submit(String),
    Cancel,
    Retry(i64),
    Quit,
    /// Fetch an Inspector trace page of a turn after a seq.
    Fetch {
        turn: i64,
        after: i64,
    },
}

#[derive(Default)]
pub struct Composer {
    pub text: String,
    /// Cursor as a byte index on a char boundary.
    pub cursor: usize,
}

impl Composer {
    pub fn insert(&mut self, c: char) {
        self.text.insert(self.cursor, c);
        self.cursor += c.len_utf8();
    }

    pub fn backspace(&mut self) {
        if let Some(c) = self.text[..self.cursor].chars().next_back() {
            self.cursor -= c.len_utf8();
            self.text.remove(self.cursor);
        }
    }

    pub fn delete(&mut self) {
        if self.cursor < self.text.len() {
            self.text.remove(self.cursor);
        }
    }

    pub fn left(&mut self) {
        if let Some(c) = self.text[..self.cursor].chars().next_back() {
            self.cursor -= c.len_utf8();
        }
    }

    pub fn right(&mut self) {
        if let Some(c) = self.text[self.cursor..].chars().next() {
            self.cursor += c.len_utf8();
        }
    }

    pub fn take(&mut self) -> String {
        self.cursor = 0;
        std::mem::take(&mut self.text)
    }
}

pub struct App {
    pub link: Link,
    pub session: Option<String>,
    pub turns: Vec<Turn>,
    pub composer: Composer,
    /// A prompt sent before the daemon answered; submitted once connected.
    pub queued: Option<String>,
    pub notice: Option<String>,
    pub cursor_seq: i64,
    /// Lines scrolled up from the bottom; 0 follows the latest text.
    pub scroll_up: u16,
    pub inspector: Option<Inspector>,
    /// The turn at the bottom of the transcript view, when scrolled back.
    viewed_turn: std::cell::Cell<Option<i64>>,
}

impl Default for App {
    fn default() -> Self {
        Self::new()
    }
}

/// Replace terminal control characters so recorded text cannot drive the terminal.
pub fn sanitize(s: &str) -> String {
    let mut out = String::with_capacity(s.len());
    for c in s.chars() {
        match c {
            '\n' | '\t' => out.push(c),
            c if c.is_control() => out.push_str(&format!("\\u{{{:x}}}", c as u32)),
            c => out.push(c),
        }
    }
    out
}

impl App {
    pub fn new() -> Self {
        App {
            link: Link::Starting,
            session: None,
            turns: Vec::new(),
            composer: Composer::default(),
            queued: None,
            notice: None,
            cursor_seq: 0,
            scroll_up: 0,
            inspector: None,
            viewed_turn: std::cell::Cell::new(None),
        }
    }

    /// Replace the transcript with the daemon's turn summaries, consistent
    /// with `high_water`; events after it follow through the watch.
    pub fn apply_snapshot(&mut self, high_water: i64, turns: Vec<TurnSummary>) {
        self.turns = turns
            .into_iter()
            .map(|t| Turn {
                turn: t.turn,
                prompt: t.prompt,
                attempt: t.attempt,
                reply: t.reply,
                reasoning_bytes: t.reasoning_bytes,
                state: state_of(&t.status, t.error),
                superseded: t
                    .superseded
                    .into_iter()
                    .map(|(a, text, s)| (a, text, state_of(&s, None)))
                    .collect(),
            })
            .collect();
        self.cursor_seq = high_water;
        self.sync_heads();
    }

    fn heads(&self) -> Vec<TurnHead> {
        self.turns
            .iter()
            .map(|t| TurnHead {
                turn: t.turn,
                prompt: t.prompt.clone(),
                state: state_word(&t.state).to_string(),
            })
            .collect()
    }

    fn sync_heads(&mut self) {
        let heads = self.heads();
        if let Some(ins) = &mut self.inspector {
            ins.set_heads(heads);
        }
    }

    /// Ctrl+O: inspect the turn scrolled to, else the latest activity.
    fn open_inspector(&mut self) -> Action {
        let Some(session) = self.session.clone() else {
            self.notice = Some("Not connected yet; nothing to inspect.".into());
            return Action::None;
        };
        let Some(last) = self.turns.last().map(|t| t.turn) else {
            self.notice = Some("Nothing to inspect yet.".into());
            return Action::None;
        };
        let (turn, latest) = match self.viewed_turn.get() {
            Some(t) if self.scroll_up > 0 => (t, false),
            _ => (last, true),
        };
        let mut ins = Inspector::open(session, self.heads(), turn, latest);
        let fetch = ins.wanted();
        self.inspector = Some(ins);
        match fetch {
            Some((turn, after)) => Action::Fetch { turn, after },
            None => Action::None,
        }
    }

    /// After a lost trace request or a reconnect: what to fetch now.
    pub fn trace_retry(&mut self, failed: Option<i64>) -> Action {
        let Some(ins) = &mut self.inspector else {
            return Action::None;
        };
        if let Some(t) = failed {
            ins.page_failed(t);
        }
        match ins.wanted() {
            Some((turn, after)) => Action::Fetch { turn, after },
            None => Action::None,
        }
    }

    /// A trace page for the Inspector arrived.
    pub fn trace_page(&mut self, turn: i64, events: Vec<Event>, full: bool) -> Action {
        match &mut self.inspector {
            Some(ins) => match ins.page(turn, events, full) {
                InspectorOutcome::Fetch { turn, after } => Action::Fetch { turn, after },
                _ => Action::None,
            },
            None => Action::None,
        }
    }

    pub fn running(&self) -> bool {
        self.turns
            .last()
            .is_some_and(|t| matches!(t.state, TurnState::Waiting | TurnState::Streaming))
    }

    fn retryable(&self) -> Option<i64> {
        self.turns.last().and_then(|t| {
            matches!(
                t.state,
                TurnState::Interrupted | TurnState::Failed(_) | TurnState::Cancelled
            )
            .then_some(t.turn)
        })
    }

    pub fn key(&mut self, key: crossterm::event::KeyEvent) -> Action {
        use crossterm::event::{KeyCode, KeyEventKind, KeyModifiers};
        if key.kind == KeyEventKind::Release {
            return Action::None;
        }
        let ctrl = key.modifiers.contains(KeyModifiers::CONTROL);
        if let Some(ins) = &mut self.inspector {
            return match key.code {
                KeyCode::Char('q') | KeyCode::Char('d') if ctrl => Action::Quit,
                KeyCode::Char('o') if ctrl => {
                    self.inspector = None;
                    Action::None
                }
                _ => match ins.key(key) {
                    InspectorOutcome::Close => {
                        self.inspector = None;
                        Action::None
                    }
                    InspectorOutcome::Fetch { turn, after } => Action::Fetch { turn, after },
                    InspectorOutcome::None => Action::None,
                },
            };
        }
        match key.code {
            KeyCode::Char('q') | KeyCode::Char('d') if ctrl => Action::Quit,
            KeyCode::Char('o') if ctrl => self.open_inspector(),
            KeyCode::Char('c') if ctrl => {
                if self.running() {
                    Action::Cancel
                } else if self.queued.is_some() {
                    self.composer.text = self.queued.take().unwrap_or_default();
                    self.composer.cursor = self.composer.text.len();
                    self.notice = Some("Unsent prompt returned to the composer.".into());
                    Action::None
                } else {
                    self.notice = Some("Nothing is running. Ctrl+Q detaches.".into());
                    Action::None
                }
            }
            KeyCode::Char('r') if ctrl => match self.retryable() {
                Some(t) if !self.running() => Action::Retry(t),
                _ => {
                    self.notice = Some("Nothing to retry.".into());
                    Action::None
                }
            },
            KeyCode::Char('u') if ctrl => {
                self.composer.take();
                Action::None
            }
            KeyCode::Char(c) if !ctrl => {
                self.composer.insert(c);
                Action::None
            }
            KeyCode::Backspace => {
                self.composer.backspace();
                Action::None
            }
            KeyCode::Delete => {
                self.composer.delete();
                Action::None
            }
            KeyCode::Left => {
                self.composer.left();
                Action::None
            }
            KeyCode::Right => {
                self.composer.right();
                Action::None
            }
            KeyCode::Home => {
                self.composer.cursor = 0;
                Action::None
            }
            KeyCode::End => {
                self.composer.cursor = self.composer.text.len();
                Action::None
            }
            KeyCode::PageUp => {
                self.scroll_up = self.scroll_up.saturating_add(10);
                Action::None
            }
            KeyCode::PageDown => {
                self.scroll_up = self.scroll_up.saturating_sub(10);
                Action::None
            }
            KeyCode::Enter => {
                if self.composer.text.trim().is_empty() {
                    return Action::None;
                }
                // The daemon decides whether the session is busy: during
                // history catch-up the local view can still be behind.
                if self.queued.is_some() {
                    self.notice = Some("One prompt is already waiting to be sent.".into());
                    return Action::None;
                }
                Action::Submit(self.composer.take())
            }
            _ => Action::None,
        }
    }

    pub fn apply(&mut self, e: &Event) {
        if e.seq <= self.cursor_seq {
            return;
        }
        self.cursor_seq = e.seq;
        self.apply_transcript(e);
        if e.kind != "stream.frame" {
            self.sync_heads();
        }
        if let Some(ins) = &mut self.inspector {
            ins.live(e);
        }
    }

    fn apply_transcript(&mut self, e: &Event) {
        let turn_no = e.turn.unwrap_or(0);
        let attempt = e.attempt.unwrap_or(1);
        if e.kind == "turn.admitted" {
            self.turns.push(Turn {
                turn: turn_no,
                prompt: e.data["text"].as_str().unwrap_or("").to_string(),
                attempt,
                reply: String::new(),
                reasoning_bytes: 0,
                state: TurnState::Waiting,
                superseded: Vec::new(),
            });
            self.scroll_up = 0;
            return;
        }
        let Some(t) = self.turns.iter_mut().find(|t| t.turn == turn_no) else {
            return;
        };
        match e.kind.as_str() {
            "attempt.retry_admitted" => {
                let old = std::mem::take(&mut t.reply);
                t.superseded.push((t.attempt, old, t.state.clone()));
                t.attempt = attempt;
                t.reasoning_bytes = 0;
                t.state = TurnState::Waiting;
            }
            "attempt.started" if attempt == t.attempt => t.state = TurnState::Streaming,
            "stream.frame" if attempt == t.attempt => {
                if let Some(chunks) = e.data["chunks"].as_array() {
                    for c in chunks {
                        match c["k"].as_str() {
                            Some("text") => t.reply.push_str(c["t"].as_str().unwrap_or("")),
                            Some("reasoning") => {
                                t.reasoning_bytes += c["t"].as_str().map_or(0, str::len)
                            }
                            _ => {}
                        }
                    }
                }
            }
            "attempt.settled" if attempt == t.attempt => t.state = TurnState::Done,
            "attempt.failed" if attempt == t.attempt => {
                t.state = TurnState::Failed(
                    e.data["error"]
                        .as_str()
                        .unwrap_or("unknown error")
                        .to_string(),
                )
            }
            "attempt.cancelled" if attempt == t.attempt => t.state = TurnState::Cancelled,
            "attempt.interrupted" if attempt == t.attempt => t.state = TurnState::Interrupted,
            _ => {}
        }
    }

    fn status_text(&self) -> String {
        match &self.link {
            Link::Starting => "starting smiddy daemon...".into(),
            Link::Connected { build } => format!("connected · daemon {build}"),
            Link::Reconnecting(m) => format!("reconnecting: {m}"),
            Link::Failed(m) => format!("cannot reach the daemon: {m}"),
        }
    }

    fn transcript(&self) -> Vec<Line<'static>> {
        let bold = Style::default().add_modifier(Modifier::BOLD);
        let dim = Style::default().add_modifier(Modifier::DIM);
        let mut lines: Vec<Line<'static>> = Vec::new();
        if self.turns.is_empty() && self.queued.is_none() {
            lines.push(Line::styled(
                "Type a prompt and press Enter. Replies keep running if you detach.",
                dim,
            ));
        }
        for t in &self.turns {
            if !lines.is_empty() {
                lines.push(Line::raw(""));
            }
            push_text(&mut lines, "you: ", bold, &t.prompt);
            for (a, text, state) in &t.superseded {
                let label = format!("attempt {a} ({}): ", state_word(state));
                push_text(&mut lines, &label, dim, text);
            }
            if !t.reply.is_empty() {
                push_text(&mut lines, "smiddy: ", bold, &t.reply);
            }
            let activity = match &t.state {
                TurnState::Waiting => Some("waiting for the provider...".to_string()),
                TurnState::Streaming if t.reply.is_empty() && t.reasoning_bytes > 0 => {
                    Some("thinking...".into())
                }
                TurnState::Streaming => Some("streaming...".into()),
                TurnState::Done => None,
                TurnState::Failed(m) => {
                    Some(format!("failed: {m}. Ctrl+R retries as a new attempt."))
                }
                TurnState::Cancelled => Some("cancelled. Ctrl+R retries as a new attempt.".into()),
                TurnState::Interrupted => Some(
                    "interrupted: the daemon stopped before this reply finished. Ctrl+R retries as a new, possibly billed attempt."
                        .into(),
                ),
            };
            if let Some(a) = activity {
                lines.push(Line::styled(format!("  [{a}]"), dim));
            }
        }
        if let Link::Failed(m) = &self.link {
            if !lines.is_empty() {
                lines.push(Line::raw(""));
            }
            push_text(&mut lines, "error: ", bold, m);
            lines.push(Line::styled(
                "  [your draft is kept; fix the problem and start smiddy again]",
                dim,
            ));
        }
        if let Some(q) = &self.queued {
            if !lines.is_empty() {
                lines.push(Line::raw(""));
            }
            push_text(&mut lines, "you: ", bold, q);
            lines.push(Line::styled("  [will send when the daemon is ready]", dim));
        }
        lines
    }

    pub fn draw(&self, f: &mut Frame) {
        let area = f.area();
        if let Some(ins) = &self.inspector {
            let mut status = self.status_text();
            if let Some(n) = &self.notice {
                status = format!("{n} · {status}");
            }
            ins.draw(f, area, &status);
            return;
        }
        let composer_h = composer_height(&self.composer.text, area.width);
        let [main, status, composer] = Layout::vertical([
            Constraint::Min(1),
            Constraint::Length(1),
            Constraint::Length(composer_h),
        ])
        .areas(area);

        let lines = self.transcript();
        let para = Paragraph::new(lines).wrap(Wrap { trim: false });
        let total = para.line_count(main.width) as u16;
        let max_scroll = total.saturating_sub(main.height);
        let scroll = max_scroll.saturating_sub(self.scroll_up.min(max_scroll));
        f.render_widget(para.scroll((scroll, 0)), main);
        self.viewed_turn
            .set(self.turn_at_line(main.width, scroll + main.height.saturating_sub(1)));

        let mut status_line = self.status_text();
        if let Some(n) = &self.notice {
            status_line = format!("{n} · {status_line}");
        }
        let hints = if self.running() {
            "Ctrl+C cancel · Ctrl+O inspect · Ctrl+Q detach"
        } else if self.retryable().is_some() {
            "Enter send · Ctrl+R retry · Ctrl+O inspect · Ctrl+Q detach"
        } else if !self.turns.is_empty() {
            "Enter send · Ctrl+O inspect · Ctrl+Q detach"
        } else {
            "Enter send · Ctrl+Q detach"
        };
        let width = status.width as usize;
        let room = width.saturating_sub(hints.width() + 1);
        let shown: String = truncate_width(&status_line, room);
        let pad = width.saturating_sub(shown.width() + hints.width());
        f.render_widget(
            Paragraph::new(Line::from(vec![
                Span::styled(shown, Style::default().add_modifier(Modifier::REVERSED)),
                Span::raw(" ".repeat(pad)),
                Span::styled(hints, Style::default().add_modifier(Modifier::DIM)),
            ])),
            status,
        );

        let block = Block::default().borders(Borders::TOP).title(" prompt ");
        let inner = block.inner(composer);
        f.render_widget(
            Paragraph::new(sanitize(&self.composer.text))
                .wrap(Wrap { trim: false })
                .block(block),
            composer,
        );
        if inner.width > 0 && inner.height > 0 {
            let before = sanitize(&self.composer.text[..self.composer.cursor]);
            let col = before.width() as u16;
            let (row, col) = (col / inner.width, col % inner.width);
            f.set_cursor_position(Position::new(
                inner.x + col,
                inner.y + row.min(inner.height - 1),
            ));
        }
    }
}

impl App {
    /// The turn whose text covers wrapped line `line` of the transcript.
    fn turn_at_line(&self, width: u16, line: u16) -> Option<i64> {
        let mut seen = 0usize;
        let mut found = None;
        let lines = self.transcript_with_turns();
        for (l, turn) in lines {
            seen += Paragraph::new(l)
                .wrap(Wrap { trim: false })
                .line_count(width)
                .max(1);
            if turn.is_some() {
                found = turn;
            }
            if seen > line as usize {
                break;
            }
        }
        found
    }

    fn transcript_with_turns(&self) -> Vec<(Line<'static>, Option<i64>)> {
        // Mirror `transcript`: blank separators then each turn's lines.
        let lines = self.transcript();
        let mut owners = Vec::with_capacity(lines.len());
        let mut turn_iter = self.turns.iter().map(|t| t.turn);
        let mut current: Option<i64> = None;
        for l in &lines {
            let starts_turn = l.spans.first().is_some_and(|s| s.content == "you: ");
            if starts_turn {
                current = turn_iter.next().or(current);
            }
            owners.push(current);
        }
        lines.into_iter().zip(owners).collect()
    }
}

fn state_of(status: &str, error: Option<String>) -> TurnState {
    match status {
        "admitted" => TurnState::Waiting,
        "running" => TurnState::Streaming,
        "done" => TurnState::Done,
        "failed" => TurnState::Failed(error.unwrap_or_else(|| "unknown error".into())),
        "cancelled" => TurnState::Cancelled,
        _ => TurnState::Interrupted,
    }
}

fn state_word(s: &TurnState) -> &'static str {
    match s {
        TurnState::Waiting | TurnState::Streaming => "running",
        TurnState::Done => "done",
        TurnState::Failed(_) => "failed",
        TurnState::Cancelled => "cancelled",
        TurnState::Interrupted => "interrupted",
    }
}

fn push_text(lines: &mut Vec<Line<'static>>, label: &str, style: Style, text: &str) {
    let text = sanitize(text);
    let mut first = true;
    for l in text.split('\n') {
        if first {
            lines.push(Line::from(vec![
                Span::styled(label.to_string(), style),
                Span::raw(l.to_string()),
            ]));
            first = false;
        } else {
            lines.push(Line::raw(l.to_string()));
        }
    }
}

fn composer_height(text: &str, width: u16) -> u16 {
    let w = width.max(1) as usize;
    let rows = (sanitize(text).width() + 1).div_ceil(w).max(1);
    (rows as u16 + 1).min(8)
}

fn truncate_width(s: &str, max: usize) -> String {
    let mut out = String::new();
    for c in s.chars() {
        if out.width() + c.to_string().width() > max {
            break;
        }
        out.push(c);
    }
    out
}

/// Text from a frame event's chunks, for tests and tools.
pub fn frame_text(data: &Value) -> String {
    data["chunks"]
        .as_array()
        .map(|cs| {
            cs.iter()
                .filter(|c| c["k"] == "text")
                .filter_map(|c| c["t"].as_str())
                .collect()
        })
        .unwrap_or_default()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crossterm::event::{KeyCode, KeyEvent, KeyModifiers};
    use ratatui::backend::TestBackend;
    use ratatui::Terminal;

    fn key(c: KeyCode) -> KeyEvent {
        KeyEvent::new(c, KeyModifiers::NONE)
    }

    #[test]
    fn composer_edits_multibyte() {
        let mut app = App::new();
        for c in "h\u{e9}!".chars() {
            app.key(key(KeyCode::Char(c)));
        }
        app.key(key(KeyCode::Left));
        app.key(key(KeyCode::Backspace));
        assert_eq!(app.composer.text, "h!");
        assert_eq!(app.key(key(KeyCode::Enter)), Action::Submit("h!".into()));
    }

    #[test]
    fn control_characters_are_escaped() {
        assert_eq!(sanitize("a\u{1b}[2Jb"), "a\\u{1b}[2Jb");
    }

    #[test]
    fn renders_at_small_size_before_connect() {
        let mut app = App::new();
        for c in "early".chars() {
            app.key(key(KeyCode::Char(c)));
        }
        let mut term = Terminal::new(TestBackend::new(80, 24)).unwrap();
        term.draw(|f| app.draw(f)).unwrap();
        let buf = format!("{:?}", term.backend().buffer());
        assert!(buf.contains("starting smiddy daemon"));
        assert!(buf.contains("early"));
    }
}
