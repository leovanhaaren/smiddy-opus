//! Client state and rendering, kept free of terminal and socket IO so it can
//! be tested with ratatui's `TestBackend`.
//!
//! The transcript is rebuilt only from committed events the daemon sends.

use ratatui::layout::{Constraint, Layout, Position};
use ratatui::style::{Modifier, Style};
use ratatui::text::{Line, Span};
use ratatui::widgets::{Block, Borders, Paragraph};
use ratatui::Frame;
use serde_json::Value;
use unicode_width::{UnicodeWidthChar, UnicodeWidthStr};

use super::inspector::{Inspector, Outcome as InspectorOutcome, TurnHead};
use super::workspace::{Outcome as WorkspaceOutcome, Workspace};
use crate::protocol::TurnSummary;
use crate::store::Event;

#[derive(Clone, Debug, PartialEq)]
pub enum Link {
    Starting,
    Connected {
        build: String,
        pid: u32,
    },
    Reconnecting(String),
    /// `smiddy stop` is draining the daemon; the client will not restart it.
    Stopping {
        running: usize,
    },
    Stopped,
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
    /// Bytes of this turn's texts the daemon left out of a summary that
    /// would not fit one message.
    pub cut_bytes: usize,
    /// Earlier attempts not shown, for the same reason.
    pub cut_attempts: usize,
    pub state: TurnState,
    /// The seq of this turn's `attempt.settled`, when this client applied
    /// it live: its answer, for the seen marker once drawn.
    pub settled_at: Option<i64>,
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
    /// Ctrl+Q again after the quit warning.
    ConfirmQuit,
    /// Fetch an Inspector trace page of a turn after a seq; `token` comes
    /// back with the answer.
    Fetch {
        turn: i64,
        after: i64,
        token: u64,
    },
    /// Switch the conversation to another session; with `inspect`, open
    /// the Inspector on it at its latest activity.
    Open {
        session: String,
        inspect: bool,
    },
    /// Start a new session and switch to it.
    NewSession,
}

/// Shelved drafts kept per session.
const SHELF_MAX: usize = 16;

/// What one session's view keeps in this client while another session is
/// shown: its transcript, draft, scroll, follow and Inspector state. Kept in
/// memory only, for the life of the client.
#[derive(Default)]
struct Parked {
    turns: Vec<Turn>,
    composer: Composer,
    shelved: Vec<String>,
    cursor_seq: i64,
    backfill_before: Option<i64>,
    anchor: Option<usize>,
    view: (usize, usize, usize),
    inspector: Option<Inspector>,
    /// The Workspace filter last used from this session.
    filter: String,
}

/// The client action for an Inspector outcome that needs one.
fn outcome(o: InspectorOutcome) -> Action {
    match o {
        InspectorOutcome::Fetch { turn, after, token } => Action::Fetch { turn, after, token },
        _ => Action::None,
    }
}

/// Why a notice is shown; notices tied to a state clear with that state.
#[derive(Clone, Copy, Debug, PartialEq)]
pub enum NoticeKind {
    /// Cleared on the next key press or when the reply it refers to ends.
    Transient,
    /// Stays until the user acts on it (for example a returned prompt).
    Sticky,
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

    pub fn insert_str(&mut self, s: &str) {
        self.text.insert_str(self.cursor, s);
        self.cursor += s.len();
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

    pub fn set(&mut self, text: String) {
        self.cursor = text.len();
        self.text = text;
    }
}

pub struct App {
    pub link: Link,
    pub session: Option<String>,
    pub turns: Vec<Turn>,
    pub composer: Composer,
    /// A prompt waiting to be sent: before the daemon answered, or while an
    /// earlier submit is still unacknowledged. Sent as soon as possible.
    pub queued: Option<String>,
    pub notice: Option<(String, NoticeKind)>,
    pub cursor_seq: i64,
    /// Earlier turns still to be paged in, before this turn; kept across
    /// reconnects so a lost connection does not lose older history.
    pub backfill_before: Option<i64>,
    /// Where the transcript view starts, in wrapped rows from the top, when
    /// the user scrolled away from the end; `None` follows the latest text.
    pub anchor: Option<usize>,
    /// Top row, height and bottom-most top row of the transcript area at
    /// the last draw.
    view: std::cell::Cell<(usize, usize, usize)>,
    /// The first Ctrl+Q warned that leaving discards something; the next
    /// key either confirms (Ctrl+Q) or only dismisses the warning.
    pub confirming_quit: bool,
    /// The text of that warning. It is part of the confirmation state, not
    /// a notice: no notice that arrives meanwhile can replace it, so the
    /// next Ctrl+Q never acts on a warning the user could not read.
    quit_warning: String,
    pub inspector: Option<Inspector>,
    /// Width of the transcript area at the last draw, to map the anchor to
    /// the turn it shows without waiting for the next draw.
    view_width: std::cell::Cell<usize>,
    /// Every session, for the Workspace and the attention count.
    pub workspace: Workspace,
    /// The Workspace is shown over the conversation (or Inspector), which
    /// it returns to.
    pub workspace_open: bool,
    /// Drafts put aside with Ctrl+C in this session, newest last.
    pub shelved: Vec<String>,
    /// Other sessions' views, by session id.
    parked: std::collections::HashMap<String, Parked>,
    /// Seen markers asked for on the current connection, by session; reset
    /// on every new connection, since an answer may have been lost with it.
    seen_sent: std::collections::HashMap<String, i64>,
    /// Sessions whose last seen marker the daemon refused on this
    /// connection; not asked again until the next one.
    seen_refused: std::collections::HashSet<String>,
    /// The newest settled answer the last draw put on screen in a
    /// conversation following its end: (session, answer seq).
    drawn_answer: std::cell::RefCell<Option<(String, i64)>>,
    /// The running reply the last frame showed (conversation or Inspector):
    /// (session, turn, attempt). Ctrl+C cancels only that one.
    drawn_running: std::cell::RefCell<Option<(String, i64, i64)>>,
    /// Open the Inspector once the switched-to session's history loaded,
    /// unless the user gave input since (the generation then differs).
    pending_inspect: Option<u64>,
    /// The shown session's Inspector, kept while its conversation has the
    /// keyboard; Ctrl+O shows it again.
    inspector_parked: Option<Inspector>,
    /// Counts changes of the view that owns the keyboard.
    view_changes: u64,
}

impl Default for App {
    fn default() -> Self {
        Self::new()
    }
}

/// Make recorded text safe and visible on a terminal: tabs become spaces
/// (ratatui drops control characters, which would lose indentation) and
/// other control characters are shown escaped.
pub fn sanitize(s: &str) -> String {
    let mut out = String::with_capacity(s.len());
    for c in s.chars() {
        match c {
            '\n' => out.push(c),
            '\t' => out.push_str("    "),
            c if c.is_control() => out.push_str(&format!("\\u{{{:x}}}", c as u32)),
            c => out.push(c),
        }
    }
    out
}

/// Wrap one logical line into rows of at most `width` columns, breaking at
/// the last space when possible. Returns byte ranges into `s`.
fn wrap_ranges(s: &str, width: usize) -> Vec<(usize, usize)> {
    let width = width.max(1);
    let mut rows = Vec::new();
    let mut start = 0;
    let mut col = 0;
    let mut last_space: Option<usize> = None;
    let mut i = 0;
    while i < s.len() {
        let c = s[i..].chars().next().unwrap();
        let w = c.width().unwrap_or(0);
        if col + w > width && i > start {
            let cut = match last_space {
                Some(sp) if sp > start => sp + 1,
                _ => i,
            };
            rows.push((start, cut));
            start = cut;
            col = s[start..i].width();
            last_space = None;
            continue;
        }
        if c == ' ' {
            last_space = Some(i);
        }
        col += w;
        i += c.len_utf8();
    }
    rows.push((start, s.len()));
    rows
}

/// Wrap styled lines into rows that fit `width`.
fn wrap_lines(lines: Vec<Line<'static>>, width: usize) -> Vec<Line<'static>> {
    let mut out = Vec::new();
    for line in lines {
        let style = line.style;
        let text: String = line.spans.iter().map(|s| s.content.as_ref()).collect();
        // Map byte offsets back to spans so styles survive wrapping.
        let mut bounds = Vec::new();
        let mut at = 0;
        for s in &line.spans {
            bounds.push((at, at + s.content.len(), s.style));
            at += s.content.len();
        }
        for (a, b) in wrap_ranges(&text, width) {
            let mut spans = Vec::new();
            for &(s0, s1, st) in &bounds {
                let (x, y) = (s0.max(a), s1.min(b));
                if x < y {
                    spans.push(Span::styled(text[x..y].to_string(), st));
                }
            }
            out.push(Line::from(spans).style(style));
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
            anchor: None,
            view: std::cell::Cell::new((0, 0, 0)),
            backfill_before: None,
            confirming_quit: false,
            quit_warning: String::new(),
            inspector: None,
            view_width: std::cell::Cell::new(80),
            workspace: Workspace::default(),
            workspace_open: false,
            shelved: Vec::new(),
            parked: std::collections::HashMap::new(),
            seen_sent: std::collections::HashMap::new(),
            seen_refused: std::collections::HashSet::new(),
            pending_inspect: None,
            inspector_parked: None,
            drawn_answer: std::cell::RefCell::new(None),
            drawn_running: std::cell::RefCell::new(None),
            view_changes: 0,
        }
    }

    /// Show `session`'s conversation, keeping the current session's view to
    /// come back to. Its Inspector state is kept too, but the conversation
    /// gets the keyboard: Ctrl+O shows the Inspector again. Returns whether
    /// the session's history must be loaded.
    pub fn switch_to(&mut self, session: &str) -> bool {
        let loading = self.switch_view(session);
        self.park_inspector();
        loading
    }

    /// Hide the shown Inspector behind its conversation. Every way an
    /// Inspector leaves the screen goes through here or `Parked`: requests
    /// it has out are answered to nobody, so it forgets them and asks again
    /// when shown.
    fn park_inspector(&mut self) {
        if let Some(mut ins) = self.inspector.take() {
            ins.forget_pending();
            self.inspector_parked = Some(ins);
        }
    }

    /// Show `session` with its Inspector as it was left (Ctrl+O from the
    /// Workspace).
    pub fn switch_to_inspect(&mut self, session: &str) -> bool {
        self.switch_view(session)
    }

    fn switch_view(&mut self, session: &str) -> bool {
        // An Inspector parked behind this session's conversation goes with it.
        if let Some(ins) = self.inspector_parked.take() {
            if self.inspector.is_none() {
                self.inspector = Some(ins);
            }
        }
        if self.session.as_deref() == Some(session) {
            return self.cursor_seq == 0;
        }
        let back = self.parked.remove(session).unwrap_or_default();
        let mut away = Parked {
            turns: std::mem::replace(&mut self.turns, back.turns),
            composer: std::mem::replace(&mut self.composer, back.composer),
            shelved: std::mem::replace(&mut self.shelved, back.shelved),
            cursor_seq: std::mem::replace(&mut self.cursor_seq, back.cursor_seq),
            backfill_before: std::mem::replace(&mut self.backfill_before, back.backfill_before),
            anchor: std::mem::replace(&mut self.anchor, back.anchor),
            view: self.view.replace(back.view),
            inspector: std::mem::replace(&mut self.inspector, back.inspector),
            filter: std::mem::replace(&mut self.workspace.filter, back.filter),
        };
        // Requests of the parked Inspector are answered to nobody; it asks
        // again when shown.
        if let Some(ins) = &mut away.inspector {
            ins.forget_pending();
        }
        if let Some(old) = self.session.replace(session.to_string()) {
            self.parked.insert(old, away);
        }
        self.pending_inspect = None;
        self.close_workspace();
        self.clear_transient();
        self.cursor_seq == 0
    }

    /// Return a refused or lost prompt to the session it was sent from,
    /// which may no longer be the one shown.
    pub fn give_back_to(&mut self, session: &str, text: String) -> bool {
        let shown = if self.session.as_deref().is_none_or(|s| s == session) {
            self.give_back(text);
            true
        } else {
            let p = self.parked.entry(session.to_string()).or_default();
            if p.composer.text.is_empty() {
                p.composer.set(text);
            } else {
                let joined = format!("{text}\n{}", p.composer.text);
                p.composer.set(joined);
            }
            false
        };
        // The Workspace may be open over it: its rows, detail and filter
        // know the returned draft at once.
        self.sync_drafts();
        shown
    }

    /// A seen marker could not be recorded. It is not asked for again on
    /// this connection (a refusal would repeat at once); `seen_retry` asks
    /// again after a reconnect.
    pub fn seen_failed(&mut self, session: &str, through: i64) {
        if self.seen_sent.get(session) == Some(&through) {
            self.seen_refused.insert(session.to_string());
        }
    }

    /// A new connection: any marker asked for before may not have been
    /// recorded (refused, or its answer lost with the connection), so all
    /// are asked again as due. The daemon ignores a marker that does not
    /// move forward.
    pub fn seen_retry(&mut self) {
        self.seen_refused.clear();
        self.seen_sent.clear();
    }

    /// Unread answers and sessions needing the user, other than the one
    /// shown (whose state the conversation itself shows).
    pub fn attention(&self) -> (usize, usize) {
        self.workspace.attention(self.session.as_deref())
    }

    /// Drafts kept in this client, the current one and shelved ones in any
    /// session.
    pub fn unsent_drafts(&self) -> usize {
        let here = !self.composer.text.trim().is_empty() as usize + self.shelved.len();
        here + self
            .parked
            .values()
            .map(|p| !p.composer.text.trim().is_empty() as usize + p.shelved.len())
            .sum::<usize>()
    }

    /// The session whose draft or Inspector would act on a key: the
    /// conversation is visible.
    fn conversation_visible(&self) -> bool {
        !self.workspace_open && self.inspector.is_none()
    }

    /// A seen marker to record, asked right after a draw: the newest
    /// settled answer that draw put on screen, in a conversation following
    /// its end, that the daemon has not recorded or been asked for.
    pub fn seen_due(&mut self) -> Option<(String, i64)> {
        if !matches!(self.link, Link::Connected { .. }) {
            return None;
        }
        let (session, through) = self.drawn_answer.borrow().clone()?;
        if self.session.as_deref() != Some(session.as_str()) {
            return None;
        }
        if self.seen_refused.contains(&session) {
            return None;
        }
        let known = self.workspace.get(&session).map_or(0, |s| s.seen_through);
        let sent = self.seen_sent.get(&session).copied().unwrap_or(0);
        if through > known.max(sent) {
            self.seen_sent.insert(session.clone(), through);
            Some((session, through))
        } else {
            None
        }
    }

    /// The seq of the newest settled answer among turns with rows in
    /// `on_screen`: from the live settlement this client applied, or, for
    /// history loaded as a snapshot, the Workspace's newest answer when its
    /// turn is on screen and done.
    fn shown_answer(&self, on_screen: &[Option<i64>]) -> Option<i64> {
        let visible = |turn: i64| on_screen.contains(&Some(turn));
        let mut best = None;
        for t in &self.turns {
            if t.state == TurnState::Done && visible(t.turn) {
                if let Some(seq) = t.settled_at {
                    best = best.max(Some(seq));
                }
            }
        }
        if let Some(s) = self.session.as_deref().and_then(|s| self.workspace.get(s)) {
            let done = self
                .turns
                .iter()
                .any(|t| t.turn == s.answer_turn && t.state == TurnState::Done);
            if s.answer_seq > 0 && done && visible(s.answer_turn) {
                best = best.max(Some(s.answer_seq));
            }
        }
        best
    }

    /// The switched-to session's history loaded: open the Inspector if the
    /// Workspace asked for it.
    pub fn history_loaded(&mut self) -> Action {
        self.inspect_if_pending()
    }

    /// Whether the shown session's history is here up to what the
    /// Workspace advertised: loaded at all, and no turn behind.
    fn inspect_ready(&self) -> bool {
        let behind = self
            .session
            .as_deref()
            .and_then(|s| self.workspace.get(s))
            .is_some_and(|s| s.turns > self.turns.last().map_or(0, |t| t.turn));
        self.cursor_seq > 0 && !self.turns.is_empty() && !behind
    }

    /// Open the Inspector asked for with Ctrl+O once there is something to
    /// inspect, if no key or paste came since.
    fn inspect_if_pending(&mut self) -> Action {
        let Some(asked) = self.pending_inspect else {
            return Action::None;
        };
        if asked != self.view_changes || !self.conversation_visible() {
            self.pending_inspect = None;
            return Action::None;
        }
        if !self.inspect_ready() {
            return Action::None;
        }
        self.pending_inspect = None;
        self.show_inspector()
    }

    /// Changes with every key or paste the user gives: an answer that
    /// arrives later than the user's next input must not take the view
    /// that input went to.
    pub fn view_gen(&self) -> u64 {
        self.view_changes
    }

    /// Open the Inspector after switching (Ctrl+O in the Workspace).
    pub fn inspect_after_switch(&mut self) -> Action {
        self.inspect_when_ready()
    }

    /// Every Ctrl+O that may come before the history: open now when the
    /// shown session's history is here up to what the Workspace advertised,
    /// else once it is, unless a key or paste comes first.
    fn inspect_when_ready(&mut self) -> Action {
        if self.inspector.is_some() {
            return Action::None;
        }
        self.pending_inspect = Some(self.view_changes);
        self.inspect_if_pending()
    }

    /// The pending inspection, if what it waits for is already here.
    fn inspect_if_pending_now(&mut self) -> Action {
        self.inspect_if_pending()
    }

    /// Switch to `session` from the Workspace (the same session only
    /// closes it). A prompt still waiting to be sent pins the conversation
    /// to its session until it went out.
    fn open_action(&mut self, session: String, inspect: bool) -> Action {
        if self.session.as_deref() == Some(session.as_str()) {
            self.close_workspace();
            // Enter opens the conversation; Ctrl+O the Inspector, as it was
            // left if it was open.
            if !inspect {
                self.park_inspector();
                return Action::None;
            }
            return self.inspect_when_ready();
        }
        if self.queued.is_some() {
            self.notify(
                "A prompt is still waiting to be sent here; switch once it went out.",
                NoticeKind::Transient,
            );
            return Action::None;
        }
        Action::Open { session, inspect }
    }

    fn new_session_action(&mut self) -> Action {
        if !self.can_send() {
            self.notify(
                "The daemon is not taking new work; no new session.",
                NoticeKind::Transient,
            );
            return Action::None;
        }
        if self.queued.is_some() {
            self.notify(
                "A prompt is still waiting to be sent here; start a session once it went out.",
                NoticeKind::Transient,
            );
            return Action::None;
        }
        Action::NewSession
    }

    fn close_workspace(&mut self) {
        self.workspace_open = false;
        self.workspace.close();
    }

    fn toggle_workspace(&mut self) {
        if self.workspace_open {
            self.close_workspace();
            return;
        }
        self.workspace_open = true;
        {
            self.sync_drafts();
            let current = self.session.clone();
            self.workspace.open(current.as_deref());
        }
    }

    /// Tell the Workspace which sessions hold unsent text in this client:
    /// the draft (or the newest shelved one), bounded, so the filter finds
    /// any part of it; rows show its first line.
    fn sync_drafts(&mut self) {
        fn first_line(c: &Composer, shelved: &[String]) -> Option<String> {
            let text = if c.text.trim().is_empty() {
                shelved.last()?
            } else {
                &c.text
            };
            Some(text.chars().take(4096).collect())
        }
        let mut drafts = std::collections::HashMap::new();
        for (s, p) in &self.parked {
            if let Some(d) = first_line(&p.composer, &p.shelved) {
                drafts.insert(s.clone(), d);
            }
        }
        if let Some(s) = &self.session {
            if let Some(d) = first_line(&self.composer, &self.shelved) {
                drafts.insert(s.clone(), d);
            }
        }
        self.workspace.set_drafts(drafts);
    }

    /// What Ctrl+C cancels: the shown session's reply on screen, by turn
    /// and attempt, so the daemon refuses it once a newer one runs.
    pub fn cancel_target(&self) -> Option<(String, Option<i64>, Option<i64>)> {
        let (session, turn, attempt) = self.drawn_running.borrow().clone()?;
        Some((session, Some(turn), Some(attempt)))
    }

    /// The reply running now in the shown session: (session, turn, attempt).
    fn running_now(&self) -> Option<(String, i64, i64)> {
        let t = self.turns.last()?;
        if !matches!(t.state, TurnState::Waiting | TurnState::Streaming) {
            return None;
        }
        Some((self.session.clone()?, t.turn, t.attempt))
    }

    /// Ctrl+O in a conversation: the parked Inspector at once; else, when
    /// the Workspace advertises turns this view has not loaded yet, once
    /// they are here (the same readiness as every other Ctrl+O); else a new
    /// Inspector, which says so when there is nothing to inspect.
    fn conversation_inspect_key(&mut self) -> Action {
        if self.inspector_parked.is_some() || self.inspect_ready() {
            return self.show_inspector();
        }
        let advertised = self
            .session
            .as_deref()
            .and_then(|s| self.workspace.get(s))
            .is_some_and(|s| s.turns > 0);
        if advertised {
            self.notify(
                "Loading this session's history; the Inspector opens when it is here.",
                NoticeKind::Transient,
            );
            return self.inspect_when_ready();
        }
        self.show_inspector()
    }

    /// Ctrl+O from a conversation: the Inspector left behind when this
    /// conversation was opened from the Workspace, as it was, else a new one
    /// at the latest activity or the turn scrolled to.
    fn show_inspector(&mut self) -> Action {
        match self.inspector_parked.take() {
            Some(mut ins) => {
                let fetch = ins.wanted();
                self.inspector = Some(ins);
                self.sync_heads();
                match fetch {
                    Some((turn, after, token)) => Action::Fetch { turn, after, token },
                    None => Action::None,
                }
            }
            None => self.open_inspector(),
        }
    }

    /// The terminal's size, before keys are handled: keys then act on the
    /// layout they will be drawn in, also before the first draw.
    pub fn resize(&mut self, width: u16, height: u16) {
        self.workspace.resize(width, height);
    }

    /// Replace the transcript with the daemon's turn summaries, consistent
    /// with `high_water`; events after it follow through the watch.
    pub fn apply_snapshot(&mut self, high_water: i64, turns: Vec<TurnSummary>) {
        self.turns = turns.into_iter().map(turn_from_summary).collect();
        self.cursor_seq = high_water;
        self.sync_heads();
    }

    /// Earlier turn summaries arrived (paging back from `before`). Turns are
    /// added above what is shown; a view scrolled back keeps showing the
    /// same rows.
    pub fn prepend_turns(&mut self, before: i64, turns: Vec<TurnSummary>) {
        let first = self.turns.first().map(|t| t.turn);
        if first.is_some_and(|f| f != before) {
            return;
        }
        let rows_before = self.rows_with_owners().0.len();
        let mut earlier: Vec<Turn> = turns
            .into_iter()
            .filter(|t| t.turn < before)
            .map(turn_from_summary)
            .collect();
        earlier.append(&mut self.turns);
        self.turns = earlier;
        // Everything measured in rows from the top moves down with what was
        // added above: the anchor and the last drawn viewport, which keys
        // pressed before the next draw (PageUp, Ctrl+O) start from.
        // The viewport is recomputed as the next draw would compute it.
        let rows_now = self.rows_with_owners().0.len();
        let added = rows_now.saturating_sub(rows_before);
        if let Some(a) = self.anchor {
            self.anchor = Some(a + added);
        }
        let (_, height, _) = self.view.get();
        let bottom = rows_now.saturating_sub(height);
        let top = self.anchor.map_or(bottom, |a| a.min(bottom));
        self.view.set((top, height, bottom));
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
        if let Some(ins) = &mut self.inspector_parked {
            ins.set_heads(heads.clone());
        }
        if let Some(ins) = &mut self.inspector {
            ins.set_heads(heads);
        }
    }

    /// Ctrl+O: inspect the turn scrolled to, else the latest activity.
    fn open_inspector(&mut self) -> Action {
        let Some(session) = self.session.clone() else {
            self.notify(
                "Not connected yet; nothing to inspect.",
                NoticeKind::Transient,
            );
            return Action::None;
        };
        let Some(last) = self.turns.last().map(|t| t.turn) else {
            self.notify("Nothing to inspect yet.", NoticeKind::Transient);
            return Action::None;
        };
        let (turn, latest) = match self.anchor.and_then(|a| self.turn_at(a)) {
            Some(t) => (t, false),
            None => (last, true),
        };
        let mut ins = Inspector::open(session, self.heads(), turn, latest);
        let fetch = ins.wanted();
        self.inspector = Some(ins);
        match fetch {
            Some((turn, after, token)) => Action::Fetch { turn, after, token },
            None => Action::None,
        }
    }

    /// A trace request failed or was lost; it is asked again on the next
    /// key or reconnect. Ignored when it answers an older request.
    /// A trace request failed; returns whether it was this Inspector's
    /// current request (only then is the failure worth telling).
    pub fn trace_failed(&mut self, turn: i64, token: u64) -> bool {
        self.inspector
            .as_mut()
            .is_some_and(|ins| ins.page_failed(turn, token))
    }

    /// The daemon refused a trace request: told only when it was this
    /// Inspector's current request, since an earlier one's answer says
    /// nothing about what is shown now.
    pub fn trace_error(&mut self, turn: i64, token: u64, message: &str) {
        if self.trace_failed(turn, token) {
            self.notify(
                format!("Cannot load the trace: {message}"),
                NoticeKind::Transient,
            );
        }
    }

    /// What to fetch now for the Inspector, after a reconnect.
    pub fn trace_retry(&mut self) -> Action {
        match self.inspector.as_mut().and_then(|ins| ins.wanted()) {
            Some((turn, after, token)) => Action::Fetch { turn, after, token },
            None => Action::None,
        }
    }

    /// A trace page for the Inspector arrived.
    pub fn trace_page(&mut self, turn: i64, token: u64, events: Vec<Event>) -> Action {
        match &mut self.inspector {
            Some(ins) => outcome(ins.page(turn, token, events)),
            None => Action::None,
        }
    }

    pub fn running(&self) -> bool {
        self.turns
            .last()
            .is_some_and(|t| matches!(t.state, TurnState::Waiting | TurnState::Streaming))
    }

    pub fn notify(&mut self, text: impl Into<String>, kind: NoticeKind) {
        // A pending quit confirmation must stay readable until answered:
        // the next Ctrl+Q acts on what it says.
        if self.confirming_quit && kind == NoticeKind::Transient {
            return;
        }
        self.notice = Some((text.into(), kind));
    }

    /// Whether this client can still send prompts: not once its daemon is
    /// stopping, stopped or unreachable for good.
    pub fn can_send(&self) -> bool {
        !matches!(
            self.link,
            Link::Stopping { .. } | Link::Stopped | Link::Failed(_)
        )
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

    /// Put a prompt back into the composer ahead of whatever was typed since.
    pub fn give_back(&mut self, text: String) {
        if self.composer.text.is_empty() {
            self.composer.set(text);
        } else {
            let joined = format!("{text}\n{}", self.composer.text);
            self.composer.set(joined);
        }
    }

    /// Ask before quitting: `warning` stays on screen, whatever notices
    /// arrive, until the next key answers it.
    pub fn confirm_quit(&mut self, warning: impl Into<String>) {
        self.confirming_quit = true;
        self.quit_warning = warning.into();
    }

    /// What the status line must show above anything else: the pending
    /// quit question.
    fn quit_question(&self) -> Option<String> {
        if !self.confirming_quit {
            return None;
        }
        Some(if self.quit_warning.is_empty() {
            // Set directly (tests): the sticky notice says it.
            match &self.notice {
                Some((n, _)) => n.clone(),
                None => "Ctrl+Q again quits.".into(),
            }
        } else {
            self.quit_warning.clone()
        })
    }

    /// Status parts in priority order: the quit question, then the daemon
    /// going away (with how to cancel what still runs), then a sticky
    /// notice, then other sessions' attention, then a passing notice, then
    /// the rest. `parts` are lower-priority additions of the view.
    fn status_parts(&self, attention: bool, extra: Vec<String>) -> Vec<String> {
        let mut parts: Vec<String> = Vec::new();
        if let Some(q) = self.quit_question() {
            parts.push(q);
        }
        // A daemon draining running replies, with how to cancel them. A
        // stopped or unreachable daemon follows the notices: a notice
        // answers the key just pressed and names the consequence.
        let draining = matches!(self.link, Link::Stopping { running } if running > 0);
        if draining {
            parts.push(self.status_text());
        }
        let notice = self
            .notice
            .as_ref()
            .filter(|(n, _)| Some(n) != parts.first());
        if let Some((n, NoticeKind::Sticky)) = notice {
            parts.push(n.clone());
        }
        let leaving = self.daemon_leaving();
        if leaving {
            if let Some((n, NoticeKind::Transient)) = notice {
                parts.push(n.clone());
            }
            if !draining {
                parts.push(self.status_text());
            }
        }
        // A passing notice answers the key just pressed: it is read before
        // the standing count of other sessions' attention.
        if !leaving {
            if let Some((n, NoticeKind::Transient)) = notice {
                parts.push(n.clone());
            }
        }
        if attention {
            let (unread, needs) = self.attention();
            if unread + needs > 0 {
                let mut a = Vec::new();
                if needs > 0 {
                    a.push(format!(
                        "{needs} need{} you",
                        if needs == 1 { "s" } else { "" }
                    ));
                }
                if unread > 0 {
                    a.push(format!("{unread} unread"));
                }
                parts.push(format!("{} · Ctrl+P", a.join(" · ")));
            }
        }
        parts.extend(extra);
        if !leaving {
            parts.push(self.status_text());
        }
        // Daemon text and notices can quote recorded or remote text.
        parts
            .into_iter()
            .map(|p| super::inspector::escape_inline(&p))
            .collect()
    }

    /// Whether the status line carries something that must be read whole
    /// before key hints get room.
    fn urgent(&self) -> bool {
        self.confirming_quit
            || matches!(&self.notice, Some((_, NoticeKind::Sticky)))
            || self.daemon_leaving()
    }

    fn daemon_leaving(&self) -> bool {
        matches!(
            self.link,
            Link::Stopping { .. } | Link::Stopped | Link::Failed(_)
        )
    }

    /// The quit question was answered (confirmed or dismissed).
    pub fn answer_quit(&mut self) {
        self.confirming_quit = false;
        self.quit_warning.clear();
        self.clear_sticky();
    }

    /// Drop a sticky notice once the thing it asked for happened.
    pub fn clear_sticky(&mut self) {
        if matches!(self.notice, Some((_, NoticeKind::Sticky))) {
            self.notice = None;
        }
    }

    /// Ctrl+C in the conversation: take back a prompt waiting to be sent,
    /// else shelve the draft (Up on an empty composer brings it back), else
    /// cancel the running reply.
    fn conversation_cancel_key(&mut self) -> Action {
        if self.composer.text.trim().is_empty() {
            return self.cancel_key();
        }
        // With a draft, Ctrl+C never interrupts the reply. A prompt still
        // waiting to be sent comes back first, joined to the draft.
        if let Some(q) = self.queued.take() {
            let joined = format!("{q}\n{}", self.composer.text);
            self.composer.set(joined);
            self.notify(
                "Unsent prompt returned to the composer.",
                NoticeKind::Transient,
            );
            return Action::None;
        }
        // Bounded: a full shelf keeps the draft where it is.
        if self.shelved.len() >= SHELF_MAX {
            self.notify(
                "The shelf is full; send or clear (Ctrl+U) a draft first. Your draft stays.",
                NoticeKind::Transient,
            );
            return Action::None;
        }
        let text = self.composer.take();
        self.shelved.push(text);
        self.notify(
            "Draft shelved; Up on an empty prompt brings it back.",
            NoticeKind::Transient,
        );
        Action::None
    }

    /// Ctrl+C in the Inspector, or in the conversation without a draft:
    /// cancel the running reply, else take back a queued prompt.
    fn cancel_key(&mut self) -> Action {
        if self.running() {
            // Only the reply the user saw: one that started since the last
            // frame was never on screen.
            let now = self.running_now();
            if now.is_some() && *self.drawn_running.borrow() == now {
                return Action::Cancel;
            }
            self.notify(
                "A new reply just started; Ctrl+C again cancels it.",
                NoticeKind::Transient,
            );
            Action::None
        } else if let Some(q) = self.queued.take() {
            // Return the unsent prompt without losing a newer draft.
            let mut text = q;
            if !self.composer.text.is_empty() {
                text.push('\n');
                text.push_str(&self.composer.text);
            }
            self.composer.set(text);
            self.notify(
                "Unsent prompt returned to the composer.",
                NoticeKind::Transient,
            );
            Action::None
        } else {
            self.notify(
                "Nothing is running. Ctrl+Q detaches.",
                NoticeKind::Transient,
            );
            Action::None
        }
    }

    /// Insert pasted text verbatim; a newline inside a paste never sends.
    /// While the Inspector is open the composer is hidden and a paste is
    /// dropped with a notice rather than edit text nobody sees.
    pub fn paste(&mut self, text: &str) {
        self.view_changes += 1;
        if self.workspace_open {
            if !self.workspace.paste(text) {
                self.notify(
                    "Paste ignored: press / to filter, or Esc to return to the conversation.",
                    NoticeKind::Transient,
                );
            }
            return;
        }
        if self.inspector.is_some() {
            self.notify(
                "Paste ignored: close the Inspector (Esc) to type.",
                NoticeKind::Transient,
            );
            return;
        }
        let text = text.replace("\r\n", "\n").replace('\r', "\n");
        self.composer.insert_str(&text);
        self.clear_transient();
    }

    fn clear_transient(&mut self) {
        if matches!(self.notice, Some((_, NoticeKind::Transient))) {
            self.notice = None;
        }
    }

    pub fn key(&mut self, key: crossterm::event::KeyEvent) -> Action {
        use crossterm::event::{KeyCode, KeyEventKind, KeyModifiers};
        if key.kind == KeyEventKind::Release {
            return Action::None;
        }
        self.view_changes += 1;
        self.clear_transient();
        let ctrl = key.modifiers.contains(KeyModifiers::CONTROL);
        let quit_key = ctrl && matches!(key.code, KeyCode::Char('q') | KeyCode::Char('d'));
        if self.workspace_open {
            // The Workspace owns the keyboard while shown; no draft is
            // edited behind it.
            if self.confirming_quit {
                self.answer_quit();
                return if quit_key {
                    Action::ConfirmQuit
                } else {
                    Action::None
                };
            }
            return match key.code {
                _ if quit_key => Action::Quit,
                KeyCode::Char('p') if ctrl => {
                    self.toggle_workspace();
                    Action::None
                }
                KeyCode::Char('c') if ctrl => {
                    self.notify(
                        "Open a session (Enter) to cancel its reply; Esc never cancels.",
                        NoticeKind::Transient,
                    );
                    Action::None
                }
                KeyCode::Char('o') if ctrl => match self.workspace.selected_visible() {
                    Some(session) if self.workspace.get(&session).is_some_and(|s| s.turns > 0) => {
                        self.open_action(session, true)
                    }
                    _ => {
                        self.notify(
                            "Nothing to inspect in this session yet.",
                            NoticeKind::Transient,
                        );
                        Action::None
                    }
                },
                _ => match self.workspace.key(key) {
                    WorkspaceOutcome::Close => {
                        self.close_workspace();
                        Action::None
                    }
                    WorkspaceOutcome::Open(session) => self.open_action(session, false),
                    WorkspaceOutcome::New => self.new_session_action(),
                    WorkspaceOutcome::None => Action::None,
                },
            };
        }
        if ctrl && key.code == KeyCode::Char('p') && !self.confirming_quit {
            self.toggle_workspace();
            return Action::None;
        }
        if let Some(ins) = &mut self.inspector {
            // The Inspector owns the keyboard; the hidden composer is never
            // edited. A pending quit warning is confirmed or dismissed here.
            if self.confirming_quit {
                self.answer_quit();
                return if quit_key {
                    Action::ConfirmQuit
                } else {
                    Action::None
                };
            }
            return match key.code {
                _ if quit_key => Action::Quit,
                KeyCode::Char('o') if ctrl => {
                    self.inspector = None;
                    Action::None
                }
                _ => match ins.key(key) {
                    InspectorOutcome::Close => {
                        self.inspector = None;
                        Action::None
                    }
                    InspectorOutcome::Cancel => self.cancel_key(),
                    o => outcome(o),
                },
            };
        }
        if self.confirming_quit {
            self.answer_quit();
            if quit_key {
                return Action::ConfirmQuit;
            }
            // Any other key only dismisses the warning; it does not act.
            if !matches!(
                key.code,
                KeyCode::Char(_)
                    | KeyCode::Backspace
                    | KeyCode::Delete
                    | KeyCode::Left
                    | KeyCode::Right
                    | KeyCode::Home
                    | KeyCode::End
            ) || ctrl
            {
                return Action::None;
            }
        }
        match key.code {
            KeyCode::Char('q') | KeyCode::Char('d') if ctrl => Action::Quit,
            KeyCode::Char('o') if ctrl => self.conversation_inspect_key(),
            KeyCode::Char('c') if ctrl => self.conversation_cancel_key(),
            KeyCode::Char('n') if ctrl => self.new_session_action(),
            KeyCode::Up if self.composer.text.is_empty() => {
                if let Some(text) = self.shelved.pop() {
                    self.composer.set(text);
                }
                Action::None
            }
            KeyCode::Char('r')
                if ctrl && matches!(self.link, Link::Stopping { .. } | Link::Stopped) =>
            {
                self.notify(
                    "The daemon is stopping, so nothing new is started; run smiddy again to retry.",
                    NoticeKind::Transient,
                );
                Action::None
            }
            KeyCode::Char('r') if ctrl => match self.retryable() {
                Some(t) if !self.running() => Action::Retry(t),
                _ => {
                    self.notify(
                        "Nothing to retry: only the latest reply can be retried, after it was interrupted, failed or cancelled.",
                        NoticeKind::Transient,
                    );
                    Action::None
                }
            },
            KeyCode::Char('u') if ctrl => {
                self.composer.take();
                Action::None
            }
            KeyCode::Char('j') if ctrl => {
                self.composer.insert('\n');
                Action::None
            }
            KeyCode::Char(c) if !ctrl => {
                self.composer.insert(c);
                Action::None
            }
            KeyCode::Tab => {
                self.composer.insert('\t');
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
                let (top, height, _) = self.view.get();
                // Nothing above the screen: stay put and keep following.
                if top > 0 {
                    let step = height.saturating_sub(2).max(1);
                    self.anchor = Some(top.saturating_sub(step));
                }
                Action::None
            }
            KeyCode::PageDown => {
                if let Some(a) = self.anchor {
                    let (_, height, bottom) = self.view.get();
                    let step = height.saturating_sub(2).max(1);
                    // Reaching the end resumes following the latest text.
                    self.anchor = (a + step < bottom).then_some(a + step);
                }
                Action::None
            }
            KeyCode::Enter if key.modifiers.contains(KeyModifiers::ALT) => {
                self.composer.insert('\n');
                Action::None
            }
            KeyCode::Enter => {
                if self.composer.text.trim().is_empty() {
                    return Action::None;
                }
                if !self.can_send() {
                    self.notify(
                        "Cannot send here; quitting discards your text.",
                        NoticeKind::Transient,
                    );
                    return Action::None;
                }
                if self.queued.is_some() {
                    self.notify(
                        "One prompt is already waiting to be sent; your draft is kept.",
                        NoticeKind::Transient,
                    );
                    return Action::None;
                }
                // A reply this view shows running makes the session busy:
                // refuse here and keep the draft exactly as it is. Otherwise
                // the daemon decides, since during history catch-up the
                // local view can still be behind.
                if self.running() {
                    self.notify(
                        "a reply is still running in this session; wait for it or cancel it first. Your draft is kept.",
                        NoticeKind::Transient,
                    );
                    return Action::None;
                }
                Action::Submit(self.composer.take())
            }
            _ => Action::None,
        }
    }

    pub fn apply(&mut self, e: &Event) {
        let _ = self.apply_event(e);
    }

    /// Apply a committed event; the Inspector may need a trace page for a
    /// turn it now follows.
    pub fn apply_event(&mut self, e: &Event) -> Action {
        if e.seq <= self.cursor_seq {
            return Action::None;
        }
        self.cursor_seq = e.seq;
        self.apply_transcript(e);
        if e.kind != "stream.frame" {
            self.sync_heads();
        }
        if let Some(ins) = &mut self.inspector_parked {
            // Kept current while hidden; it fetches what it missed when shown.
            let _ = ins.live(e);
            ins.forget_pending();
        }
        match &mut self.inspector {
            Some(ins) => outcome(ins.live(e)),
            None => self.inspect_if_pending_now(),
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
                cut_bytes: 0,
                cut_attempts: 0,
                state: TurnState::Waiting,
                settled_at: None,
                superseded: Vec::new(),
            });
            return;
        }
        let Some(t) = self.turns.iter_mut().find(|t| t.turn == turn_no) else {
            return;
        };
        let was_running = matches!(t.state, TurnState::Waiting | TurnState::Streaming);
        match e.kind.as_str() {
            "attempt.retry_admitted" => {
                let old = std::mem::take(&mut t.reply);
                t.superseded.push((t.attempt, old, t.state.clone()));
                t.attempt = attempt;
                t.reasoning_bytes = 0;
                t.state = TurnState::Waiting;
                t.settled_at = None;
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
            "attempt.settled" if attempt == t.attempt => {
                t.state = TurnState::Done;
                t.settled_at = Some(e.seq);
            }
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
        let now_running = matches!(t.state, TurnState::Waiting | TurnState::Streaming);
        if was_running && !now_running {
            // Notices about the running reply no longer apply.
            self.clear_transient();
        }
    }

    /// How to cancel what a draining daemon still runs, from what Ctrl+C
    /// does in the view shown now.
    fn drain_cancel_hint(&self) -> &'static str {
        if self.workspace_open {
            "open a session (Enter) and Ctrl+C to cancel"
        } else if !self.running() {
            "open its session (Ctrl+P) to cancel"
        } else if self.inspector.is_none() && !self.composer.text.trim().is_empty() {
            "Ctrl+C shelves your draft, then cancels"
        } else {
            "Ctrl+C to cancel"
        }
    }

    fn status_text(&self) -> String {
        match &self.link {
            Link::Starting => "starting smiddy daemon...".into(),
            Link::Connected { build, pid } => format!("connected · daemon {build} pid {pid}"),
            Link::Reconnecting(m) => format!("reconnecting: {m}"),
            Link::Stopping { running: 0 } => "daemon stopping".into(),
            Link::Stopping { running } => {
                format!(
                    "daemon stopping, {running} running · {}",
                    self.drain_cancel_hint()
                )
            }
            Link::Stopped => "daemon stopped · quit and run smiddy to start it again".into(),
            Link::Failed(m) => format!("cannot reach the daemon: {m}"),
        }
    }

    /// Transcript lines with the turn each belongs to.
    fn transcript_owned(&self) -> Vec<(Line<'static>, Option<i64>)> {
        let mut owned: Vec<(Line<'static>, Option<i64>)> = Vec::new();
        let lines = self.transcript_lines(&mut |n, turn| {
            owned.extend(std::iter::repeat_n((Line::raw(""), turn), n));
        });
        for (slot, l) in owned.iter_mut().zip(lines) {
            slot.0 = l;
        }
        owned
    }

    /// Build the transcript; `owner(n, turn)` is told after each group of
    /// `n` lines which turn they belong to.
    fn transcript_lines(&self, owner: &mut dyn FnMut(usize, Option<i64>)) -> Vec<Line<'static>> {
        let bold = Style::default().add_modifier(Modifier::BOLD);
        let dim = Style::default().add_modifier(Modifier::DIM);
        let mut lines: Vec<Line<'static>> = Vec::new();
        if self.turns.is_empty() && self.queued.is_none() && self.can_send() {
            lines.push(Line::styled(
                "Type a prompt and press Enter (Alt+Enter or Ctrl+J for a new line). Replies keep running if you detach.",
                dim,
            ));
        }
        let last = self.turns.len().saturating_sub(1);
        let mut counted = 0;
        for (i, t) in self.turns.iter().enumerate() {
            if !lines.is_empty() {
                lines.push(Line::raw(""));
            }
            owner(lines.len() - counted, None);
            counted = lines.len();
            if t.cut_bytes > 0 || t.cut_attempts > 0 {
                lines.push(Line::styled(
                    "  [part of this turn is not shown; Ctrl+O inspects all of it]".to_string(),
                    dim,
                ));
            }
            push_text(&mut lines, "you: ", bold, &t.prompt);
            for (a, text, state) in &t.superseded {
                let label = format!("attempt {a} ({}): ", state_word(state));
                push_text(&mut lines, &label, dim, text);
            }
            if !t.reply.is_empty() {
                push_text(&mut lines, "smiddy: ", bold, &t.reply);
            }
            // Only the latest turn can be retried, and only while a daemon
            // takes new work; say so only then.
            let retry = i == last && !matches!(self.link, Link::Stopping { .. } | Link::Stopped);
            let activity = match &t.state {
                TurnState::Waiting => Some("waiting for the provider...".to_string()),
                TurnState::Streaming if t.reply.is_empty() && t.reasoning_bytes > 0 => {
                    Some("thinking...".into())
                }
                TurnState::Streaming => Some("streaming...".into()),
                TurnState::Done => None,
                TurnState::Failed(m) if retry => {
                    Some(format!("failed: {m}. Ctrl+R retries as a new attempt."))
                }
                TurnState::Failed(m) => Some(format!("failed: {m}")),
                TurnState::Cancelled if retry => {
                    Some("cancelled. Ctrl+R retries as a new attempt.".into())
                }
                TurnState::Cancelled => Some("cancelled".into()),
                TurnState::Interrupted if retry => Some(
                    "interrupted: the daemon stopped before this reply finished. Ctrl+R retries as a new, possibly billed attempt."
                        .into(),
                ),
                TurnState::Interrupted => {
                    Some("interrupted: the daemon stopped before this reply finished".into())
                }
            };
            if let Some(a) = activity {
                lines.push(Line::styled(format!("  [{a}]"), dim));
            }
            owner(lines.len() - counted, Some(t.turn));
            counted = lines.len();
        }
        if let Link::Failed(m) = &self.link {
            if !lines.is_empty() {
                lines.push(Line::raw(""));
            }
            push_text(&mut lines, "error: ", bold, m);
            lines.push(Line::styled(
                "  [nothing can be sent from this client; quit with Ctrl+Q and run smiddy again]",
                dim,
            ));
        }
        if let Some(q) = &self.queued {
            if !lines.is_empty() {
                lines.push(Line::raw(""));
            }
            push_text(&mut lines, "you: ", bold, q);
            lines.push(Line::styled("  [waiting to be sent]", dim));
        }
        owner(lines.len() - counted, None);
        lines
    }

    pub fn draw(&self, f: &mut Frame) {
        let area = f.area();
        // Set again below only when this frame shows a conversation.
        *self.drawn_answer.borrow_mut() = None;
        // The Workspace shows no reply to cancel; the conversation and the
        // Inspector show the running one.
        *self.drawn_running.borrow_mut() = if self.workspace_open {
            None
        } else {
            self.running_now()
        };
        if self.workspace_open {
            let parts = self.status_parts(false, vec![]);
            let urgent = self.urgent();
            self.workspace
                .draw(f, area, self.session.as_deref(), &parts.join(" · "), urgent);
            return;
        }
        if let Some(ins) = &self.inspector {
            let parts = self.status_parts(false, vec![]);
            let urgent = self.urgent();
            ins.draw(f, area, &parts.join(" · "), urgent);
            return;
        }
        let inner_w = area.width.max(1) as usize;
        let draft_rows = composer_rows(&self.composer.text, inner_w);
        let composer_h = (draft_rows.len().min(7) + 1) as u16;
        let [main, status, composer] = Layout::vertical([
            Constraint::Min(1),
            Constraint::Length(1),
            Constraint::Length(composer_h),
        ])
        .areas(area);

        // Wrap ourselves and render only the visible rows, so arbitrarily
        // long histories never overflow a 16-bit scroll offset.
        self.view_width.set(main.width.max(1) as usize);
        let (rows, owners) = self.rows_with_owners();
        let height = main.height as usize;
        let bottom = rows.len().saturating_sub(height);
        // While anchored the view stays put, also when the transcript has
        // not grown past the anchor yet; only PageDown resumes following.
        let top = match self.anchor {
            Some(a) => a.min(bottom),
            None => bottom,
        };
        self.view.set((top, height, bottom));
        // The newest settled answer this frame shows, for the seen marker:
        // only while following the end, only a turn with rows on screen.
        if self.anchor.is_none() {
            let end = (top + height).min(owners.len());
            let on_screen = owners.get(top..end).unwrap_or(&[]);
            *self.drawn_answer.borrow_mut() = self
                .shown_answer(on_screen)
                .and_then(|seq| Some((self.session.clone()?, seq)));
        }
        let visible: Vec<Line> = rows.into_iter().skip(top).take(height).collect();
        f.render_widget(Paragraph::new(visible), main);

        // Status parts by priority (see `status_parts`); lower parts are
        // dropped whole when the line is too narrow, only the first is ever
        // cut, at a word.
        let mut extra = Vec::new();
        if self.anchor.is_some() {
            extra.push("scrolled up · PageDown returns".to_string());
        }
        let parts = self.status_parts(true, extra);
        let stopped = !self.can_send();
        // A notice says something the user must read; the Inspector hint
        // gives way to it.
        let inspect = !self.turns.is_empty() && self.notice.is_none();
        // What the keys do now, never what they did a moment ago: with a
        // draft, Ctrl+C shelves it.
        let draft = !self.composer.text.trim().is_empty() && self.queued.is_none();
        let hints = if self.confirming_quit {
            "Ctrl+Q quit · other keys edit"
        } else if self.running() && draft {
            "Ctrl+C shelve draft · Ctrl+Q detach"
        } else if self.running() && inspect {
            "Ctrl+C cancel · Ctrl+O inspect · Ctrl+Q detach"
        } else if self.running() {
            "Ctrl+C cancel · Ctrl+Q detach"
        } else if stopped {
            "Ctrl+Q quit"
        } else if self.retryable().is_some() && inspect {
            "Enter send · Ctrl+R retry · Ctrl+O inspect · Ctrl+Q detach"
        } else if self.retryable().is_some() {
            "Enter send · Ctrl+R retry · Ctrl+Q detach"
        } else if inspect {
            "Enter send · Ctrl+O inspect · Ctrl+Q detach"
        } else {
            "Enter send · Ctrl+Q detach"
        };
        let width = status.width as usize;
        // The Workspace key, where the line has room to spare for it; at
        // 80 columns it fits beside a short status. It never takes room
        // from a notice, the quit question or other sessions' attention.
        let with_p = format!("Ctrl+P sessions · {hints}");
        let attention = self.attention() != (0, 0);
        let hints: &str = if self.notice.is_none()
            && !self.urgent()
            && !attention
            && width >= with_p.width() + 20
        {
            &with_p
        } else {
            hints
        };
        // The first status part is read whole before hints get room: they
        // shrink to their essential keys, and give way entirely to urgent
        // text (a quit question, a sticky notice, a daemon going away).
        // The connection line alone is the least important part: it is cut
        // before any hint (the Workspace key included) gives way.
        let connected = matches!(self.link, Link::Connected { .. });
        let connection = super::inspector::escape_inline(&self.status_text());
        let first = parts
            .first()
            .filter(|p| !connected || **p != connection)
            .map_or(0, |p| p.width());
        let short;
        let hints: &str = if first + hints.width() < width {
            hints
        } else {
            short = essential_hints(hints);
            if first + short.width() < width || !self.urgent() {
                &short
            } else {
                ""
            }
        };
        let room = width.saturating_sub(hints.width() + 1);
        let shown = fit_parts(&parts, room);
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
        f.render_widget(block, composer);
        if inner.width == 0 || inner.height == 0 {
            return;
        }
        // Keep the cursor's row visible when the draft is taller than the box.
        let (crow, ccol) = cursor_cell(&self.composer, inner.width as usize);
        let first = (crow + 1).saturating_sub(inner.height as usize);
        let shown_rows: Vec<Line> = composer_rows(&self.composer.text, inner.width as usize)
            .into_iter()
            .skip(first)
            .take(inner.height as usize)
            .map(Line::raw)
            .collect();
        f.render_widget(Paragraph::new(shown_rows), inner);
        f.set_cursor_position(Position::new(
            inner.x + (ccol as u16).min(inner.width - 1),
            inner.y + (crow - first) as u16,
        ));
    }
}

/// The draft as display rows of at most `width` columns, each paired with
/// the byte range of the draft it shows. Wrapping is per character so the
/// cursor maps exactly.
fn composer_layout(text: &str, width: usize) -> Vec<(String, usize, usize)> {
    let width = width.max(1);
    let mut rows = Vec::new();
    let mut row = String::new();
    let mut row_start = 0;
    let mut col = 0;
    for (i, c) in text.char_indices() {
        if c == '\n' {
            rows.push((row, row_start, i));
            row = String::new();
            row_start = i + 1;
            col = 0;
            continue;
        }
        let shown = sanitize(&c.to_string());
        let w = shown.width();
        if col + w > width && col > 0 {
            rows.push((std::mem::take(&mut row), row_start, i));
            row_start = i;
            col = 0;
        }
        row.push_str(&shown);
        col += w;
    }
    rows.push((row, row_start, text.len()));
    // A cursor after a row that fills the width exactly sits on the next,
    // empty row; give it one so the layout and the cursor agree.
    let last = &rows[rows.len() - 1];
    if last.2 == text.len() && last.0.width() >= width {
        rows.push((String::new(), text.len(), text.len()));
    }
    rows
}

/// The keys of a hint line that must stay when room is short: the ones
/// that act on what the status says (shelve, cancel, retry, quit, detach),
/// without their words.
fn essential_hints(hints: &str) -> String {
    let keep: Vec<&str> = hints
        .split(" · ")
        .filter(|h| {
            !h.contains("inspect") && !h.contains("sessions") && !h.starts_with("Enter send")
        })
        .collect();
    keep.join(" · ")
}

/// Join status parts with " · " within `max` columns: whole parts are
/// dropped from the end; the first part alone is cut at a word with "...".
fn fit_parts(parts: &[String], max: usize) -> String {
    let mut out = String::new();
    for p in parts {
        let joined = if out.is_empty() {
            p.clone()
        } else {
            format!("{out} · {p}")
        };
        if joined.width() <= max {
            out = joined;
        } else if out.is_empty() {
            return cut_at_word(p, max);
        } else {
            break;
        }
    }
    out
}

fn cut_at_word(s: &str, max: usize) -> String {
    if s.width() <= max {
        return s.to_string();
    }
    let budget = max.saturating_sub(3);
    let mut end = 0;
    let mut w = 0;
    for (i, c) in s.char_indices() {
        let cw = c.width().unwrap_or(0);
        if w + cw > budget {
            break;
        }
        w += cw;
        end = i + c.len_utf8();
    }
    let cut = s[..end].rfind(' ').filter(|i| *i > 0).unwrap_or(end);
    format!("{}...", s[..cut].trim_end())
}

fn composer_rows(text: &str, width: usize) -> Vec<String> {
    composer_layout(text, width)
        .into_iter()
        .map(|(r, _, _)| r)
        .collect()
}

/// Row and column of the cursor in the composer layout.
fn cursor_cell(c: &Composer, width: usize) -> (usize, usize) {
    let layout = composer_layout(&c.text, width);
    for (n, (_, start, end)) in layout.iter().enumerate() {
        let next_start = layout.get(n + 1).map(|r| r.1);
        // The cursor belongs to this row if it lies within it, and is not
        // at a soft-wrap boundary that the next row starts at.
        if c.cursor >= *start && c.cursor <= *end && next_start != Some(c.cursor) {
            let col = sanitize(&c.text[*start..c.cursor]).width();
            return (n, col.min(width.max(1) - 1));
        }
    }
    (layout.len().saturating_sub(1), 0)
}

impl App {
    /// The transcript wrapped to the last drawn width, with the turn each
    /// row belongs to.
    fn rows_with_owners(&self) -> (Vec<Line<'static>>, Vec<Option<i64>>) {
        let width = self.view_width.get().max(1);
        let mut rows = Vec::new();
        let mut owners = Vec::new();
        for (line, turn) in self.transcript_owned() {
            let wrapped = wrap_lines(vec![line], width);
            owners.extend(std::iter::repeat_n(turn, wrapped.len()));
            rows.extend(wrapped);
        }
        (rows, owners)
    }

    /// The last turn with a row on screen when the view starts at `top`:
    /// what Ctrl+O inspects when scrolled back.
    fn turn_at(&self, top: usize) -> Option<i64> {
        let (_, owners) = self.rows_with_owners();
        let height = self.view.get().1.max(1);
        let bottom = owners.len().saturating_sub(height);
        let top = top.min(bottom);
        let end = (top + height).min(owners.len());
        owners[top..end].iter().rev().find_map(|t| *t)
    }
}

fn turn_from_summary(t: TurnSummary) -> Turn {
    Turn {
        turn: t.turn,
        prompt: t.prompt,
        attempt: t.attempt,
        reply: t.reply,
        reasoning_bytes: t.reasoning_bytes,
        cut_bytes: t.cut_bytes,
        cut_attempts: t.cut_attempts,
        state: state_of(&t.status, t.error),
        settled_at: None,
        superseded: t
            .superseded
            .into_iter()
            .map(|(a, text, s)| (a, text, state_of(&s, None)))
            .collect(),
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
    use serde_json::json;

    fn key(c: KeyCode) -> KeyEvent {
        KeyEvent::new(c, KeyModifiers::NONE)
    }

    fn ctrl(c: char) -> KeyEvent {
        KeyEvent::new(KeyCode::Char(c), KeyModifiers::CONTROL)
    }

    fn ev(seq: i64, kind: &str, turn: i64, attempt: i64, data: Value) -> Event {
        Event {
            seq,
            v: 1,
            kind: kind.into(),
            ts: 0,
            session: "s".into(),
            turn: Some(turn),
            step: None,
            attempt: Some(attempt),
            offset_ms: None,
            data,
        }
    }

    fn render(app: &App, w: u16, h: u16) -> String {
        let mut term = Terminal::new(TestBackend::new(w, h)).unwrap();
        term.draw(|f| app.draw(f)).unwrap();
        let buf = term.backend().buffer().clone();
        let mut out = String::new();
        for y in 0..h {
            for x in 0..w {
                out.push_str(buf[(x, y)].symbol());
            }
            out.push('\n');
        }
        out
    }

    fn type_str(app: &mut App, s: &str) {
        for c in s.chars() {
            app.key(key(KeyCode::Char(c)));
        }
    }

    #[test]
    fn composer_edits_multibyte() {
        let mut app = App::new();
        type_str(&mut app, "h\u{e9}!");
        app.key(key(KeyCode::Left));
        app.key(key(KeyCode::Backspace));
        assert_eq!(app.composer.text, "h!");
        assert_eq!(app.key(key(KeyCode::Enter)), Action::Submit("h!".into()));
    }

    #[test]
    fn control_characters_are_escaped_and_tabs_expanded() {
        assert_eq!(sanitize("a\u{1b}[2Jb"), "a\\u{1b}[2Jb");
        assert_eq!(sanitize("\tx"), "    x");
    }

    #[test]
    fn tab_indented_text_keeps_its_indentation_on_screen() {
        let mut app = App::new();
        app.apply(&ev(1, "turn.admitted", 1, 1, json!({"text": "q"})));
        app.apply(&ev(
            2,
            "stream.frame",
            1,
            1,
            json!({"chunks": [{"k": "text", "t": "fn x() {\n\tbody();\n}"}]}),
        ));
        let screen = render(&app, 40, 10);
        assert!(screen.contains("    body();"), "{screen}");
    }

    #[test]
    fn renders_at_small_size_before_connect() {
        let mut app = App::new();
        type_str(&mut app, "early");
        let screen = render(&app, 80, 24);
        assert!(screen.contains("starting smiddy daemon"));
        assert!(screen.contains("early"));
    }

    #[test]
    fn busy_and_cancel_notices_clear_when_the_reply_ends() {
        let mut app = App::new();
        app.apply(&ev(1, "turn.admitted", 1, 1, json!({"text": "q"})));
        app.apply(&ev(2, "attempt.started", 1, 1, json!({})));
        app.notify(
            "a reply is still running in this session; wait for it or cancel it first",
            NoticeKind::Transient,
        );
        assert!(render(&app, 120, 10).contains("still running"));
        app.apply(&ev(3, "attempt.settled", 1, 1, json!({})));
        let screen = render(&app, 120, 10);
        assert!(!screen.contains("still running"), "{screen}");
        assert!(screen.contains("Enter send"));

        app.apply(&ev(4, "turn.admitted", 2, 1, json!({"text": "q2"})));
        app.apply(&ev(5, "attempt.started", 2, 1, json!({})));
        app.notify("a reply is still running", NoticeKind::Transient);
        app.apply(&ev(6, "attempt.cancelled", 2, 1, json!({})));
        assert!(!render(&app, 120, 10).contains("still running"));
    }

    #[test]
    fn sticky_notices_survive_reply_end() {
        let mut app = App::new();
        app.apply(&ev(1, "turn.admitted", 1, 1, json!({"text": "q"})));
        app.notify("the daemon never received your prompt", NoticeKind::Sticky);
        app.apply(&ev(2, "attempt.settled", 1, 1, json!({})));
        assert!(app.notice.is_some());
    }

    #[test]
    fn retry_hint_only_on_the_latest_turn() {
        let mut app = App::new();
        app.apply(&ev(1, "turn.admitted", 1, 1, json!({"text": "one"})));
        app.apply(&ev(2, "attempt.cancelled", 1, 1, json!({})));
        app.apply(&ev(3, "turn.admitted", 2, 1, json!({"text": "two"})));
        app.apply(&ev(4, "attempt.settled", 2, 1, json!({})));
        let screen = render(&app, 120, 12);
        assert!(screen.contains("[cancelled]"), "{screen}");
        assert!(!screen.contains("Ctrl+R"), "{screen}");
    }

    #[test]
    fn page_up_stays_put_while_text_streams() {
        let mut app = App::new();
        app.apply(&ev(1, "turn.admitted", 1, 1, json!({"text": "q"})));
        app.apply(&ev(2, "attempt.started", 1, 1, json!({})));
        let mut seq = 3;
        let mut push = |app: &mut App, n: usize| {
            for i in 0..n {
                app.apply(&ev(
                    seq,
                    "stream.frame",
                    1,
                    1,
                    json!({"chunks": [{"k": "text", "t": format!("line{i}\n")}]}),
                ));
                seq += 1;
            }
        };
        push(&mut app, 60);
        render(&app, 120, 12);
        app.key(key(KeyCode::PageUp));
        let before = render(&app, 120, 12);
        push(&mut app, 20);
        let after = render(&app, 120, 12);
        let body = |s: &str| s.lines().take(10).collect::<Vec<_>>().join("\n");
        assert_eq!(body(&before), body(&after));
        assert!(after.contains("scrolled up"));
        // PageDown back to the end resumes following.
        for _ in 0..20 {
            app.key(key(KeyCode::PageDown));
            render(&app, 120, 12);
        }
        push(&mut app, 1);
        let screen = render(&app, 120, 12);
        assert!(!screen.contains("scrolled up"), "{screen}");
    }

    #[test]
    fn very_long_histories_still_show_the_end() {
        let mut app = App::new();
        app.apply(&ev(1, "turn.admitted", 1, 1, json!({"text": "q"})));
        let text: String = (0..70_000).map(|i| format!("r{i}\n")).collect();
        app.apply(&ev(
            2,
            "stream.frame",
            1,
            1,
            json!({"chunks": [{"k": "text", "t": text}]}),
        ));
        let screen = render(&app, 40, 8);
        assert!(screen.contains("r69999"), "{screen}");
    }

    #[test]
    fn composer_cursor_follows_wrapped_and_tall_drafts() {
        let mut app = App::new();
        // Word-like text that a word wrapper would break differently.
        type_str(&mut app, &"abcdefg hij ".repeat(30));
        // 19 columns: the draft does not end exactly at a row boundary.
        let mut term = Terminal::new(TestBackend::new(19, 12)).unwrap();
        term.draw(|f| app.draw(f)).unwrap();
        let pos = term.get_cursor_position().unwrap();
        let buf = term.backend().buffer().clone();
        // The cell left of the cursor shows the last typed character.
        let left = buf[(pos.x.saturating_sub(1), pos.y)].symbol().to_string();
        assert_eq!(left, " ", "cursor after the trailing space");
        let before = buf[(pos.x.saturating_sub(2), pos.y)].symbol().to_string();
        assert_eq!(before, "j");
        assert!(pos.y < 12);
    }

    #[test]
    fn paste_never_submits() {
        let mut app = App::new();
        app.paste("line one\r\nline two\rthree");
        assert_eq!(app.composer.text, "line one\nline two\nthree");
        assert_eq!(
            app.key(key(KeyCode::Enter)),
            Action::Submit("line one\nline two\nthree".into())
        );
    }

    #[test]
    fn returning_a_queued_prompt_keeps_the_newer_draft() {
        let mut app = App::new();
        app.queued = Some("first".into());
        type_str(&mut app, "second");
        app.key(ctrl('c'));
        assert_eq!(app.composer.text, "first\nsecond");
        assert!(app.queued.is_none());
    }

    #[test]
    fn a_stopping_daemon_sends_nothing_and_promises_nothing() {
        let mut app = App::new();
        app.link = Link::Stopping { running: 1 };
        type_str(&mut app, "later");
        // Nothing runs in the shown session: Ctrl+C here cancels nothing.
        assert!(render(&app, 100, 6)
            .contains("daemon stopping, 1 running · open its session (Ctrl+P) to cancel"));
        assert_eq!(app.key(key(KeyCode::Enter)), Action::None);
        assert_eq!(app.composer.text, "later");
        assert!(app.queued.is_none());
        let screen = render(&app, 160, 6);
        assert!(screen.contains("quitting discards your text"), "{screen}");
        assert!(!screen.contains("kept"), "{screen}");
    }

    #[test]
    fn a_failed_client_offers_no_send_and_queues_nothing() {
        let mut app = App::new();
        app.link = Link::Failed("the daemon is stopping; run `smiddy cancel`".into());
        type_str(&mut app, "hello");
        let screen = render(&app, 120, 8);
        assert!(!screen.contains("Enter send"), "{screen}");
        assert!(!screen.contains("kept"), "{screen}");
        assert!(screen.contains("smiddy cancel"), "{screen}");
        assert_eq!(app.key(key(KeyCode::Enter)), Action::None);
        assert!(app.queued.is_none());
        assert!(!render(&app, 120, 8).contains("waiting to be sent"));
    }

    #[test]
    fn a_client_that_cannot_send_says_so_in_full_at_80_columns_and_no_more() {
        for link in [
            Link::Stopped,
            Link::Failed("the daemon is stopping; run `smiddy cancel`".into()),
        ] {
            let mut app = App::new();
            app.link = link;
            // No "type a prompt" invitation where nothing can be sent.
            assert!(!render(&app, 80, 24).contains("Type a prompt"));
            type_str(&mut app, "draft");
            app.key(key(KeyCode::Enter));
            let screen = render(&app, 80, 24);
            assert!(
                screen.contains("Cannot send here; quitting discards your text."),
                "{screen}"
            );
        }
    }

    #[test]
    fn the_quit_warning_fits_at_80_columns() {
        let mut app = App::new();
        app.apply(&ev(1, "turn.admitted", 1, 1, json!({"text": "q"})));
        app.apply(&ev(2, "attempt.failed", 1, 1, json!({"error": "x"})));
        type_str(&mut app, "draft");
        app.confirming_quit = true;
        app.notify(
            "Unsent text is not kept. Ctrl+Q again quits.",
            NoticeKind::Sticky,
        );
        let screen = render(&app, 80, 24);
        assert!(
            screen.contains("Unsent text is not kept. Ctrl+Q again quits."),
            "{screen}"
        );
        assert!(screen.contains("Ctrl+Q quit · other keys edit"), "{screen}");
    }

    #[test]
    fn after_the_quit_warning_only_ctrl_q_quits_and_enter_never_sends() {
        let mut app = App::new();
        type_str(&mut app, "unfinished");
        app.confirming_quit = true;
        assert_eq!(app.key(key(KeyCode::Enter)), Action::None);
        assert_eq!(app.composer.text, "unfinished");
        assert!(!app.confirming_quit);
        app.confirming_quit = true;
        assert_eq!(app.key(ctrl('c')), Action::None);
        app.confirming_quit = true;
        assert_eq!(app.key(ctrl('r')), Action::None);
        app.confirming_quit = true;
        // Typing dismisses the warning and edits.
        assert_eq!(app.key(key(KeyCode::Char('x'))), Action::None);
        assert_eq!(app.composer.text, "unfinishedx");
        app.confirming_quit = true;
        assert_eq!(app.key(ctrl('q')), Action::ConfirmQuit);
    }

    #[test]
    fn a_stopped_daemon_offers_no_send_and_one_state() {
        let mut app = App::new();
        app.link = Link::Stopped;
        type_str(&mut app, "hello");
        let screen = render(&app, 120, 6);
        assert!(!screen.contains("Enter send"), "{screen}");
        assert!(screen.contains("Ctrl+Q quit"), "{screen}");
        assert!(screen.contains("daemon stopped"), "{screen}");
        assert_eq!(app.key(key(KeyCode::Enter)), Action::None);
        let screen = render(&app, 200, 6);
        assert!(screen.contains("daemon stopped"), "{screen}");
        assert!(screen.contains("quitting discards your text"), "{screen}");
        assert!(!screen.contains("kept"), "{screen}");
        assert!(!screen.contains("stopping"), "{screen}");
        assert_eq!(app.composer.text, "hello");
    }

    #[test]
    fn narrow_status_drops_whole_parts_and_cuts_at_words() {
        let mut app = App::new();
        app.link = Link::Connected {
            build: "0.1.0+abcdef123456".into(),
            pid: 4242,
        };
        app.notify(
            "a reply is still running in this session; wait for it or cancel it first",
            NoticeKind::Transient,
        );
        let screen = render(&app, 80, 6);
        let status = screen
            .lines()
            .find(|l| l.contains("Ctrl+Q"))
            .unwrap()
            .to_string();
        // The connection part is dropped whole, not cut to "daemo".
        assert!(!status.contains("daemo"), "{status}");
        assert!(status.contains("..."), "{status}");
        // The notice is cut between words.
        let notice = status.split("...").next().unwrap();
        assert!(
            notice.ends_with(|c: char| c.is_alphanumeric() || c == ';'),
            "{status}"
        );
        assert_eq!(fit_parts(&["ab cd".into(), "ef".into()], 7), "ab cd");
        assert_eq!(cut_at_word("alpha beta gamma", 12), "alpha...");
    }

    #[test]
    fn an_exact_width_composer_row_stays_visible() {
        let mut app = App::new();
        // 80 columns of text in an 80 column terminal: one full row.
        type_str(&mut app, &"x".repeat(80));
        let screen = render(&app, 80, 8);
        assert!(screen.contains(&"x".repeat(80)), "{screen}");
        let mut term = Terminal::new(TestBackend::new(80, 8)).unwrap();
        term.draw(|f| app.draw(f)).unwrap();
        let pos = term.get_cursor_position().unwrap();
        assert!(pos.y < 8);
        // Twice the width, and with the cursor moved back into the text.
        type_str(&mut app, &"y".repeat(80));
        assert!(render(&app, 80, 8).contains(&"y".repeat(80)));
        app.key(key(KeyCode::Home));
        assert!(render(&app, 80, 8).contains(&"x".repeat(80)));
    }

    #[test]
    fn page_up_then_page_down_resumes_following() {
        let mut app = App::new();
        app.apply(&ev(1, "turn.admitted", 1, 1, json!({"text": "q"})));
        app.apply(&ev(2, "attempt.started", 1, 1, json!({})));
        let mut seq = 3;
        let mut push = |app: &mut App, from: usize, n: usize| {
            for i in from..from + n {
                app.apply(&ev(
                    seq,
                    "stream.frame",
                    1,
                    1,
                    json!({"chunks": [{"k": "text", "t": format!("line{i}\n")}]}),
                ));
                seq += 1;
            }
        };
        push(&mut app, 0, 60);
        render(&app, 100, 12);
        app.key(key(KeyCode::PageUp));
        render(&app, 100, 12);
        app.key(key(KeyCode::PageDown));
        render(&app, 100, 12);
        // Back at the end: new lines keep showing, many of them.
        push(&mut app, 60, 40);
        let screen = render(&app, 100, 12);
        assert!(screen.contains("line99"), "{screen}");
        assert!(!screen.contains("scrolled up"), "{screen}");
    }

    #[test]
    fn a_sticky_notice_clears_once_its_prompt_is_admitted() {
        let mut app = App::new();
        app.notify("the daemon never received your prompt", NoticeKind::Sticky);
        app.clear_sticky();
        assert!(app.notice.is_none());
    }

    #[test]
    fn page_up_with_nothing_above_keeps_following() {
        let mut app = App::new();
        app.apply(&ev(1, "turn.admitted", 1, 1, json!({"text": "q"})));
        app.apply(&ev(2, "attempt.started", 1, 1, json!({})));
        render(&app, 100, 12);
        app.key(key(KeyCode::PageUp));
        assert!(app.anchor.is_none());
        for i in 0..40 {
            app.apply(&ev(
                3 + i,
                "stream.frame",
                1,
                1,
                json!({"chunks": [{"k": "text", "t": format!("line{i}\n")}]}),
            ));
        }
        let screen = render(&app, 100, 12);
        assert!(screen.contains("line39"), "{screen}");
        assert!(!screen.contains("scrolled up"), "{screen}");
    }

    #[test]
    fn no_retry_hint_while_the_daemon_stops() {
        let mut app = App::new();
        app.apply(&ev(1, "turn.admitted", 1, 1, json!({"text": "q"})));
        app.apply(&ev(2, "attempt.cancelled", 1, 1, json!({})));
        assert!(render(&app, 120, 8).contains("Ctrl+R retries"));
        for link in [Link::Stopping { running: 0 }, Link::Stopped] {
            app.link = link;
            let screen = render(&app, 120, 8);
            assert!(!screen.contains("Ctrl+R"), "{screen}");
            assert_eq!(app.key(ctrl('r')), Action::None);
        }
    }
}
