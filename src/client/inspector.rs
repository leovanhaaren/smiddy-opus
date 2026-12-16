//! Inspector: one session's committed events as a tree of
//! turn -> step -> attempt -> block -> timed chunk, with escaped event JSON.
//!
//! Every node has a stable key derived from its anchor
//! `(session, turn, step, attempt, seq, ordinal)`, so the cursor stays on the
//! same node while new events arrive and the same tree rebuilds after a
//! daemon restart.
//!
//! Rows never move under the reader: a turn's events are placed strictly in
//! seq order, and a block is a contiguous run of same-kind chunks, so new
//! events only ever add rows after every existing row of their attempt.
//! Trace pages fill a turn from its first event up; live events arriving
//! before the trace has caught up are held back and placed when it has.

use std::collections::{BTreeMap, HashSet};

use ratatui::layout::{Constraint, Layout, Rect};
use ratatui::style::{Modifier, Style};
use ratatui::text::{Line, Span};
use ratatui::widgets::{Block, Borders, Paragraph};
use ratatui::Frame;
use serde_json::Value;
use unicode_width::UnicodeWidthStr;

use crate::store::Event;

/// Rows of trace fetched per request; pages are fetched only for opened turns.
pub const TRACE_PAGE: u32 = 512;

#[derive(Clone, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub enum Key {
    Turn(i64),
    Step(i64, i64),
    Attempt(i64, i64, i64),
    /// A block: a run of chunks of one kind, named by its first chunk.
    Block(i64, i64, i64, i64, usize),
    Chunk(i64, usize),
    Event(i64),
}

/// The address of a chunk or event as shown and compared after restart.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Anchor {
    pub session: String,
    pub turn: i64,
    pub step: Option<i64>,
    pub attempt: Option<i64>,
    pub seq: i64,
    pub ordinal: Option<usize>,
}

impl std::fmt::Display for Anchor {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{} · turn {}", self.session, self.turn)?;
        if let Some(s) = self.step {
            write!(f, " · step {s}")?;
        }
        if let Some(a) = self.attempt {
            write!(f, " · attempt {a}")?;
        }
        write!(f, " · #{}", self.seq)?;
        if let Some(o) = self.ordinal {
            write!(f, ":{o}")?;
        }
        Ok(())
    }
}

/// One streamed chunk with its timing: the attempt's initial wall time plus
/// the chunk's offset.
#[derive(Clone, Debug, PartialEq)]
pub struct ChunkInfo {
    pub anchor: Anchor,
    pub kind: String,
    /// The chunk's text, raw; escape before display.
    pub text: String,
    pub offset_ms: i64,
    pub initial_ms: Option<i64>,
}

/// One row-producing item of an attempt, in seq order.
#[derive(Clone, Debug)]
enum Item {
    Event(i64),
    Block {
        kind: String,
        chunks: Vec<(i64, usize)>,
    },
}

#[derive(Clone, Debug, Default)]
struct AttemptNode {
    initial_ms: Option<i64>,
    items: Vec<Item>,
    terminal: Option<String>,
}

#[derive(Clone, Debug, Default)]
struct StepNode {
    attempts: BTreeMap<i64, AttemptNode>,
}

/// Where a turn's trace stands.
#[derive(Clone, Debug, Default, PartialEq)]
enum Load {
    /// Not requested.
    #[default]
    Idle,
    /// A page after `cursor` was requested with this token.
    Fetching(u64),
    /// The last request failed; the next key asks again.
    Failed,
    /// Every committed event up to the last page is placed; live events
    /// are placed as they arrive.
    Loaded,
}

#[derive(Clone, Debug, Default)]
struct TurnNode {
    load: Load,
    /// Seq of the last event placed from trace pages (or live once
    /// loaded): everything up to it is placed, in order.
    cursor: i64,
    events: BTreeMap<i64, Event>,
    /// Live events that arrived before the trace caught up with them.
    held: BTreeMap<i64, Event>,
    /// Items without an attempt (the turn admission), in seq order.
    leaves: Vec<i64>,
    /// Steps and leaves in the order they first appeared.
    order: Vec<Option<i64>>,
    steps: BTreeMap<i64, StepNode>,
}

impl TurnNode {
    /// Place an event after every event placed so far.
    fn place(&mut self, e: Event) {
        if e.seq <= self.cursor || self.events.contains_key(&e.seq) {
            return;
        }
        self.cursor = e.seq;
        // Attempt events recorded without a step (a retry admission) belong
        // to the attempt's first step; only the turn admission is a leaf.
        let step = match (e.step, e.attempt) {
            (Some(s), _) => Some(s),
            (None, Some(_)) if e.kind != "turn.admitted" => Some(1),
            _ => None,
        };
        let (Some(step), Some(attempt)) = (step, e.attempt) else {
            self.leaves.push(e.seq);
            self.order.push(None);
            self.events.insert(e.seq, e);
            return;
        };
        if !self.steps.contains_key(&step) {
            self.order.push(Some(step));
        }
        let a = self
            .steps
            .entry(step)
            .or_default()
            .attempts
            .entry(attempt)
            .or_default();
        match e.kind.as_str() {
            "stream.frame" => {
                for (ordinal, c) in e.data["chunks"]
                    .as_array()
                    .into_iter()
                    .flatten()
                    .enumerate()
                {
                    let kind = block_kind(c);
                    match a.items.last_mut() {
                        Some(Item::Block { kind: k, chunks }) if *k == kind => {
                            chunks.push((e.seq, ordinal))
                        }
                        _ => a.items.push(Item::Block {
                            kind,
                            chunks: vec![(e.seq, ordinal)],
                        }),
                    }
                }
            }
            k => {
                if k == "attempt.started" {
                    a.initial_ms = Some(e.ts);
                }
                if k.starts_with("attempt.")
                    && !matches!(k, "attempt.retry_admitted" | "attempt.started")
                {
                    a.terminal = Some(k.trim_start_matches("attempt.").to_string());
                }
                a.items.push(Item::Event(e.seq));
            }
        }
        self.events.insert(e.seq, e);
    }

    /// Place held live events that now follow the trace without a gap: once
    /// loaded, all of them.
    fn release_held(&mut self) {
        if self.load != Load::Loaded {
            return;
        }
        for (_, e) in std::mem::take(&mut self.held) {
            self.place(e);
        }
    }
}

fn block_kind(c: &Value) -> String {
    match c["k"].as_str().unwrap_or("?") {
        "text" => "text".into(),
        "reasoning" => "reasoning".into(),
        "tool_call" => format!("tool_call {}", c["index"].as_u64().unwrap_or(0)),
        _ => "stream".into(),
    }
}

fn block_title(kind: &str) -> String {
    match kind {
        "stream" => "stream control".into(),
        other => other.to_string(),
    }
}

#[derive(Clone, Copy, Debug, PartialEq)]
pub enum Focus {
    Tree,
    /// The expanded chunk or event below the tree.
    Detail,
    /// Escaped JSON of the selected event.
    Json,
}

#[derive(Debug, PartialEq)]
pub enum Outcome {
    None,
    /// Fetch a trace page of a turn after a seq; `token` comes back with
    /// the answer so a stale one is recognised.
    Fetch {
        turn: i64,
        after: i64,
        token: u64,
    },
    /// Leave the Inspector.
    Close,
    /// Cancel the running reply (Ctrl+C), as from the conversation.
    Cancel,
}

#[derive(Clone)]
pub struct TurnHead {
    pub turn: i64,
    pub prompt: String,
    pub state: String,
}

pub struct Inspector {
    pub session: String,
    turns: BTreeMap<i64, TurnNode>,
    heads: Vec<TurnHead>,
    expanded: HashSet<Key>,
    pub cursor: Key,
    /// Following the latest activity: set by End, or on opening at a
    /// running turn; cleared by any other navigation.
    pub follow: bool,
    /// Opened at the latest activity of this turn: the cursor moves there
    /// once its trace has loaded, unless the reader navigated first.
    landing: Option<i64>,
    pub focus: Vec<Focus>,
    /// First visible row of the tree; display state kept across draws.
    top: std::cell::Cell<usize>,
    /// The key of the tree's first visible row, to keep it in place when
    /// rows are added below it.
    top_key: std::cell::RefCell<Option<Key>>,
    /// First shown row of the detail and JSON views, each its own, clamped
    /// to the content at every draw; logical offsets, not 16-bit scrolls.
    scroll: std::cell::Cell<[usize; 2]>,
    /// The largest offset of each view at its last draw, so keys pressed
    /// before the next draw (End then Up) move from a real position.
    scroll_max: std::cell::Cell<[usize; 2]>,
    tree_height: std::cell::Cell<usize>,
    /// The cursor and its screen row at the last draw: while the cursor
    /// stays put it keeps that row when rows are inserted above it.
    drawn_cursor: std::cell::RefCell<Option<(Key, usize)>>,
    /// Identifies this Inspector's requests; answers with another token
    /// are dropped.
    next_token: u64,
}

/// Distinguishes Inspectors in one client: tokens are unique across them.
static TOKENS: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(1);

impl Inspector {
    /// Open on `turn`, expanding it; when `latest`, land on its newest node
    /// once the trace has loaded, following it if it is still running.
    pub fn open(session: String, heads: Vec<TurnHead>, turn: i64, latest: bool) -> Inspector {
        let mut ins = Inspector {
            session,
            turns: BTreeMap::new(),
            heads,
            expanded: HashSet::new(),
            cursor: Key::Turn(turn),
            follow: false,
            landing: latest.then_some(turn),
            focus: vec![Focus::Tree],
            top: std::cell::Cell::new(0),
            top_key: std::cell::RefCell::new(None),
            scroll: std::cell::Cell::new([0, 0]),
            scroll_max: std::cell::Cell::new([usize::MAX, usize::MAX]),
            tree_height: std::cell::Cell::new(10),
            drawn_cursor: std::cell::RefCell::new(None),
            next_token: 0,
        };
        ins.expanded.insert(Key::Turn(turn));
        ins
    }

    /// Requests in flight belong to a connection or watch this Inspector
    /// was parked away from; ask them again when it is shown next.
    pub fn forget_pending(&mut self) {
        for node in self.turns.values_mut() {
            if matches!(node.load, Load::Fetching(_)) {
                node.load = Load::Failed;
            }
        }
    }

    pub fn set_heads(&mut self, heads: Vec<TurnHead>) {
        self.heads = heads;
    }

    fn token(&mut self) -> u64 {
        self.next_token = TOKENS.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        self.next_token
    }

    /// The next expanded turn whose trace is neither loaded nor being
    /// fetched (failed ones are asked again); the turn being followed comes
    /// first. One fetch runs at a time: the next is asked for when a trace
    /// completes, so a turn that keeps failing is retried on the reader's
    /// next key or reconnect, never in a loop.
    pub fn wanted(&mut self) -> Option<(i64, i64, u64)> {
        let mut turns: Vec<i64> = self
            .expanded
            .iter()
            .filter_map(|k| match k {
                Key::Turn(t) => Some(*t),
                _ => None,
            })
            .collect();
        turns.sort();
        if let Some(n) = self.newest().filter(|_| self.follow) {
            if let Some(i) = turns.iter().position(|t| *t == n) {
                let t = turns.remove(i);
                turns.insert(0, t);
            }
        }
        for t in turns {
            let state = self.turns.entry(t).or_default().load.clone();
            if matches!(state, Load::Idle | Load::Failed) {
                let token = self.token();
                let node = self.turns.get_mut(&t).unwrap();
                node.load = Load::Fetching(token);
                return Some((t, node.cursor, token));
            }
        }
        None
    }

    fn current(&self, turn: i64, token: u64) -> bool {
        self.turns
            .get(&turn)
            .is_some_and(|n| n.load == Load::Fetching(token))
    }

    /// A trace request failed or was lost; it is asked again later. Ignored
    /// unless it answers the current request; returns whether it did.
    pub fn page_failed(&mut self, turn: i64, token: u64) -> bool {
        if self.current(turn, token) {
            self.turns.get_mut(&turn).unwrap().load = Load::Failed;
            true
        } else {
            false
        }
    }

    /// A trace page arrived. An empty page ends the trace; otherwise the next
    /// page after its last event is asked for. Stale answers are dropped.
    pub fn page(&mut self, turn: i64, token: u64, events: Vec<Event>) -> Outcome {
        if !self.current(turn, token) {
            return Outcome::None;
        }
        let node = self.turns.get_mut(&turn).unwrap();
        let more = !events.is_empty();
        for e in events {
            node.held.remove(&e.seq);
            node.place(e);
        }
        if more {
            let token = self.token();
            let node = self.turns.get_mut(&turn).unwrap();
            node.load = Load::Fetching(token);
            return Outcome::Fetch {
                turn,
                after: node.cursor,
                token,
            };
        }
        node.load = Load::Loaded;
        node.release_held();
        if self.landing == Some(turn) {
            self.landing = None;
            self.follow = self
                .heads
                .iter()
                .find(|h| h.turn == turn)
                .is_some_and(|h| matches!(h.state.as_str(), "running" | "waiting"));
            self.move_to_latest(turn);
        } else if self.follow && self.newest() == Some(turn) {
            self.move_to_latest(turn);
        }
        // Other opened turns may still wait for their trace.
        match self.wanted() {
            Some((turn, after, token)) => Outcome::Fetch { turn, after, token },
            None => Outcome::None,
        }
    }

    fn newest(&self) -> Option<i64> {
        self.heads.last().map(|h| h.turn)
    }

    /// A live committed event. Turns not opened are ignored (their trace is
    /// fetched when opened); a turn still loading holds it back.
    pub fn live(&mut self, e: &Event) -> Outcome {
        let Some(turn) = e.turn else {
            return Outcome::None;
        };
        if self.follow && self.newest() == Some(turn) && !self.turns.contains_key(&turn) {
            // A turn started elsewhere while following: open it from its start.
            self.expanded.insert(Key::Turn(turn));
            if let Some((t, after, token)) = self.wanted() {
                return Outcome::Fetch {
                    turn: t,
                    after,
                    token,
                };
            }
        }
        let Some(node) = self.turns.get_mut(&turn) else {
            return Outcome::None;
        };
        match node.load {
            Load::Loaded => node.place(e.clone()),
            Load::Idle => return Outcome::None,
            Load::Fetching(_) | Load::Failed => {
                if e.seq > node.cursor {
                    node.held.insert(e.seq, e.clone());
                }
            }
        }
        let loaded = node.load == Load::Loaded;
        if self.follow && loaded && self.newest() == Some(turn) {
            self.move_to_latest(turn);
        }
        Outcome::None
    }

    /// The newest row-producing node of a turn.
    fn latest_key(&self, turn: i64) -> Key {
        let Some(node) = self.turns.get(&turn) else {
            return Key::Turn(turn);
        };
        let last_step = node.order.iter().rev().find_map(|s| *s);
        let last_leaf = node.leaves.last().copied();
        let Some(step) = last_step else {
            return last_leaf.map_or(Key::Turn(turn), Key::Event);
        };
        let Some((attempt, a)) = node.steps[&step].attempts.iter().next_back() else {
            return Key::Step(turn, step);
        };
        match a.items.last() {
            Some(Item::Event(q)) => Key::Event(*q),
            Some(Item::Block { chunks, .. }) => {
                let (q, o) = *chunks.last().unwrap();
                Key::Chunk(q, o)
            }
            None => Key::Attempt(turn, step, *attempt),
        }
    }

    /// Put the cursor on the newest node of a turn, expanding its path.
    fn move_to_latest(&mut self, turn: i64) {
        let key = self.latest_key(turn);
        for k in self.path_to(&key) {
            self.expanded.insert(k);
        }
        self.cursor = key;
    }

    /// Ancestors of a key, outermost first.
    fn path_to(&self, key: &Key) -> Vec<Key> {
        for (t, node) in &self.turns {
            let mut path = vec![Key::Turn(*t)];
            if matches!(key, Key::Event(q) if node.leaves.contains(q)) {
                return path;
            }
            for (s, step) in &node.steps {
                path.push(Key::Step(*t, *s));
                for (a, att) in &step.attempts {
                    path.push(Key::Attempt(*t, *s, *a));
                    for item in &att.items {
                        match item {
                            Item::Event(q) if matches!(key, Key::Event(k) if k == q) => {
                                return path
                            }
                            Item::Block { chunks, .. } => {
                                if matches!(key, Key::Chunk(q, o) if chunks.contains(&(*q, *o))) {
                                    let (q0, o0) = chunks[0];
                                    path.push(Key::Block(*t, *s, *a, q0, o0));
                                    return path;
                                }
                            }
                            _ => {}
                        }
                    }
                    path.pop();
                }
                path.pop();
            }
        }
        Vec::new()
    }

    /// Visible rows, in tree order, with depth.
    pub fn rows(&self) -> Vec<(Key, usize)> {
        let mut out = Vec::new();
        for h in &self.heads {
            let tk = Key::Turn(h.turn);
            out.push((tk.clone(), 0));
            if !self.expanded.contains(&tk) {
                continue;
            }
            let Some(node) = self.turns.get(&h.turn) else {
                continue;
            };
            let mut leaves = node.leaves.iter();
            for item in &node.order {
                let Some(s) = item else {
                    if let Some(q) = leaves.next() {
                        out.push((Key::Event(*q), 1));
                    }
                    continue;
                };
                let sk = Key::Step(h.turn, *s);
                out.push((sk.clone(), 1));
                if !self.expanded.contains(&sk) {
                    continue;
                }
                for (a, att) in &node.steps[s].attempts {
                    let ak = Key::Attempt(h.turn, *s, *a);
                    out.push((ak.clone(), 2));
                    if !self.expanded.contains(&ak) {
                        continue;
                    }
                    for item in &att.items {
                        match item {
                            Item::Event(q) => out.push((Key::Event(*q), 3)),
                            Item::Block { chunks, .. } => {
                                let (q0, o0) = chunks[0];
                                let bk = Key::Block(h.turn, *s, *a, q0, o0);
                                out.push((bk.clone(), 3));
                                if self.expanded.contains(&bk) {
                                    for (q, o) in chunks {
                                        out.push((Key::Chunk(*q, *o), 4));
                                    }
                                }
                            }
                        }
                    }
                }
            }
        }
        out
    }

    fn has_children(&self, key: &Key) -> bool {
        match key {
            Key::Turn(t) => self
                .turns
                .get(t)
                .is_none_or(|n| n.load != Load::Loaded || !n.events.is_empty()),
            Key::Step(..) | Key::Attempt(..) | Key::Block(..) => true,
            Key::Chunk(..) | Key::Event(..) => false,
        }
    }

    fn event(&self, seq: i64) -> Option<&Event> {
        self.turns.values().find_map(|n| n.events.get(&seq))
    }

    fn attempt_of(&self, e: &Event) -> Option<&AttemptNode> {
        let step = e.step.unwrap_or(1);
        self.turns
            .get(&e.turn?)?
            .steps
            .get(&step)?
            .attempts
            .get(&e.attempt?)
    }

    fn block(&self, key: &Key) -> Option<(&str, &[(i64, usize)])> {
        let Key::Block(t, s, a, q0, o0) = key else {
            return None;
        };
        let att = self.turns.get(t)?.steps.get(s)?.attempts.get(a)?;
        att.items.iter().find_map(|i| match i {
            Item::Block { kind, chunks } if chunks[0] == (*q0, *o0) => {
                Some((kind.as_str(), chunks.as_slice()))
            }
            _ => None,
        })
    }

    pub fn anchor(&self, key: &Key) -> Option<Anchor> {
        let (seq, ordinal) = match key {
            Key::Chunk(q, o) => (*q, Some(*o)),
            Key::Event(q) => (*q, None),
            _ => return None,
        };
        let e = self.event(seq)?;
        Some(Anchor {
            session: e.session.clone(),
            turn: e.turn.unwrap_or(0),
            step: e.step,
            attempt: e.attempt,
            seq,
            ordinal,
        })
    }

    pub fn chunk(&self, seq: i64, ordinal: usize) -> Option<ChunkInfo> {
        let e = self.event(seq)?;
        let c = e.data["chunks"].get(ordinal)?;
        Some(ChunkInfo {
            anchor: self.anchor(&Key::Chunk(seq, ordinal))?,
            kind: c["k"].as_str().unwrap_or("?").to_string(),
            text: chunk_text(c),
            offset_ms: c["o"].as_i64().unwrap_or(0),
            initial_ms: self.attempt_of(e).and_then(|a| a.initial_ms),
        })
    }

    /// Every placed chunk of a turn in address order.
    pub fn chunks(&self, turn: i64) -> Vec<ChunkInfo> {
        let Some(node) = self.turns.get(&turn) else {
            return Vec::new();
        };
        let mut out = Vec::new();
        for e in node.events.values().filter(|e| e.kind == "stream.frame") {
            let n = e.data["chunks"].as_array().map_or(0, Vec::len);
            for o in 0..n {
                out.extend(self.chunk(e.seq, o));
            }
        }
        out
    }

    pub fn loaded(&self, turn: i64) -> bool {
        self.turns
            .get(&turn)
            .is_some_and(|n| n.load == Load::Loaded)
    }

    /// The focus now shown.
    pub fn focus(&self) -> Focus {
        self.focus.last().copied().unwrap_or(Focus::Tree)
    }

    fn scroll_slot(focus: Focus) -> usize {
        match focus {
            Focus::Json => 1,
            _ => 0,
        }
    }

    fn set_scroll(&self, focus: Focus, f: impl FnOnce(usize) -> usize) {
        let mut s = self.scroll.get();
        let i = Self::scroll_slot(focus);
        s[i] = f(s[i]).min(self.scroll_max.get()[i]);
        self.scroll.set(s);
    }

    /// Open the detail or JSON view of the selected node. Reading one node
    /// stops following, so the view does not change under the reader.
    fn push_view(&mut self, view: Focus) {
        self.follow = false;
        self.landing = None;
        self.set_scroll(view, |_| 0);
        self.focus.push(view);
    }

    pub fn key(&mut self, key: crossterm::event::KeyEvent) -> Outcome {
        use crossterm::event::{KeyCode, KeyModifiers};
        let focus = self.focus();
        if key.modifiers.contains(KeyModifiers::CONTROL) {
            return match key.code {
                KeyCode::Char('c') => Outcome::Cancel,
                _ => Outcome::None,
            };
        }
        if key.code == KeyCode::Esc {
            self.focus.pop();
            return if self.focus.is_empty() {
                Outcome::Close
            } else {
                Outcome::None
            };
        }
        if focus != Focus::Tree {
            let page = self.tree_height.get().max(2) - 1;
            match key.code {
                KeyCode::Up => self.set_scroll(focus, |s| s.saturating_sub(1)),
                KeyCode::Down => self.set_scroll(focus, |s| s.saturating_add(1)),
                KeyCode::PageUp => self.set_scroll(focus, |s| s.saturating_sub(page)),
                KeyCode::PageDown => self.set_scroll(focus, |s| s.saturating_add(page)),
                KeyCode::Home => self.set_scroll(focus, |_| 0),
                // Clamped to the content at the next draw.
                KeyCode::End => self.set_scroll(focus, |_| usize::MAX),
                KeyCode::Char('j') | KeyCode::Enter | KeyCode::Right if focus == Focus::Detail => {
                    self.push_view(Focus::Json)
                }
                KeyCode::Left => {
                    self.focus.pop();
                }
                _ => {}
            }
            return Outcome::None;
        }
        let rows = self.rows();
        let idx = rows.iter().position(|(k, _)| *k == self.cursor);
        let page = self.tree_height.get().max(1);
        // Every key but End is the reader taking over: stop following and
        // forget where the Inspector was going to land.
        if key.code != KeyCode::End {
            self.follow = false;
            self.landing = None;
        }
        let at = |i: usize| rows.get(i).map(|(k, _)| k.clone());
        match key.code {
            KeyCode::Up => {
                if let Some(k) = idx.and_then(|i| at(i.saturating_sub(1))) {
                    self.cursor = k;
                }
            }
            KeyCode::Down => {
                if let Some(k) = idx.and_then(|i| at((i + 1).min(rows.len() - 1))) {
                    self.cursor = k;
                }
            }
            KeyCode::PageUp => {
                if let Some(k) = idx.and_then(|i| at(i.saturating_sub(page))) {
                    self.cursor = k;
                }
            }
            KeyCode::PageDown => {
                if let Some(k) = idx.and_then(|i| at((i + page).min(rows.len() - 1))) {
                    self.cursor = k;
                }
            }
            KeyCode::Home => {
                if let Some(k) = at(0) {
                    self.cursor = k;
                }
            }
            KeyCode::End => {
                // Follow the latest activity of the newest turn; End owns
                // the cursor now, so a pending landing must not undo it.
                if let Some(t) = self.newest() {
                    self.expanded.insert(Key::Turn(t));
                    self.follow = true;
                    self.landing = None;
                    if self.loaded(t) {
                        self.move_to_latest(t);
                    } else {
                        self.cursor = Key::Turn(t);
                    }
                }
            }
            KeyCode::Right | KeyCode::Enter => {
                let k = self.cursor.clone();
                if self.has_children(&k) {
                    if !self.expanded.insert(k.clone()) {
                        // Already open: step to its first child.
                        if let Some(i) = idx {
                            if let Some((child, d)) = rows.get(i + 1) {
                                if *d > rows[i].1 {
                                    self.cursor = child.clone();
                                }
                            }
                        }
                    }
                } else {
                    self.push_view(Focus::Detail);
                }
            }
            KeyCode::Char('j') => {
                if matches!(self.cursor, Key::Chunk(..) | Key::Event(..)) {
                    self.push_view(Focus::Json);
                }
            }
            KeyCode::Left => {
                let k = self.cursor.clone();
                if self.expanded.contains(&k) && self.has_children(&k) {
                    self.expanded.remove(&k);
                } else if let Some(i) = idx {
                    let d = rows[i].1;
                    if let Some((parent, _)) = rows[..i].iter().rev().find(|(_, pd)| *pd < d) {
                        self.cursor = parent.clone();
                    }
                }
            }
            _ => {}
        }
        match self.wanted() {
            Some((turn, after, token)) => Outcome::Fetch { turn, after, token },
            None => Outcome::None,
        }
    }

    fn row_text(&self, key: &Key) -> String {
        match key {
            Key::Turn(t) => {
                let head = self.heads.iter().find(|h| h.turn == *t);
                let prompt = head.map(|h| preview(&h.prompt, 40)).unwrap_or_default();
                let state = head.map(|h| h.state.as_str()).unwrap_or("");
                let loading = match self.turns.get(t).map(|n| &n.load) {
                    Some(Load::Fetching(_)) => "  loading...",
                    Some(Load::Failed) => "  trace not loaded; any key retries",
                    _ => "",
                };
                format!("turn {t}  {state}  \"{prompt}\"{loading}")
            }
            Key::Step(_, s) => format!("step {s}  model exchange"),
            Key::Attempt(t, s, a) => {
                let node = self
                    .turns
                    .get(t)
                    .and_then(|n| n.steps.get(s))
                    .and_then(|st| st.attempts.get(a));
                let state = node
                    .and_then(|n| n.terminal.clone())
                    .unwrap_or_else(|| "running".into());
                let start = node
                    .and_then(|n| n.initial_ms)
                    .map(clock)
                    .unwrap_or_else(|| "-".into());
                let chunks: usize = node.map_or(0, |n| {
                    n.items
                        .iter()
                        .map(|i| match i {
                            Item::Block { chunks, .. } => chunks.len(),
                            Item::Event(_) => 0,
                        })
                        .sum()
                });
                format!("attempt {a}  {state}  started {start}  {chunks} chunks")
            }
            Key::Block(..) => match self.block(key) {
                Some((kind, chunks)) => {
                    let bytes: usize = chunks
                        .iter()
                        .filter_map(|(q, o)| self.chunk(*q, *o))
                        .map(|c| c.text.len())
                        .sum();
                    format!("{}  {} chunks  {bytes} B", block_title(kind), chunks.len())
                }
                None => "block".into(),
            },
            Key::Chunk(q, o) => match self.chunk(*q, *o) {
                Some(c) => format!(
                    "#{q}:{o}  +{} ms  {}  {}",
                    c.offset_ms,
                    c.kind,
                    quoted_preview(&c.text, 48)
                ),
                None => format!("#{q}:{o}"),
            },
            Key::Event(q) => match self.event(*q) {
                Some(e) => {
                    let off = e
                        .offset_ms
                        .map(|o| format!("  +{o} ms"))
                        .unwrap_or_default();
                    format!("#{q}  {}{off}  {}", escape_inline(&e.kind), clock(e.ts))
                }
                None => format!("#{q}"),
            },
        }
    }

    fn detail_lines(&self) -> Vec<Line<'static>> {
        let dim = Style::default().add_modifier(Modifier::DIM);
        let mut lines = Vec::new();
        if let Some(a) = self.anchor(&self.cursor) {
            lines.push(Line::styled(
                format!("address  {}", escape_inline(&a.to_string())),
                dim,
            ));
        }
        match &self.cursor {
            Key::Chunk(q, o) => {
                if let Some(c) = self.chunk(*q, *o) {
                    let at = c
                        .initial_ms
                        .map(|i| {
                            format!(
                                "{} + {} ms = {}",
                                clock(i),
                                c.offset_ms,
                                clock(i + c.offset_ms)
                            )
                        })
                        .unwrap_or_else(|| format!("+{} ms", c.offset_ms));
                    lines.push(Line::styled(format!("time     {at}"), dim));
                    lines.push(Line::styled(
                        format!(
                            "kind     {}  ({} bytes)",
                            escape_inline(&c.kind),
                            c.text.len()
                        ),
                        dim,
                    ));
                    for l in escape_lines(&c.text) {
                        lines.push(Line::raw(l));
                    }
                }
            }
            Key::Event(q) => {
                if let Some(e) = self.event(*q) {
                    lines.push(Line::styled(
                        format!("kind     {}  at {}", escape_inline(&e.kind), clock(e.ts)),
                        dim,
                    ));
                    if let Value::Object(m) = &e.data {
                        for (k, v) in m {
                            // Strings show their exact content: newlines as
                            // line breaks, every other control escaped.
                            let v = match v {
                                Value::String(s) => s.clone(),
                                other => other.to_string(),
                            };
                            let mut first = true;
                            for l in escape_lines(&v) {
                                if first {
                                    lines.push(Line::raw(format!("{}: {l}", escape_inline(k))));
                                    first = false;
                                } else {
                                    lines.push(Line::raw(format!("  {l}")));
                                }
                            }
                        }
                    }
                }
            }
            other => lines.push(Line::raw(self.row_text(other))),
        }
        lines
    }

    fn json_lines(&self) -> Vec<Line<'static>> {
        let seq = match &self.cursor {
            Key::Chunk(q, _) | Key::Event(q) => *q,
            _ => return vec![Line::raw("Select a chunk or event to see its JSON.")],
        };
        let Some(e) = self.event(seq) else {
            return Vec::new();
        };
        json_text(e)
            .lines()
            .map(|l| Line::raw(l.to_string()))
            .collect()
    }

    /// `urgent` is a status the reader must see whole (a quit confirmation,
    /// a daemon going away): it then comes before the key hints.
    pub fn draw(&self, f: &mut Frame, area: Rect, status: &str, urgent: bool) {
        let focus = self.focus();
        let [header, body, footer] = Layout::vertical([
            Constraint::Length(1),
            Constraint::Min(1),
            Constraint::Length(1),
        ])
        .areas(area);
        let follow = if self.follow { "  [following]" } else { "" };
        let title = format!("Inspector · {}{follow}", escape_inline(&self.session));
        f.render_widget(
            Paragraph::new(Line::styled(
                truncate(&title, header.width as usize),
                Style::default().add_modifier(Modifier::REVERSED),
            )),
            header,
        );
        // Keys first: they are what a reader needs; the status gets the
        // rest, unless it is urgent, when the hints get what is left.
        let hints = match focus {
            Focus::Tree if matches!(self.cursor, Key::Chunk(..) | Key::Event(..)) => {
                "→ open · ← close · End follow · j JSON · Esc back"
            }
            Focus::Tree => "→ open · ← close · End follow · Esc back",
            Focus::Detail => "↑↓ scroll · Enter JSON · Esc back",
            Focus::Json => "↑↓ scroll · Esc back",
        };
        let width = footer.width as usize;
        let (status, hints) = if urgent {
            let status = truncate(status, width);
            let room = width.saturating_sub(status.width() + 2);
            let hints = if hints.width() <= room {
                hints.to_string()
            } else {
                String::new()
            };
            (status, hints)
        } else {
            let room = width.saturating_sub(hints.width() + 2);
            (truncate(status, room), hints.to_string())
        };
        let pad = width.saturating_sub(status.width() + hints.width());
        f.render_widget(
            Paragraph::new(Line::from(vec![
                Span::styled(status, Style::default().add_modifier(Modifier::DIM)),
                Span::raw(" ".repeat(pad)),
                Span::raw(hints),
            ])),
            footer,
        );

        if focus == Focus::Json {
            let block = Block::default().borders(Borders::TOP).title(" event JSON ");
            let inner = block.inner(body);
            f.render_widget(block, body);
            self.render_scrolled(f, inner, Focus::Json, self.json_lines());
            return;
        }

        let detail_h = if focus == Focus::Detail {
            body.height.saturating_sub(body.height / 3).max(3)
        } else {
            (body.height / 3).clamp(3, 10)
        };
        let [tree_area, detail_area] =
            Layout::vertical([Constraint::Min(1), Constraint::Length(detail_h)]).areas(body);
        self.draw_tree(f, tree_area);
        let title = if focus == Focus::Detail {
            " expanded "
        } else {
            " selected "
        };
        let block = Block::default().borders(Borders::TOP).title(title);
        let inner = block.inner(detail_area);
        f.render_widget(block, detail_area);
        self.render_scrolled(f, inner, Focus::Detail, self.detail_lines());
    }

    /// Wrap lines to the area and show the rows from the view's offset,
    /// which is clamped (and kept clamped) so the last row reaches the
    /// bottom and Up always moves.
    fn render_scrolled(&self, f: &mut Frame, area: Rect, view: Focus, lines: Vec<Line<'static>>) {
        let width = area.width.max(1) as usize;
        let mut rows: Vec<Line<'static>> = Vec::new();
        for line in lines {
            rows.extend(wrap_line(line, width));
        }
        let max = rows.len().saturating_sub(area.height as usize);
        let mut m = self.scroll_max.get();
        m[Self::scroll_slot(view)] = max;
        self.scroll_max.set(m);
        self.set_scroll(view, |s| s.min(max));
        let top = self.scroll.get()[Self::scroll_slot(view)];
        let height = area.height as usize;
        let below = rows.len().saturating_sub(top + height);
        let mut shown: Vec<Line> = rows.into_iter().skip(top).take(height).collect();
        // More below than fits: the last row says so, never a silent cut.
        if below > 0 && height > 1 {
            shown.pop();
            let how = if view == Focus::Tree || self.focus() == Focus::Tree {
                "Enter expands"
            } else {
                "↓ scrolls"
            };
            shown.push(Line::styled(
                format!("… {} more lines ({how})", below + 1),
                Style::default().add_modifier(Modifier::DIM),
            ));
        }
        f.render_widget(Paragraph::new(shown), area);
    }

    fn draw_tree(&self, f: &mut Frame, area: Rect) {
        let rows = self.rows();
        let h = area.height as usize;
        self.tree_height.set(h);
        let idx = rows
            .iter()
            .position(|(k, _)| *k == self.cursor)
            .unwrap_or(0);
        // A cursor that has not moved keeps its screen row, whatever was
        // inserted or removed above it; otherwise the first visible row
        // stays where it was. Then the cursor is kept in view.
        let same_cursor = match self.drawn_cursor.borrow().as_ref() {
            Some((k, row)) if *k == self.cursor => Some(*row),
            _ => None,
        };
        let mut top = match (same_cursor, self.top_key.borrow().as_ref()) {
            (Some(row), _) => idx.saturating_sub(row),
            (None, Some(k)) => rows
                .iter()
                .position(|(r, _)| r == k)
                .unwrap_or(self.top.get()),
            (None, None) => self.top.get(),
        }
        .min(rows.len().saturating_sub(1));
        if idx < top {
            top = idx;
        } else if idx >= top + h {
            top = idx + 1 - h;
        }
        let w = area.width as usize;
        let lines: Vec<Line> = rows
            .iter()
            .skip(top)
            .take(h)
            .map(|(k, d)| {
                let marker = if !self.has_children(k) {
                    "· "
                } else if self.expanded.contains(k) {
                    "▾ "
                } else {
                    "▸ "
                };
                let text = format!("{}{marker}{}", "  ".repeat(*d), self.row_text(k));
                let text = truncate(&text, w);
                if *k == self.cursor {
                    Line::from(Span::styled(
                        format!("{text:<w$}"),
                        Style::default().add_modifier(Modifier::REVERSED),
                    ))
                } else {
                    Line::raw(text)
                }
            })
            .collect();
        f.render_widget(Paragraph::new(lines), area);
        self.top.set(top);
        *self.top_key.borrow_mut() = rows.get(top).map(|(k, _)| k.clone());
        *self.drawn_cursor.borrow_mut() = Some((self.cursor.clone(), idx - top));
    }
}

/// An event as pretty JSON that stays valid JSON and is safe on a terminal:
/// every control character, including DEL and C1, is written as a JSON
/// `\uXXXX` escape inside strings.
pub fn json_text(e: &Event) -> String {
    let pretty = serde_json::to_string_pretty(e).unwrap_or_default();
    let mut out = String::with_capacity(pretty.len());
    for c in pretty.chars() {
        // serde_json already escapes C0 controls in strings; outside strings
        // only spaces and newlines occur.
        if c != '\n' && c.is_control() {
            out.push_str(&format!("\\u{:04x}", c as u32));
        } else {
            out.push(c);
        }
    }
    out
}

/// Text split at newlines, each line with every control escaped: shows the
/// exact content, line breaks included.
fn escape_lines(s: &str) -> Vec<String> {
    s.split('\n').map(escape_inline).collect()
}

/// Split one line into rows of at most `width` columns, by character. Text
/// here is already escaped, so every character has a width.
fn wrap_line(line: Line<'static>, width: usize) -> Vec<Line<'static>> {
    let mut out = Vec::new();
    let mut row: Vec<Span<'static>> = Vec::new();
    let mut col = 0;
    for span in line.spans {
        let mut cur = String::new();
        for c in span.content.chars() {
            let w = unicode_width::UnicodeWidthChar::width(c).unwrap_or(0);
            if col + w > width && col > 0 {
                row.push(Span::styled(std::mem::take(&mut cur), span.style));
                out.push(Line::from(std::mem::take(&mut row)).style(line.style));
                col = 0;
            }
            cur.push(c);
            col += w;
        }
        if !cur.is_empty() {
            row.push(Span::styled(cur, span.style));
        }
    }
    out.push(Line::from(row).style(line.style));
    out
}

fn chunk_text(c: &Value) -> String {
    match c["k"].as_str() {
        Some("usage") => c["usage"].to_string(),
        Some("tool_call") => {
            let mut s = String::new();
            if let Some(id) = c["id"].as_str() {
                s.push_str(&format!("id={id} "));
            }
            if let Some(n) = c["name"].as_str() {
                s.push_str(&format!("name={n} "));
            }
            s.push_str(c["t"].as_str().unwrap_or(""));
            s
        }
        _ => c["t"].as_str().unwrap_or("").to_string(),
    }
}

/// Escape every control character, including newlines and tabs, so a chunk
/// shows exactly what it holds on one line.
pub fn escape_inline(s: &str) -> String {
    let mut out = String::with_capacity(s.len());
    for c in s.chars() {
        match c {
            '\n' => out.push_str("\\n"),
            '\t' => out.push_str("\\t"),
            '\r' => out.push_str("\\r"),
            c if c.is_control() => out.push_str(&format!("\\u{{{:x}}}", c as u32)),
            c => out.push(c),
        }
    }
    out
}

fn preview(s: &str, max: usize) -> String {
    truncate(&escape_inline(s), max)
}

fn quoted_preview(s: &str, max: usize) -> String {
    format!("\"{}\"", preview(s, max))
}

/// At most `max` display columns of `s`, with `…` when cut. Linear: the
/// width is added up once, character by character.
pub fn truncate(s: &str, max: usize) -> String {
    if s.width() <= max {
        return s.to_string();
    }
    let mut out = String::new();
    let mut w = 0;
    for c in s.chars() {
        let cw = unicode_width::UnicodeWidthChar::width(c).unwrap_or(0);
        if w + cw + 1 > max {
            break;
        }
        w += cw;
        out.push(c);
    }
    out.push('…');
    out
}

/// Recorded or user text quoted in a diagnostic: bounded to `max`
/// characters before anything else (so zero-width characters cannot make
/// it long, nor measuring it slow), then escaped, then cut to `max`
/// columns.
pub fn quote(s: &str, max: usize) -> String {
    let mut end = s.len();
    if let Some((i, _)) = s.char_indices().nth(max) {
        end = i;
    }
    let mut out = truncate(&escape_inline(&s[..end]), max);
    if end < s.len() && !out.ends_with('…') {
        out.push('…');
    }
    out
}

/// Local wall-clock time of a millisecond timestamp, as HH:MM:SS.mmm UTC.
pub fn clock(ms: i64) -> String {
    let secs = ms.div_euclid(1000);
    let milli = ms.rem_euclid(1000);
    let day = secs.rem_euclid(86_400);
    format!(
        "{:02}:{:02}:{:02}.{:03}Z",
        day / 3600,
        (day / 60) % 60,
        day % 60,
        milli
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn quoted_text_is_bounded_by_characters_and_escaped() {
        // Zero-width characters have no display width: only a character
        // bound keeps them from passing through in full.
        let zw = "a".to_string() + &"\u{200b}".repeat(100_000);
        let q = quote(&zw, 40);
        assert!(q.chars().count() <= 41, "{}", q.chars().count());
        assert!(q.ends_with('…'));
        let q = quote("\u{1b}]0;x\u{7}", 40);
        assert!(!q.contains('\u{1b}') && q.contains("\\u{1b}"), "{q:?}");
        assert_eq!(quote("short", 40), "short");
        // Long wide input: measured once per character, not per prefix.
        let wide = "界".repeat(200_000);
        let t = std::time::Instant::now();
        let cut = truncate(&wide, 100_000);
        assert!(cut.width() <= 100_000);
        assert!(
            t.elapsed() < std::time::Duration::from_secs(2),
            "{:?}",
            t.elapsed()
        );
    }
}
