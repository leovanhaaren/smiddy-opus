//! Inspector: one turn's committed events as a tree of
//! turn -> step -> attempt -> block -> timed chunk, with escaped event JSON.
//!
//! Every node has a stable key derived from its anchor
//! `(session, turn, step, attempt, seq, ordinal)`, so the cursor stays on the
//! same node while new events arrive and the same tree rebuilds after a
//! daemon restart. Rows only ever append within their parent, so the rows
//! above the cursor do not move.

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
    Block(i64, i64, i64, String),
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

#[derive(Clone, Debug, Default)]
struct BlockNode {
    id: String,
    chunks: Vec<(i64, usize)>,
}

#[derive(Clone, Debug, Default)]
struct AttemptNode {
    initial_ms: Option<i64>,
    /// Lifecycle events and frames in seq order, as (seq, is_frame).
    lifecycle: Vec<i64>,
    blocks: Vec<BlockNode>,
    terminal: Option<String>,
}

#[derive(Clone, Debug, Default)]
struct StepNode {
    attempts: BTreeMap<i64, AttemptNode>,
}

#[derive(Clone, Debug, Default)]
struct TurnNode {
    loaded: bool,
    /// Trace pages requested and not yet answered.
    fetching: bool,
    /// The last request for this trace failed; the next key asks again.
    failed: bool,
    events: BTreeMap<i64, Event>,
    max_seq: i64,
    /// Events without a step (admission, retry), in seq order.
    leaves: Vec<i64>,
    steps: BTreeMap<i64, StepNode>,
}

impl TurnNode {
    fn insert(&mut self, e: Event) {
        if self.events.contains_key(&e.seq) {
            return;
        }
        let seq = e.seq;
        self.events.insert(seq, e);
        if seq > self.max_seq {
            self.max_seq = seq;
            let e = self.events[&seq].clone();
            self.place(&e);
        } else {
            // Arrived out of order (a trace page after live events): rebuild.
            self.leaves.clear();
            self.steps.clear();
            let all: Vec<Event> = self.events.values().cloned().collect();
            for e in &all {
                self.place(e);
            }
        }
    }

    fn place(&mut self, e: &Event) {
        // Attempt events recorded without a step (a retry admission) belong
        // to the attempt's first step; only the turn admission stays a leaf.
        let step = match (e.step, e.attempt) {
            (Some(s), _) => Some(s),
            (None, Some(_)) if e.kind != "turn.admitted" => Some(1),
            _ => None,
        };
        let (Some(step), Some(attempt)) = (step, e.attempt) else {
            self.leaves.push(e.seq);
            return;
        };
        let a = self
            .steps
            .entry(step)
            .or_default()
            .attempts
            .entry(attempt)
            .or_default();
        match e.kind.as_str() {
            "attempt.started" => {
                a.initial_ms = Some(e.ts);
                a.lifecycle.push(e.seq);
            }
            "stream.frame" => {
                for (ordinal, c) in e.data["chunks"]
                    .as_array()
                    .into_iter()
                    .flatten()
                    .enumerate()
                {
                    let id = block_id(c);
                    match a.blocks.iter_mut().find(|b| b.id == id) {
                        Some(b) => b.chunks.push((e.seq, ordinal)),
                        None => a.blocks.push(BlockNode {
                            id,
                            chunks: vec![(e.seq, ordinal)],
                        }),
                    }
                }
            }
            k => {
                if k.starts_with("attempt.") && k != "attempt.retry_admitted" {
                    a.terminal = Some(k.trim_start_matches("attempt.").to_string());
                }
                a.lifecycle.push(e.seq);
            }
        }
    }
}

fn block_id(c: &Value) -> String {
    match c["k"].as_str().unwrap_or("?") {
        "text" => "text".into(),
        "reasoning" => "reasoning".into(),
        "tool_call" => format!("tool_call {}", c["index"].as_u64().unwrap_or(0)),
        _ => "stream".into(),
    }
}

fn block_title(id: &str) -> String {
    match id {
        "stream" => "stream control (comments, finish, usage, done)".into(),
        other => format!("{other} block"),
    }
}

#[derive(Clone, Debug, PartialEq)]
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
    /// Fetch trace pages of a turn after a seq.
    Fetch {
        turn: i64,
        after: i64,
    },
    /// Leave the Inspector.
    Close,
}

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
    pub follow: bool,
    pub focus: Vec<Focus>,
    /// First visible row of the tree; display state kept across draws.
    top: std::cell::Cell<usize>,
    /// First shown row of the detail or JSON view; a logical offset, not
    /// bounded by a 16-bit terminal scroll.
    detail_scroll: usize,
    /// Move the cursor to the latest activity once this turn's trace loads.
    land_on_latest: Option<i64>,
    tree_height: std::cell::Cell<usize>,
}

impl Inspector {
    /// Open on `turn`, expanding it; when `latest`, land on its newest node
    /// and follow it once the trace has loaded.
    pub fn open(session: String, heads: Vec<TurnHead>, turn: i64, latest: bool) -> Inspector {
        let mut ins = Inspector {
            session,
            turns: BTreeMap::new(),
            heads,
            expanded: HashSet::new(),
            cursor: Key::Turn(turn),
            follow: false,
            focus: vec![Focus::Tree],
            top: std::cell::Cell::new(0),
            detail_scroll: 0,
            land_on_latest: latest.then_some(turn),
            tree_height: std::cell::Cell::new(10),
        };
        ins.expanded.insert(Key::Turn(turn));
        ins
    }

    pub fn set_heads(&mut self, heads: Vec<TurnHead>) {
        self.heads = heads;
    }

    /// The fetch needed to show an expanded turn whose trace is not loaded.
    pub fn wanted(&mut self) -> Option<(i64, i64)> {
        for k in &self.expanded {
            if let Key::Turn(t) = k {
                let node = self.turns.entry(*t).or_default();
                if !node.loaded && !node.fetching {
                    node.fetching = true;
                    node.failed = false;
                    return Some((*t, node.max_seq));
                }
            }
        }
        None
    }

    /// A trace request failed (connection lost); it is asked again later.
    pub fn page_failed(&mut self, turn: i64) {
        if let Some(n) = self.turns.get_mut(&turn) {
            n.fetching = false;
            n.failed = true;
        }
    }

    /// A trace page arrived. `full` means more may follow after its last seq.
    pub fn page(&mut self, turn: i64, events: Vec<Event>, full: bool) -> Outcome {
        let node = self.turns.entry(turn).or_default();
        let last = events.last().map(|e| e.seq);
        for e in events {
            node.insert(e);
        }
        if full {
            return Outcome::Fetch {
                turn,
                after: last.unwrap_or(node.max_seq),
            };
        }
        node.loaded = true;
        node.fetching = false;
        if self.land_on_latest == Some(turn) {
            self.land_on_latest = None;
            let running = self
                .heads
                .iter()
                .find(|h| h.turn == turn)
                .is_some_and(|h| h.state == "running" || h.state == "waiting");
            self.move_to_latest(turn);
            self.follow = running;
        }
        Outcome::None
    }

    /// A live committed event. Ignored for turns not opened yet: their trace
    /// is fetched when opened.
    pub fn live(&mut self, e: &Event) {
        let Some(turn) = e.turn else { return };
        let Some(node) = self.turns.get_mut(&turn) else {
            return;
        };
        if !node.loaded && !node.fetching {
            return;
        }
        node.insert(e.clone());
        if self.follow {
            self.move_to_latest(turn);
        }
    }

    fn latest_key(&self, turn: i64) -> Key {
        let Some(node) = self.turns.get(&turn) else {
            return Key::Turn(turn);
        };
        let Some((step, s)) = node.steps.iter().next_back() else {
            return node
                .leaves
                .last()
                .map_or(Key::Turn(turn), |q| Key::Event(*q));
        };
        let Some((attempt, a)) = s.attempts.iter().next_back() else {
            return Key::Step(turn, *step);
        };
        let last_life = a.lifecycle.last().copied();
        let last_chunk = a
            .blocks
            .iter()
            .filter_map(|b| b.chunks.last().map(|c| (b.id.clone(), *c)))
            .max_by_key(|(_, c)| *c);
        match (last_life, last_chunk) {
            (Some(l), Some((_, (cs, _)))) if l > cs => Key::Event(l),
            (_, Some((id, (cs, o)))) => {
                let _ = id;
                Key::Chunk(cs, o)
            }
            (Some(l), None) => Key::Event(l),
            (None, None) => Key::Attempt(turn, *step, *attempt),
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
                    if matches!(key, Key::Event(q) if att.lifecycle.contains(q)) {
                        return path;
                    }
                    for b in &att.blocks {
                        if matches!(key, Key::Chunk(q, o) if b.chunks.contains(&(*q, *o))) {
                            path.push(Key::Block(*t, *s, *a, b.id.clone()));
                            return path;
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
            // Step-less events and steps interleave by first seq.
            let mut items: Vec<(i64, Option<i64>)> =
                node.leaves.iter().map(|q| (*q, None)).collect();
            for (s, step) in &node.steps {
                let first = step
                    .attempts
                    .values()
                    .flat_map(|a| {
                        a.lifecycle.first().copied().into_iter().chain(
                            a.blocks
                                .iter()
                                .filter_map(|b| b.chunks.first().map(|c| c.0)),
                        )
                    })
                    .min()
                    .unwrap_or(i64::MAX);
                items.push((first, Some(*s)));
            }
            items.sort();
            for (q, step) in items {
                let Some(s) = step else {
                    out.push((Key::Event(q), 1));
                    continue;
                };
                let sk = Key::Step(h.turn, s);
                out.push((sk.clone(), 1));
                if !self.expanded.contains(&sk) {
                    continue;
                }
                for (a, att) in &node.steps[&s].attempts {
                    let ak = Key::Attempt(h.turn, s, *a);
                    out.push((ak.clone(), 2));
                    if !self.expanded.contains(&ak) {
                        continue;
                    }
                    // attempt.started first, blocks, then later lifecycle events.
                    let (first, rest) = match att.lifecycle.split_first() {
                        Some((f, r)) => (Some(*f), r),
                        None => (None, &[][..]),
                    };
                    if let Some(f) = first {
                        out.push((Key::Event(f), 3));
                    }
                    for b in &att.blocks {
                        let bk = Key::Block(h.turn, s, *a, b.id.clone());
                        out.push((bk.clone(), 3));
                        if self.expanded.contains(&bk) {
                            for (q, o) in &b.chunks {
                                out.push((Key::Chunk(*q, *o), 4));
                            }
                        }
                    }
                    for q in rest {
                        out.push((Key::Event(*q), 3));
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
                .is_none_or(|n| !n.loaded || !n.events.is_empty()),
            Key::Step(..) | Key::Attempt(..) | Key::Block(..) => true,
            Key::Chunk(..) | Key::Event(..) => false,
        }
    }

    fn event(&self, seq: i64) -> Option<&Event> {
        self.turns.values().find_map(|n| n.events.get(&seq))
    }

    fn attempt_of(&self, e: &Event) -> Option<&AttemptNode> {
        self.turns
            .get(&e.turn?)?
            .steps
            .get(&e.step?)?
            .attempts
            .get(&e.attempt?)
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

    /// Every loaded chunk of a turn in address order.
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
        self.turns.get(&turn).is_some_and(|n| n.loaded)
    }

    pub fn key(&mut self, key: crossterm::event::KeyEvent) -> Outcome {
        use crossterm::event::KeyCode;
        let focus = self.focus.last().cloned().unwrap_or(Focus::Tree);
        if key.code == KeyCode::Esc {
            self.focus.pop();
            return if self.focus.is_empty() {
                Outcome::Close
            } else {
                Outcome::None
            };
        }
        match focus {
            Focus::Json | Focus::Detail => {
                match key.code {
                    KeyCode::Up => self.detail_scroll = self.detail_scroll.saturating_sub(1),
                    KeyCode::Down => self.detail_scroll = self.detail_scroll.saturating_add(1),
                    KeyCode::End => self.detail_scroll = usize::MAX,
                    KeyCode::PageUp => self.detail_scroll = self.detail_scroll.saturating_sub(10),
                    KeyCode::PageDown => self.detail_scroll = self.detail_scroll.saturating_add(10),
                    KeyCode::Home => self.detail_scroll = 0,
                    KeyCode::Char('j') | KeyCode::Enter | KeyCode::Right
                        if focus == Focus::Detail =>
                    {
                        self.detail_scroll = 0;
                        self.focus.push(Focus::Json);
                    }
                    KeyCode::Left => {
                        self.focus.pop();
                    }
                    _ => {}
                }
                return Outcome::None;
            }
            Focus::Tree => {}
        }
        let rows = self.rows();
        let idx = rows.iter().position(|(k, _)| *k == self.cursor);
        let page = self.tree_height.get().max(1);
        match key.code {
            KeyCode::Up => {
                self.follow = false;
                if let Some(i) = idx {
                    self.cursor = rows[i.saturating_sub(1)].0.clone();
                }
            }
            KeyCode::Down => {
                self.follow = false;
                if let Some(i) = idx {
                    self.cursor = rows[(i + 1).min(rows.len() - 1)].0.clone();
                }
            }
            KeyCode::PageUp => {
                self.follow = false;
                if let Some(i) = idx {
                    self.cursor = rows[i.saturating_sub(page)].0.clone();
                }
            }
            KeyCode::PageDown => {
                self.follow = false;
                if let Some(i) = idx {
                    self.cursor = rows[(i + page).min(rows.len() - 1)].0.clone();
                }
            }
            KeyCode::Home => {
                self.follow = false;
                if let Some((k, _)) = rows.first() {
                    self.cursor = k.clone();
                }
            }
            KeyCode::End => {
                // Follow the latest activity of the newest turn.
                if let Some(h) = self.heads.last() {
                    let t = h.turn;
                    self.expanded.insert(Key::Turn(t));
                    if self.loaded(t) {
                        self.move_to_latest(t);
                    } else {
                        self.cursor = Key::Turn(t);
                        self.land_on_latest = Some(t);
                    }
                    self.follow = true;
                }
            }
            KeyCode::Right | KeyCode::Enter => {
                self.follow = false;
                let k = self.cursor.clone();
                if self.has_children(&k) {
                    if self.expanded.insert(k.clone()) {
                        // Just expanded; a turn may need its trace.
                    } else if let Some(i) = idx {
                        if let Some((child, d)) = rows.get(i + 1) {
                            if *d > rows[i].1 {
                                self.cursor = child.clone();
                            }
                        }
                    }
                } else {
                    self.detail_scroll = 0;
                    self.focus.push(Focus::Detail);
                }
            }
            KeyCode::Char('j') => {
                if matches!(self.cursor, Key::Chunk(..) | Key::Event(..)) {
                    self.detail_scroll = 0;
                    self.focus.push(Focus::Json);
                }
            }
            KeyCode::Left => {
                self.follow = false;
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
            Some((turn, after)) => Outcome::Fetch { turn, after },
            None => Outcome::None,
        }
    }

    fn row_text(&self, key: &Key) -> String {
        match key {
            Key::Turn(t) => {
                let head = self.heads.iter().find(|h| h.turn == *t);
                let prompt = head.map(|h| preview(&h.prompt, 40)).unwrap_or_default();
                let state = head.map(|h| h.state.as_str()).unwrap_or("");
                let loading = match self.turns.get(t) {
                    Some(n) if n.fetching && !n.loaded => "  loading...",
                    Some(n) if n.failed && !n.loaded => "  trace not loaded; any key retries",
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
                let chunks: usize =
                    node.map_or(0, |n| n.blocks.iter().map(|b| b.chunks.len()).sum());
                format!("attempt {a}  {state}  started {start}  {chunks} chunks")
            }
            Key::Block(t, s, a, id) => {
                let node = self
                    .turns
                    .get(t)
                    .and_then(|n| n.steps.get(s))
                    .and_then(|st| st.attempts.get(a))
                    .and_then(|at| at.blocks.iter().find(|b| &b.id == id));
                let n = node.map_or(0, |b| b.chunks.len());
                let bytes: usize = node.map_or(0, |b| {
                    b.chunks
                        .iter()
                        .filter_map(|(q, o)| self.chunk(*q, *o))
                        .map(|c| c.text.len())
                        .sum()
                });
                format!("{}  {n} chunks  {bytes} B", block_title(id))
            }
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
                    format!("#{q}  {}{off}  {}", e.kind, clock(e.ts))
                }
                None => format!("#{q}"),
            },
        }
    }

    fn detail_lines(&self) -> Vec<Line<'static>> {
        let dim = Style::default().add_modifier(Modifier::DIM);
        let mut lines = Vec::new();
        if let Some(a) = self.anchor(&self.cursor) {
            lines.push(Line::styled(format!("address  {a}"), dim));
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
                        format!("kind     {}  ({} bytes)", c.kind, c.text.len()),
                        dim,
                    ));
                    for l in escape_all(&c.text).split('\n') {
                        lines.push(Line::raw(l.to_string()));
                    }
                }
            }
            Key::Event(q) => {
                if let Some(e) = self.event(*q) {
                    lines.push(Line::styled(
                        format!("kind     {}  at {}", e.kind, clock(e.ts)),
                        dim,
                    ));
                    if let Value::Object(m) = &e.data {
                        for (k, v) in m {
                            let v = match v {
                                Value::String(s) => s.clone(),
                                other => other.to_string(),
                            };
                            lines.push(Line::raw(format!("{k}: {}", escape_all(&v))));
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
        let json = serde_json::to_string_pretty(e).unwrap_or_default();
        json.lines()
            .map(|l| Line::raw(super::app::sanitize(l)))
            .collect()
    }

    pub fn draw(&self, f: &mut Frame, area: Rect, status: &str) {
        let focus = self.focus.last().cloned().unwrap_or(Focus::Tree);
        let [header, body, footer] = Layout::vertical([
            Constraint::Length(1),
            Constraint::Min(1),
            Constraint::Length(1),
        ])
        .areas(area);
        let follow = if self.follow { "  [following]" } else { "" };
        let title = format!("Inspector · {}{follow}", self.session);
        f.render_widget(
            Paragraph::new(Line::styled(
                truncate(&title, header.width as usize),
                Style::default().add_modifier(Modifier::REVERSED),
            )),
            header,
        );
        let hints = match focus {
            Focus::Tree => "Right/Enter drill · Left collapse · End follow · j JSON · Esc back",
            Focus::Detail => "Up/Down scroll · Enter JSON · Esc back",
            Focus::Json => "Up/Down scroll · Esc back",
        };
        let status = format!("{status}  {hints}");
        f.render_widget(
            Paragraph::new(Line::styled(
                truncate(&status, footer.width as usize),
                Style::default().add_modifier(Modifier::DIM),
            )),
            footer,
        );

        if focus == Focus::Json {
            let block = Block::default()
                .borders(Borders::TOP)
                .title(" event JSON (escaped) ");
            let inner = block.inner(body);
            f.render_widget(block, body);
            self.render_scrolled(f, inner, self.json_lines());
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
        self.render_scrolled(f, inner, self.detail_lines());
    }

    /// Wrap lines to the area and show the rows from the scroll offset,
    /// clamped so the last row can reach the bottom.
    fn render_scrolled(&self, f: &mut Frame, area: Rect, lines: Vec<Line<'static>>) {
        let width = area.width.max(1) as usize;
        let mut rows: Vec<Line<'static>> = Vec::new();
        for line in lines {
            rows.extend(wrap_line(line, width));
        }
        let top = self
            .detail_scroll
            .min(rows.len().saturating_sub(area.height as usize));
        let shown: Vec<Line> = rows
            .into_iter()
            .skip(top)
            .take(area.height as usize)
            .collect();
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
        // Keep the cursor in view without moving rows that are already shown.
        let mut top = self.top.get().min(rows.len().saturating_sub(1));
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
    }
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

/// Escape control characters except newlines, for multi-line detail.
fn escape_all(s: &str) -> String {
    let mut out = String::with_capacity(s.len());
    for c in s.chars() {
        match c {
            '\n' => out.push('\n'),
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

fn truncate(s: &str, max: usize) -> String {
    if s.width() <= max {
        return s.to_string();
    }
    let mut out = String::new();
    for c in s.chars() {
        if out.width() + c.to_string().width() + 1 > max {
            break;
        }
        out.push(c);
    }
    out.push('…');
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
