//! S3.2: per-session draft (text and cursor), shelved drafts, Workspace
//! filter, Inspector expansions, follow and cursor, and transcript scroll
//! anchor survive switching sessions within a client; keys typed while
//! replies stream lose no character; streaming never moves a historical
//! selection. In-process with a simulated key and event stream, plus one
//! real-binary test that holds a stream mid-way with the daemon's `frame`
//! barrier while typing through a terminal.

mod common;

use common::*;
use crossterm::event::{KeyCode, KeyEvent, KeyModifiers};
use ratatui::backend::TestBackend;
use ratatui::Terminal;
use serde_json::{json, Value};
use smiddy::client::app::{Action, App, Link};
use smiddy::client::inspector::Key;
use smiddy::protocol::SessionSummary;
use smiddy::store::Event;
use std::path::Path;
use std::time::{Duration, Instant};

const A: &str = "s-alpha";
const B: &str = "s-beta";
const W: u16 = 100;
const H: u16 = 16;

fn key(c: KeyCode) -> KeyEvent {
    KeyEvent::new(c, KeyModifiers::NONE)
}

fn ctrl(c: char) -> KeyEvent {
    KeyEvent::new(KeyCode::Char(c), KeyModifiers::CONTROL)
}

fn screen(app: &App) -> String {
    let mut term = Terminal::new(TestBackend::new(W, H)).unwrap();
    term.draw(|f| app.draw(f)).unwrap();
    let buf = term.backend().buffer().clone();
    let mut out = String::new();
    for y in 0..H {
        for x in 0..W {
            out.push_str(buf[(x, y)].symbol());
        }
        out.push('\n');
    }
    out
}

/// The transcript rows of a conversation screen (above status and composer).
fn transcript(s: &str) -> String {
    s.lines()
        .take(H as usize - 3)
        .collect::<Vec<_>>()
        .join("\n")
}

/// Events as the daemon commits them: one global seq across sessions.
#[derive(Default)]
struct Log {
    seq: i64,
    events: Vec<Event>,
}

impl Log {
    fn push(&mut self, session: &str, kind: &str, turn: i64, data: Value) -> Event {
        self.seq += 1;
        let e = Event {
            seq: self.seq,
            v: 1,
            kind: kind.into(),
            ts: 1_700_000_000_000 + self.seq,
            session: session.into(),
            turn: Some(turn),
            step: Some(1),
            attempt: Some(1),
            offset_ms: Some(self.seq),
            data,
        };
        self.events.push(e.clone());
        e
    }

    fn frame(&mut self, session: &str, turn: i64, text: &str) -> Event {
        let o = self.seq + 1;
        self.push(
            session,
            "stream.frame",
            turn,
            json!({"chunks": [{"o": o, "k": "text", "t": text}]}),
        )
    }

    /// A settled turn 1 with many lines, and a running turn 2.
    fn history(&mut self, session: &str, tag: &str) {
        self.push(
            session,
            "turn.admitted",
            1,
            json!({"text": format!("{tag} one")}),
        );
        self.push(session, "attempt.started", 1, json!({}));
        for i in 0..30 {
            self.frame(session, 1, &format!("{tag} old line {i}\n"));
        }
        self.push(session, "attempt.settled", 1, json!({}));
        self.push(
            session,
            "turn.admitted",
            2,
            json!({"text": format!("{tag} two")}),
        );
        self.push(session, "attempt.started", 2, json!({}));
        self.frame(session, 2, &format!("{tag} live 0\n"));
    }

    /// Committed events of a session after `after`, as a watch delivers them.
    fn after(&self, session: &str, after: i64) -> Vec<Event> {
        self.events
            .iter()
            .filter(|e| e.session == session && e.seq > after)
            .cloned()
            .collect()
    }

    fn page(&self, session: &str, turn: i64, after: i64) -> Vec<Event> {
        self.events
            .iter()
            .filter(|e| e.session == session && e.turn == Some(turn) && e.seq > after)
            .take(4)
            .cloned()
            .collect()
    }
}

/// Answer the Inspector's trace requests from the log.
fn serve(app: &mut App, log: &Log, mut action: Action) {
    let session = app.session.clone().unwrap();
    for _ in 0..1000 {
        let Action::Fetch { turn, after, token } = action else {
            return;
        };
        action = app.trace_page(turn, token, log.page(&session, turn, after));
    }
    panic!("trace never finished loading");
}

/// What the client does on `Action::Open`: switch, then catch the shown
/// session up from its own cursor (or from the start when new here).
fn open(app: &mut App, log: &Log, session: &str) {
    app.switch_to(session);
    let after = app.cursor_seq;
    for e in log.after(session, after) {
        let a = app.apply_event(&e);
        serve(app, log, a);
    }
    let a = app.trace_retry();
    serve(app, log, a);
}

fn summaries() -> Vec<SessionSummary> {
    [(A, 1, "alpha one"), (B, 2, "beta one")]
        .into_iter()
        .map(|(s, order, title)| SessionSummary {
            session: s.into(),
            order,
            title: title.into(),
            turns: 2,
            status: "running".into(),
            ..Default::default()
        })
        .collect()
}

fn connected() -> App {
    let mut app = App::new();
    app.link = Link::Connected {
        build: "test".into(),
        pid: 1,
    };
    app.workspace.update(1, summaries());
    app
}

/// A model of the composer: the text and the cursor as a byte index.
struct Model {
    text: String,
    cursor: usize,
}

impl Model {
    fn apply(&mut self, k: KeyCode) {
        match k {
            KeyCode::Char(c) => {
                self.text.insert(self.cursor, c);
                self.cursor += c.len_utf8();
            }
            KeyCode::Left => {
                if let Some(c) = self.text[..self.cursor].chars().next_back() {
                    self.cursor -= c.len_utf8();
                }
            }
            KeyCode::Right => {
                if let Some(c) = self.text[self.cursor..].chars().next() {
                    self.cursor += c.len_utf8();
                }
            }
            KeyCode::Backspace => {
                if let Some(c) = self.text[..self.cursor].chars().next_back() {
                    self.cursor -= c.len_utf8();
                    self.text.remove(self.cursor);
                }
            }
            _ => unreachable!(),
        }
    }
}

/// A deterministic key script: mostly characters (multi-byte too), some
/// cursor moves and deletions.
fn script(seed: u64, n: usize) -> Vec<KeyCode> {
    let chars: Vec<char> = "abc xyz é漢✓".chars().collect();
    let mut x = seed;
    (0..n)
        .map(|_| {
            x = x
                .wrapping_mul(6364136223846793005)
                .wrapping_add(1442695040888963407);
            match (x >> 33) % 10 {
                0 => KeyCode::Left,
                1 => KeyCode::Right,
                2 => KeyCode::Backspace,
                r => KeyCode::Char(chars[((x >> 40) as usize + r as usize) % chars.len()]),
            }
        })
        .collect()
}

#[test]
fn draft_scroll_filter_and_inspector_survive_switch_round_trips() {
    let mut log = Log::default();
    log.history(A, "alpha");
    log.history(B, "beta");
    let mut app = connected();
    open(&mut app, &log, A);

    // A: a draft with the cursor inside it, one shelved draft, scrolled back.
    for c in "shelve me".chars() {
        app.key(key(KeyCode::Char(c)));
    }
    app.key(ctrl('c'));
    for c in "alpha draft".chars() {
        app.key(key(KeyCode::Char(c)));
    }
    for _ in 0..6 {
        app.key(key(KeyCode::Left));
    }
    screen(&app);
    app.key(key(KeyCode::PageUp));
    app.key(key(KeyCode::PageUp));
    let anchor = app.anchor.expect("scrolled back");
    // The Inspector on the turn scrolled to, with a chunk selected.
    let a = app.key(ctrl('o'));
    serve(&mut app, &log, a);
    for _ in 0..6 {
        let a = app.key(key(KeyCode::Down));
        serve(&mut app, &log, a);
    }
    let a = app.key(key(KeyCode::Right));
    serve(&mut app, &log, a);
    let ins = app.inspector.as_ref().unwrap();
    let (a_cursor, a_rows, a_follow) = (ins.cursor.clone(), ins.rows(), ins.follow);
    assert!(!a_follow);
    let a_screen = screen(&app);
    // The Workspace filter.
    app.key(ctrl('p'));
    app.key(key(KeyCode::Char('/')));
    for c in "be".chars() {
        app.key(key(KeyCode::Char(c)));
    }
    app.key(key(KeyCode::Enter));
    assert_eq!(app.workspace.filter, "be");

    // B: new here, its history loads; its own draft, filter and Inspector
    // state.
    open(&mut app, &log, B);
    assert_eq!(app.session.as_deref(), Some(B));
    assert!(app.inspector.is_none(), "B has its own (no) Inspector");
    assert_eq!(app.workspace.filter, "", "B has its own (no) filter");
    assert_eq!(app.composer.text, "", "B has its own draft");
    assert!(app.shelved.is_empty());
    assert!(app.anchor.is_none(), "B follows its end");
    assert!(screen(&app).contains("beta live 0"));
    for c in "beta draft".chars() {
        app.key(key(KeyCode::Char(c)));
    }
    app.key(key(KeyCode::Home));
    // B's Inspector follows its latest activity (End).
    let a = app.key(ctrl('o'));
    serve(&mut app, &log, a);
    assert!(app.inspector.as_ref().unwrap().follow);

    // Back to A: everything as left. Opening shows the conversation (its
    // Inspector is kept behind it); Ctrl+O shows the Inspector as left.
    for round in 0..3 {
        open(&mut app, &log, A);
        assert!(app.inspector.is_none(), "round {round}: conversation first");
        assert_eq!(app.composer.text, "alpha draft", "round {round}");
        assert_eq!(app.composer.cursor, "alpha".len());
        assert_eq!(app.shelved, vec!["shelve me".to_string()]);
        assert_eq!(app.anchor, Some(anchor));
        assert_eq!(app.workspace.filter, "be", "A's filter is back");
        let a = app.key(ctrl('o'));
        serve(&mut app, &log, a);
        let ins = app.inspector.as_ref().expect("A's Inspector is back");
        assert_eq!(ins.cursor, a_cursor);
        assert_eq!(ins.rows(), a_rows, "expansions kept");
        assert_eq!(ins.follow, a_follow);
        assert_eq!(screen(&app), a_screen);

        open(&mut app, &log, B);
        assert!(app.inspector.is_none());
        assert_eq!(app.composer.text, "beta draft");
        assert_eq!(app.composer.cursor, 0);
        assert!(app.anchor.is_none());
        assert_eq!(app.workspace.filter, "", "B's own filter");
        let a = app.key(ctrl('o'));
        serve(&mut app, &log, a);
        assert!(app.inspector.as_ref().unwrap().follow);
    }
    // Leaving B's Inspector, the conversation still has its draft.
    app.key(key(KeyCode::Esc));
    assert!(app.inspector.is_none());
    assert!(screen(&app).contains("beta draft"));
    assert_eq!(app.unsent_drafts(), 3, "two drafts and one shelved");
}

#[test]
fn keys_typed_while_both_sessions_stream_lose_no_character() {
    let mut log = Log::default();
    log.history(A, "alpha");
    log.history(B, "beta");
    let mut app = connected();
    open(&mut app, &log, A);
    // A is read scrolled back; that view must stay put while text streams.
    screen(&app);
    app.key(key(KeyCode::PageUp));
    let anchor = app.anchor.expect("scrolled back");
    let a_view = transcript(&screen(&app));
    open(&mut app, &log, B);

    let mut models = [
        (
            A,
            Model {
                text: String::new(),
                cursor: 0,
            },
        ),
        (
            B,
            Model {
                text: String::new(),
                cursor: 0,
            },
        ),
    ];
    let mut lines = [0usize; 2];
    let keys = script(7, 600);
    let mut shown = 1; // B
    for (i, k) in keys.into_iter().enumerate() {
        // Every few keys a frame commits in each session; the shown one's
        // arrives live, the parked one's waits in the log.
        if i % 3 == 0 {
            for (n, s) in [A, B].into_iter().enumerate() {
                lines[n] += 1;
                let e = log.frame(s, 2, &format!("{s} live {}\n", lines[n]));
                if n == shown {
                    app.apply(&e);
                }
            }
        }
        assert_eq!(app.key(key(k)), Action::None);
        models[shown].1.apply(k);
        if i % 97 == 96 {
            shown = 1 - shown;
            open(&mut app, &log, models[shown].0);
        }
        let m = &models[shown].1;
        assert_eq!(app.composer.text, m.text, "key {i} in {}", models[shown].0);
        assert_eq!(app.composer.cursor, m.cursor, "key {i}");
    }
    for (n, (s, m)) in models.iter().enumerate() {
        open(&mut app, &log, s);
        assert_eq!(app.composer.text, m.text, "{s}");
        assert_eq!(app.composer.cursor, m.cursor, "{s}");
        assert!(m.text.chars().count() > 50, "a real draft: {:?}", m.text);
        let last = format!("{s} live {}", lines[n]);
        let reply = &app.turns.last().unwrap().reply;
        assert!(reply.ends_with(&format!("{last}\n")), "{s} caught up");
        if *s == A {
            // Hundreds of lines later the scrolled-back view starts at the
            // same row (the taller draft leaves fewer rows below it).
            assert_eq!(app.anchor, Some(anchor));
            let now = transcript(&screen(&app));
            let rows = now.lines().filter(|l| l.contains("alpha old line")).count();
            assert!(rows >= 5, "{now}");
            let head = |v: &str| v.lines().take(rows).collect::<Vec<_>>().join("\n");
            assert_eq!(head(&now), head(&a_view));
        } else {
            assert!(screen(&app).contains(&last), "B follows its end");
        }
    }
}

#[test]
fn streaming_never_moves_a_historical_inspector_selection() {
    let mut log = Log::default();
    log.history(A, "alpha");
    log.history(B, "beta");
    let mut app = connected();
    open(&mut app, &log, A);
    let a = app.key(ctrl('o'));
    serve(&mut app, &log, a);
    assert!(
        app.inspector.as_ref().unwrap().follow,
        "opened at the running turn"
    );
    // Read history: Home, then into turn 1 until one of its chunks is
    // selected (Right opens a node, Down moves on).
    let a = app.key(key(KeyCode::Home));
    serve(&mut app, &log, a);
    for _ in 0..40 {
        let k = match app.inspector.as_ref().unwrap().cursor {
            Key::Chunk(..) => break,
            // A leaf event row: Right would open its detail; move on.
            Key::Event(_) => KeyCode::Down,
            _ => KeyCode::Right,
        };
        let a = app.key(key(k));
        serve(&mut app, &log, a);
    }
    let ins = app.inspector.as_ref().unwrap();
    assert!(!ins.follow);
    let picked = ins.cursor.clone();
    let Key::Chunk(q, _) = picked else {
        panic!("not a chunk: {picked:?}")
    };
    assert!(
        log.events.iter().any(|e| e.seq == q && e.turn == Some(1)),
        "a chunk of the settled turn: {picked:?}"
    );
    let rows_before = ins.rows();

    // Streaming while shown, then while parked, then shown again.
    for i in 0..20 {
        let e = log.frame(A, 2, &format!("more {i}\n"));
        let a = app.apply_event(&e);
        serve(&mut app, &log, a);
    }
    assert_eq!(app.inspector.as_ref().unwrap().cursor, picked);
    open(&mut app, &log, B);
    for i in 0..20 {
        log.frame(A, 2, &format!("parked {i}\n"));
        let e = log.frame(B, 2, &format!("b {i}\n"));
        app.apply(&e);
    }
    open(&mut app, &log, A);
    assert!(app.inspector.is_none(), "the conversation is shown first");
    let a = app.key(ctrl('o'));
    serve(&mut app, &log, a);
    let ins = app.inspector.as_ref().unwrap();
    assert_eq!(ins.cursor, picked, "the selection stayed");
    assert!(!ins.follow);
    // Rows above the selection did not change; the new ones are below.
    let at = |rows: &[(Key, usize)]| rows.iter().position(|(k, _)| *k == picked).unwrap();
    assert_eq!(at(&ins.rows()), at(&rows_before));
    assert_eq!(
        &ins.rows()[..at(&rows_before)],
        &rows_before[..at(&rows_before)]
    );
    assert!(app.turns.last().unwrap().reply.contains("parked 19"));

    // End follows again, and then the newest activity is selected.
    let a = app.key(key(KeyCode::End));
    serve(&mut app, &log, a);
    let e = log.frame(A, 2, "newest\n");
    let a = app.apply_event(&e);
    serve(&mut app, &log, a);
    let ins = app.inspector.as_ref().unwrap();
    assert!(ins.follow);
    assert_eq!(ins.cursor, Key::Chunk(e.seq, 0));
}

/// The composer row of a client screen.
fn composer_line(screen: &str) -> String {
    let lines: Vec<&str> = screen.lines().collect();
    let at = lines
        .iter()
        .position(|l| l.starts_with(" prompt ─"))
        .unwrap_or_else(|| panic!("no composer:\n{screen}"));
    lines.get(at + 1).unwrap_or(&"").trim_end().to_string()
}

/// Releases a held `frame` barrier for good when the test ends or fails, so
/// the daemon is never left waiting.
struct Gate<'a>(&'a Path);

impl Drop for Gate<'_> {
    fn drop(&mut self) {
        let _ = std::fs::remove_file(self.0.join("frame.hold"));
        let _ = std::fs::write(self.0.join("frame.release"), b"");
    }
}

#[test]
fn typing_through_a_held_stream_keeps_every_character() {
    const T: Duration = Duration::from_secs(20);
    let fixture = FixtureProvider::start().unwrap();
    let home = Home::with_fixture(&fixture);
    let gate_dir = home.path.join("gate");
    std::fs::create_dir_all(&gate_dir).unwrap();
    let hooks = format!("gate={}", gate_dir.display());
    let _d = home.start_daemon_env(&[("SMIDDY_TEST_HOOKS", hooks.as_str())]);
    let gate = Gate(&gate_dir);
    let reached = gate_dir.join("frame.reached");
    let release = gate_dir.join("frame.release");

    let mut pty = Pty::spawn(home.command(), 24, 100);
    pty.wait_for("connected", T);
    std::fs::write(gate_dir.join("frame.hold"), b"").unwrap();
    pty.type_text("stream #groups=1.1.1.1.1.1.1.1.1.1 #gap=40\r");
    pty.wait_for("stream #groups", T);

    // Step the stream one frame at a time; type while the daemon holds
    // each frame. Bursts that arrived during a hold may share a frame, so
    // the number of holds is not fixed; the first ones are mid-stream.
    let pieces = [
        "héllo ", "wörld ", "漢字 ", "typed ", "while ", "it ", "streams",
    ];
    let mut want = String::new();
    let mut held = 0;
    for p in pieces {
        let deadline = Instant::now() + T;
        let at_hold = loop {
            if reached.exists() {
                break true;
            }
            if home.kinds().iter().any(|k| k == "attempt.settled") {
                break false;
            }
            assert!(
                Instant::now() < deadline,
                "the stream neither held nor ended"
            );
            std::thread::sleep(Duration::from_millis(2));
        };
        if at_hold {
            held += 1;
            // The attempt start is committed before the held frame; the
            // client shows it once that event arrived.
            pty.wait_for_fn(T, |s| {
                s.contains("streaming...") || s.contains("thinking...")
            });
        }
        pty.type_text(p);
        want.push_str(p);
        pty.wait_for_fn(T, |s| composer_line(s) == want.trim_end());
        if at_hold {
            std::fs::remove_file(&reached).unwrap();
            std::fs::write(&release, b"").unwrap();
        }
    }
    assert!(held >= 3, "typed during {held} held frames only");
    drop(gate);
    let screen = pty.wait_for_fn(T, |s| s.contains("g8") && !s.contains("streaming..."));
    assert_eq!(composer_line(&screen), want.trim_end(), "{screen}");
    // The draft is sent whole once the reply is done.
    pty.type_text("\r");
    pty.wait_for("you: héllo wörld 漢字 typed while it streams", T);
    home.wait_for_kind("turn.admitted", 2, T);
    let sent = home
        .events()
        .into_iter()
        .filter(|e| e["kind"] == "turn.admitted")
        .nth(1)
        .unwrap();
    assert_eq!(sent["data"]["text"], want.trim_end());
    pty.wait_for("word12.", T);
    assert!(pty.quit().success());
}
