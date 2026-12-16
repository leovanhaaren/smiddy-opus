//! Regressions for S3 review round 2, through the production paths: the
//! real binary in a terminal where the run loop matters (seen after the
//! draw, Ctrl+C dispatch), else `App::key`/`App::paste` with `App::draw`
//! on a `TestBackend` and events applied as the client applies them.

mod common;

use common::*;
use crossterm::event::{KeyCode, KeyEvent, KeyModifiers};
use ratatui::backend::TestBackend;
use ratatui::Terminal;
use serde_json::{json, Value};
use smiddy::client::app::{Action, App, Link};
use smiddy::protocol::{SessionSummary, TurnSummary};
use smiddy::store::Event;
use std::time::{Duration, Instant};

const T: Duration = Duration::from_secs(30);

fn key(c: KeyCode) -> KeyEvent {
    KeyEvent::new(c, KeyModifiers::NONE)
}

fn ctrl(c: char) -> KeyEvent {
    KeyEvent::new(KeyCode::Char(c), KeyModifiers::CONTROL)
}

fn type_str(app: &mut App, s: &str) {
    for c in s.chars() {
        app.key(key(KeyCode::Char(c)));
    }
}

fn draw(app: &App, w: u16, h: u16) -> String {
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

fn status_line(s: &str, h: u16) -> String {
    s.lines().nth(h as usize - 3).unwrap_or("").to_string()
}

fn ev(seq: i64, session: &str, kind: &str, turn: i64, attempt: i64, data: Value) -> Event {
    Event {
        seq,
        v: 1,
        kind: kind.into(),
        ts: 0,
        session: session.into(),
        turn: Some(turn),
        step: None,
        attempt: Some(attempt),
        offset_ms: None,
        data,
    }
}

fn summary(id: &str, order: i64, title: &str, status: &str) -> SessionSummary {
    SessionSummary {
        session: id.into(),
        order,
        title: title.into(),
        last_prompt: title.into(),
        turns: if status == "new" { 0 } else { 1 },
        status: status.into(),
        ..Default::default()
    }
}

fn connected() -> App {
    let mut app = App::new();
    app.link = Link::Connected {
        build: "test".into(),
        pid: 1,
    };
    app
}

/// Apply events as the client does, serving any Inspector fetch with an
/// empty page (the trace is what live events brought).
fn apply(app: &mut App, e: Event) {
    let a = app.apply_event(&e);
    serve(app, a, &[]);
}

/// Answer fetches with `page` once, then empty pages, always with the
/// token the fetch carried.
fn serve(app: &mut App, mut a: Action, page: &[Event]) {
    let mut first = true;
    for _ in 0..100 {
        let Action::Fetch { turn, token, .. } = a else {
            return;
        };
        let events = if first { page.to_vec() } else { vec![] };
        first = false;
        a = app.trace_page(turn, token, events);
    }
    panic!("trace never finished");
}

fn tall(n: usize) -> String {
    (0..n).map(|i| format!("line {i}\n")).collect()
}

// r2 1 (seen, offscreen): a live settlement whose turn never reached the
// screen is not seen, though a later draw shows the conversation.
#[test]
fn a_live_answer_pushed_offscreen_before_any_draw_is_not_seen() {
    let mut app = connected();
    app.switch_to("s-a");
    app.workspace
        .update(1, vec![summary("s-a", 1, "a", "running")]);
    apply(
        &mut app,
        ev(1, "s-a", "turn.admitted", 1, 1, json!({"text": "q1"})),
    );
    apply(&mut app, ev(2, "s-a", "attempt.started", 1, 1, json!({})));
    apply(
        &mut app,
        ev(
            3,
            "s-a",
            "stream.frame",
            1,
            1,
            json!({"chunks": [{"k": "text", "t": "answer one"}]}),
        ),
    );
    app.key(ctrl('p'));
    apply(&mut app, ev(4, "s-a", "attempt.settled", 1, 1, json!({})));
    apply(
        &mut app,
        ev(5, "s-a", "turn.admitted", 2, 1, json!({"text": "q2"})),
    );
    apply(&mut app, ev(6, "s-a", "attempt.started", 2, 1, json!({})));
    apply(
        &mut app,
        ev(
            7,
            "s-a",
            "stream.frame",
            2,
            1,
            json!({"chunks": [{"k": "text", "t": tall(80)}]}),
        ),
    );
    let mut s = summary("s-a", 1, "a", "running");
    s.answer_seq = 4;
    s.answer_turn = 1;
    s.turns = 2;
    app.workspace.update(8, vec![s]);
    draw(&app, 100, 20);
    assert_eq!(app.seen_due(), None, "Workspace frame");
    app.key(ctrl('p'));
    let screen = draw(&app, 100, 20);
    assert!(!screen.contains("answer one"), "{screen}");
    assert_eq!(app.seen_due(), None, "turn 1 was never on screen");
}

// r2 1 (seen, on screen) + QA 1: the frame that shows the answer is the
// one that records it, with no further message.
#[test]
fn an_answer_drawn_after_returning_from_the_workspace_is_seen_by_that_frame() {
    let mut app = connected();
    app.switch_to("s-a");
    app.workspace
        .update(1, vec![summary("s-a", 1, "a", "running")]);
    apply(
        &mut app,
        ev(1, "s-a", "turn.admitted", 1, 1, json!({"text": "q"})),
    );
    apply(&mut app, ev(2, "s-a", "attempt.started", 1, 1, json!({})));
    app.key(ctrl('p'));
    draw(&app, 100, 20);
    apply(
        &mut app,
        ev(
            3,
            "s-a",
            "stream.frame",
            1,
            1,
            json!({"chunks": [{"k": "text", "t": "the answer"}]}),
        ),
    );
    apply(&mut app, ev(4, "s-a", "attempt.settled", 1, 1, json!({})));
    draw(&app, 100, 20);
    assert_eq!(app.seen_due(), None, "still behind the Workspace");
    // Back: the very next frame shows it and is the one that counts.
    app.key(ctrl('p'));
    let screen = draw(&app, 100, 20);
    assert!(screen.contains("the answer"), "{screen}");
    assert_eq!(app.seen_due(), Some(("s-a".into(), 4)));
    assert_eq!(app.seen_due(), None, "asked once");
}

// QA 1 through the real binary: return to a conversation whose answer
// finished behind the Workspace; with no further key, it is recorded seen.
#[test]
fn the_real_client_marks_an_answer_seen_when_it_is_drawn_without_another_key() {
    let fixture = FixtureProvider::start().unwrap();
    let home = Home::with_fixture(&fixture);
    let _d = home.start_daemon();
    let mut pty = Pty::spawn(home.command(), 30, 120);
    pty.wait_for("connected", T);
    pty.type_text("hello there #words=30 #delay=40\r");
    pty.wait_for("streaming", T);
    pty.type_text("\x10");
    pty.wait_for("Workspace", T);
    pty.wait_for_fn(T, |s| s.contains("unread"));
    let seen = || {
        home.events()
            .iter()
            .filter(|e| e["kind"] == "session.seen")
            .count()
    };
    let before = seen();
    pty.type_text("\x10");
    let deadline = Instant::now() + T;
    while seen() == before {
        assert!(
            Instant::now() < deadline,
            "never recorded seen:\n{}",
            pty.contents()
        );
        std::thread::sleep(Duration::from_millis(20));
    }
}

// r2 2: Ctrl+C names the attempt the last frame showed; one that started
// since is refused until it was on screen.
#[test]
fn ctrl_c_never_targets_an_attempt_no_frame_showed() {
    let mut app = connected();
    app.switch_to("s-a");
    apply(
        &mut app,
        ev(1, "s-a", "turn.admitted", 1, 1, json!({"text": "q"})),
    );
    apply(&mut app, ev(2, "s-a", "attempt.started", 1, 1, json!({})));
    draw(&app, 100, 20);
    assert_eq!(app.cancel_target(), Some(("s-a".into(), Some(1), Some(1))));
    // In one batch: attempt 1 fails, attempt 2 starts, Ctrl+C.
    apply(
        &mut app,
        ev(3, "s-a", "attempt.failed", 1, 1, json!({"error": "x"})),
    );
    apply(
        &mut app,
        ev(4, "s-a", "attempt.retry_admitted", 1, 2, json!({})),
    );
    apply(&mut app, ev(5, "s-a", "attempt.started", 1, 2, json!({})));
    assert_eq!(app.key(ctrl('c')), Action::None, "attempt 2 never drawn");
    let line = status_line(&draw(&app, 100, 20), 20);
    assert!(line.contains("Ctrl+C again cancels"), "{line}");
    assert_eq!(app.key(ctrl('c')), Action::Cancel);
    assert_eq!(app.cancel_target(), Some(("s-a".into(), Some(1), Some(2))));
}

// r2 3: every parking path forgets outstanding requests; a parked
// Inspector asks again when shown and loads.
#[test]
fn an_inspector_parked_with_a_fetch_out_asks_again_when_shown() {
    let mut app = connected();
    app.switch_to("s-a");
    let events = vec![
        ev(1, "s-a", "turn.admitted", 1, 1, json!({"text": "q"})),
        ev(2, "s-a", "attempt.started", 1, 1, json!({})),
        ev(
            3,
            "s-a",
            "stream.frame",
            1,
            1,
            json!({"chunks": [{"o": 0, "k": "text", "t": "hello"}]}),
        ),
        ev(4, "s-a", "attempt.settled", 1, 1, json!({})),
    ];
    for e in &events {
        app.apply(e);
    }
    app.workspace
        .update(5, vec![summary("s-a", 1, "a", "done")]);
    draw(&app, 100, 20);
    let first = app.key(ctrl('o'));
    let Action::Fetch { token: old, .. } = first else {
        panic!("{first:?}")
    };
    // Same-session Workspace Enter before the answer comes.
    app.key(ctrl('p'));
    app.key(key(KeyCode::Enter));
    app.key(key(KeyCode::Enter));
    assert!(app.inspector.is_none());
    // The old answer arrives and goes nowhere.
    let _ = app.trace_page(1, old, events.clone());
    let again = app.key(ctrl('o'));
    let Action::Fetch { turn, token, .. } = again else {
        panic!("shown again with nothing outstanding: {again:?}")
    };
    assert_ne!(token, old, "a fresh request");
    let next = app.trace_page(turn, token, events.clone());
    serve(&mut app, next, &[]);
    let screen = draw(&app, 100, 20);
    assert!(!screen.contains("loading"), "{screen}");
}

// r2 4: Ctrl+O in the conversation and on history load waits for the
// turns the Workspace advertised.
#[test]
fn every_ctrl_o_waits_for_the_advertised_turns() {
    let mut app = connected();
    app.switch_to("s-a");
    app.apply_snapshot(3, vec![]);
    // The Workspace knows of turn 1 before the conversation watch does.
    let mut s = summary("s-a", 1, "a", "running");
    s.turns = 1;
    app.workspace.update(5, vec![s]);
    assert_eq!(app.key(ctrl('o')), Action::None);
    assert!(app.inspector.is_none());
    let note = app.notice.clone().map(|n| n.0).unwrap_or_default();
    assert!(!note.contains("Nothing to inspect"), "{note}");
    let a = app.apply_event(&ev(4, "s-a", "turn.admitted", 1, 1, json!({"text": "q"})));
    serve(&mut app, a, &[]);
    assert!(app.inspector.is_some(), "opened when the turn arrived");

    // history_loaded with an older snapshot than advertised waits too.
    let mut app = connected();
    app.workspace.update(9, {
        let mut s = summary("s-a", 1, "a", "running");
        s.turns = 2;
        vec![s]
    });
    app.switch_to_inspect("s-a");
    app.inspect_after_switch();
    app.apply_snapshot(
        4,
        vec![TurnSummary {
            turn: 1,
            prompt: "q".into(),
            attempt: 1,
            status: "done".into(),
            reply: "r".into(),
            ..Default::default()
        }],
    );
    assert_eq!(app.history_loaded(), Action::None);
    assert!(app.inspector.is_none(), "turn 2 is not here yet");
    let a = app.apply_event(&ev(10, "s-a", "turn.admitted", 2, 1, json!({"text": "q2"})));
    serve(&mut app, a, &[]);
    assert!(app.inspector.is_some());
}

// r2 5: the draining daemon's instruction follows what Ctrl+C does.
#[test]
fn the_drain_instruction_says_what_ctrl_c_does_here() {
    let mut app = connected();
    app.switch_to("s-a");
    apply(
        &mut app,
        ev(1, "s-a", "turn.admitted", 1, 1, json!({"text": "q"})),
    );
    apply(&mut app, ev(2, "s-a", "attempt.started", 1, 1, json!({})));
    app.link = Link::Stopping { running: 1 };
    type_str(&mut app, "draft");
    for (w, h) in [(80, 24), (120, 24)] {
        let line = status_line(&draw(&app, w, h), h);
        assert!(line.contains("Ctrl+C shelves your draft"), "{line}");
        assert!(!line.contains("Ctrl+C to cancel"), "{line}");
    }
    app.key(ctrl('u'));
    let line = status_line(&draw(&app, 80, 24), 24);
    assert!(line.contains("Ctrl+C to cancel"), "{line}");
    // Nothing runs in the shown session.
    let mut app = connected();
    app.switch_to("s-b");
    app.link = Link::Stopping { running: 1 };
    let line = status_line(&draw(&app, 80, 24), 24);
    assert!(
        line.contains("open its session (Ctrl+P) to cancel"),
        "{line}"
    );
    app.key(ctrl('p'));
    let s = draw(&app, 120, 24);
    let foot = s.lines().last().unwrap();
    assert!(
        foot.contains("open a session (Enter) and Ctrl+C to cancel"),
        "{foot}"
    );
}

// r2 8: a match that appears after none is selected, and the detail shows
// what Enter opens.
#[test]
fn a_new_match_after_none_is_selected_and_shown() {
    let mut app = connected();
    app.resize(80, 24);
    app.switch_to("s-x");
    app.workspace.update(
        1,
        vec![
            summary("s-a", 1, "alpha", "running"),
            summary("s-x", 2, "x", "done"),
        ],
    );
    app.workspace.loaded = true;
    app.key(ctrl('p'));
    app.key(key(KeyCode::Char('/')));
    type_str(&mut app, "running");
    app.key(key(KeyCode::Enter));
    app.key(key(KeyCode::Down));
    app.key(key(KeyCode::Enter));
    assert_eq!(app.workspace.selected.as_deref(), Some("s-a"));
    // It finishes: nothing matches.
    app.workspace
        .update(2, vec![summary("s-a", 1, "alpha", "done")]);
    assert_eq!(app.workspace.selected, None);
    assert!(draw(&app, 80, 24).contains("No session selected."));
    // Another starts: selected, and the detail shows it.
    app.workspace
        .update(3, vec![summary("s-x", 2, "x task", "running")]);
    assert_eq!(app.workspace.selected.as_deref(), Some("s-x"));
    let s = draw(&app, 80, 24);
    assert!(s.contains("title: x task"), "{s}");
    // Enter opens what the detail shows (the current session: the
    // conversation, no switch).
    app.key(key(KeyCode::Enter));
    assert!(!app.workspace_open);
    assert_eq!(app.session.as_deref(), Some("s-x"));
}

// r2 9: the selected row stays put at the list's end and when filtered
// membership changes above it.
#[test]
fn the_selected_row_stays_put_at_the_end_and_under_a_filter() {
    let mut app = connected();
    app.switch_to("s-z");
    app.workspace
        .update(1, vec![summary("s-d", 4, "delta", "done")]);
    let mut d = summary("s-d", 4, "delta", "done");
    d.answer_seq = 9;
    app.workspace
        .update(2, vec![d, summary("s-b", 2, "beta", "done")]);
    app.workspace.loaded = true;
    app.key(ctrl('p'));
    app.key(key(KeyCode::Char('/')));
    type_str(&mut app, "unread");
    app.key(key(KeyCode::Enter));
    let row = |s: &str| s.lines().position(|l| l.contains("delta")).unwrap();
    let before = row(&draw(&app, 120, 40));
    let mut b = summary("s-b", 2, "beta", "done");
    b.answer_seq = 8;
    app.workspace.update(3, vec![b]);
    let s = draw(&app, 120, 40);
    assert_eq!(row(&s), before, "delta kept its row:\n{s}");
    // Beta came in above it: one Up reaches it.
    app.key(key(KeyCode::Up));
    let s = draw(&app, 120, 40);
    assert_eq!(app.workspace.selected.as_deref(), Some("s-b"));
    assert!(s.contains("beta"), "{s}");

    // A long list scrolled to its end: the last row (below the
    // selection) goes away; the selected row keeps its place.
    let mut app = connected();
    app.switch_to("s-000");
    let list: Vec<SessionSummary> = (0..60)
        .map(|i| summary(&format!("s-{i:03}"), i, &format!("task {i:03}"), "running"))
        .collect();
    app.workspace.update(1, list);
    app.workspace.loaded = true;
    app.key(ctrl('p'));
    draw(&app, 80, 24);
    app.key(key(KeyCode::End));
    app.key(key(KeyCode::Up));
    app.key(key(KeyCode::Up));
    let sel = app.workspace.selected.clone().unwrap();
    let title = format!("task {} ", &sel[2..]);
    let row = |s: &str| s.lines().position(|l| l.contains(&title)).unwrap();
    let before = row(&draw(&app, 80, 24));
    app.key(key(KeyCode::Char('/')));
    type_str(&mut app, "running");
    app.key(key(KeyCode::Enter));
    let s = draw(&app, 80, 24);
    assert_eq!(row(&s), before, "{s}");
    app.workspace
        .update(2, vec![summary("s-059", 59, "task 059", "done")]);
    let s = draw(&app, 80, 24);
    assert!(!s.contains("task 059"), "{s}");
    assert_eq!(row(&s), before, "selected row kept its place:\n{s}");
}

// r2 10 + QA 2: a prompt returned while the Workspace is open is a draft
// there at once, found by any part of its text.
#[test]
fn a_returned_prompt_is_a_draft_in_the_open_workspace_and_found_by_any_line() {
    let mut app = connected();
    app.switch_to("s-a");
    app.workspace.update(1, vec![summary("s-a", 1, "", "new")]);
    app.workspace.loaded = true;
    app.key(ctrl('p'));
    app.give_back_to("s-a", "Fix\nregression in parser".into());
    let s = draw(&app, 120, 40);
    assert!(s.contains("(draft) Fix"), "{s}");
    app.key(key(KeyCode::Char('/')));
    type_str(&mut app, "regression");
    let s = draw(&app, 120, 40);
    assert!(s.contains("(draft) Fix"), "a second-line match:\n{s}");
}

// QA 3: the notice answering a key is read before other sessions'
// attention at 80 columns.
#[test]
fn a_busy_refusal_is_read_before_attention_counts_at_80_columns() {
    let mut app = connected();
    app.switch_to("s-a");
    apply(
        &mut app,
        ev(1, "s-a", "turn.admitted", 1, 1, json!({"text": "q"})),
    );
    apply(&mut app, ev(2, "s-a", "attempt.started", 1, 1, json!({})));
    let mut c = summary("s-c", 2, "c", "failed");
    c.needs_you = Some("x".into());
    app.workspace
        .update(5, vec![summary("s-a", 1, "a", "running"), c]);
    type_str(&mut app, "draft");
    app.key(key(KeyCode::Enter));
    let line = status_line(&draw(&app, 80, 24), 24);
    assert!(line.contains("still running"), "{line}");
    app.key(ctrl('c'));
    let line = status_line(&draw(&app, 80, 24), 24);
    assert!(line.contains("Draft shelved"), "{line}");
}

// QA 4: the Workspace key is shown at 80 columns on a fresh conversation.
#[test]
fn ctrl_p_is_advertised_at_80_columns() {
    let mut app = connected();
    app.link = Link::Connected {
        build: "0.1.0+0123456789ab".into(),
        pid: 12345,
    };
    app.switch_to("s-a");
    let line = status_line(&draw(&app, 80, 24), 24);
    assert!(line.contains("Ctrl+P sessions"), "{line}");
}

// T2 through the real binary: two sessions running, Ctrl+C in the focused
// one cancels it alone.
#[test]
fn ctrl_c_in_the_real_client_cancels_only_the_focused_session() {
    let fixture = FixtureProvider::start().unwrap();
    let home = Home::with_fixture(&fixture);
    let _d = home.start_daemon();
    let mut pty = Pty::spawn(home.command(), 30, 120);
    pty.wait_for("connected", T);
    pty.type_text("first hold #hang\r");
    pty.wait_for("streaming", T);
    pty.type_text("\x0e");
    pty.wait_for_fn(T, |s| s.contains("Type a prompt"));
    pty.type_text("second hold #hang\r");
    let frames = |turn_session: &dyn Fn(&Value) -> bool| {
        home.events()
            .iter()
            .filter(|e| e["kind"] == "stream.frame" && turn_session(e))
            .count()
    };
    let deadline = Instant::now() + T;
    let sessions = || -> Vec<String> {
        let mut v: Vec<String> = home
            .events()
            .iter()
            .filter(|e| e["kind"] == "turn.admitted")
            .map(|e| e["session"].as_str().unwrap().to_string())
            .collect();
        v.dedup();
        v
    };
    while sessions().len() < 2 || frames(&|e| e["session"] == sessions()[1]) == 0 {
        assert!(Instant::now() < deadline, "{}", pty.contents());
        std::thread::sleep(Duration::from_millis(20));
    }
    let (a, b) = (sessions()[0].clone(), sessions()[1].clone());
    // Shown and drawn, then Ctrl+C.
    pty.wait_for("Ctrl+C cancel", T);
    pty.type_text("\x03");
    let deadline = Instant::now() + T;
    let ended = |s: &str| {
        home.events()
            .iter()
            .any(|e| e["kind"] == "attempt.cancelled" && e["session"] == s)
    };
    while !ended(&b) {
        assert!(Instant::now() < deadline, "{}", pty.contents());
        std::thread::sleep(Duration::from_millis(20));
    }
    assert!(!ended(&a), "the other session still runs");
    let mut c = Client::connect(&home);
    let r = c.call(json!({"type": "cancel", "session": a}));
    assert_eq!(r["type"], "cancelled", "{r}");
}

// r2 7: a marker asked for on a connection that went before its answer
// came is asked again on the next connection.
#[test]
fn a_seen_marker_lost_with_its_connection_is_asked_again() {
    let mut app = connected();
    app.switch_to("s-a");
    app.workspace
        .update(1, vec![summary("s-a", 1, "a", "running")]);
    apply(
        &mut app,
        ev(1, "s-a", "turn.admitted", 1, 1, json!({"text": "q"})),
    );
    apply(&mut app, ev(2, "s-a", "attempt.started", 1, 1, json!({})));
    apply(&mut app, ev(3, "s-a", "attempt.settled", 1, 1, json!({})));
    draw(&app, 100, 20);
    assert_eq!(app.seen_due(), Some(("s-a".into(), 3)));
    // The connection goes; neither an answer nor a failure arrives.
    draw(&app, 100, 20);
    assert_eq!(app.seen_due(), None);
    app.seen_retry();
    draw(&app, 100, 20);
    assert_eq!(app.seen_due(), Some(("s-a".into(), 3)));
}
