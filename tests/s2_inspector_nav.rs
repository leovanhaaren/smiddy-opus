//! S2.1: Ctrl+O opens the Inspector at the selection or latest activity; the
//! tree is turn -> step -> attempt -> block -> timed chunk; Right/Enter
//! drills, Left collapses, End follows latest, Esc returns one level; rows
//! never reorder under the cursor and reading history never auto-follows.
//! Rendered with ratatui's `TestBackend` at 80x24 and 120x40.

use crossterm::event::{KeyCode, KeyEvent, KeyModifiers};
use ratatui::backend::TestBackend;
use ratatui::Terminal;
use serde_json::{json, Value};

use smiddy::client::app::{Action, App, Link};
use smiddy::client::inspector::Key;
use smiddy::store::Event;

const S: &str = "s-test";
const T0: i64 = 1_700_000_000_000;

fn ev(
    seq: i64,
    kind: &str,
    turn: i64,
    step: Option<i64>,
    offset: Option<i64>,
    data: Value,
) -> Event {
    Event {
        seq,
        v: 1,
        kind: kind.into(),
        ts: T0 + seq,
        session: S.into(),
        turn: Some(turn),
        step,
        attempt: Some(1),
        offset_ms: offset,
        data,
    }
}

/// A finished turn 1 and a running turn 2 (no terminal yet).
fn history() -> Vec<Event> {
    let mut v = vec![
        ev(1, "turn.admitted", 1, None, None, json!({"text": "first"})),
        ev(
            2,
            "attempt.started",
            1,
            Some(1),
            Some(0),
            json!({"request_digest": "ab"}),
        ),
        ev(
            3,
            "stream.frame",
            1,
            Some(1),
            Some(5),
            json!({"chunks": [
                {"o": 5, "k": "comment", "t": "OPENROUTER PROCESSING"},
                {"o": 6, "k": "reasoning", "t": "Echoing."}
            ]}),
        ),
        ev(
            4,
            "stream.frame",
            1,
            Some(1),
            Some(9),
            json!({"chunks": [
                {"o": 9, "k": "text", "t": "Hello"},
                {"o": 12, "k": "text", "t": " world"},
                {"o": 14, "k": "finish", "t": "stop"},
            ]}),
        ),
        ev(
            5,
            "stream.frame",
            1,
            Some(1),
            Some(15),
            json!({"chunks": [{"o": 15, "k": "done"}]}),
        ),
        ev(
            6,
            "attempt.settled",
            1,
            Some(1),
            Some(16),
            json!({"finish": "stop"}),
        ),
        ev(7, "turn.admitted", 2, None, None, json!({"text": "second"})),
        ev(
            8,
            "attempt.started",
            2,
            Some(1),
            Some(0),
            json!({"request_digest": "cd"}),
        ),
        ev(
            9,
            "stream.frame",
            2,
            Some(1),
            Some(3),
            json!({"chunks": [{"o": 3, "k": "text", "t": "Part one"}]}),
        ),
    ];
    v.sort_by_key(|e| e.seq);
    v
}

fn key(c: KeyCode) -> KeyEvent {
    KeyEvent::new(c, KeyModifiers::NONE)
}

fn ctrl(c: char) -> KeyEvent {
    KeyEvent::new(KeyCode::Char(c), KeyModifiers::CONTROL)
}

fn app_with(events: &[Event]) -> App {
    let mut app = App::new();
    app.link = Link::Connected {
        build: "test".into(),
        pid: 1,
    };
    app.session = Some(S.into());
    for e in events {
        app.apply(e);
    }
    app
}

fn turn_events(events: &[Event], turn: i64) -> Vec<Event> {
    events
        .iter()
        .filter(|e| e.turn == Some(turn))
        .cloned()
        .collect()
}

/// Answer every Fetch the way the daemon and client do: pages of at most
/// three events, followed until one comes back empty.
fn serve(app: &mut App, mut action: Action, events: &[Event]) {
    while let Action::Fetch { turn, after } = action {
        let page: Vec<Event> = turn_events(events, turn)
            .into_iter()
            .filter(|e| e.seq > after)
            .take(3)
            .collect();
        let more = !page.is_empty();
        action = app.trace_page(turn, page, more);
    }
}

fn press(app: &mut App, k: KeyEvent, events: &[Event]) {
    let a = app.key(k);
    serve(app, a, events);
}

fn screen(app: &App, w: u16, h: u16) -> String {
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

fn cursor(app: &App) -> Key {
    app.inspector.as_ref().unwrap().cursor.clone()
}

#[test]
fn ctrl_o_opens_at_latest_activity_and_follows_a_running_turn() {
    let events = history();
    let mut app = app_with(&events);
    let a = app.key(ctrl('o'));
    assert_eq!(
        a,
        Action::Fetch { turn: 2, after: 0 },
        "fetches only the opened turn"
    );
    serve(&mut app, a, &events);
    // Latest activity: the newest chunk of turn 2, its path expanded.
    assert_eq!(cursor(&app), Key::Chunk(9, 0));
    assert!(app.inspector.as_ref().unwrap().follow);

    for (w, h) in [(80, 24), (120, 40)] {
        let s = screen(&app, w, h);
        assert!(s.contains("Inspector"), "{s}");
        assert!(s.contains("turn 2"), "{s}");
        assert!(s.contains("step 1"), "{s}");
        assert!(s.contains("attempt 1"), "{s}");
        assert!(s.contains("text block"), "{s}");
        assert!(s.contains("#9:0"), "{s}");
        assert!(s.contains("\"Part one\""), "{s}");
        assert!(s.contains("[following]"), "{s}");
    }

    // A new chunk arrives: following moves to it.
    let e10 = ev(
        10,
        "stream.frame",
        2,
        Some(1),
        Some(7),
        json!({"chunks": [{"o": 7, "k": "text", "t": " two"}]}),
    );
    app.apply(&e10);
    assert_eq!(cursor(&app), Key::Chunk(10, 0));
}

#[test]
fn drilling_collapsing_and_esc_return_one_level() {
    let events = history();
    let mut app = app_with(&events);
    press(&mut app, ctrl('o'), &events);
    // Up through the tree to turn 1 and drill into it.
    press(&mut app, key(KeyCode::Home), &events);
    assert_eq!(cursor(&app), Key::Turn(1));
    assert!(!app.inspector.as_ref().unwrap().follow);
    press(&mut app, key(KeyCode::Right), &events); // expand turn 1 (fetch)
    assert!(app.inspector.as_ref().unwrap().loaded(1));
    press(&mut app, key(KeyCode::Right), &events); // to first child
    assert_eq!(cursor(&app), Key::Event(1), "turn.admitted leaf first");
    press(&mut app, key(KeyCode::Down), &events);
    assert_eq!(cursor(&app), Key::Step(1, 1));
    press(&mut app, key(KeyCode::Enter), &events); // expand step
    press(&mut app, key(KeyCode::Enter), &events); // to attempt
    assert_eq!(cursor(&app), Key::Attempt(1, 1, 1));
    press(&mut app, key(KeyCode::Right), &events); // expand attempt
    press(&mut app, key(KeyCode::Right), &events); // to attempt.started
    assert_eq!(cursor(&app), Key::Event(2));
    // Blocks in first-seen order: stream control, reasoning, text.
    press(&mut app, key(KeyCode::Down), &events);
    press(&mut app, key(KeyCode::Down), &events);
    press(&mut app, key(KeyCode::Down), &events);
    assert_eq!(cursor(&app), Key::Block(1, 1, 1, "text".into()));
    press(&mut app, key(KeyCode::Right), &events);
    press(&mut app, key(KeyCode::Right), &events);
    assert_eq!(cursor(&app), Key::Chunk(4, 0));
    press(&mut app, key(KeyCode::Down), &events);
    assert_eq!(cursor(&app), Key::Chunk(4, 1));

    let s = screen(&app, 120, 40);
    assert!(s.contains("#4:1  +12 ms  text  \" world\""), "{s}");
    assert!(
        s.contains("s-test · turn 1 · step 1 · attempt 1 · #4:1"),
        "{s}"
    );

    // Enter on a chunk expands it; Enter again shows its event JSON.
    press(&mut app, key(KeyCode::Enter), &events);
    let s = screen(&app, 80, 24);
    assert!(s.contains("expanded"), "{s}");
    assert!(s.contains("+ 12 ms"), "initial time plus offset: {s}");
    press(&mut app, key(KeyCode::Enter), &events);
    let s = screen(&app, 80, 24);
    assert!(s.contains("event JSON"), "{s}");
    assert!(s.contains("\"seq\": 4"), "{s}");

    // Esc returns one level at a time, to the same cursor.
    press(&mut app, key(KeyCode::Esc), &events);
    assert!(screen(&app, 80, 24).contains("expanded"));
    press(&mut app, key(KeyCode::Esc), &events);
    assert_eq!(cursor(&app), Key::Chunk(4, 1));
    assert!(screen(&app, 80, 24).contains("selected"));

    // Left goes to the parent block, Left again collapses it.
    press(&mut app, key(KeyCode::Left), &events);
    assert_eq!(cursor(&app), Key::Block(1, 1, 1, "text".into()));
    press(&mut app, key(KeyCode::Left), &events);
    assert!(!screen(&app, 120, 40).contains("#4:1"));

    // Esc from the tree closes the Inspector back to the conversation.
    press(&mut app, key(KeyCode::Esc), &events);
    assert!(app.inspector.is_none());
    let s = screen(&app, 80, 24);
    assert!(s.contains("you: second"), "{s}");
}

#[test]
fn reading_history_never_moves_or_follows() {
    let events = history();
    let mut app = app_with(&events);
    press(&mut app, ctrl('o'), &events);
    press(&mut app, key(KeyCode::Up), &events);
    let held = cursor(&app);
    assert!(!app.inspector.as_ref().unwrap().follow);
    let rows_before = app.inspector.as_ref().unwrap().rows();
    let at = rows_before.iter().position(|(k, _)| *k == held).unwrap();

    // Live chunks and a new lifecycle event arrive while reading.
    for (seq, t) in [(10, " two"), (11, " three")] {
        app.apply(&ev(
            seq,
            "stream.frame",
            2,
            Some(1),
            Some(seq),
            json!({"chunks": [{"o": seq, "k": "text", "t": t}]}),
        ));
    }
    app.apply(&ev(
        12,
        "attempt.settled",
        2,
        Some(1),
        Some(20),
        json!({"finish": "stop"}),
    ));
    assert_eq!(
        cursor(&app),
        held,
        "the cursor stays where the reader put it"
    );
    // Rows up to and at the cursor keep their place; new rows only follow.
    let rows_after = app.inspector.as_ref().unwrap().rows();
    assert_eq!(rows_before[..=at], rows_after[..=at]);
    assert!(rows_after.len() > rows_before.len());

    // End follows the latest again.
    press(&mut app, key(KeyCode::End), &events);
    assert!(app.inspector.as_ref().unwrap().follow);
    assert_eq!(cursor(&app), Key::Event(12));
}

#[test]
fn ctrl_o_opens_at_the_turn_scrolled_to() {
    let mut events = history();
    // A long reply for turn 1 so turn 1 fills the view when scrolled back.
    let long: String = (0..40).map(|i| format!("line {i}\n")).collect();
    events.insert(
        4,
        ev(
            5,
            "stream.frame",
            1,
            Some(1),
            Some(14),
            json!({"chunks": [{"o": 14, "k": "text", "t": long}]}),
        ),
    );
    events.retain(|e| !(e.seq == 5 && e.data["chunks"][0]["k"] == "done"));
    let mut app = app_with(&events);
    screen(&app, 40, 12);
    app.key(key(KeyCode::PageUp));
    app.key(key(KeyCode::PageUp));
    let s = screen(&app, 40, 12);
    assert!(!s.contains("you: second"), "{s}");
    let a = app.key(ctrl('o'));
    assert_eq!(a, Action::Fetch { turn: 1, after: 0 });
    serve(&mut app, a, &events);
    assert_eq!(
        cursor(&app),
        Key::Turn(1),
        "opens at the selection, not latest"
    );
    assert!(!app.inspector.as_ref().unwrap().follow);
}

#[test]
fn control_bytes_are_escaped_in_every_view() {
    let mut events = history();
    events.push(ev(
        10,
        "stream.frame",
        2,
        Some(1),
        Some(8),
        json!({"chunks": [{"o": 8, "k": "text", "t": "bad\u{1b}[2J\u{7}\u{9b}31m\rend"}]}),
    ));
    let mut app = app_with(&events);
    press(&mut app, ctrl('o'), &events);
    assert_eq!(cursor(&app), Key::Chunk(10, 0));
    let views = [
        screen(&app, 120, 40),
        {
            press(&mut app, key(KeyCode::Enter), &events);
            screen(&app, 120, 40)
        },
        {
            press(&mut app, key(KeyCode::Enter), &events);
            screen(&app, 120, 40)
        },
    ];
    for s in &views {
        for bad in ['\u{1b}', '\u{7}', '\u{9b}', '\r'] {
            assert!(
                !s.contains(bad),
                "raw control {:?} reached the screen:\n{s}",
                bad
            );
        }
    }
    assert!(
        views[0].contains("bad\\u{1b}[2J\\u{7}\\u{9b}31m\\rend"),
        "{}",
        views[0]
    );
    assert!(views[1].contains("bad\\u{1b}[2J"), "{}", views[1]);
    // JSON view escapes as JSON does, then sanitizes what is left.
    assert!(views[2].contains("\\u001b[2J"), "{}", views[2]);
    // The conversation view escapes too.
    press(&mut app, key(KeyCode::Esc), &events);
    press(&mut app, key(KeyCode::Esc), &events);
    press(&mut app, key(KeyCode::Esc), &events);
    let s = screen(&app, 120, 40);
    assert!(!s.contains('\u{1b}'));
    assert!(s.contains("\\u{1b}[2J"), "{s}");
}

#[test]
fn a_failed_trace_fetch_says_so_and_retries_on_the_next_key() {
    let events = history();
    let mut app = app_with(&events);
    let a = app.key(ctrl('o'));
    assert_eq!(a, Action::Fetch { turn: 2, after: 0 });
    app.trace_failed(2);
    let s = screen(&app, 80, 24);
    assert!(s.contains("trace not loaded"), "{s}");
    // Any key asks again; the answer fills the tree.
    let a = app.key(key(KeyCode::Down));
    assert_eq!(a, Action::Fetch { turn: 2, after: 0 });
    serve(&mut app, a, &events);
    let s = screen(&app, 80, 24);
    assert!(!s.contains("trace not loaded"), "{s}");
    assert!(s.contains("attempt 1"), "{s}");
}

#[test]
fn a_very_long_chunk_scrolls_to_its_end_and_tabs_stay_visible() {
    let mut events = history();
    // About 70,000 wrapped rows: past a 16-bit scroll offset.
    let long: String = (0..70_000).map(|i| format!("\trow {i}\n")).collect();
    events.push(ev(
        10,
        "stream.frame",
        2,
        Some(1),
        Some(8),
        json!({"chunks": [{"o": 8, "k": "text", "t": format!("{long}THE END")}]}),
    ));
    let mut app = app_with(&events);
    press(&mut app, ctrl('o'), &events);
    assert_eq!(cursor(&app), Key::Chunk(10, 0));
    let s = screen(&app, 80, 24);
    assert!(s.contains("\\trow 0"), "tabs show escaped: {s}");
    press(&mut app, key(KeyCode::Enter), &events);
    press(&mut app, key(KeyCode::End), &events);
    let s = screen(&app, 80, 24);
    assert!(s.contains("THE END"), "{s}");
    assert!(s.contains("row 69999"), "{s}");
}
