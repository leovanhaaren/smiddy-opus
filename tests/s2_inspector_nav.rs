//! S2.1 and S2.3: Ctrl+O opens the Inspector at the selection or latest
//! activity; the tree is turn -> step -> attempt -> block -> timed chunk;
//! Right/Enter drills, Left collapses, End follows latest, Esc returns one
//! level; rows never move under the cursor and reading history never
//! auto-follows; escaped event JSON on demand. Rendered with ratatui's
//! `TestBackend` at 80x24 and 120x40, with trace pages served by hand so
//! their interleaving with keys and live events is controlled.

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
    ev_a(seq, kind, turn, step, 1, offset, data)
}

fn ev_a(
    seq: i64,
    kind: &str,
    turn: i64,
    step: Option<i64>,
    attempt: i64,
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
        attempt: Some(attempt),
        offset_ms: offset,
        data,
    }
}

fn text(seq: i64, turn: i64, o: i64, t: &str) -> Event {
    ev(
        seq,
        "stream.frame",
        turn,
        Some(1),
        Some(o),
        json!({"chunks": [{"o": o, "k": "text", "t": t}]}),
    )
}

/// A finished turn 1 and a running turn 2 (no terminal yet).
fn history() -> Vec<Event> {
    vec![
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
        text(9, 2, 3, "Part one"),
    ]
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

/// One trace page as the daemon answers it: up to `n` events of the turn
/// after `after`.
fn page(events: &[Event], turn: i64, after: i64, n: usize) -> Vec<Event> {
    events
        .iter()
        .filter(|e| e.turn == Some(turn) && e.seq > after)
        .take(n)
        .cloned()
        .collect()
}

/// Answer every Fetch until the trace is loaded, three events a page.
fn serve(app: &mut App, mut action: Action, events: &[Event]) {
    while let Action::Fetch { turn, after, token } = action {
        action = app.trace_page(turn, token, page(events, turn, after, 3));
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

fn following(app: &App) -> bool {
    app.inspector.as_ref().unwrap().follow
}

/// The screen row the selected tree row is drawn on.
fn cursor_row(app: &App, w: u16, h: u16) -> usize {
    let s = screen(app, w, h);
    let label = match cursor(app) {
        Key::Chunk(q, o) => format!("#{q}:{o} "),
        Key::Event(q) => format!("#{q} "),
        other => panic!("not a leaf: {other:?}"),
    };
    s.lines()
        .position(|l| l.contains(&label))
        .unwrap_or_else(|| panic!("{label} not shown:\n{s}"))
}

/// Walk the tree with Down until `want` is selected.
fn down_to(app: &mut App, want: &Key, events: &[Event]) {
    for _ in 0..40 {
        if &cursor(app) == want {
            return;
        }
        press(app, key(KeyCode::Down), events);
    }
    panic!("never reached {want:?}; at {:?}", cursor(app));
}

#[test]
fn ctrl_o_opens_at_latest_activity_and_follows_a_running_turn() {
    let events = history();
    let mut app = app_with(&events);
    let a = app.key(ctrl('o'));
    assert!(
        matches!(
            a,
            Action::Fetch {
                turn: 2,
                after: 0,
                ..
            }
        ),
        "fetches only the opened turn: {a:?}"
    );
    serve(&mut app, a, &events);
    assert_eq!(cursor(&app), Key::Chunk(9, 0));
    assert!(following(&app));

    for (w, h) in [(80, 24), (120, 40)] {
        let s = screen(&app, w, h);
        for want in [
            "Inspector",
            "turn 2",
            "step 1",
            "attempt 1",
            "text  1 chunks",
            "#9:0",
            "\"Part one\"",
            "[following]",
        ] {
            assert!(s.contains(want), "{want} at {w}x{h}:\n{s}");
        }
    }

    // A new chunk arrives: following moves to it.
    app.apply(&text(10, 2, 7, " two"));
    assert_eq!(cursor(&app), Key::Chunk(10, 0));
}

#[test]
fn drilling_collapsing_and_esc_return_one_level() {
    let events = history();
    let mut app = app_with(&events);
    press(&mut app, ctrl('o'), &events);
    press(&mut app, key(KeyCode::Home), &events);
    assert_eq!(cursor(&app), Key::Turn(1));
    assert!(!following(&app));
    press(&mut app, key(KeyCode::Right), &events); // expand turn 1 (fetch)
    assert!(app.inspector.as_ref().unwrap().loaded(1));
    press(&mut app, key(KeyCode::Right), &events);
    assert_eq!(cursor(&app), Key::Event(1), "turn.admitted first");
    press(&mut app, key(KeyCode::Down), &events);
    assert_eq!(cursor(&app), Key::Step(1, 1));
    press(&mut app, key(KeyCode::Enter), &events);
    press(&mut app, key(KeyCode::Enter), &events);
    assert_eq!(cursor(&app), Key::Attempt(1, 1, 1));
    press(&mut app, key(KeyCode::Right), &events);
    press(&mut app, key(KeyCode::Right), &events);
    assert_eq!(cursor(&app), Key::Event(2), "attempt.started first");
    // Runs in stream order: stream control, reasoning, text, stream control.
    let text_block = Key::Block(1, 1, 1, 4, 0);
    down_to(&mut app, &text_block, &events);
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

    // Enter expands the chunk; Enter again shows its event JSON.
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
    assert_eq!(cursor(&app), text_block);
    press(&mut app, key(KeyCode::Left), &events);
    assert!(!screen(&app, 120, 40).contains("#4:1"));

    // Esc from the tree closes the Inspector back to the conversation.
    press(&mut app, key(KeyCode::Esc), &events);
    assert!(app.inspector.is_none());
    assert!(screen(&app, 80, 24).contains("you: second"));
}

#[test]
fn navigating_before_the_trace_loads_wins_over_landing() {
    let events = history();
    let mut app = app_with(&events);
    let Action::Fetch { turn, after, token } = app.key(ctrl('o')) else {
        panic!("no fetch")
    };
    // The reader moves before the first page arrives.
    app.key(key(KeyCode::Home));
    let next = app.trace_page(turn, token, page(&events, turn, after, 2));
    serve(&mut app, next, &events);
    assert_eq!(cursor(&app), Key::Turn(1), "the page did not pull it back");
    assert!(!following(&app));
}

#[test]
fn rows_never_move_under_the_reader() {
    // Turn 1 streaming: a comment, then text; the reader sits on the text
    // while later control chunks, more text and a retry arrive.
    let mut events = vec![
        ev(1, "turn.admitted", 1, None, None, json!({"text": "x"})),
        ev(2, "attempt.started", 1, Some(1), Some(0), json!({})),
        ev(
            3,
            "stream.frame",
            1,
            Some(1),
            Some(1),
            json!({"chunks": [{"o": 1, "k": "comment", "t": "keep-alive"}]}),
        ),
        text(4, 1, 2, "a"),
        text(5, 1, 3, "b"),
    ];
    let mut app = app_with(&events);
    press(&mut app, ctrl('o'), &events);
    // Open the earlier comment block too, then read the first text chunk.
    press(&mut app, key(KeyCode::Home), &events);
    down_to(&mut app, &Key::Block(1, 1, 1, 3, 0), &events);
    press(&mut app, key(KeyCode::Right), &events);
    down_to(&mut app, &Key::Chunk(4, 0), &events);
    let held = cursor(&app);
    let row = cursor_row(&app, 120, 40);
    let rows_before = app.inspector.as_ref().unwrap().rows();
    let at = rows_before.iter().position(|(k, _)| *k == held).unwrap();

    let later = vec![
        ev(
            6,
            "stream.frame",
            1,
            Some(1),
            Some(4),
            json!({"chunks": [
                {"o": 4, "k": "comment", "t": "keep-alive"},
                {"o": 4, "k": "text", "t": "c"},
                {"o": 5, "k": "finish", "t": "stop"},
            ]}),
        ),
        ev(7, "attempt.interrupted", 1, Some(1), None, json!({})),
        ev_a(8, "attempt.retry_admitted", 1, None, 2, None, json!({})),
        ev_a(9, "attempt.started", 1, Some(1), 2, Some(0), json!({})),
        ev_a(
            10,
            "stream.frame",
            1,
            Some(1),
            2,
            Some(1),
            json!({"chunks": [{"o": 1, "k": "text", "t": "again"}]}),
        ),
    ];
    for e in &later {
        app.apply(e);
        events.push(e.clone());
        assert_eq!(cursor(&app), held, "cursor kept");
        assert_eq!(cursor_row(&app, 120, 40), row, "row kept after #{}", e.seq);
    }
    let rows_after = app.inspector.as_ref().unwrap().rows();
    assert_eq!(rows_before[..=at], rows_after[..=at]);
    assert!(!following(&app));

    // A retry attempt lists its start before its blocks.
    press(&mut app, key(KeyCode::End), &events);
    let rows = app.inspector.as_ref().unwrap().rows();
    let start = rows.iter().position(|(k, _)| *k == Key::Event(9)).unwrap();
    let block = rows
        .iter()
        .position(|(k, _)| *k == Key::Block(1, 1, 2, 10, 0))
        .unwrap();
    assert!(start < block, "attempt.started before its blocks");
}

#[test]
fn a_trace_page_lost_with_live_events_in_between_is_fetched_again_from_the_gap() {
    let mut events = history();
    events.extend([text(10, 2, 5, " more"), text(11, 2, 6, " text")]);
    let mut app = app_with(&events[..9]);
    let Action::Fetch { turn, after, token } = app.key(ctrl('o')) else {
        panic!("no fetch")
    };
    // The first page arrives (#7, #8), then live #10 and #11, then the next
    // page request fails.
    let Action::Fetch {
        after: after2,
        token: token2,
        ..
    } = app.trace_page(turn, token, page(&events, turn, after, 2))
    else {
        panic!("no continuation")
    };
    assert_eq!(after2, 8);
    app.apply(&events[9]);
    app.apply(&events[10]);
    app.trace_failed(turn, token2);
    assert!(screen(&app, 80, 24).contains("trace not loaded"));
    // Any key retries, from after #8, not after the live events.
    let a = app.key(key(KeyCode::Down));
    let Action::Fetch { after, .. } = a else {
        panic!("no retry")
    };
    assert_eq!(
        after, 8,
        "retry resumes after the last page, not live events"
    );
    serve(&mut app, a, &events);
    let chunks = app.inspector.as_ref().unwrap().chunks(2);
    let seqs: Vec<i64> = chunks.iter().map(|c| c.anchor.seq).collect();
    assert_eq!(seqs, vec![9, 10, 11], "nothing skipped");
}

#[test]
fn stale_answers_from_an_earlier_inspector_are_ignored() {
    let events = history();
    let mut app = app_with(&events);
    let Action::Fetch { turn, token, .. } = app.key(ctrl('o')) else {
        panic!("no fetch")
    };
    // Close and reopen before the answer arrives.
    app.key(key(KeyCode::Esc));
    let reopened = app.key(ctrl('o'));
    // The old answer, empty (end of trace), arrives first.
    assert_eq!(app.trace_page(turn, token, vec![]), Action::None);
    assert!(
        !app.inspector.as_ref().unwrap().loaded(2),
        "not marked loaded"
    );
    app.trace_failed(turn, token);
    assert!(!screen(&app, 80, 24).contains("trace not loaded"));
    serve(&mut app, reopened, &events);
    assert_eq!(cursor(&app), Key::Chunk(9, 0));
}

#[test]
fn reading_history_never_moves_or_follows() {
    let events = history();
    let mut app = app_with(&events);
    press(&mut app, ctrl('o'), &events);
    press(&mut app, key(KeyCode::Up), &events);
    let held = cursor(&app);
    assert!(!following(&app));
    for (seq, t) in [(10, " two"), (11, " three")] {
        app.apply(&text(seq, 2, seq, t));
    }
    app.apply(&ev(
        12,
        "attempt.settled",
        2,
        Some(1),
        Some(20),
        json!({"finish": "stop"}),
    ));
    assert_eq!(cursor(&app), held);

    // End follows the latest again.
    press(&mut app, key(KeyCode::End), &events);
    assert!(following(&app));
    assert_eq!(cursor(&app), Key::Event(12));
}

#[test]
fn end_follows_a_turn_started_by_another_client() {
    let events = history();
    let mut app = app_with(&events);
    press(&mut app, ctrl('o'), &events);
    press(&mut app, key(KeyCode::Up), &events);
    press(&mut app, key(KeyCode::End), &events);
    assert!(following(&app));
    let more = [
        ev(
            10,
            "attempt.settled",
            2,
            Some(1),
            Some(9),
            json!({"finish": "stop"}),
        ),
        ev(11, "turn.admitted", 3, None, None, json!({"text": "third"})),
        ev(12, "attempt.started", 3, Some(1), Some(0), json!({})),
    ];
    let mut all = events.clone();
    all.extend(more.iter().cloned());
    for e in &more {
        let a = app.apply_event(e);
        serve(&mut app, a, &all);
    }
    assert_eq!(cursor(&app), Key::Event(12), "moved on to turn 3");
    app.apply(&text(13, 3, 1, "new"));
    assert_eq!(cursor(&app), Key::Chunk(13, 0));
    assert!(following(&app));
}

#[test]
fn ctrl_o_opens_at_the_turn_scrolled_to_in_the_same_batch() {
    let mut events = history();
    let long: String = (0..40).map(|i| format!("line {i}\n")).collect();
    events[4] = text(5, 1, 14, &long);
    let mut app = app_with(&events);
    screen(&app, 40, 12);
    // PageUp twice and Ctrl+O, with no draw in between.
    app.key(key(KeyCode::PageUp));
    app.key(key(KeyCode::PageUp));
    let a = app.key(ctrl('o'));
    assert!(matches!(a, Action::Fetch { turn: 1, .. }), "{a:?}");
    serve(&mut app, a, &events);
    assert_eq!(cursor(&app), Key::Turn(1), "opens at the selection");
    assert!(!following(&app));
}

#[test]
fn j_reads_one_event_and_esc_returns_to_it() {
    let events = history();
    let mut app = app_with(&events);
    press(&mut app, ctrl('o'), &events);
    assert!(following(&app));
    press(
        &mut app,
        KeyEvent::new(KeyCode::Char('j'), KeyModifiers::NONE),
        &events,
    );
    assert!(!following(&app), "reading JSON stops following");
    app.apply(&text(10, 2, 7, " two"));
    let s = screen(&app, 80, 24);
    assert!(s.contains("\"seq\": 9"), "{s}");
    press(&mut app, key(KeyCode::Esc), &events);
    assert_eq!(cursor(&app), Key::Chunk(9, 0));
}

#[test]
fn ctrl_c_in_the_inspector_cancels_and_paste_never_edits_the_hidden_draft() {
    let events = history();
    let mut app = app_with(&events);
    app.composer.set("draft".into());
    press(&mut app, ctrl('o'), &events);
    // The Inspector frame shows the running reply Ctrl+C cancels.
    screen(&app, 100, 20);
    assert_eq!(app.key(ctrl('c')), Action::Cancel);
    app.paste("pasted");
    assert_eq!(app.composer.text, "draft");
    // A quit warning is dismissed by another key without editing either.
    app.confirming_quit = true;
    app.key(KeyEvent::new(KeyCode::Char('x'), KeyModifiers::NONE));
    assert_eq!(app.composer.text, "draft");
    assert!(app.inspector.is_some());
}

#[test]
fn a_very_long_chunk_scrolls_to_its_end_and_back() {
    let mut events = history();
    // About 70,000 wrapped rows: past a 16-bit scroll offset.
    let long: String = (0..70_000).map(|i| format!("\trow {i}\n")).collect();
    events.push(ev(
        10,
        "stream.frame",
        2,
        Some(1),
        Some(8),
        json!({"chunks": [{"o": 8, "k": "reasoning", "t": format!("{long}THE END")}]}),
    ));
    let mut app = app_with(&events);
    press(&mut app, ctrl('o'), &events);
    assert_eq!(cursor(&app), Key::Chunk(10, 0));
    assert!(screen(&app, 80, 24).contains("\\trow 0"), "tabs escaped");
    press(&mut app, key(KeyCode::Enter), &events);
    press(&mut app, key(KeyCode::End), &events);
    let s = screen(&app, 80, 24);
    assert!(s.contains("THE END") && s.contains("row 69999"), "{s}");
    // Up and PageUp move back from the end at once.
    press(&mut app, key(KeyCode::Up), &events);
    let s = screen(&app, 80, 24);
    assert!(!s.contains("THE END") && s.contains("row 69998"), "{s}");
    press(&mut app, key(KeyCode::PageUp), &events);
    assert!(!screen(&app, 80, 24).contains("row 69998"));
    // The JSON view keeps its own position; back in detail it is unchanged.
    let detail = screen(&app, 80, 24);
    press(&mut app, key(KeyCode::Enter), &events);
    press(&mut app, key(KeyCode::Down), &events);
    press(&mut app, key(KeyCode::Esc), &events);
    assert_eq!(screen(&app, 80, 24), detail);
}

#[test]
fn control_bytes_are_escaped_in_every_view_and_json_stays_valid() {
    let mut events = history();
    let bad = "bad\u{1b}[2J\u{7}\u{7f}\u{9b}31m\rend\nnext";
    events.push(ev(
        10,
        "stream.frame",
        2,
        Some(1),
        Some(8),
        json!({"chunks": [{"o": 8, "k": "reasoning", "t": bad}]}),
    ));
    let mut app = app_with(&events);
    press(&mut app, ctrl('o'), &events);
    assert_eq!(cursor(&app), Key::Chunk(10, 0));
    let tree = screen(&app, 120, 40);
    press(&mut app, key(KeyCode::Enter), &events);
    let detail = screen(&app, 120, 40);
    press(&mut app, key(KeyCode::Enter), &events);
    let json = screen(&app, 120, 40);
    for s in [&tree, &detail, &json] {
        for c in ['\u{1b}', '\u{7}', '\u{7f}', '\u{9b}', '\r'] {
            assert!(!s.contains(c), "raw {c:?} on screen:\n{s}");
        }
    }
    assert!(
        tree.contains("bad\\u{1b}[2J\\u{7}\\u{7f}\\u{9b}31m\\rend\\nnext"),
        "{tree}"
    );
    assert!(detail.contains("bad\\u{1b}[2J"), "{detail}");
    assert!(
        detail.lines().any(|l| l.trim_start().starts_with("next")),
        "{detail}"
    );

    // The JSON text is valid JSON and decodes to the recorded event.
    let e = events.last().unwrap();
    let text = smiddy::client::inspector::json_text(e);
    assert!(!text.chars().any(|c| c != '\n' && c.is_control()));
    let back: Event = serde_json::from_str(&text).unwrap();
    assert_eq!(&back, e);
    assert!(
        json.contains("\\u001b[2J") && json.contains("\\u009b"),
        "{json}"
    );
}

#[test]
fn event_details_show_multiline_values_exactly() {
    let events = vec![
        ev(
            1,
            "turn.admitted",
            1,
            None,
            None,
            json!({"text": "return\nvalue"}),
        ),
        ev(2, "attempt.started", 1, Some(1), Some(0), json!({})),
    ];
    let mut app = app_with(&events);
    press(&mut app, ctrl('o'), &events);
    press(&mut app, key(KeyCode::Home), &events);
    press(&mut app, key(KeyCode::Right), &events);
    assert_eq!(cursor(&app), Key::Event(1));
    press(&mut app, key(KeyCode::Enter), &events);
    let s = screen(&app, 80, 24);
    assert!(!s.contains("returnvalue"), "{s}");
    let lines: Vec<&str> = s.lines().collect();
    let i = lines
        .iter()
        .position(|l| l.contains("text: return"))
        .unwrap();
    assert!(lines[i + 1].trim_start().starts_with("value"), "{s}");
}

#[test]
fn inspector_keys_stay_visible_at_80_columns() {
    let events = history();
    let mut app = app_with(&events);
    press(&mut app, ctrl('o'), &events);
    let footer = |app: &App| screen(app, 80, 24).lines().nth(23).unwrap().to_string();
    for want in ["open", "close", "End follow", "j JSON", "Esc back"] {
        assert!(footer(&app).contains(want), "{}", footer(&app));
    }
    press(&mut app, key(KeyCode::Enter), &events);
    for want in ["scroll", "Enter JSON", "Esc back"] {
        assert!(footer(&app).contains(want), "{}", footer(&app));
    }
}

/// A finished history of `n` turns, each admitted, started, one text
/// chunk, settled.
fn finished_turns(n: i64) -> Vec<Event> {
    let mut out = Vec::new();
    for t in 1..=n {
        let q = (t - 1) * 4;
        out.push(ev(
            q + 1,
            "turn.admitted",
            t,
            None,
            None,
            json!({"text": format!("p{t}")}),
        ));
        out.push(ev(q + 2, "attempt.started", t, Some(1), Some(0), json!({})));
        out.push(text(q + 3, t, 2, &format!("reply {t}")));
        out.push(ev(
            q + 4,
            "attempt.settled",
            t,
            Some(1),
            Some(3),
            json!({"finish": "stop"}),
        ));
    }
    out
}

#[test]
fn end_before_a_finished_turns_trace_loads_keeps_following() {
    let events = finished_turns(2);
    let mut app = app_with(&events);
    // Ctrl+O on the finished latest turn; End before its trace arrives.
    let first = app.key(ctrl('o'));
    let a = app.key(key(KeyCode::End));
    assert_eq!(a, Action::None, "the fetch is already on its way");
    serve(&mut app, first, &events);
    assert!(following(&app), "End is not undone by the landing");
    assert_eq!(cursor(&app), Key::Event(8));
    // A turn started elsewhere is followed.
    let mut all = events.clone();
    all.push(ev(9, "turn.admitted", 3, None, None, json!({"text": "p3"})));
    let a = app.apply_event(&all[8]);
    serve(&mut app, a, &all);
    assert_eq!(cursor(&app), Key::Event(9));
}

#[test]
fn a_page_arriving_above_the_cursor_keeps_its_screen_row() {
    let events = finished_turns(3);
    let mut app = app_with(&events);
    press(&mut app, ctrl('o'), &events);
    // Expand turn 1; its trace stays pending while the reader moves on.
    press(&mut app, key(KeyCode::Home), &events);
    let pending = app.key(key(KeyCode::Right));
    let Action::Fetch {
        turn: 1,
        after,
        token,
    } = pending
    else {
        panic!("{pending:?}")
    };
    down_to(&mut app, &Key::Event(10), &events);
    let row = cursor_row(&app, 80, 24);
    // Turn 1's page arrives: four rows appear above the cursor.
    let a = app.trace_page(1, token, page(&events, 1, after, 10));
    serve(&mut app, a, &events);
    assert!(app.inspector.as_ref().unwrap().loaded(1), "turn 1 loaded");
    assert_eq!(
        cursor_row(&app, 80, 24),
        row,
        "the cursor did not move on screen"
    );
}

#[test]
fn end_loads_the_newest_turn_even_when_an_older_one_failed() {
    let events = finished_turns(3);
    let mut app = app_with(&events);
    // Scrolled to the top, Ctrl+O opens turn 1; its trace fails.
    for _ in 0..10 {
        screen(&app, 60, 4);
        app.key(key(KeyCode::PageUp));
    }
    let a = app.key(ctrl('o'));
    let Action::Fetch { turn: 1, token, .. } = a else {
        panic!("{a:?}")
    };
    assert!(app.trace_failed(1, token));
    // End: turn 3 comes first; once it is loaded, turn 1 is not retried in
    // a loop, and the Inspector shows turn 3's latest node.
    let a = app.key(key(KeyCode::End));
    assert!(matches!(a, Action::Fetch { turn: 3, .. }), "{a:?}");
    serve(&mut app, a, &events);
    assert!(app.inspector.as_ref().unwrap().loaded(3));
    assert_eq!(cursor(&app), Key::Event(12));
    assert!(following(&app));
}

#[test]
fn urgent_notices_win_over_key_hints_at_80_columns() {
    let events = history();
    let mut app = app_with(&events);
    press(&mut app, ctrl('o'), &events);
    // An unsent draft and Ctrl+Q: the confirmation must be read whole.
    app.inspector = None;
    for c in "draft".chars() {
        app.key(key(KeyCode::Char(c)));
    }
    press(&mut app, ctrl('o'), &events);
    app.confirming_quit = true;
    app.notify(
        "Your draft is not sent. Ctrl+Q again quits.",
        smiddy::client::app::NoticeKind::Sticky,
    );
    let footer = screen(&app, 80, 24).lines().nth(23).unwrap().to_string();
    assert!(footer.contains("Ctrl+Q again quits."), "{footer}");
    // A daemon draining: its cancel hint is whole too.
    app.confirming_quit = false;
    app.notice = None;
    app.link = Link::Stopping { running: 1 };
    let footer = screen(&app, 80, 24).lines().nth(23).unwrap().to_string();
    assert!(footer.contains("Ctrl+C to cancel"), "{footer}");
}

#[test]
fn a_trace_error_never_hides_a_pending_quit_confirmation() {
    let events = history();
    let mut app = app_with(&events);
    let Action::Fetch { turn, token, .. } = app.key(ctrl('o')) else {
        panic!()
    };
    app.confirming_quit = true;
    app.notify(
        "Your draft is not sent. Ctrl+Q again quits.",
        smiddy::client::app::NoticeKind::Sticky,
    );
    // The trace fails while the warning is pending.
    app.trace_error(turn, token, "storage");
    let footer = screen(&app, 80, 24).lines().nth(23).unwrap().to_string();
    assert!(footer.contains("Ctrl+Q again quits."), "{footer}");
    // A passing notice never cuts the daemon's cancel instruction.
    app.confirming_quit = false;
    app.notice = None;
    app.link = Link::Stopping { running: 1 };
    app.notify(
        "Cannot load the trace: a long reason that fills the footer",
        smiddy::client::app::NoticeKind::Transient,
    );
    let footer = screen(&app, 80, 24).lines().nth(23).unwrap().to_string();
    assert!(footer.contains("Ctrl+C to cancel"), "{footer}");
}

#[test]
fn a_long_chunk_says_it_continues_below_the_pane() {
    let mut events = history();
    let long: String = (0..40).map(|i| format!("row {i}\n")).collect();
    events.push(ev(
        10,
        "stream.frame",
        2,
        Some(1),
        Some(8),
        json!({"chunks": [{"o": 8, "k": "reasoning", "t": long}]}),
    ));
    let mut app = app_with(&events);
    press(&mut app, ctrl('o'), &events);
    assert_eq!(cursor(&app), Key::Chunk(10, 0));
    // The selection pane is short: it says there is more and how to see it.
    let s = screen(&app, 80, 24);
    assert!(s.contains("more lines (Enter expands)"), "{s}");
    // Expanded, it says how to scroll; at the end, nothing is hidden.
    press(&mut app, key(KeyCode::Enter), &events);
    let s = screen(&app, 80, 24);
    assert!(s.contains("more lines (↓ scrolls)"), "{s}");
    press(&mut app, key(KeyCode::End), &events);
    let s = screen(&app, 80, 24);
    assert!(!s.contains("more lines") && s.contains("row 39"), "{s}");
}

#[test]
fn end_then_up_before_a_draw_moves_from_the_end() {
    let mut events = history();
    let long: String = (0..200).map(|i| format!("row {i}\n")).collect();
    events.push(ev(
        10,
        "stream.frame",
        2,
        Some(1),
        Some(8),
        json!({"chunks": [{"o": 8, "k": "reasoning", "t": format!("{long}THE END")}]}),
    ));
    let mut app = app_with(&events);
    press(&mut app, ctrl('o'), &events);
    press(&mut app, key(KeyCode::Enter), &events);
    screen(&app, 80, 24);
    // End, then Up and PageUp, with no draw in between.
    app.key(key(KeyCode::End));
    app.key(key(KeyCode::Up));
    app.key(key(KeyCode::PageUp));
    let s = screen(&app, 80, 24);
    assert!(!s.contains("THE END") && !s.contains("row 199"), "{s}");
    assert!(s.contains("row 180"), "{s}");
}

#[test]
fn a_stale_trace_error_shows_no_notice() {
    let events = history();
    let mut app = app_with(&events);
    let Action::Fetch { turn, token, .. } = app.key(ctrl('o')) else {
        panic!()
    };
    app.key(key(KeyCode::Esc));
    let reopened = app.key(ctrl('o'));
    app.trace_error(turn, token, "storage");
    assert!(app.notice.is_none(), "{:?}", app.notice);
    // The current request's error is told.
    let Action::Fetch { turn, token, .. } = reopened else {
        panic!()
    };
    app.trace_error(turn, token, "storage");
    assert!(app.notice.as_ref().unwrap().0.contains("Cannot load"));
}

#[test]
fn every_opened_turn_loads_after_a_reconnect() {
    let events = finished_turns(3);
    let mut app = app_with(&events);
    for _ in 0..10 {
        screen(&app, 60, 4);
        app.key(key(KeyCode::PageUp));
    }
    let Action::Fetch { turn: 1, token, .. } = app.key(ctrl('o')) else {
        panic!()
    };
    assert!(app.trace_failed(1, token), "lost with the connection");
    // Turn 2 is opened and its fetch is lost too.
    let a = app.key(key(KeyCode::Down));
    let Action::Fetch { turn: 1, token, .. } = a else {
        panic!("{a:?}")
    };
    assert!(app.trace_failed(1, token));
    let a = app.key(key(KeyCode::Right));
    let Action::Fetch { turn: 1, token, .. } = a else {
        panic!("{a:?}")
    };
    assert!(app.trace_failed(1, token));
    // Reconnected: one retry, and both turns end up loaded.
    let a = app.trace_retry();
    serve(&mut app, a, &events);
    let ins = app.inspector.as_ref().unwrap();
    assert!(ins.loaded(1) && ins.loaded(2));
}

#[test]
fn the_json_hint_shows_only_where_j_works() {
    let events = history();
    let mut app = app_with(&events);
    press(&mut app, ctrl('o'), &events);
    let footer = |app: &App| screen(app, 80, 24).lines().nth(23).unwrap().to_string();
    assert!(footer(&app).contains("j JSON"));
    press(&mut app, key(KeyCode::Home), &events);
    assert!(!footer(&app).contains("j JSON"), "{}", footer(&app));
}

#[test]
fn control_bytes_in_a_text_chunk_are_escaped_in_the_conversation_too() {
    let mut events = history();
    let bad = "bad\u{1b}[2J\u{7}\u{7f}\u{9b}31m\rend";
    events.push(ev(
        10,
        "stream.frame",
        2,
        Some(1),
        Some(8),
        json!({"chunks": [{"o": 8, "k": "text", "t": bad}]}),
    ));
    let mut app = app_with(&events);
    let convo = screen(&app, 120, 40);
    press(&mut app, ctrl('o'), &events);
    let tree = screen(&app, 120, 40);
    press(&mut app, key(KeyCode::Esc), &events);
    let back = screen(&app, 120, 40);
    for s in [&convo, &tree, &back] {
        for c in ['\u{1b}', '\u{7}', '\u{7f}', '\u{9b}', '\r'] {
            assert!(!s.contains(c), "raw {c:?} on screen:\n{s}");
        }
    }
    // Every control shown escaped, in full, in the conversation before and
    // after the Inspector (ratatui would otherwise drop them silently).
    let shown = "Part onebad\\u{1b}[2J\\u{7}\\u{7f}\\u{9b}31m\\u{d}end";
    assert!(convo.contains(shown), "{convo}");
    assert!(back.contains(shown), "{back}");
    assert!(tree.contains("bad\\u{1b}[2J"), "{tree}");
}

#[test]
fn prepended_turns_move_the_view_for_keys_before_the_next_draw() {
    use smiddy::protocol::TurnSummary;
    let summary = |t: i64| TurnSummary {
        turn: t,
        prompt: format!("p{t}"),
        attempt: 1,
        status: "done".into(),
        reply: (0..10).map(|i| format!("t{t} line {i}\n")).collect(),
        reasoning_bytes: 0,
        error: None,
        superseded: vec![],
        cut_bytes: 0,
        cut_attempts: 0,
    };
    // Ctrl+O's turn after: `start` newest turns, PageUp, earlier turns
    // prepended, PageUp, Ctrl+O - with or without a draw after the prepend.
    let opened = |start: std::ops::RangeInclusive<i64>, redraw: bool| {
        let first = *start.start();
        let mut app = app_with(&[]);
        app.apply_snapshot(100, start.map(summary).collect());
        screen(&app, 60, 12);
        app.key(key(KeyCode::PageUp));
        screen(&app, 60, 12);
        // A first page that does not fill the view: nothing to scroll yet.
        app.prepend_turns(first, (1..first).map(summary).collect());
        if redraw {
            screen(&app, 60, 12);
        }
        app.key(key(KeyCode::PageUp));
        match app.key(ctrl('o')) {
            Action::Fetch { turn, .. } => turn,
            a => panic!("{a:?}"),
        }
    };
    // A full viewport before the prepend, and one only partly filled: the
    // same turn opens as when the prepend was drawn first.
    let short = |t: i64| TurnSummary {
        reply: "ok".into(),
        ..summary(t)
    };
    let opened_short = |redraw: bool| {
        let mut app = app_with(&[]);
        app.apply_snapshot(100, vec![short(24)]);
        screen(&app, 60, 12);
        app.prepend_turns(24, (1..24).map(summary).collect());
        if redraw {
            screen(&app, 60, 12);
        }
        app.key(key(KeyCode::PageUp));
        match app.key(ctrl('o')) {
            Action::Fetch { turn, .. } => turn,
            a => panic!("{a:?}"),
        }
    };
    let reference = opened_short(true);
    assert!(reference < 24, "scrolled back: {reference}");
    assert_eq!(opened_short(false), reference, "a part-filled view");
    for start in [20..=24, 24..=24] {
        let reference = opened(start.clone(), true);
        assert_eq!(opened(start.clone(), false), reference, "{start:?}");
    }
    assert!(opened(20..=24, true) < 24, "scrolled back");
}
