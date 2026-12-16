//! S3.4: a second submit on a busy session is refused as busy and the draft
//! stays; Ctrl+C with a draft shelves it (Up brings it back), without a
//! draft it cancels the running reply; Esc never cancels, in the
//! conversation, the Inspector or the Workspace.

mod common;

use common::*;
use crossterm::event::{KeyCode, KeyEvent, KeyModifiers};
use ratatui::backend::TestBackend;
use ratatui::Terminal;
use serde_json::{json, Value};
use smiddy::client::app::{Action, App, Link};
use smiddy::store::Event;
use std::time::Duration;

const T: Duration = Duration::from_secs(20);

fn key(c: KeyCode) -> KeyEvent {
    KeyEvent::new(c, KeyModifiers::NONE)
}

fn ctrl(c: char) -> KeyEvent {
    KeyEvent::new(KeyCode::Char(c), KeyModifiers::CONTROL)
}

fn type_str(app: &mut App, s: &str) {
    for c in s.chars() {
        assert_eq!(app.key(key(KeyCode::Char(c))), Action::None);
    }
}

fn ev(seq: i64, kind: &str, turn: i64, data: Value) -> Event {
    Event {
        seq,
        v: 1,
        kind: kind.into(),
        ts: 0,
        session: "s-keys".into(),
        turn: Some(turn),
        step: Some(1),
        attempt: Some(1),
        offset_ms: Some(seq),
        data,
    }
}

/// A connected app showing a reply that is still streaming.
fn running_app() -> App {
    let mut app = App::new();
    app.link = Link::Connected {
        build: "test".into(),
        pid: 1,
    };
    app.switch_to("s-keys");
    app.apply(&ev(1, "turn.admitted", 1, json!({"text": "first"})));
    app.apply(&ev(2, "attempt.started", 1, json!({})));
    app.apply(&ev(
        3,
        "stream.frame",
        1,
        json!({"chunks": [{"o": 3, "k": "text", "t": "partial"}]}),
    ));
    assert!(app.running());
    drawn(&app);
    app
}

/// A frame of the app as it is: Ctrl+C cancels only what was on screen.
fn drawn(app: &App) {
    let mut term = Terminal::new(TestBackend::new(100, 20)).unwrap();
    term.draw(|f| app.draw(f)).unwrap();
}

fn notice(app: &App) -> String {
    app.notice.as_ref().map(|n| n.0.clone()).unwrap_or_default()
}

#[test]
fn enter_while_running_keeps_the_draft_and_says_busy() {
    let mut app = running_app();
    type_str(&mut app, "next one");
    app.key(key(KeyCode::Left));
    assert_eq!(app.key(key(KeyCode::Enter)), Action::None);
    assert_eq!(app.composer.text, "next one");
    assert_eq!(app.composer.cursor, "next on".len(), "cursor kept");
    assert!(app.queued.is_none());
    let n = notice(&app);
    assert!(
        n.contains("still running") && n.contains("draft is kept"),
        "{n}"
    );
    // Once the reply ends, Enter sends the same draft.
    app.apply(&ev(4, "attempt.settled", 1, json!({})));
    assert_eq!(
        app.key(key(KeyCode::Enter)),
        Action::Submit("next one".into())
    );
}

#[test]
fn ctrl_c_shelves_a_draft_and_without_one_cancels() {
    let mut app = running_app();
    type_str(&mut app, "keep me");
    // With a draft: shelved, no cancel.
    assert_eq!(app.key(ctrl('c')), Action::None);
    assert_eq!(app.composer.text, "");
    assert_eq!(app.shelved, vec!["keep me".to_string()]);
    assert!(notice(&app).contains("Draft shelved"), "{}", notice(&app));
    assert!(app.running(), "the reply was not cancelled");
    // Up on an empty prompt brings it back.
    app.key(key(KeyCode::Up));
    assert_eq!(app.composer.text, "keep me");
    assert!(app.shelved.is_empty());
    // A whitespace-only draft is not a draft: Ctrl+C cancels.
    app.key(ctrl('u'));
    type_str(&mut app, "  ");
    assert_eq!(app.key(ctrl('c')), Action::Cancel);
    app.key(ctrl('u'));
    // Without a draft: the running reply is cancelled.
    assert_eq!(app.key(ctrl('c')), Action::Cancel);
    // Nothing running and no draft: nothing to cancel.
    app.apply(&ev(4, "attempt.cancelled", 1, json!({})));
    assert_eq!(app.key(ctrl('c')), Action::None);
    assert!(notice(&app).contains("Nothing is running"));
}

#[test]
fn esc_never_cancels_anywhere() {
    let mut app = running_app();
    // Conversation, with and without a draft.
    assert_ne!(app.key(key(KeyCode::Esc)), Action::Cancel);
    type_str(&mut app, "d");
    assert_ne!(app.key(key(KeyCode::Esc)), Action::Cancel);
    assert_eq!(app.composer.text, "d", "Esc does not touch the draft");
    app.key(ctrl('u'));

    // Inspector: Esc pops its views and closes; it never cancels.
    let a = app.key(ctrl('o'));
    assert!(matches!(a, Action::Fetch { .. }), "{a:?}");
    if let Action::Fetch { turn, token, .. } = a {
        let page: Vec<Event> = (1..=3)
            .map(|q| match q {
                1 => ev(1, "turn.admitted", 1, json!({"text": "first"})),
                2 => ev(2, "attempt.started", 1, json!({})),
                _ => ev(
                    3,
                    "stream.frame",
                    1,
                    json!({"chunks": [{"o": 3, "k": "text", "t": "partial"}]}),
                ),
            })
            .collect();
        app.trace_page(turn, token, page);
        app.trace_page(turn, token, vec![]);
    }
    assert!(app.inspector.is_some());
    app.key(key(KeyCode::Enter));
    for _ in 0..4 {
        assert_ne!(app.key(key(KeyCode::Esc)), Action::Cancel);
    }
    assert!(app.inspector.is_none(), "Esc left the Inspector");

    // Workspace: list, filter, detail.
    app.workspace.update(
        5,
        vec![smiddy::protocol::SessionSummary {
            session: "s-keys".into(),
            order: 1,
            title: "first".into(),
            turns: 1,
            status: "running".into(),
            ..Default::default()
        }],
    );
    app.key(ctrl('p'));
    for k in [
        key(KeyCode::Char('/')),
        key(KeyCode::Esc),
        key(KeyCode::Enter),
        key(KeyCode::Esc),
        key(KeyCode::Esc),
    ] {
        assert_ne!(app.key(k), Action::Cancel, "{k:?}");
    }
    assert!(!app.workspace_open);
    assert!(app.running(), "nothing was cancelled");
}

#[test]
fn the_daemon_refuses_a_second_submit_on_a_busy_session() {
    let fixture = FixtureProvider::start().unwrap();
    let home = Home::with_fixture(&fixture);
    let _d = home.start_daemon();
    let mut c = Client::connect(&home);
    let s = c.open();
    let r = c.submit("k1", &s, "hold on #hang");
    assert_eq!(r["type"], "admitted", "{r}");
    // The reply is running: its first text is committed.
    c.watch_until(&s, 0, T, |e| e["kind"] == "stream.frame");
    let mut c2 = Client::connect(&home);
    let r = c2.submit("k2", &s, "second");
    assert_eq!(r["type"], "error", "{r}");
    assert_eq!(r["code"], "busy", "{r}");
    // Nothing was admitted for it; a retry of the busy command is still busy.
    let r = c2.submit("k2", &s, "second");
    assert_eq!(r["code"], "busy", "{r}");
    let admitted = home
        .events()
        .iter()
        .filter(|e| e["kind"] == "turn.admitted" && e["session"] == s)
        .count();
    assert_eq!(admitted, 1);
    // Another session is not busy.
    let other = c2.call(json!({"type": "open", "new": true}))["session"]
        .as_str()
        .unwrap()
        .to_string();
    assert_eq!(
        c2.submit("k3", &other, "elsewhere #words=1")["type"],
        "admitted"
    );
    let r = c2.call(json!({"type": "cancel", "session": s}));
    assert_eq!(r["type"], "cancelled", "{r}");
    c.watch_until(&s, 0, T, |e| e["kind"] == "attempt.cancelled");
}

/// The composer row of a client screen: the line below " prompt ".
fn composer_line(screen: &str) -> String {
    let lines: Vec<&str> = screen.lines().collect();
    let at = lines
        .iter()
        .position(|l| l.starts_with(" prompt ─"))
        .unwrap_or_else(|| panic!("no composer:\n{screen}"));
    lines.get(at + 1).unwrap_or(&"").trim().to_string()
}

#[test]
fn a_second_enter_while_streaming_shows_busy_and_keeps_the_draft() {
    let fixture = FixtureProvider::start().unwrap();
    let home = Home::with_fixture(&fixture);
    let mut pty = Pty::spawn(home.command(), 24, 140);
    pty.wait_for("connected", T);
    pty.type_text("hold on #hang\r");
    pty.wait_for("word1", T);
    pty.wait_for("streaming...", T);
    pty.type_text("my second prompt\r");
    pty.wait_for("still running", T);
    let screen = pty.contents();
    assert_eq!(composer_line(&screen), "my second prompt", "{screen}");
    // At this width the hints leave room for the notice's first sentence.
    assert!(
        screen.contains("a reply is still running in this session"),
        "{screen}"
    );
    let admitted = home
        .kinds()
        .iter()
        .filter(|k| k.as_str() == "turn.admitted")
        .count();
    assert_eq!(admitted, 1, "the second prompt was not sent");
    // Ctrl+C shelves the draft; the reply keeps running.
    pty.type_text("\x03");
    pty.wait_for("Draft shelved", T);
    let screen = pty.wait_for_fn(T, |s| composer_line(s).is_empty());
    assert!(screen.contains("streaming..."), "{screen}");
    // Ctrl+C again, without a draft, cancels it.
    pty.type_text("\x03");
    pty.wait_for("cancelled", T);
    home.wait_for_kind("attempt.cancelled", 1, T);
    // Up brings the shelved draft back, and now it sends.
    pty.type_text("\x1b[A");
    pty.wait_for_fn(T, |s| composer_line(s) == "my second prompt");
    pty.type_text("\r");
    pty.wait_for("You said: my second prompt.", T);
    // Quitting with nothing unsent detaches at once.
    assert!(pty.quit().success());
}

#[test]
fn ctrl_c_with_a_draft_never_cancels_even_with_a_prompt_waiting() {
    // A prompt waits to be sent while the shown reply runs: Ctrl+C with a
    // draft returns the waiting prompt joined to the draft; it does not
    // interrupt the reply.
    let mut app = running_app();
    app.queued = Some("waiting".into());
    type_str(&mut app, "draft");
    assert_eq!(app.key(ctrl('c')), Action::None);
    assert!(app.queued.is_none());
    assert_eq!(app.composer.text, "waiting\ndraft");
    // A full shelf keeps the next draft in the composer rather than drop
    // the oldest shelved one.
    let mut app = running_app();
    for i in 0..16 {
        type_str(&mut app, &format!("d{i}"));
        assert_eq!(app.key(ctrl('c')), Action::None);
    }
    assert_eq!(app.shelved.len(), 16);
    type_str(&mut app, "one more");
    assert_eq!(app.key(ctrl('c')), Action::None);
    assert_eq!(app.composer.text, "one more");
    assert_eq!(app.shelved.len(), 16);
    assert_eq!(app.shelved[0], "d0", "nothing dropped");
    assert!(notice(&app).contains("shelf is full"), "{}", notice(&app));
}
