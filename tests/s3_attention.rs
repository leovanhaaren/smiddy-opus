//! S3.3: unread (a persisted seen-through marker) is distinct from needs-you
//! (a failed or interrupted latest turn; reading never clears it); a
//! cancelled turn is neither; the marker survives a daemon restart, is
//! clamped to what is committed and never moves back; a sessions watch
//! delivers the changes; the client counts other sessions' attention in the
//! conversation's status line.

mod common;

use common::*;
use crossterm::event::{KeyCode, KeyEvent, KeyModifiers};
use ratatui::backend::TestBackend;
use ratatui::Terminal;
use serde_json::{json, Value};
use smiddy::client::app::{App, Link};
use smiddy::protocol::SessionSummary;
use smiddy::store::Event;
use std::time::{Duration, Instant};

const T: Duration = Duration::from_secs(20);

fn sessions(c: &mut Client) -> (i64, Vec<SessionSummary>) {
    let r = c.call(json!({"type": "sessions"}));
    assert_eq!(r["type"], "sessions", "{r}");
    (
        r["high_water"].as_i64().unwrap(),
        serde_json::from_value(r["sessions"].clone()).unwrap(),
    )
}

fn summary_of(c: &mut Client, s: &str) -> SessionSummary {
    sessions(c)
        .1
        .into_iter()
        .find(|x| x.session == s)
        .unwrap_or_else(|| panic!("no summary for {s}"))
}

fn new_session(c: &mut Client) -> String {
    let r = c.call(json!({"type": "open", "new": true}));
    assert_eq!(r["type"], "session", "{r}");
    r["session"].as_str().unwrap().to_string()
}

fn seen(c: &mut Client, s: &str, through: i64) -> Value {
    c.call(json!({"type": "seen", "session": s, "through": through}))
}

/// Submit and wait for the turn's terminal event.
fn run_turn(c: &mut Client, cmd: &str, s: &str, text: &str) -> Value {
    let r = c.submit(cmd, s, text);
    assert_eq!(r["type"], "admitted", "{r}");
    let turn = r["turn"].clone();
    let events = c.watch_until(s, 0, T, |e| is_terminal(e) && e["turn"] == turn);
    events.last().unwrap().clone()
}

fn seen_events(home: &Home, s: &str) -> usize {
    home.events()
        .iter()
        .filter(|e| e["kind"] == "session.seen" && e["session"] == s)
        .count()
}

#[test]
fn a_settled_answer_is_unread_until_seen_and_the_marker_survives_restart() {
    let fixture = FixtureProvider::start().unwrap();
    let home = Home::with_fixture(&fixture);
    let d = home.start_daemon();
    let mut c = Client::connect(&home);
    let s = new_session(&mut c);
    let fresh = summary_of(&mut c, &s);
    assert_eq!(fresh.status, "new");
    assert!(!fresh.unread() && fresh.needs_you.is_none());

    let end = run_turn(&mut c, "a1", &s, "hello #words=3");
    assert_eq!(end["kind"], "attempt.settled");
    let settled = end["seq"].as_i64().unwrap();
    let sum = summary_of(&mut c, &s);
    assert_eq!(sum.status, "done");
    assert_eq!(sum.answer_seq, settled);
    assert_eq!(sum.seen_through, 0);
    assert!(sum.unread(), "{sum:?}");
    assert!(sum.needs_you.is_none());
    assert!(sum.last_reply.contains("word3"), "{sum:?}");

    // Seen through an earlier seq: still unread.
    assert_eq!(seen(&mut c, &s, settled - 1)["type"], "ok");
    assert!(summary_of(&mut c, &s).unread());
    // Seen through the answer: read.
    assert_eq!(seen(&mut c, &s, settled)["type"], "ok");
    let sum = summary_of(&mut c, &s);
    assert_eq!(sum.seen_through, settled);
    assert!(!sum.unread());

    // Unknown and malformed sessions are refused.
    assert_eq!(seen(&mut c, "s-nope", 1)["code"], "not_found");
    assert_eq!(seen(&mut c, "../x", 1)["code"], "invalid");

    // Restart: the marker is read back from the log.
    drop(c);
    drop(d);
    assert!(home.wait_no_daemon(T), "the daemon stopped");
    let _d = home.start_daemon();
    let mut c = Client::connect(&home);
    let sum = summary_of(&mut c, &s);
    assert_eq!(sum.seen_through, settled, "persisted across restart");
    assert_eq!(sum.answer_seq, settled);
    assert!(!sum.unread());

    // A newer answer is unread again.
    let end = run_turn(&mut c, "a2", &s, "again #words=2");
    let sum = summary_of(&mut c, &s);
    assert_eq!(sum.answer_seq, end["seq"].as_i64().unwrap());
    assert!(sum.unread());
}

#[test]
fn seen_is_clamped_to_the_log_and_never_moves_back() {
    let fixture = FixtureProvider::start().unwrap();
    let home = Home::with_fixture(&fixture);
    let _d = home.start_daemon();
    let mut c = Client::connect(&home);
    let s = new_session(&mut c);
    run_turn(&mut c, "c1", &s, "one #words=1");
    let (h, _) = sessions(&mut c);

    // Far ahead: clamped to the high water at that moment, so an answer
    // that settles later is still unread.
    assert_eq!(seen(&mut c, &s, h + 1_000_000)["type"], "ok");
    let sum = summary_of(&mut c, &s);
    assert!(sum.seen_through <= h + 1, "clamped: {sum:?}");
    assert!(sum.seen_through >= h, "{sum:?}");
    let marker = sum.seen_through;
    let n = seen_events(&home, &s);
    assert_eq!(n, 1);

    // Backwards and equal: accepted, no change, nothing appended.
    assert_eq!(seen(&mut c, &s, 1)["type"], "ok");
    assert_eq!(seen(&mut c, &s, marker)["type"], "ok");
    assert_eq!(summary_of(&mut c, &s).seen_through, marker);
    assert_eq!(
        seen_events(&home, &s),
        n,
        "no event for a marker that did not move"
    );

    let end = run_turn(&mut c, "c2", &s, "two #words=1");
    let sum = summary_of(&mut c, &s);
    assert!(sum.unread(), "an answer after the clamped marker: {sum:?}");
    assert!(sum.answer_seq == end["seq"].as_i64().unwrap());
}

#[test]
fn a_failure_needs_you_until_a_later_turn_succeeds_and_reading_never_clears_it() {
    let fixture = FixtureProvider::start().unwrap();
    let home = Home::with_fixture(&fixture);
    let _d = home.start_daemon();
    let mut c = Client::connect(&home);
    let s = new_session(&mut c);
    // An earlier answer, read.
    let ok = run_turn(&mut c, "f0", &s, "fine #words=1");
    seen(&mut c, &s, ok["seq"].as_i64().unwrap());

    let end = run_turn(&mut c, "f1", &s, "break #status=500");
    assert_eq!(end["kind"], "attempt.failed", "{end}");
    let sum = summary_of(&mut c, &s);
    assert_eq!(sum.status, "failed");
    let why = sum.needs_you.clone().expect("needs you");
    assert!(why.contains("failed"), "{why}");
    assert!(!sum.unread(), "a failure is not an unread answer: {sum:?}");

    // Reading everything does not clear it.
    let (h, _) = sessions(&mut c);
    assert_eq!(seen(&mut c, &s, h)["type"], "ok");
    let sum = summary_of(&mut c, &s);
    assert!(sum.needs_you.is_some(), "seen cleared needs-you: {sum:?}");
    assert_eq!(sum.seen_through, h);

    // A retry that fails again still needs the user.
    let r = c.call(json!({"type": "retry", "command_id": "f1r", "session": s, "turn": 2}));
    assert_eq!(r["type"], "admitted", "{r}");
    c.watch_until(&s, 0, T, |e| {
        is_terminal(e) && e["turn"] == 2 && e["attempt"] == 2
    });
    assert!(summary_of(&mut c, &s).needs_you.is_some());

    // A later successful turn clears it, and its answer is unread.
    run_turn(&mut c, "f2", &s, "fixed #words=1");
    let sum = summary_of(&mut c, &s);
    assert!(sum.needs_you.is_none(), "{sum:?}");
    assert_eq!(sum.status, "done");
    assert!(sum.unread());
}

#[test]
fn a_cancelled_turn_is_neither_unread_nor_needs_you() {
    let fixture = FixtureProvider::start().unwrap();
    let home = Home::with_fixture(&fixture);
    let _d = home.start_daemon();
    let mut c = Client::connect(&home);
    let s = new_session(&mut c);
    let r = c.submit("x1", &s, "stop me #hang");
    assert_eq!(r["type"], "admitted", "{r}");
    c.watch_until(&s, 0, T, |e| e["kind"] == "stream.frame");
    let running = summary_of(&mut c, &s);
    assert_eq!(running.status, "running");
    assert!(running.running() && !running.unread() && running.needs_you.is_none());
    let mut c2 = Client::connect(&home);
    assert_eq!(
        c2.call(json!({"type": "cancel", "session": s}))["type"],
        "cancelled"
    );
    c.watch_until(&s, 0, T, |e| e["kind"] == "attempt.cancelled");
    let sum = summary_of(&mut c, &s);
    assert_eq!(sum.status, "cancelled");
    assert!(!sum.unread(), "{sum:?}");
    assert!(sum.needs_you.is_none(), "{sum:?}");
    assert_eq!(sum.answer_seq, 0);
}

#[test]
fn the_sessions_watch_delivers_status_and_seen_changes() {
    let fixture = FixtureProvider::start().unwrap();
    let home = Home::with_fixture(&fixture);
    let _d = home.start_daemon();
    let mut w = Client::connect(&home);
    let mut c = Client::connect(&home);
    let a = new_session(&mut c);
    let b = new_session(&mut c);
    let (h, list) = sessions(&mut w);
    let order: Vec<&str> = list.iter().map(|s| s.session.as_str()).collect();
    assert_eq!(order, vec![a.as_str(), b.as_str()], "creation order");
    assert!(list[0].order < list[1].order);

    let id = w.send(json!({"type": "watch_sessions", "after": h}));
    // Read the watch until `want` holds for the latest summary of `s`.
    let next = |w: &mut Client, s: &str, want: &dyn Fn(&SessionSummary) -> bool| {
        let deadline = Instant::now() + T;
        loop {
            assert!(Instant::now() < deadline, "watch never showed the change");
            let r = w.read();
            if r["re"] != json!(id) {
                continue;
            }
            assert_eq!(r["type"], "sessions", "{r}");
            let got: Vec<SessionSummary> = serde_json::from_value(r["sessions"].clone()).unwrap();
            if let Some(x) = got.into_iter().find(|x| x.session == s) {
                if want(&x) {
                    return x;
                }
            }
        }
    };
    let end = run_turn(&mut c, "w1", &b, "watched #words=4");
    let sum = next(&mut w, &b, &|x| x.status == "done");
    assert!(sum.unread());
    assert_eq!(sum.answer_seq, end["seq"].as_i64().unwrap());

    seen(&mut c, &b, sum.answer_seq);
    let sum = next(&mut w, &b, &|x| !x.unread());
    assert_eq!(sum.seen_through, end["seq"].as_i64().unwrap());

    run_turn(&mut c, "w2", &a, "bad #status=500");
    let sum = next(&mut w, &a, &|x| x.status == "failed");
    assert!(sum.needs_you.is_some());

    // Unwatch ends it.
    let r = w.call(json!({"type": "unwatch", "watch": id}));
    assert_eq!(r["type"], "ok", "{r}");
}

fn ev(seq: i64, session: &str, kind: &str, turn: i64, data: Value) -> Event {
    Event {
        seq,
        v: 1,
        kind: kind.into(),
        ts: 0,
        session: session.into(),
        turn: Some(turn),
        step: None,
        attempt: Some(1),
        offset_ms: None,
        data,
    }
}

fn summary(id: &str, order: i64, status: &str, answer: i64, seen: i64) -> SessionSummary {
    SessionSummary {
        session: id.into(),
        order,
        title: format!("{id} title"),
        turns: 1,
        status: status.into(),
        answer_seq: answer,
        seen_through: seen,
        ..Default::default()
    }
}

fn status_line(app: &App, w: u16, h: u16) -> String {
    let mut term = Terminal::new(TestBackend::new(w, h)).unwrap();
    term.draw(|f| app.draw(f)).unwrap();
    let buf = term.backend().buffer().clone();
    let y = h - 3;
    (0..w).map(|x| buf[(x, y)].symbol()).collect()
}

#[test]
fn the_conversation_counts_other_sessions_attention() {
    let mut app = App::new();
    app.link = Link::Connected {
        build: "test".into(),
        pid: 1,
    };
    app.switch_to("s-a");
    // The shown session is unread itself: not counted.
    app.workspace.update(
        30,
        vec![
            summary("s-a", 1, "done", 20, 0),
            summary("s-b", 2, "done", 25, 0),
            summary("s-c", 3, "done", 10, 10),
        ],
    );
    assert_eq!(app.attention(), (1, 0));
    let line = status_line(&app, 120, 10);
    assert!(line.contains("1 unread · Ctrl+P"), "{line:?}");

    // A failure elsewhere: needs you, counted apart from unread.
    let mut c = summary("s-c", 3, "failed", 10, 10);
    c.needs_you = Some("the reply failed: x".into());
    app.workspace.update(31, vec![c]);
    assert_eq!(app.attention(), (1, 1));
    let line = status_line(&app, 120, 10);
    assert!(line.contains("1 needs you · 1 unread"), "{line:?}");

    // Read elsewhere: only needs-you stays.
    app.workspace
        .update(32, vec![summary("s-b", 2, "done", 25, 25)]);
    let line = status_line(&app, 120, 10);
    assert!(!line.contains("unread"), "{line:?}");
    assert!(line.contains("1 needs you"), "{line:?}");

    // Switching to the failed session excludes it; the unread s-a counts.
    app.switch_to("s-c");
    assert_eq!(app.attention(), (1, 0));
    let line = status_line(&app, 120, 10);
    assert!(line.contains("1 unread"), "{line:?}");
    assert!(!line.contains("needs you"), "{line:?}");
}

#[test]
fn the_shown_answer_is_marked_seen_only_while_followed() {
    let mut app = App::new();
    app.link = Link::Connected {
        build: "test".into(),
        pid: 1,
    };
    app.switch_to("s-a");
    app.workspace
        .update(1, vec![summary("s-a", 1, "running", 0, 0)]);
    app.apply(&ev(1, "s-a", "turn.admitted", 1, json!({"text": "q"})));
    app.apply(&ev(2, "s-a", "attempt.started", 1, json!({})));
    assert_eq!(app.seen_due(), None, "nothing settled yet");
    let lines: String = (0..60).map(|i| format!("line{i}\n")).collect();
    app.apply(&ev(
        3,
        "s-a",
        "stream.frame",
        1,
        json!({"chunks": [{"k": "text", "t": lines}]}),
    ));
    app.apply(&ev(4, "s-a", "attempt.settled", 1, json!({})));
    // Scrolled back: not on screen, not seen. The marker is asked for after
    // each frame, from what that frame showed.
    status_line(&app, 100, 12);
    app.key(KeyEvent::new(KeyCode::PageUp, KeyModifiers::NONE));
    assert!(app.anchor.is_some());
    status_line(&app, 100, 12);
    assert_eq!(app.seen_due(), None);
    // In the Workspace: not seen either.
    for _ in 0..20 {
        app.key(KeyEvent::new(KeyCode::PageDown, KeyModifiers::NONE));
        status_line(&app, 100, 12);
    }
    assert!(app.anchor.is_none());
    app.key(KeyEvent::new(KeyCode::Char('p'), KeyModifiers::CONTROL));
    status_line(&app, 100, 12);
    assert_eq!(app.seen_due(), None);
    app.key(KeyEvent::new(KeyCode::Char('p'), KeyModifiers::CONTROL));
    status_line(&app, 100, 12);
    // Following the end: due once.
    assert_eq!(app.seen_due(), Some(("s-a".into(), 4)));
    assert_eq!(app.seen_due(), None, "asked once");
    // A refused marker is not asked for again on the same connection
    // (it would be refused again at once, in a loop), only after a
    // reconnect.
    app.seen_failed("s-a", 4);
    for _ in 0..3 {
        assert_eq!(app.seen_due(), None, "no retry loop");
    }
    app.seen_retry();
    assert_eq!(app.seen_due(), Some(("s-a".into(), 4)));
    assert_eq!(app.seen_due(), None);
}
