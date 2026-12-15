//! S1.7: cancel records one terminal transition; a daemon killed mid-stream
//! marks the attempt interrupted on restart, keeps the committed prefix and
//! does not retry by itself; explicit Retry creates exactly one new attempt.

mod common;

use common::*;
use serde_json::json;
use std::time::Duration;

const T: Duration = Duration::from_secs(15);

fn count(home: &Home, kind: &str) -> usize {
    home.kinds().iter().filter(|k| *k == kind).count()
}

fn terminals(home: &Home) -> usize {
    home.events().iter().filter(|e| is_terminal(e)).count()
}

#[test]
fn cancel_mid_stream_records_one_terminal_transition() {
    let fixture = FixtureProvider::start().unwrap();
    let home = Home::with_fixture(&fixture);
    let _d = home.start_daemon();
    let mut c = Client::connect(&home);
    let s = c.open();
    c.submit("k1", &s, "stop me #words=200 #delay=20");
    let mut text = String::new();
    c.watch_until(&s, 0, T, |e| {
        if e["kind"] == "stream.frame" {
            text.push_str(&smiddy::client::app::frame_text(&e["data"]));
        }
        text.contains("word2")
    });
    // Two cancels race; only one transition is recorded.
    let mut c2 = Client::connect(&home);
    assert_eq!(
        c2.call(json!({"type": "cancel", "session": s}))["type"],
        "ok"
    );
    let _ = c2.call(json!({"type": "cancel", "session": s}));
    home.wait_for_kind("attempt.cancelled", 1, T);
    std::thread::sleep(Duration::from_millis(200));
    assert_eq!(terminals(&home), 1);
    assert_eq!(count(&home, "attempt.cancelled"), 1);
    assert_eq!(
        c2.call(json!({"type": "cancel", "session": s}))["code"],
        "idle"
    );
    // Partial text stays in the log; nothing was settled.
    assert!(frames_text(&home.events()).contains("word1"));
    let conn = rusqlite::Connection::open(home.db()).unwrap();
    let answers: i64 = conn
        .query_row("SELECT COUNT(*) FROM answers", [], |r| r.get(0))
        .unwrap();
    assert_eq!(answers, 0);
}

#[test]
fn cancel_while_waiting_for_the_provider() {
    let fixture = FixtureProvider::start().unwrap();
    let home = Home::with_fixture(&fixture);
    let _d = home.start_daemon();
    let mut c = Client::connect(&home);
    let s = c.open();
    c.submit("k2", &s, "stall #words=5 #hang");
    home.wait_for_kind("stream.frame", 1, T);
    c.call(json!({"type": "cancel", "session": s}));
    home.wait_for_kind("attempt.cancelled", 1, T);
    assert_eq!(terminals(&home), 1);
}

#[test]
fn sigkill_mid_stream_then_restart_marks_interrupted_without_retry() {
    let fixture = FixtureProvider::start().unwrap();
    let home = Home::with_fixture(&fixture);
    let d = home.start_daemon();
    let mut c = Client::connect(&home);
    let s = c.open();
    c.submit("x1", &s, "crash #words=300 #delay=10");
    let mut frames = 0;
    c.watch_until(&s, 0, T, |e| {
        frames += (e["kind"] == "stream.frame") as usize;
        frames >= 4
    });
    drop(c);
    home.kill_daemon(libc::SIGKILL);
    drop(d);
    let prefix_before = frames_text(&home.events());
    let seq_before = home.events().last().unwrap()["seq"].as_i64().unwrap();
    assert!(prefix_before.contains("word"));

    let _d = home.start_daemon();
    home.wait_for_kind("attempt.interrupted", 1, T);
    // No silent retry: give the daemon time, then check nothing new started.
    std::thread::sleep(Duration::from_millis(500));
    let events = home.events();
    let after: Vec<_> = events
        .iter()
        .filter(|e| e["seq"].as_i64().unwrap() > seq_before)
        .map(|e| e["kind"].as_str().unwrap())
        .collect();
    assert_eq!(after, vec!["attempt.interrupted"]);
    assert_eq!(fixture.requests().len(), 1);
    assert_eq!(
        frames_text(&events),
        prefix_before,
        "committed prefix intact"
    );

    // A reattaching client sees the prefix and the interruption.
    let pty = Pty::spawn(home.command(), 24, 100);
    pty.wait_for("crash. word1", T);
    pty.wait_for("interrupted", T);
    assert!(pty.quit().success());

    // Explicit Retry: exactly one new attempt, even when sent twice.
    let mut c = Client::connect(&home);
    let r1 = c.call(json!({"type": "retry", "command_id": "retry-1", "session": s, "turn": 1}));
    assert_eq!(r1["type"], "admitted");
    assert_eq!(r1["attempt"], 2);
    let r2 = c.call(json!({"type": "retry", "command_id": "retry-1", "session": s, "turn": 1}));
    assert_eq!(r2["duplicate"], true);
    assert_eq!(r2["seq"], r1["seq"]);
    let busy = c.call(json!({"type": "retry", "command_id": "retry-2", "session": s, "turn": 1}));
    assert_eq!(busy["code"], "busy");

    c.watch_until(&s, seq_before, Duration::from_secs(30), |e| {
        e["kind"] == "attempt.settled"
    });
    assert_eq!(fixture.requests().len(), 2);
    assert_eq!(count(&home, "attempt.started"), 2);
    // Both attempts used identical pinned inputs.
    let reqs = fixture.requests();
    assert_eq!(reqs[0].body, reqs[1].body);
    let digests: Vec<_> = home
        .events()
        .iter()
        .filter(|e| e["kind"] == "attempt.started")
        .map(|e| e["data"]["request_digest"].clone())
        .collect();
    assert_eq!(digests[0], digests[1]);

    // A settled turn cannot be retried.
    let r = c.call(json!({"type": "retry", "command_id": "retry-3", "session": s, "turn": 1}));
    assert_eq!(r["code"], "not_retryable");
}

#[test]
fn admitted_but_unstarted_turns_start_after_restart() {
    // Simulate a crash between admission and attempt start by writing the
    // state a dead daemon would leave, then starting a daemon on it.
    let fixture = FixtureProvider::start().unwrap();
    let home = Home::with_fixture(&fixture);
    let d = home.start_daemon();
    let mut c = Client::connect(&home);
    let s = c.open();
    drop(c);
    home.kill_daemon(libc::SIGKILL);
    drop(d);
    {
        let conn = rusqlite::Connection::open(home.db()).unwrap();
        let system = std::fs::read_to_string(home.path.join("prompts/system.md")).unwrap();
        let config = std::fs::read_to_string(home.path.join("config.json")).unwrap();
        for (id, kind, content) in [
            ("system-x", "system", system),
            ("config-x", "config", config),
        ] {
            conn.execute(
                "INSERT INTO revisions(id, kind, content, first_seen_ms) VALUES (?1, ?2, ?3, 0)",
                rusqlite::params![id, kind, content],
            )
            .unwrap();
        }
        conn.execute(
            "INSERT INTO events(v, kind, ts, session, turn, attempt, data) VALUES (1, 'turn.admitted', 0, ?1, 1, 1, '{\"text\":\"queued #words=2\"}')",
            [&s],
        )
        .unwrap();
        conn.execute(
            "INSERT INTO turns VALUES (?1, 1, 'pre', 'queued #words=2', 'system-x', 'config-x', 'admitted', 1)",
            [&s],
        )
        .unwrap();
    }
    let _d = home.start_daemon();
    home.wait_for_kind("attempt.settled", 1, T);
    assert_eq!(fixture.requests().len(), 1);
    assert_eq!(count(&home, "attempt.interrupted"), 0);
}
