//! S1.7: cancel records one terminal transition; a daemon killed mid-stream
//! marks the attempt interrupted on restart, keeps the committed prefix and
//! does not retry by itself; explicit Retry creates exactly one new attempt.

mod common;

use common::*;
use serde_json::{json, Value};
use std::time::Duration;

const T: Duration = Duration::from_secs(15);

fn count(home: &Home, kind: &str) -> usize {
    home.kinds().iter().filter(|k| *k == kind).count()
}

fn terminals(home: &Home) -> usize {
    home.events().iter().filter(|e| is_terminal(e)).count()
}

fn wait_text(c: &mut Client, s: &str, needle: &str) -> Vec<Value> {
    let mut text = String::new();
    c.watch_until(s, 0, T, |e| {
        if e["kind"] == "stream.frame" {
            text.push_str(&smiddy::client::app::frame_text(&e["data"]));
        }
        text.contains(needle)
    })
}

#[test]
fn racing_cancels_record_one_terminal_and_nothing_settles_later() {
    let fixture = FixtureProvider::start().unwrap();
    let home = Home::with_fixture(&fixture);
    let _d = home.start_daemon();
    let mut c = Client::connect(&home);
    let s = c.open();
    // A short reply (about one second) so a late settlement would show.
    c.submit("k1", &s, "stop me #words=40 #delay=25");
    wait_text(&mut c, &s, "word2");
    // Four clients cancel at the same moment.
    let barrier = std::sync::Arc::new(std::sync::Barrier::new(4));
    let handles: Vec<_> = (0..4)
        .map(|_| {
            let b = barrier.clone();
            let mut cl = Client::connect(&home);
            let s = s.clone();
            std::thread::spawn(move || {
                b.wait();
                cl.call(json!({"type": "cancel", "session": s}))["type"]
                    .as_str()
                    .unwrap()
                    .to_string()
            })
        })
        .collect();
    let answers: Vec<String> = handles.into_iter().map(|h| h.join().unwrap()).collect();
    assert!(answers.iter().any(|a| a == "ok"), "{answers:?}");
    home.wait_for_kind("attempt.cancelled", 1, T);
    // Wait past the time the provider would have finished.
    std::thread::sleep(Duration::from_millis(1500));
    assert_eq!(terminals(&home), 1, "{:?}", home.kinds());
    assert_eq!(count(&home, "attempt.cancelled"), 1);
    assert_eq!(count(&home, "attempt.settled"), 0);
    let mut c2 = Client::connect(&home);
    assert_eq!(
        c2.call(json!({"type": "cancel", "session": s}))["code"],
        "idle"
    );
    assert!(frames_text(&home.events()).contains("word1"));
    let conn = rusqlite::Connection::open(home.db()).unwrap();
    let answers: i64 = conn
        .query_row("SELECT COUNT(*) FROM answers", [], |r| r.get(0))
        .unwrap();
    assert_eq!(answers, 0);
}

#[test]
fn a_cancel_acknowledged_before_settlement_wins() {
    // The reply has fully streamed, but its end is not recorded yet when the
    // cancel arrives: the acknowledged cancel must be the one transition.
    let fixture = FixtureProvider::start().unwrap();
    let home = Home::with_fixture(&fixture);
    let _d = home.start_daemon_env(&[("SMIDDY_TEST_HOOKS", "terminal_delay_ms=800")]);
    let mut c = Client::connect(&home);
    let s = c.open();
    c.submit("cs", &s, "quick #words=2");
    wait_text(&mut c, &s, "word2.");
    std::thread::sleep(Duration::from_millis(100));
    let mut c2 = Client::connect(&home);
    assert_eq!(
        c2.call(json!({"type": "cancel", "session": s}))["type"],
        "ok"
    );
    home.wait_for_kind("attempt.cancelled", 1, T);
    std::thread::sleep(Duration::from_millis(300));
    assert_eq!(terminals(&home), 1);
    assert_eq!(count(&home, "attempt.settled"), 0);
    let conn = rusqlite::Connection::open(home.db()).unwrap();
    let answers: i64 = conn
        .query_row("SELECT COUNT(*) FROM answers", [], |r| r.get(0))
        .unwrap();
    assert_eq!(answers, 0, "a cancelled attempt keeps no settled answer");
}

#[test]
fn a_cancel_after_settlement_is_idle_and_changes_nothing() {
    let fixture = FixtureProvider::start().unwrap();
    let home = Home::with_fixture(&fixture);
    let _d = home.start_daemon();
    let mut c = Client::connect(&home);
    let s = c.open();
    c.submit("as", &s, "quick #words=2");
    c.watch_until(&s, 0, T, is_terminal);
    let r = c.call(json!({"type": "cancel", "session": s}));
    assert_eq!(r["code"], "idle");
    assert_eq!(count(&home, "attempt.settled"), 1);
    assert_eq!(count(&home, "attempt.cancelled"), 0);
}

#[test]
fn a_cancel_targets_the_attempt_it_marked() {
    // Attempt 1 streams; a cancel marks it. Attempt 2 (a retry) then runs to
    // the end without being cancelled by that earlier signal.
    let fixture = FixtureProvider::start().unwrap();
    let home = Home::with_fixture(&fixture);
    let _d = home.start_daemon();
    let mut c = Client::connect(&home);
    let s = c.open();
    c.submit("t1", &s, "first #words=200 #delay=20");
    wait_text(&mut c, &s, "word2");
    assert_eq!(
        c.call(json!({"type": "cancel", "session": s}))["type"],
        "ok"
    );
    home.wait_for_kind("attempt.cancelled", 1, T);
    let r = c.call(json!({"type": "retry", "command_id": "t1-r", "session": s, "turn": 1}));
    assert_eq!(r["attempt"], 2);
    let mut w = Client::connect(&home);
    let ev = w.watch_until(&s, 0, Duration::from_secs(30), |e| {
        is_terminal(e) && e["attempt"] == 2
    });
    assert_eq!(ev.last().unwrap()["kind"], "attempt.settled");
    assert_eq!(count(&home, "attempt.cancelled"), 1);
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
fn an_acknowledged_cancel_survives_a_crash_before_the_attempt_starts() {
    let fixture = FixtureProvider::start().unwrap();
    let home = Home::with_fixture(&fixture);
    // Hold every attempt back before it is committed as started.
    let d = home.start_daemon_env(&[("SMIDDY_TEST_HOOKS", "begin_delay_ms=5000")]);
    let mut c = Client::connect(&home);
    let s = c.open();
    assert_eq!(c.submit("cc", &s, "never #words=2")["type"], "admitted");
    assert_eq!(
        c.call(json!({"type": "cancel", "session": s}))["type"],
        "ok"
    );
    // The daemon dies before the attempt could start.
    // SIGKILL through the held Child, then reap it.
    drop(d);
    let _d = home.start_daemon();
    home.wait_for_kind("attempt.cancelled", 1, T);
    std::thread::sleep(Duration::from_millis(300));
    assert_eq!(count(&home, "attempt.started"), 0);
    assert!(
        fixture.requests().is_empty(),
        "the cancelled turn never ran"
    );
}

#[test]
fn a_failed_terminal_write_faults_the_daemon_instead_of_leaving_a_stuck_turn() {
    let fixture = FixtureProvider::start().unwrap();
    let home = Home::with_fixture(&fixture);
    let d = home.start_daemon_env(&[("SMIDDY_TEST_HOOKS", "fail_terminal")]);
    let mut c = Client::connect(&home);
    let s = c.open();
    c.submit("t1", &s, "end me #words=2");
    // The end of the attempt cannot be recorded: new work is refused with a
    // storage error rather than an unexplained "busy".
    let deadline = std::time::Instant::now() + T;
    let r = loop {
        let r = c.submit("t2", &s, "next");
        if r["code"] == "storage" || std::time::Instant::now() > deadline {
            break r;
        }
        std::thread::sleep(Duration::from_millis(20));
    };
    assert_eq!(r["code"], "storage", "{r}");
    // A restart recovers from the log: the attempt is interrupted, the
    // session usable again.
    // SIGKILL through the held Child, then reap it.
    drop(d);
    let _d = home.start_daemon();
    home.wait_for_kind("attempt.interrupted", 1, T);
    let mut c = Client::connect(&home);
    assert_eq!(c.submit("t3", &s, "again #words=1")["type"], "admitted");
}

#[test]
fn sigkill_mid_stream_then_restart_marks_interrupted_without_retry() {
    let fixture = FixtureProvider::start().unwrap();
    let home = Home::with_fixture(&fixture);
    let d = home.start_daemon();
    let mut c = Client::connect(&home);
    let s = c.open();
    c.submit("x1", &s, "crash #words=300 #delay=10");
    wait_text(&mut c, &s, "word4");
    drop(c);
    // Capture what was committed before the kill.
    let before: Vec<Value> = home.events();
    let seq_before = before.last().unwrap()["seq"].as_i64().unwrap();
    // SIGKILL through the held Child, then reap it.
    drop(d);
    // Every row committed before the kill survives it, unchanged.
    let after_kill = home.events();
    assert!(after_kill.len() >= before.len());
    assert_eq!(&after_kill[..before.len()], &before[..]);
    let prefix_before = frames_text(&after_kill);
    let seq_killed = after_kill.last().unwrap()["seq"].as_i64().unwrap();
    assert!(seq_killed >= seq_before);

    let _d = home.start_daemon();
    home.wait_for_kind("attempt.interrupted", 1, T);
    // No silent retry: give the daemon time, then check nothing new started.
    std::thread::sleep(Duration::from_millis(500));
    let events = home.events();
    assert_eq!(&events[..after_kill.len()], &after_kill[..]);
    let after: Vec<&str> = events[after_kill.len()..]
        .iter()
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

    c.watch_until(&s, seq_killed, Duration::from_secs(30), |e| {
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
    // A crash between admission and attempt start: the hook holds the
    // attempt back, the kill lands in that window, the restart runs it.
    let fixture = FixtureProvider::start().unwrap();
    let home = Home::with_fixture(&fixture);
    let d = home.start_daemon_env(&[("SMIDDY_TEST_HOOKS", "begin_delay_ms=5000")]);
    let mut c = Client::connect(&home);
    let s = c.open();
    assert_eq!(c.submit("pre", &s, "queued #words=2")["type"], "admitted");
    drop(c);
    // SIGKILL through the held Child, then reap it.
    drop(d);
    assert_eq!(count(&home, "attempt.started"), 0);
    let _d = home.start_daemon();
    home.wait_for_kind("attempt.settled", 1, T);
    assert_eq!(fixture.requests().len(), 1);
    assert_eq!(count(&home, "attempt.interrupted"), 0);
}
