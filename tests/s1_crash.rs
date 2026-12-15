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
    assert!(answers.iter().any(|a| a == "cancelled"), "{answers:?}");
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
        "cancelled"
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
fn a_cancel_acknowledged_mid_stream_survives_a_crash_before_its_terminal_commit() {
    // The cancel is acknowledged ("cancelled") while the attempt's end is
    // held back; the daemon dies before recording it. After restart the
    // attempt is cancelled, as the client was told, not interrupted.
    let fixture = FixtureProvider::start().unwrap();
    let home = Home::with_fixture(&fixture);
    let d = home.start_daemon_env(&[("SMIDDY_TEST_HOOKS", "terminal_delay_ms=5000")]);
    let mut c = Client::connect(&home);
    let s = c.open();
    c.submit("cx", &s, "long #words=200 #delay=20");
    wait_text(&mut c, &s, "word2");
    assert_eq!(
        c.call(json!({"type": "cancel", "session": s}))["type"],
        "cancelled"
    );
    // SIGKILL through the held Child, then reap it.
    drop(d);
    assert_eq!(count(&home, "attempt.cancelled"), 0, "not recorded yet");
    let _d = home.start_daemon();
    home.wait_for_kind("attempt.cancelled", 1, T);
    assert_eq!(count(&home, "attempt.interrupted"), 0);
    assert_eq!(terminals(&home), 1);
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

/// A directory for the daemon's `gate` hook, holding at `points`.
fn gate_dir(home: &Home, points: &[&str]) -> std::path::PathBuf {
    let dir = home.path.join("gate");
    std::fs::create_dir(&dir).unwrap();
    for p in points {
        std::fs::write(dir.join(format!("{p}.hold")), b"").unwrap();
    }
    dir
}

fn wait_reached(dir: &std::path::Path, point: &str) {
    let deadline = std::time::Instant::now() + T;
    while !dir.join(format!("{point}.reached")).exists() {
        assert!(std::time::Instant::now() < deadline, "{point} not reached");
        std::thread::sleep(Duration::from_millis(5));
    }
}

fn release(dir: &std::path::Path, point: &str) {
    std::fs::write(dir.join(format!("{point}.release")), b"").unwrap();
}

#[test]
fn a_held_cancel_signal_never_reaches_a_newer_retry() {
    // The cancel of attempt 1 is recorded and its signal held at a barrier.
    // Attempt 1 ends on its own (recorded as cancelled, since the cancel is
    // durable), a retry registers attempt 2, and only then is the held
    // signal released. It must not cancel attempt 2.
    let fixture = FixtureProvider::start().unwrap();
    let home = Home::with_fixture(&fixture);
    let gate = gate_dir(&home, &["cancel_signal"]);
    let hooks = format!("gate={}", gate.display());
    let _d = home.start_daemon_env(&[("SMIDDY_TEST_HOOKS", hooks.as_str())]);
    let mut c = Client::connect(&home);
    let s = c.open();
    c.submit("t1", &s, "first #words=10 #delay=50");
    wait_text(&mut c, &s, "word1");
    let canceller = {
        let home_path = home.path.clone();
        let s = s.clone();
        std::thread::spawn(move || {
            let mut c2 = Client::connect_path(&home_path);
            c2.call(json!({"type": "cancel", "session": s}))
        })
    };
    wait_reached(&gate, "cancel_signal");
    home.wait_for_kind("attempt.cancelled", 1, T);
    // A fresh connection: `c` still carries its watch.
    let mut r2 = Client::connect(&home);
    let r = r2.call(json!({"type": "retry", "command_id": "t1-r", "session": s, "turn": 1}));
    assert_eq!(r["attempt"], 2, "{r}");
    // Attempt 2 is registered and running when the old signal goes out.
    home.wait_for_kind("attempt.started", 2, T);
    release(&gate, "cancel_signal");
    assert_eq!(canceller.join().unwrap()["type"], "cancelled");
    let mut w = Client::connect(&home);
    let ev = w.watch_until(&s, 0, Duration::from_secs(30), |e| {
        is_terminal(e) && e["attempt"] == 2
    });
    assert_eq!(ev.last().unwrap()["kind"], "attempt.settled");
    assert_eq!(count(&home, "attempt.cancelled"), 1);
}

#[test]
fn stop_waits_for_an_admission_already_past_the_gate() {
    // A submit passes the admission gate and is held at a barrier before it
    // is written. Stop is sent while it is held. The daemon must not exit
    // under it: once released, the prompt is admitted, its reply runs to
    // the end, then the daemon exits. The refusal for a new client in that
    // window still names `smiddy cancel`.
    let fixture = FixtureProvider::start().unwrap();
    let home = Home::with_fixture(&fixture);
    let gate = gate_dir(&home, &["admission"]);
    let hooks = format!("gate={}", gate.display());
    let mut d = home.start_daemon_env(&[("SMIDDY_TEST_HOOKS", hooks.as_str())]);
    let mut c = Client::connect(&home);
    let s = c.open();
    let submitter = {
        let home_path = home.path.clone();
        let s = s.clone();
        std::thread::spawn(move || {
            let mut c2 = Client::connect_path(&home_path);
            c2.submit("late", &s, "late #words=3")
        })
    };
    wait_reached(&gate, "admission");
    assert_eq!(c.call(json!({"type": "stop"}))["type"], "stopping");
    let mut fresh = Client::connect(&home);
    let r = fresh.call(json!({"type": "open"}));
    assert_eq!(r["code"], "stopping", "{r}");
    assert!(
        r["message"].as_str().unwrap().contains("smiddy cancel"),
        "{r}"
    );
    assert!(r["message"].as_str().unwrap().contains("starting"), "{r}");
    std::thread::sleep(Duration::from_millis(200));
    assert!(
        d.0.try_wait().unwrap().is_none(),
        "exited under an admission"
    );
    release(&gate, "admission");
    let r = submitter.join().unwrap();
    assert_eq!(r["type"], "admitted", "{r}");
    let deadline = std::time::Instant::now() + T;
    while d.0.try_wait().unwrap().is_none() {
        assert!(std::time::Instant::now() < deadline, "daemon did not exit");
        std::thread::sleep(Duration::from_millis(10));
    }
    let kinds = home.kinds();
    assert!(kinds.iter().any(|k| k == "attempt.settled"), "{kinds:?}");
    assert!(
        !kinds.iter().any(|k| k == "attempt.interrupted"),
        "{kinds:?}"
    );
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
        "cancelled"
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
