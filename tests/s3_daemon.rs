//! S3 daemon behaviour behind the Workspace: watch ids stay bound to their
//! watch, a sessions watch from 0 pages its scan, the default replay target
//! follows turns (not creation or reading), a new session answers with the
//! high water of its own commit, cancel of a named attempt never hits a
//! newer one, and needs-you lasts until a reply settles, across a restart.

mod common;

use common::*;
use serde_json::{json, Value};
use smiddy::dev::FixtureProvider;
use smiddy::protocol::SessionSummary;
use std::io::{BufRead, BufReader, Write};
use std::os::unix::net::UnixStream;
use std::path::{Path, PathBuf};
use std::time::{Duration, Instant};

const T: Duration = Duration::from_secs(20);

/// A raw connection that sends requests with ids the test chooses.
struct Raw {
    stream: UnixStream,
    reader: BufReader<UnixStream>,
}

impl Raw {
    fn connect(home: &Home) -> Raw {
        let stream = UnixStream::connect(home.socket()).unwrap();
        stream.set_read_timeout(Some(T)).unwrap();
        let reader = BufReader::new(stream.try_clone().unwrap());
        let mut r = Raw { stream, reader };
        let id = 1_000_000;
        r.send(
            id,
            json!({"type": "hello", "protocol": smiddy::protocol::PROTOCOL, "build": "test"}),
        );
        assert_eq!(r.until(id)["type"], "hello");
        r
    }

    fn send(&mut self, id: u64, mut body: Value) {
        body["id"] = json!(id);
        let mut line = body.to_string().into_bytes();
        line.push(b'\n');
        self.stream.write_all(&line).unwrap();
    }

    fn read(&mut self) -> Value {
        let mut line = String::new();
        let n = self.reader.read_line(&mut line).expect("read from daemon");
        assert!(n > 0, "daemon closed the connection");
        serde_json::from_str(&line).unwrap()
    }

    /// The first message answering `id`; `others` gets every other one.
    fn until_with(&mut self, id: u64, others: &mut Vec<Value>) -> Value {
        let deadline = Instant::now() + T;
        loop {
            assert!(Instant::now() < deadline, "no answer to {id}");
            let r = self.read();
            if r["re"] == json!(id) {
                return r;
            }
            others.push(r);
        }
    }

    fn until(&mut self, id: u64) -> Value {
        self.until_with(id, &mut Vec::new())
    }
}

fn gate_dir(home: &Home) -> PathBuf {
    let dir = home.path.join("gate");
    std::fs::create_dir_all(&dir).unwrap();
    dir
}

fn wait_file(p: &Path) {
    let deadline = Instant::now() + T;
    while !p.exists() {
        assert!(Instant::now() < deadline, "{} never appeared", p.display());
        std::thread::sleep(Duration::from_millis(2));
    }
}

fn new_session(c: &mut Client) -> (String, i64) {
    let r = c.call(json!({"type": "open", "new": true}));
    assert_eq!(r["type"], "session", "{r}");
    (
        r["session"].as_str().unwrap().to_string(),
        r["high_water"].as_i64().unwrap(),
    )
}

fn summary_of(c: &mut Client, s: &str) -> SessionSummary {
    let r = c.call(json!({"type": "sessions"}));
    assert_eq!(r["type"], "sessions", "{r}");
    let list: Vec<SessionSummary> = serde_json::from_value(r["sessions"].clone()).unwrap();
    list.into_iter()
        .find(|x| x.session == s)
        .unwrap_or_else(|| panic!("no summary for {s}"))
}

fn run_turn(c: &mut Client, cmd: &str, s: &str, text: &str) -> Value {
    let r = c.submit(cmd, s, text);
    assert_eq!(r["type"], "admitted", "{r}");
    let turn = r["turn"].clone();
    let events = c.watch_until(s, 0, T, |e| is_terminal(e) && e["turn"] == turn);
    events.last().unwrap().clone()
}

/// Submit a hanging reply and wait until it streams.
fn start_hanging(c: &mut Client, cmd: &str, s: &str) -> Value {
    let r = c.submit(cmd, s, "hold #hang");
    assert_eq!(r["type"], "admitted", "{r}");
    let (turn, attempt) = (r["turn"].clone(), r["attempt"].clone());
    c.watch_until(s, 0, T, |e| {
        e["kind"] == "stream.frame" && e["turn"] == turn && e["attempt"] == attempt
    });
    r
}

#[test]
fn a_live_watch_id_cannot_be_reused_by_either_watch_type() {
    let fixture = FixtureProvider::start().unwrap();
    let home = Home::with_fixture(&fixture);
    let gate = gate_dir(&home);
    let hooks = format!("gate={}", gate.display());
    let _d = home.start_daemon_env(&[("SMIDDY_TEST_HOOKS", &hooks)]);
    let mut c = Client::connect(&home);
    let (s, h) = new_session(&mut c);

    let mut w = Raw::connect(&home);
    w.send(5, json!({"type": "watch_sessions", "after": h}));
    w.send(
        6,
        json!({"type": "watch", "session": s, "after": 0, "filter": "summary"}),
    );
    for (id, body) in [
        (5, json!({"type": "watch_sessions", "after": h})),
        (5, json!({"type": "watch", "session": s, "after": 0})),
        (6, json!({"type": "watch", "session": s, "after": 0})),
        (6, json!({"type": "watch_sessions", "after": h})),
    ] {
        w.send(id, body.clone());
        // The refusal is the first answer to `id` that is not the live
        // watch's own output.
        let deadline = Instant::now() + T;
        loop {
            assert!(Instant::now() < deadline, "no refusal for {body}");
            let r = w.until(id);
            if r["type"] == "error" {
                assert_eq!(r["code"], "duplicate", "{r}");
                break;
            }
            assert!(
                matches!(r["type"].as_str(), Some("sessions" | "event")),
                "{r}"
            );
        }
    }

    // The original watches still run and end with one unwatch each.
    run_turn(&mut c, "d1", &s, "go #words=1");
    let deadline = Instant::now() + T;
    loop {
        assert!(Instant::now() < deadline, "the sessions watch went quiet");
        let r = w.until(5);
        if r["type"] == "sessions" && r["sessions"][0]["status"] == "done" {
            break;
        }
    }
    for id in [5u64, 6] {
        w.send(100 + id, json!({"type": "unwatch", "watch": id}));
        assert_eq!(w.until(100 + id)["type"], "ok");
        w.send(200 + id, json!({"type": "unwatch", "watch": id}));
        assert_eq!(
            w.until(200 + id)["code"],
            "not_found",
            "a second watch under {id}"
        );
    }
    // Once ended, the id can start a watch again.
    w.send(5, json!({"type": "watch_sessions", "after": 0}));
    assert_eq!(w.until(5)["type"], "sessions");

    // A disconnect ends the connection's task, its watches with it.
    let closed = gate.join("conn_closed.reached");
    let _ = std::fs::remove_file(&closed);
    drop(w);
    wait_file(&closed);
    let mut again = Raw::connect(&home);
    again.send(5, json!({"type": "watch_sessions", "after": 0}));
    assert_eq!(again.until(5)["type"], "sessions");
}

#[test]
fn a_sessions_watch_from_zero_pages_its_scan() {
    let home = Home::new();
    let _d = home.start_daemon();
    let mut c = Client::connect(&home);
    // More creation events than one scan page (256 events).
    let n = 600;
    let mut ids = std::collections::BTreeSet::new();
    for _ in 0..n {
        ids.insert(new_session(&mut c).0);
    }
    let mut w = Raw::connect(&home);
    w.send(7, json!({"type": "watch_sessions", "after": 0}));
    let mut got = std::collections::BTreeSet::new();
    let mut messages = 0;
    while got.len() < n {
        assert!(messages < n, "too many messages");
        let r = w.until(7);
        assert_eq!(r["type"], "sessions", "{r}");
        let page = r["sessions"].as_array().unwrap();
        assert!(page.len() <= 256, "an unbounded page of {}", page.len());
        got.extend(
            page.iter()
                .map(|s| s["session"].as_str().unwrap().to_string()),
        );
        messages += 1;
    }
    assert_eq!(got, ids);
    assert!(messages >= 3, "{messages} messages for {n} sessions");
}

#[test]
fn a_sessions_watch_round_ends_with_a_final_page_when_only_frames_follow() {
    let fixture = FixtureProvider::start().unwrap();
    let home = Home::with_fixture(&fixture);
    let gate = gate_dir(&home);
    let hooks = format!("gate={}", gate.display());
    let _d = home.start_daemon_env(&[("SMIDDY_TEST_HOOKS", &hooks)]);
    let mut c = Client::connect(&home);
    let (s, _) = new_session(&mut c);
    for _ in 0..260 {
        new_session(&mut c);
    }
    // One frame commits, the next is held: the log ends in a frame and
    // stays as it is until the guard releases the stream.
    std::fs::write(gate.join("frame.hold"), b"").unwrap();
    let _open = FrameGate(gate.clone());
    let r = c.submit("p1", &s, "hold #hang");
    assert_eq!(r["type"], "admitted", "{r}");
    let reached = gate.join("frame.reached");
    wait_file(&reached);
    std::fs::remove_file(&reached).unwrap();
    std::fs::write(gate.join("frame.release"), b"").unwrap();
    wait_file(&reached);
    let events = home.events();
    let through = events.last().unwrap()["seq"].as_i64().unwrap();
    let lifecycle: Vec<i64> = events
        .iter()
        .filter(|e| e["kind"] != "stream.frame")
        .map(|e| e["seq"].as_i64().unwrap())
        .collect();
    assert!(events.last().unwrap()["kind"] == "stream.frame");
    // Exactly one scan page of lifecycle events after the cursor.
    let after = lifecycle[lifecycle.len() - 1 - smiddy::store::CHANGES_PAGE as usize];

    let idle = gate.join("sessions_idle.reached");
    let _ = std::fs::remove_file(&idle);
    let mut w = Raw::connect(&home);
    w.send(7, json!({"type": "watch_sessions", "after": after}));
    wait_file(&idle);
    // Everything the round sent is queued before this answer.
    let mut pages = Vec::new();
    w.send(8, json!({"type": "status"}));
    w.until_with(8, &mut pages);
    let pages: Vec<&Value> = pages.iter().filter(|p| p["re"] == 7).collect();
    assert!(!pages.is_empty());
    for p in &pages {
        assert_eq!(p["type"], "sessions", "{p}");
        assert!(p["high_water"].as_i64().unwrap() <= through, "{p}");
    }
    let last = pages.last().unwrap();
    assert_eq!(last["more"], false, "a page promised another: {last}");
    assert_eq!(last["high_water"], through, "{last}");
}

/// Opens the stepped `frame` barrier for good however the test ends.
struct FrameGate(PathBuf);

impl Drop for FrameGate {
    fn drop(&mut self) {
        let _ = std::fs::remove_file(self.0.join("frame.hold"));
        let _ = std::fs::write(self.0.join("frame.release"), b"");
    }
}

fn replay_default(home: &Home) -> String {
    let scratch = home.path.join("scratch");
    std::fs::create_dir_all(&scratch).unwrap();
    let mut cmd = home.command_with("replay");
    cmd.args(["--speed", "50"])
        .env("SMIDDY_REPLAY_SCRATCH", &scratch);
    let out = home.output_within(cmd, T);
    let text = format!(
        "{}{}",
        String::from_utf8_lossy(&out.stdout),
        String::from_utf8_lossy(&out.stderr)
    );
    assert!(out.status.success(), "{text}");
    text
}

#[test]
fn default_replay_follows_the_latest_turn_not_new_or_read_sessions() {
    let fixture = FixtureProvider::start().unwrap();
    let home = Home::with_fixture(&fixture);
    let _d = home.start_daemon();
    let mut c = Client::connect(&home);
    let (a, _) = new_session(&mut c);
    let (b, _) = new_session(&mut c);
    let older = run_turn(&mut c, "b1", &b, "older #words=2 #delay=0");
    run_turn(&mut c, "a1", &a, "latest #words=2 #delay=0");
    let want = format!("turn 1 attempt 1 of session {a}");

    // A new, empty session after the finished turn.
    new_session(&mut c);
    let text = replay_default(&home);
    assert!(text.contains(&want), "{text}");

    // Reading B's older answer.
    let r = c.call(json!({"type": "seen", "session": b, "through": older["seq"]}));
    assert_eq!(r["type"], "ok", "{r}");
    let text = replay_default(&home);
    assert!(text.contains(&want), "{text}");

    // `open` without an id is the most recent by activity or creation, and
    // reading does not redirect it either.
    let (d, _) = new_session(&mut c);
    let r = c
        .call(json!({"type": "seen", "session": b, "through": older["seq"].as_i64().unwrap() + 1}));
    assert_eq!(r["type"], "ok", "{r}");
    assert_eq!(c.open(), d);
}

/// Releases a held barrier however the test ends.
struct Release(PathBuf);

impl Drop for Release {
    fn drop(&mut self) {
        let _ = std::fs::write(&self.0, b"");
    }
}

#[test]
fn a_new_session_answers_with_the_high_water_of_its_creation() {
    let home = Home::new();
    let gate = gate_dir(&home);
    let hooks = format!("gate={}", gate.display());
    let _d = home.start_daemon_env(&[("SMIDDY_TEST_HOOKS", &hooks)]);
    let mut c = Client::connect(&home);
    let (other, _) = new_session(&mut c);

    // The creation commits, then waits before its answer while another
    // write commits after it.
    std::fs::write(gate.join("open_committed.hold"), b"").unwrap();
    let release = Release(gate.join("open_committed.release"));
    let mut w = Raw::connect(&home);
    w.send(9, json!({"type": "open", "new": true}));
    wait_file(&gate.join("open_committed.reached"));
    let r = c.call(json!({"type": "seen", "session": other, "through": i64::MAX}));
    assert_eq!(r["type"], "ok", "{r}");
    drop(release);
    let r = w.until(9);
    assert_eq!(r["type"], "session", "{r}");

    let events = home.events();
    let created = events
        .iter()
        .find(|e| e["kind"] == "session.created" && e["session"] == r["session"])
        .expect("a session.created event");
    let later = events
        .iter()
        .find(|e| e["kind"] == "session.seen" && e["session"] == json!(other))
        .expect("the later write");
    assert!(later["seq"].as_i64() > created["seq"].as_i64());
    assert_eq!(r["high_water"], created["seq"], "{r} {created}");
}

#[test]
fn a_protocol_4_hello_is_refused() {
    let home = Home::new();
    let _d = home.start_daemon();
    let mut c = Client::try_connect(&home).unwrap();
    let r = c.call(json!({"type": "hello", "protocol": 4, "build": "round-1"}));
    assert_eq!(r["code"], "incompatible", "{r}");
    assert!(
        r["message"]
            .as_str()
            .is_some_and(|m| m.contains("protocol 5") && m.contains("sent 4")),
        "{r}"
    );
}

#[test]
fn cancel_of_a_named_attempt_never_cancels_a_newer_one() {
    let fixture = FixtureProvider::start().unwrap();
    let home = Home::with_fixture(&fixture);
    let _d = home.start_daemon();
    let mut c = Client::connect(&home);
    let mut c2 = Client::connect(&home);
    let (s, _) = new_session(&mut c);

    // Turn 1 ends; turn 2 runs.
    start_hanging(&mut c, "k1", &s);
    assert_eq!(
        c2.call(json!({"type": "cancel", "session": s}))["type"],
        "cancelled"
    );
    c.watch_until(&s, 0, T, |e| {
        e["kind"] == "attempt.cancelled" && e["turn"] == 1
    });
    start_hanging(&mut c, "k2", &s);
    let r = c2.call(json!({"type": "cancel", "session": s, "turn": 1, "attempt": 1}));
    assert_eq!(
        (r["type"].as_str(), r["code"].as_str()),
        (Some("error"), Some("stale")),
        "{r}"
    );
    assert_eq!(summary_of(&mut c2, &s).status, "running");

    // The named attempt itself is cancelled.
    let r = c2.call(json!({"type": "cancel", "session": s, "turn": 2, "attempt": 1}));
    assert_eq!(r["type"], "cancelled", "{r}");
    assert_eq!(r["cancelled"][0]["turn"], 2);
    c.watch_until(&s, 0, T, |e| {
        e["kind"] == "attempt.cancelled" && e["turn"] == 2
    });

    // A retry is a newer attempt of the same turn.
    let r = c.call(json!({"type": "retry", "command_id": "k2r", "session": s, "turn": 2}));
    assert_eq!(r["type"], "admitted", "{r}");
    c.watch_until(&s, 0, T, |e| {
        e["kind"] == "stream.frame" && e["turn"] == 2 && e["attempt"] == 2
    });
    let r = c2.call(json!({"type": "cancel", "session": s, "turn": 2, "attempt": 1}));
    assert_eq!(r["code"], "stale", "{r}");
    assert_eq!(summary_of(&mut c2, &s).status, "running");
    let r = c2.call(json!({"type": "cancel", "session": s, "turn": 2, "attempt": 2}));
    assert_eq!(r["type"], "cancelled", "{r}");
    // Half a name is refused.
    for half in [json!({"turn": 2}), json!({"attempt": 2})] {
        let mut body = json!({"type": "cancel", "session": s});
        body.as_object_mut()
            .unwrap()
            .extend(half.as_object().unwrap().clone());
        let r = c2.call(body);
        assert_eq!(r["code"], "invalid", "{half}: {r}");
    }
}

#[test]
fn an_interruption_needs_you_after_a_restart_until_a_reply_settles() {
    let fixture = FixtureProvider::start().unwrap();
    let home = Home::with_fixture(&fixture);
    let d = home.start_daemon();
    let mut c = Client::connect(&home);
    let (s, _) = new_session(&mut c);
    start_hanging(&mut c, "i1", &s);
    drop(c);
    // Our own Child, killed through its handle mid-reply.
    drop(d);
    let _d = home.start_daemon();
    let mut c = Client::connect(&home);
    let sum = summary_of(&mut c, &s);
    assert_eq!(sum.status, "interrupted", "{sum:?}");
    assert!(
        sum.needs_you
            .as_deref()
            .is_some_and(|n| n.contains("daemon stopped")),
        "{sum:?}"
    );

    // A new turn running, then cancelled, leaves it.
    start_hanging(&mut c, "i2", &s);
    assert!(
        summary_of(&mut c, &s).needs_you.is_some(),
        "a running turn cleared it"
    );
    let mut c2 = Client::connect(&home);
    assert_eq!(
        c2.call(json!({"type": "cancel", "session": s}))["type"],
        "cancelled"
    );
    c.watch_until(&s, 0, T, |e| {
        e["kind"] == "attempt.cancelled" && e["turn"] == 2
    });
    assert!(
        summary_of(&mut c, &s).needs_you.is_some(),
        "a cancel cleared it"
    );

    // A settled reply clears it.
    run_turn(&mut c, "i3", &s, "fine #words=1");
    assert!(summary_of(&mut c, &s).needs_you.is_none());
}

#[test]
fn an_unread_answer_and_an_interruption_are_both_reported_after_a_restart() {
    let fixture = FixtureProvider::start().unwrap();
    let home = Home::with_fixture(&fixture);
    let d = home.start_daemon();
    let mut c = Client::connect(&home);
    let (s, _) = new_session(&mut c);
    // An answer nobody has seen, then a reply cut off by the daemon going.
    let end = run_turn(&mut c, "u1", &s, "first #words=2");
    let answer = end["seq"].as_i64().unwrap();
    start_hanging(&mut c, "u2", &s);
    drop(c);
    drop(d);
    let _d = home.start_daemon();
    let mut c = Client::connect(&home);
    let sum = summary_of(&mut c, &s);
    assert!(sum.unread(), "{sum:?}");
    assert!(sum.needs_you.is_some(), "{sum:?}");
    assert_eq!(sum.answer_seq, answer);
    // Reading the answer leaves only needs-you.
    let r = c.call(json!({"type": "seen", "session": s, "through": answer}));
    assert_eq!(r["type"], "ok", "{r}");
    let sum = summary_of(&mut c, &s);
    assert!(!sum.unread(), "{sum:?}");
    assert!(sum.needs_you.is_some(), "{sum:?}");
}
