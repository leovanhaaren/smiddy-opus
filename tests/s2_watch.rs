//! S2.5: events-after/watch. A snapshot carries summaries consistent with a
//! high-water seq H; a watch scans after H on hints, heartbeat and
//! reconnect; each watch has its own filter and cursor; the client
//! deduplicates by address; a slow client is disconnected but never loses a
//! committed event; summaries carry no trace, trace pages come only when a
//! turn is opened. Timing-sensitive steps use the daemon's test hooks.

mod common;

use common::*;
use serde_json::{json, Value};
use smiddy::client::app::App;
use smiddy::protocol::TurnSummary;
use smiddy::store::Event;
use std::io::{BufRead, BufReader, Write};
use std::os::unix::net::UnixStream;
use std::path::{Path, PathBuf};
use std::time::{Duration, Instant};

const T: Duration = Duration::from_secs(20);

fn to_event(v: &Value) -> Event {
    serde_json::from_value(v.clone()).unwrap()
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

/// Committed events of a session, in order.
fn committed(home: &Home, s: &str) -> Vec<Value> {
    home.events()
        .into_iter()
        .filter(|e| e["session"] == s)
        .collect()
}

/// What a transcript of `turn` shows, rebuilt from the log alone.
fn reply_in_log(events: &[Value], turn: i64) -> String {
    frames_text(
        &events
            .iter()
            .filter(|e| e["turn"] == turn)
            .cloned()
            .collect::<Vec<_>>(),
    )
}

#[test]
fn snapshots_at_controlled_frame_boundaries_rebuild_the_transcript_exactly() {
    let fixture = FixtureProvider::start().unwrap();
    let home = Home::with_fixture(&fixture);
    let gate = gate_dir(&home);
    let hooks = format!("gate={}", gate.display());
    let _d = home.start_daemon_env(&[("SMIDDY_TEST_HOOKS", hooks.as_str())]);
    let mut c = Client::connect(&home);
    let s = c.open();
    c.submit("c0", &s, "earlier #words=5 #delay=0");
    c.watch_until(&s, 0, T, is_terminal);
    let mut c = Client::connect(&home);

    // Hold the second reply at every frame; take a snapshot at each hold.
    std::fs::write(gate.join("frame.hold"), b"").unwrap();
    c.submit("c1", &s, "now #groups=2.2.2.2.2.2 #gap=40");
    let mut snapshots = Vec::new();
    for _ in 0..6 {
        wait_file(&gate.join("frame.reached"));
        let mut sc = Client::connect(&home);
        let snap = sc.call(json!({"type": "snapshot", "session": s}));
        assert_eq!(snap["type"], "snapshot", "{snap}");
        assert!(!snap.to_string().contains("stream.frame"), "summaries only");
        // An all-events watch after this snapshot's H, opened mid-stream
        // on the same connection, as the client does.
        let h = snap["high_water"].as_i64().unwrap();
        let id = sc.send(json!({"type": "watch", "session": s, "after": h}));
        snapshots.push((snap, committed(&home, &s), sc, id));
        std::fs::remove_file(gate.join("frame.reached")).unwrap();
        std::fs::write(gate.join("frame.release"), b"").unwrap();
    }
    std::fs::remove_file(gate.join("frame.hold")).unwrap();
    std::fs::write(gate.join("frame.release"), b"").unwrap();
    c.watch_until(&s, 0, T, |e| is_terminal(e) && e["turn"] == 2);
    let all = committed(&home, &s);

    let mut partials = 0;
    for (snap, log, mut sc, id) in snapshots {
        let h = snap["high_water"].as_i64().unwrap();
        let turns: Vec<TurnSummary> = serde_json::from_value(snap["turns"].clone()).unwrap();
        // Consistent with H: what the log held up to H, exactly.
        let upto: Vec<Value> = log
            .iter()
            .filter(|e| e["seq"].as_i64().unwrap() <= h)
            .cloned()
            .collect();
        assert_eq!(turns.len(), 2);
        assert_eq!(
            turns[1].reply,
            reply_in_log(&upto, 2),
            "partial reply at H={h}"
        );
        if !turns[1].reply.is_empty() && turns[1].status == "running" {
            partials += 1;
        }
        // What the watch delivered: exactly the committed suffix after H,
        // in order, and with it the transcript is complete.
        let want: Vec<i64> = all
            .iter()
            .map(|e| e["seq"].as_i64().unwrap())
            .filter(|q| *q > h)
            .collect();
        let mut got: Vec<Value> = Vec::new();
        let deadline = Instant::now() + T;
        while got.len() < want.len() {
            assert!(
                Instant::now() < deadline,
                "watch after {h}: {} of {}",
                got.len(),
                want.len()
            );
            let r = sc.read();
            if r["re"] == json!(id) && r["type"] == "event" {
                got.push(r["event"].clone());
            }
        }
        let got_seqs: Vec<i64> = got.iter().map(|e| e["seq"].as_i64().unwrap()).collect();
        assert_eq!(got_seqs, want, "the watch after H={h}");
        let mut app = App::new();
        app.session = Some(s.clone());
        app.apply_snapshot(h, turns);
        for e in &got {
            app.apply(&to_event(e));
        }
        assert_eq!(app.turns[0].reply, reply_in_log(&all, 1));
        assert_eq!(app.turns[1].reply, reply_in_log(&all, 2));
    }
    assert!(partials >= 3, "several snapshots mid-stream: {partials}");
}

#[test]
fn snapshots_page_back_through_a_history_larger_than_one_message() {
    let fixture = FixtureProvider::start().unwrap();
    let home = Home::with_fixture(&fixture);
    let _d = home.start_daemon();
    let mut c = Client::connect(&home);
    let s = c.open();
    // About 1.2 MB per turn: a 2 MiB page holds one.
    for i in 0..4 {
        c.submit(&format!("c{i}"), &s, "big #big=1200000");
        c.watch_until(&s, 0, Duration::from_secs(60), |e| {
            is_terminal(e) && e["turn"] == i + 1
        });
        c = Client::connect(&home);
    }
    let mut turns_seen = Vec::new();
    let mut before: Option<i64> = None;
    loop {
        let snap = c.call(json!({"type": "snapshot", "session": s, "before": before}));
        assert_eq!(snap["type"], "snapshot", "{}", &snap.to_string()[..200]);
        assert!(snap.to_string().len() < 4 << 20, "within one message");
        let turns: Vec<TurnSummary> = serde_json::from_value(snap["turns"].clone()).unwrap();
        assert!(!turns.is_empty());
        for t in turns.iter().rev() {
            assert_eq!(t.reply.len(), 1_200_000, "turn {} whole", t.turn);
            turns_seen.push(t.turn);
        }
        if !snap["more"].as_bool().unwrap() {
            break;
        }
        before = Some(turns[0].turn);
    }
    assert_eq!(turns_seen, vec![4, 3, 2, 1], "every turn, none lost");

    // A session id that the daemon never wrote is refused, not echoed.
    let r = c.call(json!({"type": "snapshot", "session": "x".repeat(4 << 19)}));
    assert_eq!(r["code"], "invalid");
}

#[test]
fn filtered_watches_resume_from_their_own_cursors_and_the_client_dedupes() {
    let fixture = FixtureProvider::start().unwrap();
    let home = Home::with_fixture(&fixture);
    let _d = home.start_daemon();
    let mut c = Client::connect(&home);
    let s = c.open();
    c.submit("c1", &s, "two views #words=30 #delay=0");
    c.watch_until(&s, 0, T, is_terminal);
    let log = committed(&home, &s);
    let seqs = |es: &[Value]| {
        es.iter()
            .map(|e| e["seq"].as_i64().unwrap())
            .collect::<Vec<_>>()
    };

    // Two watches on one connection from different, nonzero cursors.
    let frame_at = log
        .iter()
        .position(|e| e["kind"] == "stream.frame")
        .unwrap();
    let (all_after, sum_after) = (
        log[frame_at + 2]["seq"].as_i64().unwrap(),
        log[1]["seq"].as_i64().unwrap(),
    );
    let mut w = Client::connect(&home);
    let all_id = w.send(json!({"type": "watch", "session": s, "after": all_after}));
    let sum_id =
        w.send(json!({"type": "watch", "session": s, "after": sum_after, "filter": "summary"}));
    let (mut all, mut sum) = (Vec::new(), Vec::new());
    let want_all: Vec<i64> = seqs(&log).into_iter().filter(|q| *q > all_after).collect();
    let want_sum: Vec<i64> = log
        .iter()
        .filter(|e| e["kind"] != "stream.frame" && e["seq"].as_i64().unwrap() > sum_after)
        .map(|e| e["seq"].as_i64().unwrap())
        .collect();
    let deadline = Instant::now() + T;
    while all.len() < want_all.len() || sum.len() < want_sum.len() {
        assert!(Instant::now() < deadline, "watches timed out");
        let r = w.read();
        if r["type"] != "event" {
            continue;
        }
        if r["re"] == json!(all_id) {
            all.push(r["event"].clone());
        } else if r["re"] == json!(sum_id) {
            sum.push(r["event"].clone());
        }
    }
    assert_eq!(seqs(&all), want_all);
    assert_eq!(seqs(&sum), want_sum);

    // A summary watch that ended resumes from its last delivered seq.
    let last = want_sum[0];
    let mut again = Client::connect(&home);
    let id = again.send(json!({"type": "watch", "session": s, "after": last, "filter": "summary"}));
    let mut resumed = Vec::new();
    while resumed.len() < want_sum.len() - 1 {
        let r = again.read();
        if r["re"] == json!(id) && r["type"] == "event" {
            resumed.push(r["event"].clone());
        }
    }
    assert_eq!(seqs(&resumed), want_sum[1..]);

    // A client that sees the same events twice applies them once.
    let mut app = App::new();
    app.session = Some(s.clone());
    for e in log.iter().chain(log[log.len() / 2..].iter()) {
        app.apply(&to_event(e));
    }
    assert_eq!(app.turns.len(), 1);
    assert_eq!(app.turns[0].reply, reply_in_log(&log, 1));
}

#[test]
fn heartbeat_rescans_despite_a_stream_of_ignored_hints() {
    let fixture = FixtureProvider::start().unwrap();
    let home = Home::with_fixture(&fixture);
    let gate = gate_dir(&home);
    let hooks = format!("gate={}", gate.display());
    let _d = home.start_daemon_env(&[("SMIDDY_TEST_HOOKS", hooks.as_str())]);
    let mut busy = Client::connect(&home);
    let other = busy.open();
    // The watched session: an empty one beside it (the protocol opens the
    // latest, so it is created directly).
    let s = "s-watched".to_string();
    {
        let db = rusqlite::Connection::open(home.db()).unwrap();
        db.busy_timeout(Duration::from_secs(5)).unwrap();
        db.execute(
            "INSERT INTO sessions(id, created_ms, last_seq) VALUES (?1, 0, 0)",
            [&s],
        )
        .unwrap();
    }
    let mut c = Client::connect(&home);
    // Unrelated traffic: the other session streams, so hints keep arriving
    // that this watch ignores.
    busy.submit("busy", &other, "noise #words=400 #delay=4");
    home.wait_for_kind("stream.frame", 2, T);

    let h = c.call(json!({"type": "snapshot", "session": s}))["high_water"]
        .as_i64()
        .unwrap();
    let id = c.send(json!({"type": "watch", "session": s, "after": h, "filter": "summary"}));
    // The initial scan has finished once the watch goes idle; after that,
    // only ignored hints arrive until the heartbeat.
    wait_file(&gate.join("watch_idle.reached"));

    // Commit an event from outside the daemon's writer: no hint for it.
    let db = rusqlite::Connection::open(home.db()).unwrap();
    db.busy_timeout(Duration::from_secs(5)).unwrap();
    db.execute(
        "INSERT INTO events(v, kind, ts, session, data) VALUES (1, 'test.note', 0, ?1, '{}')",
        [&s],
    )
    .unwrap();
    let note_seq: i64 = db
        .query_row(
            "SELECT MAX(seq) FROM events WHERE kind = 'test.note'",
            [],
            |r| r.get(0),
        )
        .unwrap();
    let started = Instant::now();
    loop {
        let r = c.read();
        if r["re"] == json!(id) && r["type"] == "event" {
            assert_eq!(
                r["event"]["seq"], note_seq,
                "nothing else is in this session"
            );
            break;
        }
    }
    // Ignored hints arrive every few ms; a timeout reset by each would
    // never fire while the other reply streams (about 1.6 s).
    assert!(
        started.elapsed() < Duration::from_millis(1500),
        "found by the heartbeat within its period: {:?}",
        started.elapsed()
    );
    let settled_other = home
        .events()
        .iter()
        .any(|e| e["kind"] == "attempt.settled" && e["session"] == other.as_str());
    assert!(!settled_other, "the noise was still streaming");
}

/// Read raw lines until EOF or timeout; a cut-off last line was never
/// delivered.
fn drain(stream: &UnixStream, timeout: Duration) -> (Vec<Value>, bool) {
    // macOS refuses socket options once the peer has closed; reads still
    // return what was buffered, then EOF.
    let _ = stream.set_read_timeout(Some(timeout));
    let mut r = BufReader::new(stream.try_clone().unwrap());
    let mut out = Vec::new();
    loop {
        let mut line = String::new();
        match r.read_line(&mut line) {
            Ok(0) => return (out, true),
            Ok(_) if !line.ends_with('\n') => return (out, true),
            Ok(_) => out.push(serde_json::from_str(&line).unwrap()),
            Err(_) => return (out, false),
        }
    }
}

fn wait_log(home: &Home, needle: &str) {
    let deadline = Instant::now() + T;
    loop {
        let log = std::fs::read_to_string(home.path.join("dlog")).unwrap_or_default();
        if log.contains(needle) {
            return;
        }
        assert!(
            Instant::now() < deadline,
            "log never said {needle:?}:\n{log}"
        );
        std::thread::sleep(Duration::from_millis(5));
    }
}

fn slow_daemon(home: &Home) -> Daemon {
    let gate = gate_dir(home);
    let mut cmd = home.command();
    cmd.arg("daemon")
        .env(
            "SMIDDY_TEST_HOOKS",
            format!("slow_client_ms=300,gate={}", gate.display()),
        )
        .stdin(std::process::Stdio::null())
        .stdout(std::process::Stdio::null())
        .stderr(std::fs::File::create(home.path.join("dlog")).unwrap());
    home.spawn_daemon_with(cmd)
}

#[test]
fn a_slow_client_is_disconnected_after_the_timeout_and_loses_no_committed_event() {
    let fixture = FixtureProvider::start().unwrap();
    let home = Home::with_fixture(&fixture);
    let _d = slow_daemon(&home);
    let gate = gate_dir(&home);
    let mut c = Client::connect(&home);
    let s = c.open();

    // A watcher that stops reading while large frames stream, and that also
    // sends a request while its queue is full: the request must not hold
    // the disconnect up.
    let mut slow = UnixStream::connect(home.socket()).unwrap();
    for m in [
        json!({"id": 1, "type": "hello", "protocol": smiddy::protocol::PROTOCOL, "build": "t"}),
        json!({"id": 2, "type": "watch", "session": s, "after": 0}),
    ] {
        writeln!(slow, "{m}").unwrap();
    }
    c.submit("big", &s, "flood #words=300 #pad=70000 #delay=0");
    // Once its queue is full, a request whose answer has nowhere to go.
    wait_file(&gate.join("queue_full.reached"));
    writeln!(slow, "{}", json!({"id": 3, "type": "status"})).unwrap();
    c.watch_until(&s, 0, Duration::from_secs(60), is_terminal);

    // The daemon cut it off once the timeout expired.
    wait_log(&home, "stopped reading its watch");
    let (got, closed) = drain(&slow, Duration::from_secs(10));
    assert!(closed, "the slow client was disconnected");
    let seen: Vec<i64> = got
        .iter()
        .filter(|m| m["type"] == "event")
        .map(|m| m["event"]["seq"].as_i64().unwrap())
        .collect();
    let on_disk: Vec<i64> = committed(&home, &s)
        .iter()
        .map(|e| e["seq"].as_i64().unwrap())
        .collect();
    assert!(seen.len() < on_disk.len(), "it fell behind");
    assert_eq!(seen[..], on_disk[..seen.len()], "a gap-free prefix");

    // Reconnecting after its cursor delivers the rest.
    let cursor = *seen.last().unwrap_or(&0);
    let mut again = Client::connect(&home);
    let rest = again.watch_until(&s, cursor, T, is_terminal);
    let mut all = seen.clone();
    all.extend(rest.iter().map(|e| e["seq"].as_i64().unwrap()));
    assert_eq!(all, on_disk, "no committed event lost");
    // The daemon still serves others.
    assert_eq!(
        Client::connect(&home).call(json!({"type": "status"}))["type"],
        "status"
    );
}

#[test]
fn the_client_attaches_with_summaries_and_fetches_a_trace_only_when_a_turn_is_opened() {
    let fixture = FixtureProvider::start().unwrap();
    let home = Home::with_fixture(&fixture);
    let mut cmd = home.command();
    cmd.arg("daemon")
        .env("SMIDDY_TEST_HOOKS", "log_requests")
        .stdin(std::process::Stdio::null())
        .stdout(std::process::Stdio::null())
        .stderr(std::fs::File::create(home.path.join("dlog")).unwrap());
    let _d = home.spawn_daemon_with(cmd);
    let mut c = Client::connect(&home);
    let s = c.open();
    for i in 0..2 {
        c.submit(&format!("c{i}"), &s, "page me #words=40 #delay=0");
        c.watch_until(&s, 0, T, |e| is_terminal(e) && e["turn"] == i + 1);
        c = Client::connect(&home);
    }
    let requests = |home: &Home| -> Vec<String> {
        std::fs::read_to_string(home.path.join("dlog"))
            .unwrap_or_default()
            .lines()
            .filter_map(|l| l.strip_prefix("request "))
            .map(str::to_string)
            .collect()
    };
    let before = requests(&home).len();

    // The real client attaches: a snapshot and a watch, no trace.
    let mut pty = Pty::spawn(home.command(), 24, 100);
    pty.wait_for("word40.", T);
    let attach: Vec<String> = requests(&home)[before..].to_vec();
    assert!(
        attach.iter().any(|r| r.starts_with("snapshot")),
        "{attach:?}"
    );
    assert!(!attach.iter().any(|r| r.starts_with("trace")), "{attach:?}");

    // Ctrl+O: trace pages of the latest turn only.
    let mark = requests(&home).len();
    pty.type_text("\x0f");
    pty.wait_for("Inspector", T);
    pty.wait_for("text  ", T);
    let opened: Vec<String> = requests(&home)[mark..].to_vec();
    let traces: Vec<&String> = opened.iter().filter(|r| r.starts_with("trace")).collect();
    assert!(!traces.is_empty(), "{opened:?}");
    assert!(
        traces.iter().all(|r| r.starts_with("trace turn 2")),
        "{traces:?}"
    );
    assert!(pty.quit().success());

    // Pages are bounded and continue after their last seq.
    let small = c.call(json!({"type": "trace", "session": s, "turn": 2, "after": 0, "limit": 3}));
    let small = small["events"].as_array().unwrap().clone();
    assert_eq!(small.len(), 3);
    let next = c.call(
        json!({"type": "trace", "session": s, "turn": 2, "after": small[2]["seq"], "limit": 3}),
    );
    let all: Vec<i64> = committed(&home, &s)
        .iter()
        .filter(|e| e["turn"] == 2)
        .map(|e| e["seq"].as_i64().unwrap())
        .collect();
    assert_eq!(next["events"][0]["seq"], all[3]);
}

/// Read a summary watch's events until `stop`, failing on its end.
fn summary_events(c: &mut Client, id: u64, n: usize) -> Vec<Value> {
    let mut got = Vec::new();
    let deadline = Instant::now() + T;
    while got.len() < n {
        assert!(
            Instant::now() < deadline,
            "only {} of {n} events",
            got.len()
        );
        let r = c.read();
        if r["re"] == json!(id) && r["type"] == "event" {
            got.push(r["event"].clone());
        }
    }
    got
}

#[test]
fn a_failed_scan_ends_a_filtered_watch_explicitly_and_a_new_one_resumes() {
    let fixture = FixtureProvider::start().unwrap();
    let home = Home::with_fixture(&fixture);
    let gate = gate_dir(&home);
    // The watch's first scan delivers, its second fails.
    let hooks = format!("watch_error_at=3,gate={}", gate.display());
    let _d = home.start_daemon_env(&[("SMIDDY_TEST_HOOKS", hooks.as_str())]);
    let mut c = Client::connect(&home);
    let s = c.open();
    // Scan 1 belongs to this watch, made before anything else is committed.
    let mut w = Client::connect(&home);
    let id = w.send(json!({"type": "watch", "session": s, "after": 0, "filter": "summary"}));
    wait_file(&gate.join("watch_idle.reached"));
    // A turn: hints rescan (scan 2 delivers its admission), until scan 3
    // fails and the watch ends explicitly.
    c.submit("c1", &s, "first #words=30 #delay=2");
    let mut got: Vec<Value> = Vec::new();
    let deadline = Instant::now() + T;
    loop {
        assert!(Instant::now() < deadline, "the watch never ended");
        let r = w.read();
        if r["re"] != json!(id) {
            continue;
        }
        if r["type"] == "event" {
            got.push(r["event"].clone());
        } else if r["type"] == "watch_ended" {
            assert!(r["reason"].as_str().unwrap().contains("event log"), "{r}");
            break;
        }
    }
    assert!(
        !got.is_empty(),
        "the failed watch delivered before it ended"
    );
    assert!(got.iter().all(|e| e["kind"] != "stream.frame"));
    c.watch_until(&s, 0, T, is_terminal);

    // A new summary watch from the last delivered seq gets exactly the
    // committed non-frame events after it, in order.
    let cursor = got.last().unwrap()["seq"].as_i64().unwrap();
    let want: Vec<i64> = committed(&home, &s)
        .iter()
        .filter(|e| e["seq"].as_i64().unwrap() > cursor && e["kind"] != "stream.frame")
        .map(|e| e["seq"].as_i64().unwrap())
        .collect();
    assert!(!want.is_empty());
    let mut again = Client::connect(&home);
    let id =
        again.send(json!({"type": "watch", "session": s, "after": cursor, "filter": "summary"}));
    let rest = summary_events(&mut again, id, want.len());
    assert_eq!(
        rest.iter()
            .map(|e| e["seq"].as_i64().unwrap())
            .collect::<Vec<_>>(),
        want
    );
}

fn hooked_daemon(home: &Home, hooks: &str) -> Daemon {
    let mut cmd = home.command();
    cmd.arg("daemon")
        .env("SMIDDY_TEST_HOOKS", hooks)
        .stdin(std::process::Stdio::null())
        .stdout(std::process::Stdio::null())
        .stderr(std::fs::File::create(home.path.join("dlog")).unwrap());
    home.spawn_daemon_with(cmd)
}

fn raw_client(home: &Home, s: &str) -> UnixStream {
    let mut c = UnixStream::connect(home.socket()).unwrap();
    for m in [
        json!({"id": 1, "type": "hello", "protocol": smiddy::protocol::PROTOCOL, "build": "t"}),
        json!({"id": 2, "type": "watch", "session": s, "after": 0}),
    ] {
        writeln!(c, "{m}").unwrap();
    }
    c
}

#[test]
fn a_submit_in_flight_when_its_client_is_cut_off_still_runs() {
    let fixture = FixtureProvider::start().unwrap();
    let home = Home::with_fixture(&fixture);
    let gate = gate_dir(&home);
    std::fs::write(gate.join("writer.hold"), b"").unwrap();
    let _d = hooked_daemon(
        &home,
        &format!("slow_client_ms=300,gate={}", gate.display()),
    );
    let mut c = Client::connect(&home);
    let s = c.open();
    // One frame per word (each is over the 64 KiB group limit).
    c.submit("c0", &s, "fill #words=300 #pad=70000 #delay=0");
    home.wait_for_kind("attempt.settled", 1, T);

    // A client whose writer is held fills its queue from history, then
    // submits; the submit is held at admission while the client is found
    // too slow and cut off.
    std::fs::write(gate.join("admission.hold"), b"").unwrap();
    let mut slow = raw_client(&home, &s);
    wait_file(&gate.join("queue_full.reached"));
    writeln!(
        slow,
        "{}",
        json!({"id": 3, "type": "submit", "command_id": "cut", "session": s, "text": "after the cut #words=3 #delay=0"})
    )
    .unwrap();
    wait_file(&gate.join("admission.reached"));
    wait_log(&home, "stopped reading its watch");
    std::fs::write(gate.join("admission.release"), b"").unwrap();
    std::fs::write(gate.join("writer.release"), b"").unwrap();

    // The admitted turn runs to the end: the session is not left busy.
    home.wait_for_kind("attempt.settled", 2, T);
    let mut c = Client::connect(&home);
    let r = c.call(json!({"type": "submit", "command_id": "next", "session": s, "text": "next #words=2 #delay=0"}));
    assert_eq!(r["type"], "admitted", "{r}");
    drop(slow);
}

#[test]
fn a_slow_client_that_half_closes_is_still_released() {
    let fixture = FixtureProvider::start().unwrap();
    let home = Home::with_fixture(&fixture);
    let gate = gate_dir(&home);
    let _d = hooked_daemon(
        &home,
        &format!("slow_client_ms=300,gate={}", gate.display()),
    );
    let mut c = Client::connect(&home);
    let s = c.open();
    c.submit("c0", &s, "big #words=300 #pad=70000 #delay=0");
    home.wait_for_kind("attempt.settled", 1, T);
    // Watches a large history, never reads, and closes its sending side.
    let slow = raw_client(&home, &s);
    wait_file(&gate.join("queue_full.reached"));
    let _ = std::fs::remove_file(gate.join("conn_closed.reached"));
    slow.shutdown(std::net::Shutdown::Write).unwrap();
    // The daemon gives up on its writer: the connection task ends.
    wait_file(&gate.join("conn_closed.reached"));
    assert_eq!(
        Client::connect(&home).call(json!({"type": "status"}))["type"],
        "status"
    );
    drop(slow);
}

#[test]
fn a_retry_runs_with_a_pinned_config_that_predates_the_field_limits() {
    let fixture = FixtureProvider::start().unwrap();
    let home = Home::with_fixture(&fixture);
    let d = home.start_daemon();
    let mut c = Client::connect(&home);
    let s = c.open();
    c.submit("c1", &s, "breaks #truncate");
    c.watch_until(&s, 0, T, is_terminal);
    drop(c);
    drop(d);
    // An earlier build pinned a config whose model name is over today's
    // limit: rewrite the pinned revision as such a build would have left it.
    let long_model = format!("fixture/{}", "m".repeat(smiddy::config::CONFIG_FIELD_MAX));
    let mut pinned: Value = serde_json::from_str(&fixture.config_json(KEY_ENV)).unwrap();
    pinned["providers"]["fixture"]["model"] = long_model.clone().into();
    let db = rusqlite::Connection::open(home.db()).unwrap();
    let rev: String = db
        .query_row(
            "SELECT config_rev FROM turns WHERE session = ?1",
            [&s],
            |r| r.get(0),
        )
        .unwrap();
    db.execute(
        "UPDATE revisions SET content = ?1 WHERE id = ?2",
        rusqlite::params![pinned.to_string(), rev],
    )
    .unwrap();
    drop(db);

    let _d = home.start_daemon();
    let mut c = Client::connect(&home);
    let r = c.call(json!({"type": "retry", "command_id": "r1", "session": s, "turn": 1}));
    assert_eq!(r["type"], "admitted", "{r}");
    c.watch_until(&s, 0, T, |e| is_terminal(e) && e["attempt"] == 2);
    let started = home
        .events()
        .into_iter()
        .find(|e| e["kind"] == "attempt.started" && e["attempt"] == 2)
        .expect("the retry started");
    assert_eq!(started["data"]["model"], long_model.as_str());
    // The store is healthy: new turns are admitted.
    let r = c.call(json!({"type": "submit", "command_id": "c2", "session": s, "text": "next #words=2 #delay=0"}));
    assert_eq!(r["type"], "admitted", "{r}");
}

#[test]
fn an_oversized_provider_selector_is_explained_not_a_disconnect() {
    let fixture = FixtureProvider::start().unwrap();
    let home = Home::with_fixture(&fixture);
    let _d = home.start_daemon();
    let mut c = Client::connect(&home);
    let s = c.open();
    let mut cfg: Value = serde_json::from_str(&fixture.config_json(KEY_ENV)).unwrap();
    cfg["provider"] = format!("\u{1b}]0;x{}", "p".repeat(5 << 20)).into();
    home.write("config.json", &cfg.to_string());
    let r = c.call(json!({"type": "submit", "command_id": "c1", "session": s, "text": "hi"}));
    assert_eq!(
        r["type"],
        "error",
        "{}",
        &r.to_string()[..200.min(r.to_string().len())]
    );
    let msg = r["message"].as_str().unwrap();
    assert!(
        msg.len() < 4096 && msg.contains("selected provider"),
        "{}",
        &msg[..200.min(msg.len())]
    );
    assert!(!msg.contains('\u{1b}'));
    // Still connected.
    assert_eq!(c.call(json!({"type": "status"}))["type"], "status");
}

fn requests_logged(home: &Home) -> Vec<String> {
    std::fs::read_to_string(home.path.join("dlog"))
        .unwrap_or_default()
        .lines()
        .filter_map(|l| l.strip_prefix("request "))
        .map(str::to_string)
        .collect()
}

#[test]
fn the_client_watches_from_the_snapshot_high_water_and_resumes_paging_after_a_restart() {
    let fixture = FixtureProvider::start().unwrap();
    let home = Home::with_fixture(&fixture);
    let gate = gate_dir(&home);
    let hooks = format!("log_requests,gate={}", gate.display());
    let d = hooked_daemon(&home, &hooks);
    let mut c = Client::connect(&home);
    let s = c.open();
    // Three 1.2 MB turns: the newest snapshot page holds one, the rest
    // are paged in.
    for i in 0..3 {
        c.submit(&format!("c{i}"), &s, &format!("big{i} #big=1200000"));
        c.watch_until(&s, 0, Duration::from_secs(60), |e| {
            is_terminal(e) && e["turn"] == i + 1
        });
        c = Client::connect(&home);
    }
    drop(c);
    let high_water = home.events().last().unwrap()["seq"].as_i64().unwrap();

    // The client attaches; its first request for earlier turns is held.
    std::fs::write(gate.join("snapshot_before.hold"), b"").unwrap();
    let mut pty = Pty::spawn(home.command(), 24, 100);
    wait_file(&gate.join("snapshot_before.reached"));
    let deadline = Instant::now() + T;
    let mut reqs = requests_logged(&home);
    while !reqs[7..].iter().any(|r| r.starts_with("watch")) {
        assert!(
            Instant::now() < deadline,
            "the client never watched: {reqs:?}"
        );
        std::thread::sleep(Duration::from_millis(5));
        reqs = requests_logged(&home);
    }
    assert!(
        reqs.iter()
            .any(|r| r == &format!("watch after {high_water} All")),
        "the first watch starts at the snapshot's H={high_water}: {reqs:?}"
    );
    assert!(
        !reqs[7..].iter().any(|r| r.starts_with("watch after 0")),
        "the client never watches all history: {reqs:?}"
    );

    // The daemon goes away mid-paging and comes back (a new log).
    drop(d);
    let _ = std::fs::remove_file(gate.join("snapshot_before.hold"));
    let _d = hooked_daemon(&home, &hooks);
    // Paging resumes where it stopped and continues to the oldest turn:
    // the reconnected client asks for the page before turn 3, then 2.
    let deadline = Instant::now() + T;
    loop {
        let reqs = requests_logged(&home);
        if reqs.iter().any(|r| r == "snapshot before 2") {
            assert!(reqs.iter().any(|r| r == "snapshot before 3"), "{reqs:?}");
            assert!(
                !reqs.iter().any(|r| r == "snapshot"),
                "no fresh attach: {reqs:?}"
            );
            break;
        }
        assert!(Instant::now() < deadline, "paging never resumed: {reqs:?}");
        std::thread::sleep(Duration::from_millis(10));
    }
    // The oldest turn reaches the client: Home in the Inspector selects
    // it once it is there (a turn arriving above a reader stays above).
    pty.type_text("\x0f");
    pty.wait_for("Inspector", T);
    let deadline = Instant::now() + T;
    loop {
        pty.type_text("\x1b[H");
        std::thread::sleep(Duration::from_millis(50));
        if pty.contents().contains("turn 1  done  \"big0 ") {
            break;
        }
        assert!(Instant::now() < deadline, "turn 1 never arrived");
    }
    assert!(pty.quit().success());
}

#[test]
fn a_page_answered_on_a_replaced_connection_does_not_strand_paging() {
    let fixture = FixtureProvider::start().unwrap();
    let home = Home::with_fixture(&fixture);
    let gate = gate_dir(&home);
    {
        let _d = hooked_daemon(&home, &format!("gate={}", gate.display()));
        let mut c = Client::connect(&home);
        let s = c.open();
        for i in 0..3 {
            c.submit(&format!("c{i}"), &s, &format!("big{i} #big=1200000"));
            c.watch_until(&s, 0, Duration::from_secs(60), |e| {
                is_terminal(e) && e["turn"] == i + 1
            });
            c = Client::connect(&home);
        }
    }
    // The client's first watch scan fails (its watch ends, its connection
    // stays open) while its first request for earlier turns is held. It
    // reconnects; then the held answer arrives on the replaced connection.
    for n in [1, 2] {
        std::fs::write(gate.join(format!("snapshot_before_{n}.hold")), b"").unwrap();
    }
    let hooks = format!("log_requests,watch_error_at=1,gate={}", gate.display());
    let _d = hooked_daemon(&home, &hooks);
    let mut pty = Pty::spawn(home.command(), 24, 100);
    // Both requests for earlier turns wait: the first connection's, then
    // the reconnected one's.
    wait_file(&gate.join("snapshot_before_1.reached"));
    wait_file(&gate.join("snapshot_before_2.reached"));
    // The old connection's answer comes first and is handled before the
    // new connection's request goes through.
    std::fs::write(gate.join("snapshot_before_1.release"), b"").unwrap();
    std::thread::sleep(Duration::from_millis(300));
    std::fs::write(gate.join("snapshot_before_2.release"), b"").unwrap();
    // Every page arrives: turn 1, only reachable by paging, is listed.
    pty.type_text("\x0f");
    pty.wait_for("Inspector", T);
    let deadline = Instant::now() + T;
    loop {
        pty.type_text("\x1b[H");
        std::thread::sleep(Duration::from_millis(50));
        if pty.contents().contains("turn 1  done  \"big0 ") {
            break;
        }
        assert!(
            Instant::now() < deadline,
            "turn 1 never arrived: {:?}",
            requests_logged(&home)
        );
    }
    // The next page was asked for once, on the connection that replaced
    // the one whose watch ended, never on the replaced one.
    let log = std::fs::read_to_string(home.path.join("dlog")).unwrap();
    let conn_of = |req: &str| -> Vec<String> {
        log.lines()
            .filter_map(|l| l.strip_prefix("conn "))
            .filter_map(|l| l.split_once(" request "))
            .filter(|(_, r)| *r == req)
            .map(|(n, _)| n.to_string())
            .collect()
    };
    let opens = conn_of("open");
    assert_eq!(opens.len(), 2, "{log}");
    assert_eq!(
        conn_of("snapshot before 2"),
        vec![opens[1].clone()],
        "{log}"
    );
    assert!(pty.quit().success());
}

#[test]
fn a_client_that_reads_no_answers_and_half_closes_is_released() {
    let fixture = FixtureProvider::start().unwrap();
    let home = Home::with_fixture(&fixture);
    let gate = gate_dir(&home);
    let _d = hooked_daemon(
        &home,
        &format!("slow_client_ms=300,gate={}", gate.display()),
    );
    let mut c = Client::connect(&home);
    let s = c.open();
    c.submit("c0", &s, "big #words=4 #big=1000000 #delay=0");
    home.wait_for_kind("attempt.settled", 1, T);
    // No watch: only answers. Each snapshot answer is about 1 MB, so the
    // socket and the queue fill while this client reads nothing.
    let mut slow = UnixStream::connect(home.socket()).unwrap();
    writeln!(
        slow,
        "{}",
        json!({"id": 1, "type": "hello", "protocol": smiddy::protocol::PROTOCOL, "build": "t"})
    )
    .unwrap();
    let _ = std::fs::remove_file(gate.join("conn_closed.reached"));
    for i in 0..300 {
        let req = json!({"id": i + 2, "type": "snapshot", "session": s});
        if writeln!(slow, "{req}").is_err() {
            break;
        }
    }
    let _ = slow.shutdown(std::net::Shutdown::Write);
    // The daemon gives up on it: the connection task ends.
    wait_file(&gate.join("conn_closed.reached"));
    wait_log(&home, "stopped reading its answers");
    assert_eq!(
        Client::connect(&home).call(json!({"type": "status"}))["type"],
        "status"
    );
    drop(slow);
}
