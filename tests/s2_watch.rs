//! S2.5: events-after/watch. A snapshot carries summaries consistent with a
//! high-water seq H; a watch scans after H on hints, heartbeat and
//! reconnect; each watch has its own filter and cursor; the client
//! deduplicates by address; a slow client is disconnected but never loses a
//! committed event; summaries carry no trace, trace pages come only when
//! a turn is opened.

mod common;

use common::*;
use serde_json::{json, Value};
use smiddy::client::app::App;
use smiddy::protocol::TurnSummary;
use smiddy::store::Event;
use std::collections::BTreeSet;
use std::io::{BufRead, BufReader, Write};
use std::os::unix::net::UnixStream;
use std::time::{Duration, Instant};

const T: Duration = Duration::from_secs(20);

fn to_event(v: &Value) -> Event {
    serde_json::from_value(v.clone()).unwrap()
}

fn settled_answer(home: &Home, s: &str, turn: i64) -> String {
    let c = rusqlite::Connection::open(home.db()).unwrap();
    c.query_row(
        "SELECT text FROM answers WHERE session = ?1 AND turn = ?2",
        rusqlite::params![s, turn],
        |r| r.get(0),
    )
    .unwrap()
}

#[test]
fn snapshot_then_watch_after_h_rebuilds_the_transcript_exactly() {
    let fixture = FixtureProvider::start().unwrap();
    let home = Home::with_fixture(&fixture);
    let _d = home.start_daemon();
    let mut c = Client::connect(&home);
    let s = c.open();
    c.submit("c0", &s, "earlier #words=5 #delay=0");
    c.watch_until(&s, 0, T, is_terminal);
    let mut c = Client::connect(&home);
    c.submit("c1", &s, "now #words=80 #delay=3");

    // Snapshots taken at several points mid-stream, each followed by a
    // watch after its H, all converge on the settled answer.
    let mut highs = BTreeSet::new();
    for i in 0..4 {
        std::thread::sleep(Duration::from_millis(40 * i));
        let mut c = Client::connect(&home);
        let snap = c.call(json!({"type": "snapshot", "session": s}));
        assert_eq!(snap["type"], "snapshot", "{snap}");
        let h = snap["high_water"].as_i64().unwrap();
        highs.insert(h);
        let turns: Vec<TurnSummary> = serde_json::from_value(snap["turns"].clone()).unwrap();
        // Summaries, no trace rows.
        assert!(!snap.to_string().contains("stream.frame"));
        let mut app = App::new();
        app.session = Some(s.clone());
        let finished = turns.len() == 2 && turns[1].status == "done";
        app.apply_snapshot(h, turns);
        let rest = if finished {
            Vec::new()
        } else {
            c.watch_until(&s, h, T, |e| {
                e["kind"] == "attempt.settled" && e["turn"] == 2
            })
        };
        assert!(
            rest.iter().all(|e| e["seq"].as_i64().unwrap() > h),
            "only events after H"
        );
        for e in &rest {
            app.apply(&to_event(e));
        }
        assert_eq!(app.turns.len(), 2);
        assert_eq!(app.turns[0].reply, settled_answer(&home, &s, 1));
        assert_eq!(
            app.turns[1].reply,
            settled_answer(&home, &s, 2),
            "snapshot {i} at H={h}"
        );
    }
    assert!(
        highs.len() > 1,
        "snapshots were taken at different points: {highs:?}"
    );
}

#[test]
fn watches_keep_separate_filters_and_cursors_and_the_client_dedupes() {
    let fixture = FixtureProvider::start().unwrap();
    let home = Home::with_fixture(&fixture);
    let _d = home.start_daemon();
    let mut c = Client::connect(&home);
    let s = c.open();
    c.submit("c1", &s, "two views #words=30 #delay=2");

    // Two watches on one connection: everything, and summaries only.
    let all_id = c.send(json!({"type": "watch", "session": s, "after": 0}));
    let sum_id = c.send(json!({"type": "watch", "session": s, "after": 0, "filter": "summary"}));
    let (mut all, mut sum) = (Vec::new(), Vec::new());
    let deadline = Instant::now() + T;
    while !(all.iter().any(is_terminal) && sum.iter().any(is_terminal)) {
        assert!(Instant::now() < deadline, "watches timed out");
        let r = c.read();
        if r["type"] != "event" {
            continue;
        }
        if r["re"] == json!(all_id) {
            all.push(r["event"].clone());
        } else if r["re"] == json!(sum_id) {
            sum.push(r["event"].clone());
        }
    }
    let on_disk: Vec<Value> = home
        .events()
        .into_iter()
        .filter(|e| e["session"] == s.as_str())
        .collect();
    assert_eq!(all.len(), on_disk.len());
    assert!(sum.iter().all(|e| e["kind"] != "stream.frame"));
    let expected_sum: Vec<_> = on_disk
        .iter()
        .filter(|e| e["kind"] != "stream.frame")
        .map(|e| e["seq"].clone())
        .collect();
    assert_eq!(
        sum.iter().map(|e| e["seq"].clone()).collect::<Vec<_>>(),
        expected_sum
    );
    for w in all.windows(2).chain(sum.windows(2)) {
        assert!(
            w[0]["seq"].as_i64() < w[1]["seq"].as_i64(),
            "each cursor only moves forward"
        );
    }

    // A client that sees the same event twice (watch overlap after
    // reconnect) applies it once.
    let mut app = App::new();
    app.session = Some(s.clone());
    for e in all.iter().chain(all[all.len() / 2..].iter()) {
        app.apply(&to_event(e));
    }
    assert_eq!(app.turns.len(), 1);
    assert_eq!(app.turns[0].reply, settled_answer(&home, &s, 1));
}

#[test]
fn heartbeat_rescans_find_events_committed_without_a_hint() {
    let fixture = FixtureProvider::start().unwrap();
    let home = Home::with_fixture(&fixture);
    let _d = home.start_daemon();
    let mut c = Client::connect(&home);
    let s = c.open();
    let h = c.call(json!({"type": "snapshot", "session": s}))["high_water"]
        .as_i64()
        .unwrap();
    let id = c.send(json!({"type": "watch", "session": s, "after": h}));

    // Commit an event from outside the daemon's writer: no hint is published.
    let db = rusqlite::Connection::open(home.db()).unwrap();
    db.busy_timeout(Duration::from_secs(5)).unwrap();
    db.execute(
        "INSERT INTO events(v, kind, ts, session, data) VALUES (1, 'test.note', 0, ?1, '{}')",
        [&s],
    )
    .unwrap();
    let started = Instant::now();
    loop {
        let r = c.read();
        if r["re"] == json!(id) && r["type"] == "event" {
            assert_eq!(r["event"]["kind"], "test.note");
            break;
        }
    }
    assert!(
        started.elapsed() < Duration::from_secs(3),
        "found by the heartbeat scan"
    );
}

/// Read raw lines until EOF or timeout.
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
            // A cut-off last line was never delivered.
            Ok(_) if !line.ends_with('\n') => return (out, true),
            Ok(_) => out.push(serde_json::from_str(&line).unwrap()),
            Err(_) => return (out, false),
        }
    }
}

#[test]
fn a_slow_client_is_disconnected_and_loses_no_committed_event() {
    let fixture = FixtureProvider::start().unwrap();
    let home = Home::with_fixture(&fixture);
    let mut cmd = home.command();
    cmd.arg("daemon")
        .env("SMIDDY_TEST_HOOKS", "slow_client_ms=300")
        .stdin(std::process::Stdio::null())
        .stdout(std::process::Stdio::null())
        .stderr(std::fs::File::create(home.path.join("dlog")).unwrap());
    let _d = home.spawn_daemon_with(cmd);
    let mut c = Client::connect(&home);
    let s = c.open();

    // A watcher that stops reading while a large reply streams.
    let mut slow = UnixStream::connect(home.socket()).unwrap();
    writeln!(
        slow,
        "{}",
        json!({"id": 1, "type": "hello", "protocol": smiddy::protocol::PROTOCOL, "build": "t"})
    )
    .unwrap();
    writeln!(
        slow,
        "{}",
        json!({"id": 2, "type": "watch", "session": s, "after": 0})
    )
    .unwrap();
    c.submit("big", &s, "flood #words=300 #pad=70000 #delay=0");
    c.watch_until(&s, 0, Duration::from_secs(60), is_terminal);

    // The daemon cut it off rather than buffering without bound.
    let (got, closed) = drain(&slow, Duration::from_secs(10));
    let log = std::fs::read_to_string(home.path.join("dlog")).unwrap_or_default();
    assert!(closed, "the slow client was disconnected");
    assert!(log.contains("stopped reading its watch"), "{log}");
    let seen: Vec<i64> = got
        .iter()
        .filter(|m| m["type"] == "event")
        .map(|m| m["event"]["seq"].as_i64().unwrap())
        .collect();
    let on_disk: Vec<i64> = home
        .events()
        .iter()
        .filter(|e| e["session"] == s.as_str())
        .map(|e| e["seq"].as_i64().unwrap())
        .collect();
    assert!(
        seen.len() < on_disk.len(),
        "it fell behind ({} of {})",
        seen.len(),
        on_disk.len()
    );
    assert_eq!(
        seen[..],
        on_disk[..seen.len()],
        "what it got is a gap-free prefix"
    );

    // Reconnecting after its cursor delivers the rest.
    let cursor = *seen.last().unwrap_or(&0);
    let mut again = Client::connect(&home);
    let rest = again.watch_until(&s, cursor, T, is_terminal);
    let mut all = seen.clone();
    all.extend(rest.iter().map(|e| e["seq"].as_i64().unwrap()));
    assert_eq!(all, on_disk, "no committed event lost");
}

#[test]
fn trace_pages_are_fetched_per_turn_and_bounded() {
    let fixture = FixtureProvider::start().unwrap();
    let home = Home::with_fixture(&fixture);
    let _d = home.start_daemon();
    let mut c = Client::connect(&home);
    let s = c.open();
    for i in 0..2 {
        c.submit(&format!("c{i}"), &s, "page me #words=40 #delay=1");
        c.watch_until(&s, 0, T, |e| is_terminal(e) && e["turn"] == i + 1);
        c = Client::connect(&home);
    }
    let snap = c.call(json!({"type": "snapshot", "session": s}));
    let snap_bytes = snap.to_string().len();
    let page = c.call(json!({"type": "trace", "session": s, "turn": 2, "after": 0, "limit": 512}));
    let evs = page["events"].as_array().unwrap();
    assert!(evs.iter().all(|e| e["turn"] == 2), "only the opened turn");
    assert!(evs.iter().any(|e| e["kind"] == "stream.frame"));
    assert!(
        page.to_string().len() > snap_bytes / 2,
        "trace carries the detail"
    );
    // Pages are bounded and continue after their last seq.
    let small = c.call(json!({"type": "trace", "session": s, "turn": 2, "after": 0, "limit": 3}));
    let small = small["events"].as_array().unwrap();
    assert_eq!(small.len(), 3);
    let next = c.call(
        json!({"type": "trace", "session": s, "turn": 2, "after": small[2]["seq"], "limit": 3}),
    );
    assert_eq!(next["events"][0]["seq"], evs[3]["seq"]);
}

#[test]
fn a_failed_scan_ends_a_filtered_watch_explicitly() {
    let home = Home::new();
    let _d = home.start_daemon_env(&[("SMIDDY_TEST_HOOKS", "watch_error_at=2")]);
    let mut c = Client::connect(&home);
    let s = c.open();
    let id = c.send(json!({"type": "watch", "session": s, "after": 0, "filter": "summary"}));
    let deadline = Instant::now() + T;
    loop {
        assert!(Instant::now() < deadline, "the watch never ended");
        let r = c.read();
        if r["re"] == json!(id) && r["type"] == "watch_ended" {
            assert!(r["reason"].as_str().unwrap().contains("event log"), "{r}");
            break;
        }
    }
    // The client reconnects from its cursor; a new watch works.
    let mut again = Client::connect(&home);
    let snap = again.call(json!({"type": "snapshot", "session": s}));
    assert_eq!(snap["type"], "snapshot", "{snap}");
}
