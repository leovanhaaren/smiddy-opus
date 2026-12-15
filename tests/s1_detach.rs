//! S1.6: detach mid-stream; the daemon keeps streaming; reattaching shows
//! the committed prefix plus the continuation.

mod common;

use common::*;
use serde_json::json;
use std::collections::HashSet;
use std::time::Duration;

const T: Duration = Duration::from_secs(20);

#[test]
fn client_detaches_and_reattaches_to_a_running_reply() {
    let fixture = FixtureProvider::start().unwrap();
    let home = Home::with_fixture(&fixture);
    let mut pty = Pty::spawn(home.command(), 24, 100);
    pty.wait_for("connected", T);
    pty.type_text("long one #words=120 #delay=25\r");
    pty.wait_for("word3", T);
    assert!(pty.quit().success());
    // Measured after the client is gone, so frames committed during its
    // shutdown cannot count as progress.
    let text_at_detach = frames_text(&home.events());

    // The daemon keeps going without any client: new text-bearing frames.
    let deadline = std::time::Instant::now() + T;
    loop {
        let text = frames_text(&home.events());
        if text.len() > text_at_detach.len() + 20 {
            assert!(text.starts_with(&text_at_detach));
            break;
        }
        assert!(
            std::time::Instant::now() < deadline,
            "no new text while detached"
        );
        std::thread::sleep(Duration::from_millis(20));
    }
    assert!(
        !home.kinds().iter().any(|k| k == "attempt.settled"),
        "still running"
    );

    // Reattach: the committed prefix appears at once, then the rest streams in.
    let pty = Pty::spawn(home.command(), 24, 100);
    pty.wait_for("one. word1", T);
    pty.wait_for("streaming...", T);
    pty.wait_for_fn(T, |s| s.contains("word120.") && !s.contains("streaming..."));
    home.wait_for_kind("attempt.settled", 1, T);
    assert_eq!(fixture.requests().len(), 1, "one provider request");
    assert!(pty.quit().success());
}

#[test]
fn events_after_cursor_continue_without_gaps_or_duplicates() {
    let fixture = FixtureProvider::start().unwrap();
    let home = Home::with_fixture(&fixture);
    let _d = home.start_daemon();
    let mut first = Client::connect(&home);
    let s = first.open();
    first.submit("d1", &s, "go #words=80 #delay=10");

    // Watch until a few frames arrived, then drop the connection.
    let mut frames = 0;
    let prefix = first.watch_until(&s, 0, T, |e| {
        if e["kind"] == "stream.frame" {
            frames += 1;
        }
        frames >= 3
    });
    drop(first);
    let cursor = prefix.last().unwrap()["seq"].as_i64().unwrap();

    let mut second = Client::connect(&home);
    let rest = second.watch_until(&s, cursor, T, is_terminal);
    assert!(rest.iter().all(|e| e["seq"].as_i64().unwrap() > cursor));

    let mut seen = HashSet::new();
    let joined: Vec<_> = prefix.iter().chain(rest.iter()).cloned().collect();
    for e in &joined {
        assert!(seen.insert(e["seq"].as_i64().unwrap()), "duplicate {e}");
    }
    let on_disk: Vec<_> = home
        .events()
        .into_iter()
        .filter(|e| e["session"] == s.as_str())
        .collect();
    assert_eq!(joined.len(), on_disk.len(), "no gaps");
    assert_eq!(frames_text(&joined), frames_text(&on_disk));
    assert!(frames_text(&joined).ends_with("word80."));

    // Paged reads after a cursor return the same events.
    let page = second
        .call(serde_json::json!({"type": "events", "session": s, "after": cursor, "limit": 1000}));
    assert_eq!(page["events"].as_array().unwrap().len(), rest.len());
}

#[test]
fn a_watch_opened_after_a_stop_gets_the_notice_at_once() {
    // A stop that lands between open and watch: the watch still learns of it.
    let fixture = FixtureProvider::start().unwrap();
    let home = Home::with_fixture(&fixture);
    let _d = home.start_daemon();
    let mut c = Client::connect(&home);
    let s = c.open();
    c.submit("w", &s, "slow #words=30 #delay=50");
    let mut stopper = Client::connect(&home);
    assert_eq!(stopper.call(json!({"type": "stop"}))["type"], "stopping");
    let mut w = Client::connect(&home);
    w.send(json!({"type": "watch", "session": s, "after": 0}));
    let deadline = std::time::Instant::now() + Duration::from_secs(10);
    loop {
        let m = w.read();
        if m["type"] == "stopping" {
            assert_eq!(m["running"][0]["turn"], 1, "{m}");
            break;
        }
        assert!(std::time::Instant::now() < deadline, "no stop notice");
    }
}

#[test]
fn a_client_that_stops_reading_does_not_hold_the_daemon_up() {
    // A watcher that never reads fills its queue; the stop notice cannot be
    // delivered to it, and the daemon still exits once nothing runs.
    let fixture = FixtureProvider::start().unwrap();
    let home = Home::with_fixture(&fixture);
    let mut d = home.start_daemon();
    let mut c = Client::connect(&home);
    let s = c.open();
    c.submit("big", &s, "big #big=6000000");
    c.watch_until(&s, 0, Duration::from_secs(60), is_terminal);
    // A watcher that asks for everything and never reads.
    let mut stalled = Client::connect(&home);
    stalled.send(json!({"type": "watch", "session": s, "after": 0}));
    std::thread::sleep(Duration::from_millis(500));
    let mut stopper = Client::connect(&home);
    assert_eq!(stopper.call(json!({"type": "stop"}))["type"], "stopping");
    let deadline = std::time::Instant::now() + Duration::from_secs(15);
    while d.0.try_wait().unwrap().is_none() {
        assert!(
            std::time::Instant::now() < deadline,
            "a stalled reader kept the daemon from exiting"
        );
        std::thread::sleep(Duration::from_millis(20));
    }
    drop(stalled);
}
