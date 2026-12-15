//! S1.6: detach mid-stream; the daemon keeps streaming; reattaching shows
//! the committed prefix plus the continuation.

mod common;

use common::*;
use serde_json::{json, Value};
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

/// Read messages until one matches, failing after `timeout`.
fn read_until(c: &mut Client, timeout: Duration, mut f: impl FnMut(&Value) -> bool) -> Value {
    let deadline = std::time::Instant::now() + timeout;
    loop {
        let m = c.read();
        if f(&m) {
            return m;
        }
        assert!(std::time::Instant::now() < deadline, "not received");
    }
}

#[test]
fn a_connection_that_opened_before_a_stop_can_still_watch_and_is_told() {
    // Open, then stop, then watch on the same connection (the Open-to-Watch
    // race of an attaching client): the watch runs and gets the notice.
    let fixture = FixtureProvider::start().unwrap();
    let home = Home::with_fixture(&fixture);
    let _d = home.start_daemon();
    let mut c = Client::connect(&home);
    let s = c.open();
    c.submit("w", &s, "slow #words=30 #delay=50");
    let mut stopper = Client::connect(&home);
    assert_eq!(stopper.call(json!({"type": "stop"}))["type"], "stopping");
    c.send(json!({"type": "watch", "session": s, "after": 0}));
    let m = read_until(&mut c, Duration::from_secs(10), |m| {
        m["type"] == "stopping" || m["type"] == "error"
    });
    assert_eq!(m["type"], "stopping", "{m}");
    assert_eq!(m["running"][0]["turn"], 1, "{m}");
}

#[test]
fn a_fresh_connection_cannot_watch_while_the_daemon_stops() {
    let fixture = FixtureProvider::start().unwrap();
    let home = Home::with_fixture(&fixture);
    let _d = home.start_daemon();
    let mut c = Client::connect(&home);
    let s = c.open();
    c.submit("w", &s, "slow #words=30 #delay=50");
    let mut stopper = Client::connect(&home);
    assert_eq!(stopper.call(json!({"type": "stop"}))["type"], "stopping");
    let mut fresh = Client::connect(&home);
    let r = fresh.call(json!({"type": "watch", "session": s, "after": 0}));
    assert_eq!(r["type"], "error", "{r}");
    assert_eq!(r["code"], "stopping");
    assert!(
        r["message"].as_str().unwrap().contains("smiddy cancel"),
        "{r}"
    );
}

#[test]
fn a_stop_notice_on_a_full_watcher_queue_is_delivered_after_the_backlog() {
    // Deterministic: the gate hook holds the watcher connection's writer at
    // its first event, so the 256-message queue behind it fills with
    // history; the daemon marks `queue_full` once a send has to wait. Only
    // then is stop sent, so the stop meets a full queue (a notice offered
    // to the queue at that moment would be dropped). After the writer is
    // released, the notice must arrive, after every earlier event.
    let fixture = FixtureProvider::start().unwrap();
    let home = Home::with_fixture(&fixture);
    let gate = home.path.join("gate");
    std::fs::create_dir(&gate).unwrap();
    // Only the writer is held; it is armed below, after the history.
    let hooks = format!("gate={}", gate.display());
    let _d = home.start_daemon_env(&[("SMIDDY_TEST_HOOKS", hooks.as_str())]);
    let mut c = Client::connect(&home);
    let s = c.open();
    // More than 256 events of history, from short turns (no watch is held
    // while this runs: the writer barrier is armed later).
    for i in 0..60 {
        let r = c.submit(&format!("h{i}"), &s, "h #words=3 #delay=0");
        assert_eq!(r["type"], "admitted", "{r}");
        home.wait_for_kind("attempt.settled", i + 1, T);
    }
    let history = home.events().len();
    assert!(history > 300, "{history} events");
    c.submit("hang", &s, "forever #words=1 #hang");
    home.wait_for_kind("attempt.started", 61, T);
    // Arm the writer barrier only now.
    std::fs::write(gate.join("writer.hold"), b"").unwrap();
    let mut watcher = Client::connect(&home);
    watcher.open();
    watcher.send(json!({"type": "watch", "session": s, "after": 0}));
    let wait = |name: &str| {
        let deadline = std::time::Instant::now() + T;
        while !gate.join(format!("{name}.reached")).exists() {
            assert!(std::time::Instant::now() < deadline, "{name} not reached");
            std::thread::sleep(Duration::from_millis(5));
        }
    };
    wait("writer");
    wait("queue_full");
    // The watch is now blocked sending a page it read earlier. Let the hung
    // reply commit a keep-alive frame after that read, so an event exists
    // that was committed before the stop but is not in the page in flight.
    let last_seq = || home.events().last().unwrap()["seq"].as_i64().unwrap();
    let seen = last_seq();
    let deadline = std::time::Instant::now() + T;
    while last_seq() <= seen {
        assert!(
            std::time::Instant::now() < deadline,
            "no event after the scan"
        );
        std::thread::sleep(Duration::from_millis(5));
    }
    // The last event committed before the stop. The hung reply keeps
    // committing keep-alive comment frames, so events committed after this
    // point may legitimately precede the notice too.
    let before_stop = home.events().last().unwrap()["seq"].as_i64().unwrap();
    let mut stopper = Client::connect(&home);
    assert_eq!(stopper.call(json!({"type": "stop"}))["type"], "stopping");
    // Give a notice queued at stop time every chance to be dropped.
    std::thread::sleep(Duration::from_millis(300));
    std::fs::write(gate.join("writer.release"), b"").unwrap();
    let mut seqs: Vec<i64> = Vec::new();
    let m = read_until(&mut watcher, Duration::from_secs(30), |m| {
        if m["type"] == "event" {
            seqs.push(m["event"]["seq"].as_i64().unwrap());
        }
        m["type"] == "stopping"
    });
    // The notice comes after the whole backlog: every event up to the stop,
    // in order and without gaps, and possibly later ones.
    let expected: Vec<i64> = (1..=seqs.len() as i64).collect();
    assert_eq!(seqs, expected, "events in order, without gaps");
    assert!(
        seqs.last().copied().unwrap_or(0) >= before_stop,
        "the notice came before event {before_stop}: last {:?}",
        seqs.last()
    );
    assert_eq!(m["running"][0]["turn"], 61, "{m}");
    let mut cancel = home.command();
    cancel.arg("cancel");
    assert!(home.output_within(cancel, T).status.success());
    assert!(home.wait_no_daemon(T));
}

#[test]
fn a_client_that_stops_reading_does_not_hold_the_daemon_up() {
    // A watcher that never reads cannot get its stop notice; the daemon
    // still exits after a short grace period once nothing runs.
    let fixture = FixtureProvider::start().unwrap();
    let home = Home::with_fixture(&fixture);
    let mut d = home.start_daemon();
    let mut c = Client::connect(&home);
    let s = c.open();
    c.submit("big", &s, "big #big=6000000");
    c.watch_until(&s, 0, Duration::from_secs(60), is_terminal);
    // A watcher that asks for everything and never reads.
    let mut stalled = Client::connect(&home);
    stalled.open();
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
