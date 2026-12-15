//! S1.3: admission by client command ID and payload digest, committed before
//! the acknowledgment; duplicates, conflicts and lost acknowledgments.

mod common;

use common::*;
use serde_json::json;
use std::time::Duration;

#[test]
fn duplicate_same_input_returns_the_same_admission() {
    let fixture = FixtureProvider::start().unwrap();
    let home = Home::with_fixture(&fixture);
    let _d = home.start_daemon();
    let mut c = Client::connect(&home);
    let s = c.open();

    let first = c.submit("cmd-1", &s, "hello #words=3");
    assert_eq!(first["type"], "admitted");
    assert_eq!(first["duplicate"], false);
    // Committed before the acknowledgment: the admission is already in the file.
    let admitted = home
        .events()
        .into_iter()
        .find(|e| e["kind"] == "turn.admitted")
        .expect("admission committed before ack");
    assert_eq!(admitted["seq"], first["seq"]);
    assert_eq!(admitted["data"]["command_id"], "cmd-1");

    let again = c.submit("cmd-1", &s, "hello #words=3");
    assert_eq!(again["type"], "admitted");
    assert_eq!(again["duplicate"], true);
    for k in ["session", "turn", "attempt", "seq"] {
        assert_eq!(again[k], first[k], "{k}");
    }

    home.wait_for_kind("attempt.settled", 1, Duration::from_secs(10));
    // Still the same admission after the turn finished, and no second turn.
    let late = c.submit("cmd-1", &s, "hello #words=3");
    assert_eq!(late["seq"], first["seq"]);
    let kinds = home.kinds();
    assert_eq!(kinds.iter().filter(|k| *k == "turn.admitted").count(), 1);
    assert_eq!(kinds.iter().filter(|k| *k == "attempt.started").count(), 1);
    assert_eq!(fixture.requests().len(), 1);
}

#[test]
fn changed_input_under_the_same_id_conflicts() {
    let fixture = FixtureProvider::start().unwrap();
    let home = Home::with_fixture(&fixture);
    let _d = home.start_daemon();
    let mut c = Client::connect(&home);
    let s = c.open();
    assert_eq!(c.submit("cmd-x", &s, "one #words=1")["type"], "admitted");
    let r = c.submit("cmd-x", &s, "two #words=1");
    assert_eq!(r["type"], "error");
    assert_eq!(r["code"], "conflict");
    home.wait_for_kind("attempt.settled", 1, Duration::from_secs(10));
    assert_eq!(
        home.kinds()
            .iter()
            .filter(|k| *k == "turn.admitted")
            .count(),
        1
    );
}

#[test]
fn lost_acknowledgment_is_resolved_by_query() {
    let fixture = FixtureProvider::start().unwrap();
    let home = Home::with_fixture(&fixture);
    let _d = home.start_daemon();
    let s = Client::connect(&home).open();

    // Send a submit and drop the connection without reading the ack.
    {
        let mut c = Client::connect(&home);
        c.send(
            json!({"type": "submit", "command_id": "lost-1", "session": s, "text": "hi #words=2"}),
        );
    }
    // A new connection asks instead of resubmitting.
    let mut c = Client::connect(&home);
    let deadline = std::time::Instant::now() + Duration::from_secs(10);
    let r = loop {
        let r = c.call(json!({"type": "query", "command_id": "lost-1"}));
        if r["type"] == "admitted" || std::time::Instant::now() > deadline {
            break r;
        }
        std::thread::sleep(Duration::from_millis(10));
    };
    assert_eq!(r["type"], "admitted");
    assert_eq!(r["session"], json!(s));
    assert_eq!(r["turn"], 1);

    let unknown = c.call(json!({"type": "query", "command_id": "never-sent"}));
    assert_eq!(unknown["type"], "unknown");

    home.wait_for_kind("attempt.settled", 1, Duration::from_secs(10));
    assert_eq!(fixture.requests().len(), 1);
}

#[test]
fn admission_survives_daemon_restart() {
    let fixture = FixtureProvider::start().unwrap();
    let home = Home::with_fixture(&fixture);
    let d = home.start_daemon();
    let mut c = Client::connect(&home);
    let s = c.open();
    let first = c.submit("cmd-r", &s, "hi #words=1");
    home.wait_for_kind("attempt.settled", 1, Duration::from_secs(10));
    home.kill_daemon(libc::SIGKILL);
    drop(d);
    let _d = home.start_daemon();
    let mut c = Client::connect(&home);
    let again = c.submit("cmd-r", &s, "hi #words=1");
    assert_eq!(again["duplicate"], true);
    assert_eq!(again["seq"], first["seq"]);
    assert_eq!(fixture.requests().len(), 1);
}

#[test]
fn a_second_submit_while_running_is_busy() {
    let fixture = FixtureProvider::start().unwrap();
    let home = Home::with_fixture(&fixture);
    let _d = home.start_daemon();
    let mut c = Client::connect(&home);
    let s = c.open();
    assert_eq!(
        c.submit("a", &s, "slow #words=50 #delay=20")["type"],
        "admitted"
    );
    let r = c.submit("b", &s, "second");
    assert_eq!(r["code"], "busy");
    // A busy rejection is not an admission; the ID stays free.
    assert_eq!(
        c.call(json!({"type": "query", "command_id": "b"}))["type"],
        "unknown"
    );
}
