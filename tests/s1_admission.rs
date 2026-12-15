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
    // Committed before the acknowledgment: the admission row with its digest
    // and the event are already durable when the ack arrives.
    let conn = rusqlite::Connection::open(home.db()).unwrap();
    let (digest, seq): (String, i64) = conn
        .query_row(
            "SELECT digest, seq FROM admissions WHERE command_id = 'cmd-1'",
            [],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )
        .expect("admission row committed before ack");
    assert_eq!(digest.len(), 64);
    assert_eq!(json!(seq), first["seq"]);
    let admitted = home
        .events()
        .into_iter()
        .find(|e| e["kind"] == "turn.admitted")
        .unwrap();
    assert_eq!(admitted["data"]["digest"], json!(digest));

    let again = c.submit("cmd-1", &s, "hello #words=3");
    assert_eq!(again["type"], "admitted");
    assert_eq!(again["duplicate"], true);
    for k in ["session", "turn", "attempt", "seq"] {
        assert_eq!(again[k], first[k], "{k}");
    }

    home.wait_for_kind("attempt.settled", 1, Duration::from_secs(10));
    let late = c.submit("cmd-1", &s, "hello #words=3");
    assert_eq!(late["seq"], first["seq"]);
    let kinds = home.kinds();
    assert_eq!(kinds.iter().filter(|k| *k == "turn.admitted").count(), 1);
    assert_eq!(kinds.iter().filter(|k| *k == "attempt.started").count(), 1);
    assert_eq!(fixture.requests().len(), 1);
}

#[test]
fn no_ack_without_a_commit() {
    // The admission's write fails inside its transaction: the client gets
    // an error, never an admission, and nothing is in the log.
    let fixture = FixtureProvider::start().unwrap();
    let home = Home::with_fixture(&fixture);
    let _d = home.start_daemon_env(&[("SMIDDY_TEST_HOOKS", "fail_admission")]);
    let mut c = Client::connect(&home);
    let s = c.open();
    let r = c.submit("f-1", &s, "fails #words=1");
    assert_eq!(r["type"], "error", "{r}");
    assert_eq!(r["code"], "storage");
    assert_eq!(
        c.call(json!({"type": "query", "command_id": "f-1"}))["type"],
        "unknown"
    );
    assert!(!home.kinds().iter().any(|k| k == "turn.admitted"));
    // The next admission (hook spent) succeeds normally.
    assert_eq!(c.submit("f-2", &s, "works #words=1")["type"], "admitted");
}

#[test]
fn an_admission_whose_commit_fails_is_never_acknowledged() {
    // The admission's work succeeds; only the commit fails afterwards. A
    // daemon that acknowledged before committing would answer "admitted".
    let fixture = FixtureProvider::start().unwrap();
    let home = Home::with_fixture(&fixture);
    let _d = home.start_daemon_env(&[("SMIDDY_TEST_HOOKS", "fail_commit")]);
    let mut c = Client::connect(&home);
    let s = c.open();
    let r = c.submit("cf-1", &s, "never acked #words=1");
    assert_eq!(r["type"], "error", "{r}");
    assert_eq!(r["code"], "storage");
    assert!(!home.kinds().iter().any(|k| k == "turn.admitted"));
    let conn = rusqlite::Connection::open(home.db()).unwrap();
    let n: i64 = conn
        .query_row("SELECT COUNT(*) FROM admissions", [], |r| r.get(0))
        .unwrap();
    assert_eq!(n, 0);
    assert!(fixture.requests().is_empty());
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
fn ambiguous_field_boundaries_do_not_collide() {
    // (session "S", text "a\0b") and (session "S\0a", text "b") once shared
    // a digest; the second must conflict, not return the first admission.
    let fixture = FixtureProvider::start().unwrap();
    let home = Home::with_fixture(&fixture);
    let _d = home.start_daemon();
    let mut c = Client::connect(&home);
    let s = c.open();
    let text = "a\u{0}b #words=1".to_string();
    assert_eq!(c.submit("amb", &s, &text)["type"], "admitted");
    let other_session = format!("{s}\u{0}a");
    let r = c.submit("amb", &other_session, "b #words=1");
    assert_eq!(r["code"], "conflict", "{r}");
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
    // SIGKILL through the held Child, then reap it.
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

#[test]
fn oversized_prompts_are_refused_before_admission() {
    let fixture = FixtureProvider::start().unwrap();
    let home = Home::with_fixture(&fixture);
    let _d = home.start_daemon();
    let mut c = Client::connect(&home);
    let s = c.open();
    let huge = "x".repeat(smiddy::session::MAX_PROMPT_BYTES + 1);
    let r = c.submit("big", &s, &huge);
    assert_eq!(r["code"], "too_large");
    // A prompt just under the limit, full of characters JSON escapes, is
    // admitted and its event still fits one protocol message on replay.
    let near = "\u{1}".repeat(smiddy::session::MAX_PROMPT_BYTES / 2);
    assert_eq!(c.submit("near", &s, &near)["type"], "admitted");
    let mut w = Client::connect(&home);
    let ev = w.watch_until(&s, 0, Duration::from_secs(10), |e| {
        e["kind"] == "turn.admitted"
    });
    assert_eq!(ev.last().unwrap()["data"]["text"], json!(near));
}
