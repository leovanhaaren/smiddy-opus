//! S1.8: `prompts/system.md` and `config.json` are edited outside the binary;
//! the revision is pinned at admission, so an edit affects the next turn only.

mod common;

use common::*;
use std::time::Duration;

const T: Duration = Duration::from_secs(15);

#[test]
fn system_prompt_edit_applies_to_the_next_turn_only() {
    let fixture = FixtureProvider::start().unwrap();
    let home = Home::with_fixture(&fixture);
    let _d = home.start_daemon();
    // The daemon installed a default prompt the user can edit.
    let default = std::fs::read_to_string(home.path.join("prompts/system.md")).unwrap();
    assert!(default.contains("smiddy"));

    home.write("prompts/system.md", "Answer like a pirate.\n");
    let mut c = Client::connect(&home);
    let s = c.open();
    c.submit("p1", &s, "first #words=30 #delay=10");
    home.wait_for_kind("stream.frame", 2, T);
    // Edited while turn 1 streams.
    home.write("prompts/system.md", "Answer like a poet.\n");
    c.watch_until(&s, 0, T, is_terminal);

    c.submit("p2", &s, "second #words=1");
    home.wait_for_kind("attempt.settled", 2, T);

    let reqs = fixture.requests();
    assert_eq!(reqs.len(), 2);
    assert_eq!(reqs[0].system(), "Answer like a pirate.\n");
    assert_eq!(reqs[1].system(), "Answer like a poet.\n");
    // Turn 2 carries turn 1's settled answer as history.
    let msgs = reqs[1].body["messages"].as_array().unwrap();
    assert_eq!(msgs.len(), 4);
    assert!(msgs[2]["content"].as_str().unwrap().contains("pirate"));

    // Each admission records the pinned revision; contents stored once.
    let admitted: Vec<_> = home
        .events()
        .into_iter()
        .filter(|e| e["kind"] == "turn.admitted")
        .collect();
    let r1 = admitted[0]["data"]["system_rev"]
        .as_str()
        .unwrap()
        .to_string();
    let r2 = admitted[1]["data"]["system_rev"]
        .as_str()
        .unwrap()
        .to_string();
    assert_ne!(r1, r2);
    let conn = rusqlite::Connection::open(home.db()).unwrap();
    let content: String = conn
        .query_row("SELECT content FROM revisions WHERE id = ?1", [&r1], |r| {
            r.get(0)
        })
        .unwrap();
    assert_eq!(content, "Answer like a pirate.\n");
}

#[test]
fn inputs_are_pinned_at_admission_not_at_dispatch() {
    // The attempt is held back after admission; both files change in that
    // window. The request must still use what was admitted.
    let fixture = FixtureProvider::start().unwrap();
    let home = Home::with_fixture(&fixture);
    home.write("prompts/system.md", "Pinned prompt.\n");
    let _d = home.start_daemon_env(&[("SMIDDY_TEST_HOOKS", "begin_delay_ms=600")]);
    let mut c = Client::connect(&home);
    let s = c.open();
    assert_eq!(c.submit("pin", &s, "go #words=1")["type"], "admitted");
    home.write("prompts/system.md", "Edited too late.\n");
    home.write(
        "config.json",
        &fixture
            .config_json(KEY_ENV)
            .replace("fixture/echo", "fixture/late"),
    );
    c.watch_until(&s, 0, T, is_terminal);
    let reqs = fixture.requests();
    assert_eq!(reqs[0].system(), "Pinned prompt.\n");
    assert_eq!(reqs[0].body["model"], "fixture/echo");
}

#[test]
fn retry_after_edits_reuses_the_admitted_inputs() {
    let fixture = FixtureProvider::start().unwrap();
    let home = Home::with_fixture(&fixture);
    home.write("prompts/system.md", "Original.\n");
    let _d = home.start_daemon();
    let mut c = Client::connect(&home);
    let s = c.open();
    c.submit("r1", &s, "fails #truncate #words=1");
    c.watch_until(&s, 0, T, is_terminal);
    home.write("prompts/system.md", "Changed.\n");
    home.write(
        "config.json",
        &fixture
            .config_json(KEY_ENV)
            .replace("fixture/echo", "fixture/changed"),
    );
    let r =
        c.call(serde_json::json!({"type": "retry", "command_id": "r2", "session": s, "turn": 1}));
    assert_eq!(r["type"], "admitted");
    home.wait_for_kind("attempt.failed", 2, T);
    let reqs = fixture.requests();
    assert_eq!(reqs.len(), 2);
    assert_eq!(reqs[1].system(), "Original.\n");
    assert_eq!(reqs[1].body["model"], "fixture/echo");
    assert_eq!(reqs[0].body, reqs[1].body);
}

#[test]
fn config_edit_applies_to_the_next_turn_and_invalid_config_is_reported() {
    let fixture = FixtureProvider::start().unwrap();
    let home = Home::with_fixture(&fixture);
    let _d = home.start_daemon();
    let mut c = Client::connect(&home);
    let s = c.open();
    c.submit("c1", &s, "one #words=1");
    home.wait_for_kind("attempt.settled", 1, T);

    let cfg = fixture
        .config_json(KEY_ENV)
        .replace("fixture/echo", "fixture/other");
    home.write("config.json", &cfg);
    c.submit("c2", &s, "two #words=1");
    home.wait_for_kind("attempt.settled", 2, T);
    let reqs = fixture.requests();
    assert_eq!(reqs[0].body["model"], "fixture/echo");
    assert_eq!(reqs[1].body["model"], "fixture/other");

    // A broken config is refused at admission with a reason; nothing admitted.
    home.write("config.json", "{ not json");
    let r = c.submit("c3", &s, "three");
    assert_eq!(r["code"], "inputs");
    assert!(r["message"].as_str().unwrap().contains("config.json"));
    assert_eq!(
        c.call(serde_json::json!({"type": "query", "command_id": "c3"}))["type"],
        "unknown"
    );
}
