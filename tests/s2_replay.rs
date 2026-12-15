//! S2.4: `smiddy replay` replays a recorded turn through the runner with a
//! simulated provider in a fresh store, at original timing and 10x, with no
//! network; it verifies the effective request digest, normalized order and
//! terminal state. A truncated recording ends interrupted, not successful;
//! unsupported versions and redaction gaps fail exact replay.

mod common;

use common::*;
use serde_json::Value;
use std::process::Output;
use std::time::{Duration, Instant};

const T: Duration = Duration::from_secs(20);

fn run_turns(home: &Home, prompts: &[&str]) -> String {
    let mut d = home.start_daemon();
    let mut c = Client::connect(home);
    let s = c.open();
    for (i, p) in prompts.iter().enumerate() {
        let r = c.submit(&format!("c{i}"), &s, p);
        let seq = r["seq"].as_i64().unwrap();
        c.watch_until(&s, seq, T, is_terminal);
        c = Client::connect(home);
    }
    let out = home.output_within(home.command_with("stop"), T);
    assert!(out.status.success());
    let deadline = Instant::now() + T;
    while d.0.try_wait().unwrap().is_none() {
        assert!(Instant::now() < deadline, "daemon did not stop");
        std::thread::sleep(Duration::from_millis(10));
    }
    s
}

fn replay(home: &Home, args: &[&str]) -> (Output, String) {
    let out = home.command().arg("replay").args(args).output().unwrap();
    let text = format!(
        "{}{}",
        String::from_utf8_lossy(&out.stdout),
        String::from_utf8_lossy(&out.stderr)
    );
    (out, text)
}

fn db_bytes(home: &Home) -> Vec<u8> {
    std::fs::read(home.db()).unwrap()
}

fn replay_dirs() -> usize {
    std::fs::read_dir("/tmp")
        .unwrap()
        .filter_map(Result::ok)
        .filter(|e| {
            e.file_name()
                .to_string_lossy()
                .starts_with("smiddy-replay-")
        })
        .count()
}

#[test]
fn a_recorded_turn_replays_offline_at_original_and_10x_speed() {
    let fixture = FixtureProvider::start().unwrap();
    let home = Home::with_fixture(&fixture);
    run_turns(
        &home,
        &["warm up #words=3 #delay=0", "replay me #words=30 #delay=10"],
    );
    let requests_before = fixture.requests().len();
    // No network: the provider is gone during replay.
    drop(fixture);
    let before = db_bytes(&home);
    let dirs_before = replay_dirs();

    let started = Instant::now();
    let (out, text) = replay(&home, &[]);
    let original = started.elapsed();
    assert!(out.status.success(), "{text}");
    assert!(text.contains("turn 2 attempt 1 at 1x"), "{text}");
    assert!(text.contains("request digest: same"), "{text}");
    assert!(text.contains("chunk order: same"), "{text}");
    assert!(text.contains("terminal: attempt.settled"), "{text}");
    assert!(text.contains("verdict: match"), "{text}");

    let started = Instant::now();
    let (out, text) = replay(&home, &["--speed", "10"]);
    let fast = started.elapsed();
    assert!(out.status.success(), "{text}");
    assert!(text.contains("at 10x"), "{text}");
    assert!(text.contains("verdict: match"), "{text}");
    // 30 words at 10 ms apart: about 300 ms at 1x, 30 ms at 10x.
    let span: u64 = text
        .split("recorded span ")
        .nth(1)
        .and_then(|r| r.split(' ').next())
        .and_then(|n| n.parse().ok())
        .unwrap();
    assert!(span >= 250, "recorded span {span} ms");
    assert!(
        original >= Duration::from_millis(span),
        "original timing kept: {original:?}"
    );
    assert!(fast < original, "10x is faster: {fast:?} vs {original:?}");

    // The recorded home was only read; the scratch store was removed.
    assert_eq!(db_bytes(&home), before);
    assert_eq!(replay_dirs(), dirs_before);
    assert_eq!(requests_before, 2);
}

#[test]
fn truncated_recordings_end_interrupted_not_successful() {
    let fixture = FixtureProvider::start().unwrap();
    let home = Home::with_fixture(&fixture);
    run_turns(&home, &["cut me #words=10 #delay=0"]);

    // An abrupt end injected into a good recording.
    let (out, text) = replay(&home, &["--speed", "10", "--cut", "6"]);
    assert!(out.status.success(), "{text}");
    assert!(text.contains("terminal: attempt.interrupted"), "{text}");
    assert!(
        text.contains("recorded attempt.settled, expected attempt.interrupted"),
        "{text}"
    );
    assert!(!text.contains("terminal: attempt.settled"), "{text}");

    // A stream truncated on the wire, recorded as such.
    let home = Home::with_fixture(&fixture);
    run_turns(&home, &["cut #words=5 #truncate #delay=0"]);
    let (out, text) = replay(&home, &["--speed", "10"]);
    assert!(out.status.success(), "{text}");
    assert!(text.contains("terminal: attempt.interrupted"), "{text}");
}

#[test]
fn unsupported_versions_and_redaction_gaps_fail_exact_replay() {
    let fixture = FixtureProvider::start().unwrap();
    let home = Home::with_fixture(&fixture);
    run_turns(&home, &["save me #words=4 #delay=0"]);
    let file = home.path.join("rec.json");
    let f = file.to_str().unwrap();
    let (out, text) = replay(&home, &["--speed", "10", "--save", f]);
    assert!(out.status.success(), "{text}");
    let rec: Value = serde_json::from_str(&std::fs::read_to_string(&file).unwrap()).unwrap();
    assert_eq!(rec["format"], "smiddy.recording");
    assert!(
        !rec.to_string().contains(SENTINEL),
        "no credential in a recording"
    );

    // The saved recording replays on its own.
    let (out, text) = replay(&home, &["--from", f, "--speed", "10"]);
    assert!(out.status.success(), "{text}");

    let write = |mutate: &dyn Fn(&mut Value)| {
        let mut v = rec.clone();
        mutate(&mut v);
        std::fs::write(&file, v.to_string()).unwrap();
        replay(&home, &["--from", f, "--speed", "10"])
    };
    let (out, text) = write(&|v| v["version"] = 2.into());
    assert_eq!(out.status.code(), Some(2), "{text}");
    assert!(text.contains("unsupported recording version 2"), "{text}");

    let (out, text) = write(&|v| v["event_version"] = 9.into());
    assert_eq!(out.status.code(), Some(2), "{text}");
    assert!(text.contains("unsupported event version 9"), "{text}");

    let (out, text) = write(&|v| {
        v["chunks"][2]["redacted"] = true.into();
    });
    assert_eq!(out.status.code(), Some(2), "{text}");
    assert!(text.contains("redaction gap at chunk 2"), "{text}");

    // A changed input changes the request: the digest check catches it.
    let (out, text) = write(&|v| v["system"] = "Something else.\n".into());
    assert_eq!(out.status.code(), Some(1), "{text}");
    assert!(text.contains("request digest: DIFFERS"), "{text}");
    assert!(text.contains("verdict: MISMATCH"), "{text}");

    // Unretained pinned input in the log is a redaction gap.
    let conn = rusqlite::Connection::open(home.db()).unwrap();
    conn.execute("DELETE FROM revisions WHERE kind = 'system'", [])
        .unwrap();
    drop(conn);
    let (out, text) = replay(&home, &["--speed", "10"]);
    assert_eq!(out.status.code(), Some(2), "{text}");
    assert!(text.contains("redaction gap"), "{text}");
}

#[test]
fn split_oversized_deltas_and_provider_errors_replay_exactly() {
    let fixture = FixtureProvider::start().unwrap();
    // A 200 KiB delta and many control characters are split into bounded
    // chunks when recorded; replay re-sends them chunk by chunk.
    for prompt in ["big #big=204800", "controls #ctl=20000"] {
        let home = Home::with_fixture(&fixture);
        run_turns(&home, &[prompt]);
        let (out, text) = replay(&home, &["--speed", "10"]);
        assert!(out.status.success(), "{prompt}: {text}");
        assert!(text.contains("terminal: attempt.settled"), "{text}");
    }
    // An in-stream provider error ends the attempt failed with its prefix
    // kept and no error text recorded; replay ends at the prefix.
    let home = Home::with_fixture(&fixture);
    run_turns(&home, &["err #autherror"]);
    let (out, text) = replay(&home, &["--speed", "10"]);
    assert!(out.status.success(), "{text}");
    assert!(
        text.contains("recorded attempt.failed, expected attempt.interrupted"),
        "{text}"
    );
    assert!(!text.contains(SENTINEL), "{text}");
}
