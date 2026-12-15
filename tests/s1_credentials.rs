//! S1.9: credentials stay in the daemon. A sentinel key reaches the provider
//! but never the event log, the client protocol or the daemon's output;
//! auth errors are recorded without headers or response bodies, also when a
//! provider echoes the key inside a successful (HTTP 200) stream.

mod common;

use common::*;
use std::os::unix::fs::PermissionsExt;
use std::time::Duration;

const T: Duration = Duration::from_secs(15);

/// Files in the home containing `needle`, read while the daemon still runs
/// (the WAL is live). Unreadable files fail the test instead of passing.
fn files_contain(home: &Home, needle: &str) -> Vec<String> {
    let mut hits = Vec::new();
    let mut stack = vec![home.path.clone()];
    while let Some(dir) = stack.pop() {
        for entry in std::fs::read_dir(&dir).unwrap() {
            let entry = entry.unwrap();
            let p = entry.path();
            let ft = entry.file_type().unwrap();
            if ft.is_dir() {
                stack.push(p);
            } else if ft.is_file() && p.file_name().unwrap() != "secrets.json" {
                let bytes = std::fs::read(&p)
                    .unwrap_or_else(|e| panic!("cannot read {}: {e}", p.display()));
                if bytes.windows(needle.len()).any(|w| w == needle.as_bytes()) {
                    hits.push(p.display().to_string());
                }
            }
        }
    }
    hits
}

fn daemon_with_captured_stderr(home: &Home) -> (Daemon, std::path::PathBuf) {
    let stderr = home.path.join("daemon.stderr");
    let mut d = home.command();
    d.arg("daemon")
        .stdin(std::process::Stdio::null())
        .stdout(std::process::Stdio::null())
        .stderr(std::fs::File::create(&stderr).unwrap());
    (home.spawn_daemon_with(d), stderr)
}

#[test]
fn sentinel_key_from_env_never_leaves_the_daemon() {
    let fixture = FixtureProvider::start().unwrap();
    let home = Home::with_fixture(&fixture);
    let (_d, stderr) = daemon_with_captured_stderr(&home);

    let mut c = Client::connect(&home);
    let s = c.open();
    c.submit("k1", &s, "use the key #words=5");
    c.watch_until(&s, 0, T, is_terminal);
    // An HTTP-level denial.
    c.submit("k2", &s, "deny #status=401");
    let ev = c.watch_until(&s, 0, T, |e| e["kind"] == "attempt.failed");
    let msg = ev.last().unwrap()["data"]["error"]
        .as_str()
        .unwrap()
        .to_string();
    assert!(msg.contains("denied") && msg.contains("401"), "{msg}");
    // An in-stream error that echoes the bearer token back.
    c.submit("k3", &s, "echo the key #autherror");
    let ev = c.watch_until(&s, 0, T, |e| {
        e["kind"] == "attempt.failed" && e["turn"] == 3
    });
    let msg = ev.last().unwrap()["data"]["error"]
        .as_str()
        .unwrap()
        .to_string();
    assert!(msg.contains("denied") && msg.contains("401"), "{msg}");
    // The text that came before the error is still recorded.
    assert!(frames_text(&home.events()).contains("Hel"));
    // The key echoed as the error code instead of the message.
    c.submit("k4", &s, "echo the key in the code #autherror=code");
    let ev = c.watch_until(&s, 0, T, |e| {
        e["kind"] == "attempt.failed" && e["turn"] == 4
    });
    let msg = ev.last().unwrap()["data"]["error"]
        .as_str()
        .unwrap()
        .to_string();
    assert!(!msg.contains(SENTINEL), "{msg}");

    // The key did reach the provider, as a bearer token.
    let reqs = fixture.requests();
    assert_eq!(
        reqs[0].header("authorization"),
        Some(format!("Bearer {SENTINEL}").as_str())
    );

    // Not in the client protocol in either direction.
    let all = [&c.received[..], &c.sent[..]].concat();
    assert!(!String::from_utf8_lossy(&all).contains(SENTINEL));
    // Not in the live database, WAL, logs or the daemon's stderr, read while
    // the daemon still runs.
    assert_eq!(files_contain(&home, SENTINEL), Vec::<String>::new());
    assert!(files_contain(&home, "Bearer").is_empty());
    // Provider error bodies are not traced anywhere either.
    assert!(files_contain(&home, "fixture refused").is_empty());
    assert!(files_contain(&home, "Invalid credentials").is_empty());
    assert!(stderr.exists());

    // And still not after shutdown and checkpoint: stop, then wait for
    // this test's own daemon process to exit before scanning again.
    let pid = _d.pid();
    let mut stop = home.command();
    stop.arg("stop");
    assert!(home.output_within(stop, T).status.success());
    let mut d = _d;
    let deadline = std::time::Instant::now() + T;
    while d.0.try_wait().unwrap().is_none() {
        assert!(
            std::time::Instant::now() < deadline,
            "daemon {pid} did not stop"
        );
        std::thread::sleep(Duration::from_millis(10));
    }
    assert_eq!(files_contain(&home, SENTINEL), Vec::<String>::new());
}

#[test]
fn secrets_file_reference_works_and_must_be_private() {
    let fixture = FixtureProvider::start().unwrap();
    let home = Home::new();
    let cfg = fixture
        .config_json("unused")
        .replace(r#"{"env":"unused"}"#, r#"{"secret":"fixture"}"#);
    assert!(cfg.contains(r#""secret":"fixture""#));
    home.write("config.json", &cfg);
    let secrets = home.path.join("secrets.json");
    std::fs::write(&secrets, format!(r#"{{"fixture": "{SENTINEL}"}}"#)).unwrap();
    std::fs::set_permissions(&secrets, std::fs::Permissions::from_mode(0o600)).unwrap();

    let _d = home.start_daemon();
    let mut c = Client::connect(&home);
    let s = c.open();
    c.submit("s1", &s, "secret #words=1");
    let ev = c.watch_until(&s, 0, T, is_terminal);
    assert_eq!(ev.last().unwrap()["kind"], "attempt.settled");
    assert_eq!(
        fixture.requests()[0].header("authorization"),
        Some(format!("Bearer {SENTINEL}").as_str())
    );

    // A world-readable secrets file is refused before anything is sent.
    std::fs::set_permissions(&secrets, std::fs::Permissions::from_mode(0o644)).unwrap();
    c.submit("s2", &s, "again");
    let ev = c.watch_until(&s, 0, T, |e| e["kind"] == "attempt.failed");
    let msg = ev.last().unwrap()["data"]["error"]
        .as_str()
        .unwrap()
        .to_string();
    assert!(msg.contains("mode 600"), "{msg}");

    // A symlink to an otherwise acceptable file is refused too.
    let real = home.path.join("real-secrets.json");
    std::fs::write(&real, format!(r#"{{"fixture": "{SENTINEL}"}}"#)).unwrap();
    std::fs::set_permissions(&real, std::fs::Permissions::from_mode(0o600)).unwrap();
    std::fs::remove_file(&secrets).unwrap();
    std::os::unix::fs::symlink(&real, &secrets).unwrap();
    c.submit("s3", &s, "via link");
    let ev = c.watch_until(&s, 0, T, |e| {
        e["kind"] == "attempt.failed" && e["turn"] == 3
    });
    let msg = ev.last().unwrap()["data"]["error"]
        .as_str()
        .unwrap()
        .to_string();
    assert!(msg.contains("mode 600"), "{msg}");

    assert_eq!(fixture.requests().len(), 1);
    assert!(!String::from_utf8_lossy(&c.received).contains(SENTINEL));
    std::fs::remove_file(&real).unwrap();
    assert!(files_contain(&home, SENTINEL).is_empty());
}

#[test]
fn a_missing_credential_fails_before_sending_and_names_only_the_reference() {
    let fixture = FixtureProvider::start().unwrap();
    let home = Home::new();
    home.write("config.json", &fixture.config_json("SMIDDY_TEST_UNSET_KEY"));
    let mut cmd = home.command();
    cmd.env_remove("SMIDDY_TEST_UNSET_KEY")
        .arg("daemon")
        .stdin(std::process::Stdio::null())
        .stdout(std::process::Stdio::null())
        .stderr(std::process::Stdio::null());
    let _d = home.spawn_daemon_with(cmd);
    let mut c = Client::connect(&home);
    let s = c.open();
    c.submit("m1", &s, "no key");
    let ev = c.watch_until(&s, 0, T, is_terminal);
    let last = ev.last().unwrap();
    assert_eq!(last["kind"], "attempt.failed");
    assert!(last["data"]["error"]
        .as_str()
        .unwrap()
        .contains("SMIDDY_TEST_UNSET_KEY"));
    assert!(fixture.requests().is_empty());
}
