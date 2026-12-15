//! S1.9: credentials stay in the daemon. A sentinel key reaches the provider
//! but never the event log, the client protocol or the daemon log; auth
//! errors are recorded without headers or response bodies.

mod common;

use common::*;
use std::os::unix::fs::PermissionsExt;
use std::time::Duration;

const T: Duration = Duration::from_secs(15);

fn files_contain(home: &Home, needle: &str) -> Vec<String> {
    let mut hits = Vec::new();
    let mut stack = vec![home.path.clone()];
    while let Some(dir) = stack.pop() {
        for entry in std::fs::read_dir(&dir).unwrap().flatten() {
            let p = entry.path();
            let ft = entry.file_type().unwrap();
            if ft.is_dir() {
                stack.push(p);
            } else if ft.is_file() && p.file_name().unwrap() != "secrets.json" {
                let bytes = std::fs::read(&p).unwrap_or_default();
                if bytes.windows(needle.len()).any(|w| w == needle.as_bytes()) {
                    hits.push(p.display().to_string());
                }
            }
        }
    }
    hits
}

#[test]
fn sentinel_key_from_env_never_leaves_the_daemon() {
    let fixture = FixtureProvider::start().unwrap();
    let home = Home::with_fixture(&fixture);
    let mut d = home.command();
    d.arg("daemon")
        .stdin(std::process::Stdio::null())
        .stdout(std::process::Stdio::null())
        .stderr(std::fs::File::create(home.path.join("daemon.stderr")).unwrap());
    let _d = home.spawn_daemon_with(d);

    let mut c = Client::connect(&home);
    let s = c.open();
    c.submit("k1", &s, "use the key #words=5");
    c.watch_until(&s, 0, T, is_terminal);
    // A denied request too.
    c.submit("k2", &s, "deny #status=401");
    let ev = c.watch_until(&s, 0, T, |e| e["kind"] == "attempt.failed");
    let failed = ev.last().unwrap();
    let msg = failed["data"]["error"].as_str().unwrap();
    assert!(msg.contains("denied") && msg.contains("401"), "{msg}");
    // The provider's response body is not traced.
    assert!(!home
        .events()
        .iter()
        .any(|e| e.to_string().contains("fixture refused")));

    // The key did reach the provider, as a bearer token.
    let reqs = fixture.requests();
    assert_eq!(
        reqs[0].header("authorization"),
        Some(format!("Bearer {SENTINEL}").as_str())
    );

    // Not in the client protocol in either direction.
    let all = [&c.received[..], &c.sent[..]].concat();
    assert!(!String::from_utf8_lossy(&all).contains(SENTINEL));
    // Not in the database, WAL, logs or any other file in the home.
    let _ = home.command().arg("stop").output();
    std::thread::sleep(Duration::from_millis(300));
    assert_eq!(files_contain(&home, SENTINEL), Vec::<String>::new());
    // Nor the header name and value pair.
    assert!(files_contain(&home, "Bearer").is_empty());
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
    assert_eq!(fixture.requests().len(), 1);
    assert!(files_contain(&home, SENTINEL).is_empty());
    assert!(!String::from_utf8_lossy(&c.received).contains(SENTINEL));
}

#[test]
fn a_missing_credential_fails_before_sending_and_names_only_the_reference() {
    let fixture = FixtureProvider::start().unwrap();
    let home = Home::new();
    home.write("config.json", &fixture.config_json("SMIDDY_TEST_UNSET_KEY"));
    let _d = home.start_daemon();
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
