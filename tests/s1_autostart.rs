//! S1.1: `smiddy` starts the daemon detached, connects over a private socket
//! with a versioned hello, and keeps keys typed before the connection.

mod common;

use common::*;
use std::os::unix::fs::{MetadataExt, PermissionsExt};
use std::time::Duration;

const T: Duration = Duration::from_secs(20);

fn mode(p: &std::path::Path) -> u32 {
    std::fs::metadata(p).unwrap().permissions().mode() & 0o777
}

#[test]
fn client_starts_detached_daemon_and_keeps_early_keys() {
    let fixture = FixtureProvider::start().unwrap();
    let home = Home::with_fixture(&fixture);
    let mut cmd = home.command();
    // Hold the connection back so the pre-connect state is observable.
    cmd.env("SMIDDY_TEST_CONNECT_DELAY_MS", "700");
    let mut pty = Pty::spawn(cmd, 24, 80);

    // Keys typed right away, before the first frame and before any daemon.
    pty.type_text("hello ");
    pty.wait_for("starting smiddy daemon", T);
    assert!(
        !home.socket().exists(),
        "no daemon before the client connects"
    );
    pty.type_text("early");
    let screen = pty.wait_for_fn(T, |s| s.contains("hello early"));
    assert!(screen.contains("starting smiddy daemon"), "{screen}");

    // Submitting before the daemon is ready queues the prompt.
    pty.type_text("\r");
    pty.wait_for("waiting to be sent", T);

    pty.wait_for("connected", T);
    pty.wait_for("You said: hello early.", T);
    pty.wait_for_fn(T, |s| !s.contains("streaming...") && s.contains("word12."));

    // Private layout and socket.
    assert_eq!(mode(&home.path.join("run")), 0o700);
    assert_eq!(mode(&home.path.join("data")), 0o700);
    assert_eq!(mode(&home.socket()), 0o600);
    assert_eq!(mode(&home.db()), 0o600);
    let me = unsafe { libc::geteuid() };
    assert_eq!(std::fs::metadata(home.socket()).unwrap().uid(), me);

    // The daemon is the same executable, detached into its own session.
    let daemon = home.daemon_pid().expect("daemon pid");
    let client = pty.child.id() as i32;
    assert_ne!(daemon, client);
    let (dsid, csid) = unsafe { (libc::getsid(daemon), libc::getsid(client)) };
    assert_eq!(dsid, daemon, "daemon leads its own session");
    assert_ne!(dsid, csid);

    // Versioned hello names protocol and build.
    let mut c = Client::try_connect(&home).unwrap();
    let hello = c.hello().unwrap();
    assert_eq!(hello["protocol"], 5);
    assert_eq!(hello["build"], smiddy::ids::BUILD);
    assert_eq!(hello["pid"], daemon);

    // Closing the client leaves the daemon running.
    assert!(pty.quit().success());
    std::thread::sleep(Duration::from_millis(100));
    assert_eq!(home.answering_pid(), Some(daemon));
}

#[test]
fn hello_must_come_first_and_match_protocol() {
    let home = Home::new();
    let _d = home.start_daemon();
    let mut c = Client::try_connect(&home).unwrap();
    let r = c.call(serde_json::json!({"type": "status"}));
    assert_eq!(r["code"], "hello_required");

    // Both a newer and an older (protocols 1-4, pre-release) client are
    // refused; a protocol 4 peer ignores a named cancel's turn and attempt.
    for v in [99, 1, 2, 3, 4] {
        let mut c = Client::try_connect(&home).unwrap();
        let r = c.call(serde_json::json!({"type": "hello", "protocol": v, "build": "other"}));
        assert_eq!(r["code"], "incompatible", "{v}: {r}");
    }
}

#[test]
fn a_database_from_a_pre_release_build_is_refused_untouched() {
    let home = Home::new();
    std::fs::create_dir_all(home.path.join("data")).unwrap();
    std::fs::set_permissions(
        home.path.join("data"),
        std::fs::Permissions::from_mode(0o700),
    )
    .unwrap();
    let db = home.db();
    {
        let c = rusqlite::Connection::open(&db).unwrap();
        c.execute_batch(
            "CREATE TABLE meta (key TEXT PRIMARY KEY, value TEXT NOT NULL);
             INSERT INTO meta VALUES ('schema_version', '1');
             CREATE TABLE turns (session TEXT, turn INTEGER, status TEXT,
                 cancel_requested INTEGER NOT NULL DEFAULT 0);",
        )
        .unwrap();
    }
    let before = std::fs::read(&db).unwrap();
    let mut cmd = home.command();
    cmd.arg("daemon");
    let out = home.output_within(cmd, Duration::from_secs(20));
    assert!(!out.status.success());
    let err = String::from_utf8_lossy(&out.stderr);
    assert!(err.contains("schema version 1"), "{err}");
    assert!(err.contains("data/"), "{err}");
    assert_eq!(std::fs::read(&db).unwrap(), before, "database unchanged");
    for ext in ["sqlite-wal", "sqlite-shm", "sqlite-journal"] {
        assert!(!db.with_extension(ext).exists(), "{ext} created");
    }
    assert!(!home.socket().exists());
}

#[test]
fn unsafe_home_is_refused() {
    let home = Home::new();
    std::fs::create_dir(home.path.join("run")).unwrap();
    std::fs::set_permissions(
        home.path.join("run"),
        std::fs::Permissions::from_mode(0o777),
    )
    .unwrap();
    let mut cmd = home.command();
    cmd.arg("daemon");
    let out = home.output_within(cmd, Duration::from_secs(20));
    assert!(!out.status.success());
    let err = String::from_utf8_lossy(&out.stderr);
    assert!(err.contains("allow other users"), "{err}");
    assert!(!home.socket().exists());
}

#[test]
fn overlong_socket_path_is_refused_with_advice() {
    let home = Home::new();
    let deep = home.path.join("x".repeat(110));
    let mut cmd = std::process::Command::new(bin());
    cmd.arg("daemon").env("SMIDDY_HOME", &deep);
    let out = home.output_within(cmd, Duration::from_secs(20));
    assert!(!out.status.success());
    let err = String::from_utf8_lossy(&out.stderr);
    assert!(err.contains("shorter directory"), "{err}");
}
