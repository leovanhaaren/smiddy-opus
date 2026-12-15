//! S1.2: racing clients produce exactly one daemon; stale sockets are only
//! replaced by the lock holder; unsafe sockets and versions are refused.

mod common;

use common::*;
use std::os::unix::net::UnixListener;
use std::process::Stdio;
use std::time::{Duration, Instant};

fn status(home: &Home) -> std::process::Output {
    home.command().arg("status").output().unwrap()
}

#[test]
fn ten_racing_clients_start_exactly_one_daemon() {
    let home = Home::new();
    std::os::unix::fs::DirBuilderExt::mode(&mut std::fs::DirBuilder::new(), 0o700)
        .create(home.path.join("logs"))
        .unwrap();
    let barrier = std::sync::Arc::new(std::sync::Barrier::new(10));
    let handles: Vec<_> = (0..10)
        .map(|_| {
            let b = barrier.clone();
            let mut cmd = home.command();
            cmd.arg("daemon")
                .stdin(Stdio::null())
                .stdout(Stdio::null())
                .stderr(
                    std::fs::OpenOptions::new()
                        .create(true)
                        .append(true)
                        .open(home.path.join("logs/daemon.log"))
                        .unwrap(),
                );
            std::thread::spawn(move || {
                b.wait();
                cmd.spawn().unwrap()
            })
        })
        .collect();
    let mut children: Vec<_> = handles.into_iter().map(|h| h.join().unwrap()).collect();
    home.wait_ready();

    // Losers exit on their own, successfully.
    let deadline = Instant::now() + Duration::from_secs(10);
    let mut exited = 0;
    while Instant::now() < deadline {
        exited = children
            .iter_mut()
            .map(|c| c.try_wait().unwrap().is_some())
            .filter(|done| *done)
            .count();
        if exited == 9 {
            break;
        }
        std::thread::sleep(Duration::from_millis(10));
    }
    assert_eq!(exited, 9, "nine daemons must give way");
    let mut survivors = Vec::new();
    for c in children.iter_mut() {
        if c.try_wait().unwrap().is_none() {
            survivors.push(c.id() as i32);
        }
    }
    assert_eq!(survivors.len(), 1);
    assert_eq!(home.daemon_pid(), Some(survivors[0]));
    for c in children.iter_mut() {
        if let Some(s) = c.try_wait().unwrap() {
            assert!(s.success());
        }
    }
    let (winners, losers) = daemon_log_pids(&home);
    assert_eq!(winners.len(), 1, "one daemon announced it is listening");
    assert_eq!(
        losers.len(),
        9,
        "{}",
        std::fs::read_to_string(home.path.join("logs/daemon.log")).unwrap()
    );
}

#[test]
fn ten_racing_status_free_clients_share_one_daemon() {
    // The client path: ten `smiddy` clients in PTYs start at once.
    let fixture = FixtureProvider::start().unwrap();
    let home = Home::with_fixture(&fixture);
    let ptys: Vec<_> = (0..10)
        .map(|_| Pty::spawn(home.command(), 24, 80))
        .collect();
    for p in &ptys {
        p.wait_for("connected", Duration::from_secs(20));
    }
    let pid = home.daemon_pid().unwrap();
    let mut seen = std::collections::HashSet::new();
    for _ in &ptys {
        let mut c = Client::try_connect(&home).unwrap();
        let h = c.hello().unwrap();
        seen.insert(h["pid"].as_i64().unwrap());
    }
    assert_eq!(seen.into_iter().collect::<Vec<_>>(), vec![pid as i64]);
    let (winners, _) = daemon_log_pids(&home);
    assert_eq!(winners, vec![pid]);
    for p in ptys {
        assert!(p.quit().success());
    }
    assert!(alive(pid));
}

#[test]
fn stale_socket_is_replaced_after_lock_is_won() {
    let home = Home::new();
    let d = home.start_daemon();
    let first = home.daemon_pid().unwrap();
    home.kill_daemon(libc::SIGKILL);
    drop(d);
    assert!(home.socket().exists(), "SIGKILL leaves the socket behind");
    assert_eq!(
        status(&home).status.code(),
        Some(3),
        "status reports not running"
    );
    let _d2 = home.start_daemon();
    let second = home.daemon_pid().unwrap();
    assert_ne!(first, second);
}

#[test]
fn a_live_foreign_listener_is_not_stolen() {
    let home = Home::new();
    let _ = home.command().arg("version").output().unwrap();
    std::fs::create_dir_all(home.path.join("run")).unwrap();
    std::fs::set_permissions(
        home.path.join("run"),
        std::os::unix::fs::PermissionsExt::from_mode(0o700),
    )
    .unwrap();
    let _listener = UnixListener::bind(home.socket()).unwrap();
    let out = home.command().arg("daemon").output().unwrap();
    assert!(!out.status.success());
    let err = String::from_utf8_lossy(&out.stderr);
    assert!(err.contains("without holding the daemon lock"), "{err}");
    assert!(home.socket().exists());
}

#[test]
fn a_non_socket_at_the_socket_path_is_refused() {
    let home = Home::new();
    std::fs::create_dir_all(home.path.join("run")).unwrap();
    std::fs::set_permissions(
        home.path.join("run"),
        std::os::unix::fs::PermissionsExt::from_mode(0o700),
    )
    .unwrap();
    std::fs::write(home.socket(), "not a socket").unwrap();
    let out = home.command().arg("daemon").output().unwrap();
    assert!(!out.status.success());
    assert!(String::from_utf8_lossy(&out.stderr).contains("not a socket"));
    let out = status(&home);
    assert_eq!(out.status.code(), Some(1));
    assert!(String::from_utf8_lossy(&out.stderr).contains("not a socket"));
    assert_eq!(
        std::fs::read_to_string(home.socket()).unwrap(),
        "not a socket"
    );
}

#[test]
fn an_incompatible_daemon_is_refused_without_fallback() {
    // A fake daemon answering hello with another protocol version.
    let home = Home::new();
    std::fs::create_dir_all(home.path.join("run")).unwrap();
    std::fs::set_permissions(
        home.path.join("run"),
        std::os::unix::fs::PermissionsExt::from_mode(0o700),
    )
    .unwrap();
    let listener = UnixListener::bind(home.socket()).unwrap();
    std::thread::spawn(move || {
        for s in listener.incoming() {
            let Ok(s) = s else { return };
            std::thread::spawn(move || {
                use std::io::{BufRead, Write};
                let mut r = std::io::BufReader::new(s.try_clone().unwrap());
                let mut w = s;
                let mut line = String::new();
                while r.read_line(&mut line).unwrap_or(0) > 0 {
                    let v: serde_json::Value = serde_json::from_str(&line).unwrap();
                    let reply = serde_json::json!({"re": v["id"], "type": "hello", "protocol": 2, "build": "9.9.9", "pid": 1});
                    let _ = writeln!(w, "{reply}");
                    line.clear();
                }
            });
        }
    });
    let out = status(&home);
    assert_eq!(out.status.code(), Some(1));
    let err = String::from_utf8_lossy(&out.stderr);
    assert!(err.contains("protocol 2"), "{err}");

    // The TUI client also refuses and does not start its own daemon.
    let pty = Pty::spawn(home.command(), 24, 80);
    pty.wait_for("protocol 2", Duration::from_secs(10));
    assert!(home.daemon_pid().is_none(), "no daemon was started");
    assert!(pty.quit().success());
}
