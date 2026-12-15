//! S1.2: racing clients produce exactly one daemon; stale sockets are only
//! replaced by the lock holder; unsafe paths, ownership and versions are
//! refused, without an embedded fallback.

mod common;

use common::*;
use std::os::fd::AsRawFd;
use std::os::unix::fs::PermissionsExt;
use std::os::unix::net::{UnixDatagram, UnixListener};
use std::process::{Command, Stdio};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Barrier};
use std::time::{Duration, Instant};

const T: Duration = Duration::from_secs(20);

fn run(home: &Home, args: &[&str]) -> std::process::Output {
    let mut cmd = home.command();
    cmd.args(args);
    home.output_within(cmd, T)
}

fn private_dir(p: &std::path::Path) {
    std::fs::create_dir_all(p).unwrap();
    std::fs::set_permissions(p, std::fs::Permissions::from_mode(0o700)).unwrap();
}

#[test]
fn ten_racing_daemons_leave_exactly_one() {
    let home = Home::new();
    private_dir(&home.path.join("logs"));
    let barrier = Arc::new(Barrier::new(10));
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
    let mut survivor = None;
    for (i, c) in children.iter_mut().enumerate() {
        match c.try_wait().unwrap() {
            Some(s) => assert!(s.success()),
            None => survivor = Some(i),
        }
    }
    let mut winner = children.remove(survivor.unwrap());
    assert_eq!(home.daemon_pid(), Some(winner.id() as i32));
    let (winners, losers) = daemon_log_pids(&home);
    assert_eq!(winners.len(), 1, "one daemon announced it is listening");
    assert_eq!(losers.len(), 9);
    let _ = winner.kill();
    let _ = winner.wait();
}

#[test]
fn ten_racing_clients_all_attach_to_one_daemon() {
    // Ten real `smiddy` clients start at the same moment with no daemon.
    let fixture = FixtureProvider::start().unwrap();
    let home = Home::with_fixture(&fixture);
    let barrier = Arc::new(Barrier::new(10));
    let handles: Vec<_> = (0..10)
        .map(|_| {
            let b = barrier.clone();
            let cmd = home.command();
            std::thread::spawn(move || {
                b.wait();
                Pty::spawn(cmd, 24, 120)
            })
        })
        .collect();
    let ptys: Vec<Pty> = handles.into_iter().map(|h| h.join().unwrap()).collect();
    for p in &ptys {
        p.wait_for("connected", T);
    }
    let pid = home.answering_pid().unwrap();
    // Every original client reports the same daemon pid on its own screen.
    for p in &ptys {
        p.wait_for(&format!("pid {pid}"), T);
    }
    let (winners, _) = daemon_log_pids(&home);
    assert_eq!(winners, vec![pid]);
    for p in ptys {
        assert!(p.quit().success());
    }
    assert_eq!(home.answering_pid(), Some(pid));
}

#[test]
fn a_contender_waits_out_the_lock_and_never_touches_the_socket() {
    let home = Home::new();
    let d = home.start_daemon();
    let pid = d.pid();
    let inode = std::fs::symlink_metadata(home.socket()).unwrap();
    // A second daemon while the first holds the lock: it exits, socket kept.
    let out = run(&home, &["daemon"]);
    assert!(out.status.success());
    assert!(String::from_utf8_lossy(&out.stderr).contains("another smiddy daemon owns this home"));
    let after = std::fs::symlink_metadata(home.socket()).unwrap();
    use std::os::unix::fs::MetadataExt;
    assert_eq!(inode.ino(), after.ino(), "socket untouched");
    let mut c = Client::try_connect(&home).unwrap();
    assert_eq!(c.hello().unwrap()["pid"], pid);
    drop(d);
}

#[test]
fn a_lock_held_by_someone_else_keeps_even_a_stale_socket() {
    let home = Home::new();
    private_dir(&home.path.join("run"));
    // A stale socket file (nobody listens) plus a lock held by another process.
    drop(UnixListener::bind(home.socket()).unwrap());
    assert!(home.socket().exists());
    let lock = std::fs::OpenOptions::new()
        .create(true)
        .truncate(false)
        .write(true)
        .open(home.path.join("run/daemon.lock"))
        .unwrap();
    assert_eq!(
        unsafe { libc::flock(lock.as_raw_fd(), libc::LOCK_EX | libc::LOCK_NB) },
        0
    );
    let out = run(&home, &["daemon"]);
    assert!(out.status.success(), "loses the race and exits");
    assert!(
        home.socket().exists(),
        "only the lock holder may replace it"
    );
    drop(lock);
}

#[test]
fn stale_socket_is_replaced_after_lock_is_won() {
    let home = Home::new();
    let d = home.start_daemon();
    let first = d.pid();
    // SIGKILL through the held Child, then reap it.
    drop(d);
    assert!(home.socket().exists(), "SIGKILL leaves the socket behind");
    assert_eq!(run(&home, &["status"]).status.code(), Some(3));
    let d2 = home.start_daemon();
    let second = d2.pid();
    assert_ne!(first, second);
}

#[test]
fn a_live_foreign_listener_is_not_stolen() {
    let home = Home::new();
    private_dir(&home.path.join("run"));
    let _listener = UnixListener::bind(home.socket()).unwrap();
    let out = run(&home, &["daemon"]);
    assert!(!out.status.success());
    let err = String::from_utf8_lossy(&out.stderr);
    assert!(err.contains("without holding the daemon lock"), "{err}");
    assert!(home.socket().exists());
}

#[test]
fn a_live_datagram_socket_is_not_unlinked() {
    let home = Home::new();
    private_dir(&home.path.join("run"));
    let _dgram = UnixDatagram::bind(home.socket()).unwrap();
    let out = run(&home, &["daemon"]);
    assert!(!out.status.success());
    assert!(
        String::from_utf8_lossy(&out.stderr).contains("cannot tell whether it is stale"),
        "{}",
        String::from_utf8_lossy(&out.stderr)
    );
    assert!(home.socket().exists());
}

#[test]
fn shutdown_removes_only_its_own_socket_and_pid_file() {
    let home = Home::new();
    let mut d = home.start_daemon();
    // Something else takes the paths while the daemon runs.
    std::fs::remove_file(home.socket()).unwrap();
    let other = UnixListener::bind(home.socket()).unwrap();
    std::fs::remove_file(home.path.join("run/daemon.pid")).unwrap();
    std::fs::write(home.path.join("run/daemon.pid"), "12345\n").unwrap();
    // SIGTERM to our own Child; it must exit cleanly within the deadline.
    unsafe { libc::kill(d.pid(), libc::SIGTERM) };
    let deadline = Instant::now() + T;
    let status = loop {
        if let Some(s) = d.0.try_wait().unwrap() {
            break s;
        }
        assert!(Instant::now() < deadline, "daemon did not stop on SIGTERM");
        std::thread::sleep(Duration::from_millis(5));
    };
    assert!(status.success(), "{status:?}");
    assert!(home.socket().exists(), "the other socket stays");
    assert_eq!(
        std::fs::read_to_string(home.path.join("run/daemon.pid")).unwrap(),
        "12345\n"
    );
    drop(other);
}

#[test]
fn pid_and_log_symlinks_are_refused_and_targets_untouched() {
    let home = Home::new();
    let target = home.path.join("precious.txt");
    std::fs::write(&target, "keep me").unwrap();
    private_dir(&home.path.join("run"));
    std::os::unix::fs::symlink(&target, home.path.join("run/daemon.pid")).unwrap();
    let out = run(&home, &["daemon"]);
    assert!(!out.status.success());
    assert!(String::from_utf8_lossy(&out.stderr).contains("symlink"));
    assert_eq!(std::fs::read_to_string(&target).unwrap(), "keep me");

    // The client's daemon log is refused the same way.
    std::fs::remove_file(home.path.join("run/daemon.pid")).unwrap();
    private_dir(&home.path.join("logs"));
    std::os::unix::fs::symlink(&target, home.path.join("logs/daemon.log")).unwrap();
    let pty = Pty::spawn(home.command(), 24, 120);
    pty.wait_for("symlink", T);
    assert!(pty.quit().success());
    assert_eq!(std::fs::read_to_string(&target).unwrap(), "keep me");
}

#[test]
fn a_non_socket_at_the_socket_path_is_refused() {
    let home = Home::new();
    private_dir(&home.path.join("run"));
    std::fs::write(home.socket(), "not a socket").unwrap();
    let out = run(&home, &["daemon"]);
    assert!(!out.status.success());
    assert!(String::from_utf8_lossy(&out.stderr).contains("not a socket"));
    let out = run(&home, &["status"]);
    assert_eq!(out.status.code(), Some(1));
    assert!(String::from_utf8_lossy(&out.stderr).contains("not a socket"));
    assert_eq!(
        std::fs::read_to_string(home.socket()).unwrap(),
        "not a socket"
    );
}

#[test]
fn warm_attach_refuses_an_unsafe_run_directory() {
    let home = Home::new();
    let d = home.start_daemon();
    // The run directory becomes group/world accessible while a daemon runs.
    std::fs::set_permissions(
        home.path.join("run"),
        std::fs::Permissions::from_mode(0o755),
    )
    .unwrap();
    for args in [&["status"][..], &["stop"][..]] {
        let out = run(&home, args);
        assert_eq!(out.status.code(), Some(1), "{args:?}");
        assert!(String::from_utf8_lossy(&out.stderr).contains("allow other users"));
    }
    let pty = Pty::spawn(home.command(), 24, 120);
    pty.wait_for("allow other users", T);
    assert!(pty.quit().success());
    drop(d);
}

#[test]
fn warm_attach_refuses_a_symlinked_run_directory() {
    let home = Home::new();
    let elsewhere = Home::new();
    let _d = elsewhere.start_daemon();
    // `run` points at another home's live daemon.
    std::os::unix::fs::symlink(elsewhere.path.join("run"), home.path.join("run")).unwrap();
    let out = run(&home, &["status"]);
    assert_eq!(out.status.code(), Some(1));
    assert!(String::from_utf8_lossy(&out.stderr).contains("symlink"));
}

/// A listener that accepts connections and never answers.
fn silent_listener(home: &Home) -> Arc<AtomicBool> {
    private_dir(&home.path.join("run"));
    let listener = UnixListener::bind(home.socket()).unwrap();
    listener.set_nonblocking(true).unwrap();
    let stop = Arc::new(AtomicBool::new(false));
    let s = stop.clone();
    std::thread::spawn(move || {
        let mut held = Vec::new();
        while !s.load(Ordering::SeqCst) {
            if let Ok((conn, _)) = listener.accept() {
                held.push(conn);
            }
            std::thread::sleep(Duration::from_millis(5));
        }
    });
    stop
}

#[test]
fn an_unresponsive_listener_times_out_instead_of_hanging() {
    let home = Home::new();
    let stop = silent_listener(&home);
    for args in [&["status"][..], &["stop"][..]] {
        let started = Instant::now();
        let out = run(&home, args);
        assert_eq!(out.status.code(), Some(1), "{args:?}");
        assert!(String::from_utf8_lossy(&out.stderr).contains("does not answer"));
        assert!(started.elapsed() < Duration::from_secs(10));
    }
    let pty = Pty::spawn(home.command(), 24, 120);
    pty.wait_for("does not answer", T);
    assert!(home.no_daemon(), "no daemon started");
    assert!(pty.quit().success());
    stop.store(true, Ordering::SeqCst);
}

/// A fake daemon answering hello with another protocol version; it serves
/// until `stop` is set and is joined by the caller.
fn incompatible_daemon(home: &Home) -> (Arc<AtomicBool>, std::thread::JoinHandle<()>) {
    private_dir(&home.path.join("run"));
    let listener = UnixListener::bind(home.socket()).unwrap();
    listener.set_nonblocking(true).unwrap();
    let stop = Arc::new(AtomicBool::new(false));
    let s = stop.clone();
    let handle = std::thread::spawn(move || {
        while !s.load(Ordering::SeqCst) {
            let Ok((conn, _)) = listener.accept() else {
                std::thread::sleep(Duration::from_millis(5));
                continue;
            };
            conn.set_nonblocking(false).unwrap();
            conn.set_read_timeout(Some(Duration::from_secs(2))).unwrap();
            use std::io::{BufRead, Write};
            let mut r = std::io::BufReader::new(conn.try_clone().unwrap());
            let mut w = conn;
            let mut line = String::new();
            if r.read_line(&mut line).unwrap_or(0) > 0 {
                let v: serde_json::Value = serde_json::from_str(&line).unwrap();
                let reply = serde_json::json!({"re": v["id"], "type": "hello", "protocol": 1, "build": "0.0.1", "pid": 4242});
                let _ = writeln!(w, "{reply}");
            }
        }
    });
    (stop, handle)
}

#[test]
fn an_incompatible_daemon_is_refused_without_fallback() {
    let home = Home::new();
    let (stop, handle) = incompatible_daemon(&home);
    let out = run(&home, &["status"]);
    assert_eq!(out.status.code(), Some(1));
    let err = String::from_utf8_lossy(&out.stderr);
    assert!(err.contains("speaks protocol 1"), "{err}");
    // The advice names something that works with the old daemon.
    assert!(err.contains("kill 4242"), "{err}");

    // The TUI client also refuses and does not start its own daemon.
    let pty = Pty::spawn(home.command(), 24, 120);
    pty.wait_for("speaks protocol 1", T);
    let (started, _) = daemon_log_pids(&home);
    assert!(started.is_empty(), "no daemon was started: {started:?}");
    assert!(pty.quit().success());
    stop.store(true, Ordering::SeqCst);
    handle.join().unwrap();
}

#[test]
fn daemon_creates_private_files_under_a_permissive_umask() {
    let home = Home::new();
    let mut cmd = home.command();
    cmd.arg("daemon")
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::null());
    // Run the daemon through a shell that loosens the inherited umask. Every
    // file must still end up owner-only (explicit modes plus the daemon's
    // own umask cover what SQLite creates).
    let mut shell = Command::new("/bin/sh");
    shell
        .arg("-c")
        .arg("umask 000; exec \"$0\" daemon")
        .arg(bin())
        .env("SMIDDY_HOME", &home.path)
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::null());
    private_dir(&home.path.join("logs"));
    shell.stderr(
        std::fs::OpenOptions::new()
            .create(true)
            .append(true)
            .open(home.path.join("logs/daemon.log"))
            .unwrap(),
    );
    let _d = home.spawn_daemon_with(shell);
    drop(cmd);
    // The daemon's own umask, observed directly: independent of the
    // explicit modes and chmods that also protect each file.
    let log = std::fs::read_to_string(home.path.join("logs/daemon.log")).unwrap();
    assert!(log.contains("umask 077"), "{log}");
    let mode = |p: &str| {
        std::fs::metadata(home.path.join(p))
            .unwrap()
            .permissions()
            .mode()
            & 0o777
    };
    // Files the daemon creates with default modes are owner-only.
    assert_eq!(mode("run/daemon.pid"), 0o600);
    assert_eq!(mode("run/daemon.lock"), 0o600);
    assert_eq!(mode("data/events.sqlite"), 0o600);
    // SQLite's own sidecar files too (created by SQLite, not by smiddy).
    let mut c = Client::connect(&home);
    c.open();
    assert_eq!(mode("data/events.sqlite-wal"), 0o600);
    assert_eq!(mode("data/events.sqlite-shm"), 0o600);
    assert_eq!(mode("config.json"), 0o600);
    assert_eq!(mode("run"), 0o700);
    assert_eq!(mode("prompts") & 0o022, 0);
}

#[test]
fn cleanup_never_signals_a_pid_taken_only_from_a_file() {
    // A sleeper we own stands in for an unrelated process whose pid ends up
    // in a stale pid file while no daemon serves the home.
    let mut sleeper = Command::new("/bin/sleep").arg("30").spawn().unwrap();
    let pid = sleeper.id() as i32;
    {
        let home = Home::new();
        private_dir(&home.path.join("run"));
        std::fs::write(home.path.join("run/daemon.pid"), format!("{pid}\n")).unwrap();
        // Hold the lock too, so a lock-based check would think it owned.
        let lock = std::fs::OpenOptions::new()
            .create(true)
            .truncate(false)
            .write(true)
            .open(home.path.join("run/daemon.lock"))
            .unwrap();
        assert_eq!(
            unsafe { libc::flock(lock.as_raw_fd(), libc::LOCK_EX | libc::LOCK_NB) },
            0
        );
        assert_eq!(home.daemon_state(), DaemonState::Absent);
        assert!(home.stop_detached_daemon(T));
        // A live listener that is not a smiddy daemon is Unknown, and
        // cleanup leaves it and everything else alone.
        let _listener = UnixListener::bind(home.socket()).unwrap();
        assert!(matches!(home.daemon_state(), DaemonState::Unknown(_)));
        assert!(!home.stop_detached_daemon(Duration::from_millis(300)));
        drop(lock);
        // Home drops here and runs its cleanup as well.
    }
    assert!(
        sleeper.try_wait().unwrap().is_none(),
        "unrelated process was signalled"
    );
    sleeper.kill().unwrap();
    sleeper.wait().unwrap();
}

#[test]
fn cleanup_of_a_home_with_a_symlinked_run_dir_leaves_the_other_daemon_alone() {
    // Another home's live daemon, which we hold through its Child handle.
    let fixture = FixtureProvider::start().unwrap();
    let other = Home::with_fixture(&fixture);
    let mut other_daemon = other.start_daemon();
    let other_pid = other_daemon.pid();
    {
        // A home whose run/ points at the other home's run/: socket, hello
        // and pid file all name the other daemon.
        let home = Home::new();
        std::os::unix::fs::symlink(other.path.join("run"), home.path.join("run")).unwrap();
        assert!(matches!(home.daemon_state(), DaemonState::Unknown(_)));
        assert!(!home.stop_detached_daemon(Duration::from_millis(300)));
        // Home drops here and runs its cleanup as well.
    }
    assert!(
        other_daemon.0.try_wait().unwrap().is_none(),
        "the other home's daemon was stopped or signalled"
    );
    assert_eq!(other.answering_pid(), Some(other_pid));
    assert!(
        other.path.join("run/smiddy.sock").exists(),
        "target untouched"
    );
}

#[test]
fn cleanup_of_a_home_whose_root_became_a_symlink_leaves_the_other_daemon_alone() {
    let fixture = FixtureProvider::start().unwrap();
    let other = Home::with_fixture(&fixture);
    let mut other_daemon = other.start_daemon();
    let other_pid = other_daemon.pid();
    let mut c = Client::connect(&other);
    let s = c.open();
    c.submit("busy", &s, "forever #words=1 #hang");
    {
        // A home whose own directory is replaced by a link to the other
        // home after the test created it.
        let home = Home::new();
        std::fs::remove_dir(&home.path).unwrap();
        std::os::unix::fs::symlink(&other.path, &home.path).unwrap();
        assert!(!home.stop_detached_daemon(Duration::from_millis(300)));
        // Home drops here and runs its cleanup as well; remove_dir_all on
        // a symlink removes only the link.
    }
    assert!(
        other_daemon.0.try_wait().unwrap().is_none(),
        "the other home's daemon was stopped"
    );
    assert_eq!(other.answering_pid(), Some(other_pid));
    assert_eq!(
        other
            .kinds()
            .iter()
            .filter(|k| *k == "attempt.cancelled")
            .count(),
        0,
        "the other home's reply was cancelled"
    );
}

#[test]
fn cleanup_stops_a_client_started_daemon_gracefully_not_by_signal() {
    // A daemon a client started, with a reply that never ends. Killing it
    // by pid would leave its socket and pid file behind and record nothing;
    // asking it (cancel, then stop) records the cancel and removes both.
    let fixture = FixtureProvider::start().unwrap();
    let home = Home::with_fixture(&fixture);
    let mut pty = Pty::spawn(home.command(), 24, 120);
    pty.wait_for("connected", T);
    pty.type_text("forever #words=1 #hang\r");
    pty.wait_for("word1", T);
    assert!(pty.quit().success());
    assert!(
        home.stop_detached_daemon(T),
        "the daemon stopped on request"
    );
    assert_eq!(home.daemon_state(), DaemonState::Absent);
    assert!(
        !home.socket().exists(),
        "socket removed by the daemon itself"
    );
    assert!(
        !home.path.join("run/daemon.pid").exists(),
        "pid file removed"
    );
    let kinds = home.kinds();
    assert!(kinds.iter().any(|k| k == "attempt.cancelled"), "{kinds:?}");
    assert!(
        !kinds.iter().any(|k| k == "attempt.interrupted"),
        "{kinds:?}"
    );
}
