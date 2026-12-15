//! Shared helpers for integration tests: a fresh short `SMIDDY_HOME`, the
//! real `smiddy` binary in daemon or client mode, a line protocol client
//! that records raw bytes, and a PTY driver backed by a vt100 screen.
#![allow(dead_code)]

use serde_json::{json, Value};
use std::io::{BufRead, BufReader, Read, Write};
use std::os::fd::{FromRawFd, OwnedFd};
use std::os::unix::fs::PermissionsExt;
use std::os::unix::net::UnixStream;
use std::os::unix::process::CommandExt;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

pub use smiddy::dev::FixtureProvider;

pub const KEY_ENV: &str = "SMIDDY_TEST_PROVIDER_KEY";
pub const SENTINEL: &str = "sk-smiddy-sentinel-7f3a9c1e5b2d4086";

/// The binary under test; the bench passes its own build in `SMIDDY_BIN`.
pub fn bin() -> String {
    match option_env!("CARGO_BIN_EXE_smiddy") {
        Some(b) => b.to_string(),
        None => std::env::var("SMIDDY_BIN").expect("SMIDDY_BIN names the smiddy binary"),
    }
}

/// A private, short home directory removed on drop, together with the
/// daemon it may have started.
pub struct Home {
    pub path: PathBuf,
    owned: Mutex<Vec<Daemon>>,
    /// Device and inode of the directory this test created, so cleanup
    /// can tell when `path` no longer is that directory.
    identity: (u64, u64),
}

impl Home {
    pub fn new() -> Home {
        // Unix socket paths are limited to ~104 bytes on macOS; `$TMPDIR` there
        // is long, so use /tmp directly.
        let base = Path::new("/tmp");
        for _ in 0..100 {
            let name = format!("smiddy-t-{}", smiddy::ids::new_id("h"));
            let path = base.join(&name[..name.len().min(40)]);
            if std::fs::create_dir(&path).is_ok() {
                std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o700)).unwrap();
                let identity = dir_identity(&path).expect("new home");
                return Home {
                    path,
                    owned: Mutex::new(Vec::new()),
                    identity,
                };
            }
        }
        panic!("cannot create a temporary home");
    }

    /// A home whose config points at the given fixture provider.
    pub fn with_fixture(fixture: &FixtureProvider) -> Home {
        let home = Home::new();
        home.write("config.json", &fixture.config_json(KEY_ENV));
        home
    }

    pub fn write(&self, rel: &str, content: &str) {
        let p = self.path.join(rel);
        if let Some(parent) = p.parent() {
            std::fs::create_dir_all(parent).unwrap();
        }
        std::fs::write(&p, content).unwrap();
    }

    pub fn socket(&self) -> PathBuf {
        self.path.join("run/smiddy.sock")
    }

    pub fn db(&self) -> PathBuf {
        self.path.join("data/events.sqlite")
    }

    pub fn daemon_pid(&self) -> Option<i32> {
        std::fs::read_to_string(self.path.join("run/daemon.pid"))
            .ok()?
            .trim()
            .parse()
            .ok()
    }

    pub fn command(&self) -> Command {
        let mut c = Command::new(bin());
        c.env("SMIDDY_HOME", &self.path)
            .env(KEY_ENV, SENTINEL)
            .env_remove("SMIDDY_TEST_CONNECT_DELAY_MS")
            .env_remove("SMIDDY_TEST_HOOKS")
            // Never let a test reach a real provider with the user's key.
            .env_remove("OPENROUTER_API_KEY");
        c
    }

    /// `command()` with one argument, such as a control verb.
    pub fn command_with(&self, arg: &str) -> Command {
        let mut c = self.command();
        c.arg(arg);
        c
    }

    /// Start `smiddy daemon` directly and wait until it answers.
    pub fn start_daemon(&self) -> Daemon {
        self.start_daemon_env(&[])
    }

    /// Start the daemon with extra environment (for example test hooks).
    pub fn start_daemon_env(&self, env: &[(&str, &str)]) -> Daemon {
        let mut cmd = self.command();
        for (k, v) in env {
            cmd.env(k, v);
        }
        cmd.arg("daemon")
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .process_group(0);
        let child = spawn_child(&mut cmd).unwrap();
        self.wait_ready();
        Daemon(child)
    }

    /// Start a daemon that `Home` owns and stops on drop.
    pub fn spawn_daemon_detached(&self) {
        let d = self.start_daemon();
        self.owned.lock().unwrap().push(d);
    }

    /// Spawn the daemon with a prepared command and wait until it answers.
    pub fn spawn_daemon_with(&self, mut cmd: Command) -> Daemon {
        let child = spawn_child(&mut cmd).unwrap();
        self.wait_ready();
        Daemon(child)
    }

    pub fn wait_ready(&self) {
        let deadline = Instant::now() + Duration::from_secs(10);
        while Instant::now() < deadline {
            if let Ok(mut c) = Client::try_connect(self) {
                if c.hello().is_ok() {
                    return;
                }
            }
            std::thread::sleep(Duration::from_millis(10));
        }
        panic!("daemon did not become ready");
    }

    /// Whether this home's `run/` may be trusted at all: a real directory
    /// (not a symlink) owned by us. Anything else is never acted on.
    fn run_dir_is_ours(&self) -> bool {
        use std::os::unix::fs::MetadataExt;
        // The home itself must still be the directory this test created,
        // not a link to (or a replacement by) another home.
        if dir_identity(&self.path) != Some(self.identity) {
            return false;
        }
        match std::fs::symlink_metadata(self.path.join("run")) {
            Ok(m) => m.file_type().is_dir() && m.uid() == unsafe { libc::geteuid() },
            Err(_) => false,
        }
    }

    /// What answers on this home's socket. Informational only: nothing in
    /// these helpers ever signals a pid learned from a file, a hello or the
    /// kernel's peer credentials.
    pub fn daemon_state(&self) -> DaemonState {
        if !self.run_dir_is_ours() {
            return match std::fs::symlink_metadata(self.path.join("run")) {
                Err(e) if e.kind() == std::io::ErrorKind::NotFound => DaemonState::Absent,
                _ => DaemonState::Unknown("run/ is not a private directory".into()),
            };
        }
        let socket = self.socket();
        match std::fs::symlink_metadata(&socket) {
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => return DaemonState::Absent,
            Err(e) => return DaemonState::Unknown(format!("socket: {e}")),
            Ok(_) => {}
        }
        let stream = match UnixStream::connect(&socket) {
            Ok(s) => s,
            Err(e) if e.raw_os_error() == Some(libc::ECONNREFUSED) => return DaemonState::Absent,
            Err(e) => return DaemonState::Unknown(format!("connect: {e}")),
        };
        match hello_on(stream) {
            Ok(h) => match h["pid"].as_i64() {
                Some(p) => DaemonState::Answering(p as i32),
                None => DaemonState::Unknown(format!("hello without pid: {h}")),
            },
            Err(e) => DaemonState::Unknown(format!("hello: {e}")),
        }
    }

    /// The pid a daemon on this home reports in its hello, for comparing
    /// daemons in assertions. Panics when something unexpected answers.
    pub fn answering_pid(&self) -> Option<i32> {
        match self.daemon_state() {
            DaemonState::Answering(p) => Some(p),
            DaemonState::Absent => None,
            DaemonState::Unknown(why) => panic!("unexpected daemon state: {why}"),
        }
    }

    /// True when no smiddy daemon answers on this home's socket.
    pub fn no_daemon(&self) -> bool {
        !matches!(self.daemon_state(), DaemonState::Answering(_))
    }

    /// Wait until nothing listens on this home's socket any more.
    pub fn wait_no_daemon(&self, timeout: Duration) -> bool {
        let deadline = Instant::now() + timeout;
        loop {
            if matches!(self.daemon_state(), DaemonState::Absent) {
                return true;
            }
            if Instant::now() > deadline {
                return false;
            }
            std::thread::sleep(Duration::from_millis(5));
        }
    }

    /// Stop a daemon this test did not spawn itself (one the client
    /// auto-started) the way a user would: `smiddy cancel` then `smiddy
    /// stop`, over this home's own socket, which the binary refuses to use
    /// unless the home and `run/` are private and not symlinks. No process
    /// is signalled. Returns whether the socket stopped answering in time.
    pub fn stop_detached_daemon(&self, timeout: Duration) -> bool {
        if !self.run_dir_is_ours() {
            return matches!(self.daemon_state(), DaemonState::Absent);
        }
        if matches!(self.daemon_state(), DaemonState::Absent) {
            return true;
        }
        for verb in ["cancel", "stop"] {
            let mut cmd = self.command();
            cmd.arg(verb)
                .stdin(Stdio::null())
                .stdout(Stdio::null())
                .stderr(Stdio::null());
            if let Ok(mut child) = spawn_child(&mut cmd) {
                let deadline = Instant::now() + Duration::from_secs(10);
                while child.try_wait().ok().flatten().is_none() && Instant::now() < deadline {
                    std::thread::sleep(Duration::from_millis(5));
                }
                // Our own Child, unreaped: its pid cannot have been reused.
                let _ = child.kill();
                let _ = child.wait();
            }
        }
        self.wait_no_daemon(timeout)
    }

    /// Run a command with a deadline; kill and reap it if it hangs.
    pub fn output_within(&self, mut cmd: Command, timeout: Duration) -> std::process::Output {
        cmd.stdin(Stdio::null())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped());
        let mut child = spawn_child(&mut cmd).unwrap();
        let deadline = Instant::now() + timeout;
        loop {
            if child.try_wait().unwrap().is_some() {
                return child.wait_with_output().unwrap();
            }
            if Instant::now() > deadline {
                let _ = child.kill();
                let out = child.wait_with_output().unwrap();
                panic!(
                    "command did not finish within {timeout:?}; stderr: {}",
                    String::from_utf8_lossy(&out.stderr)
                );
            }
            std::thread::sleep(Duration::from_millis(5));
        }
    }

    /// Open the event log read-only.
    pub fn events(&self) -> Vec<Value> {
        let conn = rusqlite::Connection::open_with_flags(
            self.db(),
            rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY,
        )
        .unwrap();
        let mut stmt = conn
            .prepare("SELECT seq, kind, session, turn, step, attempt, offset_ms, data, v, ts FROM events ORDER BY seq")
            .unwrap();
        stmt.query_map([], |r| {
            Ok(json!({
                "seq": r.get::<_, i64>(0)?,
                "kind": r.get::<_, String>(1)?,
                "session": r.get::<_, String>(2)?,
                "turn": r.get::<_, Option<i64>>(3)?,
                "step": r.get::<_, Option<i64>>(4)?,
                "attempt": r.get::<_, Option<i64>>(5)?,
                "offset_ms": r.get::<_, Option<i64>>(6)?,
                "data": serde_json::from_str::<Value>(&r.get::<_, String>(7)?).unwrap(),
                "v": r.get::<_, i64>(8)?,
                "ts": r.get::<_, i64>(9)?,
            }))
        })
        .unwrap()
        .collect::<Result<_, _>>()
        .unwrap()
    }

    pub fn kinds(&self) -> Vec<String> {
        self.events()
            .iter()
            .map(|e| e["kind"].as_str().unwrap().to_string())
            .collect()
    }

    pub fn wait_for_kind(&self, kind: &str, count: usize, timeout: Duration) {
        let deadline = Instant::now() + timeout;
        loop {
            let n = self.kinds().iter().filter(|k| k.as_str() == kind).count();
            if n >= count {
                return;
            }
            if Instant::now() > deadline {
                panic!(
                    "timed out waiting for {count} {kind}; have {:?}",
                    self.kinds()
                );
            }
            std::thread::sleep(Duration::from_millis(10));
        }
    }
}

impl Drop for Home {
    fn drop(&mut self) {
        // Daemons held as Children are killed through their handles. A
        // client-started daemon is asked to stop over this home's socket;
        // no pid is ever signalled.
        self.owned.lock().unwrap().clear();
        if !self.stop_detached_daemon(Duration::from_secs(10)) {
            eprintln!(
                "warning: the daemon of {} did not stop; nothing was signalled",
                self.path.display()
            );
        }
        // remove_dir_all removes a symlinked run/ as a link, never its target.
        let _ = std::fs::remove_dir_all(&self.path);
    }
}

/// Device and inode of a real directory (never through a symlink).
fn dir_identity(p: &Path) -> Option<(u64, u64)> {
    use std::os::unix::fs::MetadataExt;
    let m = std::fs::symlink_metadata(p).ok()?;
    m.file_type().is_dir().then(|| (m.dev(), m.ino()))
}

#[derive(Debug, PartialEq)]
pub enum DaemonState {
    /// Nothing listens on the socket (or there is no socket or run/).
    Absent,
    /// A smiddy daemon answered its hello with this pid.
    Answering(i32),
    /// Something unexpected; never act on it.
    Unknown(String),
}

/// One bounded hello exchange that reports failures instead of panicking.
fn hello_on(mut stream: UnixStream) -> Result<Value, String> {
    stream
        .set_read_timeout(Some(Duration::from_secs(2)))
        .map_err(|e| e.to_string())?;
    let req =
        json!({"id": 1, "type": "hello", "protocol": smiddy::protocol::PROTOCOL, "build": "test"});
    writeln!(stream, "{req}").map_err(|e| e.to_string())?;
    let mut line = String::new();
    BufReader::new(stream.take(64 * 1024))
        .read_line(&mut line)
        .map_err(|e| e.to_string())?;
    let v: Value = serde_json::from_str(&line).map_err(|e| e.to_string())?;
    if v["type"] == "hello" {
        Ok(v)
    } else {
        Err(v.to_string())
    }
}

/// A daemon this test started; killed and reaped through its own handle on
/// drop. It never signals anything but its Child.
pub struct Daemon(pub Child);

impl Daemon {
    pub fn pid(&self) -> i32 {
        self.0.id() as i32
    }
}

impl Drop for Daemon {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

/// A blocking protocol client that keeps every byte it received.
pub struct Client {
    stream: UnixStream,
    reader: BufReader<UnixStream>,
    next: u64,
    pub received: Vec<u8>,
    pub sent: Vec<u8>,
}

impl Client {
    pub fn try_connect(home: &Home) -> std::io::Result<Client> {
        Client::try_connect_path(&home.path)
    }

    /// Connect to the home at `path`, for use from another thread.
    pub fn connect_path(path: &Path) -> Client {
        let mut c = Client::try_connect_path(path).expect("daemon socket");
        c.hello().expect("hello");
        c
    }

    fn try_connect_path(path: &Path) -> std::io::Result<Client> {
        let stream = UnixStream::connect(path.join("run/smiddy.sock"))?;
        stream.set_read_timeout(Some(Duration::from_secs(15)))?;
        let reader = BufReader::new(stream.try_clone()?);
        Ok(Client {
            stream,
            reader,
            next: 1,
            received: Vec::new(),
            sent: Vec::new(),
        })
    }

    pub fn connect(home: &Home) -> Client {
        let mut c = Client::try_connect(home).expect("daemon socket");
        c.hello().expect("hello");
        c
    }

    pub fn hello(&mut self) -> Result<Value, String> {
        let r = self.call(
            json!({"type": "hello", "protocol": smiddy::protocol::PROTOCOL, "build": "test"}),
        );
        if r["type"] == "hello" {
            Ok(r)
        } else {
            Err(r.to_string())
        }
    }

    pub fn send(&mut self, mut body: Value) -> u64 {
        let id = self.next;
        self.next += 1;
        body["id"] = json!(id);
        let mut line = body.to_string().into_bytes();
        line.push(b'\n');
        self.stream.write_all(&line).unwrap();
        self.sent.extend_from_slice(&line);
        id
    }

    pub fn read(&mut self) -> Value {
        let mut line = String::new();
        let n = self.reader.read_line(&mut line).expect("read from daemon");
        assert!(n > 0, "daemon closed the connection");
        self.received.extend_from_slice(line.as_bytes());
        serde_json::from_str(&line).unwrap()
    }

    pub fn call(&mut self, body: Value) -> Value {
        let id = self.send(body);
        loop {
            let r = self.read();
            if r["re"] == json!(id) {
                return r;
            }
        }
    }

    pub fn open(&mut self) -> String {
        let r = self.call(json!({"type": "open"}));
        r["session"].as_str().expect("session").to_string()
    }

    pub fn submit(&mut self, cmd: &str, session: &str, text: &str) -> Value {
        self.call(json!({"type": "submit", "command_id": cmd, "session": session, "text": text}))
    }

    /// Start a watch and collect events until `stop` returns true.
    pub fn watch_until(
        &mut self,
        session: &str,
        after: i64,
        timeout: Duration,
        mut stop: impl FnMut(&Value) -> bool,
    ) -> Vec<Value> {
        let id = self.send(json!({"type": "watch", "session": session, "after": after}));
        let deadline = Instant::now() + timeout;
        let mut out = Vec::new();
        while Instant::now() < deadline {
            let r = self.read();
            if r["re"] != json!(id) || r["type"] != "event" {
                continue;
            }
            let e = r["event"].clone();
            let done = stop(&e);
            out.push(e);
            if done {
                return out;
            }
        }
        panic!("watch timed out after {} events", out.len());
    }
}

pub fn is_terminal(e: &Value) -> bool {
    matches!(
        e["kind"].as_str(),
        Some("attempt.settled" | "attempt.failed" | "attempt.cancelled" | "attempt.interrupted")
    )
}

/// Each frame's `text_start..text_end` covers exactly the text it holds,
/// and frames follow each other without gaps.
pub fn assert_frame_spans(events: &[Value]) {
    let mut end = 0;
    for f in events.iter().filter(|e| e["kind"] == "stream.frame") {
        let text = smiddy::client::app::frame_text(&f["data"]);
        let (s, e) = (
            f["data"]["text_start"].as_u64().unwrap() as usize,
            f["data"]["text_end"].as_u64().unwrap() as usize,
        );
        assert_eq!(s, end, "frame {} starts at {s}, expected {end}", f["seq"]);
        assert_eq!(e - s, text.len(), "frame {} span vs its text", f["seq"]);
        end = e;
    }
}

pub fn frames_text(events: &[Value]) -> String {
    events
        .iter()
        .filter(|e| e["kind"] == "stream.frame")
        .map(|e| smiddy::client::app::frame_text(&e["data"]))
        .collect()
}

/// The real binary in a pseudo terminal, with its screen parsed by vt100.
pub struct Pty {
    pub child: Child,
    master: std::fs::File,
    pub screen: Arc<Mutex<vt100::Parser>>,
    pub started: Instant,
}

/// Serialises pty creation against process spawning (see `Pty::spawn`).
static SPAWN_LOCK: Mutex<()> = Mutex::new(());

/// Spawn a child while no pty is between creation and close-on-exec.
pub fn spawn_child(cmd: &mut Command) -> std::io::Result<Child> {
    let _guard = SPAWN_LOCK.lock().unwrap_or_else(|e| e.into_inner());
    cmd.spawn()
}

impl Pty {
    pub fn spawn(mut cmd: Command, rows: u16, cols: u16) -> Pty {
        let (mut master, mut slave) = (0, 0);
        let ws = libc::winsize {
            ws_row: rows,
            ws_col: cols,
            ws_xpixel: 0,
            ws_ypixel: 0,
        };
        // Held from openpty until close-on-exec is set: Pty spawns from
        // other threads wait, so no child inherits these descriptors in
        // between. Other spawns in these helpers go through `spawn_child`.
        let guard = SPAWN_LOCK.lock().unwrap_or_else(|e| e.into_inner());
        let rc = unsafe {
            libc::openpty(
                &mut master,
                &mut slave,
                std::ptr::null_mut(),
                std::ptr::null_mut(),
                // macOS declares `*mut`, Linux `*const`; neither writes it.
                &ws as *const libc::winsize as *mut libc::winsize as _,
            )
        };
        assert_eq!(rc, 0, "openpty failed");
        // Neither end may leak into other children spawned meanwhile (tests
        // spawn clients from several threads); a leaked master keeps a
        // client's terminal open after its test is gone.
        for fd in [master, slave] {
            let rc = unsafe { libc::fcntl(fd, libc::F_SETFD, libc::FD_CLOEXEC) };
            assert_eq!(rc, 0, "cannot set close-on-exec on the pty");
        }
        drop(guard);
        let slave_fd = unsafe { OwnedFd::from_raw_fd(slave) };
        cmd.stdin(Stdio::from(slave_fd.try_clone().unwrap()))
            .stdout(Stdio::from(slave_fd.try_clone().unwrap()))
            .stderr(Stdio::from(slave_fd))
            .env("TERM", "xterm-256color");
        unsafe {
            cmd.pre_exec(|| {
                if libc::setsid() == -1 {
                    return Err(std::io::Error::last_os_error());
                }
                if libc::ioctl(0, libc::TIOCSCTTY as _, 0) == -1 {
                    return Err(std::io::Error::last_os_error());
                }
                Ok(())
            });
        }
        let started = Instant::now();
        let child = spawn_child(&mut cmd).expect("spawn smiddy in pty");
        drop(cmd);
        let master = unsafe { std::fs::File::from_raw_fd(master) };
        let screen = Arc::new(Mutex::new(vt100::Parser::new(rows, cols, 0)));
        let mut reader = master.try_clone().unwrap();
        let s = screen.clone();
        std::thread::spawn(move || {
            let mut buf = [0u8; 8192];
            loop {
                match reader.read(&mut buf) {
                    Ok(0) | Err(_) => return,
                    Ok(n) => s.lock().unwrap().process(&buf[..n]),
                }
            }
        });
        Pty {
            child,
            master,
            screen,
            started,
        }
    }

    pub fn contents(&self) -> String {
        self.screen.lock().unwrap().screen().contents()
    }

    pub fn type_text(&mut self, s: &str) {
        self.master.write_all(s.as_bytes()).unwrap();
        self.master.flush().unwrap();
    }

    pub fn wait_for(&self, needle: &str, timeout: Duration) -> Duration {
        let deadline = Instant::now() + timeout;
        loop {
            if self.contents().contains(needle) {
                return self.started.elapsed();
            }
            if Instant::now() > deadline {
                panic!(
                    "timed out waiting for {needle:?}; screen:\n{}",
                    self.contents()
                );
            }
            std::thread::sleep(Duration::from_millis(2));
        }
    }

    pub fn wait_for_fn(&self, timeout: Duration, f: impl Fn(&str) -> bool) -> String {
        let deadline = Instant::now() + timeout;
        loop {
            let c = self.contents();
            if f(&c) {
                return c;
            }
            if Instant::now() > deadline {
                panic!("timed out; screen:\n{c}");
            }
            std::thread::sleep(Duration::from_millis(5));
        }
    }

    /// Wait for the client to exit on its own.
    pub fn wait_exit(&mut self, timeout: Duration) -> std::process::ExitStatus {
        let deadline = Instant::now() + timeout;
        loop {
            if let Some(s) = self.child.try_wait().unwrap() {
                return s;
            }
            if Instant::now() > deadline {
                panic!("client did not exit; screen:\n{}", self.contents());
            }
            std::thread::sleep(Duration::from_millis(10));
        }
    }

    /// Ctrl+Q detaches; wait for the client to exit.
    pub fn quit(mut self) -> std::process::ExitStatus {
        self.type_text("\x11");
        let deadline = Instant::now() + Duration::from_secs(10);
        loop {
            if let Some(s) = self.child.try_wait().unwrap() {
                return s;
            }
            if Instant::now() > deadline {
                let _ = self.child.kill();
                panic!("client did not exit; screen:\n{}", self.contents());
            }
            std::thread::sleep(Duration::from_millis(10));
        }
    }
}

impl Drop for Pty {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

/// Pids that announced themselves in the daemon log, with their outcome.
pub fn daemon_log_pids(home: &Home) -> (Vec<i32>, Vec<i32>) {
    let log = std::fs::read_to_string(home.path.join("logs/daemon.log")).unwrap_or_default();
    let (mut winners, mut losers) = (Vec::new(), Vec::new());
    for line in log.lines() {
        let pid = line
            .split("pid ")
            .nth(1)
            .and_then(|r| r.split_whitespace().next())
            .and_then(|p| p.trim_end_matches(';').parse().ok());
        match pid {
            Some(p) if line.contains("listening") => winners.push(p),
            Some(p) if line.contains("owns this home") => losers.push(p),
            _ => {}
        }
    }
    (winners, losers)
}
