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
                return Home {
                    path,
                    owned: Mutex::new(Vec::new()),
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
        let child = cmd
            .arg("daemon")
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .process_group(0)
            .spawn()
            .unwrap();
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
        let child = cmd.spawn().unwrap();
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

    /// The pid of the daemon answering on this home's socket, from the
    /// kernel's peer credentials of a live connection, never from a file.
    /// The answer must also carry the pid in its hello and the pid file must
    /// agree. `Absent` only when nothing listens (connection refused or no
    /// socket); anything unexpected is `Unknown`, and callers fail closed.
    pub fn daemon_identity(&self) -> DaemonIdentity {
        let socket = self.socket();
        match std::fs::symlink_metadata(&socket) {
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => return DaemonIdentity::Absent,
            Err(e) => return DaemonIdentity::Unknown(format!("socket: {e}")),
            Ok(_) => {}
        }
        let stream = match UnixStream::connect(&socket) {
            Ok(s) => s,
            Err(e) if e.raw_os_error() == Some(libc::ECONNREFUSED) => {
                return DaemonIdentity::Absent
            }
            Err(e) => return DaemonIdentity::Unknown(format!("connect: {e}")),
        };
        let peer = match peer_pid(&stream) {
            Some(p) if p > 1 => p,
            other => return DaemonIdentity::Unknown(format!("peer pid {other:?}")),
        };
        let hello = match hello_on(stream) {
            Ok(h) => h,
            Err(e) => return DaemonIdentity::Unknown(format!("hello: {e}")),
        };
        if hello["pid"].as_i64() != Some(peer as i64) || self.daemon_pid() != Some(peer) {
            return DaemonIdentity::Unknown(format!(
                "peer {peer}, hello {}, pid file {:?}",
                hello["pid"],
                self.daemon_pid()
            ));
        }
        DaemonIdentity::Running(peer)
    }

    /// The verified daemon pid, `None` when no daemon runs. Panics when the
    /// state cannot be established, rather than guessing.
    pub fn verified_daemon_pid(&self) -> Option<i32> {
        match self.daemon_identity() {
            DaemonIdentity::Running(p) => Some(p),
            DaemonIdentity::Absent => None,
            DaemonIdentity::Unknown(why) => {
                panic!("cannot verify the daemon of {}: {why}", self.path.display())
            }
        }
    }

    /// True when no daemon of ours serves this home: nothing listens, or
    /// what listens is not a smiddy daemon whose pid file names it.
    pub fn no_daemon(&self) -> bool {
        !matches!(self.daemon_identity(), DaemonIdentity::Running(_))
    }

    /// Wait until `pid` exited. A daemon this home spawned is reaped through
    /// its Child handle (a zombie still answers `kill(pid, 0)`); others are
    /// polled. Returns whether it is gone.
    pub fn wait_gone(&self, pid: i32, timeout: Duration) -> bool {
        let deadline = Instant::now() + timeout;
        loop {
            {
                let mut owned = self.owned.lock().unwrap();
                if let Some(pos) = owned.iter().position(|d| d.pid() == pid) {
                    if owned[pos].0.try_wait().unwrap().is_some() {
                        owned.remove(pos);
                        return true;
                    }
                } else if !alive(pid) {
                    return true;
                }
            }
            if Instant::now() > deadline {
                return false;
            }
            std::thread::sleep(Duration::from_millis(2));
        }
    }

    /// Signal the daemon serving this home and wait until it is gone. Only a
    /// pid verified through the live socket (see `daemon_identity`) is ever
    /// signalled; a daemon held as a Child is reaped through its handle.
    /// When ownership cannot be verified nothing is signalled.
    pub fn kill_daemon(&self, signal: i32) {
        let pid = match self.daemon_identity() {
            DaemonIdentity::Running(p) => p,
            DaemonIdentity::Absent => return,
            DaemonIdentity::Unknown(why) => {
                eprintln!(
                    "not signalling any daemon for {}: {why}",
                    self.path.display()
                );
                return;
            }
        };
        let mut owned = self.owned.lock().unwrap();
        if let Some(pos) = owned.iter().position(|d| d.pid() == pid) {
            let mut d = owned.remove(pos);
            drop(owned);
            unsafe { libc::kill(pid, signal) };
            let _ = d.0.wait();
            return;
        }
        drop(owned);
        unsafe { libc::kill(pid, signal) };
        let deadline = Instant::now() + Duration::from_secs(10);
        while Instant::now() < deadline && alive(pid) {
            std::thread::sleep(Duration::from_millis(5));
        }
    }

    /// Kill a daemon this test holds directly and reap it.
    pub fn kill_owned(&self, d: Daemon) {
        drop(d);
    }

    /// Run a command with a deadline; kill and reap it if it hangs.
    pub fn output_within(&self, mut cmd: Command, timeout: Duration) -> std::process::Output {
        let mut child = cmd
            .stdin(Stdio::null())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .unwrap();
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
        // Daemons held as Children first, then a client-started one that the
        // live socket identifies; nothing else is signalled.
        self.owned.lock().unwrap().clear();
        self.kill_daemon(libc::SIGKILL);
        let _ = std::fs::remove_dir_all(&self.path);
    }
}

#[derive(Debug, PartialEq)]
pub enum DaemonIdentity {
    /// Nothing listens on the socket.
    Absent,
    /// Verified: peer credentials, hello and pid file agree.
    Running(i32),
    /// Could not be established; never act on it.
    Unknown(String),
}

/// One bounded hello exchange that reports failures instead of panicking.
fn hello_on(mut stream: UnixStream) -> Result<Value, String> {
    stream
        .set_read_timeout(Some(Duration::from_secs(2)))
        .map_err(|e| e.to_string())?;
    let req = json!({"id": 1, "type": "hello", "protocol": 1, "build": "test"});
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

/// Pid of the process at the other end of a connected Unix socket, from
/// the kernel (SO_PEERCRED on Linux, LOCAL_PEERPID on macOS).
pub fn peer_pid(stream: &UnixStream) -> Option<i32> {
    // A clone shares the file status flags; restore blocking mode after.
    let s = stream.try_clone().ok()?;
    s.set_nonblocking(true).ok()?;
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_io()
        .build()
        .ok()?;
    let pid = rt.block_on(async move {
        let t = tokio::net::UnixStream::from_std(s).ok()?;
        t.peer_cred().ok()?.pid()
    });
    stream.set_nonblocking(false).ok()?;
    pid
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
        let stream = UnixStream::connect(home.socket())?;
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
        let r = self.call(json!({"type": "hello", "protocol": 1, "build": "test"}));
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

impl Pty {
    pub fn spawn(mut cmd: Command, rows: u16, cols: u16) -> Pty {
        let (mut master, mut slave) = (0, 0);
        let ws = libc::winsize {
            ws_row: rows,
            ws_col: cols,
            ws_xpixel: 0,
            ws_ypixel: 0,
        };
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
        let child = cmd.spawn().expect("spawn smiddy in pty");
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

/// True while a process that is not our child runs (daemons started by a
/// client are not our children). Never reaps, so it cannot race the owner.
pub fn alive(pid: i32) -> bool {
    pid > 1 && unsafe { libc::kill(pid, 0) == 0 }
}
