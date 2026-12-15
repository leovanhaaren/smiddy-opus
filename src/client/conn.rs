//! Connecting to the daemon, starting it when absent, and request routing.

use std::collections::HashMap;
use std::os::unix::process::CommandExt;
use std::process::{Command, Stdio};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use tokio::io::BufReader;
use tokio::net::unix::OwnedWriteHalf;
use tokio::net::UnixStream;
use tokio::sync::{mpsc, oneshot};

use crate::ids::BUILD;
use crate::paths::{socket_state, Paths};
use crate::protocol::{
    read_line, write_json, Request, RequestEnvelope, Response, ResponseEnvelope, PROTOCOL,
};

/// How long a client waits for a freshly started daemon to answer.
pub const START_TIMEOUT: Duration = Duration::from_secs(10);
/// How long one connection and hello may take before the listener counts
/// as unresponsive.
pub const HELLO_TIMEOUT: Duration = Duration::from_secs(3);

type Pending = Arc<Mutex<HashMap<u64, oneshot::Sender<Response>>>>;
type Watches = Arc<Mutex<HashMap<u64, mpsc::UnboundedSender<Response>>>>;

pub struct Conn {
    writer: tokio::sync::Mutex<OwnedWriteHalf>,
    next: AtomicU64,
    pending: Pending,
    watches: Watches,
    pub daemon_build: String,
    pub daemon_pid: u32,
    closed: Arc<tokio::sync::Notify>,
}

#[derive(Debug)]
pub enum ConnectError {
    /// Retrying will not help: unsafe paths, incompatible daemon, and so on.
    Fatal(String),
    /// Nothing answers on the socket.
    Unreachable(String),
}

impl std::fmt::Display for ConnectError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            ConnectError::Fatal(m) | ConnectError::Unreachable(m) => write!(f, "{m}"),
        }
    }
}

impl Conn {
    /// Connect and complete the versioned hello within `HELLO_TIMEOUT`.
    pub async fn connect(paths: &Paths) -> Result<Conn, ConnectError> {
        match tokio::time::timeout(HELLO_TIMEOUT, Self::connect_inner(paths)).await {
            Ok(r) => r,
            Err(_) => Err(ConnectError::Fatal(format!(
                "something listens on {} but does not answer; check `ps` for a stuck smiddy daemon",
                paths.socket.display()
            ))),
        }
    }

    async fn connect_inner(paths: &Paths) -> Result<Conn, ConnectError> {
        // Check the directories every time, not only when starting a daemon.
        if !paths.check_existing().map_err(ConnectError::Fatal)? {
            return Err(ConnectError::Unreachable(
                "no daemon has run here yet".into(),
            ));
        }
        socket_state(&paths.socket).map_err(ConnectError::Fatal)?;
        let stream = UnixStream::connect(&paths.socket)
            .await
            .map_err(|e| ConnectError::Unreachable(e.to_string()))?;
        match stream.peer_cred() {
            Ok(c) if c.uid() == crate::paths::euid() => {}
            _ => {
                return Err(ConnectError::Fatal(format!(
                    "refusing {}: the listening process belongs to another user",
                    paths.socket.display()
                )))
            }
        }
        let (r, w) = stream.into_split();
        let pending: Pending = Arc::default();
        let watches: Watches = Arc::default();
        let closed = Arc::new(tokio::sync::Notify::new());
        let (p, ws, c) = (pending.clone(), watches.clone(), closed.clone());
        tokio::spawn(async move {
            let mut reader = BufReader::new(r);
            while let Ok(Some(line)) = read_line(&mut reader).await {
                let Ok(env) = serde_json::from_slice::<ResponseEnvelope>(&line) else {
                    break;
                };
                if let Some(tx) = p.lock().unwrap().remove(&env.re) {
                    let _ = tx.send(env.body);
                    continue;
                }
                let watch = ws.lock().unwrap().get(&env.re).cloned();
                if let Some(tx) = watch {
                    let _ = tx.send(env.body);
                }
            }
            p.lock().unwrap().clear();
            ws.lock().unwrap().clear();
            c.notify_waiters();
            c.notify_one();
        });
        let mut conn = Conn {
            writer: tokio::sync::Mutex::new(w),
            next: AtomicU64::new(1),
            pending,
            watches,
            daemon_build: String::new(),
            daemon_pid: 0,
            closed,
        };
        let hello = conn
            .request(Request::Hello {
                protocol: PROTOCOL,
                build: BUILD.to_string(),
            })
            .await
            .map_err(ConnectError::Unreachable)?;
        match hello {
            Response::Hello {
                protocol,
                build,
                pid,
            } if protocol == PROTOCOL => {
                conn.daemon_build = build;
                conn.daemon_pid = pid;
                Ok(conn)
            }
            Response::Hello { protocol, pid, .. } => Err(ConnectError::Fatal(format!(
                "the running daemon (pid {pid}) speaks protocol {protocol}, this client {PROTOCOL}; stop it with the smiddy build that started it, or `kill {pid}`, then start again"
            ))),
            Response::Error { message, .. } => Err(ConnectError::Fatal(format!(
                "the running daemon refused this client: {message}; stop it with the smiddy build that started it (see logs/daemon.log for its pid), then start again"
            ))),
            other => Err(ConnectError::Fatal(format!("unexpected hello reply: {other:?}"))),
        }
    }

    pub async fn request(&self, body: Request) -> Result<Response, String> {
        let id = self.next.fetch_add(1, Ordering::Relaxed);
        let (tx, rx) = oneshot::channel();
        self.pending.lock().unwrap().insert(id, tx);
        self.send(id, body).await?;
        rx.await
            .map_err(|_| "the daemon connection closed".to_string())
    }

    /// Subscribe to committed events of a session after `after`.
    pub async fn watch(
        &self,
        session: String,
        after: i64,
    ) -> Result<mpsc::UnboundedReceiver<Response>, String> {
        let id = self.next.fetch_add(1, Ordering::Relaxed);
        let (tx, rx) = mpsc::unbounded_channel();
        self.watches.lock().unwrap().insert(id, tx);
        self.send(id, Request::Watch { session, after }).await?;
        Ok(rx)
    }

    async fn send(&self, id: u64, body: Request) -> Result<(), String> {
        let mut w = self.writer.lock().await;
        write_json(&mut *w, &RequestEnvelope { id, body })
            .await
            .map_err(|e| format!("cannot reach the daemon: {e}"))
    }

    /// Resolves when the daemon side of the connection closes.
    pub async fn closed(&self) {
        self.closed.notified().await
    }
}

/// Start `smiddy daemon` detached from this terminal and process group.
pub fn spawn_daemon(paths: &Paths) -> Result<std::process::Child, String> {
    let exe = std::env::current_exe().map_err(|e| format!("cannot find own executable: {e}"))?;
    let log = crate::paths::open_private(&paths.daemon_log, false)?;
    let mut cmd = Command::new(exe);
    cmd.arg("daemon")
        .env("SMIDDY_HOME", &paths.home)
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::from(log));
    unsafe {
        cmd.pre_exec(|| {
            libc::umask(0o077);
            if libc::setsid() == -1 {
                return Err(std::io::Error::last_os_error());
            }
            Ok(())
        });
    }
    cmd.spawn()
        .map_err(|e| format!("cannot start the daemon: {e}"))
}

/// Connect to the daemon, starting it if nothing answers. Never runs the
/// daemon inside this process.
pub async fn connect_or_start(paths: &Paths) -> Result<Conn, String> {
    match Conn::connect(paths).await {
        Ok(c) => return Ok(c),
        Err(ConnectError::Fatal(m)) => return Err(m),
        Err(ConnectError::Unreachable(_)) => {}
    }
    paths.prepare()?;
    let mut child = spawn_daemon(paths)?;
    let started = Instant::now();
    let mut delay = Duration::from_millis(2);
    let mut exited: Option<std::process::ExitStatus> = None;
    loop {
        tokio::time::sleep(delay).await;
        delay = (delay * 2).min(Duration::from_millis(100));
        match Conn::connect(paths).await {
            Ok(c) => {
                reap_later(child);
                return Ok(c);
            }
            Err(ConnectError::Fatal(m)) => {
                reap_later(child);
                return Err(m);
            }
            Err(ConnectError::Unreachable(_)) => {}
        }
        if exited.is_none() {
            if let Ok(Some(status)) = child.try_wait() {
                exited = Some(status);
                if !status.success() {
                    return Err(format!(
                        "the daemon failed to start: {}",
                        last_log_line(paths).unwrap_or_else(|| status.to_string())
                    ));
                }
            }
        }
        if started.elapsed() > START_TIMEOUT {
            reap_later(child);
            return Err(if exited.is_some() {
                "another smiddy daemon holds this home's lock but does not answer; see `smiddy status`".into()
            } else {
                "the daemon did not answer in time; see logs/daemon.log".into()
            });
        }
    }
}

fn reap_later(mut child: std::process::Child) {
    std::thread::spawn(move || {
        let _ = child.wait();
    });
}

fn last_log_line(paths: &Paths) -> Option<String> {
    let text = std::fs::read_to_string(&paths.daemon_log).ok()?;
    text.lines()
        .rev()
        .find(|l| !l.trim().is_empty())
        .map(str::to_string)
}
