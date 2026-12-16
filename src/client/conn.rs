//! Connecting to the daemon, starting it when absent, and request routing.

use std::collections::HashMap;
use std::os::unix::process::CommandExt;
use std::process::{Command, Stdio};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use tokio::io::{AsyncWriteExt, BufReader};
use tokio::net::unix::OwnedWriteHalf;
use tokio::net::UnixStream;
use tokio::sync::{mpsc, oneshot};

use crate::ids::BUILD;
use crate::paths::{socket_state, Paths};
use crate::protocol::{
    encode, read_line, Request, RequestEnvelope, Response, ResponseEnvelope, PROTOCOL,
};

/// How long a client waits for a freshly started daemon to answer.
pub const START_TIMEOUT: Duration = Duration::from_secs(10);
/// How long one connection and hello may take before the listener counts
/// as unresponsive.
pub const HELLO_TIMEOUT: Duration = Duration::from_secs(3);

type Pending = Arc<Mutex<HashMap<u64, oneshot::Sender<Response>>>>;
/// Watch routing, bounded per watch: when a watch's reader falls behind,
/// this connection's reader waits, stops reading the socket, and the daemon
/// eventually disconnects it as a slow client; it reconnects after its
/// cursor, losing no committed event. Entries are removed when a watch
/// ends.
type Watches = Arc<Mutex<HashMap<u64, mpsc::Sender<Response>>>>;

/// Messages queued per watch before the connection's reader waits.
pub const WATCH_QUEUE: usize = 1024;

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
pub enum RequestError {
    /// Refused locally; the daemon never saw it.
    NotSent(String),
    /// Written (or partly written) and no answer came back.
    Uncertain(String),
}

impl std::fmt::Display for RequestError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            RequestError::NotSent(m) | RequestError::Uncertain(m) => write!(f, "{m}"),
        }
    }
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
            Ok(c) if crate::paths::peer_allowed(c.uid(), crate::paths::euid()) => {}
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
                    let ended = matches!(env.body, Response::WatchEnded { .. });
                    // A watch that ended, or whose reader is gone, is no
                    // longer routed.
                    if tx.send(env.body).await.is_err() || ended {
                        ws.lock().unwrap().remove(&env.re);
                    }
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
        self.request_checked(body).await.map_err(|e| e.to_string())
    }

    /// Like `request`, but tells a request that never left this process
    /// (`NotSent`) from one whose outcome is unknown (`Uncertain`).
    pub async fn request_checked(&self, body: Request) -> Result<Response, RequestError> {
        let id = self.next.fetch_add(1, Ordering::Relaxed);
        let (tx, rx) = oneshot::channel();
        self.pending.lock().unwrap().insert(id, tx);
        if let Err(e) = self.send(id, body).await {
            self.pending.lock().unwrap().remove(&id);
            return Err(e);
        }
        rx.await
            .map_err(|_| RequestError::Uncertain("the daemon connection closed".into()))
    }

    /// Subscribe to committed events of a session after `after`. Returns
    /// the watch's id (for `unwatch`) and its messages.
    pub async fn watch(
        &self,
        session: String,
        after: i64,
    ) -> Result<(u64, mpsc::Receiver<Response>), String> {
        self.start_watch(Request::Watch {
            session,
            after,
            filter: crate::protocol::WatchFilter::All,
        })
        .await
    }

    /// Subscribe to session summaries that change after seq `after`.
    pub async fn watch_sessions(
        &self,
        after: i64,
    ) -> Result<(u64, mpsc::Receiver<Response>), String> {
        self.start_watch(Request::WatchSessions { after }).await
    }

    async fn start_watch(&self, req: Request) -> Result<(u64, mpsc::Receiver<Response>), String> {
        let id = self.next.fetch_add(1, Ordering::Relaxed);
        let (tx, rx) = mpsc::channel(WATCH_QUEUE);
        self.watches.lock().unwrap().insert(id, tx);
        if let Err(e) = self.send(id, req).await {
            self.watches.lock().unwrap().remove(&id);
            return Err(e.to_string());
        }
        Ok((id, rx))
    }

    /// Watches still routed on this connection.
    pub fn watch_routes(&self) -> usize {
        self.watches.lock().unwrap().len()
    }

    /// Stop routing a watch's messages here (it ended, or its reader is
    /// gone); its receiver closes.
    pub fn forget_watch(&self, id: u64) {
        self.watches.lock().unwrap().remove(&id);
    }

    /// End a watch: the daemon stops it, and its receiver closes here at
    /// once, also for messages the daemon sent before it stopped.
    pub async fn unwatch(&self, id: u64) {
        self.watches.lock().unwrap().remove(&id);
        let _ = self.request(Request::Unwatch { watch: id }).await;
    }

    async fn send(&self, id: u64, body: Request) -> Result<(), RequestError> {
        // Encode first: a message too large for the protocol is refused here
        // and nothing reaches the daemon.
        let line = encode(&RequestEnvelope { id, body })
            .map_err(|e| RequestError::NotSent(format!("cannot send: {e}")))?;
        let mut w = self.writer.lock().await;
        w.write_all(&line)
            .await
            .map_err(|e| RequestError::Uncertain(format!("cannot reach the daemon: {e}")))?;
        w.flush()
            .await
            .map_err(|e| RequestError::Uncertain(format!("cannot reach the daemon: {e}")))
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
