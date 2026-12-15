//! The persistent local daemon: owns the event log, sessions, running work
//! and credentials; serves clients over a private Unix socket.

use std::collections::HashMap;
use std::fs::OpenOptions;
use std::io::Write;
use std::os::fd::AsRawFd;
use std::os::unix::fs::{OpenOptionsExt, PermissionsExt};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use tokio::io::BufReader;
use tokio::net::{UnixListener, UnixStream};
use tokio::sync::{broadcast, mpsc, watch};

use crate::ids::BUILD;
use crate::paths::{euid, socket_state, Paths, SocketState};
use crate::protocol::{
    read_line, write_json, Request, RequestEnvelope, Response, ResponseEnvelope, WatchFilter,
    PROTOCOL,
};
use crate::session;
use crate::store::Store;

/// (turn, attempt, cancel signal) of a session's running attempt.
pub type Running = (i64, i64, watch::Sender<bool>);

pub struct Daemon {
    pub paths: Paths,
    pub store: Store,
    pub http: reqwest::Client,
    /// session -> (turn, attempt, cancel signal) for running attempts.
    pub running: Mutex<HashMap<String, Running>>,
    pub stopping: AtomicBool,
    pub stop_signal: tokio::sync::Notify,
    /// Where attempts get their stream: the configured provider, or a
    /// recorded one for offline replay.
    pub route: Route,
}

pub enum Route {
    Http,
    Simulated(Arc<crate::replay::SimProvider>),
}

const WATCH_PAGE: u32 = 512;
const HEARTBEAT: Duration = Duration::from_secs(1);
/// A client whose outbound queue stays full this long is disconnected. It
/// reconnects and scans after its cursor, so it loses no committed event.
const SLOW_CLIENT: Duration = Duration::from_secs(10);

fn slow_client_limit() -> Duration {
    std::env::var("SMIDDY_TEST_SLOW_CLIENT_MS")
        .ok()
        .and_then(|v| v.parse().ok())
        .map(Duration::from_millis)
        .unwrap_or(SLOW_CLIENT)
}

/// Exit code of a daemon that lost the start race; not an error.
pub const LOST_RACE: i32 = 0;

pub fn run() -> Result<i32, String> {
    unsafe {
        libc::umask(0o077);
    }
    let paths = Paths::resolve()?;
    paths.prepare()?;

    let lock = OpenOptions::new()
        .read(true)
        .write(true)
        .create(true)
        .truncate(false)
        .mode(0o600)
        .custom_flags(libc::O_NOFOLLOW)
        .open(&paths.lock)
        .map_err(|e| format!("cannot open daemon lock: {e}"))?;
    if unsafe { libc::flock(lock.as_raw_fd(), libc::LOCK_EX | libc::LOCK_NB) } != 0 {
        let err = std::io::Error::last_os_error();
        if err.raw_os_error() == Some(libc::EWOULDBLOCK) {
            crate::ids::log_line(&format!(
                "smiddy daemon pid {} exiting: another smiddy daemon owns this home",
                std::process::id()
            ));
            return Ok(LOST_RACE);
        }
        return Err(format!("cannot lock daemon lock: {err}"));
    }

    // We hold the lifetime lock, so any socket file is stale unless a
    // process without the lock serves it; then refuse rather than steal.
    if socket_state(&paths.socket)? == SocketState::OwnedSocket {
        if std::os::unix::net::UnixStream::connect(&paths.socket).is_ok() {
            return Err(format!(
                "refusing to replace {}: something answers on it without holding the daemon lock",
                paths.socket.display()
            ));
        }
        std::fs::remove_file(&paths.socket)
            .map_err(|e| format!("cannot remove stale socket: {e}"))?;
    }

    crate::config::install_defaults(&paths)?;
    let store = Store::open(&paths.db)?;

    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .map_err(|e| format!("cannot start runtime: {e}"))?;
    let result = rt.block_on(async move {
        let listener = UnixListener::bind(&paths.socket)
            .map_err(|e| format!("cannot bind {}: {e}", paths.socket.display()))?;
        std::fs::set_permissions(&paths.socket, std::fs::Permissions::from_mode(0o600))
            .map_err(|e| format!("cannot restrict socket: {e}"))?;
        let mut pid = std::fs::File::create(&paths.pid).map_err(|e| e.to_string())?;
        writeln!(pid, "{}", std::process::id()).map_err(|e| e.to_string())?;

        let daemon = Arc::new(Daemon {
            http: crate::providers::http_client()?,
            paths: paths.clone(),
            store,
            running: Mutex::new(HashMap::new()),
            stopping: AtomicBool::new(false),
            stop_signal: tokio::sync::Notify::new(),
            route: Route::Http,
        });
        session::recover(&daemon).await?;
        crate::ids::log_line(&format!(
            "smiddy daemon {BUILD} (protocol {PROTOCOL}) pid {} listening",
            std::process::id()
        ));

        let mut term = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())
            .map_err(|e| e.to_string())?;
        loop {
            tokio::select! {
                conn = listener.accept() => {
                    if let Ok((stream, _)) = conn {
                        let d = daemon.clone();
                        tokio::spawn(async move { connection(d, stream).await });
                    }
                }
                _ = term.recv() => break,
                _ = daemon.stop_signal.notified() => break,
            }
        }
        drain(&daemon).await;
        // Fold the WAL into the database so a stopped home is one file.
        let _ = daemon
            .store
            .read(|c| c.query_row("PRAGMA wal_checkpoint(TRUNCATE)", [], |_| Ok(())))
            .await;
        let _ = std::fs::remove_file(&paths.socket);
        let _ = std::fs::remove_file(&paths.pid);
        Ok::<(), String>(())
    });
    drop(lock);
    result.map(|_| 0)
}

/// Explicit stop: refuse new admissions, let running replies finish, then exit.
async fn drain(d: &Arc<Daemon>) {
    d.stopping.store(true, Ordering::SeqCst);
    let deadline = tokio::time::Instant::now() + Duration::from_secs(30);
    while !d.running.lock().unwrap().is_empty() && tokio::time::Instant::now() < deadline {
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

async fn connection(d: Arc<Daemon>, stream: UnixStream) {
    match stream.peer_cred() {
        Ok(c) if c.uid() == euid() => {}
        _ => return,
    }
    let (r, w) = stream.into_split();
    let mut reader = BufReader::new(r);
    // Bounded: a client that stops reading slows only its own watch.
    let (tx, mut rx) = mpsc::channel::<ResponseEnvelope>(64);
    let writer = tokio::spawn(async move {
        let mut w = w;
        while let Some(msg) = rx.recv().await {
            if write_json(&mut w, &msg).await.is_err() {
                break;
            }
        }
    });

    let mut greeted = false;
    let mut watches: Vec<tokio::task::JoinHandle<()>> = Vec::new();
    let laggard = Arc::new(tokio::sync::Notify::new());
    let mut lagged = false;
    loop {
        let line = tokio::select! {
            l = read_line(&mut reader) => match l {
                Ok(Some(l)) => l,
                _ => break,
            },
            _ = laggard.notified() => {
                crate::ids::log_line("disconnecting a client that stopped reading its watch");
                lagged = true;
                break;
            }
        };
        let env: RequestEnvelope = match serde_json::from_slice(&line) {
            Ok(e) => e,
            Err(_) => {
                let _ = tx
                    .send(ResponseEnvelope {
                        re: 0,
                        body: Response::error("invalid", "malformed request"),
                    })
                    .await;
                break;
            }
        };
        let id = env.id;
        if !greeted {
            let Request::Hello { protocol, .. } = env.body else {
                let _ = tx
                    .send(ResponseEnvelope {
                        re: id,
                        body: Response::error("hello_required", "send hello first"),
                    })
                    .await;
                break;
            };
            if protocol != PROTOCOL {
                let _ = tx
                    .send(ResponseEnvelope {
                        re: id,
                        body: Response::error(
                            "incompatible",
                            format!("daemon speaks protocol {PROTOCOL}, client sent {protocol}"),
                        ),
                    })
                    .await;
                break;
            }
            greeted = true;
            let _ = tx
                .send(ResponseEnvelope {
                    re: id,
                    body: Response::Hello {
                        protocol: PROTOCOL,
                        build: BUILD.to_string(),
                        pid: std::process::id(),
                    },
                })
                .await;
            continue;
        }
        if let Request::Watch {
            session,
            after,
            filter,
        } = env.body
        {
            let w = Watcher {
                d: d.clone(),
                tx: tx.clone(),
                id,
                session,
                filter,
                laggard: laggard.clone(),
            };
            watches.push(tokio::spawn(async move { w.run(after).await }));
            continue;
        }
        let body = handle(&d, env.body).await;
        if tx.send(ResponseEnvelope { re: id, body }).await.is_err() {
            break;
        }
    }
    for w in watches {
        w.abort();
    }
    drop(tx);
    // A laggard's writer may be stuck on a full socket; do not wait for it.
    if lagged {
        writer.abort();
    }
    let _ = writer.await;
}

async fn handle(d: &Arc<Daemon>, req: Request) -> Response {
    let refuse_new = d.stopping.load(Ordering::SeqCst) || d.store.faulted();
    match req {
        Request::Hello { .. } => Response::error("invalid", "already greeted"),
        Request::Open { session } => {
            if refuse_new && session.is_none() {
                return Response::error("stopping", "the daemon is stopping");
            }
            session::open(d, session).await
        }
        Request::Submit {
            command_id,
            session,
            text,
        } => {
            if refuse_new {
                return unavailable(d);
            }
            session::submit(d, command_id, session, text).await
        }
        Request::Retry {
            command_id,
            session,
            turn,
        } => {
            if refuse_new {
                return unavailable(d);
            }
            session::retry(d, command_id, session, turn).await
        }
        Request::Query { command_id } => session::query(d, command_id).await,
        Request::Cancel { session } => session::cancel(d, &session),
        Request::Events {
            session,
            after,
            limit,
        } => {
            let limit = limit.clamp(1, WATCH_PAGE);
            match d.store.events_after(session, after, limit).await {
                Ok(events) => match d.store.high_water().await {
                    Ok(high_water) => Response::Events { events, high_water },
                    Err(e) => Response::error("storage", e),
                },
                Err(e) => Response::error("storage", e),
            }
        }
        Request::Trace {
            session,
            turn,
            after,
            limit,
        } => {
            let limit = limit.clamp(1, WATCH_PAGE);
            match d.store.trace(session, turn, after, limit).await {
                Ok(events) => match d.store.high_water().await {
                    Ok(high_water) => Response::Events { events, high_water },
                    Err(e) => Response::error("storage", e),
                },
                Err(e) => Response::error("storage", e),
            }
        }
        Request::Snapshot { session } => match d.store.snapshot(session.clone()).await {
            Ok((high_water, turns)) => Response::Snapshot {
                session,
                high_water,
                turns,
            },
            Err(e) => Response::error("storage", e),
        },
        Request::Watch { .. } => Response::error("invalid", "watch is handled per connection"),
        Request::Status => {
            let running = d.running.lock().unwrap().keys().cloned().collect();
            Response::Status {
                pid: std::process::id(),
                build: BUILD.to_string(),
                protocol: PROTOCOL,
                high_water: d.store.high_water().await.unwrap_or(0),
                running,
            }
        }
        Request::Stop => {
            d.stopping.store(true, Ordering::SeqCst);
            d.stop_signal.notify_one();
            Response::Ok
        }
    }
}

fn unavailable(d: &Daemon) -> Response {
    if d.store.faulted() {
        Response::error(
            "storage",
            "the event log stopped accepting writes; restart the daemon after checking the disk",
        )
    } else {
        Response::error("stopping", "the daemon is stopping")
    }
}

/// One watch: committed events of a session after its own cursor, through
/// its own filter.
struct Watcher {
    d: Arc<Daemon>,
    tx: mpsc::Sender<ResponseEnvelope>,
    id: u64,
    session: String,
    filter: WatchFilter,
    laggard: Arc<tokio::sync::Notify>,
}

impl Watcher {
    /// Subscribe to change hints first, then scan; rescan on every hint, lag
    /// or heartbeat. Hints may be dropped, committed events never are, since
    /// the cursor only advances through scanned pages. Each page is read and
    /// its reader returned before waiting on the client.
    async fn run(self, mut cursor: i64) {
        let mut hints = self.d.store.subscribe();
        let limit = slow_client_limit();
        loop {
            loop {
                let page = match self
                    .d
                    .store
                    .watch_page(self.session.clone(), cursor, WATCH_PAGE, self.filter)
                    .await
                {
                    Ok(p) => p,
                    Err(e) => {
                        let _ = self.send(Response::error("storage", e), limit).await;
                        return;
                    }
                };
                let full = page.len() as u32 == WATCH_PAGE;
                for event in page {
                    cursor = event.seq;
                    if !self.send(Response::Event { event }, limit).await {
                        return;
                    }
                }
                if !full {
                    break;
                }
            }
            loop {
                let wait = tokio::time::timeout(HEARTBEAT, hints.recv()).await;
                match wait {
                    Ok(Ok(e))
                        if e.session != self.session
                            || e.seq <= cursor
                            || !self.filter.admits(&e.kind) =>
                    {
                        continue
                    }
                    Ok(Err(broadcast::error::RecvError::Closed)) => return,
                    _ => break,
                }
            }
        }
    }

    /// False when the client is gone or too slow; a slow one is disconnected.
    async fn send(&self, body: Response, limit: Duration) -> bool {
        let msg = ResponseEnvelope { re: self.id, body };
        match tokio::time::timeout(limit, self.tx.send(msg)).await {
            Ok(Ok(())) => true,
            Ok(Err(_)) => false,
            Err(_) => {
                self.laggard.notify_one();
                false
            }
        }
    }
}
