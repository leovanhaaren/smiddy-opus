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
    read_line, write_json, Request, RequestEnvelope, Response, ResponseEnvelope, PROTOCOL,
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
}

const WATCH_PAGE: u32 = 512;
const HEARTBEAT: Duration = Duration::from_secs(1);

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
    let (tx, mut rx) = mpsc::channel::<ResponseEnvelope>(256);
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
    loop {
        let line = match read_line(&mut reader).await {
            Ok(Some(l)) => l,
            _ => break,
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
        if let Request::Watch { session, after } = env.body {
            let d = d.clone();
            let tx = tx.clone();
            watches.push(tokio::spawn(async move {
                watch_events(d, tx, id, session, after).await
            }));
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

/// Stream committed events after a cursor: subscribe to change hints first,
/// then scan; rescan on every hint, lag or heartbeat. Hints may be dropped,
/// committed events never are, since the cursor only advances by scanning.
async fn watch_events(
    d: Arc<Daemon>,
    tx: mpsc::Sender<ResponseEnvelope>,
    id: u64,
    session: String,
    mut cursor: i64,
) {
    let mut hints = d.store.subscribe();
    loop {
        loop {
            let page = match d
                .store
                .events_after(session.clone(), cursor, WATCH_PAGE)
                .await
            {
                Ok(p) => p,
                Err(e) => {
                    let _ = tx
                        .send(ResponseEnvelope {
                            re: id,
                            body: Response::error("storage", e),
                        })
                        .await;
                    return;
                }
            };
            let full = page.len() as u32 == WATCH_PAGE;
            for event in page {
                cursor = event.seq;
                if tx
                    .send(ResponseEnvelope {
                        re: id,
                        body: Response::Event { event },
                    })
                    .await
                    .is_err()
                {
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
                Ok(Ok(e)) if e.session != session || e.seq <= cursor => continue,
                Ok(Err(broadcast::error::RecvError::Closed)) => return,
                _ => break,
            }
        }
    }
}
