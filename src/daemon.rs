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
use crate::paths::{euid, identity, open_private, socket_state, Paths, SocketState};
use crate::protocol::{
    read_line, write_json, Request, RequestEnvelope, Response, ResponseEnvelope, RunningTurn,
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
    /// Tells attached watches that an explicit stop is draining.
    pub stop_notice: watch::Sender<bool>,
    /// Submits and retries past the admission gate whose attempt is not
    /// registered in `running` yet; a drain waits for them too.
    pub admitting: std::sync::atomic::AtomicUsize,
    /// Live watches that have not yet written their stop notice; a drain
    /// waits for them, for a bounded grace period.
    pub notices_pending: std::sync::atomic::AtomicUsize,
}

/// Counts one admission in flight for as long as it lives.
pub struct Admitting<'a>(&'a Daemon);

impl<'a> Admitting<'a> {
    /// Enter the admission gate, or `None` when the daemon is stopping. The
    /// count rises before the stop flag is checked, so a drain that sees no
    /// admissions in flight after setting the flag cannot miss one.
    pub fn enter(d: &'a Daemon) -> Option<Self> {
        d.admitting.fetch_add(1, Ordering::SeqCst);
        if d.stopping.load(Ordering::SeqCst) {
            d.admitting.fetch_sub(1, Ordering::SeqCst);
            return None;
        }
        Some(Admitting(d))
    }
}

impl Drop for Admitting<'_> {
    fn drop(&mut self) {
        self.0.admitting.fetch_sub(1, Ordering::SeqCst);
    }
}

const WATCH_PAGE: u32 = 512;
/// Byte budget for one `events` page, under the protocol limit.
const PAGE_BYTES: usize = 2 << 20;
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

    // We hold the lifetime lock, so a socket file is stale unless some
    // process without the lock serves it; then refuse rather than steal.
    // Only a refused connection proves nobody listens.
    if socket_state(&paths.socket)? == SocketState::OwnedSocket {
        let probed = identity(&paths.socket);
        match std::os::unix::net::UnixStream::connect(&paths.socket) {
            Ok(_) => {
                return Err(format!(
                "refusing to replace {}: something answers on it without holding the daemon lock",
                paths.socket.display()
            ))
            }
            Err(e) if e.raw_os_error() == Some(libc::ECONNREFUSED) => {}
            Err(e) => {
                return Err(format!(
                    "refusing to replace {}: cannot tell whether it is stale ({e})",
                    paths.socket.display()
                ))
            }
        }
        // Remove only the very file that refused the connection.
        if identity(&paths.socket) != probed {
            return Err(format!(
                "refusing to replace {}: it changed while being checked",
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
        // Remember what we bound, so shutdown removes only our own socket.
        let bound = identity(&paths.socket);
        let mut pid = open_private(&paths.pid, true)?;
        writeln!(pid, "{}", std::process::id()).map_err(|e| e.to_string())?;
        let pid_identity = identity(&paths.pid);
        crate::hooks::log_if_active();

        let (stop_notice, _) = watch::channel(false);
        let daemon = Arc::new(Daemon {
            http: crate::providers::http_client()?,
            paths: paths.clone(),
            store,
            running: Mutex::new(HashMap::new()),
            stopping: AtomicBool::new(false),
            stop_signal: tokio::sync::Notify::new(),
            stop_notice,
            admitting: std::sync::atomic::AtomicUsize::new(0),
            notices_pending: std::sync::atomic::AtomicUsize::new(0),
        });
        session::recover(&daemon).await?;
        crate::ids::log_line(&format!(
            "smiddy daemon {BUILD} (protocol {PROTOCOL}) pid {} listening, umask {:03o}",
            std::process::id(),
            current_umask()
        ));

        let mut term = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())
            .map_err(|e| e.to_string())?;
        // Explicit stop drains: no new admissions, but clients can still
        // attach, watch and cancel until nothing runs.
        let mut draining = false;
        // When the drain had nothing left but stop notices to deliver.
        let mut idle_since: Option<tokio::time::Instant> = None;
        let mut tick = tokio::time::interval(Duration::from_millis(20));
        loop {
            tokio::select! {
                conn = listener.accept() => {
                    if let Ok((stream, _)) = conn {
                        let d = daemon.clone();
                        tokio::spawn(async move { connection(d, stream).await });
                    }
                }
                _ = term.recv() => break,
                _ = daemon.stop_signal.notified(), if !draining => {
                    draining = true;
                }
                _ = tick.tick(), if draining => {
                    // Done when nothing runs and no admission is between the
                    // gate and its attempt. Stop notices get a short grace
                    // period to be written; a client that stopped reading
                    // never holds the daemon up (clients never restart a
                    // daemon on their own, so a lost notice is harmless).
                    let idle = daemon.running.lock().unwrap().is_empty()
                        && daemon.admitting.load(Ordering::SeqCst) == 0;
                    if !idle {
                        idle_since = None;
                        continue;
                    }
                    let since = *idle_since.get_or_insert_with(tokio::time::Instant::now);
                    if daemon.notices_pending.load(Ordering::SeqCst) == 0
                        || since.elapsed() >= NOTICE_GRACE
                    {
                        break;
                    }
                }
            }
        }
        daemon.stopping.store(true, Ordering::SeqCst);
        // Fold the WAL into the database so a stopped home is one file.
        let _ = daemon
            .store
            .read(|c| c.query_row("PRAGMA wal_checkpoint(TRUNCATE)", [], |_| Ok(())))
            .await;
        remove_if_same(&paths.socket, bound);
        remove_if_same(&paths.pid, pid_identity);
        Ok::<(), String>(())
    });
    drop(lock);
    result.map(|_| 0)
}

/// The process umask (read by setting it and restoring it).
fn current_umask() -> u32 {
    unsafe {
        let m = libc::umask(0o077);
        libc::umask(m);
        m as u32
    }
}

/// Remove `path` only if it is still the file we created.
fn remove_if_same(path: &std::path::Path, ours: Option<(u64, u64)>) {
    if ours.is_some() && identity(path) == ours {
        let _ = std::fs::remove_file(path);
    }
}

fn running_turns(d: &Daemon) -> Vec<RunningTurn> {
    let mut v: Vec<RunningTurn> = d
        .running
        .lock()
        .unwrap()
        .iter()
        .map(|(s, (t, a, _))| RunningTurn {
            session: s.clone(),
            turn: *t,
            attempt: *a,
        })
        .collect();
    v.sort_by(|a, b| (&a.session, a.turn).cmp(&(&b.session, b.turn)));
    v
}

async fn connection(d: Arc<Daemon>, stream: UnixStream) {
    match stream.peer_cred() {
        Ok(c) if crate::paths::peer_allowed(c.uid(), euid()) => {}
        _ => return,
    }
    let (r, w) = stream.into_split();
    let mut reader = BufReader::new(r);
    // Bounded: a client that stops reading slows only its own watch.
    let (tx, mut rx) = mpsc::channel::<ResponseEnvelope>(CONN_QUEUE);
    let writer = tokio::spawn(async move {
        let mut w = w;
        let mut held = false;
        while let Some(msg) = rx.recv().await {
            // Test hook: hold this connection's writer at its first watch
            // event, so the queue behind it fills (see `writer_queue`).
            if !held && matches!(msg.body, Response::Event { .. }) {
                held = true;
                crate::hooks::hooks().barrier("writer").await;
            }
            if write_json(&mut w, &msg).await.is_err() {
                break;
            }
        }
    });

    // Whether this connection opened a session before a stop: only such a
    // connection may watch while the daemon drains.
    let mut attached_before_stop = false;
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
            if d.stopping.load(Ordering::SeqCst) && !attached_before_stop {
                let body = stopping_refusal(&d);
                if tx.send(ResponseEnvelope { re: id, body }).await.is_err() {
                    break;
                }
                continue;
            }
            let wd = d.clone();
            let tx = tx.clone();
            watches.push(tokio::spawn(async move {
                watch_events(wd, tx, id, session, after).await
            }));
            continue;
        }
        let opening = matches!(env.body, Request::Open { .. });
        let body = handle(&d, env.body).await;
        if opening && matches!(body, Response::Session { .. }) {
            attached_before_stop = true;
        }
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

/// Messages queued per connection before its producers wait.
const CONN_QUEUE: usize = 256;

/// How long a drained daemon waits for stop notices to be written.
const NOTICE_GRACE: Duration = Duration::from_secs(2);

/// Counts a watch in `notices_pending` until it sent its stop notice or
/// ended.
struct NoticePending<'a> {
    d: &'a Daemon,
    counted: std::cell::Cell<bool>,
}

impl<'a> NoticePending<'a> {
    fn new(d: &'a Daemon) -> Self {
        d.notices_pending.fetch_add(1, Ordering::SeqCst);
        NoticePending {
            d,
            counted: std::cell::Cell::new(true),
        }
    }

    fn done(&self) {
        if self.counted.replace(false) {
            self.d.notices_pending.fetch_sub(1, Ordering::SeqCst);
        }
    }
}

impl Drop for NoticePending<'_> {
    fn drop(&mut self) {
        self.done();
    }
}

/// The refusal a new client gets while the daemon stops. It always names
/// `smiddy cancel`, since a reply still being admitted may hang too.
fn stopping_refusal(d: &Daemon) -> Response {
    let running = running_turns(d).len();
    let admitting = d.admitting.load(Ordering::SeqCst);
    let what = match (running, admitting) {
        (0, 0) => "nothing is running any more".to_string(),
        (n, 0) => format!(
            "{n} repl{} still running",
            if n == 1 { "y is" } else { "ies are" }
        ),
        (n, a) => format!(
            "{} repl{} running or starting",
            n + a,
            if n + a == 1 { "y is" } else { "ies are" }
        ),
    };
    Response::error(
        "stopping",
        format!(
            "the daemon is stopping ({what}); run `smiddy cancel` to cancel running replies, then run smiddy again once it has stopped"
        ),
    )
}

async fn handle(d: &Arc<Daemon>, req: Request) -> Response {
    let refuse_new = d.stopping.load(Ordering::SeqCst) || d.store.faulted();
    match req {
        Request::Hello { .. } => Response::error("invalid", "already greeted"),
        // While stopping, nothing new attaches; `smiddy cancel` (or a client
        // attached before the stop) can still cancel what runs.
        Request::Open { .. } if d.stopping.load(Ordering::SeqCst) => stopping_refusal(d),
        Request::Open { session } => session::open(d, session, !refuse_new).await,
        Request::Submit {
            command_id,
            session,
            text,
        } => {
            let Some(_gate) = Admitting::enter(d).filter(|_| !d.store.faulted()) else {
                return unavailable(d);
            };
            crate::hooks::hooks().barrier("admission").await;
            session::submit(d, command_id, session, text).await
        }
        Request::Retry {
            command_id,
            session,
            turn,
        } => {
            let Some(_gate) = Admitting::enter(d).filter(|_| !d.store.faulted()) else {
                return unavailable(d);
            };
            session::retry(d, command_id, session, turn).await
        }
        Request::Query { command_id } => session::query(d, command_id).await,
        Request::Cancel { session } => session::cancel(d, session).await,
        Request::Events {
            session,
            after,
            limit,
        } => {
            let limit = limit.clamp(1, WATCH_PAGE);
            match d.store.events_after(session, after, limit).await {
                Ok(mut events) => {
                    // Keep the page within the byte budget; the client asks
                    // again after the last event it got.
                    let mut size = 0;
                    let mut keep = 0;
                    for e in &events {
                        size += serde_json::to_string(e).map(|s| s.len()).unwrap_or(0);
                        if keep > 0 && size > PAGE_BYTES {
                            break;
                        }
                        keep += 1;
                    }
                    events.truncate(keep);
                    match d.store.high_water().await {
                        Ok(high_water) => Response::Events { events, high_water },
                        Err(e) => Response::error("storage", e),
                    }
                }
                Err(e) => Response::error("storage", e),
            }
        }
        Request::Watch { .. } => Response::error("invalid", "watch is handled per connection"),
        Request::Status => Response::Status {
            pid: std::process::id(),
            build: BUILD.to_string(),
            protocol: PROTOCOL,
            high_water: d.store.high_water().await.unwrap_or(0),
            running: running_turns(d),
            stopping: d.stopping.load(Ordering::SeqCst),
        },
        Request::Stop => {
            // Repeated stops only report; nothing is forced.
            if !d.stopping.swap(true, Ordering::SeqCst) {
                d.stop_notice.send_replace(true);
            }
            d.stop_signal.notify_one();
            Response::Stopping {
                running: running_turns(d),
            }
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
    let mut stop = d.stop_notice.subscribe();
    // The stop notice is sent by this watch itself, in order with its events
    // and through the same (awaited) send, so a full queue delays it rather
    // than dropping it. A watch counts as pending until it has sent it.
    let _pending = NoticePending::new(&d);
    let mut notified = false;
    loop {
        // Whether the stop was already requested when this scan began: only
        // then has the scan covered every event committed before the stop,
        // so the notice may follow it.
        let stop_before_scan = *stop.borrow_and_update();
        loop {
            let scanned = if crate::hooks::hooks().watch_scan_fails() {
                Err("test hook: watch scan failed".to_string())
            } else {
                d.store
                    .events_after(session.clone(), cursor, WATCH_PAGE)
                    .await
            };
            let page = match scanned {
                Ok(p) => p,
                Err(e) => {
                    // End the watch explicitly so the client reconnects from
                    // its cursor instead of waiting forever.
                    crate::ids::log_line(&format!("watch ended: {e}"));
                    let _ = tx
                        .send(ResponseEnvelope {
                            re: id,
                            body: Response::WatchEnded {
                                reason: "the daemon could not read the event log".into(),
                            },
                        })
                        .await;
                    return;
                }
            };
            let full = page.len() as u32 == WATCH_PAGE;
            for event in page {
                cursor = event.seq;
                if tx.capacity() == 0 {
                    // Test hook: the queue is full and this watch waits.
                    crate::hooks::hooks().mark("queue_full");
                }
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
        if !notified && !stop_before_scan && *stop.borrow() {
            // The stop came during this scan: scan once more first.
            continue;
        }
        if !notified && stop_before_scan {
            notified = true;
            let notice = ResponseEnvelope {
                re: id,
                body: Response::Stopping {
                    running: running_turns(&d),
                },
            };
            if tx.send(notice).await.is_err() {
                return;
            }
            _pending.done();
        }
        loop {
            tokio::select! {
                wait = tokio::time::timeout(HEARTBEAT, hints.recv()) => match wait {
                    Ok(Ok(e)) if e.session != session || e.seq <= cursor => continue,
                    Ok(Err(broadcast::error::RecvError::Closed)) => return,
                    _ => break,
                },
                // On stop, rescan once more and send the notice.
                _ = stop.changed(), if !notified => break,
            }
        }
    }
}
