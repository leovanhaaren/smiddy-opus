//! The terminal client. It draws an editable composer before doing anything
//! else, then connects to (or starts) the daemon in the background.

pub mod app;
pub mod conn;
pub mod inspector;
pub mod workspace;

use std::sync::Arc;
use std::time::Duration;

use crossterm::event::{DisableBracketedPaste, EnableBracketedPaste, Event as TermEvent, KeyEvent};
use crossterm::terminal::{
    disable_raw_mode, enable_raw_mode, EnterAlternateScreen, LeaveAlternateScreen,
};
use crossterm::ExecutableCommand;
use ratatui::backend::CrosstermBackend;
use ratatui::Terminal;
use tokio::sync::mpsc;

use crate::ids::new_id;
use crate::paths::Paths;
use crate::protocol::{Request, Response};
use crate::session::MAX_PROMPT_BYTES;
use app::{Action, App, Link, NoticeKind, TurnState};
use conn::{Conn, ConnectError, RequestError};

/// How long Ctrl+Q waits for in-flight commands to be answered.
const QUIT_ACK_WAIT: Duration = Duration::from_secs(3);
/// How soon an inconclusive submit is asked about again.
const RECHECK: Duration = Duration::from_millis(500);
/// Watch messages forwarded to the UI loop and not yet handled, across all
/// watches. A watch task waits for room, its bounded connection queue then
/// fills, the connection reader stops reading, and the daemon disconnects a
/// client that falls this far behind; it reconnects after its cursor. Keys
/// never wait for this room.
const WATCH_IN_FLIGHT: usize = 1024;

/// Room for one forwarded watch message, given back when the UI loop has
/// handled it (dropped with the message).
type Room = tokio::sync::OwnedSemaphorePermit;

enum Msg {
    Key(KeyEvent),
    Paste(String),
    Resize(u16, u16),
    InputClosed,
    Connected(Arc<Conn>, String),
    /// Connecting or opening the session failed. `unreachable`: nothing
    /// answers on the socket; `stopping`: the daemon refuses new clients.
    ConnectFailed {
        error: String,
        unreachable: bool,
        stopping: bool,
    },
    /// A session watch event; `gen` names the watch it came from.
    Event(u64, crate::store::Event, Room),
    Stopping(usize),
    WatchEnded(u64, String),
    /// The session watch of generation `gen` has this daemon-side id.
    WatchId(u64, Arc<Conn>, u64),
    /// A page of session summaries for the Workspace.
    Sessions {
        conn: Arc<Conn>,
        after: Option<i64>,
        result: Result<Response, String>,
    },
    /// Summaries of sessions that changed, from the sessions watch.
    SessionsChanged(Arc<Conn>, i64, Vec<crate::protocol::SessionSummary>, Room),
    /// The sessions watch of this connection ended.
    SessionsEnded(Arc<Conn>),
    /// Load a page of the session list again on the current connection.
    ReloadSessions(Option<i64>),
    /// A new session was opened for this client.
    NewSession(Result<Response, String>),
    /// A seen marker could not be recorded.
    SeenFailed(Arc<Conn>, String, i64),
    Submitted {
        command_id: String,
        result: Result<Response, RequestError>,
    },
    Queried {
        command_id: String,
        result: Result<Response, RequestError>,
    },
    Recheck(String),
    /// A page of turn summaries: the newest on first attach, then earlier
    /// pages in the background.
    Snapshot {
        conn: Arc<Conn>,
        session: String,
        before: Option<i64>,
        result: Result<Response, String>,
    },
    /// An Inspector trace page, or why it could not be read.
    Trace {
        turn: i64,
        token: u64,
        result: Result<Response, String>,
    },
    /// A cancel or retry finished; `id` matches its tracking entry.
    Reply {
        id: u64,
        what: &'static str,
        result: Result<Response, String>,
    },
}

/// Restores the terminal even when the client panics or errors out.
struct TermGuard;

impl Drop for TermGuard {
    fn drop(&mut self) {
        let _ = std::io::stdout().execute(DisableBracketedPaste);
        let _ = disable_raw_mode();
        let _ = std::io::stdout().execute(LeaveAlternateScreen);
        let _ = std::io::stdout().execute(crossterm::cursor::Show);
    }
}

pub fn run() -> Result<(), String> {
    let paths = Paths::resolve()?;
    // Raw mode first, so keys typed while starting stay in the tty buffer.
    enable_raw_mode().map_err(|e| format!("this terminal does not support raw mode: {e}"))?;
    let guard = TermGuard;
    std::io::stdout()
        .execute(EnterAlternateScreen)
        .map_err(|e| e.to_string())?;
    // Pasted text arrives as one event, so a newline in it never sends.
    let _ = std::io::stdout().execute(EnableBracketedPaste);
    let mut term =
        Terminal::new(CrosstermBackend::new(std::io::stdout())).map_err(|e| e.to_string())?;
    let mut app = App::new();
    term.draw(|f| app.draw(f)).map_err(|e| e.to_string())?;

    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .map_err(|e| e.to_string())?;
    let result = rt.block_on(run_loop(paths, &mut term, &mut app));
    drop(term);
    drop(guard);
    match &result {
        Err(e) => eprintln!("smiddy: {e}"),
        Ok(exit) => {
            for line in &exit.lines {
                println!("{line}");
            }
        }
    }
    result.map(|_| ())
}

/// What the shell is told after the client exits.
#[derive(Default)]
struct Exit {
    lines: Vec<String>,
}

fn spawn_input(tx: mpsc::UnboundedSender<Msg>) {
    std::thread::spawn(move || loop {
        let msg = match crossterm::event::read() {
            Ok(TermEvent::Key(k)) => Msg::Key(k),
            Ok(TermEvent::Paste(s)) => Msg::Paste(s),
            Ok(TermEvent::Resize(w, h)) => Msg::Resize(w, h),
            Ok(_) => continue,
            Err(_) => {
                let _ = tx.send(Msg::InputClosed);
                return;
            }
        };
        if tx.send(msg).is_err() {
            return;
        }
    });
}

/// Connect, and open the session. Only the first connection of a client may
/// start a daemon; once a client has been connected, a daemon that went
/// away (stopped, crashed or drained) is never started again by it.
fn spawn_connect(
    paths: Paths,
    session: Option<String>,
    tx: mpsc::UnboundedSender<Msg>,
    delay: Duration,
    may_start: bool,
) {
    tokio::spawn(async move {
        tokio::time::sleep(delay).await;
        if let Some(ms) = std::env::var("SMIDDY_TEST_CONNECT_DELAY_MS")
            .ok()
            .and_then(|v| v.parse().ok())
        {
            // Test hook: hold the connection back to observe the pre-connect composer.
            tokio::time::sleep(Duration::from_millis(ms)).await;
        }
        let connected = if may_start {
            conn::connect_or_start(&paths).await.map_err(|e| (e, false))
        } else {
            Conn::connect(&paths).await.map_err(|e| match e {
                ConnectError::Unreachable(m) => (m, true),
                ConnectError::Fatal(m) => (m, false),
            })
        };
        let conn = match connected {
            Ok(c) => Arc::new(c),
            Err((error, unreachable)) => {
                let _ = tx.send(Msg::ConnectFailed {
                    error,
                    unreachable,
                    stopping: false,
                });
                return;
            }
        };
        let msg = match conn
            .request(Request::Open {
                session,
                new: false,
            })
            .await
        {
            Ok(Response::Session { session, .. }) => Msg::Connected(conn, session),
            Ok(Response::Error { code, message }) => Msg::ConnectFailed {
                stopping: code == "stopping",
                error: message,
                unreachable: false,
            },
            Ok(other) => Msg::ConnectFailed {
                error: format!("unexpected reply {other:?}"),
                unreachable: false,
                stopping: false,
            },
            Err(error) => Msg::ConnectFailed {
                error,
                unreachable: true,
                stopping: false,
            },
        };
        let _ = tx.send(msg);
    });
}

fn spawn_watch(
    conn: Arc<Conn>,
    session: String,
    after: i64,
    gen: u64,
    tx: mpsc::UnboundedSender<Msg>,
    room: Arc<tokio::sync::Semaphore>,
) {
    tokio::spawn(async move {
        let (id, mut rx) = match conn.watch(session, after).await {
            Ok((id, rx)) => {
                let _ = tx.send(Msg::WatchId(gen, conn.clone(), id));
                (id, rx)
            }
            Err(e) => {
                let _ = tx.send(Msg::WatchEnded(gen, e));
                return;
            }
        };
        // Retire the routing entry when this watch ends (not only when the
        // connection closes).
        let _retire = Retire(conn.clone(), id);
        // Read the watch until it ends. The connection reader forwards every
        // message, a stop notice included, before it closes the channel, so
        // nothing queued is lost to a closing connection.
        let reason = loop {
            match rx.recv().await {
                Some(Response::Event { event }) => {
                    let Ok(permit) = room.clone().acquire_owned().await else {
                        return;
                    };
                    if tx.send(Msg::Event(gen, event, permit)).is_err() {
                        return;
                    }
                }
                Some(Response::Stopping { running }) => {
                    let _ = tx.send(Msg::Stopping(running.len()));
                }
                Some(Response::WatchEnded { reason }) => break reason,
                Some(Response::Error { message, .. }) => break message,
                Some(_) => {}
                None => break "the daemon connection closed".to_string(),
            }
        };
        let _ = tx.send(Msg::WatchEnded(gen, reason));
    });
}

/// Stops routing a watch's messages when dropped, however its task ends.
struct Retire(Arc<Conn>, u64);

impl Drop for Retire {
    fn drop(&mut self) {
        self.0.forget_watch(self.1);
    }
}

/// Ask for a page of session summaries after creation order `after`.
fn spawn_sessions(conn: Arc<Conn>, after: Option<i64>, tx: mpsc::UnboundedSender<Msg>) {
    tokio::spawn(async move {
        let result = conn.request(Request::Sessions { after }).await;
        let _ = tx.send(Msg::Sessions {
            conn,
            after,
            result,
        });
    });
}

/// Follow session summaries after `after` for the Workspace. When it ends,
/// its routing entry is retired and the list reloads (see
/// `Msg::SessionsEnded`); aborting it with its connection does the same.
fn spawn_sessions_watch(
    conn: Arc<Conn>,
    after: i64,
    tx: mpsc::UnboundedSender<Msg>,
    room: Arc<tokio::sync::Semaphore>,
) -> tokio::task::AbortHandle {
    tokio::spawn(async move {
        let (id, mut rx) = match conn.watch_sessions(after).await {
            Ok(w) => w,
            Err(_) => {
                let _ = tx.send(Msg::SessionsEnded(conn));
                return;
            }
        };
        // Retires the routing entry however this task ends (also aborted).
        let _retire = Retire(conn.clone(), id);
        while let Some(r) = rx.recv().await {
            match r {
                Response::Sessions {
                    high_water,
                    sessions,
                    ..
                } => {
                    let Ok(permit) = room.clone().acquire_owned().await else {
                        return;
                    };
                    if tx
                        .send(Msg::SessionsChanged(
                            conn.clone(),
                            high_water,
                            sessions,
                            permit,
                        ))
                        .is_err()
                    {
                        return;
                    }
                }
                Response::WatchEnded { .. } | Response::Error { .. } => break,
                _ => {}
            }
        }
        let _ = tx.send(Msg::SessionsEnded(conn));
    })
    .abort_handle()
}

/// Whether a delayed reload of the page after `after` is still wanted: a
/// later page always (the watch only reports changes, never the sessions
/// the failed page missed), the first page only while no watch runs (it
/// restarts the watch).
fn reload_wanted(after: Option<i64>, watching: bool) -> bool {
    after.is_some() || !watching
}

/// Ask for a page of the session list again after a pause (a refused page
/// or an ended sessions watch, which reloads from the first page).
fn reload_sessions_later(tx: mpsc::UnboundedSender<Msg>, after: Option<i64>) {
    tokio::spawn(async move {
        tokio::time::sleep(Duration::from_secs(2)).await;
        let _ = tx.send(Msg::ReloadSessions(after));
    });
}

fn spawn_seen(conn: Arc<Conn>, session: String, through: i64, tx: mpsc::UnboundedSender<Msg>) {
    tokio::spawn(async move {
        let r = conn
            .request(Request::Seen {
                session: session.clone(),
                through,
            })
            .await;
        if !matches!(r, Ok(Response::Ok)) {
            let _ = tx.send(Msg::SeenFailed(conn, session, through));
        }
    });
}

fn spawn_new_session(conn: Arc<Conn>, tx: mpsc::UnboundedSender<Msg>) {
    tokio::spawn(async move {
        let r = conn
            .request(Request::Open {
                session: None,
                new: true,
            })
            .await;
        let _ = tx.send(Msg::NewSession(r));
    });
}

fn spawn_trace(
    conn: Arc<Conn>,
    session: String,
    (turn, after, token): (i64, i64, u64),
    tx: mpsc::UnboundedSender<Msg>,
) {
    tokio::spawn(async move {
        let result = conn
            .request(Request::Trace {
                session,
                turn,
                after,
                limit: inspector::TRACE_PAGE,
            })
            .await;
        let _ = tx.send(Msg::Trace {
            turn,
            token,
            result,
        });
    });
}

/// Ask for a page of turn summaries: the newest (`before` None) or the
/// turns before `before`.
fn spawn_snapshot(
    conn: Arc<Conn>,
    session: String,
    before: Option<i64>,
    tx: mpsc::UnboundedSender<Msg>,
) {
    tokio::spawn(async move {
        let r = conn
            .request(Request::Snapshot {
                session: session.clone(),
                before,
            })
            .await;
        let _ = tx.send(Msg::Snapshot {
            conn,
            session,
            before,
            result: r,
        });
    });
}

fn submit(
    conn: Arc<Conn>,
    session: String,
    command_id: String,
    text: String,
    tx: mpsc::UnboundedSender<Msg>,
) {
    tokio::spawn(async move {
        let result = conn
            .request_checked(Request::Submit {
                command_id: command_id.clone(),
                session,
                text,
            })
            .await;
        let _ = tx.send(Msg::Submitted { command_id, result });
    });
}

fn query(conn: Arc<Conn>, command_id: String, tx: mpsc::UnboundedSender<Msg>) {
    tokio::spawn(async move {
        let result = conn
            .request_checked(Request::Query {
                command_id: command_id.clone(),
            })
            .await;
        let _ = tx.send(Msg::Queried { command_id, result });
    });
}

/// A submit whose outcome is not known yet. It stays until the daemon
/// answers conclusively; it is never resent blindly.
#[derive(Clone)]
struct Unacked {
    command_id: String,
    /// The session it was sent to; a refused prompt goes back there.
    session: String,
    text: String,
}

/// Where Ctrl+Q stands. Confirmation itself lives in `App` (its key
/// handling knows that only a second Ctrl+Q confirms).
#[derive(PartialEq)]
enum Quit {
    No,
    /// Waiting for commands already on their way. Ctrl+Q again asks before
    /// abandoning them.
    Finishing,
    Now,
}

/// What this client knows about the reply it last acted on, for the line
/// printed when it detaches.
#[derive(Clone, Debug, PartialEq)]
enum Last {
    None,
    /// A prompt or retry was admitted as this attempt of this session.
    Started(String, i64, i64),
    /// This client's cancel of this attempt was acknowledged.
    Cancelled(String, i64, i64),
}

struct Client {
    paths: Paths,
    tx: mpsc::UnboundedSender<Msg>,
    /// Bounds watch messages queued for the loop (see `WATCH_IN_FLIGHT`).
    room: Arc<tokio::sync::Semaphore>,
    conn: Option<Arc<Conn>>,
    /// A connection attempt is under way.
    connecting: bool,
    /// The client was connected once; it never starts a daemon after that.
    was_connected: bool,
    unacked: Option<Unacked>,
    reconnect_delay: Duration,
    /// An explicit stop was observed.
    stop_seen: bool,
    /// Cancel and retry requests sent and not answered yet.
    in_flight: Vec<(u64, &'static str)>,
    next_req: u64,
    quit: Quit,
    last: Last,
    /// The terminal closed: no one can answer a question any more.
    input_closed: bool,
    /// Outcomes the user may not have seen (failed or unsent commands),
    /// repeated in the shell after detaching.
    outcomes: Vec<String>,
    /// Generation of the shown session's watch; events of older ones are
    /// dropped (the session they belong to resumes from its own cursor).
    watch_gen: u64,
    /// The daemon's id of the current watch, once known, for `unwatch`.
    watch_id: Option<u64>,
    /// A new session was asked for and not answered yet, with the view
    /// generation it was asked from.
    opening_new: Option<u64>,
    /// The running sessions watch, ended when its connection is replaced.
    sessions_watch: Option<tokio::task::AbortHandle>,
}

impl Client {
    fn connect_again(&mut self, app: &App) {
        if self.connecting {
            return;
        }
        self.connecting = true;
        spawn_connect(
            self.paths.clone(),
            app.session.clone(),
            self.tx.clone(),
            self.reconnect_delay,
            false,
        );
        self.reconnect_delay = (self.reconnect_delay * 2).min(Duration::from_secs(2));
    }

    /// Send the queued prompt if nothing is in flight and we are connected.
    fn pump(&mut self, app: &mut App) {
        if self.unacked.is_some() {
            return;
        }
        let (Some(c), Some(s)) = (&self.conn, &app.session) else {
            return;
        };
        if let Some(text) = app.queued.take() {
            let command_id = new_id("c");
            submit(
                c.clone(),
                s.clone(),
                command_id.clone(),
                text.clone(),
                self.tx.clone(),
            );
            self.unacked = Some(Unacked {
                command_id,
                session: s.clone(),
                text,
            });
        }
    }

    /// Ask the daemon for an Inspector trace page.
    fn fetch(&mut self, app: &mut App, req: (i64, i64, u64)) {
        match (&self.conn, &app.session) {
            (Some(c), Some(s)) => spawn_trace(c.clone(), s.clone(), req, self.tx.clone()),
            // Not connected: the request is made again after reconnecting.
            _ => {
                app.trace_failed(req.0, req.2);
            }
        }
    }

    /// Ask about the uncertain submit again soon, on the current connection.
    fn recheck_later(&self, command_id: String) {
        let tx = self.tx.clone();
        tokio::spawn(async move {
            tokio::time::sleep(RECHECK).await;
            let _ = tx.send(Msg::Recheck(command_id));
        });
    }

    fn track(&mut self, app: &mut App, what: &'static str, req: Request) {
        let Some(c) = self.conn.clone() else {
            self.outcome(
                app,
                format!("Not connected to the daemon, so the {what} was not sent."),
            );
            return;
        };
        let id = self.next_req;
        self.next_req += 1;
        self.in_flight.push((id, what));
        let tx = self.tx.clone();
        tokio::spawn(async move {
            let result = c.request(req).await;
            let _ = tx.send(Msg::Reply { id, what, result });
        });
    }

    fn busy_with_commands(&self, app: &App) -> bool {
        self.unacked.is_some() || app.queued.is_some() || !self.in_flight.is_empty()
    }

    /// Whether a command still waiting can reach the daemon at all.
    fn can_progress(&self) -> bool {
        self.conn.is_some() || self.connecting
    }

    /// Show an outcome, and keep it for the shell: a notice can be cleared
    /// by the very next key, Ctrl+Q included.
    fn outcome(&mut self, app: &mut App, text: String) {
        self.outcomes.push(text.clone());
        app.notify(text, NoticeKind::Transient);
    }

    /// The daemon refused or never received a prompt: give it back without
    /// overwriting what the user typed since. A prompt returned while
    /// finishing stops the detach, so it is never dropped silently.
    fn give_back(
        &mut self,
        app: &mut App,
        session: &str,
        text: String,
        message: String,
        kind: NoticeKind,
    ) {
        let shown = app.give_back_to(session, text);
        let message = if shown {
            message
        } else {
            format!("{message} The prompt is back in that session's composer (Ctrl+P).")
        };
        if self.quit == Quit::Finishing {
            self.quit = Quit::No;
            app.notify(
                format!("{message} Your prompt is back in the composer; detaching stopped."),
                NoticeKind::Sticky,
            );
            return;
        }
        app.notify(message, kind);
    }

    /// Start watching the shown session after `after`, ending the watch
    /// of the session shown before.
    fn watch_shown(&mut self, c: &Arc<Conn>, session: String, after: i64) {
        self.end_watch();
        spawn_watch(
            c.clone(),
            session,
            after,
            self.watch_gen,
            self.tx.clone(),
            self.room.clone(),
        );
    }

    /// End the current session watch: its later messages are dropped and
    /// the daemon is told to stop it.
    fn end_watch(&mut self) {
        self.watch_gen += 1;
        if let (Some(id), Some(c)) = (self.watch_id.take(), self.conn.clone()) {
            tokio::spawn(async move { c.unwatch(id).await });
        }
    }

    /// Load the shown session: its newest turn summaries then a watch, or
    /// only a watch after what it already has.
    fn attach_shown(&mut self, app: &mut App) {
        let (Some(c), Some(session)) = (self.conn.clone(), app.session.clone()) else {
            return;
        };
        if app.cursor_seq == 0 {
            // A snapshot answer starts the watch.
            self.end_watch();
            spawn_snapshot(c, session, None, self.tx.clone());
        } else {
            self.watch_shown(&c, session.clone(), app.cursor_seq);
            if let Some(before) = app.backfill_before {
                spawn_snapshot(c, session, Some(before), self.tx.clone());
            }
        }
    }

    /// Show another session, keeping this one's view. Not while a prompt
    /// waits to be sent here: it would go to the session shown.
    fn switch(&mut self, app: &mut App, session: &str, inspect: bool) {
        if app.queued.is_some() && app.session.as_deref() != Some(session) {
            app.notify(
                "A prompt is still waiting to be sent here; switch once it went out.",
                NoticeKind::Transient,
            );
            return;
        }
        if inspect {
            app.switch_to_inspect(session);
        } else {
            app.switch_to(session);
        }
        self.attach_shown(app);
        let mut action = if inspect {
            app.inspect_after_switch()
        } else {
            Action::None
        };
        // A parked Inspector asks again for the pages it lost.
        if action == Action::None {
            action = app.trace_retry();
        }
        if let Action::Fetch { turn, after, token } = action {
            self.fetch(app, (turn, after, token));
        }
    }

    /// What leaving now would lose, if anything.
    fn would_lose(&self, app: &App) -> Option<&'static str> {
        if app.unsent_drafts() > 0 {
            Some("Unsent text is not kept.")
        } else if self.busy_with_commands(app) && !self.can_progress() {
            Some("Not sent and cannot be now.")
        } else {
            None
        }
    }

    /// Ctrl+Q: leave, finish what is on its way first, or ask once.
    fn request_quit(&mut self, app: &mut App) {
        // Nobody is left to confirm when the terminal is gone.
        if self.input_closed {
            self.quit = if self.busy_with_commands(app) && self.can_progress() {
                Quit::Finishing
            } else {
                Quit::Now
            };
            return;
        }
        if let Some(loss) = self.would_lose(app) {
            app.confirm_quit(format!("{loss} Ctrl+Q again quits."));
        } else if self.busy_with_commands(app) {
            self.quit = Quit::Finishing;
            app.notify("Sending before detaching...", NoticeKind::Sticky);
        } else {
            self.quit = Quit::Now;
        }
    }
}

async fn run_loop(
    paths: Paths,
    term: &mut Terminal<CrosstermBackend<std::io::Stdout>>,
    app: &mut App,
) -> Result<Exit, String> {
    let (tx, mut rx) = mpsc::unbounded_channel::<Msg>();
    // The size first: keys before the first draw act on the real layout.
    if let Ok(size) = term.size() {
        app.resize(size.width, size.height);
    }
    spawn_input(tx.clone());
    spawn_connect(paths.clone(), None, tx.clone(), Duration::ZERO, true);

    let mut cl = Client {
        paths,
        tx: tx.clone(),
        room: Arc::new(tokio::sync::Semaphore::new(WATCH_IN_FLIGHT)),
        conn: None,
        connecting: true,
        was_connected: false,
        unacked: None,
        reconnect_delay: Duration::from_millis(100),
        stop_seen: false,
        in_flight: Vec::new(),
        next_req: 1,
        quit: Quit::No,
        last: Last::None,
        input_closed: false,
        outcomes: Vec::new(),
        watch_gen: 0,
        watch_id: None,
        opening_new: None,
        sessions_watch: None,
    };
    let mut quit_deadline: Option<tokio::time::Instant> = None;

    let mut batch: Vec<Msg> = Vec::new();
    loop {
        let first = match quit_deadline {
            Some(deadline) => match tokio::time::timeout_at(deadline, rx.recv()).await {
                Ok(m) => m,
                // Out of time: ask, never drop silently.
                Err(_) if cl.input_closed => break,
                Err(_) => {
                    quit_deadline = None;
                    cl.quit = Quit::No;
                    app.confirm_quit("No answer yet. Ctrl+Q again quits now.");
                    term.draw(|f| app.draw(f)).map_err(|e| e.to_string())?;
                    continue;
                }
            },
            None => rx.recv().await,
        };
        let Some(first) = first else { break };
        // Apply everything already queued, then draw once.
        batch.push(first);
        while let Ok(m) = rx.try_recv() {
            batch.push(m);
            if batch.len() >= 1024 {
                break;
            }
        }
        for msg in batch.drain(..) {
            handle(msg, app, &mut cl);
        }
        if cl.quit == Quit::Now {
            break;
        }
        if cl.quit == Quit::Finishing {
            // Leave once everything on its way was answered. If it can no
            // longer get there, ask instead of dropping it.
            if !cl.busy_with_commands(app) {
                break;
            }
            if !cl.can_progress() {
                cl.quit = Quit::No;
                quit_deadline = None;
                cl.request_quit(app);
            }
        } else {
            quit_deadline = None;
        }
        if cl.quit == Quit::Finishing && quit_deadline.is_none() {
            // A connection still being made gets the time it needs.
            let wait = if cl.conn.is_none() {
                conn::START_TIMEOUT + QUIT_ACK_WAIT
            } else {
                QUIT_ACK_WAIT
            };
            quit_deadline = Some(tokio::time::Instant::now() + wait);
        }
        term.draw(|f| app.draw(f)).map_err(|e| e.to_string())?;
        // What this frame showed: an answer on screen is recorded as seen.
        if let (Some((session, through)), Some(c)) = (app.seen_due(), cl.conn.clone()) {
            spawn_seen(c, session, through, cl.tx.clone());
        }
    }

    let mut exit = Exit::default();
    exit.lines.append(&mut cl.outcomes);
    if let Some(u) = &cl.unacked {
        exit.lines.push(format!(
            "Your prompt may not have reached the daemon; run `smiddy` to check. It was: {}",
            preview(&u.text)
        ));
    } else if let Some(q) = &app.queued {
        exit.lines
            .push(format!("Your prompt was not sent: {}", preview(q)));
    }
    let uncertain = !cl.in_flight.is_empty();
    for (_, what) in &cl.in_flight {
        exit.lines.push(format!(
            "The {what} you asked for may not have reached the daemon; run `smiddy` to check."
        ));
    }
    // Only what this client knows for its own attempt, and nothing at all
    // when a command's outcome is uncertain.
    let latest = app
        .turns
        .last()
        .map(|t| (t.turn, t.attempt, t.state.clone()));
    // The attempt this client last acted on may belong to a session no
    // longer shown: judge it by that session's summary instead.
    let elsewhere = match &cl.last {
        Last::Started(s, ..) | Last::Cancelled(s, ..) if app.session.as_ref() != Some(s) => {
            Some(s.clone())
        }
        _ => None,
    };
    if let (false, true, Some(s)) = (uncertain, cl.was_connected, elsewhere) {
        let summary = app.workspace.get(&s);
        match &cl.last {
            Last::Cancelled(..) if summary.is_some_and(|x| x.status == "cancelled") => {
                exit.lines.push("The reply was cancelled.".into())
            }
            Last::Started(_, t, _)
                if !matches!(app.link, Link::Stopped)
                    && summary.is_none_or(|x| x.running() || x.turns < *t) =>
            {
                exit.lines.push(
                    "Detached. A reply you started in another session keeps running; run `smiddy` to return to it."
                        .into(),
                )
            }
            _ => {}
        }
    } else if !uncertain && cl.was_connected {
        match (&cl.last, latest) {
            (Last::Cancelled(_, t, a), Some((lt, la, _))) if (*t, *a) == (lt, la) => {
                exit.lines.push("The reply was cancelled.".into())
            }
            (last, latest) if !matches!(app.link, Link::Stopped) => {
                let shown_running = matches!(
                    latest,
                    Some((_, _, TurnState::Waiting | TurnState::Streaming))
                );
                // An attempt this client just started whose events have not
                // arrived yet: the local view still shows the turn (or its
                // previous attempt) as ended.
                let started_unseen = match (last, &latest) {
                    (Last::Started(_, t, a), Some((lt, la, _))) => (*t, *a) != (*lt, *la),
                    (Last::Started(..), None) => true,
                    _ => false,
                };
                if shown_running || started_unseen {
                    exit.lines.push(
                        "Detached. The reply keeps running; run `smiddy` to return to it.".into(),
                    )
                }
            }
            _ => {}
        }
    }
    match app.unsent_drafts() {
        0 => {}
        1 => exit.lines.push("Your unsent draft was discarded.".into()),
        n => exit
            .lines
            .push(format!("Your {n} unsent drafts were discarded.")),
    }
    // Everything printed after leaving the alternate screen is shown
    // escaped: pasted text can carry terminal control sequences.
    exit.lines = exit
        .lines
        .iter()
        .map(|l| app::sanitize(l).replace('\n', " "))
        .collect();
    Ok(exit)
}

fn is_quit_key(k: &KeyEvent) -> bool {
    use crossterm::event::{KeyCode, KeyEventKind, KeyModifiers};
    k.kind != KeyEventKind::Release
        && k.modifiers.contains(KeyModifiers::CONTROL)
        && matches!(k.code, KeyCode::Char('q') | KeyCode::Char('d'))
}

/// The start of a prompt, on one line, for messages in the shell.
fn preview(text: &str) -> String {
    let one_line: String = text.split_whitespace().collect::<Vec<_>>().join(" ");
    let mut out: String = one_line.chars().take(60).collect();
    if out.len() < one_line.len() {
        out.push_str("...");
    }
    out
}

fn handle(msg: Msg, app: &mut App, cl: &mut Client) {
    match msg {
        Msg::Key(k) => {
            // While finishing, keys are not dispatched (they could change
            // what is waiting to be sent); only Ctrl+Q acts, and it asks.
            if cl.quit == Quit::Finishing {
                if is_quit_key(&k) {
                    if app.confirming_quit {
                        cl.quit = Quit::Now;
                    } else {
                        app.confirm_quit("Still sending. Ctrl+Q again quits now.");
                    }
                }
                return;
            }
            match app.key(k) {
                Action::Quit => cl.request_quit(app),
                Action::ConfirmQuit => cl.quit = Quit::Now,
                Action::Submit(text) => {
                    if text.len() > MAX_PROMPT_BYTES {
                        let session = app.session.clone().unwrap_or_default();
                        cl.give_back(
                            app,
                            &session,
                            text,
                            format!(
                                "This prompt is over the {} KiB limit; shorten it and send again.",
                                MAX_PROMPT_BYTES / 1024
                            ),
                            NoticeKind::Sticky,
                        );
                        return;
                    }
                    app.queued = Some(text);
                    cl.pump(app);
                }
                Action::Cancel => {
                    // Name the reply on screen: if it already ended and a
                    // newer one started, the daemon cancels nothing.
                    if let Some((s, turn, attempt)) = app.cancel_target() {
                        cl.track(
                            app,
                            "cancel",
                            Request::Cancel {
                                session: Some(s),
                                turn,
                                attempt,
                            },
                        );
                    }
                }
                Action::Retry(turn) => {
                    if let Some(s) = app.session.clone() {
                        cl.track(
                            app,
                            "retry",
                            Request::Retry {
                                command_id: new_id("c"),
                                session: s,
                                turn,
                            },
                        );
                    }
                }
                Action::Fetch { turn, after, token } => cl.fetch(app, (turn, after, token)),
                Action::Open { session, inspect } => cl.switch(app, &session, inspect),
                Action::NewSession => match cl.conn.clone() {
                    Some(c) if cl.opening_new.is_none() => {
                        cl.opening_new = Some(app.view_gen());
                        spawn_new_session(c, cl.tx.clone());
                    }
                    Some(_) => {}
                    None => app.notify(
                        "Not connected to the daemon; no new session.",
                        NoticeKind::Transient,
                    ),
                },
                Action::None => {}
            }
        }
        Msg::Paste(_) if cl.quit == Quit::Finishing => {}
        Msg::Paste(s) => {
            if app.confirming_quit {
                app.answer_quit();
            }
            app.paste(&s)
        }
        Msg::Resize(w, h) => app.resize(w, h),
        // The terminal is gone: nobody can confirm, so finish what is on its
        // way and leave.
        Msg::InputClosed => {
            cl.input_closed = true;
            cl.request_quit(app);
        }
        Msg::Connected(c, session) => {
            cl.connecting = false;
            cl.was_connected = true;
            cl.reconnect_delay = Duration::from_millis(100);
            if !matches!(app.link, Link::Stopping { .. }) {
                app.link = Link::Connected {
                    build: c.daemon_build.clone(),
                    pid: c.daemon_pid,
                };
            }
            if app.session.is_none() {
                app.session = Some(session.clone());
            }
            // First attach: summaries at a consistent H, then only events
            // after H, instead of replaying the whole history. Later: only a
            // watch after what this view has, plus earlier turns that were
            // still being paged in when the connection went.
            cl.watch_id = None;
            cl.conn = Some(c.clone());
            cl.attach_shown(app);
            // Every session, for the Workspace and the attention count; the
            // previous connection's sessions watch ends with it.
            if let Some(w) = cl.sessions_watch.take() {
                w.abort();
            }
            spawn_sessions(c.clone(), None, cl.tx.clone());
            app.seen_retry();
            // Resolve an uncertain submit by asking, never by resending.
            if let Some(u) = &cl.unacked {
                query(c.clone(), u.command_id.clone(), cl.tx.clone());
            }
            cl.conn = Some(c);
            cl.pump(app);
            // Trace requests lost with the previous connection.
            if let Action::Fetch { turn, after, token } = app.trace_retry() {
                cl.fetch(app, (turn, after, token));
            }
        }
        Msg::Snapshot {
            conn: c,
            session,
            before,
            result,
        } => {
            // An answer from a connection that has since been replaced, or
            // for a session no longer shown, is stale: whoever shows it next
            // asks again.
            if !cl.conn.as_ref().is_some_and(|cur| Arc::ptr_eq(cur, &c))
                || app.session.as_deref() != Some(session.as_str())
            {
                return;
            }
            let Some(before) = before else {
                // The newest page: the transcript starts here and the watch
                // continues after its H; earlier pages follow.
                match result {
                    Ok(Response::Snapshot {
                        high_water,
                        turns,
                        more,
                        ..
                    }) if app.cursor_seq == 0 => {
                        let first = turns.first().map(|t| t.turn);
                        app.apply_snapshot(high_water, turns);
                        app.backfill_before = first.filter(|_| more);
                    }
                    Ok(Response::Error { message, .. }) => {
                        app.notify(message, NoticeKind::Transient);
                    }
                    // A lost connection ends the watch below, which reconnects.
                    _ => {}
                }
                // The watch first: the daemon answers one connection's
                // requests in order, so earlier pages must not delay it.
                cl.watch_shown(&c, session.clone(), app.cursor_seq);
                if let Some(first) = app.backfill_before {
                    spawn_snapshot(c, session, Some(first), cl.tx.clone());
                }
                if let Action::Fetch { turn, after, token } = app.history_loaded() {
                    cl.fetch(app, (turn, after, token));
                }
                return;
            };
            match result {
                // Only the page still wanted counts (a reconnect may have
                // asked for the same page again).
                Ok(Response::Snapshot { turns, more, .. })
                    if app.backfill_before == Some(before) =>
                {
                    let first = turns.first().map(|t| t.turn);
                    app.prepend_turns(before, turns);
                    app.backfill_before = first.filter(|_| more);
                    if let Some(first) = app.backfill_before {
                        spawn_snapshot(c, session, Some(first), cl.tx.clone());
                    }
                }
                Ok(Response::Error { message, .. }) if app.backfill_before == Some(before) => {
                    app.backfill_before = None;
                    app.notify(
                        format!("Earlier turns could not be loaded: {message}"),
                        NoticeKind::Transient,
                    );
                }
                // Lost with the connection: asked again after reconnecting.
                _ => {}
            }
        }
        Msg::Trace {
            turn,
            token,
            result,
        } => match result {
            Ok(Response::Events { events, .. }) => {
                // Pages are cut by count and by bytes: an empty page is the
                // end, a non-empty one is followed until it comes back empty.
                if let Action::Fetch { turn, after, token } = app.trace_page(turn, token, events) {
                    cl.fetch(app, (turn, after, token));
                }
            }
            Ok(Response::Error { message, .. }) => app.trace_error(turn, token, &message),
            // Lost with the connection; asked again after reconnect.
            _ => {
                app.trace_failed(turn, token);
            }
        },
        Msg::ConnectFailed {
            error,
            unreachable,
            stopping,
        } => {
            cl.connecting = false;
            if stopping {
                // A stopping daemon takes no new attachments; the message
                // says how to cancel what it still runs.
                cl.stop_seen = true;
                app.link = Link::Failed(error);
            } else if cl.was_connected && unreachable {
                // The daemon went away. Look again later, but never start one.
                app.link = Link::Stopped;
                if !cl.stop_seen {
                    cl.connect_again(app);
                }
            } else if cl.was_connected {
                app.link = Link::Reconnecting(error);
                cl.connect_again(app);
            } else {
                app.link = Link::Failed(error);
            }
        }
        Msg::Event(gen, e, _room) => {
            if gen != cl.watch_gen {
                return;
            }
            if let Action::Fetch { turn, after, token } = app.apply_event(&e) {
                cl.fetch(app, (turn, after, token));
            }
        }
        // A stop concerns the daemon, whichever watch told it.
        Msg::Stopping(n) => {
            cl.stop_seen = true;
            app.link = Link::Stopping { running: n };
        }
        Msg::WatchId(gen, c, id) => {
            let current = cl.conn.as_ref().is_some_and(|cur| Arc::ptr_eq(cur, &c));
            if gen == cl.watch_gen && current {
                cl.watch_id = Some(id);
            } else if current {
                // Ended before its id was known.
                tokio::spawn(async move { c.unwatch(id).await });
            }
        }
        Msg::WatchEnded(gen, _) if gen != cl.watch_gen => {}
        Msg::Sessions {
            conn: c,
            after,
            result,
        } => {
            if !cl.conn.as_ref().is_some_and(|cur| Arc::ptr_eq(cur, &c)) {
                return;
            }
            match result {
                Ok(Response::Sessions {
                    high_water,
                    sessions,
                    more,
                }) => {
                    let last = sessions.last().map(|s| s.order);
                    app.workspace.update(high_water, sessions);
                    if after.is_none() {
                        // Changes after the first page's read follow live.
                        if let Some(w) = cl.sessions_watch.take() {
                            w.abort();
                        }
                        cl.sessions_watch = Some(spawn_sessions_watch(
                            c.clone(),
                            high_water,
                            cl.tx.clone(),
                            cl.room.clone(),
                        ));
                    }
                    match last.filter(|_| more) {
                        Some(last) => spawn_sessions(c, Some(last), cl.tx.clone()),
                        None => app.workspace.loaded = true,
                    }
                }
                Ok(Response::Error { message, .. }) => {
                    app.notify(
                        format!("The session list could not be loaded: {message}"),
                        NoticeKind::Transient,
                    );
                    // The page that failed is asked for again, whether or
                    // not the sessions watch is running.
                    reload_sessions_later(cl.tx.clone(), after);
                }
                // Lost with the connection: reconnecting loads again.
                _ => {}
            }
        }
        Msg::SessionsChanged(c, high_water, sessions, _room) => {
            if cl.conn.as_ref().is_some_and(|cur| Arc::ptr_eq(cur, &c)) {
                app.workspace.update(high_water, sessions);
            }
        }
        Msg::SessionsEnded(c) => {
            if cl.conn.as_ref().is_some_and(|cur| Arc::ptr_eq(cur, &c)) {
                cl.sessions_watch = None;
                reload_sessions_later(cl.tx.clone(), None);
            }
        }
        // A first page also restarts the sessions watch; a later page only
        // fills in what the failed one missed.
        Msg::ReloadSessions(after) => {
            if let Some(c) = cl.conn.clone() {
                if reload_wanted(after, cl.sessions_watch.is_some()) {
                    spawn_sessions(c, after, cl.tx.clone());
                }
            }
        }
        Msg::NewSession(result) => {
            let asked_from = cl.opening_new.take();
            match result {
                // Switch only if the view is still the one Ctrl+N was pressed
                // in; keys typed since belong to what they were typed in.
                Ok(Response::Session { session, .. }) if asked_from == Some(app.view_gen()) => {
                    cl.switch(app, &session, false)
                }
                Ok(Response::Session { .. }) => app.notify(
                    "New session started; Ctrl+P opens it.",
                    NoticeKind::Transient,
                ),
                Ok(Response::Error { message, .. }) => {
                    app.notify(format!("No new session: {message}"), NoticeKind::Transient)
                }
                Err(e) => app.notify(format!("No new session: {e}"), NoticeKind::Transient),
                Ok(_) => {}
            }
        }
        // A failure on a connection since replaced says nothing about the
        // current one, which asked again after reconnecting.
        Msg::SeenFailed(c, session, through) => {
            if cl.conn.as_ref().is_some_and(|cur| Arc::ptr_eq(cur, &c)) {
                app.seen_failed(&session, through);
            }
        }
        Msg::WatchEnded(_, reason) => {
            cl.conn = None;
            if cl.stop_seen {
                // The daemon finished draining; do not start a new one.
                app.link = Link::Stopped;
            } else {
                app.link = Link::Reconnecting(reason);
                cl.connect_again(app);
            }
        }
        Msg::Submitted { command_id, result } => {
            let Some(u) = cl.unacked.clone() else { return };
            if u.command_id != command_id {
                return;
            }
            match result {
                Ok(Response::Admitted {
                    session,
                    turn,
                    attempt,
                    ..
                }) => {
                    cl.unacked = None;
                    cl.last = Last::Started(session, turn, attempt);
                    app.clear_sticky();
                }
                // Refused for a reason that describes the current state
                // (busy, too large, invalid inputs): give it back.
                Ok(Response::Error { code, message }) if code != "storage" => {
                    cl.unacked = None;
                    cl.give_back(app, &u.session, u.text, message, NoticeKind::Transient);
                }
                // Never left this process: give it back as well.
                Err(RequestError::NotSent(message)) => {
                    cl.unacked = None;
                    cl.give_back(app, &u.session, u.text, message, NoticeKind::Sticky);
                }
                // Storage trouble or a lost answer: the outcome is unknown.
                // Ask on this connection soon; reconnecting asks too.
                Ok(Response::Error { message, .. }) => {
                    app.notify(message, NoticeKind::Transient);
                    cl.recheck_later(command_id);
                }
                _ => {}
            }
            cl.pump(app);
        }
        Msg::Recheck(command_id) => {
            if cl.unacked.as_ref().map(|u| &u.command_id) == Some(&command_id) {
                if let Some(c) = &cl.conn {
                    query(c.clone(), command_id, cl.tx.clone());
                }
            }
        }
        Msg::Queried { command_id, result } => {
            let Some(u) = cl.unacked.clone() else { return };
            if u.command_id != command_id {
                return;
            }
            match result {
                Ok(Response::Admitted {
                    session,
                    turn,
                    attempt,
                    ..
                }) => {
                    cl.unacked = None;
                    cl.last = Last::Started(session, turn, attempt);
                    app.clear_sticky();
                }
                Ok(Response::Unknown { .. }) => {
                    cl.unacked = None;
                    cl.give_back(
                        app,
                        &u.session,
                        u.text,
                        "the daemon never received your prompt; press Enter to send it again"
                            .into(),
                        NoticeKind::Sticky,
                    );
                }
                // Not conclusive; ask again on this connection.
                Ok(_) => cl.recheck_later(command_id),
                Err(_) => {}
            }
            cl.pump(app);
        }
        Msg::Reply { id, what, result } => {
            cl.in_flight.retain(|(i, _)| *i != id);
            match result {
                Ok(Response::Cancelled { cancelled }) => {
                    if let Some(c) = cancelled.last() {
                        cl.last = Last::Cancelled(c.session.clone(), c.turn, c.attempt);
                    }
                }
                Ok(Response::Admitted {
                    session,
                    turn,
                    attempt,
                    ..
                }) => {
                    cl.last = Last::Started(session, turn, attempt);
                }
                Ok(Response::Error { message, .. }) => {
                    cl.outcome(app, format!("The {what} did not happen: {message}"))
                }
                Err(e) => cl.outcome(
                    app,
                    format!("The {what} may not have reached the daemon: {e}"),
                ),
                Ok(_) => {}
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::reload_wanted;

    #[test]
    fn a_failed_later_page_is_asked_again_while_the_watch_runs() {
        assert!(reload_wanted(Some(40), true));
        assert!(reload_wanted(Some(40), false));
        assert!(reload_wanted(None, false));
        assert!(!reload_wanted(None, true), "the running watch covers it");
    }
}
