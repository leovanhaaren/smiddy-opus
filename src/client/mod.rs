//! The terminal client. It draws an editable composer before doing anything
//! else, then connects to (or starts) the daemon in the background.

pub mod app;
pub mod conn;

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
use crate::paths::{save_draft, take_drafts, Paths};
use crate::protocol::{Request, Response};
use crate::session::MAX_PROMPT_BYTES;
use app::{Action, App, Link, NoticeKind};
use conn::{Conn, RequestError};

/// How long Ctrl+Q waits for in-flight commands to be answered.
const QUIT_ACK_WAIT: Duration = Duration::from_secs(3);
/// How soon an inconclusive submit is asked about again.
const RECHECK: Duration = Duration::from_millis(500);

enum Msg {
    Key(KeyEvent),
    Paste(String),
    Resize,
    InputClosed,
    Connected(Arc<Conn>, String),
    /// Connecting failed; `retry` says whether to try again.
    ConnectFailed {
        error: String,
        retry: bool,
        stopping: bool,
    },
    Event(crate::store::Event),
    Stopping(usize),
    WatchEnded(String),
    Submitted {
        command_id: String,
        result: Result<Response, RequestError>,
    },
    Queried {
        command_id: String,
        result: Result<Response, RequestError>,
    },
    Recheck(String),
    /// A cancel or retry finished; `id` matches its tracking entry.
    Reply {
        id: u64,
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
            if app.running() && !matches!(app.link, Link::Stopped) {
                println!("Detached. The reply keeps running; run `smiddy` to return to it.");
            }
            if exit.draft_saved {
                println!("Your unsent draft is saved and returns when you run `smiddy` again.");
            }
            for w in &exit.warnings {
                println!("{w}");
            }
        }
    }
    result.map(|_| ())
}

#[derive(Default)]
struct Exit {
    draft_saved: bool,
    warnings: Vec<String>,
}

fn spawn_input(tx: mpsc::UnboundedSender<Msg>) {
    std::thread::spawn(move || loop {
        let msg = match crossterm::event::read() {
            Ok(TermEvent::Key(k)) => Msg::Key(k),
            Ok(TermEvent::Paste(s)) => Msg::Paste(s),
            Ok(TermEvent::Resize(..)) => Msg::Resize,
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
            conn::connect_or_start(&paths).await
        } else {
            Conn::connect(&paths).await.map_err(|e| e.to_string())
        };
        let conn = match connected {
            Ok(c) => Arc::new(c),
            Err(error) => {
                let _ = tx.send(Msg::ConnectFailed {
                    error,
                    retry: !may_start,
                    stopping: false,
                });
                return;
            }
        };
        let msg = match conn.request(Request::Open { session }).await {
            Ok(Response::Session { session, .. }) => Msg::Connected(conn, session),
            Ok(Response::Error { code, message }) => Msg::ConnectFailed {
                // The daemon drains and has no session for us: do not start
                // another one while it is stopping.
                stopping: code == "not_found" || code == "stopping",
                error: message,
                retry: true,
            },
            Ok(other) => Msg::ConnectFailed {
                error: format!("unexpected reply {other:?}"),
                retry: true,
                stopping: false,
            },
            Err(error) => Msg::ConnectFailed {
                error,
                retry: true,
                stopping: false,
            },
        };
        let _ = tx.send(msg);
    });
}

fn spawn_watch(conn: Arc<Conn>, session: String, after: i64, tx: mpsc::UnboundedSender<Msg>) {
    tokio::spawn(async move {
        let mut rx = match conn.watch(session, after).await {
            Ok(rx) => rx,
            Err(e) => {
                let _ = tx.send(Msg::WatchEnded(e));
                return;
            }
        };
        // Read the watch until it ends. The connection reader forwards every
        // message, a stop notice included, before it closes the channel, so
        // nothing queued is lost to a closing connection.
        let reason = loop {
            match rx.recv().await {
                Some(Response::Event { event }) => {
                    if tx.send(Msg::Event(event)).is_err() {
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
        let _ = tx.send(Msg::WatchEnded(reason));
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
    text: String,
}

struct Client {
    paths: Paths,
    tx: mpsc::UnboundedSender<Msg>,
    conn: Option<Arc<Conn>>,
    unacked: Option<Unacked>,
    reconnect_delay: Duration,
    stop_requested: bool,
    /// Cancel and retry requests sent and not answered yet.
    in_flight: Vec<(u64, &'static str)>,
    next_req: u64,
    /// Set by Ctrl+Q: no more input is acted on, only outcomes.
    quitting: bool,
    warnings: Vec<String>,
}

impl Client {
    fn reconnect(&mut self, app: &App) {
        spawn_connect(
            self.paths.clone(),
            app.session.clone(),
            self.tx.clone(),
            self.reconnect_delay,
            !self.stop_requested,
        );
        self.reconnect_delay = (self.reconnect_delay * 2).min(Duration::from_secs(5));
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
            self.unacked = Some(Unacked { command_id, text });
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

    fn track(&mut self, what: &'static str, req: Request) {
        let Some(c) = self.conn.clone() else {
            return;
        };
        let id = self.next_req;
        self.next_req += 1;
        self.in_flight.push((id, what));
        let tx = self.tx.clone();
        tokio::spawn(async move {
            let result = c.request(req).await;
            let _ = tx.send(Msg::Reply { id, result });
        });
    }

    fn busy_with_commands(&self, app: &App) -> bool {
        self.unacked.is_some() || app.queued.is_some() || !self.in_flight.is_empty()
    }

    /// The daemon refused or never received a prompt: give it back without
    /// overwriting what the user typed since.
    fn give_back(app: &mut App, text: String, message: String, kind: NoticeKind) {
        app.give_back(text);
        app.notify(message, kind);
    }
}

async fn run_loop(
    paths: Paths,
    term: &mut Terminal<CrosstermBackend<std::io::Stdout>>,
    app: &mut App,
) -> Result<Exit, String> {
    let (tx, mut rx) = mpsc::unbounded_channel::<Msg>();
    spawn_input(tx.clone());
    spawn_connect(paths.clone(), None, tx.clone(), Duration::ZERO, true);

    let mut cl = Client {
        paths,
        tx: tx.clone(),
        conn: None,
        unacked: None,
        reconnect_delay: Duration::from_millis(100),
        stop_requested: false,
        in_flight: Vec::new(),
        next_req: 1,
        quitting: false,
        warnings: Vec::new(),
    };
    let mut quit_deadline: Option<tokio::time::Instant> = None;

    let mut batch: Vec<Msg> = Vec::new();
    loop {
        let first = match quit_deadline {
            Some(deadline) => match tokio::time::timeout_at(deadline, rx.recv()).await {
                Ok(m) => m,
                Err(_) => break,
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
        if cl.quitting {
            // Do not leave while a command is between composer and daemon,
            // unless nothing can be sent any more.
            let can_send = cl.conn.is_some();
            if !cl.busy_with_commands(app) || !can_send {
                break;
            }
            if quit_deadline.is_none() {
                app.notify("Finishing before detaching...", NoticeKind::Sticky);
                quit_deadline = Some(tokio::time::Instant::now() + QUIT_ACK_WAIT);
            }
        }
        term.draw(|f| app.draw(f)).map_err(|e| e.to_string())?;
    }
    let mut exit = Exit {
        warnings: std::mem::take(&mut cl.warnings),
        ..Exit::default()
    };
    if cl.unacked.is_some() {
        exit.warnings.push(
            "Your last prompt may not have reached the daemon; run `smiddy` to check.".into(),
        );
    }
    for (_, what) in &cl.in_flight {
        exit.warnings.push(format!(
            "The {what} you asked for may not have reached the daemon; run `smiddy` to check."
        ));
    }
    // Keep unsent text across detach. Each exit adds a file of its own, so
    // clients never overwrite or remove each other's drafts; a draft typed
    // before any session was known goes to the pending slot.
    let mut draft = app.composer.text.clone();
    if let Some(q) = app.queued.take() {
        draft = if draft.is_empty() {
            q
        } else {
            format!("{q}\n{draft}")
        };
    }
    match save_draft(&cl.paths, app.session.as_deref(), &draft) {
        Ok(()) => exit.draft_saved = !draft.is_empty(),
        Err(e) => exit
            .warnings
            .push(format!("Your draft could not be saved: {e}")),
    }
    Ok(exit)
}

fn handle(msg: Msg, app: &mut App, cl: &mut Client) {
    match msg {
        // Once detaching, keys and pastes are no longer acted on.
        Msg::Key(_) | Msg::Paste(_) if cl.quitting => {}
        Msg::Key(k) => match app.key(k) {
            Action::Quit => cl.quitting = true,
            Action::Submit(text) => {
                if text.len() > MAX_PROMPT_BYTES {
                    Client::give_back(
                        app,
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
                if let Some(s) = app.session.clone() {
                    cl.track("cancel", Request::Cancel { session: s });
                }
            }
            Action::Retry(turn) => {
                if let Some(s) = app.session.clone() {
                    cl.track(
                        "retry",
                        Request::Retry {
                            command_id: new_id("c"),
                            session: s,
                            turn,
                        },
                    );
                }
            }
            Action::None => {}
        },
        Msg::Paste(s) => app.paste(&s),
        Msg::Resize => {}
        Msg::InputClosed => cl.quitting = true,
        Msg::Connected(c, session) => {
            cl.reconnect_delay = Duration::from_millis(100);
            if !matches!(app.link, Link::Stopping { .. }) {
                app.link = Link::Connected {
                    build: c.daemon_build.clone(),
                    pid: c.daemon_pid,
                };
            }
            if app.session.as_deref() != Some(session.as_str()) {
                let saved = take_drafts(&cl.paths, &session);
                if !saved.is_empty() {
                    app.restore_drafts(saved);
                }
            }
            app.session = Some(session.clone());
            spawn_watch(c.clone(), session, app.cursor_seq, cl.tx.clone());
            // Resolve an uncertain submit by asking, never by resending.
            if let Some(u) = &cl.unacked {
                query(c.clone(), u.command_id.clone(), cl.tx.clone());
            }
            cl.conn = Some(c);
            cl.pump(app);
        }
        Msg::ConnectFailed {
            error,
            retry,
            stopping,
        } => {
            if cl.stop_requested && !stopping {
                app.link = Link::Stopped;
            } else if stopping {
                // A draining daemon with nothing for this client: wait for it
                // to finish without starting another one.
                cl.stop_requested = true;
                app.link = Link::Stopping { running: 0 };
                cl.reconnect(app);
            } else if retry {
                app.link = Link::Reconnecting(error);
                cl.reconnect(app);
            } else {
                app.link = Link::Failed(error);
            }
        }
        Msg::Event(e) => app.apply(&e),
        Msg::Stopping(n) => {
            cl.stop_requested = true;
            app.link = Link::Stopping { running: n };
        }
        Msg::WatchEnded(reason) => {
            cl.conn = None;
            if cl.stop_requested {
                // The daemon finished draining; do not start a new one.
                app.link = Link::Stopped;
            } else {
                app.link = Link::Reconnecting(reason);
                cl.reconnect(app);
            }
        }
        Msg::Submitted { command_id, result } => {
            let Some(u) = cl.unacked.clone() else { return };
            if u.command_id != command_id {
                return;
            }
            match result {
                Ok(Response::Admitted { .. }) => {
                    cl.unacked = None;
                    app.clear_sticky();
                }
                // Refused for a reason that describes the current state
                // (busy, too large, invalid inputs): give it back.
                Ok(Response::Error { code, message }) if code != "storage" => {
                    cl.unacked = None;
                    Client::give_back(app, u.text, message, NoticeKind::Transient);
                }
                // Never left this process: give it back as well.
                Err(RequestError::NotSent(message)) => {
                    cl.unacked = None;
                    Client::give_back(app, u.text, message, NoticeKind::Sticky);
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
                Ok(Response::Admitted { .. }) => {
                    cl.unacked = None;
                    app.clear_sticky();
                }
                Ok(Response::Unknown { .. }) => {
                    cl.unacked = None;
                    Client::give_back(
                        app,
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
        Msg::Reply { id, result } => {
            cl.in_flight.retain(|(i, _)| *i != id);
            match result {
                Ok(Response::Error { message, .. }) => app.notify(message, NoticeKind::Transient),
                Err(e) => app.notify(e, NoticeKind::Transient),
                Ok(_) => {}
            }
        }
    }
}
