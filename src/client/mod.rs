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
use crate::paths::{save_draft, take_draft, Paths};
use crate::protocol::{Request, Response};
use app::{Action, App, Link, NoticeKind};
use conn::Conn;

/// How long Ctrl+Q waits for an in-flight submit to be acknowledged.
const QUIT_ACK_WAIT: Duration = Duration::from_secs(3);

enum Msg {
    Key(KeyEvent),
    Paste(String),
    Resize,
    InputClosed,
    Connected(Arc<Conn>, String),
    ConnectFailed(String, bool),
    Event(crate::store::Event),
    Stopping(usize),
    WatchEnded(String),
    Submitted {
        command_id: String,
        result: Result<Response, String>,
    },
    Queried {
        command_id: String,
        result: Result<Response, String>,
    },
    Reply(Result<Response, String>),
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
            if app.running() {
                println!("Detached. The reply keeps running; run `smiddy` to return to it.");
            }
            if exit.draft_saved {
                println!("Your unsent draft is saved and returns when you run `smiddy` again.");
            }
            if let Some(w) = &exit.warning {
                println!("{w}");
            }
        }
    }
    result.map(|_| ())
}

#[derive(Default)]
struct Exit {
    draft_saved: bool,
    warning: Option<String>,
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
            Err(e) => {
                let _ = tx.send(Msg::ConnectFailed(e, !may_start));
                return;
            }
        };
        match conn.request(Request::Open { session }).await {
            Ok(Response::Session { session, .. }) => {
                let _ = tx.send(Msg::Connected(conn, session));
            }
            Ok(Response::Error { message, .. }) => {
                let _ = tx.send(Msg::ConnectFailed(message, true));
            }
            Ok(other) => {
                let _ = tx.send(Msg::ConnectFailed(
                    format!("unexpected reply {other:?}"),
                    true,
                ));
            }
            Err(e) => {
                let _ = tx.send(Msg::ConnectFailed(e, true));
            }
        }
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
        let reason = loop {
            tokio::select! {
                m = rx.recv() => match m {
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
                },
                _ = conn.closed() => break "the daemon connection closed".to_string(),
            }
        };
        let _ = tx.send(Msg::WatchEnded(reason));
    });
}

fn spawn_request(conn: Arc<Conn>, req: Request, tx: mpsc::UnboundedSender<Msg>) {
    tokio::spawn(async move {
        let _ = tx.send(Msg::Reply(conn.request(req).await));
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
            .request(Request::Submit {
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
            .request(Request::Query {
                command_id: command_id.clone(),
            })
            .await;
        let _ = tx.send(Msg::Queried { command_id, result });
    });
}

/// A submit whose outcome is not known yet. It stays until the daemon
/// answers conclusively, across reconnects; it is never resent blindly.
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

    /// The daemon refused or never received a prompt: give it back without
    /// overwriting what the user typed since.
    fn give_back(app: &mut App, text: String, message: String, kind: NoticeKind) {
        if app.composer.text.is_empty() {
            app.composer.set(text);
        } else {
            let mut joined = text;
            joined.push('\n');
            joined.push_str(&app.composer.text);
            app.composer.set(joined);
        }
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
    };
    let mut quit_after_ack: Option<tokio::time::Instant> = None;
    let mut exit = Exit::default();

    let mut batch: Vec<Msg> = Vec::new();
    loop {
        let first = match quit_after_ack {
            Some(deadline) => match tokio::time::timeout_at(deadline, rx.recv()).await {
                Ok(m) => m,
                Err(_) => {
                    exit.warning = Some(
                        "Your last prompt may not have reached the daemon; run `smiddy` to check."
                            .into(),
                    );
                    break;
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
        let mut quit = false;
        for msg in batch.drain(..) {
            handle(msg, app, &mut cl, &mut quit);
        }
        if quit || quit_after_ack.is_some() {
            // Do not leave while a prompt is between composer and daemon.
            if cl.unacked.is_none() && app.queued.is_none() {
                break;
            }
            if quit_after_ack.is_none() {
                app.notify(
                    "Sending your prompt before detaching...",
                    NoticeKind::Sticky,
                );
                quit_after_ack = Some(tokio::time::Instant::now() + QUIT_ACK_WAIT);
            }
        }
        term.draw(|f| app.draw(f)).map_err(|e| e.to_string())?;
    }
    // Keep an unsent draft across detach, next to the session it belongs to.
    if let Some(s) = &app.session {
        let mut draft = app.composer.text.clone();
        if let Some(q) = app.queued.take() {
            draft = if draft.is_empty() {
                q
            } else {
                format!("{q}\n{draft}")
            };
        }
        match save_draft(&cl.paths, s, &draft) {
            Ok(()) => exit.draft_saved = !draft.is_empty(),
            Err(e) => exit.warning = Some(format!("Your draft could not be saved: {e}")),
        }
    }
    Ok(exit)
}

fn handle(msg: Msg, app: &mut App, cl: &mut Client, quit: &mut bool) {
    match msg {
        Msg::Key(k) => match app.key(k) {
            Action::Quit => *quit = true,
            Action::Submit(text) => {
                app.queued = Some(text);
                cl.pump(app);
            }
            Action::Cancel => {
                if let (Some(c), Some(s)) = (&cl.conn, &app.session) {
                    spawn_request(
                        c.clone(),
                        Request::Cancel { session: s.clone() },
                        cl.tx.clone(),
                    );
                }
            }
            Action::Retry(turn) => {
                if let (Some(c), Some(s)) = (&cl.conn, &app.session) {
                    spawn_request(
                        c.clone(),
                        Request::Retry {
                            command_id: new_id("c"),
                            session: s.clone(),
                            turn,
                        },
                        cl.tx.clone(),
                    );
                }
            }
            Action::None => {}
        },
        Msg::Paste(s) => app.paste(&s),
        Msg::Resize => {}
        Msg::InputClosed => *quit = true,
        Msg::Connected(c, session) => {
            cl.reconnect_delay = Duration::from_millis(100);
            if !matches!(app.link, Link::Stopping { .. }) {
                app.link = Link::Connected {
                    build: c.daemon_build.clone(),
                    pid: c.daemon_pid,
                };
            }
            if app.session.as_deref() != Some(session.as_str()) {
                if let Some(saved) = take_draft(&cl.paths, &session) {
                    let typed = std::mem::take(&mut app.composer.text);
                    let joined = if typed.is_empty() {
                        saved
                    } else {
                        format!("{saved}{typed}")
                    };
                    app.composer.set(joined);
                    app.notify("Restored your unsent draft.", NoticeKind::Transient);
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
        Msg::ConnectFailed(e, retry) => {
            if cl.stop_requested {
                app.link = Link::Stopped;
            } else if retry {
                app.link = Link::Reconnecting(e);
                cl.reconnect(app);
            } else {
                app.link = Link::Failed(e);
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
                Ok(Response::Admitted { .. }) => cl.unacked = None,
                Ok(Response::Error { code, message }) if code != "storage" => {
                    cl.unacked = None;
                    // A refusal such as "busy" describes the current state;
                    // it clears when that state ends or on the next key.
                    Client::give_back(app, u.text, message, NoticeKind::Transient);
                }
                // Lost connection or storage trouble: the outcome is unknown.
                // Keep it and ask after reconnecting.
                Ok(Response::Error { message, .. }) => {
                    app.notify(message, NoticeKind::Transient);
                }
                _ => {}
            }
            cl.pump(app);
        }
        Msg::Queried { command_id, result } => {
            let Some(u) = cl.unacked.clone() else { return };
            if u.command_id != command_id {
                return;
            }
            match result {
                Ok(Response::Admitted { .. }) => cl.unacked = None,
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
                // Not conclusive; ask again after the next reconnect.
                _ => {}
            }
            cl.pump(app);
        }
        Msg::Reply(r) => match r {
            Ok(Response::Error { message, .. }) => app.notify(message, NoticeKind::Transient),
            Ok(Response::Admitted { .. }) | Ok(Response::Ok) => {}
            _ => {}
        },
    }
}
