//! The terminal client. It draws an editable composer before doing anything
//! else, then connects to (or starts) the daemon in the background.

pub mod app;
pub mod conn;
pub mod inspector;

use std::sync::Arc;
use std::time::Duration;

use crossterm::event::{Event as TermEvent, KeyEvent};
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
use app::{Action, App, Link};
use conn::Conn;

enum Msg {
    Key(KeyEvent),
    Resize,
    InputClosed,
    Connected(Arc<Conn>, String),
    ConnectFailed(String, bool),
    Event(crate::store::Event),
    WatchEnded,
    Submitted {
        command_id: String,
        text: String,
        result: Result<Response, String>,
    },
    Queried {
        text: String,
        result: Result<Response, String>,
    },
    Reply(Result<Response, String>),
    Snapshot(Arc<Conn>, Result<Response, String>),
    Trace {
        turn: i64,
        result: Result<Response, String>,
    },
}

/// Restores the terminal even when the client panics or errors out.
struct TermGuard;

impl Drop for TermGuard {
    fn drop(&mut self) {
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
    if let Err(e) = &result {
        eprintln!("smiddy: {e}");
    }
    if app.running() {
        println!("Detached. The reply keeps running; run `smiddy` to return to it.");
    }
    result
}

fn spawn_input(tx: mpsc::UnboundedSender<Msg>) {
    std::thread::spawn(move || loop {
        match crossterm::event::read() {
            Ok(TermEvent::Key(k)) => {
                if tx.send(Msg::Key(k)).is_err() {
                    return;
                }
            }
            Ok(TermEvent::Resize(..)) => {
                let _ = tx.send(Msg::Resize);
            }
            Ok(_) => {}
            Err(_) => {
                let _ = tx.send(Msg::InputClosed);
                return;
            }
        }
    });
}

fn spawn_connect(
    paths: Paths,
    session: Option<String>,
    tx: mpsc::UnboundedSender<Msg>,
    delay: Duration,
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
        let conn = match conn::connect_or_start(&paths).await {
            Ok(c) => Arc::new(c),
            Err(e) => {
                let _ = tx.send(Msg::ConnectFailed(e, false));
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
            Err(_) => {
                let _ = tx.send(Msg::WatchEnded);
                return;
            }
        };
        loop {
            tokio::select! {
                m = rx.recv() => match m {
                    Some(Response::Event { event }) => {
                        if tx.send(Msg::Event(event)).is_err() {
                            return;
                        }
                    }
                    Some(_) => {}
                    None => break,
                },
                _ = conn.closed() => break,
            }
        }
        let _ = tx.send(Msg::WatchEnded);
    });
}

fn spawn_trace(
    conn: Arc<Conn>,
    session: String,
    turn: i64,
    after: i64,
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
        let _ = tx.send(Msg::Trace { turn, result });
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
    text: String,
    tx: mpsc::UnboundedSender<Msg>,
) -> String {
    let command_id = new_id("c");
    let cmd = command_id.clone();
    tokio::spawn(async move {
        let result = conn
            .request(Request::Submit {
                command_id: cmd.clone(),
                session,
                text: text.clone(),
            })
            .await;
        let _ = tx.send(Msg::Submitted {
            command_id: cmd,
            text,
            result,
        });
    });
    command_id
}

async fn run_loop(
    paths: Paths,
    term: &mut Terminal<CrosstermBackend<std::io::Stdout>>,
    app: &mut App,
) -> Result<(), String> {
    let (tx, mut rx) = mpsc::unbounded_channel::<Msg>();
    spawn_input(tx.clone());
    spawn_connect(paths.clone(), None, tx.clone(), Duration::ZERO);

    let mut conn: Option<Arc<Conn>> = None;
    // A submit whose acknowledgment has not arrived: (command id, text).
    let mut unacked: Option<(String, String)> = None;
    let mut reconnect_delay = Duration::from_millis(100);

    let mut batch: Vec<Msg> = Vec::new();
    while let Some(first) = rx.recv().await {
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
            match msg {
                Msg::Key(k) => match app.key(k) {
                    Action::Quit => quit = true,
                    Action::Submit(text) => match (&conn, &app.session) {
                        (Some(c), Some(s)) if unacked.is_none() => {
                            app.notice = None;
                            let id = submit(c.clone(), s.clone(), text.clone(), tx.clone());
                            unacked = Some((id, text));
                        }
                        _ => {
                            app.queued = Some(text);
                            app.notice = None;
                        }
                    },
                    Action::Cancel => {
                        if let (Some(c), Some(s)) = (&conn, &app.session) {
                            spawn_request(
                                c.clone(),
                                Request::Cancel { session: s.clone() },
                                tx.clone(),
                            );
                        }
                    }
                    Action::Retry(turn) => {
                        if let (Some(c), Some(s)) = (&conn, &app.session) {
                            spawn_request(
                                c.clone(),
                                Request::Retry {
                                    command_id: new_id("c"),
                                    session: s.clone(),
                                    turn,
                                },
                                tx.clone(),
                            );
                        }
                    }
                    Action::Fetch { turn, after } => {
                        if let (Some(c), Some(s)) = (&conn, &app.session) {
                            spawn_trace(c.clone(), s.clone(), turn, after, tx.clone());
                        }
                    }
                    Action::None => {}
                },
                Msg::Resize => {}
                Msg::InputClosed => quit = true,
                Msg::Connected(c, session) => {
                    reconnect_delay = Duration::from_millis(100);
                    app.link = Link::Connected {
                        build: c.daemon_build.clone(),
                    };
                    app.session = Some(session.clone());
                    if app.cursor_seq == 0 {
                        // First attach: summaries at a consistent H, then
                        // only events after H, instead of replaying history.
                        let (c2, tx2, s2) = (c.clone(), tx.clone(), session.clone());
                        tokio::spawn(async move {
                            let r = c2.request(Request::Snapshot { session: s2 }).await;
                            let _ = tx2.send(Msg::Snapshot(c2, r));
                        });
                    } else {
                        spawn_watch(c.clone(), session.clone(), app.cursor_seq, tx.clone());
                    }
                    if let Action::Fetch { turn, after } = app.trace_retry(None) {
                        spawn_trace(c.clone(), session.clone(), turn, after, tx.clone());
                    }
                    // Resolve an uncertain submit by asking, never by resending.
                    if let Some((id, text)) = unacked.clone() {
                        let c2 = c.clone();
                        let tx2 = tx.clone();
                        tokio::spawn(async move {
                            let result = c2.request(Request::Query { command_id: id }).await;
                            let _ = tx2.send(Msg::Queried { text, result });
                        });
                    } else if let Some(text) = app.queued.take() {
                        let id = submit(c.clone(), session, text.clone(), tx.clone());
                        unacked = Some((id, text));
                    }
                    conn = Some(c);
                }
                Msg::ConnectFailed(e, retry) => {
                    if retry {
                        app.link = Link::Reconnecting(e);
                        spawn_connect(
                            paths.clone(),
                            app.session.clone(),
                            tx.clone(),
                            reconnect_delay,
                        );
                        reconnect_delay = (reconnect_delay * 2).min(Duration::from_secs(5));
                    } else {
                        app.link = Link::Failed(e);
                    }
                }
                Msg::Event(e) => app.apply(&e),
                Msg::WatchEnded => {
                    conn = None;
                    app.link = Link::Reconnecting("the daemon connection closed".into());
                    spawn_connect(
                        paths.clone(),
                        app.session.clone(),
                        tx.clone(),
                        reconnect_delay,
                    );
                    reconnect_delay = (reconnect_delay * 2).min(Duration::from_secs(5));
                }
                Msg::Submitted {
                    command_id,
                    text,
                    result,
                } => {
                    if unacked.as_ref().map(|(id, _)| id) == Some(&command_id) {
                        match result {
                            Ok(Response::Admitted { .. }) => unacked = None,
                            Ok(Response::Error { message, .. }) => {
                                unacked = None;
                                restore_draft(app, text, message);
                            }
                            // Connection lost: keep it unacked; resolved after reconnect.
                            _ => {}
                        }
                    }
                }
                Msg::Queried { text, result } => {
                    match result {
                        Ok(Response::Admitted { .. }) => {}
                        Ok(Response::Unknown { .. }) => restore_draft(
                            app,
                            text,
                            "the daemon never received your prompt; press Enter to send it again"
                                .into(),
                        ),
                        Ok(Response::Error { message, .. }) => restore_draft(app, text, message),
                        _ => {}
                    }
                    unacked = None;
                }
                Msg::Snapshot(c, r) => match (r, &app.session) {
                    (
                        Ok(Response::Snapshot {
                            high_water,
                            turns,
                            session,
                        }),
                        Some(s),
                    ) if &session == s => {
                        app.apply_snapshot(high_water, turns);
                        spawn_watch(c, session, app.cursor_seq, tx.clone());
                    }
                    (Ok(Response::Error { message, .. }), _) => {
                        app.notice = Some(message);
                        spawn_watch(
                            c,
                            app.session.clone().unwrap_or_default(),
                            app.cursor_seq,
                            tx.clone(),
                        );
                    }
                    // Connection lost; the watch end triggers a reconnect.
                    _ => spawn_watch(
                        c,
                        app.session.clone().unwrap_or_default(),
                        app.cursor_seq,
                        tx.clone(),
                    ),
                },
                Msg::Trace { turn, result } => match result {
                    Ok(Response::Events { events, .. }) => {
                        let full = events.len() as u32 >= inspector::TRACE_PAGE;
                        if let Action::Fetch { turn, after } = app.trace_page(turn, events, full) {
                            if let (Some(c), Some(s)) = (&conn, &app.session) {
                                spawn_trace(c.clone(), s.clone(), turn, after, tx.clone());
                            }
                        }
                    }
                    Ok(Response::Error { message, .. }) => {
                        app.notice = Some(message);
                        app.trace_retry(Some(turn));
                    }
                    // Lost with the connection; asked again after reconnect.
                    _ => {
                        app.trace_retry(Some(turn));
                    }
                },
                Msg::Reply(r) => {
                    if let Ok(Response::Error { message, .. }) = r {
                        app.notice = Some(message);
                    }
                }
            }
            if quit {
                break;
            }
        }
        if quit {
            return Ok(());
        }
        term.draw(|f| app.draw(f)).map_err(|e| e.to_string())?;
    }
    Ok(())
}

fn restore_draft(app: &mut App, text: String, message: String) {
    if app.composer.text.is_empty() {
        app.composer.text = text;
        app.composer.cursor = app.composer.text.len();
    }
    app.notice = Some(message);
}
