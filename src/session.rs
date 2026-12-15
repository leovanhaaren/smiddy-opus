//! The session loop: admission, attempts, streaming into the log, terminal
//! transitions and restart recovery. All state changes go through the store's
//! writer thread; views only ever see committed events.

use rusqlite::{params, OptionalExtension, Transaction};
use serde_json::{json, Value};
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::sync::watch;

use crate::config::{load_inputs, resolve_credential, Config, Inputs};
use crate::daemon::{Daemon, Route};
use crate::ids::{new_id, now_ms, sha256_hex};
use crate::protocol::Response;
use crate::providers::chat::{ChatDecoder, DecodeError, Delta, Settled};
use crate::providers::{request_body, request_digest, send, Message};
use crate::store::{append, Event, NewEvent};

/// Group window for `stream.frame` rows after the first visible delta.
pub const FRAME_WINDOW: Duration = Duration::from_millis(16);
pub const FRAME_BYTES: usize = 64 * 1024;

pub const ACTIVE: &str = "'admitted','running'";

fn admission_digest(kind: &str, session: &str, payload: &str) -> String {
    sha256_hex(format!("{kind}\0{session}\0{payload}").as_bytes())
}

fn store_revision(
    tx: &Transaction,
    kind: &str,
    rev: &crate::config::Revision,
) -> rusqlite::Result<()> {
    tx.execute(
        "INSERT OR IGNORE INTO revisions(id, kind, content, first_seen_ms) VALUES (?1, ?2, ?3, ?4)",
        params![rev.id, kind, rev.content, now_ms()],
    )?;
    Ok(())
}

fn existing_admission(
    tx: &Transaction,
    command_id: &str,
    digest: &str,
) -> Result<Option<Response>, String> {
    let found: Option<(String, String, i64, i64, i64)> = tx
        .query_row(
            "SELECT digest, session, turn, attempt, seq FROM admissions WHERE command_id = ?1",
            [command_id],
            |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?, r.get(4)?)),
        )
        .optional()
        .map_err(|e| e.to_string())?;
    Ok(found.map(|(d, session, turn, attempt, seq)| {
        if d == digest {
            Response::Admitted {
                command_id: command_id.to_string(),
                session,
                turn,
                attempt,
                seq,
                duplicate: true,
            }
        } else {
            Response::error(
                "conflict",
                "this command ID was already admitted with different input",
            )
        }
    }))
}

fn busy(tx: &Transaction, session: &str) -> rusqlite::Result<bool> {
    tx.query_row(
        &format!("SELECT EXISTS(SELECT 1 FROM turns WHERE session = ?1 AND status IN ({ACTIVE}))"),
        [session],
        |r| r.get(0),
    )
}

fn session_exists(tx: &Transaction, session: &str) -> rusqlite::Result<bool> {
    tx.query_row(
        "SELECT EXISTS(SELECT 1 FROM sessions WHERE id = ?1)",
        [session],
        |r| r.get(0),
    )
}

fn busy_error() -> Response {
    Response::error(
        "busy",
        "a reply is still running in this session; wait for it or cancel it first",
    )
}

/// Admit a prompt. Commits before the acknowledgment is sent.
pub async fn submit(
    d: &Arc<Daemon>,
    command_id: String,
    session: String,
    text: String,
) -> Response {
    if command_id.is_empty() || command_id.len() > 128 {
        return Response::error("invalid", "command ID must be 1-128 bytes");
    }
    let digest = admission_digest("submit", &session, &text);
    // A duplicate must be answered even when inputs no longer load.
    let inputs = load_inputs(&d.paths);
    let started = {
        let (cmd, sess) = (command_id.clone(), session.clone());
        d.store
            .write(move |tx| {
                if let Some(r) = existing_admission(tx, &cmd, &digest)? {
                    return Ok(((r, false), vec![]));
                }
                let inputs: Inputs = match inputs {
                    Ok(i) => i,
                    Err(e) => return Ok(((Response::error("inputs", e), false), vec![])),
                };
                if !session_exists(tx, &sess).map_err(|e| e.to_string())? {
                    return Ok(((Response::error("not_found", "no such session"), false), vec![]));
                }
                if busy(tx, &sess).map_err(|e| e.to_string())? {
                    return Ok(((busy_error(), false), vec![]));
                }
                store_revision(tx, "system", &inputs.system).map_err(|e| e.to_string())?;
                store_revision(tx, "config", &inputs.config).map_err(|e| e.to_string())?;
                let turn: i64 = tx
                    .query_row(
                        "SELECT COALESCE(MAX(turn), 0) + 1 FROM turns WHERE session = ?1",
                        [&sess],
                        |r| r.get(0),
                    )
                    .map_err(|e| e.to_string())?;
                let ev = append(
                    tx,
                    NewEvent {
                        kind: "turn.admitted",
                        session: sess.clone(),
                        turn: Some(turn),
                        attempt: Some(1),
                        data: json!({
                            "command_id": cmd,
                            "digest": digest,
                            "text": text,
                            "system_rev": inputs.system.id,
                            "config_rev": inputs.config.id,
                        }),
                        ..Default::default()
                    },
                )
                .map_err(|e| e.to_string())?;
                tx.execute(
                    "INSERT INTO turns(session, turn, command_id, text, system_rev, config_rev, status, attempts)
                     VALUES (?1, ?2, ?3, ?4, ?5, ?6, 'admitted', 1)",
                    params![sess, turn, cmd, text, inputs.system.id, inputs.config.id],
                )
                .map_err(|e| e.to_string())?;
                tx.execute(
                    "INSERT INTO admissions(command_id, digest, session, turn, attempt, seq) VALUES (?1, ?2, ?3, ?4, 1, ?5)",
                    params![cmd, digest, sess, turn, ev.seq],
                )
                .map_err(|e| e.to_string())?;
                let r = Response::Admitted {
                    command_id: cmd,
                    session: sess,
                    turn,
                    attempt: 1,
                    seq: ev.seq,
                    duplicate: false,
                };
                Ok(((r, true), vec![ev]))
            })
            .await
    };
    finish_admission(d, started)
}

/// Explicit Retry of the latest interrupted, failed or cancelled turn:
/// exactly one new attempt per command ID, from the pinned inputs.
pub async fn retry(d: &Arc<Daemon>, command_id: String, session: String, turn: i64) -> Response {
    if command_id.is_empty() || command_id.len() > 128 {
        return Response::error("invalid", "command ID must be 1-128 bytes");
    }
    let digest = admission_digest("retry", &session, &turn.to_string());
    let started = {
        let (cmd, sess) = (command_id.clone(), session.clone());
        d.store
            .write(move |tx| {
                if let Some(r) = existing_admission(tx, &cmd, &digest)? {
                    return Ok(((r, false), vec![]));
                }
                let row: Option<(String, i64)> = tx
                    .query_row(
                        "SELECT status, attempts FROM turns WHERE session = ?1 AND turn = ?2",
                        params![sess, turn],
                        |r| Ok((r.get(0)?, r.get(1)?)),
                    )
                    .optional()
                    .map_err(|e| e.to_string())?;
                let Some((status, attempts)) = row else {
                    return Ok(((Response::error("not_found", "no such turn"), false), vec![]));
                };
                let latest: i64 = tx
                    .query_row(
                        "SELECT MAX(turn) FROM turns WHERE session = ?1",
                        [&sess],
                        |r| r.get(0),
                    )
                    .map_err(|e| e.to_string())?;
                if busy(tx, &sess).map_err(|e| e.to_string())? {
                    return Ok(((busy_error(), false), vec![]));
                }
                if latest != turn || !matches!(status.as_str(), "interrupted" | "failed" | "cancelled") {
                    return Ok((
                        (
                            Response::error(
                                "not_retryable",
                                "only the latest turn can be retried, after it was interrupted, failed or cancelled",
                            ),
                            false,
                        ),
                        vec![],
                    ));
                }
                let attempt = attempts + 1;
                let ev = append(
                    tx,
                    NewEvent {
                        kind: "attempt.retry_admitted",
                        session: sess.clone(),
                        turn: Some(turn),
                        attempt: Some(attempt),
                        data: json!({ "command_id": cmd, "digest": digest }),
                        ..Default::default()
                    },
                )
                .map_err(|e| e.to_string())?;
                tx.execute(
                    "UPDATE turns SET status = 'admitted', attempts = ?1 WHERE session = ?2 AND turn = ?3",
                    params![attempt, sess, turn],
                )
                .map_err(|e| e.to_string())?;
                tx.execute(
                    "INSERT INTO admissions(command_id, digest, session, turn, attempt, seq) VALUES (?1, ?2, ?3, ?4, ?5, ?6)",
                    params![cmd, digest, sess, turn, attempt, ev.seq],
                )
                .map_err(|e| e.to_string())?;
                let r = Response::Admitted {
                    command_id: cmd,
                    session: sess,
                    turn,
                    attempt,
                    seq: ev.seq,
                    duplicate: false,
                };
                Ok(((r, true), vec![ev]))
            })
            .await
    };
    finish_admission(d, started)
}

fn finish_admission(d: &Arc<Daemon>, started: Result<(Response, bool), String>) -> Response {
    match started {
        Ok((r, fresh)) => {
            if let (
                true,
                Response::Admitted {
                    session,
                    turn,
                    attempt,
                    ..
                },
            ) = (fresh, &r)
            {
                spawn_attempt(d.clone(), session.clone(), *turn, *attempt);
            }
            r
        }
        Err(e) => Response::error("storage", e),
    }
}

pub async fn query(d: &Arc<Daemon>, command_id: String) -> Response {
    let cmd = command_id.clone();
    let found = d
        .store
        .read(move |c| {
            c.query_row(
                "SELECT session, turn, attempt, seq FROM admissions WHERE command_id = ?1",
                [&cmd],
                |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?)),
            )
            .optional()
        })
        .await;
    match found {
        Ok(Some((session, turn, attempt, seq))) => Response::Admitted {
            command_id,
            session,
            turn,
            attempt,
            seq,
            duplicate: true,
        },
        Ok(None) => Response::Unknown { command_id },
        Err(e) => Response::error("storage", e),
    }
}

pub fn spawn_attempt(d: Arc<Daemon>, session: String, turn: i64, attempt: i64) {
    let (cancel_tx, cancel_rx) = watch::channel(false);
    d.running
        .lock()
        .unwrap()
        .insert(session.clone(), (turn, attempt, cancel_tx));
    tokio::spawn(async move {
        run_attempt(&d, &session, turn, attempt, cancel_rx).await;
        let mut running = d.running.lock().unwrap();
        if matches!(running.get(&session), Some((t, a, _)) if *t == turn && *a == attempt) {
            running.remove(&session);
        }
    });
}

pub fn cancel(d: &Arc<Daemon>, session: &str) -> Response {
    match d.running.lock().unwrap().get(session) {
        Some((_, _, tx)) => {
            let _ = tx.send(true);
            Response::Ok
        }
        None => Response::error("idle", "nothing is running in this session"),
    }
}

struct Start {
    config: Config,
    body: Value,
    started: Instant,
}

enum Outcome {
    Settled(Settled),
    Failed(String),
    Cancelled,
    /// A simulated provider's recording ended before the stream finished.
    Interrupted(String),
}

/// Where an attempt's stream bytes come from.
enum Body {
    Http(reqwest::Response),
    Sim(crate::replay::SimStream),
}

impl Body {
    async fn chunk(&mut self) -> Result<Option<Vec<u8>>, String> {
        match self {
            Body::Http(r) => r
                .chunk()
                .await
                .map(|c| c.map(|b| b.to_vec()))
                .map_err(|e| crate::providers::describe_transport(&e)),
            Body::Sim(s) => Ok(s.next().await),
        }
    }
}

pub async fn run_attempt(
    d: &Arc<Daemon>,
    session: &str,
    turn: i64,
    attempt: i64,
    mut cancel: watch::Receiver<bool>,
) {
    if *cancel.borrow() {
        terminal(d, session, turn, attempt, Outcome::Cancelled, None).await;
        return;
    }
    let start = match begin_attempt(d, session, turn, attempt).await {
        Ok(s) => s,
        Err(e) => {
            crate::ids::log_line(&format!("cannot start attempt: {e}"));
            return;
        }
    };
    let mut frames = FrameBuffer::new(d, session, turn, attempt, start.started);
    let outcome = stream(d, &start, &mut frames, &mut cancel).await;
    if let Err(e) = frames.flush().await {
        crate::ids::log_line(&format!("cannot record stream frame: {e}"));
    }
    terminal(d, session, turn, attempt, outcome, Some(start.started)).await;
}

/// Commit the attempt and its full request inputs before any HTTP.
async fn begin_attempt(
    d: &Arc<Daemon>,
    session: &str,
    turn: i64,
    attempt: i64,
) -> Result<Start, String> {
    let sess = session.to_string();
    let (config, body) = d
        .store
        .write(move |tx| {
            let (text, system_rev, config_rev): (String, String, String) = tx
                .query_row(
                    "SELECT text, system_rev, config_rev FROM turns WHERE session = ?1 AND turn = ?2 AND status = 'admitted' AND attempts = ?3",
                    params![sess, turn, attempt],
                    |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
                )
                .map_err(|e| format!("turn is not waiting to start: {e}"))?;
            let rev = |id: &str| -> Result<String, String> {
                tx.query_row("SELECT content FROM revisions WHERE id = ?1", [id], |r| r.get(0))
                    .map_err(|e| format!("missing pinned revision {id}: {e}"))
            };
            let system = rev(&system_rev)?;
            let config = Config::parse(&rev(&config_rev)?)?;
            let mut messages = vec![Message {
                role: "system",
                content: system,
            }];
            // History: earlier turns with a settled answer. Partial replies
            // of interrupted attempts stay out of the model's history.
            let mut stmt = tx
                .prepare(
                    "SELECT t.text, a.text FROM turns t
                     JOIN answers a ON a.session = t.session AND a.turn = t.turn AND a.attempt = t.attempts
                     WHERE t.session = ?1 AND t.turn < ?2 AND t.status = 'done' ORDER BY t.turn",
                )
                .map_err(|e| e.to_string())?;
            let rows = stmt
                .query_map(params![sess, turn], |r| Ok((r.get::<_, String>(0)?, r.get::<_, String>(1)?)))
                .map_err(|e| e.to_string())?;
            for row in rows {
                let (u, a) = row.map_err(|e| e.to_string())?;
                messages.push(Message { role: "user", content: u });
                messages.push(Message { role: "assistant", content: a });
            }
            messages.push(Message {
                role: "user",
                content: text,
            });
            let profile = config.active()?.clone();
            let body = request_body(&profile, &messages);
            let ev = append(
                tx,
                NewEvent {
                    kind: "attempt.started",
                    session: sess.clone(),
                    turn: Some(turn),
                    step: Some(1),
                    attempt: Some(attempt),
                    offset_ms: Some(0),
                    data: json!({
                        "provider": config.provider,
                        "model": profile.model,
                        "dialect": "chat_completions",
                        "adapter": format!("smiddy/{}", env!("CARGO_PKG_VERSION")),
                        "system_rev": system_rev,
                        "config_rev": config_rev,
                        "messages": messages.len(),
                        "request_digest": request_digest(&body),
                    }),
                },
            )
            .map_err(|e| e.to_string())?;
            tx.execute(
                "UPDATE turns SET status = 'running' WHERE session = ?1 AND turn = ?2",
                params![sess, turn],
            )
            .map_err(|e| e.to_string())?;
            Ok(((config, body), vec![ev]))
        })
        .await?;
    Ok(Start {
        config,
        body,
        started: Instant::now(),
    })
}

async fn stream(
    d: &Arc<Daemon>,
    start: &Start,
    frames: &mut FrameBuffer<'_>,
    cancel: &mut watch::Receiver<bool>,
) -> Outcome {
    let profile = match start.config.active() {
        Ok(p) => p.clone(),
        Err(e) => return Outcome::Failed(e),
    };
    let mut resp = match &d.route {
        Route::Simulated(sim) => match sim.take(&start.body) {
            Ok(s) => Body::Sim(s),
            Err(e) => return Outcome::Failed(e),
        },
        Route::Http => {
            let key = match resolve_credential(&d.paths, &profile.credential) {
                Ok(k) => k,
                Err(e) => return Outcome::Failed(e),
            };
            let resp = tokio::select! {
                r = send(&d.http, &profile, &key, &start.body) => r,
                _ = cancelled(cancel) => return Outcome::Cancelled,
            };
            drop(key);
            match resp {
                Ok(r) => Body::Http(r),
                Err(e) => return Outcome::Failed(e.to_string()),
            }
        }
    };
    let simulated = matches!(resp, Body::Sim(_));
    let mut decoder = ChatDecoder::new();
    loop {
        let deadline = frames.deadline();
        let chunk = tokio::select! {
            c = resp.chunk() => c,
            _ = cancelled(cancel) => return Outcome::Cancelled,
            _ = sleep_until(deadline) => {
                if let Err(e) = frames.flush().await {
                    return Outcome::Failed(e);
                }
                continue;
            }
        };
        match chunk {
            Ok(Some(bytes)) => match decoder.push(&bytes) {
                Ok(deltas) => {
                    for delta in deltas {
                        if let Err(e) = frames.push(delta).await {
                            return Outcome::Failed(e);
                        }
                    }
                }
                Err(e) => return Outcome::Failed(e.to_string()),
            },
            Ok(None) => {
                return match decoder.finish() {
                    Ok(s) => Outcome::Settled(s),
                    // A recording that stops early is a daemon that stopped,
                    // not a provider that failed.
                    Err(DecodeError::Truncated) if simulated => {
                        Outcome::Interrupted("the recording ends before the stream finished".into())
                    }
                    Err(e) => Outcome::Failed(e.to_string()),
                };
            }
            Err(e) => return Outcome::Failed(e),
        }
    }
}

async fn cancelled(rx: &mut watch::Receiver<bool>) {
    loop {
        if *rx.borrow_and_update() {
            return;
        }
        if rx.changed().await.is_err() {
            std::future::pending::<()>().await;
        }
    }
}

async fn sleep_until(deadline: Option<tokio::time::Instant>) {
    match deadline {
        Some(t) => tokio::time::sleep_until(t).await,
        None => std::future::pending().await,
    }
}

/// Groups ordered chunks of one attempt into `stream.frame` events.
struct FrameBuffer<'a> {
    d: &'a Arc<Daemon>,
    session: String,
    turn: i64,
    attempt: i64,
    started: Instant,
    chunks: Vec<Value>,
    bytes: usize,
    opened: Option<tokio::time::Instant>,
    first_visible_flushed: bool,
    text_offset: usize,
    frame_text_start: usize,
}

impl<'a> FrameBuffer<'a> {
    fn new(d: &'a Arc<Daemon>, session: &str, turn: i64, attempt: i64, started: Instant) -> Self {
        FrameBuffer {
            d,
            session: session.to_string(),
            turn,
            attempt,
            started,
            chunks: Vec::new(),
            bytes: 0,
            opened: None,
            first_visible_flushed: false,
            text_offset: 0,
            frame_text_start: 0,
        }
    }

    fn deadline(&self) -> Option<tokio::time::Instant> {
        self.opened.map(|t| t + FRAME_WINDOW)
    }

    async fn push(&mut self, delta: Delta) -> Result<(), String> {
        let o = self.started.elapsed().as_millis() as i64;
        let (chunk, visible, barrier) = match delta {
            Delta::Text(t) => {
                self.text_offset += t.len();
                (json!({"o": o, "k": "text", "t": t}), true, false)
            }
            Delta::Reasoning(t) => (json!({"o": o, "k": "reasoning", "t": t}), true, false),
            Delta::ToolCall {
                index,
                id,
                name,
                arguments,
            } => (
                json!({"o": o, "k": "tool_call", "index": index, "id": id, "name": name, "t": arguments}),
                false,
                false,
            ),
            Delta::Finish(r) => (json!({"o": o, "k": "finish", "t": r}), false, true),
            Delta::Usage(u) => (json!({"o": o, "k": "usage", "usage": u}), false, false),
            Delta::Comment(c) => (json!({"o": o, "k": "comment", "t": c}), false, false),
            Delta::Done => (json!({"o": o, "k": "done"}), false, true),
        };
        self.bytes += chunk.to_string().len();
        self.chunks.push(chunk);
        if self.opened.is_none() {
            self.opened = Some(tokio::time::Instant::now());
        }
        let first_visible = visible && !self.first_visible_flushed;
        if first_visible || barrier || self.bytes >= FRAME_BYTES {
            if first_visible {
                self.first_visible_flushed = true;
            }
            self.flush().await?;
        }
        Ok(())
    }

    async fn flush(&mut self) -> Result<(), String> {
        if self.chunks.is_empty() {
            self.opened = None;
            return Ok(());
        }
        let chunks = std::mem::take(&mut self.chunks);
        let offset = chunks[0]["o"].as_i64();
        let data = json!({
            "chunks": chunks,
            "text_start": self.frame_text_start,
            "text_end": self.text_offset,
        });
        self.frame_text_start = self.text_offset;
        self.bytes = 0;
        self.opened = None;
        let (session, turn, attempt) = (self.session.clone(), self.turn, self.attempt);
        self.d
            .store
            .write(move |tx| {
                let ev = append(
                    tx,
                    NewEvent {
                        kind: "stream.frame",
                        session,
                        turn: Some(turn),
                        step: Some(1),
                        attempt: Some(attempt),
                        offset_ms: offset,
                        data,
                    },
                )
                .map_err(|e| e.to_string())?;
                Ok(((), vec![ev]))
            })
            .await
    }
}

/// Record the one terminal transition of an attempt.
async fn terminal(
    d: &Arc<Daemon>,
    session: &str,
    turn: i64,
    attempt: i64,
    outcome: Outcome,
    started: Option<Instant>,
) {
    let offset = started.map(|s| s.elapsed().as_millis() as i64);
    let sess = session.to_string();
    let result = d
        .store
        .write(move |tx| {
            let status: Option<String> = tx
                .query_row(
                    "SELECT status FROM turns WHERE session = ?1 AND turn = ?2 AND attempts = ?3",
                    params![sess, turn, attempt],
                    |r| r.get(0),
                )
                .optional()
                .map_err(|e| e.to_string())?;
            if !matches!(status.as_deref(), Some("admitted" | "running")) {
                return Err(format!("attempt {turn}.{attempt} already ended"));
            }
            let (kind, status, data) = match outcome {
                Outcome::Settled(s) => {
                    let ev_data = json!({
                        "finish": s.finish,
                        "usage": s.usage,
                        "text_len": s.text.len(),
                        "reasoning_len": s.reasoning.len(),
                        "tool_calls": s.tool_calls.len(),
                        "provider_id": s.provider_id,
                    });
                    (
                        "attempt.settled",
                        "done",
                        (ev_data, Some(s)),
                    )
                }
                Outcome::Failed(e) => ("attempt.failed", "failed", (json!({ "error": e }), None)),
                Outcome::Cancelled => ("attempt.cancelled", "cancelled", (json!({}), None)),
                Outcome::Interrupted(reason) => (
                    "attempt.interrupted",
                    "interrupted",
                    (json!({ "reason": reason, "retry": "explicit" }), None),
                ),
            };
            let (data, settled) = data;
            let ev = append(
                tx,
                NewEvent {
                    kind,
                    session: sess.clone(),
                    turn: Some(turn),
                    step: Some(1),
                    attempt: Some(attempt),
                    offset_ms: offset,
                    data,
                },
            )
            .map_err(|e| e.to_string())?;
            if let Some(s) = settled {
                tx.execute(
                    "INSERT INTO answers(session, turn, attempt, text, reasoning, finish, usage, seq)
                     VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8)",
                    params![
                        sess,
                        turn,
                        attempt,
                        s.text,
                        s.reasoning,
                        s.finish,
                        s.usage.map(|u| u.to_string()),
                        ev.seq
                    ],
                )
                .map_err(|e| e.to_string())?;
            }
            tx.execute(
                "UPDATE turns SET status = ?1 WHERE session = ?2 AND turn = ?3",
                params![status, sess, turn],
            )
            .map_err(|e| e.to_string())?;
            Ok(((), vec![ev]))
        })
        .await;
    if let Err(e) = result {
        crate::ids::log_line(&format!("cannot record end of attempt: {e}"));
    }
}

/// On daemon start: attempts that were dispatched but never settled are
/// interrupted (no silent retry); admitted turns that never started run now.
pub async fn recover(d: &Arc<Daemon>) -> Result<(), String> {
    let to_start = d
        .store
        .write(|tx| {
            let mut events: Vec<Event> = Vec::new();
            let mut stmt = tx
                .prepare("SELECT session, turn, attempts, status FROM turns WHERE status IN ('admitted','running')")
                .map_err(|e| e.to_string())?;
            let rows: Vec<(String, i64, i64, String)> = stmt
                .query_map([], |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?)))
                .map_err(|e| e.to_string())?
                .collect::<Result<_, _>>()
                .map_err(|e| e.to_string())?;
            drop(stmt);
            let mut start = Vec::new();
            for (session, turn, attempt, status) in rows {
                if status == "admitted" {
                    start.push((session, turn, attempt));
                    continue;
                }
                let ev = append(
                    tx,
                    NewEvent {
                        kind: "attempt.interrupted",
                        session: session.clone(),
                        turn: Some(turn),
                        step: Some(1),
                        attempt: Some(attempt),
                        data: json!({
                            "reason": "the daemon stopped before the reply finished",
                            "retry": "explicit",
                        }),
                        ..Default::default()
                    },
                )
                .map_err(|e| e.to_string())?;
                tx.execute(
                    "UPDATE turns SET status = 'interrupted' WHERE session = ?1 AND turn = ?2",
                    params![session, turn],
                )
                .map_err(|e| e.to_string())?;
                events.push(ev);
            }
            Ok((start, events))
        })
        .await?;
    for (session, turn, attempt) in to_start {
        spawn_attempt(d.clone(), session, turn, attempt);
    }
    Ok(())
}

/// Open a session by id, or the most recent one, creating one if none exists.
pub async fn open(d: &Arc<Daemon>, session: Option<String>) -> Response {
    let result = d
        .store
        .write(move |tx| {
            let found: Option<String> = match &session {
                Some(id) => tx
                    .query_row("SELECT id FROM sessions WHERE id = ?1", [id], |r| r.get(0))
                    .optional(),
                None => tx
                    .query_row(
                        "SELECT id FROM sessions ORDER BY last_seq DESC, created_ms DESC LIMIT 1",
                        [],
                        |r| r.get(0),
                    )
                    .optional(),
            }
            .map_err(|e| e.to_string())?;
            if let Some(id) = found {
                return Ok((Ok(id), vec![]));
            }
            if session.is_some() {
                return Ok((Err(()), vec![]));
            }
            let id = new_id("s");
            tx.execute(
                "INSERT INTO sessions(id, created_ms, last_seq) VALUES (?1, ?2, 0)",
                params![id, now_ms()],
            )
            .map_err(|e| e.to_string())?;
            let ev = append(
                tx,
                NewEvent {
                    kind: "session.created",
                    session: id.clone(),
                    data: json!({}),
                    ..Default::default()
                },
            )
            .map_err(|e| e.to_string())?;
            Ok((Ok(id), vec![ev]))
        })
        .await;
    match result {
        Ok(Ok(session)) => match d.store.high_water().await {
            Ok(high_water) => Response::Session {
                session,
                high_water,
            },
            Err(e) => Response::error("storage", e),
        },
        Ok(Err(())) => Response::error("not_found", "no such session"),
        Err(e) => Response::error("storage", e),
    }
}
