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
use crate::protocol::{Response, RunningTurn};
use crate::providers::chat::{ChatDecoder, DecodeError, Delta, Settled};
use crate::providers::{request_body, request_digest, send, Message};
use crate::store::{append, Event, NewEvent};

/// Group window for `stream.frame` rows after the first visible delta.
pub const FRAME_WINDOW: Duration = Duration::from_millis(16);
pub const FRAME_BYTES: usize = 64 * 1024;
/// Upper bound of a frame's serialized fields other than its chunks
/// (`{"chunks":[],"text_start":N,"text_end":N,"closed_o":N}` with 20-digit
/// numbers is under 100 bytes).
const FRAME_META: usize = 128;
/// Largest text piece one chunk may carry; bigger deltas are split at
/// character boundaries so every frame fits the protocol limit.
pub const CHUNK_TEXT_MAX: usize = 16 * 1024;
/// Largest structured provider value (usage, ids, finish reasons, tool
/// names) the log records. Larger ones fail the attempt instead of producing
/// an event clients could not read.
pub const FIELD_MAX: usize = 8 * 1024;
/// Largest prompt the daemon admits, leaving room for event metadata and
/// JSON escaping within one protocol message.
pub const MAX_PROMPT_BYTES: usize = 512 * 1024;
/// How long to wait for the connection to close after `[DONE]`.
const DRAIN_AFTER_DONE: Duration = Duration::from_secs(2);

pub const ACTIVE: &str = "'admitted','running'";

/// Digest of the admitted input. Each field is length-prefixed, so no two
/// different (kind, session, payload) triples share an encoding.
fn admission_digest(kind: &str, session: &str, payload: &str) -> String {
    let mut buf = Vec::new();
    for field in [kind, session, payload] {
        buf.extend_from_slice(&(field.len() as u64).to_be_bytes());
        buf.extend_from_slice(field.as_bytes());
    }
    sha256_hex(&buf)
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
    if text.len() > MAX_PROMPT_BYTES {
        return Response::error(
            "too_large",
            format!(
                "the prompt is {} KiB; the limit is {} KiB",
                text.len() / 1024,
                MAX_PROMPT_BYTES / 1024
            ),
        );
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
                // Test hooks, consumed only by an admission actually written.
                let hooks = crate::hooks::hooks();
                if hooks.take_fail_admission() {
                    return Err("test hook: admission write failed".into());
                }
                if hooks.take_fail_commit() {
                    crate::store::fail_this_commit();
                }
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
                    "UPDATE turns SET status = 'admitted', attempts = ?1, cancel_requested = 0 WHERE session = ?2 AND turn = ?3",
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

/// Durably request the cancel of one turn's running attempt, as `cancel`
/// does before signalling it.
pub async fn mark_cancelled(d: &Arc<Daemon>, session: &str, turn: i64) -> Result<(), String> {
    let session = session.to_string();
    d.store
        .write(move |tx| {
            tx.execute(
                &format!(
                    "UPDATE turns SET cancel_requested = 1
                     WHERE session = ?1 AND turn = ?2 AND status IN ({ACTIVE})"
                ),
                params![session, turn],
            )
            .map_err(|e| e.to_string())?;
            Ok(((), vec![]))
        })
        .await
}

/// Record the cancel durably, then signal the running attempt. A daemon
/// that dies after the acknowledgment never starts the turn again. Without
/// a session, every running reply is cancelled. Answers with the replies it
/// marked.
pub async fn cancel(d: &Arc<Daemon>, session: Option<String>) -> Response {
    let marked = d
        .store
        .write(move |tx| {
            let sql = format!(
                "SELECT session, turn, attempts FROM turns
                 WHERE status IN ({ACTIVE}) AND (?1 IS NULL OR session = ?1)
                 ORDER BY session, turn"
            );
            let mut stmt = tx.prepare(&sql).map_err(|e| e.to_string())?;
            let targets: Vec<RunningTurn> = stmt
                .query_map([&session], |r| {
                    Ok(RunningTurn {
                        session: r.get(0)?,
                        turn: r.get(1)?,
                        attempt: r.get(2)?,
                    })
                })
                .and_then(|rows| rows.collect())
                .map_err(|e| e.to_string())?;
            drop(stmt);
            for t in &targets {
                tx.execute(
                    "UPDATE turns SET cancel_requested = 1 WHERE session = ?1 AND turn = ?2",
                    params![t.session, t.turn],
                )
                .map_err(|e| e.to_string())?;
            }
            Ok((targets, vec![]))
        })
        .await;
    match marked {
        Ok(targets) if targets.is_empty() => {
            Response::error("idle", "nothing is running in this session")
        }
        Ok(targets) => {
            crate::hooks::hooks().barrier("cancel_signal").await;
            // Signal only the attempts that were marked, never a newer one.
            let running = d.running.lock().unwrap();
            for target in &targets {
                if let Some((t, a, tx)) = running.get(&target.session) {
                    if *t == target.turn && *a == target.attempt {
                        let _ = tx.send(true);
                    }
                }
            }
            Response::Cancelled { cancelled: targets }
        }
        Err(e) => Response::error("storage", e),
    }
}

/// Cancel one attempt the client shows as running. Marked in the same
/// transaction that checks it is still the session's running attempt, so a
/// newer attempt is never cancelled in its place.
pub async fn cancel_attempt(d: &Arc<Daemon>, session: String, turn: i64, attempt: i64) -> Response {
    let marked = d
        .store
        .write(move |tx| {
            let active: bool = tx
                .query_row(
                    &format!(
                        "SELECT EXISTS(SELECT 1 FROM turns WHERE session = ?1 AND turn = ?2
                           AND attempts = ?3 AND status IN ({ACTIVE})
                           AND turn = (SELECT MAX(turn) FROM turns WHERE session = ?1))"
                    ),
                    params![session, turn, attempt],
                    |r| r.get(0),
                )
                .map_err(|e| e.to_string())?;
            if !active {
                return Ok((None, vec![]));
            }
            tx.execute(
                "UPDATE turns SET cancel_requested = 1 WHERE session = ?1 AND turn = ?2",
                params![session, turn],
            )
            .map_err(|e| e.to_string())?;
            Ok((
                Some(RunningTurn {
                    session,
                    turn,
                    attempt,
                }),
                vec![],
            ))
        })
        .await;
    match marked {
        Ok(None) => Response::error("stale", "that reply already ended; nothing was cancelled"),
        Ok(Some(target)) => {
            crate::hooks::hooks().barrier("cancel_signal").await;
            let running = d.running.lock().unwrap();
            if let Some((t, a, tx)) = running.get(&target.session) {
                if *t == target.turn && *a == target.attempt {
                    let _ = tx.send(true);
                }
            }
            Response::Cancelled {
                cancelled: vec![target],
            }
        }
        Err(e) => Response::error("storage", e),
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
            Body::Sim(s) => s.next().await,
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
    let delay = crate::hooks::hooks().begin_delay_ms;
    if delay > 0 {
        tokio::time::sleep(Duration::from_millis(delay)).await;
    }
    let start = match begin_attempt(d, session, turn, attempt).await {
        Ok(Some(s)) => s,
        Ok(None) => {
            // Cancelled durably before it started.
            terminal(d, session, turn, attempt, Outcome::Cancelled, None).await;
            return;
        }
        Err(e) => {
            // The pinned inputs could not start a request (a pinned config
            // this build cannot use, or a request too large to record):
            // the attempt fails and stays retryable. Only when even that
            // cannot be recorded is the store faulted (by `terminal`).
            let e = format!("cannot start attempt: {e}");
            terminal(d, session, turn, attempt, Outcome::Failed(e), None).await;
            return;
        }
    };
    let mut frames = FrameBuffer::new(d, session, turn, attempt, start.started);
    let mut outcome = stream(d, &start, &mut frames, &mut cancel).await;
    if let Err(e) = frames.flush().await {
        outcome = Outcome::Failed(format!("cannot record the stream: {e}"));
    }
    terminal(d, session, turn, attempt, outcome, Some(start.started)).await;
}

/// Commit the attempt and its full request inputs before any HTTP.
/// `Ok(None)` when a durable cancel arrived first.
async fn begin_attempt(
    d: &Arc<Daemon>,
    session: &str,
    turn: i64,
    attempt: i64,
) -> Result<Option<Start>, String> {
    let sess = session.to_string();
    let started = d
        .store
        .write(move |tx| {
            let (text, system_rev, config_rev, cancel): (String, String, String, bool) = tx
                .query_row(
                    "SELECT text, system_rev, config_rev, cancel_requested FROM turns WHERE session = ?1 AND turn = ?2 AND status = 'admitted' AND attempts = ?3",
                    params![sess, turn, attempt],
                    |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?)),
                )
                .map_err(|e| format!("turn is not waiting to start: {e}"))?;
            if cancel {
                return Ok((None, vec![]));
            }
            let rev = |id: &str| -> Result<String, String> {
                tx.query_row("SELECT content FROM revisions WHERE id = ?1", [id], |r| r.get(0))
                    .map_err(|e| format!("missing pinned revision {id}: {e}"))
            };
            let system = rev(&system_rev)?;
            let config = Config::parse_pinned(&rev(&config_rev)?)?;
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
            Ok((Some((config, body)), vec![ev]))
        })
        .await?;
    Ok(started.map(|(config, body)| Start {
        config,
        body,
        started: Instant::now(),
    }))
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
    // After `[DONE]` only the end of the body may follow; a provider that
    // keeps the connection open must not keep the session busy.
    let mut drain_until: Option<tokio::time::Instant> = None;
    loop {
        let deadline = match (frames.deadline(), drain_until) {
            (Some(a), Some(b)) => Some(a.min(b)),
            (a, b) => a.or(b),
        };
        let chunk = tokio::select! {
            c = resp.chunk() => c,
            _ = cancelled(cancel) => return Outcome::Cancelled,
            _ = sleep_until(deadline) => {
                if let Err(e) = frames.flush().await {
                    return Outcome::Failed(e);
                }
                if drain_until.is_some_and(|t| tokio::time::Instant::now() >= t) {
                    return settle(decoder, simulated);
                }
                continue;
            }
        };
        match chunk {
            Ok(Some(bytes)) => {
                let pushed = decoder.push(&bytes);
                // Record what decoded before any error, then fail.
                for delta in pushed.deltas {
                    if let Err(e) = frames.push(delta).await {
                        return Outcome::Failed(e);
                    }
                }
                if let Some(e) = pushed.error {
                    return Outcome::Failed(e.to_string());
                }
                // A simulated stream ends at its recorded time, however long
                // after `[DONE]` that was; only a live provider is cut off.
                if decoder.is_done() && drain_until.is_none() && !simulated {
                    drain_until = Some(tokio::time::Instant::now() + DRAIN_AFTER_DONE);
                }
            }
            Ok(None) => return settle(decoder, simulated),
            // A simulated stream breaks off where the recorded attempt was
            // interrupted (the daemon stopped), not as a provider failure.
            Err(e) if simulated => return Outcome::Interrupted(e),
            Err(e) => return Outcome::Failed(e),
        }
    }
}

fn settle(decoder: ChatDecoder, simulated: bool) -> Outcome {
    match decoder.finish() {
        Ok(s) => Outcome::Settled(s),
        // A recording that stops early is a daemon that stopped, not a
        // provider that failed.
        Err(DecodeError::Truncated) if simulated => {
            Outcome::Interrupted("the recording ends before the stream finished".into())
        }
        Err(e) => Outcome::Failed(e.to_string()),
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
        // Split large text by its encoded size (JSON escapes included), so
        // no chunk is larger than CHUNK_TEXT_MAX once recorded and a frame
        // stays within FRAME_BYTES.
        match delta {
            Delta::Text(t) if escaped_len(&t) > CHUNK_TEXT_MAX => {
                for piece in split_escaped(&t, CHUNK_TEXT_MAX) {
                    self.push_one(Delta::Text(piece.to_string())).await?;
                }
                Ok(())
            }
            Delta::Reasoning(t) if escaped_len(&t) > CHUNK_TEXT_MAX => {
                for piece in split_escaped(&t, CHUNK_TEXT_MAX) {
                    self.push_one(Delta::Reasoning(piece.to_string())).await?;
                }
                Ok(())
            }
            Delta::Comment(t) if escaped_len(&t) > CHUNK_TEXT_MAX => {
                for piece in split_escaped(&t, CHUNK_TEXT_MAX) {
                    self.push_one(Delta::Comment(piece.to_string())).await?;
                }
                Ok(())
            }
            Delta::ToolCall {
                index,
                id,
                name,
                arguments,
            } if escaped_len(&arguments) > CHUNK_TEXT_MAX => {
                let mut first = true;
                for piece in split_escaped(&arguments, CHUNK_TEXT_MAX) {
                    self.push_one(Delta::ToolCall {
                        index,
                        id: if first { id.clone() } else { None },
                        name: if first { name.clone() } else { None },
                        arguments: piece.to_string(),
                    })
                    .await?;
                    first = false;
                }
                Ok(())
            }
            d => self.push_one(d).await,
        }
    }

    async fn push_one(&mut self, delta: Delta) -> Result<(), String> {
        check_fields(&delta)?;
        let o = self.started.elapsed().as_millis() as i64;
        let text_len = match &delta {
            Delta::Text(t) => t.len(),
            _ => 0,
        };
        let (chunk, visible, barrier) = match delta {
            Delta::Text(t) => (json!({"o": o, "k": "text", "t": t}), true, false),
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
        // Serialized size, escapes included. Text was split to at most
        // CHUNK_TEXT_MAX encoded bytes and other fields are capped, so a
        // chunk always fits in one frame with room to spare.
        let size = chunk.to_string().len();
        if size > CHUNK_TEXT_MAX + FIELD_MAX + 256 {
            return Err(format!(
                "a provider chunk of {size} bytes is too large to record"
            ));
        }
        // Close the open frame first if this chunk would overflow it. Text
        // offsets advance only after that, so each frame's range covers
        // exactly the text it holds.
        // Budget the whole serialized frame: each chunk plus its separator,
        // and a fixed reserve for the frame's own fields and brackets.
        let size = size + 1;
        if !self.chunks.is_empty() && FRAME_META + self.bytes + size > FRAME_BYTES {
            self.flush().await?;
        }
        self.text_offset += text_len;
        self.bytes += size;
        self.chunks.push(chunk);
        if self.opened.is_none() {
            self.opened = Some(tokio::time::Instant::now());
        }
        let first_visible = visible && !self.first_visible_flushed;
        if first_visible || barrier || FRAME_META + self.bytes >= FRAME_BYTES {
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
        // Test hook: hold the stream before each frame is recorded.
        crate::hooks::hooks().barrier("frame").await;
        let chunks = std::mem::take(&mut self.chunks);
        let offset = chunks[0]["o"].as_i64();
        // When the frame was closed, on the same clock as the chunks' `o`.
        let closed = self.started.elapsed().as_millis() as i64;
        let data = json!({
            "chunks": chunks,
            "text_start": self.frame_text_start,
            "text_end": self.text_offset,
            "closed_o": closed,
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

/// Refuse provider values too large to record as one readable event.
fn check_fields(delta: &Delta) -> Result<(), String> {
    let too_big = |what: &str, n: usize| {
        Err(format!(
            "the provider sent a {what} of {n} bytes; the limit is {FIELD_MAX}"
        ))
    };
    match delta {
        Delta::Finish(r) if r.len() > FIELD_MAX => too_big("finish reason", r.len()),
        Delta::Usage(u) => {
            let n = u.to_string().len();
            if n > FIELD_MAX {
                too_big("usage record", n)
            } else {
                Ok(())
            }
        }
        Delta::ToolCall { id, name, .. } => {
            let n = id.as_ref().map_or(0, String::len) + name.as_ref().map_or(0, String::len);
            if n > FIELD_MAX {
                too_big("tool call id or name", n)
            } else {
                Ok(())
            }
        }
        _ => Ok(()),
    }
}

/// Length of `s` once encoded as a JSON string body (without quotes).
/// Length of `s` once JSON-encoded: what chunk size limits measure.
pub fn escaped_len(s: &str) -> usize {
    s.chars().map(escaped_char_len).sum()
}

fn escaped_char_len(c: char) -> usize {
    match c {
        '"' | '\\' | '\n' | '\r' | '\t' | '\u{8}' | '\u{c}' => 2,
        c if (c as u32) < 0x20 => 6,
        c => c.len_utf8(),
    }
}

/// Split `s` into pieces whose encoded length is at most `max` bytes, at
/// character boundaries.
fn split_escaped(s: &str, max: usize) -> Vec<&str> {
    let mut out = Vec::new();
    let mut start = 0;
    let mut size = 0;
    for (i, c) in s.char_indices() {
        let n = escaped_char_len(c);
        if size + n > max && i > start {
            out.push(&s[start..i]);
            start = i;
            size = 0;
        }
        size += n;
    }
    out.push(&s[start..]);
    out
}

/// Keep a failure description to a readable size on a char boundary.
fn bounded_error(e: String) -> String {
    const MAX: usize = 1024;
    if e.len() <= MAX {
        return e;
    }
    let mut cut = MAX;
    while !e.is_char_boundary(cut) {
        cut -= 1;
    }
    format!("{}...", &e[..cut])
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
    let hold = crate::hooks::hooks().terminal_delay_ms;
    if hold > 0 {
        tokio::time::sleep(Duration::from_millis(hold)).await;
    }
    let offset = started.map(|s| s.elapsed().as_millis() as i64);
    let sess = session.to_string();
    let fail = crate::hooks::hooks().fail_terminal;
    let result = d
        .store
        .write(move |tx| {
            if fail {
                return Err("test hook: terminal write failed".into());
            }
            let row: Option<(String, bool)> = tx
                .query_row(
                    "SELECT status, cancel_requested FROM turns WHERE session = ?1 AND turn = ?2 AND attempts = ?3",
                    params![sess, turn, attempt],
                    |r| Ok((r.get(0)?, r.get(1)?)),
                )
                .optional()
                .map_err(|e| e.to_string())?;
            let Some((status, cancel_requested)) = row else {
                return Err(format!("attempt {turn}.{attempt} is not the current attempt"));
            };
            if !matches!(status.as_str(), "admitted" | "running") {
                return Err(format!("attempt {turn}.{attempt} already ended"));
            }
            // A cancel acknowledged before this transition wins, so a client
            // told "ok" never sees the reply settle afterwards.
            let outcome = if cancel_requested {
                Outcome::Cancelled
            } else {
                outcome
            };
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
                Outcome::Failed(e) => (
                    "attempt.failed",
                    "failed",
                    (json!({ "error": bounded_error(e) }), None),
                ),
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
        // The turn would stay active with nothing running it. Refuse new
        // work; a restart marks the attempt interrupted from the log.
        d.store.set_fault(&format!(
            "cannot record end of attempt {turn}.{attempt}: {e}"
        ));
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
                .prepare("SELECT session, turn, attempts, status, cancel_requested FROM turns WHERE status IN ('admitted','running')")
                .map_err(|e| e.to_string())?;
            let rows: Vec<(String, i64, i64, String, bool)> = stmt
                .query_map([], |r| {
                    Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?, r.get(4)?))
                })
                .map_err(|e| e.to_string())?
                .collect::<Result<_, _>>()
                .map_err(|e| e.to_string())?;
            drop(stmt);
            let mut start = Vec::new();
            for (session, turn, attempt, status, cancel_requested) in rows {
                // Admitted turns start (begin_attempt honours a durable cancel).
                if status == "admitted" {
                    start.push((session, turn, attempt));
                    continue;
                }
                // A cancel acknowledged before the crash stays the outcome:
                // the client was told "cancelled".
                let (kind, new_status, data) = if cancel_requested {
                    ("attempt.cancelled", "cancelled", json!({}))
                } else {
                    (
                        "attempt.interrupted",
                        "interrupted",
                        json!({
                            "reason": "the daemon stopped before the reply finished",
                            "retry": "explicit",
                        }),
                    )
                };
                let ev = append(
                    tx,
                    NewEvent {
                        kind,
                        session: session.clone(),
                        turn: Some(turn),
                        step: Some(1),
                        attempt: Some(attempt),
                        data,
                        ..Default::default()
                    },
                )
                .map_err(|e| e.to_string())?;
                tx.execute(
                    "UPDATE turns SET status = ?1 WHERE session = ?2 AND turn = ?3",
                    params![new_status, session, turn],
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

/// Open a session by id, or the most recent one, creating one if none
/// exists (or always, with `new`) and `create` allows it (not while the
/// daemon drains).
pub async fn open(d: &Arc<Daemon>, session: Option<String>, new: bool, create: bool) -> Response {
    if new && session.is_some() {
        return Response::error("invalid", "a new session has no id yet");
    }
    let result = d
        .store
        .write(move |tx| {
            let found: Option<String> = match &session {
                None if new => Ok(None),
                Some(id) => tx
                    .query_row("SELECT id FROM sessions WHERE id = ?1", [id], |r| r.get(0))
                    .optional(),
                // Most recent by activity, never by reading.
                None => crate::store::most_recent_session(tx, true),
            }
            .map_err(|e| e.to_string())?;
            // The high water comes from this transaction, so a committed
            // creation is always answered as such.
            let high_water = |tx: &rusqlite::Transaction| -> Result<i64, String> {
                tx.query_row("SELECT COALESCE(MAX(seq), 0) FROM events", [], |r| r.get(0))
                    .map_err(|e| e.to_string())
            };
            if let Some(id) = found {
                return Ok((Ok((id, high_water(tx)?)), vec![]));
            }
            if session.is_some() || !create {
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
            let seq = ev.seq;
            Ok((Ok((id, seq)), vec![ev]))
        })
        .await;
    // Test barrier `open_committed`: other writes can commit here, after
    // this one and before its answer.
    crate::hooks::hooks().barrier("open_committed").await;
    open_response(result)
}

fn open_response(result: Result<Result<(String, i64), ()>, String>) -> Response {
    match result {
        Ok(Ok((session, high_water))) => Response::Session {
            session,
            high_water,
        },
        Ok(Err(())) => Response::error("not_found", "no such session"),
        Err(e) => Response::error("storage", e),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn digests_are_unambiguous() {
        assert_ne!(
            admission_digest("submit", "S", "a\0b"),
            admission_digest("submit", "S\0a", "b")
        );
        assert_ne!(
            admission_digest("submit", "S", "x"),
            admission_digest("retry", "S", "x")
        );
        assert_eq!(
            admission_digest("submit", "S", "x"),
            admission_digest("submit", "S", "x")
        );
    }

    #[test]
    fn splits_on_char_boundaries_by_encoded_size() {
        let s = "a\u{e9}\u{1f600}b\"\u{0}".repeat(10);
        for max in 6..14 {
            let pieces = split_escaped(&s, max);
            assert_eq!(pieces.concat(), s);
            for p in &pieces {
                // The real encoding, quotes removed, is within the limit.
                let enc = serde_json::to_string(p).unwrap().len() - 2;
                assert_eq!(enc, escaped_len(p));
                assert!(enc <= max, "{p:?} encodes to {enc} > {max}");
            }
        }
    }

    #[test]
    fn control_characters_split_to_frame_sized_chunks() {
        // 16 KiB of NUL encodes to 96 KiB: split into ~6 KiB-raw pieces.
        let s = "\u{0}".repeat(16 * 1024);
        let pieces = split_escaped(&s, CHUNK_TEXT_MAX);
        assert!(pieces.len() >= 6);
        for p in pieces {
            assert!(serde_json::to_string(p).unwrap().len() <= CHUNK_TEXT_MAX + 2);
        }
        assert!(bounded_error("x".repeat(5000)).len() < 1100);
    }
}
