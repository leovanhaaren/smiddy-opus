//! Offline replay of a recorded turn through the real runner.
//!
//! A recording holds what the runner needs to rebuild the same request
//! (pinned system prompt and config, earlier settled turns, the prompt), the
//! recorded stream chunks with their offsets, and how and when the attempt
//! ended. Replay seeds a fresh, temporary store with those inputs, runs the
//! attempt through `session::run_attempt` with a simulated provider that
//! re-encodes the chunks as SSE at their original offsets (or faster), and
//! compares the effective request digest, the normalized chunk order and the
//! terminal state. Nothing touches the network or the recorded home.
//!
//! Recordings are refused, not normalized, when anything needed for an exact
//! replay is missing, malformed, of an unknown kind or larger than the live
//! stream could have been.

use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use crate::config::Revision;
use crate::daemon::{Daemon, Route};
use crate::paths::Paths;
use crate::providers::request_digest;
use crate::store::{row_to_event, Event, Store, EVENT_COLUMNS, EVENT_VERSION};

pub const FORMAT: &str = "smiddy.recording";
pub const FORMAT_VERSION: u32 = 2;

/// Longest replay: offsets past this, at the chosen speed, are refused.
const MAX_REPLAY: Duration = Duration::from_secs(24 * 3600);
/// Largest recording file `--from` reads.
const MAX_RECORDING_BYTES: u64 = 256 << 20;

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq)]
#[serde(deny_unknown_fields)]
pub struct Recording {
    pub format: String,
    pub version: u32,
    pub event_version: u32,
    pub session: String,
    pub turn: i64,
    pub attempt: i64,
    pub request_digest: String,
    pub system: String,
    pub config: String,
    /// Earlier settled turns of the session: (prompt, answer).
    pub history: Vec<(String, String)>,
    pub prompt: String,
    /// The recorded terminal kind: `attempt.settled`, `attempt.failed`,
    /// `attempt.cancelled`, `attempt.interrupted`, or `running` when the
    /// attempt had not ended.
    pub terminal: String,
    /// The terminal event's offset from the attempt start, when recorded.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub terminal_o: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub provider_id: Option<String>,
    /// Recorded chunks in address order, each with its offset `o`.
    pub chunks: Vec<Value>,
}

const TERMINALS: [&str; 5] = [
    "attempt.settled",
    "attempt.failed",
    "attempt.cancelled",
    "attempt.interrupted",
    "running",
];

/// Extract a recording of one attempt from an event log. The log is only
/// read, through a private copy, after the same schema check the daemon
/// makes.
pub fn record(
    db: &Path,
    session: Option<&str>,
    turn: Option<i64>,
    attempt: Option<i64>,
) -> Result<Recording, Refusal> {
    let (session, turn, attempt) = (session.map(str::to_string), turn, attempt);
    let out = crate::store::read_copy(db, move |c| {
        Ok(record_in(c, session.as_deref(), turn, attempt))
    })
    .map_err(Refusal::Error)?;
    out
}

/// Why a recording cannot be made or replayed.
#[derive(Debug, PartialEq)]
pub enum Refusal {
    /// An exact replay is impossible: redaction gaps, unsupported versions,
    /// malformed or unknown recorded data.
    Inexact(String),
    /// Anything else (no such turn, unreadable file).
    Error(String),
}

impl std::fmt::Display for Refusal {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Refusal::Inexact(m) | Refusal::Error(m) => write!(f, "{m}"),
        }
    }
}

fn record_in(
    c: &rusqlite::Connection,
    session: Option<&str>,
    turn: Option<i64>,
    attempt: Option<i64>,
) -> Result<Recording, Refusal> {
    let q = |e: rusqlite::Error| Refusal::Error(format!("cannot read the event log: {e}"));
    let session: String = match session {
        Some(s) => s.to_string(),
        // The session of the latest admitted turn or retry: creating or
        // reading a session does not redirect the default.
        None => crate::store::most_recent_session(c, false)
            .map_err(q)?
            .ok_or_else(|| Refusal::Error("no session recorded".into()))?,
    };
    let turn: i64 = match turn {
        Some(t) => t,
        None => c
            .query_row(
                "SELECT MAX(turn) FROM turns WHERE session = ?1",
                [&session],
                |r| r.get::<_, Option<i64>>(0),
            )
            .map_err(q)?
            .ok_or_else(|| Refusal::Error("that session has no turns".into()))?,
    };
    let (prompt, system_rev, config_rev, attempts, status): (String, String, String, i64, String) = c
        .query_row(
            "SELECT text, system_rev, config_rev, attempts, status FROM turns WHERE session = ?1 AND turn = ?2",
            rusqlite::params![session, turn],
            |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?, r.get(4)?)),
        )
        .map_err(|_| Refusal::Error(format!("no turn {turn} in that session")))?;
    let attempt = attempt.unwrap_or(attempts);
    let rev = |id: &str| -> Result<String, Refusal> {
        c.query_row("SELECT content FROM revisions WHERE id = ?1", [id], |r| {
            r.get(0)
        })
        .map_err(|_| {
            Refusal::Inexact("redaction gap: a pinned input of this turn is not retained".into())
        })
    };
    let system = rev(&system_rev)?;
    let config = rev(&config_rev)?;
    let mut stmt = c
        .prepare(
            "SELECT t.text, a.text FROM turns t
             JOIN answers a ON a.session = t.session AND a.turn = t.turn AND a.attempt = t.attempts
             WHERE t.session = ?1 AND t.turn < ?2 AND t.status = 'done' ORDER BY t.turn",
        )
        .map_err(q)?;
    let history = stmt
        .query_map(rusqlite::params![session, turn], |r| {
            Ok((r.get(0)?, r.get(1)?))
        })
        .map_err(q)?
        .collect::<Result<Vec<(String, String)>, _>>()
        .map_err(q)?;
    let mut stmt = c
        .prepare(&format!(
            "SELECT {EVENT_COLUMNS} FROM events WHERE session = ?1 AND turn = ?2 AND attempt = ?3 ORDER BY seq"
        ))
        .map_err(q)?;
    let events: Vec<Event> = stmt
        .query_map(rusqlite::params![session, turn, attempt], row_to_event)
        .map_err(q)?
        .collect::<Result<_, _>>()
        .map_err(q)?;
    if let Some(e) = events.iter().find(|e| e.v != EVENT_VERSION) {
        return Err(Refusal::Inexact(format!(
            "unsupported event version {} at #{}; this build reads version {EVENT_VERSION}",
            e.v, e.seq
        )));
    }
    let started = events
        .iter()
        .find(|e| e.kind == "attempt.started")
        .ok_or_else(|| {
            Refusal::Error(format!(
                "attempt {turn}.{attempt} never started; nothing to replay"
            ))
        })?;
    let digest = started.data["request_digest"]
        .as_str()
        .ok_or_else(|| Refusal::Inexact("the recorded attempt has no request digest".into()))?
        .to_string();
    // Every event of the attempt must be one this build writes: anything
    // else (a newer build's terminal, a redaction marker) is refused rather
    // than read as "still running".
    for e in &events {
        let known = matches!(
            e.kind.as_str(),
            "turn.admitted" | "attempt.retry_admitted" | "attempt.started" | "stream.frame"
        ) || TERMINALS[..4].contains(&e.kind.as_str());
        if !known {
            return Err(Refusal::Inexact(format!(
                "event #{} has a kind this build does not know ({})",
                e.seq,
                crate::client::inspector::quote(&e.kind, 40)
            )));
        }
    }
    let ends: Vec<&Event> = events
        .iter()
        .filter(|e| TERMINALS[..4].contains(&e.kind.as_str()))
        .collect();
    if ends.len() > 1 {
        return Err(Refusal::Inexact("the attempt has more than one end".into()));
    }
    let end = ends.first().copied();
    // Only the turn's current attempt, while the turn still runs, may lack
    // an end; any other missing end lost a recorded event.
    let running = attempt == attempts && matches!(status.as_str(), "admitted" | "running");
    if end.is_none() && !running {
        return Err(Refusal::Inexact(format!(
            "redaction gap: attempt {turn}.{attempt} ended but its end is not recorded"
        )));
    }
    let mut chunks = Vec::new();
    // The text offset the next frame must start at.
    let mut text_at: u64 = 0;
    for e in events.iter().filter(|e| e.kind == "stream.frame") {
        chunks.extend(frame_chunks(e, &mut text_at)?);
    }
    Ok(Recording {
        format: FORMAT.into(),
        version: FORMAT_VERSION,
        event_version: EVENT_VERSION,
        session,
        turn,
        attempt,
        request_digest: digest,
        system,
        config,
        history,
        prompt,
        terminal: end.map_or("running".into(), |e| e.kind.clone()),
        terminal_o: end.and_then(|e| e.offset_ms),
        provider_id: end.and_then(|e| e.data["provider_id"].as_str().map(str::to_string)),
        chunks,
    })
}

/// The chunks of one recorded frame, checked as the live writer wrote it:
/// only its own fields, at least one chunk, and a text range that starts
/// where the previous frame ended and covers exactly its text chunks.
/// Anything else lost or changed content: refused.
fn frame_chunks(e: &Event, text_at: &mut u64) -> Result<Vec<Value>, Refusal> {
    let gap = |why: &str| Refusal::Inexact(format!("redaction gap: frame #{} {why}", e.seq));
    let Some(m) = e.data.as_object() else {
        return Err(gap("is not an object"));
    };
    if m.keys().any(|k| {
        !matches!(
            k.as_str(),
            "chunks" | "text_start" | "text_end" | "closed_o"
        )
    }) {
        return Err(gap("carries fields this build does not write"));
    }
    let Some(cs) = m.get("chunks").and_then(Value::as_array) else {
        return Err(gap("has no readable chunks"));
    };
    if cs.is_empty() {
        return Err(gap("has no chunks"));
    }
    let (Some(start), Some(end)) = (
        m.get("text_start").and_then(Value::as_u64),
        m.get("text_end").and_then(Value::as_u64),
    ) else {
        return Err(gap("has no text range"));
    };
    let text: u64 = cs
        .iter()
        .filter(|c| c["k"] == "text")
        .map(|c| c["t"].as_str().map_or(0, str::len) as u64)
        .sum();
    if start != *text_at || end != start + text {
        return Err(gap("does not cover the text it should"));
    }
    *text_at = end;
    Ok(cs.clone())
}

/// Refuse recordings that cannot be replayed exactly. Everything is checked
/// against the limits the live stream itself was held to.
pub fn check(rec: &Recording) -> Result<(), Refusal> {
    let inexact = |m: String| Err(Refusal::Inexact(m));
    if rec.format != FORMAT {
        return inexact("not a smiddy recording".into());
    }
    if rec.version != FORMAT_VERSION {
        return inexact(format!(
            "unsupported recording version {}; this build replays version {FORMAT_VERSION}",
            rec.version
        ));
    }
    if rec.event_version != EVENT_VERSION {
        return inexact(format!(
            "unsupported event version {}; this build replays version {EVENT_VERSION}",
            rec.event_version
        ));
    }
    if !TERMINALS.contains(&rec.terminal.as_str()) {
        return inexact("the recorded end state is not one this build knows".into());
    }
    if rec.session.len() > 64
        || !rec
            .session
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b == b'-')
    {
        return inexact("the recorded session id is not one smiddy writes".into());
    }
    if rec.turn < 1 || rec.attempt < 1 || rec.request_digest.len() != 64 {
        return inexact("the recorded turn, attempt or digest is malformed".into());
    }
    if rec.provider_id.as_ref().is_some_and(|p| p.len() > 256) {
        return inexact("the recorded provider id is longer than a provider may send".into());
    }
    if rec.terminal_o.is_some_and(|o| o < 0) {
        return inexact("the recorded end has a negative offset".into());
    }
    let mut last = 0;
    for (i, c) in rec.chunks.iter().enumerate() {
        let Some(m) = c.as_object() else {
            return inexact(format!("chunk {i} is not an object"));
        };
        if m.contains_key("redacted") || m.contains_key("omitted") {
            return inexact(format!(
                "redaction gap at chunk {i}: its content was not retained"
            ));
        }
        let Some(o) = c["o"].as_i64().filter(|o| *o >= 0) else {
            return inexact(format!("chunk {i} has no valid offset"));
        };
        if o < last {
            return inexact(format!("chunk {i} goes back in time"));
        }
        last = o;
        // The limits the live runner holds a stream to, no stricter.
        let text_ok = || {
            c["t"]
                .as_str()
                .is_some_and(|t| crate::session::escaped_len(t) <= crate::session::CHUNK_TEXT_MAX)
        };
        let field_max = crate::session::FIELD_MAX;
        let ok = match c["k"].as_str() {
            Some("text" | "reasoning" | "comment") => text_ok(),
            Some("tool_call") => {
                let part = |v: &Value| match v {
                    Value::Null => Some(0),
                    Value::String(s) => Some(s.len()),
                    _ => None,
                };
                text_ok()
                    && c["index"].is_u64()
                    && matches!(
                        (part(&c["id"]), part(&c["name"])),
                        (Some(a), Some(b)) if a + b <= field_max
                    )
            }
            Some("finish") => c["t"]
                .as_str()
                .is_some_and(|t| t.len() <= crate::providers::chat::FINISH_MAX),
            Some("usage") => {
                let u = &c["usage"];
                !u.is_null()
                    && u.to_string().len() <= field_max
                    && !crate::providers::chat::depth_over(
                        u,
                        crate::providers::chat::USAGE_DEPTH_MAX,
                    )
            }
            Some("done") => true,
            _ => false,
        };
        if !ok {
            return inexact(format!(
                "chunk {i} has an unknown kind or malformed content"
            ));
        }
    }
    // The pinned config must be one the runner can start from; its errors
    // quote recorded text, so they are shown escaped.
    crate::config::Config::parse_pinned(&rec.config).map_err(|e| {
        Refusal::Inexact(format!("the recorded config cannot be used: {}", show(&e)))
    })?;
    Ok(())
}

/// Chunks without timing, for order comparison.
pub fn normalized(chunks: &[Value]) -> Vec<Value> {
    chunks
        .iter()
        .map(|c| {
            let mut c = c.clone();
            if let Some(m) = c.as_object_mut() {
                m.remove("o");
            }
            c
        })
        .collect()
}

/// Re-encode one recorded chunk as the SSE a Chat Completions stream
/// carries. The provider id is short (checked) and added per frame.
fn encode(c: &Value, id: &str) -> Vec<u8> {
    let frame = |delta: Value, finish: Value, usage: Option<Value>| {
        let mut v = json!({
            "id": id,
            "object": "chat.completion.chunk",
            "choices": [{"index": 0, "delta": delta, "finish_reason": finish}],
        });
        if let Some(u) = usage {
            v["usage"] = u;
            v["choices"] = json!([]);
        }
        format!("data: {v}\n\n").into_bytes()
    };
    let t = c["t"].clone();
    match c["k"].as_str().unwrap_or("") {
        "text" => frame(json!({ "content": t }), Value::Null, None),
        "reasoning" => frame(json!({ "reasoning": t }), Value::Null, None),
        "tool_call" => {
            let mut call = json!({"index": c["index"], "function": {"arguments": t}});
            if c["id"].is_string() {
                call["id"] = c["id"].clone();
            }
            if c["name"].is_string() {
                call["function"]["name"] = c["name"].clone();
            }
            frame(json!({ "tool_calls": [call] }), Value::Null, None)
        }
        "finish" => frame(json!({}), t, None),
        "usage" => frame(json!({}), Value::Null, Some(c["usage"].clone())),
        // The parser strips exactly one space after the colon.
        "comment" => format!(": {}\n\n", t.as_str().unwrap_or("")).into_bytes(),
        "done" => b"data: [DONE]\n\n".to_vec(),
        _ => Vec::new(),
    }
}

/// How the simulated stream ends after its last chunk, at an offset.
#[derive(Clone, Copy, Debug, PartialEq)]
pub enum Ending {
    /// The connection closes (the provider finished or broke off).
    Close(i64),
    /// The client cancels (a recorded cancellation): the stream stays open
    /// and tells the replay to cancel, after every chunk was delivered.
    Cancel(i64),
    /// The connection breaks (the recorded attempt was interrupted, for
    /// example by a daemon stop, even after `[DONE]`).
    Break(i64),
    /// The stream goes wrong after its last chunk, as a recorded failure
    /// after `[DONE]` did (data after `[DONE]`, or a transport error while
    /// draining): it sends data after `[DONE]`, which fails the attempt.
    Fail(i64),
}

impl Ending {
    fn at(self) -> i64 {
        match self {
            Ending::Close(o) | Ending::Cancel(o) | Ending::Break(o) | Ending::Fail(o) => o,
        }
    }
}

/// The simulated provider: one recorded stream, served at its offsets
/// divided by `speed`, encoded one chunk at a time as it is due.
pub struct SimProvider {
    chunks: Mutex<Option<Vec<Value>>>,
    id: String,
    speed: f64,
    ending: Ending,
    pub observed_digest: Mutex<Option<String>>,
    /// (scheduled ms, actual ms) per piece, from the start of the stream.
    pub timings: Arc<Mutex<Vec<(f64, f64)>>>,
    /// Requests the runner made: exactly one for a replay.
    pub requests: std::sync::atomic::AtomicUsize,
    /// Told when a recorded cancellation is due; the stream has delivered
    /// every chunk by then, on the same clock as the chunks.
    cancel_due: Arc<tokio::sync::Notify>,
}

impl SimProvider {
    pub fn new(rec: &Recording, speed: f64, ending: Ending) -> SimProvider {
        SimProvider {
            chunks: Mutex::new(Some(rec.chunks.clone())),
            id: rec
                .provider_id
                .clone()
                .unwrap_or_else(|| "gen-replay".into()),
            speed,
            ending,
            observed_digest: Mutex::new(None),
            timings: Arc::default(),
            requests: Default::default(),
            cancel_due: Arc::default(),
        }
    }

    pub fn take(&self, body: &Value) -> Result<SimStream, String> {
        self.requests
            .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        *self.observed_digest.lock().unwrap() = Some(request_digest(body));
        let chunks = self
            .chunks
            .lock()
            .unwrap()
            .take()
            .ok_or("the recording was already replayed")?;
        Ok(SimStream {
            chunks: chunks.into_iter().peekable(),
            id: self.id.clone(),
            ending: self.ending,
            started: Instant::now(),
            speed: self.speed,
            timings: self.timings.clone(),
            cancel_due: self.cancel_due.clone(),
        })
    }

    /// Resolves when a recorded cancellation is due.
    pub async fn cancel_due(&self) {
        self.cancel_due.notified().await
    }
}

/// The wall time an offset is due at a speed (validated beforehand).
fn due(o: i64, speed: f64) -> Duration {
    Duration::from_secs_f64(o.max(0) as f64 / speed / 1000.0)
}

pub struct SimStream {
    chunks: std::iter::Peekable<std::vec::IntoIter<Value>>,
    id: String,
    ending: Ending,
    started: Instant,
    speed: f64,
    timings: Arc<Mutex<Vec<(f64, f64)>>>,
    cancel_due: Arc<tokio::sync::Notify>,
}

impl SimStream {
    /// Cancel-safe: the runner drops this future when its frame timer fires
    /// first, so a chunk is taken only after its due time has passed.
    /// The runner asks for more only after it handled the previous chunk,
    /// so when the stream reaches its end every chunk has been recorded.
    pub async fn next(&mut self) -> Result<Option<Vec<u8>>, String> {
        let Some(o) = self.chunks.peek().map(|c| c["o"].as_i64().unwrap_or(0)) else {
            let at = self.started + due(self.ending.at(), self.speed);
            tokio::time::sleep_until(at.into()).await;
            return match self.ending {
                Ending::Close(_) => Ok(None),
                Ending::Break(_) => Err("the recorded attempt was interrupted here".into()),
                Ending::Fail(_) => {
                    // Once only: the runner fails on it and stops reading.
                    self.ending = Ending::Close(self.ending.at());
                    Ok(Some(b"data: {}\n\n".to_vec()))
                }
                Ending::Cancel(_) => {
                    // `notify_one` keeps the permit if the replay is not
                    // waiting yet; the stream stays open until cancelled.
                    self.cancel_due.notify_one();
                    std::future::pending().await
                }
            };
        };
        let at = due(o, self.speed);
        tokio::time::sleep_until((self.started + at).into()).await;
        let Some(c) = self.chunks.next() else {
            return Ok(None);
        };
        let actual = self.started.elapsed().as_secs_f64() * 1000.0;
        self.timings
            .lock()
            .unwrap()
            .push((at.as_secs_f64() * 1000.0, actual));
        Ok(Some(encode(&c, &self.id)))
    }
}

#[derive(Debug, Serialize)]
pub struct Verdict {
    pub digest_matches: bool,
    pub recorded_digest: String,
    pub replayed_digest: String,
    pub order_matches: bool,
    /// Index of the first differing chunk, if the order differs.
    pub first_difference: Option<usize>,
    pub recorded_terminal: String,
    pub expected_terminal: String,
    /// Why the expected end differs from the recorded one, if it does.
    pub expected_because: Option<String>,
    pub replayed_terminal: String,
    pub chunks: usize,
    pub replayed_chunks: usize,
    pub speed: f64,
    /// Offset of the recorded end (the terminal, else the last chunk).
    pub recorded_span_ms: i64,
    pub wall_ms: f64,
    /// (scheduled ms, actual ms) per chunk.
    pub timings: Vec<(f64, f64)>,
    /// Worst delay of a chunk past its scheduled time: harness overhead.
    pub max_late_ms: f64,
    pub provider_requests: usize,
    pub store: PathBuf,
}

impl Verdict {
    pub fn ok(&self) -> bool {
        self.digest_matches
            && self.order_matches
            && self.replayed_terminal == self.expected_terminal
            && self.provider_requests == 1
    }
}

/// What the recorded chunks end in when a runner reads them to their end
/// and the connection closes: decoded exactly as the runner decodes them.
fn decoded_end(chunks: &[Value]) -> &'static str {
    use crate::providers::chat::{ChatDecoder, DecodeError};
    let mut d = ChatDecoder::new();
    for c in chunks {
        if d.push(&encode(c, "gen-replay")).error.is_some() {
            return "attempt.failed";
        }
    }
    match d.finish() {
        Ok(_) => "attempt.settled",
        Err(DecodeError::Truncated) => "attempt.interrupted",
        Err(_) => "attempt.failed",
    }
}

/// How the simulated stream ends: as the recorded attempt did.
pub fn ending(rec: &Recording) -> Ending {
    let at = span(rec);
    match rec.terminal.as_str() {
        "attempt.cancelled" => Ending::Cancel(at),
        "attempt.interrupted" | "running" => Ending::Break(at),
        // A failure the chunks alone would settle came after `[DONE]`.
        "attempt.failed" if decoded_end(&rec.chunks) == "attempt.settled" => Ending::Fail(at),
        _ => Ending::Close(at),
    }
}

/// What the replay must end in, and why when that differs from the record.
/// Cancelled and interrupted attempts end so again (cancel or break at the
/// recorded time). A settled or failed one ends as its chunks decode; a
/// failure whose provider message was not recorded breaks off instead.
/// `cut` is the `--cut N` the user asked for. A recorded end the chunks
/// cannot produce is refused: the replay could only report a mismatch.
pub fn expected_terminal(
    rec: &Recording,
    cut: Option<usize>,
) -> Result<(String, Option<String>), Refusal> {
    let recorded = rec.terminal.as_str();
    let expected = match recorded {
        "attempt.cancelled" | "attempt.interrupted" => recorded,
        "running" => "attempt.interrupted",
        // Failed after `[DONE]`: replayed as such (see `Ending::Fail`).
        "attempt.failed" if decoded_end(&rec.chunks) == "attempt.settled" => recorded,
        _ => decoded_end(&rec.chunks),
    };
    let because = if expected == recorded {
        None
    } else if let Some(n) = cut {
        // Only for a recording cut elsewhere (`--from` a cut file).
        Some(format!("--cut {n} kept only the first {n} chunks"))
    } else if recorded == "running" {
        Some("the recorded attempt had not ended".to_string())
    } else if recorded == "attempt.failed" && expected == "attempt.interrupted" {
        Some(
            "a failure's cause is not part of the recording, so its stream replays as breaking off"
                .to_string(),
        )
    } else {
        return Err(Refusal::Inexact(format!(
            "the recorded end ({}) is not one its chunks produce ({expected})",
            show(recorded)
        )));
    };
    Ok((expected.to_string(), because))
}

/// Whether a speed replays this recording within the time limit.
pub fn check_speed(rec: &Recording, speed: f64) -> Result<(), String> {
    let ok = speed.is_finite()
        && speed > 0.0
        && Duration::try_from_secs_f64(span(rec) as f64 / speed / 1000.0)
            .is_ok_and(|d| d <= MAX_REPLAY);
    if ok {
        Ok(())
    } else {
        Err(format!(
            "--speed must be a positive number that replays this recording within {} hours",
            MAX_REPLAY.as_secs() / 3600
        ))
    }
}

/// The recorded end: the terminal offset when known, else the last chunk.
fn span(rec: &Recording) -> i64 {
    let last = rec.chunks.last().and_then(|c| c["o"].as_i64()).unwrap_or(0);
    rec.terminal_o.unwrap_or(last).max(last)
}

/// Run one recording through the runner in a fresh store under `scratch`.
pub fn run(
    rec: &Recording,
    speed: f64,
    cut: Option<usize>,
    scratch: &Path,
) -> Result<Verdict, String> {
    check(rec).map_err(|e| e.to_string())?;
    check_speed(rec, speed)?;
    let (expected, because) = expected_terminal(rec, cut).map_err(|e| e.to_string())?;
    let span_ms = span(rec);
    let ending = ending(rec);
    let paths = Paths::at(scratch.to_path_buf());
    paths.prepare()?;
    let store = Store::open(&paths.db)?;
    let sim = Arc::new(SimProvider::new(rec, speed, ending));
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .map_err(|e| e.to_string())?;
    let d = rt.block_on(async {
        let d = Arc::new(Daemon::new(
            paths.clone(),
            store,
            Route::Simulated(sim.clone()),
        )?);
        seed(&d, rec).await?;
        let started = Instant::now();
        let (cancel_tx, rx) = tokio::sync::watch::channel(false);
        let run = crate::session::run_attempt(&d, &rec.session, rec.turn, rec.attempt, rx);
        // A recorded cancel goes through the same path as Ctrl+C (the
        // durable request first, then the signal), when the stream says it
        // is due: after every recorded chunk, on the chunks' clock.
        let cancel = async {
            sim.cancel_due().await;
            crate::session::mark_cancelled(&d, &rec.session, rec.turn).await?;
            let _ = cancel_tx.send(true);
            std::future::pending::<Result<(), String>>().await
        };
        tokio::select! {
            _ = run => {}
            r = cancel => r?,
        }
        Ok::<_, String>((d, started.elapsed()))
    });
    let (d, wall) = d?;
    let replayed = rt.block_on(
        d.store
            .read({
                let (s, t, a) = (rec.session.clone(), rec.turn, rec.attempt);
                move |c| {
                    let mut stmt = c.prepare(&format!(
                        "SELECT {EVENT_COLUMNS} FROM events WHERE session = ?1 AND turn = ?2 AND attempt = ?3 ORDER BY seq"
                    ))?;
                    let rows = stmt.query_map(rusqlite::params![s, t, a], row_to_event)?;
                    rows.collect::<Result<Vec<_>, _>>()
                }
            }),
    )?;
    let mut chunks = Vec::new();
    for e in replayed.iter().filter(|e| e.kind == "stream.frame") {
        chunks.extend(e.data["chunks"].as_array().cloned().unwrap_or_default());
    }
    let terminal = replayed
        .iter()
        .find(|e| TERMINALS[..4].contains(&e.kind.as_str()))
        .map_or("none".to_string(), |e| e.kind.clone());
    let (a, b) = (normalized(&rec.chunks), normalized(&chunks));
    let first_difference = a
        .iter()
        .zip(b.iter())
        .position(|(x, y)| x != y)
        .or_else(|| (a.len() != b.len()).then_some(a.len().min(b.len())));
    let replayed_digest = sim
        .observed_digest
        .lock()
        .unwrap()
        .clone()
        .unwrap_or_default();
    let timings = sim.timings.lock().unwrap().clone();
    let max_late_ms = timings.iter().map(|(due, at)| at - due).fold(0.0, f64::max);
    Ok(Verdict {
        digest_matches: replayed_digest == rec.request_digest,
        recorded_digest: rec.request_digest.clone(),
        replayed_digest,
        order_matches: first_difference.is_none(),
        first_difference,
        recorded_terminal: rec.terminal.clone(),
        expected_terminal: expected,
        expected_because: because,
        replayed_terminal: terminal,
        chunks: rec.chunks.len(),
        replayed_chunks: chunks.len(),
        speed,
        recorded_span_ms: span_ms,
        wall_ms: wall.as_secs_f64() * 1000.0,
        timings,
        max_late_ms,
        provider_requests: sim.requests.load(std::sync::atomic::Ordering::SeqCst),
        store: paths.db.clone(),
    })
}

/// Write the recorded inputs into the fresh store as an admitted turn.
async fn seed(d: &Arc<Daemon>, rec: &Recording) -> Result<(), String> {
    let rec = rec.clone();
    d.store
        .write(move |tx| {
            let e = |e: rusqlite::Error| e.to_string();
            let system = Revision::new("system", rec.system.clone());
            let config = Revision::new("config", rec.config.clone());
            for (kind, r) in [("system", &system), ("config", &config)] {
                tx.execute(
                    "INSERT OR IGNORE INTO revisions(id, kind, content, first_seen_ms) VALUES (?1, ?2, ?3, 0)",
                    rusqlite::params![r.id, kind, r.content],
                )
                .map_err(e)?;
            }
            tx.execute(
                "INSERT INTO sessions(id, created_ms, last_seq) VALUES (?1, 0, 0)",
                [&rec.session],
            )
            .map_err(e)?;
            if rec.history.len() as i64 >= rec.turn {
                return Err("recording history is longer than its turn number".into());
            }
            for (i, (u, a)) in rec.history.iter().enumerate() {
                let t = i as i64 + 1;
                tx.execute(
                    "INSERT INTO turns(session, turn, command_id, text, system_rev, config_rev, status, attempts)
                     VALUES (?1, ?2, ?3, ?4, ?5, ?6, 'done', 1)",
                    rusqlite::params![rec.session, t, format!("replay-h{t}"), u, system.id, config.id],
                )
                .map_err(e)?;
                tx.execute(
                    "INSERT INTO answers(session, turn, attempt, text, reasoning, finish, usage, seq)
                     VALUES (?1, ?2, 1, ?3, '', 'stop', NULL, 0)",
                    rusqlite::params![rec.session, t, a],
                )
                .map_err(e)?;
            }
            tx.execute(
                "INSERT INTO turns(session, turn, command_id, text, system_rev, config_rev, status, attempts)
                 VALUES (?1, ?2, 'replay', ?3, ?4, ?5, 'admitted', ?6)",
                rusqlite::params![rec.session, rec.turn, rec.prompt, system.id, config.id, rec.attempt],
            )
            .map_err(e)?;
            Ok(((), vec![]))
        })
        .await
}

const USAGE: &str = "usage: smiddy replay [--session ID] [--turn N] [--attempt N] [--speed X]
                     [--cut N] [--save FILE] [--keep]
       smiddy replay --from FILE [--speed X] [--cut N] [--keep]

Replays a recorded turn offline: a simulated provider streams the recorded
chunks at their original offsets (--speed 10 is ten times faster) through
the runner into a fresh temporary store. Checks the request digest, the
chunk order and the end state. The recorded home is only read.
--cut N keeps only the first N chunks, to rehearse an abrupt end.
--save FILE writes the recording to a new file (never over an existing one).";

/// `smiddy replay ...`. Exit 0 when the replay matches, 1 when it differs,
/// 2 when the recording cannot be replayed exactly.
pub fn main(args: &[String]) -> Result<i32, String> {
    let mut session = None;
    let mut turn = None;
    let mut attempt = None;
    let mut speed = 1.0;
    let mut cut: Option<usize> = None;
    let mut save: Option<PathBuf> = None;
    let mut from: Option<PathBuf> = None;
    let mut keep = false;
    let mut it = args.iter();
    while let Some(a) = it.next() {
        let mut val = || {
            it.next()
                .cloned()
                .ok_or_else(|| format!("{a} needs a value\n\n{USAGE}"))
        };
        match a.as_str() {
            "--session" => session = Some(val()?),
            "--turn" => turn = Some(val()?.parse().map_err(|_| "--turn needs a number")?),
            "--attempt" => attempt = Some(val()?.parse().map_err(|_| "--attempt needs a number")?),
            "--speed" => speed = val()?.parse().map_err(|_| "--speed needs a number")?,
            "--cut" => cut = Some(val()?.parse().map_err(|_| "--cut needs a number")?),
            "--save" => save = Some(val()?.into()),
            "--from" => from = Some(val()?.into()),
            "--keep" => keep = true,
            "-h" | "--help" => {
                println!("{USAGE}");
                return Ok(0);
            }
            other => return Err(format!("unknown option {}\n\n{USAGE}", show(other))),
        }
    }
    if from.is_some() && save.is_some() {
        return Err("--save works with a recorded home, not with --from".into());
    }
    // Refusals can quote recorded text: shown escaped.
    let inexact = |e: &dyn std::fmt::Display| {
        eprintln!("smiddy: cannot replay exactly: {}", show(&e.to_string()));
        Ok(2)
    };
    let rec = match &from {
        Some(f) => match read_recording(f) {
            Ok(r) => r,
            Err(Refusal::Inexact(e)) => return inexact(&e),
            Err(Refusal::Error(e)) => return Err(e),
        },
        None => {
            let paths = Paths::resolve()?;
            match record(&paths.db, session.as_deref(), turn, attempt) {
                Ok(r) => r,
                Err(Refusal::Inexact(e)) => return inexact(&e),
                Err(Refusal::Error(e)) => return Err(e),
            }
        }
    };
    let mut rec = rec;
    let cut_note = cut.filter(|n| *n < rec.chunks.len()).map(|n| {
        format!("--cut {n} kept only the first {n} chunks, so the stream breaks off there")
    });
    if let Some(n) = cut {
        // The cut recording is what it now is, a stream that breaks off
        // right after its last kept chunk (so a saved cut replays on its
        // own); a cancel or end that came later never happens.
        if n < rec.chunks.len() {
            rec.chunks.truncate(n);
            rec.terminal = "attempt.interrupted".into();
            rec.terminal_o = None;
            rec.provider_id = None;
        }
    }
    if let Err(e) = check(&rec) {
        return match e {
            Refusal::Inexact(e) => inexact(&e),
            Refusal::Error(e) => Err(show(&e)),
        };
    }
    let because = match expected_terminal(&rec, cut) {
        Ok((_, because)) => because,
        Err(e) => return inexact(&e),
    };
    // Everything is checked before anything is written or announced.
    check_speed(&rec, speed)?;
    if let Some(p) = &save {
        save_recording(p, &rec)?;
    }
    if let Some(note) = &cut_note {
        println!("{note}");
    }
    println!(
        "replaying turn {} attempt {} of session {} at {}x, offline (recorded span {} ms)...",
        rec.turn,
        rec.attempt,
        show(&rec.session),
        speed,
        span(&rec)
    );
    let scratch = scratch_dir()?;
    let verdict = run(&rec, speed, cut, &scratch);
    let verdict = match verdict {
        Ok(v) => v,
        Err(e) => {
            let _ = std::fs::remove_dir_all(&scratch);
            return Err(e);
        }
    };
    println!(
        "request digest: {} ({})",
        if verdict.digest_matches {
            "same"
        } else {
            "DIFFERS"
        },
        &verdict.replayed_digest[..verdict.replayed_digest.len().min(16)]
    );
    match verdict.first_difference {
        None => println!("chunk order: same ({} chunks)", verdict.chunks),
        Some(i) => println!(
            "chunk order: DIFFERS at chunk {i} ({} recorded, {} replayed)",
            verdict.chunks, verdict.replayed_chunks
        ),
    }
    let why = because.map(|b| format!(", since {b}")).unwrap_or_default();
    println!(
        "end: {} (recorded {}, expected {}{why})",
        verdict.replayed_terminal,
        show(&verdict.recorded_terminal),
        verdict.expected_terminal,
    );
    println!(
        "timing: recorded span {} ms, replay took {:.0} ms, worst chunk {:.1} ms late",
        verdict.recorded_span_ms, verdict.wall_ms, verdict.max_late_ms
    );
    if verdict.provider_requests != 1 {
        println!(
            "provider: {} requests to the simulated provider (expected 1)",
            verdict.provider_requests
        );
    }
    println!(
        "verdict: {}",
        if verdict.ok() { "match" } else { "MISMATCH" }
    );
    if keep {
        println!("store kept at {}", verdict.store.display());
        // Per-chunk timing, for checking the schedule: scheduled and actual
        // ms from the start of the stream.
        let timings = serde_json::to_string(&verdict.timings).map_err(|e| e.to_string())?;
        std::fs::write(scratch.join("timings.json"), timings)
            .map_err(|e| format!("cannot write the timings: {e}"))?;
    } else {
        let _ = std::fs::remove_dir_all(&scratch);
    }
    Ok(if verdict.ok() { 0 } else { 1 })
}

/// Recorded text shown in the terminal, with every control escaped.
fn show(s: &str) -> String {
    crate::client::inspector::escape_inline(s)
}

/// Read a recording file: a regular file, bounded, parsed strictly.
fn read_recording(f: &Path) -> Result<Recording, Refusal> {
    use std::io::Read;
    let err = |e: &dyn std::fmt::Display| Refusal::Error(format!("cannot read the recording: {e}"));
    // Opened without blocking (a FIFO would wait for a writer), then
    // checked to be a regular file before anything is read.
    use std::os::unix::fs::OpenOptionsExt;
    let file = std::fs::OpenOptions::new()
        .read(true)
        .custom_flags(libc::O_NONBLOCK | libc::O_NOFOLLOW)
        .open(f)
        .map_err(|e| err(&e))?;
    let meta = file.metadata().map_err(|e| err(&e))?;
    if !meta.is_file() {
        return Err(Refusal::Error("the recording is not a regular file".into()));
    }
    let mut text = String::new();
    file.take(MAX_RECORDING_BYTES + 1)
        .read_to_string(&mut text)
        .map_err(|e| err(&e))?;
    if text.len() as u64 > MAX_RECORDING_BYTES {
        return Err(Refusal::Error("the recording is too large".into()));
    }
    let v: Value = serde_json::from_str(&text)
        .map_err(|_| Refusal::Error("the file is not a smiddy recording".into()))?;
    if v["format"] != FORMAT {
        return Err(Refusal::Error("the file is not a smiddy recording".into()));
    }
    if v["version"] != json!(FORMAT_VERSION) {
        return Err(Refusal::Inexact(format!(
            "unsupported recording version {}; this build replays version {FORMAT_VERSION}",
            show(&v["version"].to_string())
        )));
    }
    serde_json::from_value::<Recording>(v).map_err(|e| {
        Refusal::Inexact(format!(
            "the recording is malformed: {}",
            show(&e.to_string())
        ))
    })
}

/// Write a recording to a new owner-only file in an existing directory,
/// never over or through an existing path.
fn save_recording(p: &Path, rec: &Recording) -> Result<(), String> {
    use std::io::Write;
    use std::os::unix::fs::OpenOptionsExt;
    let text = serde_json::to_string_pretty(rec).map_err(|e| e.to_string())?;
    let mut f = std::fs::OpenOptions::new()
        .write(true)
        .create_new(true)
        .mode(0o600)
        .custom_flags(libc::O_NOFOLLOW)
        .open(p)
        .map_err(|e| match e.kind() {
            std::io::ErrorKind::AlreadyExists => format!(
                "{} already exists; --save writes only a new file",
                p.display()
            ),
            _ => format!("cannot create {}: {e}", p.display()),
        })?;
    f.write_all(text.as_bytes())
        .and_then(|_| f.sync_all())
        .map_err(|e| format!("cannot write {}: {e}", p.display()))
}

/// A private scratch home under /tmp, short enough for the socket limit.
/// `SMIDDY_REPLAY_SCRATCH` names a parent directory instead (for tests).
fn scratch_dir() -> Result<PathBuf, String> {
    use std::os::unix::fs::DirBuilderExt;
    let parent = std::env::var_os("SMIDDY_REPLAY_SCRATCH")
        .map(PathBuf::from)
        .unwrap_or_else(|| PathBuf::from("/tmp"));
    for _ in 0..20 {
        let id = crate::ids::new_id("r");
        let p = parent.join(format!("smiddy-replay-{}", &id[..id.len().min(24)]));
        match std::fs::DirBuilder::new().mode(0o700).create(&p) {
            Ok(()) => return Ok(p),
            Err(e) if e.kind() == std::io::ErrorKind::AlreadyExists => continue,
            Err(e) => return Err(format!("cannot create a scratch directory: {e}")),
        }
    }
    Err("cannot create a scratch directory for the replay store".into())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn rec(chunks: Vec<Value>) -> Recording {
        Recording {
            format: FORMAT.into(),
            version: FORMAT_VERSION,
            event_version: EVENT_VERSION,
            session: "s-1".into(),
            turn: 1,
            attempt: 1,
            request_digest: "0".repeat(64),
            system: String::new(),
            config: r#"{"provider":"p","providers":{"p":{"base_url":"http://x","model":"m","credential":{"env":"K"}}}}"#.into(),
            history: vec![],
            prompt: String::new(),
            terminal: "attempt.settled".into(),
            terminal_o: None,
            provider_id: None,
            chunks,
        }
    }

    #[test]
    fn malformed_or_unknown_recorded_data_is_refused() {
        let ok = rec(vec![json!({"o": 0, "k": "text", "t": "hi"})]);
        assert!(check(&ok).is_ok());
        let bad = [
            json!({"o": 0, "k": "mystery", "t": "x"}),
            json!({"o": 0, "k": "text"}),
            json!({"o": -1, "k": "text", "t": "x"}),
            json!({"o": 0, "k": "text", "t": "x", "redacted": true}),
            json!({"o": 0, "k": "text", "t": "x".repeat(crate::session::CHUNK_TEXT_MAX + 1)}),
            json!("text"),
        ];
        for b in bad {
            assert!(
                matches!(check(&rec(vec![b.clone()])), Err(Refusal::Inexact(_))),
                "{b}"
            );
        }
        let mut long_id = ok.clone();
        long_id.provider_id = Some("x".repeat(257));
        assert!(check(&long_id).is_err());
        let mut bad_session = ok.clone();
        bad_session.session = "s\u{1b}[2J".into();
        assert!(check(&bad_session).is_err());
        let mut bad_end = ok.clone();
        bad_end.terminal = "attempt.exploded".into();
        assert!(check(&bad_end).is_err());
        let backwards = rec(vec![
            json!({"o": 5, "k": "text", "t": "a"}),
            json!({"o": 4, "k": "text", "t": "b"}),
        ]);
        assert!(check(&backwards).is_err());
    }

    #[test]
    fn tiny_speeds_are_refused_without_panicking() {
        let r = rec(vec![json!({"o": 1000, "k": "text", "t": "a"})]);
        for s in [1e-300, 0.0, -1.0, f64::NAN, f64::INFINITY] {
            assert!(check_speed(&r, s).is_err(), "{s}");
        }
        assert!(check_speed(&r, 1.0).is_ok());
    }

    fn settled(text: &str, finish: bool, done: bool) -> Vec<Value> {
        let mut c = vec![json!({"o": 0, "k": "text", "t": text})];
        if finish {
            c.push(json!({"o": 1, "k": "finish", "t": "stop"}));
        }
        if done {
            c.push(json!({"o": 2, "k": "done"}));
        }
        c
    }

    #[test]
    fn expected_ends_follow_what_the_chunks_decode_to() {
        let mut r = rec(settled("hi", true, true));
        assert_eq!(
            expected_terminal(&r, None).unwrap(),
            ("attempt.settled".into(), None)
        );
        r.terminal = "attempt.cancelled".into();
        assert_eq!(expected_terminal(&r, None).unwrap().0, "attempt.cancelled");
        // Interrupted after [DONE] (the daemon stopped while draining):
        // interrupted again, not settled.
        r.terminal = "attempt.interrupted".into();
        assert_eq!(
            expected_terminal(&r, None).unwrap().0,
            "attempt.interrupted"
        );
        assert_eq!(ending(&r), Ending::Break(2));
        // A reproducible failure: [DONE] without a finish reason fails
        // again, rather than being expected to break off.
        let mut f = rec(settled("hi", false, true));
        f.terminal = "attempt.failed".into();
        assert_eq!(
            expected_terminal(&f, None).unwrap(),
            ("attempt.failed".into(), None)
        );
        // A failure whose provider message was not recorded breaks off.
        let mut g = rec(settled("hi", false, false));
        g.terminal = "attempt.failed".into();
        let (t, why) = expected_terminal(&g, None).unwrap();
        assert_eq!(t, "attempt.interrupted");
        assert!(why.unwrap().contains("cause is not part of the recording"));
        // A recorded settle its chunks cannot produce is refused...
        let mut bad = rec(settled("hi", false, false));
        bad.terminal = "attempt.settled".into();
        assert!(matches!(
            expected_terminal(&bad, None),
            Err(Refusal::Inexact(_))
        ));
        // ...unless the user cut it, which is said.
        let (t, why) = expected_terminal(&bad, Some(1)).unwrap();
        assert_eq!(t, "attempt.interrupted");
        assert!(why.unwrap().contains("--cut 1"));
    }

    #[test]
    fn a_recorded_config_is_checked_and_its_error_escaped() {
        let mut r = rec(vec![json!({"o": 0, "k": "text", "t": "hi"})]);
        r.config = json!({"provider": "\u{1b}]0;x\u{7}", "providers": {}}).to_string();
        let Err(Refusal::Inexact(e)) = check(&r) else {
            panic!("accepted")
        };
        assert!(
            e.contains("recorded config") && !e.contains('\u{1b}'),
            "{e:?}"
        );
    }

    #[test]
    fn recorded_limits_are_the_live_ones() {
        let ok = |c: Value| check(&rec(vec![c])).is_ok();
        // A tool id of 257 bytes and an array usage are accepted live.
        assert!(ok(
            json!({"o": 0, "k": "tool_call", "index": 0, "id": "i".repeat(257), "name": "n", "t": ""})
        ));
        assert!(ok(json!({"o": 0, "k": "usage", "usage": [1, 2]})));
        // The combined id and name limit, and usage depth, still hold.
        let max = crate::session::FIELD_MAX;
        assert!(!ok(
            json!({"o": 0, "k": "tool_call", "index": 0, "id": "i".repeat(max), "name": "n", "t": ""})
        ));
        let mut deep = json!(1);
        for _ in 0..12 {
            deep = json!([deep]);
        }
        assert!(!ok(json!({"o": 0, "k": "usage", "usage": deep})));
    }

    fn frame(seq: i64, data: Value) -> Event {
        Event {
            seq,
            v: EVENT_VERSION,
            kind: "stream.frame".into(),
            ts: 0,
            session: "s-1".into(),
            turn: Some(1),
            step: Some(1),
            attempt: Some(1),
            offset_ms: Some(0),
            data,
        }
    }

    #[test]
    fn frames_that_lost_content_are_refused() {
        let good = json!({"chunks": [{"o": 0, "k": "text", "t": "ab"}], "text_start": 0, "text_end": 2, "closed_o": 1});
        let mut at = 0;
        assert!(frame_chunks(&frame(1, good), &mut at).is_ok());
        assert_eq!(at, 2);
        for bad in [
            json!({"chunks": [], "text_start": 2, "text_end": 2, "closed_o": 1}),
            json!({"chunks": [], "omitted": true, "text_start": 2, "text_end": 2}),
            json!({"chunks": [{"o": 0, "k": "text", "t": "c"}], "text_start": 2, "text_end": 2}),
            json!({"chunks": [{"o": 0, "k": "text", "t": "c"}], "text_start": 5, "text_end": 6}),
            json!({"chunks": [{"o": 0, "k": "text", "t": "c"}]}),
        ] {
            let mut at = 2;
            assert!(
                matches!(
                    frame_chunks(&frame(2, bad.clone()), &mut at),
                    Err(Refusal::Inexact(_))
                ),
                "{bad}"
            );
        }
    }
}
