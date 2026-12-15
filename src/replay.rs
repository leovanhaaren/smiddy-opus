//! Offline replay of a recorded turn through the real runner.
//!
//! A recording holds what the runner needs to rebuild the same request
//! (pinned system prompt and config, earlier settled turns, the prompt) and
//! the recorded stream chunks with their offsets. Replay seeds a fresh,
//! temporary store with those inputs, runs the attempt through
//! `session::run_attempt` with a simulated provider that re-encodes the
//! chunks as SSE at their original offsets (or faster), and compares the
//! effective request digest, the normalized chunk order and the terminal
//! state. Nothing touches the network or the recorded home.

use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::atomic::AtomicBool;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use crate::config::Revision;
use crate::daemon::{Daemon, Route};
use crate::paths::Paths;
use crate::providers::request_digest;
use crate::store::{row_to_event, Event, Store, EVENT_COLUMNS, EVENT_VERSION};

pub const FORMAT: &str = "smiddy.recording";
pub const FORMAT_VERSION: u32 = 1;

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq)]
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
    /// The recorded terminal kind, e.g. `attempt.settled`.
    pub terminal: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub provider_id: Option<String>,
    /// Recorded chunks in address order, each with its offset `o`.
    pub chunks: Vec<Value>,
}

/// Extract a recording of one attempt from an event log, read-only.
pub fn record(
    db: &Path,
    session: Option<&str>,
    turn: Option<i64>,
    attempt: Option<i64>,
) -> Result<Recording, String> {
    let c = rusqlite::Connection::open_with_flags(
        db,
        rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY | rusqlite::OpenFlags::SQLITE_OPEN_NO_MUTEX,
    )
    .map_err(|e| format!("cannot open {}: {e}", db.display()))?;
    let q = |e: rusqlite::Error| format!("cannot read the event log: {e}");
    let session: String = match session {
        Some(s) => s.to_string(),
        None => c
            .query_row(
                "SELECT id FROM sessions ORDER BY last_seq DESC, created_ms DESC LIMIT 1",
                [],
                |r| r.get(0),
            )
            .map_err(|_| "no session recorded".to_string())?,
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
            .ok_or_else(|| format!("session {session} has no turns"))?,
    };
    let (prompt, system_rev, config_rev, attempts): (String, String, String, i64) = c
        .query_row(
            "SELECT text, system_rev, config_rev, attempts FROM turns WHERE session = ?1 AND turn = ?2",
            rusqlite::params![session, turn],
            |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?)),
        )
        .map_err(|_| format!("no turn {turn} in session {session}"))?;
    let attempt = attempt.unwrap_or(attempts);
    let rev = |id: &str| -> Result<String, String> {
        c.query_row("SELECT content FROM revisions WHERE id = ?1", [id], |r| {
            r.get(0)
        })
        .map_err(|_| format!("redaction gap: pinned input {id} is not retained"))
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
        return Err(format!(
            "unsupported event version {} at #{}; this build reads version {EVENT_VERSION}",
            e.v, e.seq
        ));
    }
    let started = events
        .iter()
        .find(|e| e.kind == "attempt.started")
        .ok_or_else(|| format!("attempt {turn}.{attempt} never started; nothing to replay"))?;
    let digest = started.data["request_digest"]
        .as_str()
        .ok_or("the recorded attempt has no request digest")?
        .to_string();
    let mut chunks = Vec::new();
    for e in events.iter().filter(|e| e.kind == "stream.frame") {
        chunks.extend(e.data["chunks"].as_array().cloned().unwrap_or_default());
    }
    let end = events.iter().rev().find(|e| {
        matches!(
            e.kind.as_str(),
            "attempt.settled" | "attempt.failed" | "attempt.cancelled" | "attempt.interrupted"
        )
    });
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
        provider_id: end.and_then(|e| e.data["provider_id"].as_str().map(str::to_string)),
        chunks,
    })
}

/// Refuse recordings that cannot be replayed exactly.
pub fn check(rec: &Recording) -> Result<(), String> {
    if rec.format != FORMAT {
        return Err(format!("not a smiddy recording (format {:?})", rec.format));
    }
    if rec.version != FORMAT_VERSION {
        return Err(format!(
            "unsupported recording version {}; this build replays version {FORMAT_VERSION}",
            rec.version
        ));
    }
    if rec.event_version != EVENT_VERSION {
        return Err(format!(
            "unsupported event version {}; this build replays version {EVENT_VERSION}",
            rec.event_version
        ));
    }
    for (i, c) in rec.chunks.iter().enumerate() {
        if c.get("redacted").is_some() || c.get("omitted").is_some() {
            return Err(format!(
                "redaction gap at chunk {i}: its content was not retained, so exact replay is impossible"
            ));
        }
        if !c["o"].is_i64() || !c["k"].is_string() {
            return Err(format!("chunk {i} has no offset or kind"));
        }
    }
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

/// Re-encode recorded chunks as the SSE pieces a Chat Completions stream
/// would carry, one piece per chunk.
fn encode(chunks: &[Value], provider_id: Option<&str>) -> Vec<(i64, Vec<u8>)> {
    let id = provider_id.unwrap_or("gen-replay");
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
    chunks
        .iter()
        .map(|c| {
            let o = c["o"].as_i64().unwrap_or(0);
            let t = c["t"].clone();
            let bytes = match c["k"].as_str().unwrap_or("") {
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
                "comment" => format!(": {}\n\n", t.as_str().unwrap_or("")).into_bytes(),
                "done" => b"data: [DONE]\n\n".to_vec(),
                _ => Vec::new(),
            };
            (o, bytes)
        })
        .collect()
}

/// The simulated provider: one recorded stream, served at its offsets
/// divided by `speed`.
/// One SSE piece and the offset in ms at which it is due.
type Piece = (i64, Vec<u8>);

pub struct SimProvider {
    pieces: Mutex<Option<Vec<Piece>>>,
    speed: f64,
    pub observed_digest: Mutex<Option<String>>,
    /// (scheduled ms, actual ms) per piece, from the start of the stream.
    pub timings: Arc<Mutex<Vec<(f64, f64)>>>,
}

impl SimProvider {
    pub fn new(rec: &Recording, speed: f64) -> SimProvider {
        SimProvider {
            pieces: Mutex::new(Some(encode(&rec.chunks, rec.provider_id.as_deref()))),
            speed,
            observed_digest: Mutex::new(None),
            timings: Arc::default(),
        }
    }

    pub fn take(&self, body: &Value) -> Result<SimStream, String> {
        *self.observed_digest.lock().unwrap() = Some(request_digest(body));
        let pieces = self
            .pieces
            .lock()
            .unwrap()
            .take()
            .ok_or("the recording was already replayed")?;
        Ok(SimStream {
            pieces: pieces.into_iter().peekable(),
            started: Instant::now(),
            speed: self.speed,
            timings: self.timings.clone(),
        })
    }
}

pub struct SimStream {
    pieces: std::iter::Peekable<std::vec::IntoIter<Piece>>,
    started: Instant,
    speed: f64,
    timings: Arc<Mutex<Vec<(f64, f64)>>>,
}

impl SimStream {
    /// Cancel-safe: the runner drops this future when its frame timer fires
    /// first, so a piece is taken only after its due time has passed.
    pub async fn next(&mut self) -> Option<Vec<u8>> {
        let o = self.pieces.peek()?.0;
        let due = Duration::from_secs_f64((o.max(0) as f64 / self.speed) / 1000.0);
        tokio::time::sleep_until((self.started + due).into()).await;
        let (_, bytes) = self.pieces.next()?;
        let actual = self.started.elapsed().as_secs_f64() * 1000.0;
        self.timings
            .lock()
            .unwrap()
            .push((due.as_secs_f64() * 1000.0, actual));
        Some(bytes)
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
    pub replayed_terminal: String,
    pub chunks: usize,
    pub replayed_chunks: usize,
    pub speed: f64,
    pub recorded_span_ms: i64,
    pub wall_ms: f64,
    /// Worst delay of a piece past its scheduled time: harness overhead.
    pub max_late_ms: f64,
    pub store: PathBuf,
}

impl Verdict {
    pub fn ok(&self) -> bool {
        self.digest_matches
            && self.order_matches
            && self.replayed_terminal == self.expected_terminal
    }
}

/// What the replay must end in: a recording that never reached `[DONE]`
/// cannot settle, whatever was recorded.
pub fn expected_terminal(rec: &Recording) -> String {
    let complete = rec.chunks.iter().any(|c| c["k"] == "done");
    if rec.terminal == "attempt.settled" && complete {
        "attempt.settled".into()
    } else {
        "attempt.interrupted".into()
    }
}

/// Run one recording through the runner in a fresh store under `scratch`.
pub fn run(rec: &Recording, speed: f64, scratch: &Path) -> Result<Verdict, String> {
    check(rec)?;
    if !(speed > 0.0 && speed.is_finite()) {
        return Err("speed must be a positive number".into());
    }
    let paths = Paths::at(scratch.to_path_buf());
    paths.prepare()?;
    let store = Store::open(&paths.db)?;
    let sim = Arc::new(SimProvider::new(rec, speed));
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .map_err(|e| e.to_string())?;
    let d = rt.block_on(async {
        let d = Arc::new(Daemon {
            http: crate::providers::http_client()?,
            paths: paths.clone(),
            store,
            running: Mutex::new(HashMap::new()),
            stopping: AtomicBool::new(false),
            stop_signal: tokio::sync::Notify::new(),
            route: Route::Simulated(sim.clone()),
        });
        seed(&d, rec).await?;
        let started = Instant::now();
        let (_tx, rx) = tokio::sync::watch::channel(false);
        crate::session::run_attempt(&d, &rec.session, rec.turn, rec.attempt, rx).await;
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
        .rev()
        .find(|e| e.kind.starts_with("attempt.") && e.kind != "attempt.started")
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
    let max_late_ms = sim
        .timings
        .lock()
        .unwrap()
        .iter()
        .map(|(due, at)| at - due)
        .fold(0.0, f64::max);
    Ok(Verdict {
        digest_matches: replayed_digest == rec.request_digest,
        recorded_digest: rec.request_digest.clone(),
        replayed_digest,
        order_matches: first_difference.is_none(),
        first_difference,
        recorded_terminal: rec.terminal.clone(),
        expected_terminal: expected_terminal(rec),
        replayed_terminal: terminal,
        chunks: rec.chunks.len(),
        replayed_chunks: chunks.len(),
        speed,
        recorded_span_ms: rec
            .chunks
            .iter()
            .filter_map(|c| c["o"].as_i64())
            .max()
            .unwrap_or(0),
        wall_ms: wall.as_secs_f64() * 1000.0,
        max_late_ms,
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
            // The replayed turn keeps its number when history is contiguous.
            let turn = rec.turn.max(rec.history.len() as i64 + 1);
            if turn != rec.turn {
                return Err("recording history is longer than its turn number".into());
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
chunk order and the terminal state. The recorded home is only read.
--cut N keeps only the first N chunks, to rehearse an abrupt end.";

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
            other => return Err(format!("unknown option {other}\n\n{USAGE}")),
        }
    }
    let rec = match &from {
        Some(f) => {
            let text = std::fs::read_to_string(f)
                .map_err(|e| format!("cannot read {}: {e}", f.display()))?;
            let v: Value = serde_json::from_str(&text)
                .map_err(|e| format!("{} is not a recording: {e}", f.display()))?;
            if v["format"] == FORMAT && v["version"] != json!(FORMAT_VERSION) {
                eprintln!(
                    "smiddy: cannot replay exactly: unsupported recording version {}",
                    v["version"]
                );
                return Ok(2);
            }
            serde_json::from_value::<Recording>(v)
                .map_err(|e| format!("{} is not a recording: {e}", f.display()))?
        }
        None => {
            let paths = Paths::resolve()?;
            match record(&paths.db, session.as_deref(), turn, attempt) {
                Ok(r) => r,
                Err(e) if e.starts_with("redaction gap") || e.starts_with("unsupported") => {
                    eprintln!("smiddy: cannot replay exactly: {e}");
                    return Ok(2);
                }
                Err(e) => return Err(e),
            }
        }
    };
    let mut rec = rec;
    if let Some(n) = cut {
        rec.chunks.truncate(n);
    }
    if let Some(p) = &save {
        let text = serde_json::to_string_pretty(&rec).map_err(|e| e.to_string())?;
        std::fs::write(p, text).map_err(|e| format!("cannot write {}: {e}", p.display()))?;
    }
    if let Err(e) = check(&rec) {
        eprintln!("smiddy: cannot replay exactly: {e}");
        return Ok(2);
    }
    let scratch = scratch_dir()?;
    let verdict = run(&rec, speed, &scratch);
    let verdict = match verdict {
        Ok(v) => v,
        Err(e) => {
            let _ = std::fs::remove_dir_all(&scratch);
            return Err(e);
        }
    };
    println!(
        "replay of {} turn {} attempt {} at {}x, offline",
        rec.session, rec.turn, rec.attempt, verdict.speed
    );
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
    let why = if verdict.expected_terminal == "attempt.interrupted"
        && verdict.recorded_terminal == "attempt.settled"
    {
        " (the recording ends before [DONE])"
    } else {
        ""
    };
    println!(
        "terminal: {} (recorded {}, expected {}{why})",
        verdict.replayed_terminal, verdict.recorded_terminal, verdict.expected_terminal
    );
    println!(
        "timing: recorded span {} ms, replay took {:.0} ms, worst piece {:.1} ms late",
        verdict.recorded_span_ms, verdict.wall_ms, verdict.max_late_ms
    );
    println!(
        "verdict: {}",
        if verdict.ok() { "match" } else { "MISMATCH" }
    );
    if keep {
        println!("store kept at {}", verdict.store.display());
    } else {
        let _ = std::fs::remove_dir_all(&scratch);
    }
    Ok(if verdict.ok() { 0 } else { 1 })
}

/// A private scratch home under /tmp, short enough for the socket limit.
fn scratch_dir() -> Result<PathBuf, String> {
    use std::os::unix::fs::DirBuilderExt;
    for _ in 0..20 {
        let id = crate::ids::new_id("r");
        let p = PathBuf::from("/tmp").join(format!("smiddy-replay-{}", &id[..id.len().min(24)]));
        if std::fs::DirBuilder::new().mode(0o700).create(&p).is_ok() {
            return Ok(p);
        }
    }
    Err("cannot create a scratch directory for the replay store".into())
}
