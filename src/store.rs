//! Append-only SQLite event log with a dedicated writer thread.
//!
//! All writes go through one thread that owns the write connection, takes
//! jobs from a bounded queue, commits them (several jobs may share one
//! transaction) and only then publishes the new events as change hints.
//! Readers use separate connections; WAL keeps them consistent.

use rusqlite::{params, Connection, OptionalExtension, Transaction};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use tokio::sync::{broadcast, mpsc, oneshot};

use crate::ids::now_ms;
use crate::protocol::{TurnSummary, WatchFilter};

pub const SCHEMA_VERSION: i64 = 1;
pub const EVENT_VERSION: u32 = 1;
const QUEUE: usize = 256;
const MAX_JOBS_PER_TX: usize = 64;

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq)]
pub struct Event {
    pub seq: i64,
    pub v: u32,
    pub kind: String,
    pub ts: i64,
    pub session: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub turn: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub step: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub attempt: Option<i64>,
    /// Milliseconds since the attempt started, for attempt-scoped events.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub offset_ms: Option<i64>,
    pub data: Value,
}

#[derive(Clone, Debug, Default)]
pub struct NewEvent {
    pub kind: &'static str,
    pub session: String,
    pub turn: Option<i64>,
    pub step: Option<i64>,
    pub attempt: Option<i64>,
    pub offset_ms: Option<i64>,
    pub data: Value,
}

pub type JobResult = Result<Vec<Event>, String>;
type RunFn = Box<dyn FnOnce(&Transaction) -> JobResult + Send>;
type DoneFn = Box<dyn FnOnce(Result<(), String>) + Send>;

struct Job {
    run: RunFn,
    done: DoneFn,
}

#[derive(Clone)]
pub struct Store {
    jobs: mpsc::Sender<Job>,
    hints: broadcast::Sender<Event>,
    readers: Arc<Mutex<Vec<Connection>>>,
    path: PathBuf,
    faulted: Arc<AtomicBool>,
}

fn open(path: &Path) -> rusqlite::Result<Connection> {
    let conn = Connection::open(path)?;
    conn.busy_timeout(std::time::Duration::from_secs(5))?;
    conn.pragma_update(None, "journal_mode", "WAL")?;
    conn.pragma_update(None, "synchronous", "FULL")?;
    conn.pragma_update(None, "foreign_keys", "ON")?;
    Ok(conn)
}

fn migrate(conn: &Connection) -> rusqlite::Result<()> {
    conn.execute_batch(
        "CREATE TABLE IF NOT EXISTS meta (key TEXT PRIMARY KEY, value TEXT NOT NULL);
         CREATE TABLE IF NOT EXISTS events (
             seq INTEGER PRIMARY KEY AUTOINCREMENT,
             v INTEGER NOT NULL,
             kind TEXT NOT NULL,
             ts INTEGER NOT NULL,
             session TEXT NOT NULL,
             turn INTEGER,
             step INTEGER,
             attempt INTEGER,
             offset_ms INTEGER,
             data TEXT NOT NULL
         );
         CREATE INDEX IF NOT EXISTS events_session_seq ON events(session, seq);
         CREATE INDEX IF NOT EXISTS events_session_turn_seq ON events(session, turn, seq);
         CREATE TRIGGER IF NOT EXISTS events_no_update BEFORE UPDATE ON events
             BEGIN SELECT RAISE(ABORT, 'events are append-only'); END;
         CREATE TRIGGER IF NOT EXISTS events_no_delete BEFORE DELETE ON events
             BEGIN SELECT RAISE(ABORT, 'events are append-only'); END;
         CREATE TABLE IF NOT EXISTS sessions (
             id TEXT PRIMARY KEY,
             created_ms INTEGER NOT NULL,
             last_seq INTEGER NOT NULL
         );
         CREATE TABLE IF NOT EXISTS revisions (
             id TEXT PRIMARY KEY,
             kind TEXT NOT NULL,
             content TEXT NOT NULL,
             first_seen_ms INTEGER NOT NULL
         );
         CREATE TABLE IF NOT EXISTS admissions (
             command_id TEXT PRIMARY KEY,
             digest TEXT NOT NULL,
             session TEXT NOT NULL,
             turn INTEGER NOT NULL,
             attempt INTEGER NOT NULL,
             seq INTEGER NOT NULL
         );
         CREATE TABLE IF NOT EXISTS turns (
             session TEXT NOT NULL,
             turn INTEGER NOT NULL,
             command_id TEXT NOT NULL,
             text TEXT NOT NULL,
             system_rev TEXT NOT NULL,
             config_rev TEXT NOT NULL,
             status TEXT NOT NULL,
             attempts INTEGER NOT NULL,
             PRIMARY KEY (session, turn)
         );
         CREATE TABLE IF NOT EXISTS answers (
             session TEXT NOT NULL,
             turn INTEGER NOT NULL,
             attempt INTEGER NOT NULL,
             text TEXT NOT NULL,
             reasoning TEXT NOT NULL,
             finish TEXT NOT NULL,
             usage TEXT,
             seq INTEGER NOT NULL,
             PRIMARY KEY (session, turn, attempt)
         );",
    )?;
    let found: Option<String> = conn
        .query_row(
            "SELECT value FROM meta WHERE key='schema_version'",
            [],
            |r| r.get(0),
        )
        .optional()?;
    match found {
        None => {
            conn.execute(
                "INSERT INTO meta(key, value) VALUES ('schema_version', ?1)",
                [SCHEMA_VERSION.to_string()],
            )?;
        }
        Some(v) if v == SCHEMA_VERSION.to_string() => {}
        Some(v) => {
            return Err(rusqlite::Error::InvalidParameterName(format!(
            "database schema version {v} is not supported by this build (expects {SCHEMA_VERSION})"
        )))
        }
    }
    Ok(())
}

/// Append an event inside a writer transaction and return it with its seq.
pub fn append(tx: &Transaction, e: NewEvent) -> rusqlite::Result<Event> {
    let ts = now_ms();
    let data = serde_json::to_string(&e.data).expect("event data serializes");
    tx.execute(
        "INSERT INTO events(v, kind, ts, session, turn, step, attempt, offset_ms, data)
         VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9)",
        params![
            EVENT_VERSION,
            e.kind,
            ts,
            e.session,
            e.turn,
            e.step,
            e.attempt,
            e.offset_ms,
            data
        ],
    )?;
    let seq = tx.last_insert_rowid();
    tx.execute(
        "UPDATE sessions SET last_seq = ?1 WHERE id = ?2",
        params![seq, e.session],
    )?;
    Ok(Event {
        seq,
        v: EVENT_VERSION,
        kind: e.kind.to_string(),
        ts,
        session: e.session,
        turn: e.turn,
        step: e.step,
        attempt: e.attempt,
        offset_ms: e.offset_ms,
        data: e.data,
    })
}

pub fn row_to_event(r: &rusqlite::Row) -> rusqlite::Result<Event> {
    let data: String = r.get(9)?;
    Ok(Event {
        seq: r.get(0)?,
        v: r.get(1)?,
        kind: r.get(2)?,
        ts: r.get(3)?,
        session: r.get(4)?,
        turn: r.get(5)?,
        step: r.get(6)?,
        attempt: r.get(7)?,
        offset_ms: r.get(8)?,
        data: serde_json::from_str(&data).unwrap_or(Value::Null),
    })
}

pub const EVENT_COLUMNS: &str = "seq, v, kind, ts, session, turn, step, attempt, offset_ms, data";

impl Store {
    pub fn open(path: &Path) -> Result<Store, String> {
        let conn = open(path).map_err(|e| format!("cannot open event log: {e}"))?;
        migrate(&conn).map_err(|e| format!("cannot prepare event log: {e}"))?;
        restrict(path);
        let (jobs, rx) = mpsc::channel::<Job>(QUEUE);
        let (hints, _) = broadcast::channel(1024);
        let faulted = Arc::new(AtomicBool::new(false));
        let writer_hints = hints.clone();
        let writer_fault = faulted.clone();
        let wal = path.with_extension("sqlite-wal");
        std::thread::Builder::new()
            .name("smiddy-writer".into())
            .spawn(move || writer_loop(conn, rx, writer_hints, writer_fault, wal))
            .map_err(|e| format!("cannot start writer thread: {e}"))?;
        Ok(Store {
            jobs,
            hints,
            readers: Arc::new(Mutex::new(Vec::new())),
            path: path.to_path_buf(),
            faulted,
        })
    }

    pub fn faulted(&self) -> bool {
        self.faulted.load(Ordering::SeqCst)
    }

    pub fn subscribe(&self) -> broadcast::Receiver<Event> {
        self.hints.subscribe()
    }

    /// Run `f` in a writer transaction. Resolves after commit and publish.
    pub async fn write<T, F>(&self, f: F) -> Result<T, String>
    where
        T: Send + 'static,
        F: FnOnce(&Transaction) -> Result<(T, Vec<Event>), String> + Send + 'static,
    {
        let slot: Arc<Mutex<Option<T>>> = Arc::new(Mutex::new(None));
        let run_slot = slot.clone();
        let (tx, rx) = oneshot::channel();
        let job = Job {
            run: Box::new(move |t| {
                let (value, events) = f(t)?;
                *run_slot.lock().unwrap() = Some(value);
                Ok(events)
            }),
            done: Box::new(move |r| {
                let _ = tx.send(r);
            }),
        };
        // Backpressure: a full queue suspends the producer, never the editor.
        self.jobs
            .send(job)
            .await
            .map_err(|_| "event writer stopped".to_string())?;
        rx.await.map_err(|_| "event writer stopped".to_string())??;
        let value = slot.lock().unwrap().take();
        value.ok_or_else(|| "write produced no value".to_string())
    }

    /// Run `f` on a pooled read connection off the async threads.
    pub async fn read<T, F>(&self, f: F) -> Result<T, String>
    where
        T: Send + 'static,
        F: FnOnce(&Connection) -> rusqlite::Result<T> + Send + 'static,
    {
        let readers = self.readers.clone();
        let path = self.path.clone();
        tokio::task::spawn_blocking(move || {
            let conn = match readers.lock().unwrap().pop() {
                Some(c) => c,
                None => open(&path).map_err(|e| format!("cannot open reader: {e}"))?,
            };
            let out = f(&conn).map_err(|e| format!("read failed: {e}"));
            let mut pool = readers.lock().unwrap();
            if pool.len() < 4 {
                pool.push(conn);
            }
            out
        })
        .await
        .map_err(|e| format!("reader task failed: {e}"))?
    }

    pub async fn events_after(
        &self,
        session: String,
        after: i64,
        limit: u32,
    ) -> Result<Vec<Event>, String> {
        self.read(move |c| {
            let mut stmt = c.prepare_cached(&format!(
                "SELECT {EVENT_COLUMNS} FROM events WHERE session = ?1 AND seq > ?2 ORDER BY seq LIMIT ?3"
            ))?;
            let rows = stmt.query_map(params![session, after, limit], row_to_event)?;
            rows.collect()
        })
        .await
    }

    /// The next page of a watch through its filter.
    pub async fn watch_page(
        &self,
        session: String,
        after: i64,
        limit: u32,
        filter: WatchFilter,
    ) -> Result<Vec<Event>, String> {
        if filter == WatchFilter::All {
            return self.events_after(session, after, limit).await;
        }
        self.read(move |c| {
            let mut stmt = c.prepare_cached(&format!(
                "SELECT {EVENT_COLUMNS} FROM events WHERE session = ?1 AND seq > ?2
                   AND kind <> 'stream.frame' ORDER BY seq LIMIT ?3"
            ))?;
            let rows = stmt.query_map(params![session, after, limit], row_to_event)?;
            rows.collect()
        })
        .await
    }

    /// One Inspector trace page: committed events of one turn after `after`.
    pub async fn trace(
        &self,
        session: String,
        turn: i64,
        after: i64,
        limit: u32,
    ) -> Result<Vec<Event>, String> {
        self.read(move |c| trace_page(c, &session, turn, after, limit))
            .await
    }

    /// Turn summaries and the high-water seq they are consistent with, read
    /// in one transaction so no commit falls between them.
    pub async fn snapshot(&self, session: String) -> Result<(i64, Vec<TurnSummary>), String> {
        self.read(move |c| {
            c.execute_batch("BEGIN")?;
            let out = snapshot_in(c, &session);
            // End the read transaction on every path: the connection goes
            // back to the pool.
            let end = c.execute_batch(if out.is_ok() { "COMMIT" } else { "ROLLBACK" });
            let out = out?;
            end?;
            Ok(out)
        })
        .await
    }

    pub async fn high_water(&self) -> Result<i64, String> {
        self.read(|c| c.query_row("SELECT COALESCE(MAX(seq), 0) FROM events", [], |r| r.get(0)))
            .await
    }
}

pub fn trace_page(
    c: &Connection,
    session: &str,
    turn: i64,
    after: i64,
    limit: u32,
) -> rusqlite::Result<Vec<Event>> {
    let mut stmt = c.prepare_cached(&format!(
        "SELECT {EVENT_COLUMNS} FROM events WHERE session = ?1 AND turn = ?2 AND seq > ?3 ORDER BY seq LIMIT ?4"
    ))?;
    let rows = stmt.query_map(params![session, turn, after, limit], row_to_event)?;
    rows.collect()
}

fn snapshot_in(c: &Connection, session: &str) -> rusqlite::Result<(i64, Vec<TurnSummary>)> {
    let high_water: i64 =
        c.query_row("SELECT COALESCE(MAX(seq), 0) FROM events", [], |r| r.get(0))?;
    let mut stmt = c.prepare_cached(
        "SELECT t.turn, t.text, t.attempts, t.status, a.text, a.reasoning
         FROM turns t LEFT JOIN answers a
           ON a.session = t.session AND a.turn = t.turn AND a.attempt = t.attempts
         WHERE t.session = ?1 ORDER BY t.turn",
    )?;
    type Row = (i64, String, i64, String, Option<String>, Option<String>);
    let rows: Vec<Row> = stmt
        .query_map([session], |r| {
            Ok((
                r.get(0)?,
                r.get(1)?,
                r.get(2)?,
                r.get(3)?,
                r.get(4)?,
                r.get(5)?,
            ))
        })?
        .collect::<Result<_, _>>()?;
    let mut turns = Vec::with_capacity(rows.len());
    for (turn, prompt, attempts, status, answer, reasoning) in rows {
        // Settled answers are read whole; only unsettled attempts need their frames.
        let (reply, reasoning_bytes) = match (answer, reasoning) {
            (Some(a), Some(r)) => (a, r.len()),
            _ => attempt_text(c, session, turn, attempts)?,
        };
        let mut superseded = Vec::new();
        for a in 1..attempts {
            let (text, _) = attempt_text(c, session, turn, a)?;
            let (state, _) = attempt_end(c, session, turn, a)?;
            superseded.push((a, text, state));
        }
        let error = if status == "failed" {
            attempt_end(c, session, turn, attempts)?.1
        } else {
            None
        };
        turns.push(TurnSummary {
            turn,
            prompt,
            attempt: attempts,
            status,
            reply,
            reasoning_bytes,
            error,
            superseded,
        });
    }
    Ok((high_water, turns))
}

fn attempt_text(
    c: &Connection,
    session: &str,
    turn: i64,
    attempt: i64,
) -> rusqlite::Result<(String, usize)> {
    let mut stmt = c.prepare_cached(
        "SELECT data FROM events WHERE session = ?1 AND turn = ?2 AND attempt = ?3
           AND kind = 'stream.frame' ORDER BY seq",
    )?;
    let mut text = String::new();
    let mut reasoning = 0;
    let rows = stmt.query_map(params![session, turn, attempt], |r| r.get::<_, String>(0))?;
    for data in rows {
        let v: Value = serde_json::from_str(&data?).unwrap_or(Value::Null);
        for chunk in v["chunks"].as_array().into_iter().flatten() {
            match chunk["k"].as_str() {
                Some("text") => text.push_str(chunk["t"].as_str().unwrap_or("")),
                Some("reasoning") => reasoning += chunk["t"].as_str().map_or(0, str::len),
                _ => {}
            }
        }
    }
    Ok((text, reasoning))
}

/// The terminal state word of an attempt and its error message, if any.
fn attempt_end(
    c: &Connection,
    session: &str,
    turn: i64,
    attempt: i64,
) -> rusqlite::Result<(String, Option<String>)> {
    let found: Option<(String, String)> = c
        .query_row(
            "SELECT kind, data FROM events WHERE session = ?1 AND turn = ?2 AND attempt = ?3
               AND kind IN ('attempt.settled','attempt.failed','attempt.cancelled','attempt.interrupted')
             ORDER BY seq LIMIT 1",
            params![session, turn, attempt],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )
        .optional()?;
    Ok(match found {
        Some((kind, data)) => {
            let state = match kind.as_str() {
                "attempt.settled" => "done",
                "attempt.failed" => "failed",
                "attempt.cancelled" => "cancelled",
                _ => "interrupted",
            };
            let v: Value = serde_json::from_str(&data).unwrap_or(Value::Null);
            (state.to_string(), v["error"].as_str().map(str::to_string))
        }
        None => ("running".to_string(), None),
    })
}

fn restrict(path: &Path) {
    use std::os::unix::fs::PermissionsExt;
    for p in [
        path.to_path_buf(),
        path.with_extension("sqlite-wal"),
        path.with_extension("sqlite-shm"),
    ] {
        let _ = std::fs::set_permissions(&p, std::fs::Permissions::from_mode(0o600));
    }
}

fn writer_loop(
    mut conn: Connection,
    mut rx: mpsc::Receiver<Job>,
    hints: broadcast::Sender<Event>,
    faulted: Arc<AtomicBool>,
    wal: PathBuf,
) {
    let mut restricted_wal = false;
    while let Some(first) = rx.blocking_recv() {
        let mut batch = vec![first];
        while batch.len() < MAX_JOBS_PER_TX {
            match rx.try_recv() {
                Ok(j) => batch.push(j),
                Err(_) => break,
            }
        }
        if faulted.load(Ordering::SeqCst) {
            for job in batch {
                (job.done)(Err(
                    "storage fault: the event log stopped accepting writes".into()
                ));
            }
            continue;
        }
        let tx = match conn.transaction() {
            Ok(t) => t,
            Err(e) => {
                fault(&faulted, &e);
                for job in batch {
                    (job.done)(Err(format!("storage fault: {e}")));
                }
                continue;
            }
        };
        let mut outcomes: Vec<(DoneFn, JobResult)> = Vec::with_capacity(batch.len());
        for job in batch {
            let result = match tx.execute_batch("SAVEPOINT job") {
                Err(e) => Err(format!("storage fault: {e}")),
                Ok(()) => {
                    let r = (job.run)(&tx);
                    let end = if r.is_ok() {
                        "RELEASE job"
                    } else {
                        "ROLLBACK TO job; RELEASE job"
                    };
                    match tx.execute_batch(end) {
                        Ok(()) => r,
                        Err(e) => Err(format!("storage fault: {e}")),
                    }
                }
            };
            outcomes.push((job.done, result));
        }
        if let Err(e) = tx.commit() {
            fault(&faulted, &e);
            for (done, _) in outcomes {
                done(Err(format!("storage fault: {e}")));
            }
            continue;
        }
        if !restricted_wal {
            restrict_one(&wal);
            restricted_wal = true;
        }
        for (done, result) in outcomes {
            match result {
                Ok(events) => {
                    for e in events {
                        let _ = hints.send(e);
                    }
                    done(Ok(()));
                }
                Err(e) => done(Err(e)),
            }
        }
    }
}

fn restrict_one(path: &Path) {
    use std::os::unix::fs::PermissionsExt;
    let _ = std::fs::set_permissions(path, std::fs::Permissions::from_mode(0o600));
}

fn fault(flag: &AtomicBool, e: &rusqlite::Error) {
    flag.store(true, Ordering::SeqCst);
    crate::ids::log_line(&format!(
        "storage fault: {e}; new admissions are refused until restart"
    ));
}
