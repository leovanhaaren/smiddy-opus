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
use crate::protocol::{SessionSummary, TurnSummary, WatchFilter};

/// The first release layout. Versions 1 and 2 were written by pre-release
/// builds and are refused, never migrated.
pub const SCHEMA_VERSION: i64 = 3;
pub const EVENT_VERSION: u32 = 1;
/// Writer queue depth; producers wait when it is full.
pub const QUEUE: usize = 256;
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
    set_modes(&conn)?;
    Ok(conn)
}

/// Per-connection settings plus WAL, which persists in the file; it is set
/// only after the schema version was accepted.
fn set_modes(conn: &Connection) -> rusqlite::Result<()> {
    conn.pragma_update(None, "journal_mode", "WAL")?;
    conn.pragma_update(None, "synchronous", "FULL")?;
    conn.pragma_update(None, "foreign_keys", "ON")?;
    Ok(())
}

fn schema_version(conn: &Connection) -> rusqlite::Result<Option<String>> {
    let has_meta: bool = conn.query_row(
        "SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = 'meta')",
        [],
        |r| r.get(0),
    )?;
    if !has_meta {
        return Ok(None);
    }
    conn.query_row(
        "SELECT value FROM meta WHERE key='schema_version'",
        [],
        |r| r.get(0),
    )
    .optional()
}

/// Decide whether an existing event log may be opened, without any chance
/// of changing it: the database and its sidecar files are copied into a
/// private directory and only the copy is opened. Opening the original
/// read-write, even just to read its schema, could roll back a hot journal
/// or checkpoint a WAL. `Ok(())` for a missing or empty file or the current
/// version.
fn check_compatible(path: &Path) -> Result<(), String> {
    let main = match std::fs::metadata(path) {
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(()),
        Err(e) => return Err(format!("cannot inspect {}: {e}", path.display())),
        Ok(m) => m,
    };
    let sidecars = ["-wal", "-journal"];
    let has_sidecar = sidecars
        .iter()
        .any(|ext| Path::new(&format!("{}{ext}", path.display())).exists());
    if main.len() == 0 && !has_sidecar {
        return Ok(());
    }
    let scratch = scratch_dir(path)?;
    let result = (|| {
        let conn = open_copy(path, &scratch)?;
        check_schema(&conn)
    })();
    let _ = std::fs::remove_dir_all(&scratch);
    result
}

/// Copy the database and its sidecars into `scratch` and open the copy, so
/// reading it can never change the original.
fn open_copy(path: &Path, scratch: &Path) -> Result<Connection, String> {
    let fail = |e: &dyn std::fmt::Display| format!("cannot inspect the event log: {e}");
    let copy = scratch.join("inspect.sqlite");
    std::fs::copy(path, &copy).map_err(|e| fail(&e))?;
    for ext in ["-wal", "-journal"] {
        let side = format!("{}{ext}", path.display());
        if Path::new(&side).exists() {
            std::fs::copy(&side, format!("{}{ext}", copy.display())).map_err(|e| fail(&e))?;
        }
    }
    Connection::open(&copy).map_err(|e| fail(&e))
}

/// Read an event log, possibly while a daemon writes it, after the same
/// compatibility check the daemon makes: `f` gets a connection to a private
/// snapshot, removed afterwards. The snapshot is SQLite's online backup,
/// taken in one step under one read transaction from a read-only
/// connection, so it is one committed state of the log (never a database
/// file and WAL copied at different moments) and the log is never changed.
/// The snapshot goes under the system temporary directory, never into the
/// recorded home. (SQLite itself may need to write the home's WAL index.)
pub fn read_copy<T>(
    path: &Path,
    f: impl FnOnce(&Connection) -> Result<T, String>,
) -> Result<T, String> {
    if !path.is_file() {
        return Err(format!("no event log at {}", path.display()));
    }
    let scratch = private_temp_dir()?;
    let result = (|| {
        let fail = |e: &dyn std::fmt::Display| format!("cannot read the event log: {e}");
        let mut copy = Connection::open(scratch.join("snapshot.sqlite")).map_err(|e| fail(&e))?;
        let snapshot = |src: &Connection, copy: &mut Connection| -> Result<(), String> {
            src.busy_timeout(std::time::Duration::from_secs(5))
                .map_err(|e| fail(&e))?;
            use rusqlite::backup::{Backup, StepResult};
            let backup = Backup::new(src, copy).map_err(|e| fail(&e))?;
            // -1: every page in one step, under one read transaction. A
            // step split in several could see different commits.
            let deadline = std::time::Instant::now() + std::time::Duration::from_secs(10);
            loop {
                match backup.step(-1).map_err(|e| fail(&e))? {
                    StepResult::Done => break,
                    _ if std::time::Instant::now() > deadline => {
                        return Err(fail(&"the event log stayed busy"));
                    }
                    _ => std::thread::sleep(std::time::Duration::from_millis(10)),
                }
            }
            Ok(())
        };
        let src = Connection::open_with_flags(
            path,
            rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY | rusqlite::OpenFlags::SQLITE_OPEN_NO_MUTEX,
        )
        .map_err(|e| fail(&e))?;
        snapshot(&src, &mut copy)?;
        drop(src);
        check_schema(&copy)?;
        f(&copy)
    })();
    let _ = std::fs::remove_dir_all(&scratch);
    result
}

/// A new owner-only directory under the system temporary directory.
fn private_temp_dir() -> Result<PathBuf, String> {
    use std::os::unix::fs::DirBuilderExt;
    for _ in 0..100 {
        let id = crate::ids::new_id("read");
        let dir = std::env::temp_dir().join(format!("smiddy-{id}"));
        match std::fs::DirBuilder::new().mode(0o700).create(&dir) {
            Ok(()) => return Ok(dir),
            Err(e) if e.kind() == std::io::ErrorKind::AlreadyExists => continue,
            Err(e) => return Err(format!("cannot read the event log: {e}")),
        }
    }
    Err("cannot read the event log: no private directory".into())
}

/// Whether an opened log has this build's schema (or is empty).
fn check_schema(conn: &Connection) -> Result<(), String> {
    {
        let fail = |e: &dyn std::fmt::Display| format!("cannot inspect the event log: {e}");
        let empty: bool = conn
            .query_row("SELECT NOT EXISTS(SELECT 1 FROM sqlite_master)", [], |r| {
                r.get(0)
            })
            .map_err(|e| fail(&e))?;
        let found = schema_version(conn).map_err(|e| fail(&e))?;
        match found.as_deref() {
            Some(v) if v == SCHEMA_VERSION.to_string() => Ok(()),
            None if empty => Ok(()),
            other => {
                let what = match other {
                    Some(v) => format!("schema version {}", crate::client::inspector::quote(v, 40)),
                    None => "an unrecognised layout".into(),
                };
                Err(format!(
                    "the event log has {what}, and this build reads only version {SCHEMA_VERSION}; \
                     earlier versions were pre-release builds without a migration. \
                     Use the build that wrote it, or move the data/ directory aside to start fresh"
                ))
            }
        }
    }
}

/// A new owner-only directory next to the database, for inspecting copies.
fn scratch_dir(path: &Path) -> Result<PathBuf, String> {
    use std::os::unix::fs::DirBuilderExt;
    let parent = path.parent().unwrap_or(Path::new("."));
    for n in 0..100u32 {
        let dir = parent.join(format!(".inspect-{}-{n}", std::process::id()));
        match std::fs::DirBuilder::new().mode(0o700).create(&dir) {
            Ok(()) => return Ok(dir),
            Err(e) if e.kind() == std::io::ErrorKind::AlreadyExists => continue,
            Err(e) => return Err(format!("cannot inspect the event log: {e}")),
        }
    }
    Err("cannot inspect the event log: no scratch directory".into())
}

/// Create the schema in one transaction; only after `check_compatible`
/// accepted the file.
fn migrate(conn: &mut Connection) -> rusqlite::Result<()> {
    let tx = conn.transaction()?;
    tx.execute_batch(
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
         -- INSERT OR REPLACE deletes without firing delete triggers.
         CREATE TRIGGER IF NOT EXISTS events_no_replace BEFORE INSERT ON events
             WHEN EXISTS (SELECT 1 FROM events WHERE seq = NEW.seq)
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
             -- Durable cancel intent; set before a cancel is acknowledged.
             cancel_requested INTEGER NOT NULL DEFAULT 0,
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
         );
         -- Lookups for session summaries and the most recent session. Builds
         -- without them ignore them, so the layout version stays.
         CREATE INDEX IF NOT EXISTS answers_session_seq ON answers(session, seq);
         CREATE INDEX IF NOT EXISTS admissions_session_seq ON admissions(session, seq);
         CREATE INDEX IF NOT EXISTS admissions_seq ON admissions(seq);
         CREATE INDEX IF NOT EXISTS events_session_kind_seq ON events(session, kind, seq);",
    )?;
    // Added to the first release layout without changing its version, since
    // builds without it ignore it. It projects each session's latest
    // `session.seen` event for cheap summaries. In a log written before it
    // existed, every answer counts as seen.
    let had_seen: bool = tx.query_row(
        "SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = 'seen')",
        [],
        |r| r.get(0),
    )?;
    if !had_seen {
        tx.execute_batch(
            "CREATE TABLE seen (session TEXT PRIMARY KEY, through INTEGER NOT NULL);
             INSERT INTO seen(session, through)
                 SELECT session, MAX(seq) FROM answers GROUP BY session;",
        )?;
    }
    tx.execute(
        "INSERT OR IGNORE INTO meta(key, value) VALUES ('schema_version', ?1)",
        [SCHEMA_VERSION.to_string()],
    )?;
    tx.commit()
}

/// Largest serialized event the log accepts: every committed event must fit
/// one protocol message with its envelope (watch, trace and events pages
/// always carry at least one event).
pub const EVENT_MAX: usize = crate::protocol::MAX_LINE as usize - (64 << 10);

/// Append an event inside a writer transaction and return it with its seq.
/// Refuses an event larger than `EVENT_MAX`, so nothing undeliverable is
/// ever committed.
pub fn append(tx: &Transaction, e: NewEvent) -> rusqlite::Result<Event> {
    let ts = now_ms();
    let data = serde_json::to_string(&e.data).expect("event data serializes");
    let size = data.len() + e.session.len() + e.kind.len() + 256;
    if size > EVENT_MAX {
        return Err(rusqlite::Error::ToSqlConversionFailure(
            format!(
                "a {} event of {size} bytes is over the {EVENT_MAX}-byte limit",
                e.kind
            )
            .into(),
        ));
    }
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
        check_compatible(path)?;
        let mut conn = Connection::open(path).map_err(|e| format!("cannot open event log: {e}"))?;
        conn.busy_timeout(std::time::Duration::from_secs(5))
            .map_err(|e| format!("cannot open event log: {e}"))?;
        migrate(&mut conn).map_err(|e| format!("cannot prepare event log: {e}"))?;
        set_modes(&conn).map_err(|e| format!("cannot prepare event log: {e}"))?;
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

    /// Stop accepting writes after a failure the daemon cannot recover from
    /// in place; a restart recovers from the last commit.
    pub fn set_fault(&self, why: &str) {
        if !self.faulted.swap(true, Ordering::SeqCst) {
            // The reason can quote recorded text (a pinned config, a
            // provider error): never write it raw to a terminal.
            let why = crate::client::inspector::quote(why, 2048);
            crate::ids::log_line(&format!(
                "storage fault: {why}; new admissions are refused until restart"
            ));
        }
    }

    /// Free slots in the writer queue (for diagnostics and tests).
    pub fn queue_capacity(&self) -> usize {
        self.jobs.capacity()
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

    /// Inspect the writer connection from inside a writer transaction:
    /// the pragma value and the name of the thread that ran it.
    pub async fn writer_pragma(&self, name: &'static str) -> Result<(String, String), String> {
        self.write(move |tx| {
            let v: rusqlite::types::Value = tx
                .query_row(&format!("PRAGMA {name}"), [], |r| r.get(0))
                .map_err(|e| e.to_string())?;
            let thread = std::thread::current().name().unwrap_or("").to_string();
            Ok(((format!("{v:?}"), thread), vec![]))
        })
        .await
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
    /// A page of turn summaries; see `snapshot_in`.
    pub async fn snapshot(
        &self,
        session: String,
        before: Option<i64>,
        budget: usize,
    ) -> Result<SnapshotPage, String> {
        self.read(move |c| {
            c.execute_batch("BEGIN")?;
            let out = snapshot_in(c, &session, before, budget);
            // End the read transaction on every path: the connection goes
            // back to the pool.
            let end = c.execute_batch(if out.is_ok() { "COMMIT" } else { "ROLLBACK" });
            let out = out?;
            end?;
            Ok(out)
        })
        .await
    }

    /// A page of session summaries after creation order `after`: the
    /// high-water seq they are consistent with, the summaries, and whether
    /// more follow.
    pub async fn sessions(
        &self,
        after: i64,
        budget: usize,
    ) -> Result<(i64, Vec<SessionSummary>, bool), String> {
        self.read(move |c| in_read_tx(c, |c| sessions_in(c, after, budget)))
            .await
    }

    /// One page of a sessions watch scan of (`after`, `through`]; see
    /// `changed_sessions_in`.
    pub async fn changed_sessions(&self, after: i64, through: i64) -> Result<ChangedPage, String> {
        self.read(move |c| in_read_tx(c, |c| changed_sessions_in(c, after, through, CHANGES_PAGE)))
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

/// Serialized size of a summary, escapes included.
pub fn summary_size(t: &TurnSummary) -> usize {
    serde_json::to_string(t)
        .map(|s| s.len())
        .unwrap_or(usize::MAX)
}

/// Keep the tail of `s` of at most `max` bytes, on a char boundary.
fn keep_tail(s: &mut String, max: usize) -> usize {
    if s.len() <= max {
        return 0;
    }
    let mut cut = s.len() - max;
    while !s.is_char_boundary(cut) {
        cut += 1;
    }
    s.drain(..cut);
    cut
}

/// Shrink one turn's texts, keeping their ends, until its serialized size
/// fits `budget`; superseded attempts past the newest few are dropped.
fn shrink_turn(t: &mut TurnSummary, budget: usize) {
    if t.superseded.len() > 8 {
        let n = t.superseded.len() - 8;
        t.superseded.drain(..n);
        t.cut_attempts += n;
    }
    let mut max = [t.reply.len(), t.prompt.len()]
        .into_iter()
        .chain(t.superseded.iter().map(|s| s.1.len()))
        .max()
        .unwrap_or(0);
    while summary_size(t) > budget && max > 0 {
        max /= 2;
        let mut cut = keep_tail(&mut t.reply, max) + keep_tail(&mut t.prompt, max);
        for (_, text, _) in &mut t.superseded {
            cut += keep_tail(text, max);
        }
        if let Some(e) = &mut t.error {
            cut += keep_tail(e, max);
        }
        t.cut_bytes += cut;
    }
}

/// One page of turn summaries, newest first back from `before` (exclusive;
/// `None` for the newest), within `budget` serialized bytes, returned in
/// turn order. Always holds at least one turn when one exists: a turn too
/// large on its own keeps the ends of its texts. With the high-water seq of
/// the same read transaction.
fn snapshot_in(
    c: &Connection,
    session: &str,
    before: Option<i64>,
    budget: usize,
) -> rusqlite::Result<SnapshotPage> {
    let high_water: i64 =
        c.query_row("SELECT COALESCE(MAX(seq), 0) FROM events", [], |r| r.get(0))?;
    let mut stmt = c.prepare_cached(
        "SELECT t.turn, t.text, t.attempts, t.status, a.text, length(a.reasoning)
         FROM turns t LEFT JOIN answers a
           ON a.session = t.session AND a.turn = t.turn AND a.attempt = t.attempts
         WHERE t.session = ?1 AND t.turn < ?2 ORDER BY t.turn DESC",
    )?;
    type Row = (i64, String, i64, String, Option<String>, Option<i64>);
    let mut rows = stmt.query(params![session, before.unwrap_or(i64::MAX)])?;
    let mut turns: Vec<TurnSummary> = Vec::new();
    let mut size = 0;
    let mut more = false;
    while let Some(r) = rows.next()? {
        let (turn, prompt, attempts, status, answer, reasoning): Row = (
            r.get(0)?,
            r.get(1)?,
            r.get(2)?,
            r.get(3)?,
            r.get(4)?,
            r.get(5)?,
        );
        // Settled answers are read whole; only unsettled attempts need their frames.
        let (reply, reasoning_bytes) = match (answer, reasoning) {
            (Some(a), Some(r)) => (a, r as usize),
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
        let mut t = TurnSummary {
            turn,
            prompt,
            attempt: attempts,
            status,
            reply,
            reasoning_bytes,
            error,
            superseded,
            cut_bytes: 0,
            cut_attempts: 0,
        };
        if turns.is_empty() {
            shrink_turn(&mut t, budget);
        }
        let n = summary_size(&t) + 1;
        if !turns.is_empty() && size + n > budget {
            more = true;
            break;
        }
        size += n;
        turns.push(t);
    }
    turns.reverse();
    Ok(SnapshotPage {
        high_water,
        turns,
        more,
    })
}

/// Run `f` in one read transaction, so all it reads is from one snapshot,
/// ending it on every path (the connection goes back to the pool).
fn in_read_tx<T>(
    c: &Connection,
    f: impl FnOnce(&Connection) -> rusqlite::Result<T>,
) -> rusqlite::Result<T> {
    c.execute_batch("BEGIN")?;
    let out = f(c);
    let end = c.execute_batch(if out.is_ok() { "COMMIT" } else { "ROLLBACK" });
    let out = out?;
    end?;
    Ok(out)
}

/// Record that the user saw a session's answers through seq `through`:
/// a `session.seen` event, only when it moves the marker forward. Returns
/// the marker now in force, or `None` for an unknown session.
pub fn mark_seen(
    tx: &Transaction,
    session: &str,
    through: i64,
) -> Result<(Option<i64>, Vec<Event>), String> {
    let exists: bool = tx
        .query_row(
            "SELECT EXISTS(SELECT 1 FROM sessions WHERE id = ?1)",
            [session],
            |r| r.get(0),
        )
        .map_err(|e| e.to_string())?;
    if !exists {
        return Ok((None, vec![]));
    }
    let current: i64 = tx
        .query_row(
            "SELECT COALESCE((SELECT through FROM seen WHERE session = ?1), 0)",
            [session],
            |r| r.get(0),
        )
        .map_err(|e| e.to_string())?;
    // Never past what is committed: a marker ahead of the log would hide
    // answers that settle later.
    let high_water: i64 = tx
        .query_row("SELECT COALESCE(MAX(seq), 0) FROM events", [], |r| r.get(0))
        .map_err(|e| e.to_string())?;
    let through = through.min(high_water);
    if through <= current {
        return Ok((Some(current), vec![]));
    }
    let ev = append(
        tx,
        NewEvent {
            kind: "session.seen",
            session: session.to_string(),
            data: serde_json::json!({ "through": through }),
            ..Default::default()
        },
    )
    .map_err(|e| e.to_string())?;
    tx.execute(
        "INSERT INTO seen(session, through) VALUES (?1, ?2)
         ON CONFLICT(session) DO UPDATE SET through = excluded.through",
        params![session, through],
    )
    .map_err(|e| e.to_string())?;
    Ok((Some(through), vec![ev]))
}

/// Bounds of the texts a session summary carries, in bytes.
const TITLE_MAX: usize = 160;
const PROMPT_MAX: usize = 240;
const REPLY_MAX: usize = 480;
const NEEDS_MAX: usize = 320;
/// Sessions per `sessions` page.
pub const SESSIONS_PAGE: usize = 256;

/// The first `max` bytes of `s`, on a char boundary.
fn keep_head(mut s: String, max: usize) -> String {
    if s.len() > max {
        let mut cut = max;
        while !s.is_char_boundary(cut) {
            cut -= 1;
        }
        s.truncate(cut);
    }
    s
}

/// At most `max` bytes of `text` from its start (or, with `tail`, its end),
/// read as bytes: SQLite's text `substr` stops at an embedded NUL. The cut
/// falls on a char boundary.
fn excerpt_sql(column: &str, tail: bool) -> String {
    if tail {
        format!("substr(CAST({column} AS BLOB), -?2)")
    } else {
        format!("substr(CAST({column} AS BLOB), 1, ?2)")
    }
}

/// Decode an excerpt cut by bytes: a char split at the cut is dropped.
fn excerpt_text(mut bytes: Vec<u8>, tail: bool) -> String {
    if tail {
        let skip = bytes
            .iter()
            .take(3)
            .take_while(|b| (0x80..0xc0).contains(*b))
            .count();
        bytes.drain(..skip);
    } else if let Err(e) = std::str::from_utf8(&bytes) {
        if e.error_len().is_none() {
            bytes.truncate(e.valid_up_to());
        }
    }
    String::from_utf8(bytes).unwrap_or_else(|e| String::from_utf8_lossy(e.as_bytes()).into_owned())
}

/// Ends of an attempt that settle whether a session needs the user. A
/// cancel is the user's own act and leaves the state as it was.
const ATTENTION_ENDS: [&str; 3] = ["attempt.settled", "attempt.failed", "attempt.interrupted"];

/// Why a session waits for the user: its latest attempt to end other than
/// by cancel failed or was interrupted. Only a reply that settles clears
/// it; new turns, retries, cancels and reading do not.
fn needs_you(c: &Connection, session: &str) -> rusqlite::Result<Option<String>> {
    let mut latest: Option<(i64, &str)> = None;
    for kind in ATTENTION_ENDS {
        let seq: Option<i64> = c
            .prepare_cached("SELECT MAX(seq) FROM events WHERE session = ?1 AND kind = ?2")?
            .query_row(params![session, kind], |r| r.get(0))?;
        if let Some(seq) = seq {
            if latest.is_none_or(|(l, _)| seq > l) {
                latest = Some((seq, kind));
            }
        }
    }
    Ok(match latest {
        Some((seq, "attempt.failed")) => {
            let data: String =
                c.query_row("SELECT data FROM events WHERE seq = ?1", [seq], |r| {
                    r.get(0)
                })?;
            let v: Value = serde_json::from_str(&data).unwrap_or(Value::Null);
            let error = v["error"].as_str().unwrap_or("unknown error");
            Some(format!("the reply failed: {error}"))
        }
        Some((_, "attempt.interrupted")) => {
            Some("the daemon stopped before the reply finished".to_string())
        }
        _ => None,
    })
}

/// The summary of one session, read inside the caller's transaction.
fn session_summary(
    c: &Connection,
    order: i64,
    session: String,
    created_ms: i64,
    seen_through: i64,
) -> rusqlite::Result<SessionSummary> {
    let latest: Option<(i64, Vec<u8>, String)> = c
        .query_row(
            &format!(
                "SELECT turn, {}, status FROM turns
                 WHERE session = ?1 ORDER BY turn DESC LIMIT 1",
                excerpt_sql("text", false)
            ),
            params![session, PROMPT_MAX as i64],
            |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
        )
        .optional()?;
    let title: Vec<u8> = c
        .query_row(
            &format!(
                "SELECT {} FROM turns WHERE session = ?1 ORDER BY turn LIMIT 1",
                excerpt_sql("text", false)
            ),
            params![session, TITLE_MAX as i64],
            |r| r.get(0),
        )
        .optional()?
        .unwrap_or_default();
    let answer: Option<(i64, i64, Vec<u8>)> = c
        .query_row(
            &format!(
                "SELECT seq, turn, {} FROM answers WHERE session = ?1
                 ORDER BY seq DESC LIMIT 1",
                excerpt_sql("text", true)
            ),
            params![session, REPLY_MAX as i64],
            |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
        )
        .optional()?;
    let (answer_seq, answer_turn, last_reply) = match answer {
        Some((seq, turn, tail)) => (seq, turn, excerpt_text(tail, true)),
        None => (0, 0, String::new()),
    };
    let (turns, status, last_prompt) = match latest {
        None => (0, "new".to_string(), String::new()),
        Some((turn, prompt, status)) => (turn, status, excerpt_text(prompt, false)),
    };
    let needs_you = needs_you(c, &session)?;
    Ok(SessionSummary {
        session,
        order,
        created_ms,
        title: keep_head(excerpt_text(title, false), TITLE_MAX),
        turns,
        status,
        last_prompt: keep_head(last_prompt, PROMPT_MAX),
        last_reply,
        answer_seq,
        answer_turn,
        seen_through,
        needs_you: needs_you.map(|n| keep_head(n, NEEDS_MAX)),
    })
}

const SESSION_COLUMNS: &str = "s.rowid, s.id, s.created_ms, COALESCE(se.through, 0)";

type SessionRow = (i64, String, i64, i64);

fn session_row(r: &rusqlite::Row) -> rusqlite::Result<SessionRow> {
    Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?))
}

/// A page of session summaries in creation order after `after`, within
/// `budget` serialized bytes, with the high-water seq of the same read.
fn sessions_in(
    c: &Connection,
    after: i64,
    budget: usize,
) -> rusqlite::Result<(i64, Vec<SessionSummary>, bool)> {
    let high_water: i64 =
        c.query_row("SELECT COALESCE(MAX(seq), 0) FROM events", [], |r| r.get(0))?;
    let mut stmt = c.prepare_cached(&format!(
        "SELECT {SESSION_COLUMNS} FROM sessions s LEFT JOIN seen se ON se.session = s.id
         WHERE s.rowid > ?1 ORDER BY s.rowid LIMIT ?2"
    ))?;
    let rows: Vec<SessionRow> = stmt
        .query_map(params![after, SESSIONS_PAGE as i64 + 1], session_row)?
        .collect::<Result<_, _>>()?;
    let mut more = rows.len() > SESSIONS_PAGE;
    let mut out = Vec::new();
    let mut size = 0;
    for (order, id, created, seen) in rows.into_iter().take(SESSIONS_PAGE) {
        let s = session_summary(c, order, id, created, seen)?;
        size += serde_json::to_string(&s)
            .map(|j| j.len())
            .unwrap_or(usize::MAX);
        if !out.is_empty() && size > budget {
            more = true;
            break;
        }
        out.push(s);
    }
    Ok((high_water, out, more))
}

/// Non-frame events per page of a sessions watch scan.
pub const CHANGES_PAGE: i64 = 256;

/// One page of a sessions watch scan: summaries of the sessions with
/// lifecycle or attention events among the first `limit` such events in
/// (`after`, `through`], and the seq the scan covered (`through` once
/// nothing is left). A session can appear in more than one page of a scan.
/// `high_water` is `through` or less, so it is a safe resume cursor; the
/// summaries may be fresher than it, never older.
pub struct ChangedPage {
    pub high_water: i64,
    pub sessions: Vec<SessionSummary>,
    pub covered: i64,
}

fn changed_sessions_in(
    c: &Connection,
    after: i64,
    through: i64,
    limit: i64,
) -> rusqlite::Result<ChangedPage> {
    let high_water: i64 = c
        .query_row("SELECT COALESCE(MAX(seq), 0) FROM events", [], |r| r.get(0))
        .map(|h: i64| h.min(through))?;
    let mut stmt = c.prepare_cached(
        "SELECT seq, session FROM events
         WHERE seq > ?1 AND seq <= ?2 AND kind <> 'stream.frame' ORDER BY seq LIMIT ?3",
    )?;
    let rows: Vec<(i64, String)> = stmt
        .query_map(params![after, through, limit], |r| {
            Ok((r.get(0)?, r.get(1)?))
        })?
        .collect::<Result<_, _>>()?;
    let covered = match rows.last() {
        Some((seq, _)) if rows.len() as i64 >= limit => *seq,
        _ => through,
    };
    let mut ids: Vec<String> = rows.into_iter().map(|(_, s)| s).collect();
    ids.sort();
    ids.dedup();
    let mut stmt = c.prepare_cached(&format!(
        "SELECT {SESSION_COLUMNS} FROM sessions s LEFT JOIN seen se ON se.session = s.id
         WHERE s.id = ?1"
    ))?;
    let mut found = Vec::with_capacity(ids.len());
    for id in ids {
        if let Some(row) = stmt.query_row([id], session_row).optional()? {
            found.push(row);
        }
    }
    found.sort_by_key(|r| r.0);
    let mut sessions = Vec::with_capacity(found.len());
    for (order, id, created, seen) in found {
        sessions.push(session_summary(c, order, id, created, seen)?);
    }
    Ok(ChangedPage {
        high_water,
        sessions,
        covered,
    })
}

const LATEST_ADMISSION: &str = "SELECT seq, session FROM admissions ORDER BY seq DESC LIMIT 1";

/// The session with the latest activity: the newest turn admission
/// (retries included) or, with `or_created`, the newest session creation,
/// whichever came last. Reading (`session.seen`) is not activity.
pub fn most_recent_session(c: &Connection, or_created: bool) -> rusqlite::Result<Option<String>> {
    let admitted: Option<(i64, String)> = c
        .query_row(LATEST_ADMISSION, [], |r| Ok((r.get(0)?, r.get(1)?)))
        .optional()?;
    let created: Option<(i64, String)> = c
        .query_row(
            "SELECT COALESCE((SELECT MIN(seq) FROM events e
                               WHERE e.session = s.id AND e.kind = 'session.created'), 0), s.id
             FROM sessions s ORDER BY s.rowid DESC LIMIT 1",
            [],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )
        .optional()?;
    Ok(match (admitted, created) {
        (Some((a, s)), Some((c, n))) => Some(if or_created && c > a { n } else { s }),
        (Some((_, s)), None) => Some(s),
        (None, Some((_, n))) => Some(n),
        (None, None) => None,
    })
}

/// A page of turn summaries consistent with `high_water`.
pub struct SnapshotPage {
    pub high_water: i64,
    pub turns: Vec<TurnSummary>,
    /// Earlier turns exist before the first one here.
    pub more: bool,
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
        let mut jobs = batch.into_iter();
        let mut lost: Option<String> = None;
        for job in jobs.by_ref() {
            let result = match tx.execute_batch("SAVEPOINT job") {
                Err(e) => {
                    lost = Some(e.to_string());
                    outcomes.push((job.done, Err(String::new())));
                    break;
                }
                Ok(()) => {
                    let r = (job.run)(&tx);
                    let end = if r.is_ok() {
                        "RELEASE job"
                    } else {
                        "ROLLBACK TO job; RELEASE job"
                    };
                    let ended = tx.execute_batch(end);
                    // A statement can roll back the whole transaction (for
                    // example RAISE(ROLLBACK)); savepoints after that would
                    // each commit on their own, so stop the batch here.
                    if let Err(e) = ended {
                        lost = Some(e.to_string());
                    } else if tx.is_autocommit() {
                        lost = Some("the transaction was rolled back".into());
                    }
                    r
                }
            };
            outcomes.push((job.done, result));
            if lost.is_some() {
                break;
            }
        }
        if let Some(why) = lost {
            // Nothing in this batch committed. Jobs not yet run were never
            // attempted; report them as failed writes, never as admitted.
            drop(tx);
            for (done, _) in outcomes {
                done(Err(format!("storage fault: {why}")));
            }
            for job in jobs {
                (job.done)(Err(format!("storage fault: {why}")));
            }
            continue;
        }
        // Test hook: a job asked for this batch's commit to fail after its
        // work succeeded, as a full disk would.
        let committed = if FAIL_NEXT_COMMIT.swap(false, Ordering::SeqCst) {
            drop(tx);
            Err(rusqlite::Error::SqliteFailure(
                rusqlite::ffi::Error::new(rusqlite::ffi::SQLITE_FULL),
                Some("test hook: commit failed".into()),
            ))
        } else {
            tx.commit()
        };
        if let Err(e) = committed {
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

static FAIL_NEXT_COMMIT: AtomicBool = AtomicBool::new(false);

/// Test hook: make the commit of the batch the calling job is in fail.
pub fn fail_this_commit() {
    FAIL_NEXT_COMMIT.store(true, Ordering::SeqCst);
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

#[cfg(test)]
mod tests {
    use super::*;

    fn temp_db(name: &str) -> PathBuf {
        let dir = std::env::temp_dir().join(format!("smiddy-store-{name}-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        dir.join("events.sqlite")
    }

    /// Remove a `temp_db` directory, and nothing else.
    fn remove_temp_db(path: &Path) {
        let dir = path.parent().unwrap();
        let name = dir.file_name().and_then(|n| n.to_str()).unwrap_or("");
        assert!(
            name.starts_with("smiddy-store-")
                && dir.parent() == Some(std::env::temp_dir().as_path()),
            "not a temp_db directory: {}",
            dir.display()
        );
        let _ = std::fs::remove_dir_all(dir);
    }

    fn rt() -> tokio::runtime::Runtime {
        tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap()
    }

    #[test]
    fn an_event_too_large_for_one_message_is_never_committed() {
        let path = temp_db("event-max");
        rt().block_on(async {
            let store = Store::open(&path).unwrap();
            let big = |n: usize| NewEvent {
                kind: "attempt.started",
                session: "s".into(),
                data: serde_json::json!({ "model": "\u{1}".repeat(n) }),
                ..Default::default()
            };
            // Escaped, 700 KiB of control characters is over 4 MiB.
            let r = store
                .write(move |tx| {
                    let e = append(tx, big(700 << 10)).map_err(|e| e.to_string())?;
                    Ok(((), vec![e]))
                })
                .await;
            assert!(r.unwrap_err().contains("limit"));
            let ok = store
                .write(move |tx| {
                    let e = append(tx, big(1000)).map_err(|e| e.to_string())?;
                    Ok(((), vec![e]))
                })
                .await;
            assert!(ok.is_ok());
            let n: i64 = store
                .read(|c| c.query_row("SELECT COUNT(*) FROM events", [], |r| r.get(0)))
                .await
                .unwrap();
            assert_eq!(n, 1);
        });
        remove_temp_db(&path);
    }

    fn insert_meta(tx: &Transaction, key: &str) -> Result<((), Vec<Event>), String> {
        tx.execute("INSERT INTO meta(key, value) VALUES (?1, 'x')", [key])
            .map_err(|e| e.to_string())?;
        Ok(((), vec![]))
    }

    #[test]
    fn a_job_that_rolls_back_the_transaction_fails_the_whole_batch() {
        let path = temp_db("rollback");
        rt().block_on(async {
            let store = Store::open(&path).unwrap();
            // Hold the writer so the next three jobs share one batch.
            let (release_tx, release_rx) = std::sync::mpsc::channel::<()>();
            let blocker = {
                let s = store.clone();
                tokio::spawn(async move {
                    s.write(move |_| {
                        release_rx.recv().unwrap();
                        Ok(((), vec![]))
                    })
                    .await
                })
            };
            tokio::time::sleep(std::time::Duration::from_millis(50)).await;
            let a = {
                let s = store.clone();
                tokio::spawn(async move { s.write(|tx| insert_meta(tx, "a")).await })
            };
            let bad = {
                let s = store.clone();
                tokio::spawn(async move {
                    s.write(|tx| {
                        // A statement that rolls back the whole transaction.
                        tx.execute_batch(
                            "CREATE TEMP TRIGGER boom BEFORE INSERT ON meta WHEN NEW.key = 'b'
                             BEGIN SELECT RAISE(ROLLBACK, 'boom'); END;",
                        )
                        .map_err(|e| e.to_string())?;
                        insert_meta(tx, "b")
                    })
                    .await
                })
            };
            let c = {
                let s = store.clone();
                tokio::spawn(async move { s.write(|tx| insert_meta(tx, "c")).await })
            };
            tokio::time::sleep(std::time::Duration::from_millis(50)).await;
            release_tx.send(()).unwrap();
            blocker.await.unwrap().unwrap();
            let (ra, rb, rc) = (a.await.unwrap(), bad.await.unwrap(), c.await.unwrap());
            assert!(rb.is_err());
            // Whatever each caller was told must match what is on disk.
            let on_disk = |k: &'static str| {
                let s = store.clone();
                async move {
                    s.read(move |c| {
                        c.query_row("SELECT COUNT(*) FROM meta WHERE key = ?1", [k], |r| {
                            r.get::<_, i64>(0)
                        })
                    })
                    .await
                    .unwrap()
                }
            };
            assert_eq!(ra.is_ok(), on_disk("a").await == 1, "a: {ra:?}");
            assert_eq!(rc.is_ok(), on_disk("c").await == 1, "c: {rc:?}");
            assert_eq!(on_disk("b").await, 0);
        });
        remove_temp_db(&path);
    }

    /// The database as it is on disk, byte for byte, with its sidecars.
    fn snapshot(path: &Path) -> Vec<(String, Option<Vec<u8>>)> {
        ["", "-wal", "-shm", "-journal"]
            .iter()
            .map(|ext| {
                let p = format!("{}{ext}", path.display());
                (p.clone(), std::fs::read(&p).ok())
            })
            .collect()
    }

    /// A database left as a crashed writer leaves it: WAL mode with
    /// committed but uncheckpointed frames in the -wal file, written by a
    /// child process that exits without closing (so nothing checkpoints).
    fn crashed_wal_db(path: &Path, version: &str) {
        let script = format!(
            "PRAGMA journal_mode=WAL; PRAGMA wal_autocheckpoint=0;
             CREATE TABLE meta (key TEXT PRIMARY KEY, value TEXT NOT NULL);
             INSERT INTO meta VALUES ('schema_version', '{version}');
             CREATE TABLE turns (session TEXT, turn INTEGER, status TEXT,
                 cancel_requested INTEGER NOT NULL DEFAULT 0);
             INSERT INTO turns VALUES ('s', 1, 'running', 0);"
        );
        let c = Connection::open(path).unwrap();
        c.execute_batch(&script).unwrap();
        // Leak the connection: no close, no checkpoint, WAL stays.
        std::mem::forget(c);
    }

    #[test]
    fn a_crashed_pre_release_wal_database_is_refused_without_recovery() {
        // Version 2 is what the build before this one wrote.
        for version in ["2", "1"] {
            let path = temp_db(&format!("walcrash{version}"));
            crashed_wal_db(&path, version);
            let wal = format!("{}-wal", path.display());
            assert!(
                std::fs::metadata(&wal)
                    .map(|m| m.len() > 0)
                    .unwrap_or(false),
                "fixture has WAL contents"
            );
            let before = snapshot(&path);
            let err = Store::open(&path).err().unwrap();
            assert!(err.contains(&format!("schema version {version}")), "{err}");
            assert_eq!(snapshot(&path), before, "database or sidecars changed");
            // No scratch directory is left behind.
            let left: Vec<_> = std::fs::read_dir(path.parent().unwrap())
                .unwrap()
                .filter_map(|e| e.ok())
                .map(|e| e.file_name().to_string_lossy().to_string())
                .filter(|n| n.starts_with(".inspect"))
                .collect();
            assert!(left.is_empty(), "{left:?}");
            remove_temp_db(&path);
        }
    }

    #[test]
    fn a_hot_rollback_journal_is_not_rolled_back_by_the_refusal() {
        let path = temp_db("hotjournal");
        {
            let c = Connection::open(&path).unwrap();
            c.execute_batch(
                "CREATE TABLE meta (key TEXT PRIMARY KEY, value TEXT NOT NULL);
                 INSERT INTO meta VALUES ('schema_version', '1');",
            )
            .unwrap();
        }
        // A hot journal: a rollback journal next to the database, as a
        // writer that died mid-transaction leaves it.
        let journal = format!("{}-journal", path.display());
        {
            let c = Connection::open(&path).unwrap();
            c.execute_batch(
                "PRAGMA journal_mode=DELETE; PRAGMA cache_size=1;
                 BEGIN; UPDATE meta SET value = 'changed';",
            )
            .unwrap();
            // Force the change to the database file so the journal is hot:
            // more dirty pages than the cache holds spill to disk.
            c.execute_batch(
                "CREATE TABLE pad (x); WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i+1 FROM n WHERE i < 2000)
                 INSERT INTO pad SELECT randomblob(900) FROM n;",
            )
            .unwrap();
            assert!(Path::new(&journal).exists(), "fixture has a journal");
            // Copy the journal and the half-written database while the
            // transaction is open, then roll back the original.
            {
                let held_db = std::fs::read(&path).unwrap();
                let held_journal = std::fs::read(&journal).unwrap();
                c.execute_batch("ROLLBACK").unwrap();
                drop(c);
                std::fs::write(&path, held_db).unwrap();
                std::fs::write(&journal, held_journal).unwrap();
            }
        }
        let before = snapshot(&path);
        let err = Store::open(&path).err().unwrap();
        assert!(err.contains("reads only version 3"), "{err}");
        assert_eq!(snapshot(&path), before, "journal or database changed");
        remove_temp_db(&path);
    }

    #[test]
    fn pre_release_databases_are_refused_byte_for_byte_unchanged() {
        // Version 1 in both shapes the pre-release builds wrote (with and
        // without cancel_requested), and a non-empty file without meta.
        let layouts = [
            (
                "v1",
                "CREATE TABLE meta (key TEXT PRIMARY KEY, value TEXT NOT NULL);
                    INSERT INTO meta VALUES ('schema_version', '1');
                    CREATE TABLE turns (session TEXT, turn INTEGER, status TEXT);",
            ),
            (
                "v1c",
                "CREATE TABLE meta (key TEXT PRIMARY KEY, value TEXT NOT NULL);
                    INSERT INTO meta VALUES ('schema_version', '1');
                    CREATE TABLE turns (session TEXT, turn INTEGER, status TEXT,
                        cancel_requested INTEGER NOT NULL DEFAULT 0);",
            ),
            ("nometa", "CREATE TABLE other (x);"),
        ];
        for (name, sql) in layouts {
            let path = temp_db(name);
            {
                let c = Connection::open(&path).unwrap();
                c.execute_batch(sql).unwrap();
            }
            let before = snapshot(&path);
            let err = Store::open(&path).err().unwrap();
            assert!(err.contains("reads only version 3"), "{name}: {err}");
            assert!(err.contains("data/"), "{err}");
            assert_eq!(snapshot(&path), before, "{name}: file changed");
            remove_temp_db(&path);
        }
    }

    /// Sets the flag when dropped, so a writer thread stops on every exit
    /// path of the test, a failed assertion included.
    struct StopOnDrop(std::sync::Arc<std::sync::atomic::AtomicBool>);

    impl Drop for StopOnDrop {
        fn drop(&mut self) {
            self.0.store(true, Ordering::SeqCst);
        }
    }

    #[test]
    fn a_read_copy_of_a_log_being_written_is_one_committed_state() {
        // A writer commits rows in pairs (a row and its twin, one
        // transaction) and checkpoints often, so the WAL is reset while
        // copies are taken. Every copy must hold whole pairs and a gap-free
        // prefix: a database file and WAL copied at different moments
        // would not.
        //
        // Bounded on every side: the writer stops after MAX_PAIRS pairs or
        // once the database and WAL pass MAX_BYTES, and whenever the reader
        // side ends (the guard below); the reader makes at most ROUNDS
        // copies and checks each in linear time.
        const MAX_PAIRS: u64 = 2_000;
        const MAX_BYTES: u64 = 64 << 20;
        const ROUNDS: usize = 200;
        let path = temp_db("live-copy");
        // Removed on every exit, a failed assertion included.
        struct Cleanup(PathBuf);
        impl Drop for Cleanup {
            fn drop(&mut self) {
                remove_temp_db(&self.0);
            }
        }
        let _cleanup = Cleanup(path.clone());
        let store_path = path.clone();
        let stop = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
        // Pairs committed so far, published by the writer after each commit.
        let committed = std::sync::Arc::new(std::sync::atomic::AtomicU64::new(0));
        let guard = StopOnDrop(stop.clone());
        let writer = {
            let stop = stop.clone();
            let committed = committed.clone();
            std::thread::spawn(move || {
                // The writer stops itself too, if it is the one that fails.
                let _guard = StopOnDrop(stop.clone());
                let size = |p: &Path| std::fs::metadata(p).map_or(0, |m| m.len());
                let wal = PathBuf::from(format!("{}-wal", store_path.display()));
                rt().block_on(async {
                    let store = Store::open(&store_path).unwrap();
                    let mut n = 0u64;
                    while !stop.load(Ordering::SeqCst)
                        && n < MAX_PAIRS
                        && size(&store_path) + size(&wal) < MAX_BYTES
                    {
                        n += 1;
                        store
                            .write(move |tx| {
                                for twin in 0..2 {
                                    tx.execute(
                                        "INSERT INTO meta(key, value) VALUES (?1, ?2)",
                                        params![format!("k{n}-{twin}"), "x".repeat(3000)],
                                    )
                                    .map_err(|e| e.to_string())?;
                                }
                                Ok(((), vec![]))
                            })
                            .await
                            .unwrap();
                        committed.store(n, Ordering::SeqCst);
                        if n % 2 == 0 {
                            store
                                .read(|c| {
                                    c.query_row("PRAGMA wal_checkpoint(TRUNCATE)", [], |_| Ok(()))
                                })
                                .await
                                .unwrap();
                        }
                        // Paced, so copies overlap many commits and resets.
                        tokio::time::sleep(std::time::Duration::from_micros(100)).await;
                    }
                    n
                })
            })
        };
        // Start copying once the writer has committed (readiness, not a
        // fixed sleep); bounded, since the writer is.
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(30);
        while committed.load(Ordering::SeqCst) < 5 {
            assert!(!writer.is_finished(), "the writer stopped before writing");
            assert!(
                std::time::Instant::now() < deadline,
                "the writer never started"
            );
            std::thread::sleep(std::time::Duration::from_millis(1));
        }
        let mut copies = 0;
        let mut seen = std::collections::BTreeSet::new();
        for _ in 0..ROUNDS {
            if writer.is_finished() {
                break;
            }
            // Everything committed before the copy started must be in it.
            let floor = committed.load(Ordering::SeqCst);
            let keys: Vec<String> = read_copy(&path, |c| {
                let mut s = c
                    .prepare("SELECT key FROM meta WHERE key LIKE 'k%'")
                    .map_err(|e| e.to_string())?;
                let v = s
                    .query_map([], |r| r.get(0))
                    .map_err(|e| e.to_string())?
                    .collect::<Result<_, _>>()
                    .map_err(|e| e.to_string());
                v
            })
            .unwrap();
            let mut firsts = std::collections::BTreeSet::new();
            let mut twins = std::collections::BTreeSet::new();
            for k in &keys {
                let (n, twin) = k[1..].split_once('-').unwrap();
                let n: u64 = n.parse().unwrap();
                if twin == "0" {
                    firsts.insert(n)
                } else {
                    twins.insert(n)
                };
            }
            assert_eq!(firsts, twins, "half a transaction");
            assert!(
                firsts.iter().enumerate().all(|(i, n)| *n == i as u64 + 1),
                "a gap in {} pairs",
                firsts.len()
            );
            assert!(
                firsts.len() as u64 >= floor,
                "a stale copy: {} < {floor}",
                firsts.len()
            );
            copies += 1;
            seen.insert(firsts.len());
        }
        drop(guard);
        let pairs = writer.join().unwrap();
        // Copies were taken while the writer wrote, at several commit points.
        assert!(copies >= 10, "only {copies} copies while writing");
        assert!(seen.len() >= 5, "copies at {} commit points", seen.len());
        assert!(pairs > 10, "the writer kept writing: {pairs}");
    }

    #[test]
    fn a_schema_version_string_is_quoted_escaped_and_short() {
        let path = temp_db("oddschema");
        {
            let c = Connection::open(&path).unwrap();
            c.execute_batch("CREATE TABLE meta (key TEXT PRIMARY KEY, value TEXT NOT NULL);")
                .unwrap();
            let v = format!("\u{1b}]0;x\u{7}{}", "9".repeat(5000));
            c.execute("INSERT INTO meta VALUES ('schema_version', ?1)", [v])
                .unwrap();
        }
        let err = Store::open(&path).err().unwrap();
        assert!(!err.contains('\u{1b}') && err.len() < 600, "{err}");
        remove_temp_db(&path);
    }

    #[test]
    fn a_newer_schema_is_refused_without_being_modified() {
        let path = temp_db("newer");
        {
            let c = Connection::open(&path).unwrap();
            c.execute_batch(
                "CREATE TABLE meta (key TEXT PRIMARY KEY, value TEXT NOT NULL);
                 INSERT INTO meta VALUES ('schema_version', '99');",
            )
            .unwrap();
        }
        let tables = || {
            let c = Connection::open(&path).unwrap();
            let mut s = c
                .prepare("SELECT name FROM sqlite_master ORDER BY name")
                .unwrap();
            s.query_map([], |r| r.get::<_, String>(0))
                .unwrap()
                .collect::<Result<Vec<_>, _>>()
                .unwrap()
        };
        let mode = || {
            Connection::open(&path)
                .unwrap()
                .query_row("PRAGMA journal_mode", [], |r| r.get::<_, String>(0))
                .unwrap()
        };
        let (before, mode_before) = (tables(), mode());
        let bytes = snapshot(&path);
        let err = Store::open(&path).err().unwrap();
        assert!(err.contains("schema version 99"), "{err}");
        assert_eq!(snapshot(&path), bytes);
        assert_eq!(tables(), before);
        assert_eq!(mode(), mode_before, "journal mode untouched");
        assert_ne!(mode_before, "wal");
        remove_temp_db(&path);
    }
}

#[cfg(test)]
mod attention_tests {
    use super::*;

    fn conn() -> Connection {
        let mut c = Connection::open_in_memory().unwrap();
        migrate(&mut c).unwrap();
        c
    }

    fn session(c: &mut Connection, id: &str) {
        let tx = c.transaction().unwrap();
        tx.execute(
            "INSERT INTO sessions(id, created_ms, last_seq) VALUES (?1, 0, 0)",
            [id],
        )
        .unwrap();
        tx.commit().unwrap();
    }

    fn turn(c: &mut Connection, id: &str, n: i64, prompt: &str, status: &str) -> i64 {
        let tx = c.transaction().unwrap();
        tx.execute(
            "INSERT INTO turns(session, turn, command_id, text, system_rev, config_rev, status, attempts)
             VALUES (?1, ?2, ?3, ?4, 's', 'c', ?5, 1)",
            params![id, n, format!("{id}-{n}"), prompt, status],
        )
        .unwrap();
        let kind = match status {
            "done" => "attempt.settled",
            "failed" => "attempt.failed",
            "cancelled" => "attempt.cancelled",
            "interrupted" => "attempt.interrupted",
            _ => "attempt.started",
        };
        let ev = append(
            &tx,
            NewEvent {
                kind,
                session: id.into(),
                turn: Some(n),
                attempt: Some(1),
                data: serde_json::json!({"error": "HTTP 500"}),
                ..Default::default()
            },
        )
        .unwrap();
        if status == "done" {
            tx.execute(
                "INSERT INTO answers(session, turn, attempt, text, reasoning, finish, seq)
                 VALUES (?1, ?2, 1, ?3, '', 'stop', ?4)",
                params![id, n, "é".repeat(400), ev.seq],
            )
            .unwrap();
        }
        tx.commit().unwrap();
        ev.seq
    }

    fn summaries(c: &Connection) -> Vec<SessionSummary> {
        sessions_in(c, 0, 1 << 20).unwrap().1
    }

    #[test]
    fn unread_needs_you_and_seen_are_separate() {
        let mut c = conn();
        session(&mut c, "s-a");
        session(&mut c, "s-b");
        let answer = turn(&mut c, "s-a", 1, "first", "done");
        turn(&mut c, "s-b", 1, "broken", "failed");
        let s = summaries(&c);
        assert_eq!(s[0].session, "s-a");
        assert!(s[0].unread() && s[0].needs_you.is_none());
        assert!(!s[1].unread());
        assert!(s[1].needs_you.as_deref().unwrap().contains("HTTP 500"));

        let tx = c.transaction().unwrap();
        assert_eq!(mark_seen(&tx, "s-a", answer).unwrap().0, Some(answer));
        // Reading a failed session does not clear its need.
        mark_seen(&tx, "s-b", i64::MAX).unwrap();
        // Never backwards.
        let (now, events) = mark_seen(&tx, "s-a", 1).unwrap();
        assert_eq!((now, events.len()), (Some(answer), 0));
        assert_eq!(mark_seen(&tx, "s-x", 1).unwrap().0, None);
        tx.commit().unwrap();
        let s = summaries(&c);
        assert!(!s[0].unread());
        assert!(s[1].needs_you.is_some());
        // Clamped to what is committed.
        let high: i64 = c
            .query_row("SELECT MAX(seq) FROM events", [], |r| r.get(0))
            .unwrap();
        assert!(s[1].seen_through <= high);
        // A later answer is unread again; a cancelled turn is no answer
        // and leaves the failure needing the user.
        turn(&mut c, "s-a", 2, "second", "done");
        turn(&mut c, "s-b", 2, "again", "cancelled");
        let s = summaries(&c);
        assert!(s[0].unread());
        assert!(!s[1].unread() && s[1].needs_you.is_some());
    }

    /// Record an attempt end (or start, for `running`) of an existing turn.
    fn attempt(c: &mut Connection, id: &str, n: i64, a: i64, status: &str) {
        let tx = c.transaction().unwrap();
        tx.execute(
            "UPDATE turns SET status = ?3, attempts = ?4 WHERE session = ?1 AND turn = ?2",
            params![id, n, status, a],
        )
        .unwrap();
        let kind = match status {
            "done" => "attempt.settled",
            "cancelled" => "attempt.cancelled",
            "failed" => "attempt.failed",
            _ => "attempt.started",
        };
        let ev = append(
            &tx,
            NewEvent {
                kind,
                session: id.into(),
                turn: Some(n),
                attempt: Some(a),
                data: serde_json::json!({}),
                ..Default::default()
            },
        )
        .unwrap();
        if status == "done" {
            tx.execute(
                "INSERT INTO answers(session, turn, attempt, text, reasoning, finish, seq)
                 VALUES (?1, ?2, ?3, 'ok', '', 'stop', ?4)",
                params![id, n, a, ev.seq],
            )
            .unwrap();
        }
        tx.commit().unwrap();
    }

    fn needs(c: &Connection) -> bool {
        summaries(c)[0].needs_you.is_some()
    }

    #[test]
    fn needs_you_persists_through_new_turns_and_cancels_until_a_reply_settles() {
        let mut c = conn();
        session(&mut c, "s-a");
        turn(&mut c, "s-a", 1, "broken", "failed");
        assert!(needs(&c));
        turn(&mut c, "s-a", 2, "next", "running");
        assert!(needs(&c), "a running new turn cleared it");
        attempt(&mut c, "s-a", 2, 1, "cancelled");
        assert!(needs(&c), "a cancelled new turn cleared it");
        turn(&mut c, "s-a", 3, "again", "done");
        assert!(!needs(&c), "a settled reply clears it");
    }

    #[test]
    fn needs_you_persists_through_a_retry_until_it_settles() {
        let mut c = conn();
        session(&mut c, "s-a");
        turn(&mut c, "s-a", 1, "broken", "failed");
        attempt(&mut c, "s-a", 1, 2, "running");
        assert!(needs(&c), "a running retry cleared it");
        attempt(&mut c, "s-a", 1, 2, "cancelled");
        assert!(needs(&c), "a cancelled retry cleared it");
        attempt(&mut c, "s-a", 1, 3, "running");
        attempt(&mut c, "s-a", 1, 3, "done");
        assert!(!needs(&c), "a settled retry clears it");
        // A later interruption needs the user again.
        turn(&mut c, "s-a", 2, "cut", "interrupted");
        let s = &summaries(&c)[0];
        assert!(s.needs_you.as_deref().unwrap().contains("daemon stopped"));
    }

    #[test]
    fn excerpts_keep_text_after_an_embedded_nul() {
        let mut c = conn();
        session(&mut c, "s-a");
        let tx = c.transaction().unwrap();
        tx.execute(
            "INSERT INTO turns(session, turn, command_id, text, system_rev, config_rev, status, attempts)
             VALUES ('s-a', 1, 'c', ?1, 's', 'c', 'done', 1)",
            ["a\0after-nul"],
        )
        .unwrap();
        let reply = format!("{}\0reply-end", "é".repeat(400));
        tx.execute(
            "INSERT INTO answers(session, turn, attempt, text, reasoning, finish, seq)
             VALUES ('s-a', 1, 1, ?1, '', 'stop', 7)",
            [&reply],
        )
        .unwrap();
        tx.commit().unwrap();
        let s = &summaries(&c)[0];
        assert_eq!(s.title, "a\0after-nul");
        assert_eq!(s.last_prompt, "a\0after-nul");
        assert!(s.last_reply.ends_with("é\0reply-end"), "{:?}", s.last_reply);
        assert!(s.last_reply.len() <= REPLY_MAX);
        assert_eq!((s.answer_seq, s.answer_turn), (7, 1));
    }

    #[test]
    fn excerpts_cut_on_char_boundaries() {
        assert_eq!(excerpt_text("aé".as_bytes()[..2].to_vec(), false), "a");
        assert_eq!(excerpt_text("éb".as_bytes()[1..].to_vec(), true), "b");
        assert_eq!(excerpt_text(b"x\0y".to_vec(), true), "x\0y");
    }

    #[test]
    fn the_answer_turn_is_the_newest_answers_turn() {
        let mut c = conn();
        session(&mut c, "s-a");
        assert_eq!(summaries(&c)[0].answer_turn, 0);
        turn(&mut c, "s-a", 1, "one", "done");
        turn(&mut c, "s-a", 2, "two", "done");
        turn(&mut c, "s-a", 3, "three", "failed");
        let s = &summaries(&c)[0];
        assert_eq!(s.answer_turn, 2);
    }

    #[test]
    fn changed_session_scans_are_paged_by_events() {
        let mut c = conn();
        for i in 0..10 {
            session(&mut c, &format!("s-{i}"));
            turn(&mut c, &format!("s-{i}"), 1, "q", "done");
        }
        let through: i64 = c
            .query_row("SELECT MAX(seq) FROM events", [], |r| r.get(0))
            .unwrap();
        let mut cursor = 0;
        let mut pages = 0;
        let mut seen = std::collections::BTreeSet::new();
        while cursor < through {
            let p = changed_sessions_in(&c, cursor, through, 3).unwrap();
            assert!(p.sessions.len() <= 3);
            assert!(p.covered > cursor && p.covered <= through);
            seen.extend(p.sessions.into_iter().map(|s| s.session));
            cursor = p.covered;
            pages += 1;
        }
        assert_eq!(seen.len(), 10);
        assert!(pages >= 4, "{pages}");
    }

    fn created(c: &mut Connection, id: &str) {
        session(c, id);
        let tx = c.transaction().unwrap();
        append(
            &tx,
            NewEvent {
                kind: "session.created",
                session: id.into(),
                data: serde_json::json!({}),
                ..Default::default()
            },
        )
        .unwrap();
        tx.commit().unwrap();
    }

    fn admit(c: &mut Connection, id: &str, n: i64) {
        let seq = turn(c, id, n, "q", "done");
        c.execute(
            "INSERT INTO admissions(command_id, digest, session, turn, attempt, seq)
             VALUES (?1, 'd', ?2, ?3, 1, ?4)",
            params![format!("{id}-{n}"), id, n, seq],
        )
        .unwrap();
    }

    #[test]
    fn the_most_recent_session_follows_turns_not_reading() {
        let mut c = conn();
        assert_eq!(most_recent_session(&c, true).unwrap(), None);
        created(&mut c, "s-a");
        assert_eq!(
            most_recent_session(&c, true).unwrap().as_deref(),
            Some("s-a")
        );
        admit(&mut c, "s-a", 1);
        created(&mut c, "s-b");
        admit(&mut c, "s-b", 1);
        admit(&mut c, "s-a", 2);
        // Reading B's older answer is no activity.
        let tx = c.transaction().unwrap();
        mark_seen(&tx, "s-b", i64::MAX).unwrap();
        tx.commit().unwrap();
        assert_eq!(
            most_recent_session(&c, false).unwrap().as_deref(),
            Some("s-a")
        );
        assert_eq!(
            most_recent_session(&c, true).unwrap().as_deref(),
            Some("s-a")
        );
        // A new empty session: the newest for `open`, never for replay.
        created(&mut c, "s-c");
        assert_eq!(
            most_recent_session(&c, false).unwrap().as_deref(),
            Some("s-a")
        );
        assert_eq!(
            most_recent_session(&c, true).unwrap().as_deref(),
            Some("s-c")
        );
    }

    #[test]
    fn summaries_are_bounded_and_keep_creation_order() {
        let mut c = conn();
        for i in 0..5 {
            session(&mut c, &format!("s-{i}"));
        }
        turn(&mut c, "s-3", 1, &"\u{1b}x".repeat(10_000), "done");
        let s = summaries(&c);
        let ids: Vec<&str> = s.iter().map(|s| s.session.as_str()).collect();
        assert_eq!(ids, ["s-0", "s-1", "s-2", "s-3", "s-4"]);
        let big = &s[3];
        assert!(big.title.len() <= TITLE_MAX && big.last_prompt.len() <= PROMPT_MAX);
        assert!(big.last_reply.len() <= REPLY_MAX && big.last_reply.ends_with('é'));
        assert_eq!(s[0].status, "new");
        // Pages continue after the last order.
        let (_, rest, more) = sessions_in(&c, s[1].order, 1 << 20).unwrap();
        assert_eq!(rest.len(), 3);
        assert!(!more);
        // A small budget still returns one and says more follow.
        let (_, one, more) = sessions_in(&c, 0, 1).unwrap();
        assert_eq!((one.len(), more), (1, true));
    }

    #[test]
    fn changed_sessions_skip_stream_frames() {
        let mut c = conn();
        session(&mut c, "s-a");
        session(&mut c, "s-b");
        let seq = turn(&mut c, "s-a", 1, "q", "running");
        let tx = c.transaction().unwrap();
        append(
            &tx,
            NewEvent {
                kind: "stream.frame",
                session: "s-b".into(),
                data: serde_json::json!({"chunks": []}),
                ..Default::default()
            },
        )
        .unwrap();
        tx.commit().unwrap();
        let through: i64 = c
            .query_row("SELECT MAX(seq) FROM events", [], |r| r.get(0))
            .unwrap();
        let page = changed_sessions_in(&c, seq - 1, through, CHANGES_PAGE).unwrap();
        assert_eq!(page.covered, through);
        let ids: Vec<&str> = page.sessions.iter().map(|s| s.session.as_str()).collect();
        assert_eq!(ids, ["s-a"]);
    }

    #[test]
    fn the_latest_admission_is_read_through_a_seq_index() {
        let c = conn();
        let plan: Vec<String> = c
            .prepare(&format!("EXPLAIN QUERY PLAN {LATEST_ADMISSION}"))
            .unwrap()
            .query_map([], |r| r.get::<_, String>(3))
            .unwrap()
            .collect::<Result<_, _>>()
            .unwrap();
        let plan = plan.join("; ");
        assert!(plan.contains("admissions_seq"), "{plan}");
        assert!(!plan.contains("TEMP B-TREE"), "{plan}");
    }

    #[test]
    fn a_changed_page_never_reads_past_its_scan_boundary() {
        let mut c = conn();
        session(&mut c, "s-a");
        let through = turn(&mut c, "s-a", 1, "q", "running");
        // Committed after the round's boundary was frozen.
        session(&mut c, "s-b");
        turn(&mut c, "s-b", 1, "q", "running");
        let page = changed_sessions_in(&c, 0, through, CHANGES_PAGE).unwrap();
        assert_eq!((page.high_water, page.covered), (through, through));
    }

    #[test]
    fn a_log_from_before_seen_markers_counts_its_answers_as_seen() {
        let mut c = conn();
        session(&mut c, "s-a");
        turn(&mut c, "s-a", 1, "q", "done");
        c.execute_batch("DROP TABLE seen").unwrap();
        migrate(&mut c).unwrap();
        assert!(!summaries(&c)[0].unread());
    }
}
