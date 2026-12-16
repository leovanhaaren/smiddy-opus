//! Versioned newline-delimited JSON between client and daemon.
//!
//! Every request carries a client-chosen `id`; responses echo it as `re`.
//! A `watch` request keeps answering with `event` messages under its id.

use serde::{Deserialize, Serialize};
use tokio::io::{AsyncBufRead, AsyncBufReadExt, AsyncReadExt, AsyncWrite, AsyncWriteExt};

use crate::store::Event;

/// 2: running replies are identified as {session, turn, attempt}; stop
/// refuses new attachments; `cancel` without a session cancels everything.
/// 3: `snapshot` and `trace` requests and watch filters (Inspector).
/// 4: `sessions`, `watch_sessions`, `seen` and `unwatch` requests, `open`
/// of a new session (Workspace and attention).
/// 5: `cancel` of a named `turn` and `attempt`. A daemon speaking 4 would
/// ignore the names and cancel session-wide, so the two refuse each other.
pub const PROTOCOL: u32 = 5;
/// Upper bound for one message; larger values are paged by later stories.
pub const MAX_LINE: u64 = 4 << 20;

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum Request {
    Hello {
        protocol: u32,
        build: String,
    },
    /// Open a session; without an id, the most recent one (created if none);
    /// with `new`, always a new one.
    Open {
        #[serde(default)]
        session: Option<String>,
        #[serde(default, skip_serializing_if = "is_false")]
        new: bool,
    },
    Submit {
        command_id: String,
        session: String,
        text: String,
    },
    /// Resolve an uncertain command after a lost acknowledgment.
    Query {
        command_id: String,
    },
    /// Cancel the running reply of a session, or of every session. With
    /// `turn` and `attempt` (and a session), only that attempt: when it is
    /// no longer the session's running one nothing is cancelled and the
    /// answer is a `stale` error.
    Cancel {
        #[serde(default)]
        session: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        turn: Option<i64>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        attempt: Option<i64>,
    },
    Retry {
        command_id: String,
        session: String,
        turn: i64,
    },
    Events {
        session: String,
        after: i64,
        limit: u32,
    },
    /// Committed events of one turn after a cursor: an Inspector trace page.
    Trace {
        session: String,
        turn: i64,
        after: i64,
        limit: u32,
    },
    /// Turn summaries consistent with the high-water seq `H` they carry:
    /// the newest page, or the page of turns before `before`.
    Snapshot {
        session: String,
        #[serde(default)]
        before: Option<i64>,
    },
    Watch {
        session: String,
        after: i64,
        #[serde(default)]
        filter: WatchFilter,
    },
    /// End a watch this connection started, named by the id of the request
    /// that started it.
    Unwatch {
        watch: u64,
    },
    /// A page of session summaries in creation order, after the session with
    /// `order` `after` (exclusive), consistent with the high-water seq it
    /// carries.
    Sessions {
        #[serde(default)]
        after: Option<i64>,
    },
    /// Summaries of the sessions that change after seq `after`, as their
    /// changes commit.
    WatchSessions {
        after: i64,
    },
    /// The user has seen the session's answers through seq `through`.
    Seen {
        session: String,
        through: i64,
    },
    Status,
    Stop,
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum Response {
    Hello {
        protocol: u32,
        build: String,
        pid: u32,
    },
    Session {
        session: String,
        high_water: i64,
    },
    Admitted {
        command_id: String,
        session: String,
        turn: i64,
        attempt: i64,
        seq: i64,
        duplicate: bool,
    },
    Unknown {
        command_id: String,
    },
    Ok,
    /// The replies a cancel marked; each ends as cancelled.
    Cancelled {
        cancelled: Vec<RunningTurn>,
    },
    Events {
        events: Vec<Event>,
        high_water: i64,
    },
    Event {
        event: Event,
    },
    Snapshot {
        session: String,
        high_water: i64,
        turns: Vec<TurnSummary>,
        /// Earlier turns exist; ask again with `before` set to the first
        /// turn here.
        #[serde(default)]
        more: bool,
    },
    Status {
        pid: u32,
        build: String,
        protocol: u32,
        high_water: i64,
        running: Vec<RunningTurn>,
        #[serde(default)]
        stopping: bool,
    },
    /// Sent on a watch when `smiddy stop` was requested: the daemon drains
    /// running replies and exits; clients should not start it again.
    Stopping {
        running: Vec<RunningTurn>,
    },
    /// A page of session summaries; when `more`, ask again after the last
    /// `order` here. On a sessions watch: the sessions that changed.
    Sessions {
        high_water: i64,
        sessions: Vec<SessionSummary>,
        #[serde(default)]
        more: bool,
    },
    /// Sent on a watch that ended; the client should reconnect.
    WatchEnded {
        reason: String,
    },
    Error {
        code: String,
        message: String,
    },
}

/// A reply the daemon is still producing.
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq)]
pub struct RunningTurn {
    pub session: String,
    pub turn: i64,
    pub attempt: i64,
}

/// Which events a watch delivers. Each watch keeps its own cursor.
#[derive(Clone, Copy, Debug, Default, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum WatchFilter {
    /// Every committed event of the session.
    #[default]
    All,
    /// Lifecycle events only, without `stream.frame` trace rows.
    Summary,
}

impl WatchFilter {
    pub fn admits(self, kind: &str) -> bool {
        match self {
            WatchFilter::All => true,
            WatchFilter::Summary => kind != "stream.frame",
        }
    }
}

/// What a transcript needs of one turn, without its trace.
#[derive(Clone, Debug, Default, Serialize, Deserialize, PartialEq)]
pub struct TurnSummary {
    pub turn: i64,
    pub prompt: String,
    pub attempt: i64,
    /// admitted, running, done, failed, cancelled or interrupted.
    pub status: String,
    pub reply: String,
    pub reasoning_bytes: usize,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub error: Option<String>,
    /// Earlier attempts: (attempt, visible text, status).
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub superseded: Vec<(i64, String, String)>,
    /// Bytes cut from the start of texts too large for one message; the
    /// Inspector still has the whole trace.
    #[serde(default, skip_serializing_if = "is_zero")]
    pub cut_bytes: usize,
    /// Earlier attempts left out of `superseded` for the same reason.
    #[serde(default, skip_serializing_if = "is_zero")]
    pub cut_attempts: usize,
}

/// What the Workspace shows of one session, and its attention state. Texts
/// are bounded excerpts, unescaped: clients escape them for the terminal.
#[derive(Clone, Debug, Default, Serialize, Deserialize, PartialEq)]
pub struct SessionSummary {
    pub session: String,
    /// Creation order, stable for the life of the session.
    pub order: i64,
    pub created_ms: i64,
    /// The start of the first prompt.
    pub title: String,
    pub turns: i64,
    /// The latest turn's status: admitted, running, done, failed, cancelled
    /// or interrupted; `new` before the first turn.
    pub status: String,
    /// The start of the latest prompt and the end of the latest answer.
    #[serde(default)]
    pub last_prompt: String,
    #[serde(default)]
    pub last_reply: String,
    /// Seq of the newest settled answer, and how far the user has seen.
    pub answer_seq: i64,
    /// The turn of that answer; 0 without one.
    #[serde(default)]
    pub answer_turn: i64,
    pub seen_through: i64,
    /// Why the session waits for the user: its latest attempt to end, other
    /// than by cancel, failed or was interrupted. Reading, a new turn or a
    /// retry starting, and a cancel never clear it; only a reply that
    /// settles does.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub needs_you: Option<String>,
}

impl SessionSummary {
    /// An answer settled that the user has not seen.
    pub fn unread(&self) -> bool {
        self.answer_seq > self.seen_through
    }

    pub fn running(&self) -> bool {
        matches!(self.status.as_str(), "admitted" | "running")
    }
}

fn is_false(b: &bool) -> bool {
    !*b
}

fn is_zero(n: &usize) -> bool {
    *n == 0
}

#[derive(Debug, Serialize, Deserialize)]
pub struct RequestEnvelope {
    pub id: u64,
    #[serde(flatten)]
    pub body: Request,
}

#[derive(Debug, Serialize, Deserialize)]
pub struct ResponseEnvelope {
    pub re: u64,
    #[serde(flatten)]
    pub body: Response,
}

impl Response {
    pub fn error(code: &str, message: impl Into<String>) -> Self {
        Response::Error {
            code: code.into(),
            message: message.into(),
        }
    }
}

/// Read one bounded line; `Ok(None)` at EOF.
pub async fn read_line<R: AsyncBufRead + Unpin>(r: &mut R) -> std::io::Result<Option<Vec<u8>>> {
    let mut buf = Vec::new();
    let n = (&mut *r)
        .take(MAX_LINE + 1)
        .read_until(b'\n', &mut buf)
        .await?;
    if n == 0 {
        return Ok(None);
    }
    if buf.last() != Some(&b'\n') {
        if buf.len() as u64 > MAX_LINE {
            return Err(std::io::Error::new(
                std::io::ErrorKind::InvalidData,
                "message exceeds protocol limit",
            ));
        }
        return Err(std::io::Error::new(
            std::io::ErrorKind::UnexpectedEof,
            "connection closed mid-message",
        ));
    }
    buf.pop();
    Ok(Some(buf))
}

/// Serialize one message, refusing anything the peer could not read.
pub fn encode<T: Serialize>(value: &T) -> std::io::Result<Vec<u8>> {
    let mut line = serde_json::to_vec(value)?;
    if line.len() as u64 > MAX_LINE {
        return Err(std::io::Error::new(
            std::io::ErrorKind::InvalidData,
            "message exceeds protocol limit",
        ));
    }
    line.push(b'\n');
    Ok(line)
}

pub async fn write_json<W: AsyncWrite + Unpin, T: Serialize>(
    w: &mut W,
    value: &T,
) -> std::io::Result<()> {
    let line = encode(value)?;
    w.write_all(&line).await?;
    w.flush().await
}
