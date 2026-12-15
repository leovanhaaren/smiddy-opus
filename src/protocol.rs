//! Versioned newline-delimited JSON between client and daemon.
//!
//! Every request carries a client-chosen `id`; responses echo it as `re`.
//! A `watch` request keeps answering with `event` messages under its id.

use serde::{Deserialize, Serialize};
use tokio::io::{AsyncBufRead, AsyncBufReadExt, AsyncReadExt, AsyncWrite, AsyncWriteExt};

use crate::store::Event;

pub const PROTOCOL: u32 = 1;
/// Upper bound for one message; larger values are paged by later stories.
pub const MAX_LINE: u64 = 4 << 20;

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum Request {
    Hello {
        protocol: u32,
        build: String,
    },
    /// Open a session; without an id, the most recent one (created if none).
    Open {
        #[serde(default)]
        session: Option<String>,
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
    Cancel {
        session: String,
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
    /// Turn summaries consistent with the high-water seq `H` they carry.
    Snapshot {
        session: String,
    },
    Watch {
        session: String,
        after: i64,
        #[serde(default)]
        filter: WatchFilter,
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
    },
    Status {
        pid: u32,
        build: String,
        protocol: u32,
        high_water: i64,
        running: Vec<String>,
    },
    Error {
        code: String,
        message: String,
    },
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

pub async fn write_json<W: AsyncWrite + Unpin, T: Serialize>(
    w: &mut W,
    value: &T,
) -> std::io::Result<()> {
    let mut line = serde_json::to_vec(value)?;
    line.push(b'\n');
    w.write_all(&line).await?;
    w.flush().await
}
