//! Versioned newline-delimited JSON between client and daemon.
//!
//! Every request carries a client-chosen `id`; responses echo it as `re`.
//! A `watch` request keeps answering with `event` messages under its id.

use serde::{Deserialize, Serialize};
use tokio::io::{AsyncBufRead, AsyncBufReadExt, AsyncReadExt, AsyncWrite, AsyncWriteExt};

use crate::store::Event;

/// 2: running replies are identified as {session, turn, attempt}; stop
/// refuses new attachments; `cancel` without a session cancels everything.
pub const PROTOCOL: u32 = 2;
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
    /// Cancel the running reply of a session, or of every session.
    Cancel {
        #[serde(default)]
        session: Option<String>,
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
    Watch {
        session: String,
        after: i64,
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
