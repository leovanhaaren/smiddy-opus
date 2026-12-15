//! S1.5: every chunk is committed to the append-only log in `stream.frame`
//! groups before it is published; the settled answer is retained.

mod common;

use common::*;
use std::time::Duration;

const T: Duration = Duration::from_secs(15);

fn pragma(home: &Home, name: &str) -> String {
    let c = rusqlite::Connection::open(home.db()).unwrap();
    c.query_row(&format!("PRAGMA {name}"), [], |r| {
        r.get::<_, rusqlite::types::Value>(0)
    })
    .map(|v| format!("{v:?}"))
    .unwrap()
}

#[test]
fn frames_are_ordered_addressed_and_match_the_settled_answer() {
    let fixture = FixtureProvider::start().unwrap();
    let home = Home::with_fixture(&fixture);
    let _d = home.start_daemon();
    let mut c = Client::connect(&home);
    let s = c.open();
    let ack = c.submit("c1", &s, "log me #words=40 #delay=4");
    assert_eq!(ack["type"], "admitted");

    // Published events arrive only after commit: each one is already in the file.
    let watched = c.watch_until(&s, 0, T, |e| {
        if e["kind"] == "stream.frame" {
            let seq = e["seq"].as_i64().unwrap();
            let on_disk = home.events().iter().any(|d| d["seq"] == seq);
            assert!(on_disk, "event {seq} was published before commit");
        }
        is_terminal(e)
    });

    let events = home.events();
    let mine: Vec<_> = events
        .iter()
        .filter(|e| e["session"] == s.as_str())
        .collect();
    assert_eq!(
        watched.len(),
        mine.len(),
        "the watch saw every committed event"
    );

    // Global seq strictly increasing; versioned, timestamped and addressed.
    for w in events.windows(2) {
        assert!(w[0]["seq"].as_i64() < w[1]["seq"].as_i64());
    }
    let frames: Vec<_> = mine
        .iter()
        .filter(|e| e["kind"] == "stream.frame")
        .collect();
    assert!(frames.len() >= 3, "several groups for a 40-word reply");
    for f in &frames {
        assert_eq!(f["v"], 1);
        assert!(f["ts"].as_i64().unwrap() > 0);
        assert_eq!(f["turn"], 1);
        assert_eq!(f["step"], 1);
        assert_eq!(f["attempt"], 1);
        assert!(f["offset_ms"].is_i64());
    }
    // Offsets never go backwards, within and across frames; text offsets are contiguous.
    let mut last_o = -1;
    let mut text_end = 0;
    for f in &frames {
        assert_eq!(f["data"]["text_start"], text_end);
        for chunk in f["data"]["chunks"].as_array().unwrap() {
            let o = chunk["o"].as_i64().unwrap();
            assert!(o >= last_o);
            last_o = o;
        }
        text_end = f["data"]["text_end"].as_u64().unwrap();
    }

    // The first visible delta is committed on its own, promptly.
    let first_visible = frames
        .iter()
        .find(|f| {
            f["data"]["chunks"]
                .as_array()
                .unwrap()
                .iter()
                .any(|c| c["k"] == "text" || c["k"] == "reasoning")
        })
        .unwrap();
    let chunks = first_visible["data"]["chunks"].as_array().unwrap();
    assert!(
        chunks.last().unwrap()["k"] == "reasoning" || chunks.last().unwrap()["k"] == "text",
        "the first visible delta closes its frame"
    );

    // Lifecycle barriers close frames immediately: a finish is the last chunk of its frame.
    for f in &frames {
        let cs = f["data"]["chunks"].as_array().unwrap();
        for (i, c) in cs.iter().enumerate() {
            if c["k"] == "finish" || c["k"] == "done" {
                assert_eq!(i, cs.len() - 1, "barrier closes the frame");
            }
        }
    }

    // Keep-alive comments, reasoning, the repeated finish (settled once) and
    // late usage are all recorded; `done` is the last chunk.
    let all: Vec<_> = frames
        .iter()
        .flat_map(|f| f["data"]["chunks"].as_array().unwrap().clone())
        .collect();
    let count = |k: &str| all.iter().filter(|c| c["k"] == k).count();
    assert_eq!(count("comment"), 1);
    assert_eq!(count("reasoning"), 1);
    assert_eq!(count("finish"), 1);
    assert_eq!(count("usage"), 1);
    assert_eq!(count("done"), 1);
    assert_eq!(all.last().unwrap()["k"], "done");

    // Lifecycle order.
    let kinds: Vec<_> = mine.iter().map(|e| e["kind"].as_str().unwrap()).collect();
    assert_eq!(kinds[0], "session.created");
    assert_eq!(kinds[1], "turn.admitted");
    assert_eq!(kinds[2], "attempt.started");
    assert_eq!(*kinds.last().unwrap(), "attempt.settled");
    let started = mine[2];
    assert_eq!(started["data"]["dialect"], "chat_completions");
    assert_eq!(
        started["data"]["request_digest"].as_str().unwrap().len(),
        64
    );

    // Settled answer retained and equal to the streamed text.
    let streamed = frames_text(&events);
    assert!(streamed.ends_with("word40."));
    let conn = rusqlite::Connection::open(home.db()).unwrap();
    let (text, finish, usage): (String, String, Option<String>) = conn
        .query_row(
            "SELECT text, finish, usage FROM answers WHERE session = ?1 AND turn = 1",
            [&s],
            |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
        )
        .unwrap();
    assert_eq!(text, streamed);
    assert_eq!(finish, "stop");
    assert!(usage.unwrap().contains("completion_tokens"));

    // WAL with synchronous=FULL (2), schema version recorded.
    assert_eq!(pragma(&home, "journal_mode"), "Text(\"wal\")");
    let v: String = conn
        .query_row(
            "SELECT value FROM meta WHERE key = 'schema_version'",
            [],
            |r| r.get(0),
        )
        .unwrap();
    assert_eq!(v, "1");
}

#[test]
fn the_daemon_uses_full_sync() {
    // synchronous is per connection; ask the daemon's writer via a fresh
    // store opened the same way.
    let home = Home::new();
    std::fs::create_dir_all(home.path.join("d")).unwrap();
    let store_path = home.path.join("d/events.sqlite");
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    rt.block_on(async {
        let store = smiddy::store::Store::open(&store_path).unwrap();
        let (sync, mode): (i64, String) = store
            .read(|c| {
                Ok((
                    c.query_row("PRAGMA synchronous", [], |r| r.get(0))?,
                    c.query_row("PRAGMA journal_mode", [], |r| r.get(0))?,
                ))
            })
            .await
            .unwrap();
        assert_eq!(sync, 2, "FULL");
        assert_eq!(mode, "wal");
    });
}

#[test]
fn events_cannot_be_updated_or_deleted() {
    let fixture = FixtureProvider::start().unwrap();
    let home = Home::with_fixture(&fixture);
    let _d = home.start_daemon();
    let mut c = Client::connect(&home);
    c.open();
    let conn = rusqlite::Connection::open(home.db()).unwrap();
    assert!(conn.execute("UPDATE events SET kind = 'x'", []).is_err());
    assert!(conn.execute("DELETE FROM events", []).is_err());
}

#[test]
fn large_replies_split_at_64_kib() {
    let fixture = FixtureProvider::start().unwrap();
    let home = Home::with_fixture(&fixture);
    let _d = home.start_daemon();
    let mut c = Client::connect(&home);
    let s = c.open();
    // ~200 KiB in one burst (no delay) must not become one row.
    c.submit("big", &s, "big #words=100 #pad=2000 #delay=0");
    c.watch_until(&s, 0, T, is_terminal);
    let events = home.events();
    let frames: Vec<_> = events
        .iter()
        .filter(|e| e["kind"] == "stream.frame")
        .collect();
    assert!(frames.len() >= 4);
    for f in &frames {
        let size = f["data"].to_string().len();
        assert!(size < 64 * 1024 + 4096, "frame of {size} bytes");
    }
    assert_eq!(frames_text(&events).len(), {
        let conn = rusqlite::Connection::open(home.db()).unwrap();
        conn.query_row("SELECT length(text) FROM answers", [], |r| {
            r.get::<_, i64>(0)
        })
        .unwrap() as usize
    });
}

#[test]
fn absent_usage_is_unknown_not_zero() {
    let fixture = FixtureProvider::start().unwrap();
    let home = Home::with_fixture(&fixture);
    let _d = home.start_daemon();
    let mut c = Client::connect(&home);
    let s = c.open();
    c.submit("nu", &s, "no usage #words=2 #nousage");
    let ev = c.watch_until(&s, 0, T, is_terminal);
    let settled = ev.last().unwrap();
    assert_eq!(settled["kind"], "attempt.settled");
    assert!(settled["data"]["usage"].is_null());
    let conn = rusqlite::Connection::open(home.db()).unwrap();
    let usage: Option<String> = conn
        .query_row("SELECT usage FROM answers", [], |r| r.get(0))
        .unwrap();
    assert_eq!(usage, None);
}

#[test]
fn a_truncated_stream_fails_and_keeps_its_prefix() {
    let fixture = FixtureProvider::start().unwrap();
    let home = Home::with_fixture(&fixture);
    let _d = home.start_daemon();
    let mut c = Client::connect(&home);
    let s = c.open();
    c.submit("tr", &s, "cut #words=5 #truncate");
    let ev = c.watch_until(&s, 0, T, is_terminal);
    let last = ev.last().unwrap();
    assert_eq!(last["kind"], "attempt.failed");
    assert!(last["data"]["error"]
        .as_str()
        .unwrap()
        .contains("before [DONE]"));
    assert!(frames_text(&home.events()).ends_with("word5."));
    let conn = rusqlite::Connection::open(home.db()).unwrap();
    let n: i64 = conn
        .query_row("SELECT COUNT(*) FROM answers", [], |r| r.get(0))
        .unwrap();
    assert_eq!(n, 0, "no settled answer for a truncated stream");
}
