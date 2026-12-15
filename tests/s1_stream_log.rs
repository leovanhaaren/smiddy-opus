//! S1.5: every chunk is committed to the append-only log in `stream.frame`
//! groups before it is published; the settled answer is retained.

mod common;

use common::*;
use serde_json::Value;
use std::time::Duration;

const T: Duration = Duration::from_secs(15);

fn chunks(f: &Value) -> Vec<Value> {
    f["data"]["chunks"].as_array().unwrap().clone()
}

fn text_chunks(f: &Value) -> Vec<String> {
    chunks(f)
        .iter()
        .filter(|c| c["k"] == "text")
        .map(|c| c["t"].as_str().unwrap().to_string())
        .collect()
}

#[test]
fn frames_are_ordered_addressed_and_match_the_fixture() {
    let fixture = FixtureProvider::start().unwrap();
    let home = Home::with_fixture(&fixture);
    let _d = home.start_daemon();
    let mut c = Client::connect(&home);
    let s = c.open();
    let ack = c.submit("c1", &s, "log me #words=40 #delay=4");
    assert_eq!(ack["type"], "admitted");

    // Published events arrive only after commit: each one is already in the file.
    let watched = c.watch_until(&s, 0, T, |e| {
        let seq = e["seq"].as_i64().unwrap();
        assert!(
            home.events().iter().any(|d| d["seq"] == seq),
            "event {seq} was published before commit"
        );
        is_terminal(e)
    });

    let events = home.events();
    let mine: Vec<Value> = events
        .iter()
        .filter(|e| e["session"] == s.as_str())
        .cloned()
        .collect();
    // The watch delivered exactly the committed events, in order.
    let seqs = |v: &[Value]| {
        v.iter()
            .map(|e| e["seq"].as_i64().unwrap())
            .collect::<Vec<_>>()
    };
    assert_eq!(seqs(&watched), seqs(&mine));
    for (w, d) in watched.iter().zip(&mine) {
        assert_eq!(w["kind"], d["kind"]);
        assert_eq!(w["data"], d["data"]);
    }

    // Global seq strictly increasing; versioned, timestamped and addressed.
    for w in events.windows(2) {
        assert!(w[0]["seq"].as_i64() < w[1]["seq"].as_i64());
    }
    let frames: Vec<&Value> = mine
        .iter()
        .filter(|e| e["kind"] == "stream.frame")
        .collect();
    for f in &frames {
        assert_eq!(f["v"], 1);
        assert!(f["ts"].as_i64().unwrap() > 0);
        assert_eq!(f["turn"], 1);
        assert_eq!(f["step"], 1);
        assert_eq!(f["attempt"], 1);
        assert!(f["offset_ms"].is_i64());
    }
    // Offsets never go backwards; text offsets are contiguous.
    let mut last_o = -1;
    let mut text_end = 0;
    for f in &frames {
        assert_eq!(f["data"]["text_start"], text_end);
        for chunk in chunks(f) {
            let o = chunk["o"].as_i64().unwrap();
            assert!(o >= last_o);
            last_o = o;
        }
        text_end = f["data"]["text_end"].as_u64().unwrap();
    }
    assert_frame_spans(&mine);

    // The recorded pieces are exactly the fixture's, in order.
    let expected = smiddy::dev::reply_pieces(
        &fixture.requests()[0].system(),
        "log me #words=40 #delay=4",
        40,
        0,
    );
    let recorded: Vec<String> = frames
        .iter()
        .flat_map(|f| text_chunks(f))
        .filter(|t| !t.is_empty())
        .collect();
    assert_eq!(recorded, expected);

    // Keep-alive comments, reasoning, the repeated finish (settled once) and
    // late usage are all recorded; `done` is the last chunk.
    let all: Vec<Value> = frames.iter().flat_map(|f| chunks(f)).collect();
    let count = |k: &str| all.iter().filter(|c| c["k"] == k).count();
    assert_eq!(count("comment"), 1);
    assert_eq!(count("reasoning"), 1);
    assert_eq!(count("finish"), 1);
    assert_eq!(count("usage"), 1);
    assert_eq!(count("done"), 1);
    assert_eq!(all.last().unwrap()["k"], "done");
    // Barriers close their frame immediately.
    for f in &frames {
        let cs = chunks(f);
        for (i, ch) in cs.iter().enumerate() {
            if ch["k"] == "finish" || ch["k"] == "done" {
                assert_eq!(i, cs.len() - 1, "barrier closes the frame");
            }
        }
    }

    // Lifecycle order.
    let kinds: Vec<&str> = mine.iter().map(|e| e["kind"].as_str().unwrap()).collect();
    assert_eq!(
        &kinds[..3],
        &["session.created", "turn.admitted", "attempt.started"]
    );
    assert_eq!(*kinds.last().unwrap(), "attempt.settled");
    assert_eq!(mine[2]["data"]["dialect"], "chat_completions");
    assert_eq!(
        mine[2]["data"]["request_digest"].as_str().unwrap().len(),
        64
    );

    // Settled answer retained and equal to the fixture's text.
    let conn = rusqlite::Connection::open(home.db()).unwrap();
    let (text, finish, usage): (String, String, Option<String>) = conn
        .query_row(
            "SELECT text, finish, usage FROM answers WHERE session = ?1 AND turn = 1",
            [&s],
            |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
        )
        .unwrap();
    assert_eq!(text, expected.concat());
    assert_eq!(finish, "stop");
    assert!(usage.unwrap().contains("completion_tokens"));
    let v: String = conn
        .query_row(
            "SELECT value FROM meta WHERE key = 'schema_version'",
            [],
            |r| r.get(0),
        )
        .unwrap();
    assert_eq!(v, smiddy::store::SCHEMA_VERSION.to_string());
}

#[test]
fn bursts_coalesce_first_delta_alone_and_stalls_flush_by_timer() {
    let fixture = FixtureProvider::start().unwrap();
    let home = Home::with_fixture(&fixture);
    let _d = home.start_daemon();
    let mut c = Client::connect(&home);
    let s = c.open();
    // Bursts of 1, 6 and 5 text deltas written at once, 300 ms apart.
    c.submit("b1", &s, "burst #groups=1.6.5 #gap=300");
    c.watch_until(&s, 0, T, is_terminal);
    let frames: Vec<Value> = home
        .events()
        .into_iter()
        .filter(|e| e["kind"] == "stream.frame")
        .collect();
    // Empty fragments are recorded too; compare the words only.
    let texts: Vec<Vec<String>> = frames
        .iter()
        .map(|f| {
            text_chunks(f)
                .into_iter()
                .filter(|t| !t.is_empty())
                .collect::<Vec<_>>()
        })
        .filter(|t| !t.is_empty())
        .collect();
    // The first visible delta (reasoning) is committed in a frame of its own
    // before any answer text.
    let first_visible = frames
        .iter()
        .find(|f| {
            chunks(f)
                .iter()
                .any(|c| c["k"] == "reasoning" || c["k"] == "text")
        })
        .unwrap();
    let fv = chunks(first_visible);
    assert_eq!(
        fv.iter()
            .filter(|c| c["k"] == "reasoning" || c["k"] == "text")
            .count(),
        1,
        "first visible delta alone: {fv:?}"
    );
    // Each burst lands in one frame: deltas that arrive together coalesce,
    // and the 300 ms stall closes the frame by timer (not by the next burst).
    assert_eq!(
        texts,
        vec![
            vec!["g1 "],
            vec!["g2 ", "g3 ", "g4 ", "g5 ", "g6 ", "g7 "],
            vec!["g8 ", "g9 ", "g10 ", "g11 ", "g12 "],
        ]
    );
    // The 16 ms window: each burst frame closes no later than about 16 ms
    // after its first chunk arrived (daemon clock; a small margin for
    // scheduling), long before the 300 ms gap would close it.
    let burst_frames: Vec<&Value> = frames
        .iter()
        .filter(|f| text_chunks(f).iter().any(|t| t.starts_with('g')))
        .collect();
    assert_eq!(burst_frames.len(), 3);
    for f in &burst_frames {
        let first = chunks(f)[0]["o"].as_i64().unwrap();
        let closed = f["data"]["closed_o"].as_i64().unwrap();
        let held = closed - first;
        // The first burst holds one delta and is a first-visible flush;
        // the others close by timer.
        assert!((0..=16 + 30).contains(&held), "frame held {held} ms: {f}");
    }
    let timed: Vec<i64> = burst_frames[1..]
        .iter()
        .map(|f| f["data"]["closed_o"].as_i64().unwrap() - chunks(f)[0]["o"].as_i64().unwrap())
        .collect();
    assert!(
        timed.iter().all(|h| *h >= 15),
        "closed by the 16 ms timer: {timed:?}"
    );
}

#[test]
fn the_writer_thread_uses_wal_and_full_sync() {
    let home = Home::new();
    std::fs::create_dir_all(home.path.join("d")).unwrap();
    let store_path = home.path.join("d/events.sqlite");
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    rt.block_on(async {
        let store = smiddy::store::Store::open(&store_path).unwrap();
        let (sync, thread) = store.writer_pragma("synchronous").await.unwrap();
        assert_eq!(sync, "Integer(2)", "FULL on the writer connection");
        assert_eq!(
            thread, "smiddy-writer",
            "writes run on the dedicated thread"
        );
        let (mode, _) = store.writer_pragma("journal_mode").await.unwrap();
        assert_eq!(mode, "Text(\"wal\")");
    });
}

#[test]
fn the_writer_queue_is_bounded_and_applies_backpressure() {
    let home = Home::new();
    std::fs::create_dir_all(home.path.join("d")).unwrap();
    let store_path = home.path.join("d/events.sqlite");
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    rt.block_on(async {
        let store = smiddy::store::Store::open(&store_path).unwrap();
        // Hold the writer busy, then fill the queue: the next producer waits.
        let (release_tx, release_rx) = std::sync::mpsc::channel::<()>();
        let blocker = {
            let store = store.clone();
            tokio::spawn(async move {
                store
                    .write(move |_| {
                        release_rx.recv().unwrap();
                        Ok(((), vec![]))
                    })
                    .await
            })
        };
        tokio::time::sleep(Duration::from_millis(50)).await;
        let mut queued = Vec::new();
        for _ in 0..smiddy::store::QUEUE {
            let store = store.clone();
            queued.push(tokio::spawn(async move {
                store.write(|_| Ok(((), vec![]))).await
            }));
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
        // Enqueue, observed apart from completion: the queue is full.
        assert_eq!(
            store.queue_capacity(),
            0,
            "the queue holds exactly QUEUE jobs"
        );
        let extra = {
            let store = store.clone();
            tokio::spawn(async move { store.write(|_| Ok(((), vec![]))).await })
        };
        tokio::time::sleep(Duration::from_millis(100)).await;
        // The extra producer could not even enqueue: capacity is still zero
        // and the job count stayed at the bound.
        assert_eq!(store.queue_capacity(), 0);
        assert!(!extra.is_finished(), "a full queue makes the producer wait");
        release_tx.send(()).unwrap();
        blocker.await.unwrap().unwrap();
        extra.await.unwrap().unwrap();
        for q in queued {
            q.await.unwrap().unwrap();
        }
    });
}

#[test]
fn events_cannot_be_updated_deleted_or_replaced() {
    let fixture = FixtureProvider::start().unwrap();
    let home = Home::with_fixture(&fixture);
    let _d = home.start_daemon();
    let mut c = Client::connect(&home);
    c.open();
    let conn = rusqlite::Connection::open(home.db()).unwrap();
    assert!(conn.execute("UPDATE events SET kind = 'x'", []).is_err());
    assert!(conn.execute("DELETE FROM events", []).is_err());
    let replaced = conn.execute(
        "INSERT OR REPLACE INTO events(seq, v, kind, ts, session, data) VALUES (1, 1, 'forged', 0, 'x', '{}')",
        [],
    );
    assert!(
        replaced.is_err(),
        "INSERT OR REPLACE must not rewrite history"
    );
    let kind: String = conn
        .query_row("SELECT kind FROM events WHERE seq = 1", [], |r| r.get(0))
        .unwrap();
    assert_eq!(kind, "session.created");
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
    for f in &frames {
        let size = f["data"].to_string().len();
        assert!(size <= 64 * 1024, "frame of {size} bytes");
    }
    // Independent expectation: the fixture's own pieces.
    let expected: String = smiddy::dev::reply_pieces(
        &fixture.requests()[0].system(),
        "big #words=100 #pad=2000 #delay=0",
        100,
        2000,
    )
    .concat();
    assert!(expected.len() > 200_000);
    assert_eq!(frames_text(&events), expected);
    assert_frame_spans(&events);
    assert!(frames.len() >= expected.len() / (64 * 1024));
}

#[test]
fn one_huge_delta_is_split_so_every_event_stays_readable() {
    let fixture = FixtureProvider::start().unwrap();
    let home = Home::with_fixture(&fixture);
    let _d = home.start_daemon();
    let mut c = Client::connect(&home);
    let s = c.open();
    // A single 5 MiB delta (multi-byte characters included).
    c.submit("huge", &s, "huge #big=5242880");
    let watched = c.watch_until(&s, 0, Duration::from_secs(60), is_terminal);
    assert_eq!(watched.last().unwrap()["kind"], "attempt.settled");
    for e in &watched {
        assert!(e.to_string().len() < 128 * 1024, "event too large");
    }
    let text = frames_text(&watched);
    assert_eq!(text.len(), 5_242_880);
    assert_frame_spans(&watched);
    // A fresh watch replays it all, so reattaching never gets stuck.
    let mut again = Client::connect(&home);
    let replay = again.watch_until(&s, 0, Duration::from_secs(60), is_terminal);
    assert_eq!(frames_text(&replay), text);
}

#[test]
fn oversized_non_text_fields_never_produce_unreadable_events() {
    let fixture = FixtureProvider::start().unwrap();
    let home = Home::with_fixture(&fixture);
    let _d = home.start_daemon();
    let mut c = Client::connect(&home);
    let s = c.open();
    // A 5 MiB keep-alive comment is split like text and the reply settles.
    c.submit("bc", &s, "comment #bigcomment=5242880");
    let ev = c.watch_until(&s, 0, Duration::from_secs(60), is_terminal);
    assert_eq!(ev.last().unwrap()["kind"], "attempt.settled");
    // A huge usage record fails the attempt instead of being recorded.
    c.submit("bu", &s, "usage #bigusage=1048576");
    let ev = c.watch_until(&s, 0, Duration::from_secs(60), |e| {
        is_terminal(e) && e["turn"] == 2
    });
    let last = ev.last().unwrap();
    assert_eq!(last["kind"], "attempt.failed");
    assert!(last["data"]["error"].as_str().unwrap().contains("usage"));
    // Every committed event replays to a fresh client within the limits.
    let mut again = Client::connect(&home);
    let replay = again.watch_until(&s, 0, Duration::from_secs(60), |e| {
        is_terminal(e) && e["turn"] == 2
    });
    for e in &replay {
        assert!(e.to_string().len() < 256 * 1024, "event too large");
    }
}

#[test]
fn escaped_and_many_small_chunks_keep_every_frame_within_64_kib() {
    // Control characters (six bytes each once escaped) and thousands of
    // tiny deltas, through the real recording path.
    let fixture = FixtureProvider::start().unwrap();
    let home = Home::with_fixture(&fixture);
    let _d = home.start_daemon();
    let mut c = Client::connect(&home);
    let s = c.open();
    c.submit("ctl", &s, "ctl #ctl=200000");
    let ev = c.watch_until(&s, 0, Duration::from_secs(60), is_terminal);
    assert_eq!(ev.last().unwrap()["kind"], "attempt.settled");
    c.submit("tiny", &s, "tiny #words=20000 #delay=0");
    let ev = c.watch_until(&s, 0, Duration::from_secs(60), |e| {
        is_terminal(e) && e["turn"] == 2
    });
    assert_eq!(ev.last().unwrap()["kind"], "attempt.settled");
    let frames: Vec<&Value> = ev.iter().filter(|e| e["kind"] == "stream.frame").collect();
    for f in &frames {
        let size = f["data"].to_string().len();
        assert!(size <= 64 * 1024, "frame of {size} bytes");
    }
    // The control-character reply comes back exactly.
    let first: Vec<Value> = ev.iter().filter(|e| e["turn"] == 1).cloned().collect();
    let text = frames_text(&first);
    assert_eq!(text.matches('\u{1}').count(), 200_000);
    assert_frame_spans(&first);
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

#[test]
fn a_provider_that_lingers_after_done_still_settles() {
    let fixture = FixtureProvider::start().unwrap();
    let home = Home::with_fixture(&fixture);
    let _d = home.start_daemon();
    let mut c = Client::connect(&home);
    let s = c.open();
    let started = std::time::Instant::now();
    c.submit("lg", &s, "stay open #words=2 #linger");
    let ev = c.watch_until(&s, 0, T, is_terminal);
    assert_eq!(ev.last().unwrap()["kind"], "attempt.settled");
    assert!(started.elapsed() < Duration::from_secs(8));
    // The session is free again.
    assert_eq!(c.submit("lg2", &s, "next #words=1")["type"], "admitted");
}
