//! S2.2: the Inspector shows the same anchors
//! `(session, turn, step, attempt, seq, ordinal)`, contents and timing
//! (initial time + offsets) live and after a daemon restart, through the
//! real daemon.

mod common;

use common::*;
use serde_json::{json, Value};
use smiddy::client::inspector::{ChunkInfo, Inspector, TurnHead};
use smiddy::store::Event;
use std::time::{Duration, Instant};

const T: Duration = Duration::from_secs(20);

fn to_event(v: &Value) -> Event {
    serde_json::from_value(v.clone()).unwrap()
}

/// Fetch every trace page of a turn after `after`.
fn trace(c: &mut Client, s: &str, turn: i64, mut after: i64) -> Vec<Event> {
    let mut out = Vec::new();
    loop {
        let r = c
            .call(json!({"type": "trace", "session": s, "turn": turn, "after": after, "limit": 7}));
        assert_eq!(r["type"], "events", "{r}");
        let page: Vec<Event> = r["events"]
            .as_array()
            .unwrap()
            .iter()
            .map(to_event)
            .collect();
        let full = page.len() == 7;
        if let Some(l) = page.last() {
            after = l.seq;
        }
        out.extend(page);
        if !full {
            return out;
        }
    }
}

fn head(state: &str) -> Vec<TurnHead> {
    vec![TurnHead {
        turn: 1,
        prompt: "inspect me".into(),
        state: state.into(),
    }]
}

/// `smiddy stop` over the home's socket, then reap our own daemon child.
fn stop(home: &Home, mut d: Daemon) {
    let out = home.output_within(home.command_with("stop"), T);
    assert!(
        out.status.success(),
        "{}",
        String::from_utf8_lossy(&out.stderr)
    );
    let deadline = Instant::now() + T;
    while d.0.try_wait().unwrap().is_none() {
        assert!(Instant::now() < deadline, "daemon did not stop");
        std::thread::sleep(Duration::from_millis(10));
    }
    assert!(home.wait_no_daemon(T));
}

#[test]
fn same_addresses_contents_and_timing_live_and_after_restart() {
    let fixture = FixtureProvider::start().unwrap();
    let home = Home::with_fixture(&fixture);
    let d = home.start_daemon();
    let mut c = Client::connect(&home);
    let s = c.open();
    let ack = c.submit("c1", &s, "inspect me #words=60 #delay=8");
    assert_eq!(ack["type"], "admitted");

    // Open the Inspector while it streams: wait for a few frames first.
    let mut w = Client::connect(&home);
    let early = w.watch_until(&s, 0, T, |e| {
        e["kind"] == "stream.frame" && e["data"]["text_end"].as_u64() > Some(20)
    });
    assert!(
        !early.iter().any(is_terminal),
        "still streaming when opened"
    );
    let mut live = Inspector::open(s.clone(), head("running"), 1, true);
    let (turn, after) = live.wanted().unwrap();
    assert_eq!((turn, after), (1, 0));
    let page = trace(&mut c, &s, 1, 0);
    let page_high = page.last().unwrap().seq;
    live.page(1, page, false);
    assert!(live.follow, "a running turn is followed");

    // Then follow live events from the watch (overlap with the page is deduplicated).
    let rest = w.watch_until(
        &s,
        early.last().unwrap()["seq"].as_i64().unwrap(),
        T,
        is_terminal,
    );
    for e in early.iter().chain(rest.iter()) {
        live.live(&to_event(e));
    }
    assert!(
        rest.iter().any(|e| e["seq"].as_i64().unwrap() > page_high),
        "events arrived after the page"
    );
    let live_chunks: Vec<ChunkInfo> = live.chunks(1);
    assert!(live_chunks.len() > 60, "every chunk: {}", live_chunks.len());
    let text: String = live_chunks
        .iter()
        .filter(|c| c.kind == "text")
        .map(|c| c.text.as_str())
        .collect();
    assert!(text.ends_with("word60."), "{text}");

    // Anchors carry every component; timing is initial time + offsets.
    for ch in &live_chunks {
        let a = &ch.anchor;
        assert_eq!(a.session, s);
        assert_eq!((a.turn, a.step, a.attempt), (1, Some(1), Some(1)));
        assert!(a.ordinal.is_some());
        assert!(ch.initial_ms.is_some());
    }
    let mut prev = (0, 0);
    for ch in &live_chunks {
        let k = (ch.anchor.seq, ch.anchor.ordinal.unwrap() as i64);
        assert!(k > prev, "address order");
        prev = k;
    }

    // Restart the daemon and reopen from the log.
    drop(c);
    drop(w);
    stop(&home, d);
    let _d2 = home.start_daemon();
    let mut c = Client::connect(&home);
    let snap = c.call(json!({"type": "snapshot", "session": s}));
    assert_eq!(snap["turns"][0]["status"], "done");
    let mut reopened = Inspector::open(s.clone(), head("done"), 1, true);
    reopened.wanted().unwrap();
    reopened.page(1, trace(&mut c, &s, 1, 0), false);
    assert!(!reopened.follow, "a finished turn is not followed");
    let again = reopened.chunks(1);

    assert_eq!(live_chunks, again, "same anchors, contents and timing");
    // The address shown for the last chunk is identical text, too.
    let last = again.last().unwrap();
    let k = smiddy::client::inspector::Key::Chunk(last.anchor.seq, last.anchor.ordinal.unwrap());
    assert_eq!(
        live.anchor(&k).unwrap().to_string(),
        reopened.anchor(&k).unwrap().to_string()
    );
}
