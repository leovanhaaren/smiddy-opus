//! S2.2: the Inspector shows the same anchors
//! `(session, turn, step, attempt, seq, ordinal)`, contents and timing
//! (initial time + offsets) live and after a daemon restart, through the
//! real daemon. Expectations come from the event log itself, not from the
//! Inspector.

mod common;

use common::*;
use serde_json::{json, Value};
use smiddy::client::inspector::{ChunkInfo, Inspector, Outcome, TurnHead};
use smiddy::store::Event;
use std::time::{Duration, Instant};

const T: Duration = Duration::from_secs(20);

fn to_event(v: &Value) -> Event {
    serde_json::from_value(v.clone()).unwrap()
}

/// Serve the Inspector's trace requests from the daemon, seven events a page.
fn load(ins: &mut Inspector, c: &mut Client, s: &str) {
    let (mut turn, mut after, mut token) = ins.wanted().expect("a fetch");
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
        match ins.page(turn, token, page) {
            Outcome::Fetch {
                turn: t,
                after: a,
                token: k,
            } => (turn, after, token) = (t, a, k),
            _ => return,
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

/// Every chunk of turn 1 as the log records it: anchor parts, kind, text,
/// offset, and the attempt's `attempt.started` time.
fn expected(home: &Home, s: &str) -> Vec<(i64, usize, String, String, i64, i64)> {
    let events = home.events();
    let started = events
        .iter()
        .find(|e| e["session"] == s && e["kind"] == "attempt.started")
        .unwrap()["ts"]
        .as_i64()
        .unwrap();
    let mut out = Vec::new();
    for e in events
        .iter()
        .filter(|e| e["session"] == s && e["kind"] == "stream.frame")
    {
        assert_eq!(
            (
                e["turn"].as_i64(),
                e["step"].as_i64(),
                e["attempt"].as_i64()
            ),
            (Some(1), Some(1), Some(1))
        );
        for (o, c) in e["data"]["chunks"].as_array().unwrap().iter().enumerate() {
            let text = match c["k"].as_str().unwrap() {
                "usage" => c["usage"].to_string(),
                _ => c["t"].as_str().unwrap_or("").to_string(),
            };
            out.push((
                e["seq"].as_i64().unwrap(),
                o,
                c["k"].as_str().unwrap().to_string(),
                text,
                c["o"].as_i64().unwrap(),
                started,
            ));
        }
    }
    out
}

fn shown(chunks: &[ChunkInfo], s: &str) -> Vec<(i64, usize, String, String, i64, i64)> {
    chunks
        .iter()
        .map(|c| {
            let a = &c.anchor;
            assert_eq!(a.session, s);
            assert_eq!((a.turn, a.step, a.attempt), (1, Some(1), Some(1)));
            (
                a.seq,
                a.ordinal.unwrap(),
                c.kind.clone(),
                c.text.clone(),
                c.offset_ms,
                c.initial_ms.unwrap(),
            )
        })
        .collect()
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

    // Open the Inspector while it streams, after a few frames.
    let mut w = Client::connect(&home);
    let early = w.watch_until(&s, 0, T, |e| {
        e["kind"] == "stream.frame" && e["data"]["text_end"].as_u64() > Some(20)
    });
    assert!(
        !early.iter().any(is_terminal),
        "still streaming when opened"
    );
    let mut live = Inspector::open(s.clone(), head("running"), 1, true);
    load(&mut live, &mut c, &s);
    let paged_to = live.chunks(1).last().unwrap().anchor.seq;
    assert!(live.follow, "a running turn is followed");

    // Live events from the watch, overlapping the pages.
    let rest = w.watch_until(
        &s,
        early.last().unwrap()["seq"].as_i64().unwrap(),
        T,
        is_terminal,
    );
    assert!(
        rest.iter()
            .any(|e| e["kind"] == "stream.frame" && e["seq"].as_i64().unwrap() > paged_to),
        "frames arrived live, after the pages"
    );
    for e in early.iter().chain(rest.iter()) {
        live.live(&to_event(e));
    }
    let want = expected(&home, &s);
    assert!(want.len() > 60, "every chunk: {}", want.len());
    assert_eq!(
        shown(&live.chunks(1), &s),
        want,
        "live view matches the log"
    );

    // Restart the daemon and reopen from the log.
    drop(c);
    drop(w);
    stop(&home, d);
    let _d2 = home.start_daemon();
    let mut c = Client::connect(&home);
    let snap = c.call(json!({"type": "snapshot", "session": s}));
    assert_eq!(snap["turns"][0]["status"], "done");
    let mut reopened = Inspector::open(s.clone(), head("done"), 1, true);
    load(&mut reopened, &mut c, &s);
    assert!(!reopened.follow, "a finished turn is not followed");
    assert_eq!(shown(&reopened.chunks(1), &s), want, "same after restart");
}
