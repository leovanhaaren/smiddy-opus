//! S3 capacity sweep: key echo and session switch latency, and memory, with
//! D dormant sessions and A active streams.
//!
//! For each D in `--dormant` and A in 1, 2, 4, ... up to `--max-active`,
//! every run gets a fresh `SMIDDY_HOME` under /tmp with the local fixture
//! provider. Setup over the protocol creates, in creation order: D dormant
//! sessions with one short settled turn each, a quiet session Q with one
//! short turn, then the stream sessions S1..SA (S1 gets a short warm turn
//! last, so a client started without arguments opens it). The real `smiddy`
//! client runs in a 24x80 pseudo terminal on S1; then each stream session
//! gets a long fixture reply from its own protocol client. Only S1's reply
//! words are padded with `~`, so its screen is told apart from the others.
//!
//! Before timing, the bench waits until the Workspace header counts every
//! session, moves the selection to S1 explicitly and checks the highlighted
//! row is S1 (open in the conversation).
//!
//! While the streams run, the bench repeats blocks of:
//!   - key echo: type one letter into S1's composer and time until the
//!     parsed screen's composer row equals everything typed in the block
//!     (each sample's expected text is unique), then a short pause;
//!   - a lost-key check (the row equals the typed text), Ctrl+U to clear;
//!   - daemon and client RSS (`ps`, bounded) and each stream's committed
//!     `stream.frame` events since the last block (protocol `events`);
//!   - two switches: Ctrl+P, Up, Enter, Enter to Q (until Q's prompt shows
//!     with nothing streaming, outside the Workspace), then Ctrl+P, Down,
//!     Enter, Enter back to S1 (until S1's padded streaming reply shows);
//!     then, untimed, the Workspace must show S1 selected and open.
//!
//! Times run from writing the first byte to the PTY until the
//! vt100 parse of the client's output shows the result, polled every
//! 250 us. The parse is not physical paint. A result first seen after its
//! deadline counts as a timeout.
//!
//! A point passes when, over all its runs, key echo p95 <= 32 ms, switch
//! p95 <= 100 ms, no key was lost, no wait timed out, every switch landed on
//! its target, every stream committed frames throughout the measured window
//! and still ran at its end, and teardown succeeded. Samples are kept when a
//! run fails, including in teardown. Per D the sweep stops at the first
//! failing A. Run through `bench/capacity.sh`.

#[path = "../tests/common/mod.rs"]
mod common;

use common::*;
use serde_json::{json, Value};
use std::io::Write;
use std::time::{Duration, Instant};

const ECHO_GATE_MS: f64 = 32.0;
const SWITCH_GATE_MS: f64 = 100.0;
const ECHO_TIMEOUT: Duration = Duration::from_secs(2);
const SWITCH_TIMEOUT: Duration = Duration::from_secs(5);
const SETUP_TIMEOUT: Duration = Duration::from_secs(120);
/// Untimed checks that the selection is on S1.
const VERIFY_TIMEOUT: Duration = Duration::from_secs(5);
const PS_TIMEOUT: Duration = Duration::from_secs(5);
/// A stream with no committed frame for this long has stalled.
const STALL_LIMIT: Duration = Duration::from_secs(5);
/// Letters typed per block before the composer is checked and cleared; a
/// block stays on one composer row at 80 columns.
const BLOCK_KEYS: usize = 20;
/// Pause after each echo, roughly a fast typist.
const KEY_GAP: Duration = Duration::from_millis(30);
/// Dormant sessions submitted before waiting for them to settle.
const CREATE_BATCH: usize = 50;
const MAX_DORMANT: usize = 10_000;
const MAX_ACTIVE: usize = 256;
/// Streams outlast the measurement by this much, so none ends early.
const STREAM_SLACK_SECS: u64 = 60;
const MAX_STREAM_WORDS: u64 = 200_000;
const QUIET: &str = "you: quietzone";
const STREAMING: &str = "[streaming...]";
const WORKSPACE: &str = "Workspace ·";
/// S1's first prompt, so its Workspace title.
const S1_TITLE: &str = "warms1";
/// S1's reply words are padded to this many bytes with `~` (at least four
/// for words up to `MAX_STREAM_WORDS`); no other session shows `~`.
const S1_PAD: usize = 16;
const S1_MARK: &str = "~~~~";

struct Opts {
    runs: usize,
    samples: usize,
    duration_secs: u64,
    dormant: Vec<usize>,
    max_active: usize,
    word_delay_ms: u64,
    out: Option<std::path::PathBuf>,
}

fn parse() -> Opts {
    let mut o = Opts {
        runs: 3,
        samples: 2000,
        duration_secs: 10,
        dormant: vec![0, 100, 1000],
        max_active: 64,
        word_delay_ms: 20,
        out: None,
    };
    let args: Vec<String> = std::env::args().skip(1).collect();
    let mut it = args.iter();
    while let Some(a) = it.next() {
        let mut val = || -> String {
            it.next()
                .cloned()
                .unwrap_or_else(|| panic!("{a} needs a value"))
        };
        let num = |v: String| -> usize {
            v.parse()
                .unwrap_or_else(|_| panic!("{a} needs a number, got {v:?}"))
        };
        match a.as_str() {
            "--runs" => o.runs = num(val()),
            "--samples" => o.samples = num(val()),
            "--duration-secs" => o.duration_secs = num(val()) as u64,
            "--dormant" => o.dormant = val().split(',').map(|v| num(v.to_string())).collect(),
            "--max-active" => o.max_active = num(val()),
            "--word-delay-ms" => o.word_delay_ms = num(val()) as u64,
            "--out" => o.out = Some(val().into()),
            "--help" | "-h" => {
                eprintln!(
                    "capacity_bench [--runs 3] [--samples 2000] [--duration-secs 10] \
                     [--dormant 0,100,1000] [--max-active 64] [--word-delay-ms 20] [--out FILE]"
                );
                std::process::exit(0);
            }
            other => panic!("unknown option {other}"),
        }
    }
    assert!(o.runs >= 1 && o.runs <= 100, "--runs 1..100");
    assert!(
        o.samples >= 1 && o.samples <= 100_000,
        "--samples 1..100000"
    );
    assert!(
        o.duration_secs >= 1 && o.duration_secs <= 3600,
        "--duration-secs 1..3600"
    );
    assert!(
        o.max_active >= 1 && o.max_active <= MAX_ACTIVE,
        "--max-active 1..{MAX_ACTIVE}"
    );
    assert!(
        o.word_delay_ms >= 1 && o.word_delay_ms <= 1000,
        "--word-delay-ms 1..1000"
    );
    assert!(
        !o.dormant.is_empty() && o.dormant.iter().all(|&d| d <= MAX_DORMANT),
        "--dormant values 0..{MAX_DORMANT}"
    );
    o
}

/// Resident memory of a running process through `ps`, bounded by
/// `PS_TIMEOUT`; failures are errors, never zero.
fn rss_kib(pid: i32) -> Result<u64, String> {
    let mut cmd = std::process::Command::new("ps");
    cmd.args(["-o", "rss=", "-p", &pid.to_string()])
        .stdin(std::process::Stdio::null())
        .stdout(std::process::Stdio::piped())
        .stderr(std::process::Stdio::null());
    let mut child = OwnedChild(Some(spawn_child(&mut cmd).map_err(|e| format!("ps: {e}"))?));
    let deadline = Instant::now() + PS_TIMEOUT;
    loop {
        match child.0.as_mut().unwrap().try_wait() {
            Ok(Some(_)) => break,
            Ok(None) if Instant::now() > deadline => {
                return Err(format!("ps did not finish within {PS_TIMEOUT:?}"));
            }
            Ok(None) => std::thread::sleep(Duration::from_millis(1)),
            Err(e) => return Err(format!("ps: {e}")),
        }
    }
    // One short line: the pipe cannot have filled before `ps` exited.
    let out = child
        .0
        .take()
        .unwrap()
        .wait_with_output()
        .map_err(|e| format!("ps: {e}"))?;
    if !out.status.success() {
        return Err(format!("ps failed for pid {pid}"));
    }
    String::from_utf8_lossy(&out.stdout)
        .trim()
        .parse()
        .map_err(|_| format!("cannot measure RSS of pid {pid}"))
}

/// A child this bench spawned, killed and reaped through its own handle
/// when dropped unfinished (a hung `ps`, or a panic).
struct OwnedChild(Option<std::process::Child>);

impl Drop for OwnedChild {
    fn drop(&mut self) {
        if let Some(mut c) = self.0.take() {
            let _ = c.kill();
            let _ = c.wait();
        }
    }
}

fn file_size(p: &std::path::Path) -> Result<Option<u64>, String> {
    match std::fs::metadata(p) {
        Ok(m) => Ok(Some(m.len())),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(None),
        Err(e) => Err(format!("cannot measure {}: {e}", p.display())),
    }
}

/// Database and WAL sizes. An absent WAL is legitimate (checkpointed away
/// or not created yet); an absent database is an error.
fn db_bytes(home: &Home) -> Result<Value, String> {
    let db = file_size(&home.db())?.ok_or("the event database is missing")?;
    let wal = file_size(&home.db().with_extension("sqlite-wal"))?;
    Ok(json!({"db": db, "wal": wal.unwrap_or(0), "wal_present": wal.is_some()}))
}

fn pick(v: &[f64], q: f64) -> f64 {
    v[((v.len() as f64 - 1.0) * q).round() as usize]
}

fn stats(v: &[f64]) -> Value {
    if v.is_empty() {
        return Value::Null;
    }
    let mut v = v.to_vec();
    v.sort_by(|a, b| a.partial_cmp(b).unwrap());
    json!({
        "n": v.len(),
        "median": pick(&v, 0.5),
        "p95": pick(&v, 0.95),
        "worst": v[v.len() - 1],
    })
}

fn p95(v: &[f64]) -> Option<f64> {
    if v.is_empty() {
        return None;
    }
    let mut v = v.to_vec();
    v.sort_by(|a, b| a.partial_cmp(b).unwrap());
    Some(pick(&v, 0.95))
}

fn screen(pty: &Pty) -> String {
    pty.contents()
}

/// The composer's text row: the last screen row while the draft fits one.
fn composer_row(pty: &Pty) -> String {
    let p = pty.screen.lock().unwrap();
    let s = p.screen();
    let (rows, cols) = s.size();
    let row = s.rows(0, cols).nth(rows as usize - 1).unwrap_or_default();
    row.trim_end().to_string()
}

/// The Workspace list row drawn in reverse video (the focused selection).
/// The header (row 0) is reversed too; list rows start at row 2.
fn selected_row(pty: &Pty) -> Option<String> {
    let p = pty.screen.lock().unwrap();
    let s = p.screen();
    let (rows, cols) = s.size();
    let texts: Vec<String> = s.rows(0, cols).collect();
    (2..rows.saturating_sub(1))
        .find(|&r| s.cell(r, 0).is_some_and(|c| c.inverse()))
        .map(|r| texts[r as usize].clone())
}

/// S1's row, marked (second column) as the session open in the
/// conversation.
fn is_s1_row(row: &str) -> bool {
    row.contains(S1_TITLE) && row.chars().nth(1) == Some('·')
}

/// Poll `f` until it holds; the time since `t0`, or None once more than
/// `timeout` has passed, also when `f` first holds on that late poll.
fn time_until(t0: Instant, timeout: Duration, mut f: impl FnMut() -> bool) -> Option<f64> {
    loop {
        let ok = f();
        let elapsed = t0.elapsed();
        if elapsed > timeout {
            return None;
        }
        if ok {
            return Some(elapsed.as_secs_f64() * 1000.0);
        }
        std::thread::sleep(Duration::from_micros(250));
    }
}

fn open_new(c: &mut Client) -> String {
    let r = c.call(json!({"type": "open", "new": true}));
    r["session"]
        .as_str()
        .unwrap_or_else(|| panic!("open new: {r}"))
        .to_string()
}

fn submit(c: &mut Client, cmd: &str, session: &str, text: &str) {
    let r = c.submit(cmd, session, text);
    assert_eq!(r["type"], "admitted", "submit {cmd}: {r}");
}

/// Running replies and the high-water seq.
fn status(c: &mut Client) -> Result<(usize, i64), String> {
    let r = c.call(json!({"type": "status"}));
    match (r["running"].as_array(), r["high_water"].as_i64()) {
        (Some(run), Some(h)) => Ok((run.len(), h)),
        _ => Err(format!("status: {r}")),
    }
}

/// Wait until the daemon runs exactly `n` replies.
fn wait_running(c: &mut Client, n: usize, timeout: Duration) {
    let deadline = Instant::now() + timeout;
    loop {
        let r = status(c).unwrap_or_else(|e| panic!("{e}")).0;
        if r == n {
            return;
        }
        assert!(
            Instant::now() < deadline,
            "{r} replies running, waited for {n}"
        );
        std::thread::sleep(Duration::from_millis(10));
    }
}

/// Every session summary, in creation order (bounded paging).
fn all_sessions(c: &mut Client) -> Vec<Value> {
    let mut out = Vec::new();
    let mut after: Option<i64> = None;
    for _ in 0..10_000 {
        let r = c.call(json!({"type": "sessions", "after": after}));
        let page = r["sessions"]
            .as_array()
            .unwrap_or_else(|| panic!("sessions: {r}"))
            .clone();
        after = page.last().and_then(|s| s["order"].as_i64()).or(after);
        out.extend(page);
        if r["more"] != json!(true) {
            return out;
        }
    }
    panic!("sessions paging did not end");
}

struct Setup {
    stream_sessions: Vec<String>,
    total_sessions: usize,
    setup_ms: f64,
}

/// Dormant sessions, Q, and the stream sessions; all settled, S1 last.
fn populate(home: &Home, d: usize, a: usize) -> Setup {
    let t0 = Instant::now();
    let mut c = Client::connect(home);
    let mut i = 0;
    while i < d {
        let end = (i + CREATE_BATCH).min(d);
        for n in i..end {
            let s = open_new(&mut c);
            submit(
                &mut c,
                &format!("d{n}"),
                &s,
                &format!("dormant {n} #words=3 #delay=0"),
            );
        }
        wait_running(&mut c, 0, SETUP_TIMEOUT);
        i = end;
    }
    let q = open_new(&mut c);
    submit(&mut c, "q", &q, "quietzone #words=3 #delay=0");
    let streams: Vec<String> = (0..a).map(|_| open_new(&mut c)).collect();
    wait_running(&mut c, 0, SETUP_TIMEOUT);
    submit(
        &mut c,
        "w1",
        &streams[0],
        &format!("{S1_TITLE} #words=3 #delay=0"),
    );
    wait_running(&mut c, 0, SETUP_TIMEOUT);
    let list = all_sessions(&mut c);
    let total = d + 1 + a;
    assert_eq!(list.len(), total, "session count after setup");
    let settled = list.iter().filter(|s| s["status"] == "done").count();
    assert_eq!(
        settled,
        d + 2,
        "dormant, Q and S1 settled; streams 2..A new"
    );
    Setup {
        stream_sessions: streams,
        total_sessions: total,
        setup_ms: t0.elapsed().as_secs_f64() * 1000.0,
    }
}

/// Committed reply-text progress of one stream session in the measured
/// window, timed by the events' own `ts` (wall-clock ms at commit, on the
/// same machine as the bench), never by when a check read them.
struct Progress {
    session: String,
    cursor: i64,
    frames: u64,
    /// `ts` of the last reply-text frame, or the window's start.
    last_ms: i64,
    longest_gap_ms: i64,
}

impl Progress {
    fn new(session: String, start_hw: i64, start_ms: i64) -> Progress {
        Progress {
            session,
            cursor: start_hw,
            frames: 0,
            last_ms: start_ms,
            longest_gap_ms: 0,
        }
    }

    /// Count the reply-text frames of a page of this session's events, up
    /// to seq `bound`. Returns whether the page reached past `bound` (or
    /// ended the session's committed events).
    fn observe(&mut self, events: &[Value], bound: i64) -> bool {
        for e in events {
            let Some(seq) = e["seq"].as_i64() else {
                continue;
            };
            if seq > bound {
                return true;
            }
            self.cursor = self.cursor.max(seq);
            if is_text_frame(e) {
                let ts = e["ts"].as_i64().unwrap_or(self.last_ms);
                self.longest_gap_ms = self.longest_gap_ms.max(ts - self.last_ms);
                self.last_ms = self.last_ms.max(ts);
                self.frames += 1;
            }
        }
        self.cursor >= bound
    }

    /// Close the window at `end_ms`: the stretch after the last frame counts.
    fn finish(&mut self, end_ms: i64) {
        self.longest_gap_ms = self.longest_gap_ms.max(end_ms - self.last_ms);
    }

    fn problem(&self, name: &str) -> Option<String> {
        if self.frames == 0 {
            Some(format!("stream {name} committed no frame while measured"))
        } else if self.longest_gap_ms > STALL_LIMIT.as_millis() as i64 {
            Some(format!(
                "stream {name} committed no frame for {} ms",
                self.longest_gap_ms
            ))
        } else {
            None
        }
    }
}

/// Keep-alive comments are committed as `stream.frame` too; only frames that
/// advance the reply text are progress.
fn is_text_frame(e: &Value) -> bool {
    let d = &e["data"];
    e["kind"] == "stream.frame" && d["text_end"].as_i64() > d["text_start"].as_i64()
}

/// Pages read per stream in one check.
const PROGRESS_PAGES: usize = 64;

/// Read each stream's events committed since its cursor, up to seq
/// `bound`, and count its reply-text frames. During the window a check
/// reads one page per stream (a full page continues at the next check);
/// with `drain` it reads up to `bound`, at most `PROGRESS_PAGES` pages.
/// The client's capture of the exchange is dropped after each page.
fn check_progress(
    ctl: &mut Client,
    streams: &mut [Progress],
    bound: i64,
    drain: bool,
) -> Result<(), String> {
    for p in streams.iter_mut() {
        for page in 0.. {
            if p.cursor >= bound {
                break;
            }
            if page == PROGRESS_PAGES {
                return Err(format!("{}: events not read through {bound}", p.session));
            }
            let r = ctl.call(
                json!({"type": "events", "session": p.session, "after": p.cursor, "limit": 512}),
            );
            ctl.received.clear();
            ctl.sent.clear();
            let events = r["events"]
                .as_array()
                .ok_or_else(|| format!("events: {r}"))?;
            // An empty page: nothing of this session is committed past its
            // cursor, up to the bound.
            if p.observe(events, bound) || events.is_empty() || !drain {
                break;
            }
        }
    }
    Ok(())
}

#[derive(Default)]
struct Run {
    echo_ms: Vec<f64>,
    /// (to Q or back to S1, first switch of that direction, ms)
    switch_ms: Vec<(&'static str, bool, f64)>,
    lost_keys: Vec<String>,
    timeouts: Vec<String>,
    /// A switch back that did not leave S1 selected and open.
    wrong_session: Vec<String>,
    /// What ended the run early (a panic in setup, `ps`, the protocol).
    errors: Vec<String>,
    /// Teardown failures; the samples stay valid and are kept.
    cleanup_errors: Vec<String>,
    /// Per stream session S1..SA: frames committed while measured, and the
    /// longest stretch of commit time without a new one.
    stream_frames: Vec<u64>,
    stream_longest_gap_ms: Vec<f64>,
    stream_problems: Vec<String>,
    streams_running_at_end: Option<usize>,
    daemon_rss_kib: Vec<f64>,
    client_rss_kib: Vec<f64>,
    setup_ms: f64,
    measured_ms: f64,
    db_live: Value,
    db_after_stop: Value,
}

impl Run {
    fn json(&self) -> Value {
        json!({
            "setup_ms": self.setup_ms,
            "measured_ms": self.measured_ms,
            "echo_ms": stats(&self.echo_ms),
            "switch_ms": stats(&self.switch_ms.iter().map(|s| s.2).collect::<Vec<_>>()),
            "lost_keys": self.lost_keys,
            "timeouts": self.timeouts,
            "wrong_session": self.wrong_session,
            "errors": self.errors,
            "cleanup_errors": self.cleanup_errors,
            "streams_running_at_end": self.streams_running_at_end,
            "stream_frames": self.stream_frames,
            "stream_longest_gap_ms": self.stream_longest_gap_ms,
            "stream_problems": self.stream_problems,
            "daemon_rss_kib": stats(&self.daemon_rss_kib),
            "client_rss_kib": stats(&self.client_rss_kib),
            "db_live_bytes": self.db_live,
            "db_after_stop_bytes": self.db_after_stop,
            "raw": {
                "echo_ms": self.echo_ms,
                "switch": self.switch_ms.iter().map(|(to, first, ms)| json!({"to": to, "first": first, "ms": ms})).collect::<Vec<_>>(),
                "daemon_rss_kib": self.daemon_rss_kib,
                "client_rss_kib": self.client_rss_kib,
            },
        })
    }

    /// Why this run fails its point; empty when it does not.
    fn reasons(&self, active: usize) -> Vec<String> {
        let mut r = self.errors.clone();
        if !self.lost_keys.is_empty() {
            r.push(format!("lost keys: {}", self.lost_keys.join("; ")));
        }
        r.extend(self.timeouts.iter().cloned());
        r.extend(self.wrong_session.iter().cloned());
        r.extend(self.stream_problems.iter().cloned());
        match self.streams_running_at_end {
            Some(n) if n == active => {}
            Some(n) => r.push(format!(
                "{n} of {active} streams running at the end (invalid)"
            )),
            None if self.errors.is_empty() => {
                r.push("streams running at the end not measured".into())
            }
            None => {}
        }
        r.extend(self.cleanup_errors.iter().map(|e| format!("cleanup: {e}")));
        r
    }
}

fn panic_text(e: Box<dyn std::any::Any + Send>) -> String {
    e.downcast_ref::<String>()
        .cloned()
        .or_else(|| e.downcast_ref::<&str>().map(|s| s.to_string()))
        .unwrap_or_else(|| "panic".into())
}

/// One teardown step: its failure or panic is recorded in `errors`, and
/// later steps still run.
fn cleanup<T>(
    errors: &mut Vec<String>,
    what: &str,
    f: impl FnOnce() -> Result<T, String>,
) -> Option<T> {
    match std::panic::catch_unwind(std::panic::AssertUnwindSafe(f)) {
        Ok(Ok(v)) => Some(v),
        Ok(Err(e)) => {
            errors.push(format!("{what}: {e}"));
            None
        }
        Err(e) => {
            errors.push(format!("{what}: {}", panic_text(e)));
            None
        }
    }
}

/// Switch with Ctrl+P, `arrow`, Enter, Enter; time until `shown` holds
/// outside the Workspace.
fn switch(
    pty: &mut Pty,
    run: &mut Run,
    to: &'static str,
    arrow: &str,
    first: bool,
    shown: impl Fn(&str) -> bool,
) -> bool {
    let t0 = Instant::now();
    pty.type_text(&format!("\x10{arrow}\r\r"));
    match time_until(t0, SWITCH_TIMEOUT, || {
        let s = screen(pty);
        !s.contains(WORKSPACE) && shown(&s)
    }) {
        Some(ms) => {
            run.switch_ms.push((to, first, ms));
            true
        }
        None => {
            run.timeouts.push(format!(
                "switch to {to} not shown within {SWITCH_TIMEOUT:?}"
            ));
            // The screen goes to the log only, for diagnosis.
            eprintln!("switch to {to} timed out; screen:\n{}", screen(pty));
            false
        }
    }
}

/// Untimed: open the Workspace, require every session listed and the
/// highlighted row to be S1, open in the conversation; then close it. So
/// the conversation shows S1, and Up from the selection reaches Q.
fn verify_on_s1(pty: &mut Pty, total: usize) -> Result<(), String> {
    let header = format!("{WORKSPACE} {total} sessions");
    pty.type_text("\x10");
    let ok = time_until(Instant::now(), VERIFY_TIMEOUT, || {
        screen(pty).contains(&header) && selected_row(pty).is_some_and(|r| is_s1_row(&r))
    });
    let seen = (screen(pty), selected_row(pty));
    pty.type_text("\x1b");
    let closed = time_until(Instant::now(), VERIFY_TIMEOUT, || {
        !screen(pty).contains(WORKSPACE)
    });
    match (ok, closed) {
        (Some(_), Some(_)) => Ok(()),
        (None, _) => {
            eprintln!("selection not on S1; screen:\n{}", seen.0);
            Err(format!("selection not on S1: highlighted row {:?}", seen.1))
        }
        (_, None) => Err("the Workspace did not close".into()),
    }
}

/// Fill `run`; when this panics, the samples gathered so far stay in it.
fn measure(o: &Opts, fixture: &FixtureProvider, d: usize, a: usize, run: &mut Run) {
    let home = Home::with_fixture(fixture);
    home.spawn_daemon_detached();
    let setup = populate(&home, d, a);
    run.setup_ms = setup.setup_ms;

    let mut pty = Pty::spawn(home.command(), 24, 80);
    // The status line may drop `connected` for the attention counter; the
    // attached transcript proves the attach.
    pty.wait_for(&format!("you: {S1_TITLE}"), SETUP_TIMEOUT);

    // Total stream bytes are bounded by words x A x the padded word size.
    let words =
        ((o.duration_secs + STREAM_SLACK_SECS) * 1000 / o.word_delay_ms).clamp(1, MAX_STREAM_WORDS);
    let mut streamers: Vec<Client> = Vec::with_capacity(a);
    for (i, s) in setup.stream_sessions.iter().enumerate() {
        let mut c = Client::connect(&home);
        let pad = if i == 0 {
            format!(" #pad={S1_PAD}")
        } else {
            String::new()
        };
        submit(
            &mut c,
            &format!("st{i}"),
            s,
            &format!("stream {i} #words={words} #delay={}{pad}", o.word_delay_ms),
        );
        streamers.push(c);
    }
    let mut ctl = Client::connect(&home);
    wait_running(&mut ctl, a, SETUP_TIMEOUT);
    pty.wait_for_fn(SETUP_TIMEOUT, |s| {
        s.contains(STREAMING) && s.contains(S1_MARK)
    });

    // Warm-up. A selection made while the list was still paging in can rest
    // on a dormant session (the suspected cause of the earlier D=1000
    // switch timeout), so wait for the full list, then select S1
    // explicitly: End, then Up past SA..S2 (creation order), and check.
    pty.type_text("\x10");
    pty.wait_for(
        &format!("{WORKSPACE} {} sessions", setup.total_sessions),
        SETUP_TIMEOUT,
    );
    pty.type_text(&format!("\x1b[F{}", "\x1b[A".repeat(a - 1)));
    pty.wait_for_fn(SETUP_TIMEOUT, |_| {
        selected_row(&pty).is_some_and(|r| is_s1_row(&r))
    });
    pty.type_text("\x1b");
    pty.wait_for_fn(SETUP_TIMEOUT, |s| {
        !s.contains(WORKSPACE) && s.contains(S1_MARK)
    });
    verify_on_s1(&mut pty, setup.total_sessions).unwrap_or_else(|e| panic!("warm-up: {e}"));

    // Pids are only read here for `ps`; nothing is signalled through them.
    let daemon_pid = home.answering_pid().expect("daemon running");
    let client_pid = pty.child.id() as i32;
    let letters: Vec<char> = ('a'..='z').collect();
    // The window is bounded by the log's high water at its start and end;
    // frame gaps are measured on the events' commit timestamps.
    let (_, start_hw) = status(&mut ctl).unwrap_or_else(|e| panic!("{e}"));
    let start_ms = smiddy::ids::now_ms();
    let started = Instant::now();
    let mut progress: Vec<Progress> = setup
        .stream_sessions
        .iter()
        .map(|s| Progress::new(s.clone(), start_hw, start_ms))
        .collect();
    let duration = Duration::from_secs(o.duration_secs);
    let max_blocks = o.samples.div_ceil(BLOCK_KEYS);
    let mut typed_total = 0usize;
    'blocks: for block in 0..max_blocks {
        let mut typed = String::new();
        for _ in 0..BLOCK_KEYS {
            let c = letters[typed_total % letters.len()];
            typed_total += 1;
            typed.push(c);
            let t0 = Instant::now();
            pty.type_text(&c.to_string());
            match time_until(t0, ECHO_TIMEOUT, || composer_row(&pty) == typed) {
                Some(ms) => run.echo_ms.push(ms),
                None => {
                    let row = composer_row(&pty);
                    if typed.starts_with(&row) || row.len() < typed.len() {
                        run.lost_keys
                            .push(format!("typed {typed:?}, composer shows {row:?}"));
                    } else {
                        run.timeouts
                            .push(format!("echo of {typed:?} timed out; composer {row:?}"));
                    }
                    break 'blocks;
                }
            }
            std::thread::sleep(KEY_GAP);
            if run.echo_ms.len() >= o.samples {
                break;
            }
        }
        // Lost-key check on the settled row, then clear the composer.
        std::thread::sleep(KEY_GAP);
        let row = composer_row(&pty);
        if row != typed {
            run.lost_keys
                .push(format!("typed {typed:?}, composer settled on {row:?}"));
            break;
        }
        pty.type_text("\x15");
        if time_until(Instant::now(), ECHO_TIMEOUT, || {
            composer_row(&pty).is_empty()
        })
        .is_none()
        {
            run.timeouts
                .push("Ctrl+U did not clear the composer".into());
            break;
        }
        match (rss_kib(daemon_pid), rss_kib(client_pid)) {
            (Ok(dr), Ok(cr)) => {
                run.daemon_rss_kib.push(dr as f64);
                run.client_rss_kib.push(cr as f64);
            }
            (e1, e2) => {
                run.errors.push(format!("RSS: {e1:?} {e2:?}"));
                break;
            }
        }
        if let Err(e) = check_progress(&mut ctl, &mut progress, i64::MAX, false) {
            run.errors.push(e);
            break;
        }
        // Q is settled: its prompt shows and nothing streams on screen.
        if !switch(&mut pty, run, "quiet", "\x1b[A", block == 0, |s| {
            s.contains(QUIET) && !s.contains(STREAMING)
        }) {
            break;
        }
        std::thread::sleep(KEY_GAP);
        // S1 itself, not just any stream: only its words carry `~`.
        if !switch(&mut pty, run, "stream", "\x1b[B", false, |s| {
            s.contains(STREAMING) && s.contains(S1_MARK) && !s.contains(QUIET)
        }) {
            break;
        }
        if let Err(e) = verify_on_s1(&mut pty, setup.total_sessions) {
            run.wrong_session.push(e);
            break;
        }
        std::thread::sleep(KEY_GAP);
        if started.elapsed() >= duration || run.echo_ms.len() >= o.samples {
            break;
        }
    }
    run.measured_ms = started.elapsed().as_secs_f64() * 1000.0;

    // While the streams still run: their count, their progress through the
    // window's end, the disk.
    match status(&mut ctl) {
        Ok((n, end_hw)) => {
            let end_ms = smiddy::ids::now_ms();
            run.streams_running_at_end = Some(n);
            match check_progress(&mut ctl, &mut progress, end_hw, true) {
                Ok(()) => {
                    for (i, p) in progress.iter_mut().enumerate() {
                        p.finish(end_ms);
                        run.stream_problems
                            .extend(p.problem(&format!("S{}", i + 1)));
                    }
                }
                Err(e) => run.errors.push(e),
            }
        }
        Err(e) => run.errors.push(e),
    }
    run.stream_frames = progress.iter().map(|p| p.frames).collect();
    run.stream_longest_gap_ms = progress.iter().map(|p| p.longest_gap_ms as f64).collect();
    match db_bytes(&home) {
        Ok(v) => run.db_live = v,
        Err(e) => run.errors.push(format!("disk while streaming: {e}")),
    }

    // Teardown: every step runs and records its own failure.
    drop(pty);
    drop(streamers);
    let errors = &mut run.cleanup_errors;
    let cancelled = cleanup(errors, "cancel", || {
        let r = ctl.call(json!({"type": "cancel"}));
        match r["type"].as_str() {
            Some("cancelled") => Ok(()),
            Some("error") if r["code"] == "idle" => {
                Err("streams ended early (nothing was running to cancel)".to_string())
            }
            _ => Err(format!("unexpected answer {r}")),
        }
    });
    if cancelled.is_some() {
        cleanup(errors, "wait for cancel", || {
            wait_running(&mut ctl, 0, SETUP_TIMEOUT);
            Ok(())
        });
    }
    drop(ctl);
    cleanup(errors, "stop", || {
        if home.stop_detached_daemon(SETUP_TIMEOUT) {
            Ok(())
        } else {
            Err("the daemon did not stop on request".to_string())
        }
    });
    if let Some(v) = cleanup(errors, "disk after stop", || db_bytes(&home)) {
        run.db_after_stop = v;
    }
}

/// One run of a point. A panic fails the run but keeps its samples; the
/// guards (Pty, Home, clients) dropped while unwinding clean up.
fn run_once(o: &Opts, fixture: &FixtureProvider, d: usize, a: usize) -> Run {
    let mut run = Run::default();
    if let Err(e) = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        measure(o, fixture, d, a, &mut run)
    })) {
        run.errors.push(panic_text(e));
    }
    run
}

/// The result file, created before the sweep starts: a new file only,
/// never an existing file or a symlink, readable by its owner only.
fn create_out(p: &std::path::Path) -> std::fs::File {
    use std::os::unix::fs::OpenOptionsExt;
    std::fs::OpenOptions::new()
        .write(true)
        .create_new(true)
        .mode(0o600)
        .custom_flags(libc::O_NOFOLLOW)
        .open(p)
        .unwrap_or_else(|e| {
            panic!(
                "cannot create {} as a new file: {e}; use a new path in a private directory",
                p.display()
            )
        })
}

fn active_steps(max: usize) -> Vec<usize> {
    let mut v = Vec::new();
    let mut a = 1;
    while a <= max {
        v.push(a);
        a *= 2;
    }
    if v.last() != Some(&max) {
        v.push(max);
    }
    v
}

fn main() {
    let o = parse();
    // Before any work, so a bad path fails at once.
    let mut out = o.out.as_deref().map(create_out);
    let fixture = FixtureProvider::start_with(smiddy::dev::FixtureDefaults {
        record: false,
        ..Default::default()
    })
    .unwrap();
    let mut report = json!({
        "method": {
            "runs": o.runs,
            "duration_secs_per_run": o.duration_secs,
            "max_echo_samples_per_run": o.samples,
            "dormant": o.dormant,
            "max_active": o.max_active,
            "stream": format!("fixture reply, one word every {} ms per stream, outlasting the run by {STREAM_SLACK_SECS} s", o.word_delay_ms),
            "dormant_session": "one settled turn of 3 words",
            "pty": "24x80, vt100 parse polled every 250 us",
            "echo": format!("{BLOCK_KEYS} letters per block, {} ms pause after each echo, composer cleared with Ctrl+U between blocks", KEY_GAP.as_millis()),
            "switch": "Ctrl+P, Up or Down, Enter, Enter as one write; until Q's prompt (nothing streaming) or S1's padded streaming reply shows outside the Workspace; then, untimed, the Workspace must highlight S1 as the open session",
            "warm_up": "Workspace header counts every session, selection moved to S1 and checked before timing",
            "streams": format!("each stream must commit reply-text stream.frame events in the measured window (seq after the start high water through the end high water, read over the protocol), with no gap over {} s between their commit timestamps or from the window's edges, and still run at its end", STALL_LIMIT.as_secs()),
            "db_live": "database and WAL sizes sampled while the streams still run, before cancel",
            "gates": {"echo_p95_ms": ECHO_GATE_MS, "switch_p95_ms": SWITCH_GATE_MS, "lost_keys": 0},
            "note": "the research contract asks 5 min x 3 runs per point; shorter runs are a first sweep",
        },
        "points": [],
        "per_dormant": [],
    });
    let mut table = Vec::new();
    for &d in &o.dormant {
        let mut highest = None;
        let mut first_failure = None;
        for a in active_steps(o.max_active) {
            let mut runs = Vec::new();
            let mut reasons = Vec::new();
            let (mut echo, mut sw, mut drss, mut crss) = (vec![], vec![], vec![], vec![]);
            for r in 0..o.runs {
                let run = run_once(&o, &fixture, d, a);
                let why = run.reasons(a);
                reasons.extend(why.iter().map(|w| format!("run {}: {w}", r + 1)));
                echo.extend(run.echo_ms.iter().copied());
                sw.extend(run.switch_ms.iter().map(|s| s.2));
                drss.extend(run.daemon_rss_kib.iter().copied());
                crss.extend(run.client_rss_kib.iter().copied());
                let j = run.json();
                eprintln!(
                    "D={d} A={a} run {}: echo {} switch {} frames {:?} {}",
                    r + 1,
                    j["echo_ms"],
                    j["switch_ms"],
                    run.stream_frames,
                    if why.is_empty() {
                        "ok".to_string()
                    } else {
                        format!("FAILED: {}", why.join("; "))
                    }
                );
                runs.push(j);
            }
            let echo_p95 = p95(&echo);
            let switch_p95 = p95(&sw);
            match echo_p95 {
                None => reasons.push("no key echo samples".into()),
                Some(p) if p > ECHO_GATE_MS => {
                    reasons.push(format!("key echo p95 {p:.1} ms > {ECHO_GATE_MS} ms"))
                }
                _ => {}
            }
            match switch_p95 {
                None => reasons.push("no switch samples".into()),
                Some(p) if p > SWITCH_GATE_MS => {
                    reasons.push(format!("switch p95 {p:.1} ms > {SWITCH_GATE_MS} ms"))
                }
                _ => {}
            }
            let pass = reasons.is_empty();
            let point = json!({
                "dormant": d,
                "active": a,
                "pass": pass,
                "reasons": reasons,
                "echo_ms": stats(&echo),
                "switch_ms": stats(&sw),
                "daemon_rss_kib": stats(&drss),
                "client_rss_kib": stats(&crss),
                "runs": runs,
            });
            eprintln!(
                "D={d} A={a}: {} echo {} switch {} {:?}",
                if pass { "PASS" } else { "FAIL" },
                point["echo_ms"],
                point["switch_ms"],
                point["reasons"]
            );
            let mut short = point.clone();
            short.as_object_mut().unwrap().remove("runs");
            table.push(short);
            report["points"].as_array_mut().unwrap().push(point);
            if pass {
                highest = Some(a);
            } else {
                first_failure = Some(json!({"active": a, "reasons": reasons}));
                break;
            }
        }
        let verdict = match (&highest, &first_failure) {
            (_, Some(_)) => "failed before or at the cap",
            (Some(_), None) => "lower bound, still passing at cap",
            (None, None) => "no point measured",
        };
        report["per_dormant"].as_array_mut().unwrap().push(json!({
            "dormant": d,
            "highest_passing_active": highest,
            "first_failure": first_failure,
            "verdict": verdict,
            "cap": o.max_active,
        }));
    }
    let text = serde_json::to_string_pretty(&report).unwrap();
    match &mut out {
        Some(f) => f
            .write_all(text.as_bytes())
            .and_then(|_| f.sync_all())
            .unwrap_or_else(|e| panic!("cannot write the results: {e}")),
        None => println!("{text}"),
    }
    eprintln!(
        "{}",
        serde_json::to_string_pretty(
            &json!({"points": table, "per_dormant": report["per_dormant"]})
        )
        .unwrap()
    );
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_result_seen_after_the_deadline_is_a_timeout() {
        let t0 = Instant::now();
        let late = time_until(t0, Duration::from_millis(5), || {
            std::thread::sleep(Duration::from_millis(20));
            true
        });
        assert_eq!(late, None);
        assert!(time_until(Instant::now(), Duration::from_secs(5), || true).is_some());
    }

    #[test]
    fn rss_is_measured_through_a_bounded_ps() {
        let me = std::process::id() as i32;
        assert!(rss_kib(me).unwrap() > 0);
    }

    #[test]
    fn results_go_to_a_new_private_file_only() {
        use std::os::unix::fs::PermissionsExt;
        let home = Home::new();
        let p = home.path.join("r.json");
        drop(create_out(&p));
        let mode = std::fs::metadata(&p).unwrap().permissions().mode() & 0o777;
        assert_eq!(mode, 0o600);
        let again = std::panic::catch_unwind(|| create_out(&p));
        assert!(again.is_err(), "an existing file is refused");
        let target = home.path.join("target");
        let link = home.path.join("link");
        std::os::unix::fs::symlink(&target, &link).unwrap();
        let via_link = std::panic::catch_unwind(|| create_out(&link));
        assert!(via_link.is_err(), "a symlink is refused");
        assert!(!target.exists(), "nothing is created through the link");
    }

    #[test]
    fn an_absent_wal_is_fine_an_absent_database_is_not() {
        let home = Home::new();
        assert!(db_bytes(&home).is_err());
        std::fs::create_dir_all(home.db().parent().unwrap()).unwrap();
        std::fs::write(home.db(), b"x").unwrap();
        let v = db_bytes(&home).unwrap();
        assert_eq!(v["db"], 1);
        assert_eq!(v["wal_present"], false);
    }

    #[test]
    fn a_teardown_failure_keeps_the_samples_and_fails_the_run() {
        let mut run = Run {
            echo_ms: vec![1.0, 2.0],
            streams_running_at_end: Some(2),
            ..Run::default()
        };
        let errors = &mut run.cleanup_errors;
        let none: Option<()> = cleanup(errors, "cancel", || {
            Err("streams ended early (nothing was running to cancel)".into())
        });
        assert!(none.is_none());
        let after = cleanup(errors, "stop", || -> Result<u8, String> { panic!("boom") });
        assert!(after.is_none());
        let reasons = run.reasons(2);
        assert_eq!(
            reasons,
            vec![
                "cleanup: cancel: streams ended early (nothing was running to cancel)",
                "cleanup: stop: boom"
            ]
        );
        assert_eq!(run.json()["echo_ms"]["n"], 2);
    }

    #[test]
    fn only_frames_with_reply_text_count_as_progress() {
        let frame = |seq: i64, start: i64, end: i64| json!({"seq": seq, "kind": "stream.frame", "data": {"text_start": start, "text_end": end}});
        let mut p = Progress::new("s".into(), 0, 0);
        let keep_alive = [frame(7, 40, 40), frame(9, 40, 40)];
        p.observe(&keep_alive, i64::MAX);
        assert_eq!((p.frames, p.cursor), (0, 9));
        let text = [
            frame(10, 40, 46),
            json!({"seq": 11, "kind": "attempt.settled"}),
        ];
        p.observe(&text, i64::MAX);
        assert_eq!((p.frames, p.cursor), (1, 11));
    }

    fn text_frame(seq: i64, ts: i64) -> Value {
        json!({"seq": seq, "ts": ts, "kind": "stream.frame", "data": {"text_start": seq, "text_end": seq + 1}})
    }

    #[test]
    fn a_stall_between_commits_fails_however_the_checks_fall() {
        // Frames committed 0.1 s and 5.4 s into the window; checks that
        // read them 0.8 s and 5.6 s in would see only 4.8 s between reads.
        let mut p = Progress::new("s".into(), 10, 1_000);
        assert!(!p.observe(&[text_frame(11, 1_100)], i64::MAX));
        assert!(!p.observe(&[text_frame(12, 6_400)], i64::MAX));
        p.finish(6_600);
        assert_eq!(p.longest_gap_ms, 5_300);
        let why = p.problem("S1").expect("a stall fails");
        assert!(why.contains("5300 ms"), "{why}");

        let mut steady = Progress::new("s".into(), 10, 1_000);
        let frames: Vec<Value> = (0..60)
            .map(|i| text_frame(11 + i, 1_000 + i * 100))
            .collect();
        steady.observe(&frames, i64::MAX);
        steady.finish(7_000);
        assert_eq!(steady.problem("S1"), None);
    }

    #[test]
    fn the_window_ends_at_its_high_water_and_its_end_time_counts() {
        let mut p = Progress::new("s".into(), 10, 0);
        // Frames past the end high water are outside the window.
        assert!(p.observe(&[text_frame(11, 100), text_frame(13, 200)], 12));
        assert_eq!((p.frames, p.cursor), (1, 11));
        // A stream that stops committing stalls until the window's end.
        p.finish(5_200);
        assert!(p.problem("S1").is_some());
        let none = Progress::new("s".into(), 10, 0);
        assert!(none.problem("S2").unwrap().contains("no frame"));
    }

    /// A private socket directory under /tmp, removed on drop.
    struct PeerDir(std::path::PathBuf);

    impl Drop for PeerDir {
        fn drop(&mut self) {
            let _ = std::fs::remove_dir_all(&self.0);
        }
    }

    /// A fake daemon on one connection: answers `hello`, and `events` with
    /// at most 3 of `events` after the cursor. Ends when the client hangs up
    /// or after `MAX` requests.
    fn fake_peer(events: Vec<Value>) -> (PeerDir, std::thread::JoinHandle<usize>) {
        use std::io::{BufRead, BufReader};
        use std::os::unix::fs::PermissionsExt;
        const MAX: usize = 1_000;
        let dir = PeerDir(
            std::path::Path::new("/tmp").join(
                format!("smiddy-s3-{}", smiddy::ids::new_id("p"))
                    .chars()
                    .take(40)
                    .collect::<String>(),
            ),
        );
        std::fs::create_dir(&dir.0).unwrap();
        std::fs::create_dir(dir.0.join("run")).unwrap();
        std::fs::set_permissions(dir.0.join("run"), std::fs::Permissions::from_mode(0o700))
            .unwrap();
        let listener =
            std::os::unix::net::UnixListener::bind(dir.0.join("run/smiddy.sock")).unwrap();
        let peer = std::thread::spawn(move || {
            let (stream, _) = listener.accept().unwrap();
            stream
                .set_read_timeout(Some(Duration::from_secs(10)))
                .unwrap();
            let mut out = stream.try_clone().unwrap();
            let mut reader = BufReader::new(stream);
            let mut served = 0;
            for _ in 0..MAX {
                let mut line = String::new();
                if reader.read_line(&mut line).unwrap_or(0) == 0 {
                    break;
                }
                let r: Value = serde_json::from_str(&line).unwrap();
                let body = match r["type"].as_str() {
                    Some("hello") => {
                        json!({"type": "hello", "protocol": smiddy::protocol::PROTOCOL, "build": "t", "pid": 0})
                    }
                    _ => {
                        served += 1;
                        let after = r["after"].as_i64().unwrap();
                        let page: Vec<&Value> = events
                            .iter()
                            .filter(|e| e["seq"].as_i64().unwrap() > after)
                            .take(3)
                            .collect();
                        json!({"type": "events", "events": page, "high_water": 0})
                    }
                };
                let mut msg = body;
                msg["re"] = r["id"].clone();
                let mut bytes = msg.to_string().into_bytes();
                bytes.push(b'\n');
                if out.write_all(&bytes).is_err() {
                    break;
                }
            }
            served
        });
        (dir, peer)
    }

    #[test]
    fn progress_checks_drain_to_the_bound_and_keep_no_capture() {
        let events: Vec<Value> = (11..=30).map(|s| text_frame(s, s * 100)).collect();
        let (dir, peer) = fake_peer(events);
        let mut ctl = Client::connect_path(&dir.0);
        let mut p = [Progress::new("s".into(), 10, 1_000)];
        // During the window: one page per check.
        check_progress(&mut ctl, &mut p, i64::MAX, false).unwrap();
        assert_eq!((p[0].frames, p[0].cursor), (3, 13));
        assert!(ctl.received.is_empty() && ctl.sent.is_empty());
        // At its end: every page up to the end high water, none past it.
        check_progress(&mut ctl, &mut p, 25, true).unwrap();
        assert_eq!((p[0].frames, p[0].cursor), (15, 25));
        assert!(ctl.received.is_empty() && ctl.sent.is_empty());
        drop(ctl);
        assert_eq!(peer.join().unwrap(), 5, "requests served");
    }

    #[test]
    fn a_stream_without_frames_or_a_count_short_fails_the_run() {
        let run = Run {
            streams_running_at_end: Some(1),
            stream_problems: vec!["stream S2 committed no frame while measured".into()],
            ..Run::default()
        };
        let r = run.reasons(2);
        assert!(r.iter().any(|w| w.contains("S2 committed no frame")));
        assert!(r.iter().any(|w| w.contains("1 of 2 streams")));
    }
}
