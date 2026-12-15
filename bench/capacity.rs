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
//! gets a long fixture reply from its own protocol client.
//!
//! While the streams run, the bench repeats blocks of:
//!   - key echo: type one letter into S1's composer and time until the
//!     parsed screen's composer row equals everything typed in the block
//!     (each sample's expected text is unique), then a short pause;
//!   - a lost-key check (the row equals the typed text), Ctrl+U to clear;
//!   - two switches: Ctrl+P, Up, Enter, Enter to Q (until its transcript
//!     shows outside the Workspace), then Ctrl+P, Down, Enter, Enter back to
//!     S1 (until its streaming reply shows);
//!   - daemon and client RSS.
//!
//! Times run from writing the first byte to the PTY until the
//! vt100 parse of the client's output shows the result, polled every
//! 250 us. The parse is not physical paint.
//!
//! A point passes when, over all its runs, key echo p95 <= 32 ms, switch
//! p95 <= 100 ms, no key was lost or timed out, and every stream was still
//! running at the end of measurement. Per D the sweep stops at the first
//! failing A. Run through `bench/capacity.sh`.

#[path = "../tests/common/mod.rs"]
mod common;

use common::*;
use serde_json::{json, Value};
use std::time::{Duration, Instant};

const ECHO_GATE_MS: f64 = 32.0;
const SWITCH_GATE_MS: f64 = 100.0;
const ECHO_TIMEOUT: Duration = Duration::from_secs(2);
const SWITCH_TIMEOUT: Duration = Duration::from_secs(5);
const SETUP_TIMEOUT: Duration = Duration::from_secs(120);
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

/// Resident memory of a running process; failures are errors, never zero.
fn rss_kib(pid: i32) -> Result<u64, String> {
    let out = std::process::Command::new("ps")
        .args(["-o", "rss=", "-p", &pid.to_string()])
        .output()
        .map_err(|e| format!("ps: {e}"))?;
    if !out.status.success() {
        return Err(format!("ps failed for pid {pid}"));
    }
    String::from_utf8_lossy(&out.stdout)
        .trim()
        .parse()
        .map_err(|_| format!("cannot measure RSS of pid {pid}"))
}

/// Size of a file; a missing WAL is empty, any other error stops the bench.
fn file_size(p: &std::path::Path) -> u64 {
    match std::fs::metadata(p) {
        Ok(m) => m.len(),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => 0,
        Err(e) => panic!("cannot measure {}: {e}", p.display()),
    }
}

fn db_bytes(home: &Home) -> Value {
    json!({
        "db": file_size(&home.db()),
        "wal": file_size(&home.db().with_extension("sqlite-wal")),
    })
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

/// Poll `f` until it holds; the time since `t0`, or None at the deadline.
fn time_until(t0: Instant, timeout: Duration, mut f: impl FnMut() -> bool) -> Option<f64> {
    let deadline = t0 + timeout;
    loop {
        if f() {
            return Some(t0.elapsed().as_secs_f64() * 1000.0);
        }
        if Instant::now() > deadline {
            return None;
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

fn running(c: &mut Client) -> usize {
    let r = c.call(json!({"type": "status"}));
    r["running"]
        .as_array()
        .unwrap_or_else(|| panic!("status: {r}"))
        .len()
}

/// Wait until the daemon runs exactly `n` replies.
fn wait_running(c: &mut Client, n: usize, timeout: Duration) {
    let deadline = Instant::now() + timeout;
    loop {
        let r = running(c);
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
    submit(&mut c, "w1", &streams[0], "warms1 #words=3 #delay=0");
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

#[derive(Default)]
struct Run {
    echo_ms: Vec<f64>,
    /// (to Q or back to S1, first switch of that direction, ms)
    switch_ms: Vec<(&'static str, bool, f64)>,
    lost_keys: Vec<String>,
    timeouts: Vec<String>,
    daemon_rss_kib: Vec<f64>,
    client_rss_kib: Vec<f64>,
    streams_running_at_end: usize,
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
            "streams_running_at_end": self.streams_running_at_end,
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
}

/// Switch with Ctrl+P, `arrow`, Enter, Enter; time until `shown` holds.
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

fn measure(o: &Opts, fixture: &FixtureProvider, d: usize, a: usize) -> Run {
    let home = Home::with_fixture(fixture);
    home.spawn_daemon_detached();
    let setup = populate(&home, d, a);
    let mut run = Run {
        setup_ms: setup.setup_ms,
        ..Run::default()
    };

    let mut pty = Pty::spawn(home.command(), 24, 80);
    // The status line may drop `connected` for the attention counter; the
    // attached transcript proves the attach.
    pty.wait_for("you: warms1", SETUP_TIMEOUT);

    // Total stream bytes are bounded by words x A.
    let words =
        ((o.duration_secs + STREAM_SLACK_SECS) * 1000 / o.word_delay_ms).clamp(1, MAX_STREAM_WORDS);
    let mut streamers: Vec<Client> = Vec::with_capacity(a);
    for (i, s) in setup.stream_sessions.iter().enumerate() {
        let mut c = Client::connect(&home);
        submit(
            &mut c,
            &format!("st{i}"),
            s,
            &format!("stream {i} #words={words} #delay={}", o.word_delay_ms),
        );
        streamers.push(c);
    }
    let mut ctl = Client::connect(&home);
    wait_running(&mut ctl, a, SETUP_TIMEOUT);
    pty.wait_for(STREAMING, SETUP_TIMEOUT);

    // Let the Workspace list load fully before timing switches.
    pty.type_text("\x10");
    pty.wait_for(
        &format!("{WORKSPACE} {} sessions", setup.total_sessions),
        SETUP_TIMEOUT,
    );
    pty.type_text("\x1b");
    pty.wait_for_fn(SETUP_TIMEOUT, |s| {
        !s.contains(WORKSPACE) && s.contains(STREAMING)
    });

    // Pids are only read here for `ps`; nothing is signalled through them.
    let daemon_pid = home.answering_pid().expect("daemon running");
    let client_pid = pty.child.id() as i32;
    let letters: Vec<char> = ('a'..='z').collect();
    let started = Instant::now();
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
            (e1, e2) => panic!("RSS: {e1:?} {e2:?}"),
        }
        if !switch(&mut pty, &mut run, "quiet", "\x1b[A", block == 0, |s| {
            s.contains(QUIET)
        }) {
            break;
        }
        std::thread::sleep(KEY_GAP);
        if !switch(&mut pty, &mut run, "stream", "\x1b[B", false, |s| {
            s.contains(STREAMING) && !s.contains(QUIET)
        }) {
            break;
        }
        std::thread::sleep(KEY_GAP);
        if started.elapsed() >= duration || run.echo_ms.len() >= o.samples {
            break;
        }
    }
    run.measured_ms = started.elapsed().as_secs_f64() * 1000.0;
    run.streams_running_at_end = running(&mut ctl);

    drop(pty);
    drop(streamers);
    let r = ctl.call(json!({"type": "cancel"}));
    assert_eq!(r["type"], "cancelled", "cancel: {r}");
    wait_running(&mut ctl, 0, SETUP_TIMEOUT);
    run.db_live = db_bytes(&home);
    drop(ctl);
    assert!(
        home.stop_detached_daemon(SETUP_TIMEOUT),
        "the daemon did not stop on request"
    );
    run.db_after_stop = db_bytes(&home);
    run
}

/// One run of a point; a panic in setup or teardown is a failed run, after
/// the guards (Pty, Home, clients) dropped during unwinding.
fn run_once(o: &Opts, fixture: &FixtureProvider, d: usize, a: usize) -> Result<Run, String> {
    std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| measure(o, fixture, d, a))).map_err(
        |e| {
            e.downcast_ref::<String>()
                .cloned()
                .or_else(|| e.downcast_ref::<&str>().map(|s| s.to_string()))
                .unwrap_or_else(|| "panic".into())
        },
    )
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
            "switch": "Ctrl+P, Up or Down, Enter, Enter as one write; until the other session's content shows outside the Workspace",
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
                match run_once(&o, &fixture, d, a) {
                    Ok(run) => {
                        if !run.lost_keys.is_empty() {
                            reasons.push(format!("run {}: lost keys", r + 1));
                        }
                        if !run.timeouts.is_empty() {
                            reasons.push(format!("run {}: {}", r + 1, run.timeouts.join("; ")));
                        }
                        if run.streams_running_at_end != a {
                            reasons.push(format!(
                                "run {}: {} of {a} streams running at the end (invalid)",
                                r + 1,
                                run.streams_running_at_end
                            ));
                        }
                        echo.extend(run.echo_ms.iter().copied());
                        sw.extend(run.switch_ms.iter().map(|s| s.2));
                        drss.extend(run.daemon_rss_kib.iter().copied());
                        crss.extend(run.client_rss_kib.iter().copied());
                        let j = run.json();
                        eprintln!(
                            "D={d} A={a} run {}: echo {} switch {} lost {} timeouts {}",
                            r + 1,
                            j["echo_ms"],
                            j["switch_ms"],
                            run.lost_keys.len(),
                            run.timeouts.len()
                        );
                        runs.push(j);
                    }
                    Err(e) => {
                        eprintln!("D={d} A={a} run {}: failed: {e}", r + 1);
                        reasons.push(format!("run {}: {e}", r + 1));
                        runs.push(json!({"error": e}));
                    }
                }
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
    match &o.out {
        Some(p) => std::fs::write(p, &text).unwrap(),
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
