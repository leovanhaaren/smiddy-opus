//! Startup and memory baseline (S1 baseline B).
//!
//! Drives the release `smiddy` binary in a pseudo terminal against the local
//! fixture provider, with a fresh `SMIDDY_HOME` under /tmp per case.
//! Cases: stopped daemon (client starts it), warm attach, long history.
//! Per launch it records time from exec to the editable frame, to the
//! daemon hello, and to the first visible reply text, plus client RSS.
//! Then daemon RSS, 60 s idle daemon CPU and database size.
//!
//! Run through `bench/startup.sh`, which builds the release binary first.

#[path = "../tests/common/mod.rs"]
mod common;

use common::*;
use serde_json::{json, Value};
use std::time::Duration;

const T: Duration = Duration::from_secs(30);

struct Opts {
    runs: usize,
    launches: usize,
    history_turns: usize,
    idle_secs: u64,
    out: Option<std::path::PathBuf>,
}

fn parse() -> Opts {
    let mut o = Opts {
        runs: 3,
        launches: 50,
        history_turns: 200,
        idle_secs: 60,
        out: None,
    };
    let args: Vec<String> = std::env::args().skip(1).collect();
    let mut it = args.iter();
    while let Some(a) = it.next() {
        let mut num = || -> usize {
            it.next()
                .and_then(|v| v.parse().ok())
                .unwrap_or_else(|| panic!("{a} needs a number"))
        };
        match a.as_str() {
            "--runs" => o.runs = num(),
            "--launches" => o.launches = num(),
            "--history-turns" => o.history_turns = num(),
            "--idle-secs" => o.idle_secs = num() as u64,
            "--out" => o.out = Some(it.next().expect("--out needs a path").into()),
            other => panic!("unknown option {other}"),
        }
    }
    o
}

/// Resident memory of a running process; a failed measurement aborts the
/// bench rather than recording zero.
fn rss_kib(pid: i32) -> u64 {
    let out = std::process::Command::new("ps")
        .args(["-o", "rss=", "-p", &pid.to_string()])
        .output()
        .expect("run ps");
    assert!(out.status.success(), "ps failed for pid {pid}");
    String::from_utf8_lossy(&out.stdout)
        .trim()
        .parse()
        .unwrap_or_else(|_| panic!("cannot measure RSS of pid {pid}"))
}

/// CPU seconds (user+system) of a process, from `ps -o time=`, with the raw
/// text it was parsed from.
fn cpu_secs(pid: i32) -> (f64, String) {
    let out = std::process::Command::new("ps")
        .args(["-o", "time=", "-p", &pid.to_string()])
        .output()
        .expect("run ps");
    assert!(out.status.success(), "ps failed for pid {pid}");
    let t = String::from_utf8_lossy(&out.stdout).trim().to_string();
    assert!(!t.is_empty(), "cannot measure CPU of pid {pid}");
    let mut secs = 0.0;
    for part in t.split(':') {
        secs = secs * 60.0
            + part
                .replace('-', "")
                .parse::<f64>()
                .unwrap_or_else(|_| panic!("unexpected ps time {t:?}"));
    }
    (secs, t)
}

/// Size of a file; a file that does not exist is 0 (a checkpointed WAL is
/// removed), any other error aborts the bench rather than recording 0.
fn file_size(p: &std::path::Path) -> u64 {
    match std::fs::metadata(p) {
        Ok(m) => m.len(),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => 0,
        Err(e) => panic!("cannot measure {}: {e}", p.display()),
    }
}

#[derive(Default)]
struct Sample {
    editable_ms: f64,
    hello_ms: f64,
    first_text_ms: f64,
    client_rss_kib: u64,
}

/// One client launch: wait for the editable frame, type a prompt, wait for
/// the hello and the first reply text, sample RSS, detach.
fn launch(home: &Home, n: usize) -> Sample {
    let mut pty = Pty::spawn(home.command(), 24, 80);
    let editable = pty.wait_for(" prompt ", T);
    pty.type_text(&format!("bench {n} #words=3 #delay=0\r"));
    let hello = pty.wait_for("connected", T);
    // First text of this launch's reply. The fixture's first piece,
    // "[system: ...] ", is the same for every turn and so already on screen
    // with history; the marker is its second piece, "You said: bench N.",
    // which the fixture writes right after the first, without delay.
    let first = pty.wait_for(&format!("You said: bench {n}."), T);
    let rss = rss_kib(pty.child.id() as i32);
    pty.wait_for_fn(T, |s| s.contains("word3.") && !s.contains("streaming"));
    assert!(pty.quit().success());
    Sample {
        editable_ms: editable.as_secs_f64() * 1000.0,
        hello_ms: hello.as_secs_f64() * 1000.0,
        first_text_ms: first.as_secs_f64() * 1000.0,
        client_rss_kib: rss,
    }
}

/// Stop the daemon with `smiddy stop` and verify nothing listens any more;
/// a bench run that cannot establish a stopped daemon is not a
/// stopped-daemon sample. No process is signalled.
fn stop_daemon(home: &Home) {
    assert!(
        home.stop_detached_daemon(T),
        "the daemon did not stop on request"
    );
}

fn stats(mut v: Vec<f64>) -> Value {
    v.sort_by(|a, b| a.partial_cmp(b).unwrap());
    let pick = |q: f64| v[((v.len() as f64 - 1.0) * q).round() as usize];
    json!({
        "n": v.len(),
        "median": pick(0.5),
        "p95": pick(0.95),
        "worst": v.last().copied().unwrap_or(0.0),
    })
}

fn summarize(samples: &[Sample]) -> Value {
    json!({
        "editable_ms": stats(samples.iter().map(|s| s.editable_ms).collect()),
        "hello_ms": stats(samples.iter().map(|s| s.hello_ms).collect()),
        "first_text_ms": stats(samples.iter().map(|s| s.first_text_ms).collect()),
        "client_rss_kib": stats(samples.iter().map(|s| s.client_rss_kib as f64).collect()),
    })
}

fn raw(samples: &[Sample]) -> Value {
    samples
        .iter()
        .map(|s| json!([s.editable_ms, s.hello_ms, s.first_text_ms, s.client_rss_kib]))
        .collect()
}

fn build_history(home: &Home, turns: usize) {
    let mut c = Client::connect(home);
    let s = c.open();
    for i in 0..turns {
        let r = c.submit(&format!("h{i}"), &s, "history #words=60 #delay=0");
        assert_eq!(r["type"], "admitted", "{r}");
        let seq = r["seq"].as_i64().unwrap();
        c.watch_until(&s, seq, T, is_terminal);
        // Each watch stays open on the daemon; reconnect to keep it bounded.
        c = Client::connect(home);
    }
}

fn main() {
    let o = parse();
    let fixture = FixtureProvider::start().unwrap();
    let mut report = json!({
        "method": {
            "runs": o.runs,
            "launches_per_run": o.launches,
            "pty": "24x80",
            "provider": "local fixture (loopback HTTP, OpenRouter-shaped SSE)",
            "history_turns": o.history_turns,
            "idle_secs": o.idle_secs,
        },
        "cases": {},
    });

    for case in ["stopped_daemon", "warm_attach", "long_history"] {
        let mut all = Vec::new();
        let mut runs = Vec::new();
        let mut daemon_rss = Vec::new();
        let mut db = Vec::new();
        for run in 0..o.runs {
            let home = Home::with_fixture(&fixture);
            if case == "long_history" {
                home.spawn_daemon_detached();
                build_history(&home, o.history_turns);
                stop_daemon(&home);
                // Leave the daemon running for the attach launches below.
                home.spawn_daemon_detached();
            } else if case == "warm_attach" {
                home.spawn_daemon_detached();
            }
            let mut samples = Vec::new();
            for n in 0..o.launches {
                if case == "stopped_daemon" {
                    stop_daemon(&home);
                }
                samples.push(launch(&home, n));
            }
            // The pid is only read here, for `ps`; it is never signalled.
            let pid = home.answering_pid().expect("daemon running after launches");
            daemon_rss.push(rss_kib(pid) as f64);
            stop_daemon(&home);
            db.push(json!({
                "db_bytes": file_size(&home.db()),
                "wal_bytes": file_size(&home.db().with_extension("sqlite-wal")),
            }));
            eprintln!("{case} run {}: {}", run + 1, summarize(&samples));
            runs.push(json!({"summary": summarize(&samples), "raw": raw(&samples)}));
            all.extend(samples);
        }
        report["cases"][case] = json!({
            "all": summarize(&all),
            "daemon_rss_kib_after_run": daemon_rss,
            "db_after_run": db,
            "runs": runs,
        });
    }

    // Idle CPU and steady memory of a daemon with one finished conversation.
    let home = Home::with_fixture(&fixture);
    let _ = launch(&home, 0);
    let pid = home.answering_pid().expect("daemon running");
    let rss_before = rss_kib(pid);
    let (cpu_before, cpu_raw_before) = cpu_secs(pid);
    std::thread::sleep(Duration::from_secs(o.idle_secs));
    assert_eq!(
        home.answering_pid(),
        Some(pid),
        "daemon exited during the idle window"
    );
    let (cpu_after, cpu_raw_after) = cpu_secs(pid);
    let rss_after = rss_kib(pid);
    report["idle"] = json!({
        "secs": o.idle_secs,
        "daemon_cpu_secs": cpu_after - cpu_before,
        "daemon_cpu_percent_of_one_core": (cpu_after - cpu_before) / o.idle_secs as f64 * 100.0,
        "daemon_rss_kib_before": rss_before,
        "daemon_rss_kib_after": rss_after,
        "note": "CPU time as reported by ps -o time; its resolution is platform-dependent",
        "ps_time_raw": [cpu_raw_before, cpu_raw_after],
    });
    stop_daemon(&home);
    let bin = bin();
    report["binary_bytes"] = json!(file_size(std::path::Path::new(&bin)));

    let text = serde_json::to_string_pretty(&report).unwrap();
    match &o.out {
        Some(p) => std::fs::write(p, &text).unwrap(),
        None => println!("{text}"),
    }
    let mut short = report.clone();
    for case in ["stopped_daemon", "warm_attach", "long_history"] {
        short["cases"][case].as_object_mut().unwrap().remove("runs");
    }
    eprintln!("{}", serde_json::to_string_pretty(&short).unwrap());
}
