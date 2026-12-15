//! S2 batching comparison: how stream chunks are packed into event rows.
//!
//! Layouts, all on the identical deterministic chunk fixture, through the
//! real store (same schema, indexes, WAL and `synchronous=FULL`, one commit
//! per row as a single streaming session does), each retaining the final
//! answer:
//!   - per-chunk: one `stream.frame` row per chunk;
//!   - 16 / 40 / 100 ms groups: the runner's rule (first visible delta on its
//!     own, then the window or 64 KiB, lifecycle barriers immediately);
//!   - final-only: lifecycle rows and the answer, no chunks (control; it
//!     cannot back an Inspector).
//!
//! Rows are shaped as the runner writes them: `turn.admitted` and
//! `attempt.started` with their real fields, frames with `text_start`,
//! `text_end` and `closed_o`, and `attempt.settled` with the answer.
//! Reports checkpointed database bytes (after a verified full checkpoint),
//! database plus WAL when writing ended, write time, the simulated delay a
//! chunk waits for its row, and the warm store read of a turn's first trace
//! page (reading and decoding up to 512 rows). That last one is the store's
//! share of opening a turn, not the Inspector's whole open: no daemon page
//! bounding, protocol, socket or rendering. Raw samples are in the output.
//!
//! Run through `bench/batching.sh`.

use serde_json::{json, Value};
use smiddy::store::{append, NewEvent, Store};
use std::time::Instant;

struct Opts {
    turns: usize,
    chunks: usize,
    out: Option<std::path::PathBuf>,
}

fn parse() -> Opts {
    let mut o = Opts {
        turns: 64,
        chunks: 512,
        out: None,
    };
    let args: Vec<String> = std::env::args().skip(1).collect();
    let mut it = args.iter();
    while let Some(a) = it.next() {
        match a.as_str() {
            "--turns" => o.turns = it.next().and_then(|v| v.parse().ok()).expect("--turns N"),
            "--chunks" => o.chunks = it.next().and_then(|v| v.parse().ok()).expect("--chunks N"),
            "--out" => o.out = Some(it.next().expect("--out FILE").into()),
            other => panic!("unknown option {other}"),
        }
    }
    o
}

/// xorshift64*: the same sequence for every layout.
struct Rng(u64);
impl Rng {
    fn next(&mut self) -> u64 {
        self.0 ^= self.0 >> 12;
        self.0 ^= self.0 << 25;
        self.0 ^= self.0 >> 27;
        self.0.wrapping_mul(0x2545_f491_4f6c_dd1d)
    }
    fn range(&mut self, lo: u64, hi: u64) -> u64 {
        lo + self.next() % (hi - lo + 1)
    }
}

/// One turn's chunks: (offset ms, chunk json). Comment, reasoning, text
/// fragments of 2-24 bytes, finish, usage, done.
fn fixture(seed: u64, n: usize, gap: (u64, u64)) -> Vec<(i64, Value)> {
    let mut r = Rng(seed | 1);
    let mut o = 0i64;
    let mut v = vec![
        (
            0,
            json!({"o": 0, "k": "comment", "t": "OPENROUTER PROCESSING"}),
        ),
        (
            1,
            json!({"o": 1, "k": "reasoning", "t": "Thinking about it."}),
        ),
    ];
    o += 1;
    for _ in 0..n {
        o += r.range(gap.0, gap.1) as i64;
        let len = r.range(2, 24) as usize;
        let t: String = (0..len)
            .map(|_| (b'a' + (r.next() % 26) as u8) as char)
            .collect();
        v.push((o, json!({"o": o, "k": "text", "t": t})));
    }
    o += 1;
    v.push((o, json!({"o": o, "k": "finish", "t": "stop"})));
    v.push((
        o,
        json!({"o": o, "k": "usage", "usage": {"prompt_tokens": 10, "completion_tokens": n}}),
    ));
    v.push((o, json!({"o": o, "k": "done"})));
    v
}

#[derive(Clone, Copy, Debug)]
enum Layout {
    FinalOnly,
    PerChunk,
    Window(i64),
}

impl Layout {
    fn name(self) -> String {
        match self {
            Layout::FinalOnly => "final_only".into(),
            Layout::PerChunk => "per_chunk".into(),
            Layout::Window(ms) => format!("group_{ms}ms"),
        }
    }
}

/// Pack chunks into rows the way the runner does; returns rows of
/// (flush time ms, chunks) and each chunk's wait until its row is flushed.
fn pack(chunks: &[(i64, Value)], layout: Layout) -> (Vec<(i64, Vec<Value>)>, Vec<f64>) {
    let mut rows = Vec::new();
    let mut waits = Vec::new();
    match layout {
        Layout::FinalOnly => {}
        Layout::PerChunk => {
            for (o, c) in chunks {
                rows.push((*o, vec![c.clone()]));
                waits.push(0.0);
            }
        }
        Layout::Window(w) => {
            let mut cur: Vec<(i64, Value)> = Vec::new();
            let mut bytes = 0usize;
            let mut opened: Option<i64> = None;
            let mut first_visible = false;
            let flush = |cur: &mut Vec<(i64, Value)>,
                         at: i64,
                         rows: &mut Vec<(i64, Vec<Value>)>,
                         waits: &mut Vec<f64>| {
                if cur.is_empty() {
                    return;
                }
                for (o, _) in cur.iter() {
                    waits.push((at - o) as f64);
                }
                rows.push((at, cur.drain(..).map(|(_, c)| c).collect()));
            };
            for (o, c) in chunks {
                // The window timer fires before a later chunk arrives.
                if let Some(t) = opened {
                    if *o >= t + w {
                        flush(&mut cur, t + w, &mut rows, &mut waits);
                        bytes = 0;
                        opened = None;
                    }
                }
                let k = c["k"].as_str().unwrap_or("");
                let visible = k == "text" || k == "reasoning";
                let barrier = k == "finish" || k == "done";
                bytes += c.to_string().len();
                cur.push((*o, c.clone()));
                if opened.is_none() {
                    opened = Some(*o);
                }
                let fv = visible && !first_visible;
                if fv || barrier || bytes >= 64 * 1024 {
                    first_visible |= fv;
                    flush(&mut cur, *o, &mut rows, &mut waits);
                    bytes = 0;
                    opened = None;
                }
            }
            if let Some(t) = opened {
                flush(&mut cur, t + w, &mut rows, &mut waits);
            }
        }
    }
    (rows, waits)
}

fn stats(mut v: Vec<f64>) -> Value {
    if v.is_empty() {
        return json!(null);
    }
    v.sort_by(|a, b| a.partial_cmp(b).unwrap());
    let pick = |q: f64| v[((v.len() as f64 - 1.0) * q).round() as usize];
    json!({"n": v.len(), "median": pick(0.5), "p95": pick(0.95), "worst": v[v.len() - 1]})
}

fn temp_home() -> std::path::PathBuf {
    use std::os::unix::fs::DirBuilderExt;
    for _ in 0..20 {
        let id = smiddy::ids::new_id("b");
        let p = std::path::PathBuf::from("/tmp")
            .join(format!("smiddy-s2-bench-{}", &id[..id.len().min(20)]));
        match std::fs::DirBuilder::new().mode(0o700).create(&p) {
            Ok(()) => return p,
            Err(e) if e.kind() == std::io::ErrorKind::AlreadyExists => continue,
            Err(e) => panic!("cannot create a bench directory: {e}"),
        }
    }
    panic!("cannot create a bench directory: names keep colliding");
}

fn run(layout: Layout, turns: &[Vec<(i64, Value)>], rt: &tokio::runtime::Runtime) -> Value {
    let home = temp_home();
    let db = home.join("events.sqlite");
    let store = Store::open(&db).unwrap();
    let session = "s-bench".to_string();
    let mut waits_all = Vec::new();
    let mut rows_total = 0usize;
    let started = Instant::now();
    rt.block_on(async {
        let s = session.clone();
        store
            .write(move |tx| {
                tx.execute("INSERT INTO sessions(id, created_ms, last_seq) VALUES (?1, 0, 0)", [&s])
                    .map_err(|e| e.to_string())?;
                Ok(((), vec![]))
            })
            .await
            .unwrap();
        for (i, chunks) in turns.iter().enumerate() {
            let turn = i as i64 + 1;
            let ev = |kind: &'static str, offset: Option<i64>, data: Value| NewEvent {
                kind,
                session: session.clone(),
                turn: Some(turn),
                step: Some(1),
                attempt: Some(1),
                offset_ms: offset,
                data,
            };
            // The rows a real turn starts with, fields as the runner writes them.
            let admitted = NewEvent {
                step: None,
                offset_ms: None,
                ..ev(
                    "turn.admitted",
                    None,
                    json!({"command_id": format!("c-{turn}"), "digest": "0".repeat(64),
                           "text": "Tell me about the event log in some detail please",
                           "system_rev": "system-0123456789abcdef", "config_rev": "config-0123456789abcdef"}),
                )
            };
            let start = ev(
                "attempt.started",
                Some(0),
                json!({"provider": "openrouter", "model": "openrouter/auto", "dialect": "chat_completions",
                       "adapter": "smiddy/0.1.0", "system_rev": "system-0123456789abcdef",
                       "config_rev": "config-0123456789abcdef", "messages": 3,
                       "request_digest": "0".repeat(64)}),
            );
            for e in [admitted, start] {
                store
                    .write(move |tx| Ok(((), vec![append(tx, e).map_err(|e| e.to_string())?])))
                    .await
                    .unwrap();
            }
            let (rows, waits) = pack(chunks, layout);
            rows_total += rows.len();
            waits_all.extend(waits);
            let mut text_at = 0usize;
            for (closed, cs) in rows {
                let off = cs[0]["o"].as_i64();
                let text_start = text_at;
                text_at += cs
                    .iter()
                    .filter(|c| c["k"] == "text")
                    .filter_map(|c| c["t"].as_str())
                    .map(str::len)
                    .sum::<usize>();
                let e = ev(
                    "stream.frame",
                    off,
                    json!({"chunks": cs, "text_start": text_start, "text_end": text_at, "closed_o": closed}),
                );
                store
                    .write(move |tx| Ok(((), vec![append(tx, e).map_err(|e| e.to_string())?])))
                    .await
                    .unwrap();
            }
            let text: String = chunks
                .iter()
                .filter(|(_, c)| c["k"] == "text")
                .filter_map(|(_, c)| c["t"].as_str())
                .collect();
            let end = ev("attempt.settled", None, json!({"finish": "stop", "text_len": text.len()}));
            let s = session.clone();
            store
                .write(move |tx| {
                    let e = append(tx, end).map_err(|e| e.to_string())?;
                    tx.execute(
                        "INSERT INTO answers(session, turn, attempt, text, reasoning, finish, usage, seq)
                         VALUES (?1, ?2, 1, ?3, 'Thinking about it.', 'stop', NULL, ?4)",
                        rusqlite::params![s, turn, text, e.seq],
                    )
                    .map_err(|e| e.to_string())?;
                    Ok(((), vec![e]))
                })
                .await
                .unwrap();
        }
    });
    let write_ms = started.elapsed().as_secs_f64() * 1000.0;
    // Database plus WAL when writing ended, before the checkpoint.
    let before_checkpoint = file_len(&db) + file_len(&db.with_extension("sqlite-wal"));

    // First trace page per turn: read up to 512 rows and decode the chunks.
    let mut page_ms = Vec::new();
    let mut page_chunks = Vec::new();
    for round in 0..3 {
        for t in 1..=turns.len() as i64 {
            let t0 = Instant::now();
            let evs = rt
                .block_on(store.trace(session.clone(), t, 0, 512))
                .unwrap();
            let mut n = 0usize;
            let mut text = String::new();
            for e in &evs {
                for c in e.data["chunks"].as_array().into_iter().flatten() {
                    n += 1;
                    if let Some(s) = c["t"].as_str() {
                        text.push_str(s);
                    }
                }
            }
            std::hint::black_box(&text);
            if round > 0 {
                page_ms.push(t0.elapsed().as_secs_f64() * 1000.0);
                page_chunks.push(n as f64);
            }
        }
    }
    // (busy, log frames, checkpointed frames): a busy checkpoint would leave
    // pages in the WAL and understate the database.
    let (busy, log, done): (i64, i64, i64) = rt
        .block_on(store.read(|c| {
            c.query_row("PRAGMA wal_checkpoint(TRUNCATE)", [], |r| {
                Ok((r.get(0)?, r.get(1)?, r.get(2)?))
            })
        }))
        .unwrap();
    assert!(
        busy == 0 && log == done,
        "checkpoint incomplete: {busy} {log} {done}"
    );
    let checkpointed = file_len(&db);
    assert_eq!(
        file_len(&db.with_extension("sqlite-wal")),
        0,
        "WAL truncated"
    );
    drop(store);
    let _ = std::fs::remove_dir_all(&home);
    json!({
        "layout": layout.name(),
        "frame_rows": rows_total,
        "checkpointed_db_bytes": checkpointed,
        "db_plus_wal_bytes_before_checkpoint": before_checkpoint,
        "write_ms_total": write_ms,
        "chunk_wait_ms": stats(waits_all.clone()),
        "first_trace_page_ms": stats(page_ms.clone()),
        "chunks_on_first_page": stats(page_chunks.clone()),
        "raw": {
            "chunk_wait_ms": waits_all,
            "first_trace_page_ms": page_ms,
            "chunks_on_first_page": page_chunks,
        },
    })
}

/// Size of a file; a missing WAL is empty, any other error stops the bench.
fn file_len(p: &std::path::Path) -> u64 {
    match std::fs::metadata(p) {
        Ok(m) => m.len(),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => 0,
        Err(e) => panic!("cannot measure {}: {e}", p.display()),
    }
}

fn main() {
    let o = parse();
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    let layouts = [
        Layout::FinalOnly,
        Layout::PerChunk,
        Layout::Window(16),
        Layout::Window(40),
        Layout::Window(100),
    ];
    // Two arrival rates: ~40 chunks/s (5-45 ms gaps) and ~200/s (1-9 ms).
    let mut report = json!({
        "method": {
            "turns": o.turns,
            "chunks_per_turn": o.chunks,
            "chunk_bytes": "2-24 random letters",
            "store": "real smiddy store: WAL, synchronous=FULL, same schema and indexes, one commit per row",
            "rows": "production-shaped: turn.admitted, attempt.started, frames with text_start/text_end/closed_o, attempt.settled + answer",
            "final_text": "retained in every layout",
        },
        "profiles": {},
    });
    for (name, gap) in [("steady_40hz", (5u64, 45u64)), ("burst_200hz", (1, 9))] {
        let turns: Vec<_> = (0..o.turns)
            .map(|i| fixture(0x5eed + i as u64, o.chunks, gap))
            .collect();
        let mut results = Vec::new();
        for l in layouts {
            let r = run(l, &turns, &rt);
            eprintln!("{name} {}", r);
            results.push(r);
        }
        report["profiles"][name] = json!(results);
    }
    let text = serde_json::to_string_pretty(&report).unwrap();
    match &o.out {
        Some(p) => std::fs::write(p, &text).unwrap(),
        None => println!("{text}"),
    }
}
