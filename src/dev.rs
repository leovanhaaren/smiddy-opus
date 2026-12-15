//! Test and development helpers. Nothing here is used by a normal
//! `smiddy` run; the binary only exposes the fixture provider through the
//! explicit `smiddy dev fixture-provider` command.
//!
//! The fixture provider is a local HTTP server on an ephemeral loopback port
//! that answers `/chat/completions` with an OpenRouter-shaped stream:
//! keep-alive comments, data frames, the finish reason repeated on the last
//! two frames, usage on the last one, then `[DONE]`.
//!
//! Directives in the last user message change one reply:
//! `#words=N`, `#delay=MS` (between words), `#pad=BYTES` (pad each word),
//! `#status=CODE`, `#hang` (stop sending after the first words),
//! `#truncate` (close before `[DONE]`), `#nousage` (omit usage),
//! `#linger` (keep the connection open after `[DONE]`),
//! `#afterdone` (send one more data frame after `[DONE]`),
//! `#autherror` (HTTP 200, then an in-stream error echoing the bearer token),
//! `#big=BYTES` (one text delta of that many bytes),
//! `#groups=A.B.C` with `#gap=MS`: send the words in bursts of A, B, C
//! pieces written in one go, pausing MS between bursts.
//!
//! The server records requests (headers included) only when built with
//! `start` for tests; the standalone command keeps nothing.

use serde_json::{json, Value};
use std::io::{BufRead, BufReader, Read, Write};
use std::net::{TcpListener, TcpStream};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

#[derive(Clone, Debug)]
pub struct RecordedRequest {
    pub path: String,
    /// Header names in lower case with their values.
    pub headers: Vec<(String, String)>,
    pub body: Value,
}

impl RecordedRequest {
    pub fn header(&self, name: &str) -> Option<&str> {
        self.headers
            .iter()
            .find(|(n, _)| n == name)
            .map(|(_, v)| v.as_str())
    }

    pub fn system(&self) -> String {
        self.message("system")
    }

    pub fn last_user(&self) -> String {
        self.message("user")
    }

    fn message(&self, role: &str) -> String {
        self.body["messages"]
            .as_array()
            .and_then(|m| m.iter().rev().find(|m| m["role"] == role))
            .and_then(|m| m["content"].as_str())
            .unwrap_or("")
            .to_string()
    }
}

pub struct FixtureProvider {
    pub base_url: String,
    pub requests: Arc<Mutex<Vec<RecordedRequest>>>,
    record: bool,
    stop: Arc<AtomicBool>,
    addr: std::net::SocketAddr,
}

#[derive(Clone, Copy, Debug)]
pub struct FixtureDefaults {
    pub words: usize,
    pub delay_ms: u64,
    /// Keep received requests for inspection (tests only).
    pub record: bool,
}

impl Default for FixtureDefaults {
    fn default() -> Self {
        FixtureDefaults {
            words: 12,
            delay_ms: 5,
            record: true,
        }
    }
}

impl FixtureProvider {
    pub fn start() -> std::io::Result<Self> {
        Self::start_with(FixtureDefaults::default())
    }

    pub fn start_with(defaults: FixtureDefaults) -> std::io::Result<Self> {
        let listener = TcpListener::bind("127.0.0.1:0")?;
        let addr = listener.local_addr()?;
        let requests = Arc::new(Mutex::new(Vec::new()));
        let stop = Arc::new(AtomicBool::new(false));
        let (reqs, stopped) = (requests.clone(), stop.clone());
        std::thread::Builder::new()
            .name("fixture-provider".into())
            .spawn(move || {
                for conn in listener.incoming() {
                    if stopped.load(Ordering::SeqCst) {
                        break;
                    }
                    let Ok(conn) = conn else { continue };
                    let reqs = reqs.clone();
                    let stopped = stopped.clone();
                    std::thread::spawn(move || {
                        let _ = serve(conn, reqs, stopped, defaults);
                    });
                }
            })?;
        Ok(FixtureProvider {
            base_url: format!("http://{addr}/v1"),
            requests,
            record: defaults.record,
            stop,
            addr,
        })
    }

    pub fn requests(&self) -> Vec<RecordedRequest> {
        assert!(self.record, "this fixture does not record requests");
        self.requests.lock().unwrap().clone()
    }

    /// The config.json text for a profile pointing at this server.
    pub fn config_json(&self, credential_env: &str) -> String {
        json!({
            "provider": "fixture",
            "providers": {
                "fixture": {
                    "base_url": self.base_url,
                    "model": "fixture/echo",
                    "credential": { "env": credential_env }
                }
            }
        })
        .to_string()
    }
}

impl Drop for FixtureProvider {
    fn drop(&mut self) {
        self.stop.store(true, Ordering::SeqCst);
        let _ = TcpStream::connect(self.addr);
    }
}

/// The reply text the fixture streams for a request, split into pieces.
pub fn reply_pieces(system: &str, user: &str, words: usize, pad: usize) -> Vec<String> {
    let first_line = system.lines().next().unwrap_or("").trim();
    let user_clean: String = user
        .split_whitespace()
        .filter(|w| !w.starts_with('#'))
        .collect::<Vec<_>>()
        .join(" ");
    let mut pieces = vec![
        format!("[system: {first_line}] "),
        format!("You said: {user_clean}."),
    ];
    for i in 1..=words {
        let mut w = format!(" word{i}");
        while w.len() < pad {
            w.push('~');
        }
        pieces.push(w);
    }
    pieces.push(".".into());
    pieces
}

fn directive(user: &str, name: &str) -> Option<String> {
    user.split_whitespace().find_map(|w| {
        let w = w.strip_prefix('#')?;
        match w.split_once('=') {
            Some((k, v)) if k == name => Some(v.to_string()),
            None if w == name => Some(String::new()),
            _ => None,
        }
    })
}

fn serve(
    conn: TcpStream,
    requests: Arc<Mutex<Vec<RecordedRequest>>>,
    stop: Arc<AtomicBool>,
    defaults: FixtureDefaults,
) -> std::io::Result<()> {
    let mut reader = BufReader::new(conn.try_clone()?);
    let mut line = String::new();
    reader.read_line(&mut line)?;
    let path = line.split_whitespace().nth(1).unwrap_or("").to_string();
    let mut headers = Vec::new();
    let mut len = 0usize;
    loop {
        line.clear();
        if reader.read_line(&mut line)? == 0 || line == "\r\n" {
            break;
        }
        if let Some((n, v)) = line.trim_end().split_once(':') {
            let (n, v) = (n.trim().to_ascii_lowercase(), v.trim().to_string());
            if n == "content-length" {
                len = v.parse().unwrap_or(0);
            }
            headers.push((n, v));
        }
    }
    let mut body = vec![0u8; len];
    reader.read_exact(&mut body)?;
    let body: Value = serde_json::from_slice(&body).unwrap_or(Value::Null);
    let req = RecordedRequest {
        path,
        headers,
        body,
    };
    if defaults.record {
        requests.lock().unwrap().push(req.clone());
    }
    let mut out = conn;
    let user = req.last_user();
    let bearer = req.header("authorization").unwrap_or("").to_string();

    if let Some(code) = directive(&user, "status") {
        let msg = json!({"error": {"code": code, "message": "fixture refused the request"}});
        let body = msg.to_string();
        write!(
            out,
            "HTTP/1.1 {code} Fixture\r\ncontent-type: application/json\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{body}",
            body.len()
        )?;
        return Ok(());
    }

    let words = directive(&user, "words")
        .and_then(|v| v.parse().ok())
        .unwrap_or(defaults.words);
    let delay = Duration::from_millis(
        directive(&user, "delay")
            .and_then(|v| v.parse().ok())
            .unwrap_or(defaults.delay_ms),
    );
    let hang = directive(&user, "hang").is_some();
    let truncate = directive(&user, "truncate").is_some();

    write!(
        out,
        "HTTP/1.1 200 OK\r\ncontent-type: text/event-stream\r\ncache-control: no-cache\r\nconnection: close\r\n\r\n"
    )?;
    out.write_all(b": OPENROUTER PROCESSING\n\n")?;
    let id = "gen-fixture";
    let frame = |delta: Value, finish: Value, usage: Option<Value>| {
        let mut v = json!({
            "id": id,
            "object": "chat.completion.chunk",
            "model": "fixture/echo",
            "choices": [{"index": 0, "delta": delta, "finish_reason": finish}],
        });
        if let Some(u) = usage {
            v["usage"] = u;
        }
        format!("data: {v}\n\n")
    };
    out.write_all(
        frame(
            json!({"role": "assistant", "content": "", "reasoning": "Echoing the prompt."}),
            Value::Null,
            None,
        )
        .as_bytes(),
    )?;
    out.flush()?;
    if directive(&user, "autherror").is_some() {
        out.write_all(frame(json!({"content": "Hel"}), Value::Null, None).as_bytes())?;
        // `#autherror=code` puts the token in the code field instead.
        let token = bearer
            .strip_prefix("Bearer ")
            .unwrap_or(&bearer)
            .to_string();
        let err = if directive(&user, "autherror").as_deref() == Some("code") {
            json!({"error": {"code": token, "message": "bad key"}})
        } else {
            json!({"error": {"code": 401, "message": format!("Invalid credentials: {bearer}")}})
        };
        out.write_all(format!("data: {err}\n\ndata: [DONE]\n\n").as_bytes())?;
        out.flush()?;
        return Ok(());
    }
    if let Some(n) = directive(&user, "big").and_then(|v| v.parse::<usize>().ok()) {
        // Exactly n bytes, multi-byte characters included.
        let mut text = String::with_capacity(n);
        for c in "\u{e9}xyz".chars().cycle() {
            if text.len() + c.len_utf8() > n {
                break;
            }
            text.push(c);
        }
        while text.len() < n {
            text.push('x');
        }
        out.write_all(frame(json!({"content": text}), Value::Null, None).as_bytes())?;
        out.write_all(frame(json!({"content": ""}), json!("stop"), None).as_bytes())?;
        out.write_all(b"data: [DONE]\n\n")?;
        out.flush()?;
        return Ok(());
    }
    if let Some(n) = directive(&user, "ctl").and_then(|v| v.parse::<usize>().ok()) {
        // n control characters (U+0001), sent as 4 KiB deltas.
        let text = "\u{1}".repeat(n);
        for piece in text.as_bytes().chunks(4096) {
            let piece = std::str::from_utf8(piece).unwrap();
            out.write_all(frame(json!({"content": piece}), Value::Null, None).as_bytes())?;
        }
        out.write_all(frame(json!({}), json!("stop"), None).as_bytes())?;
        out.write_all(b"data: [DONE]\n\n")?;
        out.flush()?;
        return Ok(());
    }
    if let Some(n) = directive(&user, "bigcomment").and_then(|v| v.parse::<usize>().ok()) {
        // Runs of spaces, so the recorder's split points land on them.
        let body: String = (0..n).map(|i| if i % 7 < 4 { 'c' } else { ' ' }).collect();
        out.write_all(format!(": {body}\n\n").as_bytes())?;
        out.write_all(frame(json!({"content": "after"}), json!("stop"), None).as_bytes())?;
        out.write_all(b"data: [DONE]\n\n")?;
        out.flush()?;
        return Ok(());
    }
    if let Some(n) = directive(&user, "bigusage").and_then(|v| v.parse::<usize>().ok()) {
        let usage = json!({"prompt_tokens": 1, "note": "u".repeat(n)});
        out.write_all(frame(json!({"content": "x"}), json!("stop"), Some(usage)).as_bytes())?;
        out.write_all(b"data: [DONE]\n\n")?;
        out.flush()?;
        return Ok(());
    }
    if let Some(spec) = directive(&user, "groups") {
        let gap = Duration::from_millis(
            directive(&user, "gap")
                .and_then(|v| v.parse().ok())
                .unwrap_or(100),
        );
        let mut n = 0;
        for size in spec.split('.').filter_map(|v| v.parse::<usize>().ok()) {
            let mut burst = String::new();
            for _ in 0..size {
                n += 1;
                burst.push_str(&frame(
                    json!({"content": format!("g{n} ")}),
                    Value::Null,
                    None,
                ));
            }
            out.write_all(burst.as_bytes())?;
            out.flush()?;
            std::thread::sleep(gap);
        }
        out.write_all(frame(json!({"content": ""}), json!("stop"), None).as_bytes())?;
        out.write_all(b"data: [DONE]\n\n")?;
        out.flush()?;
        return Ok(());
    }
    let pad = directive(&user, "pad")
        .and_then(|v| v.parse().ok())
        .unwrap_or(0);
    let pieces = reply_pieces(&req.system(), &user, words, pad);
    for (i, piece) in pieces.iter().enumerate() {
        if stop.load(Ordering::SeqCst) {
            return Ok(());
        }
        out.write_all(
            frame(
                json!({"role": "assistant", "content": piece}),
                Value::Null,
                None,
            )
            .as_bytes(),
        )?;
        out.flush()?;
        if hang && i >= 2 {
            // Keep the connection open without progress until the peer leaves.
            while !stop.load(Ordering::SeqCst) {
                std::thread::sleep(Duration::from_millis(50));
                if out.write_all(b": OPENROUTER PROCESSING\n\n").is_err() {
                    return Ok(());
                }
            }
            return Ok(());
        }
        if !delay.is_zero() {
            std::thread::sleep(delay);
        }
    }
    if truncate {
        return Ok(());
    }
    let empty = json!({"role": "assistant", "content": ""});
    out.write_all(frame(empty.clone(), json!("stop"), None).as_bytes())?;
    let usage = json!({"prompt_tokens": 10, "completion_tokens": pieces.len(), "total_tokens": 10 + pieces.len()});
    let usage = directive(&user, "nousage").is_none().then_some(usage);
    out.write_all(frame(empty, json!("stop"), usage).as_bytes())?;
    out.write_all(b"data: [DONE]\n\n")?;
    out.flush()?;
    if directive(&user, "afterdone").is_some() {
        std::thread::sleep(Duration::from_millis(30));
        out.write_all(b"data: {\"late\": true}\n\n")?;
        out.flush()?;
    }
    if directive(&user, "linger").is_some() {
        // A provider that never closes after the terminal marker.
        while !stop.load(Ordering::SeqCst) {
            std::thread::sleep(Duration::from_millis(50));
        }
    }
    Ok(())
}

/// Serve the fixture provider until the process is stopped.
pub fn run_fixture_provider(args: &[String]) -> Result<(), String> {
    let mut defaults = FixtureDefaults {
        record: false,
        ..FixtureDefaults::default()
    };
    let mut it = args.iter();
    while let Some(a) = it.next() {
        let n: u64 = it
            .next()
            .and_then(|v| v.parse().ok())
            .ok_or_else(|| format!("{a} needs a number"))?;
        match a.as_str() {
            "--words" => defaults.words = n as usize,
            "--delay-ms" => defaults.delay_ms = n,
            other => return Err(format!("unknown option {other}")),
        }
    }
    let server = FixtureProvider::start_with(defaults).map_err(|e| e.to_string())?;
    println!("{}", server.base_url);
    println!(
        "fixture provider (development only): streams canned replies, never contacts a real model"
    );
    std::io::stdout().flush().ok();
    loop {
        std::thread::sleep(Duration::from_secs(3600));
    }
}
