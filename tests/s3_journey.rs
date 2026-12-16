//! The S3 user journey through the real binary in a terminal: start a long
//! reply in session A, Ctrl+P then Ctrl+N for session B, type half a prompt,
//! return to the Workspace, find A's finished reply marked unread and B's
//! draft marked, open A and read it, go back to B, find the draft intact
//! and send it. A's reply is held mid-way with the daemon's `frame` barrier
//! so the switch happens while it streams.

mod common;

use common::*;
use std::path::Path;
use std::time::{Duration, Instant};

const T: Duration = Duration::from_secs(30);

/// Releases the `frame` barrier for good when the test ends or fails.
struct Gate<'a>(&'a Path);

impl Gate<'_> {
    fn open(&self) {
        let _ = std::fs::remove_file(self.0.join("frame.hold"));
        let _ = std::fs::write(self.0.join("frame.release"), b"");
    }
}

impl Drop for Gate<'_> {
    fn drop(&mut self) {
        self.open();
    }
}

fn wait_file(p: &Path) {
    let deadline = Instant::now() + T;
    while !p.exists() {
        assert!(Instant::now() < deadline, "{} never appeared", p.display());
        std::thread::sleep(Duration::from_millis(2));
    }
}

/// The Workspace list row containing `needle` (left pane only).
fn row(screen: &str, needle: &str) -> Option<String> {
    screen
        .lines()
        .map(|l| l.split('│').next().unwrap_or("").trim_end().to_string())
        .find(|l| l.contains(needle) && !l.contains(':'))
}

fn composer_line(screen: &str) -> String {
    let lines: Vec<&str> = screen.lines().collect();
    let at = lines
        .iter()
        .position(|l| l.starts_with(" prompt ─"))
        .unwrap_or_else(|| panic!("no composer:\n{screen}"));
    lines.get(at + 1).unwrap_or(&"").trim_end().to_string()
}

#[test]
fn switch_away_from_a_long_reply_keep_a_draft_and_come_back() {
    let fixture = FixtureProvider::start().unwrap();
    let home = Home::with_fixture(&fixture);
    let gate_dir = home.path.join("gate");
    std::fs::create_dir_all(&gate_dir).unwrap();
    let hooks = format!("gate={}", gate_dir.display());
    let _d = home.start_daemon_env(&[("SMIDDY_TEST_HOOKS", hooks.as_str())]);
    let gate = Gate(&gate_dir);

    let mut pty = Pty::spawn(home.command(), 40, 120);
    pty.wait_for("connected", T);

    // Session A: a long reply. The barrier is armed before it is sent, so
    // no frame passes unless the test steps it: frames are let through one
    // at a time until reply text is committed and shown, and the next one
    // is held.
    let reached = gate_dir.join("frame.reached");
    std::fs::write(gate_dir.join("frame.hold"), b"").unwrap();
    pty.type_text("long reply #words=200 #delay=1\r");
    wait_file(&reached);
    let mut steps = 0;
    while !home
        .events()
        .iter()
        .any(|e| e["kind"] == "stream.frame" && e["data"].to_string().contains("word1"))
    {
        steps += 1;
        assert!(steps <= 50, "no reply text within 50 frames");
        std::fs::remove_file(&reached).unwrap();
        std::fs::write(gate_dir.join("frame.release"), b"").unwrap();
        wait_file(&reached);
    }
    // The committed text is on screen, the reply still running.
    pty.wait_for_fn(T, |s| s.contains("word1") && s.contains("streaming..."));
    assert!(home.kinds().iter().all(|k| k != "attempt.settled"));

    // Ctrl+P, Ctrl+N: session B, empty. The Workspace row for A says it
    // runs and is shown once its summary arrived.
    pty.type_text("\x10");
    let ws = pty.wait_for_fn(T, |s| {
        s.contains("Workspace · 1 session")
            && row(s, "long reply").is_some_and(|r| r.starts_with(">·") && r.contains("running"))
    });
    let a_row = row(&ws, "long reply").unwrap();
    assert!(a_row.starts_with(">·"), "A runs and is shown: {a_row:?}");
    pty.type_text("\x0e");
    let s = pty.wait_for_fn(T, |s| {
        s.contains("Type a prompt") && !s.contains("Workspace")
    });
    assert!(!s.contains("long reply"), "B is a new conversation:\n{s}");

    // Half a prompt in B while A is still held mid-reply.
    let half = "please summarise the";
    pty.type_text(half);
    pty.wait_for_fn(T, |s| composer_line(s) == half);
    assert!(
        home.kinds().iter().all(|k| k != "attempt.settled"),
        "A is still running"
    );

    // A finishes while B is shown: B's status line counts it unread.
    gate.open();
    let s = pty.wait_for_fn(T, |s| s.contains("1 unread"));
    assert_eq!(composer_line(&s), half, "the draft is untouched:\n{s}");
    home.wait_for_kind("attempt.settled", 1, T);

    // Ctrl+P: A is marked unread, B (shown) has a draft.
    pty.type_text("\x10");
    // B has no prompt yet: its row is named by the draft.
    let b_title = "(draft) please summarise the";
    let ws = pty.wait_for_fn(T, |s| {
        s.contains("Workspace · 2 sessions")
            && row(s, "long reply").is_some_and(|r| r.contains("unread"))
            && row(s, b_title).is_some()
    });
    let a_row = row(&ws, "long reply").unwrap();
    assert!(a_row.starts_with('*'), "{a_row:?}");
    assert!(!a_row.contains("running"), "{a_row:?}");
    let b_row = row(&ws, b_title).unwrap();
    assert!(b_row.contains("draft"), "{b_row:?}");
    assert!(b_row.starts_with(" ·"), "B is the shown session: {b_row:?}");
    assert!(ws.contains("1 unread"), "{ws}");

    // Select A, Enter (detail), Enter (open): the whole reply.
    pty.type_text("\x1b[A");
    pty.wait_for_fn(T, |s| s.contains("title: long reply"));
    pty.type_text("\r");
    pty.wait_for("▸ selected session", T);
    pty.type_text("\r");
    // The settled conversation: the last word and no running marker (the
    // last frame and the settlement arrive as separate events).
    let s = pty.wait_for_fn(T, |s| {
        s.contains("word200.")
            && !s.contains("Workspace")
            && !s.contains("streaming...")
            && s.contains(" prompt ─")
    });
    assert_eq!(composer_line(&s), "", "A has no draft:\n{s}");
    // Reading it records it as seen.
    home.wait_for_kind("session.seen", 1, T);

    // Back in the Workspace: A is read; B still has its draft.
    pty.type_text("\x10");
    let ws = pty.wait_for_fn(T, |s| {
        s.contains("Workspace · 2 sessions")
            && !s.contains("unread")
            && row(s, "long reply").is_some_and(|r| r.contains("done"))
            && row(s, b_title).is_some()
    });
    let b_row = row(&ws, b_title).unwrap();
    assert!(b_row.contains("draft"), "{b_row:?}");

    // Open B: the draft is intact; finish and send it.
    pty.type_text("\x1b[B");
    pty.wait_for_fn(T, |s| {
        s.contains("title: (no prompt yet)") && s.contains("draft: please summarise the")
    });
    pty.type_text("\r\r");
    let s = pty.wait_for_fn(T, |s| !s.contains("Workspace") && s.contains(" prompt ─"));
    assert_eq!(composer_line(&s), half, "{s}");
    pty.type_text(" plan #words=3\r");
    pty.wait_for("you: please summarise the plan #words=3", T);
    pty.wait_for("word3.", T);
    home.wait_for_kind("attempt.settled", 2, T);
    let s = pty.wait_for_fn(T, |s| !s.contains("unread"));
    assert!(!s.contains("long reply"), "B shows only its own turn:\n{s}");
    let events = home.events();
    let admitted: Vec<(String, String)> = events
        .iter()
        .filter(|e| e["kind"] == "turn.admitted")
        .map(|e| {
            (
                e["session"].as_str().unwrap().to_string(),
                e["data"]["text"].as_str().unwrap().to_string(),
            )
        })
        .collect();
    let texts: Vec<&str> = admitted.iter().map(|a| a.1.as_str()).collect();
    assert_eq!(
        texts,
        vec![
            "long reply #words=200 #delay=1",
            "please summarise the plan #words=3"
        ]
    );
    let (a_id, b_id) = (&admitted[0].0, &admitted[1].0);
    assert_ne!(a_id, b_id, "two sessions");
    let settled_b = events
        .iter()
        .filter(|e| e["kind"] == "attempt.settled" && e["session"] == b_id.as_str())
        .map(|e| e["seq"].as_i64().unwrap())
        .max()
        .unwrap();
    // B's own answer is recorded as seen as it is read (the conversation
    // never counts its own session, so the screen cannot show this): its
    // persisted marker reaches B's settlement.
    let deadline = Instant::now() + T;
    loop {
        let through = home
            .events()
            .iter()
            .filter(|e| e["kind"] == "session.seen" && e["session"] == b_id.as_str())
            .filter_map(|e| e["data"]["through"].as_i64())
            .max()
            .unwrap_or(0);
        if through >= settled_b {
            break;
        }
        assert!(
            Instant::now() < deadline,
            "B seen through {through}, settled at {settled_b}"
        );
        std::thread::sleep(Duration::from_millis(10));
    }
    assert!(pty.quit().success());
}
