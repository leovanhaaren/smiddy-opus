//! The S2 user journey through the real binary in a terminal: send a prompt,
//! press Ctrl+O while it streams, drill to a chunk and view its JSON, quit,
//! `smiddy stop`, start again and find the same chunk at the same address,
//! then replay the turn offline.

mod common;

use common::*;
use std::time::{Duration, Instant};

const T: Duration = Duration::from_secs(20);

/// The line of the screen holding `needle`.
fn line_with(screen: &str, needle: &str) -> String {
    screen
        .lines()
        .find(|l| l.contains(needle))
        .unwrap_or_else(|| panic!("no line with {needle:?}:\n{screen}"))
        .trim()
        .to_string()
}

/// The selection pane below the tree.
fn selected(screen: &str) -> String {
    screen.split(" selected ").nth(1).unwrap_or("").to_string()
}

/// Press a key and wait until the selection pane changes.
fn step(pty: &mut Pty, keys: &str) -> String {
    let before = selected(&pty.contents());
    pty.type_text(keys);
    let s = pty.wait_for_fn(T, |s| selected(s) != before);
    selected(&s)
}

/// From an opened Inspector, select the third chunk of the text block of
/// turn 1 ("You said: ...") and return its address line.
fn select_you_said_chunk(pty: &mut Pty) -> String {
    let mut sel = step(pty, "\x1b[H"); // Home: turn 1
    for _ in 0..10 {
        if sel.contains("text block") {
            break;
        }
        sel = step(pty, "\x1b[B");
    }
    assert!(sel.contains("text block"), "{sel}");
    // Right on an expanded block enters its first chunk.
    let s = pty.contents();
    if s.contains("▸ text block") {
        pty.type_text("\x1b[C");
        pty.wait_for("▾ text block", T);
    }
    step(pty, "\x1b[C");
    step(pty, "\x1b[B");
    let sel = step(pty, "\x1b[B");
    assert!(sel.contains("You said: inspect this."), "{sel}");
    line_with(&sel, "address")
}

#[test]
fn inspect_a_live_reply_reopen_it_after_restart_and_replay_it() {
    let fixture = FixtureProvider::start().unwrap();
    let home = Home::with_fixture(&fixture);

    let mut pty = Pty::spawn(home.command(), 40, 120);
    pty.wait_for(" prompt ", T);
    pty.type_text("inspect this #words=120 #delay=25\r");
    pty.wait_for("word3", T);

    // Ctrl+O while it streams: the Inspector opens at the latest chunk and follows.
    pty.type_text("\x0f");
    pty.wait_for("Inspector", T);
    pty.wait_for("[following]", T);
    let s = pty.wait_for_fn(T, |s| {
        s.contains("text block") && s.contains("+") && s.contains(" ms")
    });
    assert!(s.contains("turn 1"), "{s}");
    assert!(s.contains("attempt 1"), "{s}");

    // Pick a chunk: moving the cursor stops following.
    let address = select_you_said_chunk(&mut pty);
    let s = pty.contents();
    assert!(
        !s.contains("[following]"),
        "reading history does not follow:\n{s}"
    );
    assert!(
        address.contains("turn 1 · step 1 · attempt 1 · #"),
        "{address}"
    );
    assert!(address.contains(':'), "a chunk ordinal: {address}");

    // Expand it, then its JSON.
    pty.type_text("\r");
    pty.wait_for("expanded", T);
    let time = line_with(&pty.contents(), "time ");
    pty.type_text("\r");
    pty.wait_for("event JSON", T);
    pty.wait_for("\"kind\": \"stream.frame\"", T);
    // Esc twice back to the tree, a third time to the conversation.
    pty.type_text("\x1b");
    pty.wait_for("expanded", T);
    pty.type_text("\x1b");
    pty.wait_for(" selected ", T);
    pty.type_text("\x1b");
    pty.wait_for(" prompt ", T);

    // Quit, stop the daemon after the reply finishes, start again.
    assert!(pty.quit().success());
    home.wait_for_kind("attempt.settled", 1, T);
    let pid = home.daemon_pid().unwrap();
    assert!(home
        .command()
        .arg("stop")
        .output()
        .unwrap()
        .status
        .success());
    let deadline = Instant::now() + T;
    while alive(pid) && Instant::now() < deadline {
        std::thread::sleep(Duration::from_millis(10));
    }
    assert!(!alive(pid));

    let mut pty = Pty::spawn(home.command(), 40, 120);
    pty.wait_for("word120.", T);
    pty.type_text("\x0f");
    pty.wait_for("Inspector", T);
    let s = pty.contents();
    assert!(
        !s.contains("[following]"),
        "a finished turn is not followed:\n{s}"
    );
    pty.wait_for("text block", T);
    let again = select_you_said_chunk(&mut pty);
    assert_eq!(again, address, "the same chunk at the same address");
    pty.type_text("\r");
    pty.wait_for("expanded", T);
    assert_eq!(line_with(&pty.contents(), "time "), time, "same timing");
    assert!(pty.quit().success());

    // Replay the turn offline, the provider gone.
    drop(fixture);
    let out = home
        .command()
        .args(["replay", "--speed", "10"])
        .output()
        .unwrap();
    let text = String::from_utf8_lossy(&out.stdout);
    assert!(
        out.status.success(),
        "{text}{}",
        String::from_utf8_lossy(&out.stderr)
    );
    assert!(text.contains("verdict: match"), "{text}");
}
