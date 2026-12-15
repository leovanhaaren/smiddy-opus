//! The S2 user journey through the real binary in a terminal: send a prompt,
//! press Ctrl+O while it streams, drill to a chunk and view its JSON, quit,
//! `smiddy stop`, start again and find the same chunk at the same address,
//! then replay the turn offline.

mod common;

use common::*;
use std::time::Duration;

const T: Duration = Duration::from_secs(20);

/// The line of a screen holding `needle`.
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

/// The selected tree row: the one drawn reversed has its text padded to the
/// full width; recognise it by what the selection pane names.
fn address(screen: &str) -> Option<String> {
    selected(screen)
        .lines()
        .find(|l| l.contains("address"))
        .map(|l| l.trim().to_string())
}

/// Press keys and wait until the selection shows a line containing `want`.
fn step_to(pty: &mut Pty, keys: &str, want: &str) -> String {
    pty.type_text(keys);
    let s = pty.wait_for_fn(T, |s| selected(s).contains(want));
    selected(&s)
}

/// From an opened Inspector, select the "You said: ..." text chunk of turn 1
/// by walking the tree, and return its address line.
fn select_you_said_chunk(pty: &mut Pty) -> String {
    step_to(pty, "\x1b[H", "turn 1 ");
    // Down through the tree until the text run is selected.
    let mut sel = String::new();
    for _ in 0..12 {
        let before = selected(&pty.contents());
        pty.type_text("\x1b[B");
        let s = pty.wait_for_fn(T, |s| selected(s) != before);
        sel = selected(&s);
        if sel.lines().any(|l| l.trim_start().starts_with("text  ")) {
            break;
        }
    }
    assert!(sel.contains("text  "), "{sel}");
    // Open the run if needed, then its first chunk, then walk down to the
    // chunk holding "You said".
    if !pty.contents().contains("▾ text  ") {
        pty.type_text("\x1b[C");
        pty.wait_for("▾ text  ", T);
    }
    step_to(pty, "\x1b[C", "address");
    for _ in 0..6 {
        if selected(&pty.contents()).contains("You said: inspect this.") {
            break;
        }
        let before = address(&pty.contents());
        pty.type_text("\x1b[B");
        pty.wait_for_fn(T, |s| address(s) != before);
    }
    let sel = selected(&pty.contents());
    assert!(sel.contains("You said: inspect this."), "{sel}");
    line_with(&sel, "address")
}

/// `#seq:ordinal` from an address line.
fn seq_ordinal(address: &str) -> (String, String) {
    let tail = address.rsplit('#').next().unwrap();
    let (q, o) = tail.split_once(':').unwrap();
    (q.trim().to_string(), o.trim().to_string())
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
    let s = pty.wait_for_fn(T, |s| s.contains("text  ") && s.contains(" ms"));
    assert!(s.contains("turn 1") && s.contains("attempt 1"), "{s}");

    // Pick a chunk: moving the cursor stops following.
    let addr = select_you_said_chunk(&mut pty);
    assert!(
        !pty.contents().contains("[following]"),
        "reading does not follow"
    );
    assert!(addr.contains("turn 1 · step 1 · attempt 1 · #"), "{addr}");
    let (seq, ordinal) = seq_ordinal(&addr);

    // Expand it, then its JSON: the selected chunk's own event, whose chunk
    // at that ordinal is this text.
    pty.type_text("\r");
    pty.wait_for(" expanded ", T);
    let time = line_with(&pty.contents(), "time ");
    pty.type_text("\r");
    let json = pty.wait_for_fn(T, |s| s.contains("event JSON") && s.contains("\"seq\""));
    assert!(json.contains(&format!("\"seq\": {seq},")), "{json}");
    assert!(json.contains("\"kind\": \"stream.frame\""), "{json}");
    let ev = home
        .events()
        .into_iter()
        .find(|e| e["seq"].as_i64().map(|q| q.to_string()) == Some(seq.clone()))
        .unwrap();
    let ordinal: usize = ordinal.parse().unwrap();
    assert_eq!(
        ev["data"]["chunks"][ordinal]["t"],
        "You said: inspect this."
    );

    // Esc twice back to the tree, a third time to the conversation.
    pty.type_text("\x1b");
    pty.wait_for(" expanded ", T);
    pty.type_text("\x1b");
    pty.wait_for(" selected ", T);
    pty.type_text("\x1b");
    pty.wait_for(" prompt ", T);

    // Quit, stop the daemon once the reply has finished, start again.
    assert!(pty.quit().success());
    home.wait_for_kind("attempt.settled", 1, T);
    let out = home.output_within(home.command_with("stop"), T);
    assert!(
        out.status.success(),
        "{}",
        String::from_utf8_lossy(&out.stderr)
    );
    assert!(home.wait_no_daemon(T), "the daemon stopped");

    let mut pty = Pty::spawn(home.command(), 40, 120);
    pty.wait_for("word120.", T);
    pty.type_text("\x0f");
    pty.wait_for("Inspector", T);
    pty.wait_for("text  ", T);
    assert!(
        !pty.contents().contains("[following]"),
        "a finished turn is not followed"
    );
    let again = select_you_said_chunk(&mut pty);
    assert_eq!(again, addr, "the same chunk at the same address");
    pty.type_text("\r");
    pty.wait_for(" expanded ", T);
    assert_eq!(line_with(&pty.contents(), "time "), time, "same timing");
    assert!(pty.quit().success());

    // Replay the turn offline; the provider sees nothing.
    let before = fixture.requests().len();
    let mut cmd = home.command_with("replay");
    cmd.args(["--speed", "10"])
        .env("SMIDDY_REPLAY_SCRATCH", &home.path);
    let out = home.output_within(cmd, T);
    let text = String::from_utf8_lossy(&out.stdout);
    assert!(
        out.status.success(),
        "{text}{}",
        String::from_utf8_lossy(&out.stderr)
    );
    assert!(text.contains("verdict: match"), "{text}");
    assert_eq!(fixture.requests().len(), before);
}
