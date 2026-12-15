//! The S1 user journey through the real binary in a terminal: type before
//! the daemon is ready, send, watch it stream, quit mid-reply, come back to
//! the reply, edit `prompts/system.md`, and see the next reply follow it.

mod common;

use common::*;
use std::time::Duration;

const T: Duration = Duration::from_secs(20);

#[test]
fn leave_a_reply_running_and_change_the_next_system_prompt() {
    let fixture = FixtureProvider::start().unwrap();
    let home = Home::with_fixture(&fixture);

    // A fresh terminal: no daemon yet. Type before it is ready.
    let mut cmd = home.command();
    cmd.env("SMIDDY_TEST_CONNECT_DELAY_MS", "300");
    let mut pty = Pty::spawn(cmd, 24, 80);
    pty.type_text("tell me a story #words=150 #delay=20");
    pty.wait_for("starting smiddy daemon", T);
    pty.wait_for("tell me a story", T);
    pty.type_text("\r");

    // It streams.
    pty.wait_for("connected", T);
    pty.wait_for("You said: tell me a story.", T);
    pty.wait_for("word5", T);
    pty.wait_for("streaming...", T);

    // Quit mid-reply.
    assert!(pty.quit().success());
    assert!(!home.kinds().iter().any(|k| k == "attempt.settled"));

    // Come back: the reply is still streaming or finished.
    let pty = Pty::spawn(home.command(), 24, 80);
    pty.wait_for("You said: tell me a story.", T);
    pty.wait_for_fn(T, |s| s.contains("word150.") && !s.contains("streaming..."));

    // Edit the system prompt outside smiddy; the next reply follows it.
    home.write("prompts/system.md", "Speak only in haiku.\n");
    let mut pty = pty;
    pty.type_text("and now? #words=2\r");
    pty.wait_for("[system: Speak only in haiku.]", T);
    pty.wait_for("You said: and now?.", T);
    assert!(pty.quit().success());

    let reqs = fixture.requests();
    assert_eq!(reqs.len(), 2);
    assert!(reqs[0].system().contains("smiddy"));
    assert_eq!(reqs[1].system(), "Speak only in haiku.\n");
}
