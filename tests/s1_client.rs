//! Client behaviour through the real binary in a terminal: drafts survive
//! detach, notices follow state, pasted newlines never send, a prompt sent
//! right before detaching still arrives, `smiddy stop` drains visibly and is
//! not undone by an attached client, and a broken watch recovers.

mod common;

use common::*;
use std::time::Duration;

const T: Duration = Duration::from_secs(20);

#[test]
fn an_unsent_draft_survives_detach_and_reattach() {
    let fixture = FixtureProvider::start().unwrap();
    let home = Home::with_fixture(&fixture);
    let mut pty = Pty::spawn(home.command(), 24, 120);
    pty.wait_for("connected", T);
    pty.type_text("first #words=200 #delay=20\r");
    pty.wait_for("word2", T);
    pty.type_text("my follow-up draft");
    pty.wait_for("my follow-up draft", T);
    assert!(pty.quit().success());

    let pty = Pty::spawn(home.command(), 24, 120);
    pty.wait_for("Restored your unsent draft", T);
    let screen = pty.wait_for_fn(T, |s| s.contains("my follow-up draft"));
    // It is back in the composer (below the prompt rule), not sent.
    let composer = screen.rsplit(" prompt \u{2500}").next().unwrap_or("");
    assert!(composer.contains("my follow-up draft"), "{screen}");
    assert_eq!(fixture.requests().len(), 1);
    assert!(pty.quit().success());
}

#[test]
fn the_busy_notice_clears_when_the_reply_ends() {
    let fixture = FixtureProvider::start().unwrap();
    let home = Home::with_fixture(&fixture);
    let mut pty = Pty::spawn(home.command(), 24, 140);
    pty.wait_for("connected", T);
    pty.type_text("long #words=40 #delay=25\r");
    pty.wait_for("word2", T);
    pty.type_text("too soon\r");
    pty.wait_for("still running", T);
    // The draft is kept while busy.
    pty.wait_for("too soon", T);
    pty.wait_for_fn(T, |s| s.contains("word40.") && !s.contains("streaming..."));
    let screen = pty.wait_for_fn(T, |s| !s.contains("still running"));
    assert!(screen.contains("Enter send"), "{screen}");
    // Sending now works.
    pty.type_text("\r");
    pty.wait_for("You said: too soon.", T);
    assert!(pty.quit().success());
}

#[test]
fn pasted_newlines_do_not_send() {
    let fixture = FixtureProvider::start().unwrap();
    let home = Home::with_fixture(&fixture);
    let mut pty = Pty::spawn(home.command(), 24, 120);
    pty.wait_for("connected", T);
    // A bracketed paste containing carriage returns.
    pty.type_text("\x1b[200~line one\rline two\r\x1b[201~");
    pty.wait_for("line two", T);
    std::thread::sleep(Duration::from_millis(300));
    assert!(fixture.requests().is_empty(), "a paste must not submit");
    pty.type_text("\r");
    pty.wait_for("You said: line one line two.", T);
    // Pasted text is kept verbatim, its final newline included.
    assert_eq!(fixture.requests()[0].last_user(), "line one\nline two\n");
    assert!(pty.quit().success());
}

#[test]
fn enter_then_immediate_detach_still_sends_the_prompt() {
    let fixture = FixtureProvider::start().unwrap();
    let home = Home::with_fixture(&fixture);
    let mut pty = Pty::spawn(home.command(), 24, 120);
    pty.wait_for("connected", T);
    // Enter and Ctrl+Q in one write, so both land in one input batch.
    pty.type_text("send me #words=2\r\x11");
    let status = pty.wait_exit(T);
    assert!(status.success());
    home.wait_for_kind("attempt.settled", 1, T);
    assert_eq!(fixture.requests().len(), 1);
}

#[test]
fn stop_drains_visibly_and_attached_clients_do_not_restart_the_daemon() {
    let fixture = FixtureProvider::start().unwrap();
    let home = Home::with_fixture(&fixture);
    let mut pty = Pty::spawn(home.command(), 24, 140);
    pty.wait_for("connected", T);
    let pid = home.verified_daemon_pid().unwrap();
    pty.type_text("long #words=60 #delay=30\r");
    pty.wait_for("word2", T);

    let mut stop = home.command();
    stop.arg("stop");
    let out = home.output_within(stop, T);
    let text = String::from_utf8_lossy(&out.stdout);
    assert!(
        text.contains("stopping after 1 running reply finishes"),
        "{text}"
    );
    // The attached client shows the drain and how to cut it short.
    pty.wait_for("daemon stopping, 1 running · Ctrl+C to cancel", T);
    // A second stop forces nothing.
    let mut again = home.command();
    again.arg("stop");
    assert!(home.output_within(again, T).status.success());
    // The reply still finishes; then the daemon exits and stays stopped.
    home.wait_for_kind("attempt.settled", 1, T);
    pty.wait_for("daemon stopped", T);
    let deadline = std::time::Instant::now() + T;
    while alive(pid) && std::time::Instant::now() < deadline {
        std::thread::sleep(Duration::from_millis(20));
    }
    assert!(!alive(pid));
    std::thread::sleep(Duration::from_millis(500));
    assert!(
        home.verified_daemon_pid().is_none(),
        "the client must not start a new daemon after an explicit stop"
    );
    assert!(pty.quit().success());
}

#[test]
fn cancel_during_drain_lets_the_daemon_stop() {
    let fixture = FixtureProvider::start().unwrap();
    let home = Home::with_fixture(&fixture);
    let mut pty = Pty::spawn(home.command(), 24, 140);
    pty.wait_for("connected", T);
    pty.type_text("forever #words=5 #hang\r");
    pty.wait_for("word1", T);
    let mut stop = home.command();
    stop.arg("stop");
    home.output_within(stop, T);
    pty.wait_for("Ctrl+C to cancel", T);
    pty.type_text("\x03");
    home.wait_for_kind("attempt.cancelled", 1, T);
    pty.wait_for("daemon stopped", T);
    assert!(pty.quit().success());
}

#[test]
fn a_watch_that_fails_is_reopened_from_the_cursor() {
    let fixture = FixtureProvider::start().unwrap();
    let home = Home::with_fixture(&fixture);
    // The daemon's first watch scan fails once.
    let _d = home.start_daemon_env(&[("SMIDDY_TEST_HOOKS", "watch_error_once")]);
    let mut pty = Pty::spawn(home.command(), 24, 120);
    pty.wait_for("connected", T);
    pty.type_text("after the error #words=3\r");
    pty.wait_for("You said: after the error.", T);
    pty.wait_for("word3.", T);
    assert!(pty.quit().success());
}
