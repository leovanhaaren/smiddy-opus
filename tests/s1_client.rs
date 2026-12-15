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
    let _d = home.start_daemon_env(&[("SMIDDY_TEST_HOOKS", "watch_error_at=1")]);
    let mut pty = Pty::spawn(home.command(), 24, 120);
    pty.wait_for("connected", T);
    pty.type_text("after the error #words=3\r");
    pty.wait_for("You said: after the error.", T);
    pty.wait_for("word3.", T);
    assert!(pty.quit().success());
}

#[test]
fn a_draft_typed_before_connecting_survives_an_immediate_detach() {
    let fixture = FixtureProvider::start().unwrap();
    let home = Home::with_fixture(&fixture);
    let mut cmd = home.command();
    cmd.env("SMIDDY_TEST_CONNECT_DELAY_MS", "3000");
    let mut pty = Pty::spawn(cmd, 24, 120);
    pty.wait_for("starting smiddy daemon", T);
    pty.type_text("typed before connecting");
    pty.wait_for("typed before connecting", T);
    pty.type_text("\x11");
    assert!(pty.wait_exit(T).success());

    let pty = Pty::spawn(home.command(), 24, 120);
    pty.wait_for("Restored your unsent draft", T);
    pty.wait_for("typed before connecting", T);
    assert!(fixture.requests().is_empty());
    assert!(pty.quit().success());
}

#[test]
fn two_clients_keep_each_others_drafts() {
    let fixture = FixtureProvider::start().unwrap();
    let home = Home::with_fixture(&fixture);
    let mut a = Pty::spawn(home.command(), 24, 120);
    a.wait_for("connected", T);
    let b = Pty::spawn(home.command(), 24, 120);
    b.wait_for("connected", T);
    a.type_text("draft from a");
    a.wait_for("draft from a", T);
    assert!(a.quit().success());
    // B exits with an empty composer; A's draft must survive.
    assert!(b.quit().success());
    let mut c = Pty::spawn(home.command(), 24, 120);
    c.wait_for("draft from a", T);
    c.type_text(" and more");
    assert!(c.quit().success());
    let d = Pty::spawn(home.command(), 24, 120);
    d.wait_for("draft from a and more", T);
    assert!(d.quit().success());
}

#[test]
fn a_symlinked_drafts_directory_is_never_followed() {
    let fixture = FixtureProvider::start().unwrap();
    let home = Home::with_fixture(&fixture);
    let outside = Home::new();
    std::fs::write(outside.path.join("keep.txt"), "keep").unwrap();
    std::os::unix::fs::symlink(&outside.path, home.path.join("drafts")).unwrap();
    let mut pty = Pty::spawn(home.command(), 24, 120);
    pty.wait_for("connected", T);
    pty.type_text("some text");
    pty.wait_for("some text", T);
    pty.type_text("\x11");
    pty.wait_exit(T);
    assert_eq!(
        std::fs::read_dir(&outside.path).unwrap().count(),
        1,
        "nothing written or removed outside the home"
    );
    assert_eq!(
        std::fs::read_to_string(outside.path.join("keep.txt")).unwrap(),
        "keep"
    );
}

#[test]
fn cancel_then_immediate_detach_still_cancels() {
    let fixture = FixtureProvider::start().unwrap();
    let home = Home::with_fixture(&fixture);
    let mut pty = Pty::spawn(home.command(), 24, 120);
    pty.wait_for("connected", T);
    pty.type_text("long #words=300 #delay=20\r");
    pty.wait_for("word2", T);
    // Ctrl+C and Ctrl+Q in one write, then keys that must be ignored.
    pty.type_text("\x03\x11ignored\r");
    assert!(pty.wait_exit(T).success());
    home.wait_for_kind("attempt.cancelled", 1, T);
    assert_eq!(
        fixture.requests().len(),
        1,
        "nothing typed after Ctrl+Q was sent"
    );
}

#[test]
fn a_storage_error_on_submit_is_resolved_without_reconnecting() {
    let fixture = FixtureProvider::start().unwrap();
    let home = Home::with_fixture(&fixture);
    let _d = home.start_daemon_env(&[("SMIDDY_TEST_HOOKS", "fail_admission")]);
    let mut pty = Pty::spawn(home.command(), 24, 140);
    pty.wait_for("connected", T);
    pty.type_text("first #words=2\r");
    // The admission failed: the client finds out by asking and gives the
    // prompt back, without a reconnect.
    pty.wait_for("never received your prompt", T);
    pty.wait_for("first #words=2", T);
    pty.type_text("\r");
    pty.wait_for("You said: first.", T);
    pty.wait_for_fn(T, |s| s.contains("word2.") && !s.contains("streaming..."));
    pty.type_text("second #words=2\r");
    pty.wait_for("You said: second.", T);
    assert!(pty.quit().success());
}

#[test]
fn an_oversized_prompt_is_given_back_not_lost() {
    let fixture = FixtureProvider::start().unwrap();
    let home = Home::with_fixture(&fixture);
    let mut pty = Pty::spawn(home.command(), 24, 140);
    pty.wait_for("connected", T);
    let big = "z".repeat(smiddy::session::MAX_PROMPT_BYTES + 10);
    pty.type_text(&format!("\x1b[200~{big}\x1b[201~"));
    pty.type_text("\r");
    pty.wait_for("over the", T);
    // Still usable: clear it and send something else.
    pty.type_text("\x15small #words=1\r");
    pty.wait_for("You said: small.", T);
    assert!(pty.quit().success());
    assert_eq!(fixture.requests().len(), 1);
}

#[test]
fn a_fresh_client_can_cancel_a_hung_reply_during_drain() {
    let fixture = FixtureProvider::start().unwrap();
    let home = Home::with_fixture(&fixture);
    let mut pty = Pty::spawn(home.command(), 24, 140);
    pty.wait_for("connected", T);
    pty.type_text("forever #words=5 #hang\r");
    pty.wait_for("word1", T);
    assert!(pty.quit().success());
    let pid = home.verified_daemon_pid().unwrap();
    let mut stop = home.command();
    stop.arg("stop");
    let out = home.output_within(stop, T);
    let text = String::from_utf8_lossy(&out.stdout);
    // The running turn is named, not just counted.
    assert!(text.contains("turn 1 attempt 1"), "{text}");
    // A new client attaches to the draining daemon and cancels.
    let mut pty = Pty::spawn(home.command(), 24, 140);
    pty.wait_for("daemon stopping, 1 running", T);
    pty.type_text("\x03");
    home.wait_for_kind("attempt.cancelled", 1, T);
    pty.wait_for("daemon stopped", T);
    assert!(home.wait_gone(pid, T));
    std::thread::sleep(Duration::from_millis(500));
    assert_eq!(
        home.daemon_identity(),
        DaemonIdentity::Absent,
        "no new daemon"
    );
    assert!(pty.quit().success());
}

#[test]
fn stopping_an_idle_daemon_never_restarts_it() {
    let fixture = FixtureProvider::start().unwrap();
    let home = Home::with_fixture(&fixture);
    for _ in 0..5 {
        let pty = Pty::spawn(home.command(), 24, 140);
        pty.wait_for("connected", T);
        let pid = home.verified_daemon_pid().unwrap();
        let mut stop = home.command();
        stop.arg("stop");
        assert!(home.output_within(stop, T).status.success());
        pty.wait_for("daemon stopped", T);
        assert!(home.wait_gone(pid, T));
        std::thread::sleep(Duration::from_millis(300));
        assert_eq!(home.daemon_identity(), DaemonIdentity::Absent);
        assert!(pty.quit().success());
    }
}

#[test]
fn a_watch_that_fails_mid_reply_resumes_from_its_cursor() {
    let fixture = FixtureProvider::start().unwrap();
    let home = Home::with_fixture(&fixture);
    // The second watch scan fails: after the first page was delivered.
    let _d = home.start_daemon_env(&[("SMIDDY_TEST_HOOKS", "watch_error_at=2")]);
    let mut pty = Pty::spawn(home.command(), 24, 140);
    pty.wait_for("connected", T);
    pty.type_text("resume #words=30 #delay=20\r");
    pty.wait_for_fn(T, |s| s.contains("word30.") && !s.contains("streaming..."));
    // Each word appears exactly once: no gap and no replay from zero.
    let screen = pty.contents();
    assert_eq!(screen.matches("word7 ").count(), 1, "{screen}");
    assert_eq!(screen.matches("You said: resume.").count(), 1, "{screen}");
    assert!(pty.quit().success());
}
