//! Client behaviour through the real binary in a terminal: quitting with
//! unsent text asks first, notices follow state, pasted newlines never send,
//! a prompt or cancel sent right before detaching still arrives and is
//! reported truthfully, `smiddy stop` drains visibly and no client starts a
//! daemon again, and a broken watch recovers.

mod common;

use common::*;
use std::time::Duration;

const T: Duration = Duration::from_secs(20);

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

#[test]
fn quitting_with_unsent_text_asks_first_and_keeps_nothing_on_disk() {
    let fixture = FixtureProvider::start().unwrap();
    let home = Home::with_fixture(&fixture);
    let mut pty = Pty::spawn(home.command(), 24, 140);
    pty.wait_for("connected", T);
    pty.type_text("my draft");
    pty.wait_for("my draft", T);
    // The first Ctrl+Q only warns; typing goes on editing.
    pty.type_text("\x11");
    pty.wait_for("Ctrl+Q again quits", T);
    pty.type_text(" more");
    pty.wait_for("my draft more", T);
    std::thread::sleep(Duration::from_millis(200));
    assert!(pty.child.try_wait().unwrap().is_none(), "still running");
    // Enter after the warning neither sends nor quits; it only dismisses.
    pty.type_text("\x11");
    pty.wait_for("Ctrl+Q again quits", T);
    pty.type_text("\r");
    std::thread::sleep(Duration::from_millis(300));
    assert!(
        fixture.requests().is_empty(),
        "Enter after the warning sent"
    );
    assert!(pty.child.try_wait().unwrap().is_none(), "still running");
    // Ctrl+Q twice quits and says the draft is gone.
    pty.type_text("\x11");
    pty.wait_for("Ctrl+Q again quits", T);
    pty.type_text("\x11");
    assert!(pty.wait_exit(T).success());
    pty.wait_for("Your unsent draft was discarded.", T);
    assert!(!home.path.join("drafts").exists(), "no draft files");
    assert!(fixture.requests().is_empty());
    // A new client starts with an empty composer.
    let pty = Pty::spawn(home.command(), 24, 140);
    pty.wait_for("connected", T);
    assert!(!pty.contents().contains("my draft"));
    assert!(pty.quit().success());
}

#[test]
fn enter_then_quit_before_connecting_sends_the_prompt() {
    let fixture = FixtureProvider::start().unwrap();
    let home = Home::with_fixture(&fixture);
    let mut cmd = home.command();
    cmd.env("SMIDDY_TEST_CONNECT_DELAY_MS", "1500");
    let mut pty = Pty::spawn(cmd, 24, 140);
    pty.wait_for("starting smiddy daemon", T);
    // Enter and Ctrl+Q before the client has connected.
    pty.type_text("early prompt #words=2\r\x11");
    assert!(pty.wait_exit(T).success());
    home.wait_for_kind("attempt.settled", 1, T);
    assert_eq!(fixture.requests().len(), 1);
    assert_eq!(fixture.requests()[0].last_user(), "early prompt #words=2");
    let screen = pty.contents();
    assert!(!screen.contains("discarded"), "{screen}");
    assert!(!screen.contains("not sent"), "{screen}");
    assert!(!home.path.join("drafts").exists());
}

#[test]
fn cancel_then_immediate_detach_cancels_and_says_so() {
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
    let screen = pty.wait_for("The reply was cancelled.", T);
    let _ = screen;
    assert!(
        !pty.contents().contains("keeps running"),
        "{}",
        pty.contents()
    );
    assert_eq!(
        fixture.requests().len(),
        1,
        "nothing typed after Ctrl+Q was sent"
    );
}

#[test]
fn a_cancel_that_cannot_be_sent_is_reported() {
    let fixture = FixtureProvider::start().unwrap();
    let home = Home::with_fixture(&fixture);
    let d = home.start_daemon();
    let mut pty = Pty::spawn(home.command(), 24, 140);
    pty.wait_for("connected", T);
    pty.type_text("forever #words=5 #hang\r");
    pty.wait_for("word1", T);
    // The daemon dies (our own Child, killed through its handle).
    drop(d);
    pty.wait_for("daemon stopped", T);
    // Ctrl+C and Ctrl+Q in one write: the notice is gone at once, so the
    // shell must say it.
    pty.type_text("\x03\x11");
    assert!(pty.wait_exit(T).success());
    pty.wait_for("cancel was not sent", T);
}

#[test]
fn retry_then_immediate_detach_reports_a_running_retry() {
    let fixture = FixtureProvider::start().unwrap();
    let home = Home::with_fixture(&fixture);
    let mut pty = Pty::spawn(home.command(), 24, 140);
    pty.wait_for("connected", T);
    pty.type_text("fails #truncate #words=2\r");
    pty.wait_for("Ctrl+R retries", T);
    // Ctrl+R and Ctrl+Q in one write.
    pty.type_text("\x12\x11");
    assert!(pty.wait_exit(T).success());
    home.wait_for_kind("attempt.retry_admitted", 1, T);
    let screen = pty.contents();
    assert!(!screen.contains("cancelled"), "{screen}");
    assert!(!screen.contains("may not have reached"), "{screen}");
}

#[test]
fn retry_or_send_then_immediate_detach_after_a_cancel_says_the_reply_runs() {
    // QA: after a cancel, Ctrl+R (or Enter) with Ctrl+Q in one write exited
    // silently while the new attempt ran.
    let fixture = FixtureProvider::start().unwrap();
    let home = Home::with_fixture(&fixture);
    let mut pty = Pty::spawn(home.command(), 24, 140);
    pty.wait_for("connected", T);
    pty.type_text("first #words=200 #delay=20\r");
    pty.wait_for("word2", T);
    pty.type_text("\x03");
    pty.wait_for("Ctrl+R retries", T);
    pty.type_text("\x12\x11");
    assert!(pty.wait_exit(T).success());
    pty.wait_for("The reply keeps running", T);
    assert!(
        !pty.contents().contains("was cancelled"),
        "{}",
        pty.contents()
    );
    home.wait_for_kind("attempt.retry_admitted", 1, T);
    // The same for a new prompt sent right before detaching.
    let mut c = Client::connect(&home);
    let s = c.open();
    c.call(serde_json::json!({"type": "cancel", "session": s}));
    home.wait_for_kind("attempt.cancelled", 2, T);
    let mut pty = Pty::spawn(home.command(), 24, 140);
    pty.wait_for("connected", T);
    pty.type_text("next #words=200 #delay=20\r\x11");
    assert!(pty.wait_exit(T).success());
    pty.wait_for("The reply keeps running", T);
}

#[test]
fn another_clients_retry_after_my_cancel_is_not_reported_as_cancelled() {
    let fixture = FixtureProvider::start().unwrap();
    let home = Home::with_fixture(&fixture);
    let mut a = Pty::spawn(home.command(), 24, 140);
    a.wait_for("connected", T);
    a.type_text("first #words=200 #delay=20\r");
    a.wait_for("word2", T);
    a.type_text("\x03");
    home.wait_for_kind("attempt.cancelled", 1, T);
    // Client B retries; attempt 2 streams.
    let mut c = Client::connect(&home);
    let s = c.open();
    let r =
        c.call(serde_json::json!({"type": "retry", "command_id": "b-r", "session": s, "turn": 1}));
    assert_eq!(r["attempt"], 2, "{r}");
    a.wait_for("attempt 1 (cancelled)", T);
    a.type_text("\x11");
    assert!(a.wait_exit(T).success());
    let screen = a.contents();
    assert!(!screen.contains("The reply was cancelled."), "{screen}");
    assert!(screen.contains("keeps running"), "{screen}");
}

#[test]
fn a_refused_client_sends_nothing_and_quits_without_losing_unseen_work() {
    // QA: a client refused during shutdown offered Enter and queued prompts
    // that could never be sent.
    let fixture = FixtureProvider::start().unwrap();
    let home = Home::with_fixture(&fixture);
    let mut pty = Pty::spawn(home.command(), 24, 140);
    pty.wait_for("connected", T);
    pty.type_text("forever #words=1 #hang\r");
    pty.wait_for("word1", T);
    assert!(pty.quit().success());
    let mut stop = home.command();
    stop.arg("stop");
    home.output_within(stop, T);
    let mut refused = Pty::spawn(home.command(), 24, 140);
    refused.wait_for("smiddy cancel", T);
    let screen = refused.contents();
    assert!(!screen.contains("Enter send"), "{screen}");
    refused.type_text("never sent\r");
    refused.wait_for("quitting discards your text", T);
    let screen = refused.contents();
    assert!(!screen.contains("waiting to be sent"), "{screen}");
    assert!(!screen.contains("kept"), "{screen}");
    // Quitting asks first (unsent text), then says it was discarded.
    refused.type_text("\x11");
    refused.wait_for("Ctrl+Q again quits", T);
    refused.type_text("\x11");
    assert!(refused.wait_exit(T).success());
    refused.wait_for("discarded", T);
    assert_eq!(fixture.requests().len(), 1);
    assert!(home.stop_detached_daemon(T));
}

#[test]
fn a_busy_refusal_while_detaching_stops_the_detach_and_returns_the_prompt() {
    // The daemon refuses a prompt as busy while the client detaches. Since
    // S3 the client refuses Enter itself when it shows a reply running, so
    // the daemon's refusal is reached the way it still can be: a prompt
    // queued before the client connected, sent before the client has seen
    // the reply another client started.
    let fixture = FixtureProvider::start().unwrap();
    let home = Home::with_fixture(&fixture);
    let _d = home.start_daemon();
    let mut other = Client::connect(&home);
    let s = other.open();
    let r = other.submit("other", &s, "long #words=5 #hang");
    assert_eq!(r["type"], "admitted", "{r}");
    let mut cmd = home.command();
    cmd.env("SMIDDY_TEST_CONNECT_DELAY_MS", "1500");
    let mut pty = Pty::spawn(cmd, 24, 160);
    pty.wait_for("starting smiddy daemon", T);
    // Enter queues the prompt, Ctrl+Q starts detaching, in one write.
    pty.type_text("second prompt\r\x11");
    pty.wait_for("detaching stopped", T);
    assert!(
        pty.child.try_wait().unwrap().is_none(),
        "exited and dropped the prompt"
    );
    let screen = pty.wait_for_fn(T, |s| {
        s.rsplit(" prompt \u{2500}")
            .next()
            .is_some_and(|c| c.contains("second prompt"))
    });
    assert!(screen.contains("still running"), "{screen}");
    // Back at an editable prompt: typing edits the returned draft.
    pty.type_text("!");
    pty.wait_for("second prompt!", T);
    assert_eq!(
        fixture.requests().len(),
        1,
        "the refused prompt was not sent"
    );
    let admitted = home
        .kinds()
        .iter()
        .filter(|k| k.as_str() == "turn.admitted")
        .count();
    assert_eq!(admitted, 1);
    pty.type_text("\x11");
    pty.wait_for("Ctrl+Q again quits", T);
    pty.type_text("\x11");
    assert!(pty.wait_exit(T).success());
    other.call(serde_json::json!({"type": "cancel", "session": s}));
}

#[test]
fn enter_while_the_shown_reply_runs_keeps_the_draft_and_sends_nothing() {
    // S3.4: the client refuses a second prompt itself while it shows the
    // reply running; Ctrl+Q then warns about the kept draft.
    let fixture = FixtureProvider::start().unwrap();
    let home = Home::with_fixture(&fixture);
    let mut pty = Pty::spawn(home.command(), 24, 160);
    pty.wait_for("connected", T);
    pty.type_text("long #words=200 #delay=20\r");
    pty.wait_for("word2", T);
    pty.type_text("second prompt\r\x11");
    pty.wait_for("Unsent text is not kept. Ctrl+Q again quits.", T);
    let screen = pty.contents();
    let composer = screen.rsplit(" prompt \u{2500}").next().unwrap_or("");
    assert!(composer.contains("second prompt"), "{screen}");
    assert_eq!(
        fixture.requests().len(),
        1,
        "the refused prompt was not sent"
    );
    pty.type_text("\x11");
    assert!(pty.wait_exit(T).success());
}

#[test]
fn keys_while_detaching_do_not_pull_back_the_waiting_prompt() {
    // Before the client connects: Enter queues the prompt, Ctrl+Q starts
    // detaching, Ctrl+C must not take the prompt back out of the queue.
    let fixture = FixtureProvider::start().unwrap();
    let home = Home::with_fixture(&fixture);
    let mut cmd = home.command();
    cmd.env("SMIDDY_TEST_CONNECT_DELAY_MS", "1500");
    let mut pty = Pty::spawn(cmd, 24, 140);
    pty.wait_for("starting smiddy daemon", T);
    pty.type_text("queued prompt #words=2\r\x11\x03");
    assert!(pty.wait_exit(T).success());
    home.wait_for_kind("attempt.settled", 1, T);
    assert_eq!(fixture.requests()[0].last_user(), "queued prompt #words=2");
}

#[test]
fn a_prompt_that_cannot_be_sent_is_not_dropped_without_asking() {
    // The daemon refuses the new client (stopping) after the prompt was
    // queued: the first Ctrl+Q asks instead of exiting.
    let fixture = FixtureProvider::start().unwrap();
    let home = Home::with_fixture(&fixture);
    let mut pty = Pty::spawn(home.command(), 24, 140);
    pty.wait_for("connected", T);
    pty.type_text("forever #words=1 #hang\r");
    pty.wait_for("word1", T);
    assert!(pty.quit().success());
    let mut cmd = home.command();
    cmd.env("SMIDDY_TEST_CONNECT_DELAY_MS", "1500");
    let mut late = Pty::spawn(cmd, 24, 140);
    late.wait_for("starting smiddy daemon", T);
    late.type_text("queued #words=1\r");
    // It is queued (not in the composer) before the refusal arrives.
    late.wait_for("waiting to be sent", T);
    let mut stop = home.command();
    stop.arg("stop");
    home.output_within(stop, T);
    late.wait_for("smiddy cancel", T);
    late.type_text("\x11");
    // The warning says what would be lost.
    late.wait_for("Not sent and cannot be now. Ctrl+Q again quits.", T);
    std::thread::sleep(Duration::from_millis(200));
    assert!(
        late.child.try_wait().unwrap().is_none(),
        "left without asking"
    );
    late.type_text("\x11");
    assert!(late.wait_exit(T).success());
    late.wait_for("was not sent", T);
    assert!(home.stop_detached_daemon(T));
}

#[test]
fn a_pasted_prompt_echoed_in_the_shell_is_escaped() {
    let fixture = FixtureProvider::start().unwrap();
    let home = Home::with_fixture(&fixture);
    let mut pty = Pty::spawn(home.command(), 24, 140);
    pty.wait_for("connected", T);
    pty.type_text("forever #words=1 #hang\r");
    pty.wait_for("word1", T);
    assert!(pty.quit().success());
    let mut stop = home.command();
    stop.arg("stop");
    home.output_within(stop, T);
    // A client connecting after the stop, with an escape sequence pasted
    // into a prompt that cannot be sent. A raw ESC[2J would clear the
    // screen; it must appear escaped instead.
    let mut cmd = home.command();
    cmd.env("SMIDDY_TEST_CONNECT_DELAY_MS", "1500");
    let mut late = Pty::spawn(cmd, 24, 140);
    late.wait_for("starting smiddy daemon", T);
    late.type_text("\x1b[200~MARK\x1b[2Jtail\x1b[201~\r");
    late.wait_for("smiddy cancel", T);
    late.type_text("\x11");
    late.wait_for("Ctrl+Q again quits", T);
    late.type_text("\x11");
    assert!(late.wait_exit(T).success());
    let screen = late.wait_for_fn(T, |s| s.contains("MARK"));
    assert!(screen.contains("\\u{1b}[2Jtail"), "{screen}");
    assert!(home.stop_detached_daemon(T));
}

#[test]
fn control_commands_refuse_extra_arguments_and_cancel_nothing() {
    let fixture = FixtureProvider::start().unwrap();
    let home = Home::with_fixture(&fixture);
    let pty = Pty::spawn(home.command(), 24, 140);
    pty.wait_for("connected", T);
    let mut c = Client::connect(&home);
    let s = c.open();
    c.submit("hang", &s, "forever #words=1 #hang");
    for args in [["cancel", "--help"], ["cancel", "s-123"], ["stop", "now"]] {
        let mut cmd = home.command();
        cmd.args(args);
        let out = home.output_within(cmd, T);
        assert_eq!(out.status.code(), Some(2), "{args:?}");
        assert!(String::from_utf8_lossy(&out.stderr).contains("takes no arguments"));
    }
    std::thread::sleep(Duration::from_millis(200));
    let kinds = home.kinds();
    assert!(!kinds.iter().any(|k| k == "attempt.cancelled"), "{kinds:?}");
    assert!(home.answering_pid().is_some(), "still running");
    assert!(pty.quit().success());
}

#[test]
fn stop_drains_visibly_and_attached_clients_do_not_restart_the_daemon() {
    let fixture = FixtureProvider::start().unwrap();
    let home = Home::with_fixture(&fixture);
    let mut pty = Pty::spawn(home.command(), 24, 140);
    pty.wait_for("connected", T);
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
    assert!(text.contains("smiddy cancel"), "{text}");
    // The attached client shows the drain and how to cut it short.
    pty.wait_for("daemon stopping, 1 running · Ctrl+C to cancel", T);
    // A second stop forces nothing.
    let mut again = home.command();
    again.arg("stop");
    assert!(home.output_within(again, T).status.success());
    // The reply still finishes; then the daemon exits and stays stopped.
    home.wait_for_kind("attempt.settled", 1, T);
    pty.wait_for("daemon stopped", T);
    assert!(home.wait_no_daemon(T));
    std::thread::sleep(Duration::from_millis(500));
    assert!(
        home.no_daemon(),
        "the client must not start a new daemon after an explicit stop"
    );
    assert!(pty.quit().success());
}

#[test]
fn a_new_client_during_drain_is_refused_and_smiddy_cancel_ends_it() {
    let fixture = FixtureProvider::start().unwrap();
    let home = Home::with_fixture(&fixture);
    let mut pty = Pty::spawn(home.command(), 24, 140);
    pty.wait_for("connected", T);
    pty.type_text("forever #words=5 #hang\r");
    pty.wait_for("word1", T);
    assert!(pty.quit().success());
    let mut stop = home.command();
    stop.arg("stop");
    let out = home.output_within(stop, T);
    let text = String::from_utf8_lossy(&out.stdout);
    // The running turn is named, not just counted.
    assert!(text.contains("turn 1 attempt 1"), "{text}");
    // A new client is refused, told how to cancel, and starts nothing.
    let pty = Pty::spawn(home.command(), 24, 140);
    pty.wait_for("smiddy cancel", T);
    assert!(!home.no_daemon(), "still draining");
    let mut cancel = home.command();
    cancel.arg("cancel");
    let out = home.output_within(cancel, T);
    let text = String::from_utf8_lossy(&out.stdout);
    assert!(text.contains("cancelled: session"), "{text}");
    assert!(text.contains("turn 1 attempt 1"), "{text}");
    home.wait_for_kind("attempt.cancelled", 1, T);
    assert!(home.wait_no_daemon(T));
    std::thread::sleep(Duration::from_millis(500));
    assert!(home.no_daemon(), "no new daemon");
    assert!(pty.quit().success());
    // With nothing running, cancel says so.
    let mut cancel = home.command();
    cancel.arg("cancel");
    let out = home.output_within(cancel, T);
    assert!(out.status.success());
}

#[test]
fn stopping_an_idle_daemon_never_restarts_it() {
    let fixture = FixtureProvider::start().unwrap();
    let home = Home::with_fixture(&fixture);
    for _ in 0..5 {
        let pty = Pty::spawn(home.command(), 24, 140);
        pty.wait_for("connected", T);
        let mut stop = home.command();
        stop.arg("stop");
        assert!(home.output_within(stop, T).status.success());
        pty.wait_for("daemon stopped", T);
        assert!(home.wait_no_daemon(T));
        std::thread::sleep(Duration::from_millis(300));
        assert!(home.no_daemon());
        assert!(pty.quit().success());
    }
}

#[test]
fn a_daemon_that_goes_away_without_notice_is_not_restarted() {
    // No stop notice at all: the daemon is killed (our own Child). Attached
    // clients must not start a new daemon on their own.
    let fixture = FixtureProvider::start().unwrap();
    let home = Home::with_fixture(&fixture);
    let d = home.start_daemon();
    let a = Pty::spawn(home.command(), 24, 140);
    a.wait_for("connected", T);
    let b = Pty::spawn(home.command(), 24, 140);
    b.wait_for("connected", T);
    drop(d);
    a.wait_for("daemon stopped", T);
    b.wait_for("daemon stopped", T);
    std::thread::sleep(Duration::from_millis(1500));
    assert!(home.no_daemon(), "an attached client restarted the daemon");
    assert!(a.quit().success());
    assert!(b.quit().success());
}
