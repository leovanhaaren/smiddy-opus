//! Regressions for S3 review round 1: quit confirmation and status
//! priority, Workspace selection, rows and layout, focus after switching,
//! pending inspection, seen markers, cancel targets, per-session filter and
//! attention counts. In-process with `TestBackend`, plus one daemon test
//! that Ctrl+C's request cancels only the focused session.

mod common;

use common::*;
use crossterm::event::{KeyCode, KeyEvent, KeyModifiers};
use ratatui::backend::TestBackend;
use ratatui::Terminal;
use serde_json::{json, Value};
use smiddy::client::app::{Action, App, Link, NoticeKind};
use smiddy::client::workspace::Pane;
use smiddy::protocol::{SessionSummary, TurnSummary};
use smiddy::store::Event;
use std::time::Duration;

const T: Duration = Duration::from_secs(20);

fn key(c: KeyCode) -> KeyEvent {
    KeyEvent::new(c, KeyModifiers::NONE)
}

fn ctrl(c: char) -> KeyEvent {
    KeyEvent::new(KeyCode::Char(c), KeyModifiers::CONTROL)
}

fn type_str(app: &mut App, s: &str) {
    for c in s.chars() {
        app.key(key(KeyCode::Char(c)));
    }
}

fn screen(app: &App, w: u16, h: u16) -> String {
    let mut term = Terminal::new(TestBackend::new(w, h)).unwrap();
    term.draw(|f| app.draw(f)).unwrap();
    let buf = term.backend().buffer().clone();
    let mut out = String::new();
    for y in 0..h {
        for x in 0..w {
            out.push_str(buf[(x, y)].symbol());
        }
        out.push('\n');
    }
    out
}

fn last_line(s: &str) -> String {
    s.lines().last().unwrap_or("").to_string()
}

/// The conversation's status line (above the composer box).
fn status_line(app: &App, w: u16, h: u16) -> String {
    screen(app, w, h)
        .lines()
        .nth(h as usize - 3)
        .unwrap()
        .to_string()
}

fn ev(seq: i64, session: &str, kind: &str, turn: i64, attempt: i64, data: Value) -> Event {
    Event {
        seq,
        v: 1,
        kind: kind.into(),
        ts: 0,
        session: session.into(),
        turn: Some(turn),
        step: None,
        attempt: Some(attempt),
        offset_ms: None,
        data,
    }
}

fn summary(id: &str, order: i64, title: &str, status: &str) -> SessionSummary {
    SessionSummary {
        session: id.into(),
        order,
        title: title.into(),
        last_prompt: title.into(),
        turns: if status == "new" { 0 } else { 1 },
        status: status.into(),
        ..Default::default()
    }
}

fn connected() -> App {
    let mut app = App::new();
    app.link = Link::Connected {
        build: "test".into(),
        pid: 1,
    };
    app
}

/// A shown session with one settled turn, history loaded.
fn with_settled(app: &mut App, session: &str, seq: i64) {
    app.switch_to(session);
    app.apply(&ev(
        seq,
        session,
        "turn.admitted",
        1,
        1,
        json!({"text": "q"}),
    ));
    app.apply(&ev(seq + 1, session, "attempt.started", 1, 1, json!({})));
    app.apply(&ev(
        seq + 2,
        session,
        "stream.frame",
        1,
        1,
        json!({"chunks": [{"k": "text", "t": format!("{session} answer")}]}),
    ));
    app.apply(&ev(seq + 3, session, "attempt.settled", 1, 1, json!({})));
}

/// Answer Inspector fetches with nothing more: the trace is what live
/// events brought.
fn finish(app: &mut App, mut a: Action) {
    for _ in 0..100 {
        let Action::Fetch { turn, token, .. } = a else {
            return;
        };
        a = app.trace_page(turn, token, vec![]);
    }
    panic!("trace never finished");
}

// A1: the quit question is state, not a notice.
#[test]
fn a_notice_arriving_after_ctrl_q_never_replaces_the_quit_question() {
    let mut app = connected();
    with_settled(&mut app, "s-a", 1);
    type_str(&mut app, "draft in a");
    app.switch_to("s-b");
    app.workspace.update(
        10,
        vec![
            summary("s-a", 1, "a", "done"),
            summary("s-b", 2, "b", "new"),
        ],
    );
    app.key(ctrl('p'));
    assert!(app.workspace_open);
    // What the client does on Ctrl+Q with A's draft parked.
    assert_eq!(app.key(ctrl('q')), Action::Quit);
    app.confirm_quit("Unsent text is not kept. Ctrl+Q again quits.");
    // Before the next key: an admission elsewhere clears sticky notices
    // and a passing notice arrives.
    app.clear_sticky();
    app.notify("something else happened", NoticeKind::Transient);
    app.notify("a sticky thing", NoticeKind::Sticky);
    for (w, h) in [(80, 24), (120, 40)] {
        let s = screen(&app, w, h);
        assert!(
            last_line(&s).contains("Unsent text is not kept. Ctrl+Q again quits."),
            "{s}"
        );
    }
    assert_eq!(app.key(ctrl('q')), Action::ConfirmQuit);
    // In the conversation too.
    app.key(ctrl('p'));
    app.confirm_quit("Unsent text is not kept. Ctrl+Q again quits.");
    app.clear_sticky();
    app.notify("passing", NoticeKind::Transient);
    let line = status_line(&app, 80, 24);
    assert!(line.contains("Ctrl+Q again quits."), "{line}");
    // Any other key answers it: it is gone and the next Ctrl+Q asks again.
    app.key(key(KeyCode::Char('x')));
    assert!(!app.confirming_quit);
    assert!(!status_line(&app, 80, 24).contains("again quits"));
}

// A2: selection reconciled after paste and Ctrl+U in the filter.
#[test]
fn paste_and_ctrl_u_in_the_filter_keep_one_visible_selection() {
    let mut app = connected();
    app.switch_to("s-c");
    app.workspace.update(
        5,
        vec![
            summary("s-a", 1, "alpha", "done"),
            summary("s-b", 2, "beta", "done"),
            summary("s-c", 3, "gamma", "done"),
        ],
    );
    app.workspace.loaded = true;
    app.key(ctrl('p'));
    assert_eq!(app.workspace.selected.as_deref(), Some("s-c"));
    app.key(key(KeyCode::Char('/')));
    app.paste("beta");
    // The selection is the one visible row; Enter acts on it.
    assert_eq!(app.workspace.selected.as_deref(), Some("s-b"));
    app.key(ctrl('u'));
    assert_eq!(app.workspace.selected.as_deref(), Some("s-b"));
    app.paste("zzz");
    assert_eq!(
        app.workspace.selected, None,
        "nothing visible, nothing selected"
    );
    let s = screen(&app, 120, 40);
    assert!(s.contains("No session selected."), "{s}");
    app.key(key(KeyCode::Enter));
    assert_eq!(app.key(key(KeyCode::Enter)), Action::None);
}

// A3: the selected row keeps its place when a row appears above it.
#[test]
fn the_selected_row_keeps_its_place_when_rows_come_above_it() {
    let mut app = connected();
    app.switch_to("s-30");
    // Long enough that the selection is far from the list's end.
    let list: Vec<SessionSummary> = (10..200)
        .map(|i| summary(&format!("s-{i}"), i, &format!("task {i}"), "done"))
        .collect();
    app.workspace.update(5, list);
    app.workspace.loaded = true;
    app.key(ctrl('p'));
    // Put the selection mid-screen: down a page, then back up a few rows.
    screen(&app, 80, 24);
    app.key(key(KeyCode::PageDown));
    for _ in 0..5 {
        app.key(key(KeyCode::Up));
    }
    let sel = app.workspace.selected.clone().unwrap();
    let title = format!("task {} ", &sel[2..]);
    let row_of = |s: &str| s.lines().position(|l| l.contains(&title)).unwrap();
    let before = row_of(&screen(&app, 80, 24));
    assert!(before > 4, "mid-screen: {before}");
    // Sessions created earlier arrive late (a later page).
    app.workspace.update(
        6,
        (1..4)
            .map(|i| summary(&format!("s-0{i}"), i, &format!("early {i}"), "done"))
            .collect(),
    );
    let after = row_of(&screen(&app, 80, 24));
    assert_eq!(before, after, "the selected row did not move on screen");
    assert_eq!(app.workspace.selected.as_deref(), Some(sel.as_str()));
}

// A5: keys before the first draw act on the real layout.
#[test]
fn keys_before_the_first_draw_use_the_terminal_size() {
    for (w, h, pane_after_enter) in [(80, 24, Pane::Detail), (120, 40, Pane::Detail)] {
        let mut app = connected();
        app.resize(w, h);
        app.switch_to("s-a");
        app.workspace.update(
            5,
            (1..40)
                .map(|i| summary(&format!("s-{i:02}"), i, &format!("t{i}"), "done"))
                .collect(),
        );
        app.workspace.loaded = true;
        app.key(ctrl('p'));
        // PageDown before any draw moves by the real page height.
        app.key(key(KeyCode::PageDown));
        let moved = app.workspace.selected.clone().unwrap();
        let expect = format!("s-{:02}", 1 + (h as i64 - 3 - 1));
        assert_eq!(moved, expect, "{w}x{h}");
        app.key(key(KeyCode::Enter));
        assert_eq!(app.workspace.pane, pane_after_enter);
        let s = screen(&app, w, h);
        if w < 100 {
            // Single pane: the detail replaces the list.
            assert!(s.contains("selected session") && !s.contains("t1 "), "{s}");
        } else {
            assert!(s.contains("selected session") && s.contains('│'), "{s}");
        }
    }
}

// A4: running shows beside unread; drafts name and match rows.
#[test]
fn rows_show_unread_with_running_and_drafts_by_their_text() {
    let mut app = connected();
    with_settled(&mut app, "s-n", 1);
    type_str(&mut app, "refactor the parser");
    app.switch_to("s-x");
    let mut busy = summary("s-u", 2, "busy one", "running");
    busy.answer_seq = 20;
    busy.seen_through = 5;
    busy.turns = 2;
    let empty = summary("s-n", 1, "", "new");
    app.workspace
        .update(30, vec![empty, busy, summary("s-x", 3, "x", "done")]);
    app.workspace.loaded = true;
    app.key(ctrl('p'));
    let s = screen(&app, 120, 40);
    let row = s.lines().find(|l| l.contains("busy one")).unwrap();
    assert!(row.contains("unread") && row.contains("running"), "{row}");
    let row = s.lines().find(|l| l.contains("refactor")).unwrap();
    assert!(row.contains("(draft) refactor the parser"), "{row}");
    // Filter by state word and by draft text.
    app.key(key(KeyCode::Char('/')));
    type_str(&mut app, "running");
    let s = screen(&app, 120, 40);
    assert!(s.contains("busy one") && !s.contains("refactor"), "{s}");
    app.key(ctrl('u'));
    type_str(&mut app, "parser");
    let s = screen(&app, 120, 40);
    assert!(s.contains("refactor") && !s.contains("busy one"), "{s}");
}

// A6: footer priority and truthful hints.
#[test]
fn a_draining_daemon_is_never_displaced_and_hints_say_what_keys_do() {
    let mut app = connected();
    with_settled(&mut app, "s-a", 1);
    let mut other = summary("s-b", 2, "b", "done");
    other.answer_seq = 9;
    let mut c = summary("s-c", 3, "c", "failed");
    c.needs_you = Some("x".into());
    app.workspace
        .update(10, vec![summary("s-a", 1, "a", "done"), other, c]);
    app.link = Link::Stopping { running: 2 };
    app.notify("a passing notice about something", NoticeKind::Transient);
    let line = status_line(&app, 80, 24);
    assert!(line.contains("daemon stopping, 2 running"), "{line}");
    // The Workspace names the way to cancel and never offers plain Ctrl+C.
    app.key(ctrl('p'));
    let foot = last_line(&screen(&app, 80, 24));
    assert!(
        foot.contains("open a session (Enter) and Ctrl+C to cancel"),
        "{foot}"
    );
    let foot120 = last_line(&screen(&app, 120, 40));
    assert!(!foot120.contains("· Ctrl+C to cancel"), "{foot120}");
    app.key(ctrl('p'));

    // A running reply with a draft: Ctrl+C shelves, even with a notice up.
    let mut app = connected();
    app.switch_to("s-a");
    app.apply(&ev(1, "s-a", "turn.admitted", 1, 1, json!({"text": "q"})));
    app.apply(&ev(2, "s-a", "attempt.started", 1, 1, json!({})));
    type_str(&mut app, "next");
    app.notify("note", NoticeKind::Transient);
    let line = status_line(&app, 120, 24);
    assert!(line.contains("Ctrl+C shelve draft"), "{line}");
    assert!(!line.contains("Ctrl+C cancel"), "{line}");

    // Status text from the daemon is escaped: shown as visible text.
    app.link = Link::Failed("bad \u{1b}[31mred\u{7} text".into());
    // The status line itself (the transcript escapes its own copy).
    let line = status_line(&app, 160, 24);
    assert!(line.contains("bad \\u{1b}[31mred\\u{7} text"), "{line}");
}

// A7 + T4: Workspace Enter gives the conversation the keyboard; Ctrl+O
// brings the Inspector back as it was.
#[test]
fn workspace_enter_opens_the_conversation_and_ctrl_o_restores_the_inspector() {
    let mut app = connected();
    with_settled(&mut app, "s-a", 1);
    let a = app.key(ctrl('o'));
    finish(&mut app, a);
    assert!(app.inspector.is_some(), "the Inspector landed");
    app.key(key(KeyCode::Down));
    let cursor = app.inspector.as_ref().unwrap().cursor.clone();
    app.workspace.update(
        10,
        vec![
            summary("s-a", 1, "a", "done"),
            summary("s-b", 2, "b", "new"),
        ],
    );
    app.workspace.loaded = true;

    // Same session: Enter, Enter.
    app.key(ctrl('p'));
    app.key(key(KeyCode::Enter));
    app.key(key(KeyCode::Enter));
    assert!(!app.workspace_open);
    assert!(app.inspector.is_none(), "the conversation has the keys");
    type_str(&mut app, "hi");
    assert_eq!(app.composer.text, "hi");
    let a = app.key(ctrl('o'));
    finish(&mut app, a);
    assert_eq!(app.inspector.as_ref().unwrap().cursor, cursor, "as left");

    // Away to B and back with Enter.
    assert_eq!(app.inspector.as_ref().unwrap().session, "s-a");
    app.switch_to("s-b");
    app.switch_to("s-a");
    assert!(app.inspector.is_none());
    type_str(&mut app, "!");
    assert_eq!(app.composer.text, "hi!");
    let a = app.key(ctrl('o'));
    finish(&mut app, a);
    assert_eq!(app.inspector.as_ref().unwrap().cursor, cursor);
    // Esc closes the Inspector, back to the conversation's draft.
    for _ in 0..4 {
        app.key(key(KeyCode::Esc));
        if app.inspector.is_none() {
            break;
        }
    }
    assert!(app.inspector.is_none());
    assert!(!app.workspace_open);
    assert_eq!(app.composer.text, "hi!");

    // Ctrl+O from the Workspace restores it directly.
    let a = app.key(ctrl('o'));
    finish(&mut app, a);
    app.key(key(KeyCode::Down));
    let cursor = app.inspector.as_ref().unwrap().cursor.clone();
    app.switch_to("s-b");
    app.switch_to_inspect("s-a");
    assert_eq!(app.inspector.as_ref().unwrap().cursor, cursor);
}

// A8 + A12: a pending inspection never steals the keyboard and waits for
// the turns the Workspace advertised.
#[test]
fn a_pending_inspection_yields_to_typing_and_waits_for_advertised_turns() {
    // Unloaded session, a key before its history arrives.
    let mut app = connected();
    app.workspace
        .update(5, vec![summary("s-a", 1, "a", "done")]);
    app.switch_to_inspect("s-a");
    assert_eq!(app.inspect_after_switch(), Action::None);
    type_str(&mut app, "typing");
    app.apply_snapshot(
        4,
        vec![TurnSummary {
            turn: 1,
            prompt: "q".into(),
            attempt: 1,
            status: "done".into(),
            reply: "r".into(),
            ..Default::default()
        }],
    );
    assert_eq!(app.history_loaded(), Action::None);
    assert!(app.inspector.is_none(), "typing cancelled it");
    assert_eq!(app.composer.text, "typing");

    // Without typing it opens on load.
    let mut app = connected();
    app.workspace
        .update(5, vec![summary("s-a", 1, "a", "done")]);
    app.switch_to_inspect("s-a");
    app.inspect_after_switch();
    app.apply_snapshot(
        4,
        vec![TurnSummary {
            turn: 1,
            prompt: "q".into(),
            attempt: 1,
            status: "done".into(),
            reply: "r".into(),
            ..Default::default()
        }],
    );
    let a = app.history_loaded();
    finish(&mut app, a);
    assert!(app.inspector.is_some());

    // A revisited session whose cache is behind: no "nothing to inspect";
    // it opens once a live event brings the advertised turn.
    let mut app = connected();
    with_settled(&mut app, "s-a", 1);
    app.switch_to("s-b");
    let mut a2 = summary("s-a", 1, "a", "running");
    a2.turns = 2;
    app.workspace
        .update(20, vec![a2, summary("s-b", 2, "b", "new")]);
    app.switch_to_inspect("s-a");
    assert_eq!(app.inspect_after_switch(), Action::None);
    assert!(app.inspector.is_none());
    assert!(
        !app.notice
            .as_ref()
            .is_some_and(|(n, _)| n.contains("Nothing")),
        "{:?}",
        app.notice
    );
    let a = app.apply_event(&ev(21, "s-a", "turn.admitted", 2, 1, json!({"text": "q2"})));
    finish(&mut app, a);
    assert!(app.inspector.is_some(), "opened when turn 2 arrived");
}

// A9: seen only for an answer drawn on screen.
#[test]
fn an_answer_is_seen_only_once_drawn_on_screen() {
    let mut app = connected();
    app.switch_to("s-a");
    let mut s = summary("s-a", 1, "a", "done");
    s.answer_seq = 4;
    s.answer_turn = 1;
    app.workspace.update(10, vec![s]);
    app.apply_snapshot(
        10,
        vec![TurnSummary {
            turn: 1,
            prompt: "q".into(),
            attempt: 1,
            status: "done".into(),
            reply: "the answer".into(),
            ..Default::default()
        }],
    );
    // Covered by the snapshot but never drawn: not seen.
    assert_eq!(app.seen_due(), None);
    screen(&app, 100, 20);
    assert_eq!(app.seen_due(), Some(("s-a".into(), 4)));

    // A long later turn pushes the answered turn off screen: an answer of
    // turn 1 is not seen from a view showing only turn 2.
    let mut app = connected();
    app.switch_to("s-a");
    let mut s = summary("s-a", 1, "a", "running");
    s.answer_seq = 4;
    s.answer_turn = 1;
    s.turns = 2;
    app.workspace.update(10, vec![s]);
    let tall: String = (0..80).map(|i| format!("l{i}\n")).collect();
    app.apply_snapshot(
        10,
        vec![
            TurnSummary {
                turn: 1,
                prompt: "q".into(),
                attempt: 1,
                status: "done".into(),
                reply: "the answer".into(),
                ..Default::default()
            },
            TurnSummary {
                turn: 2,
                prompt: "q2".into(),
                attempt: 1,
                status: "running".into(),
                reply: tall,
                ..Default::default()
            },
        ],
    );
    screen(&app, 100, 20);
    assert_eq!(app.seen_due(), None);
}

// A10: Ctrl+C names the shown turn and attempt.
#[test]
fn ctrl_c_targets_the_reply_on_screen() {
    let mut app = connected();
    app.switch_to("s-a");
    app.apply(&ev(1, "s-a", "turn.admitted", 1, 1, json!({"text": "q"})));
    app.apply(&ev(2, "s-a", "attempt.started", 1, 1, json!({})));
    app.apply(&ev(3, "s-a", "attempt.failed", 1, 1, json!({"error": "x"})));
    app.apply(&ev(4, "s-a", "attempt.retry_admitted", 1, 2, json!({})));
    app.apply(&ev(5, "s-a", "attempt.started", 1, 2, json!({})));
    screen(&app, 100, 20);
    assert_eq!(app.key(ctrl('c')), Action::Cancel);
    assert_eq!(app.cancel_target(), Some(("s-a".into(), Some(1), Some(2))));
    // Another session shown: its own reply.
    app.switch_to("s-b");
    app.apply(&ev(6, "s-b", "turn.admitted", 3, 1, json!({"text": "q"})));
    app.apply(&ev(7, "s-b", "attempt.started", 3, 1, json!({})));
    screen(&app, 100, 20);
    assert_eq!(app.cancel_target(), Some(("s-b".into(), Some(3), Some(1))));
}

// T1: the Workspace filter belongs to the session it was set from.
#[test]
fn each_session_keeps_its_own_workspace_filter() {
    let mut app = connected();
    app.switch_to("s-a");
    app.workspace.update(
        5,
        vec![
            summary("s-a", 1, "alpha", "done"),
            summary("s-b", 2, "beta", "done"),
        ],
    );
    app.workspace.loaded = true;
    app.key(ctrl('p'));
    app.key(key(KeyCode::Char('/')));
    type_str(&mut app, "be");
    app.key(key(KeyCode::Enter));
    assert_eq!(app.workspace.filter, "be");
    app.key(ctrl('p'));
    app.switch_to("s-b");
    app.key(ctrl('p'));
    assert_eq!(app.workspace.filter, "", "B has its own filter");
    app.key(key(KeyCode::Char('/')));
    type_str(&mut app, "al");
    app.key(key(KeyCode::Enter));
    app.key(ctrl('p'));
    app.switch_to("s-a");
    app.key(ctrl('p'));
    assert_eq!(app.workspace.filter, "be");
    app.key(ctrl('p'));
    app.switch_to("s-b");
    assert_eq!(app.workspace.filter, "al");
}

// T5 + T6: counts, and unread and needs-you at once.
#[test]
fn attention_counts_sessions_and_a_session_can_be_unread_and_need_you() {
    let mut app = connected();
    app.switch_to("s-0");
    let mut list = vec![summary("s-0", 0, "shown", "done")];
    for i in 1..=3 {
        let mut s = summary(&format!("s-u{i}"), i, &format!("unread {i}"), "done");
        s.answer_seq = 10 + i;
        list.push(s);
    }
    for i in 4..=5 {
        let mut s = summary(&format!("s-f{i}"), i, &format!("failed {i}"), "failed");
        s.needs_you = Some("the reply failed".into());
        list.push(s);
    }
    // Both at once: an earlier answer unread, then a failure.
    let mut both = summary("s-both", 6, "both", "failed");
    both.answer_seq = 30;
    both.needs_you = Some("the reply was interrupted".into());
    list.push(both);
    app.workspace.update(40, list);
    assert_eq!(app.attention(), (4, 3));
    let line = status_line(&app, 120, 24);
    assert!(line.contains("3 need you · 4 unread"), "{line}");
    app.key(ctrl('p'));
    let s = screen(&app, 120, 40);
    let header = s.lines().next().unwrap();
    assert!(header.contains("4 unread · 3 need you"), "{header}");
    let row = s.lines().find(|l| l.contains("both")).unwrap();
    assert!(
        row.starts_with('!') && row.contains("needs you") && row.contains("unread"),
        "{row}"
    );
}

// T2: Ctrl+C's request cancels only the focused session's reply.
#[test]
fn cancel_from_one_session_leaves_another_running() {
    let fixture = FixtureProvider::start().unwrap();
    let home = Home::with_fixture(&fixture);
    let _d = home.start_daemon();
    let mut c = Client::connect(&home);
    let mut c2 = Client::connect(&home);
    let start = |c: &mut Client, cmd: &str| -> String {
        let r = c.call(json!({"type": "open", "new": true}));
        let s = r["session"].as_str().unwrap().to_string();
        let r = c.submit(cmd, &s, "hold #hang");
        assert_eq!(r["type"], "admitted", "{r}");
        c.watch_until(&s, 0, T, |e| e["kind"] == "stream.frame");
        s
    };
    let a = start(&mut c, "t2a");
    let b = start(&mut c, "t2b");
    // What the client sends for the focused session A (see cancel_target).
    let mut app = connected();
    app.switch_to(&a);
    app.apply(&ev(1, &a, "turn.admitted", 1, 1, json!({"text": "hold"})));
    app.apply(&ev(2, &a, "attempt.started", 1, 1, json!({})));
    screen(&app, 100, 20);
    assert_eq!(app.key(ctrl('c')), Action::Cancel);
    let (s, turn, attempt) = app.cancel_target().unwrap();
    let r = c2.call(json!({"type": "cancel", "session": s, "turn": turn, "attempt": attempt}));
    assert_eq!(r["type"], "cancelled", "{r}");
    c.watch_until(&a, 0, T, |e| e["kind"] == "attempt.cancelled");
    let r = c2.call(json!({"type": "sessions"}));
    let list: Vec<SessionSummary> = serde_json::from_value(r["sessions"].clone()).unwrap();
    let st = |id: &str| {
        list.iter()
            .find(|x| x.session == id)
            .unwrap()
            .status
            .clone()
    };
    assert_eq!(st(&a), "cancelled");
    assert_eq!(st(&b), "running", "the other session still runs");
    let r = c2.call(json!({"type": "cancel", "session": b}));
    assert_eq!(r["type"], "cancelled", "{r}");
}

// A13: watch routes are bounded per watch and retired when a watch ends or
// its reader is gone, not only when the connection closes.
#[test]
fn watch_routes_are_retired_when_a_watch_ends_or_its_reader_goes() {
    use smiddy::client::conn::Conn;
    let fixture = FixtureProvider::start().unwrap();
    let home = Home::with_fixture(&fixture);
    let _d = home.start_daemon();
    let mut c = Client::connect(&home);
    let r = c.call(json!({"type": "open", "new": true}));
    let s = r["session"].as_str().unwrap().to_string();
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    rt.block_on(async {
        let paths = smiddy::paths::Paths::at(home.path.clone());
        let conn = tokio::time::timeout(T, Conn::connect(&paths))
            .await
            .unwrap()
            .unwrap();
        // Ended by the client.
        let (id, _rx) = conn.watch(s.clone(), 0).await.unwrap();
        assert_eq!(conn.watch_routes(), 1);
        tokio::time::timeout(T, conn.unwatch(id)).await.unwrap();
        assert_eq!(conn.watch_routes(), 0);
        // Its reader gone: retired at the next message for it.
        let (_, rx) = conn.watch_sessions(0).await.unwrap();
        assert_eq!(conn.watch_routes(), 1);
        drop(rx);
        let mut c2 = Client::connect(&home);
        c2.call(json!({"type": "open", "new": true}));
        let deadline = tokio::time::Instant::now() + T;
        while conn.watch_routes() > 0 {
            assert!(
                tokio::time::Instant::now() < deadline,
                "route never retired"
            );
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    });
}

// QA 4: at 80 columns other sessions' attention is read whole beside the
// key hints, also in a failed conversation (retry and inspect hints).
#[test]
fn attention_is_whole_at_80_columns_in_a_failed_conversation() {
    let mut app = connected();
    app.switch_to("s-a");
    app.apply(&ev(1, "s-a", "turn.admitted", 1, 1, json!({"text": "q"})));
    app.apply(&ev(2, "s-a", "attempt.failed", 1, 1, json!({"error": "x"})));
    let mut b = summary("s-b", 2, "b", "done");
    b.answer_seq = 9;
    let mut c = summary("s-c", 3, "c", "failed");
    c.needs_you = Some("x".into());
    app.workspace
        .update(10, vec![summary("s-a", 1, "a", "failed"), b, c]);
    let line = status_line(&app, 80, 24);
    assert!(line.contains("1 needs you · 1 unread · Ctrl+P"), "{line}");
    assert!(line.contains("Ctrl+Q"), "{line}");
}
