//! S3.1: Ctrl+P toggles the Workspace; the session list keeps creation
//! order and its rows never move when a session's status changes (the
//! selection follows its session id); `/` filters and Esc clears; arrows
//! move; Enter focuses the detail pane and Enter again opens the
//! conversation; narrow terminals show one pane at a time. Rendered with
//! ratatui's `TestBackend` at 80x24 and 120x40.

use crossterm::event::{KeyCode, KeyEvent, KeyModifiers};
use ratatui::backend::TestBackend;
use ratatui::Terminal;
use serde_json::{json, Value};

use smiddy::client::app::{Action, App, Link};
use smiddy::client::workspace::Pane;
use smiddy::protocol::SessionSummary;
use smiddy::store::Event;

const SIZES: [(u16, u16); 2] = [(80, 24), (120, 40)];

fn key(c: KeyCode) -> KeyEvent {
    KeyEvent::new(c, KeyModifiers::NONE)
}

fn ctrl(c: char) -> KeyEvent {
    KeyEvent::new(KeyCode::Char(c), KeyModifiers::CONTROL)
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

fn summary(id: &str, order: i64, title: &str, status: &str) -> SessionSummary {
    SessionSummary {
        session: id.into(),
        order,
        created_ms: 1_700_000_000_000 + order,
        title: title.into(),
        turns: if status == "new" { 0 } else { 1 },
        status: status.into(),
        last_prompt: title.into(),
        ..Default::default()
    }
}

fn ev(seq: i64, session: &str, kind: &str, turn: i64, data: Value) -> Event {
    Event {
        seq,
        v: 1,
        kind: kind.into(),
        ts: 0,
        session: session.into(),
        turn: Some(turn),
        step: None,
        attempt: Some(1),
        offset_ms: None,
        data,
    }
}

/// Four sessions: alpha (done, open in the conversation and running a
/// new turn), beta (running), gamma (failed: needs you), delta (unread).
fn app_with_sessions() -> App {
    let mut app = App::new();
    app.link = Link::Connected {
        build: "test".into(),
        pid: 1,
    };
    app.switch_to("s-alpha");
    app.apply(&ev(
        1,
        "s-alpha",
        "turn.admitted",
        1,
        json!({"text": "alpha"}),
    ));
    app.apply(&ev(2, "s-alpha", "attempt.started", 1, json!({})));
    let mut gamma = summary("s-gamma", 3, "gamma task", "failed");
    gamma.needs_you = Some("the reply failed: boom".into());
    let mut delta = summary("s-delta", 4, "delta task", "done");
    delta.answer_seq = 40;
    delta.seen_through = 10;
    app.workspace.update(
        50,
        vec![
            // Fed out of order: the list orders by creation order.
            delta,
            summary("s-beta", 2, "beta task", "running"),
            summary("s-alpha", 1, "alpha task", "running"),
            gamma,
        ],
    );
    app.workspace.loaded = true;
    app
}

/// The list rows that name a session, top to bottom, trimmed: the part
/// left of the pane border, without the detail pane's labelled lines.
fn rows(s: &str) -> Vec<String> {
    s.lines()
        .map(|l| l.split('│').next().unwrap().trim_end().to_string())
        .filter(|l| l.contains(" task") && !l.contains(':'))
        .collect()
}

fn row_of(s: &str, title: &str) -> String {
    rows(s)
        .into_iter()
        .find(|r| r.contains(title))
        .unwrap_or_else(|| panic!("no row {title}:\n{s}"))
}

#[test]
fn ctrl_p_toggles_the_workspace_with_sessions_in_creation_order_and_status() {
    for (w, h) in SIZES {
        let mut app = app_with_sessions();
        let before = screen(&app, w, h);
        assert!(!before.contains("Workspace"), "{before}");
        assert_eq!(app.key(ctrl('p')), Action::None);
        assert!(app.workspace_open);
        let s = screen(&app, w, h);
        assert!(s.contains("Workspace · 4 sessions"), "{s}");
        let r = rows(&s);
        let titles: Vec<&str> = ["alpha", "beta", "gamma", "delta"]
            .into_iter()
            .filter(|t| r.iter().any(|row| row.contains(&format!("{t} task"))))
            .collect();
        assert_eq!(titles.len(), 4, "{s}");
        let pos = |t: &str| r.iter().position(|row| row.contains(t)).unwrap();
        assert!(
            pos("alpha") < pos("beta") && pos("beta") < pos("gamma") && pos("gamma") < pos("delta"),
            "creation order: {r:?}"
        );
        // Markers and words: running, needs you, unread; the shown session
        // carries `·`.
        let alpha = row_of(&s, "alpha task");
        assert!(alpha.starts_with(">·"), "{alpha:?}");
        assert!(alpha.contains("running"), "{alpha:?}");
        let beta = row_of(&s, "beta task");
        assert!(beta.starts_with("> "), "{beta:?}");
        assert!(beta.contains("running"), "{beta:?}");
        let gamma = row_of(&s, "gamma task");
        assert!(gamma.starts_with('!'), "{gamma:?}");
        assert!(gamma.contains("needs you"), "{gamma:?}");
        let delta = row_of(&s, "delta task");
        assert!(delta.starts_with('*'), "{delta:?}");
        assert!(delta.contains("unread"), "{delta:?}");
        assert!(s.contains("1 unread") && s.contains("1 needs you"), "{s}");

        // Ctrl+P again returns to the conversation.
        assert_eq!(app.key(ctrl('p')), Action::None);
        assert!(!app.workspace_open);
        assert!(!screen(&app, w, h).contains("Workspace ·"));
    }
}

#[test]
fn rows_stay_put_and_the_selection_follows_its_session_when_status_changes() {
    for (w, h) in SIZES {
        let mut app = app_with_sessions();
        app.key(ctrl('p'));
        screen(&app, w, h);
        // Select beta (alpha is selected on opening, being the shown one).
        assert_eq!(app.workspace.selected.as_deref(), Some("s-alpha"));
        app.key(key(KeyCode::Down));
        assert_eq!(app.workspace.selected.as_deref(), Some("s-beta"));
        let before = rows(&screen(&app, w, h));
        let at = |r: &[String], t: &str| r.iter().position(|row| row.contains(t)).unwrap();

        // beta finishes with an unread answer; alpha fails. A newer read.
        let mut beta = summary("s-beta", 2, "beta task", "done");
        beta.answer_seq = 60;
        let mut alpha = summary("s-alpha", 1, "alpha task", "failed");
        alpha.needs_you = Some("the reply failed: x".into());
        app.workspace.update(61, vec![beta, alpha]);
        let s = screen(&app, w, h);
        let after = rows(&s);
        for t in ["alpha", "beta", "gamma", "delta"] {
            assert_eq!(at(&before, t), at(&after, t), "{t} moved:\n{s}");
        }
        assert!(row_of(&s, "beta task").contains("unread"), "{s}");
        assert!(row_of(&s, "alpha task").contains("needs you"), "{s}");
        assert_eq!(app.workspace.selected.as_deref(), Some("s-beta"));

        // An older read never replaces a newer one.
        app.workspace
            .update(55, vec![summary("s-beta", 2, "beta task", "running")]);
        assert_eq!(app.workspace.get("s-beta").unwrap().status, "done");

        // Down from beta still lands on gamma: movement is by session.
        app.key(key(KeyCode::Down));
        assert_eq!(app.workspace.selected.as_deref(), Some("s-gamma"));
    }
}

#[test]
fn slash_filter_narrows_and_esc_clears_it() {
    for (w, h) in SIZES {
        let mut app = app_with_sessions();
        app.key(ctrl('p'));
        screen(&app, w, h);
        app.key(key(KeyCode::Char('/')));
        assert!(app.workspace.editing);
        for c in "GAM".chars() {
            app.key(key(KeyCode::Char(c)));
        }
        assert_eq!(app.workspace.filter, "GAM");
        let s = screen(&app, w, h);
        assert_eq!(rows(&s).len(), 1, "{s}");
        assert!(row_of(&s, "gamma task").contains("needs you"));
        // The hidden selection gives way to the first visible session.
        assert_eq!(app.workspace.selected.as_deref(), Some("s-gamma"));
        // Attention words match too.
        app.key(ctrl('u'));
        for c in "unread".chars() {
            app.key(key(KeyCode::Char(c)));
        }
        let s = screen(&app, w, h);
        assert_eq!(rows(&s).len(), 1, "{s}");
        assert!(s.contains("delta task"), "{s}");
        // Typing in the filter never reached the composer.
        assert_eq!(app.composer.text, "");

        // Esc while editing clears the filter; all rows are back.
        assert_eq!(app.key(key(KeyCode::Esc)), Action::None);
        assert!(!app.workspace.editing);
        assert_eq!(app.workspace.filter, "");
        assert_eq!(rows(&screen(&app, w, h)).len(), 4);
        assert!(app.workspace_open);

        // Enter keeps a filter; the first Esc on the list clears it and
        // the next one leaves the Workspace.
        app.key(key(KeyCode::Char('/')));
        for c in "beta".chars() {
            app.key(key(KeyCode::Char(c)));
        }
        app.key(key(KeyCode::Enter));
        assert!(!app.workspace.editing);
        assert_eq!(app.workspace.filter, "beta");
        let s = screen(&app, w, h);
        assert!(s.contains("filter: beta"), "{s}");
        assert_eq!(rows(&s).len(), 1, "{s}");
        // The filter persists across toggles.
        app.key(ctrl('p'));
        app.key(ctrl('p'));
        assert_eq!(app.workspace.filter, "beta");
        assert_eq!(rows(&screen(&app, w, h)).len(), 1);
        assert_eq!(app.key(key(KeyCode::Esc)), Action::None);
        assert_eq!(app.workspace.filter, "");
        assert!(app.workspace_open);
        assert_eq!(app.key(key(KeyCode::Esc)), Action::None);
        assert!(!app.workspace_open);
    }
}

#[test]
fn arrows_move_and_enter_focuses_detail_then_opens() {
    for (w, h) in SIZES {
        let mut app = app_with_sessions();
        app.key(ctrl('p'));
        screen(&app, w, h);
        app.key(key(KeyCode::Down));
        app.key(key(KeyCode::Down));
        assert_eq!(app.workspace.selected.as_deref(), Some("s-gamma"));
        app.key(key(KeyCode::Up));
        assert_eq!(app.workspace.selected.as_deref(), Some("s-beta"));
        app.key(key(KeyCode::End));
        assert_eq!(app.workspace.selected.as_deref(), Some("s-delta"));
        // Down at the end stays.
        app.key(key(KeyCode::Down));
        assert_eq!(app.workspace.selected.as_deref(), Some("s-delta"));
        app.key(key(KeyCode::Home));
        assert_eq!(app.workspace.selected.as_deref(), Some("s-alpha"));
        app.key(key(KeyCode::Down));

        assert_eq!(app.key(key(KeyCode::Enter)), Action::None);
        assert_eq!(app.workspace.pane, Pane::Detail);
        let s = screen(&app, w, h);
        assert!(s.contains("▸ selected session"), "{s}");
        assert!(s.contains("Enter opens the conversation."), "{s}");
        assert_eq!(
            app.key(key(KeyCode::Enter)),
            Action::Open {
                session: "s-beta".into(),
                inspect: false,
            }
        );
        // Esc on the detail returns to the list without closing.
        assert_eq!(app.key(key(KeyCode::Esc)), Action::None);
        assert_eq!(app.workspace.pane, Pane::List);
        assert!(app.workspace_open);

        // Opening the session already shown only closes the Workspace.
        app.key(key(KeyCode::Home));
        app.key(key(KeyCode::Enter));
        assert_eq!(app.key(key(KeyCode::Enter)), Action::None);
        assert!(!app.workspace_open);

        // Ctrl+O opens with the Inspector; Ctrl+N asks for a new session.
        app.key(ctrl('p'));
        app.key(key(KeyCode::Down));
        assert_eq!(
            app.key(ctrl('o')),
            Action::Open {
                session: "s-beta".into(),
                inspect: true,
            }
        );
        assert_eq!(app.key(ctrl('n')), Action::NewSession);
    }
}

#[test]
fn narrow_terminals_show_one_pane_and_wide_ones_both() {
    let mut app = app_with_sessions();
    app.key(ctrl('p'));
    app.key(key(KeyCode::Down));

    // 80x24: the list alone, then the detail alone.
    let s = screen(&app, 80, 24);
    assert_eq!(rows(&s).len(), 4, "{s}");
    assert!(!s.contains("selected session"), "{s}");
    app.key(key(KeyCode::Enter));
    let s = screen(&app, 80, 24);
    assert!(s.contains("▸ selected session"), "{s}");
    assert!(s.contains("title: beta task"), "{s}");
    for other in ["alpha task", "gamma task", "delta task"] {
        assert!(!s.contains(other), "{other} shown beside the detail:\n{s}");
    }
    // Up/Down on a narrow detail do not move the hidden list.
    app.key(key(KeyCode::Down));
    assert_eq!(app.workspace.selected.as_deref(), Some("s-beta"));
    app.key(key(KeyCode::Esc));
    let s = screen(&app, 80, 24);
    assert_eq!(rows(&s).len(), 4, "{s}");
    assert!(!s.contains("selected session"), "{s}");

    // 120x40: both side by side, list focus and detail focus alike.
    let s = screen(&app, 120, 40);
    assert_eq!(rows(&s).len(), 4, "{s}");
    let detail_line = s.lines().find(|l| l.contains("title: beta task")).unwrap();
    assert!(
        detail_line.contains('│'),
        "panes side by side: {detail_line:?}"
    );
    app.key(key(KeyCode::Enter));
    let s = screen(&app, 120, 40);
    assert_eq!(rows(&s).len(), 4, "{s}");
    assert!(s.contains("▸ selected session"), "{s}");
}

#[test]
fn control_characters_in_titles_are_escaped_on_screen() {
    for (w, h) in SIZES {
        let mut app = App::new();
        let mut s = summary("s-evil", 1, "evil \u{1b}[2J\u{7} task", "done");
        s.last_prompt = "evil \u{1b}]0;pwned\u{7} task".into();
        s.last_reply = "tail \u{1b}[31mred".into();
        app.workspace.update(5, vec![s]);
        app.key(ctrl('p'));
        let shown = screen(&app, w, h);
        assert!(
            !shown.contains('\u{1b}') && !shown.contains('\u{7}'),
            "{shown}"
        );
        assert!(shown.contains("\\u{1b}[2J"), "{shown}");
        // The detail pane (wide, or after Enter on narrow) escapes too.
        app.key(key(KeyCode::Enter));
        let shown = screen(&app, w, h);
        assert!(!shown.contains('\u{1b}'), "{shown}");
        assert!(shown.contains("\\u{1b}"), "{shown}");
        // A filter typed or pasted with control characters is escaped or dropped.
        app.key(key(KeyCode::Char('/')));
        app.paste("x\u{1b}y");
        assert_eq!(app.workspace.filter, "xy");
    }
}

#[test]
fn ctrl_c_and_esc_never_cancel_in_the_workspace() {
    for (w, h) in SIZES {
        let mut app = app_with_sessions();
        assert!(app.running(), "the shown reply is running");
        // In the conversation Ctrl+C without a draft would cancel.
        app.key(ctrl('p'));
        screen(&app, w, h);
        // Every pane and mode: list, filter editing, detail.
        let keys = [
            ctrl('c'),
            key(KeyCode::Char('/')),
            ctrl('c'),
            key(KeyCode::Esc),
            key(KeyCode::Enter),
            ctrl('c'),
            key(KeyCode::Esc),
            key(KeyCode::Enter),
            ctrl('c'),
        ];
        for k in keys {
            let a = app.key(k);
            assert_ne!(a, Action::Cancel, "{k:?}");
            assert!(!matches!(a, Action::Open { .. }), "{k:?} -> {a:?}");
        }
        assert!(app.workspace_open);
        assert_eq!(app.workspace.pane, Pane::Detail);
        let notice = app.notice.clone().unwrap().0;
        assert!(notice.contains("Esc never cancels"), "{notice}");
        screen(&app, w, h);
        // Esc out of the Workspace and Esc in the conversation: still no cancel.
        while app.workspace_open {
            assert_ne!(app.key(key(KeyCode::Esc)), Action::Cancel);
        }
        assert_ne!(app.key(key(KeyCode::Esc)), Action::Cancel);
        assert!(app.running());
    }
}

#[test]
fn ctrl_o_acts_on_the_highlighted_session_after_an_update_hides_the_selection() {
    let mut app = app_with_sessions();
    app.key(ctrl('p'));
    app.key(key(KeyCode::Char('/')));
    for c in "running".chars() {
        app.key(key(KeyCode::Char(c)));
    }
    app.key(key(KeyCode::Enter));
    // Select beta (second running row), then beta settles unread and drops
    // out of the filter: the highlight moves to alpha, and so do the keys.
    app.key(key(KeyCode::Down));
    assert_eq!(app.workspace.selected.as_deref(), Some("s-beta"));
    let mut beta = summary("s-beta", 2, "beta task", "done");
    beta.answer_seq = 60;
    app.workspace.update(60, vec![beta]);
    assert_eq!(app.workspace.selected.as_deref(), Some("s-alpha"));
    let s = screen(&app, 120, 40);
    assert!(!s.contains("beta task"), "{s}");
    // alpha is the session shown: Ctrl+O inspects it in place, never beta.
    let a = app.key(ctrl('o'));
    assert!(
        !matches!(&a, Action::Open { session, .. } if session == "s-beta"),
        "{a:?}"
    );
    assert!(!app.workspace_open);
}

#[test]
fn keys_after_ctrl_n_change_the_view_generation_so_a_late_answer_does_not_switch() {
    // The client switches to a new session only if the view generation it
    // recorded at Ctrl+N is still current when the answer arrives.
    let mut app = app_with_sessions();
    app.key(ctrl('p'));
    assert_eq!(app.key(ctrl('n')), Action::NewSession);
    let asked = app.view_gen();
    // No key since: the answer may switch.
    assert_eq!(app.view_gen(), asked);
    app.key(key(KeyCode::Char('/')));
    app.key(key(KeyCode::Char('x')));
    assert_ne!(
        app.view_gen(),
        asked,
        "typing since Ctrl+N blocks the switch"
    );
    assert_eq!(app.workspace.filter, "x");
    assert!(app.composer.text.is_empty());
    let g = app.view_gen();
    app.paste("y");
    assert_ne!(app.view_gen(), g, "pastes count too");
}
