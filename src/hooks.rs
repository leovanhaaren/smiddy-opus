//! Test-only fault and delay injection for the daemon.
//!
//! Inert unless `SMIDDY_TEST_HOOKS` is set. Hooks only add a delay or make a
//! named write fail at a named point; they never skip a commit or a check on
//! the normal path. The daemon logs the active hooks once at start.
//!
//! `SMIDDY_TEST_HOOKS` is a comma-separated list of:
//! - `begin_delay_ms=N`: wait N ms before an attempt is committed as started.
//! - `fail_admission`: the first new admission's write fails and rolls back.
//! - `fail_commit`: the first new admission's transaction fails at commit,
//!   after its work succeeded.
//! - `fail_terminal`: recording the end of an attempt fails.
//! - `terminal_delay_ms=N`: wait N ms before recording the end of an
//!   attempt (the stream has already ended).
//! - `watch_error_at=N`: the Nth event scan (counted over all watches) fails.
//! - `cancel_signal_delay_ms=N`: wait N ms between recording a cancel and
//!   signalling the attempt it marked.
//! - `admission_delay_ms=N`: wait N ms after a submit passed the admission
//!   gate, before it is written.

use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::OnceLock;

#[derive(Default, Debug)]
pub struct Hooks {
    pub active: Vec<String>,
    pub begin_delay_ms: u64,
    fail_admission: AtomicBool,
    fail_commit: AtomicBool,
    pub fail_terminal: bool,
    pub terminal_delay_ms: u64,
    pub cancel_signal_delay_ms: u64,
    pub admission_delay_ms: u64,
    watch_error_at: u64,
    watch_scans: AtomicU64,
}

impl Hooks {
    fn parse(spec: &str) -> Hooks {
        let mut h = Hooks::default();
        for item in spec.split(',').map(str::trim).filter(|s| !s.is_empty()) {
            let (name, value) = item.split_once('=').unwrap_or((item, ""));
            match name {
                "begin_delay_ms" => h.begin_delay_ms = value.parse().unwrap_or(0),
                "fail_admission" => h.fail_admission.store(true, Ordering::SeqCst),
                "fail_commit" => h.fail_commit.store(true, Ordering::SeqCst),
                "fail_terminal" => h.fail_terminal = true,
                "terminal_delay_ms" => h.terminal_delay_ms = value.parse().unwrap_or(0),
                "cancel_signal_delay_ms" => h.cancel_signal_delay_ms = value.parse().unwrap_or(0),
                "admission_delay_ms" => h.admission_delay_ms = value.parse().unwrap_or(0),
                "watch_error_at" => h.watch_error_at = value.parse().unwrap_or(0),
                _ => {
                    crate::ids::log_line(&format!("ignoring unknown test hook {name}"));
                    continue;
                }
            }
            h.active.push(item.to_string());
        }
        h
    }

    /// True once, at the point where a new admission is written.
    pub fn take_fail_admission(&self) -> bool {
        self.fail_admission.swap(false, Ordering::SeqCst)
    }

    /// True once, for the first admission transaction that reaches commit.
    pub fn take_fail_commit(&self) -> bool {
        self.fail_commit.swap(false, Ordering::SeqCst)
    }

    /// True for the configured watch scan.
    pub fn watch_scan_fails(&self) -> bool {
        if self.watch_error_at == 0 {
            return false;
        }
        self.watch_scans.fetch_add(1, Ordering::SeqCst) + 1 == self.watch_error_at
    }
}

pub fn hooks() -> &'static Hooks {
    static HOOKS: OnceLock<Hooks> = OnceLock::new();
    HOOKS.get_or_init(|| match std::env::var("SMIDDY_TEST_HOOKS") {
        Ok(spec) => Hooks::parse(&spec),
        Err(_) => Hooks::default(),
    })
}

pub fn log_if_active() {
    let h = hooks();
    if !h.active.is_empty() {
        crate::ids::log_line(&format!(
            "TEST HOOKS ACTIVE (SMIDDY_TEST_HOOKS): {}",
            h.active.join(", ")
        ));
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_known_hooks_and_ignores_others() {
        let h = Hooks::parse("begin_delay_ms=250, fail_admission,watch_error_at=2,bogus");
        assert_eq!(h.begin_delay_ms, 250);
        assert!(h.take_fail_admission());
        assert!(!h.take_fail_admission(), "fires once");
        assert!(!h.fail_terminal);
        assert!(!h.watch_scan_fails());
        assert!(h.watch_scan_fails());
        assert!(!h.watch_scan_fails());
        assert_eq!(
            h.active,
            vec!["begin_delay_ms=250", "fail_admission", "watch_error_at=2"]
        );
        assert!(Hooks::parse("").active.is_empty());
    }
}
