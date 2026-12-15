//! Test-only fault and delay injection for the daemon.
//!
//! Inert unless `SMIDDY_TEST_HOOKS` is set. Hooks only add a delay or make a
//! named write fail at a named point; they never skip a commit or a check on
//! the normal path. The daemon logs the active hooks once at start.
//!
//! `SMIDDY_TEST_HOOKS` is a comma-separated list of:
//! - `begin_delay_ms=N`: wait N ms before an attempt is committed as started.
//! - `fail_admission`: the next admission's write fails and rolls back.
//! - `fail_terminal`: recording the end of an attempt fails.
//! - `watch_error_once`: the first event scan of the first watch fails.

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::OnceLock;

#[derive(Default, Debug)]
pub struct Hooks {
    pub active: Vec<String>,
    pub begin_delay_ms: u64,
    fail_admission: AtomicBool,
    pub fail_terminal: bool,
    watch_error_once: AtomicBool,
}

impl Hooks {
    fn parse(spec: &str) -> Hooks {
        let mut h = Hooks::default();
        for item in spec.split(',').map(str::trim).filter(|s| !s.is_empty()) {
            let (name, value) = item.split_once('=').unwrap_or((item, ""));
            match name {
                "begin_delay_ms" => h.begin_delay_ms = value.parse().unwrap_or(0),
                "fail_admission" => h.fail_admission.store(true, Ordering::SeqCst),
                "fail_terminal" => h.fail_terminal = true,
                "watch_error_once" => h.watch_error_once.store(true, Ordering::SeqCst),
                _ => {
                    crate::ids::log_line(&format!("ignoring unknown test hook {name}"));
                    continue;
                }
            }
            h.active.push(item.to_string());
        }
        h
    }

    /// True once, for the first admission after start.
    pub fn take_fail_admission(&self) -> bool {
        self.fail_admission.swap(false, Ordering::SeqCst)
    }

    /// True once, for the first watch scan after start.
    pub fn take_watch_error(&self) -> bool {
        self.watch_error_once.swap(false, Ordering::SeqCst)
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
        let h = Hooks::parse("begin_delay_ms=250, fail_admission,bogus");
        assert_eq!(h.begin_delay_ms, 250);
        assert!(h.take_fail_admission());
        assert!(!h.take_fail_admission(), "fires once");
        assert!(!h.fail_terminal);
        assert_eq!(h.active, vec!["begin_delay_ms=250", "fail_admission"]);
        assert!(Hooks::parse("").active.is_empty());
    }
}
