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
//! - `slow_client_ms=N`: disconnect a client whose queue stays full N ms
//!   (default 10 s).
//! - `log_requests`: log each request's type and cursors (a trace's turn,
//!   a snapshot's `before`, a watch's `after` and filter) to the daemon log
//!   as `request <type> ...` and again as `conn <n> request ...` with a
//!   per-connection number, never its content.
//! - `gate=DIR`: barriers for race tests. At a named point whose
//!   `DIR/<point>.hold` file exists, the daemon creates
//!   `DIR/<point>.reached`, then waits until `DIR/<point>.release` exists;
//!   points without a `.hold` file pass. Points: `cancel_signal` (a cancel is recorded, its signal not
//!   yet sent), `admission` (a submit passed the admission gate and is
//!   not yet written) and `writer` (a connection's writer is about to write
//!   its first watch event) and `frame` (an attempt is about to record a
//!   stream frame; the `.release` file is removed again, so the next frame
//!   holds too), `snapshot_before` (a request for earlier turns) and
//!   `snapshot_before_<n>` (the nth such request since the daemon started,
//!   so a test can release them in a chosen order), `open_committed` (an
//!   `open` committed its transaction and has not answered yet).
//!   Marks, which only create `DIR/<name>.reached`:
//!   `queue_full` (a watch found its connection's queue full) and
//!   `watch_idle` (a watch scanned everything committed and waits) and
//!   `conn_closed` (a connection's task ended, writer included).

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
    gate: Option<std::path::PathBuf>,
    watch_error_at: u64,
    watch_scans: AtomicU64,
    pub slow_client_ms: Option<u64>,
    pub log_requests: bool,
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
                "gate" if !value.is_empty() => h.gate = Some(value.into()),
                "watch_error_at" => h.watch_error_at = value.parse().unwrap_or(0),
                "slow_client_ms" => h.slow_client_ms = value.parse().ok(),
                "log_requests" => h.log_requests = true,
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

    /// Stop at a named barrier until the test releases it (no-op without
    /// the `gate` hook).
    pub async fn barrier(&self, point: &str) {
        let Some(dir) = &self.gate else { return };
        if !dir.join(format!("{point}.hold")).exists() {
            return;
        }
        let _ = std::fs::write(dir.join(format!("{point}.reached")), b"");
        let release = dir.join(format!("{point}.release"));
        while !release.exists() {
            tokio::time::sleep(std::time::Duration::from_millis(5)).await;
        }
        if point == "frame" {
            // Stepped: each release lets one frame through (the test
            // removes `.reached` before releasing).
            let _ = std::fs::remove_file(&release);
        }
    }

    /// Record that a named point was reached, without waiting.
    pub fn mark(&self, point: &str) {
        if let Some(dir) = &self.gate {
            let _ = std::fs::write(dir.join(format!("{point}.reached")), b"");
        }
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
