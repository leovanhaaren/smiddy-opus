//! Embed a build identity so a client can tell which daemon build answered.

use std::process::Command;

fn main() {
    println!("cargo:rerun-if-env-changed=SMIDDY_BUILD_ID");
    if let Ok(id) = std::env::var("SMIDDY_BUILD_ID") {
        println!("cargo:rustc-env=SMIDDY_BUILD_ID={id}");
        return;
    }
    let git = |args: &[&str]| {
        Command::new("git")
            .args(args)
            .output()
            .ok()
            .filter(|o| o.status.success())
            .map(|o| String::from_utf8_lossy(&o.stdout).trim().to_string())
    };
    if let Some(dir) = git(&["rev-parse", "--git-dir"]) {
        println!("cargo:rerun-if-changed={dir}/HEAD");
        println!("cargo:rerun-if-changed={dir}/index");
    }
    let sha = git(&["rev-parse", "--short=12", "HEAD"]).unwrap_or_else(|| "unknown".into());
    let dirty = git(&["status", "--porcelain", "--untracked-files=no"])
        .map(|s| !s.is_empty())
        .unwrap_or(false);
    let id = format!(
        "{}+{}{}",
        std::env::var("CARGO_PKG_VERSION").unwrap_or_default(),
        sha,
        if dirty { "-dirty" } else { "" }
    );
    println!("cargo:rustc-env=SMIDDY_BUILD_ID={id}");
}
