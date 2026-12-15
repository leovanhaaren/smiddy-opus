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
    // Rerun when the checkout moves (HEAD, the branch ref, the index) and
    // when sources change, so a rebuilt binary never keeps an old identity.
    if let Some(dir) = git(&["rev-parse", "--git-dir"]) {
        println!("cargo:rerun-if-changed={dir}/HEAD");
        println!("cargo:rerun-if-changed={dir}/index");
        // Branch refs live in the common dir (shared by worktrees). Watch
        // the ref's directory, so a branch that moves from packed-refs to a
        // loose ref is noticed too, and packed-refs itself.
        let common = git(&["rev-parse", "--git-common-dir"]).unwrap_or(dir.clone());
        if let Some(r) = git(&["symbolic-ref", "-q", "HEAD"]) {
            let full = format!("{common}/{r}");
            if let Some(parent) = std::path::Path::new(&full).parent() {
                if parent.exists() {
                    println!("cargo:rerun-if-changed={}", parent.display());
                }
            }
            if std::path::Path::new(&full).exists() {
                println!("cargo:rerun-if-changed={full}");
            }
        }
        if std::path::Path::new(&format!("{common}/packed-refs")).exists() {
            println!("cargo:rerun-if-changed={common}/packed-refs");
        }
    }
    for path in ["src", "Cargo.toml", "Cargo.lock", "build.rs"] {
        println!("cargo:rerun-if-changed={path}");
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
