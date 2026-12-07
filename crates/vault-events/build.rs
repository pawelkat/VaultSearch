//! Embeds the git sha of the checkout so a running agent can report its
//! build. `VAULT_EVENTS_GIT` is the 7-digit short sha (`unknown`, or with
//! a `-dirty` suffix when the tree had changes). `VAULT_EVENTS_GIT_FULL`
//! is `git rev-parse HEAD`. Caps drops `gitCommit` when the short sha is
//! dirty or unknown, because the schema pattern does not allow `-dirty`.
use std::process::Command;

fn git(args: &[&str]) -> Option<String> {
    let o = Command::new("git").args(args).output().ok()?;
    o.status
        .success()
        .then(|| String::from_utf8_lossy(&o.stdout).trim().to_string())
}

fn main() {
    let sha = git(&["rev-parse", "--short=7", "HEAD"]).unwrap_or_else(|| "unknown".into());
    let full = git(&["rev-parse", "HEAD"]).unwrap_or_else(|| "unknown".into());
    let dirty = git(&["status", "--porcelain", "--untracked-files=no", "--", "."])
        .is_some_and(|s| !s.is_empty());
    let v = if dirty { format!("{sha}-dirty") } else { sha };
    println!("cargo:rustc-env=VAULT_EVENTS_GIT={v}");
    println!("cargo:rustc-env=VAULT_EVENTS_GIT_FULL={full}");
    for p in ["HEAD", "logs/HEAD", "index"] {
        if let Some(f) = git(&["rev-parse", "--git-path", p]) {
            println!("cargo:rerun-if-changed={f}");
        }
    }
    println!("cargo:rerun-if-changed=build.rs");
}
