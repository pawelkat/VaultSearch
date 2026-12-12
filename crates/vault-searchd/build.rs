//! Embeds the git sha of the checkout so a running daemon can report its
//! build (status reply field build, and --version), the same way
//! vault-events does. VAULT_SEARCHD_GIT is the 7-digit short sha, unknown,
//! or the sha with a -dirty suffix when this crate or the crates it is
//! built from had uncommitted changes.
use std::process::Command;

fn git(args: &[&str]) -> Option<String> {
    let o = Command::new("git").args(args).output().ok()?;
    o.status
        .success()
        .then(|| String::from_utf8_lossy(&o.stdout).trim().to_string())
}

fn main() {
    let sha = git(&["rev-parse", "--short=7", "HEAD"]).unwrap_or_else(|| "unknown".into());
    let dirty = git(&[
        "status",
        "--porcelain",
        "--untracked-files=no",
        "--",
        ".",
        "../vault-search",
        "../vault-graph",
        "../vault-rclone",
    ])
    .is_some_and(|s| !s.is_empty());
    let v = if dirty && sha != "unknown" {
        format!("{sha}-dirty")
    } else {
        sha
    };
    println!("cargo:rustc-env=VAULT_SEARCHD_GIT={v}");
    for p in ["HEAD", "logs/HEAD", "index"] {
        if let Some(f) = git(&["rev-parse", "--git-path", p]) {
            println!("cargo:rerun-if-changed={f}");
        }
    }
    println!("cargo:rerun-if-changed=build.rs");
}
