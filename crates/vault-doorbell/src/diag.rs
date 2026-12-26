//! Startup diagnostics for the grok runner: what the worker's own
//! environment looks like, whether it can resolve and reach the model
//! host, and (optionally) whether a real one-turn job returns.
//!
//! Everything runs with the process's own environment, which is what a
//! grok job inherits. Secrets are never printed: variable values whose
//! name looks secret are `<redacted>`, URL credentials are cut, and
//! `~/.grok/auth.json` is only checked for presence and readability.

use std::collections::BTreeSet;
use std::path::Path;
use std::time::{Duration, Instant};

use tokio::io::AsyncReadExt;

use crate::runner::{detach_from_terminal, Runner, TurnContext};

const MODEL_HOST: &str = "api.x.ai";

#[derive(Debug, Clone)]
pub struct DiagOptions {
    /// Also dump the environment (names and redacted values).
    pub env: bool,
    /// DNS, TCP and HTTPS checks against the model host.
    pub net: bool,
    /// Run one real `Runner::GrokCli` job asking for `pong`.
    pub pong: bool,
    pub pong_timeout: Duration,
}

/// Names that are never printed with a value.
const SECRET_WORDS: &[&str] = &[
    "KEY", "TOKEN", "SECRET", "PASSWORD", "PASSWD", "AUTH", "COOKIE", "CRED", "BEARER", "SESSION",
    "PRIVATE",
];

/// An environment value that is safe to print: secret-looking names are
/// hidden, `user:pass@` in URLs is cut, long values are shortened.
pub fn redact_env_value(name: &str, value: &str) -> String {
    let upper = name.to_ascii_uppercase();
    if upper.starts_with("XAI_") || SECRET_WORDS.iter().any(|w| upper.contains(w)) {
        return "<redacted>".into();
    }
    let mut out = String::new();
    for (i, part) in value.split("://").enumerate() {
        if i == 0 {
            out.push_str(part);
            continue;
        }
        out.push_str("://");
        match part.split_once('@') {
            Some((cred, rest)) if !cred.contains('/') => {
                out.push_str("<redacted>@");
                out.push_str(rest);
            }
            _ => out.push_str(part),
        }
    }
    if out.chars().count() > 300 {
        let cut: String = out.chars().take(300).collect();
        return format!("{cut}...");
    }
    out
}

fn var(name: &str) -> String {
    std::env::var(name).unwrap_or_default()
}

fn set_unset(name: &str) -> String {
    match std::env::var_os(name) {
        Some(v) if !v.is_empty() => format!("{name}=set"),
        _ => format!("{name}=unset"),
    }
}

fn file_state(path: &Path) -> String {
    match std::fs::metadata(path) {
        Ok(m) if m.is_file() => {
            let readable = std::fs::File::open(path).is_ok();
            format!("present size={} readable={readable}", m.len())
        }
        Ok(_) => "present (not a file)".into(),
        Err(e) => format!("missing ({})", e.kind()),
    }
}

struct Captured {
    code: Option<i32>,
    out: String,
    err: String,
    secs: f64,
    timed_out: bool,
}

/// Run a command like a grok job: own session, stdin null, piped output.
async fn capture(bin: &str, args: &[&str], limit: Duration) -> Result<Captured, String> {
    let mut cmd = tokio::process::Command::new(bin);
    cmd.args(args)
        .env("TERM", "dumb")
        .env("NO_COLOR", "1")
        .stdin(std::process::Stdio::null())
        .stdout(std::process::Stdio::piped())
        .stderr(std::process::Stdio::piped())
        .kill_on_drop(true);
    detach_from_terminal(&mut cmd);
    let started = Instant::now();
    let mut child = cmd
        .spawn()
        .map_err(|e| format!("cannot start: {}", e.kind()))?;
    let mut so = child.stdout.take();
    let mut se = child.stderr.take();
    let read = |r: Option<tokio::process::ChildStdout>| async move {
        let mut buf = Vec::new();
        if let Some(mut r) = r {
            let _ = (&mut r).take(8192).read_to_end(&mut buf).await;
        }
        buf
    };
    let read_err = |r: Option<tokio::process::ChildStderr>| async move {
        let mut buf = Vec::new();
        if let Some(mut r) = r {
            let _ = (&mut r).take(8192).read_to_end(&mut buf).await;
        }
        buf
    };
    let work = async {
        let (o, e) = tokio::join!(read(so.take()), read_err(se.take()));
        let status = child.wait().await.ok();
        (o, e, status)
    };
    match tokio::time::timeout(limit, work).await {
        Ok((o, e, status)) => Ok(Captured {
            code: status.and_then(|s| s.code()),
            out: String::from_utf8_lossy(&o).trim().to_string(),
            err: String::from_utf8_lossy(&e).trim().to_string(),
            secs: started.elapsed().as_secs_f64(),
            timed_out: false,
        }),
        Err(_) => {
            if let Some(pid) = child.id() {
                #[cfg(unix)]
                // SAFETY: plain syscall on a pid we spawned (a session leader).
                unsafe {
                    libc::killpg(pid as libc::pid_t, libc::SIGKILL);
                }
            }
            let _ = child.start_kill();
            Ok(Captured {
                code: None,
                out: String::new(),
                err: String::new(),
                secs: started.elapsed().as_secs_f64(),
                timed_out: true,
            })
        }
    }
}

fn one_line(s: &str, max: usize) -> String {
    let flat: String = s
        .split_whitespace()
        .collect::<Vec<_>>()
        .join(" ")
        .chars()
        .take(max)
        .collect();
    flat
}

/// The report, one `key=value` style line each.
pub async fn report(opts: DiagOptions) -> Vec<String> {
    let mut lines = Vec::new();
    let home = var("HOME");
    let cfg_grok = crate::config::load().ok().flatten().and_then(|h| h.grok);
    let bin = cfg_grok
        .as_ref()
        .map(|g| g.bin.clone())
        .unwrap_or_else(|| format!("{home}/.grok/bin/grok"));
    let workdir = cfg_grok
        .as_ref()
        .map(|g| g.workdir.clone())
        .unwrap_or_else(|| format!("{home}/.local/share/vault-doorbell/grok-work"));

    lines.push(format!(
        "identity: pid={} uid={} euid={} gid={} HOME={home:?} USER={:?} cwd={:?}",
        std::process::id(),
        unsafe { libc::getuid() },
        unsafe { libc::geteuid() },
        unsafe { libc::getgid() },
        var("USER"),
        std::env::current_dir()
            .map(|p| p.display().to_string())
            .unwrap_or_default()
    ));
    lines.push(format!("path: PATH={:?}", var("PATH")));
    lines.push(format!(
        "session: sid={} tty0={} tty1={} TERM={:?} PROOT_NO_SECCOMP={:?}",
        unsafe { libc::getsid(0) },
        unsafe { libc::isatty(0) } == 1,
        unsafe { libc::isatty(1) } == 1,
        var("TERM"),
        var("PROOT_NO_SECCOMP")
    ));
    let names: BTreeSet<String> = std::env::vars_os()
        .map(|(k, _)| k.to_string_lossy().into_owned())
        .collect();
    lines.push(format!(
        "env_names: count={} {}",
        names.len(),
        names.iter().cloned().collect::<Vec<_>>().join(",")
    ));
    lines.push(format!(
        "proxy: {}",
        [
            "HTTP_PROXY",
            "HTTPS_PROXY",
            "ALL_PROXY",
            "NO_PROXY",
            "http_proxy",
            "https_proxy",
            "all_proxy",
            "no_proxy",
        ]
        .iter()
        .map(|n| set_unset(n))
        .collect::<Vec<_>>()
        .join(" ")
    ));
    let mut ca = Vec::new();
    for n in [
        "SSL_CERT_FILE",
        "SSL_CERT_DIR",
        "CURL_CA_BUNDLE",
        "REQUESTS_CA_BUNDLE",
        "NODE_EXTRA_CA_CERTS",
    ] {
        let v = var(n);
        ca.push(if v.is_empty() {
            format!("{n}=unset")
        } else {
            format!("{n}={v:?} {}", file_state(Path::new(&v)))
        });
    }
    lines.push(format!("ca_env: {}", ca.join("; ")));
    let mut ca_files = Vec::new();
    for p in [
        "/etc/ssl/certs/ca-certificates.crt",
        "/etc/ssl/certs/ca-bundle.crt",
        "/etc/pki/tls/certs/ca-bundle.crt",
        "/etc/ssl/cert.pem",
    ] {
        ca_files.push(format!("{p}: {}", file_state(Path::new(p))));
    }
    lines.push(format!("ca_files: {}", ca_files.join("; ")));
    let resolv = std::fs::read_to_string("/etc/resolv.conf")
        .map(|t| {
            let ns: Vec<&str> = t
                .lines()
                .filter(|l| {
                    l.trim_start().starts_with("nameserver") || l.trim_start().starts_with("search")
                })
                .collect();
            format!("{} lines; {}", t.lines().count(), ns.join(" | "))
        })
        .unwrap_or_else(|e| format!("unreadable ({})", e.kind()));
    lines.push(format!("resolv_conf: {resolv}"));

    // grok itself.
    match capture(&bin, &["--version"], Duration::from_secs(30)).await {
        Ok(c) if c.timed_out => lines.push(format!(
            "grok_version: bin={bin:?} TIMED OUT after {:.1}s",
            c.secs
        )),
        Ok(c) => lines.push(format!(
            "grok_version: bin={bin:?} exit={:?} secs={:.1} out={:?} err={:?}",
            c.code,
            c.secs,
            one_line(&c.out, 120),
            one_line(&c.err, 120)
        )),
        Err(e) => lines.push(format!("grok_version: bin={bin:?} {e}")),
    }
    lines.push(format!(
        "grok_auth: ~/.grok/auth.json {} (content never read or printed); ~/.grok/config.toml {}; workdir {workdir:?} is_dir={}",
        file_state(&Path::new(&home).join(".grok/auth.json")),
        file_state(&Path::new(&home).join(".grok/config.toml")),
        Path::new(&workdir).is_dir()
    ));

    if opts.net {
        let t = Instant::now();
        let addrs = tokio::time::timeout(
            Duration::from_secs(10),
            tokio::net::lookup_host((MODEL_HOST, 443)),
        )
        .await;
        let mut first = None;
        match addrs {
            Ok(Ok(it)) => {
                let all: Vec<_> = it.collect();
                first = all.first().copied();
                lines.push(format!(
                    "dns: {MODEL_HOST} -> {} address(es) in {:.2}s ({})",
                    all.len(),
                    t.elapsed().as_secs_f64(),
                    all.iter()
                        .take(4)
                        .map(|a| a.ip().to_string())
                        .collect::<Vec<_>>()
                        .join(", ")
                ));
            }
            Ok(Err(e)) => lines.push(format!(
                "dns: {MODEL_HOST} failed in {:.2}s ({e})",
                t.elapsed().as_secs_f64()
            )),
            Err(_) => lines.push(format!("dns: {MODEL_HOST} TIMED OUT after 10s")),
        }
        if let Some(addr) = first {
            let t = Instant::now();
            match tokio::time::timeout(Duration::from_secs(8), tokio::net::TcpStream::connect(addr))
                .await
            {
                Ok(Ok(_)) => lines.push(format!(
                    "tcp: connect {addr} ok in {:.2}s",
                    t.elapsed().as_secs_f64()
                )),
                Ok(Err(e)) => lines.push(format!("tcp: connect {addr} failed ({e})")),
                Err(_) => lines.push(format!("tcp: connect {addr} TIMED OUT after 8s")),
            }
        }
        match capture(
            "curl",
            &[
                "-sS",
                "-o",
                "/dev/null",
                "-w",
                "%{http_code} %{time_total}",
                "--max-time",
                "15",
                "https://api.x.ai/",
            ],
            Duration::from_secs(25),
        )
        .await
        {
            Ok(c) if c.timed_out => lines.push("https_curl: TIMED OUT".into()),
            Ok(c) => lines.push(format!(
                "https_curl: exit={:?} out={:?} err={:?}",
                c.code,
                one_line(&c.out, 60),
                one_line(&c.err, 160)
            )),
            Err(e) => lines.push(format!("https_curl: curl {e}")),
        }
        let t = Instant::now();
        let ureq_res = tokio::task::spawn_blocking(|| {
            let agent = ureq::AgentBuilder::new()
                .timeout(Duration::from_secs(15))
                .build();
            match agent.get("https://api.x.ai/").call() {
                Ok(r) => format!("status {}", r.status()),
                Err(ureq::Error::Status(code, _)) => format!("status {code}"),
                Err(e) => format!("error {:?}", one_line(&e.to_string(), 160)),
            }
        })
        .await
        .unwrap_or_else(|_| "task failed".into());
        lines.push(format!(
            "https_rustls: {ureq_res} in {:.2}s",
            t.elapsed().as_secs_f64()
        ));
    }

    if opts.env {
        let mut vars: Vec<(String, String)> = std::env::vars_os()
            .map(|(k, v)| {
                (
                    k.to_string_lossy().into_owned(),
                    v.to_string_lossy().into_owned(),
                )
            })
            .collect();
        vars.sort();
        for (k, v) in vars {
            lines.push(format!("env: {k}={}", redact_env_value(&k, &v)));
        }
    }

    if opts.pong {
        match cfg_grok {
            None => lines.push("pong: skipped (the grok worker is not configured)".into()),
            Some(g) => {
                let runner = Runner::GrokCli {
                    bin: g.bin,
                    workdir: g.workdir,
                    max_turns_approved: 1,
                    trusted_senders: Vec::new(),
                    allow_dirs: Vec::new(),
                    allow_rules: Vec::new(),
                    permission: g.permission,
                    exec: g.exec,
                };
                let t = Instant::now();
                let ended = runner
                    .run_job(
                        "Reply with the single word pong. Read-only; do not change anything.",
                        opts.pong_timeout,
                        TurnContext {
                            approved: None,
                            from: "doorbell-diag",
                            max_turns: Some(1),
                            session_ref: None,
                        },
                    )
                    .await;
                lines.push(format!(
                    "pong: {} in {:.1}s (grok session {})",
                    match ended.result {
                        Ok(text) => format!("OK {:?}", one_line(&text, 80)),
                        Err(e) => format!("FAILED {e:?}"),
                    },
                    t.elapsed().as_secs_f64(),
                    ended.grok_session.unwrap_or_default()
                ));
            }
        }
    }
    lines
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn secret_names_and_url_credentials_are_hidden() {
        assert_eq!(redact_env_value("XAI_API_KEY", "xai-123"), "<redacted>");
        assert_eq!(redact_env_value("GITHUB_TOKEN", "abc"), "<redacted>");
        assert_eq!(redact_env_value("SSH_AUTH_SOCK", "/tmp/x"), "<redacted>");
        assert_eq!(redact_env_value("MY_PASSWORD", "pw"), "<redacted>");
        assert_eq!(redact_env_value("XAI_BASE", "x"), "<redacted>");
        assert_eq!(redact_env_value("HOME", "/root"), "/root");
        assert_eq!(
            redact_env_value("HTTPS_PROXY", "http://user:pw@proxy.local:3128"),
            "http://<redacted>@proxy.local:3128"
        );
        assert_eq!(
            redact_env_value("HTTPS_PROXY", "http://proxy.local:3128"),
            "http://proxy.local:3128"
        );
        let long = redact_env_value("PATH", &"a".repeat(500));
        assert!(long.len() < 320 && long.ends_with("..."));
    }

    #[tokio::test]
    async fn report_without_network_lists_the_environment_and_never_the_secret() {
        std::env::set_var("VAULT_DIAG_TEST_TOKEN", "super-secret-value-123");
        let lines = report(DiagOptions {
            env: true,
            net: false,
            pong: false,
            pong_timeout: Duration::from_secs(5),
        })
        .await;
        let all = lines.join("\n");
        assert!(all.contains("identity: pid="), "{all}");
        assert!(all.contains("session: sid="), "{all}");
        assert!(all.contains("grok_auth: ~/.grok/auth.json"), "{all}");
        assert!(
            all.contains("env: VAULT_DIAG_TEST_TOKEN=<redacted>"),
            "{all}"
        );
        assert!(!all.contains("super-secret-value-123"), "{all}");
    }
}
