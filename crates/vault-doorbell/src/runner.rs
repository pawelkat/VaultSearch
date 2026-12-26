//! Run one job. [`Runner::QwenProxy`] posts the body to the host chat
//! proxy. [`Runner::Func`] is the test double. Neither runner starts a
//! shell, even when the request is approved.
//!
//! [`Runner::GrokCli`] starts `grok` with the prompt in a temp file.
//! `--max-turns` is 1 unless the request is approved and `from` is a
//! trusted sender. An approved trusted run uses `--permission-mode
//! dontAsk` and a fixed allow list ([`GrokPermission::Restricted`], the
//! default), or `--permission-mode bypassPermissions` and no allow list
//! ([`GrokPermission::Full`], set by `VAULT_DOORBELL_GROK_PERMISSION_MODE`).
//! Any other run uses `dontAsk` with no allow list: tools that need a
//! prompt are denied, never asked. grok is also started in its own
//! session with stdin on /dev/null, so it has no terminal to wait on.
//! A restricted run that hits a refusal
//! is resumed once with `--resume` of that session and a fixed prompt, so
//! it can record the refusal (for example, mark its task note blocked).
//! Stderr that says a headless run cannot ask for approval is
//! `permission cancelled`, not success. A deadline kills that child
//! and its process group, and returns reason `timeout` (with whatever
//! stdout it had printed, as a [`RunError::Partial`]).

use std::future::Future;
use std::path::{Path, PathBuf};
use std::pin::Pin;
use std::sync::Arc;
use std::time::Duration;

use serde_json::Value;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;
use tokio::process::Child;

use crate::grok_io::{StderrTail, StreamOut, HEADLESS_REFUSAL};
use crate::profile::{load_and_merge, PermissionProfile, ProfileConfig, ProfileDelivery};

pub type BoxFut = Pin<Box<dyn Future<Output = Result<String, RunError>> + Send>>;

/// One finished runner call. Qwen and the test double leave
/// `grok_session` empty. Grok sets it once the child has been spawned.
#[derive(Debug)]
pub struct Ended {
    pub result: Result<String, RunError>,
    pub grok_session: Option<String>,
    pub permission_profile: Option<String>,
}

/// Request fields that decide the grok turn budget. Qwen ignores them.
pub struct TurnContext<'a> {
    pub approved: Option<bool>,
    pub from: &'a str,
    /// Optional request `maxTurns`. `None` means use the budget.
    pub max_turns: Option<u32>,
}

/// How a grok child's output is read.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct GrokExec {
    /// Read NDJSON (`stream-json`). The `result` line is the "this run
    /// finished" signal. `false` is `plain`, which has no early finish.
    /// Every worker is expected to run a grok that accepts `stream-json`.
    pub stream_json: bool,
    /// After the `result` line, how long grok may take to exit on its
    /// own before the run is finished and its process group is killed.
    pub finish_grace: Duration,
}

impl Default for GrokExec {
    fn default() -> Self {
        GrokExec {
            stream_json: true,
            finish_grace: Duration::from_secs(20),
        }
    }
}

#[derive(Clone)]
pub enum Runner {
    QwenProxy {
        base_url: String,
    },
    /// `grok` with a configurable turn budget. The prompt is a temp file,
    /// not an argv, so it does not show up in the process list.
    GrokCli {
        bin: String,
        workdir: String,
        /// Used only when `approved` is true and `from` is trusted.
        max_turns_approved: u32,
        trusted_senders: Vec<String>,
        /// Directories an approved run may edit. Each becomes `Edit`
        /// and `Write` allow rules. `--add-dir` is not passed: this
        /// grok rejects additional directories, and a session stays
        /// in its cwd.
        allow_dirs: Vec<String>,
        /// Extra `--allow` rules for an approved trusted run only.
        allow_rules: Vec<String>,
        /// What an approved trusted run may do.
        permission: GrokPermission,
        exec: GrokExec,
        /// Optional named TOML permission profile (host-local config).
        profile: Option<ProfileConfig>,
    },
    /// List or switch the one llama-server model. See [`crate::llama`].
    LlamaSwitch(Arc<crate::llama::LlamaSwitch>),
    Func(Arc<dyn Fn(String, Duration) -> BoxFut + Send + Sync>),
}

/// Permission policy for approved runs from trusted senders. Unapproved
/// or untrusted runs always use `--permission-mode dontAsk` with
/// `--max-turns 1`, whatever this is.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum GrokPermission {
    /// `--permission-mode dontAsk` plus the allow list.
    #[default]
    Restricted,
    /// `--permission-mode bypassPermissions`, no allow list: everything an
    /// interactive session could do.
    Full,
}

impl GrokPermission {
    pub fn parse(text: &str) -> Option<Self> {
        match text.trim() {
            "" | "restricted" => Some(Self::Restricted),
            "full" => Some(Self::Full),
            _ => None,
        }
    }

    /// The config value, as reported in `WorkerRuntime.permissionMode`.
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Restricted => "restricted",
            Self::Full => "full",
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RunError {
    Timeout,
    /// The runner refused the request before changing anything. The
    /// callback status is `Rejected`. Safe to put in a callback reason.
    Rejected(&'static str),
    /// Safe to put in a callback reason. Never includes the request body.
    Failed(&'static str),
    /// The run failed and still produced answer text.
    Partial {
        reason: &'static str,
        text: String,
    },
}

impl Runner {
    pub async fn run(&self, body: &str, timeout: Duration) -> Ended {
        self.run_job(
            body,
            timeout,
            TurnContext {
                approved: None,
                from: "",
                max_turns: None,
            },
        )
        .await
    }

    pub async fn run_job(&self, body: &str, timeout: Duration, turns: TurnContext<'_>) -> Ended {
        match self {
            Runner::QwenProxy { base_url } => {
                let base_url = base_url.clone();
                let body = body.to_string();
                let result = match tokio::time::timeout(timeout, qwen_proxy(&base_url, &body)).await
                {
                    Ok(result) => result,
                    Err(_) => Err(RunError::Timeout),
                };
                Ended {
                    result,
                    grok_session: None,
                    permission_profile: None,
                }
            }
            Runner::GrokCli {
                bin,
                workdir,
                max_turns_approved,
                trusted_senders,
                allow_dirs,
                allow_rules,
                permission,
                exec,
                profile,
            } => {
                let scoped = turns.approved == Some(true)
                    && trusted_senders.iter().any(|sender| sender == turns.from);
                let max_turns = grok_turns(
                    turns.approved,
                    turns.from,
                    turns.max_turns,
                    *max_turns_approved,
                    trusted_senders,
                );
                grok_cli(
                    bin,
                    workdir,
                    body,
                    max_turns,
                    timeout,
                    scoped,
                    GrokAllow {
                        dirs: allow_dirs,
                        rules: allow_rules,
                        permission: *permission,
                        profile: profile.as_ref(),
                    },
                    *exec,
                )
                .await
            }
            // The switch bounds its own waits (health timeout, systemctl
            // timeouts). Cutting it off midway could leave the unit stopped.
            Runner::LlamaSwitch(switch) => Ended {
                result: switch.run(body, turns.approved, turns.from).await,
                grok_session: None,
                permission_profile: None,
            },
            Runner::Func(f) => {
                let result = match tokio::time::timeout(timeout, f(body.to_string(), timeout)).await
                {
                    Ok(result) => result,
                    Err(_) => Err(RunError::Timeout),
                };
                Ended {
                    result,
                    grok_session: None,
                    permission_profile: None,
                }
            }
        }
    }
}

/// `--max-turns` for one grok run.
///
/// The budget is 1 unless `approved` is true and `from` is in `trusted`.
/// A request `maxTurns` of at least 1 can lower the budget. It cannot
/// raise it. A missing `maxTurns` uses the whole budget.
pub fn grok_turns(
    approved: Option<bool>,
    from: &str,
    requested: Option<u32>,
    max_turns_approved: u32,
    trusted: &[String],
) -> u32 {
    let trusted_ok = trusted.iter().any(|sender| sender == from);
    let budget = if approved == Some(true) && trusted_ok {
        max_turns_approved.max(1)
    } else {
        1
    };
    match requested {
        Some(n) if n >= 1 => n.min(budget),
        _ => budget,
    }
}

async fn qwen_proxy(base_url: &str, body: &str) -> Result<String, RunError> {
    let (host, port) = loopback(base_url)?;
    let payload = serde_json::json!({
        "messages": [{"role": "user", "content": body}],
        "stream": false
    });
    let bytes = serde_json::to_vec(&payload)
        .map_err(|_| RunError::Failed("could not encode chat request"))?;
    let mut stream = TcpStream::connect((host.as_str(), port))
        .await
        .map_err(|_| RunError::Failed("chat proxy is not listening"))?;
    let header = format!(
        "POST /v1/chat/completions HTTP/1.1\r\nHost: {host}:{port}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
        bytes.len()
    );
    stream
        .write_all(header.as_bytes())
        .await
        .map_err(|_| RunError::Failed("chat proxy write failed"))?;
    stream
        .write_all(&bytes)
        .await
        .map_err(|_| RunError::Failed("chat proxy write failed"))?;
    let mut buf = Vec::new();
    let mut tmp = [0u8; 8192];
    loop {
        let n = stream
            .read(&mut tmp)
            .await
            .map_err(|_| RunError::Failed("chat proxy read failed"))?;
        if n == 0 {
            break;
        }
        if buf.len() + n > 1_048_576 {
            return Err(RunError::Failed("chat proxy response is too large"));
        }
        buf.extend_from_slice(&tmp[..n]);
    }
    let text = String::from_utf8_lossy(&buf);
    let (status, raw_body) = split_http(&text)?;
    let doc: Value = match serde_json::from_str(raw_body) {
        Ok(doc) => doc,
        Err(_) if !(200..300).contains(&status) => {
            return Err(RunError::Failed("chat proxy returned an error status"));
        }
        Err(_) => return Err(RunError::Failed("chat proxy returned non-JSON")),
    };
    let content = doc
        .pointer("/choices/0/message/content")
        .and_then(Value::as_str)
        .map(str::to_string);
    match (status, content) {
        (code, Some(text)) if (200..300).contains(&code) && !text.is_empty() => Ok(text),
        (code, Some(text)) if !(200..300).contains(&code) && !text.is_empty() => {
            Err(RunError::Partial {
                reason: "chat proxy returned an error status",
                text,
            })
        }
        _ if !(200..300).contains(&status) => {
            Err(RunError::Failed("chat proxy returned an error status"))
        }
        _ => Err(RunError::Failed("chat proxy returned no message")),
    }
}

/// Materialized profile state for one `grok` job.
struct ActiveProfile {
    merged: PermissionProfile,
    delivery: ProfileDelivery,
    /// Temp TOML file when `delivery == ProfileDelivery::ConfigPath`.
    temp_config_path: Option<PathBuf>,
}

impl Drop for ActiveProfile {
    fn drop(&mut self) {
        if let Some(path) = self.temp_config_path.take() {
            let _ = std::fs::remove_file(path);
        }
    }
}

#[allow(clippy::too_many_arguments)]
async fn grok_cli(
    bin: &str,
    workdir: &str,
    body: &str,
    max_turns: u32,
    timeout: Duration,
    scoped: bool,
    allow: GrokAllow<'_>,
    exec: GrokExec,
) -> Ended {
    let dir = Path::new(workdir);
    if !dir.is_dir() {
        return Ended {
            result: Err(RunError::Failed("grok workdir is not a directory")),
            grok_session: None,
            permission_profile: None,
        };
    }
    // Load and validate the named permission profile before acquiring the
    // child lock or starting grok, so a missing or unsafe profile fails
    // immediately as Rejected.
    let active_profile = if scoped && allow.permission == GrokPermission::Restricted {
        if let Some(cfg) = allow.profile {
            let merged = match load_and_merge(cfg, allow.dirs, allow.rules) {
                Ok(profile) => profile,
                Err(reason) => {
                    return Ended {
                        result: Err(RunError::Rejected(reason)),
                        grok_session: None,
                        permission_profile: None,
                    };
                }
            };
            Some(ActiveProfile {
                merged,
                delivery: cfg.delivery,
                temp_config_path: None,
            })
        } else {
            None
        }
    } else {
        None
    };

    // One grok child at a time in this process: the job, a resume and the
    // startup diagnostics never overlap, so they cannot contend on ~/.grok.
    // The deadline starts after the lock is held.
    let _one_at_a_time = lock_grok().await;
    let mut active_profile = active_profile;
    if let Some(profile) = active_profile.as_mut() {
        if let Err(reason) = materialize_profile(profile, dir) {
            return Ended {
                result: Err(RunError::Failed(reason)),
                grok_session: None,
                permission_profile: Some(profile.merged.name.clone()),
            };
        }
    }
    let profile_name = active_profile.as_ref().map(|p| p.merged.name.clone());
    let require_completion = active_profile.is_some();

    let session_id = match new_session_id() {
        Ok(id) => id,
        Err(err) => {
            return Ended {
                result: Err(err),
                grok_session: None,
                permission_profile: profile_name,
            };
        }
    };
    let path = std::env::temp_dir().join(format!(
        "vault-doorbell-{}-{}.txt",
        std::process::id(),
        now_nonce()
    ));
    if std::fs::write(&path, body).is_err() {
        return Ended {
            result: Err(RunError::Failed("could not write the grok prompt")),
            grok_session: None,
            permission_profile: profile_name,
        };
    }
    let started = std::time::Instant::now();
    let (first, refusal) = grok_cli_file(GrokChild {
        bin,
        workdir: dir,
        prompt: &path,
        prompt_body: body,
        max_turns,
        timeout,
        scoped,
        allow,
        active_profile: active_profile.as_ref(),
        require_completion,
        session_id: &session_id,
        resume: false,
        exec,
    })
    .await;
    let _ = std::fs::remove_file(&path);
    let Some(refusal) = refusal else {
        return first;
    };
    if !scoped || allow.permission != GrokPermission::Restricted {
        return first;
    }
    let left = timeout.saturating_sub(started.elapsed());
    if left < Duration::from_secs(20) {
        return first;
    }
    // One follow-up in the same session. `--session-id` starts a new
    // conversation and grok 1.0.92 rejects it when the id already exists,
    // so the follow-up uses `--resume`. The request body is not repeated;
    // the refusal line comes from grok's own stderr.
    let follow_up = recovery_prompt(&refusal);
    let path2 = path.with_extension("recover.txt");
    if std::fs::write(&path2, &follow_up).is_err() {
        return first;
    }
    let (second, _) = grok_cli_file(GrokChild {
        bin,
        workdir: dir,
        prompt: &path2,
        prompt_body: &follow_up,
        max_turns: max_turns.min(RECOVERY_TURNS),
        timeout: left,
        scoped,
        allow,
        active_profile: active_profile.as_ref(),
        require_completion: false,
        session_id: &session_id,
        resume: true,
        exec,
    })
    .await;
    let _ = std::fs::remove_file(&path2);
    merge_recovery(first, second)
}

fn materialize_profile(profile: &mut ActiveProfile, workdir: &Path) -> Result<(), &'static str> {
    match profile.delivery {
        ProfileDelivery::CliFlags => Ok(()),
        ProfileDelivery::ConfigPath => {
            let toml = profile.merged.render_toml()?;
            let path = std::env::temp_dir().join(format!(
                "vault-doorbell-profile-{}-{}.toml",
                std::process::id(),
                now_nonce()
            ));
            std::fs::write(&path, toml).map_err(|_| "could not write permission profile config")?;
            profile.temp_config_path = Some(path);
            Ok(())
        }
        ProfileDelivery::WorkdirTrust => {
            let toml = profile.merged.render_toml()?;
            let grok_dir = workdir.join(".grok");
            std::fs::create_dir_all(&grok_dir)
                .map_err(|_| "could not create workdir .grok directory")?;
            std::fs::write(grok_dir.join("config.toml"), toml)
                .map_err(|_| "could not write workdir .grok/config.toml")?;
            Ok(())
        }
    }
}

/// Turn budget for the one follow-up after a refusal.
const RECOVERY_TURNS: u32 = 8;

fn recovery_prompt(refusal: &str) -> String {
    let line: String = refusal.chars().take(400).collect();
    format!(
        "The permission policy refused your last tool call and ended that turn:\n\n{line}\n\n\
         Do not retry it, and do not work around it with another tool, path or command. \
         If you are working from a vault task note, set its status to blocked and write \
         into its ## Result the step and the exact command that was refused, plus what \
         was already done. Then reply with a short summary and end with a final line:\n\
         DOORBELL_STATUS: blocked"
    )
}

/// The callback stays `Error` with reason `permission cancelled`. The
/// text of both turns goes into the result note.
fn merge_recovery(first: Ended, second: Ended) -> Ended {
    let first_text = match &first.result {
        Err(RunError::Partial { text, .. }) => text.clone(),
        _ => String::new(),
    };
    let second_text = match second.result {
        Ok(text) | Err(RunError::Partial { text, .. }) => text,
        Err(_) => String::new(),
    };
    if second_text.is_empty() {
        return first;
    }
    let text = if first_text.is_empty() {
        format!("(after a permission refusal)\n\n{second_text}")
    } else {
        format!("{first_text}\n\n(after a permission refusal)\n\n{second_text}")
    };
    Ended {
        result: Err(RunError::Partial {
            reason: "permission cancelled",
            text,
        }),
        grok_session: first.grok_session,
        permission_profile: first.permission_profile,
    }
}

fn new_session_id() -> Result<String, RunError> {
    let mut bytes = [0u8; 16];
    let mut file = std::fs::File::open("/dev/urandom")
        .map_err(|_| RunError::Failed("could not choose a grok session id"))?;
    std::io::Read::read_exact(&mut file, &mut bytes)
        .map_err(|_| RunError::Failed("could not choose a grok session id"))?;
    bytes[6] = (bytes[6] & 0x0f) | 0x40;
    bytes[8] = (bytes[8] & 0x3f) | 0x80;
    Ok(format!(
        "{:02x}{:02x}{:02x}{:02x}-{:02x}{:02x}-{:02x}{:02x}-{:02x}{:02x}-{:02x}{:02x}{:02x}{:02x}{:02x}{:02x}",
        bytes[0], bytes[1], bytes[2], bytes[3],
        bytes[4], bytes[5],
        bytes[6], bytes[7],
        bytes[8], bytes[9],
        bytes[10], bytes[11], bytes[12], bytes[13], bytes[14], bytes[15],
    ))
}

/// `grok` arguments for one run. The prompt is always passed by file,
/// never as an argument, so it does not show up in `ps`.
///
/// `stream_json` is true in production (`--output-format stream-json`). `plain` is
/// the only other format, and only when the host set that output mode.
#[allow(clippy::too_many_arguments)]
fn grok_argv(
    workdir: &Path,
    prompt: &Path,
    max_turns: u32,
    session_id: &str,
    scoped: bool,
    allow: GrokAllow<'_>,
    active_profile: Option<&ActiveProfile>,
    resume: bool,
    stream_json: bool,
) -> Vec<String> {
    let output_format = if stream_json { "stream-json" } else { "plain" };
    let mut args = vec![
        "--cwd".into(),
        workdir.display().to_string(),
        "--output-format".into(),
        output_format.into(),
        "--no-alt-screen".into(),
        "--permission-mode".into(),
        match (scoped, allow.permission) {
            // `dontAsk` denies what would need a prompt. `default` asks,
            // and a run with no one to answer must never wait on that.
            (false, _) => "dontAsk",
            (true, GrokPermission::Restricted) => "dontAsk",
            (true, GrokPermission::Full) => "bypassPermissions",
        }
        .into(),
        "--no-memory".into(),
        if resume { "--resume" } else { "--session-id" }.into(),
        session_id.into(),
        "--max-turns".into(),
        max_turns.max(1).to_string(),
    ];
    if scoped && allow.permission == GrokPermission::Restricted {
        match active_profile {
            Some(profile) => match profile.delivery {
                ProfileDelivery::CliFlags => {
                    for rule in &profile.merged.allow {
                        args.push("--allow".into());
                        args.push(rule.clone());
                    }
                    for rule in &profile.merged.deny {
                        args.push("--deny".into());
                        args.push(rule.clone());
                    }
                }
                ProfileDelivery::ConfigPath => {
                    // Rules are passed via GROK_CONFIG_PATH env var on the child.
                }
                ProfileDelivery::WorkdirTrust => {
                    // Rules are materialized in <workdir>/.grok/config.toml.
                    args.push("--trust".into());
                }
            },
            None => {
                for rule in approved_allow_rules(allow.dirs, allow.rules) {
                    args.push("--allow".into());
                    args.push(rule);
                }
            }
        }
    }
    args.push("--prompt-file".into());
    args.push(prompt.display().to_string());
    args
}

/// `git*` matches `git -C ...`. `git *` does not, on grok 1.0.92.
fn approved_allow_rules(dirs: &[String], extra: &[String]) -> Vec<String> {
    let mut rules = vec![
        "Bash(git*)".into(),
        "Bash(cargo*)".into(),
        "Bash(systemctl --user status vault-events-agent)".into(),
        "Bash(systemctl --user restart vault-events-agent)".into(),
    ];
    for dir in dirs {
        let dir = dir.trim_end_matches('/');
        rules.push(format!("Edit({dir}/**)"));
        rules.push(format!("Write({dir}/**)"));
    }
    rules.extend_from_slice(extra);
    rules
}

fn now_nonce() -> u64 {
    use std::sync::atomic::{AtomicU64, Ordering};
    static N: AtomicU64 = AtomicU64::new(0);
    N.fetch_add(1, Ordering::Relaxed)
}

#[derive(Clone, Copy)]
struct GrokAllow<'a> {
    dirs: &'a [String],
    rules: &'a [String],
    permission: GrokPermission,
    profile: Option<&'a ProfileConfig>,
}

struct GrokChild<'a> {
    bin: &'a str,
    workdir: &'a Path,
    prompt: &'a Path,
    prompt_body: &'a str,
    max_turns: u32,
    timeout: Duration,
    scoped: bool,
    allow: GrokAllow<'a>,
    active_profile: Option<&'a ActiveProfile>,
    require_completion: bool,
    session_id: &'a str,
    /// Second call after a refusal. Uses `--resume` instead of `--session-id`.
    resume: bool,
    exec: GrokExec,
}

/// Held for the whole of one grok job (all of its children).
static GROK_RUN: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

async fn lock_grok() -> tokio::sync::MutexGuard<'static, ()> {
    if let Ok(guard) = GROK_RUN.try_lock() {
        return guard;
    }
    let waited = std::time::Instant::now();
    let guard = GROK_RUN.lock().await;
    tracing::info!(
        waited_ms = waited.elapsed().as_millis() as u64,
        "grok: waited for another grok run in this process to end"
    );
    guard
}

/// Also returns grok's refusal line when a tool call was refused.
async fn grok_cli_file(child_spec: GrokChild<'_>) -> (Ended, Option<String>) {
    let mut refusal = None;
    let ended = grok_cli_run(child_spec, &mut refusal).await;
    (ended, refusal)
}

async fn grok_cli_run(child_spec: GrokChild<'_>, refusal: &mut Option<String>) -> Ended {
    let GrokChild {
        bin,
        workdir,
        prompt,
        prompt_body,
        max_turns,
        timeout,
        scoped,
        allow,
        active_profile,
        require_completion,
        session_id,
        resume,
        exec,
    } = child_spec;
    let profile_name = active_profile.map(|p| p.merged.name.clone());
    let args = grok_argv(
        workdir,
        prompt,
        max_turns,
        session_id,
        scoped,
        allow,
        active_profile,
        resume,
        exec.stream_json,
    );
    let mut command = tokio::process::Command::new(bin);
    command
        .current_dir(workdir)
        .args(&args)
        .env("TERM", "dumb")
        .env("NO_COLOR", "1")
        // The worker's own log level (RUST_LOG=info) must not reach grok:
        // at info grok logs whole requests to stderr, megabytes of it.
        .env_remove("RUST_LOG")
        // Never inherit an ambient GROK_CONFIG_PATH into unapproved or
        // non-ConfigPath runs.
        .env_remove("GROK_CONFIG_PATH")
        .stdin(std::process::Stdio::null())
        .stdout(std::process::Stdio::piped())
        .stderr(std::process::Stdio::piped())
        .kill_on_drop(true);
    if scoped && allow.permission == GrokPermission::Restricted {
        if let Some(config_path) = active_profile.and_then(|p| p.temp_config_path.as_ref()) {
            command.env("GROK_CONFIG_PATH", config_path);
        }
    }
    detach_from_terminal(&mut command);
    let mut child = match command.spawn() {
        Ok(child) => child,
        Err(_) => {
            return Ended {
                result: Err(RunError::Failed("could not start grok")),
                grok_session: None,
                permission_profile: profile_name,
            };
        }
    };
    let sid = || Some(session_id.to_string());
    let mut stdout = match child.stdout.take() {
        Some(stdout) => stdout,
        None => {
            kill_child(&mut child).await;
            return Ended {
                result: Err(RunError::Failed("could not read grok output")),
                grok_session: sid(),
                permission_profile: profile_name,
            };
        }
    };
    // stderr is read to its end, concurrently with stdout, whatever its
    // size. Only a bounded tail is kept.
    let mut stderr = child.stderr.take();
    let err_shared: Arc<std::sync::Mutex<StderrTail>> =
        Arc::new(std::sync::Mutex::new(StderrTail::default()));
    let err_sink = Arc::clone(&err_shared);
    let drain = tokio::spawn(async move {
        if let Some(err) = stderr.as_mut() {
            let mut sink = [0u8; 8192];
            loop {
                match AsyncReadExt::read(err, &mut sink).await {
                    Ok(0) | Err(_) => break,
                    Ok(n) => err_sink
                        .lock()
                        .unwrap_or_else(|e| e.into_inner())
                        .feed(&sink[..n]),
                }
            }
        }
    });
    let mut out = StreamOut::new(exec.stream_json);
    let mut tmp = [0u8; 8192];
    let deadline = tokio::time::sleep(timeout);
    tokio::pin!(deadline);
    // Set once grok has written its `result` line.
    let mut finish_at: Option<tokio::time::Instant> = None;
    let mut stdout_open = true;
    let mut search_roots: Vec<&Path> = allow.dirs.iter().map(Path::new).collect();
    search_roots.push(workdir);
    let status = loop {
        tokio::select! {
            () = &mut deadline => {
                drain.abort();
                kill_child(&mut child).await;
                return timed_out(&out.text(), &err_shared, session_id, profile_name);
            }
            () = async {
                match finish_at {
                    Some(at) => tokio::time::sleep_until(at).await,
                    None => std::future::pending().await,
                }
            } => {
                // grok said the run is finished and did not exit in the
                // grace period. Take its answer and end the process group.
                let success = out.result.as_ref().is_some_and(|r| r.success);
                tracing::warn!(
                    session = session_id,
                    grace_ms = exec.finish_grace.as_millis() as u64,
                    "grok wrote its result line and did not exit; finishing the run"
                );
                drain.abort();
                kill_child(&mut child).await;
                let mut tail = err_shared.lock().unwrap_or_else(|e| e.into_inner());
                *refusal = tail.refusal();
                let decision = tail.decision_text();
                drop(tail);
                let text = out.text();
                let completion = detect_completion_status(&text, prompt_body, &search_roots);
                return finish_grok(
                    success,
                    text,
                    &decision,
                    session_id,
                    completion,
                    require_completion,
                    profile_name,
                );
            }
            read = stdout.read(&mut tmp), if stdout_open => {
                match read {
                    Ok(0) => {
                        stdout_open = false;
                        out.finish();
                    }
                    Ok(n) => {
                        let just_finished = out.feed(&tmp[..n]);
                        if out.too_large {
                            drain.abort();
                            kill_child(&mut child).await;
                            return Ended {
                                result: Err(RunError::Failed("grok output is too large")),
                                grok_session: sid(),
                                permission_profile: profile_name,
                            };
                        }
                        if just_finished {
                            finish_at = Some(tokio::time::Instant::now() + exec.finish_grace);
                        }
                    }
                    Err(_) => {
                        drain.abort();
                        kill_child(&mut child).await;
                        return Ended {
                            result: Err(RunError::Failed("could not read grok output")),
                            grok_session: sid(),
                            permission_profile: profile_name,
                        };
                    }
                }
            }
            status = child.wait(), if !stdout_open => {
                match status {
                    Ok(status) => break status,
                    Err(_) => {
                        drain.abort();
                        return Ended {
                            result: Err(RunError::Failed("could not wait for grok")),
                            grok_session: sid(),
                            permission_profile: profile_name,
                        };
                    }
                }
            }
        }
    };
    let _ = drain.await;
    let mut tail = err_shared.lock().unwrap_or_else(|e| e.into_inner());
    *refusal = tail.refusal();
    let decision = tail.decision_text();
    drop(tail);
    let text = out.text();
    let completion = detect_completion_status(&text, prompt_body, &search_roots);
    finish_grok(
        status.success(),
        text,
        &decision,
        session_id,
        completion,
        require_completion,
        profile_name,
    )
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum CompletionStatus {
    Done,
    Blocked,
    Missing,
}

fn detect_completion_status(
    text: &str,
    prompt_body: &str,
    search_roots: &[&Path],
) -> CompletionStatus {
    if let Some(last) = text.lines().rev().find(|l| !l.trim().is_empty()) {
        if let Some(rest) = last.trim().strip_prefix("DOORBELL_STATUS:") {
            match rest.trim().to_ascii_lowercase().as_str() {
                "done" => return CompletionStatus::Done,
                "blocked" => return CompletionStatus::Blocked,
                _ => {}
            }
        }
    }
    for token in prompt_body.split_whitespace() {
        let cleaned = token.trim_matches(|c: char| {
            matches!(
                c,
                '`' | '"' | '\'' | '(' | ')' | '[' | ']' | '<' | '>' | ',' | ';' | ':'
            )
        });
        if !cleaned.ends_with(".md") || cleaned.contains("..") {
            continue;
        }
        let candidate = Path::new(cleaned);
        let resolved = if candidate.is_absolute() {
            candidate.is_file().then(|| candidate.to_path_buf())
        } else {
            search_roots
                .iter()
                .map(|root| root.join(candidate))
                .find(|p| p.is_file())
        };
        let Some(path) = resolved else {
            continue;
        };
        let Ok(content) = std::fs::read_to_string(&path) else {
            continue;
        };
        let Some(fm) = crate::notes::frontmatter(&content) else {
            continue;
        };
        let Some(status) = fm.get("status").and_then(Value::as_str) else {
            continue;
        };
        match status.trim().to_ascii_lowercase().as_str() {
            "done" => return CompletionStatus::Done,
            "blocked" => return CompletionStatus::Blocked,
            _ => {}
        }
    }
    CompletionStatus::Missing
}

fn finish_grok(
    success: bool,
    text: String,
    stderr: &str,
    session_id: &str,
    completion: CompletionStatus,
    require_completion: bool,
    permission_profile: Option<String>,
) -> Ended {
    let grok_session = Some(session_id.to_string());
    if stderr.contains(HEADLESS_REFUSAL) {
        let result = if text.is_empty() {
            Err(RunError::Failed("permission cancelled"))
        } else {
            Err(RunError::Partial {
                reason: "permission cancelled",
                text,
            })
        };
        return Ended {
            result,
            grok_session,
            permission_profile,
        };
    }
    if !success {
        let tail = stderr_log_tail(stderr);
        if !tail.is_empty() {
            tracing::warn!(
                session = session_id,
                stderr_tail = %tail,
                "grok exited with an error"
            );
        }
    }
    let result = if success && completion == CompletionStatus::Blocked {
        if text.is_empty() {
            Err(RunError::Failed("blocked"))
        } else {
            Err(RunError::Partial {
                reason: "blocked",
                text,
            })
        }
    } else if success && require_completion && completion == CompletionStatus::Missing {
        if text.is_empty() {
            Err(RunError::Failed("grok returned no message"))
        } else {
            Err(RunError::Partial {
                reason: "no completion status",
                text,
            })
        }
    } else if success && !text.is_empty() {
        Ok(text)
    } else if !text.is_empty() {
        Err(RunError::Partial {
            reason: "grok exited with an error",
            text,
        })
    } else if success {
        Err(RunError::Failed("grok returned no message"))
    } else {
        Err(RunError::Failed("grok exited with an error"))
    };
    Ended {
        result,
        grok_session,
        permission_profile,
    }
}

/// SIGKILL the child and wait so it is not left running or as a zombie.
/// Own session: no controlling terminal, so grok cannot open /dev/tty to
/// ask anything, and the whole process group can be killed on a timeout.
#[cfg(unix)]
pub(crate) fn detach_from_terminal(command: &mut tokio::process::Command) {
    // SAFETY: `setsid` is async-signal-safe and runs between fork and exec.
    unsafe {
        command.pre_exec(|| {
            if libc::setsid() == -1 {
                return Err(std::io::Error::last_os_error());
            }
            Ok(())
        });
    }
}

#[cfg(not(unix))]
fn detach_from_terminal(_command: &mut tokio::process::Command) {}

fn stderr_log_tail(stderr: &str) -> String {
    let lines: Vec<&str> = stderr
        .lines()
        .map(str::trim)
        .filter(|line| !line.is_empty())
        .collect();
    let keep = lines.len().saturating_sub(6);
    let mut joined = lines[keep..].join(" | ");
    if joined.len() > 600 {
        joined.truncate(600);
    }
    joined
}

fn timed_out(
    text: &str,
    stderr: &Arc<std::sync::Mutex<StderrTail>>,
    session_id: &str,
    permission_profile: Option<String>,
) -> Ended {
    let (tail, total) = {
        let t = stderr.lock().unwrap_or_else(|e| e.into_inner());
        (t.tail_text(), t.total)
    };
    let tail = stderr_log_tail(&tail);
    tracing::warn!(
        session = session_id,
        stdout_bytes = text.len(),
        stderr_bytes = total,
        stderr_tail = %tail,
        "grok hit the deadline and was killed"
    );
    let text = text.trim().to_string();
    let result = if text.is_empty() {
        Err(RunError::Failed("timeout"))
    } else {
        Err(RunError::Partial {
            reason: "timeout",
            text,
        })
    };
    Ended {
        result,
        grok_session: Some(session_id.to_string()),
        permission_profile,
    }
}

async fn kill_child(child: &mut Child) {
    #[cfg(unix)]
    if let Some(pid) = child.id() {
        // The child is a session leader, so its pid is the group id.
        // SAFETY: plain syscall on a pid we spawned.
        unsafe {
            libc::killpg(pid as libc::pid_t, libc::SIGKILL);
        }
    }
    let _ = child.start_kill();
    let _ = tokio::time::timeout(Duration::from_secs(5), child.wait()).await;
}

fn loopback(base_url: &str) -> Result<(String, u16), RunError> {
    let rest = base_url
        .strip_prefix("http://")
        .ok_or(RunError::Failed("proxy URL must be http"))?;
    if rest.contains('/') {
        return Err(RunError::Failed("proxy URL must not include a path"));
    }
    let (host, port) = rest
        .rsplit_once(':')
        .ok_or(RunError::Failed("proxy URL needs a port"))?;
    if host != "127.0.0.1" && host != "localhost" {
        return Err(RunError::Failed("proxy URL must be loopback"));
    }
    let port: u16 = port
        .parse()
        .map_err(|_| RunError::Failed("proxy port is not a number"))?;
    Ok((host.to_string(), port))
}

fn split_http(text: &str) -> Result<(u16, &str), RunError> {
    let (head, body) = text
        .split_once("\r\n\r\n")
        .ok_or(RunError::Failed("chat proxy response is not HTTP"))?;
    let status_line = head.lines().next().unwrap_or("");
    let status: u16 = status_line
        .split_whitespace()
        .nth(1)
        .and_then(|s| s.parse().ok())
        .ok_or(RunError::Failed("chat proxy status line is unreadable"))?;
    Ok((status, body))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn proxy_url_stays_on_loopback() {
        assert!(loopback("http://127.0.0.1:8082").is_ok());
        assert!(loopback("http://localhost:8082").is_ok());
        assert!(loopback("https://127.0.0.1:8082").is_err());
        assert!(loopback("http://example.com:8082").is_err());
        assert!(loopback("http://127.0.0.1:8082/v1").is_err());
    }

    #[test]
    fn splits_a_chat_response() {
        let raw = "HTTP/1.1 200 OK\r\nContent-Length: 2\r\n\r\n{}";
        let (status, body) = split_http(raw).unwrap();
        assert_eq!(status, 200);
        assert_eq!(body, "{}");
    }

    fn trusted() -> Vec<String> {
        vec!["koder".into()]
    }

    #[test]
    fn turn_budget_follows_approval_trust_and_the_request() {
        let trusted = trusted();
        assert_eq!(grok_turns(None, "koder", None, 30, &trusted), 1);
        assert_eq!(grok_turns(Some(false), "koder", None, 30, &trusted), 1);
        assert_eq!(grok_turns(Some(true), "koder", None, 30, &trusted), 30);
        assert_eq!(grok_turns(Some(true), "grok-bot", None, 30, &trusted), 1);
        assert_eq!(grok_turns(Some(true), "koder", Some(4), 30, &trusted), 4);
        assert_eq!(grok_turns(Some(true), "koder", Some(90), 30, &trusted), 30);
        assert_eq!(grok_turns(None, "koder", Some(4), 30, &trusted), 1);
        assert_eq!(grok_turns(Some(true), "koder", Some(0), 30, &trusted), 30);
    }

    fn script(dir: &Path, name: &str, body: &str) -> std::path::PathBuf {
        let path = dir.join(name);
        std::fs::write(&path, body).unwrap();
        use std::os::unix::fs::PermissionsExt;
        std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o755)).unwrap();
        path
    }

    #[tokio::test]
    async fn grok_reads_the_prompt_file_and_not_argv() {
        let dir = tempfile::tempdir().unwrap();
        let log = dir.path().join("args.txt");
        let bin = script(
            dir.path(),
            "fake-grok",
            &format!(
                "#!/bin/sh\nprintf '%s\\n' \"$@\" > '{}'\nprev=\nfile=\nfor a in \"$@\"; do\n  if [ \"$prev\" = \"--prompt-file\" ]; then file=$a; fi\n  prev=$a\ndone\nprintf '%s' \" $* \" | grep -q ' --permission-mode dontAsk ' || exit 2\nprintf '%s' \" $* \" | grep -q ' --always-approve ' && exit 3\nprintf '%s' \" $* \" | grep -q ' bypassPermissions ' && exit 4\ncat \"$file\"\nexit 0\n",
                log.display()
            ),
        );
        let work = dir.path().join("work");
        std::fs::create_dir(&work).unwrap();
        let runner = Runner::GrokCli {
            bin: bin.to_string_lossy().into_owned(),
            workdir: work.to_string_lossy().into_owned(),
            max_turns_approved: 30,
            trusted_senders: trusted(),
            allow_dirs: Vec::new(),
            allow_rules: vec!["Bash(timedatectl*)".into()],
            permission: GrokPermission::Restricted,
            exec: GrokExec::default(),
            profile: None,
        };
        let ended = runner
            .run_job(
                "Who is Simon?",
                Duration::from_secs(10),
                TurnContext {
                    approved: None,
                    from: "koder",
                    max_turns: Some(12),
                },
            )
            .await;
        assert_eq!(ended.result.unwrap(), "Who is Simon?");
        let session = ended.grok_session.expect("session id");
        let args = std::fs::read_to_string(&log).unwrap();
        assert!(args.contains("--permission-mode\ndontAsk\n"), "{args}");
        assert!(args.contains("--max-turns\n1\n"), "{args}");
        assert!(args.contains("--no-memory\n"), "{args}");
        assert!(args.contains("--prompt-file\n"), "{args}");
        assert!(
            args.contains(&format!("--session-id\n{session}\n")),
            "{args}"
        );
        assert!(!args.contains("--allow\n"), "{args}");
        assert!(!args.contains("--add-dir\n"), "{args}");
        assert!(!args.contains("timedatectl"), "{args}");
        assert!(!args.contains("Who is Simon?"), "{args}");
        assert!(!args.contains("--always-approve"), "{args}");
        let mut prev = "";
        let mut prompt = None;
        for line in args.lines() {
            if prev == "--prompt-file" {
                prompt = Some(line.to_string());
            }
            prev = line;
        }
        let prompt = prompt.expect("prompt file arg");
        assert!(!Path::new(&prompt).exists(), "prompt file removed");
    }

    #[tokio::test]
    async fn approved_trusted_sender_gets_the_config_budget() {
        let dir = tempfile::tempdir().unwrap();
        let log = dir.path().join("args.txt");
        let bin = script(
            dir.path(),
            "fake-grok",
            &format!(
                "#!/bin/sh\nprintf '%s\\n' \"$@\" > '{}'\nexit 0\necho ok\n",
                log.display()
            ),
        );
        let work = dir.path().join("work");
        std::fs::create_dir(&work).unwrap();
        // The script exits 0 before echoing, so the runner sees an empty
        // success. The argv file is what this test checks.
        let repo = dir.path().join("repo");
        let vault = dir.path().join("vault");
        std::fs::create_dir(&repo).unwrap();
        std::fs::create_dir(&vault).unwrap();
        let runner = Runner::GrokCli {
            bin: bin.to_string_lossy().into_owned(),
            workdir: work.to_string_lossy().into_owned(),
            max_turns_approved: 30,
            trusted_senders: trusted(),
            allow_dirs: vec![repo.display().to_string(), vault.display().to_string()],
            allow_rules: vec![
                "Bash(timedatectl*)".into(),
                "Read(/home/pawel/models/**)".into(),
            ],
            permission: GrokPermission::Restricted,
            exec: GrokExec::default(),
            profile: None,
        };
        let ended = runner
            .run_job(
                "ping",
                Duration::from_secs(10),
                TurnContext {
                    approved: Some(true),
                    from: "koder",
                    max_turns: None,
                },
            )
            .await;
        assert_eq!(
            ended.result.unwrap_err(),
            RunError::Failed("grok returned no message")
        );
        let session = ended.grok_session.expect("session id");
        let args = std::fs::read_to_string(&log).unwrap();
        assert!(args.contains("--max-turns\n30\n"), "{args}");
        assert!(args.contains("--permission-mode\ndontAsk\n"), "{args}");
        assert!(
            args.contains(&format!("--session-id\n{session}\n")),
            "{args}"
        );
        assert!(args.contains("--allow\nBash(git*)\n"), "{args}");
        assert!(args.contains("--allow\nBash(cargo*)\n"), "{args}");
        assert!(!args.contains("Bash(git *)"), "{args}");
        assert!(!args.contains("Bash(cargo *)"), "{args}");
        assert!(
            args.contains("--allow\nBash(systemctl --user status vault-events-agent)\n"),
            "{args}"
        );
        assert!(
            args.contains("--allow\nBash(systemctl --user restart vault-events-agent)\n"),
            "{args}"
        );
        assert!(args.contains("--allow\nBash(timedatectl*)\n"), "{args}");
        assert!(
            args.contains("--allow\nRead(/home/pawel/models/**)\n"),
            "{args}"
        );
        assert!(!args.contains("--add-dir\n"), "{args}");
        assert!(
            args.contains(&format!("--allow\nEdit({}/**)\n", repo.display())),
            "{args}"
        );
        assert!(
            args.contains(&format!("--allow\nWrite({}/**)\n", vault.display())),
            "{args}"
        );
        assert!(!args.contains("--always-approve"), "{args}");
        assert!(!args.contains("bypassPermissions"), "{args}");
    }

    #[tokio::test]
    async fn headless_permission_cancel_is_an_error() {
        let dir = tempfile::tempdir().unwrap();
        let work = dir.path().join("work");
        std::fs::create_dir(&work).unwrap();
        let bin = script(
            dir.path(),
            "cancel",
            "#!/bin/sh\necho 'I will sync the vault first'\necho 'permission required: Execute find was not run, as a headless run cannot ask for approval' >&2\nexit 0\n",
        );
        let ended = grok_cli(
            bin.to_str().unwrap(),
            work.to_str().unwrap(),
            "ping",
            30,
            Duration::from_secs(10),
            false,
            GrokAllow {
                dirs: &[],
                rules: &[],
                permission: GrokPermission::Restricted,
                profile: None,
            },
            GrokExec::default(),
        )
        .await;
        assert_eq!(
            ended.result.unwrap_err(),
            RunError::Partial {
                reason: "permission cancelled",
                text: "I will sync the vault first".into(),
            }
        );
        assert!(ended.grok_session.is_some());
    }

    #[tokio::test]
    async fn grok_partial_and_empty_are_errors() {
        let dir = tempfile::tempdir().unwrap();
        let work = dir.path().join("work");
        std::fs::create_dir(&work).unwrap();
        let partial = script(
            dir.path(),
            "partial",
            "#!/bin/sh\necho 'partial answer'\nexit 1\n",
        );
        let err = grok_cli(
            partial.to_str().unwrap(),
            work.to_str().unwrap(),
            "ping",
            1,
            Duration::from_secs(10),
            false,
            GrokAllow {
                dirs: &[],
                rules: &[],
                permission: GrokPermission::Restricted,
                profile: None,
            },
            GrokExec::default(),
        )
        .await
        .result
        .unwrap_err();
        assert_eq!(
            err,
            RunError::Partial {
                reason: "grok exited with an error",
                text: "partial answer".into(),
            }
        );
        let empty = script(dir.path(), "empty", "#!/bin/sh\nexit 0\n");
        let err = grok_cli(
            empty.to_str().unwrap(),
            work.to_str().unwrap(),
            "ping",
            1,
            Duration::from_secs(10),
            false,
            GrokAllow {
                dirs: &[],
                rules: &[],
                permission: GrokPermission::Restricted,
                profile: None,
            },
            GrokExec::default(),
        )
        .await
        .result
        .unwrap_err();
        assert_eq!(err, RunError::Failed("grok returned no message"));
        let missing = grok_cli(
            "/no/such/vault-doorbell-grok",
            work.to_str().unwrap(),
            "ping",
            1,
            Duration::from_secs(10),
            false,
            GrokAllow {
                dirs: &[],
                rules: &[],
                permission: GrokPermission::Restricted,
                profile: None,
            },
            GrokExec::default(),
        )
        .await
        .result
        .unwrap_err();
        assert_eq!(missing, RunError::Failed("could not start grok"));
        let bad = grok_cli(
            "/bin/true",
            "/no/such/grok-workdir",
            "ping",
            1,
            Duration::from_secs(10),
            false,
            GrokAllow {
                dirs: &[],
                rules: &[],
                permission: GrokPermission::Restricted,
                profile: None,
            },
            GrokExec::default(),
        )
        .await
        .result
        .unwrap_err();
        assert_eq!(bad, RunError::Failed("grok workdir is not a directory"));
    }

    #[tokio::test]
    async fn grok_timeout_kills_the_child() {
        let dir = tempfile::tempdir().unwrap();
        let work = dir.path().join("work");
        std::fs::create_dir(&work).unwrap();
        let pidfile = dir.path().join("pid");
        let bin = script(
            dir.path(),
            "sleeper",
            &format!(
                "#!/bin/sh\necho $$ > '{}'\nexec sleep 60\n",
                pidfile.display()
            ),
        );
        let runner = Runner::GrokCli {
            bin: bin.to_string_lossy().into_owned(),
            workdir: work.to_string_lossy().into_owned(),
            max_turns_approved: 30,
            trusted_senders: trusted(),
            allow_dirs: Vec::new(),
            allow_rules: Vec::new(),
            permission: GrokPermission::Restricted,
            exec: GrokExec::default(),
            profile: None,
        };
        let err = runner
            .run("ping", Duration::from_millis(500))
            .await
            .result
            .unwrap_err();
        assert_eq!(err, RunError::Failed("timeout"));
        let pid = std::fs::read_to_string(&pidfile)
            .expect("child wrote its pid")
            .trim()
            .parse::<u32>()
            .unwrap();
        assert!(
            !Path::new(&format!("/proc/{pid}")).exists(),
            "child {pid} still running"
        );
    }

    fn logging_grok(dir: &Path, log: &Path) -> std::path::PathBuf {
        // Appends one block per call: the argv, then the prompt file text.
        // The first call refuses a command; later calls answer normally.
        script(
            dir,
            "fake-grok",
            &format!(
                "#!/bin/sh\nprev=\nfile=\nfor a in \"$@\"; do\n  if [ \"$prev\" = \"--prompt-file\" ]; then file=$a; fi\n  prev=$a\ndone\n{{ echo '=== call'; printf '%s\\n' \"$@\"; echo '--- prompt'; cat \"$file\"; echo; }} >> '{log}'\nif [ ! -f '{log}.seen' ]; then\n  : > '{log}.seen'\n  echo 'Step 3: backing up the binary'\n  echo 'permission required: Execute cp -p /a /b was not run, as a headless run cannot ask for approval' >&2\n  exit 0\nfi\necho 'Marked the note blocked at step 3'\nexit 0\n",
                log = log.display()
            ),
        )
    }

    fn grok_runner(bin: &Path, work: &Path, permission: GrokPermission) -> Runner {
        Runner::GrokCli {
            bin: bin.to_string_lossy().into_owned(),
            workdir: work.to_string_lossy().into_owned(),
            max_turns_approved: 30,
            trusted_senders: trusted(),
            allow_dirs: vec!["/home/pawel/Obsidian/Vault".into()],
            allow_rules: vec!["Bash(timedatectl*)".into()],
            permission,
            exec: GrokExec::default(),
            profile: None,
        }
    }

    fn calls(log: &Path) -> Vec<String> {
        std::fs::read_to_string(log)
            .unwrap_or_default()
            .split("=== call\n")
            .filter(|c| !c.is_empty())
            .map(str::to_string)
            .collect()
    }

    fn restricted_runner(bin: &Path, work: &Path) -> Runner {
        Runner::GrokCli {
            bin: bin.to_string_lossy().into_owned(),
            workdir: work.to_string_lossy().into_owned(),
            max_turns_approved: 30,
            trusted_senders: trusted(),
            allow_dirs: Vec::new(),
            allow_rules: Vec::new(),
            permission: GrokPermission::Restricted,
            exec: GrokExec::default(),
            profile: None,
        }
    }

    /// A one-turn, unapproved job can never sit on a prompt: its own
    /// session (no /dev/tty), stdin at EOF, `dontAsk`, and no allow rules.
    #[cfg(target_os = "linux")]
    #[tokio::test]
    async fn unapproved_run_has_no_terminal_and_never_asks() {
        let dir = tempfile::tempdir().unwrap();
        let work = dir.path().join("work");
        std::fs::create_dir(&work).unwrap();
        let log = dir.path().join("env.txt");
        let bin = script(
            dir.path(),
            "fake-grok",
            &format!(
                "#!/bin/sh\n\
                 sid=$(awk '{{print $6}}' /proc/self/stat)\n\
                 if read -r line; then echo \"stdin had data\"; exit 5; fi\n\
                 {{ echo \"leader=$([ \"$sid\" = \"$$\" ] && echo yes || echo no)\"; echo \"term=$TERM\"; printf '%s\\n' \"$@\"; }} > '{}'\n\
                 echo pong\n",
                log.display()
            ),
        );
        let ended = restricted_runner(&bin, &work)
            .run_job(
                "say pong",
                Duration::from_secs(10),
                TurnContext {
                    approved: Some(false),
                    from: "koder",
                    max_turns: None,
                },
            )
            .await;
        assert_eq!(ended.result.unwrap(), "pong");
        let seen = std::fs::read_to_string(&log).unwrap();
        assert!(seen.contains("leader=yes"), "{seen}");
        assert!(seen.contains("term=dumb"), "{seen}");
        assert!(seen.contains("--permission-mode\ndontAsk\n"), "{seen}");
        assert!(seen.contains("--max-turns\n1\n"), "{seen}");
        assert!(!seen.contains("--allow\n"), "{seen}");
        assert!(!seen.contains("bypassPermissions"), "{seen}");
        assert!(!seen.contains("--always-approve"), "{seen}");
    }

    /// A grok that prints, then hangs (and leaves a child holding the
    /// pipes) is killed with its whole group at the deadline. Whatever it
    /// printed comes back with reason `timeout`.
    #[cfg(target_os = "linux")]
    #[tokio::test]
    async fn timeout_kills_the_group_and_keeps_the_partial_output() {
        let dir = tempfile::tempdir().unwrap();
        let work = dir.path().join("work");
        std::fs::create_dir(&work).unwrap();
        let pidfile = dir.path().join("child.pid");
        let bin = script(
            dir.path(),
            "fake-grok",
            &format!(
                "#!/bin/sh\necho 'half an answer'\nsleep 60 &\necho $! > '{}'\nwait\n",
                pidfile.display()
            ),
        );
        let started = std::time::Instant::now();
        let ended = restricted_runner(&bin, &work)
            .run_job(
                "hang",
                Duration::from_secs(2),
                TurnContext {
                    approved: None,
                    from: "koder",
                    max_turns: None,
                },
            )
            .await;
        assert!(started.elapsed() < Duration::from_secs(20));
        assert_eq!(
            ended.result.unwrap_err(),
            RunError::Partial {
                reason: "timeout",
                text: "half an answer".into()
            }
        );
        assert!(ended.grok_session.is_some());
        let pid: i32 = std::fs::read_to_string(&pidfile)
            .unwrap()
            .trim()
            .parse()
            .unwrap();
        // The grandchild is gone (or a zombie awaiting reaping by init).
        std::thread::sleep(Duration::from_millis(300));
        let state = std::fs::read_to_string(format!("/proc/{pid}/stat")).unwrap_or_default();
        assert!(
            state.is_empty() || state.split(") ").nth(1).is_some_and(|r| r.starts_with('Z')),
            "grandchild survived: {state}"
        );
    }

    /// With nothing printed, a timeout stays a plain `timeout` failure.
    #[tokio::test]
    async fn timeout_with_no_output_is_a_plain_failure() {
        let dir = tempfile::tempdir().unwrap();
        let work = dir.path().join("work");
        std::fs::create_dir(&work).unwrap();
        let bin = script(dir.path(), "fake-grok", "#!/bin/sh\nexec sleep 60\n");
        let ended = restricted_runner(&bin, &work)
            .run_job(
                "hang",
                Duration::from_secs(1),
                TurnContext {
                    approved: None,
                    from: "koder",
                    max_turns: None,
                },
            )
            .await;
        assert_eq!(ended.result.unwrap_err(), RunError::Failed("timeout"));
    }

    #[tokio::test]
    async fn full_mode_bypasses_only_for_approved_trusted_runs() {
        let dir = tempfile::tempdir().unwrap();
        let work = dir.path().join("work");
        std::fs::create_dir(&work).unwrap();
        let log = dir.path().join("args.txt");
        let bin = script(
            dir.path(),
            "fake-grok",
            &format!(
                "#!/bin/sh\n{{ echo '=== call'; printf '%s\\n' \"$@\"; }} >> '{}'\necho done\nexit 0\n",
                log.display()
            ),
        );
        let runner = grok_runner(&bin, &work, GrokPermission::Full);
        let cases: [(Option<bool>, &str); 3] = [
            (Some(true), "koder"),
            (None, "koder"),
            (Some(true), "grok-bot"),
        ];
        for (approved, from) in cases {
            let ended = runner
                .run_job(
                    "ping",
                    Duration::from_secs(10),
                    TurnContext {
                        approved,
                        from,
                        max_turns: None,
                    },
                )
                .await;
            assert_eq!(ended.result.unwrap(), "done");
        }
        let calls = calls(&log);
        assert_eq!(calls.len(), 3);
        let full = &calls[0];
        assert!(
            full.contains("--permission-mode\nbypassPermissions\n"),
            "{full}"
        );
        assert!(full.contains("--max-turns\n30\n"), "{full}");
        assert!(!full.contains("--allow\n"), "{full}");
        assert!(!full.contains("dontAsk"), "{full}");
        for other in &calls[1..] {
            assert!(other.contains("--permission-mode\ndontAsk\n"), "{other}");
            assert!(other.contains("--max-turns\n1\n"), "{other}");
            assert!(!other.contains("--allow\n"), "{other}");
            assert!(!other.contains("bypassPermissions"), "{other}");
        }
    }

    #[tokio::test]
    async fn restricted_refusal_is_resumed_once_in_the_same_session() {
        let dir = tempfile::tempdir().unwrap();
        let work = dir.path().join("work");
        std::fs::create_dir(&work).unwrap();
        let log = dir.path().join("calls.txt");
        let bin = logging_grok(dir.path(), &log);
        let runner = grok_runner(&bin, &work, GrokPermission::Restricted);
        let ended = runner
            .run_job(
                "Run the deploy note",
                Duration::from_secs(60),
                TurnContext {
                    approved: Some(true),
                    from: "koder",
                    max_turns: None,
                },
            )
            .await;
        let session = ended.grok_session.clone().expect("session id");
        match ended.result.unwrap_err() {
            RunError::Partial { reason, text } => {
                assert_eq!(reason, "permission cancelled");
                assert!(text.starts_with("Step 3: backing up the binary"), "{text}");
                assert!(text.contains("(after a permission refusal)"), "{text}");
                assert!(
                    text.ends_with("Marked the note blocked at step 3"),
                    "{text}"
                );
            }
            other => panic!("unexpected {other:?}"),
        }
        let calls = calls(&log);
        assert_eq!(calls.len(), 2, "{calls:?}");
        for call in &calls {
            assert!(call.contains("--permission-mode\ndontAsk\n"), "{call}");
            assert!(call.contains("--allow\nBash(timedatectl*)\n"), "{call}");
        }
        assert!(
            calls[0].contains(&format!("--session-id\n{session}\n")),
            "{}",
            calls[0]
        );
        assert!(!calls[0].contains("--resume\n"), "{}", calls[0]);
        assert!(calls[0].contains("--max-turns\n30\n"));
        assert!(calls[0].contains("Run the deploy note"));
        let second = &calls[1];
        assert!(
            second.contains(&format!("--resume\n{session}\n")),
            "{second}"
        );
        assert!(!second.contains("--session-id\n"), "{second}");
        assert!(
            second.contains(&format!("--max-turns\n{RECOVERY_TURNS}\n")),
            "{second}"
        );
        assert!(!second.contains("Run the deploy note"), "{second}");
        assert!(
            second.contains("Execute cp -p /a /b was not run"),
            "{second}"
        );
        assert!(second.contains("set its status to blocked"), "{second}");
    }

    #[tokio::test]
    async fn unapproved_refusal_is_not_resumed() {
        let dir = tempfile::tempdir().unwrap();
        let work = dir.path().join("work");
        std::fs::create_dir(&work).unwrap();
        let log = dir.path().join("calls.txt");
        let bin = logging_grok(dir.path(), &log);
        let runner = grok_runner(&bin, &work, GrokPermission::Restricted);
        let ended = runner
            .run_job(
                "ping",
                Duration::from_secs(30),
                TurnContext {
                    approved: None,
                    from: "koder",
                    max_turns: None,
                },
            )
            .await;
        assert_eq!(
            ended.result.unwrap_err(),
            RunError::Partial {
                reason: "permission cancelled",
                text: "Step 3: backing up the binary".into(),
            }
        );
        assert_eq!(calls(&log).len(), 1);
    }

    #[test]
    fn permission_mode_values() {
        assert_eq!(GrokPermission::parse(""), Some(GrokPermission::Restricted));
        assert_eq!(
            GrokPermission::parse("restricted"),
            Some(GrokPermission::Restricted)
        );
        assert_eq!(GrokPermission::parse(" full "), Some(GrokPermission::Full));
        assert_eq!(GrokPermission::parse("Full"), None);
        assert_eq!(GrokPermission::parse("bypass"), None);
        assert_eq!(GrokPermission::default(), GrokPermission::Restricted);
    }

    fn run_ctx() -> TurnContext<'static> {
        TurnContext {
            approved: None,
            from: "koder",
            max_turns: None,
        }
    }

    fn exec_runner(bin: &Path, work: &Path, exec: GrokExec) -> Runner {
        let Runner::GrokCli {
            bin,
            workdir,
            max_turns_approved,
            trusted_senders,
            allow_dirs,
            allow_rules,
            permission,
            ..
        } = restricted_runner(bin, work)
        else {
            unreachable!()
        };
        Runner::GrokCli {
            bin,
            workdir,
            max_turns_approved,
            trusted_senders,
            allow_dirs,
            allow_rules,
            permission,
            exec,
            profile: None,
        }
    }

    fn plain() -> GrokExec {
        GrokExec {
            stream_json: false,
            finish_grace: Duration::from_secs(20),
        }
    }

    /// A child that writes far more than 64 KiB to stderr (grok does at
    /// RUST_LOG=info) must be able to finish and answer. The old drain
    /// stopped at 64 KiB and dropped the pipe, so the child's next write
    /// failed with EPIPE/SIGPIPE.
    #[cfg(target_os = "linux")]
    #[tokio::test]
    async fn stderr_larger_than_the_pipe_buffer_does_not_hang_the_child() {
        let dir = tempfile::tempdir().unwrap();
        let work = dir.path().join("work");
        std::fs::create_dir(&work).unwrap();
        let bin = script(
            dir.path(),
            "noisy",
            "#!/bin/sh\nhead -c 600000 /dev/zero | tr '\\0' x >&2\necho >&2\nhead -c 300000 /dev/zero | tr '\\0' y\necho\nhead -c 300000 /dev/zero | tr '\\0' z >&2\necho pong\n",
        );
        let started = std::time::Instant::now();
        let ended = exec_runner(&bin, &work, plain())
            .run_job("ping", Duration::from_secs(20), run_ctx())
            .await;
        assert!(
            started.elapsed() < Duration::from_secs(15),
            "child blocked on a full pipe"
        );
        let text = ended.result.expect("answer");
        assert!(text.ends_with("pong"), "{}", &text[text.len() - 20..]);
    }

    /// Same, in stream-json mode, with a refusal line buried after 500 KB.
    #[cfg(target_os = "linux")]
    #[tokio::test]
    async fn refusal_after_a_lot_of_stderr_is_still_found() {
        let dir = tempfile::tempdir().unwrap();
        let work = dir.path().join("work");
        std::fs::create_dir(&work).unwrap();
        let bin = script(
            dir.path(),
            "noisy-refusal",
            "#!/bin/sh\nhead -c 500000 /dev/zero | tr '\\0' x >&2\necho >&2\necho 'permission required: Execute ls was not run, as a headless run cannot ask for approval' >&2\necho 'half'\n",
        );
        let ended = restricted_runner(&bin, &work)
            .run_job("ping", Duration::from_secs(20), run_ctx())
            .await;
        assert_eq!(
            ended.result.unwrap_err(),
            RunError::Partial {
                reason: "permission cancelled",
                text: "half".into()
            }
        );
    }

    const PONG_STREAM: &str = concat!(
        "echo '{\"type\":\"system\",\"subtype\":\"init\"}'\n",
        "echo '{\"type\":\"assistant\",\"message\":{\"role\":\"assistant\",\"content\":[{\"type\":\"text\",\"text\":\"pong\"}]}}'\n",
    );

    /// grok wrote its `result` line and then did not exit (the S24 case):
    /// the run finishes after the grace and the process group is gone.
    #[cfg(target_os = "linux")]
    #[tokio::test]
    async fn result_line_without_exit_finishes_after_the_grace() {
        let dir = tempfile::tempdir().unwrap();
        let work = dir.path().join("work");
        std::fs::create_dir(&work).unwrap();
        let pidfile = dir.path().join("child.pid");
        let bin = script(
            dir.path(),
            "lingering",
            &format!(
                "#!/bin/sh\n{PONG_STREAM}echo '{{\"type\":\"result\",\"subtype\":\"success\",\"is_error\":false,\"result\":\"pong\"}}'\nsleep 60 &\necho $! > '{}'\nwait\n",
                pidfile.display()
            ),
        );
        let exec = GrokExec {
            stream_json: true,
            finish_grace: Duration::from_secs(1),
        };
        let started = std::time::Instant::now();
        let ended = exec_runner(&bin, &work, exec)
            .run_job("ping", Duration::from_secs(30), run_ctx())
            .await;
        let took = started.elapsed();
        assert!(took >= Duration::from_millis(900), "{took:?}");
        assert!(took < Duration::from_secs(10), "{took:?}");
        assert_eq!(ended.result.unwrap(), "pong");
        let pid: i32 = std::fs::read_to_string(&pidfile)
            .unwrap()
            .trim()
            .parse()
            .unwrap();
        std::thread::sleep(Duration::from_millis(300));
        let state = std::fs::read_to_string(format!("/proc/{pid}/stat")).unwrap_or_default();
        assert!(
            state.is_empty() || state.split(") ").nth(1).is_some_and(|r| r.starts_with('Z')),
            "child survived: {state}"
        );
    }

    /// Plain mode has no finish signal: a lingering child runs to the
    /// deadline and its text comes back as a partial `timeout`.
    #[cfg(target_os = "linux")]
    #[tokio::test]
    async fn plain_output_never_finishes_early() {
        let dir = tempfile::tempdir().unwrap();
        let work = dir.path().join("work");
        std::fs::create_dir(&work).unwrap();
        let bin = script(
            dir.path(),
            "lingering-plain",
            "#!/bin/sh\necho pong\nsleep 60 &\nwait\n",
        );
        let exec = GrokExec {
            stream_json: false,
            finish_grace: Duration::from_secs(1),
        };
        let ended = exec_runner(&bin, &work, exec)
            .run_job("ping", Duration::from_secs(3), run_ctx())
            .await;
        assert_eq!(
            ended.result.unwrap_err(),
            RunError::Partial {
                reason: "timeout",
                text: "pong".into()
            }
        );
    }

    /// A stream that ends without a `result` line but exits 0 still gives
    /// the assistant text. A stream that stops mid-way and times out keeps it.
    #[cfg(target_os = "linux")]
    #[tokio::test]
    async fn stream_without_a_result_line_keeps_the_assistant_text() {
        let dir = tempfile::tempdir().unwrap();
        let work = dir.path().join("work");
        std::fs::create_dir(&work).unwrap();
        let bin = script(
            dir.path(),
            "no-result",
            &format!("#!/bin/sh\n{PONG_STREAM}"),
        );
        let ended = restricted_runner(&bin, &work)
            .run_job("ping", Duration::from_secs(10), run_ctx())
            .await;
        assert_eq!(ended.result.unwrap(), "pong");
        let hang = script(
            dir.path(),
            "hang-mid",
            &format!("#!/bin/sh\n{PONG_STREAM}sleep 60 &\nwait\n"),
        );
        let ended = restricted_runner(&hang, &work)
            .run_job("ping", Duration::from_secs(2), run_ctx())
            .await;
        assert_eq!(
            ended.result.unwrap_err(),
            RunError::Partial {
                reason: "timeout",
                text: "pong".into()
            }
        );
    }

    /// A failed `result` line ends the run as an error, not as an answer.
    #[cfg(target_os = "linux")]
    #[tokio::test]
    async fn failed_result_line_is_not_an_answer() {
        let dir = tempfile::tempdir().unwrap();
        let work = dir.path().join("work");
        std::fs::create_dir(&work).unwrap();
        let bin = script(
            dir.path(),
            "failed",
            "#!/bin/sh\necho '{\"type\":\"result\",\"subtype\":\"error_during_execution\",\"is_error\":true,\"result\":\"\"}'\nexit 1\n",
        );
        let ended = restricted_runner(&bin, &work)
            .run_job("ping", Duration::from_secs(10), run_ctx())
            .await;
        assert_eq!(
            ended.result.unwrap_err(),
            RunError::Failed("grok exited with an error")
        );
    }

    /// Never two grok children at once in this process.
    #[cfg(target_os = "linux")]
    #[tokio::test]
    async fn grok_runs_never_overlap() {
        let dir = tempfile::tempdir().unwrap();
        let work = dir.path().join("work");
        std::fs::create_dir(&work).unwrap();
        let log = dir.path().join("order.log");
        let bin = script(
            dir.path(),
            "slow",
            &format!(
                "#!/bin/sh\necho start >> '{log}'\nsleep 0.4\necho end >> '{log}'\necho pong\n",
                log = log.display()
            ),
        );
        let runner = restricted_runner(&bin, &work);
        let (a, b, c) = tokio::join!(
            runner.run_job("a", Duration::from_secs(20), run_ctx()),
            runner.run_job("b", Duration::from_secs(20), run_ctx()),
            runner.run_job("c", Duration::from_secs(20), run_ctx()),
        );
        for ended in [a, b, c] {
            assert_eq!(ended.result.unwrap(), "pong");
        }
        let order = std::fs::read_to_string(&log).unwrap();
        assert_eq!(order, "start\nend\nstart\nend\nstart\nend\n");
    }

    /// The worker's RUST_LOG=info must not reach grok.
    #[cfg(target_os = "linux")]
    #[tokio::test]
    async fn rust_log_is_not_passed_to_grok() {
        let dir = tempfile::tempdir().unwrap();
        let work = dir.path().join("work");
        std::fs::create_dir(&work).unwrap();
        let bin = script(
            dir.path(),
            "env-probe",
            "#!/bin/sh\necho \"RUST_LOG=${RUST_LOG-unset}\"\n",
        );
        std::env::set_var("RUST_LOG", "info");
        let ended = restricted_runner(&bin, &work)
            .run_job("ping", Duration::from_secs(10), run_ctx())
            .await;
        assert_eq!(ended.result.unwrap(), "RUST_LOG=unset");
    }

    #[tokio::test]
    async fn profile_missing_is_rejected_without_running_grok() {
        let dir = tempfile::tempdir().unwrap();
        let work = dir.path().join("work");
        let profiles = dir.path().join("profiles");
        std::fs::create_dir(&work).unwrap();
        std::fs::create_dir(&profiles).unwrap();
        let log = dir.path().join("calls.log");
        let bin = logging_grok(dir.path(), &log);
        let runner = Runner::GrokCli {
            bin: bin.to_str().unwrap().into(),
            workdir: work.to_str().unwrap().into(),
            max_turns_approved: 10,
            trusted_senders: trusted(),
            allow_dirs: Vec::new(),
            allow_rules: Vec::new(),
            permission: GrokPermission::Restricted,
            exec: plain(),
            profile: Some(ProfileConfig {
                name: "does-not-exist".into(),
                profiles_dir: profiles,
                delivery: ProfileDelivery::CliFlags,
            }),
        };
        let ended = runner
            .run_job(
                "do work",
                Duration::from_secs(10),
                TurnContext {
                    approved: Some(true),
                    from: "koder",
                    max_turns: None,
                },
            )
            .await;
        assert_eq!(
            ended.result.unwrap_err(),
            RunError::Rejected("permission profile not found")
        );
        assert!(ended.grok_session.is_none());
        assert!(!log.exists(), "grok must not be spawned on missing profile");
    }

    #[tokio::test]
    async fn profile_cli_flags_config_path_and_workdir_trust_delivery() {
        let dir = tempfile::tempdir().unwrap();
        let work = dir.path().join("work");
        let profiles = dir.path().join("profiles");
        std::fs::create_dir(&work).unwrap();
        std::fs::create_dir(&profiles).unwrap();
        std::fs::write(
            profiles.join("base.toml"),
            r#"
[permission]
allow = ["Read", "Bash(timedatectl*)"]
deny = ["Bash(sudo*)", "Read(**/.ssh/**)"]
"#,
        )
        .unwrap();
        let inspect = script(
            dir.path(),
            "inspect-grok",
            r#"#!/bin/sh
echo "ARGV=$*"
echo "GROK_CONFIG_PATH=${GROK_CONFIG_PATH:-}"
if [ -n "${GROK_CONFIG_PATH:-}" ] && [ -f "$GROK_CONFIG_PATH" ]; then
  echo "HAS_CONFIG_FILE=1"
  grep -q 'timedatectl' "$GROK_CONFIG_PATH" && echo "CONFIG_HAS_ALLOW=1"
  grep -q 'sudo' "$GROK_CONFIG_PATH" && echo "CONFIG_HAS_DENY=1"
fi
echo "DOORBELL_STATUS: done"
"#,
        );

        // 1. CliFlags
        let cli_runner = Runner::GrokCli {
            bin: inspect.to_str().unwrap().into(),
            workdir: work.to_str().unwrap().into(),
            max_turns_approved: 10,
            trusted_senders: trusted(),
            allow_dirs: Vec::new(),
            allow_rules: Vec::new(),
            permission: GrokPermission::Restricted,
            exec: plain(),
            profile: Some(ProfileConfig {
                name: "base".into(),
                profiles_dir: profiles.clone(),
                delivery: ProfileDelivery::CliFlags,
            }),
        };
        let ended = cli_runner
            .run_job(
                "check",
                Duration::from_secs(10),
                TurnContext {
                    approved: Some(true),
                    from: "koder",
                    max_turns: None,
                },
            )
            .await;
        let out = ended.result.unwrap();
        assert_eq!(ended.permission_profile.as_deref(), Some("base"));
        assert!(out.contains("--permission-mode dontAsk"));
        assert!(out.contains("--session-id"));
        assert!(out.contains("--allow Bash(timedatectl*)"));
        assert!(out.contains("--deny Bash(sudo*)"));
        assert!(
            !out.contains("--allow Bash(cargo*)"),
            "hard-coded list replaced by profile"
        );
        assert!(!out.contains("--trust"));
        assert!(out.contains("GROK_CONFIG_PATH=\n"));

        // 2. ConfigPath
        let cfg_runner = Runner::GrokCli {
            bin: inspect.to_str().unwrap().into(),
            workdir: work.to_str().unwrap().into(),
            max_turns_approved: 10,
            trusted_senders: trusted(),
            allow_dirs: Vec::new(),
            allow_rules: Vec::new(),
            permission: GrokPermission::Restricted,
            exec: plain(),
            profile: Some(ProfileConfig {
                name: "base".into(),
                profiles_dir: profiles.clone(),
                delivery: ProfileDelivery::ConfigPath,
            }),
        };
        let ended = cfg_runner
            .run_job(
                "check",
                Duration::from_secs(10),
                TurnContext {
                    approved: Some(true),
                    from: "koder",
                    max_turns: None,
                },
            )
            .await;
        let out = ended.result.unwrap();
        assert_eq!(ended.permission_profile.as_deref(), Some("base"));
        assert!(out.contains("HAS_CONFIG_FILE=1"));
        assert!(out.contains("CONFIG_HAS_ALLOW=1"));
        assert!(out.contains("CONFIG_HAS_DENY=1"));
        assert!(!out.contains("--allow "));
        assert!(!out.contains("--deny "));
        assert!(!out.contains("--trust"));

        // 3. WorkdirTrust
        let wt_runner = Runner::GrokCli {
            bin: inspect.to_str().unwrap().into(),
            workdir: work.to_str().unwrap().into(),
            max_turns_approved: 10,
            trusted_senders: trusted(),
            allow_dirs: Vec::new(),
            allow_rules: Vec::new(),
            permission: GrokPermission::Restricted,
            exec: plain(),
            profile: Some(ProfileConfig {
                name: "base".into(),
                profiles_dir: profiles.clone(),
                delivery: ProfileDelivery::WorkdirTrust,
            }),
        };
        let ended = wt_runner
            .run_job(
                "check",
                Duration::from_secs(10),
                TurnContext {
                    approved: Some(true),
                    from: "koder",
                    max_turns: None,
                },
            )
            .await;
        let out = ended.result.unwrap();
        assert_eq!(ended.permission_profile.as_deref(), Some("base"));
        assert!(out.contains("--trust"));
        assert!(!out.contains("--allow "));
        assert!(!out.contains("--deny "));
        assert!(out.contains("GROK_CONFIG_PATH=\n"));
        let materialized = std::fs::read_to_string(work.join(".grok/config.toml")).unwrap();
        assert!(materialized.contains("Bash(timedatectl*)"));
        assert!(materialized.contains("Bash(sudo*)"));

        // 4. Unapproved run never loads profile, --trust, or GROK_CONFIG_PATH
        let ended_unapproved = wt_runner
            .run_job(
                "check",
                Duration::from_secs(10),
                TurnContext {
                    approved: Some(false),
                    from: "koder",
                    max_turns: None,
                },
            )
            .await;
        let out_unapproved = ended_unapproved.result.unwrap();
        assert!(ended_unapproved.permission_profile.is_none());
        assert!(!out_unapproved.contains("--trust"));
        assert!(!out_unapproved.contains("--allow "));
        assert!(out_unapproved.contains("GROK_CONFIG_PATH=\n"));
    }

    #[test]
    fn finish_grok_explicit_completion_and_blocked_status() {
        // Bare ack without marker or done note -> Error("no completion status")
        let bare = finish_grok(
            true,
            "Sure, I will get started.".into(),
            "",
            "sess-1",
            CompletionStatus::Missing,
            true,
            Some("base".into()),
        );
        assert_eq!(
            bare.result.unwrap_err(),
            RunError::Partial {
                reason: "no completion status",
                text: "Sure, I will get started.".into(),
            }
        );
        assert_eq!(bare.permission_profile.as_deref(), Some("base"));

        // Explicit DOORBELL_STATUS: done -> Ok
        let done_text = "All checks passed.\nDOORBELL_STATUS: done";
        let status = detect_completion_status(done_text, "run checks", &[]);
        assert_eq!(status, CompletionStatus::Done);
        let done = finish_grok(
            true,
            done_text.into(),
            "",
            "sess-2",
            status,
            true,
            Some("base".into()),
        );
        assert_eq!(done.result.unwrap(), done_text);

        // Explicit DOORBELL_STATUS: blocked -> Partial("blocked")
        let blocked_text = "Cannot run curl to external host.\nDOORBELL_STATUS: blocked";
        let status = detect_completion_status(blocked_text, "fetch url", &[]);
        assert_eq!(status, CompletionStatus::Blocked);
        let blocked = finish_grok(
            true,
            blocked_text.into(),
            "",
            "sess-3",
            status,
            true,
            Some("base".into()),
        );
        assert_eq!(
            blocked.result.unwrap_err(),
            RunError::Partial {
                reason: "blocked",
                text: blocked_text.into(),
            }
        );

        // Task note with status: done or status: blocked referenced in prompt
        let dir = tempfile::tempdir().unwrap();
        let note_done = dir.path().join("task-done.md");
        std::fs::write(&note_done, "---\ntitle: T\nstatus: done\n---\n\nDone.\n").unwrap();
        let prompt = format!("Execute task note `{}` and update it.", note_done.display());
        assert_eq!(
            detect_completion_status("Updated the note.", &prompt, &[dir.path()]),
            CompletionStatus::Done
        );

        let note_blocked = dir.path().join("task-blocked.md");
        std::fs::write(
            &note_blocked,
            "---\ntitle: T\nstatus: blocked\n---\n\nBlocked.\n",
        )
        .unwrap();
        let prompt_b = format!("Execute task note {} now.", note_blocked.display());
        assert_eq!(
            detect_completion_status("Updated the note.", &prompt_b, &[dir.path()]),
            CompletionStatus::Blocked
        );
    }
}
