//! `LlamaSwitch` runner: list the host's allowed llama-server models, or
//! switch the one model llama-server serves.
//!
//! The request body is a command, never a path or an argument:
//!
//! - `list` (or `{"op":"list"}`): the allowlist, the selected model, and
//!   what llama-server reports live.
//! - `switch <id>` (or `{"op":"switch","model":"<id>"}`): stop the unit,
//!   write the model env file for `<id>`, start the unit, wait for
//!   `/health`. On failure the previous env file is restored and the unit
//!   is started again.
//!
//! `<id>` must name an entry in the host-local allowlist
//! (`~/.config/llama-server/models.toml`). The path, context, and extra
//! arguments come only from that file. A switch needs `approved: true`,
//! a `from` in the trusted-sender list, and a local time outside quiet
//! hours. `list` is read-only and open to any sender.
//!
//! One unit serves one model. The switch always stops the unit before it
//! starts it again, so two models are never loaded at once, and after the
//! start it checks `/v1/models` against `max_models`.

use std::fs;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::{Duration, Instant};

use serde::Deserialize;
use serde_json::{json, Value};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;
use vault_common::config::parse_env_file;

use crate::runner::RunError;

/// Arguments the unit owns. An allowlist entry may not set them.
const FORBIDDEN_ARGS: &[&str] = &[
    "-m",
    "--model",
    "-c",
    "--ctx-size",
    "--host",
    "--port",
    "-hf",
    "-hfr",
    "--hf-repo",
    "-hff",
    "--hf-file",
    "-mu",
    "--model-url",
    "--models-dir",
    "--models-max",
    "--models-preset",
    "--api-key",
    "--api-key-file",
    "--mcp-servers-config",
];

const MAX_MODELS_IN_ALLOWLIST: usize = 32;
const MAX_ARGS: usize = 32;

/// One allowed model. Everything here is host-local config.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ModelEntry {
    pub id: String,
    pub label: String,
    pub path: PathBuf,
    pub ctx: u32,
    pub args: Vec<String>,
    /// Optional llama-server binary for this model. When omitted, the
    /// switch writes `VAULT_DOORBELL_LLAMA_BIN` (default
    /// `~/llama.cpp-build/bin/llama-server`) as `LLAMA_BIN`.
    pub binary: Option<PathBuf>,
    /// Optional library dir(s) for this model (for example a CUDA toolkit
    /// lib dir). Written as `LLAMA_LIBRARY_PATH` and `LD_LIBRARY_PATH`.
    /// Never a secret.
    pub ld_library_path: Option<String>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct AllowlistFile {
    #[serde(default)]
    model: Vec<RawEntry>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct RawEntry {
    id: String,
    label: Option<String>,
    path: String,
    ctx: u32,
    #[serde(default)]
    args: Vec<String>,
    #[serde(default, alias = "bin")]
    binary: Option<String>,
    #[serde(default, alias = "library_path")]
    ld_library_path: Option<String>,
}

/// Parse `models.toml`. `~/` in a path is expanded with `home`.
pub fn parse_allowlist(text: &str, home: &Path) -> Result<Vec<ModelEntry>, String> {
    let file: AllowlistFile =
        toml::from_str(text).map_err(|e| format!("models.toml is not valid: {e}"))?;
    if file.model.is_empty() {
        return Err("models.toml has no [[model]] entry".into());
    }
    if file.model.len() > MAX_MODELS_IN_ALLOWLIST {
        return Err(format!(
            "models.toml has more than {MAX_MODELS_IN_ALLOWLIST} entries"
        ));
    }
    let mut out: Vec<ModelEntry> = Vec::new();
    for raw in file.model {
        if !model_id_ok(&raw.id) {
            return Err(format!("model id {:?} is not allowed", raw.id));
        }
        if out.iter().any(|e| e.id == raw.id) {
            return Err(format!("model id {:?} appears twice", raw.id));
        }
        let label = raw.label.unwrap_or_else(|| raw.id.clone());
        if !label_ok(&label) {
            return Err(format!(
                "label of {:?} has characters that are not allowed",
                raw.id
            ));
        }
        let path = expand_home(&raw.path, home);
        if !gguf_path_ok(&path) {
            return Err(format!(
                "path of {:?} must be an absolute .gguf path without spaces or quotes",
                raw.id
            ));
        }
        if !(256..=1_048_576).contains(&raw.ctx) {
            return Err(format!("ctx of {:?} must be 256..=1048576", raw.id));
        }
        if raw.args.len() > MAX_ARGS {
            return Err(format!(
                "args of {:?} has more than {MAX_ARGS} items",
                raw.id
            ));
        }
        for arg in &raw.args {
            if !arg_ok(arg) {
                return Err(format!(
                    "args of {:?} has a value that is not allowed",
                    raw.id
                ));
            }
            let flag = arg.split_once('=').map(|(f, _)| f).unwrap_or(arg);
            if FORBIDDEN_ARGS.contains(&flag) {
                return Err(format!(
                    "args of {:?} may not set {flag}; the unit owns it",
                    raw.id
                ));
            }
        }
        let binary = match raw.binary {
            Some(text) => {
                let path = expand_home(&text, home);
                if !host_path_ok(&path) {
                    return Err(format!(
                        "binary of {:?} must be an absolute path without spaces or quotes",
                        raw.id
                    ));
                }
                Some(path)
            }
            None => None,
        };
        let ld_library_path = match raw.ld_library_path {
            Some(text) => {
                if !ld_library_path_ok(&text) {
                    return Err(format!(
                        "ld_library_path of {:?} must be absolute path(s) without spaces or quotes",
                        raw.id
                    ));
                }
                Some(text)
            }
            None => None,
        };
        out.push(ModelEntry {
            id: raw.id,
            label,
            path,
            ctx: raw.ctx,
            args: raw.args,
            binary,
            ld_library_path,
        });
    }
    Ok(out)
}

pub fn load_allowlist(path: &Path, home: &Path) -> Result<Vec<ModelEntry>, String> {
    let text =
        fs::read_to_string(path).map_err(|e| format!("could not read {}: {e}", path.display()))?;
    parse_allowlist(&text, home)
}

/// `[a-z0-9][a-z0-9._-]*`, at most 64 bytes. No `/`, so never a path.
pub fn model_id_ok(id: &str) -> bool {
    let bytes = id.as_bytes();
    !bytes.is_empty()
        && bytes.len() <= 64
        && (bytes[0].is_ascii_lowercase() || bytes[0].is_ascii_digit())
        && bytes.iter().all(|b| {
            b.is_ascii_lowercase() || b.is_ascii_digit() || matches!(b, b'.' | b'_' | b'-')
        })
        && !id.contains("..")
}

fn label_ok(label: &str) -> bool {
    !label.is_empty()
        && label.len() <= 80
        && label.chars().all(|c| {
            c.is_ascii_alphanumeric() || matches!(c, ' ' | '.' | '_' | '-' | '(' | ')' | '+' | ':')
        })
}

fn host_path_ok(path: &Path) -> bool {
    let Some(text) = path.to_str() else {
        return false;
    };
    path.is_absolute()
        && !text.split('/').any(|part| part == "..")
        && text
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || matches!(c, '/' | '.' | '_' | '-' | '+'))
}

fn gguf_path_ok(path: &Path) -> bool {
    host_path_ok(path) && path.to_str().is_some_and(|t| t.ends_with(".gguf"))
}

fn ld_library_path_ok(text: &str) -> bool {
    !text.is_empty()
        && text.len() <= 1024
        && text.split(':').all(|part| host_path_ok(Path::new(part)))
}

fn arg_ok(arg: &str) -> bool {
    !arg.is_empty()
        && arg.len() <= 200
        && arg.chars().all(|c| {
            c.is_ascii_alphanumeric() || matches!(c, '.' | '_' | '-' | ':' | '=' | '/' | ',' | '+')
        })
}

fn expand_home(text: &str, home: &Path) -> PathBuf {
    match text.strip_prefix("~/") {
        Some(rest) => home.join(rest),
        None => PathBuf::from(text),
    }
}

/// Local quiet-hours window, e.g. `23:00-07:00`. End is exclusive.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct QuietHours {
    pub start: u16,
    pub end: u16,
}

impl QuietHours {
    pub fn parse(text: &str) -> Result<Self, String> {
        let (a, b) = text
            .trim()
            .split_once('-')
            .ok_or("quiet hours must look like 23:00-07:00")?;
        let start = hhmm(a).ok_or("quiet hours start is not HH:MM")?;
        let end = hhmm(b).ok_or("quiet hours end is not HH:MM")?;
        if start == end {
            return Err("quiet hours start and end are the same".into());
        }
        Ok(Self { start, end })
    }

    pub fn contains(&self, minute: u16) -> bool {
        if self.start < self.end {
            minute >= self.start && minute < self.end
        } else {
            minute >= self.start || minute < self.end
        }
    }

    pub fn display(&self) -> String {
        format!(
            "{:02}:{:02}-{:02}:{:02}",
            self.start / 60,
            self.start % 60,
            self.end / 60,
            self.end % 60
        )
    }
}

fn hhmm(text: &str) -> Option<u16> {
    let (h, m) = text.trim().split_once(':')?;
    if h.len() != 2 || m.len() != 2 {
        return None;
    }
    let h: u16 = h.parse().ok()?;
    let m: u16 = m.parse().ok()?;
    (h < 24 && m < 60).then_some(h * 60 + m)
}

/// Minutes since local midnight from the host time zone (`localtime_r`).
pub fn local_minute_of_day() -> Option<u16> {
    // SAFETY: `time` with a null pointer only returns the clock.
    // `localtime_r` writes into our own zeroed `tm`.
    unsafe {
        let now = libc::time(std::ptr::null_mut());
        let mut tm: libc::tm = std::mem::zeroed();
        if libc::localtime_r(&now, &mut tm).is_null() {
            return None;
        }
        u16::try_from(tm.tm_hour * 60 + tm.tm_min).ok()
    }
}

pub type Clock = Arc<dyn Fn() -> Option<u16> + Send + Sync>;

/// Host-local switch settings. Nothing here comes from the network.
#[derive(Clone)]
pub struct LlamaSwitch {
    pub device_id: String,
    pub allowlist_path: PathBuf,
    pub home: PathBuf,
    pub model_env: PathBuf,
    pub unit: String,
    pub systemctl: String,
    /// Loopback `http://127.0.0.1:<port>` of llama-server.
    pub llama_url: String,
    pub health_timeout: Duration,
    pub poll: Duration,
    pub max_models: u32,
    pub trusted_senders: Vec<String>,
    pub quiet_hours: Option<QuietHours>,
    pub clock: Clock,
    /// Default `LLAMA_BIN` when an allowlist entry has no `binary`.
    pub default_bin: PathBuf,
}

impl std::fmt::Debug for LlamaSwitch {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("LlamaSwitch")
            .field("device_id", &self.device_id)
            .field("unit", &self.unit)
            .field("max_models", &self.max_models)
            .finish_non_exhaustive()
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum LlamaOp {
    List,
    Switch(String),
}

/// Read the command. A model id that fails [`model_id_ok`] is refused
/// here, before the allowlist is consulted.
pub fn parse_op(body: &str) -> Result<LlamaOp, &'static str> {
    let text = body.trim();
    if text.starts_with('{') {
        let doc: Value = serde_json::from_str(text).map_err(|_| "body is not a llama command")?;
        let obj = doc.as_object().ok_or("body is not a llama command")?;
        if obj.keys().any(|k| k != "op" && k != "model") {
            return Err("body has fields other than op and model");
        }
        let op = obj.get("op").and_then(Value::as_str);
        let model = obj.get("model").and_then(Value::as_str);
        return match (op, model) {
            (Some("list"), None) => Ok(LlamaOp::List),
            (Some("switch") | None, Some(id)) if model_id_ok(id) => {
                Ok(LlamaOp::Switch(id.to_string()))
            }
            (Some("switch") | None, Some(_)) => Err("model is not in the allowlist"),
            _ => Err("body is not a llama command"),
        };
    }
    let mut words = text.split_whitespace();
    let verb = words.next().map(str::to_ascii_lowercase);
    let arg = words.next();
    if words.next().is_some() {
        return Err("body is not a llama command");
    }
    match (verb.as_deref(), arg) {
        (Some("list"), None) => Ok(LlamaOp::List),
        (Some("switch"), Some(id)) if model_id_ok(id) => Ok(LlamaOp::Switch(id.to_string())),
        (Some("switch"), Some(_)) => Err("model is not in the allowlist"),
        _ => Err("body is not a llama command"),
    }
}

/// The env file the unit reads with `EnvironmentFile=`.
pub fn render_model_env(entry: &ModelEntry, default_bin: Option<&Path>) -> String {
    let mut out = String::new();
    out.push_str("# Written by vault-events (doorbell LlamaSwitch). One model per unit.\n");
    out.push_str(
        "# The unit reads it with EnvironmentFile=. Pick models with a switch, not by hand.\n",
    );
    out.push_str(&format!("LLAMA_MODEL_ID={}\n", entry.id));
    out.push_str(&format!("LLAMA_MODEL_LABEL=\"{}\"\n", entry.label));
    out.push_str(&format!("LLAMA_MODEL={}\n", entry.path.display()));
    out.push_str(&format!("LLAMA_CTX={}\n", entry.ctx));
    out.push_str(&format!("LLAMA_EXTRA_ARGS=\"{}\"\n", entry.args.join(" ")));
    let bin = entry.binary.as_deref().or(default_bin);
    if let Some(bin) = bin {
        out.push_str(&format!("LLAMA_BIN={}\n", bin.display()));
    }
    if let Some(path) = &entry.ld_library_path {
        out.push_str(&format!("LLAMA_LIBRARY_PATH={path}\n"));
        out.push_str(&format!("LD_LIBRARY_PATH={path}\n"));
    }
    out
}

/// What the model env file selects today.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Selected {
    pub id: Option<String>,
    pub label: Option<String>,
    pub path: Option<String>,
}

pub fn read_selected(path: &Path) -> Selected {
    let Ok(text) = fs::read_to_string(path) else {
        return Selected::default();
    };
    let map = parse_env_file(&text);
    Selected {
        id: map.get("LLAMA_MODEL_ID").cloned(),
        label: map.get("LLAMA_MODEL_LABEL").cloned(),
        path: map.get("LLAMA_MODEL").cloned(),
    }
}

/// What llama-server says right now.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct LiveState {
    pub health: Option<u16>,
    pub n_ctx: Option<u64>,
    pub model_path: Option<String>,
    pub loaded_models: Option<usize>,
}

fn file_name(path: &str) -> &str {
    path.rsplit('/').next().unwrap_or(path)
}

#[derive(Debug, Default)]
struct SwitchReport {
    old: Selected,
    new_id: String,
    new_label: String,
    stop_ms: Option<u128>,
    start_ms: Option<u128>,
    health_ms: Option<u128>,
    total_ms: u128,
    live: LiveState,
    failure: Option<&'static str>,
    rollback: Option<RollbackReport>,
}

#[derive(Debug, Default)]
struct RollbackReport {
    restored: Option<String>,
    health_ms: Option<u128>,
    live: LiveState,
    ok: bool,
}

impl LlamaSwitch {
    pub async fn run(
        &self,
        body: &str,
        approved: Option<bool>,
        from: &str,
    ) -> Result<String, RunError> {
        let trusted = self.trusted_senders.iter().any(|s| s == from);
        self.run_checked(body, Some((approved, trusted))).await
    }

    /// Run on the host itself (`vault-events llama ...`). The caller is the
    /// host user, so there is no sender or approval check. The allowlist,
    /// quiet hours, the lock, and rollback still apply.
    pub async fn run_on_host(&self, body: &str) -> Result<String, RunError> {
        self.run_checked(body, None).await
    }

    /// `sender` is `(approved, trusted)` for a doorbell request, `None` on
    /// the host.
    async fn run_checked(
        &self,
        body: &str,
        sender: Option<(Option<bool>, bool)>,
    ) -> Result<String, RunError> {
        let op = parse_op(body).map_err(RunError::Rejected)?;
        let allowlist = load_allowlist(&self.allowlist_path, &self.home)
            .map_err(|_| RunError::Failed("the model allowlist could not be read"))?;
        match op {
            LlamaOp::List => Ok(self.list(&allowlist).await),
            LlamaOp::Switch(id) => {
                let entry = allowlist
                    .iter()
                    .find(|e| e.id == id)
                    .ok_or(RunError::Rejected("model is not in the allowlist"))?;
                if let Some((approved, trusted)) = sender {
                    if !trusted {
                        return Err(RunError::Rejected("sender may not switch models"));
                    }
                    if approved != Some(true) {
                        return Err(RunError::Rejected("model switch is not approved"));
                    }
                }
                if let Some(quiet) = self.quiet_hours {
                    match (self.clock)() {
                        None => return Err(RunError::Rejected("local time is unknown")),
                        Some(minute) if quiet.contains(minute) => {
                            return Err(RunError::Rejected("quiet hours"));
                        }
                        Some(_) => {}
                    }
                }
                if !entry.path.is_file() {
                    return Err(RunError::Failed("the model file is missing"));
                }
                // The doorbell worker and the host CLI may both try.
                let Some(_lock) = SwitchLock::try_take(&self.model_env) else {
                    return Err(RunError::Rejected("another model switch is running"));
                };
                self.switch(entry).await
            }
        }
    }

    async fn list(&self, allowlist: &[ModelEntry]) -> String {
        let selected = read_selected(&self.model_env);
        let live = self.live().await;
        let quiet_now = match (self.quiet_hours, (self.clock)()) {
            (Some(q), Some(m)) => Some(q.contains(m)),
            _ => None,
        };
        let mut out = format!("## Llama models on {}\n\n", self.device_id);
        out.push_str(
            "| id | label | ctx | file | on disk | selected |\n|---|---|---|---|---|---|\n",
        );
        for e in allowlist {
            let path = e.path.display().to_string();
            out.push_str(&format!(
                "| `{}` | {} | {} | `{}` | {} | {} |\n",
                e.id,
                e.label,
                e.ctx,
                file_name(&path),
                if e.path.is_file() { "yes" } else { "no" },
                if selected.id.as_deref() == Some(e.id.as_str()) {
                    "yes"
                } else {
                    ""
                },
            ));
        }
        out.push('\n');
        out.push_str(&format!(
            "Selected: {}. Live: health {}, model file {}, nCtx {}, loaded models {} (max {}).",
            selected
                .id
                .as_deref()
                .map(|s| format!("`{s}`"))
                .unwrap_or("none".into()),
            live.health
                .map(|c| c.to_string())
                .unwrap_or("unreachable".into()),
            live.model_path
                .as_deref()
                .map(|p| format!("`{}`", file_name(p)))
                .unwrap_or("unknown".into()),
            live.n_ctx
                .map(|n| n.to_string())
                .unwrap_or("unknown".into()),
            live.loaded_models
                .map(|n| n.to_string())
                .unwrap_or("unknown".into()),
            self.max_models,
        ));
        if let Some(q) = self.quiet_hours {
            out.push_str(&format!(
                " Quiet hours {} local{}.",
                q.display(),
                match quiet_now {
                    Some(true) => ", now inside",
                    Some(false) => ", now outside",
                    None => "",
                }
            ));
        }
        out.push_str("\n\n```json\n");
        let doc = json!({
            "op": "list",
            "device": self.device_id,
            "selected": selected.id,
            "models": allowlist.iter().map(|e| json!({
                "id": e.id,
                "label": e.label,
                "ctx": e.ctx,
                "file": file_name(&e.path.display().to_string()),
                "onDisk": e.path.is_file(),
            })).collect::<Vec<_>>(),
            "health": live.health,
            "nCtx": live.n_ctx,
            "loadedModels": live.loaded_models,
            "maxModels": self.max_models,
            "quietHours": self.quiet_hours.map(|q| q.display()),
            "quietNow": quiet_now,
        });
        out.push_str(&strip_nulls(doc).to_string());
        out.push_str("\n```\n");
        out
    }

    async fn switch(&self, entry: &ModelEntry) -> Result<String, RunError> {
        let started = Instant::now();
        let old_bytes = fs::read(&self.model_env).ok();
        let mut report = SwitchReport {
            old: read_selected(&self.model_env),
            new_id: entry.id.clone(),
            new_label: entry.label.clone(),
            ..SwitchReport::default()
        };

        let t = Instant::now();
        if self.systemctl("stop").await.is_err() {
            report.total_ms = started.elapsed().as_millis();
            report.failure = Some("could not stop llama-server");
            return Err(RunError::Partial {
                reason: "could not stop llama-server",
                text: report.render(self),
            });
        }
        // Max models: never start the next model while the old unit runs.
        if self.systemctl("is-active").await.is_ok() {
            report.total_ms = started.elapsed().as_millis();
            report.failure = Some("llama-server is still active after stop");
            return Err(RunError::Partial {
                reason: "llama-server is still active after stop",
                text: report.render(self),
            });
        }
        report.stop_ms = Some(t.elapsed().as_millis());

        let failure = match write_atomic(
            &self.model_env,
            render_model_env(entry, Some(self.default_bin.as_path())).as_bytes(),
        ) {
            Err(()) => Some("could not write the model env file"),
            Ok(()) => {
                let t = Instant::now();
                let start = self.systemctl("start").await;
                report.start_ms = Some(t.elapsed().as_millis());
                if start.is_err() {
                    Some("llama-server did not start")
                } else {
                    match self.wait_health().await {
                        None => Some("llama-server was not healthy in time"),
                        Some(ms) => {
                            report.health_ms = Some(ms);
                            report.live = self.live().await;
                            self.verify(entry, &report.live)
                        }
                    }
                }
            }
        };

        match failure {
            None => {
                report.total_ms = started.elapsed().as_millis();
                Ok(report.render(self))
            }
            Some(reason) => {
                report.failure = Some(reason);
                report.rollback = Some(self.rollback(old_bytes.as_deref(), &report.old).await);
                report.total_ms = started.elapsed().as_millis();
                let ok = report.rollback.as_ref().is_some_and(|r| r.ok);
                Err(RunError::Partial {
                    reason: if ok {
                        "model switch failed; rolled back"
                    } else {
                        "model switch failed; rollback failed"
                    },
                    text: report.render(self),
                })
            }
        }
    }

    fn verify(&self, entry: &ModelEntry, live: &LiveState) -> Option<&'static str> {
        if let Some(n) = live.loaded_models {
            if n > self.max_models as usize {
                return Some("more models are loaded than max_models allows");
            }
        }
        let want = entry.path.display().to_string();
        match live.model_path.as_deref() {
            Some(path) if file_name(path) != file_name(&want) => {
                Some("llama-server loaded a different model file")
            }
            _ => None,
        }
    }

    async fn rollback(&self, old: Option<&[u8]>, old_sel: &Selected) -> RollbackReport {
        let mut out = RollbackReport {
            restored: old_sel.id.clone(),
            ..RollbackReport::default()
        };
        let _ = self.systemctl("stop").await;
        let restored = match old {
            Some(bytes) => write_atomic(&self.model_env, bytes).is_ok(),
            None => match fs::remove_file(&self.model_env) {
                Ok(()) => true,
                Err(e) => e.kind() == std::io::ErrorKind::NotFound,
            },
        };
        if !restored {
            return out;
        }
        if old.is_none() {
            // Nothing was selected before; leave the unit stopped.
            out.ok = true;
            return out;
        }
        if self.systemctl("start").await.is_err() {
            return out;
        }
        out.health_ms = self.wait_health().await;
        out.live = self.live().await;
        out.ok = out.health_ms.is_some();
        out
    }

    async fn systemctl(&self, verb: &str) -> Result<(), ()> {
        let mut cmd = tokio::process::Command::new(&self.systemctl);
        cmd.arg("--user")
            .arg(verb)
            .arg(&self.unit)
            .stdin(std::process::Stdio::null())
            .stdout(std::process::Stdio::null())
            .stderr(std::process::Stdio::null())
            .kill_on_drop(true);
        let Ok(mut child) = cmd.spawn() else {
            return Err(());
        };
        match tokio::time::timeout(Duration::from_secs(120), child.wait()).await {
            Ok(Ok(status)) if status.success() => Ok(()),
            Ok(_) => Err(()),
            Err(_) => {
                let _ = child.start_kill();
                let _ = child.wait().await;
                Err(())
            }
        }
    }

    /// Milliseconds until `/health` answered 200, or `None` at the deadline.
    async fn wait_health(&self) -> Option<u128> {
        let t = Instant::now();
        let deadline = t + self.health_timeout;
        loop {
            if let Some((200, _)) = http_get(&self.llama_url, "/health").await {
                return Some(t.elapsed().as_millis());
            }
            if Instant::now() >= deadline {
                return None;
            }
            tokio::time::sleep(self.poll).await;
        }
    }

    async fn live(&self) -> LiveState {
        let health = http_get(&self.llama_url, "/health")
            .await
            .map(|(code, _)| code);
        let props = http_get(&self.llama_url, "/props")
            .await
            .filter(|(code, _)| *code == 200)
            .and_then(|(_, body)| serde_json::from_slice::<Value>(&body).ok());
        let models = http_get(&self.llama_url, "/v1/models")
            .await
            .filter(|(code, _)| *code == 200)
            .and_then(|(_, body)| serde_json::from_slice::<Value>(&body).ok());
        LiveState {
            health,
            n_ctx: props
                .as_ref()
                .and_then(|p| p.pointer("/default_generation_settings/n_ctx"))
                .and_then(Value::as_u64),
            model_path: props
                .as_ref()
                .and_then(|p| p.get("model_path"))
                .and_then(Value::as_str)
                .map(str::to_string),
            loaded_models: models
                .as_ref()
                .and_then(|m| m.get("data"))
                .and_then(Value::as_array)
                .map(Vec::len),
        }
    }
}

impl SwitchReport {
    fn render(&self, sw: &LlamaSwitch) -> String {
        let ok = self.failure.is_none();
        let ms = |v: Option<u128>| v.map(|n| format!("{n} ms")).unwrap_or("-".into());
        let old = self
            .old
            .id
            .as_deref()
            .map(|id| match &self.old.label {
                Some(label) => format!("`{id}` ({label})"),
                None => format!("`{id}`"),
            })
            .unwrap_or("none selected".into());
        let mut out = format!("## Llama model switch on {}\n\n", sw.device_id);
        out.push_str("| | |\n|---|---|\n");
        let outcome = match (&self.failure, &self.rollback) {
            (None, _) => "switched".to_string(),
            (Some(f), Some(r)) if r.ok => format!("failed ({f}); rolled back"),
            (Some(f), Some(_)) => format!("failed ({f}); rollback failed"),
            (Some(f), None) => format!("failed ({f}); env file not changed"),
        };
        out.push_str(&format!("| Result | {outcome} |\n"));
        out.push_str(&format!("| Old model | {old} |\n"));
        out.push_str(&format!(
            "| New model | `{}` ({}) |\n",
            self.new_id, self.new_label
        ));
        out.push_str(&format!("| Unit | `{}` |\n", sw.unit));
        out.push_str(&format!("| Stop | {} |\n", ms(self.stop_ms)));
        out.push_str(&format!("| Start command | {} |\n", ms(self.start_ms)));
        out.push_str(&format!("| Health wait | {} |\n", ms(self.health_ms)));
        out.push_str(&format!("| Total | {} ms |\n", self.total_ms));
        if ok {
            out.push_str(&format!(
                "| Health | {} |\n| nCtx | {} |\n| Model file | {} |\n| Loaded models | {} (max {}) |\n",
                self.live.health.map(|c| c.to_string()).unwrap_or("unreachable".into()),
                self.live.n_ctx.map(|n| n.to_string()).unwrap_or("unknown".into()),
                self.live.model_path.as_deref().map(|p| format!("`{}`", file_name(p))).unwrap_or("unknown".into()),
                self.live.loaded_models.map(|n| n.to_string()).unwrap_or("unknown".into()),
                sw.max_models,
            ));
        }
        if let Some(r) = &self.rollback {
            out.push_str(&format!(
                "| Rollback to | {} |\n| Rollback health wait | {} |\n| Health after rollback | {} |\n",
                r.restored.as_deref().map(|s| format!("`{s}`")).unwrap_or("none (unit left stopped)".into()),
                ms(r.health_ms),
                r.live.health.map(|c| c.to_string()).unwrap_or("unreachable".into()),
            ));
        }
        out.push_str("\n```json\n");
        let doc = json!({
            "op": "switch",
            "device": sw.device_id,
            "ok": ok,
            "old": self.old.id,
            "new": self.new_id,
            "stopMs": self.stop_ms.map(|n| n as u64),
            "startMs": self.start_ms.map(|n| n as u64),
            "healthMs": self.health_ms.map(|n| n as u64),
            "totalMs": self.total_ms as u64,
            "health": if ok { self.live.health } else { None },
            "nCtx": if ok { self.live.n_ctx } else { None },
            "loadedModels": if ok { self.live.loaded_models } else { None },
            "maxModels": sw.max_models,
            "failure": self.failure,
            "rolledBack": self.rollback.as_ref().map(|r| r.ok),
            "rollbackHealth": self.rollback.as_ref().and_then(|r| r.live.health),
        });
        out.push_str(&strip_nulls(doc).to_string());
        out.push_str("\n```\n");
        out
    }
}

fn strip_nulls(doc: Value) -> Value {
    match doc {
        Value::Object(map) => Value::Object(
            map.into_iter()
                .filter(|(_, v)| !v.is_null())
                .map(|(k, v)| (k, strip_nulls(v)))
                .collect(),
        ),
        other => other,
    }
}

/// `flock` on `<model env dir>/.model-switch.lock`, released on drop.
struct SwitchLock {
    _file: fs::File,
}

impl SwitchLock {
    fn try_take(model_env: &Path) -> Option<Self> {
        use std::os::fd::AsRawFd;
        let dir = model_env.parent()?;
        fs::create_dir_all(dir).ok()?;
        let file = fs::OpenOptions::new()
            .create(true)
            .truncate(false)
            .write(true)
            .open(dir.join(".model-switch.lock"))
            .ok()?;
        // SAFETY: flock on a descriptor we own; it is released when `file` closes.
        let rc = unsafe { libc::flock(file.as_raw_fd(), libc::LOCK_EX | libc::LOCK_NB) };
        (rc == 0).then_some(Self { _file: file })
    }
}

fn write_atomic(path: &Path, bytes: &[u8]) -> Result<(), ()> {
    let dir = path.parent().ok_or(())?;
    fs::create_dir_all(dir).map_err(|_| ())?;
    let name = path.file_name().ok_or(())?.to_string_lossy().into_owned();
    let tmp = dir.join(format!(".{name}.tmp-{}", std::process::id()));
    fs::write(&tmp, bytes).map_err(|_| ())?;
    if let Ok(file) = fs::File::open(&tmp) {
        let _ = file.sync_all();
    }
    fs::rename(&tmp, path).map_err(|_| {
        let _ = fs::remove_file(&tmp);
    })
}

/// Loopback-only GET. `None` when nothing answered.
async fn http_get(base: &str, path: &str) -> Option<(u16, Vec<u8>)> {
    let rest = base.strip_prefix("http://")?;
    let authority = rest.trim_end_matches('/');
    let (host, port) = authority.rsplit_once(':')?;
    if host != "127.0.0.1" && host != "localhost" {
        return None;
    }
    let port: u16 = port.parse().ok()?;
    let fut = async {
        let mut stream = TcpStream::connect((host, port)).await.ok()?;
        let req =
            format!("GET {path} HTTP/1.0\r\nHost: {host}:{port}\r\nConnection: close\r\n\r\n");
        stream.write_all(req.as_bytes()).await.ok()?;
        let mut buf = Vec::new();
        let mut tmp = [0u8; 8192];
        loop {
            let n = stream.read(&mut tmp).await.ok()?;
            if n == 0 {
                break;
            }
            if buf.len() + n > 1_048_576 {
                return None;
            }
            buf.extend_from_slice(&tmp[..n]);
        }
        let end = buf.windows(4).position(|w| w == b"\r\n\r\n")?;
        let head = String::from_utf8_lossy(&buf[..end]);
        let code: u16 = head
            .lines()
            .next()?
            .split_whitespace()
            .nth(1)?
            .parse()
            .ok()?;
        Some((code, buf[end + 4..].to_vec()))
    };
    tokio::time::timeout(Duration::from_secs(5), fut)
        .await
        .ok()
        .flatten()
}

#[cfg(test)]
mod tests {
    use super::*;

    const TOML: &str = r#"
[[model]]
id = "qwen3.5-9b-q5_k_m"
label = "Qwen3.5-9B Q5_K_M"
path = "~/models/Qwen3.5-9B-Q5_K_M.gguf"
ctx = 16384
args = ["--flash-attn", "on"]
"#;

    #[test]
    fn allowlist_parses_and_expands_home() {
        let list = parse_allowlist(TOML, Path::new("/home/pawel")).unwrap();
        assert_eq!(list.len(), 1);
        assert_eq!(
            list[0].path,
            PathBuf::from("/home/pawel/models/Qwen3.5-9B-Q5_K_M.gguf")
        );
        assert_eq!(list[0].args, vec!["--flash-attn", "on"]);
    }

    #[test]
    fn allowlist_refuses_unsafe_entries() {
        let home = Path::new("/home/pawel");
        let bad = [
            ("id = \"../x\"", "path = \"/m/a.gguf\""),
            ("id = \"Upper\"", "path = \"/m/a.gguf\""),
            ("id = \"a/b\"", "path = \"/m/a.gguf\""),
            ("id = \"ok\"", "path = \"relative.gguf\""),
            ("id = \"ok\"", "path = \"/m/a b.gguf\""),
            ("id = \"ok\"", "path = \"/m/../etc/a.gguf\""),
            ("id = \"ok\"", "path = \"/m/a.bin\""),
            ("id = \"ok\"", "path = \"/m/$HOME.gguf\""),
        ];
        for (id, path) in bad {
            let text = format!("[[model]]\n{id}\n{path}\nctx = 4096\n");
            assert!(parse_allowlist(&text, home).is_err(), "{id} {path}");
        }
        for args in [
            "[\"--port\", \"9\"]",
            "[\"--model=/x.gguf\"]",
            "[\"a b\"]",
            "[\"$(id)\"]",
            "[\"-m\"]",
        ] {
            let text = format!(
                "[[model]]\nid = \"ok\"\npath = \"/m/a.gguf\"\nctx = 4096\nargs = {args}\n"
            );
            assert!(parse_allowlist(&text, home).is_err(), "{args}");
        }
        let unknown = "[[model]]\nid = \"ok\"\npath = \"/m/a.gguf\"\nctx = 4096\nshell = \"x\"\n";
        assert!(parse_allowlist(unknown, home).is_err());
        let dup = "[[model]]\nid = \"a\"\npath = \"/m/a.gguf\"\nctx = 4096\n[[model]]\nid = \"a\"\npath = \"/m/b.gguf\"\nctx = 4096\n";
        assert!(parse_allowlist(dup, home).is_err());
        assert!(parse_allowlist("", home).is_err());
    }

    #[test]
    fn op_parsing_never_accepts_paths_or_args() {
        assert_eq!(parse_op("list"), Ok(LlamaOp::List));
        assert_eq!(
            parse_op(" switch qwen3.5-9b-q5_k_m "),
            Ok(LlamaOp::Switch("qwen3.5-9b-q5_k_m".into()))
        );
        assert_eq!(
            parse_op(r#"{"op":"switch","model":"a"}"#),
            Ok(LlamaOp::Switch("a".into()))
        );
        assert_eq!(
            parse_op(r#"{"model":"a"}"#),
            Ok(LlamaOp::Switch("a".into()))
        );
        assert_eq!(parse_op(r#"{"op":"list"}"#), Ok(LlamaOp::List));
        assert!(parse_op("switch /home/pawel/models/x.gguf").is_err());
        assert!(parse_op("switch ../x").is_err());
        assert!(parse_op("switch a --port 9").is_err());
        assert!(parse_op(r#"{"op":"switch","model":"a","args":["-ngl"]}"#).is_err());
        assert!(parse_op(r#"{"op":"switch","model":"/x.gguf"}"#).is_err());
        assert!(parse_op("restart everything").is_err());
        assert!(parse_op("").is_err());
    }

    #[test]
    fn quiet_hours_wrap_midnight() {
        let q = QuietHours::parse("23:00-07:00").unwrap();
        assert!(q.contains(23 * 60));
        assert!(q.contains(2 * 60));
        assert!(q.contains(6 * 60 + 59));
        assert!(!q.contains(7 * 60));
        assert!(!q.contains(14 * 60));
        let day = QuietHours::parse("12:00-13:00").unwrap();
        assert!(day.contains(12 * 60 + 30));
        assert!(!day.contains(13 * 60));
        assert!(QuietHours::parse("7-23").is_err());
        assert!(QuietHours::parse("07:00-07:00").is_err());
        assert!(QuietHours::parse("24:00-07:00").is_err());
        assert_eq!(q.display(), "23:00-07:00");
    }

    #[test]
    fn env_file_round_trips_through_the_env_parser() {
        let list = parse_allowlist(TOML, Path::new("/home/pawel")).unwrap();
        let text = render_model_env(&list[0], None);
        let map = parse_env_file(&text);
        assert_eq!(map["LLAMA_MODEL_ID"], "qwen3.5-9b-q5_k_m");
        assert_eq!(map["LLAMA_MODEL_LABEL"], "Qwen3.5-9B Q5_K_M");
        assert_eq!(
            map["LLAMA_MODEL"],
            "/home/pawel/models/Qwen3.5-9B-Q5_K_M.gguf"
        );
        assert_eq!(map["LLAMA_CTX"], "16384");
        assert_eq!(map["LLAMA_EXTRA_ARGS"], "--flash-attn on");
        assert!(!map.contains_key("LLAMA_BIN"));
        assert!(!map.contains_key("LD_LIBRARY_PATH"));
    }

    #[test]
    fn render_writes_default_bin_and_entry_binary_wins() {
        let list = parse_allowlist(TOML, Path::new("/home/pawel")).unwrap();
        let default = Path::new("/home/pawel/llama.cpp-build/bin/llama-server");
        let map = parse_env_file(&render_model_env(&list[0], Some(default)));
        assert_eq!(
            map["LLAMA_BIN"],
            "/home/pawel/llama.cpp-build/bin/llama-server"
        );
        let mut entry = list[0].clone();
        entry.binary = Some(PathBuf::from(
            "/home/pawel/llama.cpp-upstream-build/bin/llama-server",
        ));
        entry.ld_library_path = Some("/home/pawel/cuda-13.2.0/lib64".into());
        let map = parse_env_file(&render_model_env(&entry, Some(default)));
        assert_eq!(
            map["LLAMA_BIN"],
            "/home/pawel/llama.cpp-upstream-build/bin/llama-server"
        );
        assert_eq!(map["LD_LIBRARY_PATH"], "/home/pawel/cuda-13.2.0/lib64");
        assert_eq!(map["LLAMA_LIBRARY_PATH"], "/home/pawel/cuda-13.2.0/lib64");
    }

    #[test]
    fn allowlist_parses_optional_binary_and_ld_library_path() {
        let text = r#"
[[model]]
id = "bonsai-2.5-27b-q2_0"
label = "Ternary Bonsai 2.5 27B Q2_0"
path = "~/models/Ternary-Bonsai-2.5-27B-Q2_0.gguf"
ctx = 32768
binary = "~/llama.cpp-upstream-build/bin/llama-server"
ld_library_path = "/home/pawel/cuda-13.2.0/lib64"
args = []
"#;
        let list = parse_allowlist(text, Path::new("/home/pawel")).unwrap();
        assert_eq!(
            list[0].binary.as_deref(),
            Some(Path::new(
                "/home/pawel/llama.cpp-upstream-build/bin/llama-server"
            ))
        );
        assert_eq!(
            list[0].ld_library_path.as_deref(),
            Some("/home/pawel/cuda-13.2.0/lib64")
        );
        let home = Path::new("/home/pawel");
        for extra in [
            r#"binary = "relative/llama-server""#,
            r#"binary = "/bad bin/llama-server""#,
            r#"binary = "/tmp/../etc/llama-server""#,
            r#"ld_library_path = "rel/lib""#,
            r#"ld_library_path = "/opt/cuda lib""#,
        ] {
            let text =
                format!("[[model]]\nid = \"ok\"\npath = \"/m/a.gguf\"\nctx = 4096\n{extra}\n");
            assert!(parse_allowlist(&text, home).is_err(), "{extra}");
        }
    }

    #[test]
    fn allowlist_accepts_bin_and_library_path_aliases() {
        let text = r#"
[[model]]
id = "bonsai-2.5-27b-q2_0"
label = "Ternary Bonsai 2.5 27B Q2_0"
path = "/home/pawel/models/Ternary-Bonsai-2.5-27B-Q2_0.gguf"
ctx = 32768
bin = "/home/pawel/llama.cpp-upstream-build/bin/llama-server"
library_path = "/home/pawel/cuda-13.2.0/lib64"
args = ["--cache-type-k", "q4_0", "--min-p", "0", "-fa", "on"]
"#;
        let list = parse_allowlist(text, Path::new("/home/pawel")).unwrap();
        assert_eq!(
            list[0].binary.as_deref(),
            Some(Path::new(
                "/home/pawel/llama.cpp-upstream-build/bin/llama-server"
            ))
        );
        assert_eq!(
            list[0].ld_library_path.as_deref(),
            Some("/home/pawel/cuda-13.2.0/lib64")
        );
        let map = parse_env_file(&render_model_env(&list[0], None));
        assert_eq!(
            map["LLAMA_BIN"],
            "/home/pawel/llama.cpp-upstream-build/bin/llama-server"
        );
        assert_eq!(map["LLAMA_LIBRARY_PATH"], "/home/pawel/cuda-13.2.0/lib64");
        assert_eq!(map["LD_LIBRARY_PATH"], "/home/pawel/cuda-13.2.0/lib64");
        assert_eq!(
            map["LLAMA_EXTRA_ARGS"],
            "--cache-type-k q4_0 --min-p 0 -fa on"
        );
    }
}
