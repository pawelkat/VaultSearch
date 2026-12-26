//! Host config for the doorbell module. The file is
//! `~/.config/vault-doorbell/config.env` unless `VAULT_DOORBELL_CONFIG` is
//! set. A missing file or `VAULT_DOORBELL_ENABLE` other than `1` leaves the
//! worker off. `VAULT_DOORBELL_BRIDGE=1` enables the callback bridge on its
//! own (the two flags are independent). The process environment overrides
//! the file.

use std::collections::BTreeMap;
use std::path::PathBuf;
use std::time::Duration;

use vault_common::config::{load_env_file, merged};
use vault_common::session::BoxError;

use crate::keys::is_slug;
use crate::plan::{DEFAULT_TIMEOUT, MAX_TIMEOUT};
use crate::profile::{is_profile_slug, ProfileConfig, ProfileDelivery};
use crate::runner::{GrokExec, GrokPermission};

/// One worker. `proxy_url` is the Qwen chat proxy. It is empty for Grok.
#[derive(Debug, Clone)]
pub struct Settings {
    pub worker_id: String,
    pub device_id: String,
    pub runner_kind: String,
    pub proxy_url: String,
    pub state_dir: PathBuf,
    /// Used when the request omits `timeout`. Capped at [`MAX_TIMEOUT`].
    pub default_timeout: Duration,
    /// Vaultgram: scan `Agents/Requests/**` this often (also on start,
    /// after hub catch-up and on a `vault/notes/Agents/Requests/**`
    /// sample). `None` turns the note scan off.
    pub note_scan: Option<Duration>,
}

/// Default Vaultgram scan period.
pub const DEFAULT_NOTE_SCAN: Duration = Duration::from_secs(180);

/// `VAULT_DOORBELL_NOTES=0` turns the note scan off (default on);
/// `VAULT_DOORBELL_NOTE_SCAN_SECS` sets the period (30..=3600).
pub fn note_scan_from(file: &BTreeMap<String, String>) -> Option<Duration> {
    if file.get("VAULT_DOORBELL_NOTES").map(String::as_str) == Some("0") {
        return None;
    }
    let secs = file
        .get("VAULT_DOORBELL_NOTE_SCAN_SECS")
        .and_then(|s| s.trim().parse::<u64>().ok())
        .map(|s| s.clamp(30, 3600));
    Some(secs.map(Duration::from_secs).unwrap_or(DEFAULT_NOTE_SCAN))
}

/// Callback-bridge settings. Webhook URLs stay in `webhooks.env`, not here.
#[derive(Debug, Clone)]
pub struct BridgeSettings {
    pub webhooks_path: PathBuf,
    pub state_dir: PathBuf,
    /// Immediate POST attempts before waiting for the sweeper.
    pub burst: u32,
    pub initial_backoff: Duration,
    pub max_backoff: Duration,
    pub retry_interval: Duration,
    pub request_timeout: Duration,
    pub max_spool: usize,
    pub max_age: Duration,
}

impl BridgeSettings {
    pub fn production(webhooks_path: PathBuf, state_dir: PathBuf) -> Self {
        Self {
            webhooks_path,
            state_dir,
            burst: 4,
            initial_backoff: Duration::from_secs(1),
            max_backoff: Duration::from_secs(300),
            retry_interval: Duration::from_secs(15),
            request_timeout: Duration::from_secs(10),
            max_spool: 200,
            max_age: Duration::from_secs(7 * 24 * 3600),
        }
    }

    pub fn spool_dir(&self) -> PathBuf {
        self.state_dir.join("spool")
    }

    pub fn seen_dir(&self) -> PathBuf {
        self.state_dir.join("bridge-seen")
    }

    pub fn lock_path(&self) -> PathBuf {
        self.state_dir.join("bridge.lock")
    }
}

/// Qwen is optional: a host with no local model (a phone) leaves
/// `VAULT_DOORBELL_WORKER` unset and enables only the Grok worker. At least
/// one of the two is required when the module is on.
#[derive(Debug, Clone)]
pub struct Host {
    pub qwen: Option<Settings>,
    pub grok: Option<GrokWorker>,
    /// Grok was requested but not configured well enough to start.
    /// The Qwen worker still starts.
    pub grok_skip: Option<String>,
    pub llama: Option<LlamaWorker>,
    /// The llama worker was requested but could not start. Others still do.
    pub llama_skip: Option<String>,
}

/// `LlamaSwitch` worker. Every value is host-local config.
#[derive(Debug, Clone)]
pub struct LlamaWorker {
    pub settings: Settings,
    pub switch: crate::llama::LlamaSwitch,
}

#[derive(Debug, Clone)]
pub struct GrokWorker {
    pub settings: Settings,
    pub bin: String,
    pub workdir: String,
    /// `--max-turns` when the request is approved and `from` is trusted.
    pub max_turns_approved: u32,
    /// Request `from` values that may use `max_turns_approved`.
    pub trusted_senders: Vec<String>,
    /// Directories an approved run may edit, besides the grok workdir.
    pub allow_dirs: Vec<String>,
    /// Extra `--allow` rules for an approved trusted run.
    pub allow_rules: Vec<String>,
    /// `VAULT_DOORBELL_GROK_PERMISSION_MODE`: `restricted` (default) or
    /// `full`. Applies to approved runs from trusted senders only.
    pub permission: GrokPermission,
    /// `VAULT_DOORBELL_GROK_OUTPUT` and `VAULT_DOORBELL_GROK_FINISH_GRACE_SECS`.
    pub exec: GrokExec,
    /// `VAULT_DOORBELL_GROK_DIAG` as the process reads it: `off` (unset or
    /// anything but the two values below), `1` or `pong`.
    pub diag_mode: &'static str,
    /// Optional named TOML permission profile (`VAULT_DOORBELL_GROK_PERMISSION_PROFILE`).
    pub profile: Option<ProfileConfig>,
}

const KEYS: &[&str] = &[
    "VAULT_DOORBELL_ENABLE",
    "VAULT_DOORBELL_WORKER",
    "VAULT_DOORBELL_DEVICE",
    "VAULT_DOORBELL_RUNNER",
    "VAULT_DOORBELL_PROXY",
    "VAULT_DOORBELL_STATE_DIR",
    "VAULT_DOORBELL_NOTES",
    "VAULT_DOORBELL_NOTE_SCAN_SECS",
    "VAULT_DOORBELL_GROK_ENABLE",
    "VAULT_DOORBELL_GROK_WORKER",
    "VAULT_DOORBELL_GROK_WORKDIR",
    "VAULT_DOORBELL_GROK_BIN",
    "VAULT_DOORBELL_GROK_TIMEOUT_SECS",
    "VAULT_DOORBELL_GROK_MAX_TURNS_APPROVED",
    "VAULT_DOORBELL_GROK_TRUSTED_SENDERS",
    "VAULT_DOORBELL_GROK_ALLOW_DIRS",
    "VAULT_DOORBELL_GROK_ALLOW_RULES",
    "VAULT_DOORBELL_GROK_PERMISSION_MODE",
    "VAULT_DOORBELL_GROK_PERMISSION_PROFILE",
    "VAULT_DOORBELL_GROK_PROFILES_DIR",
    "VAULT_DOORBELL_GROK_PROFILE_DELIVERY",
    "VAULT_DOORBELL_GROK_DIAG",
    "VAULT_DOORBELL_GROK_OUTPUT",
    "VAULT_DOORBELL_GROK_FINISH_GRACE_SECS",
    "VAULT_DOORBELL_LLAMA_ENABLE",
    "VAULT_DOORBELL_LLAMA_WORKER",
    "VAULT_DOORBELL_LLAMA_MODELS",
    "VAULT_DOORBELL_LLAMA_MODEL_ENV",
    "VAULT_DOORBELL_LLAMA_UNIT",
    "VAULT_DOORBELL_LLAMA_URL",
    "VAULT_DOORBELL_LLAMA_HEALTH_SECS",
    "VAULT_DOORBELL_LLAMA_MAX_MODELS",
    "VAULT_DOORBELL_LLAMA_TRUSTED_SENDERS",
    "VAULT_DOORBELL_LLAMA_QUIET_HOURS",
    "VAULT_DOORBELL_LLAMA_SYSTEMCTL",
    "VAULT_DOORBELL_LLAMA_BIN",
];

pub fn load() -> Result<Option<Host>, BoxError> {
    let path = config_path();
    let file = load_env_file(&path)?;
    let mut resolved = BTreeMap::new();
    for key in KEYS {
        if let Some(value) = merged(&file, key) {
            resolved.insert((*key).to_string(), value);
        }
    }
    host_from(&resolved)
}

/// Build the host from an already-resolved key map. Does not read the
/// process environment, so tests can pass a map directly.
pub fn host_from(file: &BTreeMap<String, String>) -> Result<Option<Host>, BoxError> {
    let enable = file
        .get("VAULT_DOORBELL_ENABLE")
        .map(String::as_str)
        .unwrap_or("0");
    if enable != "1" {
        return Ok(None);
    }
    let device_id = required(file, "VAULT_DOORBELL_DEVICE")?;
    if !is_slug(&device_id) {
        return Err(format!("VAULT_DOORBELL_DEVICE {device_id:?} is not a slug").into());
    }
    let grok_only = file
        .get("VAULT_DOORBELL_WORKER")
        .is_none_or(|v| v.is_empty())
        && file.get("VAULT_DOORBELL_GROK_ENABLE").map(String::as_str) == Some("1");
    let qwen_cfg = if grok_only {
        None
    } else {
        let worker_id = required(file, "VAULT_DOORBELL_WORKER")?;
        let runner_kind = required(file, "VAULT_DOORBELL_RUNNER")?;
        let proxy_url = required(file, "VAULT_DOORBELL_PROXY")?;
        if !is_slug(&worker_id) {
            return Err(format!("VAULT_DOORBELL_WORKER {worker_id:?} is not a slug").into());
        }
        if runner_kind != "QwenProxy" {
            return Err(format!("runner {runner_kind} is not implemented").into());
        }
        Some((worker_id, runner_kind, proxy_url))
    };
    let state_dir = file
        .get("VAULT_DOORBELL_STATE_DIR")
        .map(PathBuf::from)
        .unwrap_or_else(|| home().join(".local/share/vault-doorbell"));
    let qwen_id = qwen_cfg.as_ref().map(|(id, _, _)| id.clone());
    let qwen = qwen_cfg.map(|(worker_id, runner_kind, proxy_url)| Settings {
        worker_id,
        device_id: device_id.clone(),
        runner_kind,
        proxy_url,
        state_dir: state_dir.clone(),
        default_timeout: DEFAULT_TIMEOUT,
        note_scan: note_scan_from(file),
    });
    let (grok, grok_skip) = grok_worker(
        file,
        &device_id,
        qwen_id.as_deref().unwrap_or(""),
        &state_dir,
    );
    let taken: Vec<&str> = qwen_id
        .as_deref()
        .into_iter()
        .chain(grok.as_ref().map(|g| g.settings.worker_id.as_str()))
        .collect();
    let (llama, llama_skip) = match llama_worker(file, &device_id, &taken, &state_dir, &home()) {
        Ok(llama) => (llama, None),
        Err(reason) => (None, Some(reason)),
    };
    Ok(Some(Host {
        qwen,
        grok,
        grok_skip,
        llama,
        llama_skip,
    }))
}

/// The `LlamaSwitch` settings for `vault-events llama` on the host. Needs
/// `VAULT_DOORBELL_DEVICE` and `VAULT_DOORBELL_LLAMA_ENABLE=1` in the same
/// config file the worker reads.
pub fn load_llama() -> Result<crate::llama::LlamaSwitch, BoxError> {
    let file = load_env_file(&config_path())?;
    let mut resolved = BTreeMap::new();
    for key in KEYS {
        if let Some(value) = merged(&file, key) {
            resolved.insert((*key).to_string(), value);
        }
    }
    let device_id = required(&resolved, "VAULT_DOORBELL_DEVICE")?;
    if !is_slug(&device_id) {
        return Err(format!("VAULT_DOORBELL_DEVICE {device_id:?} is not a slug").into());
    }
    let state = state_dir(&resolved);
    match llama_worker(&resolved, &device_id, &[], &state, &home()) {
        Ok(Some(worker)) => Ok(worker.switch),
        Ok(None) => Err("VAULT_DOORBELL_LLAMA_ENABLE is not 1".into()),
        Err(reason) => Err(reason.into()),
    }
}

const DEFAULT_LLAMA_HEALTH: Duration = Duration::from_secs(300);

/// `Ok(None)` when `VAULT_DOORBELL_LLAMA_ENABLE` is not `1`. `Err` is a
/// reason to log; the other workers still start.
pub fn llama_worker(
    file: &BTreeMap<String, String>,
    device_id: &str,
    taken: &[&str],
    state_dir: &std::path::Path,
    home: &std::path::Path,
) -> Result<Option<LlamaWorker>, String> {
    if file.get("VAULT_DOORBELL_LLAMA_ENABLE").map(String::as_str) != Some("1") {
        return Ok(None);
    }
    let worker_id = file
        .get("VAULT_DOORBELL_LLAMA_WORKER")
        .cloned()
        .unwrap_or_else(|| format!("{device_id}-llama"));
    if !is_slug(&worker_id) {
        return Err(format!(
            "VAULT_DOORBELL_LLAMA_WORKER {worker_id:?} is not a slug"
        ));
    }
    if taken.contains(&worker_id.as_str()) {
        return Err("llama worker id matches another worker id".into());
    }
    let path_key = |key: &str, default: &str| -> PathBuf {
        let text = file
            .get(key)
            .cloned()
            .unwrap_or_else(|| default.to_string());
        match text.strip_prefix("~/") {
            Some(rest) => home.join(rest),
            None => PathBuf::from(text),
        }
    };
    let allowlist_path = path_key(
        "VAULT_DOORBELL_LLAMA_MODELS",
        "~/.config/llama-server/models.toml",
    );
    let model_env = path_key(
        "VAULT_DOORBELL_LLAMA_MODEL_ENV",
        "~/.config/llama-server/model.env",
    );
    if !allowlist_path.is_absolute() || !model_env.is_absolute() {
        return Err("VAULT_DOORBELL_LLAMA_MODELS and _MODEL_ENV must be absolute".into());
    }
    let default_bin = path_key(
        "VAULT_DOORBELL_LLAMA_BIN",
        "~/llama.cpp-build/bin/llama-server",
    );
    if !default_bin.is_absolute() {
        return Err("VAULT_DOORBELL_LLAMA_BIN must be an absolute path".into());
    }
    // Refuse to start with a broken allowlist instead of failing per request.
    crate::llama::load_allowlist(&allowlist_path, home)?;
    let unit = file
        .get("VAULT_DOORBELL_LLAMA_UNIT")
        .cloned()
        .unwrap_or_else(|| "llama-server.service".into());
    if !unit_ok(&unit) {
        return Err(format!(
            "VAULT_DOORBELL_LLAMA_UNIT {unit:?} is not a .service name"
        ));
    }
    let llama_url = file
        .get("VAULT_DOORBELL_LLAMA_URL")
        .cloned()
        .unwrap_or_else(|| "http://127.0.0.1:8080".into());
    if !loopback_url_ok(&llama_url) {
        return Err("VAULT_DOORBELL_LLAMA_URL must be http://127.0.0.1:<port>".into());
    }
    let health_timeout = match file.get("VAULT_DOORBELL_LLAMA_HEALTH_SECS") {
        None => DEFAULT_LLAMA_HEALTH,
        Some(text) => {
            let secs: u64 = text
                .parse()
                .map_err(|_| "VAULT_DOORBELL_LLAMA_HEALTH_SECS is not a number".to_string())?;
            if !(5..=900).contains(&secs) {
                return Err("VAULT_DOORBELL_LLAMA_HEALTH_SECS must be 5..=900".into());
            }
            Duration::from_secs(secs)
        }
    };
    let max_models = match file.get("VAULT_DOORBELL_LLAMA_MAX_MODELS") {
        None => 1,
        Some(text) => {
            let n: u32 = text
                .parse()
                .map_err(|_| "VAULT_DOORBELL_LLAMA_MAX_MODELS is not a number".to_string())?;
            if n < 1 {
                return Err("VAULT_DOORBELL_LLAMA_MAX_MODELS must be >= 1".into());
            }
            n
        }
    };
    let trusted_senders = parse_slug_list(
        file.get("VAULT_DOORBELL_LLAMA_TRUSTED_SENDERS")
            .map(String::as_str),
        "VAULT_DOORBELL_LLAMA_TRUSTED_SENDERS",
    )?;
    let quiet_hours = match file.get("VAULT_DOORBELL_LLAMA_QUIET_HOURS") {
        None => None,
        Some(text) => Some(
            crate::llama::QuietHours::parse(text)
                .map_err(|e| format!("VAULT_DOORBELL_LLAMA_QUIET_HOURS: {e}"))?,
        ),
    };
    let systemctl = file
        .get("VAULT_DOORBELL_LLAMA_SYSTEMCTL")
        .cloned()
        .unwrap_or_else(|| "systemctl".into());
    // Two health waits (switch and rollback) plus stop/start.
    let default_timeout = (health_timeout * 2 + Duration::from_secs(120)).min(MAX_TIMEOUT);
    Ok(Some(LlamaWorker {
        settings: Settings {
            worker_id,
            device_id: device_id.to_string(),
            runner_kind: "LlamaSwitch".into(),
            proxy_url: String::new(),
            state_dir: state_dir.to_path_buf(),
            default_timeout,
            note_scan: note_scan_from(file),
        },
        switch: crate::llama::LlamaSwitch {
            device_id: device_id.to_string(),
            allowlist_path,
            home: home.to_path_buf(),
            model_env,
            unit,
            systemctl,
            llama_url,
            health_timeout,
            poll: Duration::from_millis(500),
            max_models,
            trusted_senders,
            quiet_hours,
            clock: std::sync::Arc::new(crate::llama::local_minute_of_day),
            default_bin,
        },
    }))
}

fn unit_ok(unit: &str) -> bool {
    unit.len() <= 100
        && unit.ends_with(".service")
        && unit.len() > ".service".len()
        && unit
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_' | b'.' | b'@'))
}

fn loopback_url_ok(url: &str) -> bool {
    let Some(rest) = url.strip_prefix("http://") else {
        return false;
    };
    let rest = rest.trim_end_matches('/');
    match rest.rsplit_once(':') {
        Some((host, port)) => {
            matches!(host, "127.0.0.1" | "localhost") && port.parse::<u16>().is_ok()
        }
        None => false,
    }
}

fn parse_slug_list(text: Option<&str>, key: &str) -> Result<Vec<String>, String> {
    let Some(text) = text else {
        return Ok(vec!["koder".into()]);
    };
    let mut out = Vec::new();
    for part in text.split(',') {
        let slug = part.trim();
        if slug.is_empty() {
            continue;
        }
        if !is_slug(slug) {
            return Err(format!("{key} has {slug:?} which is not a slug"));
        }
        if !out.iter().any(|have| have == slug) {
            out.push(slug.to_string());
        }
    }
    Ok(out)
}

fn grok_worker(
    file: &BTreeMap<String, String>,
    device_id: &str,
    qwen_id: &str,
    state_dir: &std::path::Path,
) -> (Option<GrokWorker>, Option<String>) {
    if file.get("VAULT_DOORBELL_GROK_ENABLE").map(String::as_str) != Some("1") {
        return (None, None);
    }
    let worker_id = file
        .get("VAULT_DOORBELL_GROK_WORKER")
        .cloned()
        .unwrap_or_else(|| "towerx-grok".into());
    if !is_slug(&worker_id) {
        return (
            None,
            Some(format!(
                "VAULT_DOORBELL_GROK_WORKER {worker_id:?} is not a slug"
            )),
        );
    }
    if worker_id == qwen_id {
        return (
            None,
            Some("grok worker id matches the qwen worker id".into()),
        );
    }
    let Some(workdir) = file.get("VAULT_DOORBELL_GROK_WORKDIR").cloned() else {
        return (None, Some("VAULT_DOORBELL_GROK_WORKDIR is required".into()));
    };
    let bin = file
        .get("VAULT_DOORBELL_GROK_BIN")
        .cloned()
        .unwrap_or_else(|| home().join(".grok/bin/grok").to_string_lossy().into_owned());
    let default_timeout = match file.get("VAULT_DOORBELL_GROK_TIMEOUT_SECS") {
        None => DEFAULT_GROK_TIMEOUT,
        Some(text) => match parse_timeout(text) {
            Ok(timeout) => timeout,
            Err(err) => return (None, Some(err)),
        },
    };
    let max_turns_approved = match parse_max_turns(
        file.get("VAULT_DOORBELL_GROK_MAX_TURNS_APPROVED")
            .map(String::as_str),
    ) {
        Ok(n) => n,
        Err(err) => return (None, Some(err)),
    };
    let trusted_senders = match parse_trusted(
        file.get("VAULT_DOORBELL_GROK_TRUSTED_SENDERS")
            .map(String::as_str),
    ) {
        Ok(list) => list,
        Err(err) => return (None, Some(err)),
    };
    let allow_dirs = match parse_allow_dirs(
        file.get("VAULT_DOORBELL_GROK_ALLOW_DIRS")
            .map(String::as_str),
    ) {
        Ok(list) => list,
        Err(err) => return (None, Some(err)),
    };
    let allow_rules = match parse_allow_rules(
        file.get("VAULT_DOORBELL_GROK_ALLOW_RULES")
            .map(String::as_str),
    ) {
        Ok(list) => list,
        Err(err) => return (None, Some(err)),
    };
    let permission = match file.get("VAULT_DOORBELL_GROK_PERMISSION_MODE") {
        None => GrokPermission::Restricted,
        Some(text) => match GrokPermission::parse(text) {
            Some(mode) => mode,
            None => {
                return (
                    None,
                    Some("VAULT_DOORBELL_GROK_PERMISSION_MODE must be restricted or full".into()),
                );
            }
        },
    };
    let exec = match grok_exec(file) {
        Ok(exec) => exec,
        Err(err) => return (None, Some(err)),
    };
    let profile = match parse_profile(file) {
        Ok(profile) => profile,
        Err(err) => return (None, Some(err)),
    };
    (
        Some(GrokWorker {
            settings: Settings {
                worker_id,
                device_id: device_id.to_string(),
                runner_kind: "GrokCli".into(),
                proxy_url: String::new(),
                state_dir: state_dir.to_path_buf(),
                default_timeout,
                note_scan: note_scan_from(file),
            },
            bin,
            workdir,
            max_turns_approved,
            trusted_senders,
            allow_dirs,
            allow_rules,
            permission,
            exec,
            diag_mode: diag_mode_from(file),
            profile,
        }),
        None,
    )
}

fn parse_profile(file: &BTreeMap<String, String>) -> Result<Option<ProfileConfig>, String> {
    let name = match file
        .get("VAULT_DOORBELL_GROK_PERMISSION_PROFILE")
        .map(|v| v.trim())
    {
        None | Some("") => return Ok(None),
        Some(name) => name,
    };
    if !is_profile_slug(name) {
        return Err(format!(
            "VAULT_DOORBELL_GROK_PERMISSION_PROFILE {name:?} is not a slug"
        ));
    }
    let profiles_dir = match file
        .get("VAULT_DOORBELL_GROK_PROFILES_DIR")
        .map(|v| v.trim())
        .filter(|v| !v.is_empty())
    {
        Some(dir) => {
            if dir.contains(['\0', '\n', '\r'])
                || std::path::Path::new(dir)
                    .components()
                    .any(|component| matches!(component, std::path::Component::ParentDir))
            {
                return Err("VAULT_DOORBELL_GROK_PROFILES_DIR has an unsafe path".into());
            }
            PathBuf::from(dir)
        }
        None => home().join(".config/vault-doorbell/grok-profiles"),
    };
    let delivery = match file.get("VAULT_DOORBELL_GROK_PROFILE_DELIVERY") {
        None => ProfileDelivery::CliFlags,
        Some(text) => ProfileDelivery::parse(text).ok_or_else(|| {
            "VAULT_DOORBELL_GROK_PROFILE_DELIVERY must be cli-flags, config-path, or workdir-trust"
                .to_string()
        })?,
    };
    Ok(Some(ProfileConfig {
        name: name.to_string(),
        profiles_dir,
        delivery,
    }))
}

/// `VAULT_DOORBELL_GROK_OUTPUT` is `stream-json` (default) or `plain`.
/// `VAULT_DOORBELL_GROK_FINISH_GRACE_SECS` (1 to 3600, default 20) is how
/// long grok may take to exit after its `result` line.
fn grok_exec(file: &BTreeMap<String, String>) -> Result<GrokExec, String> {
    let mut exec = GrokExec::default();
    match merged(file, "VAULT_DOORBELL_GROK_OUTPUT")
        .map(|v| v.trim().to_ascii_lowercase())
        .as_deref()
    {
        None | Some("") | Some("stream-json") => {}
        Some("plain") => exec.stream_json = false,
        Some(_) => {
            return Err("VAULT_DOORBELL_GROK_OUTPUT must be stream-json or plain".into());
        }
    }
    if let Some(text) = merged(file, "VAULT_DOORBELL_GROK_FINISH_GRACE_SECS") {
        match text.trim().parse::<u64>() {
            Ok(secs) if (1..=3600).contains(&secs) => {
                exec.finish_grace = Duration::from_secs(secs);
            }
            _ => {
                return Err(
                    "VAULT_DOORBELL_GROK_FINISH_GRACE_SECS must be a number from 1 to 3600".into(),
                );
            }
        }
    }
    Ok(exec)
}

/// Missing `VAULT_DOORBELL_GROK_TIMEOUT_SECS` uses 30 minutes, not the
/// Qwen default. A set value is still capped at [`MAX_TIMEOUT`].
const DEFAULT_GROK_TIMEOUT: Duration = Duration::from_secs(1800);
const DEFAULT_GROK_MAX_TURNS: u32 = 30;

fn parse_max_turns(text: Option<&str>) -> Result<u32, String> {
    let Some(text) = text else {
        return Ok(DEFAULT_GROK_MAX_TURNS);
    };
    let n: u32 = text
        .parse()
        .map_err(|_| "VAULT_DOORBELL_GROK_MAX_TURNS_APPROVED is not a number".to_string())?;
    if n < 1 {
        return Err("VAULT_DOORBELL_GROK_MAX_TURNS_APPROVED must be >= 1".into());
    }
    Ok(n)
}

fn parse_allow_dirs(text: Option<&str>) -> Result<Vec<String>, String> {
    let Some(text) = text else {
        return Ok(Vec::new());
    };
    let text = text.trim();
    if text.is_empty() {
        return Ok(Vec::new());
    }
    let mut out = Vec::new();
    for part in text.split(',') {
        let part = part.trim();
        if part.is_empty()
            || part.contains(['\0', '\n', '\r'])
            || std::path::Path::new(part)
                .components()
                .any(|component| matches!(component, std::path::Component::ParentDir))
        {
            return Err("VAULT_DOORBELL_GROK_ALLOW_DIRS has an unsafe path".into());
        }
        out.push(part.to_string());
    }
    Ok(out)
}

fn parse_allow_rules(text: Option<&str>) -> Result<Vec<String>, String> {
    let Some(text) = text else {
        return Ok(Vec::new());
    };
    if text.contains(['\0', '\n', '\r', '`']) {
        return Err("VAULT_DOORBELL_GROK_ALLOW_RULES has a rejected rule".into());
    }
    let text = text.trim();
    if text.is_empty() {
        return Ok(Vec::new());
    }
    let mut out = Vec::new();
    for part in text.split(';') {
        let rule = part.trim();
        if rule.is_empty() {
            continue;
        }
        if !is_allow_rule(rule) {
            return Err("VAULT_DOORBELL_GROK_ALLOW_RULES has a rejected rule".into());
        }
        out.push(rule.to_string());
    }
    Ok(out)
}

fn is_allow_rule(rule: &str) -> bool {
    let Some(rest) = rule
        .strip_prefix("Bash(")
        .or_else(|| rule.strip_prefix("Edit("))
        .or_else(|| rule.strip_prefix("Write("))
        .or_else(|| rule.strip_prefix("Read("))
    else {
        return false;
    };
    let Some(inner) = rest.strip_suffix(')') else {
        return false;
    };
    if inner.is_empty() || inner.contains(['(', ')']) {
        return false;
    }
    if rule.starts_with("Bash(") && bash_rule_rejected(inner) {
        return false;
    }
    true
}

/// `Bash(*)`, `Bash(sudo*)`, and `Bash(rm*)` stay rejected, including a
/// space before the star. `rmdir` is not `rm`.
fn bash_rule_rejected(inner: &str) -> bool {
    let cmd = inner.trim();
    if cmd == "*" {
        return true;
    }
    let Some(head) = cmd.split_whitespace().next() else {
        return true;
    };
    let bare = head.trim_end_matches('*');
    bare == "sudo" || bare == "rm"
}

/// Used when `VAULT_DOORBELL_GROK_TRUSTED_SENDERS` is unset. An explicit
/// value replaces this list completely. An explicit empty value means nobody.
const DEFAULT_GROK_TRUSTED: &[&str] = &["koder", "grok-bot", "ontek", "embruster", "coordek"];

fn parse_trusted(text: Option<&str>) -> Result<Vec<String>, String> {
    let Some(text) = text else {
        return Ok(DEFAULT_GROK_TRUSTED
            .iter()
            .copied()
            .map(str::to_string)
            .collect());
    };
    let mut out = Vec::new();
    for part in text.split(',') {
        let slug = part.trim();
        if slug.is_empty() {
            continue;
        }
        if !is_slug(slug) {
            return Err(format!(
                "VAULT_DOORBELL_GROK_TRUSTED_SENDERS has {slug:?} which is not a slug"
            ));
        }
        if !out.iter().any(|have| have == slug) {
            out.push(slug.to_string());
        }
    }
    Ok(out)
}

fn parse_timeout(text: &str) -> Result<Duration, String> {
    let secs: u64 = text
        .parse()
        .map_err(|_| "VAULT_DOORBELL_GROK_TIMEOUT_SECS is not a number".to_string())?;
    let cap = MAX_TIMEOUT.as_secs();
    if !(1..=cap).contains(&secs) {
        return Err(format!(
            "VAULT_DOORBELL_GROK_TIMEOUT_SECS must be 1..={cap}"
        ));
    }
    Ok(Duration::from_secs(secs))
}

fn required(file: &BTreeMap<String, String>, key: &str) -> Result<String, BoxError> {
    file.get(key)
        .cloned()
        .filter(|v| !v.is_empty())
        .ok_or_else(|| format!("{key} is required when the doorbell is enabled").into())
}

pub fn load_bridge() -> Result<Option<BridgeSettings>, BoxError> {
    let file = load_config_file()?;
    let enable = merged(&file, "VAULT_DOORBELL_BRIDGE").unwrap_or_else(|| "0".into());
    if enable != "1" {
        return Ok(None);
    }
    Ok(Some(BridgeSettings::production(
        webhooks_path(),
        state_dir(&file),
    )))
}

fn load_config_file() -> Result<BTreeMap<String, String>, BoxError> {
    Ok(load_env_file(&config_path())?)
}

fn state_dir(file: &BTreeMap<String, String>) -> PathBuf {
    merged(file, "VAULT_DOORBELL_STATE_DIR")
        .map(PathBuf::from)
        .unwrap_or_else(|| home().join(".local/share/vault-doorbell"))
}

/// The effective diagnostics mode of a resolved key map: `off` unless the
/// value is `1` or `pong`.
fn diag_mode_from(file: &BTreeMap<String, String>) -> &'static str {
    match file
        .get("VAULT_DOORBELL_GROK_DIAG")
        .map(|v| v.trim().to_ascii_lowercase())
        .as_deref()
    {
        Some("1") => "1",
        Some("pong") => "pong",
        _ => "off",
    }
}

/// `VAULT_DOORBELL_GROK_DIAG` (config file or environment): `1` logs the
/// startup diagnostics, `pong` also runs one real grok job.
pub fn grok_diag_mode() -> Option<String> {
    let file = load_env_file(&config_path()).ok()?;
    merged(&file, "VAULT_DOORBELL_GROK_DIAG")
        .map(|v| v.trim().to_ascii_lowercase())
        .filter(|v| v == "1" || v == "pong")
}

pub fn config_path() -> PathBuf {
    std::env::var_os("VAULT_DOORBELL_CONFIG")
        .map(PathBuf::from)
        .unwrap_or_else(|| home().join(".config/vault-doorbell/config.env"))
}

pub fn webhooks_path() -> PathBuf {
    std::env::var_os("VAULT_DOORBELL_WEBHOOKS")
        .map(PathBuf::from)
        .unwrap_or_else(|| home().join(".config/vault-doorbell/webhooks.env"))
}

pub(crate) fn home() -> PathBuf {
    std::env::var_os("HOME")
        .map(PathBuf::from)
        .unwrap_or_else(|| PathBuf::from("."))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn qwen_map() -> BTreeMap<String, String> {
        BTreeMap::from([
            ("VAULT_DOORBELL_ENABLE".into(), "1".into()),
            ("VAULT_DOORBELL_WORKER".into(), "towerx-qwen".into()),
            ("VAULT_DOORBELL_DEVICE".into(), "towerx".into()),
            ("VAULT_DOORBELL_RUNNER".into(), "QwenProxy".into()),
            (
                "VAULT_DOORBELL_PROXY".into(),
                "http://127.0.0.1:8082".into(),
            ),
        ])
    }

    #[test]
    fn qwen_keys_alone_start_only_qwen() {
        let host = host_from(&qwen_map()).unwrap().unwrap();
        assert_eq!(host.qwen.as_ref().unwrap().worker_id, "towerx-qwen");
        assert_eq!(host.qwen.as_ref().unwrap().runner_kind, "QwenProxy");
        assert!(host.grok.is_none());
        assert!(host.grok_skip.is_none());
        assert_eq!(
            host.qwen.as_ref().unwrap().default_timeout,
            Duration::from_secs(180)
        );
    }

    #[test]
    fn disabled_module_is_off() {
        let mut map = qwen_map();
        map.insert("VAULT_DOORBELL_ENABLE".into(), "0".into());
        assert!(host_from(&map).unwrap().is_none());
    }

    #[test]
    fn grok_only_host_has_no_qwen_worker() {
        let map = BTreeMap::from([
            ("VAULT_DOORBELL_ENABLE".into(), "1".into()),
            ("VAULT_DOORBELL_DEVICE".into(), "s24-termux".into()),
            ("VAULT_DOORBELL_GROK_ENABLE".into(), "1".into()),
            ("VAULT_DOORBELL_GROK_WORKER".into(), "s24-grok".into()),
            ("VAULT_DOORBELL_GROK_WORKDIR".into(), "/tmp/gw".into()),
            ("VAULT_DOORBELL_NOTE_SCAN_SECS".into(), "60".into()),
        ]);
        let host = host_from(&map).unwrap().unwrap();
        assert!(host.qwen.is_none());
        let grok = host.grok.unwrap();
        assert_eq!(grok.settings.worker_id, "s24-grok");
        assert_eq!(grok.settings.note_scan, Some(Duration::from_secs(60)));
        // Without Grok, a missing WORKER is still an error.
        let mut bare = map.clone();
        bare.remove("VAULT_DOORBELL_GROK_ENABLE");
        assert!(host_from(&bare).is_err());
        // Scan off.
        let mut off = map;
        off.insert("VAULT_DOORBELL_NOTES".into(), "0".into());
        assert!(host_from(&off)
            .unwrap()
            .unwrap()
            .grok
            .unwrap()
            .settings
            .note_scan
            .is_none());
    }

    #[test]
    fn grok_is_additive_and_a_bad_grok_key_keeps_qwen() {
        let mut map = qwen_map();
        map.insert("VAULT_DOORBELL_GROK_ENABLE".into(), "1".into());
        map.insert("VAULT_DOORBELL_GROK_WORKER".into(), "towerx-grok".into());
        map.insert(
            "VAULT_DOORBELL_GROK_WORKDIR".into(),
            "/tmp/grok-work".into(),
        );
        map.insert("VAULT_DOORBELL_GROK_BIN".into(), "/usr/bin/grok".into());
        map.insert("VAULT_DOORBELL_GROK_TIMEOUT_SECS".into(), "90".into());
        let host = host_from(&map).unwrap().unwrap();
        let grok = host.grok.unwrap();
        assert_eq!(grok.settings.worker_id, "towerx-grok");
        assert_eq!(grok.settings.runner_kind, "GrokCli");
        assert_eq!(grok.settings.device_id, "towerx");
        assert_eq!(grok.bin, "/usr/bin/grok");
        assert_eq!(grok.workdir, "/tmp/grok-work");
        assert_eq!(grok.settings.default_timeout, Duration::from_secs(90));
        assert_eq!(grok.max_turns_approved, 30);
        assert_eq!(
            grok.trusted_senders,
            vec![
                "koder".to_string(),
                "grok-bot".to_string(),
                "ontek".to_string(),
                "embruster".to_string(),
                "coordek".to_string(),
            ]
        );
        assert!(grok.allow_dirs.is_empty());
        assert!(grok.allow_rules.is_empty());
        assert!(grok.settings.proxy_url.is_empty());
        assert!(host.grok_skip.is_none());

        map.remove("VAULT_DOORBELL_GROK_WORKDIR");
        let host = host_from(&map).unwrap().unwrap();
        assert!(host.grok.is_none());
        assert_eq!(host.qwen.as_ref().unwrap().worker_id, "towerx-qwen");
        assert!(host.grok_skip.unwrap().contains("WORKDIR"));
    }

    #[test]
    fn grok_defaults_are_thirty_minutes_thirty_turns_and_the_sender_list() {
        let mut map = qwen_map();
        map.insert("VAULT_DOORBELL_GROK_ENABLE".into(), "1".into());
        map.insert(
            "VAULT_DOORBELL_GROK_WORKDIR".into(),
            "/tmp/grok-work".into(),
        );
        let host = host_from(&map).unwrap().unwrap();
        let grok = host.grok.unwrap();
        assert_eq!(grok.settings.default_timeout, Duration::from_secs(1800));
        assert_eq!(grok.max_turns_approved, 30);
        assert_eq!(
            grok.trusted_senders,
            vec![
                "koder".to_string(),
                "grok-bot".to_string(),
                "ontek".to_string(),
                "embruster".to_string(),
                "coordek".to_string(),
            ]
        );
        assert!(grok.allow_rules.is_empty());

        map.insert("VAULT_DOORBELL_GROK_MAX_TURNS_APPROVED".into(), "8".into());
        map.insert(
            "VAULT_DOORBELL_GROK_TRUSTED_SENDERS".into(),
            "koder, grok-bot".into(),
        );
        map.insert("VAULT_DOORBELL_GROK_TIMEOUT_SECS".into(), "1800".into());
        map.insert(
            "VAULT_DOORBELL_GROK_ALLOW_DIRS".into(),
            "/home/pawel/projects/VaultSearch, /home/pawel/Obsidian/Vault".into(),
        );
        let grok = host_from(&map).unwrap().unwrap().grok.unwrap();
        assert_eq!(grok.max_turns_approved, 8);
        assert_eq!(
            grok.allow_dirs,
            vec![
                "/home/pawel/projects/VaultSearch".to_string(),
                "/home/pawel/Obsidian/Vault".to_string()
            ]
        );
        assert_eq!(
            grok.trusted_senders,
            vec!["koder".to_string(), "grok-bot".to_string()]
        );
        assert_eq!(grok.settings.default_timeout, Duration::from_secs(1800));

        let mut empty = map.clone();
        empty.insert("VAULT_DOORBELL_GROK_TRUSTED_SENDERS".into(), "".into());
        assert!(
            host_from(&empty)
                .unwrap()
                .unwrap()
                .grok
                .unwrap()
                .trusted_senders
                .is_empty(),
            "an explicit empty list means nobody"
        );

        map.insert("VAULT_DOORBELL_GROK_TRUSTED_SENDERS".into(), "Koder".into());
        let host = host_from(&map).unwrap().unwrap();
        assert!(host.grok.is_none());
        assert!(host.qwen.as_ref().unwrap().worker_id == "towerx-qwen");
        assert!(host.grok_skip.unwrap().contains("not a slug"));
    }

    fn llama_map(dir: &std::path::Path) -> BTreeMap<String, String> {
        let models = dir.join("models.toml");
        std::fs::write(
            &models,
            "[[model]]\nid = \"qwen3.5-9b-q5_k_m\"\npath = \"/m/q.gguf\"\nctx = 16384\n",
        )
        .unwrap();
        let mut map = qwen_map();
        map.insert("VAULT_DOORBELL_LLAMA_ENABLE".into(), "1".into());
        map.insert(
            "VAULT_DOORBELL_LLAMA_MODELS".into(),
            models.display().to_string(),
        );
        map.insert(
            "VAULT_DOORBELL_LLAMA_MODEL_ENV".into(),
            dir.join("model.env").display().to_string(),
        );
        map
    }

    #[test]
    fn llama_worker_defaults_to_one_model_koder_and_device_slug() {
        let dir = tempfile::tempdir().unwrap();
        let mut map = llama_map(dir.path());
        map.insert(
            "VAULT_DOORBELL_LLAMA_QUIET_HOURS".into(),
            "23:00-07:00".into(),
        );
        let host = host_from(&map).unwrap().unwrap();
        assert!(host.llama_skip.is_none(), "{:?}", host.llama_skip);
        let llama = host.llama.unwrap();
        assert_eq!(llama.settings.worker_id, "towerx-llama");
        assert_eq!(llama.settings.runner_kind, "LlamaSwitch");
        assert_eq!(llama.switch.max_models, 1);
        assert_eq!(llama.switch.trusted_senders, vec!["koder".to_string()]);
        assert_eq!(llama.switch.unit, "llama-server.service");
        assert_eq!(llama.switch.llama_url, "http://127.0.0.1:8080");
        assert_eq!(llama.switch.health_timeout, Duration::from_secs(300));
        assert!(llama.switch.quiet_hours.unwrap().contains(23 * 60));
        assert!(llama.settings.default_timeout <= MAX_TIMEOUT);
    }

    #[test]
    fn bad_llama_keys_skip_only_the_llama_worker() {
        let dir = tempfile::tempdir().unwrap();
        let bad: &[(&str, &str)] = &[
            ("VAULT_DOORBELL_LLAMA_MAX_MODELS", "0"),
            ("VAULT_DOORBELL_LLAMA_MAX_MODELS", "one"),
            ("VAULT_DOORBELL_LLAMA_UNIT", "llama-server; rm -rf"),
            ("VAULT_DOORBELL_LLAMA_UNIT", "llama-server.timer"),
            ("VAULT_DOORBELL_LLAMA_URL", "http://10.0.0.5:8080"),
            ("VAULT_DOORBELL_LLAMA_URL", "https://127.0.0.1:8080"),
            ("VAULT_DOORBELL_LLAMA_HEALTH_SECS", "1"),
            ("VAULT_DOORBELL_LLAMA_TRUSTED_SENDERS", "Koder"),
            ("VAULT_DOORBELL_LLAMA_QUIET_HOURS", "late"),
            ("VAULT_DOORBELL_LLAMA_WORKER", "towerx-qwen"),
            ("VAULT_DOORBELL_LLAMA_MODELS", "/nonexistent/models.toml"),
        ];
        for (key, value) in bad {
            let mut map = llama_map(dir.path());
            map.insert((*key).into(), (*value).into());
            let host = host_from(&map).unwrap().unwrap();
            assert!(host.llama.is_none(), "{key}={value}");
            assert!(host.llama_skip.is_some(), "{key}={value}");
            assert_eq!(host.qwen.as_ref().unwrap().worker_id, "towerx-qwen");
        }
        let mut map = llama_map(dir.path());
        map.insert("VAULT_DOORBELL_LLAMA_MAX_MODELS".into(), "2".into());
        map.insert("VAULT_DOORBELL_LLAMA_WORKER".into(), "towerx-models".into());
        let llama = host_from(&map).unwrap().unwrap().llama.unwrap();
        assert_eq!(llama.switch.max_models, 2);
        assert_eq!(llama.settings.worker_id, "towerx-models");
        let mut off = llama_map(dir.path());
        off.remove("VAULT_DOORBELL_LLAMA_ENABLE");
        let host = host_from(&off).unwrap().unwrap();
        assert!(host.llama.is_none() && host.llama_skip.is_none());
    }

    #[test]
    fn allow_rules_parse_and_unsafe_rules_are_rejected() {
        let mut map = qwen_map();
        map.insert("VAULT_DOORBELL_GROK_ENABLE".into(), "1".into());
        map.insert(
            "VAULT_DOORBELL_GROK_WORKDIR".into(),
            "/tmp/grok-work".into(),
        );
        map.insert(
            "VAULT_DOORBELL_GROK_ALLOW_RULES".into(),
            " Bash(timedatectl*) ; Bash(ls -l /home/pawel/models*) ; Read(/home/pawel/models/**) ;"
                .into(),
        );
        let grok = host_from(&map).unwrap().unwrap().grok.unwrap();
        assert_eq!(
            grok.allow_rules,
            vec![
                "Bash(timedatectl*)".to_string(),
                "Bash(ls -l /home/pawel/models*)".to_string(),
                "Read(/home/pawel/models/**)".to_string(),
            ]
        );
        assert!(parse_allow_rules(None).unwrap().is_empty());
        assert!(parse_allow_rules(Some("")).unwrap().is_empty());
        assert!(parse_allow_rules(Some("   ")).unwrap().is_empty());

        let rejected = [
            "Bash(*)",
            "Bash(sudo*)",
            "Bash(sudo *)",
            "Bash(rm*)",
            "Bash(rm *)",
            "Bash(rm -rf /tmp/*)",
            "Bash(ls`id`)",
            "Bash(ls)\nBash(pwd)",
            "Exec(ls)",
            "bash(ls)",
            "Bash()",
            "Edit()",
            "not a rule",
            "Bash(timedatectl*);Bash(*)",
        ];
        for rule in rejected {
            assert!(parse_allow_rules(Some(rule)).is_err(), "accepted {rule:?}");
            map.insert("VAULT_DOORBELL_GROK_ALLOW_RULES".into(), rule.into());
            let host = host_from(&map).unwrap().unwrap();
            assert!(host.grok.is_none(), "started grok for {rule:?}");
            assert!(
                host.grok_skip.unwrap().contains("ALLOW_RULES"),
                "skip reason for {rule:?}"
            );
        }
        assert!(parse_allow_rules(Some("Bash(rmdir *)")).is_ok());
        assert!(
            parse_allow_rules(Some("Bash(/home/pawel/.local/bin/vault-events llama *)")).is_ok()
        );
    }

    #[test]
    fn grok_permission_mode_defaults_to_restricted_and_rejects_typos() {
        let mut map = qwen_map();
        map.insert("VAULT_DOORBELL_GROK_ENABLE".into(), "1".into());
        map.insert(
            "VAULT_DOORBELL_GROK_WORKDIR".into(),
            "/tmp/grok-work".into(),
        );
        let grok = host_from(&map).unwrap().unwrap().grok.unwrap();
        assert_eq!(grok.permission, GrokPermission::Restricted);
        map.insert("VAULT_DOORBELL_GROK_PERMISSION_MODE".into(), "full".into());
        let grok = host_from(&map).unwrap().unwrap().grok.unwrap();
        assert_eq!(grok.permission, GrokPermission::Full);
        map.insert(
            "VAULT_DOORBELL_GROK_PERMISSION_MODE".into(),
            "restricted".into(),
        );
        let grok = host_from(&map).unwrap().unwrap().grok.unwrap();
        assert_eq!(grok.permission, GrokPermission::Restricted);
        for bad in ["yolo", "Full", "bypassPermissions"] {
            map.insert("VAULT_DOORBELL_GROK_PERMISSION_MODE".into(), bad.into());
            let host = host_from(&map).unwrap().unwrap();
            assert!(host.grok.is_none(), "{bad}");
            assert!(host.grok_skip.unwrap().contains("PERMISSION_MODE"), "{bad}");
            assert_eq!(host.qwen.as_ref().unwrap().worker_id, "towerx-qwen");
        }
    }

    #[test]
    fn grok_output_and_finish_grace_have_defaults_and_reject_typos() {
        let mut map = qwen_map();
        map.insert("VAULT_DOORBELL_GROK_ENABLE".into(), "1".into());
        map.insert(
            "VAULT_DOORBELL_GROK_WORKDIR".into(),
            "/tmp/grok-work".into(),
        );
        let grok = host_from(&map).unwrap().unwrap().grok.unwrap();
        assert_eq!(grok.exec, GrokExec::default());
        assert!(grok.exec.stream_json);
        assert_eq!(grok.exec.finish_grace, Duration::from_secs(20));
        map.insert("VAULT_DOORBELL_GROK_OUTPUT".into(), "plain".into());
        map.insert("VAULT_DOORBELL_GROK_FINISH_GRACE_SECS".into(), "45".into());
        let grok = host_from(&map).unwrap().unwrap().grok.unwrap();
        assert!(!grok.exec.stream_json);
        assert_eq!(grok.exec.finish_grace, Duration::from_secs(45));
        for (key, bad) in [
            ("VAULT_DOORBELL_GROK_OUTPUT", "json"),
            ("VAULT_DOORBELL_GROK_FINISH_GRACE_SECS", "0"),
            ("VAULT_DOORBELL_GROK_FINISH_GRACE_SECS", "soon"),
            ("VAULT_DOORBELL_GROK_FINISH_GRACE_SECS", "99999"),
        ] {
            let mut m = map.clone();
            m.insert(key.into(), bad.into());
            let host = host_from(&m).unwrap().unwrap();
            assert!(host.grok.is_none(), "{key}={bad}");
            assert!(host.grok_skip.unwrap().contains(key), "{key}={bad}");
        }
    }

    #[test]
    fn diag_mode_is_off_unless_it_is_1_or_pong() {
        let mut map = qwen_map();
        map.insert("VAULT_DOORBELL_GROK_ENABLE".into(), "1".into());
        map.insert(
            "VAULT_DOORBELL_GROK_WORKDIR".into(),
            "/tmp/grok-work".into(),
        );
        assert_eq!(
            host_from(&map).unwrap().unwrap().grok.unwrap().diag_mode,
            "off"
        );
        map.insert("VAULT_DOORBELL_GROK_DIAG".into(), "1".into());
        assert_eq!(
            host_from(&map).unwrap().unwrap().grok.unwrap().diag_mode,
            "1"
        );
        map.insert("VAULT_DOORBELL_GROK_DIAG".into(), "pong".into());
        assert_eq!(
            host_from(&map).unwrap().unwrap().grok.unwrap().diag_mode,
            "pong"
        );
        map.insert("VAULT_DOORBELL_GROK_DIAG".into(), "Pong".into());
        assert_eq!(
            host_from(&map).unwrap().unwrap().grok.unwrap().diag_mode,
            "pong"
        );
        for bad in ["", "yes", "0", "on"] {
            map.insert("VAULT_DOORBELL_GROK_DIAG".into(), bad.into());
            assert_eq!(
                host_from(&map).unwrap().unwrap().grok.unwrap().diag_mode,
                "off",
                "{bad:?}"
            );
        }
    }

    #[test]
    fn parses_grok_permission_profile_settings() {
        let mut map = BTreeMap::new();
        map.insert("VAULT_DOORBELL_ENABLE".into(), "1".into());
        map.insert("VAULT_DOORBELL_DEVICE".into(), "towerx".into());
        map.insert("VAULT_DOORBELL_GROK_ENABLE".into(), "1".into());
        map.insert("VAULT_DOORBELL_GROK_WORKDIR".into(), "/tmp".into());
        map.insert(
            "VAULT_DOORBELL_GROK_PERMISSION_PROFILE".into(),
            "deploy-llama".into(),
        );
        map.insert(
            "VAULT_DOORBELL_GROK_PROFILES_DIR".into(),
            "/etc/grok-profiles".into(),
        );
        map.insert(
            "VAULT_DOORBELL_GROK_PROFILE_DELIVERY".into(),
            "config-path".into(),
        );
        let host = host_from(&map).unwrap().unwrap();
        let grok = host.grok.unwrap();
        let profile = grok.profile.unwrap();
        assert_eq!(profile.name, "deploy-llama");
        assert_eq!(profile.profiles_dir, PathBuf::from("/etc/grok-profiles"));
        assert_eq!(profile.delivery, ProfileDelivery::ConfigPath);

        // Invalid slug skips grok worker with reason
        map.insert(
            "VAULT_DOORBELL_GROK_PERMISSION_PROFILE".into(),
            "../evil".into(),
        );
        let host = host_from(&map).unwrap().unwrap();
        assert!(host.grok.is_none());
        assert!(host.grok_skip.unwrap().contains("not a slug"));
    }
}
