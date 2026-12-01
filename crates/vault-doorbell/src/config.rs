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
use crate::runner::GrokPermission;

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

/// Qwen is required when the module is on. Grok is optional.
#[derive(Debug, Clone)]
pub struct Host {
    pub qwen: Settings,
    pub grok: Option<GrokWorker>,
    /// Grok was requested but not configured well enough to start.
    /// The Qwen worker still starts.
    pub grok_skip: Option<String>,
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
}

const KEYS: &[&str] = &[
    "VAULT_DOORBELL_ENABLE",
    "VAULT_DOORBELL_WORKER",
    "VAULT_DOORBELL_DEVICE",
    "VAULT_DOORBELL_RUNNER",
    "VAULT_DOORBELL_PROXY",
    "VAULT_DOORBELL_STATE_DIR",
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
    let worker_id = required(file, "VAULT_DOORBELL_WORKER")?;
    let device_id = required(file, "VAULT_DOORBELL_DEVICE")?;
    let runner_kind = required(file, "VAULT_DOORBELL_RUNNER")?;
    let proxy_url = required(file, "VAULT_DOORBELL_PROXY")?;
    if !is_slug(&worker_id) {
        return Err(format!("VAULT_DOORBELL_WORKER {worker_id:?} is not a slug").into());
    }
    if !is_slug(&device_id) {
        return Err(format!("VAULT_DOORBELL_DEVICE {device_id:?} is not a slug").into());
    }
    if runner_kind != "QwenProxy" {
        return Err(format!("runner {runner_kind} is not implemented").into());
    }
    let state_dir = file
        .get("VAULT_DOORBELL_STATE_DIR")
        .map(PathBuf::from)
        .unwrap_or_else(|| home().join(".local/share/vault-doorbell"));
    let qwen = Settings {
        worker_id: worker_id.clone(),
        device_id: device_id.clone(),
        runner_kind,
        proxy_url,
        state_dir: state_dir.clone(),
        default_timeout: DEFAULT_TIMEOUT,
    };
    let (grok, grok_skip) = grok_worker(file, &device_id, &worker_id, &state_dir);
    Ok(Some(Host {
        qwen,
        grok,
        grok_skip,
    }))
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
    (
        Some(GrokWorker {
            settings: Settings {
                worker_id,
                device_id: device_id.to_string(),
                runner_kind: "GrokCli".into(),
                proxy_url: String::new(),
                state_dir: state_dir.to_path_buf(),
                default_timeout,
            },
            bin,
            workdir,
            max_turns_approved,
            trusted_senders,
            allow_dirs,
            allow_rules,
            permission,
        }),
        None,
    )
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

fn parse_trusted(text: Option<&str>) -> Result<Vec<String>, String> {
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
        assert_eq!(host.qwen.worker_id, "towerx-qwen");
        assert_eq!(host.qwen.runner_kind, "QwenProxy");
        assert!(host.grok.is_none());
        assert!(host.grok_skip.is_none());
        assert_eq!(host.qwen.default_timeout, Duration::from_secs(180));
    }

    #[test]
    fn disabled_module_is_off() {
        let mut map = qwen_map();
        map.insert("VAULT_DOORBELL_ENABLE".into(), "0".into());
        assert!(host_from(&map).unwrap().is_none());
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
        assert_eq!(grok.trusted_senders, vec!["koder".to_string()]);
        assert!(grok.allow_dirs.is_empty());
        assert!(grok.allow_rules.is_empty());
        assert!(grok.settings.proxy_url.is_empty());
        assert!(host.grok_skip.is_none());

        map.remove("VAULT_DOORBELL_GROK_WORKDIR");
        let host = host_from(&map).unwrap().unwrap();
        assert!(host.grok.is_none());
        assert_eq!(host.qwen.worker_id, "towerx-qwen");
        assert!(host.grok_skip.unwrap().contains("WORKDIR"));
    }

    #[test]
    fn grok_defaults_are_thirty_minutes_thirty_turns_and_koder() {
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
        assert_eq!(grok.trusted_senders, vec!["koder".to_string()]);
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

        map.insert("VAULT_DOORBELL_GROK_TRUSTED_SENDERS".into(), "Koder".into());
        let host = host_from(&map).unwrap().unwrap();
        assert!(host.grok.is_none());
        assert!(host.qwen.worker_id == "towerx-qwen");
        assert!(host.grok_skip.unwrap().contains("not a slug"));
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
            assert_eq!(host.qwen.worker_id, "towerx-qwen");
        }
    }
}
