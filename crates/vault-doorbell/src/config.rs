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

#[derive(Debug, Clone)]
pub struct Settings {
    pub worker_id: String,
    pub device_id: String,
    pub runner_kind: String,
    pub proxy_url: String,
    pub state_dir: PathBuf,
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

pub fn load() -> Result<Option<Settings>, BoxError> {
    let file = load_config_file()?;
    let enable = merged(&file, "VAULT_DOORBELL_ENABLE").unwrap_or_else(|| "0".into());
    if enable != "1" {
        return Ok(None);
    }
    let worker_id = required(&file, "VAULT_DOORBELL_WORKER")?;
    let device_id = required(&file, "VAULT_DOORBELL_DEVICE")?;
    let runner_kind = required(&file, "VAULT_DOORBELL_RUNNER")?;
    let proxy_url = required(&file, "VAULT_DOORBELL_PROXY")?;
    if !is_slug(&worker_id) {
        return Err(format!("VAULT_DOORBELL_WORKER {worker_id:?} is not a slug").into());
    }
    if !is_slug(&device_id) {
        return Err(format!("VAULT_DOORBELL_DEVICE {device_id:?} is not a slug").into());
    }
    if runner_kind != "QwenProxy" {
        return Err(format!("runner {runner_kind} is not implemented").into());
    }
    Ok(Some(Settings {
        worker_id,
        device_id,
        runner_kind,
        proxy_url,
        state_dir: state_dir(&file),
    }))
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

fn required(file: &BTreeMap<String, String>, key: &str) -> Result<String, BoxError> {
    merged(file, key)
        .ok_or_else(|| format!("{key} is required when the doorbell is enabled").into())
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
