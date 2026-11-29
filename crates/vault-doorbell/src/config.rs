//! Host config for the doorbell module. The file is
//! `~/.config/vault-doorbell/config.env` unless `VAULT_DOORBELL_CONFIG` is
//! set. A missing file or `VAULT_DOORBELL_ENABLE` other than `1` leaves the
//! module off. The process environment overrides the file.

use std::path::PathBuf;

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

pub fn load() -> Result<Option<Settings>, BoxError> {
    let path = config_path();
    let file = load_env_file(&path)?;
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
    let state_dir = merged(&file, "VAULT_DOORBELL_STATE_DIR")
        .map(PathBuf::from)
        .unwrap_or_else(|| home().join(".local/share/vault-doorbell"));
    Ok(Some(Settings {
        worker_id,
        device_id,
        runner_kind,
        proxy_url,
        state_dir,
    }))
}

fn required(
    file: &std::collections::BTreeMap<String, String>,
    key: &str,
) -> Result<String, BoxError> {
    merged(file, key)
        .ok_or_else(|| format!("{key} is required when the doorbell is enabled").into())
}

pub fn config_path() -> PathBuf {
    std::env::var_os("VAULT_DOORBELL_CONFIG")
        .map(PathBuf::from)
        .unwrap_or_else(|| home().join(".config/vault-doorbell/config.env"))
}

fn home() -> PathBuf {
    std::env::var_os("HOME")
        .map(PathBuf::from)
        .unwrap_or_else(|| PathBuf::from("."))
}
