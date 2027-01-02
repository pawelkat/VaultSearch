//! Zenoh link lease and keepalive settings from \`app_settings/VaultEvents/endpoints.json\`.
//!
//! Each side announces its own lease and sends a keepalive every
//! \`lease / keep_alive\` while it has sent nothing. The peer uses the announced
//! lease to decide that this side is gone.
//! Per field: \`devices.<device>\`, then \`routers[]\` with the same \`id\`, then defaults.

use serde_json::Value;
use zenoh::Config;

use crate::session::BoxError;

pub const ENDPOINTS_PATH: &str = "app_settings/VaultEvents/endpoints.json";
pub const ENDPOINTS_ENV: &str = "VAULT_EVENTS_ENDPOINTS";
pub const DEFAULT_LEASE_MS: u64 = 60_000;
pub const DEFAULT_KEEP_ALIVE: u32 = 4;
pub const MIN_LEASE_MS: u64 = 1_000;
pub const MAX_LEASE_MS: u64 = 3_600_000;
pub const MIN_KEEP_ALIVE: u64 = 2;
pub const MAX_KEEP_ALIVE: u64 = 16;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct LeaseConfig {
    pub lease_ms: u64,
    pub keep_alive: u32,
}

impl Default for LeaseConfig {
    fn default() -> Self {
        Self {
            lease_ms: DEFAULT_LEASE_MS,
            keep_alive: DEFAULT_KEEP_ALIVE,
        }
    }
}

fn selected<'a>(
    device_entry: Option<&'a Value>,
    router_entry: Option<&'a Value>,
    field: &str,
    device: &str,
) -> (Option<&'a Value>, String) {
    if let Some(v) = device_entry.and_then(|e| e.get(field)) {
        (Some(v), format!("devices.{device}.{field}"))
    } else {
        (
            router_entry.and_then(|e| e.get(field)),
            format!("routers[{device}].{field}"),
        )
    }
}

fn integer(
    v: Option<&Value>,
    name: &str,
    min: u64,
    max: u64,
    default: u64,
) -> Result<u64, BoxError> {
    let Some(v) = v else { return Ok(default) };
    let parsed = match v {
        Value::Number(n) => {
            let s = n.to_string();
            if !s.is_empty() && s.bytes().all(|b| b.is_ascii_digit()) {
                s.parse::<u64>().ok()
            } else {
                None
            }
        }
        _ => None,
    };
    match parsed {
        Some(n) if (min..=max).contains(&n) => Ok(n),
        _ => Err(format!(
            "endpoints.json: {name} must be an integer from {min} to {max} (got {v})"
        )
        .into()),
    }
}

impl LeaseConfig {
    /// Resolve one device. Like the endpoint parser, a file that is not a JSON
    /// object gives defaults. Only this device's selected fields are validated.
    pub fn from_endpoints(bytes: &[u8], device: &str) -> Result<Self, BoxError> {
        let Ok(root @ Value::Object(_)) = serde_json::from_slice::<Value>(bytes) else {
            return Err("endpoints.json is not a JSON object".into());
        };
        Self::from_value(&root, device)
    }

    pub fn from_value(root: &Value, device: &str) -> Result<Self, BoxError> {
        let d = root
            .get("devices")
            .and_then(Value::as_object)
            .and_then(|m| m.get(device))
            .filter(|v| v.is_object());
        let r = root.get("routers").and_then(Value::as_array).and_then(|a| {
            a.iter()
                .find(|e| e.is_object() && e.get("id").and_then(Value::as_str) == Some(device))
        });
        let (lease, ln) = selected(d, r, "leaseMs", device);
        let (keep, kn) = selected(d, r, "keepAlive", device);
        Ok(Self {
            lease_ms: integer(lease, &ln, MIN_LEASE_MS, MAX_LEASE_MS, DEFAULT_LEASE_MS)?,
            keep_alive: integer(
                keep,
                &kn,
                MIN_KEEP_ALIVE,
                MAX_KEEP_ALIVE,
                DEFAULT_KEEP_ALIVE as u64,
            )? as u32,
        })
    }

    pub fn keepalive_interval_ms(&self) -> u64 {
        self.lease_ms / self.keep_alive as u64
    }

    pub fn validate(&self) -> Result<(), BoxError> {
        if !(MIN_LEASE_MS..=MAX_LEASE_MS).contains(&self.lease_ms) {
            return Err(format!(
                "leaseMs must be an integer from {MIN_LEASE_MS} to {MAX_LEASE_MS} (got {})",
                self.lease_ms
            )
            .into());
        }
        if !(MIN_KEEP_ALIVE..=MAX_KEEP_ALIVE).contains(&(self.keep_alive as u64)) {
            return Err(format!(
                "keepAlive must be an integer from {MIN_KEEP_ALIVE} to {MAX_KEEP_ALIVE} (got {})",
                self.keep_alive
            )
            .into());
        }
        Ok(())
    }

    pub fn apply(&self, c: &mut Config) -> Result<(), BoxError> {
        self.validate()?;
        c.insert_json5("transport/link/tx/lease", &self.lease_ms.to_string())?;
        c.insert_json5("transport/link/tx/keep_alive", &self.keep_alive.to_string())?;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn shared_parity_cases() {
        let cases: Value = serde_json::from_str(include_str!("../tests/lease-cases.json")).unwrap();
        let defaults = LeaseConfig::default();
        assert_eq!(defaults.lease_ms, 60_000);
        assert_eq!(defaults.keep_alive, 4);
        assert_eq!(defaults.keepalive_interval_ms(), 15_000);
        for case in cases.as_array().unwrap() {
            let name = case["name"].as_str().unwrap();
            let got = LeaseConfig::from_value(&case["file"], case["device"].as_str().unwrap());
            if case["error"] == Value::Bool(true) {
                assert!(got.is_err(), "{name}: expected an error, got {got:?}");
            } else {
                let got = got.unwrap_or_else(|e| panic!("{name}: {e}"));
                assert_eq!(got.lease_ms, case["leaseMs"].as_u64().unwrap(), "{name}");
                assert_eq!(
                    got.keep_alive as u64,
                    case["keepAlive"].as_u64().unwrap(),
                    "{name}"
                );
                let mut router = crate::session::router_config(&[], &[]).unwrap();
                let mut client = crate::session::client_config(&[]).unwrap();
                for c in [&mut router, &mut client] {
                    assert_eq!(c.get_json("transport/link/tx/lease").unwrap(), "60000");
                    assert_eq!(c.get_json("transport/link/tx/keep_alive").unwrap(), "4");
                    got.apply(c).unwrap();
                    assert_eq!(
                        c.get_json("transport/link/tx/lease").unwrap(),
                        got.lease_ms.to_string()
                    );
                    assert_eq!(
                        c.get_json("transport/link/tx/keep_alive").unwrap(),
                        got.keep_alive.to_string()
                    );
                }
            }
        }
    }

    #[test]
    fn direct_invalid_values_are_rejected() {
        let mut c = Config::default();
        for bad in [
            LeaseConfig {
                lease_ms: 999,
                keep_alive: 4,
            },
            LeaseConfig {
                lease_ms: 60_000,
                keep_alive: 0,
            },
        ] {
            assert!(bad.apply(&mut c).is_err());
        }
        assert!(LeaseConfig::from_endpoints(b"[]", "box").is_err());
    }
}
