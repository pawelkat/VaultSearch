//! Device presence, shared with the doorbell through [`vault_common::presence`].
//!
//! [`this_build`] stays here: the build string is this crate's own version.

pub use vault_common::presence::*;

use crate::event::now_ms;
use crate::net;

/// Info for this process (`role` = `agent`, ...).
pub fn this_build(device: &str, role: &str) -> PresenceInfo {
    PresenceInfo {
        device: net::clean_device(Some(device)),
        role: role.to_string(),
        build: format!("vault-events {}", net::build_version()),
        started_ms: now_ms(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn this_build_names_the_agent() {
        let info = this_build("towerx", "agent");
        assert_eq!(info.device, "towerx");
        assert_eq!(info.role, "agent");
        assert!(info.build.starts_with("vault-events "));
    }
}
