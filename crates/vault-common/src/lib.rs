//! Shared pieces of the Zenoh client stack.
//!
//! [`session`] opens the same client and router configs `vault-events` uses.
//! [`presence`] is the `vault/presence/<device>` liveliness and registry.
//! [`config`] reads `KEY=VALUE` files. Callers decide which file and which
//! keys; nothing here is doorbell-specific.

pub mod config;
pub mod lease;
pub mod presence;
pub mod session;
