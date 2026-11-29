//! Run the callback bridge as a temporary client (not a service).
//!
//! Used to smoke-test a mock webhook against an already-running hub.
//! Do not install this as a systemd unit; production loads the bridge
//! from `vault-events hub` or `vault-events agent` when
//! `VAULT_DOORBELL_BRIDGE=1`.
//!
//! Config is the same as the module: `VAULT_DOORBELL_BRIDGE=1` in
//! `VAULT_DOORBELL_CONFIG` (or `~/.config/vault-doorbell/config.env`),
//! webhooks in `VAULT_DOORBELL_WEBHOOKS`. Connect with
//! `VAULT_DOORBELL_CONNECT` (default `tcp/127.0.0.1:7447`).

use std::time::Duration;

use vault_common::session::client_config;

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    tracing_subscriber();
    let connect =
        std::env::var("VAULT_DOORBELL_CONNECT").unwrap_or_else(|_| "tcp/127.0.0.1:7447".into());
    let session = zenoh::open(client_config(std::slice::from_ref(&connect))?).await?;
    let Some(_handle) = vault_doorbell::start_bridge(&session).await? else {
        eprintln!(
            "callback bridge did not start (VAULT_DOORBELL_BRIDGE is not 1, or the lock is held)"
        );
        std::process::exit(2);
    };
    eprintln!("callback bridge connected to {connect}");
    if let Ok(secs) = std::env::var("VAULT_DOORBELL_BRIDGE_FOR") {
        let secs: u64 = secs.parse()?;
        tokio::time::sleep(Duration::from_secs(secs)).await;
    } else {
        tokio::signal::ctrl_c().await?;
    }
    Ok(())
}

fn tracing_subscriber() {
    let _ = tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| tracing_subscriber::EnvFilter::new("info")),
        )
        .with_writer(std::io::stderr)
        .try_init();
}
