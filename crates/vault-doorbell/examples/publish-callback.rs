//! Publish a schema-valid doorbell callback on `vault/callback/<bot>`.
//!
//! Default connect is `tcp/127.0.0.1:7447`. Set `VAULT_DOORBELL_CONNECT`,
//! `VAULT_DOORBELL_BOT` (default `koder-test`), `VAULT_DOORBELL_ID`,
//! and `VAULT_DOORBELL_FROM` (default `towerx-qwen`).

use vault_common::session::client_config;
use vault_doorbell::{callback_document, validate_callback};
use zenoh::qos::CongestionControl;
use zenoh::sample::Locality;

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    let connect =
        std::env::var("VAULT_DOORBELL_CONNECT").unwrap_or_else(|_| "tcp/127.0.0.1:7447".into());
    let bot = std::env::var("VAULT_DOORBELL_BOT").unwrap_or_else(|_| "koder-test".into());
    let id = std::env::var("VAULT_DOORBELL_ID").unwrap_or_else(|_| {
        format!(
            "smoke-{}",
            time::OffsetDateTime::now_utc()
                .format(&time::format_description::well_known::Rfc3339)
                .unwrap_or_else(|_| "now".into())
        )
    });
    let from = std::env::var("VAULT_DOORBELL_FROM").unwrap_or_else(|_| "towerx-qwen".into());
    let status = std::env::var("VAULT_DOORBELL_STATUS").unwrap_or_else(|_| "Done".into());
    let ts =
        time::OffsetDateTime::now_utc().format(&time::format_description::well_known::Rfc3339)?;
    let doc = callback_document(&id, &from, &status, None, &ts, None);
    validate_callback(&doc).map_err(|e| format!("callback is invalid: {e}"))?;
    let key = format!("vault/callback/{bot}");
    let session = zenoh::open(client_config(&[connect])?).await?;
    session
        .put(&key, serde_json::to_vec(&doc)?)
        .congestion_control(CongestionControl::Block)
        .allowed_destination(Locality::Remote)
        .await?;
    println!("published {id} on {key}");
    Ok(())
}
