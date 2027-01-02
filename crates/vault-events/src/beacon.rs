//! Presence/caps-only mode (vault-events beacon).
//!
//! For a device that should show up in Zorg (VaultHome, zMonitor,
//! vault-events peers) but must not hold or sync a vault copy, such as the
//! plain Zenoh router on note4c. The beacon:
//!
//! - opens a Zenoh client session to --connect (retried every 10 s, like
//!   the agent) and never listens;
//! - declares the liveliness token vault/presence/<device> and answers the
//!   presence queryable on the same key, exactly as the agent does
//!   (presence::announce), with role beacon;
//! - answers vault/caps/<device> with a caps v3 document: SoftwareInventory
//!   (this vault-events build, plus vault-searchd / chat proxy /
//!   llama-server when they answer locally), valid caps.d fragments, and the
//!   ZenohSession node. No AgentSyncStatus: nothing syncs.
//!
//! It does not read, create or watch a vault folder or a state dir, does not
//! subscribe to vault/notes/**, and does not start doorbell workers.

use std::path::PathBuf;
use std::time::Duration;

use serde_json::{json, Value};
use zenoh::Session;

use crate::agent::Shutdown;
use crate::caps::{CONTEXT_URL, SCHEMA_VERSION};
use crate::caps_fragments::FragmentDir;
use crate::net::{self, BoxError};
use crate::presence::{self, PresenceInfo};
use crate::sync_status::{inventory_nodes, probe_software, Installed, SoftwareProbe};
use crate::zenoh_caps::ZenohStatic;
use crate::{caps, event};

/// Presence role reported on vault/presence/<device>.
pub const ROLE: &str = "beacon";

#[derive(Debug, Clone)]
pub struct BeaconOpts {
    pub device: String,
    pub connect: Vec<String>,
    /// Local caps fragments appended to every caps reply.
    pub fragments: Option<FragmentDir>,
    pub llama_url: String,
    pub search_socket: PathBuf,
    pub proxy_url: String,
}

/// Why device cannot be a beacon id, if it cannot. The id becomes the
/// suffix of vault/presence/<device> and vault/caps/<device> and the local
/// name of the caps IRIs, so it must survive clean_device unchanged and
/// match the caps schema pattern ^[a-z0-9]+(-[a-z0-9]+)*$.
pub fn device_problem(device: &str) -> Option<String> {
    if net::clean_device(Some(device)) != device {
        return Some(format!(
            "--device {device:?}: use ASCII letters, digits, '-', '_' or '.', at most 64 chars"
        ));
    }
    if !caps::device_id_ok(device) {
        return Some(format!(
            "--device {device:?}: caps need lower-case letters and digits, with single '-' between parts (for example note4c)"
        ));
    }
    None
}

fn this_build(device: &str) -> PresenceInfo {
    PresenceInfo {
        device: net::clean_device(Some(device)),
        role: ROLE.to_string(),
        build: format!("vault-events {}", net::build_version()),
        started_ms: event::now_ms(),
    }
}

fn software_probe(opts: &BeaconOpts, started_ms: u64) -> SoftwareProbe {
    SoftwareProbe {
        llama_url: opts.llama_url.clone(),
        search_socket: opts.search_socket.clone(),
        proxy_url: opts.proxy_url.clone(),
        expect_search_stack: false,
        timeout: Duration::from_secs(1),
        started_ms,
    }
}

/// The caps v3 document for one reply, from already probed software.
pub fn caps_document(
    device: &str,
    installed: &[Installed],
    fragments: &[Value],
    zenoh: &ZenohStatic,
    linked: &[String],
    observed_ms: u64,
) -> Value {
    let mut doc = json!({
        "@context": CONTEXT_URL,
        "schemaVersion": SCHEMA_VERSION,
        "@graph": [],
    });
    if let Some(graph) = doc.get_mut("@graph").and_then(Value::as_array_mut) {
        graph.extend(inventory_nodes(device, installed, observed_ms));
    }
    crate::caps_fragments::merge_into(&mut doc, fragments);
    crate::zenoh_caps::append_session(&mut doc, zenoh, linked);
    doc
}

struct Guard(tokio::task::JoinHandle<()>);

impl Drop for Guard {
    fn drop(&mut self) {
        self.0.abort();
    }
}

/// Answer vault/caps/<device> until the returned guard is dropped.
async fn serve_caps(
    session: &Session,
    opts: &BeaconOpts,
    started_ms: u64,
) -> Result<Guard, BoxError> {
    let key = caps::caps_key(&opts.device);
    let queryable = session.declare_queryable(&key).complete(true).await?;
    let reply_key = key.clone();
    let live_session = session.clone();
    let probe = software_probe(opts, started_ms);
    let fragments = opts.fragments.clone();
    let zenoh = crate::zenoh_caps::for_agent(&opts.device, &[], &opts.connect);
    let device = opts.device.clone();
    let task = tokio::spawn(async move {
        while let Ok(query) = queryable.recv_async().await {
            let probe = probe.clone();
            let installed = tokio::task::spawn_blocking(move || probe_software(&probe))
                .await
                .unwrap_or_default();
            let nodes = match &fragments {
                Some(dir) => dir.load_async().await.nodes,
                None => Vec::new(),
            };
            let linked = crate::zenoh_caps::linked_router_ids(&live_session).await;
            let doc = caps_document(
                &device,
                &installed,
                &nodes,
                &zenoh,
                &linked,
                event::now_ms(),
            );
            let body = serde_json::to_vec(&doc).unwrap_or_default();
            let _ = query.reply(reply_key.clone(), body).await;
        }
    });
    tracing::info!("caps queryable {key} (SoftwareInventory, local fragments, ZenohSession)");
    if let Some(dir) = &opts.fragments {
        tracing::info!(
            "caps fragments read from {} on each query",
            dir.dir.display()
        );
    }
    Ok(Guard(task))
}

/// Run the beacon until shutdown flips to true (or forever).
pub async fn run(opts: BeaconOpts, mut shutdown: Option<Shutdown>) -> Result<(), BoxError> {
    if let Some(why) = device_problem(&opts.device) {
        return Err(why.into());
    }
    let started_ms = event::now_ms();
    let session = loop {
        let mut config = net::client_config(&opts.connect)?;
        crate::lease::from_vault(None, &opts.device)?.apply(&mut config)?;
        let opened = tokio::select! {
            r = zenoh::open(config) => Some(r),
            _ = wait_shutdown(&mut shutdown) => None,
        };
        match opened {
            None => {
                tracing::info!("beacon {} stopped before connecting", opts.device);
                return Ok(());
            }
            Some(Ok(s)) => break s,
            Some(Err(e)) => {
                tracing::warn!(
                    "cannot reach router {:?}: {e}; retrying in 10s",
                    opts.connect
                );
            }
        }
        tokio::select! {
            _ = tokio::time::sleep(Duration::from_secs(10)) => {}
            _ = wait_shutdown(&mut shutdown) => return Ok(()),
        }
    };
    tracing::info!(
        "beacon {} role client connect {:?}; no vault, no sync",
        opts.device,
        opts.connect
    );
    let presence = match presence::announce(&session, this_build(&opts.device)).await {
        Ok(p) => {
            tracing::info!("presence token {}", presence::presence_key(&opts.device));
            Some(p)
        }
        Err(e) => {
            tracing::warn!("presence token not declared: {e}");
            None
        }
    };
    let caps = match serve_caps(&session, &opts, started_ms).await {
        Ok(g) => Some(g),
        Err(e) => {
            tracing::warn!("caps queryable not declared: {e}");
            None
        }
    };
    wait_shutdown(&mut shutdown).await;
    tracing::info!("beacon {} stopping", opts.device);
    drop(caps);
    drop(presence);
    session.close().await?;
    Ok(())
}

async fn wait_shutdown(shutdown: &mut Option<Shutdown>) {
    match shutdown.as_mut() {
        Some(s) => {
            while !*s.borrow_and_update() {
                if s.changed().await.is_err() {
                    std::future::pending::<()>().await;
                }
            }
        }
        None => std::future::pending::<()>().await,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn zenoh(device: &str) -> ZenohStatic {
        crate::zenoh_caps::for_agent(device, &[], &["tcp/127.0.0.1:7447".into()])
    }

    fn installed() -> Vec<Installed> {
        vec![Installed {
            software: "vault-events",
            release: Some("release-vault-events-abc1234".into()),
            running: true,
            started_ms: Some(1_790_000_000_000),
        }]
    }

    fn types(doc: &Value) -> Vec<String> {
        doc["@graph"]
            .as_array()
            .unwrap()
            .iter()
            .map(|n| n["@type"].as_str().unwrap().to_string())
            .collect()
    }

    #[test]
    fn document_is_valid_caps_v3_without_sync_status() {
        let doc = caps_document(
            "note4c",
            &installed(),
            &[],
            &zenoh("note4c"),
            &["f1baa42f57ab88ff29d8eb5c90fb0819".into()],
            1_790_000_000_000,
        );
        vault_doorbell::validate_caps(&doc).expect("valid caps v3");
        assert_eq!(doc["schemaVersion"], 3);
        assert_eq!(doc["@context"], CONTEXT_URL);
        let t = types(&doc);
        assert!(t.iter().any(|x| x == "SoftwareInventory"), "{t:?}");
        assert!(t.iter().any(|x| x == "InstalledSoftware"), "{t:?}");
        assert!(t.iter().any(|x| x == "ZenohSession"), "{t:?}");
        assert!(!t.iter().any(|x| x == "AgentSyncStatus"), "{t:?}");
        let session = doc["@graph"]
            .as_array()
            .unwrap()
            .iter()
            .find(|n| n["@type"] == "ZenohSession")
            .unwrap();
        assert_eq!(session["zenohRole"], "client");
        assert_eq!(session["hostedOn"]["deviceId"], "note4c");
    }

    #[test]
    fn document_keeps_fragment_nodes() {
        let fragment = json!({
            "@id": "https://pawelkat.github.io/vault-ontology/id/worker-note4c-tool-runtime",
            "@type": "WorkerRuntime",
            "runtimeOf": "https://pawelkat.github.io/vault-ontology/id/worker-note4c-tool",
            "workerId": "note4c-tool",
            "publishedOn": "https://pawelkat.github.io/vault-ontology/id/note4c",
        });
        let doc = caps_document(
            "note4c",
            &installed(),
            std::slice::from_ref(&fragment),
            &zenoh("note4c"),
            &[],
            1_790_000_000_000,
        );
        vault_doorbell::validate_caps(&doc).expect("valid caps v3 with fragment");
        assert!(doc["@graph"]
            .as_array()
            .unwrap()
            .iter()
            .any(|n| n["@id"] == fragment["@id"]));
    }

    #[test]
    fn device_ids_are_checked() {
        assert_eq!(device_problem("note4c"), None);
        assert_eq!(device_problem("desktop-sdf3lgo"), None);
        assert!(device_problem("Note4C").is_some());
        assert!(device_problem("note_4c").is_some());
        assert!(device_problem("").is_some());
        assert!(device_problem("a/b").is_some());
    }

    #[test]
    fn presence_info_names_the_beacon() {
        let info = this_build("note4c");
        assert_eq!(info.device, "note4c");
        assert_eq!(info.role, "beacon");
        assert!(info.build.starts_with("vault-events "));
    }
}
