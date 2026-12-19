use serde::{Deserialize, Serialize};

use crate::Hit;

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
#[serde(tag = "op", rename_all = "snake_case")]
pub enum IpcRequest {
    Search {
        query: String,
        k: Option<u32>,
    },
    Status,
    Reindex,
    /// Read-only SPARQL against the in-memory vault graph. The daemon caps
    /// the reply at 200 rows. Updates are rejected.
    Sparql {
        query: String,
    },
    /// Compact schema card generated from the ontology Turtle in the graph.
    /// classes keeps those classes plus their parents; filter keeps classes
    /// mentioning the keyword plus their parents. Read-only.
    SchemaCard {
        #[serde(default, skip_serializing_if = "Vec::is_empty")]
        classes: Vec<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        filter: Option<String>,
    },
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct IpcHit {
    pub path: String,
    pub heading: String,
    pub title: String,
    pub score: f32,
    pub snippet: String,
    pub text: String,
}

impl From<&Hit> for IpcHit {
    fn from(hit: &Hit) -> Self {
        Self {
            path: hit.path.clone(),
            heading: hit.heading.clone(),
            title: hit.title.clone(),
            score: hit.score,
            snippet: hit.snippet.clone(),
            text: hit.text.clone(),
        }
    }
}

/// Sync health of a `vault-searchd serve --sync-interval N` daemon. Every
/// field is optional on the wire so older daemons and clients still parse.
#[derive(Debug, Clone, Default, Serialize, Deserialize, PartialEq)]
pub struct IpcSyncStatus {
    /// `true` when serve runs the guarded bisync on an interval.
    pub enabled: bool,
    /// Seconds between sync runs (0 = off).
    #[serde(default)]
    pub interval_secs: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub remote: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub local: Option<String>,
    /// Completed sync runs since serve started, and how many failed.
    #[serde(default)]
    pub runs: u64,
    #[serde(default)]
    pub failures: u64,
    /// Unix seconds (UTC) the last run finished.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_run_unix: Option<u64>,
    /// Unix seconds (UTC) of the last run that exited 0.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_ok_unix: Option<u64>,
    /// `true` while a bisync is in flight.
    #[serde(default)]
    pub running: bool,
    /// Exit code of the last run (rclone's own, or 1 for a guard refusal).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_exit: Option<i32>,
    /// Credential-safe one-liner from the last failed run; cleared on success.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_error: Option<String>,
    /// `reindex: ok (...)` / `reindex: FAILED (...)` after the last good sync.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_reindex: Option<String>,
}

/// Filesystem watch health of `vault-searchd serve` (notify / inotify on the
/// vault, debounced into an incremental reindex; the 60s rescan stays as the
/// fallback). Every field is optional on the wire.
#[derive(Debug, Clone, Default, Serialize, Deserialize, PartialEq)]
pub struct IpcWatchStatus {
    /// `false` when serve ran with `--no-watch`.
    #[serde(default)]
    pub enabled: bool,
    /// `true` when the watcher started; `false` means 60s rescan only.
    #[serde(default)]
    pub ok: bool,
    /// Why the watcher could not start (inotify limit, permission, ...).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub error: Option<String>,
    #[serde(default)]
    pub debounce_ms: u64,
    /// Relevant change events seen since serve started.
    #[serde(default)]
    pub events: u64,
    /// Reindex passes the watcher ran (not counting busy skips).
    #[serde(default)]
    pub reindexes: u64,
    /// Unix seconds (UTC) the last watch-triggered reindex finished.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_reindex_unix: Option<u64>,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize, PartialEq)]
pub struct IpcResponse {
    pub ok: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub error: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub text: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub hits: Option<Vec<IpcHit>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub notes: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub chunks: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub indexing: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub dim: Option<u32>,
    /// Vault root the daemon indexes (status only).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub vault: Option<String>,
    /// Whether the loopback embedder accepted a TCP connection (status only).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub embed_ok: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub embed_url: Option<String>,
    /// Sync health (status only; absent from daemons older than PR4).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub sync: Option<IpcSyncStatus>,
    /// Vault watch health (status only; absent from daemons without it).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub watch: Option<IpcWatchStatus>,
    /// SPARQL variable names (`op: sparql` only).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub vars: Option<Vec<String>>,
    /// SPARQL rows, each cell a string (`op: sparql` only).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub rows: Option<Vec<Vec<String>>>,
    /// SPARQL parse + run time in milliseconds.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub elapsed_ms: Option<f64>,
    /// Triples in the in-memory graph (status, when the graph is on).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub graph_triples: Option<u64>,
    /// Source files loaded into the graph (status, when the graph is on).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub graph_files: Option<u64>,
    /// Schema card text, one line per class (op: schema_card only).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub schema_card: Option<String>,
    /// Class lines in the returned card (op: schema_card only).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub class_count: Option<u64>,
    /// Distinct properties on those class lines (op: schema_card only).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub property_count: Option<u64>,
    /// "ontology" or "builtin" (op: schema_card only).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub source: Option<String>,
    /// Daemon build, vault-searchd <version>+<short sha> (status only;
    /// absent from daemons built before it existed).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub build: Option<String>,
}

/// One request/response with the default 8 second timeouts (search, status).
pub fn roundtrip(socket: &std::path::Path, request: &IpcRequest) -> Result<IpcResponse, String> {
    roundtrip_with_timeout(socket, request, std::time::Duration::from_secs(8))
}

/// Like [`roundtrip`], but waits up to `read_timeout` for the reply. A
/// reindex embeds every changed note before answering, so it needs minutes.
pub fn roundtrip_with_timeout(
    socket: &std::path::Path,
    request: &IpcRequest,
    read_timeout: std::time::Duration,
) -> Result<IpcResponse, String> {
    use std::io::{BufRead, BufReader, Write};
    use std::os::unix::net::UnixStream;
    use std::time::Duration;

    let mut stream = UnixStream::connect(socket).map_err(|e| {
        format!(
            "vault-searchd is not listening on {}: {e}",
            socket.display()
        )
    })?;
    stream
        .set_read_timeout(Some(read_timeout.max(Duration::from_secs(1))))
        .map_err(|e| e.to_string())?;
    stream
        .set_write_timeout(Some(Duration::from_secs(8)))
        .map_err(|e| e.to_string())?;
    let line = serde_json::to_string(request).map_err(|e| e.to_string())?;
    stream
        .write_all(line.as_bytes())
        .and_then(|_| stream.write_all(b"\n"))
        .map_err(|e| e.to_string())?;
    let mut response = String::new();
    BufReader::new(stream)
        .read_line(&mut response)
        .map_err(|e| e.to_string())?;
    if response.is_empty() {
        return Err("empty response from vault-searchd".to_string());
    }
    serde_json::from_str(&response).map_err(|e| format!("bad response: {e}"))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn old_status_reply_still_parses() {
        let r: IpcResponse =
            serde_json::from_str(r#"{"ok":true,"notes":3,"chunks":9,"indexing":false,"dim":768}"#)
                .unwrap();
        assert_eq!(r.notes, Some(3));
        assert!(r.sync.is_none());
        assert!(r.embed_ok.is_none());
    }

    #[test]
    fn sync_status_roundtrips_and_skips_empty_fields() {
        let r = IpcResponse {
            ok: true,
            sync: Some(IpcSyncStatus {
                enabled: true,
                interval_secs: 120,
                runs: 2,
                last_exit: Some(0),
                ..Default::default()
            }),
            ..Default::default()
        };
        let line = serde_json::to_string(&r).unwrap();
        assert!(!line.contains("last_error"), "{line}");
        assert!(!line.contains("hits"), "{line}");
        let back: IpcResponse = serde_json::from_str(&line).unwrap();
        assert_eq!(back, r);
    }

    #[test]
    fn sparql_request_roundtrips_and_old_status_ignores_graph_fields() {
        let req = IpcRequest::Sparql {
            query: "SELECT * WHERE { ?s ?p ?o }".into(),
        };
        let line = serde_json::to_string(&req).unwrap();
        assert!(line.contains("\"op\":\"sparql\""), "{line}");
        let back: IpcRequest = serde_json::from_str(&line).unwrap();
        assert_eq!(back, req);
        let old: IpcResponse = serde_json::from_str(r#"{"ok":true,"notes":1}"#).unwrap();
        assert!(old.vars.is_none());
        assert!(old.graph_triples.is_none());
    }
}
