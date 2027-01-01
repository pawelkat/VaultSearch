use std::collections::BTreeSet;
use std::path::PathBuf;
use std::process::ExitCode;
use std::sync::Arc;
use std::time::Duration;

use clap::{Parser, Subcommand};
use tracing_subscriber::EnvFilter;

use std::io::Read;

use vault_events::{
    ack, agent, beacon, blob, caps, caps_fragments, claims, event, hub, key, net, presence, secret,
    vault, zenoh_caps,
};

#[derive(Parser)]
#[command(
    name = "vault-events",
    about = "Event-based vault sync over Zenoh (stage 1)"
)]
struct Cli {
    #[command(subcommand)]
    cmd: Cmd,
}

/// `--caps-dir` / `--no-caps-dir` to a fragment source.
fn fragment_dir(
    dir: Option<PathBuf>,
    off: bool,
    device: &str,
    live_secs: u64,
) -> Option<caps_fragments::FragmentDir> {
    if off {
        return None;
    }
    let dir = dir.or_else(caps_fragments::default_dir)?;
    Some(caps_fragments::FragmentDir::new(
        dir,
        device,
        Duration::from_secs(live_secs.max(1)),
    ))
}

/// `vault-events caps-get`.
async fn caps_get(
    device: &str,
    connect: &[String],
    timeout: Duration,
    summary: bool,
) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    let key = caps::caps_key(device);
    let s = zenoh::open(net::client_config(connect)?).await?;
    let replies = s
        .get(&key)
        .target(zenoh::query::QueryTarget::All)
        .consolidation(zenoh::query::ConsolidationMode::None)
        .timeout(timeout)
        .await?;
    let mut answered = 0;
    let mut invalid = 0;
    while let Ok(reply) = replies.recv_async().await {
        let sample = match reply.result() {
            Ok(sample) => sample,
            Err(e) => {
                eprintln!(
                    "error reply: {}",
                    e.payload().try_to_string().unwrap_or_default()
                );
                invalid += 1;
                continue;
            }
        };
        answered += 1;
        let bytes = sample.payload().to_bytes();
        let doc: serde_json::Value = match serde_json::from_slice(&bytes) {
            Ok(doc) => doc,
            Err(e) => {
                eprintln!("{}: not JSON: {e}", sample.key_expr());
                invalid += 1;
                continue;
            }
        };
        if summary {
            println!("# {}", sample.key_expr());
            for node in doc["@graph"].as_array().into_iter().flatten() {
                println!(
                    "{}\t{}",
                    node["@type"].as_str().unwrap_or("?"),
                    node["@id"].as_str().unwrap_or("?")
                );
            }
        } else {
            println!("{}", serde_json::to_string_pretty(&doc)?);
        }
        match vault_doorbell::validate_caps(&doc) {
            Ok(()) => eprintln!("{}: valid caps v3 (bundled schema)", sample.key_expr()),
            Err(e) => {
                eprintln!("{}: INVALID: {e}", sample.key_expr());
                invalid += 1;
            }
        }
    }
    s.close().await?;
    if answered == 0 {
        return Err(format!("nothing answered {key} within {}s", timeout.as_secs()).into());
    }
    if invalid > 0 {
        return Err(format!("{invalid} invalid reply(ies) on {key}").into());
    }
    Ok(())
}

fn home() -> PathBuf {
    std::env::var_os("HOME")
        .map(PathBuf::from)
        .unwrap_or_else(|| PathBuf::from("."))
}

fn default_share() -> PathBuf {
    // ~/.local/share survives Grok Bot box image updates; ~/.cache and
    // ~/.local/state do not.
    home().join(".local/share/vault-events")
}

fn default_device() -> String {
    std::env::var("VAULT_EVENTS_DEVICE")
        .ok()
        .filter(|s| !s.is_empty())
        .or_else(|| {
            std::fs::read_to_string("/etc/hostname")
                .ok()
                .map(|s| s.trim().to_string())
        })
        .filter(|s| !s.is_empty())
        .unwrap_or_else(|| "unknown".into())
}

#[derive(Subcommand)]
// Parsed once at startup; boxing the Agent flags would only add noise.
#[allow(clippy::large_enum_variant)]
enum Cmd {
    /// Zenoh router + latest-state storage (+ optional one-way Drive backup).
    Hub {
        /// Storage directory (default ~/.local/share/vault-events/hub).
        #[arg(long)]
        data_dir: Option<PathBuf>,
        /// Zenoh listen endpoint(s). Defaults to tcp/0.0.0.0:7447 for --role primary;
        /// omitted by default for --role standby (runs in Zenoh client mode).
        #[arg(long)]
        listen: Vec<String>,
        /// Other routers to link to (e.g. tcp/note4.<tailnet>.ts.net:7447).
        #[arg(long)]
        connect: Vec<String>,
        /// Name shown in catch-up replies.
        #[arg(long, default_value = "box")]
        name: String,
        /// Fixed hub role: primary (default) or standby.
        #[arg(long, value_enum, default_value_t = vault_events::standby::HubRole::Primary)]
        role: vault_events::standby::HubRole,
        /// Seconds between periodic standby replication passes.
        #[arg(long, default_value_t = 60)]
        replication_interval: u64,
        /// Seconds primary must be absent before standby promotes (default 45).
        #[arg(long, default_value_t = 45)]
        promote_grace_secs: u64,
        /// Seconds after demotion before standby may promote again (default 120).
        #[arg(long, default_value_t = 120)]
        promote_cooldown_secs: u64,
        /// Max age in seconds of last replication pass when not mirroring (default 600).
        #[arg(long, default_value_t = 600)]
        stale_limit_secs: u64,
        /// Bounded seconds primary waits at startup to reconcile from a standby (default 60).
        #[arg(long, default_value_t = 60)]
        reconcile_wait_secs: u64,
        /// vault-rclone config.env; enables `vault-rclone backup` after
        /// stored changes. Off unless given.
        #[arg(long)]
        backup_config: Option<PathBuf>,
        /// Seconds between the first stored change and the backup run.
        #[arg(long, default_value_t = 300)]
        backup_interval: u64,
        /// Run the backup as `--dry-run` only.
        #[arg(long)]
        backup_dry_run: bool,
        /// Files larger than this (bytes) travel as a blob reference plus
        /// chunks pulled over Zenoh queries instead of one inline message.
        #[arg(long, env = "VAULT_EVENTS_INLINE_MAX", default_value_t = blob::DEFAULT_INLINE_MAX)]
        inline_max: u64,
        /// Chunk size (bytes) for blob transfers.
        #[arg(long, env = "VAULT_EVENTS_CHUNK_SIZE", default_value_t = blob::DEFAULT_CHUNK_SIZE)]
        chunk_size: u64,
        /// Optional Ontology/ directory for Option 1 security policy.
        /// Default: load `Ontology/instances/*.ttl` from the hub store.
        #[arg(long)]
        policy_dir: Option<PathBuf>,
    },
    /// Watch a vault folder, publish local saves, apply incoming events.
    Agent {
        /// Vault root. Default: VAULT_LOCAL from the vault-rclone config.
        #[arg(long)]
        vault: Option<PathBuf>,
        /// Device id carried in events and conflict names.
        #[arg(long)]
        device: Option<String>,
        /// Agent state (default ~/.local/share/vault-events/agent).
        #[arg(long)]
        state_dir: Option<PathBuf>,
        /// Hub endpoint(s).
        #[arg(long, default_values_t = [format!("tcp/127.0.0.1:{}", net::DEFAULT_PORT)])]
        connect: Vec<String>,
        /// Listen endpoint(s). Empty (the default) keeps client mode.
        /// Repeat to open a router that still dials `--connect`.
        #[arg(long)]
        listen: Vec<String>,
        #[arg(long, default_value_t = vault::DEFAULT_MAX_BYTES)]
        max_bytes: u64,
        #[arg(long, default_value_t = agent::DEFAULT_MAX_DELETE)]
        max_delete: usize,
        #[arg(long, default_value_t = agent::DEFAULT_MIN_FILES)]
        min_files: usize,
        #[arg(long, default_value_t = 750)]
        debounce_ms: u64,
        #[arg(long, default_value_t = 300)]
        catchup_secs: u64,
        /// Seconds to wait for the hub liveliness token before the first
        /// catch-up (then try anyway).
        #[arg(long, default_value_t = 30)]
        hub_wait_secs: u64,
        /// Milliseconds to debounce a hub-token reappearance before
        /// retriggering catch-up.
        #[arg(long, default_value_t = 3000)]
        catchup_debounce_ms: u64,
        #[arg(long, default_value_t = 600)]
        rescan_secs: u64,
        /// Program part of this agent's writer label (`<device>/<program>`).
        #[arg(long, default_value = agent::DEFAULT_PROGRAM)]
        program: String,
        /// vault-rclone marker dir; changes seen while `sync.running` is
        /// there (or <5 s after) are labelled `<device>/bisync`. Default:
        /// next to BISYNC_WORKDIR from the vault-rclone config, if that
        /// config loads.
        #[arg(long)]
        bisync_marker_dir: Option<PathBuf>,
        /// Do not look for a bisync marker (hosts without Drive bisync).
        #[arg(long)]
        no_bisync_marker: bool,
        /// Files larger than this (bytes) travel as a blob reference plus
        /// chunks pulled over Zenoh queries instead of one inline message.
        #[arg(long, env = "VAULT_EVENTS_INLINE_MAX", default_value_t = blob::DEFAULT_INLINE_MAX)]
        inline_max: u64,
        /// Chunk size (bytes) for blob transfers.
        #[arg(long, env = "VAULT_EVENTS_CHUNK_SIZE", default_value_t = blob::DEFAULT_CHUNK_SIZE)]
        chunk_size: u64,
        /// Advertise `vault/caps/<device>` for vault search. Omit to leave caps off.
        /// This is the chat completions URL VaultHome will call.
        #[arg(long)]
        caps_endpoint: Option<String>,
        /// Human label in the caps document.
        #[arg(long)]
        caps_label: Option<String>,
        /// Human comment in the caps document.
        #[arg(long)]
        caps_comment: Option<String>,
        /// Loopback llama-server used to read `ready` and `nCtx`.
        #[arg(long, default_value = "http://127.0.0.1:8080")]
        caps_llama_url: String,
        /// vault-searchd socket. Default: `$XDG_RUNTIME_DIR/vault-search.sock`.
        #[arg(long)]
        caps_search_socket: Option<PathBuf>,
        /// Llama model env file written by the doorbell `LlamaSwitch` worker.
        /// Default: `~/.config/llama-server/model.env`. A missing file
        /// leaves `servesModel` out of the caps document.
        #[arg(long)]
        caps_model_env: Option<PathBuf>,
        /// Llama allowlist (`models.toml`). Default:
        /// `~/.config/llama-server/models.toml`. A missing file leaves
        /// `availableModel` out of the caps document.
        #[arg(long)]
        caps_allowlist: Option<PathBuf>,
        /// Directory of local caps fragments (caps v3 documents, `*.json`)
        /// whose nodes are appended to every `vault/caps/<device>` reply.
        /// Default: `$XDG_CONFIG_HOME/vault-events/caps.d`, else
        /// `~/.config/vault-events/caps.d`. A missing directory adds nothing.
        #[arg(long, env = "VAULT_EVENTS_CAPS_DIR")]
        caps_dir: Option<PathBuf>,
        /// Do not read caps fragments.
        #[arg(long, conflicts_with = "caps_dir")]
        no_caps_dir: bool,
        /// A fragment not rewritten for this many seconds loses its live
        /// values (`ready`, `activeSessions`, `nCtx`, ...).
        #[arg(long, default_value_t = caps_fragments::DEFAULT_LIVE_SECS)]
        caps_fragment_live_secs: u64,
        /// Loopback Qwen chat proxy (chat_proxy.py) probed for the software
        /// inventory in caps.
        #[arg(long, default_value = vault_events::sync_status::DEFAULT_PROXY_URL)]
        caps_proxy_url: String,
        /// Leave AgentSyncStatus and SoftwareInventory out of caps.
        #[arg(long)]
        no_caps_status: bool,
        /// Optional Ontology/ directory for Option 1 security policy.
        /// Default: `<vault>/Ontology` when present.
        #[arg(long)]
        policy_dir: Option<PathBuf>,
    },
    /// Show this device in Zorg without syncing a vault: declare
    /// `vault/presence/<device>` and answer `vault/caps/<device>` (caps v3:
    /// SoftwareInventory, local caps fragments, ZenohSession). No vault
    /// folder, no state dir, no subscription to `vault/notes/**`.
    Beacon {
        /// Device id, for example `note4c`. Required: it names the presence
        /// and caps keys, so it never defaults to the hostname.
        #[arg(long)]
        device: String,
        /// Router endpoint(s) to dial, repeatable like `agent --connect`.
        #[arg(long, default_values_t = [format!("tcp/127.0.0.1:{}", net::DEFAULT_PORT)])]
        connect: Vec<String>,
        /// Directory of local caps fragments (caps v3 documents, `*.json`)
        /// whose nodes are appended to every `vault/caps/<device>` reply.
        /// Default: `$XDG_CONFIG_HOME/vault-events/caps.d`, else
        /// `~/.config/vault-events/caps.d`. A missing directory adds nothing.
        #[arg(long, env = "VAULT_EVENTS_CAPS_DIR")]
        caps_dir: Option<PathBuf>,
        /// Do not read caps fragments.
        #[arg(long, conflicts_with = "caps_dir")]
        no_caps_dir: bool,
        /// A fragment not rewritten for this many seconds loses its live
        /// values (`ready`, `activeSessions`, `nCtx`, ...).
        #[arg(long, default_value_t = caps_fragments::DEFAULT_LIVE_SECS)]
        caps_fragment_live_secs: u64,
        /// Loopback llama-server probed for the software inventory.
        #[arg(long, default_value = "http://127.0.0.1:8080")]
        caps_llama_url: String,
        /// vault-searchd socket probed for the software inventory.
        /// Default: `$XDG_RUNTIME_DIR/vault-search.sock`.
        #[arg(long)]
        caps_search_socket: Option<PathBuf>,
        /// Loopback Qwen chat proxy probed for the software inventory.
        #[arg(long, default_value = vault_events::sync_status::DEFAULT_PROXY_URL)]
        caps_proxy_url: String,
    },
    /// Print one caps v3 document for vault search, after a live probe. Exits.
    Caps {
        /// Device id, for example `towerx`.
        #[arg(long)]
        device: String,
        /// Chat completions URL.
        #[arg(long)]
        endpoint: String,
        #[arg(long)]
        label: Option<String>,
        #[arg(long)]
        comment: Option<String>,
        #[arg(long, default_value = "http://127.0.0.1:8080")]
        llama_url: String,
        #[arg(long)]
        search_socket: Option<PathBuf>,
        /// Llama allowlist. Default: `~/.config/llama-server/models.toml`.
        #[arg(long)]
        allowlist: Option<PathBuf>,
        /// Directory of local caps fragments (caps v3 documents, `*.json`)
        /// whose nodes are appended to every `vault/caps/<device>` reply.
        /// Default: `$XDG_CONFIG_HOME/vault-events/caps.d`, else
        /// `~/.config/vault-events/caps.d`. A missing directory adds nothing.
        #[arg(long, env = "VAULT_EVENTS_CAPS_DIR")]
        caps_dir: Option<PathBuf>,
        /// Do not read caps fragments.
        #[arg(long, conflicts_with = "caps_dir")]
        no_caps_dir: bool,
        /// A fragment not rewritten for this many seconds loses its live
        /// values (`ready`, `activeSessions`, `nCtx`, ...).
        #[arg(long, default_value_t = caps_fragments::DEFAULT_LIVE_SECS)]
        caps_fragment_live_secs: u64,
    },
    /// Ask the network for `vault/caps/<device>` (a Zenoh GET), print the
    /// reply and check it against the bundled caps v3 schema. Exits 1 when
    /// nothing answers or a reply is invalid.
    CapsGet {
        /// Device id, for example `towerx`.
        device: String,
        #[arg(long, default_values_t = [format!("tcp/127.0.0.1:{}", net::DEFAULT_PORT)])]
        connect: Vec<String>,
        /// Seconds to wait for replies.
        #[arg(long, default_value_t = 5)]
        timeout: u64,
        /// Print only the `@id` and `@type` of each node.
        #[arg(long)]
        summary: bool,
    },
    /// Write (or delete) one note as a named writer: reads the content from
    /// stdin, writes it atomically, and leaves a claim so the running agent
    /// publishes it as `<device>/<name>` (cause local-edit / delete).
    Write {
        /// Writer name (`galanonim`). Default: $VAULT_EVENTS_WRITER.
        #[arg(long = "as", alias = "writer")]
        as_name: Option<String>,
        /// Vault-relative path, e.g. `Daily/2026-11-19.md`.
        path: String,
        /// Delete the note instead of writing stdin.
        #[arg(long)]
        delete: bool,
        /// Vault root. Default: VAULT_LOCAL from the vault-rclone config.
        #[arg(long)]
        vault: Option<PathBuf>,
        /// Agent state dir (claims live under <state-dir>/claims).
        #[arg(long)]
        state_dir: Option<PathBuf>,
        /// Seconds to wait for the agent to pick the change up (0 = don't).
        #[arg(long, default_value_t = 10)]
        wait_secs: u64,
    },
    /// Provenance history of one path from the hub (newest first),
    /// then the devices that confirmed the current version.
    Who {
        path: String,
        #[arg(long, default_values_t = [format!("tcp/127.0.0.1:{}", net::DEFAULT_PORT)])]
        connect: Vec<String>,
        #[arg(long, default_value_t = 20)]
        limit: usize,
        /// Requester name sent as `from=` (shows in the hub log).
        #[arg(long, default_value = net::CLI_REQUESTER)]
        device: String,
    },
    /// Transfer diagnostics: pull one blob (`get`) or serve one file's
    /// chunks (`serve`) without touching any vault. `get` prints the timing.
    #[command(subcommand)]
    Blob(BlobCmd),
    /// Print what the hub stores (path, version, origin) via the index query.
    Index {
        #[arg(long, default_values_t = [format!("tcp/127.0.0.1:{}", net::DEFAULT_PORT)])]
        connect: Vec<String>,
        /// Only print counts.
        #[arg(long)]
        summary: bool,
        /// Requester name sent as `from=` (shows in the hub log).
        #[arg(long, default_value = net::CLI_REQUESTER)]
        device: String,
    },
    /// Devices online now (presence tokens), with last-seen and build.
    Peers {
        #[arg(long, default_values_t = [format!("tcp/127.0.0.1:{}", net::DEFAULT_PORT)])]
        connect: Vec<String>,
        /// Requester name sent as `from=` (shows in the hub log).
        #[arg(long, default_value = net::CLI_REQUESTER)]
        device: String,
    },
    /// Doorbell workers online now (`vault/workers/*`) and their snapshots.
    Workers {
        #[arg(long, default_values_t = [format!("tcp/127.0.0.1:{}", net::DEFAULT_PORT)])]
        connect: Vec<String>,
        /// Requester name sent as `from=`.
        #[arg(long, default_value = net::CLI_REQUESTER)]
        device: String,
    },
    /// Vaultgram with Zenoh messaging off: run the doorbell workers from
    /// `~/.config/vault-doorbell/config.env` and scan `Agents/Requests/**`
    /// in a vault folder that something else syncs (rclone, Drive). No hub,
    /// no router, no agent, no network.
    DoorbellNotes {
        /// Vault root (default: VAULT_LOCAL from the vault-rclone config).
        #[arg(long)]
        vault: Option<PathBuf>,
        /// State dir for writer-claim bookkeeping.
        #[arg(long)]
        state_dir: Option<PathBuf>,
        #[arg(long, default_value_t = vault::DEFAULT_MAX_BYTES)]
        max_bytes: u64,
    },
    /// Print the WorkerRuntime nodes for this host's doorbell config.
    /// No Zenoh, no network, nothing written.
    DoorbellSettings {
        /// Pretty-print the runtime-only caps v3 document.
        #[arg(long)]
        json: bool,
    },
    /// Print what the grok worker's environment looks like from this
    /// process: identity, session, PATH, proxy and CA settings, resolv.conf,
    /// `grok --version`, DNS/TCP/HTTPS reachability of api.x.ai and whether
    /// `~/.grok/auth.json` is readable. Secrets are never printed. Run it
    /// from the same launch path as the worker to compare launch paths.
    DoorbellDiag {
        /// Also print the environment (secret-looking values redacted).
        #[arg(long)]
        env: bool,
        /// Skip the DNS, TCP and HTTPS checks.
        #[arg(long)]
        no_net: bool,
        /// Also run one real grok job (the worker's own runner) asking for pong.
        #[arg(long)]
        pong: bool,
        /// Deadline for the pong job.
        #[arg(long, default_value_t = 150)]
        pong_secs: u64,
    },
    /// Validate a doorbell request file and put it on `vault/request/<to>`.
    /// With `--wait`, subscribe to the callback first, then put, then wait
    /// for the callback with the same id (prints it like `doorbell-wait`).
    DoorbellPut {
        file: PathBuf,
        #[arg(long, default_values_t = [format!("tcp/127.0.0.1:{}", net::DEFAULT_PORT)])]
        connect: Vec<String>,
        /// Subscribe to `vault/callback/<bot>` before putting the request,
        /// then wait for its callback. The bot is the request's `callback`,
        /// else its `from`. Use this instead of `doorbell-put` followed by
        /// `doorbell-wait`: callbacks are not stored, so one published
        /// before `doorbell-wait` starts (a fast rejection) is missed.
        #[arg(long)]
        wait: bool,
        /// With `--wait`: how long to wait for the callback.
        #[arg(long, default_value_t = 30, requires = "wait")]
        timeout_secs: u64,
    },
    /// Encrypted secrets (age) under `Secrets/<zone>/<area>/<name>.age`.
    /// Plaintext is only ever printed to stdout by `secret get`.
    #[command(subcommand)]
    Secret(SecretCmd),
    /// List or switch this host's llama-server model, with the same
    /// allowlist, quiet hours, lock, and rollback as the `LlamaSwitch`
    /// doorbell worker. Runs locally; no Zenoh, no callback, no result note.
    #[command(subcommand)]
    Llama(LlamaCmd),
    /// Wait until `vault/callback/<bot>` carries a callback for `id`.
    /// Only callbacks published after this command has subscribed are seen;
    /// a fast callback (for example an instant rejection) can be missed.
    /// To send a request and get its callback, use `doorbell-put --wait`.
    DoorbellWait {
        bot: String,
        id: String,
        #[arg(long, default_values_t = [format!("tcp/127.0.0.1:{}", net::DEFAULT_PORT)])]
        connect: Vec<String>,
        #[arg(long, default_value_t = 30)]
        timeout_secs: u64,
    },
}

#[derive(Subcommand)]
enum SecretCmd {
    /// Create this device's age identity if missing
    /// (~/.config/vault-secrets/identity.txt, mode 0600; override with
    /// $VAULT_SECRETS_IDENTITY). Prints only the public key and the Turtle
    /// line to add to the device in the ontology. Never prints the private key.
    Keygen {
        /// Device id or CURIE for the Turtle line, e.g. `s24` or `vid:s24`.
        #[arg(long)]
        device: Option<String>,
        /// Identity file (default ~/.config/vault-secrets/identity.txt).
        #[arg(long)]
        identity: Option<PathBuf>,
    },
    /// List the devices and age public keys that a secret path's zone resolves to.
    Recipients {
        /// Vault-relative path, e.g. `Secrets/zone-pawel/cameras/xperia-m2.age`.
        path: String,
        /// Vault root. Default: VAULT_LOCAL from the vault-rclone config.
        #[arg(long)]
        vault: Option<PathBuf>,
    },
    /// Encrypt a username/password to the zone's recipients and write it
    /// through the normal vault write path (claim + atomic write, published by
    /// the agent). The password is read from stdin, or from a no-echo prompt
    /// when stdin is a terminal. It is never taken from the command line.
    Put {
        /// Vault-relative path under Secrets/, ending in .age.
        path: String,
        #[arg(long)]
        username: String,
        /// Optional non-secret note stored inside the encrypted JSON.
        #[arg(long)]
        note: Option<String>,
        /// Writer name. Default: $VAULT_EVENTS_WRITER.
        #[arg(long = "as", alias = "writer")]
        as_name: Option<String>,
        #[arg(long)]
        vault: Option<PathBuf>,
        #[arg(long)]
        state_dir: Option<PathBuf>,
    },
    /// Decrypt a secret with this device's identity and print it to STDOUT.
    /// Warning: the output is plaintext; do not redirect it into the vault,
    /// logs or files. Without --field the JSON {username, password, note?} is printed.
    Get {
        path: String,
        /// Print only one field: username, password or note.
        #[arg(long)]
        field: Option<String>,
        #[arg(long)]
        identity: Option<PathBuf>,
        #[arg(long)]
        vault: Option<PathBuf>,
    },
    /// Re-encrypt one secret (or every Secrets/**/*.age with --all) to the
    /// zone's current recipients. Reports devices added or removed and warns
    /// that passwords must be rotated when a device lost access.
    Rekey {
        path: Option<String>,
        #[arg(long)]
        all: bool,
        #[arg(long = "as", alias = "writer")]
        as_name: Option<String>,
        #[arg(long)]
        identity: Option<PathBuf>,
        #[arg(long)]
        vault: Option<PathBuf>,
        #[arg(long)]
        state_dir: Option<PathBuf>,
    },
}

#[derive(Subcommand)]
enum LlamaCmd {
    /// The allowlist, the selected model, and what llama-server reports.
    List,
    /// Stop llama-server, select allowlist id ID, start it, wait for health.
    Switch { id: String },
}

#[derive(Subcommand)]
enum BlobCmd {
    /// Pull blob <SHA256> (SIZE bytes) chunk by chunk and verify it.
    Get {
        sha256: String,
        size: u64,
        #[arg(long, default_value_t = blob::DEFAULT_CHUNK_SIZE)]
        chunk_size: u64,
        #[arg(long, default_values_t = [format!("tcp/127.0.0.1:{}", net::DEFAULT_PORT)])]
        connect: Vec<String>,
        /// Also write the verified bytes here.
        #[arg(long)]
        out: Option<PathBuf>,
        /// Ask like an agent fetching a file from this device (hub first,
        /// then the device, then anyone). Default: ask everyone.
        #[arg(long)]
        origin: Option<String>,
        /// Requester name sent as `from=` (shows in the hub log).
        #[arg(long, default_value = net::CLI_REQUESTER)]
        device: String,
    },
    /// Time one raw query (all targets): replies and when it closes.
    Ping {
        selector: String,
        #[arg(long, default_values_t = [format!("tcp/127.0.0.1:{}", net::DEFAULT_PORT)])]
        connect: Vec<String>,
    },
    /// Serve FILE's chunks under its SHA-256 for SECS seconds.
    Serve {
        file: PathBuf,
        #[arg(long, default_values_t = [format!("tcp/127.0.0.1:{}", net::DEFAULT_PORT)])]
        connect: Vec<String>,
        #[arg(long, default_value_t = 120)]
        secs: u64,
        /// Answer as this device (`src=<device>` or `any`).
        #[arg(long, default_value = "probe")]
        device: String,
    },
}

fn transfer_opts(inline_max: u64, chunk_size: u64) -> blob::TransferOpts {
    blob::TransferOpts {
        inline_max,
        chunk_size,
        ..Default::default()
    }
    .normalized()
}

fn main() -> ExitCode {
    tracing_subscriber::fmt()
        .with_env_filter(
            EnvFilter::try_from_env("VAULT_EVENTS_LOG")
                .unwrap_or_else(|_| EnvFilter::new("info,zenoh=warn")),
        )
        .with_writer(std::io::stderr)
        .init();
    let cli = Cli::parse();
    let rt = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
        .expect("tokio");
    match rt.block_on(run(cli)) {
        Ok(()) => ExitCode::SUCCESS,
        Err(e) => {
            eprintln!("vault-events: {e}");
            ExitCode::from(1)
        }
    }
}

fn secret_vault_root(vault: Option<PathBuf>) -> Result<PathBuf, net::BoxError> {
    match vault {
        Some(v) => Ok(v),
        None => Ok(vault_rclone::Config::load(None)?
            .require_local()?
            .to_path_buf()),
    }
}

fn secret_writer(as_name: Option<String>) -> Result<String, net::BoxError> {
    let name = as_name
        .or_else(|| std::env::var("VAULT_EVENTS_WRITER").ok())
        .filter(|s| !s.is_empty())
        .ok_or("give --as <name> or set VAULT_EVENTS_WRITER")?;
    if !claims::valid_writer_name(&name) {
        return Err(format!("writer {name:?}: use [A-Za-z0-9._-], max 32").into());
    }
    Ok(name)
}

fn run_secret(op: SecretCmd) -> Result<(), net::BoxError> {
    match op {
        SecretCmd::Keygen { device, identity } => {
            let path = identity.unwrap_or_else(secret::default_identity_path);
            let out = secret::keygen(&path)?;
            let dev = device
                .as_deref()
                .map(secret::device_curie)
                .unwrap_or_else(|| "vid:<device>".to_string());
            println!("{}", out.public_key);
            println!("{dev} vault:agePublicKey \"{}\" .", out.public_key);
            eprintln!(
                "{} identity {}",
                if out.created { "created" } else { "existing" },
                path.display()
            );
        }
        SecretCmd::Recipients { path, vault } => {
            let root = secret_vault_root(vault)?;
            let ont = secret::SecretOntology::load_from_vault(&root)?;
            print!("{}", secret::recipients_report(&ont, &path)?);
        }
        SecretCmd::Put {
            path,
            username,
            note,
            as_name,
            vault,
            state_dir,
        } => {
            secret::validate_secret_path(&path)?;
            let writer = secret_writer(as_name)?;
            let root = secret_vault_root(vault)?;
            let ont = secret::SecretOntology::load_from_vault(&root)?;
            let password = secret::read_password(secret::stdin_is_tty())?;
            let ctx = secret::WriteCtx {
                vault_root: root,
                state_dir: state_dir.unwrap_or_else(|| default_share().join("agent")),
                writer,
            };
            println!(
                "{}",
                secret::put(
                    &ctx,
                    &ont,
                    secret::PutArgs {
                        path,
                        username,
                        note
                    },
                    password
                )?
            );
        }
        SecretCmd::Get {
            path,
            field,
            identity,
            vault,
        } => {
            let root = secret_vault_root(vault)?;
            let id = identity.unwrap_or_else(secret::default_identity_path);
            let out = secret::get(&root, &id, &path, field.as_deref())?;
            println!("{out}");
        }
        SecretCmd::Rekey {
            path,
            all,
            as_name,
            identity,
            vault,
            state_dir,
        } => {
            if all == path.is_some() {
                return Err("give exactly one of <path> or --all".into());
            }
            let writer = secret_writer(as_name)?;
            let root = secret_vault_root(vault)?;
            let ont = secret::SecretOntology::load_from_vault(&root)?;
            let id = identity.unwrap_or_else(secret::default_identity_path);
            let ctx = secret::WriteCtx {
                vault_root: root,
                state_dir: state_dir.unwrap_or_else(|| default_share().join("agent")),
                writer,
            };
            let (report, warn) = match path {
                Some(p) => secret::rekey_one(&ctx, &ont, &id, &p)?,
                None => secret::rekey_all(&ctx, &ont, &id)?,
            };
            println!("{report}");
            if warn {
                return Err("rekey finished with warnings or errors (see above)".into());
            }
        }
    }
    Ok(())
}

async fn run(cli: Cli) -> Result<(), net::BoxError> {
    match cli.cmd {
        Cmd::Hub {
            data_dir,
            mut listen,
            connect,
            name,
            role,
            replication_interval,
            promote_grace_secs,
            promote_cooldown_secs,
            stale_limit_secs,
            reconcile_wait_secs,
            backup_config,
            backup_interval,
            backup_dry_run,
            inline_max,
            chunk_size,
            policy_dir,
        } => {
            if listen.is_empty() && role == vault_events::standby::HubRole::Primary {
                listen.push(format!("tcp/0.0.0.0:{}", net::DEFAULT_PORT));
            }
            let standby = vault_events::standby::StandbyOpts {
                replication_interval: Duration::from_secs(replication_interval),
                promote_grace: Duration::from_secs(promote_grace_secs),
                promote_cooldown: Duration::from_secs(promote_cooldown_secs),
                stale_limit: Duration::from_secs(stale_limit_secs),
                reconcile_wait: Duration::from_secs(reconcile_wait_secs),
                ..Default::default()
            };
            let opts = hub::HubOpts {
                data_dir: data_dir.unwrap_or_else(|| default_share().join("hub")),
                listen,
                connect,
                name,
                role,
                standby,
                backup_config,
                backup_interval: Duration::from_secs(backup_interval),
                backup_dry_run,
                transfer: transfer_opts(inline_max, chunk_size),
                host_doorbell: true,
                policy_dir,
            };
            hub::run(opts, None).await
        }
        Cmd::Agent {
            vault,
            device,
            state_dir,
            connect,
            listen,
            max_bytes,
            max_delete,
            min_files,
            debounce_ms,
            catchup_secs,
            hub_wait_secs,
            catchup_debounce_ms,
            rescan_secs,
            program,
            bisync_marker_dir,
            no_bisync_marker,
            inline_max,
            chunk_size,
            caps_endpoint,
            caps_label,
            caps_comment,
            caps_llama_url,
            caps_search_socket,
            caps_model_env,
            caps_allowlist,
            caps_dir,
            no_caps_dir,
            caps_fragment_live_secs,
            caps_proxy_url,
            no_caps_status,
            policy_dir,
        } => {
            if !claims::valid_writer_name(&program) {
                return Err(format!("--program {program:?}: use [A-Za-z0-9._-], max 32").into());
            }
            let rclone_cfg = vault_rclone::Config::load(None).ok();
            let vault = match vault {
                Some(v) => v,
                None => vault_rclone::Config::load(None)?
                    .require_local()?
                    .to_path_buf(),
            };
            let bisync_marker_dir = if no_bisync_marker {
                None
            } else {
                bisync_marker_dir
                    .or_else(|| rclone_cfg.as_ref().map(vault_rclone::marker::marker_dir))
            };
            let device_id = device.unwrap_or_else(default_device);
            let opts = agent::AgentOpts {
                vault,
                device: device_id.clone(),
                state_dir: state_dir.unwrap_or_else(|| default_share().join("agent")),
                connect,
                listen,
                max_bytes,
                max_delete,
                min_files,
                debounce: Duration::from_millis(debounce_ms),
                catchup_interval: Duration::from_secs(catchup_secs.max(5)),
                rescan_interval: Duration::from_secs(rescan_secs.max(5)),
                query_timeout: Duration::from_secs(20),
                program,
                bisync_marker_dir,
                transfer: transfer_opts(inline_max, chunk_size),
                hub_wait: Duration::from_secs(hub_wait_secs.max(1)),
                catchup_debounce: Duration::from_millis(catchup_debounce_ms),
                caps: match caps_endpoint {
                    Some(endpoint) => Some(
                        caps::identity(
                            &device_id,
                            &endpoint,
                            caps_label.as_deref(),
                            caps_comment.as_deref(),
                        )
                        .map_err(anyhow::Error::msg)?,
                    ),
                    None => None,
                },
                caps_llama_url,
                caps_search_socket: caps_search_socket.unwrap_or_else(caps::default_search_socket),
                caps_model_env: caps_model_env.or_else(caps::default_model_env),
                caps_allowlist: caps_allowlist.or_else(caps::default_allowlist),
                caps_fragments: fragment_dir(
                    caps_dir,
                    no_caps_dir,
                    &device_id,
                    caps_fragment_live_secs,
                ),
                caps_status: !no_caps_status,
                caps_proxy_url,
                host_doorbell: true,
                policy_dir,
            };
            agent::run(opts, None).await
        }
        Cmd::Beacon {
            device,
            connect,
            caps_dir,
            no_caps_dir,
            caps_fragment_live_secs,
            caps_llama_url,
            caps_search_socket,
            caps_proxy_url,
        } => {
            if let Some(why) = beacon::device_problem(&device) {
                return Err(why.into());
            }
            let fragments = fragment_dir(caps_dir, no_caps_dir, &device, caps_fragment_live_secs);
            let opts = beacon::BeaconOpts {
                device,
                connect,
                fragments,
                llama_url: caps_llama_url,
                search_socket: caps_search_socket.unwrap_or_else(caps::default_search_socket),
                proxy_url: caps_proxy_url,
            };
            let (tx, rx) = tokio::sync::watch::channel(false);
            let mut term =
                tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())?;
            let signals = tokio::spawn(async move {
                tokio::select! {
                    _ = tokio::signal::ctrl_c() => {}
                    _ = term.recv() => {}
                }
                let _ = tx.send(true);
            });
            let result = beacon::run(opts, Some(rx)).await;
            signals.abort();
            result
        }
        Cmd::Caps {
            device,
            endpoint,
            label,
            comment,
            llama_url,
            search_socket,
            allowlist,
            caps_dir,
            no_caps_dir,
            caps_fragment_live_secs,
        } => {
            let identity = caps::identity(&device, &endpoint, label.as_deref(), comment.as_deref())
                .map_err(anyhow::Error::msg)?;
            let live = caps::probe_vault_caps(&caps::CapsProbe {
                llama_url,
                search_socket: search_socket.unwrap_or_else(caps::default_search_socket),
                timeout: Duration::from_secs(2),
                model_env: caps::default_model_env(),
                allowlist: allowlist.or_else(caps::default_allowlist),
            });
            let mut doc = caps::vault_caps_document(&identity, &live);
            if let Some(dir) = fragment_dir(caps_dir, no_caps_dir, &device, caps_fragment_live_secs)
            {
                let loaded = dir.load();
                caps_fragments::merge_into(&mut doc, &loaded.nodes);
                for (name, why) in &loaded.rejected {
                    eprintln!("caps fragment {name} skipped: {why}");
                }
                for name in &loaded.stale {
                    eprintln!("caps fragment {name} is stale: live values dropped");
                }
            }
            println!("{}", serde_json::to_string_pretty(&doc)?);
            Ok(())
        }
        Cmd::CapsGet {
            device,
            connect,
            timeout,
            summary,
        } => {
            caps_get(
                &device,
                &connect,
                Duration::from_secs(timeout.max(1)),
                summary,
            )
            .await
        }
        Cmd::Index {
            connect,
            summary,
            device,
        } => {
            let s = zenoh::open(net::client_config(&connect)?).await?;
            let r = net::fetch_index(&s, &device, Duration::from_secs(10)).await?;
            s.close().await?;
            let Some(r) = r else {
                return Err("no hub answered vault/hub/index".into());
            };
            let live = r.stamps.iter().filter(|s| !s.deleted).count();
            println!(
                "hub {}: {} stored, {} live, {} tombstones",
                r.hub,
                r.stamps.len(),
                live,
                r.stamps.len() - live
            );
            if !summary {
                println!("# path\tversion\torigin\twriter\tcause\tsha256");
                for st in &r.stamps {
                    println!(
                        "{}\tv{}\t{}\t{}\t{}\t{}",
                        st.path,
                        st.version,
                        st.origin,
                        st.writer_str(),
                        st.cause_str(),
                        if st.deleted {
                            "deleted"
                        } else {
                            &st.sha256[..12.min(st.sha256.len())]
                        }
                    );
                }
            }
            Ok(())
        }
        Cmd::Write {
            as_name,
            path,
            delete,
            vault,
            state_dir,
            wait_secs,
        } => {
            let name = as_name
                .or_else(|| std::env::var("VAULT_EVENTS_WRITER").ok())
                .filter(|s| !s.is_empty())
                .ok_or("give --as <name> or set VAULT_EVENTS_WRITER")?;
            if !claims::valid_writer_name(&name) {
                return Err(format!("writer {name:?}: use [A-Za-z0-9._-], max 32").into());
            }
            key::validate_rel(&path).map_err(|e| format!("{path}: {e}"))?;
            if !vault::is_synced_path(&path) {
                return Err(format!("{path} is not a synced path").into());
            }
            let vault = match vault {
                Some(v) => v,
                None => vault_rclone::Config::load(None)?
                    .require_local()?
                    .to_path_buf(),
            };
            let fs = vault::VaultFs::new(&vault, u64::MAX);
            let state_dir = state_dir.unwrap_or_else(|| default_share().join("agent"));
            let dir = claims::claims_dir(&state_dir);
            let bytes = if delete {
                None
            } else {
                let mut b = Vec::new();
                std::io::stdin().read_to_end(&mut b)?;
                Some(b)
            };
            let sha = bytes.as_deref().map(event::sha256_hex).unwrap_or_default();
            claims::put(
                &dir,
                &claims::Claim {
                    path: path.clone(),
                    sha256: sha.clone(),
                    writer: name.clone(),
                    ts_ms: event::now_ms(),
                },
            )?;
            match &bytes {
                Some(b) => fs.write_atomic(&path, b)?,
                None => fs.remove(&path)?,
            }
            let what = if delete { "deleted" } else { "wrote" };
            println!(
                "{what} {path}{} as {name}",
                bytes
                    .as_ref()
                    .map(|b| format!(" ({} B)", b.len()))
                    .unwrap_or_default()
            );
            if wait_secs > 0 {
                let t = std::time::Instant::now();
                while t.elapsed() < Duration::from_secs(wait_secs) {
                    if claims::peek(&dir, &path).is_none() {
                        println!("agent picked it up (claim consumed)");
                        return Ok(());
                    }
                    tokio::time::sleep(Duration::from_millis(200)).await;
                }
                eprintln!(
                    "warning: the agent has not picked up {path} within {wait_secs}s (is it running with --state-dir {}?)",
                    state_dir.display()
                );
            }
            Ok(())
        }
        Cmd::Blob(BlobCmd::Get {
            sha256,
            size,
            chunk_size,
            connect,
            out,
            origin,
            device,
        }) => {
            if !event::is_sha256_hex(&sha256) {
                return Err(format!("{sha256}: not a sha256").into());
            }
            let s = zenoh::open(net::client_config(&connect)?).await?;
            tokio::time::sleep(Duration::from_millis(500)).await;
            let topts = blob::TransferOpts::from_env();
            let src = match &origin {
                Some(o) => blob::ZenohSource::for_agent(s.clone(), &topts, o, &device),
                None => blob::ZenohSource::new(s.clone(), &topts, &device),
            };
            let tmp =
                std::env::temp_dir().join(format!("vault-events-probe-{}", std::process::id()));
            std::fs::create_dir_all(&tmp)?;
            let info = event::BlobInfo::new(size, chunk_size);
            let res = blob::fetch(&src, &tmp, &sha256, &info, &topts).await;
            let _ = std::fs::remove_dir_all(&tmp);
            s.close().await?;
            let f = res?;
            println!(
                "fetched {} B in {} chunks in {} ms ({} retried), sha256 ok",
                f.bytes.len(),
                f.chunks,
                f.elapsed.as_millis(),
                f.retries
            );
            if let Some(o) = out {
                std::fs::write(o, &f.bytes)?;
            }
            Ok(())
        }
        Cmd::Blob(BlobCmd::Ping { selector, connect }) => {
            let s = zenoh::open(net::client_config(&connect)?).await?;
            tokio::time::sleep(Duration::from_millis(500)).await;
            for target in [
                zenoh::query::QueryTarget::BestMatching,
                zenoh::query::QueryTarget::All,
            ] {
                let t = std::time::Instant::now();
                let r = s
                    .get(selector.as_str())
                    .target(target)
                    .consolidation(zenoh::query::ConsolidationMode::None)
                    .timeout(Duration::from_secs(20))
                    .await?;
                while let Ok(rep) = r.recv_async().await {
                    let n = rep.result().map(|x| x.payload().len()).unwrap_or(0);
                    println!("{target:?}: reply {n} B at {} ms", t.elapsed().as_millis());
                }
                println!("{target:?}: closed at {} ms", t.elapsed().as_millis());
            }
            s.close().await?;
            Ok(())
        }
        Cmd::Blob(BlobCmd::Serve {
            file,
            connect,
            secs,
            device,
        }) => {
            let bytes = std::fs::read(&file)?;
            let sha = event::sha256_hex(&bytes);
            let size = bytes.len();
            let s = zenoh::open(net::client_config(&connect)?).await?;
            let cache = Arc::new(blob::OutgoingCache::default());
            cache.insert_named(&sha, &file.display().to_string(), bytes);
            let names = cache.clone();
            let server = blob::serve(
                &s,
                blob::Role::Agent(device),
                move |sha, i, cs| cache.chunk_sized(sha, i, cs),
                move |sha| {
                    let n = names.name(&sha);
                    async move { n }
                },
            )
            .await?;
            println!("serving {sha} ({size} B) for {secs} s");
            tokio::time::sleep(Duration::from_secs(secs)).await;
            drop(server);
            s.close().await?;
            Ok(())
        }
        Cmd::Who {
            path,
            connect,
            limit,
            device,
        } => {
            key::validate_rel(&path).map_err(|e| format!("{path}: {e}"))?;
            let s = zenoh::open(net::client_config(&connect)?).await?;
            let r = net::fetch_history(&s, &path, limit, &device, Duration::from_secs(10)).await?;
            s.close().await?;
            let Some(r) = r else {
                return Err("no hub answered vault/hub/history (older hub build?)".into());
            };
            println!(
                "hub {}: {} history entries for {} (newest first)",
                r.hub,
                r.entries.len(),
                r.path
            );
            for e in &r.entries {
                println!("{}", who_line(e));
            }
            for line in who_ack_lines(&r) {
                println!("{line}");
            }
            Ok(())
        }
        Cmd::Peers { connect, device } => {
            let s = zenoh::open(net::client_config(&connect)?).await?;
            tokio::time::sleep(Duration::from_millis(500)).await;
            let t = Duration::from_secs(5);
            let reply = presence::fetch_hub_presence(&s, &device, t).await;
            let (lines, online) = match reply {
                Some(r) => {
                    let mut out = vec![format!("hub {} ({})", r.hub, r.hub_build)];
                    out.extend(peer_lines(&r.peers, r.now_ms));
                    let mut online: BTreeSet<String> = r
                        .peers
                        .iter()
                        .filter(|p| p.online)
                        .map(|p| p.device.clone())
                        .collect();
                    online.insert(r.hub.clone());
                    (out, online)
                }
                None => {
                    // Older hub: ask the tokens and each device directly.
                    let mut out =
                        vec!["no hub presence reply (older hub?); live tokens:".to_string()];
                    let mut peers = Vec::new();
                    let now = event::now_ms();
                    for d in presence::live_tokens(&s, t).await {
                        let info = presence::fetch_info(&s, &d, &device, t).await;
                        peers.push(presence::Peer {
                            device: d,
                            online: true,
                            since_ms: info.as_ref().map(|i| i.started_ms).unwrap_or(now),
                            last_seen_ms: now,
                            info,
                            tokens: 1,
                        });
                    }
                    out.extend(peer_lines(&peers, now));
                    let online = peers.into_iter().map(|p| p.device).collect();
                    (out, online)
                }
            };
            let mismatches = zenoh_caps::mismatch_lines(&zenoh_caps::fetch_ads(&s).await, &online);
            s.close().await?;
            for l in lines {
                println!("{l}");
            }
            for line in mismatches {
                println!("{line}");
            }
            Ok(())
        }
        Cmd::Workers { connect, device } => {
            let s = zenoh::open(net::client_config(&connect)?).await?;
            tokio::time::sleep(Duration::from_millis(500)).await;
            let rows = vault_doorbell::list_workers(&s, &device, Duration::from_secs(5)).await?;
            let mut online = BTreeSet::new();
            for row in &rows {
                if let Some(id) = row
                    .snapshot
                    .as_ref()
                    .and_then(|doc| doc.pointer("/hostedOn/deviceId"))
                    .and_then(|v| v.as_str())
                {
                    online.insert(id.to_string());
                }
            }
            let mismatches = zenoh_caps::mismatch_lines(&zenoh_caps::fetch_ads(&s).await, &online);
            s.close().await?;
            if rows.is_empty() {
                println!("(no doorbell workers)");
            }
            for row in rows {
                match &row.snapshot {
                    Some(doc) => match vault_doorbell::validate_worker(doc) {
                        Ok(()) => println!(
                            "{}  status {}",
                            row.worker_id,
                            doc.get("status")
                                .and_then(|v| v.as_str())
                                .unwrap_or("omitted")
                        ),
                        Err(err) => println!("{}  invalid snapshot: {err}", row.worker_id),
                    },
                    None => println!("{}  (no snapshot)", row.worker_id),
                }
                if let Some(doc) = &row.snapshot {
                    println!("{}", serde_json::to_string_pretty(doc)?);
                }
            }
            for line in mismatches {
                println!("{line}");
            }
            Ok(())
        }
        Cmd::DoorbellSettings { json } => {
            let Some(host) = vault_doorbell::load()? else {
                return Err("the doorbell is off".into());
            };
            match vault_doorbell::doorbell_settings_of(&host, &net::doorbell_build()) {
                vault_doorbell::DoorbellSettings::Empty { skipped } => {
                    for reason in skipped {
                        eprintln!("{reason}");
                    }
                    Err("no doorbell worker is configured".into())
                }
                vault_doorbell::DoorbellSettings::Ready { document, skipped } => {
                    for reason in skipped {
                        eprintln!("{reason}");
                    }
                    if json {
                        println!("{}", serde_json::to_string_pretty(&document)?);
                    } else if let Some(nodes) = document.get("@graph").and_then(|v| v.as_array()) {
                        for node in nodes {
                            println!("{}", vault_doorbell::runtime_line(node));
                        }
                    }
                    Ok(())
                }
            }
        }
        Cmd::DoorbellDiag {
            env,
            no_net,
            pong,
            pong_secs,
        } => {
            let lines = vault_doorbell::diag_report(vault_doorbell::DiagOptions {
                env,
                net: !no_net,
                pong,
                pong_timeout: std::time::Duration::from_secs(pong_secs.clamp(10, 900)),
            })
            .await;
            for line in lines {
                println!("{line}");
            }
            Ok(())
        }
        Cmd::DoorbellNotes {
            vault,
            state_dir,
            max_bytes,
        } => {
            let vault = match vault {
                Some(v) => v,
                None => vault_rclone::Config::load(None)?
                    .require_local()?
                    .to_path_buf(),
            };
            agent::run_notes_only(
                vault,
                state_dir.unwrap_or_else(|| default_share().join("notes-only")),
                max_bytes,
            )
            .await
        }
        Cmd::DoorbellPut {
            file,
            connect,
            wait,
            timeout_secs,
        } => {
            let bytes = std::fs::read(&file)?;
            let doc: serde_json::Value = serde_json::from_slice(&bytes)?;
            let s = zenoh::open(net::client_config(&connect)?).await?;
            tokio::time::sleep(Duration::from_millis(300)).await;
            if wait {
                let (key, callback) = vault_doorbell::put_request_and_wait(
                    &s,
                    &doc,
                    Duration::from_secs(timeout_secs.max(1)),
                )
                .await?;
                s.close().await?;
                eprintln!("put {key}");
                println!("{}", serde_json::to_string_pretty(&callback)?);
                return Ok(());
            }
            let key = vault_doorbell::put_request(&s, &doc).await?;
            s.close().await?;
            println!("put {key}");
            Ok(())
        }
        Cmd::Secret(op) => run_secret(op),
        Cmd::Llama(op) => {
            let switch = vault_doorbell::load_llama()?;
            let body = match op {
                LlamaCmd::List => "list".to_string(),
                LlamaCmd::Switch { id } => format!("switch {id}"),
            };
            match switch.run_on_host(&body).await {
                Ok(text) => {
                    println!("{text}");
                    Ok(())
                }
                Err(vault_doorbell::RunError::Partial { reason, text }) => {
                    println!("{text}");
                    Err(reason.into())
                }
                Err(vault_doorbell::RunError::Rejected(reason))
                | Err(vault_doorbell::RunError::Failed(reason)) => Err(reason.into()),
                Err(vault_doorbell::RunError::Timeout) => Err("timeout".into()),
            }
        }
        Cmd::DoorbellWait {
            bot,
            id,
            connect,
            timeout_secs,
        } => {
            let s = zenoh::open(net::client_config(&connect)?).await?;
            let doc = vault_doorbell::wait_callback(
                &s,
                &bot,
                &id,
                Duration::from_secs(timeout_secs.max(1)),
            )
            .await
            .map_err(|e| {
                let msg = e.to_string();
                if msg.starts_with("no callback for ") {
                    format!(
                        "{msg}: none arrived on vault/callback/{bot} while waiting. Callbacks are \
                         not stored, so one published before this command subscribed (for example a \
                         fast rejection) is missed; send the request with `doorbell-put --wait` to \
                         subscribe before it is put"
                    )
                    .into()
                } else {
                    e
                }
            })?;
            s.close().await?;
            println!("{}", serde_json::to_string_pretty(&doc)?);
            Ok(())
        }
    }
}

fn short(s: &str) -> &str {
    &s[..12.min(s.len())]
}

/// `2026-11-19T20:59:41Z v5 nitro5 nitro5/external (external-edit) 2861 B sha 8f4343466 prev 1a2b..`
/// `towerx  online   since 23:52:12Z (1h 3m)  agent vault-events 0.1.0+abc1234`
fn peer_lines(peers: &[presence::Peer], now: u64) -> Vec<String> {
    if peers.is_empty() {
        return vec!["(no devices seen)".to_string()];
    }
    let w = peers.iter().map(|p| p.device.len()).max().unwrap_or(0);
    let mut v: Vec<&presence::Peer> = peers.iter().collect();
    v.sort_by(|a, b| b.online.cmp(&a.online).then(a.device.cmp(&b.device)));
    v.into_iter()
        .map(|p| {
            let (state, at) = if p.online {
                ("online ", format!("since {}", fmt_utc(p.since_ms)))
            } else {
                ("offline", format!("last seen {}", fmt_utc(p.last_seen_ms)))
            };
            let ago = if p.online {
                now.saturating_sub(p.since_ms)
            } else {
                now.saturating_sub(p.last_seen_ms)
            };
            let build = p
                .info
                .as_ref()
                .map(|i| format!("{} {}", i.role, i.build))
                .unwrap_or_else(|| "build unknown".to_string());
            format!(
                "{:w$}  {state}  {at} ({} ago)  {build}",
                p.device,
                fmt_dur(ago)
            )
        })
        .collect()
}

fn fmt_utc(ms: u64) -> String {
    let secs = (ms / 1000) as i64;
    let (days, rem) = (secs.div_euclid(86_400), secs.rem_euclid(86_400));
    // Civil date from days since 1970-01-01 (Howard Hinnant's algorithm).
    let z = days + 719_468;
    let era = z.div_euclid(146_097);
    let doe = z - era * 146_097;
    let yoe = (doe - doe / 1460 + doe / 36_524 - doe / 146_096) / 365;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let d = doy - (153 * mp + 2) / 5 + 1;
    let m = if mp < 10 { mp + 3 } else { mp - 9 };
    let y = yoe + era * 400 + i64::from(m <= 2);
    format!(
        "{y:04}-{m:02}-{d:02} {:02}:{:02}:{:02}Z",
        rem / 3600,
        rem % 3600 / 60,
        rem % 60
    )
}

fn fmt_dur(ms: u64) -> String {
    let s = ms / 1000;
    match s {
        0..=59 => format!("{s}s"),
        60..=3599 => format!("{}m{:02}s", s / 60, s % 60),
        _ => format!("{}h{:02}m", s / 3600, s % 3600 / 60),
    }
}

fn who_ack_lines(r: &vault_events::history::HistoryReply) -> Vec<String> {
    let Some(cur) = r.entries.first() else {
        return Vec::new();
    };
    if cur.deleted {
        return vec!["current version is a delete; no content confirmations".to_string()];
    }
    if r.acks.is_empty() {
        return vec![format!(
            "confirmed by 0 device(s) (current sha {}): none yet",
            short(&cur.sha256)
        )];
    }
    let mut lines = vec![format!(
        "confirmed by {} device(s) (current sha {}):",
        r.acks.len(),
        short(&cur.sha256)
    )];
    for a in &r.acks {
        lines.push(format!(
            "  {}  {} in {}",
            a.device,
            a.status.as_str(),
            ack::fmt_secs(a.duration_ms)
        ));
    }
    lines
}

fn who_line(e: &vault_events::history::HistoryEntry) -> String {
    let when = vault_rclone::sync::format_utc(e.stored_ms / 1000);
    let what = if e.deleted {
        "deleted".to_string()
    } else {
        format!("{} B sha {}", e.size, short(&e.sha256))
    };
    let mut line = format!(
        "{when} v{} from {} by {} ({}) {what}",
        e.version,
        e.origin,
        e.writer.as_deref().unwrap_or("-"),
        e.cause.as_deref().unwrap_or("-"),
    );
    match &e.prev_sha256 {
        Some(p) => line.push_str(&format!(" based-on {}", short(p))),
        None => line.push_str(" based-on -"),
    }
    match &e.replaced_sha256 {
        Some(r) if r.is_empty() => line.push_str(" replaced tombstone"),
        Some(r) => line.push_str(&format!(" replaced {}", short(r))),
        None => line.push_str(" new-to-hub"),
    }
    if let Some(c) = &e.conflict {
        line.push_str(&format!(
            " | conflict copy of {}: kept {} B {} ({}), saved {} B {} ({}){}",
            c.of,
            c.winner_size,
            short(&c.winner_sha256),
            c.winner_origin,
            c.loser_size,
            short(&c.loser_sha256),
            c.loser_origin,
            if c.kept_smaller() {
                " WARN kept smaller side"
            } else {
                ""
            }
        ));
    }
    line
}
