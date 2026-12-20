mod embed;
mod graph;
mod status;
mod sync;
mod watch;

use std::collections::HashMap;
use std::io::{BufRead, BufReader, Write};
use std::os::unix::fs::MetadataExt;
use std::os::unix::fs::PermissionsExt;
use std::os::unix::net::{UnixListener, UnixStream};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, UNIX_EPOCH};

use clap::{Parser, Subcommand};

use vault_graph::VaultGraph;
use vault_rclone::reindex::ReindexReply;
use vault_rclone::SystemRunner;
use vault_search::{
    chunk_markdown, document_prefix, format_hits, indexable_bytes, indexable_path, query_prefix,
    require_index_outside_vault, roundtrip, roundtrip_with_timeout, Chunk, Hit, Index, IpcHit,
    IpcRequest, IpcResponse, IpcSyncStatus, IpcWatchStatus, Stamp, MAX_FILE_BYTES,
};

use crate::embed::HttpEmbedder;

/// <crate version>+<git short sha> of this build (build.rs).
pub const BUILD_VERSION: &str = concat!(env!("CARGO_PKG_VERSION"), "+", env!("VAULT_SEARCHD_GIT"));

/// Build string in the status reply: vault-searchd <BUILD_VERSION>.
pub fn build_string() -> String {
    format!("vault-searchd {BUILD_VERSION}")
}

#[derive(Parser)]
#[command(
    name = "vault-searchd",
    version = BUILD_VERSION,
    about = "Keep a vault embedding index warm"
)]
struct Cli {
    #[command(subcommand)]
    cmd: Cmd,
}

#[derive(Subcommand)]
enum Cmd {
    /// Watch the vault, embed changed notes, and serve the unix socket.
    Serve(ServeArgs),
    /// Ask a running daemon one question and print the hits.
    Query(QueryArgs),
    /// Ask a running daemon for an incremental reindex (changed mtimes only)
    /// and wait for it to finish.
    Reindex(ReindexArgs),
    /// Print a running daemon's index, embedder, and sync health.
    Status(StatusArgs),
    /// Print the ontology schema card from a running daemon.
    SchemaCard(SchemaCardArgs),
}

#[derive(clap::Args)]
struct ServeArgs {
    /// Obsidian vault root. Read-only.
    #[arg(long)]
    vault: PathBuf,
    /// sqlite file. Must not live inside the vault.
    #[arg(long)]
    index: PathBuf,
    #[arg(long, default_value = "http://127.0.0.1:8081/v1/embeddings")]
    embed_url: String,
    /// Stored width. 768 on this PC. VaultHome on the phone stays at 256 in its own file.
    #[arg(long, default_value_t = 768)]
    dim: usize,
    /// Defaults to $XDG_RUNTIME_DIR/vault-search.sock, else /tmp/vault-search-$UID.sock.
    #[arg(long)]
    socket: Option<PathBuf>,
    /// Run the guarded vault-rclone bisync every N seconds, then an
    /// incremental reindex. 0 (default) leaves sync to someone else.
    #[arg(long, default_value_t = 0, value_name = "SECS")]
    sync_interval: u64,
    /// Force sync off even if --sync-interval is set.
    #[arg(long)]
    no_sync: bool,
    /// vault-rclone config.env to read instead of ~/.config/vault-sync/config.env
    /// and ~/.config/vault-rclone/config.env. Environment still wins.
    /// VAULT_LOCAL is always replaced by --vault.
    #[arg(long, value_name = "FILE")]
    sync_config: Option<PathBuf>,
    /// Do not watch the vault for changes; rely on the 60s rescan only.
    #[arg(long)]
    no_watch: bool,
    /// Coalesce vault change events for this long before reindexing.
    #[arg(long, default_value_t = 500, value_name = "MS")]
    watch_debounce_ms: u64,
    /// Do not keep the in-memory SPARQL graph (notes and `.ttl`).
    #[arg(long)]
    no_graph: bool,
    /// After each graph pass, embed unmapped tag names and store the top
    /// class matches in the suggestion graph. Off unless set: it shares the
    /// embedder with note chunking.
    #[arg(long)]
    graph_suggest: bool,
}

#[derive(clap::Args)]
struct StatusArgs {
    #[arg(long)]
    socket: Option<PathBuf>,
    /// Print the raw JSON reply instead of the human summary.
    #[arg(long)]
    json: bool,
}

#[derive(clap::Args)]
struct QueryArgs {
    query: String,
    #[arg(long)]
    k: Option<u32>,
    #[arg(long)]
    socket: Option<PathBuf>,
}

#[derive(clap::Args)]
struct ReindexArgs {
    #[arg(long)]
    socket: Option<PathBuf>,
    /// How long to wait for the daemon to finish embedding.
    #[arg(long, default_value_t = 1800)]
    timeout_secs: u64,
}

#[derive(clap::Args)]
struct SchemaCardArgs {
    /// Keep only these classes (plus their parents). Repeatable or comma-separated.
    #[arg(long = "class", value_delimiter = ',')]
    classes: Vec<String>,
    /// Keep classes mentioning this keyword (plus their parents).
    #[arg(long)]
    filter: Option<String>,
    #[arg(long)]
    socket: Option<PathBuf>,
    /// Print the raw JSON reply instead of the card text.
    #[arg(long)]
    json: bool,
}

fn schema_card_client(args: SchemaCardArgs) -> Result<(), String> {
    let socket = args.socket.unwrap_or_else(default_socket);
    let response = roundtrip(
        &socket,
        &IpcRequest::SchemaCard {
            classes: args.classes,
            filter: args.filter,
        },
    )?;
    if !response.ok {
        return Err(response
            .error
            .unwrap_or_else(|| "schema_card failed".into()));
    }
    if args.json {
        println!(
            "{}",
            serde_json::to_string_pretty(&response).map_err(|e| e.to_string())?
        );
    } else {
        print!("{}", response.schema_card.unwrap_or_default());
    }
    Ok(())
}

fn main() {
    let cli = Cli::parse();
    let result = match cli.cmd {
        Cmd::Serve(args) => serve(args),
        Cmd::Query(args) => query(args),
        Cmd::Reindex(args) => reindex_client(args),
        Cmd::Status(args) => status_client(args),
        Cmd::SchemaCard(args) => schema_card_client(args),
    };
    if let Err(err) = result {
        eprintln!("vault-searchd: {err}");
        std::process::exit(1);
    }
}

fn query(args: QueryArgs) -> Result<(), String> {
    let socket = args.socket.unwrap_or_else(default_socket);
    let response = roundtrip(
        &socket,
        &IpcRequest::Search {
            query: args.query,
            k: args.k,
        },
    )?;
    if !response.ok {
        return Err(response.error.unwrap_or_else(|| "search failed".into()));
    }
    println!("{}", response.text.unwrap_or_default());
    Ok(())
}

fn reindex_client(args: ReindexArgs) -> Result<(), String> {
    let socket = args.socket.unwrap_or_else(default_socket);
    let response = roundtrip_with_timeout(
        &socket,
        &IpcRequest::Reindex,
        Duration::from_secs(args.timeout_secs),
    )?;
    if !response.ok {
        return Err(response.error.unwrap_or_else(|| "reindex failed".into()));
    }
    let n = |v: Option<u64>| v.map_or("?".to_string(), |v| v.to_string());
    println!(
        "reindex: ok (notes={} chunks={})",
        n(response.notes),
        n(response.chunks)
    );
    Ok(())
}

fn status_client(args: StatusArgs) -> Result<(), String> {
    let socket = args.socket.unwrap_or_else(default_socket);
    let response = roundtrip(&socket, &IpcRequest::Status)?;
    if args.json {
        println!(
            "{}",
            serde_json::to_string_pretty(&response).map_err(|e| e.to_string())?
        );
    } else {
        print!("{}", status::render(&socket, &response));
    }
    Ok(())
}

struct App {
    vault: PathBuf,
    dim: usize,
    index: Index,
    embedder: HttpEmbedder,
    indexing: AtomicBool,
    last_error: Mutex<Option<String>>,
    sync: Arc<Mutex<IpcSyncStatus>>,
    watch: Arc<Mutex<IpcWatchStatus>>,
    graph: Arc<VaultGraph>,
    graph_on: bool,
    graph_path: PathBuf,
    graph_suggest: bool,
}

fn serve(args: ServeArgs) -> Result<(), String> {
    let vault = std::path::absolute(&args.vault).map_err(|e| e.to_string())?;
    if !vault.is_dir() {
        return Err(format!("vault is not a directory: {}", vault.display()));
    }
    require_index_outside_vault(&vault, &args.index).map_err(|e| e.to_string())?;
    let index = Index::open(&args.index, args.dim).map_err(|e| e.to_string())?;
    let embedder = HttpEmbedder::new(&args.embed_url)?;
    let graph = VaultGraph::new_in_memory().map_err(|e| e.to_string())?;
    let graph_path = graph::snapshot_path(&args.index);
    if !args.no_graph {
        match graph::load_snapshot(&graph_path, &graph) {
            Ok(true) => eprintln!(
                "vault-searchd: restored graph snapshot {}",
                graph_path.display()
            ),
            Ok(false) => {}
            Err(err) => {
                let bak = PathBuf::from(format!("{}.bak", graph_path.display()));
                if graph_path.is_file() {
                    if let Err(copy_err) = std::fs::copy(&graph_path, &bak) {
                        eprintln!("vault-searchd: graph snapshot backup failed: {copy_err}");
                    } else {
                        eprintln!(
                            "vault-searchd: graph snapshot unreadable ({err}); copied to {}",
                            bak.display()
                        );
                    }
                } else {
                    eprintln!("vault-searchd: graph snapshot: {err}");
                }
            }
        }
    }
    let sync_job = sync::job_from_flags(
        args.sync_interval,
        args.no_sync,
        args.sync_config.as_deref(),
        &vault,
    )?;
    let socket = args.socket.unwrap_or_else(default_socket);
    if let Some(parent) = socket.parent() {
        if !parent.as_os_str().is_empty() {
            std::fs::create_dir_all(parent).map_err(|e| e.to_string())?;
        }
    }
    prepare_socket(&socket)?;
    let listener =
        UnixListener::bind(&socket).map_err(|e| format!("bind {}: {e}", socket.display()))?;
    std::fs::set_permissions(&socket, std::fs::Permissions::from_mode(0o600))
        .map_err(|e| e.to_string())?;
    let app = Arc::new(App {
        vault,
        dim: args.dim,
        index,
        embedder,
        indexing: AtomicBool::new(false),
        last_error: Mutex::new(None),
        sync: Arc::new(Mutex::new(sync::initial_status(sync_job.as_ref()))),
        watch: Arc::new(Mutex::new(watch::off_status(None))),
        graph,
        graph_on: !args.no_graph,
        graph_path,
        graph_suggest: args.graph_suggest && !args.no_graph,
    });
    // Reconcile offline removals/narrowing before serving any request (no embedder needed).
    reconcile_on_startup(&app);
    let scanner = Arc::clone(&app);
    std::thread::spawn(move || loop {
        if let Err(err) = reindex(&scanner) {
            eprintln!("vault-searchd: reindex: {err}");
            *scanner.last_error.lock().expect("error lock") = Some(err);
        }
        std::thread::sleep(Duration::from_secs(60));
    });
    // Keep the watcher alive for as long as serve runs.
    let _watch = start_watch(&app, args.no_watch, args.watch_debounce_ms);
    match sync_job {
        None => eprintln!("vault-searchd: sync off (--sync-interval 0)"),
        Some(job) => {
            eprintln!("vault-searchd: {}", sync::describe(&job));
            let reindexer = Arc::clone(&app);
            let reindex: Arc<sync::ReindexFn> = Arc::new(move || sync_reindex(&reindexer));
            sync::spawn_loop(
                job,
                SystemRunner,
                reindex,
                Arc::clone(&app.sync),
                Arc::new(AtomicBool::new(false)),
            );
        }
    }
    eprintln!(
        "vault-searchd listening on {} (dim {})",
        socket.display(),
        args.dim
    );
    for conn in listener.incoming() {
        let stream = match conn {
            Ok(stream) => stream,
            Err(err) => {
                eprintln!("vault-searchd: accept: {err}");
                continue;
            }
        };
        let app = Arc::clone(&app);
        std::thread::spawn(move || {
            if let Err(err) = handle_conn(&app, stream) {
                eprintln!("vault-searchd: {err}");
            }
        });
    }
    Ok(())
}

/// Watch the vault and reindex shortly after local writes. Never fatal: on
/// failure serve keeps the 60s rescan and says so in the log and `status`.
fn start_watch(app: &Arc<App>, off: bool, debounce_ms: u64) -> Option<watch::Watch> {
    if off {
        eprintln!("vault-searchd: watch off (--no-watch); 60s rescan only");
        return None;
    }
    let cfg = watch::Debounce::from_millis(debounce_ms);
    let reindexer = Arc::clone(app);
    let fire = move || {
        reindex(&reindexer).inspect_err(|err| {
            eprintln!("vault-searchd: reindex (watch): {err}");
            if let Ok(mut last) = reindexer.last_error.lock() {
                *last = Some(err.clone());
            }
        })
    };
    match watch::spawn(&app.vault, cfg, fire, Arc::clone(&app.watch)) {
        Ok(w) => {
            eprintln!(
                "vault-searchd: watching {} (debounce {}ms, 60s rescan fallback)",
                app.vault.display(),
                cfg.quiet.as_millis()
            );
            Some(w)
        }
        Err(err) => {
            eprintln!("vault-searchd: watch unavailable, 60s rescan only: {err}");
            if let Ok(mut h) = app.watch.lock() {
                *h = watch::off_status(Some(err));
            }
            None
        }
    }
}

fn handle_conn(app: &App, stream: UnixStream) -> Result<(), String> {
    let mut reader = BufReader::new(&stream);
    let mut line = String::new();
    reader.read_line(&mut line).map_err(|e| e.to_string())?;
    drop(reader);
    let request: IpcRequest = serde_json::from_str(&line).map_err(|e| e.to_string())?;
    let response = match request {
        IpcRequest::Search { query, k } => search(app, &query, k),
        IpcRequest::Status => Ok(status(app)),
        IpcRequest::Reindex => reindex(app).map(|_| status(app)),
        IpcRequest::Sparql { query } => sparql(app, &query),
        IpcRequest::SchemaCard { classes, filter } => schema_card(app, &classes, filter.as_deref()),
    };
    let response = match response {
        Ok(response) => response,
        Err(err) => IpcResponse {
            ok: false,
            error: Some(err),
            indexing: Some(app.indexing.load(Ordering::Relaxed)),
            dim: Some(app.dim as u32),
            ..Default::default()
        },
    };
    let mut line = serde_json::to_string(&response).map_err(|e| e.to_string())?;
    line.push('\n');
    (&stream)
        .write_all(line.as_bytes())
        .map_err(|e| e.to_string())?;
    Ok(())
}

fn search(app: &App, query: &str, k: Option<u32>) -> Result<IpcResponse, String> {
    let query = query.trim();
    if query.is_empty() {
        return Err("query is empty".into());
    }
    let k = vault_search::clamp_k(k);
    let vectors = app.embedder.embed(&[query_prefix(query)], app.dim)?;
    let hits = app
        .index
        .search(&vectors[0], k)
        .map_err(|e| e.to_string())?;
    Ok(hits_response(app, hits))
}

fn hits_response(app: &App, hits: Vec<Hit>) -> IpcResponse {
    let ipc: Vec<IpcHit> = hits.iter().map(IpcHit::from).collect();
    let text = format_hits(&hits);
    IpcResponse {
        ok: true,
        error: None,
        text: Some(text),
        hits: Some(ipc),
        notes: app.index.note_count().ok(),
        chunks: app.index.chunk_count().ok(),
        indexing: Some(app.indexing.load(Ordering::Relaxed)),
        dim: Some(app.dim as u32),
        ..Default::default()
    }
}

/// Index counts plus (status only) vault, embedder reachability, and sync
/// health. `ok` reflects the index only; sync failures live in `sync`.
fn status(app: &App) -> IpcResponse {
    let err = app.last_error.lock().ok().and_then(|e| e.clone());
    IpcResponse {
        ok: err.is_none(),
        error: err,
        notes: app.index.note_count().ok(),
        chunks: app.index.chunk_count().ok(),
        indexing: Some(app.indexing.load(Ordering::Relaxed)),
        dim: Some(app.dim as u32),
        vault: Some(app.vault.display().to_string()),
        embed_ok: Some(app.embedder.reachable(Duration::from_millis(500))),
        embed_url: Some(app.embedder.url().to_string()),
        sync: app.sync.lock().ok().map(|s| s.clone()),
        watch: app.watch.lock().ok().map(|w| w.clone()),
        graph_triples: app.graph_on.then(|| app.graph.triple_count().unwrap_or(0)),
        build: Some(build_string()),
        graph_files: app.graph_on.then(|| {
            app.graph
                .loaded_files()
                .map(|f| f.len() as u64)
                .unwrap_or(0)
        }),
        ..Default::default()
    }
}

fn sparql(app: &App, query: &str) -> Result<IpcResponse, String> {
    let query = query.trim();
    if query.is_empty() {
        return Err("query is empty".into());
    }
    if query.len() > 16_000 {
        return Err("query is too long".into());
    }
    if !app.graph_on {
        return Err("graph is off (--no-graph)".into());
    }
    if sparql_update(query) {
        return Err("SPARQL updates are not allowed".into());
    }
    let rows = app
        .graph
        .query_limited(query.to_string(), 200)
        .map_err(|e| e.to_string())?;
    Ok(IpcResponse {
        ok: true,
        vars: Some(rows.vars),
        rows: Some(rows.rows),
        elapsed_ms: Some(rows.elapsed_ms),
        graph_triples: app.graph.triple_count().ok(),
        graph_files: app
            .graph
            .loaded_files()
            .ok()
            .map(|files| files.len() as u64),
        ..Default::default()
    })
}

/// Compact schema card generated from the ontology Turtle in the graph
/// (cached in vault-graph until a .ttl file changes). Falls back to the fixed
/// note card when no ontology class is loaded.
fn schema_card(app: &App, classes: &[String], filter: Option<&str>) -> Result<IpcResponse, String> {
    if !app.graph_on {
        return Err("graph is off (--no-graph)".into());
    }
    if classes.len() > 200 || classes.iter().any(|c| c.len() > 200) {
        return Err("too many or too long class names".into());
    }
    if filter.is_some_and(|f| f.len() > 200) {
        return Err("filter is too long".into());
    }
    let card = app
        .graph
        .schema_card_filtered(classes.to_vec(), filter.map(str::to_string))
        .map_err(|e| e.to_string())?;
    let text = card.text();
    Ok(IpcResponse {
        ok: true,
        schema_card: Some(text),
        class_count: Some(card.classes.len() as u64),
        property_count: Some(card.property_count as u64),
        source: Some(card.source.to_string()),
        graph_triples: app.graph.triple_count().ok(),
        graph_files: app
            .graph
            .loaded_files()
            .ok()
            .map(|files| files.len() as u64),
        ..Default::default()
    })
}

/// True when the first SPARQL keyword, ignoring prefixes and comments, is an update.
fn sparql_update(query: &str) -> bool {
    for line in query.lines() {
        let line = line.trim();
        if line.is_empty() || line.starts_with('#') {
            continue;
        }
        let lower = line.to_ascii_lowercase();
        if lower.starts_with("prefix ") || lower.starts_with("base ") {
            continue;
        }
        let word = lower.split_whitespace().next().unwrap_or("");
        return matches!(
            word,
            "insert"
                | "delete"
                | "load"
                | "clear"
                | "drop"
                | "create"
                | "move"
                | "copy"
                | "add"
                | "with"
        );
    }
    false
}

/// In-process reindex for the sync loop, shaped like the socket reply
/// vault-rclone expects. `indexing: true` = another reindex was running.
fn sync_reindex(app: &App) -> Result<ReindexReply, String> {
    let ran = reindex(app).inspect_err(|err| {
        if let Ok(mut last) = app.last_error.lock() {
            *last = Some(err.clone());
        }
    })?;
    Ok(ReindexReply {
        ok: true,
        error: None,
        notes: app.index.note_count().ok(),
        chunks: app.index.chunk_count().ok(),
        indexing: Some(!ran),
    })
}

/// Incremental reindex. `Ok(false)` when another one was already running.
fn reindex(app: &App) -> Result<bool, String> {
    if app
        .indexing
        .compare_exchange(false, true, Ordering::AcqRel, Ordering::Acquire)
        .is_err()
    {
        return Ok(false);
    }
    let result = reindex_inner(app);
    app.indexing.store(false, Ordering::Release);
    if result.is_ok() {
        *app.last_error.lock().map_err(|e| e.to_string())? = None;
    }
    result.map(|()| true)
}

/// Fast, embedder-free startup reconciliation: prunes any notes or Turtle files
/// that disappeared while `vault-searchd` was stopped (for example after
/// `vault-events` narrowed a note's audience locally) from both the graph
/// (plus its persisted N-Quads snapshot) and the SQLite search index before
/// accepting client connections.
fn reconcile_on_startup(app: &App) {
    if app.graph_on {
        match graph::sync_graph(&app.vault, &app.graph) {
            Ok(stats) => {
                if stats.loaded > 0 || stats.removed > 0 || !app.graph_path.is_file() {
                    if let Err(err) = graph::save_snapshot(&app.graph_path, &app.graph) {
                        eprintln!("vault-searchd: startup graph snapshot: {err}");
                    }
                }
                if stats.removed > 0 {
                    eprintln!(
                        "vault-searchd: startup graph reconcile pruned {} removed file(s)",
                        stats.removed
                    );
                }
            }
            Err(err) => eprintln!("vault-searchd: startup graph reconcile: {err}"),
        }
    }
    match collect_notes(&app.vault) {
        Ok(notes) => {
            let stamps = notes
                .iter()
                .map(|(path, mtime, _)| Stamp {
                    path: path.clone(),
                    mtime_ns: *mtime,
                })
                .collect::<Vec<_>>();
            match app.index.plan(&stamps) {
                Ok(plan) if !plan.delete.is_empty() => {
                    if let Err(err) = app.index.delete(&plan.delete) {
                        eprintln!("vault-searchd: startup index prune: {err}");
                    } else {
                        eprintln!(
                            "vault-searchd: startup index reconcile pruned {} removed note(s)",
                            plan.delete.len()
                        );
                    }
                }
                Ok(_) => {}
                Err(err) => eprintln!("vault-searchd: startup index plan: {err}"),
            }
        }
        Err(err) => eprintln!("vault-searchd: startup collect_notes: {err}"),
    }
}

fn reindex_inner(app: &App) -> Result<(), String> {
    if app.graph_on {
        // Graph first: it is milliseconds, embedding is seconds.
        match graph::sync_graph(&app.vault, &app.graph) {
            Ok(stats) => {
                let mut snapshot_dirty =
                    stats.loaded > 0 || stats.removed > 0 || !app.graph_path.is_file();
                if snapshot_dirty {
                    if let Err(err) = graph::save_snapshot(&app.graph_path, &app.graph) {
                        eprintln!("vault-searchd: graph snapshot: {err}");
                    } else {
                        snapshot_dirty = false;
                    }
                }
                if stats.loaded > 0 || stats.removed > 0 || !stats.errors.is_empty() {
                    eprintln!(
                        "vault-searchd: graph: loaded={} unchanged={} removed={} resolved={}",
                        stats.loaded, stats.unchanged, stats.removed, stats.resolved_triples
                    );
                }
                if !stats.errors.is_empty() {
                    eprintln!("vault-searchd: graph: {}", stats.errors.join("; "));
                }
                if !stats.link_mismatches.is_empty() {
                    eprintln!(
                        "vault-searchd: graph: {} link/id mismatch(es): {}",
                        stats.link_mismatches.len(),
                        stats.link_mismatches.join("; ")
                    );
                }
                if app.graph_suggest {
                    match graph::suggest_tags(&app.graph, &app.embedder, app.dim) {
                        Ok(_) => {
                            if let Err(err) = graph::save_snapshot(&app.graph_path, &app.graph) {
                                eprintln!("vault-searchd: graph snapshot (suggest): {err}");
                            }
                        }
                        Err(err) => eprintln!("vault-searchd: graph suggest: {err}"),
                    }
                }
                let _ = snapshot_dirty;
            }
            Err(err) => eprintln!("vault-searchd: graph: {err}"),
        }
    }
    let notes = collect_notes(&app.vault)?;
    let stamps = notes
        .iter()
        .map(|(path, mtime, _)| Stamp {
            path: path.clone(),
            mtime_ns: *mtime,
        })
        .collect::<Vec<_>>();
    let plan = app.index.plan(&stamps).map_err(|e| e.to_string())?;
    // Prune removed/narrowed notes BEFORE embedding so stale snippets never linger
    // even when the embedder is unreachable or fails on another note.
    if !plan.delete.is_empty() {
        app.index.delete(&plan.delete).map_err(|e| e.to_string())?;
    }
    let by_path: HashMap<_, _> = notes
        .into_iter()
        .map(|(path, mtime, full)| (path, (mtime, full)))
        .collect();
    for path in &plan.embed {
        let (mtime, full) = &by_path[path];
        match load_note(path, full)? {
            None => app
                .index
                .delete(std::slice::from_ref(path))
                .map_err(|e| e.to_string())?,
            Some(chunks) => {
                let inputs = chunks
                    .iter()
                    .map(|chunk| document_prefix(&chunk.title, &chunk.text))
                    .collect::<Vec<_>>();
                let vectors = embed_batched(&app.embedder, &inputs, app.dim)?;
                app.index
                    .upsert(path, *mtime, &chunks, &vectors)
                    .map_err(|e| e.to_string())?;
            }
        }
    }
    Ok(())
}

fn embed_batched(
    embedder: &crate::embed::HttpEmbedder,
    inputs: &[String],
    dim: usize,
) -> Result<Vec<Vec<f32>>, String> {
    let mut vectors = Vec::with_capacity(inputs.len());
    for batch in inputs.chunks(2) {
        vectors.extend(embedder.embed(batch, dim)?);
    }
    Ok(vectors)
}

fn load_note(rel: &str, full: &Path) -> Result<Option<Vec<Chunk>>, String> {
    let bytes = std::fs::read(full).map_err(|e| format!("read {}: {e}", full.display()))?;
    if !indexable_bytes(&bytes) {
        return Ok(None);
    }
    let Some(text) = std::str::from_utf8(&bytes).ok() else {
        return Ok(None);
    };
    Ok(Some(chunk_markdown(rel, text)))
}

fn collect_notes(vault: &Path) -> Result<Vec<(String, i64, PathBuf)>, String> {
    let mut out = Vec::new();
    walk(vault, vault, &mut out).map_err(|e| e.to_string())?;
    out.sort_by(|a, b| a.0.cmp(&b.0));
    Ok(out)
}

fn walk(vault: &Path, dir: &Path, out: &mut Vec<(String, i64, PathBuf)>) -> std::io::Result<()> {
    for entry in std::fs::read_dir(dir)? {
        let entry = entry?;
        let name = entry.file_name();
        let name = name.to_string_lossy();
        if name.starts_with('.') {
            continue;
        }
        let file_type = entry.file_type()?;
        if file_type.is_symlink() {
            continue;
        }
        let path = entry.path();
        if file_type.is_dir() {
            walk(vault, &path, out)?;
            continue;
        }
        if !file_type.is_file() {
            continue;
        }
        let Ok(rel) = path.strip_prefix(vault) else {
            continue;
        };
        let rel = rel.to_string_lossy().replace('\\', "/");
        if !indexable_path(&rel) {
            continue;
        }
        let meta = entry.metadata()?;
        if meta.len() > MAX_FILE_BYTES as u64 {
            continue;
        }
        let mtime = meta
            .modified()
            .ok()
            .and_then(|t| t.duration_since(UNIX_EPOCH).ok())
            .map(|d| i64::try_from(d.as_nanos()).unwrap_or(i64::MAX))
            .unwrap_or(0);
        out.push((rel, mtime, path));
    }
    Ok(())
}

fn prepare_socket(socket: &Path) -> Result<(), String> {
    if !socket.exists() {
        return Ok(());
    }
    match UnixStream::connect(socket) {
        Ok(_) => Err(format!(
            "already listening on {}. Stop that vault-searchd first.",
            socket.display()
        )),
        Err(_) => {
            std::fs::remove_file(socket).map_err(|e| e.to_string())?;
            Ok(())
        }
    }
}

fn default_socket() -> PathBuf {
    if let Some(dir) = std::env::var_os("XDG_RUNTIME_DIR") {
        return PathBuf::from(dir).join("vault-search.sock");
    }
    let uid = std::fs::metadata("/proc/self")
        .map(|meta| meta.uid())
        .unwrap_or(0);
    PathBuf::from(format!("/tmp/vault-search-{uid}.sock"))
}
