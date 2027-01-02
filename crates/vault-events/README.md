# vault-events (stage 1)

Event-based vault sync over [Zenoh](https://zenoh.io), following the vault
note *Vault Event Sync Plan*. Stage 1 runs on the Grok Bot box only: one hub
and one agent for the box vault. Drive becomes a one-way backup; the existing
`vault-rclone` bisync stays installed as the fallback.

Dependency: `zenoh` **1.10.2** (crates.io, released 2026-10-28, MSRV 1.75),
licence **EPL-2.0 OR Apache-2.0**. Built with `default-features = false,
features = ["transport_tcp"]` (no QUIC/TLS/WS/shared memory). `notify` 8
(CC0-1.0), `sha2`/`base64`/`serde` (MIT OR Apache-2.0). This crate:
Apache-2.0 like the rest of the workspace.

## Topology

```text
 S24 VaultHome (M4)   Grok Build hosts (M2)        Grok Bot box
 zenoh-kotlin client  vault-events agent            +-------------------------------+
        \                   |                       | vault-events hub              |
         \--- tcp/7447 over the tailnet ----------> |  zenoh router (tcp/0.0.0.0:7447)
                                                    |  storage ~/.local/share/       |
                                                    |    vault-events/hub/store/     |
                                                    |  queryables: vault/notes/**,   |
                                                    |              vault/hub/index   |
                                                    |  (opt) vault-rclone backup ->  |
                                                    |        gdrive:Vault (copy)     |
                                                    | vault-events agent --vault ... |
                                                    |  notify watch <-> ~/Obsidian/  |
                                                    |  Vault  <- vault-searchd watch |
                                                    +-------------------------------+
```

## Event schema (format 1)

Key: `vault/notes/<path>`, `<path>` vault-relative with `/`. The bytes `%`,
`#`, `?`, `*`, `$` are percent-encoded (`%23` ...) because Zenoh forbids or
reserves them; only that canonical encoding is accepted, so one path has one
key. `..`, `.`, empty components, absolute paths and backslashes are rejected
on both encode and decode, so a remote event cannot escape the vault root.

Payload: JSON.

| Field | Meaning |
|---|---|
| `format` | `1`. Readers reject `0` and anything newer than they know. |
| `path` | Vault-relative path; must match the key. |
| `version` | Per-note Lamport counter. A device that last saw `n` publishes `n + 1`. |
| `ts_ms` | Producer clock (Unix ms); file mtime for edits. Tie-break only. |
| `origin` | Device id (`box`, `latitude`, `s24`, ...). |
| `deleted` | Tombstone. No `content`, empty `sha256`. |
| `sha256` | Hex SHA-256 of the content; verified on decode. |
| `prev_sha256` | SHA-256 the edit was based on (absent for a note the device had never seen). Distinguishes a fast-forward from a concurrent edit. |
| `writer` | Optional. Who wrote this state, `<device>/<program>`: `box/agent` (the agent's own conflict copies), `box/bisync` (rclone bisync pulled it from Drive), `box/galanonim` (a bot via `vault-events write --as`), `s24/vaulthome`, `<device>/external` (an editor or tool the agent does not know). Debug only, never part of the ordering. |
| `cause` | Optional. `local-edit`, `external-edit`, `bisync-pull`, `event-apply-republish`, `conflict-copy`, `delete`, `catchup-republish`, `seed`. |
| `content` | File bytes, base64. |
| `conflict` | Optional, conflict copies only: `{of, winner_sha256, winner_size, winner_origin, loser_sha256, loser_size, loser_origin}`. |
| `blob` | Optional, instead of `content` for files above the inline limit: `{size, chunk_size, chunks}`. See "Large files". |

`writer`, `cause` and `conflict` are new optional fields in format 1: older
builds ignore them and events without them still decode (`-` in logs).

### Large files (blob references + chunks)

One Zenoh message per file broke on photos: a 4.9 MB or 7 MB event filled
the session's non-droppable queue and dropped the link (`Unable to push non
droppable network message`). Files above `--inline-max`
(`VAULT_EVENTS_INLINE_MAX`, default 1 MiB) now travel in two parts:

1. The event on `vault/notes/<path>` carries the stamp (with the whole
   file's `sha256`) and `blob: {size, chunk_size, chunks}`, no `content`.
   It is a few hundred bytes.
2. The bytes are pulled with Zenoh queries on
   `vault/blob/<sha256>/<index>?cs=<chunk_size>;src=<who>` (`--chunk-size` /
   `VAULT_EVENTS_CHUNK_SIZE`, default 256 KiB), four chunks in flight
   (`VAULT_EVENTS_IN_FLIGHT`). Queries ask for `Priority::DataLow` and
   `CongestionControl::Block`, and replies inherit both: note events still go
   first, and a 256 KiB reply crossing a slow router (note4c) waits for room
   instead of being dropped fragment by fragment. The transfer is pull-driven,
   so at most four chunks per transfer are queued.

Who serves chunks: the hub, from `<data-dir>/blobs/<sha256>` (required), and
the sending agent, from an in-memory cache of what it published in the last
30 minutes (max 256 MiB). Each query names one server with `src`:

| Asker | Order |
|---|---|
| agent (live event or catch-up) | `src=hub`, then `src=<origin device>`, then `src=any` |
| hub pulling a new file | `src=<origin device>`, then `src=any` |

The hub answers `hub`/`any`, an agent answers its own device name/`any`, and
everyone answers a query without `src` (receivers before this change). The
receiver keeps the first server that answered for the rest of the file, takes
the first reply, and does not wait for the query's final message. So each
chunk crosses the network once. Both the hub and agents answer chunk queries
on their own task, so a long catch-up or fetch never delays a puller.
`vault-events blob get|serve|ping` time a transfer without touching a vault.

Hub ingest is pull-based: the hub gets the reference, pulls the chunks from
the sender's queryable, checks the SHA-256, and only then stores the entry
(and logs `pulled blob ... sha256 ok`, then `stored ... [blob N B, sha256
...]`). The sender never puts the whole file. If the pull fails (sender gone),
nothing is stored, so the hub index lacks the state and the sender republishes
it on its next catch-up. Inline large events from older agents are accepted
and moved into the blob store, and older hub stores are converted on start,
so catch-up replies are always small.

Receivers (agents, and the hub when pulling) assemble chunks in
`<state-dir>/partial/<sha256>.part` (+ `.have`, the finished chunk list),
outside the vault, so the watcher, Obsidian and rclone bisync never see a
partial file. A retry or a restart asks only for missing chunks. A SHA-256
mismatch discards the partial file and starts over. Only verified bytes reach
the normal apply path, which writes with a same-directory temp file + rename.
A reference whose bytes were not fetched is never applied and never becomes a
conflict copy. Catch-up uses the same path for big files.

Older builds (no `blob` field) see a live event without `content` and drop
it as `MissingContent` (`dropping bad event ... live event without content`
live, `bad catch-up reply ... ` + `hub listed <path> but returned nothing` on
catch-up): no file is written, nothing is deleted, and the file reaches
those devices only after they update (or via Drive). Their own large files
still go out inline (the old behaviour); new hubs and agents accept that.

### Who wrote it

- The agent labels a change it sees on disk. A claim left by
  `vault-events write --as <name> <path> < content` (or `--delete`) makes it
  `<device>/<name>`. While vault-rclone's bisync runs, and for 5 s after,
  it is `<device>/bisync` (`bisync-pull`). vault-rclone writes
  `~/.local/share/vault-rclone/sync.running` (`{pid, start_ms, run}`) for
  the length of each non-dry-run bisync and `sync.last` when it ends. A
  `sync.running` whose pid is dead is ignored. Anything else is
  `<device>/external`.
- Hub log: `stored <path> vN from <origin> by <writer> (<cause>)`. The agent
  logs `published ... by ...`, `applied ... from ... by ...` and every
  conflict with both sides' sizes and hashes. A conflict that keeps the
  smaller side at the live path logs a WARN on the agent and on the hub.
- `vault-events index` prints `path version origin writer cause sha256`.
- The hub appends every stored event to `<data-dir>/history.jsonl`, rotated
  to `history.jsonl.1` at 10 MiB, so about 20 MiB at most. Each line holds
  the time, path, version, origin, writer, cause, sha256, prev_sha256, the
  sha it replaced, the size, the delete flag and the conflict details.
  `vault-events who <path> [--limit N] [--connect ...]` prints them newest
  first (Zenoh query `vault/hub/history/<path>?limit=N`), then the devices
  that confirmed the current version. Provenance never goes into note content.

### Transfer acks

After a receiver writes a file (inline or blob) and verifies its SHA-256,
and after the origin publishes a live file it has on disk, it puts
`{status: ok|fail, reason?, path, bytes, duration_ms}` on
`vault/ack/<sha256>/<device>`. The hub subscribes to `vault/ack/**`, logs

    box received Notes/x.md (123) ok in 0.4s
    s24 received Notes/x.md (123) fail: sha256 mismatch

and keeps the receipts in `<data-dir>/acks.json`. `vault-events who <path>`
lists the devices that confirmed the current version (ok acks for its
sha256). Older hubs ignore the key; older agents simply do not publish.

### Who is asking, who is online

Every query carries `from=<device>` in its selector parameters next to
`src=`/`cs=` (`vault/blob/<sha>/<i>?cs=262144;src=hub;from=towerx`,
`vault/hub/index?from=s24`, ...). The CLI sends `--device` (default `cli`),
the hub's own pulls `from=hub`. Servers that predate it ignore the
parameter; queries without it are answered as before and logged as
`unknown`. Labels are `[A-Za-z0-9._-]{1,64}`, anything else is `unknown`.

The hub and agents log one line per (requester, blob) transfer instead of
one per chunk, when the last chunk went out or after 30 s without a
request:

    served blob e1936f74b612 (Notes/x.bin) to towerx: 10/10 chunks, 2621440 B in 3.1 s
    served blob e1936f74b612 (Notes/x.bin) to s24: partial 4/10 chunks, 1048576 B in 2.0 s, idle

Catch-up index queries log `catch-up from towerx: 1057 listed`; after each
pass the agent logs `catch-up: N listed, M fetched, K failed in Xs (...)`.
Note and history queries only at debug. An instant empty index reply is
logged as `(no route)` and retried on the short backoff.

Presence: the hub declares a liveliness token on `vault/hub/presence`
(same key as its presence queryable, so it does not collide with the box
agent's `vault/presence/box`). Each agent (and VaultHome) declares the
liveliness token
`vault/presence/<device>` and answers a queryable on the same key with
`{device, role, build, started_ms}` (`build` = `vault-events
<crate version>+<git short sha>` or `vaulthome <versionName>+<sha>`). The
hub subscribes to the tokens and logs `device online: towerx`, `device
<dev>: <role> <build>`, `device offline: towerx`, and every 10 minutes
`online: box, s24, towerx`. It answers `vault/hub/presence` with every
device it has seen (online, since, last seen, build):

    $ vault-events peers [--connect tcp/host:7447]
    hub box (vault-events 0.1.0+abc1234)
    box     online   since 2026-11-19 23:52:12Z (1h03m ago)  agent vault-events 0.1.0+abc1234
    towerx  offline  last seen 2026-11-19 22:10:00Z (2h45m ago)  agent vault-events 0.1.0+0fe5ac3

Without a hub reply (older hub) `peers` lists the live tokens directly.

### Winner and conflict copies

Total order, same on every device and on the hub (`Stamp::beats`):
higher `version`, then later `ts_ms`, then live over tombstone, then larger
`origin`, then larger `sha256`.

On an incoming event the agent compares it with the last stamp it accepted
for that path and with the bytes on disk (`conflict::decide`):

- disk already equals it -> record only; not newer -> ignore (stale / echo);
- disk has an unpublished local edit -> local candidate (`version + 1`,
  origin = this device) vs incoming; winner at the live path, loser saved;
- clean disk, `prev_sha256` matches -> fast-forward;
- clean disk, different base -> concurrent edit that lost the tie-break:
  current bytes saved, incoming applied.

Loser copy: `<name> (conflict <origin> <YYYY-MM-DD>).<ext>` next to the note,
named from the *losing* stamp (UTC date), so devices that resolve the same
conflict produce the same file; it then syncs as an ordinary new note. If the
name is taken by different bytes, ` 2`, ` 3` ... is appended. This is a
different scheme from rclone's `*.conflict-{Date}`; do not let both write the
same tree at once (see "Switching" below).

Renames are a tombstone at the old path plus a new note at the new path.
Tombstones are kept in hub storage indefinitely in stage 1.

## What syncs

Regular files up to `--max-bytes` (default 64 MiB). Larger files, symlinks,
anything under a dot-directory or dotfile (`.obsidian/`, `.trash/`, `.git/`),
except the `.grok/skills/` allow-list (shared agent skills: every regular file
under it syncs, but other `.grok/` content and nested dot segments such as
`.grok/skills/x/.DS_Store` do not; the hub refuses non-synced paths too),
editor/download temp files (`*.tmp`, `*~`, `*.swp`, `*.part`, ...), rclone
bisync's own conflict losers (`*.conflict-*`, `*..conflict-*`, `*.conflictN`;
each bisync device makes its own, and syncing them spread them to every
device), and the agent's own `.vault-events-tmp-*` files do not. The agent's
own `(conflict <origin> <date>)` copies do sync. A conflict copy is never
made when both sides hold the same bytes, when the local file's SHA-256 equals
the incoming event or any ancestor in the hub history for that path, or when
the disk still matches the agent's last-known synced SHA and that SHA is an
ancestor (a stale fast-forward, e.g. local v1 vs incoming v3). Files above the inline limit
(1 MiB) up to `--max-bytes` sync as blob references plus chunks; larger
files stay on the Drive fallback path.

## Hub

```bash
vault-events hub [--listen tcp/0.0.0.0:7447] [--data-dir ~/.local/share/vault-events/hub] \
                 [--connect tcp/<other-router>:7447] [--backup-config ~/.config/vault-rclone/config.env \
                  --backup-interval 300 [--backup-dry-run]]
```

- Embedded Zenoh router (`mode: router`, multicast scouting off; peers come
  in over explicit endpoints only).
- Subscribes to `vault/notes/**` and stores an event only if it beats the
  stored one. One JSON file per path (`store/<sha256(path)>.json`), written
  via temp file + rename. Only stamps are kept in memory.
- Queryable `vault/notes/**`: the stored event(s) for a key or wildcard.
- Queryable `vault/hub/index`: compact list of all stored stamps, used by
  agents to work out what to fetch and what to republish.
- `--backup-config`: after a stored change, wait `--backup-interval` seconds
  and run `vault-rclone backup` (below). Off unless given.
- Storage lives under `~/.local/share`, which survives Grok Bot box image
  updates (`~/.cache` and `~/.local/state` do not).

`vault-events index [--summary]` prints what the hub stores.

## Agent

```bash
vault-events agent --vault ~/Obsidian/Vault --device box \
                   [--connect tcp/127.0.0.1:7447] [--state-dir ~/.local/share/vault-events/agent]
```

Start-up: open a Zenoh client session (retries every 10 s while the router is
unreachable). `--listen` (repeatable) opens a router instead and still dials
`--connect`. Then subscribe, start the `notify` watcher, wait up to
`--hub-wait-secs` (30) for the hub's liveliness token on `vault/hub/presence`
(history is on, so a token already present is seen at once), then **catch up**
(fetch the hub index; fetch and apply every note the hub has newer, tombstones
included; republish the states the hub lacks or has older **that this device
made**, or files changed on disk since they were recorded), then **scan** the
vault and publish local changes made while the agent was down. If the wait
expires with no token, catch-up still runs and retries. Then:

- watcher events are debounced (`--debounce-ms`, 750) and published;
- incoming samples are applied with the rules above;
- catch-up repeats every `--catchup-secs` (300), whenever the hub token
  reappears after a drop (debounced `--catchup-debounce-ms`, 3000), and on a
  short backoff (2, 5, 10, 30 s, then the normal interval) when a catch-up
  fails or returns instantly empty (no route). Each listed note or blob is
  retried a few times in the same pass. A full rescan runs every
  `--rescan-secs` (600).

Catch-up never relays another device's state (its edits, deletes or conflict
copies), even when the hub lacks it: the device that made it republishes it
on its own catch-up. A tombstone the hub never had is not sent. A
republished state keeps its writer label; one recorded by an older build
without a writer is sent as `<device>/catchup`.

Echo suppression: after writing a file the agent records the incoming stamp
together with that file's SHA-256, so its own write seen by the watcher hashes
equal and is not published. Puts use `Locality::Remote` and the subscriber
`allowed_origin(Remote)`, so a session never receives its own events.

Guards:

- **mass delete**: if more than `--max-delete` (50) tracked notes vanish in one
  batch or scan, no tombstones are published (an unmounted or wrong vault path
  must not wipe the hub);
- **min files**: a scan of a vault with fewer than `--min-files` (3) files
  while more are tracked is refused;
- incoming events for ignored paths, for paths that are a directory/symlink
  locally, or that fail path validation or the SHA-256 check are dropped.

State: `<state-dir>/agent-state.json` (last accepted stamp + mtime/size per
path). It records the device and vault; the agent refuses a state file made
for another device or vault.


## Beacon: presence and caps without a vault (`beacon`)

`vault-events beacon` makes a device show up in Zorg (VaultHome, zMonitor,
`vault-events peers`) without holding or syncing a vault copy. It is meant
for a host such as the plain Zenoh router on note4c.

```sh
vault-events beacon --device note4c --connect tcp/127.0.0.1:7447
```

- Opens a Zenoh client session to `--connect` (repeatable, default
  `tcp/127.0.0.1:7447`; retried every 10 s like the agent). It never listens.
- Declares the liveliness token `vault/presence/<device>` and answers the
  presence queryable on the same key, like the agent, with role `beacon`.
- Answers `vault/caps/<device>` with a caps v3 document: SoftwareInventory
  (this vault-events build, plus vault-searchd, the chat proxy and
  llama-server when they answer locally), valid fragments from `--caps-dir`
  (default `~/.config/vault-events/caps.d`, `--no-caps-dir` turns it off),
  and the ZenohSession node (role `client`). No AgentSyncStatus, because
  nothing syncs.
- `--device` is required and must match `[a-z0-9]+(-[a-z0-9]+)*`.
- Reads, creates and watches no vault folder and no state dir, does not
  subscribe to `vault/notes/**`, and starts no doorbell workers.
- Runs until SIGINT or SIGTERM.

## Doorbell (worker + callback bridge)

`vault-doorbell` is a library crate loaded by this binary. It is not a
separate process or systemd unit. Both modules share the hub or agent
Zenoh session.

- **Worker** (`VAULT_DOORBELL_ENABLE=1` in `~/.config/vault-doorbell/config.env`):
  liveliness on `vault/workers/<worker>`, requests on `vault/request/<worker>`,
  terminal callbacks on `vault/callback/<bot>`. The request ingress key was
  chosen on TowerX and is **not yet in the vault ontology**; the worker,
  callback, and liveliness keys are. Template: `contrib/vault-doorbell.config.env.example`.
- **Orphaned claims.** When a worker starts, each of its own `InProgress`
  result notes that this process is not running (and that is older than 30 s)
  is rewritten to `Error` with `reason: worker_restart`. While running, a
  claim that outlives its deadline (the request's `timeout`, else the worker
  default) plus 2 minutes is closed as `Error`, `reason: orphaned`. A note
  whose `worker` is another id is never touched.
- **Diagnostics.** `vault-events doorbell-diag [--env] [--no-net] [--pong]`
  prints, from the calling process's own environment, what a grok job would
  see: identity, session and tty, PATH, proxy and CA settings,
  `/etc/resolv.conf`, `grok --version`, DNS, TCP and HTTPS reachability of
  api.x.ai, and whether `~/.grok/auth.json` is readable (never its content).
  `--env` adds the environment with secret-looking values redacted; `--pong`
  runs one real job through the worker's own runner. Setting
  `VAULT_DOORBELL_GROK_DIAG=1` (or `pong`) in `config.env` logs the same
  report at worker start (`target: doorbell_diag`). It runs before the
  worker starts scanning (the `pong` job is capped at 120 s), so it never
  overlaps a job.
- **Grok child handling.** One grok child runs at a time per worker
  process (a process-wide lock held across a job and its refusal
  follow-up). `RUST_LOG` is removed from grok's environment: at `info` grok
  logs whole requests to stderr. stdout and stderr are read concurrently to
  their end; only a bounded stderr tail is kept. grok runs with
  `--output-format stream-json`. Workers run a grok that accepts that
  value. The `result` line says the run finished. A non-zero exit logs a
  bounded stderr tail locally; the callback reason stays
  `grok exited with an error`.
  If grok has not exited `VAULT_DOORBELL_GROK_FINISH_GRACE_SECS` (default
  20) after that line, the run is finished with that answer and the
  process group is killed. `VAULT_DOORBELL_GROK_OUTPUT=plain` goes back to
  plain output, which has no finish signal and runs to the exit or the
  deadline.
- **Grok worker** (`VAULT_DOORBELL_GROK_ENABLE=1` in the same file): runner
  `GrokCli` on that session. The prompt is a temp file. Every run passes
  `--no-memory`, `--prompt-file`, and `--session-id`. It does not pass
  `--always-approve` or `bypassPermissions`. `--max-turns` is 1 and
  `--permission-mode` is `dontAsk` (never `default`, which asks) unless the request has `approved: true`
  and `from` is in `VAULT_DOORBELL_GROK_TRUSTED_SENDERS` (default
  `koder,grok-bot,ontek,embruster,coordek`).
  An approved trusted run uses `--permission-mode dontAsk` and allow rules
  `Bash(git*)`, `Bash(cargo*)`, and `systemctl --user` on
  `vault-events-agent`. `VAULT_DOORBELL_GROK_ALLOW_DIRS` adds `Edit` and
  `Write` rules for those directories. It does not pass `--add-dir`: this
  grok rejects additional directories, and a session works only in its cwd.
  `VAULT_DOORBELL_GROK_ALLOW_RULES` adds extra `--allow` rules for that same
  approved trusted run, separated by `;`. Each rule is `Bash(...)`,
  `Edit(...)`, `Write(...)`, or `Read(...)`. `Bash(*)`, `Bash(sudo*)`, and
  `Bash(rm*)` are rejected. Unapproved runs use `dontAsk` and
  `--max-turns` 1 and do not receive allow rules. `VAULT_DOORBELL_GROK_PERMISSION_MODE`
  is `restricted` (the default: `dontAsk` plus the allow list above) or
  `full`. With `full`, an approved run from a trusted sender gets
  `--permission-mode bypassPermissions` and no `--allow` rules, so it can do
  whatever an interactive session can. Unapproved or untrusted runs are not
  affected. When a restricted run's tool call is refused, grok ends the turn;
  the runner then resumes that session once with `--resume` (at most 8
  turns, within the remaining timeout) with a fixed prompt that names the
  refused command and asks the model to record it (for example, mark its
  task note blocked). The
  callback stays `Error` with reason `permission cancelled`, and the result
  note holds the text of both turns. The turn budget is
  `VAULT_DOORBELL_GROK_MAX_TURNS_APPROVED` (default 30). A request `maxTurns`
  may lower the budget and never raise it.
  `VAULT_DOORBELL_GROK_TIMEOUT_SECS` defaults to 1800 and is still capped at
  30 minutes, as is a request `timeout`. When the deadline hits, the grok
  process is killed and the callback is `Error` with reason `timeout`.
  Exit 0 with text publishes `Done`. Stderr that says a headless run cannot
  ask for approval publishes `Error` with reason `permission cancelled`.
  Any other non-zero exit is `Error`. The result note and the run log record
  `grok_session` when grok was started.
- **Llama switch worker** (`VAULT_DOORBELL_LLAMA_ENABLE=1` in the same file):
  runner `LlamaSwitch`, worker id `<device>-llama` by default. The body is
  `list` or `switch <id>` (or `{"op":"list"}` / `{"op":"switch","model":"<id>"}`).
  `<id>` must be in the host allowlist `~/.config/llama-server/models.toml`
  (template `contrib/llama-models.toml.example`); paths, context, extra
  flags, and an optional per-model `binary` / `ld_library_path` (aliases
  `bin` / `library_path`) come only from that file, never from the request.
  `list` is open to
  any sender. `switch` is `Rejected` unless the request has `approved: true`,
  `from` is in `VAULT_DOORBELL_LLAMA_TRUSTED_SENDERS` (default `koder`), and
  the host's local time is outside `VAULT_DOORBELL_LLAMA_QUIET_HOURS`. A switch
  runs `systemctl --user stop`, checks `is-active` is false (so two models
  are never loaded), writes `~/.config/llama-server/model.env` atomically,
  `start`s the unit, waits for `/health` (`VAULT_DOORBELL_LLAMA_HEALTH_SECS`,
  default 300), then checks `/props` `model_path` and that `/v1/models` lists
  no more than `VAULT_DOORBELL_LLAMA_MAX_MODELS` (default 1). Any failure
  restores the previous env file, starts the unit again, and the callback is
  `Error` with a result note. The result note has the old and new model, the
  stop / start / health timings, the health code, and `nCtx`. The unit reads
  the env file through a drop-in (`contrib/llama-server.model.conf.example`).
  The env file includes `LLAMA_BIN` (the entry's `binary`, or
  `VAULT_DOORBELL_LLAMA_BIN`, default `~/llama.cpp-build/bin/llama-server`)
  and, when set, `LLAMA_LIBRARY_PATH` plus `LD_LIBRARY_PATH`. The example
  drop-in starts `contrib/llama-server-model` installed at
  `~/.local/bin/llama-server-model`, which owns `-m`, `-c`, `-ngl`,
  `--parallel`, the bind address, and the MCP config. Per-model flags
  such as `--reasoning off` belong in `models.toml` `args`.
  With that env file present, `vault/caps/<device>` adds `servesModel`
  (`id/<device>-<id>`) and names the live model in `comment`, but only when
  `/props` `model_path` matches the selected file (`--caps-model-env` to
  override the path). The same `comment` may append a path-free
  `Command: llama-server …` sentence from the process on the llama URL
  (public flags only; binary path, model path, `--host`, `--port`,
  `--mcp-servers-config`, and other path or secret values are dropped).
  When `models.toml` can be read, the document also
  adds `availableModel` (those IRIs) and a typed `ChatModel` node per
  entry in `@graph` (`label`, `fileName` basename only, `configuredContext`,
  `hostedOn`). Paths, args and binaries stay off those nodes
  (`--caps-allowlist` to override the allowlist path; a missing file omits
  `availableModel`).
  On the host, `vault-events llama list` and
  `vault-events llama switch <id>` run the same code without Zenoh (no
  sender check; allowlist, quiet hours, a `flock` shared with the worker,
  and rollback still apply).
- **Worker runtime.** Each doorbell worker that actually started adds one
  caps v3 `WorkerRuntime` node to `vault/caps/<device>`, appended to
  `@graph` after the provider and any `ChatModel` nodes. Every worker
  reports `binaryVersion`, `gitCommit` and `ontologyVersion`. A Grok worker
  also reports the effective `outputMode`, `diagMode`, `finishGraceSecs`,
  `permissionMode` and `trustedSenders`. `trustedSenders` is only reported.
  A field that cannot be read is left out, never written as `null`. A dirty
  or unknown build reports `binaryVersion` as `vault-events 0.1.0` and
  omits `gitCommit`. With workers running and no `--caps-endpoint`, the
  agent serves a document that holds only those nodes. `vault-events
  doorbell-settings` prints one line per configured worker from the same
  config file and does not open Zenoh; `--json` pretty-prints that
  runtime-only document. A rejected worker is named on stderr and left out.
  The notes-only worker does not publish caps; use `doorbell-settings` there.
- **Vaultgram request notes** (on by default for every worker above;
  `VAULT_DOORBELL_NOTES=0` turns it off, `VAULT_DOORBELL_NOTE_SCAN_SECS`
  sets the period, default 180, 30..3600). Each worker scans
  `Agents/Requests/**/*.md` on start (after the first hub catch-up, or after
  90 s without one), after every catch-up, every period, and about 2 s and
  15 s after a sample on `vault/notes/Agents/Requests/**`. An open request
  is a note with `to:` equal to the worker id, `status: Sent`, and no
  `Agents/Results/YYYY-MM/<id>.md`. The worker claims it by creating that
  result note with `status: InProgress` (through the same named-writer
  claim path as `vault-events write --as <worker>`, never replacing an
  existing file), runs it exactly like a Zenoh request (same runner,
  approval and trusted-sender rules, one job at a time, `timeout`), then
  rewrites only its own InProgress note to `Done`, `Blocked` or `Error` with
  `worker`, `requestRef` and, when useful, `reason`. It never edits the
  request note. `WhenAvailable` notes past `ts + expires` and `Now` notes
  past `ts + timeout` are left for the sender to mark. A request id that
  already came over `vault/request/<worker>` runs once; if that run left no
  result note (for example `Rejected`), the note is closed as `Blocked`.
  A note addressed to the worker that fails `request-note.schema.json` is
  claimed with `Error`. Group targets (`any-*`, `all-*`) stay Zenoh-only.
  Spec: vault `Notes/Vaultgram.md`; schemas from vault-ontology 77eacfa.
- **Callback bridge** (`VAULT_DOORBELL_BRIDGE=1` in the same file): intended
  for the box hub (the agent will also try to start it). A file lock on
  `~/.local/share/vault-doorbell/bridge.lock` lets only one of them run it.
  It subscribes to `vault/callback/**`, validates each payload against the
  bundled callback schema and local JSON-LD context (invalid payloads are
  logged and dropped), dedupes by request `id`, and POSTs the callback JSON
  to that bot's webhook. Failed posts and bots with no webhook are kept in
  `~/.local/share/vault-doorbell/spool/` and retried with backoff.

Webhook URLs and optional secrets live only in
`~/.config/vault-doorbell/webhooks.env` (chmod 600; template:
`contrib/vault-doorbell.webhooks.env.example`). They are never written to
logs, the repo, or the vault. Key names come from the bot slug:
`koder` → `KODER_URL` / `KODER_SECRET` / optional `KODER_HEADER`;
`grok-bot` → `GROK_BOT_URL` / ….

The POST body is the callback document (`id`, `from`, `status`, optional
`reason`, `ts`; no request body), `Content-Type: application/json`. When a
secret is set it is sent in `X-Webhook-Secret` unless `<BOT>_HEADER`
overrides the name. If the header is `Authorization` and the secret has no
space, the value is `Bearer <secret>`.

To enable the bridge on the box, set `VAULT_DOORBELL_BRIDGE=1` in
`~/.config/vault-doorbell/config.env`, add the bot webhook to
`webhooks.env`, and restart the hub or agent (the watchdog will restart
the process you stop). Do not replace the binary until this change is
reviewed and merged.

### Sending a request from the command line

- `vault-events doorbell-put FILE [--connect EP]`: validate the request
  JSON in `FILE` and put it on `vault/request/<to>`. Prints
  `put vault/request/<to>`.
- `vault-events doorbell-put FILE --wait [--timeout-secs N] [--connect EP]`:
  subscribe to the request's callbacks first, then put the request, then
  wait up to `N` seconds (default 30) for the callback with the same `id`.
  The callback bot is the request's `callback`, else its `from`. Prints
  `put vault/request/<to>` on stderr and the callback JSON on stdout, like
  `doorbell-wait`. Exit code 0 when the callback arrived (whatever its
  `status`, including `Rejected`), 1 on timeout or error.
- `vault-events doorbell-wait BOT ID [--timeout-secs N] [--connect EP]`:
  wait for a callback with `id` = `ID` on `vault/callback/<BOT>`.

Callbacks are plain Zenoh puts; nothing stores them. `doorbell-wait`
subscribes only when it starts, so a callback published before that, for
example an instant `Rejected` from a worker that refuses the request, is
missed and `doorbell-wait` exits 1 with `no callback for <ID>`. To send a
request and get its callback, use `doorbell-put --wait` instead of
`doorbell-put` followed by `doorbell-wait`. `doorbell-wait` is still fine
for a request that was already sent, as long as its callback has not been
published yet, or when a separate listener that was already running is
used.

## Caps fragments from local programs (`--caps-dir`)

Only vault-events answers `vault/caps/<device>`. Another program on the
same device that wants to appear there does not declare a queryable; it
drops a **caps fragment** into a directory the agent reads on every caps
query:

- Directory: `--caps-dir` / `VAULT_EVENTS_CAPS_DIR`, default
  `$XDG_CONFIG_HOME/vault-events/caps.d`, else `~/.config/vault-events/caps.d`.
  A missing directory adds nothing. `--no-caps-dir` turns it off.
- A fragment is a complete caps v3 document (`@context`, `schemaVersion: 3`,
  non-empty `@graph`) in a `*.json` file. Files starting with `.` are
  ignored, so writers write a dot temp file and rename it into place. At
  most 32 files of 64 KiB each, read in file-name order.
- Each file must pass the bundled `caps-v3.schema.json`. Every node must be
  one of `ChatProvider`, `SearchIndex`, `CodingAgent`,
  `ChatModel`, `WorkerRuntime`, `WorkerSnapshot`, `Place`, `Camera`,
  `CameraStream`, `Device`, `Software`, `SoftwareRelease`, or a standalone
  camera whose `@type` is the array `["Device", "Camera"]`. Any other
  `@type` array is rejected, including a Zorg member node and an array that
  mixes in a forbidden type such as `ZenohSession`.
  `ChatProvider`, `SearchIndex`, `CodingAgent`, `ChatModel`,
  `WorkerRuntime` and `WorkerSnapshot` belong to this device when
  `hostedOn` is this device, or `publishedOn` is `id/<device>`.
  Camera-fragment nodes belong to this device by reference inside the same
  fragment (fixed point, independent of `@graph` order): a `CameraStream`
  when `servedBy` is this device or `proxiedBy` contains it; a built-in
  `Camera` when `builtInto` is this device or an owned stream's `streamOf`;
  a standalone camera when `@id` is this device or an owned stream's
  `streamOf`; a plain `Device` when `@id` is this device or an owned stream
  or camera names it (`servedBy`, `proxiedBy`, `builtInto`); a `Place` when
  an owned node names it (`locatedIn`, `plannedSubnetRouterFor`, or
  `withinPlace` transitively); `Software` / `SoftwareRelease` when an owned
  stream or release names it (`streamSoftware`, `streamRelease`,
  `releaseOf`). One bad node skips the whole file; a skipped file is logged
  once per version and the reply is still served. `streamState` is not a
  live key and stays when a fragment is stale.
- A file not rewritten for `--caps-fragment-live-secs` (default 180) loses
  its live values (`ready`, `activeSessions`, `nCtx`, `maxTokensSuggest`,
  `servesModel`); the rest of its description stays.
- Duplicate `@id`: a built-in node wins over a fragment, the first fragment
  over a later one.
- Fragment nodes go after the built-in nodes and before the `ZenohSession`,
  in all three caps modes (vault search provider, workers only, session only).

The first user is the Strands coding agent (`pawelkat/strands-agent`,
`strands-agent caps --write [--watch 60]`), which writes
`caps.d/<device>-coding-agent.json` with a `CodingAgent` node
(`id/agent-<workerId>`) and a `WorkerSnapshot` node. A fragment still on
`schemaVersion` 2 is skipped (`schemaVersion is not 3`). `vault-events caps
--caps-dir DIR` shows the merged document locally without Zenoh.

`vault-events caps-get <device> [--connect tcp/HOST:7447] [--summary]` does a
Zenoh GET of `vault/caps/<device>`, prints every reply and checks each
against the bundled schema (exit 1 when nothing answers or a reply is
invalid).

The bundled `caps-v3.schema.json` and `caps-v3.context.jsonld` in
`crates/vault-doorbell/schema` (and `ONTOLOGY_VERSION` = `0.1.0+8c65ae3`) come
from vault-ontology PR #25 at `8c65ae3` (caps v3, breaking: `ChatProvider`,
`CodingAgent`, `SearchIndex`, agent IRIs `id/agent-<workerId>`,
`schemaVersion` 3). That PR was not merged when they were copied; refresh them
when it merges. `worker.schema.json` is unchanged.

### Caps v3 (breaking)

The chat provider node is `"@type": "ChatProvider"` with `@id`
`id/agent-<device>-qwen` (the Zorg agent behind the doorbell worker
`<device>-qwen`); every document this crate and `vault-doorbell` publish has
`schemaVersion` 3. VaultHome built against caps v3 shows a host still on v2 as
"caps outdated", so update every publisher on a device together.

## Sync status and software inventory in caps

Terms from vault-ontology #20 (merged as 9624f2a). The bundled
crates/vault-doorbell/schema/caps-v3.schema.json and the context are copied
from that commit, so caps-get accepts the new node types.

**Agent** (vault/caps/<device>): every caps reply also carries

- one AgentSyncStatus (vid:<device>-agent-sync): catchUpState (Idle, Running
  with catchUpDone of catchUpTotal, or Error), lastSyncAt (last finished
  catch-up or applied incoming change), lastPublishAt (last own change sent),
  behindHubCount (notes the last catch-up could not fetch),
  pendingChangeCount (changes waiting for the debounce), noteCount and
  fileCount. fileCount counts the files vault-events syncs (tracked synced
  paths, deletions left out), so it compares with the hub's liveCount, not
  with every file on disk. Before the first catch-up ends the state is
  CatchUpRunning 0 of 0.
- With CatchUpError, catchUpErrorReason is one of the SyncErrorReason
  individuals: SyncErrorNoHubAnswered (fetch_index got no reply),
  SyncErrorReplyUnreadable (a catch-up query or its reply failed),
  SyncErrorApplyFailed (on_incoming_with failed), SyncErrorStateNotSaved
  (save_if_dirty failed) or SyncErrorOther. catchUpErrorMessage is a fixed
  phrase per reason, never a log line or exception text.
- one SoftwareInventory (vid:<device>-software) with an InstalledSoftware
  entry per program it can see: vault-events (this process, running since its
  start), vault-searchd (status request on --caps-search-socket, release from
  its build field), the Qwen chat proxy (GET /health on --caps-proxy-url,
  default http://127.0.0.1:8082, release from its build field) and
  llama-server (GET /health, and /props build_info, on --caps-llama-url). The
  release IRI is release-<program>-<short sha> (llama-server:
  release-llama-server-b<build>) and is left out when the build is dirty,
  unknown or not reported. On a host with --caps-endpoint (the search
  provider) a search program that does not answer is listed as stopped;
  elsewhere it is left out, because it may not be installed there.

--no-caps-status turns all of this off.

**Hub**: the hub answers its own key, vault/caps/<name>-hub
(vault/caps/box-hub on the box), with one HubSyncStatus (vid:<name>-hub-sync,
publishedOn vid:<name>): storedCount, liveCount and tombstoneCount (the same
numbers as index --summary) and lastSyncAt (last event stored by this hub
process). The box agent does not relay it. It has no syncProgram: the box
agent already publishes vid:box-software, and a second inventory with the
same IRI from the hub would clash.

**Builds**: vault-searchd --version and its status reply give
vault-searchd <version>+<short sha> (build.rs, like vault-events).
contrib/chat_proxy.py --version prints chat_proxy 0.1.0+<short sha> of the
checkout it runs from (-dirty when the file has local changes, bare 0.1.0
outside git), and /health returns it as build.

## vault-searchd

No code change needed. The agent writes through temp file + rename inside
the vault, and `vault-searchd serve` already watches the vault with `notify`
(its watch treats the rename target / create / remove of a `.md` file as
relevant) and reindexes incrementally after ~0.5 s; the 60 s rescan stays as
the fallback. Applied deletes are removes, which the same watch picks up.

## Drive backup: `vault-rclone backup`

`rclone copy VAULT_LOCAL VAULT_REMOTE --update --fast-list -v --disable-http2
[--filters-file ...] [--dry-run]`. `copy` never deletes on Drive, and
`--update` never overwrites a Drive file that is newer than the local one, so a
stale box tree cannot clobber edits that reached Drive via the bisync
fallback. Guards: `VAULT_LOCAL` must be a directory with at least `MIN_FILES`
files. Logged to the same `sync.log` as `sync` / `resync`.

## Box supervision (`contrib/vault-search-watchdog`)

Off by default. Enable with `~/.config/vault-events/config.env`
(template: `contrib/vault-events.config.env.example`):

```sh
VAULT_EVENTS_ENABLE=1
VAULT_EVENTS_DEVICE=box
# VAULT_EVENTS_LISTEN=tcp/0.0.0.0:7447
# VAULT_EVENTS_HUB_CONNECT=tcp/note4.<tailnet>.ts.net:7447   # dial out to a peer router
# VAULT_EVENTS_BACKUP=0            # 1: hub runs vault-rclone backup
# VAULT_EVENTS_BACKUP_DRY_RUN=1
# VAULT_EVENTS_DISABLE_BISYNC=0    # 1: vault-searchd without --sync-interval
```

The watchdog loop (every 15 s) then also keeps `vault-events hub` and
`vault-events agent` running, logging to `~/.local/share/vault-search/logs/
hub.log` and `agent.log` with the same copy-truncate rotation.
`vault-search-watchdog status` shows an `events:` line.

## Switching from bisync to the event path (not done in stage 1)

Running two-way bisync and the event agent on the same tree risks write loops
and two conflict schemes. Stage 1 leaves the box bisync setting as it was.
Switch only after the hub and agent have run cleanly for a while:

1. Bring the box vault up to date with Drive first (guarded
   `vault-rclone resync --dry-run`, then `resync`), so the hub is not seeded
   from a stale tree.
2. Optionally reset the hub seed: stop hub + agent, move
   `~/.local/share/vault-events/{hub,agent}` aside, start again (the agent
   republishes the current tree).
3. Set `VAULT_EVENTS_DISABLE_BISYNC=1` (vault-searchd then runs without
   `--sync-interval`) and `VAULT_EVENTS_BACKUP=1` with
   `VAULT_EVENTS_BACKUP_DRY_RUN=1`; check `sync.log` for the dry-run copy
   list, then set `VAULT_EVENTS_BACKUP_DRY_RUN=0`.
4. Restart: kill the `vault-searchd serve` and `vault-events hub` processes;
   the watchdog restarts them with the new flags within 15 s.
5. Fallback when the hub is down for long: stop the agent, run the guarded
   bisync again.

## Tailscale

See the PR for the stage-1 finding on whether tailnet devices can reach the
box hub inbound. Zenoh needs nothing tailnet-specific: a device connects to
`tcp/<hub-host>.<tailnet>.ts.net:7447`, or the hub connects *out* to a router
on a tailnet host with `--connect` (Zenoh links are bidirectional once open).

## Shared endpoint list: `app_settings/VaultEvents/endpoints.json`

VaultHome (Kotlin port, pawelkat/VaultHome PR #7) keeps a shared list of Zenoh endpoints in the vault,
next to `app_settings/GymMonth/`. It is an ordinary vault file, so it travels as `vault/notes/...`
events and over Drive. This crate reads only the lease settings described below; the box hub's dial-out list is still
`VAULT_EVENTS_HUB_CONNECT` (watchdog) / `hub --connect`. Format (schemaVersion 1):

```json
{
  "schemaVersion": 1,
  "source": { "note": "..." },
  "routers": [
    { "id": "note4", "endpoint": "tcp/note4.tailf52603.ts.net:7447", "dialable": true, "note": "planned" },
    { "id": "box", "tailnetName": "grokbot-user-155710816.tailf52603.ts.net", "dialable": false,
      "note": "box hub: outbound-only, dials routers; not a connect endpoint" }
  ],
  "devices": {
    "s24": { "app": "VaultHome", "mode": "router", "listen": ["tcp/0.0.0.0:7447"],
             "endpoint": "tcp/pawels-s24-ultra.tailf52603.ts.net:7447",
             "tailnetName": "pawels-s24-ultra.tailf52603.ts.net", "lastSeen": "2026-11-18T17:00:00Z" }
  }
}
```

- `routers`: hosts that accept connections; `dialable: false` = dial-out only (the box). Written when
  the file is seeded.
- `devices`: each device writes only `devices.<device>` and keeps every other key as read.
  `endpoint` is present only for router/peer devices.
- A reader's connect list = its own configured endpoints, then dialable `routers[].endpoint`, then
  other router/peer `devices[].endpoint`; never its own endpoint.
- A future `hub --connect-from <vault>/app_settings/VaultEvents/endpoints.json` (or the watchdog)
  would add those endpoints to the hub's dial-out list; until then set `VAULT_EVENTS_HUB_CONNECT`
  by hand (e.g. `tcp/pawels-s24-ultra.tailf52603.ts.net:7447` when VaultHome runs in Router mode).

### Zenoh lease and keepalives

Both VaultHome and VaultSearch send \`transport/link/tx/lease\` and \`transport/link/tx/keep_alive\`
with the same rules. The defaults are a 60 000 ms lease and 4 keepalives per lease: an idle sender
sends a keepalive every **15 s**, instead of Zenoh's own 10 000 / 4 = 2.5 s. Keeping 4 follows the
Zenoh documentation, which recommends four messages per lease to tolerate loss, latency and jitter.

Optional per-device fields in \`app_settings/VaultEvents/endpoints.json\`:

\`\`\`json
{
  "schemaVersion": 1,
  "routers": [
    { "id": "box", "dialable": false, "leaseMs": 60000, "keepAlive": 4 }
  ],
  "devices": {
    "s24": { "app": "VaultHome", "mode": "client", "listen": [], "leaseMs": 120000, "keepAlive": 4 }
  }
}
\`\`\`

- \`leaseMs\`: integer milliseconds, 1 000 to 3 600 000. Default 60 000.
- \`keepAlive\`: integer number of keepalives per lease, 2 to 16. Default 4.
- Each field is resolved independently: \`devices.<device>\`, then the first \`routers[]\` entry whose
  \`id\` is that device, then the default. Restore Zenoh's former timing with \`leaseMs: 10000\` and
  \`keepAlive: 4\`.
- If either selected field is invalid, the runtime logs a warning and uses **both** defaults for that
  device, so it stays connected and can receive a corrected file. Other devices' entries are ignored.
- VaultHome preserves these fields when it rewrites its own device entry.

The sender announces its lease during the handshake. It sends a keepalive after \`lease / keep_alive\`
without sending other data. The **receiving** side closes the link if it hears nothing for the lease
the sender announced. Both ends therefore need the change: if only the S24 is updated, the router
still sends its own keepalives every 2.5 s to the phone. A device that disappears without closing its
connection can take up to one lease (60 s by default) to disappear from presence.

The note4c and Nitro routers run standalone \`zenohd\` 1.10.2 according to the vault notes. That daemon
does not read \`endpoints.json\`; set the same values in its own Zenoh config and restart it, merging
these into its existing configuration:

\`\`\`json5
transport: { link: { tx: { lease: 60000, keep_alive: 4 } } },
\`\`\`

- Agent: reads \`<vault>/app_settings/VaultEvents/endpoints.json\` before opening its session; the
  device is the agent's \`--device\`.
- Hub and standby hub: read the same path from the hub store at startup; the device is the hub's
  \`--name\` (default \`box\`). Restart the hub after changing it.
- Beacon: has no vault, so it uses the defaults unless \`VAULT_EVENTS_ENDPOINTS\` is set.
- \`VAULT_EVENTS_ENDPOINTS=/path/to/endpoints.json\` makes the agent, hub or beacon read that file
  instead of its usual source. Startup fails if this explicitly named file cannot be read.
- Short-lived CLI commands use the built-in defaults; isolated local sessions keep Zenoh's defaults.

## Tests

- Unit: key encoding (incl. `KeyExpr` validity), wire format and rejection of
  bad payloads, ordering, every `decide` branch, conflict names/slots, hub
  store persistence, agent echo suppression, version/prev chaining,
  mass-delete guard, catch-up planning.
- `tests/sync.rs`: real Zenoh router + two agents on loopback TCP with temp
  vaults: edit A -> B, B -> A in a new folder, delete propagates, no echo
  (hub version stable), B offline then catches up from hub storage, concurrent
  offline edit -> winner at live path + `(conflict dev-b <date>)` copy on both
  sides, hub restart keeps storage; a 7 MB photo A -> hub -> B in 256 KiB
  chunks (hub stores a small reference + a blob with the right hash, notes
  still sync both ways afterwards, no conflict or partial files), and a late
  joiner gets it from the hub alone after the sender stopped; transfer acks
  from origin and receiver show up in `who` and survive a hub restart.
- Unit (blob): chunk math and keys, out-of-order assembly, resume after a
  restart (only missing chunks asked again), hash mismatch -> discard and
  refetch, a source that always lies never yields bytes, outgoing cache
  limits, the hub's blob store and conversion of older inline entries, and
  that a reference is never applied without verified bytes.
- Unit (caps fragments): a coding-agent fragment loads and merges into the
  vault search document and a session-only document, both still valid caps
  v2, fragments before the `ZenohSession`; malformed, empty, wrong
  `schemaVersion`, empty `@graph`, schema-invalid, `null` value, other
  device, `ZenohSession` node, extra top-level key, oversized file,
  directory and mixed-device files are skipped while good ones stay; dot and
  non-`.json` files are ignored; stale fragments lose only live values;
  duplicate `@id` (built-in wins, then first fragment); file cap; warn once.
- `caps::tests::caps_reply_over_zenoh_carries_local_fragments`: real Zenoh
  router on loopback; a GET of `vault/caps/towerx` carries the fragment,
  sees a rewrite on the next query and its removal after, with a broken file
  next to it; a session-only device serves fragment plus session.
