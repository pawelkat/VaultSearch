//! The file-watching agent: turns local saves into events and applies
//! incoming events to the vault tree.
//!
//! [`AgentCore`] is synchronous and holds all decisions, so tests can drive
//! it directly. [`run`] wires it to Zenoh and the `notify` watcher.
//!
//! Echo suppression is content-based: after the agent writes a file it
//! records the incoming stamp *with that file's SHA-256*. When the watcher
//! then reports the write, the disk hash equals the recorded one and
//! nothing is published. Publishes also use `Locality::Remote`, so a
//! session never receives its own puts.

use std::collections::{BTreeMap, BTreeSet, HashSet};
use std::io;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use notify::{RecursiveMode, Watcher};
use tokio::sync::mpsc;

use crate::ack::{self, TransferAck};
use crate::blob::{self, OutgoingCache, TransferOpts, ZenohSource};
use crate::claims;
use crate::conflict::{self, Decision};
use crate::event::{cause, now_ms, sha256_hex, BlobInfo, ConflictInfo, NoteEvent, Stamp};
use crate::key;
use crate::net::{self, AccessStatus};
use crate::policy::{self, Policy, ResolvedAudience};
use crate::presence;
use crate::state::AgentState;
use crate::sync_status::CatchUpError;
use crate::vault::{is_synced_path, may_contain_synced, Disk, Inspect, VaultFs};

pub const DEFAULT_MAX_DELETE: usize = 50;
/// Program label of the agent's own writes (`<device>/agent`).
pub const DEFAULT_PROGRAM: &str = "agent";
/// Changes seen this long after a bisync run ended still count as pulled
/// from Drive (watcher debounce + rclone's last renames).
pub const BISYNC_WINDOW_MS: u64 = 5_000;

/// Reports whether a Drive bisync is writing the vault right now.
pub type BisyncProbe = Box<dyn Fn() -> bool + Send + Sync>;
pub const DEFAULT_MIN_FILES: usize = 3;
/// Wait this long for the hub liveliness token before the first catch-up.
pub const DEFAULT_HUB_WAIT: Duration = Duration::from_secs(30);
/// After the hub token reappears, wait this long before catching up.
pub const DEFAULT_CATCHUP_DEBOUNCE: Duration = Duration::from_secs(3);
/// Retries for one catch-up fetch (note or blob) before counting it failed.
pub const ITEM_RETRIES: u32 = 3;

/// Short retry after a missed catch-up: 2, 5, 10, 30 s, then `normal`.
pub fn catchup_backoff(failures: u32, normal: Duration) -> Duration {
    const STEPS: &[u64] = &[2, 5, 10, 30];
    if failures == 0 {
        return normal;
    }
    STEPS
        .get((failures as usize).saturating_sub(1))
        .copied()
        .map(Duration::from_secs)
        .unwrap_or(normal)
}

/// One-line catch-up result.
pub fn catchup_summary(listed: usize, fetched: usize, failed: usize, elapsed: Duration) -> String {
    format!(
        "catch-up: {listed} listed, {fetched} fetched, {failed} failed in {:.1}s",
        elapsed.as_secs_f64()
    )
}

/// What one incoming event did.
#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub struct Applied {
    pub decision: Option<Decision>,
    /// Live path written or deleted.
    pub changed: bool,
    /// Conflict copies written (relative paths).
    pub conflicts: Vec<String>,
    /// Events to publish as a result (local winner, conflict copies).
    pub publish: Vec<NoteEvent>,
}

/// Result of turning a batch of local paths into events.
#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub struct Batch {
    pub publish: Vec<NoteEvent>,
    /// Deletions held back by the mass-delete guard.
    pub refused_deletes: Vec<String>,
}

pub struct AgentCore {
    pub fs: VaultFs,
    pub device: String,
    pub state: AgentState,
    pub state_file: Option<PathBuf>,
    pub max_delete: usize,
    pub min_files: usize,
    /// Program part of this agent's writer label (`agent`).
    pub program: String,
    /// `true` while (or shortly after) vault-rclone bisync runs.
    pub bisync_active: BisyncProbe,
    /// Where `vault-events write --as` leaves claims.
    pub claims_dir: Option<PathBuf>,
    /// First scan of a fresh agent state: untracked files are `seed`.
    pub seeding: bool,
    /// Files larger than this are published as blob references (no content).
    pub inline_max: u64,
    pub chunk_size: u64,
    /// Called after each successful hub catch-up (Vaultgram note scan).
    pub on_caught_up: Vec<Arc<vault_doorbell::NoteTrigger>>,
    /// Sync status for caps (AgentSyncStatus).
    pub status: crate::sync_status::Tracker,
    /// Option 1 security policy (loaded from `<vault>/Ontology` or `--policy-dir`).
    pub policy: Policy,
    /// Optional explicit Ontology/ directory override.
    pub policy_dir: Option<PathBuf>,
    dirty: bool,
}

impl AgentCore {
    pub fn new(fs: VaultFs, device: &str, state: AgentState, state_file: Option<PathBuf>) -> Self {
        AgentCore {
            fs,
            device: device.to_string(),
            state,
            state_file,
            max_delete: DEFAULT_MAX_DELETE,
            min_files: DEFAULT_MIN_FILES,
            program: DEFAULT_PROGRAM.to_string(),
            bisync_active: Box::new(|| false),
            claims_dir: None,
            seeding: false,
            inline_max: blob::DEFAULT_INLINE_MAX,
            chunk_size: blob::DEFAULT_CHUNK_SIZE,
            on_caught_up: Vec::new(),
            status: crate::sync_status::Tracker::new(),
            policy: Policy::allow_all(),
            policy_dir: None,
            dirty: false,
        }
    }

    /// `<device>/<program>`: label of writes this agent makes itself.
    pub fn own_writer(&self) -> String {
        format!("{}/{}", self.device, self.program)
    }

    /// Who changed `rel` on disk to `sha` (`None` = deleted), as far as this
    /// agent can tell: a claimed named writer, bisync, or "external".
    pub fn classify(&self, rel: &str, sha: Option<&str>, tracked: bool) -> (String, &'static str) {
        if let Some(dir) = &self.claims_dir {
            if let Some(name) = claims::take(dir, rel, sha, now_ms()) {
                let c = if sha.is_none() {
                    cause::DELETE
                } else {
                    cause::LOCAL_EDIT
                };
                return (format!("{}/{name}", self.device), c);
            }
        }
        if (self.bisync_active)() {
            return (format!("{}/bisync", self.device), cause::BISYNC_PULL);
        }
        let c = match sha {
            None => cause::DELETE,
            Some(_) if self.seeding && !tracked => cause::SEED,
            Some(_) => cause::EXTERNAL_EDIT,
        };
        (format!("{}/external", self.device), c)
    }

    pub fn save_if_dirty(&mut self) -> io::Result<()> {
        if self.dirty {
            if let Some(f) = &self.state_file {
                self.state.save(f)?;
            }
            self.dirty = false;
        }
        Ok(())
    }

    fn record(&mut self, stamp: Stamp) {
        let st = self.fs.stat(&stamp.path);
        self.state.record(stamp, st);
        self.dirty = true;
    }

    /// Reload the security policy from `policy_dir` (when set) or
    /// `<vault>/Ontology`. Missing files fall back to `Policy::allow_all`.
    pub fn reload_policy(&mut self) {
        let dir = self
            .policy_dir
            .clone()
            .unwrap_or_else(|| self.fs.root().join("Ontology"));
        match Policy::load_from_dir(&dir) {
            Ok(pol) => self.policy = pol,
            Err(e) => tracing::warn!(
                "agent policy load from {} failed: {e}; keeping previous policy",
                dir.display()
            ),
        }
    }

    /// Resolve the audience of a local vault file (conflict copies inherit
    /// their original note's audience when present).
    pub fn audience_for_local(&self, rel: &str) -> ResolvedAudience {
        if crate::secret_sync::is_secret_path(rel) {
            let head = self
                .fs
                .abs(rel)
                .ok()
                .and_then(|abs| crate::secret_sync::file_head(&abs));
            return self.policy.effective_audience(rel, head.as_deref());
        }
        if let Some(orig) = conflict::original_path_of(rel) {
            if let Ok(abs) = self.fs.abs(&orig) {
                if abs.is_file() {
                    let head = policy::is_markdown_path(&orig)
                        .then(|| policy::read_file_head(&abs).ok())
                        .flatten();
                    return self.policy.effective_audience(&orig, head.as_deref());
                }
            }
        }
        let head = policy::is_markdown_path(rel)
            .then(|| {
                self.fs
                    .abs(rel)
                    .ok()
                    .and_then(|abs| policy::read_file_head(&abs).ok())
            })
            .flatten();
        self.policy.effective_audience(rel, head.as_deref())
    }

    /// Resolve the audience of an incoming `NoteEvent` (conflict copies inherit
    /// their original note's audience when present locally).
    pub fn audience_for_event(&self, ev: &NoteEvent, src: Option<&Path>) -> ResolvedAudience {
        if crate::secret_sync::is_secret_path(&ev.stamp.path) {
            // The local policy decides; a sender-supplied audience or conflict
            // origin never widens a secret.
            let path = &ev.stamp.path;
            if ev.stamp.deleted {
                return self.policy.effective_audience(path, None);
            }
            if let Some(c) = &ev.content {
                if !c.starts_with(crate::secret_sync::AGE_HEADER) {
                    return self.policy.effective_audience(path, Some(c));
                }
            }
            // The source file is what apply_incoming writes when present.
            if let Some(p) = src {
                let head = crate::secret_sync::file_head(p).unwrap_or_default();
                return self.policy.effective_audience(path, Some(&head));
            }
            if let Some(c) = &ev.content {
                return self.policy.effective_audience(path, Some(c));
            }
            // Blob bytes have not been fetched yet: check the folder now and
            // the content when applying.
            return self.policy.effective_audience(path, None);
        }
        if let Some(targets) = &ev.audience {
            if !targets.is_empty() {
                return ResolvedAudience {
                    targets: targets.iter().cloned().collect(),
                    source: policy::VisibilitySource::Explicit,
                };
            }
        }
        if let Some(orig) = policy::conflict_origin_of(ev) {
            if let Ok(abs) = self.fs.abs(&orig) {
                if abs.is_file() {
                    let head = policy::is_markdown_path(&orig)
                        .then(|| policy::read_file_head(&abs).ok())
                        .flatten();
                    return self.policy.effective_audience(&orig, head.as_deref());
                }
            }
        }
        let head: Option<Vec<u8>> = if let Some(c) = &ev.content {
            Some(c.clone())
        } else if let Some(p) = src {
            policy::is_markdown_path(&ev.stamp.path)
                .then(|| policy::read_file_head(p).ok())
                .flatten()
        } else {
            None
        };
        self.policy
            .effective_audience(&ev.stamp.path, head.as_deref())
    }

    /// Final guard before an event is published or its blob is made available.
    pub fn can_publish_secret(&self, ev: &NoteEvent) -> bool {
        let path = &ev.stamp.path;
        if !crate::secret_sync::is_secret_path(path) {
            return true;
        }
        let head;
        let content: Option<&[u8]> = if ev.stamp.deleted {
            None
        } else if let Some(c) = &ev.content {
            Some(c)
        } else {
            head = self
                .fs
                .abs(path)
                .ok()
                .and_then(|abs| crate::secret_sync::file_head(&abs));
            head.as_deref()
        };
        crate::secret_sync::allow(
            path,
            self.policy.check_secret(path, content, !ev.stamp.deleted),
            "agent publish",
        )
    }

    /// Whether this device is allowed to hold `ev`.
    pub fn is_event_allowed(&self, ev: &NoteEvent, src: Option<&Path>) -> bool {
        let aud = self.audience_for_event(ev, src);
        self.policy.is_device_allowed(&self.device, &aud)
    }

    /// Whether paths should be redacted on wire acks for `ev`.
    pub fn hide_paths_for_event(&self, ev: &NoteEvent, src: Option<&Path>) -> bool {
        let aud = self.audience_for_event(ev, src);
        self.policy.hide_paths_for(&aud)
    }

    /// Remove `path` locally (disk + tracked state) without publishing a
    /// global tombstone. Used when a note's audience is narrowed away from
    /// this device.
    pub fn revoke_local(&mut self, path: &str) -> io::Result<bool> {
        let had_file = match self.fs.inspect(path) {
            Ok(Inspect::Present { .. }) => {
                self.fs.remove(path)?;
                true
            }
            _ => false,
        };
        let had_state = self.state.entries.remove(path).is_some();
        if had_state {
            self.dirty = true;
        }
        Ok(had_file || had_state)
    }

    /// Re-evaluate all locally tracked non-deleted notes against the current
    /// policy and remove any note this device is no longer allowed to hold
    /// (without publishing global tombstones).
    pub fn prune_unauthorized(&mut self) -> io::Result<Vec<String>> {
        let paths: Vec<String> = self
            .state
            .entries
            .iter()
            .filter(|(_, e)| !e.stamp.deleted)
            .map(|(p, _)| p.clone())
            .collect();
        let mut removed = Vec::new();
        for p in paths {
            if crate::secret_sync::is_secret_path(&p) && self.policy.secret_zone(&p).is_err() {
                // Keep the local copy: refusing to distribute it must not
                // destroy the only copy of the file.
                let _ = self.policy.effective_audience(&p, None);
                continue;
            }
            let aud = if crate::secret_sync::is_secret_path(&p) {
                self.policy.effective_audience(&p, None)
            } else {
                self.audience_for_local(&p)
            };
            if !self.policy.is_device_allowed(&self.device, &aud) && self.revoke_local(&p)? {
                tracing::info!(
                    "policy prune: removed local {p} (not in audience for {})",
                    self.device
                );
                removed.push(p);
            }
        }
        Ok(removed)
    }

    /// Apply one event that arrived from the network.
    pub fn on_incoming(&mut self, ev: &NoteEvent) -> io::Result<Applied> {
        self.apply_incoming(ev, None, &[])
    }

    /// Apply a fetched blob whose verified bytes are the file `src`.
    pub fn on_incoming_from(&mut self, ev: &NoteEvent, src: &Path) -> io::Result<Applied> {
        self.apply_incoming(ev, Some(src), &[])
    }

    pub fn on_incoming_with(
        &mut self,
        ev: &NoteEvent,
        src: Option<&Path>,
        ancestors: &[String],
    ) -> io::Result<Applied> {
        self.apply_incoming(ev, src, ancestors)
    }

    fn apply_incoming(
        &mut self,
        ev: &NoteEvent,
        src: Option<&Path>,
        ancestors: &[String],
    ) -> io::Result<Applied> {
        let path = ev.stamp.path.clone();
        let mut out = Applied::default();
        if !is_synced_path(&path) {
            tracing::debug!("ignoring event for ignored path {path}");
            return Ok(out);
        }
        if crate::secret_sync::is_secret_path(&path) {
            // Refuse the invalid event without deleting any local file.
            if self.audience_for_event(ev, src).targets.is_empty() {
                return Ok(out);
            }
        }
        if !self.is_event_allowed(ev, src) {
            let removed = self.revoke_local(&path)?;
            if removed {
                tracing::info!(
                    "narrowed: removed local {path} (no longer in audience for {})",
                    self.device
                );
            } else {
                tracing::debug!(
                    "ignoring restricted event for {path} (not in audience for {})",
                    self.device
                );
            }
            out.changed = removed;
            return Ok(out);
        }
        let look = self.fs.inspect(&path)?;
        if crate::secret_sync::is_secret_path(&path)
            && !ev.stamp.deleted
            && ev.is_blob_ref()
            && src.is_none()
            && look.sha() == Some(ev.stamp.sha256.as_str())
        {
            // The local file already holds these bytes, so they are not
            // fetched again.
            let head = self
                .fs
                .abs(&path)
                .ok()
                .and_then(|abs| crate::secret_sync::file_head(&abs));
            if !crate::secret_sync::allow(
                &path,
                crate::secret_sync::check_content(head.as_deref()),
                "agent",
            ) {
                return Ok(out);
            }
        }
        if let Inspect::Skipped(why) = &look {
            tracing::warn!("not applying event for {path}: local file is {why}");
            return Ok(out);
        }
        let local_ts = match &look {
            Inspect::Present { mtime_ms, .. } => *mtime_ms,
            _ => now_ms(),
        };
        let ancestor_refs: Vec<&str> = ancestors.iter().map(|s| s.as_str()).collect();
        let d = conflict::decide_with(
            self.state.stamp(&path),
            look.sha(),
            &ev.stamp,
            &self.device,
            local_ts,
            &ancestor_refs,
        );
        out.decision = Some(d.clone());
        if ev.is_blob_ref() && decision_needs_bytes(&d) && src.is_none() && ev.content.is_none() {
            // Never apply (or save as a conflict copy) a file whose bytes
            // have not been fetched and verified.
            return Err(io::Error::other(format!(
                "{path}: blob {} not fetched yet",
                short(&ev.stamp.sha256)
            )));
        }
        let inc = &ev.stamp;
        match d {
            Decision::Ignore => {}
            Decision::Adopt => self.record(ev.stamp.clone()),
            Decision::Apply { save_local_as } => {
                if let (Some(name), Inspect::Present { sha256, size, .. }) = (&save_local_as, &look)
                {
                    let info = ConflictInfo {
                        of: path.clone(),
                        winner_sha256: inc.sha256.clone(),
                        winner_size: ev.size(),
                        winner_origin: inc.origin.clone(),
                        loser_sha256: sha256.clone(),
                        loser_size: *size,
                        loser_origin: self.device.clone(),
                    };
                    let local = self.fs.abs(&path)?;
                    self.write_conflict_from(name, &local, info, &mut out)?;
                }
                if ev.stamp.deleted {
                    self.fs.remove(&path)?;
                } else if let Some(p) = src {
                    self.fs.write_atomic_from(&path, p)?;
                } else if let Some(c) = &ev.content {
                    self.fs.write_atomic(&path, c)?;
                } else {
                    return Err(io::Error::other(format!("{path}: no content to apply")));
                }
                out.changed = true;
                self.record(ev.stamp.clone());
            }
            Decision::KeepLocal {
                mut local,
                save_incoming_as,
            } => {
                let (writer, why) =
                    self.classify(&path, look.sha(), self.state.stamp(&path).is_some());
                local.writer = Some(writer);
                local.cause = Some(why.to_string());
                let local_size = match &look {
                    Inspect::Present { size, .. } => *size,
                    _ => 0,
                };
                if let Some(name) = &save_incoming_as {
                    let info = ConflictInfo {
                        of: path.clone(),
                        winner_sha256: local.sha256.clone(),
                        winner_size: local_size,
                        winner_origin: self.device.clone(),
                        loser_sha256: inc.sha256.clone(),
                        loser_size: ev.size(),
                        loser_origin: inc.origin.clone(),
                    };
                    if let Some(p) = src {
                        self.write_conflict_from(name, p, info, &mut out)?;
                    } else if let Some(c) = &ev.content {
                        self.write_conflict(name, c, info, &mut out)?;
                    }
                }
                let ev = self.local_winner_event(local.clone(), &look)?;
                self.record(local);
                if let Some(ev) = ev {
                    out.publish.push(ev);
                }
            }
        }
        Ok(out)
    }

    /// Event that republishes the local winner of a conflict.
    fn local_winner_event(&self, local: Stamp, look: &Inspect) -> io::Result<Option<NoteEvent>> {
        match look {
            Inspect::Present { size, .. } if *size > self.inline_max => Ok(Some(NoteEvent {
                format: crate::event::FORMAT_VERSION,
                stamp: local,
                content: None,
                conflict: None,
                blob: Some(BlobInfo::new(*size, self.chunk_size)),
                audience: None,
            })),
            Inspect::Present { .. } => {
                let Disk::Present { bytes, .. } = self.fs.read(&local.path)? else {
                    return Ok(None);
                };
                Ok(Some(NoteEvent {
                    format: crate::event::FORMAT_VERSION,
                    stamp: local,
                    content: Some(bytes),
                    conflict: None,
                    blob: None,
                    audience: None,
                }))
            }
            _ => Ok(Some(NoteEvent {
                format: crate::event::FORMAT_VERSION,
                stamp: local,
                content: None,
                conflict: None,
                blob: None,
                audience: None,
            })),
        }
    }

    /// Whether applying blob reference `ev` needs its bytes (it would be
    /// written, or saved as a conflict copy). `false`: the stamp alone is
    /// enough (ignored, or the disk already holds these bytes).
    pub fn needs_bytes(&self, ev: &NoteEvent) -> bool {
        if !is_synced_path(&ev.stamp.path) || !self.is_event_allowed(ev, None) {
            return false;
        }
        let look = match self.fs.inspect(&ev.stamp.path) {
            Ok(Inspect::Skipped(_)) | Err(_) => return false,
            Ok(d) => d,
        };
        let local_ts = match &look {
            Inspect::Present { mtime_ms, .. } => *mtime_ms,
            _ => now_ms(),
        };
        let d = conflict::decide(
            self.state.stamp(&ev.stamp.path),
            look.sha(),
            &ev.stamp,
            &self.device,
            local_ts,
        );
        decision_needs_bytes(&d)
    }

    /// Save the losing bytes under a conflict name and publish the copy.
    /// Identical content never makes a copy: a "loser" equal to the winner,
    /// or one the live path holds right now, is not a conflict.
    fn write_conflict(
        &mut self,
        name: &str,
        bytes: &[u8],
        info: ConflictInfo,
        out: &mut Applied,
    ) -> io::Result<()> {
        if info.loser_sha256 == info.winner_sha256 {
            tracing::info!("conflict on {}: both sides identical, no copy", info.of);
            return Ok(());
        }
        let Some(slot) = self.fs.conflict_slot(name, bytes)? else {
            tracing::info!(
                "conflict on {}: copy {name} already holds these bytes",
                info.of
            );
            return Ok(());
        };
        self.fs.write_atomic(&slot, bytes)?;
        tracing::warn!(
            "conflict on {}: kept {} B {} from {}, saved {} B {} from {} as {slot} by {}",
            info.of,
            info.winner_size,
            short(&info.winner_sha256),
            info.winner_origin,
            info.loser_size,
            short(&info.loser_sha256),
            info.loser_origin,
            self.own_writer()
        );
        if info.kept_smaller() {
            tracing::warn!(
                "conflict on {}: the live path keeps the SMALLER side ({} B < {} B); check {slot}",
                info.of,
                info.winner_size,
                info.loser_size
            );
        }
        out.conflicts.push(slot.clone());
        let label = (self.own_writer(), cause::CONFLICT_COPY);
        if let Some(mut ev) = self.local_change_as(&slot, false, Some(label))? {
            ev.conflict = Some(info);
            out.publish.push(ev);
        }
        Ok(())
    }

    /// Conflict copy from a file already on disk (no whole-file buffer).
    fn write_conflict_from(
        &mut self,
        name: &str,
        src: &Path,
        info: ConflictInfo,
        out: &mut Applied,
    ) -> io::Result<()> {
        if info.loser_sha256 == info.winner_sha256 {
            tracing::info!("conflict on {}: both sides identical, no copy", info.of);
            return Ok(());
        }
        let Some(slot) = self.fs.conflict_slot_sha(name, &info.loser_sha256)? else {
            tracing::info!(
                "conflict on {}: copy {name} already holds these bytes",
                info.of
            );
            return Ok(());
        };
        self.fs.write_atomic_from(&slot, src)?;
        tracing::warn!(
            "conflict on {}: kept {} B {} from {}, saved {} B {} from {} as {slot} by {}",
            info.of,
            info.winner_size,
            short(&info.winner_sha256),
            info.winner_origin,
            info.loser_size,
            short(&info.loser_sha256),
            info.loser_origin,
            self.own_writer()
        );
        if info.kept_smaller() {
            tracing::warn!(
                "conflict on {}: the live path keeps the SMALLER side ({} B < {} B); check {slot}",
                info.of,
                info.winner_size,
                info.loser_size
            );
        }
        out.conflicts.push(slot.clone());
        let label = (self.own_writer(), cause::CONFLICT_COPY);
        if let Some(mut ev) = self.local_change_as(&slot, false, Some(label))? {
            ev.conflict = Some(info);
            out.publish.push(ev);
        }
        Ok(())
    }

    /// A local path may have changed (watcher event). Always hashes the
    /// file. Returns the event to publish, if any.
    pub fn on_local(&mut self, rel: &str) -> io::Result<Option<NoteEvent>> {
        self.local_change(rel, false)
    }

    /// `trust_stat`: skip hashing when mtime+size match what was recorded
    /// (periodic rescans only; watcher events always hash, because two
    /// same-size saves inside the filesystem's mtime granularity look
    /// identical by stat alone).
    fn local_change(&mut self, rel: &str, trust_stat: bool) -> io::Result<Option<NoteEvent>> {
        self.local_change_as(rel, trust_stat, None)
    }

    /// `label`: fixed writer/cause (the agent's own conflict copies);
    /// `None` = [`AgentCore::classify`].
    fn local_change_as(
        &mut self,
        rel: &str,
        trust_stat: bool,
        label: Option<(String, &'static str)>,
    ) -> io::Result<Option<NoteEvent>> {
        if !is_synced_path(rel) || key::validate_rel(rel).is_err() {
            return Ok(None);
        }
        let entry = self.state.entries.get(rel).cloned();
        if trust_stat {
            if let (Some(e), Some(st)) = (&entry, self.fs.stat(rel)) {
                if !e.stamp.deleted && e.mtime_ms == Some(st.0) && e.size == Some(st.1) {
                    return Ok(None);
                }
            }
        }
        if crate::secret_sync::is_secret_path(rel) {
            let result = match self.fs.inspect(rel)? {
                Inspect::Present { .. } => {
                    let head = self
                        .fs
                        .abs(rel)
                        .ok()
                        .and_then(|abs| crate::secret_sync::file_head(&abs));
                    self.policy.check_secret(rel, head.as_deref(), true)
                }
                Inspect::Absent => self.policy.check_secret(rel, None, false),
                Inspect::Skipped(_) => Ok(()),
            };
            if !crate::secret_sync::allow(rel, result, "agent") {
                // Keep the local file. A later scan retries if the zone becomes
                // available or the content is replaced with ciphertext.
                return Ok(None);
            }
        }
        let prev = entry.as_ref().map(|e| &e.stamp);
        let prev_sha = prev.and_then(|s| (!s.deleted).then(|| s.sha256.clone()));
        let version = prev.map_or(1, |s| s.version + 1);
        match self.fs.inspect(rel)? {
            Inspect::Skipped(why) => {
                tracing::debug!("not syncing {rel}: {why}");
                Ok(None)
            }
            Inspect::Present {
                sha256,
                size,
                mtime_ms,
            } => {
                if prev_sha.as_deref() == Some(sha256.as_str()) {
                    // Content unchanged (touch, or our own write): refresh cache.
                    let s = prev.expect("prev").clone();
                    self.record(s);
                    if let Some(dir) = &self.claims_dir {
                        let _ = claims::take(dir, rel, Some(&sha256), now_ms());
                    }
                    return Ok(None);
                }
                let (writer, why) = match label {
                    Some(l) => l,
                    None => self.classify(rel, Some(&sha256), prev.is_some()),
                };
                // ts = file mtime (the edit time), so a first join compares
                // like rclone's "newer wins" instead of "whoever published
                // last". Only a tie-break after the version counter.
                let ts = if mtime_ms > 0 { mtime_ms } else { now_ms() };
                let ev = if size > self.inline_max {
                    NoteEvent::blob_put(
                        rel,
                        sha256,
                        size,
                        self.chunk_size,
                        &self.device,
                        version,
                        prev_sha,
                        ts,
                    )
                    .by(&writer, why)
                } else {
                    match self.fs.read(rel)? {
                        Disk::Present { bytes, .. } => {
                            NoteEvent::put(rel, bytes, &self.device, version, prev_sha, ts)
                                .by(&writer, why)
                        }
                        _ => return Ok(None),
                    }
                };
                self.record(ev.stamp.clone());
                Ok(Some(ev))
            }
            Inspect::Absent => match prev {
                Some(s) if !s.deleted => {
                    let (writer, why) = match label {
                        Some(l) => l,
                        None => self.classify(rel, None, true),
                    };
                    let ev = NoteEvent::delete(rel, &self.device, version, prev_sha, now_ms())
                        .by(&writer, why);
                    self.record(ev.stamp.clone());
                    Ok(Some(ev))
                }
                _ => Ok(None),
            },
        }
    }

    /// Process a set of possibly-changed local paths with the mass-delete
    /// guard: if more than `max_delete` tracked notes vanished at once (an
    /// unmounted vault, a wrong path, a bulk `rm`), no tombstone is
    /// published and the notes stay tracked as live.
    pub fn local_batch(&mut self, paths: &BTreeSet<String>) -> io::Result<Batch> {
        self.batch(paths, false)
    }

    fn batch(&mut self, paths: &BTreeSet<String>, trust_stat: bool) -> io::Result<Batch> {
        let mut out = Batch::default();
        if !self.fs.root().is_dir() {
            tracing::error!(
                "vault root {} is missing; ignoring local changes",
                self.fs.root().display()
            );
            return Ok(out);
        }
        let vanished: Vec<String> = paths
            .iter()
            .filter(|p| {
                self.state.stamp(p).is_some_and(|s| !s.deleted)
                    && matches!(self.fs.inspect(p), Ok(Inspect::Absent))
            })
            .cloned()
            .collect();
        let refuse = vanished.len() > self.max_delete;
        if refuse {
            tracing::error!(
                "mass-delete guard: {} tracked notes vanished at once (max {}); not publishing deletes",
                vanished.len(),
                self.max_delete
            );
            out.refused_deletes = vanished.clone();
        }
        let vanished: HashSet<String> = vanished.into_iter().collect();
        for p in paths {
            if refuse && vanished.contains(p) {
                continue;
            }
            if let Some(ev) = self.local_change(p, trust_stat)? {
                out.publish.push(ev);
            }
        }
        Ok(out)
    }

    /// Full scan: every file on disk plus every tracked path.
    pub fn scan(&mut self) -> io::Result<Batch> {
        let files = self.fs.scan()?;
        let live_tracked = self
            .state
            .entries
            .values()
            .filter(|e| !e.stamp.deleted)
            .count();
        if files.len() < self.min_files && live_tracked >= self.min_files {
            tracing::error!(
                "vault {} has {} files (< MIN_FILES {}) but {} are tracked; refusing scan",
                self.fs.root().display(),
                files.len(),
                self.min_files,
                live_tracked
            );
            return Ok(Batch::default());
        }
        let mut all: BTreeSet<String> = files.into_iter().collect();
        all.extend(self.state.entries.keys().cloned());
        self.batch(&all, true)
    }

    /// Given the hub's stamps: paths to fetch, local states to republish,
    /// foreign-origin live states to safely relay, and skipped local > hub
    /// divergences.
    ///
    /// - Own states (`origin == self.device`) are republished when the hub
    ///   lacks them or holds an older state (except an own tombstone for a
    ///   path the hub never had).
    /// - Files that changed on disk since we recorded them are queued for
    ///   republish even when `state == hub` (P3), so external edits converge
    ///   in the same catch-up pass through [`Self::republish`] -> [`Self::on_local`].
    /// - Foreign-origin live states are safely relayed (P0) ONLY when the hub
    ///   already holds an older **live** version of the same path
    ///   (`h != None && !h.deleted && !e.stamp.deleted && e.stamp.beats(h)`).
    /// - Anti-resurrection invariant: foreign states with `h == None`,
    ///   `h.deleted`, or `e.stamp.deleted` are NEVER relayed; each such
    ///   skipped `local > hub` divergence is logged at WARN and recorded in
    ///   `plan.skipped` (P2).
    pub fn plan_catchup_full(&self, hub: &[Stamp]) -> CatchupPlan {
        let hub_map: BTreeMap<&str, &Stamp> = hub.iter().map(|s| (s.path.as_str(), s)).collect();
        let mut plan = CatchupPlan::default();
        for s in hub {
            if !is_synced_path(&s.path) {
                continue;
            }
            match self.state.stamp(&s.path) {
                None => plan.fetch.push(s.path.clone()),
                Some(mine) if s.beats(mine) => plan.fetch.push(s.path.clone()),
                _ => {}
            }
        }
        for (p, e) in &self.state.entries {
            // Paths tracked before a filter change (rclone conflict files)
            // are never sent again.
            if !is_synced_path(p) {
                continue;
            }
            let hub_has = hub_map.get(p.as_str()).copied();
            let hub_newer = hub_has.is_some_and(|h| h.beats(&e.stamp));
            if hub_newer {
                continue;
            }
            let hub_older = match hub_has {
                None => true,
                Some(h) => e.stamp.beats(h),
            };
            if self.changed_on_disk(p) {
                plan.republish.push(p.clone());
                continue;
            }
            if !hub_older {
                continue;
            }
            if e.stamp.origin != self.device {
                if let Some(h) = hub_has {
                    if !h.deleted && !e.stamp.deleted {
                        plan.relay.push(p.clone());
                        continue;
                    }
                }
                let reason = match (hub_has, e.stamp.deleted) {
                    (_, true) => "foreign-tombstone",
                    (None, false) => "hub-missing-foreign-origin",
                    (Some(h), false) if h.deleted => "hub-tombstone-foreign-origin",
                    _ => "foreign-origin",
                };
                tracing::warn!(
                    "catch-up: skipping divergence for {p} v{} from {} ({reason})",
                    e.stamp.version,
                    e.stamp.origin
                );
                plan.skipped.push(SkippedDivergence {
                    path: p.clone(),
                    origin: e.stamp.origin.clone(),
                    version: e.stamp.version,
                    reason,
                });
                continue;
            }
            if e.stamp.deleted && hub_has.is_none() {
                continue;
            }
            plan.republish.push(p.clone());
        }
        plan
    }

    /// Backwards-compatible wrapper returning `(fetch, republish)` (own and
    /// disk-changed states; foreign relays are in [`Self::plan_catchup_full`]).
    pub fn plan_catchup(&self, hub: &[Stamp]) -> (Vec<String>, Vec<String>) {
        let plan = self.plan_catchup_full(hub);
        (plan.fetch, plan.republish)
    }

    /// Does the disk differ from the state recorded for `rel` (cheap stat
    /// check; [`Self::republish`] confirms with the hash)?
    fn changed_on_disk(&self, rel: &str) -> bool {
        let Some(e) = self.state.entries.get(rel) else {
            return false;
        };
        match (self.fs.stat(rel), e.stamp.deleted) {
            (None, true) => false,
            (Some(_), true) | (None, false) => true,
            (Some((m, sz)), false) => match (e.mtime_ms, e.size) {
                (Some(rm), Some(rs)) => (rm, rs) != (m, sz),
                // No recorded stat: compare the hash.
                _ => !matches!(
                    self.fs.inspect(rel),
                    Ok(Inspect::Present { ref sha256, .. }) if *sha256 == e.stamp.sha256
                ),
            },
        }
    }

    /// Rebuild the event for our recorded state of `rel` (so the hub can
    /// store it). If the disk no longer matches, treat it as a local change.
    ///
    /// The resent event keeps the original writer (who made this state;
    /// `<device>/catchup` when an older build recorded none) and carries
    /// cause `catchup-republish`. Another device's unchanged state is never
    /// resent (returns `None`).
    pub fn republish(&mut self, rel: &str) -> io::Result<Option<NoteEvent>> {
        if !is_synced_path(rel) {
            return Ok(None);
        }
        let Some(mut st) = self.state.stamp(rel).cloned() else {
            return Ok(None);
        };
        if st.writer.is_none() {
            // Made by an older build that did not record writers.
            st.writer = Some(format!("{}/catchup", self.device));
        }
        st.cause = Some(cause::CATCHUP_REPUBLISH.to_string());
        let foreign = st.origin != self.device;
        match (self.fs.inspect(rel)?, st.deleted) {
            // Unchanged here and made elsewhere: not ours to resend.
            (Inspect::Absent, true) if foreign => Ok(None),
            (Inspect::Present { ref sha256, .. }, false) if foreign && *sha256 == st.sha256 => {
                Ok(None)
            }
            (Inspect::Absent, true) => Ok(Some(NoteEvent {
                format: crate::event::FORMAT_VERSION,
                stamp: st,
                content: None,
                conflict: None,
                blob: None,
                audience: None,
            })),
            (Inspect::Present { sha256, size, .. }, false) if sha256 == st.sha256 => {
                if size > self.inline_max {
                    Ok(Some(NoteEvent {
                        format: crate::event::FORMAT_VERSION,
                        stamp: st,
                        content: None,
                        conflict: None,
                        blob: Some(BlobInfo::new(size, self.chunk_size)),
                        audience: None,
                    }))
                } else {
                    let Disk::Present { bytes, .. } = self.fs.read(rel)? else {
                        return Ok(None);
                    };
                    Ok(Some(NoteEvent {
                        format: crate::event::FORMAT_VERSION,
                        stamp: st,
                        content: Some(bytes),
                        conflict: None,
                        blob: None,
                        audience: None,
                    }))
                }
            }
            (Inspect::Skipped(_), _) => Ok(None),
            _ => self.on_local(rel),
        }
    }

    /// Rebuild a foreign-origin live event for safe descendant relay (P0).
    ///
    /// Preserves the original `origin` and `writer` and sets
    /// `cause = "catchup-relay"`. Never relays tombstones (returns `Ok(None)`).
    /// If the file on disk no longer matches the recorded state, treats it as
    /// a local change via [`Self::on_local`].
    pub fn relay(&mut self, rel: &str) -> io::Result<Option<NoteEvent>> {
        if !is_synced_path(rel) {
            return Ok(None);
        }
        let Some(mut st) = self.state.stamp(rel).cloned() else {
            return Ok(None);
        };
        if st.deleted {
            return Ok(None);
        }
        if st.origin == self.device {
            return self.republish(rel);
        }
        st.cause = Some(cause::CATCHUP_RELAY.to_string());
        match self.fs.inspect(rel)? {
            Inspect::Present { sha256, size, .. } if sha256 == st.sha256 => {
                if size > self.inline_max {
                    Ok(Some(NoteEvent {
                        format: crate::event::FORMAT_VERSION,
                        stamp: st,
                        content: None,
                        conflict: None,
                        blob: Some(BlobInfo::new(size, self.chunk_size)),
                        audience: None,
                    }))
                } else {
                    let Disk::Present { bytes, .. } = self.fs.read(rel)? else {
                        return Ok(None);
                    };
                    Ok(Some(NoteEvent {
                        format: crate::event::FORMAT_VERSION,
                        stamp: st,
                        content: Some(bytes),
                        conflict: None,
                        blob: None,
                        audience: None,
                    }))
                }
            }
            Inspect::Skipped(_) => Ok(None),
            _ => self.on_local(rel),
        }
    }
}

/// A local > hub state skipped during catch-up (e.g. blocked by anti-resurrection).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SkippedDivergence {
    pub path: String,
    pub origin: String,
    pub version: u64,
    pub reason: &'static str,
}

/// Result of planning a catch-up pass against the hub's index.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct CatchupPlan {
    pub fetch: Vec<String>,
    pub republish: Vec<String>,
    pub relay: Vec<String>,
    pub skipped: Vec<SkippedDivergence>,
}

/// Tracks connected Zenoh router IDs so any newly connected or reconnected
/// router (`0 -> >0` or `2 -> 1 -> 2`) triggers a debounced catch-up.
#[derive(Debug, Default)]
pub struct RouterSetTracker {
    known: BTreeSet<String>,
}

/// Difference observed on one `link_tick` poll of connected router ZIDs.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RouterSetDiff {
    pub added: Vec<String>,
    pub all_lost: bool,
}

impl RouterSetTracker {
    pub fn new(initial: BTreeSet<String>) -> Self {
        Self { known: initial }
    }

    pub fn len(&self) -> usize {
        self.known.len()
    }

    pub fn is_empty(&self) -> bool {
        self.known.is_empty()
    }

    pub fn update(&mut self, current: BTreeSet<String>) -> RouterSetDiff {
        let added: Vec<String> = current.difference(&self.known).cloned().collect();
        let all_lost = current.is_empty() && !self.known.is_empty();
        self.known = current;
        RouterSetDiff { added, all_lost }
    }
}

fn decision_needs_bytes(d: &Decision) -> bool {
    matches!(
        d,
        Decision::Apply { .. }
            | Decision::KeepLocal {
                save_incoming_as: Some(_),
                ..
            }
    )
}

/// Watcher events that can change what is on disk. Access events (open,
/// read, close-without-write) are dropped: the agent's own reads and
/// directory scans produce them, and feeding them back would keep the
/// debounce from ever firing.
pub fn is_change(kind: &notify::EventKind) -> bool {
    !matches!(kind, notify::EventKind::Access(_))
}

/// Options for [`run`].
#[derive(Debug, Clone)]
pub struct AgentOpts {
    pub vault: PathBuf,
    pub device: String,
    pub state_dir: PathBuf,
    pub connect: Vec<String>,
    /// Empty keeps client mode. Non-empty opens a router that still dials
    /// `connect`.
    pub listen: Vec<String>,
    pub max_bytes: u64,
    pub max_delete: usize,
    pub min_files: usize,
    pub debounce: Duration,
    pub catchup_interval: Duration,
    pub rescan_interval: Duration,
    pub query_timeout: Duration,
    /// Program part of the writer label (`agent`).
    pub program: String,
    /// vault-rclone marker directory (`~/.local/share/vault-rclone`); `None`
    /// = no bisync on this host.
    pub bisync_marker_dir: Option<PathBuf>,
    /// Inline limit and chunking for large files.
    pub transfer: TransferOpts,
    /// Wait for the hub liveliness token before the first catch-up.
    pub hub_wait: Duration,
    /// After the hub token reappears, wait this long before catching up.
    pub catchup_debounce: Duration,
    /// When set, answer `vault/caps/<device>` for vault search. Running
    /// doorbell workers append `WorkerRuntime` nodes. Without this, those
    /// nodes are still served on their own when any worker started.
    pub caps: Option<crate::caps::VaultCapsIdentity>,
    /// Loopback llama-server base URL used by the caps probe.
    pub caps_llama_url: String,
    /// vault-searchd socket used by the caps probe.
    pub caps_search_socket: PathBuf,
    /// `LlamaSwitch` model env file read by the caps probe (`servesModel`).
    pub caps_model_env: Option<PathBuf>,
    /// `LlamaSwitch` allowlist read by the caps probe (`availableModel`).
    pub caps_allowlist: Option<PathBuf>,
    /// Local caps fragments (`--caps-dir`) appended to every caps reply.
    /// `None` reads none.
    pub caps_fragments: Option<crate::caps_fragments::FragmentDir>,
    /// Add AgentSyncStatus and SoftwareInventory to every caps reply.
    pub caps_status: bool,
    /// Loopback Qwen chat proxy probed for the software inventory.
    pub caps_proxy_url: String,
    /// Start the doorbell workers and the callback bridge from this host's
    /// doorbell config (`VAULT_DOORBELL_*`, `config.env`). The binary sets
    /// `true`. Tests set `false` so the host's config cannot leak into them.
    pub host_doorbell: bool,
    /// Optional Ontology/ directory for security policy. When `None`, loads
    /// from `<vault>/Ontology` if present.
    pub policy_dir: Option<PathBuf>,
}

/// The agent's network side: session, outgoing blob cache, chunk settings.
pub struct Link {
    pub session: zenoh::Session,
    pub cache: Arc<OutgoingCache>,
    pub transfer: TransferOpts,
    /// Partial downloads (`<state-dir>/partial`), outside the vault.
    pub partial_dir: PathBuf,
    /// This device (`from=` on every query).
    pub device: String,
    /// Vault root, so blob chunks are served from the file on disk.
    pub vault: PathBuf,
    /// Sync status: lastPublishAt.
    pub status: crate::sync_status::Tracker,
}

impl Link {
    /// Chunk source for a file published by `origin`: hub, then `origin`.
    fn source(&self, origin: &str) -> ZenohSource {
        ZenohSource::for_agent(self.session.clone(), &self.transfer, origin, &self.device)
    }

    /// Fetch and verify the bytes of blob reference `ev`; returns the full
    /// event.
    pub async fn fetch_blob(&self, ev: &NoteEvent) -> Result<NoteEvent, net::BoxError> {
        let f = self.fetch_blob_file(ev).await?;
        let bytes = std::fs::read(&f.path)?;
        let ev = ev.with_content(bytes)?;
        f.discard();
        Ok(ev)
    }

    /// Fetch and verify the blob at `ev` as a file on disk (not loaded).
    pub async fn fetch_blob_file(
        &self,
        ev: &NoteEvent,
    ) -> Result<blob::FetchedFile, net::BoxError> {
        fetch_blob_file_with(
            &self.source(&ev.stamp.origin),
            &self.partial_dir,
            &self.transfer,
            ev,
        )
        .await
    }
}

/// Wait (up to `wait`) until the hub stores the state of live blob
/// reference `ev`: its pull is in progress, and pulling from the hub
/// afterwards keeps a second copy off the sender's (often slow) link.
/// Returns `false` if the hub did not have it in time; the fetch then asks
/// the sending device too.
async fn wait_for_hub(
    session: &zenoh::Session,
    from: &str,
    ev: &NoteEvent,
    wait: Duration,
) -> bool {
    let t0 = std::time::Instant::now();
    loop {
        if let Ok(Some(stored)) =
            net::fetch_note(session, &ev.stamp.path, from, Duration::from_secs(3)).await
        {
            if stored.stamp.sha256 == ev.stamp.sha256 || stored.stamp.beats(&ev.stamp) {
                if t0.elapsed() > Duration::from_secs(1) {
                    tracing::info!(
                        "hub has {} after {} ms; fetching from the hub",
                        ev.stamp.path,
                        t0.elapsed().as_millis()
                    );
                }
                return true;
            }
        }
        if t0.elapsed() >= wait {
            tracing::info!(
                "hub has not stored {} after {} s; fetching from {} too",
                ev.stamp.path,
                wait.as_secs(),
                ev.stamp.origin
            );
            return false;
        }
        tokio::time::sleep(Duration::from_secs(1)).await;
    }
}

async fn fetch_blob_file_with(
    src: &ZenohSource,
    partial_dir: &Path,
    transfer: &TransferOpts,
    ev: &NoteEvent,
) -> Result<blob::FetchedFile, net::BoxError> {
    let info = ev.blob.ok_or("not a blob reference")?;
    let f = blob::fetch_file(src, partial_dir, &ev.stamp.sha256, &info, transfer).await?;
    tracing::info!(
        "fetched blob {} for {}: {} B, {} chunks in {} ms ({} resumed, {} retried), sha256 ok",
        short(&ev.stamp.sha256),
        ev.stamp.path,
        f.size,
        f.chunks,
        f.elapsed.as_millis(),
        f.resumed,
        f.retries
    );
    Ok(f)
}

async fn fetch_note_retry(
    session: &zenoh::Session,
    path: &str,
    from: &str,
    timeout: Duration,
    tries: u32,
) -> Result<Option<NoteEvent>, net::BoxError> {
    let mut last = None;
    for n in 1..=tries.max(1) {
        last = net::fetch_note(session, path, from, timeout).await?;
        if last.is_some() {
            return Ok(last);
        }
        if n < tries {
            tokio::time::sleep(Duration::from_millis(400)).await;
        }
    }
    Ok(last)
}

pub fn state_file(state_dir: &Path) -> PathBuf {
    state_dir.join("agent-state.json")
}

/// Shared handle for tests: lets a caller stop the agent loop.
pub type Shutdown = tokio::sync::watch::Receiver<bool>;

/// Publish events; content above the inline limit goes out as a blob
/// reference and stays in the outgoing cache for the hub to pull.
async fn publish_all(link: &Link, core: &AgentCore, evs: &[NoteEvent]) {
    for ev in evs {
        if !core.can_publish_secret(ev) {
            continue;
        }
        let t = &link.transfer;
        let abs = link.vault.join(&ev.stamp.path);
        let (wire, note) = if ev.is_blob_ref() {
            if abs.is_file() {
                link.cache
                    .insert_file(&ev.stamp.sha256, &abs, &ev.stamp.path);
            }
            let b = ev.blob.expect("blob ref");
            let note = format!(
                " as blob ({} B, {} chunks of {} B, sha256 {})",
                b.size,
                b.chunks,
                b.chunk_size,
                short(&ev.stamp.sha256)
            );
            (ev.clone(), note)
        } else if let Some(r) = ev.to_blob_ref(t.inline_max, t.chunk_size) {
            if abs.is_file() {
                link.cache
                    .insert_file(&ev.stamp.sha256, &abs, &ev.stamp.path);
            } else if let Some(bytes) = ev.content.clone() {
                link.cache
                    .insert_named(&ev.stamp.sha256, &ev.stamp.path, bytes);
            }
            let b = r.blob.expect("blob ref");
            let note = format!(
                " as blob ({} B, {} chunks of {} B, sha256 {})",
                b.size,
                b.chunks,
                b.chunk_size,
                short(&ev.stamp.sha256)
            );
            (r, note)
        } else {
            (ev.clone(), String::new())
        };
        let mut wire = wire;
        let aud = core.audience_for_local(&ev.stamp.path);
        if !core.policy.is_universal(&aud) {
            wire.audience = Some(aud.targets.into_iter().collect());
        }
        let t0 = std::time::Instant::now();
        match net::publish(&link.session, &wire).await {
            Ok(()) => {
                link.status.published(now_ms());
                tracing::info!("{}{note}", published_line(ev));
                if let Some(mut ack) = origin_ack(ev, t0.elapsed().as_millis() as u64) {
                    if core.hide_paths_for_event(ev, None) {
                        ack.path.clear();
                    }
                    publish_ack(&link.session, &link.device, &ev.stamp.sha256, &ack).await;
                }
            }
            Err(e) => tracing::warn!("publish {} failed: {e}", ev.stamp.path),
        }
    }
}

fn short(sha: &str) -> &str {
    &sha[..12.min(sha.len())]
}

/// `published <path> vN by <writer> (<cause>)[ (delete)]`
pub fn applied_line(ev: &NoteEvent) -> String {
    let s = &ev.stamp;
    format!(
        "applied {} v{} from {} by {} ({}){}",
        s.path,
        s.version,
        s.origin,
        s.writer_str(),
        s.cause_str(),
        if s.deleted { " (delete)" } else { "" }
    )
}

pub fn published_line(ev: &NoteEvent) -> String {
    let s = &ev.stamp;
    format!(
        "published {} v{} by {} ({}){}",
        s.path,
        s.version,
        s.writer_str(),
        s.cause_str(),
        if s.deleted { " (delete)" } else { "" }
    )
}

/// Ack after a receiver has the incoming bytes on disk (Apply or Adopt).
fn incoming_ack(ev: &NoteEvent, a: &Applied, duration_ms: u64) -> Option<TransferAck> {
    if ev.stamp.deleted || ev.is_blob_ref() || ev.stamp.sha256.is_empty() {
        return None;
    }
    match &a.decision {
        Some(Decision::Apply { .. }) | Some(Decision::Adopt) => Some(TransferAck::ok(
            ev.stamp.path.clone(),
            ev.size(),
            duration_ms,
        )),
        _ => None,
    }
}

/// Origin (or republish) confirmation: this device just published a live file.
fn origin_ack(ev: &NoteEvent, duration_ms: u64) -> Option<TransferAck> {
    if ev.stamp.deleted || ev.stamp.sha256.is_empty() {
        return None;
    }
    Some(TransferAck::ok(
        ev.stamp.path.clone(),
        ev.size(),
        duration_ms,
    ))
}

async fn publish_ack(session: &zenoh::Session, device: &str, sha256: &str, ack: &TransferAck) {
    if let Err(e) = ack::publish(session, device, sha256, ack).await {
        tracing::warn!("ack {} failed: {e}", ack.path);
    }
}

async fn ack_incoming(
    link: &Link,
    core: &AgentCore,
    ev: &NoteEvent,
    a: &Applied,
    duration_ms: u64,
) {
    if let Some(mut ack) = incoming_ack(ev, a, duration_ms) {
        if core.hide_paths_for_event(ev, None) {
            ack.path.clear();
        }
        publish_ack(&link.session, &link.device, &ev.stamp.sha256, &ack).await;
    }
}

async fn ack_fail(
    link: &Link,
    core: &AgentCore,
    ev: &NoteEvent,
    duration_ms: u64,
    reason: impl std::fmt::Display,
) {
    if ev.stamp.sha256.is_empty() {
        return;
    }
    let bytes = ev.size();
    let path = if core.hide_paths_for_event(ev, None) {
        String::new()
    } else {
        ev.stamp.path.clone()
    };
    let ack = TransferAck::fail(path, bytes, duration_ms, reason.to_string());
    publish_ack(&link.session, &link.device, &ev.stamp.sha256, &ack).await;
}

/// Run one catch-up and return `(failure_count, retry_after)`.
async fn catch_up_or_schedule(
    core: &mut AgentCore,
    link: &Link,
    timeout: Duration,
    failures: u32,
    normal: Duration,
) -> (u32, Option<Duration>) {
    let t0 = std::time::Instant::now();
    match catch_up(core, link, timeout).await {
        Ok(true) => {
            for trigger in &core.on_caught_up {
                trigger.caught_up();
            }
            (0, None)
        }
        Ok(false) => {
            core.status.catch_up_failed(CatchUpError::NoHubAnswered);
            let n = failures + 1;
            let wait = catchup_backoff(n, normal);
            let why = if t0.elapsed() < Duration::from_millis(500) {
                "no hub answered the catch-up query (no route)"
            } else {
                "no hub answered the catch-up query"
            };
            tracing::warn!("{why}; retrying in {}s", wait.as_secs());
            (n, Some(wait))
        }
        Err(e) => {
            core.status.catch_up_failed_noted();
            let n = failures + 1;
            let wait = catchup_backoff(n, normal);
            tracing::warn!("catch-up failed: {e}; retrying in {}s", wait.as_secs());
            (n, Some(wait))
        }
    }
}

async fn history_ancestors(
    session: &zenoh::Session,
    path: &str,
    incoming_sha: &str,
    from: &str,
    timeout: Duration,
) -> Vec<String> {
    let Ok(Some(h)) = net::fetch_history(session, path, 50, from, timeout).await else {
        return Vec::new();
    };
    let mut out = Vec::new();
    for e in h.entries {
        if !e.sha256.is_empty() && e.sha256 != incoming_sha {
            out.push(e.sha256);
        }
        if let Some(p) = e.prev_sha256 {
            if p != incoming_sha && !p.is_empty() {
                out.push(p);
            }
        }
    }
    out.sort();
    out.dedup();
    out
}

/// One catch-up pass against the hub. Returns `false` if no hub answered.
pub async fn catch_up(
    core: &mut AgentCore,
    link: &Link,
    timeout: Duration,
) -> Result<bool, net::BoxError> {
    let t0 = std::time::Instant::now();
    let session = &link.session;
    core.status.catch_up_started();
    // Reasons for catchUpErrorReason, noted where each error starts.
    let st = core.status.clone();
    let unreadable = |e| {
        st.note_error(CatchUpError::ReplyUnreadable);
        e
    };
    let apply_failed = |e| {
        st.note_error(CatchUpError::ApplyFailed);
        e
    };
    // P3: lightweight stat-only scan before catch-up (skipped during initial
    // seeding so a fresh device fetches/adopts hub state before scanning).
    if !core.seeding {
        let pre = core.scan().map_err(apply_failed)?;
        if !pre.publish.is_empty() {
            tracing::info!(
                "pre-catch-up scan found {} local change(s)",
                pre.publish.len()
            );
            publish_all(link, core, &pre.publish).await;
            core.save_if_dirty().inspect_err(|_| {
                st.note_error(CatchUpError::StateNotSaved);
            })?;
        }
    }
    let Some(index) = net::fetch_index(session, &link.device, timeout)
        .await
        .map_err(unreadable)?
    else {
        return Ok(false);
    };
    // Check tracked non-deleted notes that are absent from the hub's filtered
    // index: distinguish offline narrowing (AccessStatus::Revoked -> remove
    // locally without global tombstone) from ordinary absence (Absence != deletion).
    {
        let hub_paths: HashSet<&str> = index.stamps.iter().map(|s| s.path.as_str()).collect();
        let missing_local: Vec<(String, String)> = core
            .state
            .entries
            .iter()
            .filter(|(p, e)| !e.stamp.deleted && !hub_paths.contains(p.as_str()))
            .map(|(p, e)| (p.clone(), e.stamp.sha256.clone()))
            .collect();
        for (p, local_sha) in missing_local {
            if let Ok(Some(AccessStatus::Revoked)) =
                net::fetch_access(session, &p, &link.device, &local_sha, timeout).await
            {
                if core.revoke_local(&p).map_err(apply_failed)? {
                    tracing::info!(
                        "catch-up: removed local {p} (access revoked while offline for {})",
                        link.device
                    );
                }
            }
        }
    }
    let plan = core.plan_catchup_full(&index.stamps);
    let mut fetch = plan.fetch;
    let republish = plan.republish;
    let relay = plan.relay;
    let skipped_divergence = plan.skipped.len();
    if skipped_divergence > 0 {
        tracing::warn!("catch-up: {skipped_divergence} local > hub divergence(s) skipped");
    }
    // Fetch policy TTL files first so newly synced security rules apply before
    // other notes in the same catch-up pass.
    fetch.sort_by_key(|p| !policy::is_policy_path(p));
    let (mut applied, mut conflicts, mut fetched, mut failed) = (0usize, 0usize, 0usize, 0usize);
    for (done, p) in fetch.iter().enumerate() {
        core.status.catch_up_progress(done, fetch.len());
        let started = std::time::Instant::now();
        match fetch_note_retry(session, p, &link.device, timeout, ITEM_RETRIES)
            .await
            .map_err(unreadable)?
        {
            Some(ev) => {
                if ev.is_blob_ref() && core.needs_bytes(&ev) {
                    let mut got = None;
                    let mut last_err: Option<String> = None;
                    for n in 1..=ITEM_RETRIES {
                        match link.fetch_blob_file(&ev).await {
                            Ok(f) => {
                                got = Some(f);
                                break;
                            }
                            Err(e) => {
                                last_err = Some(e.to_string());
                                if n < ITEM_RETRIES {
                                    tokio::time::sleep(Duration::from_millis(400)).await;
                                }
                            }
                        }
                    }
                    match got {
                        Some(f) => {
                            let ancestors = history_ancestors(
                                session,
                                p,
                                &ev.stamp.sha256,
                                &link.device,
                                timeout,
                            )
                            .await;
                            let a = core
                                .on_incoming_with(&ev, Some(&f.path), &ancestors)
                                .map_err(apply_failed)?;
                            f.discard();
                            if a.changed {
                                tracing::info!("catch-up: {}", applied_line(&ev));
                            }
                            applied += usize::from(a.changed);
                            conflicts += a.conflicts.len();
                            fetched += 1;
                            ack_incoming(link, core, &ev, &a, started.elapsed().as_millis() as u64)
                                .await;
                            publish_all(link, core, &a.publish).await;
                            continue;
                        }
                        None => {
                            let e = last_err.unwrap_or_else(|| "not fetched".into());
                            tracing::warn!(
                                "catch-up: blob for {p} not fetched: {e}; next pass retries"
                            );
                            ack_fail(link, core, &ev, started.elapsed().as_millis() as u64, e)
                                .await;
                            failed += 1;
                            continue;
                        }
                    }
                }
                let ancestors =
                    history_ancestors(session, p, &ev.stamp.sha256, &link.device, timeout).await;
                let a = core
                    .on_incoming_with(&ev, None, &ancestors)
                    .map_err(apply_failed)?;
                if a.changed {
                    tracing::info!("catch-up: {}", applied_line(&ev));
                    if policy::is_policy_path(&ev.stamp.path) {
                        core.reload_policy();
                        let _ = core.prune_unauthorized();
                    }
                }
                applied += usize::from(a.changed);
                conflicts += a.conflicts.len();
                fetched += 1;
                ack_incoming(link, core, &ev, &a, started.elapsed().as_millis() as u64).await;
                publish_all(link, core, &a.publish).await;
            }
            None => {
                tracing::warn!("catch-up: hub listed {p} but returned nothing");
                failed += 1;
            }
        }
    }
    let mut out = Vec::new();
    for p in &republish {
        if let Some(ev) = core.republish(p)? {
            out.push(ev);
        }
    }
    let repub_count = out.len();
    let mut relayed = 0usize;
    for p in &relay {
        if let Some(ev) = core.relay(p)? {
            out.push(ev);
            relayed += 1;
        }
    }
    publish_all(link, core, &out).await;
    core.save_if_dirty().inspect_err(|_| {
        st.note_error(CatchUpError::StateNotSaved);
    })?;
    core.status
        .set_skipped_divergence(skipped_divergence as u64);
    core.status.catch_up_finished(failed, now_ms());
    core.status.set_counts(&core.state);
    tracing::info!(
        "{} (hub {}, applied {}, conflicts {}, republished {}, relayed {}, skipped_divergence {})",
        catchup_summary(index.stamps.len(), fetched, failed, t0.elapsed()),
        index.hub,
        applied,
        conflicts,
        repub_count,
        relayed,
        skipped_divergence
    );
    Ok(true)
}

/// Writes a new doorbell result note through the same claim path as
/// `vault-events write --as <worker>`. Refuses an existing path.
struct AgentNoteWriter {
    vault: PathBuf,
    claims: PathBuf,
    max_bytes: u64,
}

impl vault_doorbell::NoteWriter for AgentNoteWriter {
    fn write_new(&self, rel: &str, bytes: &[u8], writer: &str) -> Result<(), String> {
        if !is_result_note(rel) || !is_synced_path(rel) {
            return Err("result path is not a result note".into());
        }
        if !claims::valid_writer_name(writer) {
            return Err("writer name is not allowed".into());
        }
        if bytes.len() as u64 > self.max_bytes {
            return Err("result note is too large".into());
        }
        let fs = VaultFs::new(&self.vault, self.max_bytes);
        let abs = fs.abs(rel).map_err(|e| e.to_string())?;
        match std::fs::symlink_metadata(&abs) {
            Ok(_) => return Err("result note already exists".into()),
            Err(err) if err.kind() == io::ErrorKind::NotFound => {}
            Err(err) => return Err(format!("could not write the result note: {err}")),
        }
        let sha = sha256_hex(bytes);
        claims::put(
            &self.claims,
            &claims::Claim {
                path: rel.to_string(),
                sha256: sha.clone(),
                writer: writer.to_string(),
                ts_ms: now_ms(),
            },
        )
        .map_err(|err| format!("could not record the writer claim: {err}"))?;
        if let Err(err) = fs.write_atomic(rel, bytes) {
            let _ = claims::take(&self.claims, rel, Some(&sha), u64::MAX);
            return Err(format!("could not write the result note: {err}"));
        }
        Ok(())
    }

    fn read(&self, rel: &str) -> Option<Vec<u8>> {
        match VaultFs::new(&self.vault, self.max_bytes).read(rel).ok()? {
            Disk::Present { bytes, .. } => Some(bytes),
            _ => None,
        }
    }

    fn exists(&self, rel: &str) -> bool {
        VaultFs::new(&self.vault, self.max_bytes)
            .abs(rel)
            .map(|abs| std::fs::symlink_metadata(abs).is_ok())
            .unwrap_or(false)
    }

    fn list_md(&self, dir: &str) -> Vec<String> {
        let Ok(abs) = VaultFs::new(&self.vault, self.max_bytes).abs(dir) else {
            return Vec::new();
        };
        let mut out = Vec::new();
        vault_doorbell::walk_md(&abs, dir, &mut out, 0);
        out.retain(|rel| is_synced_path(rel));
        out.sort();
        out
    }

    fn modified(&self, rel: &str) -> Option<std::time::SystemTime> {
        let abs = VaultFs::new(&self.vault, self.max_bytes).abs(rel).ok()?;
        std::fs::symlink_metadata(abs).ok()?.modified().ok()
    }

    /// Rewrite this worker's own InProgress claim (Vaultgram), through the
    /// same claim path as `write_new`.
    fn replace_own(&self, rel: &str, bytes: &[u8], writer: &str) -> Result<(), String> {
        if !is_result_note(rel) || !is_synced_path(rel) {
            return Err("result path is not a result note".into());
        }
        if !claims::valid_writer_name(writer) {
            return Err("writer name is not allowed".into());
        }
        if bytes.len() as u64 > self.max_bytes {
            return Err("result note is too large".into());
        }
        let fs = VaultFs::new(&self.vault, self.max_bytes);
        let current = match fs.read(rel) {
            Ok(Disk::Present { bytes, .. }) => bytes,
            _ => return Err("result note is missing".into()),
        };
        let text = String::from_utf8_lossy(&current);
        if !vault_doorbell::owned_in_progress(&text, writer) {
            return Err("result note is not this worker's InProgress claim".into());
        }
        let sha = sha256_hex(bytes);
        claims::put(
            &self.claims,
            &claims::Claim {
                path: rel.to_string(),
                sha256: sha.clone(),
                writer: writer.to_string(),
                ts_ms: now_ms(),
            },
        )
        .map_err(|err| format!("could not record the writer claim: {err}"))?;
        if let Err(err) = fs.write_atomic(rel, bytes) {
            let _ = claims::take(&self.claims, rel, Some(&sha), u64::MAX);
            return Err(format!("could not write the result note: {err}"));
        }
        Ok(())
    }

    fn can_scan(&self) -> bool {
        true
    }
}

/// `Agents/Results/YYYY-MM/<id>.md`
fn is_result_note(rel: &str) -> bool {
    let mut parts = rel.split('/');
    if parts.next() != Some("Agents") || parts.next() != Some("Results") {
        return false;
    }
    let Some(month) = parts.next() else {
        return false;
    };
    let Some(name) = parts.next() else {
        return false;
    };
    if parts.next().is_some() || !name.ends_with(".md") || name == ".md" {
        return false;
    }
    let Some((year, mon)) = month.split_once('-') else {
        return false;
    };
    year.len() == 4
        && year.bytes().all(|b| b.is_ascii_digit())
        && matches!(
            mon,
            "01" | "02" | "03" | "04" | "05" | "06" | "07" | "08" | "09" | "10" | "11" | "12"
        )
}

/// Vaultgram without Zenoh messaging: run the doorbell workers from
/// `~/.config/vault-doorbell/config.env` on an isolated local session
/// (no router, no hub, no multicast) and scan the vault tree for request
/// notes. Files arrive and leave by whatever else syncs the folder (rclone
/// bisync, Drive, a manual copy). Result notes are written through the same
/// named-writer path; no agent is running, so the claim files are only
/// bookkeeping. Runs until SIGINT or SIGTERM.
pub async fn run_notes_only(
    vault: PathBuf,
    state_dir: PathBuf,
    max_bytes: u64,
) -> Result<(), net::BoxError> {
    let vault = vault
        .canonicalize()
        .map_err(|e| io::Error::other(format!("vault {}: {e}", vault.display())))?;
    std::fs::create_dir_all(&state_dir)?;
    let session = zenoh::open(vault_common::session::isolated_config()?).await?;
    let writer: vault_doorbell::SharedWriter = Arc::new(AgentNoteWriter {
        vault: vault.clone(),
        claims: claims::claims_dir(&state_dir),
        max_bytes,
    });
    let handles = match vault_doorbell::start(&session, writer, &net::doorbell_build()).await? {
        Some(handles) => handles,
        None => {
            return Err("the doorbell module is off (VAULT_DOORBELL_ENABLE=1 is not set)".into())
        }
    };
    // The folder is whatever it is; there is no hub to catch up from.
    for h in &handles {
        h.caught_up();
    }
    tracing::info!(
        "vaultgram notes-only: {} worker(s) scanning {} (no Zenoh messaging)",
        handles.len(),
        vault.display()
    );
    let mut term = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())?;
    tokio::select! {
        _ = tokio::signal::ctrl_c() => {}
        _ = term.recv() => {}
    }
    drop(handles);
    session.close().await?;
    Ok(())
}

/// Empty listen stays a client. A listen list opens a router that still dials.
fn session_config(listen: &[String], connect: &[String]) -> Result<zenoh::Config, net::BoxError> {
    if listen.is_empty() {
        net::client_config(connect)
    } else {
        net::router_config(listen, connect)
    }
}

/// Run the agent until `shutdown` flips to `true` (or forever).
pub async fn run(opts: AgentOpts, mut shutdown: Option<Shutdown>) -> Result<(), net::BoxError> {
    let vault = opts
        .vault
        .canonicalize()
        .map_err(|e| io::Error::other(format!("vault {}: {e}", opts.vault.display())))?;
    let sf = state_file(&opts.state_dir);
    let state = AgentState::load_or_new(&sf, &opts.device, &vault)?;
    let mut core = AgentCore::new(
        VaultFs::new(&vault, opts.max_bytes),
        &opts.device,
        state,
        Some(sf),
    );
    core.max_delete = opts.max_delete;
    core.min_files = opts.min_files;
    core.program = opts.program.clone();
    core.claims_dir = Some(claims::claims_dir(&opts.state_dir));
    core.inline_max = opts.transfer.inline_max;
    core.chunk_size = opts.transfer.chunk_size;
    core.seeding = core.state.entries.is_empty();
    core.policy_dir = opts.policy_dir.clone();
    core.reload_policy();
    let shared_policy = Arc::new(std::sync::RwLock::new(core.policy.clone()));
    if let Some(dir) = opts.bisync_marker_dir.clone() {
        tracing::info!("bisync marker dir {}", dir.display());
        core.bisync_active = Box::new(move || {
            vault_rclone::marker::activity(&dir, BISYNC_WINDOW_MS, now_ms()).is_active()
        });
    }

    let session = loop {
        let config = session_config(&opts.listen, &opts.connect)?;
        match zenoh::open(config).await {
            Ok(s) => break s,
            Err(e) => {
                tracing::warn!("cannot reach hub {:?}: {e}; retrying in 10s", opts.connect);
                tokio::time::sleep(Duration::from_secs(10)).await;
            }
        }
    };
    tracing::info!(
        "agent {} on {} role {} listen {:?} connect {:?}; files > {} B travel as blobs ({} B chunks)",
        opts.device,
        vault.display(),
        if opts.listen.is_empty() {
            "client"
        } else {
            "router"
        },
        opts.listen,
        opts.connect,
        opts.transfer.inline_max,
        opts.transfer.chunk_size
    );
    let link = Link {
        session: session.clone(),
        cache: Arc::new(OutgoingCache::default()),
        transfer: opts.transfer.clone(),
        partial_dir: opts.state_dir.join("partial"),
        device: opts.device.clone(),
        vault: vault.clone(),
        status: core.status.clone(),
    };
    // Online: `vault/presence/<device>` token + build info.
    let _presence =
        match presence::announce(&session, presence::this_build(&opts.device, "agent")).await {
            Ok(p) => Some(p),
            Err(e) => {
                tracing::warn!("presence token not declared: {e}");
                None
            }
        };
    // Doorbell workers share this session. Disabled unless the host config
    // sets VAULT_DOORBELL_ENABLE=1. A doorbell failure must not stop sync.
    // Result notes are claimed as the worker id, then written into the vault.
    // Workers start before caps so only a worker that actually started
    // contributes a WorkerRuntime node.
    let doorbell_writer: vault_doorbell::SharedWriter = Arc::new(AgentNoteWriter {
        vault: vault.clone(),
        claims: claims::claims_dir(&opts.state_dir),
        max_bytes: opts.max_bytes,
    });
    let _doorbell = if !opts.host_doorbell {
        None
    } else {
        match vault_doorbell::start(&session, doorbell_writer, &net::doorbell_build()).await {
            Ok(handle) => handle,
            Err(e) => {
                tracing::warn!("doorbell module not started: {e}");
                None
            }
        }
    };
    // Vaultgram: each catch-up wakes the workers' request-note scan.
    if let Some(handles) = &_doorbell {
        core.on_caught_up = handles.iter().map(|h| h.note_trigger()).collect();
    }
    let runtime_nodes: Vec<serde_json::Value> = _doorbell
        .as_ref()
        .map(|handles| {
            handles
                .iter()
                .filter_map(|handle| handle.runtime().cloned())
                .collect()
        })
        .unwrap_or_default();
    let has_runtime = !runtime_nodes.is_empty();
    let zenoh = crate::zenoh_caps::for_agent(&opts.device, &opts.listen, &opts.connect);
    // AgentSyncStatus plus SoftwareInventory on every caps reply.
    let status_src = (opts.caps_status && crate::caps::device_id_ok(&opts.device)).then(|| {
        crate::sync_status::StatusSource {
            device: opts.device.clone(),
            tracker: core.status.clone(),
            software: crate::sync_status::SoftwareProbe {
                llama_url: opts.caps_llama_url.clone(),
                search_socket: opts.caps_search_socket.clone(),
                proxy_url: opts.caps_proxy_url.clone(),
                expect_search_stack: opts.caps.is_some(),
                timeout: Duration::from_secs(1),
                started_ms: core.status.started_ms(),
            },
        }
    });
    let _caps = if let Some(identity) = &opts.caps {
        let probe = crate::caps::CapsProbe {
            llama_url: opts.caps_llama_url.clone(),
            search_socket: opts.caps_search_socket.clone(),
            timeout: Duration::from_secs(2),
            model_env: opts.caps_model_env.clone(),
            allowlist: opts.caps_allowlist.clone(),
        };
        match crate::caps::serve(
            &session,
            identity.clone(),
            probe,
            runtime_nodes,
            zenoh.clone(),
            opts.caps_fragments.clone(),
            status_src.clone(),
        )
        .await
        {
            Ok(guard) => Some(guard),
            Err(e) => {
                tracing::warn!("caps queryable not declared: {e}");
                None
            }
        }
    } else if has_runtime {
        match crate::caps::serve_runtime(
            &session,
            &opts.device,
            runtime_nodes,
            zenoh.clone(),
            opts.caps_fragments.clone(),
            status_src.clone(),
        )
        .await
        {
            Ok(guard) => Some(guard),
            Err(e) => {
                tracing::warn!("caps queryable not declared: {e}");
                None
            }
        }
    } else {
        match crate::caps::serve_zenoh(
            &session,
            zenoh,
            opts.caps_fragments.clone(),
            status_src.clone(),
        )
        .await
        {
            Ok(guard) => Some(guard),
            Err(e) => {
                tracing::warn!("caps queryable not declared: {e}");
                None
            }
        }
    };
    // Callback bridge: VAULT_DOORBELL_BRIDGE=1. A lock keeps only one of
    // the hub or this agent running it. A failure must not stop sync.
    let _doorbell_bridge = if !opts.host_doorbell {
        None
    } else {
        match vault_doorbell::start_bridge(&session).await {
            Ok(handle) => handle,
            Err(e) => {
                tracing::warn!("doorbell callback bridge not started: {e}");
                None
            }
        }
    };
    // Our outgoing cache answers chunk queries on its own task, so a long
    // catch-up or fetch in the loop below never stalls a puller.
    let blob_server = {
        let (cache, names, auth_names) =
            (link.cache.clone(), link.cache.clone(), link.cache.clone());
        let auth_policy = shared_policy.clone();
        let auth_vault = vault.clone();
        blob::serve_with_auth(
            &session,
            blob::Role::Agent(opts.device.clone()),
            move |sha, i, cs| cache.chunk_sized(sha, i, cs),
            move |sha| {
                let n = names.name(&sha);
                async move { n }
            },
            move |requester, sha| {
                let auth_names = auth_names.clone();
                let auth_policy = auth_policy.clone();
                let auth_vault = auth_vault.clone();
                async move {
                    if let Some(rel) = auth_names.name(&sha) {
                        if crate::secret_sync::is_secret_path(&rel) {
                            let pol = auth_policy.read().expect("agent policy lock").clone();
                            let head = auth_names.head(&sha);
                            if !crate::secret_sync::allow(
                                &rel,
                                pol.check_secret(&rel, head.as_deref(), true),
                                "agent blob",
                            ) {
                                return false;
                            }
                            if requester == "hub" {
                                return true;
                            }
                            let aud = pol.effective_audience(&rel, head.as_deref());
                            return pol.is_device_allowed(&requester, &aud);
                        }
                    }
                    if requester == "hub" {
                        return true;
                    }
                    let Some(rel) = auth_names.name(&sha) else {
                        return false;
                    };
                    let pol = auth_policy.read().expect("agent policy lock").clone();
                    let head = policy::is_markdown_path(&rel)
                        .then(|| policy::read_file_head(&auth_vault.join(&rel)).ok())
                        .flatten();
                    let aud = pol.effective_audience(&rel, head.as_deref());
                    pol.is_device_allowed(&requester, &aud)
                }
            },
        )
        .await?
    };
    // Finished blob fetches: (path+sha, verified part file if fetched).
    let (fetched_tx, mut fetched_rx) = mpsc::unbounded_channel::<(
        String,
        Option<(NoteEvent, blob::FetchedFile)>,
        std::time::Instant,
    )>();
    let mut fetching: HashSet<String> = HashSet::new();

    let sub = session
        .declare_subscriber(key::NOTES_WILDCARD)
        .allowed_origin(zenoh::sample::Locality::Remote)
        .await?;

    // Watcher -> channel of absolute paths.
    let (tx, mut rx) = mpsc::unbounded_channel::<PathBuf>();
    let mut watcher = notify::recommended_watcher(move |res: notify::Result<notify::Event>| {
        if let Ok(ev) = res {
            if !is_change(&ev.kind) {
                return;
            }
            for p in ev.paths {
                let _ = tx.send(p);
            }
        }
    })?;
    watcher.watch(&vault, RecursiveMode::Recursive)?;

    // Watch the hub liveliness token (history so a token already up is seen).
    let hub_sub = session
        .liveliness()
        .declare_subscriber(presence::HUB_PRESENCE_KEY)
        .history(true)
        .await?;
    let mut hub_online = false;
    if opts.hub_wait > Duration::ZERO {
        let deadline = tokio::time::Instant::now() + opts.hub_wait;
        while !hub_online {
            let left = deadline.saturating_duration_since(tokio::time::Instant::now());
            if left.is_zero() {
                break;
            }
            match tokio::time::timeout(left, hub_sub.recv_async()).await {
                Ok(Ok(s)) if s.kind() == zenoh::sample::SampleKind::Put => {
                    hub_online = true;
                }
                Ok(Ok(_)) => {}
                Ok(Err(_)) | Err(_) => break,
            }
        }
    }
    if hub_online {
        tracing::info!("hub is online; catching up");
    } else {
        tracing::warn!(
            "hub token not seen after {} s; trying catch-up anyway",
            opts.hub_wait.as_secs()
        );
    }
    // Remote first, then local: incoming changes are applied (with conflict
    // copies) before offline local edits are published.
    let (mut catchup_failures, retry_wait) = catch_up_or_schedule(
        &mut core,
        &link,
        opts.query_timeout,
        0,
        opts.catchup_interval,
    )
    .await;
    *shared_policy.write().expect("agent policy lock") = core.policy.clone();
    let b = core.scan()?;
    core.seeding = false;
    publish_all(&link, &core, &b.publish).await;
    core.save_if_dirty()?;
    core.status.set_counts(&core.state);
    tracing::info!("initial scan: published {}", b.publish.len());

    let mut pending: BTreeSet<String> = BTreeSet::new();
    let mut catchup_tick = tokio::time::interval(opts.catchup_interval);
    catchup_tick.tick().await;
    let mut rescan_tick = tokio::time::interval(opts.rescan_interval);
    rescan_tick.tick().await;
    let mut link_tick = tokio::time::interval(Duration::from_secs(5));
    tracing::debug!("listing connected routers");
    let mut router_tracker = RouterSetTracker::new(net::router_zids(&session).await);
    tracing::debug!(
        "entering event loop ({} router links)",
        router_tracker.len()
    );
    let mut retry_at = retry_wait.map(|d| tokio::time::Instant::now() + d);
    let mut debounce_hub_at: Option<tokio::time::Instant> = None;

    loop {
        let debounce = tokio::time::sleep(opts.debounce);
        tokio::pin!(debounce);
        tokio::select! {
            s = sub.recv_async() => {
                let Ok(sample) = s else { break };
                let k = sample.key_expr().as_str().to_string();
                let bytes = sample.payload().to_bytes();
                match NoteEvent::decode(&bytes, Some(&k)) {
                    Ok(ev)
                        if crate::secret_sync::is_secret_path(&ev.stamp.path)
                            && core.audience_for_event(&ev, None).targets.is_empty() => {}
                    Ok(ev) if ev.is_blob_ref() && !core.is_event_allowed(&ev, None) => {
                        if let Ok(true) = core.revoke_local(&ev.stamp.path) {
                            tracing::info!(
                                "narrowed: removed local {} (no longer in audience for {})",
                                ev.stamp.path,
                                core.device
                            );
                        }
                    }
                    Ok(ev) if ev.is_blob_ref() && core.needs_bytes(&ev) => {
                        let id = format!("{}\n{}", ev.stamp.path, ev.stamp.sha256);
                        if fetching.insert(id.clone()) {
                            let b = ev.blob.expect("blob ref");
                            tracing::info!(
                                "fetching blob {} for {} v{} from {}: {} B in {} chunks",
                                short(&ev.stamp.sha256), ev.stamp.path, ev.stamp.version,
                                ev.stamp.origin, b.size, b.chunks
                            );
                            let (src, dir, t, tx) = (link.source(&ev.stamp.origin), link.partial_dir.clone(), link.transfer.clone(), fetched_tx.clone());
                            let (session, device) = (session.clone(), link.device.clone());
                            let link_session = link.session.clone();
                            let link_device = link.device.clone();
                            let t0 = std::time::Instant::now();
                            tokio::spawn(async move {
                                wait_for_hub(&session, &device, &ev, t.hub_wait).await;
                                let r = match fetch_blob_file_with(&src, &dir, &t, &ev).await {
                                    Ok(f) => Some((ev, f)),
                                    Err(e) => {
                                        tracing::warn!("blob for {} not fetched: {e}; catch-up retries", ev.stamp.path);
                                        let ack = TransferAck::fail(
                                            ev.stamp.path.clone(),
                                            ev.size(),
                                            t0.elapsed().as_millis() as u64,
                                            e.to_string(),
                                        );
                                        publish_ack(&link_session, &link_device, &ev.stamp.sha256, &ack).await;
                                        None
                                    }
                                };
                                let _ = tx.send((id, r, t0));
                            });
                        }
                    }
                    Ok(ev) => {
                        let t0 = std::time::Instant::now();
                        let ancestors = history_ancestors(
                            &session,
                            &ev.stamp.path,
                            &ev.stamp.sha256,
                            &link.device,
                            opts.query_timeout,
                        )
                        .await;
                        match core.on_incoming_with(&ev, None, &ancestors) {
                            Ok(a) => {
                                if a.changed {
                                    core.status.applied(now_ms());
                                    tracing::info!("{}", applied_line(&ev));
                                    if policy::is_policy_path(&ev.stamp.path) {
                                        core.reload_policy();
                                        *shared_policy.write().expect("agent policy lock") =
                                            core.policy.clone();
                                        let _ = core.prune_unauthorized();
                                    }
                                }
                                ack_incoming(&link, &core, &ev, &a, t0.elapsed().as_millis() as u64).await;
                                publish_all(&link, &core, &a.publish).await;
                            }
                            Err(e) => {
                                tracing::error!("apply {} failed: {e}", ev.stamp.path);
                                ack_fail(&link, &core, &ev, t0.elapsed().as_millis() as u64, &e).await;
                            }
                        }
                    },
                    Err(e) => tracing::warn!("dropping bad event on {k}: {e}"),
                }
                core.save_if_dirty()?;
            }
            Some((id, done, t0)) = fetched_rx.recv() => {
                fetching.remove(&id);
                if let Some((ev, f)) = done {
                    let ancestors = history_ancestors(
                        &session,
                        &ev.stamp.path,
                        &ev.stamp.sha256,
                        &link.device,
                        opts.query_timeout,
                    )
                    .await;
                    match core.on_incoming_with(&ev, Some(&f.path), &ancestors) {
                        Ok(a) => {
                            if a.changed {
                                core.status.applied(now_ms());
                                tracing::info!("{}", applied_line(&ev));
                            }
                            ack_incoming(&link, &core, &ev, &a, t0.elapsed().as_millis() as u64).await;
                            publish_all(&link, &core, &a.publish).await;
                        }
                        Err(e) => {
                            tracing::error!("apply {} failed: {e}", ev.stamp.path);
                            ack_fail(&link, &core, &ev, t0.elapsed().as_millis() as u64, &e).await;
                        }
                    }
                    f.discard();
                    core.save_if_dirty()?;
                }
            }
            Some(p) = rx.recv() => {
                tracing::trace!("watch: {}", p.display());
                if let Ok(rel) = key::rel_from_fs(&vault, &p) {
                    // `may_contain_synced` also covers `.grok` / `.grok/skills`
                        // themselves, so moving or deleting them is seen.
                    if may_contain_synced(&rel) {
                        if p.is_dir() {
                            // Directory created / moved in: look at its files.
                            // The sub-scan sees paths relative to `p`, so
                            // re-check the full path against the allow-list.
                            if let Ok(files) = VaultFs::new(&p, opts.max_bytes).scan() {
                                for f in files {
                                    let full = format!("{rel}/{f}");
                                    if is_synced_path(&full) { pending.insert(full); }
                                }
                            }
                        }
                        // Directory removed / moved out: tracked children.
                        let prefix = format!("{rel}/");
                        for k in core.state.entries.keys() {
                            if k.starts_with(&prefix) { pending.insert(k.clone()); }
                        }
                        pending.insert(rel);
                    }
                }
            }
            _ = &mut debounce, if !pending.is_empty() => {
                let batch = std::mem::take(&mut pending);
                let b = core.local_batch(&batch)?;
                publish_all(&link, &core, &b.publish).await;
                core.save_if_dirty()?;
            }
            _ = catchup_tick.tick() => {
                let (f, w) = catch_up_or_schedule(
                    &mut core,
                    &link,
                    opts.query_timeout,
                    catchup_failures,
                    opts.catchup_interval,
                )
                .await;
                catchup_failures = f;
                retry_at = w.map(|d| tokio::time::Instant::now() + d);
            }
            _ = rescan_tick.tick() => {
                let b = core.scan()?;
                if !b.publish.is_empty() {
                    tracing::info!("rescan found {} unpublished local changes", b.publish.len());
                }
                publish_all(&link, &core, &b.publish).await;
                core.save_if_dirty()?;
            }
            _ = link_tick.tick() => {
                let current = net::router_zids(&session).await;
                let diff = router_tracker.update(current);
                if !diff.added.is_empty() {
                    tracing::info!(
                        "router link up ({} added, {} total); scheduling catch-up in {}s",
                        diff.added.len(),
                        router_tracker.len(),
                        opts.catchup_debounce.as_secs()
                    );
                    debounce_hub_at = Some(tokio::time::Instant::now() + opts.catchup_debounce);
                } else if diff.all_lost {
                    tracing::warn!("hub link down; local changes are kept and republished on reconnect");
                }
            }
            s = hub_sub.recv_async() => {
                let Ok(sample) = s else { continue };
                match sample.kind() {
                    zenoh::sample::SampleKind::Put => {
                        if !hub_online {
                            tracing::info!(
                                "hub is back; catching up in {}s",
                                opts.catchup_debounce.as_secs()
                            );
                            hub_online = true;
                            debounce_hub_at =
                                Some(tokio::time::Instant::now() + opts.catchup_debounce);
                        }
                    }
                    zenoh::sample::SampleKind::Delete => {
                        if hub_online {
                            tracing::warn!("hub went offline");
                            hub_online = false;
                            debounce_hub_at = None;
                        }
                    }
                }
            }
            _ = async {
                if let Some(at) = debounce_hub_at {
                    tokio::time::sleep_until(at).await;
                } else {
                    std::future::pending::<()>().await;
                }
            } => {
                debounce_hub_at = None;
                let (f, w) = catch_up_or_schedule(
                    &mut core,
                    &link,
                    opts.query_timeout,
                    catchup_failures,
                    opts.catchup_interval,
                )
                .await;
                catchup_failures = f;
                retry_at = w.map(|d| tokio::time::Instant::now() + d);
            }
            _ = async {
                if let Some(at) = retry_at {
                    tokio::time::sleep_until(at).await;
                } else {
                    std::future::pending::<()>().await;
                }
            } => {
                let (f, w) = catch_up_or_schedule(
                    &mut core,
                    &link,
                    opts.query_timeout,
                    catchup_failures,
                    opts.catchup_interval,
                )
                .await;
                catchup_failures = f;
                retry_at = w.map(|d| tokio::time::Instant::now() + d);
            }
            _ = async {
                match shutdown.as_mut() {
                    Some(s) => { let _ = s.changed().await; }
                    None => std::future::pending::<()>().await,
                }
            } => {
                break;
            }
        }
        core.status.set_pending(pending.len());
        core.status.set_counts(&core.state);
    }
    core.save_if_dirty()?;
    drop(watcher);
    drop(blob_server);
    drop(link);
    session.close().await?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use vault_doorbell::NoteWriter;

    fn core(dir: &Path, dev: &str) -> AgentCore {
        AgentCore::new(
            VaultFs::new(dir, 1 << 20),
            dev,
            AgentState::new(dev, dir),
            None,
        )
    }

    #[test]
    fn access_events_are_not_changes() {
        use notify::event::{
            AccessKind, AccessMode, CreateKind, EventKind, ModifyKind, RemoveKind,
        };
        assert!(!is_change(&EventKind::Access(AccessKind::Open(
            AccessMode::Any
        ))));
        assert!(!is_change(&EventKind::Access(AccessKind::Close(
            AccessMode::Read
        ))));
        assert!(is_change(&EventKind::Create(CreateKind::File)));
        assert!(is_change(&EventKind::Modify(ModifyKind::Any)));
        assert!(is_change(&EventKind::Remove(RemoveKind::File)));
        assert!(is_change(&EventKind::Any));
    }

    #[test]
    fn applied_event_is_not_echoed() {
        let a = tempfile::tempdir().unwrap();
        let mut c = core(a.path(), "box");
        let ev = NoteEvent::put("Notes/x.md", b"remote".to_vec(), "s24", 1, None, 1);
        let r = c.on_incoming(&ev).unwrap();
        assert!(r.changed && r.publish.is_empty());
        assert_eq!(
            std::fs::read(a.path().join("Notes/x.md")).unwrap(),
            b"remote"
        );
        // The watcher reports our own write: nothing to publish.
        assert_eq!(c.on_local("Notes/x.md").unwrap(), None);
        // Even with the mtime cache bypassed (touch).
        c.state.entries.get_mut("Notes/x.md").unwrap().mtime_ms = None;
        assert_eq!(c.on_local("Notes/x.md").unwrap(), None);
        // Same event arriving twice is ignored.
        assert_eq!(c.on_incoming(&ev).unwrap().decision, Some(Decision::Ignore));
        // A full scan publishes nothing either.
        assert!(c.scan().unwrap().publish.is_empty());
    }

    #[test]
    fn local_edits_bump_version_and_carry_prev() {
        let a = tempfile::tempdir().unwrap();
        let mut c = core(a.path(), "box");
        c.fs.write_atomic("a.md", b"1").unwrap();
        let e1 = c.on_local("a.md").unwrap().unwrap();
        assert_eq!((e1.stamp.version, e1.stamp.prev_sha256.clone()), (1, None));
        c.fs.write_atomic("a.md", b"2").unwrap();
        let e2 = c.on_local("a.md").unwrap().unwrap();
        assert_eq!(e2.stamp.version, 2);
        assert_eq!(
            e2.stamp.prev_sha256.as_deref(),
            Some(e1.stamp.sha256.as_str())
        );
        c.fs.remove("a.md").unwrap();
        let e3 = c.on_local("a.md").unwrap().unwrap();
        assert!(e3.stamp.deleted && e3.stamp.version == 3);
        assert_eq!(
            c.on_local("a.md").unwrap(),
            None,
            "tombstone published once"
        );
    }

    #[test]
    fn mass_delete_guard_holds_back_tombstones() {
        let a = tempfile::tempdir().unwrap();
        let mut c = core(a.path(), "box");
        c.max_delete = 2;
        c.min_files = 1;
        for i in 0..5 {
            c.fs.write_atomic(&format!("n{i}.md"), b"x").unwrap();
        }
        assert_eq!(c.scan().unwrap().publish.len(), 5);
        for i in 0..4 {
            c.fs.remove(&format!("n{i}.md")).unwrap();
        }
        let b = c.scan().unwrap();
        assert!(b.publish.is_empty());
        assert_eq!(b.refused_deletes.len(), 4);
        // Within the limit, deletes go out.
        c.max_delete = 10;
        assert_eq!(c.scan().unwrap().publish.len(), 4);
    }

    #[test]
    fn catchup_plan_and_republish() {
        let a = tempfile::tempdir().unwrap();
        let mut c = core(a.path(), "box");
        c.fs.write_atomic("mine.md", b"m").unwrap();
        let mine = c.on_local("mine.md").unwrap().unwrap();
        let theirs = NoteEvent::put("theirs.md", b"t".to_vec(), "s24", 1, None, 1);
        let (fetch, republish) = c.plan_catchup(std::slice::from_ref(&theirs.stamp));
        assert_eq!(fetch, vec!["theirs.md".to_string()]);
        assert_eq!(republish, vec!["mine.md".to_string()]);
        let again = c.republish("mine.md").unwrap().unwrap();
        assert!(again.stamp.same_state(&mine.stamp));
        assert_eq!(again.content, mine.content);
        assert_eq!(again.stamp.writer.as_deref(), Some("box/external"));
        assert_eq!(again.stamp.cause.as_deref(), Some(cause::CATCHUP_REPUBLISH));
        // Hub already has our state: nothing to do.
        let (f, r) = c.plan_catchup(std::slice::from_ref(&mine.stamp));
        assert!(f.is_empty() && r.is_empty());
    }

    /// P0 + P2: safe descendant relay passes a newer foreign live state when
    /// the hub already holds an older live version, while keeping all three
    /// anti-resurrection blocks (h == None, h.deleted, foreign tombstone) and
    /// counting skipped divergences.
    #[test]
    fn catchup_safe_descendant_relay_and_anti_resurrection() {
        let a = tempfile::tempdir().unwrap();
        let mut c = core(a.path(), "towerx");
        // 1. Live foreign descendant of an older live hub version -> RELAYED (P0).
        let ep2 = NoteEvent::put("app/endpoints.json", b"v2".to_vec(), "s24", 2, None, 10);
        let mut ep3 = NoteEvent::put(
            "app/endpoints.json",
            b"v3".to_vec(),
            "s24",
            3,
            Some(ep2.stamp.sha256.clone()),
            20,
        );
        ep3.stamp.writer = Some("s24/vaulthome".to_string());
        ep3.stamp.cause = Some(cause::LOCAL_EDIT.to_string());
        // 2. Foreign live state with h == None (unknown/purged on hub) -> BLOCKED.
        let copy = NoteEvent::put(
            "Daily/p (conflict nitro5 2026-11-18).jpg",
            b"jpg".to_vec(),
            "s24",
            1,
            None,
            30,
        );
        // 3. Foreign tombstone -> BLOCKED even if hub has older live entry.
        let t1 = NoteEvent::put("Notes/zz test.md", b"t".to_vec(), "box", 2, None, 40);
        let t3 = NoteEvent::delete(
            "Notes/zz test.md",
            "box",
            3,
            Some(t1.stamp.sha256.clone()),
            50,
        );
        // 4. Foreign live state beating a hub tombstone (h.deleted) -> BLOCKED.
        let h_del = NoteEvent::delete("Notes/purged.md", "box", 1, None, 10);
        let f_live = NoteEvent::put("Notes/purged.md", b"back".to_vec(), "s24", 2, None, 60);

        for ev in [&ep3, &copy, &t1, &t3, &f_live] {
            c.on_incoming(ev).unwrap();
        }
        assert!(c
            .fs
            .stat("Daily/p (conflict nitro5 2026-11-18).jpg")
            .is_some());
        let hub = vec![ep2.stamp.clone(), t1.stamp.clone(), h_del.stamp.clone()];
        let plan = c.plan_catchup_full(&hub);
        assert!(plan.fetch.is_empty());
        assert!(
            plan.republish.is_empty(),
            "unexpected republish: {:?}",
            plan.republish
        );
        assert_eq!(plan.relay, vec!["app/endpoints.json".to_string()]);
        // All 3 blocked foreign divergences are counted in plan.skipped (P2).
        assert_eq!(plan.skipped.len(), 3, "skipped: {:?}", plan.skipped);
        let reasons: BTreeMap<&str, &str> = plan
            .skipped
            .iter()
            .map(|s| (s.path.as_str(), s.reason))
            .collect();
        assert_eq!(
            reasons.get("Daily/p (conflict nitro5 2026-11-18).jpg"),
            Some(&"hub-missing-foreign-origin")
        );
        assert_eq!(reasons.get("Notes/zz test.md"), Some(&"foreign-tombstone"));
        assert_eq!(
            reasons.get("Notes/purged.md"),
            Some(&"hub-tombstone-foreign-origin")
        );

        // relay() preserves original origin and writer, sets cause = catchup-relay.
        let relayed = c.relay("app/endpoints.json").unwrap().unwrap();
        assert_eq!(relayed.stamp.origin, "s24");
        assert_eq!(relayed.stamp.writer.as_deref(), Some("s24/vaulthome"));
        assert_eq!(relayed.stamp.cause.as_deref(), Some(cause::CATCHUP_RELAY));
        assert_eq!(relayed.stamp.version, 3);
        assert_eq!(relayed.content.as_deref(), Some(b"v3".as_slice()));

        // republish() still refuses unchanged foreign states, and relay() refuses tombstones.
        assert_eq!(c.republish("app/endpoints.json").unwrap(), None);
        assert_eq!(c.republish("Notes/zz test.md").unwrap(), None);
        assert_eq!(c.relay("Notes/zz test.md").unwrap(), None);

        // Edited here since: that is ours to publish, as a new version.
        std::thread::sleep(Duration::from_millis(5));
        c.fs.write_atomic("app/endpoints.json", b"towerx edit")
            .unwrap();
        let plan2 = c.plan_catchup_full(&hub);
        assert_eq!(plan2.republish, vec!["app/endpoints.json".to_string()]);
        assert!(plan2.relay.is_empty());
        let ev = c.republish("app/endpoints.json").unwrap().unwrap();
        assert_eq!((ev.stamp.origin.as_str(), ev.stamp.version), ("towerx", 4));
        assert_eq!(ev.stamp.writer.as_deref(), Some("towerx/external"));
        assert_eq!(ev.stamp.cause.as_deref(), Some(cause::EXTERNAL_EDIT));
    }

    /// P1: RouterSetTracker catches 2 -> 1 -> 2 flaps as well as 0 -> 1.
    #[test]
    fn router_set_tracker_detects_multi_router_flap() {
        let z = |s: &[&str]| -> BTreeSet<String> { s.iter().map(|x| x.to_string()).collect() };
        let mut tracker = RouterSetTracker::new(z(&["r1", "r2"]));
        // Steady 2 -> 2: nothing added.
        let d = tracker.update(z(&["r1", "r2"]));
        assert!(d.added.is_empty() && !d.all_lost);
        // Drop r2 (2 -> 1): not all lost, nothing added.
        let d = tracker.update(z(&["r1"]));
        assert!(d.added.is_empty() && !d.all_lost);
        // r2 comes back (1 -> 2): detected!
        let d = tracker.update(z(&["r1", "r2"]));
        assert_eq!(d.added, vec!["r2".to_string()]);
        assert!(!d.all_lost);
        // Drop all (2 -> 0): all_lost.
        let d = tracker.update(z(&[]));
        assert!(d.added.is_empty() && d.all_lost);
        // Reconnect (0 -> 1): detected!
        let d = tracker.update(z(&["r1"]));
        assert_eq!(d.added, vec!["r1".to_string()]);
        assert!(!d.all_lost);
    }

    /// P3: external edit on disk when state == hub is still queued for
    /// republish in plan_catchup_full and published as a new local version.
    #[test]
    fn catchup_plan_picks_up_external_disk_edit_when_state_equals_hub() {
        let a = tempfile::tempdir().unwrap();
        let mut c = core(a.path(), "s24");
        c.fs.write_atomic("Notes/ext.md", b"v1").unwrap();
        let v1 = c.on_local("Notes/ext.md").unwrap().unwrap();
        // Hub has the exact same stamp as local state.
        let plan0 = c.plan_catchup_full(std::slice::from_ref(&v1.stamp));
        assert!(plan0.fetch.is_empty() && plan0.republish.is_empty() && plan0.relay.is_empty());
        // External app edits the file on disk without notifying the agent.
        std::thread::sleep(Duration::from_millis(5));
        c.fs.write_atomic("Notes/ext.md", b"v2 external edit")
            .unwrap();
        let plan1 = c.plan_catchup_full(std::slice::from_ref(&v1.stamp));
        assert!(plan1.fetch.is_empty());
        assert_eq!(plan1.republish, vec!["Notes/ext.md".to_string()]);
        let ev = c.republish("Notes/ext.md").unwrap().unwrap();
        assert_eq!(ev.stamp.version, 2);
        assert_eq!(ev.stamp.origin, "s24");
        assert_eq!(ev.content.as_deref(), Some(b"v2 external edit".as_slice()));
    }

    /// A tombstone on the hub newer than what we last saw is applied (the
    /// file goes), never answered with our older live state.
    #[test]
    fn catchup_applies_newer_hub_tombstone() {
        let a = tempfile::tempdir().unwrap();
        let mut c = core(a.path(), "towerx");
        c.fs.write_atomic("Daily/x (conflict nitro5 2026-11-18).jpg", b"jpg")
            .unwrap();
        let mine = c
            .on_local("Daily/x (conflict nitro5 2026-11-18).jpg")
            .unwrap()
            .unwrap();
        let gone = NoteEvent::delete(
            &mine.stamp.path,
            "box",
            mine.stamp.version + 1,
            Some(mine.stamp.sha256.clone()),
            mine.stamp.ts_ms + 1,
        );
        let (fetch, republish) = c.plan_catchup(std::slice::from_ref(&gone.stamp));
        assert_eq!(fetch, vec![mine.stamp.path.clone()]);
        assert!(republish.is_empty());
        let r = c.on_incoming(&gone).unwrap();
        assert!(r.changed && r.publish.is_empty());
        assert!(c.fs.stat(&mine.stamp.path).is_none(), "delete applied");
        let (f, r) = c.plan_catchup(std::slice::from_ref(&gone.stamp));
        assert!(f.is_empty() && r.is_empty());
    }

    /// Our own states still go out; one made by an older build without a
    /// writer is labelled `<device>/catchup`. Our own tombstone for a path
    /// the hub never had is not sent.
    #[test]
    fn catchup_republishes_own_states_with_a_writer_label() {
        let a = tempfile::tempdir().unwrap();
        let mut c = core(a.path(), "towerx");
        c.fs.write_atomic("Notes/a.md", b"a").unwrap();
        c.on_local("Notes/a.md").unwrap().unwrap();
        c.state.entries.get_mut("Notes/a.md").unwrap().stamp.writer = None;
        c.fs.write_atomic("Notes/gone.md", b"g").unwrap();
        c.on_local("Notes/gone.md").unwrap().unwrap();
        c.fs.remove("Notes/gone.md").unwrap();
        assert!(c.on_local("Notes/gone.md").unwrap().unwrap().stamp.deleted);
        let (_, republish) = c.plan_catchup(&[]);
        assert_eq!(republish, vec!["Notes/a.md".to_string()]);
        let ev = c.republish("Notes/a.md").unwrap().unwrap();
        assert_eq!(ev.stamp.writer.as_deref(), Some("towerx/catchup"));
        assert_eq!(ev.stamp.cause.as_deref(), Some(cause::CATCHUP_REPUBLISH));
    }

    #[test]
    fn conflict_copy_is_written_and_published() {
        let a = tempfile::tempdir().unwrap();
        let mut c = core(a.path(), "box");
        c.fs.write_atomic("a.md", b"base").unwrap();
        let base = c.on_local("a.md").unwrap().unwrap();
        // We publish v2 "ours"; s24 concurrently publishes v2 "theirs" later.
        c.fs.write_atomic("a.md", b"ours").unwrap();
        let ours = c.on_local("a.md").unwrap().unwrap();
        let theirs = NoteEvent::put(
            "a.md",
            b"theirs".to_vec(),
            "s24",
            2,
            Some(base.stamp.sha256.clone()),
            ours.stamp.ts_ms + 1,
        );
        let r = c.on_incoming(&theirs).unwrap();
        assert!(r.changed);
        assert_eq!(r.conflicts.len(), 1);
        let cp = &r.conflicts[0];
        assert!(
            cp.starts_with("a (conflict box ") && cp.ends_with(").md"),
            "{cp}"
        );
        assert_eq!(std::fs::read(a.path().join(cp)).unwrap(), b"ours");
        assert_eq!(std::fs::read(a.path().join("a.md")).unwrap(), b"theirs");
        assert_eq!(r.publish.len(), 1, "conflict copy goes out as a new note");
        assert_eq!(r.publish[0].stamp.path, *cp);
    }

    #[test]
    fn applies_incoming_grok_skills_and_publishes_local_ones() {
        let a = tempfile::tempdir().unwrap();
        let mut c = core(a.path(), "box");
        let ev = NoteEvent::put(
            ".grok/skills/a/SKILL.md",
            b"# skill".to_vec(),
            "towerx",
            1,
            None,
            1,
        );
        let r = c.on_incoming(&ev).unwrap();
        assert!(r.changed);
        assert_eq!(
            std::fs::read(a.path().join(".grok/skills/a/SKILL.md")).unwrap(),
            b"# skill"
        );
        // Local helper script under the allow-list is published; secrets
        // elsewhere under .grok are not.
        c.fs.write_atomic(".grok/skills/a/run.sh", b"echo").unwrap();
        c.fs.write_atomic(".grok/auth.json", b"{}").unwrap();
        c.fs.write_atomic(".grok/skills/a/.hidden", b"x").unwrap();
        let b = c.scan().unwrap();
        let paths: Vec<&str> = b.publish.iter().map(|e| e.stamp.path.as_str()).collect();
        assert_eq!(paths, vec![".grok/skills/a/run.sh"]);
        assert_eq!(c.on_local(".grok/auth.json").unwrap(), None);
        // Catch-up fetches allowed dot paths, skips the rest.
        let other = NoteEvent::put(".grok/auth.json", b"{}".to_vec(), "s24", 1, None, 1);
        let skill = NoteEvent::put(".grok/skills/b/SKILL.md", b"b".to_vec(), "s24", 1, None, 1);
        let (fetch, _) = c.plan_catchup(&[other.stamp.clone(), skill.stamp.clone()]);
        assert_eq!(fetch, vec![".grok/skills/b/SKILL.md".to_string()]);
    }

    #[test]
    fn refuses_incoming_non_allow_listed_dot_paths() {
        let a = tempfile::tempdir().unwrap();
        let mut c = core(a.path(), "box");
        for p in [
            ".obsidian/x.md",
            ".grok/auth.json",
            ".grok/config",
            ".grok/skills/a/.hidden",
        ] {
            let ev = NoteEvent::put(p, b"x".to_vec(), "s24", 1, None, 1);
            assert_eq!(c.on_incoming(&ev).unwrap(), Applied::default(), "{p}");
            assert!(!a.path().join(p).exists(), "{p}");
        }
    }

    #[test]
    fn refuses_paths_outside_vault_and_ignored() {
        let a = tempfile::tempdir().unwrap();
        let mut c = core(a.path(), "box");
        let ev = NoteEvent::put(
            ".obsidian/workspace.json",
            b"{}".to_vec(),
            "s24",
            1,
            None,
            1,
        );
        assert_eq!(c.on_incoming(&ev).unwrap(), Applied::default());
        assert!(!a.path().join(".obsidian").exists());
    }

    #[test]
    fn writer_and_cause_external_bisync_claim_seed() {
        let a = tempfile::tempdir().unwrap();
        let st = tempfile::tempdir().unwrap();
        let mut c = core(a.path(), "box");
        c.claims_dir = Some(claims::claims_dir(st.path()));
        // Unknown program edited the file.
        c.fs.write_atomic("a.md", b"1").unwrap();
        let e = c.on_local("a.md").unwrap().unwrap();
        assert_eq!(e.stamp.writer.as_deref(), Some("box/external"));
        assert_eq!(e.stamp.cause.as_deref(), Some(cause::EXTERNAL_EDIT));
        // While bisync runs: box/bisync, bisync-pull (edits and deletes).
        let flag = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(true));
        let f2 = flag.clone();
        c.bisync_active = Box::new(move || f2.load(std::sync::atomic::Ordering::SeqCst));
        c.fs.write_atomic("a.md", b"2").unwrap();
        let e = c.on_local("a.md").unwrap().unwrap();
        assert_eq!(e.stamp.writer.as_deref(), Some("box/bisync"));
        assert_eq!(e.stamp.cause.as_deref(), Some(cause::BISYNC_PULL));
        c.fs.write_atomic("b.md", b"b").unwrap();
        c.on_local("b.md").unwrap().unwrap();
        c.fs.remove("b.md").unwrap();
        let d = c.on_local("b.md").unwrap().unwrap();
        assert!(d.stamp.deleted);
        assert_eq!(d.stamp.writer.as_deref(), Some("box/bisync"));
        // A claimed write wins over the bisync window.
        let dir = c.claims_dir.clone().unwrap();
        claims::put(
            &dir,
            &claims::Claim {
                path: "a.md".into(),
                sha256: crate::event::sha256_hex(b"3"),
                writer: "galanonim".into(),
                ts_ms: now_ms(),
            },
        )
        .unwrap();
        c.fs.write_atomic("a.md", b"3").unwrap();
        let e = c.on_local("a.md").unwrap().unwrap();
        assert_eq!(e.stamp.writer.as_deref(), Some("box/galanonim"));
        assert_eq!(e.stamp.cause.as_deref(), Some(cause::LOCAL_EDIT));
        assert!(claims::peek(&dir, "a.md").is_none());
        // Claimed delete.
        flag.store(false, std::sync::atomic::Ordering::SeqCst);
        claims::put(
            &dir,
            &claims::Claim {
                path: "a.md".into(),
                sha256: String::new(),
                writer: "galanonim".into(),
                ts_ms: now_ms(),
            },
        )
        .unwrap();
        c.fs.remove("a.md").unwrap();
        let d = c.on_local("a.md").unwrap().unwrap();
        assert_eq!(d.stamp.writer.as_deref(), Some("box/galanonim"));
        assert_eq!(d.stamp.cause.as_deref(), Some(cause::DELETE));
        // Seeding: untracked files in the first scan.
        c.seeding = true;
        c.fs.write_atomic("new.md", b"n").unwrap();
        let b = c.scan().unwrap();
        let n = b.publish.iter().find(|e| e.stamp.path == "new.md").unwrap();
        assert_eq!(n.stamp.cause.as_deref(), Some(cause::SEED));
        assert_eq!(n.stamp.writer.as_deref(), Some("box/external"));
    }

    #[test]
    fn conflict_copy_carries_writer_cause_and_both_sides() {
        let a = tempfile::tempdir().unwrap();
        let mut c = core(a.path(), "box");
        c.fs.write_atomic("a.md", b"base").unwrap();
        let base = c.on_local("a.md").unwrap().unwrap();
        c.fs.write_atomic("a.md", b"ours, longer").unwrap();
        let ours = c.on_local("a.md").unwrap().unwrap();
        let theirs = NoteEvent::put(
            "a.md",
            b"th".to_vec(),
            "s24",
            2,
            Some(base.stamp.sha256.clone()),
            ours.stamp.ts_ms + 1,
        )
        .by("s24/vaulthome", cause::LOCAL_EDIT);
        let r = c.on_incoming(&theirs).unwrap();
        assert_eq!(r.publish.len(), 1);
        let cp = &r.publish[0];
        assert_eq!(cp.stamp.writer.as_deref(), Some("box/agent"));
        assert_eq!(cp.stamp.cause.as_deref(), Some(cause::CONFLICT_COPY));
        let info = cp.conflict.as_ref().unwrap();
        assert_eq!(info.of, "a.md");
        assert_eq!((info.winner_size, info.loser_size), (2, 12));
        assert_eq!(info.winner_origin, "s24");
        assert_eq!(info.loser_origin, "box");
        assert!(info.kept_smaller());
        // Applied stamp keeps the remote writer.
        assert_eq!(
            c.state.stamp("a.md").unwrap().writer.as_deref(),
            Some("s24/vaulthome")
        );
    }

    #[test]
    fn identical_bytes_never_make_a_conflict_copy() {
        // The S24 / nitro5 photo case: whatever the version history, if the
        // disk already holds the incoming bytes there is no conflict.
        let a = tempfile::tempdir().unwrap();
        let mut c = core(a.path(), "s24");
        let photo = vec![7u8; 4096];
        c.fs.write_atomic("Daily/p.jpg", &photo).unwrap();
        c.on_local("Daily/p.jpg").unwrap().unwrap();
        // Untracked-identical, concurrent-identical, newer-identical:
        for (v, prev) in [(1, None), (2, Some("x".to_string())), (9, None)] {
            let inc = NoteEvent::put("Daily/p.jpg", photo.clone(), "nitro5", v, prev, 1);
            let r = c.on_incoming(&inc).unwrap();
            assert!(r.conflicts.is_empty(), "v{v}: {r:?}");
            assert!(!r.changed);
        }
        // Fresh state, same bytes on disk (first join): adopted.
        let b = tempfile::tempdir().unwrap();
        let mut c2 = core(b.path(), "s24");
        c2.fs.write_atomic("Daily/p.jpg", &photo).unwrap();
        let inc = NoteEvent::put("Daily/p.jpg", photo.clone(), "nitro5", 1, None, 1);
        let r = c2.on_incoming(&inc).unwrap();
        assert_eq!(r.decision, Some(Decision::Adopt));
        assert!(r.conflicts.is_empty() && r.publish.is_empty());
        assert_eq!(
            std::fs::read_dir(b.path().join("Daily")).unwrap().count(),
            1
        );
    }

    #[test]
    fn rclone_conflict_files_are_not_published_applied_or_republished() {
        let a = tempfile::tempdir().unwrap();
        let mut c = core(a.path(), "box");
        let p = "Daily/2026-11-19.md..conflict-Date1";
        c.fs.write_atomic(p, b"old").unwrap();
        assert_eq!(c.on_local(p).unwrap(), None);
        assert!(c.scan().unwrap().publish.is_empty());
        let ev = NoteEvent::put("Daily/x.md.conflict-2026", b"x".to_vec(), "s24", 1, None, 1);
        assert_eq!(c.on_incoming(&ev).unwrap(), Applied::default());
        assert!(!a.path().join("Daily/x.md.conflict-2026").exists());
        let (fetch, _) = c.plan_catchup(std::slice::from_ref(&ev.stamp));
        assert!(fetch.is_empty());
        // A legacy tracked artifact (tracked before this filter) is not
        // republished.
        let legacy = NoteEvent::put(p, b"old".to_vec(), "box", 1, None, 1).stamp;
        c.state.record(legacy, None);
        let (_, rep) = c.plan_catchup(&[]);
        assert!(rep.is_empty(), "{rep:?}");
        assert_eq!(c.republish(p).unwrap(), None);
        // The agent's own conflict copies still sync.
        let own = "Daily/2026-11-19 (conflict s24 2026-11-19).md";
        c.fs.write_atomic(own, b"mine").unwrap();
        assert!(c.on_local(own).unwrap().is_some());
    }

    #[test]
    fn log_lines_name_writer_and_cause() {
        let e = NoteEvent::put("a.md", b"x".to_vec(), "nitro5", 4, None, 1)
            .by("nitro5/external", cause::EXTERNAL_EDIT);
        assert_eq!(
            published_line(&e),
            "published a.md v4 by nitro5/external (external-edit)"
        );
        assert_eq!(
            applied_line(&e),
            "applied a.md v4 from nitro5 by nitro5/external (external-edit)"
        );
    }

    #[test]
    fn blob_reference_is_never_applied_without_bytes() {
        let a = tempfile::tempdir().unwrap();
        let mut c = core(a.path(), "box");
        let big = vec![9u8; 5000];
        let full = NoteEvent::put("Daily/p.jpg", big.clone(), "nitro5", 1, None, 1);
        let r = full.to_blob_ref(1000, 4096).unwrap();
        assert!(c.needs_bytes(&r));
        assert!(c.on_incoming(&r).is_err(), "no partial or empty write");
        assert!(!a.path().join("Daily/p.jpg").exists());
        assert!(conflict_copies_in(a.path()).is_empty());
        // With the fetched bytes it applies normally.
        let filled = r.with_content(big.clone()).unwrap();
        assert!(c.on_incoming(&filled).unwrap().changed);
        assert_eq!(std::fs::read(a.path().join("Daily/p.jpg")).unwrap(), big);
        // Same state again: the stamp alone is enough, nothing to fetch.
        assert!(!c.needs_bytes(&r));
        assert_eq!(c.on_incoming(&r).unwrap().decision, Some(Decision::Ignore));
        // Disk already holds the bytes (e.g. Drive got there first): adopt.
        let b = tempfile::tempdir().unwrap();
        let mut c2 = core(b.path(), "s24");
        c2.fs.write_atomic("Daily/p.jpg", &big).unwrap();
        assert!(!c2.needs_bytes(&r));
        assert_eq!(c2.on_incoming(&r).unwrap().decision, Some(Decision::Adopt));
    }

    fn conflict_copies_in(dir: &Path) -> Vec<String> {
        walk(dir)
            .into_iter()
            .filter(|n| n.contains(" (conflict "))
            .collect()
    }

    fn walk(dir: &Path) -> Vec<String> {
        let mut out = Vec::new();
        if let Ok(rd) = std::fs::read_dir(dir) {
            for e in rd.flatten() {
                let p = e.path();
                if p.is_dir() {
                    out.extend(walk(&p));
                } else {
                    out.push(p.to_string_lossy().to_string());
                }
            }
        }
        out
    }

    #[test]
    fn catchup_backoff_steps_then_the_normal_interval() {
        let normal = Duration::from_secs(300);
        assert_eq!(catchup_backoff(1, normal), Duration::from_secs(2));
        assert_eq!(catchup_backoff(2, normal), Duration::from_secs(5));
        assert_eq!(catchup_backoff(3, normal), Duration::from_secs(10));
        assert_eq!(catchup_backoff(4, normal), Duration::from_secs(30));
        assert_eq!(catchup_backoff(5, normal), normal);
        assert_eq!(catchup_backoff(0, normal), normal);
    }

    #[test]
    fn doorbell_writer_rewrites_only_its_own_in_progress_claim() {
        let tmp = tempfile::tempdir().unwrap();
        let vault = tmp.path().join("vault");
        let claims_dir = tmp.path().join("claims");
        std::fs::create_dir_all(vault.join("Agents/Requests/2026-12")).unwrap();
        std::fs::write(
            vault.join("Agents/Requests/2026-12/r-20261207-1330.md"),
            "---\nid: r\n---\n",
        )
        .unwrap();
        std::fs::write(vault.join("Agents/Requests/2026-12/.hidden.md"), "x").unwrap();
        let writer = AgentNoteWriter {
            vault: vault.clone(),
            claims: claims_dir.clone(),
            max_bytes: 1 << 20,
        };
        assert!(writer.can_scan());
        assert_eq!(
            writer.list_md("Agents/Requests"),
            vec!["Agents/Requests/2026-12/r-20261207-1330.md".to_string()]
        );
        let rel = "Agents/Results/2026-12/r-20261207-1330.md";
        let claim =
            "---\nid: r-20261207-1330\nworker: towerx-qwen\nstatus: InProgress\n---\n\nworking\n";
        writer
            .write_new(rel, claim.as_bytes(), "towerx-qwen")
            .unwrap();
        assert!(writer.exists(rel));
        assert!(writer.replace_own(rel, b"x", "nitro5-qwen").is_err());
        let done = "---\nid: r-20261207-1330\nworker: towerx-qwen\nstatus: Done\n---\n\npong\n";
        writer
            .replace_own(rel, done.as_bytes(), "towerx-qwen")
            .unwrap();
        assert_eq!(writer.read(rel).unwrap(), done.as_bytes());
        assert_eq!(
            claims::peek(&claims_dir, rel).unwrap().sha256,
            sha256_hex(done.as_bytes())
        );
        assert!(
            writer.replace_own(rel, b"again", "towerx-qwen").is_err(),
            "Done is final"
        );
        assert!(
            writer
                .replace_own(
                    "Agents/Requests/2026-12/r-20261207-1330.md",
                    b"x",
                    "towerx-qwen"
                )
                .is_err(),
            "never a request note"
        );
    }

    #[test]
    fn doorbell_writer_refuses_to_replace_a_result_note() {
        let tmp = tempfile::tempdir().unwrap();
        let vault = tmp.path().join("vault");
        let claims_dir = tmp.path().join("claims");
        std::fs::create_dir_all(&vault).unwrap();
        let writer = AgentNoteWriter {
            vault: vault.clone(),
            claims: claims_dir.clone(),
            max_bytes: 1 << 20,
        };
        let rel = "Agents/Results/2026-11/pong-20261130-1200.md";
        writer
            .write_new(rel, b"---\nid: a\n---\n\npong\n", "towerx-qwen")
            .unwrap();
        let err = writer.write_new(rel, b"other", "towerx-qwen").unwrap_err();
        assert_eq!(err, "result note already exists");
        let text = std::fs::read_to_string(vault.join(rel)).unwrap();
        assert!(text.contains("pong"));
        assert!(!text.contains("other"));
        assert_eq!(
            claims::peek(&claims_dir, rel).unwrap().writer,
            "towerx-qwen"
        );
        assert!(writer
            .write_new("Notes/x.md", b"no", "towerx-qwen")
            .is_err());
        assert!(writer
            .write_new("Agents/Results/2026-11/other.md", b"x", "has space")
            .is_err());
        assert!(!vault.join("Agents/Results/2026-11/other.md").exists());

        let file_vault = tmp.path().join("not-a-dir");
        std::fs::write(&file_vault, b"x").unwrap();
        let broken = AgentNoteWriter {
            vault: file_vault,
            claims: claims_dir.clone(),
            max_bytes: 1 << 20,
        };
        let rel2 = "Agents/Results/2026-11/fail-20261130-1201.md";
        assert!(broken.write_new(rel2, b"hi", "towerx-grok").is_err());
        assert!(claims::peek(&claims_dir, rel2).is_none());
    }

    #[test]
    fn catchup_summary_line() {
        assert_eq!(
            catchup_summary(1061, 4, 0, Duration::from_millis(3200)),
            "catch-up: 1061 listed, 4 fetched, 0 failed in 3.2s"
        );
        assert_eq!(
            catchup_summary(10, 0, 3, Duration::from_millis(0)),
            "catch-up: 10 listed, 0 fetched, 3 failed in 0.0s"
        );
    }
}
