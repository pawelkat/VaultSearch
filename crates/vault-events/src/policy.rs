//! Option 1 security policy: ontology-driven audience resolution and peer
//! authorization for `vault-events`.
//!
//! Reads the security slice from `Ontology/instances/security.ttl`,
//! `Ontology/instances/devices.ttl`, and `Ontology/instances/zorg-agents.ttl`
//! (plus any `Ontology/instances/shared/*.ttl`, `Ontology/instances/zones/**/*.ttl`,
//! and `Ontology/ontology/zorg.ttl` when present).
//!
//! Resolution order for a note (per `Ontology/ontology/security.ttl`):
//! 1. Explicit YAML frontmatter `audience_ids` (list of `vid:` CURIEs or full
//!    IRIs) or scalar `audience_id` on Markdown notes.
//! 2. Deepest matching `vault:FolderVisibilityRule` (`vault:folderPrefix`).
//! 3. Built-in `Ontology/instances/zones/<zoneSlug>/` partition when no deeper
//!    explicit folder rule matches and `<zoneSlug>` names a known zone.
//! 4. Root fallback `vid:rule-vault-root` (`vid:zone-all`).
//!
//! Validation rules:
//! - `vid:zone-all` (or any universal zone) combined with a narrower target is
//!   rejected.
//! - Widening past the deepest matching folder rule is allowed unless that
//!   rule sets `vault:allowWidening false`.
//!
//! Phase 1 host sync (`vault:HostSyncAllAgentsAllowed`):
//! - A universal zone (`vid:zone-all`) is visible to every peer.
//! - Otherwise, a device receives a note if it is explicitly listed via
//!   `vault:hasMemberDevice` on one of the note's zones, OR it hosts at least
//!   one `zorg:ZorgAgent` and **every** agent hosted on that device is allowed
//!   by the note's resolved audience (either directly or via a zone's
//!   `vault:hasMemberAgent`).

use std::collections::{BTreeMap, BTreeSet};
use std::fmt;
use std::fs;
use std::io::{self, Read};
use std::path::Path;

use oxrdf::{NamedOrBlankNodeRef, TermRef};
use oxttl::TurtleParser;
use serde::{Deserialize, Serialize};

use crate::conflict;
use crate::event::NoteEvent;
use crate::store::HubStore;

pub const VAULT_NS: &str = "https://pawelkat.github.io/vault-ontology/ns#";
pub const ZORG_NS: &str = "https://pawelkat.github.io/vault-ontology/zorg#";
pub const VID_NS: &str = "https://pawelkat.github.io/vault-ontology/id/";
pub const RDF_TYPE: &str = "http://www.w3.org/1999/02/22-rdf-syntax-ns#type";
pub const RDFS_SUBCLASS_OF: &str = "http://www.w3.org/2000/01/rdf-schema#subClassOf";

pub const ZONE_ALL: &str = "https://pawelkat.github.io/vault-ontology/id/zone-all";
pub const RULE_VAULT_ROOT: &str = "https://pawelkat.github.io/vault-ontology/id/rule-vault-root";

const CLASS_SECURITY_ZONE: &str = "https://pawelkat.github.io/vault-ontology/ns#SecurityZone";
const CLASS_FOLDER_RULE: &str = "https://pawelkat.github.io/vault-ontology/ns#FolderVisibilityRule";

const PRED_ZONE_SLUG: &str = "https://pawelkat.github.io/vault-ontology/ns#zoneSlug";
const PRED_IS_UNIVERSAL: &str = "https://pawelkat.github.io/vault-ontology/ns#isUniversalZone";
const PRED_HAS_MEMBER_AGENT: &str = "https://pawelkat.github.io/vault-ontology/ns#hasMemberAgent";
const PRED_HAS_MEMBER_DEVICE: &str = "https://pawelkat.github.io/vault-ontology/ns#hasMemberDevice";
const PRED_HIDE_PATHS: &str =
    "https://pawelkat.github.io/vault-ontology/ns#hidePathsFromNonMembers";
const PRED_HOST_SYNC_POLICY: &str = "https://pawelkat.github.io/vault-ontology/ns#hostSyncPolicy";
const PRED_FOLDER_PREFIX: &str = "https://pawelkat.github.io/vault-ontology/ns#folderPrefix";
const PRED_DEFAULT_AUDIENCE: &str = "https://pawelkat.github.io/vault-ontology/ns#defaultAudience";
const PRED_ALLOW_WIDENING: &str = "https://pawelkat.github.io/vault-ontology/ns#allowWidening";
const PRED_DEVICE_ID: &str = "https://pawelkat.github.io/vault-ontology/ns#deviceId";
const PRED_HOSTED_ON: &str = "https://pawelkat.github.io/vault-ontology/ns#hostedOn";
const PRED_RUNS_AS_WORKER: &str = "https://pawelkat.github.io/vault-ontology/zorg#runsAsWorker";

const HOST_SYNC_ALL_AGENTS: &str =
    "https://pawelkat.github.io/vault-ontology/ns#HostSyncAllAgentsAllowed";
const HOST_SYNC_ISOLATED_DIR: &str =
    "https://pawelkat.github.io/vault-ontology/ns#HostSyncIsolatedAgentDir";

const KNOWN_AGENT_CLASSES: &[&str] = &[
    "https://pawelkat.github.io/vault-ontology/zorg#ZorgAgent",
    "https://pawelkat.github.io/vault-ontology/zorg#AutonomousAgent",
    "https://pawelkat.github.io/vault-ontology/zorg#ChatProvider",
    "https://pawelkat.github.io/vault-ontology/zorg#ToolWorker",
    "https://pawelkat.github.io/vault-ontology/zorg#CodingAgent",
];

/// How many bytes of a large Markdown blob are inspected for YAML frontmatter.
pub const FRONTMATTER_SCAN_BYTES: usize = 16 * 1024;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum HostSyncPolicy {
    #[default]
    AllAgentsAllowed,
    IsolatedAgentDir,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum VisibilitySource {
    Explicit,
    InheritedFromFolder,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SecurityZone {
    pub iri: String,
    pub slug: Option<String>,
    pub is_universal: bool,
    pub hide_paths_from_non_members: bool,
    pub host_sync_policy: HostSyncPolicy,
    pub member_agents: BTreeSet<String>,
    pub member_devices: BTreeSet<String>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FolderVisibilityRule {
    pub iri: String,
    pub folder_prefix: String,
    pub default_audience: BTreeSet<String>,
    pub allow_widening: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ResolvedAudience {
    pub targets: BTreeSet<String>,
    pub source: VisibilitySource,
}

impl ResolvedAudience {
    pub fn universal(source: VisibilitySource) -> Self {
        let mut targets = BTreeSet::new();
        targets.insert(ZONE_ALL.to_string());
        ResolvedAudience { targets, source }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum PolicyError {
    UniversalCombinedWithNarrower { path: String },
    WideningDisallowed { path: String, folder_prefix: String },
    TurtleParse { source: String, message: String },
}

impl fmt::Display for PolicyError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            PolicyError::UniversalCombinedWithNarrower { path } => {
                write!(
                    f,
                    "{path}: audience combines universal zone (vid:zone-all) with a narrower target"
                )
            }
            PolicyError::WideningDisallowed {
                path,
                folder_prefix,
            } => {
                write!(
                    f,
                    "{path}: explicit audience widens past folder rule {folder_prefix:?} which sets allowWidening false"
                )
            }
            PolicyError::TurtleParse { source, message } => {
                write!(f, "parsing {source}: {message}")
            }
        }
    }
}

impl std::error::Error for PolicyError {}

/// Loaded security policy from the vault ontology.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Policy {
    pub zones: BTreeMap<String, SecurityZone>,
    pub rules: Vec<FolderVisibilityRule>,
    /// `vault:deviceId` -> device IRI (e.g. `"towerx"` -> `vid:towerx`).
    pub device_iris: BTreeMap<String, String>,
    /// device IRI -> set of `zorg:ZorgAgent` IRIs hosted on it.
    pub device_agents: BTreeMap<String, BTreeSet<String>>,
    /// All known `zorg:ZorgAgent` IRIs.
    pub known_agents: BTreeSet<String>,
}

impl Default for Policy {
    fn default() -> Self {
        Self::allow_all()
    }
}

impl Policy {
    /// Default open policy when no ontology files are loaded: everything
    /// resolves to `vid:zone-all`.
    pub fn allow_all() -> Self {
        let mut zones = BTreeMap::new();
        zones.insert(
            ZONE_ALL.to_string(),
            SecurityZone {
                iri: ZONE_ALL.to_string(),
                slug: Some("all".to_string()),
                is_universal: true,
                hide_paths_from_non_members: false,
                host_sync_policy: HostSyncPolicy::AllAgentsAllowed,
                member_agents: BTreeSet::new(),
                member_devices: BTreeSet::new(),
            },
        );
        let rules = vec![FolderVisibilityRule {
            iri: RULE_VAULT_ROOT.to_string(),
            folder_prefix: String::new(),
            default_audience: [ZONE_ALL.to_string()].into_iter().collect(),
            allow_widening: true,
        }];
        Policy {
            zones,
            rules,
            device_iris: BTreeMap::new(),
            device_agents: BTreeMap::new(),
            known_agents: BTreeSet::new(),
        }
    }

    /// Parse a set of `(source_name, turtle_text)` documents into a [`Policy`].
    pub fn from_turtle_sources(sources: &[(&str, &str)]) -> Result<Self, PolicyError> {
        let mut types: BTreeMap<String, BTreeSet<String>> = BTreeMap::new();
        let mut subclasses: BTreeMap<String, BTreeSet<String>> = BTreeMap::new();
        let mut zone_slugs: BTreeMap<String, String> = BTreeMap::new();
        let mut zone_universal: BTreeMap<String, bool> = BTreeMap::new();
        let mut zone_hide_paths: BTreeMap<String, bool> = BTreeMap::new();
        let mut zone_host_sync: BTreeMap<String, HostSyncPolicy> = BTreeMap::new();
        let mut zone_member_agents: BTreeMap<String, BTreeSet<String>> = BTreeMap::new();
        let mut zone_member_devices: BTreeMap<String, BTreeSet<String>> = BTreeMap::new();

        let mut rule_prefix: BTreeMap<String, String> = BTreeMap::new();
        let mut rule_default_aud: BTreeMap<String, BTreeSet<String>> = BTreeMap::new();
        let mut rule_allow_widening: BTreeMap<String, bool> = BTreeMap::new();

        let mut device_iris: BTreeMap<String, String> = BTreeMap::new();
        let mut hosted_on: BTreeMap<String, BTreeSet<String>> = BTreeMap::new();
        let mut runs_as_worker: BTreeSet<String> = BTreeSet::new();
        let mut referenced_agents: BTreeSet<String> = BTreeSet::new();

        for (name, ttl) in sources {
            let parser = TurtleParser::new().for_slice(ttl.as_bytes());
            for item in parser {
                let triple = item.map_err(|e| PolicyError::TurtleParse {
                    source: (*name).to_string(),
                    message: e.to_string(),
                })?;
                let NamedOrBlankNodeRef::NamedNode(subj) = triple.subject.as_ref() else {
                    continue;
                };
                let s = subj.as_str();
                let p = triple.predicate.as_str();
                match (p, triple.object.as_ref()) {
                    (RDF_TYPE, TermRef::NamedNode(o)) => {
                        types
                            .entry(s.to_string())
                            .or_default()
                            .insert(o.as_str().to_string());
                    }
                    (RDFS_SUBCLASS_OF, TermRef::NamedNode(o)) => {
                        subclasses
                            .entry(s.to_string())
                            .or_default()
                            .insert(o.as_str().to_string());
                    }
                    (PRED_ZONE_SLUG, TermRef::Literal(l)) => {
                        zone_slugs.insert(s.to_string(), l.value().to_string());
                    }
                    (PRED_IS_UNIVERSAL, TermRef::Literal(l)) => {
                        if let Some(b) = parse_xsd_bool(l.value()) {
                            zone_universal.insert(s.to_string(), b);
                        }
                    }
                    (PRED_HIDE_PATHS, TermRef::Literal(l)) => {
                        if let Some(b) = parse_xsd_bool(l.value()) {
                            zone_hide_paths.insert(s.to_string(), b);
                        }
                    }
                    (PRED_HOST_SYNC_POLICY, TermRef::NamedNode(o)) => {
                        let pol = match o.as_str() {
                            HOST_SYNC_ISOLATED_DIR => HostSyncPolicy::IsolatedAgentDir,
                            HOST_SYNC_ALL_AGENTS => HostSyncPolicy::AllAgentsAllowed,
                            _ => HostSyncPolicy::AllAgentsAllowed,
                        };
                        zone_host_sync.insert(s.to_string(), pol);
                    }
                    (PRED_HAS_MEMBER_AGENT, TermRef::NamedNode(o)) => {
                        zone_member_agents
                            .entry(s.to_string())
                            .or_default()
                            .insert(o.as_str().to_string());
                        referenced_agents.insert(o.as_str().to_string());
                    }
                    (PRED_HAS_MEMBER_DEVICE, TermRef::NamedNode(o)) => {
                        zone_member_devices
                            .entry(s.to_string())
                            .or_default()
                            .insert(o.as_str().to_string());
                    }
                    (PRED_FOLDER_PREFIX, TermRef::Literal(l)) => {
                        rule_prefix.insert(s.to_string(), l.value().to_string());
                    }
                    (PRED_DEFAULT_AUDIENCE, TermRef::NamedNode(o)) => {
                        rule_default_aud
                            .entry(s.to_string())
                            .or_default()
                            .insert(o.as_str().to_string());
                    }
                    (PRED_ALLOW_WIDENING, TermRef::Literal(l)) => {
                        if let Some(b) = parse_xsd_bool(l.value()) {
                            rule_allow_widening.insert(s.to_string(), b);
                        }
                    }
                    (PRED_DEVICE_ID, TermRef::Literal(l)) => {
                        device_iris.insert(l.value().to_string(), s.to_string());
                    }
                    (PRED_HOSTED_ON, TermRef::NamedNode(o)) => {
                        hosted_on
                            .entry(s.to_string())
                            .or_default()
                            .insert(o.as_str().to_string());
                    }
                    (PRED_RUNS_AS_WORKER, TermRef::NamedNode(_)) => {
                        runs_as_worker.insert(s.to_string());
                    }
                    _ => {}
                }
            }
        }

        // Collect all classes that are zorg:ZorgAgent or subclasses of it.
        let mut agent_classes: BTreeSet<String> = KNOWN_AGENT_CLASSES
            .iter()
            .map(|c| (*c).to_string())
            .collect();
        let mut changed = true;
        while changed {
            changed = false;
            for (sub, supers) in &subclasses {
                if !agent_classes.contains(sub)
                    && supers.iter().any(|sup| agent_classes.contains(sup))
                {
                    agent_classes.insert(sub.clone());
                    changed = true;
                }
            }
        }

        let mut known_agents = referenced_agents;
        for (subj, ts) in &types {
            if ts.iter().any(|t| agent_classes.contains(t)) {
                known_agents.insert(subj.clone());
            }
        }
        for subj in runs_as_worker {
            known_agents.insert(subj);
        }

        let mut device_agents: BTreeMap<String, BTreeSet<String>> = BTreeMap::new();
        for (subj, hosts) in &hosted_on {
            if known_agents.contains(subj) {
                for host in hosts {
                    device_agents
                        .entry(host.clone())
                        .or_default()
                        .insert(subj.clone());
                }
            }
        }

        // Build SecurityZones.
        let mut zones: BTreeMap<String, SecurityZone> = BTreeMap::new();
        for (subj, ts) in &types {
            if !ts.contains(CLASS_SECURITY_ZONE) {
                continue;
            }
            let is_universal = zone_universal
                .get(subj)
                .copied()
                .unwrap_or_else(|| subj == ZONE_ALL);
            let hide_paths = zone_hide_paths.get(subj).copied().unwrap_or(!is_universal);
            zones.insert(
                subj.clone(),
                SecurityZone {
                    iri: subj.clone(),
                    slug: zone_slugs.remove(subj),
                    is_universal,
                    hide_paths_from_non_members: hide_paths,
                    host_sync_policy: zone_host_sync
                        .get(subj)
                        .copied()
                        .unwrap_or(HostSyncPolicy::AllAgentsAllowed),
                    member_agents: zone_member_agents.remove(subj).unwrap_or_default(),
                    member_devices: zone_member_devices.remove(subj).unwrap_or_default(),
                },
            );
        }
        // Always ensure built-in vid:zone-all exists.
        zones
            .entry(ZONE_ALL.to_string())
            .or_insert_with(|| SecurityZone {
                iri: ZONE_ALL.to_string(),
                slug: Some("all".to_string()),
                is_universal: true,
                hide_paths_from_non_members: false,
                host_sync_policy: HostSyncPolicy::AllAgentsAllowed,
                member_agents: BTreeSet::new(),
                member_devices: BTreeSet::new(),
            });

        // Build FolderVisibilityRules.
        let mut rules: Vec<FolderVisibilityRule> = Vec::new();
        for (subj, ts) in &types {
            if !ts.contains(CLASS_FOLDER_RULE) {
                continue;
            }
            let Some(prefix) = rule_prefix.get(subj) else {
                continue;
            };
            let default_audience = rule_default_aud
                .remove(subj)
                .filter(|s| !s.is_empty())
                .unwrap_or_else(|| [ZONE_ALL.to_string()].into_iter().collect());
            rules.push(FolderVisibilityRule {
                iri: subj.clone(),
                folder_prefix: normalize_folder_prefix(prefix),
                default_audience,
                allow_widening: rule_allow_widening.get(subj).copied().unwrap_or(true),
            });
        }
        // Ensure a root fallback rule exists if none had prefix "".
        if !rules.iter().any(|r| r.folder_prefix.is_empty()) {
            rules.push(FolderVisibilityRule {
                iri: RULE_VAULT_ROOT.to_string(),
                folder_prefix: String::new(),
                default_audience: [ZONE_ALL.to_string()].into_iter().collect(),
                allow_widening: true,
            });
        }
        // Deterministic ordering: longest prefix first, then by IRI.
        rules.sort_by(|a, b| {
            b.folder_prefix
                .len()
                .cmp(&a.folder_prefix.len())
                .then_with(|| a.iri.cmp(&b.iri))
        });

        Ok(Policy {
            zones,
            rules,
            device_iris,
            device_agents,
            known_agents,
        })
    }

    /// Strict variant of [`Self::load_from_dir`]: returns `Ok(None)` when no
    /// policy Turtle files exist, `Ok(Some((policy, file_count)))` when loaded,
    /// or `Err` on parse failure. Never silently falls back to allow-all.
    pub fn load_from_dir_strict(ontology_dir: &Path) -> Result<Option<(Self, usize)>, PolicyError> {
        if !ontology_dir.is_dir() {
            return Ok(None);
        }
        let mut files: Vec<(String, String)> = Vec::new();
        collect_ttl_files(&ontology_dir.join("instances"), &mut files);
        let zorg_ttl = ontology_dir.join("ontology").join("zorg.ttl");
        if zorg_ttl.is_file() {
            if let Ok(text) = fs::read_to_string(&zorg_ttl) {
                files.push((zorg_ttl.display().to_string(), text));
            }
        }
        if files.is_empty() {
            return Ok(None);
        }
        let count = files.len();
        let refs: Vec<(&str, &str)> = files
            .iter()
            .map(|(n, s)| (n.as_str(), s.as_str()))
            .collect();
        Ok(Some((Self::from_turtle_sources(&refs)?, count)))
    }

    /// Strict variant of [`Self::load_from_store`]: returns `Ok(None)` when no
    /// live policy files are stored yet, `Ok(Some((policy, file_count)))` when
    /// loaded cleanly, or `Err` on parse failure. Never falls back to allow-all.
    pub fn load_from_store_strict(store: &HubStore) -> Result<Option<(Self, usize)>, PolicyError> {
        let mut paths: Vec<String> = store
            .stamps()
            .filter(|st| !st.deleted && is_policy_path(&st.path))
            .map(|st| st.path.clone())
            .collect();
        paths.sort();
        if paths.is_empty() {
            return Ok(None);
        }
        let mut files: Vec<(String, String)> = Vec::new();
        for p in paths {
            if let Ok(Some(ev)) = store.get(&p) {
                let bytes = if let Some(c) = ev.content {
                    Some(c)
                } else if ev.is_blob_ref() {
                    fs::read(store.blobs().path(&ev.stamp.sha256)).ok()
                } else {
                    None
                };
                if let Some(b) = bytes {
                    if let Ok(text) = String::from_utf8(b) {
                        files.push((p, text));
                    }
                }
            }
        }
        if files.is_empty() {
            return Ok(None);
        }
        let count = files.len();
        let refs: Vec<(&str, &str)> = files
            .iter()
            .map(|(n, s)| (n.as_str(), s.as_str()))
            .collect();
        Ok(Some((Self::from_turtle_sources(&refs)?, count)))
    }

    /// Load policy from an `Ontology/` directory on disk. Missing directory
    /// or missing files fall back to [`Policy::allow_all`].
    pub fn load_from_dir(ontology_dir: &Path) -> Result<Self, PolicyError> {
        if !ontology_dir.is_dir() {
            return Ok(Self::allow_all());
        }
        let mut files: Vec<(String, String)> = Vec::new();
        collect_ttl_files(&ontology_dir.join("instances"), &mut files);
        let zorg_ttl = ontology_dir.join("ontology").join("zorg.ttl");
        if zorg_ttl.is_file() {
            if let Ok(text) = fs::read_to_string(&zorg_ttl) {
                files.push((zorg_ttl.display().to_string(), text));
            }
        }
        if files.is_empty() {
            return Ok(Self::allow_all());
        }
        let refs: Vec<(&str, &str)> = files
            .iter()
            .map(|(n, s)| (n.as_str(), s.as_str()))
            .collect();
        Self::from_turtle_sources(&refs)
    }

    /// Load policy from the `Ontology/` Turtle files currently stored in
    /// [`HubStore`]. Returns [`Policy::allow_all`] if none are stored yet.
    pub fn load_from_store(store: &HubStore) -> Result<Self, PolicyError> {
        let mut paths: Vec<String> = store
            .stamps()
            .filter(|st| !st.deleted && is_policy_path(&st.path))
            .map(|st| st.path.clone())
            .collect();
        paths.sort();
        if paths.is_empty() {
            return Ok(Self::allow_all());
        }
        let mut files: Vec<(String, String)> = Vec::new();
        for p in paths {
            if let Ok(Some(ev)) = store.get(&p) {
                let bytes = if let Some(c) = ev.content {
                    Some(c)
                } else if ev.is_blob_ref() {
                    fs::read(store.blobs().path(&ev.stamp.sha256)).ok()
                } else {
                    None
                };
                if let Some(b) = bytes {
                    if let Ok(text) = String::from_utf8(b) {
                        files.push((p, text));
                    }
                }
            }
        }
        if files.is_empty() {
            return Ok(Self::allow_all());
        }
        let refs: Vec<(&str, &str)> = files
            .iter()
            .map(|(n, s)| (n.as_str(), s.as_str()))
            .collect();
        Self::from_turtle_sources(&refs)
    }

    /// Find the deepest matching [`FolderVisibilityRule`] for `path`.
    pub fn deepest_rule(&self, path: &str) -> Option<&FolderVisibilityRule> {
        // `rules` is sorted longest prefix first.
        self.rules
            .iter()
            .find(|r| r.folder_prefix.is_empty() || path.starts_with(&r.folder_prefix))
    }

    /// True if `iri` refers to a universal zone (such as `vid:zone-all`).
    pub fn is_universal_target(&self, iri: &str) -> bool {
        self.zones
            .get(iri)
            .map(|z| z.is_universal)
            .unwrap_or_else(|| iri == ZONE_ALL)
    }

    /// True if `audience` includes a universal zone.
    pub fn is_universal(&self, audience: &ResolvedAudience) -> bool {
        audience.targets.iter().any(|t| self.is_universal_target(t))
    }

    /// True if paths should be hidden from non-members for `audience`.
    /// Default is `true` for non-universal targets and `false` for
    /// `vid:zone-all`.
    pub fn hide_paths_for(&self, audience: &ResolvedAudience) -> bool {
        if self.is_universal(audience) {
            return false;
        }
        audience.targets.iter().any(|t| {
            self.zones
                .get(t)
                .map(|z| z.hide_paths_from_non_members)
                .unwrap_or(true)
        })
    }

    /// Resolve the audience of one note, returning validation errors for
    /// invalid combinations (`vid:zone-all` + narrower) or disallowed widening.
    pub fn resolve_note(
        &self,
        path: &str,
        content: Option<&[u8]>,
    ) -> Result<ResolvedAudience, PolicyError> {
        // Secrets belong exclusively to the zone named by their folder.
        // No folder rule or frontmatter can widen this audience.
        if crate::secret_sync::is_secret_path(path) {
            return Ok(self.secret_audience(path, content));
        }
        let rule = self.deepest_rule(path);
        let default_targets = self.folder_default_targets(path, rule);

        // Frontmatter override only applies to Markdown notes.
        let explicit = if is_markdown_path(path) {
            content
                .and_then(|b| std::str::from_utf8(b).ok())
                .and_then(parse_frontmatter_audience)
        } else {
            None
        };

        let Some(explicit) = explicit else {
            if default_targets.len() > 1
                && default_targets.iter().any(|t| self.is_universal_target(t))
            {
                return Err(PolicyError::UniversalCombinedWithNarrower {
                    path: path.to_string(),
                });
            }
            return Ok(ResolvedAudience {
                targets: default_targets,
                source: VisibilitySource::InheritedFromFolder,
            });
        };

        // Reject universal zone combined with a narrower zone/agent.
        if explicit.len() > 1 && explicit.iter().any(|t| self.is_universal_target(t)) {
            return Err(PolicyError::UniversalCombinedWithNarrower {
                path: path.to_string(),
            });
        }

        // Enforce allowWidening: false on the deepest matching folder rule.
        if let Some(r) = rule {
            if !r.allow_widening && !self.is_subset_of(&explicit, &default_targets) {
                return Err(PolicyError::WideningDisallowed {
                    path: path.to_string(),
                    folder_prefix: r.folder_prefix.clone(),
                });
            }
        }

        Ok(ResolvedAudience {
            targets: explicit,
            source: VisibilitySource::Explicit,
        })
    }

    /// Fail-closed audience resolution for runtime sync. Invalid frontmatter
    /// logs a warning and falls back to the narrower restriction instead of
    /// leaking content.
    pub fn effective_audience(&self, path: &str, content: Option<&[u8]>) -> ResolvedAudience {
        match self.resolve_note(path, content) {
            Ok(a) => a,
            Err(PolicyError::UniversalCombinedWithNarrower { .. }) => {
                tracing::warn!(
                    "{path}: audience combines vid:zone-all with narrower target; dropping vid:zone-all (fail-closed)"
                );
                let explicit = content
                    .and_then(|b| std::str::from_utf8(b).ok())
                    .and_then(parse_frontmatter_audience)
                    .unwrap_or_default();
                let narrowed: BTreeSet<String> = explicit
                    .into_iter()
                    .filter(|t| !self.is_universal_target(t))
                    .collect();
                if narrowed.is_empty() {
                    let rule = self.deepest_rule(path);
                    ResolvedAudience {
                        targets: self.folder_default_targets(path, rule),
                        source: VisibilitySource::InheritedFromFolder,
                    }
                } else {
                    ResolvedAudience {
                        targets: narrowed,
                        source: VisibilitySource::Explicit,
                    }
                }
            }
            Err(PolicyError::WideningDisallowed { folder_prefix, .. }) => {
                tracing::warn!(
                    "{path}: explicit audience widens past {folder_prefix:?} (allowWidening false); enforcing folder default"
                );
                let rule = self.deepest_rule(path);
                ResolvedAudience {
                    targets: self.folder_default_targets(path, rule),
                    source: VisibilitySource::InheritedFromFolder,
                }
            }
            Err(e) => {
                tracing::warn!("{path}: policy resolution error ({e}); using folder default");
                let rule = self.deepest_rule(path);
                ResolvedAudience {
                    targets: self.folder_default_targets(path, rule),
                    source: VisibilitySource::InheritedFromFolder,
                }
            }
        }
    }

    /// Whether `device_id` (e.g. `"towerx"`, `"s24"`, `"box"`) may receive
    /// a note with `audience`.
    pub fn is_device_allowed(&self, device_id: &str, audience: &ResolvedAudience) -> bool {
        self.targets_allow_device(device_id, &audience.targets)
    }

    fn targets_allow_device(&self, device_id: &str, targets: &BTreeSet<String>) -> bool {
        if targets.iter().any(|t| self.is_universal_target(t)) {
            return true;
        }
        let Some(dev_iri) = self.resolve_device_iri(device_id) else {
            return false;
        };

        // 1. Explicit device membership on any zone in targets.
        for t in targets {
            if let Some(z) = self.zones.get(t) {
                if z.member_devices.contains(dev_iri.as_str()) {
                    return true;
                }
            }
        }

        // 2. Agent-level membership under Phase 1 (HostSyncAllAgentsAllowed):
        //    every agent hosted on dev_iri must be allowed by targets (either
        //    directly named in targets or a member of a zone in targets).
        let Some(hosted) = self.device_agents.get(dev_iri.as_str()) else {
            return false;
        };
        if hosted.is_empty() {
            return false;
        }
        hosted
            .iter()
            .all(|agent| self.targets_allow_agent(agent, targets))
    }

    fn targets_allow_agent(&self, agent_iri: &str, targets: &BTreeSet<String>) -> bool {
        if targets.iter().any(|t| self.is_universal_target(t)) {
            return true;
        }
        if targets.contains(agent_iri) {
            return true;
        }
        targets.iter().any(|t| {
            self.zones.get(t).is_some_and(|z| {
                z.member_agents.contains(agent_iri)
                    || self.device_agents.iter().any(|(dev, agents)| {
                        agents.contains(agent_iri) && z.member_devices.contains(dev)
                    })
            })
        })
    }

    fn resolve_device_iri(&self, device_id: &str) -> Option<String> {
        if device_id.is_empty() || device_id == crate::net::UNKNOWN_REQUESTER {
            return None;
        }
        if let Some(iri) = self.device_iris.get(device_id) {
            return Some(iri.clone());
        }
        // Fallback: if a zone references vid:<device_id> directly even without
        // a devices.ttl entry, recognize it.
        let candidate = format!("{VID_NS}{device_id}");
        if self.device_agents.contains_key(&candidate)
            || self
                .zones
                .values()
                .any(|z| z.member_devices.contains(&candidate))
        {
            return Some(candidate);
        }
        None
    }

    /// True if every agent and every device allowed by `candidate` is also
    /// allowed by `bound` (used to enforce `vault:allowWidening false`).
    fn is_subset_of(&self, candidate: &BTreeSet<String>, bound: &BTreeSet<String>) -> bool {
        if bound.iter().any(|t| self.is_universal_target(t)) {
            return true;
        }
        if candidate.iter().any(|t| self.is_universal_target(t)) {
            return false;
        }
        // Any unknown target in candidate not present in bound could widen.
        for t in candidate {
            if !bound.contains(t) && !self.zones.contains_key(t) && !self.known_agents.contains(t) {
                return false;
            }
        }
        // Check all known agents.
        let mut all_agents: BTreeSet<&str> = self.known_agents.iter().map(String::as_str).collect();
        for z in self.zones.values() {
            for a in &z.member_agents {
                all_agents.insert(a.as_str());
            }
        }
        for a in all_agents {
            if self.targets_allow_agent(a, candidate) && !self.targets_allow_agent(a, bound) {
                return false;
            }
        }
        // Check all known devices.
        let mut all_device_ids: BTreeSet<String> = self.device_iris.keys().cloned().collect();
        for z in self.zones.values() {
            for d in &z.member_devices {
                if let Some(slug) = d.strip_prefix(VID_NS) {
                    all_device_ids.insert(slug.to_string());
                }
            }
        }
        for dev in &all_device_ids {
            if self.targets_allow_device(dev, candidate) && !self.targets_allow_device(dev, bound) {
                return false;
            }
        }
        true
    }

    fn folder_default_targets(
        &self,
        path: &str,
        rule: Option<&FolderVisibilityRule>,
    ) -> BTreeSet<String> {
        // Built-in Ontology/instances/zones/<zoneSlug>/ partition if no more
        // specific explicit folder rule overrides it.
        if let Some(rest) = path.strip_prefix("Ontology/instances/zones/") {
            if let Some((slug, _)) = rest.split_once('/') {
                let zone_prefix = format!("Ontology/instances/zones/{slug}/");
                let explicit_deeper =
                    rule.is_some_and(|r| r.folder_prefix.len() >= zone_prefix.len());
                if !explicit_deeper {
                    if let Some(z) = self
                        .zones
                        .values()
                        .find(|z| z.slug.as_deref() == Some(slug))
                    {
                        return [z.iri.clone()].into_iter().collect();
                    }
                }
            }
        }
        rule.map(|r| r.default_audience.clone())
            .filter(|s| !s.is_empty())
            .unwrap_or_else(|| [ZONE_ALL.to_string()].into_iter().collect())
    }
}

/// Hub-side cache of resolved audiences for every stored path, preserving
/// previous audiences across tombstones and inheriting original audiences for
/// conflict copies.
#[derive(Debug, Default)]
pub struct HubAudiences {
    pub policy: Policy,
    audiences: BTreeMap<String, ResolvedAudience>,
}

impl HubAudiences {
    pub fn new(policy: Policy) -> Self {
        HubAudiences {
            policy,
            audiences: BTreeMap::new(),
        }
    }

    /// Rebuild the audience cache for every path currently in `store`.
    /// Non-conflict notes are resolved first so conflict copies inherit their
    /// original note's resolved audience.
    pub fn rebuild_from_store(&mut self, store: &HubStore) {
        let mut live_regular: Vec<String> = Vec::new();
        let mut live_conflicts: Vec<String> = Vec::new();
        let mut tombstones: Vec<String> = Vec::new();

        for st in store.stamps() {
            if st.deleted {
                tombstones.push(st.path.clone());
            } else if conflict::is_conflict_copy(&st.path) {
                live_conflicts.push(st.path.clone());
            } else {
                live_regular.push(st.path.clone());
            }
        }

        let old = std::mem::take(&mut self.audiences);

        for p in live_regular {
            if crate::secret_sync::is_secret_path(&p) {
                let aud = self.policy.stored_secret_audience(&p, store);
                self.audiences.insert(p, aud);
                continue;
            }
            if let Ok(Some(ev)) = store.get(&p) {
                let bytes = read_event_head(&ev, store);
                let aud = self.policy.effective_audience(&p, bytes.as_deref());
                self.audiences.insert(p, aud);
            }
        }

        for p in live_conflicts {
            if crate::secret_sync::is_secret_path(&p) {
                let aud = self.policy.stored_secret_audience(&p, store);
                self.audiences.insert(p, aud);
                continue;
            }
            if let Ok(Some(ev)) = store.get(&p) {
                let aud = self.resolve_conflict_from_store(&ev, store);
                self.audiences.insert(p, aud);
            }
        }

        for p in tombstones {
            if crate::secret_sync::is_secret_path(&p) {
                let aud = self.policy.stored_secret_audience(&p, store);
                self.audiences.insert(p, aud);
                continue;
            }
            if let Some(prev) = old.get(&p) {
                self.audiences.insert(p, prev.clone());
            } else if let Some(orig) = conflict::original_path_of(&p) {
                if let Some(orig_aud) = self.audiences.get(&orig).cloned() {
                    self.audiences.insert(p, orig_aud);
                    continue;
                }
                let aud = self.policy.effective_audience(&p, None);
                self.audiences.insert(p, aud);
            } else {
                let aud = self.policy.effective_audience(&p, None);
                self.audiences.insert(p, aud);
            }
        }
    }

    /// Update the cached audience when `ev` is stored by the hub.
    pub fn on_stored(&mut self, ev: &NoteEvent, store: &HubStore) {
        let path = &ev.stamp.path;
        if crate::secret_sync::is_secret_path(path) {
            let aud = self.policy.stored_secret_audience(path, store);
            self.audiences.insert(path.clone(), aud);
            return;
        }

        if ev.stamp.deleted {
            // Preserve the last known audience so tombstones of restricted
            // notes never leak to unauthorized peers.
            if !self.audiences.contains_key(path) {
                let aud = self.policy.effective_audience(path, None);
                self.audiences.insert(path.clone(), aud);
            }
            return;
        }

        if let Some(orig) = conflict_origin_of(ev) {
            if let Some(orig_aud) = self.audiences.get(&orig).cloned() {
                self.audiences.insert(path.clone(), orig_aud);
                return;
            }
        }

        let bytes = read_event_head(ev, store);
        let aud = self.policy.effective_audience(path, bytes.as_deref());
        self.audiences.insert(path.clone(), aud.clone());

        // Propagate audience changes on an original note to its existing
        // conflict copies so conflict copies always inherit the original's
        // current audience.
        let children: Vec<String> = self
            .audiences
            .keys()
            .filter(|k| !crate::secret_sync::is_secret_path(k))
            .filter(|k| conflict::original_path_of(k).as_deref() == Some(path.as_str()))
            .cloned()
            .collect();
        for child in children {
            self.audiences.insert(child, aud.clone());
        }
    }

    /// Look up the resolved audience for `path`, falling back to folder rules
    /// if `path` is not cached.
    pub fn audience_of(&self, path: &str) -> ResolvedAudience {
        if crate::secret_sync::is_secret_path(path) && !self.audiences.contains_key(path) {
            return self.policy.effective_audience(path, None);
        }
        if let Some(a) = self.audiences.get(path) {
            return a.clone();
        }
        if let Some(orig) = conflict::original_path_of(path) {
            if let Some(a) = self.audiences.get(&orig) {
                return a.clone();
            }
        }
        self.policy.effective_audience(path, None)
    }

    /// Whether `device_id` is allowed to access `path`.
    pub fn is_allowed(&self, device_id: &str, path: &str) -> bool {
        let aud = self.audience_of(path);
        if crate::secret_sync::is_secret_path(path) && aud.targets.is_empty() {
            tracing::warn!(
                "{}: refusing to distribute secret to {}: unknown zone or content is not age ciphertext",
                path.escape_debug(),
                device_id
            );
            return false;
        }
        self.policy.is_device_allowed(device_id, &aud)
    }

    /// Whether paths should be hidden from non-members for `path`.
    pub fn hide_paths(&self, path: &str) -> bool {
        let aud = self.audience_of(path);
        self.policy.hide_paths_for(&aud)
    }

    fn resolve_conflict_from_store(&self, ev: &NoteEvent, store: &HubStore) -> ResolvedAudience {
        if let Some(orig) = conflict_origin_of(ev) {
            if let Some(orig_aud) = self.audiences.get(&orig) {
                return orig_aud.clone();
            }
        }
        let bytes = read_event_head(ev, store);
        self.policy
            .effective_audience(&ev.stamp.path, bytes.as_deref())
    }
}

/// Original note path if `ev` is a conflict copy (via `ConflictInfo.of` or
/// the conflict filename pattern).
pub fn conflict_origin_of(ev: &NoteEvent) -> Option<String> {
    if let Some(c) = &ev.conflict {
        return Some(c.of.clone());
    }
    conflict::original_path_of(&ev.stamp.path)
}

/// Read inline content or the first [`FRONTMATTER_SCAN_BYTES`] of a stored
/// Markdown blob so frontmatter can be parsed without loading huge blobs.
fn read_event_head(ev: &NoteEvent, store: &HubStore) -> Option<Vec<u8>> {
    if let Some(c) = &ev.content {
        return Some(c.clone());
    }
    if ev.is_blob_ref() && is_markdown_path(&ev.stamp.path) {
        let mut f = fs::File::open(store.blobs().path(&ev.stamp.sha256)).ok()?;
        let mut buf = vec![0u8; FRONTMATTER_SCAN_BYTES];
        let n = f.read(&mut buf).ok()?;
        buf.truncate(n);
        return Some(buf);
    }
    None
}

/// Read up to [`FRONTMATTER_SCAN_BYTES`] from a local file for frontmatter
/// inspection.
pub fn read_file_head(path: &Path) -> io::Result<Vec<u8>> {
    let mut f = fs::File::open(path)?;
    let mut buf = vec![0u8; FRONTMATTER_SCAN_BYTES];
    let n = f.read(&mut buf)?;
    buf.truncate(n);
    Ok(buf)
}

/// `true` for vault-relative paths that contribute to the security policy.
pub fn is_policy_path(rel: &str) -> bool {
    if !rel.ends_with(".ttl") {
        return false;
    }
    rel == "Ontology/ontology/zorg.ttl" || rel.starts_with("Ontology/instances/")
}

/// `true` for Markdown notes whose YAML frontmatter may carry `audience_ids`.
pub fn is_markdown_path(rel: &str) -> bool {
    rel.rsplit('.')
        .next()
        .is_some_and(|ext| ext.eq_ignore_ascii_case("md") || ext.eq_ignore_ascii_case("markdown"))
}

/// Expand a `vid:`, `vault:`, or `zorg:` CURIE (or accept a full IRI).
pub fn expand_curie(raw: &str) -> Option<String> {
    let trimmed = strip_quotes(raw.trim());
    if trimmed.is_empty() {
        return None;
    }
    if trimmed.starts_with("https://")
        || trimmed.starts_with("http://")
        || trimmed.starts_with("urn:")
    {
        return Some(trimmed.to_string());
    }
    if let Some(rest) = trimmed.strip_prefix("vid:") {
        return (!rest.is_empty()).then(|| format!("{VID_NS}{rest}"));
    }
    if let Some(rest) = trimmed.strip_prefix("vault:") {
        return (!rest.is_empty()).then(|| format!("{VAULT_NS}{rest}"));
    }
    if let Some(rest) = trimmed.strip_prefix("zorg:") {
        return (!rest.is_empty()).then(|| format!("{ZORG_NS}{rest}"));
    }
    None
}

/// Parse `audience_ids` (YAML list or scalar) or `audience_id` (scalar or
/// list) from YAML frontmatter at the start of a Markdown document.
/// Returns `None` when neither key is present (or when both are empty).
pub fn parse_frontmatter_audience(markdown: &str) -> Option<BTreeSet<String>> {
    let text = markdown.strip_prefix('\u{feff}').unwrap_or(markdown);
    let mut lines = text.lines();
    let first = lines.next()?;
    if first.trim() != "---" {
        return None;
    }

    let mut fm_lines = Vec::new();
    let mut closed = false;
    for line in lines {
        let trimmed = line.trim();
        if trimmed == "---" || trimmed == "..." {
            closed = true;
            break;
        }
        fm_lines.push(line);
    }
    if !closed {
        return None;
    }

    let mut targets = BTreeSet::new();
    let mut i = 0;
    while i < fm_lines.len() {
        let line = fm_lines[i];
        // Only top-level keys (not indented).
        if line.starts_with(' ') || line.starts_with('\t') || line.trim().starts_with('#') {
            i += 1;
            continue;
        }
        let Some((key, rest)) = line.split_once(':') else {
            i += 1;
            continue;
        };
        let key = key.trim();
        if key != "audience_ids" && key != "audience_id" {
            i += 1;
            continue;
        }
        let val = strip_inline_comment(rest).trim();
        if val.starts_with('[') && val.ends_with(']') {
            let inner = &val[1..val.len() - 1];
            for item in inner.split(',') {
                if let Some(iri) = expand_curie(item) {
                    targets.insert(iri);
                }
            }
            i += 1;
        } else if !val.is_empty() {
            if let Some(iri) = expand_curie(val) {
                targets.insert(iri);
            }
            i += 1;
        } else {
            // Block list items on following indented lines: `  - vid:zone-pawel`
            i += 1;
            while i < fm_lines.len() {
                let item_line = fm_lines[i];
                let t = item_line.trim();
                if t.is_empty() || t.starts_with('#') {
                    i += 1;
                    continue;
                }
                if !item_line.starts_with(' ')
                    && !item_line.starts_with('\t')
                    && !t.starts_with('-')
                {
                    break;
                }
                if let Some(after_dash) = t.strip_prefix('-') {
                    let v = strip_inline_comment(after_dash).trim();
                    if let Some(iri) = expand_curie(v) {
                        targets.insert(iri);
                    }
                    i += 1;
                } else {
                    break;
                }
            }
        }
    }

    (!targets.is_empty()).then_some(targets)
}

fn strip_quotes(s: &str) -> &str {
    if s.len() >= 2
        && ((s.starts_with('"') && s.ends_with('"')) || (s.starts_with('\'') && s.ends_with('\'')))
    {
        &s[1..s.len() - 1]
    } else {
        s
    }
}

fn strip_inline_comment(s: &str) -> &str {
    let mut in_single = false;
    let mut in_double = false;
    let bytes = s.as_bytes();
    for (idx, &b) in bytes.iter().enumerate() {
        match b {
            b'\'' if !in_double => in_single = !in_single,
            b'"' if !in_single => in_double = !in_double,
            b'#' if !in_single
                && !in_double
                && (idx == 0 || bytes[idx - 1].is_ascii_whitespace()) =>
            {
                return &s[..idx];
            }
            _ => {}
        }
    }
    s
}

fn parse_xsd_bool(s: &str) -> Option<bool> {
    match s.trim() {
        "true" | "1" => Some(true),
        "false" | "0" => Some(false),
        _ => None,
    }
}

fn normalize_folder_prefix(prefix: &str) -> String {
    if prefix.is_empty() {
        String::new()
    } else if prefix.ends_with('/') {
        prefix.to_string()
    } else {
        format!("{prefix}/")
    }
}

fn collect_ttl_files(dir: &Path, out: &mut Vec<(String, String)>) {
    let Ok(entries) = fs::read_dir(dir) else {
        return;
    };
    let mut paths: Vec<_> = entries.flatten().map(|e| e.path()).collect();
    paths.sort();
    for p in paths {
        if p.is_dir() {
            collect_ttl_files(&p, out);
        } else if p.extension().and_then(|e| e.to_str()) == Some("ttl") {
            if let Ok(text) = fs::read_to_string(&p) {
                out.push((p.display().to_string(), text));
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const SAMPLE_DEVICES: &str = r#"
@prefix rdfs:  <http://www.w3.org/2000/01/rdf-schema#> .
@prefix vault: <https://pawelkat.github.io/vault-ontology/ns#> .
@prefix zorg:  <https://pawelkat.github.io/vault-ontology/zorg#> .
@prefix vid:   <https://pawelkat.github.io/vault-ontology/id/> .

vid:s24 a vault:Device, zorg:Phone ; vault:deviceId "s24" .
vid:latitude a vault:Device, zorg:Laptop ; vault:deviceId "latitude" .
vid:towerx a vault:Device, zorg:Server ; vault:deviceId "towerx" .
vid:box a vault:Device, zorg:CloudHost ; vault:deviceId "box" .
vid:desktop-sdf3lgo a vault:Device, zorg:ZorgMember ;
    vault:deviceId "desktop-sdf3lgo" ;
    zorg:assimilationStatus zorg:Candidate .
"#;

    const SAMPLE_AGENTS: &str = r#"
@prefix vault: <https://pawelkat.github.io/vault-ontology/ns#> .
@prefix zorg:  <https://pawelkat.github.io/vault-ontology/zorg#> .
@prefix vid:   <https://pawelkat.github.io/vault-ontology/id/> .

vid:agent-towerx-qwen a zorg:ChatProvider ;
    vault:hostedOn vid:towerx ;
    zorg:runsAsWorker vid:worker-towerx-qwen .

vid:agent-towerx-grok a zorg:AutonomousAgent ;
    vault:hostedOn vid:towerx ;
    zorg:runsAsWorker vid:worker-towerx-grok .

vid:agent-latitude-grok a zorg:AutonomousAgent ;
    vault:hostedOn vid:latitude ;
    zorg:runsAsWorker vid:worker-latitude-grok .

vid:agent-s24-grok4 a zorg:AutonomousAgent ;
    vault:hostedOn vid:s24 ;
    zorg:runsAsWorker vid:worker-s24-grok4 .
"#;

    const SAMPLE_SECURITY: &str = r#"
@prefix rdfs:  <http://www.w3.org/2000/01/rdf-schema#> .
@prefix vault: <https://pawelkat.github.io/vault-ontology/ns#> .
@prefix vid:   <https://pawelkat.github.io/vault-ontology/id/> .

vid:zone-all a vault:SecurityZone ;
    vault:zoneSlug "all" ;
    vault:isUniversalZone true ;
    vault:hidePathsFromNonMembers false .

vid:zone-pawel a vault:SecurityZone ;
    vault:zoneSlug "pawel" ;
    vault:hidePathsFromNonMembers true ;
    vault:hasMemberDevice vid:s24, vid:latitude, vid:box ;
    vault:hasMemberAgent vid:agent-towerx-qwen, vid:agent-towerx-grok .

vid:zone-qwen-only a vault:SecurityZone ;
    vault:zoneSlug "qwen-only" ;
    vault:hidePathsFromNonMembers true ;
    vault:hostSyncPolicy vault:HostSyncAllAgentsAllowed ;
    vault:hasMemberAgent vid:agent-towerx-qwen .

vid:zone-simon-infra a vault:SecurityZone ;
    vault:zoneSlug "simon-infra" ;
    vault:hidePathsFromNonMembers true ;
    vault:hasMemberDevice vid:desktop-sdf3lgo, vid:box .

vid:rule-vault-root a vault:FolderVisibilityRule ;
    vault:folderPrefix "" ;
    vault:defaultAudience vid:zone-all ;
    vault:allowWidening true .

vid:rule-private a vault:FolderVisibilityRule ;
    vault:folderPrefix "Private/" ;
    vault:defaultAudience vid:zone-pawel ;
    vault:allowWidening true .

vid:rule-strict a vault:FolderVisibilityRule ;
    vault:folderPrefix "Private/Strict/" ;
    vault:defaultAudience vid:zone-pawel ;
    vault:allowWidening false .
"#;

    fn sample_policy() -> Policy {
        Policy::from_turtle_sources(&[
            ("devices.ttl", SAMPLE_DEVICES),
            ("zorg-agents.ttl", SAMPLE_AGENTS),
            ("security.ttl", SAMPLE_SECURITY),
        ])
        .expect("parse sample policy")
    }

    #[test]
    fn frontmatter_parses_list_inline_and_scalar() {
        let md_list = "---
title: Secret
audience_ids:
  - vid:zone-pawel
  - vid:zone-simon-infra # note
---
Body";
        let got = parse_frontmatter_audience(md_list).unwrap();
        assert_eq!(
            got,
            [
                format!("{VID_NS}zone-pawel"),
                format!("{VID_NS}zone-simon-infra")
            ]
            .into_iter()
            .collect()
        );

        let md_inline = r#"---
audience_ids: [ "vid:zone-pawel" ]
---
Body"#;
        assert_eq!(
            parse_frontmatter_audience(md_inline).unwrap(),
            [format!("{VID_NS}zone-pawel")].into_iter().collect()
        );

        let md_scalar = "---
audience_id: vid:zone-qwen-only
---
Body";
        assert_eq!(
            parse_frontmatter_audience(md_scalar).unwrap(),
            [format!("{VID_NS}zone-qwen-only")].into_iter().collect()
        );

        assert_eq!(parse_frontmatter_audience("# No frontmatter"), None);
    }

    #[test]
    fn resolution_order_deepest_prefix_and_root_fallback() {
        let pol = sample_policy();

        // Root fallback -> vid:zone-all
        let r = pol.resolve_note("Notes/public.md", Some(b"# Hi")).unwrap();
        assert_eq!(r.source, VisibilitySource::InheritedFromFolder);
        assert!(pol.is_universal(&r));

        // Folder rule -> Private/ -> vid:zone-pawel
        let r = pol
            .resolve_note("Private/diary.md", Some(b"# Secret"))
            .unwrap();
        assert_eq!(r.source, VisibilitySource::InheritedFromFolder);
        assert_eq!(
            r.targets,
            [format!("{VID_NS}zone-pawel")].into_iter().collect()
        );

        // Widening allowed under Private/ (allowWidening true)
        let widened = b"---
audience_id: vid:zone-all
---
Shared note inside Private/";
        let r = pol
            .resolve_note("Private/shared.md", Some(widened))
            .unwrap();
        assert_eq!(r.source, VisibilitySource::Explicit);
        assert!(pol.is_universal(&r));

        // Deepest prefix Private/Strict/ has allowWidening false -> rejects widening
        let err = pol
            .resolve_note("Private/Strict/oops.md", Some(widened))
            .unwrap_err();
        assert!(matches!(err, PolicyError::WideningDisallowed { .. }));

        // Narrowing under Private/Strict/ (allowWidening false) IS allowed
        let narrowed = b"---
audience_id: vid:agent-latitude-grok
---
Narrower";
        let r = pol
            .resolve_note("Private/Strict/narrow.md", Some(narrowed))
            .unwrap();
        assert_eq!(r.source, VisibilitySource::Explicit);
        assert!(pol.is_device_allowed("latitude", &r));
        assert!(!pol.is_device_allowed("s24", &r));
    }

    #[test]
    fn rejects_zone_all_combined_with_narrower_zone() {
        let pol = sample_policy();
        let bad = b"---
audience_ids: [ vid:zone-all, vid:zone-pawel ]
---
Bad";
        let err = pol.resolve_note("Notes/bad.md", Some(bad)).unwrap_err();
        assert!(matches!(
            err,
            PolicyError::UniversalCombinedWithNarrower { .. }
        ));

        // effective_audience fails closed (drops vid:zone-all, keeps vid:zone-pawel)
        let eff = pol.effective_audience("Notes/bad.md", Some(bad));
        assert_eq!(
            eff.targets,
            [format!("{VID_NS}zone-pawel")].into_iter().collect()
        );
        assert!(!pol.is_device_allowed("desktop-sdf3lgo", &eff));
        assert!(pol.is_device_allowed("s24", &eff));
    }

    #[test]
    fn host_sync_all_agents_allowed_and_has_member_device() {
        let pol = sample_policy();

        // vid:zone-pawel: s24/latitude/box via hasMemberDevice; towerx via ALL hosted agents
        // (both agent-towerx-qwen and agent-towerx-grok are members).
        let pawel = ResolvedAudience {
            targets: [format!("{VID_NS}zone-pawel")].into_iter().collect(),
            source: VisibilitySource::Explicit,
        };
        assert!(pol.is_device_allowed("s24", &pawel));
        assert!(pol.is_device_allowed("latitude", &pawel));
        assert!(pol.is_device_allowed("box", &pawel));
        assert!(pol.is_device_allowed("towerx", &pawel));
        assert!(!pol.is_device_allowed("desktop-sdf3lgo", &pawel));
        assert!(!pol.is_device_allowed("unknown", &pawel));

        // vid:zone-qwen-only: only agent-towerx-qwen is allowed, NOT agent-towerx-grok.
        // Under Phase 1 HostSyncAllAgentsAllowed, TowerX must NOT receive it!
        let qwen_only = ResolvedAudience {
            targets: [format!("{VID_NS}zone-qwen-only")].into_iter().collect(),
            source: VisibilitySource::Explicit,
        };
        assert!(!pol.is_device_allowed("towerx", &qwen_only));
        assert!(!pol.is_device_allowed("s24", &qwen_only));

        // vid:zone-simon-infra: desktop-sdf3lgo and box via hasMemberDevice
        let simon = ResolvedAudience {
            targets: [format!("{VID_NS}zone-simon-infra")].into_iter().collect(),
            source: VisibilitySource::Explicit,
        };
        assert!(pol.is_device_allowed("desktop-sdf3lgo", &simon));
        assert!(pol.is_device_allowed("box", &simon));
        assert!(!pol.is_device_allowed("s24", &simon));
        assert!(!pol.is_device_allowed("towerx", &simon));
    }

    #[test]
    fn agents_notes_follow_same_audience_rules() {
        let pol = sample_policy();
        let req = b"---
to: latitude-grok
audience_ids: [ vid:zone-pawel ]
---
Run task";
        let aud = pol
            .resolve_note("Agents/Requests/2026-12-20-task.md", Some(req))
            .unwrap();
        assert!(pol.is_device_allowed("latitude", &aud));
        assert!(pol.is_device_allowed("s24", &aud));
        assert!(!pol.is_device_allowed("desktop-sdf3lgo", &aud));
    }

    #[test]
    fn hide_paths_flag_matches_ontology_defaults() {
        let pol = sample_policy();
        let all = ResolvedAudience::universal(VisibilitySource::InheritedFromFolder);
        assert!(!pol.hide_paths_for(&all));

        let pawel = ResolvedAudience {
            targets: [format!("{VID_NS}zone-pawel")].into_iter().collect(),
            source: VisibilitySource::Explicit,
        };
        assert!(pol.hide_paths_for(&pawel));

        // Unknown non-universal zone defaults to hide_paths = true (fail-closed)
        let unknown = ResolvedAudience {
            targets: [format!("{VID_NS}zone-future")].into_iter().collect(),
            source: VisibilitySource::Explicit,
        };
        assert!(pol.hide_paths_for(&unknown));
    }

    #[test]
    fn conflict_copy_inherits_original_note_audience_in_hub_audiences() {
        let pol = sample_policy();
        let dir = tempfile::tempdir().unwrap();
        let mut store = HubStore::open(dir.path()).unwrap();
        let mut ha = HubAudiences::new(pol);

        let orig = NoteEvent::put(
            "Notes/plan.md",
            b"---
audience_id: vid:zone-pawel
---
Private plan"
                .to_vec(),
            "s24",
            2,
            None,
            100,
        );
        store.offer(&orig).unwrap();
        ha.on_stored(&orig, &store);

        // Losing conflict copy has NO audience_id frontmatter (e.g. older version)
        let mut copy = NoteEvent::put(
            "Notes/plan (conflict towerx 2026-12-20).md",
            b"# Old public body without frontmatter".to_vec(),
            "s24",
            1,
            None,
            101,
        );
        copy.conflict = Some(crate::event::ConflictInfo {
            of: "Notes/plan.md".to_string(),
            winner_sha256: orig.stamp.sha256.clone(),
            winner_size: orig.size(),
            winner_origin: "s24".to_string(),
            loser_sha256: copy.stamp.sha256.clone(),
            loser_size: copy.size(),
            loser_origin: "towerx".to_string(),
        });
        store.offer(&copy).unwrap();
        ha.on_stored(&copy, &store);

        assert!(ha.is_allowed("s24", "Notes/plan (conflict towerx 2026-12-20).md"));
        assert!(!ha.is_allowed(
            "desktop-sdf3lgo",
            "Notes/plan (conflict towerx 2026-12-20).md"
        ));

        // Rebuild from store also preserves conflict inheritance
        let mut ha2 = HubAudiences::new(sample_policy());
        ha2.rebuild_from_store(&store);
        assert!(ha2.is_allowed("s24", "Notes/plan (conflict towerx 2026-12-20).md"));
        assert!(!ha2.is_allowed(
            "desktop-sdf3lgo",
            "Notes/plan (conflict towerx 2026-12-20).md"
        ));
    }

    #[test]
    fn partitioned_abox_instances_load_resolve_and_reload() {
        assert!(is_policy_path("Ontology/instances/security.ttl"));
        assert!(is_policy_path("Ontology/instances/shared/security.ttl"));
        assert!(is_policy_path(
            "Ontology/instances/zones/pawel/zorg-controlpaths.ttl"
        ));
        assert!(!is_policy_path("Ontology/instances/shared/readme.md"));

        let security_ttl = r#"
@prefix vault: <https://pawelkat.github.io/vault-ontology/ns#> .
@prefix vid:   <https://pawelkat.github.io/vault-ontology/id/> .

vid:zone-all a vault:SecurityZone ;
    vault:zoneSlug "all" ;
    vault:isUniversalZone true .

vid:zone-pawel a vault:SecurityZone ;
    vault:zoneSlug "pawel" ;
    vault:hidePathsFromNonMembers true ;
    vault:hasMemberDevice vid:s24, vid:box .

vid:zone-simon-infra a vault:SecurityZone ;
    vault:zoneSlug "simon-infra" ;
    vault:hidePathsFromNonMembers true ;
    vault:hasMemberDevice vid:desktop-sdf3lgo, vid:box .

vid:rule-vault-root a vault:FolderVisibilityRule ;
    vault:folderPrefix "" ;
    vault:defaultAudience vid:zone-all ;
    vault:allowWidening true .

vid:rule-instances-zones-pawel a vault:FolderVisibilityRule ;
    vault:folderPrefix "Ontology/instances/zones/pawel/" ;
    vault:defaultAudience vid:zone-pawel ;
    vault:allowWidening false .
"#;
        let devices_ttl = r#"
@prefix vault: <https://pawelkat.github.io/vault-ontology/ns#> .
@prefix vid:   <https://pawelkat.github.io/vault-ontology/id/> .

vid:s24 a vault:Device ; vault:deviceId "s24" .
vid:box a vault:Device ; vault:deviceId "box" .
vid:desktop-sdf3lgo a vault:Device ; vault:deviceId "desktop-sdf3lgo" .
"#;
        let pawel_cp_ttl = r#"
@prefix zorg: <https://pawelkat.github.io/vault-ontology/zorg#> .
@prefix vid:  <https://pawelkat.github.io/vault-ontology/id/> .

vid:control-s24-box a zorg:ControlPath ;
    zorg:from vid:s24 ;
    zorg:target vid:box .
"#;

        // 1) Directory loading from Ontology/instances/shared/ + Ontology/instances/zones/pawel/
        let ont_dir = tempfile::tempdir().unwrap();
        let shared = ont_dir.path().join("instances").join("shared");
        let pawel_dir = ont_dir.path().join("instances").join("zones").join("pawel");
        fs::create_dir_all(&shared).unwrap();
        fs::create_dir_all(&pawel_dir).unwrap();
        fs::write(shared.join("security.ttl"), security_ttl).unwrap();
        fs::write(shared.join("devices.ttl"), devices_ttl).unwrap();
        fs::write(pawel_dir.join("zorg-controlpaths.ttl"), pawel_cp_ttl).unwrap();

        let (pol_dir, count) = Policy::load_from_dir_strict(ont_dir.path())
            .unwrap()
            .expect("policy loaded from partitioned dir");
        assert_eq!(count, 3);

        let shared_aud = pol_dir
            .resolve_note("Ontology/instances/shared/devices.ttl", None)
            .unwrap();
        assert!(pol_dir.is_device_allowed("desktop-sdf3lgo", &shared_aud));
        assert!(pol_dir.is_device_allowed("s24", &shared_aud));

        let pawel_aud = pol_dir
            .resolve_note("Ontology/instances/zones/pawel/zorg-controlpaths.ttl", None)
            .unwrap();
        assert!(pol_dir.is_device_allowed("s24", &pawel_aud));
        assert!(!pol_dir.is_device_allowed("desktop-sdf3lgo", &pawel_aud));

        let simon_aud = pol_dir
            .resolve_note("Ontology/instances/zones/simon-infra/infra.ttl", None)
            .unwrap();
        assert!(pol_dir.is_device_allowed("desktop-sdf3lgo", &simon_aud));
        assert!(!pol_dir.is_device_allowed("s24", &simon_aud));

        // 2) HubStore loading + live reload when Ontology/instances/shared/security.ttl updates
        let store_dir = tempfile::tempdir().unwrap();
        let mut store = HubStore::open(store_dir.path()).unwrap();
        store
            .offer(&NoteEvent::put(
                "Ontology/instances/shared/security.ttl",
                security_ttl.as_bytes().to_vec(),
                "box",
                1,
                None,
                10,
            ))
            .unwrap();
        store
            .offer(&NoteEvent::put(
                "Ontology/instances/shared/devices.ttl",
                devices_ttl.as_bytes().to_vec(),
                "box",
                1,
                None,
                11,
            ))
            .unwrap();
        store
            .offer(&NoteEvent::put(
                "Ontology/instances/zones/pawel/zorg-controlpaths.ttl",
                pawel_cp_ttl.as_bytes().to_vec(),
                "box",
                1,
                None,
                12,
            ))
            .unwrap();

        let (pol_store, s_count) = Policy::load_from_store_strict(&store)
            .unwrap()
            .expect("policy loaded from partitioned store");
        assert_eq!(s_count, 3);
        let mut ha = HubAudiences::new(pol_store);
        ha.rebuild_from_store(&store);
        assert!(ha.is_allowed(
            "s24",
            "Ontology/instances/zones/pawel/zorg-controlpaths.ttl"
        ));
        assert!(!ha.is_allowed(
            "desktop-sdf3lgo",
            "Ontology/instances/zones/pawel/zorg-controlpaths.ttl"
        ));

        let extra_rule = r#"
vid:rule-instances-zones-simon-infra a vault:FolderVisibilityRule ;
    vault:folderPrefix "Ontology/instances/zones/simon-infra/" ;
    vault:defaultAudience vid:zone-simon-infra ;
    vault:allowWidening false .
"#;
        let updated_sec = format!("{security_ttl}\n{extra_rule}");
        store
            .offer(&NoteEvent::put(
                "Ontology/instances/shared/security.ttl",
                updated_sec.as_bytes().to_vec(),
                "box",
                2,
                None,
                20,
            ))
            .unwrap();
        let (reloaded, _) = Policy::load_from_store_strict(&store)
            .unwrap()
            .expect("reloaded policy");
        assert!(reloaded.rules.iter().any(|r| r.folder_prefix
            == "Ontology/instances/zones/simon-infra/"
            && !r.allow_widening));
    }
}
