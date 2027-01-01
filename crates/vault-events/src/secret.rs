//! Encrypted secrets for the vault (`vault-events secret ...`).
//!
//! Secrets are age (age-encryption.org/v1, classic X25519 recipients) files at
//! `Secrets/<zone>/<area>/<name>.age`. The plaintext is JSON
//! `{"username": "...", "password": "...", "note"?: "..."}`, plus a private
//! `_recipients` record (device IRI -> age public key) used by `rekey` to
//! report which devices were added or removed. `get` never prints
//! `_recipients`.
//!
//! Recipients are the `vault:Device` members (`vault:hasMemberDevice`) of the
//! zone named by the path's `<zone>` segment that carry
//! `vault:agePublicKey "age1..."`. The zone segment matches the zone IRI's
//! local name (`zone-pawel`) or its `vault:zoneSlug` (`pawel`).
//!
//! The ontology only ever holds pointers (`vault:encryptedSecretRef`) and public
//! keys (`vault:agePublicKey`). Plaintext exists only in memory and on stdout
//! of `secret get`; nothing here logs secret values.

// The agreed design uses classic age X25519 keys (`age1...`). age 0.13 marks
// them deprecated in favour of post-quantum recipients (`age1pq...`), which
// would not match the `age1` keys the ontology records.
#![allow(deprecated)]

use std::collections::{BTreeMap, BTreeSet};
use std::fs;
use std::io::{self, IsTerminal, Read, Write};
use std::path::{Path, PathBuf};
use std::str::FromStr;

use age::secrecy::ExposeSecret;
use oxrdf::{NamedOrBlankNodeRef, TermRef};
use oxttl::TurtleParser;
use serde::{Deserialize, Serialize};

use crate::claims;
use crate::event;
use crate::key;
use crate::policy::{RDF_TYPE, VAULT_NS, VID_NS};
use crate::vault::{self, VaultFs};

pub const SECRETS_DIR: &str = "Secrets";
const CLASS_DEVICE: &str = "https://pawelkat.github.io/vault-ontology/ns#Device";
const CLASS_ZONE: &str = "https://pawelkat.github.io/vault-ontology/ns#SecurityZone";
const PRED_ZONE_SLUG: &str = "https://pawelkat.github.io/vault-ontology/ns#zoneSlug";
const PRED_IS_UNIVERSAL: &str = "https://pawelkat.github.io/vault-ontology/ns#isUniversalZone";
const PRED_MEMBER_DEVICE: &str = "https://pawelkat.github.io/vault-ontology/ns#hasMemberDevice";
const PRED_AGE_KEY: &str = "https://pawelkat.github.io/vault-ontology/ns#agePublicKey";
const ZONE_ALL: &str = "https://pawelkat.github.io/vault-ontology/id/zone-all";

/// True for `Secrets` itself and anything below it. Used by the search and
/// graph indexers, which must never embed or index encrypted blobs (or
/// anything else someone drops into `Secrets/`).
pub fn is_secrets_path(rel: &str) -> bool {
    let rel = rel.trim_start_matches("./");
    rel == SECRETS_DIR || rel.starts_with("Secrets/")
}

/// Default identity path: `$VAULT_SECRETS_IDENTITY`, else
/// `~/.config/vault-secrets/identity.txt`.
pub fn default_identity_path() -> PathBuf {
    if let Some(p) = std::env::var_os("VAULT_SECRETS_IDENTITY").filter(|s| !s.is_empty()) {
        return PathBuf::from(p);
    }
    let home = std::env::var_os("HOME")
        .map(PathBuf::from)
        .unwrap_or_else(|| PathBuf::from("."));
    home.join(".config/vault-secrets/identity.txt")
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RecipientRef {
    pub device: String,
    #[serde(rename = "publicKey")]
    pub public_key: String,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
struct SecretDoc {
    #[serde(default)]
    username: String,
    #[serde(default)]
    password: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    note: Option<String>,
    #[serde(default, rename = "_recipients", skip_serializing_if = "Vec::is_none")]
    recipients: Vec<RecipientRef>,
}

trait VecExt {
    fn is_none(&self) -> bool;
}
impl VecExt for Vec<RecipientRef> {
    fn is_none(&self) -> bool {
        self.is_empty()
    }
}

/// A validated secret path.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SecretPath {
    pub rel: String,
    pub zone_segment: String,
}

/// Accept only `Secrets/<zone>/<...>/<name>.age`, vault-relative, no `..`.
pub fn validate_secret_path(path: &str) -> Result<SecretPath, String> {
    key::validate_rel(path).map_err(|e| format!("{path}: {e}"))?;
    let parts: Vec<&str> = path.split('/').collect();
    if parts.len() < 3 || parts[0] != SECRETS_DIR {
        return Err(format!(
            "{path}: secrets live at Secrets/<zone>/<area>/<name>.age; refusing to use a path outside Secrets/"
        ));
    }
    if !parts[parts.len() - 1].ends_with(".age") {
        return Err(format!("{path}: a secret file must end in .age"));
    }
    if !vault::is_synced_path(path) {
        return Err(format!("{path} is not a synced path"));
    }
    Ok(SecretPath {
        rel: path.to_string(),
        zone_segment: parts[1].to_string(),
    })
}

// ---------------------------------------------------------------- ontology

#[derive(Debug, Default, Clone)]
pub struct ZoneInfo {
    pub iri: String,
    pub slug: Option<String>,
    pub universal: bool,
    pub members: BTreeSet<String>,
}

#[derive(Debug, Default, Clone)]
pub struct SecretOntology {
    pub zones: BTreeMap<String, ZoneInfo>,
    pub devices: BTreeSet<String>,
    pub keys: BTreeMap<String, String>,
}

fn local_name(iri: &str) -> &str {
    iri.strip_prefix(VID_NS).unwrap_or(iri)
}

fn collect_ttl(dir: &Path, out: &mut Vec<(String, String)>) {
    let Ok(entries) = fs::read_dir(dir) else {
        return;
    };
    let mut paths: Vec<_> = entries.flatten().map(|e| e.path()).collect();
    paths.sort();
    for p in paths {
        if p.is_dir() {
            collect_ttl(&p, out);
        } else if p.extension().and_then(|e| e.to_str()) == Some("ttl") {
            if let Ok(text) = fs::read_to_string(&p) {
                out.push((p.display().to_string(), text));
            }
        }
    }
}

impl SecretOntology {
    /// Read `<vault>/Ontology/instances/**/*.ttl` (shared and zones).
    pub fn load_from_vault(vault_root: &Path) -> Result<Self, String> {
        let mut files = Vec::new();
        collect_ttl(&vault_root.join("Ontology").join("instances"), &mut files);
        let refs: Vec<(&str, &str)> = files
            .iter()
            .map(|(a, b)| (a.as_str(), b.as_str()))
            .collect();
        Self::from_turtle_sources(&refs)
    }

    pub fn from_turtle_sources(sources: &[(&str, &str)]) -> Result<Self, String> {
        let mut o = SecretOntology::default();
        let mut zone_subjects = BTreeSet::new();
        for (name, ttl) in sources {
            for item in TurtleParser::new().for_slice(ttl.as_bytes()) {
                let triple = item.map_err(|e| format!("parsing {name}: {e}"))?;
                let NamedOrBlankNodeRef::NamedNode(subj) = triple.subject.as_ref() else {
                    continue;
                };
                let s = subj.as_str().to_string();
                let p = triple.predicate.as_str();
                match (p, triple.object.as_ref()) {
                    (RDF_TYPE, TermRef::NamedNode(t)) if t.as_str() == CLASS_DEVICE => {
                        o.devices.insert(s);
                    }
                    (RDF_TYPE, TermRef::NamedNode(t)) if t.as_str() == CLASS_ZONE => {
                        zone_subjects.insert(s);
                    }
                    (PRED_ZONE_SLUG, TermRef::Literal(l)) => {
                        o.zones.entry(s.clone()).or_default().iri = s.clone();
                        o.zones.get_mut(&s).unwrap().slug = Some(l.value().to_string());
                    }
                    (PRED_IS_UNIVERSAL, TermRef::Literal(l)) => {
                        o.zones.entry(s.clone()).or_default().iri = s.clone();
                        o.zones.get_mut(&s).unwrap().universal = l.value() == "true";
                    }
                    (PRED_MEMBER_DEVICE, TermRef::NamedNode(d)) => {
                        o.zones.entry(s.clone()).or_default().iri = s.clone();
                        o.zones
                            .get_mut(&s)
                            .unwrap()
                            .members
                            .insert(d.as_str().to_string());
                    }
                    (PRED_AGE_KEY, TermRef::Literal(l)) => {
                        o.keys.insert(s, l.value().trim().to_string());
                    }
                    _ => {}
                }
            }
        }
        o.zones
            .retain(|k, _| zone_subjects.contains(k) || k == ZONE_ALL);
        for z in zone_subjects {
            let e = o.zones.entry(z.clone()).or_default();
            if e.iri.is_empty() {
                e.iri = z;
            }
        }
        let _ = VAULT_NS;
        Ok(o)
    }

    /// Find the zone named by a `Secrets/<zone>/` segment.
    pub fn zone_for_segment(&self, segment: &str) -> Result<&ZoneInfo, String> {
        let mut hits: Vec<&ZoneInfo> = self
            .zones
            .values()
            .filter(|z| local_name(&z.iri) == segment || z.slug.as_deref() == Some(segment))
            .collect();
        hits.dedup_by(|a, b| a.iri == b.iri);
        match hits.len() {
            1 => Ok(hits[0]),
            0 => Err(format!(
                "no vault:SecurityZone matches Secrets/{segment}/ (known: {})",
                self.zones
                    .values()
                    .map(|z| local_name(&z.iri).to_string())
                    .collect::<Vec<_>>()
                    .join(", ")
            )),
            _ => Err(format!("Secrets/{segment}/ matches more than one zone")),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RecipientResolution {
    pub zone_iri: String,
    /// Devices that get the secret: zone member, `vault:Device`, valid key.
    pub recipients: Vec<RecipientRef>,
    /// Zone member devices without a `vault:agePublicKey`.
    pub missing_key: Vec<String>,
    /// Zone members that are not `vault:Device` (ignored).
    pub not_devices: Vec<String>,
    /// Devices whose `vault:agePublicKey` does not parse (ignored, reported).
    pub invalid_key: Vec<String>,
}

pub fn resolve_recipients(
    ont: &SecretOntology,
    sp: &SecretPath,
) -> Result<RecipientResolution, String> {
    let zone = ont.zone_for_segment(&sp.zone_segment)?;
    let members: BTreeSet<String> = if zone.universal || zone.iri == ZONE_ALL {
        ont.devices.clone()
    } else {
        zone.members.clone()
    };
    let mut r = RecipientResolution {
        zone_iri: zone.iri.clone(),
        recipients: Vec::new(),
        missing_key: Vec::new(),
        not_devices: Vec::new(),
        invalid_key: Vec::new(),
    };
    for m in members {
        if !ont.devices.contains(&m) {
            r.not_devices.push(m);
            continue;
        }
        match ont.keys.get(&m) {
            None => r.missing_key.push(m),
            Some(k) => {
                if age::x25519::Recipient::from_str(k).is_ok() {
                    r.recipients.push(RecipientRef {
                        device: m,
                        public_key: k.clone(),
                    });
                } else {
                    r.invalid_key.push(m);
                }
            }
        }
    }
    Ok(r)
}

// ---------------------------------------------------------------- keys

fn read_identity(path: &Path) -> Result<age::x25519::Identity, String> {
    let md = fs::metadata(path).map_err(|e| {
        format!(
            "no identity at {} ({e}); run `vault-events secret keygen` on this device",
            path.display()
        )
    })?;
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        let mode = md.permissions().mode() & 0o777;
        if mode & 0o077 != 0 {
            return Err(format!(
                "{} is readable by others (mode {mode:o}); chmod 600 it",
                path.display()
            ));
        }
    }
    let text = fs::read_to_string(path).map_err(|e| format!("reading {}: {e}", path.display()))?;
    for line in text.lines() {
        let line = line.trim();
        if line.is_empty() || line.starts_with('#') {
            continue;
        }
        return age::x25519::Identity::from_str(line)
            .map_err(|_| format!("{}: not an age X25519 identity", path.display()));
    }
    Err(format!("{}: no identity line", path.display()))
}

pub struct KeygenOutput {
    pub public_key: String,
    pub created: bool,
}

/// Create the identity if missing; never overwrite an existing one.
pub fn keygen(path: &Path) -> Result<KeygenOutput, String> {
    if path.exists() {
        let id = read_identity(path)?;
        return Ok(KeygenOutput {
            public_key: id.to_public().to_string(),
            created: false,
        });
    }
    let id = age::x25519::Identity::generate();
    let public_key = id.to_public().to_string();
    if let Some(dir) = path.parent() {
        fs::create_dir_all(dir).map_err(|e| format!("creating {}: {e}", dir.display()))?;
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            let _ = fs::set_permissions(dir, fs::Permissions::from_mode(0o700));
        }
    }
    let body = format!(
        "# created: {}\n# public key: {public_key}\n{}\n",
        event::now_ms(),
        id.to_string().expose_secret()
    );
    let mut opts = fs::OpenOptions::new();
    opts.write(true).create_new(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        opts.mode(0o600);
    }
    let mut f = opts
        .open(path)
        .map_err(|e| format!("creating {}: {e}", path.display()))?;
    f.write_all(body.as_bytes())
        .map_err(|e| format!("writing {}: {e}", path.display()))?;
    f.sync_all().ok();
    Ok(KeygenOutput {
        public_key,
        created: true,
    })
}

/// `vid:s24`, `s24` -> `vid:s24`; full IRIs pass through.
pub fn device_curie(d: &str) -> String {
    if d.starts_with("http://") || d.starts_with("https://") || d.starts_with("vid:") {
        d.to_string()
    } else {
        format!("vid:{d}")
    }
}

// ---------------------------------------------------------------- crypto

fn encrypt_doc(doc: &SecretDoc, recipients: &[RecipientRef]) -> Result<Vec<u8>, String> {
    if recipients.is_empty() {
        return Err("no recipients: no vault:Device in this zone has a vault:agePublicKey".into());
    }
    let mut parsed = Vec::new();
    for r in recipients {
        parsed.push(
            age::x25519::Recipient::from_str(&r.public_key)
                .map_err(|_| format!("{}: invalid age public key", r.device))?,
        );
    }
    let enc = age::Encryptor::with_recipients(parsed.iter().map(|r| r as &dyn age::Recipient))
        .map_err(|e| format!("age: {e}"))?;
    let plain = serde_json::to_vec(doc).map_err(|e| format!("json: {e}"))?;
    let mut out = Vec::new();
    let mut w = enc.wrap_output(&mut out).map_err(|e| format!("age: {e}"))?;
    w.write_all(&plain).map_err(|e| format!("age: {e}"))?;
    w.finish().map_err(|e| format!("age: {e}"))?;
    Ok(out)
}

fn decrypt_doc(identity_path: &Path, ciphertext: &[u8]) -> Result<SecretDoc, String> {
    let id = read_identity(identity_path)?;
    let dec = age::Decryptor::new(ciphertext).map_err(|e| format!("not an age file: {e}"))?;
    let mut reader = dec
        .decrypt(std::iter::once(&id as &dyn age::Identity))
        .map_err(|_| "cannot decrypt: this device's identity is not a recipient".to_string())?;
    let mut plain = Vec::new();
    reader
        .read_to_end(&mut plain)
        .map_err(|e| format!("reading decrypted data: {e}"))?;
    serde_json::from_slice(&plain)
        .map_err(|_| "decrypted content is not a secret JSON document".to_string())
}

// ---------------------------------------------------------------- vault write

pub struct WriteCtx {
    pub vault_root: PathBuf,
    pub state_dir: PathBuf,
    pub writer: String,
}

/// Write ciphertext through the same path as `vault-events write`: a claim
/// naming the writer, then an atomic write, so the running agent publishes it.
fn write_cipher(ctx: &WriteCtx, rel: &str, bytes: &[u8]) -> Result<(), String> {
    if !is_secrets_path(rel) || !rel.ends_with(".age") {
        return Err(format!("{rel}: refusing to write outside Secrets/"));
    }
    if !bytes.starts_with(b"age-encryption.org/v1\n") {
        return Err(format!(
            "{rel}: refusing to write data that is not age ciphertext"
        ));
    }
    let dir = claims::claims_dir(&ctx.state_dir);
    claims::put(
        &dir,
        &claims::Claim {
            path: rel.to_string(),
            sha256: event::sha256_hex(bytes),
            writer: ctx.writer.clone(),
            ts_ms: event::now_ms(),
        },
    )
    .map_err(|e| format!("claim for {rel}: {e}"))?;
    VaultFs::new(&ctx.vault_root, u64::MAX)
        .write_atomic(rel, bytes)
        .map_err(|e| format!("writing {rel}: {e}"))
}

// ---------------------------------------------------------------- commands

pub fn read_password(stdin_is_tty: bool) -> Result<String, String> {
    let mut pw = if stdin_is_tty {
        rpassword::prompt_password("Password (not echoed): ")
            .map_err(|e| format!("reading password: {e}"))?
    } else {
        let mut s = String::new();
        io::stdin()
            .read_to_string(&mut s)
            .map_err(|e| format!("reading password from stdin: {e}"))?;
        s
    };
    while pw.ends_with('\n') || pw.ends_with('\r') {
        pw.pop();
    }
    if pw.is_empty() {
        return Err("empty password".into());
    }
    Ok(pw)
}

pub fn stdin_is_tty() -> bool {
    io::stdin().is_terminal()
}

pub struct PutArgs {
    pub path: String,
    pub username: String,
    pub note: Option<String>,
}

pub fn put(
    ctx: &WriteCtx,
    ont: &SecretOntology,
    args: PutArgs,
    password: String,
) -> Result<String, String> {
    let sp = validate_secret_path(&args.path)?;
    let res = resolve_recipients(ont, &sp)?;
    let mut doc = SecretDoc {
        username: args.username,
        password,
        note: args.note,
        recipients: res.recipients.clone(),
    };
    let bytes = encrypt_doc(&doc, &res.recipients)?;
    doc.password.clear();
    write_cipher(ctx, &sp.rel, &bytes)?;
    let mut msg = format!(
        "wrote {} ({} B, age ciphertext) as {} for {} recipient(s): {}",
        sp.rel,
        bytes.len(),
        ctx.writer,
        res.recipients.len(),
        res.recipients
            .iter()
            .map(|r| device_curie_short(&r.device))
            .collect::<Vec<_>>()
            .join(", ")
    );
    if !res.missing_key.is_empty() {
        msg.push_str(&format!(
            "\nnote: zone members without vault:agePublicKey (not recipients): {}",
            res.missing_key
                .iter()
                .map(|d| device_curie_short(d))
                .collect::<Vec<_>>()
                .join(", ")
        ));
    }
    Ok(msg)
}

fn device_curie_short(iri: &str) -> String {
    if let Some(l) = iri.strip_prefix(VID_NS) {
        format!("vid:{l}")
    } else {
        iri.to_string()
    }
}

pub fn get(
    vault_root: &Path,
    identity: &Path,
    path: &str,
    field: Option<&str>,
) -> Result<String, String> {
    let sp = validate_secret_path(path)?;
    let bytes =
        fs::read(vault_root.join(&sp.rel)).map_err(|e| format!("reading {}: {e}", sp.rel))?;
    let doc = decrypt_doc(identity, &bytes)?;
    Ok(match field {
        None => {
            let mut m = serde_json::Map::new();
            m.insert("username".into(), doc.username.clone().into());
            m.insert("password".into(), doc.password.clone().into());
            if let Some(n) = &doc.note {
                m.insert("note".into(), n.clone().into());
            }
            serde_json::Value::Object(m).to_string()
        }
        Some("username") => doc.username.clone(),
        Some("password") => doc.password.clone(),
        Some("note") => doc.note.clone().unwrap_or_default(),
        Some(other) => {
            return Err(format!(
                "unknown --field {other:?}; use username, password or note"
            ))
        }
    })
}

pub fn recipients_report(ont: &SecretOntology, path: &str) -> Result<String, String> {
    let sp = validate_secret_path(path)?;
    let res = resolve_recipients(ont, &sp)?;
    let mut s = format!("{}: zone {}\n", sp.rel, device_curie_short(&res.zone_iri));
    s.push_str("# device\tagePublicKey\n");
    for r in &res.recipients {
        s.push_str(&format!(
            "{}\t{}\n",
            device_curie_short(&r.device),
            r.public_key
        ));
    }
    for d in &res.missing_key {
        s.push_str(&format!(
            "{}\t(no vault:agePublicKey)\n",
            device_curie_short(d)
        ));
    }
    for d in &res.invalid_key {
        s.push_str(&format!(
            "{}\t(invalid vault:agePublicKey, ignored)\n",
            device_curie_short(d)
        ));
    }
    for d in &res.not_devices {
        s.push_str(&format!(
            "{}\t(not a vault:Device, ignored)\n",
            device_curie_short(d)
        ));
    }
    Ok(s)
}

fn list_age_files(vault_root: &Path) -> Vec<String> {
    fn walk(root: &Path, dir: &Path, out: &mut Vec<String>) {
        let Ok(rd) = fs::read_dir(dir) else { return };
        for e in rd.flatten() {
            let p = e.path();
            let Ok(ft) = e.file_type() else { continue };
            if ft.is_dir() {
                walk(root, &p, out);
            } else if ft.is_file() && p.extension().and_then(|x| x.to_str()) == Some("age") {
                if let Ok(rel) = key::rel_from_fs(root, &p) {
                    out.push(rel);
                }
            }
        }
    }
    let mut out = Vec::new();
    walk(vault_root, &vault_root.join(SECRETS_DIR), &mut out);
    out.sort();
    out
}

/// Re-encrypt one secret to the current recipients. Returns a report.
pub fn rekey_one(
    ctx: &WriteCtx,
    ont: &SecretOntology,
    identity: &Path,
    path: &str,
) -> Result<(String, bool), String> {
    let sp = validate_secret_path(path)?;
    let res = resolve_recipients(ont, &sp)?;
    let bytes =
        fs::read(ctx.vault_root.join(&sp.rel)).map_err(|e| format!("reading {}: {e}", sp.rel))?;
    let mut doc = decrypt_doc(identity, &bytes)?;
    let before: BTreeMap<String, String> = doc
        .recipients
        .iter()
        .map(|r| (r.device.clone(), r.public_key.clone()))
        .collect();
    let after: BTreeMap<String, String> = res
        .recipients
        .iter()
        .map(|r| (r.device.clone(), r.public_key.clone()))
        .collect();
    let added: Vec<String> = after
        .keys()
        .filter(|d| !before.contains_key(*d))
        .map(|d| device_curie_short(d))
        .collect();
    let removed: Vec<String> = before
        .keys()
        .filter(|d| !after.contains_key(*d))
        .map(|d| device_curie_short(d))
        .collect();
    let changed: Vec<String> = after
        .iter()
        .filter(|(d, k)| before.get(*d).is_some_and(|b| b != *k))
        .map(|(d, _)| device_curie_short(d))
        .collect();
    if res.recipients.is_empty() {
        return Err(format!("{}: no current recipients; not rewriting", sp.rel));
    }
    doc.recipients = res.recipients.clone();
    let new_bytes = encrypt_doc(&doc, &res.recipients)?;
    write_cipher(ctx, &sp.rel, &new_bytes)?;
    let known = !before.is_empty();
    let mut s = format!(
        "{}: re-encrypted to {} recipient(s)",
        sp.rel,
        res.recipients.len()
    );
    if !known {
        s.push_str(" (previous recipient record missing; cannot tell what changed)");
    }
    s.push_str(&format!(
        "\n  added: {}\n  removed: {}",
        if added.is_empty() {
            "-".into()
        } else {
            added.join(", ")
        },
        if removed.is_empty() {
            "-".into()
        } else {
            removed.join(", ")
        }
    ));
    if !changed.is_empty() {
        s.push_str(&format!("\n  key changed: {}", changed.join(", ")));
    }
    let warn = !removed.is_empty() || !changed.is_empty();
    if warn {
        s.push_str(
            "\n  WARNING: a device lost access (removed or its key changed). It may still hold an old copy of this file and its old private key, so ROTATE the password stored here and run `secret put` again.",
        );
    }
    Ok((s, warn))
}

pub fn rekey_all(
    ctx: &WriteCtx,
    ont: &SecretOntology,
    identity: &Path,
) -> Result<(String, bool), String> {
    let files = list_age_files(&ctx.vault_root);
    if files.is_empty() {
        return Ok(("no Secrets/**/*.age files".into(), false));
    }
    let mut out = Vec::new();
    let mut warn = false;
    let mut failed = false;
    for f in files {
        match rekey_one(ctx, ont, identity, &f) {
            Ok((s, w)) => {
                warn |= w;
                out.push(s);
            }
            Err(e) => {
                failed = true;
                out.push(format!("{f}: ERROR {e}"));
            }
        }
    }
    if failed {
        out.push("some secrets were not rekeyed".into());
    }
    Ok((out.join("\n"), warn || failed))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn pk() -> String {
        age::x25519::Identity::generate().to_public().to_string()
    }

    fn sample(k_s24: &str, k_lat: &str, extra_member: &str) -> String {
        format!(
            r#"
@prefix vault: <https://pawelkat.github.io/vault-ontology/ns#> .
@prefix zorg:  <https://pawelkat.github.io/vault-ontology/zorg#> .
@prefix vid:   <https://pawelkat.github.io/vault-ontology/id/> .
vid:s24 a vault:Device, zorg:Phone ; vault:agePublicKey "{k_s24}" .
vid:latitude a vault:Device, zorg:Laptop ; vault:agePublicKey "{k_lat}" .
vid:nitro5 a vault:Device, zorg:Laptop .
vid:towerx-grok a zorg:ZorgAgent .
vid:zone-pawel a vault:SecurityZone ; vault:zoneSlug "pawel" ;
    vault:hasMemberDevice vid:s24, vid:latitude, vid:nitro5{extra_member} .
vid:zone-all a vault:SecurityZone ; vault:zoneSlug "all" ; vault:isUniversalZone true .
"#
        )
    }

    #[test]
    fn recipients_from_sample_ttl() {
        let (a, b) = (pk(), pk());
        let ttl = sample(&a, &b, ", vid:towerx-grok");
        let ont = SecretOntology::from_turtle_sources(&[("t", &ttl)]).unwrap();
        for seg in ["zone-pawel", "pawel"] {
            let sp = validate_secret_path(&format!("Secrets/{seg}/cameras/xperia-m2.age")).unwrap();
            let r = resolve_recipients(&ont, &sp).unwrap();
            let devs: Vec<_> = r.recipients.iter().map(|r| r.device.clone()).collect();
            assert_eq!(
                devs,
                vec![format!("{VID_NS}latitude"), format!("{VID_NS}s24")]
            );
            assert_eq!(r.missing_key, vec![format!("{VID_NS}nitro5")]);
            assert_eq!(r.not_devices, vec![format!("{VID_NS}towerx-grok")]);
        }
        let sp = validate_secret_path("Secrets/zone-nope/a.age").unwrap();
        assert!(resolve_recipients(&ont, &sp).is_err());
    }

    #[test]
    fn refuses_paths_outside_secrets() {
        for p in [
            "Notes/x.age",
            "Secrets/x.age",
            "Secrets/zone-pawel/x.txt",
            "Secrets/../Notes/x.age",
            "/Secrets/zone-pawel/x.age",
            "secrets/zone-pawel/x.age",
        ] {
            assert!(validate_secret_path(p).is_err(), "{p}");
        }
        assert!(validate_secret_path("Secrets/zone-pawel/cameras/xperia-m2.age").is_ok());
        assert!(is_secrets_path("Secrets/zone-pawel/a.age"));
        assert!(!is_secrets_path("SecretsX/a.md"));
    }

    fn ctx(dir: &Path) -> WriteCtx {
        WriteCtx {
            vault_root: dir.to_path_buf(),
            state_dir: dir.join(".state"),
            writer: "test".into(),
        }
    }

    #[test]
    fn round_trip_and_rekey() {
        let tmp = tempfile::tempdir().unwrap();
        let root = tmp.path();
        let id_s24 = root.join("s24.identity");
        let id_lat = root.join("lat.identity");
        let k_s24 = keygen(&id_s24).unwrap().public_key;
        let k_lat = keygen(&id_lat).unwrap().public_key;
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            assert_eq!(
                fs::metadata(&id_s24).unwrap().permissions().mode() & 0o777,
                0o600
            );
        }
        // keygen again keeps the same key
        assert_eq!(keygen(&id_s24).unwrap().public_key, k_s24);

        let ttl = sample(&k_s24, &k_lat, "");
        let ont = SecretOntology::from_turtle_sources(&[("t", &ttl)]).unwrap();
        let c = ctx(root);
        let rel = "Secrets/zone-pawel/cameras/xperia-m2.age";
        put(
            &c,
            &ont,
            PutArgs {
                path: rel.into(),
                username: "opole".into(),
                note: None,
            },
            "dummy-test-password".into(),
        )
        .unwrap();
        let raw = fs::read(root.join(rel)).unwrap();
        assert!(raw.starts_with(b"age-encryption.org/v1\n"));
        assert!(!String::from_utf8_lossy(&raw).contains("dummy-test-password"));
        assert!(claims::peek(&claims::claims_dir(&c.state_dir), rel).is_some());

        assert_eq!(
            get(root, &id_lat, rel, Some("password")).unwrap(),
            "dummy-test-password"
        );
        assert_eq!(get(root, &id_s24, rel, Some("username")).unwrap(), "opole");
        let json = get(root, &id_s24, rel, None).unwrap();
        assert!(!json.contains("_recipients"));

        // remove latitude, add nothing
        let ttl2 = ttl.replace(", vid:latitude, vid:nitro5", ", vid:nitro5");
        let ont2 = SecretOntology::from_turtle_sources(&[("t", &ttl2)]).unwrap();
        let (report, warn) = rekey_one(&c, &ont2, &id_s24, rel).unwrap();
        assert!(warn, "{report}");
        assert!(report.contains("removed: vid:latitude"), "{report}");
        assert!(report.contains("ROTATE"), "{report}");
        assert!(get(root, &id_lat, rel, Some("password")).is_err());
        assert_eq!(
            get(root, &id_s24, rel, Some("password")).unwrap(),
            "dummy-test-password"
        );

        // add latitude back
        let (report, warn) = rekey_one(&c, &ont, &id_s24, rel).unwrap();
        assert!(!warn, "{report}");
        assert!(report.contains("added: vid:latitude"), "{report}");
        assert_eq!(
            get(root, &id_lat, rel, Some("password")).unwrap(),
            "dummy-test-password"
        );

        // outside Secrets refused at write
        assert!(write_cipher(&c, "Notes/x.age", &raw).is_err());
        assert!(write_cipher(&c, "Secrets/zone-pawel/plain.age", b"{\"password\":\"x\"}").is_err());
    }
}
