//! Fail-closed sync rules for `Secrets/<zone>/…`.
//!
//! A secret is distributed only when its folder names a known security zone,
//! and only to that zone. Live content must be binary age ciphertext. Unlike
//! ordinary notes, nothing under `Secrets/` falls back to `vid:zone-all`.

use std::fs;
use std::io::Read;
use std::path::Path;

use crate::event::NoteEvent;
use crate::policy::{Policy, ResolvedAudience, SecurityZone, VisibilitySource, VID_NS};
use crate::store::HubStore;

pub const AGE_HEADER: &[u8] = b"age-encryption.org/v1";

/// True for anything in the `Secrets` folder. Case variants are included so
/// they are refused rather than treated as public notes (some vault
/// filesystems are case-insensitive).
pub fn is_secret_path(path: &str) -> bool {
    let first = path
        .split(['/', '\\'])
        .find(|c| !c.is_empty() && *c != ".")
        .unwrap_or("");
    first.eq_ignore_ascii_case("Secrets")
}

pub fn denied() -> ResolvedAudience {
    ResolvedAudience {
        targets: Default::default(),
        source: VisibilitySource::InheritedFromFolder,
    }
}

pub fn file_head(path: &Path) -> Option<Vec<u8>> {
    let f = fs::File::open(path).ok()?;
    let mut buf = Vec::with_capacity(AGE_HEADER.len());
    f.take(AGE_HEADER.len() as u64).read_to_end(&mut buf).ok()?;
    Some(buf)
}

pub fn store_head(ev: &NoteEvent, store: &HubStore) -> Option<Vec<u8>> {
    if let Some(c) = &ev.content {
        return Some(c.iter().take(AGE_HEADER.len()).copied().collect());
    }
    if ev.is_blob_ref() && store.blobs().has(&ev.stamp.sha256) {
        return file_head(&store.blobs().path(&ev.stamp.sha256));
    }
    None
}

fn log_refusal(path: &str, reason: &str, who: &str) {
    tracing::warn!(
        "{}: refusing to distribute secret ({}): {}",
        path.escape_debug(),
        who,
        reason
    );
}

/// Log a refusal and convert the result to a boolean.
pub fn allow(path: &str, result: Result<(), &'static str>, who: &str) -> bool {
    match result {
        Ok(()) => true,
        Err(reason) => {
            log_refusal(path, reason, who);
            false
        }
    }
}

pub fn check_content(content: Option<&[u8]>) -> Result<(), &'static str> {
    match content {
        Some(c) if c.starts_with(AGE_HEADER) => Ok(()),
        Some(_) => Err("content is not age ciphertext (must start with age-encryption.org/v1)"),
        None => Err("content is unavailable; cannot verify age ciphertext"),
    }
}

impl Policy {
    /// The zone named by `Secrets/<segment>/…`. The segment is the zone IRI's
    /// local name, `"zone-" + vault:zoneSlug`, or the slug itself.
    pub fn secret_zone(&self, path: &str) -> Result<&SecurityZone, &'static str> {
        crate::key::validate_rel(path).map_err(|_| "invalid secret path")?;
        let parts: Vec<&str> = path.split('/').collect();
        if parts.len() < 3 || parts[0] != "Secrets" {
            return Err("secret is not under Secrets/<zone>/");
        }
        if path.chars().any(|c| c.is_control()) {
            return Err("invalid secret path");
        }
        let segment = parts[1];
        let mut hits = self.zones.values().filter(|z| {
            let local = z.iri.strip_prefix(VID_NS).unwrap_or(&z.iri);
            local == segment
                || z.slug.as_deref().is_some_and(|slug| {
                    !slug.is_empty()
                        && (slug == segment
                            || segment
                                .strip_prefix("zone-")
                                .is_some_and(|rest| rest == slug))
                })
        });
        let zone = hits.next().ok_or("unknown secret zone")?;
        if hits.next().is_some() {
            return Err("secret folder matches more than one zone");
        }
        Ok(zone)
    }

    /// Check a secret path and, when `check_bytes` is set, its content.
    /// Paths outside `Secrets/` always pass.
    pub fn check_secret(
        &self,
        path: &str,
        content: Option<&[u8]>,
        check_bytes: bool,
    ) -> Result<(), &'static str> {
        if !is_secret_path(path) {
            return Ok(());
        }
        self.secret_zone(path)?;
        if check_bytes {
            check_content(content)?;
        }
        Ok(())
    }

    /// Audience of a secret. `content == None` resolves the path alone
    /// (used for tombstones and pre-fetch checks).
    pub(crate) fn secret_audience(&self, path: &str, content: Option<&[u8]>) -> ResolvedAudience {
        let result = self.check_secret(path, content, content.is_some());
        match result {
            Ok(()) => ResolvedAudience {
                targets: [self.secret_zone(path).expect("checked").iri.clone()]
                    .into_iter()
                    .collect(),
                source: VisibilitySource::InheritedFromFolder,
            },
            Err(reason) => {
                log_refusal(path, reason, "policy");
                denied()
            }
        }
    }

    /// Check an event stored by a hub. Tombstones carry no content.
    pub fn check_stored_secret(
        &self,
        ev: &NoteEvent,
        store: &HubStore,
    ) -> Result<(), &'static str> {
        if !is_secret_path(&ev.stamp.path) {
            return Ok(());
        }
        self.secret_zone(&ev.stamp.path)?;
        if ev.stamp.deleted {
            return Ok(());
        }
        check_content(store_head(ev, store).as_deref())
    }

    /// Audience of a stored hub event under `Secrets/`.
    pub(crate) fn stored_secret_audience(&self, path: &str, store: &HubStore) -> ResolvedAudience {
        match store.get(path) {
            Ok(Some(ev)) => match self.check_stored_secret(&ev, store) {
                Ok(()) => self.secret_audience(path, None),
                Err(reason) => {
                    log_refusal(path, reason, "hub");
                    denied()
                }
            },
            _ => {
                log_refusal(path, "stored event is unavailable", "hub");
                denied()
            }
        }
    }
}

#[cfg(test)]
pub(crate) mod tests {
    use super::*;
    use crate::agent::AgentCore;
    use crate::event::ConflictInfo;
    use crate::policy::{HubAudiences, ZONE_ALL};
    use crate::state::AgentState;
    use crate::vault::VaultFs;
    use std::fs;

    // Synthetic bytes with the age header. These tests only check distribution
    // and never generate keys or real secrets.
    pub(crate) const CIPHER: &[u8] = b"age-encryption.org/v1
-> X25519 test-fixture
";

    pub(crate) fn policy() -> Policy {
        let ttl = r#"
@prefix vault: <https://pawelkat.github.io/vault-ontology/ns#> .
@prefix vid: <https://pawelkat.github.io/vault-ontology/id/> .
vid:s24 a vault:Device ; vault:deviceId "s24" .
vid:simon a vault:Device ; vault:deviceId "simon" .
vid:zone-pawel a vault:SecurityZone ; vault:zoneSlug "pawel" ; vault:hasMemberDevice vid:s24 .
vid:zone-simon-infra a vault:SecurityZone ; vault:zoneSlug "simon-infra" ; vault:hasMemberDevice vid:simon .
vid:private a vault:SecurityZone ; vault:zoneSlug "custom" ; vault:hasMemberDevice vid:s24 .
vid:a a vault:SecurityZone ; vault:zoneSlug "shared" .
vid:b a vault:SecurityZone ; vault:zoneSlug "shared" .
vid:rule-vault-root a vault:FolderVisibilityRule ; vault:folderPrefix "" ; vault:defaultAudience vid:zone-all .
vid:rule-wide a vault:FolderVisibilityRule ; vault:folderPrefix "Secrets/" ; vault:defaultAudience vid:zone-all ; vault:allowWidening true .
"#;
        Policy::from_turtle_sources(&[("test.ttl", ttl)]).unwrap()
    }

    fn put(path: &str, content: &[u8]) -> NoteEvent {
        NoteEvent::put(path, content.to_vec(), "s24", 1, None, 1)
    }

    fn core(dir: &Path, dev: &str) -> AgentCore {
        let mut c = AgentCore::new(
            VaultFs::new(dir, 1 << 20),
            dev,
            AgentState::new(dev, dir),
            None,
        );
        c.policy = policy();
        c
    }

    fn write(dir: &Path, rel: &str, bytes: &[u8]) {
        let p = dir.join(rel);
        fs::create_dir_all(p.parent().unwrap()).unwrap();
        fs::write(p, bytes).unwrap();
    }

    #[test]
    fn secret_folders_map_only_to_their_known_zone() {
        let p = policy();
        for seg in ["zone-pawel", "pawel"] {
            let a = p.effective_audience(&format!("Secrets/{seg}/cameras/x.age"), Some(CIPHER));
            assert_eq!(
                a.targets,
                [format!("{VID_NS}zone-pawel")].into_iter().collect()
            );
            assert!(p.is_device_allowed("s24", &a));
            assert!(!p.is_device_allowed("simon", &a));
            assert!(!p.is_device_allowed("unknown", &a));
        }
        for seg in ["private", "custom", "zone-custom"] {
            assert_eq!(
                p.secret_zone(&format!("Secrets/{seg}/x.age")).unwrap().iri,
                format!("{VID_NS}private")
            );
        }
        // Only an explicitly named universal zone is universal.
        assert!(p.is_universal(&p.effective_audience("Secrets/zone-all/x.age", Some(CIPHER))));
        assert!(p.is_universal(&p.effective_audience("Notes/public.md", None)));
        assert!(p.is_universal(&p.effective_audience("SecretsArchive/x.md", None)));
    }

    #[test]
    fn unknown_secret_folders_and_plaintext_are_denied() {
        let p = policy();
        for path in [
            "Secrets/unknown/x.age",
            "Secrets/shared/x.age",
            "Secrets/x.age",
            "Secrets",
            "Secrets//x.age",
            "Secrets/zone-pawel/../unknown/x.age",
            "secrets/zone-pawel/x.age",
            "Secrets/Zone-Pawel/x.age",
        ] {
            let a = p.effective_audience(path, Some(CIPHER));
            assert!(a.targets.is_empty(), "{path}: {a:?}");
            assert!(!p.is_device_allowed("s24", &a), "{path}");
        }
        for content in [
            &b""[..],
            &b"password=dummy"[..],
            &b"age-encryption.org/v"[..],
            &b"-----BEGIN AGE ENCRYPTED FILE-----"[..],
            &b"---
audience_ids: [ vid:zone-all ]
---
"[..],
        ] {
            for path in ["Secrets/zone-pawel/x.age", "Secrets/zone-pawel/x.md"] {
                assert!(p.effective_audience(path, Some(content)).targets.is_empty());
            }
        }
        let open = Policy::allow_all();
        assert!(open
            .effective_audience("Secrets/zone-pawel/x.age", Some(CIPHER))
            .targets
            .is_empty());
    }

    #[test]
    fn hub_filters_previously_stored_secrets_conflicts_blobs_and_tombstones() {
        let t = tempfile::tempdir().unwrap();
        let mut store = HubStore::open_with(t.path(), 100, 4096).unwrap();
        let good = "Secrets/zone-pawel/good.age";
        let unknown = "Secrets/unknown/x.age";
        let plain = "Secrets/zone-pawel/plain.age";
        let mut big_good = CIPHER.to_vec();
        big_good.resize(300, 1);
        let big_bad = vec![7u8; 300];

        for (path, content) in [
            (good, CIPHER),
            (unknown, CIPHER),
            (plain, &b"dummy plaintext"[..]),
            ("Secrets/zone-pawel/big.age", big_good.as_slice()),
            ("Secrets/zone-pawel/big-plain.age", big_bad.as_slice()),
            ("Notes/public.md", &b"public"[..]),
        ] {
            assert!(store.offer(&put(path, content)).unwrap());
        }
        let conflict = "Secrets/zone-pawel/good (conflict s24 2027-01-01).age";
        store.offer(&put(conflict, b"dummy plaintext")).unwrap();
        for path in [unknown, good] {
            store
                .offer(&NoteEvent::delete(path, "s24", 2, None, 2))
                .unwrap();
        }
        let mut h = HubAudiences::new(policy());
        h.rebuild_from_store(&store);

        assert!(!h.is_allowed("s24", unknown));
        assert!(!h.is_allowed("s24", plain));
        assert!(!h.is_allowed("s24", conflict));
        assert!(!h.is_allowed("s24", "Secrets/zone-pawel/big-plain.age"));
        assert!(h.is_allowed("s24", "Secrets/zone-pawel/big.age"));
        assert!(!h.is_allowed("simon", "Secrets/zone-pawel/big.age"));
        // A tombstone in a known zone still reaches that zone.
        assert!(h.is_allowed("s24", good));
        assert!(!h.is_allowed("simon", good));
        assert!(h.is_allowed("simon", "Notes/public.md"));

        let incremental = put("Secrets/zone-simon-infra/new.age", CIPHER);
        store.offer(&incremental).unwrap();
        h.on_stored(&incremental, &store);
        assert!(h.is_allowed("simon", &incremental.stamp.path));
        assert!(!h.is_allowed("s24", &incremental.stamp.path));
        let replacement = NoteEvent::put(
            &incremental.stamp.path,
            b"dummy".to_vec(),
            "s24",
            2,
            None,
            2,
        );
        store.offer(&replacement).unwrap();
        h.on_stored(&replacement, &store);
        assert!(!h.is_allowed("simon", &incremental.stamp.path));
    }

    #[test]
    fn agent_keeps_refused_local_secrets_and_does_not_publish_them() {
        let t = tempfile::tempdir().unwrap();
        let d = t.path();
        let mut c = core(d, "s24");
        let unknown = "Secrets/unknown/x.age";
        let plain = "Secrets/zone-pawel/plain.age";
        let good = "Secrets/zone-pawel/good.age";
        write(d, unknown, CIPHER);
        write(d, plain, b"dummy plaintext");
        write(d, good, CIPHER);

        let batch = c.scan().unwrap();
        let paths: Vec<&str> = batch
            .publish
            .iter()
            .map(|e| e.stamp.path.as_str())
            .collect();
        assert_eq!(paths, vec![good]);
        assert!(c.can_publish_secret(&batch.publish[0]));
        for (path, bytes) in [(unknown, CIPHER), (plain, &b"dummy plaintext"[..])] {
            let ev = put(path, bytes);
            assert!(!c.can_publish_secret(&ev));
            assert!(c.on_local(path).unwrap().is_none());
            assert!(c.republish(path).unwrap().is_none());
            assert_eq!(fs::read(d.join(path)).unwrap(), bytes);
        }

        // Fixing the content lets the file sync.
        write(d, plain, CIPHER);
        assert!(c.on_local(plain).unwrap().is_some());

        // Blob references are checked against the local file.
        c.inline_max = 10;
        let mut big = CIPHER.to_vec();
        big.resize(300, 2);
        let blob_path = "Secrets/zone-pawel/big.age";
        write(d, blob_path, &big);
        let ev = c.on_local(blob_path).unwrap().unwrap();
        assert!(ev.is_blob_ref());
        assert!(c.can_publish_secret(&ev));
        write(d, blob_path, &[0u8; 300]);
        assert!(!c.can_publish_secret(&ev));
        assert!(c.on_local(blob_path).unwrap().is_none());

        fs::remove_file(d.join(good)).unwrap();
        let del = c.on_local(good).unwrap().unwrap();
        assert!(del.stamp.deleted);
        assert!(c.can_publish_secret(&del));
    }

    #[test]
    fn agent_refuses_invalid_incoming_secrets_regardless_of_sender_audience() {
        let t = tempfile::tempdir().unwrap();
        let mut c = core(t.path(), "s24");
        let good = "Secrets/zone-pawel/good.age";
        assert!(c.on_incoming(&put(good, CIPHER)).unwrap().changed);

        for (path, bytes) in [
            ("Secrets/unknown/x.age", CIPHER),
            ("Secrets/zone-simon-infra/x.age", CIPHER),
            (good, &b"dummy plaintext"[..]),
        ] {
            let mut ev = NoteEvent::put(path, bytes.to_vec(), "simon", 3, None, 3);
            if path != "Secrets/zone-simon-infra/x.age" {
                ev.audience = Some(vec![ZONE_ALL.to_string()]);
            }
            assert!(!c.on_incoming(&ev).unwrap().changed, "{path}");
        }
        assert_eq!(fs::read(t.path().join(good)).unwrap(), CIPHER);
        assert!(!t.path().join("Secrets/unknown/x.age").exists());

        // Conflict metadata cannot give a secret another note's audience.
        write(t.path(), "Notes/public.md", b"public");
        let mut conflict = put("Secrets/unknown/copy.age", CIPHER);
        conflict.conflict = Some(ConflictInfo {
            of: "Notes/public.md".into(),
            winner_sha256: String::new(),
            winner_size: 0,
            winner_origin: String::new(),
            loser_sha256: String::new(),
            loser_size: 0,
            loser_origin: String::new(),
        });
        assert!(!c.is_event_allowed(&conflict, None));
        let mut crossed = put("Secrets/zone-simon-infra/copy.age", CIPHER);
        crossed.conflict = conflict.conflict.clone();
        assert!(!c.is_event_allowed(&crossed, None));

        // Blob bytes are checked after fetching.
        let src = tempfile::tempdir().unwrap();
        let bad_path = src.path().join("bad");
        fs::write(&bad_path, b"dummy blob").unwrap();
        let bad = NoteEvent::put(
            "Secrets/zone-pawel/blob.age",
            b"dummy blob".to_vec(),
            "s24",
            1,
            None,
            1,
        )
        .to_blob_ref(1, 4096)
        .unwrap();
        assert!(c.needs_bytes(&bad));
        assert!(!c.on_incoming_from(&bad, &bad_path).unwrap().changed);
        assert!(!t.path().join("Secrets/zone-pawel/blob.age").exists());

        let good_src = src.path().join("good");
        fs::write(&good_src, CIPHER).unwrap();
        let good_blob = put("Secrets/zone-pawel/blob-good.age", CIPHER)
            .to_blob_ref(1, 4096)
            .unwrap();
        assert!(c.on_incoming_from(&good_blob, &good_src).unwrap().changed);

        let unknown_blob = put("Secrets/unknown/blob.age", CIPHER)
            .to_blob_ref(1, 4096)
            .unwrap();
        assert!(!c.needs_bytes(&unknown_blob));

        // Removing a zone stops distribution but keeps the local file.
        c.policy = Policy::allow_all();
        c.prune_unauthorized().unwrap();
        assert!(t.path().join(good).exists());
    }
}
