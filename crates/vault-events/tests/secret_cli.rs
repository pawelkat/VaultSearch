//! CLI-level tests for `vault-events secret`.

use std::fs;
use std::io::Write;
use std::path::Path;
use std::process::{Command, Stdio};

fn bin() -> &'static str {
    env!("CARGO_BIN_EXE_vault-events")
}

fn run(args: &[&str], stdin: Option<&str>, home: &Path) -> (bool, String, String) {
    let mut c = Command::new(bin());
    c.args(args)
        .env("HOME", home)
        .env_remove("VAULT_SECRETS_IDENTITY")
        .env_remove("VAULT_EVENTS_WRITER")
        .stdin(if stdin.is_some() {
            Stdio::piped()
        } else {
            Stdio::null()
        })
        .stdout(Stdio::piped())
        .stderr(Stdio::piped());
    let mut ch = c.spawn().unwrap();
    if let Some(s) = stdin {
        ch.stdin.take().unwrap().write_all(s.as_bytes()).unwrap();
    }
    let out = ch.wait_with_output().unwrap();
    (
        out.status.success(),
        String::from_utf8_lossy(&out.stdout).into_owned(),
        String::from_utf8_lossy(&out.stderr).into_owned(),
    )
}

fn keygen(home: &Path, id: &Path) -> String {
    let (ok, out, err) = run(
        &[
            "secret",
            "keygen",
            "--device",
            "s24",
            "--identity",
            id.to_str().unwrap(),
        ],
        None,
        home,
    );
    assert!(ok, "{err}");
    let mut lines = out.lines();
    let pk = lines.next().unwrap().to_string();
    assert!(pk.starts_with("age1"), "{out}");
    assert_eq!(
        lines.next().unwrap(),
        format!("vid:s24 vault:agePublicKey \"{pk}\" .")
    );
    assert!(!out.contains("AGE-SECRET-KEY"), "private key leaked");
    pk
}

fn vault_with(root: &Path, keys: &[(&str, &str)]) {
    let dir = root.join("Ontology/instances/shared");
    fs::create_dir_all(&dir).unwrap();
    let mut ttl = String::from(
        "@prefix vault: <https://pawelkat.github.io/vault-ontology/ns#> .\n@prefix vid: <https://pawelkat.github.io/vault-ontology/id/> .\n",
    );
    let mut members = Vec::new();
    for (d, k) in keys {
        ttl.push_str(&format!(
            "vid:{d} a vault:Device ; vault:agePublicKey \"{k}\" .\n"
        ));
        members.push(format!("vid:{d}"));
    }
    ttl.push_str(&format!(
        "vid:zone-pawel a vault:SecurityZone ; vault:zoneSlug \"pawel\" ; vault:hasMemberDevice {} .\n",
        members.join(", ")
    ));
    fs::write(dir.join("security.ttl"), ttl).unwrap();
}

#[test]
fn cli_round_trip_rekey_and_refusals() {
    let tmp = tempfile::tempdir().unwrap();
    let home = tmp.path().join("home");
    fs::create_dir_all(&home).unwrap();
    let id_a = tmp.path().join("a.identity");
    let id_b = tmp.path().join("b.identity");
    let ka = keygen(&home, &id_a);
    let kb = keygen(&home, &id_b);
    let vault = tmp.path().join("vault");
    vault_with(&vault, &[("s24", &ka), ("latitude", &kb)]);
    let v = vault.to_str().unwrap();
    let state = tmp.path().join("state");
    let rel = "Secrets/zone-pawel/cameras/xperia-m2.age";

    let (ok, out, err) = run(&["secret", "recipients", rel, "--vault", v], None, &home);
    assert!(ok, "{err}");
    assert!(out.contains(&ka) && out.contains(&kb), "{out}");

    // password on argv is rejected
    for bad in [
        vec![
            "secret",
            "put",
            rel,
            "--username",
            "opole",
            "--password",
            "x",
            "--vault",
            v,
            "--as",
            "koder",
        ],
        vec![
            "secret",
            "put",
            rel,
            "--username",
            "opole",
            "hunter2",
            "--vault",
            v,
            "--as",
            "koder",
        ],
    ] {
        let (ok, _, err) = run(&bad, Some("from-stdin\n"), &home);
        assert!(!ok, "argv password accepted: {bad:?}");
        assert!(err.contains("unexpected") || err.contains("Usage"), "{err}");
    }
    assert!(!vault.join(rel).exists());

    // outside Secrets/ refused
    let (ok, _, err) = run(
        &[
            "secret",
            "put",
            "Notes/x.age",
            "--username",
            "u",
            "--vault",
            v,
            "--as",
            "koder",
        ],
        Some("pw-from-stdin\n"),
        &home,
    );
    assert!(!ok);
    assert!(err.contains("outside Secrets/"), "{err}");
    assert!(!vault.join("Notes/x.age").exists());

    let (ok, out, err) = run(
        &[
            "secret",
            "put",
            rel,
            "--username",
            "opole",
            "--vault",
            v,
            "--as",
            "koder",
            "--state-dir",
            state.to_str().unwrap(),
        ],
        Some("pw-from-stdin\n"),
        &home,
    );
    assert!(ok, "{err}");
    assert!(!out.contains("pw-from-stdin") && !err.contains("pw-from-stdin"));
    let raw = fs::read(vault.join(rel)).unwrap();
    assert!(raw.starts_with(b"age-encryption.org/v1\n"));

    for id in [&id_a, &id_b] {
        let (ok, out, err) = run(
            &[
                "secret",
                "get",
                rel,
                "--field",
                "password",
                "--identity",
                id.to_str().unwrap(),
                "--vault",
                v,
            ],
            None,
            &home,
        );
        assert!(ok, "{err}");
        assert_eq!(out.trim_end(), "pw-from-stdin");
    }

    // remove latitude
    vault_with(&vault, &[("s24", &ka)]);
    let (ok, out, _) = run(
        &[
            "secret",
            "rekey",
            rel,
            "--identity",
            id_a.to_str().unwrap(),
            "--vault",
            v,
            "--as",
            "koder",
            "--state-dir",
            state.to_str().unwrap(),
        ],
        None,
        &home,
    );
    assert!(
        !ok,
        "removal should exit non-zero with the rotation warning"
    );
    assert!(out.contains("removed: vid:latitude"), "{out}");
    assert!(out.contains("ROTATE"), "{out}");
    let (ok, _, _) = run(
        &[
            "secret",
            "get",
            rel,
            "--identity",
            id_b.to_str().unwrap(),
            "--vault",
            v,
        ],
        None,
        &home,
    );
    assert!(!ok, "removed device can still decrypt");

    let (ok, out, err) = run(
        &[
            "secret",
            "rekey",
            "--all",
            "--identity",
            id_a.to_str().unwrap(),
            "--vault",
            v,
            "--as",
            "koder",
            "--state-dir",
            state.to_str().unwrap(),
        ],
        None,
        &home,
    );
    assert!(ok, "{out} {err}");

    // the real default identity location was never created
    assert!(!home.join(".config/vault-secrets").exists());
}
