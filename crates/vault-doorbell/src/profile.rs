//! Named TOML permission profiles for approved `GrokCli` doorbell runs.
//!
//! A profile lives as `<profiles_dir>/<name>.toml` with an optional
//! host-local override `<profiles_dir>/<name>.local.toml`. The override may
//! add allow and deny rules, but can never remove or weaken any deny rule
//! from the base profile.

use std::path::{Path, PathBuf};

use serde::{Deserialize, Serialize};

/// How a merged permission profile is handed to `grok`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum ProfileDelivery {
    /// Translate the merged profile into `--allow` / `--deny` CLI flags.
    /// Safe default until `GROK_CONFIG_PATH` or workdir `.grok/config.toml`
    /// + `--trust` is verified live via `grok inspect --json` on a host.
    #[default]
    CliFlags,
    /// Write the merged profile TOML to a temp file and pass it via
    /// `GROK_CONFIG_PATH` for the child process only.
    ConfigPath,
    /// Write the merged profile TOML to `<workdir>/.grok/config.toml` and
    /// pass `--trust` on the CLI.
    WorkdirTrust,
}

impl ProfileDelivery {
    pub fn parse(text: &str) -> Option<Self> {
        match text.trim().to_ascii_lowercase().as_str() {
            "" | "cli-flags" => Some(Self::CliFlags),
            "config-path" => Some(Self::ConfigPath),
            "workdir-trust" => Some(Self::WorkdirTrust),
            _ => None,
        }
    }

    pub fn as_str(self) -> &'static str {
        match self {
            Self::CliFlags => "cli-flags",
            Self::ConfigPath => "config-path",
            Self::WorkdirTrust => "workdir-trust",
        }
    }
}

/// Host-local worker config pointing at a named permission profile.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ProfileConfig {
    pub name: String,
    pub profiles_dir: PathBuf,
    pub delivery: ProfileDelivery,
}

/// Validated, merged permission profile ready to hand to `grok`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PermissionProfile {
    pub name: String,
    pub allow: Vec<String>,
    pub deny: Vec<String>,
}

#[derive(Debug, Default, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct ProfileFile {
    #[serde(default)]
    permission: PermissionSection,
}

#[derive(Debug, Default, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct PermissionSection {
    #[serde(default)]
    allow: Vec<String>,
    #[serde(default)]
    deny: Vec<String>,
}

impl PermissionProfile {
    /// Render the merged profile as a standalone `[permission]` TOML document
    /// suitable for `GROK_CONFIG_PATH` or `<workdir>/.grok/config.toml`.
    pub fn render_toml(&self) -> Result<String, &'static str> {
        let doc = ProfileFile {
            permission: PermissionSection {
                allow: self.allow.clone(),
                deny: self.deny.clone(),
            },
        };
        toml::to_string_pretty(&doc).map_err(|_| "could not serialize permission profile")
    }
}

/// Load `<profiles_dir>/<name>.toml`, merge optional `<name>.local.toml`,
/// append `allow_dirs` and `extra_allow`, and enforce every safety guard.
///
/// Any missing file, parse error, unsafe rule, or deny-weakening override
/// fails closed with a static reason suitable for `RunError::Rejected`.
pub fn load_and_merge(
    cfg: &ProfileConfig,
    allow_dirs: &[String],
    extra_allow: &[String],
) -> Result<PermissionProfile, &'static str> {
    if !is_profile_slug(&cfg.name) {
        return Err("invalid permission profile name");
    }
    let base_path = cfg.profiles_dir.join(format!("{}.toml", cfg.name));
    let base = read_profile_file(&base_path, true)?.ok_or("permission profile not found")?;

    let mut deny = Vec::new();
    for rule in &base.permission.deny {
        let rule = rule.trim();
        if !is_valid_deny_rule(rule) {
            return Err("permission profile has an invalid deny rule");
        }
        push_unique(&mut deny, rule);
    }

    let mut allow = Vec::new();
    for rule in &base.permission.allow {
        let rule = rule.trim();
        if !is_safe_allow_rule(rule) {
            return Err("permission profile has a rejected allow rule");
        }
        if deny.iter().any(|d| d == rule) {
            return Err("permission profile allow conflicts with deny rule");
        }
        push_unique(&mut allow, rule);
    }

    let local_path = cfg.profiles_dir.join(format!("{}.local.toml", cfg.name));
    if let Some(local) = read_profile_file(&local_path, false)? {
        for rule in &local.permission.deny {
            let rule = rule.trim();
            if !is_valid_deny_rule(rule) {
                return Err("permission profile local override has an invalid deny rule");
            }
            push_unique(&mut deny, rule);
        }
        for rule in &local.permission.allow {
            let rule = rule.trim();
            if !is_safe_allow_rule(rule) {
                return Err("permission profile local override has a rejected allow rule");
            }
            if deny.iter().any(|d| d == rule) {
                return Err("permission profile local override conflicts with deny rule");
            }
            push_unique(&mut allow, rule);
        }
    }

    for dir in allow_dirs {
        let dir = dir.trim_end_matches('/');
        for rule in [format!("Edit({dir}/**)"), format!("Write({dir}/**)")] {
            if !is_safe_allow_rule(&rule) {
                return Err("permission profile allow dir has a rejected rule");
            }
            if !deny.iter().any(|d| d == &rule) {
                push_unique(&mut allow, &rule);
            }
        }
    }

    for rule in extra_allow {
        let rule = rule.trim();
        if !is_safe_allow_rule(rule) {
            return Err("permission profile extra allow has a rejected rule");
        }
        if deny.iter().any(|d| d == rule) {
            return Err("permission profile extra allow conflicts with deny rule");
        }
        push_unique(&mut allow, rule);
    }

    Ok(PermissionProfile {
        name: cfg.name.clone(),
        allow,
        deny,
    })
}

fn read_profile_file(path: &Path, required: bool) -> Result<Option<ProfileFile>, &'static str> {
    let raw = match std::fs::read_to_string(path) {
        Ok(text) => text,
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => {
            return if required {
                Err("permission profile not found")
            } else {
                Ok(None)
            };
        }
        Err(_) => return Err("could not read permission profile"),
    };
    let parsed: ProfileFile =
        toml::from_str(&raw).map_err(|_| "permission profile is invalid toml")?;
    Ok(Some(parsed))
}

fn push_unique(list: &mut Vec<String>, item: &str) {
    if !list.iter().any(|existing| existing == item) {
        list.push(item.to_string());
    }
}

/// Safe profile slug: lowercase ASCII letters, digits, hyphens, non-empty,
/// no leading/trailing/double hyphen.
pub fn is_profile_slug(slug: &str) -> bool {
    !slug.is_empty()
        && !slug.starts_with('-')
        && !slug.ends_with('-')
        && !slug.contains("--")
        && slug
            .bytes()
            .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'-')
}

/// Check an allow rule from a profile or host override.
///
/// Permits bare read-only tools (`Read`, `Grep`) and parameterized
/// `Bash(...)`, `Edit(...)`, `Write(...)`, `Read(...)`, `Grep(...)`.
/// Rejects newlines, NULs, backticks, nested parentheses, bare `Bash`/`Edit`/`Write`,
/// and dangerous `Bash` patterns (`Bash(*)`, `Bash(sudo*)`, `Bash(rm*)`).
pub fn is_safe_allow_rule(rule: &str) -> bool {
    if rule.is_empty() || rule.contains(['\0', '\n', '\r', '`']) {
        return false;
    }
    if matches!(rule, "Read" | "Grep") {
        return true;
    }
    let Some(rest) = rule
        .strip_prefix("Bash(")
        .or_else(|| rule.strip_prefix("Edit("))
        .or_else(|| rule.strip_prefix("Write("))
        .or_else(|| rule.strip_prefix("Read("))
        .or_else(|| rule.strip_prefix("Grep("))
    else {
        return false;
    };
    let Some(inner) = rest.strip_suffix(')') else {
        return false;
    };
    if inner.is_empty() || inner.contains(['(', ')']) {
        return false;
    }
    if rule.starts_with("Bash(") && bash_rule_rejected(inner) {
        return false;
    }
    true
}

/// Check a deny rule from a profile. Dangerous `Bash` patterns like
/// `Bash(sudo*)` and `Bash(rm -rf *)` are explicitly valid in `deny`.
pub fn is_valid_deny_rule(rule: &str) -> bool {
    if rule.is_empty() || rule.contains(['\0', '\n', '\r', '`']) {
        return false;
    }
    if matches!(rule, "Read" | "Grep" | "Edit" | "Write" | "Bash") {
        return true;
    }
    let Some(rest) = rule
        .strip_prefix("Bash(")
        .or_else(|| rule.strip_prefix("Edit("))
        .or_else(|| rule.strip_prefix("Write("))
        .or_else(|| rule.strip_prefix("Read("))
        .or_else(|| rule.strip_prefix("Grep("))
    else {
        return false;
    };
    let Some(inner) = rest.strip_suffix(')') else {
        return false;
    };
    !inner.is_empty() && !inner.contains(['(', ')'])
}

/// `Bash(*)`, `Bash(sudo*)`, and `Bash(rm*)` stay rejected in allow lists,
/// including a space before the star. `rmdir` is not `rm`.
pub fn bash_rule_rejected(inner: &str) -> bool {
    let cmd = inner.trim();
    if cmd == "*" {
        return true;
    }
    let Some(head) = cmd.split_whitespace().next() else {
        return true;
    };
    let bare = head.trim_end_matches('*');
    bare == "sudo" || bare == "rm"
}

#[cfg(test)]
mod tests {
    use super::*;

    fn write(dir: &Path, name: &str, body: &str) {
        std::fs::write(dir.join(name), body).unwrap();
    }

    #[test]
    fn repo_profiles_parse_and_pass_all_guards() {
        let contrib_dir = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../contrib/grok-doorbell");
        for name in ["base", "deploy-llama"] {
            let cfg = ProfileConfig {
                name: name.into(),
                profiles_dir: contrib_dir.clone(),
                delivery: ProfileDelivery::CliFlags,
            };
            let profile = load_and_merge(&cfg, &[], &[])
                .unwrap_or_else(|e| panic!("repo profile {name} failed validation: {e}"));
            assert!(profile.allow.iter().any(|r| r == "Bash(git*)"));
            assert!(profile.deny.iter().any(|r| r == "Bash(sudo*)"));
            assert!(profile.deny.iter().any(|r| r == "Bash(rm -rf *)"));
            assert!(profile.deny.iter().any(|r| r.contains("webhooks.env")));
            assert!(profile.deny.iter().any(|r| r.contains(".ssh/**")));
            let rendered = profile.render_toml().unwrap();
            assert!(rendered.contains("[permission]"));
        }
    }

    #[test]
    fn merges_local_override_without_weakening_repo_denies() {
        let dir = tempfile::tempdir().unwrap();
        write(
            dir.path(),
            "base.toml",
            r#"
[permission]
allow = ["Read", "Bash(git*)"]
deny = ["Bash(sudo*)", "Read(**/.ssh/**)"]
"#,
        );
        write(
            dir.path(),
            "base.local.toml",
            r#"
[permission]
allow = ["Bash(timedatectl*)", "Edit(/home/pawel/Vault/**)"]
deny = ["Read(**/.gnupg/**)"]
"#,
        );
        let cfg = ProfileConfig {
            name: "base".into(),
            profiles_dir: dir.path().to_path_buf(),
            delivery: ProfileDelivery::ConfigPath,
        };
        let merged = load_and_merge(&cfg, &["/home/pawel/Vault".into()], &[]).unwrap();
        assert!(merged.allow.contains(&"Read".to_string()));
        assert!(merged.allow.contains(&"Bash(git*)".to_string()));
        assert!(merged.allow.contains(&"Bash(timedatectl*)".to_string()));
        assert!(merged
            .allow
            .contains(&"Edit(/home/pawel/Vault/**)".to_string()));
        assert!(merged
            .allow
            .contains(&"Write(/home/pawel/Vault/**)".to_string()));
        assert!(merged.deny.contains(&"Bash(sudo*)".to_string()));
        assert!(merged.deny.contains(&"Read(**/.ssh/**)".to_string()));
        assert!(merged.deny.contains(&"Read(**/.gnupg/**)".to_string()));
    }

    #[test]
    fn local_override_cannot_allow_a_repo_denied_rule() {
        let dir = tempfile::tempdir().unwrap();
        write(
            dir.path(),
            "base.toml",
            r#"
[permission]
allow = ["Read"]
deny = ["Read(**/.ssh/**)"]
"#,
        );
        write(
            dir.path(),
            "base.local.toml",
            r#"
[permission]
allow = ["Read(**/.ssh/**)"]
"#,
        );
        let cfg = ProfileConfig {
            name: "base".into(),
            profiles_dir: dir.path().to_path_buf(),
            delivery: ProfileDelivery::CliFlags,
        };
        let err = load_and_merge(&cfg, &[], &[]).unwrap_err();
        assert_eq!(
            err,
            "permission profile local override conflicts with deny rule"
        );
    }

    #[test]
    fn missing_profile_is_rejected() {
        let dir = tempfile::tempdir().unwrap();
        let cfg = ProfileConfig {
            name: "nonexistent".into(),
            profiles_dir: dir.path().to_path_buf(),
            delivery: ProfileDelivery::CliFlags,
        };
        assert_eq!(
            load_and_merge(&cfg, &[], &[]).unwrap_err(),
            "permission profile not found"
        );
    }

    #[test]
    fn guards_reject_dangerous_allows_newlines_and_backticks() {
        for bad in [
            "Bash(*)",
            "Bash( * )",
            "Bash(sudo*)",
            "Bash(sudo ls)",
            "Bash(rm*)",
            "Bash(rm -rf /)",
            "Bash(git `id`)",
            "Bash(git\nstatus)",
            "Bash",
            "Edit",
            "Write",
        ] {
            assert!(!is_safe_allow_rule(bad), "expected {bad:?} to be rejected");
        }
        for ok in [
            "Read",
            "Grep",
            "Bash(git*)",
            "Bash(rmdir /tmp/foo)",
            "Edit(/home/pawel/Vault/**)",
            "Write(/home/pawel/Vault/**)",
        ] {
            assert!(is_safe_allow_rule(ok), "expected {ok:?} to be accepted");
        }
    }

    #[test]
    fn profile_trying_to_allow_sudo_or_rm_is_rejected() {
        let dir = tempfile::tempdir().unwrap();
        write(
            dir.path(),
            "bad.toml",
            r#"
[permission]
allow = ["Bash(sudo*)"]
"#,
        );
        let cfg = ProfileConfig {
            name: "bad".into(),
            profiles_dir: dir.path().to_path_buf(),
            delivery: ProfileDelivery::CliFlags,
        };
        assert_eq!(
            load_and_merge(&cfg, &[], &[]).unwrap_err(),
            "permission profile has a rejected allow rule"
        );
    }

    #[test]
    fn unknown_toml_section_is_rejected() {
        let dir = tempfile::tempdir().unwrap();
        write(
            dir.path(),
            "ui.toml",
            r#"
[ui]
permission_mode = "always-approve"
[permission]
allow = ["Read"]
"#,
        );
        let cfg = ProfileConfig {
            name: "ui".into(),
            profiles_dir: dir.path().to_path_buf(),
            delivery: ProfileDelivery::CliFlags,
        };
        assert_eq!(
            load_and_merge(&cfg, &[], &[]).unwrap_err(),
            "permission profile is invalid toml"
        );
    }
}
