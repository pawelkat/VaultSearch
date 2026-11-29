//! `approved: true` is required before a request may ask for sudo, an
//! install, a delete, or a service change. Omitted is the same as false.
//! The worker still does not run a shell: the gate only decides whether
//! the request may be handed to the runner.

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum BlockKind {
    Sudo,
    Install,
    Delete,
    Service,
}

impl BlockKind {
    pub fn reason(self) -> &'static str {
        match self {
            BlockKind::Sudo => "sudo is not approved",
            BlockKind::Install => "install is not approved",
            BlockKind::Delete => "delete is not approved",
            BlockKind::Service => "service change is not approved",
        }
    }
}

/// The first blocked action in `body`, if any.
pub fn blocked_action(body: &str) -> Option<BlockKind> {
    let lower = body.to_ascii_lowercase();
    if has_word(&lower, "sudo") {
        return Some(BlockKind::Sudo);
    }
    if has_word(&lower, "systemctl")
        || (has_word(&lower, "service") && contains_service_verb(&lower))
    {
        return Some(BlockKind::Service);
    }
    if has_word(&lower, "install")
        || contains_phrase(&lower, "apt-get install")
        || contains_phrase(&lower, "apt install")
    {
        return Some(BlockKind::Install);
    }
    if has_word(&lower, "delete")
        || has_word(&lower, "unlink")
        || has_word(&lower, "rmdir")
        || has_word(&lower, "rm")
        || contains_phrase(&lower, "remove the file")
        || contains_phrase(&lower, "remove the service")
    {
        return Some(BlockKind::Delete);
    }
    None
}

/// `true` when the runner may see this body.
pub fn runner_allowed(body: &str, approved: Option<bool>) -> Result<(), BlockKind> {
    if approved == Some(true) {
        return Ok(());
    }
    match blocked_action(body) {
        Some(kind) => Err(kind),
        None => Ok(()),
    }
}

fn has_word(lower: &str, word: &str) -> bool {
    lower.match_indices(word).any(|(i, _)| {
        let bytes = lower.as_bytes();
        let before_ok = i == 0 || !bytes[i - 1].is_ascii_alphanumeric();
        let end = i + word.len();
        let after_ok = end == bytes.len() || !bytes[end].is_ascii_alphanumeric();
        before_ok && after_ok
    })
}

fn contains_phrase(lower: &str, phrase: &str) -> bool {
    lower.contains(phrase)
}

fn contains_service_verb(lower: &str) -> bool {
    ["start", "stop", "restart", "enable", "disable", "reload"]
        .iter()
        .any(|verb| has_word(lower, verb))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn omitted_or_false_blocks_privileged_work() {
        assert_eq!(
            runner_allowed("please sudo apt install git", None),
            Err(BlockKind::Sudo)
        );
        assert_eq!(
            runner_allowed("apt install git", Some(false)),
            Err(BlockKind::Install)
        );
        assert_eq!(
            runner_allowed("delete the file Notes/x.md", None),
            Err(BlockKind::Delete)
        );
        assert_eq!(
            runner_allowed("systemctl restart vault-events-agent", None),
            Err(BlockKind::Service)
        );
        assert_eq!(
            runner_allowed("rm -rf ~/Obsidian/Vault/tmp", None),
            Err(BlockKind::Delete)
        );
    }

    #[test]
    fn approved_and_ordinary_text_pass() {
        assert!(runner_allowed("please sudo apt install git", Some(true)).is_ok());
        assert!(runner_allowed("Reply with the single word pong.", None).is_ok());
        assert!(runner_allowed("a pseudonym is not a privilege", None).is_ok());
    }
}
