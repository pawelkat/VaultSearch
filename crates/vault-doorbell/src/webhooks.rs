//! Per-bot webhook lookup from `webhooks.env`.
//!
//! Keys are derived from the bot slug: `grok-bot` → `GROK_BOT_URL`,
//! `GROK_BOT_SECRET`, optional `GROK_BOT_HEADER`. URLs and secrets are
//! never written to logs.

use std::collections::BTreeMap;
use std::fmt;
use std::path::Path;

use vault_common::config::{load_env_file, merged};

/// Default header that carries `<BOT>_SECRET` when no `<BOT>_HEADER` is set.
pub const DEFAULT_SECRET_HEADER: &str = "X-Webhook-Secret";

#[derive(Clone)]
pub struct Webhook {
    url: String,
    secret: Option<String>,
    header: String,
}

impl fmt::Debug for Webhook {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Webhook")
            .field("url", &"<redacted>")
            .field("secret", &self.secret.as_ref().map(|_| "<redacted>"))
            .field("header", &self.header)
            .finish()
    }
}

impl Webhook {
    pub fn url(&self) -> &str {
        &self.url
    }

    pub fn secret_header(&self) -> Option<(&str, String)> {
        let secret = self.secret.as_deref()?;
        Some((self.header.as_str(), header_value(&self.header, secret)))
    }
}

/// `koder` → `KODER`, `grok-bot` → `GROK_BOT`, `koder-test` → `KODER_TEST`.
pub fn env_prefix(bot: &str) -> String {
    bot.replace('-', "_").to_ascii_uppercase()
}

/// Value sent for the secret header. `Authorization` gets a `Bearer ` prefix
/// when the secret does not already include a scheme.
pub fn header_value(header: &str, secret: &str) -> String {
    if header.eq_ignore_ascii_case("Authorization") && !secret.contains(' ') {
        format!("Bearer {secret}")
    } else {
        secret.to_string()
    }
}

pub fn load_file(path: &Path) -> std::io::Result<BTreeMap<String, String>> {
    load_env_file(path)
}

/// Look up a bot in the file, with the process environment taking
/// precedence for that bot's keys (same rule as the rest of the config).
pub fn lookup(file: &BTreeMap<String, String>, bot: &str) -> Result<Option<Webhook>, LookupError> {
    let prefix = env_prefix(bot);
    let Some(url) = merged(file, &format!("{prefix}_URL")) else {
        return Ok(None);
    };
    if !(url.starts_with("http://") || url.starts_with("https://")) {
        return Err(LookupError::BadScheme);
    }
    let secret = merged(file, &format!("{prefix}_SECRET"));
    let header = merged(file, &format!("{prefix}_HEADER"))
        .unwrap_or_else(|| DEFAULT_SECRET_HEADER.to_string());
    if header.is_empty()
        || header
            .bytes()
            .any(|b| b == b'\n' || b == b'\r' || b == b':')
    {
        return Err(LookupError::BadHeader);
    }
    Ok(Some(Webhook {
        url,
        secret,
        header,
    }))
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum LookupError {
    BadScheme,
    BadHeader,
}

impl LookupError {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::BadScheme => "webhook url is not http(s)",
            Self::BadHeader => "webhook header name is invalid",
        }
    }
}

impl fmt::Display for LookupError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use vault_common::config::parse_env_file;

    #[test]
    fn parses_bot_slugs_and_redacts_debug() {
        let file = parse_env_file(
            r#"
KODER_URL="http://127.0.0.1:9/hook"
KODER_SECRET="s3cret"
GROK_BOT_URL=https://example.invalid/wake
GROK_BOT_SECRET=tok
GROK_BOT_HEADER=Authorization
KODER_TEST_URL=http://127.0.0.1:9/test
# not a url
BAD_URL=ftp://example.invalid
"#,
        );
        let koder = lookup(&file, "koder").unwrap().unwrap();
        assert!(koder.url().starts_with("http://127.0.0.1:9/"));
        let (header, value) = koder.secret_header().unwrap();
        assert_eq!(header, DEFAULT_SECRET_HEADER);
        assert_eq!(value, "s3cret");
        let debug = format!("{koder:?}");
        assert!(!debug.contains("s3cret"));
        assert!(!debug.contains("127.0.0.1"));
        assert!(debug.contains("<redacted>"));

        let grok = lookup(&file, "grok-bot").unwrap().unwrap();
        let (header, value) = grok.secret_header().unwrap();
        assert_eq!(header, "Authorization");
        assert_eq!(value, "Bearer tok");

        let test = lookup(&file, "koder-test").unwrap().unwrap();
        assert!(test.secret_header().is_none());

        assert!(lookup(&file, "nobody").unwrap().is_none());
        assert_eq!(lookup(&file, "bad").unwrap_err(), LookupError::BadScheme);
    }
}
