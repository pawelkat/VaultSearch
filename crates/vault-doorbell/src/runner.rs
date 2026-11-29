//! Run one job. [`Runner::QwenProxy`] posts the body to the host chat
//! proxy. [`Runner::Func`] is the test double. Neither runner starts a
//! shell, even when the request is approved.

use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use std::time::Duration;

use serde_json::Value;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;

pub type BoxFut = Pin<Box<dyn Future<Output = Result<String, RunError>> + Send>>;

#[derive(Clone)]
pub enum Runner {
    QwenProxy {
        base_url: String,
    },
    /// `grok` single-turn. The prompt is a temp file, not an argv, so it
    /// does not show up in the process list.
    GrokCli {
        bin: String,
        workdir: String,
    },
    Func(Arc<dyn Fn(String, Duration) -> BoxFut + Send + Sync>),
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RunError {
    Timeout,
    /// Safe to put in a callback reason. Never includes the request body.
    Failed(&'static str),
    /// The run failed and still produced answer text.
    Partial {
        reason: &'static str,
        text: String,
    },
}

impl Runner {
    pub async fn run(&self, body: &str, timeout: Duration) -> Result<String, RunError> {
        match self {
            Runner::QwenProxy { base_url } => {
                let base_url = base_url.clone();
                let body = body.to_string();
                match tokio::time::timeout(timeout, qwen_proxy(&base_url, &body)).await {
                    Ok(result) => result,
                    Err(_) => Err(RunError::Timeout),
                }
            }
            Runner::GrokCli { bin, workdir } => {
                let bin = bin.clone();
                let workdir = workdir.clone();
                let body = body.to_string();
                match tokio::time::timeout(timeout, grok_cli(&bin, &workdir, &body)).await {
                    Ok(result) => result,
                    Err(_) => Err(RunError::Timeout),
                }
            }
            Runner::Func(f) => {
                match tokio::time::timeout(timeout, f(body.to_string(), timeout)).await {
                    Ok(result) => result,
                    Err(_) => Err(RunError::Timeout),
                }
            }
        }
    }
}

async fn qwen_proxy(base_url: &str, body: &str) -> Result<String, RunError> {
    let (host, port) = loopback(base_url)?;
    let payload = serde_json::json!({
        "messages": [{"role": "user", "content": body}],
        "stream": false
    });
    let bytes = serde_json::to_vec(&payload)
        .map_err(|_| RunError::Failed("could not encode chat request"))?;
    let mut stream = TcpStream::connect((host.as_str(), port))
        .await
        .map_err(|_| RunError::Failed("chat proxy is not listening"))?;
    let header = format!(
        "POST /v1/chat/completions HTTP/1.1\r\nHost: {host}:{port}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
        bytes.len()
    );
    stream
        .write_all(header.as_bytes())
        .await
        .map_err(|_| RunError::Failed("chat proxy write failed"))?;
    stream
        .write_all(&bytes)
        .await
        .map_err(|_| RunError::Failed("chat proxy write failed"))?;
    let mut buf = Vec::new();
    let mut tmp = [0u8; 8192];
    loop {
        let n = stream
            .read(&mut tmp)
            .await
            .map_err(|_| RunError::Failed("chat proxy read failed"))?;
        if n == 0 {
            break;
        }
        if buf.len() + n > 1_048_576 {
            return Err(RunError::Failed("chat proxy response is too large"));
        }
        buf.extend_from_slice(&tmp[..n]);
    }
    let text = String::from_utf8_lossy(&buf);
    let (status, raw_body) = split_http(&text)?;
    let doc: Value = match serde_json::from_str(raw_body) {
        Ok(doc) => doc,
        Err(_) if !(200..300).contains(&status) => {
            return Err(RunError::Failed("chat proxy returned an error status"));
        }
        Err(_) => return Err(RunError::Failed("chat proxy returned non-JSON")),
    };
    let content = doc
        .pointer("/choices/0/message/content")
        .and_then(Value::as_str)
        .map(str::to_string);
    match (status, content) {
        (code, Some(text)) if (200..300).contains(&code) && !text.is_empty() => Ok(text),
        (code, Some(text)) if !(200..300).contains(&code) && !text.is_empty() => {
            Err(RunError::Partial {
                reason: "chat proxy returned an error status",
                text,
            })
        }
        _ if !(200..300).contains(&status) => {
            Err(RunError::Failed("chat proxy returned an error status"))
        }
        _ => Err(RunError::Failed("chat proxy returned no message")),
    }
}

async fn grok_cli(bin: &str, workdir: &str, body: &str) -> Result<String, RunError> {
    let dir = std::path::Path::new(workdir);
    if !dir.is_dir() {
        return Err(RunError::Failed("grok workdir is not a directory"));
    }
    let path = std::env::temp_dir().join(format!(
        "vault-doorbell-{}-{}.txt",
        std::process::id(),
        now_nonce()
    ));
    std::fs::write(&path, body).map_err(|_| RunError::Failed("could not write the grok prompt"))?;
    let result = grok_cli_file(bin, dir, &path).await;
    let _ = std::fs::remove_file(&path);
    result
}

fn now_nonce() -> u64 {
    use std::sync::atomic::{AtomicU64, Ordering};
    static N: AtomicU64 = AtomicU64::new(0);
    N.fetch_add(1, Ordering::Relaxed)
}

async fn grok_cli_file(
    bin: &str,
    workdir: &std::path::Path,
    prompt: &std::path::Path,
) -> Result<String, RunError> {
    let mut child = tokio::process::Command::new(bin)
        .current_dir(workdir)
        .arg("--cwd")
        .arg(workdir)
        .arg("--output-format")
        .arg("plain")
        .arg("--no-alt-screen")
        .arg("--permission-mode")
        .arg("default")
        .arg("--no-memory")
        .arg("--max-turns")
        .arg("1")
        .arg("--prompt-file")
        .arg(prompt)
        .stdin(std::process::Stdio::null())
        .stdout(std::process::Stdio::piped())
        .stderr(std::process::Stdio::piped())
        .kill_on_drop(true)
        .spawn()
        .map_err(|_| RunError::Failed("could not start grok"))?;
    let mut stdout = child
        .stdout
        .take()
        .ok_or(RunError::Failed("could not read grok output"))?;
    let mut stderr = child.stderr.take();
    let drain = tokio::spawn(async move {
        if let Some(err) = stderr.as_mut() {
            let mut sink = [0u8; 4096];
            let mut total = 0usize;
            loop {
                let n = tokio::io::AsyncReadExt::read(err, &mut sink)
                    .await
                    .unwrap_or(0);
                if n == 0 || total > 65_536 {
                    break;
                }
                total += n;
            }
        }
    });
    let mut buf = Vec::new();
    let mut tmp = [0u8; 8192];
    loop {
        let n = tokio::io::AsyncReadExt::read(&mut stdout, &mut tmp)
            .await
            .map_err(|_| RunError::Failed("could not read grok output"))?;
        if n == 0 {
            break;
        }
        if buf.len() + n > 1_048_576 {
            drain.abort();
            return Err(RunError::Failed("grok output is too large"));
        }
        buf.extend_from_slice(&tmp[..n]);
    }
    let status = child
        .wait()
        .await
        .map_err(|_| RunError::Failed("could not wait for grok"))?;
    drain.abort();
    let text = String::from_utf8_lossy(&buf).trim().to_string();
    if status.success() && !text.is_empty() {
        Ok(text)
    } else if !text.is_empty() {
        Err(RunError::Partial {
            reason: "grok exited with an error",
            text,
        })
    } else if status.success() {
        Err(RunError::Failed("grok returned no message"))
    } else {
        Err(RunError::Failed("grok exited with an error"))
    }
}

fn loopback(base_url: &str) -> Result<(String, u16), RunError> {
    let rest = base_url
        .strip_prefix("http://")
        .ok_or(RunError::Failed("proxy URL must be http"))?;
    if rest.contains('/') {
        return Err(RunError::Failed("proxy URL must not include a path"));
    }
    let (host, port) = rest
        .rsplit_once(':')
        .ok_or(RunError::Failed("proxy URL needs a port"))?;
    if host != "127.0.0.1" && host != "localhost" {
        return Err(RunError::Failed("proxy URL must be loopback"));
    }
    let port: u16 = port
        .parse()
        .map_err(|_| RunError::Failed("proxy port is not a number"))?;
    Ok((host.to_string(), port))
}

fn split_http(text: &str) -> Result<(u16, &str), RunError> {
    let (head, body) = text
        .split_once("\r\n\r\n")
        .ok_or(RunError::Failed("chat proxy response is not HTTP"))?;
    let status_line = head.lines().next().unwrap_or("");
    let status: u16 = status_line
        .split_whitespace()
        .nth(1)
        .and_then(|s| s.parse().ok())
        .ok_or(RunError::Failed("chat proxy status line is unreadable"))?;
    Ok((status, body))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn proxy_url_stays_on_loopback() {
        assert!(loopback("http://127.0.0.1:8082").is_ok());
        assert!(loopback("http://localhost:8082").is_ok());
        assert!(loopback("https://127.0.0.1:8082").is_err());
        assert!(loopback("http://example.com:8082").is_err());
        assert!(loopback("http://127.0.0.1:8082/v1").is_err());
    }

    #[test]
    fn splits_a_chat_response() {
        let raw = "HTTP/1.1 200 OK\r\nContent-Length: 2\r\n\r\n{}";
        let (status, body) = split_http(raw).unwrap();
        assert_eq!(status, 200);
        assert_eq!(body, "{}");
    }

    fn script(dir: &std::path::Path, name: &str, body: &str) -> std::path::PathBuf {
        let path = dir.join(name);
        std::fs::write(&path, body).unwrap();
        use std::os::unix::fs::PermissionsExt;
        std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o755)).unwrap();
        path
    }

    #[tokio::test]
    async fn grok_reads_the_prompt_file_and_not_argv() {
        let dir = tempfile::tempdir().unwrap();
        let log = dir.path().join("args.txt");
        let bin = script(
            dir.path(),
            "fake-grok",
            &format!(
                "#!/bin/sh\nprintf '%s\\n' \"$@\" > '{}'\nprev=\nfile=\nfor a in \"$@\"; do\n  if [ \"$prev\" = \"--prompt-file\" ]; then file=$a; fi\n  prev=$a\ndone\nprintf '%s' \" $* \" | grep -q ' --permission-mode default ' || exit 2\nprintf '%s' \" $* \" | grep -q ' --always-approve ' && exit 3\nprintf '%s' \" $* \" | grep -q ' bypassPermissions ' && exit 4\ncat \"$file\"\nexit 0\n",
                log.display()
            ),
        );
        let work = dir.path().join("work");
        std::fs::create_dir(&work).unwrap();
        let result = grok_cli(
            bin.to_str().unwrap(),
            work.to_str().unwrap(),
            "Who is Simon?",
        )
        .await
        .unwrap();
        assert_eq!(result, "Who is Simon?");
        let args = std::fs::read_to_string(&log).unwrap();
        assert!(args.contains("--permission-mode\ndefault\n"), "{args}");
        assert!(args.contains("--max-turns\n1\n"), "{args}");
        assert!(args.contains("--no-memory\n"), "{args}");
        assert!(args.contains("--prompt-file\n"), "{args}");
        assert!(!args.contains("Who is Simon?"), "{args}");
        assert!(!args.contains("--always-approve"), "{args}");
        let mut prev = "";
        let mut prompt = None;
        for line in args.lines() {
            if prev == "--prompt-file" {
                prompt = Some(line.to_string());
            }
            prev = line;
        }
        let prompt = prompt.expect("prompt file arg");
        assert!(
            !std::path::Path::new(&prompt).exists(),
            "prompt file removed"
        );
    }

    #[tokio::test]
    async fn grok_partial_timeout_and_empty() {
        let dir = tempfile::tempdir().unwrap();
        let work = dir.path().join("work");
        std::fs::create_dir(&work).unwrap();
        let partial = script(
            dir.path(),
            "partial",
            "#!/bin/sh\necho 'partial answer'\nexit 1\n",
        );
        let err = grok_cli(partial.to_str().unwrap(), work.to_str().unwrap(), "ping")
            .await
            .unwrap_err();
        assert_eq!(
            err,
            RunError::Partial {
                reason: "grok exited with an error",
                text: "partial answer".into(),
            }
        );
        let empty = script(dir.path(), "empty", "#!/bin/sh\nexit 0\n");
        let err = grok_cli(empty.to_str().unwrap(), work.to_str().unwrap(), "ping")
            .await
            .unwrap_err();
        assert_eq!(err, RunError::Failed("grok returned no message"));
        let missing = grok_cli(
            "/no/such/vault-doorbell-grok",
            work.to_str().unwrap(),
            "ping",
        )
        .await
        .unwrap_err();
        assert_eq!(missing, RunError::Failed("could not start grok"));
        let sleeper = script(dir.path(), "sleep", "#!/bin/sh\nsleep 30\n");
        let runner = Runner::GrokCli {
            bin: sleeper.to_string_lossy().into_owned(),
            workdir: work.to_string_lossy().into_owned(),
        };
        let err = runner
            .run("ping", Duration::from_millis(300))
            .await
            .unwrap_err();
        assert_eq!(err, RunError::Timeout);
        let bad = grok_cli("/bin/true", "/no/such/grok-workdir", "ping")
            .await
            .unwrap_err();
        assert_eq!(bad, RunError::Failed("grok workdir is not a directory"));
    }
}
