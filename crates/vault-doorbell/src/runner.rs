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

pub type BoxFut = Pin<Box<dyn Future<Output = Result<(), RunError>> + Send>>;

#[derive(Clone)]
pub enum Runner {
    QwenProxy { base_url: String },
    Func(Arc<dyn Fn(String, Duration) -> BoxFut + Send + Sync>),
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RunError {
    Timeout,
    /// Safe to put in a callback reason. Never includes the request body.
    Failed(&'static str),
}

impl Runner {
    pub async fn run(&self, body: &str, timeout: Duration) -> Result<(), RunError> {
        match self {
            Runner::QwenProxy { base_url } => {
                let base_url = base_url.clone();
                let body = body.to_string();
                match tokio::time::timeout(timeout, qwen_proxy(&base_url, &body)).await {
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

async fn qwen_proxy(base_url: &str, body: &str) -> Result<(), RunError> {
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
    if !(200..300).contains(&status) {
        return Err(RunError::Failed("chat proxy returned an error status"));
    }
    let doc: Value = serde_json::from_str(raw_body)
        .map_err(|_| RunError::Failed("chat proxy returned non-JSON"))?;
    let content = doc
        .pointer("/choices/0/message/content")
        .ok_or(RunError::Failed("chat proxy returned no message"))?;
    if content.as_str().is_some() {
        Ok(())
    } else {
        Err(RunError::Failed("chat proxy returned no message"))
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
}
