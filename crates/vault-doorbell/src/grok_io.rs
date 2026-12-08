//! Reading a grok child's two pipes.
//!
//! stderr must be read to the end, whatever size it is. A reader that
//! stops at some size either leaves the pipe full (the child blocks in
//! `write`) or drops it (the child gets EPIPE or SIGPIPE on its next
//! write). Neither is safe for a child we do not control. [`StderrTail`]
//! is fed every byte and keeps only a bounded tail plus the first
//! headless-refusal line.
//!
//! stdout in `--output-format stream-json` is NDJSON. [`StreamOut`] follows
//! it: the whole assistant text, and the `result` line grok writes as the
//! last line of a run that finished. grok 1.0.92 has no `stream-json`
//! value; its `streaming-json` mode writes `type:text` (`data`) and finishes
//! with `type:end`. Anything that is not a JSON object is kept as plain
//! text, so a plain-output child (or a test double) still works.

use serde_json::Value;

/// The stderr line grok prints when a headless run refused a tool call.
pub const HEADLESS_REFUSAL: &str = "headless run cannot ask for approval";

const TAIL_CAP: usize = 64 * 1024;
const LINE_CAP: usize = 8 * 1024;
/// Largest stdout (assistant text, or plain output) kept.
pub const OUT_CAP: usize = 1_048_576;

/// Bounded tail of stderr plus the first refusal line. Never refuses input.
#[derive(Default, Debug)]
pub struct StderrTail {
    tail: Vec<u8>,
    pending: Vec<u8>,
    refusal: Option<String>,
    /// Every byte seen, kept or not.
    pub total: u64,
}

impl StderrTail {
    pub fn feed(&mut self, chunk: &[u8]) {
        self.total += chunk.len() as u64;
        self.tail.extend_from_slice(chunk);
        if self.tail.len() > 2 * TAIL_CAP {
            let drop = self.tail.len() - TAIL_CAP;
            self.tail.drain(..drop);
        }
        for &b in chunk {
            if b == b'\n' {
                self.check_line();
                self.pending.clear();
            } else if self.pending.len() < LINE_CAP {
                self.pending.push(b);
            }
        }
    }

    fn check_line(&mut self) {
        if self.refusal.is_none() {
            let line = String::from_utf8_lossy(&self.pending);
            if line.contains(HEADLESS_REFUSAL) {
                self.refusal = Some(line.trim().to_string());
            }
        }
    }

    /// The first refusal line, if grok printed one (also an unterminated last line).
    pub fn refusal(&mut self) -> Option<String> {
        if self.refusal.is_none() && !self.pending.is_empty() {
            self.check_line();
        }
        self.refusal.clone()
    }

    /// The last [`TAIL_CAP`] bytes as text.
    pub fn tail_text(&self) -> String {
        let start = self.tail.len().saturating_sub(TAIL_CAP);
        String::from_utf8_lossy(&self.tail[start..]).into_owned()
    }

    /// Text for the finishing decision: the refusal line (if any) then the tail.
    pub fn decision_text(&mut self) -> String {
        match self.refusal() {
            Some(line) => format!("{line}\n{}", self.tail_text()),
            None => self.tail_text(),
        }
    }
}

/// What grok said in its `result` line.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StreamResult {
    /// `subtype: success` and not `is_error`.
    pub success: bool,
    pub text: String,
}

/// Follows `--output-format stream-json` or grok 1.0.92 `streaming-json`
/// (or plain text) from stdout.
#[derive(Default, Debug)]
pub struct StreamOut {
    stream_json: bool,
    pending: Vec<u8>,
    assistant: Vec<String>,
    other: String,
    kept: usize,
    pub result: Option<StreamResult>,
    /// Set when more than [`OUT_CAP`] bytes of text came.
    pub too_large: bool,
}

impl StreamOut {
    /// `stream_json` false keeps every byte as plain text.
    pub fn new(stream_json: bool) -> Self {
        StreamOut {
            stream_json,
            ..Default::default()
        }
    }

    /// Returns `true` when this chunk completed the finishing line
    /// (`result`, or grok 1.0.92 `end`).
    pub fn feed(&mut self, chunk: &[u8]) -> bool {
        if !self.stream_json {
            self.keep_other(&String::from_utf8_lossy(chunk));
            return false;
        }
        let had = self.result.is_some();
        self.pending.extend_from_slice(chunk);
        while let Some(pos) = self.pending.iter().position(|&b| b == b'\n') {
            let line: Vec<u8> = self.pending.drain(..=pos).collect();
            self.line(&line[..line.len() - 1]);
        }
        if self.pending.len() > OUT_CAP {
            self.too_large = true;
            self.pending.clear();
        }
        !had && self.result.is_some()
    }

    /// stdout ended: an unterminated last line still counts.
    pub fn finish(&mut self) {
        if !self.pending.is_empty() {
            let line = std::mem::take(&mut self.pending);
            self.line(&line);
        }
    }

    fn keep_other(&mut self, text: &str) {
        if self.kept + text.len() > OUT_CAP {
            self.too_large = true;
            return;
        }
        self.kept += text.len();
        self.other.push_str(text);
    }

    fn line(&mut self, line: &[u8]) {
        let text = String::from_utf8_lossy(line);
        let trimmed = text.trim();
        if trimmed.is_empty() {
            return;
        }
        let value: Option<Value> = serde_json::from_str(trimmed).ok();
        let Some(obj) = value.as_ref().filter(|v| v.is_object()) else {
            self.keep_other(&format!("{trimmed}\n"));
            return;
        };
        match obj.get("type").and_then(Value::as_str) {
            Some("assistant") => {
                let mut msg = String::new();
                if let Some(blocks) = obj.pointer("/message/content").and_then(Value::as_array) {
                    for b in blocks {
                        if b.get("type").and_then(Value::as_str) == Some("text") {
                            if let Some(t) = b.get("text").and_then(Value::as_str) {
                                msg.push_str(t);
                            }
                        }
                    }
                }
                self.push_assistant(&msg);
            }
            // grok 1.0.92 `streaming-json`: `{"type":"text","data":"pong"}`.
            Some("text") => {
                let msg = obj
                    .get("data")
                    .and_then(Value::as_str)
                    .or_else(|| obj.get("text").and_then(Value::as_str))
                    .unwrap_or_default();
                self.push_assistant(msg);
            }
            Some("result") => {
                let success = obj.get("subtype").and_then(Value::as_str) == Some("success")
                    && obj.get("is_error").and_then(Value::as_bool) != Some(true);
                let text = obj
                    .get("result")
                    .and_then(Value::as_str)
                    .unwrap_or_default()
                    .to_string();
                self.result = Some(StreamResult { success, text });
            }
            // grok 1.0.92 finishes with `end` instead of `result`. An empty
            // result text makes [`Self::text`] keep the `text` lines.
            Some("end") => {
                let success = obj.get("stopReason").and_then(Value::as_str) == Some("end_turn");
                self.result = Some(StreamResult {
                    success,
                    text: String::new(),
                });
            }
            // system, user, thinking, tool_call, usage, available_commands: not the answer.
            Some(_) => {}
            None => self.keep_other(&format!("{trimmed}\n")),
        }
    }

    fn push_assistant(&mut self, msg: &str) {
        if msg.is_empty() {
            return;
        }
        if self.kept + msg.len() > OUT_CAP {
            self.too_large = true;
            return;
        }
        self.kept += msg.len();
        self.assistant.push(msg.to_string());
    }

    /// The answer so far: a successful non-empty `result` text when grok
    /// wrote one, otherwise the assistant or `text` lines, otherwise plain text.
    pub fn text(&self) -> String {
        if let Some(r) = &self.result {
            if r.success && !r.text.trim().is_empty() {
                return r.text.trim().to_string();
            }
        }
        if !self.assistant.is_empty() {
            return self.assistant.join("\n\n").trim().to_string();
        }
        self.other.trim().to_string()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn stderr_tail_reads_everything_and_keeps_a_bounded_tail() {
        let mut t = StderrTail::default();
        let line = format!("{}\n", "x".repeat(999));
        for _ in 0..1000 {
            t.feed(line.as_bytes()); // about 1 MB
        }
        t.feed(b"permission required: Execute `ls` was not run, as a headless run cannot ask for approval\n");
        t.feed(b"last line\n");
        assert!(t.total > 1_000_000);
        assert!(t.tail_text().len() <= TAIL_CAP);
        assert!(t.tail_text().ends_with("last line\n"));
        assert!(t.refusal().unwrap().contains("headless run cannot ask"));
        assert!(t.decision_text().starts_with("permission required"));
    }

    #[test]
    fn refusal_line_without_a_newline_and_split_across_chunks() {
        let mut t = StderrTail::default();
        t.feed(b"a headless run ");
        t.feed(b"cannot ask for approval");
        assert!(t.refusal().is_some());
    }

    const SAMPLE: &str = concat!(
        r#"{"type":"system","subtype":"init","cwd":"/repo","session_id":"s"}"#,
        "\n",
        r#"{"type":"user","message":{"role":"user","content":[{"type":"text","text":"hi"}]},"session_id":"s"}"#,
        "\n",
        r#"{"type":"thinking","subtype":"delta","text":"hmm","session_id":"s"}"#,
        "\n",
        r#"{"type":"assistant","message":{"role":"assistant","content":[{"type":"text","text":"pong"}]},"session_id":"s"}"#,
        "\n",
        r#"{"type":"result","subtype":"success","is_error":false,"result":"pong","session_id":"s"}"#,
        "\n",
    );

    #[test]
    fn stream_json_result_line_is_the_finish_signal() {
        let mut s = StreamOut::new(true);
        let bytes = SAMPLE.as_bytes();
        // Split in the middle of the result line.
        let cut = bytes.len() - 20;
        assert!(!s.feed(&bytes[..cut]));
        assert!(s.result.is_none());
        assert!(s.feed(&bytes[cut..]));
        assert_eq!(
            s.result,
            Some(StreamResult {
                success: true,
                text: "pong".into()
            })
        );
        assert_eq!(s.text(), "pong");
        // A second result does not report "just finished" again.
        assert!(!s.feed(b"{\"type\":\"system\"}\n"));
    }

    #[test]
    fn no_result_line_means_not_finished_but_keeps_the_assistant_text() {
        let mut s = StreamOut::new(true);
        let partial = SAMPLE.lines().take(4).collect::<Vec<_>>().join("\n") + "\n";
        assert!(!s.feed(partial.as_bytes()));
        assert!(s.result.is_none());
        assert_eq!(s.text(), "pong");
    }

    #[test]
    fn failed_result_is_not_success_and_plain_text_still_works() {
        let mut s = StreamOut::new(true);
        s.feed(br#"{"type":"result","subtype":"error_max_structured_output_retries","is_error":true,"result":"","errors":["x"]}"#);
        s.feed(b"\n");
        assert!(!s.result.as_ref().unwrap().success);
        assert_eq!(s.text(), "");

        let mut plain = StreamOut::new(true);
        plain.feed(b"Who is Simon?\n42\n");
        assert!(plain.result.is_none());
        assert_eq!(plain.text(), "Who is Simon?\n42");

        let mut tail = StreamOut::new(true);
        tail.feed(b"no newline at the end");
        assert_eq!(tail.text(), "");
        tail.finish();
        assert_eq!(tail.text(), "no newline at the end");

        let mut raw = StreamOut::new(false);
        raw.feed(b"{\"type\":\"result\"}\nhello");
        assert_eq!(raw.text(), "{\"type\":\"result\"}\nhello");
        assert!(raw.result.is_none());
    }

    #[test]
    fn streaming_json_text_and_end_are_the_answer_and_the_finish_signal() {
        let mut s = StreamOut::new(true);
        assert!(!s.feed(br#"{"type":"available_commands","commands":[]}"#));
        assert!(!s.feed(b"\n"));
        assert!(!s.feed(br#"{"type":"text","data":"pong"}"#));
        assert!(!s.feed(b"\n"));
        assert!(s.feed(
            b"{\"type\":\"end\",\"stopReason\":\"end_turn\",\"sessionId\":\"9877d999-4109-4507-ad18-13b93a91b8da\"}\n"
        ));
        assert_eq!(s.text(), "pong");
        assert_eq!(
            s.result,
            Some(StreamResult {
                success: true,
                text: String::new(),
            })
        );
        // A later line does not report "just finished" again.
        assert!(!s.feed(b"{\"type\":\"usage\"}\n"));

        let mut named = StreamOut::new(true);
        assert!(!named.feed(b"{\"type\":\"text\",\"text\":\"one\"}\n"));
        assert!(named.feed(b"{\"type\":\"end\",\"stopReason\":\"max_turns\"}\n"));
        assert_eq!(named.text(), "one");
        assert!(!named.result.as_ref().unwrap().success);
    }

    #[test]
    fn assistant_messages_before_and_after_a_tool_call_are_joined() {
        let mut s = StreamOut::new(true);
        s.feed(br#"{"type":"assistant","message":{"role":"assistant","content":[{"type":"text","text":"One"}]}}"#);
        s.feed(b"\n");
        s.feed(br#"{"type":"tool_call","subtype":"started","call_id":"c"}"#);
        s.feed(b"\n");
        s.feed(br#"{"type":"assistant","message":{"role":"assistant","content":[{"type":"text","text":"Two"}]}}"#);
        s.feed(b"\n");
        assert_eq!(s.text(), "One\n\nTwo");
    }
}
