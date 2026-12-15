//! Chat Completions stream decoder (OpenRouter profile first).
//!
//! The decoder turns SSE bytes into ordered deltas and, only after the
//! terminal `[DONE]` marker, a settled result. End of input without the
//! marker is a truncation, not a success. Anything doubtful fails closed.

use serde_json::Value;

use super::sse::{SseError, SseItem, SseParser};

#[derive(Clone, Debug, PartialEq)]
pub enum Delta {
    Text(String),
    Reasoning(String),
    ToolCall {
        index: u64,
        id: Option<String>,
        name: Option<String>,
        arguments: String,
    },
    Finish(String),
    Usage(Value),
    Comment(String),
    Done,
}

#[derive(Clone, Debug, PartialEq)]
pub struct ToolCall {
    pub index: u64,
    pub id: String,
    pub name: String,
    pub arguments: String,
}

#[derive(Clone, Debug, PartialEq)]
pub struct Settled {
    pub text: String,
    pub reasoning: String,
    pub finish: String,
    /// `None` when the provider never reported usage: unknown, not zero.
    pub usage: Option<Value>,
    pub tool_calls: Vec<ToolCall>,
    pub provider_id: Option<String>,
}

#[derive(Clone, Debug, PartialEq)]
pub enum DecodeError {
    InvalidUtf8,
    Malformed(String),
    Provider(String),
    ConflictingFinish { first: String, then: String },
    ConflictingId(String),
    MissingFinish,
    Truncated,
    AfterDone,
}

impl std::fmt::Display for DecodeError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            DecodeError::InvalidUtf8 => write!(f, "stream was not valid UTF-8"),
            DecodeError::Malformed(m) => write!(f, "malformed stream data: {m}"),
            DecodeError::Provider(m) => write!(f, "provider reported an error: {m}"),
            DecodeError::ConflictingFinish { first, then } => {
                write!(f, "conflicting finish reasons {first} then {then}")
            }
            DecodeError::ConflictingId(m) => write!(f, "conflicting tool call identity: {m}"),
            DecodeError::MissingFinish => write!(f, "stream ended without a finish reason"),
            DecodeError::Truncated => write!(f, "stream ended before [DONE]"),
            DecodeError::AfterDone => write!(f, "data after [DONE]"),
        }
    }
}

/// Result of feeding bytes to the decoder.
#[derive(Debug, Default, PartialEq)]
pub struct Pushed {
    pub deltas: Vec<Delta>,
    pub error: Option<DecodeError>,
}

/// Longest finish reason kept; real ones are short words such as `stop`.
pub const FINISH_MAX: usize = 64;
/// Deepest usage record kept: object or array nesting levels. Real usage
/// records are two or three levels deep.
pub const USAGE_DEPTH_MAX: usize = 8;

/// Nesting depth of a JSON value (a scalar is 0), stopping early once over
/// `limit` so a hostile value cannot make this expensive.
pub fn depth_over(v: &Value, limit: usize) -> bool {
    fn walk(v: &Value, left: usize) -> bool {
        let children: Box<dyn Iterator<Item = &Value>> = match v {
            Value::Array(a) => Box::new(a.iter()),
            Value::Object(o) => Box::new(o.values()),
            _ => return false,
        };
        if left == 0 {
            return true;
        }
        children.into_iter().any(|c| walk(c, left - 1))
    }
    walk(v, limit)
}

/// Describe a provider error with fixed text only. Provider messages and
/// codes can echo request data, the credential included, so nothing the
/// provider sent is kept verbatim: a code is recognised only as a three-digit
/// HTTP status (numeric, or a string of exactly three digits) and otherwise
/// dropped.
fn provider_error_summary(err: &Value) -> String {
    let status: Option<u16> = match err.get("code") {
        Some(Value::Number(n)) => n.as_u64().and_then(|n| u16::try_from(n).ok()),
        Some(Value::String(s)) if s.len() == 3 && s.bytes().all(|b| b.is_ascii_digit()) => {
            s.parse().ok()
        }
        _ => None,
    }
    .filter(|n| (100..=599).contains(n));
    let kind = match status {
        Some(401 | 403) => {
            "the provider denied the request; check the credential reference in config.json"
        }
        Some(402) => "the provider requires payment or credit",
        Some(429) => "the provider is rate limiting requests",
        _ => "the provider reported an error in the stream",
    };
    match status {
        Some(c) => format!("{kind} (code {c})"),
        None => kind.to_string(),
    }
}

#[derive(Default)]
struct CallAcc {
    id: Option<String>,
    name: Option<String>,
    arguments: String,
}

#[derive(Default)]
pub struct ChatDecoder {
    sse: SseParser,
    text: String,
    reasoning: String,
    finish: Option<String>,
    usage: Option<Value>,
    calls: Vec<(u64, CallAcc)>,
    provider_id: Option<String>,
    done: bool,
    failed: Option<DecodeError>,
}

impl ChatDecoder {
    pub fn new() -> Self {
        Self::default()
    }

    /// Feed bytes. Returns the deltas decoded in wire order and, if the
    /// stream went bad, the error. Deltas completed before the error are
    /// returned too, so what is recorded never depends on how the transport
    /// split the bytes. After an error every call fails.
    pub fn push(&mut self, bytes: &[u8]) -> Pushed {
        if let Some(e) = &self.failed {
            return Pushed {
                deltas: Vec::new(),
                error: Some(e.clone()),
            };
        }
        let mut deltas = Vec::new();
        let error = self.push_inner(bytes, &mut deltas).err();
        if let Some(e) = &error {
            self.failed = Some(e.clone());
        }
        Pushed { deltas, error }
    }

    /// True once `[DONE]` arrived; nothing after it may follow.
    pub fn is_done(&self) -> bool {
        self.done
    }

    fn push_inner(&mut self, bytes: &[u8], out: &mut Vec<Delta>) -> Result<(), DecodeError> {
        let mut items = Vec::new();
        let parsed = self.sse.push(bytes, &mut items).map_err(|e| match e {
            SseError::InvalidUtf8 => DecodeError::InvalidUtf8,
            SseError::TooLarge => DecodeError::Malformed("event too large".into()),
        });
        for item in items {
            match item {
                SseItem::Comment(c) => out.push(Delta::Comment(c)),
                SseItem::Data(d) => {
                    if self.done {
                        return Err(DecodeError::AfterDone);
                    }
                    if d.trim() == "[DONE]" {
                        self.done = true;
                        out.push(Delta::Done);
                        continue;
                    }
                    self.frame(&d, out)?;
                }
            }
        }
        parsed
    }

    fn frame(&mut self, data: &str, out: &mut Vec<Delta>) -> Result<(), DecodeError> {
        // serde_json's messages name positions, never the input text.
        let v: Value =
            serde_json::from_str(data).map_err(|e| DecodeError::Malformed(e.to_string()))?;
        if let Some(err) = v.get("error") {
            return Err(DecodeError::Provider(provider_error_summary(err)));
        }
        if let Some(id) = v.get("id").and_then(Value::as_str) {
            // Recorded with the settled answer; keep it a short identifier.
            if id.len() > 256 {
                return Err(DecodeError::Malformed("response id too long".into()));
            }
            match &self.provider_id {
                None => self.provider_id = Some(id.to_string()),
                Some(prev) if prev != id => {
                    return Err(DecodeError::ConflictingId(
                        "response id changed mid-stream".into(),
                    ))
                }
                _ => {}
            }
        }
        let choices = match v.get("choices") {
            Some(Value::Array(a)) => a.as_slice(),
            None | Some(Value::Null) => &[],
            Some(_) => return Err(DecodeError::Malformed("choices is not an array".into())),
        };
        for choice in choices {
            let index = choice.get("index").and_then(Value::as_u64).unwrap_or(0);
            if index != 0 {
                return Err(DecodeError::Malformed("more than one choice".into()));
            }
            if let Some(delta) = choice.get("delta") {
                self.delta(delta, out)?;
            }
            if let Some(reason) = choice.get("finish_reason").and_then(Value::as_str) {
                // Checked before anything else uses it, conflict reports
                // included, so no provider-sized text reaches a record.
                if reason.len() > FINISH_MAX {
                    return Err(DecodeError::Malformed("finish reason too long".into()));
                }
                if reason == "error" {
                    return Err(DecodeError::Provider(
                        "the provider ended the reply with an error".into(),
                    ));
                }
                match &self.finish {
                    None => {
                        self.finish = Some(reason.to_string());
                        out.push(Delta::Finish(reason.to_string()));
                    }
                    Some(prev) if prev == reason => {}
                    Some(prev) => {
                        return Err(DecodeError::ConflictingFinish {
                            first: prev.clone(),
                            then: reason.to_string(),
                        })
                    }
                }
            }
        }
        if let Some(usage) = v.get("usage").filter(|u| !u.is_null()) {
            if depth_over(usage, USAGE_DEPTH_MAX) {
                return Err(DecodeError::Malformed(
                    "usage record nested too deeply".into(),
                ));
            }
            self.usage = Some(usage.clone());
            out.push(Delta::Usage(usage.clone()));
        }
        Ok(())
    }

    fn delta(&mut self, delta: &Value, out: &mut Vec<Delta>) -> Result<(), DecodeError> {
        let reasoning = delta
            .get("reasoning")
            .or_else(|| delta.get("reasoning_content"))
            .and_then(Value::as_str);
        // Empty fragments are kept: the record shows what the wire carried.
        if let Some(r) = reasoning {
            self.reasoning.push_str(r);
            out.push(Delta::Reasoning(r.to_string()));
        }
        if let Some(t) = delta.get("content").and_then(Value::as_str) {
            self.text.push_str(t);
            out.push(Delta::Text(t.to_string()));
        }
        if let Some(calls) = delta.get("tool_calls").and_then(Value::as_array) {
            for call in calls {
                let index = call
                    .get("index")
                    .and_then(Value::as_u64)
                    .ok_or_else(|| DecodeError::Malformed("tool call without index".into()))?;
                let id = call.get("id").and_then(Value::as_str).map(str::to_string);
                let func = call.get("function");
                let name = func
                    .and_then(|f| f.get("name"))
                    .and_then(Value::as_str)
                    .map(str::to_string);
                let args = func
                    .and_then(|f| f.get("arguments"))
                    .and_then(Value::as_str)
                    .unwrap_or("")
                    .to_string();
                let pos = match self.calls.iter().position(|(i, _)| *i == index) {
                    Some(p) => p,
                    None => {
                        self.calls.push((index, CallAcc::default()));
                        self.calls.len() - 1
                    }
                };
                let acc = &mut self.calls[pos].1;
                for (slot, new, what) in [(&mut acc.id, &id, "id"), (&mut acc.name, &name, "name")]
                {
                    if let Some(n) = new.as_ref().filter(|n| !n.is_empty()) {
                        match slot {
                            None => *slot = Some(n.clone()),
                            Some(prev) if prev == n => {}
                            Some(_) => {
                                return Err(DecodeError::ConflictingId(format!(
                                    "tool call {index} {what} changed"
                                )))
                            }
                        }
                    }
                }
                acc.arguments.push_str(&args);
                out.push(Delta::ToolCall {
                    index,
                    id,
                    name,
                    arguments: args,
                });
            }
        }
        Ok(())
    }

    /// Call at end of input. Only a stream drained through `[DONE]` settles.
    pub fn finish(mut self) -> Result<Settled, DecodeError> {
        if let Some(e) = self.failed.take() {
            return Err(e);
        }
        if !self.done || self.sse.has_partial() {
            return Err(DecodeError::Truncated);
        }
        let finish = self.finish.ok_or(DecodeError::MissingFinish)?;
        let mut tool_calls = Vec::new();
        for (index, acc) in self.calls {
            let (Some(id), Some(name)) = (acc.id, acc.name) else {
                return Err(DecodeError::ConflictingId(format!(
                    "tool call {index} has no id or name"
                )));
            };
            tool_calls.push(ToolCall {
                index,
                id,
                name,
                arguments: acc.arguments,
            });
        }
        Ok(Settled {
            text: self.text,
            reasoning: self.reasoning,
            finish,
            usage: self.usage,
            tool_calls,
            provider_id: self.provider_id,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn fixture(name: &str) -> Vec<u8> {
        let path = format!(
            "{}/tests/fixtures/openrouter/{name}.sse",
            env!("CARGO_MANIFEST_DIR")
        );
        std::fs::read(path).expect("fixture exists")
    }

    /// Decode in pieces of every size from 1 to 17 bytes and in one piece,
    /// and check the result does not depend on how the bytes were split.
    fn decode_all(name: &str) -> (Vec<Delta>, Result<Settled, DecodeError>) {
        decode_bytes(name, &fixture(name))
    }

    /// Every recorded fixture decodes exactly as recorded in
    /// `decoded.txt`; a parser change that alters any of them shows here.
    #[test]
    fn fixtures_decode_as_recorded() {
        let dir = format!("{}/tests/fixtures/openrouter", env!("CARGO_MANIFEST_DIR"));
        let mut names: Vec<String> = std::fs::read_dir(&dir)
            .unwrap()
            .filter_map(|e| e.ok()?.file_name().into_string().ok())
            .filter(|n| n.ends_with(".sse"))
            .collect();
        names.sort();
        let mut got = String::new();
        for n in &names {
            let (deltas, result) = decode_all(n.trim_end_matches(".sse"));
            got.push_str(&format!("{n}\n{deltas:?}\n{result:?}\n\n"));
        }
        let path = format!("{dir}/decoded.txt");
        if std::env::var_os("SMIDDY_BLESS").is_some() {
            std::fs::write(&path, &got).unwrap();
        }
        let want = std::fs::read_to_string(&path).expect("decoded.txt");
        assert_eq!(got, want);
    }

    fn decode_bytes(name: &str, bytes: &[u8]) -> (Vec<Delta>, Result<Settled, DecodeError>) {
        let mut reference = None;
        for piece in (1..=17).chain([bytes.len().max(1)]) {
            let mut d = ChatDecoder::new();
            let mut deltas = Vec::new();
            let mut err = None;
            for c in bytes.chunks(piece) {
                let mut pushed = d.push(c);
                deltas.append(&mut pushed.deltas);
                if let Some(e) = pushed.error {
                    err = Some(e);
                    break;
                }
            }
            let result = match err {
                Some(e) => Err(e),
                None => d.finish(),
            };
            let merged = merge(deltas);
            match &reference {
                None => reference = Some((merged, result)),
                Some((m, r)) => {
                    assert_eq!(m, &merged, "{name} deltas differ at piece {piece}");
                    assert_eq!(r, &result, "{name} result differs at piece {piece}");
                }
            }
        }
        reference.unwrap()
    }

    /// Adjacent text pieces may split differently by read size; compare joined.
    fn merge(deltas: Vec<Delta>) -> Vec<Delta> {
        let mut out: Vec<Delta> = Vec::new();
        for d in deltas {
            match (out.last_mut(), d) {
                (Some(Delta::Text(a)), Delta::Text(b)) => a.push_str(&b),
                (Some(Delta::Reasoning(a)), Delta::Reasoning(b)) => a.push_str(&b),
                (_, d) => out.push(d),
            }
        }
        out
    }

    #[test]
    fn tool_call_with_repeated_finish_settles_once() {
        let (deltas, result) = decode_all("tool_call_double_finish");
        let finishes = deltas
            .iter()
            .filter(|d| matches!(d, Delta::Finish(_)))
            .count();
        assert_eq!(finishes, 1);
        assert_eq!(
            deltas
                .iter()
                .filter(|d| matches!(d, Delta::Comment(_)))
                .count(),
            2
        );
        let s = result.unwrap();
        assert_eq!(s.finish, "tool_calls");
        assert_eq!(s.tool_calls.len(), 1);
        assert_eq!(s.tool_calls[0].id, "call_fixture_1");
        assert_eq!(s.tool_calls[0].name, "echo");
        assert_eq!(s.tool_calls[0].arguments, "{\"text\": \"ok\"}");
        assert_eq!(s.usage.unwrap()["total_tokens"], 49);
        assert!(s.text.is_empty());
    }

    #[test]
    fn reasoning_stays_distinct_and_late_usage_arrives() {
        let (deltas, result) = decode_all("text_reasoning_late_usage");
        let s = result.unwrap();
        assert_eq!(s.text, "Caf\u{e9} cr\u{e8}me br\u{fb}l\u{e9}e \u{1f36e}");
        assert_eq!(s.reasoning, "Thinking about the answer.");
        assert_eq!(s.finish, "stop");
        assert_eq!(s.usage.unwrap()["completion_tokens"], 9);
        let usage_pos = deltas
            .iter()
            .position(|d| matches!(d, Delta::Usage(_)))
            .unwrap();
        let finish_pos = deltas
            .iter()
            .position(|d| matches!(d, Delta::Finish(_)))
            .unwrap();
        assert!(usage_pos > finish_pos, "usage arrives after the finish");
        assert_eq!(deltas.last(), Some(&Delta::Done));
    }

    #[test]
    fn multiline_data_and_absent_usage_is_unknown() {
        let (_, result) = decode_all("multiline_no_usage");
        let s = result.unwrap();
        assert_eq!(s.text, "Hello, world");
        assert_eq!(s.usage, None);
    }

    #[test]
    fn eof_without_done_is_truncated() {
        let (deltas, result) = decode_all("missing_done");
        assert!(deltas.contains(&Delta::Finish("stop".into())));
        assert_eq!(result, Err(DecodeError::Truncated));
    }

    #[test]
    fn error_after_json_fails_closed_and_keeps_the_prefix() {
        let (deltas, result) = decode_all("error_after_json");
        assert!(matches!(&result, Err(DecodeError::Provider(m)) if m.contains("code 502")));
        // The text before the error survives even when both frames arrive in one read.
        assert!(deltas.contains(&Delta::Text("Partial".into())));
    }

    #[test]
    fn provider_error_text_is_never_kept() {
        // A provider may echo the request, credential included, in its message.
        let (_, result) = decode_all("error_echoes_key");
        let Err(DecodeError::Provider(m)) = result else {
            panic!("expected a provider error");
        };
        assert!(!m.contains("sk-"), "{m}");
        assert!(!m.contains("Bearer"), "{m}");
        assert!(m.contains("denied") && m.contains("401"), "{m}");
        // Codes that are not an HTTP status are dropped, credential-shaped
        // identifiers included.
        for code in [
            serde_json::json!("Bearer sk-x"),
            serde_json::json!("sk-fixture-echoed-key-1234"),
            serde_json::json!("abc"),
            serde_json::json!("invalid_api_key"),
            serde_json::json!(99_999),
        ] {
            let e = serde_json::json!({"code": code, "message": "m"});
            assert_eq!(
                provider_error_summary(&e),
                "the provider reported an error in the stream",
                "{code}"
            );
        }
        let e = serde_json::json!({"code": "429"});
        assert!(provider_error_summary(&e).ends_with("(code 429)"));
        // The fixture with the key in the code field.
        let (_, result) = decode_all("error_code_echoes_key");
        let Err(DecodeError::Provider(m)) = result else {
            panic!("expected a provider error");
        };
        assert!(!m.contains("sk-"), "{m}");
    }

    #[test]
    fn an_error_finish_fails_closed() {
        let (_, result) = decode_all("finish_error");
        assert!(matches!(result, Err(DecodeError::Provider(_))));
    }

    #[test]
    fn a_leading_bom_does_not_drop_the_first_frame() {
        let mut bytes = b"\xef\xbb\xbf".to_vec();
        bytes.extend(fixture("multiline_no_usage"));
        let (_, result) = decode_bytes("bom", &bytes);
        assert_eq!(result.unwrap().text, "Hello, world");
    }

    #[test]
    fn malformed_frame_after_json_fails_closed() {
        let (_, result) = decode_all("malformed_after_json");
        assert!(matches!(result, Err(DecodeError::Malformed(_))));
    }

    #[test]
    fn conflicting_finish_fails() {
        let (_, result) = decode_all("conflicting_finish");
        assert!(matches!(result, Err(DecodeError::ConflictingFinish { .. })));
    }

    #[test]
    fn done_without_finish_fails() {
        let (_, result) = decode_all("done_without_finish");
        assert_eq!(result, Err(DecodeError::MissingFinish));
    }

    #[test]
    fn errors_are_sticky() {
        let mut d = ChatDecoder::new();
        assert!(d.push(b"data: {oops}\n\n").error.is_some());
        assert!(d.push(b"data: [DONE]\n\n").error.is_some());
        assert!(d.finish().is_err());
    }

    #[test]
    fn an_overlong_conflicting_finish_fails_without_keeping_it() {
        let mut d = ChatDecoder::new();
        assert!(d
            .push(
                b"data: {\"choices\":[{\"index\":0,\"delta\":{},\"finish_reason\":\"stop\"}]}\n\n"
            )
            .error
            .is_none());
        let frame = format!(
            "data: {{\"choices\":[{{\"index\":0,\"delta\":{{}},\"finish_reason\":\"{}\"}}]}}\n\n",
            "z".repeat(1 << 20)
        );
        let err = d.push(frame.as_bytes()).error.unwrap();
        assert!(matches!(err, DecodeError::Malformed(_)), "{err:?}");
        assert!(err.to_string().len() < 200);
    }

    #[test]
    fn deeply_nested_usage_fails() {
        let deep = format!("{}1{}", "[".repeat(124), "]".repeat(124));
        let mut d = ChatDecoder::new();
        let frame = format!("data: {{\"choices\":[],\"usage\":{deep}}}\n\n");
        assert!(matches!(
            d.push(frame.as_bytes()).error,
            Some(DecodeError::Malformed(_))
        ));
        // Ordinary usage passes.
        let mut d = ChatDecoder::new();
        let ok = b"data: {\"choices\":[],\"usage\":{\"prompt_tokens\":1,\"details\":{\"cached\":[0]}}}\n\n";
        assert!(d.push(ok).error.is_none());
    }

    #[test]
    fn an_overlong_response_id_fails() {
        let mut d = ChatDecoder::new();
        let frame = format!(
            "data: {{\"id\":\"{}\",\"choices\":[]}}\n\n",
            "x".repeat(300)
        );
        assert!(matches!(
            d.push(frame.as_bytes()).error,
            Some(DecodeError::Malformed(_))
        ));
    }

    #[test]
    fn data_after_done_fails() {
        let mut d = ChatDecoder::new();
        assert_eq!(d.push(b"data: [DONE]\n\n").error, None);
        assert!(d.is_done());
        assert_eq!(
            d.push(b"data: {\"choices\":[]}\n\n").error,
            Some(DecodeError::AfterDone)
        );
    }
}
