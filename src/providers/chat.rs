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

    /// Feed bytes; returns deltas in wire order. After an error every call fails.
    pub fn push(&mut self, bytes: &[u8]) -> Result<Vec<Delta>, DecodeError> {
        if let Some(e) = &self.failed {
            return Err(e.clone());
        }
        let r = self.push_inner(bytes);
        if let Err(e) = &r {
            self.failed = Some(e.clone());
        }
        r
    }

    fn push_inner(&mut self, bytes: &[u8]) -> Result<Vec<Delta>, DecodeError> {
        let mut items = Vec::new();
        self.sse.push(bytes, &mut items).map_err(|e| match e {
            SseError::InvalidUtf8 => DecodeError::InvalidUtf8,
            SseError::LineTooLong => DecodeError::Malformed("line too long".into()),
        })?;
        let mut out = Vec::new();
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
                    self.frame(&d, &mut out)?;
                }
            }
        }
        Ok(out)
    }

    fn frame(&mut self, data: &str, out: &mut Vec<Delta>) -> Result<(), DecodeError> {
        let v: Value =
            serde_json::from_str(data).map_err(|e| DecodeError::Malformed(e.to_string()))?;
        if let Some(err) = v.get("error") {
            let msg = err
                .get("message")
                .and_then(Value::as_str)
                .unwrap_or("unspecified error");
            let code = err.get("code").map(|c| c.to_string()).unwrap_or_default();
            return Err(DecodeError::Provider(
                format!("{code} {msg}").trim().to_string(),
            ));
        }
        if let Some(id) = v.get("id").and_then(Value::as_str) {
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

    /// Decode in pieces of every size from 1 to 17 bytes and check the
    /// result does not depend on how the bytes were split.
    fn decode_all(name: &str) -> (Vec<Delta>, Result<Settled, DecodeError>) {
        let bytes = fixture(name);
        let mut reference = None;
        for piece in 1..=17 {
            let mut d = ChatDecoder::new();
            let mut deltas = Vec::new();
            let mut err = None;
            for c in bytes.chunks(piece) {
                match d.push(c) {
                    Ok(mut v) => deltas.append(&mut v),
                    Err(e) => {
                        err = Some(e);
                        break;
                    }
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
    fn error_after_json_fails_closed() {
        let (_, result) = decode_all("error_after_json");
        assert!(matches!(result, Err(DecodeError::Provider(m)) if m.contains("Upstream")));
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
        assert!(d.push(b"data: {oops}\n\n").is_err());
        assert!(d.push(b"data: [DONE]\n\n").is_err());
        assert!(d.finish().is_err());
    }

    #[test]
    fn data_after_done_fails() {
        let mut d = ChatDecoder::new();
        d.push(b"data: [DONE]\n\n").unwrap();
        assert_eq!(
            d.push(b"data: {\"choices\":[]}\n\n"),
            Err(DecodeError::AfterDone)
        );
    }
}
