use std::collections::BTreeMap;

use serde_json::{Map, Value};
use tiktoken_rs::tokenizer::{get_tokenizer, Tokenizer};

use crate::error::MeterError;

pub(crate) const TOOL_CALL_ENTRY_BYTES: usize = 64;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum BpeEncoding {
    O200kBase,
    Cl100kBase,
}

impl BpeEncoding {
    pub(crate) fn for_model(model: &str) -> Self {
        match get_tokenizer(model) {
            Some(Tokenizer::Cl100kBase) => Self::Cl100kBase,
            Some(
                Tokenizer::O200kBase
                | Tokenizer::O200kHarmony
                | Tokenizer::P50kBase
                | Tokenizer::R50kBase
                | Tokenizer::P50kEdit
                | Tokenizer::Gpt2,
            )
            | None => Self::O200kBase,
        }
    }

    pub(crate) fn count(self, text: &str) -> u64 {
        let bpe = match self {
            Self::O200kBase => tiktoken_rs::o200k_base_singleton(),
            Self::Cl100kBase => tiktoken_rs::cl100k_base_singleton(),
        };
        u64::try_from(bpe.count_ordinary(text)).unwrap_or(u64::MAX)
    }
}

pub(crate) fn extract_input_segments(request: &Map<String, Value>) -> Vec<String> {
    let mut segments = Vec::new();
    if let Some(Value::Array(messages)) = request.get("messages") {
        for message in messages {
            let Value::Object(message) = message else {
                continue;
            };
            push_string(&mut segments, message.get("role"));
            push_string(&mut segments, message.get("name"));
            if let Some(content) = message.get("content") {
                push_content(&mut segments, content);
            }
            push_string(&mut segments, message.get("refusal"));
            if let Some(Value::Array(calls)) = message.get("tool_calls") {
                for call in calls {
                    if let Some(Value::Object(function)) = call.get("function") {
                        push_string(&mut segments, function.get("name"));
                        push_string(&mut segments, function.get("arguments"));
                    }
                }
            }
        }
    }
    if let Some(tools) = request.get("tools").filter(|value| !value.is_null()) {
        segments.push(tools.to_string());
    }
    segments
}

fn push_string(segments: &mut Vec<String>, value: Option<&Value>) {
    if let Some(Value::String(text)) = value {
        segments.push(text.clone());
    }
}

fn push_content(segments: &mut Vec<String>, content: &Value) {
    match content {
        Value::String(text) => segments.push(text.clone()),
        Value::Array(parts) => {
            for part in parts {
                let Value::Object(part) = part else {
                    continue;
                };
                push_string(segments, part.get("text"));
                push_string(segments, part.get("refusal"));
            }
        }
        Value::Null | Value::Bool(_) | Value::Number(_) | Value::Object(_) => {}
    }
}

fn optional_string(value: Option<&Value>) -> Result<Option<&str>, MeterError> {
    match value {
        None | Some(Value::Null) => Ok(None),
        Some(Value::String(text)) => Ok(Some(text.as_str())),
        Some(_) => Err(MeterError::InvalidEvent),
    }
}

fn is_safe_boundary(prev: char, next: char) -> bool {
    (!prev.is_whitespace() && next == ' ')
        || (prev == '\n' && !next.is_whitespace() && next != '/')
        || (prev.is_ascii_digit() && next.is_ascii() && !next.is_ascii_digit())
        || (prev.is_ascii_alphabetic()
            && next.is_ascii()
            && !next.is_ascii_alphabetic()
            && next != '\'')
        || (matches!(prev, '\u{4E00}'..='\u{9FFF}')
            && matches!(
                next,
                '\u{3000}'..='\u{303F}' | '\u{FF01}'..='\u{FF0F}' | '\u{FF1A}'..='\u{FF20}'
            ))
}

fn flush_prefix(buf: &mut String, encoding: BpeEncoding) -> u64 {
    let mut iter = buf.char_indices().rev();
    let Some((mut next_pos, mut next_ch)) = iter.next() else {
        return 0;
    };
    for (prev_pos, prev_ch) in iter {
        if is_safe_boundary(prev_ch, next_ch) {
            let tokens = encoding.count(&buf[..next_pos]);
            *buf = buf[next_pos..].to_owned();
            return tokens;
        }
        next_pos = prev_pos;
        next_ch = prev_ch;
    }
    0
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub(crate) struct OutputBuffer {
    content: String,
    refusal: String,
    reasoning: String,
    tool_calls: BTreeMap<u64, (String, String)>,
    flushed_tokens: u64,
    has_output: bool,
    overflowed: bool,
}

impl OutputBuffer {
    fn push(target: &mut String, text: &str, has_output: &mut bool) {
        if !text.is_empty() {
            target.push_str(text);
            *has_output = true;
        }
    }

    fn record_part(&mut self, part: &Map<String, Value>) -> Result<(), MeterError> {
        let kind = optional_string(part.get("type"))?;
        let text = optional_string(part.get("text"))?;
        let refusal = optional_string(part.get("refusal"))?;
        let (t, r) = match kind {
            Some("text") => (Some(text.ok_or(MeterError::InvalidEvent)?), None),
            Some("refusal") => (None, Some(refusal.ok_or(MeterError::InvalidEvent)?)),
            Some(_) => return Err(MeterError::InvalidEvent),
            None if text.is_none() && refusal.is_none() => return Err(MeterError::InvalidEvent),
            None => (text, refusal),
        };
        if !self.overflowed {
            Self::push(&mut self.content, t.unwrap_or(""), &mut self.has_output);
            Self::push(&mut self.refusal, r.unwrap_or(""), &mut self.has_output);
        }
        Ok(())
    }

    fn record_tool_call(&mut self, pos: usize, call: &Value) -> Result<(), MeterError> {
        let Value::Object(call) = call else {
            return Err(MeterError::InvalidEvent);
        };
        let index = match call.get("index") {
            None | Some(Value::Null) => u64::try_from(pos).unwrap_or(u64::MAX),
            Some(v) => v.as_u64().ok_or(MeterError::InvalidEvent)?,
        };
        let Some(func) = call.get("function").filter(|v| !v.is_null()) else {
            return Ok(());
        };
        let Value::Object(func) = func else {
            return Err(MeterError::InvalidEvent);
        };
        let name = optional_string(func.get("name"))?.unwrap_or("");
        let args = optional_string(func.get("arguments"))?.unwrap_or("");
        if !self.overflowed && (!name.is_empty() || !args.is_empty()) {
            let entry = self.tool_calls.entry(index).or_default();
            Self::push(&mut entry.0, name, &mut self.has_output);
            Self::push(&mut entry.1, args, &mut self.has_output);
        }
        Ok(())
    }

    pub(crate) fn record_payload(
        &mut self,
        payload: &Map<String, Value>,
    ) -> Result<(), MeterError> {
        match payload.get("content") {
            Some(Value::String(text)) if !self.overflowed => {
                Self::push(&mut self.content, text, &mut self.has_output);
            }
            None | Some(Value::Null | Value::String(_)) => {}
            Some(Value::Array(parts)) => {
                for part in parts {
                    let Value::Object(part) = part else {
                        return Err(MeterError::InvalidEvent);
                    };
                    self.record_part(part)?;
                }
            }
            Some(_) => return Err(MeterError::InvalidEvent),
        }
        let refusal = optional_string(payload.get("refusal"))?.unwrap_or("");
        let reasoning = optional_string(payload.get("reasoning_content"))?.unwrap_or("");
        if !self.overflowed {
            Self::push(&mut self.refusal, refusal, &mut self.has_output);
            Self::push(&mut self.reasoning, reasoning, &mut self.has_output);
        }
        match payload.get("tool_calls") {
            None | Some(Value::Null) => Ok(()),
            Some(Value::Array(calls)) => calls
                .iter()
                .enumerate()
                .try_for_each(|(p, c)| self.record_tool_call(p, c)),
            Some(_) => Err(MeterError::InvalidEvent),
        }
    }

    pub(crate) fn buffered_bytes(&self) -> usize {
        let tools = self.tool_calls.values().fold(0_usize, |a, (n, g)| {
            a.saturating_add(TOOL_CALL_ENTRY_BYTES)
                .saturating_add(n.len())
                .saturating_add(g.len())
        });
        [&self.content, &self.refusal, &self.reasoning]
            .into_iter()
            .fold(tools, |a, s| a.saturating_add(s.len()))
    }

    #[cfg(test)]
    pub(crate) fn tool_call_entries(&self) -> usize {
        self.tool_calls.len()
    }

    #[cfg(test)]
    pub(crate) fn total_capacity(&self) -> usize {
        self.tool_calls
            .values()
            .map(|(n, a)| n.capacity() + a.capacity())
            .sum::<usize>()
            + self.content.capacity()
            + self.refusal.capacity()
            + self.reasoning.capacity()
    }

    fn count_buffered(&self, encoding: BpeEncoding) -> u64 {
        let base = [&self.content, &self.refusal, &self.reasoning]
            .into_iter()
            .fold(0_u64, |a, s| a.saturating_add(encoding.count(s)));
        self.tool_calls.values().fold(base, |a, (n, g)| {
            a.saturating_add(encoding.count(n))
                .saturating_add(encoding.count(g))
        })
    }

    pub(crate) fn maybe_flush(&mut self, limit: usize, encoding: BpeEncoding) {
        if self.overflowed || self.buffered_bytes() <= limit {
            return;
        }
        for buf in [&mut self.content, &mut self.refusal, &mut self.reasoning] {
            self.flushed_tokens = self
                .flushed_tokens
                .saturating_add(flush_prefix(buf, encoding));
        }
        for (name, args) in self.tool_calls.values_mut() {
            self.flushed_tokens = self
                .flushed_tokens
                .saturating_add(flush_prefix(name, encoding))
                .saturating_add(flush_prefix(args, encoding));
        }
        if self.buffered_bytes() > limit {
            self.overflowed = true;
            (self.content, self.refusal, self.reasoning) =
                (String::new(), String::new(), String::new());
            self.tool_calls.clear();
        }
    }

    pub(crate) fn count_output(&self, encoding: BpeEncoding) -> Option<u64> {
        (!self.overflowed && self.has_output).then(|| {
            self.flushed_tokens
                .saturating_add(self.count_buffered(encoding))
        })
    }
}

#[cfg(test)]
mod tests {
    use super::is_safe_boundary;

    #[test]
    fn safe_boundary_rules_preserve_multi_char_tokens() {
        let ok = [
            ('\n', 'a'),
            ('1', ','),
            ('a', ','),
            ('好', '，'),
            ('α', ' '),
            ('д', ' '),
            ('م', ' '),
            ('あ', ' '),
            ('한', ' '),
        ];
        let no = [
            (' ', ' '),
            ('\n', '\n'),
            ('\n', '/'),
            ('1', '2'),
            ('a', '\''),
            ('你', '好'),
        ];
        assert!(ok.into_iter().all(|(p, n)| is_safe_boundary(p, n)));
        assert!(no.into_iter().all(|(p, n)| !is_safe_boundary(p, n)));
    }
}
