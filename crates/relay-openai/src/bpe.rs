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
    if prev == '\n' && !next.is_whitespace() && next != '/' {
        return true;
    }
    if prev.is_ascii_digit() && next.is_ascii() && !next.is_ascii_digit() {
        return true;
    }
    if prev.is_ascii_alphabetic() {
        return next.is_ascii() && !next.is_ascii_alphabetic() && next != '\'';
    }
    matches!(prev, '\u{4E00}'..='\u{9FFF}')
        && matches!(
            next,
            '\u{3000}'..='\u{303F}' | '\u{FF01}'..='\u{FF0F}' | '\u{FF1A}'..='\u{FF20}'
        )
}

fn flush_prefix(buf: &mut String, encoding: BpeEncoding) -> u64 {
    let mut iter = buf.char_indices().rev();
    let Some((mut next_pos, mut next_ch)) = iter.next() else {
        return 0;
    };
    for (prev_pos, prev_ch) in iter {
        if is_safe_boundary(prev_ch, next_ch) {
            let tokens = encoding.count(&buf[..next_pos]);
            buf.drain(..next_pos);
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
}

impl OutputBuffer {
    fn push_text(target: &mut String, text: &str, has_output: &mut bool) {
        if !text.is_empty() {
            target.push_str(text);
            *has_output = true;
        }
    }

    pub(crate) fn record_payload(
        &mut self,
        payload: &Map<String, Value>,
    ) -> Result<(), MeterError> {
        match payload.get("content") {
            None | Some(Value::Null) => {}
            Some(Value::String(text)) => {
                Self::push_text(&mut self.content, text, &mut self.has_output);
            }
            Some(Value::Array(parts)) => {
                for part in parts {
                    let Value::Object(part) = part else {
                        return Err(MeterError::InvalidEvent);
                    };
                    if let Some(text) = optional_string(part.get("text"))? {
                        Self::push_text(&mut self.content, text, &mut self.has_output);
                    }
                    if let Some(refusal) = optional_string(part.get("refusal"))? {
                        Self::push_text(&mut self.refusal, refusal, &mut self.has_output);
                    }
                }
            }
            Some(_) => return Err(MeterError::InvalidEvent),
        }
        if let Some(refusal) = optional_string(payload.get("refusal"))? {
            Self::push_text(&mut self.refusal, refusal, &mut self.has_output);
        }
        if let Some(reasoning) = optional_string(payload.get("reasoning_content"))? {
            Self::push_text(&mut self.reasoning, reasoning, &mut self.has_output);
        }
        match payload.get("tool_calls") {
            None | Some(Value::Null) => {}
            Some(Value::Array(calls)) => {
                for (pos, call) in calls.iter().enumerate() {
                    let Value::Object(call) = call else {
                        return Err(MeterError::InvalidEvent);
                    };
                    let index = match call.get("index") {
                        None | Some(Value::Null) => u64::try_from(pos).unwrap_or(u64::MAX),
                        Some(value) => value.as_u64().ok_or(MeterError::InvalidEvent)?,
                    };
                    match call.get("function") {
                        None | Some(Value::Null) => {}
                        Some(Value::Object(function)) => {
                            let name = optional_string(function.get("name"))?;
                            let arguments = optional_string(function.get("arguments"))?;
                            if name.is_some_and(|s| !s.is_empty())
                                || arguments.is_some_and(|s| !s.is_empty())
                            {
                                let entry = self.tool_calls.entry(index).or_default();
                                if let Some(name) = name {
                                    Self::push_text(&mut entry.0, name, &mut self.has_output);
                                }
                                if let Some(arguments) = arguments {
                                    Self::push_text(&mut entry.1, arguments, &mut self.has_output);
                                }
                            }
                        }
                        Some(_) => return Err(MeterError::InvalidEvent),
                    }
                }
            }
            Some(_) => return Err(MeterError::InvalidEvent),
        }
        Ok(())
    }

    pub(crate) fn buffered_bytes(&self) -> usize {
        let tools: usize = self.tool_calls.values().fold(0_usize, |acc, (name, args)| {
            acc.saturating_add(TOOL_CALL_ENTRY_BYTES)
                .saturating_add(name.len())
                .saturating_add(args.len())
        });
        self.content
            .len()
            .saturating_add(self.refusal.len())
            .saturating_add(self.reasoning.len())
            .saturating_add(tools)
    }

    #[cfg(test)]
    pub(crate) fn tool_call_entries(&self) -> usize {
        self.tool_calls.len()
    }

    fn count_buffered(&self, encoding: BpeEncoding) -> u64 {
        let mut total = encoding
            .count(&self.content)
            .saturating_add(encoding.count(&self.refusal))
            .saturating_add(encoding.count(&self.reasoning));
        for (name, args) in self.tool_calls.values() {
            total = total
                .saturating_add(encoding.count(name))
                .saturating_add(encoding.count(args));
        }
        total
    }

    pub(crate) fn maybe_flush(
        &mut self,
        limit: usize,
        encoding: BpeEncoding,
    ) -> Result<(), MeterError> {
        if self.buffered_bytes() <= limit {
            return Ok(());
        }
        self.flushed_tokens = self
            .flushed_tokens
            .saturating_add(flush_prefix(&mut self.content, encoding))
            .saturating_add(flush_prefix(&mut self.refusal, encoding))
            .saturating_add(flush_prefix(&mut self.reasoning, encoding));
        for (name, args) in self.tool_calls.values_mut() {
            self.flushed_tokens = self
                .flushed_tokens
                .saturating_add(flush_prefix(name, encoding))
                .saturating_add(flush_prefix(args, encoding));
        }
        if self.buffered_bytes() > limit {
            return Err(MeterError::BufferLimitExceeded);
        }
        Ok(())
    }

    pub(crate) fn count_output(&self, encoding: BpeEncoding) -> Option<u64> {
        if !self.has_output {
            return None;
        }
        Some(
            self.flushed_tokens
                .saturating_add(self.count_buffered(encoding)),
        )
    }
}

#[cfg(test)]
mod tests {
    use super::is_safe_boundary;

    #[test]
    fn safe_boundary_rules_preserve_multi_char_tokens() {
        assert!(is_safe_boundary('\n', 'a'));
        assert!(!is_safe_boundary('\n', '\n'));
        assert!(!is_safe_boundary('\n', '/'));
        assert!(is_safe_boundary('1', ' '));
        assert!(!is_safe_boundary('1', '2'));
        assert!(is_safe_boundary('a', ' '));
        assert!(!is_safe_boundary('a', '\''));
        assert!(is_safe_boundary('好', '，'));
        assert!(!is_safe_boundary('你', '好'));
    }
}
