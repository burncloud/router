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
        if get_tokenizer(model) == Some(Tokenizer::Cl100kBase) {
            Self::Cl100kBase
        } else {
            Self::O200kBase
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

fn push_func(segments: &mut Vec<String>, func: &Map<String, Value>) {
    push_string(segments, func.get("name"));
    push_string(segments, func.get("arguments"));
}

pub(crate) fn extract_input(request: &Map<String, Value>) -> (Vec<String>, u64) {
    let mut segments = Vec::new();
    let mut overhead = 0_u64;
    if let Some(Value::Array(messages)) = request.get("messages") {
        overhead = overhead.saturating_add(3);
        for message in messages {
            let Value::Object(message) = message else {
                continue;
            };
            overhead = overhead.saturating_add(3);
            push_string(&mut segments, message.get("role"));
            if let Some(Value::String(name)) = message.get("name") {
                segments.push(name.clone());
                overhead = overhead.saturating_add(1);
            }
            push_content(&mut segments, message.get("content"));
            push_string(&mut segments, message.get("refusal"));
            push_string(&mut segments, message.get("reasoning_content"));
            if let Some(Value::Object(func)) = message.get("function_call") {
                push_func(&mut segments, func);
            }
            if let Some(Value::Array(calls)) = message.get("tool_calls") {
                for call in calls {
                    if let Some(Value::Object(func)) = call.get("function") {
                        push_func(&mut segments, func);
                    }
                }
            }
        }
    }
    for key in ["tools", "functions", "response_format"] {
        if let Some(value) = request.get(key).filter(|value| !value.is_null()) {
            segments.push(value.to_string());
        }
    }
    (segments, overhead)
}

fn push_string(segments: &mut Vec<String>, value: Option<&Value>) {
    if let Some(Value::String(text)) = value {
        segments.push(text.clone());
    }
}

fn push_content(segments: &mut Vec<String>, content: Option<&Value>) {
    match content {
        Some(Value::String(text)) => segments.push(text.clone()),
        Some(Value::Array(parts)) => {
            for part in parts {
                if let Value::Object(part) = part {
                    push_string(segments, part.get("text"));
                    push_string(segments, part.get("refusal"));
                }
            }
        }
        None | Some(Value::Null | Value::Bool(_) | Value::Number(_) | Value::Object(_)) => {}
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

fn parse_function(func: &Map<String, Value>) -> Result<(&str, &str), MeterError> {
    Ok((
        optional_string(func.get("name"))?.unwrap_or(""),
        optional_string(func.get("arguments"))?.unwrap_or(""),
    ))
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub(crate) struct OutputBuffer {
    fields: [String; 5],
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

    fn push_field(&mut self, idx: usize, text: &str) {
        if !self.overflowed {
            Self::push(&mut self.fields[idx], text, &mut self.has_output);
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
        self.push_field(0, t.unwrap_or(""));
        self.push_field(1, r.unwrap_or(""));
        Ok(())
    }

    fn record_tool_call(&mut self, pos: Option<usize>, call: &Value) -> Result<(), MeterError> {
        let Value::Object(call) = call else {
            return Err(MeterError::InvalidEvent);
        };
        let index = match call.get("index") {
            None | Some(Value::Null) => {
                u64::try_from(pos.ok_or(MeterError::InvalidEvent)?).unwrap_or(u64::MAX)
            }
            Some(v) => v.as_u64().ok_or(MeterError::InvalidEvent)?,
        };
        let Some(func) = call.get("function").filter(|v| !v.is_null()) else {
            return Ok(());
        };
        let Value::Object(func) = func else {
            return Err(MeterError::InvalidEvent);
        };
        let (name, args) = parse_function(func)?;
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
        streaming: bool,
    ) -> Result<(), MeterError> {
        match payload.get("content") {
            Some(Value::String(text)) => self.push_field(0, text),
            None | Some(Value::Null) => {}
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
        self.push_field(1, optional_string(payload.get("refusal"))?.unwrap_or(""));
        self.push_field(
            2,
            optional_string(payload.get("reasoning_content"))?.unwrap_or(""),
        );
        match payload.get("function_call") {
            None | Some(Value::Null) => {}
            Some(Value::Object(func)) => {
                let (name, args) = parse_function(func)?;
                self.push_field(3, name);
                self.push_field(4, args);
            }
            Some(_) => return Err(MeterError::InvalidEvent),
        }
        match payload.get("tool_calls") {
            None | Some(Value::Null) => Ok(()),
            Some(Value::Array(calls)) => calls
                .iter()
                .enumerate()
                .try_for_each(|(p, c)| self.record_tool_call((!streaming).then_some(p), c)),
            Some(_) => Err(MeterError::InvalidEvent),
        }
    }

    fn all_buffers(&self) -> impl Iterator<Item = &String> {
        self.fields
            .iter()
            .chain(self.tool_calls.values().flat_map(|(n, a)| [n, a]))
    }

    pub(crate) fn buffered_bytes(&self) -> usize {
        let overhead = self.tool_calls.len().saturating_mul(TOOL_CALL_ENTRY_BYTES);
        self.all_buffers()
            .fold(overhead, |a, s| a.saturating_add(s.len()))
    }

    #[cfg(test)]
    pub(crate) fn tool_call_entries(&self) -> usize {
        self.tool_calls.len()
    }

    #[cfg(test)]
    pub(crate) fn total_capacity(&self) -> usize {
        self.all_buffers().map(String::capacity).sum()
    }

    fn count_buffered(&self, encoding: BpeEncoding) -> u64 {
        self.all_buffers()
            .fold(0_u64, |a, s| a.saturating_add(encoding.count(s)))
    }

    pub(crate) fn maybe_flush(&mut self, limit: usize, encoding: BpeEncoding) {
        if self.overflowed || self.buffered_bytes() <= limit {
            return;
        }
        let flushed: u64 = self
            .fields
            .iter_mut()
            .chain(self.tool_calls.values_mut().flat_map(|(n, a)| [n, a]))
            .fold(0_u64, |a, b| a.saturating_add(flush_prefix(b, encoding)));
        self.flushed_tokens = self.flushed_tokens.saturating_add(flushed);
        if self.buffered_bytes() > limit {
            self.overflowed = true;
            self.fields = Default::default();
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
        let pair = |s: &str| {
            let mut it = s.chars();
            is_safe_boundary(it.next().unwrap(), it.next().unwrap())
        };
        let ok = ["\na", "1,", "a,", "好，", "α ", "д ", "م ", "あ ", "한 "];
        let no = ["  ", "\n\n", "\n/", "12", "a'", "你好"];
        assert!(ok.into_iter().all(pair));
        assert!(no.into_iter().all(|s| !pair(s)));
    }
}
