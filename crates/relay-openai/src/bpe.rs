use std::collections::BTreeMap;

use serde_json::{Map, Value};
use tiktoken_rs::tokenizer::{get_tokenizer, Tokenizer};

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

    pub(crate) fn record_payload(&mut self, payload: &Map<String, Value>) {
        if let Some(content) = payload.get("content") {
            match content {
                Value::String(text) => {
                    Self::push_text(&mut self.content, text, &mut self.has_output);
                }
                Value::Array(parts) => {
                    for part in parts {
                        let Value::Object(part) = part else {
                            continue;
                        };
                        if let Some(Value::String(text)) = part.get("text") {
                            Self::push_text(&mut self.content, text, &mut self.has_output);
                        }
                        if let Some(Value::String(refusal)) = part.get("refusal") {
                            Self::push_text(&mut self.refusal, refusal, &mut self.has_output);
                        }
                    }
                }
                Value::Null | Value::Bool(_) | Value::Number(_) | Value::Object(_) => {}
            }
        }
        if let Some(Value::String(refusal)) = payload.get("refusal") {
            Self::push_text(&mut self.refusal, refusal, &mut self.has_output);
        }
        if let Some(Value::String(reasoning)) = payload.get("reasoning_content") {
            Self::push_text(&mut self.reasoning, reasoning, &mut self.has_output);
        }
        if let Some(Value::Array(calls)) = payload.get("tool_calls") {
            for (pos, call) in calls.iter().enumerate() {
                let Some(Value::Object(function)) = call.get("function") else {
                    continue;
                };
                let index = call
                    .get("index")
                    .and_then(Value::as_u64)
                    .unwrap_or_else(|| u64::try_from(pos).unwrap_or(u64::MAX));
                let entry = self.tool_calls.entry(index).or_default();
                if let Some(Value::String(name)) = function.get("name") {
                    Self::push_text(&mut entry.0, name, &mut self.has_output);
                }
                if let Some(Value::String(arguments)) = function.get("arguments") {
                    Self::push_text(&mut entry.1, arguments, &mut self.has_output);
                }
            }
        }
    }

    pub(crate) fn buffered_bytes(&self) -> usize {
        let tools: usize = self
            .tool_calls
            .values()
            .map(|(name, args)| name.len().saturating_add(args.len()))
            .sum();
        self.content
            .len()
            .saturating_add(self.refusal.len())
            .saturating_add(self.reasoning.len())
            .saturating_add(tools)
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

    pub(crate) fn maybe_flush(&mut self, limit: usize, encoding: BpeEncoding) {
        if self.buffered_bytes() > limit {
            self.flushed_tokens = self
                .flushed_tokens
                .saturating_add(self.count_buffered(encoding));
            self.content.clear();
            self.refusal.clear();
            self.reasoning.clear();
            self.tool_calls.clear();
        }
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
