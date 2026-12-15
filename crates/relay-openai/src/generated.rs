//! Retain bounded plain text only. Any ambiguity disables estimates for this
//! request, while leaving the independent upstream usage parser operational.
use crate::{adapter::unique_fields, bpe};
use billing::model::TokenUsage;
use serde_json::{Map, Value};

const MAX_TEXT: usize = 256 * 1024;
const MAX_MESSAGES: usize = 1024;

#[derive(Clone, PartialEq, Eq)]
pub(crate) struct Generated {
    input: Vec<String>,
    output: String,
    ceiling: u64,
    stopped: bool,
}

impl std::fmt::Debug for Generated {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Generated").finish_non_exhaustive()
    }
}

fn supported(model: &str) -> bool {
    matches!(
        model,
        "gpt-4o"
            | "gpt-4o-mini"
            | "gpt-4o-2024-05-13"
            | "gpt-4o-2024-08-06"
            | "gpt-4o-2024-11-20"
            | "gpt-4o-mini-2024-07-18"
    )
}

impl Generated {
    pub(crate) fn prepare(request: &Map<String, Value>, ceiling: u64) -> Option<Self> {
        if !supported(request.get("model")?.as_str()?)
            || ["tools", "functions", "response_format"]
                .iter()
                .any(|k| request.get(*k).is_some_and(|v| !v.is_null()))
        {
            return None;
        }
        let mut input = Vec::new();
        let mut remaining = MAX_TEXT;
        let messages = request.get("messages")?.as_array()?;
        if messages.is_empty() || messages.len() > MAX_MESSAGES {
            return None;
        }
        for msg in messages {
            if !matches!(
                msg.get("role")?.as_str()?,
                "user" | "assistant" | "system" | "developer"
            ) || msg
                .as_object()?
                .keys()
                .any(|key| !matches!(key.as_str(), "role" | "content"))
            {
                return None;
            }
            let mut body = String::new();
            let mut append = |s: &str| {
                remaining = remaining.checked_sub(s.len())?;
                body.push_str(s);
                Some(())
            };
            match msg.get("content")? {
                Value::String(s) => append(s)?,
                Value::Array(parts) => {
                    for part in parts {
                        if part.get("type")?.as_str()? != "text" || part.as_object()?.len() != 2 {
                            return None;
                        }
                        append(part.get("text")?.as_str()?)?;
                    }
                }
                Value::Null | Value::Bool(_) | Value::Number(_) | Value::Object(_) => return None,
            }
            input.push(body);
        }
        Some(Self {
            input,
            output: String::new(),
            ceiling,
            stopped: false,
        })
    }

    pub(crate) fn observe(
        &mut self,
        wire: &[u8],
        chunk: &Map<String, Value>,
        stream: bool,
    ) -> Option<()> {
        if !unique_fields(wire, chunk)
            || self.stopped
            || chunk
                .get("model")
                .is_some_and(|model| !model.as_str().is_some_and(supported))
        {
            return None;
        }
        let choices = chunk.get("choices")?.as_array()?;
        if choices.is_empty() && stream {
            return Some(());
        }
        let [choice] = choices.as_slice() else {
            return None;
        };
        if choice
            .get("index")
            .is_some_and(|index| index.as_u64() != Some(0))
        {
            return None;
        }
        self.stopped = match choice.get("finish_reason") {
            None | Some(Value::Null) => false,
            Some(Value::String(s)) if matches!(s.as_str(), "stop" | "length") => true,
            _ => return None,
        };
        let fields = choice
            .get(if stream { "delta" } else { "message" })?
            .as_object()?;
        if fields
            .get("role")
            .is_some_and(|role| role.as_str() != Some("assistant"))
            || fields
                .iter()
                .any(|(k, v)| !v.is_null() && !matches!(k.as_str(), "role" | "content"))
        {
            return None;
        }
        if let Some(content) = fields.get("content").filter(|v| !v.is_null()) {
            let text = content.as_str()?;
            if text.len() > MAX_TEXT.checked_sub(self.output.len())? {
                return None;
            }
            self.output.push_str(text);
        }
        Some(())
    }

    pub(crate) fn usage(&self) -> Option<TokenUsage> {
        if self.output.is_empty() {
            return None;
        }
        let output_tokens = bpe::count(&self.output)?;
        if output_tokens == 0 || output_tokens > self.ceiling {
            return None;
        }
        let input_tokens = self
            .input
            .iter()
            .try_fold(0_u64, |n, s| n.checked_add(bpe::count(s)?))?;
        Some(TokenUsage {
            input_tokens,
            cached_input_tokens: 0,
            output_tokens,
        })
    }
}
