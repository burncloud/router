use std::collections::BTreeMap;

use billing::model::{ModelUsage, TokenUsage};
use kernel::model::ModelId;
use router::model::Prepared;
use router::ports::Adapter;
use serde_json::{Map, Value};

use crate::error::{ConfigError, PrepareError};
use crate::meter::OpenAiMeter;

const REJECTED_FIELDS: [&str; 3] = ["audio", "prediction", "web_search_options"];
const TEXT_PART_TYPES: [&str; 2] = ["text", "refusal"];

/// 单个模型允许的最大输出 token 上限配置。
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ModelLimit {
    /// 模型标识。
    pub model: ModelId,
    /// 该模型允许的最大输出 token 数。
    pub max_output_tokens: u64,
}

/// 只接受配置里列出的模型，模型名按原样精确匹配。
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OpenAiChat {
    max_output: BTreeMap<String, u64>,
    local_text: bool,
    qwen: BTreeMap<String, crate::Qwen>,
}

impl OpenAiChat {
    /// # Errors
    ///
    /// 列表为空、模型名为空、最大输出为 0，或同一个模型出现两次时返回 `ConfigError`。
    pub fn new(models: impl IntoIterator<Item = ModelLimit>) -> Result<Self, ConfigError> {
        let mut max_output = BTreeMap::new();
        for ModelLimit {
            model,
            max_output_tokens,
        } in models
        {
            if model.0.is_empty() {
                return Err(ConfigError::EmptyModel);
            }
            if max_output_tokens == 0 {
                return Err(ConfigError::ZeroMaxOutput(model));
            }
            if max_output.contains_key(&model.0) {
                return Err(ConfigError::DuplicateModel(model));
            }
            max_output.insert(model.0, max_output_tokens);
        }
        if max_output.is_empty() {
            return Err(ConfigError::NoModels);
        }
        Ok(Self {
            max_output,
            local_text: false,
            qwen: BTreeMap::new(),
        })
    }

    /// Bind a reserved local public ID to a verified tokenizer, independently of its wire alias.
    pub fn register_qwen(&mut self, name: String, counter: crate::Qwen) {
        self.qwen.insert(name, counter);
    }

    /// Pin the local worker to the narrower of the customer and server ceilings.
    /// An unknown ID is never added to the adapter by this operation.
    #[must_use]
    pub fn for_local_text(&self, model: &ModelId, ceiling: u64) -> Self {
        let mut result = self.clone();
        result.max_output.retain(|name, _| name == &model.0);
        for limit in result.max_output.values_mut() {
            *limit = (*limit).min(ceiling);
        }
        result.local_text = true;
        result
    }
}

impl Adapter for OpenAiChat {
    type Error = PrepareError;
    type Meter = OpenAiMeter;

    fn prepare(&self, body: &[u8]) -> Result<Prepared<OpenAiMeter>, PrepareError> {
        let Ok(Value::Object(mut request)) = serde_json::from_slice::<Value>(body) else {
            return Err(PrepareError::InvalidBody);
        };
        if !unique_fields(body, &request) {
            return Err(PrepareError::InvalidBody);
        }
        let model = model(&request)?;
        let streaming = streaming(&request)?;
        check_service_tier(&request)?;
        check_n(&request)?;
        check_modalities(&request)?;
        for name in REJECTED_FIELDS {
            if present(&request, name).is_some() {
                return Err(PrepareError::UnsupportedParameter(name));
            }
        }
        check_messages(&request)?;
        let requested = requested_output(&request)?;
        let Some(&model_max) = self.max_output.get(&model) else {
            return Err(PrepareError::ModelNotFound);
        };
        let output_tokens = match requested {
            Some(tokens) if tokens > model_max => {
                return Err(PrepareError::MaxTokensExceedsModelLimit)
            }
            Some(tokens) => tokens,
            None => model_max,
        };
        if self.local_text {
            if output_tokens == 0 {
                return Err(PrepareError::MaxTokensExceedsModelLimit);
            }
            request.remove("max_completion_tokens");
            request.insert("max_tokens".into(), Value::from(output_tokens));
        }
        if streaming {
            include_usage(&mut request)?;
        }
        request.insert("service_tier".into(), Value::from("default"));
        let mut meter = OpenAiMeter::new(streaming);
        let mut authorized = u64::try_from(body.len()).unwrap_or(u64::MAX);
        if self.local_text {
            if let Some(counter) = self.qwen.get(&model) {
                let reading = counter
                    .reading(&request["messages"], output_tokens)
                    .ok_or(PrepareError::InvalidBody)?;
                authorized = reading.input;
                meter.qwen = Some(reading);
                request.insert(
                    "chat_template_kwargs".into(),
                    serde_json::json!({"enable_thinking":false}),
                );
            }
        } else {
            meter.generated = crate::generated::Generated::prepare(&request, output_tokens);
        }
        Ok(Prepared {
            limit: ModelUsage::new(
                ModelId::new(model),
                TokenUsage::new(authorized, 0, output_tokens),
            ),
            upstream_body: Value::Object(request).to_string().into_bytes(),
            streaming,
            meter,
        })
    }

    fn rewrite_model(
        &self,
        upstream_body: &[u8],
        upstream_model: &ModelId,
    ) -> Result<Vec<u8>, PrepareError> {
        if upstream_model.0.is_empty() {
            return Err(PrepareError::InvalidBody);
        }
        let Ok(Value::Object(request)) = serde_json::from_slice::<Value>(upstream_body) else {
            return Err(PrepareError::InvalidBody);
        };
        let Some(Value::String(existing)) = request.get("model") else {
            return Err(PrepareError::InvalidBody);
        };
        if existing.is_empty() {
            return Err(PrepareError::InvalidBody);
        }
        let (start, end) =
            find_top_level_model_span(upstream_body).ok_or(PrepareError::InvalidBody)?;
        let encoded =
            serde_json::to_string(&upstream_model.0).map_err(|_| PrepareError::InvalidBody)?;
        let mut out = Vec::with_capacity(upstream_body.len());
        out.extend_from_slice(&upstream_body[..start]);
        out.extend_from_slice(encoded.as_bytes());
        out.extend_from_slice(&upstream_body[end..]);
        Ok(out)
    }
}

const fn is_ws(byte: u8) -> bool {
    matches!(byte, b' ' | b'\t' | b'\r' | b'\n')
}

fn skip_ws(bytes: &[u8], start: usize) -> usize {
    bytes
        .get(start..)
        .and_then(|rest| rest.iter().position(|&byte| !is_ws(byte)))
        .map_or(bytes.len(), |off| start + off)
}

fn scan_string(bytes: &[u8], start: usize) -> Option<usize> {
    let rest = bytes.get(start..)?.strip_prefix(b"\"")?;
    let mut escaped = false;
    for (off, &byte) in rest.iter().enumerate() {
        if escaped {
            escaped = false;
        } else if byte == b'\\' {
            escaped = true;
        } else if byte == b'"' {
            return Some(start + off + 2);
        }
    }
    None
}

pub(crate) fn unique_fields(raw: &[u8], object: &Map<String, Value>) -> bool {
    count_wire_fields(raw) == Some(count_object_fields(object))
}

fn count_wire_fields(mut remaining: &[u8]) -> Option<usize> {
    let mut fields = 0;
    while let Some((&byte, tail)) = remaining.split_first() {
        if byte == b'"' {
            let consumed = std::num::NonZeroUsize::new(scan_string(remaining, 0)?)?;
            remaining = remaining.get(consumed.get()..)?;
        } else {
            fields += usize::from(byte == b':');
            remaining = tail;
        }
    }
    Some(fields)
}

fn count_object_fields(map: &Map<String, Value>) -> usize {
    map.len() + map.values().map(count_nested_fields).sum::<usize>()
}

fn count_nested_fields(value: &Value) -> usize {
    match value {
        Value::Object(map) => count_object_fields(map),
        Value::Array(items) => items.iter().map(count_nested_fields).sum(),
        Value::Bool(_) | Value::Number(_) | Value::String(_) | Value::Null => 0,
    }
}

fn scan_value(bytes: &[u8], start: usize) -> Option<usize> {
    match *bytes.get(start)? {
        b'"' => scan_string(bytes, start),
        b'{' | b'[' => {
            let mut depth: usize = 0;
            let mut in_str = false;
            let mut escaped = false;
            for (off, &byte) in bytes.get(start..)?.iter().enumerate() {
                if in_str {
                    if escaped {
                        escaped = false;
                    } else if byte == b'\\' {
                        escaped = true;
                    } else if byte == b'"' {
                        in_str = false;
                    }
                    continue;
                }
                match byte {
                    b'"' => in_str = true,
                    b'{' | b'[' => depth += 1,
                    b'}' | b']' => {
                        depth = depth.checked_sub(1)?;
                        if depth == 0 {
                            return Some(start + off + 1);
                        }
                    }
                    _ => {}
                }
            }
            None
        }
        _ => {
            let end = bytes
                .get(start..)?
                .iter()
                .position(|&byte| is_ws(byte) || matches!(byte, b',' | b'}' | b']'))
                .map_or(bytes.len(), |off| start + off);
            Some(end)
        }
    }
}

fn find_top_level_model_span(bytes: &[u8]) -> Option<(usize, usize)> {
    let mut i = skip_ws(bytes, 0);
    if bytes.get(i) != Some(&b'{') {
        return None;
    }
    i = skip_ws(bytes, i + 1);
    let mut span = None;
    for _ in 0..bytes.len() {
        let key_end = scan_string(bytes, i)?;
        let key: String = serde_json::from_slice(&bytes[i..key_end]).ok()?;
        i = skip_ws(bytes, key_end);
        if bytes.get(i) != Some(&b':') {
            return None;
        }
        let val_start = skip_ws(bytes, i + 1);
        let val_end = scan_value(bytes, val_start)?;
        if key == "model" {
            if span.is_some() {
                return None;
            }
            span = Some((val_start, val_end));
        }
        i = skip_ws(bytes, val_end);
        match bytes.get(i) {
            Some(&b',') => i = skip_ws(bytes, i + 1),
            Some(&b'}') => return span,
            _ => return None,
        }
    }
    None
}

fn present<'a>(request: &'a Map<String, Value>, name: &str) -> Option<&'a Value> {
    request.get(name).filter(|value| !value.is_null())
}

fn model(request: &Map<String, Value>) -> Result<String, PrepareError> {
    let Some(Value::String(model)) = present(request, "model") else {
        return Err(PrepareError::InvalidBody);
    };
    if model.is_empty() {
        return Err(PrepareError::InvalidBody);
    }
    Ok(model.clone())
}

fn streaming(request: &Map<String, Value>) -> Result<bool, PrepareError> {
    match present(request, "stream") {
        None => Ok(false),
        Some(Value::Bool(stream)) => Ok(*stream),
        Some(_) => Err(PrepareError::InvalidBody),
    }
}

fn check_service_tier(request: &Map<String, Value>) -> Result<(), PrepareError> {
    match present(request, "service_tier") {
        None => Ok(()),
        Some(Value::String(tier)) if tier == "default" => Ok(()),
        Some(Value::String(_)) => Err(PrepareError::UnsupportedServiceTier),
        Some(_) => Err(PrepareError::InvalidBody),
    }
}

fn check_n(request: &Map<String, Value>) -> Result<(), PrepareError> {
    let Some(n) = present(request, "n") else {
        return Ok(());
    };
    match n.as_u64() {
        Some(1) => Ok(()),
        Some(_) => Err(PrepareError::UnsupportedParameter("n")),
        None => Err(PrepareError::InvalidBody),
    }
}

fn check_modalities(request: &Map<String, Value>) -> Result<(), PrepareError> {
    let Some(modalities) = present(request, "modalities") else {
        return Ok(());
    };
    let Value::Array(modalities) = modalities else {
        return Err(PrepareError::InvalidBody);
    };
    for modality in modalities {
        let Value::String(name) = modality else {
            return Err(PrepareError::InvalidBody);
        };
        if name != "text" {
            return Err(PrepareError::UnsupportedParameter("modalities"));
        }
    }
    Ok(())
}

fn check_messages(request: &Map<String, Value>) -> Result<(), PrepareError> {
    let Some(Value::Array(messages)) = present(request, "messages") else {
        return Err(PrepareError::InvalidBody);
    };
    for message in messages {
        let Value::Object(message) = message else {
            return Err(PrepareError::InvalidBody);
        };
        match present(message, "content") {
            None | Some(Value::String(_)) => {}
            Some(Value::Array(parts)) => check_parts(parts)?,
            Some(_) => return Err(PrepareError::InvalidBody),
        }
    }
    Ok(())
}

fn check_parts(parts: &[Value]) -> Result<(), PrepareError> {
    for part in parts {
        let Value::Object(part) = part else {
            return Err(PrepareError::InvalidBody);
        };
        let Some(Value::String(kind)) = part.get("type") else {
            return Err(PrepareError::InvalidBody);
        };
        if !TEXT_PART_TYPES.contains(&kind.as_str()) {
            return Err(PrepareError::UnsupportedParameter("content"));
        }
    }
    Ok(())
}

fn requested_output(request: &Map<String, Value>) -> Result<Option<u64>, PrepareError> {
    let completion = positive(request, "max_completion_tokens")?;
    let legacy = positive(request, "max_tokens")?;
    match (completion, legacy) {
        (Some(_), Some(_)) => Err(PrepareError::ConflictingMaxTokens),
        (Some(tokens), None) | (None, Some(tokens)) => Ok(Some(tokens)),
        (None, None) => Ok(None),
    }
}

fn positive(request: &Map<String, Value>, name: &str) -> Result<Option<u64>, PrepareError> {
    match present(request, name) {
        None => Ok(None),
        Some(value) => value
            .as_u64()
            .filter(|tokens| *tokens > 0)
            .map(Some)
            .ok_or(PrepareError::InvalidBody),
    }
}

fn include_usage(request: &mut Map<String, Value>) -> Result<(), PrepareError> {
    let options = request
        .entry("stream_options")
        .or_insert_with(|| Value::Object(Map::new()));
    if options.is_null() {
        *options = Value::Object(Map::new());
    }
    let Value::Object(options) = options else {
        return Err(PrepareError::InvalidBody);
    };
    options.insert("include_usage".into(), Value::Bool(true));
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::{count_wire_fields, scan_string};

    #[test]
    fn string_end_is_exclusive_and_relative_to_the_entire_input() {
        let raw = br#""" "a\":b" "\\""#;
        assert_eq!(scan_string(raw, 0), Some(2));
        assert_eq!(scan_string(raw, 3), Some(10));
        assert_eq!(scan_string(raw, 11), Some(raw.len()));
        assert_eq!(scan_string(raw, 2), None);
        assert_eq!(scan_string(raw, raw.len()), None);
    }

    #[test]
    fn field_scan_skips_complete_strings_and_rejects_truncation() {
        assert_eq!(
            count_wire_fields(br#"{"":"a\":b","ab":{"c":"\\"}}"#),
            Some(3)
        );
        for raw in [b"\"".as_slice(), b"\"x\\", b"\"x\\\""] {
            assert_eq!(scan_string(raw, 0), None);
            assert_eq!(count_wire_fields(raw), None);
        }
        assert_eq!(count_wire_fields(b"\"a\":\"b"), None);
    }
}
