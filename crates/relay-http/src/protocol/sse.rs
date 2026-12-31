//! Strict opt-in text streams. Deliver deltas promptly, withhold finish + usage
//! until the vendor terminator, the complete meter and transport EOF agree.
use super::{Conversion, Dialect, Prepared, ResponseBody, StreamError, MAX_BODY};
use serde_json::{json, Value};

impl ResponseBody {
    pub(crate) async fn convert_next(&mut self) -> Option<Result<Vec<u8>, StreamError>> {
        if !matches!(self.conversion, Conversion::Streaming(_)) {
            return self.raw_next().await;
        }
        let Conversion::Streaming(mut parser) =
            std::mem::replace(&mut self.conversion, Conversion::Interrupted)
        else {
            return Some(Err(StreamError::Protocol));
        };
        loop {
            match self.raw_next().await {
                Some(Ok(data)) => match parser.feed(&data) {
                    Some(bytes) if bytes.is_empty() => {}
                    Some(bytes) => {
                        self.conversion = Conversion::Streaming(parser);
                        return Some(Ok(bytes));
                    }
                    None => {
                        self.inner = None;
                        return Some(Err(StreamError::Protocol));
                    }
                },
                Some(Err(err)) => return Some(Err(err)),
                None => {
                    self.conversion = Conversion::Invalid;
                    let Some(terminal) = parser.finish() else {
                        return Some(Err(StreamError::Protocol));
                    };
                    self.conversion = Conversion::Complete;
                    return Some(Ok(terminal));
                }
            }
        }
    }
}

fn fields(value: &Value) -> usize {
    match value {
        Value::Object(m) => m.len() + m.values().map(fields).sum::<usize>(),
        Value::Array(a) => a.iter().map(fields).sum(),
        Value::Null | Value::Bool(_) | Value::Number(_) | Value::String(_) => 0,
    }
}

pub(super) fn strict(raw: &[u8]) -> Option<Value> {
    let value: Value = serde_json::from_slice(raw).ok()?;
    let (mut quoted, mut escape, mut count) = (false, false, 0);
    for &b in raw {
        if escape {
            escape = false;
        } else if b == b'"' {
            quoted = !quoted;
        } else if quoted && b == b'\\' {
            escape = true;
        } else if !quoted && b == b':' {
            count += 1;
        }
    }
    (value.is_object() && fields(&value) == count).then_some(value)
}
fn only(v: &Value, allowed: &[&str]) -> Option<()> {
    v.as_object()?
        .keys()
        .all(|k| allowed.contains(&k.as_str()))
        .then_some(())
}

#[derive(Default)]
enum Block {
    #[default]
    Closed,
    Text,
    Tool(String),
}

#[derive(Default)]
struct State {
    id: String,
    reason: Option<&'static str>,
    text: String,
    usage: Option<Value>,
    start: Option<Value>,
    tools: u32,
    block: Block,
    index: u32,
    done: bool,
    reasoning: bool,
}

pub(super) enum Plan {
    Vendor(Prepared),
    Local { public: String, alias: String },
}

impl Plan {
    fn customer(&self) -> &str {
        match self {
            Self::Vendor(p) => p.customer(),
            Self::Local { public, .. } => public,
        }
    }
    fn upstream(&self) -> &str {
        match self {
            Self::Vendor(p) => p.upstream(),
            Self::Local { alias, .. } => alias,
        }
    }
    fn dialect(&self) -> Dialect {
        match self {
            Self::Vendor(p) => p.dialect(),
            Self::Local { .. } => Dialect::Compatible,
        }
    }
}

fn text_only(usage: &Value) -> bool {
    usage
        .pointer("/completion_tokens_details/reasoning_tokens")
        .is_none_or(|n| n == 0)
}

pub(super) fn local_json(raw: &[u8], public: &str, alias: &str) -> Option<Vec<u8>> {
    let mut v = strict(raw)?;
    State::default().pin(&v["id"], &v["model"], alias)?;
    let [choice] = v["choices"].as_array()?.as_slice() else {
        return None;
    };
    let message = &choice["message"];
    if v["object"] != "chat.completion"
        || !v["error"].is_null()
        || choice["index"] != 0
        || !matches!(choice["finish_reason"].as_str()?, "stop" | "length")
        || message["role"] != "assistant"
        || message["content"].as_str()?.trim().is_empty()
        || [
            "reasoning",
            "reasoning_content",
            "tool_calls",
            "function_call",
            "refusal",
        ]
        .iter()
        .any(|key| !message[*key].is_null())
        || !text_only(&v["usage"])
    {
        return None;
    }
    v["model"] = json!(public);
    serde_json::to_vec(&v).ok()
}

pub(crate) struct Decoder {
    plan: Plan,
    state: State,
    line: Vec<u8>,
    data: Option<Vec<u8>>,
    event: Option<String>,
    received: usize,
    sent: usize,
}

impl Decoder {
    pub(super) fn new(plan: Plan) -> Self {
        Self {
            plan,
            state: State::default(),
            line: Vec::new(),
            data: None,
            event: None,
            received: 0,
            sent: 0,
        }
    }
    fn feed(&mut self, bytes: &[u8]) -> Option<Vec<u8>> {
        if bytes.len() > MAX_BODY - self.received {
            return None;
        }
        self.received += bytes.len();
        let mut result = Vec::new();
        for &b in bytes {
            if b != b'\n' {
                self.line.push(b);
                continue;
            }
            let buf = std::mem::take(&mut self.line);
            let line = buf.strip_suffix(b"\r").unwrap_or(&buf);
            if let Some(data) = line.strip_prefix(b"data:") {
                if self
                    .data
                    .replace(data.strip_prefix(b" ").unwrap_or(data).to_vec())
                    .is_some()
                {
                    return None;
                }
            } else if let Some(event) = line.strip_prefix(b"event:") {
                if self
                    .event
                    .replace(std::str::from_utf8(event).ok()?.trim().to_owned())
                    .is_some()
                {
                    return None;
                }
            } else if line.is_empty() {
                if let Some(raw) = self.data.take() {
                    let event = self.event.take();
                    let delta = self.decode(&raw, event.as_deref())?;
                    if !delta.is_null() {
                        let bytes = self.emit(
                            &json!([{"index":0,"delta":delta,"finish_reason":null}]),
                            &Value::Null,
                        );
                        if bytes.len() > MAX_BODY - self.sent {
                            return None;
                        }
                        self.sent += bytes.len();
                        result.extend_from_slice(&bytes);
                    }
                } else if self.event.is_some() {
                    return None;
                }
            } else if !line.starts_with(b":") {
                return None;
            }
        }
        Some(result)
    }
    fn emit(&self, choices: &Value, usage: &Value) -> Vec<u8> {
        format!("data: {}\n\n",json!({"object":"chat.completion.chunk","id":self.state.id,"model":self.plan.customer(),"choices":choices,"usage":usage})).into_bytes()
    }
    fn decode(&mut self, raw: &[u8], event: Option<&str>) -> Option<Value> {
        let d = self.plan.dialect();
        let s = &mut self.state;
        if s.done {
            return None;
        }
        if raw == b"[DONE]"
            && event.is_none()
            && !matches!(d, Dialect::Gemini | Dialect::Claude)
            && (s.usage.is_some() || matches!(self.plan, Plan::Local { .. }))
        {
            s.done = true;
            return Some(Value::Null);
        }
        let v = strict(raw)?;
        if event.is_some() && (d != Dialect::Claude || event != v["type"].as_str()) {
            return None;
        }
        let alias = self.plan.upstream();
        match d {
            Dialect::Claude => s.claude(&v, alias),
            Dialect::Gemini => s.gemini(&v, alias),
            Dialect::DeepSeek | Dialect::GlmChat | Dialect::QwenChat | Dialect::Compatible => {
                s.chat(&v, alias, d)
            }
        }
    }
    fn finish(mut self) -> Option<Vec<u8>> {
        if !self.line.is_empty() || self.data.is_some() || self.event.is_some() || !self.state.done
        {
            return None;
        }
        let usage = self.state.usage.take().unwrap_or(Value::Null);
        let reason = self.state.reason?;
        let mut bytes = self.emit(
            &json!([{"index":0,"finish_reason":reason,"delta":{}}]),
            &Value::Null,
        );
        let usage = self.state.normalize(&self.plan, usage)?;
        bytes.extend(self.emit(&json!([]), &usage));
        bytes.extend_from_slice(b"data: [DONE]\n\n");
        (bytes.len() <= MAX_BODY - self.sent).then_some(bytes)
    }
}

impl State {
    fn pin(&mut self, id: &Value, model: &Value, alias: &str) -> Option<()> {
        let id = id.as_str()?;
        if id.is_empty() || id.len() > 256 || id.chars().any(char::is_control) || model != alias {
            return None;
        }
        if self.id.is_empty() {
            id.clone_into(&mut self.id);
        }
        (self.id == id).then_some(())
    }
    fn chat(&mut self, v: &Value, alias: &str, d: Dialect) -> Option<Value> {
        only(
            v,
            &[
                "id",
                "model",
                "created",
                "object",
                "choices",
                "usage",
                "system_fingerprint",
            ],
        )?;
        self.pin(&v["id"], &v["model"], alias)?;
        if v["object"] != "chat.completion.chunk" || self.usage.is_some() {
            return None;
        }
        let choices = v["choices"].as_array()?;
        if !v["usage"].is_null() {
            self.usage = Some(v["usage"].clone());
            if choices.is_empty() && self.reason.is_some() {
                return Some(Value::Null);
            }
        }
        let [c] = choices.as_slice() else { return None };
        only(c, &["index", "delta", "finish_reason", "logprobs"])?;
        if c["index"] != 0 || self.reason.is_some() {
            return None;
        }
        let delta = &c["delta"];
        only(delta, &["role", "content", "reasoning_content"])?;
        if !delta["role"].is_null() && delta["role"] != "assistant" {
            return None;
        }
        if !delta["content"].is_null() {
            self.text.push_str(delta["content"].as_str()?);
        }
        if !delta["reasoning_content"].is_null() {
            if d != Dialect::DeepSeek {
                return None;
            }
            self.reasoning |= !delta["reasoning_content"].as_str()?.is_empty();
        }
        if !c["finish_reason"].is_null() {
            self.reason = Some(match c["finish_reason"].as_str()? {
                "stop" => "stop",
                "length" => "length",
                _ => return None,
            });
        } else if self.usage.is_some() {
            return None;
        }
        Some(delta.clone())
    }
    fn gemini(&mut self, v: &Value, alias: &str) -> Option<Value> {
        only(
            v,
            &["responseId", "modelVersion", "candidates", "usageMetadata"],
        )?;
        self.pin(&v["responseId"], &v["modelVersion"], alias)?;
        let [c] = v["candidates"].as_array()?.as_slice() else {
            return None;
        };
        only(c, &["index", "content", "finishReason"])?;
        only(&c["content"], &["role", "parts"])?;
        if c["index"] != 0 || c["content"]["role"] != "model" {
            return None;
        }
        let mut text = String::new();
        for part in c["content"]["parts"].as_array()? {
            only(part, &["text"])?;
            text.push_str(part["text"].as_str()?);
        }
        self.text.push_str(&text);
        if let Some(reason) = c.get("finishReason") {
            self.reason = Some(match reason.as_str()? {
                "STOP" => "stop",
                "MAX_TOKENS" => "length",
                _ => return None,
            });
            self.done = true;
            self.usage = Some(v.get("usageMetadata")?.clone());
        } else if v.get("usageMetadata").is_some() {
            return None;
        }
        Some(json!({"content":text}))
    }
    fn claude(&mut self, v: &Value, alias: &str) -> Option<Value> {
        let kind = v["type"].as_str()?;
        if kind == "ping" {
            return Some(Value::Null);
        }
        if self.start.is_none() {
            let m = &v["message"];
            if kind != "message_start"
                || m["role"] != "assistant"
                || m["type"] != "message"
                || m["content"] != json!([])
                || !m["stop_reason"].is_null()
            {
                return None;
            }
            self.pin(&m["id"], &m["model"], alias)?;
            self.start = Some(m.get("usage")?.clone());
            return Some(json!({"role":"assistant"}));
        }
        if kind == "message_stop" && self.reason.is_some() {
            self.done = true;
            return Some(Value::Null);
        }
        if self.reason.is_some() {
            return None;
        }
        if kind == "message_delta" && matches!(self.block, Block::Closed) {
            only(&v["usage"], &["output_tokens"])?;
            self.usage = Some(v["usage"].clone());
            self.reason = Some(match v["delta"]["stop_reason"].as_str()? {
                "end_turn" if self.tools == 0 => "stop",
                "max_tokens" => "length",
                "tool_use" if self.tools > 0 => "tool_calls",
                _ => return None,
            });
            return Some(Value::Null);
        }
        if v["index"] != self.index {
            return None;
        }
        self.block_event(kind, v)
    }
    fn block_event(&mut self, kind: &str, v: &Value) -> Option<Value> {
        let delta = &v["delta"];
        let block = &v["content_block"];
        match (kind, &mut self.block) {
            ("content_block_start", Block::Closed) => match block["type"].as_str()? {
                "text" if block["text"] == "" => self.block = Block::Text,
                "tool_use" if block["input"] == json!({}) => {
                    let (id, name) = (block["id"].as_str()?, block["name"].as_str()?);
                    if id.is_empty() || name.is_empty() {
                        return None;
                    }
                    self.block = Block::Tool(String::new());
                    self.tools += 1;
                    return Some(
                        json!({"tool_calls":[{"index":self.tools-1,"id":id,"type":"function","function":{"name":name,"arguments":""}}]}),
                    );
                }
                _ => return None,
            },
            ("content_block_delta", Block::Text) if delta["type"] == "text_delta" => {
                let text = delta["text"].as_str()?;
                self.text.push_str(text);
                return Some(json!({"content":text}));
            }
            ("content_block_delta", Block::Tool(input)) if delta["type"] == "input_json_delta" => {
                let part = delta["partial_json"].as_str()?;
                input.push_str(part);
                return Some(
                    json!({"tool_calls":[{"index":self.tools-1,"function":{"arguments":part}}]}),
                );
            }
            ("content_block_stop", Block::Closed) => return None,
            ("content_block_stop", current) => {
                if let Block::Tool(input) = current {
                    strict(input.as_bytes())?;
                }
                self.block = Block::Closed;
                self.index += 1;
            }
            _ => return None,
        }
        Some(Value::Null)
    }

    fn claude_usage(&self, raw: &Value) -> Option<(u64, u64, u64)> {
        let start = self.start.as_ref()?;
        only(
            start,
            &[
                "input_tokens",
                "cache_read_input_tokens",
                "cache_creation_input_tokens",
                "output_tokens",
            ],
        )?;
        let out = raw["output_tokens"].as_u64()?;
        if start["cache_creation_input_tokens"] != 0 || start["output_tokens"].as_u64()? > out {
            return None;
        }
        let cache = start["cache_read_input_tokens"].as_u64()?;
        Some((
            start["input_tokens"].as_u64()?.checked_add(cache)?,
            cache,
            out,
        ))
    }
    fn normalize(&self, plan: &Plan, mut raw: Value) -> Option<Value> {
        let Plan::Vendor(plan) = plan else {
            return (!self.text.trim().is_empty() && text_only(&raw)).then_some(raw);
        };
        if self.text.is_empty() && self.tools == 0 {
            return None;
        }
        let mut reasoning = 0;
        let (prompt, cache, output) = match plan.dialect() {
            Dialect::Claude => self.claude_usage(&raw)?,
            Dialect::Gemini => {
                only(
                    &raw,
                    &[
                        "promptTokenCount",
                        "candidatesTokenCount",
                        "cachedContentTokenCount",
                        "totalTokenCount",
                        "thoughtsTokenCount",
                    ],
                )?;
                let input = raw["promptTokenCount"].as_u64()?;
                let out = raw["candidatesTokenCount"].as_u64()?;
                if raw["totalTokenCount"] != input.checked_add(out)? {
                    return None;
                }
                reasoning = raw
                    .get("thoughtsTokenCount")
                    .map_or(Some(0), Value::as_u64)?;
                if reasoning != 0 {
                    return None;
                }
                (input, raw["cachedContentTokenCount"].as_u64()?, out)
            }
            d
            @ (Dialect::GlmChat | Dialect::QwenChat | Dialect::Compatible | Dialect::DeepSeek) => {
                let input = raw["prompt_tokens"].as_u64()?;
                let out = raw["completion_tokens"].as_u64()?;
                if raw["total_tokens"] != input.checked_add(out)? {
                    return None;
                }
                if let Some(details) = raw.as_object_mut()?.remove("completion_tokens_details") {
                    only(&details, &["reasoning_tokens"])?;
                    reasoning = details["reasoning_tokens"].as_u64()?;
                }
                let cache = if d == Dialect::DeepSeek {
                    only(
                        &raw,
                        &[
                            "prompt_tokens",
                            "completion_tokens",
                            "total_tokens",
                            "prompt_cache_hit_tokens",
                            "prompt_cache_miss_tokens",
                        ],
                    )?;
                    let hits = raw["prompt_cache_hit_tokens"].as_u64()?;
                    if raw["prompt_cache_miss_tokens"] != input.checked_sub(hits)? {
                        return None;
                    }
                    hits
                } else {
                    only(
                        &raw,
                        &[
                            "prompt_tokens",
                            "completion_tokens",
                            "total_tokens",
                            "prompt_tokens_details",
                        ],
                    )?;
                    only(&raw["prompt_tokens_details"], &["cached_tokens"])?;
                    raw["prompt_tokens_details"]["cached_tokens"].as_u64()?
                };
                (input, cache, out)
            }
        };
        if prompt == 0
            || cache > prompt
            || output == 0
            || output > u64::from(plan.limit())
            || reasoning > output
            || self.reasoning && reasoning == 0
            || i64::try_from(prompt).is_err()
        {
            return None;
        }
        Some(
            json!({"prompt_tokens":prompt,"completion_tokens":output,"total_tokens":prompt.checked_add(output)?,
          "prompt_tokens_details":{"cached_tokens":cache,"audio_tokens":0},
          "completion_tokens_details":{"reasoning_tokens":reasoning,"audio_tokens":0,"accepted_prediction_tokens":0,"rejected_prediction_tokens":0}}),
        )
    }
}

#[cfg(test)]
mod tests;
