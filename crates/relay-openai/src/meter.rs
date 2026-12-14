use billing::model::TokenUsage;
use router::ports::UsageMeter;
use serde_json::Value;

use crate::bpe::{BpeEncoding, OutputBuffer};
use crate::error::MeterError;
use crate::sse::EventSplitter;
use crate::usage::{check_error, check_service_tier, token_usage};

/// `OpenAI` 聊天补全响应的 token 用量计量器，支持流式 SSE 与完整 JSON 两种模式。
///
/// 分词器在 `OpenAiChat::prepare` 按请求模型名选定（`cl100k_base` 或 `o200k_base`，未知回退
/// `o200k_base`），`rewrite_model` 不改选型。`generated_usage` 为 BPE 回退估算：输入含消息、
/// `tools`/`functions`/`response_format` 及固定消息开销（每条 +3、含 `name` +1、回复引导 +3）。
/// 流式已获合法 `usage` 后遇 [`MeterError::InvalidEvent`] 或 [`MeterError::DataAfterDone`]，
/// `finish` 仍返该 `usage`；`[DONE]` 前遇 [`MeterError::DuplicateUsage`]、
/// [`MeterError::UnsupportedServiceTier`]、[`MeterError::UpstreamError`]、SSE 分帧器
/// [`MeterError::BufferLimitExceeded`] 或先错后 `usage` 则报错。估算缓冲超限仅停用估算，
/// 不影响后续 `usage` 解析；有错误或非流式 `usage` 非法时 `generated_usage` 返回 `None`。
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OpenAiMeter {
    mode: Mode,
    failure: Option<MeterError>,
    limit: usize,
    encoding: BpeEncoding,
    input_segments: Vec<String>,
    input_overhead: u64,
}

#[derive(Debug, Clone, PartialEq, Eq)]
enum Mode {
    Stream(Box<StreamState>),
    Whole(Vec<u8>),
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
struct StreamState {
    splitter: EventSplitter,
    done: bool,
    usage: Option<TokenUsage>,
    usage_poison: Option<MeterError>,
    output: OutputBuffer,
}

impl OpenAiMeter {
    pub(crate) fn new(
        streaming: bool,
        model: &str,
        input_segments: Vec<String>,
        input_overhead: u64,
    ) -> Self {
        let mode = if streaming {
            Mode::Stream(Box::default())
        } else {
            Mode::Whole(Vec::new())
        };
        Self {
            mode,
            failure: None,
            limit: crate::MAX_BUFFER_BYTES,
            encoding: BpeEncoding::for_model(model),
            input_segments,
            input_overhead,
        }
    }
}

impl StreamState {
    fn feed(
        &mut self,
        bytes: &[u8],
        limit: usize,
        encoding: BpeEncoding,
        failure: &mut Option<MeterError>,
    ) {
        if matches!(*failure, Some(MeterError::BufferLimitExceeded)) {
            return;
        }
        if self.done {
            if !bytes.is_empty() {
                failure.get_or_insert(MeterError::DataAfterDone);
            }
            return;
        }
        for event in self.splitter.push(bytes) {
            if let Err(error) = self.event(&event, limit, encoding, failure.is_some()) {
                failure.get_or_insert(error);
                if matches!(
                    error,
                    MeterError::DuplicateUsage
                        | MeterError::UnsupportedServiceTier
                        | MeterError::UpstreamError
                ) {
                    self.usage_poison.get_or_insert(error);
                }
            }
        }
        if self.splitter.overflowed() {
            if self.done {
                failure.get_or_insert(MeterError::DataAfterDone);
            } else {
                failure.get_or_insert(MeterError::BufferLimitExceeded);
                self.usage_poison
                    .get_or_insert(MeterError::BufferLimitExceeded);
            }
        }
    }

    fn event(
        &mut self,
        data: &[u8],
        limit: usize,
        encoding: BpeEncoding,
        failed: bool,
    ) -> Result<(), MeterError> {
        if self.done {
            return Err(MeterError::DataAfterDone);
        }
        if data == b"[DONE]" {
            self.done = true;
            return Ok(());
        }
        let Ok(Value::Object(chunk)) = serde_json::from_slice::<Value>(data) else {
            return Err(MeterError::InvalidEvent);
        };
        check_error(&chunk)?;
        check_service_tier(&chunk)?;
        let usage = chunk.get("usage").filter(|v| !v.is_null());
        if usage.is_some() && self.usage.is_some() {
            return Err(MeterError::DuplicateUsage);
        }
        if failed {
            return Ok(());
        }
        match chunk.get("choices") {
            None | Some(Value::Null) => {}
            Some(Value::Array(choices)) => match choices.as_slice() {
                [] => {}
                [Value::Object(choice)]
                    if choice.get("index").and_then(Value::as_u64) == Some(0) =>
                {
                    match choice.get("delta") {
                        None | Some(Value::Null) => {}
                        Some(Value::Object(delta)) => self.output.record_payload(delta, true)?,
                        Some(_) => return Err(MeterError::InvalidEvent),
                    }
                    self.output.maybe_flush(limit, encoding);
                }
                _ => return Err(MeterError::InvalidEvent),
            },
            Some(_) => return Err(MeterError::InvalidEvent),
        }
        if let Some(value) = usage {
            self.usage = Some(token_usage(value)?);
        }
        Ok(())
    }
}

fn whole_output(body: &[u8], encoding: BpeEncoding) -> Option<u64> {
    let Value::Object(object) = serde_json::from_slice::<Value>(body).ok()? else {
        return None;
    };
    check_error(&object).ok()?;
    check_service_tier(&object).ok()?;
    if let Some(usage) = object.get("usage").filter(|value| !value.is_null()) {
        token_usage(usage).ok()?;
    }
    let Value::Array(choices) = object.get("choices")? else {
        return None;
    };
    let [Value::Object(choice)] = choices.as_slice() else {
        return None;
    };
    if choice.get("index").and_then(Value::as_u64) != Some(0) {
        return None;
    }
    let Value::Object(message) = choice.get("message")? else {
        return None;
    };
    let mut output = OutputBuffer::default();
    output.record_payload(message, false).ok()?;
    output.count_output(encoding)
}

fn whole_usage(body: &[u8]) -> Result<TokenUsage, MeterError> {
    let Ok(value) = serde_json::from_slice::<Value>(body) else {
        return Err(MeterError::IncompleteBody);
    };
    let Value::Object(object) = value else {
        return Err(MeterError::InvalidEvent);
    };
    check_error(&object)?;
    check_service_tier(&object)?;
    match object.get("usage") {
        None | Some(Value::Null) => Err(MeterError::MissingUsage),
        Some(usage) => token_usage(usage),
    }
}

fn feed_whole(body: &mut Vec<u8>, bytes: &[u8], limit: usize, failure: &mut Option<MeterError>) {
    if matches!(*failure, Some(MeterError::BufferLimitExceeded)) {
        return;
    }
    if body.len().saturating_add(bytes.len()) > limit {
        *body = Vec::new();
        *failure = Some(MeterError::BufferLimitExceeded);
        return;
    }
    body.extend_from_slice(bytes);
}

impl UsageMeter for OpenAiMeter {
    type Error = MeterError;

    fn feed(&mut self, bytes: &[u8]) -> Result<(), MeterError> {
        match &mut self.mode {
            Mode::Stream(state) => state.feed(bytes, self.limit, self.encoding, &mut self.failure),
            Mode::Whole(body) => feed_whole(body, bytes, self.limit, &mut self.failure),
        }
        self.failure.map_or(Ok(()), Err)
    }

    fn ended(&self) -> bool {
        if matches!(self.failure, Some(MeterError::BufferLimitExceeded)) {
            return true;
        }
        match &self.mode {
            Mode::Stream(state) if state.splitter.overflowed() => true,
            Mode::Stream(state) => state.done,
            Mode::Whole(body) => serde_json::from_slice::<serde::de::IgnoredAny>(body).is_ok(),
        }
    }

    fn generated_usage(&self) -> Option<TokenUsage> {
        if self.failure.is_some() {
            return None;
        }
        let output_tokens = match &self.mode {
            Mode::Stream(state) => state.output.count_output(self.encoding)?,
            Mode::Whole(body) => whole_output(body, self.encoding)?,
        };
        let input_tokens = self
            .input_segments
            .iter()
            .fold(self.input_overhead, |t, s| {
                t.saturating_add(self.encoding.count(s))
            });
        Some(TokenUsage {
            input_tokens,
            cached_input_tokens: 0,
            output_tokens,
        })
    }

    fn finish(self) -> Result<TokenUsage, MeterError> {
        match self.mode {
            Mode::Stream(state) => match (self.failure, state.usage, state.usage_poison) {
                (
                    None | Some(MeterError::InvalidEvent | MeterError::DataAfterDone),
                    Some(usage),
                    None,
                ) => Ok(usage),
                (_, Some(_), Some(poison)) => Err(poison),
                (Some(error), _, _) => Err(error),
                (None, None, _) => Err(MeterError::MissingUsage),
            },
            Mode::Whole(body) => {
                if let Some(error) = self.failure {
                    return Err(error);
                }
                whole_usage(&body)
            }
        }
    }
}

#[cfg(test)]
impl OpenAiMeter {
    fn with_limit(streaming: bool, limit: usize) -> Self {
        let mode = if streaming {
            Mode::Stream(Box::new(StreamState {
                splitter: crate::sse::EventSplitter::with_limit(limit),
                ..StreamState::default()
            }))
        } else {
            Mode::Whole(Vec::new())
        };
        Self {
            mode,
            failure: None,
            limit,
            encoding: BpeEncoding::O200kBase,
            input_segments: Vec::new(),
            input_overhead: 0,
        }
    }
}

const _: () = {
    const fn assert_auto_traits<
        T: Send + Sync + std::panic::UnwindSafe + std::panic::RefUnwindSafe,
    >() {
    }
    assert_auto_traits::<OpenAiMeter>();
};

#[cfg(test)]
mod buffer_limit {
    use billing::model::TokenUsage;
    use router::ports::UsageMeter;

    use super::OpenAiMeter;
    use crate::error::MeterError;
    use crate::MAX_BUFFER_BYTES;

    const USAGE: &str = r#"{"prompt_tokens":13,"completion_tokens":7,"total_tokens":20,"prompt_tokens_details":{"cached_tokens":3,"audio_tokens":0},"completion_tokens_details":{"reasoning_tokens":2,"audio_tokens":0,"accepted_prediction_tokens":0,"rejected_prediction_tokens":0}}"#;

    const EXPECTED: TokenUsage = TokenUsage {
        input_tokens: 10,
        cached_input_tokens: 3,
        output_tokens: 7,
    };

    fn completion() -> Vec<u8> {
        format!(r#"{{"id":"c1","choices":[],"usage":{USAGE}}}"#).into_bytes()
    }

    fn usage_and_done() -> Vec<u8> {
        let event = format!(r#"data: {{"choices":[],"usage":{USAGE}}}"#);
        format!("{event}\n\ndata: [DONE]\n\n").into_bytes()
    }

    fn run(mut meter: OpenAiMeter, pieces: &[&[u8]]) -> (bool, Result<TokenUsage, MeterError>) {
        for piece in pieces {
            let _ = meter.feed(piece);
        }
        let ended = meter.ended();
        (ended, meter.finish())
    }

    #[test]
    fn production_limit_is_the_published_constant() {
        let whole = OpenAiMeter::new(false, "gpt-4o-mini", Vec::new(), 0);
        let stream = OpenAiMeter::new(true, "gpt-4o-mini", Vec::new(), 0);
        assert_eq!(whole.limit, MAX_BUFFER_BYTES);
        assert_eq!(stream.limit, MAX_BUFFER_BYTES);
        match &stream.mode {
            super::Mode::Stream(state) => {
                assert_eq!(state.splitter.limit(), MAX_BUFFER_BYTES);
            }
            super::Mode::Whole(_) => panic!("expected stream mode"),
        }
    }

    #[test]
    fn whole_body_at_the_limit_is_parsed() {
        let body = completion();
        let mut padded = body.clone();
        padded.resize(body.len() + 8, b' ');
        let limit = padded.len();
        let mut meter = OpenAiMeter::with_limit(false, limit);
        assert_eq!(meter.feed(&padded), Ok(()));
        assert!(meter.ended());
        assert_eq!(meter.finish(), Ok(EXPECTED));
    }

    #[test]
    fn whole_body_over_the_limit_is_not_truncated_and_parsed() {
        let body = completion();
        let limit = body.len();
        let mut over = body.clone();
        over.push(b' ');
        let mut meter = OpenAiMeter::with_limit(false, limit);
        assert_eq!(meter.feed(&over), Err(MeterError::BufferLimitExceeded));
        assert!(meter.ended());
        match &meter.mode {
            super::Mode::Whole(buf) => assert_eq!(buf.as_slice(), b"" as &[u8]),
            super::Mode::Stream(_) => panic!("expected whole mode"),
        }
        assert_eq!(meter.finish(), Err(MeterError::BufferLimitExceeded));
    }

    #[test]
    fn whole_body_overflow_on_a_later_chunk_does_not_parse_the_prefix() {
        let body = completion();
        let limit = body.len();
        let (head, tail) = body.split_at(body.len() - 1);
        let mut meter = OpenAiMeter::with_limit(false, limit);
        assert_eq!(meter.feed(head), Ok(()));
        assert!(!meter.ended());
        let mut last = tail.to_vec();
        last.push(b'x');
        assert_eq!(meter.feed(&last), Err(MeterError::BufferLimitExceeded));
        assert!(meter.ended());
        assert_eq!(meter.finish(), Err(MeterError::BufferLimitExceeded));
    }

    #[test]
    fn whole_body_stops_accumulating_after_overflow() {
        let mut meter = OpenAiMeter::with_limit(false, 4);
        assert_eq!(meter.feed(b"12345"), Err(MeterError::BufferLimitExceeded));
        assert_eq!(
            meter.feed(&completion()),
            Err(MeterError::BufferLimitExceeded)
        );
        assert!(meter.ended());
        assert_eq!(meter.finish(), Err(MeterError::BufferLimitExceeded));
    }

    #[test]
    fn stream_line_over_the_limit_is_not_parsed() {
        let mut line = vec![b'x'; 9];
        line.extend_from_slice(&usage_and_done());
        let mut same_feed = OpenAiMeter::with_limit(true, 8);
        assert_eq!(same_feed.feed(&line), Err(MeterError::BufferLimitExceeded));
        assert!(same_feed.ended());
        assert_eq!(same_feed.finish(), Err(MeterError::BufferLimitExceeded));
    }

    #[test]
    fn stream_stops_accumulating_after_overflow() {
        let mut meter = OpenAiMeter::with_limit(true, 8);
        assert_eq!(meter.feed(&[b'x'; 9]), Err(MeterError::BufferLimitExceeded));
        assert_eq!(
            meter.feed(&usage_and_done()),
            Err(MeterError::BufferLimitExceeded)
        );
        assert!(meter.ended());
        assert_eq!(meter.finish(), Err(MeterError::BufferLimitExceeded));
    }

    #[test]
    fn stream_line_at_the_limit_still_reads_usage() {
        let event = format!(r#"data: {{"choices":[],"usage":{USAGE}}}"#);
        let bytes = format!("{event}\n\ndata: [DONE]\n\n").into_bytes();
        let meter = OpenAiMeter::with_limit(true, event.len());
        assert_eq!(run(meter, &[&bytes]), (true, Ok(EXPECTED)));
    }

    #[test]
    fn stream_joined_data_at_the_limit_still_reads_usage() {
        let prefix = r#"{"choices":[],"#;
        let suffix = format!(r#""usage":{USAGE}}}"#);
        let joined_len = prefix.len() + 1 + suffix.len();
        let bytes = format!("data: {prefix}\ndata: {suffix}\n\ndata: [DONE]\n\n").into_bytes();
        let meter = OpenAiMeter::with_limit(true, joined_len);
        assert_eq!(run(meter, &[&bytes]), (true, Ok(EXPECTED)));
    }

    #[test]
    fn stream_under_the_limit_still_reads_usage() {
        let bytes = usage_and_done();
        let meter = OpenAiMeter::with_limit(true, bytes.len());
        assert_eq!(run(meter, &[&bytes]), (true, Ok(EXPECTED)));
    }

    #[test]
    fn stream_keeps_the_first_error_when_a_later_line_overflows() {
        let mut bytes = b"data: [1]".to_vec();
        bytes.push(b'\n');
        bytes.push(b'\n');
        bytes.extend(vec![b'x'; 20]);
        let mut meter = OpenAiMeter::with_limit(true, 16);
        assert_eq!(meter.feed(&bytes), Err(MeterError::InvalidEvent));
        assert!(meter.ended());
        assert_eq!(meter.finish(), Err(MeterError::InvalidEvent));
    }

    fn stream_state(m: &OpenAiMeter) -> &super::StreamState {
        let super::Mode::Stream(state) = &m.mode else {
            panic!("expected stream mode");
        };
        state
    }

    fn delta_event(content: &str) -> Vec<u8> {
        let j = serde_json::json!({"choices":[{"index":0,"delta":{"content":content}}]});
        format!("data: {j}\n\n").into_bytes()
    }

    fn tool_event(idx: usize, func: &str) -> Vec<u8> {
        format!("data: {{\"choices\":[{{\"index\":0,\"delta\":{{\"tool_calls\":[{{\"index\":{idx},\"function\":{func}}}]}}}}]}}\n\n").into_bytes()
    }

    #[test]
    fn stream_output_flushes_at_safe_boundary_matching_continuous_bpe() {
        use super::BpeEncoding as E;
        let mut parts = vec!["hello world "; 8];
        parts.extend([
            "inter",
            "nationalization 123",
            "456 you'r",
            "e here\nline2\n你好世界，今天",
            "天气真不错 ",
            "привет мир αβγ δεζ مرحبا بالعالم こんにちは 世界 안녕하세요 세계",
        ]);
        let o200k = tiktoken_rs::o200k_base_singleton();
        let cl100k = tiktoken_rs::cl100k_base_singleton();
        assert_ne!(
            o200k.count_ordinary(" inter") + o200k.count_ordinary("nationalization"),
            o200k.count_ordinary(" internationalization")
        );
        let full = parts.concat();
        for (enc, bpe) in [(E::O200kBase, o200k), (E::Cl100kBase, cl100k)] {
            let mut m = OpenAiMeter::with_limit(true, 160);
            m.encoding = enc;
            for (idx, part) in parts.iter().enumerate() {
                assert_eq!(m.feed(&delta_event(part)), Ok(()));
                let buf = stream_state(&m).output.buffered_bytes();
                if idx == 7 {
                    assert_eq!(buf, 96);
                } else if idx == 13 {
                    assert!((1..=160).contains(&buf));
                }
            }
            let u = m.generated_usage().unwrap();
            let out = u64::try_from(bpe.count_ordinary(&full)).unwrap();
            assert_eq!((u.input_tokens, u.cached_input_tokens), (0, 0));
            assert_eq!(u.output_tokens, out);
        }
    }

    #[test]
    fn estimator_overflow_disables_fallback_without_dropping_upstream_usage() {
        let feed_ok = |m: &mut OpenAiMeter, evs: &[&[u8]]| {
            for e in evs {
                assert_eq!(m.feed(e), Ok(()));
            }
        };
        let d = |n: usize| delta_event(&"a".repeat(n));
        let uev = format!("data: {{\"choices\":[],\"usage\":{USAGE}}}\n\n");
        let (a250, a201, ud) = (d(250), d(201), usage_and_done());
        let (ok, done) = ((None, Ok(EXPECTED)), b"data: [DONE]\n\n".as_slice());
        let mut after = OpenAiMeter::with_limit(true, 450);
        feed_ok(&mut after, &[&delta_event("hello "), &d(220), &d(229)]);
        assert!(after.generated_usage().is_some());
        feed_ok(&mut after, &[&delta_event("a"), &delta_event("more")]);
        assert_eq!(stream_state(&after).output.buffered_bytes(), 0);
        feed_ok(&mut after, &[&ud]);
        assert!(after.ended());
        assert_eq!((after.generated_usage(), after.finish()), ok);

        let mut before = OpenAiMeter::with_limit(true, 450);
        feed_ok(&mut before, &[uev.as_bytes(), &a250, &a201, done]);
        assert_eq!((before.generated_usage(), before.finish()), ok);

        let mut same = OpenAiMeter::with_limit(true, 450);
        let comb = format!("data: {{\"choices\":[{{\"index\":0,\"delta\":{{\"content\":\"aaaaaa\"}}}}],\"usage\":{USAGE}}}\n\ndata: [DONE]\n\n");
        feed_ok(&mut same, &[&d(300), &d(145), comb.as_bytes()]);
        assert_eq!((same.generated_usage(), same.finish()), ok);

        let mut dup = OpenAiMeter::with_limit(true, 450);
        feed_ok(&mut dup, &[&a250, &a201, uev.as_bytes()]);
        assert_eq!(dup.feed(uev.as_bytes()), Err(MeterError::DuplicateUsage));
        assert_eq!(dup.finish(), Err(MeterError::DuplicateUsage));
    }

    #[test]
    fn overlong_trailing_data_after_done_preserves_valid_usage() {
        let ud = usage_and_done();
        let limit = ud.len();
        let junk = vec![b'x'; limit + 16];
        let (da, ok) = (Err(MeterError::DataAfterDone), (None, Ok(EXPECTED)));

        let mut sep = OpenAiMeter::with_limit(true, limit);
        assert_eq!(sep.feed(&ud), Ok(()));
        assert_eq!((sep.feed(b""), sep.feed(&junk)), (Ok(()), da));
        assert!(!stream_state(&sep).splitter.overflowed() && sep.ended());
        assert_eq!((sep.generated_usage(), sep.finish()), ok);

        let mut same = OpenAiMeter::with_limit(true, limit);
        assert_eq!(same.feed(&[ud.as_slice(), &junk].concat()), da);
        assert!(same.ended());
        assert_eq!((same.generated_usage(), same.finish()), ok);

        let uev = format!("data: {{\"choices\":[],\"usage\":{USAGE}}}\n\n");
        let mut mid = OpenAiMeter::with_limit(true, limit);
        let ble = MeterError::BufferLimitExceeded;
        assert_eq!(mid.feed(&[uev.as_bytes(), &junk].concat()), Err(ble));
        assert!(mid.ended());
        assert_eq!(mid.finish(), Err(ble));
    }

    #[test]
    fn tool_calls_skip_empty_entries_bound_capacity_and_entry_count() {
        let mut empty = OpenAiMeter::with_limit(true, 160);
        for i in 0..20 {
            assert_eq!(empty.feed(&tool_event(i, "{}")), Ok(()));
        }
        let eo = &stream_state(&empty).output;
        assert_eq!((eo.stats().0, eo.buffered_bytes()), (0, 0));
        assert_eq!(empty.generated_usage(), None);

        let mut cap = OpenAiMeter::with_limit(true, 400);
        for round in 0..4 {
            let chunk = format!("r{round} word ").repeat(8);
            let func = format!("{{\"arguments\":\"{chunk}\"}}");
            for idx in 0..4 {
                assert_eq!(cap.feed(&tool_event(idx, &func)), Ok(()));
            }
        }
        assert!(stream_state(&cap).output.stats().1 <= 400);
        assert!(cap.generated_usage().is_some());

        let mut bounded = OpenAiMeter::with_limit(true, 350);
        for i in 0..7 {
            assert_eq!(bounded.feed(&tool_event(i, r#"{"name":"a"}"#)), Ok(()));
        }
        assert_eq!(stream_state(&bounded).output.stats(), (0, 0));
        assert_eq!(bounded.generated_usage(), None);
        assert_eq!(bounded.feed(&usage_and_done()), Ok(()));
        assert_eq!(bounded.finish(), Ok(EXPECTED));
    }
}
