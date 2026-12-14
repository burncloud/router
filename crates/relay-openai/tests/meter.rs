use billing::model::TokenUsage;
use kernel::model::ModelId;
use proptest::prelude::*;
use relay_openai::{MeterError, ModelLimit, OpenAiChat, OpenAiMeter};
use router::ports::{Adapter, UsageMeter};
use serde_json::{json, Value};

const CONTENT_CHUNK: &str = r#"{"id":"c1","object":"chat.completion.chunk","model":"gpt-4o-mini-2024-07-18","service_tier":"default","choices":[{"index":0,"delta":{"content":"Hi 你好"},"finish_reason":null}],"usage":null}"#;
const STOP_CHUNK: &str = r#"{"id":"c1","object":"chat.completion.chunk","model":"gpt-4o-mini-2024-07-18","service_tier":"default","choices":[{"index":0,"delta":{},"finish_reason":"stop"}],"usage":null}"#;
const USAGE: &str = r#"{"prompt_tokens":13,"completion_tokens":7,"total_tokens":20,"prompt_tokens_details":{"cached_tokens":3,"audio_tokens":0},"completion_tokens_details":{"reasoning_tokens":2,"audio_tokens":0,"accepted_prediction_tokens":0,"rejected_prediction_tokens":0}}"#;

const EXPECTED: TokenUsage = TokenUsage {
    input_tokens: 10,
    cached_input_tokens: 3,
    output_tokens: 7,
};

fn usage_chunk(usage: &str) -> String {
    format!(
        r#"{{"id":"c1","object":"chat.completion.chunk","model":"gpt-4o-mini-2024-07-18","choices":[],"usage":{usage}}}"#
    )
}

fn sse(events: &[&str], separator: &str) -> Vec<u8> {
    let mut out = String::new();
    for event in events {
        out.push_str("data: ");
        out.push_str(event);
        out.push_str(separator);
    }
    out.into_bytes()
}

fn full_stream(separator: &str) -> Vec<u8> {
    let usage = usage_chunk(USAGE);
    sse(
        &[CONTENT_CHUNK, CONTENT_CHUNK, STOP_CHUNK, &usage, "[DONE]"],
        separator,
    )
}

fn meter(streaming: bool) -> OpenAiMeter {
    let chat = OpenAiChat::new([ModelLimit {
        model: ModelId("gpt-4o-mini".into()),
        max_output_tokens: 100,
    }])
    .unwrap();
    let body = json!({
        "model": "gpt-4o-mini",
        "stream": streaming,
        "messages": [{"role": "user", "content": "hi"}],
    });
    chat.prepare(body.to_string().as_bytes()).unwrap().meter
}

fn run(streaming: bool, pieces: &[&[u8]]) -> (bool, Result<TokenUsage, MeterError>) {
    let mut meter = meter(streaming);
    for piece in pieces {
        let _ = meter.feed(piece);
    }
    let ended = meter.ended();
    (ended, meter.finish())
}

fn stream(bytes: &[u8]) -> (bool, Result<TokenUsage, MeterError>) {
    run(true, &[bytes])
}

fn whole(body: &Value) -> (bool, Result<TokenUsage, MeterError>) {
    run(false, &[body.to_string().as_bytes()])
}

fn completion(usage: &str) -> Value {
    json!({
        "id": "c1",
        "object": "chat.completion",
        "model": "gpt-4o-mini-2024-07-18",
        "choices": [{"index": 0, "message": {"role": "assistant", "content": "Hi"}, "finish_reason": "stop"}],
        "usage": serde_json::from_str::<Value>(usage).unwrap(),
        "service_tier": "default",
    })
}

fn usage_with(path: &[&str], value: &Value) -> String {
    let mut usage: Value = serde_json::from_str(USAGE).unwrap();
    let mut target = &mut usage;
    for key in &path[..path.len() - 1] {
        target = &mut target[*key];
    }
    target[path[path.len() - 1]] = value.clone();
    usage.to_string()
}

fn usage_without(path: &[&str]) -> String {
    let mut usage: Value = serde_json::from_str(USAGE).unwrap();
    let mut target = &mut usage;
    for key in &path[..path.len() - 1] {
        target = &mut target[*key];
    }
    target.as_object_mut().unwrap().remove(path[path.len() - 1]);
    usage.to_string()
}

#[test]
fn stream_reads_usage_with_lf_and_crlf() {
    assert_eq!(stream(&full_stream("\n\n")), (true, Ok(EXPECTED)));
    assert_eq!(stream(&full_stream("\r\n\r\n")), (true, Ok(EXPECTED)));
}

#[test]
fn stream_reads_usage_byte_by_byte() {
    let bytes = full_stream("\n\n");
    let pieces: Vec<&[u8]> = bytes.chunks(1).collect();
    assert_eq!(run(true, &pieces), (true, Ok(EXPECTED)));
}

#[test]
fn stream_feed_succeeds_on_good_chunks() {
    let mut meter = meter(true);
    assert_eq!(meter.feed(&full_stream("\n\n")), Ok(()));
    assert!(meter.ended());
}

#[test]
fn stream_without_usage_ends_but_has_no_usage() {
    let bytes = sse(&[CONTENT_CHUNK, STOP_CHUNK, "[DONE]"], "\n\n");
    assert_eq!(stream(&bytes), (true, Err(MeterError::MissingUsage)));
}

#[test]
fn stream_cut_before_done_is_not_ended() {
    let bytes = sse(&[CONTENT_CHUNK], "\n\n");
    assert_eq!(stream(&bytes), (false, Err(MeterError::MissingUsage)));
    let usage = usage_chunk(USAGE);
    let with_usage = sse(&[CONTENT_CHUNK, &usage], "\n\n");
    assert_eq!(stream(&with_usage), (false, Ok(EXPECTED)));
}

#[test]
fn done_without_blank_line_is_not_ended() {
    let mut bytes = sse(&[CONTENT_CHUNK], "\n\n");
    bytes.extend_from_slice(b"data: [DONE]\n");
    assert_eq!(stream(&bytes), (false, Err(MeterError::MissingUsage)));
}

#[test]
fn second_usage_is_an_error() {
    let usage = usage_chunk(USAGE);
    let bytes = sse(&[&usage, &usage, "[DONE]"], "\n\n");
    assert_eq!(stream(&bytes), (true, Err(MeterError::DuplicateUsage)));
}

#[test]
fn data_after_done_keeps_prior_usage_and_errors_without_usage() {
    let usage = usage_chunk(USAGE);
    let with_usage = sse(&[&usage, "[DONE]", CONTENT_CHUNK], "\n\n");
    let mut meter_with_usage = meter(true);
    assert_eq!(
        meter_with_usage.feed(&with_usage),
        Err(MeterError::DataAfterDone)
    );
    assert!(meter_with_usage.ended());
    assert_eq!(meter_with_usage.generated_usage(), None);
    assert_eq!(meter_with_usage.finish(), Ok(EXPECTED));

    let without_usage = sse(&[CONTENT_CHUNK, "[DONE]", CONTENT_CHUNK], "\n\n");
    let mut meter_without_usage = meter(true);
    assert_eq!(
        meter_without_usage.feed(&without_usage),
        Err(MeterError::DataAfterDone)
    );
    assert!(meter_without_usage.ended());
    assert_eq!(meter_without_usage.generated_usage(), None);
    assert_eq!(meter_without_usage.finish(), Err(MeterError::DataAfterDone));
}

#[test]
fn bad_event_before_usage_errors_but_done_is_still_tracked() {
    let usage = usage_chunk(USAGE);
    let bytes = sse(&["{not json", &usage, "[DONE]"], "\n\n");
    let mut meter = meter(true);
    assert_eq!(meter.feed(&bytes), Err(MeterError::InvalidEvent));
    assert_eq!(meter.feed(b""), Err(MeterError::InvalidEvent));
    assert!(meter.ended());
    assert_eq!(meter.generated_usage(), None);
    assert_eq!(meter.finish(), Err(MeterError::InvalidEvent));
}

#[test]
fn valid_usage_survives_later_invalid_event_but_not_untrusted_errors() {
    let usage = usage_chunk(USAGE);
    let tier = r#"{"service_tier":"priority","choices":[]}"#;
    let err = r#"{"error":{"message":"overloaded"}}"#;
    for (seq, feed_err) in [
        (
            vec![CONTENT_CHUNK, &usage, "{not json", CONTENT_CHUNK, "[DONE]"],
            MeterError::InvalidEvent,
        ),
        (vec![&usage, "[DONE]", &usage], MeterError::DataAfterDone),
    ] {
        let mut m = meter(true);
        assert_eq!(m.feed(&sse(&seq, "\n\n")), Err(feed_err));
        assert!(m.ended());
        assert_eq!(m.generated_usage(), None);
        assert_eq!(m.finish(), Ok(EXPECTED));
    }
    for (seq, feed_err, finish_err) in [
        (
            vec![CONTENT_CHUNK, &usage, tier, "[DONE]"],
            MeterError::UnsupportedServiceTier,
            MeterError::UnsupportedServiceTier,
        ),
        (
            vec![CONTENT_CHUNK, &usage, err],
            MeterError::UpstreamError,
            MeterError::UpstreamError,
        ),
        (
            vec![CONTENT_CHUNK, &usage, "{not json", &usage, "[DONE]"],
            MeterError::InvalidEvent,
            MeterError::DuplicateUsage,
        ),
        (
            vec![CONTENT_CHUNK, &usage, "{not json", err, "[DONE]"],
            MeterError::InvalidEvent,
            MeterError::UpstreamError,
        ),
        (
            vec![CONTENT_CHUNK, &usage, "{not json", tier, "[DONE]"],
            MeterError::InvalidEvent,
            MeterError::UnsupportedServiceTier,
        ),
    ] {
        let mut m = meter(true);
        assert_eq!(m.feed(&sse(&seq, "\n\n")), Err(feed_err));
        assert_eq!(m.generated_usage(), None);
        assert_eq!(m.finish(), Err(finish_err));
    }
}

#[test]
fn stream_generated_usage_is_none_after_mid_output_parse_error() {
    let cases: [(&[&str], bool, MeterError); 4] = [
        (
            &[CONTENT_CHUNK, "{not json", CONTENT_CHUNK, "[DONE]"],
            true,
            MeterError::InvalidEvent,
        ),
        (
            &[CONTENT_CHUNK, "{not json"],
            false,
            MeterError::InvalidEvent,
        ),
        (
            &[CONTENT_CHUNK, r#"{"error":{"message":"overloaded"}}"#],
            false,
            MeterError::UpstreamError,
        ),
        (
            &[CONTENT_CHUNK, r#"{"service_tier":"priority","choices":[]}"#],
            false,
            MeterError::UnsupportedServiceTier,
        ),
    ];
    for (events, expected_ended, expected_error) in cases {
        let mut m = meter(true);
        assert_eq!(m.feed(&sse(events, "\n\n")), Err(expected_error));
        assert_eq!(m.ended(), expected_ended);
        assert_eq!(m.generated_usage(), None);
        assert_eq!(m.finish(), Err(expected_error));
    }
}

#[test]
fn first_error_is_kept() {
    let bytes = sse(&["[1]", r#"{"error":{"message":"x"}}"#, "[DONE]"], "\n\n");
    assert_eq!(stream(&bytes), (true, Err(MeterError::InvalidEvent)));
}

#[test]
fn upstream_error_event_is_an_error() {
    let bytes = sse(
        &[CONTENT_CHUNK, r#"{"error":{"message":"overloaded"}}"#],
        "\n\n",
    );
    assert_eq!(stream(&bytes), (false, Err(MeterError::UpstreamError)));
}

#[test]
fn non_default_service_tier_in_response_is_an_error() {
    for tier in [json!("priority"), json!("flex"), json!(null)] {
        let chunk = format!(r#"{{"service_tier":{tier},"choices":[],"usage":null}}"#);
        let usage = usage_chunk(USAGE);
        let bytes = sse(&[&chunk, &usage, "[DONE]"], "\n\n");
        assert_eq!(
            stream(&bytes),
            (true, Err(MeterError::UnsupportedServiceTier)),
            "{tier}"
        );
        let mut body = completion(USAGE);
        body["service_tier"] = tier.clone();
        assert_eq!(
            whole(&body),
            (true, Err(MeterError::UnsupportedServiceTier))
        );
    }
}

#[test]
fn whole_body_reads_top_level_usage() {
    assert_eq!(whole(&completion(USAGE)), (true, Ok(EXPECTED)));
    let mut no_tier = completion(USAGE);
    no_tier.as_object_mut().unwrap().remove("service_tier");
    assert_eq!(whole(&no_tier), (true, Ok(EXPECTED)));
}

#[test]
fn whole_body_split_anywhere_reads_the_same() {
    let body = serde_json::to_vec_pretty(&completion(USAGE)).unwrap();
    let pieces: Vec<&[u8]> = body.chunks(3).collect();
    assert_eq!(run(false, &pieces), (true, Ok(EXPECTED)));
}

#[test]
fn whole_body_without_usage_ends_but_has_no_usage() {
    let mut missing = completion(USAGE);
    missing.as_object_mut().unwrap().remove("usage");
    assert_eq!(whole(&missing), (true, Err(MeterError::MissingUsage)));
    let mut null = completion(USAGE);
    null["usage"] = Value::Null;
    assert_eq!(whole(&null), (true, Err(MeterError::MissingUsage)));
}

#[test]
fn incomplete_whole_body_is_not_ended() {
    let body = completion(USAGE).to_string();
    let cut = &body.as_bytes()[..body.len() - 1];
    assert_eq!(run(false, &[cut]), (false, Err(MeterError::IncompleteBody)));
}

#[test]
fn whole_body_end_follows_later_bytes() {
    let body = completion(USAGE).to_string();
    let (head, tail) = body.as_bytes().split_at(body.len() - 1);
    let mut meter = meter(false);
    assert_eq!(meter.feed(head), Ok(()));
    assert!(!meter.ended());
    assert!(!meter.ended());
    assert_eq!(meter.feed(tail), Ok(()));
    assert!(meter.ended());
    assert!(meter.ended());
    let snapshot = meter.clone();
    assert_eq!(meter.feed(b"x"), Ok(()));
    assert!(!meter.ended());
    assert_ne!(meter, snapshot);
    assert!(snapshot.ended());
}

#[test]
fn whole_body_feed_only_collects_bytes() {
    let body = completion(USAGE).to_string();
    let mut partial = meter(false);
    for byte in b"{\"usage\": nonsense" {
        assert_eq!(partial.feed(&[*byte]), Ok(()));
    }
    assert!(!partial.ended());
    assert_eq!(partial.finish(), Err(MeterError::IncompleteBody));
    let mut complete = meter(false);
    for byte in body.as_bytes() {
        assert_eq!(complete.feed(&[*byte]), Ok(()));
    }
    assert!(complete.ended());
    assert_eq!(complete.finish(), Ok(EXPECTED));
}

#[test]
fn whole_body_must_be_an_object_without_error() {
    assert_eq!(run(false, &[b"[]"]), (true, Err(MeterError::InvalidEvent)));
    let error = json!({"error": {"message": "x"}});
    assert_eq!(whole(&error), (true, Err(MeterError::UpstreamError)));
}

#[test]
fn bad_usage_is_never_zero() {
    let cases = [
        (
            usage_with(&["prompt_tokens"], &json!(-1)),
            MeterError::InvalidUsage,
        ),
        (
            usage_with(&["prompt_tokens"], &json!(1.5)),
            MeterError::InvalidUsage,
        ),
        (
            usage_with(&["prompt_tokens"], &json!("13")),
            MeterError::InvalidUsage,
        ),
        (
            usage_with(
                &["completion_tokens"],
                &json!(18_446_744_073_709_551_616_f64),
            ),
            MeterError::InvalidUsage,
        ),
        (usage_without(&["prompt_tokens"]), MeterError::InvalidUsage),
        (usage_without(&["total_tokens"]), MeterError::InvalidUsage),
        (
            usage_without(&["prompt_tokens_details"]),
            MeterError::InvalidUsage,
        ),
        (
            usage_without(&["prompt_tokens_details", "cached_tokens"]),
            MeterError::InvalidUsage,
        ),
        (
            usage_without(&["completion_tokens_details"]),
            MeterError::InvalidUsage,
        ),
        (
            usage_with(&["new_billed_item"], &json!(0)),
            MeterError::InvalidUsage,
        ),
        (
            usage_with(&["prompt_tokens_details", "image_tokens"], &json!(0)),
            MeterError::InvalidUsage,
        ),
        (
            usage_with(&["prompt_tokens_details", "cached_tokens"], &json!(14)),
            MeterError::CachedExceedsPrompt,
        ),
        (
            usage_with(&["prompt_tokens_details", "audio_tokens"], &json!(1)),
            MeterError::UnsupportedBillingItem("audio_tokens"),
        ),
        (
            usage_with(&["completion_tokens_details", "audio_tokens"], &json!(1)),
            MeterError::UnsupportedBillingItem("audio_tokens"),
        ),
        (
            usage_with(
                &["completion_tokens_details", "accepted_prediction_tokens"],
                &json!(1),
            ),
            MeterError::UnsupportedBillingItem("prediction_tokens"),
        ),
        (
            usage_with(
                &["completion_tokens_details", "rejected_prediction_tokens"],
                &json!(1),
            ),
            MeterError::UnsupportedBillingItem("prediction_tokens"),
        ),
        (
            usage_with(&["total_tokens"], &json!(21)),
            MeterError::InconsistentTotal,
        ),
        (
            usage_with(
                &["completion_tokens_details", "reasoning_tokens"],
                &json!(8),
            ),
            MeterError::ReasoningExceedsCompletion,
        ),
        ("null".to_owned(), MeterError::MissingUsage),
        ("[]".to_owned(), MeterError::InvalidUsage),
    ];
    for (usage, error) in cases {
        let usage_event = usage_chunk(&usage);
        let bytes = sse(&[&usage_event, "[DONE]"], "\n\n");
        assert_eq!(stream(&bytes), (true, Err(error)), "stream {usage}");
        assert_eq!(
            whole(&completion(&usage)),
            (true, Err(error)),
            "whole {usage}"
        );
    }
}

#[test]
fn total_overflow_is_inconsistent() {
    let usage = json!({
        "prompt_tokens": u64::MAX,
        "completion_tokens": 1,
        "total_tokens": u64::MAX,
        "prompt_tokens_details": {"cached_tokens": 0, "audio_tokens": 0},
        "completion_tokens_details": {"reasoning_tokens": 0, "audio_tokens": 0, "accepted_prediction_tokens": 0, "rejected_prediction_tokens": 0},
    })
    .to_string();
    assert_eq!(
        whole(&completion(&usage)),
        (true, Err(MeterError::InconsistentTotal))
    );
}

#[test]
fn cached_equal_to_prompt_leaves_no_uncached_input() {
    let usage = usage_with(&["prompt_tokens_details", "cached_tokens"], &json!(13));
    assert_eq!(
        whole(&completion(&usage)),
        (
            true,
            Ok(TokenUsage {
                input_tokens: 0,
                cached_input_tokens: 13,
                output_tokens: 7,
            })
        )
    );
}

#[test]
fn reasoning_equal_to_completion_is_accepted() {
    let all_reasoning = usage_with(
        &["completion_tokens_details", "reasoning_tokens"],
        &json!(7),
    );
    assert_eq!(whole(&completion(&all_reasoning)), (true, Ok(EXPECTED)));
    let event = usage_chunk(&all_reasoning);
    assert_eq!(
        stream(&sse(&[&event, "[DONE]"], "\n\n")),
        (true, Ok(EXPECTED))
    );

    let zero_completion = json!({
        "prompt_tokens": 13,
        "completion_tokens": 0,
        "total_tokens": 13,
        "prompt_tokens_details": {"cached_tokens": 3, "audio_tokens": 0},
        "completion_tokens_details": {
            "reasoning_tokens": 0,
            "audio_tokens": 0,
            "accepted_prediction_tokens": 0,
            "rejected_prediction_tokens": 0,
        },
    })
    .to_string();
    let expected_zero = TokenUsage {
        input_tokens: 10,
        cached_input_tokens: 3,
        output_tokens: 0,
    };
    assert_eq!(
        whole(&completion(&zero_completion)),
        (true, Ok(expected_zero))
    );
}

fn split_at(bytes: &[u8], mut cuts: Vec<usize>) -> Vec<&[u8]> {
    cuts.retain(|cut| *cut <= bytes.len());
    cuts.sort_unstable();
    cuts.dedup();
    let mut pieces = Vec::new();
    let mut start = 0;
    for cut in cuts {
        pieces.push(&bytes[start..cut]);
        start = cut;
    }
    pieces.push(&bytes[start..]);
    pieces
}

proptest! {
    #[test]
    fn stream_split_anywhere_reads_the_same(
        crlf in any::<bool>(),
        cuts in proptest::collection::vec(0usize..2_000, 0..40),
    ) {
        let bytes = full_stream(if crlf { "\r\n\r\n" } else { "\n\n" });
        let pieces = split_at(&bytes, cuts);
        prop_assert_eq!(run(true, &pieces), (true, Ok(EXPECTED)));
    }

    #[test]
    fn whole_split_anywhere_reads_the_same(
        cuts in proptest::collection::vec(0usize..1_000, 0..40),
    ) {
        let body = serde_json::to_vec_pretty(&completion(USAGE)).unwrap();
        let pieces = split_at(&body, cuts);
        prop_assert_eq!(run(false, &pieces), (true, Ok(EXPECTED)));
    }

    #[test]
    fn any_valid_usage_converts_exactly(
        prompt in 0u64..=u64::MAX / 2,
        completion_tokens in 0u64..=u64::MAX / 2,
        cached_share in 0u64..=100,
        reasoning_share in 0u64..=100,
    ) {
        let cached = u64::try_from(u128::from(prompt) * u128::from(cached_share) / 100).unwrap();
        let reasoning = u64::try_from(u128::from(completion_tokens) * u128::from(reasoning_share) / 100).unwrap();
        let usage = json!({
            "prompt_tokens": prompt,
            "completion_tokens": completion_tokens,
            "total_tokens": prompt + completion_tokens,
            "prompt_tokens_details": {"cached_tokens": cached, "audio_tokens": 0},
            "completion_tokens_details": {"reasoning_tokens": reasoning, "audio_tokens": 0, "accepted_prediction_tokens": 0, "rejected_prediction_tokens": 0},
        }).to_string();
        let expected = TokenUsage {
            input_tokens: prompt - cached,
            cached_input_tokens: cached,
            output_tokens: completion_tokens,
        };
        prop_assert_eq!(whole(&completion(&usage)), (true, Ok(expected)));
        let event = usage_chunk(&usage);
        prop_assert_eq!(stream(&sse(&[&event, "[DONE]"], "\n\n")), (true, Ok(expected)));
    }

    #[test]
    fn arbitrary_bytes_never_panic(bytes in proptest::collection::vec(any::<u8>(), 0..512)) {
        let (_, stream_result) = run(true, &[&bytes]);
        let (_, whole_result) = run(false, &[&bytes]);
        prop_assert!(stream_result.is_err());
        prop_assert!(whole_result.is_err());
    }
}

#[test]
fn usage_integers_beyond_u64_are_invalid() {
    let too_big = "18446744073709551616";
    let usage = usage_with(&["prompt_tokens"], &serde_json::from_str(too_big).unwrap());
    assert!(usage.contains(too_big), "{usage}");
    let event = usage_chunk(&usage);
    let bytes = sse(&[&event, "[DONE]"], "\n\n");
    assert_eq!(stream(&bytes), (true, Err(MeterError::InvalidUsage)));
    assert_eq!(
        whole(&completion(&usage)),
        (true, Err(MeterError::InvalidUsage))
    );
}

fn meter_for(model: &str, streaming: bool, body: &Value) -> OpenAiMeter {
    let chat = OpenAiChat::new([ModelLimit {
        model: ModelId(model.into()),
        max_output_tokens: 100,
    }])
    .unwrap();
    let mut payload = body.clone();
    payload["model"] = json!(model);
    payload["stream"] = json!(streaming);
    chat.prepare(payload.to_string().as_bytes()).unwrap().meter
}

#[test]
fn stream_generated_usage_counts_o200k_and_cl100k_and_zero_cached() {
    let sample_cjk = "你好世界，今天天气真不错";
    let o200k_sample = tiktoken_rs::o200k_base_singleton().count_ordinary(sample_cjk);
    let cl100k_sample = tiktoken_rs::cl100k_base_singleton().count_ordinary(sample_cjk);
    assert_ne!(o200k_sample, cl100k_sample);

    let tools = json!([{"type":"function","function":{"name":"lookup"}}]);
    let request = json!({
        "messages": [
            {"role": "system", "name": "sys", "content": [{"type": "text", "text": sample_cjk}, {"type": "refusal", "refusal": "no"}]},
            {"role": "assistant", "content": null, "refusal": "nope", "tool_calls": [{"id": "c1", "type": "function", "function": {"name": "lookup", "arguments": "{\"q\":1}"}}]},
            {"role": "user", "content": "Hello, world!"}
        ],
        "tools": tools,
    });
    let tools_json = tools.to_string();
    let input_segments = [
        "system",
        "sys",
        sample_cjk,
        "no",
        "assistant",
        "nope",
        "lookup",
        "{\"q\":1}",
        "user",
        "Hello, world!",
        tools_json.as_str(),
    ];

    let chunks = [
        r#"{"choices":[{"index":0,"delta":{"role":"assistant","content":""}}]}"#,
        r#"{"choices":[{"index":0,"delta":{"content":"你好"}}]}"#,
        r#"{"choices":[{"index":0,"delta":{"content":"世界，今天天气真不错"}}]}"#,
        r#"{"choices":[{"index":0,"delta":{"refusal":"sorry"}}]}"#,
        r#"{"choices":[{"index":0,"delta":{"reasoning_content":"step one"}}]}"#,
        r#"{"choices":[{"index":0,"delta":{"tool_calls":[{"index":0,"function":{"name":"get_"}}]}}]}"#,
        r#"{"choices":[{"index":0,"delta":{"tool_calls":[{"index":0,"function":{"name":"weather","arguments":"{\"c\":"}}]}}]}"#,
        r#"{"choices":[{"index":0,"delta":{"tool_calls":[{"index":0,"function":{"arguments":"\"BJ\"}"}}]}}]}"#,
    ];
    let wire = sse(&chunks, "\n\n");

    for (model, bpe) in [
        ("gpt-4o-mini", tiktoken_rs::o200k_base_singleton()),
        ("gpt-4", tiktoken_rs::cl100k_base_singleton()),
        ("deepseek-chat", tiktoken_rs::o200k_base_singleton()),
    ] {
        let mut m = meter_for(model, true, &request);
        assert_eq!(m.feed(&wire), Ok(()));
        let expected_input: u64 = input_segments
            .iter()
            .map(|s| u64::try_from(bpe.count_ordinary(s)).unwrap())
            .sum();
        let expected_output: u64 = [
            sample_cjk,
            "sorry",
            "step one",
            "get_weather",
            "{\"c\":\"BJ\"}",
        ]
        .iter()
        .map(|s| u64::try_from(bpe.count_ordinary(s)).unwrap())
        .sum();
        assert_eq!(
            m.generated_usage(),
            Some(TokenUsage {
                input_tokens: expected_input,
                cached_input_tokens: 0,
                output_tokens: expected_output,
            }),
            "model={model}"
        );
    }
}

#[test]
fn stream_generated_usage_is_none_before_valid_output_increment() {
    let empty_cases = [
        Vec::new(),
        sse(
            &[r#"{"choices":[{"index":0,"delta":{"role":"assistant"}}]}"#],
            "\n\n",
        ),
        sse(
            &[r#"{"choices":[{"index":0,"delta":{"role":"assistant","content":""}}]}"#],
            "\n\n",
        ),
        sse(
            &[r#"{"choices":[{"index":0,"delta":{},"finish_reason":"stop"}]}"#],
            "\n\n",
        ),
        sse(&[r#"{"choices":[],"usage":null}"#, "[DONE]"], "\n\n"),
        sse(&[r#"{"error":{"message":"overloaded"}}"#], "\n\n"),
        sse(
            &[r#"{"service_tier":"priority","choices":[{"index":0,"delta":{"content":"hi"}}]}"#],
            "\n\n",
        ),
    ];
    for bytes in empty_cases {
        let mut m = meter(true);
        let _ = m.feed(&bytes);
        assert_eq!(m.generated_usage(), None);
    }
}

#[test]
fn stream_with_valid_usage_still_finishes_with_actual_usage() {
    let mut m = meter(true);
    let bytes = full_stream("\n\n");
    assert_eq!(m.feed(&bytes), Ok(()));
    assert!(m.generated_usage().is_some());
    assert_eq!(m.finish(), Ok(EXPECTED));
}

#[test]
fn whole_generated_usage_counts_message_output_and_rejects_empty_or_invalid() {
    let request = json!({"messages": [{"role": "user", "content": "你好世界"}]});
    let bpe = tiktoken_rs::cl100k_base_singleton();
    let expected_input =
        u64::try_from(bpe.count_ordinary("user") + bpe.count_ordinary("你好世界")).unwrap();

    let with_message = json!({
        "id": "c1",
        "object": "chat.completion",
        "choices": [{
            "index": 0,
            "message": {
                "role": "assistant",
                "content": [{"type": "text", "text": "答案是"}, {"type": "refusal", "refusal": "none"}],
                "reasoning_content": "think",
                "tool_calls": [{"type": "function", "function": {"name": "fn_a", "arguments": "{}"}}]
            },
            "finish_reason": "stop"
        }]
    });
    let mut m = meter_for("gpt-4", false, &request);
    assert_eq!(m.feed(with_message.to_string().as_bytes()), Ok(()));
    let expected_output: u64 = ["答案是", "none", "think", "fn_a", "{}"]
        .iter()
        .map(|s| u64::try_from(bpe.count_ordinary(s)).unwrap())
        .sum();
    assert_eq!(
        m.generated_usage(),
        Some(TokenUsage {
            input_tokens: expected_input,
            cached_input_tokens: 0,
            output_tokens: expected_output,
        })
    );
    assert_eq!(m.finish(), Err(MeterError::MissingUsage));

    let with_usage = completion(USAGE);
    let mut m_actual = meter(false);
    assert_eq!(m_actual.feed(with_usage.to_string().as_bytes()), Ok(()));
    assert!(m_actual.generated_usage().is_some());
    assert_eq!(m_actual.finish(), Ok(EXPECTED));

    let none_cases = [
        b"".as_slice(),
        br#"{"choices":[{"message":{"content":"unterminated"#.as_slice(),
        b"[]".as_slice(),
        br#"{"error":{"message":"fail"}}"#.as_slice(),
        br#"{"service_tier":"flex","choices":[{"message":{"content":"hi"}}]}"#.as_slice(),
        br#"{"choices":[]}"#.as_slice(),
        br#"{"choices":[{"message":{"role":"assistant","content":""}}]}"#.as_slice(),
        br#"{"choices":[{"message":{"role":"assistant","content":null}}]}"#.as_slice(),
    ];
    for bytes in none_cases {
        let mut m = meter(false);
        let _ = m.feed(bytes);
        assert_eq!(m.generated_usage(), None);
    }
}

#[test]
fn malformed_output_fields_reject_generated_usage_in_stream_and_whole() {
    let bad_payloads = [
        json!({"content": 12345}),
        json!({"content": [123]}),
        json!({"content": [{"text": 123}]}),
        json!({"content": [{"refusal": 123}]}),
        json!({"refusal": 123}),
        json!({"reasoning_content": 123}),
        json!({"tool_calls": {}}),
        json!({"tool_calls": [123]}),
        json!({"tool_calls": [{"index": "0", "function": {"name": "f"}}]}),
        json!({"tool_calls": [{"index": 0, "function": "bad"}]}),
        json!({"tool_calls": [{"index": 0, "function": {"name": 123}}]}),
        json!({"tool_calls": [{"index": 0, "function": {"arguments": {}}}]}),
    ];
    for payload in &bad_payloads {
        let bad_chunk = json!({"choices": [{"delta": payload}]}).to_string();
        let bytes = sse(&[CONTENT_CHUNK, &bad_chunk, "[DONE]"], "\n\n");
        let mut sm = meter(true);
        assert_eq!(sm.feed(&bytes), Err(MeterError::InvalidEvent), "{payload}");
        assert_eq!(sm.generated_usage(), None, "{payload}");
        assert_eq!(sm.finish(), Err(MeterError::InvalidEvent), "{payload}");

        let whole_body =
            json!({"choices": [{"message": {"content": "ok"}}, {"message": payload}]}).to_string();
        let mut wm = meter(false);
        assert_eq!(wm.feed(whole_body.as_bytes()), Ok(()));
        assert_eq!(wm.generated_usage(), None, "{payload}");
    }
    for bad_stream in [
        r#"{"choices":123}"#,
        r#"{"choices":[123]}"#,
        r#"{"choices":[{"delta":123}]}"#,
    ] {
        let bytes = sse(&[CONTENT_CHUNK, bad_stream, "[DONE]"], "\n\n");
        let mut sm = meter(true);
        assert_eq!(sm.feed(&bytes), Err(MeterError::InvalidEvent));
        assert_eq!(sm.generated_usage(), None);
    }
    let null_delta = r#"{"choices":[{"delta":{"content":null,"refusal":null,"reasoning_content":null,"tool_calls":[{"index":null,"function":{"name":null,"arguments":null}}]}}]}"#;
    let mut sm = meter(true);
    assert_eq!(
        sm.feed(&sse(
            &[
                CONTENT_CHUNK,
                r#"{"choices":null}"#,
                r#"{"choices":[{"delta":null}]}"#,
                null_delta
            ],
            "\n\n"
        )),
        Ok(())
    );
    assert!(sm.generated_usage().is_some());
    let null_whole = json!({"choices": [{"message": null}, {"message": {"content": "ok", "refusal": null, "reasoning_content": null, "tool_calls": null}}]});
    let mut wm = meter(false);
    assert_eq!(wm.feed(null_whole.to_string().as_bytes()), Ok(()));
    assert!(wm.generated_usage().is_some());
}

#[test]
fn whole_generated_usage_is_none_when_usage_is_present_but_invalid() {
    let cases: [(&[&str], Value, MeterError); 5] = [
        (&["prompt_tokens"], json!(-1), MeterError::InvalidUsage),
        (&["total_tokens"], json!(21), MeterError::InconsistentTotal),
        (
            &["prompt_tokens_details", "cached_tokens"],
            json!(14),
            MeterError::CachedExceedsPrompt,
        ),
        (
            &["completion_tokens_details", "reasoning_tokens"],
            json!(8),
            MeterError::ReasoningExceedsCompletion,
        ),
        (
            &["prompt_tokens_details", "audio_tokens"],
            json!(1),
            MeterError::UnsupportedBillingItem("audio_tokens"),
        ),
    ];
    for (path, val, expected_error) in cases {
        let usage = usage_with(path, &val);
        let mut m = meter(false);
        assert_eq!(m.feed(completion(&usage).to_string().as_bytes()), Ok(()));
        assert_eq!(m.generated_usage(), None, "{usage}");
        assert_eq!(m.finish(), Err(expected_error), "{usage}");
    }
    let mut null_usage = completion(USAGE);
    null_usage["usage"] = Value::Null;
    let mut m_null = meter(false);
    assert_eq!(m_null.feed(null_usage.to_string().as_bytes()), Ok(()));
    assert!(m_null.generated_usage().is_some());
    assert_eq!(m_null.finish(), Err(MeterError::MissingUsage));
}
