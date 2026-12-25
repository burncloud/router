#[path = "../../../tests/routing.rs"]
pub mod routing;
#[path = "../../../tests/usage.rs"]
pub mod usage;

use billing::model::TokenUsage;
use proptest::prelude::*;
use relay_openai::{MeterError, ModelLimit, OpenAiChat, OpenAiMeter};
use router::ports::{Adapter, UsageMeter};
use serde_json::{json, Value};

const CONTENT_CHUNK: &str = r#"{"id":"c1","object":"chat.completion.chunk","model":"gpt-4o-mini-2024-07-18","service_tier":"default","choices":[{"index":0,"delta":{"content":"Hi 你好"},"finish_reason":null}],"usage":null}"#;
const STOP_CHUNK: &str = r#"{"id":"c1","object":"chat.completion.chunk","model":"gpt-4o-mini-2024-07-18","service_tier":"default","choices":[{"index":0,"delta":{},"finish_reason":"stop"}],"usage":null}"#;
const USAGE: &str = r#"{"prompt_tokens":13,"completion_tokens":7,"total_tokens":20,"prompt_tokens_details":{"cached_tokens":3,"audio_tokens":0},"completion_tokens_details":{"reasoning_tokens":2,"audio_tokens":0,"accepted_prediction_tokens":0,"rejected_prediction_tokens":0}}"#;

const EXPECTED: TokenUsage = usage::tokens(10, 3, 7);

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
        model: routing::model("gpt-4o-mini"),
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
fn data_after_done_is_an_error() {
    let usage = usage_chunk(USAGE);
    let bytes = sse(&[&usage, "[DONE]", CONTENT_CHUNK], "\n\n");
    assert_eq!(stream(&bytes), (true, Err(MeterError::DataAfterDone)));
}

#[test]
fn bad_event_errors_but_done_is_still_tracked() {
    let usage = usage_chunk(USAGE);
    let bytes = sse(&["{not json", &usage, "[DONE]"], "\n\n");
    let mut meter = meter(true);
    assert_eq!(meter.feed(&bytes), Err(MeterError::InvalidEvent));
    assert_eq!(meter.feed(b""), Err(MeterError::InvalidEvent));
    assert!(meter.ended());
    assert_eq!(meter.finish(), Err(MeterError::InvalidEvent));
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
fn qiniu_and_standard_usage_count_each_token_once() {
    let cases = [
        (
            r#"{"prompt_tokens":379,"completion_tokens":32,"total_tokens":411,"prompt_tokens_details":{},"completion_tokens_details":{}}"#,
            usage::tokens(379, 0, 32),
        ),
        (
            r#"{"prompt_tokens":86,"completion_tokens":21,"total_tokens":107,"prompt_tokens_details":{},"completion_tokens_details":{"reasoning_tokens":19}}"#,
            usage::tokens(86, 0, 21),
        ),
        (
            r#"{"prompt_tokens":13,"completion_tokens":107,"total_tokens":120,"prompt_tokens_details":{"text_tokens":13},"completion_tokens_details":{"reasoning_tokens":103,"text_tokens":107}}"#,
            usage::tokens(13, 0, 107),
        ),
        (USAGE, EXPECTED),
    ];
    for (usage, expected) in cases {
        assert_eq!(whole(&completion(usage)), (true, Ok(expected)));
        let bytes = sse(&[CONTENT_CHUNK, &usage_chunk(usage), "[DONE]"], "\n\n");
        assert_eq!(stream(&bytes), (true, Ok(expected)));
    }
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
            usage_without(&["completion_tokens"]),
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
        (true, Ok(usage::tokens(0, 13, 7)))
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
    let expected_zero = usage::tokens(10, 3, 0);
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
        let expected = usage::tokens(prompt - cached,cached,completion_tokens);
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

fn reject_ambiguous_billing(body: &str) {
    let bytes = sse(&[body, "[DONE]"], "\r\n\r\n");
    for (streaming, raw) in [(true, bytes.as_slice()), (false, body.as_bytes())] {
        let mut parser = meter(streaming);
        for byte in raw.chunks(1) {
            let _ = parser.feed(byte);
        }
        assert!(parser.ended());
        assert_eq!(parser.generated_usage(), None);
        assert_eq!(parser.finish(), Err(MeterError::InvalidUsage), "{body}");
    }
}

#[test]
fn duplicate_billing_fields_never_select_the_last_value() {
    for shadow in [
        r#""usage":null,"usage""#,
        r#""usage":{},"us\u0061ge""#,
        r#""service_tier":"priority","service_tier":"default","usage""#,
        r#""error":{"message":"failed"},"error":null,"usage""#,
    ] {
        reject_ambiguous_billing(&format!("{{{shadow}:{USAGE}}}"));
    }
}

#[test]
fn duplicate_counters_and_nested_details_cannot_change_cost() {
    for (field, first) in [
        ("prompt_tokens", "42"),
        ("completion_tokens", "6"),
        ("total_tokens", "900"),
        ("prompt_tokens_details", "{}"),
        ("completion_tokens_details", "{}"),
        ("cached_tokens", "8"),
        ("audio_tokens", "1"),
        ("reasoning_tokens", "12"),
        ("accepted_prediction_tokens", "8"),
        ("rejected_prediction_tokens", "2"),
    ] {
        let key = format!(r#""{field}":"#);
        let usage = USAGE.replace(&key, &format!("{key}{first},{key}"));
        reject_ambiguous_billing(&usage_chunk(&usage));
    }
}

#[test]
fn invalid_detail_counts_are_not_treated_as_missing() {
    for usage in [
        usage_with(&["prompt_tokens_details", "cached_tokens"], &Value::Null),
        usage_with(&["prompt_tokens_details", "text_tokens"], &json!(-1)),
        usage_with(&["prompt_tokens_details", "text_tokens"], &json!(14)),
        usage_with(&["completion_tokens_details", "text_tokens"], &json!("7")),
        usage_with(&["completion_tokens_details", "text_tokens"], &json!(8)),
    ] {
        reject_ambiguous_billing(&usage_chunk(&usage));
    }
}

#[test]
fn positional_arrays_are_not_token_usage_objects() {
    for usage in [
        "[13,7,20,[3,0],[2,0,0,0]]".to_owned(),
        usage_with(&["prompt_tokens_details"], &json!([3, 0])),
        usage_with(&["completion_tokens_details"], &json!([2, 0, 0, 0])),
    ] {
        reject_ambiguous_billing(&usage_chunk(&usage));
    }
}

#[test]
fn whole_usage_cannot_bill_an_overwritten_audio_counter() {
    let usage = USAGE.replace(
        r#""audio_tokens":0"#,
        r#""audio_tokens":7,"audio_tokens":0"#,
    );
    let body = usage_chunk(&usage);
    assert_eq!(
        run(false, &[body.as_bytes()]),
        (true, Err(MeterError::InvalidUsage))
    );
}

#[test]
fn conflicting_tier_without_usage_rejects_later_usage() {
    let mut parser = meter(true);
    let bad = sse(
        &[r#"{"service_tier":"priority","service_tier":"default"}"#],
        "\n\n",
    );
    assert_eq!(parser.feed(&bad), Err(MeterError::InvalidUsage));
    assert_eq!(
        parser.feed(&full_stream("\n\n")),
        Err(MeterError::InvalidUsage)
    );
    assert!(parser.ended());
    assert_eq!(parser.finish(), Err(MeterError::InvalidUsage));
}

#[test]
fn single_null_after_usage_is_allowed_but_second_object_is_duplicate() {
    let usage = usage_chunk(USAGE);
    let bytes = sse(&[&usage, CONTENT_CHUNK, "[DONE]"], "\n\n");
    assert_eq!(stream(&bytes), (true, Ok(EXPECTED)));
    let second = sse(&[&usage, r#"{"usage":{}}"#, "[DONE]"], "\n\n");
    assert_eq!(stream(&second), (true, Err(MeterError::DuplicateUsage)));
}

#[test]
fn first_output_is_a_complete_nonempty_delta() {
    for delta in [
        json!({"content":" "}),
        json!({"reasoning_content":"reason"}),
        json!({"refusal":"declined"}),
        json!({"tool_calls":[{"function":{"arguments":"{"}}]}),
        json!({"tool_calls":[{"function":{"name":"lookup"}}]}),
    ] {
        let mut stream = meter(true);
        let empty = json!({"choices":[{"delta":{"role":"assistant","content":""}}]});
        let event = json!({"choices":[{"delta":delta}]});
        stream
            .feed(&sse(&[&empty.to_string(), STOP_CHUNK], "\n\n"))
            .unwrap();
        assert!(!stream.has_output());
        let bytes = sse(&[&event.to_string()], "\n\n");
        let (end, rest) = bytes.split_last().unwrap();
        stream.feed(rest).unwrap();
        assert!(!stream.has_output());
        stream.feed(&[*end]).unwrap();
        assert!(stream.has_output());
        stream
            .feed(&sse(&[&usage_chunk(USAGE), "[DONE]"], "\n\n"))
            .unwrap();
        assert!(stream.has_output());
        assert_eq!(stream.finish().unwrap(), EXPECTED);
    }
    let mut stream = meter(true);
    stream
        .feed(&sse(&[&usage_chunk(USAGE), "[DONE]"], "\n\n"))
        .unwrap();
    assert!(!stream.has_output());
    let mut whole = meter(false);
    whole.feed(CONTENT_CHUNK.as_bytes()).unwrap();
    assert!(!whole.has_output());
}

#[test]
fn generated_usage_joins_utf8_and_delta_boundaries_without_charging_framing() {
    let mut parser = meter(true);
    let events = sse(
        &[
            r#"{"choices":[{"delta":{"role":"assistant"}}]}"#,
            r#"{"choices":[{"delta":{"content":"H"}}]}"#,
            r#"{"choices":[{"delta":{"content":"i 你"}}]}"#,
            r#"{"choices":[{"delta":{"content":"好"}}],"usage":null}"#,
            STOP_CHUNK,
            "[DONE]",
        ],
        "\r\n\r\n",
    );
    for byte in events.chunks(1) {
        parser.feed(byte).unwrap();
    }
    assert_eq!(parser.generated_usage(), Some(usage::tokens(1, 0, 3)));
    assert_eq!(parser.finish(), Err(MeterError::MissingUsage));
}

#[test]
fn generated_usage_ignores_empty_incomplete_or_ambiguous_events() {
    for event in [
        r#"{"choices":[{"delta":{"role":"assistant"}}]}"#,
        r#"{"choices":[{"delta":{"content":""}}]}"#,
        r#"{"choices":[{"delta":{"content":null}}]}"#,
        r#"{"choices":[{"delta":{"content":"a","content":"b"}}]}"#,
        r#"{"choices":[{"delta":{"content":"a","reasoning_content":"b"}}]}"#,
        r#"{"choices":[{"index":1,"delta":{"content":"wrong"}}]}"#,
        r#"{"choices":[{"delta":{"content":"a"}},{"delta":{"content":"b"}}]}"#,
        r#"{"model":"gpt-4o-fake","choices":[{"delta":{"content":"no"}}]}"#,
        STOP_CHUNK,
    ] {
        let mut parser = meter(true);
        parser.feed(&sse(&[event, "[DONE]"], "\n\n")).unwrap();
        assert_eq!(parser.generated_usage(), None, "{event}");
    }
    let mut parser = meter(true);
    parser
        .feed(format!("data: {CONTENT_CHUNK}\n").as_bytes())
        .unwrap();
    assert_eq!(parser.generated_usage(), None);
}

#[test]
fn generated_usage_never_replaces_actual_or_invalid_upstream_billing() {
    let mut parser = meter(true);
    parser.feed(&sse(&[CONTENT_CHUNK], "\n\n")).unwrap();
    assert!(parser.generated_usage().is_some());
    for event in [
        r#"{"usage":{"prompt_tokens":1}}"#,
        r#"{"error":"failed"}"#,
        r#"{"service_tier":"priority"}"#,
        "malformed",
    ] {
        let mut broken = parser.clone();
        assert!(broken.feed(&sse(&[event, "[DONE]"], "\n\n")).is_err());
        assert_eq!(broken.generated_usage(), None);
        assert!(broken.finish().is_err());
    }
    parser.feed(&usage_and_done_for_estimate()).unwrap();
    assert_eq!(parser.generated_usage(), None);
    assert_eq!(parser.finish(), Ok(EXPECTED));
}

fn usage_and_done_for_estimate() -> Vec<u8> {
    sse(&[&usage_chunk(USAGE), "[DONE]"], "\n\n")
}

#[test]
fn generated_usage_rejects_unknown_models_tools_or_over_limit_text() {
    for (model, tools, max, text) in [
        ("gpt-4o-fake", Value::Null, 100, "ok".to_owned()),
        ("gpt-4o", json!([{"type":"function"}]), 100, "ok".to_owned()),
        ("gpt-4o", Value::Null, 1, "Hello world".to_owned()),
        ("gpt-4o", Value::Null, 100, "a".repeat(262_145)),
    ] {
        let adapter = OpenAiChat::new([ModelLimit {
            model: routing::model(model),
            max_output_tokens: max,
        }])
        .unwrap();
        let req = json!({"model":model, "tools":tools, "messages":[{"role":"user","content":"Hello"}],"stream":true});
        let mut parser = adapter.prepare(req.to_string().as_bytes()).unwrap().meter;
        let chunk = json!({"choices":[{"delta":{"content":text}}]});
        parser.feed(&sse(&[&chunk.to_string()], "\n\n")).unwrap();
        assert_eq!(parser.generated_usage(), None);
        parser.feed(&usage_and_done_for_estimate()).unwrap();
        assert_eq!(parser.finish(), Ok(EXPECTED));
    }
}

#[test]
fn generated_whole_response_needs_complete_text_and_missing_usage() {
    let mut parser = meter(false);
    parser
        .feed(br#"{"choices":[{"message":{"content":"Hello "#)
        .unwrap();
    assert_eq!(parser.generated_usage(), None);
    parser.feed(br#"world"}}]}"#).unwrap();
    assert_eq!(parser.generated_usage(), Some(usage::tokens(1, 0, 2)));
    let mut parser = meter(false);
    parser
        .feed(completion(USAGE).to_string().as_bytes())
        .unwrap();
    assert_eq!(parser.generated_usage(), None);
}
