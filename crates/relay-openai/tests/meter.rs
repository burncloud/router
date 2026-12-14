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

fn assert_stream_err(
    events: &[&str],
    feed_err: MeterError,
    ended: bool,
    finish: Result<TokenUsage, MeterError>,
) {
    let mut m = meter(true);
    assert_eq!(m.feed(&sse(events, "\n\n")), Err(feed_err));
    assert_eq!(m.ended(), ended);
    assert_eq!(m.generated_usage(), None);
    assert_eq!(m.finish(), finish);
}

#[test]
fn data_after_done_keeps_prior_usage_and_errors_without_usage() {
    let u = usage_chunk(USAGE);
    let da = MeterError::DataAfterDone;
    assert_stream_err(&[&u, "[DONE]", CONTENT_CHUNK], da, true, Ok(EXPECTED));
    assert_stream_err(&[CONTENT_CHUNK, "[DONE]", CONTENT_CHUNK], da, true, Err(da));
}

#[test]
fn bad_event_before_usage_errors_but_done_is_still_tracked() {
    let u = usage_chunk(USAGE);
    let mut m = meter(true);
    let ie = MeterError::InvalidEvent;
    assert_eq!(m.feed(&sse(&["{not json", &u, "[DONE]"], "\n\n")), Err(ie));
    assert_eq!(m.feed(b""), Err(ie));
    assert!(m.ended());
    assert_eq!(m.generated_usage(), None);
    assert_eq!(m.finish(), Err(ie));
}

#[test]
fn valid_usage_survives_later_invalid_event_but_not_untrusted_errors() {
    use MeterError as E;
    let (u, c, bad, done) = (usage_chunk(USAGE), CONTENT_CHUNK, "{not json", "[DONE]");
    let tier = r#"{"service_tier":"priority","choices":[]}"#;
    let err = r#"{"error":{"message":"overloaded"}}"#;
    let (ie, da, du) = (E::InvalidEvent, E::DataAfterDone, E::DuplicateUsage);
    let (ue, us) = (E::UpstreamError, E::UnsupportedServiceTier);
    let bd = format!(r#"{{"choices":[{{"index":0,"delta":{{"content":123}}}}],"usage":{USAGE}}}"#);
    let bn = r#"{"choices":[{"index":0,"delta":{"content":123}}],"usage":null}"#;
    assert_stream_err(&[c, &u, bad, c, done], ie, true, Ok(EXPECTED));
    assert_stream_err(&[c, &u, bn, done], ie, true, Ok(EXPECTED));
    assert_stream_err(&[&u, done, &u], da, true, Ok(EXPECTED));
    assert_stream_err(&[c, &u, &bd, done], du, true, Err(du));
    assert_stream_err(&[c, &u, bad, &bd, done], ie, true, Err(du));
    assert_stream_err(&[c, &u, tier, done], us, true, Err(us));
    assert_stream_err(&[c, &u, err], ue, false, Err(ue));
    assert_stream_err(&[c, &u, bad, &u, done], ie, true, Err(du));
    assert_stream_err(&[c, &u, bad, err, done], ie, true, Err(ue));
    assert_stream_err(&[c, &u, bad, tier, done], ie, true, Err(us));
}

#[test]
fn stream_generated_usage_is_none_after_mid_output_parse_error() {
    use MeterError as E;
    let (c, bad, done) = (CONTENT_CHUNK, "{not json", "[DONE]");
    let err = r#"{"error":{"message":"overloaded"}}"#;
    let tier = r#"{"service_tier":"priority","choices":[]}"#;
    let (ie, ue, us) = (E::InvalidEvent, E::UpstreamError, E::UnsupportedServiceTier);
    assert_stream_err(&[c, bad, c, done], ie, true, Err(ie));
    assert_stream_err(&[c, bad], ie, false, Err(ie));
    assert_stream_err(&[c, err], ue, false, Err(ue));
    assert_stream_err(&[c, tier], us, false, Err(us));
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
    let lim = ModelLimit {
        model: ModelId(model.into()),
        max_output_tokens: 100,
    };
    let mut payload = body.clone();
    (payload["model"], payload["stream"]) = (json!(model), json!(streaming));
    let chat = OpenAiChat::new([lim]).unwrap();
    chat.prepare(payload.to_string().as_bytes()).unwrap().meter
}

fn sum_bpe(b: &tiktoken_rs::CoreBPE, xs: &[&str]) -> u64 {
    xs.iter().map(|s| b.count_ordinary(s) as u64).sum()
}

fn est(i: u64, o: u64) -> TokenUsage {
    TokenUsage {
        input_tokens: i,
        cached_input_tokens: 0,
        output_tokens: o,
    }
}

#[test]
fn stream_generated_usage_counts_o200k_and_cl100k_and_zero_cached() {
    let cjk = "你好世界，今天天气真不错";
    let o = tiktoken_rs::o200k_base_singleton();
    let c = tiktoken_rs::cl100k_base_singleton();
    assert_ne!(o.count_ordinary(cjk), c.count_ordinary(cjk));
    let tools = json!([{"type":"function","function":{"name":"lookup"}}]);
    let request = json!({"messages":[{"role":"system","name":"sys","content":[{"type":"text","text":cjk},{"type":"refusal","refusal":"no"}]},{"role":"assistant","content":null,"refusal":"nope","tool_calls":[{"id":"c1","type":"function","function":{"name":"lookup","arguments":"{\"q\":1}"}}]},{"role":"user","content":"Hello, world!"}],"tools":tools});
    let tj = tools.to_string();
    let in1 = ["system", "sys", cjk, "no", "assistant", "nope"];
    let in2 = ["c1", "function", "lookup", "{\"q\":1}"];
    let in3 = ["user", "Hello, world!", &tj];
    let outs = [cjk, "sorry", "step one", "get_weather", "{\"c\":\"BJ\"}"];
    let wire = sse(
        &[
            r#"{"choices":[{"index":0,"delta":{"role":"assistant","content":""}}]}"#,
            r#"{"choices":[{"index":0,"delta":{"content":"你好"}}]}"#,
            r#"{"choices":[{"index":0,"delta":{"content":"世界，今天天气真不错"}}]}"#,
            r#"{"choices":[{"index":0,"delta":{"refusal":"sorry"}}]}"#,
            r#"{"choices":[{"index":0,"delta":{"reasoning_content":"step one"}}]}"#,
            r#"{"choices":[{"index":0,"delta":{"tool_calls":[{"index":0,"function":{"name":"get_"}}]}}]}"#,
            r#"{"choices":[{"index":0,"delta":{"tool_calls":[{"index":0,"function":{"name":"weather","arguments":"{\"c\":"}}]}}]}"#,
            r#"{"choices":[{"index":0,"delta":{"tool_calls":[{"index":0,"function":{"arguments":"\"BJ\"}"}}]}}]}"#,
        ],
        "\n\n",
    );
    for (model, bpe) in [("gpt-4o-mini", o), ("gpt-4", c), ("deepseek", o)] {
        let mut m = meter_for(model, true, &request);
        assert_eq!(m.feed(&wire), Ok(()));
        let in_tok = sum_bpe(bpe, &in1) + sum_bpe(bpe, &in2) + sum_bpe(bpe, &in3) + 13;
        let got = m.generated_usage();
        assert_eq!(got, Some(est(in_tok, sum_bpe(bpe, &outs))), "{model}");
    }
}

#[test]
fn input_estimation_counts_reasoning_and_tool_call_metadata() {
    let bpe = tiktoken_rs::o200k_base_singleton();
    let (rc, id, ty) = ("step by step reasoning", "call_abc_1", "function");
    let mk = |r: Value, i: Value, t: Value, tid: Value| json!({"messages":[{"role":"assistant","content":null,"reasoning_content":r,"tool_calls":[{"id":i,"type":t,"function":{"name":"f","arguments":"{}"}}]},{"role":"tool","tool_call_id":tid,"content":"ok"},{"role":"user","content":"next"}]});
    let r_full = mk(json!(rc), json!(id), json!(ty), json!(id));
    let r_plain = mk(Value::Null, json!(9), Value::Null, Value::Null);
    let mut full = meter_for("deepseek", true, &r_full);
    let mut plain = meter_for("deepseek", true, &r_plain);
    let ev = sse(&[CONTENT_CHUNK], "\n\n");
    assert_eq!((full.feed(&ev), plain.feed(&ev)), (Ok(()), Ok(())));
    let base = plain.generated_usage().unwrap().input_tokens;
    let got = full.generated_usage().unwrap().input_tokens;
    let exp = ["assistant", "f", "{}", "tool", "ok", "user", "next"];
    assert_eq!(base, sum_bpe(bpe, &exp) + 12);
    assert_eq!(got, base + sum_bpe(bpe, &[rc, id, ty, id]));
}

#[test]
fn legacy_functions_response_format_and_message_overhead_are_counted() {
    let bpe = tiktoken_rs::o200k_base_singleton();
    let fns = json!([{"name":"get_weather","parameters":{"type":"object","properties":{"city":{"type":"string"}}}}]);
    let rf = json!({"type":"json_schema","json_schema":{"name":"reply","schema":{"type":"object","properties":{"ok":{"type":"boolean"}}}}});
    let req = json!({"messages":[{"role":"assistant","content":null,"function_call":{"name":"prev_fn","arguments":"{\"x\":1}"}},{"role":"user","name":"alice","content":"weather?"}],"functions":fns,"response_format":rf});
    let (fj, rj) = (fns.to_string(), rf.to_string());
    let in1 = ["assistant", "prev_fn", "{\"x\":1}", "user", "alice"];
    let in_tok = sum_bpe(bpe, &in1) + sum_bpe(bpe, &["weather?", &fj, &rj]) + 10;
    let out_tok = sum_bpe(bpe, &["get_weather", "{\"city\":\"BJ\"}"]);
    let expected = Some(est(in_tok, out_tok));
    let mut sm = meter_for("gpt-4o-mini", true, &req);
    let chunks = [
        r#"{"choices":[{"index":0,"delta":{"function_call":{"name":"get_"}}}]}"#,
        r#"{"choices":[{"index":0,"delta":{"function_call":{"name":"weather","arguments":"{\"city\":"}}}]}"#,
        r#"{"choices":[{"index":0,"delta":{"function_call":{"arguments":"\"BJ\"}"}}}]}"#,
    ];
    assert_eq!(sm.feed(&sse(&chunks, "\n\n")), Ok(()));
    assert_eq!(sm.generated_usage(), expected);

    let mut wm = meter_for("gpt-4o-mini", false, &req);
    let whole_fc = json!({"choices":[{"index":0,"message":{"role":"assistant","content":null,"function_call":{"name":"get_weather","arguments":"{\"city\":\"BJ\"}"}}}]});
    assert_eq!(wm.feed(whole_fc.to_string().as_bytes()), Ok(()));
    assert_eq!(wm.generated_usage(), expected);

    let no_name = json!({"messages":[{"role":"user","content":"hi"}],"response_format":null,"functions":null});
    let mut base = meter_for("gpt-4o-mini", true, &no_name);
    assert_eq!(base.feed(&sse(&[CONTENT_CHUNK], "\n\n")), Ok(()));
    let got_in = base.generated_usage().unwrap().input_tokens;
    assert_eq!(got_in, sum_bpe(bpe, &["user", "hi"]) + 6);
}

#[test]
fn stream_generated_usage_is_none_before_valid_output_increment() {
    let empty_cases: [&[&str]; 7] = [
        &[],
        &[r#"{"choices":[{"index":0,"delta":{"role":"assistant"}}]}"#],
        &[r#"{"choices":[{"index":0,"delta":{"role":"assistant","content":""}}]}"#],
        &[r#"{"choices":[{"index":0,"delta":{},"finish_reason":"stop"}]}"#],
        &[r#"{"choices":[],"usage":null}"#, "[DONE]"],
        &[r#"{"error":{"message":"overloaded"}}"#],
        &[r#"{"service_tier":"priority","choices":[{"index":0,"delta":{"content":"hi"}}]}"#],
    ];
    for events in empty_cases {
        let mut m = meter(true);
        let _ = m.feed(&sse(events, "\n\n"));
        assert_eq!(m.generated_usage(), None);
    }
    let mut full = meter(true);
    assert_eq!(full.feed(&full_stream("\n\n")), Ok(()));
    assert!(full.generated_usage().is_some());
    assert_eq!(full.finish(), Ok(EXPECTED));
}

#[test]
fn whole_generated_usage_counts_message_output_and_rejects_empty_or_invalid() {
    let request = json!({"messages": [{"role": "user", "content": "你好世界"}]});
    let bpe = tiktoken_rs::cl100k_base_singleton();
    let msg = json!({"id":"c1","object":"chat.completion","choices":[{"index":0,"finish_reason":"stop","message":{"role":"assistant","content":[{"type":"text","text":"答案是"},{"type":"refusal","refusal":"none"}],"reasoning_content":"think","tool_calls":[{"type":"function","function":{"name":"fn_a","arguments":"{}"}}]}}]});
    let mut m = meter_for("gpt-4", false, &request);
    assert_eq!(m.feed(msg.to_string().as_bytes()), Ok(()));
    let in_tok = sum_bpe(bpe, &["user", "你好世界"]) + 6;
    let out_tok = sum_bpe(bpe, &["答案是", "none", "think", "fn_a", "{}"]);
    assert_eq!(m.generated_usage(), Some(est(in_tok, out_tok)));
    assert_eq!(m.finish(), Err(MeterError::MissingUsage));

    let mut actual = meter(false);
    assert_eq!(
        actual.feed(completion(USAGE).to_string().as_bytes()),
        Ok(())
    );
    assert!(actual.generated_usage().is_some());
    assert_eq!(actual.finish(), Ok(EXPECTED));

    for bytes in [
        b"".as_slice(),
        br#"{"choices":[{"index":0,"message":{"content":"unterminated"#,
        b"[]",
        br#"{"error":{"message":"fail"}}"#,
        br#"{"service_tier":"flex","choices":[{"index":0,"message":{"content":"hi"}}]}"#,
        br#"{"choices":[]}"#,
        br#"{"choices":[{"index":0,"message":null}]}"#,
        br#"{"choices":[{"index":0,"message":{"role":"assistant","content":""}}]}"#,
        br#"{"choices":[{"index":0,"message":{"role":"assistant","content":null}}]}"#,
        br#"{"choices":[{"message":{"content":"hi"}}]}"#,
        br#"{"choices":[{"index":1,"message":{"content":"hi"}}]}"#,
        br#"{"choices":[{"index":0,"message":{"content":"a"}},{"index":1,"message":{"content":"b"}}]}"#,
        br#"{"choices":[{"index":0,"message":{"content":"a"}},{"index":0,"message":{"content":"b"}}]}"#,
    ] {
        let mut m = meter(false);
        let _ = m.feed(bytes);
        assert_eq!(m.generated_usage(), None);
    }
}

#[test]
fn malformed_output_fields_reject_generated_usage_in_stream_and_whole() {
    let ie = MeterError::InvalidEvent;
    let bad_payloads = [
        json!({"content": 12345}),
        json!({"content": [123]}),
        json!({"content": [{"text": 123}]}),
        json!({"content": [{"refusal": 123}]}),
        json!({"content": [{"type": "image", "image_url": "https://example.com/a.png"}]}),
        json!({"content": [{"type": "image", "text": "sneaky"}]}),
        json!({"content": [{"type": 123, "text": "x"}]}),
        json!({"content": [{"type": "text"}]}),
        json!({"content": [{"type": "refusal"}]}),
        json!({"content": [{}]}),
        json!({"refusal": 123}),
        json!({"reasoning_content": 123}),
        json!({"tool_calls": {}}),
        json!({"tool_calls": [123]}),
        json!({"tool_calls": [{"index": "0", "function": {"name": "f"}}]}),
        json!({"tool_calls": [{"index": 0, "function": "bad"}]}),
        json!({"tool_calls": [{"index": 0, "function": {"name": 123}}]}),
        json!({"tool_calls": [{"index": 0, "function": {"arguments": {}}}]}),
        json!({"function_call": "bad"}),
        json!({"function_call": {"name": 123}}),
        json!({"function_call": {"arguments": {}}}),
    ];
    for p in &bad_payloads {
        let bad = json!({"choices": [{"index": 0, "delta": p}]}).to_string();
        assert_stream_err(&[CONTENT_CHUNK, &bad, "[DONE]"], ie, true, Err(ie));
        let wb = json!({"choices": [{"index": 0, "message": p}]}).to_string();
        let mut wm = meter(false);
        assert_eq!(wm.feed(wb.as_bytes()), Ok(()));
        assert_eq!(wm.generated_usage(), None, "{p}");
    }
    let bad_top = [
        r#"{"choices":123}"#,
        r#"{"choices":[123]}"#,
        r#"{"choices":[{"index":0,"delta":123}]}"#,
        r#"{"choices":[{"delta":{"content":"hi"}}]}"#,
        r#"{"choices":[{"index":null,"delta":{"content":"hi"}}]}"#,
        r#"{"choices":[{"index":1,"delta":{"content":"hi"}}]}"#,
        r#"{"choices":[{"index":0,"delta":{"content":"a"}},{"index":1,"delta":{"content":"b"}}]}"#,
        r#"{"choices":[{"index":0,"delta":{"content":"a"}},{"index":0,"delta":{"content":"b"}}]}"#,
        r#"{"choices":[{"index":0,"delta":{"tool_calls":[{"function":{"name":"f"}}]}}]}"#,
        r#"{"choices":[{"index":0,"delta":{"tool_calls":[{"index":null,"function":{"name":"f"}}]}}]}"#,
    ];
    for bad in bad_top {
        assert_stream_err(&[CONTENT_CHUNK, bad, "[DONE]"], ie, true, Err(ie));
    }
    let evs = [
        CONTENT_CHUNK,
        r#"{"choices":null}"#,
        r#"{"choices":[]}"#,
        r#"{"choices":[{"index":0,"delta":null}]}"#,
        r#"{"choices":[{"index":0,"delta":{"content":null,"refusal":null,"reasoning_content":null,"function_call":null,"tool_calls":[{"index":0,"function":{"name":null,"arguments":null}}]}}]}"#,
        r#"{"choices":[{"index":0,"delta":{"function_call":{"name":null,"arguments":null}}}]}"#,
        r#"{"choices":[{"index":0,"delta":{"content":[{"text":"hi"},{"refusal":"no"}]}}]}"#,
    ];
    let mut sm = meter(true);
    assert_eq!(sm.feed(&sse(&evs, "\n\n")), Ok(()));
    assert!(sm.generated_usage().is_some());
    let nw = json!({"choices":[{"index":0,"message":{"content":[{"text":"ok"},{"refusal":"no"}],"refusal":null,"reasoning_content":null,"function_call":null,"tool_calls":[{"index":null,"function":{"name":"a","arguments":"1"}},{"function":{"name":"b","arguments":"2"}}]}}]}).to_string();
    let mut wm = meter(false);
    assert_eq!(wm.feed(nw.as_bytes()), Ok(()));
    let bpe = tiktoken_rs::o200k_base_singleton();
    let want = sum_bpe(bpe, &["ok", "no", "a", "1", "b", "2"]);
    assert_eq!(wm.generated_usage().unwrap().output_tokens, want);
}

#[test]
fn whole_generated_usage_is_none_when_usage_is_present_but_invalid() {
    use MeterError as E;
    let (pt, ct) = ("prompt_tokens_details", "completion_tokens_details");
    let re = E::ReasoningExceedsCompletion;
    let ub = E::UnsupportedBillingItem("audio_tokens");
    let cases: [(&[&str], Value, MeterError); 5] = [
        (&["prompt_tokens"], json!(-1), E::InvalidUsage),
        (&["total_tokens"], json!(21), E::InconsistentTotal),
        (&[pt, "cached_tokens"], json!(14), E::CachedExceedsPrompt),
        (&[ct, "reasoning_tokens"], json!(8), re),
        (&[pt, "audio_tokens"], json!(1), ub),
    ];
    for (path, val, err) in cases {
        let usage = usage_with(path, &val);
        let mut m = meter(false);
        assert_eq!(m.feed(completion(&usage).to_string().as_bytes()), Ok(()));
        assert_eq!((m.generated_usage(), m.finish()), (None, Err(err)));
    }
    let mut null_usage = completion(USAGE);
    null_usage["usage"] = Value::Null;
    let mut m_null = meter(false);
    assert_eq!(m_null.feed(null_usage.to_string().as_bytes()), Ok(()));
    assert!(m_null.generated_usage().is_some());
    assert_eq!(m_null.finish(), Err(E::MissingUsage));
}
