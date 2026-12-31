use super::*;
use crate::{ChannelEndpoint, UpstreamKey, UpstreamUrl};
use http::HeaderValue;
use http_body_util::BodyExt;
use kernel::model::ModelId;

fn decoder(d: Dialect) -> Decoder {
    let raw = br#"{"model":"public","messages":[{"role":"user","content":"Hi"}],"max_tokens":4}"#;
    Decoder::new(Plan::Vendor(
        Prepared::new(d, "public", "pinned", 4, raw).unwrap(),
    ))
}

fn chat(content: &str, reason: &Value) -> Value {
    json!({"id":"c1","object":"chat.completion.chunk","model":"pinned",
      "choices":[{"index":0,"delta":{"content":content},"finish_reason":reason}]})
}

fn reading(input: u64, cache: u64, output: u64) -> Value {
    json!({"prompt_tokens":input,"prompt_tokens_details":{"cached_tokens":cache},
      "completion_tokens":output,"total_tokens":input+output})
}

fn record(v: &Value) -> String {
    format!("data: {v}\r\n\r\n")
}

fn terminal() -> String {
    let mut v = chat("", &Value::Null);
    v["choices"] = json!([]);
    v["usage"] = reading(5, 2, 4);
    record(&v) + "data: [DONE]\r\n\r\n"
}

fn finishable() -> Decoder {
    let mut d = decoder(Dialect::Compatible);
    d.feed(record(&chat("ok", &json!("stop"))).as_bytes())
        .unwrap();
    assert_eq!(d.feed(terminal().as_bytes()).unwrap(), [] as [u8; 0]);
    d
}

#[test]
fn stream_withholds_final_reading_until_eof_even_when_split_inside_utf8() {
    let mut d = decoder(Dialect::Compatible);
    let text = "a:\"\\云";
    let message = record(&chat(text, &json!("length")));
    let wire = format!(": heartbeat\r\n{message}{}", terminal());
    let mut out = Vec::new();
    for b in wire.bytes() {
        out.extend(d.feed(&[b]).unwrap());
    }
    assert_eq!(d.received, wire.len());
    assert_eq!(d.sent, out.len());
    assert_eq!(d.state.text, text);
    let frame = std::str::from_utf8(&out).unwrap().trim();
    let raw = frame.strip_prefix("data: ").unwrap();
    let v = strict(raw.as_bytes()).unwrap();
    assert_eq!(v["choices"][0]["delta"]["content"], text);
    assert!(v["usage"].is_null());
    assert_eq!(v["model"], "public");
    let end = String::from_utf8(d.finish().unwrap()).unwrap();
    let events: Vec<_> = end.trim().split("\n\n").collect();
    assert_eq!(events.len(), 3);
    assert!(events[0].contains(r#""finish_reason":"length""#));
    assert!(events[1].contains(r#""total_tokens":9"#));
    assert_eq!(events[2], "data: [DONE]");
}

#[test]
fn rejects_incomplete_or_multiple_fields_and_ambiguous_termination() {
    assert!(strict(br#"{"a":{"b":0,"b":1}}"#).is_none());
    assert!(strict(br#"["abc"]"#).is_none());
    assert!(strict(br#"{"a":[{"b":"x:y"}]}"#).is_some());
    let duplicate = ["data: {}\ndata: {}\n", "event: a\nevent: b\n"];
    let broken = ["event: a\n\n", "unknown\n", "data: [DONE]\n\n"];
    let ping = "event: ping\ndata: {\"type\":\"ping\"}\n\n";
    for bad in duplicate.into_iter().chain(broken).chain([ping]) {
        let mut dec = decoder(Dialect::Compatible);
        assert!(dec.feed(bad.as_bytes()).is_none(), "{bad}");
    }
    for pending in [": pending", "data: {}\n", "event: ping\n"] {
        let mut d = finishable();
        d.feed(pending.as_bytes()).unwrap();
        assert!(d.finish().is_none());
    }
    assert!(finishable().feed(b"data: [DONE]\n\n").is_none());
    let mut d = decoder(Dialect::Compatible);
    let mut v = chat("ok", &json!("stop"));
    v["usage"] = reading(5, 1, 2);
    d.feed(record(&v).as_bytes()).unwrap();
    assert!(d.decode(b"[DONE]", Some("event")).is_none());
    assert!(d.finish().is_none());
    for dialect in [Dialect::Gemini, Dialect::Claude] {
        let mut dec = decoder(dialect);
        dec.state.usage = Some(json!({}));
        assert!(dec.decode(b"[DONE]", None).is_none());
    }
}

#[test]
fn cumulative_byte_budgets_include_terminal_frames() {
    let mut d = decoder(Dialect::Compatible);
    d.received = MAX_BODY - 2;
    assert!(d.feed(b":\n").is_some());
    assert_eq!(d.received, MAX_BODY);
    assert!(d.feed(b"xx").is_none());
    let wire = record(&chat("x", &Value::Null));
    let mut probe = decoder(Dialect::Compatible);
    let size = probe.feed(wire.as_bytes()).unwrap().len();
    for (room, accept) in [(size, true), (size - 1, false), (size - 2, false)] {
        let mut dec = decoder(Dialect::Compatible);
        dec.sent = MAX_BODY - room;
        assert_eq!(dec.feed(wire.as_bytes()).is_some(), accept);
    }
    let size = finishable().finish().unwrap().len();
    for (room, accept) in [(size, true), (size - 1, false), (size + 1, true)] {
        let mut dec = finishable();
        dec.sent = MAX_BODY - room;
        assert_eq!(dec.finish().is_some(), accept);
    }
}

#[test]
fn binds_one_stable_id_and_model_to_each_completion() {
    let mut s = State::default();
    for bad in ["", "a\nb", &"a".repeat(257), &"a".repeat(258)] {
        assert!(s.pin(&json!(bad), &json!("m"), "m").is_none());
    }
    assert!(s.pin(&json!("id"), &json!("other"), "m").is_none());
    let id = json!("a".repeat(256));
    s.pin(&id, &json!("m"), "m").unwrap();
    assert!(s.pin(&json!("other"), &json!("m"), "m").is_none());
}

#[test]
fn enforces_chat_shape_role_and_finish_order() {
    let base = chat("ok", &Value::Null);
    let format = Dialect::Compatible;
    let invalid = |v: &Value| State::default().chat(v, "pinned", format).is_none();
    for (ptr, value) in [
        ("/object", json!("chat.completion")),
        ("/choices/0/index", json!(1)),
        ("/choices/0/delta", json!({"role":"user"})),
        ("/choices/0/delta", json!({"reasoning_content":"x"})),
        ("/choices/0/finish_reason", json!("other")),
        ("/choices", json!([])),
    ] {
        let mut v = base.clone();
        *v.pointer_mut(ptr).unwrap() = value;
        assert!(invalid(&v), "{v}");
    }
    let mut v = base.clone();
    v["usage"] = reading(4, 1, 1);
    assert!(invalid(&v));
    v["choices"] = json!([]);
    assert!(invalid(&v));
    let mut s = State::default();
    let mut last = chat("ok", &json!("stop"));
    last["choices"][0]["delta"]["role"] = json!("assistant");
    s.chat(&last, "pinned", Dialect::QwenChat).unwrap();
    assert_eq!(s.reason, Some("stop"));
    assert!(s.chat(&base, "pinned", Dialect::QwenChat).is_none());
    s.chat(&v, "pinned", Dialect::QwenChat).unwrap();
    assert!(s.chat(&v, "pinned", Dialect::QwenChat).is_none());
}

#[test]
fn normalizes_exact_cache_output_and_reasoning_limits() {
    let d = decoder(Dialect::GlmChat);
    let mut s = State::default();
    assert!(s.normalize(&d.plan, reading(3, 1, 2)).is_none());
    s.text = "answer".into();
    for (input, cache, output, ok) in [
        (1, 1, 4, true),
        (4, 2, 1, true),
        (0, 0, 1, false),
        (3, 4, 1, false),
        (3, 3, 0, false),
        (3, 1, 5, false),
        (1_u64 << 63, 0, 2, false),
    ] {
        let result = s.normalize(&d.plan, reading(input, cache, output));
        assert_eq!(result.is_some(), ok);
        if let Some(v) = result {
            assert_eq!(v["prompt_tokens_details"]["cached_tokens"], cache);
        }
    }
    let mut broken = reading(3, 1, 2);
    broken["total_tokens"] = json!(6);
    assert!(s.normalize(&d.plan, broken).is_none());
    let deep = decoder(Dialect::DeepSeek);
    let mut v = chat("ok", &Value::Null);
    v["choices"][0]["delta"]["reasoning_content"] = json!("step");
    s.chat(&v, "pinned", Dialect::DeepSeek).unwrap();
    assert!(s.reasoning);
    v["choices"][0]["delta"]["reasoning_content"] = json!("");
    s.chat(&v, "pinned", Dialect::DeepSeek).unwrap();
    assert!(s.reasoning);
    let mut usage = json!({"prompt_tokens":7,"completion_tokens":3,"total_tokens":10,
        "prompt_cache_hit_tokens":2,"prompt_cache_miss_tokens":5});
    for (reasoning, ok) in [(0, false), (1, true), (3, true), (4, false)] {
        usage["completion_tokens_details"] = json!({"reasoning_tokens":reasoning});
        assert_eq!(s.normalize(&deep.plan, usage.clone()).is_some(), ok);
    }
    usage["completion_tokens_details"] = json!({"reasoning_tokens":1});
    usage["prompt_cache_miss_tokens"] = json!(4);
    assert!(s.normalize(&deep.plan, usage).is_none());
}

#[test]
fn gemini_requires_one_model_candidate_and_a_balanced_final_count() {
    let mut v = json!({"responseId":"g","modelVersion":"pinned",
        "candidates":[{"index":0,"content":{"role":"model","parts":[{"text":"a"},{"text":"b"}]}}],
        "usageMetadata":{"promptTokenCount":3,"candidatesTokenCount":2,
        "cachedContentTokenCount":1,"totalTokenCount":5,"thoughtsTokenCount":0}});
    assert!(State::default().gemini(&v, "pinned").is_none());
    for (reason, expected) in [("STOP", "stop"), ("MAX_TOKENS", "length")] {
        v["candidates"][0]["finishReason"] = json!(reason);
        let mut dec = decoder(Dialect::Gemini);
        let delta = dec.decode(v.to_string().as_bytes(), None).unwrap();
        assert_eq!(delta, json!({"content":"ab"}));
        assert_eq!(dec.state.reason, Some(expected));
        assert!(dec.finish().is_some());
    }
    for (ptr, value) in [
        ("/candidates/0/index", json!(1)),
        ("/candidates/0/content/role", json!("user")),
        ("/usageMetadata/totalTokenCount", json!(6)),
        ("/usageMetadata/thoughtsTokenCount", json!(1)),
    ] {
        let mut bad = v.clone();
        *bad.pointer_mut(ptr).unwrap() = value;
        let mut dec = decoder(Dialect::Gemini);
        let outcome = dec
            .decode(bad.to_string().as_bytes(), None)
            .and_then(|_| dec.finish());
        assert!(outcome.is_none(), "{ptr}");
    }
}

fn start() -> Value {
    json!({"type":"message_start","message":{"id":"c","model":"pinned","role":"assistant","type":"message",
    "content":[],"stop_reason":null,"usage":{"input_tokens":3,"cache_read_input_tokens":2,"cache_creation_input_tokens":0,"output_tokens":1}}})
}

fn claude() -> State {
    let mut s = State::default();
    let role = s.claude(&start(), "pinned");
    assert_eq!(role, Some(json!({"role":"assistant"})));
    s
}

fn stop(reason: &str) -> Value {
    json!({"type":"message_delta","delta":{"stop_reason":reason},"usage":{"output_tokens":2}})
}

#[test]
fn claude_checks_typed_events_and_monotonic_usage() {
    let ping = br#"{"type":"ping"}"#;
    let mut dec = decoder(Dialect::Claude);
    assert_eq!(dec.decode(ping, Some("ping")), Some(Value::Null));
    assert!(dec.decode(ping, Some("message_start")).is_none());
    for (ptr, value) in [
        ("/type", json!("invalid")),
        ("/message/role", json!("user")),
        ("/message/type", json!("other")),
        ("/message/content", json!(["x"])),
        ("/message/stop_reason", json!("end_turn")),
    ] {
        let mut bad = start();
        *bad.pointer_mut(ptr).unwrap() = value;
        assert!(State::default().claude(&bad, "pinned").is_none(), "{ptr}");
    }
    for (out, ok) in [(0, false), (1, true), (2, true)] {
        let value = claude().claude_usage(&json!({"output_tokens":out}));
        assert_eq!(value, ok.then_some((5, 2, out)));
    }
    let mut s = claude();
    s.start.as_mut().unwrap()["cache_creation_input_tokens"] = json!(1);
    assert!(s.claude_usage(&json!({"output_tokens":2})).is_none());
}

#[test]
fn claude_text_blocks_require_ordered_boundaries_and_a_legal_stop() {
    let mut s = claude();
    let mut open = json!({"type":"content_block_start","index":0,"content_block":{"type":"text","text":"bad"}});
    let close = json!({"type":"content_block_stop","index":0});
    let end = json!({"type":"message_stop"});
    assert!(s.claude(&close, "pinned").is_none());
    assert!(s.claude(&end, "pinned").is_none());
    assert!(s.claude(&open, "pinned").is_none());
    open["content_block"]["text"] = json!("");
    s.claude(&open, "pinned").unwrap();
    assert!(s.claude(&stop("max_tokens"), "pinned").is_none());
    let mut event =
        json!({"type":"content_block_delta","index":0,"delta":{"type":"bad","text":"one"}});
    assert!(s.claude(&event, "pinned").is_none());
    event["delta"]["type"] = json!("text_delta");
    assert_eq!(s.claude(&event, "pinned"), Some(json!({"content":"one"})));
    s.claude(&close, "pinned").unwrap();
    assert_eq!(s.index, 1);
    assert!(s.claude(&open, "pinned").is_none());
    assert!(s.claude(&stop("tool_use"), "pinned").is_none());
    s.claude(&stop("end_turn"), "pinned").unwrap();
    assert_eq!(s.reason, Some("stop"));
    assert!(s.claude(&open, "pinned").is_none());
    s.claude(&end, "pinned").unwrap();
    assert!(s.done);
    let mut limited = claude();
    limited.claude(&stop("max_tokens"), "pinned").unwrap();
    assert_eq!(limited.reason, Some("length"));
}

#[test]
fn claude_tools_require_identifiers_complete_json_and_a_matching_stop_reason() {
    let mut s = claude();
    let mut open = json!({"type":"content_block_start","index":0,
      "content_block":{"type":"tool_use","input":{},"id":"abc","name":"tool"}});
    let invalid = json!({"input":{"a":1},"id":"","name":""});
    for (key, val) in invalid.as_object().unwrap() {
        let mut bad = open.clone();
        bad["content_block"][key].clone_from(val);
        assert!(s.claude(&bad, "pinned").is_none());
    }
    for index in 0..2 {
        open["index"] = json!(index);
        let first = s.claude(&open, "pinned").unwrap();
        assert_eq!(first["tool_calls"][0]["index"], index);
        let mut delta = json!({"type":"content_block_delta","index":index,
            "delta":{"type":"text_delta","partial_json":"{}"}});
        assert!(s.claude(&delta, "pinned").is_none());
        delta["delta"]["type"] = json!("input_json_delta");
        let args = s.claude(&delta, "pinned").unwrap();
        assert_eq!(args["tool_calls"][0]["index"], index);
        let close = json!({"type":"content_block_stop","index":index});
        s.claude(&close, "pinned").unwrap();
    }
    assert!(s.claude(&stop("end_turn"), "pinned").is_none());
    s.claude(&stop("tool_use"), "pinned").unwrap();
    assert_eq!(s.reason, Some("tool_calls"));
    let plan = decoder(Dialect::Claude).plan;
    let usage = s.normalize(&plan, s.usage.clone().unwrap()).unwrap();
    assert_eq!(usage["prompt_tokens"], 5);
    assert_eq!(usage["completion_tokens"], 2);
}

#[tokio::test]
async fn opt_in_is_explicit_and_each_dialect_selects_its_own_wire_format() {
    let body = |usage| {
        json!({"model":"pinned","messages":[{"role":"user","content":"test"}],
      "service_tier":"default","stream":true,"stream_options":{"include_usage":usage},"max_tokens":4}).to_string()
    };
    let model = ModelId::new("public".into());
    let endpoint = UpstreamUrl::parse("https://example.org/v1").unwrap();
    let map = [("public".into(), "pinned".into())].into();
    let formats = ["gemini-sse-v1", "claude-sse-v1", "compatible-sse-v1"];
    for name in formats.into_iter().chain(["compatible"]) {
        let key = UpstreamKey::new("fixture").unwrap();
        let endpoint = ChannelEndpoint::new(endpoint.clone(), key);
        let ep = endpoint.with_text_protocol(name, &map).unwrap();
        let p = ep.protocol.as_ref().unwrap();
        let prepare = |usage| p.prepare(&model, body(usage).as_bytes(), true);
        assert!(prepare(false).is_none());
        let plan = prepare(true);
        if name == "compatible" {
            assert!(plan.is_none());
            continue;
        }
        let auth = HeaderValue::from_static("Bearer fixture");
        let req = super::super::request_for(&ep, &plan.unwrap(), auth, true).unwrap();
        assert_eq!(req.headers()["accept"], "text/event-stream");
        let gemini = name.starts_with("gemini");
        if gemini {
            let path = req.uri().path_and_query().unwrap().as_str();
            assert_eq!(path, "/v1/models/pinned:streamGenerateContent?alt=sse");
        }
        let bytes = req.into_body().collect().await.unwrap().to_bytes();
        let v = strict(&bytes).unwrap();
        if !gemini {
            assert_eq!(v["stream"], true);
            let options = v.get("stream_options").is_some();
            assert_eq!(options, name.starts_with("compatible"));
        }
    }
}

fn local() -> Decoder {
    Decoder::new(Plan::Local {
        public: "public".into(),
        alias: "pinned".into(),
    })
}

#[test]
fn local_json_validates_before_renaming_and_preserves_usage() {
    let valid = json!({"id":"a1", "model":"pinned", "object":"chat.completion",
        "choices":[{"index":0, "message":{"role":"assistant","content":"56"}, "finish_reason":"length"}],
        "usage":{"prompt_tokens":3,"completion_tokens":2,"total_tokens":5,
                 "prompt_tokens_details":{"cached_tokens":0},"completion_tokens_details":{}}});
    let parse = |v: &Value| local_json(v.to_string().as_bytes(), "public", "pinned");
    let normalized = strict(&parse(&valid).unwrap()).unwrap();
    assert_eq!(normalized["model"], "public");
    assert_eq!(normalized["choices"], valid["choices"]);
    assert_eq!(normalized["usage"], valid["usage"]);
    let mut absent = valid.clone();
    absent.as_object_mut().unwrap().remove("usage");
    assert!(strict(&parse(&absent).unwrap())
        .unwrap()
        .get("usage")
        .is_none());
    for (field, bad) in [
        ("/id", json!("")),
        ("/model", json!("public")),
        ("/model", Value::Null),
        ("/object", json!("chat.completion.chunk")),
        ("/choices/0/index", json!(1)),
        ("/choices/0/message/role", json!("user")),
        ("/choices/0/message/content", json!("　 ")),
        ("/choices/0/finish_reason", Value::Null),
        ("/choices/0/finish_reason", json!("tool_calls")),
        ("/choices", json!([])),
        (
            "/usage/completion_tokens_details",
            json!({"reasoning_tokens":1}),
        ),
    ] {
        let mut damaged = valid.clone();
        *damaged.pointer_mut(field).unwrap() = bad;
        assert!(parse(&damaged).is_none(), "{damaged}");
    }
    let duplicate = valid
        .to_string()
        .replace(r#""model":"pinned""#, r#""model":"other","model":"pinned""#);
    assert!(local_json(duplicate.as_bytes(), "public", "pinned").is_none());
    let mut damaged = valid;
    damaged["error"] = json!({"message":"failed"});
    assert!(parse(&damaged).is_none());
}

#[test]
fn local_stream_requires_consistent_alias_text_reason_and_done() {
    let delta = record(&chat("中文 56", &Value::Null));
    let end = record(&chat("", &json!("stop")));
    let mut usage = chat("", &Value::Null);
    usage["choices"] = json!([]);
    usage["usage"] = reading(4, 0, 2);
    usage["usage"]["completion_tokens_details"] = json!({});
    let meter = record(&usage);
    let done = "data: [DONE]\r\n\r\n";
    let valid = format!("{delta}{end}{meter}{done}");
    let mut dec = local();
    let mut out = Vec::new();
    for b in valid.bytes() {
        out.extend(dec.feed(&[b]).unwrap());
    }
    let first = String::from_utf8(out).unwrap();
    assert!(first.contains("中文 56"));
    assert!(!first.contains("stop") && !first.contains("total_tokens") && !first.contains("DONE"));
    let tail = String::from_utf8(dec.finish().unwrap()).unwrap();
    assert!(tail.contains(r#""finish_reason":"stop""#));
    assert!(tail.contains(r#""completion_tokens_details":{}"#));
    assert!(tail.ends_with("data: [DONE]\n\n"));
    for text in [&first, &tail] {
        assert!(text.contains(r#""model":"public""#));
        assert!(!text.contains("pinned"));
    }
    for bad in [
        valid.replace("中文 56", "  "),
        valid.replace("stop", "error"),
        valid.replace("pinned", "wrong"),
        valid.replace(&meter, &meter.replace("pinned", "public")),
        valid.replace(&end, &end.replace("c1", "c2")),
        valid.replace(&end, ""),
        valid.replace(done, ""),
        format!("{valid}{delta}"),
        format!("{valid}{done}"),
        valid.replace(
            r#""completion_tokens_details":{}"#,
            r#""completion_tokens_details":{"reasoning_tokens":1}"#,
        ),
    ] {
        let mut parser = local();
        assert!(
            parser.feed(bad.as_bytes()).is_none() || parser.finish().is_none(),
            "{bad}"
        );
    }
    let mut pending = local();
    pending.feed(valid.replace(&meter, "").as_bytes()).unwrap();
    let tail = String::from_utf8(pending.finish().unwrap()).unwrap();
    assert!(!tail.contains("total_tokens") && tail.ends_with("data: [DONE]\n\n"));
}
