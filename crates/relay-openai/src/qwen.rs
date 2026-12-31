//! Text-only Qwen3-4B independent reference for the fixed `Q4_K_M` pilot.
mod bpe;
use billing::model::TokenUsage;
use bpe::Encoder;
use serde::Deserialize;
use serde_json::Value;
use std::sync::Arc;

const VECTORS: &str = include!("qwen/vectors.rs");

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Turn {
    role: String,
    content: String,
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Vector {
    messages: Vec<Turn>,
    answer: String,
    input_ids: Vec<u32>,
    output_ids: Vec<u32>,
}

fn prompt(encoder: &Encoder, messages: &[Turn]) -> Option<Vec<u32>> {
    if !(1..=64).contains(&messages.len()) {
        return None;
    }
    let mut ids = Vec::new();
    let mut next = "user";
    let mut budget = 16_384usize;
    for (i, turn) in messages.iter().enumerate() {
        let role = turn.role.as_str();
        if role == next {
            next = if role == "user" { "assistant" } else { "user" }
        } else if i != 0 || role != "system" {
            return None;
        }
        budget = budget.checked_sub(turn.content.len())?;
        encoder.marker("<|im_start|>", &mut ids)?;
        encoder.ordinary(&format!("{role}\n{}", turn.content), &mut ids)?;
        encoder.marker("<|im_end|>", &mut ids)?;
        encoder.ordinary("\n", &mut ids)?;
    }
    if next != "assistant" {
        return None;
    }
    encoder.marker("<|im_start|>", &mut ids)?;
    encoder.ordinary("assistant\n", &mut ids)?;
    encoder.marker("<think>", &mut ids)?;
    encoder.ordinary("\n\n", &mut ids)?;
    encoder.marker("</think>", &mut ids)?;
    encoder.ordinary("\n\n", &mut ids)?;
    Some(ids)
}
fn check(encoder: &Encoder, v: &Vector) -> Option<(usize, usize)> {
    let input = prompt(encoder, &v.messages)?;
    let mut output = Vec::new();
    encoder.ordinary(&v.answer, &mut output)?;
    if output.is_empty() || input != v.input_ids || output != v.output_ids {
        return None;
    }
    Some((input.len(), output.len()))
}
fn verify(encoder: &Encoder, raw: &str, locked: bool) -> Option<Vec<(usize, usize)>> {
    let list: Vec<Vector> = serde_json::from_str(raw).ok()?;
    if !(1..=512).contains(&list.len()) || (locked && list.len() != 8) {
        return None;
    }
    let mut counts = Vec::new();
    for v in &list {
        let (a, b) = check(encoder, v)?;
        counts.push((a, b));
    }
    Some(counts)
}

/// Verified Qwen3-4B tokenizer with the locked non-thinking text template.
#[derive(Clone)]
pub struct Qwen(Arc<Encoder>);
impl std::fmt::Debug for Qwen {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("Qwen3-4B")
    }
}
impl PartialEq for Qwen {
    fn eq(&self, other: &Self) -> bool {
        Arc::ptr_eq(&self.0, &other.0)
    }
}
impl Eq for Qwen {}
/// A sealed tokenizer profile. Only the approved pilot is exported.
pub struct Profile<'a> {
    size: usize,
    pin: [u8; 32],
    vectors: &'a str,
}
impl Profile<'_> {
    /// Reject drift in the tokenizer file, template or reference token IDs.
    #[must_use]
    pub fn load(&self, bytes: &[u8]) -> Option<Qwen> {
        let encoder = Encoder::load(bytes, self.size, self.pin)?;
        verify(&encoder, self.vectors, true)?;
        Some(Qwen(Arc::new(encoder)))
    }
}
impl Qwen {
    /// Only this file and its reference token IDs are approved.
    pub const PILOT: Profile<'static> = Profile {
        size: 11_422_654,
        pin: bpe::PIN,
        vectors: VECTORS,
    };
    /// Check a synthetic batch against the loaded tokenizer, without logging text.
    #[must_use]
    pub fn recount(&self, batch: Option<&str>) -> Option<Vec<(usize, usize)>> {
        verify(&self.0, batch.unwrap_or(VECTORS), batch.is_none())
    }
    pub(crate) fn reading(&self, messages: &Value, limit: u64) -> Option<Reading> {
        let turns: Vec<Turn> = serde_json::from_value(messages.clone()).ok()?;
        let input = u64::try_from(prompt(&self.0, &turns)?.len()).ok()?;
        if input.checked_add(limit)? > 4096 {
            return None;
        }
        Some(Reading {
            counter: self.clone(),
            input,
            answer: String::new(),
            ended: false,
            failed: false,
        })
    }
}
#[derive(Clone, PartialEq, Eq)]
pub(crate) struct Reading {
    counter: Qwen,
    pub(crate) input: u64,
    answer: String,
    ended: bool,
    failed: bool,
}
impl std::fmt::Debug for Reading {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("LocalReading(..)")
    }
}
impl Reading {
    pub(crate) fn observe(&mut self, v: &Value, stream: bool) {
        if self.append(v, stream).is_none() {
            self.failed = true;
        }
    }
    fn append(&mut self, v: &Value, stream: bool) -> Option<()> {
        if v["usage"]["completion_tokens_details"]["reasoning_tokens"]
            .as_u64()
            .unwrap_or(0)
            != 0
        {
            return None;
        }
        let choices = v["choices"].as_array()?;
        if stream && choices.is_empty() && self.ended {
            return Some(());
        }
        let [choice] = choices.as_slice() else {
            return None;
        };
        if self.ended {
            return None;
        }
        let fields = choice[if stream { "delta" } else { "message" }].as_object()?;
        if fields
            .iter()
            .any(|(key, val)| !val.is_null() && !matches!(key.as_str(), "role" | "content"))
        {
            return None;
        }
        if let Some(val) = fields.get("content").filter(|v| !v.is_null()) {
            let text = val.as_str()?;
            if self.answer.len().checked_add(text.len())? > 16_384 {
                return None;
            }
            self.answer.push_str(text);
        }
        self.ended = matches!(choice["finish_reason"].as_str(), Some("stop" | "length"));
        Some(())
    }
    pub(crate) fn matches(&self, reported: TokenUsage) -> bool {
        let mut ids = Vec::new();
        !self.failed
            && self.ended
            && !self.answer.is_empty()
            && self.counter.0.ordinary(&self.answer, &mut ids).is_some()
            && reported == TokenUsage::new(self.input, 0, ids.len() as u64)
    }
}
#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn reference_totals() {
        let v: Vec<Vector> = serde_json::from_str(VECTORS).unwrap();
        let pairs: Vec<_> = v
            .iter()
            .map(|t| (t.input_ids.len(), t.output_ids.len()))
            .collect();
        assert_eq!(
            pairs,
            [
                (26, 6),
                (19, 1),
                (35, 2),
                (35, 4),
                (20, 3),
                (34, 9),
                (30, 4),
                (28, 3)
            ]
        );
        for item in v {
            assert_eq!(item.input_ids[0], 151_644);
            assert!(item
                .input_ids
                .ends_with(&[151_644, 77091, 198, 151_667, 271, 151_668, 271]));
            assert!(item.output_ids.iter().all(|x| *x < 151_643));
        }
    }

    use crate::{ModelLimit, OpenAiChat};
    use kernel::model::ModelId;
    use router::ports::{Adapter, UsageMeter};
    use serde_json::json;
    fn fixture() -> Qwen {
        Qwen(Arc::new(bpe::fixture()))
    }
    #[test]
    fn template_is_locked() {
        let q = fixture();
        assert_eq!(q, q.clone());
        assert_ne!(q, fixture());
        let msg = json!([{"role":"user","content":"ab"}]);
        let r = q.reading(&msg, 1).unwrap();
        assert_eq!(r.input, 26);
        let rest = 4096 - r.input;
        assert!(q.reading(&msg, rest).is_some());
        assert!(q.reading(&msg, rest + 1).is_none());
        for invalid in [
            json!([]),
            json!([{"role":"assistant","content":"a"},{"role":"user","content":"b"}]),
            json!([{"role":"assistant","content":"a"}]),
            json!([{"role":"user","content":"<think>"}]),
            json!([{"role":"system","content":"x"}]),
            json!([{"role":"user","content":"u"},{"role":"user","content":"a"}]),
            json!([{"role":"user","content":"u","reasoning_content":"x"}]),
        ] {
            assert!(q.reading(&invalid, 1).is_none());
        }
        assert!(q.recount(Some("[]")).is_none());
        assert!(q.recount(Some(VECTORS)).is_none());
        assert!(Qwen::PILOT.load(b"wrong artifact").is_none());
    }
    fn response(stream: bool, prompt: u64, completion: u64, reasoning: u64, cached: u64) -> bool {
        let id = ModelId::new("test".to_owned());
        let mut adapter = OpenAiChat::new([ModelLimit {
            model: id.clone(),
            max_output_tokens: 100,
        }])
        .unwrap();
        adapter.register_qwen("test".into(), fixture());
        let ask =
            json!({"model":"test","stream":stream,"messages":[{"role":"user","content":"ab"}]});
        let mut prepared = adapter
            .for_local_text(&id, 50)
            .prepare(&serde_json::to_vec(&ask).unwrap())
            .unwrap();
        let body: Value = serde_json::from_slice(&prepared.upstream_body).unwrap();
        assert_eq!(body["chat_template_kwargs"]["enable_thinking"], false);
        assert_eq!(prepared.limit.tokens, TokenUsage::new(26, 0, 50));
        let usage = json!({"prompt_tokens":prompt,"completion_tokens":completion,"total_tokens":prompt+completion,
            "prompt_tokens_details":{"cached_tokens":cached},"completion_tokens_details":{"reasoning_tokens":reasoning}});
        let meter = &mut prepared.meter;
        if stream {
            for frame in [
                json!({"choices":[{"delta":{"content":"a"}}]}),
                json!({"choices":[{"delta":{"content":"b"}}]}),
                json!({"choices":[{"delta":{},"finish_reason":"stop"}]}),
                json!({"choices":[],"usage":usage}),
            ] {
                for byte in format!("data: {frame}\n\n").as_bytes() {
                    meter.feed(&[*byte]).unwrap();
                }
            }
            meter.feed(b"data: [DONE]\n\n").unwrap();
        } else {
            let reply = json!({"choices":[{"message":{"content":"ab"},"finish_reason":"stop"}],"usage":usage});
            meter.feed(&serde_json::to_vec(&reply).unwrap()).unwrap();
        }
        assert_eq!(meter.generated_usage(), None);
        prepared.meter.finish().is_ok()
    }
    #[test]
    fn legitimate_total_cannot_hide_an_extra_token() {
        for stream in [false, true] {
            assert!(response(stream, 26, 1, 0, 0));
            assert!(!response(stream, 26, 2, 0, 0));
            assert!(!response(stream, 27, 1, 0, 0));
            assert!(!response(stream, 25, 1, 0, 0));
            assert!(!response(stream, 26, 1, 1, 0));
            assert!(!response(stream, 27, 1, 0, 1));
        }
    }
    #[test]
    fn reject_hidden_and_incomplete_content() {
        let q = fixture();
        let draft = || {
            q.reading(&json!([{"role":"user","content":"ab"}]), 1)
                .unwrap()
        };
        let final_chunk = json!({"choices":[{"delta":{"content":"ab"},"finish_reason":"stop"}]});
        for invalid in [
            json!({"choices":[{"delta":{"reasoning_content":"ab"}}]}),
            json!({"choices":[{"delta":{"content":"ab","tool_calls":[]}}]}),
            json!({"choices":[{"delta":{"content":false}}]}),
            json!({"choices":[]}),
            json!({"choices":[{"delta":{"content":"x".repeat(16385)}}]}),
            final_chunk.clone(),
        ] {
            let mut reading = draft();
            reading.observe(&invalid, true);
            reading.observe(&final_chunk, true);
            assert!(!reading.matches(TokenUsage::new(26, 0, 1)));
        }
        let mut reading = draft();
        reading.observe(&json!({"choices":[{"delta":{"content":"ab"}}]}), true);
        assert!(!reading.matches(TokenUsage::new(26, 0, 1)));
        assert_eq!(format!("{reading:?}"), "LocalReading(..)");
        assert_eq!(format!("{q:?}"), "Qwen3-4B");
        let mut r = draft();
        let frame = |text: &str| json!({"choices":[{"delta":{"content":text}}]});
        assert_eq!(r.append(&frame(&"x ".repeat(8192)), true), Some(()));
        assert_eq!(r.append(&frame("x"), true), None);
    }

    fn verify_profile(v: &Vector) {
        use sha2::{Digest, Sha256};
        let mut vocab: std::collections::BTreeMap<_, _> = (0..=255u8)
            .map(|x| (bpe::byte_symbol(x).unwrap().to_string(), u32::from(x)))
            .collect();
        vocab.insert("ab".into(), 256);
        let extras: Vec<_> = ["<|im_start|>", "<|im_end|>", "<think>", "</think>"]
            .into_iter()
            .zip(257..)
            .map(|(content, id)| json!({ "content":content, "id":id }))
            .collect();
        let data = serde_json::to_vec(
            &json!({"model":{"vocab":vocab,"merges":[["a","b"]]},"added_tokens":extras}),
        )
        .unwrap();
        let item = json!({"messages":[{"role":"user","content":"ab"}],"answer":"ab","input_ids":v.input_ids,"output_ids":v.output_ids});
        let batch = |n| Value::Array(vec![item.clone(); n]).to_string();
        let locked = batch(8);
        let mut p = Profile {
            size: data.len(),
            pin: Sha256::digest(&data).into(),
            vectors: &locked,
        };
        let q = p.load(&data).unwrap();
        assert_eq!(q.recount(Some(&batch(1))), Some(vec![(26, 1)]));
        assert_eq!(q.recount(Some(&batch(512))).unwrap().len(), 512);
        assert!(q.recount(Some(&batch(513))).is_none());
        assert!(verify(&q.0, &batch(7), true).is_none());
        assert!(verify(&q.0, &batch(9), true).is_none());
        p.size += 1;
        assert!(p.load(&data).is_none());
        p.size -= 1;
        p.pin[0] ^= 1;
        assert!(p.load(&data).is_none());
    }
    #[test]
    fn exact_reference_requires_every_id() {
        let e = bpe::fixture();
        let mut v = Vector {
            messages: vec![Turn {
                role: "user".into(),
                content: "ab".into(),
            }],
            answer: "ab".into(),
            input_ids: vec![
                257, 117, 115, 101, 114, 10, 256, 258, 10, 257, 97, 115, 115, 105, 115, 116, 97,
                110, 116, 10, 259, 10, 10, 260, 10, 10,
            ],
            output_ids: vec![256],
        };
        assert_eq!(check(&e, &v), Some((26, 1)));
        verify_profile(&v);
        v.input_ids[0] += 1;
        assert!(check(&e, &v).is_none());
        v.input_ids[0] -= 1;
        v.output_ids[0] -= 1;
        assert!(check(&e, &v).is_none());
        v.answer.clear();
        v.output_ids.clear();
        assert!(check(&e, &v).is_none());
        let mut arr = vec![Turn {
            role: "system".into(),
            content: "OK".into(),
        }];
        for k in 0..63 {
            let role = if k % 2 == 0 { "user" } else { "assistant" };
            arr.push(Turn {
                role: role.into(),
                content: "ab".into(),
            });
        }
        assert!(prompt(&e, &arr).is_some());
        arr.push(Turn {
            role: "assistant".into(),
            content: "ab".into(),
        });
        arr.push(Turn {
            role: "user".into(),
            content: "ab".into(),
        });
        assert!(prompt(&e, &arr).is_none());
    }
}
