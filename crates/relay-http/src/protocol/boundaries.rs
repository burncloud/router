use super::*;
use crate::{UpstreamKey, UpstreamUrl};

fn endpoint(url: &str) -> ChannelEndpoint {
    ChannelEndpoint::new(
        UpstreamUrl::parse(url).unwrap(),
        UpstreamKey::new("worker-fixture").unwrap(),
    )
}

#[test]
fn worker_listing_is_limited_to_the_configured_local_chat_endpoint() {
    let url = "http://127.0.0.1:3000/v1/chat/completions";
    let worker = endpoint(url);
    assert_eq!(worker.local_worker_uri("m").unwrap().to_string(), url);
    assert!(worker.local_worker_uri("").is_none());
    assert!(endpoint(url)
        .with_usage_lookup()
        .unwrap()
        .local_worker_uri("m")
        .is_none());
    assert!(endpoint(url)
        .with_text_protocol("compatible", &[("m".into(), "alias".into())].into())
        .unwrap()
        .local_worker_uri("m")
        .is_none());
    for bad in [
        "https://127.0.0.1:3000/v1/chat/completions",
        "http://localhost:3000/v1/chat/completions",
        "http://127.0.0.1/v1/chat/completions",
        "http://127.0.0.1:3000/v1/chat/completions?q=1",
        "http://127.0.0.1:3000/v1/models",
    ] {
        assert!(endpoint(bad).local_worker_uri("m").is_none(), "{bad}");
    }
}

#[test]
fn raw_and_normalized_sizes_use_an_inclusive_total_limit() {
    assert_eq!(MAX_BODY, 16_777_216);
    for prior in [0, 7, 16_777_216] {
        let room = 16_777_216 - prior;
        assert!(check_body_size(prior, room).is_ok());
        for added in [room + 1, room + 2, usize::MAX] {
            assert!(matches!(
                check_body_size(prior, added),
                Err(StreamError::Protocol)
            ));
        }
    }
}

#[test]
fn request_limit_includes_json_whitespace() {
    let ep = endpoint("http://127.0.0.1:5000/v1")
        .with_text_protocol("compatible", &[("m".into(), "alias".into())].into())
        .unwrap();
    let plan = ep.protocol.unwrap();
    let mut bytes=br#"{"model":"alias","service_tier":"default","messages":[{"role":"user","content":"hi"}],"max_tokens":4}"#.to_vec();
    for n in [65_536, 65_537, 65_538] {
        bytes.resize(n, b' ');
        assert_eq!(
            plan.prepare(&ModelId::new("m".into()), &bytes, false)
                .is_some(),
            n == 65_536
        );
    }
}

#[tokio::test]
async fn withheld_output_is_never_delivered_and_retains_eof_state() {
    for consumed in [false, true] {
        let mut body = rejected().body;
        if consumed {
            body.conversion = Conversion::Complete;
        }
        body.withhold_unconfirmed();
        assert!(body.protocol_failed());
        assert_eq!(body.consumed_protocol_body(), consumed);
        assert!(body.next_chunk().await.is_none());
    }
}
