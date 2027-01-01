#![forbid(unsafe_code)]

#[path = "../../../tests/routing.rs"]
pub mod routing;

use std::error::Error;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use kernel::model::ChannelId;
use relay_http::{
    ChannelEndpoint, ConfigError, HttpUpstream, ResponseBody, StreamError, Timeouts, UpstreamError,
    UpstreamKey, UpstreamUrl,
};
use router::model::NoResponse;
use router::ports::{ByteStream, Upstream};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::oneshot;
use tokio::time::timeout;

const TEST_TIMEOUT: Duration = Duration::from_secs(5);

struct CapturedRequest {
    method: String,
    target: String,
    headers: Vec<(String, String)>,
    body: Vec<u8>,
}

impl CapturedRequest {
    fn header(&self, name: &str) -> Option<&str> {
        self.headers
            .iter()
            .find(|(key, _)| key.eq_ignore_ascii_case(name))
            .map(|(_, value)| value.as_str())
    }
}

async fn read_http_request(stream: &mut TcpStream) -> CapturedRequest {
    let mut buf = Vec::new();
    let header_end = loop {
        if let Some(pos) = buf.windows(4).position(|window| window == b"\r\n\r\n") {
            break pos + 4;
        }
        let mut temp = [0_u8; 1024];
        let read = stream.read(&mut temp).await.unwrap();
        assert!(
            read > 0,
            "unexpected EOF while reading HTTP request headers"
        );
        buf.extend_from_slice(&temp[..read]);
    };

    let head = std::str::from_utf8(&buf[..header_end - 4]).unwrap();
    let mut lines = head.split("\r\n");
    let request_line = lines.next().unwrap();
    let mut parts = request_line.split(' ');
    let method = parts.next().unwrap().to_owned();
    let target = parts.next().unwrap().to_owned();
    let version = parts.next().unwrap();
    assert_eq!(version, "HTTP/1.1");

    let mut headers = Vec::new();
    let mut content_length = 0_usize;
    for line in lines {
        let (name, value) = line.split_once(':').unwrap();
        let trimmed = value.trim().to_owned();
        if name.eq_ignore_ascii_case("content-length") {
            content_length = trimmed.parse().unwrap();
        }
        headers.push((name.to_ascii_lowercase(), trimmed));
    }

    let mut body = buf[header_end..].to_vec();
    while body.len() < content_length {
        let mut temp = vec![0_u8; content_length - body.len()];
        let read = stream.read(&mut temp).await.unwrap();
        assert!(read > 0, "unexpected EOF while reading HTTP request body");
        body.extend_from_slice(&temp[..read]);
    }

    CapturedRequest {
        method,
        target,
        headers,
        body,
    }
}

async fn read_all_chunks(body: &mut ResponseBody) -> Vec<u8> {
    let mut out = Vec::new();
    while let Some(chunk) = timeout(TEST_TIMEOUT, body.next_chunk()).await.unwrap() {
        out.extend_from_slice(&chunk.unwrap());
    }
    out
}

fn format_chunk(data: &[u8]) -> Vec<u8> {
    let mut frame = format!("{:x}\r\n", data.len()).into_bytes();
    frame.extend_from_slice(data);
    frame.extend_from_slice(b"\r\n");
    frame
}

fn make_upstream_with(
    addr: std::net::SocketAddr,
    path: &str,
    secret: &str,
    timeouts: Timeouts,
) -> HttpUpstream {
    let url = UpstreamUrl::parse(&format!("http://{addr}{path}")).unwrap();
    let key = UpstreamKey::new(secret).unwrap();
    HttpUpstream::with_timeouts(url, key, timeouts)
}

fn make_upstream(addr: std::net::SocketAddr, path: &str, secret: &str) -> HttpUpstream {
    let url = UpstreamUrl::parse(&format!("http://{addr}{path}")).unwrap();
    let key = UpstreamKey::new(secret).unwrap();
    HttpUpstream::new(url, key)
}

fn ch() -> ChannelId {
    routing::channel("ch-default")
}

#[tokio::test]
async fn non_streaming_reads_full_body() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let expected_body = br#"{"id":"chatcmpl-1","choices":[{"message":{"content":"hello"}}]}"#;

    let server = tokio::spawn(async move {
        let (mut stream, _) = listener.accept().await.unwrap();
        let captured = read_http_request(&mut stream).await;
        let head = format!(
            "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\n\r\n",
            expected_body.len()
        );
        stream.write_all(head.as_bytes()).await.unwrap();
        stream.write_all(&expected_body[..20]).await.unwrap();
        stream.flush().await.unwrap();
        stream.write_all(&expected_body[20..]).await.unwrap();
        stream.flush().await.unwrap();
        captured
    });

    let upstream = make_upstream(addr, "/v1/chat/completions", "sk-non-stream-key");
    let request_body = br#"{"model":"gpt-4o","stream":false}"#.to_vec();
    let mut reply = timeout(
        TEST_TIMEOUT,
        upstream.call(&ch(), request_body.clone(), false),
    )
    .await
    .unwrap()
    .unwrap();

    assert_eq!(reply.status, 200);
    assert!(format!("{:?}", reply.body).contains("ResponseBody"));
    let actual = read_all_chunks(&mut reply.body).await;
    assert_eq!(actual, expected_body);

    let captured = timeout(TEST_TIMEOUT, server).await.unwrap().unwrap();
    assert_eq!(captured.method, "POST");
    assert_eq!(captured.target, "/v1/chat/completions");
    assert_eq!(captured.header("accept"), Some("application/json"));
    assert_eq!(captured.header("content-type"), Some("application/json"));
    assert_eq!(
        captured.header("authorization"),
        Some("Bearer sk-non-stream-key")
    );
    assert_eq!(captured.body, request_body);
}

#[tokio::test]
async fn non_streaming_empty_body_returns_none_immediately() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();

    let server = tokio::spawn(async move {
        let (mut stream, _) = listener.accept().await.unwrap();
        let _ = read_http_request(&mut stream).await;
        stream
            .write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 0\r\n\r\n")
            .await
            .unwrap();
        stream.flush().await.unwrap();
    });

    let upstream = make_upstream(addr, "/empty", "sk-empty-body");
    let mut reply = timeout(TEST_TIMEOUT, upstream.call(&ch(), Vec::new(), false))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(reply.status, 200);
    assert!(timeout(TEST_TIMEOUT, reply.body.next_chunk())
        .await
        .unwrap()
        .is_none());
    timeout(TEST_TIMEOUT, server).await.unwrap().unwrap();
}

#[tokio::test]
async fn streaming_delivers_each_chunk_before_next_arrives() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let (gate1_tx, gate1_rx) = oneshot::channel::<()>();
    let (gate2_tx, gate2_rx) = oneshot::channel::<()>();
    let chunk1 = b"data: {\"part\":1}\n\n";
    let chunk2 = b"data: {\"part\":2}\n\n";
    let chunk3 = b"data: [DONE]\n\n";

    let server = tokio::spawn(async move {
        let (mut stream, _) = listener.accept().await.unwrap();
        let captured = read_http_request(&mut stream).await;
        assert_eq!(captured.header("accept"), Some("text/event-stream"));
        assert_eq!(
            captured.header("authorization"),
            Some("Bearer sk-stream-key")
        );

        stream
            .write_all(
                b"HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\nTransfer-Encoding: chunked\r\n\r\n",
            )
            .await
            .unwrap();
        stream.write_all(&format_chunk(chunk1)).await.unwrap();
        stream.flush().await.unwrap();

        gate1_rx.await.unwrap();
        stream.write_all(&format_chunk(chunk2)).await.unwrap();
        stream.flush().await.unwrap();

        gate2_rx.await.unwrap();
        stream.write_all(&format_chunk(chunk3)).await.unwrap();
        stream
            .write_all(b"0\r\nX-Trailer: done\r\n\r\n")
            .await
            .unwrap();
        stream.flush().await.unwrap();
    });

    let upstream = make_upstream(addr, "/v1/chat/completions", "sk-stream-key");
    let mut reply = timeout(
        TEST_TIMEOUT,
        upstream.call(&ch(), br#"{"model":"gpt-4o","stream":true}"#.to_vec(), true),
    )
    .await
    .unwrap()
    .unwrap();

    assert_eq!(reply.status, 200);

    let first = timeout(TEST_TIMEOUT, reply.body.next_chunk())
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    assert_eq!(first, chunk1);
    gate1_tx.send(()).unwrap();

    let second = timeout(TEST_TIMEOUT, reply.body.next_chunk())
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    assert_eq!(second, chunk2);
    gate2_tx.send(()).unwrap();

    let third = timeout(TEST_TIMEOUT, reply.body.next_chunk())
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    assert_eq!(third, chunk3);

    assert!(timeout(TEST_TIMEOUT, reply.body.next_chunk())
        .await
        .unwrap()
        .is_none());

    timeout(TEST_TIMEOUT, server).await.unwrap().unwrap();
}

#[tokio::test]
async fn non_2xx_status_is_returned_without_error() {
    for (status_code, reason, payload) in [
        (
            401_u16,
            "Unauthorized",
            br#"{"error":"bad key"}"#.as_slice(),
        ),
        (
            429_u16,
            "Too Many Requests",
            br#"{"error":"rate limited"}"#.as_slice(),
        ),
        (502_u16, "Bad Gateway", b"upstream unavailable".as_slice()),
    ] {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let hits = Arc::new(AtomicUsize::new(0));
        let server_hits = Arc::clone(&hits);

        let server = tokio::spawn(async move {
            let (mut stream, _) = listener.accept().await.unwrap();
            server_hits.fetch_add(1, Ordering::SeqCst);
            let _ = read_http_request(&mut stream).await;
            let head = format!(
                "HTTP/1.1 {status_code} {reason}\r\nContent-Length: {}\r\n\r\n",
                payload.len()
            );
            stream.write_all(head.as_bytes()).await.unwrap();
            stream.write_all(payload).await.unwrap();
            stream.flush().await.unwrap();
        });

        let upstream = make_upstream(addr, "/v1/chat/completions", "sk-non-2xx");
        let mut reply = timeout(TEST_TIMEOUT, upstream.call(&ch(), b"{}".to_vec(), false))
            .await
            .unwrap()
            .unwrap();

        assert_eq!(reply.status, status_code);
        let body = read_all_chunks(&mut reply.body).await;
        assert_eq!(body, payload);
        timeout(TEST_TIMEOUT, server).await.unwrap().unwrap();
        assert_eq!(hits.load(Ordering::SeqCst), 1);
    }
}

#[tokio::test]
async fn connection_refused_returns_connect_error() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    drop(listener);

    let secret = "sk-refused-secret-999";
    let upstream = make_upstream(addr, "/v1/chat/completions", secret);
    let err = timeout(TEST_TIMEOUT, upstream.call(&ch(), b"{}".to_vec(), false))
        .await
        .unwrap()
        .unwrap_err();
    assert_eq!(upstream.no_response(&err), NoResponse::ConnectFailed);

    assert!(matches!(err, UpstreamError::Connect(_)), "{err:?}");
    assert!(!format!("{err:?}").contains(secret));
    assert!(!format!("{err}").contains(secret));
}

#[tokio::test]
async fn server_closing_before_headers_returns_response_head_error() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let hits = Arc::new(AtomicUsize::new(0));
    let server_hits = Arc::clone(&hits);

    let server = tokio::spawn(async move {
        let (mut stream, _) = listener.accept().await.unwrap();
        server_hits.fetch_add(1, Ordering::SeqCst);
        let _ = read_http_request(&mut stream).await;
        drop(stream);
    });

    let secret = "sk-head-drop-secret-888";
    let upstream = make_upstream(addr, "/v1/chat/completions", secret);
    let err = timeout(TEST_TIMEOUT, upstream.call(&ch(), b"{}".to_vec(), false))
        .await
        .unwrap()
        .unwrap_err();
    assert_eq!(upstream.no_response(&err), NoResponse::ConnectFailed);

    assert!(matches!(err, UpstreamError::ResponseHead(_)), "{err:?}");
    assert!(!format!("{err:?}").contains(secret));
    assert!(!format!("{err}").contains(secret));
    timeout(TEST_TIMEOUT, server).await.unwrap().unwrap();
    assert_eq!(hits.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn mid_stream_disconnect_returns_stream_error_for_chunked() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let (gate_tx, gate_rx) = oneshot::channel::<()>();
    let partial = b"data: partial\n\n";

    let server = tokio::spawn(async move {
        let (mut stream, _) = listener.accept().await.unwrap();
        let _ = read_http_request(&mut stream).await;
        stream
            .write_all(b"HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\n")
            .await
            .unwrap();
        stream.write_all(&format_chunk(partial)).await.unwrap();
        stream.flush().await.unwrap();
        gate_rx.await.unwrap();
        drop(stream);
    });

    let upstream = make_upstream(addr, "/v1/chat/completions", "sk-chunked-drop");
    let mut reply = timeout(TEST_TIMEOUT, upstream.call(&ch(), b"{}".to_vec(), true))
        .await
        .unwrap()
        .unwrap();

    assert_eq!(reply.status, 200);
    let first = timeout(TEST_TIMEOUT, reply.body.next_chunk())
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    assert_eq!(first, partial);
    gate_tx.send(()).unwrap();

    let broken = timeout(TEST_TIMEOUT, reply.body.next_chunk())
        .await
        .unwrap()
        .unwrap();
    assert!(matches!(broken, Err(StreamError::Read(_))), "{broken:?}");

    timeout(TEST_TIMEOUT, server).await.unwrap().unwrap();
}

#[tokio::test]
async fn mid_body_disconnect_returns_stream_error_for_content_length() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let partial = b"0123456789";

    let server = tokio::spawn(async move {
        let (mut stream, _) = listener.accept().await.unwrap();
        let _ = read_http_request(&mut stream).await;
        stream
            .write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 64\r\n\r\n")
            .await
            .unwrap();
        stream.write_all(partial).await.unwrap();
        stream.flush().await.unwrap();
        drop(stream);
    });

    let upstream = make_upstream(addr, "/v1/chat/completions", "sk-cl-drop");
    let mut reply = timeout(TEST_TIMEOUT, upstream.call(&ch(), b"{}".to_vec(), false))
        .await
        .unwrap()
        .unwrap();

    assert_eq!(reply.status, 200);
    let mut got = Vec::new();
    let stream_err = loop {
        match timeout(TEST_TIMEOUT, reply.body.next_chunk())
            .await
            .unwrap()
        {
            Some(Ok(chunk)) => got.extend_from_slice(&chunk),
            Some(Err(err)) => break err,
            None => panic!("expected StreamError::Read on truncated body, got EOF"),
        }
    };
    assert_eq!(got, partial);
    assert!(!reply.body.idle_expired());
    assert!(matches!(stream_err, StreamError::Read(_)), "{stream_err:?}");

    timeout(TEST_TIMEOUT, server).await.unwrap().unwrap();
}

#[tokio::test]
async fn request_body_path_query_and_auth_header_sent_verbatim() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let raw_body =
        b" { \"model\" : \"gpt-4o\", \"msg\": \"\xE4\xB8\xAD\xE6\x96\x87\" } \n".to_vec();
    let secret = "sk-raw_Key.123+/=";

    let server = tokio::spawn(async move {
        let (mut stream, _) = listener.accept().await.unwrap();
        let captured = read_http_request(&mut stream).await;
        stream
            .write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 2\r\n\r\nok")
            .await
            .unwrap();
        stream.flush().await.unwrap();
        captured
    });

    let upstream = make_upstream(addr, "/v1/chat/completions?api-version=2026-01", secret);
    let mut reply = timeout(TEST_TIMEOUT, upstream.call(&ch(), raw_body.clone(), false))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(reply.status, 200);
    assert_eq!(read_all_chunks(&mut reply.body).await, b"ok");

    let captured = timeout(TEST_TIMEOUT, server).await.unwrap().unwrap();
    assert_eq!(captured.method, "POST");
    assert_eq!(captured.target, "/v1/chat/completions?api-version=2026-01");
    assert_eq!(captured.header("host"), Some(addr.to_string().as_str()));
    assert_eq!(
        captured.header("authorization"),
        Some("Bearer sk-raw_Key.123+/=")
    );
    assert_eq!(captured.header("content-type"), Some("application/json"));
    assert_eq!(
        captured.header("content-length"),
        Some(raw_body.len().to_string().as_str())
    );
    assert_eq!(captured.body, raw_body);
}

#[tokio::test]
async fn sequential_calls_succeed_when_upstream_closes_connections() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();

    let server = tokio::spawn(async move {
        for reply_bytes in [b"first".as_slice(), b"second".as_slice()] {
            let (mut stream, _) = listener.accept().await.unwrap();
            let _ = read_http_request(&mut stream).await;
            let head = format!(
                "HTTP/1.1 200 OK\r\nContent-Length: {}\r\n\r\n",
                reply_bytes.len()
            );
            stream.write_all(head.as_bytes()).await.unwrap();
            stream.write_all(reply_bytes).await.unwrap();
            stream.flush().await.unwrap();
            drop(stream);
        }
    });

    let upstream = make_upstream(addr, "/v1/chat/completions", "sk-seq-key");
    for expected in [b"first".as_slice(), b"second".as_slice()] {
        let mut reply = timeout(TEST_TIMEOUT, upstream.call(&ch(), b"{}".to_vec(), false))
            .await
            .unwrap()
            .unwrap();
        assert_eq!(reply.status, 200);
        assert_eq!(read_all_chunks(&mut reply.body).await, expected);
    }

    timeout(TEST_TIMEOUT, server).await.unwrap().unwrap();
}

#[test]
fn key_is_redacted_in_debug_output_and_traits_match_contract() {
    fn assert_upstream_contract<T>()
    where
        T: Upstream<
                Error: Error + Send + Sync + 'static,
                Body: ByteStream<Error: Error + Send + Sync + 'static> + Send + 'static,
            > + Send
            + Sync
            + 'static,
    {
    }

    assert_upstream_contract::<HttpUpstream>();

    let secret = "sk-never-appear-in-debug-777";
    let url = UpstreamUrl::parse("http://127.0.0.1:18080/v1/chat/completions").unwrap();
    let key = UpstreamKey::new(secret).unwrap();
    assert_eq!(format!("{key:?}"), "UpstreamKey(..)");
    assert!(!format!("{key:?}").contains(secret));

    let upstream = HttpUpstream::new(url.clone(), key);
    let debug = format!("{upstream:?}");
    assert!(debug.contains("HttpUpstream"));
    assert!(debug.contains("UpstreamKey(..)"));
    assert!(debug.contains(url.as_str()));
    assert!(!debug.contains(secret));

    assert_eq!(
        UpstreamUrl::parse("https://api.example.com/v1")
            .unwrap()
            .as_str(),
        "https://api.example.com/v1"
    );
    assert_eq!(
        UpstreamUrl::parse("ftp://api.example.com/v1"),
        Err(ConfigError::UnsupportedScheme)
    );
}

#[tokio::test]
async fn connect_timeout_returns_connect_error_promptly() {
    let secret = "sk-connect-timeout-secret";
    let long = Duration::from_secs(4);
    let timeouts = Timeouts::new(Duration::from_millis(80), long, long).unwrap();
    let url = UpstreamUrl::parse("http://192.0.2.1:81/v1/chat/completions").unwrap();
    let up = HttpUpstream::with_timeouts(url, UpstreamKey::new(secret).unwrap(), timeouts);
    let started = Instant::now();
    let err = timeout(TEST_TIMEOUT, up.call(&ch(), b"{}".to_vec(), false))
        .await
        .unwrap()
        .unwrap_err();
    let elapsed = started.elapsed();
    assert!(matches!(err, UpstreamError::Connect(_)), "{err:?}");
    assert!(elapsed < Duration::from_secs(2), "connect took {elapsed:?}");
    assert!(!format!("{err:?}").contains(secret) && !format!("{err}").contains(secret));
}

#[tokio::test]
async fn first_byte_timeout_returns_first_byte_timeout_error() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let hits = Arc::new(AtomicUsize::new(0));
    let server_hits = Arc::clone(&hits);
    let (tx, rx) = oneshot::channel::<()>();
    let server = tokio::spawn(async move {
        let (stream, _) = listener.accept().await.unwrap();
        server_hits.fetch_add(1, Ordering::SeqCst);
        drop(rx.await);
        drop(stream);
    });
    let secret = "sk-first-byte-secret";
    let timeouts = Timeouts::new(TEST_TIMEOUT, Duration::from_millis(100), TEST_TIMEOUT).unwrap();
    let up = make_upstream_with(addr, "/v1/chat/completions", secret, timeouts);
    let err = timeout(TEST_TIMEOUT, up.call(&ch(), b"{}".to_vec(), false))
        .await
        .unwrap()
        .unwrap_err();
    assert!(matches!(err, UpstreamError::FirstByteTimeout), "{err:?}");
    assert_eq!(up.no_response(&err), NoResponse::TimedOut);
    assert_ne!(err.to_string(), "");
    assert!(!format!("{err:?}").contains(secret) && !format!("{err}").contains(secret));
    let _ = tx.send(());
    timeout(TEST_TIMEOUT, server).await.unwrap().unwrap();
    assert_eq!(hits.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn idle_timeout_returns_error_and_stops_reading() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let (tx, rx) = oneshot::channel::<()>();
    let chunk = b"data: {\"choices\":[{\"delta\":{\"content\":\"hi\"}}]}\n\n";
    let server = tokio::spawn(async move {
        let (mut stream, _) = listener.accept().await.unwrap();
        let _ = read_http_request(&mut stream).await;
        let head = b"HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\nTransfer-Encoding: chunked\r\n\r\n";
        stream.write_all(head).await.unwrap();
        stream.write_all(&format_chunk(chunk)).await.unwrap();
        stream.flush().await.unwrap();
        drop(rx.await);
        drop(stream);
    });
    let secret = "sk-idle-timeout-secret";
    let timeouts = Timeouts::new(TEST_TIMEOUT, TEST_TIMEOUT, Duration::from_millis(100)).unwrap();
    let up = make_upstream_with(addr, "/v1/chat/completions", secret, timeouts);
    let mut reply = timeout(TEST_TIMEOUT, up.call(&ch(), b"{}".to_vec(), true))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(reply.status, 200);
    let got = timeout(TEST_TIMEOUT, reply.body.next_chunk())
        .await
        .unwrap();
    assert_eq!(got.unwrap().unwrap(), chunk);
    let next = timeout(TEST_TIMEOUT, reply.body.next_chunk())
        .await
        .unwrap();
    let err = next.unwrap().unwrap_err();
    assert!(matches!(err, StreamError::IdleTimeout), "{err:?}");
    assert!(reply.body.idle_expired());
    assert_ne!(err.to_string(), "");
    assert!(!format!("{err}").contains(secret));
    assert!(timeout(TEST_TIMEOUT, reply.body.next_chunk())
        .await
        .unwrap()
        .is_none());
    let _ = tx.send(());
    timeout(TEST_TIMEOUT, server).await.unwrap().unwrap();
}

const USAGE_TRACE: &str = "aB012345-6789-4abc-8def-0123456789ab";

fn usage_endpoint(url: &str) -> Result<ChannelEndpoint, ConfigError> {
    Ok(ChannelEndpoint::new(
        UpstreamUrl::parse(url)?,
        UpstreamKey::new("usage-fixture")?,
    ))
}

#[test]
fn usage_lookup_requires_https_except_for_numeric_loopback() -> Result<(), ConfigError> {
    for url in [
        "https://supplier.example/v1",
        "http://127.0.0.1/v1",
        "http://[::1]/v1",
    ] {
        usage_endpoint(url)?.with_usage_lookup()?;
    }
    for url in ["http://supplier.example/v1", "http://localhost/v1"] {
        assert_eq!(
            usage_endpoint(url)?.with_usage_lookup().unwrap_err(),
            ConfigError::UnsupportedScheme
        );
    }
    Ok(())
}

async fn usage_client() -> Result<(TcpListener, HttpUpstream), Box<dyn Error>> {
    let listener = TcpListener::bind("127.0.0.1:0").await?;
    let url = format!(
        "http://{}/v1/chat/completions?stream=false",
        listener.local_addr()?
    );
    let endpoint = usage_endpoint(&url)?;
    let client = HttpUpstream::from_channels(
        [
            (ch(), endpoint.clone().with_usage_lookup()?),
            (routing::channel("off"), endpoint),
        ],
        Timeouts::DEFAULT,
    )?;
    Ok((listener, client))
}

#[tokio::test]
async fn disabled_channels_and_invalid_usage_traces_stay_local() -> Result<(), Box<dyn Error>> {
    let (listener, client) = usage_client().await?;
    let invalid_byte = USAGE_TRACE.replace('B', "g");
    let too_long = format!("{USAGE_TRACE}0");
    for (channel, trace) in [
        (routing::channel("off"), USAGE_TRACE),
        (routing::channel("absent"), USAGE_TRACE),
        (ch(), &USAGE_TRACE[1..]),
        (ch(), invalid_byte.as_str()),
        (ch(), too_long.as_str()),
    ] {
        tokio::select! {
            biased;
            _ = listener.accept() => panic!("unexpected usage request"),
            result = client.usage_record(&channel, trace) => assert!(result.is_err()),
        }
    }
    Ok(())
}

async fn usage_reply(listener: &TcpListener, status: &str, chunks: &[&[u8]]) {
    let (mut stream, _) = listener.accept().await.unwrap();
    let request = read_http_request(&mut stream).await;
    assert_eq!(request.method, "GET");
    assert_eq!(request.target, format!("/v1/burncloud/usage/{USAGE_TRACE}"));
    assert_eq!(
        request.header("authorization"),
        Some("Bearer usage-fixture")
    );
    assert_eq!(request.body, [] as [u8; 0]);
    let mut reply =
        format!("HTTP/1.1 {status}\r\nTransfer-Encoding: chunked\r\nConnection: close\r\n\r\n")
            .into_bytes();
    for chunk in chunks {
        reply.extend(format_chunk(chunk));
    }
    reply.extend_from_slice(b"0\r\n\r\n");
    stream.write_all(&reply).await.unwrap();
}

#[tokio::test]
async fn usage_requires_200_and_enforces_the_cumulative_byte_limit() -> Result<(), Box<dyn Error>> {
    let (listener, client) = usage_client().await?;
    let channel = ch();
    let first = vec![b'a'; 4096];
    let second = vec![b'b'; 4097];
    for (status, length) in [("200 OK", 4096), ("200 OK", 4097), ("202 Accepted", 1)] {
        let chunks = [first.as_slice(), &second[..length]];
        let (result, ()) = timeout(TEST_TIMEOUT, async {
            tokio::join!(
                client.usage_record(&channel, USAGE_TRACE),
                usage_reply(&listener, status, &chunks),
            )
        })
        .await?;
        if status == "200 OK" && length == 4096 {
            assert_eq!(result?, chunks.concat());
        } else {
            assert!(result.is_err(), "{status}, {} bytes", first.len() + length);
        }
    }
    Ok(())
}

#[test]
fn from_channels_validates_inputs() {
    assert_eq!(
        HttpUpstream::from_channels(Vec::new(), Timeouts::DEFAULT).unwrap_err(),
        ConfigError::NoChannels
    );
    let url_a = UpstreamUrl::parse("http://127.0.0.1:8081/v1").unwrap();
    let ep_a = ChannelEndpoint::new(url_a, UpstreamKey::new("sk-a").unwrap());
    assert_eq!(
        HttpUpstream::from_channels([(routing::channel(""), ep_a.clone())], Timeouts::DEFAULT)
            .unwrap_err(),
        ConfigError::EmptyChannel
    );
    assert_eq!(
        HttpUpstream::from_channels(
            [
                (routing::channel("ch-a"), ep_a.clone()),
                (routing::channel("ch-a"), ep_a),
            ],
            Timeouts::DEFAULT,
        )
        .unwrap_err(),
        ConfigError::DuplicateChannel
    );
}

#[tokio::test]
async fn from_channels_routes_each_channel_to_its_url_and_key() {
    let listener_a = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let listener_b = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr_a = listener_a.local_addr().unwrap();
    let addr_b = listener_b.local_addr().unwrap();

    let srv_a = tokio::spawn(async move {
        let (mut s, _) = listener_a.accept().await.unwrap();
        let req = read_http_request(&mut s).await;
        assert_eq!(req.target, "/a/chat");
        assert_eq!(req.header("authorization"), Some("Bearer sk-ch-a"));
        s.write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 1\r\n\r\nA")
            .await
            .unwrap();
    });
    let srv_b = tokio::spawn(async move {
        let (mut s, _) = listener_b.accept().await.unwrap();
        let req = read_http_request(&mut s).await;
        assert_eq!(req.target, "/b/chat");
        assert_eq!(req.header("authorization"), Some("Bearer sk-ch-b"));
        s.write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 1\r\n\r\nB")
            .await
            .unwrap();
    });

    let u_a = UpstreamUrl::parse(&format!("http://{addr_a}/a/chat")).unwrap();
    let u_b = UpstreamUrl::parse(&format!("http://{addr_b}/b/chat")).unwrap();
    let up = HttpUpstream::from_channels(
        [
            (
                routing::channel("ch-a"),
                ChannelEndpoint::new(u_a.clone(), UpstreamKey::new("sk-ch-a").unwrap()),
            ),
            (
                routing::channel("ch-b"),
                ChannelEndpoint::new(u_b.clone(), UpstreamKey::new("sk-ch-b").unwrap()),
            ),
        ],
        Timeouts::DEFAULT,
    )
    .unwrap();
    assert!(up.has_channel(&routing::channel("ch-a")));
    assert!(up.has_channel(&routing::channel("ch-b")));
    assert!(!up.has_channel(&routing::channel("ch-missing")));
    assert_eq!(up.channel_url(&routing::channel("ch-a")), Some(&u_a));
    assert_eq!(up.channel_url(&routing::channel("ch-b")), Some(&u_b));
    assert_eq!(up.channel_url(&routing::channel("ch-missing")), None);
    let dbg = format!("{up:?}");
    assert!(dbg.contains("ChannelEndpoint"));
    assert!(dbg.contains("UpstreamKey(..)"));
    assert!(dbg.contains(u_a.as_str()));
    assert!(!dbg.contains("sk-ch-a") && !dbg.contains("sk-ch-b"));

    let mut reply_a = timeout(
        TEST_TIMEOUT,
        up.call(&routing::channel("ch-a"), b"{}".to_vec(), false),
    )
    .await
    .unwrap()
    .unwrap();
    assert_eq!(read_all_chunks(&mut reply_a.body).await, b"A");

    let mut reply_b = timeout(
        TEST_TIMEOUT,
        up.call(&routing::channel("ch-b"), b"{}".to_vec(), false),
    )
    .await
    .unwrap()
    .unwrap();
    assert_eq!(read_all_chunks(&mut reply_b.body).await, b"B");

    let err = timeout(
        TEST_TIMEOUT,
        up.call(&routing::channel("ch-missing"), b"{}".to_vec(), false),
    )
    .await
    .unwrap()
    .unwrap_err();
    assert!(matches!(err, UpstreamError::UnknownChannel), "{err:?}");
    assert_eq!(up.no_response(&err), NoResponse::ConnectFailed);

    timeout(TEST_TIMEOUT, srv_a).await.unwrap().unwrap();
    timeout(TEST_TIMEOUT, srv_b).await.unwrap().unwrap();
}

fn text_endpoint(url: &str, name: &str) -> Result<ChannelEndpoint, ConfigError> {
    ChannelEndpoint::new(
        UpstreamUrl::parse(url)?,
        UpstreamKey::new("synthetic-header-value")?,
    )
    .with_text_protocol(name, &[("public".into(), "pinned".into())].into())
}

fn text_input() -> Vec<u8> {
    br#"{"model":"pinned","messages":[{"role":"system","content":"policy"},{"role":"user","content":"test"}],"service_tier":"default","max_tokens":4}"#.to_vec()
}

fn public_model() -> kernel::model::ModelId {
    routing::model("public")
}

#[test]
fn text_protocol_checks_mapping_origin_and_lookup_exclusivity() {
    for bad in [
        "http://example.org/v1",
        "https://example.org/v1?key=not-allowed",
        "https://example.org/v1/../",
        "https://example.org//v1",
    ] {
        assert!(text_endpoint(bad, "gemini").is_err());
    }
    let base = "https://example.org/v1";
    assert!(text_endpoint(base, "unknown").is_err());
    assert!(text_endpoint(base, "claude")
        .unwrap()
        .with_usage_lookup()
        .is_err());
    let endpoint = ChannelEndpoint::new(
        UpstreamUrl::parse(base).unwrap(),
        UpstreamKey::new("synthetic-header-value").unwrap(),
    );
    let names = [("alpha".into(), "a".into()), ("beta".into(), "a".into())].into();
    assert!(endpoint
        .clone()
        .with_text_protocol("claude", &names)
        .is_err());
    assert!(endpoint
        .clone()
        .with_text_protocol("claude", &std::collections::BTreeMap::new())
        .is_err());
    let names = [("alpha".into(), "bad/path".into())].into();
    assert!(endpoint
        .clone()
        .with_text_protocol("claude", &names)
        .is_err());
    let names = [("alpha".into(), "a".into())].into();
    assert!(endpoint
        .with_usage_lookup()
        .unwrap()
        .with_text_protocol("claude", &names)
        .is_err());
}

async fn text_client(name: &str) -> (TcpListener, HttpUpstream) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let root = format!("http://{}/v1/", listener.local_addr().unwrap());
    let endpoint = text_endpoint(&root, name).unwrap();
    let client = HttpUpstream::from_channels([(ch(), endpoint)], Timeouts::DEFAULT).unwrap();
    assert!(!format!("{client:?}").contains("synthetic-header-value"));
    (listener, client)
}

#[tokio::test]
async fn streaming_conversion_returns_deltas_then_the_confirmed_reading() {
    let (listener, client) = text_client("compatible-sse-v1").await;
    let mut input: serde_json::Value = serde_json::from_slice(&text_input()).unwrap();
    input["stream"] = serde_json::json!(true);
    input["stream_options"] = serde_json::json!({"include_usage":true});
    let srv = tokio::spawn(async move {
        let (mut stream, _) = listener.accept().await.unwrap();
        let req = read_http_request(&mut stream).await;
        assert_eq!(req.header("accept"), Some("text/event-stream"));
        let wire=concat!(
            "data: {\"object\":\"chat.completion.chunk\",\"model\":\"pinned\",\"id\":\"r\",\"choices\":[{\"index\":0,\"delta\":{\"content\":\"hi\"},\"finish_reason\":\"stop\"}],\"usage\":{\"prompt_tokens\":3,\"completion_tokens\":1,\"total_tokens\":4,\"prompt_tokens_details\":{\"cached_tokens\":1}}}\n\n",
            "data: [DONE]\n\n");
        let out=format!("HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\nContent-Length: {}\r\n\r\n{wire}",wire.len());
        stream.write_all(out.as_bytes()).await.unwrap();
    });
    let input = input.to_string().into_bytes();
    let model = public_model();
    let channel = ch();
    let request = client.call_model(&channel, &model, input, true);
    let mut r = timeout(TEST_TIMEOUT, request).await.unwrap().unwrap();
    let text = String::from_utf8(read_all_chunks(&mut r.body).await).unwrap();
    assert!(text.contains(r#""content":"hi""#));
    assert!(text.contains(r#""model":"public""#));
    assert!(text.ends_with("data: [DONE]\n\n"));
    assert!(r.body.consumed_protocol_body());
    assert!(!r.body.protocol_failed());
    timeout(TEST_TIMEOUT, srv).await.unwrap().unwrap();
}

#[tokio::test]
async fn text_protocol_unsupported_inputs_stay_local() {
    let (listener, client) = text_client("gemini").await;
    let input = String::from_utf8(text_input()).unwrap();
    for (data, public, streaming) in [
        (input.clone(), "public", true),
        (input.clone(), "pinned", false),
        (input.replace("pinned", "other"), "public", false),
        (input.replace("default", "priority"), "public", false),
        (input.replace("4}", "4,\"max_tokens\":4}"), "public", false),
        (input.replace("4}", "4,\"tools\":[]}"), "public", false),
        (input.replace("4}", "4,\"stream\":true}"), "public", false),
        (input.replace("4}", "4,\"stream\":null}"), "public", false),
    ] {
        let mut reply = timeout(
            TEST_TIMEOUT,
            client.call_model(&ch(), &routing::model(public), data.into_bytes(), streaming),
        )
        .await
        .unwrap()
        .unwrap();
        assert_eq!(reply.status, 400);
        assert!(reply.body.local_rejection());
        assert!(!reply.body.protocol_failed());
        let raw = read_all_chunks(&mut reply.body).await;
        assert!(!String::from_utf8_lossy(&raw).contains("policy"));
    }
    let result = timeout(TEST_TIMEOUT, client.call(&ch(), text_input(), false))
        .await
        .unwrap()
        .unwrap();
    assert!(result.body.local_rejection());
    assert!(timeout(Duration::from_millis(20), listener.accept())
        .await
        .is_err());
}

const CLAUDE_REPLY: &str = r#"{"id":"r","type":"message","role":"assistant","model":"pinned","content":[{"type":"text","text":"result"}],"stop_reason":"end_turn","stop_sequence":null,"usage":{"input_tokens":5,"cache_read_input_tokens":2,"cache_creation_input_tokens":0,"output_tokens":3}}"#;
const GEMINI_REPLY: &str = r#"{"responseId":"r","modelVersion":"pinned","candidates":[{"content":{"role":"model","parts":[{"text":"result"}]},"finishReason":"STOP","index":0}],"usageMetadata":{"promptTokenCount":7,"cachedContentTokenCount":2,"candidatesTokenCount":3,"totalTokenCount":10}}"#;
const CHAT_REPLY: &str = r#"{"id":"r","object":"chat.completion","model":"pinned","created":10,"choices":[{"index":0,"message":{"role":"assistant","content":"result"},"finish_reason":"stop"}],"usage":{"prompt_tokens":7,"completion_tokens":3,"total_tokens":10,"prompt_tokens_details":{"cached_tokens":2}}}"#;

async fn text_exchange(
    name: &str,
    status: u16,
    raw: &str,
    extra_len: usize,
) -> (CapturedRequest, router::model::UpstreamReply<ResponseBody>) {
    let (listener, client) = text_client(name).await;
    let output = format!("HTTP/1.1 {status} Reply\r\nContent-Type: application/json\r\nContent-Length: {}\r\n\r\n{raw}", raw.len()+extra_len);
    let server = tokio::spawn(async move {
        let (mut stream, _) = listener.accept().await.unwrap();
        let request = read_http_request(&mut stream).await;
        for chunk in output.as_bytes().chunks(31) {
            stream.write_all(chunk).await.unwrap();
        }
        request
    });
    let reply = timeout(
        TEST_TIMEOUT,
        client.call_model(&ch(), &public_model(), text_input(), false),
    )
    .await
    .unwrap()
    .unwrap();
    (timeout(TEST_TIMEOUT, server).await.unwrap().unwrap(), reply)
}

#[tokio::test]
async fn text_protocol_sends_pinned_models_with_dialect_specific_auth_and_preserves_alias_and_usage(
) {
    let deep = CHAT_REPLY.replace(
        r#""prompt_tokens_details":{"cached_tokens":2}"#,
        r#""prompt_cache_hit_tokens":2,"prompt_cache_miss_tokens":5"#,
    );
    for (name, raw, path) in [
        ("claude", CLAUDE_REPLY, "/v1/messages"),
        ("gemini", GEMINI_REPLY, "/v1/models/pinned:generateContent"),
        ("deepseek", deep.as_str(), "/v1/chat/completions"),
        ("glm", CHAT_REPLY, "/v1/chat/completions"),
        ("qwen", CHAT_REPLY, "/v1/chat/completions"),
        ("compatible", CHAT_REPLY, "/v1/chat/completions"),
    ] {
        let (sent, mut reply) = text_exchange(name, 200, raw, 0).await;
        assert_eq!(sent.target, path);
        assert_eq!(sent.header("accept"), Some("application/json"));
        let body: serde_json::Value = serde_json::from_slice(&sent.body).unwrap();
        assert!(body.get("service_tier").is_none());
        match name {
            "claude" => {
                assert_eq!(sent.header("x-api-key"), Some("synthetic-header-value"));
                assert_eq!(sent.header("anthropic-version"), Some("2023-06-01"));
                assert_eq!(sent.header("authorization"), None);
                assert_eq!(body["system"], "policy");
                assert_eq!(body["model"], "pinned");
            }
            "gemini" => {
                assert_eq!(
                    sent.header("x-goog-api-key"),
                    Some("synthetic-header-value")
                );
                assert_eq!(sent.header("authorization"), None);
                assert_eq!(body["generationConfig"]["maxOutputTokens"], 4);
                assert_eq!(body["systemInstruction"]["parts"][0]["text"], "policy");
            }
            _ => {
                assert_eq!(
                    sent.header("authorization"),
                    Some("Bearer synthetic-header-value")
                );
                assert_eq!(body["model"], "pinned");
                assert_eq!(body["max_tokens"], 4);
            }
        }
        assert_eq!(reply.status, 200);
        assert!(!reply.body.protocol_failed(), "{name}");
        assert!(reply.body.consumed_protocol_body());
        let result: serde_json::Value =
            serde_json::from_slice(&read_all_chunks(&mut reply.body).await).unwrap();
        assert_eq!(result["model"], "public");
        assert_eq!(result["choices"][0]["message"]["content"], "result");
        assert_eq!(result["usage"]["prompt_tokens"], 7);
        assert_eq!(result["usage"]["completion_tokens"], 3);
        assert_eq!(result["usage"]["prompt_tokens_details"]["cached_tokens"], 2);
    }
}

#[tokio::test]
async fn text_protocol_marks_malformed_success_without_exposing_raw_data_or_suggesting_a_retry() {
    for (status, data, extra) in [
        (200, CLAUDE_REPLY.replace("pinned", "other"), 0),
        (
            200,
            CLAUDE_REPLY.replace("output_tokens\":3", "output_tokens\":5"),
            0,
        ),
        (
            200,
            CLAUDE_REPLY.replace("output_tokens\":3", "output_tokens\":2,\"output_tokens\":3"),
            0,
        ),
        (200, CLAUDE_REPLY.to_owned(), 10),
        (201, CLAUDE_REPLY.to_owned(), 0),
    ] {
        let (_, mut reply) = text_exchange("claude", status, &data, extra).await;
        assert_eq!(reply.status, status);
        assert!(reply.body.protocol_failed());
        assert_eq!(reply.body.consumed_protocol_body(), extra == 0);
        assert!(!reply.body.local_rejection());
        assert!(reply.body.next_chunk().await.unwrap().is_err());
        assert!(reply.body.next_chunk().await.is_none());
    }
    for status in [401, 429, 503] {
        let (_, mut reply) = text_exchange("claude", status, "private-error", 0).await;
        assert_eq!(reply.status, status);
        assert!(!reply.body.protocol_failed());
        assert!(!reply.body.local_rejection());
        let result = read_all_chunks(&mut reply.body).await;
        assert!(!String::from_utf8_lossy(&result).contains("private-error"));
    }
}

#[tokio::test]
async fn text_protocol_enforces_a_total_deadline_even_with_continuous_progress() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let root = format!("http://{}/v1/", listener.local_addr().unwrap());
    let endpoint = text_endpoint(&root, "claude").unwrap();
    let timeouts = Timeouts::new(TEST_TIMEOUT, TEST_TIMEOUT, Duration::from_millis(120)).unwrap();
    let client = HttpUpstream::from_channels([(ch(), endpoint)], timeouts).unwrap();
    let server = tokio::spawn(async move {
        let (mut stream, _) = listener.accept().await.unwrap();
        let _request = read_http_request(&mut stream).await;
        let head = format!(
            "HTTP/1.1 200 OK\r\nContent-Length: {}\r\n\r\n",
            CLAUDE_REPLY.len()
        );
        stream.write_all(head.as_bytes()).await.unwrap();
        for chunk in CLAUDE_REPLY.as_bytes().chunks(10) {
            if stream.write_all(chunk).await.is_err() {
                break;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    });
    let mut reply = timeout(
        TEST_TIMEOUT,
        client.call_model(&ch(), &public_model(), text_input(), false),
    )
    .await
    .unwrap()
    .unwrap();
    assert_eq!(reply.status, 200);
    assert!(reply.body.protocol_failed());
    assert!(reply.body.idle_expired());
    assert!(!reply.body.consumed_protocol_body());
    assert!(matches!(
        reply.body.next_chunk().await,
        Some(Err(StreamError::IdleTimeout))
    ));
    timeout(TEST_TIMEOUT, server).await.unwrap().unwrap();
}

#[test]
fn keys_and_endpoints_keep_unwind_guarantees() {
    fn check<T: std::panic::UnwindSafe + std::panic::RefUnwindSafe>() {}
    check::<relay_http::UpstreamKey>();
    check::<relay_http::ChannelEndpoint>();
}

async fn inspect_worker(status: u16, body: String) -> bool {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!(
        "http://{}/v1/chat/completions",
        listener.local_addr().unwrap()
    );
    let client =
        HttpUpstream::from_channels([(ch(), usage_endpoint(&url).unwrap())], Timeouts::DEFAULT)
            .unwrap();
    let server = tokio::spawn(async move {
        let (mut stream, _) = listener.accept().await.unwrap();
        let req = read_http_request(&mut stream).await;
        assert_eq!(req.method, "GET");
        assert_eq!(req.target, "/v1/models");
        assert_eq!(req.header("authorization"), Some("Bearer usage-fixture"));
        let (first, rest) = body.split_at(10);
        let reply = format!(
            "HTTP/1.1 {status} Reply\r\nTransfer-Encoding: chunked\r\n\r\na\r\n{first}\r\n{:x}\r\n{rest}\r\n0\r\n\r\n",
            rest.len()
        );
        stream.write_all(reply.as_bytes()).await.unwrap();
    });
    let ready = client.local_model_ready(&ch(), "loaded").await;
    timeout(TEST_TIMEOUT, server).await.unwrap().unwrap();
    ready
}

#[tokio::test]
async fn listing_requires_success_a_single_ready_model_and_at_most_four_kibibytes() {
    let body = r#"{"ready":true,"data":[{"id":"loaded"}]}"#;
    assert!(inspect_worker(200, body.to_owned()).await);
    assert!(!inspect_worker(201, body.to_owned()).await);
    assert!(!inspect_worker(200, body.replace("true", "false")).await);
    assert!(!inspect_worker(200, body.replace("loaded", "other")).await);
    assert!(!inspect_worker(200, body.replace("}]", r#"},{"id":"extra"}]"#)).await);
    for size in [4096, 4097, 4100] {
        assert_eq!(
            inspect_worker(200, format!("{body:<size$}")).await,
            size == 4096
        );
    }
}

#[tokio::test]
async fn local_chat_requires_a_loopback_chat_endpoint_and_the_pinned_request_alias() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let (channel, public, alias) = (ch(), routing::model("pilot"), routing::model("loaded"));
    for (path, request) in [
        ("/v1/models", r#"{"model":"loaded"}"#),
        ("/v1/chat/completions", r#"{"model":"pilot"}"#),
        (
            "/v1/chat/completions",
            r#"{"model":"other","model":"loaded"}"#,
        ),
        ("/v1/chat/completions", "{}"),
    ] {
        let endpoint = usage_endpoint(&format!("http://{addr}{path}")).unwrap();
        let client = HttpUpstream::from_channels([(ch(), endpoint)], Timeouts::DEFAULT).unwrap();
        let call = client.call_local_model(
            &channel,
            &public,
            &alias,
            request.as_bytes().to_vec(),
            false,
        );
        let reply = tokio::select! {
            _ = listener.accept() => panic!("invalid request reached the worker: {path} {request}"),
            result = call => result.unwrap(),
        };
        assert_eq!(reply.status, 400);
        assert!(reply.body.local_rejection());
    }
}

#[tokio::test]
async fn local_chat_exposes_a_verified_completion_only_for_http_200() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let endpoint = usage_endpoint(&format!("http://{addr}/v1/chat/completions")).unwrap();
    let client = HttpUpstream::from_channels([(ch(), endpoint)], Timeouts::DEFAULT).unwrap();
    let (channel, public, alias) = (ch(), routing::model("pilot"), routing::model("loaded"));
    let request = br#"{"model":"loaded","messages":[{"role":"user","content":"7 * 8"}]}"#;
    let answer = r#"{"id":"c1","model":"loaded","object":"chat.completion","choices":[{"index":0,"message":{"role":"assistant","content":"56"},"finish_reason":"stop"}]}"#;
    for status in [200, 201, 299] {
        let worker = async {
            let (mut stream, _) = listener.accept().await.unwrap();
            let captured = read_http_request(&mut stream).await;
            assert_eq!(captured.target, "/v1/chat/completions");
            assert_eq!(captured.body, request);
            let response = format!("HTTP/1.1 {status} Reply\r\nContent-Type: application/json\r\nContent-Length: {}\r\n\r\n{answer}",answer.len());
            stream.write_all(response.as_bytes()).await.unwrap();
        };
        let call = client.call_local_model(&channel, &public, &alias, request.to_vec(), false);
        let ((), reply) = timeout(TEST_TIMEOUT, async { tokio::join!(worker, call) })
            .await
            .unwrap();
        let mut reply = reply.unwrap();
        assert_eq!(reply.status, status);
        assert!(reply.body.consumed_protocol_body());
        assert_eq!(reply.body.protocol_failed(), status != 200);
        if status == 200 {
            let bytes = read_all_chunks(&mut reply.body).await;
            let v: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
            assert_eq!(v["model"], "pilot");
            assert_eq!(v["choices"][0]["message"]["content"], "56");
        } else {
            assert!(matches!(
                reply.body.next_chunk().await,
                Some(Err(StreamError::Protocol))
            ));
            assert!(reply.body.next_chunk().await.is_none());
        }
    }
}
