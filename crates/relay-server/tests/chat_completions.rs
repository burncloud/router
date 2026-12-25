#![forbid(unsafe_code)]
#![deny(warnings)]

#[path = "../../../tests/fixtures.rs"]
pub mod fixtures;

use std::sync::atomic::{AtomicUsize, Ordering};
use std::{error::Error, fmt::Debug, net::SocketAddr, sync::Arc, time::Duration};

use billing::errors::{BillingRejection, WalletError};
use billing::ports::Wallet;
use billing_postgres::PostgresWallet;
use kernel::model::{AccountId, Currency, CustomerType, ModelId};
use relay_gateway::Services as _;
use relay_http::{ChannelEndpoint, HttpUpstream, Timeouts, UpstreamKey, UpstreamUrl};
use relay_server::chat::CHAT_COMPLETIONS_PATH as CHAT;
use relay_server::chat::{ChatServices, NoLimitReport, StaticPrices};
use relay_server::{billing::SystemClock, catalog, identity, Bound, ModelConfig};
use serde_json::Value;
use sqlx::{Connection, PgConnection, PgPool};
use supply_postgres::{CatalogRecord, ListingStatus};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::{sync::oneshot, time::timeout};

type Res<T = ()> = Result<T, Box<dyn Error + Send + Sync>>;
type Rx = oneshot::Receiver<()>;
const LIM: Duration = Duration::from_secs(5);
const MODEL: &str = "gpt-4o-mini";
const UP_KEY: &str = "sk-upstream-test";
const USAGE: &str = r#"{"prompt_tokens":13,"completion_tokens":7,"total_tokens":20,"prompt_tokens_details":{"cached_tokens":3,"audio_tokens":0},"completion_tokens_details":{"reasoning_tokens":2,"audio_tokens":0,"accepted_prediction_tokens":0,"rejected_prediction_tokens":0}}"#;
const COST: u64 = 10 * 2 + 3 + 7 * 10;
fn ok<T, E: Debug>(r: Result<T, E>) -> Res<T> {
    r.map_err(|e| format!("{e:?}").into())
}
async fn pool_in(c: &mut PgConnection, url: &str, pfx: &str) -> Res<(String, PgPool)> {
    let name = format!("{pfx}_{}", std::process::id());
    let q = sqlx::AssertSqlSafe(format!("CREATE SCHEMA {name}"));
    sqlx::query(q).execute(c).await?;
    let sep = if url.contains('?') { '&' } else { '?' };
    let scoped = format!("{url}{sep}options=-c%20search_path%3D{name}");
    Ok((name, PgPool::connect(&scoped).await?))
}
fn frame(data: &[u8]) -> Vec<u8> {
    [format!("{:x}\r\n", data.len()).as_bytes(), data, b"\r\n"].concat()
}
fn unchunk(mut raw: &[u8]) -> Res<Vec<u8>> {
    let mut out = Vec::new();
    loop {
        let e = raw.windows(2).position(|w| w == b"\r\n").ok_or("sz")?;
        let sz = usize::from_str_radix(std::str::from_utf8(&raw[..e])?.trim(), 16)?;
        raw = &raw[e + 2..];
        if sz == 0 {
            return Ok(out);
        }
        out.extend_from_slice(raw.get(..sz).ok_or("trunc")?);
        raw = raw.get(sz + 2..).ok_or("crlf")?;
    }
}
async fn read_until(s: &mut TcpStream, buf: &mut Vec<u8>, tag: &[u8]) -> Res {
    timeout(LIM, async {
        while !buf.windows(tag.len()).any(|w| w == tag) {
            let mut tmp = [0_u8; 512];
            let n = s.read(&mut tmp).await?;
            assert!(n > 0, "unexpected eof");
            buf.extend_from_slice(&tmp[..n]);
        }
        Ok::<(), std::io::Error>(())
    })
    .await??;
    Ok(())
}
async fn read_req(s: &mut TcpStream) -> Res<(String, Value)> {
    let mut buf = Vec::new();
    read_until(s, &mut buf, b"\r\n\r\n").await?;
    let p = buf.windows(4).position(|w| w == b"\r\n\r\n").ok_or("h")?;
    let head = String::from_utf8(buf[..p].to_vec())?;
    let cl = head.split("\r\n").skip(1).find_map(|l| {
        let (k, v) = l.split_once(':')?;
        k.eq_ignore_ascii_case("content-length").then_some(v.trim())
    });
    let len: usize = cl.map_or(Ok(0), str::parse)?;
    let (mut body, have) = (buf[p + 4..].to_vec(), buf.len() - p - 4);
    body.resize(len.max(have), 0);
    timeout(LIM, s.read_exact(&mut body[have.min(len)..len])).await??;
    Ok((head, serde_json::from_slice(&body[..len])?))
}
fn wire(path: &str, hdrs: &str, body: &str) -> String {
    format!("POST {path} HTTP/1.1\r\nHost: h\r\n{hdrs}Content-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}", body.len())
}
async fn post(addr: SocketAddr, path: &str, h: &str, b: &str) -> Res<(u16, String, Vec<u8>)> {
    let mut s = timeout(LIM, TcpStream::connect(addr)).await??;
    s.write_all(wire(path, h, b).as_bytes()).await?;
    let mut raw = Vec::new();
    timeout(LIM, s.read_to_end(&mut raw)).await??;
    let p = raw.windows(4).position(|w| w == b"\r\n\r\n").ok_or("r")?;
    let head = String::from_utf8(raw[..p].to_vec())?;
    let st = head.split_whitespace().nth(1).ok_or("st")?.parse()?;
    let (rest, chunked) = (&raw[p + 4..], head.to_ascii_lowercase().contains("chunked"));
    let body = if chunked {
        unchunk(rest)?
    } else {
        rest.to_vec()
    };
    Ok((st, head, body))
}
async fn check_err(
    addr: SocketAddr,
    h: &str,
    b: &str,
    want: (u16, &str, &str, Option<&str>),
) -> Res {
    let (status, kind, code, param) = want;
    let (st, head, got) = post(addr, CHAT, h, b).await?;
    let raw = std::str::from_utf8(&got)?;
    assert!(!raw.contains(UP_KEY) && !raw.contains("sk-") && !raw.contains("Authorization"));
    let parsed: Value = serde_json::from_slice(&got)?;
    let msg = parsed["error"]["message"].as_str().ok_or("msg")?;
    assert_ne!(msg, "");
    if let Some(name) = param {
        assert_eq!(msg, format!("parameter `{name}` is not supported"));
    }
    let exp = serde_json::json!({"error":{"message":msg,"type":kind,"param":param,"code":code}});
    assert_eq!((st, parsed), (status, exp));
    let lo = head.to_ascii_lowercase();
    assert!(lo.contains("content-type: application/json"));
    assert_eq!(lo.contains("www-authenticate: bearer"), status == 401);
    Ok(())
}
async fn err_eq(addr: SocketAddr, h: &str, b: &str, want: u16, kind: &str, code: &str) -> Res {
    check_err(addr, h, b, (want, kind, code, None)).await
}
async fn settled_bal(pool: &PgPool, w: &PostgresWallet<SystemClock>, cnt: i64, bal: i64) -> Res {
    let q = "SELECT COUNT(*)::BIGINT FROM holds WHERE account = 'alice' AND state = 'settled'";
    timeout(LIM, async {
        while sqlx::query_scalar::<_, i64>(q).fetch_one(pool).await? != cnt {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        Ok::<(), sqlx::Error>(())
    })
    .await??;
    let a = fixtures::account("alice");
    assert_eq!(ok(w.balance(&a, Currency::Usd).await)?.minor_units, bal);
    Ok(())
}
type Tx = oneshot::Sender<()>;
async fn run_upstream(ln: TcpListener, hits: Arc<AtomicUsize>, g: (Rx, Rx), done: Tx) -> Res {
    let (mut s, _) = ln.accept().await?;
    hits.fetch_add(1, Ordering::SeqCst);
    let (h, v) = read_req(&mut s).await?;
    assert!(h.to_ascii_lowercase().contains("accept: application/json"));
    assert!(h.contains(&format!("Bearer {UP_KEY}")) && v["service_tier"] == "default");
    let ns = format!(r#"{{"id":"chatcmpl-ns","choices":[],"usage":{USAGE}}}"#);
    let ct = "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length:";
    s.write_all(format!("{ct} {}\r\n\r\n{ns}", ns.len()).as_bytes())
        .await?;
    let sh =
        "HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\nTransfer-Encoding: chunked\r\n\r\n";
    for (tag, gate, tx) in [("part1", g.0, None), ("drop1", g.1, Some(done))] {
        let (mut s, _) = ln.accept().await?;
        hits.fetch_add(1, Ordering::SeqCst);
        let (h, v) = read_req(&mut s).await?;
        assert!(h.to_ascii_lowercase().contains("accept: text/event-stream"));
        assert_eq!(v["stream_options"]["include_usage"], true);
        s.write_all(sh.as_bytes()).await?;
        let c1 = format!("data: {{\"choices\":[{{\"delta\":{{\"content\":\"{tag}\"}}}}]}}\n\n");
        s.write_all(&frame(c1.as_bytes())).await?;
        s.flush().await?;
        drop(gate.await);
        let c2 = format!("data: {{\"choices\":[],\"usage\":{USAGE}}}\n\n");
        s.write_all(
            &[
                frame(c2.as_bytes()),
                frame(b"data: [DONE]\n\n"),
                b"0\r\n\r\n".to_vec(),
            ]
            .concat(),
        )
        .await?;
        s.flush().await?;
        if let Some(tx) = tx {
            let _ = tx.send(());
        }
    }
    Ok(())
}
async fn check_rejections(addr: SocketAddr, auth: &str, ns: &str, hits: &AtomicUsize) -> Res {
    let (au, inv, qt) = (
        "authentication_error",
        "invalid_request_error",
        "insufficient_quota",
    );
    err_eq(addr, "", ns, 401, au, "unauthenticated").await?;
    let dup = format!("{auth}Idempotency-Key: a\r\nIdempotency-Key: b\r\n");
    err_eq(addr, &dup, ns, 400, inv, "invalid_idempotency_key").await?;
    let (del, bad) = (
        r#"{"model":"qwen-old","messages":[]}"#,
        "Authorization: Bearer sk-bad\r\n",
    );
    err_eq(addr, bad, del, 401, au, "unauthenticated").await?;
    err_eq(addr, auth, del, 404, inv, "model_not_found").await?;
    let wc = r#"{"model":"GPT-4o-mini","messages":[]}"#;
    err_eq(addr, auth, wc, 404, inv, "model_not_found").await?;
    let audio = format!(r#"{{"model":"{MODEL}","audio":{{}},"messages":[]}}"#);
    check_err(
        addr,
        auth,
        &audio,
        (400, inv, "unsupported_parameter", Some("audio")),
    )
    .await?;
    let big = format!(
        r#"{{"model":"{MODEL}","max_tokens":2000,"messages":[{{"role":"user","content":"hi"}}]}}"#
    );
    err_eq(addr, auth, &big, 402, qt, "insufficient_balance").await?;
    assert_eq!(post(addr, "/admin/v1/keys", auth, "{}").await?.0, 401);
    assert_eq!(hits.load(Ordering::SeqCst), 0);
    Ok(())
}
async fn check_channel_wiring(
    (keys, wallet, ad, up_url): (
        Arc<identity::KeyService<SystemClock>>,
        Arc<PostgresWallet<SystemClock>>,
        relay_openai::OpenAiChat,
        UpstreamUrl,
    ),
    mc: &[ModelConfig],
    (bp, ip, alice): (PgPool, PgPool, &AccountId),
) -> Res {
    let endpoint = ChannelEndpoint::new(up_url, UpstreamKey::new(UP_KEY)?);
    let listener = TcpListener::bind("127.0.0.1:0").await?;
    let url = UpstreamUrl::parse(&format!("http://{}{CHAT}", listener.local_addr()?))?;
    let probe = ChannelEndpoint::new(url, UpstreamKey::new(UP_KEY)?);
    let channels = [
        (fixtures::channel("ch-a"), endpoint),
        (fixtures::channel("probe"), probe),
    ];
    let upstream = HttpUpstream::from_channels(channels, Timeouts::DEFAULT)?;
    let (_, list) = catalog::from_pool_pair(bp.clone()).await?;
    let (_, ct) = identity::from_pool_with_customers(ip, Arc::clone(&wallet)).await?;
    let bare = ChatServices::new(
        Arc::clone(&keys),
        Arc::clone(&wallet),
        ad.clone(),
        upstream.clone(),
        StaticPrices::new(mc),
        NoLimitReport,
        NoLimitReport,
    );
    let bare_routes = bare.list_routes(&fixtures::model(MODEL)).await;
    assert!(bare_routes.is_err());
    assert!(bare.resolve_routes(&fixtures::model(MODEL)).await.is_err());
    let bare_customer = bare.customer_type(alice).await;
    assert!(bare_customer.is_err());
    let ch_svc = ChatServices::new(
        keys,
        Arc::clone(&wallet),
        ad,
        upstream,
        StaticPrices::new(mc),
        NoLimitReport,
        relay_server::chat::JsonReport::new(UnexpectedEvent),
    )
    .with_listings(list)
    .with_customer_types(ct);
    assert!(ch_svc.channel_registered(&fixtures::channel("ch-a")));
    assert!(!ch_svc.channel_registered(&fixtures::channel("ch-b")));
    let routes = ch_svc.list_routes(&fixtures::model(MODEL)).await?;
    assert_eq!(routes.len(), 1);
    assert_eq!(routes[0].channel, fixtures::channel("ch-openai"));
    assert_eq!(
        ch_svc.resolve_routes(&fixtures::model(MODEL)).await?,
        Some(routes)
    );
    assert!(ch_svc
        .list_routes(&fixtures::model("qwen-old"))
        .await
        .is_err());
    assert_eq!(
        ch_svc.resolve_routes(&fixtures::model("qwen-old")).await?,
        None
    );
    assert_eq!(
        ch_svc.model_not_found_error(),
        Some(relay_openai::PrepareError::ModelNotFound)
    );
    assert_eq!(ch_svc.customer_type(alice).await?, CustomerType::Stable);
    relay_server::migrate::migrate_channel_metrics_pool(&bp).await?;
    let tracked = ch_svc.with_metrics(bp.clone()).with_persisting(
        relay_server::billing::PersistingWallet::new(
            wallet,
            relay_server::billing::ActiveHolds::default(),
        ),
        relay_server::chat::ActiveTasks::default(),
    );
    assert_eq!(
        tracked.model_not_found_error(),
        Some(relay_openai::PrepareError::ModelNotFound)
    );
    Box::pin(check_attempt_metrics(&tracked, &bp, listener)).await?;
    check_routing_window(&tracked, &bp).await?;
    Ok(())
}

struct UnexpectedEvent;
impl std::io::Write for UnexpectedEvent {
    fn write(&mut self, event: &[u8]) -> std::io::Result<usize> {
        panic!(
            "unexpected event after successful metric write: {}",
            String::from_utf8_lossy(event)
        );
    }
    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

async fn check_attempt_metrics<
    S: relay_gateway::Services<Upstream = HttpUpstream, Prices = StaticPrices>,
>(
    service: &S,
    pool: &PgPool,
    listener: TcpListener,
) -> Res {
    use billing::ports::Quoted as _;
    use relay_gateway::PriceSource as _;
    use router::ports::ByteStream as _;
    type Sample = (bool, bool, Option<i64>, Option<i64>);
    let channel = fixtures::channel("probe");
    let model = fixtures::model(MODEL);
    let snapshot = service
        .prices()
        .snapshot(&channel, &model, fixtures::at(1))
        .await?;
    let version = snapshot.version();
    let basis = billing::model::PricingBasis::new(
        channel.clone(),
        model.clone(),
        version.id.clone(),
        version.cost,
        version.selling,
        CustomerType::Stable,
        version.effective_at,
    );
    let listener = Arc::new(listener);
    for (index, status) in [200, 200, 503].into_iter().enumerate() {
        let peer = Arc::clone(&listener);
        let (send, wait) = oneshot::channel();
        let server = tokio::spawn(async move {
            let (mut s, _) = peer.accept().await.unwrap();
            read_req(&mut s).await.unwrap();
            let header = format!(
                "HTTP/1.1 {status} Reply\r\nContent-Length: 1\r\nConnection: close\r\n\r\n"
            );
            s.write_all(header.as_bytes()).await.unwrap();
            wait.await.unwrap();
            if index == 1 {
                tokio::time::sleep(Duration::from_millis(15)).await;
            }
            s.write_all(b"x").await.unwrap();
        });
        let attempt = relay_gateway::Dispatch {
            account: &fixtures::account("a"),
            request: &fixtures::request(format!("req-{index}")),
            hold: &fixtures::hold(format!("hold-{index}")),
            channel: &channel,
            upstream_model: &model,
            basis: &basis,
        };
        let mut reply = ok(service.dispatch(attempt, b"{}".to_vec(), false).await)?;
        assert_eq!(reply.status, status);
        if index == 1 {
            reply.body.observe_output(false);
        }
        send.send(()).unwrap();
        assert_eq!(reply.body.next_chunk().await.unwrap()?, b"x");
        server.await?;
        if status == 200 {
            reply.body.observe_output(true);
            service
                .observe_response(version, &reply.body, true, Some(3))
                .await;
        }
    }
    let rows: Vec<Sample> = sqlx::query_as(
        "SELECT counted, failed, output_tokens, output_millis
         FROM router_channel_metric_samples WHERE channel='probe' ORDER BY id",
    )
    .fetch_all(pool)
    .await?;
    assert_eq!(rows.len(), 3);
    assert_eq!(rows[0], (true, false, Some(3), None));
    assert!(matches!(rows[1], (true, false, Some(3), Some(n)) if n > 0));
    assert_eq!(rows[2], (true, true, None, None));
    Ok(())
}

fn routing_candidates() -> [router::model::ChannelCandidate; 3] {
    use relay_gateway::EMPTY_METRICS;
    use router::model::ChannelCandidate;
    let candidate = |channel: &str, minor_units| ChannelCandidate {
        channel: fixtures::channel(channel),
        price: fixtures::usd(minor_units),
        metrics: EMPTY_METRICS,
    };
    [
        candidate("first", 10),
        candidate("second", 2),
        candidate("empty", 1),
    ]
}

async fn check_routing_window<S: relay_gateway::Services>(service: &S, pool: &PgPool) -> Res {
    use relay_gateway::{EMPTY_AVERAGES, EMPTY_METRICS};
    use relay_server::migrate::{insert_channel_metric_sample_pool, ChannelMetricSample};
    use router::model::{ChannelMetrics, ModelAverages};

    let mut candidates = routing_candidates();
    let now = fixtures::at(3_700_000);
    let model = fixtures::model(MODEL);
    let sample = ChannelMetricSample {
        channel: "first",
        model: MODEL,
        recorded_at: 3_700_000,
        counted: true,
        failed: false,
        ttft_millis: Some(200),
        output_tokens: Some(8),
        output_millis: Some(100),
    };
    seed_routing_window(pool, sample).await?;
    let second = ChannelMetricSample {
        recorded_at: 100_001,
        channel: "second",
        ttft_millis: Some(400),
        output_tokens: Some(2),
        ..sample
    };
    insert_channel_metric_sample_pool(pool, second).await?;
    let insufficient = service
        .routing_metrics(&model, &mut candidates, now)
        .await?;
    assert_eq!(insufficient, EMPTY_AVERAGES);
    insert_channel_metric_sample_pool(pool, sample).await?;
    let window = service
        .routing_metrics(&model, &mut candidates, now)
        .await?;
    assert_eq!(
        window,
        ModelAverages {
            ttft_p50_millis: Some(300),
            output_tokens_per_second: Some(77)
        }
    );
    assert_eq!(
        candidates[0].metrics,
        ChannelMetrics {
            requests: 19,
            failures: 0,
            ttft_p50_millis: Some(200),
            output_tokens_per_second: Some(80)
        }
    );
    assert_eq!(candidates[1].metrics.requests, 1);
    assert_eq!(candidates[1].metrics.output_tokens_per_second, Some(20));
    assert_eq!(candidates[2].metrics, EMPTY_METRICS);
    insert_channel_metric_sample_pool(pool, sample).await?;
    let failure = ChannelMetricSample {
        failed: true,
        ttft_millis: None,
        output_tokens: None,
        output_millis: None,
        ..second
    };
    insert_channel_metric_sample_pool(pool, failure).await?;
    let window = service
        .routing_metrics(&model, &mut candidates, now)
        .await?;
    assert_eq!(candidates[1].metrics.failures, 1);
    for kind in [CustomerType::Stable, CustomerType::Quality] {
        assert_eq!(
            service.rank_candidates(kind, &model, &candidates, &window),
            [fixtures::channel("first")]
        );
    }
    let next = service
        .routing_metrics(&model, &mut candidates, fixtures::at(7_300_000))
        .await?;
    assert_eq!(next, EMPTY_AVERAGES);
    assert_eq!(candidates[0].metrics.requests, 1);
    let empty = service
        .routing_metrics(&model, &mut candidates, fixtures::at(7_300_001))
        .await?;
    assert_eq!(empty, EMPTY_AVERAGES);
    assert!(candidates.iter().all(|c| c.metrics == EMPTY_METRICS));
    sqlx::query("DROP TABLE router_channel_metric_samples")
        .execute(pool)
        .await?;
    assert!(service
        .routing_metrics(&model, &mut candidates, now)
        .await
        .is_err());
    Ok(())
}

async fn seed_routing_window(
    pool: &PgPool,
    sample: relay_server::migrate::ChannelMetricSample<'_>,
) -> Res {
    use relay_server::migrate::{insert_channel_metric_sample_pool, ChannelMetricSample};
    for skipped in [
        ChannelMetricSample {
            recorded_at: 100_000,
            ..sample
        },
        ChannelMetricSample {
            recorded_at: 3_700_001,
            ..sample
        },
        ChannelMetricSample {
            counted: false,
            ..sample
        },
        ChannelMetricSample {
            model: "unknown",
            ..sample
        },
    ] {
        insert_channel_metric_sample_pool(pool, skipped).await?;
    }
    for _ in 0..18 {
        insert_channel_metric_sample_pool(pool, sample).await?;
    }
    Ok(())
}

struct AllowCat;
impl supply::ports::Catalog for AllowCat {
    type Error = std::convert::Infallible;
    fn lookup(
        &self,
        m: &ModelId,
    ) -> impl std::future::Future<
        Output = Result<supply::model::ModelRoute, supply::errors::CatalogError<Self::Error>>,
    > + Send {
        std::future::ready(Ok(supply::model::ModelRoute::new(
            m.clone(),
            fixtures::channel("ch-openai"),
            m.clone(),
        )))
    }
}
async fn check_listings_race<S: relay_gateway::Services<Adapter = relay_openai::OpenAiChat>>(
    gw: relay_gateway::RelayGateway<S>,
    bp: &PgPool,
    auth: &str,
) -> Res {
    let rb = Bound::bind(SocketAddr::from(([127, 0, 0, 1], 0))).await?;
    let raddr = rb.local_addr();
    let (rtx, rrx) = oneshot::channel::<()>();
    let rsrv = tokio::spawn(
        rb.serve_chat(None, catalog::Routes::new(AllowCat), gw, async move {
            drop(rrx.await);
        }),
    );
    let del = r#"{"model":"qwen-old","max_tokens":10,"messages":[{"role":"user","content":"hi"}]}"#;
    err_eq(
        raddr,
        auth,
        del,
        404,
        "invalid_request_error",
        "model_not_found",
    )
    .await?;
    bp.close().await;
    err_eq(raddr, auth, del, 503, "server_error", "prices_unavailable").await?;
    let _ = rtx.send(());
    timeout(LIM, rsrv).await???;
    Ok(())
}
#[tokio::test]
async fn chat_completions_end_to_end_with_real_postgres() -> Res {
    let Some(url) = std::env::var("DATABASE_URL").ok().filter(|u| !u.is_empty()) else {
        let no_ci = std::env::var_os("CI").is_none();
        assert!(no_ci, "DATABASE_URL is required in CI");
        return Ok(());
    };
    let mut adm = PgConnection::connect(&url).await?;
    let ((bs, bp), (is, ip)) = (
        pool_in(&mut adm, &url, "cb").await?,
        pool_in(&mut adm, &url, "ci").await?,
    );
    let run: Res = async {
        PostgresWallet::<SystemClock>::migrate(&bp).await?;
        let wallet = Arc::new(PostgresWallet::new(bp.clone(), SystemClock));
        let (cat, list) = catalog::from_pool_pair(bp.clone()).await?;
        for (m, status) in [(MODEL, ListingStatus::Listed), ("qwen-old", ListingStatus::Delisted)] {
            cat.upsert(&CatalogRecord { model: fixtures::model(m), channel: fixtures::channel("ch-openai"), status, max_output_tokens: 4096, updated_at: fixtures::at(1) }).await?;
        }
        let (ks_raw, ct) =
            identity::from_pool_with_customers(ip.clone(), Arc::clone(&wallet)).await?;
        let keys = Arc::new(ks_raw);
        let alice = fixtures::account("alice");
        ok(wallet.open_account(&alice, Currency::Usd).await)?;
        let dep = fixtures::usd(10_000);
        ok(wallet.credit(&alice, &fixtures::credit("d1"), dep).await)?;
        let issued = ok(::identity::ports::KeyLifecycle::issue(&*keys, &alice).await)?;
        let auth = format!("Authorization: Bearer {}\r\n", issued.plaintext.0);
        let ln = TcpListener::bind("127.0.0.1:0").await?;
        let up_url = UpstreamUrl::parse(&format!("http://{}{CHAT}", ln.local_addr()?))?;
        let hits = Arc::new(AtomicUsize::new(0));
        let ((g1t, g1r), (g2t, g2r), (dt, dr)) = (oneshot::channel(), oneshot::channel(), oneshot::channel());
        let up_t = tokio::spawn(run_upstream(ln, Arc::clone(&hits), (g1r, g2r), dt));
        let mc = [
            ModelConfig { id: MODEL.into(), max_output_tokens: 4096, input_minor: 2, cached_minor: 1, output_minor: 10 },
            ModelConfig { id: "qwen-old".into(), max_output_tokens: 4096, input_minor: 2, cached_minor: 1, output_minor: 10 },
        ];
        let ad = relay_openai::OpenAiChat::new(mc.iter().map(ModelConfig::limit))?;
        let endpoint = ChannelEndpoint::new(up_url.clone(), UpstreamKey::new(UP_KEY)?);
        let up = HttpUpstream::from_channels(
            [(fixtures::channel("ch-openai"), endpoint)],
            Timeouts::DEFAULT,
        )?;
        let deps = (Arc::clone(&keys), Arc::clone(&wallet), ad.clone(), up_url);
        let pools = (bp.clone(), ip.clone(), &alice);
        check_channel_wiring(deps, &mc, pools).await?;
        ct.set_customer_type(&alice, CustomerType::Cheapest).await?;
        let svc = ChatServices::new(keys, Arc::clone(&wallet), ad, up, StaticPrices::new(&mc), NoLimitReport, NoLimitReport)
            .with_listings(list)
            .with_customer_types(ct);
        assert_eq!(format!("{svc:?}"), "ChatServices(..)");
        let bound = Bound::bind(SocketAddr::from(([127, 0, 0, 1], 0))).await?;
        let addr = bound.local_addr();
        let (stx, srx) = oneshot::channel::<()>();
        let gw = relay_gateway::RelayGateway::new(svc);
        let gw_race = gw.clone();
        let srv = tokio::spawn(bound.serve_chat(None, catalog::Routes::new(cat), gw, async move { drop(srx.await); }));
        let ns = format!(r#"{{"model":"{MODEL}","max_tokens":100,"messages":[{{"role":"user","content":"hi"}}]}}"#);
        let sr = format!(r#"{{"model":"{MODEL}","stream":true,"max_tokens":100,"messages":[{{"role":"user","content":"hi"}}]}}"#);
        check_rejections(addr, &auth, &ns, &hits).await?;
        let idem = format!("{auth}Idempotency-Key: req-ns\r\n");
        let (st, head, body) = post(addr, CHAT, &idem, &ns).await?;
        assert!(st == 200 && head.to_ascii_lowercase().contains("content-type: application/json"));
        assert_eq!(serde_json::from_slice::<Value>(&body)?["id"], "chatcmpl-ns");
        let want = 10_000 - i64::try_from(COST)?;
        check_settled_replay((addr, &idem, &ns), (&bp, &wallet, &hits), want).await?;
        let mut s1 = timeout(LIM, TcpStream::connect(addr)).await??;
        s1.write_all(wire(CHAT, &auth, &sr).as_bytes()).await?;
        let mut buf = Vec::new();
        read_until(&mut s1, &mut buf, b"\"part1\"").await?;
        g1t.send(()).map_err(|()| "g1")?;
        timeout(LIM, s1.read_to_end(&mut buf)).await??;
        let sep = buf.windows(4).position(|w| w == b"\r\n\r\n").ok_or("s")?;
        let sh = String::from_utf8(buf[..sep].to_vec())?.to_ascii_lowercase();
        assert!(sh.starts_with("http/1.1 200") && sh.contains("text/event-stream") && sh.contains("no-cache"));
        let sse = String::from_utf8(unchunk(&buf[sep + 4..])?)?;
        assert!(sse.contains("\"part1\"") && sse.ends_with("data: [DONE]\n\n"));
        settled_bal(&bp, &wallet, 2, 10_000 - i64::try_from(COST * 2)?).await?;
        let mut s2 = timeout(LIM, TcpStream::connect(addr)).await??;
        s2.write_all(wire(CHAT, &auth, &sr).as_bytes()).await?;
        let mut db = Vec::new();
        read_until(&mut s2, &mut db, b"\"drop1\"").await?;
        drop(s2);
        tokio::time::sleep(Duration::from_millis(50)).await;
        g2t.send(()).map_err(|()| "g2")?;
        timeout(LIM, dr).await??;
        settled_bal(&bp, &wallet, 3, 10_000 - i64::try_from(COST * 3)?).await?;
        assert_eq!(hits.load(Ordering::SeqCst), 3);
        check_listings_race(gw_race, &bp, &auth).await?;
        err_eq(addr, &auth, &ns, 503, "server_error", "catalog_unavailable").await?;
        let _ = stx.send(());
        timeout(LIM, srv).await???;
        timeout(LIM, up_t).await???;
        Ok(())
    }
    .await;
    tokio::join!(ip.close(), bp.close());
    let drop_q = sqlx::AssertSqlSafe(format!("DROP SCHEMA IF EXISTS {is}, {bs} CASCADE"));
    sqlx::query(drop_q).execute(&mut adm).await?;
    adm.close().await?;
    run
}

struct GatewayFixture {
    active: relay_server::billing::ActiveHolds,
    bp: PgPool,
    ip: PgPool,
    bs: String,
    is: String,
    wallet: Arc<PostgresWallet<SystemClock>>,
    addr: SocketAddr,
    auth: String,
    stx: Tx,
    srv: tokio::task::JoinHandle<Result<(), relay_server::ServeError>>,
}

async fn start_gateway(
    adm: &mut PgConnection,
    url: &str,
    (bpfx, ipfx): (&str, &str),
    deposit: u64,
    up_addr: SocketAddr,
) -> Res<GatewayFixture> {
    let ((bs, bp), (is, ip)) = (
        pool_in(adm, url, bpfx).await?,
        pool_in(adm, url, ipfx).await?,
    );
    let init: Res<GatewayFixture> = async {
        PostgresWallet::<SystemClock>::migrate(&bp).await?;
        let wallet = Arc::new(PostgresWallet::new(bp.clone(), SystemClock));
        let (cat, list) = catalog::from_pool_pair(bp.clone()).await?;
        cat.upsert(&CatalogRecord {
            model: fixtures::model(MODEL),
            channel: fixtures::channel("ch-openai"),
            status: ListingStatus::Listed,
            max_output_tokens: 4096,
            updated_at: fixtures::at(1),
        })
        .await?;
        let (ks_raw, ct) =
            identity::from_pool_with_customers(ip.clone(), Arc::clone(&wallet)).await?;
        let keys = Arc::new(ks_raw);
        let alice = fixtures::account("alice");
        ok(wallet.open_account(&alice, Currency::Usd).await)?;
        ok(wallet
            .credit(&alice, &fixtures::credit("d1"), fixtures::usd(deposit))
            .await)?;
        let issued = ok(::identity::ports::KeyLifecycle::issue(&*keys, &alice).await)?;
        let auth = format!("Authorization: Bearer {}\r\n", issued.plaintext.0);
        let mc = [ModelConfig {
            id: MODEL.into(),
            max_output_tokens: 4096,
            input_minor: 2,
            cached_minor: 1,
            output_minor: 10,
        }];
        let ad = relay_openai::OpenAiChat::new([mc[0].limit()])?;
        let ep = ChannelEndpoint::new(
            UpstreamUrl::parse(&format!("http://{up_addr}{CHAT}"))?,
            UpstreamKey::new(UP_KEY)?,
        );
        let up =
            HttpUpstream::from_channels([(fixtures::channel("ch-openai"), ep)], Timeouts::DEFAULT)?;
        let active = relay_server::billing::ActiveHolds::default();
        let svc = ChatServices::new(
            keys,
            Arc::clone(&wallet),
            ad,
            up,
            StaticPrices::new(&mc),
            NoLimitReport,
            NoLimitReport,
        )
        .with_listings(list)
        .with_customer_types(ct)
        .with_active_holds(active.clone());
        let bound = Bound::bind(SocketAddr::from(([127, 0, 0, 1], 0))).await?;
        let addr = bound.local_addr();
        let (stx, srx) = oneshot::channel::<()>();
        let srv = tokio::spawn(bound.serve_chat(
            None,
            catalog::Routes::new(cat),
            relay_gateway::RelayGateway::new(svc),
            async move {
                drop(srx.await);
            },
        ));
        Ok(GatewayFixture {
            active,
            bp: bp.clone(),
            ip: ip.clone(),
            bs: bs.clone(),
            is: is.clone(),
            wallet,
            addr,
            auth,
            stx,
            srv,
        })
    }
    .await;
    if init.is_err() {
        tokio::join!(ip.close(), bp.close());
        let dq = sqlx::AssertSqlSafe(format!("DROP SCHEMA IF EXISTS {is}, {bs} CASCADE"));
        let _ = sqlx::query(dq).execute(adm).await;
    }
    init
}

async fn teardown_gateway(fx: GatewayFixture, adm: &mut PgConnection) -> Res {
    let _ = fx.stx.send(());
    let srv_res = timeout(LIM, fx.srv).await;
    tokio::join!(fx.ip.close(), fx.bp.close());
    let dq = sqlx::AssertSqlSafe(format!(
        "DROP SCHEMA IF EXISTS {}, {} CASCADE",
        fx.is, fx.bs
    ));
    sqlx::query(dq).execute(adm).await?;
    srv_res???;
    Ok(())
}

async fn balance_row(pool: &PgPool) -> Res<(i64, i64, i64)> {
    Ok(sqlx::query_as(
        "SELECT available, held, deposited FROM balances WHERE account = 'alice' AND currency = 'usd'",
    )
    .fetch_one(pool)
    .await?)
}

async fn entries_count(pool: &PgPool) -> Res<i64> {
    Ok(sqlx::query_scalar("SELECT COUNT(*)::BIGINT FROM entries")
        .fetch_one(pool)
        .await?)
}

async fn check_settled_replay(
    (addr, idem, body): (SocketAddr, &str, &str),
    (pool, wallet, hits): (&PgPool, &PostgresWallet<SystemClock>, &AtomicUsize),
    want_bal: i64,
) -> Res {
    settled_bal(pool, wallet, 1, want_bal).await?;
    let before_entries = entries_count(pool).await?;
    err_eq(
        addr,
        idem,
        body,
        409,
        "invalid_request_error",
        "duplicate_request",
    )
    .await?;
    settled_bal(pool, wallet, 1, want_bal).await?;
    assert_eq!(entries_count(pool).await?, before_entries);
    assert_eq!(hits.load(Ordering::SeqCst), 1);
    Ok(())
}

#[tokio::test]
async fn concurrent_holds_allow_only_one_within_balance_over_http() -> Res {
    let Some(url) = std::env::var("DATABASE_URL").ok().filter(|u| !u.is_empty()) else {
        assert!(
            std::env::var_os("CI").is_none(),
            "DATABASE_URL is required in CI"
        );
        return Ok(());
    };
    let ln = TcpListener::bind("127.0.0.1:0").await?;
    let up_addr = ln.local_addr()?;
    let body = format!(
        r#"{{"model":"{MODEL}","max_tokens":100,"messages":[{{"role":"user","content":"hi"}}]}}"#
    );
    let hold_amt = u64::try_from(body.len())? * 2 + 100 * 10;
    let deposit: u64 = 2_000;
    assert!(hold_amt <= deposit && deposit < hold_amt * 2);
    let mut adm = PgConnection::connect(&url).await?;
    let fx = start_gateway(&mut adm, &url, ("cc_b", "cc_i"), deposit, up_addr).await?;
    let hits = Arc::new(AtomicUsize::new(0));
    let ((arrived_tx, arrived_rx), (go_tx, go_rx)) = (oneshot::channel(), oneshot::channel());
    let up_hits = Arc::clone(&hits);
    let up_t = tokio::spawn(async move {
        let (mut stream, _) = timeout(LIM, ln.accept()).await??;
        up_hits.fetch_add(1, Ordering::SeqCst);
        let _ = read_req(&mut stream).await?;
        let _ = arrived_tx.send(());
        drop(go_rx.await);
        let payload = format!(r#"{{"id":"chatcmpl-conc","choices":[],"usage":{USAGE}}}"#);
        let resp = format!("HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{payload}", payload.len());
        stream.write_all(resp.as_bytes()).await?;
        Ok::<(), Box<dyn Error + Send + Sync>>(())
    });
    let run: Res = async {
        let (hdr1, hdr2) = (format!("{}Idempotency-Key: conc-1\r\n", fx.auth), format!("{}Idempotency-Key: conc-2\r\n", fx.auth));
        let (addr1, body1, addr2, body2) = (fx.addr, body.clone(), fx.addr, body);
        let mut req1 = tokio::spawn(async move { post(addr1, CHAT, &hdr1, &body1).await });
        let mut req2 = tokio::spawn(async move { post(addr2, CHAT, &hdr2, &body2).await });
        timeout(LIM, arrived_rx).await??;
        let (loser_res, winner_task) = timeout(LIM, async {
            tokio::select! {
                res = &mut req1 => (res, req2),
                res = &mut req2 => (res, req1),
            }
        })
        .await?;
        let (lost_st, _, lost_body) = loser_res??;
        let lost_json: Value = serde_json::from_slice(&lost_body)?;
        assert_eq!((lost_st, lost_json["error"]["type"].as_str(), lost_json["error"]["code"].as_str()), (402, Some("insufficient_quota"), Some("insufficient_balance")));
        let (open_cnt, open_sum): (i64, i64) = sqlx::query_as(
            "SELECT COUNT(*)::BIGINT, COALESCE(SUM(amount), 0)::BIGINT FROM holds WHERE account = 'alice' AND state = 'open'",
        )
        .fetch_one(&fx.bp)
        .await?;
        let (hold_i64, dep_i64) = (i64::try_from(hold_amt)?, i64::try_from(deposit)?);
        assert_eq!((open_cnt, open_sum), (1, hold_i64));
        assert_eq!(balance_row(&fx.bp).await?, (dep_i64 - hold_i64, hold_i64, dep_i64));
        assert!(open_sum <= dep_i64 && hits.load(Ordering::SeqCst) == 1);
        let _ = go_tx.send(());
        let (win_st, _, win_body) = timeout(LIM, winner_task).await???;
        assert_eq!(win_st, 200);
        assert_eq!(serde_json::from_slice::<Value>(&win_body)?["id"], "chatcmpl-conc");
        settled_bal(&fx.bp, &fx.wallet, 1, i64::try_from(deposit - COST)?).await?;
        let (total_cnt, total_held_sum): (i64, i64) = sqlx::query_as(
            "SELECT COUNT(*)::BIGINT, COALESCE(SUM(amount), 0)::BIGINT FROM holds WHERE account = 'alice'",
        )
        .fetch_one(&fx.bp)
        .await?;
        assert_eq!((total_cnt, total_held_sum), (1, hold_i64));
        assert_eq!(balance_row(&fx.bp).await?, (dep_i64 - i64::try_from(COST)?, 0, dep_i64));
        assert_eq!(hits.load(Ordering::SeqCst), 1);
        timeout(LIM, up_t).await???;
        Ok(())
    }
    .await;
    let clean = teardown_gateway(fx, &mut adm).await;
    adm.close().await?;
    run?;
    clean
}

async fn assert_release_idempotent(
    fx: &GatewayFixture,
    req_id: &str,
    body: &str,
    hits: &AtomicUsize,
    want_hits: usize,
    deposit: i64,
) -> Res {
    let (state, token): (String, String) = sqlx::query_as(
        "SELECT state, hold_token FROM holds WHERE account = 'alice' AND request = $1",
    )
    .bind(req_id)
    .fetch_one(&fx.bp)
    .await?;
    assert_eq!(state, "released");
    assert_eq!(balance_row(&fx.bp).await?, (deposit, 0, deposit));
    let before_entries = entries_count(&fx.bp).await?;
    let hdr = format!("{}Idempotency-Key: {req_id}\r\n", fx.auth);
    err_eq(
        fx.addr,
        &hdr,
        body,
        409,
        "invalid_request_error",
        "duplicate_request",
    )
    .await?;
    assert_eq!(hits.load(Ordering::SeqCst), want_hits);
    assert_eq!(balance_row(&fx.bp).await?, (deposit, 0, deposit));
    assert_eq!(entries_count(&fx.bp).await?, before_entries);
    let alice = fixtures::account("alice");
    let dup = fx
        .wallet
        .release(&alice, &fixtures::request(req_id), &fixtures::hold(token))
        .await;
    assert!(matches!(
        dup,
        Err(WalletError::Rejected(BillingRejection::AlreadyReleased))
    ));
    assert_eq!(
        ok(fx.wallet.balance(&alice, Currency::Usd).await)?.minor_units,
        deposit
    );
    assert_eq!(balance_row(&fx.bp).await?, (deposit, 0, deposit));
    assert_eq!(entries_count(&fx.bp).await?, before_entries);
    Ok(())
}

#[tokio::test]
async fn upstream_failure_release_and_replay_do_not_double_credit_over_http() -> Res {
    let Some(url) = std::env::var("DATABASE_URL").ok().filter(|u| !u.is_empty()) else {
        assert!(
            std::env::var_os("CI").is_none(),
            "DATABASE_URL is required in CI"
        );
        return Ok(());
    };
    let ln = TcpListener::bind("127.0.0.1:0").await?;
    let up_addr = ln.local_addr()?;
    let deposit: u64 = 10_000;
    let mut adm = PgConnection::connect(&url).await?;
    let fx = start_gateway(&mut adm, &url, ("cr_b", "cr_i"), deposit, up_addr).await?;
    let hits = Arc::new(AtomicUsize::new(0));
    let up_hits = Arc::clone(&hits);
    let up_t = tokio::spawn(async move {
        {
            let (mut s1, _) = timeout(LIM, ln.accept()).await??;
            up_hits.fetch_add(1, Ordering::SeqCst);
            let _ = read_req(&mut s1).await?;
            s1.write_all(b"HTTP/1.1 500 Internal Server Error\r\nContent-Type: application/json\r\nContent-Length: 4\r\nConnection: close\r\n\r\nfail")
                .await?;
        }
        let (mut s2, _) = timeout(LIM, ln.accept()).await??;
        up_hits.fetch_add(1, Ordering::SeqCst);
        let _ = read_req(&mut s2).await?;
        drop(s2);
        Ok::<(), Box<dyn Error + Send + Sync>>(())
    });
    let body = format!(
        r#"{{"model":"{MODEL}","max_tokens":100,"messages":[{{"role":"user","content":"hi"}}]}}"#
    );
    let run: Res = async {
        let h500 = format!("{}Idempotency-Key: req-rel-500\r\n", fx.auth);
        let (st500, _, resp500) = post(fx.addr, CHAT, &h500, &body).await?;
        assert_eq!((st500, resp500.as_slice()), (500, b"fail".as_slice()));
        let dep_i64 = i64::try_from(deposit)?;
        assert_release_idempotent(&fx, "req-rel-500", &body, &hits, 1, dep_i64).await?;
        let heof = format!("{}Idempotency-Key: req-rel-eof\r\n", fx.auth);
        err_eq(fx.addr, &heof, &body, 502, "server_error", "upstream_error").await?;
        assert_release_idempotent(&fx, "req-rel-eof", &body, &hits, 2, dep_i64).await?;
        timeout(LIM, up_t).await???;
        Ok(())
    }
    .await;
    let clean = teardown_gateway(fx, &mut adm).await;
    adm.close().await?;
    run?;
    clean
}

#[tokio::test]
async fn actual_cost_above_hold_posts_once_and_blocks_new_requests_in_debt() -> Res {
    let url = std::env::var("DATABASE_URL")?;
    let mut admin = PgConnection::connect(&url).await?;
    let listener = TcpListener::bind("127.0.0.1:0").await?;
    let fx = start_gateway(
        &mut admin,
        &url,
        ("over_b", "over_i"),
        2_000,
        listener.local_addr()?,
    )
    .await?;
    let upstream = tokio::spawn(async move {
        let (mut socket, _) = timeout(LIM, listener.accept()).await??;
        let _ = read_req(&mut socket).await?;
        let mut usage: Value = serde_json::from_str(USAGE)?;
        usage["completion_tokens"] = 200.into();
        usage["total_tokens"] = 213.into();
        let payload = serde_json::json!({"choices":[],"usage":usage}).to_string();
        let response = format!("HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{payload}", payload.len());
        socket.write_all(response.as_bytes()).await?;
        Ok::<(), Box<dyn Error + Send + Sync>>(())
    });
    let run: Res = async {
        let body = format!(r#"{{"model":"{MODEL}","max_tokens":100,"messages":[{{"role":"user","content":"hi"}}]}}"#);
        let header = format!("{}Idempotency-Key: over\r\n", fx.auth);
        assert_eq!(post(fx.addr, CHAT, &header, &body).await?.0, 200);
        timeout(LIM, upstream).await???;
        settled_bal(&fx.bp, &fx.wallet, 1, -23).await?;
        assert_eq!(balance_row(&fx.bp).await?, (-23, 0, 2_000));
        let row: (i64, i64, i64) = sqlx::query_as(
            "SELECT COUNT(*) FILTER (WHERE account_kind='revenue'), \
             SUM(amount) FILTER (WHERE account_kind='revenue')::bigint, \
             SUM(CASE WHEN direction='debit' THEN amount ELSE -amount END)::bigint \
             FROM entries WHERE reference_kind='request' AND reference='over'",
        ).fetch_one(&fx.bp).await?;
        assert_eq!(row, (1, 2_023, 0));
        let before = entries_count(&fx.bp).await?;
        err_eq(fx.addr, &fx.auth, &body, 402, "insufficient_quota", "insufficient_balance").await?;
        assert_eq!(entries_count(&fx.bp).await?, before);
        assert_eq!(balance_row(&fx.bp).await?, (-23, 0, 2_000));
        Ok(())
    }.await;
    let clean = teardown_gateway(fx, &mut admin).await;
    admin.close().await?;
    run?;
    clean
}

async fn assert_billing_response(
    fx: &GatewayFixture,
    listener: &TcpListener,
    id: &str,
    streaming: bool,
    payload: &str,
) -> Res<i64> {
    let body = format!(
        r#"{{"model":"{MODEL}","stream":{streaming},"max_tokens":100,"messages":[{{"role":"user","content":"{id}"}}]}}"#
    );
    let header = format!("{}Idempotency-Key: {id}\r\n", fx.auth);
    let (kind, content) = if streaming {
        (
            "text/event-stream",
            format!("data: {payload}\n\ndata: [DONE]\n\n"),
        )
    } else {
        ("application/json", payload.to_owned())
    };
    let serve = async {
        let (mut socket, _) = timeout(LIM, listener.accept()).await??;
        let (_, req) = read_req(&mut socket).await?;
        assert_eq!(req["messages"][0]["content"], id);
        let response = format!("HTTP/1.1 200 OK\r\nContent-Type: {kind}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{content}", content.len());
        timeout(LIM, socket.write_all(response.as_bytes())).await??;
        Ok::<(), Box<dyn Error + Send + Sync>>(())
    };
    let ((), (status, _, received)) = tokio::try_join!(serve, post(fx.addr, CHAT, &header, &body))?;
    assert_eq!(status, 200);
    assert_eq!(received, content.as_bytes());
    let account = fixtures::account("alice");
    let request = fixtures::request(id);
    timeout(LIM, async {
        while fx.active.contains(&account, &request) {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await?;
    err_eq(
        fx.addr,
        &header,
        &body,
        409,
        "invalid_request_error",
        "duplicate_request",
    )
    .await?;
    Ok(i64::try_from(body.len())? * 2 + 100 * 10)
}

#[tokio::test]
async fn conflicting_usage_keeps_funds_pending_and_valid_response_still_posts() -> Res {
    let url = std::env::var("DATABASE_URL")?;
    let mut admin = PgConnection::connect(&url).await?;
    let listener = TcpListener::bind("127.0.0.1:0").await?;
    let fx = start_gateway(
        &mut admin,
        &url,
        ("wire_b", "wire_i"),
        10_000,
        listener.local_addr()?,
    )
    .await?;
    let run: Res = async {
        let conflicting = format!(r#"{{"usage":null,"usage":{USAGE}}}"#);
        let ambiguous_cache = USAGE.replace(r#""cached_tokens":3"#, r#""cached_tokens":9,"cached_tokens":3"#);
        let nested = format!(r#"{{"usage":{ambiguous_cache}}}"#);
        let valid = format!(r#"{{"usage":{USAGE}}}"#);
        let qiniu = r#"{"usage":{"prompt_tokens":86,"completion_tokens":21,"total_tokens":107,"prompt_tokens_details":{},"completion_tokens_details":{"reasoning_tokens":19}}}"#;
        let first = assert_billing_response(&fx, &listener, "json", false, &conflicting).await?;
        let second = assert_billing_response(&fx, &listener, "sse", true, &nested).await?;
        let _ = assert_billing_response(&fx, &listener, "valid", true, &valid).await?;
        let _ = assert_billing_response(&fx, &listener, "qiniu", false, qiniu).await?;
        let holds: Vec<(String, String)> = sqlx::query_as(
            "SELECT request, state FROM holds WHERE account='alice' ORDER BY request",
        ).fetch_all(&fx.bp).await?;
        assert_eq!(holds, [
            ("json".into(), "open".into()),
            ("qiniu".into(), "settled".into()),
            ("sse".into(), "open".into()),
            ("valid".into(), "settled".into()),
        ]);
        let charged: Vec<(String, i64)> = sqlx::query_as(
            "SELECT reference, amount FROM entries WHERE account_kind='revenue' ORDER BY reference",
        ).fetch_all(&fx.bp).await?;
        let cost = i64::try_from(COST)?;
        let qiniu_cost = 86 * 2 + 21 * 10;
        assert_eq!(charged, [("qiniu".into(), qiniu_cost), ("valid".into(), cost)]);
        assert_eq!(balance_row(&fx.bp).await?, (10_000 - first - second - cost - qiniu_cost, first + second, 10_000));
        let net: i64 = sqlx::query_scalar(
            "SELECT SUM(CASE WHEN direction='debit' THEN amount ELSE -amount END)::bigint FROM entries",
        ).fetch_one(&fx.bp).await?;
        assert_eq!(net, 0);
        Ok(())
    }.await;
    let clean = teardown_gateway(fx, &mut admin).await;
    admin.close().await?;
    run?;
    clean
}
