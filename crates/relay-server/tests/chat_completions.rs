#![forbid(unsafe_code)]
#![deny(warnings)]

use std::{
    error::Error,
    fmt::Debug,
    future::{ready, Future},
    net::SocketAddr,
    sync::{
        atomic::{AtomicU64, AtomicUsize, Ordering},
        Arc,
    },
    time::Duration,
};

use ::identity::{
    model::{Admission, RequestsPerMinute},
    ports::{KeyLifecycle, RateLimiter},
};
use billing::{
    model::ModelUsage,
    ports::{Pricing, Wallet},
};
use billing_postgres::PostgresWallet;
use kernel::model::{AccountId, ChannelId, CreditId, Currency, KeyId, ModelId, Money, UnixMillis};
use relay_gateway::{
    Fault, MeterFailed, PriceSource, RelayGateway, Report, Shortfall, UsageUnreadableRatio,
};
use relay_http::{HttpUpstream, UpstreamKey, UpstreamUrl};
use relay_openai::{ModelLimit, OpenAiChat};
use relay_server::{
    billing::SystemClock,
    catalog::{self, Routes},
    chat::{ChatServices, CHAT_COMPLETIONS_PATH as CHAT},
    identity, Bound,
};
use runtime::events::{SettlementCapped, UsageUnreadable};
use serde_json::Value;
use sqlx::{postgres::PgPoolOptions, Connection, PgConnection, PgPool};
use supply_postgres::{CatalogRecord, ListingStatus};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::{TcpListener, TcpStream},
    sync::oneshot,
    time::timeout,
};

type Res<T = ()> = Result<T, Box<dyn Error + Send + Sync>>;
const LIM: Duration = Duration::from_secs(5);
const MODEL: &str = "gpt-4o-mini";
const UP_KEY: &str = "sk-upstream-test";
const USAGE: &str = r#"{"prompt_tokens":13,"completion_tokens":7,"total_tokens":20,"prompt_tokens_details":{"cached_tokens":3,"audio_tokens":0},"completion_tokens_details":{"reasoning_tokens":2,"audio_tokens":0,"accepted_prediction_tokens":0,"rejected_prediction_tokens":0}}"#;
const COST: u64 = 10 * 2 + 3 + 7 * 10;

fn ok<T, E: Debug>(r: Result<T, E>) -> Res<T> {
    r.map_err(|e| format!("{e:?}").into())
}
async fn admin_sql(url: &str, sql: String) -> Res {
    let mut c = PgConnection::connect(url).await?;
    sqlx::query(sqlx::AssertSqlSafe(sql))
        .execute(&mut c)
        .await?;
    c.close().await?;
    Ok(())
}
async fn pool_in(url: &str, pfx: &str) -> Res<(String, PgPool)> {
    static N: AtomicU64 = AtomicU64::new(0);
    let name = format!(
        "{pfx}_{}_{:x}",
        std::process::id(),
        N.fetch_add(1, Ordering::Relaxed)
    );
    admin_sql(url, format!("CREATE SCHEMA {name}")).await?;
    let set = format!("SET search_path TO {name}");
    let pool = PgPoolOptions::new()
        .max_connections(4)
        .after_connect(move |c, _| {
            let q = set.clone();
            Box::pin(async move {
                sqlx::query(sqlx::AssertSqlSafe(q)).execute(&mut *c).await?;
                Ok(())
            })
        })
        .connect(url)
        .await?;
    Ok((name, pool))
}
#[derive(Clone, Copy)]
struct Stub;
impl RateLimiter for Stub {
    type Error = &'static str;
    fn admit(
        &self,
        _: &KeyId,
        _: RequestsPerMinute,
        _: UnixMillis,
    ) -> impl Future<Output = Result<Admission, Self::Error>> + Send {
        ready(Ok(Admission::Allowed))
    }
}
impl Pricing for Stub {
    type Usage = ModelUsage;
    type Error = &'static str;
    fn price(&self, u: &ModelUsage) -> Result<Money, Self::Error> {
        let t = u.tokens;
        let m = t.input_tokens * 2 + t.cached_input_tokens + t.output_tokens * 10;
        Ok(Money {
            currency: Currency::Usd,
            minor_units: m,
        })
    }
}
impl PriceSource for Stub {
    type Prices = Self;
    type Error = &'static str;
    fn snapshot(&self) -> impl Future<Output = Result<Self, Self::Error>> + Send {
        ready(Ok(*self))
    }
}
impl Report for Stub {
    fn usage_unreadable(&self, _: &UsageUnreadable) {}
    fn usage_unreadable_ratio(&self, _: &UsageUnreadableRatio) {}
    fn settlement_capped(&self, _: &SettlementCapped, _: Shortfall) {}
    fn meter_failed(&self, _: &MeterFailed) {}
    fn fault(&self, _: &Fault) {}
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
    let mut len = 0_usize;
    for l in head.split("\r\n").skip(1) {
        if let Some((k, v)) = l.split_once(':') {
            if k.eq_ignore_ascii_case("content-length") {
                len = v.trim().parse()?;
            }
        }
    }
    let mut body = buf[p + 4..].to_vec();
    while body.len() < len {
        let mut tmp = vec![0_u8; len - body.len()];
        let n = timeout(LIM, s.read(&mut tmp)).await??;
        assert!(n > 0, "truncated req");
        body.extend_from_slice(&tmp[..n]);
    }
    Ok((head, serde_json::from_slice(&body)?))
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
    let rest = &raw[p + 4..];
    let body = if head
        .to_ascii_lowercase()
        .contains("transfer-encoding: chunked")
    {
        unchunk(rest)?
    } else {
        rest.to_vec()
    };
    Ok((st, head, body))
}
async fn err_eq(addr: SocketAddr, h: &str, b: &str, want: u16, code: &str) -> Res {
    let (st, head, got) = post(addr, CHAT, h, b).await?;
    assert_eq!(
        (st, got),
        (want, format!("{{\"code\":\"{code}\"}}").into_bytes())
    );
    if want == 401 {
        assert!(head
            .to_ascii_lowercase()
            .contains("www-authenticate: bearer"));
    }
    Ok(())
}
async fn settled_bal(pool: &PgPool, w: &PostgresWallet<SystemClock>, cnt: i64, bal: u64) -> Res {
    let q = "SELECT COUNT(*)::BIGINT FROM holds WHERE account = 'alice' AND state = 'settled'";
    timeout(LIM, async {
        while sqlx::query_scalar::<_, i64>(q).fetch_one(pool).await? != cnt {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        Ok::<(), sqlx::Error>(())
    })
    .await??;
    let a = AccountId("alice".into());
    assert_eq!(ok(w.balance(&a, Currency::Usd).await)?.minor_units, bal);
    Ok(())
}
async fn run_upstream(
    ln: TcpListener,
    hits: Arc<AtomicUsize>,
    g1: oneshot::Receiver<()>,
    g2: oneshot::Receiver<()>,
    done: oneshot::Sender<()>,
) -> Res {
    let (mut s, _) = ln.accept().await?;
    hits.fetch_add(1, Ordering::SeqCst);
    let (h, v) = read_req(&mut s).await?;
    assert!(h.to_ascii_lowercase().contains("accept: application/json"));
    assert!(h.contains(&format!("Bearer {UP_KEY}")) && v["service_tier"] == "default");
    let ns = format!(r#"{{"id":"chatcmpl-ns","choices":[],"usage":{USAGE}}}"#);
    let r = format!(
        "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\n\r\n{ns}",
        ns.len()
    );
    s.write_all(r.as_bytes()).await?;
    let sh =
        b"HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\nTransfer-Encoding: chunked\r\n\r\n";
    for (tag, gate, tx) in [("part1", g1, None), ("drop1", g2, Some(done))] {
        let (mut s, _) = ln.accept().await?;
        hits.fetch_add(1, Ordering::SeqCst);
        let (h, v) = read_req(&mut s).await?;
        assert!(h.to_ascii_lowercase().contains("accept: text/event-stream"));
        assert_eq!(v["stream_options"]["include_usage"], true);
        s.write_all(sh).await?;
        let c1 = format!("data: {{\"choices\":[{{\"delta\":{{\"content\":\"{tag}\"}}}}]}}\n\n");
        s.write_all(&frame(c1.as_bytes())).await?;
        s.flush().await?;
        drop(gate.await);
        let c2 = format!("data: {{\"choices\":[],\"usage\":{USAGE}}}\n\n");
        s.write_all(&frame(c2.as_bytes())).await?;
        s.write_all(&frame(b"data: [DONE]\n\n")).await?;
        s.write_all(b"0\r\n\r\n").await?;
        s.flush().await?;
        if let Some(tx) = tx {
            let _ = tx.send(());
        }
    }
    Ok(())
}
async fn check_rejections(addr: SocketAddr, auth: &str, ns: &str, hits: &AtomicUsize) -> Res {
    err_eq(addr, "", ns, 401, "unauthenticated").await?;
    let dup = format!("{auth}Idempotency-Key: a\r\nIdempotency-Key: b\r\n");
    err_eq(addr, &dup, ns, 400, "invalid_idempotency_key").await?;
    let del = r#"{"model":"qwen-old","messages":[]}"#;
    let bad = "Authorization: Bearer sk-bad\r\n";
    err_eq(addr, bad, del, 401, "unauthenticated").await?;
    err_eq(addr, auth, del, 404, "model_not_found").await?;
    let wrong_case = r#"{"model":"GPT-4o-mini","messages":[]}"#;
    err_eq(addr, auth, wrong_case, 404, "model_not_found").await?;
    let big = format!(r#"{{"model":"{MODEL}","max_tokens":2000,"messages":[]}}"#);
    err_eq(addr, auth, &big, 402, "insufficient_balance").await?;
    assert_eq!(post(addr, "/admin/v1/keys", auth, "{}").await?.0, 401);
    assert_eq!(hits.load(Ordering::SeqCst), 0);
    Ok(())
}
#[tokio::test]
async fn chat_completions_end_to_end_with_real_postgres() -> Res {
    let Some(url) = std::env::var("DATABASE_URL").ok().filter(|u| !u.is_empty()) else {
        assert!(
            std::env::var_os("CI").is_none(),
            "DATABASE_URL is required in CI"
        );
        return Ok(());
    };
    let (bs, bp) = pool_in(&url, "cb").await?;
    let (is, ip) = pool_in(&url, "ci").await?;
    let run: Res = async {
        PostgresWallet::<SystemClock>::migrate(&bp).await?;
        let wallet = Arc::new(PostgresWallet::new(bp.clone(), SystemClock));
        let cat = catalog::from_pool(bp.clone()).await?;
        for (m, st) in [(MODEL, ListingStatus::Listed), ("qwen-old", ListingStatus::Delisted)] {
            cat.upsert(&CatalogRecord {
                model: ModelId(m.into()),
                channel: ChannelId("ch-openai".into()),
                status: st,
                max_output_tokens: 4096,
                updated_at: UnixMillis(1),
            })
            .await?;
        }
        let keys = Arc::new(identity::from_pool(ip.clone(), Arc::clone(&wallet)).await?);
        let alice = AccountId("alice".into());
        ok(wallet.open_account(&alice, Currency::Usd).await)?;
        let dep = Money { currency: Currency::Usd, minor_units: 10_000 };
        ok(wallet.credit(&alice, &CreditId("d1".into()), dep).await)?;
        let auth = format!("Authorization: Bearer {}\r\n", ok(keys.issue(&alice).await)?.plaintext.0);
        let ln = TcpListener::bind("127.0.0.1:0").await?;
        let up_url = UpstreamUrl::parse(&format!("http://{}{CHAT}", ln.local_addr()?))?;
        let hits = Arc::new(AtomicUsize::new(0));
        let ((g1t, g1r), (g2t, g2r), (dt, dr)) = (oneshot::channel(), oneshot::channel(), oneshot::channel());
        let up_t = tokio::spawn(run_upstream(ln, Arc::clone(&hits), g1r, g2r, dt));
        let lim = ModelLimit { model: ModelId(MODEL.into()), max_output_tokens: 4096 };
        let svc = ChatServices::new(keys, Arc::clone(&wallet), OpenAiChat::new([lim])?, HttpUpstream::new(up_url, UpstreamKey::new(UP_KEY)?), Stub, Stub, Stub);
        assert_eq!(format!("{svc:?}"), "ChatServices(..)");
        let bound = Bound::bind(SocketAddr::from(([127, 0, 0, 1], 0))).await?;
        let addr = bound.local_addr();
        let (stx, srx) = oneshot::channel::<()>();
        let srv = tokio::spawn(bound.serve_chat(None, Routes::new(cat), RelayGateway::new(svc), async move { drop(srx.await); }));

        let ns = format!(r#"{{"model":"{MODEL}","max_tokens":100,"messages":[{{"role":"user","content":"hi"}}]}}"#);
        let sr = format!(r#"{{"model":"{MODEL}","stream":true,"max_tokens":100,"messages":[{{"role":"user","content":"hi"}}]}}"#);
        check_rejections(addr, &auth, &ns, &hits).await?;

        let idem = format!("{auth}Idempotency-Key: req-ns\r\n");
        let (st, head, body) = post(addr, CHAT, &idem, &ns).await?;
        assert!(st == 200 && head.to_ascii_lowercase().contains("content-type: application/json"));
        assert_eq!(serde_json::from_slice::<Value>(&body)?["id"], "chatcmpl-ns");
        settled_bal(&bp, &wallet, 1, 10_000 - COST).await?;
        err_eq(addr, &idem, &ns, 409, "duplicate_request").await?;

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
        settled_bal(&bp, &wallet, 2, 10_000 - COST * 2).await?;

        let mut s2 = timeout(LIM, TcpStream::connect(addr)).await??;
        s2.write_all(wire(CHAT, &auth, &sr).as_bytes()).await?;
        let mut db = Vec::new();
        read_until(&mut s2, &mut db, b"\"drop1\"").await?;
        drop(s2);
        tokio::time::sleep(Duration::from_millis(50)).await;
        g2t.send(()).map_err(|()| "g2")?;
        timeout(LIM, dr).await??;
        settled_bal(&bp, &wallet, 3, 10_000 - COST * 3).await?;
        assert_eq!(hits.load(Ordering::SeqCst), 3);

        bp.close().await;
        err_eq(addr, &auth, &ns, 503, "catalog_unavailable").await?;
        let _ = stx.send(());
        timeout(LIM, srv).await???;
        timeout(LIM, up_t).await???;
        Ok(())
    }
    .await;
    ip.close().await;
    bp.close().await;
    admin_sql(&url, format!("DROP SCHEMA IF EXISTS {is} CASCADE")).await?;
    admin_sql(&url, format!("DROP SCHEMA IF EXISTS {bs} CASCADE")).await?;
    run
}
