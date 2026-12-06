#![forbid(unsafe_code)]
#![deny(warnings)]

use std::sync::atomic::{AtomicUsize, Ordering};
use std::{error::Error, fmt::Debug, net::SocketAddr, sync::Arc, time::Duration};

use billing::model::{HoldId, PricingBasis, SellingPriceVersionId, TokenPrices};
use billing::ports::Wallet;
use billing_postgres::PostgresWallet;
use kernel::model::{
    AccountId, ChannelId, CreditId, Currency, CustomerType, KeyId, ModelId, Money, RequestId,
    UnixMillis,
};
use relay_gateway::Services as _;
use relay_http::{ChannelEndpoint, HttpUpstream, Timeouts, UpstreamKey, UpstreamUrl};
use relay_server::billing::{ActiveHolds, InstanceLock, SystemClock};
use relay_server::chat::CHAT_COMPLETIONS_PATH as CHAT;
use relay_server::chat::{
    ChatServices, NoLimitReport, PendingSettlements, PersistingWallet, StaticPrices,
};
use relay_server::{catalog, identity, Bound, ModelConfig};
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
    let a = AccountId("alice".into());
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
    let big = format!(r#"{{"model":"{MODEL}","max_tokens":2000,"messages":[]}}"#);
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
    let upstream =
        HttpUpstream::from_channels([(ChannelId("ch-a".into()), endpoint)], Timeouts::DEFAULT)?;
    let (_, list) = catalog::from_pool_pair(bp).await?;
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
    let bare_routes = bare.list_routes(&ModelId(MODEL.into())).await;
    assert!(bare_routes.is_err());
    let bare_customer = bare.customer_type(alice).await;
    assert!(bare_customer.is_err());
    let ch_svc = ChatServices::new(
        keys,
        wallet,
        ad,
        upstream,
        StaticPrices::new(mc),
        NoLimitReport,
        NoLimitReport,
    )
    .with_listings(list)
    .with_customer_types(ct);
    assert!(ch_svc.channel_registered(&ChannelId("ch-a".into())));
    assert!(!ch_svc.channel_registered(&ChannelId("ch-b".into())));
    let routes = ch_svc.list_routes(&ModelId(MODEL.into())).await?;
    assert_eq!(routes.len(), 1);
    assert_eq!(routes[0].channel, ChannelId("ch-openai".into()));
    assert!(ch_svc
        .list_routes(&ModelId("qwen-old".into()))
        .await
        .is_err());
    assert_eq!(ch_svc.customer_type(alice).await?, CustomerType::Stable);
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
            cat.upsert(&CatalogRecord { model: ModelId(m.into()), channel: ChannelId("ch-openai".into()), status, max_output_tokens: 4096, updated_at: UnixMillis(1) }).await?;
        }
        let (ks_raw, ct) =
            identity::from_pool_with_customers(ip.clone(), Arc::clone(&wallet)).await?;
        let keys = Arc::new(ks_raw);
        let alice = AccountId("alice".into());
        ok(wallet.open_account(&alice, Currency::Usd).await)?;
        let dep = Money { currency: Currency::Usd, minor_units: 10_000 };
        ok(wallet.credit(&alice, &CreditId("d1".into()), dep).await)?;
        let issued = ok(::identity::ports::KeyLifecycle::issue(&*keys, &alice).await)?;
        let auth = format!("Authorization: Bearer {}\r\n", issued.plaintext.0);
        let ln = TcpListener::bind("127.0.0.1:0").await?;
        let up_url = UpstreamUrl::parse(&format!("http://{}{CHAT}", ln.local_addr()?))?;
        let hits = Arc::new(AtomicUsize::new(0));
        let ((g1t, g1r), (g2t, g2r), (dt, dr)) = (oneshot::channel(), oneshot::channel(), oneshot::channel());
        let up_t = tokio::spawn(run_upstream(ln, Arc::clone(&hits), (g1r, g2r), dt));
        let mc = [ModelConfig { id: MODEL.into(), max_output_tokens: 4096, input_minor: 2, cached_minor: 1, output_minor: 10 }];
        let ad = relay_openai::OpenAiChat::new([mc[0].limit()])?;
        let endpoint = ChannelEndpoint::new(up_url.clone(), UpstreamKey::new(UP_KEY)?);
        let up = HttpUpstream::from_channels(
            [(ChannelId("ch-openai".into()), endpoint)],
            Timeouts::DEFAULT,
        )?;
        let deps = (Arc::clone(&keys), Arc::clone(&wallet), ad.clone(), up_url);
        let pools = (bp.clone(), ip.clone(), &alice);
        check_channel_wiring(deps, &mc, pools).await?;
        ct.set_customer_type(&alice, CustomerType::Cheapest).await?;
        let active = ActiveHolds::default();
        let (k_c, w_c, pr) = (Arc::clone(&keys), Arc::clone(&wallet), StaticPrices::new(&mc));
        let svc = ChatServices::new(k_c, w_c, ad, up, pr, NoLimitReport, NoLimitReport)
            .with_listings(list)
            .with_customer_types(ct)
            .with_active_holds(active);
        assert_eq!(format!("{svc:?}"), "TrackedChatServices(..)");
        assert!(svc.pending().is_empty());
        let tasks = svc.tasks();
        check_persisting_wallet(svc.wallet(), &wallet, &bp, &alice, &issued.key).await?;
        let bound = Bound::bind(SocketAddr::from(([127, 0, 0, 1], 0))).await?;
        let addr = bound.local_addr();
        let (stx, srx) = oneshot::channel::<()>();
        let gw = relay_gateway::RelayGateway::new(svc);
        let srv = tokio::spawn(bound.serve_chat(None, catalog::Routes::new(cat), gw, async move {
            drop(srx.await);
        }));
        let ns = format!(r#"{{"model":"{MODEL}","max_tokens":100,"messages":[{{"role":"user","content":"hi"}}]}}"#);
        let sr = format!(r#"{{"model":"{MODEL}","stream":true,"max_tokens":100,"messages":[{{"role":"user","content":"hi"}}]}}"#);
        check_rejections(addr, &auth, &ns, &hits).await?;
        let idem = format!("{auth}Idempotency-Key: req-ns\r\n");
        let (st, head, body) = post(addr, CHAT, &idem, &ns).await?;
        assert!(st == 200 && head.to_ascii_lowercase().contains("content-type: application/json"));
        assert_eq!(serde_json::from_slice::<Value>(&body)?["id"], "chatcmpl-ns");
        settled_bal(&bp, &wallet, 1, 10_000 - i64::try_from(COST)?).await?;
        err_eq(addr, &idem, &ns, 409, "invalid_request_error", "duplicate_request").await?;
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
        bp.close().await;
        err_eq(addr, &auth, &ns, 503, "server_error", "catalog_unavailable").await?;
        let _ = stx.send(());
        timeout(LIM, srv).await???;
        tasks.drain().await;
        timeout(LIM, up_t).await???;
        Ok(())
    }
    .await;
    tokio::join!(ip.close(), bp.close());
    let drop_q = sqlx::AssertSqlSafe(format!("DROP SCHEMA IF EXISTS {is}, {bs} CASCADE"));
    sqlx::query(drop_q).execute(&mut adm).await?;
    check_instance_lock(&url, &mut adm).await?;
    adm.close().await?;
    run
}

async fn check_instance_lock(url: &str, adm: &mut PgConnection) -> Res {
    let schema = format!("il_{}", std::process::id());
    let create_q = sqlx::AssertSqlSafe(format!("CREATE SCHEMA {schema}"));
    sqlx::query(create_q).execute(&mut *adm).await?;
    let sep = if url.contains('?') { '&' } else { '?' };
    let scoped = format!("{url}{sep}options=-c%20search_path%3D{schema}");
    let run: Res = async {
        let ttl = Duration::from_millis(300);
        let lock1 = ok(InstanceLock::try_acquire(&scoped, ttl).await)?.ok_or("lock1")?;
        let guard1 = lock1.guard();
        assert_eq!(format!("{guard1:?}"), "LeaseGuard(..)");
        assert!(guard1.is_valid() && lock1.renew().await);
        assert!(ok(InstanceLock::try_acquire(&scoped, ttl).await)?.is_none());
        let w1 = ok(lock1.connect_wallet(&scoped).await)?;
        let acct = AccountId("fenced".into());
        let key = KeyId("kf".into());
        let one = Money {
            currency: Currency::Usd,
            minor_units: 10,
        };
        ok(w1.open_account(&acct, Currency::Usd).await)?;
        ok(w1.credit(&acct, &CreditId("fc1".into()), one).await)?;
        let (_s1_tx, s1_rx) = oneshot::channel();
        let (lost_rx, h1) = lock1.watch(s1_rx);
        let del = sqlx::AssertSqlSafe(format!("DELETE FROM {schema}.relay_instance_lease"));
        sqlx::query(del).execute(&mut *adm).await?;
        timeout(LIM, lost_rx).await??;
        timeout(LIM, h1).await??;
        assert!(!guard1.is_valid());
        let lock2 = ok(InstanceLock::try_acquire(&scoped, ttl).await)?.ok_or("lock2")?;
        assert!(w1.hold(&acct, &RequestId("r-old".into()), &key, None, one).await.is_err());
        let w2 = ok(lock2.connect_wallet(&scoped).await)?;
        assert_eq!(ok(w2.balance(&acct, Currency::Usd).await)?.minor_units, 10);
        let h_ok = ok(w2.hold(&acct, &RequestId("r-new".into()), &key, None, one).await)?;
        ok(w2.release(&acct, &RequestId("r-new".into()), &h_ok).await)?;
        let mut locker = PgConnection::connect(&scoped).await?;
        sqlx::query("BEGIN").execute(&mut locker).await?;
        sqlx::query("SELECT 1 FROM relay_instance_lease FOR UPDATE")
            .execute(&mut locker)
            .await?;
        let (s2_tx, s2_rx) = oneshot::channel();
        let (_lost2_rx, h2) = lock2.watch(s2_rx);
        tokio::time::sleep(Duration::from_millis(120)).await;
        let _ = s2_tx.send(());
        timeout(Duration::from_secs(2), h2).await??;
        sqlx::query("ROLLBACK").execute(&mut locker).await?;
        locker.close().await?;
        let del2 = sqlx::AssertSqlSafe(format!("DELETE FROM {schema}.relay_instance_lease"));
        sqlx::query(del2).execute(&mut *adm).await?;
        let lock3 = ok(InstanceLock::try_acquire(&scoped, ttl).await)?.ok_or("lock3")?;
        let guard3 = lock3.guard();
        let w3 = Arc::new(ok(lock3.connect_wallet(&scoped).await)?);
        let (a3, p3) = (ActiveHolds::default(), PendingSettlements::default());
        let pw3 = PersistingWallet::new(Arc::clone(&w3), a3, p3).with_lease(guard3);
        let r_f3 = RequestId("r-f3".into());
        let h3 = ok(pw3.hold(&acct, &r_f3, &key, None, one).await)?;
        lock3.release().await;
        let r_f4 = RequestId("r-f4".into());
        assert!(pw3.hold(&acct, &r_f4, &key, None, one).await.is_err());
        let b1 = test_basis(one);
        assert!(pw3.settle(&acct, &r_f3, &h3, one, &b1).await.is_err());
        assert!(pw3.release(&acct, &r_f3, &h3).await.is_err());
        Ok(())
    }
    .await;
    let drop_q = sqlx::AssertSqlSafe(format!("DROP SCHEMA IF EXISTS {schema} CASCADE"));
    sqlx::query(drop_q).execute(&mut *adm).await?;
    run
}

async fn check_persisting_wallet(
    pw: &PersistingWallet,
    live: &Arc<PostgresWallet<SystemClock>>,
    bp: &PgPool,
    alice: &AccountId,
    key: &KeyId,
) -> Res {
    assert_eq!(format!("{pw:?}"), "PersistingWallet(..)");
    let bal = ok(pw.balance(alice, Currency::Usd).await)?;
    assert_eq!(bal.minor_units, 10_000);
    let r = RequestId("pw-chk".into());
    let one = Money {
        currency: Currency::Usd,
        minor_units: 1,
    };
    let h = ok(pw.hold(alice, &r, key, None, one).await)?;
    assert_eq!(ok(pw.held(alice, &r).await)?.minor_units, 1);
    let spent = ok(pw.spent(key, Currency::Usd, UnixMillis(0)).await)?;
    assert_eq!(spent.minor_units, 1);
    let open = ok(pw.open_holds_created_before(UnixMillis(u64::MAX)).await)?;
    assert_eq!(open.len(), 1);
    ok(pw.release(alice, &r, &h).await)?;
    check_pending_outage(live, bp, key, one).await
}

fn test_basis(one: Money) -> PricingBasis {
    let p0 = TokenPrices {
        input: one,
        cached_input: one,
        output: one,
    };
    PricingBasis {
        channel: ChannelId("ch-openai".into()),
        model: ModelId(MODEL.into()),
        price: SellingPriceVersionId("s1".into()),
        cost: p0,
        selling: p0,
        customer: CustomerType::Cheapest,
        at: UnixMillis(1),
    }
}

async fn check_pending_outage(
    live: &Arc<PostgresWallet<SystemClock>>,
    bp: &PgPool,
    key: &KeyId,
    one: Money,
) -> Res {
    let carol = AccountId("carol".into());
    ok(live.open_account(&carol, Currency::Usd).await)?;
    ok(live.credit(&carol, &CreditId("c1".into()), one).await)?;
    let r_out = RequestId("pw-outage".into());
    let active = ActiveHolds::default();
    let pending = PendingSettlements::default();
    assert_eq!(format!("{pending:?}"), "PendingSettlements(..)");
    let h_out = ok(live.hold(&carol, &r_out, key, None, one).await)?;
    active.insert(carol.clone(), r_out.clone());
    let tmp_pool = PgPool::connect_lazy_with((*bp.connect_options()).clone());
    tmp_pool.close().await;
    let dead_raw = Arc::new(PostgresWallet::new(tmp_pool, SystemClock));
    let dead_pw = PersistingWallet::new(Arc::clone(&dead_raw), active.clone(), pending.clone());
    let basis = test_basis(one);
    assert!(dead_pw.settle(&carol, &r_out, &h_out, one, &basis).await.is_err());
    assert!(dead_pw.settle(&carol, &r_out, &h_out, one, &basis).await.is_err());
    let wrong = HoldId("wrong-hold".into());
    assert!(dead_pw.settle(&carol, &r_out, &wrong, one, &basis).await.is_err());
    assert_eq!(pending.len(), 2);
    active.remove(&carol, &r_out);
    assert!(active.contains(&carol, &r_out));
    let live_pw = PersistingWallet::new(Arc::clone(live), active.clone(), pending.clone());
    let cny = Money {
        currency: Currency::Cny,
        minor_units: 1,
    };
    let r_bad = RequestId("pw-bad".into());
    assert!(live_pw.settle(&carol, &r_bad, &h_out, cny, &basis).await.is_err());
    assert_eq!(pending.len(), 2);
    let (dtx, drx) = oneshot::channel();
    let d_times = (Duration::from_secs(60), Duration::from_millis(200));
    let df = pending.spawn_flusher(dead_raw, active.clone(), None, NoLimitReport, d_times, drx);
    let _ = dtx.send(());
    assert_eq!(timeout(LIM, df).await??.len(), 2);
    let (ftx, frx) = oneshot::channel();
    let f_times = (Duration::from_millis(10), Duration::from_millis(200));
    let w_live = Arc::clone(live);
    let flusher = pending.spawn_flusher(w_live, active.clone(), None, NoLimitReport, f_times, frx);
    timeout(LIM, async {
        while !pending.is_empty() {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await?;
    let _ = ftx.send(());
    assert!(timeout(LIM, flusher).await??.is_empty());
    assert!(!active.contains(&carol, &r_out));
    let ctx = ok(live.hold_settlement_context(&carol, &r_out).await)?;
    assert_eq!(ctx.and_then(|c| c.resolved_amount), Some(one));
    let two = Money {
        currency: Currency::Usd,
        minor_units: 2,
    };
    ok(live_pw.settle(&carol, &r_out, &h_out, two, &basis).await)?;
    assert_eq!(ok(live.balance(&carol, Currency::Usd).await)?.minor_units, 0);
    let r_rel = RequestId("pw-rel".into());
    ok(live.credit(&carol, &CreditId("c2".into()), one).await)?;
    let h_rel = ok(live.hold(&carol, &r_rel, key, None, one).await)?;
    ok(live.release(&carol, &r_rel, &h_rel).await)?;
    assert!(dead_pw.settle(&carol, &r_rel, &h_rel, one, &basis).await.is_err());
    pending.flush(live, &active, None, &NoLimitReport).await;
    assert_eq!(pending.unflushed().len(), 1);
    assert!(pending.unflushed()[0].reason.contains("AlreadyReleased"));
    active.insert(carol.clone(), r_out.clone());
    assert!(live_pw.settle(&carol, &r_out, &h_out, one, &basis).await.is_err());
    assert!(!active.contains(&carol, &r_out));
    Ok(())
}
