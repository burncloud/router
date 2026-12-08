#![forbid(unsafe_code)]
#![deny(warnings)]

use std::sync::atomic::{AtomicUsize, Ordering};
use std::{error::Error, fmt::Debug, net::SocketAddr, sync::Arc, time::Duration};

use billing::ports::Wallet;
use billing_postgres::PostgresWallet;
use kernel::model::{
    AccountId, ChannelId, CreditId, Currency, CustomerType, KeyId, ModelId, Money, RequestId,
    UnixMillis,
};
use relay_gateway::Services as _;
use relay_http::{ChannelEndpoint, HttpUpstream, Timeouts, UpstreamKey, UpstreamUrl};
use relay_server::billing::{InstanceLock, SystemClock};
use relay_server::chat::CHAT_COMPLETIONS_PATH as CHAT;
use relay_server::chat::{ChatServices, NoLimitReport, StaticPrices};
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
        let svc = ChatServices::new(keys, Arc::clone(&wallet), ad, up, StaticPrices::new(&mc), NoLimitReport, NoLimitReport)
            .with_listings(list)
            .with_customer_types(ct);
        assert_eq!(format!("{svc:?}"), "ChatServices(..)");
        let bound = Bound::bind(SocketAddr::from(([127, 0, 0, 1], 0))).await?;
        let addr = bound.local_addr();
        let (stx, srx) = oneshot::channel::<()>();
        let gw = relay_gateway::RelayGateway::new(svc);
        let srv = tokio::spawn(bound.serve_chat(None, catalog::Routes::new(cat), gw, async move { drop(srx.await); }));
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
        let long_ttl = Duration::from_secs(30);
        let lock1 = ok(InstanceLock::try_acquire(&scoped, long_ttl).await)?.ok_or("lock1")?;
        let guard1 = lock1.guard();
        assert_eq!(format!("{guard1:?}"), "LeaseGuard(..)");
        assert!(guard1.is_valid() && lock1.renew().await);
        assert!(ok(InstanceLock::try_acquire(&scoped, long_ttl).await)?.is_none());
        let fenced1 = ok(lock1.connect_wallet().await)?;
        assert!(fenced1.lease().is_valid());
        let w1 = fenced1.wallet();
        let opts1 = ok(lock1.connect_options())?;
        let mut inflight = PgConnection::connect_with(&opts1).await?;
        let mut trigger_tx = PgConnection::connect_with(&opts1).await?;
        let acct = AccountId("fenced".into());
        let key = KeyId("kf".into());
        let one = Money {
            currency: Currency::Usd,
            minor_units: 10,
        };
        ok(w1.open_account(&acct, Currency::Usd).await)?;
        ok(w1.credit(&acct, &CreditId("fc1".into()), one).await)?;
        sqlx::query("BEGIN").execute(&mut trigger_tx).await?;
        sqlx::query("UPDATE balances SET available = available + 1 WHERE account = 'fenced'")
            .execute(&mut trigger_tx)
            .await?;
        let del = sqlx::AssertSqlSafe(format!("DELETE FROM {schema}.relay_instance_lease"));
        sqlx::query(del).execute(&mut *adm).await?;
        let trigger_commit = sqlx::query("COMMIT").execute(&mut trigger_tx).await;
        assert!(trigger_commit.is_err());
        assert!(lock1.connect_wallet().await.is_err());
        assert!(!lock1.renew().await);
        sqlx::query("BEGIN").execute(&mut inflight).await?;
        sqlx::query("SELECT 1 FROM balances WHERE account = 'fenced' FOR UPDATE")
            .execute(&mut inflight)
            .await?;
        lock1.release().await;
        assert!(!guard1.is_valid());
        let commit_before_successor = sqlx::query("COMMIT").execute(&mut inflight).await;
        assert!(commit_before_successor.is_err());
        let mut linger = PgConnection::connect_with(&opts1).await?;
        let r_pre = RequestId("r-pre".into());
        let pre_res = w1.hold(&acct, &r_pre, &key, None, one).await;
        assert!(pre_res.is_err());
        let lock2 = ok(InstanceLock::try_acquire(&scoped, long_ttl).await)?.ok_or("lock2")?;
        assert!(sqlx::query("SELECT 1").execute(&mut linger).await.is_err());
        let r_old = RequestId("r-old".into());
        let old_res = w1.hold(&acct, &r_old, &key, None, one).await;
        assert!(old_res.is_err());
        let w2 = ok(lock2.connect_wallet().await)?.wallet();
        let bal2 = ok(w2.balance(&acct, Currency::Usd).await)?;
        assert_eq!(bal2.minor_units, 10);
        let r_new = RequestId("r-new".into());
        let h_ok = ok(w2.hold(&acct, &r_new, &key, None, one).await)?;
        ok(w2.release(&acct, &r_new, &h_ok).await)?;
        drop(w1);
        drop(w2);
        lock2.release().await;
        check_stalled_for_share_takeover(&scoped, &schema, adm).await?;
        check_watch_stop(&scoped, &schema, adm).await?;
        Ok(())
    }
    .await;
    let drop_q = sqlx::AssertSqlSafe(format!("DROP SCHEMA IF EXISTS {schema} CASCADE"));
    sqlx::query(drop_q).execute(&mut *adm).await?;
    run
}

async fn check_stalled_for_share_takeover(
    scoped: &str,
    schema: &str,
    adm: &mut PgConnection,
) -> Res {
    let long = Duration::from_secs(5);
    let lock_sh = ok(InstanceLock::try_acquire(scoped, long).await)?.ok_or("lock_sh")?;
    let sel = format!("SELECT app_name FROM {schema}.relay_instance_lease WHERE id = 1");
    let app: String = sqlx::query_scalar(sqlx::AssertSqlSafe(sel))
        .fetch_one(&mut *adm)
        .await?;
    let opts_sh = ok(lock_sh.connect_options())?;
    lock_sh.release().await;
    let ins = format!(
        "INSERT INTO {schema}.relay_instance_lease (id, holder, app_name, expires_at) \
         VALUES (1, 'dead', $1, clock_timestamp() - interval '1 second')"
    );
    sqlx::query(sqlx::AssertSqlSafe(ins))
        .bind(&app)
        .execute(&mut *adm)
        .await?;
    let mut stalled = PgConnection::connect_with(&opts_sh).await?;
    sqlx::query("BEGIN").execute(&mut stalled).await?;
    let _: (i32,) = sqlx::query_as("SELECT 1 FROM relay_instance_lease WHERE id = 1 FOR SHARE")
        .fetch_one(&mut stalled)
        .await?;
    let took = ok(InstanceLock::try_acquire(scoped, long).await)?.ok_or("takeover")?;
    assert!(sqlx::query("SELECT 1").execute(&mut stalled).await.is_err());
    took.release().await;
    Ok(())
}

async fn check_watch_stop(scoped: &str, schema: &str, adm: &mut PgConnection) -> Res {
    let short_ttl = Duration::from_millis(1_200);
    let lock_lost = ok(InstanceLock::try_acquire(scoped, short_ttl).await)?.ok_or("lock_lost")?;
    let _w_lost = ok(lock_lost.connect_wallet().await)?;
    let opts_lost = ok(lock_lost.connect_options())?;
    let mut inflight = PgConnection::connect_with(&opts_lost).await?;
    sqlx::query("BEGIN").execute(&mut inflight).await?;
    sqlx::query("UPDATE balances SET available = available + 0 WHERE account = 'fenced'")
        .execute(&mut inflight)
        .await?;
    let mut blocker = PgConnection::connect(scoped).await?;
    sqlx::query("BEGIN").execute(&mut blocker).await?;
    let _: (i32,) = sqlx::query_as("SELECT 1 FROM relay_instance_lease WHERE id = 1 FOR UPDATE")
        .fetch_one(&mut blocker)
        .await?;
    let (_sl_tx, sl_rx) = oneshot::channel();
    let (lost_rx, hl) = lock_lost.watch(sl_rx);
    timeout(LIM, lost_rx).await??;
    sqlx::query("ROLLBACK").execute(&mut blocker).await?;
    blocker.close().await?;
    assert!(sqlx::query("COMMIT").execute(&mut inflight).await.is_err());
    timeout(LIM, hl).await??;
    let del_l = sqlx::AssertSqlSafe(format!("DELETE FROM {schema}.relay_instance_lease"));
    sqlx::query(del_l).execute(&mut *adm).await?;
    let blk_ttl = Duration::from_secs(4);
    let lock_blk = ok(InstanceLock::try_acquire(scoped, blk_ttl).await)?.ok_or("lock_blk")?;
    let mut locker = PgConnection::connect(scoped).await?;
    sqlx::query("BEGIN").execute(&mut locker).await?;
    sqlx::query("SELECT 1 FROM relay_instance_lease FOR UPDATE")
        .execute(&mut locker)
        .await?;
    let (s2_tx, s2_rx) = oneshot::channel();
    let (lost2_rx, h2) = lock_blk.watch(s2_rx);
    let wait_q = "SELECT EXISTS(SELECT 1 FROM pg_stat_activity WHERE datname = current_database() AND wait_event_type = 'Lock' AND query LIKE 'UPDATE relay_instance_lease%')";
    timeout(LIM, async {
        while !sqlx::query_scalar::<_, bool>(wait_q)
            .fetch_one(&mut *adm)
            .await?
        {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        Ok::<(), sqlx::Error>(())
    })
    .await??;
    let t0 = std::time::Instant::now();
    let _ = s2_tx.send(());
    timeout(Duration::from_millis(2500), h2).await??;
    assert!(t0.elapsed() < Duration::from_millis(2400));
    assert!(lost2_rx.await.is_err());
    sqlx::query("ROLLBACK").execute(&mut locker).await?;
    locker.close().await?;
    check_watch_healthy_and_advisory_fence(scoped, schema, adm).await
}

async fn check_watch_healthy_and_advisory_fence(
    scoped: &str,
    schema: &str,
    adm: &mut PgConnection,
) -> Res {
    use sha2::{Digest as _, Sha256};
    let del_l = sqlx::AssertSqlSafe(format!("DELETE FROM {schema}.relay_instance_lease"));
    sqlx::query(del_l).execute(&mut *adm).await?;
    let ttl = Duration::from_millis(1_200);
    let lock_ok = ok(InstanceLock::try_acquire(scoped, ttl).await)?.ok_or("lock_ok")?;
    let w_ok = ok(lock_ok.connect_wallet().await)?.wallet();
    let (s_tx, s_rx) = oneshot::channel();
    let (mut lost_ok, h_ok) = lock_ok.watch(s_rx);
    tokio::time::sleep(Duration::from_millis(1_400)).await;
    assert!(lost_ok.try_recv().is_err());
    let acct = AccountId("fenced".into());
    let cid = CreditId("watch-renew-ok".into());
    let one = Money {
        currency: Currency::Usd,
        minor_units: 1,
    };
    ok(w_ok.credit(&acct, &cid, one).await)?;
    let _ = s_tx.send(());
    timeout(LIM, h_ok).await??;
    let ttl4 = Duration::from_secs(4);
    let lock_adv = ok(InstanceLock::try_acquire(scoped, ttl4).await)?.ok_or("lock_adv")?;
    let _w_adv = ok(lock_adv.connect_wallet().await)?;
    let mut inflight = PgConnection::connect_with(&ok(lock_adv.connect_options())?).await?;
    sqlx::query("BEGIN").execute(&mut inflight).await?;
    let upd = "UPDATE balances SET available = available + 0 WHERE account = 'fenced'";
    sqlx::query(upd).execute(&mut inflight).await?;
    let d = Sha256::digest(schema.as_bytes());
    let key = i64::from_be_bytes(d[..8].try_into().unwrap_or([0; 8]));
    let mut adv = PgConnection::connect(scoped).await?;
    sqlx::query("BEGIN").execute(&mut adv).await?;
    let lq = sqlx::query("SELECT pg_advisory_xact_lock($1)").bind(key);
    lq.execute(&mut adv).await?;
    let t0 = std::time::Instant::now();
    timeout(Duration::from_millis(2_500), lock_adv.release()).await?;
    assert!(t0.elapsed() < Duration::from_millis(2_400));
    assert!(sqlx::query("COMMIT").execute(&mut inflight).await.is_err());
    sqlx::query("ROLLBACK").execute(&mut adv).await?;
    adv.close().await?;
    Ok(())
}
