#![forbid(unsafe_code)]
#![deny(warnings)]

#[path = "../../../tests/fixtures.rs"]
pub mod fixtures;

use std::{error::Error, fmt::Debug, net::SocketAddr, sync::Arc, time::Duration};

use ::identity::ports::KeyLifecycle;
use billing_postgres::PostgresWallet;
use kernel::model::Currency;
use relay_http::{ChannelEndpoint, HttpUpstream, Timeouts, UpstreamKey, UpstreamUrl};
use relay_server::catalog::{self, ModelListError, Routes};
use relay_server::chat::{ChatServices, NoLimitReport, StaticPrices, MODELS_PATH};
use relay_server::{billing::SystemClock, identity, Bound, ModelConfig};
use serde_json::{json, Value};
use sqlx::{Connection, PgConnection, PgPool};
use supply_postgres::{CatalogRecord, ListingStatus, PostgresCatalog};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;
use tokio::{sync::oneshot, time::timeout};

type Res<T = ()> = Result<T, Box<dyn Error + Send + Sync>>;
const LIM: Duration = Duration::from_secs(5);
const UP_KEY: &str = "sk-upstream-secret-models";
const CH: &str = "ch-secret-channel";

fn ok<T, E: Debug>(r: Result<T, E>) -> Res<T> {
    r.map_err(|e| format!("{e:?}").into())
}

fn database_url() -> Option<String> {
    match std::env::var("DATABASE_URL") {
        Ok(u) if !u.is_empty() => Some(u),
        _ => {
            assert!(
                std::env::var_os("CI").is_none(),
                "DATABASE_URL is required in CI"
            );
            None
        }
    }
}

async fn make_schema(adm: &mut PgConnection, url: &str, pfx: &str) -> Res<(String, String)> {
    let name = format!("{pfx}_{}", std::process::id());
    let q = sqlx::AssertSqlSafe(format!("CREATE SCHEMA {name}"));
    sqlx::query(q).execute(adm).await?;
    let sep = if url.contains('?') { '&' } else { '?' };
    Ok((
        name.clone(),
        format!("{url}{sep}options=-c%20search_path%3D{name}"),
    ))
}

async fn get_http(addr: SocketAddr, path: &str, hdrs: &str) -> Res<(u16, String, Vec<u8>)> {
    let mut s = timeout(LIM, TcpStream::connect(addr)).await??;
    let req = format!("GET {path} HTTP/1.1\r\nHost: h\r\n{hdrs}Connection: close\r\n\r\n");
    s.write_all(req.as_bytes()).await?;
    let mut raw = Vec::new();
    timeout(LIM, s.read_to_end(&mut raw)).await??;
    let p = raw.windows(4).position(|w| w == b"\r\n\r\n").ok_or("r")?;
    let head = String::from_utf8(raw[..p].to_vec())?;
    let st = head.split_whitespace().nth(1).ok_or("st")?.parse()?;
    Ok((st, head, raw[p + 4..].to_vec()))
}

async fn assert_err(addr: SocketAddr, hdrs: &str, want: (u16, &str, &str), secret: &str) -> Res {
    let (status, kind, code) = want;
    let (st, head, body) = get_http(addr, MODELS_PATH, hdrs).await?;
    let raw = std::str::from_utf8(&body)?;
    assert!(!raw.contains(UP_KEY) && !raw.contains(CH) && !raw.contains(secret));
    let parsed: Value = serde_json::from_slice(&body)?;
    let msg = parsed["error"]["message"].as_str().ok_or("msg")?;
    assert_ne!(msg, "");
    let exp = json!({"error":{"message":msg,"type":kind,"param":null,"code":code}});
    assert_eq!((st, parsed), (status, exp));
    let lo = head.to_ascii_lowercase();
    assert!(lo.contains("content-type: application/json"));
    assert_eq!(lo.contains("www-authenticate: bearer"), status == 401);
    Ok(())
}

async fn fetch_models(addr: SocketAddr, auth: &str, secret: &str) -> Res<Value> {
    let (st, head, body) = get_http(addr, MODELS_PATH, auth).await?;
    assert_eq!(st, 200);
    assert!(head
        .to_ascii_lowercase()
        .contains("content-type: application/json"));
    let raw = std::str::from_utf8(&body)?;
    assert!(!raw.contains(UP_KEY) && !raw.contains(CH) && !raw.contains(secret));
    Ok(serde_json::from_slice(&body)?)
}

fn rec(model: &str, status: ListingStatus, updated_at: u64) -> CatalogRecord {
    CatalogRecord {
        model: fixtures::model(model),
        channel: fixtures::channel(CH),
        status,
        max_output_tokens: 4096,
        updated_at: fixtures::at(updated_at),
    }
}

struct ModelsFixture {
    bs: String,
    is: String,
    bp: PgPool,
    ip: PgPool,
    cat_pool: PgPool,
    cat: PostgresCatalog,
    keys: Arc<identity::KeyService<SystemClock>>,
    addr: SocketAddr,
    auth: String,
    token: String,
    stx: oneshot::Sender<()>,
    srv: tokio::task::JoinHandle<Result<(), relay_server::ServeError>>,
}

async fn start_fixture(
    adm: &mut PgConnection,
    url: &str,
    (bpfx, ipfx): (&str, &str),
    attach_pool: bool,
) -> Res<ModelsFixture> {
    let ((bs, burl), (is, iurl)) = (
        make_schema(adm, url, bpfx).await?,
        make_schema(adm, url, ipfx).await?,
    );
    let bp = PgPool::connect(&burl).await?;
    let ip = PgPool::connect(&iurl).await?;
    let init: Res<ModelsFixture> = async {
        PostgresWallet::<SystemClock>::migrate(&bp).await?;
        let wallet = Arc::new(PostgresWallet::new(bp.clone(), SystemClock));
        let (cat, list, cat_pool) = catalog::connect_pair_with_pool(&burl).await?;
        let (ks_raw, ct) =
            identity::from_pool_with_customers(ip.clone(), Arc::clone(&wallet)).await?;
        let keys = Arc::new(ks_raw);
        let alice = fixtures::account("alice");
        ok(wallet.open_account(&alice, Currency::Usd).await)?;
        let issued = ok(keys.issue(&alice).await)?;
        let token = issued.plaintext.0;
        let auth = format!("Authorization: Bearer {token}\r\n");
        let mc = [ModelConfig {
            id: "gpt-4o-mini".into(),
            max_output_tokens: 4096,
            input_minor: 2,
            cached_minor: 1,
            output_minor: 10,
        }];
        let ad = relay_openai::OpenAiChat::new([mc[0].limit()])?;
        let ep = ChannelEndpoint::new(
            UpstreamUrl::parse("http://127.0.0.1:9/v1/chat/completions")?,
            UpstreamKey::new(UP_KEY)?,
        );
        let up = HttpUpstream::from_channels([(fixtures::channel(CH), ep)], Timeouts::DEFAULT)?;
        let svc = ChatServices::new(
            Arc::clone(&keys),
            wallet,
            ad,
            up,
            StaticPrices::new(&mc),
            NoLimitReport,
            NoLimitReport,
        )
        .with_listings(list)
        .with_customer_types(ct);
        let cat_handle = PostgresCatalog::new(cat_pool.clone());
        let routes = if attach_pool {
            Routes::new(cat).with_models_pool(cat_pool.clone())
        } else {
            Routes::new(cat)
        };
        let bound = Bound::bind(SocketAddr::from(([127, 0, 0, 1], 0))).await?;
        let addr = bound.local_addr();
        let (stx, srx) = oneshot::channel::<()>();
        let srv = tokio::spawn(bound.serve_chat(
            None,
            routes,
            relay_gateway::RelayGateway::new(svc),
            async move {
                drop(srx.await);
            },
        ));
        Ok(ModelsFixture {
            bs: bs.clone(),
            is: is.clone(),
            bp: bp.clone(),
            ip: ip.clone(),
            cat_pool,
            cat: cat_handle,
            keys,
            addr,
            auth,
            token,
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

async fn teardown(fx: ModelsFixture, adm: &mut PgConnection) -> Res {
    let _ = fx.stx.send(());
    let srv_res = timeout(LIM, fx.srv).await;
    tokio::join!(fx.ip.close(), fx.bp.close(), fx.cat_pool.close());
    let dq = sqlx::AssertSqlSafe(format!(
        "DROP SCHEMA IF EXISTS {}, {} CASCADE",
        fx.is, fx.bs
    ));
    sqlx::query(dq).execute(adm).await?;
    srv_res???;
    Ok(())
}

#[tokio::test]
async fn models_http_endpoint_with_real_postgres() -> Res {
    let Some(url) = database_url() else {
        return Ok(());
    };
    let mut adm = PgConnection::connect(&url).await?;
    let fx = start_fixture(&mut adm, &url, ("mb1", "mi1"), true).await?;
    let run: Res = async {
        let unauth = (401, "authentication_error", "unauthenticated");
        for bad in [
            "",
            "Authorization: Basic dGVzdA==\r\n",
            "Authorization: Bearer \r\n",
            "Authorization: Bearer sk-invalid-key\r\n",
        ] {
            assert_err(fx.addr, bad, unauth, &fx.token).await?;
        }
        let rev = ok(fx.keys.issue(&fixtures::account("alice")).await)?;
        ok(fx.keys.revoke(&rev.key).await)?;
        let rev_hdr = format!("Authorization: Bearer {}\r\n", rev.plaintext.0);
        assert_err(fx.addr, &rev_hdr, unauth, &rev.plaintext.0).await?;

        let empty = json!({"object": "list", "data": []});
        assert_eq!(fetch_models(fx.addr, &fx.auth, &fx.token).await?, empty);

        for item in [
            rec("only-delisted", ListingStatus::Delisted, 1_700_000_000_000),
            rec("b-delisted", ListingStatus::Delisted, 1_700_000_000_500),
        ] {
            fx.cat.upsert(&item).await?;
        }
        assert_eq!(fetch_models(fx.addr, &fx.auth, &fx.token).await?, empty);

        for item in [
            rec("o1-mini", ListingStatus::Listed, 1_700_000_005_999),
            rec("gpt-4o-mini", ListingStatus::Listed, 1_700_000_004_500),
            rec("Z-delisted", ListingStatus::Delisted, 1_700_000_099_000),
            rec("a_model", ListingStatus::Listed, 1_700_000_002_000),
            rec("GPT-4o-mini", ListingStatus::Listed, 1_700_000_000_999),
            rec("gpt-4o", ListingStatus::Listed, 1_700_000_003_001),
            rec("a-model", ListingStatus::Listed, 500),
            rec("claude-3-5-sonnet", ListingStatus::Listed, 1_700_000_123_456),
        ] {
            fx.cat.upsert(&item).await?;
        }
        let want = json!({
            "object": "list",
            "data": [
                {"id": "GPT-4o-mini", "object": "model", "created": 1_700_000_000, "owned_by": "burncloud"},
                {"id": "a-model", "object": "model", "created": 0, "owned_by": "burncloud"},
                {"id": "a_model", "object": "model", "created": 1_700_000_002, "owned_by": "burncloud"},
                {"id": "claude-3-5-sonnet", "object": "model", "created": 1_700_000_123, "owned_by": "burncloud"},
                {"id": "gpt-4o", "object": "model", "created": 1_700_000_003, "owned_by": "burncloud"},
                {"id": "gpt-4o-mini", "object": "model", "created": 1_700_000_004, "owned_by": "burncloud"},
                {"id": "o1-mini", "object": "model", "created": 1_700_000_005, "owned_by": "burncloud"},
            ]
        });
        let first = fetch_models(fx.addr, &fx.auth, &fx.token).await?;
        let second = fetch_models(fx.addr, &fx.auth, &fx.token).await?;
        assert_eq!(first, want);
        assert_eq!(second, first);

        fx.cat
            .upsert(&rec("gpt-4o", ListingStatus::Delisted, 1_700_000_200_000))
            .await?;
        fx.cat
            .upsert(&rec("b-delisted", ListingStatus::Listed, 1_700_000_200_789))
            .await?;
        let after = fetch_models(fx.addr, &fx.auth, &fx.token).await?;
        assert_eq!(
            after,
            json!({
                "object": "list",
                "data": [
                    {"id": "GPT-4o-mini", "object": "model", "created": 1_700_000_000, "owned_by": "burncloud"},
                    {"id": "a-model", "object": "model", "created": 0, "owned_by": "burncloud"},
                    {"id": "a_model", "object": "model", "created": 1_700_000_002, "owned_by": "burncloud"},
                    {"id": "b-delisted", "object": "model", "created": 1_700_000_200, "owned_by": "burncloud"},
                    {"id": "claude-3-5-sonnet", "object": "model", "created": 1_700_000_123, "owned_by": "burncloud"},
                    {"id": "gpt-4o-mini", "object": "model", "created": 1_700_000_004, "owned_by": "burncloud"},
                    {"id": "o1-mini", "object": "model", "created": 1_700_000_005, "owned_by": "burncloud"},
                ]
            })
        );
        Ok(())
    }
    .await;
    let clean = teardown(fx, &mut adm).await;
    adm.close().await?;
    run?;
    clean
}

#[tokio::test]
async fn models_http_error_paths_with_real_postgres() -> Res {
    let Some(url) = database_url() else {
        return Ok(());
    };
    let mut adm = PgConnection::connect(&url).await?;
    let fx_no_pool = start_fixture(&mut adm, &url, ("mb2", "mi2"), false).await?;
    let r1: Res = async {
        assert_err(
            fx_no_pool.addr,
            "",
            (401, "authentication_error", "unauthenticated"),
            &fx_no_pool.token,
        )
        .await?;
        assert_err(
            fx_no_pool.addr,
            &fx_no_pool.auth,
            (503, "server_error", "catalog_unavailable"),
            &fx_no_pool.token,
        )
        .await?;
        let bare = Routes::new(PostgresCatalog::new(fx_no_pool.cat_pool.clone()));
        assert!(matches!(
            bare.list_listed_models().await,
            Err(ModelListError::PoolNotConfigured)
        ));
        Ok(())
    }
    .await;
    let c1 = teardown(fx_no_pool, &mut adm).await;
    r1?;
    c1?;

    let fx = start_fixture(&mut adm, &url, ("mb3", "mi3"), true).await?;
    let r2: Res = async {
        let rt = Routes::new(PostgresCatalog::new(fx.cat_pool.clone()))
            .with_models_pool(fx.cat_pool.clone());
        let base = Routes::new(()).with_models_pool(fx.cat_pool.clone());
        let cloned = base.clone();
        assert_eq!(base.list_listed_models().await?, Vec::new());
        assert_eq!(cloned.list_listed_models().await?, Vec::new());
        sqlx::query("ALTER TABLE catalog DROP CONSTRAINT catalog_updated_at_check")
            .execute(&fx.cat_pool)
            .await?;
        sqlx::query("INSERT INTO catalog (model, channel, status, max_output_tokens, updated_at) VALUES ('bad-ts', $1, 'listed', 128, -1)")
            .bind(CH)
            .execute(&fx.cat_pool)
            .await?;
        assert!(matches!(
            rt.list_listed_models().await,
            Err(ModelListError::InvalidTimestamp)
        ));
        assert_err(
            fx.addr,
            &fx.auth,
            (503, "server_error", "catalog_unavailable"),
            &fx.token,
        )
        .await?;

        sqlx::query("DROP TABLE catalog")
            .execute(&fx.cat_pool)
            .await?;
        assert!(matches!(
            rt.list_listed_models().await,
            Err(ModelListError::Database(_))
        ));
        assert_err(
            fx.addr,
            &fx.auth,
            (503, "server_error", "catalog_unavailable"),
            &fx.token,
        )
        .await?;

        fx.ip.close().await;
        assert_err(
            fx.addr,
            &fx.auth,
            (503, "server_error", "identity_unavailable"),
            &fx.token,
        )
        .await?;
        Ok(())
    }
    .await;
    let c2 = teardown(fx, &mut adm).await;
    adm.close().await?;
    r2?;
    c2
}

#[tokio::test]
async fn model_listing_deduplicates_active_channels_and_keeps_other_routes() -> Res {
    use supply::ports::Listings;

    let url = std::env::var("DATABASE_URL")?;
    let mut adm = PgConnection::connect(&url).await?;
    let fx = start_fixture(&mut adm, &url, ("multi_b", "multi_i"), true).await?;
    let run: Res = async {
        let mut first = rec("official", ListingStatus::Listed, 5210);
        let mut second = rec("official", ListingStatus::Listed, 1700);
        second.channel = fixtures::channel("other");
        fx.cat.upsert(&first).await?;
        fx.cat.upsert(&second).await?;
        let visible = |created| json!({"object":"list","data":[{"id":"official","object":"model","created":created,"owned_by":"burncloud"}]});
        let listings = ok(fx.cat.channels(&first.model).await)?;
        assert_eq!(listings.len(), 2);
        assert_eq!(fetch_models(fx.addr, &fx.auth, &fx.token).await?, visible(5));
        first.status = ListingStatus::Delisted;
        fx.cat.upsert(&first).await?;
        assert_eq!(fetch_models(fx.addr, &fx.auth, &fx.token).await?, visible(1));
        let remaining = ok(fx.cat.channels(&first.model).await)?;
        assert_eq!(remaining.len(), 1);
        assert_eq!(remaining[0].channel, second.channel);
        second.status = ListingStatus::Delisted;
        fx.cat.upsert(&second).await?;
        assert_eq!(fetch_models(fx.addr, &fx.auth, &fx.token).await?, json!({"object":"list","data":[]}));
        Ok(())
    }.await;
    let clean = teardown(fx, &mut adm).await;
    adm.close().await?;
    run?;
    clean
}
