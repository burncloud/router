use super::{
    scope_active_hold, ActiveHolds, ActiveTasks, ChatServices, ModelConfig, NoLimitReport,
    PersistingWallet, StaticPrices, SystemClock, TrackedChatServices,
};
use axum::{routing::post, Router};
use billing::ports::Wallet;
use billing_postgres::PostgresWallet;
use channel_registry::capacity::{Blocked, Control, Limits, Platform, Request, State, Supplier};
use channel_registry::{Account, ChannelKind, ChannelRegistration, ChannelRegistry, KeyRef};
use kernel::model::{AccountId, ChannelId, CreditId, Currency, ModelId, Money, UnixMillis};
use relay_gateway::{GatewayError, RelayGateway, Services};
use relay_http::{ChannelEndpoint, HttpUpstream, Timeouts, UpstreamKey, UpstreamUrl};
use runtime::ports::Gateway;
use sqlx::PgPool;
use std::sync::Arc;
use std::time::Duration;
use supply_postgres::{CatalogRecord, ListingStatus};
use tokio::net::TcpListener;

const BODY: &[u8] = br#"{"model":"m","messages":[{"role":"user","content":"hello"}]}"#;

fn id(request: &str) -> Request {
    Request {
        channel: ChannelId("bounded".into()),
        customer: "client".into(),
        request: request.into(),
    }
}

async fn pool(scope: &str) -> PgPool {
    use std::sync::atomic::{AtomicU32, Ordering};
    static NEXT: AtomicU32 = AtomicU32::new(0);
    let n = NEXT.fetch_add(1, Ordering::Relaxed);
    let url = std::env::var("DATABASE_URL").unwrap();
    let name = format!("relay_quota_{scope}_{n}_{}", std::process::id());
    let admin = PgPool::connect(&url).await.unwrap();
    sqlx::query(sqlx::AssertSqlSafe(format!("CREATE SCHEMA {name}")))
        .execute(&admin)
        .await
        .unwrap();
    admin.close().await;
    let sep = if url.contains('?') { '&' } else { '?' };
    PgPool::connect(&format!("{url}{sep}options=-c%20search_path%3D{name}"))
        .await
        .unwrap()
}

async fn policy(pool: &PgPool) -> Control {
    let registry = ChannelRegistry::new(pool.clone());
    registry.migrate().await.unwrap();
    registry
        .upsert(&ChannelRegistration {
            id: id("a").channel,
            kind: ChannelKind::Qiniu,
            account: Account("upstream".into()),
            key_ref: KeyRef("reference".into()),
            updated_at: UnixMillis(1),
        })
        .await
        .unwrap();
    let control = Control::new(pool.clone());
    control.migrate().await.unwrap();
    control
        .supplier(&Supplier {
            id: "vendor".into(),
            name: "Vendor".into(),
            owner_id: "operator".into(),
            enabled: true,
            revision: 1,
        })
        .await
        .unwrap();
    control
        .platform(&Platform {
            id: "site".into(),
            supplier_id: "vendor".into(),
            enabled: true,
            revision: 1,
        })
        .await
        .unwrap();
    control
}

fn limits() -> Limits {
    Limits {
        channel: id("a").channel,
        platform_id: "site".into(),
        enabled: true,
        physical: Some(1),
        committed: Some(1),
        quota: Some(1),
        healthy_until_ms: Some(i64::MAX),
        revision: 1,
    }
}

type Service = TrackedChatServices<NoLimitReport, StaticPrices, NoLimitReport>;
type Raw = Arc<PostgresWallet<SystemClock>>;

async fn setup(
    pool: &PgPool,
    endpoint: ChannelEndpoint,
    tasks: ActiveTasks,
) -> (Service, Raw, String) {
    PostgresWallet::<SystemClock>::migrate(pool).await.unwrap();
    let wallet = Arc::new(PostgresWallet::new(pool.clone(), SystemClock));
    let a = AccountId(id("a").customer);
    wallet.open_account(&a, Currency::Usd).await.unwrap();
    wallet
        .credit(
            &a,
            &CreditId("fund".into()),
            Money {
                currency: Currency::Usd,
                minor_units: 500,
            },
        )
        .await
        .unwrap();
    let (catalog, listings) = crate::catalog::from_pool_pair(pool.clone()).await.unwrap();
    catalog
        .upsert(&CatalogRecord {
            model: ModelId("m".into()),
            channel: id("a").channel,
            status: ListingStatus::Listed,
            max_output_tokens: 10,
            updated_at: UnixMillis(1),
        })
        .await
        .unwrap();
    let (keys, types) =
        crate::identity::from_pool_with_customers(self::pool("keys").await, Arc::clone(&wallet))
            .await
            .unwrap();
    let issued = identity::ports::KeyLifecycle::issue(&keys, &a)
        .await
        .unwrap();
    let models = [ModelConfig {
        id: "m".into(),
        max_output_tokens: 10,
        input_minor: 2,
        cached_minor: 1,
        output_minor: 3,
    }];
    let upstream = HttpUpstream::from_channels(
        [
            (id("a").channel, endpoint.clone()),
            (ChannelId("reserve".into()), endpoint),
        ],
        Timeouts::DEFAULT,
    )
    .unwrap();
    let persistent = PersistingWallet::new(Arc::clone(&wallet), ActiveHolds::default());
    let svc = ChatServices::new(
        Arc::new(keys),
        Arc::clone(&wallet),
        relay_openai::OpenAiChat::new(models.iter().map(ModelConfig::limit)).unwrap(),
        upstream,
        StaticPrices::new(&models),
        NoLimitReport,
        NoLimitReport,
    )
    .with_listings(listings)
    .with_customer_types(types)
    .with_persisting(persistent, tasks);
    (svc, wallet, issued.plaintext.0)
}

#[tokio::test]
async fn tracked_gateway_checks_capacity_before_freeze_and_through_delivery() {
    let pool = pool("route").await;
    let control = policy(&pool).await;
    let ln = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = UpstreamUrl::parse(&format!("http://{}/", ln.local_addr().unwrap())).unwrap();
    let tasks = ActiveTasks::default();
    let endpoint = ChannelEndpoint::new(url, UpstreamKey::new("local-only").unwrap());
    let (svc, wallet, key) = setup(&pool, endpoint, tasks.clone()).await;
    let model = ModelId("m".into());
    assert_eq!(svc.resolve_routes(&model).await.unwrap().unwrap().len(), 1);
    let svc = svc.with_capacity(control.clone());
    assert_eq!(svc.resolve_routes(&model).await.unwrap(), Some(vec![]));
    control.configure(&limits()).await.unwrap();
    let gate = Arc::new(tokio::sync::Notify::new());
    let entered = Arc::new(tokio::sync::Notify::new());
    let (g, e) = (gate.clone(), entered.clone());
    let server = tokio::spawn(async move {
        let app = Router::new().route(
            "/",
            post(move || async move {
                e.notify_one();
                g.notified().await;
                r#"{"usage":{"prompt_tokens":2,"completion_tokens":3,"total_tokens":5,"prompt_tokens_details":{"cached_tokens":0,"audio_tokens":0},"completion_tokens_details":{"reasoning_tokens":0,"audio_tokens":0,"accepted_prediction_tokens":0,"rejected_prediction_tokens":0}}}"#
            }),
        );
        axum::serve(ln, app).await.unwrap();
    });
    let gateway = RelayGateway::new(svc);
    let (gw, k) = (gateway.clone(), key.clone());
    let hit = tokio::spawn(async move {
        scope_active_hold(gw.handle(&k, Some("first"), BODY))
            .await
            .unwrap()
            .status
    });
    tokio::time::timeout(Duration::from_secs(5), entered.notified())
        .await
        .unwrap();
    assert_eq!(control.state(&id("first")).await.unwrap(), State::Running);
    assert!(matches!(
        scope_active_hold(gateway.handle(&key, Some("second"), BODY)).await,
        Err(GatewayError::PricesUnavailable)
    ));
    assert_eq!(
        sqlx::query_scalar::<_, i64>("SELECT count(*) FROM holds")
            .fetch_one(&pool)
            .await
            .unwrap(),
        1
    );
    gate.notify_one();
    assert_eq!(hit.await.unwrap(), 200);
    tokio::time::timeout(Duration::from_secs(5), tasks.drain())
        .await
        .unwrap();
    assert_eq!(
        control.state(&id("first")).await.unwrap(),
        State::Settled(1)
    );
    let status = control.status(&id("first").channel).await.unwrap();
    assert_eq!(
        (status.active, status.consumed, status.blocked),
        (0, 1, Some(Blocked::Exhausted))
    );
    assert_eq!(
        gateway.services().resolve_routes(&model).await.unwrap(),
        Some(vec![])
    );
    let account = AccountId(id("first").customer);
    assert_eq!(
        wallet
            .balance(&account, Currency::Usd)
            .await
            .unwrap()
            .minor_units,
        487
    );
    server.abort();
}

fn quote() -> billing::model::PricingBasis {
    use billing::model::{PricingBasis, SellingPriceVersionId, TokenPrices};
    use kernel::model::CustomerType;
    let cost = Money {
        currency: Currency::Usd,
        minor_units: 1,
    };
    let price = TokenPrices {
        input: cost,
        output: cost,
        cached_input: cost,
    };
    PricingBasis {
        channel: id("a").channel,
        model: ModelId("m".into()),
        price: SellingPriceVersionId("v".into()),
        cost: price,
        selling: price,
        customer: CustomerType::Stable,
        at: UnixMillis(1),
    }
}

#[tokio::test]
async fn only_confirmed_success_finishes_after_the_body() {
    use super::capacity::{finish, prepare, scope};
    use billing::model::HoldId;
    use kernel::model::RequestId;
    use relay_gateway::Dispatch;
    use router::ports::Upstream as _;

    for (label, code, complete, before, after) in [
        ("success", 299, true, State::Running, State::Settled(1)),
        ("interrupted", 200, false, State::Running, State::Running),
        ("redirect", 300, false, State::Settled(1), State::Settled(1)),
    ] {
        let pool = pool(label).await;
        let control = policy(&pool).await;
        control.configure(&limits()).await.unwrap();
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url =
            UpstreamUrl::parse(&format!("http://{}/", listener.local_addr().unwrap())).unwrap();
        let upstream = HttpUpstream::new(url, UpstreamKey::new("local-only").unwrap());
        let status = axum::http::StatusCode::from_u16(code).unwrap();
        let server = tokio::spawn(async move {
            let app = Router::new().route("/", post(move || async move { (status, "reply") }));
            axum::serve(listener, app).await.unwrap();
        });
        let basis = quote();
        let request = id(label);
        let attempt = Dispatch {
            channel: &basis.channel,
            account: &AccountId(request.customer.clone()),
            request: &RequestId(label.into()),
            basis: &basis,
            hold: &HoldId("held".into()),
            upstream_model: &basis.model,
        };
        Box::pin(scope(async {
            let (_, permit) = prepare(
                Some(&control),
                &attempt,
                &NoLimitReport,
                async { Ok(None) },
                || true,
            )
            .await
            .unwrap();
            let response = upstream.call(&basis.channel, BODY.to_vec(), false).await;
            assert_eq!(response.as_ref().unwrap().status, code);
            permit.unwrap().response(&response, &NoLimitReport).await;
            assert_eq!(control.state(&request).await.unwrap(), before);
            finish(Arc::new(NoLimitReport), &basis.channel, complete).await;
            assert_eq!(control.state(&request).await.unwrap(), after);
        }))
        .await;
        server.abort();
    }
}

#[tokio::test]
async fn failed_record_or_recheck_releases_only_unsent_requests() {
    use super::capacity::{prepare, scope};
    use billing::model::HoldId;
    use kernel::model::RequestId;
    use relay_gateway::Dispatch;
    use relay_http::UpstreamError;

    let pool = pool("dispatch").await;
    let control = policy(&pool).await;
    control.configure(&limits()).await.unwrap();
    let basis = quote();
    let account = AccountId(id("a").customer);
    let hold = HoldId("held".into());
    Box::pin(scope(async {
        for label in [
            "storage",
            "disabled",
            "lost",
            "unsent",
            "expired",
            "ambiguous",
        ] {
            let request = RequestId(label.into());
            let attempt = Dispatch {
                channel: &basis.channel,
                account: &account,
                request: &request,
                basis: &basis,
                hold: &hold,
                upstream_model: &basis.model,
            };
            let result = prepare(
                Some(&control),
                &attempt,
                &NoLimitReport,
                async {
                    if label == "storage" {
                        return Err("not recorded".into());
                    }
                    if label == "disabled" {
                        control
                            .configure(&Limits {
                                enabled: false,
                                revision: 2,
                                ..limits()
                            })
                            .await
                            .unwrap();
                    }
                    Ok(None)
                },
                || label != "lost",
            )
            .await;
            let expected = match label {
                "storage" | "disabled" => {
                    assert!(result.is_err());
                    if label == "disabled" {
                        control
                            .configure(&Limits {
                                revision: 3,
                                ..limits()
                            })
                            .await
                            .unwrap();
                    }
                    State::Released
                }
                "lost" => {
                    assert!(result.is_err());
                    State::Settled(0)
                }
                "unsent" | "expired" => {
                    let error = if label == "expired" {
                        UpstreamError::BeforeSendTimeout
                    } else {
                        UpstreamError::UnknownChannel
                    };
                    let (_, permit) = result.unwrap();
                    permit.unwrap().response(&Err(error), &NoLimitReport).await;
                    State::Settled(0)
                }
                _ => {
                    let (_, permit) = result.unwrap();
                    permit
                        .unwrap()
                        .response(&Err(UpstreamError::FirstByteTimeout), &NoLimitReport)
                        .await;
                    State::Running
                }
            };
            assert_eq!(control.state(&id(label)).await.unwrap(), expected);
        }
    }))
    .await;
    let status = control.status(&basis.channel).await.unwrap();
    assert_eq!((status.active, status.reserved, status.consumed), (1, 1, 0));
}

#[tokio::test]
async fn malformed_complete_text_reply_keeps_money_frozen_but_ends_dispatch() {
    let pool = pool("protocol").await;
    let control = policy(&pool).await;
    control.configure(&limits()).await.unwrap();
    let ln = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = UpstreamUrl::parse(&format!("http://{}/v1", ln.local_addr().unwrap())).unwrap();
    let tasks = ActiveTasks::default();
    let endpoint = ChannelEndpoint::new(url, UpstreamKey::new("local-only").unwrap())
        .with_text_protocol("compatible", &[("m".into(), "m".into())].into())
        .unwrap();
    let (svc, wallet, key) = setup(&pool, endpoint, tasks.clone()).await;
    let server = tokio::spawn(async move {
        let app = Router::new().route("/v1/chat/completions", post(|| async { "malformed" }));
        axum::serve(ln, app).await.unwrap();
    });
    let gateway = RelayGateway::new(svc.with_capacity(control.clone()));
    let invalid = scope_active_hold(gateway.handle(&key, Some("invalid"), BODY))
        .await
        .unwrap();
    assert_eq!(invalid.status, 400);
    assert_eq!(
        control.state(&id("invalid")).await.unwrap(),
        State::Settled(0)
    );
    let body = br#"{"model":"m","max_tokens":1,"messages":[{"role":"user","content":"hello"}]}"#;
    let response = scope_active_hold(gateway.handle(&key, Some("bad"), body)).await;
    assert!(matches!(response, Err(GatewayError::Upstream)));
    tokio::time::timeout(Duration::from_secs(5), tasks.drain())
        .await
        .unwrap();
    let account = AccountId(id("bad").customer);
    assert_eq!(
        wallet
            .balance(&account, Currency::Usd)
            .await
            .unwrap()
            .minor_units,
        500 - 2 * i64::try_from(body.len()).unwrap() - 3
    );
    assert_eq!(control.state(&id("bad")).await.unwrap(), State::Settled(1));
    let status = control.status(&id("bad").channel).await.unwrap();
    assert_eq!((status.active, status.reserved, status.consumed), (0, 0, 1));
    server.abort();
}

#[tokio::test]
async fn loss_of_last_slot_after_selection_skips_only_the_unavailable_route() {
    let pool = pool("race").await;
    let control = policy(&pool).await;
    control.configure(&limits()).await.unwrap();
    let ln = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = UpstreamUrl::parse(&format!("http://{}/", ln.local_addr().unwrap())).unwrap();
    let endpoint = ChannelEndpoint::new(url, UpstreamKey::new("local-only").unwrap());
    let tasks = ActiveTasks::default();
    let (svc, wallet, key) = setup(&pool, endpoint, tasks.clone()).await;
    let spare = ChannelId("reserve".into());
    let registry = ChannelRegistry::new(pool.clone());
    let registration = registry.get(&id("a").channel).await.unwrap();
    registry
        .upsert(&ChannelRegistration {
            id: spare.clone(),
            ..registration
        })
        .await
        .unwrap();
    control
        .configure(&Limits {
            channel: spare.clone(),
            ..limits()
        })
        .await
        .unwrap();
    supply_postgres::PostgresCatalog::new(pool.clone())
        .upsert(&CatalogRecord {
            model: ModelId("m".into()),
            channel: spare.clone(),
            status: ListingStatus::Listed,
            max_output_tokens: 10,
            updated_at: UnixMillis(1),
        })
        .await
        .unwrap();
    sqlx::raw_sql(
        "CREATE FUNCTION reduce_capacity() RETURNS trigger LANGUAGE plpgsql AS $$
         BEGIN UPDATE supply_channel_limits SET physical=0,revision=2 WHERE channel='bounded';
         RETURN NEW; END $$;
         CREATE TRIGGER race_limit AFTER INSERT ON holds FOR EACH ROW EXECUTE FUNCTION reduce_capacity()",
    ).execute(&pool).await.unwrap();
    let server = tokio::spawn(async move {
        let app = Router::new().route(
            "/",
            post(|| async { (axum::http::StatusCode::BAD_REQUEST, "bad request") }),
        );
        axum::serve(ln, app).await.unwrap();
    });
    let gateway = RelayGateway::new(svc.with_capacity(control.clone()));
    let response = scope_active_hold(gateway.handle(&key, Some("race"), BODY))
        .await
        .unwrap();
    assert_eq!(response.status, 400);
    tokio::time::timeout(Duration::from_secs(5), tasks.drain())
        .await
        .unwrap();
    let original = control.status(&id("race").channel).await.unwrap();
    assert_eq!(
        (
            original.active,
            original.reserved,
            original.consumed,
            original.blocked
        ),
        (0, 0, 0, Some(Blocked::Full))
    );
    let assigned = Request {
        channel: spare,
        ..id("race")
    };
    assert_eq!(control.state(&assigned).await.unwrap(), State::Settled(1));
    let account = AccountId(id("race").customer);
    assert_eq!(
        wallet
            .balance(&account, Currency::Usd)
            .await
            .unwrap()
            .minor_units,
        500
    );
    assert_eq!(
        sqlx::query_scalar::<_, i64>("SELECT count(*) FROM holds")
            .fetch_one(&pool)
            .await
            .unwrap(),
        1
    );
    server.abort();
}
