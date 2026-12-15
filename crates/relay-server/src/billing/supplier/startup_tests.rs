use super::{receipt, FencedWallet, PostgresError, PostgresPrices, PricingBasis};
use crate::billing::InstanceLock;
use crate::chat::NoLimitReport;
use axum::{extract::Path, routing::get, Router};
use billing::model::{DiscountVersionId, OfficialPriceVersionId, SellingPriceVersion};
use billing::ports::Wallet;
use kernel::model::{AccountId, CreditId, Currency, KeyId, Money, RequestId, UnixMillis};
use relay_http::{ChannelEndpoint, HttpUpstream, Timeouts, UpstreamKey, UpstreamUrl};
use sha2::{Digest as _, Sha256};
use sqlx::{Connection, PgConnection};
use std::sync::Arc;

#[tokio::test]
async fn startup_checks_four_parallel_receipts_and_rejects_competing_settlements() {
    let url = std::env::var("DATABASE_URL").expect("receipt startup requires PostgreSQL");
    let schema = format!("supplier_startup_{}", std::process::id());
    let mut admin = PgConnection::connect(&url).await.unwrap();
    sqlx::query(sqlx::AssertSqlSafe(format!("CREATE SCHEMA {schema}")))
        .execute(&mut admin)
        .await
        .unwrap();
    let sep = if url.contains('?') { '&' } else { '?' };
    let scoped = format!("{url}{sep}options=-c%20search_path%3D{schema}");
    let lock = InstanceLock::try_acquire(&scoped, InstanceLock::DEFAULT_TTL)
        .await
        .unwrap()
        .unwrap();
    let wallet = lock.connect_wallet().await.unwrap();
    let (_,basis)=receipt::decode(r#"{"channel":"c","model":"gpt","price":"v","customer":"stable","at":2,"cost":[2,1,10],"selling":[2000000,1000000,10000000]}"#).unwrap();
    let prices = crate::pricing::from_pool(wallet.3.clone()).await.unwrap();
    prices
        .store()
        .insert_selling(SellingPriceVersion {
            id: basis.price.clone(),
            model: basis.model.clone(),
            channel: basis.channel.clone(),
            cost: basis.cost,
            selling: basis.selling,
            effective_at: UnixMillis(1),
            official: OfficialPriceVersionId("official".into()),
            discount: DiscountVersionId("discount".into()),
        })
        .await
        .unwrap();
    for cases in [
        &["amount"][..],
        &["basis"],
        &["paid", "zero", "third", "fourth"],
    ] {
        check_startup(&wallet, &basis, &prices, cases).await;
    }
    lock.release().await;
    sqlx::query(sqlx::AssertSqlSafe(format!("DROP SCHEMA {schema} CASCADE")))
        .execute(&mut admin)
        .await
        .unwrap();
}

async fn dispatch(
    wallet: &FencedWallet,
    basis: &PricingBasis,
    url: &str,
    name: &str,
) -> (String, billing::model::HoldId) {
    let account = AccountId(name.into());
    let request = RequestId("pending".into());
    let key = KeyId("key".into());
    let amount = Money {
        currency: Currency::Usd,
        minor_units: 200,
    };
    let store = &wallet.0;
    store.open_account(&account, Currency::Usd).await.unwrap();
    store
        .credit(&account, &CreditId("fund".into()), amount)
        .await
        .unwrap();
    let hold = store
        .hold(&account, &request, &key, None, amount)
        .await
        .unwrap();
    let trace=sqlx::query_scalar("INSERT INTO relay_dispatches
        (account,request,hold_token,channel,upstream_model,endpoint_hash,quote,lookup_required,accepted)
        VALUES ($1,$2,$3,$4,'wire',$5,$6,TRUE,TRUE) RETURNING trace::text")
        .bind(name).bind(&request.0).bind(&hold.0).bind(&basis.channel.0)
        .bind(Sha256::digest(url.as_bytes()).to_vec())
        .bind(receipt::encode(None,basis).unwrap())
        .fetch_one(&wallet.3).await.unwrap();
    (trace, hold)
}

async fn check_startup(
    wallet: &FencedWallet,
    basis: &PricingBasis,
    prices: &PostgresPrices,
    accounts: &[&str],
) {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!(
        "http://{}/v1/chat/completions",
        listener.local_addr().unwrap()
    );
    let mut by_trace = std::collections::HashMap::new();
    for &name in accounts {
        let (trace, hold) = dispatch(wallet, basis, &url, name).await;
        by_trace.insert(trace, (name.to_owned(), hold));
    }
    let rows = Arc::new(by_trace);
    let barrier = Arc::new(tokio::sync::Barrier::new(accounts.len()));
    let store = Arc::clone(&wallet.0);
    let original = basis.clone();
    let app = Router::new().route(
        "/v1/burncloud/usage/{trace}",
        get(move |Path(trace): Path<String>| {
            let (name, hold) = rows[&trace].clone();
            let barrier = Arc::clone(&barrier);
            let store = Arc::clone(&store);
            let mut saved = original.clone();
            async move {
                barrier.wait().await;
                let account = name.as_str();
                if matches!(account, "amount" | "basis") {
                    let mut amount = Money {
                        currency: Currency::Usd,
                        minor_units: 93,
                    };
                    if account == "amount" {
                        amount.minor_units += 1;
                    } else {
                        saved.price.0.push('x');
                    }
                    store
                        .record_hold_settlement(
                            &AccountId(name.clone()),
                            &RequestId("pending".into()),
                            &hold,
                            amount,
                            &saved,
                        )
                        .await
                        .unwrap();
                }
                let [input, cached, output] = if account == "zero" {
                    [0; 3]
                } else {
                    [10, 3, 7]
                };
                serde_json::json!({
                    "trace":trace,"channel":"c","model":"wire","outcome":"usage",
                    "input_tokens":input,"cached_input_tokens":cached,"output_tokens":output
                })
                .to_string()
            }
        }),
    );
    let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
    let endpoint = ChannelEndpoint::new(
        UpstreamUrl::parse(&url).unwrap(),
        UpstreamKey::new("test").unwrap(),
    )
    .with_usage_lookup()
    .unwrap();
    let upstream =
        HttpUpstream::from_channels([(basis.channel.clone(), endpoint)], Timeouts::DEFAULT)
            .unwrap();
    let result = wallet
        .clone()
        .with_usage_source(upstream, prices.clone(), &NoLimitReport)
        .await;
    server.abort();
    if accounts.len() == 1 {
        assert!(matches!(result, Err(PostgresError::UnknownEntry)));
        return;
    }
    result.unwrap();
    for &name in accounts {
        let saved = wallet
            .0
            .hold_settlement_context(&AccountId(name.into()), &RequestId("pending".into()))
            .await
            .unwrap();
        if name == "zero" {
            assert!(saved.is_none());
        } else {
            let saved = saved.unwrap();
            assert_eq!(saved.resolved_amount.unwrap().minor_units, 93);
            assert_eq!(saved.basis, *basis);
        }
    }
}
