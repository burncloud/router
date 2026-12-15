use super::{
    collect_for, parse, receipt, ActiveHolds, Failure, FencedWallet, PendingHold, PricingBasis,
};
use crate::billing::InstanceLock;
use crate::chat::NoLimitReport;
use axum::{extract::Path, routing::get, Router};
use billing::model::{DiscountVersionId, OfficialPriceVersionId, SellingPriceVersion};
use billing::ports::Wallet;
use kernel::model::{AccountId, CreditId, Currency, KeyId, Money, RequestId};
use relay_http::{ChannelEndpoint, HttpUpstream, Timeouts, UpstreamKey, UpstreamUrl};
use sha2::{Digest as _, Sha256};
use sqlx::{Connection, PgConnection};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;

#[test]
fn only_empty_receipts_can_report_unavailability_or_failure() {
    let mut doc = serde_json::json!({
        "trace":"tr", "model":"wire", "channel":"c", "outcome":"failed",
        "input_tokens":0, "cached_input_tokens":0, "output_tokens":0
    });
    let check = |value: &serde_json::Value, accepted| {
        parse(value.to_string().as_bytes(), "tr", "c", "wire", accepted)
    };
    assert!(
        matches!(check(&doc, false), Ok(Some(t)) if t.input_tokens == 0
        && t.cached_input_tokens == 0 && t.output_tokens == 0)
    );
    assert!(matches!(check(&doc, true), Err(Failure::Invalid)));
    for field in ["trace", "model", "channel"] {
        let mut changed = doc.clone();
        changed[field] = "other".into();
        assert!(matches!(check(&changed, false), Err(Failure::Changed)));
    }
    doc["outcome"] = "unavailable".into();
    for accepted in [true, false] {
        assert!(matches!(check(&doc, accepted), Ok(None)));
    }
    for field in ["input_tokens", "cached_input_tokens", "output_tokens"] {
        for status in ["failed", "unavailable"] {
            let mut changed = doc.clone();
            changed["outcome"] = status.into();
            changed[field] = 1.into();
            assert!(matches!(check(&changed, false), Err(Failure::Invalid)));
        }
    }
}

async fn prepare_source(wallet: FencedWallet, url: &str, basis: &PricingBasis) -> FencedWallet {
    let prices = crate::pricing::from_pool(wallet.3.clone()).await.unwrap();
    sqlx::query("CREATE COLLATION model_nocase (provider=icu, locale='und-u-ks-level2', deterministic=false)")
        .execute(&wallet.3).await.unwrap();
    sqlx::query(
        "ALTER TABLE selling_price_versions ALTER COLUMN model TYPE text COLLATE model_nocase",
    )
    .execute(&wallet.3)
    .await
    .unwrap();
    prices
        .store()
        .insert_selling(SellingPriceVersion {
            id: basis.price.clone(),
            model: basis.model.clone(),
            channel: basis.channel.clone(),
            cost: basis.cost,
            selling: basis.selling,
            effective_at: basis.at,
            official: OfficialPriceVersionId("official".into()),
            discount: DiscountVersionId("discount".into()),
        })
        .await
        .unwrap();
    let endpoint = ChannelEndpoint::new(
        UpstreamUrl::parse(url).unwrap(),
        UpstreamKey::new("test").unwrap(),
    )
    .with_usage_lookup()
    .unwrap();
    let upstream =
        HttpUpstream::from_channels([(basis.channel.clone(), endpoint)], Timeouts::DEFAULT)
            .unwrap();
    wallet
        .with_usage_source(upstream, prices, &NoLimitReport)
        .await
        .unwrap()
}

async fn open_hold(wallet: &FencedWallet, basis: &PricingBasis, url: &str) -> PendingHold {
    let account = AccountId("customer".into());
    let request = RequestId("pending".into());
    let key = KeyId("key".into());
    let amount = Money {
        currency: Currency::Usd,
        minor_units: 200,
    };
    wallet
        .0
        .open_account(&account, Currency::Usd)
        .await
        .unwrap();
    wallet
        .0
        .credit(&account, &CreditId("fund".into()), amount)
        .await
        .unwrap();
    let hold = wallet
        .0
        .hold(&account, &request, &key, None, amount)
        .await
        .unwrap();
    sqlx::query("INSERT INTO relay_dispatches
        (account,request,hold_token,channel,upstream_model,endpoint_hash,quote,lookup_required,accepted)
        VALUES ($1,$2,$3,$4,'wire',$5,$6,TRUE,TRUE)")
        .bind(&account.0).bind(&request.0).bind(&hold.0).bind(&basis.channel.0)
        .bind(Sha256::digest(url.as_bytes()).to_vec())
        .bind(receipt::encode(None,basis).unwrap())
        .execute(&wallet.3).await.unwrap();
    PendingHold {
        account,
        request,
        key,
        amount,
        hold,
        created_at: basis.at,
    }
}

async fn verify_receipts(
    wallet: &FencedWallet,
    hold: &PendingHold,
    basis: &PricingBasis,
    hits: &AtomicUsize,
) {
    let active = ActiveHolds::default();
    let lookup = || collect_for(wallet, &active, std::slice::from_ref(hold), false);
    let batch = lookup().await;
    let resolved = batch.verified(hold, Some(basis)).unwrap().unwrap();
    assert_eq!(
        resolved.amount,
        Money {
            minor_units: 93,
            currency: Currency::Usd
        }
    );
    assert_eq!(resolved.basis, *basis);
    let mut changed = basis.clone();
    changed.price.0.push('x');
    assert!(matches!(
        batch.verified(hold, Some(&changed)),
        Err(Failure::Changed)
    ));
    let mut selling = basis.clone();
    selling.selling.output.minor_units += 1;
    let mut cost = basis.clone();
    cost.cost.input.minor_units += 1;
    let mut model = basis.clone();
    model.model.0.make_ascii_uppercase();
    for other in [changed, selling, cost, model] {
        sqlx::query("UPDATE relay_dispatches SET quote=$1")
            .bind(receipt::encode(None, &other).unwrap())
            .execute(&wallet.3)
            .await
            .unwrap();
        assert!(matches!(
            lookup().await.verified(hold, None),
            Err(Failure::Changed)
        ));
    }
    assert_eq!(hits.load(Ordering::SeqCst), 5);
    sqlx::query("UPDATE relay_dispatches SET channel='other',quote=$1")
        .bind(receipt::encode(None, basis).unwrap())
        .execute(&wallet.3)
        .await
        .unwrap();
    assert!(matches!(
        lookup().await.verified(hold, None),
        Err(Failure::Changed)
    ));
    sqlx::query("UPDATE relay_dispatches SET channel=$1,endpoint_hash='stale'")
        .bind(&basis.channel.0)
        .execute(&wallet.3)
        .await
        .unwrap();
    assert!(matches!(
        lookup().await.verified(hold, None),
        Err(Failure::Changed)
    ));
    assert_eq!(hits.load(Ordering::SeqCst), 5);
}

#[tokio::test]
async fn lookup_verifies_dispatch_before_sending_and_checks_prices_on_return() {
    let url = std::env::var("DATABASE_URL").expect("supplier lookup requires PostgreSQL");
    let schema = format!("supplier_lookup_{}", std::process::id());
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
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let target = format!(
        "http://{}/v1/chat/completions",
        listener.local_addr().unwrap()
    );
    let hits = Arc::new(AtomicUsize::new(0));
    let count = Arc::clone(&hits);
    let app = Router::new().route(
        "/v1/burncloud/usage/{trace}",
        get(move |Path(trace): Path<String>| {
            count.fetch_add(1, Ordering::SeqCst);
            std::future::ready(
                serde_json::json!({
                    "trace":trace,"channel":"c","model":"wire","outcome":"usage",
                    "input_tokens":10,"cached_input_tokens":3,"output_tokens":7
                })
                .to_string(),
            )
        }),
    );
    let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
    let (_,basis)=receipt::decode(r#"{"channel":"c","model":"gpt","price":"v","customer":"stable","at":1,"cost":[2,1,10],"selling":[2000000,1000000,10000000]}"#).unwrap();
    let source = prepare_source(wallet, &target, &basis).await;
    let pending = open_hold(&source, &basis, &target).await;
    verify_receipts(&source, &pending, &basis, &hits).await;
    server.abort();
    lock.release().await;
    sqlx::query(sqlx::AssertSqlSafe(format!("DROP SCHEMA {schema} CASCADE")))
        .execute(&mut admin)
        .await
        .unwrap();
}
