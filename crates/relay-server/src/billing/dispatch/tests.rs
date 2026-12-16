use super::{record, Attempt, PersistingWallet};
use crate::billing::{ActiveHolds, InstanceLock};
use billing::model::{PricingBasis, SellingPriceVersionId, TokenPrices};
use billing::ports::Wallet;
use kernel::model::{
    AccountId, ChannelId, CreditId, Currency, CustomerType, KeyId, ModelId, Money, RequestId,
    UnixMillis,
};
use relay_gateway::Dispatch;
use sqlx::{Connection, PgConnection};

fn usd(minor_units: u64) -> Money {
    Money {
        currency: Currency::Usd,
        minor_units,
    }
}

fn basis() -> PricingBasis {
    let prices = TokenPrices {
        input: usd(1),
        cached_input: usd(0),
        output: usd(2),
    };
    PricingBasis {
        channel: ChannelId("local".into()),
        model: ModelId("test".into()),
        price: SellingPriceVersionId("v1".into()),
        customer: CustomerType::Cheapest,
        at: UnixMillis(1),
        selling: prices,
        cost: prices,
    }
}

#[tokio::test]
async fn stale_rejection_cannot_replace_a_retry_or_an_accepted_response() {
    let url = std::env::var("DATABASE_URL").expect("requires local PostgreSQL");
    let schema = format!("dispatch_rejection_{}", std::process::id());
    let mut db = PgConnection::connect(&url).await.unwrap();
    sqlx::query(sqlx::AssertSqlSafe(format!("CREATE SCHEMA {schema}")))
        .execute(&mut db)
        .await
        .unwrap();
    let sep = if url.contains('?') { '&' } else { '?' };
    let scoped = format!("{url}{sep}options=-c%20search_path%3D{schema}");
    let acquire = async || {
        InstanceLock::try_acquire(&scoped, InstanceLock::DEFAULT_TTL)
            .await
            .unwrap()
            .unwrap()
    };
    let lease = acquire().await;
    let fenced = lease.connect_wallet().await.unwrap();
    let live = PersistingWallet::fenced(&fenced, ActiveHolds::default());
    let account = AccountId("test".into());
    let basis = basis();
    let key = KeyId("key".into());
    fenced
        .0
        .open_account(&account, Currency::Usd)
        .await
        .unwrap();
    fenced
        .0
        .credit(&account, &CreditId("fund".into()), usd(100))
        .await
        .unwrap();
    for (name, status) in [
        ("accepted", Some(200)),
        ("in_flight", None),
        ("rejected", Some(429)),
    ] {
        let request = RequestId(name.into());
        let hold = live
            .hold(&account, &request, &key, None, usd(10))
            .await
            .unwrap();
        let start = || {
            record(
                &fenced.3,
                Attempt {
                    account: &account,
                    request: &request,
                    hold: &hold,
                    basis: &basis,
                    upstream_model: &basis.model,
                    endpoint: "http://127.0.0.1/",
                    lookup: true,
                },
            )
        };
        let dispatch = Dispatch {
            account: &account,
            request: &request,
            hold: &hold,
            channel: &basis.channel,
            basis: &basis,
            upstream_model: &basis.model,
        };
        let first = start().await.unwrap();
        live.record_response(&dispatch, &first, 503).await.unwrap();
        let next = start().await.unwrap();
        assert_ne!(first, next);
        assert!(live.record_response(&dispatch, &first, 503).await.is_err());
        assert!(live.record_response(&dispatch, &next, 600).await.is_err());
        if let Some(status) = status {
            live.record_response(&dispatch, &next, status)
                .await
                .unwrap();
            assert!(live.record_response(&dispatch, &next, 503).await.is_err());
        }
        if status == Some(200) {
            assert!(start().await.is_err());
        }
    }
    lease.release().await;
    let successor = acquire().await;
    let fenced = successor.connect_wallet().await.unwrap();
    let ids: Vec<String> = sqlx::query_scalar("SELECT request FROM relay_pending_releases")
        .fetch_all(&fenced.3)
        .await
        .unwrap();
    assert_eq!(ids, ["rejected"]);
    successor.release().await;
    sqlx::query(sqlx::AssertSqlSafe(format!("DROP SCHEMA {schema} CASCADE")))
        .execute(&mut db)
        .await
        .unwrap();
}
