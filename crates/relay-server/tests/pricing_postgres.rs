#![forbid(unsafe_code)]
#![deny(warnings)]

use std::sync::atomic::{AtomicU64, Ordering};

use billing::model::{
    DiscountVersionId, ModelUsage, OfficialPriceVersionId, SellingPriceVersion,
    SellingPriceVersionId, TokenPrices, TokenUsage,
};
use billing::ports::{Pricing, Quoted};
use kernel::model::{ChannelId, Currency, ModelId, Money, UnixMillis};
use pricing_postgres::SnapshotError;
use relay_gateway::PriceSource;
use relay_server::pricing::{connect, connect_with_pool, from_pool, PricingConnectError};
use sqlx::postgres::PgPoolOptions;
use sqlx::{Connection, PgConnection, PgPool};

type TestResult<T = ()> = Result<T, Box<dyn std::error::Error>>;

fn database_url() -> Option<String> {
    match std::env::var("DATABASE_URL") {
        Ok(url) if !url.is_empty() => Some(url),
        _ => {
            assert!(
                std::env::var_os("CI").is_none(),
                "DATABASE_URL is required in CI"
            );
            None
        }
    }
}

fn usd(minor_units: u64) -> Money {
    Money {
        currency: Currency::Usd,
        minor_units,
    }
}

fn selling(
    id: &str,
    channel: &str,
    model: &str,
    effective_at: u64,
    input: u64,
    cached: u64,
    output: u64,
) -> SellingPriceVersion {
    let prices = TokenPrices {
        input: usd(input),
        cached_input: usd(cached),
        output: usd(output),
    };
    SellingPriceVersion {
        id: SellingPriceVersionId(id.to_owned()),
        channel: ChannelId(channel.to_owned()),
        model: ModelId(model.to_owned()),
        cost: prices,
        selling: prices,
        effective_at: UnixMillis(effective_at),
        official: OfficialPriceVersionId(String::from("ov-1")),
        discount: DiscountVersionId(String::from("dv-1")),
    }
}

async fn schema_pool(url: &str) -> TestResult<(String, PgPool)> {
    static NEXT: AtomicU64 = AtomicU64::new(0);
    let schema = format!(
        "prc{}_{}",
        std::process::id(),
        NEXT.fetch_add(1, Ordering::Relaxed)
    );
    let mut admin = PgConnection::connect(url).await?;
    sqlx::query(sqlx::AssertSqlSafe(format!("CREATE SCHEMA {schema}")))
        .execute(&mut admin)
        .await?;
    admin.close().await?;
    let search_path = format!("SET search_path TO {schema}");
    let pool = PgPoolOptions::new()
        .max_connections(4)
        .after_connect(move |connection, _meta| {
            let search_path = search_path.clone();
            Box::pin(async move {
                sqlx::query(sqlx::AssertSqlSafe(search_path))
                    .execute(&mut *connection)
                    .await?;
                Ok(())
            })
        })
        .connect(url)
        .await?;
    Ok((schema, pool))
}

async fn drop_schema(url: &str, schema: &str) -> TestResult {
    let mut admin = PgConnection::connect(url).await?;
    sqlx::query(sqlx::AssertSqlSafe(format!(
        "DROP SCHEMA IF EXISTS {schema} CASCADE"
    )))
    .execute(&mut admin)
    .await?;
    admin.close().await?;
    Ok(())
}

#[tokio::test]
async fn postgres_prices_snapshots_effective_version_and_ignores_candidates() -> TestResult {
    let Some(url) = database_url() else {
        return Ok(());
    };
    let (schema, pool) = schema_pool(&url).await?;
    let prices = from_pool(pool.clone()).await?;
    assert_eq!(format!("{prices:?}"), "PostgresPrices(..)");
    let _again = from_pool(pool.clone()).await?;
    let ch = ChannelId(String::from("ch-qiniu"));
    let model = ModelId(String::from("gpt-4o-mini"));
    let v1 = selling(
        "sv-1",
        "ch-qiniu",
        "gpt-4o-mini",
        100,
        1_000_000,
        0,
        2_000_000,
    );
    let v2 = selling(
        "sv-2",
        "ch-qiniu",
        "gpt-4o-mini",
        200,
        3_000_000,
        1_000_000,
        4_000_000,
    );
    let cand = selling(
        "cand-1",
        "ch-qiniu",
        "cand-only",
        50,
        1_000_000,
        0,
        2_000_000,
    );
    prices
        .store()
        .insert_selling(v1.clone())
        .await
        .map_err(|err| format!("{err:?}"))?;
    prices
        .store()
        .insert_candidate(cand)
        .await
        .map_err(|err| format!("{err:?}"))?;

    let before = prices.snapshot(&ch, &model, UnixMillis(99)).await;
    assert!(matches!(before, Err(SnapshotError::NoPrice)));

    let cand_err = prices
        .snapshot(&ch, &ModelId(String::from("cand-only")), UnixMillis(150))
        .await;
    assert!(matches!(cand_err, Err(SnapshotError::NoPrice)));

    let snap1 = prices.snapshot(&ch, &model, UnixMillis(150)).await?;
    assert_eq!(Quoted::version(&snap1), &v1);

    prices
        .store()
        .insert_selling(v2.clone())
        .await
        .map_err(|err| format!("{err:?}"))?;

    let usage = ModelUsage {
        model: model.clone(),
        tokens: TokenUsage {
            input_tokens: 10,
            cached_input_tokens: 2,
            output_tokens: 5,
        },
    };
    assert_eq!(snap1.price(&usage)?, usd(22));

    let snap2 = prices.snapshot(&ch, &model, UnixMillis(200)).await?;
    assert_eq!(snap2.version(), &v2);
    assert_eq!(snap2.price(&usage)?, usd(52));

    pool.close().await;
    drop_schema(&url, &schema).await
}

#[tokio::test]
async fn connect_migrates_and_rejects_malformed_url() -> TestResult {
    let outcome = connect("not-a-postgres-url").await;
    assert!(matches!(outcome, Err(PricingConnectError::Connect(_))));
    let pool_outcome = connect_with_pool("not-a-postgres-url").await;
    assert!(matches!(pool_outcome, Err(PricingConnectError::Connect(_))));
    let Some(url) = database_url() else {
        return Ok(());
    };
    let prices = connect(&url).await?;
    let missing = prices
        .snapshot(
            &ChannelId(String::from("no-such-ch")),
            &ModelId(String::from("no-such-model")),
            UnixMillis(1),
        )
        .await;
    assert!(matches!(missing, Err(SnapshotError::NoPrice)));
    let (prices_with_pool, pool) = connect_with_pool(&url).await?;
    let ping: i32 = sqlx::query_scalar("SELECT 1").fetch_one(&pool).await?;
    assert_eq!(ping, 1);
    let missing_again = prices_with_pool
        .snapshot(
            &ChannelId(String::from("no-such-ch")),
            &ModelId(String::from("no-such-model")),
            UnixMillis(1),
        )
        .await;
    assert!(matches!(missing_again, Err(SnapshotError::NoPrice)));
    pool.close().await;
    Ok(())
}
