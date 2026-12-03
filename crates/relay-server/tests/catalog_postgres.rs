#![deny(warnings)]

use std::sync::atomic::{AtomicU64, Ordering};

use kernel::model::{ChannelId, ModelId, UnixMillis};
use relay_server::catalog::{connect, from_pool, CatalogConnectError, RouteError, Routes};
use sqlx::postgres::PgPoolOptions;
use sqlx::{Connection, PgConnection, PgPool};
use supply_postgres::{CatalogRecord, ListingStatus};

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

fn model(name: &str) -> ModelId {
    ModelId(name.to_owned())
}

fn record(name: &str, channel: &str, status: ListingStatus) -> CatalogRecord {
    CatalogRecord {
        model: model(name),
        channel: ChannelId(channel.to_owned()),
        status,
        max_output_tokens: 4096,
        updated_at: UnixMillis(1),
    }
}

async fn schema_pool(url: &str) -> TestResult<(String, PgPool)> {
    static NEXT: AtomicU64 = AtomicU64::new(0);
    let schema = format!(
        "cat{}_{}",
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
async fn postgres_catalog_routes_listed_and_rejects_the_rest() -> TestResult {
    let Some(url) = database_url() else {
        return Ok(());
    };
    let (schema, pool) = schema_pool(&url).await?;
    let catalog = from_pool(pool.clone()).await?;
    catalog
        .upsert(&record("gpt-4o-mini", "ch-openai", ListingStatus::Listed))
        .await?;
    catalog
        .upsert(&record("qwen-old", "ch-qwen", ListingStatus::Delisted))
        .await?;
    let routes = Routes::new(catalog);
    let route = routes.resolve(&model("gpt-4o-mini")).await?;
    assert_eq!(route.model, model("gpt-4o-mini"));
    assert_eq!(route.channel, ChannelId(String::from("ch-openai")));
    for name in ["qwen-old", "GPT-4o-mini", "gpt-4o", ""] {
        assert!(
            matches!(
                routes.resolve(&model(name)).await,
                Err(RouteError::UnknownModel)
            ),
            "{name}"
        );
    }
    pool.close().await;
    drop_schema(&url, &schema).await
}

#[tokio::test]
async fn from_pool_migration_can_run_twice() -> TestResult {
    let Some(url) = database_url() else {
        return Ok(());
    };
    let (schema, pool) = schema_pool(&url).await?;
    let first = from_pool(pool.clone()).await?;
    first
        .upsert(&record("m", "c", ListingStatus::Listed))
        .await?;
    let second = from_pool(pool.clone()).await?;
    assert_eq!(second.get(&model("m")).await?.channel.0, "c");
    pool.close().await;
    drop_schema(&url, &schema).await
}

#[tokio::test]
async fn connect_migrates_the_database() -> TestResult {
    let Some(url) = database_url() else {
        return Ok(());
    };
    let routes = Routes::new(connect(&url).await?);
    assert!(matches!(
        routes.resolve(&model("no-such-model-connect-test")).await,
        Err(RouteError::UnknownModel)
    ));
    Ok(())
}

#[tokio::test]
async fn connect_reports_a_malformed_database_url() {
    let outcome = connect("not-a-postgres-url").await;
    assert!(matches!(outcome, Err(CatalogConnectError::Connect(_))));
}
