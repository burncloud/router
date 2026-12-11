//! 渠道指标请求样本表及其幂等建表逻辑。

use sqlx::PgPool;

const MIGRATE_STATEMENTS: [&str; 2] = [
    "CREATE TABLE IF NOT EXISTS router_channel_metric_samples (id BIGSERIAL NOT NULL, channel TEXT NOT NULL, model TEXT NOT NULL, recorded_at BIGINT NOT NULL, counted BOOLEAN NOT NULL, failed BOOLEAN NOT NULL, ttft_millis BIGINT, output_tokens BIGINT, output_millis BIGINT, CONSTRAINT router_channel_metric_samples_pkey PRIMARY KEY (id), CONSTRAINT router_channel_metric_samples_channel_check CHECK (channel <> ''), CONSTRAINT router_channel_metric_samples_model_check CHECK (model <> ''), CONSTRAINT router_channel_metric_samples_recorded_at_check CHECK (recorded_at >= 0), CONSTRAINT router_channel_metric_samples_ttft_check CHECK (ttft_millis IS NULL OR ttft_millis >= 0), CONSTRAINT router_channel_metric_samples_output_tokens_check CHECK (output_tokens IS NULL OR output_tokens >= 0), CONSTRAINT router_channel_metric_samples_output_millis_check CHECK (output_millis IS NULL OR output_millis >= 0))",
    "CREATE INDEX IF NOT EXISTS router_channel_metric_samples_window_idx ON router_channel_metric_samples (channel, model, recorded_at DESC)",
];

pub(crate) async fn migrate_pool(pool: &PgPool) -> Result<(), sqlx::Error> {
    let mut tx = pool.begin().await?;
    for stmt in MIGRATE_STATEMENTS {
        sqlx::query(stmt).execute(&mut *tx).await?;
    }
    tx.commit().await
}

const INSERT_SAMPLE_SQL: &str = "INSERT INTO router_channel_metric_samples (channel, model, recorded_at, counted, failed, ttft_millis, output_tokens, output_millis) VALUES ($1, $2, $3, $4, $5, $6, $7, $8) RETURNING id";

pub(crate) async fn insert_sample(
    pool: &PgPool,
    channel: &str,
    model: &str,
    recorded_at: i64,
    counted: bool,
    failed: bool,
    ttft_millis: Option<i64>,
    output_tokens: Option<i64>,
    output_millis: Option<i64>,
) -> Result<i64, sqlx::Error> {
    sqlx::query_scalar(INSERT_SAMPLE_SQL)
        .bind(channel)
        .bind(model)
        .bind(recorded_at)
        .bind(counted)
        .bind(failed)
        .bind(ttft_millis)
        .bind(output_tokens)
        .bind(output_millis)
        .fetch_one(pool)
        .await
}
