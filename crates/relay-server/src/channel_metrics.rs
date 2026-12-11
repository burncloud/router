
//! 渠道指标请求样本表及其幂等建表逻辑。

use sqlx::PgPool;

/// 一条渠道指标请求样本。
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ChannelMetricSample<'a> {
    /// 渠道标识。
    pub channel: &'a str,
    /// 模型标识。
    pub model: &'a str,
    /// 请求记录时间，使用 Unix 毫秒。
    pub recorded_at: i64,
    /// 是否计入统计。客户端 4xx 必须为 `false`。
    pub counted: bool,
    /// 是否为统计失败。连接失败、超时、5xx 和 429 必须为 `true`。
    pub failed: bool,
    /// 首 token 时间，单位为毫秒；未知时为空。
    pub ttft_millis: Option<i64>,
    /// 输出 token 数量；未知时为空。
    pub output_tokens: Option<i64>,
    /// 输出耗时，单位为毫秒；未知时为空。
    pub output_millis: Option<i64>,
}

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
    sample: ChannelMetricSample<'_>,
) -> Result<i64, sqlx::Error> {
    sqlx::query_scalar(INSERT_SAMPLE_SQL)
        .bind(sample.channel)
        .bind(sample.model)
        .bind(sample.recorded_at)
        .bind(sample.counted)
        .bind(sample.failed)
        .bind(sample.ttft_millis)
        .bind(sample.output_tokens)
        .bind(sample.output_millis)
        .fetch_one(pool)
        .await
}

