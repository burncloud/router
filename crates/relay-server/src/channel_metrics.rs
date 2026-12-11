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

const WINDOW_MILLIS: i64 = 3_600_000;

const READ_AGGREGATE_SQL: &str = "
SELECT
    COUNT(*) FILTER (WHERE counted),
    COUNT(*) FILTER (WHERE counted AND failed),
    percentile_disc(0.5) WITHIN GROUP (ORDER BY ttft_millis)
        FILTER (WHERE counted AND ttft_millis IS NOT NULL),
    FLOOR(
        (SUM(output_tokens) FILTER (
            WHERE counted
                AND output_tokens IS NOT NULL
                AND output_millis IS NOT NULL
                AND output_millis > 0
        )) * 1000
        / NULLIF(
            SUM(output_millis) FILTER (
                WHERE counted
                    AND output_tokens IS NOT NULL
                    AND output_millis IS NOT NULL
                    AND output_millis > 0
            ),
            0
        )
    )::BIGINT
FROM router_channel_metric_samples
WHERE ($1::TEXT IS NULL OR channel = $1)
    AND model = $2
    AND recorded_at > $3
    AND recorded_at <= $4
";

/// 单个渠道在滚动 1 小时窗口内的请求指标。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ChannelMetricSummary {
    /// 窗口内计入统计的请求数。
    pub requests: u64,
    /// 窗口内计入统计且失败的请求数。
    pub failures: u64,
    /// 窗口内首 token 延迟的离散 p50，单位为毫秒。
    pub ttft_p50_millis: Option<u64>,
    /// 窗口内按总输出 token 数除以总输出耗时计算的吞吐率。
    pub output_tokens_per_second: Option<u64>,
}

/// 同一模型全部渠道在滚动 1 小时窗口内的合并指标。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ModelAverageSummary {
    /// 同一模型全部渠道样本合并后的离散 p50，单位为毫秒。
    pub ttft_p50_millis: Option<u64>,
    /// 同一模型全部渠道样本合并后的输出吞吐率。
    pub output_tokens_per_second: Option<u64>,
}

async fn read_aggregate(
    pool: &PgPool,
    channel: Option<&str>,
    model: &str,
    now: i64,
) -> Result<(i64, i64, Option<i64>, Option<i64>), sqlx::Error> {
    sqlx::query_as(READ_AGGREGATE_SQL)
        .bind(channel)
        .bind(model)
        .bind(now.saturating_sub(WINDOW_MILLIS))
        .bind(now)
        .fetch_one(pool)
        .await
}

fn decode_nonnegative(value: i64) -> Result<u64, sqlx::Error> {
    u64::try_from(value).map_err(|error| sqlx::Error::Decode(Box::new(error)))
}

pub(crate) async fn read_channel_metrics(
    pool: &PgPool,
    channel: &str,
    model: &str,
    now: i64,
) -> Result<ChannelMetricSummary, sqlx::Error> {
    let (requests, failures, ttft_p50_millis, output_tokens_per_second) =
        read_aggregate(pool, Some(channel), model, now).await?;
    Ok(ChannelMetricSummary {
        requests: decode_nonnegative(requests)?,
        failures: decode_nonnegative(failures)?,
        ttft_p50_millis: ttft_p50_millis.map(decode_nonnegative).transpose()?,
        output_tokens_per_second: output_tokens_per_second
            .map(decode_nonnegative)
            .transpose()?,
    })
}

pub(crate) async fn read_model_averages(
    pool: &PgPool,
    model: &str,
    now: i64,
) -> Result<ModelAverageSummary, sqlx::Error> {
    let (_, _, ttft_p50_millis, output_tokens_per_second) =
        read_aggregate(pool, None, model, now).await?;
    Ok(ModelAverageSummary {
        ttft_p50_millis: ttft_p50_millis.map(decode_nonnegative).transpose()?,
        output_tokens_per_second: output_tokens_per_second
            .map(decode_nonnegative)
            .transpose()?,
    })
}
