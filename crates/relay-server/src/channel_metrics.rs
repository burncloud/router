//! 渠道指标请求样本表及其幂等建表逻辑。

use sqlx::PgPool;

const MIGRATE_STATEMENTS: [&str; 2] = [
    "CREATE TABLE IF NOT EXISTS router_channel_metric_samples (id BIGSERIAL NOT NULL, channel TEXT NOT NULL, model TEXT NOT NULL, recorded_at BIGINT NOT NULL, counted BOOLEAN NOT NULL, failed BOOLEAN NOT NULL, ttft_millis BIGINT, output_tokens BIGINT, output_millis BIGINT, CONSTRAINT router_channel_metric_samples_pkey PRIMARY KEY (id), CONSTRAINT router_channel_metric_samples_channel_check CHECK (channel <> ''), CONSTRAINT router_channel_metric_samples_model_check CHECK (model <> ''), CONSTRAINT router_channel_metric_samples_recorded_at_check CHECK (recorded_at >= 0), CONSTRAINT router_channel_metric_samples_ttft_check CHECK (ttft_millis IS NULL OR ttft_millis >= 0), CONSTRAINT router_channel_metric_samples_output_tokens_check CHECK (output_tokens IS NULL OR output_tokens >= 0), CONSTRAINT router_channel_metric_samples_output_millis_check CHECK (output_millis IS NULL OR output_millis >= 0))",
    "CREATE INDEX IF NOT EXISTS router_channel_metric_samples_window_idx ON router_channel_metric_samples (channel, model, recorded_at DESC)",
];

/// 在指定数据库连接池上幂等创建渠道指标请求样本表及时间窗口索引。
///
/// 每次请求对应一行样本，不覆盖已有记录。
///
/// # Errors
/// 建表或索引语句执行失败时返回 [`sqlx::Error`]。
pub(crate) async fn migrate_pool(pool: &PgPool) -> Result<(), sqlx::Error> {
    let mut tx = pool.begin().await?;
    for stmt in MIGRATE_STATEMENTS {
        sqlx::query(stmt).execute(&mut *tx).await?;
    }
    tx.commit().await
}
