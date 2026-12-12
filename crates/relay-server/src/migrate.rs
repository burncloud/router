//! 按固定顺序执行 `billing`、`identity`、`supply`、`pricing` 四个模块的数据库迁移。

use std::io::{self, Write};
use std::path::Path;
use std::sync::Arc;

use serde_json::json;

use crate::billing::{self, BillingError};
use crate::catalog::{self, CatalogConnectError};
use crate::channel_metrics;
use crate::identity::{self, IdentityError};
use crate::price_reviews;
use crate::pricing::{self, PricingConnectError};
use crate::{load_db_section, ConfigError, DatabaseConfig};

/// 一条待写入的渠道指标请求样本。
pub use crate::channel_metrics::ChannelMetricSample;
/// 单渠道滚动窗口读取结果。
pub use crate::channel_metrics::ChannelMetricSummary;
/// 模型级滚动窗口读取结果。
pub use crate::channel_metrics::ModelAverageSummary;

/// 迁移执行失败，错误文本不含数据库连接串或口令。
///
/// 四个变体依次对应 `billing`、`identity`、`supply`、`pricing` 阶段的连接或迁移失败。
#[allow(missing_docs, reason = "变体说明写在枚举文档里")]
#[derive(Debug, thiserror::Error)]
pub enum MigrateError {
    #[error("billing migration failed")]
    Billing(#[source] BillingError),
    #[error("identity migration failed")]
    Identity(#[source] IdentityError),
    #[error("supply migration failed")]
    Supply(#[source] CatalogConnectError),
    #[error("pricing migration failed")]
    Pricing(#[source] PricingConnectError),
}
/// 从配置文件读取 `[database]` 配置，解析失败不回显连接串或口令。
///
/// # Errors
/// 文件不可读、`TOML` 不合法、缺少 `[database]` 或连接串为空白时返回 [`ConfigError`]。
pub fn load_database(path: &Path) -> Result<DatabaseConfig, ConfigError> {
    Ok(load_db_section(path)?.0)
}
/// 按 `billing` → `identity` → `supply` → `pricing` 顺序执行全部迁移，并向 `stderr` 写结构化 `JSON` 日志。
///
/// # Errors
/// 任一阶段连接或迁移失败时立即中止并返回对应的 [`MigrateError`]。
pub async fn run(url: &str, identity_url: &str) -> Result<(), MigrateError> {
    run_with_log(url, identity_url, &mut io::stderr()).await
}
/// 按 `billing` → `identity` → `supply` → `pricing` 顺序执行全部迁移，并将每阶段结构化 `JSON` 日志写入 `log`。
///
/// # Errors
/// 任一阶段连接或迁移失败时立即中止并返回对应的 [`MigrateError`]。
pub async fn run_with_log<W: Write + Send>(
    url: &str,
    identity_url: &str,
    log: &mut W,
) -> Result<(), MigrateError> {
    let wallet = Arc::new(billing::connect(url).await.map_err(MigrateError::Billing)?);
    write_stage(log, "billing");
    let _id = identity::connect(identity_url, wallet)
        .await
        .map_err(MigrateError::Identity)?;
    write_stage(log, "identity");
    let _cat = catalog::connect(url).await.map_err(MigrateError::Supply)?;
    write_stage(log, "supply");
    let _pr = pricing::connect(url).await.map_err(MigrateError::Pricing)?;
    write_stage(log, "pricing");
    Ok(())
}
fn write_stage<W: Write>(log: &mut W, stage: &'static str) {
    let line = json!({"event": "migration_stage", "stage": stage, "status": "ok"});
    let _ = writeln!(log, "{line}");
    let _ = log.flush();
}

/// 价格审核决定表（`router_price_review_decisions`）建表失败，错误文本不含数据库连接串或口令。
#[non_exhaustive]
#[derive(Debug, thiserror::Error)]
pub enum PriceReviewsMigrateError {
    /// 连接价格数据库失败。
    #[error("price reviews migration failed")]
    Connect(#[source] sqlx::Error),
    /// 执行只插入决定表建表或触发器 DDL 失败。
    #[error("price reviews migration failed")]
    Execute(#[source] sqlx::Error),
}

/// 在已连接的 pricing 数据库连接池上幂等创建只插入决定表 `router_price_review_decisions` 及触发器。
///
/// # Errors
/// 建表或触发器语句执行失败时返回 [`PriceReviewsMigrateError::Execute`]。
pub async fn migrate_price_reviews_pool(
    pool: &sqlx::PgPool,
) -> Result<(), PriceReviewsMigrateError> {
    price_reviews::migrate_pool(pool)
        .await
        .map_err(PriceReviewsMigrateError::Execute)
}

/// 连接 pricing 使用的数据库并幂等创建只插入决定表 `router_price_review_decisions` 及触发器；重复执行无变化。
///
/// # Errors
/// 连不上数据库时返回 [`PriceReviewsMigrateError::Connect`]，建表失败时返回 [`PriceReviewsMigrateError::Execute`]。
pub async fn migrate_price_reviews(url: &str) -> Result<(), PriceReviewsMigrateError> {
    let pool = sqlx::PgPool::connect(url)
        .await
        .map_err(PriceReviewsMigrateError::Connect)?;
    let res = migrate_price_reviews_pool(&pool).await;
    pool.close().await;
    res
}

/// 渠道指标样本表（`router_channel_metric_samples`）建表失败，错误文本不含数据库连接串或口令。
#[non_exhaustive]
#[derive(Debug, thiserror::Error)]
pub enum ChannelMetricsMigrateError {
    /// 连接 pricing 数据库失败。
    #[error("channel metrics migration failed")]
    Connect(#[source] sqlx::Error),
    /// 执行渠道指标样本表或索引建表语句失败。
    #[error("channel metrics migration failed")]
    Execute(#[source] sqlx::Error),
}

/// 在已连接的 pricing 数据库连接池上幂等创建渠道指标样本表及时间窗口索引。
///
/// # Errors
/// 建表或索引语句执行失败时返回 [`ChannelMetricsMigrateError::Execute`]。
pub async fn migrate_channel_metrics_pool(
    pool: &sqlx::PgPool,
) -> Result<(), ChannelMetricsMigrateError> {
    channel_metrics::migrate_pool(pool)
        .await
        .map_err(ChannelMetricsMigrateError::Execute)
}

/// 连接 pricing 使用的数据库并幂等创建渠道指标样本表及时间窗口索引。
///
/// # Errors
/// 连不上数据库时返回 [`ChannelMetricsMigrateError::Connect`]，建表失败时返回 [`ChannelMetricsMigrateError::Execute`]。
pub async fn migrate_channel_metrics(url: &str) -> Result<(), ChannelMetricsMigrateError> {
    let pool = sqlx::PgPool::connect(url)
        .await
        .map_err(ChannelMetricsMigrateError::Connect)?;
    let res = migrate_channel_metrics_pool(&pool).await;
    pool.close().await;
    res
}

/// 渠道指标请求样本写入失败，错误文本不含数据库连接串或口令。
#[non_exhaustive]
#[derive(Debug, thiserror::Error)]
pub enum ChannelMetricSampleWriteError {
    /// `counted` 为 `false` 且 `failed` 为 `true`。
    #[error("channel metric sample flags are invalid")]
    InvalidFlags,
    /// 数据库插入样本失败。
    #[error("channel metric sample insert failed")]
    Insert(#[source] sqlx::Error),
}

/// 将一条请求样本追加到已连接的 pricing 数据库。
///
/// `recorded_at` 使用 Unix 毫秒。`failed` 为 `true` 表示连接失败、超时、5xx 或 429。
/// 有效组合为成功 (true, false)、失败 (true, true) 和客户端 4xx (false, false)。
///
/// # Returns
/// 成功时返回新样本的自增 id。
///
/// # Errors
/// 如果 `counted` 为 `false` 且 `failed` 为 `true`，返回 [`ChannelMetricSampleWriteError::InvalidFlags`]。
/// 数据库插入失败时返回 [`ChannelMetricSampleWriteError::Insert`]。
pub async fn insert_channel_metric_sample_pool(
    pool: &sqlx::PgPool,
    sample: ChannelMetricSample<'_>,
) -> Result<i64, ChannelMetricSampleWriteError> {
    if !sample.counted && sample.failed {
        return Err(ChannelMetricSampleWriteError::InvalidFlags);
    }
    channel_metrics::insert_sample(pool, sample)
        .await
        .map_err(ChannelMetricSampleWriteError::Insert)
}

/// 读取指定渠道和模型在滚动 1 小时窗口内的请求指标。
///
/// `now` 是窗口结束时刻，单位为 Unix 毫秒；窗口左边界不包含，右边界包含。
///
/// # Errors
/// 数据库查询或指标值解码失败时返回 `sqlx::Error`。
pub async fn read_channel_metrics_pool(
    pool: &sqlx::PgPool,
    channel: &str,
    model: &str,
    now: i64,
) -> Result<ChannelMetricSummary, sqlx::Error> {
    channel_metrics::read_channel_metrics(pool, channel, model, now).await
}

/// 读取同一模型全部渠道在滚动 1 小时窗口内的合并均值。
///
/// `now` 是窗口结束时刻，单位为 Unix 毫秒；窗口左边界不包含，右边界包含。
///
/// # Errors
/// 数据库查询或指标值解码失败时返回 `sqlx::Error`。
pub async fn read_model_averages_pool(
    pool: &sqlx::PgPool,
    model: &str,
    now: i64,
) -> Result<ModelAverageSummary, sqlx::Error> {
    channel_metrics::read_model_averages(pool, model, now).await
}
