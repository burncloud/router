//! 取价存储装配：用 `pricing-postgres` 的 [`PostgresPriceVersions`] 实现 next 的 [`PriceSource`]，按（渠道、官网模型、请求时刻）冻结 [`SellingSnapshot`]。

use std::fmt;
use std::future::Future;

use kernel::model::{ChannelId, ModelId, UnixMillis};
use pricing_postgres::{PostgresPriceVersions, SellingSnapshot, SnapshotError, StoreError};
use relay_gateway::PriceSource;

/// 基于 `pricing-postgres` 的网关取价适配器。
#[derive(Clone)]
pub struct PostgresPrices {
    store: PostgresPriceVersions,
}

impl fmt::Debug for PostgresPrices {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("PostgresPrices(..)")
    }
}

impl PostgresPrices {
    /// 用已迁移的 [`PostgresPriceVersions`] 构造网关取价适配器。
    #[must_use]
    pub const fn new(store: PostgresPriceVersions) -> Self {
        Self { store }
    }

    /// 返回底层 [`PostgresPriceVersions`] 引用。
    #[must_use]
    pub const fn store(&self) -> &PostgresPriceVersions {
        &self.store
    }
}

impl PriceSource for PostgresPrices {
    type Prices = SellingSnapshot;
    type Error = SnapshotError;

    fn snapshot(
        &self,
        channel: &ChannelId,
        model: &ModelId,
        at: UnixMillis,
    ) -> impl Future<Output = Result<SellingSnapshot, SnapshotError>> + Send {
        let store = self.store.clone();
        let channel = channel.clone();
        let model = model.clone();
        async move { store.selling_snapshot(&channel, &model, at).await }
    }
}

/// 取价存储的装配失败。
#[derive(Debug, thiserror::Error)]
pub enum PricingConnectError {
    /// 连接取价数据库失败。
    #[error("failed to connect pricing database: {0}")]
    Connect(#[source] sqlx::Error),
    /// 执行取价数据库迁移失败。
    #[error("failed to migrate pricing database: {0}")]
    Migrate(#[source] StoreError),
}

/// 在已连接的 `PgPool` 上执行 pricing 迁移，返回 [`PostgresPrices`]。迁移记录写在 `_pricing_sqlx_migrations`，与 billing、identity、supply 的迁移记录互不冲突。
///
/// # Errors
///
/// 迁移失败时返回 [`PricingConnectError::Migrate`]。
pub async fn from_pool(pool: sqlx::PgPool) -> Result<PostgresPrices, PricingConnectError> {
    let store = PostgresPriceVersions::new(pool);
    store
        .migrate()
        .await
        .map_err(PricingConnectError::Migrate)?;
    Ok(PostgresPrices::new(store))
}

/// 连接 `database_url`，执行 pricing 迁移，返回 [`PostgresPrices`]。
///
/// # Errors
///
/// 连不上数据库时返回 [`PricingConnectError::Connect`]。迁移失败时返回 [`PricingConnectError::Migrate`]。
pub async fn connect(database_url: &str) -> Result<PostgresPrices, PricingConnectError> {
    let (prices, _) = connect_with_pool(database_url).await?;
    Ok(prices)
}

/// 连接 `database_url`，执行 pricing 迁移，返回 [`PostgresPrices`] 及同一连接池克隆（供待确认新价管理接口共用）。
///
/// # Errors
///
/// 连不上数据库时返回 [`PricingConnectError::Connect`]。迁移失败时返回 [`PricingConnectError::Migrate`]。
pub async fn connect_with_pool(
    database_url: &str,
) -> Result<(PostgresPrices, sqlx::PgPool), PricingConnectError> {
    let pool = sqlx::PgPool::connect(database_url)
        .await
        .map_err(PricingConnectError::Connect)?;
    let prices = from_pool(pool.clone()).await?;
    Ok((prices, pool))
}
