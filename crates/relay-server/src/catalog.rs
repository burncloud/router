//! 按模型在目录里查渠道。`Routes` 包装 next 的 [`Catalog`]，按模型原文精确匹配。`connect` / `from_pool` 装配真实的 `PostgresCatalog`（连接 Postgres 并执行 supply 迁移）。配置了 `[database]` 时进程启动会装配计费、密钥与目录并通过 `Bound::serve_chat` 在 `POST /v1/chat/completions` 上调用 `Routes::resolve`。

use kernel::model::ModelId;
use supply::errors::{CatalogError, CatalogRejection};
use supply::model::ModelRoute;
use supply::ports::Catalog;
use supply_postgres::{PostgresCatalog, StoreError};

/// 目录拒绝了这个模型，或读不出目录。
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum RouteError<E> {
    /// 目录中不存在该模型或该模型已下架。
    #[error("unknown model")]
    UnknownModel,
    /// 读取目录存储失败。
    #[error("catalog storage failure")]
    Storage(E),
}

/// 包装一个 [`Catalog`] 的模型目录。
#[derive(Debug, Clone)]
pub struct Routes<C> {
    catalog: C,
}

impl<C> Routes<C> {
    /// 用一个实现了 [`Catalog`] 的目录装配。
    #[must_use]
    pub const fn new(catalog: C) -> Self {
        Self { catalog }
    }
}

impl<C: Catalog> Routes<C> {
    /// 按模型原文精确匹配一个渠道。不按前缀、别名或大小写回退，也不改选别的渠道。
    ///
    /// # Errors
    ///
    /// 目录里没有这个模型或已下架时返回 [`RouteError::UnknownModel`]。读取目录失败时返回
    /// [`RouteError::Storage`]。
    pub async fn resolve(&self, model: &ModelId) -> Result<ModelRoute, RouteError<C::Error>> {
        self.catalog
            .lookup(model)
            .await
            .map_err(|error| match error {
                CatalogError::Rejected(CatalogRejection::UnknownModel) => RouteError::UnknownModel,
                CatalogError::Storage(detail) => RouteError::Storage(detail),
            })
    }
}

/// 目录存储的装配失败。
#[derive(Debug, thiserror::Error)]
pub enum CatalogConnectError {
    /// 连接目录数据库失败。
    #[error("failed to connect catalog database: {0}")]
    Connect(#[source] sqlx::Error),
    /// 执行目录数据库迁移失败。
    #[error("failed to migrate catalog database: {0}")]
    Migrate(#[source] StoreError),
}

/// 在已连接的 `PgPool` 上执行 supply 迁移，返回 `PostgresCatalog`。迁移记录写在 `_supply_sqlx_migrations`，与 billing、identity 的迁移记录互不冲突。
///
/// # Errors
///
/// 迁移失败时返回 [`CatalogConnectError::Migrate`]。
pub async fn from_pool(pool: sqlx::PgPool) -> Result<PostgresCatalog, CatalogConnectError> {
    let (catalog, _) = from_pool_pair(pool).await?;
    Ok(catalog)
}

/// 在已连接的 `PgPool` 上执行 supply 迁移，返回共享连接池的两份 `PostgresCatalog`，分别供路由预检与网关列出已上架渠道。
///
/// # Errors
///
/// 迁移失败时返回 [`CatalogConnectError::Migrate`]。
pub async fn from_pool_pair(
    pool: sqlx::PgPool,
) -> Result<(PostgresCatalog, PostgresCatalog), CatalogConnectError> {
    let catalog = PostgresCatalog::new(pool.clone());
    catalog
        .migrate()
        .await
        .map_err(CatalogConnectError::Migrate)?;
    Ok((catalog, PostgresCatalog::new(pool)))
}

/// 连接 `database_url`，执行 supply 迁移，返回 `PostgresCatalog`。
///
/// # Errors
///
/// 连不上数据库时返回 [`CatalogConnectError::Connect`]。迁移失败时返回 [`CatalogConnectError::Migrate`]。
pub async fn connect(database_url: &str) -> Result<PostgresCatalog, CatalogConnectError> {
    let (catalog, _) = connect_pair(database_url).await?;
    Ok(catalog)
}

/// 连接 `database_url`，执行 supply 迁移，返回共享连接池的两份 `PostgresCatalog`。
///
/// # Errors
///
/// 连不上数据库时返回 [`CatalogConnectError::Connect`]。迁移失败时返回 [`CatalogConnectError::Migrate`]。
pub async fn connect_pair(
    database_url: &str,
) -> Result<(PostgresCatalog, PostgresCatalog), CatalogConnectError> {
    let pool = sqlx::PgPool::connect(database_url)
        .await
        .map_err(CatalogConnectError::Connect)?;
    from_pool_pair(pool).await
}
