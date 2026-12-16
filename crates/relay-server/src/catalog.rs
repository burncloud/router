//! 按模型在目录里查渠道。`Routes` 包装 next 的 [`Catalog`]，按模型原文精确匹配。`connect` / `from_pool` 装配真实的 `PostgresCatalog`（连接 Postgres 并执行 supply 迁移）。配置了 `[database]` 时进程启动会装配计费、密钥与目录并通过 `Bound::serve_chat` 在 `POST /v1/chat/completions` 上调用 `Routes::resolve`。

use std::panic::AssertUnwindSafe;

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

/// 目录中当前已上架模型对外展示所需的只读摘要。
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ListedModel {
    /// 模型标识原文。
    pub id: ModelId,
    /// 当前已上架渠道中的最新更新时间戳（Unix 秒，由 `catalog.updated_at` 毫秒整除 1000 得到）。
    pub created: u64,
}

/// 读取已上架模型列表时的失败。
#[derive(Debug, thiserror::Error)]
pub enum ModelListError {
    /// 未为目录装配用于列出模型的 Postgres 连接池。
    #[error("catalog models pool is not configured")]
    PoolNotConfigured,
    /// 读取目录表中的更新时间超出有效非负范围。
    #[error("catalog updated_at timestamp is negative")]
    InvalidTimestamp,
    /// 查询 Postgres 目录表失败。
    #[error("failed to query listed models: {0}")]
    Database(#[source] sqlx::Error),
}

const LIST_LISTED_SQL: &str =
    "SELECT model, CASE WHEN MIN(updated_at) < 0 THEN MIN(updated_at) ELSE MAX(updated_at) END FROM catalog WHERE status = 'listed' GROUP BY model ORDER BY model COLLATE \"C\" ASC";

#[derive(Debug)]
struct ModelsPool(AssertUnwindSafe<sqlx::PgPool>);

impl Clone for ModelsPool {
    fn clone(&self) -> Self {
        Self(AssertUnwindSafe(self.0 .0.clone()))
    }
}

/// 包装一个 [`Catalog`] 的模型目录，可选持有只读查询 `catalog` 表的 Postgres 连接池。
#[derive(Debug, Clone)]
pub struct Routes<C> {
    catalog: C,
    models_pool: Option<ModelsPool>,
}

impl<C> Routes<C> {
    /// 用一个实现了 [`Catalog`] 的目录装配。
    #[must_use]
    pub const fn new(catalog: C) -> Self {
        Self {
            catalog,
            models_pool: None,
        }
    }

    /// 绑定用于只读查询 `catalog` 表的 Postgres 连接池，以供 `GET /v1/models` 列出已上架模型。
    #[must_use]
    pub fn with_models_pool(mut self, pool: sqlx::PgPool) -> Self {
        self.models_pool = Some(ModelsPool(AssertUnwindSafe(pool)));
        self
    }

    /// 直接从已绑定的 Postgres 连接池读取 `catalog` 表中 `status = 'listed'` 的模型，按官网模型去重后以模型原文 `COLLATE "C"` 升序返回。
    ///
    /// # Errors
    ///
    /// 未绑定连接池、数据库查询失败或读到负时间戳时返回 [`ModelListError`]。
    pub async fn list_listed_models(&self) -> Result<Vec<ListedModel>, ModelListError> {
        let Some(pool) = &self.models_pool else {
            return Err(ModelListError::PoolNotConfigured);
        };
        let rows: Vec<(String, i64)> = sqlx::query_as(LIST_LISTED_SQL)
            .fetch_all(&pool.0 .0)
            .await
            .map_err(ModelListError::Database)?;
        rows.into_iter()
            .map(|(model, updated_at)| {
                let millis =
                    u64::try_from(updated_at).map_err(|_| ModelListError::InvalidTimestamp)?;
                Ok(ListedModel {
                    id: ModelId(model),
                    created: millis / 1000,
                })
            })
            .collect()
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

/// 连接 `database_url`，执行 supply 迁移，返回共享连接池的两份 `PostgresCatalog` 及同一连接池克隆（供 `GET /v1/models` 只读查询 `catalog` 表）。
///
/// # Errors
///
/// 连不上数据库时返回 [`CatalogConnectError::Connect`]。迁移失败时返回 [`CatalogConnectError::Migrate`]。
pub async fn connect_pair_with_pool(
    database_url: &str,
) -> Result<(PostgresCatalog, PostgresCatalog, sqlx::PgPool), CatalogConnectError> {
    let pool = sqlx::PgPool::connect(database_url)
        .await
        .map_err(CatalogConnectError::Connect)?;
    let (catalog, listings) = from_pool_pair(pool.clone()).await?;
    Ok((catalog, listings, pool))
}

#[cfg(test)]
mod tests {
    use std::fmt::Debug;
    use std::panic::{RefUnwindSafe, UnwindSafe};

    use super::Routes;

    const fn assert_routes_auto_traits<
        T: Send + Sync + Unpin + UnwindSafe + RefUnwindSafe + Clone + Debug,
    >() {
    }

    #[test]
    fn routes_preserves_auto_traits() {
        assert_routes_auto_traits::<Routes<()>>();
        let copy = Routes::new(()).clone();
        assert!(format!("{copy:?}").contains("Routes"));
    }
}
