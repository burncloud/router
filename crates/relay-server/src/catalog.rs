//! 按模型在目录里查渠道。`Routes` 包装 next 的 [`Catalog`]，按模型原文精确匹配。`connect` / `from_pool` 装配真实的 `PostgresCatalog`（连接 Postgres 并执行 supply 迁移）。配置了 `[database]` 时进程启动会装配计费、密钥与目录并通过 `Bound::serve_chat` 在 `POST /v1/chat/completions` 上调用 `Routes::resolve`。

use std::panic::AssertUnwindSafe;

use kernel::model::ModelId;
use supply::errors::{CatalogError, CatalogRejection};
use supply::model::ModelRoute;
use supply::ports::Catalog;
use supply_postgres::{PostgresCatalog, StoreError};

/// 目录拒绝了这个模型，或读不出目录。
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[non_exhaustive]
pub enum RouteError<E> {
    /// 目录中不存在该模型或该模型已下架。
    #[error("unknown model")]
    UnknownModel,
    /// No approved local route for this reserved model.
    #[error("local model unavailable")]
    LocalUnavailable,
    /// The customer is not entitled to this self-hosted model revision.
    #[error("model not authorized")]
    NotAuthorized,
    /// 读取目录存储失败。
    #[error("catalog storage failure")]
    Storage(E),
    /// 目录返回当前网关无法解释的错误。
    #[error("unsupported catalog error")]
    Unsupported(CatalogError<E>),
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
    "SELECT model, CASE WHEN MIN(updated_at) < 0 THEN MIN(updated_at) ELSE MAX(updated_at) END FROM catalog
       LEFT JOIN catalog_feed_channels f USING(channel)
       LEFT JOIN catalog_feed_names n USING(channel,model)
       LEFT JOIN unnest($1::text[], $2::text[], $3::text[]) e(ch, label, loaded) ON e.ch=channel
       LEFT JOIN relay_local_grants g USING(model)
       WHERE ((g.revoked IS NULL AND e.ch IS NULL AND model <> ALL($2)) OR
              (NOT g.revoked AND g.expires_at>statement_timestamp() AND e.label=model
               AND EXISTS (SELECT FROM relay_local_ready h WHERE h.model=g.model AND h.binding=g.binding)
               AND g.binding=($4::text::jsonb->>model)::jsonb
               AND (n.upstream IS NULL OR e.loaded=n.upstream)
               AND EXISTS (SELECT FROM relay_prepaid_limits p1 JOIN relay_prepaid_limits p2 USING(account)
                 WHERE p1.account=$5 AND p1.scope_key='' AND p2.scope_key IN ('*',$6))
               AND EXISTS (SELECT FROM relay_local_customers k WHERE k.model=g.model AND k.account=$5
                    AND NOT k.revoked AND k.expires_at>statement_timestamp()
                    AND k.revision::text=(g.binding#>>'{identity,revision}'))))
         AND status = 'listed' AND (f.revision IS NULL OR n.upstream IS NOT NULL) GROUP BY model ORDER BY model COLLATE \"C\" ASC";

const LIST_SELLABLE_SQL: &str = r#"
    SELECT c.model, CASE WHEN MIN(c.updated_at)<0 THEN MIN(c.updated_at) ELSE MAX(c.updated_at) END
    FROM catalog c
    LEFT JOIN catalog_feed_channels f USING(channel)
    LEFT JOIN catalog_feed_names n USING(channel,model)
    LEFT JOIN unnest($1::text[], $2::text[], $3::text[]) e(ch, label, loaded) ON e.ch=c.channel
    LEFT JOIN relay_local_grants g USING(model)
    JOIN LATERAL (
        SELECT input_currency,cached_input_currency,output_currency,input_minor,cached_input_minor,output_minor
        FROM selling_price_versions WHERE channel=c.channel AND model=c.model
          AND effective_at<=FLOOR(EXTRACT(EPOCH FROM statement_timestamp())*1000)::bigint
        ORDER BY effective_at DESC LIMIT 1
    ) p ON TRUE
    WHERE ((g.revoked IS NULL AND e.ch IS NULL AND c.model <> ALL($2)) OR
           (NOT g.revoked AND g.expires_at>statement_timestamp() AND e.label=c.model
            AND EXISTS (SELECT FROM relay_local_ready h WHERE h.model=g.model AND h.binding=g.binding)
            AND g.binding=($4::text::jsonb->>c.model)::jsonb
            AND (n.upstream IS NULL OR e.loaded=n.upstream)
            AND EXISTS (SELECT FROM relay_prepaid_limits p1 JOIN relay_prepaid_limits p2 USING(account)
                 WHERE p1.account=$5 AND p1.scope_key='' AND p2.scope_key IN ('*',$6))
               AND EXISTS (SELECT FROM relay_local_customers k WHERE k.model=g.model AND k.account=$5
                 AND NOT k.revoked AND k.expires_at>statement_timestamp()
                 AND k.revision::text=(g.binding#>>'{identity,revision}'))))
      AND c.status='listed' AND (f.revision IS NULL OR n.upstream IS NOT NULL)
      AND p.input_currency='USD' AND p.cached_input_currency='USD' AND p.output_currency='USD'
      AND p.input_minor>0 AND p.output_minor>0 AND p.cached_input_minor BETWEEN 0 AND p.input_minor
    GROUP BY c.model ORDER BY c.model COLLATE "C" ASC"#;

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
    live_prices: bool,
    engines: supply_postgres::LocalModels,
    local: Option<crate::LocalRoutes>,
}

impl<C> Routes<C> {
    /// 用一个实现了 [`Catalog`] 的目录装配。
    #[must_use]
    pub const fn new(catalog: C) -> Self {
        Self {
            catalog,
            models_pool: None,
            live_prices: false,
            engines: supply_postgres::LocalModels::empty(),
            local: None,
        }
    }

    /// Use the same verified channel bindings in the public list and limit query.
    #[must_use]
    pub fn with_local_models(mut self, engines: supply_postgres::LocalModels) -> Self {
        self.engines = engines;
        self
    }

    /// Enforce the same local reservations during listing and preflight.
    #[must_use]
    pub fn with_local_routes(mut self, routes: crate::LocalRoutes) -> Self {
        self.engines = routes.engines.clone();
        self.local = Some(routes);
        self
    }

    pub(crate) async fn local_limit(
        &self,
        account: &str,
        key: &str,
    ) -> Result<Option<u64>, ModelListError> {
        let pool = self
            .models_pool
            .as_ref()
            .ok_or(ModelListError::PoolNotConfigured)?;
        let limit: Option<i64> = sqlx::query_scalar(
            "SELECT least(c.max_output,k.max_output) FROM relay_prepaid_limits c
             JOIN relay_prepaid_limits k USING(account)
             WHERE c.account=$1 AND c.scope_key='' AND k.scope_key IN ('*',$2)
             ORDER BY (k.scope_key=$2) DESC LIMIT 1",
        )
        .bind(account)
        .bind(key)
        .fetch_optional(&pool.0 .0)
        .await
        .map_err(ModelListError::Database)?;
        limit
            .map(|n| u64::try_from(n).map_err(|_| ModelListError::InvalidTimestamp))
            .transpose()
    }

    pub(crate) async fn signed_limit(
        &self,
        model: &ModelId,
    ) -> Result<Option<u64>, ModelListError> {
        let Some(pool) = &self.models_pool else {
            return Ok(None);
        };
        let (channels, public, loaded) = self.engines.columns();
        let cap:Option<i64>=sqlx::query_scalar("SELECT CASE WHEN bool_or(f.revision IS NOT NULL OR e.ch IS NOT NULL)
              THEN min(c.max_output_tokens) END FROM catalog c
              LEFT JOIN catalog_feed_channels f USING(channel)
              LEFT JOIN catalog_feed_names n USING(channel,model)
              LEFT JOIN unnest($2::text[], $3::text[], $4::text[]) e(ch, label, loaded) ON e.ch=c.channel
              WHERE ((e.ch IS NULL AND c.model <> ALL($3)) OR (e.label=c.model AND (n.upstream IS NULL OR e.loaded=n.upstream)))
                AND c.model=$1 AND c.status='listed' AND (f.revision IS NULL OR n.upstream IS NOT NULL)")
              .bind(&model.0).bind(channels).bind(public).bind(loaded).fetch_one(&pool.0.0).await.map_err(ModelListError::Database)?;
        cap.map(|n| u64::try_from(n).map_err(|_| ModelListError::InvalidTimestamp))
            .transpose()
    }

    /// 绑定用于只读查询 `catalog` 表的 Postgres 连接池，以供 `GET /v1/models` 列出已上架模型。
    #[must_use]
    pub fn with_models_pool(mut self, pool: sqlx::PgPool) -> Self {
        self.models_pool = Some(ModelsPool(AssertUnwindSafe(pool)));
        self
    }

    /// 使用动态报价时，只展示当前有有效销售报价的已上架模型。静态价适配器无需价格表。
    #[must_use]
    pub fn with_priced_models_pool(mut self, pool: sqlx::PgPool) -> Self {
        self.live_prices = true;
        self.with_models_pool(pool)
    }

    /// 直接从已绑定的 Postgres 连接池读取 `catalog` 表中 `status = 'listed'` 的模型，按官网模型去重后以模型原文 `COLLATE "C"` 升序返回。
    ///
    /// # Errors
    ///
    /// 未绑定连接池、数据库查询失败或读到负时间戳时返回 [`ModelListError`]。
    pub async fn list_listed_models(&self) -> Result<Vec<ListedModel>, ModelListError> {
        self.list_for(None, None).await
    }

    pub(crate) async fn list_for(
        &self,
        account: Option<&str>,
        key: Option<&str>,
    ) -> Result<Vec<ListedModel>, ModelListError> {
        let Some(pool) = &self.models_pool else {
            return Err(ModelListError::PoolNotConfigured);
        };
        let (channels, public, loaded) = self.engines.columns();
        let rows: Vec<(String, i64)> = sqlx::query_as(if self.live_prices {
            LIST_SELLABLE_SQL
        } else {
            LIST_LISTED_SQL
        })
        .bind(channels)
        .bind(public)
        .bind(loaded)
        .bind(self.local.as_ref().map(crate::LocalRoutes::json))
        .bind(account)
        .bind(key)
        .fetch_all(&pool.0 .0)
        .await
        .map_err(ModelListError::Database)?;
        rows.into_iter()
            .map(|(model, updated_at)| {
                let millis =
                    u64::try_from(updated_at).map_err(|_| ModelListError::InvalidTimestamp)?;
                Ok(ListedModel {
                    id: ModelId::new(model),
                    created: millis / 1000,
                })
            })
            .collect()
    }
}

impl<C: Catalog> Routes<C> {
    pub(crate) async fn authorize(
        &self,
        model: &ModelId,
        account: &str,
    ) -> Result<(), RouteError<C::Error>> {
        self.resolve(model).await?;
        if let Some(policy) = &self.local {
            if policy.engines.columns().1.contains(&model.0)
                && !policy
                    .permitted(model, account)
                    .await
                    .map_err(|_| RouteError::LocalUnavailable)?
            {
                return Err(RouteError::NotAuthorized);
            }
        }
        Ok(())
    }

    /// 按模型原文精确匹配一个渠道。不按前缀、别名或大小写回退，也不改选别的渠道。
    ///
    /// # Errors
    ///
    /// 目录里没有这个模型或已下架时返回 [`RouteError::UnknownModel`]。读取目录失败时返回
    /// [`RouteError::Storage`]。无法识别的目录错误保留在 [`RouteError::Unsupported`] 中。
    pub async fn resolve(&self, model: &ModelId) -> Result<ModelRoute, RouteError<C::Error>> {
        if let Some(local) = &self.local {
            match local.resolve(model).await {
                Ok(crate::local::Decision::External) => (),
                Ok(crate::local::Decision::Local(route)) => return Ok(route),
                Ok(crate::local::Decision::Denied) | Err(_) => {
                    return Err(RouteError::LocalUnavailable)
                }
            }
        }
        self.catalog
            .lookup(model)
            .await
            .map_err(|error| match error {
                CatalogError::Rejected(reason) => match reason {
                    CatalogRejection::UnknownModel => RouteError::UnknownModel,
                    _ => RouteError::Unsupported(CatalogError::Rejected(reason)),
                },
                CatalogError::Storage(detail) => RouteError::Storage(detail),
                other => RouteError::Unsupported(other),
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
    for statement in [
        crate::local::SCHEMA,
        crate::local::CUSTOMERS,
        crate::local::POLICY,
        crate::billing::CREATE_LEASE_SQL,
    ] {
        sqlx::query(statement)
            .execute(&pool)
            .await
            .map_err(CatalogConnectError::Connect)?;
    }
    sqlx::raw_sql(crate::local::HEALTH)
        .execute(&pool)
        .await
        .map_err(CatalogConnectError::Connect)?;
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
