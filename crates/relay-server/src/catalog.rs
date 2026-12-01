//! 按模型在目录里查渠道。网关服务启动时用它装配 next 的 [`Catalog`]，请求进来时按模型原文精确匹配。

use kernel::model::ModelId;
use supply::errors::{CatalogError, CatalogRejection};
use supply::model::ModelRoute;
use supply::ports::Catalog;

/// 目录拒绝了这个模型，或读不出目录。
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum RouteError<E> {
    /// 目录里没有这个模型，或这个模型已下架。
    #[error("unknown model")]
    UnknownModel,
    /// 读取目录失败。没有查到渠道，不能按任何默认渠道继续。
    #[error("catalog storage failure")]
    Storage(E),
}

/// 网关服务启动时装配的模型目录。生产用 `supply-postgres` 的 `PostgresCatalog`，
/// 测试用内存替身。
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
