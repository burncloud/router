//! 按模型在目录里查渠道。`Routes` 包装 next 的 [`Catalog`]，按模型原文精确匹配。函数 `listen` 先 `Bound::bind` 再调用 `Bound::serve`，本身不注册路由；唯一路由 `/healthz` 由 `Bound::serve` 注册；两者均不装配本模块。

use kernel::model::ModelId;
use supply::errors::{CatalogError, CatalogRejection};
use supply::model::ModelRoute;
use supply::ports::Catalog;

/// 目录拒绝了这个模型，或读不出目录。
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum RouteError<E> {
    #[error("unknown model")]
    UnknownModel,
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
