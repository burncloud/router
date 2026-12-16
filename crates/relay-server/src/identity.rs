//! 密钥存储装配：连接 Postgres、执行 identity 迁移，并用 `PostgresWallet` 判断账户是否已按 USD 开户。

use std::fmt;
use std::sync::Arc;

use ::billing::errors::{BillingRejection, WalletError};
use ::billing::ports::Wallet;

use billing_postgres::{PostgresError, PostgresWallet};
use identity_postgres::{Accounts, PostgresKeyService, PostgresKeys, StoreError, SystemClock};
use kernel::model::{AccountId, Currency};
use kernel::ports::Clock;
use sqlx::PgPool;

mod limits;
pub(crate) use limits::ChangeError;
/// 身份库中的密钥限额与滑动窗口。
pub use limits::KeyLimits;

/// 查询账户是否可发 key 时的失败。
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum AccountCheckError {
    /// 查询计费存储失败。
    #[error("billing storage failed while checking account: {0}")]
    Storage(#[source] PostgresError),
    /// 计费层返回非预期的业务拒绝。
    #[error("unexpected billing rejection while checking account: {0:?}")]
    Rejected(BillingRejection),
    /// 无法识别钱包的错误类型，禁止继续发放密钥。
    #[error("unsupported wallet error while checking account")]
    Unsupported(WalletError<PostgresError>),
}

/// 用 `PostgresWallet` 判断账户是否已按 USD 开户，供 `PostgresKeyService` 决定能否发 key。
pub struct WalletAccounts<C> {
    wallet: Arc<PostgresWallet<C>>,
}

impl<C> fmt::Debug for WalletAccounts<C> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("WalletAccounts(..)")
    }
}

impl<C> WalletAccounts<C> {
    /// 用已装配的 `PostgresWallet` 构造账户查询端口。
    #[must_use]
    pub const fn new(wallet: Arc<PostgresWallet<C>>) -> Self {
        Self { wallet }
    }
}

impl<C: Clock + Send + Sync> Accounts for WalletAccounts<C> {
    type Error = AccountCheckError;

    async fn can_issue(&self, account: &AccountId) -> Result<bool, Self::Error> {
        let account = AccountId::new(account.0.clone());
        match self.wallet.balance(&account, Currency::Usd).await {
            Ok(_balance) => Ok(true),
            Err(WalletError::Storage(PostgresError::MissingBalance)) => Ok(false),
            Err(WalletError::Storage(source)) => Err(AccountCheckError::Storage(source)),
            Err(WalletError::Rejected(rejection)) => Err(AccountCheckError::Rejected(rejection)),
            Err(error) => Err(AccountCheckError::Unsupported(error)),
        }
    }
}

/// 密钥存储的装配失败。
#[derive(Debug, thiserror::Error)]
pub enum IdentityError {
    /// 连接密钥数据库失败。
    #[error("failed to connect identity database: {0}")]
    Connect(#[source] sqlx::Error),
    /// 执行密钥数据库迁移失败。
    #[error("failed to migrate identity database: {0}")]
    Migrate(#[source] StoreError),
}

/// 由 Postgres 与 `WalletAccounts` 装配的密钥服务。
pub type KeyService<C> = PostgresKeyService<SystemClock, WalletAccounts<C>>;

/// 在已连接的 `PgPool` 上执行 identity 迁移，返回由 `wallet` 判定账户状态的 `PostgresKeyService`。身份库的迁移记录保存在 `_identity_sqlx_migrations`。升级已有部署时应保留原来的 `search_path`。
///
/// # Errors
///
/// 迁移失败时返回 [`IdentityError::Migrate`]。
pub async fn from_pool<C: Clock + Send + Sync>(
    pool: PgPool,
    wallet: Arc<PostgresWallet<C>>,
) -> Result<KeyService<C>, IdentityError> {
    let (service, _) = from_pool_with_customers(pool, wallet).await?;
    Ok(service)
}

/// 在已连接的 `PgPool` 上执行 identity 迁移，同时返回密钥服务与实现 `CustomerTypes` 的 [`PostgresKeys`]。
///
/// # Errors
///
/// 迁移失败时返回 [`IdentityError::Migrate`]。
pub async fn from_pool_with_customers<C: Clock + Send + Sync>(
    pool: PgPool,
    wallet: Arc<PostgresWallet<C>>,
) -> Result<(KeyService<C>, PostgresKeys), IdentityError> {
    let keys = PostgresKeys::new(pool.clone());
    keys.migrate().await.map_err(IdentityError::Migrate)?;
    limits::migrate(&pool)
        .await
        .map_err(|error| IdentityError::Migrate(StoreError::Database(Box::new(error))))?;
    let customers = PostgresKeys::new(pool);
    let accounts = WalletAccounts::new(wallet);
    Ok((
        PostgresKeyService::new(keys, SystemClock, accounts),
        customers,
    ))
}

/// 连接 `database_url`，执行 identity 迁移，返回 `PostgresKeyService`。身份库与计费库可以共用 schema。
///
/// # Errors
///
/// 连不上数据库时返回 [`IdentityError::Connect`]。迁移失败时返回 [`IdentityError::Migrate`]。
pub async fn connect<C: Clock + Send + Sync>(
    database_url: &str,
    wallet: Arc<PostgresWallet<C>>,
) -> Result<KeyService<C>, IdentityError> {
    let (service, _) = connect_with_customers(database_url, wallet).await?;
    Ok(service)
}

/// 连接 `database_url`，执行 identity 迁移，同时返回密钥服务与实现 `CustomerTypes` 的 [`PostgresKeys`]。
///
/// # Errors
///
/// 连不上数据库时返回 [`IdentityError::Connect`]。迁移失败时返回 [`IdentityError::Migrate`]。
pub async fn connect_with_customers<C: Clock + Send + Sync>(
    database_url: &str,
    wallet: Arc<PostgresWallet<C>>,
) -> Result<(KeyService<C>, PostgresKeys), IdentityError> {
    let pool = PgPool::connect(database_url)
        .await
        .map_err(IdentityError::Connect)?;
    from_pool_with_customers(pool, wallet).await
}
