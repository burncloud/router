//! 计费装配：连接 Postgres、执行 billing 的迁移，把 `PostgresWallet` 交给网关服务做冻结、结算、释放和开户入账。

use std::time::{SystemTime, UNIX_EPOCH};

use billing_postgres::{PostgresError, PostgresWallet};
use kernel::model::UnixMillis;
use kernel::ports::Clock;

/// 钱包用的系统时钟。早于 Unix 纪元时取 0，超出 `u64` 时取 `u64::MAX`。
#[derive(Debug, Clone, Copy, Default)]
pub struct SystemClock;

impl Clock for SystemClock {
    fn now(&self) -> UnixMillis {
        let millis = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map_or(0, |elapsed| {
                u64::try_from(elapsed.as_millis()).unwrap_or(u64::MAX)
            });
        UnixMillis(millis)
    }
}

/// 计费存储的装配失败。
#[derive(Debug, thiserror::Error)]
pub enum BillingError {
    /// 连接计费数据库失败。
    #[error("failed to connect billing database: {0}")]
    Connect(#[source] sqlx::Error),
    /// 执行计费数据库迁移失败。
    #[error("failed to migrate billing database: {0}")]
    Migrate(#[source] PostgresError),
}

/// 连接 `database_url`，执行 billing 的迁移，返回网关服务用的 Postgres 钱包。
///
/// # Errors
///
/// 连不上数据库时返回 [`BillingError::Connect`]。迁移失败时返回 [`BillingError::Migrate`]。
pub async fn connect(database_url: &str) -> Result<PostgresWallet<SystemClock>, BillingError> {
    let (wallet, _) = connect_with_pool(database_url).await?;
    Ok(wallet)
}

/// 连接 `database_url`，执行 billing 的迁移，返回 Postgres 钱包及同一连接池克隆（供余额与账本管理查询共用）。
///
/// # Errors
///
/// 连不上数据库时返回 [`BillingError::Connect`]。迁移失败时返回 [`BillingError::Migrate`]。
pub async fn connect_with_pool(
    database_url: &str,
) -> Result<(PostgresWallet<SystemClock>, sqlx::PgPool), BillingError> {
    let pool = sqlx::PgPool::connect(database_url)
        .await
        .map_err(BillingError::Connect)?;
    PostgresWallet::<SystemClock>::migrate(&pool)
        .await
        .map_err(BillingError::Migrate)?;
    Ok((PostgresWallet::new(pool.clone(), SystemClock), pool))
}
