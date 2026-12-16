//! 与密钥同库的网关限额。更改策略和记入滑窗均锁住该密钥行。
use identity::model::{Admission, KeyLimit, LimitPeriod, RequestsPerMinute, SpendLimit};
use identity::ports::RateLimiter;
use identity_postgres::StoreError;
use kernel::model::{AccountId, Currency, KeyId, Money, UnixMillis};
use sqlx::{PgPool, Postgres, Row, Transaction};

pub(super) async fn migrate(pool: &PgPool) -> Result<(), sqlx::Error> {
    let mut tx = pool.begin().await?;
    sqlx::query("LOCK TABLE api_keys IN SHARE UPDATE EXCLUSIVE MODE")
        .execute(&mut *tx)
        .await?;
    sqlx::query(
        "CREATE TABLE IF NOT EXISTS router_key_limits (
            key_id TEXT NOT NULL REFERENCES api_keys(key_id),
            revision BIGINT GENERATED ALWAYS AS IDENTITY,
            changed_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
            rpm BIGINT CHECK(rpm BETWEEN 0 AND 4294967295),
            period TEXT CHECK(period IN ('daily','monthly','lifetime')),
            spend_usd_nanos BIGINT CHECK(spend_usd_nanos >= 0),
            CHECK((period IS NULL) = (spend_usd_nanos IS NULL)),
            PRIMARY KEY (key_id,revision))",
    )
    .execute(&mut *tx)
    .await?;
    sqlx::query(
        "CREATE TABLE IF NOT EXISTS router_key_admissions (
            key_id TEXT NOT NULL REFERENCES api_keys(key_id),
            at_ms BIGINT NOT NULL CHECK(at_ms >= 0),
            admitted BIGINT NOT NULL CHECK(admitted > 0),
            PRIMARY KEY(key_id,at_ms))",
    )
    .execute(&mut *tx)
    .await?;
    tx.commit().await
}

/// 由身份库持久化的网关限额与 60 秒滑动窗口。只记录密钥编号、时间和计数。
#[derive(Clone)]
pub struct KeyLimits(PgPool);

fn database(error: sqlx::Error) -> StoreError {
    StoreError::Database(Box::new(error))
}

fn invalid() -> StoreError {
    database(sqlx::Error::Protocol("invalid key limits".into()))
}

pub(crate) enum ChangeError {
    Missing,
    Inactive,
    Currency,
    Overflow,
    Storage,
}

impl From<sqlx::Error> for ChangeError {
    fn from(_: sqlx::Error) -> Self {
        Self::Storage
    }
}

impl KeyLimits {
    /// 复用已通过 [`super::from_pool`] 初始化的身份库连接池。
    #[must_use]
    pub const fn new(pool: PgPool) -> Self {
        Self(pool)
    }

    /// 读取有效密钥的最新限额。缺少策略表示两项均无限制。密钥不存在或已停用时返回空值。
    ///
    /// # Errors
    ///
    /// 数据库访问失败或内容无效时拒绝返回策略。
    pub async fn get(&self, key: &KeyId) -> Result<Option<KeyLimit>, StoreError> {
        let row = sqlx::query(
            "SELECT l.rpm,l.period,l.spend_usd_nanos
             FROM api_keys k LEFT JOIN router_key_limits l USING(key_id)
             WHERE k.key_id=$1 AND k.status='active' ORDER BY l.revision DESC LIMIT 1",
        )
        .bind(&key.0)
        .fetch_optional(&self.0)
        .await
        .map_err(database)?;
        let Some(row) = row else {
            return Ok(None);
        };
        let rpm: Option<i64> = row.try_get("rpm").map_err(database)?;
        let code: Option<String> = row.try_get("period").map_err(database)?;
        let amount: Option<i64> = row.try_get("spend_usd_nanos").map_err(database)?;
        let requests_per_minute = rpm
            .map(u32::try_from)
            .transpose()
            .map_err(|_| invalid())?
            .map(RequestsPerMinute);
        let spend = match (code.as_deref(), amount) {
            (None, None) => None,
            (Some(period), Some(nanos)) => Some(SpendLimit {
                period: match period {
                    "daily" => LimitPeriod::Daily,
                    "monthly" => LimitPeriod::Monthly,
                    "lifetime" => LimitPeriod::Lifetime,
                    _ => return Err(invalid()),
                },
                amount: Money {
                    currency: Currency::Usd,
                    minor_units: u64::try_from(nanos).map_err(|_| invalid())?,
                },
            }),
            _ => return Err(invalid()),
        };
        Ok(Some(KeyLimit {
            requests_per_minute,
            spend,
        }))
    }

    pub(crate) async fn replace(
        &self,
        owner: &AccountId,
        key: &KeyId,
        config: KeyLimit,
    ) -> Result<(), ChangeError> {
        let (period, amount) = if let Some(spend) = config.spend {
            if spend.amount.currency != Currency::Usd {
                return Err(ChangeError::Currency);
            }
            let period = match spend.period {
                LimitPeriod::Daily => "daily",
                LimitPeriod::Monthly => "monthly",
                LimitPeriod::Lifetime => "lifetime",
            };
            let nanos =
                i64::try_from(spend.amount.minor_units).map_err(|_| ChangeError::Overflow)?;
            (Some(period), Some(nanos))
        } else {
            (None, None)
        };
        let mut tx = self.0.begin().await?;
        let status: Option<String> = sqlx::query_scalar(
            "SELECT status FROM api_keys WHERE key_id=$1 AND account=$2 FOR UPDATE",
        )
        .bind(&key.0)
        .bind(&owner.0)
        .fetch_optional(&mut *tx)
        .await?;
        match status.as_deref() {
            None => return Err(ChangeError::Missing),
            Some("active") => (),
            Some("disabled" | "revoked") => return Err(ChangeError::Inactive),
            Some(_) => return Err(ChangeError::Storage),
        }
        sqlx::query(
            "INSERT INTO router_key_limits(key_id, rpm, period, spend_usd_nanos)
             VALUES($1,$2,$3,$4)",
        )
        .bind(&key.0)
        .bind(config.requests_per_minute.map(|rpm| i64::from(rpm.0)))
        .bind(period)
        .bind(amount)
        .execute(&mut *tx)
        .await?;
        tx.commit().await?;
        Ok(())
    }
}

async fn sliding_window(
    tx: &mut Transaction<'_, Postgres>,
    key: &KeyId,
    limit: RequestsPerMinute,
    now: i64,
) -> Result<Admission, sqlx::Error> {
    sqlx::query("SET TRANSACTION ISOLATION LEVEL READ COMMITTED")
        .execute(&mut **tx)
        .await?;
    sqlx::query("SELECT key_id FROM api_keys WHERE key_id=$1 AND status='active' FOR UPDATE")
        .bind(&key.0)
        .fetch_one(&mut **tx)
        .await?;
    sqlx::query("DELETE FROM router_key_admissions WHERE key_id=$1 AND at_ms <= $2")
        .bind(&key.0)
        .bind(now - 60_000)
        .execute(&mut **tx)
        .await?;
    let count: i64 = sqlx::query_scalar(
        "SELECT COALESCE(sum(admitted),0)::BIGINT FROM router_key_admissions WHERE key_id=$1",
    )
    .bind(&key.0)
    .fetch_one(&mut **tx)
    .await?;
    if count >= i64::from(limit.0) {
        return Ok(Admission::Throttled);
    }
    sqlx::query(
        "INSERT INTO router_key_admissions(key_id,at_ms,admitted) VALUES($1,$2,1)
         ON CONFLICT(key_id,at_ms) DO UPDATE SET admitted=router_key_admissions.admitted+1",
    )
    .bind(&key.0)
    .bind(now)
    .execute(&mut **tx)
    .await?;
    Ok(Admission::Allowed)
}

impl RateLimiter for KeyLimits {
    type Error = StoreError;

    async fn admit(
        &self,
        key: &KeyId,
        limit: RequestsPerMinute,
        now: UnixMillis,
    ) -> Result<Admission, StoreError> {
        let at = i64::try_from(now.0).map_err(|_| StoreError::ClockOutOfRange)?;
        let mut tx = self.0.begin().await.map_err(database)?;
        let result = sliding_window(&mut tx, key, limit, at)
            .await
            .map_err(database)?;
        tx.commit().await.map_err(database)?;
        Ok(result)
    }
}
