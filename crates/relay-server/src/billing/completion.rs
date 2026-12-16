//! 已完成派发的核销记录与收费依据一起提交。确认消费与删除记录同属一个受租约保护的事务。
//! 钱包状态本身不能证明派发已结束。缺少绑定的旧预留不自动处理。
//! 本机只有读完响应或确认未发送才能主动核销。先锁核销凭证，再锁预留。
//! 删除必须精确命中凭证，使提交时再次检查租约。重试遇到绑定冲突时保留凭证。
pub(super) mod orphan;
use super::{receipt, PRes, PendingKey, PostgresError, PricingBasis, WalletError};
use channel_registry::capacity::{Control, Error, Request};
use kernel::model::ChannelId;
use sqlx::{PgConnection, PgPool};

pub(super) const SCHEMA: [&str; 5] = [
    "ALTER TABLE relay_dispatches ADD COLUMN IF NOT EXISTS capacity_bound BOOLEAN NOT NULL DEFAULT FALSE",
    "CREATE TABLE IF NOT EXISTS relay_capacity_returns (
        trace UUID PRIMARY KEY, account TEXT NOT NULL, request TEXT NOT NULL,
        hold_token TEXT NOT NULL, channel TEXT NOT NULL, used SMALLINT NOT NULL CHECK(used IN (0,1)),
        conflicts BIGINT NOT NULL DEFAULT 0, FOREIGN KEY(account,request) REFERENCES holds(account,request))",
    "CREATE INDEX IF NOT EXISTS relay_capacity_retry ON relay_capacity_returns(conflicts,trace)",
    "DROP TRIGGER IF EXISTS relay_lease_capacity_return ON relay_capacity_returns",
    "CREATE CONSTRAINT TRIGGER relay_lease_capacity_return AFTER INSERT OR UPDATE OR DELETE
        ON relay_capacity_returns DEFERRABLE INITIALLY DEFERRED FOR EACH ROW
        EXECUTE FUNCTION relay_enforce_instance_lease()",
];

fn mismatch() -> WalletError<PostgresError> {
    WalletError::Storage(PostgresError::UnknownEntry)
}

async fn remember(tx: &mut PgConnection, trace: &str, used: i16) -> PRes<()> {
    let row = sqlx::query(
        "INSERT INTO relay_capacity_returns AS old(trace,account,request,hold_token,channel,used)
         SELECT trace,account,request,hold_token,channel,$2 FROM relay_dispatches
         WHERE trace=$1::text::uuid AND capacity_bound
         ON CONFLICT(trace) DO UPDATE SET used=old.used
         WHERE (old.account,old.request,old.hold_token,old.channel,old.used)=
               (excluded.account,excluded.request,excluded.hold_token,excluded.channel,excluded.used)")
        .bind(trace).bind(used).execute(tx).await.map_err(receipt::storage)?;
    if row.rows_affected() != 1 {
        return Err(mismatch());
    }
    Ok(())
}

pub(super) async fn rejected(tx: &mut PgConnection, trace: &str, local: bool) -> PRes<()> {
    remember(tx, trace, i16::from(!local)).await
}

pub(super) async fn confirm(
    tx: &mut PgConnection,
    key: &PendingKey,
    trace: &str,
    basis: &PricingBasis,
    lookup: bool,
) -> PRes<()> {
    let bound: Option<bool> = sqlx::query_scalar(
        "SELECT capacity_bound FROM relay_dispatches
         WHERE account=$1 AND request=$2 AND hold_token=$3 AND channel=$4 AND trace::text=$5
         AND quote=$6 AND rejected_status IS NULL AND NOT rejection_final
         AND (NOT $7 OR lookup_required) FOR UPDATE",
    )
    .bind(&key.0 .0)
    .bind(&key.1 .0)
    .bind(&key.2 .0)
    .bind(&basis.channel.0)
    .bind(trace)
    .bind(receipt::encode(None, basis)?)
    .bind(lookup)
    .fetch_optional(&mut *tx)
    .await
    .map_err(receipt::storage)?;
    if bound.ok_or_else(mismatch)? {
        remember(tx, trace, 1).await?;
    }
    Ok(())
}

pub(super) async fn verified(
    tx: &mut PgConnection,
    key: &PendingKey,
    trace: &str,
    basis: &PricingBasis,
) -> PRes<()> {
    confirm(tx, key, trace, basis, true).await
}

pub(super) async fn delivered(
    tx: &mut PgConnection,
    key: &PendingKey,
    basis: &PricingBasis,
) -> PRes<()> {
    if let Some(trace) = crate::chat::completed_trace(&key.0, &key.1, &key.2, &basis.channel) {
        confirm(tx, key, &trace, basis, false).await?;
    }
    Ok(())
}

type Proof = (String, String, String, String, String, i16);

fn database(error: sqlx::Error) -> PostgresError {
    PostgresError::Database(Box::new(error))
}

pub(super) async fn recover<C>(
    wallet: &super::FencedWallet<C>,
    active: &super::ActiveHolds,
    startup: bool,
) -> Result<(), PostgresError> {
    orphan::collect(wallet, active, startup).await?;
    drain(&wallet.3).await
}

async fn drain(pool: &PgPool) -> Result<(), PostgresError> {
    let mut tx = pool.begin().await.map_err(database)?;
    let proofs: Vec<Proof> = sqlx::query_as(
        "SELECT trace::text,account,request,hold_token,channel,used FROM relay_capacity_returns
         ORDER BY conflicts,relay_capacity_returns.trace LIMIT 256 FOR UPDATE SKIP LOCKED",
    )
    .fetch_all(&mut *tx)
    .await
    .map_err(database)?;
    for (trace, customer, request, hold, channel, used) in proofs {
        let id = Request {
            channel: ChannelId::new(channel),
            customer,
            request,
        };
        let query = match Control::settle_bound_in(&mut tx, &id, &trace, &hold, i64::from(used)).await {
            Ok(_) => sqlx::query(
                "WITH removed AS (DELETE FROM relay_capacity_returns WHERE trace=$1::text::uuid RETURNING trace)
                 DELETE FROM relay_capacity_lookups WHERE trace IN (SELECT trace FROM removed)"),
            Err(Error::Conflict) => sqlx::query(
                "UPDATE relay_capacity_returns SET conflicts=conflicts+1 WHERE trace=$1::text::uuid"),
            Err(_) => return Err(PostgresError::UnknownEntry),
        };
        query
            .bind(trace)
            .execute(&mut *tx)
            .await
            .map_err(database)?;
    }
    tx.commit().await.map_err(database)
}

#[derive(Clone)]
pub(crate) struct Binding {
    pub(crate) trace: String,
    pub(crate) hold: String,
    pub(super) pool: PgPool,
}

impl Binding {
    pub(crate) async fn finish(&self, id: &Request, used: i64) -> Result<(), Error> {
        let mut tx = self.pool.begin().await?;
        if !self.take(&mut tx, id, used).await? {
            let units = i16::try_from(used).map_err(|_| Error::Invalid)?;
            remember(&mut tx, &self.trace, units)
                .await
                .map_err(|_| Error::Conflict)?;
            tx.commit().await?;
            tx = self.pool.begin().await?;
            if !self.take(&mut tx, id, used).await? {
                remember(&mut tx, &self.trace, units)
                    .await
                    .map_err(|_| Error::Conflict)?;
                if !self.take(&mut tx, id, used).await? {
                    return Err(Error::Conflict);
                }
            }
        }
        Control::settle_bound_in(&mut tx, id, &self.trace, &self.hold, used).await?;
        sqlx::query("DELETE FROM relay_capacity_lookups WHERE trace=$1::text::uuid")
            .bind(&self.trace)
            .execute(&mut *tx)
            .await?;
        tx.commit().await?;
        Ok(())
    }

    async fn take(&self, conn: &mut PgConnection, id: &Request, used: i64) -> Result<bool, Error> {
        let result = sqlx::query(
            "DELETE FROM relay_capacity_returns WHERE trace=$1::text::uuid
             AND account=$2 AND request=$3 AND channel=$4 AND hold_token=$5 AND used::bigint=$6",
        )
        .bind(&self.trace)
        .bind(&id.customer)
        .bind(&id.request)
        .bind(&id.channel.0)
        .bind(&self.hold)
        .bind(used)
        .execute(conn)
        .await?;
        Ok(result.rows_affected() == 1)
    }
}

#[cfg(test)]
impl Binding {
    pub(crate) fn test_binding(trace: &str, hold: &str) -> Self {
        Self {
            trace: trace.into(),
            hold: hold.into(),
            pool: PgPool::connect_lazy("postgresql://127.0.0.1/test").unwrap(),
        }
    }
}
