//! 已完成派发的核销记录与收费依据一起提交。确认消费与删除记录同属一个受租约保护的事务。
//! 钱包状态本身不能证明派发已结束。缺少绑定的旧预留不自动处理。
//! 本机只有读完响应或确认未发送才能主动核销。先锁核销凭证，再锁预留。
//! 删除必须精确命中凭证，使提交时再次检查租约。重试遇到绑定冲突时保留凭证。
use super::{receipt, PRes, PostgresError, WalletError};
use sqlx::PgConnection;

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

#[derive(Clone)]
pub(crate) struct Binding {
    pub(crate) trace: String,
}
