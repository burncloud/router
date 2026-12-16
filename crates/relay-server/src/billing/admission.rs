//! Fence an interrupted hold behind the wallet's transaction lock. An absent
//! row before acquiring the lock is not evidence that COMMIT rolled back.
use super::{
    receipt, AccountId, BillingRejection, HoldId, KeyId, Money, PRes, PostgresWallet, RequestId,
    SystemClock, Wallet, WalletError,
};
use sqlx::PgPool;

pub(crate) struct Probe {
    pool: PgPool,
    key: KeyId,
    amount: i64,
}

impl Probe {
    pub(crate) async fn begin(
        pool: &PgPool,
        account: &AccountId,
        request: &RequestId,
        key: &KeyId,
        amount: Money,
    ) -> PRes<Self> {
        let exists: bool = sqlx::query_scalar(
            "SELECT EXISTS (SELECT 1 FROM holds WHERE account=$1 AND request=$2)",
        )
        .bind(&account.0)
        .bind(&request.0)
        .fetch_one(pool)
        .await
        .map_err(receipt::storage)?;
        if exists {
            return Err(WalletError::Rejected(BillingRejection::DuplicateRequest));
        }
        Ok(Self {
            pool: pool.clone(),
            key: key.clone(),
            amount: i64::try_from(amount.minor_units)
                .map_err(|_| WalletError::Rejected(BillingRejection::Overflow))?,
        })
    }

    pub(crate) async fn resolve(
        &self,
        account: &AccountId,
        request: &RequestId,
    ) -> Result<(), sqlx::Error> {
        let mut tx = self.pool.begin().await?;
        sqlx::query("SELECT pg_advisory_xact_lock(hashtextextended($1,0))")
            .bind(&self.key.0)
            .execute(&mut *tx)
            .await?;
        let found: Option<(String, String, bool)> = sqlx::query_as(
            "SELECT hold_token,state,hold_key=$3 AND amount=$4 AND currency='usd'
             AND NOT EXISTS (SELECT 1 FROM relay_dispatches WHERE account=$1 AND request=$2)
             AND NOT EXISTS (SELECT 1 FROM hold_settlement_contexts WHERE account=$1 AND request=$2)
             AND NOT EXISTS (SELECT 1 FROM relay_meter_receipts WHERE account=$1 AND request=$2)
             AND NOT EXISTS (SELECT 1 FROM relay_pending_charges WHERE account=$1 AND request=$2)
             FROM holds WHERE account=$1 AND request=$2 FOR UPDATE",
        )
        .bind(&account.0)
        .bind(&request.0)
        .bind(&self.key.0)
        .bind(self.amount)
        .fetch_optional(&mut *tx)
        .await?;
        let Some((token, state, matching)) = found else {
            return tx.commit().await;
        };
        if !matching {
            return Err(sqlx::Error::RowNotFound);
        }
        if state == "released" {
            return tx.commit().await;
        }
        if state != "open" {
            return Err(sqlx::Error::RowNotFound);
        }
        let staged = sqlx::query(
            "INSERT INTO relay_pending_releases AS r(account, request, hold_token)
             VALUES ($1,$2,$3) ON CONFLICT (account, request)
             DO UPDATE SET hold_token=r.hold_token
             WHERE r.hold_token=excluded.hold_token AND NOT r.verified_zero",
        )
        .bind(&account.0)
        .bind(&request.0)
        .bind(&token)
        .execute(&mut *tx)
        .await?;
        if staged.rows_affected() != 1 {
            return Err(sqlx::Error::RowNotFound);
        }
        tx.commit().await?;
        let wallet = PostgresWallet::new(self.pool.clone(), SystemClock);
        let _ = wallet.release(account, request, &HoldId::new(token)).await;
        Ok(())
    }
}
