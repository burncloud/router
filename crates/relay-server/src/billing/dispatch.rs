//! 每次发往上游前保存不含客户密钥的关联标识和原价。只关联当前尝试，避免跨渠道混用回单。
use super::{receipt, PRes, PersistingWallet};
use billing::model::{HoldId, PricingBasis};
use kernel::model::{AccountId, ModelId, RequestId};
use relay_http::HttpUpstream;
use sha2::{Digest as _, Sha256};
use sqlx::PgPool;

pub(super) const SCHEMA: [&str; 7] = [
    "CREATE TABLE IF NOT EXISTS relay_dispatches (
        account TEXT NOT NULL, request TEXT NOT NULL, hold_token TEXT NOT NULL,
        trace UUID UNIQUE NOT NULL DEFAULT gen_random_uuid(), channel TEXT NOT NULL,
        upstream_model TEXT NOT NULL, endpoint_hash BYTEA NOT NULL, quote TEXT NOT NULL,
        unreadable BOOLEAN NOT NULL DEFAULT FALSE,
        PRIMARY KEY(account, request), FOREIGN KEY(account, request) REFERENCES holds(account, request))",
    "ALTER TABLE relay_dispatches ADD COLUMN IF NOT EXISTS lookup_required BOOLEAN NOT NULL DEFAULT FALSE",
    "ALTER TABLE relay_dispatches ADD COLUMN IF NOT EXISTS accepted BOOLEAN NOT NULL DEFAULT FALSE",
    "ALTER TABLE relay_dispatches ADD COLUMN IF NOT EXISTS rejected_status SMALLINT
        CHECK (rejected_status IS NULL OR (rejected_status BETWEEN 300 AND 599 AND NOT accepted AND NOT unreadable))",
    "ALTER TABLE relay_dispatches ADD COLUMN IF NOT EXISTS rejection_final BOOLEAN NOT NULL DEFAULT FALSE
        CHECK (NOT rejection_final OR rejected_status IS NOT NULL)",
    "DROP TRIGGER IF EXISTS relay_lease_dispatch ON relay_dispatches",
    "CREATE CONSTRAINT TRIGGER relay_lease_dispatch AFTER INSERT OR UPDATE OR DELETE
        ON relay_dispatches DEFERRABLE INITIALLY DEFERRED FOR EACH ROW
        EXECUTE FUNCTION relay_enforce_instance_lease()",
];

struct Attempt<'a> {
    account: &'a AccountId,
    request: &'a RequestId,
    hold: &'a HoldId,
    basis: &'a PricingBasis,
    upstream_model: &'a ModelId,
    endpoint: &'a str,
    lookup: bool,
}

async fn record(pool: &PgPool, attempt: Attempt<'_>) -> PRes<String> {
    let (a, r, h) = (&attempt.account.0, &attempt.request.0, &attempt.hold.0);
    let payload = receipt::encode(None, attempt.basis)?;
    let mut tx = receipt::lock_open(pool, a, r, h).await?;
    let trace = sqlx::query_scalar(
        "INSERT INTO relay_dispatches AS d
        (account,request,hold_token,channel,upstream_model,endpoint_hash,quote,lookup_required)
        VALUES ($1,$2,$3,$4,$5,$6,$7,$8)
        ON CONFLICT (account,request) DO UPDATE SET
            trace=excluded.trace, channel=excluded.channel, upstream_model=excluded.upstream_model,
            endpoint_hash=excluded.endpoint_hash, quote=excluded.quote,
            lookup_required=excluded.lookup_required, accepted=FALSE, rejected_status=NULL
        WHERE d.hold_token=excluded.hold_token AND NOT d.accepted AND NOT d.unreadable
        AND NOT d.rejection_final RETURNING trace::text",
    )
    .bind(a)
    .bind(r)
    .bind(h)
    .bind(&attempt.basis.channel.0)
    .bind(&attempt.upstream_model.0)
    .bind(Sha256::digest(attempt.endpoint.as_bytes()).to_vec())
    .bind(payload)
    .bind(attempt.lookup)
    .fetch_one(&mut *tx)
    .await
    .map_err(receipt::storage)?;
    tx.commit().await.map_err(receipt::storage)?;
    Ok(trace)
}

impl<C> PersistingWallet<C> {
    pub(crate) async fn dispatch(
        &self,
        account: &AccountId,
        request: &RequestId,
        hold: &HoldId,
        basis: &PricingBasis,
        upstream_model: &ModelId,
        upstream: &HttpUpstream,
    ) -> Result<Option<(HttpUpstream, String)>, String> {
        let Some(pool) = &self.receipts else {
            return Ok(None);
        };
        let failed = || String::from("dispatch record unavailable");
        self.check().map_err(|_| failed())?;
        let endpoint = upstream
            .channel_url(&basis.channel)
            .ok_or_else(failed)?
            .as_str();
        let attempt = Attempt {
            account,
            request,
            hold,
            basis,
            upstream_model,
            endpoint,
            lookup: upstream.usage_enabled(&basis.channel),
        };
        let trace = record(pool, attempt).await.map_err(|_| failed())?;
        self.check().map_err(|_| failed())?;
        let client = upstream.for_attempt(&trace).map_err(|_| failed())?;
        Ok(Some((client, trace)))
    }
}

impl<C> PersistingWallet<C> {
    pub(crate) async fn record_response(
        &self,
        attempt: &relay_gateway::Dispatch<'_>,
        trace: &str,
        status: u16,
    ) -> PRes<()> {
        self.check()?;
        let failure = || super::WalletError::Storage(super::PostgresError::UnknownEntry);
        let pool = self.receipts.as_ref().ok_or_else(failure)?;
        let rejected = match status {
            200..=299 => None,
            300..=599 => Some(i16::try_from(status).map_err(|_| failure())?),
            _ => return Err(failure()),
        };
        let row = sqlx::query(
            "UPDATE relay_dispatches SET accepted=($6::SMALLINT IS NULL), rejected_status=$6
             WHERE account=$1 AND request=$2 AND hold_token=$3 AND channel=$4 AND trace::text=$5
             AND NOT accepted AND NOT unreadable AND rejected_status IS NULL",
        )
        .bind(&attempt.account.0)
        .bind(&attempt.request.0)
        .bind(&attempt.hold.0)
        .bind(&attempt.channel.0)
        .bind(trace)
        .bind(rejected)
        .execute(pool)
        .await
        .map_err(receipt::storage)?;
        if row.rows_affected() != 1 {
            return Err(failure());
        }
        Ok(())
    }

    pub(crate) async fn suspend(
        &self,
        account: &AccountId,
        request: &RequestId,
        hold: &HoldId,
        basis: &PricingBasis,
    ) -> PRes<bool> {
        self.check()?;
        let primary = self
            .active
            .0
            .save_hold_basis(account, request, hold, basis)
            .await;
        match primary {
            Ok(()) => return Ok(false),
            Err(super::WalletError::Storage(_)) if self.receipts.is_some() => (),
            Err(e) => return Err(e),
        }
        self.check()?;
        let pool = self.receipts.as_ref().ok_or(super::WalletError::Storage(
            super::PostgresError::UnknownEntry,
        ))?;
        {
            let mut tx = receipt::lock_open(pool, &account.0, &request.0, &hold.0).await?;
            let row = sqlx::query(
                "UPDATE relay_dispatches SET unreadable=TRUE
                 WHERE account=$1 AND request=$2 AND hold_token=$3 AND quote=$4",
            )
            .bind(&account.0)
            .bind(&request.0)
            .bind(&hold.0)
            .bind(receipt::encode(None, basis)?)
            .execute(&mut *tx)
            .await
            .map_err(receipt::storage)?;
            if row.rows_affected() != 1 {
                return Err(super::WalletError::Storage(
                    super::PostgresError::UnknownEntry,
                ));
            }
            tx.commit().await.map_err(receipt::storage)?;
        }
        Ok(true)
    }
}

type Row = (String, String, String, String);
pub(super) async fn restore<C>(
    pool: &PgPool,
    wallet: &super::PostgresWallet<C>,
) -> Result<(), super::PostgresError> {
    use super::PostgresError;
    sqlx::query(
        "WITH failed AS (
         UPDATE relay_dispatches d SET rejection_final=TRUE FROM holds h
         WHERE h.account=d.account AND h.request=d.request AND h.hold_token=d.hold_token
         AND h.state='open' AND d.rejected_status BETWEEN 300 AND 599 AND NOT d.rejection_final
         AND NOT d.unreadable AND NOT d.accepted
         AND NOT EXISTS(SELECT 1 FROM hold_settlement_contexts c
                        WHERE c.account=d.account AND c.request=d.request)
         AND NOT EXISTS(SELECT 1 FROM relay_pending_charges p
                        WHERE p.account=d.account AND p.request=d.request)
         RETURNING d.account,d.request,d.hold_token)
         INSERT INTO relay_pending_releases (account,request,hold_token)
         SELECT account,request,hold_token FROM failed
         ON CONFLICT (account,request) DO NOTHING",
    )
    .execute(pool)
    .await
    .map_err(|err| PostgresError::Database(Box::new(err)))?;
    loop {
        let row: Option<Row> = sqlx::query_as(
            "SELECT d.account,d.request,d.hold_token,d.quote
             FROM relay_dispatches d JOIN holds h USING(account,request,hold_token)
             WHERE h.state='open' AND d.unreadable AND NOT EXISTS
               (SELECT 1 FROM hold_settlement_contexts c WHERE c.account=d.account AND c.request=d.request)
             ORDER BY d.account,d.request LIMIT 1")
            .fetch_optional(pool).await.map_err(|err| PostgresError::Database(Box::new(err)))?;
        let Some((a, r, h, payload)) = row else {
            return Ok(());
        };
        let (None, basis) = receipt::decode(&payload)? else {
            return Err(PostgresError::UnknownEntry);
        };
        wallet
            .save_hold_basis(&AccountId(a), &RequestId(r), &HoldId(h), &basis)
            .await
            .map_err(|e| match e {
                super::WalletError::Storage(err) => err,
                super::WalletError::Rejected(_) => PostgresError::UnknownEntry,
            })?;
    }
}

#[cfg(test)]
mod tests;
