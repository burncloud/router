//! 在账务上下文写入前独立提交已确认费用。接管租约后先恢复定价依据，再开放新请求。
use super::{
    BillingRejection, Currency, Money, PRes, PendingKey, PostgresError, PostgresWallet,
    PricingBasis, WalletError,
};
use billing::model::{HoldId, SellingPriceVersionId, TokenPrices};
use kernel::model::{AccountId, ChannelId, CustomerType, ModelId, RequestId, UnixMillis};
use serde::{Deserialize, Serialize};
use sqlx::PgPool;

pub(super) const SCHEMA: [&str; 17] = [
    "CREATE TABLE IF NOT EXISTS relay_pending_charges (
        account TEXT NOT NULL, request TEXT NOT NULL, hold_token TEXT NOT NULL,
        payload TEXT NOT NULL, PRIMARY KEY(account,request),
        FOREIGN KEY(account,request) REFERENCES holds(account,request))",
    "DROP TRIGGER IF EXISTS relay_lease_charge ON relay_pending_charges",
    "CREATE CONSTRAINT TRIGGER relay_lease_charge AFTER INSERT OR UPDATE OR DELETE
        ON relay_pending_charges DEFERRABLE INITIALLY DEFERRED FOR EACH ROW
        EXECUTE FUNCTION relay_enforce_instance_lease()",
    "CREATE OR REPLACE FUNCTION relay_guard_charge() RETURNS trigger
        LANGUAGE plpgsql SET search_path FROM CURRENT AS $$
        BEGIN
            IF EXISTS (SELECT 1 FROM relay_pending_charges WHERE account=OLD.account AND request=OLD.request)
            THEN RAISE EXCEPTION 'settlement receipt not yet transferred'; END IF;
            IF NEW.state='released' AND EXISTS (
                SELECT 1 FROM hold_settlement_contexts WHERE account=OLD.account AND request=OLD.request
                AND resolved_amount IS NOT NULL)
            THEN RAISE EXCEPTION 'confirmed charge cannot be released'; END IF;
            RETURN NEW;
        END; $$",
    "DROP TRIGGER IF EXISTS relay_guard_charge ON holds",
    "CREATE TRIGGER relay_guard_charge BEFORE UPDATE OF state ON holds
        FOR EACH ROW WHEN (OLD.state='open' AND NEW.state<>'open')
        EXECUTE FUNCTION relay_guard_charge()",
    "CREATE TABLE IF NOT EXISTS relay_pending_releases (
        account TEXT NOT NULL, request TEXT NOT NULL, hold_token TEXT NOT NULL,
        PRIMARY KEY(account,request), FOREIGN KEY(account,request) REFERENCES holds(account,request))",
    "ALTER TABLE relay_pending_releases ADD COLUMN IF NOT EXISTS verified_zero BOOLEAN NOT NULL DEFAULT FALSE",
    "DROP TRIGGER IF EXISTS relay_lease_release ON relay_pending_releases",
    "CREATE CONSTRAINT TRIGGER relay_lease_release AFTER INSERT OR UPDATE OR DELETE
        ON relay_pending_releases DEFERRABLE INITIALLY DEFERRED FOR EACH ROW
        EXECUTE FUNCTION relay_enforce_instance_lease()",
    "CREATE OR REPLACE FUNCTION relay_guard_release() RETURNS trigger
        LANGUAGE plpgsql SET search_path FROM CURRENT AS $$
        BEGIN
            IF TG_TABLE_NAME = 'holds' THEN
                IF NEW.state='released' THEN
                    DELETE FROM relay_pending_releases WHERE account=OLD.account
                        AND request=OLD.request AND hold_token=OLD.hold_token;
                    RETURN NEW;
                END IF;
            END IF;
            IF EXISTS (SELECT 1 FROM relay_pending_releases WHERE account=NEW.account AND request=NEW.request)
            THEN RAISE EXCEPTION 'release pending'; END IF;
            RETURN NEW;
        END; $$",
    "DROP TRIGGER IF EXISTS relay_guard_release ON holds",
    "CREATE TRIGGER relay_guard_release BEFORE UPDATE OF state ON holds
        FOR EACH ROW WHEN (OLD.state='open' AND NEW.state<>'open')
        EXECUTE FUNCTION relay_guard_release()",
    "DROP TRIGGER IF EXISTS relay_guard_release ON hold_settlement_contexts",
    "CREATE TRIGGER relay_guard_release BEFORE INSERT OR UPDATE ON hold_settlement_contexts
        FOR EACH ROW WHEN (NEW.resolved_amount IS NOT NULL) EXECUTE FUNCTION relay_guard_release()",
    "DROP TRIGGER IF EXISTS relay_guard_release ON relay_pending_charges",
    "CREATE TRIGGER relay_guard_release BEFORE INSERT OR UPDATE ON relay_pending_charges
        FOR EACH ROW EXECUTE FUNCTION relay_guard_release()",
];

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Charge {
    channel: String,
    model: String,
    price: String,
    customer: String,
    at: u64,
    cost: [u64; 3],
    selling: [u64; 3],
    amount: Option<u64>,
}

fn checked(value: u64) -> PRes<u64> {
    i64::try_from(value).map_err(|_| WalletError::Rejected(BillingRejection::Overflow))?;
    Ok(value)
}

fn prices(p: TokenPrices) -> PRes<[u64; 3]> {
    let unit = |m: Money| {
        if m.currency != Currency::Usd {
            return Err(WalletError::Rejected(BillingRejection::UnsupportedCurrency));
        }
        checked(m.minor_units)
    };
    Ok([unit(p.input)?, unit(p.cached_input)?, unit(p.output)?])
}

pub(super) fn encode(amount: Option<Money>, basis: &PricingBasis) -> PRes<String> {
    if amount.is_some_and(|v| v.currency != Currency::Usd) {
        return Err(WalletError::Rejected(BillingRejection::CurrencyMismatch));
    }
    let customer = match basis.customer {
        CustomerType::Cheapest => "cheapest",
        CustomerType::Stable => "stable",
        CustomerType::Quality => "quality",
        _ => return Err(WalletError::Storage(PostgresError::UnknownEntry)),
    };
    serde_json::to_string(&Charge {
        amount: amount.map(|v| checked(v.minor_units)).transpose()?,
        channel: basis.channel.0.clone(),
        model: basis.model.0.clone(),
        price: basis.price.0.clone(),
        customer: customer.to_owned(),
        at: checked(basis.at.0)?,
        cost: prices(basis.cost)?,
        selling: prices(basis.selling)?,
    })
    .map_err(|_| WalletError::Storage(PostgresError::UnknownEntry))
}

pub(super) fn decode(payload: &str) -> Result<(Option<Money>, PricingBasis), PostgresError> {
    let item: Charge = serde_json::from_str(payload).map_err(|_| PostgresError::UnknownEntry)?;
    let usd = |minor_units| Money::new(Currency::Usd, minor_units);
    let triple = |[i, c, o]: [u64; 3]| TokenPrices::new(usd(i), usd(c), usd(o));
    let customer = match item.customer.as_str() {
        "cheapest" => CustomerType::Cheapest,
        "stable" => CustomerType::Stable,
        "quality" => CustomerType::Quality,
        _ => return Err(PostgresError::UnknownEntry),
    };
    Ok((
        item.amount.map(usd),
        PricingBasis::new(
            ChannelId::new(item.channel),
            ModelId::new(item.model),
            SellingPriceVersionId::new(item.price),
            triple(item.cost),
            triple(item.selling),
            customer,
            UnixMillis::new(item.at),
        ),
    ))
}

pub(super) fn storage(e: sqlx::Error) -> WalletError<PostgresError> {
    WalletError::Storage(PostgresError::Database(Box::new(e)))
}

pub(super) async fn lock_open<'a>(
    pool: &'a PgPool,
    a: &str,
    r: &str,
    h: &str,
) -> PRes<super::PgTx<'a>> {
    let mut tx = pool.begin().await.map_err(storage)?;
    let row: Option<(String, String)> = sqlx::query_as(
        "SELECT hold_token,state FROM holds WHERE account=$1 AND request=$2 FOR UPDATE",
    )
    .bind(a)
    .bind(r)
    .fetch_optional(&mut *tx)
    .await
    .map_err(storage)?;
    let (token, state) = row.ok_or(WalletError::Rejected(BillingRejection::HoldNotFound))?;
    if token != h {
        return Err(WalletError::Rejected(BillingRejection::HoldMismatch));
    }
    match state.as_str() {
        "open" => {}
        "released" => return Err(WalletError::Rejected(BillingRejection::AlreadyReleased)),
        "settled" => return Err(WalletError::Rejected(BillingRejection::AlreadySettled)),
        _ => return Err(WalletError::Storage(PostgresError::UnknownEntry)),
    }
    Ok(tx)
}

pub(super) async fn mark_release(
    pool: &PgPool,
    a: &AccountId,
    r: &RequestId,
    h: &HoldId,
    verified_zero: bool,
) -> PRes<()> {
    release_intent(pool, a, r, h, verified_zero, None).await
}

pub(super) async fn verified_zero(
    pool: &PgPool,
    key: &PendingKey,
    trace: &str,
    basis: &PricingBasis,
    accepted: bool,
) -> PRes<()> {
    release_intent(
        pool,
        &key.0,
        &key.1,
        &key.2,
        true,
        Some((key, trace, basis, accepted)),
    )
    .await
}

async fn release_intent(
    pool: &PgPool,
    a: &AccountId,
    r: &RequestId,
    h: &HoldId,
    verified_zero: bool,
    source: Option<(&PendingKey, &str, &PricingBasis, bool)>,
) -> PRes<()> {
    let mut tx = lock_open(pool, &a.0, &r.0, &h.0).await?;
    if let Some((key, trace, basis, accepted)) = source {
        super::completion::verified(&mut tx, key, trace, basis).await?;
        let current:bool=sqlx::query_scalar(
           "SELECT d.accepted OR d.unreadable OR EXISTS(
              SELECT 1 FROM hold_settlement_contexts c WHERE c.account=d.account AND c.request=d.request)
            FROM relay_dispatches d WHERE trace=$1::text::uuid")
            .bind(trace).fetch_one(&mut *tx).await.map_err(storage)?;
        if current != accepted {
            return Err(WalletError::Storage(PostgresError::UnknownEntry));
        }
        if accepted {
            super::usage::append(&mut tx, &a.0, &r.0, [0, 0, 0])
                .await
                .map_err(storage)?;
        }
    }
    let result = sqlx::query(
        "INSERT INTO relay_pending_releases AS p (account,request,hold_token,verified_zero)
         SELECT $1,$2,$3,$4 WHERE NOT EXISTS (
             SELECT 1 FROM hold_settlement_contexts WHERE account=$1 AND request=$2 AND resolved_amount IS NOT NULL
             UNION ALL SELECT 1 FROM relay_pending_charges WHERE account=$1 AND request=$2)
         ON CONFLICT (account,request) DO UPDATE SET hold_token=p.hold_token
         WHERE p.hold_token=excluded.hold_token AND p.verified_zero=excluded.verified_zero")
        .bind(&a.0).bind(&r.0).bind(&h.0).bind(verified_zero).execute(&mut *tx).await.map_err(storage)?;
    if result.rows_affected() != 1 {
        return Err(WalletError::Storage(PostgresError::UnknownEntry));
    }
    tx.commit().await.map_err(storage)
}

pub(super) async fn stage(
    pool: &PgPool,
    key: &PendingKey,
    amount: Money,
    basis: &PricingBasis,
    counts: Option<[i64; 3]>,
) -> PRes<()> {
    if let Some(values) = counts {
        super::meter::capture(pool, key, amount, basis, values).await?;
    }
    stage_charge(pool, key, amount, basis, counts, None).await
}

pub(super) async fn stage_charge(
    pool: &PgPool,
    key: &PendingKey,
    amount: Money,
    basis: &PricingBasis,
    counts: Option<[i64; 3]>,
    supplier_trace: Option<&str>,
) -> PRes<()> {
    let tx = lock_open(pool, &key.0 .0, &key.1 .0, &key.2 .0).await?;
    stage_locked(tx, key, amount, basis, counts, supplier_trace).await
}

pub(super) async fn stage_local(
    pool: &PgPool,
    key: &PendingKey,
    amount: Money,
    basis: &PricingBasis,
    counts: [i64; 3],
) -> PRes<()> {
    let mut tx = lock_open(pool, &key.0 .0, &key.1 .0, &key.2 .0).await?;
    super::meter::capture_locked(&mut tx, key, amount, basis, counts, true).await?;
    stage_locked(tx, key, amount, basis, Some(counts), None).await
}

async fn stage_locked(
    mut tx: super::PgTx<'_>,
    key: &PendingKey,
    amount: Money,
    basis: &PricingBasis,
    counts: Option<[i64; 3]>,
    supplier_trace: Option<&str>,
) -> PRes<()> {
    let payload = encode(Some(amount), basis)?;
    let (a, r, h) = (&key.0 .0, &key.1 .0, &key.2 .0);
    if let Some(trace) = supplier_trace {
        super::completion::verified(&mut tx, key, trace, basis).await?;
    }
    let confirmed: bool = sqlx::query_scalar(
        "SELECT EXISTS(SELECT 1 FROM hold_settlement_contexts
         WHERE account=$1 AND request=$2 AND resolved_amount IS NOT NULL)",
    )
    .bind(a)
    .bind(r)
    .fetch_one(&mut *tx)
    .await
    .map_err(storage)?;
    if confirmed {
        sqlx::query("SELECT 1 WHERE NOT EXISTS (SELECT 1 FROM relay_meter_receipts WHERE account=$1 AND request=$2)")
            .bind(a).bind(r).fetch_one(&mut *tx).await.map_err(storage)?;
        return tx.commit().await.map_err(storage);
    }
    let inserted = sqlx::query(
        "INSERT INTO relay_pending_charges AS q (account,request,hold_token,payload)
         VALUES ($1,$2,$3,$4) ON CONFLICT (account,request) DO UPDATE SET payload=q.payload
         WHERE q.hold_token=excluded.hold_token AND q.payload=excluded.payload",
    )
    .bind(a)
    .bind(r)
    .bind(h)
    .bind(payload)
    .execute(&mut *tx)
    .await
    .map_err(storage)?;
    if inserted.rows_affected() != 1 {
        return Err(WalletError::Storage(PostgresError::UnknownEntry));
    }
    if let Some(values) = counts {
        super::usage::append(&mut tx, a, r, values)
            .await
            .map_err(storage)?;
    }
    let transferred = super::meter::transfer(&mut tx, key, amount, basis).await?;
    if transferred && supplier_trace.is_some() {
        return Err(WalletError::Storage(PostgresError::UnknownEntry));
    }
    if !transferred && supplier_trace.is_none() {
        super::completion::delivered(&mut tx, key, basis).await?;
    }
    tx.commit().await.map_err(storage)
}

pub(super) async fn transferred(pool: &PgPool, k: &PendingKey) -> Result<(), sqlx::Error> {
    sqlx::query(
        "DELETE FROM relay_pending_charges WHERE account=$1 AND request=$2 AND hold_token=$3",
    )
    .bind(&k.0 .0)
    .bind(&k.1 .0)
    .bind(&k.2 .0)
    .execute(pool)
    .await?;
    Ok(())
}

pub(super) async fn restore<C>(
    pool: &PgPool,
    wallet: &PostgresWallet<C>,
) -> Result<(), PostgresError> {
    loop {
        let row: Option<(String,String,String,String)> = sqlx::query_as(
            "SELECT account,request,hold_token,payload FROM relay_pending_charges ORDER BY account,request LIMIT 1")
            .fetch_optional(pool).await.map_err(|err| PostgresError::Database(Box::new(err)))?;
        let Some((account, request, token, payload)) = row else {
            return Ok(());
        };
        let key = (
            AccountId::new(account),
            RequestId::new(request),
            HoldId::new(token),
        );
        transfer(pool, wallet, &key, &payload).await?;
    }
}

async fn transfer<C>(
    pool: &PgPool,
    wallet: &PostgresWallet<C>,
    key: &PendingKey,
    payload: &str,
) -> Result<billing_postgres::HoldSettlementContext, PostgresError> {
    let (Some(amount), basis) = decode(payload)? else {
        return Err(PostgresError::UnknownEntry);
    };
    let saved = wallet
        .record_hold_settlement(&key.0, &key.1, &key.2, amount, &basis)
        .await
        .map_err(super::recovery_error)?;
    if saved.resolved_amount != Some(amount) || saved.basis != basis {
        return Err(PostgresError::UnknownEntry);
    }
    transferred(pool, key)
        .await
        .map_err(|err| PostgresError::Database(Box::new(err)))?;
    Ok(saved)
}

pub(crate) enum OpenStatus {
    Closed,
    Release,
    Charge(Money),
    Unreadable,
}

type Snapshot = (
    String,
    Option<String>,
    Option<String>,
    Option<i64>,
    Option<String>,
    Option<String>,
);

impl<C> super::FencedWallet<C> {
    pub(crate) async fn open_status(&self, item: &billing::model::PendingHold) -> PRes<OpenStatus> {
        let row:Option<Snapshot>=sqlx::query_as(
            "SELECT h.hold_token,r.hold_token,c.resolved_currency,c.resolved_amount,q.hold_token,q.payload
             FROM holds h LEFT JOIN relay_pending_releases r USING(account,request)
             LEFT JOIN hold_settlement_contexts c USING(account,request)
             LEFT JOIN relay_pending_charges q USING(account,request)
             WHERE h.account=$1 AND h.request=$2 AND h.state='open'"
        ).bind(&item.account.0).bind(&item.request.0).fetch_optional(&self.3).await.map_err(storage)?;
        let Some((token, release, currency, amount, charge, payload)) = row else {
            return Ok(OpenStatus::Closed);
        };
        let invalid = || WalletError::Storage(PostgresError::UnknownEntry);
        if token != item.hold.0
            || release.as_ref().is_some_and(|t| *t != token)
            || charge.as_ref().is_some_and(|t| *t != token)
        {
            return Err(WalletError::Rejected(BillingRejection::HoldMismatch));
        }
        let confirmed = match (currency.as_deref(), amount) {
            (Some("usd"), Some(value)) => Some(Money::new(
                Currency::Usd,
                value.try_into().map_err(|_| invalid())?,
            )),
            (None, None) => None,
            _ => return Err(invalid()),
        };
        let staged = match (charge, payload) {
            (Some(_), Some(raw)) => {
                let (amount, _) = decode(&raw).map_err(WalletError::Storage)?;
                let value = amount.ok_or_else(invalid)?;
                checked(value.minor_units)?;
                Some(value)
            }
            (None, None) => None,
            _ => return Err(invalid()),
        };
        if confirmed.zip(staged).is_some_and(|(a, b)| a != b) {
            return Err(invalid());
        }
        match (release, confirmed.or(staged)) {
            (Some(_), Some(_)) => Err(invalid()),
            (Some(_), None) => Ok(OpenStatus::Release),
            (None, Some(value)) => Ok(OpenStatus::Charge(value)),
            (None, None) => Ok(OpenStatus::Unreadable),
        }
    }

    pub(crate) async fn settlement_lock(&self) -> tokio::sync::MutexGuard<'_, ()> {
        self.1.lock().await
    }

    pub(crate) async fn recover_context(
        &self,
        account: &AccountId,
        request: &RequestId,
        hold: &HoldId,
    ) -> Result<Option<billing_postgres::HoldSettlementContext>, PostgresError> {
        let row: Option<(String, String)> = sqlx::query_as(
            "SELECT hold_token,payload FROM relay_pending_charges WHERE account=$1 AND request=$2",
        )
        .bind(&account.0)
        .bind(&request.0)
        .fetch_optional(&self.3)
        .await
        .map_err(|err| PostgresError::Database(Box::new(err)))?;
        let Some((token, payload)) = row else {
            let saved = self.0.hold_settlement_context(account, request).await?;
            if saved.is_some() {
                return Ok(saved);
            }
            let fallback: Option<String> = sqlx::query_scalar(
                "SELECT d.quote FROM relay_dispatches d JOIN relay_local_review_events e USING(account,request,trace)
                 WHERE d.account=$1 AND d.request=$2 AND d.hold_token=$3 AND d.unreadable AND e.action='pending_review'",
            ).bind(&account.0).bind(&request.0).bind(&hold.0).fetch_optional(&self.3).await
              .map_err(|err| PostgresError::Database(Box::new(err)))?;
            if let Some(raw) = fallback {
                let (None, basis) = decode(&raw)? else {
                    return Err(PostgresError::UnknownEntry);
                };
                self.0
                    .save_hold_basis(account, request, hold, &basis)
                    .await
                    .map_err(super::recovery_error)?;
                return self.0.hold_settlement_context(account, request).await;
            }
            return Ok(None);
        };
        if token != hold.0 {
            return Err(PostgresError::UnknownEntry);
        }
        let key = (account.clone(), request.clone(), hold.clone());
        transfer(&self.3, &self.0, &key, &payload).await.map(Some)
    }
}
