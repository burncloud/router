//! A proposal alone is never a receipt and cannot cause a charge on recovery.
//! Keep it tied to this dispatch, even after normal handoff deletes the receipt.
//! 在发送终帧和生成账务回执之前，单独提交已确认的读数。
//! 只保留尚未移交的数据。读取原始派发凭证，禁止从当前价格或冻结额猜测用量。
use super::{
    completion, receipt, Currency, Money, PRes, PendingKey, PostgresError, PricingBasis,
    WalletError,
};
use billing::{
    model::{HoldId, TokenUsage},
    ports::Pricing,
};
use billing_domain::{ModelPrice, NanosPerMillionTokens};
use kernel::model::{AccountId, RequestId};
use sqlx::{PgConnection, PgPool};

pub(super) const SCHEMA: [&str; 19] = [
    "CREATE TABLE IF NOT EXISTS relay_bpe_estimates (
        trace UUID PRIMARY KEY REFERENCES relay_attempt_responses(trace),
        encoding TEXT NOT NULL CHECK(encoding='o200k_base'),
        input_tokens BIGINT NOT NULL CHECK(input_tokens>=0),
        output_tokens BIGINT NOT NULL CHECK(output_tokens>0))",
    "DROP TRIGGER IF EXISTS relay_keep_estimate ON relay_bpe_estimates",
    "CREATE TRIGGER relay_keep_estimate BEFORE UPDATE OR DELETE OR TRUNCATE ON relay_bpe_estimates
        FOR EACH STATEMENT EXECUTE FUNCTION relay_preserve_attempt()",
    "DROP TRIGGER IF EXISTS relay_lease_estimate ON relay_bpe_estimates",
    "CREATE CONSTRAINT TRIGGER relay_lease_estimate AFTER INSERT ON relay_bpe_estimates
        DEFERRABLE INITIALLY DEFERRED FOR EACH ROW EXECUTE FUNCTION relay_enforce_instance_lease()",
    "CREATE TABLE IF NOT EXISTS relay_meter_receipts (
        account TEXT NOT NULL, request TEXT NOT NULL, hold_token TEXT NOT NULL,
        trace UUID UNIQUE NOT NULL REFERENCES relay_attempt_responses(trace),
        payload TEXT NOT NULL, completed BOOLEAN NOT NULL,
        input_tokens BIGINT NOT NULL CHECK(input_tokens >= 0),
        cached_input_tokens BIGINT NOT NULL CHECK(cached_input_tokens >= 0),
        output_tokens BIGINT NOT NULL CHECK(output_tokens >= 0),
        PRIMARY KEY(account,request), FOREIGN KEY(account,request) REFERENCES holds(account,request))",
    "CREATE OR REPLACE FUNCTION relay_guard_meter() RETURNS trigger
        LANGUAGE plpgsql SET search_path FROM CURRENT AS $$
        BEGIN
            IF TG_OP='DELETE' THEN
                IF EXISTS (SELECT 1 FROM relay_pending_charges p JOIN relay_console_usage u USING(account,request)
                    WHERE p.account=OLD.account AND p.request=OLD.request AND p.hold_token=OLD.hold_token
                    AND p.payload=OLD.payload AND u.input_tokens=OLD.input_tokens
                    AND u.cached_input_tokens=OLD.cached_input_tokens AND u.output_tokens=OLD.output_tokens)
                THEN RETURN OLD; END IF;
            ELSIF NOT EXISTS(SELECT 1 FROM relay_meter_receipts m WHERE m.account=NEW.account AND m.request=NEW.request)
            THEN RETURN NEW; END IF;
            RAISE EXCEPTION 'meter receipt not transferred';
        END; $$",
    "DROP TRIGGER IF EXISTS relay_lease_meter ON relay_meter_receipts",
    "CREATE CONSTRAINT TRIGGER relay_lease_meter AFTER INSERT OR DELETE ON relay_meter_receipts
        DEFERRABLE INITIALLY DEFERRED FOR EACH ROW EXECUTE FUNCTION relay_enforce_instance_lease()",
    "DROP TRIGGER IF EXISTS relay_keep_meter ON relay_meter_receipts",
    "CREATE TRIGGER relay_keep_meter BEFORE UPDATE OR TRUNCATE ON relay_meter_receipts
        FOR EACH STATEMENT EXECUTE FUNCTION relay_preserve_attempt()",
    "DROP TRIGGER IF EXISTS relay_transfer_meter ON relay_meter_receipts",
    "CREATE TRIGGER relay_transfer_meter BEFORE DELETE ON relay_meter_receipts
        FOR EACH ROW EXECUTE FUNCTION relay_guard_meter()",
    "DROP TRIGGER IF EXISTS relay_keep_meter_hold ON holds",
    "CREATE TRIGGER relay_keep_meter_hold BEFORE UPDATE OF state ON holds
        FOR EACH ROW WHEN (OLD.state='open' AND NEW.state<>'open') EXECUTE FUNCTION relay_guard_meter()",
    "DROP TRIGGER IF EXISTS relay_keep_meter_context ON hold_settlement_contexts",
    "CREATE TRIGGER relay_keep_meter_context BEFORE INSERT OR UPDATE ON hold_settlement_contexts
        FOR EACH ROW WHEN (NEW.resolved_amount IS NOT NULL) EXECUTE FUNCTION relay_guard_meter()",
    "DROP TRIGGER IF EXISTS relay_keep_meter_release ON relay_pending_releases",
    "CREATE TRIGGER relay_keep_meter_release BEFORE INSERT OR UPDATE ON relay_pending_releases
        FOR EACH ROW EXECUTE FUNCTION relay_guard_meter()",
];

impl<C: kernel::ports::Clock + Send + Sync> super::PersistingWallet<C> {
    pub(crate) async fn record_estimate(
        &self,
        account: &AccountId,
        request: &RequestId,
        hold: &HoldId,
        basis: &PricingBasis,
        tokens: TokenUsage,
    ) -> PRes<()> {
        self.check()?;
        let [input, 0, output] = super::usage_counts(tokens).ok_or_else(invalid)? else {
            return Err(invalid());
        };
        let pool = self.receipts.as_ref().ok_or_else(invalid)?;
        let mut tx = receipt::lock_open(pool, &account.0, &request.0, &hold.0).await?;
        sqlx::query(
            "INSERT INTO relay_bpe_estimates (trace,encoding,input_tokens,output_tokens)
            SELECT d.trace,'o200k_base',$5,$6 FROM relay_dispatches d
              JOIN relay_attempt_responses s USING(trace)
            WHERE d.account=$1 AND d.request=$2 AND d.hold_token=$3 AND d.quote=$4
              AND d.accepted AND NOT d.unreadable AND NOT d.rejection_final
              AND s.status BETWEEN 200 AND 299 AND NOT s.local_rejection
            RETURNING TRUE",
        )
        .bind(&account.0)
        .bind(&request.0)
        .bind(&hold.0)
        .bind(receipt::encode(None, basis)?)
        .bind(input)
        .bind(output)
        .fetch_one(&mut *tx)
        .await
        .map_err(receipt::storage)?;
        tx.commit().await.map_err(receipt::storage)
    }
}

fn invalid() -> WalletError<PostgresError> {
    WalletError::Storage(PostgresError::UnknownEntry)
}

fn verify_amount(basis: &PricingBasis, counts: [i64; 3], amount: Money, held: i64) -> PRes<()> {
    let rates = basis.selling;
    let [input, cached, output] = [rates.input, rates.cached_input, rates.output]
        .map(|v| NanosPerMillionTokens::new(v.minor_units));
    let price = ModelPrice::new(Currency::Usd, input, cached, output).map_err(|_| invalid())?;
    let [input_tokens, cached_input_tokens, output_tokens] = counts.map(i64::unsigned_abs);
    let actual = price.price(&TokenUsage {
        input_tokens,
        cached_input_tokens,
        output_tokens,
    });
    let charged = actual
        .ok()
        .and_then(|v| i64::try_from(v.minor_units).ok())
        .unwrap_or(held);
    if counts.iter().any(|v| *v < 0)
        || amount.currency != Currency::Usd
        || i64::try_from(amount.minor_units).ok() != Some(charged)
    {
        return Err(invalid());
    }
    Ok(())
}

pub(super) async fn capture(
    pool: &PgPool,
    key: &PendingKey,
    amount: Money,
    basis: &PricingBasis,
    [input, cached, output]: [i64; 3],
) -> PRes<()> {
    let (a, r, h) = (&key.0 .0, &key.1 .0, &key.2 .0);
    let mut tx = receipt::lock_open(pool, a, r, h).await?;
    let completed = crate::chat::completed_trace(&key.0, &key.1, &key.2, &basis.channel);
    let (trace,held,prior):(String,i64,bool) = sqlx::query_as(
        "SELECT d.trace::text,h.amount,
             EXISTS (SELECT 1 FROM relay_pending_charges WHERE account=$1 AND request=$2)
             OR EXISTS (SELECT 1 FROM hold_settlement_contexts WHERE account=$1 AND request=$2
                            AND resolved_amount IS NOT NULL)
           FROM holds h JOIN relay_dispatches d USING(account,request,hold_token)
           JOIN relay_attempts a USING(trace,account,request,channel,quote)
           JOIN relay_attempt_responses s USING(trace)
          WHERE d.account=$1 AND d.request=$2 AND d.hold_token=$3 AND d.accepted AND NOT d.unreadable
            AND h.currency='usd' AND h.state='open' AND d.rejected_status IS NULL AND NOT d.rejection_final
            AND d.quote=$4 AND d.channel=$5 AND s.status BETWEEN 200 AND 299 AND NOT s.local_rejection
            AND ($6::text IS NULL OR d.trace::text=$6)
            AND NOT EXISTS (SELECT 1 FROM relay_pending_releases WHERE account=$1 AND request=$2)
          FOR UPDATE OF d")
        .bind(a).bind(r).bind(h).bind(receipt::encode(None,basis)?).bind(&basis.channel.0)
        .bind(&completed).fetch_optional(&mut *tx).await.map_err(receipt::storage)?.ok_or_else(invalid)?;
    verify_amount(basis, [input, cached, output], amount, held)?;
    if prior {
        sqlx::query(
            "SELECT 1 FROM relay_console_usage WHERE account=$1 AND request=$2
                     AND input_tokens=$3 AND cached_input_tokens=$4 AND output_tokens=$5",
        )
        .bind(a)
        .bind(r)
        .bind(input)
        .bind(cached)
        .bind(output)
        .fetch_one(&mut *tx)
        .await
        .map_err(receipt::storage)?;
    } else {
        sqlx::query(
            "INSERT INTO relay_meter_receipts (account,request,hold_token,trace,payload,completed,
                input_tokens,cached_input_tokens,output_tokens)
             VALUES ($1,$2,$3,$4::text::uuid,$5,$6,$7,$8,$9)
             ON CONFLICT(account,request) DO NOTHING",
        )
        .bind(a)
        .bind(r)
        .bind(h)
        .bind(&trace)
        .bind(receipt::encode(Some(amount), basis)?)
        .bind(completed.is_some())
        .bind(input)
        .bind(cached)
        .bind(output)
        .execute(&mut *tx)
        .await
        .map_err(receipt::storage)?;
    }
    tx.commit().await.map_err(receipt::storage)
}

type Pending = (String, bool, i64, i64, i64);

pub(super) async fn transfer(
    tx: &mut PgConnection,
    key: &PendingKey,
    amount: Money,
    basis: &PricingBasis,
) -> PRes<bool> {
    let (a, r, h) = (&key.0 .0, &key.1 .0, &key.2 .0);
    let reading: Option<Pending> = sqlx::query_as(
        "DELETE FROM relay_meter_receipts WHERE account=$1 AND request=$2
         RETURNING trace::text,completed,input_tokens,cached_input_tokens,output_tokens",
    )
    .bind(a)
    .bind(r)
    .fetch_optional(&mut *tx)
    .await
    .map_err(receipt::storage)?;
    let Some((trace, complete, input, cached, output)) = reading else {
        return Ok(false);
    };
    let held: i64 = sqlx::query_scalar(
        "SELECT h.amount FROM holds h JOIN relay_dispatches d USING(account,request,hold_token)
           JOIN relay_attempts a USING(trace,account,request,channel,quote)
           JOIN relay_attempt_responses s USING(trace)
         WHERE d.trace::text=$1 AND d.account=$2 AND d.request=$3 AND d.hold_token=$4
           AND d.quote=$5 AND d.channel=$6 AND d.accepted AND NOT d.unreadable
           AND d.rejected_status IS NULL AND NOT d.rejection_final AND s.status BETWEEN 200 AND 299
           AND NOT s.local_rejection AND h.currency='usd' AND h.state='open' FOR UPDATE OF d",
    )
    .bind(&trace)
    .bind(a)
    .bind(r)
    .bind(h)
    .bind(receipt::encode(None, basis)?)
    .bind(&basis.channel.0)
    .fetch_one(&mut *tx)
    .await
    .map_err(receipt::storage)?;
    verify_amount(basis, [input, cached, output], amount, held)?;
    if complete {
        completion::confirm(tx, key, &trace, basis, false).await?;
    }
    Ok(true)
}

type Row = (String, String, String, String, i64, i64, i64);

pub(super) async fn restore(pool: &PgPool) -> Result<(), PostgresError> {
    loop {
        let row:Option<Row>=sqlx::query_as(
            "SELECT account,request,hold_token,payload,input_tokens,cached_input_tokens,output_tokens
               FROM relay_meter_receipts ORDER BY account,request LIMIT 1")
            .fetch_optional(pool).await.map_err(|e| PostgresError::Database(Box::new(e)))?;
        let Some((a, r, h, payload, input, cached, output)) = row else {
            return Ok(());
        };
        let (Some(amount), basis) = receipt::decode(&payload)? else {
            return Err(PostgresError::UnknownEntry);
        };
        let key = (AccountId(a), RequestId(r), HoldId(h));
        receipt::stage(pool, &key, amount, &basis, Some([input, cached, output]))
            .await
            .map_err(|e| match e {
                WalletError::Storage(e) => e,
                WalletError::Rejected(_) => PostgresError::UnknownEntry,
            })?;
    }
}

#[test]
fn recomputed_amount_requires_nonnegative_counts_and_matching_currency() {
    use billing::model::{SellingPriceVersionId, TokenPrices};
    use kernel::model::{ChannelId, CustomerType, ModelId, UnixMillis};
    let usd = |minor_units| Money {
        currency: Currency::Usd,
        minor_units,
    };
    let rates = TokenPrices {
        input: usd(2_000_000),
        cached_input: usd(1_000_000),
        output: usd(10_000_000),
    };
    let b = PricingBasis {
        channel: ChannelId("c".into()),
        model: ModelId("m".into()),
        price: SellingPriceVersionId("v".into()),
        customer: CustomerType::Stable,
        at: UnixMillis(1),
        cost: rates,
        selling: rates,
    };
    let check = |counts, amount| verify_amount(&b, counts, amount, 200);
    let counts = [10, 3, 7];
    check(counts, usd(93)).unwrap();
    check([10, 0, 7], usd(90)).unwrap();
    for altered in [[-10, 3, 7], [10, -3, 7], [10, 3, -7]] {
        assert!(check(altered, usd(93)).is_err());
    }
    assert!(check(counts, usd(94)).is_err());
    assert!(check(
        counts,
        Money {
            currency: Currency::Cny,
            minor_units: 93
        }
    )
    .is_err());
}
