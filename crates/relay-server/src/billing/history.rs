//! 每次尝试独立留存原报价与响应状态。登记不代表供应商已接收，缺少响应也不能推断零费用。
use super::{receipt, PRes};
use sqlx::PgConnection;

pub(super) const SCHEMA: [&str; 22] = [
    crate::local::SCHEMA,
    crate::local::CUSTOMERS,
    "CREATE TABLE IF NOT EXISTS relay_attempt_epoch (
       singleton BOOLEAN PRIMARY KEY CHECK(singleton),
       first_ms BIGINT NOT NULL CHECK(first_ms>=0))",
    "INSERT INTO relay_attempt_epoch(singleton,first_ms)
       VALUES(TRUE,floor(extract(epoch FROM clock_timestamp())*1000)::bigint)
       ON CONFLICT(singleton) DO NOTHING",
    "CREATE TABLE IF NOT EXISTS relay_attempts (
       ordinal BIGINT GENERATED ALWAYS AS IDENTITY UNIQUE NOT NULL,
       trace UUID PRIMARY KEY, account TEXT NOT NULL, request TEXT NOT NULL,
       channel TEXT NOT NULL, upstream_model TEXT NOT NULL, quote TEXT NOT NULL,
       registered_ms BIGINT NOT NULL DEFAULT floor(extract(epoch FROM clock_timestamp())*1000)::bigint
         CHECK(registered_ms>=0),
       FOREIGN KEY(account,request) REFERENCES holds(account,request))",
    "ALTER TABLE relay_attempts ADD COLUMN IF NOT EXISTS local_binding JSONB",
    "CREATE INDEX IF NOT EXISTS relay_attempts_window ON relay_attempts(channel,registered_ms,trace)",
    "CREATE INDEX IF NOT EXISTS relay_attempts_request ON relay_attempts(account,request,ordinal)",
    "CREATE TABLE IF NOT EXISTS relay_attempt_responses (
       trace UUID PRIMARY KEY REFERENCES relay_attempts(trace),
       status SMALLINT NOT NULL CHECK(status BETWEEN 200 AND 599),
       local_rejection BOOLEAN NOT NULL CHECK(NOT local_rejection OR status>=300))",
    "ALTER TABLE relay_attempt_responses ADD COLUMN IF NOT EXISTS recorded_ms BIGINT CHECK(recorded_ms>=0)",
    "ALTER TABLE relay_attempt_responses ALTER COLUMN recorded_ms SET DEFAULT floor(extract(epoch FROM clock_timestamp())*1000)::bigint",
    "CREATE OR REPLACE FUNCTION relay_preserve_attempt() RETURNS trigger
        LANGUAGE plpgsql SET search_path FROM CURRENT AS $$
        BEGIN RAISE EXCEPTION 'dispatch history is append-only'; END; $$",
    "DROP TRIGGER IF EXISTS relay_keep_epoch ON relay_attempt_epoch",
    "CREATE TRIGGER relay_keep_epoch BEFORE UPDATE OR DELETE OR TRUNCATE ON relay_attempt_epoch
       FOR EACH STATEMENT EXECUTE FUNCTION relay_preserve_attempt()",
    "DROP TRIGGER IF EXISTS relay_keep_attempt ON relay_attempts",
    "CREATE TRIGGER relay_keep_attempt BEFORE UPDATE OR DELETE OR TRUNCATE ON relay_attempts
       FOR EACH STATEMENT EXECUTE FUNCTION relay_preserve_attempt()",
    "DROP TRIGGER IF EXISTS relay_keep_reply ON relay_attempt_responses",
    "CREATE TRIGGER relay_keep_reply BEFORE UPDATE OR DELETE OR TRUNCATE ON relay_attempt_responses
       FOR EACH STATEMENT EXECUTE FUNCTION relay_preserve_attempt()",
    "DROP TRIGGER IF EXISTS relay_lease_attempt ON relay_attempts",
    "CREATE CONSTRAINT TRIGGER relay_lease_attempt AFTER INSERT ON relay_attempts
        DEFERRABLE INITIALLY DEFERRED FOR EACH ROW EXECUTE FUNCTION relay_enforce_instance_lease()",
    "DROP TRIGGER IF EXISTS relay_lease_reply ON relay_attempt_responses",
    "CREATE CONSTRAINT TRIGGER relay_lease_reply AFTER INSERT ON relay_attempt_responses
        DEFERRABLE INITIALLY DEFERRED FOR EACH ROW EXECUTE FUNCTION relay_enforce_instance_lease()",
];

pub(super) async fn dispatched(
    conn: &mut PgConnection,
    trace: &str,
    model: &str,
    claim: Option<&str>,
    endpoint: &str,
) -> PRes<()> {
    sqlx::query_scalar::<_, bool>(
        "WITH grant_row AS (SELECT * FROM relay_local_grants WHERE model=$2 FOR SHARE)
         INSERT INTO relay_attempts(trace,account,request,channel,upstream_model,quote,local_binding)
         SELECT d.trace,d.account,d.request,d.channel,d.upstream_model,d.quote,g.binding
         FROM relay_dispatches d LEFT JOIN grant_row g ON TRUE
         WHERE d.trace=$1::text::uuid AND (
           (g.model IS NULL AND $3::text IS NULL) OR
           (NOT g.revoked AND g.expires_at > clock_timestamp() AND g.binding=$3::text::jsonb
           AND g.binding->>'channel'=d.channel AND g.binding->>'alias'=d.upstream_model
           AND g.binding->>'model'=$2 AND g.binding->>'endpoint'=$4
           AND EXISTS (SELECT FROM relay_local_customers k
               WHERE k.model=g.model AND k.account=d.account AND NOT k.revoked
                 AND k.expires_at>clock_timestamp() AND k.revision::text=(g.binding#>>'{identity,revision}')
               FOR SHARE OF k))) RETURNING TRUE",
    )
    .bind(trace)
    .bind(model)
    .bind(claim)
    .bind(endpoint)
    .fetch_one(conn)
    .await
    .map_err(receipt::storage)?;
    Ok(())
}

pub(super) async fn response(
    conn: &mut PgConnection,
    trace: &str,
    status: u16,
    local: bool,
) -> PRes<()> {
    sqlx::query_scalar::<_, bool>(
        "INSERT INTO relay_attempt_responses(trace,status,local_rejection)
         VALUES ($1::text::uuid,$2,$3) RETURNING TRUE",
    )
    .bind(trace)
    .bind(i32::from(status))
    .bind(local)
    .fetch_one(conn)
    .await
    .map_err(receipt::storage)?;
    Ok(())
}
