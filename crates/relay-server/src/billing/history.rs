//! 每次尝试独立留存原报价与响应状态。登记不代表供应商已接收，缺少响应也不能推断零费用。
use super::{receipt, PRes};
use sqlx::PgConnection;

pub(super) const SCHEMA: [&str; 23] = [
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
    "ALTER TABLE relay_attempts ADD COLUMN IF NOT EXISTS local_probe UUID",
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
    max_output: Option<i64>,
) -> PRes<()> {
    sqlx::query_scalar::<_, bool>(
        "WITH grant_row AS (SELECT * FROM relay_local_grants WHERE model=$2 FOR SHARE)
         INSERT INTO relay_attempts(trace,account,request,channel,upstream_model,quote,local_binding,local_probe)
         SELECT d.trace,d.account,d.request,d.channel,d.upstream_model,d.quote,g.binding,g.probe_id
         FROM relay_dispatches d LEFT JOIN grant_row g ON TRUE
         WHERE d.trace=$1::text::uuid AND (
           (g.model IS NULL AND $3::text IS NULL) OR
           (NOT g.revoked AND g.expires_at > clock_timestamp() AND g.binding=$3::text::jsonb
           AND g.heartbeat_at>clock_timestamp()-interval '30 seconds'
           AND EXISTS (SELECT FROM relay_local_ready h WHERE h.model=g.model AND h.binding=g.binding AND h.probe_id=g.probe_id)
           AND EXISTS (SELECT FROM relay_prepaid_admissions a WHERE a.account=d.account
                   AND a.request=d.request AND a.hold_token=d.hold_token AND a.max_output >= $5)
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
    .bind(max_output)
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
    .fetch_one(&mut *conn)
    .await
    .map_err(receipt::storage)?;
    if !local && matches!(status, 429 | 500..=599) {
        let reason = if status == 429 {
            "rate_limit"
        } else {
            "upstream_5xx"
        };
        sqlx::query(crate::local::ISOLATE)
            .bind(trace)
            .bind(reason)
            .execute(conn)
            .await
            .map_err(receipt::storage)?;
    }
    Ok(())
}

impl<C> super::FencedWallet<C> {
    /// Publish only the current lease holder's configured bindings.
    ///
    /// # Errors
    /// Database failures prevent startup.
    pub async fn register_local(&self, routes: &crate::LocalRoutes) -> Result<(), sqlx::Error> {
        sqlx::query(
            "UPDATE relay_local_grants g
             SET registered_hash=sha256(convert_to((($1::text::jsonb->>g.model)::jsonb)::text,'UTF8')),
                 registered_by=i.app_name
             FROM relay_instance_lease i WHERE i.expires_at>clock_timestamp()
               AND i.app_name=current_setting('application_name')",
        )
        .bind(routes.json())
        .execute(&self.3)
        .await?;
        Ok(())
    }
}

impl<C> super::PersistingWallet<C> {
    /// Persist a timeout event even when no customer requests arrive.
    ///
    /// # Errors
    /// Returns the storage error if the sweep cannot commit.
    pub async fn expire_local(&self) -> Result<(), sqlx::Error> {
        if let Some(pool) = &self.receipts {
            sqlx::query(
                "UPDATE relay_local_grants SET probe_id=NULL
                 WHERE probe_id IS NOT NULL AND heartbeat_at<=clock_timestamp()-interval '30 seconds'",
            )
            .execute(pool)
            .await?;
        }
        Ok(())
    }
}

impl super::Binding {
    pub(crate) async fn connection_fault(&self, error: &relay_http::UpstreamError) {
        use relay_http::UpstreamError::{Connect, FirstByteTimeout, ResponseHead};
        if matches!(error, Connect(_) | ResponseHead(_) | FirstByteTimeout)
            && sqlx::query(crate::local::ISOLATE)
                .bind(&self.trace)
                .bind("connection")
                .execute(&self.pool)
                .await
                .is_err()
        {
            eprintln!("local connection alert failed");
        }
    }
}
