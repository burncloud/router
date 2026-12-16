//! 回查已换渠或钱包流程已结束的派发。不写钱包，不把供应商费用转为客户费用。
//! 每次查询在事务外执行。返回后复查派发标识与原端点。
//! 周期扫描跳过刚查过的记录，避免接管后的第一个定时器立即重复回查。
use super::{database, Binding, Error, PostgresError};
use crate::billing::{supplier, ActiveHolds, FencedWallet};
use channel_registry::capacity::{Control, Request};
use futures_util::{stream, StreamExt as _};
use kernel::model::{AccountId, ChannelId, RequestId};
use sha2::{Digest as _, Sha256};
use sqlx::Row;

pub(in crate::billing) const SCHEMA: [&str; 4] = [
    "CREATE TABLE IF NOT EXISTS relay_capacity_lookups (
        trace UUID PRIMARY KEY,account TEXT NOT NULL, request TEXT NOT NULL, hold_token TEXT NOT NULL,
        channel TEXT NOT NULL, upstream_model TEXT NOT NULL, endpoint_hash BYTEA NOT NULL,
        last_check TIMESTAMPTZ, FOREIGN KEY(account,request) REFERENCES holds(account,request))",
    "CREATE INDEX IF NOT EXISTS relay_capacity_lookup_order ON relay_capacity_lookups(last_check NULLS FIRST,trace)",
    "DROP TRIGGER IF EXISTS relay_lease_capacity_lookup ON relay_capacity_lookups",
    "CREATE CONSTRAINT TRIGGER relay_lease_capacity_lookup AFTER INSERT OR UPDATE OR DELETE
        ON relay_capacity_lookups DEFERRABLE INITIALLY DEFERRED FOR EACH ROW
        EXECUTE FUNCTION relay_enforce_instance_lease()",
];

impl Binding {
    pub(crate) async fn start(
        &self,
        control: &Control,
        id: &Request,
        lookup: bool,
    ) -> Result<(), Error> {
        let mut tx = self.pool.begin().await?;
        control
            .start_bound_in(&mut tx, id, &self.trace, &self.hold)
            .await?;
        if lookup {
            self.retain_lookup(&mut tx).await?;
        }
        tx.commit().await?;
        Ok(())
    }

    async fn retain_lookup(&self, conn: &mut sqlx::PgConnection) -> Result<(), Error> {
        let result = sqlx::query(
            "INSERT INTO relay_capacity_lookups(trace,account,request,hold_token,channel,upstream_model,endpoint_hash)
             SELECT trace,account,request,hold_token,channel,upstream_model,endpoint_hash
             FROM relay_dispatches WHERE trace=$1::text::uuid AND hold_token=$2
             AND capacity_bound AND lookup_required AND NOT accepted AND rejected_status IS NULL")
            .bind(&self.trace).bind(&self.hold).execute(conn).await?;
        if result.rows_affected() != 1 {
            return Err(Error::Conflict);
        }
        Ok(())
    }
}

struct Check {
    trace: String,
    account: AccountId,
    request: RequestId,
    hold: String,
    channel: ChannelId,
    model: String,
    hash: Vec<u8>,
    accepted: bool,
}

impl Check {
    async fn final_receipt(&self, source: &supplier::Source) -> bool {
        let client = &source.upstream;
        let Some(url) = client.channel_url(&self.channel) else {
            return false;
        };
        if !client.usage_enabled(&self.channel)
            || Sha256::digest(url.as_str().as_bytes()).as_slice() != self.hash
        {
            return false;
        }
        let Ok(data) = client.usage_record(&self.channel, &self.trace).await else {
            return false;
        };
        let parsed =
            |accepted| supplier::parse(&data, &self.trace, &self.channel.0, &self.model, accepted);
        match parsed(true) {
            Ok(Some(tokens)) => crate::billing::usage::counts(tokens).is_some(),
            _ => !self.accepted && matches!(parsed(false), Ok(Some(_))),
        }
    }
}

fn decode(row: &sqlx::postgres::PgRow) -> Result<Check, sqlx::Error> {
    Ok(Check {
        trace: row.try_get(0)?,
        account: AccountId::new(row.try_get(1)?),
        request: RequestId::new(row.try_get(2)?),
        hold: row.try_get(3)?,
        channel: ChannelId::new(row.try_get(4)?),
        model: row.try_get(5)?,
        hash: row.try_get(6)?,
        accepted: row.try_get(7)?,
    })
}

pub(in crate::billing) async fn collect<C>(
    wallet: &FencedWallet<C>,
    active: &ActiveHolds,
    startup: bool,
) -> Result<(), PostgresError> {
    let Some(source) = wallet.4.as_deref() else {
        return Ok(());
    };
    let rows = sqlx::query(
        "SELECT l.trace::text,l.account,l.request,l.hold_token,l.channel,l.upstream_model,l.endpoint_hash,
                COALESCE(d.accepted OR d.unreadable,FALSE)
         FROM relay_capacity_lookups l JOIN holds h USING(account,request,hold_token)
         LEFT JOIN relay_dispatches d ON d.trace=l.trace
         WHERE (h.state<>'open' OR d.trace IS NULL)
           AND NOT EXISTS(SELECT 1 FROM relay_capacity_returns c WHERE c.trace=l.trace)
           AND ($2 OR l.last_check IS NULL OR l.last_check < clock_timestamp() - interval '1 minute')
         ORDER BY l.last_check NULLS FIRST,l.trace LIMIT $1")
        .bind(if startup {4_i64} else {32_i64}).bind(startup).fetch_all(&wallet.3).await.map_err(database)?;
    let work = rows
        .iter()
        .map(decode)
        .collect::<Result<Vec<_>, _>>()
        .map_err(database)?;
    let checks = stream::iter(
        work.into_iter()
            .filter(|item| !active.contains(&item.account, &item.request)),
    )
    .map(|item| async move {
        let valid = item.final_receipt(source).await;
        (item, valid)
    })
    .buffer_unordered(4);
    futures_util::pin_mut!(checks);
    while let Some((item, valid)) = checks.next().await {
        if valid {
            sqlx::query(
                "INSERT INTO relay_capacity_returns(trace,account,request,hold_token,channel,used)
                 SELECT l.trace,l.account,l.request,l.hold_token,l.channel,1
                 FROM relay_capacity_lookups l JOIN holds h USING(account,request,hold_token)
                 LEFT JOIN relay_dispatches d ON d.trace=l.trace
                 WHERE l.trace=$1::text::uuid AND l.account=$2 AND l.request=$3 AND l.hold_token=$4
                 AND l.channel=$5 AND l.upstream_model=$6 AND l.endpoint_hash=$7
                 AND COALESCE(d.accepted OR d.unreadable,FALSE)=$8
                 AND (h.state<>'open' OR d.trace IS NULL) ON CONFLICT(trace) DO NOTHING",
            )
            .bind(item.trace)
            .bind(item.account.0)
            .bind(item.request.0)
            .bind(item.hold)
            .bind(item.channel.0)
            .bind(item.model)
            .bind(item.hash)
            .bind(item.accepted)
            .execute(&wallet.3)
            .await
            .map_err(database)?;
        } else {
            sqlx::query("UPDATE relay_capacity_lookups SET last_check=clock_timestamp() WHERE trace=$1::text::uuid")
                .bind(item.trace).execute(&wallet.3).await.map_err(database)?;
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::{Binding, Error};

    #[tokio::test]
    async fn retaining_a_lookup_requires_exactly_one_matching_dispatch() {
        let url = std::env::var("DATABASE_URL").unwrap();
        let pool = sqlx::PgPool::connect(&url).await.unwrap();
        let mut tx = pool.begin().await.unwrap();
        sqlx::raw_sql(
            "CREATE TEMP TABLE relay_dispatches ON COMMIT DROP AS
             SELECT '00000000-0000-0000-0000-000000000041'::uuid AS trace,
                 'acct'::text AS account, 'req'::text AS request, 'held'::text AS hold_token,
                 'ch'::text AS channel, 'model'::text AS upstream_model, 'hash'::bytea AS endpoint_hash,
                 TRUE AS capacity_bound, TRUE AS lookup_required, FALSE AS accepted, NULL::int AS rejected_status;
             CREATE TEMP TABLE relay_capacity_lookups ON COMMIT DROP AS
             SELECT trace,account,request,hold_token,channel,upstream_model,endpoint_hash
             FROM relay_dispatches WITH NO DATA;",
        )
        .execute(&mut *tx).await.unwrap();
        let mut binding = Binding {
            trace: "00000000-0000-0000-0000-000000000041".into(),
            hold: "unrelated".into(),
            pool: pool.clone(),
        };
        assert!(matches!(
            binding.retain_lookup(&mut tx).await,
            Err(Error::Conflict)
        ));
        binding.hold = "held".into();
        binding.retain_lookup(&mut tx).await.unwrap();
        let rows: Vec<(String, String, String)> =
            sqlx::query_as("SELECT trace::text,request,hold_token FROM relay_capacity_lookups")
                .fetch_all(&mut *tx)
                .await
                .unwrap();
        assert_eq!(rows, [(binding.trace, "req".into(), binding.hold)]);
        tx.rollback().await.unwrap();
    }
}
