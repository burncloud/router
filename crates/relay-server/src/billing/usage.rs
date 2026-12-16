//! 每次已确认请求的互斥计量分项。仅与已结账条目按账户和请求联合查询。
use billing::model::TokenUsage;
use sqlx::PgConnection;

pub(super) const SCHEMA: [&str; 6] = [
    "CREATE TABLE IF NOT EXISTS relay_console_usage (
        account TEXT NOT NULL, request TEXT NOT NULL,
        input_tokens BIGINT NOT NULL CHECK(input_tokens >= 0),
        cached_input_tokens BIGINT NOT NULL CHECK(cached_input_tokens >= 0),
        output_tokens BIGINT NOT NULL CHECK(output_tokens >= 0),
        PRIMARY KEY(account,request), FOREIGN KEY(account,request) REFERENCES holds(account,request))",
    "DROP TRIGGER IF EXISTS relay_lease_usage ON relay_console_usage",
    "CREATE CONSTRAINT TRIGGER relay_lease_usage AFTER INSERT ON relay_console_usage
        DEFERRABLE INITIALLY DEFERRED FOR EACH ROW EXECUTE FUNCTION relay_enforce_instance_lease()",
    "CREATE OR REPLACE FUNCTION relay_preserve_usage() RETURNS trigger
        LANGUAGE plpgsql SET search_path FROM CURRENT AS $$
        BEGIN RAISE EXCEPTION 'meter readings are immutable'; END; $$",
    "DROP TRIGGER IF EXISTS relay_preserve_usage ON relay_console_usage",
    "CREATE TRIGGER relay_preserve_usage BEFORE UPDATE OR DELETE ON relay_console_usage
        FOR EACH ROW EXECUTE FUNCTION relay_preserve_usage()",
];

pub(crate) fn counts(tokens: TokenUsage) -> Option<[i64; 3]> {
    Some([
        tokens.input_tokens.try_into().ok()?,
        tokens.cached_input_tokens.try_into().ok()?,
        tokens.output_tokens.try_into().ok()?,
    ])
}

pub(super) async fn append(
    conn: &mut PgConnection,
    account: &str,
    request: &str,
    [input, cached, output]: [i64; 3],
) -> Result<(), sqlx::Error> {
    let inserted = sqlx::query(
        "INSERT INTO relay_console_usage (account,request,input_tokens,cached_input_tokens,output_tokens)
         VALUES ($1,$2,$3,$4,$5) ON CONFLICT (account,request) DO NOTHING",
    )
    .bind(account)
    .bind(request)
    .bind(input)
    .bind(cached)
    .bind(output)
    .execute(&mut *conn)
    .await?;
    if inserted.rows_affected() == 0 {
        sqlx::query(
            "SELECT 1 FROM relay_console_usage WHERE account=$1 AND request=$2
             AND input_tokens=$3 AND cached_input_tokens=$4 AND output_tokens=$5",
        )
        .bind(account)
        .bind(request)
        .bind(input)
        .bind(cached)
        .bind(output)
        .fetch_one(conn)
        .await?;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::{append, counts, TokenUsage, SCHEMA};
    use sqlx::{Connection, PgConnection};

    #[test]
    fn counts_keep_zeroes_and_never_wrap_or_saturate() {
        let valid = TokenUsage {
            input_tokens: 0,
            cached_input_tokens: 3,
            output_tokens: i64::MAX.unsigned_abs(),
        };
        assert_eq!(counts(valid), Some([0, 3, i64::MAX]));
        for tokens in [
            TokenUsage {
                input_tokens: u64::MAX,
                ..valid
            },
            TokenUsage {
                cached_input_tokens: u64::MAX,
                ..valid
            },
            TokenUsage {
                output_tokens: valid.output_tokens + 1,
                ..valid
            },
        ] {
            assert!(counts(tokens).is_none());
        }
    }

    #[tokio::test]
    async fn readings_are_idempotent_and_scoped_to_each_hold() -> Result<(), sqlx::Error> {
        let Some(url) = std::env::var("DATABASE_URL").ok().filter(|u| !u.is_empty()) else {
            assert!(
                std::env::var_os("CI").is_none(),
                "DATABASE_URL is required in CI"
            );
            return Ok(());
        };
        let mut conn = PgConnection::connect(&url).await?;
        sqlx::query(
            "CREATE TEMP TABLE holds (account TEXT,request TEXT,PRIMARY KEY(account,request))",
        )
        .execute(&mut conn)
        .await?;
        sqlx::query(
            "INSERT INTO holds VALUES('alice','shared'),('bob','shared'),('alice','other')",
        )
        .execute(&mut conn)
        .await?;
        let ddl = SCHEMA[0].replace("CREATE TABLE IF NOT EXISTS", "CREATE TEMP TABLE");
        sqlx::query(sqlx::AssertSqlSafe(ddl))
            .execute(&mut conn)
            .await?;
        append(&mut conn, "alice", "shared", [0, 3, 4]).await?;
        append(&mut conn, "alice", "shared", [0, 3, 4]).await?;
        append(&mut conn, "bob", "shared", [5, 6, 7]).await?;
        for values in [[1, 3, 4], [0, 1, 4], [0, 3, 1]] {
            assert!(append(&mut conn, "alice", "shared", values).await.is_err());
        }
        for values in [[-1, 3, 4], [0, -1, 4], [0, 3, -1]] {
            assert!(append(&mut conn, "alice", "other", values).await.is_err());
        }
        assert!(append(&mut conn, "bob", "other", [1, 2, 3]).await.is_err());
        let mut tx = conn.begin().await?;
        append(&mut tx, "alice", "other", [1, 2, 3]).await?;
        tx.rollback().await?;
        let rows: Vec<(String, i64, i64, i64)> = sqlx::query_as(
            "SELECT account,input_tokens,cached_input_tokens,output_tokens
             FROM relay_console_usage ORDER BY account",
        )
        .fetch_all(&mut conn)
        .await?;
        assert_eq!(
            rows,
            [("alice".to_owned(), 0, 3, 4), ("bob".to_owned(), 5, 6, 7)]
        );
        conn.close().await
    }
}
