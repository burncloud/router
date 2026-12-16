use super::{check, Bill, Error, MAX_ROWS};
use sqlx::{Connection, PgConnection};

async fn seed(db: &mut PgConnection) {
    for sql in [
        "CREATE TEMP TABLE relay_attempt_epoch AS SELECT true AS singleton, 1::bigint AS first_ms",
        r#"CREATE TEMP TABLE relay_attempts AS
           SELECT md5(n::text)::uuid AS trace, 'a'::text AS account, n::text AS request,
                  'p'::text AS channel, 'm'::text AS upstream_model,
                  '{"channel":"p","cost":[1,0,2],"selling":[2,0,4]}'::text AS quote,
                  1::bigint AS ordinal, n::bigint AS registered_ms
           FROM generate_series(1,4097) AS g(n)"#,
        "CREATE INDEX ON relay_attempts(account,request,ordinal DESC)",
        "CREATE TEMP TABLE relay_attempt_responses AS
           SELECT trace,429::smallint AS status,false AS local_rejection FROM relay_attempts",
        "CREATE TEMP TABLE relay_dispatches AS
           SELECT *,request AS hold_token,false AS accepted,false AS unreadable,
                  429::smallint AS rejected_status FROM relay_attempts",
        "CREATE TEMP TABLE holds AS
           SELECT account,request,'usd'::text AS currency,0::bigint AS amount,request AS hold_key,
                  'released'::text AS state,registered_ms AS created_at,request AS hold_token
           FROM relay_attempts",
        "CREATE TEMP TABLE balances AS
           SELECT 'a'::text AS account,'usd'::text AS currency,0::bigint AS available,
                  0::bigint AS held,0::bigint AS deposited",
        "CREATE TEMP TABLE credits(account text,currency text,credit_id text,amount bigint,at bigint)",
        "CREATE TEMP TABLE entries(id bigint,account_kind text,account_id text,direction text,
           reference_kind text,reference text,currency text,entry_key text,amount bigint,at bigint,basis_id bigint)",
        "CREATE TEMP TABLE hold_settlement_contexts(account text,request text,basis_id bigint,
           resolved_currency text,resolved_amount bigint)",
        "CREATE TEMP TABLE relay_console_usage(account text,request text,input_tokens bigint,
           cached_input_tokens bigint,output_tokens bigint)",
        "CREATE TEMP TABLE settlement_bases(id bigint,channel text,model text,customer text,at bigint,
           price_version text,cost_input bigint,cost_cached_input bigint,cost_output bigint,
           cost_input_currency text,cost_cached_input_currency text,cost_output_currency text,
           selling_input bigint,selling_cached_input bigint,selling_output bigint,
           selling_input_currency text,selling_cached_input_currency text,selling_output_currency text)",
        "ANALYZE relay_attempts",
        "ANALYZE holds",
        "ANALYZE relay_dispatches",
        "ANALYZE relay_attempt_responses",
    ] {
        sqlx::query(sql).execute(&mut *db).await.unwrap();
    }
}

fn bill(from_ms: i64, until_ms: i64) -> Bill {
    Bill {
        schema: "burncloud.supplier.v1".into(),
        statement_id: "s".into(),
        channel: "p".into(),
        currency: "USD".into(),
        from_ms,
        until_ms,
        lines: Vec::new(),
    }
}

#[tokio::test]
async fn exact_history_bounds_are_valid_but_a_4097th_attempt_is_rejected() {
    assert_eq!(MAX_ROWS, 4096);
    let mut db = PgConnection::connect(&std::env::var("DATABASE_URL").unwrap())
        .await
        .unwrap();
    let mut tx = db.begin().await.unwrap();
    seed(&mut tx).await;
    let as_of: i64 = sqlx::query_scalar(
        "SELECT floor(extract(epoch FROM transaction_timestamp())*1000)::bigint",
    )
    .fetch_one(&mut *tx)
    .await
    .unwrap();
    for (from, until, count) in [(1, 4097, 4096), (4097, as_of, 1)] {
        let report = check(&mut tx, &bill(from, until)).await.unwrap();
        assert!(report.clean, "{}", report.data);
        assert_eq!(report.data["attempts"], count);
        assert_eq!(report.data["rejections"], count);
        assert_eq!(report.data["differences"], 0);
    }
    for (from, until) in [(0, 2), (4097, as_of + 1), (1, 4098)] {
        assert!(matches!(
            check(&mut tx, &bill(from, until)).await,
            Err(Error::Window)
        ));
    }
    tx.rollback().await.unwrap();
}
