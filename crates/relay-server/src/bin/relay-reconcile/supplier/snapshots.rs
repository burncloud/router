use super::{compare::Expected, compare::Report, Line};
use sqlx::{Connection, PgConnection};

async fn seed(db: &mut PgConnection) {
    for statement in [
        "CREATE TEMP TABLE holds(account text,request text,hold_token text,hold_key text,currency text,state text)",
        "CREATE TEMP TABLE hold_settlement_contexts(account text,request text,basis_id bigint,resolved_amount bigint)",
        "CREATE TEMP TABLE relay_attempts(trace uuid,account text,request text,channel text,upstream_model text,
          quote text,ordinal bigint,registered_ms bigint)",
        "CREATE TEMP TABLE relay_attempt_responses(trace uuid,status smallint,local_rejection boolean)",
        "CREATE TEMP TABLE relay_console_usage(account text,request text,input_tokens bigint,cached_input_tokens bigint,output_tokens bigint)",
        "CREATE TEMP TABLE entries(account_id text,reference text,reference_kind text,entry_key text,account_kind text,
          direction text,currency text,amount bigint,basis_id bigint,id bigint)",
        "CREATE TEMP TABLE settlement_bases(id bigint,channel text,model text,customer text,at bigint,price_version text,
          cost_input bigint,cost_cached_input bigint,cost_output bigint,
          cost_input_currency text,cost_cached_input_currency text,cost_output_currency text,
          selling_input bigint,selling_cached_input bigint,selling_output bigint,
          selling_input_currency text,selling_cached_input_currency text,selling_output_currency text)",
        "INSERT INTO holds VALUES('a','q','test','k','usd','settled')",
        "INSERT INTO relay_attempts VALUES('bf6695ff-4cf2-4efa-ad27-d58af7a29235','a','q','p','vendor-model',
          '{\"channel\":\"p\",\"model\":\"m\",\"customer\":\"stable\",\"at\":7,\"price\":\"v1\",\"amount\":null,
            \"cost\":[1,0,2],\"selling\":[2,0,4]}',1,8)",
        "CREATE TEMP TABLE relay_dispatches AS SELECT *, 'test'::text AS hold_token,TRUE AS accepted,FALSE AS unreadable,NULL::smallint AS rejected_status FROM relay_attempts",
        "INSERT INTO relay_attempt_responses SELECT trace,200,FALSE FROM relay_attempts",
        "INSERT INTO relay_console_usage VALUES ('a','q',1,2,3)",
        "INSERT INTO entries VALUES('a','q','request','k','held','debit','usd',1,5,1)",
        "INSERT INTO settlement_bases VALUES(5,'p','m','stable',7,'v1',1,0,2,'usd','usd','usd',2,0,4,'usd','usd','usd')",
    ] {sqlx::query(statement).execute(&mut *db).await.unwrap();}
}

async fn run(db: &mut PgConnection, billed: bool) -> Report {
    evaluate(db, billed, [1, 2, 3], "1").await
}

async fn evaluate(db: &mut PgConnection, billed: bool, [i, c, o]: [u64; 3], cost: &str) -> Report {
    let row = sqlx::query(super::ATTEMPTS)
        .bind("p")
        .bind(5_i64)
        .bind(10_i64)
        .bind(10_i64)
        .fetch_one(db)
        .await
        .unwrap();
    let record = Expected::read(&row).unwrap();
    let line = Line {
        id: "item".into(),
        trace: record.trace.clone(),
        model: "vendor-model".into(),
        input_tokens: i,
        cached_input_tokens: c,
        output_tokens: o,
        cost_nanos: cost.into(),
    };
    let mut report = Report::default();
    report.compare(&record, billed.then_some(&line)).unwrap();
    report
}

#[tokio::test]
async fn same_amount_cannot_hide_changed_terms_or_broken_final_pointer() {
    let mut db = PgConnection::connect(&std::env::var("DATABASE_URL").unwrap())
        .await
        .unwrap();
    seed(&mut db).await;
    assert_eq!(run(&mut db, true).await.differences, 0);
    for change in [
        "UPDATE settlement_bases SET channel='other'",
        "UPDATE settlement_bases SET model='other'",
        "UPDATE settlement_bases SET customer='quality'",
        "UPDATE settlement_bases SET price_version='new'",
        "UPDATE settlement_bases SET at=8",
        "UPDATE settlement_bases SET cost_input=2",
        "UPDATE settlement_bases SET cost_output_currency='cny'",
        "UPDATE settlement_bases SET selling_input=1",
        "UPDATE relay_dispatches SET accepted=false,rejected_status=429",
        "DELETE FROM relay_dispatches",
    ] {
        let mut tx = db.begin().await.unwrap();
        sqlx::query(change).execute(&mut *tx).await.unwrap();
        assert!(run(&mut tx, true).await.differences > 0, "{change}");
        tx.rollback().await.unwrap();
    }
    for sql in [
        "UPDATE relay_attempt_responses SET status=503",
        "DELETE FROM relay_dispatches",
    ] {
        sqlx::query(sql).execute(&mut db).await.unwrap();
    }
    assert!(run(&mut db, false).await.differences > 0);
}

#[tokio::test]
async fn zero_revenue_checks_refund_and_context_terms_and_requires_receipt_evidence() {
    let mut db = PgConnection::connect(&std::env::var("DATABASE_URL").unwrap())
        .await
        .unwrap();
    seed(&mut db).await;
    for (sql, expected) in [
        (
            "UPDATE relay_console_usage SET input_tokens=0,cached_input_tokens=0,output_tokens=0",
            false,
        ),
        (
            "INSERT INTO entries VALUES('a','q','request','k','available','credit','usd',1,5,2)",
            true,
        ),
        ("UPDATE settlement_bases SET channel='other'", false),
        ("DELETE FROM entries", false),
        (
            "INSERT INTO hold_settlement_contexts VALUES('a','q',5,0)",
            false,
        ),
        ("UPDATE settlement_bases SET channel='p'", true),
        ("DELETE FROM hold_settlement_contexts", false),
        ("UPDATE holds SET state='released'", true),
        ("UPDATE relay_dispatches SET accepted=false", false),
        ("DELETE FROM relay_attempt_responses", false),
        (
            "INSERT INTO hold_settlement_contexts VALUES('a','q',5,NULL)",
            true,
        ),
        ("UPDATE settlement_bases SET channel='wrong'", false),
        ("DELETE FROM hold_settlement_contexts", false),
        ("UPDATE relay_dispatches SET unreadable=true", true),
    ] {
        sqlx::query(sql).execute(&mut db).await.unwrap();
        let result = evaluate(&mut db, true, [0; 3], "0").await;
        assert_eq!(result.differences == 0, expected, "{sql}");
    }
}

#[tokio::test]
async fn missing_dispatch_history_is_not_hidden_by_the_price_clock() {
    let mut db = PgConnection::connect(&std::env::var("DATABASE_URL").unwrap())
        .await
        .unwrap();
    seed(&mut db).await;
    for statement in [
        "ALTER TABLE holds ADD COLUMN created_at bigint DEFAULT 130",
        "UPDATE relay_dispatches SET trace=gen_random_uuid()",
    ] {
        sqlx::query(statement).execute(&mut db).await.unwrap();
    }
    for (created, quote, count) in [(130, 99, 1), (130, 200, 1), (99, 100, 1), (99, 99, 0)] {
        sqlx::query("UPDATE holds SET created_at=$1")
            .bind(i64::from(created))
            .execute(&mut db)
            .await
            .unwrap();
        sqlx::query("UPDATE relay_dispatches SET quote=jsonb_build_object('at',$1::bigint)::text")
            .bind(i64::from(quote))
            .execute(&mut db)
            .await
            .unwrap();
        let gaps: i64 = sqlx::query_scalar(super::GAPS)
            .bind("p")
            .bind(100_i64)
            .fetch_one(&mut db)
            .await
            .unwrap();
        assert_eq!(gaps, i64::from(count));
    }
}
