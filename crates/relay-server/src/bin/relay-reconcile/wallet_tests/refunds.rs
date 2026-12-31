//! The test-only migration is a byte-for-byte fixture of billing a502e1b,
//! crates/billing-postgres/src/wallet/refund/migrations/v1.sql.
//! All writes are confined to an isolated schema in a rolled-back transaction.
use super::super::{wallet::check, Error, Verdict};
use sqlx::{Connection, PgConnection};

async fn base(db: &mut PgConnection) {
    sqlx::raw_sql(
        "CREATE SCHEMA reconcile_v1_fixture;
         SET LOCAL search_path TO reconcile_v1_fixture;
         CREATE TABLE balances(account text,currency text,available bigint,held bigint,deposited bigint);
         CREATE TABLE credits(account text,credit_id text,currency text,amount bigint,at bigint,
                              PRIMARY KEY(account,credit_id));
         CREATE TABLE holds(account text,request text,currency text,amount bigint,
                            hold_key text,state text,created_at bigint);
         CREATE TABLE entries(id bigint GENERATED ALWAYS AS IDENTITY,reference text,reference_kind text,
            account_kind text,account_id text,entry_key text,direction text,currency text,
            amount bigint,at bigint,basis_id bigint);
         CREATE TABLE hold_settlement_contexts(account text,request text,basis_id bigint,
                                               resolved_currency text,resolved_amount bigint);
         CREATE TABLE settlement_bases(id bigint,selling_input bigint,selling_cached_input bigint,
            selling_output bigint,selling_input_currency text,selling_cached_input_currency text,
            selling_output_currency text);
         CREATE TABLE relay_console_usage(account text,request text,input_tokens bigint,
                                          cached_input_tokens bigint,output_tokens bigint);
         CREATE TABLE console_stripe_payments(id text,account text,credit_id text,session_id text,
            status text,amount_nanos bigint,amount_cents bigint,credited_at bigint);
         CREATE TABLE console_stripe_events(event_id text,payment_id text);
         INSERT INTO console_stripe_payments VALUES
            ('pay','a','stripe-cs_test_id','cs_test_id','credited',100000000000,10000,1);
         INSERT INTO console_stripe_events VALUES ('evt_1','pay');
         INSERT INTO balances VALUES ('a','usd',98000000000,2000000000,100000000000);
         INSERT INTO credits VALUES ('a','stripe-cs_test_id','usd',100000000000,1);
         INSERT INTO holds VALUES ('a','work','usd',2000000000,'k','open',2);
         INSERT INTO entries(reference,reference_kind,account_kind,account_id,
                             entry_key,direction,currency,amount,at) VALUES
            ('stripe-cs_test_id','credit','funding',NULL,NULL,'debit','usd',100000000000,1),
            ('stripe-cs_test_id','credit','available','a',NULL,'credit','usd',100000000000,1),
            ('work','request','available','a','k','debit','usd',2000000000,2),
            ('work','request','held','a','k','credit','usd',2000000000,2);"
    ).execute(&mut *db).await.unwrap();
    sqlx::raw_sql(include_str!("../../../billing/migrations/append_only.sql"))
        .execute(db)
        .await
        .unwrap();
}

async fn sample(db: &mut PgConnection) {
    sqlx::raw_sql(include_str!("migrations/refund_v1.sql"))
        .execute(&mut *db)
        .await
        .unwrap();
    sqlx::raw_sql(
        "INSERT INTO billing_refund_orders VALUES
            ('ret','a','stripe-cs_test_id','pay','usd',60000000000,'staff',3,4000000000000),
            ('open','a','stripe-cs_test_id','pay','usd',30000000000,'staff',4,4000000000000),
            ('err','a','stripe-cs_test_id','pay','usd',5000000000,'staff',5,4000000000000);
         INSERT INTO billing_refund_results VALUES ('ret','re_1','succeeded',6),('err','re_2','failed',7);
         INSERT INTO billing_refund_events VALUES ('evt_ret','ret'),('evt_err','err');
         INSERT INTO billing_refund_entries TABLE billing_refund_expected;
         UPDATE balances SET available=8000000000,held=32000000000;"
    ).execute(db).await.unwrap();
}

async fn inspect(db: &mut PgConnection, mutation: &'static str) -> Result<Verdict, Error> {
    let mut tx = db.begin().await.unwrap();
    sqlx::raw_sql(mutation).execute(&mut *tx).await.unwrap();
    let verdict = check(&mut tx).await;
    tx.rollback().await.unwrap();
    verdict
}

#[tokio::test]
async fn exact_v1_refunds_share_held_balance_with_open_requests() {
    let url = std::env::var("DATABASE_URL").unwrap();
    let mut db = PgConnection::connect(&url).await.unwrap();
    let mut tx = db.begin().await.unwrap();
    base(&mut tx).await;
    assert!(check(&mut tx).await.unwrap().clean);
    assert!(
        inspect(&mut tx, "CREATE TABLE billing_refund_events(event_id text)")
            .await
            .is_err()
    );
    sample(&mut tx).await;
    let first = check(&mut tx).await.unwrap();
    assert!(first.clean, "{}", first.data);
    assert_eq!(first.data["pending_refunds"], 1);
    assert_eq!(first.data["completed_refunds"], 1);
    assert_eq!(first.data["failed_refunds"], 1);
    assert_eq!(first.data["refund_entries"], 10);
    assert_eq!(first.data["open_holds"], 1);
    for change in [
        "CREATE OR REPLACE VIEW billing_refund_schema AS SELECT 2 AS version",
        "CREATE OR REPLACE VIEW billing_refund_schema AS SELECT 1 AS version WHERE false",
        "CREATE OR REPLACE VIEW billing_refund_schema AS SELECT 1 AS version UNION ALL SELECT 1",
        "ALTER VIEW billing_refund_issues RENAME TO missing_issues",
        "ALTER TABLE billing_refund_events RENAME TO missing_events",
        "ALTER TRIGGER preserve_refund ON billing_refund_results RENAME TO unknown",
        "CREATE TEMP VIEW billing_refund_schema AS SELECT 1 AS version",
    ] {
        assert!(inspect(&mut tx, change).await.is_err(), "{change}");
    }
    for change in [
        "UPDATE balances SET held=2000000000",
        "UPDATE balances SET available=98000000000",
        "UPDATE balances SET deposited=40000000000",
        "UPDATE console_stripe_payments SET status='failed'",
        "UPDATE console_stripe_events SET payment_id='wrong'",
        "INSERT INTO billing_refund_results VALUES ('open','re_open','succeeded',9)",
    ] {
        assert!(!inspect(&mut tx, change).await.unwrap().clean, "{change}");
    }
    check_issues(&mut tx).await;
    sqlx::query("SET LOCAL transaction_read_only=on")
        .execute(&mut *tx)
        .await
        .unwrap();
    assert!(check(&mut tx).await.unwrap().clean);
    tx.rollback().await.unwrap();
}

async fn check_issues(db: &mut PgConnection) {
    let late=inspect(db,
        "INSERT INTO billing_refund_orders VALUES
            ('due','a','stripe-cs_test_id','pay','usd',1000000000,'staff',8,9);
         INSERT INTO billing_refund_entries SELECT * FROM billing_refund_expected WHERE refund_id='due';
         UPDATE balances SET available=7000000000,held=33000000000;"
    ).await.unwrap();
    assert!(!late.clean);
    assert_eq!(late.data["overdue_refunds"], 1);
    assert_eq!(late.data["invalid_balances"], 0);
    let forged = inspect(
        db,
        "INSERT INTO billing_refund_orders VALUES
            ('bad','a','stripe-cs_test_id','pay','usd',1000000000,'staff',8,4000000000000);
         INSERT INTO billing_refund_entries
            SELECT refund_id,terminal,account_kind,account_id,direction,currency,amount,at+1
            FROM billing_refund_expected WHERE refund_id='bad';
         UPDATE balances SET available=7000000000,held=33000000000;",
    )
    .await
    .unwrap();
    assert!(!forged.clean);
    assert_eq!(forged.data["unbalanced_currencies"], 0);
    assert_eq!(forged.data["missing_entries"], 2);
    assert_eq!(forged.data["extra_entries"], 2);
    let excess=inspect(db,
        "INSERT INTO credits VALUES ('a','extra','usd',20000000000,7);
         INSERT INTO entries(reference,reference_kind,account_kind,account_id,direction,currency,amount,at)
            VALUES ('extra','credit','funding',NULL,'debit','usd',20000000000,7),
                   ('extra','credit','available','a','credit','usd',20000000000,7);
         INSERT INTO billing_refund_orders VALUES
            ('more','a','stripe-cs_test_id','pay','usd',11000000000,'staff',8,4000000000000);
         INSERT INTO billing_refund_entries SELECT * FROM billing_refund_expected WHERE refund_id='more';
         UPDATE balances SET available=17000000000,held=43000000000,deposited=120000000000;"
    ).await.unwrap();
    assert!(!excess.clean);
    assert_eq!(excess.data["invalid_balances"], 0);
    assert_eq!(excess.data["missing_entries"], 0);
    assert_eq!(excess.data["extra_entries"], 0);
    assert_ne!(excess.data["refund_errors"], 0);
    let unconfirmed = inspect(
        db,
        "INSERT INTO billing_refund_results VALUES ('open','re_open','succeeded',9);
         INSERT INTO billing_refund_entries SELECT * FROM billing_refund_expected
         WHERE refund_id='open' AND terminal;
         UPDATE balances SET held=2000000000;",
    )
    .await
    .unwrap();
    assert!(!unconfirmed.clean);
    assert_eq!(unconfirmed.data["invalid_balances"], 0);
    assert_eq!(unconfirmed.data["refund_errors"], 1);
}
