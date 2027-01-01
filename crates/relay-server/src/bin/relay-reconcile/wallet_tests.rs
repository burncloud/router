mod refunds;
use super::{parse, Command, Verdict};
use sqlx::{Connection, PgConnection};

#[test]
fn input_is_strict_and_bounded() {
    assert!(matches!(
        parse(br#"{"action":"wallet"}"#.as_slice()),
        Ok(Command::Wallet {})
    ));
    for text in [
        r#"{"action":"wallet","secret":1}"#,
        r#"{"action":"wallet","action":"wallet"}"#,
        r#"{"action":"other"}"#,
        r#"{"action":"wallet"}{}"#,
        "",
    ] {
        assert!(parse(text.as_bytes()).is_err());
    }
    assert!(parse(&vec![b' '; super::LIMIT + 1][..]).is_err());
}

async fn snapshot(db: &mut PgConnection) -> Verdict {
    let mut tx = db.begin().await.unwrap();
    let result = super::inspect(&mut tx, super::Plan::Wallet).await.unwrap();
    tx.commit().await.unwrap();
    result
}

#[tokio::test]
async fn wallet_reconciles_pairs_against_sources_and_detects_balanced_forgery() {
    let url = std::env::var("DATABASE_URL").unwrap();
    let mut db = PgConnection::connect(&url).await.unwrap();
    for sql in [
        "CREATE TEMP TABLE balances (account TEXT,currency TEXT,available BIGINT,held BIGINT,deposited BIGINT)",
        "CREATE TEMP TABLE holds (account TEXT, request TEXT, currency TEXT, amount BIGINT,
          hold_key TEXT,state TEXT,created_at BIGINT)",
        "CREATE TEMP TABLE credits (account TEXT,currency TEXT,credit_id TEXT,amount BIGINT,at BIGINT)",
        "CREATE TEMP TABLE entries(id BIGINT GENERATED ALWAYS AS IDENTITY,account_kind TEXT,account_id TEXT,
          direction TEXT, reference_kind TEXT, reference TEXT, currency TEXT, entry_key TEXT,
          amount BIGINT,at BIGINT,basis_id BIGINT)",
        "CREATE TEMP TABLE hold_settlement_contexts (account TEXT,request TEXT,basis_id BIGINT,resolved_currency TEXT,resolved_amount BIGINT)",
        "CREATE TEMP TABLE settlement_bases (id BIGINT, channel TEXT, selling_input BIGINT, selling_cached_input BIGINT,selling_output BIGINT,
            selling_input_currency TEXT,selling_cached_input_currency TEXT,selling_output_currency TEXT)",
        "CREATE TEMP TABLE relay_console_usage (account TEXT,request TEXT,input_tokens BIGINT,cached_input_tokens BIGINT,output_tokens BIGINT)",
        "INSERT INTO settlement_bases VALUES (1,'alpha',1000000,0,2000000,'usd','usd','usd'),
            (2,'alpha',1000000,0,2000000,'usd','usd','usd')",
        "INSERT INTO hold_settlement_contexts VALUES ('a','same',2,'usd',11)",
        "INSERT INTO relay_console_usage VALUES ('a','same',4,3,2)",
        "INSERT INTO balances VALUES('a','usd',9,0,20),('b','usd',4,0,4)",
        "INSERT INTO credits SELECT account,currency,'same',deposited,1 FROM balances",
        "INSERT INTO entries(account_kind,account_id,direction,reference_kind,reference,currency,entry_key,amount,at,basis_id) SELECT 'funding',NULL,'debit','credit','same','usd',NULL,deposited,1,NULL FROM balances",
        "INSERT INTO entries(account_kind,account_id,direction,reference_kind,reference,currency,entry_key,amount,at,basis_id)
         SELECT 'available',account,'credit','credit','same','usd',NULL,deposited,1,NULL FROM balances",
        "INSERT INTO holds VALUES('a','same','usd',12,'k','settled',2)",
        "INSERT INTO entries(account_kind,account_id,direction,reference_kind,reference,currency,entry_key,amount,at,basis_id) VALUES
          ('available','a','debit','request','same','usd','k',12,2,NULL),
          ('held','a','credit','request','same','usd','k',12,2,NULL),
          ('held','a','debit','request','same','usd','k',11,3,1),
          ('revenue',NULL,'credit','request','same','usd','k',11,3,1),
          ('held','a','debit','request','same','usd','k',1,3,1),
          ('available','a','credit','request','same','usd','k',1,3,1)"
    ] {sqlx::query(sql).execute(&mut db).await.unwrap();}
    verify_order_and_legacy(&mut db).await;
    let first = snapshot(&mut db).await;
    assert!(first.clean, "{}", first.data);
    for change in [
        "UPDATE hold_settlement_contexts SET resolved_amount=10",
        "UPDATE hold_settlement_contexts SET resolved_currency='cny'",
        "UPDATE settlement_bases SET channel='other' WHERE id=2",
        "UPDATE relay_console_usage SET cached_input_tokens=5",
        "UPDATE entries SET reference='wrong' WHERE account_kind='funding'",
        "UPDATE entries SET amount=amount+1 WHERE account_kind='available' AND reference_kind='credit'",
        "UPDATE entries SET reference='different' WHERE account_kind='revenue'",
        "UPDATE entries SET basis_id=5 WHERE account_kind='revenue'",
        "UPDATE balances SET deposited=20 WHERE account='b'",
        "UPDATE entries SET account_id='b' WHERE account_kind='held'",
        "UPDATE holds SET state='released'",
        "UPDATE entries SET at=4 WHERE direction='debit' AND account_kind='held'",
        "INSERT INTO credits VALUES('nobody','usd','missing',7,4)"
    ] {
        let mut tx=db.begin().await.unwrap();
        sqlx::query(change).execute(&mut *tx).await.unwrap();
        let result=super::wallet::check(&mut tx).await.unwrap();
        assert!(!result.clean,"{change}");
        tx.rollback().await.unwrap();
    }
    let mut tx = db.begin().await.unwrap();
    for change in [
        "UPDATE entries SET amount=CASE amount WHEN 11 THEN 10 ELSE 2 END WHERE at=3",
        "UPDATE balances SET available=10 WHERE account='a'",
        "DELETE FROM relay_console_usage",
    ] {
        sqlx::query(change).execute(&mut *tx).await.unwrap();
    }
    let verdict = super::wallet::check(&mut tx).await.unwrap();
    assert!(!verdict.clean, "balanced wrong amount was missed");
    tx.rollback().await.unwrap();
    assert!(snapshot(&mut db).await.clean);
}

async fn verify_order_and_legacy(db: &mut PgConnection) {
    for changes in [
        &["UPDATE entries SET id=DEFAULT WHERE amount=11 AND at=3"][..],
        &[
            "DELETE FROM hold_settlement_contexts",
            "DELETE FROM entries WHERE at=3 AND amount=11",
            "UPDATE entries SET amount=12,basis_id=NULL WHERE at=3",
            "UPDATE balances SET available=20 WHERE account='a'",
            "UPDATE holds SET state='released'",
        ][..],
    ] {
        let mut tx = db.begin().await.unwrap();
        for change in changes {
            sqlx::query(*change).execute(&mut *tx).await.unwrap();
        }
        let result = super::wallet::check(&mut tx).await.unwrap();
        assert!(!result.clean, "{changes:?}");
        assert_eq!(result.data["settlement_errors"], 1);
        tx.rollback().await.unwrap();
    }
    let mut tx = db.begin().await.unwrap();
    for change in [
        "DELETE FROM hold_settlement_contexts",
        "DELETE FROM relay_console_usage",
        "UPDATE entries SET basis_id=NULL WHERE at=3",
    ] {
        sqlx::query(change).execute(&mut *tx).await.unwrap();
    }
    let result = super::wallet::check(&mut tx).await.unwrap();
    assert!(!result.clean);
    assert_eq!(result.data["unverified_settlements"], 1);
    assert_eq!(result.data["settlement_errors"], 0);
    tx.rollback().await.unwrap();
}

#[test]
fn input_limit_applies_to_the_whole_document_and_rejects_wrapped_forms() {
    assert_eq!(super::LIMIT, 8_388_608);
    let mut body = br#"{"action":"wallet"}"#.to_vec();
    body.resize(8_388_608, b' ');
    assert!(matches!(parse(body.as_slice()), Ok(Command::Wallet {})));
    for _ in 0..2 {
        body.push(b' ');
        assert!(parse(body.as_slice()).is_err());
    }
    assert!(parse(br#"["wallet"]"#.as_slice()).is_err());
}
