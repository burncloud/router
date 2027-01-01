//! T05. The wallet balance is deliberately larger than the admitted budget.
use super::{basis, fixtures, isolated, usd, Currency, InstanceLock, Wallet};
use crate::billing::{ActiveHolds, FencedWallet, PRes, PersistingWallet};
use crate::chat::ActiveTasks;
use billing::errors::{BillingRejection, WalletError};
use billing::model::HoldId;
use billing_postgres::PostgresError;

async fn hold(db: &FencedWallet, who: &str, id: &str, key: &str, n: u64) -> PRes<HoldId> {
    db.0.hold(
        &fixtures::account(who),
        &fixtures::request(id),
        &fixtures::key(key),
        None,
        usd(n),
    )
    .await
}

async fn release(db: &FencedWallet, who: &str, id: &str, token: &HoldId) {
    db.0.release(&fixtures::account(who), &fixtures::request(id), token)
        .await
        .unwrap();
}

fn rejected(result: PRes<HoldId>, expected: &str) {
    let Err(WalletError::Storage(PostgresError::Database(error))) = result else {
        panic!("expected a rolled-back admission with SQLSTATE {expected}, got {result:?}");
    };
    assert_eq!(
        error.as_database_error().unwrap().code().as_deref(),
        Some(expected)
    );
}

async fn snapshot(db: &FencedWallet, who: &str) -> (i64, i64, i64, i64, i64) {
    sqlx::query_as(
        "SELECT available,held,
           (SELECT count(*) FROM holds WHERE account=$1),
           (SELECT count(*) FROM relay_prepaid_admissions WHERE account=$1),
           (SELECT count(*) FROM entries WHERE account_id=$1)
         FROM balances WHERE account=$1 AND currency='usd'",
    )
    .bind(who)
    .fetch_one(&db.3)
    .await
    .unwrap()
}

async fn budget(db: &FencedWallet) {
    let (a, b) = tokio::join!(
        hold(db, "alice", "a", "red", 60),
        hold(db, "alice", "b", "blue", 60)
    );
    let (id, token, failed) = match (a, b) {
        (Ok(token), other) => ("a", token, other),
        (other, Ok(token)) => ("b", token, other),
        _ => panic!("one affordable request must succeed"),
    };
    rejected(failed, "BC402");
    assert_eq!(snapshot(db, "alice").await, (940, 60, 1, 1, 3));
    db.0.settle(
        &fixtures::account("alice"),
        &fixtures::request(id),
        &token,
        usd(55),
        &basis(),
    )
    .await
    .unwrap();
    let before = snapshot(db, "alice").await;
    assert_eq!((before.0, before.1), (945, 0));
    rejected(hold(db, "alice", "rest", "fresh", 46).await, "BC402");
    rejected(hold(db, "alice", "small", "limited", 26).await, "BC402");
    assert_eq!(snapshot(db, "alice").await, before);
    let rest = hold(db, "alice", "rest", "fresh", 45).await.unwrap();
    release(db, "alice", "rest", &rest).await;
    let opened = hold(db, "alice", "open", "pool", 10).await.unwrap();
    rejected(hold(db, "alice", "extra", "pool", 1).await, "BC402");
    release(db, "alice", "open", &opened).await;
    let small = hold(db, "alice", "small", "limited", 25).await.unwrap();
    db.0.settle(
        &fixtures::account("alice"),
        &fixtures::request("small"),
        &small,
        usd(15),
        &basis(),
    )
    .await
    .unwrap();
    rejected(hold(db, "alice", "later", "limited", 11).await, "BC402");
    let later = hold(db, "alice", "later", "limited", 10).await.unwrap();
    rejected(hold(db, "alice", "overlap", "limited", 1).await, "BC429");
    release(db, "alice", "later", &later).await;
    let rows: Vec<(String, i64, String)> = sqlx::query_as(
        "SELECT request,max_output,key_policy->>'scope_key' FROM relay_prepaid_admissions
         WHERE account='alice' AND account_policy->>'budget_24h'='100' AND request IN ('rest','small')
         ORDER BY request",
    )
    .fetch_all(&db.3)
    .await
    .unwrap();
    assert_eq!(
        rows,
        [
            ("rest".to_owned(), 128, "*".to_owned()),
            ("small".to_owned(), 32, "limited".to_owned())
        ]
    );
}

async fn rate_and_slots(db: &FencedWallet) {
    let first = hold(db, "bob", "rest", "fresh", 20).await.unwrap();
    let before = snapshot(db, "bob").await;
    rejected(hold(db, "bob", "next", "different", 20).await, "BC429");
    assert_eq!(snapshot(db, "bob").await, before);
    release(db, "bob", "rest", &first).await;
    rejected(hold(db, "bob", "retry", "fresh", 20).await, "BC429");
    let second = hold(db, "bob", "next", "different", 20).await.unwrap();
    release(db, "bob", "next", &second).await;
    let before = snapshot(db, "bob").await;
    rejected(hold(db, "bob", "third", "new-key", 20).await, "BC429");
    assert_eq!(snapshot(db, "bob").await, before);
    assert_eq!(before, (1000, 0, 2, 2, 9));
}

async fn known_failures_free_the_permit_before_retry(db: &FencedWallet) {
    let tasks = ActiveTasks::default();
    let active = ActiveHolds::default();
    let live = PersistingWallet::fenced(db, active.clone()).with_tasks(tasks.clone());
    let account = fixtures::account("carol");
    let request = fixtures::request("allowed");
    let key = fixtures::key("enabled");
    let try_hold = |amount| live.hold(&account, &request, &key, None, usd(amount));

    rejected(try_hold(101).await, "BC402");
    assert_eq!(tasks.counts(), (0, 0), "budget rollback must be final");
    assert!(!active.contains(&account, &request));
    assert!(matches!(
        try_hold(1001).await,
        Err(WalletError::Rejected(BillingRejection::InsufficientBalance))
    ));
    assert_eq!(tasks.counts(), (0, 0), "wallet rejection must be final");
    assert!(!active.contains(&account, &request));
    let token = crate::billing::scope_active_hold(async {
        let token = try_hold(10).await.unwrap();
        assert_eq!(tasks.counts(), (0, 1));
        assert!(tasks.try_spawn(async {}).is_ok());
        token
    })
    .await;
    tokio::time::timeout(std::time::Duration::from_secs(5), tasks.drain())
        .await
        .unwrap();
    assert_eq!(tasks.counts(), (0, 0));
    release(db, "carol", "allowed", &token).await;
}

#[tokio::test(flavor = "current_thread")]
async fn t05_prepaid_limits_are_atomic_across_keys_but_isolated_by_account() {
    let (mut conn, schema, scoped) = isolated("prepaid").await;
    let lease = InstanceLock::try_acquire(&scoped, InstanceLock::DEFAULT_TTL)
        .await
        .unwrap()
        .unwrap();
    let db = lease.connect_wallet().await.unwrap();
    for who in ["alice", "bob", "carol"] {
        let account = fixtures::account(who);
        db.0.open_account(&account, Currency::Usd).await.unwrap();
        db.0.credit(&account, &fixtures::credit("fund"), usd(1000))
            .await
            .unwrap();
    }
    sqlx::query(
        "INSERT INTO relay_prepaid_limits VALUES
         ('alice','',100,100,3,128),('alice','*',200,100,2,256),('alice','limited',25,50,1,32),
         ('alice','pool',10,50,2,128),('bob','',100,2,1,64),('bob','*',100,1,2,32),('carol','',100,1,1,32),
         ('carol','enabled',100,1,1,32)",
    )
    .execute(&db.3)
    .await
    .unwrap();
    budget(&db).await;
    rate_and_slots(&db).await;
    let before = snapshot(&db, "carol").await;
    rejected(hold(&db, "carol", "missing", "absent", 10).await, "BC402");
    sqlx::query("ALTER TABLE entries ADD CONSTRAINT fail_after_admission CHECK(reference <> 'fail') NOT VALID")
        .execute(&db.3).await.unwrap();
    rejected(hold(&db, "carol", "fail", "enabled", 10).await, "23514");
    assert_eq!(snapshot(&db, "carol").await, before);
    known_failures_free_the_permit_before_retry(&db).await;
    lease.release().await;
    sqlx::query(sqlx::AssertSqlSafe(format!("DROP SCHEMA {schema} CASCADE")))
        .execute(&mut conn)
        .await
        .unwrap();
}
