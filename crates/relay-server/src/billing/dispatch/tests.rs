mod limits;
use super::{record, Attempt, PersistingWallet};
use crate::billing::{ActiveHolds, InstanceLock};
use crate::fixtures::{self, usd};
use billing::model::PricingBasis;
use billing::ports::Wallet;
use kernel::model::{AccountId, Currency, CustomerType};
use relay_gateway::Dispatch;
use sqlx::{Connection, PgConnection};

fn basis() -> PricingBasis {
    let prices = fixtures::prices(1, 0, 2);
    PricingBasis::new(
        fixtures::channel("local"),
        fixtures::model("test"),
        fixtures::price("v1"),
        prices,
        prices,
        CustomerType::Cheapest,
        fixtures::at(1),
    )
}

async fn isolated(label: &str) -> (PgConnection, String, String) {
    let url = std::env::var("DATABASE_URL").expect("requires local PostgreSQL");
    let schema = format!("dispatch_{label}_{}", std::process::id());
    let mut db = PgConnection::connect(&url).await.unwrap();
    sqlx::query(sqlx::AssertSqlSafe(format!("CREATE SCHEMA {schema}")))
        .execute(&mut db)
        .await
        .unwrap();
    let sep = if url.contains('?') { '&' } else { '?' };
    let scoped = format!("{url}{sep}options=-c%20search_path%3D{schema}");
    (db, schema, scoped)
}

#[tokio::test]
async fn stale_rejection_cannot_replace_a_retry_or_an_accepted_response() {
    let (mut db, schema, scoped) = isolated("rejection").await;
    let acquire = async || {
        InstanceLock::try_acquire(&scoped, InstanceLock::DEFAULT_TTL)
            .await
            .unwrap()
            .unwrap()
    };
    let lease = acquire().await;
    let fenced = lease.connect_wallet().await.unwrap();
    let live = PersistingWallet::fenced(&fenced, ActiveHolds::default());
    let account = fixtures::account("test");
    fenced
        .0
        .open_account(&account, Currency::Usd)
        .await
        .unwrap();
    fenced
        .0
        .credit(&account, &fixtures::credit("fund"), usd(100))
        .await
        .unwrap();
    for (name, status) in [
        ("accepted", Some(200)),
        ("in_flight", None),
        ("rejected", Some(429)),
    ] {
        exercise_attempt(&live, &fenced.3, &account, name, status).await;
    }
    assert!(live.can_transmit());
    lease.release().await;
    assert!(!live.can_transmit());
    let successor = acquire().await;
    let fenced = successor.connect_wallet().await.unwrap();
    let ids: Vec<String> = sqlx::query_scalar("SELECT request FROM relay_pending_releases")
        .fetch_all(&fenced.3)
        .await
        .unwrap();
    assert_eq!(ids, ["rejected"]);
    let attempts: i64 = sqlx::query_scalar("SELECT count(*) FROM relay_attempts")
        .fetch_one(&fenced.3)
        .await
        .unwrap();
    assert_eq!(attempts, 6);
    let responses: i64 = sqlx::query_scalar("SELECT count(*) FROM relay_attempt_responses")
        .fetch_one(&fenced.3)
        .await
        .unwrap();
    assert_eq!(responses, 5);
    for change in [
        "TRUNCATE relay_attempt_responses",
        "DELETE FROM relay_attempt_epoch",
        "UPDATE relay_attempts SET channel='renamed'",
        "DELETE FROM relay_attempts",
        "DELETE FROM relay_attempt_responses",
        "UPDATE relay_attempt_responses SET status=200",
    ] {
        assert!(sqlx::query(change).execute(&fenced.3).await.is_err());
    }
    successor.release().await;
    sqlx::query(sqlx::AssertSqlSafe(format!("DROP SCHEMA {schema} CASCADE")))
        .execute(&mut db)
        .await
        .unwrap();
}

async fn exercise_attempt(
    live: &PersistingWallet,
    pool: &sqlx::PgPool,
    account: &AccountId,
    name: &str,
    status: Option<u16>,
) {
    let basis = basis();
    let key = fixtures::key("key");
    let request = fixtures::request(name);
    let hold = live
        .hold(account, &request, &key, None, usd(10))
        .await
        .unwrap();
    let start = || {
        record(
            pool,
            Attempt {
                account,
                request: &request,
                hold: &hold,
                basis: &basis,
                upstream_model: &basis.model,
                endpoint: "http://127.0.0.1/",
                lookup: true,
                controlled: false,
                local_claim: None,
                max_output: None,
            },
        )
    };
    let dispatch = Dispatch {
        account,
        request: &request,
        hold: &hold,
        channel: &basis.channel,
        basis: &basis,
        upstream_model: &basis.model,
    };
    let first = start().await.unwrap();
    check_capacity_proof(pool, &first).await;
    if name == "in_flight" {
        check_retry_budget(live, &dispatch, &first).await;
    }
    if name == "accepted" {
        sqlx::query(
            "ALTER TABLE relay_attempt_responses ADD CONSTRAINT unavailable CHECK(FALSE) NOT VALID",
        )
        .execute(pool)
        .await
        .unwrap();
        assert!(live
            .record_response(&dispatch, &first, 503, false)
            .await
            .is_err());
        sqlx::query("ALTER TABLE relay_attempt_responses DROP CONSTRAINT unavailable")
            .execute(pool)
            .await
            .unwrap();
    }
    live.record_response(&dispatch, &first, 503, false)
        .await
        .unwrap();
    if name == "accepted" {
        sqlx::query("ALTER TABLE relay_attempts ADD CONSTRAINT unavailable CHECK(FALSE) NOT VALID")
            .execute(pool)
            .await
            .unwrap();
        assert!(start().await.is_err());
        let saved: String =
            sqlx::query_scalar("SELECT trace::text FROM relay_dispatches WHERE request='accepted'")
                .fetch_one(pool)
                .await
                .unwrap();
        assert_eq!(saved, first);
        sqlx::query("ALTER TABLE relay_attempts DROP CONSTRAINT unavailable")
            .execute(pool)
            .await
            .unwrap();
    }
    let next = start().await.unwrap();
    assert_ne!(first, next);
    verify_history(pool, name, &first, &next).await;
    assert!(live
        .record_response(&dispatch, &first, 503, false)
        .await
        .is_err());
    assert!(live
        .record_response(&dispatch, &next, 600, false)
        .await
        .is_err());
    if let Some(status) = status {
        live.record_response(&dispatch, &next, status, false)
            .await
            .unwrap();
        assert!(live
            .record_response(&dispatch, &next, 503, false)
            .await
            .is_err());
    }
    if status == Some(200) {
        assert!(start().await.is_err());
    }
}

async fn verify_history(pool: &sqlx::PgPool, name: &str, first: &str, next: &str) {
    let history: Vec<(String, Option<i16>)> = sqlx::query_as(
        "SELECT a.trace::text,r.status FROM relay_attempts a
             LEFT JOIN relay_attempt_responses r USING(trace)
             WHERE a.account='test' AND a.request=$1 ORDER BY a.ordinal",
    )
    .bind(name)
    .fetch_all(pool)
    .await
    .unwrap();
    assert_eq!(
        history,
        [(first.to_owned(), Some(503)), (next.to_owned(), None)]
    );
}

async fn check_capacity_proof(pool: &sqlx::PgPool, trace: &str) {
    use crate::billing::completion::rejected;
    for (local, expected) in [(true, 0_i16), (false, 1)] {
        let mut tx = pool.begin().await.unwrap();
        assert!(rejected(&mut tx, trace, local).await.is_err());
        sqlx::query("UPDATE relay_dispatches SET capacity_bound=TRUE WHERE trace=$1::text::uuid")
            .bind(trace)
            .execute(&mut *tx)
            .await
            .unwrap();
        for _ in 0..2 {
            rejected(&mut tx, trace, local).await.unwrap();
        }
        assert!(rejected(&mut tx, trace, !local).await.is_err());
        let used: i16 = sqlx::query_scalar(
            "SELECT used FROM relay_capacity_returns WHERE trace=$1::text::uuid",
        )
        .bind(trace)
        .fetch_one(&mut *tx)
        .await
        .unwrap();
        assert_eq!(used, expected);
        tx.rollback().await.unwrap();
    }
}

async fn check_retry_budget(live: &PersistingWallet, dispatch: &Dispatch<'_>, trace: &str) {
    let begin = std::time::Instant::now();
    assert!(live
        .confirm_response(dispatch, trace, 600, false)
        .await
        .is_err());
    assert!(begin.elapsed() >= std::time::Duration::from_millis(125));
}

async fn fund_local(fenced: &crate::billing::FencedWallet, account: &AccountId) {
    fenced.0.open_account(account, Currency::Usd).await.unwrap();
    fenced
        .0
        .credit(account, &fixtures::credit("fund"), usd(100))
        .await
        .unwrap();
}

#[tokio::test]
async fn local_dispatch_rechecks_grants_and_failed_handoff_cannot_be_recovered_as_a_charge() {
    local_handoff("local", Review::Expired).await;
}

#[tokio::test]
async fn fallback_review_is_durable_before_basis_recovery_and_expiry_is_atomic() {
    local_handoff("fallback_review", Review::Fallback).await;
}

#[tokio::test]
async fn local_review_only_accepts_the_original_verified_receipt() {
    local_handoff("verified_review", Review::Verified).await;
}

enum Review {
    Expired,
    Fallback,
    Verified,
}

async fn granted_attempt(
    pool: &sqlx::PgPool,
    (account, request, hold): &crate::billing::PendingKey,
    basis: &PricingBasis,
) -> String {
    let claim = r#"{"model":"test","channel":"local","alias":"test","endpoint":"http://127.0.0.1/","identity":{"revision":7}}"#;
    let start = || {
        record(
            pool,
            Attempt {
                account,
                request,
                hold,
                basis,
                upstream_model: &basis.model,
                endpoint: "http://127.0.0.1/",
                lookup: false,
                controlled: false,
                local_claim: Some(claim),
                max_output: Some(16),
            },
        )
    };
    sqlx::query(
        "INSERT INTO relay_local_grants VALUES('test',$1::text::jsonb,
                 clock_timestamp()+interval '30 minutes',FALSE)",
    )
    .bind(claim)
    .execute(pool)
    .await
    .unwrap();
    assert!(start().await.is_err());
    for query in [
        "INSERT INTO relay_local_customers VALUES('test','alice',7,clock_timestamp()+interval '1 hour',TRUE)",
        "UPDATE relay_local_grants SET revoked=TRUE",
        "UPDATE relay_local_customers SET revoked=FALSE",
    ] {
        sqlx::query(query).execute(pool).await.unwrap();
        assert!(start().await.is_err());
    }
    sqlx::query("UPDATE relay_local_grants SET revoked=FALSE")
        .execute(pool)
        .await
        .unwrap();
    assert!(start().await.is_err());
    sqlx::query(PROBE).execute(pool).await.unwrap();
    start().await.unwrap()
}

async fn local_handoff(label: &str, review: Review) {
    let (mut db, schema, scoped) = isolated(label).await;
    let lease = InstanceLock::try_acquire(&scoped, InstanceLock::DEFAULT_TTL)
        .await
        .unwrap()
        .unwrap();
    let fenced = lease.connect_wallet().await.unwrap();
    let pool = &fenced.3;
    let active = ActiveHolds::default();
    let live = PersistingWallet::fenced(&fenced, active.clone());
    let account = fixtures::account("alice");
    fund_local(&fenced, &account).await;
    let basis = basis();
    sqlx::query("INSERT INTO relay_prepaid_limits VALUES ('alice','',1000,5,5,16),('alice','*',1000,5,5,16)")
        .execute(pool).await.unwrap();
    let request = fixtures::request("local-1");
    let hold = live
        .hold(&account, &request, &fixtures::key("key"), None, usd(10))
        .await
        .unwrap();
    let key = (account.clone(), request.clone(), hold.clone());
    let trace = granted_attempt(pool, &key, &basis).await;
    stale_fault(pool, &trace).await;
    let dispatched = Dispatch {
        account: &account,
        request: &request,
        hold: &hold,
        channel: &basis.channel,
        basis: &basis,
        upstream_model: &basis.model,
    };
    live.record_response(&dispatched, &trace, 200, false)
        .await
        .unwrap();
    sqlx::query(
        "ALTER TABLE relay_pending_charges ADD CONSTRAINT inject_failure CHECK(FALSE) NOT VALID",
    )
    .execute(pool)
    .await
    .unwrap();
    assert!(live
        .confirm_local_delivery(&key, usd(3), &basis, [1_000_000, 0, 1_000_000])
        .await
        .is_err());
    assert!(live.pending().is_empty());
    check_suspension(
        pool,
        &live,
        &key,
        &trace,
        matches!(review, Review::Fallback),
    )
    .await;
    let lease = match review {
        Review::Expired => {
            lease.release().await;
            let next = InstanceLock::try_acquire(&scoped, InstanceLock::DEFAULT_TTL)
                .await
                .unwrap()
                .unwrap();
            let restored = next.connect_wallet().await.unwrap();
            assert_no_charge(&restored, &active, &key, &trace).await;
            next
        }
        Review::Fallback => {
            assert_no_charge(&fenced, &active, &key, &trace).await;
            lease
        }
        Review::Verified => {
            check_verified(&fenced, &live, &key, &trace).await;
            lease
        }
    };
    lease.release().await;
    sqlx::query(sqlx::AssertSqlSafe(format!("DROP SCHEMA {schema} CASCADE")))
        .execute(&mut db)
        .await
        .unwrap();
}

async fn check_verified(
    fenced: &crate::billing::FencedWallet,
    live: &PersistingWallet,
    key: &crate::billing::PendingKey,
    trace: &str,
) {
    use crate::{billing::scan_holds_once, chat::NoLimitReport};
    let pool = &fenced.3;
    sqlx::query("ALTER TABLE relay_pending_charges DROP CONSTRAINT inject_failure")
        .execute(pool)
        .await
        .unwrap();
    let confirm = async || {
        live.confirm_local_delivery(key, usd(3), &basis(), [1_000_000, 0, 1_000_000])
            .await
    };
    assert!(fenced
        .0
        .record_hold_settlement(&key.0, &key.1, &key.2, usd(3), &basis())
        .await
        .is_err());
    assert!(fenced
        .0
        .settle(&key.0, &key.1, &key.2, usd(3), &basis())
        .await
        .is_err());
    assert_review(pool, trace, false).await;
    let sql = "UPDATE relay_dispatches SET trace=gen_random_uuid() WHERE trace=$1::text::uuid";
    sqlx::query(sql).bind(trace).execute(pool).await.unwrap();
    assert!(confirm().await.is_err());
    sqlx::query("UPDATE relay_dispatches SET trace=$1::text::uuid")
        .bind(trace)
        .execute(pool)
        .await
        .unwrap();
    assert_review(pool, trace, false).await;
    confirm().await.unwrap();
    assert!(fenced
        .0
        .record_hold_settlement(&key.0, &key.1, &key.2, usd(4), &basis())
        .await
        .is_err());
    let deadline: i64 =
        sqlx::query_scalar("SELECT deadline_ms FROM relay_local_review_events LIMIT 1")
            .fetch_one(pool)
            .await
            .unwrap();
    let after = fixtures::at(u64::try_from(deadline).unwrap() + 1);
    let active = ActiveHolds::default();
    for _ in 0..2 {
        scan_holds_once(fenced, &active, after, &NoLimitReport)
            .await
            .unwrap();
    }
    let events: Vec<(String, Option<i64>)> = sqlx::query_as(
        "SELECT action, verified_amount FROM relay_local_review_events WHERE trace=$1::text::uuid ORDER BY action")
        .bind(trace).fetch_all(pool).await.unwrap();
    assert_eq!(
        events,
        [
            ("pending_review".into(), None),
            ("settled".into(), None),
            ("verified".into(), Some(3))
        ]
    );
    let rows: (i64,i64,i64) = sqlx::query_as(
        "SELECT b.available,b.held,(SELECT count(*) FROM entries WHERE account_kind='revenue' AND amount=3)
         FROM balances b JOIN holds h USING(account) WHERE h.state='settled'")
        .fetch_one(pool).await.unwrap();
    assert_eq!(rows, (97, 0, 1));
}

async fn check_suspension(
    pool: &sqlx::PgPool,
    live: &PersistingWallet,
    key: &crate::billing::PendingKey,
    trace: &str,
    fallback: bool,
) {
    if fallback {
        sqlx::query(
            "ALTER TABLE hold_settlement_contexts ADD CONSTRAINT fail_basis CHECK(FALSE) NOT VALID",
        )
        .execute(pool)
        .await
        .unwrap();
    }
    for _ in 0..2 {
        assert_eq!(
            live.suspend(&key.0, &key.1, &key.2, &basis())
                .await
                .unwrap(),
            fallback
        );
        assert_review(pool, trace, false).await;
    }
    if fallback {
        sqlx::query("ALTER TABLE hold_settlement_contexts DROP CONSTRAINT fail_basis")
            .execute(pool)
            .await
            .unwrap();
    }
    assert!(
        sqlx::query("UPDATE relay_local_review_events SET actor = 'someone_else'")
            .execute(pool)
            .await
            .is_err()
    );
}

async fn assert_review(pool: &sqlx::PgPool, trace: &str, released: bool) {
    let rows: Vec<(String, bool)> = sqlx::query_as(
        "SELECT action, (e.account='alice' AND e.request='local-1' AND e.trace=$1::text::uuid
             AND e.actor=current_user AND e.deadline_ms=h.created_at+86400000
             AND e.held_amount=10 AND e.currency='usd' AND e.occurred_at <= clock_timestamp())
         FROM relay_local_review_events e JOIN holds h USING (account,request) ORDER BY action",
    )
    .bind(trace)
    .fetch_all(pool)
    .await
    .unwrap();
    let mut expected = vec![("pending_review".to_owned(), true)];
    if released {
        expected.push(("released".to_owned(), true));
    }
    assert_eq!(rows, expected);
    let balance: (i64, i64) =
        sqlx::query_as("SELECT available,held FROM balances WHERE account='alice'")
            .fetch_one(pool)
            .await
            .unwrap();
    assert_eq!(balance, if released { (100, 0) } else { (90, 10) });
}

async fn assert_no_charge(
    fenced: &crate::billing::FencedWallet,
    active: &ActiveHolds,
    key: &crate::billing::PendingKey,
    trace: &str,
) {
    use crate::{billing::scan_holds_once, chat::NoLimitReport};
    use billing::errors::{BillingRejection, WalletError};
    use billing_postgres::ScanAlert;
    let pool = &fenced.3;
    let created: i64 = sqlx::query_scalar("SELECT created_at FROM holds")
        .fetch_one(pool)
        .await
        .unwrap();
    let at = |age| fixtures::at(u64::try_from(created).unwrap() + age);
    let scan = |now| scan_holds_once(fenced, active, now, &NoLimitReport);
    let after = at(86_400_000);
    for age in [86_399_998, 86_399_999] {
        assert_eq!(scan(at(age)).await.unwrap().kept_pending, 1);
        assert_review(pool, trace, false).await;
    }
    active.insert(key.0.clone(), key.1.clone());
    assert_eq!(scan(after).await.unwrap().released_expired, 0);
    active.remove(&key.0, &key.1);
    assert_review(pool, trace, false).await;

    sqlx::query("ALTER TABLE relay_local_review_events ADD CONSTRAINT fail_terminal CHECK(action='pending_review') NOT VALID")
        .execute(pool).await.unwrap();
    let failed = scan(after).await.unwrap();
    assert_eq!(failed.released_expired, 0);
    assert!(
        matches!(failed.alerts.as_slice(), [ScanAlert::ReleaseFailed { pending, .. }] if pending.request==key.1)
    );
    assert_review(pool, trace, false).await;
    sqlx::query("ALTER TABLE relay_local_review_events DROP CONSTRAINT fail_terminal")
        .execute(pool)
        .await
        .unwrap();

    let report = scan(after).await.unwrap();
    assert_eq!(report.released_expired, 1);
    assert!(
        matches!(report.alerts.as_slice(), [ScanAlert::ExpiredReleased { pending, released_at }] if pending.request == key.1 && pending.account == key.0 && *released_at == after)
    );
    assert_eq!(scan(after).await.unwrap().scanned, 0);
    assert!(matches!(
        fenced
            .0
            .settle(&key.0, &key.1, &key.2, usd(3), &basis())
            .await,
        Err(WalletError::Rejected(BillingRejection::AlreadyReleased))
    ));
    assert_review(pool, trace, true).await;
    let result: (i64, i64, i64, i64, i64) = sqlx::query_as(
        "SELECT (SELECT count(*) FROM relay_attempts),
                (SELECT count(*) FROM relay_meter_receipts),
                (SELECT count(*) FROM relay_pending_charges),
                (SELECT count(*) FROM relay_console_usage),
                (SELECT count(*) FROM entries WHERE account_kind='revenue')",
    )
    .fetch_one(pool)
    .await
    .unwrap();
    assert_eq!(result, (1, 0, 0, 0, 0));
}

const PROBE: &str = "UPDATE relay_local_grants SET probe_id=gen_random_uuid(),heartbeat_at=clock_timestamp(),
        registered_by=current_setting('application_name'),registered_hash=sha256(convert_to(binding::text,'UTF8'))";

async fn stale_fault(pool: &sqlx::PgPool, trace: &str) {
    let mut tx = pool.begin().await.unwrap();
    sqlx::query(PROBE).execute(&mut *tx).await.unwrap();
    sqlx::query(crate::local::ISOLATE)
        .bind(trace)
        .bind("connection")
        .execute(&mut *tx)
        .await
        .unwrap();
    let counts: (i64, i64) = sqlx::query_as(
        "SELECT (SELECT count(*) FROM relay_local_ready),
         (SELECT count(*) FROM relay_local_alerts WHERE NOT isolated)",
    )
    .fetch_one(&mut *tx)
    .await
    .unwrap();
    assert_eq!(counts, (1, 1));
    tx.rollback().await.unwrap();
}
