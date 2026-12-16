use super::{record, Attempt, PersistingWallet};
use crate::billing::{ActiveHolds, InstanceLock};
use billing::model::{PricingBasis, SellingPriceVersionId, TokenPrices};
use billing::ports::Wallet;
use kernel::model::{
    AccountId, ChannelId, CreditId, Currency, CustomerType, KeyId, ModelId, Money, RequestId,
    UnixMillis,
};
use relay_gateway::Dispatch;
use sqlx::{Connection, PgConnection};

fn usd(minor_units: u64) -> Money {
    Money {
        currency: Currency::Usd,
        minor_units,
    }
}

fn basis() -> PricingBasis {
    let prices = TokenPrices {
        input: usd(1),
        cached_input: usd(0),
        output: usd(2),
    };
    PricingBasis {
        channel: ChannelId("local".into()),
        model: ModelId("test".into()),
        price: SellingPriceVersionId("v1".into()),
        customer: CustomerType::Cheapest,
        at: UnixMillis(1),
        selling: prices,
        cost: prices,
    }
}

async fn isolated() -> (PgConnection, String, String) {
    let url = std::env::var("DATABASE_URL").expect("requires local PostgreSQL");
    let schema = format!("dispatch_rejection_{}", std::process::id());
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
    let (mut db, schema, scoped) = isolated().await;
    let acquire = async || {
        InstanceLock::try_acquire(&scoped, InstanceLock::DEFAULT_TTL)
            .await
            .unwrap()
            .unwrap()
    };
    let lease = acquire().await;
    let fenced = lease.connect_wallet().await.unwrap();
    let live = PersistingWallet::fenced(&fenced, ActiveHolds::default());
    let account = AccountId("test".into());
    fenced
        .0
        .open_account(&account, Currency::Usd)
        .await
        .unwrap();
    fenced
        .0
        .credit(&account, &CreditId("fund".into()), usd(100))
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
    let key = KeyId("key".into());
    let request = RequestId(name.into());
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
