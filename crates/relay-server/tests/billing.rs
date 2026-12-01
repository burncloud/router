#![deny(warnings)]

use std::sync::atomic::{AtomicU64, Ordering};

use billing::errors::{FundingError, FundingRejection, WalletError};
use billing::model::{Credited, Direction, Entry, EntryRef, LedgerAccount, Opened};
use billing::ports::Wallet;
use billing_domain::{check_ledger, AccountFunds, CurrencyFunds, InvariantViolation};
use billing_memory::ManualClock;
use billing_postgres::{PostgresError, PostgresWallet};
use kernel::model::{AccountId, CreditId, Currency, KeyId, Money, RequestId, UnixMillis};
use sqlx::postgres::PgPoolOptions;
use sqlx::{PgPool, Row};

fn ok<T, E: std::fmt::Debug>(result: Result<T, E>) -> T {
    match result {
        Ok(value) => value,
        Err(error) => panic!("{error:?}"),
    }
}

fn database_url() -> Option<String> {
    match std::env::var("DATABASE_URL") {
        Ok(url) if !url.is_empty() => Some(url),
        _ => {
            assert!(
                std::env::var_os("CI").is_none(),
                "DATABASE_URL is required in CI"
            );
            None
        }
    }
}

fn next_schema() -> String {
    static NEXT: AtomicU64 = AtomicU64::new(0);
    format!(
        "b{}_{:x}",
        std::process::id(),
        NEXT.fetch_add(1, Ordering::Relaxed)
    )
}

async fn schema_pool(url: &str) -> PgPool {
    let schema = next_schema();
    let admin = ok(PgPool::connect(url).await);
    ok(
        sqlx::query(sqlx::AssertSqlSafe(format!("CREATE SCHEMA {schema}")))
            .execute(&admin)
            .await,
    );
    admin.close().await;
    let search_path = format!("SET search_path TO {schema}");
    ok(PgPoolOptions::new()
        .max_connections(8)
        .after_connect(move |connection, _meta| {
            let search_path = search_path.clone();
            Box::pin(async move {
                sqlx::query(sqlx::AssertSqlSafe(search_path))
                    .execute(&mut *connection)
                    .await?;
                Ok(())
            })
        })
        .connect(url)
        .await)
}

async fn store(url: &str, now: u64) -> (PostgresWallet<ManualClock>, PgPool) {
    let pool = schema_pool(url).await;
    ok(PostgresWallet::<ManualClock>::migrate(&pool).await);
    let wallet = PostgresWallet::new(pool.clone(), ManualClock::new(UnixMillis(now)));
    (wallet, pool)
}

fn ids(name: &str) -> (AccountId, KeyId, RequestId) {
    (
        AccountId(String::from(name)),
        KeyId(format!("{name}-key")),
        RequestId(format!("{name}-request")),
    )
}

const fn usd(minor_units: u64) -> Money {
    Money {
        currency: Currency::Usd,
        minor_units,
    }
}

fn currency(code: &str) -> Currency {
    match code {
        "usd" => Currency::Usd,
        "cny" => Currency::Cny,
        other => panic!("unexpected currency {other:?}"),
    }
}

async fn hold_state(pool: &PgPool, account: &AccountId, request: &RequestId) -> String {
    ok(
        sqlx::query_scalar("SELECT state FROM holds WHERE account = $1 AND request = $2")
            .bind(account.0.as_str())
            .bind(request.0.as_str())
            .fetch_one(pool)
            .await,
    )
}

async fn revenue(pool: &PgPool) -> i64 {
    ok(sqlx::query_scalar(
        "SELECT COALESCE(SUM(CASE WHEN direction = 'credit' THEN amount ELSE -amount END), 0)::BIGINT FROM entries WHERE currency = 'usd' AND account_kind = 'revenue'",
    )
    .fetch_one(pool)
    .await)
}

async fn entry_count(pool: &PgPool) -> i64 {
    ok(sqlx::query_scalar("SELECT COUNT(*)::BIGINT FROM entries")
        .fetch_one(pool)
        .await)
}

fn unsigned(row: &sqlx::postgres::PgRow, name: &str) -> u64 {
    u64::try_from(row.get::<i64, _>(name)).expect("unsigned column")
}

async fn funds(pool: &PgPool) -> CurrencyFunds {
    let row = ok(sqlx::query(
        "SELECT COALESCE(SUM(available), 0)::BIGINT AS available, COALESCE(SUM(held), 0)::BIGINT AS held FROM balances WHERE currency = 'usd'",
    )
    .fetch_one(pool)
    .await);
    CurrencyFunds {
        currency: Currency::Usd,
        available: unsigned(&row, "available"),
        held: unsigned(&row, "held"),
        revenue: u64::try_from(revenue(pool).await).expect("non-negative revenue"),
    }
}

async fn accounts(pool: &PgPool) -> Vec<AccountFunds> {
    let rows = ok(sqlx::query(
        "SELECT account, currency, available, held FROM balances ORDER BY account COLLATE \"C\", currency",
    )
    .fetch_all(pool)
    .await);
    rows.iter().map(account_funds).collect()
}

fn account_funds(row: &sqlx::postgres::PgRow) -> AccountFunds {
    AccountFunds {
        account: AccountId(row.get("account")),
        currency: currency(&row.get::<String, _>("currency")),
        available: unsigned(row, "available"),
        held: unsigned(row, "held"),
    }
}

async fn entries(pool: &PgPool) -> Vec<Entry> {
    let rows = ok(sqlx::query(
        "SELECT reference, reference_kind, account_kind, account_id, entry_key, direction, currency, amount, at FROM entries ORDER BY id",
    )
    .fetch_all(pool)
    .await);
    rows.iter().map(entry).collect()
}

fn entry(row: &sqlx::postgres::PgRow) -> Entry {
    let account = match (
        row.get::<String, _>("account_kind").as_str(),
        row.get::<Option<String>, _>("account_id"),
    ) {
        ("available", Some(id)) => LedgerAccount::Available(AccountId(id)),
        ("held", Some(id)) => LedgerAccount::Held(AccountId(id)),
        ("revenue", None) => LedgerAccount::Revenue,
        ("funding", None) => LedgerAccount::Funding,
        (kind, id) => panic!("unexpected ledger account {kind:?} {id:?}"),
    };
    let reference = match row.get::<String, _>("reference_kind").as_str() {
        "request" => EntryRef::Request(RequestId(row.get("reference"))),
        "credit" => EntryRef::Credit(CreditId(row.get("reference"))),
        other => panic!("unexpected reference kind {other:?}"),
    };
    let direction = match row.get::<String, _>("direction").as_str() {
        "debit" => Direction::Debit,
        "credit" => Direction::Credit,
        other => panic!("unexpected direction {other:?}"),
    };
    let at: i64 = row.get("at");
    Entry {
        reference,
        account,
        key: row.get::<Option<String>, _>("entry_key").map(KeyId),
        direction,
        amount: Money {
            currency: currency(&row.get::<String, _>("currency")),
            minor_units: unsigned(row, "amount"),
        },
        at: UnixMillis(u64::try_from(at).expect("entry time")),
    }
}

async fn assert_ledger(pool: &PgPool) {
    let entries = entries(pool).await;
    let funds = vec![funds(pool).await];
    let accounts = accounts(pool).await;
    assert_eq!(
        check_ledger(&entries, &funds, &accounts),
        Ok::<(), InvariantViolation>(())
    );
}

#[tokio::test]
async fn a_settled_hold_is_written_to_postgres() {
    let Some(url) = database_url() else { return };
    let (wallet, pool) = store(&url, 10).await;
    let (account, key, request) = ids("settle");
    ok(wallet.open_account(&account, Currency::Usd).await);
    ok(wallet
        .credit(&account, &CreditId(String::from("settle-credit")), usd(100))
        .await);
    let hold = ok(wallet.hold(&account, &request, &key, None, usd(30)).await);
    ok(wallet.settle(&account, &request, &hold, usd(20)).await);
    assert_eq!(ok(wallet.balance(&account, Currency::Usd).await), usd(80));
    assert_eq!(hold_state(&pool, &account, &request).await, "settled");
    assert_eq!(revenue(&pool).await, 20);
    assert_ledger(&pool).await;
}

#[tokio::test]
async fn a_released_hold_is_written_to_postgres() {
    let Some(url) = database_url() else { return };
    let (wallet, pool) = store(&url, 20).await;
    let (account, key, request) = ids("release");
    ok(wallet.open_account(&account, Currency::Usd).await);
    ok(wallet
        .credit(
            &account,
            &CreditId(String::from("release-credit")),
            usd(100),
        )
        .await);
    let hold = ok(wallet.hold(&account, &request, &key, None, usd(30)).await);
    ok(wallet.release(&account, &request, &hold).await);
    assert_eq!(ok(wallet.balance(&account, Currency::Usd).await), usd(100));
    assert_eq!(hold_state(&pool, &account, &request).await, "released");
    assert_eq!(revenue(&pool).await, 0);
    assert_ledger(&pool).await;
}

#[tokio::test]
async fn opening_an_account_and_crediting_it_lands_in_postgres() {
    let Some(url) = database_url() else { return };
    let (wallet, pool) = store(&url, 30).await;
    let account = AccountId(String::from("funding"));
    assert_eq!(
        ok(wallet.open_account(&account, Currency::Usd).await),
        Opened::Created
    );
    assert_eq!(
        ok(wallet.open_account(&account, Currency::Usd).await),
        Opened::AlreadyOpen
    );
    assert_eq!(ok(wallet.balance(&account, Currency::Usd).await), usd(0));
    let credit = CreditId(String::from("funding-credit"));
    assert_eq!(
        ok(wallet.credit(&account, &credit, usd(50)).await),
        Credited::Applied
    );
    assert_eq!(
        ok(wallet.credit(&account, &credit, usd(50)).await),
        Credited::AlreadyApplied
    );
    assert_eq!(ok(wallet.balance(&account, Currency::Usd).await), usd(50));
    assert_eq!(entry_count(&pool).await, 2);
    assert!(matches!(
        wallet
            .open_account(&AccountId(String::from("cny")), Currency::Cny)
            .await,
        Err(FundingError::Rejected(
            FundingRejection::UnsupportedCurrency
        ))
    ));
    assert_ledger(&pool).await;
}

#[tokio::test]
async fn the_service_connects_and_migrates_postgres() {
    let Some(url) = database_url() else { return };
    let wallet = ok(relay_server::billing::connect(&url).await);
    assert!(matches!(
        wallet
            .balance(&AccountId(String::from("missing")), Currency::Usd)
            .await,
        Err(WalletError::Storage(PostgresError::MissingBalance))
    ));
}
