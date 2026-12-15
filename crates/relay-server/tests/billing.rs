#![deny(warnings)]

#[path = "billing/receipts.rs"]
mod receipts;

use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;

use billing::errors::{BillingRejection, FundingError, FundingRejection, WalletError};
use billing::model::{
    Credited, Direction, Entry, EntryRef, LedgerAccount, Opened, PendingHold, PricingBasis,
    SellingPriceVersionId, TokenPrices,
};
use billing::ports::Wallet;
use billing_domain::{check_ledger, AccountFunds, CurrencyFunds, InvariantViolation};
use billing_memory::ManualClock;
use billing_postgres::{HoldUsageLookup, PostgresError, PostgresWallet, ResolvedHoldUsage};
use kernel::model::{
    AccountId, ChannelId, CreditId, Currency, CustomerType, KeyId, ModelId, Money, RequestId,
    UnixMillis,
};
use relay_server::billing::{
    scan_holds_once, scan_holds_once_with_lookup as scan_lu, spawn_hold_scanner, ActiveHolds,
    InstanceLock,
};
use sqlx::postgres::PgPoolOptions;
use sqlx::{Connection, PgConnection, PgPool, Row};
use tokio::{sync::Notify, time::timeout};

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

#[derive(Clone)]
struct SchemaName(String);

impl SchemaName {
    fn new(raw: String) -> Self {
        let bytes = raw.as_bytes();
        let valid = bytes
            .first()
            .is_some_and(|b| b.is_ascii_alphabetic() || *b == b'_')
            && bytes
                .iter()
                .all(|b| b.is_ascii_alphanumeric() || *b == b'_');
        assert!(valid, "invalid schema identifier: {raw:?}");
        Self(raw)
    }
}

struct SchemaGuard {
    url: String,
    schema: Option<SchemaName>,
    pool: Option<PgPool>,
}

impl SchemaGuard {
    async fn cleanup(mut self) {
        if let Some(pool) = self.pool.take() {
            pool.close().await;
        }
        let mut admin = ok(PgConnection::connect(&self.url).await);
        {
            let schema = self.schema.as_ref().expect("active schema");
            assert!(ok(schema_exists(&mut admin, schema).await));
            ok(if take_fail_drop(schema) {
                Err(sqlx::Error::Protocol(String::from("injected drop failure")))
            } else {
                drop_schema(&mut admin, schema).await
            });
            assert!(!ok(schema_exists(&mut admin, schema).await));
        }
        self.schema = None;
        ok(admin.close().await);
    }
}

impl Drop for SchemaGuard {
    fn drop(&mut self) {
        if let Some(schema) = self.schema.take() {
            let (url, pool) = (std::mem::take(&mut self.url), self.pool.take());
            if let Ok(handle) = std::thread::Builder::new().spawn(move || {
                if let Ok(rt) = tokio::runtime::Builder::new_current_thread()
                    .enable_all()
                    .build()
                {
                    rt.block_on(async move {
                        if let Some(pool) = pool {
                            let _ = timeout(Duration::from_secs(5), pool.close()).await;
                        }
                        let _ = timeout(Duration::from_secs(10), async {
                            if let Ok(mut admin) = PgConnection::connect(&url).await {
                                let _ = drop_schema(&mut admin, &schema).await;
                                let _ = admin.close().await;
                            }
                        })
                        .await;
                    });
                }
            }) {
                let _ = handle.join();
            }
        }
    }
}

fn next_schema() -> SchemaName {
    static NEXT: AtomicU64 = AtomicU64::new(0);
    SchemaName::new(format!(
        "b{}_{:x}",
        std::process::id(),
        NEXT.fetch_add(1, Ordering::Relaxed)
    ))
}

static FAIL_DROP_SCHEMA: Mutex<Option<String>> = Mutex::new(None);

fn take_fail_drop(schema: &SchemaName) -> bool {
    FAIL_DROP_SCHEMA
        .lock()
        .unwrap_or_else(PoisonError::into_inner)
        .take_if(|name| name == &schema.0)
        .is_some()
}

async fn drop_schema(admin: &mut PgConnection, schema: &SchemaName) -> sqlx::Result<()> {
    let sql = format!("DROP SCHEMA IF EXISTS {} CASCADE", schema.0);
    sqlx::query(sqlx::AssertSqlSafe(sql)).execute(admin).await?;
    Ok(())
}

async fn schema_exists(admin: &mut PgConnection, schema: &SchemaName) -> sqlx::Result<bool> {
    sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM pg_catalog.pg_namespace WHERE nspname = $1)")
        .bind(&schema.0)
        .fetch_one(admin)
        .await
}

async fn schema_pool(url: &str) -> (SchemaGuard, PgPool) {
    let schema = next_schema();
    let search_path = format!("SET search_path TO {}", schema.0);
    let mut admin = ok(PgConnection::connect(url).await);
    let create = format!("CREATE SCHEMA {}", schema.0);
    ok(sqlx::query(sqlx::AssertSqlSafe(create))
        .execute(&mut admin)
        .await);
    let mut guard = SchemaGuard {
        url: String::from(url),
        schema: Some(schema),
        pool: None,
    };
    ok(admin.close().await);
    let pool = ok(PgPoolOptions::new()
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
        .await);
    guard.pool = Some(pool.clone());
    (guard, pool)
}

async fn store(url: &str, now: u64) -> (SchemaGuard, PostgresWallet<ManualClock>, PgPool) {
    let (guard, pool) = schema_pool(url).await;
    ok(PostgresWallet::<ManualClock>::migrate(&pool).await);
    let wallet = PostgresWallet::new(pool.clone(), ManualClock::new(UnixMillis(now)));
    (guard, wallet, pool)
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
        available: i128::from(row.get::<i64, _>("available")),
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
        available: row.get::<i64, _>("available"),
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
        basis: None,
    }
}

fn test_basis() -> PricingBasis {
    let prices = TokenPrices {
        input: usd(2),
        cached_input: usd(1),
        output: usd(10),
    };
    PricingBasis {
        channel: ChannelId(String::from("ch-1")),
        model: ModelId(String::from("gpt")),
        price: SellingPriceVersionId(String::from("sv-1")),
        cost: prices,
        selling: prices,
        customer: CustomerType::Stable,
        at: UnixMillis(10),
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
    let (schema, wallet, pool) = store(&url, 10).await;
    let (account, key, request) = ids("settle");
    ok(wallet.open_account(&account, Currency::Usd).await);
    ok(wallet
        .credit(&account, &CreditId(String::from("settle-credit")), usd(100))
        .await);
    let hold = ok(wallet.hold(&account, &request, &key, None, usd(30)).await);
    ok(wallet
        .settle(&account, &request, &hold, usd(20), &test_basis())
        .await);
    assert_eq!(
        ok(wallet.balance(&account, Currency::Usd).await).minor_units,
        80
    );
    assert_eq!(hold_state(&pool, &account, &request).await, "settled");
    assert_eq!(revenue(&pool).await, 20);
    assert_ledger(&pool).await;
    schema.cleanup().await;
}

#[tokio::test]
async fn a_released_hold_is_written_to_postgres() {
    let Some(url) = database_url() else { return };
    let (schema, wallet, pool) = store(&url, 20).await;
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
    assert_eq!(
        ok(wallet.balance(&account, Currency::Usd).await).minor_units,
        100
    );
    assert_eq!(hold_state(&pool, &account, &request).await, "released");
    assert_eq!(revenue(&pool).await, 0);
    assert_ledger(&pool).await;
    schema.cleanup().await;
}

#[tokio::test]
async fn opening_an_account_and_crediting_it_lands_in_postgres() {
    let Some(url) = database_url() else { return };
    let (schema, wallet, pool) = store(&url, 30).await;
    let account = AccountId(String::from("funding"));
    assert_eq!(
        ok(wallet.open_account(&account, Currency::Usd).await),
        Opened::Created
    );
    assert_eq!(
        ok(wallet.open_account(&account, Currency::Usd).await),
        Opened::AlreadyOpen
    );
    assert_eq!(
        ok(wallet.balance(&account, Currency::Usd).await).minor_units,
        0
    );
    let credit = CreditId(String::from("funding-credit"));
    assert_eq!(
        ok(wallet.credit(&account, &credit, usd(50)).await),
        Credited::Applied
    );
    assert_eq!(
        ok(wallet.credit(&account, &credit, usd(50)).await),
        Credited::AlreadyApplied
    );
    assert_eq!(
        ok(wallet.balance(&account, Currency::Usd).await).minor_units,
        50
    );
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
    schema.cleanup().await;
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
    let (w, pool) = ok(relay_server::billing::connect_with_pool(&url).await);
    let one: i32 = ok(sqlx::query_scalar("SELECT 1").fetch_one(&pool).await);
    assert_eq!(one, 1);
    let r = w.balance(&AccountId("missing".into()), Currency::Usd).await;
    let is_miss = matches!(r, Err(WalletError::Storage(PostgresError::MissingBalance)));
    assert!(is_miss);
    pool.close().await;
}

#[tokio::test]
async fn drop_cleans_up_schema_when_cleanup_panics() {
    let Some(url) = database_url() else { return };
    let (guard, _) = schema_pool(&url).await;
    let schema = guard.schema.as_ref().expect("active schema").clone();
    *FAIL_DROP_SCHEMA
        .lock()
        .unwrap_or_else(PoisonError::into_inner) = Some(schema.0.clone());
    let joined = tokio::spawn(guard.cleanup()).await;
    let leftover = take_fail_drop(&schema);
    assert!(joined.expect_err("cleanup should panic").is_panic());
    assert!(!leftover);
    let mut admin = ok(PgConnection::connect(&url).await);
    assert!(!ok(schema_exists(&mut admin, &schema).await));
    ok(admin.close().await);
}
type LookupResult = Result<Option<ResolvedHoldUsage>, &'static str>;
struct TestLookup(PricingBasis, Option<(Arc<Notify>, Arc<Notify>)>);
impl HoldUsageLookup for TestLookup {
    type Error = &'static str;
    async fn lookup(&self, p: &PendingHold, _: Option<&PricingBasis>) -> LookupResult {
        let amount = usd(match p.request.0.as_str() {
            "ext" => 40,
            "zero" => 0,
            "err" => return Err("upstream_down"),
            "ov" => {
                if let Some((en, rl)) = &self.1 {
                    en.notify_one();
                    rl.notified().await;
                }
                40
            }
            _ => return Ok(None),
        });
        Ok(Some(ResolvedHoldUsage {
            amount,
            basis: self.0.clone(),
        }))
    }
}
#[tokio::test]
async fn hold_scanner_settles_new_work_after_a_successful_cycle() {
    use relay_server::chat::NoLimitReport;

    let url = database_url().expect("scanner regression requires PostgreSQL");
    let (schema, pool) = schema_pool(&url).await;
    let name = &schema.schema.as_ref().expect("schema").0;
    let sep = if url.contains('?') { '&' } else { '?' };
    let scoped = format!("{url}{sep}options=-c%20search_path%3D{name}");
    let lock = ok(InstanceLock::try_acquire(&scoped, InstanceLock::DEFAULT_TTL).await)
        .expect("exclusive lease");
    let fenced = ok(lock
        .connect_wallet_with_clock(ManualClock::new(UnixMillis(10)))
        .await);
    let wallet = fenced.wallet();
    let (account, key, first) = ids("repeat");
    ok(wallet.open_account(&account, Currency::Usd).await);
    ok(wallet
        .credit(&account, &CreditId("repeat-credit".into()), usd(100))
        .await);
    let prepare = async |request: &RequestId, amount| {
        let hold = ok(wallet.hold(&account, request, &key, None, usd(40)).await);
        ok(wallet
            .record_hold_settlement(&account, request, &hold, usd(amount), &test_basis())
            .await);
    };
    let deadline = Duration::from_secs(5);
    let wait_settled = async |request: &RequestId| {
        timeout(deadline, async {
            while hold_state(&pool, &account, request).await == "open" {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .unwrap_or_else(|_| panic!("scanner did not process {}", request.0));
        assert_eq!(hold_state(&pool, &account, request).await, "settled");
    };
    prepare(&first, 35).await;
    let pending = RequestId("no-receipt".into());
    let hold = ok(wallet.hold(&account, &pending, &key, None, usd(10)).await);
    let mut gate = ok(pool.begin().await);
    ok(
        sqlx::query("LOCK TABLE relay_dispatches IN ACCESS EXCLUSIVE MODE")
            .execute(&mut *gate)
            .await,
    );
    let (stop, shutdown) = tokio::sync::oneshot::channel::<()>();
    let scanner = spawn_hold_scanner(
        fenced,
        ActiveHolds::default(),
        ManualClock::new(UnixMillis(3_600_011)),
        NoLimitReport,
        Duration::from_millis(10),
        shutdown,
    );
    wait_settled(&first).await;
    assert_eq!(hold_state(&pool, &account, &pending).await, "open");
    ok(gate.rollback().await);
    ok(wallet.release(&account, &pending, &hold).await);
    assert_eq!(revenue(&pool).await, 35);
    let second = RequestId("second-cycle".into());
    prepare(&second, 45).await;
    wait_settled(&second).await;
    ok(stop.send(()));
    ok(ok(timeout(deadline, scanner).await));
    let totals = funds(&pool).await;
    assert_eq!((totals.available, totals.held, totals.revenue), (20, 0, 80));
    assert_ledger(&pool).await;
    lock.release().await;
    schema.cleanup().await;
}

async fn lease_expires_at_us(pool: &PgPool) -> i64 {
    ok(sqlx::query_scalar(
        "SELECT (EXTRACT(EPOCH FROM expires_at) * 1000000)::BIGINT FROM relay_instance_lease WHERE id = 1",
    )
    .fetch_one(pool)
    .await)
}

async fn has_blocked_lease_waiter(blocker: &mut PgConnection, schema: &str) -> bool {
    ok(sqlx::query_scalar(
        "SELECT EXISTS(
            SELECT 1 FROM pg_locks l
            JOIN pg_class c ON c.oid = l.relation
            JOIN pg_namespace n ON n.oid = c.relnamespace
            WHERE n.nspname = $1 AND c.relname = 'relay_instance_lease'
              AND l.mode = 'RowExclusiveLock' AND NOT l.granted
              AND pg_backend_pid() = ANY(pg_blocking_pids(l.pid))
        )",
    )
    .bind(schema)
    .fetch_one(blocker)
    .await)
}

async fn db_past_us(pool: &PgPool, target_us: i64) -> bool {
    ok(sqlx::query_scalar(
        "SELECT clock_timestamp() > to_timestamp($1::DOUBLE PRECISION / 1000000.0)",
    )
    .bind(target_us)
    .fetch_one(pool)
    .await)
}

async fn wait_lease_renewed(pool: &PgPool, previous: i64, limit: Duration) -> i64 {
    ok(timeout(limit, async {
        loop {
            let current = lease_expires_at_us(pool).await;
            if current > previous {
                return current;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await)
}

async fn verify_transient_lease_block_and_recovery(
    pool: &PgPool,
    schema: &str,
    ttl: Duration,
) -> i64 {
    let initial = lease_expires_at_us(pool).await;
    let synced = wait_lease_renewed(pool, initial, ttl + Duration::from_secs(2)).await;
    let mut blocked = ok(pool.begin().await);
    let lease_table = sqlx::query("LOCK TABLE relay_instance_lease IN ACCESS EXCLUSIVE MODE");
    ok(lease_table.execute(&mut *blocked).await);
    ok(timeout(ttl, async {
        while !has_blocked_lease_waiter(&mut blocked, schema).await {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await);
    let op_limit = (ttl / 5).min(Duration::from_secs(5));
    tokio::time::sleep(op_limit + Duration::from_millis(50)).await;
    ok(blocked.rollback().await);
    wait_lease_renewed(pool, synced, ttl + Duration::from_secs(2)).await
}

async fn wait_db_past_us(pool: &PgPool, target_us: i64, limit: Duration) {
    ok(timeout(limit, async {
        while !db_past_us(pool, target_us).await {
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
    })
    .await);
}

#[tokio::test]
async fn fenced_wallet_survives_a_blocked_renewal_and_the_next_lease_deadline() {
    let Some(url) = database_url() else { return };
    let ttl = Duration::from_secs(4);
    let (schema, pool) = schema_pool(&url).await;
    let scoped = lease_test_url(&url, &schema);
    let sname = &schema.schema.as_ref().expect("schema").0;
    let lock = ok(InstanceLock::try_acquire(&scoped, ttl).await).expect("lock");
    assert!(ok(InstanceLock::try_acquire(&scoped, ttl).await).is_none());
    let c0 = || ManualClock::new(UnixMillis(1_000));
    let fenced = ok(lock.connect_wallet_with_clock(c0()).await);
    assert_eq!(format!("{:?}", fenced.clone()), "FencedWallet(..)");
    let (wallet, rogue) = (fenced.wallet(), PostgresWallet::new(pool.clone(), c0()));
    let recovered_exp = verify_transient_lease_block_and_recovery(&pool, sname, ttl).await;
    let acct = AccountId("renewal".into());
    ok(wallet.open_account(&acct, Currency::Usd).await);
    assert!(rogue
        .credit(&acct, &CreditId("rg".into()), usd(1))
        .await
        .is_err());
    wait_db_past_us(&pool, recovered_exp, ttl + Duration::from_secs(2)).await;
    assert!(lease_expires_at_us(&pool).await > recovered_exp);
    ok(lock.ensure_live().await);
    ok(wallet
        .credit(&acct, &CreditId("renewed".into()), usd(800))
        .await);
    assert_eq!(
        ok(wallet.balance(&acct, Currency::Usd).await).minor_units,
        800
    );
    lock.release().await;
    schema.cleanup().await;
}

#[tokio::test]
async fn hold_scanner_settles_overdraft_releases_expired_and_skips_active() {
    use relay_server::chat::NoLimitReport as Nr;
    use BillingRejection::OverdraftLimitExceeded as Ode;
    let Some(url) = database_url() else { return };
    let (t0, hour, ttl) = (1_000_u64, 3_600_000_u64, InstanceLock::DEFAULT_TTL);
    let (schema, pool) = schema_pool(&url).await;
    let scoped = lease_test_url(&url, &schema);
    let lock = ok(InstanceLock::try_acquire(&scoped, ttl).await).expect("lock");
    let c0 = || ManualClock::new(UnixMillis(t0));
    let fenced = ok(lock.connect_wallet_with_clock(c0()).await);
    let wallet = fenced.wallet();
    let (acct, key) = (AccountId("scan".into()), KeyId("ks".into()));
    let (cid, big) = (|s: &str| CreditId(s.into()), usd(6_000_000_000));
    ok(wallet.open_account(&acct, Currency::Usd).await);
    ok(wallet.credit(&acct, &cid("sc-1"), usd(800)).await);
    let reqs = ["act", "act-res", "exp", "od", "ext", "zero", "err"].map(|s| RequestId(s.into()));
    let (mut hs, basis) = (Vec::new(), test_basis());
    for rq in &reqs {
        hs.push(ok(wallet.hold(&acct, rq, &key, None, usd(100)).await));
    }
    let rec = wallet.record_hold_settlement(&acct, &reqs[1], &hs[1], usd(50), &basis);
    ok(rec.await);
    let (active, ro) = (ActiveHolds::default(), &reqs[3]);
    active.insert(acct.clone(), reqs[0].clone());
    active.insert(acct.clone(), reqs[1].clone());
    let od = wallet.settle(&acct, ro, &hs[3], big, &basis).await;
    assert!(matches!(od, Err(WalletError::Rejected(Ode))), "{od:?}");
    let r2 = ok(scan_holds_once(&fenced, &active, UnixMillis(t0 + 2 * hour), &Nr).await);
    assert_eq!((r2.scanned, r2.settled, r2.released_expired), (7, 0, 0));
    assert_eq!(r2.kept_pending, 5);
    assert!(matches!(
        r2.alerts.as_slice(),
        [billing_postgres::ScanAlert::SettleOverdraftExceeded {
            pending,
            amount,
            overdue_24h: false,
        }] if pending.request == reqs[3] && *amount == big
    ));
    let (lk, t25) = (TestLookup(basis.clone(), None), UnixMillis(t0 + 25 * hour));
    let r25 = ok(scan_lu(&fenced, &active, &lk, t25, &Nr).await);
    assert_eq!((r25.scanned, r25.settled, r25.kept_pending), (7, 1, 2));
    assert_eq!((r25.released_zero_usage, r25.released_expired), (1, 1));
    let states = "open,open,released,open,settled,released,open";
    for (rq, want) in reqs.iter().zip(states.split(',')) {
        assert_eq!(hold_state(&pool, &acct, rq).await, want);
    }
    assert_eq!(r25.alerts.len(), 3);
    let (d5, r_ov) = (Duration::from_secs(5), RequestId("ov".into()));
    let _ = ok(wallet.hold(&acct, &r_ov, &key, None, usd(100)).await);
    let f2 = ok(lock.connect_wallet_with_clock(c0()).await);
    let (en, rl) = (Arc::new(Notify::new()), Arc::new(Notify::new()));
    let gt = TestLookup(basis, Some((Arc::clone(&en), Arc::clone(&rl))));
    let (f1, a1, a2) = (fenced.clone(), active.clone(), active.clone());
    let s1 = tokio::spawn(async move { scan_lu(&f1, &a1, &gt, t25, &Nr).await });
    ok(timeout(d5, en.notified()).await);
    let s2 = tokio::spawn(async move { scan_holds_once(&f2, &a2, t25, &Nr).await });
    tokio::time::sleep(Duration::from_millis(50)).await;
    assert!(!s2.is_finished() && hold_state(&pool, &acct, &r_ov).await == "open");
    rl.notify_one();
    let _ = ok(ok(ok(timeout(d5, s1).await)));
    let _ = ok(ok(ok(timeout(d5, s2).await)));
    assert_eq!(hold_state(&pool, &acct, &r_ov).await, "settled");
    ok(wallet.credit(&acct, &cid("sc-2"), big).await);
    let cm = || ManualClock::new(UnixMillis(t25.0 + hour));
    let (f0, a0) = (fenced.clone(), active.clone());
    let s0 = spawn_hold_scanner(f0, a0, cm(), Nr, Duration::ZERO, std::future::ready(()));
    assert!(ok(timeout(d5, s0).await).is_ok() && hold_state(&pool, &acct, ro).await == "open");
    let (tx, rx) = tokio::sync::oneshot::channel::<()>();
    let (ms, wait) = (Duration::from_millis(10), async move { drop(rx.await) });
    let bg = spawn_hold_scanner(fenced, active, cm(), Nr, ms, wait);
    for _ in 0..200 {
        if hold_state(&pool, &acct, ro).await == "settled" {
            break;
        }
        tokio::time::sleep(Duration::from_millis(15)).await;
    }
    let _ = tx.send(());
    assert!(ok(timeout(d5, bg).await).is_ok() && hold_state(&pool, &acct, ro).await == "settled");
    assert_ledger(&pool).await;
    lock.release().await;
    assert!(wallet.credit(&acct, &cid("post"), usd(1)).await.is_err());
    let lock2 = ok(InstanceLock::try_acquire(&scoped, ttl).await).expect("lock2");
    let w2 = ok(lock2.connect_wallet().await).wallet();
    assert!(ok(w2.balance(&acct, Currency::Usd).await).minor_units > 0);
    drop(lock2);
    assert!(w2.credit(&acct, &cid("drop"), usd(1)).await.is_err());
    schema.cleanup().await;
}

fn lease_test_url(url: &str, schema: &SchemaGuard) -> String {
    let sname = &schema.schema.as_ref().expect("schema").0;
    let sep = if url.contains('?') { '&' } else { '?' };
    format!("{url}{sep}options=-c%20search_path%3D{sname}")
}

#[tokio::test]
async fn renewal_notifies_after_local_deadline_but_not_transient_failure() {
    let Some(url) = database_url() else { return };
    let (schema, pool) = schema_pool(&url).await;
    let scoped = lease_test_url(&url, &schema);
    let ttl = Duration::from_secs(6);
    let lock = ok(InstanceLock::try_acquire(&scoped, ttl).await).expect("lock");
    let mut blocked = ok(pool.begin().await);
    ok(
        sqlx::query("LOCK TABLE relay_instance_lease IN ACCESS EXCLUSIVE MODE")
            .execute(&mut *blocked)
            .await,
    );
    assert!(timeout(Duration::from_secs(4), lock.wait_lost())
        .await
        .is_err());
    ok(blocked.rollback().await);
    tokio::time::sleep(Duration::from_secs(1)).await;
    ok(lock.ensure_live().await);
    assert!(timeout(Duration::from_secs(2), lock.wait_lost())
        .await
        .is_err());
    let mut blocked = ok(pool.begin().await);
    ok(
        sqlx::query("LOCK TABLE relay_instance_lease IN ACCESS EXCLUSIVE MODE")
            .execute(&mut *blocked)
            .await,
    );
    ok(timeout(ttl + Duration::from_secs(2), lock.wait_lost()).await);
    ok(blocked.rollback().await);
    assert!(lock.ensure_live().await.is_err());
    lock.release().await;
    let successor = ok(InstanceLock::try_acquire(&scoped, ttl).await).expect("successor");
    successor.release().await;
    schema.cleanup().await;
}

#[tokio::test]
async fn pending_settlement_recovers_after_storage_failure() {
    use relay_server::billing::PersistingWallet;
    use relay_server::chat::{JsonReport, NoLimitReport as Nr};
    let Some(url) = database_url() else { return };
    let (schema, pool) = schema_pool(&url).await;
    let scoped = lease_test_url(&url, &schema);
    let lock = ok(InstanceLock::try_acquire(&scoped, Duration::from_secs(30)).await).expect("lock");
    let fenced = ok(lock.connect_wallet().await);
    let (raw, active, basis) = (fenced.wallet(), ActiveHolds::default(), test_basis());
    let wallet = PersistingWallet::fenced(&fenced, active.clone());
    let (pending, (account, key, request)) = (wallet.pending(), ids("pending"));
    ok(raw.open_account(&account, Currency::Usd).await);
    let fid = CreditId("fund".into());
    ok(raw.credit(&account, &fid, usd(100)).await);
    let hold = ok(wallet.hold(&account, &request, &key, None, usd(40)).await);
    let ex = |q| sqlx::query(q).execute(&pool);
    ok(ex("CREATE FUNCTION fail_pending() RETURNS trigger LANGUAGE plpgsql AS $fn$ BEGIN RAISE EXCEPTION 'injected storage failure'; END; $fn$").await);
    ok(ex("CREATE TRIGGER fail_pending BEFORE INSERT OR UPDATE ON hold_settlement_contexts FOR EACH ROW EXECUTE FUNCTION fail_pending()").await);
    let s1 = wallet.settle(&account, &request, &hold, usd(20), &basis);
    assert!(matches!(s1.await, Err(WalletError::Storage(_))));
    assert!(pending.len() == 1 && !pending.is_empty() && active.contains(&account, &request));
    assert_eq!(ok(raw.held(&account, &request).await), usd(40));
    ok(ex("DROP TRIGGER fail_pending ON hold_settlement_contexts").await);
    ok(ex("CREATE TRIGGER fail_charge BEFORE UPDATE ON holds FOR EACH ROW EXECUTE FUNCTION fail_pending()").await);
    wallet.retry(&Nr).await;
    let ctx = ok(raw.hold_settlement_context(&account, &request).await).expect("context");
    assert_eq!(
        (ctx.resolved_amount, ctx.basis),
        (Some(usd(20)), basis.clone())
    );
    ok(ex("DROP TRIGGER fail_charge ON holds").await);
    wallet.retry(&Nr).await;
    assert!(pending.is_empty() && !active.contains(&account, &request));
    let bal = || raw.balance(&account, Currency::Usd);
    assert_eq!(ok(bal().await).minor_units, 80);
    wallet.retry(&Nr).await;
    assert_eq!(ok(bal().await).minor_units, 80);
    let s2 = wallet.settle(&account, &request, &hold, usd(20), &basis);
    assert!(s2.await.is_err());
    let output = Arc::new(Mutex::new(Vec::new()));
    let report = JsonReport::new(PendingReportWriter(Arc::clone(&output)));
    wallet.retry(&report).await;
    assert!(pending.is_empty());
    check_pending_rejections(&wallet, &raw, (&account, &key, &basis), &report).await;
    let first = output.lock().unwrap().clone();
    let logs = String::from_utf8(first.clone()).unwrap();
    for rejection in ["AlreadySettled", "AlreadyReleased", "HoldMismatch"] {
        assert!(logs.contains(rejection), "{logs}");
    }
    for line in logs.lines() {
        let event: serde_json::Value = serde_json::from_str(line).unwrap();
        assert_eq!(event["account"], account.0);
        assert!(line.contains("pending_permanent"));
    }
    wallet.retry(&report).await;
    assert_eq!(*output.lock().unwrap(), first);
    assert_eq!(ok(bal().await).minor_units, 80);
    lock.release().await;
    let s3 = wallet.settle(&account, &request, &hold, usd(20), &basis);
    assert!(s3.await.is_err());
    schema.cleanup().await;
}
async fn check_pending_rejections(
    wallet: &relay_server::billing::PersistingWallet,
    raw: &PostgresWallet<relay_server::billing::SystemClock>,
    (account, key, basis): (&AccountId, &KeyId, &PricingBasis),
    report: &relay_server::chat::JsonReport,
) {
    let pending = wallet.pending();
    for (label, released) in [("released", true), ("mismatch", false)] {
        let req = RequestId(label.into());
        let id = ok(wallet.hold(account, &req, key, None, usd(10)).await);
        let bad = if released {
            ok(raw.release(account, &req, &id).await);
            id.clone()
        } else {
            billing::model::HoldId("invalid".into())
        };
        let err = wallet.settle(account, &req, &bad, usd(5), basis).await;
        assert!(matches!(
            err,
            Err(WalletError::Rejected(
                BillingRejection::AlreadyReleased | BillingRejection::HoldMismatch
            ))
        ));
        wallet.retry(report).await;
        assert!(pending.is_empty());
        if !released {
            ok(raw.release(account, &req, &id).await);
        }
    }
}
struct PendingReportWriter(Arc<Mutex<Vec<u8>>>);
impl std::io::Write for PendingReportWriter {
    fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
        self.0.lock().unwrap().extend_from_slice(bytes);
        Ok(bytes.len())
    }
    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

#[tokio::test]
async fn settle_cancelled_waiting_for_lock_stays_pending_and_recovers_on_retry() {
    use relay_server::billing::PersistingWallet;
    use relay_server::chat::{JsonReport, NoLimitReport as Nr};
    let Some(url) = database_url() else { return };
    let (schema, pool) = schema_pool(&url).await;
    let scoped = lease_test_url(&url, &schema);
    let (d5, t0) = (Duration::from_secs(5), 1_000_u64);
    let lock = ok(InstanceLock::try_acquire(&scoped, Duration::from_secs(30)).await).expect("lock");
    let fenced = ok(lock
        .connect_wallet_with_clock(ManualClock::new(UnixMillis(t0)))
        .await);
    let (raw, active, basis) = (fenced.wallet(), ActiveHolds::default(), test_basis());
    let wallet = PersistingWallet::fenced(&fenced, active.clone());
    let (acct, key) = (AccountId("lk-a".into()), KeyId("lk-k".into()));
    let (r_blk, r_can) = (RequestId("ov".into()), RequestId("zz-can".into()));
    ok(raw.open_account(&acct, Currency::Usd).await);
    ok(raw.credit(&acct, &CreditId("lk-c".into()), usd(200)).await);
    let _ = ok(raw.hold(&acct, &r_blk, &key, None, usd(50)).await);
    let hold = ok(wallet.hold(&acct, &r_can, &key, None, usd(40)).await);
    active.insert(acct.clone(), r_can.clone());
    let (en, rl) = (Arc::new(Notify::new()), Arc::new(Notify::new()));
    let gt = TestLookup(basis.clone(), Some((Arc::clone(&en), Arc::clone(&rl))));
    let (f1, a1, t25) = (
        fenced.clone(),
        active.clone(),
        UnixMillis(t0 + 25 * 3_600_000),
    );
    let scan = tokio::spawn(async move { scan_lu(&f1, &a1, &gt, t25, &Nr).await });
    ok(timeout(d5, en.notified()).await);
    let settle = wallet.settle(&acct, &r_can, &hold, usd(25), &basis);
    assert!(timeout(Duration::from_millis(50), settle).await.is_err());
    active.remove(&acct, &r_can);
    assert!(wallet.pending().len() == 1 && active.contains(&acct, &r_can));
    assert_eq!(hold_state(&pool, &acct, &r_can).await, "open");
    let out = Arc::new(Mutex::new(Vec::new()));
    let rep = JsonReport::new(PendingReportWriter(Arc::clone(&out)));
    wallet.pending().report_unfinished(&rep);
    let logs = String::from_utf8(out.lock().unwrap().clone()).unwrap();
    assert!(logs.contains("pending_unfinished:25"), "{logs}");
    rl.notify_one();
    let _ = ok(ok(ok(timeout(d5, scan).await)));
    assert_eq!(hold_state(&pool, &acct, &r_can).await, "open");
    wallet.retry(&Nr).await;
    assert!(wallet.pending().is_empty() && !active.contains(&acct, &r_can));
    assert_eq!(hold_state(&pool, &acct, &r_can).await, "settled");
    assert_eq!(ok(raw.balance(&acct, Currency::Usd).await).minor_units, 135);
    assert_ledger(&pool).await;
    lock.release().await;
    schema.cleanup().await;
}

async fn check_invalid_permanent_rejections(
    wallet: &relay_server::billing::PersistingWallet,
    active: &ActiveHolds,
    (account, key, basis): (&AccountId, &KeyId, &PricingBasis),
    report: &relay_server::chat::JsonReport,
    pool: &sqlx::PgPool,
) {
    let pending = wallet.pending();
    let cny = Money {
        currency: Currency::Cny,
        minor_units: 10,
    };
    let req_cur = RequestId("perm-cur".into());
    let hold_cur = ok(wallet.hold(account, &req_cur, key, None, usd(20)).await);
    let err = wallet
        .settle(account, &req_cur, &hold_cur, cny, basis)
        .await;
    assert!(matches!(
        err,
        Err(WalletError::Rejected(BillingRejection::CurrencyMismatch))
    ));
    wallet.retry(report).await;
    assert!(pending.is_empty() && !active.contains(account, &req_cur));
    ok(wallet
        .settle(account, &req_cur, &hold_cur, usd(15), basis)
        .await);
    assert_eq!(hold_state(pool, account, &req_cur).await, "settled");
    assert!(pending.is_empty() && !active.contains(account, &req_cur));
    let req_ovf = RequestId("perm-ovf".into());
    let hold_ovf = ok(wallet.hold(account, &req_ovf, key, None, usd(20)).await);
    let err = wallet
        .settle(account, &req_ovf, &hold_ovf, usd(u64::MAX), basis)
        .await;
    assert!(matches!(
        err,
        Err(WalletError::Rejected(BillingRejection::Overflow))
    ));
    wallet.retry(report).await;
    assert!(pending.is_empty() && !active.contains(account, &req_ovf));
    ok(wallet.release(account, &req_ovf, &hold_ovf).await);
    let req_unsup = RequestId("perm-unsup".into());
    let hold_unsup = ok(wallet.hold(account, &req_unsup, key, None, usd(20)).await);
    let mut bad_basis = basis.clone();
    bad_basis.selling.input = cny;
    let err = wallet
        .settle(account, &req_unsup, &hold_unsup, usd(10), &bad_basis)
        .await;
    assert!(matches!(
        err,
        Err(WalletError::Rejected(BillingRejection::UnsupportedCurrency))
    ));
    wallet.retry(report).await;
    assert!(pending.is_empty() && !active.contains(account, &req_unsup));
    ok(wallet.release(account, &req_unsup, &hold_unsup).await);
    let req_missing = RequestId("perm-missing".into());
    let missing_hold = billing::model::HoldId("no-such-hold".into());
    let err = wallet
        .settle(account, &req_missing, &missing_hold, usd(5), basis)
        .await;
    assert!(matches!(
        err,
        Err(WalletError::Rejected(BillingRejection::HoldNotFound))
    ));
    wallet.retry(report).await;
    assert!(pending.is_empty() && !active.contains(account, &req_missing));
}

#[tokio::test]
async fn permanent_rejections_clear_pending_and_active_while_overdraft_remains() {
    use relay_server::billing::PersistingWallet;
    use relay_server::chat::JsonReport;
    let Some(url) = database_url() else { return };
    let (schema, pool) = schema_pool(&url).await;
    let scoped = lease_test_url(&url, &schema);
    let lock = ok(InstanceLock::try_acquire(&scoped, Duration::from_secs(30)).await).expect("lock");
    let fenced = ok(lock.connect_wallet().await);
    let (raw, active, basis) = (fenced.wallet(), ActiveHolds::default(), test_basis());
    let wallet = PersistingWallet::fenced(&fenced, active.clone());
    let (pending, (account, key, _)) = (wallet.pending(), ids("perm"));
    ok(raw.open_account(&account, Currency::Usd).await);
    ok(raw
        .credit(&account, &CreditId("perm-fund".into()), usd(100))
        .await);
    let output = Arc::new(Mutex::new(Vec::new()));
    let report = JsonReport::new(PendingReportWriter(Arc::clone(&output)));
    check_invalid_permanent_rejections(&wallet, &active, (&account, &key, &basis), &report, &pool)
        .await;
    let logs = String::from_utf8(std::mem::take(&mut *output.lock().unwrap())).unwrap();
    for variant in [
        "pending_permanent:CurrencyMismatch",
        "pending_permanent:Overflow",
        "pending_permanent:UnsupportedCurrency",
        "pending_permanent:HoldNotFound",
    ] {
        assert!(logs.contains(variant), "{logs}");
    }
    let req_od = RequestId("perm-od".into());
    let hold_od = ok(wallet.hold(&account, &req_od, &key, None, usd(20)).await);
    let big = usd(6_000_000_000);
    let err = wallet
        .settle(&account, &req_od, &hold_od, big, &basis)
        .await;
    assert!(matches!(
        err,
        Err(WalletError::Rejected(
            BillingRejection::OverdraftLimitExceeded
        ))
    ));
    wallet.retry(&report).await;
    assert!(pending.len() == 1 && !pending.is_empty() && active.contains(&account, &req_od));
    assert!(output.lock().unwrap().is_empty());
    assert_eq!(hold_state(&pool, &account, &req_od).await, "open");
    ok(raw
        .credit(&account, &CreditId("perm-topup".into()), big)
        .await);
    wallet.retry(&report).await;
    assert!(pending.is_empty() && !active.contains(&account, &req_od));
    assert_eq!(hold_state(&pool, &account, &req_od).await, "settled");
    assert_eq!(
        ok(raw.balance(&account, Currency::Usd).await).minor_units,
        85
    );
    assert_ledger(&pool).await;
    lock.release().await;
    schema.cleanup().await;
}

#[tokio::test]
async fn restart_recovers_confirmed_charge_when_context_write_failed() {
    use relay_server::billing::PersistingWallet;
    let Some(url) = database_url() else { return };
    let (schema, pool) = schema_pool(&url).await;
    let scoped = lease_test_url(&url, &schema);
    let ttl = Duration::from_secs(30);
    let lock = ok(InstanceLock::try_acquire(&scoped, ttl).await).expect("lease");
    let fenced = ok(lock.connect_wallet().await);
    let raw = fenced.wallet();
    let wallet = PersistingWallet::fenced(&fenced, ActiveHolds::default());
    let (a, k, r) = ids("restore");
    let mut basis = test_basis();
    basis.customer = CustomerType::Quality;
    basis.cost.cached_input = usd(103);
    basis.selling.input = usd(207);
    basis.selling.output = usd(304);
    ok(raw.open_account(&a, Currency::Usd).await);
    ok(raw.credit(&a, &CreditId("initial".into()), usd(200)).await);
    let hold = ok(wallet.hold(&a, &r, &k, None, usd(40)).await);
    let sql = |q| sqlx::query(q).execute(&pool);
    ok(sql("CREATE FUNCTION refuse_context() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN RAISE EXCEPTION 'context unavailable'; END; $$").await);
    ok(sql("CREATE TRIGGER refuse_context BEFORE INSERT ON hold_settlement_contexts FOR EACH ROW EXECUTE FUNCTION refuse_context()").await);
    let result = wallet.settle(&a, &r, &hold, usd(101), &basis).await;
    assert!(matches!(result, Err(WalletError::Storage(_))));
    assert!(ok(raw.hold_settlement_context(&a, &r).await).is_none());
    drop(wallet);
    lock.release().await;
    ok(sql("DROP TRIGGER refuse_context ON hold_settlement_contexts").await);
    let next = ok(InstanceLock::try_acquire(&scoped, ttl).await).expect("successor");
    let wallet = ok(next.connect_wallet().await).wallet();
    let saved = ok(wallet.hold_settlement_context(&a, &r).await).expect("confirmed amount lost");
    assert_eq!(saved.resolved_amount, Some(usd(101)));
    assert_eq!(saved.basis, basis);
    assert_eq!(ok(wallet.held(&a, &r).await), usd(40));
    let again = ok(next.connect_wallet().await).wallet();
    ok(again.settle(&a, &r, &hold, usd(101), &basis).await);
    assert_eq!(ok(wallet.balance(&a, Currency::Usd).await).minor_units, 99);
    assert_ledger(&pool).await;
    next.release().await;
    schema.cleanup().await;
}

#[tokio::test]
async fn scanner_retries_verified_zero_release_without_another_lookup() {
    use relay_server::chat::NoLimitReport;
    let Some(url) = database_url() else { return };
    let (schema, pool) = schema_pool(&url).await;
    let scoped = lease_test_url(&url, &schema);
    let lock =
        ok(InstanceLock::try_acquire(&scoped, Duration::from_secs(30)).await).expect("lease");
    let fenced = ok(lock.connect_wallet().await);
    let wallet = fenced.wallet();
    let (account, key, _) = ids("retry");
    let request = RequestId("zero".into());
    ok(wallet.open_account(&account, Currency::Usd).await);
    ok(wallet
        .credit(&account, &CreditId("fund".into()), usd(30))
        .await);
    let _ = ok(wallet.hold(&account, &request, &key, None, usd(30)).await);
    let sql = |q| sqlx::query(q).execute(&pool);
    ok(sql("CREATE FUNCTION refuse_close() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN RAISE EXCEPTION 'update failed'; END; $$").await);
    ok(sql("CREATE TRIGGER refuse_close BEFORE UPDATE ON holds FOR EACH ROW EXECUTE FUNCTION refuse_close()").await);
    let active = ActiveHolds::default();
    let now = UnixMillis(i64::MAX.unsigned_abs());
    let lookup = TestLookup(test_basis(), None);
    let first = ok(scan_lu(&fenced, &active, &lookup, now, &NoLimitReport).await);
    assert_eq!(first.kept_pending, 1);
    assert_eq!(hold_state(&pool, &account, &request).await, "open");
    ok(sql("DROP TRIGGER refuse_close ON holds").await);
    let retry = ok(scan_holds_once(&fenced, &active, now, &NoLimitReport).await);
    assert_eq!(retry.released_zero_usage, 1);
    assert_eq!(hold_state(&pool, &account, &request).await, "released");
    lock.release().await;
    schema.cleanup().await;
}

#[tokio::test]
async fn interrupted_release_blocks_charges_and_accepts_only_original_token() {
    use relay_server::billing::PersistingWallet;
    let Some(url) = database_url() else { return };
    let (schema, pool) = schema_pool(&url).await;
    let scoped = lease_test_url(&url, &schema);
    let ttl = Duration::from_secs(30);
    let lock = ok(InstanceLock::try_acquire(&scoped, ttl).await).expect("lease");
    let fenced = ok(lock.connect_wallet().await);
    let raw = fenced.wallet();
    let wallet = PersistingWallet::fenced(&fenced, ActiveHolds::default());
    let (a, k, r) = ids("release");
    ok(raw.open_account(&a, Currency::Usd).await);
    ok(raw.credit(&a, &CreditId("fund".into()), usd(300)).await);
    let hold = ok(wallet.hold(&a, &r, &k, None, usd(110)).await);
    let sql = |q| sqlx::query(q).execute(&pool);
    ok(sql("CREATE FUNCTION refuse_close() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN RAISE EXCEPTION 'update failed'; END; $$").await);
    ok(sql("CREATE TRIGGER refuse_close BEFORE UPDATE ON holds FOR EACH ROW EXECUTE FUNCTION refuse_close()").await);
    assert!(matches!(
        wallet.release(&a, &r, &hold).await,
        Err(WalletError::Storage(_))
    ));
    lock.release().await;
    ok(sql("DROP TRIGGER refuse_close ON holds").await);
    let next = ok(InstanceLock::try_acquire(&scoped, ttl).await).expect("successor");
    let fenced = ok(next.connect_wallet().await);
    let raw = fenced.wallet();
    let basis = test_basis();
    let charge = raw
        .record_hold_settlement(&a, &r, &hold, usd(37), &basis)
        .await;
    assert!(
        charge.is_err(),
        "a failed request must never become billable"
    );
    assert!(ok(raw.hold_settlement_context(&a, &r).await).is_none());
    assert!(raw.settle(&a, &r, &hold, usd(37), &basis).await.is_err());
    assert_eq!(ok(raw.held(&a, &r).await), usd(110));
    let wallet = PersistingWallet::fenced(&fenced, ActiveHolds::default());
    let wrong = billing::model::HoldId("wrong".into());
    assert!(matches!(
        wallet.release(&a, &r, &wrong).await,
        Err(WalletError::Rejected(BillingRejection::HoldMismatch))
    ));
    ok(wallet.release(&a, &r, &hold).await);
    assert!(matches!(
        wallet.release(&a, &r, &hold).await,
        Err(WalletError::Rejected(BillingRejection::AlreadyReleased))
    ));
    assert_eq!(ok(wallet.balance(&a, Currency::Usd).await).minor_units, 300);
    assert_ledger(&pool).await;
    next.release().await;
    schema.cleanup().await;
}

#[tokio::test]
async fn a_confirmed_charge_survives_release_and_conflicting_settlement_after_restart() {
    use relay_server::billing::PersistingWallet;
    let Some(url) = database_url() else { return };
    let (schema, pool) = schema_pool(&url).await;
    let scoped = lease_test_url(&url, &schema);
    let ttl = Duration::from_secs(30);
    let lock = ok(InstanceLock::try_acquire(&scoped, ttl).await).expect("lease");
    let fenced = ok(lock.connect_wallet().await);
    let raw = fenced.wallet();
    let wallet = PersistingWallet::fenced(&fenced, ActiveHolds::default());
    let (a, k, r) = ids("immutable");
    let basis = test_basis();
    let charge = usd(6_000_000_000);
    ok(raw.open_account(&a, Currency::Usd).await);
    ok(raw.credit(&a, &CreditId("fund".into()), usd(200)).await);
    let hold = ok(wallet.hold(&a, &r, &k, None, usd(40)).await);
    let failed = wallet.settle(&a, &r, &hold, charge, &basis).await;
    assert!(matches!(
        failed,
        Err(WalletError::Rejected(
            BillingRejection::OverdraftLimitExceeded
        ))
    ));
    lock.release().await;
    let successor = ok(InstanceLock::try_acquire(&scoped, ttl).await).expect("takeover");
    let fenced = ok(successor.connect_wallet().await);
    let wallet = PersistingWallet::fenced(&fenced, ActiveHolds::default());
    assert!(wallet.release(&a, &r, &hold).await.is_err());
    assert!(wallet
        .settle(&a, &r, &hold, usd(102), &basis)
        .await
        .is_err());
    assert!(
        wallet.pending().is_empty(),
        "amount conflict pinned active hold"
    );
    let mut wrong_price = basis.clone();
    wrong_price.price = SellingPriceVersionId("different".into());
    assert!(wallet
        .settle(&a, &r, &hold, charge, &wrong_price)
        .await
        .is_err());
    assert!(
        wallet.pending().is_empty(),
        "price conflict pinned active hold"
    );
    assert!(matches!(
        wallet.settle(&a, &r, &hold, charge, &basis).await,
        Err(WalletError::Rejected(
            BillingRejection::OverdraftLimitExceeded
        ))
    ));
    successor.release().await;
    let third = ok(InstanceLock::try_acquire(&scoped, ttl).await).expect("restart");
    let raw = ok(third.connect_wallet().await).wallet();
    assert!(raw.release(&a, &r, &hold).await.is_err());
    let saved = ok(raw.hold_settlement_context(&a, &r).await).expect("confirmed");
    assert_eq!(
        (saved.resolved_amount, &saved.basis),
        (Some(charge), &basis)
    );
    assert_eq!(ok(raw.held(&a, &r).await), usd(40));
    ok(raw.credit(&a, &CreditId("repay".into()), charge).await);
    ok(raw.settle(&a, &r, &hold, charge, &basis).await);
    assert_eq!(ok(raw.balance(&a, Currency::Usd).await).minor_units, 200);
    assert_ledger(&pool).await;
    third.release().await;
    schema.cleanup().await;
}
