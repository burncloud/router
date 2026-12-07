#![deny(warnings)]

use std::future::Future;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Mutex, PoisonError};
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
use relay_gateway::{ChannelFailed, Fault, MeterFailed, Report, Shortfall, UsageUnreadableRatio};
use relay_server::billing::{
    scan_holds_once, scan_holds_once_with_lookup, spawn_hold_scanner, ActiveHolds, InstanceLock,
};
use runtime::events::{HoldExpiredReleased, SettlementCapped, Stage, UsageUnreadable};
use sqlx::postgres::PgPoolOptions;
use sqlx::{Connection, PgConnection, PgPool, Row};
use tokio::time::timeout;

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

#[derive(Default)]
struct ScanLog(Mutex<Vec<HoldExpiredReleased>>, Mutex<Vec<Fault>>);

impl Report for ScanLog {
    fn usage_unreadable(&self, _: &UsageUnreadable) {}
    fn usage_unreadable_ratio(&self, _: &UsageUnreadableRatio) {}
    fn settlement_capped(&self, _: &SettlementCapped, _: Shortfall) {}
    fn meter_failed(&self, _: &MeterFailed) {}
    fn channel_failed(&self, _: &ChannelFailed) {}
    fn fault(&self, e: &Fault) {
        let mut out = self.1.lock().unwrap_or_else(PoisonError::into_inner);
        out.push(e.clone());
    }
    fn hold_expired_released(&self, e: &HoldExpiredReleased) {
        let mut out = self.0.lock().unwrap_or_else(PoisonError::into_inner);
        out.push(e.clone());
    }
}

struct TestLookup(PricingBasis);
impl HoldUsageLookup for TestLookup {
    type Error = &'static str;
    fn lookup(
        &self,
        pending: &PendingHold,
        _basis: Option<&PricingBasis>,
    ) -> impl Future<Output = Result<Option<ResolvedHoldUsage>, Self::Error>> + Send {
        let out = match pending.request.0.as_str() {
            "ext" => Ok(Some(ResolvedHoldUsage {
                amount: usd(40),
                basis: self.0.clone(),
            })),
            "zero" => Ok(Some(ResolvedHoldUsage {
                amount: usd(0),
                basis: self.0.clone(),
            })),
            "err" => Err("upstream_down"),
            _ => Ok(None),
        };
        std::future::ready(out)
    }
}

#[tokio::test]
async fn hold_scanner_settles_overdraft_releases_expired_and_skips_active() {
    let Some(url) = database_url() else { return };
    let (t0, hour, ttl) = (1_000_u64, 3_600_000_u64, Duration::from_millis(1_800));
    let (schema, pool) = schema_pool(&url).await;
    let sname = schema.schema.as_ref().expect("schema").0.clone();
    let sep = if url.contains('?') { '&' } else { '?' };
    let scoped = format!("{url}{sep}options=-c%20search_path%3D{sname}");
    let lock = ok(InstanceLock::try_acquire(&scoped, ttl).await).expect("lock acquired");
    assert!(ok(InstanceLock::try_acquire(&scoped, ttl).await).is_none());
    let c0 = || ManualClock::new(UnixMillis(t0));
    let fenced = ok(lock.connect_wallet_with_clock(c0()).await);
    assert_eq!(format!("{:?}", fenced.clone()), "FencedWallet(..)");
    let wallet = fenced.wallet();
    let rogue = PostgresWallet::new(pool.clone(), c0());
    let (acct, key) = (AccountId(String::from("scan")), KeyId(String::from("ks")));
    let (cid, big) = (|s: &str| CreditId(String::from(s)), usd(6_000_000_000));
    ok(wallet.open_account(&acct, Currency::Usd).await);
    assert!(rogue.credit(&acct, &cid("rg"), usd(1)).await.is_err());
    tokio::time::sleep(Duration::from_millis(1_950)).await;
    ok(wallet.credit(&acct, &cid("sc-1"), usd(800)).await);
    let req = |s: &str| RequestId(String::from(s));
    let (r_act, r_res, r_exp, r_od) = (req("act"), req("act-res"), req("exp"), req("od"));
    let (r_up, r_zero, r_err) = (req("ext"), req("zero"), req("err"));
    let _ = ok(wallet.hold(&acct, &r_act, &key, None, usd(100)).await);
    let h_res = ok(wallet.hold(&acct, &r_res, &key, None, usd(100)).await);
    let h_exp = ok(wallet.hold(&acct, &r_exp, &key, None, usd(100)).await);
    let h_od = ok(wallet.hold(&acct, &r_od, &key, None, usd(100)).await);
    let _ = ok(wallet.hold(&acct, &r_up, &key, None, usd(100)).await);
    let _ = ok(wallet.hold(&acct, &r_zero, &key, None, usd(100)).await);
    let _ = ok(wallet.hold(&acct, &r_err, &key, None, usd(100)).await);
    let basis = test_basis();
    let rec = wallet.record_hold_settlement(&acct, &r_res, &h_res, usd(50), &basis);
    ok(rec.await);
    let active = ActiveHolds::default();
    active.insert(acct.clone(), r_act.clone());
    active.insert(acct.clone(), r_res.clone());
    let od = wallet.settle(&acct, &r_od, &h_od, big, &basis).await;
    let Err(WalletError::Rejected(BillingRejection::OverdraftLimitExceeded)) = od else {
        panic!("expected overdraft rejection, got {od:?}");
    };
    let log = ScanLog::default();
    let r2 = ok(scan_holds_once(&fenced, &active, UnixMillis(t0 + 2 * hour), &log).await);
    let exp_n = log.0.lock().unwrap_or_else(PoisonError::into_inner).len();
    let g2 = (r2.scanned, r2.settled, r2.released_expired, exp_n);
    assert_eq!(g2, (7, 0, 0, 0));
    let lk = TestLookup(basis);
    let t25 = UnixMillis(t0 + 25 * hour);
    let r25 = ok(scan_holds_once_with_lookup(&fenced, &active, &lk, t25, &log).await);
    assert_eq!((r25.scanned, r25.settled), (7, 1));
    assert_eq!((r25.released_zero_usage, r25.released_expired), (1, 1));
    assert_eq!(hold_state(&pool, &acct, &r_act).await, "open");
    assert_eq!(hold_state(&pool, &acct, &r_res).await, "open");
    assert_eq!(hold_state(&pool, &acct, &r_up).await, "settled");
    assert_eq!(hold_state(&pool, &acct, &r_zero).await, "released");
    assert_eq!(hold_state(&pool, &acct, &r_err).await, "open");
    assert_eq!(hold_state(&pool, &acct, &r_exp).await, "released");
    assert_eq!(hold_state(&pool, &acct, &r_od).await, "open");
    {
        let exp = log.0.lock().unwrap_or_else(PoisonError::into_inner);
        assert_eq!((exp.len(), &exp[0].hold), (1, &h_exp));
        let faults = log.1.lock().unwrap_or_else(PoisonError::into_inner);
        assert!(faults.iter().all(|f| f.request.as_ref() != Some(&r_act)));
        assert!(faults.iter().all(|f| f.request.as_ref() != Some(&r_res)));
        let lk = |f: &Fault| f.request.as_ref() == Some(&r_err) && f.detail.contains("lookup:");
        assert!(faults.iter().any(lk));
        assert!(faults.iter().any(|f| {
            f.stage == Stage::Settle
                && f.request.as_ref() == Some(&r_od)
                && f.detail.contains("overdraft:6000000000:overdue=true")
        }));
    }
    ok(wallet.credit(&acct, &cid("sc-2"), big).await);
    let s = scoped.as_str();
    let ids = (s, &acct, &r_od, UnixMillis(t0 + 26 * hour), ttl);
    drive_scanner_and_release(fenced, lock, active, &pool, ids).await;
    schema.cleanup().await;
}

async fn drive_scanner_and_release(
    fenced: relay_server::billing::FencedWallet<ManualClock>,
    lock: InstanceLock,
    active: ActiveHolds,
    pool: &PgPool,
    ctx: (&str, &AccountId, &RequestId, UnixMillis, Duration),
) {
    let (scoped, acct, r_od, now, ttl) = ctx;
    let wallet = fenced.wallet();
    let stop_now = spawn_hold_scanner(
        fenced.clone(),
        active.clone(),
        ManualClock::new(now),
        ScanLog::default(),
        Duration::ZERO,
        std::future::ready(()),
    );
    ok(ok(timeout(Duration::from_secs(5), stop_now).await));
    assert_eq!(hold_state(pool, acct, r_od).await, "open");
    let (tx, rx) = tokio::sync::oneshot::channel::<()>();
    let handle = spawn_hold_scanner(
        fenced,
        active,
        ManualClock::new(now),
        ScanLog::default(),
        Duration::from_millis(10),
        async move {
            drop(rx.await);
        },
    );
    ok(timeout(Duration::from_secs(5), async {
        while hold_state(pool, acct, r_od).await != "settled" {
            tokio::time::sleep(Duration::from_millis(15)).await;
        }
    })
    .await);
    let _ = tx.send(());
    ok(ok(timeout(Duration::from_secs(5), handle).await));
    assert_ledger(pool).await;
    lock.release().await;
    let post = wallet.credit(acct, &CreditId("post".into()), usd(1)).await;
    assert!(post.is_err());
    let lock2 = ok(InstanceLock::try_acquire(scoped, ttl).await).expect("lock2");
    let w2 = ok(lock2.connect_wallet().await).wallet();
    assert!(ok(w2.balance(acct, Currency::Usd).await).minor_units > 0);
    drop(lock2);
    let after_drop = w2.credit(acct, &CreditId("drop".into()), usd(1)).await;
    assert!(after_drop.is_err());
}
