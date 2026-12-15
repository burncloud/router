#![forbid(unsafe_code)]
#![deny(warnings)]

#[path = "admin/receipts.rs"]
mod receipts;

use std::error::Error;
use std::future::Future;
use std::hash::BuildHasher;
use std::io::{self, Write};
use std::net::SocketAddr;
use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;

use billing::errors::{BillingRejection, FundingError, WalletError};
use billing::model::{
    Credited, Direction, DiscountVersionId, Entry, EntryRef, HoldId, KeyCap, LedgerAccount,
    OfficialPriceVersionId, Opened, PendingHold, PricingBasis, SellingPriceVersion,
    SellingPriceVersionId, TokenPrices,
};
use billing::ports::{Funding, Wallet};
use billing_domain::{check_ledger, AccountFunds, CurrencyFunds, InvariantViolation};
use billing_postgres::PostgresWallet;
use identity::errors::KeyLifecycleError;
use identity::model::{IssuedKey, Principal};
use identity::ports::{ApiKeys, KeyLifecycle};
use kernel::model::{
    AccountId, ChannelId, CreditId, Currency, CustomerType, KeyId, ModelId, Money, RequestId,
    SignedMoney, UnixMillis,
};
use kernel::model::{AccountId as IdentityAccountId, KeyId as IdentityKeyId};
use kernel::ports::Clock;
use pricing_guard::{ChangeThreshold, FetchStatus, MappingStatus};
use pricing_postgres::{
    CandidateCheck, PostgresPriceVersions, ReviewOutcome, WriteAlertSink, NO_DISCOUNT_VERSION_ID,
};
use relay_admin::{
    AccountWire, BalanceResponse, CreditResponse, CurrencyCode, ErrorBody, ErrorCode, HoldWire,
    IssueKeyResponse, KeyIdWire, ListHoldsResponse, MoneyWire, OpenAccountResponse, PriceReview,
    PriceReviewList, QuoteWire, ReleaseHoldRequest, ReleaseHoldResponse, ReviewState,
    SettleHoldRequest, SettleHoldResponse, SignedMoneyWire, SuspendedWire, CONFIRM_PRICE_REVIEW,
    CREDIT, ISSUE_KEY, LIST_HOLDS, LIST_PRICE_REVIEWS, OPEN_ACCOUNT, REJECT_PRICE_REVIEW,
    RELEASE_HOLD, SETTLE_HOLD,
};
use relay_admin::{BALANCE, LEDGER, UPSERT_CATALOG};
use relay_server::billing::{ActiveHolds, InstanceLock, SystemClock};
use relay_server::identity::{from_pool, KeyService};
use relay_server::migrate::{
    insert_channel_metric_sample_pool, migrate_channel_metrics_pool, migrate_price_reviews,
    migrate_price_reviews_pool, read_channel_metrics_pool, read_model_averages_pool,
    ChannelMetricSample, ChannelMetricSampleWriteError, PriceReviewsMigrateError,
};
use relay_server::{pricing, AdminCredential, AdminServices, Bound, Config, ServeError};
use serde::Deserialize;
use sha2::{Digest, Sha256};
use sqlx::postgres::{PgPoolOptions, PgRow};
use sqlx::{Connection, PgConnection, PgPool, Row};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;
use tokio::sync::oneshot;
use tokio::task::JoinHandle;
use tokio::time::timeout;

type TestResult<T = ()> = Result<T, Box<dyn Error + Send + Sync>>;

const LIMIT: Duration = Duration::from_secs(5);

struct TempFile(PathBuf);

impl TempFile {
    fn write(name: &str, body: &str) -> TestResult<Self> {
        static N: AtomicU64 = AtomicU64::new(0);
        let n = N.fetch_add(1, Ordering::Relaxed);
        let path = std::env::temp_dir().join(format!("ra-{name}-{}-{n}.toml", std::process::id()));
        std::fs::write(&path, body)?;
        Ok(Self(path))
    }
}

impl Drop for TempFile {
    fn drop(&mut self) {
        drop(std::fs::remove_file(&self.0));
    }
}

fn secret() -> String {
    let a = std::hash::RandomState::new().hash_one(1_u8);
    let b = std::hash::RandomState::new().hash_one(2_u8);
    format!("adm-{a:016x}{b:016x}")
}

fn sha256_hex(token: &str) -> String {
    const HEX: &[u8; 16] = b"0123456789abcdef";
    let mut out = String::with_capacity(64);
    for byte in Sha256::digest(token.as_bytes()) {
        out.push(char::from(HEX[usize::from(byte >> 4)]));
        out.push(char::from(HEX[usize::from(byte & 0x0f)]));
    }
    out
}

fn load_admin(token: &str) -> TestResult<AdminCredential> {
    let hash = TempFile::write("hash", &sha256_hex(token))?;
    let name = hash
        .0
        .file_name()
        .and_then(|s| s.to_str())
        .ok_or("non-utf8 temp filename")?;
    let body = format!(
        "[server]\nlisten = \"127.0.0.1:0\"\n[admin]\ncredential_sha256_file = \"{name}\"\n"
    );
    let config_file = TempFile::write("cfg", &body)?;
    Config::load(&config_file.0)?
        .admin()
        .cloned()
        .ok_or_else(|| "missing admin credential".into())
}

fn credit_json(account: &str, id: &str, minor_units: u64) -> String {
    format!(
        "{{\"account\":\"{account}\",\"credit_id\":\"{id}\",\
         \"amount\":{{\"currency\":\"USD\",\"minor_units\":{minor_units}}}}}"
    )
}

struct Server {
    addr: SocketAddr,
    tx: oneshot::Sender<()>,
    task: JoinHandle<Result<(), ServeError>>,
}

impl Server {
    async fn start<F, K>(
        admin: Option<AdminCredential>,
        services: AdminServices<F, K>,
    ) -> TestResult<Self>
    where
        F: Funding + Send + Sync + 'static,
        K: KeyLifecycle + Send + Sync + 'static,
    {
        let bound = Bound::bind(SocketAddr::from(([127, 0, 0, 1], 0))).await?;
        let addr = bound.local_addr();
        let (tx, rx) = oneshot::channel::<()>();
        let shutdown = async move {
            drop(rx.await);
        };
        let task = tokio::spawn(bound.serve_admin(admin, services, shutdown));
        Ok(Self { addr, tx, task })
    }

    async fn stop(self) -> TestResult {
        self.tx.send(()).map_err(|()| "shutdown dropped")?;
        timeout(LIMIT, self.task).await???;
        Ok(())
    }
}

struct Client {
    addr: SocketAddr,
    auth: String,
}

impl Client {
    async fn send(
        &self,
        path: &str,
        auth: Option<&str>,
        body: &str,
    ) -> TestResult<(u16, String, String)> {
        let mut stream = timeout(LIMIT, TcpStream::connect(self.addr)).await??;
        let auth_header = auth.map_or_else(String::new, |v| format!("Authorization: {v}\r\n"));
        let len = body.len();
        let req = format!(
            "POST {path} HTTP/1.1\r\nHost: h\r\n{auth_header}\
             Content-Type: application/json\r\nContent-Length: {len}\r\n\
             Connection: close\r\n\r\n{body}"
        );
        stream.write_all(req.as_bytes()).await?;
        let mut buf = Vec::new();
        timeout(LIMIT, stream.read_to_end(&mut buf)).await??;
        let raw = String::from_utf8(buf)?;
        let (head, resp_body) = raw.split_once("\r\n\r\n").ok_or("malformed http")?;
        let status = head
            .split_whitespace()
            .nth(1)
            .ok_or("missing status code")?
            .parse::<u16>()?;
        Ok((status, head.to_owned(), resp_body.to_owned()))
    }

    async fn ok(&self, path: &str, body: &str) -> TestResult<String> {
        let (status, head, resp_body) = self.send(path, Some(&self.auth), body).await?;
        assert_eq!(status, 200, "{head}\r\n\r\n{resp_body}");
        Ok(resp_body)
    }

    async fn err(&self, path: &str, body: &str, expected: ErrorCode) -> TestResult {
        let (status, head, resp_body) = self.send(path, Some(&self.auth), body).await?;
        assert_eq!(status, expected.status(), "{head}\r\n\r\n{resp_body}");
        let parsed: ErrorBody = serde_json::from_str(&resp_body)?;
        assert_eq!(parsed.code, expected);
        Ok(())
    }

    async fn unauth(&self, path: &str, auth: Option<&str>, body: &str) -> TestResult {
        let (status, head, resp_body) = self.send(path, auth, body).await?;
        assert_eq!(status, 401, "{head}\r\n\r\n{resp_body}");
        let lower = head.to_ascii_lowercase();
        assert!(lower.contains("www-authenticate: bearer"));
        let parsed: ErrorBody = serde_json::from_str(&resp_body)?;
        assert_eq!(parsed.code, ErrorCode::Unauthorized);
        Ok(())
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

struct SchemaGuard {
    url: String,
    schema: Option<String>,
    pool: Option<PgPool>,
}

impl SchemaGuard {
    async fn cleanup(mut self) -> TestResult {
        if let Some(pool) = self.pool.take() {
            pool.close().await;
        }
        if let Some(schema) = self.schema.take() {
            let mut admin = PgConnection::connect(&self.url).await?;
            let sql = format!("DROP SCHEMA IF EXISTS {schema} CASCADE");
            sqlx::query(sqlx::AssertSqlSafe(sql))
                .execute(&mut admin)
                .await?;
            admin.close().await?;
        }
        Ok(())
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
                            let _ = timeout(LIMIT, pool.close()).await;
                        }
                        if let Ok(mut admin) = PgConnection::connect(&url).await {
                            let sql = format!("DROP SCHEMA IF EXISTS {schema} CASCADE");
                            let _ = sqlx::query(sqlx::AssertSqlSafe(sql))
                                .execute(&mut admin)
                                .await;
                            let _ = admin.close().await;
                        }
                    });
                }
            }) {
                let _ = handle.join();
            }
        }
    }
}

async fn schema_pool(url: &str, prefix: &str) -> TestResult<(SchemaGuard, PgPool)> {
    static NEXT: AtomicU64 = AtomicU64::new(0);
    let schema = format!(
        "{prefix}_{}_{:x}",
        std::process::id(),
        NEXT.fetch_add(1, Ordering::Relaxed)
    );
    let mut admin = PgConnection::connect(url).await?;
    let create = format!("CREATE SCHEMA {schema}");
    sqlx::query(sqlx::AssertSqlSafe(create))
        .execute(&mut admin)
        .await?;
    let mut guard = SchemaGuard {
        url: url.to_owned(),
        schema: Some(schema.clone()),
        pool: None,
    };
    admin.close().await?;
    let search_path = format!("SET search_path TO {schema}");
    let pool = PgPoolOptions::new()
        .max_connections(4)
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
        .await?;
    guard.pool = Some(pool.clone());
    Ok((guard, pool))
}

#[derive(Debug, thiserror::Error)]
#[error("injected storage error")]
struct FakeError;

struct FailingBackend;

impl Funding for FailingBackend {
    type Error = FakeError;

    fn open_account(
        &self,
        _account: &AccountId,
        _currency: Currency,
    ) -> impl Future<Output = Result<Opened, FundingError<Self::Error>>> {
        std::future::ready(Err(FundingError::Storage(FakeError)))
    }

    fn credit(
        &self,
        _account: &AccountId,
        _credit: &CreditId,
        _amount: Money,
    ) -> impl Future<Output = Result<Credited, FundingError<Self::Error>>> {
        std::future::ready(Err(FundingError::Storage(FakeError)))
    }
}

impl KeyLifecycle for FailingBackend {
    type Error = FakeError;

    fn issue(
        &self,
        _account: &IdentityAccountId,
    ) -> impl Future<Output = Result<IssuedKey, KeyLifecycleError<Self::Error>>> {
        std::future::ready(Err(KeyLifecycleError::Storage(FakeError)))
    }

    fn revoke(
        &self,
        _key: &IdentityKeyId,
    ) -> impl Future<Output = Result<(), KeyLifecycleError<Self::Error>>> {
        std::future::ready(Err(KeyLifecycleError::Storage(FakeError)))
    }

    fn disable(
        &self,
        _key: &IdentityKeyId,
    ) -> impl Future<Output = Result<(), KeyLifecycleError<Self::Error>>> {
        std::future::ready(Err(KeyLifecycleError::Storage(FakeError)))
    }
}

type WOut<T> = Result<T, WalletError<FakeError>>;

fn w_err<T>() -> std::future::Ready<WOut<T>> {
    std::future::ready(Err(WalletError::Storage(FakeError)))
}

impl Wallet for FailingBackend {
    type Error = FakeError;
    fn balance(
        &self,
        _: &AccountId,
        _: Currency,
    ) -> impl Future<Output = WOut<SignedMoney>> + Send {
        w_err()
    }
    fn hold(
        &self,
        _: &AccountId,
        _: &RequestId,
        _: &KeyId,
        _: Option<KeyCap>,
        _: Money,
    ) -> impl Future<Output = WOut<HoldId>> + Send {
        w_err()
    }
    fn settle(
        &self,
        _: &AccountId,
        _: &RequestId,
        _: &HoldId,
        _: Money,
        _: &PricingBasis,
    ) -> impl Future<Output = WOut<()>> + Send {
        w_err()
    }
    fn release(
        &self,
        _: &AccountId,
        _: &RequestId,
        _: &HoldId,
    ) -> impl Future<Output = WOut<()>> + Send {
        w_err()
    }
    fn held(&self, _: &AccountId, _: &RequestId) -> impl Future<Output = WOut<Money>> + Send {
        w_err()
    }
    fn spent(
        &self,
        _: &KeyId,
        _: Currency,
        _: UnixMillis,
    ) -> impl Future<Output = WOut<Money>> + Send {
        w_err()
    }
    fn open_holds_created_before(
        &self,
        _: UnixMillis,
    ) -> impl Future<Output = WOut<Vec<PendingHold>>> + Send {
        w_err()
    }
}

const fn usd_wire(minor_units: u64) -> MoneyWire {
    MoneyWire {
        currency: CurrencyCode::Usd,
        minor_units,
    }
}

fn sample_hold(hold_id: &str, request_id: &str) -> HoldWire {
    HoldWire {
        hold_id: hold_id.to_owned(),
        account: AccountWire("alice".to_owned()),
        request_id: request_id.to_owned(),
        key_id: KeyIdWire("k1".to_owned()),
        amount: usd_wire(100),
        created_at: 10,
    }
}

fn settle_body(hold: HoldWire, quote: QuoteWire) -> TestResult<String> {
    Ok(serde_json::to_string(&SettleHoldRequest { hold, quote })?)
}

fn release_body(hold: HoldWire) -> TestResult<String> {
    Ok(serde_json::to_string(&ReleaseHoldRequest { hold })?)
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct IssuedBody {
    key_id: String,
    plaintext: String,
    prefix: String,
}

#[tokio::test]
async fn rejects_bad_auth_invalid_body_and_storage_errors() -> TestResult {
    let token = secret();
    let auth = format!("Bearer {token}");
    let wrong = format!("Bearer {}", secret());
    let stub = Arc::new(FailingBackend);
    let credit_ok = credit_json("a", "c1", 5);
    let settle_ok = settle_body(sample_hold("h1", "r1"), QuoteWire::Priced(usd_wire(5)))?;
    let release_ok = release_body(sample_hold("h1", "r1"))?;
    let hold_json = serde_json::to_string(&sample_hold("h1", "r1"))?;
    let bad_float =
        r#"{"account":"a","credit_id":"c","amount":{"currency":"USD","minor_units":1.5}}"#;
    let settle_float = format!(
        r#"{{"hold":{hold_json},"quote":{{"priced":{{"currency":"USD","minor_units":1.5}}}}}}"#
    );
    let settle_neg = format!(
        r#"{{"hold":{hold_json},"quote":{{"priced":{{"currency":"USD","minor_units":-1}}}}}}"#
    );
    for admin in [Some(load_admin(&token)?), None] {
        let configured = admin.is_some();
        let services =
            AdminServices::new(Arc::clone(&stub), Arc::clone(&stub)).with_wallet(Arc::clone(&stub));
        let server = Server::start(admin, services.clone()).await?;
        let client = Client {
            addr: server.addr,
            auth: auth.clone(),
        };
        for (path, body) in [
            (OPEN_ACCOUNT.path, r#"{"account":"a","currency":"USD"}"#),
            (CREDIT.path, credit_ok.as_str()),
            (ISSUE_KEY.path, r#"{"account":"a"}"#),
            (LIST_HOLDS.path, "{}"),
            (SETTLE_HOLD.path, settle_ok.as_str()),
            (RELEASE_HOLD.path, release_ok.as_str()),
        ] {
            for bad in [None, Some(wrong.as_str()), Some("Basic abc")] {
                client.unauth(path, bad, body).await?;
            }
            if configured {
                client.err(path, body, ErrorCode::Storage).await?;
            } else {
                client.unauth(path, Some(&auth), body).await?;
            }
        }
        if configured {
            for (path, bad) in [
                (OPEN_ACCOUNT.path, "{"),
                (
                    OPEN_ACCOUNT.path,
                    r#"{"account":"a","currency":"USD","x":1}"#,
                ),
                (CREDIT.path, bad_float),
                (LIST_HOLDS.path, "{"),
                (LIST_HOLDS.path, r#"{"cutoff":1}"#),
                (SETTLE_HOLD.path, "{"),
                (SETTLE_HOLD.path, settle_float.as_str()),
                (SETTLE_HOLD.path, settle_neg.as_str()),
                (RELEASE_HOLD.path, "{"),
            ] {
                let (status, _, _) = client.send(path, Some(&auth), bad).await?;
                assert_eq!(status, 400);
            }
            let id = credit_json("a", "", 5);
            let code = ErrorCode::EmptyCreditId;
            client.err(CREDIT.path, &id, code).await?;
            let zero = credit_json("a", "c1", 0);
            let code = ErrorCode::ZeroAmount;
            client.err(CREDIT.path, &zero, code).await?;
            let missing = settle_body(sample_hold("h1", "r1"), QuoteWire::Missing)?;
            let code = ErrorCode::MissingPrice;
            client.err(SETTLE_HOLD.path, &missing, code).await?;
            let zero_q = settle_body(sample_hold("h1", "r1"), QuoteWire::Zero)?;
            let code = ErrorCode::ZeroPrice;
            client.err(SETTLE_HOLD.path, &zero_q, code).await?;
        }
        server.stop().await?;
    }
    Ok(())
}

async fn check_open_and_credit(
    client: &Client,
    wallet: &PostgresWallet<SystemClock>,
) -> TestResult {
    let open_usd = r#"{"account":"alice","currency":"USD"}"#;
    let body = client.ok(OPEN_ACCOUNT.path, open_usd).await?;
    let opened: OpenAccountResponse = serde_json::from_str(&body)?;
    assert_eq!(opened.outcome, relay_admin::OpenedOutcome::Created);

    let body = client.ok(OPEN_ACCOUNT.path, open_usd).await?;
    let reopened: OpenAccountResponse = serde_json::from_str(&body)?;
    assert_eq!(reopened.outcome, relay_admin::OpenedOutcome::AlreadyOpen);

    let cny = r#"{"account":"alice","currency":"CNY"}"#;
    let code = ErrorCode::UnsupportedCurrency;
    client.err(OPEN_ACCOUNT.path, cny, code).await?;

    let dep1 = credit_json("alice", "dep-1", 500_000_000);
    let body = client.ok(CREDIT.path, &dep1).await?;
    let credited: CreditResponse = serde_json::from_str(&body)?;
    assert_eq!(credited.outcome, relay_admin::CreditedOutcome::Applied);

    let body = client.ok(CREDIT.path, &dep1).await?;
    let dup: CreditResponse = serde_json::from_str(&body)?;
    assert_eq!(dup.outcome, relay_admin::CreditedOutcome::AlreadyApplied);

    let conflict = credit_json("alice", "dep-1", 600_000_000);
    let code = ErrorCode::ConflictingCredit;
    client.err(CREDIT.path, &conflict, code).await?;

    let unopened = credit_json("ghost", "dep-2", 10);
    let code = ErrorCode::NotOpened;
    client.err(CREDIT.path, &unopened, code).await?;

    let alice = AccountId("alice".to_owned());
    let balance = wallet
        .balance(&alice, Currency::Usd)
        .await
        .map_err(|err| format!("{err:?}"))?;
    assert_eq!(
        balance,
        SignedMoney {
            currency: Currency::Usd,
            minor_units: 500_000_000,
        }
    );
    Ok(())
}

async fn check_issue_and_auth(
    client: &Client,
    wallet: &PostgresWallet<SystemClock>,
    keys: &KeyService<SystemClock>,
) -> TestResult {
    let issue_req = r#"{"account":"alice"}"#;
    let body = client.ok(ISSUE_KEY.path, issue_req).await?;
    let _wire: IssueKeyResponse = serde_json::from_str(&body)?;
    let issued: IssuedBody = serde_json::from_str(&body)?;
    assert_ne!(issued.prefix, "");
    let principal = keys.authenticate(&issued.plaintext).await?;
    assert_eq!(
        principal,
        Some(Principal {
            account: IdentityAccountId("alice".to_owned()),
            key: IdentityKeyId(issued.key_id),
        })
    );

    let ghost = r#"{"account":"ghost"}"#;
    let code = ErrorCode::AccountUnavailable;
    client.err(ISSUE_KEY.path, ghost, code).await?;

    let customer = format!("Bearer {}", issued.plaintext);
    let wrong = format!("Bearer {}", secret());
    let dep3 = credit_json("alice", "dep-3", 100);
    for (path, req) in [
        (OPEN_ACCOUNT.path, r#"{"account":"bob","currency":"USD"}"#),
        (CREDIT.path, dep3.as_str()),
        (ISSUE_KEY.path, issue_req),
    ] {
        for bad in [None, Some(wrong.as_str()), Some(customer.as_str())] {
            client.unauth(path, bad, req).await?;
        }
    }
    let alice = AccountId("alice".to_owned());
    let after = wallet
        .balance(&alice, Currency::Usd)
        .await
        .map_err(|err| format!("{err:?}"))?;
    assert_eq!(after.minor_units, 500_000_000);
    for path in [
        LIST_HOLDS.path,
        BALANCE.path,
        LEDGER.path,
        UPSERT_CATALOG.path,
        LIST_PRICE_REVIEWS.path,
        CONFIRM_PRICE_REVIEW.path,
        REJECT_PRICE_REVIEW.path,
    ] {
        let (status, _, _) = client.send(path, Some(&client.auth), "{}").await?;
        assert_eq!(status, 404, "{path}");
    }
    Ok(())
}

#[tokio::test]
async fn open_credit_idempotency_and_issue_key_over_http() -> TestResult {
    let Some(url) = database_url() else {
        return Ok(());
    };
    let (billing_guard, billing_pool) = schema_pool(&url, "admb").await?;
    let (identity_guard, identity_pool) = schema_pool(&url, "admi").await?;
    PostgresWallet::<SystemClock>::migrate(&billing_pool).await?;
    let wallet = Arc::new(PostgresWallet::new(billing_pool, SystemClock));
    let key_service = from_pool(identity_pool, Arc::clone(&wallet)).await?;
    let keys = Arc::new(key_service);
    let token = secret();
    let services = AdminServices::new(Arc::clone(&wallet), Arc::clone(&keys));
    let server = Server::start(Some(load_admin(&token)?), services).await?;
    let client = Client {
        addr: server.addr,
        auth: format!("Bearer {token}"),
    };

    let run = match check_open_and_credit(&client, &wallet).await {
        Ok(()) => check_issue_and_auth(&client, &wallet, &keys).await,
        Err(error) => Err(error),
    };

    server.stop().await?;
    identity_guard.cleanup().await?;
    billing_guard.cleanup().await?;
    run
}

struct TestClock(Arc<AtomicU64>);
impl Clock for TestClock {
    fn now(&self) -> UnixMillis {
        UnixMillis(self.0.load(Ordering::SeqCst))
    }
}

#[derive(Clone, Default)]
struct SharedLog(Arc<Mutex<Vec<u8>>>);
impl Write for SharedLog {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        let mut inner = self.0.lock().unwrap_or_else(PoisonError::into_inner);
        inner.extend_from_slice(buf);
        Ok(buf.len())
    }
    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "snake_case", tag = "status")]
enum AuditOutcome {
    Ok,
    Rejected { code: ErrorCode },
}

#[derive(Debug, PartialEq, Eq, Deserialize)]
#[serde(deny_unknown_fields)]
struct AuditLine {
    event: String,
    hold_id: String,
    account: String,
    request_id: String,
    action: String,
    amount: Option<MoneyWire>,
    outcome: AuditOutcome,
}

impl SharedLog {
    fn raw(&self) -> TestResult<String> {
        let guard = self.0.lock().unwrap_or_else(PoisonError::into_inner);
        Ok(String::from_utf8(guard.clone())?)
    }
    fn lines(&self) -> TestResult<Vec<AuditLine>> {
        self.raw()?
            .lines()
            .map(|l| Ok(serde_json::from_str(l)?))
            .collect()
    }
}

const fn cny_wire(minor_units: u64) -> MoneyWire {
    MoneyWire {
        currency: CurrencyCode::Cny,
        minor_units,
    }
}

fn parse_currency(code: &str) -> TestResult<Currency> {
    match code {
        "usd" => Ok(Currency::Usd),
        "cny" => Ok(Currency::Cny),
        other => Err(format!("unexpected currency {other:?}").into()),
    }
}

fn unsigned_col(row: &PgRow, name: &str) -> TestResult<u64> {
    Ok(u64::try_from(row.get::<i64, _>(name))?)
}

fn decode_entry(row: &PgRow) -> TestResult<Entry> {
    let account = match (
        row.get::<String, _>("account_kind").as_str(),
        row.get::<Option<String>, _>("account_id"),
    ) {
        ("available", Some(id)) => LedgerAccount::Available(AccountId(id)),
        ("held", Some(id)) => LedgerAccount::Held(AccountId(id)),
        ("revenue", None) => LedgerAccount::Revenue,
        ("funding", None) => LedgerAccount::Funding,
        (other, id) => return Err(format!("unexpected account {other:?} {id:?}").into()),
    };
    let reference = match row.get::<String, _>("reference_kind").as_str() {
        "request" => EntryRef::Request(RequestId(row.get("reference"))),
        "credit" => EntryRef::Credit(CreditId(row.get("reference"))),
        other => return Err(format!("unexpected reference kind {other:?}").into()),
    };
    let direction = match row.get::<String, _>("direction").as_str() {
        "debit" => Direction::Debit,
        "credit" => Direction::Credit,
        other => return Err(format!("unexpected direction {other:?}").into()),
    };
    Ok(Entry {
        reference,
        account,
        key: row.get::<Option<String>, _>("entry_key").map(KeyId),
        direction,
        amount: Money {
            currency: parse_currency(&row.get::<String, _>("currency"))?,
            minor_units: unsigned_col(row, "amount")?,
        },
        at: UnixMillis(unsigned_col(row, "at")?),
        basis: None,
    })
}

async fn assert_ledger(pool: &PgPool) -> TestResult {
    let rev_sql = "SELECT COALESCE(SUM(CASE WHEN direction = 'credit' \
        THEN amount ELSE -amount END), 0)::BIGINT \
        FROM entries WHERE currency = 'usd' AND account_kind = 'revenue'";
    let rev: i64 = sqlx::query_scalar(rev_sql).fetch_one(pool).await?;
    let funds_sql = "SELECT COALESCE(SUM(available), 0)::BIGINT AS available, \
        COALESCE(SUM(held), 0)::BIGINT AS held FROM balances WHERE currency = 'usd'";
    let row = sqlx::query(funds_sql).fetch_one(pool).await?;
    let funds = vec![CurrencyFunds {
        currency: Currency::Usd,
        available: i128::from(row.get::<i64, _>("available")),
        held: unsigned_col(&row, "held")?,
        revenue: u64::try_from(rev)?,
    }];
    let acc_sql = "SELECT account, currency, available, held \
        FROM balances ORDER BY account COLLATE \"C\", currency";
    let acc_rows = sqlx::query(acc_sql).fetch_all(pool).await?;
    let accounts = acc_rows
        .iter()
        .map(|r| {
            Ok(AccountFunds {
                account: AccountId(r.get("account")),
                currency: parse_currency(&r.get::<String, _>("currency"))?,
                available: r.get::<i64, _>("available"),
                held: unsigned_col(r, "held")?,
            })
        })
        .collect::<TestResult<Vec<_>>>()?;
    let ent_sql = "SELECT reference, reference_kind, account_kind, account_id, \
        entry_key, direction, currency, amount, at FROM entries ORDER BY id";
    let ent_rows = sqlx::query(ent_sql).fetch_all(pool).await?;
    let entries = ent_rows
        .iter()
        .map(decode_entry)
        .collect::<TestResult<Vec<_>>>()?;
    assert_eq!(
        check_ledger(&entries, &funds, &accounts),
        Ok::<(), InvariantViolation>(())
    );
    Ok(())
}

async fn list_holds(client: &Client) -> TestResult<Vec<HoldWire>> {
    let body = client.ok(LIST_HOLDS.path, "{}").await?;
    let parsed: ListHoldsResponse = serde_json::from_str(&body)?;
    Ok(parsed.holds.into_iter().map(|s| s.hold().clone()).collect())
}

async fn settle_err(client: &Client, hold: &HoldWire, q: QuoteWire, code: ErrorCode) -> TestResult {
    let body = settle_body(hold.clone(), q)?;
    client.err(SETTLE_HOLD.path, &body, code).await
}

async fn release_err(client: &Client, hold: &HoldWire, code: ErrorCode) -> TestResult {
    let body = release_body(hold.clone())?;
    client.err(RELEASE_HOLD.path, &body, code).await
}

async fn check_hold_rejections(
    client: &Client,
    pool: &PgPool,
    hold_1: &HoldWire,
    customer_token: &str,
) -> TestResult {
    use ErrorCode as E;
    let customer = format!("Bearer {customer_token}");
    let wrong = format!("Bearer {}", secret());
    let settle_sample = settle_body(hold_1.clone(), QuoteWire::Priced(usd_wire(60)))?;
    let release_sample = release_body(hold_1.clone())?;
    for (path, req) in [
        (LIST_HOLDS.path, "{}"),
        (SETTLE_HOLD.path, settle_sample.as_str()),
        (RELEASE_HOLD.path, release_sample.as_str()),
    ] {
        for bad in [None, Some(wrong.as_str()), Some(customer.as_str())] {
            client.unauth(path, bad, req).await?;
        }
    }
    let (cutoff_status, _, _) = client
        .send(LIST_HOLDS.path, Some(&client.auth), r#"{"cutoff":1}"#)
        .await?;
    assert_eq!(cutoff_status, 400);

    let unknown = sample_hold("missing-hold", "req-missing");
    let mut wrong_id = hold_1.clone();
    "wrong-hold".clone_into(&mut wrong_id.hold_id);
    let p = QuoteWire::Priced;
    settle_err(client, &unknown, p(usd_wire(10)), E::HoldNotFound).await?;
    release_err(client, &unknown, E::HoldNotFound).await?;
    settle_err(client, &wrong_id, p(usd_wire(60)), E::HoldMismatch).await?;
    settle_err(client, &wrong_id, p(usd_wire(101)), E::HoldMismatch).await?;
    release_err(client, &wrong_id, E::HoldMismatch).await?;
    settle_err(client, hold_1, p(usd_wire(101)), E::OverdraftLimitExceeded).await?;
    settle_err(client, hold_1, p(cny_wire(10)), E::CurrencyMismatch).await?;
    settle_err(client, hold_1, QuoteWire::Missing, E::MissingPrice).await?;
    settle_err(client, hold_1, QuoteWire::Zero, E::ZeroPrice).await?;
    settle_err(client, hold_1, p(usd_wire(0)), E::ZeroPrice).await?;

    let hold_json = serde_json::to_string(hold_1)?;
    for raw in [
        format!(
            r#"{{"hold":{hold_json},"quote":{{"priced":{{"currency":"USD","minor_units":1.5}}}}}}"#
        ),
        format!(
            r#"{{"hold":{hold_json},"quote":{{"priced":{{"currency":"USD","minor_units":-5}}}}}}"#
        ),
    ] {
        let (status, _, _) = client
            .send(SETTLE_HOLD.path, Some(&client.auth), &raw)
            .await?;
        assert_eq!(status, 400);
    }

    assert_eq!(list_holds(client).await?.len(), 2);
    assert_ledger(pool).await
}

async fn check_hold_settle_and_release(
    client: &Client,
    wallet: &PostgresWallet<TestClock>,
    pool: &PgPool,
    hold_1: &HoldWire,
    hold_2: &HoldWire,
) -> TestResult {
    use ErrorCode as E;
    let p = QuoteWire::Priced;
    let body = settle_body(hold_1.clone(), p(usd_wire(60)))?;
    let resp = client.ok(SETTLE_HOLD.path, &body).await?;
    let settled: SettleHoldResponse = serde_json::from_str(&resp)?;
    assert_eq!(settled.hold_id, hold_1.hold_id);
    assert_eq!(settled.amount, usd_wire(60));
    assert_eq!(list_holds(client).await?, vec![hold_2.clone()]);
    let alice = AccountId("alice".to_owned());
    let bal = wallet
        .balance(&alice, Currency::Usd)
        .await
        .map_err(|err| format!("{err:?}"))?;
    assert_eq!(bal.minor_units, 360);
    assert_ledger(pool).await?;

    settle_err(client, hold_1, p(usd_wire(60)), E::AlreadySettled).await?;
    release_err(client, hold_1, E::AlreadySettled).await?;
    assert_ledger(pool).await?;

    let rel_2 = release_body(hold_2.clone())?;
    let resp = client.ok(RELEASE_HOLD.path, &rel_2).await?;
    let released: ReleaseHoldResponse = serde_json::from_str(&resp)?;
    assert_eq!(released.hold_id, hold_2.hold_id);
    assert_eq!(list_holds(client).await?, Vec::<HoldWire>::new());
    let bal = wallet
        .balance(&alice, Currency::Usd)
        .await
        .map_err(|err| format!("{err:?}"))?;
    assert_eq!(bal.minor_units, 440);
    assert_ledger(pool).await?;

    release_err(client, hold_2, E::AlreadyReleased).await?;
    settle_err(client, hold_2, p(usd_wire(10)), E::AlreadyReleased).await?;
    assert_ledger(pool).await
}

fn check_audit_records(
    log: &SharedLog,
    hold_1: &HoldWire,
    hold_2: &HoldWire,
    secrets: &[&str],
) -> TestResult {
    use ErrorCode as E;
    let raw = log.raw()?;
    for item in secrets {
        assert!(!raw.contains(item), "credential leaked to hold audit log");
    }
    let (id1, id2) = (hold_1.hold_id.as_str(), hold_2.hold_id.as_str());
    let (st, rl, ok) = ("settle", "release", AuditOutcome::Ok);
    let (miss, bad) = ("missing-hold", "wrong-hold");
    let usd = |units| Some(usd_wire(units));
    let cny = |units| Some(cny_wire(units));
    let rej = |code| AuditOutcome::Rejected { code };
    let rows = [
        (miss, "req-missing", st, usd(10), rej(E::HoldNotFound)),
        (miss, "req-missing", rl, None, rej(E::HoldNotFound)),
        (bad, "req-1", st, usd(60), rej(E::HoldMismatch)),
        (bad, "req-1", st, usd(101), rej(E::HoldMismatch)),
        (bad, "req-1", rl, None, rej(E::HoldMismatch)),
        (id1, "req-1", st, usd(101), rej(E::OverdraftLimitExceeded)),
        (id1, "req-1", st, cny(10), rej(E::CurrencyMismatch)),
        (id1, "req-1", st, None, rej(E::MissingPrice)),
        (id1, "req-1", st, None, rej(E::ZeroPrice)),
        (id1, "req-1", st, None, rej(E::ZeroPrice)),
        (id1, "req-1", st, usd(60), ok),
        (id1, "req-1", st, usd(60), rej(E::AlreadySettled)),
        (id1, "req-1", rl, None, rej(E::AlreadySettled)),
        (id2, "req-2", rl, None, ok),
        (id2, "req-2", rl, None, rej(E::AlreadyReleased)),
        (id2, "req-2", st, usd(10), rej(E::AlreadyReleased)),
    ];
    let expected: Vec<AuditLine> = rows
        .into_iter()
        .map(|(hold_id, req, act, amt, outcome)| AuditLine {
            event: "admin_hold_action".to_owned(),
            hold_id: hold_id.to_owned(),
            account: "alice".to_owned(),
            request_id: req.to_owned(),
            action: act.to_owned(),
            amount: amt,
            outcome,
        })
        .collect();
    assert_eq!(log.lines()?, expected);
    Ok(())
}

async fn run_holds_flow(
    client: &Client,
    wallet: &PostgresWallet<TestClock>,
    pool: &PgPool,
    now: &AtomicU64,
    log: &SharedLog,
    admin_token: &str,
) -> TestResult {
    let open = r#"{"account":"alice","currency":"USD"}"#;
    client.ok(OPEN_ACCOUNT.path, open).await?;
    let dep = credit_json("alice", "dep-h", 500);
    client.ok(CREDIT.path, &dep).await?;
    let issued_body = client.ok(ISSUE_KEY.path, r#"{"account":"alice"}"#).await?;
    let issued: IssuedBody = serde_json::from_str(&issued_body)?;
    assert_eq!(list_holds(client).await?, Vec::<HoldWire>::new());

    let alice = AccountId("alice".to_owned());
    let key = KeyId(issued.key_id.clone());
    let usd = |n| Money {
        currency: Currency::Usd,
        minor_units: n,
    };
    let req_1 = RequestId("req-1".to_owned());
    let h1_id = wallet
        .hold(&alice, &req_1, &key, None, usd(100))
        .await
        .map_err(|err| format!("{err:?}"))?;
    now.store(1_700_000_000_001, Ordering::SeqCst);
    let req_2 = RequestId("req-2".to_owned());
    let h2_id = wallet
        .hold(&alice, &req_2, &key, None, usd(80))
        .await
        .map_err(|err| format!("{err:?}"))?;
    now.store(1_731_536_000_000, Ordering::SeqCst);

    let hold_1 = HoldWire {
        hold_id: h1_id.0,
        account: AccountWire("alice".to_owned()),
        request_id: "req-1".to_owned(),
        key_id: KeyIdWire(issued.key_id.clone()),
        amount: usd_wire(100),
        created_at: 1_700_000_000_000,
    };
    let hold_2 = HoldWire {
        hold_id: h2_id.0,
        account: AccountWire("alice".to_owned()),
        request_id: "req-2".to_owned(),
        key_id: KeyIdWire(issued.key_id),
        amount: usd_wire(80),
        created_at: 1_700_000_000_001,
    };
    let listed = list_holds(client).await?;
    assert_eq!(listed, vec![hold_1.clone(), hold_2.clone()]);
    assert_ledger(pool).await?;

    check_hold_rejections(client, pool, &hold_1, &issued.plaintext).await?;
    check_hold_settle_and_release(client, wallet, pool, &hold_1, &hold_2).await?;
    let admin_hash = sha256_hex(admin_token);
    let secrets = [admin_token, admin_hash.as_str(), issued.plaintext.as_str()];
    check_audit_records(log, &hold_1, &hold_2, &secrets)
}

#[tokio::test]
async fn list_settle_and_release_holds_over_http_with_ledger_conservation() -> TestResult {
    let Some(url) = database_url() else {
        return Ok(());
    };
    let (billing_guard, billing_pool) = schema_pool(&url, "admhb").await?;
    let (identity_guard, identity_pool) = schema_pool(&url, "admhi").await?;
    PostgresWallet::<TestClock>::migrate(&billing_pool).await?;
    let now = Arc::new(AtomicU64::new(1_700_000_000_000));
    let clock = TestClock(Arc::clone(&now));
    let wallet = Arc::new(PostgresWallet::new(billing_pool.clone(), clock));
    let key_service = from_pool(identity_pool, Arc::clone(&wallet)).await?;
    let keys = Arc::new(key_service);
    let token = secret();
    let log = SharedLog::default();
    let services = AdminServices::new(Arc::clone(&wallet), Arc::clone(&keys))
        .with_wallet_log(Arc::clone(&wallet), log.clone());
    let server = Server::start(Some(load_admin(&token)?), services).await?;
    let client = Client {
        addr: server.addr,
        auth: format!("Bearer {token}"),
    };

    let run = run_holds_flow(&client, &wallet, &billing_pool, &now, &log, &token).await;

    server.stop().await?;
    identity_guard.cleanup().await?;
    billing_guard.cleanup().await?;
    run
}

async fn seed_admin_hold_accounts(wallet: &PostgresWallet<TestClock>) -> TestResult {
    let usd = |minor_units| Money {
        currency: Currency::Usd,
        minor_units,
    };
    for (name, amount) in [
        ("active", 500),
        ("context", 500),
        ("negative", 100),
        ("overdraft", 100),
    ] {
        let account = AccountId(name.to_owned());
        wallet
            .open_account(&account, Currency::Usd)
            .await
            .map_err(|error| format!("{error:?}"))?;
        let credit = CreditId(format!("seed-{name}"));
        wallet
            .credit(&account, &credit, usd(amount))
            .await
            .map_err(|error| format!("{error:?}"))?;
    }
    Ok(())
}

async fn check_active_admin_hold(
    wallet: &PostgresWallet<TestClock>,
    client: &Client,
    active: &ActiveHolds,
    now: &AtomicU64,
    pool: &PgPool,
) -> TestResult {
    let usd = |minor_units| Money {
        currency: Currency::Usd,
        minor_units,
    };
    let active_account = AccountId("active".into());
    let active_request = RequestId("active-request".into());
    let active_key = KeyId("active-key".into());
    let active_id = wallet
        .hold(
            &active_account,
            &active_request,
            &active_key,
            None,
            usd(100),
        )
        .await
        .map_err(|error| format!("{error:?}"))?;
    let active_wire = HoldWire {
        hold_id: active_id.0.clone(),
        account: AccountWire(active_account.0.clone()),
        request_id: active_request.0.clone(),
        key_id: KeyIdWire(active_key.0.clone()),
        amount: usd_wire(100),
        created_at: now.load(Ordering::SeqCst),
    };
    let before_balance = wallet
        .balance(&active_account, Currency::Usd)
        .await
        .map_err(|error| format!("{error:?}"))?;
    let before_held = wallet
        .held(&active_account, &active_request)
        .await
        .map_err(|error| format!("{error:?}"))?;
    active.insert(active_account.clone(), active_request.clone());
    let body = client.ok(LIST_HOLDS.path, "{}").await?;
    let hidden: ListHoldsResponse = serde_json::from_str(&body)?;
    assert_eq!(hidden.holds, Vec::<SuspendedWire>::new());
    settle_err(
        client,
        &active_wire,
        QuoteWire::Priced(usd_wire(50)),
        ErrorCode::NotSuspended,
    )
    .await?;
    release_err(client, &active_wire, ErrorCode::NotSuspended).await?;
    assert_eq!(
        wallet
            .balance(&active_account, Currency::Usd)
            .await
            .map_err(|error| format!("{error:?}"))?,
        before_balance
    );
    assert_eq!(
        wallet
            .held(&active_account, &active_request)
            .await
            .map_err(|error| format!("{error:?}"))?,
        before_held
    );
    active.remove(&active_account, &active_request);
    let body = client.ok(LIST_HOLDS.path, "{}").await?;
    let visible: ListHoldsResponse = serde_json::from_str(&body)?;
    assert!(matches!(
        visible.holds.as_slice(),
        [SuspendedWire::UsageUnreadable(hold)] if hold.hold_id == active_wire.hold_id
    ));
    check_missing_basis(client, pool, &active_wire).await?;
    let body = release_body(active_wire.clone())?;
    client.ok(RELEASE_HOLD.path, &body).await?;
    settle_err(
        client,
        &active_wire,
        QuoteWire::Priced(usd_wire(50)),
        ErrorCode::AlreadyReleased,
    )
    .await?;
    Ok(())
}

async fn check_missing_basis(client: &Client, pool: &PgPool, hold: &HoldWire) -> TestResult {
    let price = || QuoteWire::Priced(usd_wire(50));
    let mut wrong = hold.clone();
    wrong.hold_id.push('x');
    settle_err(client, &wrong, price(), ErrorCode::HoldMismatch).await?;
    let mut unknown = hold.clone();
    unknown.request_id.push('x');
    settle_err(client, &unknown, price(), ErrorCode::HoldNotFound).await?;
    settle_err(
        client,
        hold,
        QuoteWire::Priced(usd_wire(0)),
        ErrorCode::ZeroPrice,
    )
    .await?;
    settle_err(client, hold, price(), ErrorCode::MissingPrice).await?;
    assert_eq!(list_holds(client).await?, std::slice::from_ref(hold));
    let state: (String, i64, i64, i64, i64) = sqlx::query_as(
        "SELECT h.state, b.available, b.held, \
         (SELECT count(*) FROM entries WHERE reference_kind = 'request' AND reference = h.request), \
         (SELECT count(*) FROM hold_settlement_contexts c WHERE c.account=h.account AND c.request=h.request) \
         FROM holds h JOIN balances b USING(account, currency) WHERE h.account=$1 AND h.request=$2",
    )
    .bind(&hold.account.0)
    .bind(&hold.request_id)
    .fetch_one(pool)
    .await?;
    assert_eq!(state, (String::from("open"), 400, 100, 2, 0));
    let fake_bases: i64 =
        sqlx::query_scalar("SELECT count(*) FROM settlement_bases WHERE price_version='admin'")
            .fetch_one(pool)
            .await?;
    assert_eq!(fake_bases, 0);
    Ok(())
}

fn original_basis(now: &AtomicU64) -> PricingBasis {
    let usd = |minor_units| Money {
        currency: Currency::Usd,
        minor_units,
    };
    let prices = TokenPrices {
        input: usd(11),
        cached_input: usd(5),
        output: usd(29),
    };
    PricingBasis {
        channel: ChannelId("channel-real".into()),
        model: ModelId("model-real".into()),
        price: SellingPriceVersionId("price-real".into()),
        cost: prices,
        selling: prices,
        customer: CustomerType::Stable,
        at: UnixMillis(now.load(Ordering::SeqCst)),
    }
}

async fn check_confirmed_admin_hold(
    wallet: &PostgresWallet<TestClock>,
    client: &Client,
    pool: &PgPool,
    now: &AtomicU64,
) -> TestResult {
    let usd = |minor_units| Money {
        currency: Currency::Usd,
        minor_units,
    };
    let context_account = AccountId("context".into());
    let context_request = RequestId("context-request".into());
    let context_key = KeyId("context-key".into());
    let context_id = wallet
        .hold(
            &context_account,
            &context_request,
            &context_key,
            None,
            usd(100),
        )
        .await
        .map_err(|error| format!("{error:?}"))?;
    let basis = original_basis(now);
    wallet
        .record_hold_settlement(
            &context_account,
            &context_request,
            &context_id,
            usd(80),
            &basis,
        )
        .await
        .map_err(|error| format!("{error:?}"))?;
    let context_wire = HoldWire {
        hold_id: context_id.0.clone(),
        account: AccountWire(context_account.0.clone()),
        request_id: context_request.0.clone(),
        key_id: KeyIdWire(context_key.0.clone()),
        amount: usd_wire(100),
        created_at: now.load(Ordering::SeqCst),
    };
    let body = client.ok(LIST_HOLDS.path, "{}").await?;
    let pending: ListHoldsResponse = serde_json::from_str(&body)?;
    assert!(matches!(
        pending.holds.as_slice(),
        [SuspendedWire::SettleUnfinished { hold, amount }]
            if hold.hold_id == context_wire.hold_id && *amount == usd_wire(80)
    ));
    release_err(client, &context_wire, ErrorCode::WrongAction).await?;
    settle_err(
        client,
        &context_wire,
        QuoteWire::Priced(usd_wire(79)),
        ErrorCode::AmountChanged,
    )
    .await?;
    let body = settle_body(context_wire, QuoteWire::Priced(usd_wire(80)))?;
    client.ok(SETTLE_HOLD.path, &body).await?;
    let price_version: String = sqlx::query_scalar(
        "SELECT DISTINCT b.price_version FROM entries e              JOIN settlement_bases b ON b.id = e.basis_id              WHERE e.reference = $1 AND e.reference_kind = 'request'",
    )
    .bind(&context_request.0)
    .fetch_one(pool)
    .await?;
    assert_eq!(price_version, "price-real");
    check_zero_charge(wallet, client, pool, &basis).await
}

async fn check_zero_charge(
    wallet: &PostgresWallet<TestClock>,
    client: &Client,
    pool: &PgPool,
    basis: &PricingBasis,
) -> TestResult {
    let account = AccountId("context".into());
    let key = KeyId("context-key".into());
    let request = RequestId("confirmed-zero".into());
    let usd = |minor_units| Money {
        currency: Currency::Usd,
        minor_units,
    };
    let id = wallet
        .hold(&account, &request, &key, None, usd(100))
        .await
        .map_err(|e| format!("{e:?}"))?;
    let wire = HoldWire {
        hold_id: id.0.clone(),
        account: AccountWire(account.0.clone()),
        request_id: request.0.clone(),
        key_id: KeyIdWire(key.0.clone()),
        amount: usd_wire(100),
        created_at: basis.at.0,
    };
    let zero = || QuoteWire::Priced(usd_wire(0));
    settle_err(client, &wire, zero(), ErrorCode::ZeroPrice).await?;
    wallet
        .save_hold_basis(&account, &request, &id, basis)
        .await
        .map_err(|e| format!("{e:?}"))?;
    settle_err(client, &wire, zero(), ErrorCode::ZeroPrice).await?;
    assert_eq!(
        wallet
            .hold_settlement_context(&account, &request)
            .await?
            .ok_or("missing basis")?
            .resolved_amount,
        None
    );
    wallet
        .record_hold_settlement(&account, &request, &id, usd(0), basis)
        .await
        .map_err(|e| format!("{e:?}"))?;
    release_err(client, &wire, ErrorCode::WrongAction).await?;
    settle_err(client, &wire, QuoteWire::Zero, ErrorCode::ZeroPrice).await?;
    settle_err(client, &wire, QuoteWire::Missing, ErrorCode::MissingPrice).await?;
    settle_err(
        client,
        &wire,
        QuoteWire::Priced(usd_wire(1)),
        ErrorCode::AmountChanged,
    )
    .await?;
    let mut wrong = wire.clone();
    wrong.hold_id.push('x');
    settle_err(client, &wrong, zero(), ErrorCode::HoldMismatch).await?;
    let body = settle_body(wire.clone(), zero())?;
    let response: SettleHoldResponse =
        serde_json::from_str(&client.ok(SETTLE_HOLD.path, &body).await?)?;
    assert_eq!(response.amount, usd_wire(0));
    let state: (String, i64, i64) = sqlx::query_as(
        "SELECT h.state, b.available, b.held FROM holds h JOIN balances b USING(account, currency) \
         WHERE h.account = 'context' AND h.request = 'confirmed-zero'",
    ).fetch_one(pool).await?;
    assert_eq!(state, (String::from("settled"), 420, 0));
    let count: i64 = sqlx::query_scalar("SELECT count(*) FROM entries")
        .fetch_one(pool)
        .await?;
    settle_err(client, &wire, zero(), ErrorCode::AlreadySettled).await?;
    let after: i64 = sqlx::query_scalar("SELECT count(*) FROM entries")
        .fetch_one(pool)
        .await?;
    assert_eq!(count, after);
    Ok(())
}

async fn check_negative_admin_balance(
    wallet: &PostgresWallet<TestClock>,
    client: &Client,
    now: &AtomicU64,
) -> TestResult {
    let usd = |minor_units| Money {
        currency: Currency::Usd,
        minor_units,
    };
    let negative_account = AccountId("negative".into());
    let negative_request = RequestId("negative-request".into());
    let negative_key = KeyId("negative-key".into());
    let negative_id = wallet
        .hold(
            &negative_account,
            &negative_request,
            &negative_key,
            None,
            usd(100),
        )
        .await
        .map_err(|error| format!("{error:?}"))?;
    let basis = original_basis(now);
    wallet
        .save_hold_basis(&negative_account, &negative_request, &negative_id, &basis)
        .await
        .map_err(|error| format!("{error:?}"))?;
    let negative_wire = HoldWire {
        hold_id: negative_id.0,
        account: AccountWire(negative_account.0.clone()),
        request_id: negative_request.0.clone(),
        key_id: KeyIdWire(negative_key.0),
        amount: usd_wire(100),
        created_at: now.load(Ordering::SeqCst),
    };
    let body = settle_body(negative_wire, QuoteWire::Priced(usd_wire(600)))?;
    client.ok(SETTLE_HOLD.path, &body).await?;
    let saved = wallet
        .hold_settlement_context(&negative_account, &negative_request)
        .await?
        .ok_or("missing settlement context")?;
    assert_eq!(saved.basis, basis);
    assert_eq!(saved.resolved_amount, Some(usd(600)));
    let balance_body = r#"{"account":"negative","currency":"USD"}"#;
    let balance: BalanceResponse =
        serde_json::from_str(&client.ok(BALANCE.path, balance_body).await?)?;
    assert_eq!(
        balance.amount,
        SignedMoneyWire {
            currency: CurrencyCode::Usd,
            minor_units: -500,
        }
    );
    assert!(matches!(
        wallet
            .hold(
                &negative_account,
                &RequestId("negative-new-hold".into()),
                &KeyId("negative-new-key".into()),
                None,
                usd(1),
            )
            .await,
        Err(WalletError::Rejected(BillingRejection::InsufficientBalance))
    ));
    Ok(())
}

async fn check_admin_overdraft_limit(
    wallet: &PostgresWallet<TestClock>,
    client: &Client,
    now: &AtomicU64,
) -> TestResult {
    let usd = |minor_units| Money {
        currency: Currency::Usd,
        minor_units,
    };
    let overdraft_account = AccountId("overdraft".into());
    let overdraft_request = RequestId("overdraft-request".into());
    let overdraft_key = KeyId("overdraft-key".into());
    let overdraft_id = wallet
        .hold(
            &overdraft_account,
            &overdraft_request,
            &overdraft_key,
            None,
            usd(100),
        )
        .await
        .map_err(|error| format!("{error:?}"))?;
    let basis = original_basis(now);
    wallet
        .save_hold_basis(
            &overdraft_account,
            &overdraft_request,
            &overdraft_id,
            &basis,
        )
        .await
        .map_err(|error| format!("{error:?}"))?;
    let overdraft_wire = HoldWire {
        hold_id: overdraft_id.0,
        account: AccountWire(overdraft_account.0.clone()),
        request_id: overdraft_request.0.clone(),
        key_id: KeyIdWire(overdraft_key.0),
        amount: usd_wire(100),
        created_at: now.load(Ordering::SeqCst),
    };
    settle_err(
        client,
        &overdraft_wire,
        QuoteWire::Priced(usd_wire(5_000_000_101)),
        ErrorCode::OverdraftLimitExceeded,
    )
    .await?;
    assert_eq!(
        wallet
            .held(&overdraft_account, &overdraft_request)
            .await
            .map_err(|error| format!("{error:?}"))?,
        usd(100)
    );
    assert_eq!(
        wallet
            .balance(&overdraft_account, Currency::Usd)
            .await
            .map_err(|error| format!("{error:?}"))?,
        SignedMoney {
            currency: Currency::Usd,
            minor_units: 0,
        }
    );
    let body = client.ok(LIST_HOLDS.path, "{}").await?;
    let overdraft_pending: ListHoldsResponse = serde_json::from_str(&body)?;
    assert!(matches!(
        overdraft_pending.holds.as_slice(),
        [SuspendedWire::SettleUnfinished { hold, amount }]
            if hold.hold_id == overdraft_wire.hold_id
                && *amount == usd_wire(5_000_000_101)
    ));
    let saved = wallet
        .hold_settlement_context(&overdraft_account, &overdraft_request)
        .await?
        .ok_or("missing overdraft context")?;
    assert_eq!(saved.basis, basis);
    assert_eq!(saved.resolved_amount, Some(usd(5_000_000_101)));
    release_err(client, &overdraft_wire, ErrorCode::WrongAction).await?;
    Ok(())
}

#[tokio::test]
async fn admin_postgres_hold_context_guards_and_overdraft_are_consistent() -> TestResult {
    let Some(url) = database_url() else {
        return Ok(());
    };
    let (guard, pool) = schema_pool(&url, "admhc").await?;
    let schema = guard.schema.as_deref().ok_or("schema")?.to_owned();
    let scoped = pr_scoped_url(&url, &schema);
    let lock = InstanceLock::try_acquire(&scoped, InstanceLock::DEFAULT_TTL)
        .await
        .map_err(|error| format!("{error:?}"))?
        .ok_or("instance lock")?;
    let now = Arc::new(AtomicU64::new(1_700_000_000_000));
    let fenced = lock
        .connect_wallet_with_clock(TestClock(Arc::clone(&now)))
        .await
        .map_err(|error| format!("{error:?}"))?;
    let wallet = fenced.wallet();
    let stub = Arc::new(FailingBackend);
    let active = ActiveHolds::default();
    let services = AdminServices::new(Arc::clone(&stub), Arc::clone(&stub))
        .with_postgres_wallet(fenced.clone(), active.clone())
        .with_billing_queries(pool.clone());
    let token = secret();
    let server = Server::start(Some(load_admin(&token)?), services).await?;
    let client = Client {
        addr: server.addr,
        auth: format!("Bearer {token}"),
    };
    let run: TestResult = async {
        seed_admin_hold_accounts(&wallet).await?;
        check_active_admin_hold(&wallet, &client, &active, &now, &pool).await?;
        check_confirmed_admin_hold(&wallet, &client, &pool, &now).await?;
        check_negative_admin_balance(&wallet, &client, &now).await?;
        check_admin_overdraft_limit(&wallet, &client, &now).await?;
        assert_ledger(&pool).await
    }
    .await;
    server.stop().await?;
    lock.release().await;
    let clean = guard.cleanup().await;
    run?;
    clean
}

const PR_CH: &str = "ch-qiniu";
fn pr_prices(inp: u64, out: u64) -> TokenPrices {
    let usd = |minor_units| Money {
        currency: Currency::Usd,
        minor_units,
    };
    TokenPrices {
        input: usd(inp),
        cached_input: usd(0),
        output: usd(out),
    }
}
fn pr_selling(id: &str, model: &str, p: TokenPrices, at: u64) -> SellingPriceVersion {
    SellingPriceVersion {
        id: SellingPriceVersionId(id.to_owned()),
        channel: ChannelId(PR_CH.to_owned()),
        model: ModelId(model.to_owned()),
        cost: p,
        selling: p,
        effective_at: UnixMillis(at),
        official: OfficialPriceVersionId(format!("off-{id}")),
        discount: DiscountVersionId(NO_DISCOUNT_VERSION_ID.to_owned()),
    }
}
async fn pr_run(
    store: &PostgresPriceVersions,
    id: &str,
    m: &str,
    at: u64,
    fm: (FetchStatus, MappingStatus),
    thr: ChangeThreshold,
) -> TestResult<ReviewOutcome> {
    let (ch, mid) = (ChannelId(PR_CH.into()), ModelId(m.into()));
    let chk = CandidateCheck::new(id.into(), ch, mid, UnixMillis(at), fm.0, fm.1, thr);
    let res = store
        .review_candidate(&chk, &WriteAlertSink::new(Vec::new()))
        .await;
    res.map_err(|e| format!("{e:?}").into())
}
async fn pr_recheck(
    store: &PostgresPriceVersions,
    id: &str,
    m: &str,
    at: u64,
    thr: ChangeThreshold,
) -> TestResult<ReviewOutcome> {
    let fm = (FetchStatus::Succeeded, MappingStatus::Mapped);
    pr_run(store, id, m, at, fm, thr).await
}
async fn pr_queue_spike(
    store: &PostgresPriceVersions,
    pid: &str,
    model: &str,
    at: u64,
    old_in: u64,
    new_in: u64,
) -> TestResult {
    let (oid, cid) = (format!("old-{pid}"), format!("cand-{pid}"));
    let old = pr_selling(&oid, model, pr_prices(old_in, old_in * 4), 100);
    let cand = pr_selling(&cid, model, pr_prices(new_in, new_in * 4), at);
    assert!(store.insert_selling(old).await.is_ok());
    assert!(store.insert_candidate(cand).await.is_ok());
    let got = pr_recheck(store, pid, model, at, ChangeThreshold::default()).await?;
    assert!(matches!(got, ReviewOutcome::Queued(_)));
    Ok(())
}
async fn pr_count(pool: &PgPool, table: &str) -> TestResult<i64> {
    let q = sqlx::AssertSqlSafe(format!("SELECT COUNT(*)::BIGINT FROM {table}"));
    Ok(sqlx::query_scalar(q).fetch_one(pool).await?)
}
fn pr_scoped_url(url: &str, schema: &str) -> String {
    let sep = if url.contains('?') { '&' } else { '?' };
    format!("{url}{sep}options=-c%20search_path%3D{schema}")
}
async fn pr_setup(
    url: &str,
    prefix: &str,
) -> TestResult<(SchemaGuard, PgPool, PostgresPriceVersions)> {
    let (guard, pool) = schema_pool(url, prefix).await?;
    let store = pricing::from_pool(pool.clone()).await?.store().clone();
    migrate_price_reviews_pool(&pool).await?;
    Ok((guard, pool, store))
}
async fn pr_server(pool: PgPool) -> TestResult<(Server, Client)> {
    let token = secret();
    let stub = Arc::new(FailingBackend);
    let services = AdminServices::new(Arc::clone(&stub), stub).with_price_reviews(pool);
    let server = Server::start(Some(load_admin(&token)?), services).await?;
    let client = Client {
        addr: server.addr,
        auth: format!("Bearer {token}"),
    };
    Ok((server, client))
}
async fn pr_decision(pool: &PgPool, id: &str) -> TestResult<String> {
    let q = "SELECT decision FROM router_price_review_decisions WHERE pending_id = $1";
    Ok(sqlx::query_scalar(q).bind(id).fetch_one(pool).await?)
}
async fn pr_seed(store: &PostgresPriceVersions, pool: &PgPool) -> TestResult {
    let def = ChangeThreshold::default();
    let (f_ok, f_bad) = (FetchStatus::Succeeded, FetchStatus::Failed);
    let (m_ok, m_bad) = (MappingStatus::Mapped, MappingStatus::Failed);
    for (id, m, at, f, map) in [
        ("p-null-fetch", "m-nf", 110, f_bad, m_ok),
        ("p-null-map", "m-nm", 120, f_ok, m_bad),
    ] {
        let got = pr_run(store, id, m, at, (f, map), def).await?;
        assert!(matches!(got, ReviewOutcome::Queued(_)));
    }
    for (pid, m, at, new_in) in [
        ("p-b", "m-b", 200, 5_000),
        ("p-a", "m-a", 200, 6_000),
        ("p-early", "m-early", 150, 4_000),
        ("p-rej", "m-rej", 250, 7_000),
    ] {
        pr_queue_spike(store, pid, m, at, 1_000, new_in).await?;
    }
    let wide = ChangeThreshold::new(1000)?;
    for (pid, m, at) in [("p-auto-1", "m-auto-1", 210), ("p-auto-2", "m-auto-2", 220)] {
        pr_queue_spike(store, pid, m, at, 1_000, 5_000).await?;
        let got = pr_recheck(store, &format!("recheck-{pid}"), m, at, wide).await?;
        assert!(matches!(got, ReviewOutcome::Promoted(_)));
    }
    let zero_v = pr_selling("cand-zero", "m-zero", pr_prices(0, 4_000), 300);
    assert!(store.insert_candidate(zero_v).await.is_ok());
    let got = pr_recheck(store, "p-zero", "m-zero", 300, def).await?;
    assert!(matches!(got, ReviewOutcome::Queued(_)));
    let miss_sql = "INSERT INTO pending_confirmations (id, channel, model, candidate_at, \
        created_at, reasons) VALUES ('p-miss', $1, 'm-miss', 350, 350, 'missing_price')";
    sqlx::query(miss_sql).bind(PR_CH).execute(pool).await?;
    Ok(())
}
async fn pr_list(client: &Client, body: &str) -> TestResult<Vec<String>> {
    let raw = client.ok(LIST_PRICE_REVIEWS.path, body).await?;
    let list: PriceReviewList = serde_json::from_str(&raw)?;
    assert!(list.items.iter().all(|it| it.state == ReviewState::Pending));
    Ok(list.items.into_iter().map(|it| it.id).collect())
}
async fn pr_ok(client: &Client, path: &str, id: &str, state: ReviewState) -> TestResult {
    let req = serde_json::json!({"id": id}).to_string();
    let got: PriceReview = serde_json::from_str(&client.ok(path, &req).await?)?;
    let want = PriceReview {
        id: id.into(),
        state,
    };
    assert_eq!(got, want);
    Ok(())
}
async fn pr_err(client: &Client, path: &str, id: &str, code: ErrorCode) -> TestResult {
    let req = serde_json::json!({"id": id}).to_string();
    client.err(path, &req, code).await
}
async fn pr_404(client: &Client, path: &str, id: &str) -> TestResult {
    let body = serde_json::json!({"id": id}).to_string();
    let (st, _, resp) = client.send(path, Some(&client.auth), &body).await?;
    assert_eq!((st, resp.as_str()), (404, ""));
    Ok(())
}
async fn pr_sell(
    store: &PostgresPriceVersions,
    m: &str,
    at: u64,
) -> TestResult<SellingPriceVersion> {
    let (ch, mid) = (ChannelId(PR_CH.into()), ModelId(m.into()));
    let res = store.selling_at(&ch, &mid, UnixMillis(at)).await;
    res.map_err(|e| format!("{e:?}").into())
}
async fn pr_counts(pool: &PgPool) -> TestResult<(i64, i64)> {
    Ok((
        pr_count(pool, "router_price_review_decisions").await?,
        pr_count(pool, "selling_price_versions").await?,
    ))
}
async fn pr_check_confirm_reject(
    client: &Client,
    store: &PostgresPriceVersions,
    pool: &PgPool,
) -> TestResult<i64> {
    let (cf, rj) = (CONFIRM_PRICE_REVIEW.path, REJECT_PRICE_REVIEW.path);
    let (old, spike) = (pr_prices(1_000, 4_000), pr_prices(6_000, 24_000));
    assert_eq!(pr_sell(store, "m-a", 200).await?.selling, old);
    pr_ok(client, cf, "p-a", ReviewState::Confirmed).await?;
    let after_a = pr_sell(store, "m-a", 200).await?;
    let want = (spike, UnixMillis(200));
    assert_eq!((after_a.selling, after_a.effective_at), want);
    let (d1, s1) = pr_counts(pool).await?;
    assert_eq!(d1, 1);
    pr_ok(client, cf, "p-a", ReviewState::Confirmed).await?;
    assert_eq!(pr_counts(pool).await?, (1, s1));
    pr_err(client, rj, "p-a", ErrorCode::WrongAction).await?;
    assert_eq!(pr_sell(store, "m-a", 200).await?.selling, spike);
    pr_ok(client, rj, "p-rej", ReviewState::Rejected).await?;
    assert_eq!(pr_counts(pool).await?, (2, s1));
    assert_eq!(pr_sell(store, "m-rej", 250).await?.selling, old);
    pr_ok(client, rj, "p-rej", ReviewState::Rejected).await?;
    pr_err(client, cf, "p-rej", ErrorCode::WrongAction).await?;
    assert_eq!(pr_counts(pool).await?, (2, s1));
    Ok(s1)
}

async fn pr_check_edges(client: &Client, pool: &PgPool, s1: i64) -> TestResult {
    let (cf, rj) = (CONFIRM_PRICE_REVIEW.path, REJECT_PRICE_REVIEW.path);
    pr_err(client, cf, "p-zero", ErrorCode::ZeroPrice).await?;
    pr_err(client, cf, "p-miss", ErrorCode::MissingPrice).await?;
    assert_eq!(pr_counts(pool).await?, (2, s1));
    pr_ok(client, cf, "p-auto-1", ReviewState::Confirmed).await?;
    pr_ok(client, cf, "p-auto-1", ReviewState::Confirmed).await?;
    pr_err(client, rj, "p-auto-2", ErrorCode::WrongAction).await?;
    assert_eq!(pr_counts(pool).await?, (3, s1));
    for bad_id in ["unknown-id", "bad\0id", "p-null-fetch", "p-null-map"] {
        pr_404(client, cf, bad_id).await?;
        pr_404(client, rj, bad_id).await?;
    }
    assert_eq!(pr_counts(pool).await?, (3, s1));
    Ok(())
}

#[tokio::test]
async fn price_reviews_migration_is_idempotent_and_insert_only() -> TestResult {
    let conn_err = migrate_price_reviews("postgres://u:secret-pw@127.0.0.1:99999/db")
        .await
        .unwrap_err();
    assert!(matches!(conn_err, PriceReviewsMigrateError::Connect(_)));
    assert_eq!(conn_err.to_string(), "price reviews migration failed");
    assert!(!conn_err.to_string().contains("secret-pw"));

    let Some(url) = database_url() else {
        return Ok(());
    };
    let (empty_guard, empty_pool) = schema_pool(&url, "prme").await?;
    let exec_err = migrate_price_reviews_pool(&empty_pool).await.unwrap_err();
    assert!(matches!(exec_err, PriceReviewsMigrateError::Execute(_)));
    assert_eq!(exec_err.to_string(), "price reviews migration failed");
    empty_guard.cleanup().await?;

    let (guard, pool) = schema_pool(&url, "prmi").await?;
    let schema = guard.schema.as_deref().ok_or("schema")?.to_owned();
    let scoped = pr_scoped_url(&url, &schema);
    let run: TestResult = async {
        let store = pricing::from_pool(pool.clone()).await?.store().clone();
        migrate_price_reviews(&scoped).await?;
        migrate_price_reviews(&scoped).await?;
        pr_queue_spike(&store, "p-trig", "m-trig", 200, 1_000, 5_000).await?;
        sqlx::query(
            "INSERT INTO router_price_review_decisions (pending_id, decision, decided_at) \
             VALUES ('p-trig', 'rejected', 123)",
        )
        .execute(&pool)
        .await?;
        for sql in [
            "UPDATE router_price_review_decisions SET decision = 'confirmed' WHERE pending_id = 'p-trig'",
            "DELETE FROM router_price_review_decisions",
            "TRUNCATE TABLE router_price_review_decisions",
        ] {
            assert!(sqlx::query(sql).execute(&pool).await.is_err());
        }
        let wide = ChangeThreshold::new(1000)?;
        assert!(pr_recheck(&store, "re-trig", "m-trig", 200, wide).await.is_err());
        let dup = pr_selling("direct-trig", "m-trig", pr_prices(5_000, 20_000), 200);
        assert!(store.insert_selling(dup).await.is_err());
        let mut tx = pool.begin().await?;
        sqlx::query("SET LOCAL search_path = pg_catalog").execute(&mut *tx).await?;
        let cross_sql = format!(
            "INSERT INTO {schema}.selling_price_versions \
             SELECT * FROM {schema}.selling_candidate_versions WHERE id = 'cand-p-trig'"
        );
        let err = sqlx::query(sqlx::AssertSqlSafe(cross_sql)).execute(&mut *tx).await.unwrap_err();
        assert!(err.to_string().contains("selling_price_versions rejects rejected pending candidate"));
        tx.rollback().await?;
        assert_eq!(pr_sell(&store, "m-trig", 200).await?.effective_at, UnixMillis(100));
        let later = pr_selling("later-trig", "m-trig", pr_prices(5_000, 20_000), 201);
        store.insert_selling(later).await.map_err(|e| format!("{e:?}"))?;
        assert_eq!(pr_count(&pool, "router_price_review_decisions").await?, 1);
        assert_eq!(pr_count(&pool, "pending_auto_promotions").await?, 0);
        Ok(())
    }
    .await;
    let clean = guard.cleanup().await;
    run?;
    clean
}

#[tokio::test]
async fn channel_metrics_migration_is_idempotent() -> TestResult {
    let Some(url) = database_url() else {
        return Ok(());
    };
    let (guard, pool) = schema_pool(&url, "chmi").await?;
    let run: TestResult = async {
        migrate_channel_metrics_pool(&pool).await?;
        migrate_channel_metrics_pool(&pool).await?;

        let table_exists: bool =
            sqlx::query_scalar("SELECT to_regclass('router_channel_metric_samples') IS NOT NULL")
                .fetch_one(&pool)
                .await?;
        assert!(table_exists);

        let index_exists: bool = sqlx::query_scalar(
            "SELECT to_regclass('router_channel_metric_samples_window_idx') IS NOT NULL",
        )
        .fetch_one(&pool)
        .await?;
        assert!(index_exists);
        Ok(())
    }
    .await;
    let clean = guard.cleanup().await;
    run?;
    clean
}

type ChannelMetricSampleRow = (
    String,
    String,
    i64,
    bool,
    bool,
    Option<i64>,
    Option<i64>,
    Option<i64>,
);

fn successful_channel_metric_sample() -> ChannelMetricSample<'static> {
    ChannelMetricSample {
        channel: "channel-a",
        model: "model-a",
        recorded_at: 1_700_000_000_000,
        counted: true,
        failed: false,
        ttft_millis: Some(125),
        output_tokens: Some(42),
        output_millis: Some(840),
    }
}

fn failed_channel_metric_sample() -> ChannelMetricSample<'static> {
    ChannelMetricSample {
        channel: "channel-a",
        model: "model-a",
        recorded_at: 1_700_000_000_001,
        counted: true,
        failed: true,
        ttft_millis: Some(250),
        output_tokens: Some(8),
        output_millis: Some(400),
    }
}

fn client_4xx_channel_metric_sample() -> ChannelMetricSample<'static> {
    ChannelMetricSample {
        channel: "channel-a",
        model: "model-a",
        recorded_at: 1_700_000_000_002,
        counted: false,
        failed: false,
        ttft_millis: None,
        output_tokens: None,
        output_millis: None,
    }
}

fn invalid_channel_metric_sample() -> ChannelMetricSample<'static> {
    ChannelMetricSample {
        channel: "channel-a",
        model: "model-a",
        recorded_at: 1_700_000_000_003,
        counted: false,
        failed: true,
        ttft_millis: None,
        output_tokens: None,
        output_millis: None,
    }
}

async fn assert_channel_metric_sample_row(
    pool: &PgPool,
    id: i64,
    expected: ChannelMetricSampleRow,
) -> TestResult {
    let actual: ChannelMetricSampleRow = sqlx::query_as(
        "SELECT channel, model, recorded_at, counted, failed, ttft_millis, \
         output_tokens, output_millis FROM router_channel_metric_samples WHERE id = $1",
    )
    .bind(id)
    .fetch_one(pool)
    .await?;
    assert_eq!(actual, expected);
    Ok(())
}

#[tokio::test]
async fn channel_metric_samples_insert_one_row_per_request() -> TestResult {
    let Some(url) = database_url() else {
        return Ok(());
    };
    let (guard, pool) = schema_pool(&url, "chmw").await?;
    let run: TestResult = async {
        migrate_channel_metrics_pool(&pool).await?;
        let first_id =
            insert_channel_metric_sample_pool(&pool, successful_channel_metric_sample()).await?;
        assert_channel_metric_sample_row(
            &pool,
            first_id,
            (
                "channel-a".to_owned(),
                "model-a".to_owned(),
                1_700_000_000_000,
                true,
                false,
                Some(125),
                Some(42),
                Some(840),
            ),
        )
        .await?;

        let second_id =
            insert_channel_metric_sample_pool(&pool, failed_channel_metric_sample()).await?;
        let client_4xx_id =
            insert_channel_metric_sample_pool(&pool, client_4xx_channel_metric_sample()).await?;
        let rows: Vec<(i64, i64, bool, bool)> = sqlx::query_as(
            "SELECT id, recorded_at, counted, failed FROM router_channel_metric_samples \
             WHERE channel = $1 AND model = $2 ORDER BY recorded_at",
        )
        .bind("channel-a")
        .bind("model-a")
        .fetch_all(&pool)
        .await?;
        assert_eq!(
            rows,
            vec![
                (first_id, 1_700_000_000_000, true, false),
                (second_id, 1_700_000_000_001, true, true),
                (client_4xx_id, 1_700_000_000_002, false, false),
            ]
        );

        let invalid =
            insert_channel_metric_sample_pool(&pool, invalid_channel_metric_sample()).await;
        assert!(matches!(
            invalid,
            Err(ChannelMetricSampleWriteError::InvalidFlags)
        ));
        Ok(())
    }
    .await;
    let clean = guard.cleanup().await;
    run?;
    clean
}

fn metric_sample(
    channel: &'static str,
    model: &'static str,
    recorded_at: i64,
    flags: (bool, bool),
    ttft_millis: Option<i64>,
    output: (Option<i64>, Option<i64>),
) -> ChannelMetricSample<'static> {
    ChannelMetricSample {
        channel,
        model,
        recorded_at,
        counted: flags.0,
        failed: flags.1,
        ttft_millis,
        output_tokens: output.0,
        output_millis: output.1,
    }
}

async fn insert_channel_a_metric_samples(pool: &PgPool, now: i64) -> TestResult {
    let window_start = now - 3_600_000;
    for sample in [
        metric_sample(
            "channel-a",
            "model-a",
            window_start,
            (true, true),
            Some(1),
            (Some(100), Some(100)),
        ),
        metric_sample(
            "channel-a",
            "model-a",
            window_start + 1,
            (true, false),
            Some(100),
            (Some(40), Some(800)),
        ),
        metric_sample(
            "channel-a",
            "model-a",
            now - 3_000_000,
            (true, true),
            Some(300),
            (Some(10), Some(200)),
        ),
        metric_sample(
            "channel-a",
            "model-a",
            now - 2_000_000,
            (false, false),
            Some(1),
            (Some(1_000), Some(1)),
        ),
        metric_sample(
            "channel-a",
            "model-a",
            now,
            (true, false),
            Some(500),
            (Some(5), Some(100)),
        ),
        metric_sample(
            "channel-a",
            "model-a",
            now + 1,
            (true, true),
            Some(1),
            (Some(1_000), Some(1)),
        ),
    ] {
        insert_channel_metric_sample_pool(pool, sample).await?;
    }
    Ok(())
}

async fn insert_other_metric_samples(pool: &PgPool, now: i64) -> TestResult {
    for sample in [
        metric_sample(
            "channel-b",
            "model-a",
            now - 1_000_000,
            (true, false),
            Some(200),
            (Some(30), Some(300)),
        ),
        metric_sample(
            "channel-b",
            "model-b",
            now - 500_000,
            (true, false),
            Some(1),
            (Some(1_000), Some(1)),
        ),
    ] {
        insert_channel_metric_sample_pool(pool, sample).await?;
    }
    Ok(())
}

#[tokio::test]
async fn channel_metric_reads_aggregate_rolling_hour() -> TestResult {
    let Some(url) = database_url() else {
        return Ok(());
    };
    let (guard, pool) = schema_pool(&url, "chmr").await?;
    let run: TestResult = async {
        migrate_channel_metrics_pool(&pool).await?;
        let now = 1_700_003_600_000_i64;
        insert_channel_a_metric_samples(&pool, now).await?;
        insert_other_metric_samples(&pool, now).await?;

        let channel = read_channel_metrics_pool(&pool, "channel-a", "model-a", now).await?;
        assert_eq!(
            (
                channel.requests,
                channel.failures,
                channel.ttft_p50_millis,
                channel.output_tokens_per_second,
            ),
            (3, 1, Some(300), Some(50)),
        );

        let averages = read_model_averages_pool(&pool, "model-a", now).await?;
        assert_eq!(
            (averages.ttft_p50_millis, averages.output_tokens_per_second,),
            (Some(200), Some(60)),
        );
        Ok(())
    }
    .await;
    let clean = guard.cleanup().await;
    run?;
    clean
}

#[tokio::test]
async fn channel_metric_reads_return_empty_values_without_samples() -> TestResult {
    let Some(url) = database_url() else {
        return Ok(());
    };
    let (guard, pool) = schema_pool(&url, "chre").await?;
    let run: TestResult = async {
        migrate_channel_metrics_pool(&pool).await?;
        let now = 1_700_003_600_000_i64;
        let channel = read_channel_metrics_pool(&pool, "channel-empty", "model-empty", now).await?;
        assert_eq!(
            (
                channel.requests,
                channel.failures,
                channel.ttft_p50_millis,
                channel.output_tokens_per_second,
            ),
            (0, 0, None, None),
        );
        let averages = read_model_averages_pool(&pool, "model-empty", now).await?;
        assert_eq!(
            (averages.ttft_p50_millis, averages.output_tokens_per_second,),
            (None, None),
        );
        Ok(())
    }
    .await;
    let clean = guard.cleanup().await;
    run?;
    clean
}

#[tokio::test]
async fn price_reviews_confirm_succeeds_with_single_connection_pool() -> TestResult {
    let Some(url) = database_url() else {
        return Ok(());
    };
    let (guard, setup_pool, store) = pr_setup(&url, "pr1c").await?;
    let schema = guard.schema.as_deref().ok_or("schema")?.to_owned();
    pr_queue_spike(&store, "p-one", "m-one", 200, 1_000, 6_000).await?;
    let one_pool = PgPoolOptions::new()
        .max_connections(1)
        .acquire_timeout(Duration::from_secs(2))
        .connect(&pr_scoped_url(&url, &schema))
        .await?;
    let (server, client) = pr_server(one_pool.clone()).await?;
    let cf = CONFIRM_PRICE_REVIEW.path;
    let run: TestResult = async {
        pr_ok(&client, cf, "p-one", ReviewState::Confirmed).await?;
        let eff = pr_sell(&store, "m-one", 200).await?;
        let want = (pr_prices(6_000, 24_000), UnixMillis(200));
        assert_eq!((eff.selling, eff.effective_at), want);
        assert_eq!(pr_decision(&setup_pool, "p-one").await?, "confirmed");
        Ok(())
    }
    .await;
    one_pool.close().await;
    let (stop, clean) = (server.stop().await, guard.cleanup().await);
    run?;
    stop?;
    clean
}

#[tokio::test]
async fn admin_price_reviews_end_to_end_with_real_postgres() -> TestResult {
    let Some(url) = database_url() else {
        return Ok(());
    };
    let (guard, pool, store) = pr_setup(&url, "prad").await?;
    let (server, client) = pr_server(pool.clone()).await?;
    let run: TestResult = async {
        let (bad, auth) = (Some("Bearer wrong-token"), Some(client.auth.as_str()));
        for r in [
            LIST_PRICE_REVIEWS,
            CONFIRM_PRICE_REVIEW,
            REJECT_PRICE_REVIEW,
        ] {
            client.unauth(r.path, None, "{}").await?;
            client.unauth(r.path, bad, "{}").await?;
            let (st, _, b) = client.send(r.path, auth, r#"{"extra":1}"#).await?;
            assert_eq!((st, b.as_str()), (400, ""));
        }
        assert_eq!(pr_list(&client, "{}").await?, Vec::<String>::new());
        assert_eq!(pr_list(&client, "").await?, Vec::<String>::new());
        pr_seed(&store, &pool).await?;
        let first = pr_list(&client, "{}").await?;
        let all = vec!["p-early", "p-a", "p-b", "p-rej", "p-zero", "p-miss"];
        assert_eq!(first, all);
        assert_eq!(pr_list(&client, "").await?, first);
        let s1 = pr_check_confirm_reject(&client, &store, &pool).await?;
        pr_check_edges(&client, &pool, s1).await?;
        let wide = ChangeThreshold::new(1000)?;
        let re = pr_recheck(&store, "recheck-p-rej", "m-rej", 250, wide).await;
        assert!(re.is_err());
        assert_eq!(
            pr_sell(&store, "m-rej", 250).await?.effective_at,
            UnixMillis(100)
        );
        let left = vec!["p-early", "p-b", "p-zero", "p-miss"];
        assert_eq!(pr_list(&client, "{}").await?, left);
        pr_check_crash_and_races(&client, &store, &pool).await
    }
    .await;
    let (stop, clean) = (server.stop().await, guard.cleanup().await);
    run?;
    stop?;
    clean
}

async fn pr_check_crash_and_races(
    client: &Client,
    store: &PostgresPriceVersions,
    pool: &PgPool,
) -> TestResult {
    let (cf, rj) = (CONFIRM_PRICE_REVIEW.path, REJECT_PRICE_REVIEW.path);
    let (ch, m_cr) = (ChannelId(PR_CH.into()), ModelId("m-crash".into()));
    pr_queue_spike(store, "p-crash", "m-crash", 260, 1_000, 5_000).await?;
    let res = store
        .confirm_candidate(&ch, &m_cr, UnixMillis(260), UnixMillis(260))
        .await;
    assert!(res.is_ok());
    let (d0, s0) = pr_counts(pool).await?;
    pr_err(client, rj, "p-crash", ErrorCode::WrongAction).await?;
    assert_eq!(pr_counts(pool).await?, (d0, s0));
    pr_ok(client, cf, "p-crash", ReviewState::Confirmed).await?;
    assert_eq!(pr_counts(pool).await?, (d0 + 1, s0));

    let wide = ChangeThreshold::new(1000)?;
    let code = |b: &str| serde_json::from_str::<ErrorBody>(b).map(|e| e.code);
    for i in 0_u64..6 {
        let (pid, m, at) = (format!("p-race-{i}"), format!("m-race-{i}"), 400 + i);
        pr_queue_spike(store, &pid, &m, at, 1_000, 5_000).await?;
        let req = serde_json::json!({"id": pid}).to_string();
        let (p1, p2) = if i % 2 == 0 { (cf, rj) } else { (rj, cf) };
        let (a, b) = tokio::join!(
            client.send(p1, Some(&client.auth), &req),
            client.send(p2, Some(&client.auth), &req)
        );
        let ((cs, _, cb), (rs, _, rb)) = if i % 2 == 0 { (a?, b?) } else { (b?, a?) };
        let dec = pr_decision(pool, &pid).await?;
        let eff = pr_sell(store, &m, at).await?.effective_at;
        match (cs, rs) {
            (200, 409) => {
                assert_eq!(code(&rb)?, ErrorCode::WrongAction);
                assert_eq!((dec.as_str(), eff), ("confirmed", UnixMillis(at)));
            }
            (409, 200) => {
                assert_eq!(code(&cb)?, ErrorCode::WrongAction);
                assert_eq!((dec.as_str(), eff), ("rejected", UnixMillis(100)));
                let re = pr_recheck(store, &format!("re-{pid}"), &m, at, wide).await;
                assert!(re.is_err());
                assert_eq!(pr_sell(store, &m, at).await?.effective_at, UnixMillis(100));
            }
            other => return Err(format!("unexpected race statuses {other:?}: {cb} / {rb}").into()),
        }
    }
    Ok(())
}

#[tokio::test]
async fn key_lifecycle_requires_admin_and_stops_authentication() -> TestResult {
    use identity_postgres::{KeyStatus, PostgresKeys};
    use relay_admin::{DISABLE_KEY, REVOKE_KEY};
    let url = std::env::var("DATABASE_URL")?;
    let (bg, bp) = schema_pool(&url, "key_life_b").await?;
    let (ig, ip) = schema_pool(&url, "key_life_i").await?;
    PostgresWallet::<SystemClock>::migrate(&bp).await?;
    let wallet = Arc::new(PostgresWallet::new(bp, SystemClock));
    let store = PostgresKeys::new(ip.clone());
    let keys = Arc::new(from_pool(ip, Arc::clone(&wallet)).await?);
    let token = secret();
    let server = Server::start(
        Some(load_admin(&token)?),
        AdminServices::new(wallet, Arc::clone(&keys)),
    )
    .await?;
    let client = Client {
        addr: server.addr,
        auth: format!("Bearer {token}"),
    };
    client
        .ok(OPEN_ACCOUNT.path, r#"{"account":"alice","currency":"USD"}"#)
        .await?;
    for (action, other, expected) in [
        (DISABLE_KEY, REVOKE_KEY, KeyStatus::Disabled),
        (REVOKE_KEY, DISABLE_KEY, KeyStatus::Revoked),
    ] {
        let body = client.ok(ISSUE_KEY.path, r#"{"account":"alice"}"#).await?;
        let issued: IssuedBody = serde_json::from_str(&body)?;
        let key = KeyId(issued.key_id);
        let payload = serde_json::json!({"key_id": key.0}).to_string();
        client.unauth(action.path, None, &payload).await?;
        let user = format!("Bearer {}", issued.plaintext);
        client.unauth(action.path, Some(&user), &payload).await?;
        for bad in [
            "{}",
            r#"{"key_id":"x","extra":true}"#,
            r#"["unknown"]"#,
            r#"{"key_id":"test\u0000"}"#,
            r#"{"key_id":"   "}"#,
        ] {
            let (code, _, _) = client.send(action.path, Some(&client.auth), bad).await?;
            assert_eq!(code, 400);
        }
        assert!(keys.authenticate(&issued.plaintext).await?.is_some());
        let reply = client.ok(action.path, &payload).await?;
        assert_eq!(
            serde_json::from_str::<serde_json::Value>(&reply)?,
            serde_json::json!({"key_id":key.0})
        );
        assert!(keys.authenticate(&issued.plaintext).await?.is_none());
        client
            .err(
                action.path,
                r#"{"key_id":"unknown"}"#,
                ErrorCode::UnknownKey,
            )
            .await?;
        for route in [action, other] {
            client
                .err(route.path, &payload, ErrorCode::AlreadyInactive)
                .await?;
        }
        assert_eq!(store.get(&key).await?.status, expected);
    }
    server.stop().await?;
    ig.cleanup().await?;
    bg.cleanup().await
}

#[tokio::test]
async fn postgres_rpm_slides_counts_only_allowed_and_isolates_keys() -> TestResult {
    use identity::model::{
        Admission::{Allowed, Throttled},
        RequestsPerMinute as Rpm,
    };
    use identity::ports::RateLimiter;
    use relay_server::identity::KeyLimits;
    let url = std::env::var("DATABASE_URL")?;
    let (bg, bp) = schema_pool(&url, "rpm_b").await?;
    let (ig, ip) = schema_pool(&url, "rpm_i").await?;
    PostgresWallet::<SystemClock>::migrate(&bp).await?;
    let wallet = Arc::new(PostgresWallet::new(bp, SystemClock));
    let keys = from_pool(ip.clone(), Arc::clone(&wallet)).await?;
    let owner = AccountId("rpm-owner".into());
    wallet
        .open_account(&owner, Currency::Usd)
        .await
        .map_err(|err| format!("{err:?}"))?;
    let a = keys.issue(&owner).await.map_err(|_| "issue")?.key;
    let b = keys.issue(&owner).await.map_err(|_| "issue")?.key;
    let limiter = KeyLimits::new(ip.clone());
    assert_eq!(limiter.admit(&a, Rpm(2), UnixMillis(0)).await?, Allowed);
    assert_eq!(limiter.admit(&a, Rpm(2), UnixMillis(1)).await?, Allowed);
    assert_eq!(
        limiter.admit(&a, Rpm(2), UnixMillis(59_999)).await?,
        Throttled
    );
    assert_eq!(
        limiter.admit(&b, Rpm(0), UnixMillis(59_999)).await?,
        Throttled
    );
    assert_eq!(
        limiter.admit(&b, Rpm(1), UnixMillis(59_999)).await?,
        Allowed
    );
    assert_eq!(
        limiter.admit(&a, Rpm(2), UnixMillis(60_000)).await?,
        Allowed
    );
    assert_eq!(
        limiter.admit(&a, Rpm(2), UnixMillis(60_000)).await?,
        Throttled
    );
    assert_eq!(
        limiter.admit(&a, Rpm(2), UnixMillis(60_001)).await?,
        Allowed
    );
    let mut group = tokio::task::JoinSet::new();
    for _ in 0..24 {
        let independent = KeyLimits::new(ip.clone());
        let id = a.clone();
        group.spawn(async move { independent.admit(&id, Rpm(4), UnixMillis(120_001)).await });
    }
    let mut count = 0;
    while let Some(result) = timeout(LIMIT, group.join_next()).await? {
        count += usize::from(result?? == Allowed);
    }
    assert_eq!(count, 4);
    assert_eq!(
        limiter.admit(&a, Rpm(4), UnixMillis(180_000)).await?,
        Throttled
    );
    assert_eq!(
        limiter.admit(&a, Rpm(4), UnixMillis(180_001)).await?,
        Allowed
    );
    assert!(limiter
        .admit(&a, Rpm(4), UnixMillis(u64::MAX))
        .await
        .is_err());
    assert!(limiter
        .admit(&KeyId("missing".into()), Rpm(1), UnixMillis(1))
        .await
        .is_err());
    keys.disable(&a).await.map_err(|_| "disable")?;
    assert!(limiter
        .admit(&a, Rpm(4), UnixMillis(180_002))
        .await
        .is_err());
    ip.close().await;
    assert!(limiter
        .admit(&b, Rpm(4), UnixMillis(180_002))
        .await
        .is_err());
    ig.cleanup().await?;
    bg.cleanup().await
}

#[tokio::test]
async fn key_limit_policy_is_explicit_scoped_and_durable() -> TestResult {
    use relay_server::identity::KeyLimits;
    use serde_json::json;
    let url = std::env::var("DATABASE_URL")?;
    let (bg, bp) = schema_pool(&url, "limits_b").await?;
    let (ig, ip) = schema_pool(&url, "limits_i").await?;
    PostgresWallet::<SystemClock>::migrate(&bp).await?;
    let wallet = Arc::new(PostgresWallet::new(bp, SystemClock));
    let keys = Arc::new(from_pool(ip.clone(), Arc::clone(&wallet)).await?);
    let token = secret();
    let limits = KeyLimits::new(ip.clone());
    let server = Server::start(
        Some(load_admin(&token)?),
        AdminServices::new(wallet, Arc::clone(&keys)).with_key_limits(limits.clone()),
    )
    .await?;
    let client = Client {
        addr: server.addr,
        auth: format!("Bearer {token}"),
    };
    let path = "/admin/v1/keys/limits";
    client
        .ok(OPEN_ACCOUNT.path, r#"{"account":"alice","currency":"USD"}"#)
        .await?;
    let body = client.ok(ISSUE_KEY.path, r#"{"account":"alice"}"#).await?;
    let issued: IssuedBody = serde_json::from_str(&body)?;
    let key = KeyId(issued.key_id);
    let blank = ::identity::model::KeyLimit {
        spend: None,
        requests_per_minute: None,
    };
    assert_eq!(limits.get(&key).await?, Some(blank));
    assert_eq!(limits.get(&KeyId("ghost".into())).await?, None);
    let payload = json!({"account":"alice","key_id":key.0,"requests_per_minute":0,"spend":{"period":"daily","amount":{"currency":"USD","minor_units":0}}});
    client.unauth(path, None, &payload.to_string()).await?;
    let token = format!("Bearer {}", issued.plaintext);
    client
        .unauth(path, Some(&token), &payload.to_string())
        .await?;
    let response = client.ok(path, &payload.to_string()).await?;
    assert_eq!(
        serde_json::from_str::<serde_json::Value>(&response)?,
        payload
    );
    invalid_key_limits(&client, path, &payload).await?;
    let saved = KeyLimits::new(ip.clone())
        .get(&key)
        .await?
        .ok_or("missing")?;
    assert_eq!(
        saved.requests_per_minute,
        Some(::identity::model::RequestsPerMinute(0))
    );
    assert_eq!(
        saved.spend,
        Some(::identity::model::SpendLimit {
            period: ::identity::model::LimitPeriod::Daily,
            amount: Money {
                currency: Currency::Usd,
                minor_units: 0
            }
        })
    );
    for (code, period, amount) in [
        ("monthly", ::identity::model::LimitPeriod::Monthly, 31),
        ("lifetime", ::identity::model::LimitPeriod::Lifetime, 73),
    ] {
        let mut update = payload.clone();
        update["spend"]["period"] = json!(code);
        update["spend"]["amount"]["minor_units"] = json!(amount);
        client.ok(path, &update.to_string()).await?;
        let current = KeyLimits::new(ip.clone())
            .get(&key)
            .await?
            .ok_or("missing")?;
        assert_eq!(
            current.spend,
            Some(::identity::model::SpendLimit {
                period,
                amount: Money {
                    currency: Currency::Usd,
                    minor_units: amount,
                },
            })
        );
    }
    keys.revoke(&key).await.map_err(|_| "revoke")?;
    client
        .err(path, &payload.to_string(), ErrorCode::AlreadyInactive)
        .await?;
    assert_eq!(limits.get(&key).await?, None);
    ip.close().await;
    assert!(limits.get(&key).await.is_err());
    client
        .err(path, &payload.to_string(), ErrorCode::Storage)
        .await?;
    server.stop().await?;
    ig.cleanup().await?;
    bg.cleanup().await
}

async fn invalid_key_limits(
    client: &Client,
    path: &str,
    payload: &serde_json::Value,
) -> TestResult {
    use serde_json::json;
    for field in ["requests_per_minute", "spend", "account", "key_id"] {
        let mut missing = payload.clone();
        missing.as_object_mut().ok_or("object")?.remove(field);
        let (status, _, _) = client
            .send(path, Some(&client.auth), &missing.to_string())
            .await?;
        assert_eq!(status, 400);
    }
    for (field, bad) in [
        ("key_id", json!("bad\0id")),
        ("account", json!("bad\0owner")),
        ("key_id", json!("  ")),
        ("account", json!("")),
        ("requests_per_minute", json!(-1)),
        ("requests_per_minute", json!(u64::MAX)),
        ("unknown", json!(true)),
        (
            "spend",
            json!({"period":"weekly","amount":{"currency":"USD","minor_units":1}}),
        ),
    ] {
        let mut wrong = payload.clone();
        wrong[field] = bad;
        let (status, _, _) = client
            .send(path, Some(&client.auth), &wrong.to_string())
            .await?;
        assert_eq!(status, 400);
    }
    let mut wrong = payload.clone();
    wrong["account"] = json!("other");
    client
        .err(path, &wrong.to_string(), ErrorCode::UnknownKey)
        .await?;
    let mut invalid = payload.clone();
    invalid["spend"]["amount"]["currency"] = json!("CNY");
    client
        .err(path, &invalid.to_string(), ErrorCode::UnsupportedCurrency)
        .await?;
    invalid["spend"]["amount"] = json!({"currency":"USD","minor_units":u64::MAX});
    client
        .err(path, &invalid.to_string(), ErrorCode::Overflow)
        .await?;
    Ok(())
}

#[tokio::test]
async fn customer_type_management_checks_account_payload_and_storage() -> TestResult {
    let url = std::env::var("DATABASE_URL")?;
    let (bg, bp) = schema_pool(&url, "cust_b").await?;
    let (ig, ip) = schema_pool(&url, "cust_i").await?;
    PostgresWallet::<SystemClock>::migrate(&bp).await?;
    let wallet = Arc::new(PostgresWallet::new(bp, SystemClock));
    let keys = Arc::new(from_pool(ip.clone(), Arc::clone(&wallet)).await?);
    let token = secret();
    let server = Server::start(
        Some(load_admin(&token)?),
        AdminServices::new(wallet, keys)
            .with_customer_types(identity_postgres::PostgresKeys::new(ip.clone())),
    )
    .await?;
    let client = Client {
        addr: server.addr,
        auth: format!("Bearer {token}"),
    };
    let set = "/admin/v1/accounts/customer-type";
    let lookup = "/admin/v1/accounts/customer-type/lookup";
    let account = r#"{"account":"alice"}"#;
    let policy = r#"{"account":"alice","customer_type":"quality"}"#;
    for (path, payload) in [(set, policy), (lookup, account)] {
        client.unauth(path, None, payload).await?;
        client.err(path, payload, ErrorCode::NotOpened).await?;
    }
    client
        .ok(OPEN_ACCOUNT.path, r#"{"account":"alice","currency":"USD"}"#)
        .await?;
    assert_eq!(
        client.ok(lookup, account).await?,
        r#"{"account":"alice","customer_type":"stable"}"#
    );
    assert_eq!(client.ok(set, policy).await?, policy);
    assert_eq!(client.ok(set, policy).await?, policy);
    for (path, invalid) in [
        (set, account),
        (set, r#"{"account":"alice","customer_type":"fast"}"#),
        (set, r#"{"account":"alice","customer_type":null}"#),
        (
            set,
            r#"{"account":"alice","customer_type":"stable","key_id":"x"}"#,
        ),
        (set, r#"{"account":"a\u0000","customer_type":"stable"}"#),
        (set, r#"["alice","stable"]"#),
        (lookup, policy),
        (lookup, r#"{"account":" "}"#),
        (lookup, r#"{"account":"\u0000"}"#),
    ] {
        let (status, _, _) = client.send(path, Some(&client.auth), invalid).await?;
        assert_eq!(status, 400);
    }
    assert_eq!(client.ok(lookup, account).await?, policy);
    ip.close().await;
    client.err(set, policy, ErrorCode::Storage).await?;
    client.err(lookup, account, ErrorCode::Storage).await?;
    server.stop().await?;
    ig.cleanup().await?;
    bg.cleanup().await
}
