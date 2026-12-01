#![forbid(unsafe_code)]
#![deny(warnings)]

use std::error::Error;
use std::future::Future;
use std::hash::BuildHasher;
use std::net::SocketAddr;
use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::Duration;

use billing::errors::FundingError;
use billing::model::{Credited, Opened};
use billing::ports::{Funding, Wallet};
use billing_postgres::PostgresWallet;
use identity::errors::KeyLifecycleError;
use identity::model::{IssuedKey, Principal};
use identity::ports::{ApiKeys, KeyLifecycle};
use identity_kernel::model::{AccountId as IdentityAccountId, KeyId as IdentityKeyId};
use kernel::model::{AccountId, CreditId, Currency, Money};
use relay_admin::{
    CreditResponse, ErrorBody, ErrorCode, IssueKeyResponse, OpenAccountResponse, CREDIT, ISSUE_KEY,
    OPEN_ACCOUNT,
};
use relay_server::billing::SystemClock;
use relay_server::identity::{from_pool, KeyService};
use relay_server::{AdminCredential, AdminServices, Bound, Config, ServeError};
use serde::Deserialize;
use sha2::{Digest, Sha256};
use sqlx::postgres::PgPoolOptions;
use sqlx::{Connection, PgConnection, PgPool};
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
    let bad_float =
        r#"{"account":"a","credit_id":"c","amount":{"currency":"USD","minor_units":1.5}}"#;
    for admin in [Some(load_admin(&token)?), None] {
        let configured = admin.is_some();
        let services = AdminServices::new(Arc::clone(&stub), Arc::clone(&stub));
        let server = Server::start(admin, services).await?;
        let client = Client {
            addr: server.addr,
            auth: auth.clone(),
        };
        for (path, body) in [
            (OPEN_ACCOUNT.path, r#"{"account":"a","currency":"USD"}"#),
            (CREDIT.path, credit_ok.as_str()),
            (ISSUE_KEY.path, r#"{"account":"a"}"#),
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
        Money {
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
