#![forbid(unsafe_code)]
#![deny(warnings)]

use std::collections::BTreeMap;
use std::convert::Infallible;
use std::error::Error;
use std::future::Future;
use std::hash::BuildHasher;
use std::io::{self, Read, Write};
use std::net::{Shutdown, SocketAddr, TcpListener};
use std::path::PathBuf;
use std::process::{Command, Output};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;

use billing::errors::{FundingError, FundingRejection};
use billing::model::{Credited, Direction, Entry, EntryRef, LedgerAccount, Opened};
use billing::ports::{Funding, Wallet};
use billing_domain::{check_ledger, AccountFunds, CurrencyFunds, InvariantViolation};
use billing_memory::{ManualClock, MemoryWallet, WalletContract};
use billing_postgres::PostgresWallet;
use identity::errors::{KeyLifecycleError, KeyLifecycleRejection};
use identity::model::{IssuedKey, KeyPlaintext, KeyPrefix};
use identity::ports::KeyLifecycle;
use kernel::model::{AccountId, CreditId, Currency, KeyId, Money, RequestId, UnixMillis};
use kernel::model::{AccountId as IdentityAccountId, KeyId as IdentityKeyId};
use kernel::ports::Clock;
use relay_admin::{
    AccountWire, CreditResponse, CreditedOutcome, CurrencyCode, ErrorBody, ErrorCode, HoldWire,
    IssueKeyResponse, KeyIdWire, ListHoldsResponse, MoneyWire, OpenAccountResponse, OpenedOutcome,
    PriceReview, PriceReviewAction, PriceReviewList, ReleaseHoldResponse, ReviewState,
    SettleHoldResponse,
};
use relay_server::identity::from_pool;
use relay_server::{AdminCredential, AdminServices, Bound, Config, ServeError};
use serde::de::DeserializeOwned;
use serde::Deserialize;
use sha2::{Digest, Sha256};
use sqlx::postgres::{PgPoolOptions, PgRow};
use sqlx::{Connection, PgConnection, PgPool, Row};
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
        let file = format!("rc-{name}-{}-{n}.tmp", std::process::id());
        let path = std::env::temp_dir().join(file);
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
    let mut hex = String::with_capacity(64);
    for byte in Sha256::digest(token.as_bytes()) {
        hex.push(char::from(HEX[usize::from(byte >> 4)]));
        hex.push(char::from(HEX[usize::from(byte & 0x0f)]));
    }
    hex
}
fn load_admin(token: &str) -> TestResult<AdminCredential> {
    let hash = TempFile::write("hash", &sha256_hex(token))?;
    let file_name = hash.0.file_name().ok_or("missing name")?;
    let name = file_name.to_str().ok_or("utf8")?;
    let body = format!(
        "[server]\nlisten = \"127.0.0.1:0\"\n[admin]\ncredential_sha256_file = \"{name}\"\n"
    );
    let cfg = TempFile::write("cfg", &body)?;
    Config::load(&cfg.0)?
        .admin()
        .cloned()
        .ok_or_else(|| "missing admin".into())
}
#[derive(Default)]
struct State {
    accounts: Vec<(String, Currency)>,
    credits: BTreeMap<(String, String), Money>,
    next_key: u64,
}
#[derive(Default)]
struct MemoryAdmin(Mutex<State>);
impl Funding for MemoryAdmin {
    type Error = Infallible;
    fn open_account(
        &self,
        account: &AccountId,
        currency: Currency,
    ) -> impl Future<Output = Result<Opened, FundingError<Self::Error>>> {
        let mut state = self.0.lock().unwrap_or_else(PoisonError::into_inner);
        let pair = (account.0.clone(), currency);
        let outcome = if state.accounts.contains(&pair) {
            Opened::AlreadyOpen
        } else {
            state.accounts.push(pair);
            Opened::Created
        };
        std::future::ready(Ok(outcome))
    }
    fn credit(
        &self,
        account: &AccountId,
        credit: &CreditId,
        amount: Money,
    ) -> impl Future<Output = Result<Credited, FundingError<Self::Error>>> {
        let mut state = self.0.lock().unwrap_or_else(PoisonError::into_inner);
        if !state
            .accounts
            .contains(&(account.0.clone(), amount.currency))
        {
            return std::future::ready(Err(FundingError::Rejected(FundingRejection::NotOpened)));
        }
        let key = (account.0.clone(), credit.0.clone());
        let res = match state.credits.get(&key) {
            Some(old) if *old == amount => Ok(Credited::AlreadyApplied),
            Some(_) => Err(FundingError::Rejected(FundingRejection::ConflictingCredit)),
            None => {
                state.credits.insert(key, amount);
                Ok(Credited::Applied)
            }
        };
        std::future::ready(res)
    }
}
impl KeyLifecycle for MemoryAdmin {
    type Error = Infallible;
    fn issue(
        &self,
        account: &IdentityAccountId,
    ) -> impl Future<Output = Result<IssuedKey, KeyLifecycleError<Self::Error>>> {
        let mut state = self.0.lock().unwrap_or_else(PoisonError::into_inner);
        if !state.accounts.iter().any(|(a, _)| a == &account.0) {
            return std::future::ready(Err(KeyLifecycleError::Rejected(
                KeyLifecycleRejection::AccountUnavailable,
            )));
        }
        state.next_key += 1;
        let id = state.next_key;
        let issued = IssuedKey {
            key: IdentityKeyId(format!("key-{id}")),
            plaintext: KeyPlaintext(format!("sk-live-{id}")),
            prefix: KeyPrefix(format!("sk-live-{id}")),
        };
        std::future::ready(Ok(issued))
    }
    fn revoke(
        &self,
        _key: &IdentityKeyId,
    ) -> impl Future<Output = Result<(), KeyLifecycleError<Self::Error>>> {
        std::future::ready(Err(KeyLifecycleError::Rejected(
            KeyLifecycleRejection::UnknownKey,
        )))
    }
    fn disable(
        &self,
        _key: &IdentityKeyId,
    ) -> impl Future<Output = Result<(), KeyLifecycleError<Self::Error>>> {
        std::future::ready(Err(KeyLifecycleError::Rejected(
            KeyLifecycleRejection::UnknownKey,
        )))
    }
}
struct Server {
    url: String,
    tx: oneshot::Sender<()>,
    task: JoinHandle<Result<(), ServeError>>,
}
impl Server {
    async fn start_services<F, K>(token: &str, services: AdminServices<F, K>) -> TestResult<Self>
    where
        F: Funding + Send + Sync + 'static,
        K: KeyLifecycle + Send + Sync + 'static,
    {
        let bound = Bound::bind(SocketAddr::from(([127, 0, 0, 1], 0))).await?;
        let url = format!("http://{}", bound.local_addr());
        let (tx, rx) = oneshot::channel::<()>();
        let shutdown = async move {
            drop(rx.await);
        };
        let cred = Some(load_admin(token)?);
        let task = tokio::spawn(bound.serve_admin(cred, services, shutdown));
        Ok(Self { url, tx, task })
    }
    async fn start(token: &str, admin: Arc<MemoryAdmin>) -> TestResult<Self> {
        let services = AdminServices::new(Arc::clone(&admin), admin);
        Self::start_services(token, services).await
    }
    async fn stop(self) -> TestResult {
        self.tx.send(()).map_err(|()| "shutdown dropped")?;
        timeout(LIMIT, self.task).await???;
        Ok(())
    }
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct IssuedOutput {
    key_id: String,
    plaintext: String,
    prefix: String,
}
async fn run_cli(
    args: &[&str],
    env_url: Option<&str>,
    env_token: Option<&str>,
) -> TestResult<Output> {
    let owned: Vec<String> = args.iter().map(|s| (*s).to_owned()).collect();
    let url = env_url.map(str::to_owned);
    let token = env_token.map(str::to_owned);
    let out = tokio::task::spawn_blocking(move || {
        let mut cmd = Command::new(env!("CARGO_BIN_EXE_relay-cli"));
        cmd.args(&owned);
        cmd.env_remove("RELAY_ADMIN_URL");
        cmd.env_remove("RELAY_ADMIN_TOKEN");
        if let Some(v) = url {
            cmd.env("RELAY_ADMIN_URL", v);
        }
        if let Some(v) = token {
            cmd.env("RELAY_ADMIN_TOKEN", v);
        }
        cmd.output()
    })
    .await??;
    Ok(out)
}
fn check_redacted(out: &Output, secrets: &[&str]) -> TestResult<(String, String)> {
    let stdout = String::from_utf8(out.stdout.clone())?;
    let stderr = String::from_utf8(out.stderr.clone())?;
    for s in secrets {
        assert!(!stdout.contains(s), "credential leaked to stdout");
        assert!(!stderr.contains(s), "credential leaked to stderr");
    }
    Ok((stdout, stderr))
}
#[tokio::test]
async fn open_credit_and_issue_key_succeed_without_leaking_credentials() -> TestResult {
    let token = secret();
    let token_file = TempFile::write("tok", &format!("{token}\n"))?;
    let tok_path = token_file.0.to_str().ok_or("utf8 path")?;
    let backend = Arc::new(MemoryAdmin::default());
    let server = Server::start(&token, Arc::clone(&backend)).await?;
    let secrets = [token.as_str()];

    let out = run_cli(
        &["open-account", "alice", "USD"],
        Some(&server.url),
        Some(&token),
    )
    .await?;
    assert!(out.status.success());
    let (stdout, _) = check_redacted(&out, &secrets)?;
    let opened: OpenAccountResponse = serde_json::from_str(stdout.trim())?;
    assert_eq!(opened.outcome, OpenedOutcome::Created);

    let mut args = vec!["--url", &server.url, "--token-file", tok_path];
    args.extend_from_slice(&["open-account", "alice", "USD"]);
    let out = run_cli(&args, None, None).await?;
    assert!(out.status.success());
    let (stdout, _) = check_redacted(&out, &secrets)?;
    let reopened: OpenAccountResponse = serde_json::from_str(stdout.trim())?;
    assert_eq!(reopened.outcome, OpenedOutcome::AlreadyOpen);

    let mut args = vec!["--url", &server.url, "--token-file", tok_path];
    args.extend_from_slice(&["credit", "alice", "d1", "USD", "500"]);
    let out = run_cli(&args, None, None).await?;
    assert!(out.status.success());
    let (stdout, _) = check_redacted(&out, &secrets)?;
    let credited: CreditResponse = serde_json::from_str(stdout.trim())?;
    assert_eq!(credited.outcome, CreditedOutcome::Applied);

    let credit_args = &["credit", "alice", "d1", "USD", "500"];
    let out = run_cli(credit_args, Some(&server.url), Some(&token)).await?;
    assert!(out.status.success());
    let (stdout, _) = check_redacted(&out, &secrets)?;
    let dup: CreditResponse = serde_json::from_str(stdout.trim())?;
    assert_eq!(dup.outcome, CreditedOutcome::AlreadyApplied);

    let conflict_args = &["credit", "alice", "d1", "USD", "600"];
    let out = run_cli(conflict_args, Some(&server.url), Some(&token)).await?;
    assert_eq!(out.status.code(), Some(1));
    let (_, stderr) = check_redacted(&out, &secrets)?;
    assert!(stderr.contains("409") && stderr.contains("conflicting credit"));

    let out = run_cli(&["issue-key", "alice"], Some(&server.url), Some(&token)).await?;
    assert!(out.status.success());
    let (stdout, _) = check_redacted(&out, &secrets)?;
    let _wire: IssueKeyResponse = serde_json::from_str(stdout.trim())?;
    let issued: IssuedOutput = serde_json::from_str(stdout.trim())?;
    assert_eq!(issued.key_id, "key-1");
    assert_eq!(issued.plaintext, "sk-live-1");
    assert_eq!(issued.prefix, "sk-live-1");

    let recorded = {
        let state = backend.0.lock().unwrap_or_else(PoisonError::into_inner);
        let key = ("alice".to_owned(), "d1".to_owned());
        state.credits.get(&key).copied()
    };
    assert_eq!(
        recorded,
        Some(Money {
            currency: Currency::Usd,
            minor_units: 500,
        })
    );
    server.stop().await
}
#[tokio::test]
async fn rejects_cli_token_flag_bad_auth_and_invalid_inputs() -> TestResult {
    let token = secret();
    let wrong = secret();
    let backend = Arc::new(MemoryAdmin::default());
    let server = Server::start(&token, backend).await?;
    let secrets = [token.as_str(), wrong.as_str()];

    let mut args = vec!["--url", &server.url, "--token", &token];
    args.extend_from_slice(&["open-account", "a", "USD"]);
    let out = run_cli(&args, None, None).await?;
    assert_eq!(out.status.code(), Some(2));
    check_redacted(&out, &secrets)?;

    let out = run_cli(&["open-account", "a", "USD"], Some(&server.url), None).await?;
    assert_eq!(out.status.code(), Some(1));
    check_redacted(&out, &secrets)?;

    let out = run_cli(
        &["open-account", "a", "USD"],
        Some(&server.url),
        Some(&wrong),
    )
    .await?;
    assert_eq!(out.status.code(), Some(1));
    let (_, stderr) = check_redacted(&out, &secrets)?;
    assert!(stderr.contains("401") && stderr.contains("unauthorized"));

    let out = run_cli(&["issue-key", "ghost"], Some(&server.url), Some(&token)).await?;
    assert_eq!(out.status.code(), Some(1));
    let (_, stderr) = check_redacted(&out, &secrets)?;
    assert!(stderr.contains("404") && stderr.contains("account unavailable"));

    for bad_amount in ["1.5", "0", "-10"] {
        let bad_args = &["credit", "a", "c1", "USD", bad_amount];
        let out = run_cli(bad_args, Some(&server.url), Some(&token)).await?;
        assert_eq!(out.status.code(), Some(2));
        check_redacted(&out, &secrets)?;
    }
    server.stop().await
}
#[derive(Clone, Default)]
struct SharedLog(Arc<Mutex<Vec<u8>>>);
impl Write for SharedLog {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        self.0
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .extend_from_slice(buf);
        Ok(buf.len())
    }
    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}
const fn usd_wire(minor_units: u64) -> MoneyWire {
    MoneyWire {
        currency: CurrencyCode::Usd,
        minor_units,
    }
}
fn hold_wire(id: &str, req: &str, key: &str, units: u64, created_at: u64) -> HoldWire {
    HoldWire {
        hold_id: id.to_owned(),
        account: AccountWire("alice".to_owned()),
        request_id: req.to_owned(),
        key_id: KeyIdWire(key.to_owned()),
        amount: usd_wire(units),
        created_at,
    }
}
struct Cli<'a> {
    url: Option<&'a str>,
    token: Option<&'a str>,
    secrets: &'a [&'a str],
}
impl<'a> Cli<'a> {
    const fn new(url: Option<&'a str>, token: Option<&'a str>, secrets: &'a [&'a str]) -> Self {
        Self {
            url,
            token,
            secrets,
        }
    }
    const fn env(url: &'a str, token: &'a str, secrets: &'a [&'a str]) -> Self {
        Self::new(Some(url), Some(token), secrets)
    }
    async fn ok<T: DeserializeOwned>(&self, args: &[&str]) -> TestResult<T> {
        let out = run_cli(args, self.url, self.token).await?;
        assert!(out.status.success(), "{args:?}");
        let (stdout, _) = check_redacted(&out, self.secrets)?;
        Ok(serde_json::from_str(stdout.trim())?)
    }
    async fn err(&self, args: &[&str], code: i32, needles: &[&str]) -> TestResult {
        let out = run_cli(args, self.url, self.token).await?;
        assert_eq!(out.status.code(), Some(code), "{args:?}");
        let (_, stderr) = check_redacted(&out, self.secrets)?;
        for n in needles {
            assert!(stderr.contains(n), "missing {n:?} in {stderr:?}");
        }
        Ok(())
    }
    async fn list(&self) -> TestResult<Vec<HoldWire>> {
        let resp: ListHoldsResponse = self.ok(&["list-holds"]).await?;
        Ok(resp.holds.into_iter().map(|s| s.hold().clone()).collect())
    }
}
fn check_audit(log: &SharedLog, secrets: &[&str], h1: &str, h2: &str) -> TestResult {
    let raw = {
        let guard = log.0.lock().unwrap_or_else(PoisonError::into_inner);
        String::from_utf8(guard.clone())?
    };
    for s in secrets {
        assert!(!raw.contains(s), "credential leaked to audit log");
    }
    let got: Vec<serde_json::Value> = raw
        .lines()
        .map(serde_json::from_str)
        .collect::<Result<_, _>>()?;
    let st = |c: &str, n: u64, out: serde_json::Value| {
        serde_json::json!({
            "event": "admin_hold_action", "hold_id": h1, "account": "alice",
            "request_id": "req-1", "action": "settle",
            "amount": {"currency": c, "minor_units": n}, "outcome": out,
        })
    };
    let rel = serde_json::json!({
        "event": "admin_hold_action", "hold_id": h2, "account": "alice",
        "request_id": "req-2", "action": "release", "outcome": {"status": "ok"},
    });
    let r = |c| serde_json::json!({"status": "rejected", "code": c});
    let want = vec![
        st("USD", 101, r("overdraft_limit_exceeded")),
        st("CNY", 10, r("currency_mismatch")),
        st("USD", 60, serde_json::json!({"status": "ok"})),
        rel,
    ];
    assert_eq!(got, want);
    Ok(())
}
async fn seed_holds<W: Wallet>(
    cli: &Cli<'_>,
    wallet: &W,
    mut set_now: impl FnMut(u64),
) -> TestResult<(IssuedOutput, HoldWire, HoldWire)>
where
    W::Error: std::fmt::Debug,
{
    let _: OpenAccountResponse = cli.ok(&["open-account", "alice", "USD"]).await?;
    let _: CreditResponse = cli
        .ok(&["credit", "alice", "dep-cli", "USD", "500"])
        .await?;
    let issued: IssuedOutput = cli.ok(&["issue-key", "alice"]).await?;
    let (alice, key) = (AccountId("alice".to_owned()), KeyId(issued.key_id.clone()));
    let usd = |minor_units| Money {
        currency: Currency::Usd,
        minor_units,
    };
    let h1_id = wallet
        .hold(&alice, &RequestId("req-1".to_owned()), &key, None, usd(100))
        .await
        .map_err(|e| format!("{e:?}"))?;
    set_now(1_700_000_000_001);
    let h2_id = wallet
        .hold(&alice, &RequestId("req-2".to_owned()), &key, None, usd(80))
        .await
        .map_err(|e| format!("{e:?}"))?;
    set_now(1_731_536_000_000);
    let h1 = hold_wire(&h1_id.0, "req-1", &issued.key_id, 100, 1_700_000_000_000);
    let h2 = hold_wire(&h2_id.0, "req-2", &issued.key_id, 80, 1_700_000_000_001);
    Ok((issued, h1, h2))
}
async fn run_holds_flow<W, S, C, Fut>(
    url: &str,
    token: &str,
    wallet: &W,
    set_now: S,
    mut check_inv: C,
    log: &SharedLog,
) -> TestResult
where
    W: Wallet,
    W::Error: std::fmt::Debug,
    S: FnMut(u64),
    C: FnMut() -> Fut,
    Fut: Future<Output = TestResult>,
{
    let (hash, token_file) = (
        sha256_hex(token),
        TempFile::write("tok", &format!("{token}\n"))?,
    );
    let tok_path = token_file.0.to_str().ok_or("utf8 path")?;
    let base_sec = [token, hash.as_str()];
    let setup = Cli::env(url, token, &base_sec);
    assert_eq!(setup.list().await?, Vec::<HoldWire>::new());
    let (issued, h1, h2) = seed_holds(&setup, wallet, set_now).await?;
    let secrets = [token, hash.as_str(), issued.plaintext.as_str()];
    let (cli, flags) = (
        Cli::env(url, token, &secrets),
        Cli::new(None, None, &secrets),
    );
    let alice = AccountId("alice".to_owned());
    let (st, rl) = ("settle-hold", "release-hold");

    assert_eq!(cli.list().await?, vec![h1.clone(), h2.clone()]);
    let file_list = ["--url", url, "--token-file", tok_path, "list-holds"];
    assert_eq!(
        flags.ok::<ListHoldsResponse>(&file_list).await?.holds.len(),
        2
    );
    check_inv().await?;

    let cust = Cli::env(url, &issued.plaintext, &secrets);
    cust.err(&["list-holds"], 1, &["401", "unauthorized"])
        .await?;
    cli.err(
        &[st, &h1.hold_id, "USD", "101"],
        1,
        &["422", "overdraft limit exceeded"],
    )
    .await?;
    cli.err(
        &[st, &h1.hold_id, "CNY", "10"],
        1,
        &["422", "currency mismatch"],
    )
    .await?;
    check_inv().await?;

    let settled: SettleHoldResponse = cli.ok(&[st, &h1.hold_id, "USD", "60"]).await?;
    assert_eq!(
        (settled.hold_id.as_str(), settled.amount),
        (h1.hold_id.as_str(), usd_wire(60))
    );
    assert_eq!(cli.list().await?, vec![h2.clone()]);
    let bal = wallet
        .balance(&alice, Currency::Usd)
        .await
        .map_err(|e| format!("{e:?}"))?;
    assert_eq!(bal.minor_units, 360);
    check_inv().await?;
    cli.err(&[st, &h1.hold_id, "USD", "60"], 1, &["hold not found"])
        .await?;

    let rel_args = ["--url", url, "--token-file", tok_path, rl, &h2.hold_id];
    let rel: ReleaseHoldResponse = flags.ok(&rel_args).await?;
    assert_eq!(rel.hold_id, h2.hold_id);
    assert_eq!(cli.list().await?, Vec::<HoldWire>::new());
    let bal = wallet
        .balance(&alice, Currency::Usd)
        .await
        .map_err(|e| format!("{e:?}"))?;
    assert_eq!(bal.minor_units, 440);
    check_inv().await?;
    cli.err(&[rl, &h2.hold_id], 1, &["hold not found"]).await?;
    check_inv().await?;
    check_audit(log, &secrets, &h1.hold_id, &h2.hold_id)
}
#[tokio::test]
async fn cli_lists_settles_and_releases_holds_with_audit_log() -> TestResult {
    let token = secret();
    let clock = ManualClock::new(UnixMillis(1_700_000_000_000));
    let wallet = Arc::new(MemoryWallet::new(clock));
    let keys = Arc::new(MemoryAdmin::default());
    keys.0
        .lock()
        .unwrap_or_else(PoisonError::into_inner)
        .accounts
        .push(("alice".to_owned(), Currency::Usd));
    let log = SharedLog::default();
    let svc = AdminServices::new(Arc::clone(&wallet), keys)
        .with_wallet_log(Arc::clone(&wallet), log.clone());
    let server = Server::start_services(&token, svc).await?;
    let check_mem = || {
        let w = Arc::clone(&wallet);
        async move {
            let funds = vec![w.funds(Currency::Usd).map_err(|e| format!("{e:?}"))?];
            let res = check_ledger(&w.entries(), &funds, &w.account_funds());
            assert_eq!(res, Ok::<(), InvariantViolation>(()));
            Ok(())
        }
    };
    let tick = |ts| wallet.set_now(UnixMillis(ts));
    let run = run_holds_flow(&server.url, &token, &*wallet, tick, check_mem, &log).await;
    server.stop().await?;
    run
}
#[tokio::test]
async fn cli_holds_reject_bad_auth_missing_args_and_invalid_inputs() -> TestResult {
    let (token, wrong) = (secret(), secret());
    let wallet = Arc::new(MemoryWallet::default());
    let svc = AdminServices::new(Arc::clone(&wallet), Arc::new(MemoryAdmin::default()))
        .with_wallet(wallet);
    let server = Server::start_services(&token, svc).await?;
    let secrets = [token.as_str(), wrong.as_str()];
    let (cli, bad_auth) = (
        Cli::env(&server.url, &token, &secrets),
        Cli::env(&server.url, &wrong, &secrets),
    );
    let (no_tok, no_env) = (
        Cli::new(Some(&server.url), None, &secrets),
        Cli::new(None, None, &secrets),
    );
    let (st, rl) = ("settle-hold", "release-hold");
    for args in [&["list-holds"][..], &[st, "h-1", "USD", "10"], &[rl, "h-1"]] {
        let mut flag = vec!["--url", &server.url, "--token", &token];
        flag.extend_from_slice(args);
        no_env.err(&flag, 2, &[]).await?;
        no_tok.err(args, 1, &[]).await?;
        bad_auth.err(args, 1, &["401", "unauthorized"]).await?;
    }
    let bads: [&[&str]; 15] = [
        &["list-holds", "2026"],
        &["list-holds", "--cutoff", "1"],
        &[st],
        &[st, "h-1"],
        &[st, "h-1", "USD"],
        &[st, "", "USD", "10"],
        &[st, "h 1", "USD", "10"],
        &[st, "h-1", "EUR", "10"],
        &[st, "h-1", "USD", "18446744073709551616"],
        &[st, "h-1", "USD", "-5"],
        &[st, "h-1", "USD", "1.5"],
        &[rl],
        &[rl, ""],
        &[rl, "h\n1"],
        &[rl, "h-1", "extra"],
    ];
    for bad in bads {
        cli.err(bad, 2, &[]).await?;
    }
    cli.err(&[st, "h-1", "USD", "0"], 1, &["hold not found"])
        .await?;
    server.stop().await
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
struct TestClock(Arc<AtomicU64>);
impl Clock for TestClock {
    fn now(&self) -> UnixMillis {
        UnixMillis(self.0.load(Ordering::SeqCst))
    }
}
struct SchemaGuard {
    url: String,
    schema: String,
    pool: PgPool,
}
impl SchemaGuard {
    async fn cleanup(self) -> TestResult {
        self.pool.close().await;
        let mut admin = PgConnection::connect(&self.url).await?;
        let drop_sql = format!("DROP SCHEMA IF EXISTS {} CASCADE", self.schema);
        sqlx::query(sqlx::AssertSqlSafe(drop_sql))
            .execute(&mut admin)
            .await?;
        admin.close().await?;
        Ok(())
    }
}
async fn schema_pool(url: &str, prefix: &str) -> TestResult<SchemaGuard> {
    static NEXT: AtomicU64 = AtomicU64::new(0);
    let seq = NEXT.fetch_add(1, Ordering::Relaxed);
    let schema = format!("{prefix}_{}_{seq:x}", std::process::id());
    let mut admin = PgConnection::connect(url).await?;
    let create_sql = format!("CREATE SCHEMA {schema}");
    sqlx::query(sqlx::AssertSqlSafe(create_sql))
        .execute(&mut admin)
        .await?;
    admin.close().await?;
    let path = format!("SET search_path TO {schema}");
    let pool = PgPoolOptions::new()
        .max_connections(4)
        .after_connect(move |conn, _| {
            let path = path.clone();
            Box::pin(async move {
                sqlx::query(sqlx::AssertSqlSafe(path))
                    .execute(&mut *conn)
                    .await?;
                Ok(())
            })
        })
        .connect(url)
        .await?;
    Ok(SchemaGuard {
        url: url.to_owned(),
        schema,
        pool,
    })
}
fn pg_currency(code: &str) -> TestResult<Currency> {
    match code {
        "usd" => Ok(Currency::Usd),
        "cny" => Ok(Currency::Cny),
        other => Err(format!("unexpected currency {other:?}").into()),
    }
}
fn ucol(row: &PgRow, name: &str) -> TestResult<u64> {
    Ok(u64::try_from(row.get::<i64, _>(name))?)
}
fn decode_entry(r: &PgRow) -> TestResult<Entry> {
    let kind: String = r.get("account_kind");
    let account = match (kind.as_str(), r.get::<Option<String>, _>("account_id")) {
        ("available", Some(id)) => LedgerAccount::Available(AccountId(id)),
        ("held", Some(id)) => LedgerAccount::Held(AccountId(id)),
        ("revenue", None) => LedgerAccount::Revenue,
        ("funding", None) => LedgerAccount::Funding,
        other => return Err(format!("unexpected account {other:?}").into()),
    };
    let reference = match r.get::<String, _>("reference_kind").as_str() {
        "request" => EntryRef::Request(RequestId(r.get("reference"))),
        "credit" => EntryRef::Credit(CreditId(r.get("reference"))),
        other => return Err(format!("unexpected ref {other:?}").into()),
    };
    let direction = match r.get::<String, _>("direction").as_str() {
        "debit" => Direction::Debit,
        "credit" => Direction::Credit,
        other => return Err(format!("unexpected dir {other:?}").into()),
    };
    let currency = pg_currency(&r.get::<String, _>("currency"))?;
    let amount = Money {
        currency,
        minor_units: ucol(r, "amount")?,
    };
    let key = r.get::<Option<String>, _>("entry_key").map(KeyId);
    Ok(Entry {
        reference,
        account,
        key,
        direction,
        amount,
        at: UnixMillis(ucol(r, "at")?),
        basis: None,
    })
}
async fn assert_pg_ledger(pool: &PgPool) -> TestResult {
    let acc_q = "SELECT account, currency, available, held FROM balances ORDER BY account COLLATE \"C\", currency";
    let acc_rows = sqlx::query(acc_q).fetch_all(pool).await?;
    let accounts = acc_rows
        .iter()
        .map(|r| {
            let currency = pg_currency(&r.get::<String, _>("currency"))?;
            Ok(AccountFunds {
                account: AccountId(r.get("account")),
                currency,
                available: r.get::<i64, _>("available"),
                held: ucol(r, "held")?,
            })
        })
        .collect::<TestResult<Vec<_>>>()?;
    let ent_q = "SELECT reference, reference_kind, account_kind, account_id, entry_key, direction, currency, amount, at FROM entries ORDER BY id";
    let ent_rows = sqlx::query(ent_q).fetch_all(pool).await?;
    let entries = ent_rows
        .iter()
        .map(decode_entry)
        .collect::<TestResult<Vec<_>>>()?;
    let usd_acc = accounts.iter().filter(|a| a.currency == Currency::Usd);
    let rev: i128 = entries
        .iter()
        .filter(|e| e.account == LedgerAccount::Revenue && e.amount.currency == Currency::Usd)
        .fold(0, |acc, e| {
            let amt = i128::from(e.amount.minor_units);
            if e.direction == Direction::Credit {
                acc + amt
            } else {
                acc - amt
            }
        });
    let funds = vec![CurrencyFunds {
        currency: Currency::Usd,
        available: usd_acc.clone().map(|a| i128::from(a.available)).sum(),
        held: usd_acc.map(|a| a.held).sum(),
        revenue: u64::try_from(rev)?,
    }];
    let res = check_ledger(&entries, &funds, &accounts);
    assert_eq!(res, Ok::<(), InvariantViolation>(()));
    Ok(())
}
#[tokio::test]
async fn postgres_cli_zero_settlement_requires_a_confirmed_zero_amount() -> TestResult {
    use billing::model::{PricingBasis, SellingPriceVersionId, TokenPrices};
    use kernel::model::{ChannelId, CustomerType, ModelId};
    use relay_server::billing::{ActiveHolds, InstanceLock};

    let Some(url) = database_url() else {
        return Ok(());
    };
    let db = schema_pool(&url, "clizero").await?;
    let sep = if url.contains('?') { '&' } else { '?' };
    let scoped = format!("{url}{sep}options=-c%20search_path%3D{}", db.schema);
    let lock = InstanceLock::try_acquire(&scoped, InstanceLock::DEFAULT_TTL)
        .await?
        .ok_or("instance lock")?;
    let fenced = lock.connect_wallet().await?;
    let wallet = fenced.wallet();
    let service = AdminServices::new(Arc::clone(&wallet), Arc::new(MemoryAdmin::default()))
        .with_postgres_wallet(fenced, ActiveHolds::default());
    let token = secret();
    let server = Server::start_services(&token, service).await?;
    let secrets = [token.as_str()];
    let cli = Cli::env(&server.url, &token, &secrets);
    let run: TestResult = async {
        let _: OpenAccountResponse = cli.ok(&["open-account", "alice", "USD"]).await?;
        let _: CreditResponse = cli.ok(&["credit", "alice", "dep", "USD", "100"]).await?;
        let usd = |minor_units| Money {
            currency: Currency::Usd,
            minor_units,
        };
        let account = AccountId("alice".into());
        let request = RequestId("confirmed-zero".into());
        let key = KeyId("key".into());
        let id = wallet
            .hold(&account, &request, &key, None, usd(100))
            .await
            .map_err(|e| format!("{e:?}"))?;
        let args = ["settle-hold", &id.0, "USD", "0"];
        cli.err(&args, 1, &["422", "zero price"]).await?;
        let prices = TokenPrices {
            input: usd(11),
            cached_input: usd(5),
            output: usd(29),
        };
        let basis = PricingBasis {
            channel: ChannelId("channel".into()),
            model: ModelId("model".into()),
            price: SellingPriceVersionId("price".into()),
            cost: prices,
            selling: prices,
            customer: CustomerType::Stable,
            at: UnixMillis(1_700_000_000_000),
        };
        wallet
            .record_hold_settlement(&account, &request, &id, usd(0), &basis)
            .await
            .map_err(|e| format!("{e:?}"))?;
        let settled: SettleHoldResponse = cli.ok(&args).await?;
        assert_eq!(settled.hold_id, id.0);
        assert_eq!(settled.amount, usd_wire(0));
        cli.err(&args, 1, &["hold not found"]).await?;
        let state: (String, i64, i64) = sqlx::query_as(
            "SELECT h.state, b.available, b.held FROM holds h JOIN balances b USING(account, currency) \
             WHERE h.account = 'alice' AND h.request = 'confirmed-zero'",
        )
        .fetch_one(&db.pool)
        .await?;
        assert_eq!(state, (String::from("settled"), 100, 0));
        assert_pg_ledger(&db.pool).await
    }
    .await;
    server.stop().await?;
    lock.release().await;
    db.cleanup().await?;
    run
}
#[tokio::test]
async fn postgres_e2e_cli_list_settle_release_holds_and_check_ledger() -> TestResult {
    let Some(db_url) = database_url() else {
        return Ok(());
    };
    let billing = schema_pool(&db_url, "clihb").await?;
    let identity = schema_pool(&db_url, "clihi").await?;
    PostgresWallet::<TestClock>::migrate(&billing.pool).await?;
    let now = Arc::new(AtomicU64::new(1_700_000_000_000));
    let clock = TestClock(Arc::clone(&now));
    let wallet = Arc::new(PostgresWallet::new(billing.pool.clone(), clock));
    let keys = Arc::new(from_pool(identity.pool.clone(), Arc::clone(&wallet)).await?);
    let (token, log) = (secret(), SharedLog::default());
    let svc = AdminServices::new(Arc::clone(&wallet), keys)
        .with_wallet_log(Arc::clone(&wallet), log.clone());
    let server = Server::start_services(&token, svc).await?;
    let tick = |ts| now.store(ts, Ordering::SeqCst);
    let check_pg = || assert_pg_ledger(&billing.pool);
    let run = run_holds_flow(&server.url, &token, &*wallet, tick, check_pg, &log).await;
    server.stop().await?;
    identity.cleanup().await?;
    billing.cleanup().await?;
    run
}
fn fake_http(status: u16, body: &str) -> Vec<u8> {
    let len = body.len();
    if body.is_empty() {
        format!("HTTP/1.1 {status} X\r\nContent-Length: 0\r\n\r\n").into_bytes()
    } else {
        format!(
            "HTTP/1.1 {status} X\r\nContent-Type: application/json\r\n\
             Content-Length: {len}\r\n\r\n{body}"
        )
        .into_bytes()
    }
}
type FakeReq = (String, Vec<u8>);
type FakeServer = std::thread::JoinHandle<io::Result<Vec<FakeReq>>>;
fn start_fake_server(responses: Vec<Vec<u8>>) -> TestResult<(String, FakeServer)> {
    let listener = TcpListener::bind("127.0.0.1:0")?;
    listener.set_nonblocking(true)?;
    let url = format!("http://{}", listener.local_addr()?);
    let handle = std::thread::spawn(move || -> io::Result<Vec<FakeReq>> {
        let mut captured = Vec::with_capacity(responses.len());
        for resp in responses {
            let start = std::time::Instant::now();
            let mut stream = loop {
                match listener.accept() {
                    Ok((s, _)) => break s,
                    Err(e) if e.kind() == io::ErrorKind::WouldBlock => {
                        if start.elapsed() >= LIMIT {
                            return Err(io::Error::new(io::ErrorKind::TimedOut, "timeout"));
                        }
                        std::thread::sleep(Duration::from_millis(10));
                    }
                    Err(e) => return Err(e),
                }
            };
            stream.set_nonblocking(false)?;
            stream.set_read_timeout(Some(LIMIT))?;
            stream.set_write_timeout(Some(LIMIT))?;
            let (mut buf, mut chunk) = (Vec::new(), [0_u8; 512]);
            let req = loop {
                let n = stream.read(&mut chunk)?;
                if n == 0 {
                    return Err(io::Error::new(io::ErrorKind::UnexpectedEof, "eof"));
                }
                buf.extend_from_slice(&chunk[..n]);
                let Some(pos) = buf.windows(4).position(|w| w == b"\r\n\r\n") else {
                    continue;
                };
                let head = String::from_utf8_lossy(&buf[..pos]).into_owned();
                let len = head
                    .lines()
                    .find_map(|l| l.strip_prefix("Content-Length: "))
                    .and_then(|v| v.trim().parse::<usize>().ok())
                    .unwrap_or(0);
                if buf.len() >= pos + 4 + len {
                    break (head, buf[pos + 4..pos + 4 + len].to_vec());
                }
            };
            captured.push(req);
            drop(stream.write_all(&resp));
            drop(stream.flush());
            drop(stream.shutdown(Shutdown::Write));
        }
        Ok(captured)
    });
    Ok((url, handle))
}
#[tokio::test]
async fn cli_price_reviews_succeed_and_map_errors_over_fake_http() -> TestResult {
    let token = secret();
    let token_file = TempFile::write("pr-tok", &format!("{token}\n"))?;
    let tok_path = token_file.0.to_str().ok_or("utf8 path")?;
    let secrets = [token.as_str()];
    let list_json = serde_json::to_string(&PriceReviewList {
        items: vec![PriceReview {
            id: "p-1".to_owned(),
            state: ReviewState::Pending,
        }],
    })?;
    let conf_json = serde_json::to_string(&PriceReview {
        id: "p-1".to_owned(),
        state: ReviewState::Confirmed,
    })?;
    let rej_json = serde_json::to_string(&PriceReview {
        id: "p-2".to_owned(),
        state: ReviewState::Rejected,
    })?;
    let err_resp = |code: ErrorCode| -> TestResult<Vec<u8>> {
        Ok(fake_http(
            code.status(),
            &serde_json::to_string(&ErrorBody { code })?,
        ))
    };
    let responses = vec![
        fake_http(200, &list_json),
        fake_http(200, &conf_json),
        fake_http(200, &rej_json),
        fake_http(404, ""),
        fake_http(404, ""),
        err_resp(ErrorCode::WrongAction)?,
        err_resp(ErrorCode::Unauthorized)?,
        err_resp(ErrorCode::Storage)?,
    ];
    let (url, server) = start_fake_server(responses)?;
    let (cli, flags) = (
        Cli::env(&url, &token, &secrets),
        Cli::new(None, None, &secrets),
    );
    let out = run_cli(&["list-price-reviews"], Some(&url), Some(&token)).await?;
    assert!(out.status.success());
    assert_eq!(check_redacted(&out, &secrets)?.0.trim(), list_json);

    let cf_args = [
        "--url",
        &url,
        "--token-file",
        tok_path,
        "confirm-price-review",
        "p-1",
    ];
    let out = run_cli(&cf_args, None, None).await?;
    assert!(out.status.success());
    assert_eq!(check_redacted(&out, &secrets)?.0.trim(), conf_json);

    let out = run_cli(&["reject-price-review", "p-2"], Some(&url), Some(&token)).await?;
    assert!(out.status.success());
    assert_eq!(check_redacted(&out, &secrets)?.0.trim(), rej_json);

    cli.err(&["confirm-price-review", "missing"], 1, &["404"])
        .await?;
    cli.err(&["reject-price-review", "missing"], 1, &["404"])
        .await?;
    cli.err(
        &["confirm-price-review", "p-2"],
        1,
        &["409", "wrong action"],
    )
    .await?;
    cli.err(&["list-price-reviews"], 1, &["401", "unauthorized"])
        .await?;
    cli.err(&["reject-price-review", "p-1"], 1, &["500", "storage"])
        .await?;

    let token_flag = ["--url", &url, "--token", &token, "list-price-reviews"];
    flags.err(&token_flag, 2, &[]).await?;
    Cli::new(Some(&url), None, &secrets)
        .err(&["list-price-reviews"], 1, &[])
        .await?;
    for bad in [
        &["list-price-reviews", "extra"][..],
        &["confirm-price-review"],
        &["confirm-price-review", ""],
        &["reject-price-review"],
        &["reject-price-review", ""],
    ] {
        cli.err(bad, 2, &[]).await?;
    }

    let calls = server.join().map_err(|_| "server thread panicked")??;
    check_pr_calls(&calls, &token)
}
fn check_pr_calls(calls: &[FakeReq], token: &str) -> TestResult {
    assert_eq!(calls.len(), 8);
    let auth_hdr = format!("\r\nAuthorization: Bearer {token}\r\n");
    for (head, _) in calls {
        assert!(head.contains(&auth_hdr));
        assert!(head.contains("\r\nContent-Type: application/json\r\n"));
    }
    assert!(calls[0]
        .0
        .starts_with("POST /admin/v1/price-reviews HTTP/1.1\r\n"));
    assert_eq!(calls[0].1, b"{}");
    assert!(calls[1]
        .0
        .starts_with("POST /admin/v1/price-reviews/confirm HTTP/1.1\r\n"));
    assert_eq!(
        serde_json::from_slice::<PriceReviewAction>(&calls[1].1)?,
        PriceReviewAction { id: "p-1".into() }
    );
    assert!(calls[2]
        .0
        .starts_with("POST /admin/v1/price-reviews/reject HTTP/1.1\r\n"));
    assert_eq!(
        serde_json::from_slice::<PriceReviewAction>(&calls[2].1)?,
        PriceReviewAction { id: "p-2".into() }
    );
    Ok(())
}
