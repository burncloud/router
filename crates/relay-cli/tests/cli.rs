#![forbid(unsafe_code)]
#![deny(warnings)]

use std::collections::BTreeMap;
use std::convert::Infallible;
use std::error::Error;
use std::future::Future;
use std::hash::BuildHasher;
use std::net::SocketAddr;
use std::path::PathBuf;
use std::process::{Command, Output};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;

use billing::errors::{FundingError, FundingRejection};
use billing::model::{Credited, Opened};
use billing::ports::Funding;
use identity::errors::{KeyLifecycleError, KeyLifecycleRejection};
use identity::model::{IssuedKey, KeyPlaintext, KeyPrefix};
use identity::ports::KeyLifecycle;
use identity_kernel::model::{AccountId as IdentityAccountId, KeyId as IdentityKeyId};
use kernel::model::{AccountId, CreditId, Currency, Money};
use relay_admin::{
    CreditResponse, CreditedOutcome, IssueKeyResponse, OpenAccountResponse, OpenedOutcome,
};
use relay_server::{AdminCredential, AdminServices, Bound, Config, ServeError};
use serde::Deserialize;
use sha2::{Digest, Sha256};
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
fn load_admin(token: &str) -> TestResult<AdminCredential> {
    const HEX: &[u8; 16] = b"0123456789abcdef";
    let mut hex = String::with_capacity(64);
    for byte in Sha256::digest(token.as_bytes()) {
        hex.push(char::from(HEX[usize::from(byte >> 4)]));
        hex.push(char::from(HEX[usize::from(byte & 0x0f)]));
    }
    let hash = TempFile::write("hash", &hex)?;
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
    async fn start(token: &str, admin: Arc<MemoryAdmin>) -> TestResult<Self> {
        let bound = Bound::bind(SocketAddr::from(([127, 0, 0, 1], 0))).await?;
        let url = format!("http://{}", bound.local_addr());
        let (tx, rx) = oneshot::channel::<()>();
        let shutdown = async move {
            drop(rx.await);
        };
        let services = AdminServices::new(Arc::clone(&admin), admin);
        let cred = Some(load_admin(token)?);
        let task = tokio::spawn(bound.serve_admin(cred, services, shutdown));
        Ok(Self { url, tx, task })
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
