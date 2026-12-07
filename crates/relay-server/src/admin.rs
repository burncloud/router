use std::fmt;
use std::future::Future;
use std::io::{self, Write};
use std::panic::AssertUnwindSafe;
use std::path::{Path, PathBuf};
use std::pin::Pin;
use std::sync::{Arc, Mutex, PoisonError};

use ::billing::errors::{BillingRejection, FundingError, FundingRejection, WalletError};
use ::billing::model::{
    Credited, Direction, Entry, EntryRef, HoldId, LedgerAccount, Opened, PendingHold, PricingBasis,
    SellingPriceVersionId, TokenPrices,
};
use ::billing::ports::{Funding, Wallet};
use ::identity::errors::KeyLifecycleError;
use ::identity::ports::KeyLifecycle;
use billing_domain::{post_settle, ExistingHold, OpenHold, SettleRequest, WalletSnapshot};
use billing_postgres::{PostgresError, ReleaseIfUnreadable};

use axum::body::Bytes;
use axum::extract::{Request, State};
use axum::http::header::{AUTHORIZATION, CONTENT_TYPE, WWW_AUTHENTICATE};
use axum::http::StatusCode;
use axum::middleware::Next;
use axum::response::{IntoResponse, Response};
use axum::routing::post;
use axum::Router;
use kernel::model::{
    AccountId, ChannelId, CreditId, Currency, CustomerType, KeyId, ModelId, Money, RequestId,
    SignedMoney, UnixMillis,
};
use kernel::ports::Clock;
use relay_admin::{
    AccountWire, BalanceRequest, BalanceResponse, CreditRequest, CreditResponse, CurrencyCode,
    ErrorBody, ErrorCode, HoldWire, IssueKeyRequest, IssueKeyResponse, KeyIdWire, ListHoldsRequest,
    ListHoldsResponse, MoneyWire, OpenAccountRequest, OpenAccountResponse, QuoteWire,
    ReleaseHoldRequest, ReleaseHoldResponse, SettleHoldRequest, SettleHoldResponse, SuspendedWire,
    BALANCE, CREDIT, ISSUE_KEY, LIST_HOLDS, OPEN_ACCOUNT, RELEASE_HOLD, SETTLE_HOLD,
};
use serde::de::DeserializeOwned;
use serde::Serialize;
use sha2::{Digest, Sha256};
use sqlx::Row;
use subtle::ConstantTimeEq;

use crate::billing::{ActiveHolds, FencedWallet, SystemClock};
use crate::ConfigError;

const ALL_OPEN_HOLDS_CUTOFF: UnixMillis = UnixMillis(i64::MAX.cast_unsigned());
const HOLD_ACTION_EVENT: &str = "admin_hold_action";

/// 管理接口异步操作返回的装箱 Future 类型。
pub type AdminFuture<'a, T> = Pin<Box<dyn Future<Output = T> + Send + 'a>>;

/// 运营管理凭证的 SHA-256。只持有哈希，`Debug` 不打印内容。
#[derive(Clone, PartialEq, Eq)]
pub struct AdminCredential([u8; 32]);
impl fmt::Debug for AdminCredential {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("AdminCredential(..)")
    }
}
impl AdminCredential {
    pub(crate) fn load(path: &Path) -> Result<Self, ConfigError> {
        let bad = || ConfigError::Credential {
            path: path.to_path_buf(),
        };
        let text = std::fs::read_to_string(path).map_err(|source| ConfigError::Read {
            path: path.to_path_buf(),
            source,
        })?;
        let hex = text.trim().as_bytes();
        let mut hash = [0_u8; 32];
        let (pairs, []) = hex.as_chunks::<2>() else {
            return Err(bad());
        };
        if pairs.len() != hash.len() {
            return Err(bad());
        }
        for (byte, [high, low]) in hash.iter_mut().zip(pairs) {
            let nibble = |digit: &u8| char::from(*digit).to_digit(16).ok_or_else(bad);
            *byte = u8::try_from(nibble(high)? * 16 + nibble(low)?).map_err(|_| bad())?;
        }
        Ok(Self(hash))
    }
    /// 对出示的凭证算 SHA-256，与配置的哈希做常量时间比较。空凭证一律拒绝。
    #[must_use]
    pub fn accepts(&self, presented: &[u8]) -> bool {
        if presented.is_empty() {
            return false;
        }
        let digest: [u8; 32] = Sha256::digest(presented).into();
        self.0.ct_eq(&digest).into()
    }
}
pub(crate) fn bearer(value: &[u8]) -> Option<&[u8]> {
    let space = value.iter().position(|byte| *byte == b' ')?;
    let (scheme, rest) = value.split_at(space);
    if !scheme.eq_ignore_ascii_case(b"Bearer") {
        return None;
    }
    let skipped = rest.iter().take_while(|byte| **byte == b' ').count();
    let token = &rest[skipped..];
    (!token.is_empty()).then_some(token)
}
pub(crate) fn resolve(config: &Path, reference: &Path) -> PathBuf {
    config
        .parent()
        .map_or_else(|| reference.to_path_buf(), |dir| dir.join(reference))
}
pub(crate) async fn guard(
    State(admin): State<Arc<Option<AdminCredential>>>,
    request: Request,
    next: Next,
) -> Response {
    let path = request.uri().path();
    if path != "/admin" && !path.starts_with("/admin/") {
        return next.run(request).await;
    }
    let token = request
        .headers()
        .get(AUTHORIZATION)
        .and_then(|value| bearer(value.as_bytes()));
    match (admin.as_ref(), token) {
        (Some(credential), Some(token)) if credential.accepts(token) => next.run(request).await,
        _ => (
            StatusCode::UNAUTHORIZED,
            [
                (WWW_AUTHENTICATE, "Bearer"),
                (CONTENT_TYPE, "application/json"),
            ],
            r#"{"code":"unauthorized"}"#,
        )
            .into_response(),
    }
}
/// 管理端挂起冻结与余额查询的后端端口。Postgres 入口通过 [`AdminServices::with_postgres_wallet`] 强制绑定 [`FencedWallet`] 与共享 [`ActiveHolds`]，不允许绕过活跃检查。
pub trait AdminHoldOps: Send + Sync + 'static {
    /// 列出所有当前可由管理端处理的未结束冻结。
    fn list_open_holds(&self) -> AdminFuture<'_, Result<Vec<SuspendedWire>, ErrorCode>>;
    /// 按指定金额结算挂起冻结。
    fn settle_hold<'a>(
        &'a self,
        hold: &'a HoldWire,
        amount: Money,
    ) -> AdminFuture<'a, Result<(), ErrorCode>>;
    /// 释放未确认用量的挂起冻结。
    fn release_hold<'a>(&'a self, hold: &'a HoldWire) -> AdminFuture<'a, Result<(), ErrorCode>>;
    /// 返回是否支持 `/admin/v1/balances` 真实余额查询。
    fn supports_balance(&self) -> bool {
        false
    }
    /// 查询账户在指定币种下的真实余额（可为负数）。
    fn lookup_balance(
        &self,
        _account: AccountId,
        _currency: Currency,
    ) -> AdminFuture<'_, Result<BalanceResponse, ErrorCode>> {
        Box::pin(async { Err(ErrorCode::Storage) })
    }
}
const fn pg_currency_code(currency: Currency) -> &'static str {
    match currency {
        Currency::Usd => "usd",
        Currency::Cny => "cny",
    }
}
fn parse_pg_currency(code: &str) -> Result<Currency, ErrorCode> {
    match code {
        "usd" => Ok(Currency::Usd),
        "cny" => Ok(Currency::Cny),
        _ => Err(ErrorCode::Storage),
    }
}
fn hold_ids(hold: &HoldWire) -> (AccountId, RequestId, HoldId) {
    (
        AccountId(hold.account.0.clone()),
        RequestId(hold.request_id.clone()),
        HoldId(hold.hold_id.clone()),
    )
}
async fn lock_open_hold(
    tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
    acct: &AccountId,
    req: &RequestId,
    id: &HoldId,
) -> Result<OpenHold, ErrorCode> {
    let key: Option<String> =
        sqlx::query_scalar("SELECT hold_key FROM holds WHERE account = $1 AND request = $2")
            .bind(acct.0.as_str())
            .bind(req.0.as_str())
            .fetch_optional(&mut **tx)
            .await
            .map_err(|_| ErrorCode::Storage)?;
    let Some(key) = key else {
        return Err(ErrorCode::HoldNotFound);
    };
    sqlx::query("SELECT pg_advisory_xact_lock(hashtextextended($1, 0))")
        .bind(key.as_str())
        .execute(&mut **tx)
        .await
        .map_err(|_| ErrorCode::Storage)?;
    let row = sqlx::query(
        "SELECT hold_key, currency, amount, state, hold_token FROM holds WHERE account = $1 AND request = $2 FOR UPDATE",
    )
    .bind(acct.0.as_str())
    .bind(req.0.as_str())
    .fetch_optional(&mut **tx)
    .await
    .map_err(|_| ErrorCode::Storage)?;
    let Some(row) = row else {
        return Err(ErrorCode::HoldNotFound);
    };
    let state: String = row.try_get("state").map_err(|_| ErrorCode::Storage)?;
    match state.as_str() {
        "settled" => return Err(ErrorCode::AlreadySettled),
        "released" => return Err(ErrorCode::AlreadyReleased),
        "open" => {}
        _ => return Err(ErrorCode::Storage),
    }
    let token: String = row.try_get("hold_token").map_err(|_| ErrorCode::Storage)?;
    if token != id.0 {
        return Err(ErrorCode::HoldMismatch);
    }
    let cur_code: String = row.try_get("currency").map_err(|_| ErrorCode::Storage)?;
    let currency = parse_pg_currency(&cur_code)?;
    let raw_amt: i64 = row.try_get("amount").map_err(|_| ErrorCode::Storage)?;
    let minor = u64::try_from(raw_amt).map_err(|_| ErrorCode::Storage)?;
    let hold_key: String = row.try_get("hold_key").map_err(|_| ErrorCode::Storage)?;
    Ok(OpenHold {
        key: KeyId(hold_key),
        amount: Money {
            currency,
            minor_units: minor,
        },
    })
}
async fn lock_ctx_basis(
    tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
    acct: &AccountId,
    req: &RequestId,
    amount: Money,
) -> Result<Option<i64>, ErrorCode> {
    let row = sqlx::query(
        "SELECT basis_id, resolved_currency, resolved_amount FROM hold_settlement_contexts WHERE account = $1 AND request = $2 FOR UPDATE",
    )
    .bind(acct.0.as_str())
    .bind(req.0.as_str())
    .fetch_optional(&mut **tx)
    .await
    .map_err(|_| ErrorCode::Storage)?;
    let Some(row) = row else {
        return Ok(None);
    };
    let basis_id: i64 = row.try_get("basis_id").map_err(|_| ErrorCode::Storage)?;
    let rc: Option<String> = row
        .try_get("resolved_currency")
        .map_err(|_| ErrorCode::Storage)?;
    let ra: Option<i64> = row
        .try_get("resolved_amount")
        .map_err(|_| ErrorCode::Storage)?;
    if let (Some(rc), Some(ra)) = (rc, ra) {
        let recorded = Money {
            currency: parse_pg_currency(&rc)?,
            minor_units: u64::try_from(ra).map_err(|_| ErrorCode::Storage)?,
        };
        if recorded != amount {
            return Err(ErrorCode::AmountChanged);
        }
    }
    Ok(Some(basis_id))
}
async fn insert_admin_basis(
    tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
    hold: &HoldWire,
) -> Result<i64, ErrorCode> {
    let basis = admin_settle_basis(hold);
    let at = i64::try_from(basis.at.0).map_err(|_| ErrorCode::Overflow)?;
    sqlx::query_scalar::<_, i64>(
        "INSERT INTO settlement_bases (channel, model, price_version, customer, at, cost_input_currency, cost_input, cost_cached_input_currency, cost_cached_input, cost_output_currency, cost_output, selling_input_currency, selling_input, selling_cached_input_currency, selling_cached_input, selling_output_currency, selling_output) VALUES ($1, $2, $3, 'stable', $4, 'usd', 0, 'usd', 0, 'usd', 0, 'usd', 0, 'usd', 0, 'usd', 0) RETURNING id",
    )
    .bind(basis.channel.0.as_str())
    .bind(basis.model.0.as_str())
    .bind(basis.price.0.as_str())
    .bind(at)
    .fetch_one(&mut **tx)
    .await
    .map_err(|_| ErrorCode::Storage)
}
async fn write_entry_row(
    tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
    entry: &Entry,
    basis_id: i64,
) -> Result<(), ErrorCode> {
    let (kind, acct_id) = match &entry.account {
        LedgerAccount::Available(id) => ("available", Some(id.0.as_str())),
        LedgerAccount::Held(id) => ("held", Some(id.0.as_str())),
        LedgerAccount::Revenue => ("revenue", None),
        LedgerAccount::Funding => ("funding", None),
    };
    let EntryRef::Request(req) = &entry.reference else {
        return Err(ErrorCode::Storage);
    };
    let dir = match entry.direction {
        Direction::Debit => "debit",
        Direction::Credit => "credit",
    };
    let amt = i64::try_from(entry.amount.minor_units).map_err(|_| ErrorCode::Overflow)?;
    let at = i64::try_from(entry.at.0).map_err(|_| ErrorCode::Overflow)?;
    sqlx::query(
        "INSERT INTO entries (reference, reference_kind, account_kind, account_id, entry_key, direction, currency, amount, at, basis_id) VALUES ($1, 'request', $2, $3, $4, $5, $6, $7, $8, $9)",
    )
    .bind(req.0.as_str())
    .bind(kind)
    .bind(acct_id)
    .bind(entry.key.as_ref().map(|k| k.0.as_str()))
    .bind(dir)
    .bind(pg_currency_code(entry.amount.currency))
    .bind(amt)
    .bind(at)
    .bind(basis_id)
    .execute(&mut **tx)
    .await
    .map_err(|_| ErrorCode::Storage)?;
    Ok(())
}
async fn pg_settle_tx(
    pool: &sqlx::PgPool,
    hold: &HoldWire,
    amount: Money,
) -> Result<(), ErrorCode> {
    let (acct, req, id) = hold_ids(hold);
    let mut tx = pool.begin().await.map_err(|_| ErrorCode::Storage)?;
    let open = lock_open_hold(&mut tx, &acct, &req, &id).await?;
    let existing_basis = lock_ctx_basis(&mut tx, &acct, &req, amount).await?;
    let cur = open.amount.currency;
    let bal_row = sqlx::query(
        "SELECT available, held FROM balances WHERE account = $1 AND currency = $2 FOR UPDATE",
    )
    .bind(acct.0.as_str())
    .bind(pg_currency_code(cur))
    .fetch_optional(&mut *tx)
    .await
    .map_err(|_| ErrorCode::Storage)?;
    let Some(bal_row) = bal_row else {
        return Err(ErrorCode::Storage);
    };
    let avail: i64 = bal_row
        .try_get("available")
        .map_err(|_| ErrorCode::Storage)?;
    let held_i64: i64 = bal_row.try_get("held").map_err(|_| ErrorCode::Storage)?;
    let balance = WalletSnapshot {
        available: SignedMoney {
            currency: cur,
            minor_units: avail,
        },
        held: Money {
            currency: cur,
            minor_units: u64::try_from(held_i64).map_err(|_| ErrorCode::Storage)?,
        },
    };
    let posted = post_settle(&SettleRequest {
        account: &acct,
        request: &req,
        amount,
        at: SystemClock.now(),
        balance,
        existing: Some(ExistingHold::Open(open)),
    })
    .map_err(|e| map_wallet_error(&e))?;
    let basis_id = match existing_basis {
        Some(bid) => bid,
        None => insert_admin_basis(&mut tx, hold).await?,
    };
    let next_held =
        i64::try_from(posted.balance.held.minor_units).map_err(|_| ErrorCode::Overflow)?;
    let updated = sqlx::query(
        "UPDATE balances SET available = $3, held = $4 WHERE account = $1 AND currency = $2",
    )
    .bind(acct.0.as_str())
    .bind(pg_currency_code(cur))
    .bind(posted.balance.available.minor_units)
    .bind(next_held)
    .execute(&mut *tx)
    .await
    .map_err(|_| ErrorCode::Storage)?
    .rows_affected();
    if updated == 0 {
        return Err(ErrorCode::Storage);
    }
    sqlx::query("UPDATE holds SET state = 'settled' WHERE account = $1 AND request = $2")
        .bind(acct.0.as_str())
        .bind(req.0.as_str())
        .execute(&mut *tx)
        .await
        .map_err(|_| ErrorCode::Storage)?;
    for entry in &posted.entries {
        write_entry_row(&mut tx, entry, basis_id).await?;
    }
    tx.commit().await.map_err(|_| ErrorCode::Storage)
}
struct PostgresHolds<C> {
    fenced: FencedWallet<C>,
    active: ActiveHolds,
}
impl<C: Clock + Send + Sync + 'static> AdminHoldOps for PostgresHolds<C> {
    fn list_open_holds(&self) -> AdminFuture<'_, Result<Vec<SuspendedWire>, ErrorCode>> {
        Box::pin(async move {
            let w = self.fenced.wallet();
            let open = w
                .open_holds_created_before(ALL_OPEN_HOLDS_CUTOFF)
                .await
                .map_err(|e| map_wallet_error(&e))?;
            let mut items = Vec::with_capacity(open.len());
            for item in open {
                if self.active.contains(&item.account, &item.request) {
                    continue;
                }
                let ctx = w
                    .hold_settlement_context(&item.account, &item.request)
                    .await
                    .map_err(|_| ErrorCode::Storage)?;
                let hold = map_pending_hold(item);
                items.push(match ctx.and_then(|c| c.resolved_amount) {
                    Some(amt) => SuspendedWire::SettleUnfinished {
                        hold,
                        amount: MoneyWire {
                            currency: map_currency_code(amt.currency),
                            minor_units: amt.minor_units,
                        },
                    },
                    None => SuspendedWire::UsageUnreadable(hold),
                });
            }
            Ok(items)
        })
    }
    fn settle_hold<'a>(
        &'a self,
        hold: &'a HoldWire,
        amount: Money,
    ) -> AdminFuture<'a, Result<(), ErrorCode>> {
        Box::pin(async move {
            let (acct, req, _) = hold_ids(hold);
            if self.active.contains(&acct, &req) {
                return Err(ErrorCode::NotSuspended);
            }
            pg_settle_tx(self.fenced.pool(), hold, amount).await
        })
    }
    fn release_hold<'a>(&'a self, hold: &'a HoldWire) -> AdminFuture<'a, Result<(), ErrorCode>> {
        Box::pin(async move {
            let (acct, req, id) = hold_ids(hold);
            if self.active.contains(&acct, &req) {
                return Err(ErrorCode::NotSuspended);
            }
            let w = self.fenced.wallet();
            let outcome = w
                .release_if_unreadable(&acct, &req, &id)
                .await
                .map_err(|e| map_wallet_error(&e))?;
            match outcome {
                ReleaseIfUnreadable::Released => Ok(()),
                ReleaseIfUnreadable::AlreadyResolved => Err(ErrorCode::WrongAction),
                ReleaseIfUnreadable::AlreadyFinalized => w
                    .release(&acct, &req, &id)
                    .await
                    .map_err(|e| map_wallet_error(&e)),
            }
        })
    }
    fn supports_balance(&self) -> bool {
        true
    }
    fn lookup_balance(
        &self,
        account: AccountId,
        currency: Currency,
    ) -> AdminFuture<'_, Result<BalanceResponse, ErrorCode>> {
        Box::pin(async move {
            let res = self.fenced.wallet().balance(&account, currency).await;
            BalanceResponse::from_wallet_balance(res, |e| {
                matches!(e, PostgresError::MissingBalance)
            })
        })
    }
}
#[derive(Clone)]
struct HoldEndpoints {
    ops: Arc<dyn AdminHoldOps>,
    log: Arc<Mutex<Box<dyn Write + Send>>>,
}
/// 管理接口依赖的资金、密钥、余额查询与可选挂起冻结服务。
pub struct AdminServices<F, K> {
    funding: Arc<F>,
    keys: Arc<K>,
    holds: Option<AssertUnwindSafe<HoldEndpoints>>,
    balances: Option<AssertUnwindSafe<Arc<dyn AdminHoldOps>>>,
}
impl<F, K> Clone for AdminServices<F, K> {
    fn clone(&self) -> Self {
        Self {
            funding: Arc::clone(&self.funding),
            keys: Arc::clone(&self.keys),
            holds: self.holds.as_ref().map(|h| AssertUnwindSafe(h.0.clone())),
            balances: self
                .balances
                .as_ref()
                .map(|b| AssertUnwindSafe(Arc::clone(&b.0))),
        }
    }
}
impl<F, K> fmt::Debug for AdminServices<F, K> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("AdminServices(..)")
    }
}
impl<F, K> AdminServices<F, K> {
    /// 装配管理接口使用的 `Funding` 与 `KeyLifecycle` 实现。
    #[must_use]
    pub const fn new(funding: Arc<F>, keys: Arc<K>) -> Self {
        Self {
            funding,
            keys,
            holds: None,
            balances: None,
        }
    }
    /// 装配 [`FencedWallet`] 对应的余额查询与上下文感知挂起冻结接口（配合同进程单实例 `InstanceLock` 与共享 `ActiveHolds` 过滤处理中请求），日志默认写标准错误。
    #[must_use]
    pub fn with_postgres_wallet<C: Clock + Send + Sync + 'static>(
        self,
        fenced: FencedWallet<C>,
        active: ActiveHolds,
    ) -> Self {
        self.with_postgres_wallet_log(fenced, active, io::stderr())
    }
    /// 装配 [`FencedWallet`] 对应的余额查询与上下文感知挂起冻结接口，并将结构化操作日志写到指定输出。
    #[must_use]
    pub fn with_postgres_wallet_log<C: Clock + Send + Sync + 'static, L: Write + Send + 'static>(
        self,
        fenced: FencedWallet<C>,
        active: ActiveHolds,
        log: L,
    ) -> Self {
        let ops = Arc::new(PostgresHolds { fenced, active });
        self.with_wallet_log(ops, log)
    }
    /// 装配挂起冻结管理接口使用的 [`AdminHoldOps`] 实现，操作日志默认写到标准错误。
    #[must_use]
    pub fn with_wallet<W: AdminHoldOps>(self, wallet: Arc<W>) -> Self {
        self.with_wallet_log(wallet, io::stderr())
    }
    /// 装配挂起冻结管理接口使用的 [`AdminHoldOps`] 实现，并将结构化操作日志写到指定输出。
    #[must_use]
    pub fn with_wallet_log<W: AdminHoldOps, L: Write + Send + 'static>(
        mut self,
        wallet: Arc<W>,
        log: L,
    ) -> Self {
        let ops: Arc<dyn AdminHoldOps> = wallet;
        self.balances = ops
            .supports_balance()
            .then(|| AssertUnwindSafe(Arc::clone(&ops)));
        self.holds = Some(AssertUnwindSafe(HoldEndpoints {
            ops,
            log: Arc::new(Mutex::new(Box::new(log))),
        }));
        self
    }
}
pub(crate) fn routes<F, K>(mut services: AdminServices<F, K>) -> Router
where
    F: Funding + Send + Sync + 'static,
    K: KeyLifecycle + Send + Sync + 'static,
{
    let holds = services.holds.take().map(|inner| inner.0);
    let balances = services.balances.take().map(|inner| inner.0);
    let mut router = Router::new()
        .route(OPEN_ACCOUNT.path, post(open_account::<F, K>))
        .route(CREDIT.path, post(credit::<F, K>))
        .route(ISSUE_KEY.path, post(issue_key::<F, K>))
        .with_state(services);
    if let Some(balances) = balances {
        router = router.merge(
            Router::new()
                .route(BALANCE.path, post(query_balance))
                .with_state(balances),
        );
    }
    if let Some(holds) = holds {
        router = router.merge(
            Router::new()
                .route(LIST_HOLDS.path, post(list_holds))
                .route(SETTLE_HOLD.path, post(settle_hold))
                .route(RELEASE_HOLD.path, post(release_hold))
                .with_state(holds),
        );
    }
    router
}
async fn open_account<F, K>(State(services): State<AdminServices<F, K>>, body: Bytes) -> Response
where
    F: Funding + Send + Sync + 'static,
    K: Send + Sync + 'static,
{
    let Some(request) = decode::<OpenAccountRequest>(&body) else {
        return StatusCode::BAD_REQUEST.into_response();
    };
    let account = AccountId(request.account.0);
    let currency = map_currency(request.currency);
    match services.funding.open_account(&account, currency).await {
        Ok(opened) => {
            let outcome = match opened {
                Opened::Created => relay_admin::OpenedOutcome::Created,
                Opened::AlreadyOpen => relay_admin::OpenedOutcome::AlreadyOpen,
            };
            let body = OpenAccountResponse { outcome };
            json_response(StatusCode::OK, &body)
        }
        Err(error) => error_response(map_funding_error(&error)),
    }
}
async fn credit<F, K>(State(services): State<AdminServices<F, K>>, body: Bytes) -> Response
where
    F: Funding + Send + Sync + 'static,
    K: Send + Sync + 'static,
{
    let Some(request) = decode::<CreditRequest>(&body) else {
        return StatusCode::BAD_REQUEST.into_response();
    };
    let credit_id = match request.credit_id.to_credit() {
        Ok(id) => CreditId(id.0),
        Err(code) => return error_response(code),
    };
    if request.amount.minor_units == 0 {
        return error_response(ErrorCode::ZeroAmount);
    }
    let account = AccountId(request.account.0);
    let amount = Money {
        currency: map_currency(request.amount.currency),
        minor_units: request.amount.minor_units,
    };
    match services.funding.credit(&account, &credit_id, amount).await {
        Ok(credited) => {
            let outcome = match credited {
                Credited::Applied => relay_admin::CreditedOutcome::Applied,
                Credited::AlreadyApplied => relay_admin::CreditedOutcome::AlreadyApplied,
            };
            let body = CreditResponse { outcome };
            json_response(StatusCode::OK, &body)
        }
        Err(error) => error_response(map_funding_error(&error)),
    }
}
async fn issue_key<F, K>(State(services): State<AdminServices<F, K>>, body: Bytes) -> Response
where
    F: Send + Sync + 'static,
    K: KeyLifecycle + Send + Sync + 'static,
{
    let Some(request) = decode::<IssueKeyRequest>(&body) else {
        return StatusCode::BAD_REQUEST.into_response();
    };
    let account = AccountId::from(request);
    match services.keys.issue(&account).await {
        Ok(issued) => {
            let body = IssueKeyResponse::from(issued);
            json_response(StatusCode::OK, &body)
        }
        Err(KeyLifecycleError::Rejected(reason)) => error_response(ErrorCode::from_issue(reason)),
        Err(KeyLifecycleError::Storage(_)) => error_response(ErrorCode::Storage),
    }
}
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
enum HoldAction {
    Settle,
    Release,
}
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case", tag = "status")]
enum HoldActionOutcome {
    Ok,
    Rejected { code: ErrorCode },
}
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
struct HoldActionRecord<'a> {
    event: &'static str,
    hold_id: &'a str,
    account: &'a str,
    request_id: &'a str,
    action: HoldAction,
    #[serde(skip_serializing_if = "Option::is_none")]
    amount: Option<MoneyWire>,
    outcome: HoldActionOutcome,
}
fn log_hold_action(
    writer: &Mutex<Box<dyn Write + Send>>,
    hold: &HoldWire,
    action: HoldAction,
    amount: Option<MoneyWire>,
    outcome: HoldActionOutcome,
) {
    let record = HoldActionRecord {
        event: HOLD_ACTION_EVENT,
        hold_id: &hold.hold_id,
        account: &hold.account.0,
        request_id: &hold.request_id,
        action,
        amount,
        outcome,
    };
    if let Ok(line) = serde_json::to_string(&record) {
        let mut out = writer.lock().unwrap_or_else(PoisonError::into_inner);
        drop(writeln!(out, "{line}"));
        drop(out.flush());
    }
}
async fn query_balance(State(ops): State<Arc<dyn AdminHoldOps>>, body: Bytes) -> Response {
    let Some(request) = decode::<BalanceRequest>(&body) else {
        return StatusCode::BAD_REQUEST.into_response();
    };
    let (account, currency) = request.to_query();
    match ops.lookup_balance(account, currency).await {
        Ok(resp) => json_response(StatusCode::OK, &resp),
        Err(code) => error_response(code),
    }
}
async fn list_holds(State(holds): State<HoldEndpoints>, body: Bytes) -> Response {
    if decode::<ListHoldsRequest>(&body).is_none() {
        return StatusCode::BAD_REQUEST.into_response();
    }
    match holds.ops.list_open_holds().await {
        Ok(holds) => json_response(StatusCode::OK, &ListHoldsResponse { holds }),
        Err(code) => error_response(code),
    }
}
async fn settle_hold(State(holds): State<HoldEndpoints>, body: Bytes) -> Response {
    let Some(request) = decode::<SettleHoldRequest>(&body) else {
        return StatusCode::BAD_REQUEST.into_response();
    };
    let amount_wire = match resolve_quote(request.quote) {
        Ok(money) => money,
        Err(code) => {
            let out = HoldActionOutcome::Rejected { code };
            log_hold_action(&holds.log, &request.hold, HoldAction::Settle, None, out);
            return error_response(code);
        }
    };
    let amount = Money {
        currency: map_currency(amount_wire.currency),
        minor_units: amount_wire.minor_units,
    };
    let result = holds.ops.settle_hold(&request.hold, amount).await;
    let outcome = match result {
        Ok(()) => HoldActionOutcome::Ok,
        Err(code) => HoldActionOutcome::Rejected { code },
    };
    log_hold_action(
        &holds.log,
        &request.hold,
        HoldAction::Settle,
        Some(amount_wire),
        outcome,
    );
    match result {
        Ok(()) => json_response(
            StatusCode::OK,
            &SettleHoldResponse {
                hold_id: request.hold.hold_id,
                amount: amount_wire,
            },
        ),
        Err(code) => error_response(code),
    }
}
async fn release_hold(State(holds): State<HoldEndpoints>, body: Bytes) -> Response {
    let Some(request) = decode::<ReleaseHoldRequest>(&body) else {
        return StatusCode::BAD_REQUEST.into_response();
    };
    let result = holds.ops.release_hold(&request.hold).await;
    let outcome = match result {
        Ok(()) => HoldActionOutcome::Ok,
        Err(code) => HoldActionOutcome::Rejected { code },
    };
    let act = HoldAction::Release;
    log_hold_action(&holds.log, &request.hold, act, None, outcome);
    match result {
        Ok(()) => {
            let hold_id = request.hold.hold_id;
            json_response(StatusCode::OK, &ReleaseHoldResponse { hold_id })
        }
        Err(code) => error_response(code),
    }
}
const fn resolve_quote(quote: QuoteWire) -> Result<MoneyWire, ErrorCode> {
    match quote {
        QuoteWire::Missing => Err(ErrorCode::MissingPrice),
        QuoteWire::Zero | QuoteWire::Priced(MoneyWire { minor_units: 0, .. }) => {
            Err(ErrorCode::ZeroPrice)
        }
        QuoteWire::Priced(money) => Ok(money),
    }
}
fn map_pending_hold(pending: PendingHold) -> HoldWire {
    HoldWire {
        hold_id: pending.hold.0,
        account: AccountWire(pending.account.0),
        request_id: pending.request.0,
        key_id: KeyIdWire(pending.key.0),
        amount: MoneyWire {
            currency: map_currency_code(pending.amount.currency),
            minor_units: pending.amount.minor_units,
        },
        created_at: pending.created_at.0,
    }
}
const fn map_currency_code(currency: Currency) -> CurrencyCode {
    match currency {
        Currency::Usd => CurrencyCode::Usd,
        Currency::Cny => CurrencyCode::Cny,
    }
}
const fn map_wallet_error<E>(error: &WalletError<E>) -> ErrorCode {
    match error {
        WalletError::Rejected(rejection) => match rejection {
            BillingRejection::InsufficientBalance => ErrorCode::InsufficientBalance,
            BillingRejection::DuplicateRequest => ErrorCode::DuplicateRequest,
            BillingRejection::LimitExceeded => ErrorCode::LimitExceeded,
            BillingRejection::CurrencyMismatch => ErrorCode::CurrencyMismatch,
            BillingRejection::HoldNotFound => ErrorCode::HoldNotFound,
            BillingRejection::OverdraftLimitExceeded => ErrorCode::OverdraftLimitExceeded,
            BillingRejection::AlreadySettled => ErrorCode::AlreadySettled,
            BillingRejection::AlreadyReleased => ErrorCode::AlreadyReleased,
            BillingRejection::Unbalanced => ErrorCode::Unbalanced,
            BillingRejection::Overflow => ErrorCode::Overflow,
            BillingRejection::HoldMismatch => ErrorCode::HoldMismatch,
            BillingRejection::UnsupportedCurrency => ErrorCode::UnsupportedCurrency,
        },
        WalletError::Storage(_) => ErrorCode::Storage,
    }
}
fn admin_settle_basis(hold: &HoldWire) -> PricingBasis {
    let zero_usd = Money {
        currency: Currency::Usd,
        minor_units: 0,
    };
    let prices = TokenPrices {
        input: zero_usd,
        cached_input: zero_usd,
        output: zero_usd,
    };
    PricingBasis {
        channel: ChannelId(String::from("admin")),
        model: ModelId(String::from("admin")),
        price: SellingPriceVersionId(String::from("admin")),
        cost: prices,
        selling: prices,
        customer: CustomerType::Stable,
        at: UnixMillis(hold.created_at),
    }
}
fn decode<T: DeserializeOwned>(body: &[u8]) -> Option<T> {
    serde_json::from_slice(body).ok()
}
const fn map_currency(currency: CurrencyCode) -> Currency {
    match currency {
        CurrencyCode::Usd => Currency::Usd,
        CurrencyCode::Cny => Currency::Cny,
    }
}
const fn map_funding_error<E>(error: &FundingError<E>) -> ErrorCode {
    match error {
        FundingError::Rejected(rejection) => match rejection {
            FundingRejection::UnsupportedCurrency => ErrorCode::UnsupportedCurrency,
            FundingRejection::EmptyCreditId => ErrorCode::EmptyCreditId,
            FundingRejection::ZeroAmount => ErrorCode::ZeroAmount,
            FundingRejection::NotOpened => ErrorCode::NotOpened,
            FundingRejection::ConflictingCredit => ErrorCode::ConflictingCredit,
            FundingRejection::Overflow => ErrorCode::Overflow,
        },
        FundingError::Storage(_) => ErrorCode::Storage,
    }
}
fn json_response<T: Serialize>(status: StatusCode, body: &T) -> Response {
    match serde_json::to_string(body) {
        Ok(payload) => (status, [(CONTENT_TYPE, "application/json")], payload).into_response(),
        Err(_) => (
            StatusCode::INTERNAL_SERVER_ERROR,
            [(CONTENT_TYPE, "application/json")],
            r#"{"code":"storage"}"#,
        )
            .into_response(),
    }
}
fn error_response(code: ErrorCode) -> Response {
    let status = StatusCode::from_u16(code.status()).unwrap_or(StatusCode::INTERNAL_SERVER_ERROR);
    json_response(status, &ErrorBody { code })
}
#[cfg(test)]
mod tests {
    use std::path::PathBuf;
    use std::sync::atomic::{AtomicU64, Ordering};

    use ::billing::errors::{BillingRejection as R, WalletError};
    use ::billing::model::{HoldId, PendingHold};

    use kernel::model::{AccountId, Currency, KeyId, Money, RequestId, UnixMillis};
    use relay_admin::{AccountWire, CurrencyCode, ErrorCode as C, KeyIdWire, MoneyWire, QuoteWire};

    use super::{
        admin_settle_basis, bearer, map_currency_code, map_pending_hold, map_wallet_error,
        parse_pg_currency, pg_currency_code, resolve_quote, AdminCredential,
    };

    struct TempHash(PathBuf);

    impl TempHash {
        fn write(body: &str) -> Self {
            static COUNTER: AtomicU64 = AtomicU64::new(0);
            let serial = COUNTER.fetch_add(1, Ordering::Relaxed);
            let path = std::env::temp_dir().join(format!(
                "relay-admin-unit-{}-{serial}.sha256",
                std::process::id()
            ));
            let Ok(()) = std::fs::write(&path, body) else {
                panic!("failed to write temp hash file");
            };
            Self(path)
        }
    }

    impl Drop for TempHash {
        fn drop(&mut self) {
            drop(std::fs::remove_file(&self.0));
        }
    }

    #[test]
    fn maps_wallet_errors_quotes_and_holds() {
        for (rej, code) in [
            (R::InsufficientBalance, C::InsufficientBalance),
            (R::DuplicateRequest, C::DuplicateRequest),
            (R::LimitExceeded, C::LimitExceeded),
            (R::CurrencyMismatch, C::CurrencyMismatch),
            (R::HoldNotFound, C::HoldNotFound),
            (R::OverdraftLimitExceeded, C::OverdraftLimitExceeded),
            (R::AlreadySettled, C::AlreadySettled),
            (R::AlreadyReleased, C::AlreadyReleased),
            (R::Unbalanced, C::Unbalanced),
            (R::Overflow, C::Overflow),
            (R::HoldMismatch, C::HoldMismatch),
            (R::UnsupportedCurrency, C::UnsupportedCurrency),
        ] {
            let err: WalletError<()> = WalletError::Rejected(rej);
            assert_eq!(map_wallet_error(&err), code);
        }
        assert_eq!(map_wallet_error(&WalletError::Storage(())), C::Storage);
        assert_eq!(map_currency_code(Currency::Usd), CurrencyCode::Usd);
        assert_eq!(map_currency_code(Currency::Cny), CurrencyCode::Cny);
        assert_eq!(resolve_quote(QuoteWire::Missing), Err(C::MissingPrice));
        assert_eq!(resolve_quote(QuoteWire::Zero), Err(C::ZeroPrice));
        let zero = MoneyWire {
            currency: CurrencyCode::Usd,
            minor_units: 0,
        };
        assert_eq!(resolve_quote(QuoteWire::Priced(zero)), Err(C::ZeroPrice));
        let priced = MoneyWire {
            currency: CurrencyCode::Cny,
            minor_units: 42,
        };
        assert_eq!(resolve_quote(QuoteWire::Priced(priced)), Ok(priced));
        let pending = PendingHold {
            hold: HoldId("h-1".to_owned()),
            account: AccountId("alice".to_owned()),
            request: RequestId("req-1".to_owned()),
            key: KeyId("key-1".to_owned()),
            amount: Money {
                currency: Currency::Cny,
                minor_units: 99,
            },
            created_at: UnixMillis(1234),
        };
        let mapped = map_pending_hold(pending);
        assert_eq!(mapped.hold_id, "h-1");
        assert_eq!(mapped.account, AccountWire("alice".to_owned()));
        assert_eq!(mapped.request_id, "req-1");
        assert_eq!(mapped.key_id, KeyIdWire("key-1".to_owned()));
        assert_eq!(mapped.amount.currency, CurrencyCode::Cny);
        assert_eq!(mapped.amount.minor_units, 99);
        assert_eq!(mapped.created_at, 1234);
        let basis = admin_settle_basis(&mapped);
        assert_eq!(basis.channel.0, "admin");
        assert_eq!(basis.model.0, "admin");
        assert_eq!(basis.price.0, "admin");
        assert_eq!(basis.at, UnixMillis(1234));
        assert_eq!(basis.selling.input.currency, Currency::Usd);
    }

    #[test]
    fn load_decodes_hex_bytes_and_verifies_digest() {
        let lower =
            TempHash::write("9f86d081884c7d659a2feaa0c55ad015a3bf4f1b2b0b822cd15d6c15b0f00a08\n");
        let Ok(cred) = AdminCredential::load(&lower.0) else {
            panic!("valid digest should load");
        };
        assert!(cred.accepts(b"test"));
        assert!(!cred.accepts(b"other"));
        assert!(!cred.accepts(b""));
        assert_eq!(cred.0[0], 0x9f);
        assert_eq!(cred.0[1], 0x86);
        assert_eq!(cred.0[31], 0x08);

        let upper =
            TempHash::write(" 9F86D081884C7D659A2FEAA0C55AD015A3BF4F1B2B0B822CD15D6C15B0F00A08 ");
        let Ok(upper_cred) = AdminCredential::load(&upper.0) else {
            panic!("uppercase digest should load");
        };
        assert_eq!(upper_cred, cred);

        for bad in [
            "9f86d0",
            "9f86d081884c7d659a2feaa0c55ad015a3bf4f1b2b0b822cd15d6c15b0f00a0",
            "zz86d081884c7d659a2feaa0c55ad015a3bf4f1b2b0b822cd15d6c15b0f00a08",
        ] {
            let file = TempHash::write(bad);
            assert!(AdminCredential::load(&file.0).is_err(), "{bad}");
        }
    }

    #[test]
    fn bearer_parses_scheme_and_skips_ascii_spaces() {
        assert_eq!(bearer(b"Bearer tok"), Some(&b"tok"[..]));
        assert_eq!(bearer(b"bearer   tok"), Some(&b"tok"[..]));
        assert_eq!(bearer(b"BEARER tok "), Some(&b"tok "[..]));
        assert_eq!(bearer(b"Bearer \ttok"), Some(&b"\ttok"[..]));
        assert_eq!(bearer(b"Basic tok"), None);
        assert_eq!(bearer(b"Bearer"), None);
        assert_eq!(bearer(b"Bearer "), None);
        assert_eq!(bearer(b"Bearer   "), None);
        assert_eq!(bearer(b"Bearer\ttok"), None);
        assert_eq!(bearer(b" Bearer tok"), None);
    }

    #[test]
    fn pg_currency_helpers_round_trip_and_reject_unknown() {
        assert_eq!(pg_currency_code(Currency::Usd), "usd");
        assert_eq!(pg_currency_code(Currency::Cny), "cny");
        assert_eq!(parse_pg_currency("usd"), Ok(Currency::Usd));
        assert_eq!(parse_pg_currency("cny"), Ok(Currency::Cny));
        assert_eq!(parse_pg_currency("eur"), Err(C::Storage));
    }
}
