use std::fmt;
use std::future::Future;
use std::io::{self, Write};
use std::panic::AssertUnwindSafe;
use std::path::{Path, PathBuf};
use std::pin::Pin;
use std::sync::{Arc, Mutex, PoisonError};

use ::billing::errors::{BillingRejection, FundingError, FundingRejection, WalletError};
use ::billing::model::{
    Credited, HoldId, Opened, PendingHold, PricingBasis, SellingPriceVersionId, TokenPrices,
    DEFAULT_USD_OVERDRAFT_LIMIT,
};
use ::billing::ports::{Funding, Wallet};
use ::identity::errors::KeyLifecycleError;
use ::identity::ports::KeyLifecycle;
use billing_postgres::{PostgresError, PostgresWallet, ReleaseIfUnreadable};

use axum::body::Bytes;
use axum::extract::{Request, State};
use axum::http::header::{AUTHORIZATION, CONTENT_TYPE, WWW_AUTHENTICATE};
use axum::http::StatusCode;
use axum::middleware::Next;
use axum::response::{IntoResponse, Response};
use axum::routing::post;
use axum::Router;
use kernel::model::{
    AccountId, ChannelId, CreditId, Currency, CustomerType, ModelId, Money, RequestId, UnixMillis,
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
use subtle::ConstantTimeEq;

use crate::billing::ActiveHolds;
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
/// 管理端挂起冻结与余额查询的后端端口。`PostgresWallet` 在本模块内直接实现此 trait，确保所有 Postgres 入口强制走 `hold_settlement_contexts` 上下文保护。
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
const fn overdraft_limit(currency: Currency) -> u64 {
    match currency {
        Currency::Usd => DEFAULT_USD_OVERDRAFT_LIMIT,
        Currency::Cny => 0,
    }
}
fn exceeds_overdraft_limit(available: i64, held: Money, amount: Money) -> bool {
    if amount.currency != held.currency || amount.minor_units <= held.minor_units {
        return false;
    }
    let extra = i128::from(amount.minor_units - held.minor_units);
    let after = i128::from(available) - extra;
    after < -i128::from(overdraft_limit(held.currency))
}
fn matches_mismatched_hold(
    h: &PendingHold,
    acct: &AccountId,
    req: &RequestId,
    id: &HoldId,
) -> bool {
    h.account == *acct && h.request == *req && h.hold != *id
}
fn is_amount_conflict(recorded: Option<Money>, amount: Money) -> bool {
    recorded.is_some_and(|r| r != amount)
}
fn hold_ids(hold: &HoldWire) -> (AccountId, RequestId, HoldId) {
    (
        AccountId(hold.account.0.clone()),
        RequestId(hold.request_id.clone()),
        HoldId(hold.hold_id.clone()),
    )
}
fn pg_list_open<'a, C: Clock + Send + Sync + 'static>(
    w: &'a PostgresWallet<C>,
    active: Option<&'a ActiveHolds>,
) -> AdminFuture<'a, Result<Vec<SuspendedWire>, ErrorCode>> {
    Box::pin(async move {
        let open = w
            .open_holds_created_before(ALL_OPEN_HOLDS_CUTOFF)
            .await
            .map_err(|e| map_wallet_error(&e))?;
        let mut items = Vec::with_capacity(open.len());
        for item in open {
            if active.is_some_and(|a| a.contains(&item.account, &item.request)) {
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
fn pg_settle<'a, C: Clock + Send + Sync + 'static>(
    w: &'a PostgresWallet<C>,
    active: Option<&'a ActiveHolds>,
    hold: &'a HoldWire,
    amount: Money,
) -> AdminFuture<'a, Result<(), ErrorCode>> {
    Box::pin(async move {
        let (acct, req, id) = hold_ids(hold);
        if active.is_some_and(|a| a.contains(&acct, &req)) {
            return Err(ErrorCode::NotSuspended);
        }
        let ctx = w
            .hold_settlement_context(&acct, &req)
            .await
            .map_err(|_| ErrorCode::Storage)?;
        let basis = match ctx {
            Some(c) => {
                if let Some(recorded) = c.resolved_amount {
                    if recorded != amount {
                        return Err(ErrorCode::AmountChanged);
                    }
                    return w
                        .settle(&acct, &req, &id, amount, &c.basis)
                        .await
                        .map_err(|e| map_wallet_error(&e));
                }
                c.basis
            }
            None => admin_settle_basis(hold),
        };
        let over_limit = match w.held(&acct, &req).await {
            Ok(locked) if locked.currency == amount.currency => {
                let bal = w
                    .balance(&acct, locked.currency)
                    .await
                    .map_err(|e| map_wallet_error(&e))?;
                exceeds_overdraft_limit(bal.minor_units, locked, amount)
            }
            Ok(_) | Err(WalletError::Rejected(BillingRejection::HoldNotFound)) => false,
            Err(e) => return Err(map_wallet_error(&e)),
        };
        if over_limit {
            let mismatch = w
                .open_holds_created_before(ALL_OPEN_HOLDS_CUTOFF)
                .await
                .map_err(|e| map_wallet_error(&e))?
                .into_iter()
                .any(|h| matches_mismatched_hold(&h, &acct, &req, &id));
            return Err(if mismatch {
                ErrorCode::HoldMismatch
            } else {
                ErrorCode::OverdraftLimitExceeded
            });
        }
        match w.settle(&acct, &req, &id, amount, &basis).await {
            Ok(()) => Ok(()),
            Err(WalletError::Storage(PostgresError::UnknownEntry)) => {
                let latest = w
                    .hold_settlement_context(&acct, &req)
                    .await
                    .map_err(|_| ErrorCode::Storage)?;
                let rec = latest.and_then(|c| c.resolved_amount);
                Err(if is_amount_conflict(rec, amount) {
                    ErrorCode::AmountChanged
                } else {
                    ErrorCode::Storage
                })
            }
            Err(e) => Err(map_wallet_error(&e)),
        }
    })
}
fn pg_release<'a, C: Clock + Send + Sync + 'static>(
    w: &'a PostgresWallet<C>,
    active: Option<&'a ActiveHolds>,
    hold: &'a HoldWire,
) -> AdminFuture<'a, Result<(), ErrorCode>> {
    Box::pin(async move {
        let (acct, req, id) = hold_ids(hold);
        if active.is_some_and(|a| a.contains(&acct, &req)) {
            return Err(ErrorCode::NotSuspended);
        }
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
fn pg_lookup_balance<C: Clock + Send + Sync + 'static>(
    w: &PostgresWallet<C>,
    a: AccountId,
    c: Currency,
) -> AdminFuture<'_, Result<BalanceResponse, ErrorCode>> {
    Box::pin(async move {
        let res = w.balance(&a, c).await;
        BalanceResponse::from_wallet_balance(res, |e| matches!(e, PostgresError::MissingBalance))
    })
}
impl<C: Clock + Send + Sync + 'static> AdminHoldOps for PostgresWallet<C> {
    fn list_open_holds(&self) -> AdminFuture<'_, Result<Vec<SuspendedWire>, ErrorCode>> {
        pg_list_open(self, None)
    }
    fn settle_hold<'a>(
        &'a self,
        hold: &'a HoldWire,
        amount: Money,
    ) -> AdminFuture<'a, Result<(), ErrorCode>> {
        pg_settle(self, None, hold, amount)
    }
    fn release_hold<'a>(&'a self, hold: &'a HoldWire) -> AdminFuture<'a, Result<(), ErrorCode>> {
        pg_release(self, None, hold)
    }
    fn supports_balance(&self) -> bool {
        true
    }
    fn lookup_balance(
        &self,
        account: AccountId,
        currency: Currency,
    ) -> AdminFuture<'_, Result<BalanceResponse, ErrorCode>> {
        pg_lookup_balance(self, account, currency)
    }
}
struct PostgresHolds<C> {
    wallet: Arc<PostgresWallet<C>>,
    active: ActiveHolds,
}
impl<C: Clock + Send + Sync + 'static> AdminHoldOps for PostgresHolds<C> {
    fn list_open_holds(&self) -> AdminFuture<'_, Result<Vec<SuspendedWire>, ErrorCode>> {
        pg_list_open(&self.wallet, Some(&self.active))
    }
    fn settle_hold<'a>(
        &'a self,
        hold: &'a HoldWire,
        amount: Money,
    ) -> AdminFuture<'a, Result<(), ErrorCode>> {
        pg_settle(&self.wallet, Some(&self.active), hold, amount)
    }
    fn release_hold<'a>(&'a self, hold: &'a HoldWire) -> AdminFuture<'a, Result<(), ErrorCode>> {
        pg_release(&self.wallet, Some(&self.active), hold)
    }
    fn supports_balance(&self) -> bool {
        true
    }
    fn lookup_balance(
        &self,
        account: AccountId,
        currency: Currency,
    ) -> AdminFuture<'_, Result<BalanceResponse, ErrorCode>> {
        pg_lookup_balance(&self.wallet, account, currency)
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
    /// 装配 `PostgresWallet` 对应的余额查询与上下文感知挂起冻结接口（配合同进程单实例 `InstanceLock` 与共享 `ActiveHolds` 过滤处理中请求），日志默认写标准错误。
    #[must_use]
    pub fn with_postgres_wallet<C: Clock + Send + Sync + 'static>(
        self,
        wallet: Arc<PostgresWallet<C>>,
        active: ActiveHolds,
    ) -> Self {
        self.with_postgres_wallet_log(wallet, active, io::stderr())
    }
    /// 装配 `PostgresWallet` 对应的余额查询与上下文感知挂起冻结接口，并将结构化操作日志写到指定输出。
    #[must_use]
    pub fn with_postgres_wallet_log<C: Clock + Send + Sync + 'static, L: Write + Send + 'static>(
        self,
        wallet: Arc<PostgresWallet<C>>,
        active: ActiveHolds,
        log: L,
    ) -> Self {
        let ops = Arc::new(PostgresHolds { wallet, active });
        self.with_wallet_log(ops, log)
    }
    /// 装配挂起冻结管理接口使用的 [`AdminHoldOps`] 实现（`PostgresWallet` 自动启用上下文保护与余额查询），操作日志默认写到标准错误。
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
        if ops.supports_balance() {
            self.balances = Some(AssertUnwindSafe(Arc::clone(&ops)));
        }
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
    use ::billing::model::{HoldId, PendingHold, DEFAULT_USD_OVERDRAFT_LIMIT};

    use kernel::model::{AccountId, Currency, KeyId, Money, RequestId, UnixMillis};
    use relay_admin::{AccountWire, CurrencyCode, ErrorCode as C, KeyIdWire, MoneyWire, QuoteWire};

    use super::{
        admin_settle_basis, bearer, exceeds_overdraft_limit, is_amount_conflict, map_currency_code,
        map_pending_hold, map_wallet_error, matches_mismatched_hold, resolve_quote,
        AdminCredential,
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
    fn exceeds_overdraft_limit_and_helpers_check_boundaries() {
        let usd = |minor_units| Money {
            currency: Currency::Usd,
            minor_units,
        };
        let cny = |minor_units| Money {
            currency: Currency::Cny,
            minor_units,
        };
        let lim = DEFAULT_USD_OVERDRAFT_LIMIT;
        assert!(!exceeds_overdraft_limit(0, usd(100), usd(100)));
        assert!(!exceeds_overdraft_limit(0, usd(100), usd(100 + lim)));
        assert!(exceeds_overdraft_limit(0, usd(100), usd(101 + lim)));
        assert!(!exceeds_overdraft_limit(50, usd(100), usd(150 + lim)));
        assert!(exceeds_overdraft_limit(50, usd(100), usd(151 + lim)));
        assert!(!exceeds_overdraft_limit(0, usd(100), cny(101 + lim)));
        assert!(!exceeds_overdraft_limit(0, cny(100), cny(100)));
        assert!(exceeds_overdraft_limit(0, cny(100), cny(101)));
        assert!(!is_amount_conflict(None, usd(10)));
        assert!(!is_amount_conflict(Some(usd(10)), usd(10)));
        assert!(is_amount_conflict(Some(usd(10)), usd(20)));
        let (a1, a2) = (AccountId("a1".into()), AccountId("a2".into()));
        let (r1, r2) = (RequestId("r1".into()), RequestId("r2".into()));
        let (h1, h2) = (HoldId("h1".into()), HoldId("h2".into()));
        let p = PendingHold {
            hold: h1.clone(),
            account: a1.clone(),
            request: r1.clone(),
            key: KeyId("k".into()),
            amount: usd(10),
            created_at: UnixMillis(1),
        };
        assert!(matches_mismatched_hold(&p, &a1, &r1, &h2));
        assert!(!matches_mismatched_hold(&p, &a1, &r1, &h1));
        assert!(!matches_mismatched_hold(&p, &a2, &r1, &h2));
        assert!(!matches_mismatched_hold(&p, &a1, &r2, &h2));
    }
}
