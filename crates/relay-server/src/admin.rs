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
};
use ::billing::ports::{Funding, Wallet};
use ::identity::errors::KeyLifecycleError;
use ::identity::ports::{CustomerTypes, KeyLifecycle};
use billing_postgres::ReleaseIfUnreadable;
use identity_postgres::{Accounts, PostgresKeys};
use relay_admin::customer::{
    CustomerLookup, CustomerSetting, LOOKUP_CUSTOMER_TYPE, SET_CUSTOMER_TYPE,
};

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
    AccountWire, CreditRequest, CreditResponse, CurrencyCode, ErrorBody, ErrorCode, HoldWire,
    IssueKeyRequest, IssueKeyResponse, KeyIdWire, ListHoldsRequest, ListHoldsResponse, MoneyWire,
    OpenAccountRequest, OpenAccountResponse, QuoteWire, ReleaseHoldRequest, ReleaseHoldResponse,
    SettleHoldRequest, SettleHoldResponse, SignedMoneyWire, SuspendedWire, CREDIT, ISSUE_KEY,
    LIST_HOLDS, OPEN_ACCOUNT, RELEASE_HOLD, SETTLE_HOLD,
};
use relay_admin::{
    BalanceRequest, BalanceResponse, EntryRefWire, LedgerAccountWire, LedgerDirection, LedgerLine,
    LedgerQuery, LedgerResponse, BALANCE, LEDGER,
};
use relay_admin::{CatalogStatusWire, UpsertCatalogRequest, UpsertCatalogResponse, UPSERT_CATALOG};
use serde::de::DeserializeOwned;
use serde::Serialize;
use sha2::{Digest, Sha256};
use subtle::ConstantTimeEq;
use supply_postgres::{CatalogRecord, ListingStatus, PostgresCatalog};

use crate::billing::{ActiveHolds, FencedWallet};
use crate::price_reviews::{self, PriceReviewEndpoints};
use crate::ConfigError;

const ALL_OPEN_HOLDS_CUTOFF: UnixMillis = UnixMillis(i64::MAX.cast_unsigned());
const HOLD_ACTION_EVENT: &str = "admin_hold_action";

type BoxFuture<'a, T> = Pin<Box<dyn Future<Output = T> + Send + 'a>>;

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
trait HoldOps: Send + Sync {
    fn list_open(&self) -> BoxFuture<'_, Result<Vec<SuspendedWire>, ErrorCode>>;
    fn settle<'a>(
        &'a self,
        hold: &'a HoldWire,
        amount: Money,
    ) -> BoxFuture<'a, Result<(), ErrorCode>>;
    fn release<'a>(&'a self, hold: &'a HoldWire) -> BoxFuture<'a, Result<(), ErrorCode>>;
}
fn exceeds_held(amount: Money, held: Money) -> bool {
    amount.currency == held.currency && amount.minor_units > held.minor_units
}
struct WalletHolds<W>(Arc<W>);
impl<W> HoldOps for WalletHolds<W>
where
    W: Wallet + Send + Sync + 'static,
{
    fn list_open(&self) -> BoxFuture<'_, Result<Vec<SuspendedWire>, ErrorCode>> {
        Box::pin(async move {
            let pending = self
                .0
                .open_holds_created_before(ALL_OPEN_HOLDS_CUTOFF)
                .await
                .map_err(|error| map_wallet_error(&error))?;
            Ok(pending
                .into_iter()
                .map(|item| SuspendedWire::UsageUnreadable(map_pending_hold(item)))
                .collect())
        })
    }
    fn settle<'a>(
        &'a self,
        hold: &'a HoldWire,
        amount: Money,
    ) -> BoxFuture<'a, Result<(), ErrorCode>> {
        Box::pin(async move {
            if amount.minor_units == 0 {
                return Err(ErrorCode::ZeroPrice);
            }
            let account = AccountId(hold.account.0.clone());
            let target = RequestId(hold.request_id.clone());
            let id = HoldId(hold.hold_id.clone());
            let over_limit = match self.0.held(&account, &target).await {
                Ok(limit) => exceeds_held(amount, limit),
                Err(WalletError::Rejected(BillingRejection::HoldNotFound)) => false,
                Err(error) => return Err(map_wallet_error(&error)),
            };
            if over_limit {
                let mismatch = self
                    .0
                    .open_holds_created_before(ALL_OPEN_HOLDS_CUTOFF)
                    .await
                    .map_err(|error| map_wallet_error(&error))?
                    .into_iter()
                    .any(|h| h.account == account && h.request == target && h.hold != id);
                return Err(if mismatch {
                    ErrorCode::HoldMismatch
                } else {
                    ErrorCode::OverdraftLimitExceeded
                });
            }
            let basis = admin_settle_basis(hold);
            self.0
                .settle(&account, &target, &id, amount, &basis)
                .await
                .map_err(|error| map_wallet_error(&error))
        })
    }
    fn release<'a>(&'a self, hold: &'a HoldWire) -> BoxFuture<'a, Result<(), ErrorCode>> {
        Box::pin(async move {
            let account = AccountId(hold.account.0.clone());
            let target = RequestId(hold.request_id.clone());
            let id = HoldId(hold.hold_id.clone());
            self.0
                .release(&account, &target, &id)
                .await
                .map_err(|error| map_wallet_error(&error))
        })
    }
}
impl<C> FencedWallet<C> {
    pub(crate) async fn suspension(
        &self,
        item: PendingHold,
    ) -> Result<Option<SuspendedWire>, ErrorCode> {
        use crate::billing::OpenStatus;
        let state = self
            .open_status(&item)
            .await
            .map_err(|error| map_wallet_error(&error))?;
        let hold = map_pending_hold(item);
        Ok(match state {
            OpenStatus::Closed => None,
            OpenStatus::Release => Some(SuspendedWire::ReleaseUnfinished(hold)),
            OpenStatus::Charge(amount) => Some(SuspendedWire::SettleUnfinished {
                hold,
                amount: MoneyWire {
                    currency: map_currency_code(amount.currency),
                    minor_units: amount.minor_units,
                },
            }),
            OpenStatus::Unreadable => Some(SuspendedWire::UsageUnreadable(hold)),
        })
    }
}

struct PostgresWalletHolds<C> {
    fenced: FencedWallet<C>,
    active: ActiveHolds,
}
impl<C> HoldOps for PostgresWalletHolds<C>
where
    C: Clock + Send + Sync + 'static,
{
    fn list_open(&self) -> BoxFuture<'_, Result<Vec<SuspendedWire>, ErrorCode>> {
        let fenced = self.fenced.clone();
        let wallet = fenced.wallet();
        let active = self.active.clone();
        Box::pin(async move {
            let pending = wallet
                .open_holds_created_before(ALL_OPEN_HOLDS_CUTOFF)
                .await
                .map_err(|error| map_wallet_error(&error))?;
            let mut holds = Vec::with_capacity(pending.len());
            for item in pending {
                if active.contains(&item.account, &item.request) {
                    continue;
                }
                if let Some(suspended) = fenced.suspension(item).await? {
                    holds.push(suspended);
                }
            }
            Ok(holds)
        })
    }
    fn settle<'a>(
        &'a self,
        hold: &'a HoldWire,
        amount: Money,
    ) -> BoxFuture<'a, Result<(), ErrorCode>> {
        let fenced = self.fenced.clone();
        let wallet = fenced.wallet();
        let active = self.active.clone();
        Box::pin(async move {
            let account = AccountId(hold.account.0.clone());
            let target = RequestId(hold.request_id.clone());
            let id = HoldId(hold.hold_id.clone());
            if active.contains(&account, &target) {
                return Err(ErrorCode::NotSuspended);
            }
            let _guard = fenced.settlement_lock().await;
            fenced
                .validate_open_hold(&account, &target, &id)
                .await
                .map_err(|error| map_wallet_error(&error))?;
            if let Some((token, _)) = fenced
                .pending_release(&account, &target)
                .await
                .map_err(|_| ErrorCode::Storage)?
            {
                return Err(if token == id {
                    ErrorCode::WrongAction
                } else {
                    ErrorCode::HoldMismatch
                });
            }
            let context = fenced
                .recover_context(&account, &target, &id)
                .await
                .map_err(|_| ErrorCode::Storage)?;
            if active.contains(&account, &target) {
                return Err(ErrorCode::NotSuspended);
            }
            if amount.minor_units == 0
                && context
                    .as_ref()
                    .and_then(|item| item.resolved_amount)
                    .is_none()
            {
                return Err(ErrorCode::ZeroPrice);
            }
            let context = context.ok_or(ErrorCode::MissingPrice)?;
            if context.resolved_amount.is_some_and(|saved| saved != amount) {
                return Err(ErrorCode::AmountChanged);
            }
            let saved = wallet
                .record_hold_settlement(&account, &target, &id, amount, &context.basis)
                .await
                .map_err(|error| map_wallet_error(&error))?;
            if saved.resolved_amount != Some(amount) {
                return Err(ErrorCode::AmountChanged);
            }
            wallet
                .settle(&account, &target, &id, amount, &saved.basis)
                .await
                .map_err(|error| map_wallet_error(&error))
        })
    }
    fn release<'a>(&'a self, hold: &'a HoldWire) -> BoxFuture<'a, Result<(), ErrorCode>> {
        let wallet = self.fenced.wallet();
        let active = self.active.clone();
        Box::pin(async move {
            let account = AccountId(hold.account.0.clone());
            let target = RequestId(hold.request_id.clone());
            let id = HoldId(hold.hold_id.clone());
            if active.contains(&account, &target) {
                return Err(ErrorCode::NotSuspended);
            }
            match wallet
                .release_if_unreadable(&account, &target, &id)
                .await
                .map_err(|error| map_wallet_error(&error))?
            {
                ReleaseIfUnreadable::Released => Ok(()),
                ReleaseIfUnreadable::AlreadyResolved => Err(ErrorCode::WrongAction),
                ReleaseIfUnreadable::AlreadyFinalized => wallet
                    .release(&account, &target, &id)
                    .await
                    .map_err(|error| map_wallet_error(&error)),
            }
        })
    }
}
#[derive(Clone)]
struct HoldEndpoints {
    ops: Arc<dyn HoldOps>,
    log: Arc<Mutex<Box<dyn Write + Send>>>,
}
#[derive(Clone)]
struct Customers {
    accounts: Arc<crate::identity::WalletAccounts<crate::billing::SystemClock>>,
    keys: Arc<PostgresKeys>,
}
/// 管理接口依赖的资金、密钥、可选挂起冻结、可选余额/账本查询、可选目录写入与可选价格审核服务。
pub struct AdminServices<F, K> {
    tasks: Option<crate::chat::ActiveTasks>,
    funding: Arc<F>,
    keys: Arc<K>,
    customers: Option<AssertUnwindSafe<Customers>>,
    limits: Option<AssertUnwindSafe<crate::identity::KeyLimits>>,
    holds: Option<AssertUnwindSafe<HoldEndpoints>>,
    pool: Option<AssertUnwindSafe<sqlx::PgPool>>,
    catalog: Option<AssertUnwindSafe<Arc<PostgresCatalog>>>,
    price_reviews: Option<AssertUnwindSafe<PriceReviewEndpoints>>,
}
impl<F, K> Clone for AdminServices<F, K> {
    fn clone(&self) -> Self {
        Self {
            tasks: self.tasks.clone(),
            funding: Arc::clone(&self.funding),
            keys: Arc::clone(&self.keys),
            customers: self
                .customers
                .as_ref()
                .map(|c| AssertUnwindSafe(c.0.clone())),
            limits: self.limits.as_ref().map(|l| AssertUnwindSafe(l.0.clone())),
            holds: self.holds.as_ref().map(|h| AssertUnwindSafe(h.0.clone())),
            pool: self.pool.as_ref().map(|p| AssertUnwindSafe(p.0.clone())),
            catalog: self
                .catalog
                .as_ref()
                .map(|c| AssertUnwindSafe(Arc::clone(&c.0))),
            price_reviews: self
                .price_reviews
                .as_ref()
                .map(|p| AssertUnwindSafe(p.0.clone())),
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
            tasks: None,
            customers: None,
            limits: None,
            holds: None,
            pool: None,
            catalog: None,
            price_reviews: None,
        }
    }
    /// 使用网关的任务集合提供只读任务计数。
    #[must_use]
    pub fn with_tasks(mut self, tasks: crate::chat::ActiveTasks) -> Self {
        self.tasks = Some(tasks);
        self
    }
    /// 启用密钥限额管理，使用与聊天请求相同的身份库。
    #[must_use]
    pub fn with_key_limits(mut self, limits: crate::identity::KeyLimits) -> Self {
        self.limits = Some(AssertUnwindSafe(limits));
        self
    }
    /// 装配挂起冻结管理接口使用的 `Wallet` 实现，操作日志默认写到标准错误。
    #[must_use]
    pub fn with_wallet<W>(self, wallet: Arc<W>) -> Self
    where
        W: Wallet + Send + Sync + 'static,
    {
        self.with_wallet_log(wallet, io::stderr())
    }
    /// 装配挂起冻结管理接口使用的 `Wallet` 实现，并将结构化操作日志写到指定输出。
    #[must_use]
    pub fn with_wallet_log<W, L>(mut self, wallet: Arc<W>, log: L) -> Self
    where
        W: Wallet + Send + Sync + 'static,
        L: Write + Send + 'static,
    {
        self.holds = Some(AssertUnwindSafe(HoldEndpoints {
            ops: Arc::new(WalletHolds(wallet)),
            log: Arc::new(Mutex::new(Box::new(log))),
        }));
        self
    }
    /// 装配受实例租约围栏保护的 Postgres 挂起冻结管理接口，并共享网关的活跃冻结集合。
    #[must_use]
    pub fn with_postgres_wallet<C>(mut self, fenced: FencedWallet<C>, active: ActiveHolds) -> Self
    where
        C: Clock + Send + Sync + 'static,
    {
        self.holds = Some(AssertUnwindSafe(HoldEndpoints {
            ops: Arc::new(PostgresWalletHolds { fenced, active }),
            log: Arc::new(Mutex::new(Box::new(io::stderr()))),
        }));
        self
    }
    /// 装配余额与账本查询管理接口使用的 billing 数据库连接池，启用 `/admin/v1/balances` 与 `/admin/v1/ledger`。
    #[must_use]
    pub fn with_billing_queries(mut self, pool: sqlx::PgPool) -> Self {
        self.pool = Some(AssertUnwindSafe(pool));
        self
    }
    /// 装配模型目录管理写入接口使用的 `PostgresCatalog`，启用 `/admin/v1/catalog`。
    #[must_use]
    pub fn with_catalog(mut self, catalog: PostgresCatalog) -> Self {
        self.catalog = Some(AssertUnwindSafe(Arc::new(catalog)));
        self
    }
    /// 装配待确认新价审核管理接口使用的 pricing 数据库连接池，启用 `/admin/v1/price-reviews`、`/admin/v1/price-reviews/confirm` 与 `/admin/v1/price-reviews/reject`。
    #[must_use]
    pub fn with_price_reviews(mut self, pool: sqlx::PgPool) -> Self {
        self.price_reviews = Some(AssertUnwindSafe(PriceReviewEndpoints::new(pool)));
        self
    }
}
impl<K> AdminServices<billing_postgres::PostgresWallet<crate::billing::SystemClock>, K> {
    /// 启用客户类型管理。开户检查使用已有钱包，客户偏好使用与聊天接口同库的身份存储。
    #[must_use]
    pub fn with_customer_types(mut self, keys: PostgresKeys) -> Self {
        self.customers = Some(AssertUnwindSafe(Customers {
            accounts: Arc::new(crate::identity::WalletAccounts::new(Arc::clone(
                &self.funding,
            ))),
            keys: Arc::new(keys),
        }));
        self
    }
}
pub(crate) fn routes<F, K>(mut services: AdminServices<F, K>) -> Router
where
    F: Funding + Send + Sync + 'static,
    K: KeyLifecycle + Send + Sync + 'static,
{
    let tasks = services.tasks.take();
    let customers = services.customers.take().map(|inner| inner.0);
    let limits = services.limits.take().map(|inner| inner.0);
    let holds = services.holds.take().map(|inner| inner.0);
    let billing_pool = services.pool.take().map(|inner| inner.0);
    let catalog = services.catalog.take().map(|inner| inner.0);
    let price_reviews = services.price_reviews.take().map(|inner| inner.0);
    let mut router = Router::new()
        .route(OPEN_ACCOUNT.path, post(open_account::<F, K>))
        .route(CREDIT.path, post(credit::<F, K>))
        .route(ISSUE_KEY.path, post(issue_key::<F, K>))
        .route(
            relay_admin::DISABLE_KEY.path,
            post(|State(s): State<AdminServices<F, K>>, body| {
                deactivate(s.keys, body, StopKey::Disable)
            }),
        )
        .route(
            relay_admin::REVOKE_KEY.path,
            post(|State(s): State<AdminServices<F, K>>, body| {
                deactivate(s.keys, body, StopKey::Revoke)
            }),
        )
        .with_state(services);
    if let Some(tasks) = tasks {
        router = router.route(
            "/admin/v1/tasks",
            post(move |body: Bytes| async move {
                if decode::<ListHoldsRequest>(&body).is_none() {
                    return StatusCode::BAD_REQUEST.into_response();
                }
                let (active, admitting) = tasks.counts();
                json_response(
                    StatusCode::OK,
                    &serde_json::json!({"active":active,"admitting":admitting}),
                )
            }),
        );
    }
    if let Some(customers) = customers {
        router = router.merge(
            Router::new()
                .route(SET_CUSTOMER_TYPE.path, post(set_customer_type))
                .route(LOOKUP_CUSTOMER_TYPE.path, post(lookup_customer_type))
                .with_state(customers),
        );
    }
    if let Some(limits) = limits {
        router = router.merge(
            Router::new()
                .route(
                    relay_admin::limits::SET_KEY_LIMITS.path,
                    post(set_key_limits),
                )
                .with_state(limits),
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
    if let Some(pool) = billing_pool {
        router = router.merge(
            Router::new()
                .route(BALANCE.path, post(query_balance))
                .route(LEDGER.path, post(query_ledger))
                .with_state(pool),
        );
    }
    if let Some(cat) = catalog {
        router = router.merge(
            Router::new()
                .route(UPSERT_CATALOG.path, post(upsert_catalog))
                .with_state(cat),
        );
    }
    if let Some(price_reviews) = price_reviews {
        router = router.merge(price_reviews::routes(price_reviews));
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
fn valid_identifier(value: &str) -> bool {
    !value.trim().is_empty() && !value.contains('\0')
}
async fn set_customer_type(State(customers): State<Customers>, body: Bytes) -> Response {
    let Some(setting) = decode_object::<CustomerSetting>(&body) else {
        return StatusCode::BAD_REQUEST.into_response();
    };
    customer_type(
        &customers,
        setting.account.into(),
        Some(setting.customer_type.into()),
    )
    .await
}
async fn lookup_customer_type(State(customers): State<Customers>, body: Bytes) -> Response {
    let Some(lookup) = decode_object::<CustomerLookup>(&body) else {
        return StatusCode::BAD_REQUEST.into_response();
    };
    customer_type(&customers, lookup.account.into(), None).await
}
async fn customer_type(
    customers: &Customers,
    account: AccountId,
    setting: Option<CustomerType>,
) -> Response {
    if !valid_identifier(&account.0) {
        return StatusCode::BAD_REQUEST.into_response();
    }
    match customers.accounts.can_issue(&account).await {
        Ok(true) => (),
        Ok(false) => return error_response(ErrorCode::NotOpened),
        Err(_) => return error_response(ErrorCode::Storage),
    }
    let result = match setting {
        Some(value) => customers
            .keys
            .set_customer_type(&account, value)
            .await
            .map(|()| value),
        None => customers.keys.customer_type(&account).await,
    };
    match result {
        Ok(value) => json_response(
            StatusCode::OK,
            &CustomerSetting {
                account: account.into(),
                customer_type: value.into(),
            },
        ),
        Err(_) => error_response(ErrorCode::Storage),
    }
}
async fn set_key_limits(State(limits): State<crate::identity::KeyLimits>, body: Bytes) -> Response {
    use crate::identity::ChangeError;
    let Some(policy) = decode_object::<relay_admin::limits::KeyLimitsWire>(&body) else {
        return StatusCode::BAD_REQUEST.into_response();
    };
    if !valid_identifier(&policy.account.0) || !valid_identifier(&policy.key_id.0) {
        return StatusCode::BAD_REQUEST.into_response();
    }
    let account = policy.account.clone().into();
    let key = policy.key_id.clone().into();
    match limits.replace(&account, &key, (&policy).into()).await {
        Ok(()) => json_response(StatusCode::OK, &policy),
        Err(error) => error_response(match error {
            ChangeError::Missing => ErrorCode::UnknownKey,
            ChangeError::Inactive => ErrorCode::AlreadyInactive,
            ChangeError::Overflow => ErrorCode::Overflow,
            ChangeError::Currency => ErrorCode::UnsupportedCurrency,
            ChangeError::Storage => ErrorCode::Storage,
        }),
    }
}
enum StopKey {
    Disable,
    Revoke,
}
async fn deactivate<K: KeyLifecycle>(keys: Arc<K>, body: Bytes, action: StopKey) -> Response {
    let Some(request) = decode_object::<relay_admin::DeactivateKey>(&body) else {
        return StatusCode::BAD_REQUEST.into_response();
    };
    if !valid_identifier(&request.key_id.0) {
        return StatusCode::BAD_REQUEST.into_response();
    }
    let key = request.key_id.into();
    let result = match action {
        StopKey::Disable => keys.disable(&key).await,
        StopKey::Revoke => keys.revoke(&key).await,
    };
    match result {
        Ok(()) => json_response(
            StatusCode::OK,
            &relay_admin::DeactivateKey { key_id: key.into() },
        ),
        Err(error) => error_response(ErrorCode::from(error)),
    }
}
fn decode_object<T: DeserializeOwned>(body: &[u8]) -> Option<T> {
    if !body.trim_ascii_start().starts_with(b"{") {
        return None;
    }
    decode(body)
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
async fn list_holds(State(holds): State<HoldEndpoints>, body: Bytes) -> Response {
    if decode::<ListHoldsRequest>(&body).is_none() {
        return StatusCode::BAD_REQUEST.into_response();
    }
    match holds.ops.list_open().await {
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
    let result = match amount.currency {
        Currency::Usd => holds.ops.settle(&request.hold, amount).await,
        Currency::Cny => Err(ErrorCode::CurrencyMismatch),
    };
    let outcome = match result {
        Ok(()) => HoldActionOutcome::Ok,
        Err(code) => HoldActionOutcome::Rejected { code },
    };
    log_hold_action(
        &holds.log,
        &request.hold,
        HoldAction::Settle,
        (result != Err(ErrorCode::ZeroPrice)).then_some(amount_wire),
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
    let result = holds.ops.release(&request.hold).await;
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
        QuoteWire::Zero => Err(ErrorCode::ZeroPrice),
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
type S = String;
type LedgerRow = (S, S, S, Option<S>, S, S, i64, i64);
const fn db_currency(currency: CurrencyCode) -> &'static str {
    match currency {
        CurrencyCode::Usd => "usd",
        CurrencyCode::Cny => "cny",
    }
}
fn ledger_bounds(since: u64, until: u64) -> Option<(i64, i64)> {
    let last = until.checked_sub(1).filter(|_| since < until)?;
    let from = i64::try_from(since).ok()?;
    Some((from, i64::try_from(last).unwrap_or(i64::MAX)))
}
fn map_ledger_row(acc: &str, r: LedgerRow) -> Result<LedgerLine, ErrorCode> {
    let err = ErrorCode::Storage;
    let reference = match r.1.as_str() {
        "request" => EntryRefWire::Request(r.0),
        "credit" => EntryRefWire::Credit(r.0),
        _ => return Err(err),
    };
    let a = AccountWire(acc.to_owned());
    let account = match r.2.as_str() {
        "available" => LedgerAccountWire::Available(a),
        "held" => LedgerAccountWire::Held(a),
        _ => return Err(err),
    };
    let direction = match r.4.as_str() {
        "debit" => LedgerDirection::Debit,
        "credit" => LedgerDirection::Credit,
        _ => return Err(err),
    };
    let currency = match r.5.as_str() {
        "usd" => CurrencyCode::Usd,
        "cny" => CurrencyCode::Cny,
        _ => return Err(err),
    };
    let (Ok(minor_units), Ok(at)) = (u64::try_from(r.6), u64::try_from(r.7)) else {
        return Err(err);
    };
    let amount = MoneyWire {
        currency,
        minor_units,
    };
    Ok(LedgerLine {
        reference,
        account,
        key_id: r.3.map(KeyIdWire),
        direction,
        amount,
        at,
    })
}
async fn query_balance(State(pool): State<sqlx::PgPool>, body: Bytes) -> Response {
    let Some(req) = decode::<BalanceRequest>(&body) else {
        return StatusCode::BAD_REQUEST.into_response();
    };
    let sql = "SELECT available FROM balances WHERE account = $1 AND currency = $2";
    let row: Result<Option<i64>, _> = sqlx::query_scalar(sql)
        .bind(&req.account.0)
        .bind(db_currency(req.currency))
        .fetch_optional(&pool)
        .await;
    match row {
        Ok(Some(minor_units)) => {
            let amount = SignedMoneyWire {
                currency: req.currency,
                minor_units,
            };
            json_response(StatusCode::OK, &BalanceResponse { amount })
        }
        Ok(None) => error_response(ErrorCode::NotOpened),
        Err(_) => error_response(ErrorCode::Storage),
    }
}
async fn query_ledger(State(pool): State<sqlx::PgPool>, body: Bytes) -> Response {
    let Some(q) = decode::<LedgerQuery>(&body) else {
        return StatusCode::BAD_REQUEST.into_response();
    };
    let exists_sql = "SELECT EXISTS (SELECT 1 FROM balances WHERE account = $1)";
    let Ok(opened) = sqlx::query_scalar::<_, bool>(exists_sql)
        .bind(&q.account.0)
        .fetch_one(&pool)
        .await
    else {
        return error_response(ErrorCode::Storage);
    };
    if !opened {
        return error_response(ErrorCode::NotOpened);
    }
    let Some((from, to)) = ledger_bounds(q.since, q.until) else {
        let empty = LedgerResponse { entries: vec![] };
        return json_response(StatusCode::OK, &empty);
    };
    let sql = "SELECT reference, reference_kind, account_kind, entry_key, direction, \
        currency, amount, at FROM entries \
        WHERE account_id = $1 AND at >= $2 AND at <= $3 ORDER BY at ASC, id ASC";
    let Ok(rows) = sqlx::query_as::<_, LedgerRow>(sql)
        .bind(&q.account.0)
        .bind(from)
        .bind(to)
        .fetch_all(&pool)
        .await
    else {
        return error_response(ErrorCode::Storage);
    };
    let res = rows
        .into_iter()
        .map(|r| map_ledger_row(&q.account.0, r))
        .collect::<Result<Vec<_>, _>>();
    match res {
        Ok(entries) => json_response(StatusCode::OK, &LedgerResponse { entries }),
        Err(code) => error_response(code),
    }
}
fn build_catalog_record(req: &UpsertCatalogRequest, now: UnixMillis) -> Option<CatalogRecord> {
    if req.model.is_empty()
        || req.model.contains('\0')
        || req.channel.is_empty()
        || req.channel.contains('\0')
        || req.max_output_tokens == 0
        || i64::try_from(req.max_output_tokens).is_err()
    {
        return None;
    }
    let status = match req.status {
        CatalogStatusWire::Listed => ListingStatus::Listed,
        CatalogStatusWire::Delisted => ListingStatus::Delisted,
    };
    Some(CatalogRecord {
        model: ModelId(req.model.clone()),
        channel: ChannelId(req.channel.clone()),
        status,
        max_output_tokens: req.max_output_tokens,
        updated_at: now,
    })
}
async fn upsert_catalog(State(catalog): State<Arc<PostgresCatalog>>, body: Bytes) -> Response {
    let Some(req) = decode::<UpsertCatalogRequest>(&body) else {
        return StatusCode::BAD_REQUEST.into_response();
    };
    let now = crate::billing::SystemClock.now();
    let Some(record) = build_catalog_record(&req, now) else {
        return StatusCode::BAD_REQUEST.into_response();
    };
    match catalog.upsert(&record).await {
        Ok(()) => json_response(
            StatusCode::OK,
            &UpsertCatalogResponse {
                model: req.model,
                channel: req.channel,
                status: req.status,
                max_output_tokens: req.max_output_tokens,
                updated_at: now.0,
            },
        ),
        Err(supply_postgres::StoreError::NotFound) => StatusCode::CONFLICT.into_response(),
        Err(_) => error_response(ErrorCode::Storage),
    }
}
pub(crate) fn decode<T: DeserializeOwned>(body: &[u8]) -> Option<T> {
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
pub(crate) fn json_response<T: Serialize>(status: StatusCode, body: &T) -> Response {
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
pub(crate) fn error_response(code: ErrorCode) -> Response {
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
        admin_settle_basis, bearer, exceeds_held, map_currency_code, map_pending_hold,
        map_wallet_error, resolve_quote, AdminCredential,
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
        assert_eq!(resolve_quote(QuoteWire::Priced(zero)), Ok(zero));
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
    fn exceeds_held_requires_same_currency_and_strictly_greater_amount() {
        let usd = |minor_units| Money {
            currency: Currency::Usd,
            minor_units,
        };
        let cny = |minor_units| Money {
            currency: Currency::Cny,
            minor_units,
        };
        assert!(!exceeds_held(usd(100), usd(100)));
        assert!(exceeds_held(usd(101), usd(100)));
        assert!(!exceeds_held(cny(101), usd(100)));
    }

    #[test]
    fn admin_services_preserves_unwind_safe_auto_traits() {
        use std::fmt::Debug;
        use std::panic::{RefUnwindSafe, UnwindSafe};
        use std::sync::Arc;

        use super::AdminServices;

        const fn assert_traits<
            T: Send + Sync + Unpin + UnwindSafe + RefUnwindSafe + Clone + Debug,
        >() {
        }
        assert_traits::<AdminServices<(), ()>>();
        let svc = AdminServices::new(Arc::new(()), Arc::new(()));
        assert_eq!(format!("{:?}", svc.clone()), "AdminServices(..)");
    }

    #[test]
    fn billing_query_helpers_map_bounds_currency_and_rows() {
        use super::{db_currency, ledger_bounds, map_ledger_row};
        use relay_admin::{EntryRefWire as E, LedgerAccountWire as A, LedgerDirection as D};
        use CurrencyCode::{Cny, Usd};

        assert_eq!((db_currency(Usd), db_currency(Cny)), ("usd", "cny"));
        assert_eq!((ledger_bounds(10, 10), ledger_bounds(11, 10)), (None, None));
        assert_eq!(ledger_bounds(10, 11), Some((10, 10)));
        assert_eq!(ledger_bounds(0, u64::MAX), Some((0, i64::MAX)));
        assert_eq!(ledger_bounds(i64::MAX.cast_unsigned() + 1, u64::MAX), None);
        let mk = |r: &str, rk: &str, ak: &str, k: Option<&str>, d: &str, c: &str, a, t| {
            let s = str::to_owned;
            (s(r), s(rk), s(ak), k.map(s), s(d), s(c), a, t)
        };
        let r1 = mk("r1", "request", "held", Some("k1"), "debit", "usd", 50, 99);
        let r2 = mk("d1", "credit", "available", None, "credit", "cny", 7, 12);
        let (Ok(q), Ok(c)) = (map_ledger_row("alice", r1), map_ledger_row("alice", r2)) else {
            panic!("valid rows")
        };
        assert_eq!(q.reference, E::Request("r1".into()));
        assert_eq!(q.account, A::Held(AccountWire("alice".into())));
        assert_eq!(q.key_id, Some(KeyIdWire("k1".into())));
        assert_eq!((q.direction, q.amount.currency), (D::Debit, Usd));
        assert_eq!((q.amount.minor_units, q.at), (50, 99));
        assert_eq!(c.reference, E::Credit("d1".into()));
        assert_eq!(c.account, A::Available(AccountWire("alice".into())));
        assert_eq!((c.key_id, c.direction), (None, D::Credit));
        assert_eq!(
            (c.amount.currency, c.amount.minor_units, c.at),
            (Cny, 7, 12)
        );
        for bad in [
            mk("r1", "bad", "held", None, "debit", "usd", 1, 1),
            mk("r1", "request", "rev", None, "debit", "usd", 1, 1),
            mk("r1", "request", "held", None, "bad", "usd", 1, 1),
            mk("r1", "request", "held", None, "debit", "eur", 1, 1),
            mk("r1", "request", "held", None, "debit", "usd", -1, 1),
            mk("r1", "request", "held", None, "debit", "usd", 1, -1),
        ] {
            assert_eq!(map_ledger_row("alice", bad), Err(C::Storage));
        }
    }

    #[test]
    fn build_catalog_record_validates_fields_and_maps_status() {
        use relay_admin::{CatalogStatusWire as S, UpsertCatalogRequest as R};
        use supply_postgres::ListingStatus as L;

        use super::build_catalog_record;

        let req = |m: &str, c: &str, status, max_output_tokens| R {
            model: m.into(),
            channel: c.into(),
            status,
            max_output_tokens,
        };
        let max_ok = i64::MAX.cast_unsigned();
        let Some(rec) =
            build_catalog_record(&req("gpt-4o", "qiniu", S::Listed, max_ok), UnixMillis(99))
        else {
            panic!("listed");
        };
        assert_eq!(
            (rec.model.0.as_str(), rec.channel.0.as_str()),
            ("gpt-4o", "qiniu")
        );
        assert_eq!(
            (rec.status, rec.max_output_tokens, rec.updated_at),
            (L::Listed, max_ok, UnixMillis(99))
        );
        let Some(del) = build_catalog_record(&req("m", "c", S::Delisted, 1), UnixMillis(5)) else {
            panic!("delisted");
        };
        assert_eq!(
            (del.status, del.max_output_tokens, del.updated_at),
            (L::Delisted, 1, UnixMillis(5))
        );
        for bad in [
            req("", "c", S::Listed, 1),
            req("m\0x", "c", S::Listed, 1),
            req("m", "", S::Listed, 1),
            req("m", "c\0x", S::Listed, 1),
            req("m", "c", S::Listed, 0),
            req("m", "c", S::Listed, max_ok + 1),
        ] {
            assert_eq!(build_catalog_record(&bad, UnixMillis(1)), None);
        }
    }
}
