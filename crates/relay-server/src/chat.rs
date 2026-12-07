//! `OpenAI` `POST /v1/chat/completions` 路由装配：按 [`Routes`] 查真实目录，再交给 [`RelayGateway`]、[`OpenAiChat`] 与 [`HttpUpstream`] 转发与结算。

use std::borrow::Cow;
use std::cell::RefCell;
use std::collections::{HashMap, VecDeque};
use std::convert::Infallible;
use std::fmt;
use std::future::{ready, Future};
use std::io::Write;
use std::num::{NonZeroU32, NonZeroUsize};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::Duration;

use ::billing::errors::{BillingRejection, WalletError};
use ::billing::model::{
    DiscountVersionId, HoldId, KeyCap, ModelUsage, OfficialPriceVersionId, PendingHold,
    PricingBasis, SellingPriceVersion, SellingPriceVersionId, TokenPrices,
};
use ::billing::ports::{Pricing, Quoted, Wallet};
use ::identity::model::{Admission, KeyLimit, Principal, RequestsPerMinute};
use ::identity::ports::{ApiKeys, CustomerTypes, RateLimiter};
use axum::body::{Body, Bytes};
use axum::http::header::{AUTHORIZATION, CACHE_CONTROL, CONTENT_TYPE, WWW_AUTHENTICATE};
use axum::http::{HeaderMap, HeaderValue, StatusCode};
use axum::response::{IntoResponse, Response};
use axum::{extract::State, routing::post, Router};
use billing_postgres::{PostgresError, PostgresWallet};
use identity_postgres::PostgresKeys;
use kernel::model::{
    AccountId, ChannelId, Currency, CustomerType, KeyId, ModelId, Money, RequestId, SignedMoney,
    UnixMillis,
};
use relay_gateway::{
    CandidateRoute, ChannelFailed, Fault, GatewayConfig, GatewayError, MeterFailed, PriceSource,
    RelayGateway,
};
use relay_gateway::{ReplyBody, Report, RequestIds, Services, Shortfall, Spawn};
use relay_http::HttpUpstream;
use relay_openai::{OpenAiChat, PrepareError};
use runtime::events::{HoldExpiredReleased, SettlementCapped, UsageUnreadable};
use runtime::{errors::Rejection, model::Reply};
use serde::Serialize;
use supply::ports::Listings;
use supply_postgres::PostgresCatalog;

use crate::billing::{ActiveHolds, BillingError, InstanceLock, LeaseGuard, SystemClock};
use crate::catalog::{RouteError, Routes};
use crate::{admin, identity::KeyService, ModelConfig};

/// `OpenAI` chat completions 接口路径。
pub const CHAT_COMPLETIONS_PATH: &str = "/v1/chat/completions";
const IDEM: &str = "idempotency-key";
/// 不施加本地限流且忽略网关事件回调的最小实现。
#[derive(Debug, Clone, Copy, Default)]
pub struct NoLimitReport;
impl RateLimiter for NoLimitReport {
    type Error = Infallible;
    fn admit(
        &self,
        _: &KeyId,
        _: RequestsPerMinute,
        _: UnixMillis,
    ) -> impl Future<Output = Result<Admission, Infallible>> + Send {
        ready(Ok(Admission::Allowed))
    }
}
impl Report for NoLimitReport {
    fn usage_unreadable(&self, _: &UsageUnreadable) {}
    fn usage_unreadable_ratio(&self, _: &relay_gateway::UsageUnreadableRatio) {}
    fn settlement_capped(&self, _: &SettlementCapped, _: Shortfall) {}
    fn meter_failed(&self, _: &MeterFailed) {}
    fn channel_failed(&self, _: &ChannelFailed) {}
    fn fault(&self, _: &Fault) {}
    fn hold_expired_released(&self, _: &HoldExpiredReleased) {}
}
/// 面向生产运行时的结构化事件报告：把故障、过期释放、读不出用量等事件写为单行 JSON，不打印任何凭证。
pub struct JsonReport<W>(Arc<Mutex<W>>);
/// 将结构化事件报告写到标准错误的默认类型别名。
pub type StderrReport = JsonReport<std::io::Stderr>;
impl<W> Clone for JsonReport<W> {
    fn clone(&self) -> Self {
        Self(Arc::clone(&self.0))
    }
}
impl<W> fmt::Debug for JsonReport<W> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("JsonReport(..)")
    }
}
impl JsonReport<std::io::Stderr> {
    /// 创建写向标准错误的结构化事件报告。
    #[must_use]
    pub fn stderr() -> Self {
        Self::with_writer(std::io::stderr())
    }
}
impl<W: Write + Send + 'static> JsonReport<W> {
    /// 创建写向指定输出流的结构化事件报告。
    #[must_use]
    pub fn with_writer(writer: W) -> Self {
        Self(Arc::new(Mutex::new(writer)))
    }
    fn emit(&self, value: &serde_json::Value) {
        let mut out = self.0.lock().unwrap_or_else(PoisonError::into_inner);
        drop(writeln!(out, "{value}"));
    }
}
macro_rules! emit_json {
    ($self:ident; $($tt:tt)*) => {
        $self.emit(&serde_json::json!({ $($tt)* }));
    };
}
impl<W: Write + Send + 'static> Report for JsonReport<W> {
    fn usage_unreadable(&self, e: &UsageUnreadable) {
        emit_json!(self; "event": "usage_unreadable", "request": e.request.0, "account": e.account.0, "held": e.held.minor_units, "at": e.at.0);
    }
    fn usage_unreadable_ratio(&self, e: &relay_gateway::UsageUnreadableRatio) {
        emit_json!(self; "event": "usage_unreadable_ratio", "decided": e.decided, "unreadable": e.unreadable, "at": e.at.0);
    }
    fn settlement_capped(&self, e: &SettlementCapped, shortfall: Shortfall) {
        emit_json!(self; "event": "settlement_capped", "request": e.request.0, "account": e.account.0, "held": e.held.minor_units, "shortfall": format!("{shortfall:?}"), "at": e.at.0);
    }
    fn meter_failed(&self, e: &MeterFailed) {
        emit_json!(self; "event": "meter_failed", "request": e.request.0, "account": e.account.0, "held": e.held.minor_units, "at": e.at.0);
    }
    fn channel_failed(&self, e: &ChannelFailed) {
        emit_json!(self; "event": "channel_failed", "request": e.request.0, "channel": e.channel.0, "failure": format!("{:?}", e.failure), "at": e.at.0);
    }
    fn fault(&self, e: &Fault) {
        emit_json!(self; "event": "fault", "stage": format!("{:?}", e.stage), "request": e.request.as_ref().map(|r| &r.0), "account": e.account.as_ref().map(|a| &a.0), "attempts": e.attempts, "detail": e.detail);
    }
    fn hold_expired_released(&self, e: &HoldExpiredReleased) {
        emit_json!(self; "event": "hold_expired_released", "hold_id": e.hold.0, "request": e.request.0, "account": e.account.0, "held": e.held.minor_units, "created_at": e.created_at.0, "released_at": e.released_at.0);
    }
}
pub(crate) struct ActiveGuard {
    active: ActiveHolds,
    key: Option<(AccountId, RequestId)>,
}
impl Drop for ActiveGuard {
    fn drop(&mut self) {
        if let Some((account, request)) = self.key.take() {
            self.active.remove(&account, &request);
        }
    }
}
tokio::task_local! {
    static PENDING_HOLD: RefCell<Option<ActiveGuard>>;
}
pub(crate) async fn scope_active_hold<F: Future>(future: F) -> F::Output {
    PENDING_HOLD.scope(RefCell::new(None), future).await
}
pub(crate) fn take_pending_hold_guard() -> Option<ActiveGuard> {
    PENDING_HOLD
        .try_with(|slot| slot.borrow_mut().take())
        .ok()
        .flatten()
}
/// 在钱包端口外层登记进程内处理中的冻结，并通过作用域把 RAII 守卫移交给后台任务。
pub struct TrackedWallet<W> {
    wallet: Arc<W>,
    active: ActiveHolds,
}
impl<W> Clone for TrackedWallet<W> {
    fn clone(&self) -> Self {
        Self {
            wallet: Arc::clone(&self.wallet),
            active: self.active.clone(),
        }
    }
}
impl<W> fmt::Debug for TrackedWallet<W> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("TrackedWallet(..)")
    }
}
impl<W> TrackedWallet<W> {
    /// 创建带进程内活跃冻结追踪的钱包包装器。
    #[must_use]
    pub const fn new(wallet: Arc<W>, active: ActiveHolds) -> Self {
        Self { wallet, active }
    }
}
impl<W: Wallet + Send + Sync> Wallet for TrackedWallet<W> {
    type Error = W::Error;
    async fn balance(
        &self,
        acct: &AccountId,
        cur: Currency,
    ) -> Result<SignedMoney, WalletError<Self::Error>> {
        self.wallet.balance(acct, cur).await
    }
    async fn hold(
        &self,
        acct: &AccountId,
        req: &RequestId,
        key: &KeyId,
        cap: Option<KeyCap>,
        amt: Money,
    ) -> Result<HoldId, WalletError<Self::Error>> {
        self.active.insert(acct.clone(), req.clone());
        let guard = ActiveGuard {
            active: self.active.clone(),
            key: Some((acct.clone(), req.clone())),
        };
        let id = self.wallet.hold(acct, req, key, cap, amt).await?;
        let _ = PENDING_HOLD.try_with(|slot| *slot.borrow_mut() = Some(guard));
        Ok(id)
    }
    async fn settle(
        &self,
        acct: &AccountId,
        req: &RequestId,
        hold: &HoldId,
        amt: Money,
        basis: &PricingBasis,
    ) -> Result<(), WalletError<Self::Error>> {
        self.wallet.settle(acct, req, hold, amt, basis).await
    }
    async fn release(
        &self,
        acct: &AccountId,
        req: &RequestId,
        hold: &HoldId,
    ) -> Result<(), WalletError<Self::Error>> {
        self.wallet.release(acct, req, hold).await
    }
    async fn held(
        &self,
        acct: &AccountId,
        req: &RequestId,
    ) -> Result<Money, WalletError<Self::Error>> {
        self.wallet.held(acct, req).await
    }
    async fn spent(
        &self,
        key: &KeyId,
        cur: Currency,
        since: UnixMillis,
    ) -> Result<Money, WalletError<Self::Error>> {
        self.wallet.spent(key, cur, since).await
    }
    async fn open_holds_created_before(
        &self,
        cutoff: UnixMillis,
    ) -> Result<Vec<PendingHold>, WalletError<Self::Error>> {
        self.wallet.open_holds_created_before(cutoff).await
    }
}
/// 基于配置表的 USD 整数最小单位（`10^-9`）内存价格源。
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StaticPrices(Arc<[ModelConfig]>);
impl StaticPrices {
    /// 由模型单价配置构造价格源。
    #[must_use]
    pub fn new(models: &[ModelConfig]) -> Self {
        Self(Arc::from(models))
    }
}
impl Pricing for StaticPrices {
    type Usage = ModelUsage;
    type Error = &'static str;
    fn price(&self, usage: &ModelUsage) -> Result<Money, Self::Error> {
        let rate = self.0.iter().find(|m| m.id == usage.model.0);
        let (rate, tok) = (rate.ok_or("unknown")?, usage.tokens);
        let cached_minor = if rate.cached_minor == 0 {
            rate.input_minor
        } else {
            rate.cached_minor
        };
        let inp = tok.input_tokens.checked_mul(rate.input_minor);
        let cac = tok.cached_input_tokens.checked_mul(cached_minor);
        let out = tok.output_tokens.checked_mul(rate.output_minor);
        let minor_units = (|| inp?.checked_add(cac?)?.checked_add(out?))().ok_or("overflow")?;
        Ok(Money {
            currency: Currency::Usd,
            minor_units,
        })
    }
}
/// 由静态配置表构造的单次请求快照，附带占位的 [`SellingPriceVersion`]。
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StaticSnapshot {
    models: Arc<[ModelConfig]>,
    version: SellingPriceVersion,
}
impl Pricing for StaticSnapshot {
    type Usage = ModelUsage;
    type Error = &'static str;
    fn price(&self, usage: &ModelUsage) -> Result<Money, Self::Error> {
        StaticPrices(Arc::clone(&self.models)).price(usage)
    }
}
impl Quoted for StaticSnapshot {
    fn version(&self) -> &SellingPriceVersion {
        &self.version
    }
}
impl PriceSource for StaticPrices {
    type Prices = StaticSnapshot;
    type Error = &'static str;
    fn snapshot(
        &self,
        channel: &ChannelId,
        model: &ModelId,
        at: UnixMillis,
    ) -> impl Future<Output = Result<StaticSnapshot, Self::Error>> + Send {
        let rate = self.0.iter().find(|m| m.id == model.0);
        let usd = |minor_units| Money {
            currency: Currency::Usd,
            minor_units,
        };
        let prices = rate.map_or_else(
            || TokenPrices {
                input: usd(0),
                cached_input: usd(0),
                output: usd(0),
            },
            |r| TokenPrices {
                input: usd(r.input_minor),
                cached_input: usd(r.cached_minor),
                output: usd(r.output_minor),
            },
        );
        let version = SellingPriceVersion {
            id: SellingPriceVersionId(String::from("static")),
            channel: channel.clone(),
            model: model.clone(),
            cost: prices,
            selling: prices,
            effective_at: at,
            official: OfficialPriceVersionId(String::from("static")),
            discount: DiscountVersionId(String::from("static")),
        };
        ready(Ok(StaticSnapshot {
            models: Arc::clone(&self.0),
            version,
        }))
    }
}
/// 基于 `tokio` 的后台任务执行器，使上游转发与结算脱离客户端连接生命周期。
#[derive(Debug, Clone, Copy, Default)]
pub struct TokioSpawn;
impl Spawn for TokioSpawn {
    fn spawn<F: Future<Output = ()> + Send + 'static>(&self, task: F) {
        let hold = take_pending_hold_guard();
        drop(tokio::spawn(async move {
            let _hold = hold;
            task.await;
        }));
    }
    fn sleep(&self, duration: Duration) -> impl Future<Output = ()> + Send {
        tokio::time::sleep(duration)
    }
}
/// 进程内递增请求标识生成器，附带启动时间戳与进程号以避免重启后冲突。
#[derive(Debug)]
pub struct AtomicRequestIds(String, AtomicU64);
impl AtomicRequestIds {
    /// 创建请求标识生成器。
    #[must_use]
    pub fn new() -> Self {
        let now = kernel::ports::Clock::now(&SystemClock).0;
        Self(
            format!("req-{now}-{}", std::process::id()),
            AtomicU64::new(1),
        )
    }
}
impl Default for AtomicRequestIds {
    fn default() -> Self {
        Self::new()
    }
}
impl RequestIds for AtomicRequestIds {
    fn next_id(&self) -> RequestId {
        RequestId(format!(
            "{}-{}",
            self.0,
            self.1.fetch_add(1, Ordering::Relaxed)
        ))
    }
}

/// 包装 [`KeyService`] 供 `RelayGateway` 鉴权与读取限额：`identity-postgres 0.2.0` 的 `limit` 恒返回 `Ok(None)`，此处将其视为无额外限额，若返回 `Some` 或 `Err` 则原样透传。
pub struct ChatKeys(Arc<KeyService<SystemClock>>);
impl fmt::Debug for ChatKeys {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("ChatKeys(..)")
    }
}
impl ApiKeys for ChatKeys {
    type Error = <KeyService<SystemClock> as ApiKeys>::Error;
    async fn authenticate(&self, key: &str) -> Result<Option<Principal>, Self::Error> {
        self.0.authenticate(key).await
    }
    async fn limit(&self, key: &KeyId) -> Result<Option<KeyLimit>, Self::Error> {
        let none = KeyLimit {
            spend: None,
            requests_per_minute: None,
        };
        Ok(Some(self.0.limit(key).await?.unwrap_or(none)))
    }
}

/// 接入 `POST /v1/chat/completions` 的服务集合，绑定真实密钥、钱包、协议适配与上游 HTTP 客户端。
pub struct ChatServices<L, P, R> {
    keys: ChatKeys,
    limiter: L,
    adapter: OpenAiChat,
    upstream: HttpUpstream,
    prices: P,
    wallet: Arc<PostgresWallet<SystemClock>>,
    ids: AtomicRequestIds,
    report: R,
    config: GatewayConfig,
    listings: Option<PostgresCatalog>,
    customer_types: Option<PostgresKeys>,
}
impl<L, P, R> fmt::Debug for ChatServices<L, P, R> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("ChatServices(..)")
    }
}
impl<L, P, R> ChatServices<L, P, R> {
    /// 装配 `POST /v1/chat/completions` 所需的服务实现与默认网关参数。
    #[must_use]
    pub fn new(
        keys: Arc<KeyService<SystemClock>>,
        wallet: Arc<PostgresWallet<SystemClock>>,
        adapter: OpenAiChat,
        upstream: HttpUpstream,
        prices: P,
        limiter: L,
        report: R,
    ) -> Self {
        let config = GatewayConfig {
            channel_capacity: NonZeroUsize::MIN.saturating_add(15),
            settle_attempts: NonZeroU32::MIN.saturating_add(2),
            retry_delay: Duration::from_millis(50),
            unreadable_threshold: relay_gateway::UnreadableThreshold::DEFAULT,
        };
        let (keys, ids) = (ChatKeys(keys), AtomicRequestIds::new());
        Self {
            keys,
            limiter,
            adapter,
            upstream,
            prices,
            wallet,
            ids,
            report,
            config,
            listings: None,
            customer_types: None,
        }
    }
    /// 注入实现 [`Listings`] 的目录存储，按官网模型名列出当前已上架候选渠道。
    #[must_use]
    pub fn with_listings(mut self, listings: PostgresCatalog) -> Self {
        self.listings = Some(listings);
        self
    }
    /// 注入实现 [`CustomerTypes`] 的账户存储，按账户读取客户类型用于选渠排序与计价依据。
    #[must_use]
    pub fn with_customer_types(mut self, customer_types: PostgresKeys) -> Self {
        self.customer_types = Some(customer_types);
        self
    }
    /// 启用共享的进程内活跃冻结追踪，使扫描器与管理接口跳过处理中的请求。
    #[must_use]
    pub fn with_active_holds(self, active: ActiveHolds) -> TrackedChatServices<L, P, R> {
        let pending = PendingSettlements::default();
        let wallet = PersistingWallet::new(Arc::clone(&self.wallet), active, pending);
        TrackedChatServices {
            inner: self,
            wallet,
            tasks: ActiveTasks::default(),
        }
    }
    /// 启用受单实例租约围栏保护的活跃冻结追踪与待补结持久化，确保连接池会话围栏与写前校验共用同一 [`FencedWallet`]。
    #[must_use]
    pub fn with_fenced_holds(
        mut self,
        fenced: &FencedWallet,
        active: ActiveHolds,
    ) -> TrackedChatServices<L, P, R> {
        let pending = PendingSettlements::default();
        let wallet = PersistingWallet::new_fenced(fenced, active, pending);
        self.wallet = fenced.wallet();
        TrackedChatServices {
            inner: self,
            wallet,
            tasks: ActiveTasks::default(),
        }
    }
}
#[derive(Default)]
struct TaskTable {
    closed: bool,
    handles: HashMap<u64, tokio::task::AbortHandle>,
}
#[derive(Default)]
struct TaskState {
    next_id: AtomicU64,
    table: Mutex<TaskTable>,
    done: tokio::sync::Notify,
}
/// 追踪网关派生的后台转发与结算任务，支持优雅停机排空（`drain`）或在租约失效时原子关闭准入并中止（`abort_all`）。
#[derive(Clone, Default)]
pub struct ActiveTasks(Arc<TaskState>);
impl fmt::Debug for ActiveTasks {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("ActiveTasks(..)")
    }
}
struct TaskGuard {
    state: Arc<TaskState>,
    id: u64,
}
impl Drop for TaskGuard {
    fn drop(&mut self) {
        let mut tbl = self
            .state
            .table
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        tbl.handles.remove(&self.id);
        let empty = tbl.handles.is_empty();
        drop(tbl);
        if empty {
            self.state.done.notify_waiters();
        }
    }
}
impl ActiveTasks {
    fn lock(&self) -> MutexGuard<'_, TaskTable> {
        self.0.table.lock().unwrap_or_else(PoisonError::into_inner)
    }
    /// 等待全部已派生的网关后台任务结束。
    pub async fn drain(&self) {
        loop {
            let notified = self.0.done.notified();
            if self.lock().handles.is_empty() {
                return;
            }
            notified.await;
        }
    }
    /// 在任务表同一把锁下关闭后续任务准入并中止所有已登记任务（防止冻结后、派生前遇失锁仍启动上游转发）。
    pub fn abort_all(&self) {
        let handles: Vec<_> = {
            let mut tbl = self.lock();
            tbl.closed = true;
            tbl.handles.values().cloned().collect()
        };
        for handle in handles {
            handle.abort();
        }
    }
}
impl Spawn for ActiveTasks {
    fn spawn<F: Future<Output = ()> + Send + 'static>(&self, future: F) {
        let hold = take_pending_hold_guard();
        let rt = tokio::runtime::Handle::current();
        let mut tbl = self.lock();
        if tbl.closed {
            return;
        }
        let id = self.0.next_id.fetch_add(1, Ordering::Relaxed);
        let guard = TaskGuard {
            state: Arc::clone(&self.0),
            id,
        };
        let handle = rt.spawn(async move {
            let _guard = guard;
            let _hold = hold;
            future.await;
        });
        tbl.handles.insert(id, handle.abort_handle());
    }
    fn sleep(&self, duration: Duration) -> impl Future<Output = ()> + Send {
        tokio::time::sleep(duration)
    }
}
type PgWOut<T> = Result<T, WalletError<PostgresError>>;
type PendingKey = (AccountId, RequestId, HoldId);
const MAX_REJECTED_HISTORY: usize = 256;
fn push_bounded<T>(buf: &mut VecDeque<T>, item: T, cap: usize) {
    if buf.len() >= cap {
        buf.pop_front();
    }
    buf.push_back(item);
}
#[derive(Default)]
struct PendingState {
    entries: HashMap<PendingKey, (Money, PricingBasis)>,
    rejected: VecDeque<UnflushedSettlement>,
}
/// 停机时未能落库或被永久拒绝的单笔已知结算摘要。
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct UnflushedSettlement {
    /// 所属账户。
    pub account: AccountId,
    /// 请求标识。
    pub request: RequestId,
    /// 冻结令牌。
    pub hold: HoldId,
    /// 已确认结算金额。
    pub amount: Money,
    /// 未落库原因（如 `storage_unavailable` 或具体 `BillingRejection` 名称）。
    pub reason: String,
}
/// 缓冲因数据库存储故障未能落库的已知结算金额与计价依据，按 `(account, request, hold)` 隔离并与 `ActiveHolds` 原子联动。
#[derive(Clone, Default)]
pub struct PendingSettlements(Arc<Mutex<PendingState>>);
impl fmt::Debug for PendingSettlements {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("PendingSettlements(..)")
    }
}
impl PendingSettlements {
    fn lock(&self) -> MutexGuard<'_, PendingState> {
        self.0.lock().unwrap_or_else(PoisonError::into_inner)
    }
    /// 返回当前等待重试补写的待落库记录条数。
    #[must_use]
    pub fn len(&self) -> usize {
        self.lock().entries.len()
    }
    /// 判断是否没有等待重试补写的记录。
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }
    fn record(
        &self,
        active: &ActiveHolds,
        key: PendingKey,
        amount: Money,
        basis: PricingBasis,
    ) -> (Money, PricingBasis) {
        let mut guard = self.lock();
        let (a, r) = (key.0.clone(), key.1.clone());
        match guard.entries.entry(key) {
            std::collections::hash_map::Entry::Vacant(slot) => {
                slot.insert((amount, basis.clone()));
                active.insert(a, r);
                (amount, basis)
            }
            std::collections::hash_map::Entry::Occupied(slot) => slot.get().clone(),
        }
    }
    fn clear_matching(&self, active: &ActiveHolds, a: &AccountId, r: &RequestId, h: &HoldId) {
        let key = (a.clone(), r.clone(), h.clone());
        if self.lock().entries.remove(&key).is_some() {
            active.remove(a, r);
        }
    }
    fn on_rejected(
        &self,
        active: &ActiveHolds,
        key: &PendingKey,
        amt: Money,
        rej: BillingRejection,
    ) -> Option<UnflushedSettlement> {
        let mut guard = self.lock();
        guard.entries.remove(key)?;
        active.remove(&key.0, &key.1);
        if matches!(rej, BillingRejection::AlreadySettled) {
            return None;
        }
        let item = UnflushedSettlement {
            account: key.0.clone(),
            request: key.1.clone(),
            hold: key.2.clone(),
            amount: amt,
            reason: format!("{rej:?}"),
        };
        push_bounded(&mut guard.rejected, item.clone(), MAX_REJECTED_HISTORY);
        Some(item)
    }
    /// 返回当前尚未落库以及已因永久拒绝（如 `AlreadyReleased`）放弃重试的全部记录摘要。
    #[must_use]
    pub fn unflushed(&self) -> Vec<UnflushedSettlement> {
        let guard = self.lock();
        let mut out: Vec<_> = guard.rejected.iter().cloned().collect();
        for ((a, r, h), (amt, _)) in &guard.entries {
            out.push(UnflushedSettlement {
                account: a.clone(),
                request: r.clone(),
                hold: h.clone(),
                amount: *amt,
                reason: String::from("storage_unavailable"),
            });
        }
        out
    }
    /// 将缓冲的待补结上下文逐笔补写回 Postgres；对永久拒绝停止重试、记入未落库清单并经非阻塞通道通知调用方，避免同步 IO 阻塞停机。
    pub async fn flush<C: kernel::ports::Clock + Send + Sync>(
        &self,
        wallet: &PostgresWallet<C>,
        active: &ActiveHolds,
        lease: Option<&LeaseGuard>,
        notify: Option<&tokio::sync::mpsc::UnboundedSender<UnflushedSettlement>>,
    ) {
        let snapshot: Vec<_> = self
            .lock()
            .entries
            .iter()
            .map(|(k, v)| (k.clone(), v.clone()))
            .collect();
        for ((a, r, h), (amt, basis)) in snapshot {
            if lease.is_some_and(|l| !l.is_valid()) {
                return;
            }
            match wallet.record_hold_settlement(&a, &r, &h, amt, &basis).await {
                Ok(_) => self.clear_matching(active, &a, &r, &h),
                Err(WalletError::Storage(_)) => {}
                Err(WalletError::Rejected(rej)) => {
                    if let Some(item) = self.on_rejected(active, &(a, r, h), amt, rej) {
                        if let Some(tx) = notify {
                            let _ = tx.send(item);
                        }
                    }
                }
            }
        }
    }
    /// 启动后台任务按 `interval` 补写待落库上下文；收到 `stop` 可中断进行中的补写并在 `shutdown_timeout` 内完成最终补写后返回未落库清单。
    #[must_use]
    pub fn spawn_flusher<C: kernel::ports::Clock + Send + Sync + 'static>(
        &self,
        wallet: Arc<PostgresWallet<C>>,
        active: ActiveHolds,
        lease: Option<LeaseGuard>,
        notify: Option<tokio::sync::mpsc::UnboundedSender<UnflushedSettlement>>,
        (interval, shutdown_timeout): (Duration, Duration),
        mut stop: tokio::sync::oneshot::Receiver<()>,
    ) -> tokio::task::JoinHandle<Vec<UnflushedSettlement>> {
        let pending = self.clone();
        let period = interval.max(Duration::from_millis(1));
        tokio::spawn(async move {
            loop {
                let flush_fut = pending.flush(&wallet, &active, lease.as_ref(), notify.as_ref());
                tokio::select! {
                    biased;
                    _ = &mut stop => break,
                    () = tokio::time::sleep(period) => tokio::select! {
                        biased;
                        _ = &mut stop => break,
                        () = flush_fut => {}
                    },
                }
            }
            let _ = tokio::time::timeout(
                shutdown_timeout,
                pending.flush(&wallet, &active, lease.as_ref(), notify.as_ref()),
            )
            .await;
            pending.unflushed()
        })
    }
}
/// 绑定同一 [`InstanceLock`] 租约围栏的受保护 Postgres 钱包句柄，保证连接池会话围栏与写前校验始终共用同一租约。
#[derive(Clone)]
pub struct FencedWallet {
    wallet: Arc<PostgresWallet<SystemClock>>,
    lease: LeaseGuard,
}
impl fmt::Debug for FencedWallet {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("FencedWallet(..)")
    }
}
impl FencedWallet {
    /// 由已获取的单实例租约创建受围栏保护的 Postgres 钱包连接池与共享 [`LeaseGuard`]。
    ///
    /// # Errors
    ///
    /// 连接字符串无效、建连校验失败或迁移失败时返回 [`BillingError`]。
    pub async fn connect(lock: &InstanceLock, database_url: &str) -> Result<Self, BillingError> {
        let wallet = lock.connect_wallet(database_url).await?.wallet();
        Ok(Self {
            wallet,
            lease: lock.guard(),
        })
    }
    /// 返回受同一租约围栏保护的底层 [`PostgresWallet`] 句柄，供管理接口、扫描器与补写任务共用。
    #[must_use]
    pub fn wallet(&self) -> Arc<PostgresWallet<SystemClock>> {
        Arc::clone(&self.wallet)
    }
    /// 返回与底层连接池绑定的单实例 [`LeaseGuard`]。
    #[must_use]
    pub fn lease(&self) -> LeaseGuard {
        self.lease.clone()
    }
}
/// 在 `PostgresWallet` 结算前先持久化已确认金额与计价依据，并按可选单实例租约围栏阻止失锁后继续写入。
#[derive(Clone)]
pub struct PersistingWallet {
    raw: Arc<PostgresWallet<SystemClock>>,
    tracked: TrackedWallet<PostgresWallet<SystemClock>>,
    active: ActiveHolds,
    pending: PendingSettlements,
    lease: Option<LeaseGuard>,
}
impl PersistingWallet {
    /// 构造带持久化与待落库保护的 `PostgresWallet` 包装器。
    #[must_use]
    pub fn new(
        raw: Arc<PostgresWallet<SystemClock>>,
        active: ActiveHolds,
        pending: PendingSettlements,
    ) -> Self {
        Self::build(raw, active, pending, None)
    }
    /// 由受单实例租约围栏保护的 [`FencedWallet`] 构造包装器，保证连接池与两段结算写前校验绑定同一租约。
    #[must_use]
    pub fn new_fenced(
        fenced: &FencedWallet,
        active: ActiveHolds,
        pending: PendingSettlements,
    ) -> Self {
        Self::build(fenced.wallet(), active, pending, Some(fenced.lease()))
    }
    fn build(
        raw: Arc<PostgresWallet<SystemClock>>,
        active: ActiveHolds,
        pending: PendingSettlements,
        lease: Option<LeaseGuard>,
    ) -> Self {
        let tracked = TrackedWallet::new(Arc::clone(&raw), active.clone());
        Self {
            raw,
            tracked,
            active,
            pending,
            lease,
        }
    }
    /// 返回共享的待落库结算上下文缓冲句柄。
    #[must_use]
    pub fn pending(&self) -> PendingSettlements {
        self.pending.clone()
    }
    fn check_lease(&self) -> PgWOut<()> {
        if self.lease.as_ref().is_some_and(|l| !l.is_valid()) {
            let err = sqlx::Error::Protocol(String::from("instance lease lost"));
            return Err(WalletError::Storage(PostgresError::Database(Box::new(err))));
        }
        Ok(())
    }
}
impl fmt::Debug for PersistingWallet {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("PersistingWallet(..)")
    }
}
impl Wallet for PersistingWallet {
    type Error = PostgresError;
    async fn balance(&self, a: &AccountId, c: Currency) -> PgWOut<SignedMoney> {
        self.tracked.balance(a, c).await
    }
    async fn hold(
        &self,
        a: &AccountId,
        r: &RequestId,
        k: &KeyId,
        cap: Option<KeyCap>,
        amt: Money,
    ) -> PgWOut<HoldId> {
        self.check_lease()?;
        self.tracked.hold(a, r, k, cap, amt).await
    }
    async fn settle(
        &self,
        account: &AccountId,
        request: &RequestId,
        hold: &HoldId,
        amount: Money,
        basis: &PricingBasis,
    ) -> PgWOut<()> {
        let key = (account.clone(), request.clone(), hold.clone());
        let (canon_amt, canon_basis) =
            self.pending
                .record(&self.active, key.clone(), amount, basis.clone());
        self.check_lease()?;
        let committed = match self
            .raw
            .record_hold_settlement(account, request, hold, canon_amt, &canon_basis)
            .await
        {
            Ok(ctx) => {
                self.pending
                    .clear_matching(&self.active, account, request, hold);
                ctx
            }
            Err(WalletError::Storage(err)) => return Err(WalletError::Storage(err)),
            Err(WalletError::Rejected(rej)) => {
                let _ = self.pending.on_rejected(&self.active, &key, canon_amt, rej);
                return Err(WalletError::Rejected(rej));
            }
        };
        self.check_lease()?;
        let settle_amt = committed.resolved_amount.unwrap_or(canon_amt);
        self.tracked
            .settle(account, request, hold, settle_amt, &committed.basis)
            .await
    }
    async fn release(&self, a: &AccountId, r: &RequestId, h: &HoldId) -> PgWOut<()> {
        self.check_lease()?;
        self.tracked.release(a, r, h).await
    }
    async fn held(&self, a: &AccountId, r: &RequestId) -> PgWOut<Money> {
        self.tracked.held(a, r).await
    }
    async fn spent(&self, k: &KeyId, c: Currency, s: UnixMillis) -> PgWOut<Money> {
        self.tracked.spent(k, c, s).await
    }
    async fn open_holds_created_before(&self, c: UnixMillis) -> PgWOut<Vec<PendingHold>> {
        self.tracked.open_holds_created_before(c).await
    }
}
/// 在 [`ChatServices`] 外层启用活跃冻结追踪、待补结持久化与后台任务排空的服务集合。
pub struct TrackedChatServices<L, P, R> {
    inner: ChatServices<L, P, R>,
    wallet: PersistingWallet,
    tasks: ActiveTasks,
}
impl<L, P, R> TrackedChatServices<L, P, R> {
    /// 返回后台任务追踪句柄，供优雅停机时调用 [`ActiveTasks::drain`] 或失锁时调用 [`ActiveTasks::abort_all`]。
    #[must_use]
    pub fn tasks(&self) -> ActiveTasks {
        self.tasks.clone()
    }
    /// 返回待落库结算上下文缓冲句柄，供后台周期补写与停机刷盘。
    #[must_use]
    pub fn pending(&self) -> PendingSettlements {
        self.wallet.pending()
    }
}
impl<L, P, R> fmt::Debug for TrackedChatServices<L, P, R> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("TrackedChatServices(..)")
    }
}
impl<L, P, R> Services for TrackedChatServices<L, P, R>
where
    L: RateLimiter<Error: fmt::Debug + Send> + Send + Sync + 'static,
    P: PriceSource + Send + Sync + 'static,
    R: Report + Send + Sync + 'static,
{
    type Keys = ChatKeys;
    type Limiter = L;
    type Adapter = OpenAiChat;
    type Upstream = HttpUpstream;
    type Prices = P;
    type Wallet = PersistingWallet;
    type Clock = SystemClock;
    type Spawn = ActiveTasks;
    type Ids = AtomicRequestIds;
    type Report = R;
    crate::chat::svc_ref!(self;
        keys -> Self::Keys : &self.inner.keys;
        limiter -> Self::Limiter : &self.inner.limiter;
        adapter -> Self::Adapter : &self.inner.adapter;
        upstream -> Self::Upstream : &self.inner.upstream;
        prices -> Self::Prices : &self.inner.prices;
        wallet -> Self::Wallet : &self.wallet;
        clock -> Self::Clock : &SystemClock;
        spawner -> Self::Spawn : &self.tasks;
        ids -> Self::Ids : &self.inner.ids;
        report -> Self::Report : &self.inner.report;
        config -> GatewayConfig : &self.inner.config;
    );
    fn channel_registered(&self, channel: &ChannelId) -> bool {
        self.inner.channel_registered(channel)
    }
    async fn list_routes(&self, model: &ModelId) -> Result<Vec<CandidateRoute>, String> {
        self.inner.list_routes(model).await
    }
    async fn customer_type(&self, account: &AccountId) -> Result<CustomerType, String> {
        self.inner.customer_type(account).await
    }
}
impl<L, P, R> Services for ChatServices<L, P, R>
where
    L: RateLimiter<Error: fmt::Debug + Send> + Send + Sync + 'static,
    P: PriceSource + Send + Sync + 'static,
    R: Report + Send + Sync + 'static,
{
    type Keys = ChatKeys;
    type Limiter = L;
    type Adapter = OpenAiChat;
    type Upstream = HttpUpstream;
    type Prices = P;
    type Wallet = PostgresWallet<SystemClock>;
    type Clock = SystemClock;
    type Spawn = TokioSpawn;
    type Ids = AtomicRequestIds;
    type Report = R;
    crate::chat::svc_ref!(self;
        keys -> Self::Keys : &self.keys;
        limiter -> Self::Limiter : &self.limiter;
        adapter -> Self::Adapter : &self.adapter;
        upstream -> Self::Upstream : &self.upstream;
        prices -> Self::Prices : &self.prices;
        wallet -> Self::Wallet : &self.wallet;
        clock -> Self::Clock : &SystemClock;
        spawner -> Self::Spawn : &TokioSpawn;
        ids -> Self::Ids : &self.ids;
        report -> Self::Report : &self.report;
        config -> GatewayConfig : &self.config;
    );
    fn channel_registered(&self, channel: &ChannelId) -> bool {
        self.upstream.has_channel(channel)
    }
    async fn list_routes(&self, model: &ModelId) -> Result<Vec<CandidateRoute>, String> {
        let Some(listings) = &self.listings else {
            return Err(String::from("listings not configured"));
        };
        let routes = listings
            .channels(model)
            .await
            .map_err(|error| format!("{error:?}"))?;
        Ok(routes
            .into_iter()
            .map(|route| CandidateRoute {
                channel: route.channel,
                upstream_model: route.upstream_model,
            })
            .collect())
    }
    async fn customer_type(&self, account: &AccountId) -> Result<CustomerType, String> {
        let Some(customer_types) = &self.customer_types else {
            return Err(String::from("customer_types not configured"));
        };
        customer_types
            .customer_type(account)
            .await
            .map_err(|error| format!("{error:?}"))
    }
}
macro_rules! svc_ref {
    ($s:ident; $($f:ident -> $t:ty : $e:expr;)*) => {
        $(fn $f(&$s) -> &$t { $e })*
    };
}
use svc_ref;
pub(crate) fn routes<C, S>(routes: Routes<C>, gateway: RelayGateway<S>) -> Router
where
    C: supply::ports::Catalog + Send + Sync + 'static,
    S: Services<Adapter = OpenAiChat>,
{
    Router::new()
        .route(CHAT_COMPLETIONS_PATH, post(completions::<C, S>))
        .with_state(Arc::new((routes, gateway)))
}
fn request_model(body: &[u8]) -> Option<ModelId> {
    let v: serde_json::Value = serde_json::from_slice(body).ok()?;
    let m = v.get("model")?.as_str()?;
    (!m.is_empty()).then(|| ModelId(m.to_owned()))
}
fn idempotency_header(headers: &HeaderMap) -> Result<Option<&str>, ()> {
    let mut it = headers.get_all(IDEM).iter();
    match (it.next(), it.next()) {
        (None, _) => Ok(None),
        (Some(v), None) => v.to_str().map(Some).map_err(|_| ()),
        (Some(_), Some(_)) => Err(()),
    }
}
async fn completions<C, S>(
    State(state): State<Arc<(Routes<C>, RelayGateway<S>)>>,
    headers: HeaderMap,
    body: Bytes,
) -> Response
where
    C: supply::ports::Catalog + Send + Sync + 'static,
    S: Services<Adapter = OpenAiChat>,
{
    let Some(key) = headers
        .get(AUTHORIZATION)
        .and_then(|v| admin::bearer(v.as_bytes()))
        .and_then(|t| std::str::from_utf8(t).ok())
    else {
        return err_resp(StatusCode::UNAUTHORIZED, "unauthenticated", None);
    };
    let Ok(idem) = idempotency_header(&headers) else {
        return err_resp(StatusCode::BAD_REQUEST, "invalid_idempotency_key", None);
    };
    let (routes, gateway) = &*state;
    if let Some(model) = request_model(&body) {
        let missing = match routes.resolve(&model).await {
            Ok(_) => false,
            Err(RouteError::UnknownModel) => true,
            Err(RouteError::Storage(_)) => {
                return err_resp(StatusCode::SERVICE_UNAVAILABLE, "catalog_unavailable", None);
            }
        };
        if missing {
            match gateway.services().keys().authenticate(key).await {
                Ok(None) => return err_resp(StatusCode::UNAUTHORIZED, "unauthenticated", None),
                Ok(Some(_)) => return err_resp(StatusCode::NOT_FOUND, "model_not_found", None),
                Err(_) => {}
            }
        }
    }
    let outcome =
        scope_active_hold(runtime::ports::Gateway::handle(gateway, key, idem, &body)).await;
    match outcome {
        Ok(reply) => reply_resp(reply),
        Err(error) => {
            let (s, c, p) = error_mapping(&error);
            err_resp(s, c, p)
        }
    }
}
fn reply_resp(reply: Reply<ReplyBody>) -> Response {
    let st = StatusCode::from_u16(reply.status).unwrap_or(StatusCode::BAD_GATEWAY);
    let body = Body::from_stream(futures_util::stream::unfold(
        reply.body,
        |mut b| async move {
            let chunk = router::ports::ByteStream::next_chunk(&mut b).await?;
            Some((chunk.map(Bytes::from), b))
        },
    ));
    if reply.streaming {
        let h = [
            (CONTENT_TYPE, "text/event-stream"),
            (CACHE_CONTROL, "no-cache"),
        ];
        (st, h, body).into_response()
    } else {
        (st, [(CONTENT_TYPE, "application/json")], body).into_response()
    }
}
const FALLBACK_ERR: &str = r#"{"error":{"message":"internal server error","type":"server_error","param":null,"code":"internal_error"}}"#;
#[derive(Serialize)]
struct ErrorEnvelope<'a> {
    error: ErrorBody<'a>,
}
#[derive(Serialize)]
struct ErrorBody<'a> {
    message: &'a str,
    #[serde(rename = "type")]
    kind: &'static str,
    param: Option<&'static str>,
    code: &'static str,
}
const fn error_type(status: StatusCode) -> &'static str {
    match status.as_u16() {
        401 => "authentication_error",
        402 => "insufficient_quota",
        429 => "rate_limit_error",
        400 | 404 | 409 => "invalid_request_error",
        _ => "server_error",
    }
}
fn error_message(code: &str, param: Option<&str>) -> Cow<'static, str> {
    if let Some(name) = param {
        return Cow::Owned(format!("parameter `{name}` is not supported"));
    }
    Cow::Borrowed(match code {
        "unauthenticated" => "authentication required",
        "unknown_key" => "unknown api key",
        "rate_limited" => "rate limit exceeded",
        "insufficient_balance" => "insufficient balance",
        "limit_exceeded" => "key limit exceeded",
        "duplicate_request" => "duplicate request",
        "currency_mismatch" => "account currency mismatch",
        "invalid_idempotency_key" => "invalid idempotency key",
        "model_not_found" => "model is not available",
        "invalid_request_body" => "request body is not a valid chat completions request",
        "unsupported_service_tier" => "only the default service tier is supported",
        "max_tokens_exceeds_model_limit" => "requested max output tokens exceed the model limit",
        "conflicting_max_tokens" => "max_completion_tokens and max_tokens must not both be set",
        "prices_unavailable" => "pricing service is unavailable",
        "price_error" => "request cannot be priced",
        "unsupported_currency" => "unsupported currency",
        "zero_price" => "model price is invalid",
        "billing_error" => "billing rejected the request",
        "identity_unavailable" => "identity service is unavailable",
        "storage_unavailable" => "backend service is unavailable",
        "upstream_error" => "upstream service error",
        "catalog_unavailable" => "model catalog is unavailable",
        _ => "internal server error",
    })
}
fn err_resp(status: StatusCode, code: &'static str, param: Option<&'static str>) -> Response {
    let message = error_message(code, param);
    let payload = ErrorEnvelope {
        error: ErrorBody {
            message: &message,
            kind: error_type(status),
            param,
            code,
        },
    };
    let body = serde_json::to_string(&payload).unwrap_or_else(|_| FALLBACK_ERR.to_owned());
    let mut resp = (status, [(CONTENT_TYPE, "application/json")], body).into_response();
    if status == StatusCode::UNAUTHORIZED {
        let v = HeaderValue::from_static("Bearer");
        resp.headers_mut().insert(WWW_AUTHENTICATE, v);
    }
    resp
}
const fn error_mapping<E>(
    error: &GatewayError<PrepareError, E>,
) -> (StatusCode, &'static str, Option<&'static str>) {
    use self::{GatewayError as G, PrepareError as P, Rejection as R, StatusCode as S};
    match error {
        G::Rejected(R::Unauthenticated) => (S::UNAUTHORIZED, "unauthenticated", None),
        G::Rejected(R::UnknownKey) => (S::UNAUTHORIZED, "unknown_key", None),
        G::Rejected(R::RateLimited) => (S::TOO_MANY_REQUESTS, "rate_limited", None),
        G::Rejected(R::InsufficientBalance) => (S::PAYMENT_REQUIRED, "insufficient_balance", None),
        G::Rejected(R::LimitExceeded) => (S::PAYMENT_REQUIRED, "limit_exceeded", None),
        G::Rejected(R::DuplicateRequest) => (S::CONFLICT, "duplicate_request", None),
        G::Rejected(R::CurrencyMismatch) => (S::BAD_REQUEST, "currency_mismatch", None),
        G::InvalidIdempotencyKey => (S::BAD_REQUEST, "invalid_idempotency_key", None),
        G::Prepare(err @ P::ModelNotFound) => (S::NOT_FOUND, err.code(), None),
        G::Prepare(err @ P::UnsupportedParameter(p)) => (S::BAD_REQUEST, err.code(), Some(*p)),
        G::Prepare(
            err @ (P::InvalidBody
            | P::UnsupportedServiceTier
            | P::MaxTokensExceedsModelLimit
            | P::ConflictingMaxTokens),
        ) => (S::BAD_REQUEST, err.code(), None),
        G::PricesUnavailable => (S::SERVICE_UNAVAILABLE, "prices_unavailable", None),
        G::Price(_) => (S::BAD_REQUEST, "price_error", None),
        G::UnsupportedCurrency => (S::BAD_REQUEST, "unsupported_currency", None),
        G::ZeroPrice => (S::INTERNAL_SERVER_ERROR, "zero_price", None),
        G::Billing(_) => (S::INTERNAL_SERVER_ERROR, "billing_error", None),
        G::Identity => (S::SERVICE_UNAVAILABLE, "identity_unavailable", None),
        G::Storage => (S::SERVICE_UNAVAILABLE, "storage_unavailable", None),
        G::Upstream => (S::BAD_GATEWAY, "upstream_error", None),
        G::Internal => (S::INTERNAL_SERVER_ERROR, "internal_error", None),
    }
}
#[cfg(test)]
mod tests {
    use std::io::Write;
    use std::sync::{Arc, Mutex, PoisonError};
    use std::time::{Duration, Instant};

    use ::billing::errors::BillingRejection as B;
    use ::billing::model::{
        HoldId, ModelUsage, PricingBasis, SellingPriceVersionId, TokenPrices, TokenUsage,
    };
    use ::billing::ports::{Pricing, Quoted, Wallet};
    use ::identity::{model::RequestsPerMinute, ports::RateLimiter};
    use axum::http::header::{CONTENT_TYPE, WWW_AUTHENTICATE};
    use axum::http::{HeaderMap, HeaderValue, StatusCode};
    use kernel::model::{
        AccountId, ChannelId, Currency, CustomerType, KeyId, ModelId, Money, RequestId, UnixMillis,
    };
    use relay_gateway::{
        ChannelFailed, Fault, GatewayError as G, MeterFailed, PriceSource, Report, RequestIds,
        Shortfall, Spawn,
    };
    use relay_openai::PrepareError as P;
    use runtime::errors::Rejection as R;
    use runtime::events::{HoldExpiredReleased, SettlementCapped, Stage, UsageUnreadable};

    use crate::billing::ActiveHolds;

    use super::{
        err_resp, error_mapping, error_type, idempotency_header, push_bounded, request_model,
        scope_active_hold, take_pending_hold_guard,
    };
    use super::{
        ActiveTasks, AtomicRequestIds, JsonReport, NoLimitReport, StaticPrices, StderrReport,
        TokioSpawn, TrackedWallet,
    };

    const AUTH: &str = "authentication_error";
    const QUOTA: &str = "insufficient_quota";
    const RATE: &str = "rate_limit_error";
    const INV: &str = "invalid_request_error";
    const SRV: &str = "server_error";
    const MSGS: [&str; 23] = [
        "authentication required",
        "unknown api key",
        "rate limit exceeded",
        "insufficient balance",
        "key limit exceeded",
        "duplicate request",
        "account currency mismatch",
        "invalid idempotency key",
        "model is not available",
        "request body is not a valid chat completions request",
        "only the default service tier is supported",
        "parameter `audio` is not supported",
        "requested max output tokens exceed the model limit",
        "max_completion_tokens and max_tokens must not both be set",
        "pricing service is unavailable",
        "request cannot be priced",
        "unsupported currency",
        "model price is invalid",
        "billing rejected the request",
        "identity service is unavailable",
        "backend service is unavailable",
        "upstream service error",
        "internal server error",
    ];
    const fn expected(err: &G<P, &str>) -> (usize, u16, &'static str, &'static str) {
        match err {
            G::Rejected(R::Unauthenticated) => (0, 401, AUTH, "unauthenticated"),
            G::Rejected(R::UnknownKey) => (1, 401, AUTH, "unknown_key"),
            G::Rejected(R::RateLimited) => (2, 429, RATE, "rate_limited"),
            G::Rejected(R::InsufficientBalance) => (3, 402, QUOTA, "insufficient_balance"),
            G::Rejected(R::LimitExceeded) => (4, 402, QUOTA, "limit_exceeded"),
            G::Rejected(R::DuplicateRequest) => (5, 409, INV, "duplicate_request"),
            G::Rejected(R::CurrencyMismatch) => (6, 400, INV, "currency_mismatch"),
            G::InvalidIdempotencyKey => (7, 400, INV, "invalid_idempotency_key"),
            G::Prepare(P::ModelNotFound) => (8, 404, INV, "model_not_found"),
            G::Prepare(P::InvalidBody) => (9, 400, INV, "invalid_request_body"),
            G::Prepare(P::UnsupportedServiceTier) => (10, 400, INV, "unsupported_service_tier"),
            G::Prepare(P::UnsupportedParameter(_)) => (11, 400, INV, "unsupported_parameter"),
            G::Prepare(P::MaxTokensExceedsModelLimit) => {
                (12, 400, INV, "max_tokens_exceeds_model_limit")
            }
            G::Prepare(P::ConflictingMaxTokens) => (13, 400, INV, "conflicting_max_tokens"),
            G::PricesUnavailable => (14, 503, SRV, "prices_unavailable"),
            G::Price(_) => (15, 400, INV, "price_error"),
            G::UnsupportedCurrency => (16, 400, INV, "unsupported_currency"),
            G::ZeroPrice => (17, 500, SRV, "zero_price"),
            G::Billing(_) => (18, 500, SRV, "billing_error"),
            G::Identity => (19, 503, SRV, "identity_unavailable"),
            G::Storage => (20, 503, SRV, "storage_unavailable"),
            G::Upstream => (21, 502, SRV, "upstream_error"),
            G::Internal => (22, 500, SRV, "internal_error"),
        }
    }
    async fn check_resp(
        got: (StatusCode, &'static str, Option<&'static str>),
        status: u16,
        kind: &str,
        code: &str,
        param: Option<&str>,
        msg: &str,
    ) -> Result<(), Box<dyn std::error::Error>> {
        assert_eq!((got.0.as_u16(), got.1, got.2), (status, code, param));
        let resp = err_resp(got.0, got.1, got.2);
        assert_eq!(resp.status().as_u16(), status);
        let ct = Some(&HeaderValue::from_static("application/json"));
        assert_eq!(resp.headers().get(CONTENT_TYPE), ct);
        let bearer = HeaderValue::from_static("Bearer");
        assert_eq!(
            resp.headers().get(WWW_AUTHENTICATE),
            (status == 401).then_some(&bearer)
        );
        let bytes = axum::body::to_bytes(resp.into_body(), 4096).await?;
        let raw = std::str::from_utf8(&bytes)?;
        let (mj, pj) = (serde_json::to_string(msg)?, serde_json::to_string(&param)?);
        let exp = format!(
            "{{\"error\":{{\"message\":{mj},\"type\":\"{kind}\",\"param\":{pj},\"code\":\"{code}\"}}}}"
        );
        assert_eq!(raw, exp);
        let parsed: serde_json::Value = serde_json::from_slice(&bytes)?;
        let want =
            serde_json::json!({"error":{"message":msg,"type":kind,"param":param,"code":code}});
        assert_eq!(parsed, want);
        let leaks = ["sk-secret", "Authorization", "HoldMismatch", "rejected:"];
        assert!(leaks.iter().all(|s| !raw.contains(s)), "leaked: {raw}");
        Ok(())
    }
    #[tokio::test]
    async fn maps_all_errors_to_openai_bodies() -> Result<(), Box<dyn std::error::Error>> {
        let table: [G<P, &str>; 23] = [
            R::Unauthenticated.into(),
            R::UnknownKey.into(),
            R::RateLimited.into(),
            R::InsufficientBalance.into(),
            R::LimitExceeded.into(),
            R::DuplicateRequest.into(),
            R::CurrencyMismatch.into(),
            G::InvalidIdempotencyKey,
            G::Prepare(P::ModelNotFound),
            G::Prepare(P::InvalidBody),
            G::Prepare(P::UnsupportedServiceTier),
            G::Prepare(P::UnsupportedParameter("audio")),
            G::Prepare(P::MaxTokensExceedsModelLimit),
            G::Prepare(P::ConflictingMaxTokens),
            G::PricesUnavailable,
            G::Price("sk-secret-price"),
            G::UnsupportedCurrency,
            G::ZeroPrice,
            G::Billing(B::HoldMismatch),
            G::Identity,
            G::Storage,
            G::Upstream,
            G::Internal,
        ];
        let mut seen = [false; 23];
        for err in &table {
            let (idx, st, kind, code) = expected(err);
            assert!(!seen[idx], "duplicate variant index {idx}");
            seen[idx] = true;
            let got = error_mapping(err);
            if let G::Prepare(prep) = err {
                assert_eq!(got.1, prep.code());
            }
            let param = (code == "unsupported_parameter").then_some("audio");
            check_resp(got, st, kind, code, param, MSGS[idx]).await?;
        }
        assert_eq!(seen, [true; 23]);
        assert_eq!(error_type(StatusCode::GATEWAY_TIMEOUT), SRV);
        let cat = (StatusCode::SERVICE_UNAVAILABLE, "catalog_unavailable", None);
        check_resp(
            cat,
            503,
            SRV,
            "catalog_unavailable",
            None,
            "model catalog is unavailable",
        )
        .await?;
        let bad = P::UnsupportedParameter("bad\"param");
        let got = error_mapping::<()>(&G::Prepare(bad));
        let bmsg = "parameter `bad\"param` is not supported";
        check_resp(got, 400, INV, bad.code(), Some("bad\"param"), bmsg).await?;
        Ok(())
    }
    #[test]
    fn maps_errors_headers_and_models() -> Result<(), toml::de::Error> {
        let ok = br#"{"model":"gpt-4o","messages":[]}"#;
        assert_eq!(request_model(ok), Some(ModelId("gpt-4o".into())));
        for bad in [br#"{"model":""}"#.as_slice(), b"{}", b"{"] {
            assert_eq!(request_model(bad), None);
        }
        let mut h = HeaderMap::new();
        assert_eq!(idempotency_header(&h), Ok(None));
        h.append("idempotency-key", HeaderValue::from_static("k1"));
        assert_eq!(idempotency_header(&h), Ok(Some("k1")));
        h.append("idempotency-key", HeaderValue::from_static("k2"));
        assert_eq!(idempotency_header(&h), Err(()));
        let ids = AtomicRequestIds::default();
        assert_ne!(ids.next_id(), ids.next_id());
        let raw = "id='m'\nmax_output_tokens=8\ninput_minor=2\ncached_minor=1\noutput_minor=10";
        let p = StaticPrices::new(&[toml::from_str(raw)?]);
        let mk = |s: &str, input_tokens, cached_input_tokens, output_tokens| ModelUsage {
            model: ModelId(s.into()),
            tokens: TokenUsage {
                input_tokens,
                cached_input_tokens,
                output_tokens,
            },
        };
        let got = p
            .price(&mk("m", 10, 3, 7))
            .map(|v| (v.currency, v.minor_units));
        assert_eq!(got, Ok((Currency::Usd, 93)));
        assert!(p.price(&mk("x", 1, 0, 0)).is_err());
        assert!(p.price(&mk("m", u64::MAX, 0, 0)).is_err());
        let no_cache_raw =
            "id='nc'\nmax_output_tokens=8\ninput_minor=5\ncached_minor=0\noutput_minor=10";
        let nc = StaticPrices::new(&[toml::from_str(no_cache_raw)?]);
        assert_eq!(
            nc.price(&mk("nc", 3, 2, 4)).map(|v| v.minor_units),
            Ok(3 * 5 + 2 * 5 + 4 * 10)
        );
        Ok(())
    }
    #[tokio::test]
    async fn tokio_spawn_sleeps() {
        let start = Instant::now();
        TokioSpawn.sleep(Duration::from_millis(20)).await;
        assert!(start.elapsed() >= Duration::from_millis(10));
        let (k, rpm, t) = (KeyId("k".into()), RequestsPerMinute(1), UnixMillis(0));
        assert_eq!(
            NoLimitReport.admit(&k, rpm, t).await,
            Ok(::identity::model::Admission::Allowed)
        );
        let raw = "id='m'\nmax_output_tokens=8\ninput_minor=2\ncached_minor=1\noutput_minor=10";
        let cfg: crate::ModelConfig = toml::from_str(raw).unwrap();
        let src = StaticPrices::new(&[cfg]);
        let ch = ChannelId("ch-1".into());
        let model = ModelId("m".into());
        let snap = src.snapshot(&ch, &model, UnixMillis(42)).await.unwrap();
        assert_eq!(snap.version().channel, ch);
        assert_eq!(snap.version().model, model);
        assert_eq!(snap.version().effective_at, UnixMillis(42));
        assert_eq!(snap.version().selling.input.minor_units, 2);
        assert_eq!(snap.version().selling.cached_input.minor_units, 1);
        assert_eq!(snap.version().selling.output.minor_units, 10);
        let usage = ModelUsage {
            model,
            tokens: TokenUsage {
                input_tokens: 10,
                cached_input_tokens: 3,
                output_tokens: 7,
            },
        };
        assert_eq!(snap.price(&usage).unwrap().minor_units, 93);
        let missing = src
            .snapshot(&ch, &ModelId("other".into()), UnixMillis(42))
            .await
            .unwrap();
        assert_eq!(missing.version().selling.input.minor_units, 0);
        assert!(missing.price(&usage).is_ok());
    }
    #[tokio::test]
    async fn tracked_wallet_transfers_active_guard_and_clears_on_panic_or_cancel() {
        use ::billing::ports::Funding;
        use billing_memory::{ManualClock, MemoryWallet};
        let raw = Arc::new(MemoryWallet::new(ManualClock::new(UnixMillis(10))));
        let active = ActiveHolds::default();
        let tw = TrackedWallet::new(Arc::clone(&raw), active.clone());
        assert_eq!(format!("{:?}", tw.clone()), "TrackedWallet(..)");
        let (acct, key) = (AccountId("a".into()), KeyId("k".into()));
        let usd = |minor_units| Money {
            currency: Currency::Usd,
            minor_units,
        };
        raw.open_account(&acct, Currency::Usd).await.unwrap();
        let cid = kernel::model::CreditId("c1".into());
        raw.credit(&acct, &cid, usd(200)).await.unwrap();
        let bal = tw.balance(&acct, Currency::Usd).await.unwrap().minor_units;
        assert_eq!(bal, 200);
        let req = |s: &str| RequestId(s.into());
        let (rf, run, rdrop, rpan, rabt) = (req("f"), req("u"), req("d"), req("p"), req("a"));
        assert!(tw.hold(&acct, &rf, &key, None, usd(500)).await.is_err());
        assert!(!active.contains(&acct, &rf));
        let hu = tw.hold(&acct, &run, &key, None, usd(10)).await.unwrap();
        assert!(!active.contains(&acct, &run));
        assert!(tw.release(&acct, &run, &hu).await.is_ok());
        scope_active_hold(async {
            let _ = tw.hold(&acct, &rdrop, &key, None, usd(20)).await.unwrap();
            assert!(active.contains(&acct, &rdrop));
        })
        .await;
        assert!(!active.contains(&acct, &rdrop));
        let (tx_p, rx_p) = tokio::sync::oneshot::channel::<()>();
        scope_active_hold(async {
            let _ = tw.hold(&acct, &rpan, &key, None, usd(30)).await.unwrap();
            assert!(active.contains(&acct, &rpan));
            TokioSpawn.spawn(async move {
                let _ = rx_p.await;
                panic!("simulated task panic after hold");
            });
        })
        .await;
        assert!(active.contains(&acct, &rpan));
        let _ = tx_p.send(());
        wait_inactive(&active, &acct, &rpan).await;
        let abort_task = scope_active_hold(async {
            let h = tw.hold(&acct, &rabt, &key, None, usd(40)).await.unwrap();
            assert_eq!(tw.held(&acct, &rabt).await.unwrap(), usd(40));
            let spent = tw.spent(&key, Currency::Usd, UnixMillis(0)).await;
            let open = tw.open_holds_created_before(UnixMillis(100)).await;
            assert_eq!((spent.unwrap(), open.unwrap().len()), (usd(90), 3));
            let guard = take_pending_hold_guard();
            assert!(guard.is_some());
            let task = tokio::spawn(async move {
                let _guard = guard;
                std::future::pending::<()>().await;
            });
            let tp = TokenPrices {
                input: usd(1),
                cached_input: usd(1),
                output: usd(1),
            };
            let basis = PricingBasis {
                channel: ChannelId("ch".into()),
                model: ModelId("m".into()),
                price: SellingPriceVersionId("p".into()),
                cost: tp,
                selling: tp,
                customer: CustomerType::Stable,
                at: UnixMillis(10),
            };
            assert!(tw.settle(&acct, &rabt, &h, usd(20), &basis).await.is_ok());
            task.abort_handle()
        })
        .await;
        assert!(active.contains(&acct, &rabt));
        abort_task.abort();
        wait_inactive(&active, &acct, &rabt).await;
    }
    async fn wait_inactive(active: &ActiveHolds, acct: &AccountId, req: &RequestId) {
        for _ in 0..50 {
            if !active.contains(acct, req) {
                return;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        panic!("hold stayed active");
    }
    #[derive(Default, Clone)]
    struct SharedBuf(Arc<Mutex<Vec<u8>>>);
    impl Write for SharedBuf {
        fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
            let mut dst = self.0.lock().unwrap_or_else(PoisonError::into_inner);
            dst.extend_from_slice(buf);
            Ok(buf.len())
        }
        fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }
    #[test]
    fn json_report_emits_all_events() {
        let buf = SharedBuf::default();
        let rep = JsonReport::with_writer(buf.clone());
        assert_eq!(format!("{:?}", rep.clone()), "JsonReport(..)");
        assert_eq!(format!("{:?}", StderrReport::stderr()), "JsonReport(..)");
        let (acct, key, req) = (
            AccountId("a".into()),
            KeyId("k".into()),
            RequestId("r".into()),
        );
        let held = Money {
            currency: Currency::Usd,
            minor_units: 10,
        };
        let (t1, t2, t3) = (UnixMillis(1), UnixMillis(2), UnixMillis(3));
        rep.usage_unreadable(&UsageUnreadable {
            request: req.clone(),
            account: acct.clone(),
            key: key.clone(),
            held,
            at: t1,
        });
        rep.usage_unreadable_ratio(&relay_gateway::UsageUnreadableRatio {
            decided: 10,
            unreadable: 2,
            window: 60_000,
            ratio_num: 1,
            ratio_den: 10,
            at: t2,
        });
        let cap = SettlementCapped {
            request: req.clone(),
            account: acct.clone(),
            key: key.clone(),
            held,
            actual: runtime::events::ActualCost::Overflow,
            at: t3,
        };
        rep.settlement_capped(&cap, Shortfall::Overflow);
        rep.meter_failed(&MeterFailed {
            request: req.clone(),
            account: acct.clone(),
            key: key.clone(),
            held,
            at: UnixMillis(4),
        });
        rep.channel_failed(&ChannelFailed {
            request: req.clone(),
            channel: ChannelId("ch".into()),
            failure: runtime::events::ChannelFailure::ConnectFailed,
            at: UnixMillis(5),
        });
        rep.fault(&Fault {
            stage: Stage::Settle,
            request: Some(req.clone()),
            account: Some(acct.clone()),
            attempts: 1,
            detail: String::from("d"),
        });
        rep.hold_expired_released(&HoldExpiredReleased {
            request: req,
            account: acct,
            key,
            hold: HoldId("h-1".into()),
            held,
            created_at: t1,
            released_at: UnixMillis(9),
        });
        let raw_bytes = buf.0.lock().unwrap_or_else(PoisonError::into_inner).clone();
        let raw = String::from_utf8(raw_bytes).unwrap();
        let got: Vec<String> = raw
            .lines()
            .map(|l| {
                let v: serde_json::Value = serde_json::from_str(l).unwrap();
                v["event"].as_str().unwrap().to_owned()
            })
            .collect();
        let want = [
            "usage_unreadable",
            "usage_unreadable_ratio",
            "settlement_capped",
            "meter_failed",
            "channel_failed",
            "fault",
            "hold_expired_released",
        ];
        assert_eq!(got, want);
    }
    #[tokio::test]
    async fn active_tasks_drain_waits_for_spawned_work() {
        use ::billing::ports::Funding;
        use billing_memory::{ManualClock, MemoryWallet};
        use std::collections::VecDeque;
        use std::sync::atomic::{AtomicBool, Ordering};
        let mut hist = VecDeque::new();
        for n in [1_u8, 2, 3] {
            push_bounded(&mut hist, n, 2);
        }
        assert_eq!(hist.into_iter().collect::<Vec<_>>(), vec![2, 3]);
        let tasks = ActiveTasks::default();
        assert_eq!(format!("{tasks:?}"), "ActiveTasks(..)");
        tasks.drain().await;
        let done = Arc::new(AtomicBool::new(false));
        let (flag, sleep_ref) = (Arc::clone(&done), tasks.clone());
        tasks.spawn(async move {
            sleep_ref.sleep(Duration::from_millis(15)).await;
            flag.store(true, Ordering::SeqCst);
        });
        tasks.drain().await;
        assert!(done.load(Ordering::SeqCst));
        let raw = Arc::new(MemoryWallet::new(ManualClock::new(UnixMillis(10))));
        let active = ActiveHolds::default();
        let tw = TrackedWallet::new(Arc::clone(&raw), active.clone());
        let (acct, key) = (AccountId("a".into()), KeyId("k".into()));
        let usd = |minor_units| Money {
            currency: Currency::Usd,
            minor_units,
        };
        raw.open_account(&acct, Currency::Usd).await.unwrap();
        let c1 = kernel::model::CreditId("c-at".into());
        raw.credit(&acct, &c1, usd(20)).await.unwrap();
        let (r_ab, r_cl) = (RequestId("r-ab".into()), RequestId("r-cl".into()));
        let blocker = tasks.clone();
        scope_active_hold(async {
            let _ = tw.hold(&acct, &r_ab, &key, None, usd(10)).await.unwrap();
            assert!(active.contains(&acct, &r_ab));
            tasks.spawn(async move {
                blocker.sleep(Duration::from_secs(60)).await;
            });
        })
        .await;
        assert!(active.contains(&acct, &r_ab));
        tasks.abort_all();
        tasks.drain().await;
        assert!(!active.contains(&acct, &r_ab));
        let late = Arc::new(AtomicBool::new(false));
        let late_flag = Arc::clone(&late);
        scope_active_hold(async {
            let _ = tw.hold(&acct, &r_cl, &key, None, usd(10)).await.unwrap();
            assert!(active.contains(&acct, &r_cl));
            tasks.spawn(async move {
                late_flag.store(true, Ordering::SeqCst);
            });
            assert!(!active.contains(&acct, &r_cl));
        })
        .await;
        tasks.drain().await;
        assert!(!late.load(Ordering::SeqCst));
        assert!(!active.contains(&acct, &r_cl));
    }
}
