//! `OpenAI` `POST /v1/chat/completions` 与 `GET /v1/models` 路由装配：按 [`Routes`] 查真实目录，再交给 [`RelayGateway`]、[`OpenAiChat`] 与 [`HttpUpstream`] 转发与结算。

mod capacity;
pub(crate) use capacity::completed_trace;
#[cfg(test)]
pub(crate) use capacity::with_completed_dispatch;
#[cfg(test)]
mod capacity_tests;
use channel_registry::capacity::Control;
use std::borrow::Cow;
use std::future::{ready, Future};
use std::io::{self, Write};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Mutex, PoisonError};
use std::{
    convert::Infallible, fmt, num::NonZeroU32, num::NonZeroUsize, sync::Arc, time::Duration,
};

use ::billing::errors::{BillingRejection, WalletError};
use ::billing::model::{
    DiscountVersionId, HoldId, ModelUsage, OfficialPriceVersionId, SellingPriceVersion,
    SellingPriceVersionId, TokenPrices,
};
use ::billing::ports::{Pricing, Quoted, Wallet};
use ::identity::model::{Admission, KeyLimit, Principal, RequestsPerMinute};
use ::identity::ports::{ApiKeys, CustomerTypes, RateLimiter};
use axum::body::{Body, Bytes};
use axum::http::header::{AUTHORIZATION, CACHE_CONTROL, CONTENT_TYPE, WWW_AUTHENTICATE};
use axum::http::{HeaderMap, HeaderValue, StatusCode};
use axum::response::{IntoResponse, Response};
use axum::{
    extract::State,
    routing::{get, post},
    Router,
};
use billing_postgres::PostgresWallet;
use identity_postgres::PostgresKeys;
use kernel::model::{
    AccountId, ChannelId, Currency, CustomerType, KeyId, ModelId, Money, RequestId, UnixMillis,
};
use relay_gateway::{
    CandidateRoute, ChannelFailed, ChannelFailure, Fault, GatewayConfig, GatewayError, MeterFailed,
    PriceSource, RelayGateway,
};
use relay_gateway::{ReplyBody, Report, RequestIds, Services, Shortfall, Spawn};
use relay_http::HttpUpstream;
use relay_openai::{OpenAiChat, PrepareError};
use runtime::events::{HoldExpiredReleased, SettlementCapped, Stage, UsageUnreadable};
use runtime::{errors::Rejection, model::Reply};
use serde::Serialize;
use serde_json::json;
use supply::errors::{CatalogError, CatalogRejection};
use supply::ports::Listings;
use supply_postgres::PostgresCatalog;

use crate::billing::{
    scope_active_hold, take_pending_hold_guard, ActiveGuard, ActiveHolds, ActiveWallet,
    PersistingWallet, SystemClock,
};
use crate::catalog::{RouteError, Routes};
use crate::{
    admin,
    identity::{KeyLimits, KeyService},
    ModelConfig,
};

/// `OpenAI` chat completions 接口路径。
pub const CHAT_COMPLETIONS_PATH: &str = "/v1/chat/completions";
/// `OpenAI` 模型列表接口路径。
pub const MODELS_PATH: &str = "/v1/models";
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
tokio::task_local! {
    static CURRENT_MODEL: String;
}
tokio::task_local! {
    static RESPONSE_START: std::cell::OnceCell<std::time::Instant>;
}
tokio::task_local! {
    static CURRENT_ATTEMPT: std::cell::RefCell<Option<(String,String)>>;
}

fn current_attempt() -> Option<(String, String)> {
    CURRENT_ATTEMPT
        .try_with(|slot| slot.borrow().clone())
        .ok()
        .flatten()
}

fn owned_trace(account: &str) -> Option<String> {
    current_attempt()
        .filter(|(owner, _)| owner == account)
        .map(|(_, trace)| trace)
}

fn alert_problem(saved: Option<bool>) -> Option<&'static str> {
    match saved {
        None => Some("reason=local_metering_trace_missing"),
        Some(false) => Some("reason=local_metering_alert_failed"),
        Some(true) => None,
    }
}

#[tokio::test]
async fn attempt_context_restores_the_enclosing_dispatch() {
    assert_eq!(
        alert_problem(None),
        Some("reason=local_metering_trace_missing")
    );
    assert_eq!(
        alert_problem(Some(false)),
        Some("reason=local_metering_alert_failed")
    );
    assert_eq!(alert_problem(Some(true)), None);
    assert_eq!(current_attempt(), None);
    let item = ("account".to_owned(), "trace".to_owned());
    CURRENT_ATTEMPT
        .scope(std::cell::RefCell::new(Some(item.clone())), async {
            assert_eq!(current_attempt(), Some(item.clone()));
            assert_eq!(owned_trace("account").as_deref(), Some("trace"));
            assert_eq!(owned_trace("other"), None);
            CURRENT_ATTEMPT
                .scope(std::cell::RefCell::new(None), async {
                    assert_eq!(current_attempt(), None);
                })
                .await;
            assert_eq!(current_attempt(), Some(item));
        })
        .await;
    assert_eq!(current_attempt(), None);
}
/// 将网关事件与故障按行写入结构化 `JSON` 日志的 [`Report`] 实现，默认写往标准错误，不含密钥或令牌。
pub struct JsonReport(Mutex<Box<dyn Write + Send>>);
impl fmt::Debug for JsonReport {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("JsonReport(..)")
    }
}
impl JsonReport {
    /// 构造写往标准错误流的结构化日志上报器。
    #[must_use]
    pub fn stderr() -> Self {
        Self::new(io::stderr())
    }
    /// 构造写往指定输出流的结构化日志上报器。
    #[must_use]
    pub fn new<W: Write + Send + 'static>(writer: W) -> Self {
        Self(Mutex::new(Box::new(writer)))
    }
    fn emit(&self, rec: &serde_json::Value) {
        let mut out = self.0.lock().unwrap_or_else(PoisonError::into_inner);
        let _ = writeln!(out, "{rec}");
        let _ = out.flush();
    }
}
const fn failure_reason(failure: ChannelFailure) -> &'static str {
    match failure {
        ChannelFailure::ConnectFailed => "connect_failed",
        ChannelFailure::TimedOut => "timed_out",
        ChannelFailure::ServerError => "server_error",
        ChannelFailure::RateLimited => "rate_limited",
    }
}
fn fault_fields(detail: &str) -> (&str, Option<&str>, Option<&str>) {
    let d = detail.trim_matches('"');
    if let Some(rest) = d.strip_prefix("reason=") {
        let mut parts = rest.split_whitespace();
        let (reason, mut ch, mut m) = (parts.next().unwrap_or("fault"), None, None);
        for tok in parts {
            ch = ch.or_else(|| tok.strip_prefix("channel="));
            m = m.or_else(|| tok.strip_prefix("model="));
        }
        return (reason, ch, m);
    }
    let kind = [
        ("Time", "timed_out"),
        ("Connect", "connect_failed"),
        ("ResponseHead", "response_head_failed"),
        ("Storage", "storage_error"),
    ]
    .into_iter()
    .find_map(|(pat, k)| d.contains(pat).then_some(k))
    .unwrap_or("internal_fault");
    (kind, None, None)
}
impl Report for JsonReport {
    fn usage_unreadable(&self, e: &UsageUnreadable) {
        self.emit(&json!({"event":"gateway_usage_unreadable","request":e.request.0,"account":e.account.0,"held_minor":e.held.minor_units,"at":e.at.0}));
    }
    fn usage_unreadable_ratio(&self, e: &relay_gateway::UsageUnreadableRatio) {
        self.emit(&json!({"event":"gateway_usage_unreadable_ratio","decided":e.decided,"unreadable":e.unreadable,"window":e.window,"ratio_num":e.ratio_num,"ratio_den":e.ratio_den,"at":e.at.0}));
    }
    fn settlement_capped(&self, e: &SettlementCapped, sf: Shortfall) {
        self.emit(&json!({"event":"gateway_settlement_capped","request":e.request.0,"account":e.account.0,"held_minor":e.held.minor_units,"shortfall":format!("{sf:?}"),"at":e.at.0}));
    }
    fn meter_failed(&self, e: &MeterFailed) {
        self.emit(&json!({"event":"gateway_meter_failed","request":e.request.0,"account":e.account.0,"held_minor":e.held.minor_units,"at":e.at.0}));
    }
    fn channel_failed(&self, e: &ChannelFailed) {
        let model = CURRENT_MODEL.try_with(Clone::clone).ok();
        let reason = failure_reason(e.failure);
        let mut event = json!({"event":"gateway_channel_failed","request":e.request.0,"channel":e.channel.0,"model":model,"reason":reason,"error_kind":reason,"at":e.at.0});
        if let Some((account, trace)) = current_attempt() {
            event["account"] = json!(account);
            event["trace"] = json!(trace);
        }
        self.emit(&event);
    }
    fn fault(&self, f: &Fault) {
        let (kind, ch, parsed) = fault_fields(&f.detail);
        let scoped = CURRENT_MODEL.try_with(Clone::clone).ok();
        let model = parsed.or(scoped.as_deref());
        let stage = format!("{:?}", f.stage).to_ascii_lowercase();
        let req = f.request.as_ref().map(|r| r.0.as_str());
        let acc = f.account.as_ref().map(|a| a.0.as_str());
        self.emit(&json!({"event":"gateway_fault","stage":stage,"error_kind":kind,"reason":kind,"channel":ch,"model":model,"request":req,"account":acc,"attempts":f.attempts}));
    }
    fn hold_expired_released(&self, e: &HoldExpiredReleased) {
        self.emit(&json!({"event":"gateway_hold_expired_released","hold":e.hold.0,"request":e.request.0,"account":e.account.0,"key":e.key.0,"held_minor":e.held.minor_units,"created_at":e.created_at.0,"released_at":e.released_at.0}));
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
        Ok(Money::new(Currency::Usd, minor_units))
    }
}
/// 单词元静态价格转换为每百万词元报价，计量与持久化恢复使用相同单位。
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
        let scaled = |minor: u64| {
            minor
                .checked_mul(1_000_000)
                .filter(|v| i64::try_from(*v).is_ok())
                .map(|minor_units| Money::new(Currency::Usd, minor_units))
        };
        let convert = |r: &ModelConfig| {
            Some(TokenPrices::new(
                scaled(r.input_minor)?,
                scaled(r.cached_minor)?,
                scaled(r.output_minor)?,
            ))
        };
        let zero = Money::new(Currency::Usd, 0);
        let prices = match rate.map(convert) {
            Some(Some(prices)) if prices.cached_input.minor_units > prices.input.minor_units => {
                return ready(Err("static cached rate exceeds input rate"));
            }
            Some(Some(prices)) => prices,
            Some(None) => return ready(Err("static rate out of range")),
            None => TokenPrices::new(zero, zero, zero),
        };
        let version = SellingPriceVersion::new(
            (
                SellingPriceVersionId::new(String::from("static")),
                channel.clone(),
                model.clone(),
            ),
            (prices, prices),
            at,
            (
                OfficialPriceVersionId::new(String::from("static")),
                DiscountVersionId::new(String::from("static")),
            ),
        );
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
        let model = CURRENT_MODEL.try_with(Clone::clone).ok();
        let hold = take_pending_hold_guard();
        drop(tokio::spawn(async move {
            let _hold = hold;
            match model {
                Some(model) => CURRENT_MODEL.scope(model, task).await,
                None => task.await,
            }
        }));
    }
    fn sleep(&self, duration: Duration) -> impl Future<Output = ()> + Send {
        tokio::time::sleep(duration)
    }
}

/// 跟踪网关后台任务，在停机时关闭准入并排空或中止。
#[derive(Debug, Clone, Default)]
pub struct ActiveTasks(Arc<Mutex<TaskState>>);
#[derive(Debug, Default)]
struct TaskState {
    closed: bool,
    admitting: usize,
    keys: std::collections::HashSet<(AccountId, RequestId)>,
    tasks: Vec<tokio::task::JoinHandle<()>>,
}
pub(crate) struct HoldPermit(
    ActiveTasks,
    Box<(AccountId, RequestId)>,
    bool,
    pub(crate) Option<Box<crate::billing::Probe>>,
);
impl Drop for HoldPermit {
    fn drop(&mut self) {
        if let Some(probe) = self.3.take() {
            if let Ok(handle) = tokio::runtime::Handle::try_current() {
                let tasks = self.0.clone();
                let key = self.1.clone();
                drop(handle.spawn(async move {
                    while probe.resolve(&key.0, &key.1).await.is_err() {
                        tokio::time::sleep(Duration::from_secs(1)).await;
                    }
                    tasks.transfer_done(&key, true);
                }));
            }
            return;
        }
        self.0.transfer_done(&self.1, self.2);
    }
}
impl ActiveTasks {
    fn transfer_done(&self, key: &(AccountId, RequestId), admitting: bool) {
        let mut state = self.0.lock().unwrap_or_else(PoisonError::into_inner);
        if state.keys.remove(key) && admitting {
            state.admitting -= 1;
        }
    }

    /// 关闭准入，已登记的冻结必须交接或补偿。
    pub fn close(&self) {
        self.0.lock().unwrap_or_else(PoisonError::into_inner).closed = true;
    }
    /// 读取仍在运行和仍在申请冻结的任务数。
    #[must_use]
    pub fn counts(&self) -> (usize, usize) {
        let state = self.0.lock().unwrap_or_else(PoisonError::into_inner);
        let running = state
            .tasks
            .iter()
            .filter(|task| !task.is_finished())
            .count();
        (running, state.admitting)
    }

    /// 关闭准入，并中止所有尚未完成的任务。
    pub fn abort_all(&self) {
        let mut state = self.0.lock().unwrap_or_else(PoisonError::into_inner);
        state.closed = true;
        for task in &state.tasks {
            task.abort();
        }
    }

    /// 关闭准入，等待全部任务结束；调用方负责限定等待时间。
    pub async fn drain(&self) {
        {
            let mut state = self.0.lock().unwrap_or_else(PoisonError::into_inner);
            state.closed = true;
        }
        loop {
            {
                let mut state = self.0.lock().unwrap_or_else(PoisonError::into_inner);
                state.tasks.retain(|task| !task.is_finished());
                if state.tasks.is_empty() && state.admitting == 0 {
                    return;
                }
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    }
    pub(crate) fn begin_hold(
        &self,
        a: &AccountId,
        r: &RequestId,
    ) -> Result<Option<HoldPermit>, ()> {
        let mut state = self.0.lock().unwrap_or_else(PoisonError::into_inner);
        if state.closed {
            return Ok(None);
        }
        let key = (a.clone(), r.clone());
        if !state.keys.insert(key.clone()) {
            return Err(());
        }
        state.admitting += 1;
        drop(state);
        Ok(Some(HoldPermit(self.clone(), Box::new(key), true, None)))
    }
    pub(crate) fn try_spawn<F: Future<Output = ()> + Send + 'static>(
        &self,
        task: F,
    ) -> Result<(), Option<ActiveGuard>> {
        let model = CURRENT_MODEL.try_with(Clone::clone).ok();
        let mut hold = take_pending_hold_guard();
        let mut state = self.0.lock().unwrap_or_else(PoisonError::into_inner);
        if state.closed {
            return Err(hold);
        }
        let mut permit = hold.as_mut().and_then(ActiveGuard::take_permit);
        if let Some(p) = &mut permit {
            p.2 = false;
            state.admitting -= 1;
        }
        state.tasks.retain(|task| !task.is_finished());
        state.tasks.push(tokio::spawn(async move {
            let _permit = permit;
            let _hold = hold;
            let task = CURRENT_ATTEMPT.scope(std::cell::RefCell::new(None), task);
            let task = RESPONSE_START.scope(std::cell::OnceCell::new(), task);
            match model {
                Some(model) => CURRENT_MODEL.scope(model, task).await,
                None => task.await,
            }
        }));
        drop(state);
        Ok(())
    }
    pub(crate) fn track_compensation(&self, handle: tokio::task::JoinHandle<()>) {
        let mut state = self.0.lock().unwrap_or_else(PoisonError::into_inner);
        state.tasks.push(handle);
    }
}
impl Spawn for ActiveTasks {
    fn spawn<F: Future<Output = ()> + Send + 'static>(&self, task: F) {
        let _ = self.try_spawn(task);
    }
    fn sleep(&self, duration: Duration) -> impl Future<Output = ()> + Send {
        tokio::time::sleep(duration)
    }
}

/// 进程内递增请求标识生成器，附带启动随机数与进程号以避免重启后冲突。
#[derive(Debug)]
pub struct AtomicRequestIds(String, AtomicU64);
impl AtomicRequestIds {
    /// 创建请求标识生成器。
    #[must_use]
    pub fn new() -> Self {
        use ring::rand::{SecureRandom as _, SystemRandom};
        let mut bytes = [0u8; 16];
        let nonce = if SystemRandom::new().fill(&mut bytes).is_ok() {
            u128::from_le_bytes(bytes)
        } else {
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap_or_default()
                .as_nanos()
        };
        Self(
            format!("req-{nonce:032x}-{}", std::process::id()),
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
        RequestId::new(format!(
            "{}-{}",
            self.0,
            self.1.fetch_add(1, Ordering::Relaxed)
        ))
    }
}

/// 包装 [`KeyService`]。数据库网关使用 [`KeyLimits`] 读取实际策略。
pub struct ChatKeys(
    Arc<KeyService<SystemClock>>,
    Option<KeyLimits>,
    Option<sqlx::PgPool>,
);
impl fmt::Debug for ChatKeys {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("ChatKeys(..)")
    }
}
impl ApiKeys for ChatKeys {
    type Error = <KeyService<SystemClock> as ApiKeys>::Error;
    async fn authenticate(&self, key: &str) -> Result<Option<Principal>, Self::Error> {
        let principal = self.0.authenticate(key).await?;
        if let (Some(pool), Some(user)) = (&self.2, &principal) {
            let blocked: bool = sqlx::query_scalar(
                "SELECT EXISTS(SELECT 1 FROM router_disabled_accounts WHERE account = $1)",
            )
            .bind(&user.account.0)
            .fetch_one(pool)
            .await
            .map_err(|error| identity_postgres::StoreError::Database(Box::new(error)))?;
            if blocked {
                return Ok(None);
            }
        }
        Ok(principal)
    }
    async fn limit(&self, key: &KeyId) -> Result<Option<KeyLimit>, Self::Error> {
        if let Some(store) = &self.1 {
            return store.get(key).await;
        }
        let none = KeyLimit::new(None, None);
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
    wallet: ActiveWallet<PostgresWallet<SystemClock>>,
    ids: AtomicRequestIds,
    report: Arc<R>,
    config: GatewayConfig,
    listings: Option<PostgresCatalog>,
    local: Option<crate::LocalRoutes>,
    metrics: Option<sqlx::PgPool>,
    customer_types: Option<PostgresKeys>,
}
impl<L, P, R> fmt::Debug for ChatServices<L, P, R> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("ChatServices(..)")
    }
}
impl<P, R> ChatServices<KeyLimits, P, R> {
    /// 把同一个身份库用于读取策略和执行每分钟的限流。
    #[must_use]
    pub fn with_postgres_limits(
        keys: Arc<KeyService<SystemClock>>,
        wallet: Arc<PostgresWallet<SystemClock>>,
        adapter: OpenAiChat,
        upstream: HttpUpstream,
        prices: P,
        limits: KeyLimits,
        report: R,
    ) -> Self {
        let mut services = Self::new(keys, wallet, adapter, upstream, prices, limits, report);
        services.keys.1 = Some(services.limiter.clone());
        services
    }
}
impl<L, P, R> ChatServices<L, P, R> {
    /// 使用底层 `ApiKeys` 的策略来源，锁定版 `identity-postgres` 在此路径不提供限额。
    /// 连接实际数据库网关时请调用 [`Self::with_postgres_limits`] 同时启用限额查询和限流。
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
        let (keys, ids) = (ChatKeys(keys, None, None), AtomicRequestIds::new());
        let wallet = ActiveWallet(wallet, ActiveHolds::default());
        Self {
            keys,
            limiter,
            adapter,
            upstream,
            prices,
            wallet,
            ids,
            report: Arc::new(report),
            config,
            listings: None,
            local: None,
            metrics: None,
            customer_types: None,
        }
    }
    /// 注入实现 [`Listings`] 的目录存储，按官网模型名列出当前已上架候选渠道。
    #[must_use]
    pub fn with_listings(mut self, listings: PostgresCatalog) -> Self {
        self.listings = Some(listings);
        self
    }
    /// Exclude every non-authorized channel before pricing, ranking and retries.
    #[must_use]
    pub fn with_local_routes(mut self, local: crate::LocalRoutes) -> Self {
        for (name, counter) in &local.qwen {
            self.adapter.register_qwen(name.clone(), counter.clone());
        }
        self.local = Some(local);
        self
    }
    /// 在验证密钥时同步检查运营停用状态。查询失败时拒绝继续转发。
    #[must_use]
    pub fn with_account_access(mut self, pool: sqlx::PgPool) -> Self {
        self.keys.2 = Some(pool);
        self
    }
    /// 从已迁移的价格数据库读取滚动一小时渠道指标。
    #[must_use]
    pub fn with_metrics(mut self, pool: sqlx::PgPool) -> Self {
        self.metrics = Some(pool);
        self
    }
    /// 注入共享 [`ActiveHolds`]，在网关冻结/结算/释放期间登记处理中的请求，避免扫描器误释。
    #[must_use]
    pub fn with_active_holds(mut self, active: ActiveHolds) -> Self {
        self.wallet = ActiveWallet(Arc::clone(&self.wallet.0), active);
        self
    }
    /// 注入与租约、扫描器共享的钱包和后台任务追踪。
    #[must_use]
    pub fn with_persisting(
        self,
        wallet: PersistingWallet,
        tasks: ActiveTasks,
    ) -> TrackedChatServices<L, P, R> {
        let gated = wallet.with_tasks(tasks.clone());
        let spawn = TrackedSpawn(
            tasks,
            gated.clone(),
            Arc::clone(&self.report),
            self.config.settle_attempts,
            self.config.retry_delay,
        );
        TrackedChatServices(self, gated, spawn, None)
    }

    /// 注入实现 [`CustomerTypes`] 的账户存储，按账户读取客户类型用于选渠排序与计价依据。
    #[must_use]
    pub fn with_customer_types(mut self, customer_types: PostgresKeys) -> Self {
        self.customer_types = Some(customer_types);
        self
    }
}
async fn compensate_release<W, R>(
    wallet: &W,
    report: &R,
    policy: (NonZeroU32, Duration),
    key: (&AccountId, &RequestId, &HoldId),
) where
    W: Wallet<Error: fmt::Debug + Send> + Send + Sync,
    R: Report,
{
    let (max_attempts, retry_delay) = policy;
    let (account, request, hold) = key;
    let mut attempts = 1_u32;
    loop {
        match wallet.release(account, request, hold).await {
            Ok(()) => return,
            Err(WalletError::Rejected(BillingRejection::AlreadyReleased)) if attempts > 1 => {
                return;
            }
            Err(WalletError::Rejected(rejection)) => {
                let detail = format!(
                    "reason=compensation_release_rejected:{rejection:?} hold={}",
                    hold.0
                );
                report.fault(&Fault {
                    stage: Stage::Release,
                    request: Some(request.clone()),
                    account: Some(account.clone()),
                    attempts,
                    detail,
                });
                return;
            }
            Err(WalletError::Storage(error)) if attempts == max_attempts.get() => {
                let detail = format!(
                    "reason=compensation_release_failed hold={} error={error:?}",
                    hold.0
                );
                report.fault(&Fault {
                    stage: Stage::Release,
                    request: Some(request.clone()),
                    account: Some(account.clone()),
                    attempts,
                    detail,
                });
                return;
            }
            Err(WalletError::Storage(_)) => {
                attempts += 1;
                tokio::time::sleep(retry_delay).await;
            }
            Err(error) => {
                report.fault(&Fault {
                    stage: Stage::Release,
                    request: Some(request.clone()),
                    account: Some(account.clone()),
                    attempts,
                    detail: format!(
                        "reason=compensation_release_unknown hold={} error={error:?}",
                        hold.0
                    ),
                });
                return;
            }
        }
    }
}
/// 拒绝已关闭准入的新后台任务，并对已冻结资金触发显式释放补偿的执行器。
pub struct TrackedSpawn<R = NoLimitReport>(
    ActiveTasks,
    PersistingWallet,
    Arc<R>,
    NonZeroU32,
    Duration,
);
impl<R> Clone for TrackedSpawn<R> {
    fn clone(&self) -> Self {
        Self(
            self.0.clone(),
            self.1.clone(),
            Arc::clone(&self.2),
            self.3,
            self.4,
        )
    }
}
impl<R> fmt::Debug for TrackedSpawn<R> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("TrackedSpawn(..)")
    }
}
impl<R: Report + Send + Sync + 'static> Spawn for TrackedSpawn<R> {
    fn spawn<F: Future<Output = ()> + Send + 'static>(&self, task: F) {
        if let Err(Some(mut guard)) = self.0.try_spawn(capacity::scope(task)) {
            let permit = guard.take_permit();
            if let Some((a, r, h)) = guard.parts() {
                let (w, rep, policy) = (self.1.clone(), Arc::clone(&self.2), (self.3, self.4));
                let (a, r, h) = (a.clone(), r.clone(), h.clone());
                self.0.track_compensation(tokio::spawn(async move {
                    let _guard = guard;
                    compensate_release(&w, rep.as_ref(), policy, (&a, &r, &h)).await;
                }));
            }
            drop(permit);
        }
    }
    fn sleep(&self, duration: Duration) -> impl Future<Output = ()> + Send {
        self.0.sleep(duration)
    }
}

/// 生产聊天服务，在保持原有路由行为的同时跟踪后台任务与待补结记录。
pub struct TrackedChatServices<L, P, R>(
    ChatServices<L, P, R>,
    PersistingWallet,
    TrackedSpawn<R>,
    Option<Control>,
);
impl<L, P, R> TrackedChatServices<L, P, R> {
    /// 为生产聊天服务启用渠道并发和上游请求次数控制。
    #[must_use]
    pub fn with_capacity(mut self, control: Control) -> Self {
        self.3 = Some(control);
        self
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
    type Spawn = TrackedSpawn<R>;
    type Ids = AtomicRequestIds;
    type Report = R;
    crate::chat::svc_ref!(self;
        keys -> Self::Keys : &self.0.keys;
        limiter -> Self::Limiter : &self.0.limiter;
        adapter -> Self::Adapter : &self.0.adapter;
        upstream -> Self::Upstream : &self.0.upstream;
        prices -> Self::Prices : &self.0.prices;
        wallet -> Self::Wallet : &self.1;
        clock -> Self::Clock : &SystemClock;
        spawner -> Self::Spawn : &self.2;
        ids -> Self::Ids : &self.0.ids;
        report -> Self::Report : &self.0.report;
        config -> GatewayConfig : &self.0.config;
    );
    fn quota_rejection(&self, error: &billing_postgres::PostgresError) -> Option<Rejection> {
        crate::billing::quota_rejection(error)
    }
    fn reject_response(&self, body: &relay_http::ResponseBody) -> bool {
        body.protocol_failed()
    }
    fn response_tail_limit(&self, meter: &relay_openai::OpenAiMeter) -> Option<usize> {
        meter
            .awaiting_confirmation()
            .then_some(relay_openai::MAX_BUFFER_BYTES)
    }
    fn pending_event(&self, meter: &relay_openai::OpenAiMeter) -> Option<(usize, usize)> {
        Some((meter.pending_event_bytes(), relay_openai::MAX_BUFFER_BYTES))
    }
    fn observe_chunk(
        &self,
        body: &mut relay_http::ResponseBody,
        meter: &relay_openai::OpenAiMeter,
    ) {
        if meter.has_output() {
            body.observe_output(meter.awaiting_confirmation());
        }
    }
    fn observe_response(
        &self,
        version: &SellingPriceVersion,
        body: &relay_http::ResponseBody,
        finished: bool,
        output_tokens: Option<u64>,
    ) -> impl Future<Output = ()> + Send + 'static + use<L, P, R> {
        let slot = capacity::finish(
            Arc::clone(&self.0.report),
            &version.channel,
            finished || body.consumed_protocol_body(),
        );
        let sample = crate::channel_metrics::response(
            self.0.metrics.clone(),
            Arc::clone(&self.0.report),
            version,
            body,
            finished,
            output_tokens,
            current_attempt().map(|(_, trace)| trace),
        );
        async move {
            slot.await;
            sample.await;
        }
    }
    async fn dispatch(
        &self,
        attempt: relay_gateway::Dispatch<'_>,
        body: Vec<u8>,
        streaming: bool,
    ) -> relay_gateway::DispatchResult<Self::Upstream> {
        self.dispatch_available(attempt, body, streaming)
            .await
            .unwrap_or(Err(relay_gateway::DispatchError::Storage))
    }
    async fn dispatch_available(
        &self,
        attempt: relay_gateway::Dispatch<'_>,
        body: Vec<u8>,
        streaming: bool,
    ) -> Option<relay_gateway::DispatchResult<Self::Upstream>> {
        use relay_gateway::DispatchError;
        if attempt.channel != &attempt.basis.channel {
            return Some(Err(DispatchError::Storage));
        }

        let started = RESPONSE_START
            .try_with(|slot| *slot.get_or_init(std::time::Instant::now))
            .unwrap_or_else(|_| std::time::Instant::now());
        if started.elapsed() >= self.upstream().timeouts().response_budget() {
            return None;
        }
        let model = &attempt.basis.model;
        let claim = self.0.local.as_ref().and_then(|p| p.claim(model));
        let local = claim.map(|name| (name, body.as_slice()));
        let record = self
            .1
            .dispatch(&attempt, self.upstream(), self.3.is_some(), local);
        let prepared = capacity::prepare(self.3.as_ref(), &attempt, self.report(), record, || {
            self.1.can_transmit()
        })
        .await;
        let (client, permit) = match prepared {
            Ok(ready) => ready,
            Err(capacity::Failure::Unavailable) => return None,
            Err(capacity::Failure::Storage) => return Some(Err(DispatchError::Storage)),
        };
        let trace = client.as_ref().map(|(_, binding)| binding.trace.clone());
        let linked = trace.clone().map(|id| (attempt.account.0.clone(), id));
        let _ = CURRENT_ATTEMPT.try_with(|slot| slot.replace(linked));
        let http = client
            .as_ref()
            .map_or_else(|| self.upstream(), |(http, _)| http)
            .within_window(started);
        let alias = attempt.upstream_model;
        let mut reply = if self.self_hosted(model) {
            http.call_local_model(attempt.channel, model, alias, body, streaming)
                .await
        } else {
            http.call_model(attempt.channel, model, body, streaming)
                .await
        };
        if let (Some((_, binding)), Some(_), Err(error)) = (&client, claim, &reply) {
            binding.connection_fault(error).await;
        }
        let observed = match &reply {
            Ok(response) => Some((response.status, response.body.local_rejection())),
            Err(
                relay_http::UpstreamError::UnknownChannel
                | relay_http::UpstreamError::BeforeSendTimeout,
            ) => Some((503, true)),
            Err(_) => None,
        };
        if let (Some((_, binding)), Some((status, local))) = (&client, observed) {
            if self
                .1
                .confirm_response(&attempt, &binding.trace, status, local)
                .await
                .is_err()
            {
                if let Ok(response) = &mut reply {
                    if (200..300).contains(&response.status) {
                        response.body.withhold_unconfirmed();
                    }
                }
                self.report().fault(&Fault {
                    stage: Stage::Upstream,
                    request: Some(attempt.request.clone()),
                    account: Some(attempt.account.clone()),
                    attempts: 1,
                    detail: "reason=attempt_confirmation_failed".to_owned(),
                });
            }
        }
        if let Some(permit) = permit {
            permit.response(&reply, self.report()).await;
        }
        if let Some(pool) = &self.0.metrics {
            let status = reply.as_ref().ok().map(|reply| reply.status);
            if !matches!(status, Some(200..=299))
                && !matches!(
                    reply,
                    Err(relay_http::UpstreamError::UnknownChannel
                        | relay_http::UpstreamError::BeforeSendTimeout)
                )
            {
                crate::channel_metrics::rejected(
                    pool,
                    self.report(),
                    attempt.basis,
                    status,
                    trace.as_deref(),
                )
                .await;
            }
        }
        Some(reply.map_err(DispatchError::Upstream))
    }
    async fn suspend_unreadable(
        &self,
        account: &AccountId,
        request: &RequestId,
        hold: &HoldId,
        basis: &::billing::model::PricingBasis,
    ) -> Result<(), String> {
        if let Some(local) = self
            .0
            .local
            .as_ref()
            .filter(|p| p.qwen.contains_key(&basis.model.0))
        {
            let sent = match owned_trace(&account.0) {
                Some(trace) => Some(local.meter_fault(&trace).await),
                None => None,
            };
            if let Some(reason) = alert_problem(sent) {
                self.report().fault(&Fault {
                    request: Some(request.clone()),
                    account: Some(account.clone()),
                    stage: Stage::Settle,
                    attempts: 1,
                    detail: String::from(reason),
                });
            }
        }
        let deferred = self
            .1
            .suspend(account, request, hold, basis)
            .await
            .map_err(|_| String::from("unable to save suspended pricing basis"))?;
        if deferred {
            self.report().fault(&Fault {
                request: Some(request.clone()),
                account: Some(account.clone()),
                stage: Stage::Settle,
                attempts: 1,
                detail: String::from("reason=deferred_suspended_basis"),
            });
        }
        Ok(())
    }
    async fn confirm_delivery(
        &self,
        account: &AccountId,
        request: &RequestId,
        hold: &HoldId,
        amount: Money,
        basis: &::billing::model::PricingBasis,
    ) -> Result<(), String> {
        self.1
            .confirm_delivery(account, request, hold, amount, basis, None)
            .await
            .map_err(|_| String::from("charge receipt unavailable"))
    }
    fn accepts_readings(&self, tokens: ::billing::model::TokenUsage) -> bool {
        crate::billing::usage_counts(tokens).is_some()
    }

    async fn record_estimate(
        &self,
        account: &AccountId,
        request: &RequestId,
        hold: &HoldId,
        basis: &::billing::model::PricingBasis,
        tokens: ::billing::model::TokenUsage,
    ) -> Result<(), String> {
        self.1
            .record_estimate(account, request, hold, basis, tokens)
            .await
            .map_err(|_| String::from("BPE evidence unavailable"))
    }

    async fn confirm_metered_delivery(
        &self,
        account: &AccountId,
        request: &RequestId,
        hold: &HoldId,
        amount: Money,
        basis: &::billing::model::PricingBasis,
        tokens: ::billing::model::TokenUsage,
    ) -> Result<(), String> {
        let values = crate::billing::usage_counts(tokens)
            .ok_or_else(|| String::from("meter count overflow"))?;
        if self.self_hosted(&basis.model) {
            let key = (account.clone(), request.clone(), hold.clone());
            self.1
                .confirm_local_delivery(&key, amount, basis, values)
                .await
        } else {
            self.1
                .confirm_delivery(account, request, hold, amount, basis, Some(values))
                .await
        }
        .map_err(|_| String::from("charge receipt unavailable"))
    }
    async fn routing_metrics(
        &self,
        model: &ModelId,
        candidates: &mut [router::model::ChannelCandidate],
        at: UnixMillis,
    ) -> Result<router::model::ModelAverages, String> {
        self.0.routing_metrics(model, candidates, at).await
    }
    fn self_hosted(&self, model: &ModelId) -> bool {
        self.0.self_hosted(model)
    }
    fn channel_registered(&self, channel: &ChannelId) -> bool {
        self.0.channel_registered(channel)
    }
    async fn list_routes(&self, model: &ModelId) -> Result<Vec<CandidateRoute>, String> {
        capacity::available(self.3.as_ref(), self.0.list_routes(model).await?).await
    }
    async fn resolve_routes(&self, model: &ModelId) -> Result<Option<Vec<CandidateRoute>>, String> {
        match self.0.resolve_routes(model).await? {
            Some(routes) => capacity::available(self.3.as_ref(), routes).await.map(Some),
            None => Ok(None),
        }
    }
    fn model_not_found_error(&self) -> Option<PrepareError> {
        self.0.model_not_found_error()
    }
    async fn customer_type(&self, account: &AccountId) -> Result<CustomerType, String> {
        self.0.customer_type(account).await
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
    type Wallet = ActiveWallet<PostgresWallet<SystemClock>>;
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
    async fn routing_metrics(
        &self,
        model: &ModelId,
        candidates: &mut [router::model::ChannelCandidate],
        at: UnixMillis,
    ) -> Result<router::model::ModelAverages, String> {
        let Some(pool) = &self.metrics else {
            for candidate in candidates {
                candidate.metrics = relay_gateway::EMPTY_METRICS;
            }
            return Ok(relay_gateway::EMPTY_AVERAGES);
        };
        crate::channel_metrics::read_window(pool, &model.0, candidates, at.0)
            .await
            .map_err(|_| String::from("reason=channel_metrics_unavailable"))
    }
    fn self_hosted(&self, model: &ModelId) -> bool {
        self.local
            .as_ref()
            .is_some_and(|p| p.engines.columns().1.contains(&model.0))
    }
    fn channel_registered(&self, channel: &ChannelId) -> bool {
        self.upstream.has_channel(channel)
    }
    async fn list_routes(&self, model: &ModelId) -> Result<Vec<CandidateRoute>, String> {
        self.resolve_routes(model)
            .await?
            .ok_or_else(|| String::from("unknown model"))
    }
    async fn resolve_routes(&self, model: &ModelId) -> Result<Option<Vec<CandidateRoute>>, String> {
        let Some(listings) = &self.listings else {
            return Err(String::from("listings not configured"));
        };
        if let Some(local) = &self.local {
            match local.resolve(model).await {
                Ok(crate::local::Decision::External) => (),
                Ok(crate::local::Decision::Local(route)) => {
                    return Ok(Some(vec![CandidateRoute {
                        channel: route.channel,
                        upstream_model: route.upstream_model,
                    }]));
                }
                Ok(crate::local::Decision::Denied) | Err(_) => return Ok(Some(Vec::new())),
            }
        }
        match listings.channels(model).await {
            Ok(rs) => Ok(Some(
                rs.into_iter()
                    .map(|r| CandidateRoute {
                        channel: r.channel,
                        upstream_model: r.upstream_model,
                    })
                    .collect(),
            )),
            Err(CatalogError::Rejected(CatalogRejection::UnknownModel)) => Ok(None),
            Err(CatalogError::Storage(error)) => Err(format!("{error:?}")),
            Err(error) => Err(format!("unsupported catalog response: {error:?}")),
        }
    }
    fn model_not_found_error(&self) -> Option<PrepareError> {
        Some(PrepareError::ModelNotFound)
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
        .route(MODELS_PATH, get(models::<C, S>))
        .with_state(Arc::new((routes, gateway)))
}
fn bearer_key(headers: &HeaderMap) -> Option<&str> {
    headers
        .get(AUTHORIZATION)
        .and_then(|v| admin::bearer(v.as_bytes()))
        .and_then(|t| std::str::from_utf8(t).ok())
}
#[derive(Serialize)]
struct ModelListResponse {
    object: &'static str,
    data: Vec<ModelEntry>,
}
#[derive(Serialize)]
struct ModelEntry {
    id: String,
    object: &'static str,
    created: u64,
    owned_by: &'static str,
}
async fn models<C, S>(
    State(state): State<Arc<(Routes<C>, RelayGateway<S>)>>,
    headers: HeaderMap,
) -> Response
where
    C: supply::ports::Catalog + Send + Sync + 'static,
    S: Services<Adapter = OpenAiChat>,
{
    let Some(key) = bearer_key(&headers) else {
        return err_resp(StatusCode::UNAUTHORIZED, "unauthenticated", None);
    };
    let (routes, gateway) = &*state;
    let principal = match gateway.services().keys().authenticate(key).await {
        Ok(Some(principal)) => principal,
        Ok(None) => return err_resp(StatusCode::UNAUTHORIZED, "unauthenticated", None),
        Err(_) => {
            return err_resp(
                StatusCode::SERVICE_UNAVAILABLE,
                "identity_unavailable",
                None,
            )
        }
    };
    let Ok(items) = routes
        .list_for(Some(&principal.account.0), Some(&principal.key.0))
        .await
    else {
        return err_resp(StatusCode::SERVICE_UNAVAILABLE, "catalog_unavailable", None);
    };
    let payload = ModelListResponse {
        object: "list",
        data: items
            .into_iter()
            .map(|item| ModelEntry {
                id: item.id.0,
                object: "model",
                created: item.created,
                owned_by: "burncloud",
            })
            .collect(),
    };
    match serde_json::to_string(&payload) {
        Ok(body) => (StatusCode::OK, [(CONTENT_TYPE, "application/json")], body).into_response(),
        Err(_) => err_resp(StatusCode::INTERNAL_SERVER_ERROR, "internal_error", None),
    }
}
fn request_model(body: &[u8]) -> Option<ModelId> {
    let v: serde_json::Value = serde_json::from_slice(body).ok()?;
    let m = v.get("model")?.as_str()?;
    (!m.is_empty()).then(|| ModelId::new(m.to_owned()))
}
fn idempotency_header(headers: &HeaderMap) -> Result<Option<&str>, ()> {
    let mut it = headers.get_all(IDEM).iter();
    match (it.next(), it.next()) {
        (None, _) => Ok(None),
        (Some(v), None) => v.to_str().map(Some).map_err(|_| ()),
        (Some(_), Some(_)) => Err(()),
    }
}
struct ChatFailure(StatusCode, &'static str, Option<&'static str>);
impl<P> From<GatewayError<PrepareError, P>> for ChatFailure {
    fn from(error: GatewayError<PrepareError, P>) -> Self {
        let (status, code, param) = error_mapping(&error);
        Self(status, code, param)
    }
}
#[test]
fn request_options_respect_ranges_and_require_explicit_streaming() {
    let valid = |v: serde_json::Value| valid_parameters(v.to_string().as_bytes());
    for (name, low, high) in [
        ("temperature", 0, 2),
        ("top_p", 0, 1),
        ("presence_penalty", -2, 2),
        ("frequency_penalty", -2, 2),
    ] {
        assert!(valid(json!({name:low})));
        assert!(valid(json!({name:high})));
        assert!(!valid(json!({name:low-1})));
        assert!(!valid(json!({name:high+1})));
        assert!(!valid(json!({name:"1"})));
    }
    assert!(valid(json!({"modalities":["text"],"seed":-1})));
    assert!(!valid(json!({"modalities":["audio"]})));
    assert!(!valid(json!({"seed":1.5})));
    let options = json!({"include_usage":true});
    assert!(valid(json!({"stream":true,"stream_options":options})));
    assert!(!valid(json!({"stream":false,"stream_options":options})));
    assert!(!valid(json!({"stream_options":options})));
    for bad in [json!({"include_usage":1}), json!({"other":true}), json!([])] {
        assert!(!valid(json!({"stream":true,"stream_options":bad})));
    }
}

#[test]
fn messages_allow_only_known_roles_and_nonempty_text_parts() {
    let valid =
        |rows: serde_json::Value| valid_parameters(json!({"messages":rows}).to_string().as_bytes());
    let part = json!({"type":"text","text":"hi"});
    let row = json!({"role":"user","content":[part]});
    for role in ["user", "assistant", "system", "developer"] {
        assert!(valid(json!([{"role":role,"content":[part]}])));
    }
    assert!(valid(json!([{"role":"user","content":"hi"}])));
    assert!(valid(json!(vec![row.clone(); 1024])));
    assert!(!valid(json!(vec![row; 1025])));
    assert!(!valid(json!([])));
    assert!(!valid(json!([{"role":"tool","content":"hello"}])));
    assert!(!valid(
        json!([{"role":"user","content":"hello","extra":true}])
    ));
    for content in [
        json!([]),
        json!(false),
        json!([{"type":"text","text":4}]),
        json!([{"type":"image","text":"x"}]),
        json!([{"type":"text","text":"hi","extra":1}]),
    ] {
        assert!(!valid(json!([{"role":"user","content":content}])));
    }
}

fn valid_parameters(body: &[u8]) -> bool {
    use serde_json::Value;
    let Ok(Value::Object(map)) = serde_json::from_slice::<Value>(body) else {
        return false;
    };
    let range = |value: &Value, min: f64, max: f64| {
        value.as_f64().is_some_and(|n| (min..=max).contains(&n))
    };
    map.iter().all(|(name, v)| match name.as_str() {
        "model" | "max_tokens" | "max_completion_tokens" | "service_tier" | "n" | "stream" => {
            !v.is_null()
        }
        "modalities" => v == &json!(["text"]),
        "stream_options" => {
            map.get("stream") == Some(&Value::Bool(true))
                && v.as_object().is_some_and(|opts| {
                    opts.iter()
                        .all(|(k, value)| k == "include_usage" && value.is_boolean())
                })
        }
        "temperature" => range(v, 0.0, 2.0),
        "top_p" => range(v, 0.0, 1.0),
        "presence_penalty" | "frequency_penalty" => range(v, -2.0, 2.0),
        "seed" => v.as_i64().is_some(),
        "messages" => v.as_array().is_some_and(|a| {
            (1..=1024).contains(&a.len())
                && a.iter().all(|item| {
                    let Some(msg) = item.as_object() else {
                        return false;
                    };
                    msg.keys().all(|k| matches!(k.as_str(), "role" | "content"))
                        && matches!(
                            item["role"].as_str(),
                            Some("user" | "system" | "assistant" | "developer")
                        )
                        && (item["content"].is_string()
                            || item["content"].as_array().is_some_and(|parts| {
                                !parts.is_empty()
                                    && parts.iter().all(|p| {
                                        p.as_object().is_some_and(|m| m.len() == 2)
                                            && p["type"] == "text"
                                            && p["text"].is_string()
                                    })
                            }))
                })
        }),
        _ => false,
    })
}
async fn effective_adapter<C, S: Services<Adapter = OpenAiChat>>(
    routes: &Routes<C>,
    gateway: &RelayGateway<S>,
    model: Option<&ModelId>,
    account: &AccountId,
    key: &KeyId,
) -> Result<Option<OpenAiChat>, ChatFailure> {
    let unavailable = || ChatFailure(StatusCode::SERVICE_UNAVAILABLE, "catalog_unavailable", None);
    if let Some(model) = model {
        if let Some(max_output_tokens) = routes
            .signed_limit(model)
            .await
            .map_err(|_| unavailable())?
        {
            if gateway.services().self_hosted(model) {
                let cap = routes
                    .local_limit(&account.0, &key.0)
                    .await
                    .map_err(|_| unavailable())?
                    .ok_or(ChatFailure(
                        StatusCode::FORBIDDEN,
                        "model_not_authorized",
                        None,
                    ))?;
                return Ok(Some(
                    gateway
                        .services()
                        .adapter()
                        .for_local_text(model, cap.min(max_output_tokens)),
                ));
            }
            return OpenAiChat::new([relay_openai::ModelLimit {
                model: model.clone(),
                max_output_tokens,
            }])
            .map(Some)
            .map_err(|_| unavailable());
        }
        if gateway.services().self_hosted(model) {
            return Err(unavailable());
        }
    }
    Ok(None)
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
    let Some(key) = bearer_key(&headers) else {
        return err_resp(StatusCode::UNAUTHORIZED, "unauthenticated", None);
    };
    let idem = idempotency_header(&headers)
        .map_err(|()| ChatFailure(StatusCode::BAD_REQUEST, "invalid_idempotency_key", None));
    let (routes, gateway) = &*state;
    let body = &body;
    let model = &request_model(body);
    let check = |Principal { account, key, .. }: Principal| async move {
        if let Some(model) = model {
            match routes.authorize(model, &account.0).await {
                Ok(()) => (),
                Err(RouteError::NotAuthorized) => {
                    return Err(ChatFailure(
                        StatusCode::FORBIDDEN,
                        "model_not_authorized",
                        None,
                    ));
                }
                Err(RouteError::LocalUnavailable) => {
                    return Err(ChatFailure(
                        StatusCode::SERVICE_UNAVAILABLE,
                        "local_model_unavailable",
                        None,
                    ));
                }
                Err(RouteError::UnknownModel) => {
                    return Err(ChatFailure(StatusCode::NOT_FOUND, "model_not_found", None));
                }
                Err(RouteError::Storage(_) | RouteError::Unsupported(_)) => {
                    return Err(ChatFailure(
                        StatusCode::SERVICE_UNAVAILABLE,
                        "catalog_unavailable",
                        None,
                    ));
                }
            }
        }
        if !valid_parameters(body) {
            let param = serde_json::from_slice::<serde_json::Value>(body)
                .ok()
                .and_then(|v| {
                    ["audio", "prediction", "web_search_options"]
                        .into_iter()
                        .find(|k| v.get(k).is_some())
                });
            return Err(ChatFailure(
                StatusCode::BAD_REQUEST,
                "unsupported_parameter",
                param,
            ));
        }
        effective_adapter(routes, gateway, model.as_ref(), &account, &key).await
    };
    let handled = scope_active_hold(async {
        let handle = gateway.handle_by_principal(key, idem, body, check);
        match model {
            Some(m) => CURRENT_MODEL.scope(m.0.clone(), handle).await,
            None => handle.await,
        }
    });
    match handled.await {
        Ok(reply) => {
            let local = model
                .as_ref()
                .is_some_and(|m| gateway.services().self_hosted(m));
            if matches!((local, reply.streaming, reply.status), (true, false, 200)) {
                return verified_json(reply.body).await;
            }
            let omit_usage = hide_usage(reply.streaming, reply.status, local, body);
            reply_resp(reply, omit_usage)
        }
        Err(ChatFailure(status, code, param)) => err_resp(status, code, param),
    }
}
fn hide_usage(streaming: bool, status: u16, local: bool, body: &[u8]) -> bool {
    streaming
        && status == 200
        && local
        && !serde_json::from_slice::<serde_json::Value>(body)
            .is_ok_and(|v| v["stream_options"]["include_usage"] == true)
}

fn without_usage(bytes: &[u8]) -> io::Result<Bytes> {
    let mut output = Vec::with_capacity(bytes.len());
    let invalid = || io::Error::from(io::ErrorKind::InvalidData);
    let frames = std::str::from_utf8(bytes).map_err(|_| invalid())?;
    for event in frames.split_terminator("\n\n") {
        let data = event.strip_prefix("data: ").ok_or_else(invalid)?;
        if data == "[DONE]" {
            output.extend_from_slice(b"data: [DONE]\n\n");
            continue;
        }
        let mut frame: serde_json::Value = serde_json::from_str(data)?;
        let usage = frame.as_object_mut().ok_or_else(invalid)?.remove("usage");
        if usage.is_some_and(|v| !v.is_null()) && frame["choices"] == json!([]) {
            continue;
        }
        output.extend_from_slice(b"data: ");
        serde_json::to_writer(&mut output, &frame)?;
        output.extend_from_slice(b"\n\n");
    }
    Ok(Bytes::from(output))
}

async fn verified_json(mut body: impl router::ports::ByteStream) -> Response {
    let failed = || err_resp(StatusCode::BAD_GATEWAY, "local_delivery_unverified", None);
    let Some(Ok(bytes)) = body.next_chunk().await else {
        return failed();
    };
    if bytes.is_empty()
        || bytes.len() > relay_openai::MAX_BUFFER_BYTES
        || body.next_chunk().await.is_some()
    {
        return failed();
    }
    (StatusCode::OK, [(CONTENT_TYPE, "application/json")], bytes).into_response()
}

fn reply_resp(reply: Reply<ReplyBody>, omit_usage: bool) -> Response {
    let st = StatusCode::from_u16(reply.status).unwrap_or(StatusCode::BAD_GATEWAY);
    let body = Body::from_stream(futures_util::stream::unfold(
        reply.body,
        move |mut b| async move {
            let chunk = router::ports::ByteStream::next_chunk(&mut b).await?;
            let public = chunk.map_err(io::Error::other).and_then(|bytes| {
                if omit_usage {
                    without_usage(&bytes)
                } else {
                    Ok(Bytes::from(bytes))
                }
            });
            Some((public, b))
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
        403 => "permission_error",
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
        "model_not_authorized" => "model is not authorized for this account",
        "local_model_unavailable" => "self-hosted model is unavailable",
        "local_delivery_unverified" => {
            "delivery could not be verified. Check the original request status before retrying"
        }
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
    use crate::fixtures;
    use std::time::{Duration, Instant};

    use ::billing::errors::BillingRejection as B;
    use ::billing::model::ModelUsage;
    use ::billing::ports::{Pricing, Quoted};
    use ::identity::ports::RateLimiter;
    use axum::http::header::{CONTENT_TYPE, WWW_AUTHENTICATE};
    use axum::http::{HeaderMap, HeaderValue, StatusCode};
    use kernel::model::Currency;
    use relay_gateway::{GatewayError as G, PriceSource, RequestIds, Spawn};
    use relay_openai::PrepareError as P;
    use runtime::errors::Rejection as R;

    use super::{err_resp, error_mapping, error_type, idempotency_header, request_model};
    use super::{AtomicRequestIds, NoLimitReport, StaticPrices, TokioSpawn};

    #[tokio::test]
    async fn local_json_requires_one_bounded_confirmed_frame_and_clean_end_before_headers() {
        struct Frames(std::vec::IntoIter<Result<Vec<u8>, ()>>);
        impl router::ports::ByteStream for Frames {
            type Error = ();
            fn next_chunk(
                &mut self,
            ) -> impl std::future::Future<Output = Option<Result<Vec<u8>, ()>>> + Send {
                std::future::ready(self.0.next())
            }
        }
        let limit = relay_openai::MAX_BUFFER_BYTES;
        let reply = |v: Vec<_>| super::verified_json(Frames(v.into_iter()));
        let secret = || Ok(b"private text".to_vec());
        for frames in [
            vec![],
            vec![Err(())],
            vec![Ok(vec![])],
            vec![Ok(vec![0; limit + 1])],
            vec![secret(), Err(())],
            vec![secret(), secret()],
        ] {
            let res = reply(frames).await;
            assert_eq!(res.status(), StatusCode::BAD_GATEWAY);
            assert_eq!(res.headers()[CONTENT_TYPE], "application/json");
            let bytes = axum::body::to_bytes(res.into_body(), 512).await.unwrap();
            let error = serde_json::from_slice::<serde_json::Value>(&bytes).unwrap();
            assert_eq!(error["error"]["code"], "local_delivery_unverified");
            assert_eq!(
                error["error"]["message"],
                "delivery could not be verified. Check the original request status before retrying"
            );
            assert_eq!(error["error"]["type"], "server_error");
            assert!(!error.to_string().contains("private text"));
        }
        let mut full = b"{}".to_vec();
        full.resize(limit, b' ');
        let res = reply(vec![Ok(full.clone())]).await;
        assert_eq!(res.status(), StatusCode::OK);
        assert_eq!(res.headers()[CONTENT_TYPE], "application/json");
        assert_eq!(
            axum::body::to_bytes(res.into_body(), limit).await.unwrap(),
            full
        );
    }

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
    async fn local_access_errors_preserve_the_public_contract(
    ) -> Result<(), Box<dyn std::error::Error>> {
        for (status, kind, code, message) in [
            (
                StatusCode::FORBIDDEN,
                "permission_error",
                "model_not_authorized",
                "model is not authorized for this account",
            ),
            (
                StatusCode::SERVICE_UNAVAILABLE,
                SRV,
                "local_model_unavailable",
                "self-hosted model is unavailable",
            ),
        ] {
            check_resp(
                (status, code, None),
                status.as_u16(),
                kind,
                code,
                None,
                message,
            )
            .await?;
        }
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
    fn filter_only_successful_private_usage_when_not_requested() {
        for stream in [true, false] {
            for local in [true, false] {
                for status in [200, 400, 503] {
                    let hide = |body: &[u8]| super::hide_usage(stream, status, local, body);
                    assert!(!hide(br#"{"stream_options":{"include_usage":true}}"#));
                    let expected = matches!((stream, status, local), (true, 200, true));
                    for body in ["{}", r#"{"stream_options":{"include_usage":false}}"#] {
                        assert_eq!(hide(body.as_bytes()), expected);
                    }
                }
            }
        }
        let frames = b"data: {\"choices\":[1],\"usage\":null}\n\ndata: {\"choices\":[],\"usage\":{\"total_tokens\":2}}\n\ndata: [DONE]\n\n";
        assert_eq!(
            super::without_usage(frames).unwrap().as_ref(),
            b"data: {\"choices\":[1]}\n\ndata: [DONE]\n\n"
        );
        for event in [
            "{\"choices\":[],\"usage\":null}",
            "{\"choices\":[1],\"usage\":{}}",
        ] {
            let frame = format!("data: {event}\n\n");
            let filtered = super::without_usage(frame.as_bytes()).unwrap();
            assert!(!filtered.is_empty());
            assert!(!std::str::from_utf8(&filtered).unwrap().contains("usage"));
        }
        for invalid in ["partial", "data: [MISSING]\n\n", "data: []\n\n"] {
            assert!(super::without_usage(invalid.as_bytes()).is_err());
        }
    }

    #[test]
    fn maps_errors_headers_and_models() -> Result<(), toml::de::Error> {
        let ok = br#"{"model":"gpt-4o","messages":[]}"#;
        assert_eq!(request_model(ok), Some(fixtures::model("gpt-4o")));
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
        let mk = |s: &str, input_tokens, cached_input_tokens, output_tokens| {
            fixtures::usage(
                fixtures::model(s),
                fixtures::tokens(input_tokens, cached_input_tokens, output_tokens),
            )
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
        let (k, rpm, t) = (fixtures::key("k"), fixtures::rpm(1), fixtures::at(0));
        assert_eq!(
            NoLimitReport.admit(&k, rpm, t).await,
            Ok(::identity::model::Admission::Allowed)
        );
    }

    #[tokio::test]
    async fn static_rates_match_million_token_quotes_and_reject_invalid_cache_prices() {
        let raw = "id='m'\nmax_output_tokens=8\ninput_minor=2\ncached_minor=1\noutput_minor=10";
        let cfg: crate::ModelConfig = toml::from_str(raw).unwrap();
        let src = StaticPrices::new(&[cfg]);
        let ch = fixtures::channel("ch-1");
        let model = fixtures::model("m");
        let snap = src.snapshot(&ch, &model, fixtures::at(42)).await.unwrap();
        assert_eq!(snap.version().channel, ch);
        assert_eq!(snap.version().model, model);
        assert_eq!(snap.version().effective_at, fixtures::at(42));
        assert_eq!(snap.version().selling.input.minor_units, 2_000_000);
        assert_eq!(snap.version().selling.cached_input.minor_units, 1_000_000);
        assert_eq!(snap.version().selling.output.minor_units, 10_000_000);
        let usage = ModelUsage::new(model, fixtures::tokens(10, 3, 7));
        assert_eq!(snap.price(&usage).unwrap().minor_units, 93);
        let reference = pricing_postgres::SellingSnapshot::new(snap.version().clone()).unwrap();
        assert_eq!(
            reference.price(&usage).unwrap(),
            snap.price(&usage).unwrap()
        );
        let same = raw.replace("cached_minor=1", "cached_minor=2");
        let equal = StaticPrices::new(&[toml::from_str(&same).unwrap()]);
        let equal = equal
            .snapshot(&ch, &usage.model, fixtures::at(42))
            .await
            .unwrap();
        assert_eq!(
            equal.version().selling.cached_input,
            equal.version().selling.input
        );
        assert_eq!(equal.price(&usage).unwrap().minor_units, 96);
        let big = raw.replace("input_minor=2", "input_minor=9223372036855");
        let invalid = StaticPrices::new(&[toml::from_str(&big).unwrap()]);
        assert!(invalid
            .snapshot(&ch, &usage.model, fixtures::at(42))
            .await
            .is_err());
        let invalid = raw.replace("cached_minor=1", "cached_minor=3");
        let invalid = StaticPrices::new(&[toml::from_str(&invalid).unwrap()]);
        assert!(invalid
            .snapshot(&ch, &usage.model, fixtures::at(42))
            .await
            .is_err());
        let missing = src
            .snapshot(&ch, &fixtures::model("other"), fixtures::at(42))
            .await
            .unwrap();
        assert_eq!(missing.version().selling.input.minor_units, 0);
        assert!(missing.price(&usage).is_ok());
    }
    #[derive(Clone, Default)]
    struct LogBuf(std::sync::Arc<std::sync::Mutex<Vec<u8>>>);
    impl std::io::Write for LogBuf {
        fn write(&mut self, b: &[u8]) -> std::io::Result<usize> {
            self.0.lock().unwrap().extend_from_slice(b);
            Ok(b.len())
        }
        fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }
    impl LogBuf {
        fn parse(&self) -> (String, Vec<serde_json::Value>) {
            let raw = String::from_utf8(self.0.lock().unwrap().clone()).unwrap();
            let rows = raw
                .lines()
                .map(|l| serde_json::from_str(l).unwrap())
                .collect();
            (raw, rows)
        }
    }
    #[tokio::test]
    async fn json_report_logs_channel_failed() {
        use relay_gateway::{ChannelFailed, ChannelFailure as Cf, Report};
        let buf = LogBuf::default();
        let rep = std::sync::Arc::new(super::JsonReport::new(buf.clone()));
        assert_eq!(format!("{rep:?}"), "JsonReport(..)");
        assert_eq!(
            format!("{:?}", super::JsonReport::stderr()),
            "JsonReport(..)"
        );
        let at = fixtures::at(7);
        super::CURRENT_MODEL
            .scope("m1".into(), async {
                for failure in [
                    Cf::ConnectFailed,
                    Cf::TimedOut,
                    Cf::ServerError,
                    Cf::RateLimited,
                ] {
                    rep.channel_failed(&ChannelFailed {
                        request: fixtures::request("r1"),
                        channel: fixtures::channel("ch-a"),
                        failure,
                        at,
                    });
                }
                let (r2, (tx, rx)) = (std::sync::Arc::clone(&rep), tokio::sync::oneshot::channel());
                TokioSpawn.spawn(async move {
                    r2.channel_failed(&ChannelFailed {
                        request: fixtures::request("r2"),
                        channel: fixtures::channel("ch-b"),
                        failure: Cf::TimedOut,
                        at,
                    });
                    let _ = tx.send(());
                });
                rx.await.unwrap();
            })
            .await;
        let (_, rows) = buf.parse();
        let want = [
            ("ch-a", "connect_failed"),
            ("ch-a", "timed_out"),
            ("ch-a", "server_error"),
            ("ch-a", "rate_limited"),
            ("ch-b", "timed_out"),
        ];
        assert_eq!(rows.len(), want.len());
        for (v, (ch, rs)) in rows.iter().zip(want) {
            assert_eq!(v["event"], "gateway_channel_failed");
            assert_eq!(v["channel"], ch);
            assert_eq!(v["model"], "m1");
            assert_eq!(v["reason"], rs);
        }
    }
    #[tokio::test]
    async fn json_report_logs_faults_without_secrets() {
        use relay_gateway::{Fault, Report, Stage};
        let buf = LogBuf::default();
        let rep = super::JsonReport::new(buf.clone());
        let cases = [
            (
                Stage::Upstream,
                "\"reason=unregistered_channel channel=ch-u model=m1\"",
                "upstream",
                "unregistered_channel",
                Some("ch-u"),
            ),
            (
                Stage::Prices,
                "\"reason=zero_price channel=ch-z model=m1\"",
                "prices",
                "zero_price",
                Some("ch-z"),
            ),
            (
                Stage::Upstream,
                "FirstByteTimeout",
                "upstream",
                "timed_out",
                None,
            ),
            (
                Stage::Upstream,
                "Connect(e)",
                "upstream",
                "connect_failed",
                None,
            ),
            (
                Stage::Upstream,
                "ResponseHead(e)",
                "upstream",
                "response_head_failed",
                None,
            ),
            (Stage::Hold, "Storage(db)", "hold", "storage_error", None),
            (
                Stage::Authenticate,
                "Bearer sk-secret-tok postgres://u:pw@h/db",
                "authenticate",
                "internal_fault",
                None,
            ),
        ];
        super::CURRENT_MODEL
            .scope("m1".into(), async {
                for (stage, det, ..) in cases {
                    rep.fault(&Fault {
                        stage,
                        request: Some(fixtures::request("r1")),
                        account: Some(fixtures::account("a1")),
                        attempts: 1,
                        detail: det.into(),
                    });
                }
            })
            .await;
        let (raw, rows) = buf.parse();
        for s in ["sk-secret-tok", "Bearer", "postgres://", ":pw@"] {
            assert!(!raw.contains(s), "{raw}");
        }
        assert_eq!(rows.len(), cases.len());
        for (v, (_, _, st, k, ch)) in rows.iter().zip(cases) {
            assert_eq!(v["event"], "gateway_fault");
            assert_eq!(v["stage"], st);
            assert_eq!(v["error_kind"], k);
            assert_eq!(v["channel"].as_str(), ch);
            assert_eq!(v["model"], "m1");
        }
    }
    #[test]
    fn json_report_logs_usage_and_settlement_events() {
        use relay_gateway::{MeterFailed, Report, Shortfall, UsageUnreadableRatio};
        use runtime::events::{ActualCost, SettlementCapped, UsageUnreadable};
        let buf = LogBuf::default();
        let rep = super::JsonReport::new(buf.clone());
        let (req, acc, key, at) = (
            fixtures::request("r1"),
            fixtures::account("a1"),
            fixtures::key("k1"),
            fixtures::at(7),
        );
        let held = fixtures::usd(9);
        rep.usage_unreadable(&UsageUnreadable {
            request: req.clone(),
            account: acc.clone(),
            key: key.clone(),
            held,
            at,
        });
        rep.usage_unreadable_ratio(&UsageUnreadableRatio {
            decided: 2,
            unreadable: 1,
            window: 2,
            ratio_num: 1,
            ratio_den: 2,
            at,
        });
        rep.settlement_capped(
            &SettlementCapped {
                request: req.clone(),
                account: acc.clone(),
                key: key.clone(),
                held,
                actual: ActualCost::Overflow,
                at,
            },
            Shortfall::Overflow,
        );
        rep.meter_failed(&MeterFailed {
            request: req,
            account: acc,
            key,
            held,
            at,
        });
        let (_, rows) = buf.parse();
        let evs: Vec<_> = rows.iter().map(|v| v["event"].as_str()).collect();
        assert_eq!(
            evs,
            [
                Some("gateway_usage_unreadable"),
                Some("gateway_usage_unreadable_ratio"),
                Some("gateway_settlement_capped"),
                Some("gateway_meter_failed")
            ]
        );
    }
    #[test]
    fn bearer_key_extracts_valid_bearer_token() {
        use axum::http::header::AUTHORIZATION;
        let mut h = HeaderMap::new();
        assert_eq!(super::bearer_key(&h), None);
        h.insert(AUTHORIZATION, HeaderValue::from_static("Basic abc"));
        assert_eq!(super::bearer_key(&h), None);
        h.insert(AUTHORIZATION, HeaderValue::from_static("Bearer "));
        assert_eq!(super::bearer_key(&h), None);
        h.insert(AUTHORIZATION, HeaderValue::from_static("Bearer sk-demo-1"));
        assert_eq!(super::bearer_key(&h), Some("sk-demo-1"));
    }
}

#[cfg(test)]
mod tracked_task_tests {
    use super::{ActiveTasks, Spawn};
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::sync::Arc;
    use std::time::Duration;

    #[tokio::test]
    async fn tracked_tasks_drain_and_close_admission() {
        let tasks = ActiveTasks::default();
        let completed = Arc::new(AtomicBool::new(false));
        let done = Arc::clone(&completed);
        tasks.spawn(async move {
            tokio::time::sleep(Duration::from_millis(20)).await;
            done.store(true, Ordering::SeqCst);
        });
        assert_eq!(tasks.0.lock().unwrap().tasks.len(), 1);
        tokio::time::timeout(Duration::from_secs(1), tasks.drain())
            .await
            .unwrap();
        assert!(completed.load(Ordering::SeqCst));
        let (tx, rx) = tokio::sync::oneshot::channel();
        tasks.spawn(async move {
            let _ = tx.send(());
        });
        assert!(tokio::time::timeout(Duration::from_secs(1), rx)
            .await
            .unwrap()
            .is_err());
    }

    #[tokio::test]
    async fn tracked_tasks_abort_and_close_admission() {
        let tasks = ActiveTasks::default();
        let (started, ready) = tokio::sync::oneshot::channel();
        let (tx, rx) = tokio::sync::oneshot::channel::<()>();
        tasks.spawn(async move {
            let _ = started.send(());
            std::future::pending::<()>().await;
            let _ = tx.send(());
        });
        tokio::time::timeout(Duration::from_secs(1), ready)
            .await
            .unwrap()
            .unwrap();
        tasks.abort_all();
        assert!(tokio::time::timeout(Duration::from_secs(1), rx)
            .await
            .unwrap()
            .is_err());
        let (tx, rx) = tokio::sync::oneshot::channel();
        tasks.spawn(async move {
            let _ = tx.send(());
        });
        assert!(rx.await.is_err());
    }

    #[tokio::test]
    async fn tracked_tasks_prunes_finished_and_retains_running_on_spawn() {
        let tasks = ActiveTasks::default();
        let (done_tx, done_rx) = tokio::sync::oneshot::channel();
        tasks.spawn(async move {
            let _ = done_tx.send(());
        });
        tokio::time::timeout(Duration::from_secs(1), done_rx)
            .await
            .unwrap()
            .unwrap();
        tokio::time::timeout(Duration::from_secs(1), async {
            loop {
                if tasks.0.lock().unwrap().tasks[0].is_finished() {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(1)).await;
            }
        })
        .await
        .unwrap();
        let (started_tx, started_rx) = tokio::sync::oneshot::channel();
        let (abort_tx, abort_rx) = tokio::sync::oneshot::channel::<()>();
        tasks.spawn(async move {
            let _ = started_tx.send(());
            std::future::pending::<()>().await;
            let _ = abort_tx.send(());
        });
        tokio::time::timeout(Duration::from_secs(1), started_rx)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(tasks.0.lock().unwrap().tasks.len(), 1);
        let (third_tx, third_rx) = tokio::sync::oneshot::channel();
        tasks.spawn(async move {
            let _ = third_tx.send(());
        });
        tokio::time::timeout(Duration::from_secs(1), third_rx)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(tasks.0.lock().unwrap().tasks.len(), 2);
        tasks.abort_all();
        assert!(tokio::time::timeout(Duration::from_secs(1), abort_rx)
            .await
            .unwrap()
            .is_err());
    }
}

#[cfg(test)]
mod tracked_compensation_tests {
    use super::{
        compensate_release, ActiveTasks, ChannelFailed, Fault, HoldExpiredReleased, MeterFailed,
        NoLimitReport, Report, SettlementCapped, Shortfall, Stage, TrackedSpawn, UsageUnreadable,
    };
    use crate::billing::{connect_with_pool, scope_active_hold, ActiveHolds, PersistingWallet};
    use crate::fixtures::{self, usd};
    use ::billing::errors::{BillingRejection, WalletError};
    use ::billing::model::{HoldId, KeyCap, PendingHold, PricingBasis};
    use ::billing::ports::Wallet;
    use kernel::model::{AccountId, Currency, KeyId, Money, RequestId, SignedMoney, UnixMillis};
    use relay_gateway::{Spawn, UsageUnreadableRatio};
    use std::future::{ready, Future};
    use std::num::NonZeroU32;
    use std::sync::atomic::{AtomicBool, AtomicU32, Ordering};
    use std::sync::{Arc, Mutex};
    use std::time::{Duration, Instant};

    #[derive(Default)]
    struct CaptureReport(Mutex<Vec<Fault>>);
    impl CaptureReport {
        fn take(&self) -> Vec<Fault> {
            std::mem::take(&mut *self.0.lock().unwrap())
        }
    }
    impl Report for CaptureReport {
        fn usage_unreadable(&self, _: &UsageUnreadable) {}
        fn usage_unreadable_ratio(&self, _: &UsageUnreadableRatio) {}
        fn settlement_capped(&self, _: &SettlementCapped, _: Shortfall) {}
        fn meter_failed(&self, _: &MeterFailed) {}
        fn channel_failed(&self, _: &ChannelFailed) {}
        fn fault(&self, fault: &Fault) {
            self.0.lock().unwrap().push(fault.clone());
        }
        fn hold_expired_released(&self, _: &HoldExpiredReleased) {}
    }

    type PgRaw = Arc<billing_postgres::PostgresWallet<crate::billing::SystemClock>>;
    struct TestEnv(String, sqlx::PgPool, sqlx::PgPool, PgRaw);
    impl TestEnv {
        async fn open(tag: &str, acc: &AccountId, credit: u64) -> Option<Self> {
            let Some(url) = std::env::var("DATABASE_URL").ok().filter(|u| !u.is_empty()) else {
                assert!(std::env::var_os("CI").is_none(), "DATABASE_URL required");
                return None;
            };
            let sc = format!("relay_chat_{tag}_{}", std::process::id());
            let adm = sqlx::PgPool::connect(&url).await.unwrap();
            exec_sql(&adm, &format!("DROP SCHEMA IF EXISTS {sc} CASCADE")).await;
            exec_sql(&adm, &format!("CREATE SCHEMA {sc}")).await;
            let sep = if url.contains('?') { '&' } else { '?' };
            let scoped = format!("{url}{sep}options=-c%20search_path%3D{sc}");
            let (raw, pool) = connect_with_pool(&scoped).await.unwrap();
            raw.open_account(acc, Currency::Usd).await.unwrap();
            raw.credit(acc, &fixtures::credit(format!("{tag}-c")), usd(credit))
                .await
                .unwrap();
            Some(Self(sc, adm, pool, Arc::new(raw)))
        }
        async fn bal(&self, acc: &AccountId) -> i64 {
            self.3
                .balance(acc, Currency::Usd)
                .await
                .unwrap()
                .minor_units
        }
        async fn hold_state(&self, acc: &AccountId, req: &RequestId) -> String {
            sqlx::query_scalar("SELECT state FROM holds WHERE account = $1 AND request = $2")
                .bind(&acc.0)
                .bind(&req.0)
                .fetch_one(&self.2)
                .await
                .unwrap()
        }
        async fn hold_count(&self, acc: &AccountId, req: &RequestId) -> i64 {
            sqlx::query_scalar("SELECT COUNT(*) FROM holds WHERE account = $1 AND request = $2")
                .bind(&acc.0)
                .bind(&req.0)
                .fetch_one(&self.2)
                .await
                .unwrap()
        }
        async fn close(self) {
            self.2.close().await;
            exec_sql(
                &self.1,
                &format!("DROP SCHEMA IF EXISTS {} CASCADE", self.0),
            )
            .await;
            self.1.close().await;
        }
    }

    async fn exec_sql(pool: &sqlx::PgPool, sql: &str) {
        sqlx::query(sqlx::AssertSqlSafe(sql.to_owned()))
            .execute(pool)
            .await
            .unwrap();
    }

    fn tracked_pair<R>(
        raw: &PgRaw,
        rep: &Arc<R>,
        ts: &ActiveTasks,
    ) -> (ActiveHolds, PersistingWallet, TrackedSpawn<R>) {
        let act = ActiveHolds::default();
        let gated = PersistingWallet::new(Arc::clone(raw), act.clone()).with_tasks(ts.clone());
        let sp = TrackedSpawn(
            ts.clone(),
            gated.clone(),
            Arc::clone(rep),
            NonZeroU32::new(3).unwrap(),
            Duration::from_millis(10),
        );
        (act, gated, sp)
    }

    async fn dispatch_upstream() -> (relay_http::HttpUpstream, tokio::task::JoinHandle<()>) {
        use axum::{http::StatusCode, routing::post, Router};

        use relay_http::{ChannelEndpoint, HttpUpstream, Timeouts, UpstreamKey, UpstreamUrl};

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let endpoint = |path: &str| {
            let url = UpstreamUrl::parse(&format!("http://{addr}/{path}")).unwrap();
            ChannelEndpoint::new(url, UpstreamKey::new("test").unwrap())
        };
        let channels = [
            (
                fixtures::channel("lookup"),
                endpoint("ok").with_usage_lookup().unwrap(),
            ),
            (
                fixtures::channel("rejected"),
                endpoint("reject").with_usage_lookup().unwrap(),
            ),
            (fixtures::channel("plain"), endpoint("ok")),
        ];
        let upstream = HttpUpstream::from_channels(channels, Timeouts::DEFAULT).unwrap();
        let app = Router::new()
            .route("/ok", post(|| async { StatusCode::OK }))
            .route(
                "/reject",
                post(|| async { StatusCode::SERVICE_UNAVAILABLE }),
            );
        let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        (upstream, server)
    }

    fn dispatch_basis(channel: &str) -> PricingBasis {
        let prices = fixtures::prices(2, 1, 10);
        fixtures::stable_basis(
            fixtures::channel(channel),
            fixtures::model("gpt"),
            fixtures::price("v1"),
            prices,
            fixtures::at(10),
        )
    }

    async fn confirmation_store(
        env: &TestEnv,
    ) -> (crate::billing::InstanceLock, crate::billing::FencedWallet) {
        use crate::billing::InstanceLock;
        let url = std::env::var("DATABASE_URL").unwrap();
        let sep = if url.contains('?') { '&' } else { '?' };
        let scoped = format!("{url}{sep}options=-c%20search_path%3D{}", env.0);
        let lease = InstanceLock::try_acquire(&scoped, InstanceLock::DEFAULT_TTL)
            .await
            .unwrap()
            .unwrap();
        let fenced = lease.connect_wallet().await.unwrap();
        exec_sql(
            &env.2,
            "CREATE FUNCTION skip_confirmation() RETURNS trigger LANGUAGE plpgsql AS $$
            BEGIN RETURN NULL; END; $$",
        )
        .await;
        exec_sql(&env.2, "CREATE TRIGGER skip_confirmation BEFORE UPDATE OF accepted ON relay_dispatches
            FOR EACH ROW WHEN (OLD.request='missing' AND NEW.accepted) EXECUTE FUNCTION skip_confirmation()").await;

        (lease, fenced)
    }

    async fn reserved_models(pool: &sqlx::PgPool) -> crate::LocalRoutes {
        let channel = serde_json::from_value(serde_json::json!({
            "channel":"worker", "url":"http://127.0.0.1:1/v1/chat/completions",
            "models":{"pilot":"loaded"}, "local_engine":true
        }))
        .unwrap();
        crate::Config {
            listen: "127.0.0.1:0".parse().unwrap(),
            admin: None,
            database: None,
            upstream: None,
            channels: vec![channel],
            models: vec![],
            pricing: None,
        }
        .local_routes(pool.clone())
        .await
        .unwrap()
    }

    #[tokio::test]
    async fn missing_grant_cannot_turn_a_reserved_model_into_an_external_route() {
        use crate::local::Decision;
        let Some(env) = TestEnv::open("no_grant", &fixtures::account("local"), 10).await else {
            return;
        };
        crate::catalog::from_pool(env.2.clone()).await.unwrap();
        let routes = reserved_models(&env.2).await;
        let renamed =
            sqlx::query("UPDATE relay_local_grants SET model='previous' WHERE model='pilot'")
                .execute(&env.2)
                .await
                .unwrap();
        assert_eq!(renamed.rows_affected(), 1);
        assert!(matches!(
            routes.resolve(&fixtures::model("pilot")).await.unwrap(),
            Decision::Denied
        ));
        assert!(matches!(
            routes.resolve(&fixtures::model("gpt")).await.unwrap(),
            Decision::External
        ));
        env.close().await;
    }

    #[tokio::test]
    async fn dispatch_confirms_success_and_reports_a_missing_update() {
        use super::{ChatServices, StaticPrices};
        use crate::identity::{KeyService, WalletAccounts};
        use identity_postgres::{PostgresKeys, SystemClock};
        use relay_gateway::{Dispatch, Services};
        use relay_openai::OpenAiChat;

        let account = fixtures::account("dispatch");
        let Some(env) = TestEnv::open("confirm", &account, 200).await else {
            return;
        };
        let (lease, fenced) = confirmation_store(&env).await;
        let raw = fenced.wallet();
        let keys = KeyService::new(
            PostgresKeys::new(env.2.clone()),
            SystemClock,
            WalletAccounts::new(Arc::clone(&raw)),
        );
        let wallet = PersistingWallet::fenced(&fenced, ActiveHolds::default());
        let (upstream, server) = dispatch_upstream().await;
        let model = crate::ModelConfig {
            id: "gpt".into(),
            max_output_tokens: 128,
            input_minor: 2,
            cached_minor: 1,
            output_minor: 10,
        };
        let service = ChatServices::new(
            Arc::new(keys),
            Arc::clone(&raw),
            OpenAiChat::new([model.limit()]).unwrap(),
            upstream,
            StaticPrices::new(&[model]),
            NoLimitReport,
            CaptureReport::default(),
        );
        let pilot = fixtures::model("pilot");
        let external = fixtures::model("gpt");
        assert!(!service.self_hosted(&pilot));
        let service = service.with_local_routes(reserved_models(&env.2).await);
        assert!(service.self_hosted(&pilot));
        assert!(!service.self_hosted(&external));
        let service = service.with_persisting(wallet, ActiveTasks::default());
        assert!(service.self_hosted(&pilot));
        assert!(!service.self_hosted(&external));

        for (name, channel, status, accepted) in [
            ("accepted", "lookup", 200, Some(true)),
            ("rejected", "rejected", 503, Some(false)),
            ("no-lookup", "plain", 200, None),
            ("missing", "lookup", 200, Some(false)),
        ] {
            let request = fixtures::request(name);
            let key = fixtures::key("dispatch-key");
            let hold = raw
                .hold(&account, &request, &key, None, usd(10))
                .await
                .unwrap();
            let basis = dispatch_basis(channel);
            let attempt = Dispatch {
                account: &account,
                request: &request,
                hold: &hold,
                channel: &basis.channel,
                basis: &basis,
                upstream_model: &basis.model,
            };
            let reply = service
                .dispatch(attempt, b"{}".to_vec(), false)
                .await
                .unwrap();
            assert_eq!(reply.status, status);
            let row: (bool, bool) = sqlx::query_as(
                "SELECT lookup_required, accepted FROM relay_dispatches
                 WHERE account=$1 AND request=$2 AND hold_token=$3",
            )
            .bind(&account.0)
            .bind(&request.0)
            .bind(&hold.0)
            .fetch_one(&env.2)
            .await
            .unwrap();
            assert_eq!(row.0, accepted.is_some(), "{name}");
            if let Some(expected) = accepted {
                assert_eq!(row.1, expected, "{name}");
            }
            let faults = service.report().take();
            if name == "missing" {
                assert_eq!(faults.len(), 1);
                assert_eq!(faults[0].stage, Stage::Upstream);
                assert_eq!(faults[0].request.as_ref(), Some(&request));
                assert_eq!(faults[0].account.as_ref(), Some(&account));
                assert_eq!(faults[0].attempts, 1);
                assert_eq!(faults[0].detail, "reason=attempt_confirmation_failed");
            } else {
                assert_eq!(faults, [], "{name}");
            }
        }
        server.abort();
        lease.release().await;
        env.close().await;
    }

    async fn install_release_gate(pool: &sqlx::PgPool) {
        for sql in [
            "CREATE SEQUENCE release_calls_seq",
            "CREATE TABLE release_limit (lim BIGINT NOT NULL)",
            "INSERT INTO release_limit VALUES (1)",
            "CREATE FUNCTION gate_release() RETURNS trigger LANGUAGE plpgsql AS $fn$ \
             DECLARE cur BIGINT; lim BIGINT; \
             BEGIN \
                 cur := nextval('release_calls_seq'); \
                 SELECT release_limit.lim INTO lim FROM release_limit; \
                 IF cur <= lim THEN RAISE EXCEPTION 'injected release failure %', cur; END IF; \
                 RETURN NEW; \
             END; $fn$",
            "CREATE TRIGGER gate_release BEFORE UPDATE ON holds \
             FOR EACH ROW EXECUTE FUNCTION gate_release()",
        ] {
            exec_sql(pool, sql).await;
        }
    }

    async fn drain_bounded(ts: &ActiveTasks) {
        tokio::time::timeout(Duration::from_secs(5), ts.drain())
            .await
            .unwrap();
    }

    async fn run_closed_spawn<R: Report + Send + Sync + 'static>(
        gated: &PersistingWallet,
        sp: &TrackedSpawn<R>,
        ts: &ActiveTasks,
        acc: &AccountId,
        req: &RequestId,
        key: &KeyId,
        amt: u64,
    ) {
        scope_active_hold(async {
            let _ = gated.hold(acc, req, key, None, usd(amt)).await.unwrap();
            ts.abort_all();
            sp.spawn(async {});
        })
        .await;
        drain_bounded(ts).await;
    }

    #[tokio::test]
    async fn tracked_admission_gate_and_release_compensation() {
        let (a, k) = (fixtures::account("c-a"), fixtures::key("c-k"));
        let Some(env) = TestEnv::open("comp", &a, 100).await else {
            return;
        };
        let ts = ActiveTasks::default();
        let (act, gated, sp) = tracked_pair(&env.3, &Arc::new(NoLimitReport), &ts);
        let t0 = Instant::now();
        sp.sleep(Duration::from_millis(20)).await;
        assert_eq!(format!("{sp:?}"), "TrackedSpawn(..)");
        assert_eq!(format!("{:?}", sp.clone()), "TrackedSpawn(..)");
        assert!(t0.elapsed() >= Duration::from_millis(15));
        let [r0, r1, r2] = ["c-r0", "c-r1", "c-r2"].map(fixtures::request);
        let (ok_tx, ok_rx) = tokio::sync::oneshot::channel();
        scope_active_hold(async {
            let h0 = gated.hold(&a, &r0, &k, None, usd(10)).await.unwrap();
            let (raw_ok, a_ok, r_ok) = (Arc::clone(&env.3), a.clone(), r0.clone());
            sp.spawn(async move {
                raw_ok.release(&a_ok, &r_ok, &h0).await.unwrap();
                let _ = ok_tx.send(());
            });
            assert_eq!(ts.0.lock().unwrap().admitting, 0);
        })
        .await;
        ok_rx.await.unwrap();
        assert_eq!(env.bal(&a).await, 100);
        let ran = Arc::new(AtomicBool::new(false));
        let bg = Arc::clone(&ran);
        scope_active_hold(async {
            let _ = gated.hold(&a, &r1, &k, None, usd(40)).await.unwrap();
            assert_eq!(env.bal(&a).await, 60);
            ts.abort_all();
            sp.spawn(async move {
                bg.store(true, Ordering::SeqCst);
            });
            assert!(!ts.0.lock().unwrap().tasks.is_empty());
        })
        .await;
        drain_bounded(&ts).await;
        assert!(!ran.load(Ordering::SeqCst) && !act.contains(&a, &r1) && env.bal(&a).await == 100);
        assert_eq!(env.hold_state(&a, &r1).await, "released");
        assert!(gated.hold(&a, &r2, &k, None, usd(10)).await.is_err());
        assert_eq!(env.hold_count(&a, &r2).await, 0);
        env.close().await;
    }

    #[tokio::test]
    async fn tracked_compensation_retries_storage_errors_and_reports_faults() {
        let (a, k) = (fixtures::account("rt-a"), fixtures::key("rt-k"));
        let Some(env) = TestEnv::open("retry", &a, 200).await else {
            return;
        };
        let [r1, r2, r3] = ["rt-r1", "rt-r2", "rt-r3"].map(fixtures::request);
        install_release_gate(&env.2).await;
        let rep = Arc::new(CaptureReport::default());
        let calls = || async {
            sqlx::query_scalar::<_, i64>("SELECT last_value FROM release_calls_seq")
                .fetch_one(&env.2)
                .await
                .unwrap()
        };

        let ts1 = ActiveTasks::default();
        let (act1, gated1, sp1) = tracked_pair(&env.3, &rep, &ts1);
        run_closed_spawn(&gated1, &sp1, &ts1, &a, &r1, &k, 40).await;
        assert_eq!(calls().await, 2);
        assert_eq!(env.hold_state(&a, &r1).await, "released");
        assert!(!act1.contains(&a, &r1) && env.bal(&a).await == 200);
        assert_eq!(rep.take(), []);

        exec_sql(&env.2, "SELECT setval('release_calls_seq', 1, false)").await;
        exec_sql(&env.2, "UPDATE release_limit SET lim = 99").await;
        let ts2 = ActiveTasks::default();
        let (act2, gated2, sp2) = tracked_pair(&env.3, &rep, &ts2);
        run_closed_spawn(&gated2, &sp2, &ts2, &a, &r2, &k, 30).await;
        let faults2 = rep.take();
        assert_eq!(calls().await, 3);
        assert_eq!(env.hold_state(&a, &r2).await, "open");
        assert!(!act2.contains(&a, &r2) && faults2.len() == 1);
        assert_eq!(faults2[0].stage, Stage::Release);
        assert_eq!(faults2[0].account.as_ref(), Some(&a));
        assert_eq!(faults2[0].request.as_ref(), Some(&r2));
        assert_eq!(faults2[0].attempts, 3);
        assert!(faults2[0].detail.contains("compensation_release_failed"));

        exec_sql(&env.2, "DROP TRIGGER gate_release ON holds").await;
        let ts3 = ActiveTasks::default();
        let (_, gated3, sp3) = tracked_pair(&env.3, &rep, &ts3);
        scope_active_hold(async {
            let h3 = gated3.hold(&a, &r3, &k, None, usd(20)).await.unwrap();
            env.3.release(&a, &r3, &h3).await.unwrap();
            ts3.abort_all();
            sp3.spawn(async {});
        })
        .await;
        drain_bounded(&ts3).await;
        let faults3 = rep.take();
        assert_eq!(faults3.len(), 1);
        assert_eq!(faults3[0].stage, Stage::Release);
        assert_eq!(faults3[0].account.as_ref(), Some(&a));
        assert_eq!(faults3[0].request.as_ref(), Some(&r3));
        assert_eq!(faults3[0].attempts, 1);
        assert!(faults3[0]
            .detail
            .contains("compensation_release_rejected:AlreadyReleased"));
        env.close().await;
    }

    async fn install_hold_blocker(
        adm: &sqlx::PgPool,
        pool: &sqlx::PgPool,
        lock_id: i64,
    ) -> sqlx::pool::PoolConnection<sqlx::Postgres> {
        let mut locker = adm.acquire().await.unwrap();
        sqlx::query("SELECT pg_advisory_lock($1)")
            .bind(lock_id)
            .execute(&mut *locker)
            .await
            .unwrap();
        for sql in [
            format!(
                "CREATE FUNCTION block_hold_insert() RETURNS trigger LANGUAGE plpgsql AS $fn$ \
                 BEGIN PERFORM pg_advisory_lock({lock_id}); PERFORM pg_advisory_unlock({lock_id}); \
                 RETURN NEW; END; $fn$"
            ),
            String::from(
                "CREATE TRIGGER block_hold_insert BEFORE INSERT ON holds \
                 FOR EACH ROW EXECUTE FUNCTION block_hold_insert()",
            ),
        ] {
            exec_sql(pool, &sql).await;
        }
        locker
    }

    async fn wait_for_advisory_waiter(adm: &sqlx::PgPool, lock_id: i64) {
        let objid = i32::try_from(lock_id).unwrap();
        tokio::time::timeout(Duration::from_secs(5), async {
            loop {
                let waiting: bool = sqlx::query_scalar(
                    "SELECT EXISTS(SELECT 1 FROM pg_locks \
                     WHERE locktype = 'advisory' AND objid = $1 AND NOT granted)",
                )
                .bind(objid)
                .fetch_one(adm)
                .await
                .unwrap();
                if waiting {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .unwrap();
    }

    #[tokio::test]
    async fn drain_waits_for_inflight_hold_and_late_compensation() {
        let (a, k) = (fixtures::account("dr-a"), fixtures::key("dr-k"));
        let Some(env) = TestEnv::open("drain_race", &a, 100).await else {
            return;
        };
        let (r1, r2) = (fixtures::request("dr-r1"), fixtures::request("dr-r2"));
        let lock_id = i64::from(std::process::id()) + 700_000;
        let mut locker = install_hold_blocker(&env.1, &env.2, lock_id).await;
        let (ts, rep) = (ActiveTasks::default(), Arc::new(CaptureReport::default()));
        let (act, gated, sp) = tracked_pair(&env.3, &rep, &ts);
        let ran = Arc::new(AtomicBool::new(false));
        let ((held_tx, held_rx), (spawn_go_tx, spawn_go_rx)) = (
            tokio::sync::oneshot::channel(),
            tokio::sync::oneshot::channel(),
        );
        let (gated_h, sp_h, a_h, r1_h, k_h, bg) = (
            gated.clone(),
            sp.clone(),
            a.clone(),
            r1.clone(),
            k.clone(),
            Arc::clone(&ran),
        );
        let hold_task = tokio::spawn(scope_active_hold(async move {
            let _ = gated_h
                .hold(&a_h, &r1_h, &k_h, None, usd(40))
                .await
                .unwrap();
            let _ = held_tx.send(());
            spawn_go_rx.await.unwrap();
            sp_h.spawn(async move {
                bg.store(true, Ordering::SeqCst);
            });
        }));

        wait_for_advisory_waiter(&env.1, lock_id).await;
        assert_eq!(ts.0.lock().unwrap().admitting, 1);
        assert!(ts.0.lock().unwrap().tasks.is_empty());

        let (drain_done_tx, mut drain_done_rx) = tokio::sync::oneshot::channel();
        let ts_d = ts.clone();
        let drain_task = tokio::spawn(async move {
            ts_d.drain().await;
            let _ = drain_done_tx.send(());
        });
        tokio::time::timeout(Duration::from_secs(2), async {
            while !ts.0.lock().unwrap().closed {
                tokio::time::sleep(Duration::from_millis(2)).await;
            }
        })
        .await
        .unwrap();
        tokio::time::sleep(Duration::from_millis(30)).await;
        assert!(drain_done_rx.try_recv().is_err());
        assert!(gated.hold(&a, &r2, &k, None, usd(10)).await.is_err());
        assert_eq!(env.hold_count(&a, &r2).await, 0);

        sqlx::query("SELECT pg_advisory_unlock($1)")
            .bind(lock_id)
            .execute(&mut *locker)
            .await
            .unwrap();
        drop(locker);
        tokio::time::timeout(Duration::from_secs(5), held_rx)
            .await
            .unwrap()
            .unwrap();
        tokio::time::sleep(Duration::from_millis(30)).await;
        assert!(drain_done_rx.try_recv().is_err());
        assert!(ts.0.lock().unwrap().tasks.is_empty());

        spawn_go_tx.send(()).unwrap();
        tokio::time::timeout(Duration::from_secs(5), drain_done_rx)
            .await
            .unwrap()
            .unwrap();
        drain_task.await.unwrap();
        hold_task.await.unwrap();

        assert!(!ran.load(Ordering::SeqCst) && !act.contains(&a, &r1));
        assert!(ts.0.lock().unwrap().tasks.is_empty() && ts.0.lock().unwrap().admitting == 0);
        assert_eq!(env.bal(&a).await, 100);
        assert_eq!(env.hold_state(&a, &r1).await, "released");
        assert_eq!(rep.take(), []);
        env.close().await;
    }

    struct FlakyReleaseWallet(AtomicU32);
    impl Wallet for FlakyReleaseWallet {
        type Error = &'static str;
        fn balance(
            &self,
            _: &AccountId,
            _: Currency,
        ) -> impl Future<Output = Result<SignedMoney, WalletError<Self::Error>>> + Send {
            ready(Err(WalletError::Storage("unused")))
        }
        fn held(
            &self,
            _: &AccountId,
            _: &RequestId,
        ) -> impl Future<Output = Result<Money, WalletError<Self::Error>>> + Send {
            ready(Err(WalletError::Storage("unused")))
        }
        fn spent(
            &self,
            _: &KeyId,
            _: Currency,
            _: UnixMillis,
        ) -> impl Future<Output = Result<Money, WalletError<Self::Error>>> + Send {
            ready(Err(WalletError::Storage("unused")))
        }
        fn hold(
            &self,
            _: &AccountId,
            _: &RequestId,
            _: &KeyId,
            _: Option<KeyCap>,
            _: Money,
        ) -> impl Future<Output = Result<HoldId, WalletError<Self::Error>>> + Send {
            ready(Err(WalletError::Storage("unused")))
        }
        fn settle(
            &self,
            _: &AccountId,
            _: &RequestId,
            _: &HoldId,
            _: Money,
            _: &PricingBasis,
        ) -> impl Future<Output = Result<(), WalletError<Self::Error>>> + Send {
            ready(Err(WalletError::Storage("unused")))
        }
        fn release(
            &self,
            _: &AccountId,
            _: &RequestId,
            _: &HoldId,
        ) -> impl Future<Output = Result<(), WalletError<Self::Error>>> + Send {
            ready(if self.0.fetch_add(1, Ordering::SeqCst) == 0 {
                Err(WalletError::Storage("transient"))
            } else {
                Err(WalletError::Rejected(BillingRejection::AlreadyReleased))
            })
        }
        fn open_holds_created_before(
            &self,
            _: UnixMillis,
        ) -> impl Future<Output = Result<Vec<PendingHold>, WalletError<Self::Error>>> + Send
        {
            ready(Err(WalletError::Storage("unused")))
        }
    }

    #[tokio::test]
    async fn compensate_release_treats_already_released_after_retry_as_ok() {
        let w = FlakyReleaseWallet(AtomicU32::new(0));
        let rep = CaptureReport::default();
        let (a, r, h) = (
            fixtures::account("m-a"),
            fixtures::request("m-r"),
            fixtures::hold("m-h"),
        );
        let t0 = Instant::now();
        compensate_release(
            &w,
            &rep,
            (NonZeroU32::new(3).unwrap(), Duration::from_millis(15)),
            (&a, &r, &h),
        )
        .await;
        assert_eq!(w.0.load(Ordering::SeqCst), 2);
        assert!(t0.elapsed() >= Duration::from_millis(10));
        assert_eq!(rep.take(), []);
    }
}

#[cfg(test)]
mod task_observation {
    use super::ActiveTasks;
    use crate::fixtures;
    use std::time::Duration;
    use tokio::time::timeout;

    #[tokio::test(start_paused = true)]
    async fn drain_waits_for_the_last_admission_then_finishes() {
        let tasks = ActiveTasks::default();
        let account = fixtures::account("a");
        let request = fixtures::request("r");
        let permit = tasks.begin_hold(&account, &request).unwrap().unwrap();
        let mut drain = std::pin::pin!(tasks.drain());

        assert!(timeout(Duration::from_millis(30), &mut drain)
            .await
            .is_err());
        assert_eq!(tasks.counts(), (0, 1));
        assert!(tasks
            .begin_hold(&account, &fixtures::request("later"))
            .unwrap()
            .is_none());

        drop(permit);
        timeout(Duration::from_secs(1), &mut drain).await.unwrap();
        assert_eq!(tasks.counts(), (0, 0));
    }

    #[tokio::test(start_paused = true)]
    async fn reading_counters_does_not_close_admission() {
        let tasks = ActiveTasks::default();
        assert_eq!(tasks.counts(), (0, 0));
        let a = fixtures::account("a");
        let r = fixtures::request("r");
        let permit = tasks.begin_hold(&a, &r).unwrap().unwrap();
        assert!(tasks.begin_hold(&a, &r).is_err());
        assert_eq!(tasks.counts(), (0, 1));
        drop(permit);
        let (tx, rx) = tokio::sync::oneshot::channel::<()>();
        assert!(tasks
            .try_spawn(async move {
                let _ = rx.await;
            })
            .is_ok());
        assert_eq!(tasks.counts(), (1, 0));
        drop(tx);
        timeout(Duration::from_secs(1), tasks.drain())
            .await
            .unwrap();
        assert!(tasks.begin_hold(&a, &r).unwrap().is_none());
        assert_eq!(tasks.counts(), (0, 0));
    }
}

#[tokio::test]
async fn closing_admission_preserves_in_flight_counts_until_drop() {
    let tasks = ActiveTasks::default();
    let a = AccountId::new("a".into());
    let r = RequestId::new("r".into());
    let permit = tasks.begin_hold(&a, &r).unwrap().unwrap();
    tasks.close();
    assert_eq!(tasks.counts(), (0, 1));
    assert!(tasks
        .begin_hold(&a, &RequestId::new("later".into()))
        .unwrap()
        .is_none());
    assert!(tasks.try_spawn(async {}).is_err());
    drop(permit);
    assert_eq!(tasks.counts(), (0, 0));
}
