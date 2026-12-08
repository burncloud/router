//! `OpenAI` `POST /v1/chat/completions` 路由装配：按 [`Routes`] 查真实目录，再交给 [`RelayGateway`]、[`OpenAiChat`] 与 [`HttpUpstream`] 转发与结算。

use std::borrow::Cow;
use std::collections::{HashMap, HashSet, VecDeque};
use std::fs;
use std::future::{ready, Future};
use std::io::{self, Write};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::{Mutex, MutexGuard, PoisonError};
use std::{
    convert::Infallible, fmt, num::NonZeroU32, num::NonZeroUsize, sync::Arc, time::Duration,
};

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
use serde::{Deserialize, Serialize};
use sha2::{Digest as _, Sha256};
use supply::ports::Listings;
use supply_postgres::PostgresCatalog;

pub(crate) use crate::billing::{scope_active_hold, take_pending_hold_guard};
use crate::billing::{ActiveHolds, ActiveWallet, LeaseGuard, SystemClock};
use crate::catalog::{RouteError, Routes};
use crate::{admin, identity::KeyService, ModelConfig};

pub use crate::billing::FencedWallet;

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
enum LogSink<W> {
    Sync(Mutex<W>),
    Async(std::sync::mpsc::SyncSender<String>),
}
/// 面向生产运行时的结构化事件报告：把故障、过期释放、读不出用量等事件写为单行 JSON，不打印任何凭证。
pub struct JsonReport<W>(Arc<LogSink<W>>);
/// 将结构化事件报告非阻塞写向标准错误的默认类型别名。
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
    /// 创建通过有界队列与后台线程非阻塞写向标准错误的结构化事件报告。
    #[must_use]
    pub fn stderr() -> Self {
        Self::spawn_writer(std::io::stderr())
    }
}
impl<W: Write + Send + 'static> JsonReport<W> {
    /// 创建写向指定输出流的结构化事件报告。
    #[must_use]
    pub fn with_writer(writer: W) -> Self {
        Self(Arc::new(LogSink::Sync(Mutex::new(writer))))
    }
    fn spawn_writer(mut writer: W) -> Self {
        let (tx, rx) = std::sync::mpsc::sync_channel::<String>(1024);
        let _ = std::thread::Builder::new()
            .name(String::from("relay-log"))
            .spawn(move || {
                while let Ok(line) = rx.recv() {
                    let _ = writeln!(writer, "{line}");
                }
            });
        Self(Arc::new(LogSink::Async(tx)))
    }
    fn emit(&self, value: &serde_json::Value) {
        match &*self.0 {
            LogSink::Sync(w) => {
                let mut out = w.lock().unwrap_or_else(PoisonError::into_inner);
                drop(writeln!(out, "{value}"));
            }
            LogSink::Async(tx) => {
                let _ = tx.try_send(value.to_string());
            }
        }
    }
}
macro_rules! json_report_methods { ($($fn:ident($($a:ident: $t:ty),*) => { $($tt:tt)* };)*) => { $(fn $fn(&self, $($a: $t),*) { self.emit(&serde_json::json!({ $($tt)* })); })* }; }
impl<W: Write + Send + 'static> Report for JsonReport<W> {
    json_report_methods! {
        usage_unreadable(e: &UsageUnreadable) => { "event": "usage_unreadable", "request": e.request.0, "account": e.account.0, "held": e.held.minor_units, "at": e.at.0 };
        usage_unreadable_ratio(e: &relay_gateway::UsageUnreadableRatio) => { "event": "usage_unreadable_ratio", "decided": e.decided, "unreadable": e.unreadable, "at": e.at.0 };
        settlement_capped(e: &SettlementCapped, shortfall: Shortfall) => { "event": "settlement_capped", "request": e.request.0, "account": e.account.0, "held": e.held.minor_units, "shortfall": format!("{shortfall:?}"), "at": e.at.0 };
        meter_failed(e: &MeterFailed) => { "event": "meter_failed", "request": e.request.0, "account": e.account.0, "held": e.held.minor_units, "at": e.at.0 };
        channel_failed(e: &ChannelFailed) => { "event": "channel_failed", "request": e.request.0, "channel": e.channel.0, "failure": format!("{:?}", e.failure), "at": e.at.0 };
        fault(e: &Fault) => { "event": "fault", "stage": format!("{:?}", e.stage), "request": e.request.as_ref().map(|r| &r.0), "account": e.account.as_ref().map(|a| &a.0), "attempts": e.attempts, "detail": e.detail };
        hold_expired_released(e: &HoldExpiredReleased) => { "event": "hold_expired_released", "hold_id": e.hold.0, "request": e.request.0, "account": e.account.0, "held": e.held.minor_units, "created_at": e.created_at.0, "released_at": e.released_at.0 };
    }
}
/// 在钱包端口外层登记进程内处理中的冻结，并通过作用域把 RAII 守卫移交给后台任务。
pub type TrackedWallet<W> = ActiveWallet<W>;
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
        if let Some(hold) = take_pending_hold_guard() {
            let act = hold.0.clone();
            act.spawn(async move {
                let _hold = hold;
                task.await;
            });
        } else {
            drop(tokio::spawn(task));
        }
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
    wallet: ActiveWallet<PostgresWallet<SystemClock>>,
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
        let wallet = ActiveWallet(wallet, ActiveHolds::default());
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
        let raw = Arc::clone(&self.wallet.0);
        let w = PersistingWallet::new(raw, active, PendingSettlements::default());
        TrackedChatServices(self, w, ActiveTasks::default())
    }
    /// 启用受单实例租约围栏保护的活跃冻结追踪与待补结持久化，确保连接池会话围栏与写前校验共用同一 [`FencedWallet`]。
    #[must_use]
    pub fn with_fenced_holds(
        self,
        fenced: &FencedWallet,
        active: ActiveHolds,
    ) -> TrackedChatServices<L, P, R> {
        self.with_fenced_pending(fenced, active, PendingSettlements::default())
    }
    /// 启用受单实例租约围栏保护的活跃冻结追踪与外部传入的待补结持久化缓冲。
    #[must_use]
    pub fn with_fenced_pending(
        mut self,
        fenced: &FencedWallet,
        active: ActiveHolds,
        pending: PendingSettlements,
    ) -> TrackedChatServices<L, P, R> {
        let w = PersistingWallet::new_fenced(fenced, active.clone(), pending);
        self.wallet = ActiveWallet(fenced.wallet(), active);
        TrackedChatServices(self, w, ActiveTasks::new_fenced(fenced.lease()))
    }
}
macro_rules! impl_dbg {
    ($($t:ty => $s:literal;)*) => {
        $(impl fmt::Debug for $t { fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result { f.write_str($s) } })*
    };
}
impl_dbg!(
    ActiveTasks => "ActiveTasks(..)";
    PendingSettlements => "PendingSettlements(..)";
    PersistingWallet => "PersistingWallet(..)";
);
/// 追踪网关派生的后台转发与结算任务，支持优雅停机排空（`drain`）或在租约失效时原子关闭准入并中止（`abort_all`）。
#[derive(Clone, Default)]
pub struct ActiveTasks(ActiveHolds);
impl ActiveTasks {
    fn new_fenced(lease: LeaseGuard) -> Self {
        let a = ActiveHolds::default();
        a.bind_lease(lease);
        Self(a)
    }
    /// 等待全部已派生的网关后台任务结束。
    pub async fn drain(&self) {
        self.0.drain().await;
    }
    /// 在任务表同一把锁下关闭后续任务准入并中止所有已登记任务（防止冻结后、派生前遇失锁仍启动上游转发）。
    pub fn abort_all(&self) {
        self.0.abort_all();
    }
}
impl Spawn for ActiveTasks {
    fn spawn<F: Future<Output = ()> + Send + 'static>(&self, future: F) {
        let hold = take_pending_hold_guard();
        self.0.spawn(async move {
            let _hold = hold;
            future.await;
        });
    }
    fn sleep(&self, duration: Duration) -> impl Future<Output = ()> + Send {
        tokio::time::sleep(duration)
    }
}
type PgWOut<T> = Result<T, WalletError<PostgresError>>;
type PendingKey = (AccountId, RequestId, HoldId);
type PendingVal = (Money, PricingBasis);
type RawWallet = PostgresWallet<SystemClock>;
type UOpt = Option<UnflushedSettlement>;
type UTx = tokio::sync::mpsc::UnboundedSender<UnflushedSettlement>;
const MAX_REJECTED_HISTORY: usize = 256;
fn push_bounded<T>(buf: &mut VecDeque<T>, item: T, cap: usize) {
    if buf.len() >= cap {
        buf.pop_front();
    }
    buf.push_back(item);
}
static SPOOL_SEQ: AtomicU64 = AtomicU64::new(0);
macro_rules! spool_enum {
    ($s:ident <=> $t:ty { $($v:ident),+ $(,)? }) => {
        #[derive(Clone, Copy, Serialize, Deserialize)]
        #[serde(rename_all = "snake_case")]
        enum $s { $($v,)+ }
        impl From<$t> for $s { fn from(x: $t) -> Self { match x { $(<$t>::$v => Self::$v,)+ } } }
        impl From<$s> for $t { fn from(x: $s) -> Self { match x { $($s::$v => <$t>::$v,)+ } } }
    };
}
spool_enum!(SpoolCurrency <=> Currency { Usd, Cny });
spool_enum!(SpoolCustomer <=> CustomerType { Cheapest, Stable, Quality });
#[derive(Clone, Copy, Serialize, Deserialize)]
struct SpoolMoney(SpoolCurrency, u64);
#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct SpoolEntry(
    [String; 3],
    [String; 3],
    SpoolMoney,
    [[SpoolMoney; 3]; 2],
    (SpoolCustomer, u64),
);
macro_rules! raw_item { ($($tt:tt)*) => { $($tt)* }; }
raw_item! {
    impl SpoolEntry {
        fn from_parts((acct, req, hold): &PendingKey, amt: Money, basis: &PricingBasis) -> Self { let mo = |v: Money| SpoolMoney(v.currency.into(), v.minor_units); let p = [basis.cost, basis.selling].map(|t| [t.input, t.cached_input, t.output].map(mo)); Self([acct.0.clone(), req.0.clone(), hold.0.clone()], [basis.channel.0.clone(), basis.model.0.clone(), basis.price.0.clone()], mo(amt), p, (basis.customer.into(), basis.at.0)) }
        fn into_parts(self) -> (PendingKey, PendingVal) { let mi = |SpoolMoney(c, minor_units)| Money { currency: c.into(), minor_units }; let ([acct, req, hold], [ch, mo, pr]) = (self.0, self.1); let [cost, selling] = self.3.map(|arr| { let [input, cached_input, output] = arr.map(mi); TokenPrices { input, cached_input, output } }); let basis = PricingBasis { channel: ChannelId(ch), model: ModelId(mo), price: SellingPriceVersionId(pr), cost, selling, customer: self.4 .0.into(), at: UnixMillis(self.4 .1) }; ((AccountId(acct), RequestId(req), HoldId(hold)), (mi(self.2), basis)) }
    }
    fn mk_unflushed((a, r, h): &PendingKey, amount: Money, reason: String) -> UnflushedSettlement { UnflushedSettlement { account: a.clone(), request: r.clone(), hold: h.clone(), amount, reason } }
    const SPOOL_LOCK_ATTEMPTS: u32 = 1_000;
    fn sync_dir(dir: &Path) -> io::Result<()> { #[cfg(unix)] { fs::File::open(dir)?.sync_all() } #[cfg(windows)] { use std::os::windows::fs::OpenOptionsExt as _; fs::OpenOptions::new().read(true).write(true).custom_flags(0x0200_0000).open(dir)?.sync_all() } #[cfg(all(not(unix), not(windows)))] { let _ = dir; Err(io::Error::new(io::ErrorKind::Unsupported, "directory sync unsupported")) } }
    fn open_private(path: &Path, read: bool, create_new: bool) -> io::Result<fs::File> { let mut o = fs::OpenOptions::new(); o.read(read).write(true); if create_new { o.create_new(true); } else { o.create(true).truncate(false); } #[cfg(unix)] { use std::os::unix::fs::OpenOptionsExt as _; o.mode(0o600); } o.open(path) }
    fn create_unique_tmp(dir: &Path, stem: &str) -> io::Result<(PathBuf, fs::File)> { let ns = std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).map_or(0, |d| d.as_nanos()); let pid = std::process::id(); for _ in 0..1_024 { let seq = SPOOL_SEQ.fetch_add(1, Ordering::Relaxed); let p = dir.join(format!("{stem}.{pid}.{ns}.{seq}.tmp")); match open_private(&p, false, true) { Ok(f) => return Ok((p, f)), Err(e) if e.kind() == io::ErrorKind::AlreadyExists => {} Err(e) => return Err(e) } } Err(io::Error::new(io::ErrorKind::AlreadyExists, "spool temp collision")) }
    #[cfg(unix)] type DirPin = (PathBuf, Option<fs::File>, (u64, u64));
    #[cfg(not(unix))] type DirPin = (PathBuf, Option<fs::File>, u8);
    #[cfg(unix)] fn pin_spool_dir(dir: PathBuf) -> io::Result<DirPin> { use std::os::unix::fs::{MetadataExt as _, PermissionsExt as _}; let err = |m| io::Error::new(io::ErrorKind::PermissionDenied, m); let lm = fs::symlink_metadata(&dir)?; if !lm.file_type().is_dir() || lm.permissions().mode() & 0o7777 != 0o700 { return Err(err("spool dir permissions invalid")); } let df = fs::File::open(&dir)?; let fm = df.metadata()?; if fm.dev() != lm.dev() || fm.ino() != lm.ino() || fm.permissions().mode() & 0o7777 != 0o700 { return Err(err("spool dir changed")); } let canon = fs::canonicalize(&dir)?; let cm = fs::symlink_metadata(&canon)?; if !cm.file_type().is_dir() || cm.dev() != fm.dev() || cm.ino() != fm.ino() || cm.permissions().mode() & 0o7777 != 0o700 { return Err(err("spool dir canonical mismatch")); } #[cfg(target_os = "linux")] let base = { use std::os::unix::io::AsRawFd as _; drop(dir); PathBuf::from(format!("/proc/self/fd/{}", df.as_raw_fd())) }; #[cfg(not(target_os = "linux"))] let base = { drop(dir); canon.clone() }; let (probe, f) = create_unique_tmp(&base, ".uid")?; let my_uid = f.metadata()?.uid(); drop(f); let _ = fs::remove_file(&probe); if fm.uid() != my_uid { return Err(err("spool dir ownership invalid")); } let trusted = |u: u32| u == 0 || u == my_uid; let chain: Vec<&Path> = canon.ancestors().collect(); for w in chain.windows(2) { let (ch, pa) = (fs::symlink_metadata(w[0])?, fs::symlink_metadata(w[1])?); let pm = pa.permissions().mode(); if !pa.file_type().is_dir() || !trusted(pa.uid()) { return Err(err("spool ancestor untrusted")); } else if pm & 0o1000 != 0 { if !trusted(ch.uid()) { return Err(err("spool sticky child untrusted")); } } else if pm & 0o022 != 0 { return Err(err("spool ancestor writable by others")); } } Ok((base, Some(df), (fm.dev(), fm.ino()))) }
    #[cfg(all(unix, not(target_os = "linux")))] fn check_dir_pin(dir: &Path, id: (u64, u64)) -> io::Result<()> { use std::os::unix::fs::{MetadataExt as _, PermissionsExt as _}; let m = fs::symlink_metadata(dir)?; if m.file_type().is_dir() && (m.dev(), m.ino()) == id && m.permissions().mode() & 0o7777 == 0o700 { Ok(()) } else { Err(io::Error::new(io::ErrorKind::PermissionDenied, "spool dir changed")) } }
    fn create_dir_durable_with(dir: &Path, mut sync: impl FnMut(&Path) -> io::Result<()>) -> io::Result<()> { #[cfg(windows)] let (created, top_parent) = { let (mut created, mut cur) = (Vec::new(), dir); while !cur.try_exists()? { created.push(cur.to_path_buf()); let Some(p) = cur.parent().filter(|q| !q.as_os_str().is_empty()) else { break; }; cur = p; } let tp = created.last().map(PathBuf::as_path).and_then(Path::parent).map(|q| if q.as_os_str().is_empty() { PathBuf::from(".") } else { q.to_path_buf() }); (created, tp) }; #[cfg(unix)] { use std::os::unix::fs::DirBuilderExt as _; fs::DirBuilder::new().recursive(true).mode(0o700).create(dir)?; } #[cfg(not(unix))] fs::create_dir_all(dir)?; let mut dirs: Vec<&Path> = dir.ancestors().map(|p| if p.as_os_str().is_empty() { Path::new(".") } else { p }).collect(); dirs.reverse(); for d in dirs { #[cfg(not(windows))] sync(d)?; #[cfg(windows)] if let Err(e) = sync(d) { if e.kind() == io::ErrorKind::PermissionDenied && d != dir && top_parent.as_deref() != Some(d) && !created.iter().any(|c| c.as_path() == d) { continue; } return Err(e); } } Ok(()) }
    fn create_dir_durable(dir: &Path) -> io::Result<()> { create_dir_durable_with(dir, sync_dir) }
    fn lock_spool(dir: &Path, attempts: u32) -> io::Result<fs::File> { let f = open_private(&dir.join(".spool.lock"), true, false)?; for i in 0..attempts { match f.try_lock() { Ok(()) => return Ok(f), Err(fs::TryLockError::WouldBlock) if i + 1 < attempts => std::thread::sleep(Duration::from_millis(10)), Err(fs::TryLockError::WouldBlock) => break, Err(fs::TryLockError::Error(e)) => return Err(e) } } Err(io::Error::new(io::ErrorKind::WouldBlock, "spool directory locked")) }
    fn spool_file(dir: &Path, (acc, req, hold): &PendingKey) -> PathBuf { let raw = serde_json::to_vec(&[&acc.0, &req.0, &hold.0]).unwrap_or_default(); let mut name = String::with_capacity(37); for b in &Sha256::digest(&raw)[..16] { let _ = fmt::Write::write_fmt(&mut name, format_args!("{b:02x}")); } dir.join(format!("{name}.json")) }
    fn write_spool_file(path: &Path, entry: &SpoolEntry) -> io::Result<()> { if path.try_exists()? { return path.parent().map_or(Ok(()), sync_dir); } else if let Some(p) = path.parent() { if !p.try_exists()? { create_dir_durable(p)?; } } let bytes = serde_json::to_vec(entry).map_err(io::Error::other)?; let (dir, stem) = (path.parent().unwrap_or_else(|| Path::new(".")), path.file_stem().and_then(std::ffi::OsStr::to_str).unwrap_or("entry")); let (tmp, mut f) = create_unique_tmp(dir, stem)?; let res = (|| -> io::Result<()> { f.write_all(&bytes)?; f.sync_all()?; drop(f); fs::rename(&tmp, path)?; path.parent().map_or(Ok(()), sync_dir) })(); if res.is_err() { let _ = fs::remove_file(&tmp); } res }
    fn read_spool_entries(dir: &Path, strict: bool) -> io::Result<Vec<(PendingKey, PendingVal)>> { let mut out = Vec::new(); for item in fs::read_dir(dir)? { let parsed = item.and_then(|e| { let p = e.path(); if p.extension().and_then(std::ffi::OsStr::to_str) != Some("json") { return Ok(None); } let v: SpoolEntry = serde_json::from_slice(&fs::read(&p)?).map_err(|err| io::Error::new(io::ErrorKind::InvalidData, err))?; Ok(Some(v.into_parts())) }); match parsed { Ok(Some(v)) => out.push(v), Err(err) if strict => return Err(err), Ok(None) | Err(_) => {} } } Ok(out) }
    fn verify_spool_marker(dir: &Path, marker: &str, require_existing: bool) -> io::Result<()> { let mp = dir.join(".spool.id"); match fs::symlink_metadata(&mp) { Ok(m) if !m.file_type().is_file() => return Err(io::Error::new(io::ErrorKind::PermissionDenied, "spool marker invalid")), Ok(_) if require_existing => return if fs::read(&mp)?.as_slice() == marker.as_bytes() { Ok(()) } else { Err(io::Error::new(io::ErrorKind::InvalidData, "spool marker mismatch")) }, Ok(_) => {} Err(e) if e.kind() == io::ErrorKind::NotFound => if require_existing { return Err(io::Error::new(io::ErrorKind::NotFound, "missing existing spool volume marker")); }, Err(e) => return Err(e) } let (tmp, mut f) = create_unique_tmp(dir, ".spool.id")?; let res = (|| -> io::Result<()> { f.write_all(marker.as_bytes())?; f.sync_all()?; drop(f); fs::rename(&tmp, &mp)?; sync_dir(dir) })(); if res.is_err() { let _ = fs::remove_file(&tmp); } res }
    fn remove_spool_file(path: &Path) -> io::Result<()> { if let Err(e) = fs::remove_file(path) { if e.kind() != io::ErrorKind::NotFound { return Err(e); } } path.parent().map_or(Ok(()), sync_dir) }
    const SPOOL_QUEUE_CAP: usize = 4_096;
    const SPOOL_BACKPRESSURE: usize = SPOOL_QUEUE_CAP / 2;
    type SpoolRx<T> = tokio::sync::oneshot::Receiver<T>; type SpoolJob = Box<dyn FnOnce(&Path) + Send>; type PendingMap = HashMap<PendingKey, PendingVal>; type SpoolErrs = HashMap<PendingKey, String>; type Tombstones = HashMap<PendingKey, Money>; type Alert = (UTx, UnflushedSettlement); type ExitRx = tokio::sync::watch::Receiver<Option<bool>>; type InFlight = HashSet<(PendingKey, bool)>;
    struct QDrop(Arc<AtomicUsize>); impl Drop for QDrop { fn drop(&mut self) { self.0.fetch_sub(1, Ordering::Relaxed); } }
    struct ExitGuard(Option<fs::File>, Option<fs::File>, bool, tokio::sync::watch::Sender<Option<bool>>); impl Drop for ExitGuard { fn drop(&mut self) { drop((self.0.take(), self.1.take())); let _ = self.3.send(Some(self.2)); } }
    struct SpoolWorker { tx: std::sync::mpsc::SyncSender<SpoolJob>, exited: ExitRx, queued: Arc<AtomicUsize> }
    impl SpoolWorker {
        fn start((dir, df, id): DirPin, lock: fs::File) -> io::Result<Self> { let ((tx, rx), (done_tx, exited)) = (std::sync::mpsc::sync_channel::<SpoolJob>(SPOOL_QUEUE_CAP), tokio::sync::watch::channel(None)); std::thread::Builder::new().name(String::from("relay-spool")).spawn(move || { let mut g = ExitGuard(Some(lock), df, false, done_tx); let _ = id; while let Ok(job) = rx.recv() { #[cfg(all(unix, not(target_os = "linux")))] if check_dir_pin(&dir, id).is_err() { return; } job(&dir); } g.2 = true; })?; Ok(Self { tx, exited, queued: Arc::new(AtomicUsize::new(0)) }) }
        fn run<T: Send + 'static>(&self, f: impl FnOnce(&Path) -> T + Send + 'static) -> io::Result<SpoolRx<T>> { let (tx, rx) = tokio::sync::oneshot::channel(); self.queued.fetch_add(1, Ordering::Relaxed); let qd = QDrop(Arc::clone(&self.queued)); self.tx.try_send(Box::new(move |d| { let _q = qd; drop(tx.send(f(d))); })).map_err(|e| match e { std::sync::mpsc::TrySendError::Full(_) => io::Error::new(io::ErrorKind::WouldBlock, "spool queue full"), std::sync::mpsc::TrySendError::Disconnected(_) => broken_spool() })?; Ok(rx) }
    }
    #[derive(Default)] enum SpoolHandle { #[default] None, Open(SpoolWorker), Closing(ExitRx, bool) }
    fn broken_spool() -> io::Error { io::Error::new(io::ErrorKind::BrokenPipe, "spool closed") }
    fn load_into(map: &mut PendingMap, tombs: &Tombstones, active: &ActiveHolds, entries: Vec<(PendingKey, PendingVal)>) { for (key, val) in entries { if !tombs.contains_key(&key) { if let std::collections::hash_map::Entry::Vacant(slot) = map.entry(key) { active.insert(slot.key().0.clone(), slot.key().1.clone()); slot.insert(val); } } } }
    type RejectedBuf = VecDeque<UnflushedSettlement>; type SpoolMeta = (SpoolHandle, Option<UTx>, SpoolErrs, Tombstones, u64, InFlight);
    #[derive(Default)] struct PendingState(PendingMap, RejectedBuf, SpoolMeta);
    fn try_lock_now(st: &Mutex<PendingState>) -> Option<MutexGuard<'_, PendingState>> { match st.try_lock() { Ok(g) => Some(g), Err(std::sync::TryLockError::Poisoned(e)) => Some(e.into_inner()), Err(std::sync::TryLockError::WouldBlock) => None } }
    async fn lock_until(st: &Mutex<PendingState>, dl: tokio::time::Instant) -> Option<MutexGuard<'_, PendingState>> { loop { if let Some(g) = try_lock_now(st) { return Some(g); } let now = tokio::time::Instant::now(); if now >= dl { return None; } tokio::time::sleep_until(dl.min(now + Duration::from_millis(1))).await; } }
    fn fail_locked(g: &mut PendingState, key: &PendingKey, amt: Money, is_rm: bool, err: &io::Error, notify: Option<&UTx>) -> Option<Alert> { if !(if is_rm { g.2 .3.contains_key(key) } else { g.0.contains_key(key) }) { return None; } let reason = format!("{}:{err}", if is_rm { "spool_remove_failed" } else { "spool_failed" }); g.2 .2.insert(key.clone(), reason.clone()); notify.cloned().or_else(|| g.2 .1.clone()).map(|tx| (tx, mk_unflushed(key, amt, reason))) }
    fn fail_batch(g: &mut PendingState, items: Vec<(PendingKey, Money, io::Error)>, is_rm: bool, notify: Option<&UTx>, out: &mut Vec<Alert>, dl: Option<tokio::time::Instant>) -> bool { for (k, amt, e) in items { if dl.is_some_and(|d| tokio::time::Instant::now() >= d) { return true; } out.extend(fail_locked(g, &k, amt, is_rm, &e, notify)); } false }
    fn send_alerts(alerts: impl IntoIterator<Item = Alert>, dl: Option<tokio::time::Instant>) -> bool { for (tx, u) in alerts { if dl.is_some_and(|d| tokio::time::Instant::now() >= d) { return true; } let _ = tx.send(u); } false }
    enum EnqRes { Sent(SpoolRx<io::Result<()>>), InFlight, Err(io::Error) }
    fn enqueue_op(st: &Arc<Mutex<PendingState>>, flt: &mut InFlight, w: &SpoolWorker, key: &PendingKey, amt: Money, entry: Option<SpoolEntry>) -> EnqRes { let (st2, kc, is_rm) = (Arc::clone(st), key.clone(), entry.is_none()); let op_k = (kc.clone(), is_rm); if flt.contains(&op_k) { return EnqRes::InFlight; } match w.run(move |d| { let p = spool_file(d, &kc); let res = match entry { Some(e) => write_spool_file(&p, &e), None => remove_spool_file(&p) }; let alert = { let mut g = st2.lock().unwrap_or_else(PoisonError::into_inner); g.2 .5.remove(&(kc.clone(), is_rm)); match &res { Ok(()) => { if is_rm && g.2 .3.remove(&kc).is_some() { g.2 .2.remove(&kc); g.2 .4 = g.2 .4.wrapping_add(1); } else if !is_rm && g.0.contains_key(&kc) { g.2 .2.remove(&kc); } None } Err(e) => fail_locked(&mut g, &kc, amt, is_rm, e, None) } }; let _ = send_alerts(alert, None); res }) { Ok(rx) => { flt.insert(op_k); EnqRes::Sent(rx) } Err(e) => EnqRes::Err(e) } }
    async fn begin_close_st(st: &Arc<Mutex<PendingState>>, dl: tokio::time::Instant) -> io::Result<Option<(ExitRx, Vec<Alert>, bool)>> { let Some(mut g) = lock_until(st, dl).await else { return Err(io::Error::new(io::ErrorKind::TimedOut, "spool drain timed out")); }; let (mut alerts, mut over) = (Vec::new(), false); let exited = match std::mem::replace(&mut g.2 .0, SpoolHandle::None) { SpoolHandle::None => { g.2 .1 = None; return Ok(None); } SpoolHandle::Open(w) => { let (mut wf, mut rf) = (Vec::new(), Vec::new()); { let PendingState(ref map, _, ref mut meta) = *g; for (k, (amt, b)) in map { if tokio::time::Instant::now() >= dl { over = true; break; } else if let EnqRes::Err(e) = enqueue_op(st, &mut meta.5, &w, k, *amt, Some(SpoolEntry::from_parts(k, *amt, b))) { wf.push((k.clone(), *amt, e)); } } if !over { for (k, &amt) in &meta.3 { if tokio::time::Instant::now() >= dl { over = true; break; } else if let EnqRes::Err(e) = enqueue_op(st, &mut meta.5, &w, k, amt, None) { rf.push((k.clone(), amt, e)); } } } } if !over { over = over || fail_batch(&mut g, wf, false, None, &mut alerts, Some(dl)) || fail_batch(&mut g, rf, true, None, &mut alerts, Some(dl)); } let rx = w.exited.clone(); g.2 .0 = SpoolHandle::Closing(w.exited, over); rx } SpoolHandle::Closing(rx, inc) => { let c = rx.clone(); g.2 .0 = SpoolHandle::Closing(rx, inc); c } }; Ok(Some((exited, alerts, over))) }
    async fn finish_close_st(st: &Arc<Mutex<PendingState>>, broken: bool, dl: tokio::time::Instant) -> io::Result<()> { let Some(mut g) = lock_until(st, dl).await else { return Err(io::Error::new(io::ErrorKind::TimedOut, "spool drain timed out")); }; let inc = matches!(g.2 .0, SpoolHandle::Closing(_, true)); g.2 .1 = None; if broken { return Err(broken_spool()); } else if inc { return Err(io::Error::new(io::ErrorKind::TimedOut, "spool drain incomplete")); } g.2 .2.values().next().cloned().map_or_else(|| (!g.2 .3.is_empty()).then(broken_spool).map_or(Ok(()), Err), |m| Err(io::Error::other(m))) }
    fn drain_timeout(st: &Mutex<PendingState>, clear: bool) -> io::Result<()> { if clear { if let Some(mut g) = try_lock_now(st) { g.2 .1 = None; } } Err(io::Error::new(io::ErrorKind::TimedOut, "spool drain timed out")) }
    type BatchJobs = (Vec<(PendingKey, Money, SpoolRx<io::Result<()>>)>, Vec<Alert>, Option<io::Error>);
    fn prep_batch(st: &Arc<Mutex<PendingState>>, only: Option<&PendingKey>, is_rm: bool, notify: Option<&UTx>) -> Option<BatchJobs> { let mut g = st.lock().unwrap_or_else(PoisonError::into_inner); if matches!(g.2 .0, SpoolHandle::None) { return None; } else if matches!(g.2 .0, SpoolHandle::Open(_)) { if let Some(tx) = notify { g.2 .1 = Some(tx.clone()); } } let items: Vec<(PendingKey, Money, Option<SpoolEntry>)> = if is_rm { g.2 .3.iter().map(|(k, &m)| (k.clone(), m, None)).collect() } else if let Some(k) = only { g.0.get(k).map(|(m, b)| (k.clone(), *m, Some(SpoolEntry::from_parts(k, *m, b)))).into_iter().collect() } else { g.0.iter().map(|(k, (m, b))| (k.clone(), *m, Some(SpoolEntry::from_parts(k, *m, b)))).collect() }; let (mut jobs, mut failed, mut alerts, mut first_err) = (Vec::new(), Vec::new(), Vec::new(), None); { let PendingState(_, _, ref mut meta) = *g; for (k, amt, e) in items { let res = match &meta.0 { SpoolHandle::Open(w) => enqueue_op(st, &mut meta.5, w, &k, amt, e), SpoolHandle::Closing(_, _) | SpoolHandle::None => EnqRes::Err(broken_spool()) }; match res { EnqRes::Sent(rx) => jobs.push((k, amt, rx)), EnqRes::InFlight => if !is_rm && first_err.is_none() { first_err = Some(io::Error::new(io::ErrorKind::WouldBlock, "spool write in flight")); }, EnqRes::Err(err) => { if first_err.is_none() { first_err = Some(io::Error::new(err.kind(), err.to_string())); } failed.push((k, amt, err)); } } } } let _ = fail_batch(&mut g, failed, is_rm, notify, &mut alerts, None); Some((jobs, alerts, first_err)) }
    fn prep_import(st: &Arc<Mutex<PendingState>>, active: &ActiveHolds) -> Option<SpoolRx<()>> { let g = st.lock().unwrap_or_else(PoisonError::into_inner); let SpoolHandle::Open(w) = &g.2 .0 else { return None; }; let (st2, act2, epoch) = (Arc::clone(st), active.clone(), g.2 .4); w.run(move |d| { if let Ok(entries) = read_spool_entries(d, false) { let mut g = st2.lock().unwrap_or_else(PoisonError::into_inner); if g.2 .4 == epoch { let tombs = g.2 .3.clone(); load_into(&mut g.0, &tombs, &act2, entries); } } }).ok() }
    const SPOOL_PERSIST_WAIT: Duration = Duration::from_millis(500);
    async fn spool_step<F: Future>(f: F) -> Option<F::Output> { tokio::time::timeout(SPOOL_PERSIST_WAIT, f).await.ok() }
    fn mark_spool_timeout(st: &Mutex<PendingState>, key: Option<&PendingKey>, notify: Option<&UTx>) { let alerts = { let mut g = st.lock().unwrap_or_else(PoisonError::into_inner); let tx = notify.cloned().or_else(|| g.2 .1.clone()); let ks: Vec<_> = match key { Some(k) => g.0.get(k).map(|(m, _)| (k.clone(), *m)).into_iter().collect(), None => g.0.iter().map(|(k, (m, _))| (k.clone(), *m)).collect() }; let mut out = Vec::new(); for (k, amt) in ks { let r = g.2 .2.entry(k.clone()).or_insert_with(|| String::from("spool_failed:timed out")).clone(); if let Some(ref t) = tx { out.push((t.clone(), mk_unflushed(&k, amt, r))); } } out }; let _ = send_alerts(alerts, None); }
    fn alert_unpersisted(st: &Mutex<PendingState>, key: &PendingKey, amt: Money, err: &io::Error) { let alert = { let mut g = st.lock().unwrap_or_else(PoisonError::into_inner); let r = format!("unpersisted_settlement:{err}"); if g.0.contains_key(key) { g.2 .2.insert(key.clone(), r.clone()); } g.2 .1.clone().map(|tx| (tx, mk_unflushed(key, amt, r))) }; let _ = send_alerts(alert, None); }
    fn is_spool_unhealthy(st: &Mutex<PendingState>) -> bool { let g = st.lock().unwrap_or_else(PoisonError::into_inner); g.0.len() >= SPOOL_BACKPRESSURE || g.0.keys().any(|k| g.2 .2.contains_key(k)) || match &g.2 .0 { SpoolHandle::None => false, SpoolHandle::Open(w) => w.exited.borrow().is_some() || w.queued.load(Ordering::Relaxed) >= SPOOL_BACKPRESSURE, SpoolHandle::Closing(_, _) => true } }
    fn proto_err(msg: &str) -> WalletError<PostgresError> { WalletError::Storage(PostgresError::Database(Box::new(sqlx::Error::Protocol(msg.to_owned())))) }
    fn open_spool_st(dir: PathBuf, active: &ActiveHolds, attempts: u32, marker: Option<(&str, bool)>) -> io::Result<PendingState> { if marker.is_some_and(|(_, req)| req) && !dir.try_exists()? { return Err(io::Error::new(io::ErrorKind::NotFound, "missing existing spool volume")); } create_dir_durable(&dir)?; #[cfg(unix)] let pin = pin_spool_dir(dir)?; #[cfg(not(unix))] let pin = (dir, None, 0); #[cfg(all(unix, not(target_os = "linux")))] check_dir_pin(&pin.0, pin.2)?; let lock = lock_spool(&pin.0, attempts)?; #[cfg(all(unix, not(target_os = "linux")))] check_dir_pin(&pin.0, pin.2)?; if let Some((tag, req)) = marker { verify_spool_marker(&pin.0, tag, req)?; } let entries = read_spool_entries(&pin.0, true)?; let mut st = PendingState::default(); st.2 .0 = SpoolHandle::Open(SpoolWorker::start(pin, lock)?); load_into(&mut st.0, &st.2 .3, active, entries); Ok(st) }
    async fn drain_spool_st(st: &Arc<Mutex<PendingState>>, dl: tokio::time::Instant, clear_on_to: bool) -> io::Result<()> { let Some((mut exited, alerts, over)) = begin_close_st(st, dl).await? else { return Ok(()); }; if over || send_alerts(alerts, Some(dl)) { return drain_timeout(st, clear_on_to); } let waited = tokio::time::timeout_at(dl, exited.wait_for(Option::is_some)).await.ok().map(|res| res.map_or(true, |v| *v != Some(true))); match waited { None => drain_timeout(st, clear_on_to), Some(broken) => finish_close_st(st, broken, dl).await } }
    async fn run_batch_st(st: &Arc<Mutex<PendingState>>, only: Option<&PendingKey>, is_rm: bool, notify: Option<&UTx>) -> io::Result<()> { let Some((jobs, alerts, mut first_err)) = prep_batch(st, only, is_rm, notify) else { return Ok(()); }; let _ = send_alerts(alerts, None); for (key, amt, rx) in jobs { let res = rx.await.unwrap_or_else(|_| { let e = broken_spool(); let al = fail_locked(&mut st.lock().unwrap_or_else(PoisonError::into_inner), &key, amt, is_rm, &e, notify); let _ = send_alerts(al, None); Err(e) }); first_err = first_err.or(res.err()); } first_err.map_or(Ok(()), Err) }
    type FinPrep = (Option<SpoolRx<io::Result<()>>>, Money, Vec<Alert>, UOpt);
    fn prep_finish(st: &Arc<Mutex<PendingState>>, active: &ActiveHolds, key: &PendingKey, rejected: Option<(Money, BillingRejection)>, notify: Option<&UTx>) -> Option<FinPrep> { let mut g = st.lock().unwrap_or_else(PoisonError::into_inner); let (amt, _) = g.0.remove(key)?; g.2 .4 = g.2 .4.wrapping_add(1); g.2 .2.remove(key); active.remove(&key.0, &key.1); let mut alerts = Vec::new(); let out = rejected.filter(|(_, r)| !matches!(r, BillingRejection::AlreadySettled)).map(|(m, rej)| { let item = mk_unflushed(key, m, format!("{rej:?}")); push_bounded(&mut g.1, item.clone(), MAX_REJECTED_HISTORY); if let Some(tx) = notify.cloned().or_else(|| g.2 .1.clone()) { alerts.push((tx, item.clone())); } item }); let rx = if matches!(g.2 .0, SpoolHandle::None) { None } else { g.2 .3.insert(key.clone(), amt); if matches!(g.2 .0, SpoolHandle::Open(_)) { if let Some(tx) = notify { g.2 .1 = Some(tx.clone()); } } let er = { let PendingState(_, _, ref mut meta) = *g; match &meta.0 { SpoolHandle::Open(w) => enqueue_op(st, &mut meta.5, w, key, amt, None), SpoolHandle::Closing(_, _) | SpoolHandle::None => EnqRes::Err(broken_spool()) } }; match er { EnqRes::Sent(rx) => Some(rx), EnqRes::InFlight => None, EnqRes::Err(e) => { alerts.extend(fail_locked(&mut g, key, amt, true, &e, notify)); None } } }; Some((rx, amt, alerts, out)) }
    impl PendingSettlements {
        fn open_with_attempts(dir: PathBuf, active: &ActiveHolds, attempts: u32, marker: Option<(&str, bool)>) -> io::Result<Self> { Ok(Self(Arc::new(Mutex::new(open_spool_st(dir, active, attempts, marker)?)))) }
        fn lock(&self) -> MutexGuard<'_, PendingState> { self.0.lock().unwrap_or_else(PoisonError::into_inner) }
        fn record(&self, active: &ActiveHolds, key: PendingKey, val: PendingVal) -> PendingVal { let (mut guard, acct, req) = (self.lock(), key.0.clone(), key.1.clone()); guard.2 .3.remove(&key); guard.0.entry(key).or_insert_with(|| { active.insert(acct, req); val }).clone() }
        fn fail_now(&self, k: &PendingKey, amt: Money, rm: bool, tx: Option<&UTx>) -> io::Error { let err = broken_spool(); let alert = fail_locked(&mut self.lock(), k, amt, rm, &err, tx); let _ = send_alerts(alert, None); err }
        async fn run_spool_batch(&self, only: Option<&PendingKey>, is_rm: bool, notify: Option<&UTx>) -> io::Result<()> { run_batch_st(&self.0, only, is_rm, notify).await }
        async fn persist_spool(&self, only: Option<&PendingKey>, notify: Option<&UTx>) -> io::Result<()> { self.run_spool_batch(only, false, notify).await }
        async fn persist_bounded(&self, key: Option<&PendingKey>, notify: Option<&UTx>) -> io::Result<()> { if let Some(res) = spool_step(self.persist_spool(key, notify)).await { res } else { mark_spool_timeout(&self.0, key, notify); Err(io::Error::new(io::ErrorKind::TimedOut, "spool persist timed out")) } }
        async fn retry_tombstones(&self, notify: Option<&UTx>) { let _ = self.run_spool_batch(None, true, notify).await; }
        async fn drain_until(&self, dl: tokio::time::Instant, clear_on_to: bool) -> io::Result<()> { drain_spool_st(&self.0, dl, clear_on_to).await }
        async fn finish_entry(&self, active: &ActiveHolds, key: &PendingKey, rejected: Option<(Money, BillingRejection)>, notify: Option<&UTx>) -> UOpt { let (rx, amt, alerts, out) = prep_finish(&self.0, active, key, rejected, notify)?; let _ = send_alerts(alerts, None); if let Some(r) = rx { if r.await.is_err() { let _ = self.fail_now(key, amt, true, notify); } } out }
        async fn import_spool(&self, active: &ActiveHolds) { if let Some(rx) = prep_import(&self.0, active) { let _ = rx.await; } }
        async fn flush_inner<C: kernel::ports::Clock + Send + Sync>(&self, wallet: &PostgresWallet<C>, active: &ActiveHolds, lease: Option<&LeaseGuard>, notify: Option<&UTx>) { let _ = spool_step(self.retry_tombstones(notify)).await; if lease.is_some_and(|lg| !lg.is_valid()) { let _ = self.persist_bounded(None, notify).await; return; } let _ = spool_step(self.import_spool(active)).await; let snap: Vec<_> = self.lock().0.iter().map(|(k, v)| (k.clone(), v.clone())).collect(); let mut ready_settle = Vec::new(); for (key, (amt, basis)) in snap { if lease.is_some_and(|lg| !lg.is_valid()) { let _ = self.persist_bounded(None, notify).await; return; } match wallet.record_hold_settlement(&key.0, &key.1, &key.2, amt, &basis).await { Ok(ctx) => { let _ = spool_step(self.finish_entry(active, &key, None, notify)).await; ready_settle.push((key, ctx.resolved_amount.unwrap_or(amt), ctx.basis)); } Err(WalletError::Storage(_)) => { let _ = self.persist_bounded(Some(&key), notify).await; } Err(WalletError::Rejected(rej)) => { let _ = spool_step(self.finish_entry(active, &key, Some((amt, rej)), notify)).await; } } } for (key, amt, basis) in ready_settle { if lease.is_some_and(|lg| !lg.is_valid()) { break; } else if let Err(err) = wallet.settle(&key.0, &key.1, &key.2, amt, &basis).await { if !matches!(err, WalletError::Rejected(BillingRejection::AlreadySettled)) { let tx = notify.cloned().or_else(|| self.lock().2 .1.clone()); let _ = send_alerts(tx.map(|t| (t, mk_unflushed(&key, amt, format!("settle_deferred:{err:?}")))), None); } } } }
    }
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
    /// 未落库原因（如 `storage_unavailable`、`spool_failed:<err>` 或具体 `BillingRejection` 名称）。
    pub reason: String,
}
/// 缓冲因数据库存储故障未能落库的已知结算金额与计价依据，按 `(account, request, hold)` 隔离并与 `ActiveHolds` 原子联动，可绑定本地目录跨进程恢复。
#[derive(Clone, Default)]
pub struct PendingSettlements(Arc<Mutex<PendingState>>);
impl PendingSettlements {
    /// 打开或创建持久化目录（获取跨进程排他目录锁）并恢复此前未落库的待补结记录，同时登记到 `active` 防止扫描器按无用量释放。
    ///
    /// # Errors
    /// 无法创建、同步、加锁、读取目录，启动刷盘线程或发现损坏的待补结记录文件时返回 [`io::Error`]。
    pub fn open(dir: PathBuf, active: &ActiveHolds) -> io::Result<Self> {
        Self::open_with_attempts(dir, active, SPOOL_LOCK_ATTEMPTS, None)
    }
    /// 打开并与数据库绑定的持久化目录标记 `.spool.id` 校验；若 `require_existing` 为真且标记缺失或不匹配则拒绝接管。
    ///
    /// # Errors
    /// 目录或卷标记缺失/不匹配、权限不安全、加锁或恢复失败时返回 [`io::Error`]。
    pub fn open_bound(
        dir: PathBuf,
        active: &ActiveHolds,
        tag: &str,
        require_existing: bool,
    ) -> io::Result<Self> {
        Self::open_with_attempts(
            dir,
            active,
            SPOOL_LOCK_ATTEMPTS,
            Some((tag, require_existing)),
        )
    }
    /// 返回当前等待重试补写的待落库记录条数。
    #[must_use]
    pub fn len(&self) -> usize {
        self.lock().0.len()
    }
    /// 判断是否没有等待重试补写的记录。
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }
    /// 判断待补结缓冲、待删标记、在途作业与刷盘错误均已清空，可安全解除持久化卷绑定。
    #[must_use]
    pub fn is_clean(&self) -> bool {
        let g = self.lock();
        g.0.is_empty() && g.2 .2.is_empty() && g.2 .3.is_empty() && g.2 .5.is_empty()
    }
    /// 将内存中尚未落盘的待补结记录全部刷入持久化目录，重试未完成的删除并等待刷盘线程退出释放目录锁。
    ///
    /// # Errors
    /// 写入、删除、目录同步失败或等待在途刷盘超时时返回 [`io::Error`]。
    pub async fn drain_spool(&self, limit: Duration) -> io::Result<()> {
        self.drain_until(tokio::time::Instant::now() + limit, false)
            .await
    }
    /// 在绝对截止时间 `deadline` 前执行停机刷盘并等待刷盘线程退出释放目录锁。
    ///
    /// # Errors
    /// 写入、删除、目录同步失败或到达 `deadline` 时返回 [`io::Error`]。
    pub async fn drain_spool_until(&self, deadline: tokio::time::Instant) -> io::Result<()> {
        self.drain_until(deadline, false).await
    }
    /// 在 [`Self::drain_spool_until`] 超时告警后继续在绝对截止时间 `deadline` 内等待刷盘线程完成所有已排队作业，超时则关闭通知发送端并返回超时错误。
    ///
    /// # Errors
    /// 刷盘线程异常退出、超时或存在未解决的写入、删除错误时返回 [`io::Error`]。
    pub async fn wait_spool_exit_until(&self, deadline: tokio::time::Instant) -> io::Result<()> {
        self.drain_until(deadline, true).await
    }
    /// 返回当前尚未落库以及已因永久拒绝（如 `AlreadyReleased`）放弃重试的全部记录摘要。
    #[must_use]
    pub fn unflushed(&self) -> Vec<UnflushedSettlement> {
        let g = self.lock();
        let mut out: Vec<_> = g.1.iter().cloned().collect();
        out.extend(g.0.iter().map(|(k, (m, _))| {
            let r = g.2 .2.get(k).map_or("storage_unavailable", String::as_str);
            mk_unflushed(k, *m, r.into())
        }));
        out.extend(
            g.2 .3
                .iter()
                .filter_map(|(k, m)| g.2 .2.get(k).map(|r| mk_unflushed(k, *m, r.clone()))),
        );
        out
    }
    /// 将缓冲的待补结上下文逐笔补写回 Postgres；对永久拒绝停止重试、记入未落库清单并经非阻塞通道通知调用方，避免同步 IO 阻塞停机。
    pub async fn flush<C: kernel::ports::Clock + Send + Sync>(
        &self,
        wallet: &PostgresWallet<C>,
        active: &ActiveHolds,
        lease: Option<&LeaseGuard>,
        notify: Option<&UTx>,
    ) {
        self.flush_inner(wallet, active, lease, notify).await;
    }
    /// 启动后台任务立即并按 `interval` 补写待落库上下文；收到 `stop` 可中断进行中的补写并在 `shutdown_timeout` 内完成最终补写后返回未落库清单。
    #[must_use]
    pub fn spawn_flusher<C: kernel::ports::Clock + Send + Sync + 'static>(
        &self,
        wallet: Arc<PostgresWallet<C>>,
        active: ActiveHolds,
        lease: Option<LeaseGuard>,
        notify: Option<UTx>,
        (interval, shutdown_timeout): (Duration, Duration),
        mut stop: tokio::sync::oneshot::Receiver<()>,
    ) -> tokio::task::JoinHandle<Vec<UnflushedSettlement>> {
        if notify.is_some() {
            self.lock().2 .1.clone_from(&notify);
        }
        let (p, period) = (self.clone(), interval.max(Duration::from_millis(1)));
        tokio::spawn(async move {
            let (mut wait, (lr, nr)) = (Duration::ZERO, (lease.as_ref(), notify.as_ref()));
            loop {
                let tick = async {
                    tokio::time::sleep(wait).await;
                    p.flush(&wallet, &active, lr, nr).await;
                };
                tokio::select! { biased; _ = &mut stop => break, () = tick => { wait = period; } }
            }
            let _ = tokio::time::timeout(shutdown_timeout, p.flush(&wallet, &active, lr, nr)).await;
            p.unflushed()
        })
    }
}
type WRes<T, E> = Result<T, WalletError<E>>;
macro_rules! fwd_tw {
    ($($m:ident($($a:ident: $t:ty),*) -> $r:ty;)*) => {
        $(fn $m(&self, $($a: $t),*) -> impl Future<Output = WRes<$r, Self::Error>> + Send {
            self.0.$m($($a),*)
        })*
    };
}
type TW = TrackedWallet<RawWallet>;
/// 在 `PostgresWallet` 结算前先持久化已确认金额与计价依据，并按可选单实例租约围栏阻止失锁后继续写入。
#[derive(Clone)]
pub struct PersistingWallet(
    TW,
    Arc<RawWallet>,
    ActiveHolds,
    PendingSettlements,
    Option<LeaseGuard>,
);
impl PersistingWallet {
    /// 构造带持久化与待落库保护的 `PostgresWallet` 包装器。
    #[must_use]
    pub fn new(raw: Arc<RawWallet>, act: ActiveHolds, pend: PendingSettlements) -> Self {
        let tw = TrackedWallet::new(Arc::clone(&raw), act.clone());
        Self(tw, raw, act, pend, None)
    }
    /// 由受单实例租约围栏保护的 [`FencedWallet`] 构造包装器，保证连接池与两段结算写前校验绑定同一租约。
    #[must_use]
    pub fn new_fenced(fenced: &FencedWallet, act: ActiveHolds, pend: PendingSettlements) -> Self {
        let raw = fenced.wallet();
        let tw = TrackedWallet::new(Arc::clone(&raw), act.clone());
        Self(tw, raw, act, pend, Some(fenced.lease()))
    }
    /// 返回共享的待落库结算上下文缓冲句柄。
    #[must_use]
    pub fn pending(&self) -> PendingSettlements {
        self.3.clone()
    }
    fn check_lease(&self) -> PgWOut<()> {
        if self.4.as_ref().is_some_and(|l| !l.is_valid()) {
            return Err(proto_err("instance lease lost"));
        }
        Ok(())
    }
}
impl Wallet for PersistingWallet {
    type Error = PostgresError;
    fwd_tw!(
        balance(a: &AccountId, c: Currency) -> SignedMoney;
        held(a: &AccountId, r: &RequestId) -> Money;
        spent(k: &KeyId, c: Currency, s: UnixMillis) -> Money;
        open_holds_created_before(cutoff: UnixMillis) -> Vec<PendingHold>;
    );
    async fn hold(
        &self,
        a: &AccountId,
        r: &RequestId,
        k: &KeyId,
        cap: Option<KeyCap>,
        amt: Money,
    ) -> PgWOut<HoldId> {
        self.check_lease()?;
        if is_spool_unhealthy(&self.3 .0) {
            return Err(proto_err("pending settlement spool unavailable"));
        }
        self.0.hold(a, r, k, cap, amt).await
    }
    async fn settle(
        &self,
        a: &AccountId,
        r: &RequestId,
        h: &HoldId,
        amt: Money,
        b: &PricingBasis,
    ) -> PgWOut<()> {
        let (wl, act, key) = (&self.1, &self.2, (a.clone(), r.clone(), h.clone()));
        let (ca, cb) = self.3.record(act, key.clone(), (amt, b.clone()));
        let local = self.3.persist_bounded(Some(&key), None).await;
        self.check_lease()?;
        let committed = match wl.record_hold_settlement(a, r, h, ca, &cb).await {
            Ok(ctx) => {
                let _ = spool_step(self.3.finish_entry(act, &key, None, None)).await;
                ctx
            }
            Err(WalletError::Storage(err)) => {
                if let Err(se) = local {
                    if let Err(se2) = self.3.persist_bounded(Some(&key), None).await {
                        alert_unpersisted(&self.3 .0, &key, ca, &se2);
                        let msg = format!("settlement unpersisted (spool={se}/{se2}; db={err})");
                        return Err(proto_err(&msg));
                    }
                }
                return Err(WalletError::Storage(err));
            }
            Err(WalletError::Rejected(rej)) => {
                let _ = spool_step(self.3.finish_entry(act, &key, Some((ca, rej)), None)).await;
                return Err(WalletError::Rejected(rej));
            }
        };
        self.check_lease()?;
        let amt = committed.resolved_amount.unwrap_or(ca);
        match self.0.settle(a, r, h, amt, &committed.basis).await {
            Ok(()) | Err(WalletError::Rejected(BillingRejection::AlreadySettled)) => Ok(()),
            Err(err) => Err(err),
        }
    }
    async fn release(&self, a: &AccountId, r: &RequestId, h: &HoldId) -> PgWOut<()> {
        self.check_lease()?;
        self.0.release(a, r, h).await
    }
}
/// 在 [`ChatServices`] 外层启用活跃冻结追踪、待补结持久化与后台任务排空的服务集合。
pub struct TrackedChatServices<L, P, R>(ChatServices<L, P, R>, PersistingWallet, ActiveTasks);
impl<L, P, R> TrackedChatServices<L, P, R> {
    /// 返回后台任务追踪句柄，供优雅停机时调用 [`ActiveTasks::drain`] 或失锁时调用 [`ActiveTasks::abort_all`]。
    #[must_use]
    pub fn tasks(&self) -> ActiveTasks {
        self.2.clone()
    }
    /// 返回待落库结算上下文缓冲句柄，供后台周期补写与停机刷盘。
    #[must_use]
    pub fn pending(&self) -> PendingSettlements {
        self.1.pending()
    }
}
impl<L, P, R> fmt::Debug for TrackedChatServices<L, P, R> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("TrackedChatServices(..)")
    }
}
macro_rules! impl_tracked_services {
    () => {
        impl<L, P, R> Services for TrackedChatServices<L, P, R> where L: RateLimiter<Error: fmt::Debug + Send> + Send + Sync + 'static, P: PriceSource + Send + Sync + 'static, R: Report + Send + Sync + 'static {
            type Keys = ChatKeys; type Limiter = L; type Adapter = OpenAiChat; type Upstream = HttpUpstream; type Prices = P;
            type Wallet = PersistingWallet; type Clock = SystemClock; type Spawn = ActiveTasks; type Ids = AtomicRequestIds; type Report = R;
            crate::chat::svc_ref!(self; keys -> Self::Keys : &self.0.keys; limiter -> Self::Limiter : &self.0.limiter; adapter -> Self::Adapter : &self.0.adapter; upstream -> Self::Upstream : &self.0.upstream; prices -> Self::Prices : &self.0.prices; wallet -> Self::Wallet : &self.1; clock -> Self::Clock : &SystemClock; spawner -> Self::Spawn : &self.2; ids -> Self::Ids : &self.0.ids; report -> Self::Report : &self.0.report; config -> GatewayConfig : &self.0.config;);
            fn channel_registered(&self, ch: &ChannelId) -> bool { self.0.channel_registered(ch) }
            async fn list_routes(&self, m: &ModelId) -> Result<Vec<CandidateRoute>, String> { self.0.list_routes(m).await }
            async fn customer_type(&self, a: &AccountId) -> Result<CustomerType, String> { self.0.customer_type(a).await }
        }
    };
}
impl_tracked_services!();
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
    let handled = scope_active_hold(runtime::ports::Gateway::handle(gateway, key, idem, &body));
    match handled.await {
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
    use std::sync::{Arc, Mutex};
    use std::time::{Duration, Instant};

    use ::billing::errors::BillingRejection as B;
    use ::billing::model::{ModelUsage, TokenUsage};
    use ::billing::ports::{Pricing, Quoted};
    use ::identity::{model::RequestsPerMinute, ports::RateLimiter};
    use axum::http::header::{CONTENT_TYPE, WWW_AUTHENTICATE};
    use axum::http::{HeaderMap, HeaderValue, StatusCode};
    use kernel::model::{ChannelId, Currency, KeyId, ModelId, UnixMillis};
    use relay_gateway::{GatewayError as G, PriceSource, RequestIds, Spawn};
    use relay_openai::PrepareError as P;
    use runtime::errors::Rejection as R;

    use super::{err_resp, error_mapping, error_type, idempotency_header, request_model};
    use super::{AtomicRequestIds, NoLimitReport, StaticPrices, TokioSpawn};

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
    macro_rules! run_tw { ($($tt:tt)*) => { $($tt)* }; }
    run_tw! {
        #[derive(Default, Clone)] struct SharedBuf(Arc<Mutex<Vec<u8>>>); impl std::io::Write for SharedBuf { fn write(&mut self, b: &[u8]) -> std::io::Result<usize> { self.0.lock().unwrap().extend_from_slice(b); Ok(b.len()) } fn flush(&mut self) -> std::io::Result<()> { Ok(()) } }
    }
    #[tokio::test]
    async fn tracked_wallet_and_json_report_work() {
        run_tw! {
            use super::{scope_active_hold, JsonReport, StderrReport, TrackedWallet}; use ::billing::{model::{HoldId, PricingBasis, SellingPriceVersionId, TokenPrices}, ports::{Funding, Wallet}}; use billing_memory::{ManualClock, MemoryWallet}; use kernel::model::{AccountId, CreditId, CustomerType, Money, RequestId}; use relay_gateway::{ChannelFailed, Fault, MeterFailed, Report, Shortfall}; use runtime::events::{ActualCost, ChannelFailure, HoldExpiredReleased, Stage};
            let ((raw, act, cur), [ru, rp, ra, rl]) = ((Arc::new(MemoryWallet::new(ManualClock::new(UnixMillis(10)))), crate::billing::ActiveHolds::default(), Currency::Usd), ["u", "p", "a", "l"].map(|s| RequestId(s.into())));
            let (tw, a, k, usd) = (TrackedWallet::new(Arc::clone(&raw), act.clone()), AccountId("a".into()), KeyId("k".into()), |m| Money { currency: cur, minor_units: m });
            raw.open_account(&a, cur).await.unwrap(); assert!(raw.credit(&a, &CreditId("c1".into()), usd(200)).await.is_ok() && format!("{:?}", tw.clone()) == "TrackedWallet(..)" && tw.balance(&a, cur).await.unwrap().minor_units == 200);
            let hu = tw.hold(&a, &ru, &k, None, usd(10)).await.unwrap(); assert!(!act.contains(&a, &ru) && tw.release(&a, &ru, &hu).await.is_ok());
            let (tx_p, rx_p) = tokio::sync::oneshot::channel::<()>(); scope_active_hold(async { assert!(tw.hold(&a, &rp, &k, None, usd(30)).await.is_ok() && act.contains(&a, &rp)); TokioSpawn.spawn(async move { drop(rx_p.await) }); }).await; assert!(act.contains(&a, &rp) && tx_p.send(()).is_ok()); act.drain().await; assert!(!act.contains(&a, &rp));
            let ha = scope_active_hold(async { let ha = tw.hold(&a, &ra, &k, None, usd(40)).await.unwrap(); assert_eq!((tw.held(&a, &ra).await.unwrap(), tw.spent(&k, cur, UnixMillis(0)).await.unwrap(), tw.open_holds_created_before(UnixMillis(100)).await.unwrap().len()), (usd(40), usd(70), 2)); TokioSpawn.spawn(std::future::pending()); ha }).await; assert!(act.contains(&a, &ra)); act.abort_all(); tokio::time::timeout(Duration::from_millis(200), act.drain()).await.unwrap(); assert!(!act.contains(&a, &ra)); scope_active_hold(async { assert!(tw.hold(&a, &rl, &k, None, usd(10)).await.is_ok()); TokioSpawn.spawn(std::future::pending()); }).await;
            let ((buf, b2, r, held), (u, at, ch)) = ((SharedBuf::default(), SharedBuf::default(), RequestId("r".into()), usd(10)), (usd(1), UnixMillis(10), ChannelId("ch".into()))); let (rep, bg_log, tp, dbg) = (JsonReport::with_writer(buf.clone()), JsonReport::spawn_writer(b2.clone()), TokenPrices { input: u, cached_input: u, output: u }, |v: &dyn std::fmt::Debug| format!("{v:?}") == "JsonReport(..)");
            let bas = PricingBasis { channel: ch.clone(), model: ModelId("m".into()), price: SellingPriceVersionId("p".into()), cost: tp, selling: tp, customer: CustomerType::Stable, at }; assert!(!act.contains(&a, &rl) && tw.settle(&a, &ra, &ha, usd(20), &bas).await.is_ok() && dbg(&rep.clone()) && dbg(&StderrReport::stderr()));
            bg_log.fault(&Fault { stage: Stage::Settle, request: Some(r.clone()), account: Some(a.clone()), attempts: 1, detail: "a".into() }); drop(bg_log); for _ in 0..50 { if !b2.0.lock().unwrap().is_empty() { break; } tokio::time::sleep(Duration::from_millis(5)).await; } assert!(String::from_utf8(b2.0.lock().unwrap().clone()).unwrap().contains("\"fault\""));
            macro_rules! emit { ($($m:ident => $e:expr $(, $x:expr)?;)*) => { $(rep.$m(&$e $(, $x)?);)* }; }
            emit! { usage_unreadable => runtime::events::UsageUnreadable { request: r.clone(), account: a.clone(), key: k.clone(), held, at }; usage_unreadable_ratio => relay_gateway::UsageUnreadableRatio { decided: 10, unreadable: 2, window: 60_000, ratio_num: 1, ratio_den: 10, at }; settlement_capped => runtime::events::SettlementCapped { request: r.clone(), account: a.clone(), key: k.clone(), held, actual: ActualCost::Overflow, at }, Shortfall::Overflow; meter_failed => MeterFailed { request: r.clone(), account: a.clone(), key: k.clone(), held, at }; channel_failed => ChannelFailed { request: r.clone(), channel: ch, failure: ChannelFailure::ConnectFailed, at }; fault => Fault { stage: Stage::Settle, request: Some(r.clone()), account: Some(a.clone()), attempts: 1, detail: "d".into() }; hold_expired_released => HoldExpiredReleased { request: r, account: a, key: k, hold: HoldId("h-1".into()), held, created_at: at, released_at: UnixMillis(9) }; }
            let raw_s = String::from_utf8(buf.0.lock().unwrap().clone()).unwrap(); assert_eq!(raw_s.lines().map(|l| serde_json::from_str::<serde_json::Value>(l).unwrap()["event"].to_string()).collect::<Vec<_>>().join(","), "\"usage_unreadable\",\"usage_unreadable_ratio\",\"settlement_capped\",\"meter_failed\",\"channel_failed\",\"fault\",\"hold_expired_released\"");
        }
    }
    #[tokio::test]
    async fn active_tasks_and_pending_spool_work() {
        run_tw! {
            use super::{push_bounded, scope_active_hold, ActiveTasks, PendingSettlements, TrackedWallet}; use crate::billing::ActiveHolds; use ::billing::{model::{HoldId, PricingBasis, SellingPriceVersionId, TokenPrices}, ports::{Funding, Wallet}}; use billing_memory::{ManualClock, MemoryWallet}; use kernel::model::{AccountId, CreditId, CustomerType, Money, RequestId}; use std::{collections::VecDeque, sync::atomic::{AtomicBool, Ordering::SeqCst}};
            let (mut hist, mut ov) = (VecDeque::new(), VecDeque::from([1_u8, 2, 3])); for n in [1_u8, 2, 3] { push_bounded(&mut hist, n, 2); } push_bounded(&mut ov, 4, 2); assert!(hist.into_iter().collect::<Vec<_>>() == vec![2, 3] && ov.len() == 3); let ((tasks, done), (raw, holds)) = ((ActiveTasks::default(), Arc::new(AtomicBool::new(false))), (Arc::new(MemoryWallet::new(ManualClock::new(UnixMillis(10)))), ActiveHolds::default())); assert_eq!(format!("{tasks:?}"), "ActiveTasks(..)"); tasks.drain().await; let (fl, slp) = (Arc::clone(&done), tasks.clone()); tasks.spawn(async move { slp.sleep(Duration::from_millis(15)).await; fl.store(true, SeqCst); }); tasks.drain().await; assert!(done.load(SeqCst));
            let (tw, account, key, usd) = (TrackedWallet::new(Arc::clone(&raw), holds.clone()), AccountId("a".into()), KeyId("k".into()), |m| Money { currency: Currency::Usd, minor_units: m }); raw.open_account(&account, Currency::Usd).await.unwrap(); assert!(raw.credit(&account, &CreditId("c-at".into()), usd(20)).await.is_ok()); let ([r1, r2], blk, late) = (["r-ab", "r-cl"].map(|s| RequestId(s.into())), tasks.clone(), Arc::new(AtomicBool::new(false))); let lf = Arc::clone(&late); scope_active_hold(async { assert!(tw.hold(&account, &r1, &key, None, usd(10)).await.is_ok() && holds.contains(&account, &r1)); tasks.spawn(async move { blk.sleep(Duration::from_secs(60)).await; }); }).await; assert!(holds.contains(&account, &r1)); tasks.abort_all(); tokio::time::timeout(Duration::from_millis(200), tasks.drain()).await.unwrap(); assert!(!holds.contains(&account, &r1));
            scope_active_hold(async { assert!(tw.hold(&account, &r2, &key, None, usd(10)).await.is_ok() && holds.contains(&account, &r2)); tasks.spawn(async move { lf.store(true, SeqCst); }); assert!(!holds.contains(&account, &r2)); }).await; tasks.drain().await; assert!(!late.load(SeqCst) && !holds.contains(&account, &r2));
            let root = std::env::temp_dir().join(format!("relay-spool-ut-{}-{}", std::process::id(), super::SPOOL_SEQ.fetch_add(1, SeqCst))); let dir = root.join("nested").join("spool"); let mut synced = Vec::new(); super::create_dir_durable_with(&dir, |p| { synced.push(p.to_path_buf()); Ok(()) }).unwrap(); assert!(synced.ends_with(&[std::env::temp_dir(), root.clone(), root.join("nested"), dir.clone()])); synced.clear(); super::create_dir_durable_with(&dir, |p| { synced.push(p.to_path_buf()); Ok(()) }).unwrap(); assert!(synced.ends_with(&[std::env::temp_dir(), root.clone(), root.join("nested"), dir.clone()]) && super::create_dir_durable_with(&dir, |_| Err(std::io::Error::other("sync"))).is_err());
            let ((a1, a2), p1) = ((ActiveHolds::default(), ActiveHolds::default()), PendingSettlements::open(dir.clone(), &ActiveHolds::default()).unwrap()); assert_eq!(PendingSettlements::open_with_attempts(dir.clone(), &a2, 2, None).unwrap_err().kind(), std::io::ErrorKind::WouldBlock); let mk_b = |cur, cust| { let m = Money { currency: cur, minor_units: 3 }; let tp = TokenPrices { input: m, cached_input: m, output: m }; PricingBasis { channel: ChannelId("ch".into()), model: ModelId("m".into()), price: SellingPriceVersionId("v1".into()), cost: tp, selling: tp, customer: cust, at: UnixMillis(9) } }; let cases = [((AccountId("a1".into()), RequestId("r1".into()), HoldId("h1".into())), usd(7), mk_b(Currency::Usd, CustomerType::Cheapest)), ((AccountId("a2".into()), RequestId("r2".into()), HoldId("h2".into())), Money { currency: Currency::Cny, minor_units: 11 }, mk_b(Currency::Cny, CustomerType::Quality)), ((AccountId("a3".into()), RequestId("r3".into()), HoldId("h3".into())), usd(13), mk_b(Currency::Usd, CustomerType::Stable))]; for (k, m, b) in &cases { p1.record(&a1, k.clone(), (*m, b.clone())); assert!(p1.persist_bounded(Some(k), None).await.is_ok() && !super::is_spool_unhealthy(&p1.0) && !p1.is_clean()); } assert!(p1.drain_spool_until(tokio::time::Instant::now() + Duration::from_secs(2)).await.is_ok() && p1.wait_spool_exit_until(tokio::time::Instant::now() + Duration::from_secs(1)).await.is_ok() && p1.persist_spool(Some(&cases[0].0), None).await.is_err());
            std::fs::write(dir.join("ignore.tmp"), b"not-json").unwrap(); let p2 = PendingSettlements::open(dir.clone(), &a2).unwrap(); assert_eq!(p2.len(), 3); for (k, m, b) in &cases { assert!(a2.contains(&k.0, &k.1) && p2.lock().0.get(k) == Some(&(*m, b.clone()))); let _ = p2.finish_entry(&a2, k, None, None).await; assert!(!a2.contains(&k.0, &k.1)); } assert!(p2.drain_spool(Duration::from_secs(2)).await.is_ok() && p2.is_empty() && p2.is_clean()); let p3 = PendingSettlements::open(dir.clone(), &a2).unwrap(); assert!(p3.is_empty() && p3.is_clean());
            let (k0, m0, b0) = &cases[0]; let fp0 = super::spool_file(&dir, k0); super::write_spool_file(&fp0, &super::SpoolEntry::from_parts(k0, *m0, b0)).unwrap(); p3.import_spool(&a2).await; assert!(p3.len() == 1 && a2.contains(&k0.0, &k0.1) && super::remove_spool_file(&dir.join("nope.json")).is_ok() && (!cfg!(unix) || super::remove_spool_file(&dir.join("missing/nope.json")).is_err()) && super::remove_spool_file(&dir).is_err() && (!cfg!(unix) || super::sync_dir(&dir.join("missing")).is_err())); let (ntx, mut nrx) = tokio::sync::mpsc::unbounded_channel(); std::fs::remove_file(&fp0).unwrap(); std::fs::create_dir(&fp0).unwrap(); std::fs::write(fp0.join("x"), b"1").unwrap(); let _ = p3.finish_entry(&a2, k0, None, Some(&ntx)).await; assert!(nrx.try_recv().unwrap().reason.starts_with("spool_remove_failed:") && p3.unflushed().iter().any(|u| u.reason.starts_with("spool_remove_failed:"))); p3.import_spool(&a2).await; assert!(p3.is_empty()); std::fs::remove_dir_all(&fp0).unwrap(); p3.retry_tombstones(Some(&ntx)).await; assert_eq!(p3.unflushed().len(), 0);
            let _ = std::fs::remove_dir_all(&dir); std::fs::write(&dir, b"file-blocks-dir").unwrap(); p3.record(&a2, k0.clone(), (*m0, b0.clone())); let p3c = p3.clone(); let k0c = k0.clone(); let ntxc = ntx.clone(); let ab = tokio::spawn(async move { let _ = p3c.persist_spool(Some(&k0c), Some(&ntxc)).await; }); tokio::task::yield_now().await; ab.abort(); let _ = ab.await; assert!(p3.drain_spool(Duration::from_secs(2)).await.is_err() && p3.drain_spool_until(tokio::time::Instant::now() + Duration::from_secs(1)).await.is_err() && p3.wait_spool_exit_until(tokio::time::Instant::now() + Duration::from_secs(1)).await.is_err() && nrx.try_recv().unwrap().reason.starts_with("spool_failed:") && p3.unflushed()[0].reason.starts_with("spool_failed:")); let lazy = sqlx::PgPool::connect_lazy("postgres://u:p@127.0.0.1:1/db").unwrap(); lazy.close().await; let pw_bad = super::PersistingWallet::new(Arc::new(billing_postgres::PostgresWallet::new(lazy, crate::billing::SystemClock)), a2.clone(), p3.clone()); p3.lock().2 .1 = Some(ntx.clone()); let dual_err = pw_bad.settle(&k0.0, &k0.1, &k0.2, *m0, b0).await.unwrap_err(); assert!(format!("{dual_err:?}").contains("settlement unpersisted") && std::iter::from_fn(|| nrx.try_recv().ok()).any(|u| u.reason.starts_with("unpersisted_settlement:")) && super::is_spool_unhealthy(&p3.0) && !super::is_spool_unhealthy(&PendingSettlements::default().0) && format!("{:?}", pw_bad.hold(&account, &r1, &key, None, usd(1)).await.unwrap_err()).contains("pending settlement spool unavailable")); let _ = std::fs::remove_file(&dir); #[cfg(unix)] { use std::os::unix::fs::PermissionsExt as _; std::fs::create_dir_all(&dir).unwrap(); std::fs::set_permissions(&dir, std::fs::Permissions::from_mode(0o1700)).unwrap(); assert_eq!(PendingSettlements::open(dir.clone(), &ActiveHolds::default()).unwrap_err().kind(), std::io::ErrorKind::PermissionDenied); let _ = std::fs::remove_dir_all(&dir); } super::create_dir_durable(&dir).unwrap();
            let p4 = PendingSettlements::open(dir.clone(), &ActiveHolds::default()).unwrap(); p4.record(&a2, k0.clone(), (*m0, b0.clone())); p4.lock().2 .5.insert((k0.clone(), false)); assert_eq!(p4.persist_bounded(Some(k0), None).await.unwrap_err().kind(), std::io::ErrorKind::WouldBlock); p4.lock().2 .5.clear(); if let super::SpoolHandle::Open(ref w) = p4.lock().2 .0 { w.queued.store(super::SPOOL_BACKPRESSURE, SeqCst); } assert!(super::is_spool_unhealthy(&p4.0)); if let super::SpoolHandle::Open(ref w) = p4.lock().2 .0 { w.queued.store(0, SeqCst); } assert!(!super::is_spool_unhealthy(&p4.0)); let (p4h, (htx, hrx), (rtx, rrx)) = (p4.clone(), std::sync::mpsc::channel(), std::sync::mpsc::channel()); let h_to = std::thread::spawn(move || { let _g = p4h.lock(); let _ = htx.send(()); let _ = rrx.recv(); }); hrx.recv().unwrap(); assert_eq!(p4.drain_spool_until(tokio::time::Instant::now()).await.unwrap_err().kind(), std::io::ErrorKind::TimedOut); let _ = rtx.send(()); h_to.join().unwrap(); let (mut al, (atx, mut arx)) = (Vec::new(), tokio::sync::mpsc::unbounded_channel()); assert!(super::fail_batch(&mut p4.lock(), vec![(k0.clone(), *m0, super::broken_spool())], false, Some(&atx), &mut al, Some(tokio::time::Instant::now())) && al.is_empty() && super::send_alerts(vec![(atx, super::mk_unflushed(k0, *m0, "x".into()))], Some(tokio::time::Instant::now())) && arx.try_recv().is_err()); assert_eq!(p4.drain_spool_until(tokio::time::Instant::now()).await.unwrap_err().kind(), std::io::ErrorKind::TimedOut); let (p4c, (ltx, lrx)) = (p4.clone(), std::sync::mpsc::channel()); let h_lk = std::thread::spawn(move || { let _g = p4c.lock(); let _ = ltx.send(()); std::thread::sleep(Duration::from_millis(15)); }); lrx.recv().unwrap(); assert_eq!(p4.wait_spool_exit_until(tokio::time::Instant::now() + Duration::from_secs(2)).await.unwrap_err().kind(), std::io::ErrorKind::TimedOut); h_lk.join().unwrap(); drop(p4);
            let bd = root.join("bound"); assert_eq!(PendingSettlements::open_bound(bd.clone(), &a2, "tg1", true).unwrap_err().kind(), std::io::ErrorKind::NotFound); let pb = PendingSettlements::open_bound(bd.clone(), &a2, "tg1", false).unwrap(); assert!(pb.drain_spool(Duration::from_secs(1)).await.is_ok()); drop(pb); assert_eq!(PendingSettlements::open_bound(bd.clone(), &a2, "tg2", true).unwrap_err().kind(), std::io::ErrorKind::InvalidData); let pb2 = PendingSettlements::open_bound(bd.clone(), &a2, "tg1", true).unwrap(); assert!(pb2.drain_spool(Duration::from_secs(1)).await.is_ok()); drop(pb2); let pb3 = PendingSettlements::open_bound(bd.clone(), &a2, "tg2", false).unwrap(); assert!(pb3.drain_spool(Duration::from_secs(1)).await.is_ok()); drop(pb3); assert_eq!(PendingSettlements::open_bound(bd.clone(), &a2, "tg1", true).unwrap_err().kind(), std::io::ErrorKind::InvalidData); let pb4 = PendingSettlements::open_bound(bd.clone(), &a2, "tg2", true).unwrap(); assert!(pb4.drain_spool(Duration::from_secs(1)).await.is_ok()); drop(pb4); std::fs::remove_file(bd.join(".spool.id")).unwrap(); assert_eq!(PendingSettlements::open_bound(bd, &a2, "tg2", true).unwrap_err().kind(), std::io::ErrorKind::NotFound);
            std::fs::write(dir.join("bad.json"), b"{bad").unwrap(); assert!(super::read_spool_entries(&dir, false).unwrap().is_empty() && PendingSettlements::open(dir.clone(), &ActiveHolds::default()).unwrap_err().kind() == std::io::ErrorKind::InvalidData); let _ = std::fs::remove_dir_all(&root);
        }
    }
}
