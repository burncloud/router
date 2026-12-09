//! 定时抓价执行器：复用 `pricing-fetch` 与 `pricing-openai`，强制按官网全价（`1/1`，不抓折扣）更新目标渠道售价并写结构化 `JSON` 日志。

use std::collections::BTreeMap;
use std::sync::{Mutex, PoisonError};
use std::{fmt, future::Future, io::Write, path::Path, process::Command, str, time::Duration};

use ::billing::errors::{PriceVersionError as PvErr, PriceVersionRejection as PvRej};
use ::billing::model::{
    DiscountRatio, OfficialPriceVersion, OfficialPriceVersionId, SellingPriceVersion,
    SellingPriceVersionId, TokenPrices, VersionOrigin,
};
use kernel::model::{ChannelId, ModelId, PlatformId, UnixMillis};
use kernel::ports::Clock;
use pricing_fetch::{self as pf, FetchInterval, ScheduleError, ScheduleReport, StopSignal, Timer};
use pricing_guard::{ChangeThreshold, FetchStatus, MappingStatus};
use pricing_openai::{self as po, OpenAiModelKey as MKey, OpenAiTokenPrices as Prices};
use pricing_postgres::{self as pp, PostgresPriceVersions};
use serde::Deserialize;
use serde_json::{json, Value};

use crate::{billing::SystemClock, load_db_section, ConfigError, DatabaseConfig};

/// 默认目标渠道标识（七牛云官网全价跑通）。
pub const DEFAULT_CHANNEL: &str = "qiniu";
/// 默认抓取间隔（秒）。
pub const DEFAULT_INTERVAL_SECS: u64 = 3600;
/// 默认待确认去重有效时间窗口（秒，24 小时）。
pub const DEFAULT_PENDING_TTL_SECS: u64 = 86_400;
const FETCH_ERR: &str = "http fetch failed";
const OFFICIAL_ORIGIN: &str = "relay-pricing:openai";
const FULL_RATIO: DiscountRatio = DiscountRatio {
    numerator: 1,
    denominator: 1,
};
const CURL_ARGS: &str =
    "-fsSL --max-redirs 5 --noproxy localhost,127.0.0.1 --max-time 30 --proto =http,https --proto-redir =http,https -w :%{http_code} --";
#[derive(Debug, Default, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct PricingToml {
    channel: Option<String>,
    interval_secs: Option<u64>,
    official_url: Option<String>,
    pending_ttl_secs: Option<u64>,
}
impl PricingToml {
    pub(crate) fn resolve(self) -> Result<PricingConfig, SettingsError> {
        let ch = self.channel.as_deref().unwrap_or(DEFAULT_CHANNEL);
        let iv = self.interval_secs.unwrap_or(DEFAULT_INTERVAL_SECS);
        let url = self.official_url.as_deref();
        let url = url.unwrap_or(po::OPENAI_PRICING_URL);
        let mut cfg = PricingConfig::new(ch, iv, url)?;
        if let Some(ttl) = self.pending_ttl_secs {
            cfg = cfg.with_pending_ttl(secs_to_interval(ttl)?);
        }
        Ok(cfg)
    }
}
fn secs_to_interval(secs: u64) -> Result<FetchInterval, SettingsError> {
    secs.checked_mul(1_000)
        .and_then(|v| FetchInterval::from_millis(v).ok())
        .ok_or(SettingsError::InvalidInterval)
}
/// `[pricing]` 配置校验失败的原因：`InvalidChannel` 渠道为空或含 `NUL`；`InvalidInterval` 间隔或待确认有效期为 0 或溢出；`InvalidUrl` 地址非法。
#[allow(missing_docs, reason = "变体说明写在枚举文档里")]
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum SettingsError {
    #[error("pricing channel must be non-empty without NUL")]
    InvalidChannel,
    #[error("pricing interval must be positive and within millisecond bounds")]
    InvalidInterval,
    #[error("pricing official_url must be a valid http(s) URL without credentials")]
    InvalidUrl,
}
/// 经校验后的定时抓价配置。`Debug` 脱敏，不输出地址细节。
#[derive(Clone, PartialEq, Eq)]
pub struct PricingConfig {
    channel: ChannelId,
    interval: FetchInterval,
    official_url: String,
    pending_ttl: FetchInterval,
}
impl fmt::Debug for PricingConfig {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("PricingConfig(..)")
    }
}
impl PricingConfig {
    /// 构造并校验定时抓价配置。
    ///
    /// # Errors
    /// 渠道、间隔或地址不合法时返回对应的 [`SettingsError`]。
    pub fn new(ch: &str, iv: u64, url: &str) -> Result<Self, SettingsError> {
        if ch.trim().is_empty() || ch.contains('\0') {
            return Err(SettingsError::InvalidChannel);
        }
        let interval = secs_to_interval(iv)?;
        let pending_ttl = secs_to_interval(DEFAULT_PENDING_TTL_SECS)?;
        if !valid_url(url) {
            return Err(SettingsError::InvalidUrl);
        }
        Ok(Self {
            channel: ChannelId(ch.to_owned()),
            interval,
            official_url: url.to_owned(),
            pending_ttl,
        })
    }
    /// 设置待确认去重有效时间窗口（超过该窗口的待确认记录不再抑制重新入队与告警）。
    #[must_use]
    pub const fn with_pending_ttl(mut self, pending_ttl: FetchInterval) -> Self {
        self.pending_ttl = pending_ttl;
        self
    }
    /// 返回目标渠道标识。
    #[must_use]
    pub const fn channel(&self) -> &ChannelId {
        &self.channel
    }
    /// 返回调度间隔。
    #[must_use]
    pub const fn interval(&self) -> FetchInterval {
        self.interval
    }
    /// 返回待确认去重有效时间窗口。
    #[must_use]
    pub const fn pending_ttl(&self) -> FetchInterval {
        self.pending_ttl
    }
    /// 返回官网价格页地址。
    #[must_use]
    pub fn official_url(&self) -> &str {
        &self.official_url
    }
}
/// 定时抓价循环异常中止的错误：`Config` 内置源标识非法；`Schedule` 调度时钟溢出。
#[allow(missing_docs, reason = "变体说明写在枚举文档里")]
#[derive(Debug, thiserror::Error)]
pub enum FetcherError {
    #[error("invalid pricing fetcher configuration")]
    Config,
    #[error("pricing schedule failed: {0}")]
    Schedule(#[source] ScheduleError),
}
/// 基于系统时钟与 `tokio::time::sleep` 的生产定时器。
#[derive(Debug, Clone, Copy, Default)]
pub struct TokioTimer;
impl Clock for TokioTimer {
    fn now(&self) -> UnixMillis {
        SystemClock.now()
    }
}
impl Timer for TokioTimer {
    fn sleep_until(&self, deadline: UnixMillis) -> impl Future<Output = ()> + Send {
        let ms = deadline.0.saturating_sub(self.now().0);
        tokio::time::sleep(Duration::from_millis(ms))
    }
}
/// 从配置文件读取 `[database]` 与可选 `[pricing]` 配置，解析失败不回显敏感值。
///
/// # Errors
/// 文件不可读、`TOML` 不合法、缺少 `[database]` 或数据库/抓价配置不合法时返回 [`ConfigError`]。
pub fn load_config(path: &Path) -> Result<(DatabaseConfig, PricingConfig), ConfigError> {
    let (db, pricing) = load_db_section(path)?;
    let pe = |_| ConfigError::Parse {
        path: path.to_path_buf(),
    };
    Ok((db, pricing.unwrap_or_default().resolve().map_err(pe)?))
}
/// 通过 `curl` 拉取公开的 `HTTP`/`HTTPS` 价格文档（跟随 `http`/`https` 重定向，最多 5 次，不传凭据）。
///
/// # Errors
/// 进程启动失败、远端返回非 2xx、超时或正文不是合法 `UTF-8` 时返回脱敏错误说明。
pub async fn fetch_http(url: String) -> Result<String, String> {
    tokio::task::spawn_blocking(move || {
        let args = CURL_ARGS.split_whitespace();
        let out = Command::new("curl").args(args).arg(&url).output();
        let mut out = out.map_err(|_| FETCH_ERR.to_owned())?;
        let pos = out.stdout.iter().rposition(|&b| b == b':');
        let Some(pos) = pos.filter(|_| out.status.success()) else {
            return Err(FETCH_ERR.to_owned());
        };
        let tail = out.stdout.split_off(pos);
        let raw = tail.strip_prefix(b":").unwrap_or_default();
        let code: Option<u16> = str::from_utf8(raw).ok().and_then(|s| s.parse().ok());
        if !matches!(code, Some(200..=299)) {
            return Err(FETCH_ERR.to_owned());
        }
        String::from_utf8(out.stdout).map_err(|_| String::from("http body not utf-8"))
    })
    .await
    .map_err(|_| FETCH_ERR.to_owned())?
}
/// 按计划定时抓取官网价、强制按官网全价（`1/1`，不抓折扣）更新目标渠道售价，并写结构化 `JSON` 日志。
///
/// 仅当官网价未变、目标渠道当前售价系数为 `1/1`（或未配置），且当前已生效售价（或有效窗口内最新且未处理的待确认候选售价）与官网全价一致时才跳过写入；即使官网价与当前售价一致或命中待确认去重，只要目标渠道当前生效的 `sale_coefficient` 非 `1/1`，仍会进入写入路径，按当前时刻写入 `1/1` 系数版本并写出独立的 `pricing_sale_coefficient_reset` 结构化日志事件（含旧系数、新系数及 `"threshold_review": false`）。该系数重置属于渠道级写入，**不走** `ChangeThreshold` 变动阈值审核（各模型候选售价仍走 `ChangeThreshold` 审核）；同毫秒已有非 `1/1` 系数则本轮失败，绝不沿用非 `1/1` 系数；配置目标渠道时须确认该渠道下没有其他平台模型依赖非 `1/1` 渠道系数。
///
/// 待确认去重仅检查该渠道该模型在当前时刻之前（含当前时刻）最新的一条带候选时刻的待确认记录，且须同时满足：未超过 `pending_ttl` 有效时间窗口（`at - candidate_at < pending_ttl`）、尚无更晚或同 ID 的已生效售价、其候选售价等于目标全价且绑定当前生效的官网价版本（因此价格回落后再涨、`A → B → A` 或候选过期均会重新入队并告警）。命中待确认去重跳过写入时（含 `1/1` 系数在 `current` 路径判未变动，以及非 `1/1` 系数在 `write` 路径重置系数后跳过），均写出 `pricing_pending_deduped` 结构化日志事件；同一模型持续命中同一待确认记录多轮时仅首次输出，不每轮重复刷日志。
///
/// # Errors
/// 内置源配置非法返回 [`FetcherError::Config`]；调度时钟溢出返回 [`FetcherError::Schedule`]。
pub async fn run_with<F, Fut, Tmr: Timer, W: Write + Send>(
    store: PostgresPriceVersions,
    cfg: &PricingConfig,
    fetcher: F,
    timer: &Tmr,
    stop: &StopSignal,
    log: W,
) -> Result<ScheduleReport, FetcherError>
where
    F: Fn() -> Fut + Send + Sync,
    Fut: Future<Output = Result<String, String>> + Send,
{
    let sid = pf::SourceId::new(po::OPENAI_SOURCE_ID).map_err(|_| FetcherError::Config)?;
    let origin = VersionOrigin(String::from(OFFICIAL_ORIGIN));
    let official = po::OfficialPriceSink::new(store, origin).map_err(|_| FetcherError::Config)?;
    let log = JsonLog(Mutex::new(log));
    let (ch, ms) = (&cfg.channel.0, cfg.interval.as_millis());
    log.emit(&json!({"event":"pricing_fetch_started","source":sid.as_str(),"channel":ch,"interval_ms":ms}));
    let observed = Mutex::new(BTreeMap::new());
    let src = ObservedSource {
        inner: po::OpenAiPricingSource::new(sid, fetcher),
        fetched: &observed,
    };
    let sink = FullPriceSink {
        official,
        channel: &cfg.channel,
        pending_ttl: cfg.pending_ttl,
        log: &log,
        fetched: &observed,
        deduped_log: Mutex::new(BTreeMap::new()),
    };
    let rep = pf::run_scheduled(&src, &sink, &log, timer, cfg.interval, stop)
        .await
        .map_err(FetcherError::Schedule)?;
    log.emit(&json!({"event":"pricing_fetch_stopped","channel":ch,"runs":rep.runs,"written_runs":rep.written_runs,"unchanged_runs":rep.unchanged_runs,"failed_runs":rep.failed_runs}));
    Ok(rep)
}
fn valid_url(raw: &str) -> bool {
    let Some(rest) = raw
        .strip_prefix("https://")
        .or_else(|| raw.strip_prefix("http://"))
    else {
        return false;
    };
    let host = rest.split(['/', '?', '#']).next().unwrap_or("");
    !host.is_empty() && !host.contains('@') && !raw.bytes().any(|b| b <= b' ' || b == 0x7f)
}
#[derive(Debug, thiserror::Error)]
#[error("pricing store failed")]
struct SinkError;
struct JsonLog<W>(Mutex<W>);
impl<W: Write> JsonLog<W> {
    fn emit(&self, rec: &Value) {
        let mut g = self.0.lock().unwrap_or_else(PoisonError::into_inner);
        let _ = writeln!(g, "{rec}");
        let _ = g.flush();
    }
}
impl<W: Write + Send> pf::FailureSink<SinkError> for JsonLog<W> {
    fn report(&self, f: pf::FetchFailure<SinkError>) -> impl Future<Output = ()> + Send {
        let mut kind = "store";
        if let pf::FailureReason::Source(src) = &f.reason {
            let is_fetch = matches!(src, pf::SourceError::Fetch(_));
            kind = if is_fetch { "fetch" } else { "parse" };
        }
        self.emit(&json!({"event":"pricing_fetch_failed","source":f.source.as_str(),"at":f.at.0,"kind":kind}));
        std::future::ready(())
    }
}
impl<W: Write + Send> pp::AlertSink for JsonLog<W> {
    fn alert(&self, e: &pp::PendingConfirmation) {
        let cat = e.candidate_at.map(|ts| ts.0);
        self.emit(&json!({"event":"pricing_confirmation_pending","id":e.id,"channel":e.channel.0,"model":e.model.0,"at":e.created_at.0,"candidate_at":cat,"reasons":e.reasons}));
    }
}
struct ObservedSource<'a, F> {
    inner: po::OpenAiPricingSource<F>,
    fetched: &'a Mutex<BTreeMap<MKey, Prices>>,
}
impl<F, Fut> pf::FetchSource for ObservedSource<'_, F>
where
    F: Fn() -> Fut + Send + Sync,
    Fut: Future<Output = Result<String, String>> + Send,
{
    type Key = MKey;
    type Value = Prices;
    fn id(&self) -> &pf::SourceId {
        self.inner.id()
    }
    async fn fetch(&self) -> Result<BTreeMap<Self::Key, Self::Value>, pf::SourceError> {
        let records = self.inner.fetch().await?;
        let mut guard = self.fetched.lock().unwrap_or_else(PoisonError::into_inner);
        guard.clone_from(&records);
        drop(guard);
        Ok(records)
    }
}
struct PendingMatch {
    id: String,
    candidate_at: UnixMillis,
}
struct FullPriceSink<'a, W> {
    official: po::OfficialPriceSink<PostgresPriceVersions>,
    channel: &'a ChannelId,
    pending_ttl: FetchInterval,
    log: &'a JsonLog<W>,
    fetched: &'a Mutex<BTreeMap<MKey, Prices>>,
    deduped_log: Mutex<BTreeMap<MKey, String>>,
}
impl<W: Write + Send> FullPriceSink<'_, W> {
    async fn official_at_opt(
        &self,
        model: &ModelId,
        at: UnixMillis,
    ) -> Result<Option<OfficialPriceVersion>, SinkError> {
        let plat = PlatformId(po::OPENAI_PLATFORM_ID.to_owned());
        match self.official.store().official_at(&plat, model, at).await {
            Ok(ver) => Ok(Some(ver)),
            Err(PvErr::Rejected(PvRej::NoEffectiveVersion)) => Ok(None),
            Err(PvErr::Rejected(PvRej::DuplicateEffectiveAt) | PvErr::Storage(_)) => Err(SinkError),
        }
    }
    async fn selling_at_opt(
        &self,
        model: &ModelId,
        at: UnixMillis,
    ) -> Result<Option<SellingPriceVersion>, SinkError> {
        match self
            .official
            .store()
            .selling_at(self.channel, model, at)
            .await
        {
            Ok(ver) => Ok(Some(ver)),
            Err(PvErr::Rejected(PvRej::NoEffectiveVersion)) => Ok(None),
            Err(PvErr::Rejected(PvRej::DuplicateEffectiveAt) | PvErr::Storage(_)) => Err(SinkError),
        }
    }
    async fn sale_coefficient_opt(
        &self,
        at: UnixMillis,
    ) -> Result<Option<pp::SaleCoefficientVersion>, SinkError> {
        match self
            .official
            .store()
            .sale_coefficient_at(self.channel, at)
            .await
        {
            Ok(ver) => Ok(Some(ver)),
            Err(PvErr::Rejected(PvRej::NoEffectiveVersion)) => Ok(None),
            Err(PvErr::Rejected(PvRej::DuplicateEffectiveAt) | PvErr::Storage(_)) => Err(SinkError),
        }
    }
    async fn is_full_coefficient(&self, at: UnixMillis) -> Result<bool, SinkError> {
        let coef = self.sale_coefficient_opt(at).await?;
        Ok(coef.is_none_or(|ver| ver.coefficient.numerator == ver.coefficient.denominator))
    }
    async fn ensure_full_coefficient(&self, at: UnixMillis) -> Result<(), SinkError> {
        let Some(ver) = self.sale_coefficient_opt(at).await? else {
            return Ok(());
        };
        let prev = ver.coefficient;
        if prev.numerator == prev.denominator {
            return Ok(());
        }
        let id = format!("fetch:coef:{}:{}", self.channel.0, at.0);
        let (ch, orig) = (self.channel.clone(), VersionOrigin(OFFICIAL_ORIGIN.into()));
        let coef = pp::SaleCoefficientVersion::new(id.clone(), ch, FULL_RATIO, at, orig);
        let inserted = self.official.store().insert_sale_coefficient(coef).await;
        inserted.map_err(|_| SinkError)?;
        self.log.emit(&json!({
            "event": "pricing_sale_coefficient_reset",
            "id": id,
            "channel": self.channel.0,
            "at": at.0,
            "scope": "channel",
            "previous_numerator": prev.numerator,
            "previous_denominator": prev.denominator,
            "numerator": FULL_RATIO.numerator,
            "denominator": FULL_RATIO.denominator,
            "threshold_review": false
        }));
        Ok(())
    }
    fn fetched_equals(&self, key: &MKey, val: &Prices) -> bool {
        let guard = self.fetched.lock().unwrap_or_else(PoisonError::into_inner);
        guard.get(key) == Some(val)
    }
    fn emit_deduped(&self, key: &MKey, at: UnixMillis, hit: &PendingMatch) {
        let mut guard = self
            .deduped_log
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        if guard.get(key) == Some(&hit.id) {
            return;
        }
        guard.insert(key.clone(), hit.id.clone());
        drop(guard);
        self.log.emit(&json!({
            "event": "pricing_pending_deduped",
            "channel": self.channel.0,
            "model": key.as_str(),
            "at": at.0,
            "pending_id": hit.id,
            "candidate_at": hit.candidate_at.0
        }));
    }
    async fn find_pending(
        &self,
        model: &ModelId,
        target: TokenPrices,
        at: UnixMillis,
        selling: Option<&SellingPriceVersion>,
        official_id: &OfficialPriceVersionId,
    ) -> Result<Option<PendingMatch>, SinkError> {
        let st = self.official.store();
        let entries = st.pending_confirmations().await.map_err(|_| SinkError)?;
        let latest = entries
            .into_iter()
            .filter(|e| e.channel == *self.channel && e.model == *model)
            .filter_map(|e| e.candidate_at.filter(|cat| *cat <= at).map(|cat| (cat, e)))
            .max_by_key(|(cat, _)| cat.0);
        let Some((cat, entry)) = latest else {
            return Ok(None);
        };
        if at.0.saturating_sub(cat.0) >= self.pending_ttl.as_millis() {
            return Ok(None);
        }
        if selling.is_some_and(|ver| ver.effective_at > cat) {
            return Ok(None);
        }
        match st.candidate_at(self.channel, model, cat).await {
            Ok(cand)
                if cand.effective_at == cat
                    && cand.selling == target
                    && cand.official == *official_id
                    && selling.is_none_or(|ver| ver.id != cand.id) =>
            {
                Ok(Some(PendingMatch {
                    id: entry.id,
                    candidate_at: cat,
                }))
            }
            Ok(_) | Err(PvErr::Rejected(PvRej::NoEffectiveVersion)) => Ok(None),
            Err(PvErr::Rejected(PvRej::DuplicateEffectiveAt) | PvErr::Storage(_)) => Err(SinkError),
        }
    }
}
fn prices_from_token(prices: TokenPrices) -> Prices {
    let cached = (prices.cached_input.minor_units != 0).then_some(prices.cached_input);
    let std_ctx = po::ContextTokenPrices::new(prices.input, cached, prices.output, None, None);
    Prices::new(std_ctx, None)
}
impl<W: Write + Send> pf::VersionSink<MKey, Prices> for FullPriceSink<'_, W> {
    type Error = SinkError;
    async fn current(&self, key: &MKey, at: UnixMillis) -> Result<Option<Prices>, SinkError> {
        let model = key.to_model_id();
        let Some(off_ver) = self.official_at_opt(&model, at).await? else {
            return Ok(None);
        };
        if !self.is_full_coefficient(at).await? {
            return Ok(None);
        }
        let cur = prices_from_token(off_ver.prices);
        let selling = self.selling_at_opt(&model, at).await?;
        if selling
            .as_ref()
            .is_some_and(|ver| ver.selling == off_ver.prices)
        {
            return Ok(Some(cur));
        }
        if let Some(hit) = self
            .find_pending(&model, off_ver.prices, at, selling.as_ref(), &off_ver.id)
            .await?
        {
            if self.fetched_equals(key, &cur) {
                self.emit_deduped(key, at, &hit);
            }
            return Ok(Some(cur));
        }
        Ok(None)
    }
    async fn write(&self, key: MKey, val: Prices, at: UnixMillis) -> Result<(), SinkError> {
        let model = key.to_model_id();
        let target = val.to_token_prices().map_err(|_| SinkError)?;
        let cur_off = self.official_at_opt(&model, at).await?;
        let (official_same, official_id) =
            if let Some(ver) = cur_off.filter(|ver| ver.prices == target) {
                (true, ver.id)
            } else {
                let written = self.official.write(key.clone(), val, at).await;
                written.map_err(|_| SinkError)?;
                let ver = self.official_at_opt(&model, at).await?.ok_or(SinkError)?;
                (false, ver.id)
            };
        self.ensure_full_coefficient(at).await?;
        let selling = self.selling_at_opt(&model, at).await?;
        if let Some(hit) = self
            .find_pending(&model, target, at, selling.as_ref(), &official_id)
            .await?
        {
            self.emit_deduped(&key, at, &hit);
            return Ok(());
        }
        if official_same && selling.as_ref().is_some_and(|ver| ver.selling == target) {
            return Ok(());
        }
        let st = self.official.store();
        let plat = PlatformId(po::OPENAI_PLATFORM_ID.to_owned());
        let tag = format!("{}:{}:{}", self.channel.0, key.as_str(), at.0);
        let cid = SellingPriceVersionId(format!("fetch:{tag}"));
        let proposed = st.propose_selling(self.channel, &plat, &model, FULL_RATIO, at, cid);
        let _cand = proposed.await.map_err(|_| SinkError)?;
        let (rid, th) = (format!("fetch:review:{tag}"), ChangeThreshold::default());
        let (fs, ms) = (FetchStatus::Succeeded, MappingStatus::Mapped);
        let chk = pp::CandidateCheck::new(rid, self.channel.clone(), model, at, fs, ms, th);
        let out = st.review_candidate(&chk, self.log).await;
        let promoted = matches!(out.map_err(|_| SinkError)?, pp::ReviewOutcome::Promoted(_));
        let status = if promoted { "promoted" } else { "queued" };
        self.log.emit(&json!({"event":"pricing_price_updated","channel":self.channel.0,"model":key.as_str(),"at":at.0,"status":status}));
        Ok(())
    }
}
