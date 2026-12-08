//! 定时抓价执行器：复用 `pricing-fetch` 与 `pricing-openai`，以七牛官网全价（`1/1`，不抓折扣）更新售价并写结构化 `JSON` 日志。

use std::sync::{Mutex, PoisonError};
use std::{fmt, future::Future, io::Write, path::Path, process::Command, time::Duration};

use ::billing::model::{DiscountRatio, SellingPriceVersionId, VersionOrigin};
use kernel::model::{ChannelId, PlatformId, UnixMillis};
use kernel::ports::Clock;
use pricing_fetch::{
    run_scheduled, FailureReason, FailureSink, FetchFailure, FetchInterval, ScheduleError,
    ScheduleReport, SourceError, SourceId, StopSignal, Timer, VersionSink,
};
use pricing_guard::{ChangeThreshold, FetchStatus, MappingStatus};
use pricing_openai::{
    OfficialPriceSink, OpenAiModelKey, OpenAiPricingSource, OpenAiTokenPrices, OPENAI_PLATFORM_ID,
    OPENAI_PRICING_URL, OPENAI_SOURCE_ID,
};
use pricing_postgres::{
    AlertSink, CandidateCheck, PendingConfirmation, PostgresPriceVersions, ReviewOutcome,
};
use serde::Deserialize;
use serde_json::{json, Value};

use crate::billing::SystemClock;
use crate::{load_db_section, ConfigError, DatabaseConfig};

/// 默认目标渠道标识（七牛云官网全价跑通）。
pub const DEFAULT_CHANNEL: &str = "qiniu";
/// 默认抓取间隔（秒）。
pub const DEFAULT_INTERVAL_SECS: u64 = 3600;
const FETCH_ERR: &str = "http fetch failed";
const CURL_ARGS: &str =
    "-fsS --noproxy localhost,127.0.0.1 --max-time 30 --proto =http,https --proto-redir =http,https --";

#[derive(Debug, Default, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct PricingToml {
    channel: Option<String>,
    interval_secs: Option<u64>,
    official_url: Option<String>,
}
impl PricingToml {
    pub(crate) fn resolve(self) -> Result<PricingConfig, SettingsError> {
        let ch = self.channel.as_deref().unwrap_or(DEFAULT_CHANNEL);
        let iv = self.interval_secs.unwrap_or(DEFAULT_INTERVAL_SECS);
        let url = self.official_url.as_deref().unwrap_or(OPENAI_PRICING_URL);
        PricingConfig::new(ch, iv, url)
    }
}
/// `[pricing]` 配置校验失败的原因：`InvalidChannel` 渠道为空或含 `NUL`；`InvalidInterval` 间隔为 0 或溢出；`InvalidUrl` 地址非法。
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
        let interval = iv
            .checked_mul(1_000)
            .and_then(|v| FetchInterval::from_millis(v).ok())
            .ok_or(SettingsError::InvalidInterval)?;
        if !valid_url(url) {
            return Err(SettingsError::InvalidUrl);
        }
        Ok(Self {
            channel: ChannelId(ch.to_owned()),
            interval,
            official_url: url.to_owned(),
        })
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
/// 通过 `curl` 拉取公开的 `HTTP`/`HTTPS` 价格文档（仅允许 `http`/`https` 协议与重定向，不传凭据）。
///
/// # Errors
/// 进程启动失败、远端返回非 2xx、超时或正文不是合法 `UTF-8` 时返回脱敏错误说明。
pub async fn fetch_http(url: String) -> Result<String, String> {
    tokio::task::spawn_blocking(move || {
        let out = Command::new("curl")
            .args(CURL_ARGS.split_whitespace())
            .arg(&url)
            .output()
            .map_err(|_| FETCH_ERR.to_owned())?;
        if !out.status.success() {
            return Err(FETCH_ERR.to_owned());
        }
        String::from_utf8(out.stdout).map_err(|_| String::from("http body not utf-8"))
    })
    .await
    .map_err(|_| FETCH_ERR.to_owned())?
}
/// 按计划定时抓取官网价、以官网全价（`1/1`，不抓折扣）更新目标渠道售价，并写结构化 `JSON` 日志。
///
/// # Errors
/// 内置源配置非法返回 [`FetcherError::Config`]；调度时钟溢出返回 [`FetcherError::Schedule`]。
pub async fn run_with<F, Fut, Tmr, W>(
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
    Tmr: Timer,
    W: Write + Send,
{
    let sid = SourceId::new(OPENAI_SOURCE_ID).map_err(|_| FetcherError::Config)?;
    let origin = VersionOrigin(String::from("relay-pricing:openai"));
    let official = OfficialPriceSink::new(store, origin).map_err(|_| FetcherError::Config)?;
    let log = JsonLog(Mutex::new(log));
    let (ch, ms) = (&cfg.channel.0, cfg.interval.as_millis());
    log.emit(&json!({"event":"pricing_fetch_started","source":sid.as_str(),"channel":ch,"interval_ms":ms}));
    let src = OpenAiPricingSource::new(sid, fetcher);
    let sink = FullPriceSink {
        official,
        channel: &cfg.channel,
        log: &log,
    };
    let rep = run_scheduled(&src, &sink, &log, timer, cfg.interval, stop)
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
impl<W: Write + Send> FailureSink<SinkError> for JsonLog<W> {
    fn report(&self, f: FetchFailure<SinkError>) -> impl Future<Output = ()> + Send {
        let sk = |s: &SourceError| {
            if matches!(s, SourceError::Fetch(_)) {
                "fetch"
            } else {
                "parse"
            }
        };
        let kind = if let FailureReason::Source(s) = &f.reason {
            sk(s)
        } else {
            "store"
        };
        self.emit(&json!({"event":"pricing_fetch_failed","source":f.source.as_str(),"at":f.at.0,"kind":kind}));
        std::future::ready(())
    }
}
impl<W: Write + Send> AlertSink for JsonLog<W> {
    fn alert(&self, e: &PendingConfirmation) {
        let cat = e.candidate_at.map(|ts| ts.0);
        self.emit(&json!({"event":"pricing_confirmation_pending","id":e.id,"channel":e.channel.0,"model":e.model.0,"at":e.created_at.0,"candidate_at":cat,"reasons":e.reasons}));
    }
}
struct FullPriceSink<'a, W> {
    official: OfficialPriceSink<PostgresPriceVersions>,
    channel: &'a ChannelId,
    log: &'a JsonLog<W>,
}
impl<W: Write + Send> VersionSink<OpenAiModelKey, OpenAiTokenPrices> for FullPriceSink<'_, W> {
    type Error = SinkError;
    fn current(
        &self,
        key: &OpenAiModelKey,
        at: UnixMillis,
    ) -> impl Future<Output = Result<Option<OpenAiTokenPrices>, SinkError>> + Send {
        let fut = self.official.current(key, at);
        async move { fut.await.map_err(|_| SinkError) }
    }
    fn write(
        &self,
        key: OpenAiModelKey,
        val: OpenAiTokenPrices,
        at: UnixMillis,
    ) -> impl Future<Output = Result<(), SinkError>> + Send {
        async move {
            let w = self.official.write(key.clone(), val, at).await;
            w.map_err(|_| SinkError)?;
            let (m, st) = (key.to_model_id(), self.official.store());
            let plat = PlatformId(OPENAI_PLATFORM_ID.to_owned());
            let tag = format!("{}:{}:{}", self.channel.0, key.as_str(), at.0);
            let cid = SellingPriceVersionId(format!("fetch:{tag}"));
            let full = DiscountRatio {
                numerator: 1,
                denominator: 1,
            };
            let p = st.propose_selling(self.channel, &plat, &m, full, at, cid);
            let _c = p.await.map_err(|_| SinkError)?;
            let rid = format!("fetch:review:{tag}");
            let (c, fs, ms, th) = (
                self.channel.clone(),
                FetchStatus::Succeeded,
                MappingStatus::Mapped,
                ChangeThreshold::default(),
            );
            let chk = CandidateCheck::new(rid, c, m, at, fs, ms, th);
            let out = st.review_candidate(&chk, self.log).await;
            let promoted = matches!(out.map_err(|_| SinkError)?, ReviewOutcome::Promoted(_));
            let status = if promoted { "promoted" } else { "queued" };
            self.log.emit(&json!({"event":"pricing_price_updated","channel":self.channel.0,"model":key.as_str(),"at":at.0,"status":status}));
            Ok(())
        }
    }
}
