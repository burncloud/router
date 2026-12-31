#![forbid(unsafe_code)]
#![deny(warnings)]
//! 网关服务端装配层：加载配置、连接存储与迁移，并对外提供聊天转发、健康检查与运营管理 HTTP 服务。
#[cfg(test)]
#[path = "../../../tests/fixtures.rs"]
pub mod fixtures;

use std::fmt;
use std::future::Future;
use std::io::{self, Write};
use std::net::SocketAddr;
use std::ops::Range;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use ::billing::ports::Funding;
use ::identity::ports::KeyLifecycle;

use axum::http::StatusCode;
use axum::middleware::from_fn_with_state;
use axum::routing::get;
use axum::Router;
use kernel::model::{ChannelId, ModelId};
use relay_gateway::{RelayGateway, Services};
use relay_http::{
    ChannelEndpoint, HttpUpstream, Timeouts, UpstreamKey, UpstreamUrl, DEFAULT_CONNECT_TIMEOUT,
    DEFAULT_FIRST_BYTE_TIMEOUT, DEFAULT_IDLE_TIMEOUT,
};
use relay_openai::{ModelLimit, OpenAiChat};
use serde::Deserialize;
use supply::ports::Catalog;
use tokio::net::TcpListener;
mod admin;
pub use admin::{AdminCredential, AdminServices};
pub mod billing;
pub mod catalog;
mod channel_files;
mod channel_metrics;
pub mod chat;
pub mod fetcher;
pub mod identity;
mod local;
pub use local::LocalRoutes;
pub mod migrate;
mod price_reviews;
pub mod pricing;
/// 数据库连接配置。`Debug` 脱敏，不输出连接串。
#[derive(Clone, PartialEq, Eq, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct DatabaseConfig {
    url: String,
    identity_url: String,
    /// 开启基于供应目录的逐次并发和配额准入，默认关闭。
    #[serde(default)]
    pub capacity_control: bool,
    #[serde(default)]
    capacity_loopback: bool,
}
impl fmt::Debug for DatabaseConfig {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("DatabaseConfig(..)")
    }
}
impl DatabaseConfig {
    /// 返回计费与目录共用的数据库连接串。
    #[must_use]
    pub fn url(&self) -> &str {
        &self.url
    }
    /// 返回密钥库的数据库连接串。
    #[must_use]
    pub fn identity_url(&self) -> &str {
        &self.identity_url
    }
    pub(crate) fn is_valid(&self) -> bool {
        !self.url.trim().is_empty()
            && !self.identity_url.trim().is_empty()
            && (!self.capacity_loopback || self.capacity_control)
    }
}
/// 上游超时参数与向后兼容的单地址/密钥配置。`Debug` 脱敏，不输出密钥。
#[derive(Clone, Default, PartialEq, Eq, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct UpstreamConfig {
    url: Option<String>,
    key: Option<String>,
    #[serde(default)]
    require_key_files: bool,
    connect_timeout_ms: Option<u64>,
    first_byte_timeout_ms: Option<u64>,
    response_budget_ms: Option<u64>,
    idle_timeout_ms: Option<u64>,
}
impl fmt::Debug for UpstreamConfig {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("UpstreamConfig(..)")
    }
}
/// 单条渠道的上游 HTTP 目标与鉴权密钥配置。`Debug` 脱敏，不输出密钥。
#[derive(Clone, PartialEq, Eq, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ChannelUpstreamConfig {
    channel: String,
    url: String,
    key: Option<String>,
    key_file: Option<String>,
    #[serde(skip)]
    resolved_file: Option<String>,
    #[serde(skip)]
    source_config: Option<channel_files::Origin>,
    #[serde(default)]
    models: std::collections::BTreeMap<String, String>,
    #[serde(default)]
    usage_lookup: bool,
    #[serde(default)]
    local_engine: bool,
    local_identity: Option<local::Identity>,
    text_protocol: Option<String>,
}
impl fmt::Debug for ChannelUpstreamConfig {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("ChannelUpstreamConfig(..)")
    }
}
impl ChannelUpstreamConfig {
    /// 返回渠道标识。
    #[must_use]
    pub fn channel(&self) -> &str {
        &self.channel
    }
    /// Verify a declared local model before allowing the gateway to listen.
    /// Remote providers do not participate in this loopback protocol.
    pub async fn ready_for_registration(&self, upstream: &HttpUpstream) -> bool {
        if !self.local_engine {
            return true;
        }
        if self.resolved_file.is_none() || self.models.len() != 1 {
            return false;
        }
        let Some(alias) = self.models.values().next() else {
            return false;
        };
        upstream
            .local_model_ready(&ChannelId::new(self.channel.clone()), alias)
            .await
    }

    /// 校验并构造该渠道的 [`ChannelEndpoint`]。
    ///
    /// # Errors
    /// URL 或密钥不合法时返回 [`relay_http::ConfigError`]。
    pub fn endpoint(&self) -> Result<(ChannelId, ChannelEndpoint), relay_http::ConfigError> {
        let url = UpstreamUrl::parse(&self.url)?;
        if self.key_file.is_some() {
            return Err(relay_http::ConfigError::InvalidKey);
        }
        let key = match (&self.source_config, &self.resolved_file, &self.key) {
            (Some(path), Some(file), None) => channel_files::rotating(path.clone(), file.clone()),
            (None, None, Some(key)) => UpstreamKey::new(key)?,
            _ => return Err(relay_http::ConfigError::InvalidKey),
        };
        let endpoint = ChannelEndpoint::new(url, key);
        let endpoint = if self.usage_lookup {
            endpoint.with_usage_lookup()?
        } else {
            endpoint
        };
        let endpoint = if let Some(protocol) = &self.text_protocol {
            if self.resolved_file.is_none() {
                return Err(relay_http::ConfigError::InvalidKey);
            }
            endpoint.with_text_protocol(protocol, &self.models)?
        } else {
            endpoint
        };
        Ok((ChannelId::new(self.channel.clone()), endpoint))
    }
}
impl UpstreamConfig {
    fn timeouts(&self) -> Result<Timeouts, relay_http::ConfigError> {
        let timeouts = Timeouts::new(
            self.connect_timeout_ms
                .map_or(DEFAULT_CONNECT_TIMEOUT, Duration::from_millis),
            self.first_byte_timeout_ms
                .map_or(DEFAULT_FIRST_BYTE_TIMEOUT, Duration::from_millis),
            self.idle_timeout_ms
                .map_or(DEFAULT_IDLE_TIMEOUT, Duration::from_millis),
        )?;
        match self.response_budget_ms {
            Some(ms) => timeouts.with_response_budget(Duration::from_millis(ms)),
            None => Ok(timeouts),
        }
    }
    /// 构造已校验的 [`HttpUpstream`]。
    ///
    /// # Errors
    /// URL、密钥或超时配置不合法时返回 [`relay_http::ConfigError`]。
    pub fn client(&self) -> Result<HttpUpstream, relay_http::ConfigError> {
        if self.require_key_files {
            return Err(relay_http::ConfigError::InvalidKey);
        }
        let url = UpstreamUrl::parse(self.url.as_deref().unwrap_or_default())?;
        let key = UpstreamKey::new(self.key.as_deref().unwrap_or_default())?;
        let timeouts = self.timeouts()?;
        Ok(HttpUpstream::with_timeouts(url, key, timeouts))
    }
    /// 严格按 `[[channels]]` 构造 [`HttpUpstream`]；`channels` 为空时返回 [`relay_http::ConfigError::NoChannels`]，不退回单地址兜底。
    ///
    /// # Errors
    /// 渠道列表为空或任一渠道的渠道名、URL、密钥或超时不合法时返回 [`relay_http::ConfigError`]。
    pub fn channels_client(
        &self,
        channels: &[ChannelUpstreamConfig],
    ) -> Result<HttpUpstream, relay_http::ConfigError> {
        let timeouts = self.timeouts()?;
        if self.require_key_files && channels.iter().any(|ch| ch.resolved_file.is_none()) {
            return Err(relay_http::ConfigError::InvalidKey);
        }
        let entries = channels
            .iter()
            .map(ChannelUpstreamConfig::endpoint)
            .collect::<Result<Vec<_>, _>>()?;
        HttpUpstream::from_channels(entries, timeouts)
    }
    /// 按渠道端点构造 [`HttpUpstream`]；`channels` 为空时退回单地址 [`Self::client`]。
    ///
    /// # Errors
    /// 任一渠道的渠道名、URL、密钥或超时不合法时返回 [`relay_http::ConfigError`]。
    pub fn client_with_channels(
        &self,
        channels: &[ChannelUpstreamConfig],
    ) -> Result<HttpUpstream, relay_http::ConfigError> {
        if channels.is_empty() {
            return self.client();
        }
        self.channels_client(channels)
    }
}
/// 模型最大输出与 USD 整数最小单位（`10^-9`）单价配置。
#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ModelConfig {
    /// 模型标识。
    pub id: String,
    /// 允许的最大输出 token 数。
    pub max_output_tokens: u64,
    /// 输入单价（USD `10^-9` 最小单位）。
    pub input_minor: u64,
    /// 缓存命中输入单价（USD `10^-9` 最小单位）。
    pub cached_minor: u64,
    /// 输出单价（USD `10^-9` 最小单位）。
    pub output_minor: u64,
}
impl ModelConfig {
    /// 转为 `OpenAiChat` 使用的 [`ModelLimit`]。
    #[must_use]
    pub fn limit(&self) -> ModelLimit {
        let (model, max_output_tokens) = (ModelId::new(self.id.clone()), self.max_output_tokens);
        ModelLimit {
            model,
            max_output_tokens,
        }
    }
}
/// 经加载与校验后的网关服务端配置。
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Config {
    listen: SocketAddr,
    admin: Option<AdminCredential>,
    database: Option<DatabaseConfig>,
    upstream: Option<UpstreamConfig>,
    channels: Vec<ChannelUpstreamConfig>,
    models: Vec<ModelConfig>,
    pricing: Option<fetcher::PricingConfig>,
}
impl Config {
    /// 返回服务端监听地址。
    #[must_use]
    pub const fn listen(&self) -> SocketAddr {
        self.listen
    }
    /// 没有 `[admin]` 时是 `None`，此时所有 `/admin` 请求都是 401。
    #[must_use]
    pub const fn admin(&self) -> Option<&AdminCredential> {
        self.admin.as_ref()
    }
    /// 没有 `[database]` 时是 `None`。
    #[must_use]
    pub const fn database(&self) -> Option<&DatabaseConfig> {
        self.database.as_ref()
    }
    /// 没有 `[upstream]` 时是 `None`。
    #[must_use]
    pub const fn upstream(&self) -> Option<&UpstreamConfig> {
        self.upstream.as_ref()
    }
    /// 按渠道配置的上游地址与密钥列表；启用 `[database]` 时必须非空。
    #[must_use]
    pub fn channels(&self) -> &[ChannelUpstreamConfig] {
        &self.channels
    }
    /// 在启用容量控制的入口核对受控密钥文件名与供应目录登记。
    ///
    /// # Errors
    /// 缺少渠道、使用内联密钥、文件引用不匹配或无法读取目录时拒绝启动。
    pub async fn check_capacity_bindings(
        &self,
        pool: &sqlx::PgPool,
    ) -> Result<channel_registry::capacity::Control, channel_registry::capacity::Error> {
        use channel_registry::capacity::{Control, Error};
        let db = self.database().ok_or(Error::Invalid)?;
        if !db.capacity_control
            || !self
                .upstream()
                .is_some_and(|up| up.require_key_files && up.key.is_none() && up.url.is_none())
        {
            return Err(Error::Invalid);
        }
        let mut registered = Vec::new();
        let registry = channel_registry::ChannelRegistry::new(pool.clone());
        for ch in self.channels() {
            let record = registry
                .get(&ChannelId::new(ch.channel.clone()))
                .await
                .map_err(|_| Error::Missing)?;
            if ch.resolved_file.as_deref() != Some(record.key_ref.0.as_str())
                || !channel_files::matches_endpoint(ch, record.endpoint(), db.capacity_loopback)
            {
                return Err(Error::Conflict);
            }
            registered.push(record);
        }
        Control::new(pool.clone()).with_registrations(registered)
    }
    /// Bind the public name and alias checked at local engine registration.
    #[must_use]
    pub fn local_models(&self) -> supply_postgres::LocalModels {
        supply_postgres::LocalModels::new(
            self.channels
                .iter()
                .filter(|c| c.local_engine)
                .filter_map(|c| {
                    let (name, alias) = c.models.first_key_value()?;
                    Some((c.channel.clone(), (name.clone(), alias.clone())))
                })
                .collect(),
        )
    }

    /// Apply the validated provider names to a catalog reader. Prices still use public identifiers.
    #[must_use]
    pub fn catalog_reader(
        &self,
        catalog: supply_postgres::PostgresCatalog,
    ) -> supply_postgres::PostgresCatalog {
        let names = self
            .channels
            .iter()
            .map(|ch| {
                let map = ch
                    .models
                    .iter()
                    .map(|(key, value)| (key.clone(), ModelId::new(value.clone())))
                    .collect();
                (ch.channel.clone(), map)
            })
            .collect();
        catalog
            .with_upstream_names(names)
            .with_local_models(self.local_models())
    }
    /// 已配置的模型上限列表（运行时售价由数据库 pricing 表按渠道读取，不再使用静态单价字段）；未启用 `[database]` 时为空。
    #[must_use]
    pub fn models(&self) -> &[ModelConfig] {
        &self.models
    }
    /// 没有 `[pricing]` 时是 `None`。
    #[must_use]
    pub const fn pricing(&self) -> Option<&fetcher::PricingConfig> {
        self.pricing.as_ref()
    }
    /// # Errors
    /// 文件或其引用的凭证哈希文件读不到，TOML 不合法，数据库/上游/模型/抓价配置不完整或不合法，或哈希文件不是 64 位十六进制。
    /// 解析错误只给出出错位置，不回显配置值。
    pub fn load(path: &Path) -> Result<Self, ConfigError> {
        let text = std::fs::read_to_string(path).map_err(|source| ConfigError::Read {
            path: path.to_path_buf(),
            source,
        })?;
        let parsed: ConfigFile = toml::from_str(&text).map_err(|error| {
            let path = path.to_path_buf();
            let Some((line, column)) = position(&text, error.span()) else {
                return ConfigError::Parse { path };
            };
            ConfigError::ParseAt { path, line, column }
        })?;
        let admin = parsed
            .admin
            .map(|file| AdminCredential::load(&admin::resolve(path, &file.credential_sha256_file)))
            .transpose()?;
        let pe = || ConfigError::Parse {
            path: path.to_path_buf(),
        };
        let pricing = parsed
            .pricing
            .map(|raw| raw.resolve().map_err(|_| pe()))
            .transpose()?;
        let (database, upstream, channels, models) = match (
            parsed.database,
            parsed.upstream,
            parsed.channels,
            parsed.models,
        ) {
            (None, None, ch, m) if ch.is_empty() && m.is_empty() => (None, None, ch, m),
            (Some(d), up, mut ch, m) if d.is_valid() => {
                let default_up = UpstreamConfig::default();
                channel_files::resolve(
                    path,
                    &text,
                    up.as_ref().unwrap_or(&default_up),
                    &mut ch,
                    &m,
                )
                .ok_or_else(pe)?;
                if !local::validate(&ch) {
                    return Err(pe());
                }
                up.as_ref()
                    .unwrap_or(&default_up)
                    .channels_client(&ch)
                    .map_err(|_| pe())?;
                OpenAiChat::new(m.iter().map(ModelConfig::limit)).map_err(|_| pe())?;
                (Some(d), up, ch, m)
            }
            _ => return Err(pe()),
        };
        Ok(Self {
            listen: parsed.server.listen,
            admin,
            database,
            upstream,
            channels,
            models,
            pricing,
        })
    }
}
pub(crate) fn load_db_section(
    path: &Path,
) -> Result<(DatabaseConfig, Option<fetcher::PricingToml>), ConfigError> {
    let text = std::fs::read_to_string(path).map_err(|source| ConfigError::Read {
        path: path.to_path_buf(),
        source,
    })?;
    let file: DbSectionFile = toml::from_str(&text).map_err(|error| {
        let path = path.to_path_buf();
        let Some((line, column)) = position(&text, error.span()) else {
            return ConfigError::Parse { path };
        };
        ConfigError::ParseAt { path, line, column }
    })?;
    if !file.database.is_valid() {
        return Err(ConfigError::Parse {
            path: path.to_path_buf(),
        });
    }
    Ok((file.database, file.pricing))
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct DbSectionFile {
    #[serde(default, rename = "server")]
    _server: Option<serde::de::IgnoredAny>,
    #[serde(default, rename = "admin")]
    _admin: Option<serde::de::IgnoredAny>,
    database: DatabaseConfig,
    #[serde(default, rename = "upstream")]
    _upstream: Option<serde::de::IgnoredAny>,
    #[serde(default, rename = "channels")]
    _channels: Option<serde::de::IgnoredAny>,
    #[serde(default, rename = "models")]
    _models: Option<serde::de::IgnoredAny>,
    #[serde(default)]
    pricing: Option<fetcher::PricingToml>,
}
/// 加载或校验服务端配置文件时的错误。
#[derive(Debug, thiserror::Error)]
pub enum ConfigError {
    /// 读取配置文件或其引用的文件失败。
    #[error("failed to read config {path}: {source}")]
    Read {
        /// 读取失败的文件路径。
        path: PathBuf,
        /// 底层 I/O 错误。
        source: io::Error,
    },
    /// 解析或语义校验配置文件失败（无具体行列号）。
    #[error("failed to parse config {path}")]
    Parse {
        /// 解析失败的配置文件路径。
        path: PathBuf,
    },
    /// 解析配置文件失败并定位到具体行列号。
    #[error("failed to parse config {path} at line {line} column {column}")]
    ParseAt {
        /// 解析失败的配置文件路径。
        path: PathBuf,
        /// 从 1 开始的出错行号。
        line: u32,
        /// 从 1 开始的出错列号。
        column: u32,
    },
    /// 运营凭证哈希文件内容不是 64 位十六进制字符串。
    #[error("admin credential hash file {path} must contain 64 hex digits")]
    Credential {
        /// 运营凭证哈希文件路径。
        path: PathBuf,
    },
}
fn position(text: &str, span: Option<Range<usize>>) -> Option<(u32, u32)> {
    let before = text.get(..span?.start)?;
    let line = before.matches('\n').count() + 1;
    let column = before.chars().rev().take_while(|c| *c != '\n').count() + 1;
    Some((u32::try_from(line).ok()?, u32::try_from(column).ok()?))
}
#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct ConfigFile {
    server: ServerFile,
    admin: Option<AdminFile>,
    database: Option<DatabaseConfig>,
    upstream: Option<UpstreamConfig>,
    #[serde(default)]
    channels: Vec<ChannelUpstreamConfig>,
    #[serde(default)]
    models: Vec<ModelConfig>,
    pricing: Option<fetcher::PricingToml>,
}
#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct AdminFile {
    credential_sha256_file: PathBuf,
}
#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct ServerFile {
    listen: SocketAddr,
}
/// 已绑定本地监听端口并可启动 HTTP 服务的句柄。
#[derive(Debug)]
pub struct Bound {
    listener: TcpListener,
    local_addr: SocketAddr,
}
impl Bound {
    /// # Errors
    /// 绑定或读取本地地址失败时返回 `ServeError::Bind`。
    /// 写出或刷新 `listening on` 失败时返回 `ServeError::Ready`。
    pub async fn bind(listen: SocketAddr) -> Result<Self, ServeError> {
        let listener = TcpListener::bind(listen)
            .await
            .map_err(|source| ServeError::Bind(listen, source))?;
        let local_addr = listener
            .local_addr()
            .map_err(|source| ServeError::Bind(listen, source))?;
        let mut stdout = io::stdout();
        writeln!(stdout, "listening on {local_addr}").map_err(ServeError::Ready)?;
        stdout.flush().map_err(ServeError::Ready)?;
        Ok(Self {
            listener,
            local_addr,
        })
    }
    /// 返回实际绑定的本地套接字地址。
    #[must_use]
    pub const fn local_addr(&self) -> SocketAddr {
        self.local_addr
    }
    /// `/admin` 和 `/admin/` 下的请求要带 `Authorization: Bearer <运营凭证>`，否则 401。
    ///
    /// # Errors
    /// `axum::serve` 失败时返回 `ServeError::Serve`。
    pub async fn serve<F>(
        self,
        admin: Option<AdminCredential>,
        shutdown: F,
    ) -> Result<(), ServeError>
    where
        F: Future<Output = ()> + Send + 'static,
    {
        let guard = from_fn_with_state(Arc::new(admin), admin::guard);
        let app = Router::new().route("/healthz", get(healthz)).layer(guard);
        axum::serve(self.listener, app)
            .with_graceful_shutdown(shutdown)
            .await
            .map_err(ServeError::Serve)
    }
    /// 注册 `/healthz` 和 `/admin/v1/{accounts,credits,keys}` 并提供服务。
    /// 装配 `AdminServices::with_wallet` 时同时注册 `/admin/v1/holds`、`/admin/v1/holds/settle`、
    /// `/admin/v1/holds/release`。
    /// 装配 `AdminServices::with_price_reviews` 时同时注册 `/admin/v1/price-reviews`、
    /// `/admin/v1/price-reviews/confirm`、`/admin/v1/price-reviews/reject`。
    /// `/admin` 和 `/admin/` 下的请求要带 `Authorization: Bearer <运营凭证>`，否则 401。
    ///
    /// # Errors
    /// `axum::serve` 失败时返回 `ServeError::Serve`。
    pub async fn serve_admin<F, K, S>(
        self,
        admin: Option<AdminCredential>,
        services: AdminServices<F, K>,
        shutdown: S,
    ) -> Result<(), ServeError>
    where
        F: Funding + Send + Sync + 'static,
        K: KeyLifecycle + Send + Sync + 'static,
        S: Future<Output = ()> + Send + 'static,
    {
        let guard = from_fn_with_state(Arc::new(admin), admin::guard);
        let app = admin::routes(services)
            .route("/healthz", get(healthz))
            .layer(guard);
        axum::serve(self.listener, app)
            .with_graceful_shutdown(shutdown)
            .await
            .map_err(ServeError::Serve)
    }
    /// 注册 `/healthz`、`GET /v1/models` 和 `POST /v1/chat/completions`（经 [`catalog::Routes`] 与 [`RelayGateway`]）；`/admin` 仍需运营凭证，否则 401。
    ///
    /// # Errors
    /// `axum::serve` 失败时返回 `ServeError::Serve`。
    pub async fn serve_chat<C, S, F>(
        self,
        admin: Option<AdminCredential>,
        routes: catalog::Routes<C>,
        gateway: RelayGateway<S>,
        shutdown: F,
    ) -> Result<(), ServeError>
    where
        C: Catalog + Send + Sync + 'static,
        S: Services<Adapter = OpenAiChat>,
        F: Future<Output = ()> + Send + 'static,
    {
        let guard = from_fn_with_state(Arc::new(admin), admin::guard);
        let app = chat::routes(routes, gateway)
            .route("/healthz", get(healthz))
            .layer(guard);
        axum::serve(self.listener, app)
            .with_graceful_shutdown(shutdown)
            .await
            .map_err(ServeError::Serve)
    }
    /// 在同一端口同时注册 `/healthz`、`GET /v1/models`、`POST /v1/chat/completions`（经 [`catalog::Routes`] 与 [`RelayGateway`]）
    /// 和运营管理接口（经 [`AdminServices`]，含 `/admin/v1/{accounts,credits,keys}`，装配钱包时的 `/admin/v1/holds{,/settle,/release}`，装配余额/账本查询时的 `/admin/v1/{balances,ledger}`，以及装配价格审核时的 `/admin/v1/price-reviews{,/confirm,/reject}`）；
    /// `/admin` 和 `/admin/` 下的请求要带 `Authorization: Bearer <运营凭证>`，否则 401。
    ///
    /// # Errors
    /// `axum::serve` 失败时返回 `ServeError::Serve`。
    pub async fn serve_chat_with_admin<C, S, AF, AK, F>(
        self,
        admin: Option<AdminCredential>,
        routes: catalog::Routes<C>,
        gateway: RelayGateway<S>,
        admin_services: AdminServices<AF, AK>,
        shutdown: F,
    ) -> Result<(), ServeError>
    where
        C: Catalog + Send + Sync + 'static,
        S: Services<Adapter = OpenAiChat>,
        AF: Funding + Send + Sync + 'static,
        AK: KeyLifecycle + Send + Sync + 'static,
        F: Future<Output = ()> + Send + 'static,
    {
        let guard = from_fn_with_state(Arc::new(admin), admin::guard);
        let app = chat::routes(routes, gateway)
            .merge(admin::routes(admin_services))
            .route("/healthz", get(healthz))
            .layer(guard);
        axum::serve(self.listener, app)
            .with_graceful_shutdown(shutdown)
            .await
            .map_err(ServeError::Serve)
    }
}
/// 绑定监听端口或运行 HTTP 服务时的错误。
#[derive(Debug, thiserror::Error)]
pub enum ServeError {
    /// 绑定监听套接字或读取本地地址失败。
    #[error("failed to bind {0}: {1}")]
    Bind(SocketAddr, #[source] io::Error),
    /// 向标准输出写入就绪监听地址失败。
    #[error("failed to write listen address: {0}")]
    Ready(#[source] io::Error),
    /// HTTP 服务主循环异常退出。
    #[error("serve failed: {0}")]
    Serve(#[source] io::Error),
}
fn healthz() -> std::future::Ready<(StatusCode, &'static str)> {
    std::future::ready((StatusCode::OK, "ok"))
}

#[cfg(test)]
mod tests {
    use crate::fixtures;
    use std::time::Duration;

    use relay_http::{ConfigError as HttpConfigError, Timeouts};

    use super::{position, ChannelUpstreamConfig, UpstreamConfig};

    #[test]
    fn position_counts_one_based_line_and_column() {
        assert_eq!(position("abc", Some(0..1)), Some((1, 1)));
        assert_eq!(position("abc\ndef", Some(6..7)), Some((2, 3)));
        assert_eq!(position("abc\n\n", Some(5..5)), Some((3, 1)));
        assert_eq!(position("a\n中文x", Some(8..9)), Some((2, 3)));
        assert_eq!(position("abc", None), None);
    }

    #[test]
    fn capacity_config_is_explicit_and_strict() {
        let db = "url='one'\nidentity_url='two'\n";
        let enabled = format!("{db}capacity_control = true");
        assert!(
            !toml::from_str::<super::DatabaseConfig>(db)
                .unwrap()
                .capacity_control
        );
        assert!(
            toml::from_str::<super::DatabaseConfig>(&enabled)
                .unwrap()
                .capacity_control
        );
        for bad in ["capacity_controls = true", "capacity_control = 1"] {
            assert!(toml::from_str::<super::DatabaseConfig>(&format!("{db}{bad}")).is_err());
        }
    }

    #[test]
    fn upstream_config_timeouts() {
        let ms = Duration::from_millis;
        let base = "url = \"http://127.0.0.1:8080/v1\"\nkey = \"sk-cfg-secret\"\n";
        let def: UpstreamConfig = toml::from_str(base).unwrap();
        assert_eq!(def.client().unwrap().timeouts(), Timeouts::DEFAULT);
        assert_eq!(format!("{def:?}"), "UpstreamConfig(..)");
        let raw = format!(
            "{base}connect_timeout_ms = 1500\nfirst_byte_timeout_ms = 2500\nidle_timeout_ms = 3500\n"
        );
        let cfg: UpstreamConfig = toml::from_str(&raw).unwrap();
        let want = Timeouts::new(ms(1500), ms(2500), ms(3500)).unwrap();
        assert_eq!(cfg.client().unwrap().timeouts(), want);
        let keys = [
            "connect_timeout_ms",
            "first_byte_timeout_ms",
            "response_budget_ms",
            "idle_timeout_ms",
        ];
        for key in keys {
            let zero: UpstreamConfig = toml::from_str(&format!("{base}{key} = 0\n")).unwrap();
            assert_eq!(zero.client().unwrap_err(), HttpConfigError::InvalidTimeout);
        }
        for bad in [
            "extra = 1",
            "connect_timeout_ms = 1.5",
            "idle_timeout_ms = -1",
        ] {
            assert!(toml::from_str::<UpstreamConfig>(&format!("{base}{bad}\n")).is_err());
        }
        let ch_raw =
            "channel = \"qiniu\"\nurl = \"http://127.0.0.1:9001/v1\"\nkey = \"sk-ch-secret\"\n";
        let ch: ChannelUpstreamConfig = toml::from_str(ch_raw).unwrap();
        assert_eq!(ch.channel(), "qiniu");
        assert_eq!(format!("{ch:?}"), "ChannelUpstreamConfig(..)");
        assert_eq!(
            def.channels_client(&[]).unwrap_err(),
            HttpConfigError::NoChannels
        );
        let list = [ch];
        let up = def.channels_client(&list).unwrap();
        assert!(up.has_channel(&fixtures::channel("qiniu")));
        assert!(!up.has_channel(&fixtures::channel("other")));
        let via_compat = def.client_with_channels(&list).unwrap();
        assert!(via_compat.has_channel(&fixtures::channel("qiniu")));
        assert_eq!(
            def.client_with_channels(&[]).unwrap().url(),
            def.client().unwrap().url()
        );
    }
}
