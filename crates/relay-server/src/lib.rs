#![forbid(unsafe_code)]
#![deny(warnings)]
use std::fmt;
use std::future::Future;
use std::io::{self, Write};
use std::net::SocketAddr;
use std::ops::Range;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use ::billing::ports::Funding;
use ::identity::ports::KeyLifecycle;

use axum::http::StatusCode;
use axum::middleware::from_fn_with_state;
use axum::routing::get;
use axum::Router;
use kernel::model::ModelId;
use relay_gateway::{RelayGateway, Services};
use relay_http::{HttpUpstream, UpstreamKey, UpstreamUrl};
use relay_openai::{ModelLimit, OpenAiChat};
use serde::Deserialize;
use supply::ports::Catalog;
use tokio::net::TcpListener;
mod admin;
pub use admin::{AdminCredential, AdminServices};
pub mod billing;
pub mod catalog;
pub mod chat;
pub mod identity;
/// 数据库连接配置。`Debug` 脱敏，不输出连接串。
#[derive(Clone, PartialEq, Eq, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct DatabaseConfig {
    url: String,
    identity_url: String,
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
    /// 返回密钥库独立 schema 所需的数据库连接串。
    #[must_use]
    pub fn identity_url(&self) -> &str {
        &self.identity_url
    }
}
/// 单个固定上游 HTTP 目标与鉴权密钥配置。`Debug` 脱敏，不输出密钥。
#[derive(Clone, PartialEq, Eq, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct UpstreamConfig {
    url: String,
    key: String,
}
impl fmt::Debug for UpstreamConfig {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("UpstreamConfig(..)")
    }
}
impl UpstreamConfig {
    /// 构造已校验的 [`HttpUpstream`]。
    ///
    /// # Errors
    /// URL 或密钥不合法时返回 [`relay_http::ConfigError`]。
    pub fn client(&self) -> Result<HttpUpstream, relay_http::ConfigError> {
        let (url, key) = (UpstreamUrl::parse(&self.url)?, UpstreamKey::new(&self.key)?);
        Ok(HttpUpstream::new(url, key))
    }
}
/// 模型最大输出与 USD 整数最小单位（`10^-9`）单价配置。
#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ModelConfig {
    pub id: String,
    pub max_output_tokens: u64,
    pub input_minor: u64,
    pub cached_minor: u64,
    pub output_minor: u64,
}
impl ModelConfig {
    /// 转为 `OpenAiChat` 使用的 [`ModelLimit`]。
    #[must_use]
    pub fn limit(&self) -> ModelLimit {
        let (model, max_output_tokens) = (ModelId(self.id.clone()), self.max_output_tokens);
        ModelLimit {
            model,
            max_output_tokens,
        }
    }
}
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Config {
    listen: SocketAddr,
    admin: Option<AdminCredential>,
    database: Option<DatabaseConfig>,
    upstream: Option<UpstreamConfig>,
    models: Vec<ModelConfig>,
}
impl Config {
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
    /// 已配置的模型上限与单价表；未启用 `[database]` 时为空。
    #[must_use]
    pub fn models(&self) -> &[ModelConfig] {
        &self.models
    }
    /// # Errors
    /// 文件或其引用的凭证哈希文件读不到，TOML 不合法，数据库/上游/模型配置不完整或不合法，或哈希文件不是 64 位十六进制。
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
        let (database, upstream, models) = match (parsed.database, parsed.upstream, parsed.models) {
            (None, None, m) if m.is_empty() => (None, None, m),
            (Some(d), Some(u), m)
                if !d.url.trim().is_empty() && !d.identity_url.trim().is_empty() =>
            {
                u.client().map_err(|_| pe())?;
                OpenAiChat::new(m.iter().map(ModelConfig::limit)).map_err(|_| pe())?;
                (Some(d), Some(u), m)
            }
            _ => return Err(pe()),
        };
        Ok(Self {
            listen: parsed.server.listen,
            admin,
            database,
            upstream,
            models,
        })
    }
}
#[derive(Debug, thiserror::Error)]
pub enum ConfigError {
    #[error("failed to read config {path}: {source}")]
    Read { path: PathBuf, source: io::Error },
    #[error("failed to parse config {path}")]
    Parse { path: PathBuf },
    #[error("failed to parse config {path} at line {line} column {column}")]
    ParseAt {
        path: PathBuf,
        line: u32,
        column: u32,
    },
    #[error("admin credential hash file {path} must contain 64 hex digits")]
    Credential { path: PathBuf },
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
    models: Vec<ModelConfig>,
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
    /// 注册 `/healthz` 和 `POST /v1/chat/completions`（经 [`catalog::Routes`] 与 [`RelayGateway`]）；`/admin` 仍需运营凭证，否则 401。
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
}
#[derive(Debug, thiserror::Error)]
pub enum ServeError {
    #[error("failed to bind {0}: {1}")]
    Bind(SocketAddr, #[source] io::Error),
    #[error("failed to write listen address: {0}")]
    Ready(#[source] io::Error),
    #[error("serve failed: {0}")]
    Serve(#[source] io::Error),
}
fn healthz() -> std::future::Ready<(StatusCode, &'static str)> {
    std::future::ready((StatusCode::OK, "ok"))
}

#[cfg(test)]
mod tests {
    use super::position;

    #[test]
    fn position_counts_one_based_line_and_column() {
        assert_eq!(position("abc", Some(0..1)), Some((1, 1)));
        assert_eq!(position("abc\ndef", Some(6..7)), Some((2, 3)));
        assert_eq!(position("abc\n\n", Some(5..5)), Some((3, 1)));
        assert_eq!(position("a\n中文x", Some(8..9)), Some((2, 3)));
        assert_eq!(position("abc", None), None);
    }
}
