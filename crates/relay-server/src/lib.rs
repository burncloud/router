#![forbid(unsafe_code)]
#![deny(warnings)]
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
use serde::Deserialize;
use tokio::net::TcpListener;
mod admin;
pub use admin::{AdminCredential, AdminServices};
pub mod billing;
pub mod catalog;
pub mod identity;
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Config {
    listen: SocketAddr,
    admin: Option<AdminCredential>,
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
    /// # Errors
    /// 文件或其引用的凭证哈希文件读不到，TOML 不合法，或哈希文件不是 64 位十六进制。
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
        Ok(Self {
            listen: parsed.server.listen,
            admin,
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
