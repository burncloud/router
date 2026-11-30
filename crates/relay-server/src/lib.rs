#![forbid(unsafe_code)]
#![deny(warnings)]
use std::future::Future;
use std::io::{self, Write};
use std::net::SocketAddr;
use std::path::{Path, PathBuf};

use axum::http::StatusCode;
use axum::routing::get;
use axum::Router;
use serde::Deserialize;
use tokio::net::TcpListener;
use toml::de::Error as TomlError;
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Config {
    listen: SocketAddr,
}
impl Config {
    #[must_use]
    pub const fn listen(&self) -> SocketAddr {
        self.listen
    }
    /// # Errors
    /// 文件读不到，或 TOML 不合法。
    pub fn load(path: &Path) -> Result<Self, ConfigError> {
        let text = std::fs::read_to_string(path).map_err(|source| ConfigError::Read {
            path: path.to_path_buf(),
            source,
        })?;
        let parsed: ConfigFile = toml::from_str(&text).map_err(|source| ConfigError::Parse {
            path: path.to_path_buf(),
            source,
        })?;
        Ok(Self {
            listen: parsed.server.listen,
        })
    }
}
#[derive(Debug, thiserror::Error)]
pub enum ConfigError {
    #[error("failed to read config {path}: {source}")]
    Read { path: PathBuf, source: io::Error },
    #[error("failed to parse config {path}: {source}")]
    Parse { path: PathBuf, source: TomlError },
}
#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct ConfigFile {
    server: ServerFile,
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
    /// # Errors
    /// `axum::serve` 失败时返回 `ServeError::Serve`。
    pub async fn serve<F>(self, shutdown: F) -> Result<(), ServeError>
    where
        F: Future<Output = ()> + Send + 'static,
    {
        let app = Router::new().route("/healthz", get(healthz));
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
