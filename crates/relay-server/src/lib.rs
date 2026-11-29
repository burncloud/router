#![forbid(unsafe_code)]
#![deny(warnings)]
//! 网关进程的库：读取监听地址、绑定端口、提供 `GET /healthz`，并在退出 future 完成后停止接受新连接。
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
/// 已校验的网关配置。
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Config {
    listen: SocketAddr,
}
impl Config {
    /// 监听地址。
    #[must_use]
    pub const fn listen(&self) -> SocketAddr {
        self.listen
    }
    /// 从 `path` 读取 TOML。
    ///
    /// # Errors
    ///
    /// 读不到文件，或 TOML 不合法时返回 [`ConfigError`]。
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
/// 读取或解析配置失败。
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
/// 已经绑定、尚未进入服务循环的套接字。
#[derive(Debug)]
pub struct Bound {
    listener: TcpListener,
    local_addr: SocketAddr,
}
impl Bound {
    /// 绑定 `listen`，并向 stdout 打印 `listening on <实际地址>`。
    ///
    /// # Errors
    ///
    /// 绑定失败，或写出监听地址失败时返回 [`ServeError`]。
    pub async fn bind(listen: SocketAddr) -> Result<Self, ServeError> {
        let listener = TcpListener::bind(listen)
            .await
            .map_err(|source| ServeError::Bind { listen, source })?;
        let local_addr = listener
            .local_addr()
            .map_err(|source| ServeError::Bind { listen, source })?;
        let mut stdout = io::stdout();
        writeln!(stdout, "listening on {local_addr}").map_err(ServeError::Ready)?;
        stdout.flush().map_err(ServeError::Ready)?;
        Ok(Self {
            listener,
            local_addr,
        })
    }
    /// 系统分配后的实际监听地址。
    #[must_use]
    pub const fn local_addr(&self) -> SocketAddr {
        self.local_addr
    }
    /// 提供 `GET /healthz`，直到 `shutdown` 完成。
    ///
    /// # Errors
    ///
    /// 服务循环失败时返回 [`ServeError`]。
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
/// 绑定或服务循环失败。
#[derive(Debug, thiserror::Error)]
pub enum ServeError {
    #[error("failed to bind {listen}: {source}")]
    Bind {
        listen: SocketAddr,
        source: io::Error,
    },
    #[error("failed to write listen address: {0}")]
    Ready(#[source] io::Error),
    #[error("serve failed: {0}")]
    Serve(#[source] io::Error),
}
fn healthz() -> std::future::Ready<(StatusCode, &'static str)> {
    std::future::ready((StatusCode::OK, "ok"))
}
