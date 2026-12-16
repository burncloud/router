#![forbid(unsafe_code)]
#![deny(warnings)]
//! 上游 HTTP 调用：实现 next 的 [`router::ports::Upstream`] 与 [`router::ports::ByteStream`]。
//!
//! 默认透传请求并按块返回响应。显式启用的文本协议按上限收齐响应后校验转换。均不自动重试或切换渠道。

mod protocol;

use core::fmt;
use std::collections::BTreeMap;
use std::time::{Duration, Instant};

use bytes::Bytes;
use http::header::{ACCEPT, AUTHORIZATION, CONTENT_TYPE};
use http::uri::Scheme;
use http::{HeaderValue, Method, Request, Uri};
use http_body_util::{BodyExt, Full};
use hyper::body::Incoming;
use hyper_rustls::{HttpsConnector, HttpsConnectorBuilder};
use hyper_util::client::legacy::connect::HttpConnector;
use hyper_util::client::legacy::Client;
use hyper_util::rt::TokioExecutor;
use kernel::model::ChannelId;
use router::model::{NoResponse, UpstreamReply};
use router::ports::{ByteStream, Upstream};
use rustls::{ClientConfig, RootCertStore};

/// 默认上游连接超时（10 秒）。
pub const DEFAULT_CONNECT_TIMEOUT: Duration = Duration::from_secs(10);
/// 默认上游首字节超时（30 秒）。
pub const DEFAULT_FIRST_BYTE_TIMEOUT: Duration = Duration::from_secs(30);
/// 默认上游响应体读空闲超时（30 秒）。
pub const DEFAULT_IDLE_TIMEOUT: Duration = Duration::from_secs(30);

/// 构造 [`UpstreamUrl`]、[`UpstreamKey`] 或 [`Timeouts`] 时的校验错误。
#[non_exhaustive]
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum ConfigError {
    /// 上游 URL 语法非法、缺失主机或包含片段。
    #[error("invalid upstream url")]
    InvalidUrl,
    /// 上游 URL 协议不受支持（仅支持 `http` 与 `https`）。
    #[error("unsupported upstream url scheme; only http and https are supported")]
    UnsupportedScheme,
    /// 上游 URL 包含禁止的用户信息段。
    #[error("upstream url must not contain userinfo")]
    UserInfoNotAllowed,
    /// 上游 URL 指定了 0 端口。
    #[error("upstream url port must not be zero")]
    ZeroPort,
    /// 上游鉴权密钥为空或包含非法字符。
    #[error("invalid upstream api key")]
    InvalidKey,
    /// 任一项超时配置为 0。
    #[error("upstream timeout must be greater than zero")]
    InvalidTimeout,
    /// 按渠道模式未提供任何上游渠道。
    #[error("at least one upstream channel is required")]
    NoChannels,
    /// 渠道标识为空字符串。
    #[error("upstream channel id must not be empty")]
    EmptyChannel,
    /// 渠道标识重复登记。
    #[error("duplicate upstream channel id")]
    DuplicateChannel,
    /// 文本协议、模型映射或回单设置冲突。
    #[error("invalid text protocol or model mapping")]
    TextProtocol,
}

/// 上游连接、首字节与响应体读空闲超时，三项均必须大于 0。
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct Timeouts {
    connect: Duration,
    first_byte: Duration,
    response_budget: Duration,
    idle: Duration,
}

impl Timeouts {
    /// 默认超时配置：连接 10 秒、首字节 30 秒、读空闲 30 秒。
    pub const DEFAULT: Self = Self {
        connect: DEFAULT_CONNECT_TIMEOUT,
        first_byte: DEFAULT_FIRST_BYTE_TIMEOUT,
        response_budget: DEFAULT_FIRST_BYTE_TIMEOUT.saturating_mul(2),
        idle: DEFAULT_IDLE_TIMEOUT,
    };

    /// # Errors
    /// 任一项时长为 0 时返回 [`ConfigError::InvalidTimeout`]。
    pub const fn new(
        connect: Duration,
        first_byte: Duration,
        idle: Duration,
    ) -> Result<Self, ConfigError> {
        if connect.is_zero() || first_byte.is_zero() || idle.is_zero() {
            return Err(ConfigError::InvalidTimeout);
        }
        Ok(Self {
            connect,
            first_byte,
            response_budget: first_byte.saturating_mul(2),
            idle,
        })
    }

    /// Set a shared budget up to the response head across all channel attempts.
    ///
    /// # Errors
    /// Reject a zero duration.
    pub const fn with_response_budget(mut self, budget: Duration) -> Result<Self, ConfigError> {
        if budget.is_zero() {
            return Err(ConfigError::InvalidTimeout);
        }
        self.response_budget = budget;
        Ok(self)
    }

    /// Response-head budget shared by the candidates of one logical request.
    #[must_use]
    pub const fn response_budget(&self) -> Duration {
        self.response_budget
    }

    /// 返回建立上游 TCP 连接的超时时长。
    #[must_use]
    pub const fn connect(&self) -> Duration {
        self.connect
    }

    /// 返回等待上游响应头的首字节超时时长。
    #[must_use]
    pub const fn first_byte(&self) -> Duration {
        self.first_byte
    }

    /// 返回读取上游响应体相邻数据块之间的空闲超时时长。
    #[must_use]
    pub const fn idle(&self) -> Duration {
        self.idle
    }
}

impl Default for Timeouts {
    fn default() -> Self {
        Self::DEFAULT
    }
}

/// 收到上游响应头之前发生的传输、协议或超时错误。
#[non_exhaustive]
#[derive(Debug, thiserror::Error)]
pub enum UpstreamError {
    /// 与上游建立连接失败。
    #[error("failed to connect to upstream: {0}")]
    Connect(#[source] hyper_util::client::legacy::Error),
    /// 发送请求或接收上游响应头失败。
    #[error("failed to receive upstream response head: {0}")]
    ResponseHead(#[source] hyper_util::client::legacy::Error),
    /// 等待上游响应头超过首字节超时。
    #[error("timed out waiting for upstream response head")]
    FirstByteTimeout,
    /// The shared response budget expired before the HTTP client was called.
    #[error("response budget exhausted before sending")]
    BeforeSendTimeout,
    /// 请求指定的渠道未登记或当前没有可用的鉴权凭据。
    #[error("unknown upstream channel")]
    UnknownChannel,
}

/// 读取上游响应体过程中发生的传输、协议或超时错误。
#[non_exhaustive]
#[derive(Debug, thiserror::Error)]
pub enum StreamError {
    /// 读取上游响应体时发生传输或协议错误。
    #[error("upstream response body interrupted: {0}")]
    Read(#[source] hyper::Error),
    /// 等待下一个响应体数据块超过空闲超时。
    #[error("timed out waiting for upstream response body")]
    IdleTimeout,
    /// 供应商 2xx 无法转换为可信的文本和用量。
    #[error("invalid upstream text response")]
    Protocol,
}

/// 经构造期校验的上游目标 URL。
///
/// 接受 `http://` 与 `https://`，且拒绝缺失主机、用户信息、0 端口与片段；`POST` 请求将直接发往该地址，保留其路径与查询串。
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct UpstreamUrl {
    uri: Uri,
    text: String,
}

impl UpstreamUrl {
    /// 解析并校验上游目标 URL。
    ///
    /// # Errors
    ///
    /// URL 语法非法或缺失主机返回 [`ConfigError::InvalidUrl`]，协议不是 `http` 或 `https` 返回
    /// [`ConfigError::UnsupportedScheme`]，含用户信息返回 [`ConfigError::UserInfoNotAllowed`]，
    /// 端口为 0 返回 [`ConfigError::ZeroPort`]。
    pub fn parse(raw: &str) -> Result<Self, ConfigError> {
        if raw.contains('#') {
            return Err(ConfigError::InvalidUrl);
        }
        let uri: Uri = raw.parse().map_err(|_| ConfigError::InvalidUrl)?;
        let Some(scheme) = uri.scheme() else {
            return Err(ConfigError::InvalidUrl);
        };
        if scheme != &Scheme::HTTP && scheme != &Scheme::HTTPS {
            return Err(ConfigError::UnsupportedScheme);
        }
        let Some(authority) = uri.authority() else {
            return Err(ConfigError::InvalidUrl);
        };
        if authority.as_str().contains('@') {
            return Err(ConfigError::UserInfoNotAllowed);
        }
        let host = authority.host();
        if host.is_empty() {
            return Err(ConfigError::InvalidUrl);
        }
        match authority.as_str().strip_prefix(host) {
            Some("") => {}
            Some(rest) => {
                let port_str = rest.strip_prefix(':').ok_or(ConfigError::InvalidUrl)?;
                if !port_str.as_bytes().iter().all(u8::is_ascii_digit) {
                    return Err(ConfigError::InvalidUrl);
                }
                let port: u16 = port_str.parse().map_err(|_| ConfigError::InvalidUrl)?;
                if port == 0 {
                    return Err(ConfigError::ZeroPort);
                }
            }
            None => return Err(ConfigError::InvalidUrl),
        }
        let text = uri.to_string();
        Ok(Self { uri, text })
    }

    /// 返回校验通过的 URL 文本。
    #[must_use]
    pub fn as_str(&self) -> &str {
        &self.text
    }
}

/// 上游鉴权密钥。`Debug` 脱敏，不输出明文，也不实现 `Display`。
#[derive(Clone)]
pub struct UpstreamKey(KeySource);

type KeyLoad = std::pin::Pin<Box<dyn std::future::Future<Output = Option<String>> + Send>>;

#[derive(Clone)]
enum KeySource {
    Fixed(HeaderValue),
    Dynamic(std::sync::Arc<dyn Fn() -> KeyLoad + Send + Sync + std::panic::RefUnwindSafe>),
}

impl UpstreamKey {
    /// 构造上游鉴权密钥。仅接受非空可见 `ASCII` 字符串，发送时写入 `Authorization: Bearer <key>`。
    ///
    /// # Errors
    ///
    /// 密钥为空或包含空白、控制字符或非 `ASCII` 字符时返回 [`ConfigError::InvalidKey`]。
    pub fn new(raw: &str) -> Result<Self, ConfigError> {
        Self::validate(raw).map(|header| Self(KeySource::Fixed(header)))
    }

    /// 每次发起上游请求前重新读取密钥。读取失败时禁止发送，不保存上次读取的值。
    #[must_use]
    pub fn rotating<F, Fut>(load: F) -> Self
    where
        F: Fn() -> Fut + Send + Sync + std::panic::RefUnwindSafe + 'static,
        Fut: std::future::Future<Output = Option<String>> + Send + 'static,
    {
        Self(KeySource::Dynamic(std::sync::Arc::new(move || {
            Box::pin(load())
        })))
    }

    async fn header(&self) -> Result<HeaderValue, UpstreamError> {
        match &self.0 {
            KeySource::Fixed(header) => Ok(header.clone()),
            KeySource::Dynamic(load) => {
                let raw = load().await.ok_or(UpstreamError::UnknownChannel)?;
                Self::validate(&raw).map_err(|_| UpstreamError::UnknownChannel)
            }
        }
    }

    fn validate(raw: &str) -> Result<HeaderValue, ConfigError> {
        if raw.is_empty() || !raw.as_bytes().iter().all(u8::is_ascii_graphic) {
            return Err(ConfigError::InvalidKey);
        }
        let mut header =
            HeaderValue::from_str(&format!("Bearer {raw}")).map_err(|_| ConfigError::InvalidKey)?;
        header.set_sensitive(true);
        Ok(header)
    }
}

impl fmt::Debug for UpstreamKey {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("UpstreamKey(..)")
    }
}

/// 单条渠道的上游目标地址与鉴权密钥。`Debug` 脱敏，不输出密钥。
#[derive(Clone)]
pub struct ChannelEndpoint {
    url: UpstreamUrl,
    key: UpstreamKey,
    lookup: bool,
    protocol: Option<std::sync::Arc<protocol::Protocol>>,
}

impl ChannelEndpoint {
    fn local_worker_uri(&self, alias: &str) -> Option<&Uri> {
        let uri = &self.url.uri;
        if self.protocol.is_some()
            || self.lookup
            || uri.scheme_str() != Some("http")
            || uri.host() != Some("127.0.0.1")
            || uri.port_u16().is_none()
            || uri.path_and_query()?.as_str() != "/v1/chat/completions"
            || alias.is_empty()
        {
            return None;
        }
        Some(uri)
    }

    /// 用已校验的上游地址与密钥构造渠道端点。
    #[must_use]
    pub const fn new(url: UpstreamUrl, key: UpstreamKey) -> Self {
        Self {
            url,
            key,
            lookup: false,
            protocol: None,
        }
    }

    /// 为具备独立用量回单的渠道启用同源只读查询。默认关闭。
    ///
    /// # Errors
    /// 除数字回环地址外，只允许 HTTPS。拒绝与文本协议同时启用。
    pub fn with_usage_lookup(mut self) -> Result<Self, ConfigError> {
        if self.url.uri.scheme() != Some(&Scheme::HTTPS)
            && !matches!(self.url.uri.host(), Some("127.0.0.1" | "[::1]"))
        {
            return Err(ConfigError::UnsupportedScheme);
        }
        if self.protocol.is_some() {
            return Err(ConfigError::TextProtocol);
        }
        self.lookup = true;
        Ok(self)
    }

    /// 返回该渠道的上游目标 URL。
    #[must_use]
    pub const fn url(&self) -> &UpstreamUrl {
        &self.url
    }
}

impl fmt::Debug for ChannelEndpoint {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ChannelEndpoint")
            .field("url", &self.url)
            .field("key", &self.key)
            .field("lookup", &self.lookup)
            .field("text_protocol", &self.protocol.is_some())
            .finish()
    }
}

/// 按块读取上游响应体的流，实现 next 的 [`ByteStream`]。
pub struct ResponseBody {
    inner: Option<Incoming>,
    buffered: Option<Result<Vec<u8>, StreamError>>,
    conversion: protocol::Conversion,
    idle_timeout: Duration,
    waited: Duration,
    first: Option<Duration>,
    output: Option<Duration>,
    idle_expired: bool,
}

impl ResponseBody {
    /// 在完整事件产生输出时打点。首个有用事件和首个用量事件之间仅累计等待读取上游的耗时。
    pub fn observe_output(&mut self, complete: bool) {
        let first = self.first.get_or_insert(self.waited);
        if complete {
            self.output
                .get_or_insert(self.waited.saturating_sub(*first));
        }
    }

    /// 发起 HTTP 请求至首字以及首字至用量的上游等待时长。排除网关写库、解析和下游背压等待。
    #[must_use]
    pub const fn output_timings(&self) -> (Option<Duration>, Option<Duration>) {
        (self.first, self.output)
    }

    /// 响应头后是否触发上游空闲超时。仅用于记录故障，不能切换渠道。
    #[must_use]
    pub const fn idle_expired(&self) -> bool {
        self.idle_expired
    }
}

impl fmt::Debug for ResponseBody {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ResponseBody").finish_non_exhaustive()
    }
}

impl ByteStream for ResponseBody {
    type Error = StreamError;

    async fn next_chunk(&mut self) -> Option<Result<Vec<u8>, Self::Error>> {
        if let Some(item) = self.buffered.take() {
            return Some(item);
        }
        self.convert_next().await
    }
}
impl ResponseBody {
    async fn raw_next(&mut self) -> Option<Result<Vec<u8>, StreamError>> {
        loop {
            let began = Instant::now();
            let next = tokio::time::timeout(self.idle_timeout, self.inner.as_mut()?.frame()).await;
            self.waited = self.waited.saturating_add(began.elapsed());
            match next {
                Ok(Some(Ok(frame))) => {
                    if let Ok(data) = frame.into_data() {
                        return Some(Ok(data.into()));
                    }
                }
                Ok(Some(Err(source))) => {
                    self.inner = None;
                    return Some(Err(StreamError::Read(source)));
                }
                Ok(None) => {
                    self.inner = None;
                    return None;
                }
                Err(_) => {
                    self.inner = None;
                    self.idle_expired = true;
                    return Some(Err(StreamError::IdleTimeout));
                }
            }
        }
    }
}

fn tls_config_with_roots(roots: RootCertStore) -> ClientConfig {
    let _ = rustls_graviola::default_provider().install_default();
    ClientConfig::builder()
        .with_root_certificates(roots)
        .with_no_client_auth()
}

fn native_tls_config() -> ClientConfig {
    let mut roots = RootCertStore::empty();
    for cert in rustls_native_certs::load_native_certs().certs {
        let _ = roots.add(cert);
    }
    tls_config_with_roots(roots)
}

/// 基于 `hyper` HTTP/1.1 与 `rustls` 的上游客户端，实现 next 的 [`Upstream`]。
///
/// 支持 `http://` 与 `https://` 上游。普通渠道用 [`Upstream::call`] 原样转发。文本渠道需要 [`Self::call_model`] 绑定公开模型名。
#[derive(Clone)]
pub struct HttpUpstream {
    url: UpstreamUrl,
    key: UpstreamKey,
    channels: Option<BTreeMap<String, ChannelEndpoint>>,
    attempt: Option<HeaderValue>,
    window: Option<Instant>,
    timeouts: Timeouts,
    client: Client<HttpsConnector<HttpConnector>, Full<Bytes>>,
}

impl HttpUpstream {
    /// 使用已校验的上游地址与密钥创建客户端，采用默认超时 [`Timeouts::DEFAULT`]。
    #[must_use]
    pub fn new(url: UpstreamUrl, key: UpstreamKey) -> Self {
        Self::with_timeouts(url, key, Timeouts::DEFAULT)
    }

    /// 使用已校验的上游地址、密钥与超时配置创建客户端。
    #[must_use]
    pub fn with_timeouts(url: UpstreamUrl, key: UpstreamKey, timeouts: Timeouts) -> Self {
        Self::with_tls_config(url, key, timeouts, native_tls_config())
    }

    fn with_tls_config(
        url: UpstreamUrl,
        key: UpstreamKey,
        timeouts: Timeouts,
        tls_config: ClientConfig,
    ) -> Self {
        let mut http = HttpConnector::new();
        http.set_connect_timeout(Some(timeouts.connect));
        http.enforce_http(false);
        let connector = HttpsConnectorBuilder::new()
            .with_tls_config(tls_config)
            .https_or_http()
            .enable_http1()
            .wrap_connector(http);
        let client = Client::builder(TokioExecutor::new())
            .pool_max_idle_per_host(0)
            .retry_canceled_requests(false)
            .build(connector);
        Self {
            url,
            key,
            channels: None,
            attempt: None,
            window: None,
            timeouts,
            client,
        }
    }

    /// 按渠道登记各自的上游地址与密钥，未登记渠道调用时返回 [`UpstreamError::UnknownChannel`]。
    ///
    /// # Errors
    ///
    /// 渠道列表为空返回 [`ConfigError::NoChannels`]，渠道名为空返回 [`ConfigError::EmptyChannel`]，
    /// 同一渠道重复登记返回 [`ConfigError::DuplicateChannel`]。
    pub fn from_channels(
        entries: impl IntoIterator<Item = (ChannelId, ChannelEndpoint)>,
        timeouts: Timeouts,
    ) -> Result<Self, ConfigError> {
        Self::from_channels_with_tls(entries, timeouts, native_tls_config())
    }

    fn from_channels_with_tls(
        entries: impl IntoIterator<Item = (ChannelId, ChannelEndpoint)>,
        timeouts: Timeouts,
        tls_config: ClientConfig,
    ) -> Result<Self, ConfigError> {
        let mut map = BTreeMap::new();
        for (channel, endpoint) in entries {
            if channel.0.is_empty() {
                return Err(ConfigError::EmptyChannel);
            }
            if map.insert(channel.0, endpoint).is_some() {
                return Err(ConfigError::DuplicateChannel);
            }
        }
        let Some(first) = map.values().next().cloned() else {
            return Err(ConfigError::NoChannels);
        };
        let mut upstream = Self::with_tls_config(first.url, first.key, timeouts, tls_config);
        upstream.channels = Some(map);
        Ok(upstream)
    }

    /// 仅明确启用回单的渠道返回真。
    #[must_use]
    pub fn usage_enabled(&self, channel: &ChannelId) -> bool {
        self.channels
            .as_ref()
            .and_then(|map| map.get(&channel.0))
            .is_some_and(|entry| entry.lookup)
    }

    /// Check the one loaded model on a configured local worker without inference.
    /// Only the authenticated IPv4 loopback endpoint is eligible.
    pub async fn local_model_ready(&self, channel: &ChannelId, alias: &str) -> bool {
        #[derive(serde::Deserialize)]
        struct Listing {
            ready: bool,
            data: Vec<Entry>,
        }
        #[derive(serde::Deserialize)]
        struct Entry {
            id: String,
        }
        let check = async {
            let endpoint = self.channels.as_ref()?.get(&channel.0)?;
            let uri = endpoint.local_worker_uri(alias)?;
            let mut parts = uri.clone().into_parts();
            parts.path_and_query = Some("/v1/models".parse().ok()?);
            let req = Request::get(Uri::from_parts(parts).ok()?)
                .header(AUTHORIZATION, endpoint.key.header().await.ok()?)
                .body(Full::new(Bytes::new()))
                .ok()?;
            let response = self.client.request(req).await.ok()?;
            if response.status() != 200 {
                return None;
            }
            let mut body = response.into_body();
            let mut data = Vec::new();
            while let Some(frame) = body.frame().await {
                let bytes = frame.ok()?.into_data().ok()?;
                if bytes.len() > 4096 - data.len() {
                    return None;
                }
                data.extend_from_slice(&bytes);
            }
            let list: Listing = serde_json::from_slice(&data).ok()?;
            (list.ready && matches!(list.data.as_slice(),[item] if item.id==alias)).then_some(())
        };
        matches!(
            tokio::time::timeout(Duration::from_secs(2), check).await,
            Ok(Some(()))
        )
    }

    /// 只读查询回单，固定同源路径，不跟随重定向。整次查询限制 2 秒及 8 KiB。
    ///
    /// # Errors
    /// 渠道未启用、标识不合法、非 200、超时、读取中断或超限均返回错误。
    pub async fn usage_record(
        &self,
        channel: &ChannelId,
        trace: &str,
    ) -> Result<Vec<u8>, UsageReadError> {
        let endpoint = self
            .channels
            .as_ref()
            .and_then(|entries| entries.get(&channel.0))
            .filter(|entry| entry.lookup)
            .ok_or(UsageReadError)?;
        if trace.len() != 36 || !trace.bytes().all(|c| c.is_ascii_hexdigit() || c == b'-') {
            return Err(UsageReadError);
        }
        let mut parts = endpoint.url.uri.clone().into_parts();
        parts.path_and_query = Some(
            format!("/v1/burncloud/usage/{trace}")
                .parse()
                .map_err(|_| UsageReadError)?,
        );
        let mut request = Request::new(Full::new(Bytes::new()));
        *request.method_mut() = Method::GET;
        *request.uri_mut() = Uri::from_parts(parts).map_err(|_| UsageReadError)?;
        request.headers_mut().insert(
            AUTHORIZATION,
            endpoint.key.header().await.map_err(|_| UsageReadError)?,
        );
        let read = async {
            let response = self
                .client
                .request(request)
                .await
                .map_err(|_| UsageReadError)?;
            if response.status() != 200 {
                return Err(UsageReadError);
            }
            let mut body = response.into_body();
            let mut output = Vec::new();
            while let Some(frame) = body.frame().await {
                let bytes = frame
                    .map_err(|_| UsageReadError)?
                    .into_data()
                    .map_err(|_| UsageReadError)?;
                if bytes.len() > 8192 - output.len() {
                    return Err(UsageReadError);
                }
                output.extend_from_slice(&bytes);
            }
            Ok(output)
        };
        tokio::time::timeout(Duration::from_secs(2), read)
            .await
            .map_err(|_| UsageReadError)?
    }

    /// 为单次请求设置服务端生成的跟踪标识，其他并发请求不受影响。
    ///
    /// # Errors
    /// 标识无法编码为 HTTP 头时拒绝调用。
    pub fn for_attempt(&self, trace: &str) -> Result<Self, http::header::InvalidHeaderValue> {
        let attempt = Some(HeaderValue::from_str(trace)?);
        Ok(Self {
            attempt,
            ..self.clone()
        })
    }

    /// Attach the monotonic start shared by this request's candidates.
    #[must_use]
    pub fn within_window(&self, start: Instant) -> Self {
        Self {
            window: Some(start),
            ..self.clone()
        }
    }

    fn remaining_budget(&self) -> Result<Duration, UpstreamError> {
        let remaining = self
            .timeouts
            .response_budget
            .saturating_sub(self.window.map_or(Duration::ZERO, |start| start.elapsed()));
        if remaining.is_zero() {
            return Err(UpstreamError::BeforeSendTimeout);
        }
        Ok(remaining)
    }

    async fn request_header(&self, key: &UpstreamKey) -> Result<HeaderValue, UpstreamError> {
        tokio::time::timeout(self.remaining_budget()?, key.header())
            .await
            .map_err(|_| UpstreamError::BeforeSendTimeout)?
    }

    /// 返回配置的上游目标 URL。
    #[must_use]
    pub const fn url(&self) -> &UpstreamUrl {
        &self.url
    }

    /// 返回配置的超时参数。
    #[must_use]
    pub const fn timeouts(&self) -> Timeouts {
        self.timeouts
    }

    /// 判断 `channel` 是否已登记上游端点；单地址模式下对任意渠道返回 `true`。
    #[must_use]
    pub fn has_channel(&self, channel: &ChannelId) -> bool {
        self.channels
            .as_ref()
            .is_none_or(|map| map.contains_key(&channel.0))
    }

    /// 查询 `channel` 对应的上游 URL；按渠道模式未登记时返回 `None`。
    #[must_use]
    pub fn channel_url(&self, channel: &ChannelId) -> Option<&UpstreamUrl> {
        match &self.channels {
            Some(map) => map.get(&channel.0).map(ChannelEndpoint::url),
            None => Some(&self.url),
        }
    }
}

/// 无法取得完整、可信来源的上游回单。不包含请求头、地址或响应数据。
#[derive(Debug, Clone, Copy, thiserror::Error)]
#[error("supplier usage read failed")]
pub struct UsageReadError;

impl fmt::Debug for HttpUpstream {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("HttpUpstream")
            .field("url", &self.url)
            .field("key", &self.key)
            .field("channels", &self.channels)
            .field("timeouts", &self.timeouts)
            .finish_non_exhaustive()
    }
}

impl Upstream for HttpUpstream {
    type Error = UpstreamError;
    type Body = ResponseBody;

    fn no_response(&self, error: &Self::Error) -> NoResponse {
        match error {
            UpstreamError::FirstByteTimeout | UpstreamError::BeforeSendTimeout => {
                NoResponse::TimedOut
            }
            UpstreamError::Connect(_)
            | UpstreamError::ResponseHead(_)
            | UpstreamError::UnknownChannel => NoResponse::ConnectFailed,
        }
    }

    async fn call(
        &self,
        channel: &ChannelId,
        body: Vec<u8>,
        streaming: bool,
    ) -> Result<UpstreamReply<Self::Body>, Self::Error> {
        let (url, key) = match &self.channels {
            Some(map) => {
                let endpoint = map.get(&channel.0).ok_or(UpstreamError::UnknownChannel)?;
                if endpoint.protocol.is_some() {
                    return Ok(protocol::rejected());
                }
                (&endpoint.url, &endpoint.key)
            }
            None => (&self.url, &self.key),
        };
        let accept = if streaming {
            HeaderValue::from_static("text/event-stream")
        } else {
            HeaderValue::from_static("application/json")
        };
        let mut request = Request::new(Full::new(Bytes::from(body)));
        *request.method_mut() = Method::POST;
        *request.uri_mut() = url.uri.clone();
        let headers = request.headers_mut();
        headers.insert(AUTHORIZATION, self.request_header(key).await?);
        headers.insert(CONTENT_TYPE, HeaderValue::from_static("application/json"));
        headers.insert(ACCEPT, accept);
        self.send(request).await
    }
}

impl HttpUpstream {
    async fn send(
        &self,
        mut request: Request<Full<Bytes>>,
    ) -> Result<UpstreamReply<ResponseBody>, UpstreamError> {
        if let Some(trace) = &self.attempt {
            request
                .headers_mut()
                .insert("x-client-request-id", trace.clone());
        }

        let began = Instant::now();
        let wait = self.timeouts.first_byte.min(self.remaining_budget()?);
        let response = tokio::time::timeout(wait, self.client.request(request))
            .await
            .map_err(|_| UpstreamError::FirstByteTimeout)?
            .map_err(|source| {
                if source.is_connect() {
                    UpstreamError::Connect(source)
                } else {
                    UpstreamError::ResponseHead(source)
                }
            })?;
        Ok(UpstreamReply {
            status: response.status().as_u16(),
            body: ResponseBody {
                inner: Some(response.into_body()),
                buffered: None,
                conversion: protocol::Conversion::None,
                idle_timeout: self.timeouts.idle,
                waited: began.elapsed(),
                first: None,
                output: None,
                idle_expired: false,
            },
        })
    }
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use super::{
        ConfigError, HttpUpstream, Timeouts, UpstreamKey, UpstreamUrl, DEFAULT_CONNECT_TIMEOUT,
        DEFAULT_FIRST_BYTE_TIMEOUT, DEFAULT_IDLE_TIMEOUT,
    };

    #[test]
    fn key_header_is_marked_sensitive() {
        let key = UpstreamKey::new("sk-sensitive-test").unwrap();
        let super::KeySource::Fixed(header) = &key.0 else {
            panic!("expected a fixed key");
        };
        assert!(header.is_sensitive());
        assert_eq!(header.as_bytes(), b"Bearer sk-sensitive-test");
        assert_eq!(format!("{key:?}"), "UpstreamKey(..)");
    }

    #[test]
    fn upstream_url_and_key_reject_invalid_inputs() {
        for bad_url in [
            "",
            "not-a-url",
            "/relative/path",
            "http:no-authority",
            "http:///no-host",
            "http://:8080/no-host",
            "http://127.0.0.1:8080/v1#frag",
            "http://127.0.0.1:8080/bad path",
            "http://127.0.0.1:99999/v1",
            "http://127.0.0.1:+80/v1",
            "http://127.0.0.1:abc/v1",
            "http://127.0.0.1:/v1",
        ] {
            assert_eq!(
                UpstreamUrl::parse(bad_url),
                Err(ConfigError::InvalidUrl),
                "{bad_url}"
            );
        }
        let https_url = UpstreamUrl::parse("https://api.example.com/v1/chat/completions").unwrap();
        assert_eq!(
            https_url.as_str(),
            "https://api.example.com/v1/chat/completions"
        );
        assert_eq!(
            UpstreamUrl::parse("ftp://127.0.0.1:8080/v1"),
            Err(ConfigError::UnsupportedScheme)
        );
        for userinfo_url in [
            "http://@127.0.0.1:8080/v1",
            "http://user@127.0.0.1:8080/v1",
            "http://:pass@127.0.0.1:8080/v1",
            "http://user:pass@127.0.0.1:8080/v1",
        ] {
            assert_eq!(
                UpstreamUrl::parse(userinfo_url),
                Err(ConfigError::UserInfoNotAllowed),
                "{userinfo_url}"
            );
        }
        assert_eq!(
            UpstreamUrl::parse("http://127.0.0.1:0/v1"),
            Err(ConfigError::ZeroPort)
        );

        let url = UpstreamUrl::parse("http://127.0.0.1:8080/v1/chat/completions?v=1").unwrap();
        assert_eq!(
            url.as_str(),
            "http://127.0.0.1:8080/v1/chat/completions?v=1"
        );
        let root_url = UpstreamUrl::parse("http://127.0.0.1:8080").unwrap();
        assert_eq!(root_url.as_str(), "http://127.0.0.1:8080/");
        let default_port = UpstreamUrl::parse("http://example.com/v1").unwrap();
        assert_eq!(default_port.as_str(), "http://example.com/v1");
        let ipv6_url = UpstreamUrl::parse("http://[::1]:8080/v1").unwrap();
        assert_eq!(ipv6_url.as_str(), "http://[::1]:8080/v1");
        let ipv6_default = UpstreamUrl::parse("http://[::1]/v1").unwrap();
        assert_eq!(ipv6_default.as_str(), "http://[::1]/v1");

        for bad in [
            "",
            "sk space",
            "sk\ttab",
            "sk\nline",
            "sk\rret",
            "sk\x7f",
            "sk-密钥",
        ] {
            assert_eq!(UpstreamKey::new(bad).unwrap_err(), ConfigError::InvalidKey);
        }

        let key = UpstreamKey::new("sk-top-secret-key").unwrap();
        let upstream = HttpUpstream::new(url.clone(), key);
        assert_eq!(upstream.url(), &url);
        assert_eq!(upstream.timeouts(), Timeouts::DEFAULT);
        let any_channel = kernel::model::ChannelId::new(String::from("ch-any"));
        assert!(upstream.has_channel(&any_channel));
        assert_eq!(upstream.channel_url(&any_channel), Some(&url));
        let debug = format!("{upstream:?}");
        assert!(debug.contains("UpstreamKey(..)"));
        assert!(debug.contains(url.as_str()));
        assert!(!debug.contains("sk-top-secret-key"));
    }

    #[test]
    fn timeouts_defaults_and_rejects_zero() {
        let (ms, secs, zero) = (Duration::from_millis, Duration::from_secs, Duration::ZERO);
        for (conn, first, idle) in [
            (zero, ms(1), ms(1)),
            (ms(1), zero, ms(1)),
            (ms(1), ms(1), zero),
        ] {
            assert_eq!(
                Timeouts::new(conn, first, idle),
                Err(ConfigError::InvalidTimeout)
            );
        }
        let def = Timeouts::default();
        assert_eq!(def, Timeouts::DEFAULT);
        assert_eq!(
            (def.connect(), def.first_byte(), def.idle()),
            (secs(10), secs(30), secs(30))
        );
        assert_eq!(
            (
                DEFAULT_CONNECT_TIMEOUT,
                DEFAULT_FIRST_BYTE_TIMEOUT,
                DEFAULT_IDLE_TIMEOUT,
            ),
            (secs(10), secs(30), secs(30))
        );
        let custom = Timeouts::new(ms(10), ms(20), ms(30)).unwrap();
        assert_eq!(
            (custom.connect(), custom.first_byte(), custom.idle()),
            (ms(10), ms(20), ms(30))
        );
        let url = UpstreamUrl::parse("http://127.0.0.1:8080/v1").unwrap();
        let key = UpstreamKey::new("sk-t").unwrap();
        assert_eq!(
            HttpUpstream::with_timeouts(url, key, custom).timeouts(),
            custom
        );
    }

    const TEST_CA_CERT_HEX: &str = "3082016e30820113a003020102020101300a06082a8648ce3d040302301d311b301906035504030c1272656c61792d687474702d746573742d63613020170d3230303130313030303030305a180f32313230303130313030303030305a301d311b301906035504030c1272656c61792d687474702d746573742d63613059301306072a8648ce3d020106082a8648ce3d030107034200042e6c4b5a53e85e10ddf8a8bb18ea3d146bb2f503da2a04d767211c8014df38d2b739ba62778f6e31283bfcdc6598016442b0ff80a279b89e58e88b0c2668d683a3423040300f0603551d130101ff040530030101ff300e0603551d0f0101ff040403020106301d0603551d0e0416041457331665df98d2fb4e31c54df2fc87a19c5c7057300a06082a8648ce3d04030203490030460221009d464a04eab417753e589949d40bcd9a33c7452250dd20ed589b1384db0e21f6022100b9d210d9e7373d4731eeae4101abf567512d0af68e8769bfcf78ba58126e79c4";
    const TEST_SERVER_CERT_HEX: &str = "308201b53082015ba003020102020102300a06082a8648ce3d040302301d311b301906035504030c1272656c61792d687474702d746573742d63613020170d3230303130313030303030305a180f32313230303130313030303030305a30143112301006035504030c096c6f63616c686f73743059301306072a8648ce3d020106082a8648ce3d03010703420004dd1ac07d592c70d7805a0968c55c045480da641ee4e191c0b6d2b4c6d0aba469c037a6e6a8951452ff45a51565f446db30d93b16a5605173e84b0bada5c32e6ba3819230818f300c0603551d130101ff04023000300e0603551d0f0101ff04040302078030130603551d25040c300a06082b06010505070301301a0603551d110413301187047f00000182096c6f63616c686f7374301d0603551d0e04160414faaa6798327e30f7a1cd50c15e88179b8f10061d301f0603551d2304183016801457331665df98d2fb4e31c54df2fc87a19c5c7057300a06082a8648ce3d0403020348003045022014ead01b9e116e5b5a187be5264c86db9e0d60937af19b0653a3a2154fce7275022100976554e9d510c600ac5b20ad040a4412e3e0414bead507cb395371d84c81b1c0";
    const TEST_SERVER_KEY_HEX: &str = "30770201010420f55b67752243e8502130c78e7ab6ec0d5bf634b487eb4735a1c173f2c13f4fd4a00a06082a8648ce3d030107a14403420004dd1ac07d592c70d7805a0968c55c045480da641ee4e191c0b6d2b4c6d0aba469c037a6e6a8951452ff45a51565f446db30d93b16a5605173e84b0bada5c32e6b";

    fn decode_hex(hex: &str) -> Vec<u8> {
        (0..hex.len())
            .step_by(2)
            .map(|i| u8::from_str_radix(&hex[i..i + 2], 16).unwrap())
            .collect()
    }

    fn test_tls_client_config() -> super::ClientConfig {
        let mut roots = super::RootCertStore::empty();
        roots
            .add(rustls::pki_types::CertificateDer::from(decode_hex(
                TEST_CA_CERT_HEX,
            )))
            .unwrap();
        super::tls_config_with_roots(roots)
    }

    fn test_tls_acceptor() -> tokio_rustls::TlsAcceptor {
        let _ = rustls_graviola::default_provider().install_default();
        let cert = rustls::pki_types::CertificateDer::from(decode_hex(TEST_SERVER_CERT_HEX));
        let key = rustls::pki_types::PrivateKeyDer::Sec1(
            rustls::pki_types::PrivateSec1KeyDer::from(decode_hex(TEST_SERVER_KEY_HEX)),
        );
        let cfg = rustls::ServerConfig::builder()
            .with_no_client_auth()
            .with_single_cert(vec![cert], key)
            .unwrap();
        tokio_rustls::TlsAcceptor::from(std::sync::Arc::new(cfg))
    }

    async fn read_request<S: tokio::io::AsyncRead + Unpin>(stream: &mut S) -> String {
        use tokio::io::AsyncReadExt;
        let mut buf = Vec::new();
        let mut chunk = [0_u8; 512];
        loop {
            let n = stream.read(&mut chunk).await.unwrap();
            assert!(n > 0);
            buf.extend_from_slice(&chunk[..n]);
            if let Some(pos) = buf.windows(4).position(|w| w == b"\r\n\r\n") {
                let head = std::str::from_utf8(&buf[..pos]).unwrap();
                let len: usize = head
                    .lines()
                    .find_map(|l| {
                        let (k, v) = l.split_once(':')?;
                        k.eq_ignore_ascii_case("content-length")
                            .then(|| v.trim().parse().ok())
                            .flatten()
                    })
                    .unwrap_or(0);
                if buf.len() >= pos + 4 + len {
                    return String::from_utf8(buf).unwrap();
                }
            }
        }
    }

    #[test]
    fn https_url_parsing_accepts_valid_and_rejects_invalid() {
        for valid in [
            "https://api.qnaigc.com/v1/chat/completions",
            "https://127.0.0.1:8443/v1/chat/completions?v=1",
            "https://[::1]:8443/v1",
            "https://[::1]/v1",
        ] {
            assert_eq!(UpstreamUrl::parse(valid).unwrap().as_str(), valid);
        }
        assert_eq!(
            UpstreamUrl::parse("https://127.0.0.1:8443")
                .unwrap()
                .as_str(),
            "https://127.0.0.1:8443/"
        );
        for bad in [
            "https:no-authority",
            "https:///no-host",
            "https://:8443/no-host",
            "https://127.0.0.1:8443/v1#frag",
            "https://127.0.0.1:99999/v1",
        ] {
            assert_eq!(UpstreamUrl::parse(bad), Err(ConfigError::InvalidUrl));
        }
        assert_eq!(
            UpstreamUrl::parse("https://user:pass@example.com/v1"),
            Err(ConfigError::UserInfoNotAllowed)
        );
        assert_eq!(
            UpstreamUrl::parse("https://127.0.0.1:0/v1"),
            Err(ConfigError::ZeroPort)
        );
        assert_eq!(
            UpstreamUrl::parse("ws://127.0.0.1:8080/v1"),
            Err(ConfigError::UnsupportedScheme)
        );
    }

    async fn read_body(body: &mut super::ResponseBody) -> Vec<u8> {
        use router::ports::ByteStream;
        let limit = Duration::from_secs(5);
        let mut out = Vec::new();
        while let Some(chunk) = tokio::time::timeout(limit, body.next_chunk())
            .await
            .unwrap()
        {
            out.extend_from_slice(&chunk.unwrap());
        }
        out
    }

    #[tokio::test]
    async fn https_upstream_sends_request_and_reads_response_over_tls() {
        use router::ports::Upstream;
        use tokio::io::AsyncWriteExt;

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let acceptor = test_tls_acceptor();
        let srv = tokio::spawn(async move {
            let (tcp, _) = listener.accept().await.unwrap();
            let mut tls = acceptor.accept(tcp).await.unwrap();
            let req = read_request(&mut tls).await;
            let body = r#"{"id":"tls-ok","choices":[]}"#;
            let resp = format!(
                "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\n\r\n{body}",
                body.len()
            );
            tls.write_all(resp.as_bytes()).await.unwrap();
            tls.flush().await.unwrap();
            let (tcp2, _) = listener.accept().await.unwrap();
            let mut tls2 = acceptor.accept(tcp2).await.unwrap();
            let req2 = read_request(&mut tls2).await;
            let sse =
                b"HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\n6\r\ndata:1\r\n0\r\n\r\n";
            tls2.write_all(sse).await.unwrap();
            tls2.flush().await.unwrap();
            (req, req2)
        });
        let url = UpstreamUrl::parse(&format!("https://{addr}/v1/chat/completions?v=1")).unwrap();
        let key = UpstreamKey::new("sk-tls-secret").unwrap();
        let up =
            HttpUpstream::with_tls_config(url, key, Timeouts::DEFAULT, test_tls_client_config());
        let ch = kernel::model::ChannelId::new(String::from("ch-tls"));
        let limit = Duration::from_secs(5);
        let mut reply = tokio::time::timeout(limit, up.call(&ch, b"{\"m\":1}".to_vec(), false))
            .await
            .unwrap()
            .unwrap();
        assert_eq!(reply.status, 200);
        assert_eq!(
            read_body(&mut reply.body).await,
            br#"{"id":"tls-ok","choices":[]}"#
        );
        let mut stream_reply = tokio::time::timeout(limit, up.call(&ch, b"{}".to_vec(), true))
            .await
            .unwrap()
            .unwrap();
        assert_eq!(stream_reply.status, 200);
        assert_eq!(read_body(&mut stream_reply.body).await, b"data:1");
        let (req, req2) = tokio::time::timeout(limit, srv).await.unwrap().unwrap();
        assert!(req.starts_with("POST /v1/chat/completions?v=1 HTTP/1.1\r\n"));
        assert!(req.contains("authorization: Bearer sk-tls-secret\r\n"));
        assert!(req.ends_with("{\"m\":1}"));
        assert!(req2.contains("accept: text/event-stream\r\n"));
    }

    #[tokio::test]
    async fn https_upstream_rejects_untrusted_cert_and_mixes_http_and_https_channels() {
        use router::model::NoResponse;
        use router::ports::Upstream;
        use tokio::io::AsyncWriteExt;

        let tls_ln = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let tls_addr = tls_ln.local_addr().unwrap();
        let acceptor = test_tls_acceptor();
        let http_ln = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let http_addr = http_ln.local_addr().unwrap();
        let tls_srv = tokio::spawn(async move {
            let (tcp1, _) = tls_ln.accept().await.unwrap();
            let _ = acceptor.accept(tcp1).await;
            let (tcp2, _) = tls_ln.accept().await.unwrap();
            let mut s = acceptor.accept(tcp2).await.unwrap();
            let _ = read_request(&mut s).await;
            s.write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 5\r\n\r\nhttps")
                .await
                .unwrap();
            s.flush().await.unwrap();
        });
        let http_srv = tokio::spawn(async move {
            let (mut s, _) = http_ln.accept().await.unwrap();
            let _ = read_request(&mut s).await;
            s.write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 4\r\n\r\nhttp")
                .await
                .unwrap();
            s.flush().await.unwrap();
        });
        let secret = "sk-untrusted-tls-secret";
        let tls_url = UpstreamUrl::parse(&format!("https://{tls_addr}/v1")).unwrap();
        let untrusted = HttpUpstream::new(tls_url.clone(), UpstreamKey::new(secret).unwrap());
        let ch_tls = kernel::model::ChannelId::new(String::from("ch-https"));
        let ch_http = kernel::model::ChannelId::new(String::from("ch-http"));
        let limit = Duration::from_secs(5);
        let err = tokio::time::timeout(limit, untrusted.call(&ch_tls, b"{}".to_vec(), false))
            .await
            .unwrap()
            .unwrap_err();
        assert!(matches!(err, super::UpstreamError::Connect(_)), "{err:?}");
        assert_eq!(untrusted.no_response(&err), NoResponse::ConnectFailed);
        assert!(!format!("{err}").contains(secret) && !format!("{err:?}").contains(secret));

        let http_url = UpstreamUrl::parse(&format!("http://{http_addr}/v1")).unwrap();
        let mixed = HttpUpstream::from_channels_with_tls(
            [
                (
                    ch_tls.clone(),
                    super::ChannelEndpoint::new(tls_url, UpstreamKey::new("sk-1").unwrap()),
                ),
                (
                    ch_http.clone(),
                    super::ChannelEndpoint::new(http_url, UpstreamKey::new("sk-2").unwrap()),
                ),
            ],
            Timeouts::DEFAULT,
            test_tls_client_config(),
        )
        .unwrap();
        let mut r_tls = tokio::time::timeout(limit, mixed.call(&ch_tls, b"{}".to_vec(), false))
            .await
            .unwrap()
            .unwrap();
        assert_eq!(read_body(&mut r_tls.body).await, b"https");
        let mut r_http = tokio::time::timeout(limit, mixed.call(&ch_http, b"{}".to_vec(), false))
            .await
            .unwrap()
            .unwrap();
        assert_eq!(r_http.body.output_timings(), (None, None));
        assert_eq!(read_body(&mut r_http.body).await, b"http");
        r_http.body.observe_output(true);
        assert!(matches!(
            r_http.body.output_timings(),
            (Some(_), Some(Duration::ZERO))
        ));
        tokio::time::timeout(limit, tls_srv).await.unwrap().unwrap();
        tokio::time::timeout(limit, http_srv)
            .await
            .unwrap()
            .unwrap();
    }
}
