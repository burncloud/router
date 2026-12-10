#![forbid(unsafe_code)]
#![deny(warnings)]
//! 上游 HTTP 调用：实现 next 的 [`router::ports::Upstream`] 与 [`router::ports::ByteStream`]。
//!
//! 将请求体原样 `POST` 到配置的上游地址，返回状态码与按块拉取的响应体流，支持可配置的连接、首字节与读空闲超时，不整体缓冲响应体，也不做自动重试或渠道切换。

use core::fmt;
use std::collections::BTreeMap;
use std::time::Duration;

use bytes::Bytes;
use http::header::{ACCEPT, AUTHORIZATION, CONTENT_TYPE};
use http::uri::Scheme;
use http::{HeaderValue, Method, Request, Uri};
use http_body_util::{BodyExt, Full};
use hyper::body::Incoming;
use hyper_util::client::legacy::connect::HttpConnector;
use hyper_util::client::legacy::Client;
use hyper_util::rt::TokioExecutor;
use kernel::model::ChannelId;
use router::model::{NoResponse, UpstreamReply};
use router::ports::{ByteStream, Upstream};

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
    /// 上游 URL 协议不受支持（当前仅支持 `http`）。
    #[error("unsupported upstream url scheme; only http is supported")]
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
}

/// 上游连接、首字节与响应体读空闲超时，三项均必须大于 0。
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct Timeouts {
    connect: Duration,
    first_byte: Duration,
    idle: Duration,
}

impl Timeouts {
    /// 默认超时配置：连接 10 秒、首字节 30 秒、读空闲 30 秒。
    pub const DEFAULT: Self = Self {
        connect: DEFAULT_CONNECT_TIMEOUT,
        first_byte: DEFAULT_FIRST_BYTE_TIMEOUT,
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
            idle,
        })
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
    /// 请求指定的渠道未在客户端中登记。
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
}

/// 经构造期校验的上游目标 URL。
///
/// 当前仅接受 `http://`，且拒绝缺失主机、用户信息、0 端口与片段；`POST` 请求将直接发往该地址，保留其路径与查询串。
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
    /// URL 语法非法或缺失主机返回 [`ConfigError::InvalidUrl`]，协议不是 `http` 返回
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
        if scheme != &Scheme::HTTP {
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
pub struct UpstreamKey {
    header: HeaderValue,
}

impl UpstreamKey {
    /// 构造上游鉴权密钥。仅接受非空可见 `ASCII` 字符串，发送时写入 `Authorization: Bearer <key>`。
    ///
    /// # Errors
    ///
    /// 密钥为空或包含空白、控制字符或非 `ASCII` 字符时返回 [`ConfigError::InvalidKey`]。
    pub fn new(raw: &str) -> Result<Self, ConfigError> {
        if raw.is_empty() || !raw.as_bytes().iter().all(u8::is_ascii_graphic) {
            return Err(ConfigError::InvalidKey);
        }
        let mut header =
            HeaderValue::from_str(&format!("Bearer {raw}")).map_err(|_| ConfigError::InvalidKey)?;
        header.set_sensitive(true);
        Ok(Self { header })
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
}

impl ChannelEndpoint {
    /// 用已校验的上游地址与密钥构造渠道端点。
    #[must_use]
    pub const fn new(url: UpstreamUrl, key: UpstreamKey) -> Self {
        Self { url, key }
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
            .finish()
    }
}

/// 按块读取上游响应体的流，实现 next 的 [`ByteStream`]。
pub struct ResponseBody {
    inner: Option<Incoming>,
    idle_timeout: Duration,
}

impl fmt::Debug for ResponseBody {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ResponseBody").finish_non_exhaustive()
    }
}

impl ByteStream for ResponseBody {
    type Error = StreamError;

    async fn next_chunk(&mut self) -> Option<Result<Vec<u8>, Self::Error>> {
        loop {
            let next = tokio::time::timeout(self.idle_timeout, self.inner.as_mut()?.frame()).await;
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
                    return Some(Err(StreamError::IdleTimeout));
                }
            }
        }
    }
}

/// 基于 `hyper` HTTP/1.1 的上游客户端，实现 next 的 [`Upstream`]。
///
/// 每次 [`Upstream::call`] 把请求体原样 `POST` 到配置的上游地址，收到响应头即返回状态码与 [`ResponseBody`]，不做整体缓冲与自动重试。
#[derive(Clone)]
pub struct HttpUpstream {
    url: UpstreamUrl,
    key: UpstreamKey,
    channels: Option<BTreeMap<String, ChannelEndpoint>>,
    timeouts: Timeouts,
    client: Client<HttpConnector, Full<Bytes>>,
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
        let mut connector = HttpConnector::new();
        connector.set_connect_timeout(Some(timeouts.connect));
        let client = Client::builder(TokioExecutor::new())
            .pool_max_idle_per_host(0)
            .retry_canceled_requests(false)
            .build(connector);
        Self {
            url,
            key,
            channels: None,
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
        let mut upstream = Self::with_timeouts(first.url, first.key, timeouts);
        upstream.channels = Some(map);
        Ok(upstream)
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
            UpstreamError::FirstByteTimeout => NoResponse::TimedOut,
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
        headers.insert(AUTHORIZATION, key.header.clone());
        headers.insert(CONTENT_TYPE, HeaderValue::from_static("application/json"));
        headers.insert(ACCEPT, accept);

        let response = tokio::time::timeout(self.timeouts.first_byte, self.client.request(request))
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
                idle_timeout: self.timeouts.idle,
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
        assert!(key.header.is_sensitive());
        assert_eq!(key.header.as_bytes(), b"Bearer sk-sensitive-test");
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
        assert_eq!(
            UpstreamUrl::parse("https://api.example.com/v1/chat/completions"),
            Err(ConfigError::UnsupportedScheme)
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
        let any_channel = kernel::model::ChannelId(String::from("ch-any"));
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
}
