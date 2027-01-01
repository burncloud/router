mod sse;
use sse::Plan;
use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;
use std::time::Duration;

use burncloud_adapters::{Dialect, Prepared};
use bytes::Bytes;
use http::header::{ACCEPT, AUTHORIZATION, CONTENT_TYPE};
use http::{HeaderValue, Method, Request};
use http_body_util::Full;
use kernel::model::{ChannelId, ModelId};
use router::model::UpstreamReply;
use router::ports::{ByteStream, Upstream};
use serde::Deserialize;
use serde_json::Value;

use crate::{ChannelEndpoint, ConfigError, HttpUpstream, ResponseBody, StreamError, UpstreamError};

const MAX_BODY: usize = 16 * 1024 * 1024;
const INVALID_REQUEST: &[u8] = br#"{"error":{"type":"invalid_request_error","code":"unsupported_text_request","message":"Unsupported text request"}}"#;
const REJECTED_REQUEST: &[u8] = br#"{"error":{"type":"upstream_error","code":"upstream_error","message":"Upstream rejected the request"}}"#;

pub(super) struct Protocol {
    dialect: Dialect,
    sse: bool,
    models: BTreeMap<String, String>,
}

fn valid_model(id: &str) -> bool {
    (1..=128).contains(&id.len())
        && id.as_bytes()[0].is_ascii_alphanumeric()
        && id
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b"._-".contains(&b))
}

impl ChannelEndpoint {
    /// 启用文本协议。协议名加 -sse-v1 后缀时额外启用严格增量响应。地址必须为版本化 API 根目录，模型为公开名到固定上游名的一对一映射。
    /// 支持 claude、gemini、deepseek、glm、qwen 和 compatible。
    ///
    /// # Errors
    /// 拒绝未知协议、不安全或歧义的根地址、无效映射、重复启用和回单混用。
    pub fn with_text_protocol(
        mut self,
        name: &str,
        models: &BTreeMap<String, String>,
    ) -> Result<Self, ConfigError> {
        let uri = &self.url.uri;
        if uri.scheme_str() != Some("https") && !matches!(uri.host(), Some("127.0.0.1" | "[::1]")) {
            return Err(ConfigError::UnsupportedScheme);
        }
        let root = uri.path().strip_suffix('/').unwrap_or(uri.path());
        if uri.query().is_some()
            || !root
                .strip_prefix('/')
                .is_some_and(|path| path.split('/').all(valid_model))
        {
            return Err(ConfigError::InvalidUrl);
        }
        if self.lookup
            || self.protocol.is_some()
            || models.is_empty()
            || !models.iter().all(|(a, b)| valid_model(a) && valid_model(b))
            || models.values().collect::<BTreeSet<_>>().len() != models.len()
        {
            return Err(ConfigError::TextProtocol);
        }
        let sse = name.ends_with("-sse-v1");
        let dialect = match name.strip_suffix("-sse-v1").unwrap_or(name) {
            "claude" => Dialect::Claude,
            "gemini" => Dialect::Gemini,
            "deepseek" => Dialect::DeepSeek,
            "glm" => Dialect::GlmChat,
            "qwen" => Dialect::QwenChat,
            "compatible" => Dialect::Compatible,
            _ => return Err(ConfigError::TextProtocol),
        };
        self.protocol = Some(Arc::new(Protocol {
            dialect,
            sse,
            models: models.clone(),
        }));
        Ok(self)
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Forwarded {
    service_tier: String,
    model: String,
    max_tokens: u32,
    #[serde(default)]
    stream: bool,
    stream_options: Option<Value>,
    #[serde(rename = "messages")]
    _messages: Vec<Turn>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Turn {
    #[serde(rename = "role")]
    _role: String,
    #[serde(rename = "content")]
    _content: String,
}

impl Protocol {
    fn prepare(&self, public: &ModelId, body: &[u8], streaming: bool) -> Option<Prepared> {
        if body.len() > 65_536 {
            return None;
        }
        let upstream = self.models.get(&public.0)?;
        let request: Forwarded = serde_json::from_slice(body).ok()?;
        if request.service_tier != "default"
            || request.stream != streaming
            || (streaming && !self.sse)
            || &request.model != upstream
        {
            return None;
        }
        let mut json: Value = serde_json::from_slice(body).ok()?;
        json.as_object_mut()?.remove("service_tier")?;
        if streaming {
            if request.stream_options? != serde_json::json!({"include_usage":true}) {
                return None;
            }
            json.as_object_mut()?.remove("stream_options")?;
            json["stream"] = Value::Bool(false);
        } else if json.get("stream_options").is_some() {
            return None;
        }
        json["model"] = Value::String(public.0.clone());
        let bytes = serde_json::to_vec(&json).ok()?;
        Prepared::new(
            self.dialect,
            &public.0,
            upstream,
            request.max_tokens,
            &bytes,
        )
        .ok()
    }
}

fn request_for(
    endpoint: &ChannelEndpoint,
    plan: &Prepared,
    auth: HeaderValue,
    streaming: bool,
) -> Option<Request<Full<Bytes>>> {
    let mut parts = endpoint.url.uri.clone().into_parts();
    let base = endpoint.url.uri.path().trim_end_matches('/');
    let mut suffix = plan.suffix().to_owned();
    let mut data = plan.body().clone();
    if streaming {
        if plan.dialect() == Dialect::Gemini {
            suffix = format!("models/{}:streamGenerateContent?alt=sse", plan.upstream());
        } else {
            data["stream"] = Value::Bool(true);
            if plan.dialect() != Dialect::Claude {
                data["stream_options"] = serde_json::json!({"include_usage":true});
            }
        }
    }
    parts.path_and_query = Some(format!("{base}/{suffix}").parse().ok()?);
    let mut req = Request::new(Full::new(Bytes::from(serde_json::to_vec(&data).ok()?)));
    *req.uri_mut() = http::Uri::from_parts(parts).ok()?;
    *req.method_mut() = Method::POST;
    let headers = req.headers_mut();
    let json = HeaderValue::from_static("application/json");
    headers.insert(CONTENT_TYPE, json.clone());
    headers.insert(
        ACCEPT,
        if streaming {
            HeaderValue::from_static("text/event-stream")
        } else {
            json
        },
    );
    match plan.dialect() {
        Dialect::Claude | Dialect::Gemini => {
            let mut value =
                HeaderValue::from_bytes(auth.as_bytes().strip_prefix(b"Bearer ")?).ok()?;
            value.set_sensitive(true);
            if plan.dialect() == Dialect::Claude {
                headers.insert("x-api-key", value);
                headers.insert("anthropic-version", HeaderValue::from_static("2023-06-01"));
            } else {
                headers.insert("x-goog-api-key", value);
            }
        }
        Dialect::DeepSeek | Dialect::GlmChat | Dialect::QwenChat | Dialect::Compatible => {
            headers.insert(AUTHORIZATION, auth);
        }
    }
    Some(req)
}

pub(super) enum Conversion {
    None,
    Local,
    Complete,
    Invalid,
    Interrupted,
    Streaming(Box<sse::Decoder>),
}

impl ResponseBody {
    /// 未能持久化成功状态时，停止交付。已发送的请求不得切换到另一渠道。
    pub fn withhold_unconfirmed(&mut self) {
        self.inner = None;
        self.buffered = None;
        self.conversion = if self.consumed_protocol_body() {
            Conversion::Invalid
        } else {
            Conversion::Interrupted
        };
    }

    /// 协议校验失败的 2xx 必须保留冻结，不得转发、切换渠道或按零费用释放。
    #[must_use]
    pub const fn protocol_failed(&self) -> bool {
        matches!(
            self.conversion,
            Conversion::Invalid | Conversion::Interrupted
        )
    }

    /// 本地请求校验失败，没有发起上游调用。
    #[must_use]
    pub const fn local_rejection(&self) -> bool {
        matches!(self.conversion, Conversion::Local)
    }

    /// 只有文本协议 2xx 的原始响应全部到达 EOF 时为真。语义校验失败仍可归还并发位，
    /// 但不能由此判定实际计费，也不能由此释放钱包冻结。
    #[must_use]
    pub const fn consumed_protocol_body(&self) -> bool {
        matches!(self.conversion, Conversion::Complete | Conversion::Invalid)
    }

    async fn convert(&mut self, status: u16, plan: Plan) -> Result<Vec<u8>, StreamError> {
        let mut bytes = Vec::new();
        while let Some(chunk) = self.next_chunk().await {
            let data = chunk?;
            check_body_size(bytes.len(), data.len())?;
            bytes.extend_from_slice(&data);
        }
        self.conversion = Conversion::Complete;
        let normalized = match plan {
            Plan::Vendor(plan) => {
                let completion = plan
                    .finish(status, &bytes)
                    .map_err(|_| StreamError::Protocol)?;
                serde_json::to_vec(completion.chat()).map_err(|_| StreamError::Protocol)?
            }
            Plan::Local { public, alias } if status == 200 => {
                sse::local_json(&bytes, &public, &alias).ok_or(StreamError::Protocol)?
            }
            Plan::Local { .. } => return Err(StreamError::Protocol),
        };
        check_body_size(0, normalized.len())?;
        Ok(normalized)
    }
}

pub(super) fn rejected() -> UpstreamReply<ResponseBody> {
    UpstreamReply {
        status: 400,
        body: ResponseBody {
            inner: None,
            idle_timeout: Duration::ZERO,
            waited: Duration::ZERO,
            first: None,
            output: None,
            idle_expired: false,
            conversion: Conversion::Local,
            buffered: Some(Ok(INVALID_REQUEST.to_vec())),
        },
    }
}

impl HttpUpstream {
    /// 以原始公开名校验渠道和已改写的请求。普通渠道沿用原有转发。增量渠道逐帧转换，
    /// 文本响应体读取总时间和单次空闲时间均受 idle 限制，原始与转换后正文分别限制 16 MiB。
    /// 上游 2xx 返回时须先检查 [`ResponseBody::protocol_failed`] 再交付或计费。
    ///
    /// # Errors
    /// 连接失败、等待响应头超时或渠道未登记。请求不支持时本地返回 400。
    pub async fn call_model(
        &self,
        channel: &ChannelId,
        public: &ModelId,
        body: Vec<u8>,
        streaming: bool,
    ) -> Result<UpstreamReply<ResponseBody>, UpstreamError> {
        let Some((endpoint, protocol)) = self
            .channels
            .as_ref()
            .and_then(|map| map.get(&channel.0))
            .and_then(|ep| ep.protocol.as_ref().map(|p| (ep, p)))
        else {
            return self.call(channel, body, streaming).await;
        };
        let Some(plan) = protocol.prepare(public, &body, streaming) else {
            return Ok(rejected());
        };
        let Some(request) = request_for(
            endpoint,
            &plan,
            self.request_header(&endpoint.key).await?,
            streaming,
        ) else {
            return Ok(rejected());
        };
        let reply = self.send(request).await?;
        Ok(self
            .convert_reply(reply, Plan::Vendor(plan), streaming)
            .await)
    }

    /// Validate the selected loopback alias before exposing the public ID.
    /// Defer final token and cost checks to the prepaid gateway.
    ///
    /// # Errors
    /// Returns connection and response header failures from the HTTP client.
    pub async fn call_local_model(
        &self,
        channel: &ChannelId,
        public: &ModelId,
        alias: &ModelId,
        body: Vec<u8>,
        streaming: bool,
    ) -> Result<UpstreamReply<ResponseBody>, UpstreamError> {
        let endpoint = self.channels.as_ref().and_then(|map| map.get(&channel.0));
        if endpoint
            .and_then(|ep| ep.local_worker_uri(&alias.0))
            .is_none()
            || !sse::strict(&body).is_some_and(|v| v["model"] == alias.0)
        {
            return Ok(rejected());
        }
        let reply = self.call(channel, body, streaming).await?;
        let plan = Plan::Local {
            public: public.0.clone(),
            alias: alias.0.clone(),
        };
        Ok(self.convert_reply(reply, plan, streaming).await)
    }

    async fn convert_reply(
        &self,
        mut reply: UpstreamReply<ResponseBody>,
        plan: Plan,
        streaming: bool,
    ) -> UpstreamReply<ResponseBody> {
        let body = &mut reply.body;
        if streaming && reply.status == 200 {
            body.conversion = Conversion::Streaming(Box::new(sse::Decoder::new(plan)));
            return reply;
        }
        let result = match reply.status {
            200..=299 => {
                if let Ok(result) =
                    tokio::time::timeout(self.timeouts.idle, body.convert(reply.status, plan)).await
                {
                    result
                } else {
                    body.idle_expired = true;
                    Err(StreamError::IdleTimeout)
                }
            }
            _ => Ok(REJECTED_REQUEST.to_vec()),
        };
        body.inner = None;
        if result.is_err() {
            body.conversion = if body.consumed_protocol_body() {
                Conversion::Invalid
            } else {
                Conversion::Interrupted
            };
        }
        body.buffered = Some(result);
        reply
    }
}

fn check_body_size(previous: usize, added: usize) -> Result<(), StreamError> {
    if previous
        .checked_add(added)
        .is_some_and(|size| size <= MAX_BODY)
    {
        Ok(())
    } else {
        Err(StreamError::Protocol)
    }
}

#[cfg(test)]
mod boundaries;
