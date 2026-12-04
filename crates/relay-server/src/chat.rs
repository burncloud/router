//! `OpenAI` `POST /v1/chat/completions` 路由装配：按 [`Routes`] 查真实目录，再交给 [`RelayGateway`]、[`OpenAiChat`] 与 [`HttpUpstream`] 转发与结算。

use std::future::{ready, Future};
use std::sync::atomic::{AtomicU64, Ordering};
use std::{
    convert::Infallible, fmt, num::NonZeroU32, num::NonZeroUsize, sync::Arc, time::Duration,
};

use ::billing::{model::ModelUsage, ports::Pricing};
use ::identity::model::{Admission, KeyLimit, Principal, RequestsPerMinute};
use ::identity::ports::{ApiKeys, RateLimiter};
use axum::body::{Body, Bytes};
use axum::http::header::{AUTHORIZATION, CACHE_CONTROL, CONTENT_TYPE, WWW_AUTHENTICATE};
use axum::http::{HeaderMap, HeaderValue, StatusCode};
use axum::response::{IntoResponse, Response};
use axum::{extract::State, routing::post, Router};
use billing_postgres::PostgresWallet;
use kernel::model::{Currency, KeyId, ModelId, Money, RequestId, UnixMillis};
use relay_gateway::{Fault, GatewayConfig, GatewayError, MeterFailed, PriceSource, RelayGateway};
use relay_gateway::{ReplyBody, Report, RequestIds, Services, Shortfall, Spawn};
use relay_http::HttpUpstream;
use relay_openai::{OpenAiChat, PrepareError};
use runtime::events::{SettlementCapped, UsageUnreadable};
use runtime::{errors::Rejection, model::Reply};

use crate::catalog::{RouteError, Routes};
use crate::{admin, billing::SystemClock, identity::KeyService, ModelConfig};

/// `OpenAI` chat completions 接口路径。
pub const CHAT_COMPLETIONS_PATH: &str = "/v1/chat/completions";
const IDEM: &str = "idempotency-key";
/// 不施加本地限流且忽略网关事件回调的最小实现。
#[derive(Debug, Clone, Copy, Default)]
pub struct NoLimitReport;
impl RateLimiter for NoLimitReport {
    type Error = Infallible;
    fn admit(
        &self,
        _: &KeyId,
        _: RequestsPerMinute,
        _: UnixMillis,
    ) -> impl Future<Output = Result<Admission, Infallible>> + Send {
        ready(Ok(Admission::Allowed))
    }
}
impl Report for NoLimitReport {
    fn usage_unreadable(&self, _: &UsageUnreadable) {}
    fn usage_unreadable_ratio(&self, _: &relay_gateway::UsageUnreadableRatio) {}
    fn settlement_capped(&self, _: &SettlementCapped, _: Shortfall) {}
    fn meter_failed(&self, _: &MeterFailed) {}
    fn fault(&self, _: &Fault) {}
}
/// 基于配置表的 USD 整数最小单位（`10^-9`）内存价格源。
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StaticPrices(Arc<[ModelConfig]>);
impl StaticPrices {
    /// 由模型单价配置构造价格源。
    #[must_use]
    pub fn new(models: &[ModelConfig]) -> Self {
        Self(Arc::from(models))
    }
}
impl Pricing for StaticPrices {
    type Usage = ModelUsage;
    type Error = &'static str;
    fn price(&self, usage: &ModelUsage) -> Result<Money, Self::Error> {
        let rate = self.0.iter().find(|m| m.id == usage.model.0);
        let (rate, tok) = (rate.ok_or("unknown")?, usage.tokens);
        let inp = tok.input_tokens.checked_mul(rate.input_minor);
        let cac = tok.cached_input_tokens.checked_mul(rate.cached_minor);
        let out = tok.output_tokens.checked_mul(rate.output_minor);
        let minor_units = (|| inp?.checked_add(cac?)?.checked_add(out?))().ok_or("overflow")?;
        Ok(Money {
            currency: Currency::Usd,
            minor_units,
        })
    }
}
impl PriceSource for StaticPrices {
    type Prices = Self;
    type Error = &'static str;
    fn snapshot(&self) -> impl Future<Output = Result<Self, Self::Error>> + Send {
        ready(Ok(self.clone()))
    }
}
/// 基于 `tokio` 的后台任务执行器，使上游转发与结算脱离客户端连接生命周期。
#[derive(Debug, Clone, Copy, Default)]
pub struct TokioSpawn;
impl Spawn for TokioSpawn {
    fn spawn<F: Future<Output = ()> + Send + 'static>(&self, task: F) {
        drop(tokio::spawn(task));
    }
    fn sleep(&self, duration: Duration) -> impl Future<Output = ()> + Send {
        tokio::time::sleep(duration)
    }
}
/// 进程内递增请求标识生成器，附带启动时间戳与进程号以避免重启后冲突。
#[derive(Debug)]
pub struct AtomicRequestIds(String, AtomicU64);
impl AtomicRequestIds {
    /// 创建请求标识生成器。
    #[must_use]
    pub fn new() -> Self {
        let now = kernel::ports::Clock::now(&SystemClock).0;
        Self(
            format!("req-{now}-{}", std::process::id()),
            AtomicU64::new(1),
        )
    }
}
impl Default for AtomicRequestIds {
    fn default() -> Self {
        Self::new()
    }
}
impl RequestIds for AtomicRequestIds {
    fn next_id(&self) -> RequestId {
        RequestId(format!(
            "{}-{}",
            self.0,
            self.1.fetch_add(1, Ordering::Relaxed)
        ))
    }
}

/// 包装 [`KeyService`] 供 `RelayGateway` 鉴权与读取限额：`identity-postgres 0.2.0` 的 `limit` 恒返回 `Ok(None)`，此处将其视为无额外限额，若返回 `Some` 或 `Err` 则原样透传。
pub struct ChatKeys(Arc<KeyService<SystemClock>>);
impl fmt::Debug for ChatKeys {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("ChatKeys(..)")
    }
}
impl ApiKeys for ChatKeys {
    type Error = <KeyService<SystemClock> as ApiKeys>::Error;
    async fn authenticate(&self, key: &str) -> Result<Option<Principal>, Self::Error> {
        self.0.authenticate(key).await
    }
    async fn limit(&self, key: &KeyId) -> Result<Option<KeyLimit>, Self::Error> {
        let none = KeyLimit {
            spend: None,
            requests_per_minute: None,
        };
        Ok(Some(self.0.limit(key).await?.unwrap_or(none)))
    }
}

/// 接入 `POST /v1/chat/completions` 的服务集合，绑定真实密钥、钱包、协议适配与上游 HTTP 客户端。
pub struct ChatServices<L, P, R> {
    keys: ChatKeys,
    limiter: L,
    adapter: OpenAiChat,
    upstream: HttpUpstream,
    prices: P,
    wallet: Arc<PostgresWallet<SystemClock>>,
    ids: AtomicRequestIds,
    report: R,
    config: GatewayConfig,
}
impl<L, P, R> fmt::Debug for ChatServices<L, P, R> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("ChatServices(..)")
    }
}
impl<L, P, R> ChatServices<L, P, R> {
    /// 装配 `POST /v1/chat/completions` 所需的服务实现与默认网关参数。
    #[must_use]
    pub fn new(
        keys: Arc<KeyService<SystemClock>>,
        wallet: Arc<PostgresWallet<SystemClock>>,
        adapter: OpenAiChat,
        upstream: HttpUpstream,
        prices: P,
        limiter: L,
        report: R,
    ) -> Self {
        let config = GatewayConfig {
            channel_capacity: NonZeroUsize::MIN.saturating_add(15),
            settle_attempts: NonZeroU32::MIN.saturating_add(2),
            retry_delay: Duration::from_millis(50),
            unreadable_threshold: relay_gateway::UnreadableThreshold::DEFAULT,
        };
        let (keys, ids) = (ChatKeys(keys), AtomicRequestIds::new());
        Self {
            keys,
            limiter,
            adapter,
            upstream,
            prices,
            wallet,
            ids,
            report,
            config,
        }
    }
}
impl<L, P, R> Services for ChatServices<L, P, R>
where
    L: RateLimiter<Error: fmt::Debug + Send> + Send + Sync + 'static,
    P: PriceSource + Send + Sync + 'static,
    R: Report + Send + Sync + 'static,
{
    type Keys = ChatKeys;
    type Limiter = L;
    type Adapter = OpenAiChat;
    type Upstream = HttpUpstream;
    type Prices = P;
    type Wallet = PostgresWallet<SystemClock>;
    type Clock = SystemClock;
    type Spawn = TokioSpawn;
    type Ids = AtomicRequestIds;
    type Report = R;
    crate::chat::svc_ref!(self;
        keys -> Self::Keys : &self.keys;
        limiter -> Self::Limiter : &self.limiter;
        adapter -> Self::Adapter : &self.adapter;
        upstream -> Self::Upstream : &self.upstream;
        prices -> Self::Prices : &self.prices;
        wallet -> Self::Wallet : &self.wallet;
        clock -> Self::Clock : &SystemClock;
        spawner -> Self::Spawn : &TokioSpawn;
        ids -> Self::Ids : &self.ids;
        report -> Self::Report : &self.report;
        config -> GatewayConfig : &self.config;
    );
}
macro_rules! svc_ref {
    ($s:ident; $($f:ident -> $t:ty : $e:expr;)*) => {
        $(fn $f(&$s) -> &$t { $e })*
    };
}
use svc_ref;
pub(crate) fn routes<C, S>(routes: Routes<C>, gateway: RelayGateway<S>) -> Router
where
    C: supply::ports::Catalog + Send + Sync + 'static,
    S: Services<Adapter = OpenAiChat>,
{
    Router::new()
        .route(CHAT_COMPLETIONS_PATH, post(completions::<C, S>))
        .with_state(Arc::new((routes, gateway)))
}
fn request_model(body: &[u8]) -> Option<ModelId> {
    let v: serde_json::Value = serde_json::from_slice(body).ok()?;
    let m = v.get("model")?.as_str()?;
    (!m.is_empty()).then(|| ModelId(m.to_owned()))
}
fn idempotency_header(headers: &HeaderMap) -> Result<Option<&str>, ()> {
    let mut it = headers.get_all(IDEM).iter();
    match (it.next(), it.next()) {
        (None, _) => Ok(None),
        (Some(v), None) => v.to_str().map(Some).map_err(|_| ()),
        (Some(_), Some(_)) => Err(()),
    }
}
async fn completions<C, S>(
    State(state): State<Arc<(Routes<C>, RelayGateway<S>)>>,
    headers: HeaderMap,
    body: Bytes,
) -> Response
where
    C: supply::ports::Catalog + Send + Sync + 'static,
    S: Services<Adapter = OpenAiChat>,
{
    let Some(key) = headers
        .get(AUTHORIZATION)
        .and_then(|v| admin::bearer(v.as_bytes()))
        .and_then(|t| std::str::from_utf8(t).ok())
    else {
        return err_resp(StatusCode::UNAUTHORIZED, "unauthenticated");
    };
    let Ok(idem) = idempotency_header(&headers) else {
        return err_resp(StatusCode::BAD_REQUEST, "invalid_idempotency_key");
    };
    let (routes, gateway) = &*state;
    if let Some(model) = request_model(&body) {
        let missing = match routes.resolve(&model).await {
            Ok(_) => false,
            Err(RouteError::UnknownModel) => true,
            Err(RouteError::Storage(_)) => {
                return err_resp(StatusCode::SERVICE_UNAVAILABLE, "catalog_unavailable");
            }
        };
        if missing {
            match gateway.services().keys().authenticate(key).await {
                Ok(None) => return err_resp(StatusCode::UNAUTHORIZED, "unauthenticated"),
                Ok(Some(_)) => return err_resp(StatusCode::NOT_FOUND, "model_not_found"),
                Err(_) => {}
            }
        }
    }
    match runtime::ports::Gateway::handle(gateway, key, idem, &body).await {
        Ok(reply) => reply_resp(reply),
        Err(error) => {
            let (s, c) = error_mapping(&error);
            err_resp(s, c)
        }
    }
}
fn reply_resp(reply: Reply<ReplyBody>) -> Response {
    let st = StatusCode::from_u16(reply.status).unwrap_or(StatusCode::BAD_GATEWAY);
    let body = Body::from_stream(futures_util::stream::unfold(
        reply.body,
        |mut b| async move {
            let chunk = router::ports::ByteStream::next_chunk(&mut b).await?;
            Some((chunk.map(Bytes::from), b))
        },
    ));
    if reply.streaming {
        let h = [
            (CONTENT_TYPE, "text/event-stream"),
            (CACHE_CONTROL, "no-cache"),
        ];
        (st, h, body).into_response()
    } else {
        (st, [(CONTENT_TYPE, "application/json")], body).into_response()
    }
}
fn err_resp(status: StatusCode, code: &'static str) -> Response {
    let body = format!("{{\"code\":\"{code}\"}}");
    let mut resp = (status, [(CONTENT_TYPE, "application/json")], body).into_response();
    if status == StatusCode::UNAUTHORIZED {
        let v = HeaderValue::from_static("Bearer");
        resp.headers_mut().insert(WWW_AUTHENTICATE, v);
    }
    resp
}
const fn error_mapping<E>(error: &GatewayError<PrepareError, E>) -> (StatusCode, &'static str) {
    use self::{GatewayError as G, PrepareError as P, Rejection as R, StatusCode as S};
    match error {
        G::Rejected(R::Unauthenticated) => (S::UNAUTHORIZED, "unauthenticated"),
        G::Rejected(R::UnknownKey) => (S::UNAUTHORIZED, "unknown_key"),
        G::Rejected(R::RateLimited) => (S::TOO_MANY_REQUESTS, "rate_limited"),
        G::Rejected(R::InsufficientBalance) => (S::PAYMENT_REQUIRED, "insufficient_balance"),
        G::Rejected(R::LimitExceeded) => (S::PAYMENT_REQUIRED, "limit_exceeded"),
        G::Rejected(R::DuplicateRequest) => (S::CONFLICT, "duplicate_request"),
        G::Rejected(R::CurrencyMismatch) => (S::BAD_REQUEST, "currency_mismatch"),
        G::InvalidIdempotencyKey => (S::BAD_REQUEST, "invalid_idempotency_key"),
        G::Prepare(err @ P::ModelNotFound) => (S::NOT_FOUND, err.code()),
        G::Prepare(err) => (S::BAD_REQUEST, err.code()),
        G::PricesUnavailable => (S::SERVICE_UNAVAILABLE, "prices_unavailable"),
        G::Price(_) => (S::BAD_REQUEST, "price_error"),
        G::UnsupportedCurrency => (S::BAD_REQUEST, "unsupported_currency"),
        G::ZeroPrice => (S::INTERNAL_SERVER_ERROR, "zero_price"),
        G::Billing(_) => (S::INTERNAL_SERVER_ERROR, "billing_error"),
        G::Identity => (S::SERVICE_UNAVAILABLE, "identity_unavailable"),
        G::Storage => (S::SERVICE_UNAVAILABLE, "storage_unavailable"),
        G::Upstream => (S::BAD_GATEWAY, "upstream_error"),
        G::Internal => (S::INTERNAL_SERVER_ERROR, "internal_error"),
    }
}
#[cfg(test)]
mod tests {
    use std::time::{Duration, Instant};

    use ::billing::model::{ModelUsage, TokenUsage};
    use ::billing::{errors::BillingRejection as B, ports::Pricing};
    use ::identity::{model::RequestsPerMinute, ports::RateLimiter};
    use axum::http::{HeaderMap, HeaderValue};
    use kernel::model::{Currency, KeyId, ModelId, UnixMillis};
    use relay_gateway::{GatewayError as G, RequestIds, Spawn};
    use relay_openai::PrepareError as P;
    use runtime::errors::Rejection as R;

    use super::{error_mapping, idempotency_header, request_model, AtomicRequestIds};
    use super::{NoLimitReport, StaticPrices, TokioSpawn};

    fn c(err: &G<P, ()>, st: u16, code: &str) {
        let (got, k) = error_mapping(err);
        assert_eq!((got.as_u16(), k), (st, code));
    }
    #[test]
    fn maps_errors_headers_and_models() -> Result<(), toml::de::Error> {
        c(&R::Unauthenticated.into(), 401, "unauthenticated");
        c(&R::UnknownKey.into(), 401, "unknown_key");
        c(&R::RateLimited.into(), 429, "rate_limited");
        c(&R::InsufficientBalance.into(), 402, "insufficient_balance");
        c(&R::LimitExceeded.into(), 402, "limit_exceeded");
        c(&R::DuplicateRequest.into(), 409, "duplicate_request");
        c(&R::CurrencyMismatch.into(), 400, "currency_mismatch");
        c(&G::InvalidIdempotencyKey, 400, "invalid_idempotency_key");
        c(&G::Prepare(P::ModelNotFound), 404, "model_not_found");
        c(&G::Prepare(P::InvalidBody), 400, "invalid_request_body");
        c(&G::PricesUnavailable, 503, "prices_unavailable");
        c(&G::Price(()), 400, "price_error");
        c(&G::UnsupportedCurrency, 400, "unsupported_currency");
        c(&G::ZeroPrice, 500, "zero_price");
        c(&G::Billing(B::HoldMismatch), 500, "billing_error");
        c(&G::Identity, 503, "identity_unavailable");
        c(&G::Storage, 503, "storage_unavailable");
        c(&G::Upstream, 502, "upstream_error");
        c(&G::Internal, 500, "internal_error");
        let ok = br#"{"model":"gpt-4o","messages":[]}"#;
        assert_eq!(request_model(ok), Some(ModelId("gpt-4o".into())));
        for bad in [br#"{"model":""}"#.as_slice(), b"{}", b"{"] {
            assert_eq!(request_model(bad), None);
        }
        let mut h = HeaderMap::new();
        assert_eq!(idempotency_header(&h), Ok(None));
        h.append("idempotency-key", HeaderValue::from_static("k1"));
        assert_eq!(idempotency_header(&h), Ok(Some("k1")));
        h.append("idempotency-key", HeaderValue::from_static("k2"));
        assert_eq!(idempotency_header(&h), Err(()));
        let ids = AtomicRequestIds::default();
        assert_ne!(ids.next_id(), ids.next_id());
        let raw = "id='m'\nmax_output_tokens=8\ninput_minor=2\ncached_minor=1\noutput_minor=10";
        let p = StaticPrices::new(&[toml::from_str(raw)?]);
        let mk = |s: &str, input_tokens, cached_input_tokens, output_tokens| ModelUsage {
            model: ModelId(s.into()),
            tokens: TokenUsage {
                input_tokens,
                cached_input_tokens,
                output_tokens,
            },
        };
        let got = p
            .price(&mk("m", 10, 3, 7))
            .map(|v| (v.currency, v.minor_units));
        assert_eq!(got, Ok((Currency::Usd, 93)));
        assert!(p.price(&mk("x", 1, 0, 0)).is_err());
        assert!(p.price(&mk("m", u64::MAX, 0, 0)).is_err());
        Ok(())
    }
    #[tokio::test]
    async fn tokio_spawn_sleeps() {
        let start = Instant::now();
        TokioSpawn.sleep(Duration::from_millis(20)).await;
        assert!(start.elapsed() >= Duration::from_millis(10));
        let (k, rpm, t) = (KeyId("k".into()), RequestsPerMinute(1), UnixMillis(0));
        assert_eq!(
            NoLimitReport.admit(&k, rpm, t).await,
            Ok(::identity::model::Admission::Allowed)
        );
    }
}
