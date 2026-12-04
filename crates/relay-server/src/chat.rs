//! `OpenAI` `POST /v1/chat/completions` 路由装配：按 [`Routes`] 查真实目录，再交给 [`RelayGateway`]、[`OpenAiChat`] 与 [`HttpUpstream`] 转发与结算。

use std::{
    fmt,
    future::Future,
    num::{NonZeroU32, NonZeroUsize},
    sync::{
        atomic::{AtomicU64, Ordering},
        Arc,
    },
    time::Duration,
};

use ::identity::{
    model::{KeyLimit, Principal},
    ports::{ApiKeys, RateLimiter},
};
use axum::{
    body::{Body, Bytes},
    extract::State,
    http::{
        header::{AUTHORIZATION, CACHE_CONTROL, CONTENT_TYPE, WWW_AUTHENTICATE},
        HeaderMap, StatusCode,
    },
    response::{IntoResponse, Response},
    routing::post,
    Router,
};
use billing_postgres::PostgresWallet;
use futures_util::stream;
use kernel::{
    model::{KeyId, ModelId, RequestId},
    ports::Clock,
};
use relay_gateway::{
    GatewayConfig, GatewayError, PriceSource, RelayGateway, ReplyBody, Report, RequestIds,
    Services, Spawn, UnreadableThreshold,
};
use relay_http::HttpUpstream;
use relay_openai::{OpenAiChat, PrepareError};
use router::ports::ByteStream;
use runtime::{errors::Rejection, model::Reply, ports::Gateway};
use serde::Deserialize;
use supply::ports::Catalog;

use crate::{
    admin,
    billing::SystemClock,
    catalog::{RouteError, Routes},
    identity::KeyService,
};

/// `OpenAI` chat completions 接口路径。
pub const CHAT_COMPLETIONS_PATH: &str = "/v1/chat/completions";

const IDEM: &str = "idempotency-key";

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
        let prefix = format!("req-{}-{}", SystemClock.now().0, std::process::id());
        Self(prefix, AtomicU64::new(1))
    }
}
impl Default for AtomicRequestIds {
    fn default() -> Self {
        Self::new()
    }
}
impl RequestIds for AtomicRequestIds {
    fn next_id(&self) -> RequestId {
        let seq = self.1.fetch_add(1, Ordering::Relaxed);
        RequestId(format!("{}-{seq}", self.0))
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
    clock: SystemClock,
    spawner: TokioSpawn,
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
            unreadable_threshold: UnreadableThreshold::DEFAULT,
        };
        Self {
            keys: ChatKeys(keys),
            limiter,
            adapter,
            upstream,
            prices,
            wallet,
            clock: SystemClock,
            spawner: TokioSpawn,
            ids: AtomicRequestIds::new(),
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
    fn keys(&self) -> &Self::Keys {
        &self.keys
    }
    fn limiter(&self) -> &Self::Limiter {
        &self.limiter
    }
    fn adapter(&self) -> &Self::Adapter {
        &self.adapter
    }
    fn upstream(&self) -> &Self::Upstream {
        &self.upstream
    }
    fn prices(&self) -> &Self::Prices {
        &self.prices
    }
    fn wallet(&self) -> &Self::Wallet {
        &self.wallet
    }
    fn clock(&self) -> &Self::Clock {
        &self.clock
    }
    fn spawner(&self) -> &Self::Spawn {
        &self.spawner
    }
    fn ids(&self) -> &Self::Ids {
        &self.ids
    }
    fn report(&self) -> &Self::Report {
        &self.report
    }
    fn config(&self) -> &GatewayConfig {
        &self.config
    }
}

type Shared<C, S> = Arc<(Routes<C>, RelayGateway<S>)>;
pub(crate) fn routes<C, S>(routes: Routes<C>, gateway: RelayGateway<S>) -> Router
where
    C: Catalog + Send + Sync + 'static,
    S: Services<Adapter = OpenAiChat>,
{
    Router::new()
        .route(CHAT_COMPLETIONS_PATH, post(completions::<C, S>))
        .with_state(Arc::new((routes, gateway)))
}
#[derive(Deserialize)]
struct ModelField {
    model: String,
}
fn request_model(body: &[u8]) -> Option<ModelId> {
    let parsed: ModelField = serde_json::from_slice(body).ok()?;
    (!parsed.model.is_empty()).then_some(ModelId(parsed.model))
}
fn idempotency_header(headers: &HeaderMap) -> Result<Option<&str>, ()> {
    let mut values = headers.get_all(IDEM).iter();
    let Some(first) = values.next() else {
        return Ok(None);
    };
    if values.next().is_some() {
        return Err(());
    }
    first.to_str().map(Some).map_err(|_| ())
}
async fn completions<C, S>(
    State(state): State<Shared<C, S>>,
    headers: HeaderMap,
    body: Bytes,
) -> Response
where
    C: Catalog + Send + Sync + 'static,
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
    match gateway.handle(key, idem, &body).await {
        Ok(reply) => reply_resp(reply),
        Err(error) => {
            let (status, code) = error_mapping(&error);
            err_resp(status, code)
        }
    }
}
fn reply_resp(reply: Reply<ReplyBody>) -> Response {
    let status = StatusCode::from_u16(reply.status).unwrap_or(StatusCode::BAD_GATEWAY);
    let body = Body::from_stream(stream::unfold(reply.body, |mut b| async move {
        Some((b.next_chunk().await?.map(Bytes::from), b))
    }));
    if reply.streaming {
        let h = [
            (CONTENT_TYPE, "text/event-stream"),
            (CACHE_CONTROL, "no-cache"),
        ];
        (status, h, body).into_response()
    } else {
        (status, [(CONTENT_TYPE, "application/json")], body).into_response()
    }
}
fn err_resp(status: StatusCode, code: &'static str) -> Response {
    let body = format!("{{\"code\":\"{code}\"}}");
    let mut resp = (status, [(CONTENT_TYPE, "application/json")], body).into_response();
    if status == StatusCode::UNAUTHORIZED {
        resp.headers_mut().insert(
            WWW_AUTHENTICATE,
            axum::http::HeaderValue::from_static("Bearer"),
        );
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

    use ::billing::errors::BillingRejection as B;
    use axum::http::{HeaderMap, HeaderValue};
    use kernel::model::ModelId;
    use relay_gateway::{GatewayError as G, RequestIds, Spawn};
    use relay_openai::PrepareError as P;
    use runtime::errors::Rejection as R;

    use super::{error_mapping, idempotency_header, request_model, AtomicRequestIds, TokioSpawn};

    fn c(err: &G<P, ()>, st: u16, code: &str) {
        let (got, k) = error_mapping(err);
        assert_eq!((got.as_u16(), k), (st, code));
    }
    #[test]
    fn maps_errors_headers_and_models() {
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
    }
    #[tokio::test]
    async fn tokio_spawn_sleeps() {
        let start = Instant::now();
        TokioSpawn.sleep(Duration::from_millis(20)).await;
        assert!(start.elapsed() >= Duration::from_millis(10));
    }
}
