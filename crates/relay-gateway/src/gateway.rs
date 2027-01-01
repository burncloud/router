use core::fmt::Debug;
use core::time::Duration;
use std::num::{NonZeroU32, NonZeroUsize};
use std::sync::Arc;

use billing::errors::{BillingRejection, WalletError};
use billing::model::{KeyCap, ModelUsage, SellingPriceVersion};
use billing::ports::{Pricing, Quoted, Wallet};
use identity::model::{Admission, Principal, SpendLimit};
use identity::ports::{ApiKeys, RateLimiter};
use kernel::model::{
    AccountId, ChannelId, Currency, CustomerType, ModelId, Money, RequestId, UnixMillis,
};
use kernel::ports::Clock;
use router::model::{ChannelCandidate, ChannelMetrics, ModelAverages};
use router::ports::{Adapter, ChannelRanker, Upstream};
use runtime::errors::Rejection;
use runtime::events::{Fault, Stage};
use runtime::model::Reply;
use runtime::ports::{Gateway, PriceSource, Report, RequestIds, Spawn};

use crate::channel::{channel, Message, ReplyBody};
use crate::error::GatewayError;
use crate::period::checked_since;
use crate::ranker::{DefaultChannelRanker, EMPTY_AVERAGES, EMPTY_METRICS};
use crate::ratio::{UnreadableThreshold, Watch};
use crate::task::{relay, Job, PricedCandidate};

/// `Idempotency-Key` 的最大字节数。
pub const MAX_IDEMPOTENCY_KEY_LEN: usize = 255;

/// 网关运行期参数配置。
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct GatewayConfig {
    /// 后台任务和 `Reply::body` 之间最多缓存的块数。
    pub channel_capacity: NonZeroUsize,
    /// 结算或释放遇到存储失败时，连同第一次在内最多尝试的次数。用完后冻结留给对账。
    pub settle_attempts: NonZeroU32,
    /// 结算或释放失败后的重试等待间隔。
    pub retry_delay: Duration,
    /// 已决次数和读不出用量的比例。默认是 `UnreadableThreshold::DEFAULT`。
    pub unreadable_threshold: UnreadableThreshold,
}

/// 供网关按顺序尝试的单条候选渠道路由。
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct CandidateRoute {
    /// 候选上游渠道标识。
    pub channel: ChannelId,
    /// 转发到该渠道时使用的上游模型名。
    pub upstream_model: ModelId,
}

/// 发送一次上游请求时需要绑定的冻结和定价信息。
pub struct Dispatch<'a> {
    /// 客户账户。
    pub account: &'a AccountId,
    /// 该账户下的幂等标识。
    pub request: &'a RequestId,
    /// 此次冻结的凭证，不传给上游。
    pub hold: &'a billing::model::HoldId,
    /// 本次实际尝试的渠道。
    pub channel: &'a ChannelId,
    /// 本次尝试的原始计价依据。
    pub basis: &'a billing::model::PricingBasis,
    /// 向该渠道发送的模型名称。
    pub upstream_model: &'a ModelId,
}

/// 发送前记录失败与上游传输失败必须分开处理。
#[derive(Debug)]
pub enum DispatchError<E> {
    /// 本地记录失败，禁止发送与换渠。
    Storage,
    /// 已经尝试发送，按上游规则处理。
    Upstream(E),
}

/// 一次请求的实际响应或分类后的调度错误。
pub type DispatchResult<U> = Result<
    router::model::UpstreamReply<<U as Upstream>::Body>,
    DispatchError<<U as Upstream>::Error>,
>;

/// 编排用到的全部端口。实现方把各个实现放进一个结构体里交给 [`RelayGateway`]。
pub trait Services: Send + Sync + 'static {
    /// API key 鉴权与限额查询端口类型。
    type Keys: ApiKeys<Error: Debug + Send> + Sync;
    /// 速率限制端口类型。
    type Limiter: RateLimiter<Error: Debug + Send> + Sync;
    /// 请求适配与用量计量端口类型。
    type Adapter: Adapter<Error: Send, Meter: 'static> + Sync;
    /// 上游转发客户端端口类型。
    type Upstream: Upstream<Error: Debug + Send, Body: 'static> + Sync;
    /// 价格快照来源端口类型。
    type Prices: PriceSource;
    /// 钱包冻结、结算与释放端口类型。
    type Wallet: Wallet<Error: Debug + Send> + Sync;
    /// 时钟端口类型。
    type Clock: Clock + Sync;
    /// 后台异步任务派生端口类型。
    type Spawn: Spawn;
    /// 请求标识生成端口类型。
    type Ids: RequestIds;
    /// 异常与事件上报端口类型。
    type Report: Report;

    /// 返回 API key 查询端口。
    fn keys(&self) -> &Self::Keys;
    /// 返回速率限制端口。
    fn limiter(&self) -> &Self::Limiter;
    /// 返回协议适配器端口。
    fn adapter(&self) -> &Self::Adapter;
    /// 返回上游转发客户端端口。
    fn upstream(&self) -> &Self::Upstream;
    /// 返回价格快照来源端口。
    fn prices(&self) -> &Self::Prices;
    /// 返回钱包端口。
    fn wallet(&self) -> &Self::Wallet;

    /// Classify explicit policy rejections returned by a transactional wallet.
    fn quota_rejection(&self, _error: &<Self::Wallet as Wallet>::Error) -> Option<Rejection> {
        None
    }

    /// 自建模型只允许按授权上限内、可核对的完整用量扣款。其他渠道沿用原结算合同。
    fn self_hosted(&self, _model: &ModelId) -> bool {
        false
    }
    /// 在下发响应头之前识别已收到 2xx 但无法核实的完整协议结果。
    /// 请求不能重发，不透传供应商原文，保留冻结等待核对。
    fn reject_response(&self, _body: &<Self::Upstream as Upstream>::Body) -> bool {
        false
    }

    /// 已进入需等候费用确认的响应末段时，返回允许暂存的字节上限。无持久化服务默认直接转发。
    fn response_tail_limit(&self, _meter: &<Self::Adapter as Adapter>::Meter) -> Option<usize> {
        None
    }

    /// 返回尚未结束的事件所占的原始字节数和缓冲上限。无事件分帧的适配器直接转发。
    fn pending_event(&self, _meter: &<Self::Adapter as Adapter>::Meter) -> Option<(usize, usize)> {
        None
    }

    /// 按已解析的事件标记响应体的输出时间。无指标采集时无需处理。
    fn observe_chunk(
        &self,
        _body: &mut <Self::Upstream as Upstream>::Body,
        _meter: &<Self::Adapter as Adapter>::Meter,
    ) {
    }

    /// 结束一次 2xx 响应时取样。只在资金处理完成后执行返回的持久化任务。
    fn observe_response(
        &self,
        _version: &SellingPriceVersion,
        _body: &<Self::Upstream as Upstream>::Body,
        _finished: bool,
        _output_tokens: Option<u64>,
    ) -> impl core::future::Future<Output = ()> + Send + 'static + use<Self>
    where
        Self: Sized,
    {
        core::future::ready(())
    }

    /// 使用指定渠道发送一次请求。需要持久化的服务先保存原始价格和关联标识。
    ///
    /// # Errors
    /// 存储失败时停发，上游连接和超时错误由网关分类。
    fn dispatch(
        &self,
        attempt: Dispatch<'_>,
        body: Vec<u8>,
        streaming: bool,
    ) -> impl core::future::Future<Output = DispatchResult<Self::Upstream>> + Send
    where
        Self: Sized,
    {
        async move {
            self.upstream()
                .call(attempt.channel, body, streaming)
                .await
                .map_err(DispatchError::Upstream)
        }
    }

    /// 仅当渠道在派发记录写入前确定失去可用容量且尚未发送时，返回 `None` 跳过该候选。
    /// 其余情况保留 [`Self::dispatch`] 的完整结果，包括所有存储故障。
    fn dispatch_available(
        &self,
        attempt: Dispatch<'_>,
        body: Vec<u8>,
        streaming: bool,
    ) -> impl core::future::Future<Output = Option<DispatchResult<Self::Upstream>>> + Send
    where
        Self: Sized,
    {
        async move { Some(self.dispatch(attempt, body, streaming).await) }
    }

    /// 正常结束但缺少用量时，保留实际服务渠道与请求时刻的价格。无持久化能力的嵌入式实现只报告事件。
    ///
    /// # Errors
    /// 不能保存原始计价依据时返回错误，冻结仍保持未结状态。
    fn suspend_unreadable(
        &self,
        _account: &AccountId,
        _request: &RequestId,
        _hold: &billing::model::HoldId,
        _basis: &billing::model::PricingBasis,
    ) -> impl core::future::Future<Output = Result<(), String>> + Send
    where
        Self: Sized,
    {
        core::future::ready(Ok(()))
    }

    /// 在返回完整的成功响应前，向持久化服务提交费用和请求时的价格依据。
    /// 无持久化端口的嵌入式实现沿用原来的转发顺序。
    ///
    /// # Errors
    /// 要求持久化的服务无法保存费用时返回错误。上游调用不会重试，后台结算仍继续。
    fn confirm_delivery(
        &self,
        _account: &AccountId,
        _request: &RequestId,
        _hold: &billing::model::HoldId,
        _amount: Money,
        _basis: &billing::model::PricingBasis,
    ) -> impl core::future::Future<Output = Result<(), String>> + Send
    where
        Self: Sized,
    {
        core::future::ready(Ok(()))
    }
    /// 检查计量值是否可由所选持久化端口无损保存。拒绝时保留冻结并中断交付。
    fn accepts_readings(&self, _tokens: billing::model::TokenUsage) -> bool {
        true
    }

    /// 原始计量缺失时，在确认费用前记录估算来源。嵌入式内存服务默认不持久化。
    ///
    /// # Errors
    /// 缺少原始派发凭证或记录失败时保留冻结，不按估算扣费。
    fn record_estimate(
        &self,
        _account: &AccountId,
        _request: &RequestId,
        _hold: &billing::model::HoldId,
        _basis: &billing::model::PricingBasis,
        _tokens: billing::model::TokenUsage,
    ) -> impl core::future::Future<Output = Result<(), String>> + Send
    where
        Self: Sized,
    {
        core::future::ready(Ok(()))
    }

    /// 交付前一并保存实际用量。未实现明细存储的服务仍按原路径确认费用。
    ///
    /// # Errors
    /// 保存费用失败时返回错误，后台结算仍继续。
    fn confirm_metered_delivery(
        &self,
        account: &AccountId,
        request: &RequestId,
        hold: &billing::model::HoldId,
        amount: Money,
        basis: &billing::model::PricingBasis,
        _tokens: billing::model::TokenUsage,
    ) -> impl core::future::Future<Output = Result<(), String>> + Send
    where
        Self: Sized,
    {
        self.confirm_delivery(account, request, hold, amount, basis)
    }

    /// 返回时钟端口。
    fn clock(&self) -> &Self::Clock;
    /// 返回后台任务派生端口。
    fn spawner(&self) -> &Self::Spawn;
    /// 返回请求标识生成端口。
    fn ids(&self) -> &Self::Ids;
    /// 返回事件与故障上报端口。
    fn report(&self) -> &Self::Report;
    /// 返回网关运行期配置。
    fn config(&self) -> &GatewayConfig;

    /// 判断 `channel` 是否已在上游登记；未登记渠道按内部失败记 `Fault`，不调用 `Upstream::no_response`，也不发 `ChannelFailed`。
    fn channel_registered(&self, _channel: &ChannelId) -> bool {
        true
    }

    /// 返回按尝试顺序排列的候选渠道列表；未覆盖时退回单渠道 `"default"` 占位。
    fn candidate_routes(&self, model: &ModelId) -> Vec<CandidateRoute> {
        vec![CandidateRoute {
            channel: ChannelId::new(String::from("default")),
            upstream_model: model.clone(),
        }]
    }

    /// 异步列出官网模型当前已上架的候选渠道；默认委托给 [`Self::candidate_routes`]。
    fn list_routes(
        &self,
        model: &ModelId,
    ) -> impl core::future::Future<Output = Result<Vec<CandidateRoute>, String>> + Send
    where
        Self: Sized,
    {
        core::future::ready(Ok(self.candidate_routes(model)))
    }

    /// 异步查询官网模型已上架的候选渠道，区分模型不存在/已下架（`Ok(None)`）与存储失败（`Err`）；默认委托给 [`Self::list_routes`]。
    fn resolve_routes(
        &self,
        model: &ModelId,
    ) -> impl core::future::Future<Output = Result<Option<Vec<CandidateRoute>>, String>> + Send
    where
        Self: Sized,
    {
        async move { self.list_routes(model).await.map(Some) }
    }

    /// 目录确认官网模型不存在或无已上架渠道时返回的适配层错误；默认返回 `None`（退回 [`GatewayError::PricesUnavailable`]）。
    fn model_not_found_error(&self) -> Option<<Self::Adapter as Adapter>::Error> {
        None
    }

    /// 读取账户的客户类型；读取失败时返回 `Err`，默认退回 [`CustomerType::Stable`]。
    fn customer_type(
        &self,
        _account: &AccountId,
    ) -> impl core::future::Future<Output = Result<CustomerType, String>> + Send
    where
        Self: Sized,
    {
        core::future::ready(Ok(CustomerType::Stable))
    }

    /// 读取单渠道近 1 小时指标；指标表尚未建立或未知渠道时返回 [`EMPTY_METRICS`]。
    fn channel_metrics(&self, _channel: &ChannelId, _model: &ModelId) -> ChannelMetrics {
        EMPTY_METRICS
    }

    /// 读取官网模型近 1 小时渠道均值；样本不足或指标表尚未建立时返回 [`EMPTY_AVERAGES`]。
    fn model_averages(&self, _model: &ModelId) -> ModelAverages {
        EMPTY_AVERAGES
    }

    /// 读取请求时刻之前一小时的渠道样本和模型均值。未接数据库的实现沿用同步指标端口。
    ///
    /// # Errors
    /// 已装配的指标存储不可用时返回错误，不能将读取失败当作没有样本。
    fn routing_metrics(
        &self,
        model: &ModelId,
        candidates: &mut [ChannelCandidate],
        _at: UnixMillis,
    ) -> impl core::future::Future<Output = Result<ModelAverages, String>> + Send
    where
        Self: Sized,
    {
        for candidate in candidates {
            candidate.metrics = self.channel_metrics(&candidate.channel, model);
        }
        core::future::ready(Ok(self.model_averages(model)))
    }

    /// 按客户类型对已通过取价校验的候选渠道排序；默认使用 [`DefaultChannelRanker`]。
    fn rank_candidates(
        &self,
        customer: CustomerType,
        model: &ModelId,
        candidates: &[ChannelCandidate],
        averages: &ModelAverages,
    ) -> Vec<ChannelId> {
        DefaultChannelRanker.rank(customer, model, candidates, averages)
    }
}

type AdapterError<S> = <<S as Services>::Adapter as Adapter>::Error;
type PricingError<S> = <<<S as Services>::Prices as PriceSource>::Prices as Pricing>::Error;
type Failure<S> = GatewayError<AdapterError<S>, PricingError<S>>;

/// 串联鉴权、取价、冻结、上游转发与结算释放的网关编排器。
pub struct RelayGateway<S> {
    services: Arc<S>,
    watch: Arc<Watch>,
}

impl<S> Clone for RelayGateway<S> {
    fn clone(&self) -> Self {
        Self {
            services: Arc::clone(&self.services),
            watch: Arc::clone(&self.watch),
        }
    }
}

impl<S> core::fmt::Debug for RelayGateway<S> {
    fn fmt(&self, formatter: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        formatter
            .debug_struct("RelayGateway")
            .finish_non_exhaustive()
    }
}

impl<S: Services> RelayGateway<S> {
    /// 用已装配的端口集合构造网关实例。
    #[must_use]
    pub fn new(services: S) -> Self {
        let watch = Arc::new(Watch::new(services.config().unreadable_threshold));
        Self {
            services: Arc::new(services),
            watch,
        }
    }

    /// 返回底层装配的端口集合引用。
    #[must_use]
    pub fn services(&self) -> &S {
        &self.services
    }

    fn fault(&self, stage: Stage, principal: Option<&Principal>, detail: &dyn Debug) {
        self.services.report().fault(&Fault {
            stage,
            request: None,
            account: principal.map(|principal| principal.account.clone()),
            attempts: 1,
            detail: format!("{detail:?}"),
        });
    }

    async fn admit(&self, key: &str) -> Result<(Principal, Option<SpendLimit>), Failure<S>> {
        let services = &*self.services;
        let principal = match services.keys().authenticate(key).await {
            Ok(Some(principal)) => principal,
            Ok(None) => return Err(Rejection::Unauthenticated.into()),
            Err(error) => {
                self.fault(Stage::Authenticate, None, &error);
                return Err(GatewayError::Identity);
            }
        };
        let limit = match services.keys().limit(&principal.key).await {
            Ok(Some(limit)) => limit,
            Ok(None) => return Err(Rejection::UnknownKey.into()),
            Err(error) => {
                self.fault(Stage::Limit, Some(&principal), &error);
                return Err(GatewayError::Identity);
            }
        };
        if let Some(per_minute) = limit.requests_per_minute {
            let now = services.clock().now();
            match services
                .limiter()
                .admit(&principal.key, per_minute, now)
                .await
            {
                Ok(Admission::Allowed) => {}
                Ok(Admission::Throttled) => return Err(Rejection::RateLimited.into()),
                Ok(_) => return Err(GatewayError::Identity),
                Err(error) => {
                    self.fault(Stage::Admit, Some(&principal), &error);
                    return Err(GatewayError::Identity);
                }
            }
        }
        Ok((principal, limit.spend))
    }

    fn request_id(&self, idempotency_key: Option<&str>) -> Result<RequestId, Failure<S>> {
        match idempotency_key {
            None => Ok(self.services.ids().next_id()),
            Some(key) if valid_idempotency_key(key) => Ok(RequestId::new(key.to_owned())),
            Some(_) => Err(GatewayError::InvalidIdempotencyKey),
        }
    }

    async fn select_candidates(
        &self,
        principal: &Principal,
        limit: &ModelUsage,
        customer: CustomerType,
        at: UnixMillis,
    ) -> Result<(Money, Vec<PricedCandidate<S>>), Failure<S>> {
        let services = &*self.services;
        let m = &limit.model.0;
        let skip = |st, r, ch: &str| {
            let msg = format!("reason={r} channel={ch} model={m}");
            self.fault(st, Some(principal), &msg);
        };
        let routes = match services.resolve_routes(&limit.model).await {
            Ok(Some(routes)) => routes,
            Ok(None) => {
                return Err(services
                    .model_not_found_error()
                    .map_or(GatewayError::PricesUnavailable, GatewayError::Prepare));
            }
            Err(_) => {
                self.fault(
                    Stage::Prices,
                    Some(principal),
                    &format!("reason=list_routes_failed model={m}"),
                );
                return Err(GatewayError::PricesUnavailable);
            }
        };
        let mut entries = Vec::with_capacity(routes.len());
        let mut last_error: Option<Failure<S>> = None;
        for route in routes {
            let ch = &route.channel.0;
            if !services.channel_registered(&route.channel) {
                skip(Stage::Upstream, "unregistered_channel", ch);
                last_error = Some(GatewayError::Upstream);
                continue;
            }
            let Ok(prices) = services
                .prices()
                .snapshot(&route.channel, &limit.model, at)
                .await
            else {
                skip(Stage::Prices, "price_snapshot_failed", ch);
                last_error = Some(GatewayError::PricesUnavailable);
                continue;
            };
            let quoted = match prices.price(limit) {
                Ok(quoted) => quoted,
                Err(error) => {
                    skip(Stage::Prices, "pricing_failed", ch);
                    last_error = Some(GatewayError::Price(error));
                    continue;
                }
            };
            if quoted.currency != Currency::Usd || !all_usd(prices.version()) {
                skip(Stage::Prices, "unsupported_currency", ch);
                last_error = Some(GatewayError::UnsupportedCurrency);
                continue;
            }
            if quoted.minor_units == 0 || has_zero_selling(prices.version()) {
                skip(Stage::Prices, "zero_price", ch);
                last_error = Some(GatewayError::ZeroPrice);
                continue;
            }
            entries.push((
                PricedCandidate {
                    channel: route.channel,
                    upstream_model: route.upstream_model,
                    prices,
                },
                quoted,
            ));
        }
        if entries.is_empty() {
            return Err(last_error.unwrap_or(GatewayError::PricesUnavailable));
        }
        let mut inputs: Vec<_> = entries
            .iter()
            .map(|(candidate, price)| ChannelCandidate {
                channel: candidate.channel.clone(),
                price: *price,
                metrics: EMPTY_METRICS,
            })
            .collect();
        let averages = match customer {
            CustomerType::Cheapest => EMPTY_AVERAGES,
            CustomerType::Quality | CustomerType::Stable => services
                .routing_metrics(&limit.model, &mut inputs, at)
                .await
                .map_err(|error| {
                    self.fault(Stage::Upstream, Some(principal), &error);
                    GatewayError::Storage
                })?,
            _ => return Err(GatewayError::Identity),
        };
        let order = services.rank_candidates(customer, &limit.model, &inputs, &averages);
        rank_and_hold(entries, order)
    }
}

fn rank_and_hold<S: Services>(
    mut priced: Vec<(PricedCandidate<S>, Money)>,
    order: Vec<ChannelId>,
) -> Result<(Money, Vec<PricedCandidate<S>>), Failure<S>> {
    let max_minor = priced
        .iter()
        .map(|(_, price)| price.minor_units)
        .max()
        .unwrap_or(0);
    let mut ranked = Vec::with_capacity(order.len());
    for channel in order {
        if let Some(pos) = priced
            .iter()
            .position(|(candidate, _)| candidate.channel == channel)
        {
            let (candidate, _) = priced.swap_remove(pos);
            ranked.push(candidate);
        }
    }
    if ranked.is_empty() {
        return Err(GatewayError::PricesUnavailable);
    }
    let held = Money::new(Currency::Usd, max_minor);
    Ok((held, ranked))
}

fn all_usd(version: &SellingPriceVersion) -> bool {
    [
        version.cost.input,
        version.cost.cached_input,
        version.cost.output,
        version.selling.input,
        version.selling.cached_input,
        version.selling.output,
    ]
    .iter()
    .all(|money| money.currency == Currency::Usd)
}

/// 判断售价快照是否含非法的零售价项（依据 `next 0.9.0` 与 T-0068 / `pricing-postgres 0.2.0` 契约）。
///
/// - 对外售价的 `input` 或 `output` 为 0 时返回 `true`，网关必须拒绝该渠道并发 `Fault(Stage::Prices)`；
/// - 对外售价的 `cached_input` 允许为 0（T-0068 约定：表示该渠道无单独缓存折扣，计价由 [`Pricing`] 按 `input` 单价结算，不得按 0 扣费，因此不视为零价坏行）。
#[must_use]
pub const fn has_zero_selling(version: &SellingPriceVersion) -> bool {
    version.selling.input.minor_units == 0 || version.selling.output.minor_units == 0
}

fn valid_idempotency_key(key: &str) -> bool {
    !key.is_empty()
        && key.len() <= MAX_IDEMPOTENCY_KEY_LEN
        && key.bytes().all(|byte| byte.is_ascii_graphic())
}

fn hold_failure<S: Services>(
    rejection: &WalletError<<S::Wallet as Wallet>::Error>,
) -> Option<Failure<S>> {
    let WalletError::Rejected(reason) = rejection else {
        return None;
    };
    Some(match reason {
        BillingRejection::InsufficientBalance => Rejection::InsufficientBalance.into(),
        BillingRejection::LimitExceeded => Rejection::LimitExceeded.into(),
        BillingRejection::DuplicateRequest => Rejection::DuplicateRequest.into(),
        BillingRejection::CurrencyMismatch => Rejection::CurrencyMismatch.into(),
        BillingRejection::HoldNotFound
        | BillingRejection::OverdraftLimitExceeded
        | BillingRejection::AlreadySettled
        | BillingRejection::AlreadyReleased
        | BillingRejection::Unbalanced
        | BillingRejection::Overflow
        | BillingRejection::HoldMismatch
        | BillingRejection::UnsupportedCurrency => GatewayError::Billing(*reason),
        _ => return None,
    })
}

impl<S: Services> Gateway for RelayGateway<S> {
    type Error = Failure<S>;
    type Body = ReplyBody;

    async fn handle(
        &self,
        key: &str,
        idempotency_key: Option<&str>,
        body: &[u8],
    ) -> Result<Reply<ReplyBody>, Failure<S>> {
        self.handle_checked(key, Ok(idempotency_key), body, core::future::ready(Ok(())))
            .await
    }
}

impl<S: Services> RelayGateway<S> {
    /// 认证和限流后确认请求标识，读取计价时刻与客户类型，再检查入口目录。每个请求仅准入一次。
    ///
    /// # Errors
    ///
    /// 认证、限流、请求标识或客户类型检查失败时不执行入口检查。入口检查失败时不冻结、不调用上游。
    /// 其他错误沿用 [`Gateway::handle`] 的处理。
    pub async fn handle_checked<E: From<Failure<S>> + Send>(
        &self,
        key: &str,
        idempotency_key: Result<Option<&str>, E>,
        body: &[u8],
        preflight: impl core::future::Future<Output = Result<(), E>> + Send,
    ) -> Result<Reply<ReplyBody>, E> {
        self.handle_with_adapter(key, idempotency_key, body, async {
            preflight.await.map(|()| None)
        })
        .await
    }

    /// Use a request-scoped adapter from the authorized catalog after admission.
    ///
    /// # Errors
    /// Rejects the same failures as [`Self::handle_checked`] before any dispatch.
    pub async fn handle_with_adapter<E: From<Failure<S>> + Send>(
        &self,
        key: &str,
        idempotency_key: Result<Option<&str>, E>,
        body: &[u8],
        preflight: impl core::future::Future<Output = Result<Option<S::Adapter>, E>> + Send,
    ) -> Result<Reply<ReplyBody>, E> {
        self.handle_by_account(key, idempotency_key, body, |_| preflight)
            .await
    }

    /// Give the model authorization check the account already authenticated by admission.
    ///
    /// # Errors
    /// Admission or policy failure prevents holds and all dispatches.
    pub async fn handle_by_account<E, F>(
        &self,
        key: &str,
        idempotency_key: Result<Option<&str>, E>,
        body: &[u8],
        preflight: impl FnOnce(AccountId) -> F + Send,
    ) -> Result<Reply<ReplyBody>, E>
    where
        E: From<Failure<S>> + Send,
        F: core::future::Future<Output = Result<Option<S::Adapter>, E>> + Send,
    {
        self.handle_by_principal(key, idempotency_key, body, |p| preflight(p.account))
            .await
    }

    /// Run preflight with the authenticated account and key ID before any hold.
    ///
    /// # Errors
    /// Admission, pricing or policy failure prevents dispatch.
    pub async fn handle_by_principal<E, F>(
        &self,
        key: &str,
        idempotency_key: Result<Option<&str>, E>,
        body: &[u8],
        preflight: impl FnOnce(Principal) -> F + Send,
    ) -> Result<Reply<ReplyBody>, E>
    where
        E: From<Failure<S>> + Send,
        F: core::future::Future<Output = Result<Option<S::Adapter>, E>> + Send,
    {
        use CustomerType::{Cheapest, Quality, Stable};
        let (principal, spend) = self.admit(key).await?;
        let request = self.request_id(idempotency_key?)?;
        let at = self.services.clock().now();
        let cap = match spend {
            Some(limit) => Some(KeyCap::new(
                checked_since(limit.period, at).ok_or_else(|| E::from(GatewayError::Identity))?,
                limit.amount,
            )),
            None => None,
        };
        let customer = match self.services.customer_type(&principal.account).await {
            Ok(customer @ (Cheapest | Stable | Quality)) => customer,
            Ok(_) => return Err(E::from(GatewayError::Identity)),
            Err(error) => {
                self.fault(Stage::Authenticate, Some(&principal), &error);
                return Err(E::from(GatewayError::Identity));
            }
        };
        let prepared = preflight(principal.clone())
            .await?
            .as_ref()
            .unwrap_or_else(|| self.services.adapter())
            .prepare(body)
            .map_err(|err| E::from(GatewayError::Prepare(err)))?;
        self.forward(principal, cap, request, at, customer, prepared)
            .await
            .map_err(E::from)
    }

    async fn forward(
        &self,
        principal: Principal,
        cap: Option<KeyCap>,
        request: RequestId,
        at: UnixMillis,
        customer: CustomerType,
        prepared: router::model::Prepared<<S::Adapter as Adapter>::Meter>,
    ) -> Result<Reply<ReplyBody>, Failure<S>> {
        let services = &*self.services;
        let (held, candidates) = self
            .select_candidates(&principal, &prepared.limit, customer, at)
            .await?;
        let account: &AccountId = &principal.account;
        let hold_id = match services
            .wallet()
            .hold(account, &request, &principal.key, cap, held)
            .await
        {
            Ok(hold_id) => hold_id,
            Err(error) => {
                if let Some(failure) = hold_failure::<S>(&error) {
                    return Err(failure);
                }
                if let WalletError::Storage(cause) = &error {
                    if let Some(rejection) = services.quota_rejection(cause) {
                        return Err(rejection.into());
                    }
                }
                self.fault(Stage::Hold, Some(&principal), &error);
                return Err(GatewayError::Storage);
            }
        };
        let (sender, mut receiver) = channel(services.config().channel_capacity);
        let streaming = prepared.streaming;
        services.spawner().spawn(relay(
            Arc::clone(&self.services),
            Arc::clone(&self.watch),
            Job {
                principal,
                request,
                hold_id,
                held,
                model: prepared.limit.model,
                token_limit: prepared.limit.tokens,
                customer,
                at,
                upstream_body: prepared.upstream_body,
                streaming,
                meter: prepared.meter,
                candidates,
            },
            sender,
        ));
        match receiver.recv().await {
            Some(Message::Head(status)) => Ok(Reply {
                status,
                streaming,
                body: ReplyBody::new(receiver),
            }),
            Some(Message::Failed) => Err(GatewayError::Upstream),
            Some(Message::Chunk(_) | Message::Broken) | None => Err(GatewayError::Internal),
        }
    }
}
