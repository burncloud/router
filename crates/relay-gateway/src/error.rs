use billing::errors::BillingRejection;
use runtime::errors::Rejection;

/// `A` 是 `Adapter::Error`，`P` 是价格快照的 `Pricing::Error`。
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum GatewayError<A, P> {
    /// 请求被鉴权、限流或前置业务规则拒绝。
    #[error("request rejected: {0:?}")]
    Rejected(Rejection),
    /// `Idempotency-Key` 格式不合法或超出长度上限。
    #[error("invalid idempotency key")]
    InvalidIdempotencyKey,
    /// 请求体校验或协议适配预处理失败。
    #[error("request cannot be prepared")]
    Prepare(A),
    /// 无法获取可用渠道或价格快照。
    #[error("prices are unavailable")]
    PricesUnavailable,
    /// 按价格快照计价失败。
    #[error("request cannot be priced")]
    Price(P),
    /// 价格快照使用的币种不受当前网关支持。
    #[error("price currency is not USD")]
    UnsupportedCurrency,
    /// 价格快照存在非法的零售价。
    #[error("price is zero")]
    ZeroPrice,
    /// 钱包冻结请求被计费规则拒绝。
    #[error("hold rejected: {0:?}")]
    Billing(BillingRejection),
    /// 密钥或客户身份存储访问失败。
    #[error("identity storage failed")]
    Identity,
    /// 钱包存储访问失败。
    #[error("wallet storage failed")]
    Storage,
    /// 在收到上游响应头之前上游调用失败。
    #[error("upstream failed before headers")]
    Upstream,
    /// 后台转发任务异常结束，未产出响应头。
    #[error("relay task ended without a reply")]
    Internal,
}

impl<A, P> From<Rejection> for GatewayError<A, P> {
    fn from(rejection: Rejection) -> Self {
        Self::Rejected(rejection)
    }
}
