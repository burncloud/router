#![forbid(unsafe_code)]
//! 运营管理接口的 HTTP 契约：路径、请求与响应类型、错误码。
//!
//! `/admin/v1/` 下的路径认运营凭证，不认客户 API key。本 crate 不鉴权、不接路由、不写处理器。
use billing::errors::{FundingError, FundingRejection};
use billing::model::{Credited, Opened};
use identity::errors::{KeyLifecycleError, KeyLifecycleRejection};
use identity::model::{IssuedKey, KeyPlaintext};
use kernel::model::{AccountId, CreditId, Currency, KeyId, Money, SignedMoney};
use serde::{Deserialize, Serialize};
/// 方法与路径模板。
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct Route {
    /// HTTP 请求方法。
    pub method: &'static str,
    /// HTTP 路径模板。
    pub path: &'static str,
}
mod paths {
    use super::Route;
    /// `POST /admin/v1/accounts`。按账户和币种开户。
    pub const OPEN_ACCOUNT: Route = Route {
        method: "POST",
        path: "/admin/v1/accounts",
    };
    /// `POST /admin/v1/credits`。按 `CreditId` 入账。
    pub const CREDIT: Route = Route {
        method: "POST",
        path: "/admin/v1/credits",
    };
    /// `POST /admin/v1/keys`。发 key，明文只在响应里出现一次。
    pub const ISSUE_KEY: Route = Route {
        method: "POST",
        path: "/admin/v1/keys",
    };
    /// `POST /admin/v1/keys/revoke`。按 `KeyId` 吊销。没有 enable。
    pub const REVOKE_KEY: Route = Route {
        method: "POST",
        path: "/admin/v1/keys/revoke",
    };
    /// `POST /admin/v1/keys/disable`。按 `KeyId` 禁用。没有 enable，也不另分已吊销和已禁用。
    pub const DISABLE_KEY: Route = Route {
        method: "POST",
        path: "/admin/v1/keys/disable",
    };
    /// `POST /admin/v1/balances`。运营代查余额。
    pub const BALANCE: Route = Route {
        method: "POST",
        path: "/admin/v1/balances",
    };
    /// `POST /admin/v1/usage`。运营代查用量合计。
    pub const USAGE: Route = Route {
        method: "POST",
        path: "/admin/v1/usage",
    };
    /// `POST /admin/v1/holds`。列出挂起冻结，不带截止时间。
    pub const LIST_HOLDS: Route = Route {
        method: "POST",
        path: "/admin/v1/holds",
    };
    /// `POST /admin/v1/holds/settle`。带 `HoldId` 显式结算。
    pub const SETTLE_HOLD: Route = Route {
        method: "POST",
        path: "/admin/v1/holds/settle",
    };
    /// `POST /admin/v1/holds/release`。带 `HoldId` 显式释放。
    pub const RELEASE_HOLD: Route = Route {
        method: "POST",
        path: "/admin/v1/holds/release",
    };
    /// `POST /admin/v1/ledger`。按账户和时间范围查账单。
    pub const LEDGER: Route = Route {
        method: "POST",
        path: "/admin/v1/ledger",
    };
    /// `POST /admin/v1/ledger/export`。导出同一批账本行，目前只支持 JSON。
    pub const EXPORT_LEDGER: Route = Route {
        method: "POST",
        path: "/admin/v1/ledger/export",
    };
    /// `POST /admin/v1/upstream-checks`。启动与上游账单逐笔核对的一次运行。
    pub const START_UPSTREAM_CHECK: Route = Route {
        method: "POST",
        path: "/admin/v1/upstream-checks",
    };
    /// `POST /admin/v1/upstream-checks/lookup`。按运行标识查询核对结果。
    pub const LOOKUP_UPSTREAM_CHECK: Route = Route {
        method: "POST",
        path: "/admin/v1/upstream-checks/lookup",
    };
    /// `POST /admin/v1/price-reviews`。列出待确认新价。
    pub const LIST_PRICE_REVIEWS: Route = Route {
        method: "POST",
        path: "/admin/v1/price-reviews",
    };
    /// `POST /admin/v1/price-reviews/confirm`。确认一条待确认新价。
    pub const CONFIRM_PRICE_REVIEW: Route = Route {
        method: "POST",
        path: "/admin/v1/price-reviews/confirm",
    };
    /// `POST /admin/v1/price-reviews/reject`。驳回一条待确认新价。
    pub const REJECT_PRICE_REVIEW: Route = Route {
        method: "POST",
        path: "/admin/v1/price-reviews/reject",
    };
    /// `POST /admin/v1/catalog`。写入模型目录（上架或下架，存在则覆盖）。
    pub const UPSERT_CATALOG: Route = Route {
        method: "POST",
        path: "/admin/v1/catalog",
    };
}
/// `POST /admin/v1/balances`。运营代查余额。
pub use paths::BALANCE;
/// `POST /admin/v1/price-reviews/confirm`。确认一条待确认新价。
pub use paths::CONFIRM_PRICE_REVIEW;
/// `POST /admin/v1/credits`。按 `CreditId` 入账。
pub use paths::CREDIT;
/// `POST /admin/v1/keys/disable`。按 `KeyId` 禁用。没有 enable，也不另分已吊销和已禁用。
pub use paths::DISABLE_KEY;
/// `POST /admin/v1/ledger/export`。导出同一批账本行，目前只支持 JSON。
pub use paths::EXPORT_LEDGER;
/// `POST /admin/v1/keys`。发 key，明文只在响应里出现一次。
pub use paths::ISSUE_KEY;
/// `POST /admin/v1/ledger`。按账户和时间范围查账单。
pub use paths::LEDGER;
/// `POST /admin/v1/holds`。列出挂起冻结，不带截止时间。
pub use paths::LIST_HOLDS;
/// `POST /admin/v1/price-reviews`。列出待确认新价。
pub use paths::LIST_PRICE_REVIEWS;
/// `POST /admin/v1/upstream-checks/lookup`。按运行标识查询核对结果。
pub use paths::LOOKUP_UPSTREAM_CHECK;
/// `POST /admin/v1/accounts`。按账户和币种开户。
pub use paths::OPEN_ACCOUNT;
/// `POST /admin/v1/price-reviews/reject`。驳回一条待确认新价。
pub use paths::REJECT_PRICE_REVIEW;
/// `POST /admin/v1/holds/release`。带 `HoldId` 显式释放。
pub use paths::RELEASE_HOLD;
/// `POST /admin/v1/keys/revoke`。按 `KeyId` 吊销。没有 enable。
pub use paths::REVOKE_KEY;
/// `POST /admin/v1/holds/settle`。带 `HoldId` 显式结算。
pub use paths::SETTLE_HOLD;
/// `POST /admin/v1/upstream-checks`。启动与上游账单逐笔核对的一次运行。
pub use paths::START_UPSTREAM_CHECK;
/// `POST /admin/v1/catalog`。写入模型目录（上架或下架，存在则覆盖）。
pub use paths::UPSERT_CATALOG;
/// `POST /admin/v1/usage`。运营代查用量合计。
pub use paths::USAGE;
/// 线上币种，只有 `Currency` 的 `USD` 与 `CNY`。实现不接受时对应 `FundingRejection::UnsupportedCurrency`。
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum CurrencyCode {
    /// 美元（`USD`）。
    #[serde(rename = "USD")]
    Usd,
    /// 人民币（`CNY`）。
    #[serde(rename = "CNY")]
    Cny,
}
impl From<CurrencyCode> for Currency {
    fn from(code: CurrencyCode) -> Self {
        match code {
            CurrencyCode::Usd => Self::Usd,
            CurrencyCode::Cny => Self::Cny,
        }
    }
}
/// 金额，使用 `10^-9` 纳单位的整数最小单位（1 主单位 = `1_000_000_000`，对齐 `kernel::model::MINOR_UNITS_PER_MAJOR`，不是美分或分），不用浮点。0 可以表示余额；入账的 0 是 `ErrorCode::ZeroAmount`。
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct MoneyWire {
    /// 金额所属币种。
    pub currency: CurrencyCode,
    /// 金额数量，单位为 `10^-9` 纳单位（1 主单位 = `1_000_000_000`）。
    pub minor_units: u64,
}
impl From<MoneyWire> for Money {
    fn from(value: MoneyWire) -> Self {
        Self {
            currency: value.currency.into(),
            minor_units: value.minor_units,
        }
    }
}
/// 带符号金额，用于账户余额等允许小额负数的查询响应，单位为 `10^-9` 纳单位，展示真实负数不截断为 0。
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SignedMoneyWire {
    /// 金额所属币种。
    pub currency: CurrencyCode,
    /// 带符号金额数量，单位为 `10^-9` 纳单位（1 主单位 = `1_000_000_000`）。
    pub minor_units: i64,
}
impl From<SignedMoneyWire> for SignedMoney {
    fn from(value: SignedMoneyWire) -> Self {
        Self {
            currency: value.currency.into(),
            minor_units: value.minor_units,
        }
    }
}
/// 账户标识。是否为空与 `AccountId` 一致，入口不另加规则。
#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(transparent)]
pub struct AccountWire(pub String);
impl From<AccountWire> for AccountId {
    fn from(value: AccountWire) -> Self {
        Self(value.0)
    }
}
/// 入账单号。空字符串转成 `CreditId` 时拒绝。
#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(transparent)]
pub struct CreditIdWire(pub String);
impl CreditIdWire {
    /// # Errors
    /// 单号为空时返回 `ErrorCode::EmptyCreditId`。
    pub fn to_credit(self) -> Result<CreditId, ErrorCode> {
        if self.0.is_empty() {
            Err(ErrorCode::EmptyCreditId)
        } else {
            Ok(CreditId(self.0))
        }
    }
}
/// `KeyId` 的线上形式。
#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(transparent)]
pub struct KeyIdWire(pub String);
impl From<KeyId> for KeyIdWire {
    fn from(value: KeyId) -> Self {
        Self(value.0)
    }
}
macro_rules! error_codes {
    ($($name:ident => $status:literal, $msg:literal;)*) => {
        /// 与 `FundingRejection` 同名的变体一一对应。`Storage` 是存储失败。`Unauthorized` 是没有有效运营凭证（401）。枚举不封闭，后续层可以再加变体。
        #[non_exhaustive]
        #[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize, thiserror::Error)]
        #[serde(rename_all = "snake_case")]
        pub enum ErrorCode {
            $(#[doc = $msg] #[error($msg)] $name,)*
            /// 账户不存在或不可用。
            #[error("account unavailable")] AccountUnavailable,
            /// 底层存储操作失败。
            #[error("storage failed")] Storage,
            /// 未找到对应的 API key。
            #[error("unknown key")] UnknownKey,
            /// API key 已处于停用状态。
            #[error("already inactive")] AlreadyInactive,
            /// 账户可用余额不足。
            #[error("insufficient balance")] InsufficientBalance,
            /// 请求标识重复。
            #[error("duplicate request")] DuplicateRequest,
            /// 超出该 API key 的消费限额。
            #[error("limit exceeded")] LimitExceeded,
            /// 币种与账户币种不一致。
            #[error("currency mismatch")] CurrencyMismatch,
            /// 未找到对应的冻结记录。
            #[error("hold not found")] HoldNotFound,
            /// 超出透支上限。
            #[error("overdraft limit exceeded")] OverdraftLimitExceeded,
            /// 该冻结记录已完成结算。
            #[error("already settled")] AlreadySettled,
            /// 该冻结记录已释放。
            #[error("already released")] AlreadyReleased,
            /// 账本借贷分录不平衡。
            #[error("unbalanced")] Unbalanced,
            /// 冻结记录与请求信息不匹配。
            #[error("hold mismatch")] HoldMismatch,
            /// 该冻结当前未处于挂起状态。
            #[error("not suspended")] NotSuspended,
            /// 对该挂起冻结执行了不允许的动作。
            #[error("wrong action")] WrongAction,
            /// 显式结算金额与挂起记录中的金额不一致。
            #[error("amount changed")] AmountChanged,
            /// 显式结算缺少可用报价。
            #[error("missing price")] MissingPrice,
            /// 显式结算报价为 0。
            #[error("zero price")] ZeroPrice,
            /// 缺少或未提供有效的运营凭证。
            #[error("unauthorized")] Unauthorized,
        }
        impl ErrorCode {
            /// 业务拒绝是 4xx，存储失败是 5xx。
            #[must_use]
            #[allow(clippy::match_same_arms, reason = "每个错误码一行，状态码由测试锁住")]
            pub const fn status(self) -> u16 {
                match self {
                    $(Self::$name => $status,)*
                    Self::AccountUnavailable | Self::UnknownKey | Self::HoldNotFound | Self::NotSuspended => 404,
                    Self::AlreadyInactive | Self::DuplicateRequest | Self::AlreadySettled | Self::AlreadyReleased
                        | Self::HoldMismatch | Self::WrongAction | Self::AmountChanged => 409,
                    Self::InsufficientBalance | Self::LimitExceeded | Self::CurrencyMismatch
                        | Self::OverdraftLimitExceeded | Self::Unbalanced | Self::MissingPrice | Self::ZeroPrice => 422,
                    Self::Storage => 500,
                    Self::Unauthorized => 401,
                }
            }
        }
        impl From<FundingRejection> for ErrorCode {
            fn from(rejection: FundingRejection) -> Self {
                match rejection {
                    $(FundingRejection::$name => Self::$name,)*
                }
            }
        }
    };
}
error_codes! {
    UnsupportedCurrency => 422, "unsupported currency";
    EmptyCreditId => 400, "empty credit id";
    ZeroAmount => 400, "zero amount";
    NotOpened => 404, "account is not open";
    ConflictingCredit => 409, "conflicting credit";
    Overflow => 422, "amount overflow";
}
impl ErrorCode {
    /// 发 key、吊销和禁用的拒绝。不区分已吊销和已禁用，也没有 enable。
    #[must_use]
    pub const fn from_issue(rejection: KeyLifecycleRejection) -> Self {
        match rejection {
            KeyLifecycleRejection::AccountUnavailable => Self::AccountUnavailable,
            KeyLifecycleRejection::UnknownKey => Self::UnknownKey,
            KeyLifecycleRejection::AlreadyInactive => Self::AlreadyInactive,
        }
    }
}
impl<E> From<FundingError<E>> for ErrorCode {
    fn from(error: FundingError<E>) -> Self {
        match error {
            FundingError::Rejected(rejection) => Self::from(rejection),
            FundingError::Storage(_) => Self::Storage,
        }
    }
}
impl<E> From<KeyLifecycleError<E>> for ErrorCode {
    fn from(error: KeyLifecycleError<E>) -> Self {
        match error {
            KeyLifecycleError::Rejected(rejection) => Self::from_issue(rejection),
            KeyLifecycleError::Storage(_) => Self::Storage,
        }
    }
}
/// 错误正文只放错误码。
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ErrorBody {
    /// 对应的错误码。
    pub code: ErrorCode,
}
/// 开户请求。没有付款渠道、支付单号或注册字段。
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct OpenAccountRequest {
    /// 待开户的账户标识。
    pub account: AccountWire,
    /// 开户币种。
    pub currency: CurrencyCode,
}
impl OpenAccountRequest {
    /// 转成 `Funding::open_account` 的账户和币种。
    #[must_use]
    pub fn into_parts(self) -> (AccountId, Currency) {
        (self.account.into(), self.currency.into())
    }
}
/// 入账请求。金额是 `10^-9` 纳单位的整数最小单位。同一 `CreditId` 同金额表示已入账，不同金额拒绝。入账和账本行只插入，不改已有行。币种用 `Currency`，不写死只收 `USD`。
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CreditRequest {
    /// 入账目标账户标识。
    pub account: AccountWire,
    /// 幂等入账单号。
    pub credit_id: CreditIdWire,
    /// 入账金额与币种。
    pub amount: MoneyWire,
}
impl CreditRequest {
    /// # Errors
    /// 单号为空时返回 `ErrorCode::EmptyCreditId`。金额为 0 时返回 `ErrorCode::ZeroAmount`。
    pub fn into_parts(self) -> Result<(AccountId, CreditId, Money), ErrorCode> {
        let credit = self.credit_id.to_credit()?;
        if self.amount.minor_units == 0 {
            return Err(ErrorCode::ZeroAmount);
        }
        Ok((self.account.into(), credit, self.amount.into()))
    }
}
macro_rules! outcome_response {
    ($enum_name:ident, $resp:ident, $src:ident, $doc:literal, $($var:ident),+ $(,)?) => {
        #[doc = $doc]
        #[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
        #[serde(rename_all = "snake_case")]
        pub enum $enum_name { $(#[doc = stringify!($var)] $var,)+ }
        /// 操作结果响应。
        #[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
        #[serde(deny_unknown_fields)]
        pub struct $resp {
            /// 本次操作的结果状态。
            pub outcome: $enum_name,
        }
        impl TryFrom<$src> for $resp {
            type Error = ErrorCode;
            fn try_from(value: $src) -> Result<Self, Self::Error> {
                Ok(Self { outcome: match value { $($src::$var => $enum_name::$var,)+ } })
            }
        }
    };
}
outcome_response!(
    OpenedOutcome,
    OpenAccountResponse,
    Opened,
    "首次开户是 `Created`。同一账户同一币种再开是 `AlreadyOpen`，余额不变，也不写账本行。",
    Created,
    AlreadyOpen
);
outcome_response!(CreditedOutcome, CreditResponse, Credited, "首次入账是 `Applied`。同一账户、同一 `CreditId`、同一金额再入是 `AlreadyApplied`，不再追加分录。", Applied, AlreadyApplied);
/// 禁用、吊销请求及成功回执。只传密钥标识。
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct DeactivateKey {
    /// 待停用的密钥编号。
    pub key_id: KeyIdWire,
}
/// 发 key 的请求，只含账户。
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct IssueKeyRequest {
    /// 申请签发 API key 的账户标识。
    pub account: AccountWire,
}
impl From<IssueKeyRequest> for AccountId {
    fn from(request: IssueKeyRequest) -> Self {
        request.account.into()
    }
}
/// 一次性明文。故意不实现 `Debug`。
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(transparent)]
#[allow(missing_debug_implementations, reason = "明文不能进 Debug")]
pub struct Plaintext(String);
impl From<KeyPlaintext> for Plaintext {
    fn from(value: KeyPlaintext) -> Self {
        Self(value.0)
    }
}
/// 发 key 的响应：`KeyId`、一次性明文、展示用前缀。故意不实现 `Debug`。明文只在 `plaintext`。
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
#[allow(missing_debug_implementations, reason = "明文不能进 Debug")]
pub struct IssueKeyResponse {
    /// 新签发的 API key 标识。
    pub key_id: KeyIdWire,
    /// 仅在签发响应中返回一次的密钥明文。
    pub plaintext: Plaintext,
    /// 用于界面展示的密钥前缀。
    pub prefix: String,
}
/// 目录中模型的上架状态。
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum CatalogStatusWire {
    /// 已上架，可供路由与 `/v1/models` 返回。
    Listed,
    /// 已下架，不参与路由与 `/v1/models`。
    Delisted,
}
/// 写入模型目录项（上架或下架）的请求，按 `model` 和 `channel` 原文插入或覆盖。
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct UpsertCatalogRequest {
    /// 模型标识原文。
    pub model: String,
    /// 目标渠道标识原文。
    pub channel: String,
    /// 目标上架状态（`listed` 或 `delisted`）。
    pub status: CatalogStatusWire,
    /// 最大输出 token 数（必须大于 0）。
    pub max_output_tokens: u64,
}
/// 写入模型目录项后的响应，回显目录记录与服务端时间戳（Unix 毫秒）。
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct UpsertCatalogResponse {
    /// 模型标识原文。
    pub model: String,
    /// 目标渠道标识原文。
    pub channel: String,
    /// 写入后的上架状态。
    pub status: CatalogStatusWire,
    /// 写入后的最大输出 token 数。
    pub max_output_tokens: u64,
    /// 服务端写入时的 Unix 毫秒时间戳。
    pub updated_at: u64,
}
mod ops;
mod review;
pub use ops::model::{
    BalanceRequest, BalanceResponse, HoldWire, KeyStateRequest, KeyStateResponse, ListHoldsRequest,
    ListHoldsResponse, QuoteWire, ReleaseHoldRequest, ReleaseHoldResponse, SettleHoldRequest,
    SettleHoldResponse, SuspendedWire, UsageRequest, UsageResponse,
};
pub use review::model::{
    DifferenceItem, DifferenceState, EntryRefWire, ExportFormat, ExportLedgerRequest,
    ExportLedgerResponse, LedgerAccountWire, LedgerDirection, LedgerLine, LedgerQuery,
    LedgerResponse, LookupUpstreamCheck, PriceReview, PriceReviewAction, PriceReviewList,
    ReviewState, StartUpstreamCheck, UpstreamCheck,
};
impl From<IssuedKey> for IssueKeyResponse {
    fn from(value: IssuedKey) -> Self {
        Self {
            key_id: value.key.into(),
            plaintext: value.plaintext.into(),
            prefix: value.prefix.0,
        }
    }
}
/// 按账户查询和设置客户类型的运营接口。
pub mod customer;
/// 按密钥替换限额的运营接口。
pub mod limits;
