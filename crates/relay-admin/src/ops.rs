pub mod model {
    use crate::{AccountWire, CurrencyCode, ErrorCode, KeyIdWire, MoneyWire, SignedMoneyWire};
    use billing::errors::{BillingRejection, WalletError};
    use billing::model::{HoldId, PendingHold};
    use kernel::model::{AccountId, Currency, KeyId, Money, RequestId, SignedMoney, UnixMillis};
    use runtime::errors::ReconcileError;
    use runtime::model::{ReconcileQuote, Suspended};
    use serde::{Deserialize, Serialize};
    impl TryFrom<Currency> for CurrencyCode {
        type Error = ErrorCode;
        fn try_from(currency: Currency) -> Result<Self, Self::Error> {
            Ok(match currency {
                Currency::Usd => Self::Usd,
                Currency::Cny => Self::Cny,
                _ => return Err(ErrorCode::UnsupportedCurrency),
            })
        }
    }
    impl TryFrom<Money> for MoneyWire {
        type Error = ErrorCode;
        fn try_from(value: Money) -> Result<Self, Self::Error> {
            Ok(Self {
                currency: value.currency.try_into()?,
                minor_units: value.minor_units,
            })
        }
    }
    impl TryFrom<SignedMoney> for SignedMoneyWire {
        type Error = ErrorCode;
        fn try_from(value: SignedMoney) -> Result<Self, Self::Error> {
            Ok(Self {
                currency: value.currency.try_into()?,
                minor_units: value.minor_units,
            })
        }
    }
    impl From<AccountId> for AccountWire {
        fn from(value: AccountId) -> Self {
            Self(value.0)
        }
    }
    impl From<KeyIdWire> for KeyId {
        fn from(value: KeyIdWire) -> Self {
            Self::new(value.0)
        }
    }
    impl From<BillingRejection> for ErrorCode {
        fn from(rejection: BillingRejection) -> Self {
            match rejection {
                BillingRejection::InsufficientBalance => Self::InsufficientBalance,
                BillingRejection::DuplicateRequest => Self::DuplicateRequest,
                BillingRejection::LimitExceeded => Self::LimitExceeded,
                BillingRejection::CurrencyMismatch => Self::CurrencyMismatch,
                BillingRejection::HoldNotFound => Self::HoldNotFound,
                BillingRejection::OverdraftLimitExceeded => Self::OverdraftLimitExceeded,
                BillingRejection::AlreadySettled => Self::AlreadySettled,
                BillingRejection::AlreadyReleased => Self::AlreadyReleased,
                BillingRejection::Unbalanced => Self::Unbalanced,
                BillingRejection::Overflow => Self::Overflow,
                BillingRejection::HoldMismatch => Self::HoldMismatch,
                BillingRejection::UnsupportedCurrency => Self::UnsupportedCurrency,
                _ => Self::Storage,
            }
        }
    }
    impl<E> From<WalletError<E>> for ErrorCode {
        fn from(error: WalletError<E>) -> Self {
            if let WalletError::Rejected(rejection) = error {
                Self::from(rejection)
            } else {
                Self::Storage
            }
        }
    }
    impl<E> From<ReconcileError<E>> for ErrorCode {
        fn from(error: ReconcileError<E>) -> Self {
            match error {
                ReconcileError::NotSuspended => Self::NotSuspended,
                ReconcileError::WrongAction => Self::WrongAction,
                ReconcileError::AmountChanged => Self::AmountChanged,
                ReconcileError::MissingPrice => Self::MissingPrice,
                ReconcileError::ZeroPrice => Self::ZeroPrice,
                ReconcileError::Wallet(inner) => Self::from(inner),
            }
        }
    }
    /// 吊销或禁用的请求。两条路径共用，不表示两种停用可以互换之后再启用。
    #[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
    #[serde(deny_unknown_fields)]
    pub struct KeyStateRequest {
        /// 待吊销或禁用的 API key 标识。
        pub key_id: KeyIdWire,
    }
    impl KeyStateRequest {
        /// 转成 `KeyId`。
        #[must_use]
        pub fn to_key(self) -> KeyId {
            self.key_id.into()
        }
    }
    /// 吊销或禁用的响应，只回显 `KeyId`。
    #[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
    #[serde(deny_unknown_fields)]
    pub struct KeyStateResponse {
        /// 已变更状态的 API key 标识。
        pub key_id: KeyIdWire,
    }
    /// 查余额。查询参数对齐 `Wallet::balance`。HTTP 层对尚未开户返回 `ErrorCode::NotOpened`（404），读失败返回 `ErrorCode::Storage`（500），不把未开户或读失败当成 `0`。
    ///
    /// 注意：`billing::ports::Wallet::balance` 契约仅返回 `Result<SignedMoney, WalletError<E>>`（`BillingRejection` 不含 `NotOpened`，读不到余额时返回 `WalletError::Storage`），单靠该 trait 签名无法区分未开户与读失败；调用方需由存储层或具体 `Wallet::Error` 辨别后，经 [`BalanceResponse::from_lookup`] 或 [`BalanceResponse::from_wallet_balance`] 转换。
    #[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
    #[serde(deny_unknown_fields)]
    pub struct BalanceRequest {
        /// 待查询的账户标识。
        pub account: AccountWire,
        /// 待查询的币种。
        pub currency: CurrencyCode,
    }
    impl BalanceRequest {
        /// 转成账户和币种。
        #[must_use]
        pub fn to_query(self) -> (AccountId, Currency) {
            (self.account.into(), self.currency.into())
        }
    }
    /// 余额响应，一笔带符号金额 [`SignedMoneyWire`]，允许展示真实负余额且不截断为 0。
    #[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
    #[serde(deny_unknown_fields)]
    pub struct BalanceResponse {
        /// 账户当前可用余额。
        pub amount: SignedMoneyWire,
    }
    impl BalanceResponse {
        /// 把已区分「未开户」的查余额结果转成响应或错误码。
        ///
        /// `Ok(Some(amount))`（含 `0` 与负数）转成 `Ok(BalanceResponse)`；`Ok(None)` 表示尚未开户，返回 `ErrorCode::NotOpened`（404），不把未开户当成 `0`；`Err(error)` 按 `WalletError` 映射，读失败返回 `ErrorCode::Storage`（500）。
        ///
        /// # Errors
        /// 尚未开户返回 `ErrorCode::NotOpened`；存储失败返回 `ErrorCode::Storage`；其余钱包业务拒绝按 `ErrorCode::from` 映射。
        pub fn from_lookup<E>(
            result: Result<Option<SignedMoney>, WalletError<E>>,
        ) -> Result<Self, ErrorCode> {
            match result {
                Ok(Some(amount)) => Self::try_from(amount),
                Ok(None) => Err(ErrorCode::NotOpened),
                Err(error) => Err(ErrorCode::from(error)),
            }
        }
        /// 把 `Wallet::balance` 的结果按调用方对具体存储错误的判定转成响应或错误码。
        ///
        /// 因 `Wallet::balance` 契约将未开户与读失败都归入 `WalletError::Storage(E)`，调用方可通过 `is_not_opened` 从具体 `E` 识别未开户并映射到 `ErrorCode::NotOpened`（404），其余存储错误保持 `ErrorCode::Storage`（500）。
        ///
        /// # Errors
        /// `is_not_opened` 判定为未开户时返回 `ErrorCode::NotOpened`；其余存储失败返回 `ErrorCode::Storage`；`WalletError::Rejected` 按对应 `ErrorCode` 返回。
        pub fn from_wallet_balance<E>(
            result: Result<SignedMoney, WalletError<E>>,
            is_not_opened: impl FnOnce(&E) -> bool,
        ) -> Result<Self, ErrorCode> {
            let lookup = match result {
                Ok(amount) => Ok(Some(amount)),
                Err(WalletError::Storage(error)) if is_not_opened(&error) => Ok(None),
                Err(error) => Err(error),
            };
            Self::from_lookup(lookup)
        }
    }
    impl TryFrom<SignedMoney> for BalanceResponse {
        type Error = ErrorCode;
        fn try_from(amount: SignedMoney) -> Result<Self, Self::Error> {
            Ok(Self {
                amount: amount.try_into()?,
            })
        }
    }
    /// 查用量。对齐 `Wallet::spent` 的 key、币种和 `since`。
    ///
    /// `account` 与 `until` 没有对应端口，不表示已经决定的汇总规则。响应是一笔合计，不是逐笔明细，不含渠道或价格版本。
    #[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
    #[serde(deny_unknown_fields)]
    pub struct UsageRequest {
        /// 待查询的 API key 标识。
        pub key_id: KeyIdWire,
        /// 统计口径对应的币种。
        pub currency: CurrencyCode,
        /// 统计起始时间（Unix 毫秒时间戳）。
        pub since: u64,
        /// 可选的账户过滤标识。
        #[serde(default, skip_serializing_if = "Option::is_none")]
        pub account: Option<AccountWire>,
        /// 可选的统计截止时间（Unix 毫秒时间戳）。
        #[serde(default, skip_serializing_if = "Option::is_none")]
        pub until: Option<u64>,
    }
    impl UsageRequest {
        /// 转成 `Wallet::spent` 已有的三个参数。
        #[must_use]
        pub fn to_spent(self) -> (KeyId, Currency, UnixMillis) {
            (
                self.key_id.into(),
                self.currency.into(),
                UnixMillis::new(self.since),
            )
        }
    }
    /// 用量合计。
    #[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
    #[serde(deny_unknown_fields)]
    pub struct UsageResponse {
        /// 统计区间内的用量合计金额。
        pub amount: MoneyWire,
    }
    impl TryFrom<Money> for UsageResponse {
        type Error = ErrorCode;
        fn try_from(amount: Money) -> Result<Self, Self::Error> {
            Ok(Self {
                amount: amount.try_into()?,
            })
        }
    }
    /// 一笔挂起冻结。`hold_id` 是 `Wallet::hold` 返回的 `HoldId`。
    #[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
    #[serde(deny_unknown_fields)]
    pub struct HoldWire {
        /// 冻结记录标识。
        pub hold_id: String,
        /// 冻结所属账户标识。
        pub account: AccountWire,
        /// 触发该冻结的请求标识。
        pub request_id: String,
        /// 触发该冻结的 API key 标识。
        pub key_id: KeyIdWire,
        /// 冻结金额。
        pub amount: MoneyWire,
        /// 冻结创建时间（Unix 毫秒时间戳）。
        pub created_at: u64,
    }
    impl TryFrom<PendingHold> for HoldWire {
        type Error = ErrorCode;
        fn try_from(value: PendingHold) -> Result<Self, Self::Error> {
            Ok(Self {
                hold_id: value.hold.0,
                account: value.account.into(),
                request_id: value.request.0,
                key_id: value.key.into(),
                amount: value.amount.try_into()?,
                created_at: value.created_at.0,
            })
        }
    }
    impl From<HoldWire> for PendingHold {
        fn from(value: HoldWire) -> Self {
            Self::new(
                HoldId::new(value.hold_id),
                value.account.into(),
                RequestId::new(value.request_id),
                value.key_id.into(),
                value.amount.into(),
                UnixMillis::new(value.created_at),
            )
        }
    }
    /// 挂起冻结的三种状态。列出时不结算、不释放，也不表示已经过期。
    #[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
    #[serde(rename_all = "snake_case", deny_unknown_fields)]
    pub enum SuspendedWire {
        /// 上游用量无法读取，等待人工核对后结算或释放。
        UsageUnreadable(HoldWire),
        /// 自动结算未完成，等待按目标金额重试结算。
        SettleUnfinished {
            /// 挂起的冻结记录。
            hold: HoldWire,
            /// 待结算的目标金额。
            amount: MoneyWire,
        },
        /// 自动释放未完成，等待显式释放。
        ReleaseUnfinished(HoldWire),
    }
    impl SuspendedWire {
        /// 取出挂起冻结的 `HoldWire`。
        #[must_use]
        pub const fn hold(&self) -> &HoldWire {
            match self {
                Self::UsageUnreadable(hold)
                | Self::SettleUnfinished { hold, .. }
                | Self::ReleaseUnfinished(hold) => hold,
            }
        }
    }
    impl TryFrom<Suspended> for SuspendedWire {
        type Error = ErrorCode;
        fn try_from(value: Suspended) -> Result<Self, Self::Error> {
            Ok(match value {
                Suspended::UsageUnreadable { pending, .. } => {
                    Self::UsageUnreadable(pending.try_into()?)
                }
                Suspended::SettleUnfinished {
                    pending, amount, ..
                } => Self::SettleUnfinished {
                    hold: pending.try_into()?,
                    amount: amount.try_into()?,
                },
                Suspended::ReleaseUnfinished(hold) => Self::ReleaseUnfinished(hold.try_into()?),
            })
        }
    }
    /// 显式结算的报价。缺少价格或单价为 0 时拒绝结算。金额用整数表示，单位为 `10^-9` 美元。
    #[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
    #[serde(rename_all = "snake_case")]
    pub enum QuoteWire {
        /// 缺少可用报价。
        Missing,
        /// 单价为 0。
        Zero,
        /// 按有效单价计算的实际金额。`SettleUnfinished` 必须与已确认金额一致。
        /// 仅当该笔冻结已确认费用为 0 时，才允许用 `Priced(0)` 补结。
        Priced(MoneyWire),
    }
    impl From<QuoteWire> for ReconcileQuote {
        fn from(value: QuoteWire) -> Self {
            match value {
                QuoteWire::Missing => Self::Missing,
                QuoteWire::Zero => Self::Zero,
                QuoteWire::Priced(amount) => Self::Priced(amount.into()),
            }
        }
    }
    /// 列出挂起冻结。空对象，拒绝把截止时间当成请求字段。`Reconciliation::suspended` 不接受时间上界。
    #[allow(
        clippy::empty_structs_with_brackets,
        reason = "空对象才能拒绝截止时间字段"
    )]
    #[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
    #[serde(deny_unknown_fields)]
    pub struct ListHoldsRequest {}
    /// 挂起名单。
    #[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
    #[serde(deny_unknown_fields)]
    pub struct ListHoldsResponse {
        /// 当前挂起的冻结记录列表。
        pub holds: Vec<SuspendedWire>,
    }
    /// 显式结算。必须带名单里的 `HoldId` 和 `ReconcileQuote`。不规定超额补收或自动释放。
    #[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
    #[serde(deny_unknown_fields)]
    pub struct SettleHoldRequest {
        /// 待结算的冻结记录。
        pub hold: HoldWire,
        /// 本次显式结算采用的报价。
        pub quote: QuoteWire,
    }
    impl SettleHoldRequest {
        /// 转成 `Reconciliation::settle` 的冻结和报价。
        #[must_use]
        pub fn to_settle(self) -> (PendingHold, ReconcileQuote) {
            (self.hold.into(), self.quote.into())
        }
    }
    /// 显式结算成功后的响应，回显 `HoldId` 与结算金额。
    #[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
    #[serde(deny_unknown_fields)]
    pub struct SettleHoldResponse {
        /// 已完成结算的冻结记录标识。
        pub hold_id: String,
        /// 实际结算金额。
        pub amount: MoneyWire,
    }
    /// 显式释放，不扣费。必须带名单里的 `HoldId`。不因时间过去而释放。
    #[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
    #[serde(deny_unknown_fields)]
    pub struct ReleaseHoldRequest {
        /// 待释放的冻结记录。
        pub hold: HoldWire,
    }
    impl ReleaseHoldRequest {
        /// 转成 `Reconciliation::release` 的冻结。
        #[must_use]
        pub fn to_release(self) -> PendingHold {
            self.hold.into()
        }
    }
    /// 显式释放成功后的响应，回显 `HoldId`。
    #[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
    #[serde(deny_unknown_fields)]
    pub struct ReleaseHoldResponse {
        /// 已完成释放的冻结记录标识。
        pub hold_id: String,
    }
}
