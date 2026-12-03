pub mod model {
    use crate::{AccountWire, CurrencyCode, ErrorCode, KeyIdWire, MoneyWire};
    use billing::errors::{BillingRejection, WalletError};
    use billing::model::{HoldId, PendingHold};
    use kernel::model::{AccountId, Currency, KeyId, Money, RequestId, UnixMillis};
    use runtime::errors::ReconcileError;
    use runtime::model::{ReconcileQuote, Suspended};
    use serde::{Deserialize, Serialize};
    impl From<Currency> for CurrencyCode {
        fn from(currency: Currency) -> Self {
            match currency {
                Currency::Usd => Self::Usd,
                Currency::Cny => Self::Cny,
            }
        }
    }
    impl From<Money> for MoneyWire {
        fn from(value: Money) -> Self {
            Self {
                currency: value.currency.into(),
                minor_units: value.minor_units,
            }
        }
    }
    impl From<AccountId> for AccountWire {
        fn from(value: AccountId) -> Self {
            Self(value.0)
        }
    }
    impl From<KeyIdWire> for KeyId {
        fn from(value: KeyIdWire) -> Self {
            Self(value.0)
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
                BillingRejection::SettlementExceedsHold => Self::SettlementExceedsHold,
                BillingRejection::AlreadySettled => Self::AlreadySettled,
                BillingRejection::AlreadyReleased => Self::AlreadyReleased,
                BillingRejection::Unbalanced => Self::Unbalanced,
                BillingRejection::Overflow => Self::Overflow,
                BillingRejection::HoldMismatch => Self::HoldMismatch,
            }
        }
    }
    impl<E> From<WalletError<E>> for ErrorCode {
        fn from(error: WalletError<E>) -> Self {
            match error {
                WalletError::Rejected(rejection) => Self::from(rejection),
                WalletError::Storage(_) => Self::Storage,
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
        pub key_id: KeyIdWire,
    }
    /// 查余额。对齐 `Wallet::balance`。尚未开户用 `ErrorCode::NotOpened`，读失败用 `ErrorCode::Storage`，不把余额当成 0。
    #[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
    #[serde(deny_unknown_fields)]
    pub struct BalanceRequest {
        pub account: AccountWire,
        pub currency: CurrencyCode,
    }
    impl BalanceRequest {
        /// 转成账户和币种。
        #[must_use]
        pub fn to_query(self) -> (AccountId, Currency) {
            (self.account.into(), self.currency.into())
        }
    }
    /// 余额响应，一笔 `Money`。
    #[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
    #[serde(deny_unknown_fields)]
    pub struct BalanceResponse {
        pub amount: MoneyWire,
    }
    impl From<Money> for BalanceResponse {
        fn from(amount: Money) -> Self {
            Self {
                amount: amount.into(),
            }
        }
    }
    /// 查用量。对齐 `Wallet::spent` 的 key、币种和 `since`。
    ///
    /// `account` 与 `until` 没有对应端口，不表示已经决定的汇总规则。响应是一笔合计，不是逐笔明细，不含渠道或价格版本。
    #[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
    #[serde(deny_unknown_fields)]
    pub struct UsageRequest {
        pub key_id: KeyIdWire,
        pub currency: CurrencyCode,
        pub since: u64,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        pub account: Option<AccountWire>,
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
                UnixMillis(self.since),
            )
        }
    }
    /// 用量合计。
    #[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
    #[serde(deny_unknown_fields)]
    pub struct UsageResponse {
        pub amount: MoneyWire,
    }
    impl From<Money> for UsageResponse {
        fn from(amount: Money) -> Self {
            Self {
                amount: amount.into(),
            }
        }
    }
    /// 一笔挂起冻结。`hold_id` 是 `Wallet::hold` 返回的 `HoldId`。
    #[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
    #[serde(deny_unknown_fields)]
    pub struct HoldWire {
        pub hold_id: String,
        pub account: AccountWire,
        pub request_id: String,
        pub key_id: KeyIdWire,
        pub amount: MoneyWire,
        pub created_at: u64,
    }
    impl From<PendingHold> for HoldWire {
        fn from(value: PendingHold) -> Self {
            Self {
                hold_id: value.hold.0,
                account: value.account.into(),
                request_id: value.request.0,
                key_id: value.key.into(),
                amount: value.amount.into(),
                created_at: value.created_at.0,
            }
        }
    }
    impl From<HoldWire> for PendingHold {
        fn from(value: HoldWire) -> Self {
            Self {
                hold: HoldId(value.hold_id),
                account: value.account.into(),
                request: RequestId(value.request_id),
                key: value.key_id.into(),
                amount: value.amount.into(),
                created_at: UnixMillis(value.created_at),
            }
        }
    }
    /// 挂起冻结的三种状态。列出时不结算、不释放，也不表示已经过期。
    #[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
    #[serde(rename_all = "snake_case")]
    pub enum SuspendedWire {
        UsageUnreadable(HoldWire),
        SettleUnfinished { hold: HoldWire, amount: MoneyWire },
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
    impl From<Suspended> for SuspendedWire {
        fn from(value: Suspended) -> Self {
            match value {
                Suspended::UsageUnreadable(hold) => Self::UsageUnreadable(hold.into()),
                Suspended::SettleUnfinished { pending, amount } => Self::SettleUnfinished {
                    hold: pending.into(),
                    amount: amount.into(),
                },
                Suspended::ReleaseUnfinished(hold) => Self::ReleaseUnfinished(hold.into()),
            }
        }
    }
    impl From<SuspendedWire> for Suspended {
        fn from(value: SuspendedWire) -> Self {
            match value {
                SuspendedWire::UsageUnreadable(hold) => Self::UsageUnreadable(hold.into()),
                SuspendedWire::SettleUnfinished { hold, amount } => Self::SettleUnfinished {
                    pending: hold.into(),
                    amount: amount.into(),
                },
                SuspendedWire::ReleaseUnfinished(hold) => Self::ReleaseUnfinished(hold.into()),
            }
        }
    }
    /// 显式结算时的报价。没有价格或价格为 0 不能拿去结算。金额是整数最小单位。
    #[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
    #[serde(rename_all = "snake_case")]
    pub enum QuoteWire {
        Missing,
        Zero,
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
    impl From<ReconcileQuote> for QuoteWire {
        fn from(value: ReconcileQuote) -> Self {
            match value {
                ReconcileQuote::Missing => Self::Missing,
                ReconcileQuote::Zero => Self::Zero,
                ReconcileQuote::Priced(amount) => Self::Priced(amount.into()),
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
        pub holds: Vec<SuspendedWire>,
    }
    /// 显式结算。必须带名单里的 `HoldId` 和 `ReconcileQuote`。不规定超额补收或自动释放。
    #[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
    #[serde(deny_unknown_fields)]
    pub struct SettleHoldRequest {
        pub hold: HoldWire,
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
        pub hold_id: String,
        pub amount: MoneyWire,
    }
    /// 显式释放，不扣费。必须带名单里的 `HoldId`。不因时间过去而释放。
    #[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
    #[serde(deny_unknown_fields)]
    pub struct ReleaseHoldRequest {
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
        pub hold_id: String,
    }
}
