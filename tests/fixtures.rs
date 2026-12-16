//! 构建中转测试共用的契约值。时间以毫秒为单位。

use billing::model::{
    Direction, DiscountVersionId, Entry, EntryRef, HoldId, LedgerAccount, OfficialPriceVersionId,
    PricingBasis, SellingPriceVersion, SellingPriceVersionId, TokenPrices, TokenUsage,
    VersionOrigin,
};
use identity::model::{
    IssuedKey, KeyLimit, KeyPlaintext, KeyPrefix, LimitPeriod, RequestsPerMinute, SpendLimit,
};
use kernel::model::{
    AccountId, ChannelId, CreditId, Currency, CustomerType, KeyId, ModelId, Money, PlatformId,
    RequestId, SignedMoney, UnixMillis,
};

#[must_use]
pub const fn at(value: u64) -> UnixMillis {
    UnixMillis(value)
}

#[must_use]
pub fn account(value: impl Into<String>) -> AccountId {
    AccountId(value.into())
}

#[must_use]
pub fn channel(value: impl Into<String>) -> ChannelId {
    ChannelId(value.into())
}

#[must_use]
pub fn key(value: impl Into<String>) -> KeyId {
    KeyId(value.into())
}

#[must_use]
pub fn model(value: impl Into<String>) -> ModelId {
    ModelId(value.into())
}

#[must_use]
pub fn credit(value: impl Into<String>) -> CreditId {
    CreditId(value.into())
}

#[must_use]
pub fn request(value: impl Into<String>) -> RequestId {
    RequestId(value.into())
}

#[must_use]
pub fn hold(value: impl Into<String>) -> HoldId {
    HoldId(value.into())
}

#[must_use]
pub fn price(value: impl Into<String>) -> SellingPriceVersionId {
    SellingPriceVersionId(value.into())
}

#[must_use]
pub fn official(value: impl Into<String>) -> OfficialPriceVersionId {
    OfficialPriceVersionId(value.into())
}

#[must_use]
pub fn discount(value: impl Into<String>) -> DiscountVersionId {
    DiscountVersionId(value.into())
}

#[must_use]
pub fn platform(value: impl Into<String>) -> PlatformId {
    PlatformId(value.into())
}

#[must_use]
pub fn origin(value: impl Into<String>) -> VersionOrigin {
    VersionOrigin(value.into())
}

#[must_use]
pub const fn rpm(value: u32) -> RequestsPerMinute {
    RequestsPerMinute(value)
}

#[must_use]
pub const fn usd(minor_units: u64) -> Money {
    money(Currency::Usd, minor_units)
}

#[must_use]
pub const fn prices(input: u64, cached_input: u64, output: u64) -> TokenPrices {
    TokenPrices {
        input: usd(input),
        cached_input: usd(cached_input),
        output: usd(output),
    }
}

#[must_use]
pub const fn money(currency: Currency, minor_units: u64) -> Money {
    Money {
        currency,
        minor_units,
    }
}

#[must_use]
pub const fn signed(currency: Currency, minor_units: i64) -> SignedMoney {
    SignedMoney {
        currency,
        minor_units,
    }
}

#[must_use]
pub const fn unlimited() -> KeyLimit {
    KeyLimit {
        spend: None,
        requests_per_minute: None,
    }
}

#[must_use]
pub const fn spending(amount: Money, period: LimitPeriod) -> SpendLimit {
    SpendLimit { amount, period }
}

/// 构造没有结算依据的账本分录，用于测试充值、冻结和释放。
#[must_use]
pub const fn entry_without_basis(
    reference: EntryRef,
    account: LedgerAccount,
    key: Option<KeyId>,
    direction: Direction,
    amount: Money,
    at: UnixMillis,
) -> Entry {
    Entry {
        reference,
        account,
        key,
        direction,
        amount,
        at,
        basis: None,
    }
}

/// 构造进价和售价相同的稳定客户结算依据。
#[must_use]
pub const fn stable_basis(
    channel: ChannelId,
    model: ModelId,
    price: SellingPriceVersionId,
    prices: TokenPrices,
    at: UnixMillis,
) -> PricingBasis {
    PricingBasis {
        channel,
        model,
        price,
        cost: prices,
        selling: prices,
        customer: CustomerType::Stable,
        at,
    }
}

#[must_use]
pub const fn tokens(input_tokens: u64, cached_input_tokens: u64, output_tokens: u64) -> TokenUsage {
    TokenUsage {
        input_tokens,
        cached_input_tokens,
        output_tokens,
    }
}

#[must_use]
pub fn issued(key: KeyId, plaintext: impl Into<String>, prefix: impl Into<String>) -> IssuedKey {
    IssuedKey {
        key,
        plaintext: KeyPlaintext(plaintext.into()),
        prefix: KeyPrefix(prefix.into()),
    }
}

/// 服务、钱包和收据测试共同使用的冻结结算依据。
#[must_use]
pub fn hold_basis() -> PricingBasis {
    stable_basis(
        channel("ch-1"),
        model("gpt"),
        price("sv-1"),
        prices(2, 1, 10),
        at(10),
    )
}

/// 为供应商收据校验重建对应的价格版本，生效时间可早于请求时间。
#[must_use]
pub fn sale_from_basis(basis: &PricingBasis, effective_at: UnixMillis) -> SellingPriceVersion {
    SellingPriceVersion {
        id: basis.price.clone(),
        model: basis.model.clone(),
        channel: basis.channel.clone(),
        cost: basis.cost,
        selling: basis.selling,
        effective_at,
        official: official("official"),
        discount: discount("discount"),
    }
}

/// 构造无加价的测试版本，同时保留官网价和折扣来源。
#[must_use]
pub fn sale_at_cost(
    id: SellingPriceVersionId,
    channel: ChannelId,
    model: ModelId,
    prices: TokenPrices,
    effective_at: UnixMillis,
    official: OfficialPriceVersionId,
    discount: DiscountVersionId,
) -> SellingPriceVersion {
    SellingPriceVersion {
        id,
        channel,
        model,
        cost: prices,
        selling: prices,
        effective_at,
        official,
        discount,
    }
}
