//! 构建中转测试共用的契约值。时间以毫秒为单位。

mod routing;
mod usage;
pub use routing::{channel, model};
pub use usage::tokens;

use billing::model::{
    Direction, DiscountVersionId, Entry, EntryRef, HoldId, LedgerAccount, ModelUsage,
    OfficialPriceVersionId, PendingHold, PricingBasis, SellingPriceVersion, SellingPriceVersionId,
    TokenPrices, TokenUsage, VersionOrigin,
};
use identity::model::{
    IssuedKey, KeyLimit, KeyPlaintext, KeyPrefix, LimitPeriod, Principal, RequestsPerMinute,
    SpendLimit,
};
use kernel::model::{
    AccountId, ChannelId, CreditId, Currency, CustomerType, KeyId, ModelId, Money, PlatformId,
    RequestId, SignedMoney, UnixMillis,
};

#[must_use]
pub const fn at(value: u64) -> UnixMillis {
    UnixMillis::new(value)
}

#[must_use]
pub fn account(value: impl Into<String>) -> AccountId {
    AccountId::new(value.into())
}

#[must_use]
pub fn key(value: impl Into<String>) -> KeyId {
    KeyId::new(value.into())
}

#[must_use]
pub fn credit(value: impl Into<String>) -> CreditId {
    CreditId::new(value.into())
}

#[must_use]
pub fn request(value: impl Into<String>) -> RequestId {
    RequestId::new(value.into())
}

#[must_use]
pub fn hold(value: impl Into<String>) -> HoldId {
    HoldId::new(value.into())
}

#[must_use]
pub fn price(value: impl Into<String>) -> SellingPriceVersionId {
    SellingPriceVersionId::new(value.into())
}

#[must_use]
pub fn official(value: impl Into<String>) -> OfficialPriceVersionId {
    OfficialPriceVersionId::new(value.into())
}

#[must_use]
pub fn discount(value: impl Into<String>) -> DiscountVersionId {
    DiscountVersionId::new(value.into())
}

#[must_use]
pub fn platform(value: impl Into<String>) -> PlatformId {
    PlatformId::new(value.into())
}

#[must_use]
pub fn origin(value: impl Into<String>) -> VersionOrigin {
    VersionOrigin::new(value.into())
}

#[must_use]
pub const fn rpm(value: u32) -> RequestsPerMinute {
    RequestsPerMinute::new(value)
}

#[must_use]
pub const fn usd(minor_units: u64) -> Money {
    money(Currency::Usd, minor_units)
}

#[must_use]
pub const fn prices(input: u64, cached_input: u64, output: u64) -> TokenPrices {
    TokenPrices::new(usd(input), usd(cached_input), usd(output))
}

#[must_use]
pub const fn money(currency: Currency, minor_units: u64) -> Money {
    Money::new(currency, minor_units)
}

#[must_use]
pub const fn signed(currency: Currency, minor_units: i64) -> SignedMoney {
    SignedMoney::new(currency, minor_units)
}

#[must_use]
pub const fn unlimited() -> KeyLimit {
    KeyLimit::new(None, None)
}

#[must_use]
pub const fn spending(amount: Money, period: LimitPeriod) -> SpendLimit {
    SpendLimit::new(amount, period)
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
    Entry::new(reference, account, key, direction, amount, at, None)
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
    PricingBasis::new(
        channel,
        model,
        price,
        prices,
        prices,
        CustomerType::Stable,
        at,
    )
}

#[must_use]
pub fn issued(key: KeyId, plaintext: impl Into<String>, prefix: impl Into<String>) -> IssuedKey {
    IssuedKey::new(
        key,
        KeyPlaintext::new(plaintext.into()),
        KeyPrefix::new(prefix.into()),
    )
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
    SellingPriceVersion::new(
        (
            basis.price.clone(),
            basis.channel.clone(),
            basis.model.clone(),
        ),
        (basis.cost, basis.selling),
        effective_at,
        (official("official"), discount("discount")),
    )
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
    SellingPriceVersion::new(
        (id, channel, model),
        (prices, prices),
        effective_at,
        (official, discount),
    )
}

#[must_use]
pub const fn principal(account: AccountId, key: KeyId) -> Principal {
    Principal::new(account, key)
}

#[must_use]
pub const fn pending(
    hold: HoldId,
    account: AccountId,
    request: RequestId,
    key: KeyId,
    amount: Money,
    created_at: UnixMillis,
) -> PendingHold {
    PendingHold::new(hold, account, request, key, amount, created_at)
}

#[must_use]
pub const fn usage(model: ModelId, tokens: TokenUsage) -> ModelUsage {
    ModelUsage::new(model, tokens)
}
