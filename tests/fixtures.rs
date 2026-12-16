//! 构建中转集成测试共用的契约值。时间以毫秒为单位。

use billing::model::{
    DiscountVersionId, HoldId, OfficialPriceVersionId, SellingPriceVersionId, TokenPrices,
    VersionOrigin,
};
use identity::model::RequestsPerMinute;
use kernel::model::{
    AccountId, ChannelId, CreditId, Currency, KeyId, ModelId, Money, PlatformId, RequestId,
    UnixMillis,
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
    Money {
        currency: Currency::Usd,
        minor_units,
    }
}

#[must_use]
pub const fn prices(input: u64, cached_input: u64, output: u64) -> TokenPrices {
    TokenPrices {
        input: usd(input),
        cached_input: usd(cached_input),
        output: usd(output),
    }
}
