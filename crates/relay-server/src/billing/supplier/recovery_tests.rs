use super::ResolvedHoldUsage;
use crate::billing::{FencedWallet, InstanceLock};
use billing::model::{PendingHold, PricingBasis, SellingPriceVersionId, TokenPrices};
use billing::ports::Wallet;
use kernel::model::{
    AccountId, ChannelId, Currency, CustomerType, KeyId, ModelId, Money, RequestId, UnixMillis,
};

mod verification;

fn usd(minor_units: u64) -> Money {
    Money {
        minor_units,
        currency: Currency::Usd,
    }
}

fn quote() -> ResolvedHoldUsage {
    let prices = TokenPrices {
        input: usd(2_000_000),
        cached_input: usd(1_000_000),
        output: usd(10_000_000),
    };
    ResolvedHoldUsage {
        amount: usd(93),
        basis: PricingBasis {
            channel: ChannelId("test".into()),
            model: ModelId("gpt".into()),
            customer: CustomerType::Stable,
            at: UnixMillis(1),
            cost: prices,
            selling: prices,
            price: SellingPriceVersionId("v1".into()),
        },
    }
}

async fn create_hold(wallet: &FencedWallet, id: &str) -> PendingHold {
    let account = AccountId("meter".into());
    let request = RequestId(id.into());
    let key = KeyId("key".into());
    let amount = usd(200);
    let hold = wallet
        .0
        .hold(&account, &request, &key, None, amount)
        .await
        .unwrap();
    PendingHold {
        account,
        request,
        key,
        amount,
        hold,
        created_at: UnixMillis(1),
    }
}
