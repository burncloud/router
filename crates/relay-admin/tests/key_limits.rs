#![forbid(unsafe_code)]

use relay_admin::limits::{KeyLimitsWire, PeriodWire, SpendWire};
use relay_admin::{CurrencyCode, MoneyWire};
use serde_json::{json, Value};

#[test]
fn explicit_limits_preserve_zero_and_distinguish_removal_from_omission() -> serde_json::Result<()> {
    let mut policy = json!({
        "account": "alice",
        "key_id": "key-1",
        "requests_per_minute": 0,
        "spend": {"period": "monthly", "amount": {"currency": "USD", "minor_units": 31}}
    });
    let limits: KeyLimitsWire = serde_json::from_value(policy.clone())?;
    assert_eq!(limits.requests_per_minute, Some(0));
    assert_eq!(
        limits.spend,
        Some(SpendWire {
            period: PeriodWire::Monthly,
            amount: MoneyWire {
                currency: CurrencyCode::Usd,
                minor_units: 31,
            },
        })
    );

    for field in ["requests_per_minute", "spend"] {
        let mut omitted = policy.clone();
        assert!(omitted
            .as_object_mut()
            .and_then(|map| map.remove(field))
            .is_some());
        assert!(serde_json::from_value::<KeyLimitsWire>(omitted).is_err());
    }
    policy["requests_per_minute"] = Value::Null;
    policy["spend"] = Value::Null;
    let cleared: KeyLimitsWire = serde_json::from_value(policy)?;
    assert_eq!(cleared.requests_per_minute, None);
    assert_eq!(cleared.spend, None);
    Ok(())
}
