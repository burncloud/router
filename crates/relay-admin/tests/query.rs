mod common;
mod cases {
    use super::common;
    use billing::errors::{BillingRejection, WalletError};
    use billing::model::{HoldId, PendingHold};
    use kernel::model::{AccountId, Currency, KeyId, Money, RequestId, UnixMillis};
    use relay_admin::{
        AccountWire, BalanceRequest, BalanceResponse, CurrencyCode, ErrorBody, ErrorCode, HoldWire,
        KeyIdWire, KeyStateRequest, ListHoldsRequest, ListHoldsResponse, MoneyWire, QuoteWire,
        ReleaseHoldRequest, ReleaseHoldResponse, SettleHoldRequest, SettleHoldResponse,
        SuspendedWire, UsageRequest, UsageResponse, BALANCE, DISABLE_KEY, LIST_HOLDS, RELEASE_HOLD,
        REVOKE_KEY, SETTLE_HOLD, USAGE,
    };
    use runtime::errors::ReconcileError;
    use runtime::model::{ReconcileQuote, Suspended};
    fn hold() -> HoldWire {
        HoldWire {
            hold_id: "h".to_owned(),
            account: AccountWire("a".to_owned()),
            request_id: "r".to_owned(),
            key_id: KeyIdWire("k".to_owned()),
            amount: MoneyWire {
                currency: CurrencyCode::Usd,
                minor_units: 4,
            },
            created_at: 7,
        }
    }
    const HOLD: &str = r#"{"hold_id":"h","account":"a","request_id":"r","key_id":"k","amount":{"currency":"USD","minor_units":4},"created_at":7}"#;
    #[test]
    fn paths_and_json() {
        for route in [
            REVOKE_KEY,
            DISABLE_KEY,
            BALANCE,
            USAGE,
            LIST_HOLDS,
            SETTLE_HOLD,
            RELEASE_HOLD,
        ] {
            assert_eq!(route.method, "POST");
            assert!(route.path.starts_with("/admin/v1/"));
        }
        assert_ne!(REVOKE_KEY.path, DISABLE_KEY.path);
        common::lock::<KeyStateRequest>(r#"{"key_id":"k"}"#);
        common::lock::<BalanceRequest>(r#"{"account":"a","currency":"CNY"}"#);
        common::lock::<BalanceResponse>(r#"{"amount":{"currency":"USD","minor_units":1}}"#);
        common::lock::<UsageRequest>(r#"{"key_id":"k","currency":"USD","since":5}"#);
        common::lock::<UsageRequest>(
            r#"{"key_id":"k","currency":"USD","since":5,"account":"a","until":9}"#,
        );
        common::lock::<UsageResponse>(r#"{"amount":{"currency":"CNY","minor_units":2}}"#);
        common::lock::<HoldWire>(HOLD);
        common::lock::<SuspendedWire>(&format!(r#"{{"usage_unreadable":{HOLD}}}"#));
        common::lock::<SuspendedWire>(&format!(
            r#"{{"settle_unfinished":{{"hold":{HOLD},"amount":{{"currency":"USD","minor_units":2}}}}}}"#
        ));
        common::lock::<SuspendedWire>(&format!(r#"{{"release_unfinished":{HOLD}}}"#));
        common::roundtrip(&QuoteWire::Missing, r#""missing""#);
        common::lock::<QuoteWire>(r#"{"priced":{"currency":"USD","minor_units":3}}"#);
        common::lock::<ListHoldsRequest>("{}");
        common::lock::<ListHoldsResponse>(&format!(
            r#"{{"holds":[{{"usage_unreadable":{HOLD}}}]}}"#
        ));
        common::lock::<SettleHoldRequest>(&format!(r#"{{"hold":{HOLD},"quote":"zero"}}"#));
        common::lock::<SettleHoldResponse>(
            r#"{"hold_id":"h","amount":{"currency":"USD","minor_units":2}}"#,
        );
        common::lock::<ReleaseHoldRequest>(&format!(r#"{{"hold":{HOLD}}}"#));
        common::lock::<ReleaseHoldResponse>(r#"{"hold_id":"h"}"#);
        common::reject_extra::<ListHoldsRequest>("{}");
        common::reject_extra::<BalanceRequest>(r#"{"account":"a","currency":"USD"}"#);
        common::reject_extra::<UsageRequest>(r#"{"key_id":"k","currency":"USD","since":1}"#);
        common::rejects::<QuoteWire>(r#"{"priced":{"currency":"USD","minor_units":1,"z":1}}"#);
        common::rejects::<SettleHoldResponse>(
            r#"{"hold_id":"h","amount":{"currency":"USD","minor_units":1.5}}"#,
        );
        common::rejects::<SettleHoldResponse>(
            r#"{"hold_id":"h","amount":{"currency":"USD","minor_units":-1}}"#,
        );
    }
    #[test]
    fn requests_convert_to_domain_values() {
        let (account, currency) = BalanceRequest {
            account: AccountWire("a".to_owned()),
            currency: CurrencyCode::Cny,
        }
        .to_query();
        assert_eq!(
            (account, currency),
            (AccountId("a".to_owned()), Currency::Cny)
        );
        let (key, currency, since) = UsageRequest {
            key_id: KeyIdWire("k".to_owned()),
            currency: CurrencyCode::Usd,
            since: 5,
            account: Some(AccountWire("a".to_owned())),
            until: Some(9),
        }
        .to_spent();
        assert_eq!(
            (key, currency, since),
            (KeyId("k".to_owned()), Currency::Usd, UnixMillis(5))
        );
        assert_eq!(
            KeyStateRequest {
                key_id: KeyIdWire("k".to_owned())
            }
            .to_key(),
            KeyId("k".to_owned())
        );
    }
    #[test]
    fn hold_wire_and_pending_hold_roundtrip() {
        let pending = PendingHold::from(hold());
        assert_eq!(pending.hold, HoldId("h".to_owned()));
        assert_eq!(pending.request, RequestId("r".to_owned()));
        assert_eq!(HoldWire::from(pending.clone()).created_at, 7);
    }
    #[test]
    fn suspended_hold_accessor_returns_inner_hold_for_each_variant() {
        let mut h1 = hold();
        h1.hold_id = "h1".to_owned();
        let mut h2 = hold();
        h2.hold_id = "h2".to_owned();
        let mut h3 = hold();
        h3.hold_id = "h3".to_owned();
        let u = SuspendedWire::UsageUnreadable(h1.clone());
        let s = SuspendedWire::SettleUnfinished {
            hold: h2.clone(),
            amount: MoneyWire {
                currency: CurrencyCode::Usd,
                minor_units: 2,
            },
        };
        let r = SuspendedWire::ReleaseUnfinished(h3.clone());
        assert_eq!(u.hold(), &h1);
        assert_eq!(s.hold(), &h2);
        assert_eq!(r.hold(), &h3);
    }
    #[test]
    fn suspended_settle_unfinished_converts() {
        let suspended = Suspended::from(SuspendedWire::SettleUnfinished {
            hold: hold(),
            amount: MoneyWire {
                currency: CurrencyCode::Usd,
                minor_units: 2,
            },
        });
        assert!(
            matches!(suspended, Suspended::SettleUnfinished { amount, .. } if amount.minor_units == 2)
        );
    }
    #[test]
    fn quote_wire_priced_converts_to_reconcile_quote() {
        assert_eq!(
            ReconcileQuote::from(QuoteWire::Priced(MoneyWire {
                currency: CurrencyCode::Usd,
                minor_units: 3
            })),
            ReconcileQuote::Priced(Money {
                currency: Currency::Usd,
                minor_units: 3
            })
        );
    }
    #[test]
    fn hold_requests_convert_to_settle_and_release() {
        let (pending, quote) = SettleHoldRequest {
            hold: hold(),
            quote: QuoteWire::Missing,
        }
        .to_settle();
        assert_eq!(
            (pending.hold, quote),
            (HoldId("h".to_owned()), ReconcileQuote::Missing)
        );
        assert_eq!(
            ReleaseHoldRequest { hold: hold() }.to_release().key,
            KeyId("k".to_owned())
        );
    }
    #[test]
    fn balance_response_from_money() {
        assert_eq!(
            BalanceResponse::from(Money {
                currency: Currency::Usd,
                minor_units: 0
            })
            .amount
            .minor_units,
            0
        );
    }
    #[test]
    fn error_code_status_name_and_json_roundtrip() {
        let rows = [
            (ErrorCode::UnknownKey, 404, "unknown_key"),
            (ErrorCode::AlreadyInactive, 409, "already_inactive"),
            (ErrorCode::InsufficientBalance, 422, "insufficient_balance"),
            (ErrorCode::DuplicateRequest, 409, "duplicate_request"),
            (ErrorCode::LimitExceeded, 422, "limit_exceeded"),
            (ErrorCode::CurrencyMismatch, 422, "currency_mismatch"),
            (ErrorCode::HoldNotFound, 404, "hold_not_found"),
            (
                ErrorCode::SettlementExceedsHold,
                422,
                "settlement_exceeds_hold",
            ),
            (ErrorCode::AlreadySettled, 409, "already_settled"),
            (ErrorCode::AlreadyReleased, 409, "already_released"),
            (ErrorCode::Unbalanced, 422, "unbalanced"),
            (ErrorCode::HoldMismatch, 409, "hold_mismatch"),
            (ErrorCode::NotSuspended, 404, "not_suspended"),
            (ErrorCode::WrongAction, 409, "wrong_action"),
            (ErrorCode::AmountChanged, 409, "amount_changed"),
            (ErrorCode::MissingPrice, 422, "missing_price"),
            (ErrorCode::ZeroPrice, 422, "zero_price"),
        ];
        for (code, status, name) in rows {
            assert_eq!(code.status(), status);
            assert!(status < 500);
            common::roundtrip(&ErrorBody { code }, &format!(r#"{{"code":"{name}"}}"#));
        }
    }
    #[test]
    fn error_code_from_billing_wallet_and_reconcile_errors() {
        assert_eq!(
            ErrorCode::from(BillingRejection::HoldMismatch),
            ErrorCode::HoldMismatch
        );
        assert_eq!(
            ErrorCode::from(BillingRejection::Overflow),
            ErrorCode::Overflow
        );
        assert_eq!(
            ErrorCode::from(WalletError::<&str>::Storage("x")),
            ErrorCode::Storage
        );
        assert_eq!(
            ErrorCode::from(ReconcileError::<&str>::MissingPrice),
            ErrorCode::MissingPrice
        );
        assert_eq!(
            ErrorCode::from(ReconcileError::Wallet(WalletError::<&str>::Rejected(
                BillingRejection::CurrencyMismatch
            ))),
            ErrorCode::CurrencyMismatch
        );
    }
}
