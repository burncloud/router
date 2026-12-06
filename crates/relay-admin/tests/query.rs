mod common;
mod cases {
    use super::common;
    use billing::errors::{BillingRejection, WalletError};
    use billing::model::{HoldId, PendingHold, PricingBasis, SellingPriceVersionId, TokenPrices};
    use kernel::model::{
        AccountId, ChannelId, Currency, CustomerType, KeyId, ModelId, Money, RequestId,
        SignedMoney, UnixMillis,
    };
    use relay_admin::{
        AccountWire, BalanceRequest, BalanceResponse, CurrencyCode, ErrorBody, ErrorCode, HoldWire,
        KeyIdWire, KeyStateRequest, KeyStateResponse, ListHoldsRequest, ListHoldsResponse,
        MoneyWire, QuoteWire, ReleaseHoldRequest, ReleaseHoldResponse, Route, SettleHoldRequest,
        SettleHoldResponse, SignedMoneyWire, SuspendedWire, UsageRequest, UsageResponse, BALANCE,
        DISABLE_KEY, LIST_HOLDS, RELEASE_HOLD, REVOKE_KEY, SETTLE_HOLD, USAGE,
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
        for (route, expected_path) in [
            (REVOKE_KEY, "/admin/v1/keys/revoke"),
            (DISABLE_KEY, "/admin/v1/keys/disable"),
            (BALANCE, "/admin/v1/balances"),
            (USAGE, "/admin/v1/usage"),
            (LIST_HOLDS, "/admin/v1/holds"),
            (SETTLE_HOLD, "/admin/v1/holds/settle"),
            (RELEASE_HOLD, "/admin/v1/holds/release"),
        ] {
            assert_eq!(
                route,
                Route {
                    method: "POST",
                    path: expected_path,
                }
            );
        }
        common::lock::<KeyStateRequest>(r#"{"key_id":"k"}"#);
        common::roundtrip(
            &KeyStateResponse {
                key_id: KeyIdWire::from(KeyId("k".to_owned())),
            },
            r#"{"key_id":"k"}"#,
        );
        common::lock::<KeyStateResponse>(r#"{"key_id":"k"}"#);
        common::lock::<BalanceRequest>(r#"{"account":"a","currency":"CNY"}"#);
        common::lock::<BalanceResponse>(r#"{"amount":{"currency":"USD","minor_units":1}}"#);
        common::lock::<UsageRequest>(r#"{"key_id":"k","currency":"USD","since":5}"#);
        common::lock::<UsageRequest>(
            r#"{"key_id":"k","currency":"USD","since":5,"account":"a","until":9}"#,
        );
        common::roundtrip(
            &UsageResponse::from(Money {
                currency: Currency::Cny,
                minor_units: 2,
            }),
            r#"{"amount":{"currency":"CNY","minor_units":2}}"#,
        );
        common::lock::<UsageResponse>(r#"{"amount":{"currency":"CNY","minor_units":2}}"#);
        common::lock::<HoldWire>(HOLD);
        common::lock::<SuspendedWire>(&format!(r#"{{"usage_unreadable":{HOLD}}}"#));
        common::lock::<SuspendedWire>(&format!(
            r#"{{"settle_unfinished":{{"hold":{HOLD},"amount":{{"currency":"USD","minor_units":2}}}}}}"#
        ));
        common::lock::<SuspendedWire>(&format!(r#"{{"release_unfinished":{HOLD}}}"#));
        common::rejects::<SuspendedWire>(&format!(
            r#"{{"settle_unfinished":{{"hold":{HOLD},"amount":{{"currency":"USD","minor_units":2}},"extra":1}}}}"#
        ));
        common::rejects::<SuspendedWire>(
            r#"{"settle_unfinished":{"hold":{"hold_id":"h","account":"a","request_id":"r","key_id":"k","amount":{"currency":"USD","minor_units":4},"created_at":7,"extra":1},"amount":{"currency":"USD","minor_units":2}}}"#,
        );
        common::rejects::<SuspendedWire>(&format!(
            r#"{{"settle_unfinished":{{"hold":{HOLD},"amount":{{"currency":"USD","minor_units":2,"extra":1}}}}}}"#
        ));
        common::roundtrip(&QuoteWire::Missing, r#""missing""#);
        common::roundtrip(&QuoteWire::Zero, r#""zero""#);
        common::lock::<QuoteWire>(r#"{"priced":{"currency":"USD","minor_units":3}}"#);
        common::lock::<ListHoldsRequest>("{}");
        common::lock::<ListHoldsResponse>(r#"{"holds":[]}"#);
        let multi_holds = format!(
            r#"{{"holds":[{{"usage_unreadable":{HOLD}}},{{"settle_unfinished":{{"hold":{HOLD},"amount":{{"currency":"USD","minor_units":2}}}}}},{{"release_unfinished":{HOLD}}}]}}"#
        );
        common::roundtrip(
            &ListHoldsResponse {
                holds: vec![
                    SuspendedWire::UsageUnreadable(hold()),
                    SuspendedWire::SettleUnfinished {
                        hold: hold(),
                        amount: MoneyWire {
                            currency: CurrencyCode::Usd,
                            minor_units: 2,
                        },
                    },
                    SuspendedWire::ReleaseUnfinished(hold()),
                ],
            },
            &multi_holds,
        );
        common::lock::<ListHoldsResponse>(&multi_holds);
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
    fn signed_balance_roundtrip() {
        common::roundtrip(
            &BalanceResponse::from(SignedMoney {
                currency: Currency::Usd,
                minor_units: -5_000_000_000,
            }),
            r#"{"amount":{"currency":"USD","minor_units":-5000000000}}"#,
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
        assert_eq!(pending.account, AccountId("a".to_owned()));
        assert_eq!(pending.request, RequestId("r".to_owned()));
        assert_eq!(pending.key, KeyId("k".to_owned()));
        assert_eq!(
            pending.amount,
            Money {
                currency: Currency::Usd,
                minor_units: 4,
            }
        );
        assert_eq!(pending.created_at, UnixMillis(7));
        assert_eq!(HoldWire::from(pending), hold());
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
    fn suspended_converts_all_variants_to_wire() {
        let pending = PendingHold::from(hold());
        let usd = Money {
            currency: Currency::Usd,
            minor_units: 1,
        };
        let prices = TokenPrices {
            input: usd,
            cached_input: usd,
            output: usd,
        };
        let basis = PricingBasis {
            channel: ChannelId("ch".to_owned()),
            model: ModelId("m".to_owned()),
            price: SellingPriceVersionId("v1".to_owned()),
            cost: prices,
            selling: prices,
            customer: CustomerType::Stable,
            at: UnixMillis(7),
        };
        assert_eq!(
            SuspendedWire::from(Suspended::UsageUnreadable {
                pending: pending.clone(),
                basis: basis.clone(),
            }),
            SuspendedWire::UsageUnreadable(hold())
        );
        assert_eq!(
            SuspendedWire::from(Suspended::SettleUnfinished {
                pending: pending.clone(),
                amount: Money {
                    currency: Currency::Usd,
                    minor_units: 2,
                },
                basis,
            }),
            SuspendedWire::SettleUnfinished {
                hold: hold(),
                amount: MoneyWire {
                    currency: CurrencyCode::Usd,
                    minor_units: 2,
                },
            }
        );
        assert_eq!(
            SuspendedWire::from(Suspended::ReleaseUnfinished(pending)),
            SuspendedWire::ReleaseUnfinished(hold())
        );
    }
    #[test]
    fn quote_wire_converts_all_variants_to_reconcile_quote() {
        assert_eq!(
            ReconcileQuote::from(QuoteWire::Missing),
            ReconcileQuote::Missing
        );
        assert_eq!(ReconcileQuote::from(QuoteWire::Zero), ReconcileQuote::Zero);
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
    fn balance_response_distinguishes_zero_negative_not_opened_and_storage_failure() {
        let zero = SignedMoney {
            currency: Currency::Usd,
            minor_units: 0,
        };
        let zero_resp = BalanceResponse::from(zero);
        assert_eq!(
            zero_resp,
            BalanceResponse {
                amount: SignedMoneyWire {
                    currency: CurrencyCode::Usd,
                    minor_units: 0,
                },
            }
        );
        assert_eq!(
            BalanceResponse::from_lookup::<&str>(Ok(Some(zero))),
            Ok(zero_resp)
        );
        let negative = SignedMoney {
            currency: Currency::Usd,
            minor_units: -1_500_000_000,
        };
        assert_eq!(
            BalanceResponse::from_lookup::<&str>(Ok(Some(negative))),
            Ok(BalanceResponse {
                amount: SignedMoneyWire {
                    currency: CurrencyCode::Usd,
                    minor_units: -1_500_000_000,
                },
            })
        );
        let cny = SignedMoney {
            currency: Currency::Cny,
            minor_units: 1_000_000_000,
        };
        assert_eq!(
            BalanceResponse::from_lookup::<&str>(Ok(Some(cny))),
            Ok(BalanceResponse {
                amount: SignedMoneyWire {
                    currency: CurrencyCode::Cny,
                    minor_units: 1_000_000_000,
                },
            })
        );
        let not_opened = BalanceResponse::from_lookup::<&str>(Ok(None));
        assert_eq!(not_opened, Err(ErrorCode::NotOpened));
        assert_eq!(ErrorCode::NotOpened.status(), 404);
        let read_failed = BalanceResponse::from_lookup(Err(WalletError::Storage("db down")));
        assert_eq!(read_failed, Err(ErrorCode::Storage));
        assert_eq!(ErrorCode::Storage.status(), 500);
        assert_ne!(not_opened, read_failed);
        assert_eq!(
            BalanceResponse::from_lookup(Err(WalletError::<&str>::Rejected(
                BillingRejection::Overflow
            ))),
            Err(ErrorCode::Overflow)
        );
        assert_eq!(
            BalanceResponse::from_wallet_balance::<&str>(Ok(zero), |_| true),
            Ok(zero_resp)
        );
        assert_eq!(
            BalanceResponse::from_wallet_balance(Err(WalletError::Storage("missing")), |e| {
                *e == "missing"
            }),
            Err(ErrorCode::NotOpened)
        );
        assert_eq!(
            BalanceResponse::from_wallet_balance(Err(WalletError::Storage("io")), |e| {
                *e == "missing"
            }),
            Err(ErrorCode::Storage)
        );
        assert_eq!(
            BalanceResponse::from_wallet_balance(
                Err(WalletError::<&str>::Rejected(
                    BillingRejection::CurrencyMismatch
                )),
                |_| true,
            ),
            Err(ErrorCode::CurrencyMismatch)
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
                ErrorCode::OverdraftLimitExceeded,
                422,
                "overdraft_limit_exceeded",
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
        for (rejection, code) in [
            (
                BillingRejection::InsufficientBalance,
                ErrorCode::InsufficientBalance,
            ),
            (
                BillingRejection::DuplicateRequest,
                ErrorCode::DuplicateRequest,
            ),
            (BillingRejection::LimitExceeded, ErrorCode::LimitExceeded),
            (
                BillingRejection::CurrencyMismatch,
                ErrorCode::CurrencyMismatch,
            ),
            (BillingRejection::HoldNotFound, ErrorCode::HoldNotFound),
            (
                BillingRejection::OverdraftLimitExceeded,
                ErrorCode::OverdraftLimitExceeded,
            ),
            (BillingRejection::AlreadySettled, ErrorCode::AlreadySettled),
            (
                BillingRejection::AlreadyReleased,
                ErrorCode::AlreadyReleased,
            ),
            (BillingRejection::Unbalanced, ErrorCode::Unbalanced),
            (BillingRejection::Overflow, ErrorCode::Overflow),
            (BillingRejection::HoldMismatch, ErrorCode::HoldMismatch),
            (
                BillingRejection::UnsupportedCurrency,
                ErrorCode::UnsupportedCurrency,
            ),
        ] {
            assert_eq!(ErrorCode::from(rejection), code);
            assert_eq!(
                ErrorCode::from(WalletError::<&str>::Rejected(rejection)),
                code
            );
            assert_eq!(
                ErrorCode::from(ReconcileError::Wallet(WalletError::<&str>::Rejected(
                    rejection
                ))),
                code
            );
        }
        assert_eq!(
            ErrorCode::from(WalletError::<&str>::Storage("x")),
            ErrorCode::Storage
        );
        for (err, code) in [
            (
                ReconcileError::<&str>::NotSuspended,
                ErrorCode::NotSuspended,
            ),
            (ReconcileError::<&str>::WrongAction, ErrorCode::WrongAction),
            (
                ReconcileError::<&str>::AmountChanged,
                ErrorCode::AmountChanged,
            ),
            (
                ReconcileError::<&str>::MissingPrice,
                ErrorCode::MissingPrice,
            ),
            (ReconcileError::<&str>::ZeroPrice, ErrorCode::ZeroPrice),
            (
                ReconcileError::<&str>::Wallet(WalletError::Storage("x")),
                ErrorCode::Storage,
            ),
        ] {
            assert_eq!(ErrorCode::from(err), code);
        }
    }
}
