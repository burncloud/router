#[path = "../../../tests/fixtures.rs"]
pub mod fixtures;

mod common;
mod cases {
    use super::common;
    use crate::fixtures;
    use billing::errors::{FundingError, FundingRejection};
    use billing::model::{Credited, Opened};
    use identity::errors::{KeyLifecycleError, KeyLifecycleRejection};

    use kernel::model::{AccountId, Currency, Money, MINOR_UNITS_PER_MAJOR};
    use relay_admin::{
        AccountWire, CreditIdWire, CreditRequest, CreditResponse, CurrencyCode, ErrorBody,
        ErrorCode, IssueKeyRequest, IssueKeyResponse, MoneyWire, OpenAccountRequest,
        OpenAccountResponse, Route, BALANCE, CONFIRM_PRICE_REVIEW, CREDIT, DISABLE_KEY,
        EXPORT_LEDGER, ISSUE_KEY, LEDGER, LIST_HOLDS, LIST_PRICE_REVIEWS, LOOKUP_UPSTREAM_CHECK,
        OPEN_ACCOUNT, REJECT_PRICE_REVIEW, RELEASE_HOLD, REVOKE_KEY, SETTLE_HOLD,
        START_UPSTREAM_CHECK, USAGE,
    };
    use relay_admin::{
        CatalogStatusWire, UpsertCatalogRequest, UpsertCatalogResponse, UPSERT_CATALOG,
    };
    use std::collections::BTreeSet;
    fn acc(name: &str) -> AccountWire {
        AccountWire(name.to_owned())
    }
    fn usd(n: u64) -> MoneyWire {
        MoneyWire {
            currency: CurrencyCode::Usd,
            minor_units: n,
        }
    }
    fn credit(id: &str, n: u64) -> CreditRequest {
        CreditRequest {
            account: acc("a"),
            credit_id: CreditIdWire(id.to_owned()),
            amount: usd(n),
        }
    }
    #[test]
    fn all_admin_routes_are_locked_and_unique() {
        let all = [
            (OPEN_ACCOUNT, "/admin/v1/accounts"),
            (CREDIT, "/admin/v1/credits"),
            (ISSUE_KEY, "/admin/v1/keys"),
            (REVOKE_KEY, "/admin/v1/keys/revoke"),
            (DISABLE_KEY, "/admin/v1/keys/disable"),
            (BALANCE, "/admin/v1/balances"),
            (USAGE, "/admin/v1/usage"),
            (LIST_HOLDS, "/admin/v1/holds"),
            (SETTLE_HOLD, "/admin/v1/holds/settle"),
            (RELEASE_HOLD, "/admin/v1/holds/release"),
            (LEDGER, "/admin/v1/ledger"),
            (EXPORT_LEDGER, "/admin/v1/ledger/export"),
            (START_UPSTREAM_CHECK, "/admin/v1/upstream-checks"),
            (LOOKUP_UPSTREAM_CHECK, "/admin/v1/upstream-checks/lookup"),
            (LIST_PRICE_REVIEWS, "/admin/v1/price-reviews"),
            (CONFIRM_PRICE_REVIEW, "/admin/v1/price-reviews/confirm"),
            (REJECT_PRICE_REVIEW, "/admin/v1/price-reviews/reject"),
            (UPSERT_CATALOG, "/admin/v1/catalog"),
        ];
        let mut seen = BTreeSet::new();
        for (route, expected_path) in all {
            assert_eq!(
                route,
                Route {
                    method: "POST",
                    path: expected_path,
                }
            );
            assert!(seen.insert(route.path), "duplicate path: {}", route.path);
        }
        assert_eq!(seen.len(), 18);
    }
    #[test]
    fn paths_and_json_roundtrip() -> Result<(), ErrorCode> {
        common::lock::<OpenAccountRequest>(r#"{"account":"a","currency":"USD"}"#);
        common::lock::<OpenAccountRequest>(r#"{"account":"a","currency":"CNY"}"#);
        common::lock::<CreditRequest>(
            r#"{"account":"a","credit_id":"c","amount":{"currency":"CNY","minor_units":2}}"#,
        );
        common::lock::<IssueKeyRequest>(r#"{"account":"a"}"#);
        common::lock::<MoneyWire>(r#"{"currency":"USD","minor_units":0}"#);
        common::lock::<UpsertCatalogRequest>(
            r#"{"model":"gpt-4o-mini","channel":"qiniu","status":"listed","max_output_tokens":16384}"#,
        );
        common::lock::<UpsertCatalogRequest>(
            r#"{"model":"gpt-4o-mini","channel":"qiniu","status":"delisted","max_output_tokens":4096}"#,
        );
        common::lock::<UpsertCatalogResponse>(
            r#"{"model":"gpt-4o-mini","channel":"qiniu","status":"listed","max_output_tokens":16384,"updated_at":1700000000000}"#,
        );
        assert_ne!(CatalogStatusWire::Listed, CatalogStatusWire::Delisted);
        common::rejects::<UpsertCatalogRequest>(
            r#"{"model":"m","channel":"c","status":"active","max_output_tokens":1}"#,
        );
        for (opened, json) in [
            (Opened::Created, r#"{"outcome":"created"}"#),
            (Opened::AlreadyOpen, r#"{"outcome":"already_open"}"#),
        ] {
            common::roundtrip(&OpenAccountResponse::try_from(opened)?, json);
            common::reject_extra::<OpenAccountResponse>(json);
        }
        for (credited, json) in [
            (Credited::Applied, r#"{"outcome":"applied"}"#),
            (Credited::AlreadyApplied, r#"{"outcome":"already_applied"}"#),
        ] {
            common::roundtrip(&CreditResponse::try_from(credited)?, json);
            common::reject_extra::<CreditResponse>(json);
        }
        let issued = IssueKeyResponse::from(fixtures::issued(fixtures::key("k"), "k", "p"));
        common::roundtrip(&issued, r#"{"key_id":"k","plaintext":"k","prefix":"p"}"#);
        common::reject_extra::<IssueKeyResponse>(r#"{"key_id":"k","plaintext":"k","prefix":"p"}"#);
        common::reject_extra::<ErrorBody>(r#"{"code":"storage"}"#);
        common::rejects::<OpenAccountRequest>(r#"{"account":"a","currency":"usd"}"#);
        common::rejects::<OpenAccountRequest>(r#"{"account":"a","currency":"EUR"}"#);
        for json in [
            r#"{"currency":"USD","minor_units":1.5}"#,
            r#"{"currency":"USD","minor_units":1.0}"#,
            r#"{"currency":"USD","minor_units":-1}"#,
            r#"{"currency":"USD","minor_units":"1"}"#,
            r#"{"currency":"USD","minor_units":NaN}"#,
        ] {
            common::rejects::<MoneyWire>(json);
        }
        Ok(())
    }
    #[test]
    fn money_wire_preserves_nano_units() -> Result<(), ErrorCode> {
        let one_usd = fixtures::usd(MINOR_UNITS_PER_MAJOR);
        let wire_usd = MoneyWire::try_from(one_usd)?;
        assert_eq!(wire_usd, usd(1_000_000_000));
        assert_eq!(Money::from(wire_usd), one_usd);
        common::roundtrip(&wire_usd, r#"{"currency":"USD","minor_units":1000000000}"#);
        let one_cny = fixtures::money(Currency::Cny, MINOR_UNITS_PER_MAJOR);
        assert_eq!(Money::from(MoneyWire::try_from(one_cny)?), one_cny);
        Ok(())
    }
    #[test]
    fn key_lifecycle_error_maps_to_error_code() {
        for (rejection, code) in [
            (
                KeyLifecycleRejection::AccountUnavailable,
                ErrorCode::AccountUnavailable,
            ),
            (KeyLifecycleRejection::UnknownKey, ErrorCode::UnknownKey),
            (
                KeyLifecycleRejection::AlreadyInactive,
                ErrorCode::AlreadyInactive,
            ),
        ] {
            assert_eq!(ErrorCode::from_issue(rejection), code);
            assert_eq!(
                ErrorCode::from(KeyLifecycleError::<&str>::Rejected(rejection)),
                code
            );
        }
        assert_eq!(
            ErrorCode::from(KeyLifecycleError::<&str>::Storage("x")),
            ErrorCode::Storage
        );
    }
    #[test]
    fn commands_and_error_codes_match_next() {
        let (account_id, currency) = OpenAccountRequest {
            account: acc("a"),
            currency: CurrencyCode::Cny,
        }
        .into_parts();
        assert_eq!(account_id, fixtures::account("a"));
        assert_eq!(currency, Currency::Cny);
        assert_eq!(
            CreditIdWire(String::new()).to_credit(),
            Err(ErrorCode::EmptyCreditId)
        );
        assert_eq!(
            CreditIdWire("c".to_owned()).to_credit(),
            Ok(fixtures::credit("c"))
        );
        let (account_id, credit_id, amount) = credit("c", 9).into_parts().expect("credit");
        assert_eq!(account_id, fixtures::account("a"));
        assert_eq!(credit_id, fixtures::credit("c"));
        assert_eq!(amount.currency, Currency::Usd);
        assert_eq!(amount.minor_units, 9);
        assert_eq!(
            credit("", 1).into_parts().err(),
            Some(ErrorCode::EmptyCreditId)
        );
        assert_eq!(
            credit("c", 0).into_parts().err(),
            Some(ErrorCode::ZeroAmount)
        );
        assert_eq!(
            AccountId::from(IssueKeyRequest { account: acc("a") }),
            fixtures::account("a")
        );
        let rows = [
            (ErrorCode::UnsupportedCurrency, 422, "unsupported_currency"),
            (ErrorCode::EmptyCreditId, 400, "empty_credit_id"),
            (ErrorCode::ZeroAmount, 400, "zero_amount"),
            (ErrorCode::NotOpened, 404, "not_opened"),
            (ErrorCode::ConflictingCredit, 409, "conflicting_credit"),
            (ErrorCode::Overflow, 422, "overflow"),
            (ErrorCode::AccountUnavailable, 404, "account_unavailable"),
            (ErrorCode::Storage, 500, "storage"),
            (ErrorCode::Unauthorized, 401, "unauthorized"),
        ];
        for (code, status, name) in rows {
            assert_eq!(code.status(), status);
            assert_eq!(code == ErrorCode::Storage, status >= 500);
            common::roundtrip(&ErrorBody { code }, &format!(r#"{{"code":"{name}"}}"#));
        }
        for (rejection, code) in [
            (
                FundingRejection::UnsupportedCurrency,
                ErrorCode::UnsupportedCurrency,
            ),
            (FundingRejection::EmptyCreditId, ErrorCode::EmptyCreditId),
            (FundingRejection::ZeroAmount, ErrorCode::ZeroAmount),
            (FundingRejection::NotOpened, ErrorCode::NotOpened),
            (
                FundingRejection::ConflictingCredit,
                ErrorCode::ConflictingCredit,
            ),
            (FundingRejection::Overflow, ErrorCode::Overflow),
        ] {
            assert_eq!(ErrorCode::from(rejection), code);
            assert_eq!(
                ErrorCode::from(FundingError::<&str>::Rejected(rejection)),
                code
            );
        }
        assert_eq!(
            ErrorCode::from(FundingError::<&str>::Storage("x")),
            ErrorCode::Storage
        );
    }

    #[test]
    fn known_customers_and_currency_extremes_are_lossless() -> Result<(), ErrorCode> {
        use kernel::model::{CustomerType, SignedMoney};
        use relay_admin::{customer::CustomerTypeWire, SignedMoneyWire};
        for (value, wire) in [
            (CustomerType::Cheapest, CustomerTypeWire::Cheapest),
            (CustomerType::Stable, CustomerTypeWire::Stable),
            (CustomerType::Quality, CustomerTypeWire::Quality),
        ] {
            assert_eq!(CustomerTypeWire::try_from(value)?, wire);
            assert_eq!(CustomerType::from(wire), value);
        }
        for currency in [Currency::Usd, Currency::Cny] {
            let amount = fixtures::money(currency, u64::MAX);
            assert_eq!(Money::from(MoneyWire::try_from(amount)?), amount);
            for units in [i64::MIN, 0, i64::MAX] {
                let signed = fixtures::signed(currency, units);
                assert_eq!(
                    SignedMoney::from(SignedMoneyWire::try_from(signed)?),
                    signed
                );
            }
        }
        Ok(())
    }
}
