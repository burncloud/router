mod common;
mod cases {
    use super::common;
    use billing::errors::{FundingError, FundingRejection};
    use identity::errors::KeyLifecycleRejection;
    use identity::model::{IssuedKey, KeyPlaintext, KeyPrefix};
    use kernel::model::{AccountId, CreditId, Currency, KeyId};
    use relay_admin::{
        AccountWire, CreditIdWire, CreditRequest, CreditResponse, CurrencyCode, ErrorBody,
        ErrorCode, IssueKeyRequest, IssueKeyResponse, MoneyWire, OpenAccountRequest,
        OpenAccountResponse, CREDIT, ISSUE_KEY, OPEN_ACCOUNT,
    };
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
    fn paths_and_json_roundtrip() {
        for route in [OPEN_ACCOUNT, CREDIT, ISSUE_KEY] {
            assert_eq!(route.method, "POST");
            assert!(route.path.starts_with("/admin/v1/"));
        }
        assert_ne!(OPEN_ACCOUNT.path, CREDIT.path);
        assert_ne!(CREDIT.path, ISSUE_KEY.path);
        common::lock::<OpenAccountRequest>(r#"{"account":"a","currency":"USD"}"#);
        common::lock::<OpenAccountRequest>(r#"{"account":"a","currency":"CNY"}"#);
        common::lock::<CreditRequest>(
            r#"{"account":"a","credit_id":"c","amount":{"currency":"CNY","minor_units":2}}"#,
        );
        common::lock::<IssueKeyRequest>(r#"{"account":"a"}"#);
        common::lock::<MoneyWire>(r#"{"currency":"USD","minor_units":0}"#);
        common::lock::<OpenAccountResponse>(r#"{"outcome":"created"}"#);
        common::lock::<OpenAccountResponse>(r#"{"outcome":"already_open"}"#);
        common::lock::<CreditResponse>(r#"{"outcome":"applied"}"#);
        common::lock::<CreditResponse>(r#"{"outcome":"already_applied"}"#);
        let issued = IssueKeyResponse::from(IssuedKey {
            key: KeyId("k".to_owned()),
            plaintext: KeyPlaintext("k".to_owned()),
            prefix: KeyPrefix("p".to_owned()),
        });
        common::roundtrip(&issued, r#"{"key_id":"k","plaintext":"k","prefix":"p"}"#);
        common::reject_extra::<IssueKeyResponse>(r#"{"key_id":"k","plaintext":"k","prefix":"p"}"#);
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
    }
    #[test]
    fn commands_and_error_codes_match_next() {
        let (account_id, currency) = OpenAccountRequest {
            account: acc("a"),
            currency: CurrencyCode::Cny,
        }
        .into_parts();
        assert_eq!(account_id, AccountId("a".to_owned()));
        assert_eq!(currency, Currency::Cny);
        let (account_id, credit_id, amount) = credit("c", 9).into_parts().expect("credit");
        assert_eq!(account_id, AccountId("a".to_owned()));
        assert_eq!(credit_id, CreditId("c".to_owned()));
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
            AccountId("a".to_owned())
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
        assert_eq!(
            ErrorCode::from_issue(KeyLifecycleRejection::AccountUnavailable),
            ErrorCode::AccountUnavailable
        );
        assert_eq!(
            ErrorCode::from_issue(KeyLifecycleRejection::UnknownKey),
            ErrorCode::UnknownKey
        );
        assert_eq!(
            ErrorCode::from_issue(KeyLifecycleRejection::AlreadyInactive),
            ErrorCode::AlreadyInactive
        );
    }
}
