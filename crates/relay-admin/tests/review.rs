mod common;
mod cases {
    use super::common;
    use billing::model::{Direction, Entry, EntryRef, LedgerAccount};
    use kernel::model::{AccountId, CreditId, Currency, KeyId, Money, RequestId, UnixMillis};
    use relay_admin::{
        AccountWire, CurrencyCode, DifferenceItem, EntryRefWire, ErrorCode, ExportFormat,
        ExportLedgerRequest, ExportLedgerResponse, KeyIdWire, LedgerAccountWire, LedgerDirection,
        LedgerLine, LedgerQuery, LedgerResponse, LookupUpstreamCheck, MoneyWire, PriceReview,
        PriceReviewAction, PriceReviewList, Route, StartUpstreamCheck, UpstreamCheck,
        CONFIRM_PRICE_REVIEW, EXPORT_LEDGER, LEDGER, LIST_PRICE_REVIEWS, LOOKUP_UPSTREAM_CHECK,
        REJECT_PRICE_REVIEW, START_UPSTREAM_CHECK,
    };

    fn line() -> LedgerLine {
        LedgerLine {
            reference: EntryRefWire::Credit("c".to_owned()),
            account: LedgerAccountWire::Available(AccountWire("a".to_owned())),
            key_id: None,
            direction: LedgerDirection::Credit,
            amount: MoneyWire {
                currency: CurrencyCode::Cny,
                minor_units: 8,
            },
            at: 3,
        }
    }
    const LINE: &str = r#"{"reference":{"credit":"c"},"account":{"available":"a"},"key_id":null,"direction":"credit","amount":{"currency":"CNY","minor_units":8},"at":3}"#;

    #[test]
    fn paths_and_json() {
        for (route, expected_path) in [
            (LEDGER, "/admin/v1/ledger"),
            (EXPORT_LEDGER, "/admin/v1/ledger/export"),
            (START_UPSTREAM_CHECK, "/admin/v1/upstream-checks"),
            (LOOKUP_UPSTREAM_CHECK, "/admin/v1/upstream-checks/lookup"),
            (LIST_PRICE_REVIEWS, "/admin/v1/price-reviews"),
            (CONFIRM_PRICE_REVIEW, "/admin/v1/price-reviews/confirm"),
            (REJECT_PRICE_REVIEW, "/admin/v1/price-reviews/reject"),
        ] {
            assert_eq!(
                route,
                Route {
                    method: "POST",
                    path: expected_path,
                }
            );
        }
        common::lock::<LedgerQuery>(r#"{"account":"a","since":1,"until":2}"#);
        common::lock::<LedgerLine>(LINE);
        common::lock::<LedgerLine>(
            r#"{"reference":{"request":"r"},"account":{"held":"a"},"key_id":"k","direction":"debit","amount":{"currency":"USD","minor_units":5},"at":9}"#,
        );
        common::lock::<LedgerLine>(
            r#"{"reference":{"request":"r"},"account":"revenue","key_id":null,"direction":"credit","amount":{"currency":"USD","minor_units":5},"at":9}"#,
        );
        common::lock::<LedgerLine>(
            r#"{"reference":{"credit":"c"},"account":"funding","key_id":null,"direction":"debit","amount":{"currency":"CNY","minor_units":8},"at":3}"#,
        );
        for bad_line in [
            r#"{"reference":{"credit":"c"},"account":{"available":"a"},"key_id":null,"direction":"credit","amount":{"currency":"CNY","minor_units":8.5},"at":3}"#,
            r#"{"reference":{"credit":"c"},"account":{"available":"a"},"key_id":null,"direction":"credit","amount":{"currency":"CNY","minor_units":-1},"at":3}"#,
            r#"{"reference":{"credit":"c"},"account":{"available":"a"},"key_id":null,"direction":"credit","amount":{"currency":"CNY","minor_units":"8"},"at":3}"#,
        ] {
            common::rejects::<LedgerLine>(bad_line);
        }
        common::lock::<LedgerResponse>(r#"{"entries":[]}"#);
        common::lock::<LedgerResponse>(&format!(r#"{{"entries":[{LINE}]}}"#));
        common::lock::<ExportLedgerRequest>(
            r#"{"account":"a","since":1,"until":2,"format":"json"}"#,
        );
        common::lock::<ExportLedgerResponse>(&format!(r#"{{"format":"json","entries":[{LINE}]}}"#));
        common::rejects::<ExportLedgerRequest>(
            r#"{"account":"a","since":1,"until":2,"format":"pdf"}"#,
        );
        common::rejects::<ExportFormat>(r#""csv""#);
        common::lock::<StartUpstreamCheck>("{}");
        common::reject_extra::<StartUpstreamCheck>("{}");
        common::lock::<LookupUpstreamCheck>(r#"{"id":"run"}"#);
        common::lock::<DifferenceItem>(r#"{"id":"d","state":"no_difference"}"#);
        common::lock::<DifferenceItem>(r#"{"id":"d","state":"has_difference"}"#);
        common::lock::<UpstreamCheck>(
            r#"{"id":"run","state":"has_difference","items":[{"id":"d","state":"no_difference"}]}"#,
        );
        common::lock::<PriceReview>(r#"{"id":"p","state":"pending"}"#);
        common::lock::<PriceReview>(r#"{"id":"p","state":"confirmed"}"#);
        common::lock::<PriceReview>(r#"{"id":"p","state":"rejected"}"#);
        common::lock::<PriceReviewList>(r#"{"items":[{"id":"p","state":"pending"}]}"#);
        common::lock::<PriceReviewAction>(r#"{"id":"p"}"#);
        common::reject_extra::<LedgerQuery>(r#"{"account":"a","since":1,"until":2}"#);
        common::reject_extra::<PriceReview>(r#"{"id":"p","state":"confirmed"}"#);
    }

    #[test]
    fn entry_converts_to_and_from_ledger_line() {
        let cases = [
            (
                Entry {
                    reference: EntryRef::Credit(CreditId("c".to_owned())),
                    account: LedgerAccount::Available(AccountId("a".to_owned())),
                    key: None,
                    direction: Direction::Credit,
                    amount: Money {
                        currency: Currency::Cny,
                        minor_units: 8,
                    },
                    at: UnixMillis(3),
                    basis: None,
                },
                line(),
                LINE,
            ),
            (
                Entry {
                    reference: EntryRef::Request(RequestId("r".to_owned())),
                    account: LedgerAccount::Held(AccountId("a".to_owned())),
                    key: Some(KeyId("k".to_owned())),
                    direction: Direction::Debit,
                    amount: Money {
                        currency: Currency::Usd,
                        minor_units: 5,
                    },
                    at: UnixMillis(9),
                    basis: None,
                },
                LedgerLine {
                    reference: EntryRefWire::Request("r".to_owned()),
                    account: LedgerAccountWire::Held(AccountWire("a".to_owned())),
                    key_id: Some(KeyIdWire("k".to_owned())),
                    direction: LedgerDirection::Debit,
                    amount: MoneyWire {
                        currency: CurrencyCode::Usd,
                        minor_units: 5,
                    },
                    at: 9,
                },
                r#"{"reference":{"request":"r"},"account":{"held":"a"},"key_id":"k","direction":"debit","amount":{"currency":"USD","minor_units":5},"at":9}"#,
            ),
            (
                Entry {
                    reference: EntryRef::Request(RequestId("r2".to_owned())),
                    account: LedgerAccount::Revenue,
                    key: None,
                    direction: Direction::Credit,
                    amount: Money {
                        currency: Currency::Usd,
                        minor_units: 12,
                    },
                    at: UnixMillis(10),
                    basis: None,
                },
                LedgerLine {
                    reference: EntryRefWire::Request("r2".to_owned()),
                    account: LedgerAccountWire::Revenue,
                    key_id: None,
                    direction: LedgerDirection::Credit,
                    amount: MoneyWire {
                        currency: CurrencyCode::Usd,
                        minor_units: 12,
                    },
                    at: 10,
                },
                r#"{"reference":{"request":"r2"},"account":"revenue","key_id":null,"direction":"credit","amount":{"currency":"USD","minor_units":12},"at":10}"#,
            ),
            (
                Entry {
                    reference: EntryRef::Credit(CreditId("c2".to_owned())),
                    account: LedgerAccount::Funding,
                    key: None,
                    direction: Direction::Debit,
                    amount: Money {
                        currency: Currency::Cny,
                        minor_units: 20,
                    },
                    at: UnixMillis(11),
                    basis: None,
                },
                LedgerLine {
                    reference: EntryRefWire::Credit("c2".to_owned()),
                    account: LedgerAccountWire::Funding,
                    key_id: None,
                    direction: LedgerDirection::Debit,
                    amount: MoneyWire {
                        currency: CurrencyCode::Cny,
                        minor_units: 20,
                    },
                    at: 11,
                },
                r#"{"reference":{"credit":"c2"},"account":"funding","key_id":null,"direction":"debit","amount":{"currency":"CNY","minor_units":20},"at":11}"#,
            ),
        ];
        for (entry, expected_line, json) in cases {
            let wire = LedgerLine::from(entry.clone());
            assert_eq!(wire, expected_line);
            common::roundtrip(&wire, json);
            let roundtripped = Entry::try_from(wire).expect("valid ledger line");
            assert_eq!(roundtripped, entry);
        }
    }

    #[test]
    fn ledger_line_reverse_conversion_rejects_empty_credit_id() {
        let mut empty_credit = line();
        empty_credit.reference = EntryRefWire::Credit(String::new());
        assert_eq!(Entry::try_from(empty_credit), Err(ErrorCode::EmptyCreditId));
        let parsed: LedgerLine = serde_json::from_str(
            r#"{"reference":{"credit":""},"account":{"available":"a"},"key_id":null,"direction":"credit","amount":{"currency":"CNY","minor_units":8},"at":3}"#,
        )
        .expect("parse json");
        assert_eq!(Entry::try_from(parsed), Err(ErrorCode::EmptyCreditId));
    }
}
