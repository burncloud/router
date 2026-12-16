#[path = "../../../tests/fixtures.rs"]
pub mod fixtures;

mod common;
mod cases {
    use super::common;
    use crate::fixtures;
    use billing::model::{Direction, Entry, EntryRef, LedgerAccount};
    use kernel::model::{Currency, KeyId};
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

    fn entry(
        reference: EntryRef,
        account: LedgerAccount,
        key: Option<KeyId>,
        direction: Direction,
        currency: Currency,
        minor_units: u64,
        at: u64,
    ) -> Entry {
        fixtures::entry_without_basis(
            reference,
            account,
            key,
            direction,
            fixtures::money(currency, minor_units),
            fixtures::at(at),
        )
    }

    #[test]
    fn entry_converts_to_and_from_ledger_line() -> Result<(), ErrorCode> {
        let cases = [
            (
                entry(
                    EntryRef::Credit(fixtures::credit("c")),
                    LedgerAccount::Available(fixtures::account("a")),
                    None,
                    Direction::Credit,
                    Currency::Cny,
                    8,
                    3,
                ),
                line(),
                LINE,
            ),
            (
                entry(
                    EntryRef::Request(fixtures::request("r")),
                    LedgerAccount::Held(fixtures::account("a")),
                    Some(fixtures::key("k")),
                    Direction::Debit,
                    Currency::Usd,
                    5,
                    9,
                ),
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
                entry(
                    EntryRef::Request(fixtures::request("r2")),
                    LedgerAccount::Revenue,
                    None,
                    Direction::Credit,
                    Currency::Usd,
                    12,
                    10,
                ),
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
                entry(
                    EntryRef::Credit(fixtures::credit("c2")),
                    LedgerAccount::Funding,
                    None,
                    Direction::Debit,
                    Currency::Cny,
                    20,
                    11,
                ),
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
            let wire = LedgerLine::try_from(entry.clone())?;
            assert_eq!(wire, expected_line);
            common::roundtrip(&wire, json);
            let roundtripped = Entry::try_from(wire).expect("valid ledger line");
            assert_eq!(roundtripped, entry);
        }
        Ok(())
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
