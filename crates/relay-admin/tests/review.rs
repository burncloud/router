mod common;
mod cases {
    use super::common;
    use billing::model::{Direction, EntryRef, LedgerAccount};
    use kernel::model::{CreditId, UnixMillis};
    use relay_admin::{
        AccountWire, CurrencyCode, EntryRefWire, ExportFormat, ExportLedgerRequest,
        ExportLedgerResponse, LedgerAccountWire, LedgerDirection, LedgerLine, LedgerQuery,
        LedgerResponse, LookupUpstreamCheck, MoneyWire, PriceReview, PriceReviewAction,
        PriceReviewList, StartUpstreamCheck, UpstreamCheck, CONFIRM_PRICE_REVIEW, EXPORT_LEDGER,
        LEDGER, LIST_PRICE_REVIEWS, LOOKUP_UPSTREAM_CHECK, REJECT_PRICE_REVIEW,
        START_UPSTREAM_CHECK,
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
        assert_eq!(CONFIRM_PRICE_REVIEW.method, "POST");
        assert_eq!(REJECT_PRICE_REVIEW.method, "POST");
        assert_ne!(CONFIRM_PRICE_REVIEW.path, REJECT_PRICE_REVIEW.path);
        assert!(CONFIRM_PRICE_REVIEW.path.ends_with("/confirm"));
        assert!(REJECT_PRICE_REVIEW.path.ends_with("/reject"));
        for route in [
            LEDGER,
            EXPORT_LEDGER,
            START_UPSTREAM_CHECK,
            LOOKUP_UPSTREAM_CHECK,
            LIST_PRICE_REVIEWS,
        ] {
            assert_eq!(route.method, "POST");
            assert!(route.path.starts_with("/admin/v1/"));
        }
        common::lock::<LedgerQuery>(r#"{"account":"a","since":1,"until":2}"#);
        common::lock::<LedgerLine>(LINE);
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
        common::lock::<UpstreamCheck>(
            r#"{"id":"run","state":"has_difference","items":[{"id":"d","state":"no_difference"}]}"#,
        );
        common::lock::<PriceReviewList>(r#"{"items":[{"id":"p","state":"pending"}]}"#);
        common::lock::<PriceReviewAction>(r#"{"id":"p"}"#);
        common::reject_extra::<LedgerQuery>(r#"{"account":"a","since":1,"until":2}"#);
        common::reject_extra::<PriceReview>(r#"{"id":"p","state":"confirmed"}"#);
    }

    #[test]
    fn ledger_line_matches_entry() {
        let entry = billing::model::Entry::from(line());
        assert_eq!(entry.reference, EntryRef::Credit(CreditId("c".to_owned())));
        assert!(matches!(entry.account, LedgerAccount::Available(_)));
        assert_eq!(entry.key, None);
        assert_eq!(entry.direction, Direction::Credit);
        assert_eq!(entry.amount.minor_units, 8);
        assert_eq!(entry.at, UnixMillis(3));
    }
}
