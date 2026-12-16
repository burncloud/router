//! 按派发号匹配。供应商费用与原进价比对，客户收入只与原售价比对。
use super::{charge, Bill, Error, Line, Verdict};
use serde::Deserialize;
use serde_json::{json, Value};
use sqlx::{postgres::PgRow, Row};

#[derive(Deserialize)]
struct Quote {
    channel: String,
    cost: [u64; 3],
    selling: [u64; 3],
}

#[derive(PartialEq, Eq)]
enum Position {
    Broken,
    Current,
    Previous,
}

pub(super) struct Expected {
    pub(super) trace: String,
    model: String,
    status: Option<i16>,
    local_rejection: bool,
    position: Position,
    same_terms: bool,
    state: String,
    tokens: Option<[u64; 3]>,
    revenue: String,
    quote: Quote,
}

impl Expected {
    pub(super) fn read(row: &PgRow) -> Result<Self, Error> {
        let fields: (Option<i64>, Option<i64>, Option<i64>) = (
            row.try_get("input_tokens")?,
            row.try_get("cached_input_tokens")?,
            row.try_get("output_tokens")?,
        );
        let tokens = match fields {
            (None, None, None) => None,
            (Some(i), Some(c), Some(o)) if i >= 0 && c >= 0 && o >= 0 => {
                Some([i.unsigned_abs(), c.unsigned_abs(), o.unsigned_abs()])
            }
            _ => return Err(Error::Database),
        };
        let quote: Quote =
            serde_json::from_str(row.try_get("quote")?).map_err(|_| Error::Database)?;
        let status: Option<i16> = row.try_get("status")?;
        let local: Option<bool> = row.try_get("local_rejection")?;
        if quote.channel != row.try_get::<&str, _>("channel")?
            || status.is_some() != local.is_some()
        {
            return Err(Error::Database);
        }
        Ok(Self {
            trace: row.try_get("trace")?,
            model: row.try_get("upstream_model")?,
            status,
            local_rejection: local == Some(true),
            position: match (
                row.try_get::<bool, _>("valid_pointer")?,
                row.try_get::<bool, _>("current_attempt")?,
            ) {
                (false, _) => Position::Broken,
                (true, true) => Position::Current,
                (true, false) => Position::Previous,
            },
            same_terms: row.try_get("same_terms")?,
            state: row.try_get("state")?,
            tokens,
            revenue: row.try_get("revenue")?,
            quote,
        })
    }
}

#[derive(Default)]
pub(super) struct Report {
    attempts: usize,
    matched: usize,
    rejected: usize,
    expected: u128,
    unknown: usize,
    pub(super) differences: usize,
    sample: Vec<Value>,
}

impl Report {
    pub(super) fn flag(&mut self, trace: &str, reason: &str) {
        self.differences += 1;
        if self.sample.len() < 100 {
            self.sample.push(json!({"trace":trace,"reason":reason}));
        }
    }

    pub(super) fn compare(&mut self, a: &Expected, line: Option<&Line>) -> Result<(), Error> {
        self.attempts += 1;
        let trace = &a.trace;
        let start = self.differences;
        if a.position == Position::Broken {
            self.flag(trace, "dispatch_pointer");
        }
        if a.position == Position::Current && !a.same_terms {
            self.flag(trace, "pricing_basis");
        }
        if a.local_rejection || a.status.is_some_and(|x| x >= 300) {
            self.rejected += 1;
            if line.is_some() {
                self.flag(trace, "billed_rejection");
            }
            if a.position == Position::Current
                && (a.state != "released" || a.revenue != "0" || a.tokens.is_some())
            {
                self.flag(trace, "rejection_wallet_conflict");
            }
            return Ok(());
        }
        let Some(tokens) = a.tokens.filter(|_| a.position == Position::Current) else {
            self.unknown += 1;
            self.flag(
                trace,
                if line.is_some() {
                    "unverified_supplier_charge"
                } else {
                    "local_usage_unknown"
                },
            );
            return Ok(());
        };
        let cost = charge(tokens, a.quote.cost)?;
        let revenue = charge(tokens, a.quote.selling)?;
        self.expected = self
            .expected
            .checked_add(u128::from(cost))
            .ok_or(Error::Database)?;
        if (a.state != "settled" && !(a.state == "released" && tokens == [0, 0, 0]))
            || revenue.to_string() != a.revenue
        {
            self.flag(trace, "customer_settlement");
        }
        let Some(external) = line else {
            self.flag(trace, "missing_supplier_line");
            return Ok(());
        };
        if external.model != a.model {
            self.flag(trace, "model");
        }
        if external.tokens() != tokens {
            self.flag(trace, "token_breakdown");
        }
        if external.amount()? != cost {
            self.flag(trace, "supplier_cost");
        }
        if self.differences == start {
            self.matched += 1;
        }
        Ok(())
    }

    pub(super) fn verdict(self, bill: &Bill, billed: u128, gaps: i64, wallet: &Verdict) -> Verdict {
        let clean = wallet.clean && self.attempts > 0 && self.differences == 0 && gaps == 0;
        let data = json!({"action":"supplier","verified_signature":true,"matched":clean,
          "statement_id":bill.statement_id,"channel":bill.channel,"from_ms":bill.from_ms,"until_ms":bill.until_ms,
          "attempts":self.attempts,"matched_lines":self.matched,"rejections":self.rejected,
          "unverified_attempts":self.unknown,"legacy_gaps":gaps,"supplier_lines":bill.lines.len(),
          "billed_nanos":billed.to_string(),"known_expected_nanos":self.expected.to_string(),
          "differences":self.differences,"omitted":self.differences-self.sample.len(),
          "sample":self.sample,"wallet":wallet.data});
        Verdict { clean, data }
    }
}

#[cfg(test)]
mod rows;

#[cfg(test)]
mod checks {
    use super::*;
    fn current() -> Expected {
        Expected {
            trace: "t".into(),
            model: "model".into(),
            status: Some(200),
            local_rejection: false,
            position: Position::Current,
            same_terms: true,
            state: "settled".into(),
            tokens: Some([2, 0, 3]),
            revenue: "10".into(),
            quote: Quote {
                channel: "c".into(),
                cost: [1_000_000; 3],
                selling: [2_000_000; 3],
            },
        }
    }
    fn billed() -> Line {
        Line {
            id: "id".into(),
            trace: "t".into(),
            model: "model".into(),
            input_tokens: 2,
            cached_input_tokens: 0,
            output_tokens: 3,
            cost_nanos: "5".into(),
        }
    }
    fn compare(a: &Expected, b: Option<&Line>) -> Report {
        let mut r = Report::default();
        r.compare(a, b).unwrap();
        r
    }
    #[test]
    fn supplier_and_wallet_amounts_use_separate_terms() {
        let a = current();
        let line = billed();
        let ok = compare(&a, Some(&line));
        assert_eq!(
            (ok.attempts, ok.expected, ok.matched, ok.differences),
            (1, 5, 1, 0)
        );
        assert_eq!(
            compare(&a, None).sample[0]["reason"],
            "missing_supplier_line"
        );
        for (bad, reason) in [
            (
                Line {
                    model: "other".into(),
                    ..billed()
                },
                "model",
            ),
            (
                Line {
                    input_tokens: 3,
                    ..billed()
                },
                "token_breakdown",
            ),
            (
                Line {
                    cost_nanos: "4".into(),
                    ..billed()
                },
                "supplier_cost",
            ),
        ] {
            let r = compare(&a, Some(&bad));
            assert_eq!((r.differences, r.matched), (1, 0));
            assert_eq!(r.sample[0]["reason"], reason);
        }
        for (bad, reason) in [
            (
                Expected {
                    revenue: "5".into(),
                    ..current()
                },
                "customer_settlement",
            ),
            (
                Expected {
                    state: "released".into(),
                    ..current()
                },
                "customer_settlement",
            ),
            (
                Expected {
                    same_terms: false,
                    ..current()
                },
                "pricing_basis",
            ),
            (
                Expected {
                    position: Position::Previous,
                    ..current()
                },
                "unverified_supplier_charge",
            ),
            (
                Expected {
                    position: Position::Broken,
                    ..current()
                },
                "dispatch_pointer",
            ),
        ] {
            assert_eq!(compare(&bad, Some(&line)).sample[0]["reason"], reason);
        }
    }
    #[test]
    fn zero_usage_matches_a_release_but_not_an_open_hold() {
        let line = Line {
            input_tokens: 0,
            output_tokens: 0,
            cost_nanos: "0".into(),
            ..billed()
        };
        let mut attempt = Expected {
            state: "released".into(),
            tokens: Some([0; 3]),
            revenue: "0".into(),
            ..current()
        };
        let released = compare(&attempt, Some(&line));
        assert_eq!((released.matched, released.differences), (1, 0));
        attempt.state = "open".into();
        let pending = compare(&attempt, Some(&line));
        assert_eq!((pending.matched, pending.differences), (0, 1));
        assert_eq!(pending.sample[0]["reason"], "customer_settlement");
    }
    #[test]
    fn rejections_must_not_have_charges_or_current_usage() {
        let clean = || Expected {
            status: Some(300),
            state: "released".into(),
            revenue: "0".into(),
            tokens: None,
            ..current()
        };
        let a = clean();
        let ok = compare(&a, None);
        assert_eq!((ok.rejected, ok.differences, ok.attempts), (1, 0, 1));
        assert_eq!(
            compare(&a, Some(&billed())).sample[0]["reason"],
            "billed_rejection"
        );
        for bad in [
            Expected {
                state: "open".into(),
                ..clean()
            },
            Expected {
                tokens: Some([0; 3]),
                ..clean()
            },
            Expected {
                revenue: "1".into(),
                ..clean()
            },
        ] {
            assert_eq!(
                compare(&bad, None).sample[0]["reason"],
                "rejection_wallet_conflict"
            );
        }
        let prior = Expected {
            position: Position::Previous,
            status: Some(500),
            ..current()
        };
        assert_eq!(compare(&prior, None).differences, 0);
        let local = Expected {
            local_rejection: true,
            status: Some(299),
            ..clean()
        };
        assert_eq!(compare(&local, None).rejected, 1);
        let unavailable = Expected {
            tokens: None,
            status: Some(299),
            ..current()
        };
        let r = compare(&unavailable, None);
        assert_eq!((r.unknown, r.rejected), (1, 0));
        assert_eq!(r.sample[0]["reason"], "local_usage_unknown");
    }
    #[test]
    fn clean_verdict_requires_complete_history_and_balanced_wallet() {
        let bill: Bill =
            serde_json::from_value(json!({"schema":"burncloud.supplier.v1","statement_id":"s",
            "channel":"c","currency":"USD","from_ms":0,"until_ms":10,"lines":[]}))
            .unwrap();
        let wallet = |clean| Verdict {
            clean,
            data: Value::Null,
        };
        let report = || compare(&current(), Some(&billed()));
        assert!(report().verdict(&bill, 5, 0, &wallet(true)).clean);
        assert!(!report().verdict(&bill, 5, 1, &wallet(true)).clean);
        assert!(!report().verdict(&bill, 5, 0, &wallet(false)).clean);
        assert!(!Report::default().verdict(&bill, 0, 0, &wallet(true)).clean);
        let mut r = report();
        for _ in 0..103 {
            r.flag("t", "mismatch");
        }
        let bad = r.verdict(&bill, 5, 0, &wallet(true));
        assert!(!bad.clean);
        assert_eq!(bad.data["sample"].as_array().unwrap().len(), 100);
        assert_eq!(bad.data["omitted"], 3);
    }
}
