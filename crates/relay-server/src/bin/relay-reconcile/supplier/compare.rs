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
