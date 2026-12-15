//! 按本地登记时间和原渠道核对签名账单。离线复核不发起付款、释放或补结。
//! 缺少登记时刻时，冻结或报价已进入留痕期的记录会阻止整个渠道被判为通过。
use super::{Error, Verdict};
use billing::model::TokenUsage;
use billing::ports::Pricing;
use billing_domain::{ModelPrice, NanosPerMillionTokens};
use kernel::model::Currency;
use ring::signature::{UnparsedPublicKey, ED25519};
use serde::Deserialize;
use sqlx::PgConnection;
use std::collections::{BTreeMap, BTreeSet};

mod compare;
#[cfg(test)]
mod snapshots;
#[cfg(test)]
mod tests;

const MAX_ROWS: usize = 4096;
const GAPS: &str = "SELECT count(*) FROM relay_dispatches d JOIN holds h USING(account,request)
         WHERE d.channel=$1 AND NOT EXISTS(SELECT 1 FROM relay_attempts a WHERE a.trace=d.trace)
           AND (h.created_at >= $2 OR (d.quote::jsonb->>'at')::bigint >= $2)";

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Control {
    public_key: String,
    statement_id: String,
    channel: String,
    from_ms: i64,
    until_ms: i64,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Bill {
    schema: String,
    statement_id: String,
    channel: String,
    currency: String,
    from_ms: i64,
    until_ms: i64,
    #[serde(deserialize_with = "named_lines")]
    lines: Vec<Line>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Line {
    id: String,
    trace: String,
    model: String,
    input_tokens: u64,
    cached_input_tokens: u64,
    output_tokens: u64,
    cost_nanos: String,
}

fn named_lines<'de, D: serde::Deserializer<'de>>(deserializer: D) -> Result<Vec<Line>, D::Error> {
    use serde::de::{self, MapAccess, SeqAccess, Visitor};
    struct Object(Line);
    impl<'de> Deserialize<'de> for Object {
        fn deserialize<D: serde::Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
            struct Fields;
            impl<'de> Visitor<'de> for Fields {
                type Value = Object;
                fn expecting(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                    f.write_str("a statement object")
                }
                fn visit_map<M: MapAccess<'de>>(self, m: M) -> Result<Self::Value, M::Error> {
                    Line::deserialize(de::value::MapAccessDeserializer::new(m)).map(Object)
                }
            }
            d.deserialize_map(Fields)
        }
    }
    struct Lines;
    impl<'de> Visitor<'de> for Lines {
        type Value = Vec<Line>;
        fn expecting(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            f.write_str("an array of statement objects")
        }
        fn visit_seq<A: SeqAccess<'de>>(self, mut values: A) -> Result<Self::Value, A::Error> {
            let mut lines = Vec::new();
            while let Some(Object(line)) = values.next_element()? {
                if lines.len() == MAX_ROWS {
                    return Err(de::Error::custom("statement row limit"));
                }
                lines.push(line);
            }
            Ok(lines)
        }
    }
    deserializer.deserialize_seq(Lines)
}

impl Line {
    fn tokens(&self) -> [u64; 3] {
        [
            self.input_tokens,
            self.cached_input_tokens,
            self.output_tokens,
        ]
    }
    fn amount(&self) -> Result<u64, Error> {
        let n = self.cost_nanos.parse::<u64>().map_err(|_| Error::Invalid)?;
        if self.cost_nanos != n.to_string() {
            return Err(Error::Invalid);
        }
        Ok(n)
    }
}

fn id(text: &str) -> bool {
    (1..=128).contains(&text.len())
        && text
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b"._:/-".contains(&b))
}

fn uuid(text: &str) -> bool {
    let b = text.as_bytes();
    b.len() == 36
        && b[14] == b'4'
        && matches!(b[19], b'8' | b'9' | b'a' | b'b')
        && b.iter().enumerate().all(|(i, x)| {
            if matches!(i, 8 | 13 | 18 | 23) {
                *x == b'-'
            } else {
                x.is_ascii_hexdigit() && !x.is_ascii_uppercase()
            }
        })
}

fn validate(bill: &Bill) -> Result<(), Error> {
    if bill.schema != "burncloud.supplier.v1"
        || bill.currency != "USD"
        || !id(&bill.channel)
        || !id(&bill.statement_id)
        || bill.from_ms < 0
        || bill.until_ms <= bill.from_ms
        || bill.lines.len() > MAX_ROWS
    {
        return Err(Error::Invalid);
    }
    let mut ids = BTreeSet::new();
    let mut traces = BTreeSet::new();
    for line in &bill.lines {
        if !id(&line.id)
            || !uuid(&line.trace)
            || !ids.insert(&line.id)
            || !traces.insert(&line.trace)
            || !(1..=256).contains(&line.model.len())
            || line.model.chars().any(char::is_control)
            || line.tokens().iter().any(|x| i64::try_from(*x).is_err())
        {
            return Err(Error::Invalid);
        }
        line.amount()?;
    }
    Ok(())
}

fn unhex<const N: usize>(raw: &str) -> Result<[u8; N], Error> {
    if !raw.is_ascii() || raw.len() != N * 2 {
        return Err(Error::Invalid);
    }
    let mut result = [0_u8; N];
    for (byte, chunk) in result.iter_mut().zip(raw.as_bytes().as_chunks::<2>().0) {
        let digit = |c: u8| match c {
            b'0'..=b'9' => Ok(c - b'0'),
            b'a'..=b'f' => Ok(c - b'a' + 10),
            _ => Err(Error::Invalid),
        };
        *byte = (digit(chunk[0])? << 4) | digit(chunk[1])?;
    }
    Ok(result)
}

pub(super) fn authenticate(raw: &str, signature: &str, c: &Control) -> Result<Bill, Error> {
    let key = UnparsedPublicKey::new(&ED25519, unhex::<32>(&c.public_key)?);
    key.verify(raw.as_bytes(), &unhex::<64>(signature)?)
        .map_err(|_| Error::Invalid)?;
    if !raw.trim_ascii_start().starts_with('{') {
        return Err(Error::Invalid);
    }
    let bill: Bill = serde_json::from_str(raw).map_err(|_| Error::Invalid)?;
    validate(&bill)?;
    if c.statement_id != bill.statement_id
        || c.channel != bill.channel
        || c.from_ms != bill.from_ms
        || c.until_ms != bill.until_ms
    {
        return Err(Error::Invalid);
    }
    Ok(bill)
}

fn charge(
    [input_tokens, cached_input_tokens, output_tokens]: [u64; 3],
    rates: [u64; 3],
) -> Result<u64, Error> {
    let [input, cached, output] = rates.map(NanosPerMillionTokens::new);
    ModelPrice::new(Currency::Usd, input, cached, output)
        .map_err(|_| Error::Database)?
        .price(&TokenUsage {
            input_tokens,
            cached_input_tokens,
            output_tokens,
        })
        .map(|v| v.minor_units)
        .map_err(|_| Error::Database)
}

pub(super) async fn check(db: &mut PgConnection, bill: &Bill) -> Result<Verdict, Error> {
    let (first, as_of): (i64, i64) = sqlx::query_as(
        "SELECT first_ms,floor(extract(epoch FROM transaction_timestamp())*1000)::bigint
         FROM relay_attempt_epoch WHERE singleton",
    )
    .fetch_one(&mut *db)
    .await?;
    if bill.from_ms < first || bill.until_ms > as_of {
        return Err(Error::Window);
    }
    let attempts = sqlx::query(ATTEMPTS)
        .bind(&bill.channel)
        .bind(bill.from_ms)
        .bind(bill.until_ms)
        .bind(i64::try_from(MAX_ROWS + 1).map_err(|_| Error::Invalid)?)
        .fetch_all(&mut *db)
        .await?;
    if attempts.len() > MAX_ROWS {
        return Err(Error::Window);
    }
    let gaps: i64 = sqlx::query_scalar(GAPS)
        .bind(&bill.channel)
        .bind(first)
        .fetch_one(&mut *db)
        .await?;
    let wallet = super::wallet::check(db).await?;
    let mut other = BTreeMap::new();
    let mut billed = 0_u128;
    for line in &bill.lines {
        other.insert(line.trace.as_str(), line);
        billed = billed
            .checked_add(u128::from(line.amount()?))
            .ok_or(Error::Invalid)?;
    }
    let mut report = compare::Report::default();
    for row in &attempts {
        let expected = compare::Expected::read(row)?;
        let line = other.remove(expected.trace.as_str());
        report.compare(&expected, line)?;
    }
    for trace in other.keys() {
        report.flag(trace, "supplier_only");
    }
    Ok(report.verdict(bill, billed, gaps, &wallet))
}

const ATTEMPTS: &str = r"WITH selected AS (
    SELECT trace,account,request,channel,upstream_model,quote
    FROM relay_attempts WHERE channel=$1 AND registered_ms >= $2 AND registered_ms < $3
    ORDER BY registered_ms,trace LIMIT $4
)
SELECT a.trace::text AS trace,a.channel,a.upstream_model,a.quote,
       r.status,r.local_rejection,(last.trace=a.trace) AS current_attempt,h.state,
       u.input_tokens,u.cached_input_tokens,u.output_tokens,fees.revenue,
       (d.trace IS NOT NULL AND d.accepted=coalesce(final.status BETWEEN 200 AND 299,false)
          AND d.rejected_status IS NOT DISTINCT FROM (CASE WHEN final.status>=300 THEN final.status END)
          AND (h.state<>'released' OR u.request IS NULL OR d.accepted OR d.unreadable OR c.request IS NOT NULL)
       ) AS valid_pointer,
       CASE WHEN h.state='settled' OR (h.state='released' AND u.request IS NOT NULL
            AND NOT d.accepted AND NOT d.unreadable) THEN
          (b.id IS NOT NULL AND
          b.selling_input_currency='usd' AND b.selling_cached_input_currency='usd' AND b.selling_output_currency='usd'
          AND b.cost_input_currency='usd' AND b.cost_cached_input_currency='usd' AND b.cost_output_currency='usd'
          AND a.quote::jsonb=jsonb_build_object('channel',b.channel,'model',b.model,'price',b.price_version,
            'customer',b.customer,'at',b.at,'amount',NULL,
            'cost',jsonb_build_array(b.cost_input,b.cost_cached_input,b.cost_output),
            'selling',jsonb_build_array(b.selling_input,b.selling_cached_input,b.selling_output))
          ) ELSE TRUE END AS same_terms
FROM selected a JOIN holds h ON a.account=h.account AND a.request=h.request
JOIN LATERAL (
    SELECT x.trace,x.channel,x.upstream_model,x.quote FROM relay_attempts x
    WHERE x.account=a.account AND x.request=a.request ORDER BY x.ordinal DESC LIMIT 1
) last ON TRUE
LEFT JOIN relay_attempt_responses r ON r.trace=a.trace
LEFT JOIN relay_attempt_responses final ON final.trace=last.trace
LEFT JOIN relay_dispatches d ON d.trace=last.trace AND d.account=a.account AND d.request=a.request
    AND d.hold_token=h.hold_token AND d.channel=last.channel AND d.upstream_model=last.upstream_model
    AND d.quote=last.quote
LEFT JOIN relay_console_usage u ON d.trace=a.trace AND d.account=u.account AND d.request=u.request
JOIN LATERAL (
    SELECT coalesce(sum(CASE
           WHEN e.account_kind='held' AND e.direction='debit' THEN e.amount::numeric
           WHEN e.account_kind='available' AND e.direction='credit' THEN -e.amount::numeric
           ELSE 0 END),0)::text AS revenue,min(e.basis_id) AS price
    FROM entries e WHERE e.account_id=h.account AND e.entry_key=h.hold_key AND e.currency=h.currency
        AND e.reference_kind='request' AND e.reference=h.request
) fees ON TRUE
LEFT JOIN hold_settlement_contexts c ON h.account=c.account AND h.request=c.request
LEFT JOIN settlement_bases b ON b.id=coalesce(fees.price,CASE WHEN c.resolved_amount IS NOT NULL OR h.state='released' THEN c.basis_id END)
ORDER BY a.trace
";
