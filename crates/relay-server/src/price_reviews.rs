use axum::body::Bytes;
use axum::extract::State;
use axum::http::StatusCode;
use axum::response::{IntoResponse, Response};
use axum::routing::post;
use axum::Router;
use billing::model::TokenPrices;
use kernel::model::{Currency, Money};
use kernel::ports::Clock;
use pricing_guard::{BlockReason, ChangeThreshold, FetchStatus, GuardInput, MappingStatus};
use relay_admin::{
    ErrorCode, PriceReview, PriceReviewAction, PriceReviewList, ReviewState, CONFIRM_PRICE_REVIEW,
    LIST_PRICE_REVIEWS, REJECT_PRICE_REVIEW,
};
use sqlx::{PgPool, Postgres, Transaction};

use crate::admin::{decode, error_response, json_response};
use crate::billing::SystemClock;

const MIGRATE_STATEMENTS: [&str; 7] = [
    "CREATE OR REPLACE FUNCTION router_price_review_decisions_reject_mutation() RETURNS trigger LANGUAGE plpgsql AS $fn$ BEGIN RAISE EXCEPTION '% rejects %', TG_TABLE_NAME, TG_OP USING ERRCODE = 'P0001'; END; $fn$",
    "CREATE TABLE IF NOT EXISTS router_price_review_decisions (pending_id TEXT NOT NULL, decision TEXT NOT NULL, decided_at BIGINT NOT NULL, CONSTRAINT router_price_review_decisions_pkey PRIMARY KEY (pending_id), CONSTRAINT router_price_review_decisions_pending_fk FOREIGN KEY (pending_id) REFERENCES pending_confirmations (id), CONSTRAINT router_price_review_decisions_pending_id_check CHECK (pending_id <> ''), CONSTRAINT router_price_review_decisions_decision_check CHECK (decision IN ('confirmed', 'rejected')), CONSTRAINT router_price_review_decisions_decided_at_check CHECK (decided_at >= 0))",
    "CREATE OR REPLACE TRIGGER router_price_review_decisions_reject_update BEFORE UPDATE ON router_price_review_decisions FOR EACH ROW EXECUTE FUNCTION router_price_review_decisions_reject_mutation()",
    "CREATE OR REPLACE TRIGGER router_price_review_decisions_reject_delete BEFORE DELETE ON router_price_review_decisions FOR EACH ROW EXECUTE FUNCTION router_price_review_decisions_reject_mutation()",
    "CREATE OR REPLACE TRIGGER router_price_review_decisions_reject_truncate BEFORE TRUNCATE ON router_price_review_decisions FOR EACH STATEMENT EXECUTE FUNCTION router_price_review_decisions_reject_mutation()",
    "CREATE OR REPLACE FUNCTION router_selling_reject_rejected_pending() RETURNS trigger LANGUAGE plpgsql AS $fn$ DECLARE is_rejected boolean; BEGIN EXECUTE pg_catalog.format('SELECT EXISTS (SELECT 1 FROM %I.pending_confirmations AS p JOIN %I.router_price_review_decisions AS d ON d.pending_id = p.id WHERE p.candidate_at IS NOT NULL AND p.channel = $1 AND p.model = $2 AND p.candidate_at = $3 AND d.decision = ''rejected'')', TG_TABLE_SCHEMA, TG_TABLE_SCHEMA) INTO is_rejected USING NEW.channel, NEW.model, NEW.effective_at; IF is_rejected THEN RAISE EXCEPTION 'selling_price_versions rejects rejected pending candidate' USING ERRCODE = 'P0001'; END IF; RETURN NEW; END; $fn$",
    "CREATE OR REPLACE TRIGGER router_selling_price_versions_reject_rejected_pending BEFORE INSERT ON selling_price_versions FOR EACH ROW EXECUTE FUNCTION router_selling_reject_rejected_pending()",
];
const LIST_PENDING_SQL: &str = "SELECT p.id FROM pending_confirmations AS p WHERE p.candidate_at IS NOT NULL AND NOT EXISTS (SELECT 1 FROM router_price_review_decisions AS d WHERE d.pending_id = p.id) AND NOT EXISTS (SELECT 1 FROM pending_auto_promotions AS a WHERE a.pending_id = p.id) ORDER BY p.created_at ASC, p.id COLLATE \"C\" ASC";
const LOAD_PENDING_SQL: &str =
    "SELECT channel, model, candidate_at FROM pending_confirmations WHERE id = $1";
const READ_COMMITTED_SQL: &str = "SET TRANSACTION ISOLATION LEVEL READ COMMITTED";
const LOCK_LEGACY_SQL: &str = "SELECT pg_catalog.pg_advisory_xact_lock(pg_catalog.hashtextextended(pg_catalog.concat(pg_catalog.current_schema(), ':', $1::pg_catalog.text), 0::pg_catalog.int8))";
const LOCK_CANDIDATE_SQL: &str = "SELECT pg_catalog.pg_advisory_xact_lock(pg_catalog.hashtextextended($1::pg_catalog.text, 0::pg_catalog.int8))";
const INSPECT_LOCKED_SQL: &str = "SELECT (SELECT decision FROM router_price_review_decisions WHERE pending_id = $1), EXISTS (SELECT 1 FROM pending_auto_promotions WHERE pending_id = $1), EXISTS (SELECT 1 FROM selling_price_versions WHERE channel = $2 AND model = $3 AND effective_at = $4)";
const LOAD_CANDIDATE_PRICES_SQL: &str = "SELECT input_currency, input_minor, cached_input_currency, cached_input_minor, output_currency, output_minor FROM selling_candidate_versions WHERE channel = $1 AND model = $2 AND effective_at = $3";
const PROMOTE_CANDIDATE_SQL: &str = "INSERT INTO selling_price_versions (id, channel, model, input_currency, input_minor, cached_input_currency, cached_input_minor, output_currency, output_minor, effective_at, official, discount, cost_currency, cost_input_minor, cost_cached_input_minor, cost_output_minor) SELECT id, channel, model, input_currency, input_minor, cached_input_currency, cached_input_minor, output_currency, output_minor, effective_at, official, discount, cost_currency, cost_input_minor, cost_cached_input_minor, cost_output_minor FROM selling_candidate_versions WHERE channel = $1 AND model = $2 AND effective_at = $3 ON CONFLICT (channel, model, effective_at) DO NOTHING";
const INSERT_DECISION_SQL: &str = "INSERT INTO router_price_review_decisions (pending_id, decision, decided_at) VALUES ($1, $2, $3) ON CONFLICT (pending_id) DO NOTHING";

pub(crate) async fn migrate_pool(pool: &PgPool) -> Result<(), sqlx::Error> {
    let mut tx = pool.begin().await?;
    for stmt in MIGRATE_STATEMENTS {
        sqlx::query(stmt).execute(&mut *tx).await?;
    }
    tx.commit().await
}

fn is_valid_list_body(body: &[u8]) -> bool {
    body.is_empty()
        || matches!(
            serde_json::from_slice::<serde_json::Value>(body),
            Ok(serde_json::Value::Object(map)) if map.is_empty()
        )
}
fn legacy_lock_key(channel: &str, model: &str, at: i64) -> String {
    format!("{}:{channel}:{}:{model}:{at}", channel.len(), model.len())
}
fn candidate_lock_key(legacy: &str) -> String {
    format!("pricing.candidate:{legacy}")
}

type PendingRow = (String, String, Option<i64>);
type LockedRow = (Option<String>, bool, bool);
type CandidatePriceRow = (String, i64, String, i64, String, i64);
type Tx<'a> = Transaction<'a, Postgres>;
struct PendingTarget {
    channel: String,
    model: String,
    cand_ms: i64,
}
#[derive(Clone)]
pub(crate) struct PriceReviewEndpoints {
    pool: PgPool,
}
impl PriceReviewEndpoints {
    pub(crate) const fn new(pool: PgPool) -> Self {
        Self { pool }
    }
    async fn list(&self) -> Result<Vec<PriceReview>, ErrorCode> {
        let ids: Vec<String> = sqlx::query_scalar(LIST_PENDING_SQL)
            .fetch_all(&self.pool)
            .await
            .map_err(|_| ErrorCode::Storage)?;
        let item = |id| PriceReview {
            id,
            state: ReviewState::Pending,
        };
        Ok(ids.into_iter().map(item).collect())
    }
    async fn load_target(&self, id: &str) -> Result<PendingTarget, ReviewFailure> {
        if id.contains('\0') {
            return Err(ReviewFailure::NotFound);
        }
        let row: Option<PendingRow> = sqlx::query_as(LOAD_PENDING_SQL)
            .bind(id)
            .fetch_optional(&self.pool)
            .await
            .map_err(|_| STORAGE)?;
        let Some((channel, model, Some(cand_ms))) = row else {
            return Err(ReviewFailure::NotFound);
        };
        if cand_ms < 0 {
            return Err(STORAGE);
        }
        Ok(PendingTarget {
            channel,
            model,
            cand_ms,
        })
    }
    async fn confirm(&self, id: &str) -> Result<PriceReview, ReviewFailure> {
        let target = self.load_target(id).await?;
        let (mut tx, (dec, auto, live)) = begin_locked_tx(&self.pool, id, &target)
            .await
            .map_err(|_| STORAGE)?;
        let act = match decide_confirm_action(dec.as_deref(), auto, live) {
            Ok(act) => act,
            Err(code) => return rollback_err(tx, code).await,
        };
        match act {
            ConfirmAction::AlreadyConfirmed => {
                let _ = tx.rollback().await;
            }
            ConfirmAction::RecordConfirmedOnly => commit_decision(tx, id, "confirmed").await?,
            ConfirmAction::PromoteAndRecord => {
                if let Err(code) = promote_in_tx(&mut tx, &target).await {
                    return rollback_err(tx, code).await;
                }
                commit_decision(tx, id, "confirmed").await?;
            }
        }
        Ok(PriceReview {
            id: id.to_owned(),
            state: ReviewState::Confirmed,
        })
    }
    async fn reject(&self, id: &str) -> Result<PriceReview, ReviewFailure> {
        let target = self.load_target(id).await?;
        let (tx, (dec, auto, live)) = begin_locked_tx(&self.pool, id, &target)
            .await
            .map_err(|_| STORAGE)?;
        let act = match decide_reject_action(dec.as_deref(), auto, live) {
            Ok(act) => act,
            Err(code) => return rollback_err(tx, code).await,
        };
        if act == RejectAction::RecordRejected {
            commit_decision(tx, id, "rejected").await?;
        } else {
            let _ = tx.rollback().await;
        }
        Ok(PriceReview {
            id: id.to_owned(),
            state: ReviewState::Rejected,
        })
    }
}
async fn begin_locked_tx<'a>(
    pool: &'a PgPool,
    id: &str,
    t: &PendingTarget,
) -> Result<(Tx<'a>, LockedRow), sqlx::Error> {
    let mut tx = pool.begin().await?;
    let leg = legacy_lock_key(&t.channel, &t.model, t.cand_ms);
    sqlx::query(READ_COMMITTED_SQL).execute(&mut *tx).await?;
    sqlx::query(LOCK_LEGACY_SQL)
        .bind(&leg)
        .execute(&mut *tx)
        .await?;
    let cand = candidate_lock_key(&leg);
    sqlx::query(LOCK_CANDIDATE_SQL)
        .bind(cand)
        .execute(&mut *tx)
        .await?;
    let row = sqlx::query_as(INSPECT_LOCKED_SQL)
        .bind(id)
        .bind(&t.channel)
        .bind(&t.model)
        .bind(t.cand_ms)
        .fetch_one(&mut *tx)
        .await?;
    Ok((tx, row))
}
async fn promote_in_tx(tx: &mut Tx<'_>, t: &PendingTarget) -> Result<(), ErrorCode> {
    let row: Option<CandidatePriceRow> = sqlx::query_as(LOAD_CANDIDATE_PRICES_SQL)
        .bind(&t.channel)
        .bind(&t.model)
        .bind(t.cand_ms)
        .fetch_optional(&mut **tx)
        .await
        .map_err(|_| ErrorCode::Storage)?;
    check_candidate_prices(row.as_ref())?;
    sqlx::query(PROMOTE_CANDIDATE_SQL)
        .bind(&t.channel)
        .bind(&t.model)
        .bind(t.cand_ms)
        .execute(&mut **tx)
        .await
        .map_err(|_| ErrorCode::Storage)?;
    Ok(())
}
async fn rollback_err<T>(tx: Tx<'_>, code: ErrorCode) -> Result<T, ReviewFailure> {
    let _ = tx.rollback().await;
    Err(ReviewFailure::Code(code))
}
async fn commit_decision(mut tx: Tx<'_>, id: &str, decision: &str) -> Result<(), ReviewFailure> {
    let now = i64::try_from(SystemClock.now().0).map_err(|_| STORAGE)?;
    sqlx::query(INSERT_DECISION_SQL)
        .bind(id)
        .bind(decision)
        .bind(now)
        .execute(&mut *tx)
        .await
        .map_err(|_| STORAGE)?;
    tx.commit().await.map_err(|_| STORAGE)
}
const STORAGE: ReviewFailure = ReviewFailure::Code(ErrorCode::Storage);
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ReviewFailure {
    NotFound,
    Code(ErrorCode),
}
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ConfirmAction {
    AlreadyConfirmed,
    RecordConfirmedOnly,
    PromoteAndRecord,
}
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum RejectAction {
    AlreadyRejected,
    RecordRejected,
}

fn decide_confirm_action(
    decision: Option<&str>,
    auto_promoted: bool,
    has_selling: bool,
) -> Result<ConfirmAction, ErrorCode> {
    match decision {
        Some("confirmed") => Ok(ConfirmAction::AlreadyConfirmed),
        Some("rejected") => Err(ErrorCode::WrongAction),
        Some(_) => Err(ErrorCode::Storage),
        None if auto_promoted || has_selling => Ok(ConfirmAction::RecordConfirmedOnly),
        None => Ok(ConfirmAction::PromoteAndRecord),
    }
}
fn decide_reject_action(
    decision: Option<&str>,
    auto_promoted: bool,
    has_selling: bool,
) -> Result<RejectAction, ErrorCode> {
    match decision {
        Some("rejected") => Ok(RejectAction::AlreadyRejected),
        Some("confirmed") => Err(ErrorCode::WrongAction),
        Some(_) => Err(ErrorCode::Storage),
        None if auto_promoted || has_selling => Err(ErrorCode::WrongAction),
        None => Ok(RejectAction::RecordRejected),
    }
}
fn parse_currency(code: &str) -> Result<Currency, ErrorCode> {
    match code {
        "USD" => Ok(Currency::Usd),
        "CNY" => Ok(Currency::Cny),
        _ => Err(ErrorCode::Storage),
    }
}
fn decode_candidate_prices(row: &CandidatePriceRow) -> Result<TokenPrices, ErrorCode> {
    let [c0, c1, c2] = [
        parse_currency(&row.0)?,
        parse_currency(&row.2)?,
        parse_currency(&row.4)?,
    ];
    if c0 != c1 || c1 != c2 {
        return Err(ErrorCode::Storage);
    }
    let m = |minor: i64| -> Result<Money, ErrorCode> {
        let minor_units = u64::try_from(minor).map_err(|_| ErrorCode::Storage)?;
        Ok(Money {
            currency: c0,
            minor_units,
        })
    };
    Ok(TokenPrices {
        input: m(row.1)?,
        cached_input: m(row.3)?,
        output: m(row.5)?,
    })
}
fn classify_guard_reasons(reasons: &[BlockReason]) -> ErrorCode {
    let has = |f: fn(&BlockReason) -> bool| reasons.iter().any(f);
    if has(|r| matches!(r, BlockReason::MissingPrice)) {
        ErrorCode::MissingPrice
    } else if has(|r| matches!(r, BlockReason::ZeroPrice { .. })) {
        ErrorCode::ZeroPrice
    } else {
        ErrorCode::WrongAction
    }
}
fn check_candidate_prices(row: Option<&CandidatePriceRow>) -> Result<(), ErrorCode> {
    let Some(row) = row else {
        return Err(ErrorCode::MissingPrice);
    };
    let (f, mp, thr) = (
        FetchStatus::Succeeded,
        MappingStatus::Mapped,
        ChangeThreshold::default(),
    );
    let input = GuardInput::new(f, None, Some(decode_candidate_prices(row)?), mp, thr);
    let verdict = pricing_guard::evaluate(&input);
    if verdict.is_pass() {
        Ok(())
    } else {
        Err(classify_guard_reasons(verdict.reasons()))
    }
}
fn review_response(res: Result<PriceReview, ReviewFailure>) -> Response {
    match res {
        Ok(review) => json_response(StatusCode::OK, &review),
        Err(ReviewFailure::NotFound) => StatusCode::NOT_FOUND.into_response(),
        Err(ReviewFailure::Code(code)) => error_response(code),
    }
}
pub(crate) fn routes(endpoints: PriceReviewEndpoints) -> Router {
    Router::new()
        .route(LIST_PRICE_REVIEWS.path, post(list_price_reviews))
        .route(CONFIRM_PRICE_REVIEW.path, post(confirm_price_review))
        .route(REJECT_PRICE_REVIEW.path, post(reject_price_review))
        .with_state(endpoints)
}
async fn list_price_reviews(State(ep): State<PriceReviewEndpoints>, body: Bytes) -> Response {
    if !is_valid_list_body(&body) {
        return StatusCode::BAD_REQUEST.into_response();
    }
    match ep.list().await {
        Ok(items) => json_response(StatusCode::OK, &PriceReviewList { items }),
        Err(code) => error_response(code),
    }
}
async fn confirm_price_review(State(ep): State<PriceReviewEndpoints>, body: Bytes) -> Response {
    let Some(req) = decode::<PriceReviewAction>(&body) else {
        return StatusCode::BAD_REQUEST.into_response();
    };
    review_response(ep.confirm(&req.id).await)
}
async fn reject_price_review(State(ep): State<PriceReviewEndpoints>, body: Bytes) -> Response {
    let Some(req) = decode::<PriceReviewAction>(&body) else {
        return StatusCode::BAD_REQUEST.into_response();
    };
    review_response(ep.reject(&req.id).await)
}

#[cfg(test)]
mod tests {
    use pricing_guard::{BlockReason as Br, PriceKind};
    use relay_admin::ErrorCode as Ec;

    use super::{
        candidate_lock_key, check_candidate_prices, classify_guard_reasons, decide_confirm_action,
        decide_reject_action, is_valid_list_body, legacy_lock_key, CandidatePriceRow,
        ConfirmAction as Ca, RejectAction as Ra,
    };

    fn row(c0: &str, i: i64, c1: &str, c: i64, c2: &str, o: i64) -> CandidatePriceRow {
        (c0.to_owned(), i, c1.to_owned(), c, c2.to_owned(), o)
    }

    #[test]
    fn list_body_and_lock_keys_match_contract() {
        for ok in [b"".as_slice(), b"{}", b"  {}  "] {
            assert!(is_valid_list_body(ok));
        }
        for bad in [br#"{"extra":1}"#.as_slice(), b"[]", b"not-json"] {
            assert!(!is_valid_list_body(bad));
        }
        let leg = legacy_lock_key("ch-qiniu", "gpt-4o", 200);
        assert_eq!(leg, "8:ch-qiniu:6:gpt-4o:200");
        let want = "pricing.candidate:8:ch-qiniu:6:gpt-4o:200";
        assert_eq!(candidate_lock_key(&leg), want);
    }

    #[test]
    fn decides_confirm_reject_and_candidate_checks() {
        for (d, a, s, w) in [
            (Some("confirmed"), false, false, Ok(Ca::AlreadyConfirmed)),
            (Some("rejected"), false, false, Err(Ec::WrongAction)),
            (Some("bogus"), false, false, Err(Ec::Storage)),
            (None, true, false, Ok(Ca::RecordConfirmedOnly)),
            (None, false, true, Ok(Ca::RecordConfirmedOnly)),
            (None, false, false, Ok(Ca::PromoteAndRecord)),
        ] {
            assert_eq!(decide_confirm_action(d, a, s), w);
        }
        for (d, a, s, w) in [
            (Some("rejected"), false, false, Ok(Ra::AlreadyRejected)),
            (Some("confirmed"), false, false, Err(Ec::WrongAction)),
            (Some("bogus"), false, false, Err(Ec::Storage)),
            (None, true, false, Err(Ec::WrongAction)),
            (None, false, true, Err(Ec::WrongAction)),
            (None, false, false, Ok(Ra::RecordRejected)),
        ] {
            assert_eq!(decide_reject_action(d, a, s), w);
        }
        let z = Br::ZeroPrice {
            kind: PriceKind::Input,
        };
        for (rs, w) in [
            (Br::MissingPrice, Ec::MissingPrice),
            (z, Ec::ZeroPrice),
            (Br::MappingFailed, Ec::WrongAction),
        ] {
            assert_eq!(classify_guard_reasons(&[rs]), w);
        }
        assert_eq!(check_candidate_prices(None), Err(Ec::MissingPrice));
        for (r, w) in [
            (row("USD", 10, "USD", 0, "USD", 20), Ok(())),
            (row("CNY", 10, "CNY", 5, "CNY", 20), Ok(())),
            (row("USD", 0, "USD", 0, "USD", 20), Err(Ec::ZeroPrice)),
            (row("USD", 10, "USD", 0, "USD", 0), Err(Ec::ZeroPrice)),
            (row("USD", -1, "USD", 0, "USD", 20), Err(Ec::Storage)),
            (row("EUR", 10, "EUR", 0, "EUR", 20), Err(Ec::Storage)),
            (row("CNY", 10, "USD", 0, "USD", 20), Err(Ec::Storage)),
            (row("USD", 10, "USD", 0, "CNY", 20), Err(Ec::Storage)),
        ] {
            assert_eq!(check_candidate_prices(Some(&r)), w);
        }
    }
}
