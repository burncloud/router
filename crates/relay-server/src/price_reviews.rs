use axum::body::Bytes;
use axum::extract::State;
use axum::http::StatusCode;
use axum::response::{IntoResponse, Response};
use axum::routing::post;
use axum::Router;
use billing::errors::{PriceVersionError, PriceVersionRejection};
use kernel::model::{ChannelId, ModelId, UnixMillis};
use kernel::ports::Clock;
use pricing_guard::BlockReason;
use pricing_postgres::{PostgresPriceVersions, PromoteError};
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
    "CREATE OR REPLACE FUNCTION router_selling_reject_rejected_pending() RETURNS trigger LANGUAGE plpgsql AS $fn$ BEGIN IF EXISTS (SELECT 1 FROM pending_confirmations AS p JOIN router_price_review_decisions AS d ON d.pending_id = p.id WHERE p.candidate_at IS NOT NULL AND p.channel = NEW.channel AND p.model = NEW.model AND p.candidate_at = NEW.effective_at AND d.decision = 'rejected') THEN RAISE EXCEPTION 'selling_price_versions rejects rejected pending candidate' USING ERRCODE = 'P0001'; END IF; RETURN NEW; END; $fn$",
    "CREATE OR REPLACE TRIGGER router_selling_price_versions_reject_rejected_pending BEFORE INSERT ON selling_price_versions FOR EACH ROW EXECUTE FUNCTION router_selling_reject_rejected_pending()",
];
const LIST_PENDING_SQL: &str = "SELECT p.id FROM pending_confirmations AS p WHERE p.candidate_at IS NOT NULL AND NOT EXISTS (SELECT 1 FROM router_price_review_decisions AS d WHERE d.pending_id = p.id) AND NOT EXISTS (SELECT 1 FROM pending_auto_promotions AS a WHERE a.pending_id = p.id) ORDER BY p.created_at ASC, p.id COLLATE \"C\" ASC";
const LOAD_PENDING_SQL: &str =
    "SELECT channel, model, candidate_at FROM pending_confirmations WHERE id = $1";
const READ_COMMITTED_SQL: &str = "SET TRANSACTION ISOLATION LEVEL READ COMMITTED";
const LOCK_LEGACY_SQL: &str = "SELECT pg_catalog.pg_advisory_xact_lock(pg_catalog.hashtextextended(pg_catalog.concat(pg_catalog.current_schema(), ':', $1::pg_catalog.text), 0::pg_catalog.int8))";
const LOCK_CANDIDATE_SQL: &str = "SELECT pg_catalog.pg_advisory_xact_lock(pg_catalog.hashtextextended($1::pg_catalog.text, 0::pg_catalog.int8))";
const INSPECT_LOCKED_SQL: &str = "SELECT (SELECT decision FROM router_price_review_decisions WHERE pending_id = $1), EXISTS (SELECT 1 FROM pending_auto_promotions WHERE pending_id = $1), EXISTS (SELECT 1 FROM selling_price_versions WHERE channel = $2 AND model = $3 AND effective_at = $4)";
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
struct PendingTarget {
    channel: String,
    model: String,
    cand_ms: i64,
    cand_at: UnixMillis,
}
#[derive(Clone)]
pub(crate) struct PriceReviewEndpoints {
    pool: PgPool,
    prices: PostgresPriceVersions,
}

impl PriceReviewEndpoints {
    pub(crate) fn new(pool: PgPool) -> Self {
        let prices = PostgresPriceVersions::new(pool.clone());
        Self { pool, prices }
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
            .map_err(|_| storage_err())?;
        let Some((channel, model, Some(cand_ms))) = row else {
            return Err(ReviewFailure::NotFound);
        };
        let cand_at = UnixMillis(u64::try_from(cand_ms).map_err(|_| storage_err())?);
        Ok(PendingTarget {
            channel,
            model,
            cand_ms,
            cand_at,
        })
    }

    async fn lock_and_inspect(
        &self,
        id: &str,
        t: &PendingTarget,
    ) -> Result<(Transaction<'_, Postgres>, LockedRow), ReviewFailure> {
        let mut tx = self.pool.begin().await.map_err(|_| storage_err())?;
        let leg = legacy_lock_key(&t.channel, &t.model, t.cand_ms);
        sqlx::query(READ_COMMITTED_SQL)
            .execute(&mut *tx)
            .await
            .map_err(|_| storage_err())?;
        sqlx::query(LOCK_LEGACY_SQL)
            .bind(&leg)
            .execute(&mut *tx)
            .await
            .map_err(|_| storage_err())?;
        sqlx::query(LOCK_CANDIDATE_SQL)
            .bind(candidate_lock_key(&leg))
            .execute(&mut *tx)
            .await
            .map_err(|_| storage_err())?;
        let row: LockedRow = sqlx::query_as(INSPECT_LOCKED_SQL)
            .bind(id)
            .bind(&t.channel)
            .bind(&t.model)
            .bind(t.cand_ms)
            .fetch_one(&mut *tx)
            .await
            .map_err(|_| storage_err())?;
        Ok((tx, row))
    }

    async fn confirm(&self, id: &str) -> Result<PriceReview, ReviewFailure> {
        let target = self.load_target(id).await?;
        let (tx, (dec, auto, live)) = self.lock_and_inspect(id, &target).await?;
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
                let (ch, m) = (ChannelId(target.channel), ModelId(target.model));
                let res = self
                    .prices
                    .confirm_candidate(&ch, &m, target.cand_at, target.cand_at)
                    .await;
                if let Err(err) = res {
                    if let PromoteCheck::Reject(code) = classify_promote_error(&err) {
                        return rollback_err(tx, code).await;
                    }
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
        let (tx, (dec, auto, live)) = self.lock_and_inspect(id, &target).await?;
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

async fn rollback_err<T>(
    tx: Transaction<'_, Postgres>,
    code: ErrorCode,
) -> Result<T, ReviewFailure> {
    let _ = tx.rollback().await;
    Err(ReviewFailure::Code(code))
}

async fn commit_decision(
    mut tx: Transaction<'_, Postgres>,
    id: &str,
    decision: &str,
) -> Result<(), ReviewFailure> {
    let now = i64::try_from(SystemClock.now().0).map_err(|_| storage_err())?;
    sqlx::query(INSERT_DECISION_SQL)
        .bind(id)
        .bind(decision)
        .bind(now)
        .execute(&mut *tx)
        .await
        .map_err(|_| storage_err())?;
    tx.commit().await.map_err(|_| storage_err())
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ReviewFailure {
    NotFound,
    Code(ErrorCode),
}
const fn storage_err() -> ReviewFailure {
    ReviewFailure::Code(ErrorCode::Storage)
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
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum PromoteCheck {
    AlreadyEffective,
    Reject(ErrorCode),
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
fn classify_promote_error(error: &PromoteError) -> PromoteCheck {
    match error {
        PromoteError::Rejected(reasons) => {
            if reasons
                .iter()
                .any(|r| matches!(r, BlockReason::MissingPrice))
            {
                PromoteCheck::Reject(ErrorCode::MissingPrice)
            } else if reasons
                .iter()
                .any(|r| matches!(r, BlockReason::ZeroPrice { .. }))
            {
                PromoteCheck::Reject(ErrorCode::ZeroPrice)
            } else {
                PromoteCheck::Reject(ErrorCode::WrongAction)
            }
        }
        PromoteError::Store(e) => match e {
            PriceVersionError::Rejected(PriceVersionRejection::NoEffectiveVersion) => {
                PromoteCheck::Reject(ErrorCode::MissingPrice)
            }
            PriceVersionError::Rejected(PriceVersionRejection::DuplicateEffectiveAt) => {
                PromoteCheck::AlreadyEffective
            }
            PriceVersionError::Storage(_) => PromoteCheck::Reject(ErrorCode::Storage),
        },
        _ => PromoteCheck::Reject(ErrorCode::Storage),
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
    use billing::errors::{PriceVersionError as Pe, PriceVersionRejection as Pr};
    use pricing_guard::{BlockReason as Br, PriceKind};
    use pricing_postgres::{PromoteError as Pm, StoreError};
    use relay_admin::ErrorCode as Ec;

    use super::{
        candidate_lock_key, classify_promote_error, decide_confirm_action, decide_reject_action,
        is_valid_list_body, legacy_lock_key, ConfirmAction as Ca, PromoteCheck as Pc,
        RejectAction as Ra,
    };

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
        assert_eq!(
            candidate_lock_key(&leg),
            "pricing.candidate:8:ch-qiniu:6:gpt-4o:200"
        );
    }

    #[test]
    fn decides_confirm_reject_and_promote_outcomes() {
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
        for (e, w) in [
            (
                Pm::Rejected(vec![Br::MissingPrice]),
                Pc::Reject(Ec::MissingPrice),
            ),
            (Pm::Rejected(vec![z]), Pc::Reject(Ec::ZeroPrice)),
            (
                Pm::Rejected(vec![Br::MappingFailed]),
                Pc::Reject(Ec::WrongAction),
            ),
            (
                Pm::Store(Pe::Rejected(Pr::NoEffectiveVersion)),
                Pc::Reject(Ec::MissingPrice),
            ),
            (
                Pm::Store(Pe::Rejected(Pr::DuplicateEffectiveAt)),
                Pc::AlreadyEffective,
            ),
            (
                Pm::Store(Pe::Storage(StoreError::Corrupt)),
                Pc::Reject(Ec::Storage),
            ),
        ] {
            assert_eq!(classify_promote_error(&e), w);
        }
    }
}
