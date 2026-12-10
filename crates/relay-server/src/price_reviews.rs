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
use sqlx::PgPool;

use crate::admin::{decode, error_response, json_response};
use crate::billing::SystemClock;

const CREATE_REJECT_FN_SQL: &str = "\
CREATE OR REPLACE FUNCTION router_price_review_decisions_reject_mutation() \
RETURNS trigger LANGUAGE plpgsql AS $fn$ \
BEGIN \
    RAISE EXCEPTION '% rejects %', TG_TABLE_NAME, TG_OP USING ERRCODE = 'P0001'; \
END; \
$fn$";

const CREATE_DECISIONS_TABLE_SQL: &str = "\
CREATE TABLE IF NOT EXISTS router_price_review_decisions ( \
    pending_id TEXT NOT NULL, \
    decision TEXT NOT NULL, \
    decided_at BIGINT NOT NULL, \
    CONSTRAINT router_price_review_decisions_pkey PRIMARY KEY (pending_id), \
    CONSTRAINT router_price_review_decisions_pending_fk FOREIGN KEY (pending_id) REFERENCES pending_confirmations (id), \
    CONSTRAINT router_price_review_decisions_pending_id_check CHECK (pending_id <> ''), \
    CONSTRAINT router_price_review_decisions_decision_check CHECK (decision IN ('confirmed', 'rejected')), \
    CONSTRAINT router_price_review_decisions_decided_at_check CHECK (decided_at >= 0) \
)";

const TRIGGER_REJECT_UPDATE_SQL: &str = "\
CREATE OR REPLACE TRIGGER router_price_review_decisions_reject_update \
BEFORE UPDATE ON router_price_review_decisions \
FOR EACH ROW EXECUTE FUNCTION router_price_review_decisions_reject_mutation()";

const TRIGGER_REJECT_DELETE_SQL: &str = "\
CREATE OR REPLACE TRIGGER router_price_review_decisions_reject_delete \
BEFORE DELETE ON router_price_review_decisions \
FOR EACH ROW EXECUTE FUNCTION router_price_review_decisions_reject_mutation()";

const TRIGGER_REJECT_TRUNCATE_SQL: &str = "\
CREATE OR REPLACE TRIGGER router_price_review_decisions_reject_truncate \
BEFORE TRUNCATE ON router_price_review_decisions \
FOR EACH STATEMENT EXECUTE FUNCTION router_price_review_decisions_reject_mutation()";

const MIGRATE_STATEMENTS: [&str; 5] = [
    CREATE_REJECT_FN_SQL,
    CREATE_DECISIONS_TABLE_SQL,
    TRIGGER_REJECT_UPDATE_SQL,
    TRIGGER_REJECT_DELETE_SQL,
    TRIGGER_REJECT_TRUNCATE_SQL,
];

const LIST_PENDING_SQL: &str = "\
SELECT p.id \
FROM pending_confirmations AS p \
WHERE p.candidate_at IS NOT NULL \
  AND NOT EXISTS ( \
      SELECT 1 FROM router_price_review_decisions AS d \
      WHERE d.pending_id = p.id \
  ) \
  AND NOT EXISTS ( \
      SELECT 1 FROM pending_auto_promotions AS a \
      WHERE a.pending_id = p.id \
  ) \
ORDER BY p.created_at ASC, p.id COLLATE \"C\" ASC";

const LOAD_PENDING_SQL: &str = "\
SELECT p.channel, p.model, p.candidate_at, \
       d.decision, \
       EXISTS ( \
           SELECT 1 FROM pending_auto_promotions AS a \
           WHERE a.pending_id = p.id \
       ) AS auto_promoted \
FROM pending_confirmations AS p \
LEFT JOIN router_price_review_decisions AS d ON d.pending_id = p.id \
WHERE p.id = $1";

const INSERT_CONFIRMED_SQL: &str = "\
INSERT INTO router_price_review_decisions (pending_id, decision, decided_at) \
VALUES ($1, 'confirmed', $2) \
ON CONFLICT (pending_id) DO NOTHING";

const INSERT_REJECTED_SQL: &str = "\
INSERT INTO router_price_review_decisions (pending_id, decision, decided_at) \
SELECT p.id, 'rejected', $2 \
FROM pending_confirmations AS p \
WHERE p.id = $1 \
  AND p.candidate_at IS NOT NULL \
  AND NOT EXISTS ( \
      SELECT 1 FROM pending_auto_promotions AS a \
      WHERE a.pending_id = p.id \
  ) \
ON CONFLICT (pending_id) DO NOTHING";

const SELECT_DECISION_SQL: &str =
    "SELECT decision FROM router_price_review_decisions WHERE pending_id = $1";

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

type PendingRow = (String, String, Option<i64>, Option<String>, bool);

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
        Ok(ids
            .into_iter()
            .map(|id| PriceReview {
                id,
                state: ReviewState::Pending,
            })
            .collect())
    }

    async fn load_review(&self, id: &str) -> Result<LoadedReview, ReviewFailure> {
        if id.contains('\0') {
            return Err(ReviewFailure::NotFound);
        }
        let row: Option<PendingRow> = sqlx::query_as(LOAD_PENDING_SQL)
            .bind(id)
            .fetch_optional(&self.pool)
            .await
            .map_err(|_| ReviewFailure::Code(ErrorCode::Storage))?;
        let Some((channel, model, Some(cand_ms), decision, auto_promoted)) = row else {
            return Err(ReviewFailure::NotFound);
        };
        let candidate_at = UnixMillis(
            u64::try_from(cand_ms).map_err(|_| ReviewFailure::Code(ErrorCode::Storage))?,
        );
        Ok(LoadedReview {
            channel: ChannelId(channel),
            model: ModelId(model),
            candidate_at,
            decision,
            auto_promoted,
        })
    }

    async fn verify_decision(
        &self,
        id: &str,
        want: ReviewState,
    ) -> Result<ReviewState, ReviewFailure> {
        let stored: Option<String> = sqlx::query_scalar(SELECT_DECISION_SQL)
            .bind(id)
            .fetch_optional(&self.pool)
            .await
            .map_err(|_| ReviewFailure::Code(ErrorCode::Storage))?;
        check_stored_decision(stored.as_deref(), want).map_err(ReviewFailure::Code)
    }

    async fn confirm(&self, id: &str) -> Result<PriceReview, ReviewFailure> {
        let review = self.load_review(id).await?;
        match check_existing_for_confirm(review.decision.as_deref()) {
            Ok(Some(state)) => {
                return Ok(PriceReview {
                    id: id.to_owned(),
                    state,
                });
            }
            Ok(None) => {}
            Err(code) => return Err(ReviewFailure::Code(code)),
        }
        if !review.auto_promoted {
            self.prices
                .confirm_candidate(
                    &review.channel,
                    &review.model,
                    review.candidate_at,
                    review.candidate_at,
                )
                .await
                .map_err(|error| ReviewFailure::Code(map_promote_error(&error)))?;
        }
        let now = now_millis_i64()?;
        sqlx::query(INSERT_CONFIRMED_SQL)
            .bind(id)
            .bind(now)
            .execute(&self.pool)
            .await
            .map_err(|_| ReviewFailure::Code(ErrorCode::Storage))?;
        let state = self.verify_decision(id, ReviewState::Confirmed).await?;
        Ok(PriceReview {
            id: id.to_owned(),
            state,
        })
    }

    async fn reject(&self, id: &str) -> Result<PriceReview, ReviewFailure> {
        let review = self.load_review(id).await?;
        match check_existing_for_reject(review.decision.as_deref(), review.auto_promoted) {
            Ok(Some(state)) => {
                return Ok(PriceReview {
                    id: id.to_owned(),
                    state,
                });
            }
            Ok(None) => {}
            Err(code) => return Err(ReviewFailure::Code(code)),
        }
        let now = now_millis_i64()?;
        sqlx::query(INSERT_REJECTED_SQL)
            .bind(id)
            .bind(now)
            .execute(&self.pool)
            .await
            .map_err(|_| ReviewFailure::Code(ErrorCode::Storage))?;
        let state = self.verify_decision(id, ReviewState::Rejected).await?;
        Ok(PriceReview {
            id: id.to_owned(),
            state,
        })
    }
}

struct LoadedReview {
    channel: ChannelId,
    model: ModelId,
    candidate_at: UnixMillis,
    decision: Option<String>,
    auto_promoted: bool,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ReviewFailure {
    NotFound,
    Code(ErrorCode),
}

fn now_millis_i64() -> Result<i64, ReviewFailure> {
    i64::try_from(SystemClock.now().0).map_err(|_| ReviewFailure::Code(ErrorCode::Storage))
}

fn check_existing_for_confirm(decision: Option<&str>) -> Result<Option<ReviewState>, ErrorCode> {
    match decision {
        None => Ok(None),
        Some("confirmed") => Ok(Some(ReviewState::Confirmed)),
        Some("rejected") => Err(ErrorCode::WrongAction),
        Some(_) => Err(ErrorCode::Storage),
    }
}

fn check_existing_for_reject(
    decision: Option<&str>,
    auto_promoted: bool,
) -> Result<Option<ReviewState>, ErrorCode> {
    match decision {
        Some("rejected") => Ok(Some(ReviewState::Rejected)),
        Some("confirmed") => Err(ErrorCode::WrongAction),
        Some(_) => Err(ErrorCode::Storage),
        None if auto_promoted => Err(ErrorCode::WrongAction),
        None => Ok(None),
    }
}

fn check_stored_decision(
    stored: Option<&str>,
    want: ReviewState,
) -> Result<ReviewState, ErrorCode> {
    match (stored, want) {
        (Some("confirmed"), ReviewState::Confirmed) => Ok(ReviewState::Confirmed),
        (Some("rejected"), ReviewState::Rejected) => Ok(ReviewState::Rejected),
        (Some("confirmed") | None, ReviewState::Rejected)
        | (Some("rejected"), ReviewState::Confirmed) => Err(ErrorCode::WrongAction),
        (Some(_) | None, ReviewState::Confirmed | ReviewState::Rejected | ReviewState::Pending) => {
            Err(ErrorCode::Storage)
        }
    }
}

fn map_promote_error(error: &PromoteError) -> ErrorCode {
    match error {
        PromoteError::Rejected(reasons) => {
            if reasons
                .iter()
                .any(|r| matches!(r, BlockReason::MissingPrice))
            {
                ErrorCode::MissingPrice
            } else if reasons
                .iter()
                .any(|r| matches!(r, BlockReason::ZeroPrice { .. }))
            {
                ErrorCode::ZeroPrice
            } else {
                ErrorCode::WrongAction
            }
        }
        PromoteError::Store(store_err) => match store_err {
            PriceVersionError::Rejected(PriceVersionRejection::NoEffectiveVersion) => {
                ErrorCode::MissingPrice
            }
            PriceVersionError::Rejected(PriceVersionRejection::DuplicateEffectiveAt) => {
                ErrorCode::WrongAction
            }
            PriceVersionError::Storage(_) => ErrorCode::Storage,
        },
        _ => ErrorCode::Storage,
    }
}

fn failure_response(failure: ReviewFailure) -> Response {
    match failure {
        ReviewFailure::NotFound => StatusCode::NOT_FOUND.into_response(),
        ReviewFailure::Code(code) => error_response(code),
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
    let Some(request) = decode::<PriceReviewAction>(&body) else {
        return StatusCode::BAD_REQUEST.into_response();
    };
    match ep.confirm(&request.id).await {
        Ok(review) => json_response(StatusCode::OK, &review),
        Err(failure) => failure_response(failure),
    }
}

async fn reject_price_review(State(ep): State<PriceReviewEndpoints>, body: Bytes) -> Response {
    let Some(request) = decode::<PriceReviewAction>(&body) else {
        return StatusCode::BAD_REQUEST.into_response();
    };
    match ep.reject(&request.id).await {
        Ok(review) => json_response(StatusCode::OK, &review),
        Err(failure) => failure_response(failure),
    }
}

#[cfg(test)]
mod tests {
    use billing::errors::{PriceVersionError as Pe, PriceVersionRejection as Pr};
    use pricing_guard::{BlockReason as Br, PriceKind};
    use pricing_postgres::{PromoteError as Pm, StoreError};
    use relay_admin::{ErrorCode as Ec, ReviewState as Rs};

    use super::{
        check_existing_for_confirm, check_existing_for_reject, check_stored_decision,
        is_valid_list_body, map_promote_error,
    };

    #[test]
    fn list_body_accepts_empty_or_empty_object_only() {
        for ok in [b"".as_slice(), b"{}", b"  {}  "] {
            assert!(is_valid_list_body(ok));
        }
        for bad in [br#"{"extra":1}"#.as_slice(), b"[]", b"not-json"] {
            assert!(!is_valid_list_body(bad));
        }
    }

    #[test]
    fn maps_existing_and_stored_review_decisions() {
        for (dec, want) in [
            (None, Ok(None)),
            (Some("confirmed"), Ok(Some(Rs::Confirmed))),
            (Some("rejected"), Err(Ec::WrongAction)),
            (Some("bogus"), Err(Ec::Storage)),
        ] {
            assert_eq!(check_existing_for_confirm(dec), want);
        }
        for (dec, auto, want) in [
            (None, false, Ok(None)),
            (None, true, Err(Ec::WrongAction)),
            (Some("rejected"), false, Ok(Some(Rs::Rejected))),
            (Some("confirmed"), false, Err(Ec::WrongAction)),
            (Some("bogus"), false, Err(Ec::Storage)),
        ] {
            assert_eq!(check_existing_for_reject(dec, auto), want);
        }
        for (stored, want_st, want) in [
            (Some("confirmed"), Rs::Confirmed, Ok(Rs::Confirmed)),
            (Some("rejected"), Rs::Rejected, Ok(Rs::Rejected)),
            (Some("confirmed"), Rs::Rejected, Err(Ec::WrongAction)),
            (Some("rejected"), Rs::Confirmed, Err(Ec::WrongAction)),
            (None, Rs::Rejected, Err(Ec::WrongAction)),
            (None, Rs::Confirmed, Err(Ec::Storage)),
            (Some("bogus"), Rs::Confirmed, Err(Ec::Storage)),
            (Some("confirmed"), Rs::Pending, Err(Ec::Storage)),
        ] {
            assert_eq!(check_stored_decision(stored, want_st), want);
        }
    }

    #[test]
    fn maps_promote_errors_to_existing_admin_codes() {
        let zero = Br::ZeroPrice {
            kind: PriceKind::Input,
        };
        for (err, want) in [
            (Pm::Rejected(vec![Br::MissingPrice]), Ec::MissingPrice),
            (Pm::Rejected(vec![zero]), Ec::ZeroPrice),
            (Pm::Rejected(vec![Br::MappingFailed]), Ec::WrongAction),
            (
                Pm::Store(Pe::Rejected(Pr::NoEffectiveVersion)),
                Ec::MissingPrice,
            ),
            (
                Pm::Store(Pe::Rejected(Pr::DuplicateEffectiveAt)),
                Ec::WrongAction,
            ),
            (Pm::Store(Pe::Storage(StoreError::Corrupt)), Ec::Storage),
        ] {
            assert_eq!(map_promote_error(&err), want);
        }
    }
}
