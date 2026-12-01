use std::fmt;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use ::billing::errors::{FundingError, FundingRejection};
use ::billing::model::{Credited, Opened};
use ::billing::ports::Funding;
use ::identity::errors::KeyLifecycleError;
use ::identity::ports::KeyLifecycle;

use axum::body::Bytes;
use axum::extract::{Request, State};
use axum::http::header::{AUTHORIZATION, CONTENT_TYPE, WWW_AUTHENTICATE};
use axum::http::StatusCode;
use axum::middleware::Next;
use axum::response::{IntoResponse, Response};
use axum::routing::post;
use axum::Router;
use kernel::model::{AccountId, CreditId, Currency, Money};
use relay_admin::{
    CreditRequest, CreditResponse, CurrencyCode, ErrorBody, ErrorCode, IssueKeyRequest,
    IssueKeyResponse, OpenAccountRequest, OpenAccountResponse, CREDIT, ISSUE_KEY, OPEN_ACCOUNT,
};
use serde::de::DeserializeOwned;
use serde::Serialize;
use sha2::{Digest, Sha256};
use subtle::ConstantTimeEq;

use crate::ConfigError;

/// 运营管理凭证的 SHA-256。只持有哈希，`Debug` 不打印内容。
#[derive(Clone, PartialEq, Eq)]
pub struct AdminCredential([u8; 32]);
impl fmt::Debug for AdminCredential {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("AdminCredential(..)")
    }
}
impl AdminCredential {
    pub(crate) fn load(path: &Path) -> Result<Self, ConfigError> {
        let bad = || ConfigError::Credential {
            path: path.to_path_buf(),
        };
        let text = std::fs::read_to_string(path).map_err(|source| ConfigError::Read {
            path: path.to_path_buf(),
            source,
        })?;
        let hex = text.trim().as_bytes();
        let mut hash = [0_u8; 32];
        let (pairs, []) = hex.as_chunks::<2>() else {
            return Err(bad());
        };
        if pairs.len() != hash.len() {
            return Err(bad());
        }
        for (byte, [high, low]) in hash.iter_mut().zip(pairs) {
            let nibble = |digit: &u8| char::from(*digit).to_digit(16).ok_or_else(bad);
            *byte = u8::try_from(nibble(high)? << 4 | nibble(low)?).map_err(|_| bad())?;
        }
        Ok(Self(hash))
    }
    /// 对出示的凭证算 SHA-256，与配置的哈希做常量时间比较。空凭证一律拒绝。
    #[must_use]
    pub fn accepts(&self, presented: &[u8]) -> bool {
        if presented.is_empty() {
            return false;
        }
        let digest: [u8; 32] = Sha256::digest(presented).into();
        self.0.ct_eq(&digest).into()
    }
}
fn bearer(value: &[u8]) -> Option<&[u8]> {
    let space = value.iter().position(|byte| *byte == b' ')?;
    let (scheme, rest) = (&value[..space], &value[space + 1..]);
    if !scheme.eq_ignore_ascii_case(b"Bearer") {
        return None;
    }
    let skipped = rest.iter().take_while(|byte| **byte == b' ').count();
    let token = &rest[skipped..];
    (!token.is_empty()).then_some(token)
}
pub(crate) fn resolve(config: &Path, reference: &Path) -> PathBuf {
    config
        .parent()
        .map_or_else(|| reference.to_path_buf(), |dir| dir.join(reference))
}
pub(crate) async fn guard(
    State(admin): State<Arc<Option<AdminCredential>>>,
    request: Request,
    next: Next,
) -> Response {
    let path = request.uri().path();
    if path != "/admin" && !path.starts_with("/admin/") {
        return next.run(request).await;
    }
    let token = request
        .headers()
        .get(AUTHORIZATION)
        .and_then(|value| bearer(value.as_bytes()));
    match (admin.as_ref(), token) {
        (Some(credential), Some(token)) if credential.accepts(token) => next.run(request).await,
        _ => (
            StatusCode::UNAUTHORIZED,
            [
                (WWW_AUTHENTICATE, "Bearer"),
                (CONTENT_TYPE, "application/json"),
            ],
            r#"{"code":"unauthorized"}"#,
        )
            .into_response(),
    }
}
/// 管理接口依赖的资金与密钥服务。
pub struct AdminServices<F, K> {
    funding: Arc<F>,
    keys: Arc<K>,
}
impl<F, K> Clone for AdminServices<F, K> {
    fn clone(&self) -> Self {
        Self {
            funding: Arc::clone(&self.funding),
            keys: Arc::clone(&self.keys),
        }
    }
}
impl<F, K> fmt::Debug for AdminServices<F, K> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("AdminServices(..)")
    }
}
impl<F, K> AdminServices<F, K> {
    /// 装配管理接口使用的 `Funding` 与 `KeyLifecycle` 实现。
    #[must_use]
    pub const fn new(funding: Arc<F>, keys: Arc<K>) -> Self {
        Self { funding, keys }
    }
}
pub(crate) fn routes<F, K>(services: AdminServices<F, K>) -> Router
where
    F: Funding + Send + Sync + 'static,
    K: KeyLifecycle + Send + Sync + 'static,
{
    Router::new()
        .route(OPEN_ACCOUNT.path, post(open_account::<F, K>))
        .route(CREDIT.path, post(credit::<F, K>))
        .route(ISSUE_KEY.path, post(issue_key::<F, K>))
        .with_state(services)
}
async fn open_account<F, K>(State(services): State<AdminServices<F, K>>, body: Bytes) -> Response
where
    F: Funding + Send + Sync + 'static,
    K: Send + Sync + 'static,
{
    let Some(request) = decode::<OpenAccountRequest>(&body) else {
        return StatusCode::BAD_REQUEST.into_response();
    };
    let account = AccountId(request.account.0);
    let currency = map_currency(request.currency);
    match services.funding.open_account(&account, currency).await {
        Ok(opened) => {
            let outcome = match opened {
                Opened::Created => relay_admin::OpenedOutcome::Created,
                Opened::AlreadyOpen => relay_admin::OpenedOutcome::AlreadyOpen,
            };
            let body = OpenAccountResponse { outcome };
            json_response(StatusCode::OK, &body)
        }
        Err(error) => error_response(map_funding_error(&error)),
    }
}
async fn credit<F, K>(State(services): State<AdminServices<F, K>>, body: Bytes) -> Response
where
    F: Funding + Send + Sync + 'static,
    K: Send + Sync + 'static,
{
    let Some(request) = decode::<CreditRequest>(&body) else {
        return StatusCode::BAD_REQUEST.into_response();
    };
    let credit_id = match request.credit_id.to_credit() {
        Ok(id) => CreditId(id.0),
        Err(code) => return error_response(code),
    };
    if request.amount.minor_units == 0 {
        return error_response(ErrorCode::ZeroAmount);
    }
    let account = AccountId(request.account.0);
    let amount = Money {
        currency: map_currency(request.amount.currency),
        minor_units: request.amount.minor_units,
    };
    match services.funding.credit(&account, &credit_id, amount).await {
        Ok(credited) => {
            let outcome = match credited {
                Credited::Applied => relay_admin::CreditedOutcome::Applied,
                Credited::AlreadyApplied => relay_admin::CreditedOutcome::AlreadyApplied,
            };
            let body = CreditResponse { outcome };
            json_response(StatusCode::OK, &body)
        }
        Err(error) => error_response(map_funding_error(&error)),
    }
}
async fn issue_key<F, K>(State(services): State<AdminServices<F, K>>, body: Bytes) -> Response
where
    F: Send + Sync + 'static,
    K: KeyLifecycle + Send + Sync + 'static,
{
    let Some(request) = decode::<IssueKeyRequest>(&body) else {
        return StatusCode::BAD_REQUEST.into_response();
    };
    let account = identity_kernel::model::AccountId::from(request);
    match services.keys.issue(&account).await {
        Ok(issued) => {
            let body = IssueKeyResponse::from(issued);
            json_response(StatusCode::OK, &body)
        }
        Err(KeyLifecycleError::Rejected(reason)) => error_response(ErrorCode::from_issue(reason)),
        Err(KeyLifecycleError::Storage(_)) => error_response(ErrorCode::Storage),
    }
}
fn decode<T: DeserializeOwned>(body: &[u8]) -> Option<T> {
    serde_json::from_slice(body).ok()
}
const fn map_currency(currency: CurrencyCode) -> Currency {
    match currency {
        CurrencyCode::Usd => Currency::Usd,
        CurrencyCode::Cny => Currency::Cny,
    }
}
const fn map_funding_error<E>(error: &FundingError<E>) -> ErrorCode {
    match error {
        FundingError::Rejected(rejection) => match rejection {
            FundingRejection::UnsupportedCurrency => ErrorCode::UnsupportedCurrency,
            FundingRejection::EmptyCreditId => ErrorCode::EmptyCreditId,
            FundingRejection::ZeroAmount => ErrorCode::ZeroAmount,
            FundingRejection::NotOpened => ErrorCode::NotOpened,
            FundingRejection::ConflictingCredit => ErrorCode::ConflictingCredit,
            FundingRejection::Overflow => ErrorCode::Overflow,
        },
        FundingError::Storage(_) => ErrorCode::Storage,
    }
}
fn json_response<T: Serialize>(status: StatusCode, body: &T) -> Response {
    match serde_json::to_string(body) {
        Ok(payload) => (status, [(CONTENT_TYPE, "application/json")], payload).into_response(),
        Err(_) => (
            StatusCode::INTERNAL_SERVER_ERROR,
            [(CONTENT_TYPE, "application/json")],
            r#"{"code":"storage"}"#,
        )
            .into_response(),
    }
}
fn error_response(code: ErrorCode) -> Response {
    let status = StatusCode::from_u16(code.status()).unwrap_or(StatusCode::INTERNAL_SERVER_ERROR);
    json_response(status, &ErrorBody { code })
}
