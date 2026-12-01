use std::fmt;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use axum::extract::{Request, State};
use axum::http::header::{AUTHORIZATION, CONTENT_TYPE, WWW_AUTHENTICATE};
use axum::http::StatusCode;
use axum::middleware::Next;
use axum::response::{IntoResponse, Response};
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
