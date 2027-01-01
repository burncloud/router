//! A public ID assigned to local inference stays reserved across withdrawal,
//! revocation and restarts. Selecting a channel by price cannot change its origin.

use crate::{ChannelUpstreamConfig, Config};
use kernel::model::{ChannelId, ModelId};
use serde::{Deserialize, Serialize};
use sqlx::PgPool;
use std::{collections::BTreeMap, panic::AssertUnwindSafe, sync::Arc};
use supply::model::ModelRoute;

pub(crate) const POLICY: &str = "CREATE TABLE IF NOT EXISTS relay_prepaid_limits (
    account text NOT NULL CHECK(account <> ''),
    scope_key text NOT NULL,
    budget_24h bigint NOT NULL CHECK(budget_24h >= 0),
    rpm integer NOT NULL CHECK(rpm > 0),
    concurrency integer NOT NULL CHECK(concurrency > 0),
    max_output bigint NOT NULL CHECK(max_output > 0),
    PRIMARY KEY(account, scope_key)
)";

pub(crate) const HEALTH: &str = include_str!("billing/migrations/local_health.sql");
pub(crate) const ISOLATE: &str = "WITH attempt AS (
    SELECT trace,local_binding,local_probe FROM relay_attempts
    WHERE trace=$1::text::uuid AND local_probe IS NOT NULL
), isolated AS (
    UPDATE relay_local_grants g SET probe_id=NULL FROM attempt a
    WHERE $2 <> 'rate_limit' AND g.model=a.local_binding->>'model'
      AND g.binding=a.local_binding AND g.probe_id=a.local_probe
    RETURNING g.model
)
INSERT INTO relay_local_alerts(probe_id,trace,reason,isolated)
SELECT local_probe,trace,$2,EXISTS(SELECT FROM isolated) FROM attempt
ON CONFLICT(trace) DO NOTHING";

pub(crate) const SCHEMA: &str = "CREATE TABLE IF NOT EXISTS relay_local_grants (
    model TEXT PRIMARY KEY, binding JSONB, expires_at TIMESTAMPTZ,
    revoked BOOLEAN NOT NULL DEFAULT TRUE,
    CHECK (revoked OR (binding IS NOT NULL AND expires_at IS NOT NULL AND isfinite(expires_at))))";

pub(crate) const CUSTOMERS: &str = "CREATE TABLE IF NOT EXISTS relay_local_customers (
    model TEXT REFERENCES relay_local_grants(model), account TEXT NOT NULL,
    revision BIGINT NOT NULL CHECK(revision>0), expires_at TIMESTAMPTZ NOT NULL CHECK(isfinite(expires_at)),
    revoked BOOLEAN NOT NULL DEFAULT TRUE, PRIMARY KEY(model, account))";

#[derive(Clone, Deserialize, Serialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub(crate) struct Identity {
    node: String,
    gpu: String,
    region: String,
    sha256: String,
    revision: u64,
}

impl Identity {
    fn valid(&self) -> bool {
        self.revision != 0
            && i64::try_from(self.revision).is_ok()
            && [&self.node, &self.gpu, &self.region].into_iter().all(|s| {
                (1..=128).contains(&s.len())
                    && s.bytes()
                        .all(|b| b.is_ascii_alphanumeric() || b"-_.:".contains(&b))
            })
            && self.sha256.len() == 64
            && self
                .sha256
                .bytes()
                .all(|b| b.is_ascii_hexdigit() && !b.is_ascii_uppercase())
    }
}

pub(crate) fn validate(channels: &[ChannelUpstreamConfig]) -> bool {
    let mut seen = std::collections::BTreeSet::new();
    channels.iter().all(|ch| {
        if ch.local_engine {
            ch.models.len() == 1
                && ch.models.keys().all(|name| seen.insert(name))
                && ch.local_identity.as_ref().is_none_or(Identity::valid)
        } else {
            ch.local_identity.is_none()
        }
    })
}

/// Exact local claims from the protected gateway configuration. A matching
/// independent, unexpired grant is required for every new dispatch.
#[derive(Clone)]
pub struct LocalRoutes {
    pool: Arc<AssertUnwindSafe<PgPool>>,
    claims: Arc<BTreeMap<String, String>>,
    pub(crate) qwen: BTreeMap<String, relay_openai::Qwen>,
    pub(crate) engines: supply_postgres::LocalModels,
}

impl std::fmt::Debug for LocalRoutes {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("LocalRoutes(..)")
    }
}

const PILOT: &str = "7485fe6f11af29433bc51cab58009521f205840f5b4ae3a32fa7f92e8534fdf5";
fn qwen_profile(digest: &str, model: &str, locked: bool) -> Result<bool, sqlx::Error> {
    if digest == PILOT {
        return Ok(true);
    }
    if locked || model == "qwen3-4b-pilot:q4_k_m" {
        return Err(sqlx::Error::Protocol("local weight mismatch".into()));
    }
    Ok(false)
}
#[test]
fn pin_weight_even_with_a_different_public_alias() {
    for locked in [false, true] {
        for model in ["qwen3-4b-pilot:q4_k_m", "other"] {
            assert!(qwen_profile(PILOT, model, locked).unwrap());
        }
        assert!(qwen_profile(&"a".repeat(64), "qwen3-4b-pilot:q4_k_m", locked).is_err());
    }
    assert!(qwen_profile(&"a".repeat(64), "other", true).is_err());
    assert!(!qwen_profile(&"a".repeat(64), "other", false).unwrap());
}

impl Config {
    /// Reserve local public names. This never grants permission to serve them.
    ///
    /// # Errors
    /// Refuse to start if the reservations cannot be persisted.
    pub async fn local_routes(&self, pool: PgPool) -> Result<LocalRoutes, sqlx::Error> {
        let engines = self.local_models();
        let mut claims = BTreeMap::new();
        let mut qwen = BTreeMap::new();
        let mut index = None::<relay_openai::Qwen>;
        for ch in self.channels().iter().filter(|ch| ch.local_engine) {
            let (model, alias) = ch
                .models
                .first_key_value()
                .ok_or(sqlx::Error::RowNotFound)?;
            if let Some(identity) = &ch.local_identity {
                if qwen_profile(
                    &identity.sha256,
                    model,
                    std::env::var_os("BURNCLOUD_QWEN_TOKENIZER").is_some(),
                )? {
                    if index.is_none() {
                        index = tokio::task::spawn_blocking(|| {
                            use std::io::Read;
                            let path = std::env::var_os("BURNCLOUD_QWEN_TOKENIZER")?;
                            let mut data = vec![];
                            std::fs::File::open(path)
                                .ok()?
                                .take(11_422_655)
                                .read_to_end(&mut data)
                                .ok()?;
                            relay_openai::Qwen::PILOT.load(&data)
                        })
                        .await
                        .ok()
                        .flatten();
                    }
                    let counter = index.clone().ok_or_else(|| {
                        sqlx::Error::Protocol("local tokenizer unavailable".into())
                    })?;
                    qwen.insert(model.clone(), counter);
                }
                let claim = serde_json::json!({
                    "channel":ch.channel, "model":model, "alias":alias, "identity":identity,
                    "endpoint":ch.url, "key_ref":ch.resolved_file
                });
                claims.insert(model.clone(), claim.to_string());
            }
        }
        sqlx::query(
            "INSERT INTO relay_local_grants(model) SELECT unnest($1::text[])
                     ON CONFLICT (model) DO NOTHING",
        )
        .bind(engines.columns().1)
        .execute(&pool)
        .await?;
        Ok(LocalRoutes {
            pool: Arc::new(AssertUnwindSafe(pool)),
            claims: Arc::new(claims),
            qwen,
            engines,
        })
    }
}

pub(crate) enum Decision {
    External,
    Denied,
    Local(ModelRoute),
}

impl LocalRoutes {
    pub(crate) async fn meter_fault(&self, trace: &str) -> bool {
        sqlx::query(ISOLATE)
            .bind(trace)
            .bind("metering")
            .execute(&self.pool.0)
            .await
            .is_ok()
    }

    pub(crate) fn claim(&self, model: &ModelId) -> Option<&str> {
        self.claims.get(&model.0).map(String::as_str)
    }

    pub(crate) fn json(&self) -> String {
        serde_json::json!(&*self.claims).to_string()
    }

    pub(crate) async fn permitted(
        &self,
        model: &ModelId,
        account: &str,
    ) -> Result<bool, sqlx::Error> {
        let Some(claim) = self.claim(model) else {
            return Ok(false);
        };
        sqlx::query_scalar(
            "SELECT EXISTS(SELECT 1 FROM relay_local_customers
             WHERE model=$1 AND account=$2 AND NOT revoked AND expires_at>statement_timestamp()
               AND revision::text=($3::text::jsonb#>>'{identity,revision}'))",
        )
        .bind(&model.0)
        .bind(account)
        .bind(claim)
        .fetch_one(&self.pool.0)
        .await
    }

    pub(crate) async fn resolve(&self, model: &ModelId) -> Result<Decision, sqlx::Error> {
        if model.0.contains('\0') {
            return Ok(Decision::External);
        }
        let selected: Option<(Option<String>, Option<String>)> = sqlx::query_as(
            "SELECT c.channel, g.binding->>'alias' FROM relay_local_grants g
             LEFT JOIN catalog c ON c.model=g.model AND c.channel=g.binding->>'channel'
               AND c.status='listed' AND NOT g.revoked AND g.expires_at>statement_timestamp()
               AND g.binding=$2::text::jsonb
               AND EXISTS (SELECT FROM relay_local_ready h WHERE h.model=g.model AND h.binding=g.binding)
               AND (NOT EXISTS (SELECT FROM catalog_feed_channels WHERE channel=c.channel)
                 OR EXISTS (SELECT FROM catalog_feed_names WHERE channel=c.channel
                            AND model=c.model AND upstream=g.binding->>'alias'))
             WHERE g.model=$1",
        )
        .bind(&model.0)
        .bind(self.claim(model))
        .fetch_optional(&self.pool.0)
        .await?;
        Ok(match selected {
            Some((Some(channel), Some(alias))) => Decision::Local(ModelRoute::new(
                model.clone(),
                ChannelId::new(channel),
                ModelId::new(alias),
            )),
            None if !self.engines.columns().1.contains(&model.0) => Decision::External,
            _ => Decision::Denied,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn identity() -> Identity {
        Identity {
            node: "node_1".into(),
            gpu: "GPU-1:slot.0".into(),
            region: "us-west".into(),
            sha256: "01abcdef".repeat(8),
            revision: 1,
        }
    }

    #[test]
    fn each_identity_component_has_to_pass_independently() {
        let base = identity();
        assert!(base.valid());
        for revision in [0, 1, 2, i64::MAX as u64, 1u64 << 63, u64::MAX] {
            let changed = Identity {
                revision,
                ..base.clone()
            };
            assert_eq!(changed.valid(), (1..=i64::MAX as u64).contains(&revision));
        }
        for (value, ok) in [
            ("a".repeat(128), true),
            ("x".into(), true),
            (String::new(), false),
            ("b".repeat(129), false),
            ("ab c".into(), false),
            (".. /".into(), false),
            ("a/b".into(), false),
            ("a\0b".into(), false),
            ("区域".into(), false),
        ] {
            for mut id in [base.clone(), base.clone(), base.clone()]
                .into_iter()
                .enumerate()
            {
                match id.0 {
                    0 => id.1.node = value.clone(),
                    1 => id.1.gpu = value.clone(),
                    _ => id.1.region = value.clone(),
                }
                assert_eq!(id.1.valid(), ok);
            }
        }
        for sha256 in [
            "0".repeat(63),
            "0".repeat(65),
            "G".repeat(64),
            "A".repeat(64),
            "z".repeat(64),
            String::new(),
        ] {
            assert!(!Identity {
                sha256,
                ..base.clone()
            }
            .valid());
        }
    }

    #[test]
    fn local_channels_are_single_model_unique_and_never_external_claims() {
        let channel: ChannelUpstreamConfig = serde_json::from_value(json!({
            "channel":"a","url":"http://127.0.0.1:1/v1/chat/completions",
            "models":{"one":"loaded"},"local_engine":true,"local_identity":identity()
        }))
        .unwrap();
        let only = |ch: &ChannelUpstreamConfig| validate(std::slice::from_ref(ch));
        assert!(only(&channel));
        let mut other = channel.clone();
        other.channel = "b".into();
        assert!(!validate(&[channel.clone(), other.clone()]));
        other.models = BTreeMap::from([("two".into(), "loaded".into())]);
        assert!(validate(&[channel.clone(), other.clone()]));
        other.models.insert("three".into(), "alternate".into());
        assert!(!only(&other));
        other.models.clear();
        assert!(!only(&other));
        let mut altered = channel;
        altered.local_identity.as_mut().unwrap().revision = 0;
        assert!(!only(&altered));
        altered.local_identity = None;
        assert!(only(&altered));
        altered.local_engine = false;
        assert!(only(&altered));
        altered.local_identity = Some(identity());
        assert!(!only(&altered));
    }
}
