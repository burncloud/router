//! 回查启用渠道提供的最终用量。网络请求在扫描器的共享锁之外执行，不重放推理请求。
use super::{
    emit_fault, receipt, ActiveHolds, Clock, FencedWallet, HoldUsageLookup, PendingHold,
    PendingKey, PostgresError, PricingBasis, Report, Stage, UnixMillis, Wallet, WalletError,
};
use crate::pricing::PostgresPrices;
use billing::model::{ModelUsage, TokenUsage};
use billing::ports::Pricing;
use billing_postgres::ResolvedHoldUsage;
use futures_util::{stream, StreamExt as _};
use relay_gateway::PriceSource;
use relay_http::HttpUpstream;
use serde::Deserialize;
use sha2::{Digest as _, Sha256};
use std::{collections::HashMap, sync::Arc, time::Duration};

pub(super) struct Source {
    pub(super) upstream: HttpUpstream,
    prices: PostgresPrices,
}

#[cfg(test)]
mod lookup_tests;

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct SupplierReceipt {
    trace: String,
    model: String,
    channel: String,
    outcome: String,
    input_tokens: u64,
    cached_input_tokens: u64,
    output_tokens: u64,
}

#[cfg(test)]
mod startup_tests;

#[derive(Debug, Clone, Copy)]
pub(super) enum Failure {
    Database,
    Changed,
    Invalid,
    Unreachable,
    Deferred,
}

type Checked = Result<Option<ResolvedHoldUsage>, Failure>;
struct Observation {
    trace: String,
    accepted: bool,
    usage: Option<(ResolvedHoldUsage, TokenUsage)>,
}

type Measured = Result<Option<Observation>, Failure>;
type Attempt = (String, String, String, Vec<u8>, String, bool);
#[derive(Default)]
pub(super) struct Batch(HashMap<PendingKey, Measured>);

fn key(p: &PendingHold) -> PendingKey {
    (p.account.clone(), p.request.clone(), p.hold.clone())
}

pub(super) async fn require_undispatched<C>(
    wallet: &FencedWallet<C>,
    pending: &PendingHold,
) -> Result<(), Failure> {
    let sent: bool = sqlx::query_scalar(
        "SELECT EXISTS (SELECT 1 FROM relay_dispatches WHERE account=$1 AND request=$2)
             OR EXISTS (SELECT 1 FROM relay_attempts WHERE account=$1 AND request=$2)",
    )
    .bind(&pending.account.0)
    .bind(&pending.request.0)
    .fetch_one(&wallet.3)
    .await
    .map_err(|_| Failure::Database)?;
    if sent {
        return Err(Failure::Deferred);
    }
    Ok(())
}

impl HoldUsageLookup for Batch {
    type Error = Failure;
    fn lookup(
        &self,
        p: &PendingHold,
        basis: Option<&PricingBasis>,
    ) -> impl std::future::Future<Output = Checked> + Send {
        std::future::ready(self.verified(p, basis))
    }
}

impl Batch {
    fn observation(&self, key: &PendingKey) -> Result<Option<&Observation>, Failure> {
        self.0
            .get(key)
            .ok_or(Failure::Deferred)?
            .as_ref()
            .map(Option::as_ref)
            .map_err(|e| *e)
    }

    fn verified(&self, p: &PendingHold, basis: Option<&PricingBasis>) -> Checked {
        let found = self
            .observation(&key(p))?
            .and_then(|item| item.usage.as_ref());
        if let Some((item, _)) = found {
            if basis.is_some_and(|saved| *saved != item.basis) {
                return Err(Failure::Changed);
            }
        }
        Ok(found.map(|(item, _)| item.clone()))
    }

    fn confirmed<'a>(
        &'a self,
        key: &PendingKey,
        expected: &ResolvedHoldUsage,
    ) -> super::PRes<(&'a str, TokenUsage, bool)> {
        let failed = || WalletError::Storage(PostgresError::UnknownEntry);
        let Some(Ok(Some(Observation {
            trace,
            accepted,
            usage: Some((item, tokens)),
        }))) = self.0.get(key)
        else {
            return Err(failed());
        };
        if item.amount != expected.amount || item.basis != expected.basis {
            return Err(failed());
        }
        Ok((trace.as_str(), *tokens, *accepted))
    }

    pub(super) async fn expiry<C>(
        &self,
        wallet: &FencedWallet<C>,
        pending: &PendingHold,
        basis: Option<&PricingBasis>,
    ) -> Result<(), Failure> {
        let found = self.observation(&key(pending))?;
        let current: Option<(String, String, String, bool)> = sqlx::query_as(
            "SELECT hold_token,trace::text,quote,lookup_required FROM relay_dispatches
             WHERE account=$1 AND request=$2",
        )
        .bind(&pending.account.0)
        .bind(&pending.request.0)
        .fetch_optional(&wallet.3)
        .await
        .map_err(|_| Failure::Database)?;
        let Some((token, trace, payload, required)) = current else {
            return if found.is_none() {
                require_undispatched(wallet, pending).await
            } else {
                Err(Failure::Changed)
            };
        };
        let (None, quote) = receipt::decode(&payload).map_err(|_| Failure::Invalid)? else {
            return Err(Failure::Invalid);
        };
        if token != pending.hold.0 || basis != Some(&quote) {
            return Err(Failure::Deferred);
        }
        match (required, found) {
            (false, None) => Ok(()),
            (true, Some(observed)) if observed.trace == trace && observed.usage.is_none() => Ok(()),
            _ => Err(Failure::Changed),
        }
    }

    pub(super) async fn save_zero<C>(
        &self,
        wallet: &FencedWallet<C>,
        pending: &PendingHold,
        item: &ResolvedHoldUsage,
    ) -> super::PRes<()> {
        if item.amount.minor_units != 0 {
            return Err(WalletError::Storage(PostgresError::UnknownEntry));
        }
        let key = key(pending);
        let (trace, tokens, accepted) = self.confirmed(&key, item)?;
        if super::usage::counts(tokens) != Some([0, 0, 0]) {
            return Err(WalletError::Storage(PostgresError::UnknownEntry));
        }
        receipt::verified_zero(&wallet.3, &key, trace, &item.basis, accepted).await
    }

    pub(super) async fn save_charge<C, R: Report>(
        &self,
        wallet: &FencedWallet<C>,
        pending: &PendingHold,
        item: &ResolvedHoldUsage,
        report: &R,
    ) -> super::PRes<billing_postgres::HoldSettlementContext> {
        let key = key(pending);
        let failed = || WalletError::Storage(PostgresError::UnknownEntry);
        let (trace, tokens, _) = self.confirmed(&key, item)?;
        let counts = super::usage::counts(tokens);
        if counts.is_none() {
            emit_fault(
                report,
                Stage::Settle,
                Some(pending),
                "reason=meter_count_overflow".into(),
            );
            return Err(failed());
        }
        receipt::stage_charge(
            &wallet.3,
            &key,
            item.amount,
            &item.basis,
            counts,
            Some(trace),
        )
        .await?;
        let saved = wallet
            .recover_context(&pending.account, &pending.request, &pending.hold)
            .await
            .map_err(WalletError::Storage)?
            .ok_or_else(failed)?;
        if saved.resolved_amount != Some(item.amount) || saved.basis != item.basis {
            return Err(failed());
        }
        Ok(saved)
    }
}

pub(super) fn parse(
    raw: &[u8],
    trace: &str,
    channel: &str,
    model: &str,
    accepted: bool,
) -> Result<Option<TokenUsage>, Failure> {
    if !raw.trim_ascii_start().starts_with(b"{") {
        return Err(Failure::Invalid);
    }
    let receipt: SupplierReceipt = serde_json::from_slice(raw).map_err(|_| Failure::Invalid)?;
    if receipt.trace != trace || receipt.model != model || receipt.channel != channel {
        return Err(Failure::Changed);
    }
    let tokens = TokenUsage {
        input_tokens: receipt.input_tokens,
        cached_input_tokens: receipt.cached_input_tokens,
        output_tokens: receipt.output_tokens,
    };
    super::usage::counts(tokens).ok_or(Failure::Invalid)?;
    let empty =
        tokens.input_tokens == 0 && tokens.cached_input_tokens == 0 && tokens.output_tokens == 0;
    match receipt.outcome.as_str() {
        "usage" if accepted => Ok(Some(tokens)),
        "unavailable" if empty => Ok(None),
        "failed" if empty && !accepted => Ok(Some(tokens)),
        _ => Err(Failure::Invalid),
    }
}

impl Source {
    async fn resolve(&self, row: Attempt, stored: Option<&PricingBasis>) -> Measured {
        let (trace, channel, model, digest, payload, accepted) = row;
        let (None, basis) = receipt::decode(&payload).map_err(|_| Failure::Invalid)? else {
            return Err(Failure::Invalid);
        };
        if stored.is_some_and(|original| *original != basis) {
            return Err(Failure::Changed);
        }
        let accepted = accepted || stored.is_some();
        let client = &self.upstream;
        let url = client.channel_url(&basis.channel).ok_or(Failure::Changed)?;
        if basis.channel.0 != channel
            || !client.usage_enabled(&basis.channel)
            || Sha256::digest(url.as_str().as_bytes()).to_vec() != digest
        {
            return Err(Failure::Changed);
        }
        let data = client
            .usage_record(&basis.channel, &trace)
            .await
            .map_err(|_| Failure::Unreachable)?;
        let Some(tokens) = parse(&data, &trace, &channel, &model, accepted)? else {
            return Ok(Some(Observation {
                trace,
                accepted,
                usage: None,
            }));
        };
        let snapshot = self
            .prices
            .snapshot(&basis.channel, &basis.model, basis.at)
            .await
            .map_err(|_| Failure::Database)?;
        let version = snapshot.version();
        if version.id != basis.price
            || version.selling != basis.selling
            || version.cost != basis.cost
            || version.channel != basis.channel
            || version.model != basis.model
            || version.effective_at.0 > basis.at.0
        {
            return Err(Failure::Changed);
        }
        let amount = snapshot
            .price(&ModelUsage {
                model: basis.model.clone(),
                tokens,
            })
            .map_err(|_| Failure::Invalid)?;
        if i64::try_from(amount.minor_units).is_err() {
            return Err(Failure::Invalid);
        }
        Ok(Some(Observation {
            trace,
            accepted,
            usage: Some((ResolvedHoldUsage { amount, basis }, tokens)),
        }))
    }
}

async fn fetch<C>(wallet: &FencedWallet<C>, p: &PendingHold) -> Measured {
    let row:Option<Attempt>=sqlx::query_as(
        "SELECT trace::text,channel,upstream_model,endpoint_hash,quote,(accepted OR unreadable) FROM relay_dispatches d
         WHERE account=$1 AND request=$2 AND hold_token=$3 AND lookup_required
         AND NOT EXISTS(SELECT 1 FROM hold_settlement_contexts c
            WHERE c.account=d.account AND c.request=d.request AND c.resolved_amount IS NOT NULL)
         AND NOT EXISTS(SELECT 1 FROM relay_pending_releases r WHERE r.account=d.account AND r.request=d.request)
         AND NOT EXISTS(SELECT 1 FROM relay_pending_charges q WHERE q.account=d.account AND q.request=d.request)")
        .bind(&p.account.0).bind(&p.request.0).bind(&p.hold.0)
        .fetch_optional(&wallet.3).await.map_err(|_|Failure::Database)?;
    let Some(row) = row else { return Ok(None) };
    let ctx = wallet
        .0
        .hold_settlement_context(&p.account, &p.request)
        .await
        .map_err(|_| Failure::Database)?;
    if ctx.as_ref().is_some_and(|c| c.resolved_amount.is_some()) {
        return Ok(None);
    }
    wallet
        .4
        .as_ref()
        .ok_or(Failure::Changed)?
        .resolve(row, ctx.as_ref().map(|c| &c.basis))
        .await
}

fn store_error(error: WalletError<PostgresError>) -> PostgresError {
    match error {
        WalletError::Storage(e) => e,
        WalletError::Rejected(_) => PostgresError::UnknownEntry,
    }
}

pub(super) async fn collect_for<C: Clock + Send + Sync>(
    wallet: &FencedWallet<C>,
    active: &ActiveHolds,
    holds: &[PendingHold],
    startup: bool,
) -> Batch {
    let mut batch = HashMap::new();
    let mut queries = stream::FuturesUnordered::new();
    let collect = async {
        for p in holds {
            if active.contains(&p.account, &p.request) {
                continue;
            }
            queries.push(async move { (key(p), fetch(wallet, p).await) });
            if queries.len() == 4 {
                if let Some((k, result)) = queries.next().await {
                    batch.insert(k, result);
                }
            }
        }
        while let Some((k, result)) = queries.next().await {
            batch.insert(k, result);
        }
    };
    if startup {
        if tokio::time::timeout(Duration::from_secs(5), collect)
            .await
            .is_err()
        {
            return Batch(batch);
        }
    } else {
        collect.await;
    }
    Batch(batch)
}

impl<C: Clock + Send + Sync> FencedWallet<C> {
    /// 在开放准入前核对明确启用回查的上游。记录确定金额或无费释放依据，保留原有补结时限。
    ///
    /// # Errors
    /// 无法读取冻结或保存已核实的金额时拒绝启动。供应商异常时保留未决冻结并报告。
    pub async fn with_usage_source<R: Report>(
        mut self,
        upstream: HttpUpstream,
        prices: PostgresPrices,
        report: &R,
    ) -> Result<Self, PostgresError> {
        self.4 = Some(Arc::new(Source { upstream, prices }));
        let holds = self
            .0
            .open_holds_created_before(UnixMillis(i64::MAX.unsigned_abs()))
            .await
            .map_err(store_error)?;
        let batch = collect_for(&self, &ActiveHolds::default(), &holds, true).await;
        for p in holds {
            match batch.lookup(&p, None).await {
                Ok(Some(item)) if item.amount.minor_units > 0 => {
                    batch
                        .save_charge(&self, &p, &item, report)
                        .await
                        .map_err(store_error)?;
                }
                Ok(Some(item)) => {
                    batch
                        .save_zero(&self, &p, &item)
                        .await
                        .map_err(store_error)?;
                }
                Ok(None) => (),
                Err(_) => emit_fault(
                    report,
                    Stage::Settle,
                    Some(&p),
                    "reason=usage_lookup_failed".into(),
                ),
            }
        }
        super::completion::recover(&self, &ActiveHolds::default(), true).await?;
        Ok(self)
    }
}

#[cfg(test)]
mod tests {
    use super::parse;

    #[tokio::test]
    async fn saved_basis_confirms_acceptance_despite_missing_dispatch_flag() {
        use super::{receipt, Failure, HttpUpstream, PostgresPrices, Source};
        use relay_http::{ChannelEndpoint, Timeouts, UpstreamKey, UpstreamUrl};
        use sha2::{Digest as _, Sha256};
        use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};

        let payload = String::from(
            r#"{"channel":"c","model":"m","price":"v","customer":"stable","at":1,"cost":[2,1,10],"selling":[2,1,10]}"#,
        );
        let (_, basis) = receipt::decode(&payload).unwrap();
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let url = UpstreamUrl::parse(&format!("http://{addr}/v1/chat/completions")).unwrap();
        let digest = Sha256::digest(url.as_str().as_bytes()).to_vec();
        let endpoint = ChannelEndpoint::new(url, UpstreamKey::new("test").unwrap())
            .with_usage_lookup()
            .unwrap();
        let upstream =
            HttpUpstream::from_channels([(basis.channel.clone(), endpoint)], Timeouts::DEFAULT)
                .unwrap();
        let pool = sqlx::PgPool::connect_lazy("postgres://localhost/test").unwrap();
        pool.close().await;
        let source = Source {
            upstream,
            prices: PostgresPrices::new(pricing_postgres::PostgresPriceVersions::new(pool)),
        };
        let trace = "12345678-1234-1234-1234-123456789abc";
        let server = tokio::spawn(async move {
            let (mut stream, _) = listener.accept().await.unwrap();
            let mut lines = BufReader::new(&mut stream).lines();
            while let Some(line) = lines.next_line().await.unwrap() {
                if line.is_empty() {
                    break;
                }
            }
            let doc = format!(
                r#"{{"trace":"{trace}","model":"m","channel":"c","outcome":"failed","input_tokens":0,"cached_input_tokens":0,"output_tokens":0}}"#
            );
            let reply = format!(
                "HTTP/1.1 200 OK\r\nContent-Length: {}\r\n\r\n{doc}",
                doc.len()
            );
            stream.write_all(reply.as_bytes()).await.unwrap();
        });
        let row = (trace.into(), "c".into(), "m".into(), digest, payload, false);
        assert!(matches!(
            source.resolve(row, Some(&basis)).await,
            Err(Failure::Invalid)
        ));
        server.await.unwrap();
    }

    #[test]
    fn supplier_receipt_has_exact_object_and_status_shapes() {
        let valid = r#"{"trace":"tr","model":"m","channel":"c","outcome":"usage","input_tokens":2,"cached_input_tokens":1,"output_tokens":3}"#;
        let check = |s: &str| parse(s.as_bytes(), "tr", "c", "m", true);
        assert!(matches!(check(valid), Ok(Some(t)) if t.cached_input_tokens == 1));
        for doc in [
            r#"["tr","m","c","usage",2,1,3]"#.to_owned(),
            valid.replace("\"usage\"", r#"{"usage":null}"#),
            valid.replace("\"usage\"", r#""usage","outcome":"usage""#),
            valid.replace("\"tr\"", r#""tr","trace":"other""#),
            valid.replace("usage", "failed"),
            valid.replace("usage", "unavailable"),
        ] {
            assert!(check(&doc).is_err());
        }
        assert!(parse(valid.as_bytes(), "tr", "c", "m", false).is_err());
    }

    #[test]
    fn supplier_token_totals_must_fit_each_stored_counter() {
        let mut doc = serde_json::json!({
            "trace":"tr", "model":"m", "channel":"c", "outcome":"usage",
            "input_tokens":1, "cached_input_tokens":1, "output_tokens":1
        });
        for field in ["input_tokens", "cached_input_tokens", "output_tokens"] {
            let limit = i64::MAX.unsigned_abs();
            doc[field] = limit.into();
            assert!(matches!(
                parse(doc.to_string().as_bytes(), "tr", "c", "m", true),
                Ok(Some(_))
            ));
            doc[field] = (limit + 1).into();
            assert!(parse(doc.to_string().as_bytes(), "tr", "c", "m", true).is_err());
            doc[field] = 1.into();
        }
    }

    #[test]
    fn failure_must_match_acceptance_and_all_counters() {
        let failed = r#"{"trace":"tr","model":"m","channel":"c","outcome":"failed","input_tokens":0,"cached_input_tokens":0,"output_tokens":0}"#;
        let check = |s: &str, accepted| parse(s.as_bytes(), "tr", "c", "m", accepted);
        let unavailable = failed.replace("failed", "unavailable");
        assert!(
            matches!(check(failed, false), Ok(Some(t)) if t.input_tokens == 0
            && t.cached_input_tokens == 0 && t.output_tokens == 0)
        );
        assert!(check(failed, true).is_err());
        for accepted in [false, true] {
            assert!(matches!(check(&unavailable, accepted), Ok(None)));
            for field in ["input_tokens", "cached_input_tokens", "output_tokens"] {
                let left = format!(r#""{field}":0"#);
                let right = format!(r#""{field}":1"#);
                for raw in [failed, &unavailable] {
                    assert!(check(&raw.replace(&left, &right), accepted).is_err());
                }
            }
        }
        for bad in [("tr", "other"), ("m", "other"), ("c", "other")] {
            let rejected = failed.replace(&format!(r#":"{}""#, bad.0), &format!(r#":"{}""#, bad.1));
            assert!(check(&rejected, false).is_err());
        }
    }
}

#[cfg(test)]
mod recovery_tests;
