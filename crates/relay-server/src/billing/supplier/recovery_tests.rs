use super::{key, Batch, ResolvedHoldUsage, TokenUsage};
use crate::billing::{scan_holds_once, ActiveHolds, FencedWallet, InstanceLock, PersistingWallet};
use crate::chat::NoLimitReport;
use billing::model::{PendingHold, PricingBasis, SellingPriceVersionId, TokenPrices};
use billing::ports::Wallet;
use kernel::model::{
    AccountId, ChannelId, CreditId, Currency, CustomerType, KeyId, ModelId, Money, RequestId,
    UnixMillis,
};
use sqlx::{Connection, PgConnection};

mod verification;

fn usd(minor_units: u64) -> Money {
    Money {
        minor_units,
        currency: Currency::Usd,
    }
}

fn quote() -> ResolvedHoldUsage {
    let prices = TokenPrices {
        input: usd(2_000_000),
        cached_input: usd(1_000_000),
        output: usd(10_000_000),
    };
    ResolvedHoldUsage {
        amount: usd(93),
        basis: PricingBasis {
            channel: ChannelId("test".into()),
            model: ModelId("gpt".into()),
            customer: CustomerType::Stable,
            at: UnixMillis(1),
            cost: prices,
            selling: prices,
            price: SellingPriceVersionId("v1".into()),
        },
    }
}

async fn create_hold(wallet: &FencedWallet, id: &str) -> PendingHold {
    let account = AccountId("meter".into());
    let request = RequestId(id.into());
    let key = KeyId("key".into());
    let amount = usd(200);
    let hold = wallet
        .0
        .hold(&account, &request, &key, None, amount)
        .await
        .unwrap();
    PendingHold {
        account,
        request,
        key,
        amount,
        hold,
        created_at: UnixMillis(1),
    }
}

async fn rows(wallet: &FencedWallet) -> (i64, i64, i64, i64) {
    sqlx::query_as(
        "SELECT
         (SELECT COUNT(*) FROM relay_pending_charges),
         (SELECT COUNT(*) FROM relay_console_usage WHERE input_tokens=10 AND cached_input_tokens=3 AND output_tokens=7),
         (SELECT COUNT(*) FROM hold_settlement_contexts WHERE resolved_amount=93),
         (SELECT COUNT(*) FROM entries WHERE account_kind='revenue' AND amount=93)"
    ).fetch_one(&wallet.3).await.unwrap()
}

async fn check_pending_release(wallet: &FencedWallet) {
    use crate::billing::receipt;
    let p = create_hold(wallet, "release-status").await;
    receipt::mark_release(&wallet.3, &p.account, &p.request, &p.hold, false)
        .await
        .unwrap();
    assert!(matches!(
        wallet.suspension(p.clone()).await.unwrap(),
        Some(relay_admin::SuspendedWire::ReleaseUnfinished(hold))
            if hold.hold_id == p.hold.0 && hold.request_id == p.request.0
    ));
    let changed = sqlx::query(
        "UPDATE relay_pending_releases SET hold_token=hold_token || 'x'
         WHERE account=$1 AND request=$2",
    )
    .bind(&p.account.0)
    .bind(&p.request.0)
    .execute(&wallet.3)
    .await
    .unwrap();
    assert_eq!(changed.rows_affected(), 1);
    assert_eq!(
        wallet.suspension(p).await,
        Err(relay_admin::ErrorCode::HoldMismatch)
    );
}

async fn check_pending_charge(wallet: &FencedWallet) {
    use crate::billing::receipt;
    use billing::errors::WalletError;
    use billing_postgres::PostgresError;
    let p = create_hold(wallet, "charge-status").await;
    let usage = quote();
    let saved = wallet
        .0
        .record_hold_settlement(&p.account, &p.request, &p.hold, usage.amount, &usage.basis)
        .await
        .unwrap();
    assert_eq!(saved.resolved_amount, Some(usd(93)));
    let stage = async |token: &str, amount: Money| {
        let payload = receipt::encode(Some(amount), &usage.basis).unwrap();
        let result = sqlx::query(
            "INSERT INTO relay_pending_charges(account,request,hold_token,payload)
             VALUES ($1,$2,$3,$4) ON CONFLICT (account,request)
             DO UPDATE SET hold_token=excluded.hold_token,payload=excluded.payload",
        )
        .bind(&p.account.0)
        .bind(&p.request.0)
        .bind(token)
        .bind(payload)
        .execute(&wallet.3)
        .await
        .unwrap();
        assert_eq!(result.rows_affected(), 1);
    };
    stage(&p.hold.0, usd(93)).await;
    assert!(matches!(
        wallet.suspension(p.clone()).await.unwrap(),
        Some(relay_admin::SuspendedWire::SettleUnfinished {hold, amount})
            if hold.hold_id == p.hold.0 && amount.minor_units == 93 && amount.currency == relay_admin::CurrencyCode::Usd
    ));
    stage(&p.hold.0, usd(94)).await;
    assert!(matches!(
        wallet.open_status(&p).await,
        Err(WalletError::Storage(PostgresError::UnknownEntry))
    ));
    stage(&format!("{}x", p.hold.0), usd(93)).await;
    assert_eq!(
        wallet.suspension(p.clone()).await,
        Err(relay_admin::ErrorCode::HoldMismatch)
    );
    assert_eq!(
        wallet.0.held(&p.account, &p.request).await.unwrap(),
        p.amount
    );
}

#[tokio::test]
async fn suspension_rejects_stale_receipts_and_disagreement_with_confirmed_charges() {
    let url = std::env::var("DATABASE_URL").expect("receipt status requires PostgreSQL");
    let schema = format!("receipt_status_{}", std::process::id());
    let mut db = PgConnection::connect(&url).await.unwrap();
    sqlx::query(sqlx::AssertSqlSafe(format!("CREATE SCHEMA {schema}")))
        .execute(&mut db)
        .await
        .unwrap();
    let sep = if url.contains('?') { '&' } else { '?' };
    let scoped = format!("{url}{sep}options=-c%20search_path%3D{schema}");
    let lease = InstanceLock::try_acquire(&scoped, InstanceLock::DEFAULT_TTL)
        .await
        .unwrap()
        .unwrap();
    let wallet = lease.connect_wallet().await.unwrap();
    let account = AccountId("meter".into());
    wallet
        .0
        .open_account(&account, Currency::Usd)
        .await
        .unwrap();
    wallet
        .0
        .credit(&account, &CreditId("fund".into()), usd(1000))
        .await
        .unwrap();
    check_pending_release(&wallet).await;
    check_pending_charge(&wallet).await;
    assert_eq!(rows(&wallet).await, (1, 0, 1, 0));
    lease.release().await;
    sqlx::query(sqlx::AssertSqlSafe(format!("DROP SCHEMA {schema} CASCADE")))
        .execute(&mut db)
        .await
        .unwrap();
}

async fn fail_first_receipts(wallet: &FencedWallet) {
    let active = ActiveHolds::default();
    let live = PersistingWallet::fenced(wallet, active.clone());
    let p = create_hold(wallet, "live").await;
    let client = upstream("http://127.0.0.1:1234/v1/chat/completions");
    let trace = attempt(wallet, &p, &client).await;
    accepted(&live, &p, &trace).await.unwrap();
    let supplier = create_hold(wallet, "supplier").await;
    let quote = quote();
    let (amount, basis) = (quote.amount, &quote.basis);
    sqlx::query("ALTER TABLE relay_console_usage ADD CONSTRAINT test_meter_failure CHECK(false)")
        .execute(&wallet.3)
        .await
        .unwrap();
    let result = live
        .confirm_delivery(
            &p.account,
            &p.request,
            &p.hold,
            amount,
            basis,
            Some([10, 3, 7]),
        )
        .await;
    assert!(result.is_err());
    assert!(live
        .settle(&p.account, &p.request, &p.hold, amount, basis)
        .await
        .is_err());
    assert!(active.contains(&p.account, &p.request));
    assert_eq!(live.pending().len(), 1);
    let supply = simulated(wallet, &supplier).await;
    let result = supply
        .save_charge(wallet, &supplier, &quote, &NoLimitReport)
        .await;
    assert!(result.is_err());
    assert_eq!(rows(wallet).await, (0, 0, 0, 0));
    sqlx::query("ALTER TABLE relay_console_usage DROP CONSTRAINT test_meter_failure")
        .execute(&wallet.3)
        .await
        .unwrap();
    live.retry(&NoLimitReport).await;
    assert!(!active.contains(&p.account, &p.request));
    assert!(live.pending().is_empty());
    assert_eq!(rows(wallet).await, (0, 1, 1, 1));
    fail_context_transfer(wallet, &supplier, &supply).await;
}

async fn simulated(wallet: &FencedWallet, p: &PendingHold) -> Batch {
    let client = upstream("http://127.0.0.1:1234/v1/chat/completions");
    let trace = attempt(wallet, p, &client).await;
    sqlx::query("UPDATE relay_dispatches SET accepted=TRUE WHERE trace::text=$1")
        .bind(&trace)
        .execute(&wallet.3)
        .await
        .unwrap();
    batch(p, trace, quote())
}

fn batch(p: &PendingHold, trace: String, usage: ResolvedHoldUsage) -> Batch {
    let (input_tokens, cached_input_tokens, output_tokens) = if usage.amount.minor_units == 0 {
        (0, 0, 0)
    } else {
        (10, 3, 7)
    };
    let tokens = TokenUsage {
        input_tokens,
        cached_input_tokens,
        output_tokens,
    };
    let mut result = Batch::default();
    result.0.insert(
        key(p),
        Ok(Some(super::Observation {
            trace,
            accepted: true,
            usage: Some((usage, tokens)),
        })),
    );
    result
}

async fn fail_context_transfer(wallet: &FencedWallet, p: &PendingHold, supply: &Batch) {
    let sql=match p.request.0.as_str(){
        "supplier"=>"ALTER TABLE hold_settlement_contexts ADD CONSTRAINT test_context_failure CHECK(request<>'supplier')",
        "restart"=>"ALTER TABLE hold_settlement_contexts ADD CONSTRAINT test_context_failure CHECK(request<>'restart')",
        _=>panic!("unexpected request"),
    };
    sqlx::query(sql).execute(&wallet.3).await.unwrap();
    let result = supply
        .save_charge(wallet, p, &quote(), &NoLimitReport)
        .await;
    assert!(result.is_err());
    let status = wallet.suspension(p.clone()).await.unwrap();
    assert!(
        matches!(status,Some(relay_admin::SuspendedWire::SettleUnfinished{hold,amount})
        if hold.request_id==p.request.0 && amount.minor_units==93 && amount.currency==relay_admin::CurrencyCode::Usd)
    );
    let mut stale = p.clone();
    stale.hold.0.push('x');
    assert_eq!(
        wallet.suspension(stale).await,
        Err(relay_admin::ErrorCode::HoldMismatch)
    );
    assert!(wallet
        .0
        .release(&p.account, &p.request, &p.hold)
        .await
        .is_err());
    sqlx::query("ALTER TABLE hold_settlement_contexts DROP CONSTRAINT test_context_failure")
        .execute(&wallet.3)
        .await
        .unwrap();
}

async fn drain(wallet: &FencedWallet) {
    let report = scan_holds_once(
        wallet,
        &ActiveHolds::default(),
        UnixMillis(i64::MAX.unsigned_abs()),
        &NoLimitReport,
    )
    .await
    .unwrap();
    assert_eq!((report.settled, report.kept_pending), (1, 0));
}

#[tokio::test]
async fn meter_failures_rollback_and_recovery_retains_counts_across_scan_and_takeover() {
    let url = std::env::var("DATABASE_URL").expect("meter recovery requires PostgreSQL");
    let schema = format!("usage_case_{}", std::process::id());
    let mut db = PgConnection::connect(&url).await.unwrap();
    sqlx::query(sqlx::AssertSqlSafe(format!("CREATE SCHEMA {schema}")))
        .execute(&mut db)
        .await
        .unwrap();
    let sep = if url.contains('?') { '&' } else { '?' };
    let scoped = format!("{url}{sep}options=-c%20search_path%3D{schema}");
    let lease = async || {
        InstanceLock::try_acquire(&scoped, InstanceLock::DEFAULT_TTL)
            .await
            .unwrap()
            .unwrap()
    };
    let lock = lease().await;
    let wallet = lock.connect_wallet().await.unwrap();
    let account = AccountId("meter".into());
    wallet
        .0
        .open_account(&account, Currency::Usd)
        .await
        .unwrap();
    wallet
        .0
        .credit(&account, &CreditId("fund".into()), usd(1000))
        .await
        .unwrap();
    fail_first_receipts(&wallet).await;
    assert_eq!(rows(&wallet).await, (1, 2, 1, 1));
    drain(&wallet).await;
    assert_eq!(rows(&wallet).await, (0, 2, 2, 2));
    let last = create_hold(&wallet, "restart").await;
    let supply = simulated(&wallet, &last).await;
    fail_context_transfer(&wallet, &last, &supply).await;
    assert_eq!(rows(&wallet).await, (1, 3, 2, 2));
    lock.release().await;
    let next = lease().await;
    let wallet = next.connect_wallet().await.unwrap();
    assert_eq!(rows(&wallet).await, (0, 3, 3, 2));
    drain(&wallet).await;
    assert_eq!(rows(&wallet).await, (0, 3, 3, 3));
    assert_eq!(
        wallet
            .0
            .balance(&account, Currency::Usd)
            .await
            .unwrap()
            .minor_units,
        721
    );
    next.release().await;
    sqlx::query(sqlx::AssertSqlSafe(format!("DROP SCHEMA {schema} CASCADE")))
        .execute(&mut db)
        .await
        .unwrap();
}

#[tokio::test]
async fn capacity_requires_both_registered_origin_and_file_reference() {
    use crate::{ChannelUpstreamConfig, Config, DatabaseConfig, UpstreamConfig};
    use channel_registry::capacity::Error;
    use channel_registry::{Account, ChannelKind, ChannelRegistration, ChannelRegistry, KeyRef};
    let (lease, wallet, db, schema) = isolated("binding").await;
    let registry = ChannelRegistry::new(wallet.3.clone());
    registry.migrate().await.unwrap();
    let entry = ChannelRegistration {
        id: ChannelId("channel".into()),
        kind: ChannelKind::Qiniu,
        account: Account("provider".into()),
        key_ref: KeyRef("channel.key".into()),
        updated_at: UnixMillis(1),
    };
    registry.upsert(&entry).await.unwrap();
    let mut ch: ChannelUpstreamConfig =
        toml::from_str("channel='channel'\nurl='https://unused.invalid'").unwrap();
    ch.url = format!("{}/chat/completions", entry.endpoint());
    ch.resolved_file = Some(entry.key_ref.0.clone());
    let config = Config {
        listen: "127.0.0.1:0".parse().unwrap(),
        admin: None,
        database: Some(DatabaseConfig {
            url: "one".into(),
            identity_url: "two".into(),
            capacity_control: true,
            capacity_loopback: false,
        }),
        upstream: Some(UpstreamConfig {
            require_key_files: true,
            ..UpstreamConfig::default()
        }),
        channels: vec![ch],
        models: vec![],
        pricing: None,
    };
    config.check_capacity_bindings(&wallet.3).await.unwrap();
    for case in ["disabled", "optional", "inline", "url", "other", "path"] {
        let mut original = config.clone();
        let up = original.upstream.as_mut().unwrap();
        match case {
            "disabled" => original.database.as_mut().unwrap().capacity_control = false,
            "optional" => up.require_key_files = false,
            "inline" => up.key = Some("test".into()),
            "url" => up.url = Some("https://unused.invalid".into()),
            "other" => original.channels[0].resolved_file = Some("different.key".into()),
            _ => original.channels[0].url.push_str("/different"),
        }
        let check = original.check_capacity_bindings(&wallet.3).await;
        if matches!(case, "other" | "path") {
            assert!(matches!(check, Err(Error::Conflict)));
        } else {
            assert!(matches!(check, Err(Error::Invalid)));
        }
    }
    cleanup(lease, db, &schema).await;
}

async fn isolated(case: &str) -> (InstanceLock, FencedWallet, PgConnection, String) {
    let url = std::env::var("DATABASE_URL").expect("supplier recovery requires PostgreSQL");
    let schema = format!("receipt_{case}_{}", std::process::id());
    let mut db = PgConnection::connect(&url).await.unwrap();
    sqlx::query(sqlx::AssertSqlSafe(format!("CREATE SCHEMA {schema}")))
        .execute(&mut db)
        .await
        .unwrap();
    let sep = if url.contains('?') { '&' } else { '?' };
    let scoped = format!("{url}{sep}options=-c%20search_path%3D{schema}");
    let lease = InstanceLock::try_acquire(&scoped, InstanceLock::DEFAULT_TTL)
        .await
        .unwrap()
        .unwrap();
    let wallet = lease.connect_wallet().await.unwrap();
    let account = AccountId("meter".into());
    wallet
        .0
        .open_account(&account, Currency::Usd)
        .await
        .unwrap();
    wallet
        .0
        .credit(&account, &CreditId("fund".into()), usd(1000))
        .await
        .unwrap();
    (lease, wallet, db, schema)
}

async fn cleanup(lease: InstanceLock, mut db: PgConnection, schema: &str) {
    lease.release().await;
    sqlx::query(sqlx::AssertSqlSafe(format!("DROP SCHEMA {schema} CASCADE")))
        .execute(&mut db)
        .await
        .unwrap();
}

fn upstream(address: &str) -> super::HttpUpstream {
    use relay_http::{ChannelEndpoint, HttpUpstream, Timeouts, UpstreamKey, UpstreamUrl};
    let endpoint = ChannelEndpoint::new(
        UpstreamUrl::parse(address).unwrap(),
        UpstreamKey::new("local-test").unwrap(),
    )
    .with_usage_lookup()
    .unwrap();
    HttpUpstream::from_channels([(quote().basis.channel, endpoint)], Timeouts::DEFAULT).unwrap()
}

async fn attempt(wallet: &FencedWallet, p: &PendingHold, client: &super::HttpUpstream) -> String {
    let live = PersistingWallet::fenced(wallet, ActiveHolds::default());
    let b = quote().basis;
    let dispatch = relay_gateway::Dispatch {
        account: &p.account,
        request: &p.request,
        hold: &p.hold,
        channel: &b.channel,
        basis: &b,
        upstream_model: &b.model,
    };
    live.dispatch(&dispatch, client, false)
        .await
        .unwrap()
        .unwrap()
        .1
        .trace
}

async fn accepted(
    live: &PersistingWallet,
    p: &PendingHold,
    trace: &str,
) -> crate::billing::PRes<()> {
    let b = quote().basis;
    let dispatch = relay_gateway::Dispatch {
        account: &p.account,
        request: &p.request,
        hold: &p.hold,
        channel: &b.channel,
        basis: &b,
        upstream_model: &b.model,
    };
    live.record_response(&dispatch, trace, 200, false).await
}

#[tokio::test]
async fn failed_response_record_never_becomes_a_charge_on_retry() {
    let (lease, wallet, db, schema) = isolated("no_reply").await;
    let active = ActiveHolds::default();
    let live = PersistingWallet::fenced(&wallet, active.clone());
    let p = create_hold(&wallet, "no_reply").await;
    let client = upstream("http://127.0.0.1:1234/v1/chat/completions");
    let trace = attempt(&wallet, &p, &client).await;
    sqlx::query("ALTER TABLE relay_attempt_responses ADD CONSTRAINT reject_response CHECK(false)")
        .execute(&wallet.3)
        .await
        .unwrap();
    assert!(accepted(&live, &p, &trace).await.is_err());
    let q = quote();
    let submit = || {
        live.confirm_delivery(
            &p.account,
            &p.request,
            &p.hold,
            q.amount,
            &q.basis,
            Some([10, 3, 7]),
        )
    };
    assert!(submit().await.is_err());
    assert!(live
        .settle(&p.account, &p.request, &p.hold, q.amount, &q.basis)
        .await
        .is_err());
    live.retry(&NoLimitReport).await;
    assert_eq!(rows(&wallet).await, (0, 0, 0, 0));
    assert_eq!(live.pending().len(), 1);
    assert!(active.contains(&p.account, &p.request));
    sqlx::query("ALTER TABLE relay_attempt_responses DROP CONSTRAINT reject_response")
        .execute(&wallet.3)
        .await
        .unwrap();
    accepted(&live, &p, &trace).await.unwrap();
    let k = key(&p);
    for (amount, values) in [
        (usd(92), [10, 3, 7]),
        (q.amount, [10, 3, 8]),
        (q.amount, [-10, 3, 7]),
    ] {
        assert!(
            crate::billing::meter::capture(&wallet.3, &k, amount, &q.basis, values)
                .await
                .is_err()
        );
    }
    assert_eq!(
        sqlx::query_scalar::<_, i64>("SELECT count(*) FROM relay_meter_receipts")
            .fetch_one(&wallet.3)
            .await
            .unwrap(),
        0
    );
    live.retry(&NoLimitReport).await;
    live.retry(&NoLimitReport).await;
    assert_eq!(rows(&wallet).await, (0, 1, 1, 1));
    assert!(live.pending().is_empty());
    cleanup(lease, db, &schema).await;
}

#[tokio::test]
async fn unavailable_after_24h_retains_required_lookup_but_expires_undispatched_hold() {
    use axum::{routing::get, Router};
    use std::sync::{
        atomic::{AtomicUsize, Ordering},
        Arc,
    };
    let (lease, wallet, db, schema) = isolated("delayed").await;
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let client = upstream(&format!(
        "http://{}/v1/chat/completions",
        listener.local_addr().unwrap()
    ));
    let p = create_hold(&wallet, "delayed").await;
    let _ = create_hold(&wallet, "unsent").await;
    let trace = attempt(&wallet, &p, &client).await;
    let reads = Arc::new(AtomicUsize::new(0));
    let count = Arc::clone(&reads);
    let payload =
        serde_json::json!({"trace":trace,"model":"gpt","channel":"test","outcome":"unavailable",
        "input_tokens":0,"cached_input_tokens":0,"output_tokens":0})
        .to_string();
    let app = Router::new().route(
        &format!("/v1/burncloud/usage/{trace}"),
        get(move || {
            count.fetch_add(1, Ordering::Relaxed);
            std::future::ready(payload.clone())
        }),
    );
    let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
    let prices = crate::pricing::from_pool(wallet.3.clone()).await.unwrap();
    let wallet = wallet
        .with_usage_source(client, prices, &NoLimitReport)
        .await
        .unwrap();
    let now = UnixMillis(i64::MAX.unsigned_abs());
    for expired in [1, 0] {
        let report = scan_holds_once(&wallet, &ActiveHolds::default(), now, &NoLimitReport)
            .await
            .unwrap();
        assert_eq!(
            (
                report.released_expired,
                report.released_zero_usage,
                report.kept_pending
            ),
            (expired, 0, 1)
        );
        let open = wallet.0.open_holds_created_before(now).await.unwrap();
        assert_eq!(open.len(), 1);
        assert_eq!(open[0].hold, p.hold);
        assert!(wallet
            .pending_release(&p.account, &p.request)
            .await
            .unwrap()
            .is_none());
        assert_eq!(rows(&wallet).await, (0, 0, 0, 0));
    }
    assert_eq!(reads.load(Ordering::Relaxed), 3);
    sqlx::query("UPDATE relay_dispatches SET accepted=TRUE WHERE trace::text=$1")
        .bind(&trace)
        .execute(&wallet.3)
        .await
        .unwrap();
    let headers = scan_holds_once(&wallet, &ActiveHolds::default(), now, &NoLimitReport)
        .await
        .unwrap();
    assert_eq!((headers.released_expired, headers.kept_pending), (0, 1));
    wallet
        .0
        .save_hold_basis(&p.account, &p.request, &p.hold, &quote().basis)
        .await
        .unwrap();
    let expired = scan_holds_once(&wallet, &ActiveHolds::default(), now, &NoLimitReport)
        .await
        .unwrap();
    assert_eq!(
        (
            expired.released_expired,
            expired.released_zero_usage,
            expired.kept_pending
        ),
        (1, 0, 0)
    );
    assert!(
        matches!(expired.alerts.as_slice(),[billing_postgres::ScanAlert::ExpiredReleased{pending,..}] if pending.hold==p.hold)
    );
    assert_eq!(reads.load(Ordering::Relaxed), 5);
    assert_eq!(rows(&wallet).await, (0, 0, 0, 0));
    server.abort();
    cleanup(lease, db, &schema).await;
}

#[tokio::test]
async fn stale_supplier_charge_or_zero_cannot_finalize_replacement_attempt() {
    let (lease, wallet, db, schema) = isolated("rotated").await;
    let client = upstream("http://127.0.0.1:1234/v1/chat/completions");
    let p = create_hold(&wallet, "same-request").await;
    let stale = attempt(&wallet, &p, &client).await;
    let current = attempt(&wallet, &p, &client).await;
    assert_ne!(current, stale);
    sqlx::query(
        "UPDATE relay_dispatches SET accepted=TRUE,capacity_bound=TRUE WHERE trace::text=$1",
    )
    .bind(&current)
    .execute(&wallet.3)
    .await
    .unwrap();
    let zero = ResolvedHoldUsage {
        amount: usd(0),
        basis: quote().basis,
    };
    assert!(batch(&p, stale.clone(), quote())
        .save_charge(&wallet, &p, &quote(), &NoLimitReport)
        .await
        .is_err());
    assert!(batch(&p, stale, zero.clone())
        .save_zero(&wallet, &p, &zero)
        .await
        .is_err());
    let mut other = quote();
    other.basis.price = SellingPriceVersionId("changed".into());
    assert!(batch(&p, current.clone(), other.clone())
        .save_charge(&wallet, &p, &other, &NoLimitReport)
        .await
        .is_err());
    let proofs = || {
        sqlx::query_scalar::<_, i64>("SELECT count(*) FROM relay_capacity_returns")
            .fetch_one(&wallet.3)
    };
    assert_eq!(rows(&wallet).await, (0, 0, 0, 0));
    assert_eq!(proofs().await.unwrap(), 0);
    assert!(wallet
        .pending_release(&p.account, &p.request)
        .await
        .unwrap()
        .is_none());
    sqlx::query("ALTER TABLE relay_pending_releases ADD CONSTRAINT fail_zero CHECK(false)")
        .execute(&wallet.3)
        .await
        .unwrap();
    let zero_evidence = || {
        sqlx::query_scalar::<_, i64>(
            "SELECT count(*) FROM relay_console_usage WHERE request='same-request'
          AND input_tokens=0 AND cached_input_tokens=0 AND output_tokens=0",
        )
        .fetch_one(&wallet.3)
    };
    let verified = batch(&p, current, zero.clone());
    assert!(verified.save_zero(&wallet, &p, &zero).await.is_err());
    assert_eq!(proofs().await.unwrap(), 0);
    assert_eq!(zero_evidence().await.unwrap(), 0);
    sqlx::query("ALTER TABLE relay_pending_releases DROP CONSTRAINT fail_zero")
        .execute(&wallet.3)
        .await
        .unwrap();
    for _ in 0..2 {
        verified.save_zero(&wallet, &p, &zero).await.unwrap();
        assert_eq!(zero_evidence().await.unwrap(), 1);
        assert_eq!(proofs().await.unwrap(), 1);
        assert_eq!(
            wallet
                .pending_release(&p.account, &p.request)
                .await
                .unwrap(),
            Some((p.hold.clone(), true))
        );
    }
    assert_eq!(rows(&wallet).await, (0, 0, 0, 0));
    cleanup(lease, db, &schema).await;
}

#[tokio::test]
async fn headers_without_lookup_do_not_prove_completion_at_expiry() {
    use relay_http::{ChannelEndpoint, HttpUpstream, Timeouts, UpstreamKey, UpstreamUrl};
    let (lease, wallet, db, schema) = isolated("headers").await;
    let p = create_hold(&wallet, "headers-only").await;
    let endpoint = ChannelEndpoint::new(
        UpstreamUrl::parse("http://127.0.0.1:1234/v1/chat/completions").unwrap(),
        UpstreamKey::new("local-test").unwrap(),
    );
    let client =
        HttpUpstream::from_channels([(quote().basis.channel, endpoint)], Timeouts::DEFAULT)
            .unwrap();
    let trace = attempt(&wallet, &p, &client).await;
    sqlx::query("UPDATE relay_dispatches SET accepted=TRUE WHERE trace::text=$1")
        .bind(trace)
        .execute(&wallet.3)
        .await
        .unwrap();
    let active = ActiveHolds::default();
    let now = UnixMillis(i64::MAX.unsigned_abs());
    let held = scan_holds_once(&wallet, &active, now, &NoLimitReport)
        .await
        .unwrap();
    assert_eq!((held.kept_pending, held.released_expired), (1, 0));
    assert!(
        matches!(held.alerts.as_slice(),[billing_postgres::ScanAlert::LookupFailed{pending,..}] if pending.hold==p.hold)
    );
    wallet
        .0
        .save_hold_basis(&p.account, &p.request, &p.hold, &quote().basis)
        .await
        .unwrap();
    let released = scan_holds_once(&wallet, &active, now, &NoLimitReport)
        .await
        .unwrap();
    assert_eq!((released.kept_pending, released.released_expired), (0, 1));
    assert!(
        matches!(released.alerts.as_slice(),[billing_postgres::ScanAlert::ExpiredReleased{pending,..}] if pending.hold==p.hold)
    );
    assert_eq!(rows(&wallet).await, (0, 0, 0, 0));
    cleanup(lease, db, &schema).await;
}

#[tokio::test]
async fn confirmed_usage_and_capacity_proof_rollback_with_failed_meter_append() {
    let (lease, wallet, db, schema) = isolated("atomic").await;
    let p = create_hold(&wallet, "failed-meter").await;
    let verified = simulated(&wallet, &p).await;
    sqlx::query("UPDATE relay_dispatches SET capacity_bound=TRUE")
        .execute(&wallet.3)
        .await
        .unwrap();
    sqlx::query("ALTER TABLE relay_console_usage ADD CONSTRAINT fail_meter CHECK(false)")
        .execute(&wallet.3)
        .await
        .unwrap();
    let proofs = || {
        sqlx::query_scalar::<_, i64>("SELECT count(*) FROM relay_capacity_returns")
            .fetch_one(&wallet.3)
    };
    assert!(verified
        .save_charge(&wallet, &p, &quote(), &NoLimitReport)
        .await
        .is_err());
    assert_eq!(proofs().await.unwrap(), 0);
    assert_eq!(rows(&wallet).await, (0, 0, 0, 0));
    sqlx::query("ALTER TABLE relay_console_usage DROP CONSTRAINT fail_meter")
        .execute(&wallet.3)
        .await
        .unwrap();
    verified
        .save_charge(&wallet, &p, &quote(), &NoLimitReport)
        .await
        .unwrap();
    assert_eq!(proofs().await.unwrap(), 1);
    assert_eq!(rows(&wallet).await, (0, 1, 1, 0));
    assert!(wallet
        .0
        .release(&p.account, &p.request, &p.hold)
        .await
        .is_err());
    cleanup(lease, db, &schema).await;
}

#[tokio::test]
async fn legacy_lookup_cannot_override_a_registered_attempt_after_crash() {
    use crate::billing::scan_holds_once_with_lookup;
    let (lease, wallet, db, schema) = isolated("legacy").await;
    let active = ActiveHolds::default();
    let live = PersistingWallet::fenced(&wallet, active.clone());
    let p = create_hold(&wallet, "uncertain").await;
    let client = upstream("http://127.0.0.1:1234/v1/chat/completions");
    let trace = attempt(&wallet, &p, &client).await;
    accepted(&live, &p, &trace).await.unwrap();
    let now = UnixMillis(i64::MAX.unsigned_abs());
    let mut none = Batch::default();
    none.0.insert(key(&p), Ok(None));
    let mut zero = quote();
    zero.amount = usd(0);
    for source in [
        none,
        batch(&p, "other".to_owned(), zero),
        batch(&p, "other".to_owned(), quote()),
    ] {
        let scan = scan_holds_once_with_lookup(&wallet, &active, &source, now, &NoLimitReport)
            .await
            .unwrap();
        assert_eq!(
            (
                scan.kept_pending,
                scan.released_expired,
                scan.released_zero_usage,
                scan.settled
            ),
            (1, 0, 0, 0)
        );
        assert!(matches!(
            scan.alerts.as_slice(),
            [billing_postgres::ScanAlert::LookupFailed { .. }]
        ));
        assert_eq!(
            wallet.0.held(&p.account, &p.request).await.unwrap(),
            p.amount
        );
        assert_eq!(rows(&wallet).await, (0, 0, 0, 0));
    }
    let bound = batch(&p, trace, quote());
    bound
        .save_charge(&wallet, &p, &quote(), &NoLimitReport)
        .await
        .unwrap();
    drain(&wallet).await;
    assert_eq!(rows(&wallet).await, (0, 1, 1, 1));
    cleanup(lease, db, &schema).await;
}

#[tokio::test]
async fn missing_dispatch_pointer_is_not_proof_of_no_inference() {
    let (lease, wallet, db, schema) = isolated("lost_pointer").await;
    let p = create_hold(&wallet, "unknown").await;
    let client = upstream("http://127.0.0.1:1234/v1/chat/completions");
    let trace = attempt(&wallet, &p, &client).await;
    let removed = sqlx::query("DELETE FROM relay_dispatches WHERE trace::text=$1")
        .bind(trace)
        .execute(&wallet.3)
        .await
        .unwrap();
    assert_eq!(removed.rows_affected(), 1);
    let active = ActiveHolds::default();
    let now = UnixMillis(i64::MAX.unsigned_abs());
    for _ in 0..2 {
        let scan = scan_holds_once(&wallet, &active, now, &NoLimitReport)
            .await
            .unwrap();
        assert_eq!(
            (scan.released_expired, scan.kept_pending, scan.settled),
            (0, 1, 0)
        );
        assert!(matches!(
            scan.alerts.as_slice(),
            [billing_postgres::ScanAlert::LookupFailed { .. }]
        ));
        assert_eq!(
            wallet.0.held(&p.account, &p.request).await.unwrap(),
            p.amount
        );
    }
    cleanup(lease, db, &schema).await;
}

#[tokio::test]
async fn interrupted_admission_releases_only_the_matching_unsent_hold_once() {
    use crate::billing::Probe;
    let (lease, wallet, db, schema) = isolated("interrupted").await;
    let a = AccountId("meter".into());
    let key = KeyId("key".into());
    let request = RequestId("interrupted".into());
    let good = Probe::begin(&wallet.3, &a, &request, &key, usd(200))
        .await
        .unwrap();
    let wrong = Probe::begin(&wallet.3, &a, &request, &key, usd(201))
        .await
        .unwrap();
    good.resolve(&a, &request).await.unwrap();
    let p = create_hold(&wallet, &request.0).await;
    assert!(Probe::begin(&wallet.3, &a, &request, &key, usd(200))
        .await
        .is_err());
    assert!(wrong.resolve(&a, &request).await.is_err());
    let state = async || {
        sqlx::query_scalar::<_, String>("SELECT state FROM holds WHERE request='interrupted'")
            .fetch_one(&wallet.3)
            .await
            .unwrap()
    };
    assert_eq!(state().await, "open");
    good.resolve(&a, &request).await.unwrap();
    assert_eq!(state().await, "released");
    good.resolve(&a, &request).await.unwrap();
    assert_eq!(state().await, "released");
    let balance = wallet.0.balance(&p.account, Currency::Usd).await.unwrap();
    assert_eq!(balance.minor_units, 1000);
    cleanup(lease, db, &schema).await;
}
