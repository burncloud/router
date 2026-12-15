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
