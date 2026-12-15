//! An interrupted release must stay visible and must never become a charge.
use super::{
    assert_ledger, database_url, list_holds, load_admin, pr_scoped_url, release_body, schema_pool,
    secret, seed_admin_hold_accounts, settle_err, usd_wire, Client, FailingBackend, Server,
    TestClock, TestResult,
};
use billing::errors::WalletError;
use billing::ports::Wallet;
use kernel::model::{AccountId, Currency, KeyId, Money, RequestId, UnixMillis};
use relay_admin::{
    ErrorCode, ListHoldsResponse, QuoteWire, SuspendedWire, LIST_HOLDS, RELEASE_HOLD,
};
use relay_server::billing::{scan_holds_once, ActiveHolds, InstanceLock, PersistingWallet};
use relay_server::chat::NoLimitReport;
use relay_server::AdminServices;
use std::sync::{atomic::AtomicU64, Arc};

#[tokio::test]
async fn pending_release_survives_expiry_and_can_only_be_released() -> TestResult {
    let Some(url) = database_url() else {
        return Ok(());
    };
    let (guard, pool) = schema_pool(&url, "pending_release").await?;
    let scoped = pr_scoped_url(&url, guard.schema.as_deref().ok_or("schema")?);
    let lease = InstanceLock::try_acquire(&scoped, InstanceLock::DEFAULT_TTL)
        .await?
        .ok_or("lease")?;
    let start = 1_700_000_000_000;
    let clock = TestClock(Arc::new(AtomicU64::new(start)));
    let fenced = lease.connect_wallet_with_clock(clock).await?;
    let raw = fenced.wallet();
    seed_admin_hold_accounts(&raw).await?;
    let active = ActiveHolds::default();
    let wallet = PersistingWallet::fenced(&fenced, active.clone());
    let account = AccountId("active".into());
    let request = RequestId("release-interrupted".into());
    let key = KeyId("active-key".into());
    let amount = Money {
        currency: Currency::Usd,
        minor_units: 100,
    };
    let hold = wallet
        .hold(&account, &request, &key, None, amount)
        .await
        .map_err(|error| format!("{error:?}"))?;
    sqlx::query("CREATE FUNCTION interrupt_release() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN RAISE EXCEPTION 'release interrupted'; END; $$")
        .execute(&pool).await?;
    sqlx::query("CREATE TRIGGER interrupt_release BEFORE UPDATE OF state ON holds FOR EACH ROW EXECUTE FUNCTION interrupt_release()")
        .execute(&pool).await?;
    assert!(matches!(
        wallet.release(&account, &request, &hold).await,
        Err(WalletError::Storage(_))
    ));
    sqlx::query("DROP TRIGGER interrupt_release ON holds")
        .execute(&pool)
        .await?;
    let expired = UnixMillis(start + 25 * 3_600_000);
    let report = scan_holds_once(&fenced, &active, expired, &NoLimitReport).await?;
    assert_eq!((report.scanned, report.kept_pending), (1, 1));
    assert_eq!((report.released_expired, report.settled), (0, 0));
    assert_eq!(report.alerts, [] as [billing_postgres::ScanAlert; 0]);

    let stub = Arc::new(FailingBackend);
    let services = AdminServices::new(Arc::clone(&stub), stub).with_postgres_wallet(fenced, active);
    let token = secret();
    let server = Server::start(Some(load_admin(&token)?), services).await?;
    let client = Client {
        addr: server.addr,
        auth: format!("Bearer {token}"),
    };
    let body = client.ok(LIST_HOLDS.path, "{}").await?;
    let response: ListHoldsResponse = serde_json::from_str(&body)?;
    let [SuspendedWire::ReleaseUnfinished(item)] = response.holds.as_slice() else {
        return Err("expected exactly one unfinished release".into());
    };
    assert_eq!(item.hold_id, hold.0);
    assert_eq!(item.request_id, request.0);
    assert_eq!(item.account.0, account.0);
    assert_eq!(item.amount, usd_wire(100));
    settle_err(
        &client,
        item,
        QuoteWire::Priced(usd_wire(50)),
        ErrorCode::WrongAction,
    )
    .await?;
    assert_eq!(
        raw.held(&account, &request)
            .await
            .map_err(|error| format!("{error:?}"))?,
        amount
    );
    assert!(raw
        .hold_settlement_context(&account, &request)
        .await?
        .is_none());
    client
        .ok(RELEASE_HOLD.path, &release_body(item.clone())?)
        .await?;
    assert_eq!(list_holds(&client).await?, [] as [relay_admin::HoldWire; 0]);
    assert_eq!(
        raw.balance(&account, Currency::Usd)
            .await
            .map_err(|error| format!("{error:?}"))?
            .minor_units,
        500
    );
    assert_ledger(&pool).await?;
    server.stop().await?;
    lease.release().await;
    guard.cleanup().await
}
