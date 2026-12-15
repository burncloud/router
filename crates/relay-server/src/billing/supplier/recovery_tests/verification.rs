use super::{create_hold, quote, usd, FencedWallet, InstanceLock};
use crate::billing::{receipt, ActiveHolds, PersistingWallet};
use billing::errors::{BillingRejection, WalletError};
use billing::model::{PendingHold, SellingPriceVersionId};
use billing_postgres::{PostgresError, ResolvedHoldUsage};
use kernel::model::{AccountId, CreditId, Currency};
use sqlx::{Connection, PgConnection};

async fn with_wallet(case: &str, check: impl std::ops::AsyncFnOnce(&FencedWallet)) {
    let url = std::env::var("DATABASE_URL").expect("receipt verification requires PostgreSQL");
    let schema = format!("verify_{case}_{}", std::process::id());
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
    check(&wallet).await;
    lease.release().await;
    sqlx::query(sqlx::AssertSqlSafe(format!("DROP SCHEMA {schema} CASCADE")))
        .execute(&mut db)
        .await
        .unwrap();
}

#[tokio::test]
async fn recover_context_transfers_only_the_matching_hold_receipt() {
    with_wallet("transfer", async |wallet| {
        let p = create_hold(wallet, "transfer").await;
        let q = quote();
        let stale = format!("{}x", p.hold.0);
        sqlx::query(
            "INSERT INTO relay_pending_charges(account,request,hold_token,payload)
             VALUES ($1,$2,$3,$4)",
        )
        .bind(&p.account.0)
        .bind(&p.request.0)
        .bind(&stale)
        .bind(receipt::encode(Some(q.amount), &q.basis).unwrap())
        .execute(&wallet.3)
        .await
        .unwrap();

        let recover = async || {
            wallet
                .recover_context(&p.account, &p.request, &p.hold)
                .await
        };
        assert!(matches!(recover().await, Err(PostgresError::UnknownEntry)));
        assert!(wallet
            .0
            .hold_settlement_context(&p.account, &p.request)
            .await
            .unwrap()
            .is_none());

        let repaired = sqlx::query(
            "UPDATE relay_pending_charges SET hold_token=$1
             WHERE account=$2 AND request=$3 AND hold_token=$4",
        )
        .bind(&p.hold.0)
        .bind(&p.account.0)
        .bind(&p.request.0)
        .bind(&stale)
        .execute(&wallet.3)
        .await
        .unwrap();
        assert_eq!(repaired.rows_affected(), 1);

        for _ in 0..2 {
            let saved = recover().await.unwrap().unwrap();
            assert_eq!(saved.resolved_amount, Some(q.amount));
            assert_eq!(saved.basis, q.basis);
            let pending: bool =
                sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM relay_pending_charges)")
                    .fetch_one(&wallet.3)
                    .await
                    .unwrap();
            assert!(!pending);
        }
    })
    .await;
}

fn conflicts() -> [ResolvedHoldUsage; 2] {
    let mut price = quote();
    price.basis.price = SellingPriceVersionId("other".into());
    [
        ResolvedHoldUsage {
            amount: usd(94),
            ..quote()
        },
        price,
    ]
}

async fn confirm_other(wallet: &FencedWallet, p: &PendingHold, other: &ResolvedHoldUsage) {
    let saved = wallet
        .0
        .record_hold_settlement(&p.account, &p.request, &p.hold, other.amount, &other.basis)
        .await
        .unwrap();
    assert_eq!(saved.resolved_amount, Some(other.amount));
    assert_eq!(saved.basis, other.basis);
}

#[tokio::test]
async fn rejected_delivery_and_unmetered_conflicts_never_queue_a_charge() {
    with_wallet("conflict", check_pending_receipts).await;
}

async fn check_pending_receipts(wallet: &FencedWallet) {
    let active = ActiveHolds::default();
    let live = PersistingWallet::fenced(wallet, active.clone());
    let q = quote();
    for (id, other) in ["amount", "price"].into_iter().zip(conflicts()) {
        let p = create_hold(wallet, id).await;
        let mut wrong = p.hold.clone();
        wrong.0.push('x');
        let refused = live
            .confirm_delivery(&p.account, &p.request, &wrong, q.amount, &q.basis)
            .await;
        assert!(matches!(
            refused,
            Err(WalletError::Rejected(BillingRejection::HoldMismatch))
        ));
        assert!(live.pending().is_empty());
        live.confirm_delivery(&p.account, &p.request, &p.hold, q.amount, &q.basis)
            .await
            .unwrap();
        let conflict = live
            .confirm_delivery(&p.account, &p.request, &p.hold, other.amount, &other.basis)
            .await;
        assert!(matches!(
            conflict,
            Err(WalletError::Storage(PostgresError::UnknownEntry))
        ));
        assert!(live.pending().is_empty());
        assert!(!active.contains(&p.account, &p.request));
        confirm_other(wallet, &p, &other).await;
        let recovered = wallet
            .recover_context(&p.account, &p.request, &p.hold)
            .await;
        assert!(matches!(recovered, Err(PostgresError::UnknownEntry)));
        let payload: String = sqlx::query_scalar(
            "SELECT payload FROM relay_pending_charges
                 WHERE account=$1 AND request=$2 AND hold_token=$3",
        )
        .bind(&p.account.0)
        .bind(&p.request.0)
        .bind(&p.hold.0)
        .fetch_one(&wallet.3)
        .await
        .unwrap();
        assert_eq!(
            receipt::decode(&payload).unwrap(),
            (Some(q.amount), q.basis.clone())
        );
    }
}
