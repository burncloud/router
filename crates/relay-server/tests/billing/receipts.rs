//! Restore the original pricing policy and retain receipts on a partial mismatch.
use crate::fixtures;

use super::{
    assert_ledger, database_url, hold_state, ids, lease_test_url, ok, schema_pool, test_basis, usd,
};
use billing::errors::WalletError;
use billing::ports::Wallet;
use billing_postgres::PostgresError;
use kernel::model::{Currency, CustomerType};
use relay_server::billing::{ActiveHolds, BillingError, InstanceLock, PersistingWallet};

#[derive(Clone, Copy)]
enum Existing {
    Missing,
    OtherAmount,
    OtherBasis,
}

async fn restore(url: &str, customer: CustomerType, existing: Existing) {
    let (schema, pool) = schema_pool(url).await;
    let scoped = lease_test_url(url, &schema);
    let ttl = InstanceLock::DEFAULT_TTL;
    let lease = ok(InstanceLock::try_acquire(&scoped, ttl).await).expect("lease");
    let fenced = ok(lease.connect_wallet().await);
    let raw = fenced.wallet();
    let wallet = PersistingWallet::fenced(&fenced, ActiveHolds::default());
    let (account, key, request) = ids("recover-basis");
    let mut basis = test_basis();
    basis.customer = customer;
    let charge = usd(23);
    ok(raw.open_account(&account, Currency::Usd).await);
    ok(raw
        .credit(&account, &fixtures::credit("fund"), usd(200))
        .await);
    let hold = ok(wallet.hold(&account, &request, &key, None, usd(40)).await);
    let sql = |q| sqlx::query(q).execute(&pool);
    ok(sql("CREATE FUNCTION refuse_basis() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN RAISE EXCEPTION 'context write failed'; END; $$").await);
    ok(sql("CREATE TRIGGER refuse_basis BEFORE INSERT ON hold_settlement_contexts FOR EACH ROW EXECUTE FUNCTION refuse_basis()").await);
    let result = wallet
        .settle(&account, &request, &hold, charge, &basis)
        .await;
    assert!(matches!(result, Err(WalletError::Storage(_))));
    assert!(ok(raw.hold_settlement_context(&account, &request).await).is_none());
    ok(sql("DROP TRIGGER refuse_basis ON hold_settlement_contexts").await);
    let receipts = || {
        sqlx::query_scalar::<_, String>("SELECT payload FROM relay_pending_charges")
            .fetch_all(&pool)
    };
    let staged = ok(receipts().await);
    assert_eq!(staged.len(), 1);
    if !matches!(existing, Existing::Missing) {
        let mut recorded = basis.clone();
        let amount = if matches!(existing, Existing::OtherAmount) {
            usd(24)
        } else {
            recorded.selling.input = usd(3);
            charge
        };
        let saved = ok(raw
            .record_hold_settlement(&account, &request, &hold, amount, &recorded)
            .await);
        assert_eq!(saved.resolved_amount, Some(amount));
        assert_eq!(saved.basis, recorded);
    }
    drop(wallet);
    lease.release().await;
    let successor = ok(InstanceLock::try_acquire(&scoped, ttl).await).expect("successor");
    let restored = successor.connect_wallet().await;
    match existing {
        Existing::Missing => {
            let wallet = ok(restored).wallet();
            let context =
                ok(wallet.hold_settlement_context(&account, &request).await).expect("charge");
            assert_eq!(context.resolved_amount, Some(charge));
            assert_eq!(context.basis, basis);
            assert_eq!(ok(receipts().await), Vec::<String>::new());
        }
        Existing::OtherAmount | Existing::OtherBasis => {
            assert!(matches!(
                restored,
                Err(BillingError::Migrate(PostgresError::UnknownEntry))
            ));
            assert_eq!(ok(receipts().await), staged);
        }
    }
    assert_eq!(hold_state(&pool, &account, &request).await, "open");
    assert_ledger(&pool).await;
    successor.release().await;
    schema.cleanup().await;
}

#[tokio::test]
async fn restart_preserves_cheapest_and_stable_receipts() {
    let Some(url) = database_url() else { return };
    for customer in [CustomerType::Cheapest, CustomerType::Stable] {
        restore(&url, customer, Existing::Missing).await;
    }
}

#[tokio::test]
async fn restart_keeps_receipt_if_only_amount_or_only_basis_conflicts() {
    let Some(url) = database_url() else { return };
    for conflict in [Existing::OtherAmount, Existing::OtherBasis] {
        restore(&url, CustomerType::Stable, conflict).await;
    }
}
