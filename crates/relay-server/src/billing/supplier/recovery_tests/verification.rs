use super::{create_hold, quote, rows, usd, FencedWallet, InstanceLock, NoLimitReport};
use crate::billing::{receipt, supplier::collect_for, ActiveHolds, PersistingWallet};
use axum::{extract::Path, routing::get, Router};
use billing::errors::{BillingRejection, WalletError};
use billing::model::{
    DiscountVersionId, OfficialPriceVersionId, PendingHold, SellingPriceVersion,
    SellingPriceVersionId,
};
use billing_postgres::{PostgresError, ResolvedHoldUsage};
use kernel::model::{AccountId, CreditId, Currency};
use relay_http::{ChannelEndpoint, HttpUpstream, Timeouts, UpstreamKey, UpstreamUrl};
use sha2::{Digest as _, Sha256};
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
async fn stage_charge_uses_exactly_one_delivery_proof() {
    use crate::billing::Binding;
    use channel_registry::capacity::Request;

    with_wallet("delivery", async |wallet| {
        let q = quote();
        for (name, verified) in [("local", false), ("supplier", true)] {
            let p = create_hold(wallet, name).await;
            let trace = dispatch(wallet, &p, "http://127.0.0.1:8080/", true).await;
            sqlx::query("UPDATE relay_dispatches SET capacity_bound=TRUE WHERE trace::text=$1")
                .bind(&trace)
                .execute(&wallet.3)
                .await
                .unwrap();
            let id = Request {
                customer: p.account.0.clone(),
                request: p.request.0.clone(),
                channel: q.basis.channel.clone(),
            };
            let local = if verified {
                "00000000-0000-0000-0000-000000000000"
            } else {
                &trace
            };
            let binding = Binding::test_binding(local, &p.hold.0);
            let key = (p.account, p.request, p.hold);
            let task = receipt::stage_charge(
                &wallet.3,
                &key,
                q.amount,
                &q.basis,
                None,
                verified.then_some(trace.as_str()),
            );
            Box::pin(crate::chat::with_completed_dispatch(id, binding, task))
                .await
                .unwrap();
            let proofs: Vec<(String, i16)> = sqlx::query_as(
                "SELECT trace::text,used FROM relay_capacity_returns WHERE request=$1",
            )
            .bind(name)
            .fetch_all(&wallet.3)
            .await
            .unwrap();
            assert_eq!(proofs, [(trace, 1)]);
        }
    })
    .await;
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
            .confirm_delivery(
                &p.account,
                &p.request,
                &wrong,
                q.amount,
                &q.basis,
                Some([10, 3, 7]),
            )
            .await;
        assert!(matches!(
            refused,
            Err(WalletError::Rejected(BillingRejection::HoldMismatch))
        ));
        assert!(live.pending().is_empty());
        live.confirm_delivery(&p.account, &p.request, &p.hold, q.amount, &q.basis, None)
            .await
            .unwrap();
        let conflict = live
            .confirm_delivery(
                &p.account,
                &p.request,
                &p.hold,
                other.amount,
                &other.basis,
                None,
            )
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

async fn dispatch(wallet: &FencedWallet, p: &PendingHold, url: &str, accepted: bool) -> String {
    let basis = quote().basis;
    sqlx::query_scalar(
        "INSERT INTO relay_dispatches
         (account, request, hold_token, channel, upstream_model, endpoint_hash, quote, lookup_required, accepted)
         VALUES ($1,$2,$3,$4,$5,$6,$7,TRUE,$8) RETURNING trace::text",
    )
    .bind(&p.account.0)
    .bind(&p.request.0)
    .bind(&p.hold.0)
    .bind(&basis.channel.0)
    .bind(&basis.model.0)
    .bind(Sha256::digest(url.as_bytes()).to_vec())
    .bind(receipt::encode(None, &basis).unwrap())
    .bind(accepted)
    .fetch_one(&wallet.3)
    .await
    .unwrap()
}

async fn usage_source(wallet: &FencedWallet, url: &str) -> FencedWallet {
    let basis = quote().basis;
    let prices = crate::pricing::from_pool(wallet.3.clone()).await.unwrap();
    prices
        .store()
        .insert_selling(SellingPriceVersion {
            id: basis.price,
            model: basis.model,
            channel: basis.channel.clone(),
            cost: basis.cost,
            selling: basis.selling,
            effective_at: basis.at,
            official: OfficialPriceVersionId("official".into()),
            discount: DiscountVersionId("discount".into()),
        })
        .await
        .unwrap();
    let endpoint = ChannelEndpoint::new(
        UpstreamUrl::parse(url).unwrap(),
        UpstreamKey::new("local-test").unwrap(),
    )
    .with_usage_lookup()
    .unwrap();
    let client =
        HttpUpstream::from_channels([(basis.channel, endpoint)], Timeouts::DEFAULT).unwrap();
    wallet
        .clone()
        .with_usage_source(client, prices, &NoLimitReport)
        .await
        .unwrap()
}

async fn check_conflicts(wallet: &FencedWallet, url: &str) {
    for (id, other) in ["amount", "price"].into_iter().zip(conflicts()) {
        let p = create_hold(wallet, id).await;
        dispatch(wallet, &p, url, true).await;
        let batch = collect_for(
            wallet,
            &ActiveHolds::default(),
            std::slice::from_ref(&p),
            false,
        )
        .await;
        assert_eq!(batch.verified(&p, None).unwrap(), Some(quote()));
        let unverified = batch.save_charge(wallet, &p, &other, &NoLimitReport).await;
        assert!(matches!(
            unverified,
            Err(WalletError::Storage(PostgresError::UnknownEntry))
        ));
        assert!(wallet
            .0
            .hold_settlement_context(&p.account, &p.request)
            .await
            .unwrap()
            .is_none());
        confirm_other(wallet, &p, &other).await;
        let conflict = batch
            .save_charge(wallet, &p, &quote(), &NoLimitReport)
            .await;
        assert!(matches!(
            conflict,
            Err(WalletError::Storage(PostgresError::UnknownEntry))
        ));
        let retained = wallet
            .0
            .hold_settlement_context(&p.account, &p.request)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(retained.resolved_amount, Some(other.amount));
        assert_eq!(retained.basis, other.basis);
    }
}

#[tokio::test]
async fn handoff_counts_only_durable_receipts_for_the_current_hold() {
    with_wallet("handoff", async |wallet| {
        let active = ActiveHolds::default();
        let live = PersistingWallet::fenced(wallet, active.clone());
        assert_eq!(live.pending_handoff().await.unwrap(), (0, 0));
        let q = quote();
        for (id, counts) in [("one", (0, 1)), ("two", (1, 1))] {
            let p = create_hold(wallet, id).await;
            let k = super::key(&p);
            live.pending().record(&active, &k, q.amount, &q.basis, None);
            assert_eq!(live.pending_handoff().await.unwrap(), counts);
            receipt::stage(&wallet.3, &k, q.amount, &q.basis, None)
                .await
                .unwrap();
        }
        assert_eq!(live.pending_handoff().await.unwrap(), (2, 0));
    })
    .await;
}

#[tokio::test]
async fn expiry_requires_the_same_hold_quote_trace_and_absent_usage() {
    use crate::billing::supplier::{key, Batch, Failure, Observation};
    with_wallet("expiry", async |wallet| {
        let mut p = create_hold(wallet, "ttl").await;
        let trace = dispatch(
            wallet,
            &p,
            "http://127.0.0.1:8091/v1/chat/completions",
            false,
        )
        .await;
        let q = quote();
        let basis = Some(&q.basis);
        let snapshot = |id: &str| {
            Batch(
                [(
                    key(&p),
                    Ok(Some(Observation {
                        trace: id.into(),
                        accepted: false,
                        usage: None,
                    })),
                )]
                .into(),
            )
        };
        let observed = snapshot(&trace);
        observed.expiry(wallet, &p, basis).await.unwrap();
        assert!(matches!(
            observed.expiry(wallet, &p, None).await,
            Err(Failure::Deferred)
        ));
        assert!(matches!(
            snapshot("other").expiry(wallet, &p, basis).await,
            Err(Failure::Changed)
        ));
        let charged = super::batch(&p, trace, q.clone());
        assert!(matches!(
            charged.expiry(wallet, &p, basis).await,
            Err(Failure::Changed)
        ));
        let absent = Batch([(key(&p), Ok(None))].into());
        assert!(matches!(
            absent.expiry(wallet, &p, basis).await,
            Err(Failure::Changed)
        ));
        sqlx::query("UPDATE relay_dispatches SET lookup_required=FALSE")
            .execute(&wallet.3)
            .await
            .unwrap();
        absent.expiry(wallet, &p, basis).await.unwrap();
        p.hold.0.push('x');
        let other = Batch([(key(&p), Ok(None))].into());
        assert!(matches!(
            other.expiry(wallet, &p, basis).await,
            Err(Failure::Deferred)
        ));
    })
    .await;
}

fn supplier_response(trace: &str, failed: bool) -> String {
    let (outcome, [input, cached, output]) = if failed {
        ("failed", [0, 0, 0])
    } else {
        ("usage", [10, 3, 7])
    };
    serde_json::json!({
        "trace": trace,
        "channel": "test",
        "model": "gpt",
        "outcome": outcome,
        "input_tokens": input,
        "cached_input_tokens": cached,
        "output_tokens": output
    })
    .to_string()
}

#[tokio::test]
async fn startup_separates_charges_from_zero_and_rechecks_each_supplier_field() {
    with_wallet("startup", async |wallet| {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!(
            "http://{}/v1/chat/completions",
            listener.local_addr().unwrap()
        );
        let paid = create_hold(wallet, "paid").await;
        dispatch(wallet, &paid, &url, true).await;
        let free = create_hold(wallet, "free").await;
        let failed = dispatch(wallet, &free, &url, false).await;
        let app = Router::new().route(
            "/v1/burncloud/usage/{trace}",
            get(move |Path(trace): Path<String>| {
                std::future::ready(supplier_response(&trace, trace == failed))
            }),
        );
        let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        let source = usage_source(wallet, &url).await;
        let charged = source
            .0
            .hold_settlement_context(&paid.account, &paid.request)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(charged.resolved_amount, Some(usd(93)));
        assert_eq!(charged.basis, quote().basis);
        assert_eq!(
            source
                .pending_release(&paid.account, &paid.request)
                .await
                .unwrap(),
            None
        );
        assert_eq!(
            source
                .pending_release(&free.account, &free.request)
                .await
                .unwrap(),
            Some((free.hold, true))
        );
        assert!(source
            .0
            .hold_settlement_context(&free.account, &free.request)
            .await
            .unwrap()
            .is_none());
        assert_eq!(rows(&source).await, (0, 1, 1, 0));
        check_conflicts(&source, &url).await;
        server.abort();
    })
    .await;
}

#[tokio::test]
async fn orphan_lookup_skips_active_requests_and_requires_final_matching_usage() {
    use crate::billing::completion::orphan::collect;
    use billing::ports::Wallet;

    with_wallet("orphan", async |wallet| {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}/v1/chat/completions",listener.local_addr().unwrap());
        let source = usage_source(wallet,&url).await;
        let active = ActiveHolds::default();
        let mut traces = Vec::new();
        for name in ["billed", "failed", "moved", "accepted", "unknown"] {
            let p=create_hold(wallet,name).await;
            let trace=dispatch(wallet,&p,&url,name=="accepted").await;
            sqlx::query("INSERT INTO relay_capacity_lookups
                (trace,account,request,hold_token,channel,upstream_model,endpoint_hash)
                SELECT trace,account,request,hold_token,channel,upstream_model,
                 CASE WHEN request='moved' THEN 'different'::bytea ELSE endpoint_hash END
                 FROM relay_dispatches WHERE trace=$1::text::uuid")
                .bind(&trace).execute(&wallet.3).await.unwrap();
            wallet.0.release(&p.account,&p.request,&p.hold).await.unwrap();
            if name=="billed" { active.insert(p.account,p.request); }
            traces.push(trace);
        }
        let app=Router::new().route("/v1/burncloud/usage/{trace}",get(move |Path(trace):Path<String>| {
            let mut body=supplier_response(&trace, trace==traces[1] || trace==traces[3]);
            if trace==traces[4] {body.clear();}
            std::future::ready(body)
        }));
        let server=tokio::spawn(async move {axum::serve(listener,app).await.unwrap()});
        let returns=async || sqlx::query_scalar::<_, String>("SELECT request FROM relay_capacity_returns ORDER BY request")
            .fetch_all(&wallet.3).await.unwrap();
        collect(&source,&active,false).await.unwrap();
        assert_eq!(returns().await,["failed"]);
        collect(&source,&ActiveHolds::default(),false).await.unwrap();
        assert_eq!(returns().await,["billed","failed"]);
        let checked:Vec<String>=sqlx::query_scalar("SELECT request FROM relay_capacity_lookups WHERE last_check IS NOT NULL ORDER BY request")
            .fetch_all(&wallet.3).await.unwrap();
        assert_eq!(checked,["accepted","moved","unknown"]);
        server.abort();
    }).await;
}

#[tokio::test]
async fn mismatched_claim_never_consumes_the_original_return_proof() {
    use crate::billing::Binding;
    use channel_registry::capacity::{Error, Request};

    with_wallet("proof", async |wallet| {
        let p = create_hold(wallet, "bound").await;
        let trace = dispatch(
            wallet,
            &p,
            "http://127.0.0.1:8080/v1/chat/completions",
            false,
        )
        .await;
        sqlx::query("UPDATE relay_dispatches SET capacity_bound=TRUE")
            .execute(&wallet.3)
            .await
            .unwrap();
        let binding = Binding {
            trace,
            hold: p.hold.0,
            pool: wallet.3.clone(),
        };
        let wrong = Request {
            channel: quote().basis.channel,
            customer: p.account.0,
            request: "unrelated".into(),
        };
        assert!(matches!(
            binding.finish(&wrong, 1).await,
            Err(Error::Conflict)
        ));
        let proof: (String, i16) =
            sqlx::query_as("SELECT request,used FROM relay_capacity_returns")
                .fetch_one(&wallet.3)
                .await
                .unwrap();
        assert_eq!(proof, (p.request.0, 1));
    })
    .await;
}
