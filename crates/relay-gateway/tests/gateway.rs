mod support;

use std::sync::atomic::Ordering;
use std::sync::{Arc, Barrier};
use std::time::Duration;

use billing::errors::BillingRejection;
use billing::model::{KeyCap, SellingPriceVersionId};
use billing::ports::Wallet;
use identity::model::{KeyLimit, LimitPeriod, RequestsPerMinute, SpendLimit};
use kernel::model::{
    AccountId, ChannelId, Currency, CustomerType, KeyId, ModelId, Money, RequestId, UnixMillis,
};
use relay_gateway::{
    has_zero_selling, since, BodyInterrupted, CandidateRoute, ChannelFailed, ChannelFailure, Fault,
    GatewayConfig, GatewayError, MeterFailed, RelayGateway, ReplyBody, Services, Shortfall, Stage,
    UnreadableThreshold, MAX_IDEMPOTENCY_KEY_LEN,
};
use router::model::{ChannelMetrics, ModelAverages};
use router::ports::ByteStream;
use runtime::errors::Rejection;
use runtime::events::{ActualCost, SettlementCapped, UsageUnreadable};
use runtime::model::Reply;
use runtime::ports::Gateway;
use support::{
    block_on, chunk, config, gpt_price, lock, stack, stack_with, Event, Gate, Hold, HoldState,
    PriceError, Rate, Script, Stack, Step, Unsupported, ACCOUNT, BALANCE, KEY, KEY_ID, MAX_OUTPUT,
    NOW,
};

type Outcome = Result<Reply<ReplyBody>, GatewayError<Unsupported, PriceError>>;

const HELD: u64 = 3 * 2 + MAX_OUTPUT * 10;

fn usd(minor_units: u64) -> Money {
    Money {
        currency: Currency::Usd,
        minor_units,
    }
}

fn call(gateway: &RelayGateway<Stack>, idempotency_key: Option<&str>, body: &str) -> Outcome {
    block_on(gateway.handle(KEY, idempotency_key, body.as_bytes()))
}

fn drain(mut body: ReplyBody) -> (Vec<Vec<u8>>, bool) {
    let mut chunks = Vec::new();
    loop {
        assert!(chunks.len() <= 64, "body never ends");
        match block_on(body.next_chunk()) {
            Some(Ok(bytes)) => chunks.push(bytes),
            Some(Err(BodyInterrupted)) => return (chunks, true),
            None => return (chunks, false),
        }
    }
}

fn texts(chunks: &[Vec<u8>]) -> Vec<String> {
    chunks
        .iter()
        .map(|bytes| String::from_utf8_lossy(bytes).into_owned())
        .collect()
}

fn run(gateway: &RelayGateway<Stack>, script: Script) -> (Reply<()>, Vec<String>, bool) {
    gateway.services().upstream.push(script);
    let Ok(reply) = call(gateway, None, "gpt") else {
        panic!("request failed");
    };
    let (chunks, interrupted) = drain(reply.body);
    let head = Reply {
        status: reply.status,
        streaming: reply.streaming,
        body: (),
    };
    gateway.services().threads.join();
    (head, texts(&chunks), interrupted)
}

fn streaming(gateway: &RelayGateway<Stack>) {
    gateway
        .services()
        .adapter
        .streaming
        .store(true, Ordering::SeqCst);
}

fn holds(gateway: &RelayGateway<Stack>) -> Vec<(RequestId, Hold)> {
    gateway.services().wallet.holds()
}

fn one_hold(gateway: &RelayGateway<Stack>, state: HoldState) {
    assert_eq!(
        holds(gateway),
        [(
            RequestId("gen-1".into()),
            Hold {
                amount: usd(HELD),
                state,
            }
        )]
    );
}

fn calls(gateway: &RelayGateway<Stack>) -> (usize, usize) {
    let wallet = &gateway.services().wallet;
    (
        wallet.settle_calls.load(Ordering::SeqCst),
        wallet.release_calls.load(Ordering::SeqCst),
    )
}

fn released_without_charge(gateway: &RelayGateway<Stack>) {
    one_hold(gateway, HoldState::Released);
    assert_eq!(calls(gateway), (0, 1));
    assert_eq!(gateway.services().wallet.available(ACCOUNT), BALANCE);
    assert_eq!(gateway.services().wallet.revenue(), 0);
    gateway.services().wallet.check_books();
}

fn settled(gateway: &RelayGateway<Stack>, amount: u64) {
    one_hold(gateway, HoldState::Settled(amount));
    assert_eq!(calls(gateway), (1, 0));
    assert_eq!(
        gateway.services().wallet.available(ACCOUNT),
        BALANCE - amount
    );
    assert_eq!(gateway.services().wallet.revenue(), amount);
    gateway.services().wallet.check_books();
}

fn principal_fields() -> (RequestId, AccountId, KeyId) {
    (
        RequestId("gen-1".into()),
        AccountId(ACCOUNT.into()),
        KeyId(KEY_ID.into()),
    )
}

#[test]
fn debug_hides_services() {
    assert_eq!(format!("{:?}", stack()), "RelayGateway { .. }");
}

#[test]
fn success_holds_the_limit_and_settles_actual_usage() {
    let gateway = stack();
    streaming(&gateway);
    let (reply, chunks, interrupted) = run(
        &gateway,
        Script::Reply(200, vec![chunk("a"), chunk("usage:5,1,20"), chunk("done")]),
    );
    assert_eq!((reply.status, reply.streaming), (200, true));
    assert_eq!(chunks, ["a", "usage:5,1,20", "done"]);
    assert!(!interrupted);
    settled(&gateway, gpt_price(5, 1, 20));
    let services = gateway.services();
    assert_eq!(
        *lock(&services.upstream.bodies),
        [(b"up:gpt".to_vec(), true)]
    );
    assert_eq!(services.report.events(), []);
    assert_eq!(*lock(&services.wallet.caps), [None]);
    assert_eq!(*lock(&services.limiter.calls), []);
    assert_eq!(services.prices.loads.load(Ordering::SeqCst), 1);
    assert_eq!(services.threads.sleeps(), []);
}

fn rejected(
    gateway: &RelayGateway<Stack>,
    key: &str,
    idempotency: Option<&str>,
    body: &str,
) -> GatewayError<Unsupported, PriceError> {
    let services = gateway.services();
    let before = (
        services.upstream.calls(),
        holds(gateway),
        services.wallet.available(ACCOUNT),
        calls(gateway),
    );
    services.upstream.push(Script::Reply(
        200,
        vec![chunk("usage:1,0,1"), chunk("done")],
    ));
    let outcome = block_on(gateway.handle(key, idempotency, body.as_bytes()));
    let Err(error) = outcome else {
        panic!("request was accepted");
    };
    services.threads.join();
    lock(&services.upstream.scripts).clear();
    let after = (
        services.upstream.calls(),
        holds(gateway),
        services.wallet.available(ACCOUNT),
        calls(gateway),
    );
    assert_eq!(after, before);
    error
}

fn limited(spend: Option<SpendLimit>, per_minute: Option<u32>) -> RelayGateway<Stack> {
    stack_with(
        Some(KeyLimit {
            spend,
            requests_per_minute: per_minute.map(RequestsPerMinute),
        }),
        config(3),
    )
}

#[test]
fn rejections_never_reach_upstream_or_hold() {
    let gateway = stack();
    assert_eq!(
        rejected(&gateway, "sk-other", None, "gpt"),
        GatewayError::Rejected(Rejection::Unauthenticated)
    );
    assert_eq!(
        rejected(&stack_with(None, config(3)), KEY, None, "gpt"),
        GatewayError::Rejected(Rejection::UnknownKey)
    );
    assert_eq!(
        rejected(&gateway, KEY, None, "nope"),
        GatewayError::Price(PriceError::UnknownModel)
    );
    assert_eq!(
        rejected(&gateway, KEY, None, "reject"),
        GatewayError::Prepare(Unsupported)
    );
    assert_eq!(
        rejected(&gateway, KEY, None, "huge"),
        GatewayError::Rejected(Rejection::InsufficientBalance)
    );
    assert_eq!(
        rejected(&gateway, KEY, None, "free"),
        GatewayError::ZeroPrice
    );
    assert_eq!(
        rejected(&gateway, KEY, None, "yuan"),
        GatewayError::UnsupportedCurrency
    );
    assert_eq!(gateway.services().keys.calls.load(Ordering::SeqCst), 6);
}

#[test]
fn throttled_keys_are_rejected() {
    let gateway = limited(None, Some(5));
    gateway
        .services()
        .limiter
        .throttle
        .store(true, Ordering::SeqCst);
    assert_eq!(
        rejected(&gateway, KEY, None, "gpt"),
        GatewayError::Rejected(Rejection::RateLimited)
    );
    assert_eq!(
        *lock(&gateway.services().limiter.calls),
        [(KeyId(KEY_ID.into()), RequestsPerMinute(5), UnixMillis(NOW))]
    );
}

#[test]
fn admitted_keys_pass_the_limiter() {
    let gateway = limited(None, Some(5));
    run(
        &gateway,
        Script::Reply(200, vec![chunk("usage:1,0,1"), chunk("done")]),
    );
    assert_eq!(
        gateway
            .services()
            .limiter
            .calls
            .lock()
            .map(|calls| calls.len())
            .ok(),
        Some(1)
    );
    settled(&gateway, gpt_price(1, 0, 1));
}

#[test]
fn spend_limits_become_key_caps() {
    let gateway = limited(
        Some(SpendLimit {
            amount: usd(HELD - 1),
            period: LimitPeriod::Daily,
        }),
        None,
    );
    assert_eq!(
        rejected(&gateway, KEY, None, "gpt"),
        GatewayError::Rejected(Rejection::LimitExceeded)
    );
    assert_eq!(
        *lock(&gateway.services().wallet.caps),
        [Some(KeyCap {
            since: since(LimitPeriod::Daily, UnixMillis(NOW)),
            limit: usd(HELD - 1),
        })]
    );
    let gateway = limited(
        Some(SpendLimit {
            amount: Money {
                currency: Currency::Cny,
                minor_units: u64::MAX,
            },
            period: LimitPeriod::Lifetime,
        }),
        None,
    );
    assert_eq!(
        rejected(&gateway, KEY, None, "gpt"),
        GatewayError::Rejected(Rejection::CurrencyMismatch)
    );
    let gateway = limited(
        Some(SpendLimit {
            amount: usd(HELD),
            period: LimitPeriod::Monthly,
        }),
        None,
    );
    run(
        &gateway,
        Script::Reply(200, vec![chunk("usage:1,0,1"), chunk("done")]),
    );
    settled(&gateway, gpt_price(1, 0, 1));
}

#[test]
fn storage_failures_before_upstream_are_errors() {
    let gateway = stack();
    gateway.services().keys.broken.store(true, Ordering::SeqCst);
    assert_eq!(rejected(&gateway, KEY, None, "gpt"), GatewayError::Identity);
    let gateway = stack();
    gateway
        .services()
        .prices
        .broken
        .store(true, Ordering::SeqCst);
    assert_eq!(
        rejected(&gateway, KEY, None, "gpt"),
        GatewayError::PricesUnavailable
    );
}

fn client_storage(gateway: &RelayGateway<Stack>) -> Vec<Fault> {
    gateway.services().upstream.push(Script::Reply(
        200,
        vec![chunk("usage:1,0,1"), chunk("done")],
    ));
    let Err(error) = call(gateway, None, "gpt") else {
        panic!("request was accepted");
    };
    gateway.services().threads.join();
    lock(&gateway.services().upstream.scripts).clear();
    assert_eq!(error, GatewayError::Storage);
    assert_eq!(gateway.services().upstream.calls(), 0);
    let mut faults = Vec::new();
    for event in gateway.services().report.events() {
        match event {
            Event::Fault(fault) => faults.push(fault),
            Event::Unreadable(_)
            | Event::Ratio(_)
            | Event::Capped(..)
            | Event::MeterFailed(_)
            | Event::ChannelFailed(_) => {
                panic!("unexpected report");
            }
        }
    }
    faults
}

fn hold_storage_fault() -> Fault {
    Fault {
        stage: Stage::Hold,
        request: None,
        account: Some(AccountId(ACCOUNT.into())),
        attempts: 1,
        detail: "Storage(StoreDown)".to_owned(),
    }
}

#[test]
fn hold_lost_ack_stays_open_without_release() {
    let gateway = stack();
    gateway
        .services()
        .wallet
        .hold_lost_acks
        .store(1, Ordering::SeqCst);
    assert_eq!(client_storage(&gateway), [hold_storage_fault()]);
    one_hold(&gateway, HoldState::Open);
    assert_eq!(calls(&gateway), (0, 0));
    assert_eq!(gateway.services().wallet.available(ACCOUNT), BALANCE - HELD);
    assert_eq!(gateway.services().wallet.revenue(), 0);
    assert_eq!(gateway.services().threads.sleeps(), []);
    gateway.services().wallet.check_books();
}

#[test]
fn hold_storage_then_missing_hold_is_not_a_release_fault() {
    let gateway = stack();
    gateway
        .services()
        .wallet
        .hold_fault
        .store(true, Ordering::SeqCst);
    assert_eq!(client_storage(&gateway), [hold_storage_fault()]);
    assert_eq!(holds(&gateway), []);
    assert_eq!(calls(&gateway), (0, 0));
    assert_eq!(gateway.services().wallet.available(ACCOUNT), BALANCE);
    assert_eq!(gateway.services().wallet.revenue(), 0);
    assert_eq!(
        block_on(
            gateway
                .services()
                .wallet
                .open_holds_created_before(UnixMillis(u64::MAX))
        ),
        Ok(Vec::new())
    );
    gateway.services().wallet.check_books();
}

#[test]
fn hold_storage_then_already_released_is_not_a_release_fault() {
    let gateway = stack();
    gateway
        .services()
        .wallet
        .hold_fault
        .store(true, Ordering::SeqCst);
    *lock(&gateway.services().wallet.release_rejection) = Some(BillingRejection::AlreadyReleased);
    assert_eq!(client_storage(&gateway), [hold_storage_fault()]);
    assert_eq!(holds(&gateway), []);
    assert_eq!(calls(&gateway), (0, 0));
    assert_eq!(gateway.services().threads.sleeps(), []);
    gateway.services().wallet.check_books();
}

#[test]
fn hold_storage_does_not_release_on_a_staged_rejection() {
    let gateway = stack();
    gateway
        .services()
        .wallet
        .hold_fault
        .store(true, Ordering::SeqCst);
    *lock(&gateway.services().wallet.release_rejection) = Some(BillingRejection::AlreadySettled);
    assert_eq!(client_storage(&gateway), [hold_storage_fault()]);
    assert_eq!(calls(&gateway), (0, 0));
    assert_eq!(gateway.services().threads.sleeps(), []);
    gateway.services().wallet.check_books();
}

#[test]
fn hold_lost_ack_does_not_retry_release() {
    let gateway = stack();
    gateway
        .services()
        .wallet
        .hold_lost_acks
        .store(1, Ordering::SeqCst);
    gateway
        .services()
        .wallet
        .release_faults
        .store(2, Ordering::SeqCst);
    assert_eq!(client_storage(&gateway), [hold_storage_fault()]);
    one_hold(&gateway, HoldState::Open);
    assert_eq!(calls(&gateway), (0, 0));
    assert_eq!(gateway.services().threads.sleeps(), []);
    assert_eq!(gateway.services().wallet.revenue(), 0);
    gateway.services().wallet.check_books();
}

#[test]
fn hold_lost_ack_stays_open_when_release_would_fail() {
    let gateway = stack();
    gateway
        .services()
        .wallet
        .hold_lost_acks
        .store(1, Ordering::SeqCst);
    gateway
        .services()
        .wallet
        .release_faults
        .store(5, Ordering::SeqCst);
    assert_eq!(client_storage(&gateway), [hold_storage_fault()]);
    one_hold(&gateway, HoldState::Open);
    assert_eq!(calls(&gateway), (0, 0));
    assert_eq!(gateway.services().threads.sleeps().len(), 0);
    assert_eq!(gateway.services().wallet.available(ACCOUNT), BALANCE - HELD);
    assert_eq!(gateway.services().wallet.revenue(), 0);
    gateway.services().wallet.check_books();
}

#[test]
fn hold_storage_does_not_count_as_decided() {
    let Ok(threshold) = UnreadableThreshold::new(1, 1, 1) else {
        panic!("threshold");
    };
    let gateway = stack_with(
        Some(KeyLimit {
            spend: None,
            requests_per_minute: None,
        }),
        GatewayConfig {
            unreadable_threshold: threshold,
            ..config(3)
        },
    );
    gateway
        .services()
        .wallet
        .hold_fault
        .store(true, Ordering::SeqCst);
    assert_eq!(client_storage(&gateway), [hold_storage_fault()]);
    gateway
        .services()
        .wallet
        .hold_fault
        .store(false, Ordering::SeqCst);
    run(&gateway, Script::Reply(200, vec![chunk("done")]));
    let ratios: Vec<_> = gateway
        .services()
        .report
        .events()
        .into_iter()
        .filter_map(|event| match event {
            Event::Ratio(event) => Some((event.decided, event.unreadable)),
            Event::Fault(_)
            | Event::Unreadable(_)
            | Event::Capped(..)
            | Event::MeterFailed(_)
            | Event::ChannelFailed(_) => None,
        })
        .collect();
    assert_eq!(ratios, [(1, 1)]);
}

#[test]
fn idempotency_keys_are_checked_and_used() {
    let gateway = stack();
    for bad in ["", "has space", "tab\t", "中文"] {
        assert_eq!(
            rejected(&gateway, KEY, Some(bad), "gpt"),
            GatewayError::InvalidIdempotencyKey
        );
    }
    let long = "k".repeat(MAX_IDEMPOTENCY_KEY_LEN + 1);
    assert_eq!(
        rejected(&gateway, KEY, Some(&long), "gpt"),
        GatewayError::InvalidIdempotencyKey
    );
    let longest = "k".repeat(MAX_IDEMPOTENCY_KEY_LEN);
    gateway.services().upstream.push(Script::Reply(
        200,
        vec![chunk("usage:1,0,1"), chunk("done")],
    ));
    let Ok(reply) = call(&gateway, Some(&longest), "gpt") else {
        panic!("longest key was rejected");
    };
    drain(reply.body);
    gateway.services().threads.join();
    assert_eq!(holds(&gateway)[0].0, RequestId(longest.clone()));
    assert_eq!(
        rejected(&gateway, KEY, Some(&longest), "gpt"),
        GatewayError::Rejected(Rejection::DuplicateRequest)
    );
}

#[test]
fn failure_before_headers_releases() {
    let gateway = stack();
    gateway.services().upstream.push(Script::Fail);
    assert!(matches!(
        call(&gateway, None, "gpt"),
        Err(GatewayError::Upstream)
    ));
    gateway.services().threads.join();
    released_without_charge(&gateway);
    let Some(Event::Fault(fault)) = gateway.services().report.events().pop() else {
        panic!("no fault recorded");
    };
    assert_eq!(fault.stage, Stage::Upstream);
    assert_eq!(fault.request, Some(RequestId("gen-1".into())));
}

#[test]
fn broken_stream_without_usage_releases() {
    let gateway = stack();
    streaming(&gateway);
    let (_, chunks, interrupted) = run(&gateway, Script::Reply(200, vec![chunk("a"), Step::Break]));
    assert_eq!(chunks, ["a"]);
    assert!(interrupted);
    released_without_charge(&gateway);
    assert_eq!(gateway.services().report.events(), []);
}

#[test]
fn eof_without_done_or_usage_releases() {
    let gateway = stack();
    streaming(&gateway);
    let (_, chunks, interrupted) = run(&gateway, Script::Reply(200, vec![chunk("a")]));
    assert_eq!(chunks, ["a"]);
    assert!(!interrupted);
    released_without_charge(&gateway);
    assert_eq!(gateway.services().report.events(), []);
}

fn released_after_meter_failure(gateway: &RelayGateway<Stack>) {
    released_without_charge(gateway);
    let (request, account, key) = principal_fields();
    assert_eq!(
        gateway.services().report.events(),
        [Event::MeterFailed(MeterFailed {
            request,
            account,
            key,
            held: usd(HELD),
            at: UnixMillis(NOW),
        })]
    );
}

#[test]
fn meter_failure_then_broken_stream_releases_and_reports() {
    let gateway = stack();
    streaming(&gateway);
    let (_, chunks, interrupted) = run(
        &gateway,
        Script::Reply(200, vec![chunk("a"), chunk("garbled"), Step::Break]),
    );
    assert_eq!(chunks, ["a", "garbled"]);
    assert!(interrupted);
    released_after_meter_failure(&gateway);
}

#[test]
fn meter_failure_then_eof_without_done_releases_and_reports() {
    let gateway = stack();
    streaming(&gateway);
    let (_, chunks, interrupted) = run(
        &gateway,
        Script::Reply(200, vec![chunk("a"), chunk("garbled")]),
    );
    assert_eq!(chunks, ["a", "garbled"]);
    assert!(!interrupted);
    released_after_meter_failure(&gateway);
}

#[test]
fn duplicate_usage_then_broken_stream_releases_and_reports() {
    let gateway = stack();
    streaming(&gateway);
    let script = vec![chunk("usage:5,1,20"), chunk("usage:5,1,20"), Step::Break];
    let (_, chunks, interrupted) = run(&gateway, Script::Reply(200, script));
    assert_eq!(chunks, ["usage:5,1,20", "usage:5,1,20"]);
    assert!(interrupted);
    released_after_meter_failure(&gateway);
}

#[test]
fn usage_without_done_still_settles() {
    let gateway = stack();
    streaming(&gateway);
    let (_, _, interrupted) = run(
        &gateway,
        Script::Reply(200, vec![chunk("usage:5,1,20"), Step::Break]),
    );
    assert!(interrupted);
    settled(&gateway, gpt_price(5, 1, 20));
    let gateway = stack();
    run(&gateway, Script::Reply(200, vec![chunk("usage:5,1,20")]));
    settled(&gateway, gpt_price(5, 1, 20));
}

fn unreadable(gateway: &RelayGateway<Stack>) {
    one_hold(gateway, HoldState::Open);
    assert_eq!(calls(gateway), (0, 0));
    assert_eq!(gateway.services().wallet.available(ACCOUNT), BALANCE - HELD);
    assert_eq!(gateway.services().wallet.revenue(), 0);
    gateway.services().wallet.check_books();
    let (request, account, key) = principal_fields();
    assert_eq!(
        gateway.services().report.events(),
        [Event::Unreadable(UsageUnreadable {
            request,
            account,
            key,
            held: usd(HELD),
            at: UnixMillis(NOW),
        })]
    );
}

#[test]
fn normal_end_without_usage_stays_pending() {
    let gateway = stack();
    streaming(&gateway);
    let (reply, chunks, _) = run(
        &gateway,
        Script::Reply(200, vec![chunk("a"), chunk("done")]),
    );
    assert!(reply.streaming);
    assert_eq!(chunks, ["a", "done"]);
    unreadable(&gateway);
    let gateway = stack();
    let (reply, chunks, _) = run(&gateway, Script::Reply(200, vec![chunk("done")]));
    assert!(!reply.streaming);
    assert_eq!(chunks, ["done"]);
    assert_eq!(
        *lock(&gateway.services().upstream.bodies),
        [(b"up:gpt".to_vec(), false)]
    );
    unreadable(&gateway);
}

#[test]
fn pending_hold_is_listed_with_the_hold_id() {
    let gateway = stack();
    run(&gateway, Script::Reply(200, vec![chunk("done")]));
    unreadable(&gateway);
    let wallet = &gateway.services().wallet;
    assert_eq!(
        block_on(wallet.open_holds_created_before(UnixMillis(NOW))),
        Ok(Vec::new())
    );
    let Ok(listed) = block_on(wallet.open_holds_created_before(UnixMillis(NOW + 1))) else {
        panic!("pending hold was not listed");
    };
    assert_eq!(listed.len(), 1);
    let Some(pending) = listed.first() else {
        panic!("pending hold was not listed");
    };
    let (request, account, key) = principal_fields();
    assert_eq!(pending.request, request);
    assert_eq!(pending.account, account);
    assert_eq!(pending.key, key);
    assert_eq!(pending.amount, usd(HELD));
    assert_eq!(pending.created_at, UnixMillis(NOW));
    assert_eq!(
        block_on(wallet.settle(
            &pending.account,
            &pending.request,
            &pending.hold,
            pending.amount,
            &support::sample_basis(),
        )),
        Ok(())
    );
    settled(&gateway, HELD);
}

#[test]
fn settle_passes_pricing_basis_from_snapshot_version() {
    let gateway = stack();
    gateway.services().upstream.push(Script::Reply(
        200,
        vec![chunk("usage:3,1,2"), chunk("done")],
    ));
    let reply = call(&gateway, Some("req-basis"), "gpt").unwrap();
    let _body = drain(reply.body);
    gateway.services().threads.join();
    let bases = gateway.services().wallet.settled_bases();
    assert_eq!(bases.len(), 3);
    let expected = support::sample_basis();
    for basis in bases {
        assert_eq!(basis, expected);
    }
}

#[test]
fn gateway_rewrites_model_before_calling_upstream_and_releases_on_error() {
    let gateway = stack();
    *lock(&gateway.services().adapter.rewrite_prefix) = Some(String::from("vendor/"));
    gateway.services().upstream.push(Script::Reply(
        200,
        vec![chunk("usage:3,1,2"), chunk("done")],
    ));
    let reply = call(&gateway, Some("req-rewrite-ok"), "gpt").unwrap();
    let _body = drain(reply.body);
    gateway.services().threads.join();
    assert_eq!(
        lock(&gateway.services().upstream.bodies).as_slice(),
        &[(b"up:vendor/gpt".to_vec(), false)]
    );

    let failing = stack_with(
        Some(KeyLimit {
            spend: None,
            requests_per_minute: None,
        }),
        GatewayConfig {
            unreadable_threshold: UnreadableThreshold::new(1, 1, 1).unwrap(),
            ..config(3)
        },
    );
    failing
        .services()
        .adapter
        .rewrite_fail
        .store(true, Ordering::SeqCst);
    let err = call(&failing, Some("req-rewrite-err"), "gpt").unwrap_err();
    failing.services().threads.join();
    assert_eq!(err, GatewayError::Upstream);
    assert_eq!(failing.services().upstream.calls(), 0);
    assert_eq!(failing.services().wallet.available(ACCOUNT), BALANCE);
    assert!(failing
        .services()
        .report
        .events()
        .iter()
        .any(|event| matches!(
            event,
            Event::Fault(fault) if fault.stage == Stage::Upstream && fault.detail.contains("reason=rewrite_model_failed channel=default model=gpt")
        )));
    failing
        .services()
        .adapter
        .rewrite_fail
        .store(false, Ordering::SeqCst);
    run(&failing, Script::Reply(200, vec![chunk("done")]));
    let ratios: Vec<_> = failing
        .services()
        .report
        .events()
        .into_iter()
        .filter_map(|e| match e {
            Event::Ratio(r) => Some((r.decided, r.unreadable)),
            Event::Fault(_)
            | Event::Unreadable(_)
            | Event::Capped(..)
            | Event::MeterFailed(_)
            | Event::ChannelFailed(_) => None,
        })
        .collect();
    assert_eq!(ratios, [(1, 1)]);
}

fn route(channel: &str, upstream_model: &str) -> CandidateRoute {
    CandidateRoute {
        channel: ChannelId(String::from(channel)),
        upstream_model: ModelId(String::from(upstream_model)),
    }
}

fn usd_rate(input: u64, cached: u64, output: u64) -> Rate {
    Rate {
        currency: Currency::Usd,
        input,
        cached,
        output,
    }
}

#[test]
fn failover_holds_max_and_settles_with_actual_channel_snapshot() {
    let gateway = stack();
    *lock(&gateway.services().adapter.rewrite_prefix) = Some(String::from("m:"));
    *lock(&gateway.services().routes) = Some(vec![
        route("ch-a", "a/gpt"),
        route("ch-b", "b/gpt"),
        route("ch-c", "c/gpt"),
    ]);
    {
        let mut map = lock(&gateway.services().prices.per_channel);
        map.insert(ChannelId(String::from("ch-a")), Some(usd_rate(1, 0, 5)));
        map.insert(ChannelId(String::from("ch-b")), Some(usd_rate(4, 2, 20)));
        map.insert(ChannelId(String::from("ch-c")), Some(usd_rate(2, 1, 10)));
    }
    gateway.services().upstream.push(Script::Fail);
    gateway
        .services()
        .upstream
        .push(Script::Reply(502, vec![chunk("bad-gw")]));
    gateway.services().upstream.push(Script::Reply(
        200,
        vec![chunk("usage:3,1,2"), chunk("done")],
    ));
    let reply = call(&gateway, Some("req-fo-1"), "gpt").unwrap();
    let (chunks, interrupted) = drain(reply.body);
    gateway.services().threads.join();
    assert_eq!(reply.status, 200);
    assert!(!interrupted);
    assert_eq!(chunks, [b"usage:3,1,2".to_vec(), b"done".to_vec()]);
    assert_eq!(
        *lock(&gateway.services().upstream.channels),
        [
            ChannelId(String::from("ch-a")),
            ChannelId(String::from("ch-c")),
            ChannelId(String::from("ch-b")),
        ]
    );
    assert_eq!(
        *lock(&gateway.services().upstream.bodies),
        [
            (b"up:m:a/gpt".to_vec(), false),
            (b"up:m:c/gpt".to_vec(), false),
            (b"up:m:b/gpt".to_vec(), false),
        ]
    );
    let max_held = 3 * 4 + MAX_OUTPUT * 20;
    let actual_cost = 3 * 4 + 2 + 2 * 20;
    assert_eq!(holds(&gateway)[0].1.amount, usd(max_held));
    assert_eq!(holds(&gateway)[0].1.state, HoldState::Settled(actual_cost));
    assert_eq!(calls(&gateway), (1, 0));
    let bases = gateway.services().wallet.settled_bases();
    assert_eq!(bases.len(), 3);
    assert_eq!(bases[0].channel, ChannelId(String::from("ch-b")));
    assert_eq!(
        bases[0].price,
        SellingPriceVersionId(String::from("sv-ch-b-gpt"))
    );
    assert_eq!(bases[0].at, UnixMillis(NOW));
    assert_eq!(
        *lock(&gateway.services().prices.seen_at),
        [
            (ChannelId(String::from("ch-a")), UnixMillis(NOW)),
            (ChannelId(String::from("ch-b")), UnixMillis(NOW)),
            (ChannelId(String::from("ch-c")), UnixMillis(NOW)),
        ]
    );
    assert_eq!(
        gateway.services().report.events(),
        [
            Event::ChannelFailed(ChannelFailed {
                request: RequestId(String::from("req-fo-1")),
                channel: ChannelId(String::from("ch-a")),
                failure: ChannelFailure::ConnectFailed,
                at: UnixMillis(NOW),
            }),
            Event::ChannelFailed(ChannelFailed {
                request: RequestId(String::from("req-fo-1")),
                channel: ChannelId(String::from("ch-c")),
                failure: ChannelFailure::ServerError,
                at: UnixMillis(NOW),
            }),
        ]
    );
}

#[test]
fn ranking_orders_by_customer_type_and_records_basis() {
    let cheap = stack();
    *lock(&cheap.services().customer) = Ok(CustomerType::Cheapest);
    *lock(&cheap.services().routes) = Some(vec![
        route("ch-fast", "fast/gpt"),
        route("ch-cheap", "cheap/gpt"),
    ]);
    {
        let mut map = lock(&cheap.services().prices.per_channel);
        map.insert(ChannelId(String::from("ch-fast")), Some(usd_rate(5, 2, 25)));
        map.insert(ChannelId(String::from("ch-cheap")), Some(usd_rate(1, 0, 5)));
    }
    cheap.services().upstream.push(Script::Reply(
        200,
        vec![chunk("usage:3,1,2"), chunk("done")],
    ));
    let reply = call(&cheap, Some("req-cheap"), "gpt").unwrap();
    let _ = drain(reply.body);
    cheap.services().threads.join();
    assert_eq!(
        *lock(&cheap.services().upstream.channels),
        [ChannelId(String::from("ch-cheap"))]
    );
    assert_eq!(holds(&cheap)[0].1.amount, usd(3 * 5 + MAX_OUTPUT * 25));
    assert_eq!(holds(&cheap)[0].1.state, HoldState::Settled(3 + 1 + 2 * 5));
    assert_eq!(
        cheap.services().wallet.settled_bases()[0].customer,
        CustomerType::Cheapest
    );

    let qual = stack();
    *lock(&qual.services().customer) = Ok(CustomerType::Quality);
    *lock(&qual.services().routes) = Some(vec![
        route("ch-unstable", "u/gpt"),
        route("ch-slow", "s/gpt"),
        route("ch-fast", "f/gpt"),
    ]);
    {
        let mut map = lock(&qual.services().prices.per_channel);
        map.insert(
            ChannelId(String::from("ch-unstable")),
            Some(usd_rate(50, 10, 200)),
        );
        map.insert(ChannelId(String::from("ch-slow")), Some(usd_rate(1, 0, 5)));
        map.insert(ChannelId(String::from("ch-fast")), Some(usd_rate(3, 1, 15)));
    }
    {
        let mut m = lock(&qual.services().metrics);
        m.insert(
            ChannelId(String::from("ch-unstable")),
            ChannelMetrics {
                requests: 5,
                failures: 0,
                ttft_p50_millis: Some(10),
                output_tokens_per_second: Some(500),
            },
        );
        m.insert(
            ChannelId(String::from("ch-slow")),
            ChannelMetrics {
                requests: 100,
                failures: 0,
                ttft_p50_millis: Some(250),
                output_tokens_per_second: Some(60),
            },
        );
        m.insert(
            ChannelId(String::from("ch-fast")),
            ChannelMetrics {
                requests: 100,
                failures: 1,
                ttft_p50_millis: Some(120),
                output_tokens_per_second: Some(90),
            },
        );
    }
    *lock(&qual.services().averages) = ModelAverages {
        ttft_p50_millis: Some(300),
        output_tokens_per_second: Some(50),
    };
    qual.services().upstream.push(Script::Reply(
        200,
        vec![chunk("usage:3,1,2"), chunk("done")],
    ));
    let reply = call(&qual, Some("req-qual"), "gpt").unwrap();
    let _ = drain(reply.body);
    qual.services().threads.join();
    assert_eq!(
        *lock(&qual.services().upstream.channels),
        [ChannelId(String::from("ch-fast"))]
    );
    assert_eq!(holds(&qual)[0].1.amount, usd(3 * 50 + MAX_OUTPUT * 200));
    assert_eq!(
        qual.services().wallet.settled_bases()[0].customer,
        CustomerType::Quality
    );
}

#[test]
fn ranking_propagates_customer_and_listings_errors() {
    let bad_ct = stack();
    *lock(&bad_ct.services().customer) = Err(String::from("customer store down"));
    assert_eq!(
        call(&bad_ct, Some("req-ct-err"), "gpt").unwrap_err(),
        GatewayError::Identity
    );
    assert_eq!(holds(&bad_ct), []);

    let bad_list = stack();
    *lock(&bad_list.services().routes_err) = Some(String::from("listings down"));
    assert_eq!(
        call(&bad_list, Some("req-list-err"), "gpt").unwrap_err(),
        GatewayError::PricesUnavailable
    );
    assert_eq!(holds(&bad_list), []);
    assert!(bad_list
        .services()
        .report
        .events()
        .iter()
        .any(|e| matches!(e, Event::Fault(f) if f.stage == Stage::Prices && f.detail.contains("reason=list_routes_failed model=gpt"))));

    let missing = stack();
    missing
        .services()
        .routes_missing
        .store(true, Ordering::SeqCst);
    assert_eq!(
        call(&missing, Some("req-miss-def"), "gpt").unwrap_err(),
        GatewayError::PricesUnavailable
    );
    assert_eq!(missing.services().report.events(), []);
    missing
        .services()
        .not_found_err
        .store(true, Ordering::SeqCst);
    assert_eq!(
        call(&missing, Some("req-miss-404"), "gpt").unwrap_err(),
        GatewayError::Prepare(Unsupported)
    );
    assert_eq!(missing.services().report.events(), []);
    assert_eq!(holds(&missing), []);
}

#[test]
fn failover_exhaustion_returns_last_retryable_or_upstream_error() {
    let gw_429 = stack();
    *lock(&gw_429.services().routes) = Some(vec![route("ch-1", "m1"), route("ch-2", "m2")]);
    gw_429
        .services()
        .upstream
        .push(Script::Reply(429, vec![chunk("rate-limited")]));
    gw_429.services().upstream.push(Script::Timeout);
    let reply = call(&gw_429, None, "gpt").unwrap();
    let (chunks, _) = drain(reply.body);
    gw_429.services().threads.join();
    assert_eq!(reply.status, 429);
    assert_eq!(chunks, [b"rate-limited".to_vec()]);
    released_without_charge(&gw_429);
    assert_eq!(
        gw_429.services().report.events(),
        [
            Event::ChannelFailed(ChannelFailed {
                request: RequestId(String::from("gen-1")),
                channel: ChannelId(String::from("ch-1")),
                failure: ChannelFailure::RateLimited,
                at: UnixMillis(NOW),
            }),
            Event::ChannelFailed(ChannelFailed {
                request: RequestId(String::from("gen-1")),
                channel: ChannelId(String::from("ch-2")),
                failure: ChannelFailure::TimedOut,
                at: UnixMillis(NOW),
            }),
        ]
    );

    let gw_5xx = stack();
    *lock(&gw_5xx.services().routes) = Some(vec![route("ch-1", "m1"), route("ch-2", "m2")]);
    gw_5xx
        .services()
        .upstream
        .push(Script::Reply(500, vec![chunk("e500")]));
    gw_5xx
        .services()
        .upstream
        .push(Script::Reply(599, vec![chunk("e599")]));
    let reply = call(&gw_5xx, None, "gpt").unwrap();
    let (chunks, _) = drain(reply.body);
    gw_5xx.services().threads.join();
    assert_eq!(reply.status, 599);
    assert_eq!(chunks, [b"e599".to_vec()]);
    released_without_charge(&gw_5xx);
    assert_eq!(gw_5xx.services().report.events().len(), 2);

    let gw_err = stack();
    *lock(&gw_err.services().routes) = Some(vec![route("ch-1", "m1"), route("ch-2", "m2")]);
    gw_err.services().upstream.push(Script::Fail);
    gw_err.services().upstream.push(Script::Timeout);
    assert_eq!(
        call(&gw_err, None, "gpt").unwrap_err(),
        GatewayError::Upstream
    );
    gw_err.services().threads.join();
    released_without_charge(&gw_err);
    let events = gw_err.services().report.events();
    assert_eq!(events.len(), 3);
    assert!(matches!(
        &events[2],
        Event::Fault(fault) if fault.stage == Stage::Upstream && fault.attempts == 2
    ));

    let tight = limited(
        Some(SpendLimit {
            amount: usd(HELD),
            period: LimitPeriod::Lifetime,
        }),
        None,
    );
    *lock(&tight.services().routes) = Some(vec![route("ch-1", "m1"), route("ch-2", "m2")]);
    tight
        .services()
        .wallet
        .release_delay_ms
        .store(30, Ordering::SeqCst);
    tight
        .services()
        .upstream
        .push(Script::Reply(429, vec![chunk("rl")]));
    tight
        .services()
        .upstream
        .push(Script::Reply(503, vec![chunk("err")]));
    let reply = call(&tight, Some("req-fail"), "gpt").unwrap();
    assert_eq!((reply.status, calls(&tight)), (503, (0, 1)));
    assert_eq!(holds(&tight)[0].1.state, HoldState::Released);
    tight.services().upstream.push(Script::Reply(
        200,
        vec![chunk("usage:1,0,1"), chunk("done")],
    ));
    let retry = call(&tight, Some("req-retry"), "gpt").unwrap();
    assert_eq!(retry.status, 200);
    let _ = (drain(reply.body), drain(retry.body));
    tight.services().threads.join();
    tight.services().wallet.check_books();
}

#[test]
fn client_4xx_and_non_retryable_statuses_do_not_switch_channels() {
    for status in [400_u16, 404, 499, 600] {
        let gateway = stack();
        *lock(&gateway.services().routes) = Some(vec![route("ch-1", "m1"), route("ch-2", "m2")]);
        gateway
            .services()
            .upstream
            .push(Script::Reply(status, vec![chunk("no-retry")]));
        gateway.services().upstream.push(Script::Reply(
            200,
            vec![chunk("usage:1,0,1"), chunk("done")],
        ));
        let reply = call(&gateway, None, "gpt").unwrap();
        let (chunks, _) = drain(reply.body);
        gateway.services().threads.join();
        assert_eq!(reply.status, status);
        assert_eq!(chunks, [b"no-retry".to_vec()]);
        assert_eq!(gateway.services().upstream.calls(), 1);
        released_without_charge(&gateway);
        assert_eq!(gateway.services().report.events(), []);
    }
}

#[test]
fn unpriced_and_unregistered_channels_emit_fault_without_channel_failed() {
    let gateway = stack();
    *lock(&gateway.services().routes) = Some(vec![
        route("ch-missing", "m0"),
        route("ch-zero", "m1"),
        route("ch-zero-in", "m1a"),
        route("ch-zero-out", "m1b"),
        route("ch-cny-cost", "m2"),
        route("ch-unreg", "m3"),
        route("ch-ok", "m4"),
    ]);
    {
        let mut map = lock(&gateway.services().prices.per_channel);
        map.insert(ChannelId(String::from("ch-missing")), None);
        map.insert(ChannelId(String::from("ch-zero")), Some(usd_rate(0, 0, 0)));
        map.insert(
            ChannelId(String::from("ch-zero-in")),
            Some(usd_rate(0, 0, 10)),
        );
        map.insert(
            ChannelId(String::from("ch-zero-out")),
            Some(usd_rate(5, 1, 0)),
        );
        map.insert(
            ChannelId(String::from("ch-cny-cost")),
            Some(usd_rate(5, 1, 20)),
        );
        map.insert(
            ChannelId(String::from("ch-unreg")),
            Some(usd_rate(500, 100, 5000)),
        );
        map.insert(ChannelId(String::from("ch-ok")), Some(usd_rate(2, 1, 10)));
    }
    lock(&gateway.services().prices.bad_cost_currency).push(ChannelId(String::from("ch-cny-cost")));
    lock(&gateway.services().unregistered).push(ChannelId(String::from("ch-unreg")));
    gateway.services().upstream.push(Script::Reply(
        200,
        vec![chunk("usage:3,1,2"), chunk("done")],
    ));
    let reply = call(&gateway, Some("req-filter"), "gpt").unwrap();
    let _ = drain(reply.body);
    gateway.services().threads.join();
    assert_eq!(reply.status, 200);
    assert_eq!(holds(&gateway)[0].1.amount, usd(3 * 2 + MAX_OUTPUT * 10));
    assert_eq!(
        *lock(&gateway.services().upstream.channels),
        [ChannelId(String::from("ch-ok"))]
    );
    assert_eq!(
        gateway
            .services()
            .upstream
            .no_response_calls
            .load(Ordering::SeqCst),
        0
    );
    let events = gateway.services().report.events();
    assert!(!events
        .iter()
        .any(|event| matches!(event, Event::ChannelFailed(_))));
    let price_faults = events
        .iter()
        .filter(|event| matches!(event, Event::Fault(f) if f.stage == Stage::Prices))
        .count();
    let upstream_faults = events
        .iter()
        .filter(|event| matches!(event, Event::Fault(f) if f.stage == Stage::Upstream))
        .count();
    assert_eq!(price_faults, 5);
    assert_eq!(upstream_faults, 1);

    let empty = stack();
    *lock(&empty.services().routes) = Some(Vec::new());
    assert_eq!(
        call(&empty, Some("req-empty"), "gpt").unwrap_err(),
        GatewayError::PricesUnavailable
    );
    assert_eq!(holds(&empty), []);
}

#[test]
fn all_unregistered_channels_fail_without_holding() {
    let only_unreg = stack();
    *lock(&only_unreg.services().routes) = Some(vec![route("ch-unreg", "m3")]);
    lock(&only_unreg.services().unregistered).push(ChannelId(String::from("ch-unreg")));
    assert_eq!(
        call(&only_unreg, Some("req-unreg"), "gpt").unwrap_err(),
        GatewayError::Upstream
    );
    assert_eq!(holds(&only_unreg), []);
    assert_eq!(
        only_unreg
            .services()
            .upstream
            .no_response_calls
            .load(Ordering::SeqCst),
        0
    );
}

#[test]
fn default_services_methods_use_default_channel() {
    struct DefaultOnly(RelayGateway<Stack>);
    impl Services for DefaultOnly {
        type Keys = <Stack as Services>::Keys;
        type Limiter = <Stack as Services>::Limiter;
        type Adapter = <Stack as Services>::Adapter;
        type Upstream = <Stack as Services>::Upstream;
        type Prices = <Stack as Services>::Prices;
        type Wallet = <Stack as Services>::Wallet;
        type Clock = <Stack as Services>::Clock;
        type Spawn = <Stack as Services>::Spawn;
        type Ids = <Stack as Services>::Ids;
        type Report = <Stack as Services>::Report;

        fn keys(&self) -> &Self::Keys {
            self.0.services().keys()
        }
        fn limiter(&self) -> &Self::Limiter {
            self.0.services().limiter()
        }
        fn adapter(&self) -> &Self::Adapter {
            self.0.services().adapter()
        }
        fn upstream(&self) -> &Self::Upstream {
            self.0.services().upstream()
        }
        fn prices(&self) -> &Self::Prices {
            self.0.services().prices()
        }
        fn wallet(&self) -> &Self::Wallet {
            self.0.services().wallet()
        }
        fn clock(&self) -> &Self::Clock {
            self.0.services().clock()
        }
        fn spawner(&self) -> &Self::Spawn {
            self.0.services().spawner()
        }
        fn ids(&self) -> &Self::Ids {
            self.0.services().ids()
        }
        fn report(&self) -> &Self::Report {
            self.0.services().report()
        }
        fn config(&self) -> &GatewayConfig {
            self.0.services().config()
        }
    }
    let only = DefaultOnly(stack());
    assert!(only.channel_registered(&ChannelId(String::from("any"))));
    assert_eq!(
        only.candidate_routes(&ModelId(String::from("gpt"))),
        [route("default", "gpt")]
    );
    assert_eq!(
        block_on(only.resolve_routes(&ModelId(String::from("gpt")))),
        Ok(Some(vec![route("default", "gpt")]))
    );
    assert!(only.model_not_found_error().is_none());
}

#[test]
fn zero_cached_input_selling_price_is_allowed_and_billed_at_input_rate() {
    let ch = ChannelId(String::from("ch-zero-cached"));
    let model = ModelId(String::from("gpt"));
    let ok_ver = support::sample_version(&ch, &model, usd_rate(5, 0, 10), UnixMillis(NOW));
    assert!(!has_zero_selling(&ok_ver));
    let zero_in = support::sample_version(&ch, &model, usd_rate(0, 0, 10), UnixMillis(NOW));
    assert!(has_zero_selling(&zero_in));
    let zero_out = support::sample_version(&ch, &model, usd_rate(5, 1, 0), UnixMillis(NOW));
    assert!(has_zero_selling(&zero_out));

    let gateway = stack();
    *lock(&gateway.services().routes) = Some(vec![route("ch-zero-cached", "m/gpt")]);
    lock(&gateway.services().prices.per_channel).insert(ch, Some(usd_rate(5, 0, 10)));
    gateway.services().upstream.push(Script::Reply(
        200,
        vec![chunk("usage:3,2,4"), chunk("done")],
    ));
    let reply = call(&gateway, Some("req-zero-cached"), "gpt").unwrap();
    let _ = drain(reply.body);
    gateway.services().threads.join();
    assert_eq!(reply.status, 200);
    assert_eq!(gateway.services().report.events(), []);
    let expected_cost = 3 * 5 + 2 * 5 + 4 * 10;
    assert_eq!(
        holds(&gateway)[0].1.state,
        HoldState::Settled(expected_cost)
    );
}

#[test]
fn assembly_traits_are_the_next_contract() {
    fn assert_spawn(_: &impl runtime::ports::Spawn) {}
    fn assert_prices(_: &impl runtime::ports::PriceSource) {}
    fn assert_ids(_: &impl runtime::ports::RequestIds) {}
    fn assert_report(_: &impl runtime::ports::Report) {}
    let gateway = stack();
    let services = gateway.services();
    assert_spawn(services.spawner());
    assert_prices(services.prices());
    assert_ids(services.ids());
    assert_report(services.report());
}

#[test]
fn meter_failure_mid_stream_stays_pending() {
    let gateway = stack();
    streaming(&gateway);
    let script = vec![
        chunk("a"),
        chunk("garbled"),
        chunk("usage:5,1,20"),
        chunk("b"),
        chunk("done"),
    ];
    let (_, chunks, interrupted) = run(&gateway, Script::Reply(200, script));
    assert_eq!(chunks, ["a", "garbled", "usage:5,1,20", "b", "done"]);
    assert!(!interrupted);
    assert_eq!(gateway.services().upstream.read.load(Ordering::SeqCst), 5);
    unreadable(&gateway);
}

#[test]
fn client_disconnect_keeps_reading_and_settles() {
    let gateway = stack();
    streaming(&gateway);
    let mut script: Vec<Step> = (0..28).map(|index| chunk(&format!("c{index}"))).collect();
    script.push(chunk("usage:5,1,20"));
    script.push(chunk("done"));
    gateway.services().upstream.push(Script::Reply(200, script));
    let Ok(mut reply) = call(&gateway, None, "gpt") else {
        panic!("request failed");
    };
    assert_eq!(block_on(reply.body.next_chunk()), Some(Ok(b"c0".to_vec())));
    drop(reply);
    gateway.services().threads.join();
    let upstream = &gateway.services().upstream;
    assert_eq!(upstream.read.load(Ordering::SeqCst), 30);
    assert!(upstream.exhausted.load(Ordering::SeqCst));
    settled(&gateway, gpt_price(5, 1, 20));
}

#[test]
fn client_disconnect_before_headers_still_settles() {
    let gateway = stack();
    gateway.services().upstream.push(Script::Reply(
        200,
        vec![chunk("usage:5,1,20"), chunk("done")],
    ));
    let Ok(reply) = call(&gateway, None, "gpt") else {
        panic!("request failed");
    };
    drop(reply);
    gateway.services().threads.join();
    settled(&gateway, gpt_price(5, 1, 20));
}

#[test]
fn cost_above_the_hold_is_capped() {
    let gateway = stack();
    run(
        &gateway,
        Script::Reply(200, vec![chunk("usage:5,1,2000"), chunk("done")]),
    );
    settled(&gateway, HELD);
    let actual = gpt_price(5, 1, 2_000);
    let (request, account, key) = principal_fields();
    assert_eq!(
        gateway.services().report.events(),
        [Event::Capped(
            SettlementCapped {
                request,
                account,
                key,
                held: usd(HELD),
                actual: ActualCost::Priced(usd(actual)),
                at: UnixMillis(NOW),
            },
            Shortfall::Minor(actual - HELD),
        )]
    );
}

#[test]
fn cost_equal_to_the_hold_is_not_capped() {
    let gateway = stack();
    run(
        &gateway,
        Script::Reply(
            200,
            vec![chunk(&format!("usage:3,0,{MAX_OUTPUT}")), chunk("done")],
        ),
    );
    settled(&gateway, HELD);
    assert_eq!(gateway.services().report.events(), []);
}

#[test]
fn pricing_overflow_is_capped() {
    let gateway = stack();
    gateway.services().wallet.deposit(ACCOUNT, u64::MAX / 2);
    gateway.services().upstream.push(Script::Reply(
        200,
        vec![chunk("usage:1,0,3000"), chunk("done")],
    ));
    let Ok(reply) = call(&gateway, None, "huge") else {
        panic!("request failed");
    };
    drain(reply.body);
    gateway.services().threads.join();
    let holds = holds(&gateway);
    let [(_, hold)] = holds.as_slice() else {
        panic!("expected one hold");
    };
    assert_eq!(hold.state, HoldState::Settled(hold.amount.minor_units));
    let events = gateway.services().report.events();
    let [Event::Capped(event, Shortfall::Overflow)] = events.as_slice() else {
        panic!("expected a capped settlement");
    };
    assert_eq!(event.actual, ActualCost::Overflow);
    assert_eq!(event.held, hold.amount);
}

#[test]
fn concurrent_duplicates_call_upstream_once() {
    let gateway = stack();
    gateway.services().upstream.push(Script::Reply(
        200,
        vec![chunk("usage:1,0,1"), chunk("done")],
    ));
    let barrier = Arc::new(Barrier::new(2));
    let workers: Vec<_> = (0..2)
        .map(|_| {
            let gateway = gateway.clone();
            let barrier = Arc::clone(&barrier);
            std::thread::spawn(move || {
                barrier.wait();
                match call(&gateway, Some("same-request"), "gpt") {
                    Ok(reply) => {
                        drain(reply.body);
                        None
                    }
                    Err(error) => Some(error),
                }
            })
        })
        .collect();
    let mut errors = Vec::new();
    for worker in workers {
        let Ok(result) = worker.join() else {
            panic!("worker panicked");
        };
        errors.extend(result);
    }
    gateway.services().threads.join();
    assert_eq!(
        errors,
        [GatewayError::Rejected(Rejection::DuplicateRequest)]
    );
    assert_eq!(gateway.services().upstream.calls(), 1);
    assert_eq!(holds(&gateway).len(), 1);
}

#[test]
fn same_key_storage_failure_leaves_the_first_hold_to_settle() {
    let gateway = stack();
    gateway
        .services()
        .wallet
        .holds_before_storage_fault
        .store(1, Ordering::SeqCst);
    gateway.services().upstream.push(Script::Reply(
        200,
        vec![chunk("usage:1,0,1"), chunk("done")],
    ));
    let barrier = Arc::new(Barrier::new(2));
    let workers: Vec<_> = (0..2)
        .map(|_| {
            let gateway = gateway.clone();
            let barrier = Arc::clone(&barrier);
            std::thread::spawn(move || {
                barrier.wait();
                match call(&gateway, Some("same-request"), "gpt") {
                    Ok(reply) => {
                        drain(reply.body);
                        None
                    }
                    Err(error) => Some(error),
                }
            })
        })
        .collect();
    let mut errors = Vec::new();
    for worker in workers {
        let Ok(result) = worker.join() else {
            panic!("worker panicked");
        };
        errors.extend(result);
    }
    gateway.services().threads.join();
    assert_eq!(errors, [GatewayError::Storage]);
    assert_eq!(calls(&gateway), (1, 0));
    assert_eq!(gateway.services().wallet.revenue(), gpt_price(1, 0, 1));
    match holds(&gateway).as_slice() {
        [(_, hold)] => assert_eq!(hold.state, HoldState::Settled(gpt_price(1, 0, 1))),
        _ => panic!("expected one hold"),
    }
    assert_eq!(
        gateway.services().report.events(),
        [Event::Fault(hold_storage_fault())]
    );
    gateway.services().wallet.check_books();
}

#[test]
fn hold_mismatch_does_not_charge_or_release() {
    let cases = [
        (
            Script::Reply(200, vec![chunk("usage:1,0,1"), chunk("done")]),
            (1, 0),
            Stage::Settle,
        ),
        (
            Script::Reply(200, vec![chunk("a"), Step::Break]),
            (0, 1),
            Stage::Release,
        ),
    ];
    for (script, expected_calls, stage) in cases {
        let gateway = stack();
        gateway
            .services()
            .wallet
            .foreign_hold_id
            .store(true, Ordering::SeqCst);
        run(&gateway, script);
        assert_eq!(calls(&gateway), expected_calls);
        one_hold(&gateway, HoldState::Open);
        assert_eq!(gateway.services().wallet.revenue(), 0);
        let [Event::Fault(fault)] = &gateway.services().report.events()[..] else {
            panic!("expected one fault");
        };
        assert_eq!(fault.stage, stage);
        assert_eq!(fault.detail, "HoldMismatch");
        gateway.services().wallet.check_books();
    }
}

#[test]
fn settle_storage_faults_are_retried() {
    let gateway = stack();
    gateway
        .services()
        .wallet
        .settle_faults
        .store(2, Ordering::SeqCst);
    run(
        &gateway,
        Script::Reply(200, vec![chunk("usage:5,1,20"), chunk("done")]),
    );
    one_hold(&gateway, HoldState::Settled(gpt_price(5, 1, 20)));
    assert_eq!(calls(&gateway), (3, 0));
    assert_eq!(
        gateway.services().threads.sleeps(),
        [Duration::from_millis(7), Duration::from_millis(7)]
    );
    assert_eq!(gateway.services().report.events(), []);
}

#[test]
fn settle_faults_after_retries_leave_the_hold() {
    let gateway = stack();
    gateway
        .services()
        .wallet
        .settle_faults
        .store(5, Ordering::SeqCst);
    run(
        &gateway,
        Script::Reply(200, vec![chunk("usage:5,1,20"), chunk("done")]),
    );
    one_hold(&gateway, HoldState::Open);
    assert_eq!(calls(&gateway), (3, 0));
    let Some(Event::Fault(fault)) = gateway.services().report.events().pop() else {
        panic!("no fault recorded");
    };
    assert_eq!(fault.stage, Stage::Settle);
    assert_eq!(fault.attempts, 3);
    assert_eq!(fault.account, Some(AccountId(ACCOUNT.into())));
    gateway.services().wallet.check_books();
}

#[test]
fn release_faults_are_retried() {
    let gateway = stack();
    gateway
        .services()
        .wallet
        .release_faults
        .store(1, Ordering::SeqCst);
    run(&gateway, Script::Reply(200, vec![chunk("a"), Step::Break]));
    one_hold(&gateway, HoldState::Released);
    assert_eq!(calls(&gateway), (0, 2));
    assert_eq!(gateway.services().threads.sleeps().len(), 1);
}

#[test]
fn lost_settle_acknowledgements_count_as_settled() {
    let gateway = stack();
    gateway
        .services()
        .wallet
        .settle_lost_acks
        .store(1, Ordering::SeqCst);
    run(
        &gateway,
        Script::Reply(200, vec![chunk("usage:5,1,20"), chunk("done")]),
    );
    one_hold(&gateway, HoldState::Settled(gpt_price(5, 1, 20)));
    assert_eq!(calls(&gateway), (2, 0));
    assert_eq!(gateway.services().threads.sleeps().len(), 1);
    assert_eq!(gateway.services().report.events(), []);
    gateway.services().wallet.check_books();
}

#[test]
fn lost_release_acknowledgements_count_as_released() {
    let gateway = stack();
    gateway
        .services()
        .wallet
        .release_lost_acks
        .store(1, Ordering::SeqCst);
    run(&gateway, Script::Reply(200, vec![chunk("a"), Step::Break]));
    one_hold(&gateway, HoldState::Released);
    assert_eq!(calls(&gateway), (0, 2));
    assert_eq!(gateway.services().report.events(), []);
    gateway.services().wallet.check_books();
}

#[test]
fn first_attempt_already_released_reports_fault() {
    let gateway = stack();
    *lock(&gateway.services().wallet.release_rejection) = Some(BillingRejection::AlreadyReleased);
    run(&gateway, Script::Reply(200, vec![chunk("a"), Step::Break]));
    assert_eq!(calls(&gateway), (0, 1));
    assert_eq!(gateway.services().threads.sleeps(), []);
    one_hold(&gateway, HoldState::Open);
    let [Event::Fault(fault)] = &gateway.services().report.events()[..] else {
        panic!("expected one fault");
    };
    assert_eq!(fault.stage, Stage::Release);
    assert_eq!(fault.request, Some(RequestId("gen-1".into())));
    assert_eq!(fault.account, Some(AccountId(ACCOUNT.into())));
    assert_eq!(fault.attempts, 1);
    assert_eq!(fault.detail, "AlreadyReleased");
    gateway.services().wallet.check_books();
}

#[test]
fn retry_unexpected_rejection_reports_fault() {
    let cases = [
        (
            Script::Reply(200, vec![chunk("usage:1,0,1"), chunk("done")]),
            (1, 0),
            (2, 0),
            Stage::Settle,
        ),
        (
            Script::Reply(200, vec![chunk("a"), Step::Break]),
            (0, 1),
            (0, 2),
            Stage::Release,
        ),
    ];
    for (script, (settle_faults, release_faults), expected_calls, stage) in cases {
        let gateway = stack();
        gateway
            .services()
            .wallet
            .foreign_hold_id
            .store(true, Ordering::SeqCst);
        gateway
            .services()
            .wallet
            .settle_faults
            .store(settle_faults, Ordering::SeqCst);
        gateway
            .services()
            .wallet
            .release_faults
            .store(release_faults, Ordering::SeqCst);
        run(&gateway, script);
        assert_eq!(calls(&gateway), expected_calls);
        assert_eq!(
            gateway.services().threads.sleeps(),
            [Duration::from_millis(7)]
        );
        one_hold(&gateway, HoldState::Open);
        let [Event::Fault(fault)] = &gateway.services().report.events()[..] else {
            panic!("expected one fault");
        };
        assert_eq!(fault.stage, stage);
        assert_eq!(fault.request, Some(RequestId("gen-1".into())));
        assert_eq!(fault.account, Some(AccountId(ACCOUNT.into())));
        assert_eq!(fault.attempts, 2);
        assert_eq!(fault.detail, "HoldMismatch");
        gateway.services().wallet.check_books();
    }
}

fn ended_calls(gateway: &RelayGateway<Stack>) -> usize {
    gateway
        .services()
        .adapter
        .ended_calls
        .load(Ordering::SeqCst)
}

#[test]
fn the_meter_is_asked_once_after_the_body_is_read() {
    let gateway = stack();
    let mut steps = vec![chunk("a"); 40];
    steps.push(chunk("usage:5,1,20"));
    steps.push(chunk("done"));
    run(&gateway, Script::Reply(200, steps));
    assert_eq!(ended_calls(&gateway), 1);
    one_hold(&gateway, HoldState::Settled(gpt_price(5, 1, 20)));
}

#[test]
fn the_meter_is_not_asked_without_a_normal_end() {
    let gateway = stack();
    run(&gateway, Script::Reply(200, vec![chunk("a"), Step::Break]));
    assert_eq!(ended_calls(&gateway), 0);
    gateway
        .services()
        .upstream
        .push(Script::Reply(500, vec![chunk("a")]));
    let Ok(reply) = call(&gateway, None, "gpt") else {
        panic!("request failed");
    };
    drain(reply.body);
    gateway.services().threads.join();
    assert_eq!(ended_calls(&gateway), 0);
}

#[test]
fn non_success_status_releases_and_forwards_the_body() {
    let gateway = stack();
    let (reply, chunks, interrupted) = run(
        &gateway,
        Script::Reply(400, vec![chunk("usage:5,1,20"), chunk("done")]),
    );
    assert_eq!(reply.status, 400);
    assert_eq!(chunks, ["usage:5,1,20", "done"]);
    assert!(!interrupted);
    released_without_charge(&gateway);
    let gateway = stack();
    let (reply, chunks, interrupted) =
        run(&gateway, Script::Reply(503, vec![chunk("x"), Step::Break]));
    assert_eq!(reply.status, 503);
    assert_eq!(chunks, ["x"]);
    assert!(interrupted);
    released_without_charge(&gateway);
    let gateway = stack();
    run(
        &gateway,
        Script::Reply(199, vec![chunk("usage:1,0,1"), chunk("done")]),
    );
    released_without_charge(&gateway);
    let gateway = stack();
    run(
        &gateway,
        Script::Reply(300, vec![chunk("usage:1,0,1"), chunk("done")]),
    );
    released_without_charge(&gateway);
    let gateway = stack();
    run(
        &gateway,
        Script::Reply(299, vec![chunk("usage:1,0,1"), chunk("done")]),
    );
    settled(&gateway, gpt_price(1, 0, 1));
}

#[test]
fn unreadable_ratio_follows_each_outcome() {
    let Ok(threshold) = UnreadableThreshold::new(2, 1, 2) else {
        panic!("threshold");
    };
    let gateway = stack_with(
        Some(KeyLimit {
            spend: None,
            requests_per_minute: None,
        }),
        GatewayConfig {
            unreadable_threshold: threshold,
            ..config(3)
        },
    );
    for unread in [true, true, true, false, false, false] {
        let body = if unread { "done" } else { "usage:1,0,1" };
        let mut steps = vec![chunk(body)];
        if !unread {
            steps.push(chunk("done"));
        }
        run(&gateway, Script::Reply(200, steps));
    }
    gateway.services().upstream.push(Script::Fail);
    let Err(GatewayError::Upstream) = call(&gateway, None, "gpt") else {
        panic!("upstream should fail");
    };
    gateway.services().threads.join();
    run(&gateway, Script::Reply(200, vec![chunk("done")]));
    let mut ratios = Vec::new();
    for event in gateway.services().report.events() {
        if let Event::Ratio(event) = event {
            ratios.push((event.decided, event.unreadable, event.window, event.at));
        }
    }
    assert_eq!(
        ratios,
        [(2, 2, 2, UnixMillis(NOW)), (8, 4, 2, UnixMillis(NOW))]
    );
    assert_eq!(gateway.services().wallet.revenue(), gpt_price(1, 0, 1) * 3);
    gateway.services().wallet.check_books();
}

#[test]
fn every_request_has_exactly_one_outcome() {
    let scripts = [
        Script::Reply(200, vec![chunk("usage:1,0,1"), chunk("done")]),
        Script::Reply(
            200,
            vec![chunk("usage:1,0,1"), chunk("usage:1,0,1"), chunk("done")],
        ),
        Script::Reply(200, vec![chunk("usage:1,0,1"), Step::Break]),
        Script::Reply(200, vec![chunk("a"), Step::Break]),
        Script::Reply(200, vec![chunk("garbled"), Step::Break]),
        Script::Reply(200, vec![chunk("garbled")]),
        Script::Reply(200, vec![chunk("done"), chunk("done")]),
        Script::Reply(500, vec![chunk("usage:1,0,1"), chunk("done")]),
        Script::Fail,
    ];
    for script in scripts {
        let gateway = stack();
        gateway.services().upstream.push(script);
        if let Ok(reply) = call(&gateway, None, "gpt") {
            drain(reply.body);
        }
        gateway.services().threads.join();
        let (settles, releases) = calls(&gateway);
        let pending = usize::from(holds(&gateway)[0].1.state == HoldState::Open);
        assert_eq!(settles + releases + pending, 1);
        gateway.services().wallet.check_books();
    }
}

#[test]
fn client_disconnect_without_usage_settles_generated_usage_and_drains_upstream() {
    let cases = [
        (
            true,
            true,
            vec![chunk("c0")],
            vec![chunk("generated:4,9"), chunk("done")],
        ),
        (
            true,
            true,
            vec![chunk("c0")],
            vec![chunk("generated:4,9"), Step::Break],
        ),
        (true, true, vec![chunk("c0")], vec![chunk("generated:4,9")]),
        (true, true, vec![chunk("generated:4,9")], Vec::new()),
        (
            false,
            false,
            Vec::new(),
            vec![chunk("generated:4,9"), chunk("done")],
        ),
    ];
    for (is_streaming, read_first, before, after) in cases {
        let gateway = stack();
        if is_streaming {
            streaming(&gateway);
        }
        let gate = Gate::new();
        let mut steps = before;
        let expected_first = steps.first().and_then(|step| match step {
            Step::Chunk(bytes) => Some(bytes.clone()),
            Step::Wait(_) | Step::Break => None,
        });
        steps.push(Step::Wait(Arc::clone(&gate)));
        steps.extend(after);
        let expected_reads = steps
            .iter()
            .filter(|step| matches!(step, Step::Chunk(_)))
            .count();
        gateway.services().upstream.push(Script::Reply(200, steps));
        let Ok(mut reply) = call(&gateway, None, "gpt") else {
            panic!("request failed");
        };
        if read_first {
            assert_eq!(block_on(reply.body.next_chunk()), expected_first.map(Ok));
        }
        drop(reply);
        gate.open();
        gateway.services().threads.join();
        assert_eq!(
            gateway.services().upstream.read.load(Ordering::SeqCst),
            expected_reads
        );
        assert!(gateway.services().upstream.exhausted.load(Ordering::SeqCst));
        settled(&gateway, gpt_price(4, 0, 9));
        assert_eq!(gateway.services().report.events(), []);
    }
}

#[test]
fn client_disconnect_with_meter_error_does_not_charge_partial_output() {
    let gateway = stack();
    streaming(&gateway);
    let gate = Gate::new();
    gateway.services().upstream.push(Script::Reply(
        200,
        vec![
            chunk("c0"),
            Step::Wait(Arc::clone(&gate)),
            chunk("generated:4,9"),
            chunk("garbled"),
            Step::Break,
        ],
    ));
    let Ok(mut reply) = call(&gateway, None, "gpt") else {
        panic!("request failed");
    };
    assert_eq!(block_on(reply.body.next_chunk()), Some(Ok(b"c0".to_vec())));
    drop(reply);
    gate.open();
    gateway.services().threads.join();
    released_without_charge(&gateway);
    assert!(matches!(
        gateway.services().report.events().as_slice(),
        [Event::MeterFailed(_)]
    ));

    let gateway = stack();
    streaming(&gateway);
    let gate = Gate::new();
    gateway.services().upstream.push(Script::Reply(
        200,
        vec![
            chunk("c0"),
            Step::Wait(Arc::clone(&gate)),
            chunk("generated:4,9"),
            chunk("garbled"),
            chunk("done"),
        ],
    ));
    let Ok(mut reply) = call(&gateway, None, "gpt") else {
        panic!("request failed");
    };
    assert_eq!(block_on(reply.body.next_chunk()), Some(Ok(b"c0".to_vec())));
    drop(reply);
    gate.open();
    gateway.services().threads.join();
    unreadable(&gateway);
}

#[test]
fn client_disconnect_after_upstream_finishes_with_queued_chunks_settles_generated_usage() {
    let cases = [
        (
            true,
            true,
            vec![chunk("c0"), chunk("generated:4,9"), chunk("done")],
        ),
        (
            true,
            false,
            vec![chunk("c0"), chunk("generated:4,9"), chunk("done")],
        ),
        (
            true,
            true,
            vec![chunk("c0"), chunk("generated:4,9"), Step::Break],
        ),
        (false, false, vec![chunk("generated:4,9"), chunk("done")]),
    ];
    let unlimited = Some(KeyLimit {
        spend: None,
        requests_per_minute: None,
    });
    for (is_streaming, read_first, steps) in cases {
        let mut cfg = config(1);
        cfg.channel_capacity = std::num::NonZeroUsize::MIN.saturating_add(15);
        let gateway = stack_with(unlimited, cfg);
        if is_streaming {
            streaming(&gateway);
        }
        gateway.services().upstream.push(Script::Reply(200, steps));
        let Ok(mut reply) = call(&gateway, None, "gpt") else {
            panic!("request failed");
        };
        gateway.services().upstream.finished.wait();
        if read_first {
            assert_eq!(block_on(reply.body.next_chunk()), Some(Ok(b"c0".to_vec())));
        }
        drop(reply);
        gateway.services().threads.join();
        settled(&gateway, gpt_price(4, 0, 9));
        assert_eq!(gateway.services().report.events(), []);
    }
}

#[test]
fn connected_client_draining_after_upstream_finishes_does_not_use_generated_usage() {
    let unlimited = Some(KeyLimit {
        spend: None,
        requests_per_minute: None,
    });
    let mut cfg = config(1);
    cfg.channel_capacity = std::num::NonZeroUsize::MIN.saturating_add(15);
    let gateway = stack_with(unlimited, cfg);
    streaming(&gateway);
    gateway.services().upstream.push(Script::Reply(
        200,
        vec![chunk("c0"), chunk("generated:4,9"), chunk("done")],
    ));
    let Ok(reply) = call(&gateway, None, "gpt") else {
        panic!("request failed");
    };
    gateway.services().upstream.finished.wait();
    let (chunks, interrupted) = drain(reply.body);
    assert_eq!(texts(&chunks), ["c0", "generated:4,9", "done"]);
    assert!(!interrupted);
    gateway.services().threads.join();
    unreadable(&gateway);

    let gateway = stack_with(unlimited, cfg);
    streaming(&gateway);
    gateway.services().upstream.push(Script::Reply(
        200,
        vec![chunk("c0"), chunk("generated:4,9"), Step::Break],
    ));
    let Ok(reply) = call(&gateway, None, "gpt") else {
        panic!("request failed");
    };
    gateway.services().upstream.finished.wait();
    let (chunks, interrupted) = drain(reply.body);
    assert_eq!(texts(&chunks), ["c0", "generated:4,9"]);
    assert!(interrupted);
    gateway.services().threads.join();
    released_without_charge(&gateway);
    assert_eq!(gateway.services().report.events(), []);
}

#[test]
fn client_disconnect_with_valid_usage_settles_actual_not_generated() {
    for is_streaming in [true, false] {
        let gateway = stack();
        if is_streaming {
            streaming(&gateway);
        }
        let gate = Gate::new();
        gateway.services().upstream.push(Script::Reply(
            200,
            vec![
                Step::Wait(Arc::clone(&gate)),
                chunk("generated:4,9"),
                chunk("usage:5,1,20"),
                chunk("done"),
            ],
        ));
        let Ok(reply) = call(&gateway, None, "gpt") else {
            panic!("request failed");
        };
        drop(reply);
        gate.open();
        gateway.services().threads.join();
        settled(&gateway, gpt_price(5, 1, 20));
        assert_eq!(gateway.services().report.events(), []);
    }
}

#[test]
fn client_disconnect_without_valid_output_falls_back_to_unreadable_or_release() {
    let gateway = stack();
    streaming(&gateway);
    let gate = Gate::new();
    gateway.services().upstream.push(Script::Reply(
        200,
        vec![chunk("c0"), Step::Wait(Arc::clone(&gate)), Step::Break],
    ));
    let Ok(mut reply) = call(&gateway, None, "gpt") else {
        panic!("request failed");
    };
    assert_eq!(block_on(reply.body.next_chunk()), Some(Ok(b"c0".to_vec())));
    drop(reply);
    gate.open();
    gateway.services().threads.join();
    released_without_charge(&gateway);
    assert_eq!(gateway.services().report.events(), []);

    let gateway = stack();
    streaming(&gateway);
    let gate = Gate::new();
    gateway.services().upstream.push(Script::Reply(
        200,
        vec![chunk("c0"), Step::Wait(Arc::clone(&gate)), chunk("done")],
    ));
    let Ok(mut reply) = call(&gateway, None, "gpt") else {
        panic!("request failed");
    };
    assert_eq!(block_on(reply.body.next_chunk()), Some(Ok(b"c0".to_vec())));
    drop(reply);
    gate.open();
    gateway.services().threads.join();
    unreadable(&gateway);
}

#[test]
fn connected_client_without_usage_does_not_use_generated_usage() {
    let gateway = stack();
    streaming(&gateway);
    run(
        &gateway,
        Script::Reply(200, vec![chunk("generated:4,9"), chunk("done")]),
    );
    unreadable(&gateway);

    let gateway = stack();
    streaming(&gateway);
    run(
        &gateway,
        Script::Reply(200, vec![chunk("generated:4,9"), Step::Break]),
    );
    released_without_charge(&gateway);
    assert_eq!(gateway.services().report.events(), []);
}
