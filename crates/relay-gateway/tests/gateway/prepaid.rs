//! Self-hosted prepaid tests exercise dispatch, forwarding and wallet calls.
use super::*;

fn local() -> RelayGateway<Stack> {
    let gateway = stack();
    gateway.services().local.store(true, Ordering::SeqCst);
    gateway
}

fn pending(gateway: &RelayGateway<Stack>, confirmations: usize) {
    one_hold(gateway, HoldState::Open);
    assert_eq!(calls(gateway), (0, 0));
    let services = gateway.services();
    assert_eq!(services.wallet.available(ACCOUNT), BALANCE - HELD);
    assert_eq!(services.wallet.revenue(), 0);
    services.wallet.check_books();
    assert_eq!(services.estimates.load(Ordering::SeqCst), 0);
    assert_eq!(services.confirmations.load(Ordering::SeqCst), confirmations);
    assert_eq!(services.upstream.calls(), 1);
    let pending = block_on(
        services
            .wallet
            .open_holds_created_before(fixtures::at(NOW + 1)),
    )
    .unwrap();
    assert_eq!(pending.len(), 1);
    let (request, account, _) = principal_fields();
    assert_eq!(
        *lock(&services.suspensions),
        [(
            account,
            request,
            pending[0].hold.clone(),
            support::sample_basis()
        )]
    );
    assert!(services
        .report
        .events()
        .iter()
        .any(|e| matches!(e, Event::Unreadable(_))));
}

#[test]
fn t05_exact_and_partial_authorizations_settle_once() {
    for (tokens, amount) in [
        ("usage:3,0,1000", HELD),
        ("usage:2,0,5", gpt_price(2, 0, 5)),
    ] {
        let gateway = local();
        let (_, _, broken) = run(
            &gateway,
            Script::Reply(200, vec![chunk(tokens), chunk("done")]),
        );
        assert!(!broken);
        settled(&gateway, amount);
        assert_eq!(gateway.services().confirmations.load(Ordering::SeqCst), 1);
        assert!(lock(&gateway.services().suspensions).is_empty());
    }
}

#[test]
fn t05_one_affordable_hold_allows_one_concurrent_dispatch() {
    let gateway = local();
    let services = gateway.services();
    let rate = Rate {
        currency: Currency::Usd,
        input: 1_000,
        cached: 0,
        output: 997,
    };
    assert_eq!(3 * rate.input + MAX_OUTPUT * rate.output, BALANCE);
    lock(&services.prices.per_channel).insert(fixtures::channel("default"), Some(rate));
    services.upstream.push(Script::Reply(
        200,
        vec![chunk("usage:3,0,1000"), chunk("done")],
    ));
    let barrier = Barrier::new(2);
    let send = |request| {
        barrier.wait();
        call(&gateway, Some(request), "gpt").map(|reply| {
            assert!(!drain(reply.body).1);
        })
    };
    let results = std::thread::scope(|scope| {
        let first = scope.spawn(|| send("first"));
        [send("second"), first.join().unwrap()]
    });
    services.threads.join();
    assert!(results.contains(&Ok(())));
    assert!(results.contains(&Err(GatewayError::Rejected(Rejection::InsufficientBalance))));
    assert_eq!(services.wallet.available(ACCOUNT), 0);
    assert_eq!(services.wallet.revenue(), BALANCE);
    assert_eq!(services.upstream.calls(), 1);
    assert_eq!(holds(&gateway).len(), 1);
    services.wallet.check_books();
}

#[test]
fn t08_rejected_protocol_releases_without_retry() {
    let gateway = local();
    gateway
        .services()
        .reject_success
        .store(true, Ordering::SeqCst);
    gateway
        .services()
        .upstream
        .push(Script::Reply(200, vec![chunk("done")]));
    assert!(matches!(
        call(&gateway, None, "gpt"),
        Err(GatewayError::Upstream)
    ));
    gateway.services().threads.join();
    released_without_charge(&gateway);
    assert_eq!(gateway.services().upstream.calls(), 1);
}

#[test]
fn t05_t08_unverified_usage_remains_pending_without_a_charge_receipt() {
    for data in [
        vec!["usage:3,0,1001"],
        vec!["usage:4,0,1"],
        vec!["usage:1,0,18446744073709551615"],
        vec!["usage:1,0,0"],
        vec!["usage:0,0,1"],
        vec!["usage:1,1,1"],
        vec!["usage:2,0,2", "usage:2,0,2"],
        vec!["usage:2,0,2", "garbled"],
        vec!["generated:1,0,2"],
        vec![],
    ] {
        let gateway = local();
        streaming(&gateway);
        let steps = data.into_iter().chain(["done"]).map(chunk).collect();
        let (_, chunks, broken) = run(&gateway, Script::Reply(200, steps));
        assert!(broken);
        assert!(!chunks.iter().any(|s| s.contains("done")));
        pending(&gateway, 0);
    }
}

#[test]
fn t08_feed_error_blocks_charging_even_if_a_faulty_meter_returns_valid_usage() {
    let gateway = local();
    streaming(&gateway);
    let steps = vec![
        chunk("usage:2,0,5"),
        chunk("nonsticky-feed-error"),
        chunk("done"),
    ];
    let (_, chunks, broken) = run(&gateway, Script::Reply(200, steps));
    pending(&gateway, 0);
    assert!(broken && chunks.is_empty());
}

#[test]
fn t08_confirmation_failure_does_not_trigger_background_settlement() {
    let gateway = local();
    gateway
        .services()
        .reject_receipt
        .store(true, Ordering::SeqCst);
    let (_, chunks, broken) = run(
        &gateway,
        Script::Reply(200, vec![chunk("usage:2,0,5"), chunk("done")]),
    );
    assert!(broken && chunks.is_empty());
    pending(&gateway, 1);
}

#[test]
fn t08_usage_without_clean_termination_releases_the_full_hold() {
    for steps in [
        vec![chunk("usage:2,0,5")],
        vec![chunk("usage:2,0,5"), chunk("done"), Step::Break],
        vec![chunk("a"), Step::Break],
    ] {
        let gateway = local();
        streaming(&gateway);
        let (_, chunks, broken) = run(&gateway, Script::Reply(200, steps));
        assert!(broken);
        assert!(!chunks.iter().any(|s| s.contains("done")));
        released_without_charge(&gateway);
        assert_eq!(gateway.services().confirmations.load(Ordering::SeqCst), 0);
    }
}

#[test]
fn t08_disconnect_stops_forwarding_without_estimate_or_charge() {
    let gateway = local();
    streaming(&gateway);
    let mut steps = vec![chunk("generated:2,0,3")];
    steps.extend((0..20).map(|_| chunk("output")));
    steps.extend([chunk("usage:2,0,3"), chunk("done")]);
    let count = steps.len();
    let services = gateway.services();
    services.upstream.push(Script::Reply(200, steps));
    let mut reply = call(&gateway, None, "gpt").unwrap();
    assert_eq!(
        block_on(reply.body.next_chunk()),
        Some(Ok(b"generated:2,0,3".to_vec()))
    );
    drop(reply);
    services.threads.join();
    assert!(services.upstream.read.load(Ordering::SeqCst) < count);
    assert_eq!(services.estimates.load(Ordering::SeqCst), 0);
    assert_eq!(services.confirmations.load(Ordering::SeqCst), 0);
    released_without_charge(&gateway);
}
