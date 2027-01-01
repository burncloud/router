use core::fmt::Debug;
use core::future::Future;
use std::sync::Arc;

use billing::errors::{BillingRejection, WalletError};
use billing::model::{HoldId, ModelUsage, PricingBasis, TokenUsage};
use billing::ports::{Pricing, Quoted, Wallet};
use identity::model::Principal;
use kernel::model::{ChannelId, CustomerType, ModelId, Money, RequestId, UnixMillis};
use kernel::ports::Clock;
use router::model::{NoResponse, UpstreamReply};
use router::ports::{Adapter, ByteStream, Upstream, UsageMeter};
use runtime::events::{
    ActualCost, ChannelFailed, ChannelFailure, Fault, MeterFailed, SettlementCapped, Shortfall,
    Stage, UsageUnreadable,
};
use runtime::ports::{PriceSource, Report, Spawn};

use crate::channel::{Message, Sender};
use crate::gateway::Services;
use crate::ratio::Watch;

type Meter<S> = <<S as Services>::Adapter as Adapter>::Meter;
type Prices<S> = <<S as Services>::Prices as PriceSource>::Prices;
type UpstreamBody<S> = <<S as Services>::Upstream as Upstream>::Body;

pub(crate) struct PricedCandidate<S: Services> {
    pub(crate) channel: ChannelId,
    pub(crate) upstream_model: ModelId,
    pub(crate) prices: Prices<S>,
}

pub(crate) struct Job<S: Services> {
    pub(crate) principal: Principal,
    pub(crate) request: RequestId,
    pub(crate) hold_id: HoldId,
    pub(crate) held: Money,
    pub(crate) model: ModelId,
    pub(crate) token_limit: TokenUsage,
    pub(crate) customer: CustomerType,
    pub(crate) at: UnixMillis,
    pub(crate) upstream_body: Vec<u8>,
    pub(crate) streaming: bool,
    pub(crate) meter: Meter<S>,
    pub(crate) candidates: Vec<PricedCandidate<S>>,
}

struct Forward {
    sender: Option<Sender>,
    terminal: Option<Vec<u8>>,
    broken: bool,
    disconnected: bool,
}

impl Forward {
    fn deliverable(&self) -> bool {
        !self.broken && self.sender.as_ref().is_some_and(|s| !s.is_closed())
    }

    fn new(sender: Sender) -> Self {
        Self {
            sender: Some(sender),
            terminal: None,
            broken: false,
            disconnected: false,
        }
    }

    async fn retain(&mut self, bytes: &[u8], limit: usize) {
        if self.sender.is_none() {
            return;
        }
        let tail = self.terminal.get_or_insert_with(Vec::new);
        if bytes.len() > limit.saturating_sub(tail.len()) {
            self.terminal = None;
            self.send(Message::Broken).await;
            self.sender = None;
            return;
        }
        tail.extend_from_slice(bytes);
    }

    async fn event_chunk(&mut self, mut bytes: Vec<u8>, pending: usize, limit: usize) {
        if self.sender.is_none() {
            return;
        }
        if pending >= bytes.len() {
            self.retain(&bytes, limit).await;
            return;
        }
        let fragment = bytes.split_off(bytes.len() - pending);
        if let Some(mut prefix) = self.terminal.take() {
            prefix.extend_from_slice(&bytes);
            bytes = prefix;
        }
        self.send(Message::Chunk(bytes)).await;
        if !fragment.is_empty() {
            self.retain(&fragment, limit).await;
        }
    }

    async fn complete(mut self) {
        if let Some(bytes) = self.terminal.take() {
            self.send(Message::Chunk(bytes)).await;
        }
        if self.broken {
            self.send(Message::Broken).await;
        }
    }

    async fn send(&mut self, message: Message) {
        if let Some(sender) = &mut self.sender {
            if sender.send(message).await.is_err() {
                self.disconnected = true;
                self.sender = None;
            }
        }
    }
}

fn report_exhausted<S: Services>(
    services: &S,
    principal: &Principal,
    request: &RequestId,
    attempts: u32,
    detail: String,
) {
    services.report().fault(&Fault {
        stage: Stage::Upstream,
        request: Some(request.clone()),
        account: Some(principal.account.clone()),
        attempts,
        detail,
    });
}

pub(crate) async fn relay<S: Services>(
    services: Arc<S>,
    watch: Arc<Watch>,
    job: Job<S>,
    sender: Sender,
) {
    let (services, watch) = (&*services, &*watch);
    let Job {
        principal,
        request,
        hold_id,
        model,
        mut meter,
        ..
    } = job;
    let prepaid = services.self_hosted(&model).then_some(job.token_limit);
    let mut forward = Forward::new(sender);
    let (mut reply, selected_prices) = match try_candidates(
        services,
        AttemptContext {
            principal: &principal,
            request: &request,
            hold: &hold_id,
            model: &model,
            customer: job.customer,
            at: job.at,
        },
        &job.upstream_body,
        job.streaming,
        job.candidates,
    )
    .await
    {
        AttemptResult::Selected { reply, prices } => (reply, Some(prices)),
        AttemptResult::ExhaustedRetryable(reply) => (reply, None),
        AttemptResult::ExhaustedNoResponse { attempts, detail } => {
            let called = detail.is_some();
            if let Some(detail) = detail {
                report_exhausted(services, &principal, &request, attempts, detail);
            }
            release(services, &principal, &request, &hold_id).await;
            forward.send(Message::Failed).await;
            if called {
                count(services, watch, false, services.clock().now());
            }
            return;
        }
    };
    let success = (200..300).contains(&reply.status);
    if !success {
        release(services, &principal, &request, &hold_id).await;
    }
    let local = prepaid.is_some();
    let (rejected, finished, meter_failed) = stream_reply(
        services,
        &mut reply,
        &mut meter,
        &mut forward,
        success,
        local,
    )
    .await;
    let Some(prices) = selected_prices.filter(|_| success) else {
        count(services, watch, false, services.clock().now());
        return;
    };
    let (tokens, ended, estimated) = finish_reading(
        services,
        &principal,
        &request,
        &mut forward,
        meter,
        finished,
        rejected,
    );
    let output = tokens.filter(|_| !estimated).map(|t| t.output_tokens);
    let sample = services.observe_response(prices.version(), &reply.body, finished, output);
    drop(reply);
    finish_success(
        services,
        watch,
        &principal,
        &request,
        &hold_id,
        job.held,
        SuccessOutcome {
            forward,
            prepaid,
            model,
            customer: job.customer,
            at: job.at,
            prices,
            tokens,
            estimated,
            ended: ended && !(local && rejected),
            meter_failed,
        },
    )
    .await;
    sample.await;
}

async fn stream_reply<S: Services>(
    services: &S,
    reply: &mut UpstreamReply<UpstreamBody<S>>,
    meter: &mut Meter<S>,
    forward: &mut Forward,
    success: bool,
    prepaid: bool,
) -> (bool, bool, bool) {
    if success && services.reject_response(&reply.body) {
        forward.send(Message::Failed).await;
        return (true, false, true);
    }
    forward.send(Message::Head(reply.status)).await;
    let (finished, failed) =
        stream_body(services, &mut reply.body, meter, forward, success, prepaid).await;
    if success && services.reject_response(&reply.body) {
        forward.terminal = None;
        forward.broken = true;
        return (true, finished, true);
    }
    (false, finished, failed)
}

fn finish_reading<S: Services>(
    services: &S,
    principal: &Principal,
    request: &RequestId,
    forward: &mut Forward,
    meter: Meter<S>,
    finished: bool,
    rejected: bool,
) -> (Option<TokenUsage>, bool, bool) {
    if rejected {
        return (None, true, false);
    }
    let ended = finished && meter.ended();
    let disconnected =
        forward.disconnected || forward.sender.as_ref().is_some_and(Sender::is_closed);
    let fallback = disconnected
        .then(|| meter.generated_usage())
        .flatten()
        .filter(|t| t.cached_input_tokens == 0 && t.output_tokens > 0);
    let measured = meter.finish().ok();
    let estimated = measured.is_none() && fallback.is_some();
    let tokens = measured.or(fallback);
    if tokens.is_some_and(|values| !services.accepts_readings(values)) {
        fault(
            services,
            Stage::Settle,
            principal,
            request,
            1,
            &"reason=meter_count_overflow",
        );
        forward.terminal = None;
        forward.broken = true;
        return (None, true, false);
    }
    (tokens, ended, estimated)
}

enum AttemptResult<S: Services> {
    Selected {
        reply: UpstreamReply<UpstreamBody<S>>,
        prices: Prices<S>,
    },
    ExhaustedRetryable(UpstreamReply<UpstreamBody<S>>),
    ExhaustedNoResponse {
        attempts: u32,
        detail: Option<String>,
    },
}

struct AttemptContext<'a> {
    principal: &'a Principal,
    request: &'a RequestId,
    hold: &'a HoldId,
    model: &'a ModelId,
    customer: CustomerType,
    at: UnixMillis,
}

async fn try_candidates<S: Services>(
    services: &S,
    context: AttemptContext<'_>,
    upstream_body: &[u8],
    streaming: bool,
    candidates: Vec<PricedCandidate<S>>,
) -> AttemptResult<S> {
    let AttemptContext {
        principal,
        request,
        hold,
        model,
        customer,
        at,
    } = context;
    let mut last_retryable: Option<UpstreamReply<UpstreamBody<S>>> = None;
    let mut no_response_attempts: u32 = 0;
    let mut last_no_response: Option<String> = None;
    for candidate in candidates {
        let Ok(rewritten) = services
            .adapter()
            .rewrite_model(upstream_body, &candidate.upstream_model)
        else {
            let msg = format!(
                "reason=rewrite_model_failed channel={} model={}",
                candidate.channel.0, model.0
            );
            fault(services, Stage::Upstream, principal, request, 1, &msg);
            continue;
        };
        let basis = pricing_basis(candidate.prices.version(), customer, at);
        let attempt = crate::Dispatch {
            account: &principal.account,
            request,
            hold,
            channel: &candidate.channel,
            basis: &basis,
            upstream_model: &candidate.upstream_model,
        };
        let Some(result) = services
            .dispatch_available(attempt, rewritten, streaming)
            .await
        else {
            continue;
        };
        match result {
            Err(crate::DispatchError::Storage) => {
                fault(
                    services,
                    Stage::Upstream,
                    principal,
                    request,
                    1,
                    &"dispatch record unavailable",
                );
                return AttemptResult::ExhaustedNoResponse {
                    attempts: no_response_attempts,
                    detail: last_no_response,
                };
            }
            Ok(reply) if reply.status == 429 || (500..600).contains(&reply.status) => {
                let failure = if reply.status == 429 {
                    ChannelFailure::RateLimited
                } else {
                    ChannelFailure::ServerError
                };
                services.report().channel_failed(&ChannelFailed {
                    request: request.clone(),
                    channel: candidate.channel,
                    failure,
                    at: services.clock().now(),
                });
                last_retryable = Some(reply);
            }
            Ok(reply) => {
                return AttemptResult::Selected {
                    reply,
                    prices: candidate.prices,
                };
            }
            Err(crate::DispatchError::Upstream(error)) => {
                let failure = match services.upstream().no_response(&error) {
                    NoResponse::ConnectFailed => ChannelFailure::ConnectFailed,
                    NoResponse::TimedOut => ChannelFailure::TimedOut,
                };
                services.report().channel_failed(&ChannelFailed {
                    request: request.clone(),
                    channel: candidate.channel,
                    failure,
                    at: services.clock().now(),
                });
                no_response_attempts = no_response_attempts.saturating_add(1);
                last_no_response = Some(format!("{error:?}"));
            }
        }
    }
    if let Some(reply) = last_retryable {
        AttemptResult::ExhaustedRetryable(reply)
    } else {
        AttemptResult::ExhaustedNoResponse {
            attempts: no_response_attempts,
            detail: last_no_response,
        }
    }
}

async fn stream_body<S: Services>(
    services: &S,
    body: &mut UpstreamBody<S>,
    meter: &mut Meter<S>,
    forward: &mut Forward,
    meter_body: bool,
    prepaid: bool,
) -> (bool, bool) {
    let mut meter_failed = false;
    loop {
        if prepaid && !forward.deliverable() {
            return (false, meter_failed);
        }
        let chunk = match body.next_chunk().await {
            Some(Ok(bytes)) => Some(bytes),
            Some(Err(_)) => None,
            None => return (true, meter_failed),
        };
        let Some(bytes) = chunk else {
            if meter_body {
                forward.broken = true;
            } else {
                forward.send(Message::Broken).await;
            }
            return (false, meter_failed);
        };
        if meter_body {
            meter_failed |= meter.feed(&bytes).is_err();
            services.observe_chunk(body, meter);
            if let Some(limit) = services.response_tail_limit(meter) {
                forward.retain(&bytes, limit).await;
                continue;
            }
            if let Some((pending, limit)) = services.pending_event(meter) {
                forward.event_chunk(bytes, pending, limit).await;
                continue;
            }
        }
        forward.send(Message::Chunk(bytes)).await;
    }
}

struct SuccessOutcome<S: Services> {
    forward: Forward,
    prepaid: Option<TokenUsage>,
    model: ModelId,
    customer: CustomerType,
    at: UnixMillis,
    prices: Prices<S>,
    tokens: Option<TokenUsage>,
    estimated: bool,
    ended: bool,
    meter_failed: bool,
}

fn within_authorization(
    limit: TokenUsage,
    reading: Option<TokenUsage>,
    held: Money,
    actual: Option<Money>,
) -> bool {
    reading.is_some_and(|t| {
        t.cached_input_tokens == 0
            && (1..=limit.input_tokens).contains(&t.input_tokens)
            && (1..=limit.output_tokens).contains(&t.output_tokens)
    }) && actual.is_some_and(|cost| {
        cost.currency == held.currency
            && (1..=held.minor_units).contains(&cost.minor_units)
            && i64::try_from(cost.minor_units).is_ok()
    })
}

async fn suspend<S: Services>(
    services: &S,
    watch: &Watch,
    principal: &Principal,
    request: &RequestId,
    hold_id: &HoldId,
    held: Money,
    basis: &PricingBasis,
) -> bool {
    let saved = services
        .suspend_unreadable(&principal.account, request, hold_id, basis)
        .await;
    if let Err(error) = &saved {
        fault(services, Stage::Settle, principal, request, 1, error);
    }
    let at = services.clock().now();
    services.report().usage_unreadable(&UsageUnreadable {
        request: request.clone(),
        account: principal.account.clone(),
        key: principal.key.clone(),
        held,
        at,
    });
    count(services, watch, true, at);
    saved.is_ok()
}

async fn finish_success<S: Services>(
    services: &S,
    watch: &Watch,
    principal: &Principal,
    request: &RequestId,
    hold_id: &HoldId,
    held: Money,
    outcome: SuccessOutcome<S>,
) {
    let mut forward = outcome.forward;
    let prepaid = outcome.prepaid;
    let tokens = outcome.tokens;
    let estimated = outcome.estimated;
    let basis = pricing_basis(outcome.prices.version(), outcome.customer, outcome.at);
    let actual = tokens.and_then(|t| {
        outcome
            .prices
            .price(&ModelUsage::new(outcome.model, t))
            .ok()
    });
    let mut settled_tokens = tokens;
    let mut pending = outcome.ended || estimated;
    if let Some(limit) = prepaid {
        pending = outcome.ended && forward.deliverable();
        if !pending
            || estimated
            || outcome.meter_failed
            || !within_authorization(limit, tokens, held, actual)
        {
            settled_tokens = None;
            forward.terminal = None;
            forward.broken = true;
            let reason = if pending {
                "reason=unverified_local_charge"
            } else {
                "reason=incomplete_local_delivery"
            };
            fault(services, Stage::Settle, principal, request, 1, &reason);
        }
    } else if let Some(reading) = tokens.filter(|_| estimated) {
        if !actual.is_some_and(|cost| {
            cost.currency == held.currency && cost.minor_units <= held.minor_units
        }) || services
            .record_estimate(&principal.account, request, hold_id, &basis, reading)
            .await
            .is_err()
        {
            let reason = "reason=unverified_estimate";
            fault(services, Stage::Settle, principal, request, 1, &reason);
            settled_tokens = None;
        }
    }
    match settled_tokens {
        Some(tokens) => {
            let amount = billable_amount(services, principal, request, held, actual);
            match services
                .confirm_metered_delivery(
                    &principal.account,
                    request,
                    hold_id,
                    amount,
                    &basis,
                    tokens,
                )
                .await
            {
                Ok(()) => forward.complete().await,
                Err(e) => {
                    fault(services, Stage::Settle, principal, request, 1, &e);
                    forward.send(Message::Broken).await;
                    drop(forward);
                    if prepaid.is_some() {
                        suspend(services, watch, principal, request, hold_id, held, &basis).await;
                        return;
                    }
                }
            }
            settle(services, principal, request, hold_id, amount, &basis).await;
            count(services, watch, false, services.clock().now());
        }
        None if pending => {
            if suspend(services, watch, principal, request, hold_id, held, &basis).await {
                forward.complete().await;
            } else {
                forward.send(Message::Broken).await;
            }
        }
        None => {
            forward.complete().await;
            if outcome.meter_failed {
                services.report().meter_failed(&MeterFailed {
                    request: request.clone(),
                    account: principal.account.clone(),
                    key: principal.key.clone(),
                    held,
                    at: services.clock().now(),
                });
            }
            release(services, principal, request, hold_id).await;
            count(services, watch, false, services.clock().now());
        }
    }
}

fn count<S: Services>(services: &S, watch: &Watch, unreadable: bool, at: UnixMillis) {
    if let Some(event) = watch.record(unreadable, at) {
        services.report().usage_unreadable_ratio(&event);
    }
}

fn fault<S: Services>(
    services: &S,
    stage: Stage,
    principal: &Principal,
    request: &RequestId,
    attempts: u32,
    detail: &dyn Debug,
) {
    services.report().fault(&Fault {
        stage,
        request: Some(request.clone()),
        account: Some(principal.account.clone()),
        attempts,
        detail: format!("{detail:?}"),
    });
}

fn capped(held: Money, actual: Option<Money>) -> Option<(ActualCost, Shortfall)> {
    match actual {
        Some(actual) if actual.currency != held.currency => {
            Some((ActualCost::Priced(actual), Shortfall::CurrencyMismatch))
        }
        Some(actual) if i64::try_from(actual.minor_units).is_ok() => None,
        Some(actual) => actual
            .minor_units
            .checked_sub(held.minor_units)
            .map(|shortfall| (ActualCost::Priced(actual), Shortfall::Minor(shortfall))),
        None => Some((ActualCost::Overflow, Shortfall::Overflow)),
    }
}

fn pricing_basis(
    version: &billing::model::SellingPriceVersion,
    customer: CustomerType,
    at: UnixMillis,
) -> PricingBasis {
    PricingBasis::new(
        version.channel.clone(),
        version.model.clone(),
        version.id.clone(),
        version.cost,
        version.selling,
        customer,
        at,
    )
}

fn billable_amount<S: Services>(
    services: &S,
    principal: &Principal,
    request: &RequestId,
    held: Money,
    actual: Option<Money>,
) -> Money {
    match (actual, capped(held, actual)) {
        (_, Some((cost, shortfall))) => {
            services.report().settlement_capped(
                &SettlementCapped {
                    request: request.clone(),
                    account: principal.account.clone(),
                    key: principal.key.clone(),
                    held,
                    actual: cost,
                    at: services.clock().now(),
                },
                shortfall,
            );
            held
        }
        (Some(actual), None) => actual,
        (None, None) => held,
    }
}

async fn settle<S: Services>(
    services: &S,
    principal: &Principal,
    request: &RequestId,
    hold_id: &HoldId,
    amount: Money,
    basis: &PricingBasis,
) {
    let wallet = services.wallet();
    retry(
        services,
        Stage::Settle,
        principal,
        request,
        BillingRejection::AlreadySettled,
        || wallet.settle(&principal.account, request, hold_id, amount, basis),
    )
    .await;
}

async fn release<S: Services>(
    services: &S,
    principal: &Principal,
    request: &RequestId,
    hold_id: &HoldId,
) {
    let wallet = services.wallet();
    retry(
        services,
        Stage::Release,
        principal,
        request,
        BillingRejection::AlreadyReleased,
        || wallet.release(&principal.account, request, hold_id),
    )
    .await;
}

async fn retry<S, F, Fut, E>(
    services: &S,
    stage: Stage,
    principal: &Principal,
    request: &RequestId,
    accepted: BillingRejection,
    mut attempt: F,
) where
    S: Services,
    F: FnMut() -> Fut + Send,
    Fut: Future<Output = Result<(), WalletError<E>>> + Send,
    E: Debug,
{
    let config = services.config();
    let mut attempts = 1;
    loop {
        match attempt().await {
            Ok(()) => return,
            Err(WalletError::Rejected(rejection)) if attempts > 1 && rejection == accepted => {
                return;
            }
            Err(WalletError::Rejected(rejection)) => {
                fault(services, stage, principal, request, attempts, &rejection);
                return;
            }
            Err(WalletError::Storage(error)) if attempts >= config.settle_attempts.get() => {
                fault(services, stage, principal, request, attempts, &error);
                return;
            }
            Err(WalletError::Storage(_)) => {
                attempts += 1;
                services.spawner().sleep(config.retry_delay).await;
            }
            Err(error) => {
                fault(services, stage, principal, request, attempts, &error);
                return;
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use kernel::model::{Currency, Money};
    use runtime::events::ActualCost;

    use super::capped;
    use runtime::events::Shortfall;

    fn ready<F: core::future::Future>(future: F) -> F::Output {
        use core::task::{Context, Poll, Waker};
        let mut future = core::pin::pin!(future);
        match future
            .as_mut()
            .poll(&mut Context::from_waker(Waker::noop()))
        {
            Poll::Ready(output) => output,
            Poll::Pending => panic!("unexpected back pressure"),
        }
    }

    fn pipe() -> (super::Forward, crate::channel::Receiver) {
        let (sender, receiver) = crate::channel::channel(core::num::NonZeroUsize::MIN);
        let forward = super::Forward::new(sender);
        (forward, receiver)
    }

    #[test]
    fn exact_tail_limit_delivers_after_confirmation_and_excess_interrupts() {
        use super::Message;
        let (mut forward, mut receiver) = pipe();
        ready(forward.retain(b"abc", 4));
        ready(forward.retain(b"d", 4));
        ready(forward.complete());
        assert_eq!(
            ready(receiver.recv()),
            Some(Message::Chunk(b"abcd".to_vec()))
        );
        assert_eq!(ready(receiver.recv()), None);
        let (mut forward, mut receiver) = pipe();
        ready(forward.retain(b"abc", 4));
        ready(forward.retain(b"de", 4));
        ready(forward.retain(b"f", 4));
        ready(forward.complete());
        assert_eq!(ready(receiver.recv()), Some(Message::Broken));
        assert_eq!(ready(receiver.recv()), None);
    }

    #[test]
    fn ordinary_events_flush_in_order_before_a_split_usage_event() {
        use super::Message;
        let (mut forward, mut receiver) = pipe();
        ready(forward.event_chunk(b"first".to_vec(), 5, 20));
        ready(forward.event_chunk(b" end\n\nusage".to_vec(), 5, 20));
        assert_eq!(
            ready(receiver.recv()),
            Some(Message::Chunk(b"first end\n\n".to_vec()))
        );
        ready(forward.retain(b" end", 20));
        ready(forward.complete());
        assert_eq!(
            ready(receiver.recv()),
            Some(Message::Chunk(b"usage end".to_vec()))
        );
        assert_eq!(ready(receiver.recv()), None);
    }

    fn money(currency: Currency, minor_units: u64) -> Money {
        Money::new(currency, minor_units)
    }

    #[test]
    fn t05_local_pricing_errors_never_fall_back_to_the_held_amount() {
        let limit = super::TokenUsage::new(3, 0, 10);
        let held = money(Currency::Usd, 50);
        for actual in [
            None,
            Some(money(Currency::Cny, 30)),
            Some(money(Currency::Usd, 51)),
            Some(money(Currency::Usd, 0)),
        ] {
            assert!(!super::within_authorization(
                limit,
                Some(limit),
                held,
                actual
            ));
        }
    }

    #[test]
    fn capping_compares_within_one_currency() {
        let held = money(Currency::Usd, 10);
        assert_eq!(capped(held, Some(money(Currency::Usd, 10))), None);
        assert_eq!(capped(held, Some(money(Currency::Usd, 3))), None);
        assert_eq!(capped(held, Some(money(Currency::Usd, 11))), None);
        let last = i64::MAX.unsigned_abs();
        assert_eq!(capped(held, Some(money(Currency::Usd, last))), None);
        let beyond = money(Currency::Usd, last + 1);
        assert_eq!(
            capped(held, Some(beyond)),
            Some((ActualCost::Priced(beyond), Shortfall::Minor(last - 9)))
        );
        assert_eq!(
            capped(held, Some(money(Currency::Cny, 3))),
            Some((
                ActualCost::Priced(money(Currency::Cny, 3)),
                Shortfall::CurrencyMismatch
            ))
        );
        assert_eq!(
            capped(held, None),
            Some((ActualCost::Overflow, Shortfall::Overflow))
        );
    }
}
