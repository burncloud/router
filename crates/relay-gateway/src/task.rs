use core::fmt::Debug;
use core::future::Future;
use std::sync::Arc;

use billing::errors::{BillingRejection, WalletError};
use billing::model::{HoldId, ModelUsage, PricingBasis};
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
}

impl Forward {
    async fn complete(mut self) {
        if let Some(bytes) = self.terminal.take() {
            self.send(Message::Chunk(bytes)).await;
        }
    }

    async fn send(&mut self, message: Message) {
        if let Some(sender) = &mut self.sender {
            if sender.send(message).await.is_err() {
                self.sender = None;
            }
        }
    }
}

pub(crate) async fn relay<S: Services>(
    services: Arc<S>,
    watch: Arc<Watch>,
    job: Job<S>,
    sender: Sender,
) {
    let services = &*services;
    let watch = &*watch;
    let Job {
        principal,
        request,
        hold_id,
        held,
        model,
        customer,
        at,
        upstream_body,
        streaming,
        mut meter,
        candidates,
    } = job;
    let mut forward = Forward {
        sender: Some(sender),
        terminal: None,
    };
    let (reply, selected_prices) = match try_candidates(
        services,
        &principal,
        &request,
        &model,
        &upstream_body,
        streaming,
        candidates,
    )
    .await
    {
        AttemptResult::Selected { reply, prices } => (reply, Some(prices)),
        AttemptResult::ExhaustedRetryable(reply) => (reply, None),
        AttemptResult::ExhaustedNoResponse { attempts, detail } => {
            let called = detail.is_some();
            if let Some(detail) = detail {
                services.report().fault(&Fault {
                    stage: Stage::Upstream,
                    request: Some(request.clone()),
                    account: Some(principal.account.clone()),
                    attempts,
                    detail,
                });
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
    forward.send(Message::Head(reply.status)).await;
    let mut body = reply.body;
    let (finished, meter_failed) =
        stream_body(&mut body, &mut meter, &mut forward, success, streaming).await;
    let Some(prices) = selected_prices.filter(|_| success) else {
        count(services, watch, false, services.clock().now());
        return;
    };
    finish_success(
        services,
        watch,
        &principal,
        &request,
        &hold_id,
        held,
        SuccessOutcome {
            forward,
            model,
            customer,
            at,
            prices,
            meter,
            finished,
            meter_failed,
        },
    )
    .await;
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

async fn try_candidates<S: Services>(
    services: &S,
    principal: &Principal,
    request: &RequestId,
    model: &ModelId,
    upstream_body: &[u8],
    streaming: bool,
    candidates: Vec<PricedCandidate<S>>,
) -> AttemptResult<S> {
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
        match services
            .upstream()
            .call(&candidate.channel, rewritten, streaming)
            .await
        {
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
            Err(error) => {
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

async fn stream_body<B, M>(
    body: &mut B,
    meter: &mut M,
    forward: &mut Forward,
    meter_body: bool,
    streaming: bool,
) -> (bool, bool)
where
    B: ByteStream,
    M: UsageMeter,
{
    let mut meter_failed = false;
    let finished = loop {
        let chunk = match body.next_chunk().await {
            Some(Ok(bytes)) => Some(bytes),
            Some(Err(_)) => None,
            None => break true,
        };
        if let Some(previous) = forward.terminal.take() {
            forward.send(Message::Chunk(previous)).await;
        }
        let Some(bytes) = chunk else {
            forward.send(Message::Broken).await;
            break false;
        };
        if meter_body {
            meter_failed |= meter.feed(&bytes).is_err();
            if !streaming || meter.ended() {
                forward.terminal = Some(bytes);
                continue;
            }
        }
        forward.send(Message::Chunk(bytes)).await;
    };
    (finished, meter_failed)
}

struct SuccessOutcome<S: Services> {
    forward: Forward,
    model: ModelId,
    customer: CustomerType,
    at: UnixMillis,
    prices: Prices<S>,
    meter: Meter<S>,
    finished: bool,
    meter_failed: bool,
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
    let SuccessOutcome {
        mut forward,
        model,
        customer,
        at,
        prices,
        meter,
        finished,
        meter_failed,
    } = outcome;
    let ended = finished && meter.ended();
    match meter.finish().ok() {
        Some(tokens) => {
            let actual = prices.price(&ModelUsage { model, tokens }).ok();
            let basis = pricing_basis(prices.version(), customer, at);
            let amount = billable_amount(services, principal, request, held, actual);
            match services
                .confirm_delivery(&principal.account, request, hold_id, amount, &basis)
                .await
            {
                Ok(()) => forward.complete().await,
                Err(e) => {
                    fault(services, Stage::Settle, principal, request, 1, &e);
                    forward.send(Message::Broken).await;
                    drop(forward);
                }
            }
            settle(services, principal, request, hold_id, amount, &basis).await;
            count(services, watch, false, services.clock().now());
        }
        None if ended => {
            forward.complete().await;
            let at = services.clock().now();
            services.report().usage_unreadable(&UsageUnreadable {
                request: request.clone(),
                account: principal.account.clone(),
                key: principal.key.clone(),
                held,
                at,
            });
            count(services, watch, true, at);
        }
        None => {
            forward.complete().await;
            if meter_failed {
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
    PricingBasis {
        channel: version.channel.clone(),
        model: version.model.clone(),
        price: version.id.clone(),
        cost: version.cost,
        selling: version.selling,
        customer,
        at,
    }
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
        }
    }
}

#[cfg(test)]
mod tests {
    use kernel::model::{Currency, Money};
    use runtime::events::ActualCost;

    use super::capped;
    use runtime::events::Shortfall;

    fn money(currency: Currency, minor_units: u64) -> Money {
        Money {
            currency,
            minor_units,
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
