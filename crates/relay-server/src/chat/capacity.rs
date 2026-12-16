//! 渠道准入以实际派发请求次数为单位，独立于客户钱包。仅在有确定结果时归还并发位。

use std::cell::RefCell;
use std::future::Future;
use std::sync::Arc;

use crate::billing::Binding;
use channel_registry::capacity::{Blocked, Control, Error, Request, State};
use kernel::model::{AccountId, ChannelId, RequestId};
use relay_gateway::{CandidateRoute, Dispatch, Fault, Report};
use relay_http::{ResponseBody, UpstreamError};
use router::model::UpstreamReply;
use runtime::events::Stage;

const RESERVATION_MS: i64 = 30_000;
#[derive(Debug)]
pub(super) enum Failure {
    Unavailable,
    Storage,
}

pub(super) struct Permit {
    control: Control,
    id: Request,
    binding: Option<Binding>,
}

tokio::task_local! {
    static ACTIVE: RefCell<Option<Permit>>;
    static COMPLETED: RefCell<Option<(Request, Binding)>>;
}

pub(super) async fn scope(task: impl Future<Output = ()>) {
    COMPLETED
        .scope(RefCell::new(None), ACTIVE.scope(RefCell::new(None), task))
        .await;
}

pub(crate) fn completed_trace(
    account: &AccountId,
    request: &RequestId,
    hold: &::billing::model::HoldId,
    channel: &ChannelId,
) -> Option<String> {
    COMPLETED
        .try_with(|slot| {
            let guard = slot.borrow();
            let (id, binding) = guard.as_ref()?;
            (id.channel == *channel
                && id.customer == account.0
                && id.request == request.0
                && binding.hold == hold.0)
                .then(|| binding.trace.clone())
        })
        .ok()
        .flatten()
}

pub(super) async fn available(
    control: Option<&Control>,
    routes: Vec<CandidateRoute>,
) -> Result<Vec<CandidateRoute>, String> {
    let Some(control) = control else {
        return Ok(routes);
    };
    let mut eligible = Vec::new();
    for route in routes {
        match control.status(&route.channel).await {
            Ok(status) if status.blocked.is_none() => eligible.push(route),
            Ok(_) | Err(Error::Missing) => (),
            Err(e) => return Err(format!("reason=capacity_unavailable:{e:?}")),
        }
    }
    Ok(eligible)
}

impl Permit {
    async fn reserve(&self) -> Result<(), Error> {
        if !matches!(ACTIVE.try_with(|slot| slot.borrow().is_none()), Ok(true)) {
            return Err(Error::Transition);
        }
        let status = self.control.status(&self.id.channel).await?;
        let deadline = status
            .observed_ms
            .checked_add(RESERVATION_MS)
            .ok_or(Error::Invalid)?;
        if self.control.reserve(&self.id, 1, deadline).await? != State::Pending {
            return Err(Error::Transition);
        }
        Ok(())
    }

    fn fault(&self, report: &impl Report, reason: &str) {
        report.fault(&Fault {
            request: Some(RequestId::new(self.id.request.clone())),
            account: Some(AccountId::new(self.id.customer.clone())),
            stage: Stage::Upstream,
            attempts: 1,
            detail: format!("reason={reason} channel={}", self.id.channel.0),
        });
    }

    async fn cancel(&self, report: &impl Report) {
        if self.control.release(&self.id).await.is_err() {
            self.fault(report, "capacity_cancel_unconfirmed");
        }
    }

    async fn complete(&self, report: &impl Report, used: i64) {
        let result = match &self.binding {
            Some(binding) => binding.finish(&self.id, used).await,
            None => self.control.settle(&self.id, used).await.map(drop),
        };
        if result.is_err() {
            self.fault(report, "capacity_settlement_unconfirmed");
        }
    }

    pub(super) async fn response(
        self,
        reply: &Result<UpstreamReply<ResponseBody>, UpstreamError>,
        report: &impl Report,
    ) {
        match reply {
            Ok(reply) if reply.body.local_rejection() => self.complete(report, 0).await,
            Ok(reply) if (200..300).contains(&reply.status) => {
                if ACTIVE.try_with(|slot| slot.replace(Some(self))).is_err() {
                    report.fault(&Fault {
                        request: None,
                        account: None,
                        stage: Stage::Upstream,
                        attempts: 1,
                        detail: "reason=capacity_scope_unavailable".into(),
                    });
                }
            }
            Ok(_) => self.complete(report, 1).await,
            Err(
                UpstreamError::UnknownChannel
                | UpstreamError::BeforeSendTimeout
                | UpstreamError::Connect(_),
            ) => {
                self.complete(report, 0).await;
            }
            Err(_) => self.fault(report, "capacity_dispatch_uncertain"),
        }
    }
}

type Recorded = Option<(relay_http::HttpUpstream, Binding)>;
pub(super) async fn prepare(
    control: Option<&Control>,
    attempt: &Dispatch<'_>,
    report: &impl Report,
    record: impl Future<Output = Result<Recorded, String>>,
    live: impl FnOnce() -> bool,
) -> Result<(Recorded, Option<Permit>), Failure> {
    let Some(control) = control else {
        return record
            .await
            .map(|client| (client, None))
            .map_err(|_| Failure::Storage);
    };
    let mut permit = Permit {
        binding: None,
        control: control.clone(),
        id: Request {
            channel: attempt.channel.clone(),
            customer: attempt.account.0.clone(),
            request: attempt.request.0.clone(),
        },
    };
    match permit.reserve().await {
        Ok(()) => (),
        Err(Error::Blocked(Blocked::Full | Blocked::Exhausted)) => {
            return Err(Failure::Unavailable);
        }
        Err(reason) => {
            permit.fault(report, &format!("capacity_denied:{reason:?}"));
            return Err(Failure::Storage);
        }
    }
    let Ok(client) = record.await else {
        permit.cancel(report).await;
        return Err(Failure::Storage);
    };
    let started = match &client {
        Some((upstream, binding)) => {
            permit.binding = Some(binding.clone());
            binding
                .start(
                    control,
                    &permit.id,
                    upstream.usage_enabled(&permit.id.channel),
                )
                .await
        }
        None => control.start(&permit.id).await,
    };
    if let Err(reason) = started {
        permit.fault(report, &format!("capacity_start_failed:{reason:?}"));
        permit.cancel(report).await;
        return Err(Failure::Storage);
    }
    if !live() {
        permit.fault(report, "capacity_lease_lost");
        permit.complete(report, 0).await;
        return Err(Failure::Storage);
    }
    Ok((client, Some(permit)))
}

pub(super) fn finish<R: Report>(
    report: Arc<R>,
    channel: &ChannelId,
    finished: bool,
) -> impl Future<Output = ()> + Send + 'static + use<R> {
    let permit = ACTIVE.try_with(RefCell::take).ok().flatten();
    let confirmed = finished && permit.as_ref().is_some_and(|p| &p.id.channel == channel);
    if let Some(p) = permit.as_ref().filter(|_| confirmed) {
        if let Some(binding) = &p.binding {
            let _ = COMPLETED.try_with(|slot| slot.replace(Some((p.id.clone(), binding.clone()))));
        }
    }
    async move {
        let Some(permit) = permit else { return };
        if confirmed {
            permit.complete(report.as_ref(), 1).await;
        } else {
            permit.fault(report.as_ref(), "capacity_response_uncertain");
        }
    }
}

#[cfg(test)]
pub(crate) async fn with_completed_dispatch<F: Future>(
    id: Request,
    binding: Binding,
    task: F,
) -> F::Output {
    COMPLETED
        .scope(RefCell::new(Some((id, binding))), task)
        .await
}

#[tokio::test]
async fn completed_trace_is_scoped_to_the_exact_dispatch() {
    use crate::fixtures;
    let account = fixtures::account("a");
    let request = fixtures::request("r");
    let hold = fixtures::hold("h");
    let channel = fixtures::channel("c");
    let id = Request {
        channel: channel.clone(),
        customer: account.0.clone(),
        request: request.0.clone(),
    };
    let proof = Binding::test_binding("trace", &hold.0);
    let read = || completed_trace(&account, &request, &hold, &channel);
    assert!(read().is_none());
    COMPLETED
        .scope(RefCell::new(Some((id, proof))), async {
            assert_eq!(read().as_deref(), Some("trace"));
            assert!(completed_trace(&fixtures::account("b"), &request, &hold, &channel).is_none());
            assert!(completed_trace(&account, &fixtures::request("s"), &hold, &channel).is_none());
            assert!(completed_trace(&account, &request, &fixtures::hold("i"), &channel).is_none());
            assert!(completed_trace(&account, &request, &hold, &fixtures::channel("d")).is_none());
        })
        .await;
    assert!(read().is_none());
}
