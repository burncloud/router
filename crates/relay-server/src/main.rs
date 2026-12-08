#![forbid(unsafe_code)]
#![deny(warnings)]
use std::env;
use std::io;
use std::path::PathBuf;
use std::process::ExitCode;
use std::sync::Arc;
use std::{future::Future, pin::pin, time::Duration};

use relay_gateway::RelayGateway;
use relay_openai::OpenAiChat;
use relay_server::chat::{ChatServices, NoLimitReport, StderrReport};
use relay_server::{billing, catalog, identity, pricing, ModelConfig};
use relay_server::{Bound, Config, ConfigError, ServeError};
use tokio::runtime::Builder;
#[cfg(unix)]
use tokio::signal::unix::{signal, SignalKind};
use tokio::sync::oneshot;
const LEASE_LOSS_DRAIN: Duration = Duration::from_secs(5);
const SHUTDOWN_DRAIN: Duration = Duration::from_secs(30);
type LostRx = oneshot::Receiver<Result<(), billing::BillingError>>;
fn main() -> ExitCode {
    match run() {
        Ok(()) => ExitCode::SUCCESS,
        Err(error) => {
            eprintln!("{error}");
            ExitCode::from(1 + u8::from(matches!(error, MainError::Usage)))
        }
    }
}
fn run() -> Result<(), MainError> {
    let path = config_path()?;
    let config = Config::load(&path).map_err(MainError::Config)?;
    let runtime = Builder::new_multi_thread()
        .enable_io()
        .enable_time()
        .build()
        .map_err(MainError::Runtime)?;
    let res = runtime.block_on(listen(config));
    if res.is_err() {
        runtime.shutdown_background();
    }
    res
}
fn config_path() -> Result<PathBuf, MainError> {
    let mut args = env::args_os().skip(1);
    let Some(path) = args.next() else {
        return Err(MainError::Usage);
    };
    if args.next().is_some() {
        return Err(MainError::Usage);
    }
    Ok(PathBuf::from(path))
}
fn ie<E: std::error::Error + 'static>(err: E) -> MainError {
    MainError::Init(Box::new(err))
}
async fn listen(config: Config) -> Result<(), MainError> {
    #[cfg(unix)]
    let mut terminate = signal(SignalKind::terminate()).map_err(MainError::Signal)?;
    #[cfg(unix)]
    let mut interrupt = signal(SignalKind::interrupt()).map_err(MainError::Signal)?;
    #[cfg(windows)]
    let mut ctrl_c = tokio::signal::windows::ctrl_c().map_err(MainError::Signal)?;
    let chat = if let Some((db, up)) = config.database().zip(config.upstream()) {
        let lock = billing::InstanceLock::try_acquire(db.url(), billing::InstanceLock::DEFAULT_TTL)
            .await
            .map_err(ie)?
            .ok_or_else(|| ie(io::Error::other("billing instance lease already held")))?;
        let fenced = lock.connect_wallet().await.map_err(ie)?;
        let (active, wl) = (billing::ActiveHolds::default(), fenced.wallet());
        let w2 = Arc::clone(&wl);
        let (ks, ct) = identity::connect_with_customers(db.identity_url(), w2)
            .await
            .map_err(ie)?;
        let ks = Arc::new(ks);
        let (cat, list) = catalog::connect_pair(db.url()).await.map_err(ie)?;
        let rt = catalog::Routes::new(cat);
        let pr = pricing::connect(db.url()).await.map_err(ie)?;
        let lim = config.models().iter().map(ModelConfig::limit);
        let (ad, uc) = (
            OpenAiChat::new(lim).map_err(ie)?,
            up.channels_client(config.channels()).map_err(ie)?,
        );
        let rep = StderrReport::stderr();
        let svc = ChatServices::new(ks, wl, ad, uc, pr, NoLimitReport, rep.clone())
            .with_listings(list)
            .with_customer_types(ct)
            .with_active_holds(active.clone());
        let (tx, rx) = tokio::sync::oneshot::channel::<()>();
        let (clk, iv) = (
            billing::SystemClock,
            billing_postgres::DEFAULT_SCAN_INTERVAL,
        );
        let stop = async move { drop(rx.await) };
        let scan = billing::spawn_hold_scanner(fenced, active.clone(), clk, rep, iv, stop);
        Some((rt, RelayGateway::new(svc), lock, active, tx, scan))
    } else {
        None
    };
    let bound = Bound::bind(config.listen())
        .await
        .map_err(MainError::Serve)?;
    let admin = config.admin().cloned();
    let shutdown = async move {
        #[cfg(unix)]
        tokio::select! {
            _ = terminate.recv() => {}
            _ = interrupt.recv() => {}
        }
        #[cfg(windows)]
        let _pressed = ctrl_c.recv().await;
    };
    if let Some((r, g, lock, active, stop_tx, scan)) = chat {
        let (guard, (l_tx, l_rx)) = (lock.guard(), oneshot::channel());
        let (mut lost_rx, lock_task) = lock.watch(l_rx);
        let srv = |rx: oneshot::Receiver<()>| {
            bound.serve_chat(admin, r, g, async move { drop(rx.await) })
        };
        let gl = guard.wait_lost();
        let cfg = (&active, LEASE_LOSS_DRAIN, SHUTDOWN_DRAIN);
        let (res, saw_loss, lost) = serve_with_lease(srv, shutdown, gl, &mut lost_rx, cfg).await;
        let _ = stop_tx.send(());
        let _ = scan.await;
        let _ = l_tx.send(());
        let lres = lock_task.await.map_err(|e| ie(io::Error::other(e)));
        let lost = merge_lost(lost, &mut lost_rx).or_else(|| saw_loss.then_some(false));
        shutdown_outcome(res, lost, lres)
    } else {
        bound.serve(admin, shutdown).await.map_err(MainError::Serve)
    }
}
fn merge_lost(lost: Option<bool>, rx: &mut LostRx) -> Option<bool> {
    lost.or_else(|| rx.try_recv().ok().map(|r| r.is_ok()))
}
async fn abort_and_wait(active: &billing::ActiveHolds) {
    active.abort_all();
    let _ = tokio::time::timeout(Duration::from_secs(1), active.drain()).await;
}
async fn serve_with_lease<
    S: Future<Output = Result<(), ServeError>>,
    Sh: Future<Output = ()>,
    L: Future<Output = ()>,
>(
    serve: impl FnOnce(oneshot::Receiver<()>) -> S,
    shutdown: Sh,
    guard_lost: L,
    lost_rx: &mut LostRx,
    (active, limit, stop_limit): (&billing::ActiveHolds, Duration, Duration),
) -> (Result<(), ServeError>, bool, Option<bool>) {
    let (srv_tx, srv_rx) = oneshot::channel();
    let (mut srv_tx, mut stopping) = (Some(srv_tx), false);
    let (mut srv, mut shutdown, mut gl) = (pin!(serve(srv_rx)), pin!(shutdown), pin!(guard_lost));
    let out = loop {
        let lost = tokio::select! {
            biased;
            res = &mut *lost_rx => Some(res.ok().map(|r| r.is_ok())),
            () = gl.as_mut() => Some(None),
            out = srv.as_mut() => break out,
            () = shutdown.as_mut(), if !stopping => {
                stopping = true;
                if let Some(tx) = srv_tx.take() { let _ = tx.send(()); }
                None
            }
        };
        if let Some(known) = lost {
            if let Some(tx) = srv_tx.take() {
                let _ = tx.send(());
            }
            let (dl, mut srv_out) = (tokio::time::Instant::now() + limit, None);
            let mut dr = pin!(active.drain());
            let end = if known.is_some() {
                Ok(known)
            } else {
                loop {
                    tokio::select! {
                        biased;
                        res = &mut *lost_rx => break Ok(res.ok().map(|v| v.is_ok())),
                        r = srv.as_mut(), if srv_out.is_none() => srv_out = Some(r),
                        () = dr.as_mut(), if srv_out.is_some() => return (srv_out.unwrap_or(Ok(())), true, merge_lost(None, lost_rx)),
                        () = tokio::time::sleep_until(dl) => break Err(()),
                    }
                }
            };
            abort_and_wait(active).await;
            let (r, k) = match (srv_out, end) {
                (Some(r), Ok(k)) => (r, k),
                (Some(r), Err(())) => (r, merge_lost(None, lost_rx)),
                (None, Ok(k)) => (tokio::time::timeout_at(dl, srv).await.unwrap_or(Ok(())), k),
                (None, Err(())) => (Ok(()), merge_lost(None, lost_rx)),
            };
            return (r, true, k);
        }
    };
    let (mut dr, mut gl_hit) = (pin!(active.drain()), false);
    let mut dl = pin!(tokio::time::sleep(stop_limit));
    loop {
        tokio::select! {
            biased;
            res = &mut *lost_rx => { abort_and_wait(active).await; return (out, true, res.ok().map(|r| r.is_ok())); }
            () = gl.as_mut(), if !gl_hit => {
                gl_hit = true;
                let loss_dl = tokio::time::Instant::now() + limit;
                if loss_dl < dl.as_ref().deadline() { dl.as_mut().reset(loss_dl); }
            }
            () = dl.as_mut() => { abort_and_wait(active).await; return (out, gl_hit, merge_lost(None, lost_rx)); }
            () = dr.as_mut() => return (out, gl_hit, merge_lost(None, lost_rx)),
        }
    }
}
fn shutdown_outcome(
    serve: Result<(), ServeError>,
    lost_fenced: Option<bool>,
    lock: Result<Result<(), billing::BillingError>, MainError>,
) -> Result<(), MainError> {
    if let Some(fenced) = lost_fenced {
        let m = if fenced {
            "lease lost"
        } else {
            "lease lost; fencing failed"
        };
        return Err(ie(io::Error::other(m)));
    }
    serve.map_err(MainError::Serve)?;
    lock?.map_err(ie)
}
#[cfg(test)]
mod tests {
    use super::{ie, merge_lost, serve_with_lease, shutdown_outcome, MainError};
    use relay_server::billing::{ActiveHolds, BillingError};
    use relay_server::ServeError;
    use std::{future::pending, io, time::Duration, time::Instant};
    use tokio::sync::oneshot::{self, error::TryRecvError, Receiver, Sender};
    macro_rules! mk_lost { ($($r:expr),*) => { $({ let (t, x) = oneshot::channel(); drop(t.send($r)); x })* }; }
    macro_rules! run_t { ($($tt:tt)*) => { $($tt)* }; }
    async fn ws(rx: Receiver<()>, keep: Option<Sender<()>>, hang: bool) -> Result<(), ServeError> {
        drop(rx.await);
        if hang {
            let _k = keep;
            pending::<()>().await;
        }
        Ok(())
    }
    fn hang_act() -> (ActiveHolds, Receiver<()>) {
        let (act, (tx, rx)) = (ActiveHolds::default(), oneshot::channel::<()>());
        act.spawn(async move {
            let _k = tx;
            pending::<()>().await;
        });
        (act, rx)
    }
    #[tokio::test]
    async fn shutdown_and_lease_loss_drain_work() {
        run_t! {
            let ((be, ms, addr), (_t0, mut r0)) = ((|| BillingError::Connect(sqlx::Error::PoolClosed), Duration::from_millis, ([127, 0, 0, 1], 0).into()), oneshot::channel());
            let se = || ServeError::Bind(addr, io::Error::other("b"));
            let (e1, e2) = (shutdown_outcome(Ok(()), Some(true), Ok(Ok(()))).unwrap_err(), shutdown_outcome(Ok(()), Some(false), Ok(Ok(()))).unwrap_err());
            assert!(shutdown_outcome(Ok(()), None, Ok(Ok(()))).is_ok() && e1.to_string().contains("lease lost") && e2.to_string().contains("fencing failed"));
            assert!(shutdown_outcome(Ok(()), None, Ok(Err(be()))).is_err() && shutdown_outcome(Ok(()), None, Err(ie(io::Error::other("j")))).is_err() && matches!(shutdown_outcome(Err(se()), None, Ok(Ok(()))), Err(MainError::Serve(_))));
            assert!(merge_lost(None, &mut r0).is_none() && merge_lost(Some(false), &mut r0) == Some(false) && merge_lost(None, &mut mk_lost!(Ok(()))) == Some(true) && merge_lost(None, &mut mk_lost!(Err(be()))) == Some(false));
            let (act, f_ok, f_hg) = (ActiveHolds::default(), |rx| ws(rx, None, false), |rx| ws(rx, None, true));
            let ((c50, c20), (drop_tx, mut drop_rx), mut r2, (bg_h, mut bg_rx)) = (((&act, ms(50), ms(50)), (&act, ms(20), ms(20))), oneshot::channel(), mk_lost!(Ok(())), hang_act());
            let (ok, t0, lost) = (serve_with_lease(f_ok, async {}, pending(), &mut r0, c50).await, Instant::now(), serve_with_lease(|rx| ws(rx, Some(drop_tx), true), pending(), pending(), &mut r2, (&bg_h, ms(30), ms(30))).await);
            assert!(ok.0.is_ok() && !ok.1 && ok.2.is_none() && lost.0.is_ok() && lost.1 && lost.2 == Some(true) && t0.elapsed() < ms(400) && drop_rx.try_recv() == Err(TryRecvError::Closed) && bg_rx.try_recv() == Err(TryRecvError::Closed));
            let (race, ((gl_h, mut gl_rx), (_l6, mut r6))) = (serve_with_lease(f_hg, async {}, pending(), &mut mk_lost!(Err(be())), c20).await, (hang_act(), oneshot::channel()));
            let gl_res = serve_with_lease(f_hg, pending(), async {}, &mut r6, (&gl_h, ms(20), ms(20))).await; assert!(race.0.is_ok() && race.1 && race.2 == Some(false) && gl_res.0.is_ok() && gl_res.1 && gl_res.2.is_none() && gl_rx.try_recv() == Err(TryRecvError::Closed));
            let ((dup_h, mut dup_rx), (l8, mut r8)) = (hang_act(), oneshot::channel()); tokio::spawn(async move { tokio::time::sleep(ms(15)).await; let _ = l8.send(Ok(())); });
            let dup_res = serve_with_lease(f_ok, pending(), async {}, &mut r8, (&dup_h, ms(200), ms(200))).await; assert!(dup_res.0.is_ok() && dup_res.1 && dup_res.2 == Some(true) && dup_rx.try_recv() == Err(TryRecvError::Closed));
            let ((stop_h, mut stop_rx), (l4, mut r4), (gate_tx, gate_rx)) = (hang_act(), oneshot::channel(), oneshot::channel::<()>()); tokio::spawn(async move { drop((gate_rx.await, l4.send(Ok(())))) });
            let (stop_res, mid) = (serve_with_lease(f_ok, async {}, pending(), &mut r0, (&stop_h, ms(20), ms(25))).await, serve_with_lease(|rx| async move { let _ = (ws(rx, None, false).await, gate_tx.send(())); pending().await }, async {}, pending(), &mut r4, c20).await);
            assert!(stop_res.0.is_ok() && !stop_res.1 && stop_res.2.is_none() && stop_rx.try_recv() == Err(TryRecvError::Closed) && mid.0.is_ok() && mid.1 && mid.2 == Some(true));
            let ((drain_h, mut end_rx), (l7, mut r7)) = (hang_act(), oneshot::channel()); tokio::spawn(async move { tokio::time::sleep(ms(10)).await; let _ = l7.send(Ok(())); });
            let (end_res, err) = (serve_with_lease(f_ok, async {}, pending(), &mut r7, (&drain_h, ms(200), ms(200))).await, serve_with_lease(|_| async { Err(se()) }, pending(), pending(), &mut r0, c20).await);
            assert!(end_res.0.is_ok() && end_res.1 && end_res.2 == Some(true) && end_rx.try_recv() == Err(TryRecvError::Closed) && err.0.is_err() && !err.1 && err.2.is_none());
        }
    }
}
#[derive(Debug, thiserror::Error)]
enum MainError {
    #[error("usage: relay-server <config>")]
    Usage,
    #[error("{0}")]
    Config(ConfigError),
    #[error("{0}")]
    Init(Box<dyn std::error::Error>),
    #[error("{0}")]
    Serve(ServeError),
    #[error("failed to install shutdown signal: {0}")]
    Signal(io::Error),
    #[error("failed to build runtime: {0}")]
    Runtime(io::Error),
}
