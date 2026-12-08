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
        let scan = billing::spawn_hold_scanner(fenced, active, clk, rep, iv, stop);
        Some((rt, RelayGateway::new(svc), lock, tx, scan))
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
    if let Some((r, g, lock, stop_tx, scan)) = chat {
        let (l_tx, l_rx) = oneshot::channel();
        let (mut lost_rx, lock_task) = lock.watch(l_rx);
        let srv = |rx: oneshot::Receiver<()>| {
            bound.serve_chat(admin, r, g, async move { drop(rx.await) })
        };
        let (res, lost) = serve_with_lease(srv, shutdown, &mut lost_rx, LEASE_LOSS_DRAIN).await;
        let _ = stop_tx.send(());
        let _ = scan.await;
        let _ = l_tx.send(());
        let lres = lock_task.await.map_err(|e| ie(io::Error::other(e)));
        shutdown_outcome(res, merge_lost(lost, &mut lost_rx), lres)
    } else {
        bound.serve(admin, shutdown).await.map_err(MainError::Serve)
    }
}
fn merge_lost(lost: Option<bool>, rx: &mut LostRx) -> Option<bool> {
    lost.or_else(|| rx.try_recv().ok().map(|r| r.is_ok()))
}
async fn serve_with_lease<S: Future<Output = Result<(), ServeError>>, Sh: Future<Output = ()>>(
    serve: impl FnOnce(oneshot::Receiver<()>) -> S,
    shutdown: Sh,
    lost_rx: &mut LostRx,
    drain_limit: Duration,
) -> (Result<(), ServeError>, Option<bool>) {
    let (srv_tx, srv_rx) = oneshot::channel();
    let (mut srv_tx, mut stopping) = (Some(srv_tx), false);
    let (mut srv, mut shutdown) = (pin!(serve(srv_rx)), pin!(shutdown));
    loop {
        tokio::select! {
            biased;
            res = &mut *lost_rx => {
                if let Some(tx) = srv_tx.take() { let _ = tx.send(()); }
                let out = tokio::time::timeout(drain_limit, srv.as_mut()).await.unwrap_or(Ok(()));
                return (out, res.ok().map(|r| r.is_ok()));
            }
            out = srv.as_mut() => return (out, merge_lost(None, lost_rx)),
            () = shutdown.as_mut(), if !stopping => {
                stopping = true;
                if let Some(tx) = srv_tx.take() { let _ = tx.send(()); }
            }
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
    use relay_server::{billing::BillingError, ServeError};
    use std::{future::pending, io, time::Duration, time::Instant};
    use tokio::sync::oneshot::{self, error::TryRecvError, Receiver, Sender};
    macro_rules! mk_lost {
        ($r:expr) => {{
            let (t, x) = oneshot::channel();
            drop(t.send($r));
            x
        }};
    }
    async fn ws(rx: Receiver<()>, keep: Option<Sender<()>>, hang: bool) -> Result<(), ServeError> {
        drop(rx.await);
        if hang {
            let _k = keep;
            pending::<()>().await;
        }
        Ok(())
    }
    #[tokio::test]
    async fn shutdown_and_lease_loss_drain_work() {
        let be = || BillingError::Connect(sqlx::Error::PoolClosed);
        let (ms, addr) = (Duration::from_millis, ([127, 0, 0, 1], 0).into());
        let se = || ServeError::Bind(addr, io::Error::other("b"));
        assert!(shutdown_outcome(Ok(()), None, Ok(Ok(()))).is_ok());
        let e1 = shutdown_outcome(Ok(()), Some(true), Ok(Ok(()))).unwrap_err();
        let e2 = shutdown_outcome(Ok(()), Some(false), Ok(Ok(()))).unwrap_err();
        assert!(e1.to_string().contains("lease lost") && e2.to_string().contains("fencing failed"));
        assert!(shutdown_outcome(Ok(()), None, Ok(Err(be()))).is_err());
        assert!(shutdown_outcome(Ok(()), None, Err(ie(io::Error::other("j")))).is_err());
        let sr = shutdown_outcome(Err(se()), None, Ok(Ok(())));
        assert!(matches!(sr, Err(MainError::Serve(_))));
        let (_t0, mut r0) = oneshot::channel();
        let (m0, mf) = (merge_lost(None, &mut r0), merge_lost(Some(false), &mut r0));
        assert!(m0.is_none() && mf == Some(false));
        assert_eq!(merge_lost(None, &mut mk_lost!(Ok(()))), Some(true));
        assert_eq!(merge_lost(None, &mut mk_lost!(Err(be()))), Some(false));
        let ok = serve_with_lease(|rx| ws(rx, None, false), async {}, &mut r0, ms(50)).await;
        assert!(ok.0.is_ok() && ok.1.is_none());
        let ((d_tx, mut d_rx), mut r2) = (oneshot::channel::<()>(), mk_lost!(Ok(())));
        let (t0, f2) = (Instant::now(), |rx| ws(rx, Some(d_tx), true));
        let lost = serve_with_lease(f2, pending(), &mut r2, ms(30)).await;
        assert!(lost.0.is_ok() && lost.1 == Some(true) && t0.elapsed() < ms(400));
        assert_eq!(d_rx.try_recv(), Err(TryRecvError::Closed));
        let mut r3 = mk_lost!(Err(be()));
        let race = serve_with_lease(|rx| ws(rx, None, true), async {}, &mut r3, ms(20)).await;
        assert!(race.0.is_ok() && race.1 == Some(false));
        let ((l4, mut r4), (g_tx, g_rx)) = (oneshot::channel(), oneshot::channel::<()>());
        tokio::spawn(async move { drop((g_rx.await, l4.send(Ok(())))) });
        let mid_s = |rx| async move {
            let _ = (ws(rx, None, false).await, g_tx.send(()));
            pending().await
        };
        let mid = serve_with_lease(mid_s, async {}, &mut r4, ms(20)).await;
        assert!(mid.0.is_ok() && mid.1 == Some(true));
        let err = serve_with_lease(|_| async { Err(se()) }, pending(), &mut r0, ms(20)).await;
        assert!(err.0.is_err() && err.1.is_none());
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
