#![forbid(unsafe_code)]
#![deny(warnings)]
use std::env;
use std::io;
use std::path::PathBuf;
use std::process::ExitCode;
use std::sync::Arc;
use std::time::Duration;

use relay_gateway::{Fault, RelayGateway, Report};
use relay_openai::OpenAiChat;
use relay_server::chat::{ChatServices, NoLimitReport, StderrReport, UnflushedSettlement};
use relay_server::{billing, catalog, identity, pricing, ModelConfig};
use relay_server::{Bound, Config, ConfigError, ServeError};
use runtime::events::Stage;
use tokio::runtime::Builder;
#[cfg(unix)]
use tokio::signal::unix::{signal, SignalKind};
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
    runtime.block_on(listen(config))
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
use tokio::sync::{mpsc, oneshot};
use tokio::task::JoinHandle;
type UnflushedJob = JoinHandle<Vec<UnflushedSettlement>>;
struct BgTasks(
    oneshot::Sender<()>,
    JoinHandle<()>,
    oneshot::Sender<()>,
    UnflushedJob,
    JoinHandle<()>,
);
fn spawn_bg(
    fenced: billing::FencedWallet,
    act: billing::ActiveHolds,
    pend: &relay_server::chat::PendingSettlements,
    rep: &StderrReport,
) -> BgTasks {
    let ((tx, rx), (fl_tx, fl_rx)) = (oneshot::channel::<()>(), oneshot::channel::<()>());
    let (ev_tx, mut ev_rx) = mpsc::unbounded_channel();
    let iv = (Duration::from_secs(5), Duration::from_secs(10));
    let (wl, lg) = (fenced.wallet(), Some(fenced.lease()));
    let fl = pend.spawn_flusher(wl, act.clone(), lg, Some(ev_tx), iv, fl_rx);
    let ru = rep.clone();
    let rt = tokio::spawn(async move {
        while let Some(item) = ev_rx.recv().await {
            emit_unflushed(&ru, &item);
        }
    });
    let (clk, s_iv) = (
        billing::SystemClock,
        billing_postgres::DEFAULT_SCAN_INTERVAL,
    );
    let stop = async move { drop(rx.await) };
    let sc = billing::spawn_hold_scanner(fenced, act, clk, rep.clone(), s_iv, stop);
    BgTasks(tx, sc, fl_tx, fl, rt)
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
            .with_fenced_holds(&fenced, active.clone());
        let (tasks, pending) = (svc.tasks(), svc.pending());
        let bg = spawn_bg(fenced, active, &pending, &rep);
        Some((rt, RelayGateway::new(svc), lock, tasks, bg, rep))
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
    if let Some((r, g, lock, tasks, BgTasks(stop_tx, scan, fl_tx, flush, rep_t), rep_end)) = chat {
        let ((l_tx, l_rx), (d_tx, mut d_rx)) = (oneshot::channel(), oneshot::channel());
        let (lost_rx, lock_task) = lock.watch(l_rx);
        let tasks_lost = tasks.clone();
        let stop_srv = async move {
            tokio::select! {
                () = shutdown => {}
                res = lost_rx => {
                    tasks_lost.abort_all();
                    if let Ok(r) = res { let _ = d_tx.send(r.is_ok()); }
                }
            }
        };
        let res = bound.serve_chat(admin, r, g, stop_srv).await;
        tasks.drain().await;
        let _ = stop_tx.send(());
        let _ = scan.await;
        let _ = fl_tx.send(());
        if let Ok(rem) = flush.await {
            report_remaining(&rep_end, &rem);
        }
        let _ = rep_t.await;
        let _ = l_tx.send(());
        let lres = lock_task.await.map_err(|e| ie(io::Error::other(e)));
        shutdown_outcome(res, d_rx.try_recv().ok(), lres)
    } else {
        bound.serve(admin, shutdown).await.map_err(MainError::Serve)
    }
}
fn emit_unflushed<R: Report>(rep: &R, item: &UnflushedSettlement) {
    let detail = format!(
        "unflushed_settlement:{}:{}:{}",
        item.hold.0, item.amount.minor_units, item.reason
    );
    let (request, account) = (Some(item.request.clone()), Some(item.account.clone()));
    rep.fault(&Fault {
        stage: Stage::Settle,
        request,
        account,
        attempts: 1,
        detail,
    });
}
fn report_remaining<R: Report>(rep: &R, items: &[UnflushedSettlement]) {
    for item in items.iter().filter(|u| u.reason == "storage_unavailable") {
        emit_unflushed(rep, item);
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
    use super::{emit_unflushed, ie, report_remaining, shutdown_outcome, MainError};
    use ::billing::model::HoldId;
    use kernel::model::{AccountId, Currency, Money, RequestId};
    use relay_server::chat::{JsonReport, UnflushedSettlement};
    use relay_server::{billing::BillingError, ServeError};
    use std::io;
    use std::sync::{Arc, Mutex};
    #[derive(Clone, Default)]
    struct Buf(Arc<Mutex<Vec<u8>>>);
    impl io::Write for Buf {
        fn write(&mut self, b: &[u8]) -> io::Result<usize> {
            self.0.lock().unwrap().extend_from_slice(b);
            Ok(b.len())
        }
        fn flush(&mut self) -> io::Result<()> {
            Ok(())
        }
    }
    #[test]
    fn shutdown_outcome_reports_lease_loss_and_cleanup_errors() {
        let be = || BillingError::Connect(sqlx::Error::PoolClosed);
        assert!(shutdown_outcome(Ok(()), None, Ok(Ok(()))).is_ok());
        let e1 = shutdown_outcome(Ok(()), Some(true), Ok(Ok(()))).unwrap_err();
        let e2 = shutdown_outcome(Ok(()), Some(false), Ok(Ok(()))).unwrap_err();
        assert!(e1.to_string().contains("lease lost") && e2.to_string().contains("fencing failed"));
        assert!(shutdown_outcome(Ok(()), None, Ok(Err(be()))).is_err());
        assert!(shutdown_outcome(Ok(()), None, Err(ie(io::Error::other("j")))).is_err());
        let addr = std::net::SocketAddr::from(([127, 0, 0, 1], 0));
        let se = ServeError::Bind(addr, io::Error::other("b"));
        assert!(matches!(
            shutdown_outcome(Err(se), None, Ok(Ok(()))),
            Err(MainError::Serve(_))
        ));
        let amt = Money {
            currency: Currency::Usd,
            minor_units: 7,
        };
        let mk = |s: &str| UnflushedSettlement {
            account: AccountId("a".into()),
            request: RequestId("r".into()),
            hold: HoldId("h".into()),
            amount: amt,
            reason: s.into(),
        };
        let buf = Buf::default();
        let rep = JsonReport::with_writer(buf.clone());
        emit_unflushed(&rep, &mk("AlreadyReleased"));
        report_remaining(&rep, &[mk("AlreadyReleased"), mk("storage_unavailable")]);
        let s = String::from_utf8(buf.0.lock().unwrap().clone()).unwrap();
        let ls: Vec<&str> = s.lines().collect();
        assert!(ls.len() == 2 && ls[0].contains("unflushed_settlement:h:7:AlreadyReleased"));
        assert!(ls[1].contains("unflushed_settlement:h:7:storage_unavailable"));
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
