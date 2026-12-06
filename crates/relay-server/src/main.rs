#![forbid(unsafe_code)]
#![deny(warnings)]
use std::env;
use std::io;
use std::path::PathBuf;
use std::process::ExitCode;
use std::sync::Arc;

use billing_postgres::DEFAULT_SCAN_INTERVAL;
use relay_gateway::RelayGateway;
use relay_openai::OpenAiChat;
use relay_server::billing::{spawn_hold_scanner, ActiveHolds, InstanceLock, SystemClock};
use relay_server::chat::{ChatServices, NoLimitReport, StderrReport};
use relay_server::{billing, catalog, identity, pricing, AdminServices, ModelConfig};
use relay_server::{Bound, Config, ConfigError, ServeError};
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
async fn listen(config: Config) -> Result<(), MainError> {
    #[cfg(unix)]
    let mut terminate = signal(SignalKind::terminate()).map_err(MainError::Signal)?;
    #[cfg(unix)]
    let mut interrupt = signal(SignalKind::interrupt()).map_err(MainError::Signal)?;
    #[cfg(windows)]
    let mut ctrl_c = tokio::signal::windows::ctrl_c().map_err(MainError::Signal)?;
    let chat = if let Some((db, up)) = config.database().zip(config.upstream()) {
        let Some(lock) = InstanceLock::try_acquire(db.url()).await.map_err(ie)? else {
            let busy = io::Error::new(
                io::ErrorKind::AddrInUse,
                "another relay-server instance already holds the billing database lock",
            );
            return Err(ie(busy));
        };
        let wl = Arc::new(billing::connect(db.url()).await.map_err(ie)?);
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
        let active = ActiveHolds::default();
        let report = StderrReport::stderr();
        let admin_svc = AdminServices::new(Arc::clone(&wl), Arc::clone(&ks))
            .with_postgres_wallet(Arc::clone(&wl), active.clone());
        let svc = ChatServices::new(
            ks,
            Arc::clone(&wl),
            ad,
            uc,
            pr,
            NoLimitReport,
            report.clone(),
        )
        .with_listings(list)
        .with_customer_types(ct)
        .with_active_holds(active.clone());
        let tasks = svc.tasks();
        let gw = RelayGateway::new(svc);
        Some((lock, wl, active, tasks, report, admin_svc, rt, gw))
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
    match chat {
        Some((lock, wl, active, tasks, report, admin_svc, r, g)) => {
            let (stop_tx, stop_rx) = tokio::sync::oneshot::channel::<()>();
            let scanner = spawn_hold_scanner(
                wl,
                active,
                SystemClock,
                report,
                DEFAULT_SCAN_INTERVAL,
                async move {
                    drop(stop_rx.await);
                },
            );
            let outcome = bound
                .serve_chat_with_admin(admin, admin_svc, r, g, shutdown)
                .await;
            tasks.drain().await;
            let _ = stop_tx.send(());
            let _ = scanner.await;
            lock.release().await;
            outcome
        }
        None => bound.serve(admin, shutdown).await,
    }
    .map_err(MainError::Serve)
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
