#![forbid(unsafe_code)]
#![deny(warnings)]
use std::env;
use std::io::{self, Write};
use std::path::PathBuf;
use std::process::ExitCode;

use pricing_fetch::stop_channel;
use relay_server::fetcher::{self, FetcherError, PricingConfig, TokioTimer};
use relay_server::pricing::{self, PricingConnectError};
use relay_server::ConfigError;
use tokio::runtime::Builder;
#[cfg(unix)]
use tokio::signal::unix::{signal, SignalKind};

const USAGE: &str = "usage: relay-pricing <config>";
fn main() -> ExitCode {
    match run() {
        Ok(()) => ExitCode::SUCCESS,
        Err(e) => {
            eprintln!("{e}");
            ExitCode::from(1 + u8::from(matches!(e, ErrKind::Usage)))
        }
    }
}
fn run() -> Result<(), ErrKind> {
    let mut args = env::args_os().skip(1);
    let (Some(first), None) = (args.next(), args.next()) else {
        return Err(ErrKind::Usage);
    };
    if first == "--help" || first == "-h" {
        return writeln!(io::stdout(), "{USAGE}").map_err(ErrKind::Io);
    }
    let (db, cfg) = fetcher::load_config(&PathBuf::from(first)).map_err(ErrKind::Config)?;
    let mut b = Builder::new_multi_thread();
    let rt = b.enable_io().enable_time().build().map_err(ErrKind::Io)?;
    rt.block_on(serve(db.url(), cfg))
}
async fn serve(url: &str, cfg: PricingConfig) -> Result<(), ErrKind> {
    #[cfg(unix)]
    let mut term = signal(SignalKind::terminate()).map_err(ErrKind::Io)?;
    #[cfg(unix)]
    let mut int = signal(SignalKind::interrupt()).map_err(ErrKind::Io)?;
    #[cfg(windows)]
    let mut ctrl_c = tokio::signal::windows::ctrl_c().map_err(ErrKind::Io)?;
    let prices = pricing::connect(url).await.map_err(ErrKind::Connect)?;
    let (ctrl, stop) = stop_channel();
    let sig = tokio::spawn(async move {
        #[cfg(unix)]
        tokio::select! { _ = term.recv() => {} _ = int.recv() => {} }
        #[cfg(windows)]
        let _pressed = ctrl_c.recv().await;
        ctrl.stop();
    });
    let target = cfg.official_url().to_owned();
    let fetch = move || fetcher::fetch_http(target.clone());
    let st = prices.store().clone();
    let res = fetcher::run_with(st, &cfg, fetch, &TokioTimer, &stop, io::stderr()).await;
    sig.abort();
    let _rep = res.map_err(ErrKind::Fetch)?;
    Ok(())
}
#[derive(Debug, thiserror::Error)]
enum ErrKind {
    #[error("{USAGE}")]
    Usage,
    #[error("{0}")]
    Config(ConfigError),
    #[error("failed to connect pricing database")]
    Connect(#[source] PricingConnectError),
    #[error("{0}")]
    Fetch(FetcherError),
    #[error("{0}")]
    Io(io::Error),
}
