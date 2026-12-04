#![forbid(unsafe_code)]
#![deny(warnings)]
use std::env;
use std::io;
use std::path::PathBuf;
use std::process::ExitCode;

use relay_server::catalog::{self, CatalogConnectError, Routes};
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
async fn listen(config: Config) -> Result<(), MainError> {
    #[cfg(unix)]
    let mut terminate = signal(SignalKind::terminate()).map_err(MainError::Signal)?;
    #[cfg(unix)]
    let mut interrupt = signal(SignalKind::interrupt()).map_err(MainError::Signal)?;
    #[cfg(windows)]
    let mut ctrl_c = tokio::signal::windows::ctrl_c().map_err(MainError::Signal)?;
    let _routes = match config.database() {
        Some(database) => Some(Routes::new(
            catalog::connect(database.url())
                .await
                .map_err(MainError::Catalog)?,
        )),
        None => None,
    };
    let bound = Bound::bind(config.listen())
        .await
        .map_err(MainError::Serve)?;
    let admin = config.admin().cloned();
    bound
        .serve(admin, async move {
            #[cfg(unix)]
            tokio::select! {
                _ = terminate.recv() => {}
                _ = interrupt.recv() => {}
            }
            #[cfg(windows)]
            let _pressed = ctrl_c.recv().await;
        })
        .await
        .map_err(MainError::Serve)
}
#[derive(Debug, thiserror::Error)]
enum MainError {
    #[error("usage: relay-server <config>")]
    Usage,
    #[error("{0}")]
    Config(ConfigError),
    #[error("{0}")]
    Catalog(CatalogConnectError),
    #[error("{0}")]
    Serve(ServeError),
    #[error("failed to install shutdown signal: {0}")]
    Signal(io::Error),
    #[error("failed to build runtime: {0}")]
    Runtime(io::Error),
}
