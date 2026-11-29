#![forbid(unsafe_code)]
#![deny(warnings)]
use std::env;
use std::io;
use std::path::PathBuf;
use std::process::ExitCode;
use std::sync::{Arc, OnceLock};

use relay_server::{Bound, Config, ConfigError, ServeError};
use tokio::runtime::Builder;
#[cfg(unix)]
use tokio::signal::unix::{signal, SignalKind};
fn main() -> ExitCode {
    match run() {
        Ok(()) => ExitCode::SUCCESS,
        Err(error) => {
            eprintln!("{error}");
            ExitCode::from(error.code())
        }
    }
}
fn run() -> Result<(), MainError> {
    let path = config_path()?;
    let config = Config::load(&path).map_err(MainError::Config)?;
    let runtime = Builder::new_multi_thread()
        .enable_io()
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
    let bound = Bound::bind(config.listen())
        .await
        .map_err(MainError::Serve)?;
    let recorded = Arc::new(OnceLock::<String>::new());
    let recorded_shutdown = Arc::clone(&recorded);
    bound
        .serve(async move {
            #[cfg(unix)]
            let waited = tokio::select! {
                result = tokio::signal::ctrl_c() => result,
                _ = terminate.recv() => Ok(()),
            };
            #[cfg(not(unix))]
            let waited = tokio::signal::ctrl_c().await;
            if let Err(error) = waited {
                let _set = recorded_shutdown.set(error.to_string());
            }
        })
        .await
        .map_err(MainError::Serve)?;
    match recorded.get() {
        Some(message) => Err(MainError::Signal(io::Error::other(message.clone()))),
        None => Ok(()),
    }
}
enum MainError {
    Usage,
    Config(ConfigError),
    Serve(ServeError),
    Signal(io::Error),
    Runtime(io::Error),
}
impl MainError {
    fn code(&self) -> u8 {
        match self {
            Self::Usage => 2,
            Self::Config(_) | Self::Serve(_) | Self::Signal(_) | Self::Runtime(_) => 1,
        }
    }
}
impl std::fmt::Display for MainError {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Usage => formatter.write_str("usage: relay-server <config>"),
            Self::Config(error) => write!(formatter, "{error}"),
            Self::Serve(error) => write!(formatter, "{error}"),
            Self::Signal(error) => write!(formatter, "failed to install shutdown signal: {error}"),
            Self::Runtime(error) => write!(formatter, "failed to build runtime: {error}"),
        }
    }
}
