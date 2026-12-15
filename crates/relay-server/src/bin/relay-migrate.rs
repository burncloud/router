#![forbid(unsafe_code)]
#![deny(warnings)]
use std::env;
use std::io::{self, Write};
use std::path::PathBuf;
use std::process::ExitCode;

use relay_server::migrate::{
    self, ChannelMetricsMigrateError, MigrateError, PriceReviewsMigrateError,
};
use relay_server::ConfigError;
use tokio::runtime::Builder;

const USAGE: &str = "usage: relay-migrate <config>";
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
    let db = migrate::load_database(&PathBuf::from(first)).map_err(ErrKind::Config)?;
    let mut b = Builder::new_multi_thread();
    let rt = b.enable_io().enable_time().build().map_err(ErrKind::Io)?;
    rt.block_on(async {
        migrate::run(db.url(), db.identity_url())
            .await
            .map_err(ErrKind::Migrate)?;
        migrate::migrate_price_reviews(db.url())
            .await
            .map_err(ErrKind::PriceReviews)?;
        migrate::migrate_channel_metrics(db.url())
            .await
            .map_err(ErrKind::ChannelMetrics)?;
        if db.capacity_control {
            let pool = sqlx::PgPool::connect(db.url())
                .await
                .map_err(|_| ErrKind::Capacity)?;
            channel_registry::ChannelRegistry::new(pool.clone())
                .migrate()
                .await
                .map_err(|_| ErrKind::Capacity)?;
            channel_registry::capacity::Control::new(pool.clone())
                .migrate()
                .await
                .map_err(|_| ErrKind::Capacity)?;
            pool.close().await;
        }
        Ok(())
    })
}
#[derive(Debug, thiserror::Error)]
enum ErrKind {
    #[error("{USAGE}")]
    Usage,
    #[error("{0}")]
    Config(ConfigError),
    #[error("{0}")]
    Migrate(MigrateError),
    #[error("{0}")]
    PriceReviews(PriceReviewsMigrateError),
    #[error("{0}")]
    ChannelMetrics(ChannelMetricsMigrateError),
    #[error("{0}")]
    Io(io::Error),
    #[error("channel capacity migration failed")]
    Capacity,
}
