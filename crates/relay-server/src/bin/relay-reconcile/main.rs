#![forbid(unsafe_code)]
#![deny(warnings)]
//! 运营只读核账。配置来自本地受限文件，不接受连接串参数，失败不回显输入。
use serde::Deserialize;
use serde_json::Value;
use sqlx::{Connection, PgConnection};
use std::io::{Read, Write};
use std::path::Path;
use std::process::ExitCode;

mod supplier;
mod wallet;
#[cfg(test)]
mod wallet_tests;

const LIMIT: usize = 8 * 1024 * 1024;

#[derive(Debug, thiserror::Error)]
enum Error {
    #[error("invalid reconciliation request")]
    Invalid,
    #[error("configuration unavailable")]
    Config,
    #[error("database snapshot unavailable")]
    Database,
    #[error("period outside history or row limit")]
    Window,
    #[error("output unavailable")]
    Output,
}

impl From<sqlx::Error> for Error {
    fn from(_: sqlx::Error) -> Self {
        Self::Database
    }
}

#[derive(Debug, Deserialize)]
#[serde(tag = "action", rename_all = "snake_case", deny_unknown_fields)]
enum Command {
    Wallet {},
    Supplier {
        statement: String,
        signature: String,
    },
}

#[derive(Debug)]
struct Verdict {
    clean: bool,
    data: Value,
}

fn parse(reader: impl Read) -> Result<Command, Error> {
    let mut bytes = Vec::new();
    reader
        .take((LIMIT + 1) as u64)
        .read_to_end(&mut bytes)
        .map_err(|_| Error::Invalid)?;
    if bytes.len() > LIMIT || !bytes.trim_ascii_start().starts_with(b"{") {
        return Err(Error::Invalid);
    }
    serde_json::from_slice(&bytes).map_err(|_| Error::Invalid)
}

enum Plan {
    Wallet,
    Supplier(supplier::Bill),
}

fn authorize(cmd: Command, trusted: Option<&Path>) -> Result<Plan, Error> {
    match (cmd, trusted) {
        (Command::Wallet {}, None) => Ok(Plan::Wallet),
        (
            Command::Supplier {
                statement,
                signature,
            },
            Some(path),
        ) => {
            let mut bytes = Vec::new();
            let file = std::fs::File::open(path).map_err(|_| Error::Config)?;
            if !file.metadata().map_err(|_| Error::Config)?.is_file() {
                return Err(Error::Config);
            }
            file.take(8193)
                .read_to_end(&mut bytes)
                .map_err(|_| Error::Config)?;
            if bytes.len() > 8192 || !bytes.trim_ascii_start().starts_with(b"{") {
                return Err(Error::Config);
            }
            let control = serde_json::from_slice(&bytes).map_err(|_| Error::Config)?;
            Ok(Plan::Supplier(supplier::authenticate(
                &statement, &signature, &control,
            )?))
        }
        (Command::Wallet {}, Some(_)) | (Command::Supplier { .. }, None) => Err(Error::Invalid),
    }
}

async fn inspect(db: &mut PgConnection, command: Plan) -> Result<Verdict, Error> {
    sqlx::query("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ, READ ONLY")
        .execute(&mut *db)
        .await?;
    sqlx::query("SET LOCAL statement_timeout='30s'")
        .execute(&mut *db)
        .await?;
    sqlx::query("SET LOCAL lock_timeout='3s'")
        .execute(&mut *db)
        .await?;
    match command {
        Plan::Wallet => wallet::check(db).await,
        Plan::Supplier(bill) => supplier::check(db, &bill).await,
    }
}

fn run() -> Result<Verdict, Error> {
    let mut args = std::env::args_os().skip(1);
    let (Some(path), trusted, None) = (args.next(), args.next(), args.next()) else {
        return Err(Error::Invalid);
    };
    let request = authorize(
        parse(std::io::stdin().lock())?,
        trusted.as_deref().map(Path::new),
    )?;
    let config =
        relay_server::migrate::load_database(Path::new(&path)).map_err(|_| Error::Config)?;
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .map_err(|_| Error::Database)?;
    runtime.block_on(async {
        let mut db = tokio::time::timeout(
            std::time::Duration::from_secs(10),
            PgConnection::connect(config.url()),
        )
        .await
        .map_err(|_| Error::Database)??;
        let mut tx = db.begin().await?;
        let result = inspect(&mut tx, request).await?;
        tx.commit().await?;
        db.close().await?;
        Ok(result)
    })
}

fn publish(result: &Verdict) -> Result<ExitCode, Error> {
    let mut out = std::io::stdout().lock();
    writeln!(out, "{}", result.data)
        .and_then(|()| out.flush())
        .map_err(|_| Error::Output)?;
    Ok(if result.clean {
        ExitCode::SUCCESS
    } else {
        ExitCode::from(2)
    })
}

fn main() -> ExitCode {
    match run().and_then(|v| publish(&v)) {
        Ok(code) => code,
        Err(err) => {
            eprintln!("relay-reconcile: {err}");
            ExitCode::FAILURE
        }
    }
}
