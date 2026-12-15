#![forbid(unsafe_code)]
#![deny(warnings)]
//! 本地运营入口。调用方持有数据库管理配置，单次从标准输入读取一项指令，不回显原文。
use std::io::{Read, Write};
use std::path::Path;
use std::process::ExitCode;

use channel_registry::capacity::{Control, Error, Limits, Platform, Supplier};
use channel_registry::{Account, ChannelKind, ChannelRegistration, KeyRef};
use kernel::model::{ChannelId, UnixMillis};
use serde::Deserialize;
use serde_json::{json, Value};

#[derive(Deserialize)]
#[serde(tag = "action", rename_all = "snake_case", deny_unknown_fields)]
enum Command {
    RegisterQiniu {
        channel: String,
        account: String,
        key_file: String,
        updated_at: u64,
    },
    Supplier {
        id: String,
        name: String,
        owner_id: String,
        enabled: bool,
        revision: i64,
    },
    Platform {
        id: String,
        supplier_id: String,
        enabled: bool,
        revision: i64,
    },
    Limits {
        channel: String,
        account: String,
        platform_id: String,
        enabled: bool,
        physical: i64,
        committed: i64,
        quota: i64,
        healthy_until_ms: i64,
        revision: i64,
    },
    Status {
        channel: String,
    },
}

fn parse(input: impl Read) -> Result<Command, Error> {
    let mut buf = Vec::new();
    input
        .take(8193)
        .read_to_end(&mut buf)
        .map_err(|_| Error::Invalid)?;
    if buf.len() > 8192 {
        return Err(Error::Invalid);
    }
    let command = serde_json::from_slice(&buf).map_err(|_| Error::Invalid)?;
    if let Command::RegisterQiniu { key_file, .. } = &command {
        if Path::new(key_file).extension() != Some(std::ffi::OsStr::new("key"))
            || key_file.starts_with('.')
            || key_file.len() > 128
            || !key_file
                .bytes()
                .all(|c| c.is_ascii_alphanumeric() || b"._-".contains(&c))
        {
            return Err(Error::Invalid);
        }
    }
    Ok(command)
}

async fn apply(control: Control, command: Command) -> Result<Value, Error> {
    match command {
        Command::RegisterQiniu {
            channel,
            account,
            key_file,
            updated_at,
        } => {
            control
                .register_once(&ChannelRegistration {
                    id: ChannelId(channel),
                    kind: ChannelKind::Qiniu,
                    account: Account(account),
                    key_ref: KeyRef(key_file),
                    updated_at: UnixMillis(updated_at),
                })
                .await?;
        }
        Command::Supplier {
            id,
            name,
            owner_id,
            enabled,
            revision,
        } => {
            control
                .supplier(&Supplier {
                    id,
                    name,
                    owner_id,
                    enabled,
                    revision,
                })
                .await?;
        }
        Command::Platform {
            id,
            supplier_id,
            enabled,
            revision,
        } => {
            control
                .platform(&Platform {
                    id,
                    supplier_id,
                    enabled,
                    revision,
                })
                .await?;
        }
        Command::Limits {
            channel,
            account,
            platform_id,
            enabled,
            physical,
            committed,
            quota,
            healthy_until_ms,
            revision,
        } => {
            control
                .configure_for(
                    &Limits {
                        channel: ChannelId(channel),
                        platform_id,
                        enabled,
                        physical: Some(physical),
                        committed: Some(committed),
                        quota: Some(quota),
                        healthy_until_ms: Some(healthy_until_ms),
                        revision,
                    },
                    &Account(account),
                )
                .await?;
        }
        Command::Status { channel } => {
            let snapshot = control.status(&ChannelId(channel)).await?;
            return Ok(report(&snapshot));
        }
    }
    Ok(json!({"ok":true}))
}

fn report(snapshot: &channel_registry::capacity::Status) -> Value {
    let limits = snapshot.limits.as_ref();
    let physical = limits.and_then(|l| l.physical);
    let committed = limits.and_then(|l| l.committed);
    let quota = limits.and_then(|l| l.quota);
    let slots_left = physical
        .zip(committed)
        .map(|(a, b)| (a.min(b) - snapshot.active).max(0));
    let quota_left = quota.map(|total| {
        (total - snapshot.consumed)
            .saturating_sub(snapshot.reserved)
            .max(0)
    });
    json!({"active": snapshot.active, "consumed": snapshot.consumed,
                "physical":physical, "committed":committed, "quota":quota,
                "slots_left":slots_left, "quota_left":quota_left,
                "admissible":snapshot.blocked.is_none(),
                "healthy_until_ms":limits.and_then(|l|l.healthy_until_ms),
                "reserved": snapshot.reserved, "observed_ms": snapshot.observed_ms,
                "revision": limits.map(|l| l.revision),
                "blocked": snapshot.blocked.map(|b|format!("{b:?}"))})
}

fn run() -> Result<(), Error> {
    let mut args = std::env::args_os().skip(1);
    let (Some(path), None) = (args.next(), args.next()) else {
        return Err(Error::Invalid);
    };
    let db = relay_server::migrate::load_database(Path::new(&path)).map_err(|_| Error::Invalid)?;
    if !db.capacity_control {
        return Err(Error::Invalid);
    }
    let command = parse(std::io::stdin().lock())?;
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .map_err(|_| Error::Database)?;
    let result = runtime.block_on(async {
        let pool = sqlx::PgPool::connect(db.url()).await?;
        let result = apply(Control::new(pool.clone()), command).await;
        pool.close().await;
        result
    })?;
    writeln!(std::io::stdout().lock(), "{result}").map_err(|_| Error::Database)
}

fn main() -> ExitCode {
    match run() {
        Ok(()) => ExitCode::SUCCESS,
        Err(e) => {
            eprintln!("relay-capacity <config> < command.json: {e}");
            ExitCode::FAILURE
        }
    }
}

#[cfg(test)]
mod tests {
    use super::{parse, Command};

    #[test]
    fn commands_are_bounded_and_never_accept_inline_keys() {
        let valid = r#"{"action":"register_qiniu","channel":"q","account":"fixture","key_file":"test.key","updated_at":2}"#;
        assert!(matches!(
            parse(valid.as_bytes()),
            Ok(Command::RegisterQiniu { .. })
        ));
        for bad in [
            valid.replace("test.key", "../test.key"),
            valid.replace("key_file", "key"),
            valid.replace("test.key", "private"),
            valid.replace("\"key_file\"", "\"key\":\"s\",\"key_file\""),
            valid.replace("\"channel\"", "\"channel\":\"a\",\"channel\""),
            format!("{valid}{}", " ".repeat(8192)),
        ] {
            assert!(parse(bad.as_bytes()).is_err());
        }
    }
}
