use serde_json::Value;
use sha2::{Digest, Sha256};
use std::fmt::Write as _;
use std::fs::{self, File, OpenOptions};
use std::io::{self, Write};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::mpsc::{self, SyncSender};

type Work = (Vec<u8>, SyncSender<io::Result<String>>);

pub(super) struct Outbox {
    send: SyncSender<Work>,
    failed: AtomicBool,
}

impl Outbox {
    pub(super) fn configured() -> io::Result<Option<Self>> {
        std::env::var_os("BURN_CLOUD_ROUTER_OUTBOX")
            .map(|dir| Self::new(PathBuf::from(dir)))
            .transpose()
    }
    fn new(dir: PathBuf) -> io::Result<Self> {
        validate(&dir)?;
        let (send, queue) = mpsc::sync_channel::<Work>(32);
        drop(std::thread::Builder::new().spawn(move || {
            for (data, ack) in queue {
                let _ = ack.send(persist(&dir, &data));
            }
        })?);
        Ok(Self {
            send,
            failed: AtomicBool::new(false),
        })
    }
    pub(super) fn check(&self) -> io::Result<()> {
        if self.failed.load(Ordering::Acquire) {
            Err(io::Error::other("incident persistence failed"))
        } else {
            Ok(())
        }
    }
    pub(super) fn record(&self, line: &[u8]) -> Option<Vec<u8>> {
        let row: Value = serde_json::from_slice(line).ok()?;
        let selected = match row["event"].as_str()? {
            "gateway_channel_failed" => matches!(
                row["reason"].as_str(),
                Some("rate_limited" | "server_error")
            ),
            "gateway_fault" => {
                matches!(row["stage"].as_str(), Some("settle" | "release"))
                    && row["request"].is_string()
                    && row["account"].is_string()
            }
            "gateway_usage_unreadable" | "gateway_meter_failed" | "gateway_settlement_capped" => {
                true
            }
            _ => false,
        };
        if !selected {
            return None;
        }
        let (ack, result) = mpsc::sync_channel(1);
        let receipt = self
            .send
            .try_send((line.to_vec(), ack))
            .ok()
            .and_then(|()| result.recv_timeout(super::REPORT_LIMIT).ok())
            .and_then(Result::ok);
        if receipt.is_none() {
            self.failed.store(true, Ordering::Release);
        }
        Some(format!("{}\n",serde_json::json!({"event":"gateway_incident_persist","receipt":receipt,"stage":"outbox","account":row["account"],"request":row["request"]})).into_bytes())
    }
}

fn validate(dir: &Path) -> io::Result<()> {
    let meta = fs::symlink_metadata(dir)?;
    #[cfg(unix)]
    let private = {
        use std::os::unix::fs::PermissionsExt;
        meta.permissions().mode() & 0o777 == 0o700
    };
    #[cfg(not(unix))]
    let private = false;
    if !dir.is_absolute()
        || !private
        || !meta.is_dir()
        || dir.canonicalize()? != dir
        || dir.join("SEALED").try_exists()?
    {
        return Err(io::ErrorKind::PermissionDenied.into());
    }
    File::open(dir)?.sync_all()
}

fn persist(dir: &Path, line: &[u8]) -> io::Result<String> {
    static NEXT: AtomicU64 = AtomicU64::new(0);
    validate(dir)?;
    if line.len() > 8192 || !line.ends_with(b"\n") {
        return Err(io::ErrorKind::InvalidData.into());
    }
    let mut id = String::with_capacity(64);
    for byte in Sha256::digest(line) {
        let _ = write!(&mut id, "{byte:02x}");
    }
    let dst = dir.join(format!("{id}.jsonl"));
    let tmp = dir.join(format!(
        ".{id}.{}.{}",
        std::process::id(),
        NEXT.fetch_add(1, Ordering::Relaxed)
    ));
    let mut ops = OpenOptions::new();
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        ops.mode(0o600);
    }
    let mut file = ops.create_new(true).write(true).open(&tmp)?;
    let publish = (|| {
        file.write_all(line)?;
        file.sync_all()?;
        validate(dir)?;
        match fs::hard_link(&tmp, &dst) {
            Err(err) if err.kind() == io::ErrorKind::AlreadyExists => {
                if !fs::symlink_metadata(&dst)?.is_file() || fs::read(&dst)? != line {
                    return Err(io::ErrorKind::InvalidData.into());
                }
                File::open(dst)?.sync_all()
            }
            result => result,
        }
    })();
    fs::remove_file(tmp)?;
    publish?;
    validate(dir)?;
    Ok(id)
}

#[cfg(all(test, unix))]
mod tests {
    use super::*;
    use std::os::unix::fs::DirBuilderExt;
    #[test]
    fn fault_and_channel_events_require_specific_reasons_or_complete_context() {
        let path = std::env::temp_dir().join(format!("relay-events-{}", std::process::id()));
        fs::DirBuilder::new().mode(0o700).create(&path).unwrap();
        let out = Outbox::new(path.clone()).unwrap();
        let selected = |value: Value| out.record(format!("{value}\n").as_bytes()).is_some();
        for reason in ["server_error", "rate_limited", "client_error"] {
            assert_eq!(
                selected(serde_json::json!({"event":"gateway_channel_failed","reason":reason})),
                reason != "client_error"
            );
        }
        for stage in ["settle", "release", "upstream"] {
            let event = serde_json::json!({"event":"gateway_fault","stage":stage,"request":"q","account":"a"});
            assert_eq!(selected(event.clone()), stage != "upstream");
            for field in ["account", "request"] {
                let mut partial = event.clone();
                partial[field] = Value::Null;
                assert!(!selected(partial));
            }
        }
        out.check().unwrap();
        fs::remove_dir_all(path).unwrap();
    }

    #[test]
    fn storage_requires_an_absolute_canonical_private_directory_and_one_bounded_line() {
        use std::os::unix::fs::PermissionsExt as _;
        let root = std::env::temp_dir().join(format!("relay-path-{}", std::process::id()));
        fs::DirBuilder::new().mode(0o700).create(&root).unwrap();
        let path = root.join("data");
        fs::DirBuilder::new().mode(0o700).create(&path).unwrap();
        for size in [8192, 8193, 8194] {
            let line = format!("{}\n", "x".repeat(size - 1));
            assert_eq!(persist(&path, line.as_bytes()).is_ok(), size == 8192);
        }
        assert!(persist(&path, b"no terminator").is_err());
        assert!(validate(&path.join("../data")).is_err());
        let file = root.join("file");
        fs::write(&file, b"x").unwrap();
        fs::set_permissions(&file, fs::Permissions::from_mode(0o700)).unwrap();
        assert!(validate(&file).is_err());
        fs::set_permissions(&path, fs::Permissions::from_mode(0o750)).unwrap();
        assert!(validate(&path).is_err());
        fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn incident_receipt_requires_durability_replay_identity_and_open_store() {
        let path = std::env::temp_dir().join(format!("relay-test-{}", std::process::id()));
        fs::DirBuilder::new().mode(0o700).create(&path).unwrap();
        let out = Outbox::new(path.clone()).unwrap();
        let data = b"{\"event\":\"gateway_meter_failed\",\"account\":\"a\",\"request\":\"b\"}\n";
        let id = out.record(data).unwrap();
        assert_eq!(out.record(data).unwrap(), id);
        out.check().unwrap();
        let files: Vec<_> = fs::read_dir(&path).unwrap().collect();
        assert_eq!(files.len(), 1);
        let file = files[0].as_ref().unwrap().path();
        assert_eq!(fs::read(&file).unwrap(), data);
        fs::write(&file, b"different").unwrap();
        assert_ne!(out.record(data).unwrap(), id);
        assert!(out.check().is_err());
        fs::write(path.join("SEALED"), b"").unwrap();
        assert!(Outbox::new(path.clone()).is_err());
        assert!(persist(&path, b"other\n").is_err());
        fs::remove_dir_all(path).unwrap();
    }
}
