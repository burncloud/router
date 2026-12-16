//! 从受信任的本地部署目录读取每次调用的凭据。只保留文件引用，不缓存旧密钥。
//! 同一次加载的所有渠道共享撤销状态。密钥文件可单独修复，部署变更必须重启。

use crate::{ChannelUpstreamConfig, ModelConfig, UpstreamConfig};
use sha2::{Digest as _, Sha256};
use std::path::{Path, PathBuf};
use std::sync::{Arc, OnceLock};

type Deployment = ([u64; 5], i64, i64);

#[cfg(test)]
mod boundaries;

fn private_key(config: &Path, name: &str) -> Option<String> {
    if Path::new(name).extension().and_then(|ext| ext.to_str()) != Some("key")
        || name.starts_with('.')
        || name.len() > 128
        || !name
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b"._-".contains(&b))
    {
        return None;
    }
    #[cfg(not(unix))]
    {
        let _ = config;
        None
    }
    #[cfg(unix)]
    {
        read_private_file(config, name)
    }
}

#[cfg(unix)]
fn read_private_file(config: &Path, name: &str) -> Option<String> {
    use std::io::Read;
    use std::os::unix::fs::MetadataExt;

    let dir = config.parent()?;
    let root = if dir.as_os_str().is_empty() {
        Path::new(".")
    } else {
        dir
    };
    let folder = root.symlink_metadata().ok()?;
    let cfg = config.symlink_metadata().ok()?;
    if !cfg.is_file() || cfg.mode() & 0o022 != 0 || cfg.uid() != folder.uid() {
        return None;
    }
    let path = root.join(name);
    let before = path.symlink_metadata().ok()?;
    if !folder.is_dir() || folder.mode() & 0o022 != 0 || !before.is_file() {
        return None;
    }
    let file = std::fs::File::open(&path).ok()?;
    let meta = file.metadata().ok()?;
    validate_opened(&meta, folder.uid(), before.dev(), before.ino())?;
    let mut raw = String::new();
    file.take(4097).read_to_string(&mut raw).ok()?;
    let after = path.symlink_metadata().ok()?;
    let snapshot = |m: &std::fs::Metadata| {
        (
            m.is_file(),
            m.dev(),
            m.ino(),
            m.ctime(),
            m.ctime_nsec(),
            m.mode(),
            m.uid(),
            m.nlink(),
        )
    };
    if snapshot(&after) != snapshot(&meta) {
        return None;
    }
    parse_contents(raw, meta.len())
}

#[cfg(unix)]
fn validate_opened(meta: &std::fs::Metadata, owner: u32, device: u64, inode: u64) -> Option<()> {
    use std::os::unix::fs::MetadataExt;

    if !meta.is_file()
        || meta.nlink() != 1
        || meta.uid() != owner
        || meta.dev() != device
        || meta.ino() != inode
        || !matches!(meta.mode() & 0o7777, 0o400 | 0o600)
        || meta.len() > 4096
    {
        return None;
    }
    Some(())
}

#[cfg(unix)]
fn parse_contents(mut raw: String, expected: u64) -> Option<String> {
    if raw.len() > 4096 || raw.len() as u64 != expected {
        return None;
    }
    if raw.ends_with('\n') {
        raw.pop();
    }
    relay_http::UpstreamKey::new(&raw).ok()?;
    Some(raw)
}

#[derive(Clone, PartialEq, Eq)]
pub(super) struct Origin {
    path: PathBuf,
    sha: [u8; 32],
    identity: Deployment,
    revoked: Arc<OnceLock<()>>,
    len: u64,
}

#[cfg(unix)]
fn identity(path: &Path) -> Option<Deployment> {
    use std::os::unix::fs::MetadataExt;
    let dir = path.parent()?.symlink_metadata().ok()?;
    let cfg = path.symlink_metadata().ok()?;
    if cfg.is_file()
        && dir.is_dir()
        && cfg.uid() == dir.uid()
        && (dir.mode() | cfg.mode()) & 0o022 == 0
    {
        Some((
            [
                dir.dev(),
                dir.ino(),
                cfg.dev(),
                cfg.ino(),
                u64::from(cfg.uid()),
            ],
            cfg.ctime(),
            cfg.ctime_nsec(),
        ))
    } else {
        None
    }
}

#[cfg(not(unix))]
use unsupported_identity as identity;

#[cfg(any(not(unix), test))]
fn unsupported_identity(_: &Path) -> Option<Deployment> {
    None
}

impl Origin {
    fn new(path: &Path, contents: &str) -> Option<Self> {
        let path = std::path::absolute(path).ok()?;
        let identity = identity(&path)?;
        let origin = Self {
            path,
            identity,
            revoked: Arc::default(),
            len: contents.len() as u64,
            sha: Sha256::digest(contents.as_bytes()).into(),
        };
        origin.check()?;
        Some(origin)
    }

    fn check(&self) -> Option<()> {
        if self.revoked.get().is_some() {
            return None;
        }
        if self.verify_deployment().is_none() {
            self.revoked.get_or_init(|| ());
            return None;
        }
        self.revoked.get().is_none().then_some(())
    }

    fn verify_deployment(&self) -> Option<()> {
        use std::io::Read as _;
        if identity(&self.path)? != self.identity {
            return None;
        }
        let file = std::fs::File::open(&self.path).ok()?;
        if file.metadata().ok()?.len() != self.len {
            return None;
        }
        let mut hash = Sha256::new();
        let mut reader = file.take(self.len.checked_add(1)?);
        let mut chunk = [0_u8; 8192];
        while let Some(n) = std::num::NonZeroUsize::new(reader.read(&mut chunk).ok()?) {
            hash.update(&chunk[..n.get()]);
        }
        let result: [u8; 32] = hash.finalize().into();
        (result == self.sha && identity(&self.path)? == self.identity).then_some(())
    }
}

pub(super) fn rotating(config: Origin, name: String) -> relay_http::UpstreamKey {
    use std::time::Duration;
    static READS: tokio::sync::Semaphore = tokio::sync::Semaphore::const_new(32);
    relay_http::UpstreamKey::rotating(move || {
        let (path, file) = (config.clone(), name.clone());
        async move {
            let fetch = async move {
                let permit = READS.acquire().await.ok()?;
                tokio::task::spawn_blocking(move || {
                    let _permit = permit;
                    path.check()?;
                    let key = private_key(&path.path, &file)?;
                    path.check()?;
                    Some(key)
                })
                .await
                .ok()
                .flatten()
            };
            tokio::time::timeout(Duration::from_secs(2), fetch)
                .await
                .ok()
                .flatten()
        }
    })
}

pub(super) fn resolve(
    config: &Path,
    contents: &str,
    options: &UpstreamConfig,
    channels: &mut [ChannelUpstreamConfig],
    models: &[ModelConfig],
) -> Option<()> {
    if options.key.is_some() {
        return None;
    }
    let origin = Origin::new(config, contents)?;
    for ch in channels {
        match (ch.key.is_some(), ch.key_file.take()) {
            (false, Some(file)) => {
                let url = ch.url.parse::<axum::http::Uri>().ok()?;
                let host = url.host()?;
                if url.scheme_str() != Some("https")
                    && !(url.scheme_str() == Some("http") && matches!(host, "127.0.0.1" | "[::1]"))
                {
                    return None;
                }
                private_key(config, &file)?;
                ch.source_config = Some(origin.clone());
                ch.resolved_file = Some(file);
            }
            _ => return None,
        }
        for (official, provider) in &ch.models {
            if !models.iter().any(|m| m.id == *official)
                || provider.is_empty()
                || provider.len() > 256
                || provider
                    .chars()
                    .any(|c| c.is_control() || c.is_whitespace())
            {
                return None;
            }
        }
    }
    Some(())
}

pub(super) fn matches_endpoint(
    ch: &ChannelUpstreamConfig,
    registered: &str,
    loopback: bool,
) -> bool {
    if !loopback {
        return ch.text_protocol.is_none() && ch.url == format!("{registered}/chat/completions");
    }
    let path = if ch.text_protocol.is_some() {
        "/v1"
    } else {
        "/v1/chat/completions"
    };
    ch.url.parse::<axum::http::Uri>().is_ok_and(|uri| {
        uri.scheme_str() == Some("http")
            && matches!(uri.host(), Some("127.0.0.1" | "[::1]"))
            && uri.port_u16().is_some_and(|p| p != 0)
            && uri.authority().is_some_and(|a| !a.as_str().contains('@'))
            && uri.path() == path
            && uri.query().is_none()
    })
}

#[cfg(all(test, unix))]
mod tests {
    use super::*;
    use std::fs;
    use std::os::unix::fs::{symlink, PermissionsExt};

    #[test]
    fn controlled_channels_cannot_replace_the_registered_origin() {
        let base = "https://api.qnaigc.com/v1";
        let mut ch: ChannelUpstreamConfig =
            toml::from_str("channel='fixture'\nurl='https://api.qnaigc.com/v1/chat/completions'")
                .unwrap();
        assert!(matches_endpoint(&ch, base, false));
        assert!(!matches_endpoint(&ch, base, true));
        for url in [
            "https://other.invalid/v1/chat/completions",
            "http://127.0.0.1:1234/v1/chat/completions?x",
            "http://127.0.0.1:1234/v1/other",
        ] {
            ch.url = url.into();
            for mode in [true, false] {
                assert!(!matches_endpoint(&ch, base, mode));
            }
        }
        ch.url = "http://127.0.0.1:1234/v1/chat/completions".into();
        assert!(matches_endpoint(&ch, base, true));
        assert!(!matches_endpoint(&ch, base, false));
        ch.text_protocol = Some("claude".into());
        assert!(!matches_endpoint(&ch, base, true));
        ch.url = "http://127.0.0.1:1234/v1".into();
        assert!(matches_endpoint(&ch, base, true));
        assert!(!matches_endpoint(&ch, base, false));
    }

    #[test]
    fn secrets_are_single_file_references_with_restricted_permissions() {
        let root = std::env::temp_dir().join(format!("bc-channel-{}", std::process::id()));
        fs::create_dir(&root).unwrap();
        fs::set_permissions(&root, fs::Permissions::from_mode(0o700)).unwrap();
        let cfg = root.join("config.toml");
        fs::write(&cfg, "").unwrap();
        fs::set_permissions(&cfg, fs::Permissions::from_mode(0o600)).unwrap();
        let path = root.join("worker.key");
        fs::write(&path, "unit-test-only\n").unwrap();
        let perms = |bits| fs::set_permissions(&path, fs::Permissions::from_mode(bits)).unwrap();
        perms(0o600);
        assert_eq!(
            private_key(&cfg, "worker.key").as_deref(),
            Some("unit-test-only")
        );
        symlink(&path, root.join("link.key")).unwrap();
        for name in [
            "../worker.key",
            "/worker.key",
            "missing.key",
            "link.key",
            "./worker.key",
        ] {
            assert!(private_key(&cfg, name).is_none());
        }
        fs::set_permissions(&cfg, fs::Permissions::from_mode(0o622)).unwrap();
        assert!(private_key(&cfg, "worker.key").is_none());
        fs::set_permissions(&cfg, fs::Permissions::from_mode(0o600)).unwrap();
        let raw = r#"channel="cpu"
url="http://upstream.invalid/v1"
key_file="worker.key""#;
        let mut ch: ChannelUpstreamConfig = toml::from_str(raw).unwrap();
        assert!(resolve(&cfg, "", &UpstreamConfig::default(), &mut [ch.clone()], &[]).is_none());
        ch.url = "https://upstream.invalid/v1".into();
        let mut channels = [ch];
        resolve(&cfg, "", &UpstreamConfig::default(), &mut channels, &[]).unwrap();
        assert_eq!(channels[0].resolved_file.as_deref(), Some("worker.key"));
        assert!(channels[0].key.is_none());
        for name in ["claude", "gemini", "deepseek", "glm", "qwen", "compatible"] {
            let mut typed = channels[0].clone();
            typed.text_protocol = Some(name.to_string());
            assert!(typed.endpoint().is_err());
            typed.models.insert("public".into(), "upstream".into());
            typed.url = "https://upstream.invalid/v1".into();
            assert!(typed.endpoint().is_ok());
            typed.usage_lookup = true;
            assert!(typed.endpoint().is_err());
            typed.usage_lookup = false;
            typed.resolved_file = None;
            assert!(typed.endpoint().is_err());
        }
        perms(0o644);
        assert!(private_key(&cfg, "worker.key").is_none());
        perms(0o400);
        assert!(private_key(&cfg, "worker.key").is_some());
        perms(0o600);
        for data in ["", "two\nlines", "trailing ", "\n"] {
            fs::write(&path, data).unwrap();
            assert!(private_key(&cfg, "worker.key").is_none());
        }
        fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn strict_mode_rejects_inline_and_ambiguous_credentials() {
        let root = std::env::temp_dir().join(format!("bc-strict-{}", std::process::id()));
        fs::create_dir(&root).unwrap();
        fs::set_permissions(&root, fs::Permissions::from_mode(0o700)).unwrap();
        let cfg = root.join("worker.toml");
        let key = root.join("x.key");
        fs::write(&cfg, "").unwrap();
        fs::write(&key, "unit-test-only").unwrap();
        for path in [&cfg, &key] {
            fs::set_permissions(path, fs::Permissions::from_mode(0o600)).unwrap();
        }
        let input = r#"channel = "worker"
url = "http://127.0.0.1/v1"
key = "not-a-credential""#;
        let options: UpstreamConfig = toml::from_str("require_key_files=true").unwrap();
        let ch: ChannelUpstreamConfig = toml::from_str(input).unwrap();
        assert!(resolve(&cfg, "", &options, &mut [ch.clone()], &[]).is_none());
        assert!(resolve(&cfg, "", &UpstreamConfig::default(), &mut [ch.clone()], &[]).is_none());
        let mut two = ch.clone();
        two.key_file = Some("x.key".into());
        assert!(resolve(&cfg, "", &UpstreamConfig::default(), &mut [two], &[]).is_none());
        let mut masked = ch;
        masked.key = None;
        masked.key_file = Some("x.key".into());
        assert!(resolve(&cfg, "", &options, &mut [masked.clone()], &[]).is_some());
        masked.models.insert("missing".into(), "vendor".into());
        assert!(resolve(&cfg, "", &UpstreamConfig::default(), &mut [masked], &[]).is_none());

        let origin = Origin::new(&cfg, "").unwrap();
        let other_channel = origin.clone();
        fs::rename(&cfg, root.join("old")).unwrap();
        assert!(origin.check().is_none());
        fs::rename(root.join("old"), &cfg).unwrap();
        assert!(other_channel.check().is_none());
        assert!(Origin::new(&cfg, "").unwrap().check().is_some());
        fs::remove_dir_all(root).unwrap();
    }

    #[tokio::test]
    async fn usage_reads_reload_the_file_without_rebuilding_the_client() {
        use axum::{http::HeaderMap, routing::get, Router};
        use relay_http::{HttpUpstream, Timeouts};

        let root = std::env::temp_dir().join(format!("bc-lookup-{}", std::process::id()));
        fs::create_dir(&root).unwrap();
        fs::set_permissions(&root, fs::Permissions::from_mode(0o700)).unwrap();
        let cfg = root.join("config.toml");
        fs::write(&cfg, "").unwrap();
        fs::set_permissions(&cfg, fs::Permissions::from_mode(0o600)).unwrap();
        let key = root.join("fixture.key");
        let replace = |value| {
            let temp = root.join("next.key");
            fs::write(&temp, value).unwrap();
            fs::set_permissions(&temp, fs::Permissions::from_mode(0o600)).unwrap();
            fs::rename(temp, &key).unwrap();
        };
        replace("test-first");
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let app = Router::new().route(
            "/v1/burncloud/usage/{trace}",
            get(|headers: HeaderMap| async move {
                match headers["authorization"].as_bytes() {
                    b"Bearer test-first" => "first",
                    b"Bearer test-second" => "second",
                    _ => "unexpected",
                }
            }),
        );
        let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        let channel: ChannelUpstreamConfig = toml::from_str(&format!(
            "channel='fixture'\nurl='http://{addr}/v1/chat/completions'\nkey_file='fixture.key'\nusage_lookup=true"
        )).unwrap();
        let mut channels = [channel];
        resolve(&cfg, "", &UpstreamConfig::default(), &mut channels, &[]).unwrap();
        let entry = channels[0].endpoint().unwrap();
        let id = entry.0.clone();
        let client = HttpUpstream::from_channels([entry], Timeouts::DEFAULT).unwrap();
        let trace = "00000000-0000-4000-8000-000000000001";
        assert_eq!(client.usage_record(&id, trace).await.unwrap(), b"first");
        replace("test-second");
        assert_eq!(client.usage_record(&id, trace).await.unwrap(), b"second");
        fs::remove_file(&key).unwrap();
        assert!(client.usage_record(&id, trace).await.is_err());
        server.abort();
        fs::remove_dir_all(root).unwrap();
    }
}
