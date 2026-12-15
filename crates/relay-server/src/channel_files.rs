//! Startup-only provider credentials. The deployment directory is a local trust boundary.

use crate::{ChannelUpstreamConfig, ModelConfig, UpstreamConfig};
use std::path::Path;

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
    let file = std::fs::File::open(path).ok()?;
    let meta = file.metadata().ok()?;
    validate_opened(&meta, folder.uid(), before.dev(), before.ino())?;
    let mut raw = String::new();
    file.take(4097).read_to_string(&mut raw).ok()?;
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

pub(super) fn resolve(
    config: &Path,
    options: &UpstreamConfig,
    channels: &mut [ChannelUpstreamConfig],
    models: &[ModelConfig],
) -> Option<()> {
    if options.require_key_files && options.key.is_some() {
        return None;
    }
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
                ch.key = Some(private_key(config, &file)?);
                ch.from_file = true;
            }
            (true, None) if !options.require_key_files => {}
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

#[cfg(all(test, unix))]
mod tests {
    use super::*;
    use std::fs;
    use std::os::unix::fs::{symlink, PermissionsExt};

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
        assert!(resolve(&cfg, &UpstreamConfig::default(), &mut [ch.clone()], &[]).is_none());
        ch.url = "https://upstream.invalid/v1".into();
        let mut channels = [ch];
        resolve(&cfg, &UpstreamConfig::default(), &mut channels, &[]).unwrap();
        assert!(channels[0].from_file);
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
        let input = r#"channel = "worker"
url = "http://127.0.0.1/v1"
key = "not-a-credential""#;
        let options: UpstreamConfig = toml::from_str("require_key_files=true").unwrap();
        let ch: ChannelUpstreamConfig = toml::from_str(input).unwrap();
        assert!(resolve(Path::new("config"), &options, &mut [ch.clone()], &[]).is_none());
        let mut two = ch.clone();
        two.key_file = Some("x.key".into());
        assert!(resolve(
            Path::new("config"),
            &UpstreamConfig::default(),
            &mut [two],
            &[]
        )
        .is_none());
        let mut masked = ch;
        masked.models.insert("missing".into(), "vendor".into());
        assert!(resolve(
            Path::new("config"),
            &UpstreamConfig::default(),
            &mut [masked],
            &[]
        )
        .is_none());
    }
}
