use super::{ChannelUpstreamConfig, UpstreamConfig};
use relay_http::ConfigError;

#[tokio::test]
async fn registration_requires_a_single_local_alias_and_the_matching_listing() {
    use axum::{routing::get, Router};
    use relay_http::{HttpUpstream, Timeouts};
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!(
        "http://{}/v1/chat/completions",
        listener.local_addr().unwrap()
    );
    let mut ch: ChannelUpstreamConfig =
        toml::from_str(&format!("channel='engine'\nurl='{url}'\nkey='local-test'")).unwrap();
    let client = HttpUpstream::from_channels([ch.endpoint().unwrap()], Timeouts::DEFAULT).unwrap();
    let app = Router::new().route(
        "/v1/models",
        get(|| async { r#"{"ready":true,"data":[{"id":"loaded"}]}"# }),
    );
    let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
    assert!(ch.ready_for_registration(&client).await);
    ch.local_engine = true;
    ch.key = None;
    ch.models.insert("a".into(), "loaded".into());
    assert!(!ch.ready_for_registration(&client).await);
    ch.resolved_file = Some("reference.key".into());
    assert!(ch.ready_for_registration(&client).await);
    ch.models.insert("b".into(), "extra".into());
    assert!(!ch.ready_for_registration(&client).await);
    ch.models.remove("a");
    assert!(!ch.ready_for_registration(&client).await);
    server.abort();
}

#[test]
fn strict_client_rejects_inline_values_even_when_the_url_is_valid() {
    let options: UpstreamConfig =
        toml::from_str("require_key_files=true\nurl='https://fixture.invalid/v1'\nkey='fixture'")
            .unwrap();
    let mut channel: ChannelUpstreamConfig =
        toml::from_str("channel='sample'\nurl='https://fixture.invalid/v1'\nkey='fixture'")
            .unwrap();
    assert!(channel.endpoint().is_ok());
    assert_eq!(options.client().unwrap_err(), ConfigError::InvalidKey);
    assert_eq!(
        options
            .channels_client(std::slice::from_ref(&channel))
            .unwrap_err(),
        ConfigError::InvalidKey
    );
    channel.key_file = Some("fixture.key".into());
    assert_eq!(channel.endpoint().unwrap_err(), ConfigError::InvalidKey);
}

#[cfg(not(unix))]
#[test]
fn file_references_are_unavailable_without_unix_metadata() {
    let config = std::path::Path::new("fixture.toml");
    assert!(super::private_key(config, "fixture.key").is_none());
    assert!(super::identity(config).is_none());
}

#[cfg(unix)]
mod unix {
    use super::super::{parse_contents, private_key, resolve, validate_opened, ModelConfig};
    use super::{ChannelUpstreamConfig, UpstreamConfig};
    use std::fs;
    use std::os::unix::fs::{symlink, MetadataExt, PermissionsExt};
    use std::path::{Path, PathBuf};

    struct Fixture(PathBuf);

    impl Fixture {
        fn new(label: &str) -> Self {
            let path = std::env::temp_dir().join(format!("channel-{label}-{}", std::process::id()));
            fs::create_dir(&path).unwrap();
            set_mode(&path, 0o700);
            let fixture = Self(path);
            fixture.write("config.toml", "");
            fixture
        }

        fn write(&self, name: &str, data: &str) -> PathBuf {
            let path = self.0.join(name);
            fs::write(&path, data).unwrap();
            set_mode(&path, 0o600);
            path
        }

        fn config(&self) -> PathBuf {
            self.0.join("config.toml")
        }
    }

    impl Drop for Fixture {
        fn drop(&mut self) {
            fs::remove_dir_all(&self.0).unwrap();
        }
    }

    #[test]
    fn deployment_requires_the_exact_contents_even_when_the_length_is_identical() {
        use super::super::{unsupported_identity, Origin};
        let fixture = Fixture::new("contents");
        let path = fixture.config();
        assert!(Origin::new(&path, "").is_some());
        let prefix = "x".repeat(8192);
        let expected = format!("{prefix}a");
        let config = fixture.write("config.toml", &expected);
        assert!(unsupported_identity(&config).is_none());
        let origin = Origin::new(&config, &expected).unwrap();
        assert!(origin.verify_deployment().is_some());
        assert!(Origin::new(&config, &format!("{prefix}b")).is_none());
        assert!(Origin::new(&config, &prefix).is_none());
    }

    #[test]
    fn deployment_identity_rejects_writable_sources_and_nonregular_paths() {
        use super::super::identity;
        let fixture = Fixture::new("deployment");
        let cfg = fixture.config();
        let valid = identity(&cfg).unwrap();
        assert_eq!(identity(&cfg), Some(valid));
        assert!(identity(&fixture.0).is_none());
        for (folder, file) in [(0o720, 0o600), (0o700, 0o620), (0o720, 0o620)] {
            set_mode(&fixture.0, folder);
            set_mode(&cfg, file);
            assert!(identity(&cfg).is_none());
        }
        set_mode(&fixture.0, 0o700);
        set_mode(&cfg, 0o600);
        let link = fixture.0.join("link");
        symlink(&cfg, &link).unwrap();
        assert!(identity(&link).is_none());
        let folder = fixture.0.join("alias");
        symlink(&fixture.0, &folder).unwrap();
        assert!(identity(&folder.join("config.toml")).is_none());
    }

    fn set_mode(path: &Path, mode: u32) {
        fs::set_permissions(path, fs::Permissions::from_mode(mode)).unwrap();
    }

    #[test]
    fn names_must_have_the_extension_and_fit_the_exact_byte_budget() {
        let fixture = Fixture::new("names");
        let at_limit = format!("{}.key", "a".repeat(124));
        let too_long = format!("b{at_limit}");
        for name in ["A1_b-c.test.key", &at_limit] {
            fixture.write(name, "synthetic");
            assert_eq!(
                private_key(&fixture.config(), name).as_deref(),
                Some("synthetic")
            );
        }
        for name in [
            "no_extension",
            "x.txt",
            "a.KEY",
            ".hidden.key",
            "a+b.key",
            &too_long,
        ] {
            fixture.write(name, "synthetic");
            assert!(private_key(&fixture.config(), name).is_none(), "{name}");
        }
    }

    #[test]
    fn content_size_is_checked_on_disk_and_again_after_reading() {
        let fixture = Fixture::new("size");
        let read = |value: &str| {
            fixture.write("test.key", value);
            private_key(&fixture.config(), "test.key")
        };
        let boundary = "x".repeat(4096);
        assert_eq!(read(&boundary).as_deref(), Some(boundary.as_str()));
        assert_eq!(
            read(&format!("{}\n", "x".repeat(4095))),
            Some("x".repeat(4095))
        );
        assert!(read(&format!("{boundary}\n")).is_none());
        assert!(parse_contents("x".repeat(4097), 4097).is_none());
        for expected in [2, 4] {
            assert!(parse_contents("abc".into(), expected).is_none());
        }
        assert_eq!(parse_contents("abc".into(), 3).as_deref(), Some("abc"));
    }

    #[test]
    fn directory_and_opened_file_must_be_private_and_unchanged() {
        let fixture = Fixture::new("metadata");
        let config = fixture.config();
        let file = fixture.write("single.key", "synthetic");
        let metadata = file.metadata().unwrap();
        let (owner, device, inode) = (metadata.uid(), metadata.dev(), metadata.ino());
        assert!(validate_opened(&metadata, owner, device, inode).is_some());
        assert!(validate_opened(&metadata, owner ^ 1, device, inode).is_none());
        assert!(validate_opened(&metadata, owner, device ^ 1, inode).is_none());
        assert!(validate_opened(&metadata, owner, device, inode ^ 1).is_none());
        let read = || private_key(&config, "single.key");
        for mode in [0o720, 0o702] {
            set_mode(&fixture.0, mode);
            assert!(read().is_none());
        }
        set_mode(&fixture.0, 0o700);
        let link = fixture.0.join("alias");
        symlink(&fixture.0, &link).unwrap();
        assert!(private_key(&link.join("config.toml"), "single.key").is_none());
        assert!(read().is_some());
        fs::hard_link(&file, fixture.0.join("second.key")).unwrap();
        assert!(read().is_none());
        assert!(private_key(&config, "second.key").is_none());
    }

    #[test]
    fn file_channel_validates_transport_and_each_model_mapping() {
        let fixture = Fixture::new("channels");
        fixture.write("fixture.key", "synthetic");
        let config = fixture.config();
        let model = ModelConfig {
            id: "model".into(),
            max_output_tokens: 32,
            input_minor: 1,
            cached_minor: 1,
            output_minor: 1,
        };
        let options: UpstreamConfig = toml::from_str("require_key_files=true").unwrap();
        let channel: ChannelUpstreamConfig = toml::from_str(
            "channel='sample'\nurl='https://fixture.invalid/v1'\nkey_file='fixture.key'",
        )
        .unwrap();
        let check = |url: &str, provider: &str| {
            let mut ch = channel.clone();
            ch.url = url.into();
            ch.models.insert("model".into(), provider.into());
            resolve(
                &config,
                "",
                &options,
                std::slice::from_mut(&mut ch),
                std::slice::from_ref(&model),
            )?;
            Some(ch)
        };
        for url in [
            "https://fixture.invalid/v1",
            "http://127.0.0.1/v1",
            "http://[::1]/v1",
        ] {
            let loaded = check(url, &"z".repeat(256)).unwrap();
            assert!(options.channels_client(&[loaded]).is_ok());
        }
        for url in [
            "http://fixture.invalid/v1",
            "ftp://127.0.0.1/v1",
            "ftp://fixture.invalid/v1",
        ] {
            assert!(check(url, "provider").is_none());
        }
        for name in ["", "a b", "a\u{7f}b", &"z".repeat(257)] {
            assert!(check(&channel.url, name).is_none());
        }
        let mut global = options.clone();
        global.key = Some("inline-fixture".into());
        assert!(resolve(&config, "", &global, &mut [channel], &[model]).is_none());
    }
}
