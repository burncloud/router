#![deny(warnings)]
use std::ffi::OsStr;
use std::net::SocketAddr;
use std::path::PathBuf;
use std::process::{Command, Output};
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use relay_server::{Bound, Config};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;
const GET: &str = "GET /healthz HTTP/1.1\r\nHost:h\r\nConnection:close\r\n\r\n";
const MISS: &str = "GET /missing HTTP/1.1\r\nHost:h\r\nConnection:close\r\n\r\n";
const POST: &str = "POST /healthz HTTP/1.0\r\nContent-Length:0\r\n\r\n";
const LIMIT: Duration = Duration::from_secs(5);
const UPSTREAM_ACCEPT_LIMIT: Duration = Duration::from_secs(60);
struct TempFile(PathBuf);
impl TempFile {
    fn write(name: &str, body: &str) -> Self {
        static N: AtomicU64 = AtomicU64::new(0);
        let n = N.fetch_add(1, Ordering::Relaxed);
        let path = std::env::temp_dir().join(format!("rs-{name}-{}-{n}.toml", std::process::id()));
        std::fs::write(&path, body).unwrap();
        Self(path)
    }
}
impl Drop for TempFile {
    fn drop(&mut self) {
        drop(std::fs::remove_file(&self.0));
    }
}
const EXE: &str = env!("CARGO_BIN_EXE_relay-server");
fn load(body: &str) -> Result<Config, relay_server::ConfigError> {
    let file = TempFile::write("cfg", body);
    Config::load(&file.0)
}
fn run(args: &[&OsStr]) -> Output {
    Command::new(EXE).args(args).output().unwrap()
}
async fn exchange(addr: SocketAddr, request: &str) -> String {
    let connect = TcpStream::connect(addr);
    let mut stream = tokio::time::timeout(LIMIT, connect).await.unwrap().unwrap();
    stream.write_all(request.as_bytes()).await.unwrap();
    let mut body = Vec::new();
    let read = stream.read_to_end(&mut body);
    tokio::time::timeout(LIMIT, read).await.unwrap().unwrap();
    String::from_utf8(body).unwrap()
}
#[test]
fn config_file() {
    let config = load("[server]\nlisten = \"127.0.0.1:8080\"\n").unwrap();
    assert_eq!(config.listen(), SocketAddr::from(([127, 0, 0, 1], 8080)));
    let top = load("not_a_field = 1\n[server]\nlisten = \"127.0.0.1:8080\"\n")
        .unwrap_err()
        .to_string();
    assert!(top.contains("failed to parse config"), "{top}");
    assert!(!top.contains("not_a_field"), "{top}");
    let nested = load("[server]\nlisten = \"127.0.0.1:8080\"\nnot_a_field = 1\n")
        .unwrap_err()
        .to_string();
    assert!(nested.contains("failed to parse config"), "{nested}");
    assert!(!nested.contains("not_a_field"), "{nested}");
    let absent = load("[server]\n").unwrap_err().to_string();
    assert!(absent.contains("failed to parse config"), "{absent}");
    assert!(!absent.contains("listen"), "{absent}");
    let bad_addr = load("[server]\nlisten = \"not-an-address\"\n")
        .unwrap_err()
        .to_string();
    assert!(bad_addr.contains("failed to parse config"), "{bad_addr}");
    assert!(bad_addr.contains("line 2 column "), "{bad_addr}");
    assert!(!bad_addr.contains("not-an-address"), "{bad_addr}");
    let path = std::env::temp_dir().join(format!("relay-absent-{}.toml", std::process::id()));
    let missing = Config::load(&path).unwrap_err();
    let shown = missing.to_string();
    assert!(shown.contains(&path.display().to_string()), "{shown}");
}
#[tokio::test]
async fn http_and_shutdown() {
    let (tx, rx) = tokio::sync::oneshot::channel::<()>();
    let bound = Bound::bind(SocketAddr::from(([127, 0, 0, 1], 0)))
        .await
        .unwrap();
    let addr = bound.local_addr();
    let task = tokio::spawn(async move {
        bound
            .serve(None, async move {
                drop(rx.await);
            })
            .await
    });
    let raw = exchange(addr, GET).await;
    let (head, body) = raw.split_once("\r\n\r\n").unwrap();
    assert!(head.starts_with("HTTP/1.1 200"), "{raw}");
    let lower = head.to_ascii_lowercase();
    assert!(lower.contains("text/plain; charset=utf-8"), "{lower}");
    assert_eq!(body, "ok");
    let missing = exchange(addr, MISS).await;
    assert!(missing.starts_with("HTTP/1.1 404"), "{missing}");
    let posted = exchange(addr, POST).await;
    assert!(posted.contains(" 405"), "{posted}");
    tx.send(()).unwrap();
    let ended = tokio::time::timeout(LIMIT, task).await.unwrap().unwrap();
    assert!(ended.is_ok(), "{ended:?}");
    tokio::time::timeout(LIMIT, async {
        while TcpStream::connect(addr).await.is_ok() {}
    })
    .await
    .unwrap();
}
#[test]
fn process_exits() {
    for args in [Vec::new(), vec![OsStr::new("a"), OsStr::new("b")]] {
        let output = run(&args);
        assert_eq!(output.status.code(), Some(2), "{output:?}");
        assert!(String::from_utf8(output.stderr).unwrap().contains("usage"));
    }
    let bad = "not_a_field = 1\n[server]\nlisten = \"127.0.0.1:9\"\n";
    let bad_file = TempFile::write("bad", bad);
    let output = run(&[bad_file.0.as_os_str()]);
    assert_ne!(output.status.code(), Some(0));
    let err = String::from_utf8(output.stderr).unwrap();
    assert!(err.contains("failed to parse config"), "{err}");
    assert!(!err.contains("not_a_field"), "{err}");
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let port = listener.local_addr().unwrap().port();
    let body = format!("[server]\nlisten = \"127.0.0.1:{port}\"\n");
    let busy = TempFile::write("busy", &body);
    let output = run(&[busy.0.as_os_str()]);
    assert_ne!(output.status.code(), Some(0));
    drop(listener);
}
#[test]
fn inline_credential_not_in_process_output() {
    let token = secret();
    let body = format!("[server]\nlisten = \"127.0.0.1:0\"\n[admin]\ncredential = \"{token}\"\n");
    let file = TempFile::write("inline", &body);
    let output = run(&[file.0.as_os_str()]);
    assert_ne!(output.status.code(), Some(0));
    let mut shown = String::from_utf8(output.stderr).unwrap();
    shown.push_str(&String::from_utf8(output.stdout).unwrap());
    assert!(shown.contains("failed to parse config"), "{shown}");
    assert!(!shown.contains(&token), "credential leaked into output");
}
#[test]
fn config_values_not_in_process_output() {
    {
        let token = secret();
        let body = format!("admin = \"{token}\"\n[server]\nlisten = \"127.0.0.1:0\"\n");
        let file = TempFile::write("admin-string", &body);
        let output = run(&[file.0.as_os_str()]);
        assert_ne!(output.status.code(), Some(0));
        let mut shown = String::from_utf8(output.stderr).unwrap();
        shown.push_str(&String::from_utf8(output.stdout).unwrap());
        assert!(shown.contains("failed to parse config"), "{shown}");
        assert!(!shown.contains(&token), "config value leaked into output");
    }
    {
        let token = secret();
        let body = format!("[server]\nlisten = \"{token}\"\n");
        let file = TempFile::write("bad-listen", &body);
        let output = run(&[file.0.as_os_str()]);
        assert_ne!(output.status.code(), Some(0));
        let mut shown = String::from_utf8(output.stderr).unwrap();
        shown.push_str(&String::from_utf8(output.stdout).unwrap());
        assert!(shown.contains("failed to parse config"), "{shown}");
        assert!(!shown.contains(&token), "config value leaked into output");
    }
}
#[cfg(unix)]
struct Reap(Option<std::process::Child>);
#[cfg(unix)]
impl Drop for Reap {
    fn drop(&mut self) {
        if let Some(mut child) = self.0.take() {
            drop(child.kill());
            drop(child.wait());
        }
    }
}
#[cfg(unix)]
impl Reap {
    fn pipe(cmd: &mut Command) -> Self {
        use std::process::Stdio;
        cmd.stdout(Stdio::piped()).stderr(Stdio::null());
        Self(Some(cmd.spawn().unwrap()))
    }
    async fn addr(&mut self) -> SocketAddr {
        use std::io::{BufRead, BufReader};
        let out = self.0.as_mut().unwrap().stdout.take().unwrap();
        let read = tokio::task::spawn_blocking(move || {
            let mut line = String::new();
            BufReader::new(out).read_line(&mut line).unwrap();
            line
        });
        let line = tokio::time::timeout(LIMIT, read).await.unwrap().unwrap();
        let rest = line.trim().strip_prefix("listening on ").unwrap();
        rest.parse().unwrap()
    }
}
#[cfg(unix)]
async fn wait_exit(child: &mut Reap) -> std::process::ExitStatus {
    tokio::time::timeout(LIMIT, async {
        loop {
            if let Some(status) = child.0.as_mut().unwrap().try_wait().unwrap() {
                return status;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    .expect("timed out waiting for process to exit")
}
#[cfg(unix)]
#[tokio::test]
async fn sigterm_exits_zero() {
    let file = TempFile::write("live", "[server]\nlisten = \"127.0.0.1:0\"\n");
    let mut command = Command::new(EXE);
    command.arg(&file.0);
    let mut child = Reap::pipe(&mut command);
    let raw = exchange(child.addr().await, GET).await;
    assert!(raw.starts_with("HTTP/1.1 200"), "{raw}");
    let pid = child.0.as_ref().unwrap().id().to_string();
    drop(Command::new("kill").args(["-TERM", &pid]).status());
    let status = wait_exit(&mut child).await;
    assert_eq!(status.code(), Some(0), "{status}");
}
#[cfg(unix)]
#[tokio::test]
async fn sigterm_after_ready_exits_zero() {
    let file = TempFile::write("ready", "[server]\nlisten = \"127.0.0.1:0\"\n");
    let mut command = Command::new(EXE);
    command.arg(&file.0);
    let mut child = Reap::pipe(&mut command);
    let _ready = child.addr().await;
    let pid = child.0.as_ref().unwrap().id().to_string();
    let killed = Command::new("kill").args(["-TERM", &pid]).status().unwrap();
    assert!(killed.success(), "{killed:?}");
    let status = wait_exit(&mut child).await;
    assert_eq!(status.code(), Some(0), "{status}");
}
#[cfg(unix)]
#[tokio::test]
async fn exhausted_fds_do_not_panic() {
    let file = TempFile::write("fds", "[server]\nlisten = \"127.0.0.1:0\"\n");
    let mut cmd = Command::new("sh");
    cmd.args(["-c", "ulimit -n 24 && exec \"$0\" \"$1\"", EXE]);
    cmd.arg(&file.0);
    let mut child = Reap::pipe(&mut cmd);
    let addr = child.addr().await;
    let mut held = Vec::new();
    for _ in 0..27 {
        if let Ok(stream) = TcpStream::connect(addr).await {
            held.push(stream);
        }
    }
    let status = child.0.as_mut().unwrap().try_wait().unwrap();
    assert!(status.is_none(), "exited");
    drop(held);
    let raw = exchange(addr, GET).await;
    assert!(raw.starts_with("HTTP/1.1 200"), "{raw}");
}
fn secret() -> String {
    use std::hash::BuildHasher;
    let a = std::hash::RandomState::new().hash_one(1_u8);
    let b = std::hash::RandomState::new().hash_one(2_u8);
    format!("adm-{a:016x}{b:016x}")
}
fn sha256_hex(token: &str) -> String {
    use sha2::Digest;
    let digest = sha2::Sha256::digest(token.as_bytes());
    digest.iter().fold(String::new(), |mut hex, byte| {
        use std::fmt::Write;
        write!(hex, "{byte:02x}").unwrap();
        hex
    })
}
struct AdminFiles {
    _hash: TempFile,
    config: TempFile,
}
fn admin_files(hash_body: &str) -> AdminFiles {
    let hash = TempFile::write("hash", hash_body);
    let name = hash.0.file_name().unwrap().to_str().unwrap().to_owned();
    let body = format!(
        "[server]\nlisten = \"127.0.0.1:0\"\n[admin]\ncredential_sha256_file = \"{name}\"\n"
    );
    AdminFiles {
        _hash: hash,
        config: TempFile::write("admin", &body),
    }
}
fn admin_request(path: &str, authorization: Option<&str>) -> String {
    let header = authorization.map_or(String::new(), |value| format!("Authorization:{value}\r\n"));
    format!(
        "POST {path} HTTP/1.1\r\nHost:h\r\n{header}Content-Length:0\r\nConnection:close\r\n\r\n"
    )
}
async fn assert_unauthorized(addr: SocketAddr, path: &str, authorization: Option<&str>) {
    let raw = exchange(addr, &admin_request(path, authorization)).await;
    let (head, body) = raw.split_once("\r\n\r\n").unwrap();
    assert!(head.starts_with("HTTP/1.1 401"), "{raw}");
    assert!(
        head.to_ascii_lowercase()
            .contains("www-authenticate: bearer"),
        "{raw}"
    );
    let parsed: relay_admin::ErrorBody = serde_json::from_str(body).unwrap();
    assert_eq!(parsed.code, relay_admin::ErrorCode::Unauthorized);
}
#[test]
fn admin_config_holds_only_hash() {
    let token = secret();
    let hex = sha256_hex(&token);
    let files = admin_files(&format!("{}\n", hex.to_ascii_uppercase()));
    let config = Config::load(&files.config.0).unwrap();
    let credential = config.admin().unwrap();
    assert!(credential.accepts(token.as_bytes()));
    assert!(!credential.accepts(b"sk-customer"));
    assert!(!credential.accepts(b""));
    let shown = format!("{config:?}");
    assert!(!shown.contains(&hex) && !shown.contains(&token), "{shown}");
    assert!(load("[server]\nlisten = \"127.0.0.1:0\"\n")
        .unwrap()
        .admin()
        .is_none());
    let inline = format!("[server]\nlisten = \"127.0.0.1:0\"\n[admin]\ncredential = \"{token}\"\n");
    let rejected = load(&inline).unwrap_err().to_string();
    assert!(rejected.contains("failed to parse config"), "{rejected}");
    assert!(!rejected.contains(&token), "credential leaked into error");
    let plus = format!("+{}", &hex[1..]);
    for bad in [&hex[..63], "zz", &format!("{hex}00"), &token, &plus] {
        let shown = Config::load(&admin_files(bad).config.0)
            .unwrap_err()
            .to_string();
        assert!(
            shown.contains("64 hex digits") && !shown.contains(bad),
            "{shown}"
        );
    }
    let missing = "[server]\nlisten = \"127.0.0.1:0\"\n[admin]\ncredential_sha256_file = \"/nonexistent/relay.sha256\"\n";
    assert!(load(missing)
        .unwrap_err()
        .to_string()
        .contains("relay.sha256"));
}
#[tokio::test]
async fn admin_requires_operator_credential() {
    let token = secret();
    let config = Config::load(&admin_files(&sha256_hex(&token)).config.0).unwrap();
    for admin in [config.admin().cloned(), None] {
        let configured = admin.is_some();
        let bound = Bound::bind(SocketAddr::from(([127, 0, 0, 1], 0)))
            .await
            .unwrap();
        let addr = bound.local_addr();
        let (tx, rx) = tokio::sync::oneshot::channel::<()>();
        let task = tokio::spawn(bound.serve(admin, async move { drop(rx.await) }));
        let accepted = [
            format!("Bearer {token}"),
            format!("bearer {token}"),
            format!("BEARER {token}"),
            format!("BearEr {token}"),
            format!("Bearer  {token}"),
            format!("Bearer      {token}"),
        ];
        let wrong = format!("Bearer {}", secret());
        let basic = format!("Basic {token}");
        let tabbed = format!("Bearer\t{token}");
        let customer = "Bearer sk-customer-0123456789abcdef";
        let rejected = [
            None,
            Some(wrong.as_str()),
            Some(customer),
            Some(basic.as_str()),
            Some(tabbed.as_str()),
            Some("Bearer"),
            Some("Bearer "),
            Some("Bearer    "),
        ];
        for path in [
            relay_admin::ISSUE_KEY.path,
            relay_admin::CREDIT.path,
            "/admin",
            "/admin/x",
        ] {
            for auth in rejected {
                assert_unauthorized(addr, path, auth).await;
            }
            for good in &accepted {
                if configured {
                    let raw = exchange(addr, &admin_request(path, Some(good))).await;
                    assert!(raw.starts_with("HTTP/1.1 404"), "{raw}");
                } else {
                    assert_unauthorized(addr, path, Some(good)).await;
                }
            }
        }
        assert!(exchange(addr, GET).await.starts_with("HTTP/1.1 200"));
        tx.send(()).unwrap();
        assert!(tokio::time::timeout(LIMIT, task)
            .await
            .unwrap()
            .unwrap()
            .is_ok());
    }
}
#[tokio::test]
async fn empty_presented_credential_rejected() {
    let config = Config::load(&admin_files(&sha256_hex("")).config.0).unwrap();
    let credential = config.admin().unwrap();
    assert!(!credential.accepts(b""));
    let admin = config.admin().cloned();
    let bound = Bound::bind(SocketAddr::from(([127, 0, 0, 1], 0)))
        .await
        .unwrap();
    let addr = bound.local_addr();
    let (tx, rx) = tokio::sync::oneshot::channel::<()>();
    let task = tokio::spawn(bound.serve(admin, async move { drop(rx.await) }));
    for auth in ["Bearer", "Bearer ", "Bearer    "] {
        assert_unauthorized(addr, relay_admin::ISSUE_KEY.path, Some(auth)).await;
    }
    tx.send(()).unwrap();
    assert!(tokio::time::timeout(LIMIT, task)
        .await
        .unwrap()
        .unwrap()
        .is_ok());
}
#[cfg(unix)]
#[tokio::test]
async fn credential_not_in_process_output() {
    use std::io::Read;
    use std::process::Stdio;
    let token = secret();
    let hex = sha256_hex(&token);
    let files = admin_files(&hex);
    let mut command = Command::new(EXE);
    command
        .arg(&files.config.0)
        .stdout(Stdio::piped())
        .stderr(Stdio::piped());
    let mut child = Reap(Some(command.spawn().unwrap()));
    let mut stderr = child.0.as_mut().unwrap().stderr.take().unwrap();
    let mut stdout = child.0.as_mut().unwrap().stdout.take().unwrap();
    let mut first = Vec::new();
    let mut byte = [0_u8; 1];
    while first.last() != Some(&b'\n') && stdout.read(&mut byte).unwrap() == 1 {
        first.push(byte[0]);
    }
    let line = String::from_utf8(first).unwrap();
    let addr: SocketAddr = line
        .trim()
        .strip_prefix("listening on ")
        .unwrap()
        .parse()
        .unwrap();
    let good = format!("Bearer {token}");
    let ok = exchange(addr, &admin_request("/admin/v1/keys", Some(&good))).await;
    assert!(ok.starts_with("HTTP/1.1 404"), "{ok}");
    assert_unauthorized(addr, "/admin/v1/keys", Some(&format!("Bearer {token}x"))).await;
    let pid = child.0.as_ref().unwrap().id().to_string();
    assert!(Command::new("kill")
        .args(["-TERM", &pid])
        .status()
        .unwrap()
        .success());
    assert_eq!(wait_exit(&mut child).await.code(), Some(0));
    let mut logged = line;
    stdout.read_to_string(&mut logged).unwrap();
    stderr.read_to_string(&mut logged).unwrap();
    assert!(
        !logged.contains(&token) && !logged.contains(&hex),
        "{logged}"
    );
}
#[test]
fn database_config_redacts_url_and_rejects_invalid() -> Result<(), Box<dyn std::error::Error>> {
    let (pw, uk) = (secret(), secret());
    let url = format!("postgres://user:{pw}@127.0.0.1:1/db");
    let id = format!("{url}?options=-c%20search_path%3Did");
    let srv = "[server]\nlisten = \"127.0.0.1:0\"\n";
    let base = load(srv)?;
    assert!(base.database().is_none() && base.upstream().is_none() && base.models().is_empty());
    let db = format!("[database]\nurl = \"{url}\"\nidentity_url = \"{id}\"\n");
    let up = format!("[upstream]\nurl = \"http://127.0.0.1:1/v1\"\nkey = \"{uk}\"\n");
    let ch = format!(
        "[[channels]]\nchannel = \"ch-openai\"\nurl = \"http://127.0.0.1:1/v1\"\nkey = \"{uk}\"\n"
    );
    let md = "[[models]]\nid = \"gpt-4o-mini\"\nmax_output_tokens = 4096\ninput_minor = 2\ncached_minor = 1\noutput_minor = 10\n";
    let valid = TempFile::write("db-ok", &format!("{srv}{db}{up}{ch}{md}"));
    let cfg = Config::load(&valid.0)?;
    let ldb = cfg.database().ok_or("missing db")?;
    assert!(ldb.url() == url && ldb.identity_url() == id);
    assert!(cfg.upstream().is_some() && cfg.channels().len() == 1 && cfg.models().len() == 1);
    let dbg = format!("{cfg:?}");
    assert!(dbg.contains("DatabaseConfig(..)") && dbg.contains("UpstreamConfig(..)"));
    assert!(!dbg.contains(&pw) && !dbg.contains(&uk));
    for bad in [
        format!("{srv}{db}"),
        format!("{srv}{md}"),
        format!("{srv}{up}{md}"),
        format!("{srv}{db}{up}"),
        format!("{srv}{db}{up}{md}"),
        format!("{srv}[database]\nurl = \"\"\nidentity_url = \"x\"\n{up}{ch}{md}"),
        format!("{srv}[database]\nurl = \"x\"\nidentity_url = \"  \"\n{up}{ch}{md}"),
        format!("{srv}{db}extra = 1\n{up}{ch}{md}"),
        format!("{srv}{db}[upstream]\nconnect_timeout_ms = 0\n{ch}{md}"),
        format!("{srv}{db}{up}{ch}[[models]]\nid = \"m\"\nmax_output_tokens = 0\ninput_minor = 1\ncached_minor = 0\noutput_minor = 1\n"),
    ] {
        let msg = load(&bad).err().ok_or("expected parse error")?.to_string();
        assert!(msg.contains("failed to parse config") && !msg.contains("extra"));
        assert!(!msg.contains(&pw) && !msg.contains(&uk));
    }
    let out = run(&[valid.0.as_os_str()]);
    let se = String::from_utf8(out.stderr)?;
    let so = String::from_utf8(out.stdout)?;
    assert!(out.status.code() != Some(0) && se.contains("failed to connect billing database"));
    assert!(!so.contains("listening on") && !se.contains(&pw) && !se.contains(&uk));
    Ok(())
}
#[cfg(unix)]
#[tokio::test]
async fn binary_startup_migrates_real_postgres_catalog() -> Result<(), Box<dyn std::error::Error>> {
    use billing::ports::Wallet;
    use kernel::model::{AccountId, CreditId, Currency, KeyId, Money, RequestId, UnixMillis};
    use sqlx::{AssertSqlSafe, Connection};
    let Some(url) = std::env::var("DATABASE_URL").ok().filter(|u| !u.is_empty()) else {
        let no_ci = std::env::var_os("CI").is_none();
        assert!(no_ci, "DATABASE_URL is required in CI");
        return Ok(());
    };
    let pid = std::process::id();
    let (sb, si) = (format!("boot_b_{pid}"), format!("boot_i_{pid}"));
    let mut c = sqlx::PgConnection::connect(&url).await?;
    for sc in [&sb, &si] {
        let q = AssertSqlSafe(format!("CREATE SCHEMA {sc}"));
        sqlx::query(q).execute(&mut c).await?;
    }
    let sep = if url.contains('?') { '&' } else { '?' };
    let tail = "id = \"gpt-4o-mini\"\nmax_output_tokens = 4096\ninput_minor = 2\ncached_minor = 1\noutput_minor = 10\n";
    let ch_cfg = "[[channels]]\nchannel = \"ch-openai\"\nurl = \"http://127.0.0.1:1/v1/chat/completions\"\nkey = \"sk-up-test\"\n";
    let scoped_b = format!("{url}{sep}options=-c%20search_path%3D{sb}");
    let body = format!("[server]\nlisten = \"127.0.0.1:0\"\n[database]\nurl = \"{url}{sep}options=-c%20search_path%3D{sb}\"\nidentity_url = \"{url}{sep}options=-c%20search_path%3D{si}\"\n{ch_cfg}[[models]]\n{tail}");
    let cfg = TempFile::write("boot", &body);
    let mut cmd = Command::new(EXE);
    cmd.arg(&cfg.0);
    let mut child = Reap::pipe(&mut cmd);
    let addr = child.addr().await;
    let (ttl, dup, mut swept) = (Duration::from_secs(5), run(&[cfg.0.as_os_str()]), false);
    let busy = relay_server::billing::InstanceLock::try_acquire(&scoped_b, ttl).await?;
    let raw = exchange(addr, GET).await;
    let req = "POST /v1/chat/completions HTTP/1.1\r\nHost:h\r\nContent-Type:application/json\r\nContent-Length:2\r\nConnection:close\r\n\r\n{}";
    let chat = exchange(addr, req).await;
    let mq = format!("SELECT to_regclass('{sb}._supply_sqlx_migrations') IS NOT NULL AND to_regclass('{sb}._pricing_sqlx_migrations') IS NOT NULL AND to_regclass('{sb}._sqlx_migrations') IS NOT NULL AND to_regclass('{sb}.relay_instance_lease') IS NOT NULL AND to_regclass('{si}._sqlx_migrations') IS NOT NULL AND to_regclass('{sb}.router_price_review_decisions') IS NOT NULL AND EXISTS(SELECT 1 FROM pg_trigger t JOIN pg_class r ON r.oid=t.tgrelid JOIN pg_namespace n ON n.oid=r.relnamespace WHERE n.nspname='{sb}' AND t.tgname='relay_lease_holds')");
    let mig: bool = sqlx::query_scalar(AssertSqlSafe(mq))
        .fetch_one(&mut c)
        .await?;
    let cpid = child.0.as_ref().ok_or("child")?.id().to_string();
    drop(Command::new("kill").args(["-TERM", &cpid]).status());
    let st = wait_exit(&mut child).await;
    let lock = relay_server::billing::InstanceLock::try_acquire(&scoped_b, ttl)
        .await?
        .expect("lock");
    let clk = billing_memory::ManualClock::new(UnixMillis(1_000));
    let wl = lock.connect_wallet_with_clock(clk).await?.wallet();
    let (acc, key) = (AccountId("b".into()), KeyId("k".into()));
    let (req, credit) = (RequestId("e".into()), CreditId("c".into()));
    let amt = Money {
        currency: Currency::Usd,
        minor_units: 50,
    };
    wl.open_account(&acc, Currency::Usd).await.expect("open");
    wl.credit(&acc, &credit, amt).await.expect("credit");
    let _ = wl.hold(&acc, &req, &key, None, amt).await.expect("hold");
    lock.release().await;
    let mut child2 = Reap::pipe(Command::new(EXE).arg(&cfg.0));
    let _ = child2.addr().await;
    let sq = format!("SELECT state FROM {sb}.holds WHERE account = 'b' AND request = 'e'");
    for _ in 0..200 {
        let qry = sqlx::query_scalar::<_, String>(AssertSqlSafe(sq.clone()));
        if qry.fetch_one(&mut c).await.unwrap_or_default() == "released" {
            swept = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    let p2 = child2.0.as_ref().ok_or("c2")?.id().to_string();
    drop(Command::new("kill").args(["-TERM", &p2]).status());
    assert_eq!(wait_exit(&mut child2).await.code(), Some(0));
    let dq = AssertSqlSafe(format!("DROP SCHEMA IF EXISTS {si}, {sb} CASCADE"));
    sqlx::query(dq).execute(&mut c).await?;
    c.close().await?;
    assert!(busy.is_none() && dup.status.code() != Some(0) && swept);
    assert!(raw.starts_with("HTTP/1.1 200") && mig && st.code() == Some(0));
    let chat_ok = !chat.starts_with("HTTP/1.1 404") && chat.starts_with("HTTP/1.1 401");
    assert!(chat_ok, "{chat}");
    Ok(())
}
#[test]
fn channel_upstream_config_validates_and_redacts_keys() -> Result<(), Box<dyn std::error::Error>> {
    let ck = secret();
    let srv = "[server]\nlisten = \"127.0.0.1:0\"\n";
    let db = "[database]\nurl = \"postgres://u:p@127.0.0.1:1/db\"\nidentity_url = \"postgres://u:p@127.0.0.1:1/id\"\n";
    let up = "[upstream]\nurl = \"http://127.0.0.1:1/v1\"\nkey = \"sk-def\"\n";
    let md = "[[models]]\nid = \"gpt-4o-mini\"\nmax_output_tokens = 4096\ninput_minor = 2\ncached_minor = 1\noutput_minor = 10\n";
    let ch = format!(
        "[[channels]]\nchannel = \"ch-qiniu\"\nurl = \"http://127.0.0.1:2/v1\"\nkey = \"{ck}\"\n"
    );
    let cfg = load(&format!("{srv}{db}{up}{ch}{md}"))?;
    assert_eq!(cfg.channels().len(), 1);
    assert_eq!(cfg.channels()[0].channel(), "ch-qiniu");
    let dbg = format!("{cfg:?}");
    assert!(dbg.contains("ChannelUpstreamConfig(..)") && !dbg.contains(&ck));
    let no_up = load(&format!("{srv}{db}{ch}{md}"))?;
    assert!(no_up.upstream().is_none() && no_up.channels().len() == 1);
    let only_to = load(&format!(
        "{srv}{db}[upstream]\nconnect_timeout_ms = 1500\n{ch}{md}"
    ))?;
    let up_to = only_to.upstream().ok_or("upstream")?;
    assert_eq!(
        up_to
            .channels_client(only_to.channels())?
            .timeouts()
            .connect(),
        Duration::from_millis(1500)
    );
    assert!(up_to.client().is_err());
    for legacy_bad in [
        format!("{srv}{db}[upstream]\nurl = \"ftp://bad\"\nkey = \"{ck}\"\n{ch}{md}"),
        format!("{srv}{db}[upstream]\nurl = \"not-a-url\"\nkey = \"\"\n{ch}{md}"),
    ] {
        let ok = load(&legacy_bad)?;
        assert!(!format!("{ok:?}").contains(&ck));
        assert!(ok
            .upstream()
            .ok_or("up")?
            .channels_client(ok.channels())
            .is_ok());
    }
    let https_ch = format!(
        "{srv}{db}[[channels]]\nchannel = \"ch-qiniu\"\nurl = \"https://api.qnaigc.com/v1/chat/completions\"\nkey = \"{ck}\"\n{md}"
    );
    let ok_https = load(&https_ch)?;
    assert!(relay_server::UpstreamConfig::default()
        .channels_client(ok_https.channels())
        .is_ok());
    let empty_ch = format!(
        "{srv}{db}{up}[[channels]]\nchannel = \"\"\nurl = \"http://127.0.0.1:2/v1\"\nkey = \"{ck}\"\n{md}"
    );
    let bad_url = format!(
        "{srv}{db}{up}[[channels]]\nchannel = \"ch-qiniu\"\nurl = \"ftp://bad\"\nkey = \"{ck}\"\n{md}"
    );
    let bad_key = format!(
        "{srv}{db}{up}[[channels]]\nchannel = \"ch-qiniu\"\nurl = \"http://127.0.0.1:2/v1\"\nkey = \"\"\n{md}"
    );
    for bad in [
        format!("{srv}{ch}"),
        empty_ch,
        format!("{srv}{db}{up}{ch}{ch}{md}"),
        bad_url,
        bad_key,
    ] {
        let msg = load(&bad).err().ok_or("expected parse error")?.to_string();
        assert!(msg.contains("failed to parse config") && !msg.contains(&ck));
    }
    Ok(())
}
fn post_json_req(path: &str, authorization: Option<&str>, body: &str) -> String {
    let header = authorization.map_or(String::new(), |v| format!("Authorization: {v}\r\n"));
    let len = body.len();
    format!(
        "POST {path} HTTP/1.1\r\nHost: h\r\n{header}Content-Type: application/json\r\n\
         Content-Length: {len}\r\nConnection: close\r\n\r\n{body}"
    )
}
fn get_req(path: &str, authorization: Option<&str>) -> String {
    let header = authorization.map_or(String::new(), |v| format!("Authorization: {v}\r\n"));
    format!("GET {path} HTTP/1.1\r\nHost: h\r\n{header}Connection: close\r\n\r\n")
}
async fn assert_price_reviews_unmounted(addr: SocketAddr, adm: &str) {
    use relay_admin::{BALANCE, LEDGER, UPSERT_CATALOG};
    use relay_admin::{CONFIRM_PRICE_REVIEW, LIST_PRICE_REVIEWS, REJECT_PRICE_REVIEW};
    for path in [
        BALANCE.path,
        LEDGER.path,
        UPSERT_CATALOG.path,
        LIST_PRICE_REVIEWS.path,
        CONFIRM_PRICE_REVIEW.path,
        REJECT_PRICE_REVIEW.path,
    ] {
        assert_unauthorized(addr, path, None).await;
        let resp = exchange(addr, &post_json_req(path, Some(adm), "{}")).await;
        assert!(resp.starts_with("HTTP/1.1 404"), "{path}: {resp}");
    }
}
type UpstreamTask = tokio::task::JoinHandle<Result<(), Box<dyn std::error::Error + Send + Sync>>>;
async fn start_fake_chat_upstream() -> Result<(SocketAddr, UpstreamTask), Box<dyn std::error::Error>>
{
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
    let addr = listener.local_addr()?;
    let task = tokio::spawn(async move {
        let (mut stream, _) =
            tokio::time::timeout(UPSTREAM_ACCEPT_LIMIT, listener.accept()).await??;
        let mut buf = Vec::new();
        let mut chunk = [0_u8; 512];
        loop {
            let n = tokio::time::timeout(LIMIT, stream.read(&mut chunk)).await??;
            if n == 0 {
                break;
            }
            buf.extend_from_slice(&chunk[..n]);
            if let Some(pos) = buf.windows(4).position(|w| w == b"\r\n\r\n") {
                let head = String::from_utf8_lossy(&buf[..pos]);
                let len: usize = head
                    .lines()
                    .find_map(|l| {
                        let (k, v) = l.split_once(':')?;
                        k.eq_ignore_ascii_case("content-length")
                            .then(|| v.trim().parse().ok())
                            .flatten()
                    })
                    .unwrap_or(0);
                if buf.len() >= pos + 4 + len {
                    break;
                }
            }
        }
        let body = r#"{"id":"chatcmpl-adm","choices":[],"usage":{"prompt_tokens":10,"completion_tokens":5,"total_tokens":15,"prompt_tokens_details":{"cached_tokens":0,"audio_tokens":0},"completion_tokens_details":{"reasoning_tokens":0,"audio_tokens":0,"accepted_prediction_tokens":0,"rejected_prediction_tokens":0}}}"#;
        let resp = format!(
            "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\n\r\n{body}",
            body.len()
        );
        stream.write_all(resp.as_bytes()).await?;
        stream.flush().await?;
        Ok(())
    });
    Ok((addr, task))
}
#[derive(Default)]
struct StubKeys(std::sync::Mutex<Vec<(String, String)>>);
impl identity::ports::ApiKeys for StubKeys {
    type Error = std::convert::Infallible;
    fn authenticate(
        &self,
        key: &str,
    ) -> impl std::future::Future<Output = Result<Option<identity::model::Principal>, Self::Error>> + Send
    {
        let guard = self
            .0
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let found =
            guard
                .iter()
                .find(|(_, raw)| raw == key)
                .map(|(acc, _)| identity::model::Principal {
                    account: kernel::model::AccountId(acc.clone()),
                    key: kernel::model::KeyId(String::from("k-stub-1")),
                });
        std::future::ready(Ok(found))
    }
    fn limit(
        &self,
        _key: &kernel::model::KeyId,
    ) -> impl std::future::Future<Output = Result<Option<identity::model::KeyLimit>, Self::Error>> + Send
    {
        std::future::ready(Ok(Some(identity::model::KeyLimit {
            spend: None,
            requests_per_minute: None,
        })))
    }
}
impl identity::ports::KeyLifecycle for StubKeys {
    type Error = std::convert::Infallible;
    fn issue(
        &self,
        account: &kernel::model::AccountId,
    ) -> impl std::future::Future<
        Output = Result<
            identity::model::IssuedKey,
            identity::errors::KeyLifecycleError<Self::Error>,
        >,
    > + Send {
        let raw = format!("sk-stub-{}", account.0);
        self.0
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .push((account.0.clone(), raw.clone()));
        std::future::ready(Ok(identity::model::IssuedKey {
            key: kernel::model::KeyId(String::from("k-stub-1")),
            plaintext: identity::model::KeyPlaintext(raw),
            prefix: identity::model::KeyPrefix(String::from("sk-stub")),
        }))
    }
    fn revoke(
        &self,
        _key: &kernel::model::KeyId,
    ) -> impl std::future::Future<
        Output = Result<(), identity::errors::KeyLifecycleError<Self::Error>>,
    > + Send {
        std::future::ready(Ok(()))
    }
    fn disable(
        &self,
        _key: &kernel::model::KeyId,
    ) -> impl std::future::Future<
        Output = Result<(), identity::errors::KeyLifecycleError<Self::Error>>,
    > + Send {
        std::future::ready(Ok(()))
    }
}
struct StubCatalog;
impl supply::ports::Catalog for StubCatalog {
    type Error = std::convert::Infallible;
    fn lookup(
        &self,
        model: &kernel::model::ModelId,
    ) -> impl std::future::Future<
        Output = Result<supply::model::ModelRoute, supply::errors::CatalogError<Self::Error>>,
    > + Send {
        let out = if model.0 == "gpt-4o-mini" {
            Ok(supply::model::ModelRoute {
                model: model.clone(),
                channel: kernel::model::ChannelId(String::from("ch-openai")),
                upstream_model: model.clone(),
            })
        } else {
            Err(supply::errors::CatalogError::Rejected(
                supply::errors::CatalogRejection::UnknownModel,
            ))
        };
        std::future::ready(out)
    }
}
type StubWallet = billing_memory::MemoryWallet<billing_memory::ManualClock>;
struct StubGateway {
    keys: std::sync::Arc<StubKeys>,
    limiter: relay_server::chat::NoLimitReport,
    adapter: relay_openai::OpenAiChat,
    upstream: relay_http::HttpUpstream,
    prices: relay_server::chat::StaticPrices,
    wallet: std::sync::Arc<StubWallet>,
    clock: relay_server::billing::SystemClock,
    spawner: relay_server::chat::TokioSpawn,
    ids: relay_server::chat::AtomicRequestIds,
    config: relay_gateway::GatewayConfig,
}
impl relay_gateway::Services for StubGateway {
    type Keys = StubKeys;
    type Limiter = relay_server::chat::NoLimitReport;
    type Adapter = relay_openai::OpenAiChat;
    type Upstream = relay_http::HttpUpstream;
    type Prices = relay_server::chat::StaticPrices;
    type Wallet = StubWallet;
    type Clock = relay_server::billing::SystemClock;
    type Spawn = relay_server::chat::TokioSpawn;
    type Ids = relay_server::chat::AtomicRequestIds;
    type Report = relay_server::chat::NoLimitReport;
    fn keys(&self) -> &Self::Keys {
        &self.keys
    }
    fn limiter(&self) -> &Self::Limiter {
        &self.limiter
    }
    fn adapter(&self) -> &Self::Adapter {
        &self.adapter
    }
    fn upstream(&self) -> &Self::Upstream {
        &self.upstream
    }
    fn prices(&self) -> &Self::Prices {
        &self.prices
    }
    fn wallet(&self) -> &Self::Wallet {
        &self.wallet
    }
    fn clock(&self) -> &Self::Clock {
        &self.clock
    }
    fn spawner(&self) -> &Self::Spawn {
        &self.spawner
    }
    fn ids(&self) -> &Self::Ids {
        &self.ids
    }
    fn report(&self) -> &Self::Report {
        &self.limiter
    }
    fn config(&self) -> &relay_gateway::GatewayConfig {
        &self.config
    }
    fn candidate_routes(
        &self,
        model: &kernel::model::ModelId,
    ) -> Vec<relay_gateway::CandidateRoute> {
        vec![relay_gateway::CandidateRoute {
            channel: kernel::model::ChannelId(String::from("ch-openai")),
            upstream_model: model.clone(),
        }]
    }
}
fn stub_gateway(
    keys: std::sync::Arc<StubKeys>,
    wallet: std::sync::Arc<StubWallet>,
    up_addr: SocketAddr,
) -> Result<StubGateway, Box<dyn std::error::Error>> {
    let mc = [relay_server::ModelConfig {
        id: String::from("gpt-4o-mini"),
        max_output_tokens: 4096,
        input_minor: 2,
        cached_minor: 1,
        output_minor: 10,
    }];
    let ep = relay_http::ChannelEndpoint::new(
        relay_http::UpstreamUrl::parse(&format!("http://{up_addr}/v1/chat/completions"))?,
        relay_http::UpstreamKey::new("sk-up-stub")?,
    );
    let ch = kernel::model::ChannelId(String::from("ch-openai"));
    let upstream =
        relay_http::HttpUpstream::from_channels([(ch, ep)], relay_http::Timeouts::DEFAULT)?;
    let config = relay_gateway::GatewayConfig {
        channel_capacity: std::num::NonZeroUsize::MIN.saturating_add(15),
        settle_attempts: std::num::NonZeroU32::MIN.saturating_add(2),
        retry_delay: Duration::from_millis(50),
        unreadable_threshold: relay_gateway::UnreadableThreshold::DEFAULT,
    };
    Ok(StubGateway {
        keys,
        limiter: relay_server::chat::NoLimitReport,
        adapter: relay_openai::OpenAiChat::new([mc[0].limit()])?,
        upstream,
        prices: relay_server::chat::StaticPrices::new(&mc),
        wallet,
        clock: relay_server::billing::SystemClock,
        spawner: relay_server::chat::TokioSpawn,
        ids: relay_server::chat::AtomicRequestIds::new(),
        config,
    })
}
#[tokio::test]
async fn serve_chat_with_admin_mounts_admin_and_chat_on_same_port(
) -> Result<(), Box<dyn std::error::Error>> {
    use relay_admin::{CREDIT, ISSUE_KEY, LIST_HOLDS, OPEN_ACCOUNT};
    use relay_server::chat::{CHAT_COMPLETIONS_PATH, MODELS_PATH};
    use relay_server::AdminServices;
    let (up_addr, up_task) = start_fake_chat_upstream().await?;
    let token = secret();
    let cfg = Config::load(&admin_files(&sha256_hex(&token)).config.0)?;
    let wallet = std::sync::Arc::new(StubWallet::default());
    let keys = std::sync::Arc::new(StubKeys::default());
    let admin_svc =
        AdminServices::new(std::sync::Arc::clone(&wallet), std::sync::Arc::clone(&keys))
            .with_wallet(std::sync::Arc::clone(&wallet));
    let gw = stub_gateway(keys, wallet, up_addr)?;
    let bound = Bound::bind(SocketAddr::from(([127, 0, 0, 1], 0))).await?;
    let addr = bound.local_addr();
    let (tx, rx) = tokio::sync::oneshot::channel::<()>();
    let srv = tokio::spawn(bound.serve_chat_with_admin(
        cfg.admin().cloned(),
        relay_server::catalog::Routes::new(StubCatalog),
        relay_gateway::RelayGateway::new(gw),
        admin_svc,
        async move { drop(rx.await) },
    ));
    let adm = format!("Bearer {token}");
    assert!(exchange(addr, GET).await.starts_with("HTTP/1.1 200"));
    assert_unauthorized(addr, OPEN_ACCOUNT.path, None).await;
    assert_unauthorized(addr, OPEN_ACCOUNT.path, Some("Bearer wrong")).await;
    let open = exchange(
        addr,
        &post_json_req(
            OPEN_ACCOUNT.path,
            Some(&adm),
            r#"{"account":"alice","currency":"USD"}"#,
        ),
    )
    .await;
    assert!(
        open.starts_with("HTTP/1.1 200") && open.contains(r#""created""#),
        "{open}"
    );
    let cred = exchange(
        addr,
        &post_json_req(
            CREDIT.path,
            Some(&adm),
            r#"{"account":"alice","credit_id":"c1","amount":{"currency":"USD","minor_units":1000000}}"#,
        ),
    )
    .await;
    assert!(
        cred.starts_with("HTTP/1.1 200") && cred.contains(r#""applied""#),
        "{cred}"
    );
    let issued = exchange(
        addr,
        &post_json_req(ISSUE_KEY.path, Some(&adm), r#"{"account":"alice"}"#),
    )
    .await;
    assert!(issued.starts_with("HTTP/1.1 200"), "{issued}");
    let (_, key_body) = issued.split_once("\r\n\r\n").ok_or("body")?;
    let key_json: serde_json::Value = serde_json::from_str(key_body)?;
    let cust = format!(
        "Bearer {}",
        key_json["plaintext"].as_str().ok_or("plaintext")?
    );
    assert_unauthorized(addr, OPEN_ACCOUNT.path, Some(&cust)).await;
    let holds = exchange(addr, &post_json_req(LIST_HOLDS.path, Some(&adm), "{}")).await;
    assert!(
        holds.starts_with("HTTP/1.1 200") && holds.contains(r#""holds":[]"#),
        "{holds}"
    );
    assert_price_reviews_unmounted(addr, &adm).await;
    let m_unauth = exchange(addr, &get_req(MODELS_PATH, None)).await;
    assert!(m_unauth.starts_with("HTTP/1.1 401"), "{m_unauth}");
    let chat_req =
        r#"{"model":"gpt-4o-mini","max_tokens":16,"messages":[{"role":"user","content":"hi"}]}"#;
    let chat = exchange(
        addr,
        &post_json_req(CHAT_COMPLETIONS_PATH, Some(&cust), chat_req),
    )
    .await;
    assert!(
        chat.starts_with("HTTP/1.1 200") && chat.contains("chatcmpl-adm"),
        "{chat}"
    );
    assert!(up_task.await?.is_ok());
    tx.send(()).map_err(|()| "shutdown")?;
    assert!(tokio::time::timeout(LIMIT, srv).await??.is_ok());
    Ok(())
}
#[cfg(unix)]
#[tokio::test]
async fn binary_without_database_serves_only_healthz() -> Result<(), Box<dyn std::error::Error>> {
    let token = secret();
    let files = admin_files(&sha256_hex(&token));
    let mut cmd = Command::new(EXE);
    cmd.arg(&files.config.0);
    let mut child = Reap::pipe(&mut cmd);
    let addr = child.addr().await;
    assert!(exchange(addr, GET).await.starts_with("HTTP/1.1 200"));
    assert_unauthorized(addr, relay_admin::OPEN_ACCOUNT.path, None).await;
    let auth = format!("Bearer {token}");
    let resp = exchange(
        addr,
        &post_json_req(
            relay_admin::OPEN_ACCOUNT.path,
            Some(&auth),
            r#"{"account":"alice","currency":"USD"}"#,
        ),
    )
    .await;
    assert!(resp.starts_with("HTTP/1.1 404"), "{resp}");
    assert_price_reviews_unmounted(addr, &auth).await;
    let pid = child.0.as_ref().ok_or("child")?.id().to_string();
    drop(Command::new("kill").args(["-TERM", &pid]).status());
    assert_eq!(wait_exit(&mut child).await.code(), Some(0));
    Ok(())
}
#[cfg(unix)]
async fn verify_mounted_admin_models_and_chat(
    addr: SocketAddr,
    token: &str,
    sb: &str,
    c: &mut sqlx::PgConnection,
) -> Result<(), Box<dyn std::error::Error>> {
    use relay_admin::{CREDIT, ISSUE_KEY, LIST_HOLDS, OPEN_ACCOUNT, RELEASE_HOLD, SETTLE_HOLD};
    use relay_server::chat::{CHAT_COMPLETIONS_PATH, MODELS_PATH};
    use sqlx::AssertSqlSafe;
    let adm = format!("Bearer {token}");
    assert!(exchange(addr, GET).await.starts_with("HTTP/1.1 200"));
    assert_unauthorized(addr, OPEN_ACCOUNT.path, None).await;
    assert_unauthorized(addr, LIST_HOLDS.path, Some("Bearer wrong")).await;
    let open = exchange(
        addr,
        &post_json_req(
            OPEN_ACCOUNT.path,
            Some(&adm),
            r#"{"account":"alice","currency":"USD"}"#,
        ),
    )
    .await;
    assert!(
        open.starts_with("HTTP/1.1 200") && open.contains(r#""created""#),
        "{open}"
    );
    let cred = exchange(
        addr,
        &post_json_req(
            CREDIT.path,
            Some(&adm),
            r#"{"account":"alice","credit_id":"d1","amount":{"currency":"USD","minor_units":1000000}}"#,
        ),
    )
    .await;
    assert!(
        cred.starts_with("HTTP/1.1 200") && cred.contains(r#""applied""#),
        "{cred}"
    );
    let issued = exchange(
        addr,
        &post_json_req(ISSUE_KEY.path, Some(&adm), r#"{"account":"alice"}"#),
    )
    .await;
    assert!(issued.starts_with("HTTP/1.1 200"), "{issued}");
    let (_, kb) = issued.split_once("\r\n\r\n").ok_or("key body")?;
    let kj: serde_json::Value = serde_json::from_str(kb)?;
    let cust = format!("Bearer {}", kj["plaintext"].as_str().ok_or("plaintext")?);
    assert_unauthorized(addr, OPEN_ACCOUNT.path, Some(&cust)).await;
    let holds = exchange(addr, &post_json_req(LIST_HOLDS.path, Some(&adm), "{}")).await;
    assert!(
        holds.starts_with("HTTP/1.1 200") && holds.contains(r#""holds":[]"#),
        "{holds}"
    );
    for p in [SETTLE_HOLD.path, RELEASE_HOLD.path] {
        let r = exchange(addr, &post_json_req(p, Some(&adm), "{}")).await;
        assert!(r.starts_with("HTTP/1.1 400"), "{p}: {r}");
    }
    verify_mounted_catalog_upsert(addr, &adm, &cust).await?;
    let pr_sql = format!(
        "INSERT INTO {sb}.selling_price_versions (id, channel, model, input_currency, \
         input_minor, cached_input_currency, cached_input_minor, output_currency, \
         output_minor, effective_at, official, discount, cost_currency, cost_input_minor, \
         cost_cached_input_minor, cost_output_minor) VALUES ('sp-1', 'ch-openai', \
         'gpt-4o-mini', 'USD', 2, 'USD', 1, 'USD', 10, 1, 'off-1', 'pricing:no-discount', \
         'USD', 2, 1, 10)"
    );
    sqlx::query(AssertSqlSafe(pr_sql)).execute(&mut *c).await?;
    let models = exchange(addr, &get_req(MODELS_PATH, Some(&cust))).await;
    assert!(
        models.starts_with("HTTP/1.1 200") && models.contains("gpt-4o-mini"),
        "{models}"
    );
    let chat_body =
        r#"{"model":"gpt-4o-mini","max_tokens":16,"messages":[{"role":"user","content":"hi"}]}"#;
    let chat = exchange(
        addr,
        &post_json_req(CHAT_COMPLETIONS_PATH, Some(&cust), chat_body),
    )
    .await;
    assert!(
        chat.starts_with("HTTP/1.1 200") && chat.contains("chatcmpl-adm"),
        "{chat}"
    );
    verify_mounted_billing_queries(addr, &adm, &cust).await?;
    verify_mounted_price_reviews(addr, &adm, &cust, sb, c).await?;
    Ok(())
}
#[cfg(unix)]
async fn verify_mounted_catalog_upsert(
    addr: SocketAddr,
    adm: &str,
    cust: &str,
) -> Result<(), Box<dyn std::error::Error>> {
    use relay_admin::{CatalogStatusWire as S, UpsertCatalogResponse, UPSERT_CATALOG};
    use relay_server::chat::MODELS_PATH;
    for bad in [None, Some("Bearer wrong"), Some(cust)] {
        assert_unauthorized(addr, UPSERT_CATALOG.path, bad).await;
    }
    for body in [
        "{}",
        r#"{"model":"","channel":"ch-openai","status":"listed","max_output_tokens":4096}"#,
        r#"{"model":"gpt\u0000mini","channel":"ch-openai","status":"listed","max_output_tokens":4096}"#,
        r#"{"model":"gpt-4o-mini","channel":"ch\u0000openai","status":"listed","max_output_tokens":4096}"#,
        r#"{"model":"m","channel":"ch-openai","status":"listed","max_output_tokens":0}"#,
    ] {
        let r = exchange(addr, &post_json_req(UPSERT_CATALOG.path, Some(adm), body)).await;
        assert!(r.starts_with("HTTP/1.1 400"), "{body}: {r}");
    }
    let up = r#"{"model":"gpt-4o-mini","channel":"ch-openai","status":"listed","max_output_tokens":4096}"#;
    let resp: UpsertCatalogResponse = post_json_ok(addr, UPSERT_CATALOG.path, adm, up).await?;
    assert_eq!(
        (
            resp.model.as_str(),
            resp.channel.as_str(),
            resp.status,
            resp.max_output_tokens
        ),
        ("gpt-4o-mini", "ch-openai", S::Listed, 4096)
    );
    assert!(resp.updated_at > 0);
    let tmp_on = r#"{"model":"temp-delist","channel":"ch-openai","status":"listed","max_output_tokens":1024}"#;
    let _: UpsertCatalogResponse = post_json_ok(addr, UPSERT_CATALOG.path, adm, tmp_on).await?;
    let m1 = exchange(addr, &get_req(MODELS_PATH, Some(cust))).await;
    assert!(
        m1.starts_with("HTTP/1.1 200") && m1.contains("temp-delist"),
        "{m1}"
    );
    let tmp_off = r#"{"model":"temp-delist","channel":"ch-openai","status":"delisted","max_output_tokens":1024}"#;
    let del: UpsertCatalogResponse = post_json_ok(addr, UPSERT_CATALOG.path, adm, tmp_off).await?;
    assert_eq!(del.status, S::Delisted);
    let m2 = exchange(addr, &get_req(MODELS_PATH, Some(cust))).await;
    assert!(
        m2.starts_with("HTTP/1.1 200") && !m2.contains("temp-delist"),
        "{m2}"
    );
    Ok(())
}
#[cfg(unix)]
async fn verify_mounted_billing_queries(
    addr: SocketAddr,
    adm: &str,
    cust: &str,
) -> Result<(), Box<dyn std::error::Error>> {
    use relay_admin::{
        BalanceResponse, CurrencyCode, EntryRefWire as E, LedgerAccountWire as A,
        LedgerDirection as D, LedgerResponse, BALANCE, LEDGER,
    };
    for path in [BALANCE.path, LEDGER.path] {
        for bad in [None, Some("Bearer wrong"), Some(cust)] {
            assert_unauthorized(addr, path, bad).await;
        }
        let r = exchange(addr, &post_json_req(path, Some(adm), "{}")).await;
        assert!(r.starts_with("HTTP/1.1 400"), "{path}: {r}");
    }
    let l_req = format!(r#"{{"account":"alice","since":0,"until":{}}}"#, u64::MAX);
    let led = tokio::time::timeout(LIMIT, async {
        loop {
            let l: LedgerResponse = post_json_ok(addr, LEDGER.path, adm, &l_req).await?;
            let settled = l.entries.iter().any(|e| {
                matches!(e.reference, E::Request(_))
                    && matches!(e.account, A::Held(_))
                    && e.direction == D::Debit
            });
            if settled {
                return Ok::<_, Box<dyn std::error::Error>>(l);
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await??;
    assert!(led.entries.iter().any(|e| {
        e.reference == E::Credit("d1".into())
            && e.direction == D::Credit
            && e.amount.minor_units == 1_000_000
    }));
    let b_req = r#"{"account":"alice","currency":"USD"}"#;
    let bal: BalanceResponse = post_json_ok(addr, BALANCE.path, adm, b_req).await?;
    assert_eq!(bal.amount.currency, CurrencyCode::Usd);
    assert!(bal.amount.minor_units > 0 && bal.amount.minor_units < 1_000_000);
    for m in [
        r#"{"account":"ghost","currency":"USD"}"#,
        r#"{"account":"alice","currency":"CNY"}"#,
    ] {
        let r = exchange(addr, &post_json_req(BALANCE.path, Some(adm), m)).await;
        let ok = r.starts_with("HTTP/1.1 404") && r.contains(r#""not_opened""#);
        assert!(ok, "{r}");
    }
    let ghost_all = format!(r#"{{"account":"ghost","since":0,"until":{}}}"#, u64::MAX);
    for g in [
        ghost_all.as_str(),
        r#"{"account":"ghost","since":100,"until":100}"#,
    ] {
        let r = exchange(addr, &post_json_req(LEDGER.path, Some(adm), g)).await;
        let ok = r.starts_with("HTTP/1.1 404") && r.contains(r#""not_opened""#);
        assert!(ok, "{g}: {r}");
    }
    for e_req in [
        r#"{"account":"alice","since":100,"until":100}"#,
        r#"{"account":"alice","since":1,"until":2}"#,
    ] {
        let empty: LedgerResponse = post_json_ok(addr, LEDGER.path, adm, e_req).await?;
        assert_eq!(empty.entries, Vec::new());
    }
    Ok(())
}
#[cfg(unix)]
async fn post_json_ok<T: serde::de::DeserializeOwned>(
    addr: SocketAddr,
    path: &str,
    adm: &str,
    body: &str,
) -> Result<T, Box<dyn std::error::Error>> {
    let raw = exchange(addr, &post_json_req(path, Some(adm), body)).await;
    assert!(raw.starts_with("HTTP/1.1 200"), "{path}: {raw}");
    let (_, payload) = raw.split_once("\r\n\r\n").ok_or("missing body")?;
    Ok(serde_json::from_str(payload)?)
}
#[cfg(unix)]
async fn verify_mounted_price_reviews(
    addr: SocketAddr,
    adm: &str,
    cust: &str,
    sb: &str,
    c: &mut sqlx::PgConnection,
) -> Result<(), Box<dyn std::error::Error>> {
    use relay_admin::{
        PriceReview, PriceReviewList, ReviewState, CONFIRM_PRICE_REVIEW, LIST_PRICE_REVIEWS,
        REJECT_PRICE_REVIEW,
    };
    use sqlx::AssertSqlSafe;
    for path in [
        LIST_PRICE_REVIEWS.path,
        CONFIRM_PRICE_REVIEW.path,
        REJECT_PRICE_REVIEW.path,
    ] {
        for bad in [None, Some("Bearer wrong"), Some(cust)] {
            assert_unauthorized(addr, path, bad).await;
        }
    }
    let empty: PriceReviewList = post_json_ok(addr, LIST_PRICE_REVIEWS.path, adm, "{}").await?;
    assert_eq!(empty.items, Vec::new());
    let cand_sql = format!(
        "INSERT INTO {sb}.selling_candidate_versions (id, channel, model, input_currency, \
         input_minor, cached_input_currency, cached_input_minor, output_currency, \
         output_minor, effective_at, official, discount, cost_currency, cost_input_minor, \
         cost_cached_input_minor, cost_output_minor) VALUES \
         ('cand-cf', 'ch-openai', 'gpt-4o-mini', 'USD', 20, 'USD', 1, 'USD', 80, 200, \
          'off-cf', 'pricing:no-discount', 'USD', 20, 1, 80), \
         ('cand-rj', 'ch-openai', 'gpt-4o-mini', 'USD', 30, 'USD', 1, 'USD', 90, 250, \
          'off-rj', 'pricing:no-discount', 'USD', 30, 1, 90)"
    );
    sqlx::query(AssertSqlSafe(cand_sql))
        .execute(&mut *c)
        .await?;
    let pend_sql = format!(
        "INSERT INTO {sb}.pending_confirmations (id, channel, model, candidate_at, \
         created_at, reasons) VALUES \
         ('p-bin-cf', 'ch-openai', 'gpt-4o-mini', 200, 200, 'price_spike'), \
         ('p-bin-rj', 'ch-openai', 'gpt-4o-mini', 250, 250, 'price_spike')"
    );
    sqlx::query(AssertSqlSafe(pend_sql))
        .execute(&mut *c)
        .await?;
    let listed: PriceReviewList = post_json_ok(addr, LIST_PRICE_REVIEWS.path, adm, "{}").await?;
    assert_eq!(
        listed.items,
        vec![
            PriceReview {
                id: String::from("p-bin-cf"),
                state: ReviewState::Pending,
            },
            PriceReview {
                id: String::from("p-bin-rj"),
                state: ReviewState::Pending,
            },
        ]
    );
    let cf: PriceReview =
        post_json_ok(addr, CONFIRM_PRICE_REVIEW.path, adm, r#"{"id":"p-bin-cf"}"#).await?;
    assert_eq!(
        cf,
        PriceReview {
            id: String::from("p-bin-cf"),
            state: ReviewState::Confirmed,
        }
    );
    let rj: PriceReview =
        post_json_ok(addr, REJECT_PRICE_REVIEW.path, adm, r#"{"id":"p-bin-rj"}"#).await?;
    assert_eq!(
        rj,
        PriceReview {
            id: String::from("p-bin-rj"),
            state: ReviewState::Rejected,
        }
    );
    let after: PriceReviewList = post_json_ok(addr, LIST_PRICE_REVIEWS.path, adm, "{}").await?;
    assert_eq!(after.items, Vec::new());
    let live: bool = sqlx::query_scalar(AssertSqlSafe(format!(
        "SELECT EXISTS (SELECT 1 FROM {sb}.selling_price_versions \
         WHERE channel = 'ch-openai' AND model = 'gpt-4o-mini' AND effective_at = 200) \
         AND NOT EXISTS (SELECT 1 FROM {sb}.selling_price_versions \
         WHERE channel = 'ch-openai' AND model = 'gpt-4o-mini' AND effective_at = 250)"
    )))
    .fetch_one(c)
    .await?;
    assert!(live);
    let miss = exchange(
        addr,
        &post_json_req(CONFIRM_PRICE_REVIEW.path, Some(adm), r#"{"id":"missing"}"#),
    )
    .await;
    let (miss_head, miss_body) = miss.split_once("\r\n\r\n").ok_or("missing 404 body")?;
    assert!(
        miss_head.starts_with("HTTP/1.1 404") && miss_body.is_empty(),
        "{miss}"
    );
    Ok(())
}
#[cfg(unix)]
#[tokio::test]
async fn binary_database_mode_mounts_admin_models_and_chat_on_same_port(
) -> Result<(), Box<dyn std::error::Error>> {
    use sqlx::{AssertSqlSafe, Connection};
    let Some(url) = std::env::var("DATABASE_URL").ok().filter(|u| !u.is_empty()) else {
        let no_ci = std::env::var_os("CI").is_none();
        assert!(no_ci, "DATABASE_URL is required in CI");
        return Ok(());
    };
    let pid = std::process::id();
    let (sb, si) = (format!("admb_{pid}"), format!("admi_{pid}"));
    let mut c = sqlx::PgConnection::connect(&url).await?;
    for sc in [&sb, &si] {
        sqlx::query(AssertSqlSafe(format!("CREATE SCHEMA {sc}")))
            .execute(&mut c)
            .await?;
    }
    let token = secret();
    let hash = TempFile::write("adm-hash", &sha256_hex(&token));
    let hname = hash.0.file_name().and_then(OsStr::to_str).ok_or("hname")?;
    let (up_addr, up_task) = start_fake_chat_upstream().await?;
    let sep = if url.contains('?') { '&' } else { '?' };
    let body = format!(
        "[server]\nlisten = \"127.0.0.1:0\"\n[admin]\ncredential_sha256_file = \"{hname}\"\n\
         [database]\nurl = \"{url}{sep}options=-c%20search_path%3D{sb}\"\n\
         identity_url = \"{url}{sep}options=-c%20search_path%3D{si}\"\n\
         [[channels]]\nchannel = \"ch-openai\"\nurl = \"http://{up_addr}/v1/chat/completions\"\n\
         key = \"sk-up-test\"\n[[models]]\nid = \"gpt-4o-mini\"\nmax_output_tokens = 4096\n\
         input_minor = 2\ncached_minor = 1\noutput_minor = 10\n"
    );
    let cfg = TempFile::write("adm-boot", &body);
    let mut cmd = Command::new(EXE);
    cmd.arg(&cfg.0);
    let mut child = Reap::pipe(&mut cmd);
    let addr = child.addr().await;
    let run = verify_mounted_admin_models_and_chat(addr, &token, &sb, &mut c).await;
    let cpid = child.0.as_ref().ok_or("child")?.id().to_string();
    drop(Command::new("kill").args(["-TERM", &cpid]).status());
    let st = wait_exit(&mut child).await;
    sqlx::query(AssertSqlSafe(format!(
        "DROP SCHEMA IF EXISTS {si}, {sb} CASCADE"
    )))
    .execute(&mut c)
    .await?;
    c.close().await?;
    if run.is_err() {
        up_task.abort();
    }
    run?;
    assert!(up_task.await?.is_ok());
    assert_eq!(st.code(), Some(0));
    Ok(())
}

#[cfg(unix)]
struct LeaseProcessFixture {
    pool: sqlx::PgPool,
    url: String,
    billing: String,
    identity: String,
    scoped: String,
}

#[cfg(unix)]
impl LeaseProcessFixture {
    async fn create(label: &str) -> Option<Self> {
        use sqlx::AssertSqlSafe;
        let Some(url) = std::env::var("DATABASE_URL").ok().filter(|u| !u.is_empty()) else {
            assert!(
                std::env::var_os("CI").is_none(),
                "DATABASE_URL is required in CI"
            );
            return None;
        };
        let pid = std::process::id();
        let billing = format!("lease_b_{label}_{pid}");
        let identity = format!("lease_i_{label}_{pid}");
        let pool = sqlx::postgres::PgPoolOptions::new()
            .after_connect(|conn, _| {
                Box::pin(async move {
                    sqlx::query("SET statement_timeout = '5s'")
                        .execute(conn)
                        .await?;
                    Ok(())
                })
            })
            .connect(&url)
            .await
            .unwrap();
        for schema in [&billing, &identity] {
            sqlx::query(AssertSqlSafe(format!("CREATE SCHEMA {schema}")))
                .execute(&pool)
                .await
                .unwrap();
        }
        let sep = if url.contains('?') { '&' } else { '?' };
        let scoped = format!("{url}{sep}options=-c%20search_path%3D{billing}");
        Some(Self {
            pool,
            url,
            billing,
            identity,
            scoped,
        })
    }

    fn config(&self, addr: SocketAddr) -> TempFile {
        let sep = if self.url.contains('?') { '&' } else { '?' };
        let body = format!(
            "[server]\nlisten = \"{addr}\"\n[database]\nurl = \"{}\"\n\
             identity_url = \"{}{sep}options=-c%20search_path%3D{}\"\n\
             [[channels]]\nchannel = \"lease-test\"\nurl = \"http://127.0.0.1:9/v1\"\n\
             key = \"test-only\"\n[[models]]\nid = \"lease-model\"\nmax_output_tokens = 16\n\
             input_minor = 1\ncached_minor = 1\noutput_minor = 1\n",
            self.scoped, self.url, self.identity
        );
        TempFile::write("lease-process", &body)
    }

    async fn cleanup(self) {
        sqlx::query(sqlx::AssertSqlSafe(format!(
            "DROP SCHEMA IF EXISTS {}, {} CASCADE",
            self.billing, self.identity
        )))
        .execute(&self.pool)
        .await
        .unwrap();
        self.pool.close().await;
    }

    async fn block_renewal(&self) -> sqlx::Transaction<'_, sqlx::Postgres> {
        let mut tx = self.pool.begin().await.unwrap();
        sqlx::query(sqlx::AssertSqlSafe(format!(
            "LOCK TABLE {}.relay_instance_lease IN ACCESS EXCLUSIVE MODE",
            self.billing
        )))
        .execute(&mut *tx)
        .await
        .unwrap();
        tx
    }

    async fn expires_in(&self) -> f64 {
        sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
            "SELECT EXTRACT(EPOCH FROM (expires_at - clock_timestamp()))::float8 FROM {}.relay_instance_lease WHERE id = 1",
            self.billing
        )))
        .fetch_one(&self.pool)
        .await
        .unwrap()
    }
}

#[cfg(unix)]
async fn wait_lease_process_exit(child: &mut Reap, limit: Duration) -> std::process::ExitStatus {
    tokio::time::timeout(limit, async {
        loop {
            if let Some(status) = child.0.as_mut().unwrap().try_wait().unwrap() {
                return status;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    .expect("lease process did not exit within the bound")
}

#[cfg(unix)]
fn launch_lease_process(cfg: &TempFile) -> Reap {
    let mut cmd = Command::new(EXE);
    cmd.arg(&cfg.0);
    Reap::pipe(&mut cmd)
}

#[cfg(unix)]
#[tokio::test]
async fn lease_takeover_stops_http_and_exits_nonzero() {
    use relay_server::billing::InstanceLock;
    let Some(fixture) = LeaseProcessFixture::create("takeover").await else {
        return;
    };
    let cfg = fixture.config(SocketAddr::from(([127, 0, 0, 1], 0)));
    let mut child = launch_lease_process(&cfg);
    let addr = child.addr().await;
    assert!(exchange(addr, GET).await.starts_with("HTTP/1.1 200"));
    sqlx::query(sqlx::AssertSqlSafe(format!(
        "UPDATE {}.relay_instance_lease SET expires_at = clock_timestamp() - interval '1 second'",
        fixture.billing
    )))
    .execute(&fixture.pool)
    .await
    .unwrap();
    let successor = InstanceLock::try_acquire(&fixture.scoped, InstanceLock::DEFAULT_TTL)
        .await
        .unwrap()
        .expect("successor lease");
    let status = wait_lease_process_exit(&mut child, Duration::from_secs(20)).await;
    assert_eq!(status.code(), Some(1));
    assert!(TcpStream::connect(addr).await.is_err());
    successor.ensure_live().await.unwrap();
    successor.release().await;
    fixture.cleanup().await;
}

#[cfg(unix)]
async fn transient_renewal_failure_keeps_service() {
    let Some(fixture) = LeaseProcessFixture::create("transient").await else {
        return;
    };
    let cfg = fixture.config(SocketAddr::from(([127, 0, 0, 1], 0)));
    let mut child = launch_lease_process(&cfg);
    let addr = child.addr().await;
    assert!(exchange(addr, GET).await.starts_with("HTTP/1.1 200"));
    let blocked = fixture.block_renewal().await;
    tokio::time::sleep(Duration::from_secs(16)).await;
    assert!(exchange(addr, GET).await.starts_with("HTTP/1.1 200"));
    blocked.rollback().await.unwrap();
    tokio::time::timeout(Duration::from_secs(7), async {
        while fixture.expires_in().await < 24.0 {
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    })
    .await
    .expect("lease did not recover before its deadline");
    assert!(exchange(addr, GET).await.starts_with("HTTP/1.1 200"));
    let pid = child.0.as_ref().unwrap().id().to_string();
    let killed = Command::new("kill").args(["-TERM", &pid]).status().unwrap();
    assert!(killed.success(), "{killed:?}");
    assert_eq!(wait_exit(&mut child).await.code(), Some(0));
    fixture.cleanup().await;
}

#[cfg(unix)]
async fn local_lease_deadline_stops_http_and_exits_nonzero() {
    let Some(fixture) = LeaseProcessFixture::create("deadline").await else {
        return;
    };
    let cfg = fixture.config(SocketAddr::from(([127, 0, 0, 1], 0)));
    let mut child = launch_lease_process(&cfg);
    let addr = child.addr().await;
    assert!(exchange(addr, GET).await.starts_with("HTTP/1.1 200"));
    let blocked = fixture.block_renewal().await;
    let status = wait_lease_process_exit(&mut child, Duration::from_secs(40)).await;
    assert_eq!(status.code(), Some(1));
    assert!(TcpStream::connect(addr).await.is_err());
    blocked.rollback().await.unwrap();
    fixture.cleanup().await;
}

#[cfg(unix)]
#[tokio::test]
async fn transient_renewal_failure_keeps_service_and_local_deadline_stops_it() {
    tokio::join!(
        transient_renewal_failure_keeps_service(),
        local_lease_deadline_stops_http_and_exits_nonzero(),
    );
}

#[cfg(unix)]
#[tokio::test]
async fn database_startup_bind_failure_releases_lease() {
    use relay_server::billing::InstanceLock;
    let Some(fixture) = LeaseProcessFixture::create("startup").await else {
        return;
    };
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let cfg = fixture.config(listener.local_addr().unwrap());
    let mut child = launch_lease_process(&cfg);
    let status = wait_lease_process_exit(&mut child, Duration::from_secs(15)).await;
    assert_eq!(status.code(), Some(1));
    let count: i64 = sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
        "SELECT COUNT(*) FROM {}.relay_instance_lease",
        fixture.billing
    )))
    .fetch_one(&fixture.pool)
    .await
    .unwrap();
    assert_eq!(count, 0);
    let successor = InstanceLock::try_acquire(&fixture.scoped, InstanceLock::DEFAULT_TTL)
        .await
        .unwrap()
        .expect("released lease can be acquired immediately");
    successor.release().await;
    drop(listener);
    fixture.cleanup().await;
}

#[cfg(unix)]
#[tokio::test]
async fn normal_shutdown_keeps_zero_exit_when_lease_cleanup_is_blocked() {
    let Some(fixture) = LeaseProcessFixture::create("shutdown").await else {
        return;
    };
    let cfg = fixture.config(SocketAddr::from(([127, 0, 0, 1], 0)));
    let mut child = launch_lease_process(&cfg);
    let addr = child.addr().await;
    assert!(exchange(addr, GET).await.starts_with("HTTP/1.1 200"));
    let blocked = fixture.block_renewal().await;
    let pid = child.0.as_ref().unwrap().id().to_string();
    let killed = Command::new("kill").args(["-TERM", &pid]).status().unwrap();
    assert!(killed.success(), "{killed:?}");
    let status = wait_lease_process_exit(&mut child, Duration::from_secs(10)).await;
    assert_eq!(status.code(), Some(0));
    assert!(TcpStream::connect(addr).await.is_err());
    blocked.rollback().await.unwrap();
    fixture.cleanup().await;
}

#[cfg(unix)]
#[tokio::test]
async fn blocked_stderr_does_not_prevent_error_exit() {
    use std::io::Write as _;
    use std::os::fd::OwnedFd;
    use std::os::unix::net::UnixStream;
    use std::process::Stdio;

    let (reader, mut writer) = UnixStream::pair().unwrap();
    writer.set_nonblocking(true).unwrap();
    let payload = [b'x'; 4096];
    loop {
        match writer.write(&payload) {
            Ok(n) => assert!(n > 0),
            Err(err) if err.kind() == std::io::ErrorKind::WouldBlock => break,
            Err(err) => panic!("{err}"),
        }
    }
    writer.set_nonblocking(false).unwrap();
    let fd: OwnedFd = writer.into();
    let mut cmd = Command::new(EXE);
    cmd.stderr(Stdio::from(fd));
    let mut child = Reap(Some(cmd.spawn().unwrap()));
    let status = wait_exit(&mut child).await;
    assert_eq!(status.code(), Some(2));
    drop(reader);
}

#[cfg(unix)]
#[tokio::test]
async fn blocked_stdout_does_not_prevent_startup_lease_loss_exit() {
    use relay_server::billing::InstanceLock;
    use std::io::Write as _;
    use std::os::fd::OwnedFd;
    use std::os::unix::net::UnixStream;
    use std::process::Stdio;

    let Some(fixture) = LeaseProcessFixture::create("stdout").await else {
        return;
    };
    let reservation = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = reservation.local_addr().unwrap();
    let cfg = fixture.config(addr);
    let (reader, mut writer) = UnixStream::pair().unwrap();
    writer.set_nonblocking(true).unwrap();
    let payload = [b'x'; 4096];
    loop {
        match writer.write(&payload) {
            Ok(n) => assert!(n > 0),
            Err(err) if err.kind() == std::io::ErrorKind::WouldBlock => break,
            Err(err) => panic!("{err}"),
        }
    }
    writer.set_nonblocking(false).unwrap();
    let fd: OwnedFd = writer.into();
    let mut cmd = Command::new(EXE);
    cmd.arg(&cfg.0)
        .stdout(Stdio::from(fd))
        .stderr(Stdio::null());
    drop(reservation);
    let mut child = Reap(Some(cmd.spawn().unwrap()));
    tokio::time::timeout(LIMIT, async {
        loop {
            if TcpStream::connect(addr).await.is_ok() {
                break;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    .expect("startup did not bind the listener");
    assert!(child.0.as_mut().unwrap().try_wait().unwrap().is_none());
    sqlx::query(sqlx::AssertSqlSafe(format!(
        "UPDATE {}.relay_instance_lease SET expires_at = clock_timestamp() - interval '1 second'",
        fixture.billing
    )))
    .execute(&fixture.pool)
    .await
    .unwrap();
    let successor = InstanceLock::try_acquire(&fixture.scoped, InstanceLock::DEFAULT_TTL)
        .await
        .unwrap()
        .expect("successor lease");
    let status = wait_lease_process_exit(&mut child, Duration::from_secs(20)).await;
    assert_eq!(status.code(), Some(1));
    assert!(TcpStream::connect(addr).await.is_err());
    successor.ensure_live().await.unwrap();
    successor.release().await;
    drop(reader);
    fixture.cleanup().await;
}

#[tokio::test]
async fn tracked_spawn_admits_only_before_shutdown() {
    use relay_gateway::Spawn;
    use relay_server::chat::ActiveTasks;

    let tasks = ActiveTasks::default();
    let (tx, rx) = tokio::sync::oneshot::channel();
    tasks.spawn(async move {
        let _ = tx.send(());
    });
    tokio::time::timeout(LIMIT, rx).await.unwrap().unwrap();
    tokio::time::timeout(LIMIT, tasks.drain()).await.unwrap();
    let (tx, rx) = tokio::sync::oneshot::channel();
    tasks.spawn(async move {
        let _ = tx.send(());
    });
    assert!(tokio::time::timeout(LIMIT, rx).await.unwrap().is_err());
}

struct SharedLog(std::sync::Arc<std::sync::Mutex<Vec<u8>>>);
impl std::io::Write for SharedLog {
    fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
        self.0
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .extend_from_slice(buf);
        Ok(buf.len())
    }
    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

struct TrackedOpenAiGateway {
    inner: StubGateway,
    tasks: relay_server::chat::ActiveTasks,
    report: relay_server::chat::JsonReport,
}

impl relay_gateway::Services for TrackedOpenAiGateway {
    type Keys = StubKeys;
    type Limiter = relay_server::chat::NoLimitReport;
    type Adapter = relay_openai::OpenAiChat;
    type Upstream = relay_http::HttpUpstream;
    type Prices = relay_server::chat::StaticPrices;
    type Wallet = StubWallet;
    type Clock = relay_server::billing::SystemClock;
    type Spawn = relay_server::chat::ActiveTasks;
    type Ids = relay_server::chat::AtomicRequestIds;
    type Report = relay_server::chat::JsonReport;
    fn keys(&self) -> &Self::Keys {
        &self.inner.keys
    }
    fn limiter(&self) -> &Self::Limiter {
        &self.inner.limiter
    }
    fn adapter(&self) -> &Self::Adapter {
        &self.inner.adapter
    }
    fn upstream(&self) -> &Self::Upstream {
        &self.inner.upstream
    }
    fn prices(&self) -> &Self::Prices {
        &self.inner.prices
    }
    fn wallet(&self) -> &Self::Wallet {
        &self.inner.wallet
    }
    fn clock(&self) -> &Self::Clock {
        &self.inner.clock
    }
    fn spawner(&self) -> &Self::Spawn {
        &self.tasks
    }
    fn ids(&self) -> &Self::Ids {
        &self.inner.ids
    }
    fn report(&self) -> &Self::Report {
        &self.report
    }
    fn config(&self) -> &relay_gateway::GatewayConfig {
        &self.inner.config
    }
    fn candidate_routes(
        &self,
        model: &kernel::model::ModelId,
    ) -> Vec<relay_gateway::CandidateRoute> {
        self.inner.candidate_routes(model)
    }
}

fn chunk_frame(data: &[u8]) -> Vec<u8> {
    let mut out = format!("{:x}\r\n", data.len()).into_bytes();
    out.extend_from_slice(data);
    out.extend_from_slice(b"\r\n");
    out
}

async fn read_http_request(stream: &mut TcpStream) {
    let mut buf = Vec::new();
    let mut tmp = [0_u8; 1024];
    loop {
        let n = tokio::time::timeout(LIMIT, stream.read(&mut tmp))
            .await
            .unwrap()
            .unwrap();
        assert!(n > 0);
        buf.extend_from_slice(&tmp[..n]);
        if let Some(pos) = buf.windows(4).position(|w| w == b"\r\n\r\n") {
            let head = std::str::from_utf8(&buf[..pos]).unwrap();
            let content_len = head
                .lines()
                .find_map(|line| {
                    let (k, v) = line.split_once(':')?;
                    k.eq_ignore_ascii_case("content-length")
                        .then(|| v.trim().parse::<usize>().unwrap())
                })
                .unwrap_or(0);
            if buf.len() >= pos + 4 + content_len {
                return;
            }
        }
    }
}

fn spawn_openai_meter_upstream(
    listener: tokio::net::TcpListener,
    mode: &'static str,
    gate_rx: tokio::sync::oneshot::Receiver<()>,
    eof_tx: tokio::sync::oneshot::Sender<()>,
) -> tokio::task::JoinHandle<()> {
    let sse_head =
        b"HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\nTransfer-Encoding: chunked\r\n\r\n";
    let c1 = b"data: {\"choices\":[{\"index\":0,\"delta\":{\"content\":\"hello\"}}]}\n\n";
    let c2 = b"data: {\"choices\":[{\"index\":0,\"delta\":{\"content\":\" world\"}}]}\n\n";
    let usage = b"data: {\"choices\":[],\"usage\":{\"prompt_tokens\":13,\"completion_tokens\":7,\"total_tokens\":20,\"prompt_tokens_details\":{\"cached_tokens\":3,\"audio_tokens\":0},\"completion_tokens_details\":{\"reasoning_tokens\":0,\"audio_tokens\":0,\"accepted_prediction_tokens\":0,\"rejected_prediction_tokens\":0}}}\n\n";
    let bad = b"data: {not json\n\n";
    let done = b"data: [DONE]\n\n";
    tokio::spawn(async move {
        let (mut sock, _) = tokio::time::timeout(LIMIT, listener.accept())
            .await
            .unwrap()
            .unwrap();
        read_http_request(&mut sock).await;
        sock.write_all(sse_head).await.unwrap();
        match mode {
            "usage_then_bad" => {
                sock.write_all(&chunk_frame(c1)).await.unwrap();
                sock.flush().await.unwrap();
                let _ = gate_rx.await;
                sock.write_all(&chunk_frame(c2)).await.unwrap();
                sock.write_all(&chunk_frame(usage)).await.unwrap();
                sock.write_all(&chunk_frame(bad)).await.unwrap();
                sock.write_all(&chunk_frame(done)).await.unwrap();
                sock.write_all(b"0\r\n\r\n").await.unwrap();
                sock.flush().await.unwrap();
            }
            "mid_error_done" => {
                sock.write_all(&chunk_frame(c1)).await.unwrap();
                sock.flush().await.unwrap();
                let _ = gate_rx.await;
                sock.write_all(&chunk_frame(bad)).await.unwrap();
                sock.write_all(&chunk_frame(c2)).await.unwrap();
                sock.write_all(&chunk_frame(done)).await.unwrap();
                sock.write_all(b"0\r\n\r\n").await.unwrap();
                sock.flush().await.unwrap();
            }
            "mid_error_break" => {
                sock.write_all(&chunk_frame(c1)).await.unwrap();
                sock.flush().await.unwrap();
                let _ = gate_rx.await;
                sock.write_all(&chunk_frame(bad)).await.unwrap();
                sock.flush().await.unwrap();
                drop(sock);
            }
            "eof_before_disconnect" => {
                sock.write_all(&chunk_frame(c1)).await.unwrap();
                sock.write_all(&chunk_frame(c2)).await.unwrap();
                sock.write_all(&chunk_frame(done)).await.unwrap();
                sock.write_all(b"0\r\n\r\n").await.unwrap();
                sock.flush().await.unwrap();
                let _ = sock.shutdown().await;
                let _ = eof_tx.send(());
            }
            _ => panic!("unexpected mode {mode}"),
        }
    })
}

async fn run_openai_meter_gateway_case(
    mode: &'static str,
    deposit: u64,
) -> (i64, usize, u64, String) {
    use billing::ports::{Funding, Wallet};
    use identity::ports::KeyLifecycle;
    use kernel::model::{AccountId, CreditId, Currency, Money, UnixMillis};
    use router::ports::ByteStream;
    use runtime::ports::Gateway;

    let req_body = br#"{"model":"gpt-4o-mini","stream":true,"max_tokens":100,"messages":[{"role":"user","content":"hi"}]}"#;
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let up_addr = listener.local_addr().unwrap();
    let (gate_tx, gate_rx) = tokio::sync::oneshot::channel::<()>();
    let (eof_tx, eof_rx) = tokio::sync::oneshot::channel::<()>();
    let up = spawn_openai_meter_upstream(listener, mode, gate_rx, eof_tx);

    let wallet = std::sync::Arc::new(StubWallet::default());
    let keys = std::sync::Arc::new(StubKeys::default());
    let account = AccountId(String::from("alice"));
    wallet.open_account(&account, Currency::Usd).await.unwrap();
    wallet
        .credit(
            &account,
            &CreditId(format!("c-{mode}")),
            Money {
                currency: Currency::Usd,
                minor_units: deposit,
            },
        )
        .await
        .unwrap();
    let key = keys.issue(&account).await.unwrap().plaintext.0;
    let logs = std::sync::Arc::new(std::sync::Mutex::new(Vec::new()));
    let tasks = relay_server::chat::ActiveTasks::default();
    let inner = stub_gateway(keys, std::sync::Arc::clone(&wallet), up_addr).unwrap();
    let gateway = relay_gateway::RelayGateway::new(TrackedOpenAiGateway {
        inner,
        tasks: tasks.clone(),
        report: relay_server::chat::JsonReport::new(SharedLog(std::sync::Arc::clone(&logs))),
    });
    let mut reply = gateway.handle(&key, Some(mode), req_body).await.unwrap();
    if mode == "eof_before_disconnect" {
        tokio::time::timeout(LIMIT, eof_rx).await.unwrap().unwrap();
        drop(reply);
    } else {
        let first = tokio::time::timeout(LIMIT, reply.body.next_chunk())
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        assert!(String::from_utf8_lossy(&first).contains("hello"));
        drop(reply);
        let _ = gate_tx.send(());
    }
    tokio::time::timeout(LIMIT, up).await.unwrap().unwrap();
    tokio::time::timeout(LIMIT, tasks.drain()).await.unwrap();
    let bal = wallet.balance(&account, Currency::Usd).await.unwrap();
    let open = wallet
        .open_holds_created_before(UnixMillis(u64::MAX))
        .await
        .unwrap();
    let open_amount: u64 = open.iter().map(|h| h.amount.minor_units).sum();
    let log_text = String::from_utf8(
        logs.lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .clone(),
    )
    .unwrap();
    (bal.minor_units, open.len(), open_amount, log_text)
}

#[tokio::test]
async fn openai_meter_with_gateway_preserves_valid_usage_rejects_partial_error_and_handles_queued_disconnect(
) -> Result<(), Box<dyn std::error::Error>> {
    let deposit: u64 = 20_000;
    let dep = i64::try_from(deposit)?;

    let (bal, open, _, logs) = run_openai_meter_gateway_case("usage_then_bad", deposit).await;
    let actual_cost: i64 = 10 * 2 + 3 + 7 * 10;
    assert_eq!(bal, dep - actual_cost);
    assert_eq!(open, 0);
    assert!(!logs.contains("gateway_usage_unreadable"), "{logs}");
    assert!(!logs.contains("gateway_meter_failed"), "{logs}");

    let (bal, open, held_amount, logs) =
        run_openai_meter_gateway_case("mid_error_done", deposit).await;
    assert_eq!(open, 1);
    assert!(held_amount > 0);
    assert_eq!(bal, dep - i64::try_from(held_amount)?);
    assert!(logs.contains("gateway_usage_unreadable"), "{logs}");

    let (bal, open, _, logs) = run_openai_meter_gateway_case("mid_error_break", deposit).await;
    assert_eq!(bal, dep);
    assert_eq!(open, 0);
    assert!(logs.contains("gateway_meter_failed"), "{logs}");

    let (bal, open, _, logs) =
        run_openai_meter_gateway_case("eof_before_disconnect", deposit).await;
    let fallback_cost: i64 = 2 * 2 + 2 * 10;
    assert_eq!(bal, dep - fallback_cost);
    assert_eq!(open, 0);
    assert!(!logs.contains("gateway_usage_unreadable"), "{logs}");
    assert!(!logs.contains("gateway_meter_failed"), "{logs}");

    Ok(())
}
