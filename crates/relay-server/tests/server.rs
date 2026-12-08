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
    let db = format!(
        "[database]\nurl = \"{url}\"\nidentity_url = \"{id}\"\npending_settlements_dir = \"spool\"\n"
    );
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
        format!("{srv}{db}[upstream]\nurl = \"https://x\"\nkey = \"{uk}\"\n{ch}{md}"),
        format!("{srv}{db}[upstream]\nurl = \"http://127.0.0.1:1/v1\"\nkey = \"\"\n{ch}{md}"),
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
    let body = format!("[server]\nlisten = \"127.0.0.1:0\"\n[database]\nurl = \"{scoped_b}\"\nidentity_url = \"{url}{sep}options=-c%20search_path%3D{si}\"\npending_settlements_dir = \"spool-{pid}\"\n[upstream]\nurl = \"http://127.0.0.1:1/v1/chat/completions\"\nkey = \"sk-up-test\"\n{ch_cfg}[[models]]\n{tail}");
    let cfg = TempFile::write("boot", &body);
    let mut cmd = Command::new(EXE);
    cmd.arg(&cfg.0);
    let mut child = Reap::pipe(&mut cmd);
    let addr = child.addr().await;
    let raw = exchange(addr, GET).await;
    let req = "POST /v1/chat/completions HTTP/1.1\r\nHost:h\r\nContent-Type:application/json\r\nContent-Length:2\r\nConnection:close\r\n\r\n{}";
    let chat = exchange(addr, req).await;
    let mq = format!("SELECT to_regclass('{sb}._supply_sqlx_migrations') IS NOT NULL AND to_regclass('{sb}._pricing_sqlx_migrations') IS NOT NULL AND to_regclass('{sb}._sqlx_migrations') IS NOT NULL AND to_regclass('{sb}.relay_instance_lease') IS NOT NULL AND to_regclass('{si}._sqlx_migrations') IS NOT NULL AND EXISTS(SELECT 1 FROM pg_trigger t JOIN pg_class r ON r.oid=t.tgrelid JOIN pg_namespace n ON n.oid=r.relnamespace WHERE n.nspname='{sb}' AND t.tgname='relay_lease_holds')");
    let mig: bool = sqlx::query_scalar(AssertSqlSafe(mq))
        .fetch_one(&mut c)
        .await?;
    let (ttl, dup, mut swept) = (Duration::from_secs(5), run(&[cfg.0.as_os_str()]), false);
    let busy = relay_server::billing::InstanceLock::try_acquire(&scoped_b, ttl).await?;
    let cpid = child.0.as_ref().ok_or("child")?.id().to_string();
    drop(Command::new("kill").args(["-TERM", &cpid]).status());
    let st = wait_exit(&mut child).await;
    if let Some(lock) = relay_server::billing::InstanceLock::try_acquire(&scoped_b, ttl).await? {
        use billing::ports::Wallet;
        use kernel::model::{AccountId, CreditId, Currency, KeyId, Money, RequestId, UnixMillis};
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
    }
    let _ = std::fs::remove_dir_all(cfg.0.with_file_name(format!("spool-{pid}")));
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
    let db = "[database]\nurl = \"postgres://u:p@127.0.0.1:1/db\"\nidentity_url = \"postgres://u:p@127.0.0.1:1/id\"\npending_settlements_dir = \"spool\"\n";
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
    let empty_ch = format!(
        "{srv}{db}{up}[[channels]]\nchannel = \"\"\nurl = \"http://127.0.0.1:2/v1\"\nkey = \"{ck}\"\n{md}"
    );
    let bad_url = format!(
        "{srv}{db}{up}[[channels]]\nchannel = \"ch-qiniu\"\nurl = \"https://bad\"\nkey = \"{ck}\"\n{md}"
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
