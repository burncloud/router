#![deny(warnings)]
use std::ffi::OsStr;
use std::io::{BufRead, BufReader};
use std::net::SocketAddr;
use std::path::PathBuf;
use std::process::{Command, Output, Stdio};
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
fn exe() -> &'static str {
    env!("CARGO_BIN_EXE_relay-server")
}
fn load(body: &str) -> Result<Config, relay_server::ConfigError> {
    let file = TempFile::write("cfg", body);
    Config::load(&file.0)
}
fn run(args: &[&OsStr]) -> Output {
    Command::new(exe()).args(args).output().unwrap()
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
    let top = load("not_a_field = 1\n[server]\nlisten = \"127.0.0.1:8080\"\n").unwrap_err();
    assert!(top.to_string().contains("not_a_field"), "{top}");
    let nested = load("[server]\nlisten = \"127.0.0.1:8080\"\nnot_a_field = 1\n").unwrap_err();
    assert!(nested.to_string().contains("not_a_field"), "{nested}");
    assert!(load("[server]\n").is_err());
    assert!(load("[server]\nlisten = \"not-an-address\"\n").is_err());
    let path = std::env::temp_dir().join(format!("relay-absent-{}.toml", std::process::id()));
    let missing = Config::load(&path).unwrap_err();
    let shown = missing.to_string();
    assert!(shown.contains(&path.display().to_string()), "{shown}");
}
#[tokio::test]
async fn http_and_shutdown() {
    let (tx, rx) = tokio::sync::oneshot::channel::<()>();
    let listen = SocketAddr::from(([127, 0, 0, 1], 0));
    let bound = Bound::bind(listen).await.unwrap();
    let addr = bound.local_addr();
    let task = tokio::spawn(async move {
        bound
            .serve(async move {
                drop(rx.await);
            })
            .await
    });
    let raw = exchange(addr, GET).await;
    let (head, body) = raw.split_once("\r\n\r\n").unwrap();
    assert!(head.starts_with("HTTP/1.1 200"), "{raw}");
    let plain = head
        .to_ascii_lowercase()
        .contains("text/plain; charset=utf-8");
    assert!(plain, "{head}");
    assert_eq!(body, "ok");
    let missing = exchange(addr, MISS).await;
    assert!(missing.starts_with("HTTP/1.1 404"), "{missing}");
    let posted = exchange(addr, POST).await;
    assert!(posted.contains(" 405"), "{posted}");
    tx.send(()).unwrap();
    let ended = tokio::time::timeout(LIMIT, task).await.unwrap().unwrap();
    assert!(ended.is_ok());
    assert!(TcpStream::connect(addr).await.is_err());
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
    assert!(String::from_utf8(output.stderr)
        .unwrap()
        .contains("not_a_field"));
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let port = listener.local_addr().unwrap().port();
    let body = format!("[server]\nlisten = \"127.0.0.1:{port}\"\n");
    let busy = TempFile::write("busy", &body);
    let output = run(&[busy.0.as_os_str()]);
    assert_ne!(output.status.code(), Some(0));
    drop(listener);
}
#[cfg(unix)]
#[tokio::test]
async fn sigterm_exits_zero() {
    let file = TempFile::write("live", "[server]\nlisten = \"127.0.0.1:0\"\n");
    let mut child = Command::new(exe())
        .arg(&file.0)
        .stdout(Stdio::piped())
        .stderr(Stdio::null())
        .spawn()
        .unwrap();
    let stdout = child.stdout.take().unwrap();
    let joined = tokio::task::spawn_blocking(move || {
        let mut line = String::new();
        BufReader::new(stdout).read_line(&mut line).unwrap();
        line
    });
    let line = tokio::time::timeout(LIMIT, joined).await.unwrap().unwrap();
    let rest = line.trim().strip_prefix("listening on ").unwrap();
    let addr: SocketAddr = rest.parse().unwrap();
    let raw = exchange(addr, GET).await;
    assert!(raw.starts_with("HTTP/1.1 200"), "{raw}");
    assert_eq!(raw.split_once("\r\n\r\n").unwrap().1, "ok");
    let pid = child.id().to_string();
    let killed = Command::new("kill").args(["-TERM", &pid]).status().unwrap();
    assert!(killed.success());
    let joined = tokio::task::spawn_blocking(move || child.wait());
    let waited = tokio::time::timeout(LIMIT, joined).await.unwrap().unwrap();
    let status = waited.unwrap();
    assert_eq!(status.code(), Some(0), "{status}");
}
