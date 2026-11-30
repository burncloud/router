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
    let top = load("not_a_field = 1\n[server]\nlisten = \"127.0.0.1:8080\"\n").unwrap_err();
    assert!(top.to_string().contains("not_a_field"), "{top}");
    let nested = load("[server]\nlisten = \"127.0.0.1:8080\"\nnot_a_field = 1\n").unwrap_err();
    assert!(nested.to_string().contains("not_a_field"), "{nested}");
    let absent = load("[server]\n").unwrap_err();
    assert!(absent.to_string().contains("listen"), "{absent}");
    let bad_addr = load("[server]\nlisten = \"not-an-address\"\n").unwrap_err();
    assert!(bad_addr.to_string().contains("listen"), "{bad_addr}");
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
            .serve(async move {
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
    assert!(err.contains("not_a_field"), "{err}");
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let port = listener.local_addr().unwrap().port();
    let body = format!("[server]\nlisten = \"127.0.0.1:{port}\"\n");
    let busy = TempFile::write("busy", &body);
    let output = run(&[busy.0.as_os_str()]);
    assert_ne!(output.status.code(), Some(0));
    drop(listener);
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
