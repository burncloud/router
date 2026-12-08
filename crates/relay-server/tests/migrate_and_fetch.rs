//! 迁移命令与定时抓价进程集成测试（`DATABASE_URL` 离线调度、幂等迁移与本地 `HTTP` 闭环）。

#![forbid(unsafe_code)]
#![deny(warnings)]

use std::collections::VecDeque;
use std::future::{ready, Future};
use std::io::{self, Write};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::{error::Error, path::PathBuf, process::Command, time::Duration};

use kernel::model::{ChannelId, Currency, ModelId, Money, UnixMillis};
use kernel::ports::Clock;
use pricing_fetch::{stop_channel, ScheduleError, StopController, Timer};
use pricing_openai::{OPENAI_PRICING_URL, OPENAI_SOURCE_ID};
use pricing_postgres::NO_DISCOUNT_VERSION_ID;
use relay_gateway::PriceSource;
use relay_server::fetcher::{
    fetch_http, load_config, run_with, FetcherError, PricingConfig, SettingsError, TokioTimer,
    DEFAULT_CHANNEL, DEFAULT_INTERVAL_SECS,
};
use relay_server::migrate::{load_database, run_with_log, MigrateError};
use relay_server::pricing::{connect as connect_pricing, PostgresPrices};
use relay_server::{Config, ConfigError};
use serde_json::Value;
use sqlx::{AssertSqlSafe, Connection, PgConnection};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;

type Res<T = ()> = Result<T, Box<dyn Error>>;
const MIG_EXE: &str = env!("CARGO_BIN_EXE_relay-migrate");
const PRC_EXE: &str = env!("CARGO_BIN_EXE_relay-pricing");
const HEAD: &str = "Flagship models\nPrices per 1M tokens.\nStandard\n### Standard pricing data\n\n| Model | Input | Output | Cached input |\n| --- | --- | --- | --- |\n";
const TIERED: &str = "Flagship models\nPrices per 1M tokens.\nStandard\n### Standard pricing data\n\n| Model | Short context input | Short context output | Short context cached input | Short context 30m write | Short context 12h write | Long context input | Long context output | Long context cached input | Long context 30m write | Long context 12h write |\n| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |\n| gpt-5.4 | $2.50 | $15.00 | $0.25 | - | - | $5.00 | $22.50 | $0.50 | - | - |\n";

fn uid(tag: &str) -> String {
    static N: AtomicU64 = AtomicU64::new(0);
    let n = N.fetch_add(1, Ordering::Relaxed);
    format!("{tag}_{}_{n}", std::process::id())
}
struct Tmp(PathBuf);
impl Tmp {
    fn new(tag: &str, body: &str) -> Self {
        let p = std::env::temp_dir().join(format!("{}.toml", uid(tag)));
        std::fs::write(&p, body).unwrap();
        Self(p)
    }
}
impl Drop for Tmp {
    fn drop(&mut self) {
        let _ = std::fs::remove_file(&self.0);
    }
}
#[derive(Clone, Default)]
struct BufLog(Arc<Mutex<Vec<u8>>>);
impl Write for BufLog {
    fn write(&mut self, b: &[u8]) -> io::Result<usize> {
        lock(&self.0).extend_from_slice(b);
        Ok(b.len())
    }
    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}
struct FakeTimer(Mutex<u64>, u64, StopController);
impl Clock for FakeTimer {
    fn now(&self) -> UnixMillis {
        UnixMillis(*lock(&self.0))
    }
}
impl Timer for FakeTimer {
    fn sleep_until(&self, dl: UnixMillis) -> impl Future<Output = ()> + Send {
        let mut g = lock(&self.0);
        *g = dl.0;
        if dl.0 >= self.1 {
            self.2.stop();
        }
        drop(g);
        ready(())
    }
}
fn lock<T>(m: &Mutex<T>) -> MutexGuard<'_, T> {
    m.lock().unwrap_or_else(PoisonError::into_inner)
}
fn db_url() -> Option<String> {
    let u = std::env::var("DATABASE_URL").ok().filter(|s| !s.is_empty());
    let ok = u.is_some() || std::env::var_os("CI").is_none();
    assert!(ok, "DATABASE_URL required");
    u
}
fn sc_url(base: &str, sc: &str) -> String {
    let sep = if base.contains('?') { '&' } else { '?' };
    format!("{base}{sep}options=-c%20search_path%3D{sc}")
}
async fn exec(base: &str, sql: String) -> Res {
    let mut c = PgConnection::connect(base).await?;
    sqlx::query(AssertSqlSafe(sql)).execute(&mut c).await?;
    c.close().await?;
    Ok(())
}
async fn inspect_mig(base: &str, sb: &str, si: &str) -> Res<(Vec<String>, Vec<String>, [i64; 4])> {
    let mut c = PgConnection::connect(base).await?;
    let q = "SELECT table_name FROM information_schema.tables WHERE table_schema=$1 ORDER BY 1";
    let tm: Vec<String> = sqlx::query_scalar(q).bind(sb).fetch_all(&mut c).await?;
    let ti: Vec<String> = sqlx::query_scalar(q).bind(si).fetch_all(&mut c).await?;
    let mut cnt = [0_i64; 4];
    let specs = [
        (sb, "_sqlx_migrations"),
        (si, "_sqlx_migrations"),
        (sb, "_supply_sqlx_migrations"),
        (sb, "_pricing_sqlx_migrations"),
    ];
    for (s, (sc, t)) in cnt.iter_mut().zip(specs) {
        let sql = AssertSqlSafe(format!("SELECT COUNT(*) FROM {sc}.{t}"));
        *s = sqlx::query_scalar(sql).fetch_one(&mut c).await?;
    }
    c.close().await?;
    Ok((tm, ti, cnt))
}
fn md(i: &str, o: &str) -> String {
    format!("{HEAD}| gpt-4o | {i} | {o} | $1.25 |\n| gpt-4o-mini | $0.15 | $0.60 | - |\n")
}
fn logs(raw: &str) -> Vec<Value> {
    raw.lines()
        .map(|l| serde_json::from_str(l).unwrap())
        .collect()
}
const fn usd(minor_units: u64) -> Money {
    Money {
        currency: Currency::Usd,
        minor_units,
    }
}
fn ch(s: &str) -> ChannelId {
    ChannelId(s.to_owned())
}
fn mid(s: &str) -> ModelId {
    ModelId(s.to_owned())
}
async fn http_once(st: &str, body: String) -> Res<(u16, tokio::task::JoinHandle<()>)> {
    let ln = TcpListener::bind("127.0.0.1:0").await?;
    let (port, st) = (ln.local_addr()?.port(), st.to_owned());
    let h = tokio::spawn(async move {
        let got = tokio::time::timeout(Duration::from_secs(10), ln.accept()).await;
        if let Ok(Ok((mut s, _))) = got {
            let _ = s.read(&mut [0_u8; 1024]).await;
            let n = body.len();
            let r =
                format!("HTTP/1.1 {st}\r\nContent-Length: {n}\r\nConnection: close\r\n\r\n{body}");
            let _ = s.write_all(r.as_bytes()).await;
            let _ = s.shutdown().await;
        }
    });
    Ok((port, h))
}

#[test]
fn config_loading_validates_and_redacts() -> Res {
    let (pw, url) = ("secret-db-pass-9876", OPENAI_PRICING_URL);
    let db = format!("[database]\nurl = \"postgres://u:{pw}@127.0.0.1:1/db\"\nidentity_url = \"postgres://u:{pw}@127.0.0.1:1/id\"\n");
    let min = Tmp::new("min", &db);
    let (ldb, (fdb, def)) = (load_database(&min.0)?, load_config(&min.0)?);
    assert_eq!(fdb, ldb);
    assert_eq!(def.channel().0, DEFAULT_CHANNEL);
    assert_eq!(def.interval().as_millis(), DEFAULT_INTERVAL_SECS * 1_000);
    assert_eq!(def.official_url(), url);
    assert_eq!(format!("{def:?}"), "PricingConfig(..)");
    let plain = Tmp::new("plain", "[server]\nlisten = \"127.0.0.1:0\"\n");
    assert!(Config::load(&plain.0)?.pricing().is_none());
    let full_s = format!("[server]\nlisten = \"127.0.0.1:0\"\n{db}[upstream]\nurl = \"http://127.0.0.1:1/v1\"\nkey = \"sk-t\"\n[[channels]]\nchannel = \"qiniu\"\nurl = \"http://127.0.0.1:1/v1\"\nkey = \"sk-t\"\n[[models]]\nid = \"gpt-4o\"\nmax_output_tokens = 4096\ninput_minor = 1\ncached_minor = 0\noutput_minor = 2\n[pricing]\nchannel = \"qiniu\"\ninterval_secs = 120\nofficial_url = \"http://127.0.0.1:9000/p.md\"\n");
    let full = Tmp::new("full", &full_s);
    let loaded = Config::load(&full.0)?;
    let p_dbg = format!("{:?}", loaded.pricing().unwrap());
    assert_eq!(p_dbg, "PricingConfig(..)");
    let cur = load_config(&full.0)?.1;
    assert_eq!(cur.interval().as_millis(), 120_000);
    assert_eq!(cur.official_url(), "http://127.0.0.1:9000/p.md");
    let bad = |c, iv, u| PricingConfig::new(c, iv, u).unwrap_err();
    for c in ["", "  ", "a\0b"] {
        assert_eq!(bad(c, 60, url), SettingsError::InvalidChannel);
    }
    for iv in [0, u64::MAX] {
        assert_eq!(bad("qiniu", iv, url), SettingsError::InvalidInterval);
    }
    let bad_u = "ftp://a https:// https:///a https://?a=1 https://u:p@h/a https://h/\x7f";
    for u in bad_u.split(' ').chain(["https://h/a b", "https://h/a\nb"]) {
        assert_eq!(bad("qiniu", 60, u), SettingsError::InvalidUrl);
    }
    let typo = format!("{db}[pricng]\ninterval_secs = 10\n");
    let bad_t = [
        "[server]\nlisten = \"127.0.0.1:0\"\n",
        "[database]\nurl = \"\"\nidentity_url = \"x\"\n",
        "[database]\nurl = \"x\"\nidentity_url = \" \"\n",
        typo.as_str(),
    ];
    for raw in bad_t {
        let f = Tmp::new("bad", raw);
        assert!(!load_database(&f.0).unwrap_err().to_string().contains(pw));
        assert!(!load_config(&f.0).unwrap_err().to_string().contains(pw));
    }
    let bp_s = format!("[server]\nlisten = \"127.0.0.1:0\"\n{db}[pricing]\ninterval_secs = 0\n");
    let bp = Tmp::new("bp", &bp_s);
    assert!(matches!(
        Config::load(&bp.0),
        Err(ConfigError::Parse { .. })
    ));
    assert!(matches!(load_config(&bp.0), Err(ConfigError::Parse { .. })));
    let abs = std::env::temp_dir().join(format!("{}.toml", uid("none")));
    assert!(matches!(load_database(&abs), Err(ConfigError::Read { .. })));
    Ok(())
}

#[tokio::test]
async fn migrate_runs_in_order_is_idempotent_and_fails_fast() -> Res {
    let mut bad = Vec::new();
    let r0 = run_with_log("postgres://u:pw@127.0.0.1:1/db", "x", &mut bad).await;
    let e = r0.unwrap_err();
    assert!(matches!(e, MigrateError::Billing(_)) && bad.is_empty());
    assert_eq!(e.to_string(), "billing migration failed");
    let Some(base) = db_url() else {
        return Ok(());
    };
    let (sb, si, sf) = (uid("mig_m"), uid("mig_i"), uid("mig_f"));
    for sc in [&sb, &si, &sf] {
        exec(&base, format!("CREATE SCHEMA {sc}")).await?;
    }
    let mut flog = Vec::new();
    let ie = run_with_log(&sc_url(&base, &sf), "bad", &mut flog).await;
    assert!(matches!(ie, Err(MigrateError::Identity(_))));
    let fe = logs(&String::from_utf8(flog)?);
    assert_eq!((fe.len(), fe[0]["stage"].as_str()), (1, Some("billing")));
    let (mu, iu) = (sc_url(&base, &sb), sc_url(&base, &si));
    let mut log1 = Vec::new();
    run_with_log(&mu, &iu, &mut log1).await?;
    let ev = logs(&String::from_utf8(log1)?);
    let stages: Vec<&str> = ev.iter().map(|v| v["stage"].as_str().unwrap()).collect();
    assert_eq!(stages, ["billing", "identity", "supply", "pricing"]);
    let ok_ev = |v: &Value| v["event"] == "migration_stage" && v["status"] == "ok";
    assert!(ev.iter().all(ok_ev));
    let first = inspect_mig(&base, &sb, &si).await?;
    let need = "_sqlx_migrations _supply_sqlx_migrations _pricing_sqlx_migrations balances holds catalog official_price_versions selling_price_versions";
    assert!(need.split(' ').all(|r| first.0.iter().any(|t| t == r)));
    assert!(first.1.iter().any(|t| t == "api_keys"));
    run_with_log(&mu, &iu, &mut Vec::new()).await?;
    assert_eq!(inspect_mig(&base, &sb, &si).await?, first);
    let cfg_s = format!("[database]\nurl = \"{mu}\"\nidentity_url = \"{iu}\"\n");
    let cfg = Tmp::new("mbin", &cfg_s);
    let out = Command::new(MIG_EXE).arg(&cfg.0).output()?;
    assert!(out.status.success() && logs(&String::from_utf8(out.stderr)?).len() == 4);
    for sc in [&sb, &si, &sf] {
        exec(&base, format!("DROP SCHEMA IF EXISTS {sc} CASCADE")).await?;
    }
    Ok(())
}

#[tokio::test]
async fn fetcher_offline_schedule_updates_qiniu_full_prices_and_logs() -> Res {
    let Some(base) = db_url() else {
        return Ok(());
    };
    let sc = uid("prc_r");
    exec(&base, format!("CREATE SCHEMA {sc}")).await?;
    let store = connect_pricing(&sc_url(&base, &sc)).await?.store().clone();
    let cfg = PricingConfig::new("qiniu", 60, OPENAI_PRICING_URL)?;
    let queue = Arc::new(Mutex::new(VecDeque::from([
        Ok(md("$2.50", "$10.00")),
        Ok(md("$2.50", "$10.00")),
        Ok(md("$2.75", "$11.00")),
        Ok(md("$11.00", "$44.00")),
        Ok(md("$11.00", "$44.00")),
        Err(String::from("secret-upstream-token-xyz")),
        Ok(String::from("not valid markdown")),
        Ok(TIERED.to_owned()),
    ])));
    let (ctrl, stop) = stop_channel();
    let ft = FakeTimer(Mutex::new(10_000), 490_000, ctrl);
    let (log, qr) = (BufLog::default(), Arc::clone(&queue));
    let fetch = move || ready(lock(&qr).pop_front().unwrap());
    let rep = run_with(store.clone(), &cfg, fetch, &ft, &stop, log.clone()).await?;
    assert_eq!(rep.runs, 8);
    let stats = (rep.written_runs, rep.unchanged_runs, rep.failed_runs);
    assert_eq!(stats, (3, 2, 3));
    let raw = String::from_utf8(lock(&log.0).clone())?;
    assert!(!raw.contains("secret-upstream-token-xyz"));
    let ev = logs(&raw);
    assert_eq!(ev[0]["event"], "pricing_fetch_started");
    assert_eq!(ev[0]["source"], OPENAI_SOURCE_ID);
    assert_eq!(ev[0]["channel"], "qiniu");
    assert_eq!(ev[0]["interval_ms"], 60_000);
    let last = ev.last().ok_or("empty")?;
    assert_eq!(last["event"], "pricing_fetch_stopped");
    assert_eq!(last["runs"], 8);
    let cnt = |k, v| ev.iter().filter(|e| e[k] == v).count();
    assert_eq!(cnt("event", "pricing_price_updated"), 4);
    assert_eq!((cnt("status", "promoted"), cnt("status", "queued")), (3, 1));
    assert_eq!(cnt("event", "pricing_confirmation_pending"), 1);
    let fail = ev.iter().filter(|e| e["event"] == "pricing_fetch_failed");
    let kinds: Vec<&str> = fail.map(|e| e["kind"].as_str().unwrap()).collect();
    assert_eq!(kinds, ["fetch", "parse", "store"]);
    let prices = PostgresPrices::new(store.clone());
    let (channel, model) = (ch("qiniu"), mid("gpt-4o"));
    let snap = prices
        .snapshot(&channel, &model, UnixMillis(500_000))
        .await?;
    let version = snap.version();
    assert_eq!(version.discount.0, NO_DISCOUNT_VERSION_ID);
    assert_eq!(version.selling, version.cost);
    assert_eq!(version.selling.input, usd(2_750_000_000));
    assert_eq!(version.selling.cached_input, usd(1_250_000_000));
    assert_eq!(version.selling.output, usd(11_000_000_000));
    let (c2, s2) = stop_channel();
    let ov = FakeTimer(Mutex::new(u64::MAX - 10), u64::MAX, c2);
    let f2 = || ready(Ok(md("$2.75", "$11.00")));
    let r2 = run_with(store, &cfg, f2, &ov, &s2, BufLog::default()).await;
    assert!(matches!(
        r2,
        Err(FetcherError::Schedule(ScheduleError::ClockOverflow { .. }))
    ));
    exec(&base, format!("DROP SCHEMA IF EXISTS {sc} CASCADE")).await
}

#[tokio::test]
async fn binaries_cli_help_exit_codes_and_local_http_fetch() -> Res {
    let t = TokioTimer;
    let t0 = t.now().0;
    assert!(t0 > 1_000_000_000_000);
    t.sleep_until(UnixMillis(t0 + 30)).await;
    assert!(t.now().0 >= t0 + 25);
    let bad = Tmp::new("bb", "bad = true\n");
    let bad_s = bad.0.to_str().unwrap();
    for (exe, u) in [
        (MIG_EXE, "usage: relay-migrate <config>"),
        (PRC_EXE, "usage: relay-pricing <config>"),
    ] {
        let run = |a: &[&str]| Command::new(exe).args(a).output().unwrap();
        for flag in ["--help", "-h"] {
            let out = run(&[flag]);
            assert!(out.status.success() && String::from_utf8(out.stdout)?.trim() == u);
        }
        let no_arg = run(&[]);
        assert_eq!(no_arg.status.code(), Some(2));
        assert_eq!(String::from_utf8(no_arg.stderr)?.trim(), u);
        assert_eq!(run(&["a", "b"]).status.code(), Some(2));
        assert_eq!(run(&[bad_s]).status.code(), Some(1));
    }
    let body = md("$2.50", "$10.00");
    let (p1, s1) = http_once("200 OK", body.clone()).await?;
    let got = fetch_http(format!("http://127.0.0.1:{p1}/p.md")).await?;
    s1.await?;
    assert_eq!(got, body);
    let (p2, s2) = http_once("503 Service Unavailable", String::from("err")).await?;
    let r2 = fetch_http(format!("http://127.0.0.1:{p2}/secret-path")).await;
    s2.await?;
    assert!(!r2.unwrap_err().contains("secret-path"));
    Ok(())
}

#[cfg(unix)]
#[tokio::test]
async fn relay_pricing_binary_fetches_local_http_and_stops_on_sigterm() -> Res {
    use std::io::{BufRead, BufReader};
    use std::process::Stdio;
    use std::time::Instant;

    let Some(base) = db_url() else {
        return Ok(());
    };
    let sc = uid("prc_b");
    exec(&base, format!("CREATE SCHEMA {sc}")).await?;
    let url = sc_url(&base, &sc);
    let (port, srv) = http_once("200 OK", md("$2.50", "$10.00")).await?;
    let cfg_s = format!("[database]\nurl = \"{url}\"\nidentity_url = \"{url}\"\n[pricing]\nchannel = \"qiniu\"\ninterval_secs = 60\nofficial_url = \"http://127.0.0.1:{port}/p.md\"\n");
    let cfg = Tmp::new("plive", &cfg_s);
    let mut cmd = Command::new(PRC_EXE);
    cmd.arg(&cfg.0).stdout(Stdio::null()).stderr(Stdio::piped());
    let mut child = cmd.spawn()?;
    let stderr = child.stderr.take().ok_or("no stderr")?;
    let pid = child.id().to_string();
    let reader = tokio::task::spawn_blocking(move || {
        let (mut out, mut sent, dl) = (Vec::new(), false, Instant::now() + Duration::from_secs(10));
        let sig = |s: &str| Command::new("kill").args([s, pid.as_str()]).status();
        for line in BufReader::new(stderr).lines() {
            let line = line.unwrap();
            let hit = line.contains("_updated\"") || line.contains("_failed\"");
            out.push(line);
            if hit && !sent {
                let _ = sig("-TERM");
                sent = true;
            }
            if Instant::now() > dl {
                let _ = sig("-KILL");
                break;
            }
        }
        out
    });
    let st = tokio::task::spawn_blocking(move || child.wait()).await??;
    let lines = reader.await?;
    srv.abort();
    assert_eq!(st.code(), Some(0), "{lines:?}");
    let ev = logs(&lines.join("\n"));
    let has = |name| ev.iter().any(|e| e["event"] == name);
    assert!(has("pricing_fetch_started") && has("pricing_price_updated"));
    assert!(has("pricing_fetch_stopped"));
    let p = connect_pricing(&url).await?;
    let (c, m) = (ch("qiniu"), mid("gpt-4o"));
    let snap = p.snapshot(&c, &m, UnixMillis(u64::MAX / 2)).await?;
    assert_eq!(snap.version().selling.input, usd(2_500_000_000));
    exec(&base, format!("DROP SCHEMA IF EXISTS {sc} CASCADE")).await
}
