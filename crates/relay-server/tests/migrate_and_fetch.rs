//! 迁移命令与定时抓价进程集成测试（`DATABASE_URL` 离线调度、幂等迁移与本地 `HTTP` 闭环）。

#![forbid(unsafe_code)]
#![deny(warnings)]

use std::future::{ready, Future};
#[cfg(unix)]
use std::os::unix::fs::{OpenOptionsExt, PermissionsExt};
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, SystemTime, UNIX_EPOCH};
use std::{
    collections::VecDeque, error::Error, fs::OpenOptions, io::Write, path::PathBuf,
    process::Command, sync::Mutex,
};

use billing::model as bm;
use kernel::model::{ChannelId, Currency, ModelId, Money, PlatformId, UnixMillis};
use kernel::ports::Clock;
use pricing_fetch::{
    stop_channel, FetchInterval, ScheduleError::ClockOverflow, StopController, Timer,
};
use pricing_openai as po;
use pricing_postgres::{self as pp, PostgresPriceVersions as Store};
use relay_gateway::PriceSource;
use relay_server::{fetcher as rf, migrate as rm, pricing as rp, Config, ConfigError as Ce};
use serde_json::{json, Value};
use sqlx::{AssertSqlSafe, Connection, PgConnection};
use tokio::{io::AsyncReadExt, io::AsyncWriteExt, net::TcpListener};
type Res<T = ()> = Result<T, Box<dyn Error>>;
type Stats = (u64, u64, u64, u64);
type Item<'a> = Result<&'a str, &'a str>;
const MIG_EXE: &str = env!("CARGO_BIN_EXE_relay-migrate");
const PRC_EXE: &str = env!("CARGO_BIN_EXE_relay-pricing");
const P4O: bm::TokenPrices = tp(2_500_000_000, 1_250_000_000, 10_000_000_000);
const P4O_SPIKE: bm::TokenPrices = tp(11_000_000_000, 1_250_000_000, 44_000_000_000);
const HEAD: &str = "Flagship models\nPrices per 1M tokens.\nStandard\n### Standard pricing data\n\n| Model | Input | Output | Cached input |\n| --- | --- | --- | --- |\n";
const TIERED: &str = "Flagship models\nPrices per 1M tokens.\nStandard\n### Standard pricing data\n\n| Model | Short context input | Short context output | Short context cached input | Short context 30m write | Short context 12h write | Long context input | Long context output | Long context cached input | Long context 30m write | Long context 12h write |\n| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |\n| gpt-5.4 | $2.50 | $15.00 | $0.25 | - | - | $5.00 | $22.50 | $0.50 | - | - |\n";
fn uid(tag: &str) -> String {
    static N: AtomicU64 = AtomicU64::new(0);
    let seq = N.fetch_add(1, Ordering::Relaxed);
    format!("{tag}_{}_{seq}", std::process::id())
}
struct Tmp(PathBuf);
impl Tmp {
    fn new(tag: &str, body: &str) -> Self {
        let dt = SystemTime::now().duration_since(UNIX_EPOCH);
        let ns = dt.map_or(0, |dur| dur.as_nanos());
        let path = std::env::temp_dir().join(format!("{}_{ns}.toml", uid(tag)));
        let mut opts = OpenOptions::new();
        opts.write(true).create_new(true);
        #[cfg(unix)]
        opts.mode(0o600);
        let mut file = opts.open(&path).unwrap();
        file.write_all(body.as_bytes()).unwrap();
        Self(path)
    }
}
impl Drop for Tmp {
    fn drop(&mut self) {
        let _ = std::fs::remove_file(&self.0);
    }
}
struct FakeTimer(AtomicU64, u64, StopController);
impl Clock for FakeTimer {
    fn now(&self) -> UnixMillis {
        UnixMillis(self.0.load(Ordering::Relaxed))
    }
}
impl Timer for FakeTimer {
    fn sleep_until(&self, dl: UnixMillis) -> impl Future<Output = ()> + Send {
        self.0.store(dl.0, Ordering::Relaxed);
        if dl.0 >= self.1 {
            self.2.stop();
        }
        ready(())
    }
}
fn db_url() -> Option<String> {
    let url = std::env::var("DATABASE_URL").ok().filter(|s| !s.is_empty());
    let ok = url.is_some() || std::env::var_os("CI").is_none();
    assert!(ok, "DATABASE_URL required");
    url
}
fn sc_url(base: &str, sc: &str) -> String {
    let sep = if base.contains('?') { '&' } else { '?' };
    format!("{base}{sep}options=-c%20search_path%3D{sc}")
}
async fn exec(base: &str, sql: String) -> Res {
    let mut cn = PgConnection::connect(base).await?;
    sqlx::query(AssertSqlSafe(sql)).execute(&mut cn).await?;
    cn.close().await?;
    Ok(())
}
async fn open_db(tag: &str) -> Res<Option<(String, String, Store, String)>> {
    let Some(base) = db_url() else {
        return Ok(None);
    };
    let sc = uid(tag);
    exec(&base, format!("CREATE SCHEMA {sc}")).await?;
    let url = sc_url(&base, &sc);
    let st = rp::connect(&url).await?.store().clone();
    Ok(Some((base, sc, st, url)))
}
async fn inspect_mig(base: &str, sb: &str, si: &str) -> Res<(Vec<String>, Vec<String>, Vec<i64>)> {
    let mut cn = PgConnection::connect(base).await?;
    let q = "SELECT table_name FROM information_schema.tables WHERE table_schema=$1 ORDER BY 1";
    let tm = sqlx::query_scalar(q).bind(sb).fetch_all(&mut cn).await?;
    let ti = sqlx::query_scalar(q).bind(si).fetch_all(&mut cn).await?;
    let cq = AssertSqlSafe(format!("SELECT c FROM (SELECT 1 o,COUNT(*) c FROM {sb}._sqlx_migrations UNION ALL SELECT 2,COUNT(*) FROM {si}._sqlx_migrations UNION ALL SELECT 3,COUNT(*) FROM {sb}._supply_sqlx_migrations UNION ALL SELECT 4,COUNT(*) FROM {sb}._pricing_sqlx_migrations) t ORDER BY o"));
    let cnt = sqlx::query_scalar(cq).fetch_all(&mut cn).await?;
    cn.close().await?;
    Ok((tm, ti, cnt))
}
fn md(inp: &str, out: &str) -> String {
    format!("{HEAD}| gpt-4o | {inp} | {out} | $1.25 |\n| gpt-4o-mini | $0.15 | $0.60 | - |\n")
}
fn logs(raw: &str) -> Vec<Value> {
    let parse = |line| serde_json::from_str(line).unwrap();
    raw.lines().map(parse).collect()
}
fn count_ev(ev: &[Value], key: &str, val: &str) -> usize {
    ev.iter().filter(|entry| entry[key] == val).count()
}
fn events_named<'a>(ev: &'a [Value], name: &str) -> Vec<&'a Value> {
    ev.iter().filter(|entry| entry["event"] == name).collect()
}
fn assert_reset_ev(ev: &[Value], ch: &str, at: u64, prev: (u64, u64)) {
    let resets = events_named(ev, "pricing_sale_coefficient_reset");
    assert_eq!(resets.len(), 1);
    assert_eq!(
        *resets[0],
        json!({
            "event": "pricing_sale_coefficient_reset",
            "id": format!("fetch:coef:{ch}:{at}"),
            "channel": ch,
            "at": at,
            "scope": "channel",
            "previous_numerator": prev.0,
            "previous_denominator": prev.1,
            "numerator": 1_u64,
            "denominator": 1_u64,
            "threshold_review": false
        })
    );
}
fn assert_dedup_evs(ev: &[Value], ch: &str, mdl: &str, want: &[(u64, u64)]) {
    let deduped = events_named(ev, "pricing_pending_deduped");
    assert_eq!(deduped.len(), want.len());
    for (got, &(at, cat)) in deduped.into_iter().zip(want) {
        assert_eq!(
            *got,
            json!({
                "event": "pricing_pending_deduped",
                "channel": ch,
                "model": mdl,
                "at": at,
                "pending_id": format!("fetch:review:{ch}:{mdl}:{cat}"),
                "candidate_at": cat
            })
        );
    }
}
fn assert_dedup_ev(ev: &[Value], ch: &str, mdl: &str, at: u64, cat: u64) {
    assert_dedup_evs(ev, ch, mdl, &[(at, cat)]);
}
async fn put_coef(st: &Store, id: &str, chan: &str, num: u64, at: u64) -> Res {
    let (ch, orig) = (ChannelId(chan.into()), bm::VersionOrigin("ops".into()));
    let cv = pp::SaleCoefficientVersion::new(id.into(), ch, ratio(num, 10), UnixMillis(at), orig);
    st.insert_sale_coefficient(cv)
        .await
        .map_err(|err| format!("{err:?}").into())
}
async fn coef_at(st: &Store, chan: &str, at: u64) -> Res<pp::SaleCoefficientVersion> {
    let ch = ChannelId(chan.into());
    st.sale_coefficient_at(&ch, UnixMillis(at))
        .await
        .map_err(|err| format!("{err:?}").into())
}
async fn pending_list(st: &Store) -> Res<Vec<pp::PendingConfirmation>> {
    st.pending_confirmations()
        .await
        .map_err(|err| format!("{err:?}").into())
}
async fn pending_for(st: &Store, ch: &str) -> Res<Vec<pp::PendingConfirmation>> {
    let all = pending_list(st).await?;
    Ok(all
        .into_iter()
        .filter(|entry| entry.channel.0 == ch)
        .collect())
}
fn mk_selling(
    id: &str,
    chan: &str,
    at: u64,
    prices: bm::TokenPrices,
    official: &str,
) -> bm::SellingPriceVersion {
    bm::SellingPriceVersion {
        id: bm::SellingPriceVersionId(id.into()),
        channel: ChannelId(chan.into()),
        model: ModelId("gpt-4o".into()),
        cost: prices,
        selling: prices,
        effective_at: UnixMillis(at),
        official: bm::OfficialPriceVersionId(official.into()),
        discount: bm::DiscountVersionId(pp::NO_DISCOUNT_VERSION_ID.into()),
    }
}
const fn usd(minor_units: u64) -> Money {
    Money {
        currency: Currency::Usd,
        minor_units,
    }
}
const fn tp(inp: u64, cached: u64, out: u64) -> bm::TokenPrices {
    bm::TokenPrices {
        input: usd(inp),
        cached_input: usd(cached),
        output: usd(out),
    }
}
const fn ratio(numerator: u64, denominator: u64) -> bm::DiscountRatio {
    bm::DiscountRatio {
        numerator,
        denominator,
    }
}
async fn snap(st: &Store, ch: &str, mdl: &str, at: u64) -> Res<bm::SellingPriceVersion> {
    let (ch, mid) = (ChannelId(ch.to_owned()), ModelId(mdl.to_owned()));
    let p = rp::PostgresPrices::new(st.clone());
    let got = p.snapshot(&ch, &mid, UnixMillis(at)).await?;
    Ok(got.version().clone())
}
async fn seed_cand(st: &Store, chan: &str, promote: bool) -> Res {
    let plat = PlatformId(po::OPENAI_PLATFORM_ID.into());
    let at = UnixMillis(10_000);
    let (ch, mid) = (ChannelId(chan.into()), ModelId("gpt-4o".into()));
    let cid = bm::SellingPriceVersionId(format!("cand-{chan}"));
    let fut = st.propose_selling(&ch, &plat, &mid, ratio(1, 1), at, cid);
    fut.await?;
    if promote {
        let th = pricing_guard::ChangeThreshold::default();
        st.promote_candidate(&ch, &mid, at, th).await?;
    }
    Ok(())
}
async fn ticks_cfg(
    st: &Store,
    cfg: &rf::PricingConfig,
    t0: u64,
    it: &[Item<'_>],
    want: Stats,
) -> Res<String> {
    let end = t0 + u64::try_from(it.len())? * cfg.interval().as_millis();
    let own = |r: &Item<'_>| r.map(str::to_owned).map_err(str::to_owned);
    let queue = Mutex::new(it.iter().map(own).collect::<VecDeque<_>>());
    let (mut log, (ctrl, stop)) = (Vec::new(), stop_channel());
    let timer = FakeTimer(AtomicU64::new(t0), end, ctrl);
    let fetch = || ready(queue.lock().unwrap().pop_front().unwrap());
    let r = rf::run_with(st.clone(), cfg, fetch, &timer, &stop, &mut log).await?;
    let got = (r.runs, r.written_runs, r.unchanged_runs, r.failed_runs);
    assert_eq!(got, want);
    Ok(String::from_utf8(log)?)
}
async fn ticks(st: &Store, ch: &str, t0: u64, it: &[Item<'_>], want: Stats) -> Res<String> {
    let cfg = rf::PricingConfig::new(ch, 60, po::OPENAI_PRICING_URL)?;
    ticks_cfg(st, &cfg, t0, it, want).await
}
async fn http_once(st: &str, body: &str) -> Res<(u16, tokio::task::JoinHandle<()>)> {
    let ln = TcpListener::bind("127.0.0.1:0").await?;
    let (n, port) = (body.len(), ln.local_addr()?.port());
    let r = format!("HTTP/1.1 {st}\r\nContent-Length: {n}\r\nConnection: close\r\n\r\n{body}");
    let handle = tokio::spawn(async move {
        let got = tokio::time::timeout(Duration::from_secs(10), ln.accept()).await;
        if let Ok(Ok((mut sock, _))) = got {
            let _ = sock.read(&mut [0_u8; 1024]).await;
            let _ = sock.write_all(r.as_bytes()).await;
            let _ = sock.shutdown().await;
        }
    });
    Ok((port, handle))
}
async fn fetch_once(st: &str, body: &str, path: &str) -> Res<Result<String, String>> {
    let (port, srv) = http_once(st, body).await?;
    let res = rf::fetch_http(format!("http://127.0.0.1:{port}{path}")).await;
    srv.await?;
    Ok(res)
}
#[test]
fn config_loading_validates_and_redacts() -> Res {
    use rf::SettingsError as Se;
    let (pw, url) = ("secret-db-pass-9876", po::OPENAI_PRICING_URL);
    let loc = "http://127.0.0.1:9000/p.md";
    let db = format!("[database]\nurl = \"postgres://u:{pw}@127.0.0.1:1/db\"\nidentity_url = \"postgres://u:{pw}@127.0.0.1:1/id\"\n");
    let min = Tmp::new("min", &db);
    #[cfg(unix)]
    assert_eq!(min.0.metadata()?.permissions().mode() & 0o777, 0o600);
    let (ldb, (fdb, def)) = (rm::load_database(&min.0)?, rf::load_config(&min.0)?);
    assert!(fdb == ldb && def.channel().0 == rf::DEFAULT_CHANNEL && def.official_url() == url);
    let ms = rf::DEFAULT_INTERVAL_SECS * 1_000;
    assert!(def.interval().as_millis() == ms && format!("{def:?}") == "PricingConfig(..)");
    assert_eq!(
        def.pending_ttl().as_millis(),
        rf::DEFAULT_PENDING_TTL_SECS * 1_000
    );
    let custom_ttl = FetchInterval::from_millis(120_000)?;
    assert_eq!(def.with_pending_ttl(custom_ttl).pending_ttl(), custom_ttl);
    let plain = Tmp::new("plain", "[server]\nlisten = \"127.0.0.1:0\"\n");
    let full_s = format!("[server]\nlisten = \"127.0.0.1:0\"\n{db}[upstream]\nurl = \"http://127.0.0.1:1/v1\"\nkey = \"sk-t\"\n[[channels]]\nchannel = \"qiniu\"\nurl = \"http://127.0.0.1:1/v1\"\nkey = \"sk-t\"\n[[models]]\nid = \"gpt-4o\"\nmax_output_tokens = 4096\ninput_minor = 1\ncached_minor = 0\noutput_minor = 2\n[pricing]\nchannel = \"qiniu\"\ninterval_secs = 120\nofficial_url = \"{loc}\"\npending_ttl_secs = 300\n");
    let legacy = Tmp::new("inline", &full_s);
    assert!(matches!(Config::load(&legacy.0), Err(Ce::Parse { .. })));
    let full_s = full_s
        .replacen("key = \"sk-t\"\n", "", 1)
        .replace("key = \"sk-t\"", "key_file = \"fixture.key\"");
    let dir = TmpDir::new("pricing-config")?;
    #[cfg(unix)]
    std::fs::set_permissions(&dir.0, std::fs::Permissions::from_mode(0o700))?;
    let full = Tmp(dir.0.join("gateway.toml"));
    let key = dir.0.join("fixture.key");
    for (path, value) in [(&full.0, full_s.as_str()), (&key, "sk-t")] {
        let mut create = OpenOptions::new();
        create.write(true).create_new(true);
        #[cfg(unix)]
        create.mode(0o600);
        create.open(path)?.write_all(value.as_bytes())?;
    }
    let cur = rf::load_config(&full.0)?.1;
    let ok_f = cur.interval().as_millis() == 120_000 && cur.official_url() == loc;
    assert!(Config::load(&plain.0)?.pricing().is_none() && ok_f);
    assert_eq!(cur.pending_ttl().as_millis(), 300_000);
    let loaded = Config::load(&full.0);
    if cfg!(unix) {
        assert_eq!(
            format!("{:?}", loaded?.pricing()),
            "Some(PricingConfig(..))"
        );
    } else {
        assert!(matches!(loaded, Err(Ce::Parse { .. })));
    }
    let bad = |chan, iv, raw| rf::PricingConfig::new(chan, iv, raw).unwrap_err();
    let bad_u = "ftp://a https:// https:///a https://?a=1 https://u:p@h/a https://h/\x7f";
    let mut bad_urls = bad_u.split(' ').chain(["https://h/a b", "https://h/a\nb"]);
    let bc = ["", "  ", "a\0b"].map(|ch| bad(ch, 60, url));
    let bi = [0, u64::MAX].map(|iv| bad("qiniu", iv, url));
    assert!(bc == [Se::InvalidChannel; 3] && bi == [Se::InvalidInterval; 2]);
    assert!(bad_urls.all(|raw| bad("qiniu", 60, raw) == Se::InvalidUrl));
    let bad_raw = format!("[server]\nlisten = \"127.0.0.1:0\"\n|[database]\nurl = \"\"\nidentity_url = \"x\"\n|[database]\nurl = \"x\"\nidentity_url = \" \"\n|{db}[pricng]\ninterval_secs = 10\n");
    for raw in bad_raw.split('|') {
        let tmp = Tmp::new("bad", raw);
        let e1 = rm::load_database(&tmp.0).unwrap_err().to_string();
        let e2 = rf::load_config(&tmp.0).unwrap_err().to_string();
        assert!(!e1.contains(pw) && !e2.contains(pw));
    }
    let bp_s = format!("[server]\nlisten = \"127.0.0.1:0\"\n{db}[pricing]\ninterval_secs = 0\n");
    let bp = Tmp::new("bp", &bp_s);
    assert!(matches!(Config::load(&bp.0), Err(Ce::Parse { .. })));
    assert!(matches!(rf::load_config(&bp.0), Err(Ce::Parse { .. })));
    for raw_ttl in ["0", "9223372036854775807"] {
        let ttl_toml = format!(
            "[server]\nlisten = \"127.0.0.1:0\"\n{db}[pricing]\npending_ttl_secs = {raw_ttl}\n"
        );
        let ttl_cfg = Tmp::new("bt", &ttl_toml);
        assert!(matches!(Config::load(&ttl_cfg.0), Err(Ce::Parse { .. })));
        assert!(matches!(rf::load_config(&ttl_cfg.0), Err(Ce::Parse { .. })));
    }
    let abs = std::env::temp_dir().join(format!("{}.toml", uid("none")));
    assert!(matches!(rm::load_database(&abs), Err(Ce::Read { .. })));
    Ok(())
}
#[tokio::test]
async fn migrate_stops_at_billing_when_tcp_connection_is_refused() -> Res {
    use relay_server::billing::BillingError;
    let socket = tokio::net::TcpSocket::new_v4()?;
    socket.bind("127.0.0.1:0".parse()?)?;
    let url = format!(
        "postgres://u:pw@{}/db?sslmode=disable",
        socket.local_addr()?
    );
    let probe = PgConnection::connect(&url).await;
    assert!(
        matches!(probe, Err(sqlx::Error::Io(e)) if e.kind() == std::io::ErrorKind::ConnectionRefused)
    );

    tokio::time::pause();
    let mut buf = Vec::new();
    let err = rm::run_with_log(&url, "x", &mut buf).await.unwrap_err();
    assert!(matches!(
        err,
        rm::MigrateError::Billing(BillingError::Connect(sqlx::Error::PoolTimedOut))
    ));
    assert_eq!(buf.as_slice(), b"");
    assert_eq!(err.to_string(), "billing migration failed");
    Ok(())
}
#[tokio::test]
async fn migrate_runs_in_order_is_idempotent_and_fails_fast() -> Res {
    use rm::MigrateError as Me;
    let mut buf = Vec::new();
    let listener = TcpListener::bind("127.0.0.1:0").await?;
    let url = format!(
        "postgres://u:pw@{}/db?sslmode=disable",
        listener.local_addr()?
    );
    let reject = async {
        let (mut socket, _) = listener.accept().await?;
        socket.read_u8().await?;
        socket.shutdown().await
    };
    let (r0, rejected) = tokio::time::timeout(Duration::from_secs(10), async {
        tokio::join!(rm::run_with_log(&url, "x", &mut buf), reject)
    })
    .await?;
    rejected?;
    let err = r0.unwrap_err();
    assert!(matches!(err, Me::Billing(_)) && buf.is_empty());
    assert_eq!(err.to_string(), "billing migration failed");
    let Some(base) = db_url() else {
        return Ok(());
    };
    let (sb, si, sf) = (uid("mig_m"), uid("mig_i"), uid("mig_f"));
    for sc in [&sb, &si, &sf] {
        exec(&base, format!("CREATE SCHEMA {sc}")).await?;
    }
    let ie = rm::run_with_log(&sc_url(&base, &sf), "bad", &mut buf).await;
    let fe = logs(std::str::from_utf8(&buf)?);
    assert!(matches!(ie, Err(Me::Identity(_))) && fe.len() == 1 && fe[0]["stage"] == "billing");
    let (mu, iu) = (sc_url(&base, &sb), sc_url(&base, &si));
    buf.clear();
    rm::run_with_log(&mu, &iu, &mut buf).await?;
    let ev = logs(&String::from_utf8(buf)?);
    let stages: Vec<&str> = ev.iter().map(|v| v["stage"].as_str().unwrap()).collect();
    let ok_ev = |val: &Value| val["event"] == "migration_stage" && val["status"] == "ok";
    assert!(stages == ["billing", "identity", "supply", "pricing"] && ev.iter().all(ok_ev));
    let first = inspect_mig(&base, &sb, &si).await?;
    let need = "_sqlx_migrations _supply_sqlx_migrations _pricing_sqlx_migrations balances holds catalog official_price_versions selling_price_versions";
    let has = |req: &str| first.0.iter().any(|tbl| tbl == req);
    assert!(need.split(' ').all(has) && first.1.iter().any(|tbl| tbl == "api_keys"));
    rm::run_with_log(&mu, &iu, &mut Vec::new()).await?;
    assert_eq!(inspect_mig(&base, &sb, &si).await?, first);
    let cfg_s = format!("[database]\nurl = \"{mu}\"\nidentity_url = \"{iu}\"\n");
    let cfg = Tmp::new("mbin", &cfg_s);
    let out = Command::new(MIG_EXE).arg(&cfg.0).output()?;
    assert!(out.status.success() && logs(&String::from_utf8(out.stderr)?).len() == 4);
    let after_bin = inspect_mig(&base, &sb, &si).await?;
    assert!(after_bin
        .0
        .iter()
        .any(|tbl| tbl == "router_price_review_decisions"));
    let out2 = Command::new(MIG_EXE).arg(&cfg.0).output()?;
    assert!(out2.status.success() && logs(&String::from_utf8(out2.stderr)?).len() == 4);
    assert_eq!(inspect_mig(&base, &sb, &si).await?, after_bin);
    for sc in [&sb, &si, &sf] {
        exec(&base, format!("DROP SCHEMA IF EXISTS {sc} CASCADE")).await?;
    }
    Ok(())
}
#[tokio::test]
async fn fetcher_offline_schedule_updates_qiniu_full_prices_and_logs() -> Res {
    use rf::FetcherError::Schedule;
    let Some((base, sc, store, _)) = open_db("prc_r").await? else {
        return Ok(());
    };
    let (p1, p2) = (md("$2.50", "$10.00"), md("$2.75", "$11.00"));
    let p3 = md("$11.00", "$44.00");
    let mut it = vec![Ok(p1.as_str()), Ok(&p1), Ok(&p2), Ok(&p3), Ok(&p3)];
    let err = Err("secret-upstream-token-xyz");
    it.extend([err, Ok("not valid markdown"), Ok(TIERED)]);
    let raw = ticks(&store, "qiniu", 10_000, &it, (8, 3, 2, 3)).await?;
    assert!(!raw.contains("secret-upstream-token-xyz"));
    let ev = logs(&raw);
    assert!(ev[0]["event"] == "pricing_fetch_started" && ev[0]["source"] == po::OPENAI_SOURCE_ID);
    assert!(ev[0]["channel"] == "qiniu" && ev[0]["interval_ms"] == 60_000);
    let last = ev.last().ok_or("empty")?;
    assert!(last["event"] == "pricing_fetch_stopped" && last["runs"] == 8);
    assert_eq!(count_ev(&ev, "event", "pricing_price_updated"), 4);
    assert_eq!(count_ev(&ev, "status", "promoted"), 3);
    assert_eq!(count_ev(&ev, "status", "queued"), 1);
    assert_eq!(count_ev(&ev, "event", "pricing_confirmation_pending"), 1);
    assert_dedup_ev(&ev, "qiniu", "gpt-4o", 250_000, 190_000);
    assert_eq!(pending_list(&store).await?.len(), 1);
    let fail = ev.iter().filter(|e| e["event"] == "pricing_fetch_failed");
    let kinds: Vec<&str> = fail.map(|e| e["kind"].as_str().unwrap()).collect();
    assert_eq!(kinds, ["fetch", "parse", "store"]);
    let ver = snap(&store, "qiniu", "gpt-4o", 500_000).await?;
    let exp = tp(2_750_000_000, 1_250_000_000, 11_000_000_000);
    assert!(ver.selling == exp && ver.cost == exp && ver.discount.0 == pp::NO_DISCOUNT_VERSION_ID);
    let cfg = rf::PricingConfig::new("qiniu", 60, po::OPENAI_PRICING_URL)?;
    let (ctrl, stop) = stop_channel();
    let ov = FakeTimer(AtomicU64::new(u64::MAX - 10), u64::MAX, ctrl);
    let f2 = || ready(Ok(p2.clone()));
    let res = rf::run_with(store, &cfg, f2, &ov, &stop, &mut Vec::new()).await;
    assert!(matches!(res, Err(Schedule(ClockOverflow { .. }))));
    exec(&base, format!("DROP SCHEMA IF EXISTS {sc} CASCADE")).await
}
#[tokio::test]
async fn fetcher_dedupes_pending_same_price_and_enqueues_on_price_change() -> Res {
    let Some((base, sc, store, _)) = open_db("prc_dd").await? else {
        return Ok(());
    };
    let base_md = md("$2.50", "$10.00");
    let spike_a = md("$11.00", "$44.00");
    let spike_b = md("$15.00", "$60.00");
    let same_seq = [
        Ok(base_md.as_str()),
        Ok(spike_a.as_str()),
        Ok(spike_a.as_str()),
        Ok(spike_a.as_str()),
        Ok(spike_a.as_str()),
    ];
    let raw_same = ticks(&store, "qiniu", 10_000, &same_seq, (5, 2, 3, 0)).await?;
    let ev_same = logs(&raw_same);
    assert_eq!(count_ev(&ev_same, "status", "promoted"), 2);
    assert_eq!(count_ev(&ev_same, "status", "queued"), 1);
    assert_eq!(
        count_ev(&ev_same, "event", "pricing_confirmation_pending"),
        1
    );
    assert_dedup_ev(&ev_same, "qiniu", "gpt-4o", 130_000, 70_000);
    let queued = pending_list(&store).await?;
    assert_eq!(queued.len(), 1);
    assert_eq!(queued[0].candidate_at, Some(UnixMillis(70_000)));
    let raw_exact = ticks(&store, "qiniu", 70_000, &[Ok(&spike_a)], (1, 0, 1, 0)).await?;
    let ev_exact = logs(&raw_exact);
    assert_eq!(
        count_ev(&ev_exact, "event", "pricing_confirmation_pending"),
        0
    );
    assert_eq!(count_ev(&ev_exact, "event", "pricing_price_updated"), 0);
    assert_dedup_ev(&ev_exact, "qiniu", "gpt-4o", 70_000, 70_000);
    assert_eq!(pending_list(&store).await?.len(), 1);
    let change_seq = [
        Ok(spike_b.as_str()),
        Ok(spike_b.as_str()),
        Ok(spike_a.as_str()),
        Ok(spike_a.as_str()),
    ];
    let raw_chg = ticks(&store, "qiniu", 310_000, &change_seq, (4, 2, 2, 0)).await?;
    let ev_chg = logs(&raw_chg);
    assert_eq!(count_ev(&ev_chg, "status", "queued"), 2);
    assert_eq!(count_ev(&ev_chg, "event", "pricing_price_updated"), 2);
    assert_eq!(
        count_ev(&ev_chg, "event", "pricing_confirmation_pending"),
        2
    );
    assert_dedup_evs(
        &ev_chg,
        "qiniu",
        "gpt-4o",
        &[(370_000, 310_000), (490_000, 430_000)],
    );
    let queued_chg = pending_list(&store).await?;
    assert_eq!(queued_chg.len(), 3);
    assert_eq!(queued_chg[2].candidate_at, Some(UnixMillis(430_000)));
    assert_eq!(snap(&store, "qiniu", "gpt-4o", 550_000).await?.selling, P4O);
    exec(&base, format!("DROP SCHEMA IF EXISTS {sc} CASCADE")).await
}
#[tokio::test]
async fn fetcher_pending_dedupe_respects_approval_channel_and_floor() -> Res {
    let Some((base, sc, store, _)) = open_db("prc_ap").await? else {
        return Ok(());
    };
    let one_base = format!("{HEAD}| gpt-4o | $2.50 | $10.00 | $1.25 |\n");
    let one_spike = format!("{HEAD}| gpt-4o | $11.00 | $44.00 | $1.25 |\n");
    let pv = |err| format!("{err:?}");
    store
        .insert_selling(mk_selling("sv-qiniu-0", "qiniu", 10_000, P4O, "ov-seed"))
        .await
        .map_err(pv)?;
    let two_spike = [Ok(one_spike.as_str()), Ok(one_spike.as_str())];
    ticks(&store, "qiniu", 10_000, &two_spike, (2, 1, 1, 0)).await?;
    assert_eq!(pending_list(&store).await?.len(), 1);
    store
        .insert_selling(mk_selling("sv-other-0", "other", 5_000, P4O, "ov-seed"))
        .await
        .map_err(pv)?;
    seed_cand(&store, "other", false).await?;
    ticks(&store, "other", 70_000, &two_spike, (2, 1, 1, 0)).await?;
    assert_eq!(pending_list(&store).await?.len(), 2);
    let (qiniu_ch, gpt4o) = (ChannelId("qiniu".into()), ModelId("gpt-4o".into()));
    store
        .confirm_candidate(&qiniu_ch, &gpt4o, UnixMillis(10_000), UnixMillis(100_000))
        .await?;
    ticks(&store, "qiniu", 130_000, &[Ok(&one_spike)], (1, 0, 1, 0)).await?;
    ticks(&store, "qiniu", 190_000, &[Ok(&one_base)], (1, 1, 0, 0)).await?;
    store
        .confirm_candidate(&qiniu_ch, &gpt4o, UnixMillis(190_000), UnixMillis(220_000))
        .await?;
    let raw_re = ticks(&store, "qiniu", 250_000, &two_spike, (2, 1, 1, 0)).await?;
    let ev_re = logs(&raw_re);
    assert_eq!(count_ev(&ev_re, "status", "queued"), 1);
    assert_eq!(count_ev(&ev_re, "event", "pricing_confirmation_pending"), 1);
    assert_eq!(pending_list(&store).await?.len(), 4);
    let raw_back = ticks(&store, "qiniu", 370_000, &[Ok(&one_base)], (1, 1, 0, 0)).await?;
    let ev_back = logs(&raw_back);
    assert_eq!(count_ev(&ev_back, "status", "promoted"), 1);
    assert_eq!(
        count_ev(&ev_back, "event", "pricing_confirmation_pending"),
        0
    );
    assert_eq!(pending_list(&store).await?.len(), 4);
    let ver = snap(&store, "qiniu", "gpt-4o", 400_000).await?;
    assert_eq!(ver.selling, P4O);
    assert_eq!(ver.effective_at, UnixMillis(370_000));
    exec(&base, format!("DROP SCHEMA IF EXISTS {sc} CASCADE")).await
}
#[tokio::test]
async fn fetcher_writes_missing_selling_and_enforces_full_price_coefficient() -> Res {
    let Some((base, sc, store, _)) = open_db("prc_p1").await? else {
        return Ok(());
    };
    let ver = bm::OfficialPriceVersion {
        id: bm::OfficialPriceVersionId(String::from("ov-pre-4o")),
        platform: PlatformId(po::OPENAI_PLATFORM_ID.to_owned()),
        model: ModelId(String::from("gpt-4o")),
        prices: P4O,
        effective_at: UnixMillis(10_000),
        origin: bm::VersionOrigin(String::from("seed")),
    };
    let pv = |err| format!("{err:?}");
    store.insert_official(ver).await.map_err(pv)?;
    let one = format!("{HEAD}| gpt-4o | $2.50 | $10.00 | $1.25 |\n");
    let raw = ticks(&store, "q1", 10_000, &[Ok(&one), Ok(&one)], (2, 1, 1, 0)).await?;
    let ev = logs(&raw);
    let prom = ev.iter().filter(|val| val["status"] == "promoted").count();
    let got = snap(&store, "q1", "gpt-4o", 80_000).await?;
    assert!(prom == 1 && got.official.0 == "ov-pre-4o" && got.selling == P4O);
    seed_cand(&store, "alt", false).await?;
    ticks(&store, "alt", 70_000, &[Ok(&one)], (1, 1, 0, 0)).await?;
    assert_eq!(snap(&store, "alt", "gpt-4o", 80_000).await?.selling, P4O);
    put_coef(&store, "coef-q", "q2", 8, 5_000).await?;
    let page = md("$2.50", "$10.00");
    let two = [Ok(page.as_str()), Ok(&page)];
    let raw_q2 = ticks(&store, "q2", 10_000, &two, (2, 1, 1, 0)).await?;
    assert_reset_ev(&logs(&raw_q2), "q2", 10_000, (8, 10));
    let v4 = snap(&store, "q2", "gpt-4o", 80_000).await?;
    let mini = snap(&store, "q2", "gpt-4o-mini", 80_000).await?;
    assert!(v4.selling == P4O && v4.cost == P4O && mini.selling == tp(150_000_000, 0, 600_000_000));
    assert_eq!(
        coef_at(&store, "q2", 80_000).await?.coefficient,
        ratio(1, 1)
    );
    put_coef(&store, "coef-d", "disc", 12, 5_000).await?;
    seed_cand(&store, "disc", true).await?;
    let pre = snap(&store, "disc", "gpt-4o", 10_000).await?.selling.input;
    assert_eq!(pre, usd(3_000_000_000));
    let raw_disc = ticks(&store, "disc", 70_000, &[Ok(&one)], (1, 1, 0, 0)).await?;
    assert_reset_ev(&logs(&raw_disc), "disc", 70_000, (12, 10));
    assert_eq!(snap(&store, "disc", "gpt-4o", 80_000).await?.selling, P4O);
    put_coef(&store, "coef-same", "same", 8, 70_000).await?;
    let raw_same = ticks(&store, "same", 70_000, &two, (2, 1, 0, 1)).await?;
    let ev_same = logs(&raw_same);
    assert_reset_ev(&ev_same, "same", 130_000, (8, 10));
    assert_eq!(count_ev(&ev_same, "event", "pricing_fetch_failed"), 1);
    let s0 = snap(&store, "same", "gpt-4o", 70_000).await;
    assert!(s0.is_err());
    assert_eq!(snap(&store, "same", "gpt-4o", 140_000).await?.selling, P4O);
    exec(&base, format!("DROP SCHEMA IF EXISTS {sc} CASCADE")).await
}
#[tokio::test]
async fn fetcher_resets_coefficient_when_official_matches_selling() -> Res {
    let Some((base, sc, store, _)) = open_db("prc_al").await? else {
        return Ok(());
    };
    let page = md("$2.50", "$10.00");
    ticks(&store, "al", 10_000, &[Ok(&page)], (1, 1, 0, 0)).await?;
    put_coef(&store, "coef-al-1", "al", 8, 50_000).await?;
    let two = [Ok(page.as_str()), Ok(&page)];
    let raw = ticks(&store, "al", 70_000, &two, (2, 1, 1, 0)).await?;
    let ev = logs(&raw);
    assert_reset_ev(&ev, "al", 70_000, (8, 10));
    assert_eq!(count_ev(&ev, "event", "pricing_price_updated"), 0);
    assert_eq!(count_ev(&ev, "event", "pricing_pending_deduped"), 0);
    assert_eq!(count_ev(&ev, "event", "pricing_confirmation_pending"), 0);
    let coef = coef_at(&store, "al", 130_000).await?;
    assert_eq!(coef.coefficient, ratio(1, 1));
    assert_eq!(coef.effective_at, UnixMillis(70_000));
    let ver = snap(&store, "al", "gpt-4o", 130_000).await?;
    assert_eq!(ver.selling, P4O);
    assert_eq!(ver.effective_at, UnixMillis(10_000));
    put_coef(&store, "coef-al-same", "al", 9, 190_000).await?;
    let raw_same = ticks(&store, "al", 190_000, &two, (2, 1, 0, 1)).await?;
    let ev_same = logs(&raw_same);
    assert_reset_ev(&ev_same, "al", 250_000, (9, 10));
    assert_eq!(count_ev(&ev_same, "event", "pricing_fetch_failed"), 1);
    assert_eq!(count_ev(&ev_same, "event", "pricing_price_updated"), 0);
    assert_eq!(
        coef_at(&store, "al", 260_000).await?.coefficient,
        ratio(1, 1)
    );
    exec(&base, format!("DROP SCHEMA IF EXISTS {sc} CASCADE")).await
}
#[tokio::test]
async fn fetcher_resets_coefficient_and_logs_when_pending_deduped() -> Res {
    let Some((base, sc, store, _)) = open_db("prc_pd").await? else {
        return Ok(());
    };
    let base_md = md("$2.50", "$10.00");
    let spike_a = md("$11.00", "$44.00");
    let spike_b = md("$15.00", "$60.00");
    let init = [Ok(base_md.as_str()), Ok(spike_a.as_str())];
    ticks(&store, "pd", 10_000, &init, (2, 2, 0, 0)).await?;
    assert_eq!(pending_list(&store).await?.len(), 1);
    put_coef(&store, "coef-pd-1", "pd", 8, 100_000).await?;
    let three_a = [
        Ok(spike_a.as_str()),
        Ok(spike_a.as_str()),
        Ok(spike_a.as_str()),
    ];
    let raw_same = ticks(&store, "pd", 130_000, &three_a, (3, 1, 2, 0)).await?;
    let ev_same = logs(&raw_same);
    assert_reset_ev(&ev_same, "pd", 130_000, (8, 10));
    assert_dedup_ev(&ev_same, "pd", "gpt-4o", 130_000, 70_000);
    assert_eq!(count_ev(&ev_same, "event", "pricing_price_updated"), 0);
    assert_eq!(
        count_ev(&ev_same, "event", "pricing_confirmation_pending"),
        0
    );
    assert_eq!(pending_list(&store).await?.len(), 1);
    assert_eq!(
        coef_at(&store, "pd", 250_000).await?.coefficient,
        ratio(1, 1)
    );
    ticks(&store, "pd", 310_000, &[Ok(&spike_b)], (1, 1, 0, 0)).await?;
    assert_eq!(pending_list(&store).await?.len(), 2);
    put_coef(&store, "coef-pd-2", "pd", 12, 340_000).await?;
    let two_a = [Ok(spike_a.as_str()), Ok(spike_a.as_str())];
    let raw_back = ticks(&store, "pd", 370_000, &two_a, (2, 1, 1, 0)).await?;
    let ev_back = logs(&raw_back);
    assert_reset_ev(&ev_back, "pd", 370_000, (12, 10));
    assert_eq!(count_ev(&ev_back, "status", "queued"), 1);
    assert_eq!(count_ev(&ev_back, "event", "pricing_price_updated"), 1);
    assert_eq!(
        count_ev(&ev_back, "event", "pricing_confirmation_pending"),
        1
    );
    assert_dedup_ev(&ev_back, "pd", "gpt-4o", 430_000, 370_000);
    assert_eq!(pending_list(&store).await?.len(), 3);
    assert_eq!(
        coef_at(&store, "pd", 440_000).await?.coefficient,
        ratio(1, 1)
    );
    exec(&base, format!("DROP SCHEMA IF EXISTS {sc} CASCADE")).await
}
#[tokio::test]
async fn fetcher_requeues_after_drop_back_to_live_price_and_aba() -> Res {
    let Some((base, sc, store, _)) = open_db("prc_fb").await? else {
        return Ok(());
    };
    let one_base = format!("{HEAD}| gpt-4o | $2.50 | $10.00 | $1.25 |\n");
    let one_a = format!("{HEAD}| gpt-4o | $11.00 | $44.00 | $1.25 |\n");
    let one_b = format!("{HEAD}| gpt-4o | $15.00 | $60.00 | $1.25 |\n");
    let drop_seq = [
        Ok(one_base.as_str()),
        Ok(one_a.as_str()),
        Ok(one_base.as_str()),
        Ok(one_a.as_str()),
    ];
    let raw_drop = ticks(&store, "fb", 10_000, &drop_seq, (4, 4, 0, 0)).await?;
    let ev_drop = logs(&raw_drop);
    assert_eq!(count_ev(&ev_drop, "status", "queued"), 2);
    assert_eq!(
        count_ev(&ev_drop, "event", "pricing_confirmation_pending"),
        2
    );
    assert_eq!(count_ev(&ev_drop, "event", "pricing_pending_deduped"), 0);
    let fb_rows = pending_for(&store, "fb").await?;
    let fb_cats: Vec<_> = fb_rows.iter().map(|entry| entry.candidate_at).collect();
    assert_eq!(
        fb_cats,
        [Some(UnixMillis(70_000)), Some(UnixMillis(190_000))]
    );
    assert_eq!(snap(&store, "fb", "gpt-4o", 200_000).await?.selling, P4O);
    ticks(&store, "c1", 310_000, &[Ok(&one_base)], (1, 1, 0, 0)).await?;
    ticks(&store, "c2", 320_000, &[Ok(&one_base)], (1, 1, 0, 0)).await?;
    ticks(&store, "c1", 370_000, &[Ok(&one_a)], (1, 1, 0, 0)).await?;
    ticks(&store, "c2", 380_000, &[Ok(&one_a)], (1, 1, 0, 0)).await?;
    ticks(&store, "c1", 430_000, &[Ok(&one_base)], (1, 1, 0, 0)).await?;
    ticks(&store, "c2", 440_000, &[Ok(&one_base)], (1, 0, 1, 0)).await?;
    assert_eq!(
        snap(&store, "c2", "gpt-4o", 450_000).await?.effective_at,
        UnixMillis(320_000)
    );
    ticks(&store, "c1", 490_000, &[Ok(&one_a)], (1, 1, 0, 0)).await?;
    let raw_c2 = ticks(&store, "c2", 500_000, &[Ok(&one_a)], (1, 1, 0, 0)).await?;
    let ev_c2 = logs(&raw_c2);
    assert_eq!(count_ev(&ev_c2, "status", "queued"), 1);
    assert_eq!(count_ev(&ev_c2, "event", "pricing_confirmation_pending"), 1);
    assert_eq!(count_ev(&ev_c2, "event", "pricing_pending_deduped"), 0);
    let c2_rows = pending_for(&store, "c2").await?;
    let c2_cats: Vec<_> = c2_rows.iter().map(|entry| entry.candidate_at).collect();
    assert_eq!(
        c2_cats,
        [Some(UnixMillis(380_000)), Some(UnixMillis(500_000))]
    );
    let aba_seq = [
        Ok(one_base.as_str()),
        Ok(one_a.as_str()),
        Ok(one_b.as_str()),
        Ok(one_a.as_str()),
    ];
    let raw_aba = ticks(&store, "aba", 610_000, &aba_seq, (4, 4, 0, 0)).await?;
    let ev_aba = logs(&raw_aba);
    assert_eq!(count_ev(&ev_aba, "status", "queued"), 3);
    assert_eq!(
        count_ev(&ev_aba, "event", "pricing_confirmation_pending"),
        3
    );
    assert_eq!(count_ev(&ev_aba, "event", "pricing_pending_deduped"), 0);
    let hold_a = [Ok(one_a.as_str()), Ok(one_a.as_str()), Ok(one_a.as_str())];
    let raw_hold = ticks(&store, "aba", 850_000, &hold_a, (3, 0, 3, 0)).await?;
    assert_dedup_ev(&logs(&raw_hold), "aba", "gpt-4o", 850_000, 790_000);
    let aba_rows = pending_for(&store, "aba").await?;
    let aba_cats: Vec<_> = aba_rows.iter().map(|entry| entry.candidate_at).collect();
    assert_eq!(
        aba_cats,
        [
            Some(UnixMillis(670_000)),
            Some(UnixMillis(730_000)),
            Some(UnixMillis(790_000)),
        ]
    );
    exec(&base, format!("DROP SCHEMA IF EXISTS {sc} CASCADE")).await
}
#[tokio::test]
async fn fetcher_logs_deduped_when_non_full_coef_and_aligned_selling_with_pending() -> Res {
    let Some((base, sc, store, _)) = open_db("prc_ln").await? else {
        return Ok(());
    };
    let one_base = format!("{HEAD}| gpt-4o | $2.50 | $10.00 | $1.25 |\n");
    let one_a = format!("{HEAD}| gpt-4o | $11.00 | $44.00 | $1.25 |\n");
    let pv = |err| format!("{err:?}");
    let init = [Ok(one_base.as_str()), Ok(one_a.as_str())];
    ticks(&store, "aln", 10_000, &init, (2, 2, 0, 0)).await?;
    let sv_aln = mk_selling(
        "sv-aln-manual",
        "aln",
        70_000,
        P4O_SPIKE,
        "openai:gpt-4o:70000",
    );
    store.insert_selling(sv_aln).await.map_err(pv)?;
    put_coef(&store, "coef-aln-1", "aln", 8, 100_000).await?;
    let two_a = [Ok(one_a.as_str()), Ok(one_a.as_str())];
    let raw_aln = ticks(&store, "aln", 130_000, &two_a, (2, 1, 1, 0)).await?;
    let ev_aln = logs(&raw_aln);
    assert_reset_ev(&ev_aln, "aln", 130_000, (8, 10));
    assert_dedup_ev(&ev_aln, "aln", "gpt-4o", 130_000, 70_000);
    assert_eq!(count_ev(&ev_aln, "event", "pricing_price_updated"), 0);
    assert_eq!(
        count_ev(&ev_aln, "event", "pricing_confirmation_pending"),
        0
    );
    assert_eq!(pending_for(&store, "aln").await?.len(), 1);
    ticks(&store, "cfm", 310_000, &init, (2, 2, 0, 0)).await?;
    let (cfm_ch, gpt4o) = (ChannelId("cfm".into()), ModelId("gpt-4o".into()));
    store
        .confirm_candidate(&cfm_ch, &gpt4o, UnixMillis(370_000), UnixMillis(370_000))
        .await?;
    put_coef(&store, "coef-cfm-1", "cfm", 8, 400_000).await?;
    let raw_cfm = ticks(&store, "cfm", 430_000, &[Ok(&one_a)], (1, 1, 0, 0)).await?;
    let ev_cfm = logs(&raw_cfm);
    assert_reset_ev(&ev_cfm, "cfm", 430_000, (8, 10));
    assert_eq!(count_ev(&ev_cfm, "event", "pricing_pending_deduped"), 0);
    assert_eq!(count_ev(&ev_cfm, "event", "pricing_price_updated"), 0);
    ticks(&store, "flr", 550_000, &init, (2, 2, 0, 0)).await?;
    let sv_flr = mk_selling(
        "sv-flr-rollback",
        "flr",
        640_000,
        P4O,
        "openai:gpt-4o:550000",
    );
    store.insert_selling(sv_flr).await.map_err(pv)?;
    let raw_flr = ticks(&store, "flr", 670_000, &[Ok(&one_a)], (1, 1, 0, 0)).await?;
    let ev_flr = logs(&raw_flr);
    assert_eq!(count_ev(&ev_flr, "status", "queued"), 1);
    assert_eq!(
        count_ev(&ev_flr, "event", "pricing_confirmation_pending"),
        1
    );
    assert_eq!(count_ev(&ev_flr, "event", "pricing_pending_deduped"), 0);
    let flr_rows = pending_for(&store, "flr").await?;
    let flr_cats: Vec<_> = flr_rows.iter().map(|entry| entry.candidate_at).collect();
    assert_eq!(
        flr_cats,
        [Some(UnixMillis(610_000)), Some(UnixMillis(670_000))]
    );
    exec(&base, format!("DROP SCHEMA IF EXISTS {sc} CASCADE")).await
}
#[tokio::test]
async fn fetcher_expires_pending_after_ttl_and_suppresses_repeated_dedupe_logs() -> Res {
    let Some((base, sc, store, _)) = open_db("prc_tl").await? else {
        return Ok(());
    };
    let one_base = format!("{HEAD}| gpt-4o | $2.50 | $10.00 | $1.25 |\n");
    let one_a = format!("{HEAD}| gpt-4o | $11.00 | $44.00 | $1.25 |\n");
    let ttl = FetchInterval::from_millis(180_000)?;
    let cfg = rf::PricingConfig::new("ttl", 60, po::OPENAI_PRICING_URL)?.with_pending_ttl(ttl);
    let seq = [
        Ok(one_base.as_str()),
        Ok(one_a.as_str()),
        Ok(one_a.as_str()),
        Ok(one_a.as_str()),
        Ok(one_a.as_str()),
        Ok(one_a.as_str()),
        Ok(one_a.as_str()),
    ];
    let raw = ticks_cfg(&store, &cfg, 10_000, &seq, (7, 3, 4, 0)).await?;
    let ev = logs(&raw);
    assert_eq!(count_ev(&ev, "status", "promoted"), 1);
    assert_eq!(count_ev(&ev, "status", "queued"), 2);
    assert_eq!(count_ev(&ev, "event", "pricing_confirmation_pending"), 2);
    assert_dedup_evs(
        &ev,
        "ttl",
        "gpt-4o",
        &[(130_000, 70_000), (310_000, 250_000)],
    );
    let raw_late = ticks_cfg(&store, &cfg, 500_000, &[Ok(&one_a)], (1, 1, 0, 0)).await?;
    let ev_late = logs(&raw_late);
    assert_eq!(count_ev(&ev_late, "status", "queued"), 1);
    assert_eq!(
        count_ev(&ev_late, "event", "pricing_confirmation_pending"),
        1
    );
    assert_eq!(count_ev(&ev_late, "event", "pricing_pending_deduped"), 0);
    let rows = pending_for(&store, "ttl").await?;
    let cats: Vec<_> = rows.iter().map(|entry| entry.candidate_at).collect();
    assert_eq!(
        cats,
        [
            Some(UnixMillis(70_000)),
            Some(UnixMillis(250_000)),
            Some(UnixMillis(500_000)),
        ]
    );
    assert_eq!(snap(&store, "ttl", "gpt-4o", 550_000).await?.selling, P4O);
    exec(&base, format!("DROP SCHEMA IF EXISTS {sc} CASCADE")).await
}
async fn seed_pending_noise(pool: &sqlx::PgPool) -> Res {
    sqlx::query(concat!(
        "INSERT INTO pending_confirmations ",
        "(id, channel, model, candidate_at, created_at, reasons) ",
        "SELECT 'noise:m:' || g::text, 'qiniu', 'gpt-noise-' || g::text, ",
        "10000 + g, 10000 + g, 'price_change:input' ",
        "FROM generate_series(1, 1000) AS g",
    ))
    .execute(pool)
    .await?;
    sqlx::query(concat!(
        "INSERT INTO pending_confirmations ",
        "(id, channel, model, candidate_at, created_at, reasons) ",
        "SELECT 'noise:n:' || g::text, 'qiniu', 'null-model-' || g::text, ",
        "NULL, 20000 + g, 'mapping_failed' ",
        "FROM generate_series(1, 500) AS g",
    ))
    .execute(pool)
    .await?;
    sqlx::query(concat!(
        "INSERT INTO pending_confirmations ",
        "(id, channel, model, candidate_at, created_at, reasons) ",
        "SELECT 'noise:c:' || g::text, 'ch-noise-' || lpad(g::text, 4, '0'), ",
        "'gpt-4o', 30000 + g, 30000 + g, 'price_change:output' ",
        "FROM generate_series(1, 500) AS g",
    ))
    .execute(pool)
    .await?;
    sqlx::query("ANALYZE pending_confirmations")
        .execute(pool)
        .await?;
    Ok(())
}
async fn pending_scan_stats(pool: &sqlx::PgPool) -> Res<(i64, i64)> {
    sqlx::query("SELECT pg_stat_force_next_flush()")
        .execute(pool)
        .await?;
    sqlx::query("SELECT pg_stat_clear_snapshot()")
        .execute(pool)
        .await?;
    let row = sqlx::query_as(concat!(
        "SELECT COALESCE(seq_scan, 0)::bigint, COALESCE(idx_scan, 0)::bigint ",
        "FROM pg_stat_user_tables ",
        "WHERE schemaname = current_schema() AND relname = 'pending_confirmations'",
    ))
    .fetch_one(pool)
    .await?;
    Ok(row)
}
#[tokio::test]
async fn fetcher_pending_dedupe_avoids_full_table_scan() -> Res {
    let Some(base) = db_url() else {
        return Ok(());
    };
    let sc = uid("prc_ix");
    exec(&base, format!("CREATE SCHEMA {sc}")).await?;
    let pool = sqlx::postgres::PgPoolOptions::new()
        .max_connections(1)
        .connect(&sc_url(&base, &sc))
        .await?;
    let store = rp::from_pool(pool.clone()).await?.store().clone();
    seed_pending_noise(&pool).await?;
    let one_base = format!("{HEAD}| gpt-4o | $2.50 | $10.00 | $1.25 |\n");
    let one_a = format!("{HEAD}| gpt-4o | $11.00 | $44.00 | $1.25 |\n");
    let init = [Ok(one_base.as_str()), Ok(one_a.as_str())];
    ticks(&store, "qiniu", 10_000, &init, (2, 2, 0, 0)).await?;
    let (seq_before, idx_before) = pending_scan_stats(&pool).await?;
    let hold = [Ok(one_a.as_str()), Ok(one_a.as_str())];
    let raw = ticks(&store, "qiniu", 130_000, &hold, (2, 0, 2, 0)).await?;
    assert_dedup_ev(&logs(&raw), "qiniu", "gpt-4o", 130_000, 70_000);
    let (seq_after, idx_after) = pending_scan_stats(&pool).await?;
    assert_eq!(seq_after, seq_before);
    assert!(
        idx_after >= idx_before + 2,
        "before={idx_before}, after={idx_after}"
    );
    let total = pending_list(&store).await?.len();
    assert_eq!(total, 2_001);
    let (seq_full, _) = pending_scan_stats(&pool).await?;
    assert!(seq_full > seq_after, "after={seq_after}, full={seq_full}");
    pool.close().await;
    exec(&base, format!("DROP SCHEMA IF EXISTS {sc} CASCADE")).await
}
#[tokio::test]
async fn binaries_cli_help_exit_codes_and_local_http_fetch() -> Res {
    let t0 = rf::TokioTimer.now().0;
    rf::TokioTimer.sleep_until(UnixMillis(t0 + 30)).await;
    assert!(t0 > 1_000_000_000_000 && rf::TokioTimer.now().0 >= t0 + 25);
    let bad = Tmp::new("bb", "bad = true\n");
    let bad_s = bad.0.to_str().unwrap();
    for (exe, usage) in [
        (MIG_EXE, "usage: relay-migrate <config>"),
        (PRC_EXE, "usage: relay-pricing <config>"),
    ] {
        let run = |args: &[&str]| Command::new(exe).args(args).output().unwrap();
        for flag in ["--help", "-h"] {
            let out = run(&[flag]);
            assert!(out.status.success() && String::from_utf8(out.stdout)?.trim() == usage);
        }
        let na = run(&[]);
        assert!(na.status.code() == Some(2) && String::from_utf8(na.stderr)?.trim() == usage);
        let c2 = (run(&["a", "b"]).status.code(), run(&[bad_s]).status.code());
        assert_eq!(c2, (Some(2), Some(1)));
    }
    let body = md("$2.50", "$10.00");
    let got = fetch_once("200 OK", &body, "/p.md").await??;
    let colon = fetch_once("200 OK", "a:b:200", "/c").await??;
    let (p3, s3) = http_once("200 OK", &body).await?;
    let redir = format!("302 Found\r\nLocation: http://127.0.0.1:{p3}/p.md");
    let got_r = fetch_once(&redir, "redir", "/old").await??;
    s3.await?;
    let r302 = fetch_once("302 Found", &body, "/secret-302").await?;
    let r300 = fetch_once("300 Multiple Choices", &body, "/p.md").await?;
    let r503 = fetch_once("503 Unavailable", "err", "/secret-503").await?;
    assert!(got == body && got_r == body && colon == "a:b:200" && r300.is_err());
    let (e1, e2) = (r302.unwrap_err(), r503.unwrap_err());
    assert!(!e1.contains("secret-302") && !e2.contains("secret-503"));
    Ok(())
}
struct TmpDir(PathBuf);
impl TmpDir {
    fn new(tag: &str) -> Res<Self> {
        let dt = SystemTime::now().duration_since(UNIX_EPOCH);
        let ns = dt.map_or(0, |dur| dur.as_nanos());
        let path = std::env::temp_dir().join(format!("{}_{ns}", uid(tag)));
        std::fs::create_dir(&path)?;
        Ok(Self(path))
    }
}
impl Drop for TmpDir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}
#[cfg(target_os = "linux")]
fn write_fake_proc(root: &std::path::Path, pid: u32, comm: &str, state: &str) -> Res {
    let dir = root.join(pid.to_string());
    std::fs::create_dir(&dir)?;
    std::fs::write(dir.join("comm"), format!("{comm}\n"))?;
    std::fs::write(
        dir.join("status"),
        format!("Name:\t{comm}\nState:\t{state}\n"),
    )?;
    Ok(())
}
#[cfg(target_os = "linux")]
async fn run_dockerfile_healthcheck(proc_root: &std::path::Path, port: u16) -> Res<bool> {
    let df = include_str!("../../../Dockerfile");
    let mut lines = df.lines();
    assert!(lines.any(|line| line.starts_with("HEALTHCHECK ")));
    let cmd_line = lines.next().ok_or("missing HEALTHCHECK CMD")?.trim();
    let raw = cmd_line
        .strip_prefix("CMD ")
        .ok_or("HEALTHCHECK must use CMD")?;
    let proc_s = proc_root.to_str().ok_or("non-utf8 proc dir")?;
    let safe_path = proc_s.starts_with('/')
        && !proc_s.ends_with('/')
        && proc_s
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'/' | b'.' | b'_' | b'-'));
    assert!(safe_path, "unsafe fake proc path: {proc_s}");
    let (glob, strip, old_url) = (
        "/proc/[0-9]*",
        "${p#/proc/}",
        "http://127.0.0.1:8080/healthz",
    );
    assert_eq!(raw.matches(glob).count(), 1, "expected one {glob}");
    assert_eq!(raw.matches(strip).count(), 1, "expected one {strip}");
    assert_eq!(raw.matches(old_url).count(), 1, "expected one {old_url}");
    let stripped = raw.replacen(glob, " ", 1).replacen(strip, " ", 1);
    assert!(
        !stripped.contains("/proc"),
        "unexpected /proc remaining in healthcheck: {raw}"
    );
    let url = format!("http://127.0.0.1:{port}/healthz");
    let script = raw
        .replacen(glob, &format!("{proc_s}/[0-9]*"), 1)
        .replacen(strip, &format!("${{p#{proc_s}/}}"), 1)
        .replacen(old_url, &url, 1);
    let status =
        tokio::task::spawn_blocking(move || Command::new("sh").args(["-c", &script]).status())
            .await??;
    Ok(status.success())
}
#[cfg(target_os = "linux")]
#[tokio::test]
async fn dockerfile_healthcheck_reflects_relay_pricing_liveness() -> Res {
    let closed = 0;
    let my_pid = std::process::id();
    let init_pid = if my_pid == 1 { 2 } else { 1 };
    let dead_pid = i32::MAX.cast_unsigned();
    let pid_max: u32 = std::fs::read_to_string("/proc/sys/kernel/pid_max")?
        .trim()
        .parse()?;
    assert!(dead_pid > pid_max);
    let live_dir = TmpDir::new("hc_live")?;
    write_fake_proc(&live_dir.0, my_pid, "relay-pricing", "S (sleeping)")?;
    assert!(run_dockerfile_healthcheck(&live_dir.0, closed).await?);
    let init_dir = TmpDir::new("hc_init")?;
    write_fake_proc(&init_dir.0, init_pid, "docker-init", "S (sleeping)")?;
    write_fake_proc(&init_dir.0, my_pid, "relay-pricing", "R (running)")?;
    assert!(run_dockerfile_healthcheck(&init_dir.0, closed).await?);
    for (tag, state) in [("hc_zomb", "Z (zombie)"), ("hc_stop", "T (stopped)")] {
        let dir = TmpDir::new(tag)?;
        write_fake_proc(&dir.0, my_pid, "relay-pricing", state)?;
        assert!(!run_dockerfile_healthcheck(&dir.0, closed).await?);
    }
    let dead_dir = TmpDir::new("hc_dead")?;
    write_fake_proc(&dead_dir.0, dead_pid, "relay-pricing", "S (sleeping)")?;
    assert!(!run_dockerfile_healthcheck(&dead_dir.0, closed).await?);
    let empty_dir = TmpDir::new("hc_empty")?;
    assert!(!run_dockerfile_healthcheck(&empty_dir.0, closed).await?);
    let both_dir = TmpDir::new("hc_both")?;
    write_fake_proc(&both_dir.0, init_pid, "relay-server", "S (sleeping)")?;
    write_fake_proc(&both_dir.0, my_pid, "relay-pricing", "S (sleeping)")?;
    assert!(!run_dockerfile_healthcheck(&both_dir.0, closed).await?);
    let (ok_port, srv) = http_once("200 OK", "ok").await?;
    assert!(run_dockerfile_healthcheck(&both_dir.0, ok_port).await?);
    srv.await?;
    Ok(())
}
#[cfg(unix)]
struct KillChild(Option<std::process::Child>);
#[cfg(unix)]
impl KillChild {
    fn child_mut(&mut self) -> &mut std::process::Child {
        self.0.as_mut().unwrap()
    }
    async fn wait_exit(&mut self, timeout: Duration) -> Res<std::process::ExitStatus> {
        let dl = std::time::Instant::now() + timeout;
        let child = self.child_mut();
        let status = loop {
            if let Some(st) = child.try_wait()? {
                break st;
            }
            if std::time::Instant::now() >= dl {
                let _ = child.kill();
                break child.wait()?;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        };
        self.0 = None;
        Ok(status)
    }
}
#[cfg(unix)]
impl Drop for KillChild {
    fn drop(&mut self) {
        if let Some(mut child) = self.0.take() {
            let _ = child.kill();
            let _ = child.wait();
        }
    }
}
#[cfg(target_os = "linux")]
async fn check_real_pricing_health(pid: &str) -> Res<(TmpDir, u16)> {
    let dir = TmpDir::new("hc_real")?;
    std::os::unix::fs::symlink(std::path::Path::new("/proc").join(pid), dir.0.join(pid))?;
    let closed = 0;
    assert!(run_dockerfile_healthcheck(&dir.0, closed).await?);
    let _ = Command::new("kill").args(["-STOP", pid]).status();
    let stop_dl = std::time::Instant::now() + Duration::from_secs(2);
    let st_path = std::path::Path::new("/proc").join(pid).join("status");
    while std::time::Instant::now() < stop_dl {
        let raw = std::fs::read_to_string(&st_path).unwrap_or_default();
        if raw.contains("State:\tT") {
            break;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    assert!(!run_dockerfile_healthcheck(&dir.0, closed).await?);
    let _ = Command::new("kill").args(["-CONT", pid]).status();
    Ok((dir, closed))
}
#[cfg(unix)]
#[tokio::test]
async fn relay_pricing_binary_fetches_local_http_and_stops_on_sigterm() -> Res {
    use std::io::{BufRead, BufReader};
    use std::process::Stdio;
    use std::sync::{atomic::AtomicBool, Arc};
    use std::time::Instant;
    let Some((base, sc, store, url)) = open_db("prc_b").await? else {
        return Ok(());
    };
    let (port, srv) = http_once("200 OK", &md("$2.50", "$10.00")).await?;
    let cfg_s = format!("[database]\nurl = \"{url}\"\nidentity_url = \"{url}\"\n[pricing]\nchannel = \"qiniu\"\ninterval_secs = 60\nofficial_url = \"http://127.0.0.1:{port}/p.md\"\n");
    let cfg = Tmp::new("plive", &cfg_s);
    let mut cmd = Command::new(PRC_EXE);
    cmd.arg(&cfg.0).stdout(Stdio::null()).stderr(Stdio::piped());
    let mut child = cmd.spawn()?;
    let stderr = child.stderr.take().ok_or("no stderr")?;
    let pid = child.id().to_string();
    let mut guard = KillChild(Some(child));
    let ready = Arc::new(AtomicBool::new(false));
    let ready_r = Arc::clone(&ready);
    let reader = tokio::task::spawn_blocking(move || {
        let (mut out, mut seen) = (Vec::new(), false);
        for line in BufReader::new(stderr).lines().map(Result::unwrap) {
            if !seen && (line.contains("_updated\"") || line.contains("_failed\"")) {
                ready_r.store(true, Ordering::Release);
                seen = true;
            }
            out.push(line);
        }
        out
    });
    let dl = Instant::now() + Duration::from_secs(10);
    while !ready.load(Ordering::Acquire)
        && guard.child_mut().try_wait()?.is_none()
        && Instant::now() < dl
    {
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    assert!(ready.load(Ordering::Acquire));
    #[cfg(target_os = "linux")]
    let (hc_dir, closed) = check_real_pricing_health(&pid).await?;
    let _ = Command::new("kill").args(["-TERM", &pid]).status();
    let st = guard.wait_exit(Duration::from_secs(10)).await?;
    #[cfg(target_os = "linux")]
    assert!(!run_dockerfile_healthcheck(&hc_dir.0, closed).await?);
    srv.abort();
    let lines = tokio::time::timeout(Duration::from_secs(5), reader).await??;
    assert_eq!(st.code(), Some(0), "{lines:?}");
    let ev = logs(&lines.join("\n"));
    let has = |name| ev.iter().any(|entry| entry["event"] == name);
    assert!(has("pricing_fetch_started") && has("pricing_price_updated"));
    let ver = snap(&store, "qiniu", "gpt-4o", u64::MAX / 2).await?;
    assert!(has("pricing_fetch_stopped"));
    assert_eq!(ver.selling.input, P4O.input);
    exec(&base, format!("DROP SCHEMA IF EXISTS {sc} CASCADE")).await
}
