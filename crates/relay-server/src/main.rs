#![forbid(unsafe_code)]
#![deny(warnings)]
use std::env;
use std::future::Future;
use std::io::{self, Write};
use std::net::SocketAddr;
use std::path::PathBuf;
use std::process::ExitCode;
use std::sync::{mpsc, Arc};
use std::time::Duration;

use relay_gateway::RelayGateway;
use relay_openai::OpenAiChat;
use relay_server::chat::{ActiveTasks, ChatServices, JsonReport, NoLimitReport};
use relay_server::{billing, catalog, identity, migrate, pricing, ModelConfig, UpstreamConfig};
use relay_server::{AdminServices, Bound, Config, ConfigError, DatabaseConfig, ServeError};
use tokio::runtime::Builder;
#[cfg(unix)]
use tokio::signal::unix::{signal, SignalKind};
fn main() -> ExitCode {
    match run() {
        Ok(()) => ExitCode::SUCCESS,
        Err(error) => {
            report_exit_error(&error);
            ExitCode::from(1 + u8::from(matches!(error, MainError::Usage)))
        }
    }
}
fn report_exit_error(error: &MainError) {
    let message = error.to_string();
    let (done, finished) = mpsc::channel();
    if std::thread::Builder::new()
        .spawn(move || {
            let _ = writeln!(io::stderr(), "{message}");
            let _ = done.send(());
        })
        .is_ok()
    {
        let _ = finished.recv_timeout(LOSS_DRAIN_LIMIT);
    }
}

struct LogWriter(mpsc::SyncSender<Vec<u8>>, Vec<u8>);

impl Write for LogWriter {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        self.1.extend_from_slice(buf);
        Ok(buf.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        let _ = self.0.try_send(std::mem::take(&mut self.1));
        Ok(())
    }
}

fn log_writer() -> io::Result<LogWriter> {
    let (tx, rx) = mpsc::sync_channel::<Vec<u8>>(256);
    drop(std::thread::Builder::new().spawn(move || {
        for bytes in rx {
            let mut out = io::stderr().lock();
            if out.write_all(&bytes).and_then(|()| out.flush()).is_err() {
                break;
            }
        }
    })?);
    Ok(LogWriter(tx, Vec::new()))
}

fn run() -> Result<(), MainError> {
    let path = config_path()?;
    let config = Config::load(&path).map_err(MainError::Config)?;
    let runtime = Builder::new_multi_thread()
        .enable_io()
        .enable_time()
        .build()
        .map_err(MainError::Runtime)?;
    let result = runtime.block_on(listen(config));
    runtime.shutdown_timeout(LOSS_DRAIN_LIMIT);
    result
}
fn config_path() -> Result<PathBuf, MainError> {
    let mut args = env::args_os().skip(1);
    let Some(path) = args.next() else {
        return Err(MainError::Usage);
    };
    if args.next().is_some() {
        return Err(MainError::Usage);
    }
    Ok(PathBuf::from(path))
}
fn ie<E: std::error::Error + 'static>(err: E) -> MainError {
    MainError::Init(Box::new(err))
}
async fn listen(config: Config) -> Result<(), MainError> {
    #[cfg(unix)]
    let mut terminate = signal(SignalKind::terminate()).map_err(MainError::Signal)?;
    #[cfg(unix)]
    let mut interrupt = signal(SignalKind::interrupt()).map_err(MainError::Signal)?;
    #[cfg(windows)]
    let mut ctrl_c = tokio::signal::windows::ctrl_c().map_err(MainError::Signal)?;
    let shutdown = async move {
        #[cfg(unix)]
        tokio::select! {
            _ = terminate.recv() => {}
            _ = interrupt.recv() => {}
        }
        #[cfg(windows)]
        let _pressed = ctrl_c.recv().await;
    };
    if let Some(db) = config.database() {
        let lock = billing::InstanceLock::try_acquire(db.url(), billing::InstanceLock::DEFAULT_TTL)
            .await
            .map_err(ie)?
            .ok_or_else(|| ie(io::Error::other("billing instance lease already held")))?;
        let result = listen_database(&config, db, &lock, shutdown).await;
        let _ = tokio::time::timeout(RELEASE_LIMIT, lock.release()).await;
        result
    } else {
        Bound::bind(config.listen())
            .await
            .map_err(MainError::Serve)?
            .serve(config.admin().cloned(), shutdown)
            .await
            .map_err(MainError::Serve)
    }
}

const LOSS_DRAIN_LIMIT: Duration = Duration::from_secs(1);
const RELEASE_LIMIT: Duration = Duration::from_secs(5);
const DRAIN_LIMIT: Duration = Duration::from_secs(5);
const PENDING_FLUSH_DELAY: Duration = Duration::from_millis(100);

async fn bind_database(listen: SocketAddr) -> Result<Bound, MainError> {
    let runtime = tokio::runtime::Handle::current();
    tokio::task::spawn_blocking(move || runtime.block_on(Bound::bind(listen)))
        .await
        .map_err(ie)?
        .map_err(MainError::Serve)
}

async fn listen_database<F>(
    config: &Config,
    db: &DatabaseConfig,
    lock: &billing::InstanceLock,
    shutdown: F,
) -> Result<(), MainError>
where
    F: Future<Output = ()> + Send + 'static,
{
    let log = log_writer().map_err(ie)?;
    let tasks = ActiveTasks::default();
    let init = async {
        let fenced = lock.connect_wallet().await.map_err(ie)?;
        let (active, wl) = (billing::ActiveHolds::default(), fenced.wallet());
        let (_, wl_pool) = billing::connect_with_pool(db.url()).await.map_err(ie)?;
        let w2 = Arc::clone(&wl);
        let (ks, ct) = identity::connect_with_customers(db.identity_url(), w2)
            .await
            .map_err(ie)?;
        let ks = Arc::new(ks);
        let (cat, list, cat_pool) = catalog::connect_pair_with_pool(db.url())
            .await
            .map_err(ie)?;
        let rt = catalog::Routes::new(cat).with_models_pool(cat_pool.clone());
        let (pr, pr_pool) = pricing::connect_with_pool(db.url()).await.map_err(ie)?;
        migrate::migrate_price_reviews_pool(&pr_pool)
            .await
            .map_err(ie)?;
        let admin_svc = AdminServices::new(Arc::clone(&wl), Arc::clone(&ks))
            .with_postgres_wallet(fenced.clone(), active.clone())
            .with_billing_queries(wl_pool)
            .with_catalog(supply_postgres::PostgresCatalog::new(cat_pool))
            .with_price_reviews(pr_pool);
        let lim = config.models().iter().map(ModelConfig::limit);
        let default_up = UpstreamConfig::default();
        let up = config.upstream().unwrap_or(&default_up);
        let (ad, uc) = (
            OpenAiChat::new(lim).map_err(ie)?,
            up.channels_client(config.channels()).map_err(ie)?,
        );
        let wallet = billing::PersistingWallet::fenced(&fenced, active.clone());
        let report = JsonReport::new(LogWriter(log.0.clone(), Vec::new()));
        let svc = ChatServices::new(ks, wl, ad, uc, pr, NoLimitReport, report)
            .with_listings(list)
            .with_customer_types(ct)
            .with_persisting(wallet.clone(), tasks.clone());
        lock.ensure_live().await.map_err(ie)?;
        let bound = bind_database(config.listen()).await?;
        lock.ensure_live().await.map_err(ie)?;
        Ok::<_, MainError>((
            bound,
            rt,
            RelayGateway::new(svc),
            admin_svc,
            fenced,
            active,
            wallet,
        ))
    };
    let (bound, routes, gateway, admin, fenced, active, wallet) = tokio::select! {
        biased;
        () = lock.wait_lost() => return Err(MainError::LeaseLost),
        result = init => result?,
    };
    let (stop_scan, scan_rx) = tokio::sync::oneshot::channel::<()>();
    let mut scan = billing::spawn_hold_scanner(
        fenced,
        active,
        billing::SystemClock,
        JsonReport::new(LogWriter(log.0.clone(), Vec::new())),
        billing_postgres::DEFAULT_SCAN_INTERVAL,
        scan_rx,
    );
    let (stop_http, http_rx) = tokio::sync::oneshot::channel::<()>();
    let serve = bound.serve_chat_with_admin(
        config.admin().cloned(),
        routes,
        gateway,
        admin,
        async move {
            tokio::select! {
                () = shutdown => {}
                _ = http_rx => {}
            }
        },
    );
    let retry = spawn_pending_retry(
        wallet.clone(),
        JsonReport::new(LogWriter(log.0.clone(), Vec::new())),
    );
    let result = supervise(lock, serve, stop_http, &tasks).await;
    let _ = stop_scan.send(());
    if tokio::time::timeout(LOSS_DRAIN_LIMIT, &mut scan)
        .await
        .is_err()
    {
        scan.abort();
        let _ = tokio::time::timeout(LOSS_DRAIN_LIMIT, &mut scan).await;
    }
    let (report, lim) = (JsonReport::new(log), (DRAIN_LIMIT, DRAIN_LIMIT));
    finish_pending(lock, &tasks, retry, &wallet, &report, result, lim).await
}

async fn finish_pending(
    lock: &billing::InstanceLock,
    tasks: &ActiveTasks,
    retry: tokio::task::JoinHandle<()>,
    wallet: &billing::PersistingWallet,
    report: &JsonReport,
    mut result: Result<(), MainError>,
    limits: (Duration, Duration),
) -> Result<(), MainError> {
    if result.is_ok() {
        tokio::select! {
            biased;
            () = lock.wait_lost() => result = Err(MainError::LeaseLost),
            _ = tokio::time::timeout(limits.0, tasks.drain()) => {}
        }
    }
    tasks.abort_all();
    let _ = tokio::time::timeout(LOSS_DRAIN_LIMIT, tasks.drain()).await;
    retry.abort();
    let _ = tokio::time::timeout(LOSS_DRAIN_LIMIT, retry).await;
    if result.is_ok() {
        result = flush_pending(lock, wallet, report, limits.1).await;
    }
    wallet.pending().report_unfinished(report);
    result
}

async fn flush_pending(
    lock: &billing::InstanceLock,
    wallet: &billing::PersistingWallet,
    report: &JsonReport,
    limit: Duration,
) -> Result<(), MainError> {
    let flush = async {
        let mut tick = tokio::time::interval(PENDING_FLUSH_DELAY);
        tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        while !wallet.pending().is_empty() {
            tick.tick().await;
            wallet.retry(report).await;
        }
    };
    tokio::select! {
        biased;
        () = lock.wait_lost() => Err(MainError::LeaseLost),
        _ = tokio::time::timeout(limit, flush) => Ok(()),
    }
}

fn spawn_pending_retry(
    wallet: billing::PersistingWallet,
    report: JsonReport,
) -> tokio::task::JoinHandle<()> {
    tokio::spawn(async move {
        let mut tick = tokio::time::interval(Duration::from_secs(1));
        tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        loop {
            tick.tick().await;
            wallet.retry(&report).await;
        }
    })
}

async fn supervise<F>(
    lock: &billing::InstanceLock,
    serve: F,
    stop_http: tokio::sync::oneshot::Sender<()>,
    tasks: &ActiveTasks,
) -> Result<(), MainError>
where
    F: Future<Output = Result<(), ServeError>>,
{
    let mut serve = std::pin::pin!(serve);
    tokio::select! {
        biased;
        () = lock.wait_lost() => {
            tasks.abort_all();
            let _ = stop_http.send(());
            let _ = tokio::time::timeout(LOSS_DRAIN_LIMIT, &mut serve).await;
            Err(MainError::LeaseLost)
        }
        result = &mut serve => result.map_err(MainError::Serve),
    }
}
#[derive(Debug, thiserror::Error)]
enum MainError {
    #[error("usage: relay-server <config>")]
    Usage,
    #[error("{0}")]
    Config(ConfigError),
    #[error("{0}")]
    Init(Box<dyn std::error::Error>),
    #[error("{0}")]
    Serve(ServeError),
    #[error("failed to install shutdown signal: {0}")]
    Signal(io::Error),
    #[error("failed to build runtime: {0}")]
    Runtime(io::Error),
    #[error("billing instance lease lost")]
    LeaseLost,
}

#[cfg(test)]
mod tests {
    use super::{finish_pending, flush_pending, LogWriter, MainError, DRAIN_LIMIT};
    use billing::model::{PricingBasis, SellingPriceVersionId, TokenPrices};
    use billing::ports::Wallet;
    use kernel::model::{
        AccountId, ChannelId, CreditId, Currency, CustomerType, KeyId, ModelId, Money, RequestId,
        UnixMillis,
    };
    use relay_server::billing::{ActiveHolds, InstanceLock, PersistingWallet};
    use relay_server::chat::{ActiveTasks, JsonReport};
    use std::io::Write;
    use std::sync::{mpsc, Arc, Mutex};
    use std::time::{Duration, Instant};

    struct BufWriter(Arc<Mutex<Vec<u8>>>);
    impl Write for BufWriter {
        fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
            self.0.lock().unwrap().extend_from_slice(buf);
            Ok(buf.len())
        }
        fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }

    #[test]
    fn log_queue_drops_complete_records_when_full() {
        let (tx, rx) = mpsc::sync_channel(1);
        let mut writer = LogWriter(tx, Vec::new());
        writer.write_all(b"first").unwrap();
        writer.write_all(b"\n").unwrap();
        writer.flush().unwrap();
        writer.write_all(b"second\n").unwrap();
        writer.flush().unwrap();
        assert_eq!(rx.try_recv().unwrap(), b"first\n");
        assert!(rx.try_recv().is_err());
        writer.write_all(b"third\n").unwrap();
        writer.flush().unwrap();
        assert_eq!(rx.try_recv().unwrap(), b"third\n");
    }

    async fn exec_sql(pool: &sqlx::PgPool, sql: &str) {
        let q = sqlx::query(sqlx::AssertSqlSafe(sql.to_owned()));
        q.execute(pool).await.unwrap();
    }

    fn test_basis(usd: fn(u64) -> Money) -> PricingBasis {
        let p = TokenPrices {
            input: usd(2),
            cached_input: usd(1),
            output: usd(10),
        };
        PricingBasis {
            channel: ChannelId("ch-1".into()),
            model: ModelId("gpt".into()),
            price: SellingPriceVersionId("sv-1".into()),
            cost: p,
            selling: p,
            customer: CustomerType::Stable,
            at: UnixMillis(10),
        }
    }

    async fn run_finish(
        lock: &InstanceLock,
        wallet: &PersistingWallet,
        report: &JsonReport,
        res: Result<(), MainError>,
        flush: Duration,
    ) -> Result<(), MainError> {
        let (rt, ts) = (tokio::spawn(std::future::pending()), ActiveTasks::default());
        finish_pending(lock, &ts, rt, wallet, report, res, (DRAIN_LIMIT, flush)).await
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn finish_pending_handles_timeout_flush_and_lease_loss() {
        let Some(url) = std::env::var("DATABASE_URL").ok().filter(|u| !u.is_empty()) else {
            assert!(std::env::var_os("CI").is_none(), "DATABASE_URL required");
            return;
        };
        let schema = format!("relay_main_pending_{}", std::process::id());
        let admin = sqlx::PgPool::connect(&url).await.unwrap();
        exec_sql(&admin, &format!("CREATE SCHEMA {schema}")).await;
        let sep = if url.contains('?') { '&' } else { '?' };
        let scoped = format!("{url}{sep}options=-c%20search_path%3D{schema}");
        let pool = sqlx::PgPool::connect(&scoped).await.unwrap();
        let lq = InstanceLock::try_acquire(&scoped, Duration::from_secs(3));
        let lock = lq.await.unwrap().expect("lock");
        let fenced = lock.connect_wallet().await.unwrap();
        let raw = fenced.wallet();
        let wallet = PersistingWallet::fenced(&fenced, ActiveHolds::default());
        let usd = |minor_units| Money {
            currency: Currency::Usd,
            minor_units,
        };
        let basis = test_basis(usd);
        let (acct, key) = (AccountId("m-a".into()), KeyId("m-k".into()));
        let [r1, r2, r3] = ["m-r1", "m-r2", "m-r3"].map(|s| RequestId(s.into()));
        raw.open_account(&acct, Currency::Usd).await.unwrap();
        let cid = CreditId("m-c".into());
        raw.credit(&acct, &cid, usd(100)).await.unwrap();
        let h1 = wallet.hold(&acct, &r1, &key, None, usd(40)).await.unwrap();
        let mk_tr = "CREATE TRIGGER fail_pending BEFORE INSERT OR UPDATE ON hold_settlement_contexts FOR EACH ROW EXECUTE FUNCTION fail_pending()";
        let rm_tr = "DROP TRIGGER fail_pending ON hold_settlement_contexts";
        exec_sql(&pool, "CREATE FUNCTION fail_pending() RETURNS trigger LANGUAGE plpgsql AS $fn$ BEGIN RAISE EXCEPTION 'injected'; END; $fn$").await;
        exec_sql(&pool, mk_tr).await;
        let s1 = wallet.settle(&acct, &r1, &h1, usd(20), &basis);
        assert!(s1.await.is_err());
        let out = Arc::new(Mutex::new(Vec::new()));
        let report = JsonReport::new(BufWriter(Arc::clone(&out)));
        let logs = || String::from_utf8(std::mem::take(&mut *out.lock().unwrap())).unwrap();
        let (t0, d_short) = (Instant::now(), Duration::from_millis(150));
        let r = run_finish(&lock, &wallet, &report, Ok(()), d_short).await;
        assert!(r.is_ok() && t0.elapsed() < Duration::from_secs(2) && wallet.pending().len() == 1);
        assert!(logs().contains("pending_unfinished:20"));
        exec_sql(&pool, rm_tr).await;
        let lost = Err(MainError::LeaseLost);
        let r = run_finish(&lock, &wallet, &report, lost, DRAIN_LIMIT).await;
        assert!(matches!(r, Err(MainError::LeaseLost)) && wallet.pending().len() == 1);
        assert!(logs().contains("pending_unfinished:20"));
        let r = run_finish(&lock, &wallet, &report, Ok(()), DRAIN_LIMIT).await;
        assert!(r.is_ok() && wallet.pending().is_empty() && logs().is_empty());
        let bal = wallet.balance(&acct, Currency::Usd).await.unwrap();
        assert_eq!(bal.minor_units, 80);
        let (ts, go) = (ActiveTasks::default(), Arc::new(tokio::sync::Notify::new()));
        let h3 = wallet.hold(&acct, &r3, &key, None, usd(20)).await.unwrap();
        let (g1, w1, a1, b1) = (Arc::clone(&go), wallet.clone(), acct.clone(), basis.clone());
        relay_gateway::Spawn::spawn(&ts, async move {
            g1.notify_one();
            std::thread::sleep(Duration::from_millis(120));
            drop(w1.settle(&a1, &r3, &h3, usd(10), &b1));
            tokio::task::yield_now().await;
        });
        go.notified().await;
        let rt = tokio::spawn(std::future::pending());
        let lim = (Duration::from_millis(20), DRAIN_LIMIT);
        let r = finish_pending(&lock, &ts, rt, &wallet, &report, Ok(()), lim).await;
        assert!(r.is_ok() && wallet.pending().is_empty() && logs().is_empty());
        let bal = wallet.balance(&acct, Currency::Usd).await.unwrap();
        assert_eq!(bal.minor_units, 70);
        let h2 = wallet.hold(&acct, &r2, &key, None, usd(30)).await.unwrap();
        exec_sql(&pool, mk_tr).await;
        let s2 = wallet.settle(&acct, &r2, &h2, usd(15), &basis);
        assert!(s2.await.is_err());
        exec_sql(&pool, rm_tr).await;
        exec_sql(&pool, "DELETE FROM relay_instance_lease").await;
        let w = tokio::time::timeout(Duration::from_secs(5), lock.wait_lost());
        assert!(w.await.is_ok());
        let fl = flush_pending(&lock, &wallet, &report, DRAIN_LIMIT).await;
        assert!(matches!(fl, Err(MainError::LeaseLost)));
        let r = run_finish(&lock, &wallet, &report, Ok(()), DRAIN_LIMIT).await;
        assert!(matches!(r, Err(MainError::LeaseLost)) && wallet.pending().len() == 1);
        assert!(logs().contains("pending_unfinished:15"));
        let q = "SELECT state FROM holds WHERE account = 'm-a' AND request = 'm-r2'";
        let st: String = sqlx::query_scalar(q).fetch_one(&pool).await.unwrap();
        assert_eq!(st, "open");
        lock.release().await;
        pool.close().await;
        exec_sql(&admin, &format!("DROP SCHEMA IF EXISTS {schema} CASCADE")).await;
        admin.close().await;
    }
}
