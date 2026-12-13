#![forbid(unsafe_code)]
#![deny(warnings)]
use std::collections::VecDeque;
use std::env;
use std::future::Future;
use std::io::{self, Write};
use std::net::SocketAddr;
use std::path::PathBuf;
use std::process::ExitCode;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{mpsc, Arc, Condvar, Mutex, PoisonError};
use std::time::{Duration, Instant};

use relay_gateway::RelayGateway;
use relay_openai::OpenAiChat;
use relay_server::chat::{ChatServices, JsonReport, NoLimitReport};
use relay_server::{billing, catalog, identity, migrate, pricing, ModelConfig, UpstreamConfig};
use relay_server::{AdminServices, Bound, Config, ConfigError, DatabaseConfig, ServeError};
use runtime::ports::Report as _;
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

const LOG_QUEUE_CAPACITY: usize = 256;
type CriticalAck = mpsc::SyncSender<Result<(), io::ErrorKind>>;
#[cfg_attr(not(test), allow(dead_code, reason = "T-0066 前置切片，#132 接入"))]
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
enum ReportError {
    #[error("unfinished settlement report failed: {0:?}")]
    Write(io::ErrorKind),
    #[error("unfinished settlement log worker disconnected")]
    Disconnected,
    #[error("unfinished settlement report timed out")]
    TimedOut,
}
#[derive(Default)]
struct LogQueue {
    cap: usize,
    normal: VecDeque<Vec<u8>>,
    critical: VecDeque<(Vec<u8>, CriticalAck)>,
    closed: bool,
    dead: bool,
    failed: Option<io::ErrorKind>,
}
struct LogHub(Mutex<LogQueue>, Condvar, AtomicUsize);
impl LogHub {
    fn lock(&self) -> std::sync::MutexGuard<'_, LogQueue> {
        self.0.lock().unwrap_or_else(PoisonError::into_inner)
    }
}
struct LogSink(Arc<LogHub>);
impl Clone for LogSink {
    fn clone(&self) -> Self {
        self.0 .2.fetch_add(1, Ordering::Relaxed);
        Self(Arc::clone(&self.0))
    }
}
impl Drop for LogSink {
    fn drop(&mut self) {
        if self.0 .2.fetch_sub(1, Ordering::AcqRel) == 1 {
            self.0.lock().closed = true;
            self.0 .1.notify_one();
        }
    }
}
impl LogSink {
    fn new(cap: usize) -> Self {
        let q = LogQueue {
            cap,
            ..LogQueue::default()
        };
        Self(Arc::new(LogHub(
            Mutex::new(q),
            Condvar::new(),
            AtomicUsize::new(1),
        )))
    }
    fn spawn<W: Write + Send + 'static>(writer: W, cap: usize) -> io::Result<Self> {
        let sink = Self::new(cap);
        let hub = Arc::clone(&sink.0);
        drop(std::thread::Builder::new().spawn(move || run_log_worker(&hub, writer))?);
        Ok(sink)
    }
    fn normal_writer(&self) -> LogWriter {
        LogWriter(self.clone(), Vec::new())
    }
    #[cfg_attr(not(test), allow(dead_code, reason = "T-0066 前置切片，#132 接入"))]
    fn reports(&self, limit: Duration) -> (JsonReport, CriticalReport) {
        let b = Arc::new(Mutex::new(CriticalBudget(None, limit, None)));
        let w = CriticalWriter(self.clone(), Vec::new(), Arc::clone(&b));
        (
            JsonReport::new(self.normal_writer()),
            CriticalReport(Arc::new(JsonReport::new(w)), b),
        )
    }
}
struct WorkerGuard(Arc<LogHub>);
impl Drop for WorkerGuard {
    fn drop(&mut self) {
        let mut q = self.0.lock();
        q.dead = true;
        q.critical.clear();
        self.0 .1.notify_all();
    }
}
fn run_log_worker<W: Write>(hub: &Arc<LogHub>, mut out: W) {
    let _guard = WorkerGuard(Arc::clone(hub));
    loop {
        let item = {
            let mut q = hub.lock();
            loop {
                let next = q
                    .critical
                    .pop_front()
                    .map(|(b, a)| (b, Some(a)))
                    .or_else(|| q.normal.pop_front().map(|b| (b, None)));
                if next.is_some() || q.closed {
                    break next;
                }
                q = hub.1.wait(q).unwrap_or_else(PoisonError::into_inner);
            }
        };
        let Some((bytes, ack)) = item else { break };
        let res = out
            .write_all(&bytes)
            .and_then(|()| out.flush())
            .map_err(|e| e.kind());
        if let Err(kind) = res {
            hub.lock().failed = Some(kind);
        }
        if let Some(tx) = ack {
            let _ = tx.send(res);
        }
        if res.is_err() {
            break;
        }
    }
}
struct LogWriter(LogSink, Vec<u8>);
impl Write for LogWriter {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        self.1.extend_from_slice(buf);
        Ok(buf.len())
    }
    fn flush(&mut self) -> io::Result<()> {
        let bytes = std::mem::take(&mut self.1);
        let mut q = self.0 .0.lock();
        if !q.dead && q.normal.len() < q.cap {
            q.normal.push_back(bytes);
            self.0 .0 .1.notify_one();
        }
        Ok(())
    }
}
#[cfg_attr(not(test), allow(dead_code, reason = "T-0066 前置切片，#132 接入"))]
struct CriticalBudget(Option<Instant>, Duration, Option<ReportError>);
#[cfg_attr(not(test), allow(dead_code, reason = "T-0066 前置切片，#132 接入"))]
#[derive(Clone)]
struct CriticalReport(Arc<JsonReport>, Arc<Mutex<CriticalBudget>>);
#[cfg_attr(not(test), allow(dead_code, reason = "T-0066 前置切片，#132 接入"))]
impl CriticalReport {
    fn begin(&self, limit: Duration) {
        let mut b = self.1.lock().unwrap_or_else(PoisonError::into_inner);
        *b = CriticalBudget(Some(Instant::now() + limit), limit, None);
    }
    fn finish(&self) -> Result<(), ReportError> {
        let mut b = self.1.lock().unwrap_or_else(PoisonError::into_inner);
        b.0 = None;
        b.2.take().map_or(Ok(()), Err)
    }
}
#[cfg_attr(not(test), allow(dead_code, reason = "T-0066 前置切片，#132 接入"))]
struct CriticalWriter(LogSink, Vec<u8>, Arc<Mutex<CriticalBudget>>);
#[cfg_attr(not(test), allow(dead_code, reason = "T-0066 前置切片，#132 接入"))]
impl CriticalWriter {
    fn fail(&self, err: ReportError) -> io::Error {
        let mut b = self.2.lock().unwrap_or_else(PoisonError::into_inner);
        b.2 = b.2.or(Some(err));
        io::Error::other(err)
    }
    fn remaining(&self) -> Result<Duration, ReportError> {
        let b = self.2.lock().unwrap_or_else(PoisonError::into_inner);
        if let Some(err) = b.2 {
            return Err(err);
        }
        b.0.map_or(Ok(b.1), |dl| {
            let rem = dl.saturating_duration_since(Instant::now());
            (!rem.is_zero()).then_some(rem).ok_or(ReportError::TimedOut)
        })
    }
}
impl Write for CriticalWriter {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        self.1.extend_from_slice(buf);
        Ok(buf.len())
    }
    fn flush(&mut self) -> io::Result<()> {
        let bytes = std::mem::take(&mut self.1);
        let rem = self.remaining().map_err(|e| self.fail(e))?;
        let (ack, rx) = mpsc::sync_channel(1);
        let enq = {
            let mut q = self.0 .0.lock();
            if let Some(kind) = q.failed {
                Err(ReportError::Write(kind))
            } else if q.dead {
                Err(ReportError::Disconnected)
            } else {
                q.critical.push_back((bytes, ack));
                self.0 .0 .1.notify_all();
                Ok(())
            }
        };
        enq.map_err(|e| self.fail(e))?;
        match rx.recv_timeout(rem) {
            Ok(Ok(())) => Ok(()),
            Ok(Err(kind)) => Err(self.fail(ReportError::Write(kind))),
            Err(mpsc::RecvTimeoutError::Disconnected) => {
                let f = self.0 .0.lock().failed;
                Err(self.fail(f.map_or(ReportError::Disconnected, ReportError::Write)))
            }
            Err(mpsc::RecvTimeoutError::Timeout) => Err(self.fail(ReportError::TimedOut)),
        }
    }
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
#[cfg_attr(not(test), allow(dead_code, reason = "T-0066 前置切片，#132 接入"))]
const REPORT_LIMIT: Duration = Duration::from_secs(1);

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
    let logs = LogSink::spawn(io::stderr(), LOG_QUEUE_CAPACITY).map_err(ie)?;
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
        let report = JsonReport::new(logs.normal_writer());
        let svc = ChatServices::new(ks, wl, ad, uc, pr, NoLimitReport, report)
            .with_listings(list)
            .with_customer_types(ct)
            .with_active_holds(active.clone());
        lock.ensure_live().await.map_err(ie)?;
        let bound = bind_database(config.listen()).await?;
        lock.ensure_live().await.map_err(ie)?;
        Ok::<_, MainError>((bound, rt, RelayGateway::new(svc), admin_svc, fenced, active))
    };
    let (bound, routes, gateway, admin, fenced, active) = tokio::select! {
        biased;
        () = lock.wait_lost() => return Err(MainError::LeaseLost),
        result = init => result?,
    };
    let (stop_scan, scan_rx) = tokio::sync::oneshot::channel::<()>();
    let mut scan = billing::spawn_hold_scanner(
        fenced,
        active,
        billing::SystemClock,
        JsonReport::new(logs.normal_writer()),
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
    let result = supervise(lock, serve, stop_http).await;
    let _ = stop_scan.send(());
    if tokio::time::timeout(LOSS_DRAIN_LIMIT, &mut scan)
        .await
        .is_err()
    {
        scan.abort();
        let _ = tokio::time::timeout(LOSS_DRAIN_LIMIT, &mut scan).await;
    }
    result
}
#[cfg_attr(not(test), allow(dead_code, reason = "T-0066 前置切片，#132 接入"))]
async fn finalize_unfinished(
    pending: billing::PendingSettlements,
    critical: CriticalReport,
    drained: bool,
    limit: Duration,
    result: Result<(), MainError>,
) -> Result<(), MainError> {
    let report_res = tokio::task::spawn_blocking(move || {
        critical.begin(limit);
        if drained {
            pending.report_unfinished(critical.0.as_ref());
        } else {
            pending.seal_unfinished(&critical.0);
            critical.0.fault(&runtime::events::Fault {
                stage: runtime::events::Stage::Settle,
                request: None,
                account: None,
                attempts: 1,
                detail: String::from("reason=aborted_tasks_undrained"),
            });
        }
        critical.finish()
    })
    .await
    .unwrap_or(Err(ReportError::Disconnected));
    match (result, report_res) {
        (res, Ok(())) => res,
        (Ok(()), Err(report)) => Err(MainError::UnfinishedReport(report)),
        (Err(shutdown), Err(report)) => Err(MainError::ShutdownReport {
            shutdown: Box::new(shutdown),
            report,
        }),
    }
}

async fn supervise<F>(
    lock: &billing::InstanceLock,
    serve: F,
    stop_http: tokio::sync::oneshot::Sender<()>,
) -> Result<(), MainError>
where
    F: Future<Output = Result<(), ServeError>>,
{
    let mut serve = std::pin::pin!(serve);
    tokio::select! {
        biased;
        () = lock.wait_lost() => {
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
    #[cfg_attr(not(test), allow(dead_code, reason = "T-0066 前置切片，#132 接入"))]
    #[error("{0}")]
    UnfinishedReport(ReportError),
    #[cfg_attr(not(test), allow(dead_code, reason = "T-0066 前置切片，#132 接入"))]
    #[error("{shutdown}; {report}")]
    ShutdownReport {
        shutdown: Box<MainError>,
        report: ReportError,
    },
}

#[cfg(test)]
mod tests {
    use super::{
        finalize_unfinished, LogSink, LogWriter, MainError, ReportError, LOG_QUEUE_CAPACITY,
        REPORT_LIMIT,
    };
    use billing::model::{PricingBasis, SellingPriceVersionId, TokenPrices};
    use billing::ports::Wallet;
    use kernel::model::{
        AccountId, ChannelId, Currency, CustomerType, ModelId, Money, RequestId, UnixMillis,
    };
    use relay_server::billing::{ActiveHolds, PersistingWallet};
    use std::io::{self, Write};
    use std::sync::{mpsc, Arc, Condvar, Mutex};
    use std::time::{Duration, Instant};

    const TEST_WAIT_LIMIT: Duration = Duration::from_secs(2);

    #[derive(Default)]
    struct Gate {
        pause_next: bool,
        paused: bool,
        fail: Option<io::ErrorKind>,
        out: Vec<u8>,
    }
    #[derive(Clone, Default)]
    struct TestSink(Arc<(Mutex<Gate>, Condvar)>);
    struct ResumeGuard(TestSink);
    impl Drop for ResumeGuard {
        fn drop(&mut self) {
            self.0.resume();
        }
    }
    impl TestSink {
        fn resume(&self) {
            self.0 .0.lock().unwrap().paused = false;
            self.0 .1.notify_all();
        }
        fn take(&self) -> String {
            String::from_utf8(std::mem::take(&mut self.0 .0.lock().unwrap().out)).unwrap()
        }
    }
    impl Write for TestSink {
        fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
            let mut g = self.0 .0.lock().unwrap();
            if g.pause_next {
                (g.pause_next, g.paused) = (false, true);
                self.0 .1.notify_all();
                while g.paused {
                    g = self.0 .1.wait(g).unwrap();
                }
            }
            if let Some(kind) = g.fail {
                return Err(io::Error::from(kind));
            }
            g.out.extend_from_slice(buf);
            Ok(buf.len())
        }
        fn flush(&mut self) -> io::Result<()> {
            let fail = self.0 .0.lock().unwrap().fail;
            fail.map_or(Ok(()), |k| Err(io::Error::from(k)))
        }
    }
    impl super::LogHub {
        fn wait_for(&self, limit: Duration, pred: impl Fn(&super::LogQueue) -> bool) -> bool {
            let deadline = Instant::now() + limit;
            let mut q = self.lock();
            while !pred(&q) {
                let rem = deadline.saturating_duration_since(Instant::now());
                if rem.is_zero() {
                    return false;
                }
                let (guard, status) = self.1.wait_timeout(q, rem).unwrap();
                q = guard;
                if status.timed_out() {
                    return pred(&q);
                }
            }
            true
        }
        fn wait(&self, pred: impl Fn(&super::LogQueue) -> bool) {
            assert!(
                self.wait_for(TEST_WAIT_LIMIT, pred),
                "timed out waiting for log hub condition"
            );
        }
    }

    #[test]
    fn critical_budget_tracks_remaining_deadline() {
        let sink = LogSink::new(1);
        let (_, critical) = sink.reports(REPORT_LIMIT);
        let writer = super::CriticalWriter(sink, Vec::new(), Arc::clone(&critical.1));
        assert_eq!(writer.remaining(), Ok(REPORT_LIMIT));
        critical.begin(Duration::from_millis(50));
        let rem = writer.remaining().unwrap();
        assert!(!rem.is_zero() && rem <= Duration::from_millis(50));
        assert_eq!(critical.finish(), Ok(()));
        assert_eq!(writer.remaining(), Ok(Duration::from_millis(50)));
        critical.begin(Duration::ZERO);
        assert_eq!(writer.remaining(), Err(ReportError::TimedOut));
    }

    #[test]
    fn log_queue_drops_complete_records_when_full() {
        let sink = LogSink::new(1);
        let mut writer = sink.normal_writer();
        writer.write_all(b"first").unwrap();
        writer.write_all(b"\n").unwrap();
        writer.flush().unwrap();
        writer.write_all(b"second\n").unwrap();
        writer.flush().unwrap();
        assert_eq!(sink.0.lock().normal.pop_front().unwrap(), b"first\n");
        assert!(sink.0.lock().normal.pop_front().is_none());
        writer.write_all(b"third\n").unwrap();
        writer.flush().unwrap();
        assert_eq!(sink.0.lock().normal.pop_front().unwrap(), b"third\n");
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
    fn usd(minor_units: u64) -> Money {
        Money {
            currency: Currency::Usd,
            minor_units,
        }
    }
    fn record_pending(wallet: &PersistingWallet, req: &str, amount: u64) {
        let (a, r) = (AccountId("acc".into()), RequestId(req.into()));
        let h = billing::model::HoldId(format!("h-{req}"));
        drop(wallet.settle(&a, &r, &h, usd(amount), &test_basis(usd)));
    }
    fn lazy_wallet(req: &str, amount: u64) -> PersistingWallet {
        let opts = sqlx::postgres::PgPoolOptions::new();
        let pool = opts
            .connect_lazy("postgres://postgres@127.0.0.1:1/unused")
            .unwrap();
        let raw = billing_postgres::PostgresWallet::new(pool, relay_server::billing::SystemClock);
        let wallet = PersistingWallet::new(Arc::new(raw), ActiveHolds::default());
        record_pending(&wallet, req, amount);
        wallet
    }
    fn emit(w: &mut LogWriter, bytes: &[u8]) {
        w.write_all(bytes).unwrap();
        w.flush().unwrap();
    }
    fn pause_normal(out: &TestSink, sink: &LogSink, msg: &[u8]) -> LogWriter {
        let mut normal = sink.normal_writer();
        out.0 .0.lock().unwrap().pause_next = true;
        emit(&mut normal, msg);
        let deadline = Instant::now() + TEST_WAIT_LIMIT;
        let mut g = out.0 .0.lock().unwrap();
        while !g.paused {
            let rem = deadline.saturating_duration_since(Instant::now());
            assert!(!rem.is_zero(), "timed out waiting for test sink pause");
            let (guard, status) = out.0 .1.wait_timeout(g, rem).unwrap();
            g = guard;
            if status.timed_out() {
                assert!(g.paused, "timed out waiting for test sink pause");
            }
        }
        normal
    }
    #[tokio::test]
    async fn unfinished_report_survives_full_normal_log_queue() {
        let (out, wallet) = (TestSink::default(), lazy_wallet("fq-r1", 25));
        let _resume = ResumeGuard(out.clone());
        let sink = LogSink::spawn(out.clone(), LOG_QUEUE_CAPACITY).unwrap();
        let (_, critical) = sink.reports(REPORT_LIMIT);
        let mut normal = pause_normal(&out, &sink, b"block\n");
        for idx in 0..LOG_QUEUE_CAPACITY {
            emit(&mut normal, format!("fill-{idx}\n").as_bytes());
        }
        emit(&mut normal, b"overflow\n");
        let (out_r, hub) = (out.clone(), Arc::clone(&sink.0));
        let resume = std::thread::spawn(move || {
            let queued = hub.wait_for(TEST_WAIT_LIMIT, |q| !q.critical.is_empty());
            out_r.resume();
            queued
        });
        let p = wallet.pending();
        let res = finalize_unfinished(p, critical, false, REPORT_LIMIT, Ok(())).await;
        assert!(res.is_ok(), "{res:?}");
        assert!(resume.join().unwrap(), "critical log record was not queued");
        let logs = out.take();
        assert!(!logs.contains("overflow"), "{logs}");
        let ok_both = logs.contains("\"reason\":\"pending_unfinished:25\"")
            && logs.contains("\"reason\":\"aborted_tasks_undrained\"");
        assert!(ok_both, "{logs}");
        record_pending(&wallet, "fq-r2", 14);
        assert!(out.take().contains("\"reason\":\"pending_unfinished:14\""));
    }
    #[tokio::test]
    async fn unfinished_report_exposes_output_failure() {
        use io::ErrorKind::{BrokenPipe, PermissionDenied, WriteZero};
        use MainError::{LeaseLost, ShutdownReport, UnfinishedReport};
        use ReportError::{Disconnected, Write as WriteErr};
        let wallet = lazy_wallet("fl-r1", 30);
        let fail_sink = |kind| {
            let out = TestSink::default();
            out.0 .0.lock().unwrap().fail = Some(kind);
            LogSink::spawn(out, LOG_QUEUE_CAPACITY).unwrap()
        };
        let run = |s: &LogSink, d, r| {
            let c = s.reports(REPORT_LIMIT).1;
            finalize_unfinished(wallet.pending(), c, d, REPORT_LIMIT, r)
        };
        let (s1, s2) = (fail_sink(BrokenPipe), fail_sink(PermissionDenied));
        let r1 = run(&s1, true, Ok(())).await;
        assert!(matches!(r1, Err(UnfinishedReport(WriteErr(BrokenPipe)))));
        let mut n2 = s2.normal_writer();
        emit(&mut n2, b"norm\n");
        s2.0.wait(|q| q.dead);
        emit(&mut n2, b"after\n");
        assert!(s2.0.lock().normal.is_empty());
        let r2 = run(&s2, true, Err(LeaseLost)).await;
        assert!(
            matches!(r2, Err(ShutdownReport { shutdown, report: WriteErr(PermissionDenied) }) if matches!(*shutdown, LeaseLost))
        );
        let (s3, dead) = (fail_sink(WriteZero), LogSink::new(1));
        dead.0.lock().dead = true;
        assert!(matches!(
            run(&s3, false, Ok(())).await,
            Err(UnfinishedReport(WriteErr(WriteZero)))
        ));
        assert!(matches!(
            run(&dead, true, Ok(())).await,
            Err(UnfinishedReport(Disconnected))
        ));
        let drop_sink = LogSink::spawn(TestSink::default(), 1).unwrap();
        let hub = Arc::clone(&drop_sink.0);
        let extra = drop_sink.clone();
        drop(extra);
        assert!(!hub.lock().closed);
        drop(drop_sink);
        assert!(hub.lock().closed);
        hub.wait(|q| q.dead);
    }
    #[tokio::test]
    async fn unfinished_report_waits_for_drain_and_bounds_stalled_shutdown() {
        use MainError::UnfinishedReport;
        let (out, wallet) = (TestSink::default(), lazy_wallet("dr-r1", 18));
        let _resume = ResumeGuard(out.clone());
        let sink = LogSink::spawn(out.clone(), LOG_QUEUE_CAPACITY).unwrap();
        let (_, critical) = sink.reports(REPORT_LIMIT);
        let ms = Duration::from_millis;
        let _normal = pause_normal(&out, &sink, b"busy\n");
        let (out_r, hub) = (out.clone(), Arc::clone(&sink.0));
        let (waited_tx, waited_rx) = tokio::sync::oneshot::channel();
        let (go_tx, go_rx) = mpsc::channel();
        let gate = std::thread::spawn(move || {
            let queued = hub.wait_for(TEST_WAIT_LIMIT, |q| !q.critical.is_empty());
            let _ = waited_tx.send(queued);
            if queued {
                let _ = go_rx.recv_timeout(TEST_WAIT_LIMIT);
            }
            out_r.resume();
            queued
        });
        let res = {
            let f = finalize_unfinished(wallet.pending(), critical.clone(), true, ms(500), Ok(()));
            let mut fut = std::pin::pin!(f);
            let ready = tokio::select! {
                biased;
                res = &mut fut => Some(res),
                waited = waited_rx => {
                    assert!(waited.unwrap(), "critical log record was not queued");
                    None
                }
            };
            assert!(ready.is_none() && out.take().is_empty());
            go_tx.send(()).unwrap();
            fut.await
        };
        assert!(gate.join().unwrap());
        assert!(res.is_ok() && out.take().contains("\"reason\":\"pending_unfinished:18\""));
        let _normal2 = pause_normal(&out, &sink, b"stall\n");
        let t0 = Instant::now();
        let stalled = finalize_unfinished(wallet.pending(), critical, true, ms(15), Ok(())).await;
        assert!(t0.elapsed() < ms(300));
        assert!(matches!(
            stalled,
            Err(UnfinishedReport(ReportError::TimedOut))
        ));
        out.resume();
    }
}
