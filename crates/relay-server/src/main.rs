#![forbid(unsafe_code)]
#![deny(warnings)]
mod outbox;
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
use relay_server::chat::{ActiveTasks, ChatServices, JsonReport};
use relay_server::{billing, catalog, identity, migrate, pricing, ModelConfig};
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
    write_status(error.to_string());
}
fn write_status(message: String) {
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
type ShutdownLimits = (Duration, Duration, Duration, Duration);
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
    dropped: usize,
    cap: usize,
    normal: VecDeque<Vec<u8>>,
    critical: VecDeque<(Vec<u8>, CriticalAck)>,
    closed: bool,
    dead: bool,
    failed: Option<io::ErrorKind>,
}
struct LogHub(
    Mutex<LogQueue>,
    Condvar,
    AtomicUsize,
    std::sync::OnceLock<outbox::Outbox>,
);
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
            std::sync::OnceLock::new(),
        )))
    }
    fn spawn<W: Write + Send + 'static>(writer: W, cap: usize) -> io::Result<Self> {
        let sink = Self::new(cap);
        let hub = Arc::clone(&sink.0);
        drop(std::thread::Builder::new().spawn(move || run_log_worker(&hub, writer))?);
        Ok(sink)
    }
    fn production() -> io::Result<Self> {
        let sink = Self::spawn(io::stderr(), LOG_QUEUE_CAPACITY)?;
        if let Some(out) = outbox::Outbox::configured()? {
            let _ = sink.0 .3.set(out);
        }
        Ok(sink)
    }
    fn normal_writer(&self) -> LogWriter {
        LogWriter(self.clone(), Vec::new())
    }
    fn reports(&self, limit: Duration) -> (JsonReport, CriticalReport) {
        let budget = Arc::new(Mutex::new(CriticalBudget {
            deadline: None,
            limit,
            failed: None,
        }));
        let w = CriticalWriter(self.clone(), Vec::new(), Arc::clone(&budget));
        let inner = Arc::new(CriticalInner {
            report: JsonReport::new(w),
            serial: Mutex::new(()),
            budget,
        });
        (JsonReport::new(self.normal_writer()), CriticalReport(inner))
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
                    .or_else(|| {
                        (q.dropped > 0).then(|| {
                            let n = std::mem::take(&mut q.dropped);
                            (
                                format!(
                                    "{}\n",
                                    serde_json::json!({"event":"gateway_log_dropped","count":n})
                                )
                                .into_bytes(),
                                None,
                            )
                        })
                    })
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
        let receipt = self.0 .0 .3.get().and_then(|out| out.record(&bytes));
        let mut q = self.0 .0.lock();
        for item in receipt.into_iter().chain(std::iter::once(bytes)) {
            if !q.dead && q.normal.len() < q.cap {
                q.normal.push_back(item);
            } else {
                q.dropped = q.dropped.saturating_add(1);
            }
        }
        self.0 .0 .1.notify_one();
        Ok(())
    }
}
struct CriticalBudget {
    deadline: Option<Instant>,
    limit: Duration,
    failed: Option<ReportError>,
}
struct CriticalInner {
    report: JsonReport,
    serial: Mutex<()>,
    budget: Arc<Mutex<CriticalBudget>>,
}
impl CriticalInner {
    fn lock_serial(&self) -> std::sync::MutexGuard<'_, ()> {
        self.serial.lock().unwrap_or_else(PoisonError::into_inner)
    }
    fn lock_budget(&self) -> std::sync::MutexGuard<'_, CriticalBudget> {
        self.budget.lock().unwrap_or_else(PoisonError::into_inner)
    }
}
impl runtime::ports::Report for CriticalInner {
    fn usage_unreadable(&self, _: &runtime::events::UsageUnreadable) {}
    fn usage_unreadable_ratio(&self, _: &relay_gateway::UsageUnreadableRatio) {}
    fn settlement_capped(
        &self,
        _: &runtime::events::SettlementCapped,
        _: relay_gateway::Shortfall,
    ) {
    }
    fn meter_failed(&self, _: &relay_gateway::MeterFailed) {}
    fn channel_failed(&self, _: &relay_gateway::ChannelFailed) {}
    fn fault(&self, event: &runtime::events::Fault) {
        let _serial = self.lock_serial();
        self.report.fault(event);
    }
    fn hold_expired_released(&self, _: &runtime::events::HoldExpiredReleased) {}
}
#[derive(Clone)]
struct CriticalReport(Arc<CriticalInner>);
impl CriticalReport {
    fn begin(&self, limit: Duration) {
        let mut b = self.0.lock_budget();
        b.deadline = Instant::now().checked_add(limit);
        b.limit = limit;
    }
    fn finish(&self) -> Result<(), ReportError> {
        let _serial = self.0.lock_serial();
        let mut b = self.0.lock_budget();
        b.deadline = None;
        b.failed.map_or(Ok(()), Err)
    }
    fn check(&self) -> Result<(), ReportError> {
        let _serial = self.0.lock_serial();
        let b = self.0.lock_budget();
        b.failed.map_or(Ok(()), Err)
    }
}
fn remaining_from(deadline: Option<Instant>, fallback: Duration) -> Result<Duration, ReportError> {
    let rem = deadline.map_or(fallback, |dl| dl.saturating_duration_since(Instant::now()));
    (!rem.is_zero()).then_some(rem).ok_or(ReportError::TimedOut)
}
struct CriticalWriter(LogSink, Vec<u8>, Arc<Mutex<CriticalBudget>>);
impl CriticalWriter {
    fn fail(&self, err: ReportError) -> io::Error {
        let mut b = self.2.lock().unwrap_or_else(PoisonError::into_inner);
        b.failed = b.failed.or(Some(err));
        io::Error::other(err)
    }
    fn budget_window(&self) -> (Option<Instant>, Duration) {
        let b = self.2.lock().unwrap_or_else(PoisonError::into_inner);
        (b.deadline, b.limit)
    }
    #[cfg(test)]
    fn remaining(&self) -> Result<Duration, ReportError> {
        let (dl, limit) = self.budget_window();
        remaining_from(dl, limit)
    }
}
impl Write for CriticalWriter {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        self.1.extend_from_slice(buf);
        Ok(buf.len())
    }
    fn flush(&mut self) -> io::Result<()> {
        let bytes = std::mem::take(&mut self.1);
        let (dl, limit) = self.budget_window();
        let dl = dl.or_else(|| Instant::now().checked_add(limit));
        let _ = remaining_from(dl, limit).map_err(|e| self.fail(e))?;
        let mut bytes = bytes;
        if let Some(out) = self.0 .0 .3.get() {
            if let Some(receipt) = out.record(&bytes) {
                bytes.extend_from_slice(&receipt);
            }
        }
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
        let rem = remaining_from(dl, limit).map_err(|e| self.fail(e))?;
        match rx.recv_timeout(rem) {
            Ok(Ok(())) => self
                .0
                 .0
                 .3
                .get()
                .map_or(Ok(()), outbox::Outbox::check)
                .map_err(|e| self.fail(ReportError::Write(e.kind()))),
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
    let mut critical = None;
    let result = runtime.block_on(listen(config, &mut critical));
    runtime.shutdown_timeout(LOSS_DRAIN_LIMIT);
    finalize_exit(result, critical.as_ref())
}
fn finalize_exit(
    result: Result<(), MainError>,
    critical: Option<&CriticalReport>,
) -> Result<(), MainError> {
    match critical {
        Some(report) => combine_report(result, report.check()),
        None => result,
    }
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
async fn listen(config: Config, critical: &mut Option<CriticalReport>) -> Result<(), MainError> {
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
        let result = listen_database(&config, db, &lock, shutdown, critical).await;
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
const REPORT_LIMIT: Duration = Duration::from_secs(1);
const PENDING_FLUSH_DELAY: Duration = Duration::from_millis(100);

async fn bind_database(listen: SocketAddr) -> Result<Bound, MainError> {
    let runtime = tokio::runtime::Handle::current();
    tokio::task::spawn_blocking(move || runtime.block_on(Bound::bind(listen)))
        .await
        .map_err(ie)?
        .map_err(MainError::Serve)
}

async fn connect_prices(url: &str) -> Result<(pricing::PostgresPrices, sqlx::PgPool), MainError> {
    let (prices, pool) = pricing::connect_with_pool(url).await.map_err(ie)?;
    migrate::migrate_price_reviews_pool(&pool)
        .await
        .map_err(ie)?;
    migrate::migrate_channel_metrics_pool(&pool)
        .await
        .map_err(ie)?;
    sqlx::query("CREATE TABLE IF NOT EXISTS router_disabled_accounts (account TEXT PRIMARY KEY)")
        .execute(&pool)
        .await
        .map_err(ie)?;
    Ok((prices, pool))
}

async fn load_capacity(
    config: &Config,
    db: &DatabaseConfig,
    pool: &sqlx::PgPool,
) -> Result<Option<channel_registry::capacity::Control>, MainError> {
    if !db.capacity_control {
        return Ok(None);
    }
    config
        .check_capacity_bindings(pool)
        .await
        .map(Some)
        .map_err(ie)
}

async fn chat_protocol(
    config: &Config,
) -> Result<(OpenAiChat, relay_http::HttpUpstream), MainError> {
    let lim = config.models().iter().map(ModelConfig::limit);
    let up = config.upstream().cloned().unwrap_or_default();
    let ad = OpenAiChat::new(lim).map_err(ie)?;
    let uc = up.channels_client(config.channels()).map_err(ie)?;
    for channel in config.channels() {
        if !channel.ready_for_registration(&uc).await {
            return Err(ie(io::Error::other(
                "local engine not ready for configured model",
            )));
        }
    }
    Ok((ad, uc))
}

async fn listen_database<F>(
    config: &Config,
    db: &DatabaseConfig,
    lock: &billing::InstanceLock,
    shutdown: F,
    critical: &mut Option<CriticalReport>,
) -> Result<(), MainError>
where
    F: Future<Output = ()> + Send + 'static,
{
    let logs = LogSink::production().map_err(ie)?;
    let tasks = ActiveTasks::default();
    let init = async {
        let fenced = lock.connect_wallet().await.map_err(ie)?;
        let (active, wl) = (billing::ActiveHolds::default(), fenced.wallet());
        let (_, wl_pool) = billing::connect_with_pool(db.url()).await.map_err(ie)?;
        let w2 = Arc::clone(&wl);
        let identity_pool = sqlx::PgPool::connect(db.identity_url()).await.map_err(ie)?;
        let limits = identity::KeyLimits::new(identity_pool.clone());
        let (ks, ct) = identity::from_pool_with_customers(identity_pool.clone(), w2)
            .await
            .map_err(ie)?;
        let ks = Arc::new(ks);
        let (cat, list, cat_pool) = catalog::connect_pair_with_pool(db.url())
            .await
            .map_err(ie)?;
        let rt = catalog::Routes::new(config.catalog_reader(cat))
            .with_local_models(config.local_models())
            .with_priced_models_pool(cat_pool.clone());
        let (pr, pr_pool) = connect_prices(db.url()).await?;
        let capacity = load_capacity(config, db, &cat_pool).await?;
        let admin_svc = AdminServices::new(Arc::clone(&wl), Arc::clone(&ks))
            .with_tasks(tasks.clone())
            .with_key_limits(limits.clone())
            .with_customer_types(identity_postgres::PostgresKeys::new(identity_pool))
            .with_postgres_wallet(fenced.clone(), active.clone())
            .with_billing_queries(wl_pool)
            .with_catalog(supply_postgres::PostgresCatalog::new(cat_pool))
            .with_price_reviews(pr_pool.clone());
        let (ad, uc) = chat_protocol(config).await?;
        let report = JsonReport::new(logs.normal_writer());
        let fenced = fenced
            .with_usage_source(uc.clone(), pr.clone(), &report)
            .await
            .map_err(ie)?;
        let wallet = billing::PersistingWallet::fenced(&fenced, active.clone());
        let svc = ChatServices::with_postgres_limits(ks, wl, ad, uc, pr, limits, report)
            .with_account_access(pr_pool.clone())
            .with_metrics(pr_pool)
            .with_listings(config.catalog_reader(list))
            .with_customer_types(ct)
            .with_persisting(wallet.clone(), tasks.clone());
        let svc = match capacity {
            Some(control) => svc.with_capacity(control),
            None => svc,
        };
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
    let scan = billing::spawn_hold_scanner(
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
            let _ = http_rx.await;
        },
    );
    let retry = spawn_pending_retry(wallet.clone(), JsonReport::new(logs.normal_writer()));
    let result = supervise(lock, serve, stop_http, &tasks, shutdown).await;
    stop_hold_scanner(stop_scan, scan).await;
    let lim = (DRAIN_LIMIT, LOSS_DRAIN_LIMIT, DRAIN_LIMIT, REPORT_LIMIT);
    let reports = logs.reports(REPORT_LIMIT);
    *critical = Some(reports.1.clone());
    let result = finish_pending(lock, &tasks, retry, &wallet, &reports, result, lim).await;
    let check = report_drain(&tasks, &wallet, &logs).await;
    result.and(check)
}

fn drain_complete(active: usize, admitting: usize, unpersisted: Option<usize>) -> bool {
    active == 0 && admitting == 0 && unpersisted == Some(0)
}

#[test]
fn drain_requires_quiescence_and_an_explicit_handoff_count() {
    assert!(drain_complete(0, 0, Some(0)));
    assert!(!drain_complete(1, 0, Some(0)));
    assert!(!drain_complete(0, 1, Some(0)));
    assert!(!drain_complete(0, 0, Some(1)));
    assert!(!drain_complete(0, 0, None));
}

async fn report_drain(
    tasks: &ActiveTasks,
    wallet: &billing::PersistingWallet,
    logs: &LogSink,
) -> Result<(), MainError> {
    let (active, admitting) = tasks.counts();
    let staged = tokio::time::timeout(REPORT_LIMIT, wallet.pending_handoff())
        .await
        .ok()
        .and_then(Result::ok);
    let (persisted, unpersisted) = staged.unzip();
    write_status(serde_json::json!({"event":"gateway_drain","active":active,"admitting":admitting,"pending_settlements":wallet.pending().len(),"handed_off":persisted,"unpersisted":unpersisted}).to_string());
    if !drain_complete(active, admitting, unpersisted) {
        return Err(MainError::IncompleteDrain);
    }
    logs.0
         .3
        .get()
        .map_or(Ok(()), outbox::Outbox::check)
        .map_err(ie)
}

async fn stop_hold_scanner(
    stop: tokio::sync::oneshot::Sender<()>,
    mut scan: tokio::task::JoinHandle<()>,
) {
    let _ = stop.send(());
    if tokio::time::timeout(LOSS_DRAIN_LIMIT, &mut scan)
        .await
        .is_err()
    {
        scan.abort();
        let _ = tokio::time::timeout(LOSS_DRAIN_LIMIT, &mut scan).await;
    }
}

fn combine_report(
    result: Result<(), MainError>,
    report: Result<(), ReportError>,
) -> Result<(), MainError> {
    match (result, report) {
        (res, Ok(())) => res,
        (Ok(()), Err(report)) => Err(MainError::UnfinishedReport(report)),
        (
            Err(err @ (MainError::UnfinishedReport(_) | MainError::ShutdownReport { .. })),
            Err(_),
        ) => Err(err),
        (Err(shutdown), Err(report)) => Err(MainError::ShutdownReport {
            shutdown: Box::new(shutdown),
            report,
        }),
    }
}
async fn finish_pending(
    lock: &billing::InstanceLock,
    tasks: &ActiveTasks,
    retry: tokio::task::JoinHandle<()>,
    wallet: &billing::PersistingWallet,
    reports: &(JsonReport, CriticalReport),
    mut result: Result<(), MainError>,
    limits: ShutdownLimits,
) -> Result<(), MainError> {
    if result.is_ok() {
        tokio::select! {
            biased;
            () = lock.wait_lost() => result = Err(MainError::LeaseLost),
            _ = tokio::time::timeout(limits.0, tasks.drain()) => {}
        }
    }
    tasks.abort_all();
    let mut drained = tokio::time::timeout(limits.1, tasks.drain()).await.is_ok();
    retry.abort();
    let _ = tokio::time::timeout(LOSS_DRAIN_LIMIT, retry).await;
    if !matches!(result, Err(MainError::LeaseLost)) {
        let (flush_res, done) =
            flush_pending(lock, tasks, drained, wallet, &reports.0, limits.2).await;
        drained = done;
        result = result.and(flush_res);
    }
    finalize_unfinished(
        wallet.pending(),
        reports.1.clone(),
        drained,
        limits.3,
        result,
    )
    .await
}
async fn finalize_unfinished(
    pending: billing::PendingSettlements,
    critical: CriticalReport,
    drained: bool,
    limit: Duration,
    result: Result<(), MainError>,
) -> Result<(), MainError> {
    critical.begin(limit);
    let report_res = tokio::task::spawn_blocking(move || {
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
    combine_report(result, report_res)
}
async fn flush_pending(
    lock: &billing::InstanceLock,
    tasks: &ActiveTasks,
    drained: bool,
    wallet: &billing::PersistingWallet,
    report: &JsonReport,
    limit: Duration,
) -> (Result<(), MainError>, bool) {
    let mut done = drained;
    let res = {
        let mut drain = std::pin::pin!(tasks.drain());
        let flush = async {
            let mut tick = tokio::time::interval(PENDING_FLUSH_DELAY);
            tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
            while !done || !wallet.pending().is_empty() {
                if done {
                    tick.tick().await;
                } else {
                    tokio::select! {
                        biased;
                        () = &mut drain => done = true,
                        _ = tick.tick() => {}
                    }
                }
                wallet.retry(report).await;
            }
        };
        tokio::select! {
            biased;
            () = lock.wait_lost() => Err(MainError::LeaseLost),
            _ = tokio::time::timeout(limit, flush) => Ok(()),
        }
    };
    (res, done)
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
    shutdown: impl Future<Output = ()>,
) -> Result<(), MainError>
where
    F: Future<Output = Result<(), ServeError>>,
{
    let mut serve = std::pin::pin!(serve);
    tokio::select! {
        biased;
        () = lock.wait_lost() => {
            let _ = stop_http.send(());
            tasks.abort_all();
            let _ = tokio::time::timeout(LOSS_DRAIN_LIMIT, &mut serve).await;
            Err(MainError::LeaseLost)
        }
        () = shutdown => {
            tasks.close();
            let _=stop_http.send(());
            tokio::select! {
                biased;
                () = lock.wait_lost()=> Err(MainError::LeaseLost),
                done=tokio::time::timeout(DRAIN_LIMIT,&mut serve)=>done.map_err(|_|MainError::IncompleteDrain)?.map_err(MainError::Serve)
            }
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
    #[error("incomplete drain or unconfirmed settlement handoff")]
    IncompleteDrain,
    #[error("billing instance lease lost")]
    LeaseLost,
    #[error("{0}")]
    UnfinishedReport(ReportError),
    #[error("{shutdown}; {report}")]
    ShutdownReport {
        shutdown: Box<MainError>,
        report: ReportError,
    },
}

#[cfg(test)]
mod tests {
    use super::{
        combine_report, finalize_exit, finalize_unfinished, finish_pending, flush_pending,
        CriticalReport, LogSink, LogWriter, MainError, ReportError, ServeError, ShutdownLimits,
        DRAIN_LIMIT, LOG_QUEUE_CAPACITY, LOSS_DRAIN_LIMIT, REPORT_LIMIT,
    };
    use billing::model::{PricingBasis, SellingPriceVersionId, TokenPrices};
    use billing::ports::Wallet;
    use kernel::model::{
        AccountId, ChannelId, CreditId, Currency, CustomerType, KeyId, ModelId, Money, RequestId,
        UnixMillis,
    };
    use relay_server::billing::{ActiveHolds, InstanceLock, PersistingWallet};
    use relay_server::chat::{ActiveTasks, JsonReport};
    use std::io::{self, Write};
    use std::sync::{mpsc, Arc, Condvar, Mutex};
    use std::time::{Duration, Instant};

    const TEST_WAIT_LIMIT: Duration = Duration::from_secs(2);

    #[derive(Default)]
    struct Gate {
        pause_next: bool,
        paused: bool,
        fail: Option<io::ErrorKind>,
        flush_fail: Option<io::ErrorKind>,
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
        fn wait_contains(&self, needle: &[u8]) {
            let deadline = Instant::now() + TEST_WAIT_LIMIT;
            let mut g = self.0 .0.lock().unwrap();
            while !g.out.windows(needle.len()).any(|w| w == needle) {
                let rem = deadline.saturating_duration_since(Instant::now());
                assert!(!rem.is_zero(), "timed out waiting for test sink output");
                let (guard, status) = self.0 .1.wait_timeout(g, rem).unwrap();
                g = guard;
                if status.timed_out() {
                    assert!(
                        g.out.windows(needle.len()).any(|w| w == needle),
                        "timed out waiting for test sink output"
                    );
                }
            }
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
            self.0 .1.notify_all();
            Ok(buf.len())
        }
        fn flush(&mut self) -> io::Result<()> {
            let g = self.0 .0.lock().unwrap();
            g.flush_fail
                .or(g.fail)
                .map_or(Ok(()), |k| Err(io::Error::from(k)))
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
        let writer = super::CriticalWriter(sink, Vec::new(), Arc::clone(&critical.0.budget));
        assert_eq!(writer.remaining(), Ok(REPORT_LIMIT));
        critical.begin(Duration::from_millis(80));
        let rem1 = writer.remaining().unwrap();
        std::thread::sleep(Duration::from_millis(5));
        let rem2 = writer.remaining().unwrap();
        assert!(!rem2.is_zero() && rem2 < rem1 && rem1 <= Duration::from_millis(80));
        assert_eq!(critical.finish(), Ok(()));
        assert_eq!(writer.remaining(), Ok(Duration::from_millis(80)));
        critical.begin(Duration::ZERO);
        assert_eq!(writer.remaining(), Err(ReportError::TimedOut));
        critical.begin(Duration::MAX);
        assert_eq!(writer.remaining(), Ok(Duration::MAX));
        assert_eq!(critical.finish(), Ok(()));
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
        assert_eq!(sink.0.lock().dropped, 1);
        assert_eq!(sink.0.lock().normal.pop_front().unwrap(), b"first\n");
        assert!(sink.0.lock().normal.pop_front().is_none());
        writer.write_all(b"third\n").unwrap();
        writer.flush().unwrap();
        assert_eq!(sink.0.lock().normal.pop_front().unwrap(), b"third\n");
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
    fn usd(minor_units: u64) -> Money {
        Money {
            currency: Currency::Usd,
            minor_units,
        }
    }

    struct TestDb(
        String,
        (sqlx::PgPool, sqlx::PgPool),
        InstanceLock,
        PersistingWallet,
        (AccountId, KeyId, PricingBasis),
        (TestSink, (JsonReport, CriticalReport)),
    );
    impl TestDb {
        async fn open(tag: &str, ttl: Duration) -> Option<Self> {
            let Some(url) = std::env::var("DATABASE_URL").ok().filter(|u| !u.is_empty()) else {
                assert!(std::env::var_os("CI").is_none(), "DATABASE_URL required");
                return None;
            };
            let sc = format!("relay_main_{tag}_{}", std::process::id());
            let adm = sqlx::PgPool::connect(&url).await.unwrap();
            exec_sql(&adm, &format!("CREATE SCHEMA {sc}")).await;
            let sep = if url.contains('?') { '&' } else { '?' };
            let scoped = format!("{url}{sep}options=-c%20search_path%3D{sc}");
            let pool = sqlx::PgPool::connect(&scoped).await.unwrap();
            // 首次建表可能等待迁移锁。先建好空库，再开始测试短租约。
            billing_postgres::PostgresWallet::<relay_server::billing::SystemClock>::migrate(&pool)
                .await
                .unwrap();
            let lock = InstanceLock::try_acquire(&scoped, ttl)
                .await
                .unwrap()
                .expect("a new schema must grant the test lease");
            let fenced = lock.connect_wallet().await.unwrap();
            let raw = fenced.wallet();
            let w = PersistingWallet::fenced(&fenced, ActiveHolds::default());
            let (a, k) = (AccountId(format!("{tag}-a")), KeyId(format!("{tag}-k")));
            raw.open_account(&a, Currency::Usd).await.unwrap();
            let cid = CreditId(format!("{tag}-c"));
            raw.credit(&a, &cid, usd(100)).await.unwrap();
            let out = TestSink::default();
            let sink = LogSink::spawn(out.clone(), LOG_QUEUE_CAPACITY).unwrap();
            let (reps, ids) = (sink.reports(REPORT_LIMIT), (a, k, test_basis(usd)));
            Some(Self(sc, (adm, pool), lock, w, ids, (out, reps)))
        }
        fn logs(&self) -> String {
            self.5 .0.take()
        }
        async fn bal(&self) -> i64 {
            let b = self.3.balance(&self.4 .0, Currency::Usd).await;
            b.unwrap().minor_units
        }
        async fn hold(&self, req: &RequestId, n: u64) -> billing::model::HoldId {
            let h = self.3.hold(&self.4 .0, req, &self.4 .1, None, usd(n));
            h.await.unwrap()
        }
        async fn fail_settle(&self, req: &RequestId, held: u64, settled: u64) {
            let h = self.hold(req, held).await;
            for sql in [
                "CREATE OR REPLACE FUNCTION fail_pending() RETURNS trigger LANGUAGE plpgsql AS $fn$ BEGIN RAISE EXCEPTION 'injected'; END; $fn$",
                "DROP TRIGGER IF EXISTS fail_pending ON hold_settlement_contexts",
                "CREATE TRIGGER fail_pending BEFORE INSERT OR UPDATE ON hold_settlement_contexts FOR EACH ROW EXECUTE FUNCTION fail_pending()",
            ] {
                exec_sql(&self.1 .1, sql).await;
            }
            let s = self.3.settle(&self.4 .0, req, &h, usd(settled), &self.4 .2);
            assert!(s.await.is_err());
        }
        async fn finish(
            &self,
            ts: &ActiveTasks,
            res: Result<(), MainError>,
            lim: ShutdownLimits,
        ) -> Result<(), MainError> {
            let rt = tokio::spawn(std::future::pending());
            finish_pending(&self.2, ts, rt, &self.3, &self.5 .1, res, lim).await
        }
        async fn late(
            &self,
            req: &RequestId,
            held: u64,
            settled: u64,
        ) -> (ActiveTasks, mpsc::Sender<()>) {
            let (hd, ts) = (self.hold(req, held).await, ActiveTasks::default());
            let (go, (tx, rx)) = (Arc::new(tokio::sync::Notify::new()), mpsc::channel());
            let (gn, wl, ac) = (Arc::clone(&go), self.3.clone(), self.4 .0.clone());
            let (rq, bs) = (req.clone(), self.4 .2.clone());
            relay_gateway::Spawn::spawn(&ts, async move {
                gn.notify_one();
                let _ = rx.recv();
                drop(wl.settle(&ac, &rq, &hd, usd(settled), &bs));
                tokio::task::yield_now().await;
            });
            go.notified().await;
            (ts, tx)
        }
        async fn close(self) {
            self.2.release().await;
            self.1 .1.close().await;
            let drop_sql = format!("DROP SCHEMA IF EXISTS {} CASCADE", self.0);
            exec_sql(&self.1 .0, &drop_sql).await;
            self.1 .0.close().await;
        }
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn finish_pending_handles_timeout_flush_and_lease_loss() {
        let Some(db) = TestDb::open("m", Duration::from_millis(900)).await else {
            return;
        };
        let [r1, r2, r3] = ["m-r1", "m-r2", "m-r3"].map(|s| RequestId(s.into()));
        let empty = ActiveTasks::default();
        let rm_tr = "DROP TRIGGER fail_pending ON hold_settlement_contexts";
        db.fail_settle(&r1, 40, 20).await;
        let (t0, d_short) = (Instant::now(), Duration::from_millis(20));
        let full = (DRAIN_LIMIT, LOSS_DRAIN_LIMIT, DRAIN_LIMIT, REPORT_LIMIT);
        let short = (DRAIN_LIMIT, LOSS_DRAIN_LIMIT, d_short, REPORT_LIMIT);
        let r = db.finish(&empty, Ok(()), short).await;
        assert!(r.is_ok() && t0.elapsed() < Duration::from_secs(2) && db.3.pending().len() == 1);
        assert!(db.logs().contains("pending_unfinished:20"));
        exec_sql(&db.1 .1, rm_tr).await;
        let lost = Err(MainError::LeaseLost);
        let r = db.finish(&empty, lost, full).await;
        assert!(matches!(r, Err(MainError::LeaseLost)) && db.3.pending().len() == 1);
        assert!(db.logs().contains("pending_unfinished:20"));
        let r = db.finish(&empty, Ok(()), full).await;
        assert!(r.is_ok() && db.3.pending().is_empty() && db.logs().is_empty());
        assert_eq!(db.bal().await, 80);
        let (ts, tx) = db.late(&r3, 20, 10).await;
        tokio::spawn(async move {
            tokio::time::sleep(Duration::from_millis(25)).await;
            let _ = tx.send(());
        });
        let lim = (
            Duration::from_millis(10),
            LOSS_DRAIN_LIMIT,
            DRAIN_LIMIT,
            REPORT_LIMIT,
        );
        let r = db.finish(&ts, Ok(()), lim).await;
        assert!(r.is_ok() && db.3.pending().is_empty() && db.logs().is_empty());
        assert_eq!(db.bal().await, 70);
        db.fail_settle(&r2, 30, 15).await;
        exec_sql(&db.1 .1, rm_tr).await;
        exec_sql(&db.1 .1, "DELETE FROM relay_instance_lease").await;
        let w = tokio::time::timeout(Duration::from_secs(5), db.2.wait_lost());
        assert!(w.await.is_ok());
        let fl = flush_pending(&db.2, &empty, true, &db.3, &db.5 .1 .0, DRAIN_LIMIT);
        assert!(matches!(fl.await.0, Err(MainError::LeaseLost)));
        let r = db.finish(&empty, Ok(()), full).await;
        assert!(matches!(r, Err(MainError::LeaseLost)) && db.3.pending().len() == 1);
        assert!(db.logs().contains("pending_unfinished:15"));
        let q = "SELECT state FROM holds WHERE account = 'm-a' AND request = 'm-r2'";
        let st: String = sqlx::query_scalar(q).fetch_one(&db.1 .1).await.unwrap();
        assert_eq!(st, "open");
        db.close().await;
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn finish_pending_flushes_on_serve_error_while_lease_live() {
        let Some(db) = TestDb::open("srv", Duration::from_millis(900)).await else {
            return;
        };
        let [r1, r2] = ["srv-r1", "srv-r2"].map(|s| RequestId(s.into()));
        let empty = ActiveTasks::default();
        let rm_tr = "DROP TRIGGER fail_pending ON hold_settlement_contexts";
        let full = (DRAIN_LIMIT, LOSS_DRAIN_LIMIT, DRAIN_LIMIT, REPORT_LIMIT);
        let serve_err = || {
            Err(MainError::Serve(ServeError::Serve(io::Error::other(
                "http serve failed",
            ))))
        };
        db.fail_settle(&r1, 40, 20).await;
        exec_sql(&db.1 .1, rm_tr).await;
        let r = db.finish(&empty, serve_err(), full).await;
        assert!(matches!(r, Err(MainError::Serve(_))));
        assert!(db.3.pending().is_empty() && db.logs().is_empty());
        assert_eq!(db.bal().await, 80);
        db.fail_settle(&r2, 30, 15).await;
        let t0 = Instant::now();
        exec_sql(&db.1 .1, "DELETE FROM relay_instance_lease").await;
        let r = db.finish(&empty, serve_err(), full).await;
        assert!(matches!(r, Err(MainError::Serve(_))) && t0.elapsed() < Duration::from_secs(3));
        assert!(db.3.pending().len() == 1 && db.logs().contains("pending_unfinished:15"));
        exec_sql(&db.1 .1, rm_tr).await;
        let r = db.finish(&empty, serve_err(), full).await;
        assert!(matches!(r, Err(MainError::Serve(_))) && db.3.pending().len() == 1);
        assert!(db.logs().contains("pending_unfinished:15"));
        let q = "SELECT state FROM holds WHERE account = 'srv-a' AND request = 'srv-r2'";
        let st: String = sqlx::query_scalar(q).fetch_one(&db.1 .1).await.unwrap();
        assert_eq!(st, "open");
        db.close().await;
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn finish_pending_drains_and_reports_after_abort_timeout() {
        let Some(db) = TestDb::open("to", Duration::from_secs(10)).await else {
            return;
        };
        let (r1, r2) = (RequestId("to-r1".into()), RequestId("to-r2".into()));
        let (ts1, tx1) = db.late(&r1, 20, 10).await;
        let rel = tokio::spawn(async move {
            tokio::time::sleep(Duration::from_millis(45)).await;
            let _ = tx1.send(());
        });
        let ms = Duration::from_millis;
        let l1 = (ms(10), ms(20), DRAIN_LIMIT, REPORT_LIMIT);
        let res1 = db.finish(&ts1, Ok(()), l1).await;
        rel.await.unwrap();
        ts1.drain().await;
        assert!(res1.is_ok() && db.3.pending().is_empty() && db.logs().is_empty());
        assert_eq!(db.bal().await, 90);
        let (ts2, tx2) = db.late(&r2, 20, 12).await;
        let l2 = (ms(10), ms(20), ms(25), REPORT_LIMIT);
        let res2 = db.finish(&ts2, Ok(()), l2).await;
        assert!(res2.is_ok() && db.logs().contains("aborted_tasks_undrained"));
        tx2.send(()).unwrap();
        ts2.drain().await;
        assert!(db.logs().contains("pending_unfinished:12"));
        db.close().await;
    }

    #[tokio::test]
    async fn finalize_exit_exposes_late_report_failure_without_double_wrap() {
        use io::ErrorKind::WriteZero;
        use MainError::{LeaseLost, ShutdownReport, UnfinishedReport};
        use ReportError::Write as WriteErr;
        assert!(finalize_exit(Ok(()), None).is_ok());
        assert!(matches!(
            finalize_exit(Err(LeaseLost), None),
            Err(LeaseLost)
        ));
        let (out, wallet) = (TestSink::default(), lazy_wallet("ex-r1", 10));
        let sink = LogSink::spawn(out.clone(), LOG_QUEUE_CAPACITY).unwrap();
        let (_, critical) = sink.reports(REPORT_LIMIT);
        let fin = finalize_unfinished(
            wallet.pending(),
            critical.clone(),
            false,
            REPORT_LIMIT,
            Ok(()),
        )
        .await;
        assert!(finalize_exit(fin, Some(&critical)).is_ok());
        out.0 .0.lock().unwrap().flush_fail = Some(WriteZero);
        record_pending(&wallet, "ex-late", 11);
        assert!(matches!(
            finalize_exit(Ok(()), Some(&critical)),
            Err(UnfinishedReport(WriteErr(WriteZero)))
        ));
        assert!(matches!(
            finalize_exit(Err(LeaseLost), Some(&critical)),
            Err(ShutdownReport {
                shutdown,
                report: WriteErr(WriteZero),
            }) if matches!(*shutdown, LeaseLost)
        ));
        assert!(matches!(
            finalize_exit(Err(UnfinishedReport(WriteErr(WriteZero))), Some(&critical)),
            Err(UnfinishedReport(WriteErr(WriteZero)))
        ));
        assert!(matches!(
            finalize_exit(
                Err(ShutdownReport {
                    shutdown: Box::new(LeaseLost),
                    report: WriteErr(WriteZero),
                }),
                Some(&critical),
            ),
            Err(ShutdownReport {
                shutdown,
                report: WriteErr(WriteZero),
            }) if matches!(*shutdown, LeaseLost)
        ));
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
        let res = finalize_unfinished(p, critical.clone(), false, REPORT_LIMIT, Ok(())).await;
        assert!(res.is_ok(), "{res:?}");
        assert_eq!(critical.check(), Ok(()));
        assert!(resume.join().unwrap(), "critical log record was not queued");
        out.wait_contains(b"fill-0\n");
        let logs = out.take();
        assert!(!logs.contains("overflow"), "{logs}");
        let crit_pos = logs.find("\"reason\":\"pending_unfinished:25\"").unwrap();
        let fill_pos = logs.find("fill-0\n").unwrap();
        assert!(
            crit_pos < fill_pos && logs.contains("\"reason\":\"aborted_tasks_undrained\""),
            "{logs}"
        );
        record_pending(&wallet, "fq-r2", 14);
        assert!(out.take().contains("\"reason\":\"pending_unfinished:14\""));
        assert_eq!(critical.check(), Ok(()));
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
        let flush_out = TestSink::default();
        flush_out.0 .0.lock().unwrap().flush_fail = Some(WriteZero);
        let (s3, dead) = (
            LogSink::spawn(flush_out, LOG_QUEUE_CAPACITY).unwrap(),
            LogSink::new(1),
        );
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
    #[tokio::test]
    async fn sealed_late_report_exposes_post_finish_failures() {
        use io::ErrorKind::WriteZero;
        use MainError::{LeaseLost, ShutdownReport, UnfinishedReport};
        use ReportError::{Disconnected, TimedOut, Write as WriteErr};
        let (out1, w1) = (TestSink::default(), lazy_wallet("lt-r1", 10));
        let s1 = LogSink::spawn(out1.clone(), LOG_QUEUE_CAPACITY).unwrap();
        let (_, c1) = s1.reports(REPORT_LIMIT);
        assert!(
            finalize_unfinished(w1.pending(), c1.clone(), false, REPORT_LIMIT, Ok(()))
                .await
                .is_ok()
        );
        record_pending(&w1, "lt-ok", 11);
        assert!(out1.take().contains("\"reason\":\"pending_unfinished:11\""));
        assert_eq!(c1.check(), Ok(()));
        out1.0 .0.lock().unwrap().flush_fail = Some(WriteZero);
        record_pending(&w1, "lt-flush-fail", 12);
        assert_eq!(c1.check(), Err(WriteErr(WriteZero)));
        assert_eq!(c1.check(), Err(WriteErr(WriteZero)));
        assert!(matches!(
            combine_report(Ok(()), c1.check()),
            Err(UnfinishedReport(WriteErr(WriteZero)))
        ));
        assert!(
            matches!(combine_report(Err(LeaseLost), c1.check()), Err(ShutdownReport { shutdown, report: WriteErr(WriteZero) }) if matches!(*shutdown, LeaseLost))
        );
        let (out2, w2) = (TestSink::default(), lazy_wallet("lt-r2", 20));
        let s2 = LogSink::spawn(out2, LOG_QUEUE_CAPACITY).unwrap();
        let (_, c2) = s2.reports(REPORT_LIMIT);
        assert!(
            finalize_unfinished(w2.pending(), c2.clone(), false, REPORT_LIMIT, Ok(()))
                .await
                .is_ok()
        );
        s2.0.lock().dead = true;
        record_pending(&w2, "lt-disc", 21);
        assert_eq!(c2.check(), Err(Disconnected));
        let (out3, w3) = (TestSink::default(), lazy_wallet("lt-r3", 30));
        let _resume3 = ResumeGuard(out3.clone());
        let s3 = LogSink::spawn(out3.clone(), LOG_QUEUE_CAPACITY).unwrap();
        let ms = Duration::from_millis;
        let (_, c3) = s3.reports(ms(20));
        assert!(
            finalize_unfinished(w3.pending(), c3.clone(), false, ms(20), Ok(()))
                .await
                .is_ok()
        );
        let _norm3 = pause_normal(&out3, &s3, b"lt-stall\n");
        record_pending(&w3, "lt-timeout", 31);
        assert_eq!(c3.check(), Err(TimedOut));
        out3.resume();
    }
    #[tokio::test]
    async fn finish_waits_for_in_flight_late_report() {
        use io::ErrorKind::BrokenPipe;
        let (out, wallet) = (TestSink::default(), lazy_wallet("rc-r1", 40));
        let _resume = ResumeGuard(out.clone());
        let sink = LogSink::spawn(out.clone(), LOG_QUEUE_CAPACITY).unwrap();
        let (_, critical) = sink.reports(REPORT_LIMIT);
        assert!(finalize_unfinished(
            wallet.pending(),
            critical.clone(),
            false,
            REPORT_LIMIT,
            Ok(())
        )
        .await
        .is_ok());
        let _normal = pause_normal(&out, &sink, b"rc-block\n");
        let w_late = wallet.clone();
        let late = std::thread::spawn(move || record_pending(&w_late, "rc-late", 41));
        sink.0.wait(|q| !q.critical.is_empty());
        let (fin_tx, fin_rx) = mpsc::channel();
        let c_fin = critical.clone();
        let fin = std::thread::spawn(move || {
            let _ = fin_tx.send(c_fin.finish());
        });
        assert!(matches!(
            fin_rx.recv_timeout(Duration::from_millis(30)),
            Err(mpsc::RecvTimeoutError::Timeout)
        ));
        out.0 .0.lock().unwrap().fail = Some(BrokenPipe);
        out.resume();
        late.join().unwrap();
        assert_eq!(
            fin_rx.recv_timeout(TEST_WAIT_LIMIT).unwrap(),
            Err(ReportError::Write(BrokenPipe))
        );
        fin.join().unwrap();
        assert_eq!(critical.check(), Err(ReportError::Write(BrokenPipe)));
    }
    #[tokio::test]
    async fn timeout_does_not_block_subsequent_critical_reports() {
        use io::ErrorKind::BrokenPipe;
        use MainError::UnfinishedReport;
        use ReportError::{TimedOut, Write as WriteErr};
        let ms = Duration::from_millis;
        let (out, wallet) = (TestSink::default(), lazy_wallet("rec-r1", 50));
        let _resume = ResumeGuard(out.clone());
        let sink = LogSink::spawn(out.clone(), LOG_QUEUE_CAPACITY).unwrap();
        // 在计时前确认阻塞执行器和日志线程均已启动。保留后续 50 ms 的超时断言。
        let (mut writer, ready) = (sink.normal_writer(), out.clone());
        tokio::task::spawn_blocking(move || {
            let marker = b"rec-ready\n";
            emit(&mut writer, marker);
            ready.wait_contains(marker);
        })
        .await
        .unwrap();
        assert_eq!(out.take(), "rec-ready\n");
        let (_, critical) = sink.reports(ms(50));
        assert!(
            finalize_unfinished(wallet.pending(), critical.clone(), false, ms(50), Ok(()))
                .await
                .is_ok()
        );
        let _ = out.take();
        let _norm = pause_normal(&out, &sink, b"rec-stall\n");
        record_pending(&wallet, "rec-timeout", 51);
        assert_eq!(critical.check(), Err(TimedOut));
        out.resume();
        out.wait_contains(b"\"reason\":\"pending_unfinished:51\"");
        let _ = out.take();
        record_pending(&wallet, "rec-after", 52);
        let logs = out.take();
        assert!(
            logs.contains("\"reason\":\"pending_unfinished:52\""),
            "{logs}"
        );
        assert_eq!(critical.check(), Err(TimedOut));
        assert_eq!(critical.finish(), Err(TimedOut));
        let mut writer =
            super::CriticalWriter(sink.clone(), Vec::new(), Arc::clone(&critical.0.budget));
        writer.write_all(b"direct-ok\n").unwrap();
        assert!(writer.flush().is_ok());
        assert!(out.take().contains("direct-ok\n"));
        out.0 .0.lock().unwrap().fail = Some(BrokenPipe);
        writer.write_all(b"direct-fail\n").unwrap();
        let err = writer.flush().unwrap_err();
        assert_eq!(
            err.get_ref().and_then(|e| e.downcast_ref::<ReportError>()),
            Some(&WriteErr(BrokenPipe))
        );
        assert_eq!(sink.0.lock().failed, Some(BrokenPipe));
        assert_eq!(critical.check(), Err(TimedOut));
        let (out2, wallet2) = (TestSink::default(), lazy_wallet("rec-r2", 60));
        let _resume2 = ResumeGuard(out2.clone());
        let sink2 = LogSink::spawn(out2.clone(), LOG_QUEUE_CAPACITY).unwrap();
        let (_, critical2) = sink2.reports(ms(50));
        let _norm2 = pause_normal(&out2, &sink2, b"rec-stall-2\n");
        let stalled =
            finalize_unfinished(wallet2.pending(), critical2.clone(), false, ms(50), Ok(())).await;
        assert!(matches!(stalled, Err(UnfinishedReport(TimedOut))));
        assert_eq!(critical2.check(), Err(TimedOut));
        out2.resume();
        out2.wait_contains(b"\"reason\":\"pending_unfinished:60\"");
        let _ = out2.take();
        record_pending(&wallet2, "rec-post-fin", 61);
        let logs2 = out2.take();
        assert!(
            logs2.contains("\"reason\":\"pending_unfinished:61\""),
            "{logs2}"
        );
        assert_eq!(critical2.check(), Err(TimedOut));
        assert_eq!(critical2.finish(), Err(TimedOut));
    }
}
