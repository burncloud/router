//! 计费装配：连接 Postgres、执行 billing 的迁移，把 `PostgresWallet` 交给网关服务做冻结、结算、释放和开户入账。

use std::collections::HashMap;
use std::fmt::Write as _;
use std::future::Future;
use std::pin::pin;
use std::str::FromStr as _;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, PoisonError};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use billing::errors::{BillingRejection, WalletError};
use billing::model::{PendingHold, PricingBasis};
use billing::ports::Wallet;
use billing_postgres::{
    HoldUsageLookup, NoExternalUsageLookup, PostgresError, PostgresWallet, ReleaseIfUnreadable,
    ScanAlert, ScanReport, EXPIRE_AGE_MILLIS, SETTLE_AGE_MILLIS,
};
use kernel::model::{AccountId, Currency, Money, RequestId, UnixMillis};
use kernel::ports::Clock;
use runtime::events::{Fault, HoldExpiredReleased, Stage};
use runtime::ports::Report;
use sha2::{Digest as _, Sha256};
use tokio::sync::oneshot;
use tokio::task::JoinHandle;

/// 进程内正在执行上游转发的未结束冻结集合（按引用计数跟踪并发调用），避免管理接口或扫描器误释处理中的请求。
#[derive(Debug, Clone, Default)]
pub struct ActiveHolds(Arc<Mutex<HashMap<(AccountId, RequestId), usize>>>);

impl ActiveHolds {
    /// 登记一笔进入冻结或上游调用的请求（同键并发登记时递增引用计数）。
    pub fn insert(&self, account: AccountId, request: RequestId) {
        let mut guard = self.0.lock().unwrap_or_else(PoisonError::into_inner);
        let entry = guard.entry((account, request)).or_insert(0);
        *entry = entry.saturating_add(1);
    }
    /// 递减一笔请求的活跃引用计数；归零后从活跃集合移除。
    pub fn remove(&self, account: &AccountId, request: &RequestId) {
        let mut guard = self.0.lock().unwrap_or_else(PoisonError::into_inner);
        let key = (account.clone(), request.clone());
        if let Some(count) = guard.get_mut(&key) {
            if *count <= 1 {
                guard.remove(&key);
            } else {
                *count -= 1;
            }
        }
    }
    /// 判断请求是否仍在本进程处理中。
    #[must_use]
    pub fn contains(&self, account: &AccountId, request: &RequestId) -> bool {
        self.0
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .contains_key(&(account.clone(), request.clone()))
    }
}

/// 钱包用的系统时钟。早于 Unix 纪元时取 0，超出 `u64` 时取 `u64::MAX`。
#[derive(Debug, Clone, Copy, Default)]
pub struct SystemClock;

impl Clock for SystemClock {
    fn now(&self) -> UnixMillis {
        let millis = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map_or(0, |elapsed| {
                u64::try_from(elapsed.as_millis()).unwrap_or(u64::MAX)
            });
        UnixMillis(millis)
    }
}

/// 计费存储的装配失败。
#[derive(Debug, thiserror::Error)]
pub enum BillingError {
    #[error("failed to connect billing database: {0}")]
    Connect(#[source] sqlx::Error),
    #[error("failed to migrate billing database: {0}")]
    Migrate(#[source] PostgresError),
}

/// 连接 `database_url`，执行 billing 的迁移，返回网关服务用的 Postgres 钱包。
///
/// # Errors
///
/// 连不上数据库时返回 [`BillingError::Connect`]。迁移失败时返回 [`BillingError::Migrate`]。
pub async fn connect(database_url: &str) -> Result<PostgresWallet<SystemClock>, BillingError> {
    let pool = sqlx::PgPool::connect(database_url)
        .await
        .map_err(BillingError::Connect)?;
    PostgresWallet::<SystemClock>::migrate(&pool)
        .await
        .map_err(BillingError::Migrate)?;
    Ok(PostgresWallet::new(pool, SystemClock))
}
const CREATE_LEASE_SQL: &str = "CREATE TABLE IF NOT EXISTS relay_instance_lease (id SMALLINT PRIMARY KEY CHECK (id = 1), holder TEXT NOT NULL, app_name TEXT NOT NULL, expires_at TIMESTAMPTZ NOT NULL)";
const PEEK_LEASE_SQL: &str =
    "SELECT expires_at <= clock_timestamp() FROM relay_instance_lease WHERE id = 1";
const ACQUIRE_LEASE_SQL: &str = "INSERT INTO relay_instance_lease (id, holder, app_name, expires_at) VALUES (1, $1, $2, clock_timestamp() + make_interval(secs => $3)) ON CONFLICT (id) DO UPDATE SET holder = EXCLUDED.holder, app_name = EXCLUDED.app_name, expires_at = EXCLUDED.expires_at WHERE relay_instance_lease.expires_at <= clock_timestamp() RETURNING holder";
const CHECK_LEASE_SQL: &str = "SELECT EXISTS(SELECT 1 FROM relay_instance_lease WHERE id = 1 AND holder = $1 AND expires_at > clock_timestamp())";
const FENCE_OLD_SQL: &str = "SELECT pg_terminate_backend(pid, 2000) FROM pg_stat_activity WHERE datname = current_database() AND pid <> pg_backend_pid() AND left(application_name, 26) = $1 AND application_name <> $2";
const OLD_ALIVE_SQL: &str = "SELECT EXISTS(SELECT 1 FROM pg_stat_activity WHERE datname = current_database() AND pid <> pg_backend_pid() AND left(application_name, 26) = $1 AND application_name <> $2)";
const FENCE_OWN_SQL: &str = "SELECT pg_terminate_backend(pid, 2000) FROM pg_stat_activity WHERE datname = current_database() AND pid <> pg_backend_pid() AND application_name = $1";
const OWN_ALIVE_SQL: &str = "SELECT EXISTS(SELECT 1 FROM pg_stat_activity WHERE datname = current_database() AND pid <> pg_backend_pid() AND application_name = $1)";
const RENEW_LEASE_SQL: &str = "UPDATE relay_instance_lease SET expires_at = clock_timestamp() + make_interval(secs => $2) WHERE id = 1 AND holder = $1 AND expires_at > clock_timestamp()";
const RELEASE_LEASE_SQL: &str = "DELETE FROM relay_instance_lease WHERE id = 1 AND holder = $1";
const FENCE_DDL: [&str; 9] = [
    "CREATE OR REPLACE FUNCTION relay_enforce_instance_lease() RETURNS trigger LANGUAGE plpgsql SET search_path FROM CURRENT AS $$ BEGIN IF NOT EXISTS (SELECT 1 FROM relay_instance_lease WHERE id = 1 AND app_name = current_setting('application_name', true) AND expires_at > clock_timestamp() FOR SHARE) THEN RAISE EXCEPTION 'instance lease lost' USING ERRCODE = 'P0001'; END IF; RETURN NULL; END; $$",
    "DROP TRIGGER IF EXISTS relay_lease_holds ON holds",
    "CREATE CONSTRAINT TRIGGER relay_lease_holds AFTER INSERT OR UPDATE OR DELETE ON holds DEFERRABLE INITIALLY DEFERRED FOR EACH ROW EXECUTE FUNCTION relay_enforce_instance_lease()",
    "DROP TRIGGER IF EXISTS relay_lease_balances ON balances",
    "CREATE CONSTRAINT TRIGGER relay_lease_balances AFTER INSERT OR UPDATE OR DELETE ON balances DEFERRABLE INITIALLY DEFERRED FOR EACH ROW EXECUTE FUNCTION relay_enforce_instance_lease()",
    "DROP TRIGGER IF EXISTS relay_lease_entries ON entries",
    "CREATE CONSTRAINT TRIGGER relay_lease_entries AFTER INSERT OR UPDATE OR DELETE ON entries DEFERRABLE INITIALLY DEFERRED FOR EACH ROW EXECUTE FUNCTION relay_enforce_instance_lease()",
    "DROP TRIGGER IF EXISTS relay_lease_contexts ON hold_settlement_contexts",
    "CREATE CONSTRAINT TRIGGER relay_lease_contexts AFTER INSERT OR UPDATE OR DELETE ON hold_settlement_contexts DEFERRABLE INITIALLY DEFERRED FOR EACH ROW EXECUTE FUNCTION relay_enforce_instance_lease()",
];
static HOLDER_SEQ: AtomicU64 = AtomicU64::new(0);
fn schema_lock_key(schema: &str) -> i64 {
    let mut bytes = [0_u8; 8];
    bytes.copy_from_slice(&Sha256::digest(schema.as_bytes())[..8]);
    i64::from_be_bytes(bytes)
}
fn short_hex(input: &str) -> String {
    let mut out = String::with_capacity(16);
    for b in &Sha256::digest(input.as_bytes())[..8] {
        let _ = write!(&mut out, "{b:02x}");
    }
    out
}
fn ddl_lock_key(xact_key: i64) -> i64 {
    xact_key.wrapping_add(1)
}
fn lease_ok(held: bool, local: bool) -> bool {
    held && local
}
fn renew_timings(ttl: Duration) -> (Duration, Duration) {
    (ttl / 3, (ttl / 5).min(Duration::from_secs(5)))
}
fn take_pools(pools: &Mutex<Vec<sqlx::PgPool>>) -> Vec<sqlx::PgPool> {
    std::mem::take(&mut *pools.lock().unwrap_or_else(PoisonError::into_inner))
}
fn conn_err(err: sqlx::Error) -> BillingError {
    BillingError::Connect(err)
}
async fn lock_schema_tx(
    pool: &sqlx::PgPool,
    xact_key: i64,
) -> Result<sqlx::Transaction<'_, sqlx::Postgres>, BillingError> {
    let mut tx = pool.begin().await.map_err(conn_err)?;
    sqlx::query("SELECT pg_advisory_xact_lock($1)")
        .bind(xact_key)
        .execute(&mut *tx)
        .await
        .map_err(conn_err)?;
    Ok(tx)
}
async fn acquire_in_tx(
    pool: &sqlx::PgPool,
    xact_key: i64,
    (holder, prefix, app_name): (&str, &str, &str),
    ttl: Duration,
) -> Result<bool, BillingError> {
    let mut tx = lock_schema_tx(pool, xact_key).await?;
    let q_c = sqlx::query(CREATE_LEASE_SQL);
    q_c.execute(&mut *tx).await.map_err(conn_err)?;
    let q_p = sqlx::query_scalar::<_, bool>(PEEK_LEASE_SQL);
    let exp = q_p.fetch_optional(&mut *tx).await.map_err(conn_err)?;
    if matches!(exp, Some(false)) {
        let _ = tx.rollback().await;
        return Ok(false);
    }
    let q_old = sqlx::query_scalar::<_, bool>(FENCE_OLD_SQL)
        .bind(prefix)
        .bind(app_name);
    let _ = q_old.fetch_all(&mut *tx).await.map_err(conn_err)?;
    let q_cl = sqlx::query("SELECT pg_stat_clear_snapshot()");
    q_cl.execute(&mut *tx).await.map_err(conn_err)?;
    let q_alive = sqlx::query_scalar::<_, bool>(OLD_ALIVE_SQL)
        .bind(prefix)
        .bind(app_name);
    if q_alive.fetch_one(&mut *tx).await.map_err(conn_err)? {
        let _ = tx.rollback().await;
        return Err(BillingError::Connect(sqlx::Error::PoolTimedOut));
    }
    let q_acq = sqlx::query_scalar::<_, String>(ACQUIRE_LEASE_SQL)
        .bind(holder)
        .bind(app_name)
        .bind(ttl.as_secs_f64());
    let won = q_acq.fetch_optional(&mut *tx).await.map_err(conn_err)?;
    if won.as_deref() != Some(holder) {
        let _ = tx.rollback().await;
        return Ok(false);
    }
    tx.commit().await.map_err(conn_err)?;
    Ok(true)
}
async fn cleanup_own_lease(k: &LeaseLoop) {
    let Ok(mut tx) = lock_schema_tx(&k.pool, k.xact_key).await else {
        return;
    };
    let q_f = sqlx::query(FENCE_OWN_SQL).bind(&k.app_name);
    let _ = q_f.fetch_all(&mut *tx).await;
    let q_cl = sqlx::query("SELECT pg_stat_clear_snapshot()");
    let _ = q_cl.execute(&mut *tx).await;
    let q_a = sqlx::query_scalar::<_, bool>(OWN_ALIVE_SQL).bind(&k.app_name);
    if matches!(q_a.fetch_one(&mut *tx).await, Ok(false)) {
        let q_r = sqlx::query(RELEASE_LEASE_SQL).bind(&k.holder);
        let _ = q_r.execute(&mut *tx).await;
        let _ = tx.commit().await;
    }
}
/// 受单实例租约与数据库提交时延迟约束触发器保护的 Postgres 钱包句柄。
pub struct FencedWallet<C = SystemClock> {
    wallet: Arc<PostgresWallet<C>>,
    pool: sqlx::PgPool,
    scan_lock: Arc<tokio::sync::Mutex<()>>,
}
impl<C> Clone for FencedWallet<C> {
    fn clone(&self) -> Self {
        Self {
            wallet: Arc::clone(&self.wallet),
            pool: self.pool.clone(),
            scan_lock: Arc::clone(&self.scan_lock),
        }
    }
}
impl<C> std::fmt::Debug for FencedWallet<C> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("FencedWallet(..)")
    }
}
impl<C> FencedWallet<C> {
    /// 返回受单实例租约围栏保护的底层 [`PostgresWallet`]。
    #[must_use]
    pub fn wallet(&self) -> Arc<PostgresWallet<C>> {
        Arc::clone(&self.wallet)
    }
    pub(crate) fn pool(&self) -> &sqlx::PgPool {
        &self.pool
    }
}
/// Postgres 数据库级单实例租约锁：获取时先围栏旧会话再接管，持有期间后台自动续约，失锁后立刻阻断新连接并清理会话。
#[derive(Debug)]
pub struct InstanceLock {
    pool: sqlx::PgPool,
    database_url: String,
    holder: String,
    app_name: String,
    xact_key: i64,
    alive: Arc<AtomicBool>,
    wallet_pools: Arc<Mutex<Vec<sqlx::PgPool>>>,
    stop_tx: Option<oneshot::Sender<()>>,
    renew_task: Option<JoinHandle<()>>,
}
impl Drop for InstanceLock {
    fn drop(&mut self) {
        self.alive.store(false, Ordering::Release);
        if let Some(tx) = self.stop_tx.take() {
            let _ = tx.send(());
        }
    }
}
impl InstanceLock {
    /// 生产环境默认单实例租约时长（30 秒）。
    pub const DEFAULT_TTL: Duration = Duration::from_secs(30);
    /// 按指定租约时长尝试获取单实例租约：先在事务咨询锁下确认旧租约已过期并终止旧会话，再接管并启动后台自动续约。
    /// # Errors
    /// 连接数据库、建表、围栏旧会话或写入租约失败时返回 [`BillingError::Connect`]。
    pub async fn try_acquire(
        database_url: &str,
        ttl: Duration,
    ) -> Result<Option<Self>, BillingError> {
        let ttl = ttl.max(Duration::from_millis(300));
        let pool = sqlx::PgPool::connect(database_url)
            .await
            .map_err(conn_err)?;
        let q_sc = sqlx::query_scalar::<_, String>("SELECT current_schema()");
        let schema = q_sc.fetch_one(&pool).await.map_err(conn_err)?;
        let ns = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map_or(0, |d| d.as_nanos());
        let seq = HOLDER_SEQ.fetch_add(1, Ordering::Relaxed);
        let holder = short_hex(&format!("{}-{ns}-{seq}", std::process::id()));
        let (xact_key, prefix) = (
            schema_lock_key(&schema),
            format!("bc-relay:{}:", short_hex(&schema)),
        );
        let app_name = format!("{prefix}{holder}");
        let ids = (holder.as_str(), prefix.as_str(), app_name.as_str());
        let acquired = acquire_in_tx(&pool, xact_key, ids, ttl).await;
        if !matches!(acquired, Ok(true)) {
            pool.close().await;
            return acquired.map(|_| None);
        }
        let alive = Arc::new(AtomicBool::new(true));
        let wallet_pools = Arc::new(Mutex::new(Vec::new()));
        let (stop_tx, stop_rx) = oneshot::channel();
        let keeper = LeaseLoop {
            pool: pool.clone(),
            xact_key,
            holder: holder.clone(),
            app_name: app_name.clone(),
            ttl,
            alive: Arc::clone(&alive),
            wallet_pools: Arc::clone(&wallet_pools),
        };
        let renew_task = spawn_renew_loop(keeper, stop_rx);
        Ok(Some(Self {
            pool,
            database_url: String::from(database_url),
            holder,
            app_name,
            xact_key,
            alive,
            wallet_pools,
            stop_tx: Some(stop_tx),
            renew_task: Some(renew_task),
        }))
    }
    /// 使用本租约绑定的数据库连接配置构造受围栏保护的 [`FencedWallet`]。
    /// # Errors
    /// 连接字符串无效、连接/迁移失败或安装租约触发器失败时返回 [`BillingError`]。
    pub async fn connect_wallet(&self) -> Result<FencedWallet<SystemClock>, BillingError> {
        self.connect_wallet_with_clock(SystemClock).await
    }
    /// 使用本租约绑定的数据库连接配置和指定时钟构造受围栏保护的 [`FencedWallet`]。
    /// # Errors
    /// 连接字符串无效、连接/迁移失败或安装租约触发器失败时返回 [`BillingError`]。
    pub async fn connect_wallet_with_clock<C: Clock>(
        &self,
        clock: C,
    ) -> Result<FencedWallet<C>, BillingError> {
        let opts = sqlx::postgres::PgConnectOptions::from_str(&self.database_url)
            .map(|o| o.application_name(&self.app_name))
            .map_err(conn_err)?;
        let (a_acq, a_conn) = (Arc::clone(&self.alive), Arc::clone(&self.alive));
        let pool = sqlx::postgres::PgPoolOptions::new()
            .before_acquire(move |_, _| {
                let ok = a_acq.load(Ordering::Acquire);
                Box::pin(async move { ok.then_some(true).ok_or(sqlx::Error::PoolClosed) })
            })
            .after_connect(move |_, _| {
                let ok = a_conn.load(Ordering::Acquire);
                Box::pin(async move { ok.then_some(()).ok_or(sqlx::Error::PoolClosed) })
            })
            .connect_with(opts)
            .await
            .map_err(conn_err)?;
        let mig = PostgresWallet::<C>::migrate(&pool);
        mig.await.map_err(BillingError::Migrate)?;
        let mut tx = lock_schema_tx(&self.pool, ddl_lock_key(self.xact_key)).await?;
        for ddl in FENCE_DDL {
            sqlx::query(ddl).execute(&mut *tx).await.map_err(conn_err)?;
        }
        tx.commit().await.map_err(conn_err)?;
        let q_h = sqlx::query_scalar::<_, bool>(CHECK_LEASE_SQL).bind(&self.holder);
        let held = q_h.fetch_one(&self.pool).await.map_err(conn_err)?;
        self.wallet_pools
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .push(pool.clone());
        if !lease_ok(held, self.alive.load(Ordering::Acquire)) {
            pool.close().await;
            return Err(BillingError::Connect(sqlx::Error::PoolClosed));
        }
        Ok(FencedWallet {
            wallet: Arc::new(PostgresWallet::new(pool.clone(), clock)),
            pool,
            scan_lock: Arc::new(tokio::sync::Mutex::new(())),
        })
    }
    /// 停止续约、终止本实例全部钱包会话并删除租约行，确保释放后已借出的事务也无法提交。
    pub async fn release(mut self) {
        self.alive.store(false, Ordering::Release);
        if let Some(tx) = self.stop_tx.take() {
            let _ = tx.send(());
        }
        if let Some(task) = self.renew_task.take() {
            let _ = task.await;
        }
    }
}
struct LeaseLoop {
    pool: sqlx::PgPool,
    xact_key: i64,
    holder: String,
    app_name: String,
    ttl: Duration,
    alive: Arc<AtomicBool>,
    wallet_pools: Arc<Mutex<Vec<sqlx::PgPool>>>,
}
fn spawn_renew_loop(k: LeaseLoop, mut stop: oneshot::Receiver<()>) -> JoinHandle<()> {
    let (period, op_limit) = renew_timings(k.ttl);
    tokio::spawn(async move {
        loop {
            let renewed = tokio::select! {
                biased;
                _ = &mut stop => break,
                () = tokio::time::sleep(period) => {
                    let work = async {
                        let mut tx = lock_schema_tx(&k.pool, k.xact_key).await?;
                        let q = sqlx::query(RENEW_LEASE_SQL)
                            .bind(&k.holder)
                            .bind(k.ttl.as_secs_f64());
                        let done = q.execute(&mut *tx).await.map_err(conn_err)?;
                        if done.rows_affected() != 1 || !k.alive.load(Ordering::Acquire) {
                            let _ = tx.rollback().await;
                            return Ok::<bool, BillingError>(false);
                        }
                        tx.commit().await.map_err(conn_err)?;
                        Ok(true)
                    };
                    matches!(tokio::time::timeout(op_limit, work).await, Ok(Ok(true)))
                }
            };
            if !renewed {
                break;
            }
        }
        k.alive.store(false, Ordering::Release);
        for p in take_pools(&k.wallet_pools) {
            let _ = tokio::time::timeout(op_limit, p.close()).await;
        }
        let _ = tokio::time::timeout(k.ttl, cleanup_own_lease(&k)).await;
        k.pool.close().await;
    })
}
/// 在单实例租约围栏下执行一轮挂起冻结扫描（跳过 `active` 中处理中的请求），仅查持久化上下文。
/// # Errors
/// 无法列出未结束冻结时返回 [`PostgresError`]。
pub async fn scan_holds_once<C: Clock + Send + Sync, R: Report>(
    fenced: &FencedWallet<C>,
    active: &ActiveHolds,
    now: UnixMillis,
    report: &R,
) -> Result<ScanReport, PostgresError> {
    scan_holds_once_with_lookup(fenced, active, &NoExternalUsageLookup, now, report).await
}
/// 在单实例租约围栏下执行一轮挂起冻结扫描，本地无已确认金额时先调用 `lookup` 查询外部用量再决定补结或过期释放。
/// # Errors
/// 无法列出未结束冻结时返回 [`PostgresError`]。
pub async fn scan_holds_once_with_lookup<C, L, R>(
    fenced: &FencedWallet<C>,
    active: &ActiveHolds,
    lookup: &L,
    now: UnixMillis,
    report: &R,
) -> Result<ScanReport, PostgresError>
where
    C: Clock + Send + Sync,
    L: HoldUsageLookup,
    R: Report,
{
    let _scan = fenced.scan_lock.lock().await;
    let wallet = &*fenced.wallet;
    let cutoff = UnixMillis(now.0.saturating_sub(SETTLE_AGE_MILLIS));
    let holds = wallet
        .open_holds_created_before(cutoff)
        .await
        .map_err(|err| match err {
            WalletError::Storage(storage) => storage,
            WalletError::Rejected(_) => PostgresError::UnknownEntry,
        })?;
    let mut out = ScanReport {
        scanned: holds.len(),
        ..ScanReport::default()
    };
    for pending in holds {
        if active.contains(&pending.account, &pending.request) {
            continue;
        }
        let outcome = evaluate_inactive_hold(wallet, lookup, now, pending).await;
        if let Some(alert) = record_outcome(&mut out, outcome) {
            dispatch_alert(&alert, report);
        }
    }
    Ok(out)
}
enum HoldOutcome {
    Settled,
    ZeroUsage,
    Expired(PendingHold, UnixMillis),
    KeptPending(Option<ScanAlert>),
    AlreadyFinalized,
}
const fn is_overdue_24h(age: u64) -> bool {
    age > EXPIRE_AGE_MILLIS
}
fn record_outcome(out: &mut ScanReport, outcome: HoldOutcome) -> Option<ScanAlert> {
    let mut alert = None;
    match outcome {
        HoldOutcome::Settled => out.settled += 1,
        HoldOutcome::ZeroUsage => out.released_zero_usage += 1,
        HoldOutcome::AlreadyFinalized => out.already_finalized += 1,
        HoldOutcome::Expired(pending, released_at) => {
            out.released_expired += 1;
            let ev = ScanAlert::ExpiredReleased {
                pending,
                released_at,
            };
            out.alerts.push(ev.clone());
            alert = Some(ev);
        }
        HoldOutcome::KeptPending(ev) => {
            out.kept_pending += 1;
            if let Some(a) = &ev {
                out.alerts.push(a.clone());
            }
            alert = ev;
        }
    }
    alert
}
fn lookup_err(pending: PendingHold, e: impl std::fmt::Debug) -> HoldOutcome {
    let detail = format!("{e:?}");
    HoldOutcome::KeptPending(Some(ScanAlert::LookupFailed { pending, detail }))
}
fn settle_err(pending: PendingHold, amount: Money, overdue_24h: bool, d: String) -> HoldOutcome {
    HoldOutcome::KeptPending(Some(ScanAlert::SettleFailed {
        pending,
        amount,
        detail: d,
        overdue_24h,
    }))
}
async fn settle_resolved<C: Clock + Send + Sync>(
    w: &PostgresWallet<C>,
    p: PendingHold,
    amt: Money,
    basis: &PricingBasis,
    overdue: bool,
) -> HoldOutcome {
    match w.settle(&p.account, &p.request, &p.hold, amt, basis).await {
        Ok(()) => HoldOutcome::Settled,
        Err(WalletError::Rejected(
            BillingRejection::AlreadySettled | BillingRejection::AlreadyReleased,
        )) => HoldOutcome::AlreadyFinalized,
        Err(WalletError::Rejected(BillingRejection::OverdraftLimitExceeded)) => {
            HoldOutcome::KeptPending(Some(ScanAlert::SettleOverdraftExceeded {
                pending: p,
                amount: amt,
                overdue_24h: overdue,
            }))
        }
        Err(e) => settle_err(p, amt, overdue, format!("{e:?}")),
    }
}
async fn release_unreadable<C: Clock + Send + Sync>(
    w: &PostgresWallet<C>,
    p: PendingHold,
    expired_at: Option<UnixMillis>,
) -> HoldOutcome {
    let res = w.release_if_unreadable(&p.account, &p.request, &p.hold);
    match res.await {
        Ok(ReleaseIfUnreadable::Released) => {
            expired_at.map_or(HoldOutcome::ZeroUsage, |at| HoldOutcome::Expired(p, at))
        }
        Ok(ReleaseIfUnreadable::AlreadyResolved) => HoldOutcome::KeptPending(None),
        Ok(ReleaseIfUnreadable::AlreadyFinalized) => HoldOutcome::AlreadyFinalized,
        Err(e) => {
            let detail = format!("{e:?}");
            HoldOutcome::KeptPending(Some(ScanAlert::ReleaseFailed { pending: p, detail }))
        }
    }
}
async fn evaluate_inactive_hold<C: Clock + Send + Sync, L: HoldUsageLookup>(
    w: &PostgresWallet<C>,
    lookup: &L,
    now: UnixMillis,
    p: PendingHold,
) -> HoldOutcome {
    let overdue = is_overdue_24h(now.0.saturating_sub(p.created_at.0));
    let ctx = match w.hold_settlement_context(&p.account, &p.request).await {
        Ok(ctx) => ctx,
        Err(e) => return lookup_err(p, e),
    };
    if let Some((amt, basis)) = ctx
        .as_ref()
        .and_then(|c| c.resolved_amount.map(|a| (a, c.basis.clone())))
    {
        return settle_resolved(w, p, amt, &basis, overdue).await;
    }
    let basis_ref = ctx.as_ref().map(|c| &c.basis);
    match lookup.lookup(&p, basis_ref).await {
        Ok(Some(r)) if r.amount.minor_units == 0 && r.amount.currency == Currency::Usd => {
            release_unreadable(w, p, None).await
        }
        Ok(Some(r)) => {
            let rec = w.record_hold_settlement(&p.account, &p.request, &p.hold, r.amount, &r.basis);
            match rec.await {
                Ok(c) => match c.resolved_amount {
                    Some(amt) => settle_resolved(w, p, amt, &c.basis, overdue).await,
                    None => HoldOutcome::KeptPending(None),
                },
                Err(WalletError::Rejected(
                    BillingRejection::AlreadySettled | BillingRejection::AlreadyReleased,
                )) => HoldOutcome::AlreadyFinalized,
                Err(e) => settle_err(p, r.amount, overdue, format!("{e:?}")),
            }
        }
        Ok(None) if overdue => release_unreadable(w, p, Some(now)).await,
        Ok(None) => HoldOutcome::KeptPending(None),
        Err(e) => lookup_err(p, e),
    }
}
/// 在单实例租约围栏下按固定周期（默认 `DEFAULT_SCAN_INTERVAL` = 10 分钟）驱动挂起冻结扫描，收到关闭信号后立即退出。
#[must_use]
pub fn spawn_hold_scanner<C, R, F>(
    w: FencedWallet<C>,
    a: ActiveHolds,
    c: C,
    r: R,
    iv: Duration,
    stop: F,
) -> JoinHandle<()>
where
    C: Clock + Send + Sync + 'static,
    R: Report + Send + Sync + 'static,
    F: Future<Output = ()> + Send + 'static,
{
    spawn_hold_scanner_with_lookup(w, a, NoExternalUsageLookup, c, r, iv, stop)
}
/// 使用自定义外部用量查询器按固定周期驱动挂起冻结扫描，关闭信号可打断进行中的扫描轮次。
#[must_use]
pub fn spawn_hold_scanner_with_lookup<C, L, R, F>(
    wallet: FencedWallet<C>,
    active: ActiveHolds,
    lookup: L,
    clock: C,
    report: R,
    interval: Duration,
    shutdown: F,
) -> JoinHandle<()>
where
    C: Clock + Send + Sync + 'static,
    L: HoldUsageLookup + Send + Sync + 'static,
    R: Report + Send + Sync + 'static,
    F: Future<Output = ()> + Send + 'static,
{
    tokio::spawn(async move {
        let mut tick = tokio::time::interval(interval.max(Duration::from_millis(1)));
        tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        let mut stop = pin!(shutdown);
        loop {
            tokio::select! {
                biased;
                () = &mut stop => break,
                _ = tick.tick() => {
                    let scan = scan_holds_once_with_lookup(
                        &wallet, &active, &lookup, clock.now(), &report,
                    );
                    tokio::select! {
                        biased;
                        () = &mut stop => break,
                        res = scan => {
                            if let Err(err) = res {
                                report.fault(&Fault {
                                    stage: Stage::Settle,
                                    request: None,
                                    account: None,
                                    attempts: 1,
                                    detail: format!("hold_scanner_failed:{err:?}"),
                                });
                            }
                        }
                    }
                }
            }
        }
    })
}
fn dispatch_alert<R: Report>(alert: &ScanAlert, report: &R) {
    let (stage, p, detail) = match alert {
        ScanAlert::ExpiredReleased {
            pending: p,
            released_at,
        } => {
            report.hold_expired_released(&HoldExpiredReleased {
                request: p.request.clone(),
                account: p.account.clone(),
                key: p.key.clone(),
                hold: p.hold.clone(),
                held: p.amount,
                created_at: p.created_at,
                released_at: *released_at,
            });
            return;
        }
        ScanAlert::SettleOverdraftExceeded {
            pending: p,
            amount: a,
            overdue_24h: od,
        } => (
            Stage::Settle,
            p,
            format!("overdraft:{}:overdue={od}", a.minor_units),
        ),
        ScanAlert::SettleFailed {
            pending: p,
            amount: a,
            detail: d,
            overdue_24h: od,
        } => (
            Stage::Settle,
            p,
            format!("settle:{}:overdue={od}:{d}", a.minor_units),
        ),
        ScanAlert::LookupFailed {
            pending: p,
            detail: d,
        } => (Stage::Settle, p, format!("lookup:{d}")),
        ScanAlert::ReleaseFailed {
            pending: p,
            detail: d,
        } => (Stage::Release, p, format!("release:{d}")),
    };
    report.fault(&Fault {
        stage,
        request: Some(p.request.clone()),
        account: Some(p.account.clone()),
        attempts: 1,
        detail,
    });
}
#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::sync::{Arc, Mutex, PoisonError};
    use std::time::Duration;

    use billing::model::{HoldId, PendingHold};
    use billing_postgres::{ScanAlert, ScanReport, EXPIRE_AGE_MILLIS};
    use kernel::model::{AccountId, Currency, KeyId, Money, RequestId, UnixMillis};
    use relay_gateway::{
        ChannelFailed, Fault, MeterFailed, Report, Shortfall, UsageUnreadableRatio,
    };
    use runtime::events::{HoldExpiredReleased, SettlementCapped, Stage, UsageUnreadable};
    use tokio::sync::oneshot;

    use super::{
        ddl_lock_key, dispatch_alert, is_overdue_24h, lease_ok, record_outcome, renew_timings,
        schema_lock_key, short_hex, take_pools, ActiveHolds, HoldOutcome, InstanceLock,
    };
    #[derive(Default)]
    struct Sink(Mutex<Vec<HoldExpiredReleased>>, Mutex<Vec<Fault>>);
    impl Report for Sink {
        fn usage_unreadable(&self, _: &UsageUnreadable) {}
        fn usage_unreadable_ratio(&self, _: &UsageUnreadableRatio) {}
        fn settlement_capped(&self, _: &SettlementCapped, _: Shortfall) {}
        fn meter_failed(&self, _: &MeterFailed) {}
        fn channel_failed(&self, _: &ChannelFailed) {}
        fn fault(&self, e: &Fault) {
            let mut out = self.1.lock().unwrap_or_else(PoisonError::into_inner);
            out.push(e.clone());
        }
        fn hold_expired_released(&self, e: &HoldExpiredReleased) {
            let mut out = self.0.lock().unwrap_or_else(PoisonError::into_inner);
            out.push(e.clone());
        }
    }
    #[tokio::test]
    async fn dropping_instance_lock_invalidates_alive_and_helpers_hold() {
        let alive = Arc::new(AtomicBool::new(true));
        let (stop_tx, mut stop_rx) = oneshot::channel();
        let Ok(pool) = sqlx::PgPool::connect_lazy("postgres://127.0.0.1/u") else {
            panic!("lazy pool");
        };
        let pools = Arc::new(Mutex::new(vec![pool.clone()]));
        assert!(take_pools(&pools).len() == 1 && take_pools(&pools).is_empty());
        assert_ne!(ddl_lock_key(7), 7);
        assert!(lease_ok(true, true) && !lease_ok(true, false) && !lease_ok(false, true));
        let lock = InstanceLock {
            pool,
            database_url: String::new(),
            holder: String::new(),
            app_name: String::new(),
            xact_key: 0,
            alive: Arc::clone(&alive),
            wallet_pools: pools,
            stop_tx: Some(stop_tx),
            renew_task: None,
        };
        drop(lock);
        assert!(!alive.load(Ordering::Acquire) && stop_rx.try_recv().is_ok());
        let (p_ms, o_ms) = renew_timings(Duration::from_millis(600));
        assert_eq!((p_ms.as_millis(), o_ms.as_millis()), (200, 120));
        assert_eq!(renew_timings(Duration::from_secs(60)).1.as_secs(), 5);
        assert_ne!(schema_lock_key("s1"), schema_lock_key("s2"));
        assert!(short_hex("a").len() == 16 && short_hex("a") != short_hex("b"));
    }
    #[test]
    fn active_holds_refcount_and_dispatch_alert_cover_all_variants() {
        let active = ActiveHolds::default();
        let (acct, req) = (AccountId("a".into()), RequestId("r".into()));
        assert!(!active.contains(&acct, &req));
        active.insert(acct.clone(), req.clone());
        active.insert(acct.clone(), req.clone());
        active.remove(&acct, &req);
        assert!(active.contains(&acct, &req));
        active.remove(&acct, &req);
        assert!(!active.contains(&acct, &req));
        active.remove(&acct, &req);
        let usd = |minor_units| Money {
            currency: Currency::Usd,
            minor_units,
        };
        let p = PendingHold {
            hold: HoldId("h-1".into()),
            account: acct,
            request: req,
            key: KeyId("k-1".into()),
            amount: usd(10),
            created_at: UnixMillis(1),
        };
        assert!(!is_overdue_24h(EXPIRE_AGE_MILLIS) && is_overdue_24h(EXPIRE_AGE_MILLIS + 1));
        let (mut rep, sink) = (ScanReport::default(), Sink::default());
        let (lk, o) = (
            ScanAlert::LookupFailed {
                pending: p.clone(),
                detail: String::from("boom"),
            },
            |r: &mut ScanReport, x| record_outcome(r, x).is_some(),
        );
        assert!(!o(&mut rep, HoldOutcome::Settled) && !o(&mut rep, HoldOutcome::ZeroUsage));
        assert!(!o(&mut rep, HoldOutcome::AlreadyFinalized));
        assert!(!o(&mut rep, HoldOutcome::KeptPending(None)));
        let a1 = record_outcome(&mut rep, HoldOutcome::KeptPending(Some(lk.clone())));
        let a2 = record_outcome(&mut rep, HoldOutcome::Expired(p.clone(), UnixMillis(99)));
        assert!(a1.is_some() && a2.is_some());
        let c1 = (rep.settled, rep.released_zero_usage, rep.already_finalized);
        let c2 = (rep.kept_pending, rep.released_expired, rep.alerts.len());
        assert_eq!((c1, c2), ((1, 1, 1), (2, 1, 2)));
        for alert in [
            a2.expect("expired"),
            lk,
            ScanAlert::SettleOverdraftExceeded {
                pending: p.clone(),
                amount: usd(50),
                overdue_24h: true,
            },
            ScanAlert::SettleFailed {
                pending: p.clone(),
                amount: usd(60),
                detail: String::from("db"),
                overdue_24h: false,
            },
            ScanAlert::ReleaseFailed {
                pending: p,
                detail: String::from("err"),
            },
        ] {
            dispatch_alert(&alert, &sink);
        }
        let exp = sink.0.lock().unwrap_or_else(PoisonError::into_inner);
        let e0 = (exp.len(), exp[0].hold.0.as_str(), exp[0].released_at);
        assert_eq!(e0, (1, "h-1", UnixMillis(99)));
        let fl = sink.1.lock().unwrap_or_else(PoisonError::into_inner);
        let got: Vec<(Stage, &str)> = fl.iter().map(|f| (f.stage, f.detail.as_str())).collect();
        let want = vec![
            (Stage::Settle, "lookup:boom"),
            (Stage::Settle, "overdraft:50:overdue=true"),
            (Stage::Settle, "settle:60:overdue=false:db"),
            (Stage::Release, "release:err"),
        ];
        assert_eq!(got, want);
    }
}
