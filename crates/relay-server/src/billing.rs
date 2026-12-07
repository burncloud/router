//! 计费装配：连接 Postgres、执行 billing 的迁移，把 `PostgresWallet` 交给网关服务做冻结、结算、释放和开户入账。

use std::collections::HashMap;
use std::fmt::Write as _;
use std::future::Future;
use std::pin::pin;
use std::str::FromStr as _;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, PoisonError};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use billing::errors::{BillingRejection, WalletError};
use billing::model::PendingHold;
use billing::ports::Wallet;
use billing_postgres::{
    PostgresError, PostgresWallet, ReleaseIfUnreadable, ScanAlert, ScanReport, EXPIRE_AGE_MILLIS,
    SETTLE_AGE_MILLIS,
};
use kernel::model::{AccountId, RequestId, UnixMillis};
use kernel::ports::Clock;
use runtime::events::{Fault, HoldExpiredReleased, Stage};
use runtime::ports::Report;
use sha2::{Digest as _, Sha256};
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
const ACQUIRE_LEASE_SQL: &str = "INSERT INTO relay_instance_lease (id, holder, app_name, expires_at) VALUES (1, $1, $2, clock_timestamp() + make_interval(secs => $3)) ON CONFLICT (id) DO UPDATE SET holder = EXCLUDED.holder, app_name = EXCLUDED.app_name, expires_at = EXCLUDED.expires_at WHERE relay_instance_lease.expires_at <= clock_timestamp() RETURNING holder";
const CHECK_LEASE_SQL: &str = "SELECT EXISTS(SELECT 1 FROM relay_instance_lease WHERE id = 1 AND holder = $1 AND expires_at > clock_timestamp())";
const LOCK_LEASE_SQL: &str = "SELECT 1 FROM relay_instance_lease WHERE id = 1 AND holder = $1 AND expires_at > clock_timestamp() FOR UPDATE";
const FENCE_BACKENDS_SQL: &str = "SELECT pg_terminate_backend(pid, $3) FROM pg_stat_activity WHERE datname = current_database() AND pid <> pg_backend_pid() AND left(application_name, 26) = $1 AND application_name <> $2";
const STILL_ALIVE_SQL: &str = "SELECT EXISTS(SELECT 1 FROM pg_stat_activity WHERE datname = current_database() AND pid <> pg_backend_pid() AND left(application_name, 26) = $1 AND application_name <> $2)";
const FENCE_OWN_SQL: &str = "SELECT pg_terminate_backend(pid, $2) FROM pg_stat_activity WHERE datname = current_database() AND pid <> pg_backend_pid() AND application_name = $1";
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
const MIN_LEASE_TTL: Duration = Duration::from_millis(300);
static HOLDER_SEQ: AtomicU64 = AtomicU64::new(0);

fn lease_timings(ttl: Duration) -> (Duration, Duration, Duration) {
    let ttl = ttl.max(MIN_LEASE_TTL);
    let op_timeout = (ttl / 5).min(Duration::from_secs(5));
    let period = ttl / 3;
    (ttl, op_timeout, period)
}

fn stmt_timeout_ms(limit: Duration) -> String {
    (limit / 2)
        .max(Duration::from_millis(25))
        .as_millis()
        .to_string()
}

fn retry_pause(limit: Duration) -> Duration {
    (limit / 2).max(Duration::from_millis(20))
}

fn fence_term_ms(op_timeout: Duration) -> i64 {
    i64::try_from((op_timeout / 4).max(Duration::from_millis(10)).as_millis()).unwrap_or(1_250)
}

fn lease_commit_ok(
    rows_affected: u64,
    now: Instant,
    next_deadline: Instant,
    guard_valid: bool,
) -> bool {
    rows_affected == 1 && now < next_deadline && guard_valid
}

fn schema_lock_key(schema: &str) -> i64 {
    let mut bytes = [0_u8; 8];
    bytes.copy_from_slice(&Sha256::digest(schema.as_bytes())[..8]);
    i64::from_be_bytes(bytes)
}

fn short_hex(input: &str) -> String {
    let mut out = String::with_capacity(16);
    for byte in &Sha256::digest(input.as_bytes())[..8] {
        let _ = write!(out, "{byte:02x}");
    }
    out
}

struct LeaseState {
    valid: AtomicBool,
    deadline: Mutex<Instant>,
}

/// 进程内单实例租约有效性与单调截止时间句柄，可在写库前以 O(1) 判定是否仍持有有效租约。
#[derive(Clone)]
pub struct LeaseGuard(Arc<LeaseState>);

impl std::fmt::Debug for LeaseGuard {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("LeaseGuard(..)")
    }
}

impl LeaseGuard {
    fn new(deadline: Instant) -> Self {
        Self(Arc::new(LeaseState {
            valid: AtomicBool::new(true),
            deadline: Mutex::new(deadline),
        }))
    }

    /// 租约尚未被围栏标记失效且当前单调时钟早于本地截止时间时返回 `true`。
    #[must_use]
    pub fn is_valid(&self) -> bool {
        self.is_valid_at(Instant::now())
    }

    fn is_valid_at(&self, now: Instant) -> bool {
        if !self.0.valid.load(Ordering::SeqCst) {
            return false;
        }
        let guard = self
            .0
            .deadline
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        now < *guard
    }

    fn extend(&self, deadline: Instant) {
        let mut guard = self
            .0
            .deadline
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        *guard = deadline;
    }

    fn invalidate(&self) {
        self.0.valid.store(false, Ordering::SeqCst);
    }
}

/// 受数据库级单实例租约与提交时延迟约束触发器保护的 Postgres 钱包句柄。
pub struct FencedWallet<C = SystemClock>(Arc<PostgresWallet<C>>);
impl<C> Clone for FencedWallet<C> {
    fn clone(&self) -> Self {
        Self(Arc::clone(&self.0))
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
        Arc::clone(&self.0)
    }
}

/// Postgres 有界租约单实例锁：接管时更新 `relay_instance_lease` 并终止旧实例会话，同时在账本表安装提交时延迟约束触发器并配合 `connect_wallet` 校验，阻止失锁或已释放实例继续提交写入。
#[derive(Debug)]
pub struct InstanceLock {
    pool: sqlx::PgPool,
    holder: String,
    app_name: String,
    xact_key: i64,
    ttl: Duration,
    op_timeout: Duration,
    guard: LeaseGuard,
}

async fn timed<T, F: Future<Output = Result<T, sqlx::Error>>>(
    limit: Duration,
    fut: F,
) -> Result<T, BillingError> {
    tokio::time::timeout(limit, fut)
        .await
        .map_err(|_| BillingError::Connect(sqlx::Error::PoolTimedOut))?
        .map_err(BillingError::Connect)
}

async fn locked_tx<'a>(
    pool: &'a sqlx::PgPool,
    key: i64,
    stmt_ms: &str,
) -> Result<sqlx::Transaction<'a, sqlx::Postgres>, sqlx::Error> {
    let mut tx = pool.begin().await?;
    sqlx::query("SET TRANSACTION ISOLATION LEVEL READ COMMITTED")
        .execute(&mut *tx)
        .await?;
    sqlx::query("SELECT set_config('statement_timeout', $1, true)")
        .bind(stmt_ms)
        .execute(&mut *tx)
        .await?;
    sqlx::query("SELECT pg_advisory_xact_lock($1)")
        .bind(key)
        .execute(&mut *tx)
        .await?;
    Ok(tx)
}

async fn cleanup_lease_once(
    pool: &sqlx::PgPool,
    xact_key: i64,
    holder: &str,
    app_name: &str,
    limit: Duration,
) -> bool {
    let deadline = tokio::time::Instant::now() + limit;
    let (stmt_ms, term_ms) = (stmt_timeout_ms(limit), fence_term_ms(limit));
    let res = tokio::time::timeout_at(deadline, async {
        let mut tx = locked_tx(pool, xact_key, &stmt_ms).await?;
        let _: Vec<bool> = sqlx::query_scalar(FENCE_OWN_SQL)
            .bind(app_name)
            .bind(term_ms)
            .fetch_all(&mut *tx)
            .await?;
        sqlx::query(RELEASE_LEASE_SQL)
            .bind(holder)
            .execute(&mut *tx)
            .await?;
        tx.commit().await
    })
    .await;
    matches!(res, Ok(Ok(())))
}

async fn cleanup_lease(
    pool: sqlx::PgPool,
    xact_key: i64,
    holder: String,
    app_name: String,
    limit: Duration,
    retry_budget: Duration,
) {
    let until = tokio::time::Instant::now() + limit.saturating_add(retry_budget);
    let pause = retry_pause(limit);
    loop {
        let rem = until.saturating_duration_since(tokio::time::Instant::now());
        if rem.is_zero()
            || cleanup_lease_once(&pool, xact_key, &holder, &app_name, rem.min(limit)).await
        {
            break;
        }
        let rem = until.saturating_duration_since(tokio::time::Instant::now());
        if rem.is_zero() {
            break;
        }
        tokio::time::sleep(pause.min(rem)).await;
    }
    let _ = tokio::time::timeout_at(until, pool.close()).await;
}

async fn acquire_lease_row(
    pool: &sqlx::PgPool,
    xact_key: i64,
    holder: &str,
    app_name: &str,
    ttl: Duration,
    op_timeout: Duration,
) -> Result<bool, BillingError> {
    let stmt_ms = stmt_timeout_ms(op_timeout);
    let mut tx = timed(op_timeout, locked_tx(pool, xact_key, &stmt_ms)).await?;
    timed(op_timeout, sqlx::query(CREATE_LEASE_SQL).execute(&mut *tx)).await?;
    let row: Option<String> = timed(
        op_timeout,
        sqlx::query_scalar(ACQUIRE_LEASE_SQL)
            .bind(holder)
            .bind(app_name)
            .bind(ttl.as_secs_f64())
            .fetch_optional(&mut *tx),
    )
    .await?;
    if row.as_deref() != Some(holder) {
        let _ = timed(op_timeout, tx.rollback()).await;
        return Ok(false);
    }
    timed(op_timeout, tx.commit()).await?;
    Ok(true)
}

async fn fence_and_confirm(
    pool: &sqlx::PgPool,
    ids: (&str, &str, &str),
    ttl: Duration,
    op_timeout: Duration,
) -> Result<Option<Instant>, BillingError> {
    let (holder, prefix, app_name) = ids;
    let stmt_ms = stmt_timeout_ms(op_timeout);
    let mut tx = timed(op_timeout, pool.begin()).await?;
    let _: Option<String> = timed(
        op_timeout,
        sqlx::query_scalar("SELECT set_config('statement_timeout', $1, true)")
            .bind(&stmt_ms)
            .fetch_one(&mut *tx),
    )
    .await?;
    let locked: Option<i32> = timed(
        op_timeout,
        sqlx::query_scalar(LOCK_LEASE_SQL)
            .bind(holder)
            .fetch_optional(&mut *tx),
    )
    .await?;
    if locked.is_none() {
        let _ = timed(op_timeout, tx.rollback()).await;
        return Ok(None);
    }
    let term_ms = fence_term_ms(op_timeout);
    let term_res: Result<Vec<bool>, BillingError> = timed(
        op_timeout,
        sqlx::query_scalar(FENCE_BACKENDS_SQL)
            .bind(prefix)
            .bind(app_name)
            .bind(term_ms)
            .fetch_all(&mut *tx),
    )
    .await;
    if let Err(err) = term_res {
        let _ = timed(op_timeout, tx.rollback()).await;
        return Err(err);
    }
    timed(
        op_timeout,
        sqlx::query("SELECT pg_stat_clear_snapshot()").execute(&mut *tx),
    )
    .await?;
    let still_alive: bool = timed(
        op_timeout,
        sqlx::query_scalar(STILL_ALIVE_SQL)
            .bind(prefix)
            .bind(app_name)
            .fetch_one(&mut *tx),
    )
    .await?;
    if still_alive {
        let _ = timed(op_timeout, tx.rollback()).await;
        return Err(BillingError::Connect(sqlx::Error::PoolTimedOut));
    }
    let next_deadline = Instant::now() + ttl.saturating_sub(op_timeout);
    let done = timed(
        op_timeout,
        sqlx::query(RENEW_LEASE_SQL)
            .bind(holder)
            .bind(ttl.as_secs_f64())
            .execute(&mut *tx),
    )
    .await?;
    if !lease_commit_ok(done.rows_affected(), Instant::now(), next_deadline, true) {
        let _ = timed(op_timeout, tx.rollback()).await;
        return Ok(None);
    }
    timed(op_timeout, tx.commit()).await?;
    Ok(Some(next_deadline))
}

impl InstanceLock {
    /// 生产环境默认单实例租约时长（30 秒）。
    pub const DEFAULT_TTL: Duration = Duration::from_secs(30);

    /// 按指定租约时长尝试获取单实例租约并持租约行锁等待旧实例数据库会话全部终止；若已有存活实例持锁则返回 `Ok(None)`。
    ///
    /// # Errors
    ///
    /// 连接数据库、建表、执行租约语句或等待旧实例会话退出失败/超时时返回 [`BillingError::Connect`]。
    pub async fn try_acquire(
        database_url: &str,
        ttl: Duration,
    ) -> Result<Option<Self>, BillingError> {
        let (ttl, op_timeout, _) = lease_timings(ttl);
        let pool = timed(op_timeout, sqlx::PgPool::connect(database_url)).await?;
        let schema: String = timed(
            op_timeout,
            sqlx::query_scalar("SELECT current_schema()").fetch_one(&pool),
        )
        .await?;
        let nanos = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map_or(0, |d| d.as_nanos());
        let seq = HOLDER_SEQ.fetch_add(1, Ordering::Relaxed);
        let holder = short_hex(&format!("{}-{nanos}-{seq}", std::process::id()));
        let xact_key = schema_lock_key(&schema);
        let prefix = format!("bc-relay:{}:", short_hex(&schema));
        let app_name = format!("{prefix}{holder}");
        match acquire_lease_row(&pool, xact_key, &holder, &app_name, ttl, op_timeout).await {
            Ok(true) => {}
            Ok(false) => {
                let _ = tokio::time::timeout(op_timeout, pool.close()).await;
                return Ok(None);
            }
            Err(err) => {
                cleanup_lease(pool, xact_key, holder, app_name, op_timeout, ttl).await;
                return Err(err);
            }
        }
        let ids = (holder.as_str(), prefix.as_str(), app_name.as_str());
        match fence_and_confirm(&pool, ids, ttl, op_timeout).await {
            Ok(Some(deadline)) => Ok(Some(Self {
                pool,
                holder,
                app_name,
                xact_key,
                ttl,
                op_timeout,
                guard: LeaseGuard::new(deadline),
            })),
            Ok(None) => {
                cleanup_lease(pool, xact_key, holder, app_name, op_timeout, ttl).await;
                Ok(None)
            }
            Err(err) => {
                cleanup_lease(pool, xact_key, holder, app_name, op_timeout, ttl).await;
                Err(err)
            }
        }
    }

    /// 构造带本实例定长 `application_name` 的 Postgres 连接配置。
    ///
    /// # Errors
    ///
    /// 连接字符串无法解析时返回 [`BillingError::Connect`]。
    pub fn connect_options(
        &self,
        database_url: &str,
    ) -> Result<sqlx::postgres::PgConnectOptions, BillingError> {
        sqlx::postgres::PgConnectOptions::from_str(database_url)
            .map(|opts| opts.application_name(&self.app_name))
            .map_err(BillingError::Connect)
    }

    /// 构造受本实例租约与数据库提交时延迟约束触发器保护的 [`FencedWallet`]。
    ///
    /// # Errors
    ///
    /// 连接字符串无效、建连校验失败、迁移失败或安装触发器失败时返回 [`BillingError`]。
    pub async fn connect_wallet(
        &self,
        database_url: &str,
    ) -> Result<FencedWallet<SystemClock>, BillingError> {
        self.connect_wallet_with_clock(database_url, SystemClock)
            .await
    }

    /// 使用指定时钟构造受本实例租约与数据库提交时延迟约束触发器保护的 [`FencedWallet`]。
    ///
    /// # Errors
    ///
    /// 连接字符串无效、建连校验失败、迁移失败或安装触发器失败时返回 [`BillingError`]。
    pub async fn connect_wallet_with_clock<C: Clock>(
        &self,
        database_url: &str,
        clock: C,
    ) -> Result<FencedWallet<C>, BillingError> {
        let opts = self.connect_options(database_url)?;
        let holder = self.holder.clone();
        let guard_acq = self.guard.clone();
        let guard_conn = self.guard.clone();
        let acquire_limit = self.op_timeout.max(Duration::from_millis(500));
        let pool = sqlx::postgres::PgPoolOptions::new()
            .acquire_timeout(acquire_limit)
            .before_acquire(move |_conn, _meta| {
                let guard = guard_acq.clone();
                Box::pin(async move {
                    if guard.is_valid() {
                        Ok(true)
                    } else {
                        Err(sqlx::Error::Protocol(String::from("instance lease lost")))
                    }
                })
            })
            .after_connect(move |conn, _meta| {
                let holder = holder.clone();
                let guard = guard_conn.clone();
                Box::pin(async move {
                    if !guard.is_valid() {
                        return Err(sqlx::Error::Protocol(String::from("instance lease lost")));
                    }
                    let held: bool = sqlx::query_scalar(CHECK_LEASE_SQL)
                        .bind(&holder)
                        .fetch_one(conn)
                        .await?;
                    if held && guard.is_valid() {
                        Ok(())
                    } else {
                        Err(sqlx::Error::Protocol(String::from(
                            "instance lease not held",
                        )))
                    }
                })
            })
            .connect_with(opts)
            .await
            .map_err(BillingError::Connect)?;
        PostgresWallet::<C>::migrate(&pool)
            .await
            .map_err(BillingError::Migrate)?;
        let stmt_ms = stmt_timeout_ms(self.op_timeout);
        let mut tx = timed(
            self.op_timeout,
            locked_tx(&self.pool, self.xact_key, &stmt_ms),
        )
        .await?;
        for ddl in FENCE_DDL {
            timed(self.op_timeout, sqlx::query(ddl).execute(&mut *tx)).await?;
        }
        timed(self.op_timeout, tx.commit()).await?;
        Ok(FencedWallet(Arc::new(PostgresWallet::new(pool, clock))))
    }

    /// 返回共享的本地租约有效性围栏句柄。
    #[must_use]
    pub fn guard(&self) -> LeaseGuard {
        self.guard.clone()
    }

    /// 在显式事务内按服务端 `statement_timeout` 续约一次（受 `op_timeout` 限制）；仅在更新成功、未超时且本地围栏仍有效时提交。
    pub async fn renew(&self) -> bool {
        let next_deadline = Instant::now() + self.ttl.saturating_sub(self.op_timeout);
        let stmt_ms = stmt_timeout_ms(self.op_timeout);
        let res = tokio::time::timeout(self.op_timeout, async {
            let mut tx = locked_tx(&self.pool, self.xact_key, &stmt_ms).await?;
            let done = sqlx::query(RENEW_LEASE_SQL)
                .bind(&self.holder)
                .bind(self.ttl.as_secs_f64())
                .execute(&mut *tx)
                .await?;
            if !lease_commit_ok(
                done.rows_affected(),
                Instant::now(),
                next_deadline,
                self.guard.is_valid(),
            ) {
                let _ = tx.rollback().await;
                return Ok::<bool, sqlx::Error>(false);
            }
            tx.commit().await?;
            Ok(true)
        })
        .await;
        if matches!(res, Ok(Ok(true))) {
            self.guard.extend(next_deadline);
            true
        } else {
            false
        }
    }

    /// 周期续约并在续约失败或超时时提前触发本地围栏与丢锁通知；收到 `stop` 可立即中断正在等待的续约，并在有界预算内终止本实例会话并串行清理租约。
    #[must_use]
    pub fn watch(
        self,
        mut stop: tokio::sync::oneshot::Receiver<()>,
    ) -> (tokio::sync::oneshot::Receiver<()>, JoinHandle<()>) {
        let (lost_tx, lost_rx) = tokio::sync::oneshot::channel();
        let (_, _, period) = lease_timings(self.ttl);
        let handle = tokio::spawn(async move {
            let mut retry_budget = Duration::ZERO;
            loop {
                let renewed = tokio::select! {
                    biased;
                    _ = &mut stop => break,
                    () = tokio::time::sleep(period) => tokio::select! {
                        biased;
                        _ = &mut stop => {
                            retry_budget = self.op_timeout;
                            break;
                        }
                        ok = self.renew() => ok,
                    },
                };
                if !renewed {
                    self.guard.invalidate();
                    let _ = lost_tx.send(());
                    retry_budget = self.ttl;
                    break;
                }
            }
            self.guard.invalidate();
            cleanup_lease(
                self.pool,
                self.xact_key,
                self.holder,
                self.app_name,
                self.op_timeout,
                retry_budget,
            )
            .await;
        });
        (lost_rx, handle)
    }

    /// 置本地围栏失效并在单一总截止时间（`op_timeout`）内终止本实例全部钱包会话、删除租约行与关闭连接池。
    pub async fn release(self) {
        self.guard.invalidate();
        cleanup_lease(
            self.pool,
            self.xact_key,
            self.holder,
            self.app_name,
            self.op_timeout,
            Duration::ZERO,
        )
        .await;
    }
}

/// 在单实例租约围栏下执行一轮挂起冻结扫描（跳过 `active` 中处理中的请求）并将告警分发到 [`Report`]。
///
/// # Errors
///
/// 无法列出未结束冻结时返回 [`PostgresError`]。
pub async fn scan_holds_once<C: Clock + Send + Sync, R: Report>(
    fenced: &FencedWallet<C>,
    active: &ActiveHolds,
    now: UnixMillis,
    report: &R,
) -> Result<ScanReport, PostgresError> {
    let wallet = &*fenced.0;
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
        let outcome = evaluate_inactive_hold(wallet, now, pending).await;
        record_outcome(&mut out, outcome);
    }
    for alert in &out.alerts {
        dispatch_alert(alert, report);
    }
    Ok(out)
}

enum HoldOutcome {
    Settled,
    Expired(PendingHold, UnixMillis),
    KeptPending(Option<ScanAlert>),
    AlreadyFinalized,
}

const fn is_overdue_24h(age: u64) -> bool {
    age > EXPIRE_AGE_MILLIS
}

fn record_outcome(out: &mut ScanReport, outcome: HoldOutcome) {
    match outcome {
        HoldOutcome::Settled => out.settled += 1,
        HoldOutcome::Expired(pending, released_at) => {
            out.released_expired += 1;
            out.alerts.push(ScanAlert::ExpiredReleased {
                pending,
                released_at,
            });
        }
        HoldOutcome::KeptPending(alert) => {
            out.kept_pending += 1;
            if let Some(alert) = alert {
                out.alerts.push(alert);
            }
        }
        HoldOutcome::AlreadyFinalized => out.already_finalized += 1,
    }
}

async fn evaluate_inactive_hold<C: Clock + Send + Sync>(
    w: &PostgresWallet<C>,
    now: UnixMillis,
    p: PendingHold,
) -> HoldOutcome {
    let overdue = is_overdue_24h(now.0.saturating_sub(p.created_at.0));
    let ctx = match w.hold_settlement_context(&p.account, &p.request).await {
        Ok(ctx) => ctx,
        Err(e) => {
            let alert = ScanAlert::LookupFailed {
                pending: p,
                detail: format!("{e:?}"),
            };
            return HoldOutcome::KeptPending(Some(alert));
        }
    };
    if let Some((amt, basis)) = ctx.and_then(|c| c.resolved_amount.map(|a| (a, c.basis))) {
        return match w.settle(&p.account, &p.request, &p.hold, amt, &basis).await {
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
            Err(e) => HoldOutcome::KeptPending(Some(ScanAlert::SettleFailed {
                pending: p,
                amount: amt,
                detail: format!("{e:?}"),
                overdue_24h: overdue,
            })),
        };
    }
    if !overdue {
        return HoldOutcome::KeptPending(None);
    }
    match w
        .release_if_unreadable(&p.account, &p.request, &p.hold)
        .await
    {
        Ok(ReleaseIfUnreadable::Released) => HoldOutcome::Expired(p, now),
        Ok(ReleaseIfUnreadable::AlreadyResolved) => HoldOutcome::KeptPending(None),
        Ok(ReleaseIfUnreadable::AlreadyFinalized) => HoldOutcome::AlreadyFinalized,
        Err(e) => HoldOutcome::KeptPending(Some(ScanAlert::ReleaseFailed {
            pending: p,
            detail: format!("{e:?}"),
        })),
    }
}

/// 在单实例租约围栏下按固定周期（默认 `DEFAULT_SCAN_INTERVAL` = 10 分钟）驱动挂起冻结扫描，收到关闭信号后优先退出。
#[must_use]
pub fn spawn_hold_scanner<C, R, F>(
    wallet: FencedWallet<C>,
    active: ActiveHolds,
    clock: C,
    report: R,
    interval: Duration,
    shutdown: F,
) -> JoinHandle<()>
where
    C: Clock + Send + Sync + 'static,
    R: Report + Send + Sync + 'static,
    F: Future<Output = ()> + Send + 'static,
{
    let period = interval.max(Duration::from_millis(1));
    tokio::spawn(async move {
        let mut tick = tokio::time::interval(period);
        tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        let mut stop = pin!(shutdown);
        loop {
            tokio::select! {
                biased;
                () = &mut stop => break,
                _ = tick.tick() => {
                    let now = clock.now();
                    let scan = scan_holds_once(&wallet, &active, now, &report);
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
            pending,
            released_at,
        } => {
            report.hold_expired_released(&HoldExpiredReleased {
                request: pending.request.clone(),
                account: pending.account.clone(),
                key: pending.key.clone(),
                hold: pending.hold.clone(),
                held: pending.amount,
                created_at: pending.created_at,
                released_at: *released_at,
            });
            return;
        }
        ScanAlert::SettleOverdraftExceeded {
            pending,
            amount,
            overdue_24h,
        } => (
            Stage::Settle,
            pending,
            format!("overdraft:{}:overdue={overdue_24h}", amount.minor_units),
        ),
        ScanAlert::SettleFailed {
            pending,
            amount,
            detail,
            overdue_24h,
        } => (
            Stage::Settle,
            pending,
            format!(
                "settle:{}:overdue={overdue_24h}:{detail}",
                amount.minor_units
            ),
        ),
        ScanAlert::LookupFailed { pending, detail } => {
            (Stage::Settle, pending, format!("lookup:{detail}"))
        }
        ScanAlert::ReleaseFailed { pending, detail } => {
            (Stage::Release, pending, format!("release:{detail}"))
        }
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
    use std::sync::{Mutex, PoisonError};
    use std::time::{Duration, Instant};

    use billing::model::{HoldId, PendingHold};
    use billing_postgres::{ScanAlert, ScanReport, EXPIRE_AGE_MILLIS};
    use kernel::model::{AccountId, Currency, KeyId, Money, RequestId, UnixMillis};
    use relay_gateway::{
        ChannelFailed, Fault, MeterFailed, Report, Shortfall, UsageUnreadableRatio,
    };
    use runtime::events::{HoldExpiredReleased, SettlementCapped, Stage, UsageUnreadable};

    use super::{
        cleanup_lease, dispatch_alert, fence_term_ms, is_overdue_24h, lease_commit_ok,
        lease_timings, record_outcome, retry_pause, schema_lock_key, short_hex, stmt_timeout_ms,
        ActiveHolds, HoldOutcome, LeaseGuard, ACQUIRE_LEASE_SQL, CREATE_LEASE_SQL,
    };

    #[derive(Default)]
    struct Sink(Mutex<Vec<HoldExpiredReleased>>, Mutex<Vec<Fault>>);

    fn push<T>(dst: &Mutex<Vec<T>>, val: T) {
        dst.lock().unwrap_or_else(PoisonError::into_inner).push(val);
    }

    impl Report for Sink {
        fn usage_unreadable(&self, _: &UsageUnreadable) {}
        fn usage_unreadable_ratio(&self, _: &UsageUnreadableRatio) {}
        fn settlement_capped(&self, _: &SettlementCapped, _: Shortfall) {}
        fn meter_failed(&self, _: &MeterFailed) {}
        fn channel_failed(&self, _: &ChannelFailed) {}
        fn fault(&self, e: &Fault) {
            push(&self.1, e.clone());
        }
        fn hold_expired_released(&self, e: &HoldExpiredReleased) {
            push(&self.0, e.clone());
        }
    }

    #[test]
    fn active_holds_refcount_and_dispatch_alert_cover_all_variants() {
        assert_ne!(schema_lock_key("s1"), schema_lock_key("s2"));
        assert_eq!(short_hex("a").len(), 16);
        assert_ne!(short_hex("a"), short_hex("b"));
        let active = ActiveHolds::default();
        let (acct, req) = (AccountId("a".into()), RequestId("r".into()));
        assert!(!active.contains(&acct, &req));
        active.insert(acct.clone(), req.clone());
        active.insert(acct.clone(), req.clone());
        assert!(active.contains(&acct, &req));
        active.remove(&acct, &req);
        assert!(active.contains(&acct, &req));
        active.remove(&acct, &req);
        assert!(!active.contains(&acct, &req));
        active.remove(&acct, &req);
        assert!(!active.contains(&acct, &req));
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
        assert!(!is_overdue_24h(EXPIRE_AGE_MILLIS));
        assert!(is_overdue_24h(EXPIRE_AGE_MILLIS + 1));
        let mut rep = ScanReport::default();
        let lk = ScanAlert::LookupFailed {
            pending: p.clone(),
            detail: String::from("boom"),
        };
        record_outcome(&mut rep, HoldOutcome::Settled);
        record_outcome(&mut rep, HoldOutcome::AlreadyFinalized);
        record_outcome(&mut rep, HoldOutcome::KeptPending(None));
        record_outcome(&mut rep, HoldOutcome::KeptPending(Some(lk.clone())));
        record_outcome(&mut rep, HoldOutcome::Expired(p.clone(), UnixMillis(99)));
        assert_eq!((rep.settled, rep.already_finalized), (1, 1));
        assert_eq!(
            (rep.kept_pending, rep.released_expired, rep.alerts.len()),
            (2, 1, 2)
        );
        let sink = Sink::default();
        let alerts = [
            ScanAlert::ExpiredReleased {
                pending: p.clone(),
                released_at: UnixMillis(99),
            },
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
        ];
        for alert in &alerts {
            dispatch_alert(alert, &sink);
        }
        let exp = sink.0.lock().unwrap_or_else(PoisonError::into_inner);
        let e0 = &exp[0];
        assert_eq!(
            (exp.len(), e0.hold.0.as_str(), e0.released_at),
            (1, "h-1", UnixMillis(99))
        );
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

    #[tokio::test]
    async fn cleanup_lease_retries_after_delayed_acquire_commit() {
        let Some(url) = std::env::var("DATABASE_URL").ok().filter(|u| !u.is_empty()) else {
            assert!(std::env::var_os("CI").is_none(), "DATABASE_URL required");
            return;
        };
        let schema = format!("ilc_{}", std::process::id());
        let adm = sqlx::PgPool::connect(&url).await.unwrap();
        let create = sqlx::AssertSqlSafe(format!("CREATE SCHEMA {schema}"));
        sqlx::query(create).execute(&adm).await.unwrap();
        let sep = if url.contains('?') { '&' } else { '?' };
        let scoped = format!("{url}{sep}options=-c%20search_path%3D{schema}");
        let pool = sqlx::PgPool::connect(&scoped).await.unwrap();
        sqlx::query(CREATE_LEASE_SQL).execute(&pool).await.unwrap();
        let xact_key = schema_lock_key(&schema);
        let holder = String::from("delayed-holder");
        let app = format!("bc-relay:{}:{holder}", short_hex(&schema));
        let rr_pool = sqlx::postgres::PgPoolOptions::new()
            .after_connect(|conn, _| {
                Box::pin(async move {
                    sqlx::query(
                        "SET SESSION CHARACTERISTICS AS TRANSACTION ISOLATION LEVEL REPEATABLE READ",
                    )
                    .execute(conn)
                    .await?;
                    Ok(())
                })
            })
            .connect(&scoped)
            .await
            .unwrap();
        let mut tx1 = pool.begin().await.unwrap();
        let q_lock = "SELECT pg_advisory_xact_lock($1)";
        let _ = sqlx::query(q_lock).bind(xact_key).execute(&mut *tx1).await;
        sqlx::query(ACQUIRE_LEASE_SQL)
            .bind(&holder)
            .bind(&app)
            .bind(30.0_f64)
            .execute(&mut *tx1)
            .await
            .unwrap();
        let commit1 = tokio::spawn(async move {
            tokio::time::sleep(Duration::from_millis(30)).await;
            tx1.commit().await.unwrap();
        });
        let (h1, a1) = (holder.clone(), app.clone());
        let lim1 = Duration::from_millis(400);
        cleanup_lease(rr_pool, xact_key, h1, a1, lim1, Duration::ZERO).await;
        commit1.await.unwrap();
        let count_q = "SELECT COUNT(*)::BIGINT FROM relay_instance_lease";
        let rows1: i64 = sqlx::query_scalar(count_q).fetch_one(&pool).await.unwrap();
        assert_eq!(rows1, 0);
        let retry_pool = sqlx::PgPool::connect(&scoped).await.unwrap();
        let mut tx2 = pool.begin().await.unwrap();
        let _ = sqlx::query(q_lock).bind(xact_key).execute(&mut *tx2).await;
        sqlx::query(ACQUIRE_LEASE_SQL)
            .bind(&holder)
            .bind(&app)
            .bind(30.0_f64)
            .execute(&mut *tx2)
            .await
            .unwrap();
        let cl = tokio::spawn(cleanup_lease(
            retry_pool,
            xact_key,
            holder,
            app,
            Duration::from_millis(60),
            Duration::from_secs(2),
        ));
        tokio::time::sleep(Duration::from_millis(140)).await;
        tx2.commit().await.unwrap();
        cl.await.unwrap();
        let rows2: i64 = sqlx::query_scalar(count_q).fetch_one(&pool).await.unwrap();
        assert_eq!(rows2, 0);
        pool.close().await;
        let drop_q = sqlx::AssertSqlSafe(format!("DROP SCHEMA IF EXISTS {schema} CASCADE"));
        sqlx::query(drop_q).execute(&adm).await.unwrap();
        adm.close().await;
    }

    #[test]
    fn lease_helpers_enforce_bounds_and_commit_predicate() {
        let ms = Duration::from_millis;
        let s = Duration::from_secs;
        assert_eq!(lease_timings(ms(10)), (ms(300), ms(60), ms(100)));
        assert_eq!(lease_timings(s(30)), (s(30), s(5), s(10)));
        assert_eq!(stmt_timeout_ms(ms(200)), "100");
        assert_eq!(stmt_timeout_ms(ms(20)), "25");
        assert_eq!(
            (retry_pause(ms(200)), retry_pause(ms(20))),
            (ms(100), ms(20))
        );
        assert_eq!((fence_term_ms(ms(200)), fence_term_ms(ms(20))), (50, 10));
        let t0 = Instant::now();
        let t1 = t0 + ms(10);
        assert!(lease_commit_ok(1, t0, t1, true));
        assert!(!lease_commit_ok(0, t0, t1, true));
        assert!(!lease_commit_ok(1, t1, t1, true));
        assert!(!lease_commit_ok(1, t0, t1, false));
        let guard = LeaseGuard::new(t1);
        assert!(guard.is_valid_at(t0));
        assert!(!guard.is_valid_at(t1));
        guard.invalidate();
        assert!(!guard.is_valid_at(t0));
    }
}
