//! 计费装配：连接 Postgres、执行 billing 的迁移，把 `PostgresWallet` 交给网关服务做冻结、结算、释放和开户入账。

use std::fmt::{self, Write as _};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::{Duration, SystemTime, UNIX_EPOCH};
use std::{cell::RefCell, collections::HashMap, future::Future, pin::pin, str::FromStr as _};

use billing::errors::BillingRejection::{AlreadyReleased as Ar, AlreadySettled as As};
use billing::errors::{BillingRejection, WalletError};
use billing::model::{HoldId, KeyCap, PendingHold, PricingBasis};
use billing::ports::Wallet;
use billing_postgres::{
    HoldUsageLookup, PostgresError, PostgresWallet, ReleaseIfUnreadable, ScanAlert, ScanReport,
    EXPIRE_AGE_MILLIS, SETTLE_AGE_MILLIS,
};
use kernel::model::{AccountId, Currency, KeyId, Money, RequestId, SignedMoney, UnixMillis};
use kernel::ports::Clock;
use runtime::events::{Fault, HoldExpiredReleased, Stage};
use runtime::ports::Report;
use sha2::{Digest as _, Sha256};
use tokio::{
    sync::{oneshot, watch},
    task::JoinHandle,
    time::Instant,
};

pub(crate) fn quota_rejection(cause: &PostgresError) -> Option<runtime::errors::Rejection> {
    let PostgresError::Database(err) = cause else {
        return None;
    };
    match err.as_database_error()?.code()?.as_ref() {
        "BC402" => Some(runtime::errors::Rejection::LimitExceeded),
        "BC429" => Some(runtime::errors::Rejection::RateLimited),
        _ => None,
    }
}

mod admission;
pub(crate) use admission::Probe;
mod completion;
pub(crate) use completion::Binding;
mod dispatch;
mod history;
mod meter;
mod receipt;
pub(crate) use receipt::OpenStatus;
mod supplier;
pub(crate) use usage::counts as usage_counts;
mod usage;

fn lock_m<T>(m: &Mutex<T>) -> MutexGuard<'_, T> {
    m.lock().unwrap_or_else(PoisonError::into_inner)
}
/// 进程内正在执行上游转发的未结束冻结集合（按引用计数跟踪并发调用），避免管理接口或扫描器误释处理中的请求。
#[derive(Debug, Clone, Default)]
pub struct ActiveHolds(Arc<Mutex<HashMap<(AccountId, RequestId), usize>>>);
impl ActiveHolds {
    /// 登记一笔进入冻结或上游调用的请求（同键并发登记时递增引用计数）。
    pub fn insert(&self, account: AccountId, request: RequestId) {
        let mut g = lock_m(&self.0);
        let e = g.entry((account, request)).or_insert(0);
        *e = e.saturating_add(1);
    }
    /// 递减一笔请求的活跃引用计数；归零后从活跃集合移除。
    pub fn remove(&self, account: &AccountId, request: &RequestId) {
        let (mut g, k) = (lock_m(&self.0), (account.clone(), request.clone()));
        if let Some(c) = g.get_mut(&k) {
            *c -= 1;
            if *c == 0 {
                g.remove(&k);
            }
        }
    }
    /// 判断请求是否仍在本进程处理中。
    #[must_use]
    pub fn contains(&self, account: &AccountId, request: &RequestId) -> bool {
        lock_m(&self.0).contains_key(&(account.clone(), request.clone()))
    }
}
pub(crate) struct ActiveGuard(
    ActiveHolds,
    AccountId,
    RequestId,
    Option<HoldId>,
    Option<crate::chat::HoldPermit>,
);
impl ActiveGuard {
    pub(crate) fn parts(&self) -> Option<(&AccountId, &RequestId, &HoldId)> {
        self.3.as_ref().map(|hold| (&self.1, &self.2, hold))
    }
    pub(crate) fn take_permit(&mut self) -> Option<crate::chat::HoldPermit> {
        if let Some(permit) = &mut self.4 {
            permit.3 = None;
        }
        self.4.take()
    }
}
impl Drop for ActiveGuard {
    fn drop(&mut self) {
        self.0.remove(&self.1, &self.2);
    }
}
tokio::task_local! { static PENDING_HOLD: RefCell<Option<ActiveGuard>>; }
pub(crate) async fn scope_active_hold<F: Future>(f: F) -> F::Output {
    PENDING_HOLD.scope(RefCell::new(None), f).await
}
pub(crate) fn take_pending_hold_guard() -> Option<ActiveGuard> {
    PENDING_HOLD.try_with(|s| s.borrow_mut().take()).ok()?
}
type WRes<T, E> = Result<T, WalletError<E>>;
/// 将 `Wallet` 冻结与 [`ActiveHolds`] RAII 守卫绑定的包装器，避免扫描器误释转发中的冻结并在取消/panic 时自动清理。
pub struct ActiveWallet<W>(pub(crate) Arc<W>, pub(crate) ActiveHolds);
macro_rules! fwd_w {
    ($s:ident.$f:tt; $($m:ident($($a:ident: $t:ty),*) -> $r:ty;)*) => {
        $(fn $m(&$s, $($a: $t),*) -> impl Future<Output = WRes<$r, Self::Error>> + Send { $s.$f.$m($($a),*) })*
    };
}
impl<W: Wallet<Error: Send> + Send + Sync> ActiveWallet<W> {
    async fn hold_with_permit(
        &self,
        a: &AccountId,
        r: &RequestId,
        k: &KeyId,
        (cap, amt): (Option<KeyCap>, Money),
        permit: Option<crate::chat::HoldPermit>,
        rolled_back: fn(&W::Error) -> bool,
    ) -> WRes<HoldId, W::Error> {
        self.1.insert(a.clone(), r.clone());
        let mut g = ActiveGuard(self.1.clone(), a.clone(), r.clone(), None, permit);
        let result = self.0.hold(a, r, k, cap, amt).await;
        if matches!(result, Err(WalletError::Rejected(_)))
            || matches!(&result, Err(WalletError::Storage(cause)) if rolled_back(cause))
        {
            if let Some(permit) = &mut g.4 {
                permit.3 = None;
            }
        }
        let id = result?;
        g.3 = Some(id.clone());
        let _ = PENDING_HOLD.try_with(|s| *s.borrow_mut() = Some(g));
        Ok(id)
    }
}
impl<W: Wallet<Error: Send> + Send + Sync> Wallet for ActiveWallet<W> {
    type Error = W::Error;
    fwd_w!(self.0;
        balance(a: &AccountId, c: Currency) -> SignedMoney;
        held(a: &AccountId, r: &RequestId) -> Money;
        spent(k: &KeyId, c: Currency, s: UnixMillis) -> Money;
        open_holds_created_before(cutoff: UnixMillis) -> Vec<PendingHold>;
        settle(a: &AccountId, r: &RequestId, h: &HoldId, amt: Money, b: &PricingBasis) -> ();
        release(a: &AccountId, r: &RequestId, h: &HoldId) -> ();
    );
    async fn hold(
        &self,
        a: &AccountId,
        r: &RequestId,
        k: &KeyId,
        cap: Option<KeyCap>,
        amt: Money,
    ) -> WRes<HoldId, Self::Error> {
        self.hold_with_permit(a, r, k, (cap, amt), None, |_| false)
            .await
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
        UnixMillis::new(millis)
    }
}
/// 计费存储的装配失败。
#[derive(Debug, thiserror::Error)]
pub enum BillingError {
    /// 连接计费数据库失败。
    #[error("failed to connect billing database: {0}")]
    Connect(#[from] sqlx::Error),
    /// 执行计费数据库迁移失败。
    #[error("failed to migrate billing database: {0}")]
    Migrate(#[from] PostgresError),
}
/// 连接 `database_url`，执行 billing 的迁移，返回网关服务用的 Postgres 钱包。
/// # Errors
/// 连不上数据库时返回 [`BillingError::Connect`]。迁移失败时返回 [`BillingError::Migrate`]。
pub async fn connect(database_url: &str) -> Result<PostgresWallet<SystemClock>, BillingError> {
    let (wallet, _) = connect_with_pool(database_url).await?;
    Ok(wallet)
}

/// 连接 `database_url`，执行 billing 的迁移，返回 Postgres 钱包及同一连接池克隆（供余额与账本管理查询共用）。
///
/// # Errors
///
/// 连不上数据库时返回 [`BillingError::Connect`]。迁移失败时返回 [`BillingError::Migrate`]。
pub async fn connect_with_pool(
    database_url: &str,
) -> Result<(PostgresWallet<SystemClock>, sqlx::PgPool), BillingError> {
    let pool = sqlx::PgPool::connect(database_url)
        .await
        .map_err(BillingError::Connect)?;
    PostgresWallet::<SystemClock>::migrate(&pool)
        .await
        .map_err(BillingError::Migrate)?;
    Ok((PostgresWallet::new(pool.clone(), SystemClock), pool))
}
pub(crate) const CREATE_LEASE_SQL: &str = "CREATE TABLE IF NOT EXISTS relay_instance_lease (id SMALLINT PRIMARY KEY CHECK (id = 1), holder TEXT NOT NULL, app_name TEXT NOT NULL, expires_at TIMESTAMPTZ NOT NULL)";
const PEEK_LEASE_SQL: &str =
    "SELECT expires_at <= clock_timestamp() FROM relay_instance_lease WHERE id = 1";
const ACQUIRE_LEASE_SQL: &str = "INSERT INTO relay_instance_lease (id, holder, app_name, expires_at) VALUES (1, $1, $2, clock_timestamp() + make_interval(secs => $3)) ON CONFLICT (id) DO UPDATE SET holder = EXCLUDED.holder, app_name = EXCLUDED.app_name, expires_at = EXCLUDED.expires_at WHERE relay_instance_lease.expires_at <= clock_timestamp() RETURNING holder";
const CHECK_LEASE_SQL: &str = "SELECT EXISTS(SELECT 1 FROM relay_instance_lease WHERE id = 1 AND holder = $1 AND expires_at > clock_timestamp())";
const FENCE_OLD_SQL: &str = "SELECT pg_terminate_backend(pid, 2000) FROM pg_stat_activity WHERE datname = current_database() AND pid <> pg_backend_pid() AND left(application_name, 26) = $1 AND application_name <> $2";
const OLD_ALIVE_SQL: &str = "SELECT EXISTS(SELECT 1 FROM pg_stat_activity WHERE datname = current_database() AND pid <> pg_backend_pid() AND left(application_name, 26) = $1 AND application_name <> $2)";
const FENCE_OWN_SQL: &str = "SELECT pg_terminate_backend(pid, 2000) FROM pg_stat_activity WHERE datname = current_database() AND pid <> pg_backend_pid() AND application_name = $1";
const OWN_ALIVE_SQL: &str = "SELECT EXISTS(SELECT 1 FROM pg_stat_activity WHERE datname = current_database() AND pid <> pg_backend_pid() AND application_name = $1)";
const RENEW_LEASE_SQL: &str = "UPDATE relay_instance_lease SET expires_at = clock_timestamp() + make_interval(secs => $2) WHERE id = 1 AND holder = $1 AND expires_at > clock_timestamp() RETURNING holder";
const RELEASE_LEASE_SQL: &str = "DELETE FROM relay_instance_lease WHERE id = 1 AND holder = $1";
const FENCE_DDL: [&str; 13] = [
    "CREATE OR REPLACE FUNCTION relay_enforce_instance_lease() RETURNS trigger LANGUAGE plpgsql SET search_path FROM CURRENT AS $$ BEGIN IF NOT EXISTS (SELECT 1 FROM relay_instance_lease WHERE id = 1 AND app_name = current_setting('application_name', true) AND expires_at > clock_timestamp() FOR SHARE) THEN RAISE EXCEPTION 'instance lease lost' USING ERRCODE = 'P0001'; END IF; RETURN NULL; END; $$",
    "DROP TRIGGER IF EXISTS relay_lease_holds ON holds",
    "CREATE CONSTRAINT TRIGGER relay_lease_holds AFTER INSERT OR UPDATE OR DELETE ON holds DEFERRABLE INITIALLY DEFERRED FOR EACH ROW EXECUTE FUNCTION relay_enforce_instance_lease()",
    "DROP TRIGGER IF EXISTS relay_lease_balances ON balances",
    "CREATE CONSTRAINT TRIGGER relay_lease_balances AFTER INSERT OR UPDATE OR DELETE ON balances DEFERRABLE INITIALLY DEFERRED FOR EACH ROW EXECUTE FUNCTION relay_enforce_instance_lease()",
    "DROP TRIGGER IF EXISTS relay_lease_entries ON entries",
    "CREATE CONSTRAINT TRIGGER relay_lease_entries AFTER INSERT OR UPDATE OR DELETE ON entries DEFERRABLE INITIALLY DEFERRED FOR EACH ROW EXECUTE FUNCTION relay_enforce_instance_lease()",
    "DROP TRIGGER IF EXISTS relay_lease_credits ON credits",
    "CREATE CONSTRAINT TRIGGER relay_lease_credits AFTER INSERT ON credits DEFERRABLE INITIALLY DEFERRED FOR EACH ROW EXECUTE FUNCTION relay_enforce_instance_lease()",
    "DROP TRIGGER IF EXISTS relay_lease_bases ON settlement_bases",
    "CREATE CONSTRAINT TRIGGER relay_lease_bases AFTER INSERT ON settlement_bases DEFERRABLE INITIALLY DEFERRED FOR EACH ROW EXECUTE FUNCTION relay_enforce_instance_lease()",
    "DROP TRIGGER IF EXISTS relay_lease_contexts ON hold_settlement_contexts",
    "CREATE CONSTRAINT TRIGGER relay_lease_contexts AFTER INSERT OR UPDATE OR DELETE ON hold_settlement_contexts DEFERRABLE INITIALLY DEFERRED FOR EACH ROW EXECUTE FUNCTION relay_enforce_instance_lease()",
];
static HOLDER_SEQ: AtomicU64 = AtomicU64::new(0);
type PgTx<'a> = sqlx::Transaction<'a, sqlx::Postgres>;
fn schema_lock_key(s: &str) -> i64 {
    let d = Sha256::digest(s.as_bytes());
    i64::from_be_bytes(d[..8].try_into().unwrap_or([0; 8]))
}
fn short_hex(s: &str) -> String {
    let mut out = String::with_capacity(16);
    for b in &Sha256::digest(s.as_bytes())[..8] {
        let _ = write!(&mut out, "{b:02x}");
    }
    out
}
const fn lease_ok(held: bool, local: bool) -> bool {
    held && local
}
fn lease_expiry(start: Instant, ttl: Duration) -> Instant {
    start.checked_add(ttl).unwrap_or(start)
}
fn renew_shift(now: Instant, ttl: Duration) -> (Instant, Instant, Duration, Duration, Instant) {
    let (period, op) = (ttl / 3, (ttl / 5).min(Duration::from_secs(5)));
    (
        lease_expiry(now, ttl).checked_sub(op).unwrap_or(now),
        lease_expiry(now, period),
        period,
        op,
        lease_expiry(now, op.min(ttl / 10)),
    )
}
fn alive_ok<T>(a: &AtomicBool, v: T) -> Result<T, sqlx::Error> {
    use sqlx::Error::PoolClosed;
    a.load(Ordering::Acquire).then_some(v).ok_or(PoolClosed)
}
async fn exec_tx(tx: &mut PgTx<'_>, sql: &'static str) -> Result<(), sqlx::Error> {
    sqlx::query(sql).execute(&mut **tx).await.map(|_| ())
}
async fn lock_schema_tx(pool: &sqlx::PgPool, key: i64) -> Result<PgTx<'_>, BillingError> {
    let mut tx = pool.begin().await?;
    let q = sqlx::query("SELECT pg_advisory_xact_lock($1)").bind(key);
    let _ = q.execute(&mut *tx).await?;
    Ok(tx)
}
async fn check_holder(tx: &mut PgTx<'_>, holder: &str) -> Result<bool, BillingError> {
    let q = sqlx::query_scalar::<_, bool>(CHECK_LEASE_SQL).bind(holder);
    Ok(q.fetch_one(&mut **tx).await?)
}
async fn acquire_in_tx(
    pool: &sqlx::PgPool,
    key: i64,
    (holder, prefix, app): (&str, &str, &str),
    ttl: Duration,
) -> Result<bool, BillingError> {
    let mut tx = lock_schema_tx(pool, key).await?;
    exec_tx(&mut tx, CREATE_LEASE_SQL).await?;
    let qp = sqlx::query_scalar::<_, bool>(PEEK_LEASE_SQL);
    let lease_expired = qp.fetch_optional(&mut *tx).await?;
    if lease_expired == Some(false) {
        return Ok(false);
    }
    let qo = sqlx::query(FENCE_OLD_SQL).bind(prefix).bind(app);
    qo.fetch_all(&mut *tx).await?;
    exec_tx(&mut tx, "SELECT pg_stat_clear_snapshot()").await?;
    let qa = sqlx::query_scalar::<_, bool>(OLD_ALIVE_SQL).bind(prefix);
    if qa.bind(app).fetch_one(&mut *tx).await? {
        return Err(BillingError::Connect(sqlx::Error::PoolTimedOut));
    }
    let qw = sqlx::query_scalar::<_, String>(ACQUIRE_LEASE_SQL).bind(holder);
    let qw = qw.bind(app).bind(ttl.as_secs_f64());
    let won = qw.fetch_optional(&mut *tx).await?;
    if won.as_deref() == Some(holder) {
        tx.commit().await?;
        return Ok(true);
    }
    Ok(false)
}
async fn cleanup_own_lease(pool: &sqlx::PgPool, key: i64, holder: &str, app: &str) {
    let _ = sqlx::query(FENCE_OWN_SQL).bind(app).fetch_all(pool).await;
    let _ = sqlx::query("SELECT pg_stat_clear_snapshot()")
        .execute(pool)
        .await;
    let qa = sqlx::query_scalar::<_, bool>(OWN_ALIVE_SQL).bind(app);
    if matches!(qa.fetch_one(pool).await, Ok(false)) {
        if let Ok(mut tx) = lock_schema_tx(pool, key).await {
            let _ = sqlx::query(RELEASE_LEASE_SQL)
                .bind(holder)
                .execute(&mut *tx)
                .await;
            let _ = tx.commit().await;
        }
    }
}
/// 受单实例租约与数据库提交时延迟约束触发器保护的 Postgres 钱包句柄。
pub struct FencedWallet<C = SystemClock>(
    Arc<PostgresWallet<C>>,
    Arc<tokio::sync::Mutex<()>>,
    Arc<AtomicBool>,
    sqlx::PgPool,
    Option<Arc<supplier::Source>>,
);
impl<C> Clone for FencedWallet<C> {
    fn clone(&self) -> Self {
        Self(
            Arc::clone(&self.0),
            Arc::clone(&self.1),
            Arc::clone(&self.2),
            self.3.clone(),
            self.4.clone(),
        )
    }
}
impl<C> fmt::Debug for FencedWallet<C> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("FencedWallet(..)")
    }
}
impl<C> FencedWallet<C> {
    pub(crate) async fn open_hold_requires_meter(
        &self,
        account: &AccountId,
        request: &RequestId,
        hold: &HoldId,
    ) -> PRes<bool> {
        let row: Option<(String, bool, bool)> = sqlx::query_as(
            "SELECT state, hold_token=$3, EXISTS(
                SELECT FROM relay_attempts WHERE account=$1 AND request=$2 AND local_binding IS NOT NULL
             ) FROM holds WHERE account=$1 AND request=$2",
        )
        .bind(&account.0)
        .bind(&request.0)
        .bind(&hold.0)
        .fetch_optional(&self.3)
        .await
        .map_err(|err| WalletError::Storage(PostgresError::Database(Box::new(err))))?;
        let (state, matches, local) =
            row.ok_or(WalletError::Rejected(BillingRejection::HoldNotFound))?;
        match state.as_str() {
            "open" if matches => Ok(local),
            "open" => Err(WalletError::Rejected(BillingRejection::HoldMismatch)),
            "released" => Err(WalletError::Rejected(BillingRejection::AlreadyReleased)),
            "settled" => Err(WalletError::Rejected(BillingRejection::AlreadySettled)),
            _ => Err(WalletError::Storage(PostgresError::UnknownHold)),
        }
    }

    pub(crate) async fn pending_release(
        &self,
        account: &AccountId,
        request: &RequestId,
    ) -> Result<Option<(HoldId, bool)>, PostgresError> {
        let row: Option<(String, bool)> = sqlx::query_as(
            "SELECT hold_token,verified_zero FROM relay_pending_releases WHERE account=$1 AND request=$2",
        )
        .bind(&account.0)
        .bind(&request.0)
        .fetch_optional(&self.3)
        .await
        .map_err(|err| PostgresError::Database(Box::new(err)))?;
        Ok(row.map(|(id, zero)| (HoldId::new(id), zero)))
    }

    /// 返回受单实例租约围栏保护的底层 [`PostgresWallet`]。
    #[must_use]
    pub fn wallet(&self) -> Arc<PostgresWallet<C>> {
        Arc::clone(&self.0)
    }
}
#[derive(Clone)]
struct LeaseMeta(sqlx::PgPool, String, String, String, i64);
/// Postgres 数据库级单实例租约锁：获取时先围栏旧会话再接管，持有期间后台自动续约，失锁后立刻阻断新连接并清理会话。
pub struct InstanceLock(
    LeaseMeta,
    Arc<AtomicBool>,
    Arc<tokio::sync::Mutex<()>>,
    Arc<Mutex<Vec<sqlx::PgPool>>>,
    Option<oneshot::Sender<()>>,
    Option<JoinHandle<()>>,
    watch::Receiver<bool>,
);
impl fmt::Debug for InstanceLock {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("InstanceLock(..)")
    }
}
impl Drop for InstanceLock {
    fn drop(&mut self) {
        self.stop_lock();
    }
}
impl InstanceLock {
    /// 生产环境默认单实例租约时长（30 秒）。
    pub const DEFAULT_TTL: Duration = Duration::from_secs(30);
    fn stop_lock(&mut self) {
        self.1.store(false, Ordering::Release);
        if let Some(tx) = self.4.take() {
            let _ = tx.send(());
        }
    }
    /// 按指定租约时长尝试获取单实例租约：先在事务咨询锁下确认旧租约已过期并终止旧会话，再接管并启动后台自动续约。
    /// # Errors
    /// 连接数据库、建表、围栏旧会话或写入租约失败时返回 [`BillingError::Connect`]。
    pub async fn try_acquire(url: &str, ttl: Duration) -> Result<Option<Self>, BillingError> {
        let ttl = ttl.max(Duration::from_millis(300));
        let pool = sqlx::PgPool::connect(url).await?;
        let q_sc = sqlx::query_scalar::<_, String>("SELECT current_schema()");
        let schema = q_sc.fetch_one(&pool).await?;
        let ns = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map_or(0, |d| d.as_nanos());
        let seq = HOLDER_SEQ.fetch_add(1, Ordering::Relaxed);
        let holder = short_hex(&format!("{}-{ns}-{seq}", std::process::id()));
        let key = schema_lock_key(&schema);
        let pfx = format!("bc-relay:{}:", short_hex(&schema));
        let app = format!("{pfx}{holder}");
        let won = acquire_in_tx(&pool, key, (&holder, &pfx, &app), ttl).await;
        if !matches!(won, Ok(true)) {
            pool.close().await;
            return won.map(|_| None);
        }
        let alive = Arc::new(AtomicBool::new(true));
        let wps = Arc::new(Mutex::new(vec![]));
        let (tx, rx) = oneshot::channel();
        let meta = LeaseMeta(pool, String::from(url), holder, app, key);
        let st = (Arc::clone(&alive), Arc::clone(&wps));
        let (lost_tx, lost_rx) = watch::channel(false);
        let task = spawn_renew_loop(meta.clone(), ttl, st, rx, lost_tx, Instant::now());
        let lock = Self(
            meta,
            alive,
            Arc::default(),
            wps,
            Some(tx),
            Some(task),
            lost_rx,
        );
        Ok(Some(lock))
    }
    /// 等待续约循环确认失锁或到达本地截止时间；通知先于数据库清理。
    pub async fn wait_lost(&self) {
        let mut lost = self.6.clone();
        let _ = lost.wait_for(|lost| *lost).await;
    }
    /// 在启动监听之前复查本地状态及数据库中的租约持有者。
    ///
    /// # Errors
    /// 租约已失效或数据库检查失败时返回 [`BillingError::Connect`]。
    pub async fn ensure_live(&self) -> Result<(), BillingError> {
        alive_ok(&self.1, ())?;
        let LeaseMeta(pool, _, holder, _, _) = &self.0;
        let held = sqlx::query_scalar::<_, bool>(CHECK_LEASE_SQL)
            .bind(holder)
            .fetch_one(pool)
            .await?;
        if lease_ok(held, self.1.load(Ordering::Acquire)) {
            Ok(())
        } else {
            Err(BillingError::Connect(sqlx::Error::PoolClosed))
        }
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
        let LeaseMeta(lpool, url, holder, app, key) = &self.0;
        let opts = sqlx::postgres::PgConnectOptions::from_str(url)?.application_name(app);
        let (a1, a2) = (Arc::clone(&self.1), Arc::clone(&self.1));
        let pool = sqlx::postgres::PgPoolOptions::new()
            .before_acquire(move |_, _| Box::pin(std::future::ready(alive_ok(&a1, true))))
            .after_connect(move |_, _| Box::pin(std::future::ready(alive_ok(&a2, ()))))
            .connect_with(opts)
            .await?;
        PostgresWallet::<C>::migrate(&pool).await?;
        let mut tx = lock_schema_tx(lpool, key.wrapping_add(1)).await?;
        let check = |held| lease_ok(held, self.1.load(Ordering::Acquire));
        let mut ok = check(check_holder(&mut tx, holder).await?);
        if ok {
            sqlx::raw_sql(include_str!("billing/migrations/append_only.sql"))
                .execute(&mut *tx)
                .await?;
            for ddl in FENCE_DDL
                .into_iter()
                .chain(receipt::SCHEMA)
                .chain(usage::SCHEMA)
                .chain(dispatch::SCHEMA)
                .chain(history::SCHEMA)
                .chain(meter::SCHEMA)
                .chain(completion::SCHEMA)
                .chain(completion::orphan::SCHEMA)
            {
                exec_tx(&mut tx, ddl).await?;
            }
            exec_tx(&mut tx, crate::local::POLICY).await?;
            sqlx::raw_sql(include_str!("billing/migrations/prepaid_limits.sql"))
                .execute(&mut *tx)
                .await?;
            sqlx::raw_sql(crate::local::HEALTH)
                .execute(&mut *tx)
                .await?;
            sqlx::raw_sql(include_str!("billing/migrations/review_events.sql"))
                .execute(&mut *tx)
                .await?;
            ok = check(check_holder(&mut tx, holder).await?);
        }
        lock_m(&self.3).push(pool.clone());
        if !ok {
            let _ = tx.rollback().await;
            pool.close().await;
            return Err(BillingError::Connect(sqlx::Error::PoolClosed));
        }
        tx.commit().await?;
        let w = Arc::new(PostgresWallet::new(pool.clone(), clock));
        meter::restore(&pool).await?;
        receipt::restore(&pool, &w).await?;
        dispatch::restore(&pool, &w).await?;
        sqlx::query(
            "INSERT INTO relay_local_review_events(account, request, trace, action, held_amount, currency, deadline_ms)
             SELECT * FROM relay_open_local_reviews ON CONFLICT DO NOTHING",
        )
        .execute(&pool)
        .await?;
        Ok(FencedWallet(
            w,
            Arc::clone(&self.2),
            Arc::clone(&self.1),
            pool,
            None,
        ))
    }
    /// 停止续约、终止本实例全部钱包会话并删除租约行，确保释放后已借出的事务也无法提交。
    pub async fn release(mut self) {
        self.stop_lock();
        if let Some(task) = self.5.take() {
            let _ = task.await;
        }
    }
}
fn spawn_renew_loop(
    LeaseMeta(pool, _, holder, app, key): LeaseMeta,
    ttl: Duration,
    (alive, pools): (Arc<AtomicBool>, Arc<Mutex<Vec<sqlx::PgPool>>>),
    mut stop: oneshot::Receiver<()>,
    lost_tx: watch::Sender<bool>,
    acquired_at: tokio::time::Instant,
) -> JoinHandle<()> {
    tokio::spawn(async move {
        let (_, mut next, _, op_limit, _) = renew_shift(acquired_at, ttl);
        let mut deadline = lease_expiry(acquired_at, ttl);
        let lost = loop {
            let result = tokio::select! {
                biased;
                _ = &mut stop => break false,
                () = tokio::time::sleep_until(deadline) => break true,
                result = async {
                    tokio::time::sleep_until(next).await;
                    tokio::time::timeout(op_limit, async {
                        let mut tx = lock_schema_tx(&pool, key).await.ok()?;
                        let held = sqlx::query_scalar::<_, String>(RENEW_LEASE_SQL)
                            .bind(&holder)
                            .bind(ttl.as_secs_f64())
                            .fetch_optional(&mut *tx)
                            .await
                            .ok()?;
                        tx.commit().await.ok().map(|()| held.is_some())
                    }).await
                } => result,
            };
            let Some(renewed) = result.ok().flatten() else {
                next = renew_shift(Instant::now(), ttl).4;
                continue;
            };
            if !renewed {
                break true;
            }
            (deadline, next, _, _, _) = renew_shift(Instant::now(), ttl);
        };
        alive.store(false, Ordering::Release);
        if lost {
            lost_tx.send_replace(true);
        }
        let _ = tokio::time::timeout(ttl, cleanup_own_lease(&pool, key, &holder, &app)).await;
        let closing = std::mem::take(&mut *lock_m(&pools));
        for p in closing {
            let _ = tokio::time::timeout(op_limit, p.close()).await;
        }
        pool.close().await;
    })
}
/// 在单实例租约围栏下执行一轮挂起冻结扫描（跳过 `active` 中处理中的请求），优先读取持久化上下文，按渠道配置回查。
/// # Errors
/// 无法列出未结束冻结时返回 [`PostgresError`]。
pub async fn scan_holds_once<C: Clock + Send + Sync, R: Report>(
    fenced: &FencedWallet<C>,
    active: &ActiveHolds,
    now: UnixMillis,
    report: &R,
) -> Result<ScanReport, PostgresError> {
    let holds = scan_candidates(fenced, now).await?;
    let mut out = ScanReport {
        scanned: holds.len(),
        ..ScanReport::default()
    };
    if holds.is_empty() {
        completion::recover(fenced, active, false).await?;
        return Ok(out);
    }
    let local: std::collections::HashSet<_> = sqlx::query_as::<_, (String, String)>(
        "SELECT h.account,h.request FROM holds h
         WHERE h.state='open' AND (
         EXISTS(SELECT 1 FROM hold_settlement_contexts c WHERE c.account=h.account
           AND c.request=h.request AND c.resolved_amount IS NOT NULL)
         OR EXISTS(SELECT 1 FROM relay_pending_releases r WHERE r.account=h.account AND r.request=h.request)
         OR EXISTS(SELECT 1 FROM relay_pending_charges q WHERE q.account=h.account AND q.request=h.request))"
    ).fetch_all(&fenced.3).await.map_err(|e| PostgresError::Database(Box::new(e)))?
        .into_iter().map(|(a,r)| (AccountId::new(a), RequestId::new(r))).collect();
    let (ready, deferred): (Vec<_>, Vec<_>) = holds
        .into_iter()
        .partition(|p| local.contains(&(p.account.clone(), p.request.clone())));
    scan_batch(
        fenced,
        active,
        (&supplier::Batch::default(), None),
        now,
        report,
        ready,
        &mut out,
    )
    .await;
    let mut items = deferred.into_iter();
    loop {
        let chunk: Vec<_> = items.by_ref().take(4).collect();
        if chunk.is_empty() {
            completion::recover(fenced, active, false).await?;
            return Ok(out);
        }
        let lookup = supplier::collect_for(fenced, active, &chunk, false).await;
        scan_batch(
            fenced,
            active,
            (&lookup, Some(&lookup)),
            now,
            report,
            chunk,
            &mut out,
        )
        .await;
    }
}

fn recovery_error(error: WalletError<PostgresError>) -> PostgresError {
    if let WalletError::Storage(source) = error {
        source
    } else {
        PostgresError::UnknownEntry
    }
}

async fn scan_candidates<C: Clock + Send + Sync>(
    fenced: &FencedWallet<C>,
    now: UnixMillis,
) -> Result<Vec<PendingHold>, PostgresError> {
    let cutoff = UnixMillis::new(now.0.saturating_sub(SETTLE_AGE_MILLIS));
    fenced
        .0
        .open_holds_created_before(cutoff)
        .await
        .map_err(recovery_error)
}

/// 在单实例租约围栏下执行一轮挂起冻结扫描，本地无已确认金额时先调用 `lookup` 查询外部用量再决定补结或过期释放。
/// 通用回查接口不携带上游尝试标识。已有派发记录时保留待核冻结，改用 [`scan_holds_once`] 核对对应回单。
/// # Errors
/// 无法列出未结束冻结时返回 [`PostgresError`]。
pub async fn scan_holds_once_with_lookup<C: Clock + Send + Sync, L: HoldUsageLookup, R: Report>(
    fenced: &FencedWallet<C>,
    active: &ActiveHolds,
    lookup: &L,
    now: UnixMillis,
    report: &R,
) -> Result<ScanReport, PostgresError> {
    let holds = scan_candidates(fenced, now).await?;
    let mut out = ScanReport {
        scanned: holds.len(),
        ..ScanReport::default()
    };
    scan_batch(fenced, active, (lookup, None), now, report, holds, &mut out).await;
    Ok(out)
}

async fn release_zero<C: Clock>(
    fenced: &FencedWallet<C>,
    ph: &PendingHold,
    usage: &billing_postgres::ResolvedHoldUsage,
    measured: Option<&supplier::Batch>,
) -> PRes<Riu> {
    let marked = match measured {
        Some(batch) => batch.save_zero(fenced, ph, usage).await,
        None => receipt::mark_release(&fenced.3, &ph.account, &ph.request, &ph.hold, true).await,
    };
    match marked {
        Ok(()) => {
            fenced
                .0
                .release_if_unreadable(&ph.account, &ph.request, &ph.hold)
                .await
        }
        Err(WalletError::Rejected(Ar | As)) => Ok(Riu::AlreadyFinalized),
        Err(e) => Err(e),
    }
}

async fn scan_batch<C: Clock + Send + Sync, L: HoldUsageLookup, R: Report>(
    fenced: &FencedWallet<C>,
    active: &ActiveHolds,
    (lookup, measured): (&L, Option<&supplier::Batch>),
    now: UnixMillis,
    report: &R,
    holds: Vec<PendingHold>,
    out: &mut ScanReport,
) {
    let _scan = fenced.1.lock().await;
    let (wl, mut sc) = (&fenced.0, ScanAcc(out, report));
    for ph in holds {
        if !active.contains(&ph.account, &ph.request) {
            match fenced.pending_release(&ph.account, &ph.request).await {
                Ok(Some((token, true))) if token == ph.hold => {
                    let res = wl
                        .release_if_unreadable(&ph.account, &ph.request, &ph.hold)
                        .await;
                    sc.apply_release(ph, None, res);
                    continue;
                }
                Ok(Some(_)) => {
                    sc.0.kept_pending += 1;
                    continue;
                }
                Err(err) => {
                    sc.lk_fail(ph, err);
                    continue;
                }
                Ok(None) => {}
            }
            let od = hold_expired(fenced, &ph, now).await;
            let ctx = match fenced
                .recover_context(&ph.account, &ph.request, &ph.hold)
                .await
            {
                Ok(ctx) => ctx,
                Err(err) => {
                    sc.lk_fail(ph, err);
                    continue;
                }
            };
            if let Some(st) = &ctx {
                if let Some(amt) = st.resolved_amount {
                    let res = wl
                        .settle(&ph.account, &ph.request, &ph.hold, amt, &st.basis)
                        .await;
                    sc.apply_settle(ph, amt, od, res);
                    continue;
                }
            }
            if measured.is_none() {
                if let Err(err) = supplier::require_undispatched(fenced, &ph).await {
                    sc.lk_fail(ph, err);
                    continue;
                }
            }
            let z = |m: Money| m.minor_units == 0 && m.currency == Currency::Usd;
            match lookup.lookup(&ph, ctx.as_ref().map(|st| &st.basis)).await {
                Ok(Some(ru)) if z(ru.amount) => {
                    let res = release_zero(fenced, &ph, &ru, measured).await;
                    sc.apply_release(ph, None, res);
                }
                Ok(Some(ru)) => {
                    let rec = match measured {
                        Some(batch) => batch.save_charge(fenced, &ph, &ru, report).await,
                        None => {
                            wl.record_hold_settlement(
                                &ph.account,
                                &ph.request,
                                &ph.hold,
                                ru.amount,
                                &ru.basis,
                            )
                            .await
                        }
                    }
                    .map(|st| (st.resolved_amount, st.basis));
                    if let Some((ph, amt, bas)) = sc.apply_record(ph, ru.amount, od, rec) {
                        let res = wl
                            .settle(&ph.account, &ph.request, &ph.hold, amt, &bas)
                            .await;
                        sc.apply_settle(ph, amt, od, res);
                    }
                }
                Ok(None) if od => {
                    if let Some(batch) = measured {
                        if let Err(err) = batch
                            .expiry(fenced, &ph, ctx.as_ref().map(|s| &s.basis))
                            .await
                        {
                            sc.lk_fail(ph, err);
                            continue;
                        }
                    }
                    let res = wl
                        .release_if_unreadable(&ph.account, &ph.request, &ph.hold)
                        .await;
                    sc.apply_release(ph, Some(now), res);
                }
                Ok(None) => sc.0.kept_pending += 1,
                Err(err) => sc.lk_fail(ph, err),
            }
        }
    }
}
async fn hold_expired<C>(fenced: &FencedWallet<C>, hold: &PendingHold, now: UnixMillis) -> bool {
    let age = now.0.saturating_sub(hold.created_at.0);
    if age == EXPIRE_AGE_MILLIS {
        return sqlx::query_scalar(
            "SELECT EXISTS(SELECT FROM relay_local_review_events
             WHERE account=$1 AND request=$2 AND action='pending_review')",
        )
        .bind(&hold.account.0)
        .bind(&hold.request.0)
        .fetch_one(&fenced.3)
        .await
        .unwrap_or(false);
    }
    is_overdue_24h(age)
}

const fn is_overdue_24h(age: u64) -> bool {
    age > EXPIRE_AGE_MILLIS
}
fn emit_fault<R: Report>(r: &R, stage: Stage, p: Option<&PendingHold>, detail: String) {
    r.fault(&Fault {
        stage,
        request: p.map(|h| h.request.clone()),
        account: p.map(|h| h.account.clone()),
        attempts: 1,
        detail,
    });
}

type PendingKey = (AccountId, RequestId, HoldId);
type PendingReceipt = (Money, PricingBasis, Option<[i64; 3]>);
type PendingEntry = (Money, PricingBasis, Option<[i64; 3]>, ActiveGuard);
type LateReport = Arc<dyn Fn(&Fault) + Send + Sync>;
type PendingMap = HashMap<PendingKey, PendingEntry>;
/// 内存待补结队列，不提供跨进程持久化。
#[derive(Clone, Default)]
pub struct PendingSettlements(Arc<Mutex<(PendingMap, Option<LateReport>)>>);
impl PendingSettlements {
    /// 返回尚未处理完的记录数。
    #[must_use]
    pub fn len(&self) -> usize {
        lock_m(&self.0).0.len()
    }
    /// 判断是否还有待补结记录。
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }
    fn record(
        &self,
        active: &ActiveHolds,
        key: &PendingKey,
        amount: Money,
        basis: &PricingBasis,
        counts: Option<[i64; 3]>,
    ) -> PendingReceipt {
        let (rec, notify) = {
            let (mut g, mut added) = (lock_m(&self.0), false);
            let e = g.0.entry(key.clone()).or_insert_with(|| {
                added = true;
                active.insert(key.0.clone(), key.1.clone());
                let guard = ActiveGuard(active.clone(), key.0.clone(), key.1.clone(), None, None);
                (amount, basis.clone(), counts, guard)
            });
            (
                (e.0, e.1.clone(), e.2),
                added.then(|| g.1.clone()).flatten(),
            )
        };
        if let Some(report) = notify {
            let detail = format!("pending_unfinished:{}", rec.0.minor_units);
            report(&pending_fault_event(key, &detail));
        }
        rec
    }
    fn keys(&self) -> Vec<PendingKey> {
        lock_m(&self.0).0.keys().cloned().collect()
    }
    fn get(&self, key: &PendingKey) -> Option<PendingReceipt> {
        lock_m(&self.0).0.get(key).map(|e| (e.0, e.1.clone(), e.2))
    }
    fn finish(&self, key: &PendingKey) {
        lock_m(&self.0).0.remove(key);
    }
    /// 上报尚未完成的结算，包含已确认金额，不含凭据。
    pub fn report_unfinished<R: Report>(&self, report: &R) {
        let items: Vec<_> = lock_m(&self.0)
            .0
            .iter()
            .map(|(k, e)| (k.clone(), e.0))
            .collect();
        emit_unfinished(report, &items);
    }
    /// 上报尚未完成的结算并封存队列；此后仍登记的已确认结算会立即上报，避免静默丢失。
    pub fn seal_unfinished<R: Report + Send + Sync + 'static>(&self, report: &Arc<R>) {
        let items: Vec<_> = {
            let (mut g, sink) = (lock_m(&self.0), Arc::clone(report));
            g.1 = Some(Arc::new(move |fault| sink.fault(fault)));
            g.0.iter().map(|(k, e)| (k.clone(), e.0)).collect()
        };
        emit_unfinished(report.as_ref(), &items);
    }
}
fn emit_unfinished<R: Report>(report: &R, items: &[(PendingKey, Money)]) {
    for (k, amt) in items {
        let detail = format!("pending_unfinished:{}", amt.minor_units);
        report.fault(&pending_fault_event(k, &detail));
    }
}
fn pending_fault_event(key: &PendingKey, detail: &str) -> Fault {
    Fault {
        stage: Stage::Settle,
        account: Some(key.0.clone()),
        request: Some(key.1.clone()),
        attempts: 1,
        detail: format!("reason={detail} hold={}", key.2 .0),
    }
}
/// 在已有数据库围栏内暂存并补写结算上下文的钱包。
pub struct PersistingWallet<C = SystemClock> {
    active: ActiveWallet<PostgresWallet<C>>,
    pending: PendingSettlements,
    receipts: Option<sqlx::PgPool>,
    lease: Option<Arc<AtomicBool>>,
    serial: Arc<tokio::sync::Mutex<()>>,
    tasks: Option<crate::chat::ActiveTasks>,
}
impl<C> Clone for PersistingWallet<C> {
    fn clone(&self) -> Self {
        Self {
            active: ActiveWallet(Arc::clone(&self.active.0), self.active.1.clone()),
            pending: self.pending.clone(),
            receipts: self.receipts.clone(),
            lease: self.lease.clone(),
            serial: Arc::clone(&self.serial),
            tasks: self.tasks.clone(),
        }
    }
}
impl<C> PersistingWallet<C> {
    /// 装配非租约测试或嵌入式服务的钱包。
    #[must_use]
    pub fn new(raw: Arc<PostgresWallet<C>>, active: ActiveHolds) -> Self {
        Self {
            active: ActiveWallet(raw, active),
            pending: PendingSettlements::default(),
            receipts: None,
            lease: None,
            serial: Arc::default(),
            tasks: None,
        }
    }
    pub(crate) fn with_tasks(mut self, tasks: crate::chat::ActiveTasks) -> Self {
        self.tasks = Some(tasks);
        self
    }
    /// 装配与现有租约及扫描器共享围栏的钱包。
    #[must_use]
    pub fn fenced(fenced: &FencedWallet<C>, active: ActiveHolds) -> Self {
        let mut wallet = Self::new(fenced.wallet(), active);
        wallet.receipts = Some(fenced.3.clone());
        wallet.lease = Some(Arc::clone(&fenced.2));
        wallet.serial = Arc::clone(&fenced.1);
        wallet
    }
    /// 返回共享待补结记录。
    #[must_use]
    pub fn pending(&self) -> PendingSettlements {
        self.pending.clone()
    }
    /// 停机时逐笔验证尚未结清的内存记录能否通过原持久回执或已确认金额恢复。
    ///
    /// # Errors
    /// 数据库不可用、原报价无法序列化或库存发生变化时拒绝成功回执。
    pub async fn pending_handoff(&self) -> Result<(usize, usize), sqlx::Error> {
        let pool = self.receipts.as_ref().ok_or(sqlx::Error::PoolClosed)?;
        let keys = self.pending.keys();
        let mut handed = 0;
        for key in &keys {
            let (money, basis, _) = self.pending.get(key).ok_or(sqlx::Error::RowNotFound)?;
            let payload =
                receipt::encode(Some(money), &basis).map_err(|_| sqlx::Error::RowNotFound)?;
            let ok:bool=sqlx::query_scalar("SELECT EXISTS(
            SELECT 1 FROM holds h WHERE h.account=$1 AND h.request=$2 AND h.hold_token=$3 AND
              (EXISTS (SELECT 1 FROM relay_meter_receipts WHERE account=$1 AND request=$2 AND hold_token=$3 AND payload=$4)
            OR EXISTS (SELECT 1 FROM relay_pending_charges WHERE account=$1 AND request=$2 AND hold_token=$3 AND payload=$4)
            OR EXISTS (SELECT 1 FROM hold_settlement_contexts WHERE account=$1 AND request=$2 AND resolved_amount=$5)))")
            .bind(&key.0.0).bind(&key.1.0).bind(&key.2.0).bind(payload)
            .bind(i64::try_from(money.minor_units).map_err(|_|sqlx::Error::RowNotFound)?).fetch_one(pool).await?;
            handed += usize::from(ok);
        }
        Ok((handed, keys.len() - handed))
    }
    fn check_open(open: bool) -> PRes<()> {
        let err = || PostgresError::Database(Box::new(sqlx::Error::PoolClosed));
        open.then_some(())
            .ok_or_else(|| WalletError::Storage(err()))
    }
    fn check(&self) -> PRes<()> {
        let live = self
            .lease
            .as_ref()
            .is_none_or(|l| l.load(Ordering::Acquire));
        Self::check_open(live)
    }
}
impl<C: Clock + Send + Sync> PersistingWallet<C> {
    pub(crate) async fn confirm_local_delivery(
        &self,
        key: &PendingKey,
        amount: Money,
        basis: &PricingBasis,
        counts: [i64; 3],
    ) -> PRes<()> {
        self.check()?;
        let pool = self
            .receipts
            .as_ref()
            .ok_or(WalletError::Storage(PostgresError::UnknownEntry))?;
        receipt::stage_local(pool, key, amount, basis, counts).await?;
        self.check()
    }

    pub(crate) async fn confirm_delivery(
        &self,
        a: &AccountId,
        r: &RequestId,
        h: &HoldId,
        amount: Money,
        basis: &PricingBasis,
        counts: Option<[i64; 3]>,
    ) -> PRes<()> {
        self.check()?;
        let pool = self
            .receipts
            .as_ref()
            .ok_or(WalletError::Storage(PostgresError::UnknownEntry))?;
        let key = (a.clone(), r.clone(), h.clone());
        if let Err(err) = receipt::stage(pool, &key, amount, basis, counts).await {
            if counts.is_some() && matches!(&err, WalletError::Storage(_)) {
                self.pending
                    .record(&self.active.1, &key, amount, basis, counts);
            }
            return Err(err);
        }
        self.check()
    }
    async fn write(&self, k: &PendingKey, amt: Money, b: &PricingBasis) -> PRes<()> {
        self.check()?;
        let raw = &self.active.0;
        let ctx = raw.record_hold_settlement(&k.0, &k.1, &k.2, amt, b).await?;
        self.check()?;
        if let Some(pool) = &self.receipts {
            if ctx.resolved_amount != Some(amt) || ctx.basis != *b {
                self.pending.finish(k);
                return Err(WalletError::Storage(PostgresError::UnknownEntry));
            }
            receipt::transferred(pool, k)
                .await
                .map_err(|err| WalletError::Storage(PostgresError::Database(Box::new(err))))?;
        }
        let amt = ctx.resolved_amount.unwrap_or(amt);
        raw.settle(&k.0, &k.1, &k.2, amt, &ctx.basis).await
    }
    fn complete<R: Report>(&self, key: &PendingKey, result: &PRes<()>, report: &R) {
        match result {
            Ok(()) => self.pending.finish(key),
            Err(WalletError::Rejected(rej)) if is_permanent_rejection(*rej) => {
                let d = format!("pending_permanent:{rej:?}");
                report.fault(&pending_fault_event(key, &d));
                self.pending.finish(key);
            }
            Err(_) => {}
        }
    }
    /// 重试当前待补结记录；永久拒绝报告后移除。
    pub async fn retry<R: Report>(&self, report: &R) {
        for key in self.pending.keys() {
            let _serial = self.serial.lock().await;
            if self.check().is_err() {
                break;
            }
            if let Some((amount, basis, counts)) = self.pending.get(&key) {
                let result = async {
                    if let Some(pool) = &self.receipts {
                        receipt::stage(pool, &key, amount, &basis, counts).await?;
                    }
                    self.write(&key, amount, &basis).await
                }
                .await;
                self.complete(&key, &result, report);
            }
        }
    }
}
impl<C: Clock + Send + Sync> Wallet for PersistingWallet<C> {
    type Error = PostgresError;
    fwd_w!(self.active;
        balance(a: &AccountId, c: Currency) -> SignedMoney;
        held(a: &AccountId, r: &RequestId) -> Money;
        spent(k: &KeyId, c: Currency, s: UnixMillis) -> Money;
        open_holds_created_before(cutoff: UnixMillis) -> Vec<PendingHold>;
    );
    async fn hold(
        &self,
        a: &AccountId,
        r: &RequestId,
        k: &KeyId,
        cap: Option<KeyCap>,
        amount: Money,
    ) -> PRes<HoldId> {
        self.check()?;
        let mut permit = match &self.tasks {
            Some(tasks) => {
                let permit = tasks
                    .begin_hold(a, r)
                    .map_err(|()| WalletError::Rejected(BillingRejection::DuplicateRequest))?;
                Self::check_open(permit.is_some())?;
                permit
            }
            None => None,
        };
        if let (Some(permit), Some(pool)) = (&mut permit, &self.receipts) {
            permit.3 = Some(Box::new(Probe::begin(pool, a, r, k, amount).await?));
        }
        self.active
            .hold_with_permit(a, r, k, (cap, amount), permit, |e| {
                quota_rejection(e).is_some()
            })
            .await
    }
    async fn release(&self, a: &AccountId, r: &RequestId, h: &HoldId) -> PRes<()> {
        self.check()?;
        if let Some(pool) = &self.receipts {
            receipt::mark_release(pool, a, r, h, false).await?;
            self.check()?;
        }
        self.active.release(a, r, h).await
    }
    fn settle(
        &self,
        a: &AccountId,
        r: &RequestId,
        h: &HoldId,
        amount: Money,
        basis: &PricingBasis,
    ) -> impl Future<Output = PRes<()>> + Send {
        let key = (a.clone(), r.clone(), h.clone());
        let (amt, bas, counts) = self
            .pending
            .record(&self.active.1, &key, amount, basis, None);
        async move {
            self.check()?;
            if let Some(pool) = &self.receipts {
                receipt::stage(pool, &key, amt, &bas, counts).await?;
            }
            let _serial = self.serial.lock().await;
            let result = self.write(&key, amt, &bas).await;
            if result.is_ok() {
                self.pending.finish(&key);
            }
            result
        }
    }
}
const fn is_permanent_rejection(rejection: BillingRejection) -> bool {
    match rejection {
        Ar
        | As
        | BillingRejection::HoldMismatch
        | BillingRejection::HoldNotFound
        | BillingRejection::CurrencyMismatch
        | BillingRejection::UnsupportedCurrency
        | BillingRejection::Overflow
        | BillingRejection::Unbalanced => true,
        BillingRejection::OverdraftLimitExceeded
        | BillingRejection::InsufficientBalance
        | BillingRejection::LimitExceeded
        | BillingRejection::DuplicateRequest
        | _ => false,
    }
}
type PRes<T> = WRes<T, PostgresError>;
type Ph = PendingHold;
type Riu = ReleaseIfUnreadable;
type OptRec<B> = PRes<(Option<Money>, B)>;
type Rec<B> = Option<(Ph, Money, B)>;
struct ScanAcc<'a, R>(&'a mut ScanReport, &'a R);
impl<R: Report> ScanAcc<'_, R> {
    fn keep(&mut self, alert: ScanAlert) {
        self.0.kept_pending += 1;
        dispatch_alert(&alert, self.1);
        self.0.alerts.push(alert);
    }
    fn lk_fail(&mut self, pending: Ph, e: impl fmt::Debug) {
        let detail = format!("{e:?}");
        self.keep(ScanAlert::LookupFailed { pending, detail });
    }
    fn st_fail(&mut self, pending: Ph, amount: Money, overdue_24h: bool, e: impl fmt::Debug) {
        self.keep(ScanAlert::SettleFailed {
            pending,
            amount,
            detail: format!("{e:?}"),
            overdue_24h,
        });
    }
    fn apply_settle(&mut self, pending: Ph, amount: Money, overdue_24h: bool, res: PRes<()>) {
        use BillingRejection::OverdraftLimitExceeded as Ode;
        match res {
            Ok(()) => self.0.settled += 1,
            Err(WalletError::Rejected(Ar | As)) => self.0.already_finalized += 1,
            Err(WalletError::Rejected(Ode)) => self.keep(ScanAlert::SettleOverdraftExceeded {
                pending,
                amount,
                overdue_24h,
            }),
            Err(e) => self.st_fail(pending, amount, overdue_24h, e),
        }
    }
    fn apply_release(&mut self, pending: Ph, exp: Option<UnixMillis>, res: PRes<Riu>) {
        match (res, exp) {
            (Ok(Riu::Released), None) => self.0.released_zero_usage += 1,
            (Ok(Riu::Released), Some(released_at)) => {
                self.0.released_expired += 1;
                let a = ScanAlert::ExpiredReleased {
                    pending,
                    released_at,
                };
                dispatch_alert(&a, self.1);
                self.0.alerts.push(a);
            }
            (Ok(Riu::AlreadyResolved), _) => self.0.kept_pending += 1,
            (Ok(Riu::AlreadyFinalized), _) => self.0.already_finalized += 1,
            (Err(e), _) => {
                let detail = format!("{e:?}");
                self.keep(ScanAlert::ReleaseFailed { pending, detail });
            }
        }
    }
    fn apply_record<B>(&mut self, ph: Ph, amt: Money, od: bool, res: OptRec<B>) -> Rec<B> {
        match res {
            Ok((Some(money), bas)) => return Some((ph, money, bas)),
            Ok((None, _)) => self.0.kept_pending += 1,
            Err(WalletError::Rejected(Ar | As)) => self.0.already_finalized += 1,
            Err(err) => self.st_fail(ph, amt, od, err),
        }
        None
    }
}
/// 在单实例租约围栏下按固定周期（默认 `DEFAULT_SCAN_INTERVAL` = 10 分钟）驱动挂起冻结扫描，收到关闭信号后立即退出。
#[must_use]
pub fn spawn_hold_scanner<
    C: Clock + Send + Sync + 'static,
    R: Report + Send + Sync + 'static,
    F: Future + Send + 'static,
>(
    wallet: FencedWallet<C>,
    active: ActiveHolds,
    clock: C,
    report: R,
    iv: Duration,
    stop: F,
) -> JoinHandle<()> {
    tokio::spawn(async move {
        let mut tick = tokio::time::interval(iv.max(Duration::from_millis(1)));
        tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        let mut stop = pin!(stop);
        loop {
            tokio::select! {
                biased;
                _ = &mut stop => break,
                _ = tick.tick() => {}
            }
            let scan = scan_holds_once(&wallet, &active, clock.now(), &report);
            tokio::select! {
                biased;
                _ = &mut stop => break,
                result = scan => {
                    if let Err(err) = result {
                        let detail = format!("hold_scanner_failed:{err:?}");
                        emit_fault(&report, Stage::Settle, None, detail);
                    }
                }
            }
        }
    })
}
fn dispatch_alert<R: Report>(alert: &ScanAlert, report: &R) {
    use ScanAlert as Sa;
    let (st, rl) = (Stage::Settle, Stage::Release);
    let od_msg = |tag, am: &Money, ov| format!("{tag}:{}:overdue={ov}", am.minor_units);
    let (stage, ph, detail) = match alert {
        Sa::ExpiredReleased {
            pending,
            released_at,
        } => {
            return report.hold_expired_released(&HoldExpiredReleased {
                request: pending.request.clone(),
                account: pending.account.clone(),
                key: pending.key.clone(),
                hold: pending.hold.clone(),
                held: pending.amount,
                created_at: pending.created_at,
                released_at: *released_at,
            });
        }
        Sa::SettleOverdraftExceeded {
            pending: ph,
            amount: am,
            overdue_24h: ov,
        } => (st, ph, od_msg("overdraft", am, *ov)),
        Sa::SettleFailed {
            pending: ph,
            amount: am,
            detail: dt,
            overdue_24h: ov,
        } => (st, ph, format!("{}:{dt}", od_msg("settle", am, *ov))),
        Sa::LookupFailed { pending, detail } => (st, pending, format!("lookup:{detail}")),
        Sa::ReleaseFailed { pending, detail } => (rl, pending, format!("release:{detail}")),
    };
    emit_fault(report, stage, Some(ph), detail);
}
#[cfg(test)]
mod tests {
    use crate::fixtures::{self, usd};
    use billing::ports::Funding;
    use billing_memory::{ManualClock, MemoryWallet};

    use relay_gateway::{ChannelFailed, MeterFailed, Shortfall, UsageUnreadableRatio};
    use runtime::events::{SettlementCapped, UsageUnreadable};

    #[allow(
        clippy::wildcard_imports,
        reason = "unit tests exercise private module helpers"
    )]
    use super::*;

    #[derive(Default)]
    struct Sink(Mutex<Vec<HoldExpiredReleased>>, Mutex<Vec<Fault>>);
    impl Report for Sink {
        fn usage_unreadable(&self, _: &UsageUnreadable) {}
        fn usage_unreadable_ratio(&self, _: &UsageUnreadableRatio) {}
        fn settlement_capped(&self, _: &SettlementCapped, _: Shortfall) {}
        fn meter_failed(&self, _: &MeterFailed) {}
        fn channel_failed(&self, _: &ChannelFailed) {}
        fn fault(&self, e: &Fault) {
            self.1.lock().unwrap().push(e.clone());
        }
        fn hold_expired_released(&self, e: &HoldExpiredReleased) {
            self.0.lock().unwrap().push(e.clone());
        }
    }
    #[test]
    fn initial_lease_gets_the_full_ttl_and_renewal_reserves_one_operation() {
        let start = Instant::now();
        let ms = Duration::from_millis;
        let ttl = ms(600);
        assert_eq!(lease_expiry(start, ttl), start + ms(600));
        assert_eq!(lease_expiry(start, Duration::ZERO), start);
        assert_eq!(lease_expiry(start, Duration::MAX), start);
        let (unavailable, _, _, _, _) = renew_shift(start, Duration::MAX);
        assert!(unavailable <= start);
        let renewed = start + ms(200);
        let (deadline, next, _, limit, retry) = renew_shift(renewed, ttl);
        assert_eq!(deadline, start + ms(680));
        assert_eq!(next, start + ms(400));
        assert_eq!(limit, ms(120));
        assert_eq!(retry, start + ms(260));
    }
    #[tokio::test]
    async fn instance_lock_and_active_wallet_work() {
        let (alive, (tx, mut rx)) = (Arc::new(AtomicBool::new(true)), oneshot::channel());
        let url = "postgres://user:secret@127.0.0.1/u";
        let pool = sqlx::PgPool::connect_lazy(url).unwrap();
        let pools = Arc::new(Mutex::new(vec![pool.clone()]));
        let taken = std::mem::take(&mut *lock_m(&pools));
        assert!(taken.len() == 1 && lock_m(&pools).is_empty());
        assert!(lease_ok(true, true) && alive_ok(&alive, 1).is_ok());
        assert!(!lease_ok(true, false) && !lease_ok(false, true));
        let meta = LeaseMeta(pool, String::from(url), String::new(), String::new(), 0);
        let (al, sl) = (Arc::clone(&alive), Arc::default());
        let (_, lost) = watch::channel(false);
        let lock = InstanceLock(meta, al, sl, pools, Some(tx), None, lost);
        assert_eq!(format!("{lock:?}"), "InstanceLock(..)");
        drop(lock);
        assert!(alive_ok(&alive, 1).is_err() && rx.try_recv().is_ok());
        let (t0, ms) = (Instant::now(), Duration::from_millis);
        let (d1, n0, p, op, r0) = renew_shift(t0, ms(600));
        assert_eq!((p, op, r0), (ms(200), ms(120), t0 + ms(60)));
        assert_eq!((d1, n0), (t0 + ms(480), t0 + p));
        assert_eq!(renew_shift(t0, Duration::from_secs(60)).3.as_secs(), 5);
        assert!(schema_lock_key("s1") != schema_lock_key("s2") && short_hex("a").len() == 16);
        assert_ne!(short_hex("a"), short_hex("b"));
        let (active, cur) = (ActiveHolds::default(), Currency::Usd);
        let mem = Arc::new(MemoryWallet::new(ManualClock::new(fixtures::at(1))));
        let (a, k) = (fixtures::account("a"), fixtures::key("k"));
        let [r1, r2, r3, r4] = ["r1", "r2", "r3", "r4"].map(fixtures::request);
        mem.open_account(&a, cur).await.unwrap();
        assert!(mem
            .credit(&a, &fixtures::credit("c"), usd(50))
            .await
            .is_ok());
        let aw = ActiveWallet(mem, active.clone());
        let h1 = aw.hold(&a, &r1, &k, None, usd(10)).await.unwrap();
        assert!(!active.contains(&a, &r1) && aw.release(&a, &r1, &h1).await.is_ok());
        scope_active_hold(async {
            assert!(aw.hold(&a, &r2, &k, None, usd(10)).await.is_ok() && active.contains(&a, &r2));
        })
        .await;
        assert!(!active.contains(&a, &r2));
        let (h3, guard) = scope_active_hold(async {
            let hd = aw.hold(&a, &r3, &k, None, usd(10)).await.unwrap();
            assert!(active.contains(&a, &r3));
            (hd, take_pending_hold_guard())
        })
        .await;
        assert_eq!(aw.balance(&a, cur).await.unwrap().minor_units, 30);
        assert!(
            guard.is_some() && active.contains(&a, &r3) && aw.release(&a, &r3, &h3).await.is_ok()
        );
        drop(guard);
        assert!(!active.contains(&a, &r3));
        assert!(aw.hold(&a, &r4, &k, None, usd(99)).await.is_err() && !active.contains(&a, &r4));
    }
    #[test]
    fn active_holds_refcount_and_dispatch_alert_work() {
        use BillingRejection as Br;
        let active = ActiveHolds::default();
        let (acc, req) = (fixtures::account("a"), fixtures::request("r"));
        assert!(!active.contains(&acc, &req));
        active.insert(acc.clone(), req.clone());
        active.insert(acc.clone(), req.clone());
        active.remove(&acc, &req);
        assert!(active.contains(&acc, &req));
        active.remove(&acc, &req);
        active.remove(&acc, &req);
        assert!(!active.contains(&acc, &req));
        let ph = fixtures::pending(
            fixtures::hold("h-1"),
            acc,
            req,
            fixtures::key("k-1"),
            usd(10),
            fixtures::at(1),
        );
        assert!(!is_overdue_24h(EXPIRE_AGE_MILLIS) && is_overdue_24h(EXPIRE_AGE_MILLIS + 1));
        let (st, mk, amt, rej) = (Stage::Settle, || ph.clone(), usd(5), WalletError::Rejected);
        let (mut rep, sink) = (ScanReport::default(), Sink::default());
        let mut sc = ScanAcc(&mut rep, &sink);
        let se = || WalletError::Storage(PostgresError::UnknownEntry);
        sc.apply_release(mk(), Some(fixtures::at(99)), Ok(Riu::Released));
        sc.lk_fail(mk(), "boom");
        sc.apply_settle(mk(), usd(50), true, Err(rej(Br::OverdraftLimitExceeded)));
        sc.apply_settle(mk(), usd(60), false, Err(se()));
        sc.apply_release(mk(), None, Err(se()));
        sc.apply_settle(mk(), amt, false, Err(rej(Br::AlreadySettled)));
        sc.apply_release(mk(), None, Ok(Riu::AlreadyResolved));
        sc.apply_release(mk(), None, Ok(Riu::AlreadyFinalized));
        let rec = |sc: &mut ScanAcc<'_, Sink>, x| sc.apply_record(mk(), amt, false, x).is_some();
        assert!(rec(&mut sc, Ok((Some(amt), ()))) && !rec(&mut sc, Ok((None, ()))));
        assert!(!rec(&mut sc, Err(rej(Br::AlreadyReleased))) && !rec(&mut sc, Err(se())));
        let (exp, fl) = (sink.0.lock().unwrap(), sink.1.lock().unwrap());
        let r = &rep;
        let cnt = (r.released_expired, r.already_finalized, r.kept_pending);
        assert_eq!((cnt, rep.alerts.len(), exp.len()), ((1, 3, 7), 6, 1));
        assert_eq!((exp[0].hold.0.as_str(), exp[0].released_at.0), ("h-1", 99));
        let got: Vec<(Stage, &str)> = fl.iter().map(|f| (f.stage, f.detail.as_str())).collect();
        let want = [
            (st, "lookup:\"boom\""),
            (st, "overdraft:50:overdue=true"),
            (st, "settle:60:overdue=false:Storage(UnknownEntry)"),
            (Stage::Release, "release:Storage(UnknownEntry)"),
            (st, "settle:5:overdue=false:Storage(UnknownEntry)"),
        ];
        assert_eq!(got, want);
    }

    #[tokio::test]
    async fn suspend_preserves_storage_errors_and_marks_only_matching_dispatches() {
        let Some(url) = std::env::var("DATABASE_URL").ok().filter(|u| !u.is_empty()) else {
            assert!(std::env::var_os("CI").is_none(), "DATABASE_URL required");
            return;
        };
        let admin = sqlx::PgPool::connect(&url).await.unwrap();
        let schema = format!("relay_suspend_{}", std::process::id());
        let ddl = |s: String| sqlx::query(sqlx::AssertSqlSafe(s)).execute(&admin);
        ddl(format!("CREATE SCHEMA {schema}")).await.unwrap();
        let sep = if url.contains('?') { '&' } else { '?' };
        let scoped = format!("{url}{sep}options=-c%20search_path%3D{schema}");
        let acquired = InstanceLock::try_acquire(&scoped, Duration::from_secs(60));
        let lease = acquired.await.unwrap().unwrap();
        let fenced = lease.connect_wallet().await.unwrap();
        let raw = fenced.wallet();
        let pool = &fenced.3;
        let acc = fixtures::account("suspend-account");
        let req = fixtures::request("suspend-request");
        let (basis, key) = (fixtures::hold_basis(), fixtures::key("key"));
        raw.open_account(&acc, Currency::Usd).await.unwrap();
        raw.credit(&acc, &fixtures::credit("fund"), usd(50))
            .await
            .unwrap();
        let hold = raw.hold(&acc, &req, &key, None, usd(20)).await.unwrap();
        for sql in [
            "CREATE FUNCTION fail_basis() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN RAISE EXCEPTION 'basis failed'; END; $$",
            "CREATE TRIGGER fail_basis BEFORE INSERT ON hold_settlement_contexts FOR EACH ROW EXECUTE FUNCTION fail_basis()",
        ] {
            sqlx::query(sql).execute(pool).await.unwrap();
        }
        let active = ActiveHolds::default();
        let plain = PersistingWallet::new(raw, active.clone());
        let wallet = PersistingWallet::fenced(&fenced, active);
        assert!(matches!(
            plain.suspend(&acc, &req, &hold, &basis).await,
            Err(WalletError::Storage(PostgresError::Database(_)))
        ));
        assert!(matches!(
            wallet.suspend(&acc, &req, &hold, &basis).await,
            Err(WalletError::Storage(PostgresError::UnknownEntry))
        ));
        sqlx::query("INSERT INTO relay_dispatches(account,request,hold_token,channel,upstream_model,endpoint_hash,quote)
                VALUES ($1,$2,$3,'ch-1','gpt',decode('00','hex'),$4)")
            .bind(&acc.0).bind(&req.0).bind(&hold.0)
            .bind(receipt::encode(None, &basis).unwrap()).execute(pool).await.unwrap();
        let suspended = wallet.suspend(&acc, &req, &hold, &basis).await;
        assert!(suspended.unwrap());
        let marked = sqlx::query_scalar::<_, bool>("SELECT unreadable FROM relay_dispatches");
        assert!(marked.fetch_one(pool).await.unwrap());
        lease.release().await;
        ddl(format!("DROP SCHEMA {schema} CASCADE")).await.unwrap();
    }

    #[tokio::test]
    async fn settle_cancelled_while_waiting_for_lock_keeps_pending_record() {
        let pool = sqlx::PgPool::connect_lazy("postgres://user:secret@127.0.0.1/u").unwrap();
        let active = ActiveHolds::default();
        let raw = Arc::new(PostgresWallet::new(pool, SystemClock));
        let wallet = PersistingWallet::new(raw, active.clone());
        let (acc, req) = (fixtures::account("a-lock"), fixtures::request("r-lock"));
        let hold = fixtures::hold("h-lock");
        let basis = fixtures::hold_basis();
        let guard = wallet.serial.lock().await;
        let t = Duration::from_millis(20);
        let c1 = tokio::time::timeout(t, wallet.settle(&acc, &req, &hold, usd(42), &basis)).await;
        let c2 = tokio::time::timeout(t, wallet.settle(&acc, &req, &hold, usd(99), &basis)).await;
        assert!(
            c1.is_err()
                && c2.is_err()
                && wallet.pending().len() == 1
                && active.contains(&acc, &req)
        );
        let sink = Sink::default();
        wallet.pending().report_unfinished(&sink);
        let sealed = Arc::new(Sink::default());
        wallet.pending().seal_unfinished(&sealed);
        let (r2, h2) = (fixtures::request("r-late"), fixtures::hold("h-late"));
        let c3 = tokio::time::timeout(t, wallet.settle(&acc, &r2, &h2, usd(17), &basis)).await;
        let c4 = tokio::time::timeout(t, wallet.settle(&acc, &r2, &h2, usd(88), &basis)).await;
        assert!(c3.is_err() && c4.is_err() && wallet.pending().len() == 2);
        drop(guard);
        let fl = sink.1.lock().unwrap();
        assert_eq!(fl.len(), 1);
        assert_eq!(
            (fl[0].stage, fl[0].account.as_ref(), fl[0].request.as_ref()),
            (Stage::Settle, Some(&acc), Some(&req))
        );
        assert_eq!(fl[0].detail, "reason=pending_unfinished:42 hold=h-lock");
        let sfl = sealed.1.lock().unwrap();
        assert_eq!(sfl.len(), 2);
        assert_eq!(sfl[0].detail, "reason=pending_unfinished:42 hold=h-lock");
        assert_eq!(sfl[1].detail, "reason=pending_unfinished:17 hold=h-late");
    }

    #[test]
    fn permanent_rejection_classification_matches_retryability() {
        for rej in [
            BillingRejection::AlreadySettled,
            BillingRejection::AlreadyReleased,
            BillingRejection::HoldMismatch,
            BillingRejection::HoldNotFound,
            BillingRejection::CurrencyMismatch,
            BillingRejection::UnsupportedCurrency,
            BillingRejection::Overflow,
            BillingRejection::Unbalanced,
        ] {
            assert!(is_permanent_rejection(rej), "{rej:?} should be permanent");
        }
        for rej in [
            BillingRejection::OverdraftLimitExceeded,
            BillingRejection::InsufficientBalance,
            BillingRejection::LimitExceeded,
            BillingRejection::DuplicateRequest,
        ] {
            assert!(!is_permanent_rejection(rej), "{rej:?} should be retryable");
        }
    }
}
