//! 计费装配：连接 Postgres、执行 billing 的迁移，把 `PostgresWallet` 交给网关服务做冻结、结算、释放和开户入账。

use std::fmt::{self, Write as _};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};
use std::{cell::RefCell, collections::HashMap, future::Future, pin::pin, str::FromStr as _};

use billing::errors::{BillingRejection, WalletError};
use billing::model::{HoldId, KeyCap, PendingHold, PricingBasis};
use billing::ports::Wallet;
use billing_postgres::{
    HoldUsageLookup, NoExternalUsageLookup, PostgresError, PostgresWallet, ReleaseIfUnreadable,
    ScanAlert, ScanReport, EXPIRE_AGE_MILLIS, SETTLE_AGE_MILLIS,
};
use kernel::model::{AccountId, Currency, KeyId, Money, RequestId, SignedMoney, UnixMillis};
use kernel::ports::Clock;
use runtime::events::{Fault, HoldExpiredReleased, Stage};
use runtime::ports::Report;
use sha2::{Digest as _, Sha256};
use tokio::sync::{oneshot, watch};
use tokio::task::JoinHandle;

fn lock_m<T>(m: &Mutex<T>) -> MutexGuard<'_, T> {
    m.lock().unwrap_or_else(PoisonError::into_inner)
}
type HoldCounts = Arc<Mutex<HashMap<(AccountId, RequestId), usize>>>;
type TaskMap = Mutex<(
    bool,
    HashMap<u64, tokio::task::AbortHandle>,
    Option<LeaseGuard>,
)>;
#[derive(Debug, Default)]
struct TaskTracker(AtomicU64, TaskMap, tokio::sync::Notify);
/// 进程内正在执行上游转发的未结束冻结集合（按引用计数跟踪并发调用），避免管理接口或扫描器误释处理中的请求。
#[derive(Debug, Clone, Default)]
pub struct ActiveHolds(HoldCounts, Arc<TaskTracker>);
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
    /// 将后台转发任务准入直接绑定到单实例租约围栏：租约失效后即使停机排空尚未调用 [`Self::abort_all`] 也立即拒绝派生并在启动前复核。
    pub fn bind_lease(&self, lease: LeaseGuard) {
        lock_m(&self.1 .1).2 = Some(lease);
    }
    /// 在当前追踪器下派生后台任务（若已关闭准入或绑定租约已失效则直接丢弃）。
    pub fn spawn<F: Future<Output = ()> + Send + 'static>(&self, task: F) {
        let mut g = lock_m(&self.1 .1);
        if g.0 || g.2.as_ref().is_some_and(|l| !l.is_valid()) {
            return;
        }
        let id = self.1 .0.fetch_add(1, Ordering::Relaxed);
        let (mut run, lg) = ((Some(task), TaskDone(Arc::clone(&self.1), id)), g.2.clone());
        let h = tokio::spawn(async move {
            if lg.as_ref().is_none_or(LeaseGuard::is_valid) {
                if let Some(t) = run.0.take() {
                    t.await;
                }
            }
            drop(run);
        });
        g.1.insert(id, h.abort_handle());
    }
    /// 关闭后台转发任务准入并中止所有仍在运行的转发任务。
    pub fn abort_all(&self) {
        let hs: Vec<_> = {
            let mut g = lock_m(&self.1 .1);
            g.0 = true;
            g.1.values().cloned().collect()
        };
        for h in hs {
            h.abort();
        }
    }
    /// 等待所有受追踪的后台转发任务退出。
    pub async fn drain(&self) {
        loop {
            let mut n = pin!(self.1 .2.notified());
            n.as_mut().enable();
            if lock_m(&self.1 .1).1.is_empty() {
                return;
            }
            n.await;
        }
    }
}
struct TaskDone(Arc<TaskTracker>, u64);
impl Drop for TaskDone {
    fn drop(&mut self) {
        let mut g = lock_m(&self.0 .1);
        g.1.remove(&self.1);
        if g.1.is_empty() {
            self.0 .2.notify_waiters();
        }
    }
}
pub(crate) struct ActiveGuard(pub(crate) ActiveHolds, AccountId, RequestId);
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
impl<W> Clone for ActiveWallet<W> {
    fn clone(&self) -> Self {
        Self(Arc::clone(&self.0), self.1.clone())
    }
}
impl<W> fmt::Debug for ActiveWallet<W> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("TrackedWallet(..)")
    }
}
impl<W> ActiveWallet<W> {
    /// 创建带进程内活跃冻结追踪的钱包包装器。
    #[must_use]
    pub const fn new(wallet: Arc<W>, active: ActiveHolds) -> Self {
        Self(wallet, active)
    }
}
macro_rules! fwd_w {
    ($($m:ident($($a:ident: $t:ty),*) -> $r:ty;)*) => {
        $(fn $m(&self, $($a: $t),*) -> impl Future<Output = WRes<$r, Self::Error>> + Send { self.0.$m($($a),*) })*
    };
}
impl<W: Wallet<Error: Send> + Send + Sync> Wallet for ActiveWallet<W> {
    type Error = W::Error;
    fwd_w!(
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
        self.1.insert(a.clone(), r.clone());
        let g = ActiveGuard(self.1.clone(), a.clone(), r.clone());
        let id = self.0.hold(a, r, k, cap, amt).await?;
        let _ = PENDING_HOLD.try_with(|s| *s.borrow_mut() = Some(g));
        Ok(id)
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
/// # Errors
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
const FENCE_OWN_SQL: &str = "SELECT pg_terminate_backend(pid) FROM pg_stat_activity WHERE datname = current_database() AND pid <> pg_backend_pid() AND application_name = $1";
const OWN_ALIVE_SQL: &str = "SELECT EXISTS(SELECT 1 FROM pg_stat_activity WHERE datname = current_database() AND pid <> pg_backend_pid() AND application_name = $1)";
const RENEW_LEASE_SQL: &str = "UPDATE relay_instance_lease SET expires_at = clock_timestamp() + make_interval(secs => $2) WHERE id = 1 AND holder = $1 AND expires_at > clock_timestamp()";
const RELEASE_LEASE_SQL: &str = "DELETE FROM relay_instance_lease WHERE id = 1 AND holder = $1 RETURNING (expires_at > clock_timestamp())";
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
fn spool_tag_for(url: &str, db_override: Option<&str>, schema: &str) -> String {
    use sqlx::ConnectOptions as _;
    let Ok(opts) = sqlx::postgres::PgConnectOptions::from_str(url) else {
        return short_hex(&serde_json::to_string(&(url, schema)).unwrap_or_default());
    };
    let host = opts.get_host();
    let uds = opts
        .get_socket()
        .map(|p| p.to_string_lossy().into_owned())
        .or_else(|| host.starts_with('/').then(|| host.to_owned()));
    let (net_host, sock, ha) = if let Some(s) = uds {
        ("", s, String::new())
    } else {
        let ha = opts
            .clone()
            .host("h")
            .username("u")
            .password("")
            .to_url_lossy()
            .query_pairs()
            .find_map(|(k, v)| (k == "hostaddr").then(|| v.into_owned()))
            .unwrap_or_default();
        (host, String::new(), ha)
    };
    let db = db_override
        .or_else(|| opts.get_database())
        .unwrap_or_else(|| opts.get_username());
    let tup = (net_host, opts.get_port(), sock, ha, db, schema);
    short_hex(&serde_json::to_string(&tup).unwrap_or_default())
}
/// 返回按数据库连接目标与实际生效 schema（剔除账号密码）生成的脱敏短标识，用于隔离本地待补结持久化目录。
#[must_use]
pub fn spool_tag(url: &str, schema: &str) -> String {
    spool_tag_for(url, None, schema)
}
const fn ddl_lock_key(k: i64) -> i64 {
    k.wrapping_add(1)
}
const fn lease_ok(held: bool, local: bool) -> bool {
    held && local
}
fn renew_timings(ttl: Duration) -> (Duration, Duration) {
    (ttl / 3, (ttl / 5).min(Duration::from_secs(5)))
}
fn take_pools(pools: &Mutex<Vec<sqlx::PgPool>>) -> Vec<sqlx::PgPool> {
    std::mem::take(&mut *lock_m(pools))
}
fn stmt_timeout_ms(limit: Duration) -> String {
    let d = (limit / 2).max(Duration::from_millis(25));
    d.as_millis().to_string()
}
fn retry_pause(op_limit: Duration) -> Duration {
    (op_limit / 2).max(Duration::from_millis(20))
}
fn is_before(now: Instant, deadline: Instant) -> bool {
    now < deadline
}
const fn cleanup_ok(lost: bool, fenced: bool, del: Result<bool, ()>) -> bool {
    match del {
        Ok(true) => fenced,
        Ok(false) => fenced && lost,
        Err(()) => false,
    }
}
fn fence_res(ok: bool) -> Result<(), BillingError> {
    ok.then_some(())
        .ok_or_else(|| conn_err(sqlx::Error::PoolTimedOut))
}
async fn join_lock(task: Option<LockTask>) -> Result<(), BillingError> {
    let Some(h) = task else { return Ok(()) };
    h.await
        .unwrap_or_else(|_| Err(conn_err(sqlx::Error::PoolClosed)))
}
fn guard_ok<T>(g: &LeaseGuard, v: T) -> Result<T, sqlx::Error> {
    use sqlx::Error::PoolClosed;
    g.is_valid().then_some(v).ok_or(PoolClosed)
}
const G_ACT: u8 = 0;
const G_STOP: u8 = 1;
const G_LOST: u8 = 2;
/// 单实例租约的本地有效性围栏：一旦主动释放、续约失败或超过本地安全截止时间即不可逆失效，失锁时唤醒等待方。
#[derive(Clone)]
pub struct LeaseGuard(Arc<(Mutex<(u8, Instant)>, tokio::sync::Notify)>);
impl fmt::Debug for LeaseGuard {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("LeaseGuard(..)")
    }
}
impl LeaseGuard {
    fn new(deadline: Instant) -> Self {
        let s = (Mutex::new((G_ACT, deadline)), tokio::sync::Notify::new());
        Self(Arc::new(s))
    }
    fn alive(&self, g: &mut (u8, Instant)) -> bool {
        if g.0 == G_ACT && !is_before(Instant::now(), g.1) {
            g.0 = G_LOST;
            self.0 .1.notify_waiters();
        }
        g.0 == G_ACT
    }
    /// 判断本实例当前是否仍持有有效租约且未到达本地安全截止时间（超期后不可逆失效）。
    #[must_use]
    pub fn is_valid(&self) -> bool {
        self.alive(&mut lock_m(&self.0 .0))
    }
    fn extend(&self, next: Instant) -> bool {
        let mut g = lock_m(&self.0 .0);
        if !self.alive(&mut g) {
            return false;
        }
        g.1 = g.1.max(next);
        true
    }
    fn mark_lost(&self) {
        let mut g = lock_m(&self.0 .0);
        if g.0 != G_LOST {
            g.0 = G_LOST;
            self.0 .1.notify_waiters();
        }
    }
    fn is_stopped(&self) -> bool {
        lock_m(&self.0 .0).0 == G_STOP
    }
    fn mark_stopped(&self) -> bool {
        let mut g = lock_m(&self.0 .0);
        if self.alive(&mut g) {
            g.0 = G_STOP;
        }
        g.0 == G_LOST
    }
    /// 等待租约进入失锁或本地安全截止时间到期状态（用于失锁瞬间立即开始停收与排空）。
    pub async fn wait_lost(&self) {
        loop {
            let mut n = pin!(self.0 .1.notified());
            n.as_mut().enable();
            let wait = {
                let mut g = lock_m(&self.0 .0);
                if self.alive(&mut g) {
                    Some(g.1.saturating_duration_since(Instant::now()))
                } else if g.0 == G_STOP {
                    None
                } else {
                    return;
                }
            };
            match wait {
                Some(rem) => tokio::select! { () = n => {} () = tokio::time::sleep(rem) => {} },
                None => n.await,
            }
        }
    }
}
const fn conn_err(e: sqlx::Error) -> BillingError {
    BillingError::Connect(e)
}
async fn exec_tx(tx: &mut PgTx<'_>, sql: &'static str) -> Result<(), BillingError> {
    let q = sqlx::query(sql);
    let _ = q.execute(&mut **tx).await.map_err(conn_err)?;
    Ok(())
}
async fn lock_schema_tx(pool: &sqlx::PgPool, key: i64) -> Result<PgTx<'_>, BillingError> {
    let mut tx = pool.begin().await.map_err(conn_err)?;
    let q = sqlx::query("SELECT pg_advisory_xact_lock($1)").bind(key);
    let _ = q.execute(&mut *tx).await.map_err(conn_err)?;
    Ok(tx)
}
async fn check_holder(tx: &mut PgTx<'_>, holder: &str) -> Result<bool, BillingError> {
    let q = sqlx::query_scalar::<_, bool>(CHECK_LEASE_SQL).bind(holder);
    q.fetch_one(&mut **tx).await.map_err(conn_err)
}
async fn lock_tx_lim(p: &sqlx::PgPool, k: i64, l: Duration) -> Result<PgTx<'_>, BillingError> {
    let mut tx = p.begin().await.map_err(conn_err)?;
    let st = "SELECT set_config('statement_timeout', $1, true)";
    let qs = sqlx::query_scalar::<_, Option<String>>(st).bind(stmt_timeout_ms(l));
    let _ = qs.fetch_one(&mut *tx).await.map_err(conn_err)?;
    let q = sqlx::query("SELECT pg_advisory_xact_lock($1)").bind(k);
    let _ = q.execute(&mut *tx).await.map_err(conn_err)?;
    Ok(tx)
}
async fn acquire_in_tx(
    (pool, key): (&sqlx::PgPool, i64),
    (holder, prefix, app): (&str, &str, &str),
    (ttl, op_limit): (Duration, Duration),
) -> Result<Option<Instant>, BillingError> {
    let mut tx = lock_tx_lim(pool, key, op_limit).await?;
    exec_tx(&mut tx, CREATE_LEASE_SQL).await?;
    let qp = sqlx::query_scalar::<_, bool>(PEEK_LEASE_SQL);
    if qp.fetch_optional(&mut *tx).await.map_err(conn_err)? == Some(false) {
        return Ok(None);
    }
    let qo = sqlx::query(FENCE_OLD_SQL).bind(prefix).bind(app);
    let _ = qo.fetch_all(&mut *tx).await.map_err(conn_err)?;
    exec_tx(&mut tx, "SELECT pg_stat_clear_snapshot()").await?;
    let qa = sqlx::query_scalar::<_, bool>(OLD_ALIVE_SQL).bind(prefix);
    if qa.bind(app).fetch_one(&mut *tx).await.map_err(conn_err)? {
        return Err(conn_err(sqlx::Error::PoolTimedOut));
    }
    let dl = Instant::now() + ttl.saturating_sub(op_limit);
    let qw = sqlx::query_scalar::<_, String>(ACQUIRE_LEASE_SQL).bind(holder);
    let qw = qw.bind(app).bind(ttl.as_secs_f64());
    let won = qw.fetch_optional(&mut *tx).await.map_err(conn_err)?;
    if won.as_deref() != Some(holder) {
        return Ok(None);
    }
    if !is_before(Instant::now(), dl) {
        return Err(conn_err(sqlx::Error::PoolTimedOut));
    }
    tx.commit().await.map_err(conn_err)?;
    Ok(Some(dl))
}
async fn fence_own_sessions(pool: &sqlx::PgPool, app: &str, op_limit: Duration) -> bool {
    let work = async {
        loop {
            let qf = sqlx::query_scalar::<_, bool>(FENCE_OWN_SQL).bind(app);
            let _ = qf.fetch_all(pool).await.map_err(conn_err)?;
            let cs = sqlx::query("SELECT pg_stat_clear_snapshot()");
            let _ = cs.execute(pool).await.map_err(conn_err)?;
            let qa = sqlx::query_scalar::<_, bool>(OWN_ALIVE_SQL).bind(app);
            if !qa.fetch_one(pool).await.map_err(conn_err)? {
                return Ok::<bool, BillingError>(true);
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    };
    matches!(tokio::time::timeout(op_limit, work).await, Ok(Ok(true)))
}
async fn delete_own_lease(p: &sqlx::PgPool, k: i64, h: &str, lim: Duration) -> Result<bool, ()> {
    let work = async {
        let mut tx = lock_tx_lim(p, k, lim).await?;
        let qr = sqlx::query_scalar::<_, bool>(RELEASE_LEASE_SQL).bind(h);
        let valid = qr.fetch_optional(&mut *tx).await.map_err(conn_err)?;
        tx.commit().await.map_err(conn_err)?;
        Ok::<bool, BillingError>(valid == Some(true))
    };
    let r = tokio::time::timeout(lim, work).await;
    r.ok().and_then(Result::ok).ok_or(())
}
async fn fence_strict(k: &LeaseKeeper, budget: Duration) -> bool {
    let LeaseMeta(pool, _, _, app, _) = &k.0;
    let op_limit = k.1 .1;
    let until = tokio::time::Instant::now() + budget.max(op_limit);
    let pause = retry_pause(op_limit);
    loop {
        let rem = until.saturating_duration_since(tokio::time::Instant::now());
        if fence_own_sessions(pool, app, op_limit.min(rem)).await {
            return true;
        }
        let rem = until.saturating_duration_since(tokio::time::Instant::now());
        if rem.is_zero() {
            return false;
        }
        tokio::time::sleep(pause.min(rem)).await;
    }
}
async fn renew_once(
    (pool, key, holder): (&sqlx::PgPool, i64, &str),
    (ttl, op_limit): (Duration, Duration),
    guard: &LeaseGuard,
) -> Option<bool> {
    let next_dl = Instant::now() + ttl.saturating_sub(op_limit);
    let work = async {
        let mut tx = lock_tx_lim(pool, key, op_limit).await?;
        let q = sqlx::query(RENEW_LEASE_SQL).bind(holder);
        let done = q.bind(ttl.as_secs_f64()).execute(&mut *tx).await;
        if done.map_err(conn_err)?.rows_affected() != 1 || !guard.is_valid() {
            let _ = tx.rollback().await;
            return Ok::<Option<bool>, BillingError>(None);
        }
        if !is_before(Instant::now(), next_dl) {
            let _ = tx.rollback().await;
            return Ok(guard.is_valid().then_some(false));
        }
        tx.commit().await.map_err(conn_err)?;
        Ok(Some(true))
    };
    match tokio::time::timeout(op_limit, work).await {
        Ok(Ok(Some(true))) => guard.extend(next_dl).then_some(true),
        Ok(Ok(None)) => None,
        _ => guard.is_valid().then_some(false),
    }
}
/// 受单实例租约与数据库提交时延迟约束触发器保护的 Postgres 钱包句柄。
pub struct FencedWallet<C = SystemClock>(
    Arc<PostgresWallet<C>>,
    Arc<tokio::sync::Mutex<()>>,
    sqlx::PgPool,
    LeaseGuard,
);
impl<C> Clone for FencedWallet<C> {
    fn clone(&self) -> Self {
        let (w, s) = (Arc::clone(&self.0), Arc::clone(&self.1));
        Self(w, s, self.2.clone(), self.3.clone())
    }
}
impl<C> fmt::Debug for FencedWallet<C> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("FencedWallet(..)")
    }
}
impl<C> FencedWallet<C> {
    /// 返回受单实例租约围栏保护的底层 [`PostgresWallet`]。
    #[must_use]
    pub fn wallet(&self) -> Arc<PostgresWallet<C>> {
        Arc::clone(&self.0)
    }
    /// 返回与本钱包连接池绑定同一租约的本地围栏句柄。
    #[must_use]
    pub fn lease(&self) -> LeaseGuard {
        self.3.clone()
    }
    pub(crate) fn pool(&self) -> &sqlx::PgPool {
        &self.2
    }
}
/// 租约后台守护的失锁通知通道与清理任务句柄。
pub type LeaseWatch = (
    oneshot::Receiver<Result<(), BillingError>>,
    JoinHandle<Result<(), BillingError>>,
);
type LockTask = JoinHandle<Result<(), BillingError>>;
type Pools = Arc<Mutex<Vec<sqlx::PgPool>>>;
type LostTx = watch::Sender<Option<bool>>;
#[derive(Clone)]
struct LeaseMeta(sqlx::PgPool, String, String, String, i64);
type LeaseTiming = (Duration, Duration, watch::Receiver<Option<bool>>);
/// Postgres 数据库级单实例租约锁：获取时先围栏旧会话再接管，持有期间后台自动续约，失锁时立即触发本地围栏通知并并行完成有界数据库围栏。
pub struct InstanceLock(
    LeaseMeta,
    LeaseGuard,
    Arc<tokio::sync::Mutex<()>>,
    Pools,
    LeaseTiming,
    Option<oneshot::Sender<()>>,
    Option<LockTask>,
    watch::Sender<bool>,
    String,
);
impl fmt::Debug for InstanceLock {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("InstanceLock(..)")
    }
}
impl Drop for InstanceLock {
    fn drop(&mut self) {
        if let Some(tx) = self.5.take() {
            let _ = self.1.mark_stopped();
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
    pub async fn try_acquire(url: &str, ttl: Duration) -> Result<Option<Self>, BillingError> {
        let ttl = ttl.max(Duration::from_millis(300));
        let (_, op_limit) = renew_timings(ttl);
        let pool = sqlx::PgPool::connect(url).await.map_err(conn_err)?;
        let (db_name, schema): (String, String) =
            sqlx::query_as("SELECT current_database(), current_schema()")
                .fetch_one(&pool)
                .await
                .map_err(conn_err)?;
        let ns = SystemTime::now().duration_since(UNIX_EPOCH);
        let ns = ns.map_or(0, |d| d.as_nanos());
        let seq = HOLDER_SEQ.fetch_add(1, Ordering::Relaxed);
        let holder = short_hex(&format!("{}-{ns}-{seq}", std::process::id()));
        let key = schema_lock_key(&schema);
        let pfx = format!("bc-relay:{}:", short_hex(&schema));
        let app = format!("{pfx}{holder}");
        let ids = (holder.as_str(), pfx.as_str(), app.as_str());
        let fut = acquire_in_tx((&pool, key), ids, (ttl, op_limit));
        let won = if let Ok(res) = tokio::time::timeout(op_limit, fut).await {
            res
        } else {
            if fence_own_sessions(&pool, &app, op_limit).await {
                let _ = delete_own_lease(&pool, key, &holder, op_limit).await;
            }
            Err(conn_err(sqlx::Error::PoolTimedOut))
        };
        let Ok(Some(deadline)) = won else {
            pool.close().await;
            return won.map(|_| None);
        };
        let (g, w) = (LeaseGuard::new(deadline), Arc::new(Mutex::new(Vec::new())));
        let ((lr_tx, lr), (tx, rx)) = (watch::channel(None), oneshot::channel());
        let (fail_tx, fail_rx) = watch::channel(false);
        let m = LeaseMeta(pool, String::from(url), holder, app, key);
        let k = LeaseKeeper(m.clone(), (ttl, op_limit), g.clone(), Arc::clone(&w), lr_tx);
        let (tk, sl, tm) = (
            spawn_renew_loop(k, rx, fail_rx),
            Arc::default(),
            (ttl, op_limit, lr),
        );
        let tag = spool_tag_for(url, Some(&db_name), &schema);
        Ok(Some(Self(
            m,
            g,
            sl,
            w,
            tm,
            Some(tx),
            Some(tk),
            fail_tx,
            tag,
        )))
    }
    /// 返回与本租约实际连接的数据库及 `current_schema()` 绑定的本地持久化目录短标识。
    #[must_use]
    pub fn spool_tag(&self) -> &str {
        &self.8
    }
    /// 返回共享的本地租约有效性围栏句柄。
    #[must_use]
    pub fn guard(&self) -> LeaseGuard {
        self.1.clone()
    }
    /// 构造与本租约绑定同一数据库与 `search_path`、且带本实例 `application_name` 的 Postgres 连接配置。
    /// # Errors
    /// 连接字符串无法解析时返回 [`BillingError::Connect`]。
    pub fn connect_options(&self) -> Result<sqlx::postgres::PgConnectOptions, BillingError> {
        sqlx::postgres::PgConnectOptions::from_str(&self.0 .1)
            .map(|o| o.application_name(&self.0 .3))
            .map_err(conn_err)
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
        let LeaseMeta(lpool, _, holder, _, key) = &self.0;
        let opts = self.connect_options()?;
        let (h, g1, g2) = (holder.clone(), self.1.clone(), self.1.clone());
        let acq_limit = self.4 .1.max(Duration::from_millis(500));
        let pool = sqlx::postgres::PgPoolOptions::new()
            .acquire_timeout(acq_limit)
            .before_acquire(move |_, _| Box::pin(std::future::ready(guard_ok(&g1, true))))
            .after_connect(move |conn, _| {
                let (h, g) = (h.clone(), g2.clone());
                Box::pin(async move {
                    let q = sqlx::query_scalar::<_, bool>(CHECK_LEASE_SQL).bind(&h);
                    let held = q.fetch_one(&mut *conn).await?;
                    lease_ok(held, g.is_valid())
                        .then_some(())
                        .ok_or(sqlx::Error::PoolClosed)
                })
            })
            .connect_with(opts)
            .await
            .map_err(conn_err)?;
        let mig = PostgresWallet::<C>::migrate(&pool);
        mig.await.map_err(BillingError::Migrate)?;
        let mut tx = lock_schema_tx(lpool, ddl_lock_key(*key)).await?;
        let check = |held| lease_ok(held, self.1.is_valid());
        let mut ok = check(check_holder(&mut tx, holder).await?);
        if ok {
            for ddl in FENCE_DDL {
                exec_tx(&mut tx, ddl).await?;
            }
            ok = check(check_holder(&mut tx, holder).await?);
        }
        lock_m(&self.3).push(pool.clone());
        if !ok {
            let _ = tx.rollback().await;
            pool.close().await;
            return Err(conn_err(sqlx::Error::PoolClosed));
        }
        tx.commit().await.map_err(conn_err)?;
        let w = Arc::new(PostgresWallet::new(pool.clone(), clock));
        Ok(FencedWallet(w, Arc::clone(&self.2), pool, self.1.clone()))
    }
    /// 主动在显式事务内续约一次；失败时立即使本地围栏失效并唤醒后台清理与失锁通知。
    pub async fn renew(&self) -> bool {
        let LeaseMeta(pool, _, holder, _, key) = &self.0;
        let ok =
            renew_once((pool, *key, holder), (self.4 .0, self.4 .1), &self.1).await == Some(true);
        if !ok {
            self.1.mark_lost();
            let _ = self.7.send(true);
        }
        ok
    }
    /// 接管租约生命周期：在后台续约失败并完成数据库围栏后发送失锁结果（围栏失败返回 `Err`）；收到 `stop` 则停止并清理租约，任务返回值反映围栏与删行是否全部成功。
    #[must_use]
    pub fn watch(mut self, mut stop: oneshot::Receiver<()>) -> LeaseWatch {
        let (lost_tx, lost_out) = oneshot::channel();
        let (guard, stop_tx, task) = (self.1.clone(), self.5.take(), self.6.take());
        let mut lw = self.4 .2.clone();
        let handle = tokio::spawn(async move {
            let mut slot = Some(lost_tx);
            let mut got = *lw.borrow_and_update();
            if got.is_none() {
                tokio::select! {
                    biased;
                    res = lw.changed() => if res.is_ok() { got = *lw.borrow(); },
                    _ = &mut stop => {
                        let _ = guard.mark_stopped();
                        if let Some(tx) = stop_tx { let _ = tx.send(()); }
                    }
                }
            }
            if let Some((f, tx)) = got.and_then(|f| Some((f, slot.take()?))) {
                let _ = tx.send(fence_res(f));
            }
            let res = join_lock(task).await;
            if let Some((f, tx)) = (*lw.borrow()).and_then(|f| Some((f, slot.take()?))) {
                let _ = tx.send(fence_res(f));
            }
            res
        });
        (lost_out, handle)
    }
    /// 停止续约、终止本实例全部钱包会话并删除租约行；若会话围栏或删行未完成则返回错误。
    /// # Errors
    /// 会话围栏或删除租约行失败/超时时返回 [`BillingError::Connect`]。
    pub async fn try_release(mut self) -> Result<(), BillingError> {
        let _ = self.1.mark_stopped();
        if let Some(tx) = self.5.take() {
            let _ = tx.send(());
        }
        join_lock(self.6.take()).await
    }
    /// 兼容旧签名的尽力释放包装（忽略清理错误）；需感知释放或围栏失败请改用 [`Self::try_release`] 或 [`Self::watch`]。
    pub async fn release(self) {
        let _ = self.try_release().await;
    }
}
struct LeaseKeeper(LeaseMeta, (Duration, Duration), LeaseGuard, Pools, LostTx);
async fn wait_failed(rx: &mut watch::Receiver<bool>) {
    if rx.wait_for(|&f| f).await.is_err() {
        std::future::pending::<()>().await;
    }
}
const fn renew_ended_lost(stopped: bool) -> bool {
    !stopped
}
fn spawn_renew_loop(
    k: LeaseKeeper,
    mut stop: oneshot::Receiver<()>,
    mut fail: watch::Receiver<bool>,
) -> LockTask {
    let (ttl, lim) = k.1;
    let (period, _) = renew_timings(ttl);
    tokio::spawn(async move {
        let (mut lost, mut retry) = (false, false);
        loop {
            let wait = if retry { retry_pause(lim) } else { period };
            let tick = async {
                tokio::time::sleep(wait).await;
                let LeaseMeta(pool, _, holder, _, key) = &k.0;
                renew_once((pool, *key, holder), (ttl, lim), &k.2).await
            };
            let state = tokio::select! {
                biased;
                () = wait_failed(&mut fail) => { lost = true; break; }
                () = k.2.wait_lost() => { lost = true; break; }
                st = tick => st,
                _ = &mut stop => {
                    if k.2.mark_stopped() { lost = true; }
                    break;
                }
            };
            let Some(ok) = state else {
                lost = renew_ended_lost(k.2.is_stopped());
                break;
            };
            retry = !ok;
        }
        if lost {
            k.2.mark_lost();
        } else if k.2.mark_stopped() {
            lost = true;
        }
        let cap = ttl.min(Duration::from_secs(5));
        let budget = if lost { cap } else { lim };
        let fenced = fence_strict(&k, budget).await;
        if lost {
            let _ = k.4.send(Some(fenced));
        }
        let del = if fenced {
            delete_own_lease(&k.0 .0, k.0 .4, &k.0 .2, lim).await
        } else {
            Err(())
        };
        if !lost && del == Ok(false) {
            lost = true;
            k.2.mark_lost();
            let _ = k.4.send(Some(fenced));
        }
        for p in take_pools(&k.3) {
            let _ = tokio::time::timeout(lim, p.close()).await;
        }
        let _ = tokio::time::timeout(lim, k.0 .0.close()).await;
        fence_res(cleanup_ok(lost, fenced, del))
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
pub async fn scan_holds_once_with_lookup<C: Clock + Send + Sync, L: HoldUsageLookup, R: Report>(
    fenced: &FencedWallet<C>,
    active: &ActiveHolds,
    lookup: &L,
    now: UnixMillis,
    report: &R,
) -> Result<ScanReport, PostgresError> {
    let _scan = fenced.1.lock().await;
    let cutoff = UnixMillis(now.0.saturating_sub(SETTLE_AGE_MILLIS));
    let holds = fenced.0.open_holds_created_before(cutoff).await;
    let holds = holds.map_err(|e| match e {
        WalletError::Storage(s) => s,
        WalletError::Rejected(_) => PostgresError::UnknownEntry,
    })?;
    let mut out = ScanReport {
        scanned: holds.len(),
        ..ScanReport::default()
    };
    let (wl, mut sc) = (&fenced.0, ScanAcc(&mut out, report));
    for ph in holds {
        if !active.contains(&ph.account, &ph.request) {
            let od = is_overdue_24h(now.0.saturating_sub(ph.created_at.0));
            let ctx = match wl.hold_settlement_context(&ph.account, &ph.request).await {
                Ok(ctx) => ctx,
                Err(err) => {
                    sc.lk_fail(ph, err);
                    continue;
                }
            };
            if let Some(st) = &ctx {
                if let Some(amt) = st.resolved_amount {
                    let res = wl.settle(&ph.account, &ph.request, &ph.hold, amt, &st.basis);
                    let res = res.await;
                    sc.apply_settle(ph, amt, od, res);
                    continue;
                }
            }
            let z = |m: Money| m.minor_units == 0 && m.currency == Currency::Usd;
            match lookup.lookup(&ph, ctx.as_ref().map(|st| &st.basis)).await {
                Ok(Some(ru)) if z(ru.amount) => {
                    let res = wl.release_if_unreadable(&ph.account, &ph.request, &ph.hold);
                    let res = res.await;
                    sc.apply_release(ph, None, res);
                }
                Ok(Some(ru)) => {
                    let (ac, rq, hd) = (&ph.account, &ph.request, &ph.hold);
                    let rec = wl.record_hold_settlement(ac, rq, hd, ru.amount, &ru.basis);
                    let rec = rec.await.map(|st| (st.resolved_amount, st.basis));
                    if let Some((ph, amt, bas)) = sc.apply_record(ph, ru.amount, od, rec) {
                        let res = wl.settle(&ph.account, &ph.request, &ph.hold, amt, &bas);
                        let res = res.await;
                        sc.apply_settle(ph, amt, od, res);
                    }
                }
                Ok(None) if od => {
                    let res = wl.release_if_unreadable(&ph.account, &ph.request, &ph.hold);
                    let res = res.await;
                    sc.apply_release(ph, Some(now), res);
                }
                Ok(None) => sc.0.kept_pending += 1,
                Err(err) => sc.lk_fail(ph, err),
            }
        }
    }
    Ok(out)
}
const fn is_overdue_24h(age: u64) -> bool {
    age > EXPIRE_AGE_MILLIS
}
const fn is_finalized(e: &WalletError<PostgresError>) -> bool {
    use BillingRejection::{AlreadyReleased as Ar, AlreadySettled as As};
    matches!(e, WalletError::Rejected(As | Ar))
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
            Err(ref e) if is_finalized(e) => self.0.already_finalized += 1,
            Err(WalletError::Rejected(Ode)) => self.keep(ScanAlert::SettleOverdraftExceeded {
                pending,
                amount,
                overdue_24h,
            }),
            Err(e) => self.st_fail(pending, amount, overdue_24h, e),
        }
    }
    fn apply_release(&mut self, pending: Ph, exp: Option<UnixMillis>, res: PRes<Riu>) {
        match res {
            Ok(Riu::Released) if exp.is_none() => self.0.released_zero_usage += 1,
            Ok(Riu::Released) => {
                self.0.released_expired += 1;
                let a = ScanAlert::ExpiredReleased {
                    pending,
                    released_at: exp.unwrap_or(UnixMillis(0)),
                };
                dispatch_alert(&a, self.1);
                self.0.alerts.push(a);
            }
            Ok(Riu::AlreadyResolved) => self.0.kept_pending += 1,
            Ok(Riu::AlreadyFinalized) => self.0.already_finalized += 1,
            Err(e) => {
                let detail = format!("{e:?}");
                self.keep(ScanAlert::ReleaseFailed { pending, detail });
            }
        }
    }
    fn apply_record<B>(&mut self, ph: Ph, amt: Money, od: bool, res: OptRec<B>) -> Rec<B> {
        match res {
            Ok((Some(money), bas)) => return Some((ph, money, bas)),
            Ok((None, _)) => self.0.kept_pending += 1,
            Err(ref err) if is_finalized(err) => self.0.already_finalized += 1,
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
    F: Future<Output = ()> + Send + 'static,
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
                () = &mut stop => break,
                _ = tick.tick() => {}
            }
            let scan = scan_holds_once(&wallet, &active, clock.now(), &report);
            let msg = |err| format!("hold_scanner_failed:{err:?}");
            tokio::select! {
                biased;
                () = &mut stop => break,
                res = scan => if let Err(err) = res { emit_fault(&report, Stage::Settle, None, msg(err)); },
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
    use std::sync::atomic::AtomicBool;

    use billing::ports::Funding;
    use billing_memory::{ManualClock, MemoryWallet};
    use kernel::model::CreditId;
    use relay_gateway::{ChannelFailed, MeterFailed, Shortfall, UsageUnreadableRatio};
    use runtime::events::{SettlementCapped, UsageUnreadable};

    use super::{
        cleanup_ok, ddl_lock_key, fence_res, guard_ok, is_before, is_overdue_24h, join_lock,
        lease_ok, oneshot, renew_timings, retry_pause, schema_lock_key, scope_active_hold,
        short_hex, stmt_timeout_ms, take_pending_hold_guard, take_pools, wait_failed, watch,
        AccountId, ActiveHolds, ActiveWallet, Arc, BillingRejection, Currency, Duration, Fault,
        HoldExpiredReleased, HoldId, InstanceLock, Instant, KeyId, LeaseGuard, LeaseMeta, Money,
        Mutex, Ordering, PendingHold, PostgresError, Report, RequestId, Riu, ScanAcc, ScanReport,
        Stage, UnixMillis, Wallet, WalletError, EXPIRE_AGE_MILLIS,
    };
    fn usd(minor_units: u64) -> Money {
        Money {
            currency: Currency::Usd,
            minor_units,
        }
    }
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
    macro_rules! chk_lock { ($($tt:tt)*) => { $($tt)* }; }
    #[tokio::test]
    async fn instance_lock_and_active_wallet_work() {
        let (ms, now) = (Duration::from_millis, Instant::now());
        chk_lock! {
            let (ftx, mut frx) = watch::channel(false); let _ = ftx.send(true); wait_failed(&mut frx).await; assert!(stmt_timeout_ms(ms(20)) == "25" && stmt_timeout_ms(ms(200)) == "100" && retry_pause(ms(20)) == ms(20) && retry_pause(ms(100)) == ms(50) && cleanup_ok(true, true, Ok(false)) && cleanup_ok(false, true, Ok(true)) && !cleanup_ok(false, true, Ok(false)) && !cleanup_ok(true, true, Err(())) && !cleanup_ok(true, false, Ok(true)) && fence_res(true).is_ok() && fence_res(false).is_err() && join_lock(None).await.is_ok() && !is_before(now, now) && is_before(now, now + ms(1)) && super::renew_ended_lost(false) && !super::renew_ended_lost(true) && super::spool_tag("postgres://u1:p1@h:5432/d?password=a", "s1") == super::spool_tag("postgres://u2:p2@h:5432/d?user=u2&application_name=relay@prod&sslmode=disable", "s1") && super::spool_tag("postgres://u1:p1@h:5432/d", "s1") != super::spool_tag("postgres://u1:p1@h:5432/d", "s2") && super::spool_tag("postgres://h/db1?application_name=relay@prod", "public") != super::spool_tag("postgres://h/db2?application_name=relay@prod", "public") && super::spool_tag("postgres://h/d?dbname=d1", "public") != super::spool_tag("postgres://h/d?dbname=d2", "public") && super::spool_tag("postgres://h/d?hostaddr=127.0.0.1", "public") != super::spool_tag("postgres://h/d?hostaddr=127.0.0.2", "public") && super::spool_tag("postgres://h/d?hostaddr=%31%32%37.0.0.1", "public") == super::spool_tag("postgres://h/d?hostaddr=127.0.0.1", "public") && super::spool_tag("postgres://h/d?hostaddr=%31%32%37.0.0.1", "public") != super::spool_tag("postgres://h/d?hostaddr=%31%32%37.0.0.2", "public") && super::spool_tag("postgres://[::1]:5432/d?hostaddr=%3a%3a1", "public") == super::spool_tag("postgres://[::1]:5432/d?hostaddr=::1", "public") && super::spool_tag("postgres://alice@h", "public") != super::spool_tag("postgres://bob@h", "public") && super::spool_tag("postgres://h/x::y?host=/tmp/a", "s") != super::spool_tag("postgres://h/y?host=/tmp/a::x", "s") && super::spool_tag("postgres://%2Ftmp/d?hostaddr=127.0.0.1", "s") == super::spool_tag("postgres://%2Ftmp/d?hostaddr=127.0.0.2", "s") && super::spool_tag("postgres://h1/d?host=/tmp/pg", "s") == super::spool_tag("postgres://h2/d?host=/tmp/pg", "s") && !super::spool_tag("not a url", "public").is_empty());
            let (g, exp, soon, gs) = (LeaseGuard::new(now + Duration::from_secs(1)), LeaseGuard::new(now), LeaseGuard::new(Instant::now() + ms(15)), LeaseGuard::new(now + Duration::from_secs(1))); assert!(g.is_valid() && format!("{g:?}") == "LeaseGuard(..)" && guard_ok(&g, 1).is_ok() && g.extend(now + Duration::from_secs(10)) && g.extend(now) && g.is_valid() && !g.is_stopped() && !g.mark_stopped() && g.is_stopped() && !g.is_valid() && !g.extend(now + Duration::from_secs(20)) && !gs.mark_stopped() && tokio::time::timeout(ms(20), gs.wait_lost()).await.is_err()); g.mark_lost(); assert!(!g.is_stopped() && g.mark_stopped() && guard_ok(&g, 1).is_err() && !exp.extend(now + Duration::from_secs(5)) && !exp.is_valid() && exp.mark_stopped() && tokio::time::timeout(ms(200), g.wait_lost()).await.is_ok() && tokio::time::timeout(ms(200), exp.wait_lost()).await.is_ok() && tokio::time::timeout(ms(200), soon.wait_lost()).await.is_ok() && !soon.extend(Instant::now() + Duration::from_secs(5)) && !soon.is_valid());
            let ((_, lrx), (tx, mut rx), (f1, _), url) = (watch::channel(None), oneshot::channel(), watch::channel(false), "postgres://user:secret@127.0.0.1/u"); let pool = sqlx::PgPool::connect_lazy(url).unwrap(); let pools = Arc::new(Mutex::new(vec![pool.clone()])); assert!(take_pools(&pools).len() == 1 && take_pools(&pools).is_empty() && ddl_lock_key(7) != 7 && lease_ok(true, true) && !lease_ok(true, false) && !lease_ok(false, true));
            let (s5, emp, g2, g3, tm) = (Duration::from_secs(5), String::new, LeaseGuard::new(now + Duration::from_secs(5)), LeaseGuard::new(now + Duration::from_secs(5)), (ms(1000), ms(200))); let (mk_m, mk_lock) = (|p| LeaseMeta(p, url.into(), emp(), emp(), 0), |g, lr, st, tk| InstanceLock(LeaseMeta(pool.clone(), url.into(), emp(), emp(), 0), g, Arc::default(), Arc::default(), (tm.0, tm.1, lr), st, tk, watch::channel(false).0, emp())); let lock = InstanceLock(mk_m(pool.clone()), g2.clone(), Arc::default(), pools, (tm.0, tm.1, lrx.clone()), Some(tx), None, f1, "t1".into()); assert!(format!("{lock:?}") == "InstanceLock(..)" && lock.spool_tag() == "t1"); drop(lock); assert!(!g2.is_valid() && rx.try_recv().is_ok()); drop(mk_lock(g3.clone(), lrx.clone(), None, None)); assert!(g3.is_valid());
            let (done, ((lt, lr), (st, sr), (wt, wr))) = (Arc::new(AtomicBool::new(false)), (watch::channel(None), oneshot::channel(), oneshot::channel())); let d2 = Arc::clone(&done); mk_lock(g3.clone(), lrx, None, Some(tokio::spawn(async move { tokio::time::sleep(ms(15)).await; d2.store(true, Ordering::SeqCst); Ok::<(), super::BillingError>(()) }))).release().await; assert!(!g3.is_valid() && done.load(Ordering::SeqCst));
            let (l4, h4) = mk_lock(LeaseGuard::new(now + s5), lr, Some(st), Some(tokio::spawn(async move { let _ = (sr.await, lt.send(Some(true))); Ok(()) }))).watch(wr); assert!(wt.send(()).is_ok() && h4.await.unwrap().is_ok() && l4.await.unwrap().is_ok()); let ((_l2, w2), (l5, h5)) = { let ((t2, lr2), (w2, r2)) = (watch::channel(Some(false)), oneshot::channel()); ((t2, w2), mk_lock(LeaseGuard::new(now + s5), lr2, None, None).watch(r2)) }; assert!(w2.send(()).is_ok() && h5.await.unwrap().is_ok() && l5.await.unwrap().is_err() && renew_timings(ms(600)) == (ms(200), ms(120)) && renew_timings(Duration::from_secs(60)).1.as_secs() == 5 && schema_lock_key("s1") != schema_lock_key("s2") && short_hex("a").len() == 16 && short_hex("a") != short_hex("b"));
            let (ah, lg, (otx, orx), (ntx, mut nrx)) = (ActiveHolds::default(), LeaseGuard::new(now + s5), oneshot::channel::<()>(), oneshot::channel::<()>()); ah.bind_lease(lg.clone()); ah.spawn(async move { let _ = otx.send(()); }); assert!(tokio::time::timeout(ms(200), orx).await.unwrap().is_ok()); lg.mark_lost(); ah.spawn(async move { let _ = ntx.send(()); }); assert_eq!(nrx.try_recv(), Err(oneshot::error::TryRecvError::Closed));
        }
        let (active, cur) = (ActiveHolds::default(), Currency::Usd);
        let mem = Arc::new(MemoryWallet::new(ManualClock::new(UnixMillis(1))));
        let (a, k) = (AccountId("a".into()), KeyId("k".into()));
        let [r1, r2, r3, r4] = ["r1", "r2", "r3", "r4"].map(|s| RequestId(s.into()));
        mem.open_account(&a, cur).await.unwrap();
        assert!(mem.credit(&a, &CreditId("c".into()), usd(50)).await.is_ok());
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
        let (acc, req) = (AccountId("a".into()), RequestId("r".into()));
        assert!(!active.contains(&acc, &req));
        active.insert(acc.clone(), req.clone());
        active.insert(acc.clone(), req.clone());
        active.remove(&acc, &req);
        assert!(active.contains(&acc, &req));
        active.remove(&acc, &req);
        active.remove(&acc, &req);
        assert!(!active.contains(&acc, &req));
        let ph = PendingHold {
            hold: HoldId("h-1".into()),
            account: acc,
            request: req,
            key: KeyId("k-1".into()),
            amount: usd(10),
            created_at: UnixMillis(1),
        };
        assert!(!is_overdue_24h(EXPIRE_AGE_MILLIS) && is_overdue_24h(EXPIRE_AGE_MILLIS + 1));
        let (st, mk, amt, rej) = (Stage::Settle, || ph.clone(), usd(5), WalletError::Rejected);
        let (mut rep, sink) = (ScanReport::default(), Sink::default());
        let mut sc = ScanAcc(&mut rep, &sink);
        let se = || WalletError::Storage(PostgresError::UnknownEntry);
        sc.apply_release(mk(), Some(UnixMillis(99)), Ok(Riu::Released));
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
        assert_eq!((cnt, r.alerts.len(), exp.len()), ((1, 3, 7), 6, 1));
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
}
