//! 计费装配：连接 Postgres、执行 billing 的迁移，把 `PostgresWallet` 交给网关服务做冻结、结算、释放和开户入账。

use std::collections::HashMap;
use std::fmt::Write as _;
use std::future::Future;
use std::pin::pin;
use std::str::FromStr as _;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, PoisonError};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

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
const FENCE_OLD_SQL: &str = "SELECT pg_terminate_backend(pid, 1000) FROM pg_stat_activity WHERE datname = current_database() AND pid <> pg_backend_pid() AND left(application_name, 26) = $1 AND application_name <> $2";
const FENCE_OWN_SQL: &str = "SELECT pg_terminate_backend(pid, 1000) FROM pg_stat_activity WHERE datname = current_database() AND pid <> pg_backend_pid() AND application_name = $1";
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
    for byte in &Sha256::digest(input.as_bytes())[..8] {
        let _ = write!(out, "{byte:02x}");
    }
    out
}

fn conn_err(err: sqlx::Error) -> BillingError {
    BillingError::Connect(err)
}

async fn lock_schema_tx(
    pool: &sqlx::PgPool,
    key: i64,
) -> Result<sqlx::Transaction<'_, sqlx::Postgres>, BillingError> {
    let mut tx = pool.begin().await.map_err(conn_err)?;
    let q = sqlx::query("SELECT pg_advisory_xact_lock($1)").bind(key);
    q.execute(&mut *tx).await.map_err(conn_err)?;
    Ok(tx)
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

/// Postgres 数据库级单实例租约锁：同一 schema 同时只允许一个实例持有租约并通过延迟约束触发器写入账本。
#[derive(Debug)]
pub struct InstanceLock {
    pool: sqlx::PgPool,
    holder: String,
    app_name: String,
    xact_key: i64,
}

impl InstanceLock {
    /// 生产环境默认单实例租约时长（30 秒）。
    pub const DEFAULT_TTL: Duration = Duration::from_secs(30);

    /// 按指定租约时长尝试获取数据库级单实例租约并终止旧实例会话；若已有存活实例持锁则返回 `Ok(None)`。
    ///
    /// # Errors
    ///
    /// 连接数据库、建表、执行租约语句或终止旧会话失败时返回 [`BillingError::Connect`]。
    pub async fn try_acquire(
        database_url: &str,
        ttl: Duration,
    ) -> Result<Option<Self>, BillingError> {
        let ttl = ttl.max(Duration::from_millis(300));
        let pool = sqlx::PgPool::connect(database_url)
            .await
            .map_err(conn_err)?;
        let schema: String = sqlx::query_scalar("SELECT current_schema()")
            .fetch_one(&pool)
            .await
            .map_err(conn_err)?;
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
        let mut tx = lock_schema_tx(&pool, xact_key).await?;
        sqlx::query(CREATE_LEASE_SQL)
            .execute(&mut *tx)
            .await
            .map_err(conn_err)?;
        let won: Option<String> = sqlx::query_scalar(ACQUIRE_LEASE_SQL)
            .bind(&holder)
            .bind(&app_name)
            .bind(ttl.as_secs_f64())
            .fetch_optional(&mut *tx)
            .await
            .map_err(conn_err)?;
        if won.is_none() {
            let _ = tx.rollback().await;
            pool.close().await;
            return Ok(None);
        }
        let _: Vec<bool> = sqlx::query_scalar(FENCE_OLD_SQL)
            .bind(&prefix)
            .bind(&app_name)
            .fetch_all(&mut *tx)
            .await
            .map_err(conn_err)?;
        tx.commit().await.map_err(conn_err)?;
        Ok(Some(Self {
            pool,
            holder,
            app_name,
            xact_key,
        }))
    }

    /// 构造受本实例租约与数据库提交时触发器保护的 [`FencedWallet`]。
    ///
    /// # Errors
    ///
    /// 连接字符串无效、连接/迁移失败或安装租约触发器失败时返回 [`BillingError`]。
    pub async fn connect_wallet(
        &self,
        database_url: &str,
    ) -> Result<FencedWallet<SystemClock>, BillingError> {
        self.connect_wallet_with_clock(database_url, SystemClock)
            .await
    }

    /// 使用指定时钟构造受本实例租约与数据库提交时触发器保护的 [`FencedWallet`]。
    ///
    /// # Errors
    ///
    /// 连接字符串无效、连接/迁移失败或安装租约触发器失败时返回 [`BillingError`]。
    pub async fn connect_wallet_with_clock<C: Clock>(
        &self,
        database_url: &str,
        clock: C,
    ) -> Result<FencedWallet<C>, BillingError> {
        let opts = sqlx::postgres::PgConnectOptions::from_str(database_url)
            .map(|o| o.application_name(&self.app_name))
            .map_err(conn_err)?;
        let pool = sqlx::postgres::PgPoolOptions::new()
            .connect_with(opts)
            .await
            .map_err(conn_err)?;
        PostgresWallet::<C>::migrate(&pool)
            .await
            .map_err(BillingError::Migrate)?;
        let mut tx = lock_schema_tx(&self.pool, self.xact_key).await?;
        for ddl in FENCE_DDL {
            sqlx::query(ddl).execute(&mut *tx).await.map_err(conn_err)?;
        }
        tx.commit().await.map_err(conn_err)?;
        Ok(FencedWallet(Arc::new(PostgresWallet::new(pool, clock))))
    }

    /// 终止本实例全部钱包会话并删除租约行，确保释放后已借出的事务也无法提交。
    pub async fn release(self) {
        if let Ok(mut tx) = lock_schema_tx(&self.pool, self.xact_key).await {
            let q1 = sqlx::query(FENCE_OWN_SQL).bind(&self.app_name);
            let _ = q1.fetch_all(&mut *tx).await;
            let q2 = sqlx::query(RELEASE_LEASE_SQL).bind(&self.holder);
            let _ = q2.execute(&mut *tx).await;
            let _ = tx.commit().await;
        }
        self.pool.close().await;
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
                    if let Err(err) = scan_holds_once(&wallet, &active, now, &report).await {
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

    use billing::model::{HoldId, PendingHold};
    use billing_postgres::{ScanAlert, ScanReport, EXPIRE_AGE_MILLIS};
    use kernel::model::{AccountId, Currency, KeyId, Money, RequestId, UnixMillis};
    use relay_gateway::{
        ChannelFailed, Fault, MeterFailed, Report, Shortfall, UsageUnreadableRatio,
    };
    use runtime::events::{HoldExpiredReleased, SettlementCapped, Stage, UsageUnreadable};

    use super::{
        dispatch_alert, is_overdue_24h, record_outcome, schema_lock_key, short_hex, ActiveHolds,
        HoldOutcome,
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
}
