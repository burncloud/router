//! 计费装配：连接 Postgres、执行 billing 的迁移，把 `PostgresWallet` 交给网关服务做冻结、结算、释放和开户入账。

use std::collections::HashMap;
use std::future::Future;
use std::pin::pin;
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
use sqlx::Connection as _;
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

const INSTANCE_LOCK_HI: i64 = 0x4255_524E;
const INSTANCE_LOCK_LO: i64 = 0x434C_4F55;
const INSTANCE_LOCK_KEY: i64 = (INSTANCE_LOCK_HI << 32) | INSTANCE_LOCK_LO;
const LOCK_HELD_SQL: &str = "SELECT EXISTS(SELECT 1 FROM pg_locks WHERE pid = pg_backend_pid() AND locktype = 'advisory' AND classid::bigint = $1 AND objid::bigint = $2 AND objsubid = 1)";

/// Postgres 会话级咨询锁，强制同一计费库在生产环境仅由单个 `relay-server` 实例独占活跃冻结与扫描器。
#[derive(Debug)]
pub struct InstanceLock(sqlx::PgConnection);

impl InstanceLock {
    /// 尝试获取单实例咨询锁；若已有其他实例持有则返回 `Ok(None)`。
    ///
    /// # Errors
    ///
    /// 连接数据库或执行锁语句失败时返回 [`BillingError::Connect`]。
    pub async fn try_acquire(database_url: &str) -> Result<Option<Self>, BillingError> {
        let mut conn = sqlx::PgConnection::connect(database_url)
            .await
            .map_err(BillingError::Connect)?;
        let locked: bool = sqlx::query_scalar("SELECT pg_try_advisory_lock($1)")
            .bind(INSTANCE_LOCK_KEY)
            .fetch_one(&mut conn)
            .await
            .map_err(BillingError::Connect)?;
        if locked {
            Ok(Some(Self(conn)))
        } else {
            drop(conn.close().await);
            Ok(None)
        }
    }

    /// 检查当前持锁会话是否存活且仍持有本咨询锁。
    pub async fn is_held(&mut self) -> bool {
        sqlx::query_scalar::<_, bool>(LOCK_HELD_SQL)
            .bind(INSTANCE_LOCK_HI)
            .bind(INSTANCE_LOCK_LO)
            .fetch_one(&mut self.0)
            .await
            .unwrap_or(false)
    }

    /// 按 `interval` 持续监测咨询锁会话；若锁丢失则通过返回的通道发出通知，收到 `stop` 后解锁退出。
    #[must_use]
    pub fn watch(
        mut self,
        interval: Duration,
        mut stop: tokio::sync::oneshot::Receiver<()>,
    ) -> (tokio::sync::oneshot::Receiver<()>, JoinHandle<()>) {
        let (lost_tx, lost_rx) = tokio::sync::oneshot::channel();
        let step = interval.max(Duration::from_millis(1));
        let handle = tokio::spawn(async move {
            loop {
                tokio::select! {
                    biased;
                    _ = &mut stop => {
                        self.release().await;
                        return;
                    }
                    () = tokio::time::sleep(step) => {
                        if !self.is_held().await {
                            let _ = lost_tx.send(());
                            self.release().await;
                            return;
                        }
                    }
                }
            }
        });
        (lost_rx, handle)
    }

    /// 显式释放咨询锁并关闭连接。
    pub async fn release(mut self) {
        let _: Result<bool, _> = sqlx::query_scalar("SELECT pg_advisory_unlock($1)")
            .bind(INSTANCE_LOCK_KEY)
            .fetch_one(&mut self.0)
            .await;
        drop(self.0.close().await);
    }
}

/// 执行一轮挂起冻结扫描（在读取上下文与任何账本处置前跳过 `active` 中处理中的请求）并将告警分发到 [`Report`]。
///
/// # Errors
///
/// 无法列出未结束冻结时返回 [`PostgresError`]。
pub async fn scan_holds_once<C: Clock + Send + Sync, R: Report>(
    wallet: &PostgresWallet<C>,
    active: &ActiveHolds,
    now: UnixMillis,
    report: &R,
) -> Result<ScanReport, PostgresError> {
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
    wallet: &PostgresWallet<C>,
    now: UnixMillis,
    pending: PendingHold,
) -> HoldOutcome {
    let overdue_24h = is_overdue_24h(now.0.saturating_sub(pending.created_at.0));
    let ctx = match wallet
        .hold_settlement_context(&pending.account, &pending.request)
        .await
    {
        Ok(ctx) => ctx,
        Err(err) => {
            return HoldOutcome::KeptPending(Some(ScanAlert::LookupFailed {
                pending,
                detail: format!("{err:?}"),
            }));
        }
    };
    if let Some((amount, basis)) = ctx.and_then(|c| c.resolved_amount.map(|a| (a, c.basis))) {
        return match wallet
            .settle(
                &pending.account,
                &pending.request,
                &pending.hold,
                amount,
                &basis,
            )
            .await
        {
            Ok(()) => HoldOutcome::Settled,
            Err(WalletError::Rejected(
                BillingRejection::AlreadySettled | BillingRejection::AlreadyReleased,
            )) => HoldOutcome::AlreadyFinalized,
            Err(WalletError::Rejected(BillingRejection::OverdraftLimitExceeded)) => {
                HoldOutcome::KeptPending(Some(ScanAlert::SettleOverdraftExceeded {
                    pending,
                    amount,
                    overdue_24h,
                }))
            }
            Err(err) => HoldOutcome::KeptPending(Some(ScanAlert::SettleFailed {
                pending,
                amount,
                detail: format!("{err:?}"),
                overdue_24h,
            })),
        };
    }
    if !overdue_24h {
        return HoldOutcome::KeptPending(None);
    }
    match wallet
        .release_if_unreadable(&pending.account, &pending.request, &pending.hold)
        .await
    {
        Ok(ReleaseIfUnreadable::Released) => HoldOutcome::Expired(pending, now),
        Ok(ReleaseIfUnreadable::AlreadyResolved) => HoldOutcome::KeptPending(None),
        Ok(ReleaseIfUnreadable::AlreadyFinalized) => HoldOutcome::AlreadyFinalized,
        Err(err) => HoldOutcome::KeptPending(Some(ScanAlert::ReleaseFailed {
            pending,
            detail: format!("{err:?}"),
        })),
    }
}

/// 在后台按固定周期（默认 `DEFAULT_SCAN_INTERVAL` = 10 分钟）驱动挂起冻结扫描，收到关闭信号后优先退出。
#[must_use]
pub fn spawn_hold_scanner<C, R, F>(
    wallet: Arc<PostgresWallet<C>>,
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

    use super::{dispatch_alert, is_overdue_24h, record_outcome, ActiveHolds, HoldOutcome};

    #[derive(Default)]
    struct Sink {
        expired: Mutex<Vec<HoldExpiredReleased>>,
        faults: Mutex<Vec<Fault>>,
    }

    impl Report for Sink {
        fn usage_unreadable(&self, _: &UsageUnreadable) {}
        fn usage_unreadable_ratio(&self, _: &UsageUnreadableRatio) {}
        fn settlement_capped(&self, _: &SettlementCapped, _: Shortfall) {}
        fn meter_failed(&self, _: &MeterFailed) {}
        fn channel_failed(&self, _: &ChannelFailed) {}
        fn fault(&self, event: &Fault) {
            self.faults
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .push(event.clone());
        }
        fn hold_expired_released(&self, event: &HoldExpiredReleased) {
            self.expired
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .push(event.clone());
        }
    }

    #[test]
    fn active_holds_refcount_and_dispatch_alert_cover_all_variants() {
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
        let pending = PendingHold {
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
        record_outcome(&mut rep, HoldOutcome::Settled);
        record_outcome(&mut rep, HoldOutcome::AlreadyFinalized);
        record_outcome(&mut rep, HoldOutcome::KeptPending(None));
        let exp_out = HoldOutcome::Expired(pending.clone(), UnixMillis(99));
        record_outcome(&mut rep, exp_out);
        assert_eq!((rep.settled, rep.already_finalized), (1, 1));
        assert_eq!((rep.kept_pending, rep.released_expired), (1, 1));
        assert_eq!(rep.alerts.len(), 1);
        let sink = Sink::default();
        for alert in [
            ScanAlert::ExpiredReleased {
                pending: pending.clone(),
                released_at: UnixMillis(99),
            },
            ScanAlert::LookupFailed {
                pending: pending.clone(),
                detail: String::from("boom"),
            },
            ScanAlert::SettleOverdraftExceeded {
                pending: pending.clone(),
                amount: usd(50),
                overdue_24h: true,
            },
            ScanAlert::SettleFailed {
                pending: pending.clone(),
                amount: usd(60),
                detail: String::from("db"),
                overdue_24h: false,
            },
            ScanAlert::ReleaseFailed {
                pending,
                detail: String::from("err"),
            },
        ] {
            dispatch_alert(&alert, &sink);
        }
        let exp = sink.expired.lock().unwrap_or_else(PoisonError::into_inner);
        assert_eq!(exp.len(), 1);
        assert_eq!(exp[0].hold.0, "h-1");
        assert_eq!(exp[0].released_at, UnixMillis(99));
        let faults = sink.faults.lock().unwrap_or_else(PoisonError::into_inner);
        let got: Vec<(Stage, &str)> = faults
            .iter()
            .map(|f| (f.stage, f.detail.as_str()))
            .collect();
        assert_eq!(
            got,
            vec![
                (Stage::Settle, "lookup:boom"),
                (Stage::Settle, "overdraft:50:overdue=true"),
                (Stage::Settle, "settle:60:overdue=false:db"),
                (Stage::Release, "release:err"),
            ]
        );
    }
}
