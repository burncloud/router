//! 计费装配：连接 Postgres、执行 billing 的迁移，把 `PostgresWallet` 交给网关服务做冻结、结算、释放和开户入账。

use std::future::Future;
use std::pin::pin;
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use billing_postgres::{HoldScanner, PostgresError, PostgresWallet, ScanAlert, ScanReport};
use kernel::model::UnixMillis;
use kernel::ports::Clock;
use runtime::events::{Fault, HoldExpiredReleased, Stage};
use runtime::ports::Report;
use tokio::task::JoinHandle;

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

/// 执行一轮挂起冻结扫描并将全部告警分发到 [`Report`]。
///
/// # Errors
///
/// 无法列出未结束冻结时返回 [`PostgresError`]。
pub async fn scan_holds_once<C: Clock + Send + Sync, R: Report>(
    wallet: &PostgresWallet<C>,
    now: UnixMillis,
    report: &R,
) -> Result<ScanReport, PostgresError> {
    let report_out = HoldScanner::new(wallet).scan_once(now).await?;
    for alert in &report_out.alerts {
        dispatch_alert(alert, report);
    }
    Ok(report_out)
}

/// 在后台按固定周期（默认 `DEFAULT_SCAN_INTERVAL` = 10 分钟）驱动挂起冻结扫描，收到关闭信号后退出。
#[must_use]
pub fn spawn_hold_scanner<C, R, F>(
    wallet: Arc<PostgresWallet<C>>,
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
    tokio::spawn(async move {
        let mut tick = tokio::time::interval(interval);
        tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        let mut stop = pin!(shutdown);
        loop {
            tokio::select! {
                _ = tick.tick() => {
                    if let Err(err) = scan_holds_once(&wallet, clock.now(), &report).await {
                        report.fault(&Fault {
                            stage: Stage::Settle,
                            request: None,
                            account: None,
                            attempts: 1,
                            detail: format!("hold_scanner_failed:{err:?}"),
                        });
                    }
                }
                () = &mut stop => break,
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
            format!("settle:{}:overdue={overdue_24h}:{detail}", amount.minor_units),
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
