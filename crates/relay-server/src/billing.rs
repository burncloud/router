//! 计费装配：连接 Postgres、执行 billing 的迁移，把 `PostgresWallet` 交给网关服务做冻结、结算、释放和开户入账。

use std::collections::HashSet;
use std::future::Future;
use std::pin::pin;
use std::sync::{Arc, Mutex, PoisonError};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use billing::model::{PendingHold, PricingBasis};
use billing_postgres::{
    HoldScanner, HoldUsageLookup, PostgresError, PostgresWallet, ResolvedHoldUsage, ScanAlert,
    ScanReport,
};
use kernel::model::{AccountId, RequestId, UnixMillis};
use kernel::ports::Clock;
use runtime::events::{Fault, HoldExpiredReleased, Stage};
use runtime::ports::Report;
use tokio::task::JoinHandle;

/// 进程内正在执行上游转发的未结束冻结集合，避免管理接口或扫描器误释处理中的请求。
#[derive(Debug, Clone, Default)]
pub struct ActiveHolds(Arc<Mutex<HashSet<(AccountId, RequestId)>>>);

impl ActiveHolds {
    /// 登记一笔已冻结并进入上游调用的请求；若此前未登记则返回 `true`。
    #[must_use]
    pub fn insert(&self, account: AccountId, request: RequestId) -> bool {
        self.0
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .insert((account, request))
    }

    /// 移除一笔已结束或已转入挂起态的请求。
    pub fn remove(&self, account: &AccountId, request: &RequestId) {
        self.0
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .remove(&(account.clone(), request.clone()));
    }

    /// 判断请求是否仍在本进程处理中。
    #[must_use]
    pub fn contains(&self, account: &AccountId, request: &RequestId) -> bool {
        self.0
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .contains(&(account.clone(), request.clone()))
    }
}

#[derive(Debug, Clone, Copy)]
struct InFlight;

struct ActiveLookup(ActiveHolds);

impl HoldUsageLookup for ActiveLookup {
    type Error = InFlight;

    fn lookup(
        &self,
        pending: &PendingHold,
        _basis: Option<&PricingBasis>,
    ) -> impl Future<Output = Result<Option<ResolvedHoldUsage>, InFlight>> + Send {
        let out = if self.0.contains(&pending.account, &pending.request) {
            Err(InFlight)
        } else {
            Ok(None)
        };
        std::future::ready(out)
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

/// 执行一轮挂起冻结扫描（跳过 `active` 中处理中的请求）并将告警分发到 [`Report`]。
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
    let scanner = HoldScanner::with_lookup(wallet, ActiveLookup(active.clone()));
    let report_out = scanner.scan_once(now).await?;
    for alert in &report_out.alerts {
        dispatch_alert(alert, report);
    }
    Ok(report_out)
}

/// 在后台按固定周期（默认 `DEFAULT_SCAN_INTERVAL` = 10 分钟）驱动挂起冻结扫描，收到关闭信号后退出。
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
    tokio::spawn(async move {
        let mut tick = tokio::time::interval(interval);
        tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        let mut stop = pin!(shutdown);
        loop {
            tokio::select! {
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
                hold: pending.hold.clone(),
                held: pending.amount,
                created_at: pending.created_at,
                released_at: *released_at,
            });
            return;
        }
        ScanAlert::LookupFailed { detail, .. } if detail == "InFlight" => return,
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
    use billing_postgres::ScanAlert;
    use kernel::model::{AccountId, Currency, KeyId, Money, RequestId, UnixMillis};
    use relay_gateway::{
        ChannelFailed, Fault, MeterFailed, Report, Shortfall, UsageUnreadableRatio,
    };
    use runtime::events::{HoldExpiredReleased, SettlementCapped, Stage, UsageUnreadable};

    use super::{dispatch_alert, ActiveHolds};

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
    fn active_holds_and_dispatch_alert_cover_all_variants() {
        let active = ActiveHolds::default();
        let (acct, req) = (AccountId("a".into()), RequestId("r".into()));
        assert!(!active.contains(&acct, &req));
        assert!(active.insert(acct.clone(), req.clone()));
        assert!(!active.insert(acct.clone(), req.clone()));
        assert!(active.contains(&acct, &req));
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
        let sink = Sink::default();
        for alert in [
            ScanAlert::ExpiredReleased {
                pending: pending.clone(),
                released_at: UnixMillis(99),
            },
            ScanAlert::LookupFailed {
                pending: pending.clone(),
                detail: String::from("InFlight"),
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
        assert_eq!((exp[0].hold.0.as_str(), exp[0].released_at), ("h-1", UnixMillis(99)));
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
