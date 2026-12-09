#![forbid(unsafe_code)]
#![deny(warnings)]
use std::env;
use std::io;
use std::path::PathBuf;
use std::process::ExitCode;
use std::sync::Arc;
use std::{
    future::Future,
    pin::{pin, Pin},
    time::Duration,
};

use relay_gateway::{Fault, RelayGateway, Report};
use relay_openai::OpenAiChat;
use relay_server::chat::{
    ActiveTasks, ChatServices, NoLimitReport, PendingSettlements, StderrReport, UnflushedSettlement,
};
use relay_server::{billing, catalog, identity, pricing, ModelConfig};
use relay_server::{Bound, Config, ConfigError, ServeError};
use runtime::events::Stage;
use tokio::runtime::Builder;
#[cfg(unix)]
use tokio::signal::unix::{signal, SignalKind};
use tokio::sync::{mpsc, oneshot};
use tokio::task::JoinHandle;
const LEASE_LOSS_DRAIN: Duration = Duration::from_secs(5);
const SERVE_SHUTDOWN_DRAIN: Duration = Duration::from_secs(20);
const SHUTDOWN_DRAIN: Duration = Duration::from_secs(30);
const FLUSH_JOIN_LIMIT: Duration = Duration::from_secs(6);
type LostRx = oneshot::Receiver<Result<(), billing::BillingError>>;
fn write_err<W: io::Write + Send + 'static>(mut w: W, msg: String, limit: Duration) -> bool {
    let (tx, rx) = std::sync::mpsc::sync_channel(1);
    let ok = std::thread::Builder::new().spawn(move || drop((writeln!(w, "{msg}"), tx.send(()))));
    ok.is_ok_and(|_| rx.recv_timeout(limit).is_ok())
}
fn main() -> ExitCode {
    let stop_at = Arc::new(std::sync::OnceLock::new());
    match run(&stop_at) {
        Ok(()) => ExitCode::SUCCESS,
        Err(error) => {
            let cap = stop_at.get().map_or(Duration::from_millis(200), |t| {
                SHUTDOWN_DRAIN
                    .saturating_sub(t.elapsed())
                    .min(Duration::from_millis(200))
            });
            let _ = write_err(io::stderr(), error.to_string(), cap);
            ExitCode::from(1 + u8::from(matches!(error, MainError::Usage)))
        }
    }
}
fn run(stop_at: &StopAt) -> Result<(), MainError> {
    let path = config_path()?;
    let config = Config::load(&path).map_err(MainError::Config)?;
    let runtime = Builder::new_multi_thread()
        .enable_io()
        .enable_time()
        .build()
        .map_err(MainError::Runtime)?;
    let res = runtime.block_on(listen(config, Arc::clone(stop_at)));
    let left = stop_at.get().map_or(Duration::from_secs(2), |t| {
        SHUTDOWN_DRAIN
            .saturating_sub(t.elapsed())
            .min(Duration::from_secs(2))
    });
    if shutdown_fast(res.is_err(), left.is_zero()) {
        runtime.shutdown_background();
    } else {
        runtime.shutdown_timeout(left);
    }
    res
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
macro_rules! main_h { ($($tt:tt)*) => { $($tt)* }; }
main_h! {
    type UnflushedJob = JoinHandle<Vec<UnflushedSettlement>>; type BgStop = oneshot::Sender<()>; type StopAt = Arc<std::sync::OnceLock<std::time::Instant>>;
    type LockRes = Result<Result<(), billing::BillingError>, MainError>; type LockPair = (BgStop, JoinHandle<Result<(), billing::BillingError>>);
    type ChatBundle = (catalog::Routes<supply_postgres::PostgresCatalog>, RelayGateway<relay_server::chat::TrackedChatServices<NoLimitReport, pricing::PostgresPrices, StderrReport>>, billing::FencedWallet, billing::ActiveHolds, ActiveTasks, PendingSettlements, StderrReport);
    struct BgTasks(BgStop, JoinHandle<()>, BgStop, UnflushedJob, JoinHandle<()>);
    fn spawn_bg(fenced: billing::FencedWallet, act: billing::ActiveHolds, pend: &PendingSettlements, rep: &StderrReport) -> BgTasks { let ((tx, rx), (fl_tx, fl_rx)) = (oneshot::channel::<()>(), oneshot::channel::<()>()); let ((ev_tx, mut ev_rx), iv) = (mpsc::unbounded_channel(), (LEASE_LOSS_DRAIN, Duration::from_secs(10))); let fl = pend.spawn_flusher(fenced.wallet(), act.clone(), Some(fenced.lease()), Some(ev_tx), iv, fl_rx); let ru = rep.clone(); let rt = tokio::spawn(async move { while let Some(item) = ev_rx.recv().await { emit_unflushed(&ru, &item); } }); let sc = billing::spawn_hold_scanner(fenced, act, billing::SystemClock, rep.clone(), billing_postgres::DEFAULT_SCAN_INTERVAL, async move { drop(rx.await) }); BgTasks(tx, sc, fl_tx, fl, rt) }
    fn spawn_signal(stop_at: &StopAt) -> Result<(oneshot::Receiver<()>, JoinHandle<()>), MainError> { #[cfg(unix)] let (mut t, mut i) = (signal(SignalKind::terminate()).map_err(MainError::Signal)?, signal(SignalKind::interrupt()).map_err(MainError::Signal)?); #[cfg(windows)] let mut ctrl_c = tokio::signal::windows::ctrl_c().map_err(MainError::Signal)?; let ((tx, rx), stop_c) = (oneshot::channel(), Arc::clone(stop_at)); let h = tokio::spawn(async move { #[cfg(unix)] tokio::select! { _ = t.recv() => {} _ = i.recv() => {} } #[cfg(windows)] let _ = ctrl_c.recv().await; let _ = stop_c.set(std::time::Instant::now()); let _ = tx.send(()); }); Ok((rx, h)) }
    async fn stop_task<T>(mut h: JoinHandle<T>, step_cap: Duration, total_dl: tokio::time::Instant) -> Option<T> { let step_dl = total_dl.min(tokio::time::Instant::now() + step_cap); if let Ok(Ok(v)) = tokio::time::timeout_at(step_dl, &mut h).await { return Some(v); } h.abort(); let join_dl = total_dl.min(tokio::time::Instant::now() + Duration::from_millis(200)); let _ = tokio::time::timeout_at(join_dl, h).await; None }
    fn settle_fault<R: Report>(rep: &R, request: Option<kernel::model::RequestId>, account: Option<kernel::model::AccountId>, detail: String) { rep.fault(&Fault { stage: Stage::Settle, request, account, attempts: 1, detail }); }
    fn shutdown_deadline(stop_at: Option<std::time::Instant>, saw_loss: bool) -> tokio::time::Instant { let now = tokio::time::Instant::now(); let end = stop_at.map_or(now, tokio::time::Instant::from_std) + SHUTDOWN_DRAIN; if saw_loss { end.min(now + LEASE_LOSS_DRAIN) } else { end } }
    const SPOOL_DRAIN_RESERVE: Duration = Duration::from_secs(2);
    async fn finish_bg(BgTasks(stop_tx, scan, fl_tx, flush, rep_t): BgTasks, pend: &PendingSettlements, rep: &StderrReport, (l_tx, mut lock_task): LockPair, (fenced, clean_ok, dl): (&billing::FencedWallet, bool, tokio::time::Instant)) -> (Result<(), MainError>, LockRes) { let mut l_tx = Some(l_tx); let _ = (stop_tx.send(()), fl_tx.send(())); let prep_dl = dl.checked_sub(SPOOL_DRAIN_RESERVE).unwrap_or(dl); let (_, fl_rem) = tokio::join!(stop_task(scan, LEASE_LOSS_DRAIN, prep_dl), stop_task(flush, FLUSH_JOIN_LIMIT, prep_dl)); let rem = fl_rem.as_deref().map_or_else(|| pend.unflushed(), <[UnflushedSettlement]>::to_vec); report_remaining(rep, &rem); let raw = pend.drain_spool_until(dl.min(tokio::time::Instant::now() + LEASE_LOSS_DRAIN)).await; if let Err(ref err) = raw { settle_fault(rep, None, None, format!("spool_drain_failed:{err}")); if matches!(err.kind(), io::ErrorKind::TimedOut) { let _ = l_tx.take().map(|tx| tx.send(())); if let Err(e2) = pend.wait_spool_exit_until(dl).await { settle_fault(rep, None, None, format!("spool_drain_failed:{e2}")); } } } let _ = stop_task(rep_t, LEASE_LOSS_DRAIN, dl).await; if clean_ok && fl_rem.is_some() && raw.is_ok() && pend.is_clean() && l_tx.is_some() { let _ = tokio::time::timeout_at(dl, fenced.clear_spool_bound()).await; } let _ = l_tx.map(|tx| tx.send(())); let lres = if let Ok(joined) = tokio::time::timeout_at(dl, &mut lock_task).await { joined.map_err(|e| ie(io::Error::other(e))) } else { lock_task.abort(); Err(ie(io::Error::new(io::ErrorKind::TimedOut, "lease timeout"))) }; (raw.map_err(ie), lres) }
    fn emit_unflushed<R: Report>(rep: &R, item: &UnflushedSettlement) { let (h, m, r) = (&item.hold.0, item.amount.minor_units, &item.reason); settle_fault(rep, Some(item.request.clone()), Some(item.account.clone()), format!("unflushed_settlement:{h}:{m}:{r}")); }
    fn default_spool_base() -> io::Result<std::path::PathBuf> { let non_empty = |k| env::var_os(k).filter(|v| !v.is_empty()).map(std::path::PathBuf::from); #[cfg(windows)] let base = non_empty("LOCALAPPDATA").map(|d| d.join("burncloud-relay").join("pending-settlements")); #[cfg(not(windows))] let base = non_empty("XDG_STATE_HOME").map(|d| d.join("burncloud-relay").join("pending-settlements")).or_else(|| non_empty("HOME").map(|d| d.join(".burncloud-relay").join("pending-settlements"))); base.ok_or_else(|| io::Error::other("missing persistent state dir")) }
    fn report_remaining<R: Report>(rep: &R, items: &[UnflushedSettlement]) { for item in items.iter().filter(|u| u.reason == "storage_unavailable" || u.reason.starts_with("spool_failed:") || u.reason.starts_with("spool_remove_failed:") || u.reason.starts_with("unpersisted_settlement:")) { emit_unflushed(rep, item); } }
    const fn shutdown_fast(is_err: bool, left_zero: bool) -> bool { is_err || left_zero }
    const fn needs_bind(bound: bool) -> bool { !bound }
    const fn can_clear_bound(res_ok: bool, saw_loss: bool, lost: Option<bool>, drained: bool) -> bool { res_ok && !saw_loss && lost.is_none() && drained }
    async fn open_spool(db: &relay_server::DatabaseConfig, lock: &billing::InstanceLock, active: &billing::ActiveHolds) -> Result<(PendingSettlements, bool), MainError> { let base = match db.pending_settlements_dir() { Some(d) => d.to_path_buf(), None => default_spool_base().map_err(ie)? }; let (tag, marker, bound) = (lock.spool_tag().to_owned(), lock.spool_marker().to_owned(), lock.spool_bound()); let (spool, act_c) = (base.join(&tag), active.clone()); let p = tokio::task::spawn_blocking(move || PendingSettlements::open_bound(spool, &act_c, &marker, bound)).await.map_err(|e| ie(io::Error::other(e)))?.map_err(ie)?; Ok((p, bound)) }
    async fn bind_or_unbind(addr: std::net::SocketAddr, chat: Option<&(ChatBundle, bool)>) -> Result<Bound, MainError> { match Bound::bind(addr).await { Ok(b) => Ok(b), Err(e) => { if let Some(((_, _, f, _, _, _, _), true)) = chat { let _ = f.clear_spool_bound().await; } Err(MainError::Serve(e)) } } }
}
async fn listen(config: Config, stop_at: StopAt) -> Result<(), MainError> {
    let (mut sig_rx, sig_t) = spawn_signal(&stop_at)?;
    let mut held = None;
    let init = tokio::select! {
        biased;
        _ = &mut sig_rx => Ok(None),
        res = listen_init(&config, &mut held) => res.map(Some),
    };
    let res = match init {
        Ok(Some((chat, bound))) => {
            serve_bound(
                config.admin().cloned(),
                chat,
                held.take(),
                bound,
                sig_rx,
                &stop_at,
            )
            .await
        }
        Ok(None) => Ok(()),
        Err(e) => Err(e),
    };
    sig_t.abort();
    if let Some(l) = held {
        let dl = shutdown_deadline(stop_at.get().copied(), false);
        let _ = tokio::time::timeout_at(dl, l.try_release()).await;
    }
    res
}
async fn listen_init(
    config: &Config,
    held: &mut Option<billing::InstanceLock>,
) -> Result<(Option<ChatBundle>, Bound), MainError> {
    let chat = if let Some((db, up)) = config.database().zip(config.upstream()) {
        let lock = held.insert(
            billing::InstanceLock::try_acquire(db.url(), billing::InstanceLock::DEFAULT_TTL)
                .await
                .map_err(ie)?
                .ok_or_else(|| ie(io::Error::other("billing instance lease already held")))?,
        );
        let fenced = lock.connect_wallet().await.map_err(ie)?;
        let (active, wl) = (billing::ActiveHolds::default(), fenced.wallet());
        let (pending, bound) = open_spool(db, lock, &active).await?;
        let (ks, ct) = identity::connect_with_customers(db.identity_url(), Arc::clone(&wl))
            .await
            .map_err(ie)?;
        let (cat, list) = catalog::connect_pair(db.url()).await.map_err(ie)?;
        let (rt, pr) = (
            catalog::Routes::new(cat),
            pricing::connect(db.url()).await.map_err(ie)?,
        );
        let lim = config.models().iter().map(ModelConfig::limit);
        let (ad, uc) = (
            OpenAiChat::new(lim).map_err(ie)?,
            up.channels_client(config.channels()).map_err(ie)?,
        );
        let fresh = needs_bind(bound);
        if fresh {
            lock.mark_spool_bound().await.map_err(ie)?;
        }
        let rep = StderrReport::stderr();
        active.bind_lease(lock.guard());
        let svc = ChatServices::new(Arc::new(ks), wl, ad, uc, pr, NoLimitReport, rep.clone())
            .with_listings(list)
            .with_customer_types(ct)
            .with_fenced_pending(&fenced, active.clone(), pending.clone());
        let (tasks, gw) = (svc.tasks(), RelayGateway::new(svc));
        Some(((rt, gw, fenced, active, tasks, pending, rep), fresh))
    } else {
        None
    };
    if held.as_ref().is_some_and(|l| !l.guard().is_valid()) {
        return Err(ie(io::Error::other("lease lost")));
    }
    let bound = bind_or_unbind(config.listen(), chat.as_ref()).await?;
    Ok((chat.map(|(c, _)| c), bound))
}
async fn serve_bound(
    admin: Option<relay_server::AdminCredential>,
    chat: Option<ChatBundle>,
    lock: Option<billing::InstanceLock>,
    bound: Bound,
    sig_rx: oneshot::Receiver<()>,
    stop_at: &StopAt,
) -> Result<(), MainError> {
    let shutdown = async move { drop(sig_rx.await) };
    if let (Some((r, g, fenced, active, tasks, pend, rep_end)), Some(lock)) = (chat, lock) {
        let bg = spawn_bg(fenced.clone(), active, &pend, &rep_end);
        let (guard, (l_tx, l_rx)) = (lock.guard(), oneshot::channel());
        let (mut lost_rx, lock_task) = lock.watch(l_rx);
        let srv = |rx: oneshot::Receiver<()>| {
            bound.serve_chat(admin, r, g, async move { drop(rx.await) })
        };
        let gl = guard.wait_lost();
        let cfg = (&tasks, LEASE_LOSS_DRAIN, SERVE_SHUTDOWN_DRAIN);
        let (res, saw_loss, lost) = serve_with_lease(srv, shutdown, gl, &mut lost_rx, cfg).await;
        let dl = shutdown_deadline(stop_at.get().copied(), saw_loss);
        let drained = tokio::select! { biased; () = tasks.drain() => true, () = std::future::ready(()) => false };
        let clean_ok = can_clear_bound(res.is_ok(), saw_loss, lost, drained);
        let (spool_res, lres) = finish_bg(
            bg,
            &pend,
            &rep_end,
            (l_tx, lock_task),
            (&fenced, clean_ok, dl),
        )
        .await;
        let lost = merge_lost(lost, &mut lost_rx).or_else(|| saw_loss.then_some(false));
        shutdown_outcome(res, lost, lres)?;
        spool_res
    } else {
        bound.serve(admin, shutdown).await.map_err(MainError::Serve)
    }
}
fn merge_lost(lost: Option<bool>, rx: &mut LostRx) -> Option<bool> {
    lost.or_else(|| rx.try_recv().ok().map(|r| r.is_ok()))
}
async fn abort_and_wait(tasks: &ActiveTasks) {
    tasks.abort_all();
    let _ = tokio::time::timeout(Duration::from_secs(1), tasks.drain()).await;
}
async fn serve_with_lease<
    S: Future<Output = Result<(), ServeError>>,
    Sh: Future<Output = ()>,
    L: Future<Output = ()>,
>(
    serve: impl FnOnce(oneshot::Receiver<()>) -> S,
    shutdown: Sh,
    guard_lost: L,
    lost_rx: &mut LostRx,
    (tasks, limit, stop_limit): (&ActiveTasks, Duration, Duration),
) -> (Result<(), ServeError>, bool, Option<bool>) {
    let (srv_tx, srv_rx) = oneshot::channel();
    let (mut srv_tx, mut stopping, mut saw_loss) = (Some(srv_tx), false, false);
    let (mut srv_out, mut armed) = (None, false);
    let (mut srv, mut shutdown, mut gl) = (pin!(serve(srv_rx)), pin!(shutdown), pin!(guard_lost));
    let (mut dr, mut dl) = (pin!(tasks.drain()), pin!(tokio::time::sleep(stop_limit)));
    let arm = |dl: &mut Pin<&mut tokio::time::Sleep>, armed: &mut bool, dur: Duration| {
        let next = tokio::time::Instant::now() + dur;
        let cur = dl.as_ref().deadline();
        dl.as_mut().reset(if *armed { cur.min(next) } else { next });
        *armed = true;
    };
    loop {
        tokio::select! {
            biased;
            res = &mut *lost_rx => {
                if let Some(tx) = srv_tx.take() { let _ = tx.send(()); }
                abort_and_wait(tasks).await;
                let cap = tokio::time::Instant::now() + limit;
                let end = if armed { dl.as_ref().deadline().min(cap) } else { cap };
                let r = match srv_out {
                    Some(r) => r,
                    None => tokio::time::timeout_at(end, srv).await.unwrap_or(Ok(())),
                };
                return (r, true, res.ok().map(|v| v.is_ok()));
            }
            () = gl.as_mut(), if !saw_loss => {
                saw_loss = true;
                if let Some(tx) = srv_tx.take() { let _ = tx.send(()); }
                abort_and_wait(tasks).await;
                arm(&mut dl, &mut armed, limit);
            }
            r = srv.as_mut(), if srv_out.is_none() => {
                srv_out = Some(r);
                arm(&mut dl, &mut armed, if saw_loss { limit } else { stop_limit });
            }
            () = shutdown.as_mut(), if !stopping => {
                stopping = true;
                if let Some(tx) = srv_tx.take() { let _ = tx.send(()); }
                arm(&mut dl, &mut armed, stop_limit);
            }
            () = dr.as_mut(), if srv_out.is_some() => {
                return (srv_out.unwrap_or(Ok(())), saw_loss, merge_lost(None, lost_rx));
            }
            () = dl.as_mut(), if armed => {
                abort_and_wait(tasks).await;
                let r = srv_out.unwrap_or(Ok(())).and_then(|()| {
                    Err(ServeError::Serve(io::Error::new(
                        io::ErrorKind::TimedOut,
                        "shutdown drain timed out",
                    )))
                });
                return (r, saw_loss, merge_lost(None, lost_rx));
            }
        }
    }
}
fn shutdown_outcome(
    serve: Result<(), ServeError>,
    lost_fenced: Option<bool>,
    lock: Result<Result<(), billing::BillingError>, MainError>,
) -> Result<(), MainError> {
    if let Some(fenced) = lost_fenced {
        let m = ["lease lost; fencing failed", "lease lost"][usize::from(fenced)];
        return Err(ie(io::Error::other(m)));
    }
    serve.map_err(MainError::Serve)?;
    lock?.map_err(ie)
}
#[cfg(test)]
mod tests {
    use super::{
        can_clear_bound, emit_unflushed, ie, merge_lost, needs_bind, report_remaining,
        serve_with_lease, shutdown_deadline, shutdown_fast, shutdown_outcome, stop_task, write_err,
        MainError, LEASE_LOSS_DRAIN, SHUTDOWN_DRAIN,
    };
    use ::billing::model::HoldId;
    use kernel::model::{AccountId, Currency, Money, RequestId};
    use relay_gateway::Spawn as _;
    use relay_server::billing::BillingError;
    use relay_server::chat::{ActiveTasks, JsonReport, UnflushedSettlement};
    use relay_server::ServeError;
    use std::sync::{Arc, Mutex};
    use std::{future::pending, io, time::Duration, time::Instant};
    use tokio::sync::oneshot::{self, error::TryRecvError, Receiver, Sender};
    macro_rules! mk_lost { ($($r:expr),*) => { $({ let (t, x) = oneshot::channel(); drop(t.send($r)); x })* }; }
    macro_rules! run_t { ($($tt:tt)*) => { $($tt)* }; }
    run_t! {
        #[derive(Clone, Default)] struct Buf(Arc<Mutex<Vec<u8>>>); impl io::Write for Buf { fn write(&mut self, b: &[u8]) -> io::Result<usize> { self.0.lock().unwrap().extend_from_slice(b); Ok(b.len()) } fn flush(&mut self) -> io::Result<()> { Ok(()) } }
        struct BlockW(std::sync::mpsc::Receiver<()>); impl io::Write for BlockW { fn write(&mut self, b: &[u8]) -> io::Result<usize> { let _ = self.0.recv(); Ok(b.len()) } fn flush(&mut self) -> io::Result<()> { Ok(()) } }
        async fn ws(rx: Receiver<()>, keep: Option<Sender<()>>, hang: bool) -> Result<(), ServeError> { drop(rx.await); if hang { let _k = keep; pending::<()>().await; } Ok(()) }
        fn hang_act() -> (ActiveTasks, Receiver<()>) { let (act, (tx, rx)) = (ActiveTasks::default(), oneshot::channel::<()>()); act.spawn(async move { let _k = tx; pending::<()>().await; }); (act, rx) }
    }
    #[tokio::test]
    async fn shutdown_and_lease_loss_drain_work() {
        run_t! {
            macro_rules! lim { ($f:expr) => { tokio::time::timeout(Duration::from_millis(600), $f).await.unwrap() }; }
            let ((be, ms, addr), (_t0, mut r0)) = ((|| BillingError::Connect(sqlx::Error::PoolClosed), Duration::from_millis, ([127, 0, 0, 1], 0).into()), oneshot::channel()); let se = || ServeError::Bind(addr, io::Error::other("b")); let (e1, e2) = (shutdown_outcome(Ok(()), Some(true), Ok(Ok(()))).unwrap_err(), shutdown_outcome(Ok(()), Some(false), Ok(Ok(()))).unwrap_err());
            assert!(shutdown_outcome(Ok(()), None, Ok(Ok(()))).is_ok() && e1.to_string().contains("lease lost") && e2.to_string().contains("fencing failed") && shutdown_outcome(Ok(()), None, Ok(Err(be()))).is_err() && shutdown_outcome(Ok(()), None, Err(ie(io::Error::other("j")))).is_err() && matches!(shutdown_outcome(Err(se()), None, Ok(Ok(()))), Err(MainError::Serve(_))) && merge_lost(None, &mut r0).is_none() && merge_lost(Some(false), &mut r0) == Some(false) && merge_lost(None, &mut mk_lost!(Ok(()))) == Some(true) && merge_lost(None, &mut mk_lost!(Err(be()))) == Some(false) && !shutdown_fast(false, false) && shutdown_fast(true, false) && shutdown_fast(false, true) && needs_bind(false) && !needs_bind(true) && can_clear_bound(true, false, None, true) && !can_clear_bound(false, false, None, true) && !can_clear_bound(true, true, None, true) && !can_clear_bound(true, false, Some(false), true) && !can_clear_bound(true, false, None, false));
            let (act, f_ok, f_hg) = (ActiveTasks::default(), |rx| ws(rx, None, false), |rx| ws(rx, None, true)); let ((c50, c20), (drop_tx, mut drop_rx), mut r2, (bg_h, mut bg_rx)) = (((&act, ms(50), ms(50)), (&act, ms(20), ms(20))), oneshot::channel(), mk_lost!(Ok(())), hang_act()); let (ok, t0, lost) = (lim!(serve_with_lease(f_ok, async {}, pending(), &mut r0, c50)), Instant::now(), lim!(serve_with_lease(|rx| ws(rx, Some(drop_tx), true), pending(), pending(), &mut r2, (&bg_h, ms(30), ms(30)))));
            assert!(ok.0.is_ok() && !ok.1 && ok.2.is_none() && lost.0.is_ok() && lost.1 && lost.2 == Some(true) && t0.elapsed() < ms(400) && drop_rx.try_recv() == Err(TryRecvError::Closed) && bg_rx.try_recv() == Err(TryRecvError::Closed)); let (race, ((gl_h, mut gl_rx), (_l6, mut r6)), ((dup_h, mut dup_rx), (l8, mut r8))) = (lim!(serve_with_lease(f_hg, async {}, pending(), &mut mk_lost!(Err(be())), c20)), (hang_act(), oneshot::channel()), (hang_act(), oneshot::channel())); tokio::spawn(async move { tokio::time::sleep(ms(15)).await; let _ = l8.send(Ok(())); });
            let (t_gl, gl_res) = (Instant::now(), lim!(serve_with_lease(f_ok, pending(), async {}, &mut r6, (&gl_h, ms(400), ms(400))))); let (gl_dt, t_sh, sh_gl) = (t_gl.elapsed(), Instant::now(), lim!(serve_with_lease(f_hg, async {}, tokio::time::sleep(ms(10)), &mut r6, (&ActiveTasks::default(), ms(20), ms(300))))); let (sh_dt, dup_res, (ntx, mut nrx)) = (t_sh.elapsed(), lim!(serve_with_lease(f_hg, pending(), async {}, &mut r8, (&dup_h, ms(200), ms(200)))), oneshot::channel::<()>()); gl_h.spawn(async move { let _ = ntx.send(()); });
            let (buf, (btx, brx)) = (Buf::default(), std::sync::mpsc::channel()); let (w_ok, t_w, w_to) = (write_err(buf.clone(), "err".into(), ms(200)), Instant::now(), write_err(BlockW(brx), "x".into(), ms(20))); let w_dt = t_w.elapsed(); drop(btx); assert!(w_ok && *buf.0.lock().unwrap() == b"err\n" && !w_to && w_dt < ms(250) && race.0.is_ok() && race.1 && race.2 == Some(false) && gl_res.0.is_ok() && gl_res.1 && gl_res.2.is_none() && gl_dt < ms(250) && gl_rx.try_recv() == Err(TryRecvError::Closed) && nrx.try_recv() == Err(TryRecvError::Closed) && sh_gl.0.is_err() && sh_gl.1 && sh_gl.2.is_none() && sh_dt < ms(250) && dup_res.0.is_ok() && dup_res.1 && dup_res.2 == Some(true) && dup_rx.try_recv() == Err(TryRecvError::Closed));
            let ((stop_h, mut stop_rx), (l4, mut r4), (gate_tx, gate_rx)) = (hang_act(), oneshot::channel(), oneshot::channel::<()>()); tokio::spawn(async move { drop((gate_rx.await, l4.send(Ok(())))) }); let (stop_res, mid) = (lim!(serve_with_lease(f_hg, async {}, pending(), &mut r0, (&stop_h, ms(20), ms(25)))), lim!(serve_with_lease(|rx| async move { let _ = (ws(rx, None, false).await, gate_tx.send(())); pending().await }, async {}, pending(), &mut r4, c20))); let ((drain_h, mut end_rx), (l7, mut r7), (cls_tx, mut cls_rx)) = (hang_act(), oneshot::channel(), oneshot::channel()); drop(cls_tx); tokio::spawn(async move { tokio::time::sleep(ms(10)).await; let _ = l7.send(Ok(())); }); let (end_res, cls_res, err) = (lim!(serve_with_lease(f_ok, async {}, pending(), &mut r7, (&drain_h, ms(200), ms(200)))), lim!(serve_with_lease(f_ok, pending(), pending(), &mut cls_rx, c20)), lim!(serve_with_lease(|_| async { Err(se()) }, pending(), pending(), &mut r0, c20))); assert!(stop_res.0.is_err() && !stop_res.1 && stop_res.2.is_none() && stop_rx.try_recv() == Err(TryRecvError::Closed) && mid.0.is_ok() && mid.1 && mid.2 == Some(true) && end_res.0.is_ok() && end_res.1 && end_res.2 == Some(true) && end_rx.try_recv() == Err(TryRecvError::Closed) && cls_res.0.is_ok() && cls_res.1 && cls_res.2.is_none() && err.0.is_err() && !err.1 && err.2.is_none());
            let (((cap_h, mut cap_rx), t1), (rbuf, amt), (stx, mut srx)) = ((hang_act(), Instant::now()), (Buf::default(), Money { currency: Currency::Usd, minor_units: 7 }), oneshot::channel::<()>()); let dl_t = tokio::time::Instant::now() + ms(500); let (cap_res, st_ok, st_no) = (lim!(serve_with_lease(f_ok, async {}, pending(), &mut r0, (&cap_h, ms(20), ms(25)))), stop_task(tokio::spawn(async { 7_u8 }), ms(200), dl_t).await, stop_task(tokio::spawn(async move { let _k = stx; pending::<()>().await; }), ms(15), dl_t).await); let (rep, mk) = (JsonReport::with_writer(rbuf.clone()), |s: &str| UnflushedSettlement { account: AccountId("a".into()), request: RequestId("r".into()), hold: HoldId("h".into()), amount: amt, reason: s.into() }); emit_unflushed(&rep, &mk("AlreadyReleased")); report_remaining(&rep, &[mk("AlreadyReleased"), mk("storage_unavailable"), mk("spool_failed:disk"), mk("spool_remove_failed:perm"), mk("unpersisted_settlement:full")]); let s = String::from_utf8(rbuf.0.lock().unwrap().clone()).unwrap(); let ls: Vec<&str> = s.lines().collect(); let snow = Instant::now(); let tnow = tokio::time::Instant::from_std(snow); let dl_loss = shutdown_deadline(Some(snow), true); assert!(shutdown_deadline(Some(snow), false) == tnow + SHUTDOWN_DRAIN && dl_loss >= tnow + LEASE_LOSS_DRAIN && dl_loss <= tokio::time::Instant::now() + LEASE_LOSS_DRAIN && shutdown_deadline(None, false) >= tnow + SHUTDOWN_DRAIN && cap_res.0.is_err() && !cap_res.1 && cap_res.2.is_none() && t1.elapsed() < ms(400) && cap_rx.try_recv() == Err(TryRecvError::Closed) && st_ok == Some(7) && st_no.is_none() && srx.try_recv() == Err(TryRecvError::Closed) && ls.len() == 5 && ls[0].contains("unflushed_settlement:h:7:AlreadyReleased") && ls[1].contains("unflushed_settlement:h:7:storage_unavailable") && ls[2].contains("unflushed_settlement:h:7:spool_failed:disk") && ls[3].contains("unflushed_settlement:h:7:spool_remove_failed:perm") && ls[4].contains("unflushed_settlement:h:7:unpersisted_settlement:full"));
        }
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
}
