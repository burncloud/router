#![forbid(unsafe_code)]
#![deny(warnings)]
use std::env;
use std::io;
use std::path::{Path, PathBuf};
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
const SERVE_SHUTDOWN_DRAIN: Duration = Duration::from_secs(15);
const SHUTDOWN_DRAIN: Duration = Duration::from_secs(30);
const FLUSH_JOIN_LIMIT: Duration = Duration::from_secs(12);
type LostRx = oneshot::Receiver<Result<(), billing::BillingError>>;
fn write_err<W: io::Write + Send + 'static>(mut w: W, msg: String, limit: Duration) -> bool {
    let (tx, rx) = std::sync::mpsc::sync_channel(1);
    let ok = std::thread::Builder::new().spawn(move || drop((writeln!(w, "{msg}"), tx.send(()))));
    ok.is_ok_and(|_| rx.recv_timeout(limit).is_ok())
}
fn main() -> ExitCode {
    match run() {
        Ok(()) => ExitCode::SUCCESS,
        Err(error) => {
            let _ = write_err(io::stderr(), error.to_string(), Duration::from_millis(200));
            ExitCode::from(1 + u8::from(matches!(error, MainError::Usage)))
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
    let res = runtime.block_on(listen(config));
    if res.is_err() {
        runtime.shutdown_background();
    } else {
        runtime.shutdown_timeout(Duration::from_secs(2));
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
type UnflushedJob = JoinHandle<Vec<UnflushedSettlement>>;
type BgStop = oneshot::Sender<()>;
struct BgTasks(BgStop, JoinHandle<()>, BgStop, UnflushedJob, JoinHandle<()>);
fn spawn_bg(
    fenced: billing::FencedWallet,
    act: billing::ActiveHolds,
    pend: &PendingSettlements,
    rep: &StderrReport,
) -> BgTasks {
    let ((tx, rx), (fl_tx, fl_rx)) = (oneshot::channel::<()>(), oneshot::channel::<()>());
    let ((ev_tx, mut ev_rx), iv) = (
        mpsc::unbounded_channel(),
        (LEASE_LOSS_DRAIN, Duration::from_secs(10)),
    );
    let (wl, lg) = (fenced.wallet(), Some(fenced.lease()));
    let fl = pend.spawn_flusher(wl, act.clone(), lg, Some(ev_tx), iv, fl_rx);
    let ru = rep.clone();
    let rt = tokio::spawn(async move {
        while let Some(item) = ev_rx.recv().await {
            emit_unflushed(&ru, &item);
        }
    });
    let (clk, s_iv, stop) = (
        billing::SystemClock,
        billing_postgres::DEFAULT_SCAN_INTERVAL,
        async move { drop(rx.await) },
    );
    let sc = billing::spawn_hold_scanner(fenced, act, clk, rep.clone(), s_iv, stop);
    BgTasks(tx, sc, fl_tx, fl, rt)
}
async fn listen(config: Config) -> Result<(), MainError> {
    let mut held = None;
    let res = listen_inner(config, &mut held).await;
    if let Some(l) = held {
        let _ = l.try_release().await;
    }
    res
}
async fn listen_inner(
    config: Config,
    held: &mut Option<billing::InstanceLock>,
) -> Result<(), MainError> {
    #[cfg(unix)]
    let mut terminate = signal(SignalKind::terminate()).map_err(MainError::Signal)?;
    #[cfg(unix)]
    let mut interrupt = signal(SignalKind::interrupt()).map_err(MainError::Signal)?;
    #[cfg(windows)]
    let mut ctrl_c = tokio::signal::windows::ctrl_c().map_err(MainError::Signal)?;
    let chat = if let Some((db, up)) = config.database().zip(config.upstream()) {
        let lock = held.insert(
            billing::InstanceLock::try_acquire(db.url(), billing::InstanceLock::DEFAULT_TTL)
                .await
                .map_err(ie)?
                .ok_or_else(|| ie(io::Error::other("billing instance lease already held")))?,
        );
        let fenced = lock.connect_wallet().await.map_err(ie)?;
        let (active, wl) = (billing::ActiveHolds::default(), fenced.wallet());
        let spool = db.pending_settlements_dir().map_or_else(
            || env::temp_dir().join(format!("burncloud-relay-pending-{}", lock.spool_tag())),
            Path::to_path_buf,
        );
        let act_c = active.clone();
        let pending = tokio::task::spawn_blocking(move || PendingSettlements::open(spool, &act_c))
            .await
            .map_err(|e| ie(io::Error::other(e)))?
            .map_err(ie)?;
        let w2 = Arc::clone(&wl);
        let (ks, ct) = identity::connect_with_customers(db.identity_url(), w2)
            .await
            .map_err(ie)?;
        let ks = Arc::new(ks);
        let (cat, list) = catalog::connect_pair(db.url()).await.map_err(ie)?;
        let rt = catalog::Routes::new(cat);
        let pr = pricing::connect(db.url()).await.map_err(ie)?;
        let lim = config.models().iter().map(ModelConfig::limit);
        let (ad, uc) = (
            OpenAiChat::new(lim).map_err(ie)?,
            up.channels_client(config.channels()).map_err(ie)?,
        );
        let rep = StderrReport::stderr();
        active.bind_lease(lock.guard());
        let svc = ChatServices::new(ks, wl, ad, uc, pr, NoLimitReport, rep.clone())
            .with_listings(list)
            .with_customer_types(ct)
            .with_fenced_pending(&fenced, active.clone(), pending.clone());
        let (tasks, gw) = (svc.tasks(), RelayGateway::new(svc));
        Some((rt, gw, fenced, active, tasks, pending, rep))
    } else {
        None
    };
    if held.as_ref().is_some_and(|l| !l.guard().is_valid()) {
        return Err(ie(io::Error::other("lease lost")));
    }
    let bound = Bound::bind(config.listen())
        .await
        .map_err(MainError::Serve)?;
    let admin = config.admin().cloned();
    let stop_at = Arc::new(std::sync::OnceLock::new());
    let stop_c = Arc::clone(&stop_at);
    let shutdown = async move {
        #[cfg(unix)]
        tokio::select! {
            _ = terminate.recv() => {}
            _ = interrupt.recv() => {}
        }
        #[cfg(windows)]
        let _pressed = ctrl_c.recv().await;
        let _ = stop_c.set(tokio::time::Instant::now());
    };
    if let (Some((r, g, fenced, active, tasks, pend, rep_end)), Some(lock)) = (chat, held.take()) {
        let bg = spawn_bg(fenced, active, &pend, &rep_end);
        let (guard, (l_tx, l_rx)) = (lock.guard(), oneshot::channel());
        let (mut lost_rx, lock_task) = lock.watch(l_rx);
        let srv = |rx: oneshot::Receiver<()>| {
            bound.serve_chat(admin, r, g, async move { drop(rx.await) })
        };
        let gl = guard.wait_lost();
        let cfg = (&tasks, LEASE_LOSS_DRAIN, SERVE_SHUTDOWN_DRAIN);
        let (res, saw_loss, lost) = serve_with_lease(srv, shutdown, gl, &mut lost_rx, cfg).await;
        let dl = shutdown_deadline(stop_at.get().copied(), saw_loss);
        let (spool_res, lres) = finish_bg(bg, &pend, &rep_end, (l_tx, lock_task), dl).await;
        let lost = merge_lost(lost, &mut lost_rx).or_else(|| saw_loss.then_some(false));
        shutdown_outcome(res, lost, lres)?;
        spool_res
    } else {
        bound.serve(admin, shutdown).await.map_err(MainError::Serve)
    }
}
async fn stop_task<T>(mut h: JoinHandle<T>, limit: Duration) -> Option<T> {
    if let Ok(Ok(v)) = tokio::time::timeout(limit, &mut h).await {
        return Some(v);
    }
    h.abort();
    let _ = tokio::time::timeout(limit.min(Duration::from_secs(1)), h).await;
    None
}
fn settle_fault<R: Report>(
    rep: &R,
    request: Option<kernel::model::RequestId>,
    account: Option<kernel::model::AccountId>,
    detail: String,
) {
    rep.fault(&Fault {
        stage: Stage::Settle,
        request,
        account,
        attempts: 1,
        detail,
    });
}
fn shutdown_deadline(
    stop_at: Option<tokio::time::Instant>,
    saw_loss: bool,
) -> tokio::time::Instant {
    let now = tokio::time::Instant::now();
    let end = stop_at.unwrap_or(now) + SHUTDOWN_DRAIN;
    if saw_loss {
        end.min(now + LEASE_LOSS_DRAIN)
    } else {
        end
    }
}
type LockRes = Result<Result<(), billing::BillingError>, MainError>;
type LockPair = (BgStop, JoinHandle<Result<(), billing::BillingError>>);
async fn finish_bg(
    BgTasks(stop_tx, scan, fl_tx, flush, rep_t): BgTasks,
    pend: &PendingSettlements,
    rep: &StderrReport,
    (l_tx, mut lock_task): LockPair,
    dl: tokio::time::Instant,
) -> (Result<(), MainError>, LockRes) {
    let rem_cap = |cap| {
        dl.saturating_duration_since(tokio::time::Instant::now())
            .min(cap)
    };
    let mut l_tx = Some(l_tx);
    let _ = (
        stop_tx.send(()),
        stop_task(scan, rem_cap(LEASE_LOSS_DRAIN)).await,
        fl_tx.send(()),
    );
    let rem = stop_task(flush, rem_cap(FLUSH_JOIN_LIMIT))
        .await
        .unwrap_or_else(|| pend.unflushed());
    report_remaining(rep, &rem);
    let raw = pend.drain_spool(rem_cap(LEASE_LOSS_DRAIN)).await;
    if let Err(ref err) = raw {
        settle_fault(rep, None, None, format!("spool_drain_failed:{err}"));
        if matches!(err.kind(), io::ErrorKind::TimedOut) {
            if let Some(tx) = l_tx.take() {
                let _ = tx.send(());
            }
            if let Err(e2) = pend.wait_spool_exit(rem_cap(SHUTDOWN_DRAIN)).await {
                settle_fault(rep, None, None, format!("spool_drain_failed:{e2}"));
            }
        }
    }
    let _ = stop_task(rep_t, rem_cap(LEASE_LOSS_DRAIN)).await;
    if let Some(tx) = l_tx {
        let _ = tx.send(());
    }
    let lres = if let Ok(joined) = tokio::time::timeout_at(dl, &mut lock_task).await {
        joined.map_err(|e| ie(io::Error::other(e)))
    } else {
        lock_task.abort();
        Err(ie(io::Error::new(io::ErrorKind::TimedOut, "lease timeout")))
    };
    (raw.map_err(ie), lres)
}
fn emit_unflushed<R: Report>(rep: &R, item: &UnflushedSettlement) {
    let (h, m, r) = (&item.hold.0, item.amount.minor_units, &item.reason);
    let (req, acc) = (Some(item.request.clone()), Some(item.account.clone()));
    settle_fault(rep, req, acc, format!("unflushed_settlement:{h}:{m}:{r}"));
}
fn report_remaining<R: Report>(rep: &R, items: &[UnflushedSettlement]) {
    let keep = |u: &&UnflushedSettlement| {
        u.reason == "storage_unavailable"
            || u.reason.starts_with("spool_failed:")
            || u.reason.starts_with("spool_remove_failed:")
    };
    for item in items.iter().filter(keep) {
        emit_unflushed(rep, item);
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
                return (srv_out.unwrap_or(Ok(())), saw_loss, merge_lost(None, lost_rx));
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
        emit_unflushed, ie, merge_lost, report_remaining, serve_with_lease, shutdown_deadline,
        shutdown_outcome, stop_task, write_err, MainError, LEASE_LOSS_DRAIN, SHUTDOWN_DRAIN,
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
            assert!(shutdown_outcome(Ok(()), None, Ok(Ok(()))).is_ok() && e1.to_string().contains("lease lost") && e2.to_string().contains("fencing failed") && shutdown_outcome(Ok(()), None, Ok(Err(be()))).is_err() && shutdown_outcome(Ok(()), None, Err(ie(io::Error::other("j")))).is_err() && matches!(shutdown_outcome(Err(se()), None, Ok(Ok(()))), Err(MainError::Serve(_))) && merge_lost(None, &mut r0).is_none() && merge_lost(Some(false), &mut r0) == Some(false) && merge_lost(None, &mut mk_lost!(Ok(()))) == Some(true) && merge_lost(None, &mut mk_lost!(Err(be()))) == Some(false));
            let (act, f_ok, f_hg) = (ActiveTasks::default(), |rx| ws(rx, None, false), |rx| ws(rx, None, true)); let ((c50, c20), (drop_tx, mut drop_rx), mut r2, (bg_h, mut bg_rx)) = (((&act, ms(50), ms(50)), (&act, ms(20), ms(20))), oneshot::channel(), mk_lost!(Ok(())), hang_act()); let (ok, t0, lost) = (lim!(serve_with_lease(f_ok, async {}, pending(), &mut r0, c50)), Instant::now(), lim!(serve_with_lease(|rx| ws(rx, Some(drop_tx), true), pending(), pending(), &mut r2, (&bg_h, ms(30), ms(30)))));
            assert!(ok.0.is_ok() && !ok.1 && ok.2.is_none() && lost.0.is_ok() && lost.1 && lost.2 == Some(true) && t0.elapsed() < ms(400) && drop_rx.try_recv() == Err(TryRecvError::Closed) && bg_rx.try_recv() == Err(TryRecvError::Closed)); let (race, ((gl_h, mut gl_rx), (_l6, mut r6)), ((dup_h, mut dup_rx), (l8, mut r8))) = (lim!(serve_with_lease(f_hg, async {}, pending(), &mut mk_lost!(Err(be())), c20)), (hang_act(), oneshot::channel()), (hang_act(), oneshot::channel())); tokio::spawn(async move { tokio::time::sleep(ms(15)).await; let _ = l8.send(Ok(())); });
            let (t_gl, gl_res) = (Instant::now(), lim!(serve_with_lease(f_ok, pending(), async {}, &mut r6, (&gl_h, ms(400), ms(400))))); let (gl_dt, t_sh, sh_gl) = (t_gl.elapsed(), Instant::now(), lim!(serve_with_lease(f_hg, async {}, tokio::time::sleep(ms(10)), &mut r6, (&ActiveTasks::default(), ms(20), ms(300))))); let (sh_dt, dup_res, (ntx, mut nrx)) = (t_sh.elapsed(), lim!(serve_with_lease(f_hg, pending(), async {}, &mut r8, (&dup_h, ms(200), ms(200)))), oneshot::channel::<()>()); gl_h.spawn(async move { let _ = ntx.send(()); });
            let (buf, (btx, brx)) = (Buf::default(), std::sync::mpsc::channel()); let (w_ok, t_w, w_to) = (write_err(buf.clone(), "err".into(), ms(200)), Instant::now(), write_err(BlockW(brx), "x".into(), ms(20))); let w_dt = t_w.elapsed(); drop(btx); assert!(w_ok && *buf.0.lock().unwrap() == b"err\n" && !w_to && w_dt < ms(250) && race.0.is_ok() && race.1 && race.2 == Some(false) && gl_res.0.is_ok() && gl_res.1 && gl_res.2.is_none() && gl_dt < ms(250) && gl_rx.try_recv() == Err(TryRecvError::Closed) && nrx.try_recv() == Err(TryRecvError::Closed) && sh_gl.0.is_ok() && sh_gl.1 && sh_gl.2.is_none() && sh_dt < ms(250) && dup_res.0.is_ok() && dup_res.1 && dup_res.2 == Some(true) && dup_rx.try_recv() == Err(TryRecvError::Closed));
            let ((stop_h, mut stop_rx), (l4, mut r4), (gate_tx, gate_rx)) = (hang_act(), oneshot::channel(), oneshot::channel::<()>()); tokio::spawn(async move { drop((gate_rx.await, l4.send(Ok(())))) }); let (stop_res, mid) = (lim!(serve_with_lease(f_hg, async {}, pending(), &mut r0, (&stop_h, ms(20), ms(25)))), lim!(serve_with_lease(|rx| async move { let _ = (ws(rx, None, false).await, gate_tx.send(())); pending().await }, async {}, pending(), &mut r4, c20))); let ((drain_h, mut end_rx), (l7, mut r7), (cls_tx, mut cls_rx)) = (hang_act(), oneshot::channel(), oneshot::channel()); drop(cls_tx); tokio::spawn(async move { tokio::time::sleep(ms(10)).await; let _ = l7.send(Ok(())); }); let (end_res, cls_res, err) = (lim!(serve_with_lease(f_ok, async {}, pending(), &mut r7, (&drain_h, ms(200), ms(200)))), lim!(serve_with_lease(f_ok, pending(), pending(), &mut cls_rx, c20)), lim!(serve_with_lease(|_| async { Err(se()) }, pending(), pending(), &mut r0, c20))); assert!(stop_res.0.is_ok() && !stop_res.1 && stop_res.2.is_none() && stop_rx.try_recv() == Err(TryRecvError::Closed) && mid.0.is_ok() && mid.1 && mid.2 == Some(true) && end_res.0.is_ok() && end_res.1 && end_res.2 == Some(true) && end_rx.try_recv() == Err(TryRecvError::Closed) && cls_res.0.is_ok() && cls_res.1 && cls_res.2.is_none() && err.0.is_err() && !err.1 && err.2.is_none());
            let (((cap_h, mut cap_rx), t1), (rbuf, amt), (stx, mut srx)) = ((hang_act(), Instant::now()), (Buf::default(), Money { currency: Currency::Usd, minor_units: 7 }), oneshot::channel::<()>()); let (cap_res, st_ok, st_no) = (lim!(serve_with_lease(f_ok, async {}, pending(), &mut r0, (&cap_h, ms(20), ms(25)))), stop_task(tokio::spawn(async { 7_u8 }), ms(200)).await, stop_task(tokio::spawn(async move { let _k = stx; pending::<()>().await; }), ms(15)).await); let (rep, mk) = (JsonReport::with_writer(rbuf.clone()), |s: &str| UnflushedSettlement { account: AccountId("a".into()), request: RequestId("r".into()), hold: HoldId("h".into()), amount: amt, reason: s.into() }); emit_unflushed(&rep, &mk("AlreadyReleased")); report_remaining(&rep, &[mk("AlreadyReleased"), mk("storage_unavailable"), mk("spool_failed:disk"), mk("spool_remove_failed:perm")]); let s = String::from_utf8(rbuf.0.lock().unwrap().clone()).unwrap(); let ls: Vec<&str> = s.lines().collect(); let tnow = tokio::time::Instant::now(); let dl_loss = shutdown_deadline(Some(tnow), true); assert!(shutdown_deadline(Some(tnow), false) == tnow + SHUTDOWN_DRAIN && dl_loss >= tnow + LEASE_LOSS_DRAIN && dl_loss <= tokio::time::Instant::now() + LEASE_LOSS_DRAIN && shutdown_deadline(None, false) >= tnow + SHUTDOWN_DRAIN && cap_res.0.is_ok() && !cap_res.1 && cap_res.2.is_none() && t1.elapsed() < ms(400) && cap_rx.try_recv() == Err(TryRecvError::Closed) && st_ok == Some(7) && st_no.is_none() && srx.try_recv() == Err(TryRecvError::Closed) && ls.len() == 4 && ls[0].contains("unflushed_settlement:h:7:AlreadyReleased") && ls[1].contains("unflushed_settlement:h:7:storage_unavailable") && ls[2].contains("unflushed_settlement:h:7:spool_failed:disk") && ls[3].contains("unflushed_settlement:h:7:spool_remove_failed:perm"));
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
