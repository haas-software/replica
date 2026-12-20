//! De banen van een slot op echte stacks (`applib::stacktask`, dezelfde code
//! als op HopOS), gepold door een executor in het klein. The data lane runs
//! its jobs in order and `settle` waits until it is idle or its sleep ends;
//! the lease task sleeps on its timer and renews the lease it was handed,
//! until its right is gone.
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]
use applib::stacktask::{Suspender, Task};
use core::{
    cell::{Cell, RefCell},
    future::{Future, pending, poll_fn, ready},
    pin::Pin,
    task::{Context, Poll, Waker},
    time::Duration,
};
use replica_core::{
    lanes::{Job, Lane, LaneSide, LaneStore, Offload},
    object::StoreError,
    time::Time,
    writer::{Backend, Lease, LeaseState, MemBackend, Phase, Right, Role, claim, discovery},
};
use replica_hopos::lanes::{Lanes, OwnerLanes};
use replica_sqlite::{Storage, host::Dir};
use std::{
    collections::{BTreeMap, BTreeSet},
    path::PathBuf,
};

type Sleeping<'a> = Pin<Box<dyn Future<Output = ()> + 'a>>;

/// De kant van de databaan: elke `files` noteert zijn domein, een domein
/// `hang` parkeert tot de toets `release` zet (S3 die niet antwoordt), en een
/// domein `stuck` parkeert voor altijd (tot de baan gedropt wordt).
struct Side<'a> {
    sus: &'a Suspender,
    trace: &'a RefCell<Vec<String>>,
    release: &'a Cell<bool>,
}
impl LaneSide for Side<'_> {
    fn files(
        &mut self,
        domain: &str,
        _f: &mut dyn FnMut(&mut dyn Storage, &mut dyn LaneStore),
    ) -> replica_core::Result {
        if domain == "stuck" {
            let _ = self.sus.wait(poll_fn(|cx| {
                cx.waker().wake_by_ref();
                Poll::<()>::Pending
            }));
            return Ok(());
        }
        if domain == "hang" {
            let release = self.release;
            let _ = self.sus.wait(poll_fn(|cx| {
                if release.get() {
                    Poll::Ready(())
                } else {
                    cx.waker().wake_by_ref();
                    Poll::Pending
                }
            }));
        }
        self.trace.borrow_mut().push(format!("data {domain}"));
        Ok(())
    }
    fn lease(
        &mut self,
        key: &str,
        _ttl_ms: u64,
        _f: &mut dyn FnMut(&mut dyn Backend),
    ) -> Result<(), StoreError> {
        panic!("the data lane never touches the lease ({key})");
    }
}

fn data(domain: &'static str) -> Job {
    Job::new(move |side: &mut dyn LaneSide| {
        side.files(domain, &mut |_, _| {}).unwrap();
    })
}

#[test]
fn data_jobs_run_in_order_and_settle_waits_for_an_idle_data_lane() {
    let lanes = Lanes::new();
    let trace = RefCell::new(Vec::new());
    let release = Cell::new(false);
    let settled = RefCell::new(Vec::new());
    let (lanes, trace, release, settled) = (&lanes, &trace, &release, &settled);
    let pump = move |sus: &Suspender| {
        let mut side = Side {
            sus,
            trace,
            release,
        };
        lanes.run(Lane::Data, sus, &mut side);
    };
    // SAFETY: De lus van één baan met een kant die alleen parkeert via
    // `Suspender::wait`; geen verwijzing naar de stack na terugkeer, geen longjmp.
    let mut pump = unsafe { Task::new(1 << 20, pump) }.unwrap();
    let owner = move |sus: &Suspender| {
        // Nooit af: alleen een lege baan eindigt het wachten.
        let never = |_: Duration| -> Sleeping<'_> { Box::pin(pending()) };
        // Meteen af: de grens van het wachten.
        let now = |_: Duration| -> Sleeping<'_> { Box::pin(ready(())) };
        let off = OwnerLanes::new(lanes, sus, &never);
        // An empty lane is idle at once.
        settled.borrow_mut().push(off.settle(1_000));
        off.push(data("a"));
        off.push(data("b"));
        off.push(data("c"));
        settled.borrow_mut().push(off.settle(1_000));
        trace.borrow_mut().push("owner saw abc".into());
        // A hanging upload: the bounded wait gives up, the lane is not idle.
        off.push(data("hang"));
        off.push(data("d"));
        let bounded = OwnerLanes::new(lanes, sus, &now);
        settled.borrow_mut().push(bounded.settle(1_000));
        trace.borrow_mut().push("owner waited".into());
        release.set(true);
        settled.borrow_mut().push(off.settle(1_000));
        trace.borrow_mut().push("owner done".into());
    };
    // SAFETY: Idem; de eigenaar parkeert alleen via `Suspender::wait`.
    let mut owner = unsafe { Task::new(1 << 20, owner) }.unwrap();
    let mut cx = Context::from_waker(Waker::noop());
    let mut done = false;
    for _ in 0..10_000 {
        let _ = Pin::new(&mut pump).poll(&mut cx);
        if Pin::new(&mut owner).poll(&mut cx).is_ready() {
            done = true;
            break;
        }
    }
    assert!(done, "de eigenaar kwam niet klaar: {:?}", trace.borrow());
    assert_eq!(*settled.borrow(), [true, true, false, true]);
    assert_eq!(
        *trace.borrow(),
        [
            "data a",
            "data b",
            "data c",
            "owner saw abc",
            "owner waited",
            "data hang",
            "data d",
            "owner done"
        ]
    );
    // De baan eindigt als de app haar taak dropt.
    drop(pump);
}

/// The lease in the store, counting the calls that reach it; `refuse`: the
/// store answers every write with an error (it does not land).
#[derive(Default)]
struct Counting {
    inner: MemBackend,
    writes: usize,
    reads: usize,
    refuse: bool,
}
impl Backend for Counting {
    fn read(&mut self) -> discovery::Result<(LeaseState, String)> {
        self.reads += 1;
        self.inner.read()
    }
    fn write(&mut self, prev: &str, state: &LeaseState) -> discovery::Result<String> {
        self.writes += 1;
        if self.refuse {
            return Err(discovery::Error::Unreachable);
        }
        self.inner.write(prev, state)
    }
    fn delete(&mut self, handle: &str) -> discovery::Result {
        self.inner.delete(handle)
    }
}
/// The side of the lease lane: hands the one lease of the store, notes every
/// time it is asked for, and can be down (a connection that does not open).
struct LeaseSide<'a> {
    backend: &'a RefCell<Counting>,
    asked: &'a RefCell<Vec<(String, u64)>>,
    down: &'a Cell<bool>,
}
impl LaneSide for LeaseSide<'_> {
    fn files(
        &mut self,
        domain: &str,
        _f: &mut dyn FnMut(&mut dyn Storage, &mut dyn LaneStore),
    ) -> replica_core::Result {
        panic!("the lease task never touches files ({domain})");
    }
    fn lease(
        &mut self,
        key: &str,
        ttl_ms: u64,
        f: &mut dyn FnMut(&mut dyn Backend),
    ) -> Result<(), StoreError> {
        self.asked.borrow_mut().push((key.into(), ttl_ms));
        if self.down.get() {
            return Err(StoreError::Transport);
        }
        f(&mut *self.backend.borrow_mut());
        Ok(())
    }
}

const TTL: u64 = 30_000;
const T0: i64 = 1_790_765_296_000;
fn time(ms: i64) -> Time {
    Time::unix(ms / 1000, (ms % 1000) as u32 * 1_000_000).unwrap()
}
/// The monotonic clock (ms) when the wall clock reads `ms`: in this test
/// both run together, from `T0`.
fn mono(ms: i64) -> u64 {
    u64::try_from(ms - T0).unwrap()
}
fn until(ms: i64) -> u64 {
    mono(ms) + TTL - TTL / 3
}
fn claimed(local: &mut Dir, backend: &RefCell<Counting>, node: &str, at: i64) -> Lease {
    match claim(
        local,
        &mut *backend.borrow_mut(),
        node,
        TTL,
        time(at),
        mono(at),
    )
    .unwrap()
    {
        Role::Writer(lease) => lease,
        Role::Reader { leader } => panic!("reader, leader {leader:?}"),
    }
}

#[test]
fn the_lease_task_sleeps_on_its_timer_and_renews_until_the_right_is_gone() {
    let root = std::env::temp_dir().join(format!("replica-lanes-{}", std::process::id()));
    let mut local = Dir::new(&root).unwrap();
    let lanes = Lanes::new();
    let backend = RefCell::new(Counting::default());
    let asked = RefCell::new(Vec::new());
    let down = Cell::new(false);
    // The wall clock of the app (`None`: not set yet) and its timer: a sleep
    // ends when the test lets one timer fire.
    let clock = Cell::new(Some(T0));
    let fired = Cell::new(0_u32);
    let slept = RefCell::new(Vec::new());
    let failures = RefCell::new(Vec::new());
    let failures = &failures;
    let gone = RefCell::new(Vec::new());
    let gone = &gone;
    let (lanes, backend, asked, down) = (&lanes, &backend, &asked, &down);
    let (clock, fired, slept) = (&clock, &fired, &slept);
    let task = move |sus: &Suspender| {
        let sleep = |d: Duration| -> Sleeping<'_> {
            slept.borrow_mut().push(d);
            Box::pin(poll_fn(move |_| {
                if fired.get() == 0 {
                    return Poll::Pending;
                }
                fired.set(fired.get() - 1);
                Poll::Ready(())
            }))
        };
        // The monotonic clock goes on while the wall clock is not set.
        let last = Cell::new(0);
        let millis = || {
            if let Some(ms) = clock.get() {
                last.set(mono(ms));
            }
            (clock.get(), last.get())
        };
        let failed = |key: &str| failures.borrow_mut().push(key.to_string());
        let left =
            |key: &str, expired: bool, _ms: u64| gone.borrow_mut().push((key.to_string(), expired));
        let mut side = LeaseSide {
            backend,
            asked,
            down,
        };
        lanes.keep_lease(sus, &mut side, &sleep, &millis, &failed, &left);
    };
    // SAFETY: De leasetaak parkeert alleen via `Suspender::wait`; geen
    // verwijzing naar de stack na terugkeer, geen longjmp.
    let mut task = unsafe { Task::new(1 << 20, task) }.unwrap();
    let mut cx = Context::from_waker(Waker::noop());
    let mut turn = |timers: u32| {
        fired.set(timers);
        for _ in 0..50 {
            assert!(Pin::new(&mut task).poll(&mut cx).is_pending());
        }
        assert_eq!(fired.get(), 0, "every fired timer was a sleep of the task");
    };
    let calls = || (backend.borrow().writes, backend.borrow().reads);
    let stored = || backend.borrow_mut().inner.read().unwrap().0;
    let now = || mono(clock.get().unwrap());

    // Without a lease the task waits: no timer, no store call.
    turn(0);
    assert!(slept.borrow().is_empty() && asked.borrow().is_empty());

    let lease = claimed(&mut local, backend, "node", T0);
    let right = lease.right();
    let every = Duration::from_millis(lease.every_ms());
    assert_eq!(every, Duration::from_millis(TTL / 6));
    assert_eq!(
        (calls(), right.phase(now())),
        ((1, 1), Phase::Valid(until(T0)))
    );
    lanes.keep("tenant/lease", lease);
    // First it sleeps: the claim itself was the first confirmation. However
    // often the executor polls, nothing happens before the timer.
    turn(0);
    assert_eq!(*slept.borrow(), [every]);
    assert!(asked.borrow().is_empty());
    assert_eq!(calls(), (1, 1));

    // Every timer: one conditional write, and the deadline moves on. Well
    // past the first term the right is still valid, with the same token.
    for n in 1..=8_i64 {
        let at = T0 + n * 5_000;
        clock.set(Some(at));
        turn(1);
        assert_eq!(calls(), (1 + usize::try_from(n).unwrap(), 1));
        assert_eq!(stored().expires_at, u64::try_from(at).unwrap() + TTL);
        assert_eq!(right.phase(now()), Phase::Valid(until(at)));
        assert!(right.allows(now()));
        assert_eq!(slept.borrow().len(), usize::try_from(n).unwrap() + 1);
    }
    assert!(slept.borrow().iter().all(|d| *d == every));
    assert_eq!(asked.borrow().len(), 8);
    assert!(
        asked
            .borrow()
            .iter()
            .all(|(key, ttl)| key == "tenant/lease" && *ttl == TTL)
    );
    assert_eq!((stored().generation, right.token()), (1, 1));
    let confirmed = T0 + 40_000;

    // A wall clock that is not set: no renewal. A side that cannot open its
    // lease: like a store that does not answer. The right runs out on its
    // own deadline, and nobody loses it.
    clock.set(None);
    turn(1);
    assert_eq!(calls(), (9, 1));
    assert_eq!(asked.borrow().len(), 8);
    down.set(true);
    for at in [confirmed + 5_000, confirmed + 19_999] {
        clock.set(Some(at));
        turn(1);
        assert_eq!(right.phase(now()), Phase::Valid(until(confirmed)));
    }
    clock.set(Some(confirmed + 20_000));
    turn(1);
    assert_eq!(right.phase(now()), Phase::Unconfirmed);
    assert_eq!(calls(), (9, 1));
    // The task kept trying, and once the store answers the right is back.
    assert_eq!(asked.borrow().len(), 11);
    // A renewal the store did not confirm is tried again after a second, not
    // after the next tick, then after two, for as long as the write window
    // is open; past the deadline a store that does not answer costs the
    // ordinary tick. The host hears of it once per outage.
    let retry = Duration::from_millis(1_000);
    assert_eq!(
        slept.borrow()[slept.borrow().len() - 3..],
        [retry, 2 * retry, every]
    );
    assert_eq!(*failures.borrow(), ["tenant/lease"]);
    down.set(false);
    clock.set(Some(confirmed + 26_000));
    turn(1);
    assert_eq!(calls(), (10, 1));
    assert_eq!(right.phase(now()), Phase::Valid(until(confirmed + 26_000)));

    // The owner closes: the right is revoked and the task is told. Without
    // waiting for its timer it writes the lease once more, expired now (the
    // same generation and owner, a conditional write, no delete), drops the
    // lease and waits for the next one.
    let before = (
        calls(),
        stored(),
        asked.borrow().len(),
        slept.borrow().len(),
    );
    right.revoke();
    lanes.revoked();
    assert!(lanes.handing_back());
    let closed = confirmed + 27_000;
    clock.set(Some(closed));
    turn(0);
    assert!(!lanes.handing_back());
    assert_eq!(*gone.borrow(), [("tenant/lease".to_string(), true)]);
    let expired = LeaseState {
        expires_at: u64::try_from(closed).unwrap() - 1,
        ..before.1.clone()
    };
    assert_eq!((calls(), stored()), ((before.0.0 + 1, before.0.1), expired));
    for n in 1..=5 {
        clock.set(Some(closed + n * 5_000));
        turn(0);
    }
    assert_eq!(
        (calls().0, asked.borrow().len(), slept.borrow().len()),
        (before.0.0 + 1, before.2 + 1, before.3),
        "one write, no timer after the revoke"
    );
    assert!(right.is_lost());

    // The next life of the slot does not wait for the term: a new claim over
    // the expired lease, handed to the same task.
    let reopened = closed + 25_001;
    clock.set(Some(reopened));
    let lease = claimed(&mut local, backend, "node", reopened);
    let next = lease.right();
    assert_eq!(next.token(), 2);
    let writes = calls().0;
    lanes.keep("tenant/lease", lease);
    turn(0);
    assert_eq!(calls().0, writes);
    clock.set(Some(reopened + 5_000));
    turn(1);
    assert_eq!(calls().0, writes + 1);
    assert_eq!(next.phase(now()), Phase::Valid(until(reopened + 5_000)));
    assert!(right.is_lost(), "the old right stays lost");

    // Another node takes the lease: the task sees it at its next renewal,
    // the right is lost, and it stops.
    let (state, handle) = backend.borrow_mut().inner.read().unwrap();
    let foreign = LeaseState {
        owner: "other#x".into(),
        generation: state.generation + 1,
        ..state
    };
    backend.borrow_mut().inner.write(&handle, &foreign).unwrap();
    clock.set(Some(reopened + 10_000));
    turn(1);
    assert!(next.is_lost());
    let after = calls();
    turn(0);
    assert_eq!(calls(), after);
    assert_eq!(stored(), foreign);
    // De taak eindigt als de app haar dropt.
    drop(task);
    std::fs::remove_dir_all(&root).unwrap();
}

/// A close right after the claim, before the lease task saw the lease: it
/// still goes back expired, and a stopping app waits for that.
#[test]
fn a_lease_revoked_before_the_task_saw_it_goes_back() {
    let root = std::env::temp_dir().join(format!("replica-lanes-early-{}", std::process::id()));
    let mut local = Dir::new(&root).unwrap();
    let lanes = Lanes::new();
    let backend = RefCell::new(Counting::default());
    let asked = RefCell::new(Vec::new());
    let down = Cell::new(false);
    let gone = RefCell::new(Vec::new());
    let (lanes, backend, asked, down, gone) = (&lanes, &backend, &asked, &down, &gone);
    let task = move |sus: &Suspender| {
        let sleep = |_: Duration| -> Sleeping<'_> { Box::pin(pending()) };
        let millis = || (Some(T0 + 1_000), mono(T0 + 1_000));
        let failed = |key: &str| panic!("no renewal runs here ({key})");
        let left = |key: &str, expired: bool, _ms: u64| {
            gone.borrow_mut().push((key.to_string(), expired));
        };
        let mut side = LeaseSide {
            backend,
            asked,
            down,
        };
        lanes.keep_lease(sus, &mut side, &sleep, &millis, &failed, &left);
    };
    // SAFETY: De leasetaak parkeert alleen via `Suspender::wait`; geen
    // verwijzing naar de stack na terugkeer, geen longjmp.
    let mut task = unsafe { Task::new(1 << 20, task) }.unwrap();
    let lease = claimed(&mut local, backend, "node", T0);
    let right = lease.right();
    lanes.keep("tenant/lease", lease);
    right.revoke();
    lanes.revoked();
    assert!(lanes.handing_back());
    let mut cx = Context::from_waker(Waker::noop());
    for _ in 0..50 {
        assert!(Pin::new(&mut task).poll(&mut cx).is_pending());
    }
    assert!(!lanes.handing_back());
    assert_eq!(*gone.borrow(), [("tenant/lease".to_string(), true)]);
    assert_eq!(
        backend.borrow_mut().inner.read().unwrap().0.expires_at,
        u64::try_from(T0).unwrap() + 1_000 - 1
    );
    drop(task);
    std::fs::remove_dir_all(&root).unwrap();
}

/// A close while the data lane still works (a PUT may be in flight): the
/// lease is not written expired while that job runs, so nobody claims before
/// that PUT has landed (12 Dec 2026, second review of v4). Once the job has
/// run, the lease goes back expired (20 Dec 2026: before, it ran its whole
/// term, 5 min, also after a stop whose last publish was still on the lane);
/// a job queued after the revoke (the next tenant of the slot) does not hold
/// it back.
#[test]
fn a_revoked_lease_goes_back_once_the_jobs_before_it_ran() {
    let root = std::env::temp_dir().join(format!("replica-lanes-busy-{}", std::process::id()));
    let mut local = Dir::new(&root).unwrap();
    let lanes = Lanes::new();
    let backend = RefCell::new(Counting::default());
    let asked = RefCell::new(Vec::new());
    let down = Cell::new(false);
    let trace = RefCell::new(Vec::new());
    let release = Cell::new(false);
    let gone = RefCell::new(Vec::new());
    let (lanes, backend, asked, down) = (&lanes, &backend, &asked, &down);
    let (trace, release, gone) = (&trace, &release, &gone);
    let pump = move |sus: &Suspender| {
        let mut side = Side {
            sus,
            trace,
            release,
        };
        lanes.run(Lane::Data, sus, &mut side);
    };
    // SAFETY: De lus van één baan met een kant die alleen parkeert via
    // `Suspender::wait`; geen verwijzing naar de stack na terugkeer, geen longjmp.
    let mut pump = unsafe { Task::new(1 << 20, pump) }.unwrap();
    let task = move |sus: &Suspender| {
        // The timer never fires here: only a lease or a revoke wakes the task.
        let sleep = |_: Duration| -> Sleeping<'_> { Box::pin(pending()) };
        let millis = || (Some(T0 + 1_000), mono(T0 + 1_000));
        let failed = |key: &str| panic!("no renewal runs here ({key})");
        let left =
            |key: &str, expired: bool, _ms: u64| gone.borrow_mut().push((key.to_string(), expired));
        let mut side = LeaseSide {
            backend,
            asked,
            down,
        };
        lanes.keep_lease(sus, &mut side, &sleep, &millis, &failed, &left);
    };
    // SAFETY: De leasetaak parkeert alleen via `Suspender::wait`; geen
    // verwijzing naar de stack na terugkeer, geen longjmp.
    let mut task = unsafe { Task::new(1 << 20, task) }.unwrap();
    let owner = move |sus: &Suspender| {
        let never = |_: Duration| -> Sleeping<'_> { Box::pin(pending()) };
        OwnerLanes::new(lanes, sus, &never).push(data("hang"));
    };
    // SAFETY: Idem; de eigenaar zet één job op de baan en keert terug.
    let mut owner = unsafe { Task::new(1 << 20, owner) }.unwrap();
    // The next tenant of the slot: its job comes after the revoke.
    let next = move |sus: &Suspender| {
        let never = |_: Duration| -> Sleeping<'_> { Box::pin(pending()) };
        let off = OwnerLanes::new(lanes, sus, &never);
        off.push(data("next"));
        off.push(data("stuck"));
    };
    // SAFETY: Idem.
    let mut next = unsafe { Task::new(1 << 20, next) }.unwrap();
    let mut turn = || {
        let mut cx = Context::from_waker(Waker::noop());
        for _ in 0..50 {
            let _ = Pin::new(&mut pump).poll(&mut cx);
            assert!(Pin::new(&mut task).poll(&mut cx).is_pending());
        }
    };
    let mut cx = Context::from_waker(Waker::noop());

    let lease = claimed(&mut local, backend, "node", T0);
    let right = lease.right();
    lanes.keep("tenant/lease", lease);
    turn();
    let held = backend.borrow_mut().inner.read().unwrap().0;
    // An upload hangs on the data lane when the owner closes.
    assert!(Pin::new(&mut owner).poll(&mut cx).is_ready());
    turn();
    right.revoke();
    lanes.revoked();
    turn();
    // While the job runs the lease task makes no store call: the lease
    // stands as it was claimed, and the app that stops waits for it.
    assert!(lanes.handing_back());
    assert!(asked.borrow().is_empty());
    assert_eq!(backend.borrow().writes, 1);
    assert_eq!(backend.borrow_mut().inner.read().unwrap().0, held);
    assert_eq!(held.expires_at, u64::try_from(T0).unwrap() + TTL);
    // The next tenant queues a job, and one that hangs, behind the first.
    assert!(Pin::new(&mut next).poll(&mut cx).is_ready());
    release.set(true);
    turn();
    assert_eq!(*trace.borrow(), ["data hang", "data next"]);
    // The job of before the revoke ran: one conditional write, expired now,
    // while the next tenant's job still hangs on the lane.
    assert!(!lanes.handing_back());
    assert_eq!(asked.borrow().len(), 1);
    assert_eq!(backend.borrow().writes, 2);
    let stored = backend.borrow_mut().inner.read().unwrap().0;
    assert_eq!(
        stored,
        LeaseState {
            expires_at: u64::try_from(T0).unwrap() + 1_000 - 1,
            ..held
        }
    );
    assert_eq!(*gone.borrow(), [("tenant/lease".to_string(), true)]);
    drop((task, pump));
    std::fs::remove_dir_all(&root).unwrap();
}

// ------------------------------------------------- the hand-back, edge by edge

/// A stack of the slot (`applib::stacktask`), as the executor polls it.
type Stack<'a> = Pin<Box<dyn Future<Output = ()> + 'a>>;

/// Everything the lanes of one slot touch in the tests below: the lease
/// objects in the store (one per key), the data jobs and their gates, the
/// clocks and the timer of the app, and what the lease task reported.
///
/// A data job `d` starts, parks until the test opens its gate (its PUT is in
/// flight) and then lands: `start d`, `land d` in the log; dropped while it
/// parks, it is `cancelled d`. A job `fail…` fails at once (a store error).
struct Rig {
    lanes: Lanes,
    root: PathBuf,
    local: RefCell<Dir>,
    stores: RefCell<BTreeMap<String, Counting>>,
    /// Every key the lease task opened its lease side for.
    asked: RefCell<Vec<String>>,
    /// The lease side cannot open (the store does not answer).
    down: Cell<bool>,
    gates: RefCell<BTreeSet<String>>,
    log: RefCell<Vec<String>>,
    /// The monotonic clock (ms); the wall clock runs with it from `T0`,
    /// unless it is not set.
    mono: Cell<u64>,
    unset: Cell<bool>,
    fired: Cell<u32>,
    slept: RefCell<Vec<Duration>>,
    failures: RefCell<Vec<String>>,
    /// `REPLICA_LEASE_LEFT`: key, expired, ms.
    gone: RefCell<Vec<(String, bool, u64)>>,
}
impl Drop for Rig {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.root);
    }
}
impl Rig {
    fn new(name: &str) -> Self {
        let root =
            std::env::temp_dir().join(format!("replica-lanes-{name}-{}", std::process::id()));
        let local = Dir::new(&root).unwrap();
        Rig {
            lanes: Lanes::new(),
            root,
            local: RefCell::new(local),
            stores: RefCell::default(),
            asked: RefCell::default(),
            down: Cell::new(false),
            gates: RefCell::default(),
            log: RefCell::default(),
            mono: Cell::new(0),
            unset: Cell::new(false),
            fired: Cell::new(0),
            slept: RefCell::default(),
            failures: RefCell::default(),
            gone: RefCell::default(),
        }
    }
    fn wall(&self) -> i64 {
        T0 + i64::try_from(self.mono.get()).unwrap()
    }
    fn clock(&self) -> (Option<i64>, u64) {
        ((!self.unset.get()).then(|| self.wall()), self.mono.get())
    }
    fn advance(&self, ms: u64) {
        self.mono.set(self.mono.get() + ms);
    }
    /// A claim on `key` by `node`, now: its lease, or `None` (a reader).
    fn claim_as(&self, node: &str, key: &str) -> Option<Lease> {
        let mut stores = self.stores.borrow_mut();
        let store = stores.entry(key.to_string()).or_default();
        let at = time(self.wall());
        match claim(
            &mut *self.local.borrow_mut(),
            store,
            node,
            TTL,
            at,
            self.mono.get(),
        )
        .unwrap()
        {
            Role::Writer(lease) => Some(lease),
            Role::Reader { .. } => None,
        }
    }
    fn claim(&self, key: &str) -> Option<Lease> {
        self.claim_as("node", key)
    }
    /// A claim that must succeed, handed to the lease task.
    fn open(&self, key: &str) -> Right {
        let lease = self.claim(key).unwrap();
        let right = lease.right();
        self.lanes.keep(key, lease);
        right
    }
    /// The owner closes: its right is revoked and the lease task is told.
    fn close(&self, right: &Right) {
        right.revoke();
        self.lanes.revoked();
    }
    fn stored(&self, key: &str) -> LeaseState {
        let mut stores = self.stores.borrow_mut();
        stores.get_mut(key).unwrap().inner.read().unwrap().0
    }
    fn writes(&self, key: &str) -> usize {
        self.stores.borrow()[key].writes
    }
    fn now_expired(&self) -> u64 {
        u64::try_from(self.wall()).unwrap() - 1
    }
    fn release(&self, domain: &str) {
        self.gates.borrow_mut().insert(domain.to_string());
    }
    fn log(&self) -> Vec<String> {
        self.log.borrow().clone()
    }
    fn gone(&self) -> Vec<(String, bool, u64)> {
        self.gone.borrow().clone()
    }
    /// An owner stack puts `domains` on the data lane and returns.
    fn push(&self, domains: &[&str]) {
        let jobs: Vec<Job> = domains.iter().map(|d| gated(d)).collect();
        let lanes = &self.lanes;
        let owner = move |sus: &Suspender| {
            let never = |_: Duration| -> Sleeping<'_> { Box::pin(pending()) };
            let off = OwnerLanes::new(lanes, sus, &never);
            jobs.into_iter().for_each(|job| off.push(job));
        };
        // SAFETY: De eigenaar zet jobs op de baan en keert terug; geen
        // verwijzing naar de stack na terugkeer, geen longjmp.
        let mut owner = unsafe { Task::new(1 << 16, owner) }.unwrap();
        let mut cx = Context::from_waker(Waker::noop());
        assert!(Pin::new(&mut owner).poll(&mut cx).is_ready());
    }
    /// The data lane of the slot.
    fn pump(&self) -> Stack<'_> {
        let rig = self;
        let run = move |sus: &Suspender| {
            let mut side = Gated { sus, rig };
            rig.lanes.run(Lane::Data, sus, &mut side);
        };
        // SAFETY: De lus van één baan met een kant die alleen parkeert via
        // `Suspender::wait`; geen verwijzing naar de stack na terugkeer,
        // geen longjmp.
        Box::pin(unsafe { Task::new(1 << 20, run) }.unwrap())
    }
    /// The lease task of the slot, on the timer and the clocks of the rig.
    fn lease_task(&self) -> Stack<'_> {
        let rig = self;
        let run = move |sus: &Suspender| {
            let sleep = |d: Duration| -> Sleeping<'_> {
                rig.slept.borrow_mut().push(d);
                Box::pin(poll_fn(move |_| {
                    if rig.fired.get() == 0 {
                        return Poll::Pending;
                    }
                    rig.fired.set(rig.fired.get() - 1);
                    Poll::Ready(())
                }))
            };
            let clock = || rig.clock();
            let failed = |key: &str| rig.failures.borrow_mut().push(key.to_string());
            let left = |key: &str, expired: bool, ms: u64| {
                rig.gone.borrow_mut().push((key.to_string(), expired, ms));
            };
            let mut side = Stores(rig);
            rig.lanes
                .keep_lease(sus, &mut side, &sleep, &clock, &failed, &left);
        };
        // SAFETY: De leasetaak parkeert alleen via `Suspender::wait`; geen
        // verwijzing naar de stack na terugkeer, geen longjmp.
        Box::pin(unsafe { Task::new(1 << 20, run) }.unwrap())
    }
    fn start(&self) -> Running<'_> {
        Running {
            pump: Some(self.pump()),
            lease: Some(self.lease_task()),
        }
    }
}
/// A data job that waits for its gate ([`Rig`]).
fn gated(domain: &str) -> Job {
    let domain = domain.to_string();
    Job::new(move |side: &mut dyn LaneSide| {
        let _ = side.files(&domain, &mut |_, _| {});
    })
}
/// The side of the data lane of a [`Rig`].
struct Gated<'a> {
    sus: &'a Suspender,
    rig: &'a Rig,
}
impl LaneSide for Gated<'_> {
    fn files(
        &mut self,
        domain: &str,
        _f: &mut dyn FnMut(&mut dyn Storage, &mut dyn LaneStore),
    ) -> replica_core::Result {
        let rig = self.rig;
        if domain.starts_with("fail") {
            rig.log.borrow_mut().push(format!("fail {domain}"));
            return Err(replica_core::Error::Object(StoreError::Transport));
        }
        rig.log.borrow_mut().push(format!("start {domain}"));
        let waited = self.sus.wait(poll_fn(|cx| {
            if rig.gates.borrow().contains(domain) {
                Poll::Ready(())
            } else {
                cx.waker().wake_by_ref();
                Poll::Pending
            }
        }));
        let end = if waited.is_ok() { "land" } else { "cancelled" };
        rig.log.borrow_mut().push(format!("{end} {domain}"));
        Ok(())
    }
    fn lease(
        &mut self,
        key: &str,
        _ttl_ms: u64,
        _f: &mut dyn FnMut(&mut dyn Backend),
    ) -> Result<(), StoreError> {
        panic!("the data lane never touches the lease ({key})");
    }
}
/// The side of the lease lane of a [`Rig`]: one lease object per key.
struct Stores<'a>(&'a Rig);
impl LaneSide for Stores<'_> {
    fn files(
        &mut self,
        domain: &str,
        _f: &mut dyn FnMut(&mut dyn Storage, &mut dyn LaneStore),
    ) -> replica_core::Result {
        panic!("the lease task never touches files ({domain})");
    }
    fn lease(
        &mut self,
        key: &str,
        ttl_ms: u64,
        f: &mut dyn FnMut(&mut dyn Backend),
    ) -> Result<(), StoreError> {
        assert_eq!(ttl_ms, TTL);
        self.0.asked.borrow_mut().push(key.to_string());
        if self.0.down.get() {
            return Err(StoreError::Transport);
        }
        let mut stores = self.0.stores.borrow_mut();
        f(stores.entry(key.to_string()).or_default());
        Ok(())
    }
}
/// The two stacks of the slot; `None` once the app dropped it.
struct Running<'a> {
    pump: Option<Stack<'a>>,
    lease: Option<Stack<'a>>,
}
impl Running<'_> {
    /// The executor polls both stacks, as often as it likes.
    fn turn(&mut self) {
        let mut cx = Context::from_waker(Waker::noop());
        for _ in 0..50 {
            for stack in [&mut self.pump, &mut self.lease].into_iter().flatten() {
                assert!(stack.as_mut().poll(&mut cx).is_pending());
            }
        }
    }
    /// `timers` timers fire, and each was a sleep of the lease task.
    fn fire(&mut self, rig: &Rig, timers: u32) {
        rig.fired.set(timers);
        self.turn();
        assert_eq!(rig.fired.get(), 0, "every fired timer was a sleep");
    }
}
fn gone(key: &str, expired: bool, ms: u64) -> (String, bool, u64) {
    (key.to_string(), expired, ms)
}

/// A close while a job runs and two more wait behind it: the lease goes back
/// once all three ran (any of them could still PUT), not one job earlier, and
/// the job the next tenant pushed after the revoke does not hold it back.
#[test]
fn a_revoked_lease_waits_for_the_running_job_and_the_jobs_behind_it_only() {
    let rig = Rig::new("queued");
    let mut run = rig.start();
    let right = rig.open("a");
    rig.push(&["a1", "a2", "a3"]);
    run.turn();
    assert!(!rig.lanes.handing_back());
    rig.advance(100);
    rig.close(&right);
    assert!(rig.lanes.handing_back());
    run.turn();
    assert!(rig.lanes.handing_back());
    // The next tenant of the slot: its job comes after the revoke, and hangs.
    rig.push(&["b1"]);
    for job in ["a1", "a2"] {
        rig.advance(50);
        rig.release(job);
        run.turn();
        assert!(rig.lanes.handing_back(), "{job} ran, one of before is left");
        assert!(rig.asked.borrow().is_empty());
        assert_eq!(rig.writes("a"), 1);
    }
    rig.advance(50);
    rig.release("a3");
    run.turn();
    assert_eq!(
        rig.log(),
        [
            "start a1", "land a1", "start a2", "land a2", "start a3", "land a3", "start b1"
        ]
    );
    assert!(!rig.lanes.handing_back());
    assert_eq!(rig.gone(), [gone("a", true, 150)]);
    assert_eq!(*rig.asked.borrow(), ["a"]);
    assert_eq!(rig.writes("a"), 2);
    assert_eq!(rig.stored("a").expires_at, rig.now_expired());
}

/// `revoked` without a revoked lease: nothing to hand back, and a stopping app
/// does not wait for it. A right that still holds keeps its renewals; once
/// it is revoked (even without telling the task), its next tick hands it back.
#[test]
fn a_revoke_without_a_revoked_lease_hands_nothing_back_and_does_not_hang() {
    let rig = Rig::new("nolease");
    let mut run = rig.start();
    run.turn();
    rig.lanes.revoked();
    assert!(rig.lanes.handing_back());
    run.turn();
    assert!(!rig.lanes.handing_back());
    assert!(rig.asked.borrow().is_empty() && rig.gone().is_empty());
    assert!(rig.slept.borrow().is_empty());

    let right = rig.open("a");
    run.turn();
    rig.lanes.revoked();
    run.turn();
    assert!(!rig.lanes.handing_back());
    assert!(rig.gone().is_empty());
    rig.advance(TTL / 6);
    run.fire(&rig, 1);
    assert_eq!(rig.writes("a"), 2);
    assert!(right.allows(rig.mono.get()));

    right.revoke();
    rig.advance(TTL / 6);
    run.fire(&rig, 1);
    assert_eq!(rig.gone(), [gone("a", true, 0)]);
    assert!(!rig.lanes.handing_back());
    assert_eq!(rig.stored("a").expires_at, rig.now_expired());
}

/// A closes and B opens on the slot before the lease task ran at all (the
/// executor polled the owner's stack first): A is not lost behind B in the
/// task's postbox. It goes back expired, and B is the lease kept.
#[test]
fn a_lease_closed_before_the_task_saw_it_goes_back_also_when_the_next_one_is_kept() {
    let rig = Rig::new("postbox");
    let mut run = rig.start();
    run.turn();
    let a = rig.open("a");
    rig.close(&a);
    let b = rig.open("b");
    assert!(rig.lanes.handing_back());
    run.turn();
    assert_eq!(rig.gone(), [gone("a", true, 0)]);
    assert!(!rig.lanes.handing_back());
    assert_eq!(rig.stored("a").expires_at, rig.now_expired());
    assert_eq!(
        rig.slept.borrow().last(),
        Some(&Duration::from_millis(TTL / 6))
    );
    rig.advance(TTL / 6);
    run.fire(&rig, 1);
    assert_eq!(rig.writes("b"), 2);
    assert!(b.allows(rig.mono.get()));
}

/// Slot reuse: A closes with its upload hanging, B opens on the slot. B is
/// renewed on its own timer while A leaves, and A's hand-back does not push
/// B's renewal back (the tick stays where it was). Then B closes fast, behind
/// a job of its own, and the next tenant pushes one more: B goes back after
/// its own job, not after the next tenant's.
#[test]
fn a_new_lease_is_renewed_on_its_tick_while_the_previous_one_leaves() {
    let rig = Rig::new("reuse");
    let mut run = rig.start();
    let every = TTL / 6;
    let a = rig.open("a");
    rig.push(&["a1"]);
    run.turn();
    rig.close(&a);
    run.turn();
    assert!(rig.lanes.handing_back());
    let b = rig.open("b");
    run.turn();
    assert_eq!(
        rig.slept.borrow().last(),
        Some(&Duration::from_millis(every))
    );
    rig.advance(every);
    run.fire(&rig, 1);
    assert_eq!((rig.writes("a"), rig.writes("b")), (1, 2));
    assert!(rig.lanes.handing_back());
    // A's upload lands 100 ms before B's next tick.
    rig.advance(every - 100);
    rig.release("a1");
    run.turn();
    assert_eq!(rig.gone(), [gone("a", true, 2 * every - 100)]);
    assert!(!rig.lanes.handing_back());
    assert_eq!(rig.slept.borrow().last(), Some(&Duration::from_millis(100)));
    rig.advance(100);
    run.fire(&rig, 1);
    assert_eq!(rig.writes("b"), 3);
    assert_eq!(
        rig.stored("b").expires_at,
        u64::try_from(rig.wall()).unwrap() + TTL
    );
    assert!(b.allows(rig.mono.get()));

    rig.push(&["b1"]);
    run.turn();
    rig.close(&b);
    run.turn();
    rig.push(&["c1"]);
    assert!(rig.lanes.handing_back());
    rig.advance(10);
    rig.release("b1");
    run.turn();
    assert_eq!(
        rig.gone(),
        [gone("a", true, 2 * every - 100), gone("b", true, 10)]
    );
    assert!(!rig.lanes.handing_back());
    assert_eq!(rig.log().last().map(String::as_str), Some("start c1"));
}

/// Two leases leaving at once: each goes back after the jobs of before its
/// own revoke (A after x; B after x and y). Two leases behind the same jobs
/// go back in one pass, also when the gate of the later job opened first.
#[test]
fn leases_that_leave_together_go_back_each_after_their_own_jobs() {
    let rig = Rig::new("together");
    let mut run = rig.start();
    let a = rig.open("a");
    rig.push(&["x"]);
    run.turn();
    rig.close(&a);
    run.turn();
    let b = rig.open("b");
    rig.push(&["y"]);
    run.turn();
    rig.close(&b);
    run.turn();
    assert!(rig.lanes.handing_back());
    rig.release("x");
    run.turn();
    assert_eq!(rig.gone(), [gone("a", true, 0)]);
    assert!(rig.lanes.handing_back());
    rig.release("y");
    run.turn();
    assert_eq!(rig.gone(), [gone("a", true, 0), gone("b", true, 0)]);
    assert!(!rig.lanes.handing_back());

    let c = rig.open("c");
    rig.push(&["z1"]);
    run.turn();
    rig.close(&c);
    run.turn();
    let d = rig.open("d");
    rig.push(&["z2"]);
    run.turn();
    rig.close(&d);
    run.turn();
    rig.release("z2");
    run.turn();
    assert_eq!(rig.gone().len(), 2, "z2 cannot run before z1");
    assert!(rig.lanes.handing_back());
    rig.release("z1");
    run.turn();
    let mut both = rig.gone()[2..].to_vec();
    both.sort();
    assert_eq!(both, [gone("c", true, 0), gone("d", true, 0)]);
    assert!(!rig.lanes.handing_back());
    for key in ["a", "b", "c", "d"] {
        assert_eq!(rig.writes(key), 2, "{key}: the claim and the expire");
    }
}

/// The same tenant again: while its lease leaves, a new claim is a reader
/// (the PUT may still land); after the hand-back it claims at once, with the
/// next generation, and a close without jobs goes back at once.
#[test]
fn the_same_tenant_reopens_after_the_hand_back_and_closes_again_at_once() {
    let rig = Rig::new("again");
    let mut run = rig.start();
    let first = rig.open("a");
    assert_eq!(first.token(), 1);
    rig.push(&["a1"]);
    run.turn();
    rig.close(&first);
    run.turn();
    assert!(rig.claim("a").is_none(), "the lease stands until a1 landed");
    rig.release("a1");
    run.turn();
    let second = rig.open("a");
    assert_eq!(second.token(), 2);
    run.turn();
    rig.close(&second);
    run.turn();
    assert!(!rig.lanes.handing_back());
    assert_eq!(rig.gone(), [gone("a", true, 0), gone("a", true, 0)]);
    assert_eq!(rig.claim("a").unwrap().generation(), 3);
}

/// Another holder claimed while the job hung past the term: the expire loses
/// on its handle and overwrites nothing (`expired=0`).
#[test]
fn a_hand_back_the_store_refuses_overwrites_nothing() {
    let rig = Rig::new("refused");
    let mut run = rig.start();
    let a = rig.open("a");
    rig.push(&["a1"]);
    run.turn();
    rig.close(&a);
    run.turn();
    rig.advance(TTL + 1);
    let other = rig.claim_as("other", "a").unwrap();
    assert_eq!(other.generation(), 2);
    let held = rig.stored("a");
    rig.release("a1");
    run.turn();
    assert_eq!(rig.gone(), [gone("a", false, TTL + 1)]);
    assert_eq!(rig.stored("a"), held);
    assert_eq!(rig.writes("a"), 3, "two claims and the refused expire");
    assert!(!rig.lanes.handing_back());
    assert!(other.right().allows(rig.mono.get()));
}

/// A store that does not answer, a write it refuses, or a wall clock that is
/// not set at the hand-back: `expired=0` is reported once, the app does not
/// wait, and nothing is tried again (not on the next turns, not when the
/// store or the clock is back): the lease runs out on its term.
#[test]
fn a_hand_back_without_store_or_clock_is_tried_once_and_reported() {
    for case in ["down", "refused", "unset"] {
        let rig = Rig::new(&format!("once-{case}"));
        let mut run = rig.start();
        let a = rig.open("a");
        rig.push(&["a1"]);
        run.turn();
        rig.close(&a);
        run.turn();
        let held = rig.stored("a");
        match case {
            "down" => rig.down.set(true),
            "refused" => rig.stores.borrow_mut().get_mut("a").unwrap().refuse = true,
            _ => rig.unset.set(true),
        }
        rig.advance(20);
        rig.release("a1");
        run.turn();
        assert_eq!(rig.gone(), [gone("a", false, 20)], "{case}");
        assert!(!rig.lanes.handing_back(), "{case}");
        let asked = usize::from(case != "unset");
        let writes = 1 + usize::from(case == "refused");
        assert_eq!((rig.asked.borrow().len(), rig.writes("a")), (asked, writes));
        rig.down.set(false);
        rig.stores.borrow_mut().get_mut("a").unwrap().refuse = false;
        rig.unset.set(false);
        for _ in 0..5 {
            rig.advance(TTL / 6);
            rig.fired.set(1);
            run.turn();
            assert_eq!(rig.fired.get(), 1, "{case}: no timer runs");
        }
        rig.fired.set(0);
        assert_eq!((rig.asked.borrow().len(), rig.writes("a")), (asked, writes));
        assert_eq!(rig.stored("a"), held);
        assert_eq!(held.expires_at, u64::try_from(T0).unwrap() + TTL);
        assert!(rig.failures.borrow().is_empty());
        assert_eq!(rig.gone().len(), 1);
    }
}

/// The app ends at its grace while a lease still leaves (the lease task is
/// dropped): nothing is written after that, also once the job lands; the
/// lease runs out on its term.
#[test]
fn a_lease_task_that_ends_while_a_lease_leaves_writes_nothing_after() {
    let rig = Rig::new("taskgone");
    let mut run = rig.start();
    let a = rig.open("a");
    rig.push(&["a1"]);
    run.turn();
    rig.close(&a);
    run.turn();
    assert!(rig.lanes.handing_back());
    let held = rig.stored("a");
    run.lease = None;
    rig.release("a1");
    run.turn();
    assert_eq!(rig.log(), ["start a1", "land a1"]);
    assert!(rig.asked.borrow().is_empty() && rig.gone().is_empty());
    assert_eq!(rig.stored("a"), held);
    assert_eq!(held.expires_at, u64::try_from(T0).unwrap() + TTL);
}

/// The app drops the data lane while a job of a leaving lease waits for its
/// PUT: the job is cut off, not done (its PUT may still land), so it never
/// counts as ran and the lease is not handed back; it runs out on its term.
#[test]
fn a_data_job_cut_off_by_the_stop_does_not_count_as_ran() {
    let rig = Rig::new("cutoff");
    let mut run = rig.start();
    let a = rig.open("a");
    rig.push(&["a1"]);
    run.turn();
    rig.close(&a);
    run.turn();
    let held = rig.stored("a");
    run.pump = None;
    assert_eq!(rig.log(), ["start a1", "cancelled a1"]);
    run.turn();
    assert!(rig.asked.borrow().is_empty() && rig.gone().is_empty());
    assert_eq!(rig.stored("a"), held);
    assert!(
        rig.lanes.handing_back(),
        "the app ends without the hand-back"
    );
}

/// A job that fails (its store call returned an error) has ended: nothing of
/// it is in flight, and it counts as ran.
#[test]
fn a_data_job_that_fails_counts_as_ran() {
    let rig = Rig::new("failed");
    let mut run = rig.start();
    let a = rig.open("a");
    rig.push(&["a1", "fail-a2"]);
    run.turn();
    rig.close(&a);
    run.turn();
    rig.release("a1");
    run.turn();
    assert_eq!(rig.log(), ["start a1", "land a1", "fail fail-a2"]);
    assert_eq!(rig.gone(), [gone("a", true, 0)]);
    assert!(!rig.lanes.handing_back());
}

/// `settle` at its edges: two owners waiting for the same busy lane both
/// see it idle; a bound of zero is true on an idle lane and false on a busy
/// one.
#[test]
fn settle_wakes_every_owner_and_a_zero_bound_reads_the_lane() {
    let rig = Rig::new("settle");
    let mut run = Running {
        pump: Some(rig.pump()),
        lease: None,
    };
    let seen = RefCell::new(Vec::new());
    let (lanes, seen) = (&rig.lanes, &seen);
    let waits = move |sus: &Suspender| {
        let never = |_: Duration| -> Sleeping<'_> { Box::pin(pending()) };
        let idle = OwnerLanes::new(lanes, sus, &never).settle(1_000);
        seen.borrow_mut().push(idle);
    };
    let looks = move |sus: &Suspender| {
        let now = |_: Duration| -> Sleeping<'_> { Box::pin(ready(())) };
        let idle = OwnerLanes::new(lanes, sus, &now).settle(0);
        seen.borrow_mut().push(idle);
    };
    let mut cx = Context::from_waker(Waker::noop());
    rig.push(&["s1"]);
    run.turn();
    // SAFETY: De eigenaars parkeren alleen via `Suspender::wait`; geen
    // verwijzing naar de stack na terugkeer, geen longjmp.
    let (mut one, mut two) = unsafe { (Task::new(1 << 16, waits), Task::new(1 << 16, waits)) };
    let (one, two) = (one.as_mut().unwrap(), two.as_mut().unwrap());
    assert!(Pin::new(&mut *one).poll(&mut cx).is_pending());
    assert!(Pin::new(&mut *two).poll(&mut cx).is_pending());
    // SAFETY: Idem.
    let mut busy = unsafe { Task::new(1 << 16, looks) }.unwrap();
    assert!(Pin::new(&mut busy).poll(&mut cx).is_ready());
    assert_eq!(*seen.borrow(), [false]);
    rig.release("s1");
    run.turn();
    assert!(Pin::new(&mut *one).poll(&mut cx).is_ready());
    assert!(Pin::new(&mut *two).poll(&mut cx).is_ready());
    // SAFETY: Idem.
    let mut idle = unsafe { Task::new(1 << 16, looks) }.unwrap();
    assert!(Pin::new(&mut idle).poll(&mut cx).is_ready());
    assert_eq!(*seen.borrow(), [false, true, true, true]);
}

/// The rule of the hand-back over random interleavings of one slot (seeded,
/// deterministic): owners open and close tenants `a` and `b`, push uploads
/// whose PUTs land in any order the gates allow, and the executor polls the
/// stacks or fires the timer at random moments. Within the term (the clock
/// stays far below it) only a hand-back lets anybody claim.
///
/// Safety: once a claim of generation g on a key happened, no PUT of an
/// earlier generation of that key lands. Liveness: after the stop (every
/// owner closed, every PUT landed) nothing is handing back and every key can
/// be claimed at once.
#[test]
fn a_successor_never_claims_before_every_put_of_its_predecessor_landed() {
    for seed in 0..150_u64 {
        let rig = Rig::new(&format!("model-{seed}"));
        let mut run = rig.start();
        let mut state = seed ^ 0x9E37_79B9_7F4A_7C15;
        let mut roll = |n: usize| -> usize {
            state = state
                .wrapping_mul(6_364_136_223_846_793_005)
                .wrapping_add(1_442_695_040_888_963_407);
            usize::try_from(state >> 33).unwrap() % n
        };
        let mut open: Option<(&str, Right)> = None;
        let mut waiting: Vec<String> = Vec::new();
        let mut keys = BTreeSet::new();
        for step in 0..150 {
            rig.advance(1);
            match roll(7) {
                0 if open.is_none() => {
                    let key = ["a", "b"][roll(2)];
                    if let Some(lease) = rig.claim(key) {
                        let generation = lease.generation();
                        rig.log
                            .borrow_mut()
                            .push(format!("claim {key}-{generation}"));
                        open = Some((key, lease.right()));
                        rig.lanes.keep(key, lease);
                        keys.insert(key);
                    }
                }
                1 | 2 => {
                    if let Some((key, right)) = &open {
                        let job = format!("{key}-{}-{step}", right.token());
                        rig.push(&[&job]);
                        waiting.push(job);
                    }
                }
                3 => {
                    if let Some((_, right)) = open.take() {
                        rig.close(&right);
                    }
                }
                4 if !waiting.is_empty() => {
                    let job = waiting.swap_remove(roll(waiting.len()));
                    rig.release(&job);
                }
                5 => {
                    rig.fired.set(1);
                    run.turn();
                    rig.fired.set(0);
                }
                _ => run.turn(),
            }
        }
        // The stop: the last owner closes and every PUT lands.
        if let Some((_, right)) = open.take() {
            rig.close(&right);
        }
        waiting.iter().for_each(|job| rig.release(job));
        run.turn();
        let log = rig.log();
        assert!(!rig.lanes.handing_back(), "seed {seed}: {log:?}");
        let mut claimed: BTreeMap<&str, u64> = BTreeMap::new();
        for line in &log {
            if let Some(c) = line.strip_prefix("claim ") {
                let (key, generation) = c.split_once('-').unwrap();
                claimed.insert(key, generation.parse().unwrap());
            } else if let Some(job) = line.strip_prefix("land ") {
                let mut parts = job.split('-');
                let key = parts.next().unwrap();
                let generation: u64 = parts.next().unwrap().parse().unwrap();
                assert!(
                    claimed[key] <= generation,
                    "seed {seed}: {job} landed after the claim of {key}-{}: {log:?}",
                    claimed[key]
                );
            }
        }
        for key in keys {
            assert!(
                rig.claim(key).is_some(),
                "seed {seed}: {key} was not handed back: {log:?} {:?}",
                rig.gone()
            );
        }
        assert!(rig.gone().iter().all(|(_, expired, _)| *expired));
    }
}
