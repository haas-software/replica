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
    writer::{Backend, Lease, LeaseState, MemBackend, Phase, Role, claim, discovery},
};
use replica_hopos::lanes::{Lanes, OwnerLanes};
use replica_sqlite::{Storage, host::Dir};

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

/// The lease in the store, counting the calls that reach it.
#[derive(Default)]
struct Counting {
    inner: MemBackend,
    writes: usize,
    reads: usize,
}
impl Backend for Counting {
    fn read(&mut self) -> discovery::Result<(LeaseState, String)> {
        self.reads += 1;
        self.inner.read()
    }
    fn write(&mut self, prev: &str, state: &LeaseState) -> discovery::Result<String> {
        self.writes += 1;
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
