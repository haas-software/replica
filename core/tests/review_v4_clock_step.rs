//! Review of v4.0.0 (12-12-2026): the write right is measured on the wall clock.
//!
//! Guarantee 1 is "one active writer: an instance that cannot keep its lease
//! stops writing". The right is `Phase::Valid(until)` with `until` in Unix
//! milliseconds, and everyone (`Right::check`, `Right::allows`, the VFS at the
//! start of a transaction, the pump before a PUT) compares it with the wall
//! clock of the node. The lease in the store carries `expires_at` on the same
//! wall clock. A wall clock that is set back (an NTP correction, a late first
//! sync after boot) therefore does two things on the holder:
//!
//! - the right stays `Valid` for the size of the step longer than the 20 s it
//!   was given, without any renewal;
//! - the next renewal writes an `expires_at` that is that much *earlier*: the
//!   lease in the store is expired for every other node while the holder
//!   still writes.
//!
//! Asked: a holder whose clock was set back never has a valid right while
//! another node holds the lease. (A monotonic clock for the deadline does it:
//! the wall clock is only needed for `expires_at` in the store.)
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]
mod support;
use replica_core::{
    time::Time,
    writer::{Lease, MemBackend, Phase, Role, claim},
};
use support::Fs;
const TTL: u64 = 30_000;
const BASE: i64 = 1_790_765_296_000;
fn at(ms: i64) -> Time {
    let ms = BASE + ms;
    Time::unix(ms / 1000, (ms % 1000) as u32 * 1_000_000).unwrap()
}
/// The monotonic clock (ms) at the moment of `at(ms)`.
fn mono(ms: i64) -> u64 {
    u64::try_from(ms).unwrap()
}
fn writer(role: Role) -> Lease {
    match role {
        Role::Writer(w) => w,
        Role::Reader { leader } => panic!("reader, leader {leader:?}"),
    }
}
/// How far A's wall clock is set back.
const STEP: i64 = 60_000;

/// The store does not answer A (so nothing tells it the lease is gone), and
/// A's clock is set back a minute. The lease runs out for everyone else after
/// its 30 s; B claims it. A must not have a valid right then.
#[test]
fn review_a_clock_set_back_does_not_stretch_the_write_deadline() {
    let mut fs = Fs::default();
    let mut lease = MemBackend::new();
    let a = writer(claim(&mut fs, &mut lease, "a", TTL, at(0), mono(0)).unwrap());
    let right = a.right();
    assert_eq!(right.phase(mono(0)), Phase::Valid(mono(20_000)));
    // 31 s of real time later, no renewal got through: B takes the lease over.
    let b = writer(claim(&mut fs, &mut lease, "b", TTL, at(31_000), mono(31_000)).unwrap());
    assert_eq!(b.generation(), 2);
    // A's wall clock was set back meanwhile: it reads T-29 s (`at(31_000 -
    // STEP)`). The right is read on A's monotonic clock (v4 fix: `Right::phase`
    // and `Right::check` take the monotonic clock, the wall clock is gone
    // from them), and that reads 31 s whatever the wall clock was set to.
    let a_now = mono(31_000);
    assert!(
        !right.allows(a_now),
        "two writers: B holds the lease (generation {}), and 31 s after its last confirmed \
         renewal A's right still reads {:?} because its wall clock was set back",
        b.generation(),
        right.phase(a_now)
    );
}

/// The store answers everyone. A's clock is set back a minute; its lease task
/// renews on its timer as always. That renewal must not hand the lease to
/// another node while A's right is valid.
#[test]
fn review_a_renewal_after_a_clock_set_back_keeps_the_lease() {
    let mut fs = Fs::default();
    let mut lease = MemBackend::new();
    let mut a = writer(claim(&mut fs, &mut lease, "a", TTL, at(0), mono(0)).unwrap());
    let right = a.right();
    assert_eq!(
        a.renew(&mut lease, at(5_000), mono(5_000)),
        Phase::Valid(mono(25_000))
    );
    // Real time T+10 s, A's clock reads a minute less: the renewal of the timer.
    let phase = a.renew(&mut lease, at(10_000 - STEP), mono(10_000));
    assert!(matches!(phase, Phase::Valid(_)), "A renewed: {phase:?}");
    // Real time T+11 s: B, with a true clock, asks for the lease.
    let b = claim(&mut fs, &mut lease, "b", TTL, at(11_000), mono(11_000)).unwrap();
    let a_writes = right.allows(mono(11_000));
    assert!(
        !(a_writes && matches!(b, Role::Writer(_))),
        "two writers: A renewed a second ago and its right is valid, yet B was given the lease \
         (A's renewal wrote an expires_at a minute in the past)"
    );
}
