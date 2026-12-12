//! Review 2 of v4 (12 Dec 2026): since the lease is written expired at the
//! close (`Lease::expire`), a PUT that is merely still in flight at the close
//! lands after the successor's claim.
//!
//! KAM.md accepts a `current` PUT of a dead writer "that lands more than one
//! TTL late". That bound came from the lease: nobody could claim before the
//! term ran out, and a data call stays under a third of it. The expire write
//! removed the wait and not the PUT: the server closes with
//! `Group::close` (revoke) and `Lanes::revoked` at once, without waiting for
//! the job on the data lane (`kernel/tenant/src/replicated.rs`,
//! `close_files`; `Group::flush` gave it 1.5 s at most before). The window
//! is now every close with a snapshot's `current` in flight, at 0 ms.
//!
//! The successor's confirmed publication is then missing from every restore
//! until its maintenance moves `current` back (at most once a minute, and
//! only if it lives that long). `late_put.rs` (`a_late_current`) has the
//! same picture with a takeover after the term.
//!
//! Fixed (12 Dec 2026): the lease is written expired only when no store call
//! of the writer is in flight (the data lane is idle); otherwise it runs out
//! and nobody claims before the term is over. The test follows that rule: a
//! library call cannot see the host's lane, so the close below asks the
//! bucket what the lease task asks its data lane, and the successor claims
//! when the term is over. Its publication is then never hidden.
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]
mod support;
use replica_core::{
    local::Name,
    object::Store,
    owner::{Config, Replica},
    prepare::Reason,
    time::Time,
    writer::{Lease, MemBackend, Role, claim},
};
use replica_sqlite::{Engine, Storage, Value};
use std::ffi::CString;
use support::{Bucket, Fs};
const NS: &str = "replica/test";
const TTL: u64 = 30_000;
fn at(ms: i64) -> Time {
    let ms = 1_790_765_296_000 + ms;
    Time::unix(ms / 1000, (ms % 1000) as u32 * 1_000_000).unwrap()
}
/// The monotonic clock (ms) at the moment of `at(ms)`.
fn mono(ms: i64) -> u64 {
    u64::try_from(ms).unwrap()
}
fn config() -> Config {
    let mut config = Config::new(NS, &"1".repeat(64), Name::new("db").unwrap(), 65536).unwrap();
    config.interval = 1;
    config
}
fn held(lease: &mut MemBackend, node: &str, t: i64) -> Lease {
    match claim(&mut Fs::default(), lease, node, TTL, at(t), mono(t)).unwrap() {
        Role::Writer(held) => held,
        Role::Reader { leader } => panic!("reader, leader {leader:?}"),
    }
}
fn insert(r: &Replica, fs: &mut Fs, heap: &mut [u64], value: &str) {
    let sql = CString::new(format!(
        "CREATE TABLE IF NOT EXISTS item(id INTEGER PRIMARY KEY, value TEXT); \
         INSERT INTO item(value) VALUES('{value}')"
    ))
    .unwrap();
    let mut vfs = r.vfs(fs).unwrap();
    // SAFETY: one SQLite test in this binary; every engine closes before the next.
    let mut engine = unsafe { Engine::initialize(heap, &mut vfs) }.unwrap();
    engine.open(c"db").unwrap().execute(&sql).unwrap();
}
fn verify<B: Storage>(heap: &mut [u64], b: &mut B, name: &Name) -> replica_core::Result {
    // SAFETY: one SQLite test in this binary; no other engine lives now.
    let mut engine = unsafe { Engine::initialize(heap, b) }?;
    let mut db = engine.open(name.cstr()?)?;
    let mut q = db.prepare(c"PRAGMA integrity_check")?;
    assert!(q.step()?);
    assert_eq!(q.column(0)?, Value::Text("ok"));
    Ok(())
}
/// The rows an empty node restores from the store, integrity checked.
fn restored(heap: &mut [u64], bucket: &mut Bucket) -> String {
    let mut fs = Fs::default();
    fs.clock.set(900_000);
    let r = Replica::prepare(
        &mut fs,
        bucket,
        support::writer(),
        config(),
        at(900_000),
        |b, name| verify(heap, b, name),
    )
    .unwrap();
    assert_eq!(r.status().reason, Reason::Restored);
    drop(r);
    let mut cold = fs.cold();
    // SAFETY: one SQLite test in this binary; no other engine lives now.
    let mut engine = unsafe { Engine::initialize(heap, &mut cold) }.unwrap();
    let mut db = engine.open(c"db").unwrap();
    let mut q = db
        .prepare(c"SELECT group_concat(value, ',') FROM (SELECT value FROM item ORDER BY id)")
        .unwrap();
    assert!(q.step().unwrap());
    match q.column(0).unwrap() {
        Value::Text(s) => s.to_string(),
        v => panic!("{v:?}"),
    }
}
fn current(bucket: &mut Bucket) -> String {
    String::from_utf8(bucket.get(&format!("{NS}/current"), 255).unwrap()).unwrap()
}
fn sync_at(
    r: &mut Replica,
    fs: &mut Fs,
    bucket: &mut Bucket,
    t: i64,
) -> replica_core::Result<bool> {
    fs.clock.set(t);
    support::sync(r, fs, bucket, at(t)).map(|synced| synced.published)
}
#[test]
fn a_put_in_flight_at_the_close_does_not_hide_the_successors_publication() {
    let mut heap = vec![0u64; 512 * 1024];
    let mut bucket = Bucket::default();
    let mut lease = MemBackend::new();
    // A's generation is due: its next publication is a snapshot in a new
    // generation, and the PUT of `current` is in flight when A closes.
    let mut renewing = config();
    renewing.generation = 1;
    let mut fa = Fs::default();
    let mut a = held(&mut lease, "a", 0);
    let mut ra = Replica::prepare(&mut fa, &mut bucket, a.right(), renewing, at(0), |_, _| {
        panic!("empty bootstrap")
    })
    .unwrap();
    for (t, value) in [(1_000, "a1"), (2_000, "a2")] {
        insert(&ra, &mut fa, &mut heap, value);
        assert!(sync_at(&mut ra, &mut fa, &mut bucket, t).unwrap());
    }
    let old = current(&mut bucket);
    insert(&ra, &mut fa, &mut heap, "a3");
    bucket.late = Some("/current".into());
    assert!(sync_at(&mut ra, &mut fa, &mut bucket, 9_000).is_err());
    assert_eq!(bucket.flying.len(), 1, "current is on its way");
    // The close: the right goes. The lease is written expired only when no
    // PUT of this writer is in flight (the rule of `Lease::expire`; on HopOS
    // the lease task reads the data lane). One is, so the lease runs out.
    ra.close();
    a.right().revoke();
    if bucket.flying.is_empty() {
        a.expire(&mut lease, at(9_100), mono(9_100));
    }
    // Nobody claims while the term runs: not B at that moment.
    let early = claim(
        &mut Fs::default(),
        &mut lease,
        "b",
        TTL,
        at(9_100),
        mono(9_100),
    );
    assert!(matches!(early, Ok(Role::Reader { .. })));
    // A's PUT lands, 400 ms after it was sent: well inside its call budget,
    // and so before anybody could hold the lease.
    assert_eq!(bucket.land(), 1);
    assert_ne!(current(&mut bucket), old);
    // B claims when the term is over, restores what the store has by then
    // (A's complete snapshot) and publishes b4: confirmed by the store.
    let mut fb = Fs::default();
    fb.clock.set(30_001);
    let b = held(&mut lease, "b", 30_001);
    let mut rb = Replica::prepare(
        &mut fb,
        &mut bucket,
        b.right(),
        config(),
        at(30_001),
        |f, n| verify(&mut heap, f, n),
    )
    .unwrap();
    assert_eq!(rb.status().reason, Reason::Restored);
    insert(&rb, &mut fb, &mut heap, "b4");
    assert!(sync_at(&mut rb, &mut fb, &mut bucket, 30_500).unwrap());
    // Nothing of A is on its way any more: no PUT can land after the
    // successor's publication and hide it.
    assert!(bucket.flying.is_empty());
    assert_eq!(
        restored(&mut heap, &mut bucket),
        "a1,a2,a3,b4",
        "a PUT that was in flight at the close replaced the restore point of the holder"
    );
}
