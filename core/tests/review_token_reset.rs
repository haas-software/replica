//! REVIEW v3.2.9, finding 1 (data loss): the fencing token restarts at 1.
//!
//! `Writer::release` deletes the lease object and `Discovery::plan_claim`
//! gives generation 1 to whoever claims an absent lease. Two different
//! writers therefore carry the same token, and Prepare's "is the manifest
//! ahead of my marker my own uncertain one?" (`prepare::ours`) answers yes
//! for another writer's manifest: the old volume is republished as a new
//! snapshot and the other writer's confirmed commit drops out of `current`.
//!
//! A (token 1) publishes 1 and 2, then its manifest PUT for 3 never reaches
//! the store and A dies: marker uncertain=3, uncertain_lease=1. The lease
//! runs out. B takes over (token 2), restores, writes nothing, stops cleanly
//! (lease deleted). B opens again: token 1. B publishes 3 and stops. A comes
//! back on its old volume.
//!
//! v3.2.9 expected `Error::ForeignAhead` and got `Reason::NewSnapshot`, after
//! which B's row was gone. v4: the token never restarts (no release), and the
//! store wins: A is restored to a1,a2,b3 and loses its own unpublished a3.
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]
mod support;
use replica_core::{
    Error,
    local::Name,
    marker::LocalMarker,
    object::{self, StoreError},
    owner::{Config, Replica},
    prepare::Reason,
    replication,
    time::Time,
    writer::{MemBackend, Right, Role, claim},
};
use replica_sqlite::{Engine, Storage, Value};
use std::ffi::CStr;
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
fn writer(lease: &mut MemBackend, node: &str, t: i64) -> Right {
    match claim(&mut Fs::default(), lease, node, TTL, at(t), mono(t)).unwrap() {
        Role::Writer(w) => w.right(),
        Role::Reader { leader } => panic!("reader, leader {leader:?}"),
    }
}
fn sql<B: Storage>(r: &Replica, fs: &mut B, heap: &mut [u64], sql: &CStr) {
    let mut vfs = r.vfs(fs).unwrap();
    // SAFETY: one SQLite test in this binary; every engine closes before the next.
    let mut engine = unsafe { Engine::initialize(heap, &mut vfs) }.unwrap();
    engine.open(c"db").unwrap().execute(sql).unwrap();
}
fn verify(heap: &mut [u64], b: &mut Fs, name: &Name) -> replica_core::Result {
    // SAFETY: one SQLite test in this binary; no other engine lives now.
    let mut engine = unsafe { Engine::initialize(heap, b) }?;
    let mut db = engine.open(name.cstr()?)?;
    let mut q = db.prepare(c"PRAGMA integrity_check")?;
    assert!(q.step()?);
    assert_eq!(q.column(0)?, Value::Text("ok"));
    Ok(())
}
fn tip(bucket: &mut Bucket) -> (String, u64) {
    let current = String::from_utf8(bucket.data[&format!("{NS}/current")].clone()).unwrap();
    let prefix = replication::generation_prefix(NS, &current).unwrap();
    let layout = object::layout(bucket, &prefix).unwrap();
    let last = layout.plan(None).unwrap().last().unwrap().sequence;
    (current, last)
}
#[test]
fn a_reused_token_lets_an_old_volume_replace_another_writers_commit() {
    let mut heap = vec![0u64; 512 * 1024];
    let heap = &mut heap[..];
    let mut bucket = Bucket::default();
    let mut lease = MemBackend::new();
    // A: sequence 1 and 2 under token 1.
    let mut fa = Fs::default();
    let wa = writer(&mut lease, "a", 0);
    assert_eq!(wa.token(), 1);
    let mut ra = Replica::prepare(&mut fa, &mut bucket, wa, config(), at(0), |_, _| {
        panic!("empty bootstrap")
    })
    .unwrap();
    for (t, insert) in [
        (
            1_000,
            c"CREATE TABLE item(id INTEGER PRIMARY KEY, value TEXT); INSERT INTO item(value) VALUES('a1')",
        ),
        (2_000, c"INSERT INTO item(value) VALUES('a2')"),
    ] {
        sql(&ra, &mut fa, heap, insert);
        fa.clock.set(t);
        assert!(support::sync(&mut ra, &mut fa, &mut bucket, at(t)).unwrap().published);
    }
    // A's manifest for 3 never reaches the store; A dies with its lease.
    sql(&ra, &mut fa, heap, c"INSERT INTO item(value) VALUES('a3')");
    bucket.fail_put_match = Some("/L0/".into());
    bucket.fail_before_put = true;
    fa.clock.set(3_000);
    assert_eq!(
        support::sync(&mut ra, &mut fa, &mut bucket, at(3_000)).err(),
        Some(Error::Object(StoreError::Transport))
    );
    bucket.fail_put_match = None;
    bucket.fail_before_put = false;
    drop(ra);
    let mut fa = fa.cold();
    let marker = LocalMarker::load(&mut fa, Name::new("db").unwrap()).unwrap();
    assert_eq!(
        (
            marker.value.sequence,
            marker.value.uncertain,
            marker.value.uncertain_lease
        ),
        (2, 3, 1)
    );
    assert_eq!(tip(&mut bucket).1, 2, "A's 3 is not in the store");
    // B takes over after the lease ran out (token 2), restores, writes
    // nothing to this file and stops cleanly. v4: a stop releases nothing, the
    // lease object stays and runs out.
    let mut fb = Fs::default();
    fb.clock.set(40_000);
    let wb = writer(&mut lease, "b", 40_000);
    assert_eq!(wb.token(), 2);
    let rb = Replica::prepare(&mut fb, &mut bucket, wb, config(), at(40_000), |b, name| {
        verify(heap, b, name)
    })
    .unwrap();
    assert_eq!(rb.status().reason, Reason::Restored);
    drop(rb);
    // B opens again: v4, the token goes on (it used to start over at 1, A's token).
    let mut fb = fb.cold();
    fb.clock.set(80_000);
    let wb = writer(&mut lease, "b", 80_000);
    assert_eq!(wb.token(), 3, "the fencing token never restarts");
    let mut rb = Replica::prepare(&mut fb, &mut bucket, wb, config(), at(80_000), |_, _| {
        panic!("B's own volume")
    })
    .unwrap();
    sql(&rb, &mut fb, heap, c"INSERT INTO item(value) VALUES('b3')");
    fb.clock.set(81_000);
    assert!(
        support::sync(&mut rb, &mut fb, &mut bucket, at(81_000))
            .unwrap()
            .published
    );
    assert_eq!(rb.try_marker().unwrap().sequence, 3);
    drop(rb);
    let before = tip(&mut bucket);
    assert_eq!(before.1, 3);
    // A returns on its old volume, with a3 that never reached the store.
    fa.clock.set(120_000);
    let wa = writer(&mut lease, "a", 120_000);
    // v4 (Derek, 12 Dec 2026): there is no `ForeignAhead` any more. The store
    // wins: A's volume is restored from B's state and A's own unpublished row
    // is dropped (loss of the latest writes is accepted). What must hold is
    // that B's confirmed commit is never replaced by A's old volume.
    assert_eq!(wa.token(), 4);
    let ra = Replica::prepare(
        &mut fa,
        &mut bucket,
        wa,
        config(),
        at(120_000),
        |b, name| verify(heap, b, name),
    )
    .unwrap();
    assert_eq!(ra.status().reason, Reason::Restored);
    assert_eq!(tip(&mut bucket), before, "B's sequence 3 stays current");
    let mut vfs = ra.vfs(&mut fa).unwrap();
    // SAFETY: one SQLite test in this binary; every engine closes before the next.
    let mut engine = unsafe { Engine::initialize(heap, &mut vfs) }.unwrap();
    let mut db = engine.open(c"db").unwrap();
    let mut q = db
        .prepare(c"SELECT group_concat(value, ',') FROM (SELECT value FROM item ORDER BY id)")
        .unwrap();
    assert!(q.step().unwrap());
    assert_eq!(q.column(0).unwrap(), Value::Text("a1,a2,b3"));
}
