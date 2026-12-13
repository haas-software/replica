//! A PUT that lands after the client gave up (one SQLite test per binary).
//!
//! A timed-out PUT is not a cancelled PUT: the store may commit it later
//! (`support::Bucket::late`, `Bucket::land`). Guarantee 2: whatever lands
//! late, an empty node opens a complete restore point.
//!
//! - A segment: the retry sends the same key and bytes, so the late one
//!   changes nothing; from a writer that is gone it is an object no manifest
//!   names.
//! - `current`: the retry writes the same value. From a writer that is gone,
//!   `current` then names that writer's complete snapshot until the holder's
//!   next maintenance round puts it back: a restore in between is consistent
//!   but misses what the holder published since.
//! - A raw manifest after takeover must never be compacted ahead of the
//!   new holder's confirmed sequence.
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]
mod support;
use replica_core::{
    Error,
    local::Name,
    object::{self, Store, StoreError},
    owner::{Config, Replica},
    prepare::Reason,
    replication,
    time::Time,
    writer::{Lease, MemBackend, Phase, Role, claim},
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
    // These steps are seconds apart: no wait before a fresh snapshot.
    config.snapshot_wait = 0;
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
fn tip(bucket: &mut Bucket) -> (String, u64) {
    let current = current(bucket);
    let prefix = replication::generation_prefix(NS, &current).unwrap();
    let layout = object::layout(bucket, &prefix).unwrap();
    let last = layout.plan(None).unwrap().last().unwrap().sequence;
    (current, last)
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
/// A publishes a1 and a2 under token 1 with `config`.
fn start(
    heap: &mut [u64],
    bucket: &mut Bucket,
    lease: &mut MemBackend,
    config: Config,
) -> (Replica, Fs) {
    let mut fa = Fs::default();
    let right = held(lease, "a", 0).right();
    let mut ra = Replica::prepare(&mut fa, bucket, right, config, at(0), |_, _| {
        panic!("empty bootstrap")
    })
    .unwrap();
    for (t, value) in [(1_000, "a1"), (2_000, "a2")] {
        insert(&ra, &mut fa, heap, value);
        assert!(sync_at(&mut ra, &mut fa, bucket, t).unwrap());
    }
    (ra, fa)
}
/// B takes over at 40 s on an empty volume, restores and publishes b3 at
/// 41 s. Gives B with its lease, for a test that keeps it.
fn b_takes_over(
    heap: &mut [u64],
    bucket: &mut Bucket,
    lease: &mut MemBackend,
    expect: &str,
) -> (Replica, Fs, Lease) {
    let mut fb = Fs::default();
    fb.clock.set(40_000);
    let held = held(lease, "b", 40_000);
    let mut rb = Replica::prepare(
        &mut fb,
        bucket,
        held.right(),
        config(),
        at(40_000),
        |b, n| verify(heap, b, n),
    )
    .unwrap();
    assert_eq!(rb.status().reason, Reason::Restored);
    insert(&rb, &mut fb, heap, "b3");
    assert!(sync_at(&mut rb, &mut fb, bucket, 41_000).unwrap());
    assert_eq!(restored(heap, bucket), expect);
    (rb, fb, held)
}
fn a_late_segment(heap: &mut [u64]) {
    // The same life: the retry sends the same key and bytes.
    for lands_first in [false, true] {
        let mut bucket = Bucket::default();
        let mut lease = MemBackend::new();
        let (mut ra, mut fa) = start(heap, &mut bucket, &mut lease, config());
        insert(&ra, &mut fa, heap, "a3");
        bucket.late = Some("/data/".into());
        assert_eq!(
            sync_at(&mut ra, &mut fa, &mut bucket, 3_000).err(),
            Some(Error::Object(StoreError::Transport))
        );
        assert_eq!(bucket.flying.len(), 1, "the segment is on its way");
        assert_eq!(
            restored(heap, &mut bucket),
            "a1,a2",
            "the previous restore point"
        );
        if lands_first {
            assert_eq!(bucket.land(), 1);
            assert_eq!(
                restored(heap, &mut bucket),
                "a1,a2",
                "no manifest names it yet"
            );
        }
        assert!(sync_at(&mut ra, &mut fa, &mut bucket, 4_000).unwrap());
        assert_eq!(restored(heap, &mut bucket), "a1,a2,a3");
        if !lands_first {
            let before = bucket.data.clone();
            assert_eq!(bucket.land(), 1);
            assert_eq!(bucket.data, before, "the same key, the same bytes");
        }
        assert_eq!(tip(&mut bucket).1, 3);
        assert_eq!(restored(heap, &mut bucket), "a1,a2,a3");
    }
    // The writer is gone and another one went on: the late segment is an
    // object no manifest names.
    let mut bucket = Bucket::default();
    let mut lease = MemBackend::new();
    let (mut ra, mut fa) = start(heap, &mut bucket, &mut lease, config());
    insert(&ra, &mut fa, heap, "a3");
    bucket.late = Some("/data/".into());
    assert!(sync_at(&mut ra, &mut fa, &mut bucket, 3_000).is_err());
    drop(ra);
    let _b = b_takes_over(heap, &mut bucket, &mut lease, "a1,a2,b3");
    let before = tip(&mut bucket);
    assert_eq!(bucket.land(), 1);
    assert_eq!(tip(&mut bucket), before);
    assert_eq!(restored(heap, &mut bucket), "a1,a2,b3");
}
fn a_late_current(heap: &mut [u64]) {
    // A's generation is due: its next publication is a snapshot in a new
    // generation, and the PUT of `current` is the one that lands late.
    let renewing = || {
        let mut config = config();
        config.generation = 1;
        config
    };
    let begin = |heap: &mut [u64]| {
        let mut bucket = Bucket::default();
        let mut lease = MemBackend::new();
        let (mut ra, mut fa) = start(heap, &mut bucket, &mut lease, renewing());
        let old = current(&mut bucket);
        insert(&ra, &mut fa, heap, "a3");
        bucket.late = Some("/current".into());
        assert_eq!(
            sync_at(&mut ra, &mut fa, &mut bucket, 9_000).err(),
            Some(Error::Object(StoreError::Transport))
        );
        assert_eq!(bucket.flying.len(), 1, "current is on its way");
        assert_eq!(current(&mut bucket), old);
        assert_ne!(ra.try_marker().unwrap().generation, old);
        assert_eq!(
            restored(heap, &mut bucket),
            "a1,a2",
            "the previous restore point"
        );
        (bucket, lease, ra, fa, old)
    };
    // The same life: the retry writes the same value.
    let (mut bucket, _, mut ra, mut fa, old) = begin(heap);
    assert!(sync_at(&mut ra, &mut fa, &mut bucket, 10_000).unwrap());
    let new = current(&mut bucket);
    assert_ne!(new, old);
    assert_eq!(restored(heap, &mut bucket), "a1,a2,a3");
    let before = bucket.data.clone();
    assert_eq!(bucket.land(), 1);
    assert_eq!(bucket.data, before, "the same value");
    assert_eq!(restored(heap, &mut bucket), "a1,a2,a3");
    // The writer is gone; B went on in the old generation.
    let (mut bucket, mut lease, ra, _, old) = begin(heap);
    let zombie = ra.try_marker().unwrap().generation.clone();
    drop(ra);
    let sequence = tip(&mut bucket).1;
    let (mut rb, mut fb, mut held) = b_takes_over(heap, &mut bucket, &mut lease, "a1,a2,b3");
    assert_eq!(tip(&mut bucket), (old.clone(), sequence + 1));
    assert_eq!(bucket.land(), 1);
    // `current` names A's snapshot: complete and consistent, without b3.
    assert_eq!(current(&mut bucket), zombie);
    assert_eq!(restored(heap, &mut bucket), "a1,a2,a3");
    // B keeps its lease; the second audit of its life (two minutes after
    // the first, which ran before the PUT landed) puts `current` back, and
    // B's commit is in every restore.
    for t in (50_000..=170_000).step_by(10_000) {
        assert!(matches!(
            held.renew(&mut lease, at(t), mono(t)),
            Phase::Valid(_)
        ));
    }
    insert(&rb, &mut fb, heap, "b4");
    assert!(sync_at(&mut rb, &mut fb, &mut bucket, 172_000).unwrap());
    assert_eq!(current(&mut bucket), old, "the holder put current back");
    assert_eq!(tip(&mut bucket), (old, sequence + 2));
    assert_eq!(restored(heap, &mut bucket), "a1,a2,b3,b4");
}
/// A's third manifest lands after B restored through sequence 2. A window
/// containing A's third transaction would hide B's own third transaction.
fn a_late_manifest_before_maintenance(heap: &mut [u64]) {
    let mut bucket = Bucket::default();
    let mut lease = MemBackend::new();
    let (mut ra, mut fa) = start(heap, &mut bucket, &mut lease, config());
    insert(&ra, &mut fa, heap, "a3");
    bucket.late = Some("/L0/".into());
    assert_eq!(
        sync_at(&mut ra, &mut fa, &mut bucket, 3_000).err(),
        Some(Error::Object(StoreError::Transport))
    );
    drop(ra);

    let mut fb = Fs::default();
    fb.clock.set(40_000);
    let lb = held(&mut lease, "b", 40_000);
    let mut c = config();
    // The first window closes at t = 44 s.
    c.schedule = replica_core::maintenance::Schedule::parse("1m:2h").unwrap();
    let mut rb = Replica::prepare(&mut fb, &mut bucket, lb.right(), c, at(40_000), |b, n| {
        verify(heap, b, n)
    })
    .unwrap();
    assert_eq!(rb.try_marker().unwrap().sequence, 2);
    assert_eq!(bucket.land(), 1);
    fb.clock.set(45_000);
    let mut job = rb.maintenance_begin(&mut fb, at(45_000)).unwrap().unwrap();
    let result = job.run(&mut fb, &mut bucket, support::lease_of(&rb));
    assert_eq!(
        rb.maintenance_finish(&mut fb, job, result).unwrap_err(),
        Error::Gap
    );
    assert!(!bucket.data.keys().any(|k| k.ends_with("/complete")));

    insert(&rb, &mut fb, heap, "b3");
    assert!(sync_at(&mut rb, &mut fb, &mut bucket, 46_000).unwrap());
    assert_eq!(restored(heap, &mut bucket), "a1,a2,b3");
}
#[test]
fn a_put_that_lands_late_leaves_a_complete_restore_point() {
    let mut heap = vec![0u64; 512 * 1024];
    a_late_manifest_before_maintenance(&mut heap);
    let mut run = |f: fn(&mut [u64])| {
        std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| f(&mut heap))).is_ok()
    };
    let segment = run(a_late_segment);
    let current = run(a_late_current);
    assert!(segment && current, "segment: {segment}, current: {current}");
}
