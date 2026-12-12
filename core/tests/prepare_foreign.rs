//! Rule 5, "the store wins", and rules 2 and 3 beside it, with real SQLite
//! (one SQLite test per binary).
//!
//! A tenant runs on A (sequence 1 and 2), then on B (B restores from the
//! store and publishes sequence 3), then on A again with A's old files and
//! marker. The store is ahead of A's marker in the same generation, by
//! another writer.
//!
//! v3 restored A only when it was clean and refused to open otherwise
//! (`Error::ForeignAhead`). v4 (Derek, 12 Dec 2026: "a backup; we accept
//! loss"): the store always wins. A is restored to B's state, its own
//! unpublished rows are dropped and counted (`Status::dropped`), and B's
//! confirmed commit is never replaced. Our own volume (a clean stop: rule 2;
//! a crash in the middle of a publication: rule 3) continues without a
//! restore and without a new snapshot.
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
        Role::Reader { leader } => panic!("lezer, leider {leader:?}"),
    }
}
fn sql<B: Storage>(r: &Replica, fs: &mut B, heap: &mut [u64], sql: &CStr) {
    let mut vfs = r.vfs(fs).unwrap();
    // SAFETY: Eén SQLite-test in deze binary; iedere engine sluit vóór de volgende.
    let mut engine = unsafe { Engine::initialize(heap, &mut vfs) }.unwrap();
    engine.open(c"db").unwrap().execute(sql).unwrap();
}
fn items<B: Storage>(heap: &mut [u64], b: &mut B, name: &Name) -> String {
    // SAFETY: Eén SQLite-test in deze binary; geen andere engine leeft nu.
    let mut engine = unsafe { Engine::initialize(heap, b) }.unwrap();
    let mut db = engine.open(name.cstr().unwrap()).unwrap();
    let mut q = db
        .prepare(c"SELECT group_concat(value, ',') FROM (SELECT value FROM item ORDER BY id)")
        .unwrap();
    assert!(q.step().unwrap());
    match q.column(0).unwrap() {
        Value::Text(s) => s.to_string(),
        v => panic!("{v:?}"),
    }
}
fn verify(heap: &mut [u64], b: &mut Fs, name: &Name) -> replica_core::Result {
    // SAFETY: Eén SQLite-test in deze binary; geen andere engine leeft nu.
    let mut engine = unsafe { Engine::initialize(heap, b) }?;
    let mut db = engine.open(name.cstr()?)?;
    let mut q = db.prepare(c"PRAGMA integrity_check")?;
    assert!(q.step()?);
    assert_eq!(q.column(0)?, Value::Text("ok"));
    Ok(())
}
/// De generatie in `current` en de hoogste sequence daarin.
fn tip(bucket: &mut Bucket) -> (String, u64) {
    let current = String::from_utf8(bucket.data[&format!("{NS}/current")].clone()).unwrap();
    let prefix = replication::generation_prefix(NS, &current).unwrap();
    let layout = object::layout(bucket, &prefix).unwrap();
    let last = layout.plan(None).unwrap().last().unwrap().sequence;
    (current, last)
}
/// A publiceert 1 en 2 (onder token 1).
fn a_publishes(heap: &mut [u64], bucket: &mut Bucket, lease: &mut MemBackend) -> (Replica, Fs) {
    let mut fa = Fs::default();
    let mut ra = Replica::prepare(
        &mut fa,
        bucket,
        writer(lease, "a", 0),
        config(),
        at(0),
        |_, _| panic!("lege bootstrap"),
    )
    .unwrap();
    for (t, insert) in [
        (1_000, c"CREATE TABLE item(id INTEGER PRIMARY KEY, value TEXT); INSERT INTO item(value) VALUES('a1')"),
        (2_000, c"INSERT INTO item(value) VALUES('a2')"),
    ] {
        sql(&ra, &mut fa, heap, insert);
        fa.clock.set(t);
        assert!(support::sync(&mut ra, &mut fa, bucket, at(t)).unwrap().published);
    }
    assert_eq!(ra.try_marker().unwrap().sequence, 2);
    assert_eq!(ra.try_marker().unwrap().lease, 1);
    (ra, fa)
}
/// A publiceert 1 en 2 en stopt (met `unpublished`: met een write die nooit de
/// store haalde); B neemt over en publiceert 3. Geeft A's koude volume.
fn a_then_b(
    heap: &mut [u64],
    bucket: &mut Bucket,
    lease: &mut MemBackend,
    unpublished: bool,
) -> Fs {
    let (ra, mut fa) = a_publishes(heap, bucket, lease);
    if unpublished {
        // Een crash, of een lease die bleef en verliep: a3 haalde de store nooit.
        sql(&ra, &mut fa, heap, c"INSERT INTO item(value) VALUES('a3')");
        drop(ra);
    } else {
        // Een nette stop: alles gepubliceerd; the right revoked, the lease
        // left to expire.
        ra.right().revoke();
    }
    let mut fb = Fs::default();
    fb.clock.set(40_000);
    let mut rb = Replica::prepare(
        &mut fb,
        bucket,
        writer(lease, "b", 40_000),
        config(),
        at(40_000),
        |b, name| verify(heap, b, name),
    )
    .unwrap();
    assert_eq!(rb.status().reason, Reason::Restored);
    sql(&rb, &mut fb, heap, c"INSERT INTO item(value) VALUES('b3')");
    fb.clock.set(41_000);
    assert!(
        support::sync(&mut rb, &mut fb, bucket, at(41_000))
            .unwrap()
            .published
    );
    assert_eq!(rb.try_marker().unwrap().sequence, 3);
    // B stops; its lease (claimed at 40 s) expires at 70 s.
    rb.right().revoke();
    fa.cold()
}
/// What a node without local files restores from the store.
fn restored(heap: &mut [u64], bucket: &mut Bucket) -> String {
    let mut fs = Fs::default();
    fs.clock.set(500_000);
    let r = Replica::prepare(
        &mut fs,
        bucket,
        support::writer(),
        config(),
        at(500_000),
        |b, name| verify(heap, b, name),
    )
    .unwrap();
    assert_eq!(r.status().reason, Reason::Restored);
    drop(r);
    items(heap, &mut fs.cold(), &Name::new("db").unwrap())
}
#[test]
fn the_store_wins_over_an_old_volume_and_our_own_volume_continues() {
    let mut heap = vec![0u64; 512 * 1024];
    let mut run = |f: &mut dyn FnMut(&mut [u64])| {
        std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| f(&mut heap))).is_ok()
    };
    // Rule 5, clean: A is restored from the store and continues on B's sequence 3.
    let clean = run(&mut |heap| {
        let mut bucket = Bucket::default();
        let mut lease = MemBackend::new();
        let mut fa = a_then_b(heap, &mut bucket, &mut lease, false);
        let before = tip(&mut bucket);
        assert_eq!(before.1, 3);
        let objects = bucket.data.clone();
        fa.clock.set(80_000);
        let ra = Replica::prepare(
            &mut fa,
            &mut bucket,
            writer(&mut lease, "a", 80_000),
            config(),
            at(80_000),
            |b, name| verify(heap, b, name),
        )
        .unwrap();
        assert_eq!(ra.status().reason, Reason::Restored);
        assert_eq!(ra.status().dropped, Some(0), "nothing unpublished");
        assert_eq!(ra.try_marker().unwrap().generation, before.0);
        assert_eq!(ra.try_marker().unwrap().sequence, 3);
        assert_eq!(
            items(heap, &mut fa.cold(), &Name::new("db").unwrap()),
            "a1,a2,b3"
        );
        assert_eq!(bucket.data, objects, "the open writes nothing to the store");
        assert_eq!(tip(&mut bucket), before, "B's sequence 3 stays current");
    });
    // Rule 5, own unpublished work: v3 did not open (`ForeignAhead`). v4: the
    // store wins, a3 is dropped and counted; B's commit stays, and A goes on
    // from B's state.
    let dirty = run(&mut |heap| {
        let mut bucket = Bucket::default();
        let mut lease = MemBackend::new();
        let mut fa = a_then_b(heap, &mut bucket, &mut lease, true);
        let before = tip(&mut bucket);
        let objects = bucket.data.clone();
        assert_eq!(
            items(heap, &mut fa.cold(), &Name::new("db").unwrap()),
            "a1,a2,a3"
        );
        fa.clock.set(80_000);
        let mut ra = Replica::prepare(
            &mut fa,
            &mut bucket,
            writer(&mut lease, "a", 80_000),
            config(),
            at(80_000),
            |b, name| verify(heap, b, name),
        )
        .unwrap();
        assert_eq!(ra.status().reason, Reason::Restored);
        assert!(
            ra.status().dropped.is_some_and(|n| n > 0),
            "the dropped pages are counted: {:?}",
            ra.status().dropped
        );
        assert_eq!(bucket.data, objects, "the open writes nothing to the store");
        assert_eq!(tip(&mut bucket), before, "B's sequence 3 stays current");
        assert_eq!(
            items(heap, &mut fa.cold(), &Name::new("db").unwrap()),
            "a1,a2,b3"
        );
        // A goes on from there: sequence 4 on top of B's 3, same generation.
        sql(&ra, &mut fa, heap, c"INSERT INTO item(value) VALUES('a4')");
        fa.clock.set(81_000);
        assert!(
            support::sync(&mut ra, &mut fa, &mut bucket, at(81_000))
                .unwrap()
                .published
        );
        assert_eq!(tip(&mut bucket), (before.0, 4));
        assert_eq!(restored(heap, &mut bucket), "a1,a2,b3,a4");
    });
    // Rule 2, our own volume after a clean stop: continue, same generation.
    let reopen = run(&mut |heap| {
        let mut bucket = Bucket::default();
        let mut lease = MemBackend::new();
        let (ra, fa) = a_publishes(heap, &mut bucket, &mut lease);
        ra.right().revoke();
        let before = tip(&mut bucket);
        let mut fa = fa.cold();
        fa.clock.set(50_000);
        let mut ra = Replica::prepare(
            &mut fa,
            &mut bucket,
            writer(&mut lease, "a", 50_000),
            config(),
            at(50_000),
            |_, _| panic!("our own volume"),
        )
        .unwrap();
        assert_eq!(ra.status().reason, Reason::Continued);
        assert_eq!(ra.status().dropped, None);
        assert_eq!(tip(&mut bucket), before);
        sql(&ra, &mut fa, heap, c"INSERT INTO item(value) VALUES('a3')");
        fa.clock.set(51_000);
        assert!(
            support::sync(&mut ra, &mut fa, &mut bucket, at(51_000))
                .unwrap()
                .published
        );
        assert_eq!(tip(&mut bucket), (before.0, 3));
        assert_eq!(ra.try_marker().unwrap().lease, ra.right().token());
    });
    // Rule 3, a crash in the middle of a publication: the manifest of a3
    // landed, the reply did not. The marker stays uncertain with our token;
    // after the restart (a new lease) that manifest is still ours. v3 took a
    // new snapshot here; v4 acknowledges it and continues.
    let crash = run(&mut |heap| {
        let mut bucket = Bucket::default();
        let mut lease = MemBackend::new();
        let (mut ra, mut fa) = a_publishes(heap, &mut bucket, &mut lease);
        sql(&ra, &mut fa, heap, c"INSERT INTO item(value) VALUES('a3')");
        bucket.fail_put_match = Some("/L0/".into());
        fa.clock.set(3_000);
        // The check GET after the PUT fails too: the outcome stays unknown.
        bucket.get_error = Some(StoreError::Transport);
        assert_eq!(
            support::sync(&mut ra, &mut fa, &mut bucket, at(3_000)).err(),
            Some(Error::Object(StoreError::Transport))
        );
        bucket.get_error = None;
        bucket.fail_put_match = None;
        drop(ra);
        let mut fa = fa.cold();
        let marker = LocalMarker::load(&mut fa, Name::new("db").unwrap()).unwrap();
        assert_eq!(
            (marker.value.uncertain, marker.value.uncertain_lease),
            (3, 1)
        );
        let before = tip(&mut bucket);
        assert_eq!(before.1, 3, "the manifest landed");
        let objects = bucket.data.clone();
        fa.clock.set(70_000);
        let mut ra = Replica::prepare(
            &mut fa,
            &mut bucket,
            writer(&mut lease, "a", 70_000),
            config(),
            at(70_000),
            |_, _| panic!("our own work is not restored"),
        )
        .unwrap();
        assert_eq!(ra.status().reason, Reason::Continued);
        assert_eq!(ra.status().dropped, None);
        assert_eq!(
            (
                ra.try_marker().unwrap().sequence,
                ra.try_marker().unwrap().uncertain
            ),
            (3, 0)
        );
        assert!(!ra.has_outstanding(), "nothing is sent again under 3");
        assert_eq!(bucket.data, objects, "the open writes nothing to the store");
        sql(&ra, &mut fa, heap, c"INSERT INTO item(value) VALUES('a4')");
        fa.clock.set(71_000);
        assert!(
            support::sync(&mut ra, &mut fa, &mut bucket, at(71_000))
                .unwrap()
                .published
        );
        assert_eq!(
            tip(&mut bucket),
            (before.0, 4),
            "the same generation goes on"
        );
        assert_eq!(
            items(heap, &mut fa.cold(), &Name::new("db").unwrap()),
            "a1,a2,a3,a4"
        );
        assert_eq!(restored(heap, &mut bucket), "a1,a2,a3,a4");
    });
    assert!(
        clean && dirty && reopen && crash,
        "rule 5 clean: {clean}, rule 5 own work: {dirty}, rule 2: {reopen}, rule 3: {crash}"
    );
}
