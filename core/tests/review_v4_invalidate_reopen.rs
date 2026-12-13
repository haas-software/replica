//! Review of v4.0.0 (12-12-2026): after an archive-damage invalidate the store
//! wins over the local database although nobody else wrote.
//!
//! The local file is the primary copy. A weekly snapshot renewal keeps the
//! last confirmed publication in the marker (`previous`), so a life that does
//! not follow the volume's previous one still sees "the tip is our confirmed
//! manifest" and starts the snapshot again from the local database (rule 2).
//! `Replica::invalidate` (proven archive damage from the maintenance or from
//! `Intent::land`: `Corrupt`, `Gap`, `Legacy`) writes a marker without that
//! base: only `repair_from`. If this life ends before the new snapshot is
//! `current` (minutes to hours for a large database) and the next life is not
//! continuous (another node claimed the lease in between, even without ever
//! writing), `prepare::judge` finds no base and falls to rule 5: the store
//! wins. The local database, which was the reason for the repair, is replaced
//! by the generation this node itself declared damaged, and every local write
//! since the last publication is gone.
//!
//! In the server the outcome is worse than a rollback: `Shared::judge` writes
//! the restore intent and the slot fetch truncates the local file before it
//! reads the first part (`Restorer::restore_begin`); if the damaged generation
//! does not restore, the only good copy is gone and the tenant never opens.
//!
//! Asked: the tip of the store is still our last confirmed manifest, so the
//! local database is kept and the snapshot starts again from it (as after an
//! interrupted renewal).
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]
#![allow(dead_code, unused_imports)]
mod support;
use replica_core::{
    Error,
    local::Name,
    marker::LocalMarker,
    object::{self, Object, Store, StoreError},
    owner::{Config, Replica, Synced},
    prepare::Reason,
    replication,
    time::Time,
    writer::{Backend, MemBackend, Right, Role, claim, take_over},
};
use replica_sqlite::{Engine, FileId, OpenFlags, Storage, Value};
use std::{collections::BTreeMap, ffi::CStr, ffi::CString};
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
fn db() -> Name {
    Name::new("db").unwrap()
}
fn copy(lease: &mut MemBackend) -> MemBackend {
    let mut out = MemBackend::new();
    let (state, _) = lease.read().unwrap();
    out.write("", &state).unwrap();
    out
}
/// Claims the lease for `node` at `t` and takes the volume `fs` into use: the
/// right, and whether this life follows the previous life of the volume.
fn take(fs: &mut Fs, lease: &mut MemBackend, node: &str, t: i64) -> (Right, bool) {
    fs.clock.set(t);
    match claim(&mut Fs::default(), lease, node, TTL, at(t), mono(t)).unwrap() {
        Role::Writer(held) => {
            let follows = take_over(fs, &held).unwrap();
            // Each scenario has one file and compares it with the store right
            // after this: the volume is this lease's from here on.
            replica_core::writer::settled(fs, &held.right()).unwrap();
            (held.right(), follows)
        }
        Role::Reader { leader } => panic!("reader, leader {leader:?}"),
    }
}
fn try_insert<B: Storage>(r: &Replica, fs: &mut B, heap: &mut [u64], value: &str) -> bool {
    let sql = CString::new(format!(
        "CREATE TABLE IF NOT EXISTS item(id INTEGER PRIMARY KEY, value TEXT); \
         INSERT INTO item(value) VALUES('{value}')"
    ))
    .unwrap();
    let mut vfs = r.vfs(fs).unwrap();
    // SAFETY: one SQLite test in this binary; every engine closes before the next.
    let mut engine = unsafe { Engine::initialize(heap, &mut vfs) }.unwrap();
    let Ok(mut db) = engine.open(c"db") else {
        return false;
    };
    db.execute(&sql).is_ok()
}
fn insert<B: Storage>(r: &Replica, fs: &mut B, heap: &mut [u64], value: &str) {
    assert!(try_insert(r, fs, heap, value), "insert {value}");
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
/// The rows of `db` as a node finds them after a power cut on `fs`, as plain
/// SQLite reads them (a hot journal is rolled back), integrity checked.
fn rows(heap: &mut [u64], fs: &Fs) -> String {
    let mut cold = fs.cold();
    verify(heap, &mut cold, &db()).unwrap();
    // SAFETY: one SQLite test in this binary; no other engine lives now.
    let mut engine = unsafe { Engine::initialize(heap, &mut cold) }.unwrap();
    let mut conn = engine.open(c"db").unwrap();
    let mut q = conn
        .prepare(c"SELECT group_concat(value, ',') FROM (SELECT value FROM item ORDER BY id)")
        .unwrap();
    assert!(q.step().unwrap());
    match q.column(0).unwrap() {
        Value::Text(s) => s.to_string(),
        v => panic!("{v:?}"),
    }
}
/// The rows a node without local files restores from the store.
fn restored<S: Store>(heap: &mut [u64], store: &mut S) -> String {
    let mut fs = Fs::default();
    fs.clock.set(900_000);
    let r = Replica::prepare(
        &mut fs,
        store,
        support::writer(),
        config(),
        at(900_000),
        |b, name| verify(heap, b, name),
    )
    .unwrap();
    assert_eq!(r.status().reason, Reason::Restored);
    drop(r);
    rows(heap, &fs)
}
/// The generation in `current` and the highest sequence in it.
fn tip<S: Store>(store: &mut S) -> (String, u64) {
    let current = String::from_utf8(store.get(&format!("{NS}/current"), 255).unwrap()).unwrap();
    let prefix = replication::generation_prefix(NS, &current).unwrap();
    let layout = object::layout(store, &prefix).unwrap();
    let last = layout.plan(None).unwrap().last().unwrap().sequence;
    (current, last)
}
fn sync_at<S: Store>(
    r: &mut Replica,
    fs: &mut Fs,
    store: &mut S,
    t: i64,
) -> replica_core::Result<Synced> {
    fs.clock.set(t);
    support::sync(r, fs, store, at(t))
}
fn marker(fs: &Fs) -> LocalMarker {
    LocalMarker::load(&mut fs.cold(), db()).unwrap()
}
/// Every file of the volume, open or not, and what is durable of it.
fn files(fs: &Fs) -> (BTreeMap<String, Vec<u8>>, BTreeMap<String, Vec<u8>>) {
    let live = fs
        .files
        .iter()
        .filter(|e| !e.name.is_empty())
        .map(|e| (e.name.clone(), e.data.clone()))
        .collect();
    (live, fs.stable.clone())
}
/// Rule 1 on an empty volume and an empty store, then a1 (sequence 1) and a2
/// (sequence 2) published under token 1.
fn start<S: Store>(heap: &mut [u64], store: &mut S, lease: &mut MemBackend) -> (Replica, Fs) {
    let mut fa = Fs::default();
    let (right, follows) = take(&mut fa, lease, "a", 0);
    assert!(!follows, "an empty volume follows nothing");
    assert_eq!(right.token(), 1);
    let mut ra = Replica::prepare(&mut fa, store, right, config(), at(0), |_, _| {
        panic!("rule 1: nothing anywhere, nothing to restore")
    })
    .unwrap();
    assert_eq!(ra.status().reason, Reason::Bootstrap);
    for (t, value) in [(1_000, "a1"), (2_000, "a2")] {
        insert(&ra, &mut fa, heap, value);
        assert!(sync_at(&mut ra, &mut fa, store, t).unwrap().published);
    }
    assert_eq!(
        (
            ra.try_marker().unwrap().sequence,
            ra.try_marker().unwrap().lease
        ),
        (2, 1)
    );
    (ra, fa)
}
#[test]
fn review_an_invalidate_keeps_the_local_database_when_nobody_else_wrote() {
    let mut heap = vec![0u64; 512 * 1024];
    let heap = &mut heap[..];
    let mut bucket = Bucket::default();
    let mut lease = MemBackend::new();
    let (mut ra, mut fa) = start(heap, &mut bucket, &mut lease);
    // The maintenance proved damage in the archive: the owner plans a new
    // snapshot from the local database (`Group::landed` does exactly this).
    // (A day later the next round is due: the generations.)
    let job = ra
        .maintenance_begin(&mut fa, at(86_500_000))
        .unwrap()
        .unwrap();
    assert_eq!(
        ra.maintenance_finish(&mut fa, job, Err(Error::Corrupt))
            .err(),
        Some(Error::Corrupt)
    );
    assert_eq!(ra.status().reason, Reason::Repair);
    // A write the user got an answer for, while the new snapshot is not there yet.
    insert(&ra, &mut fa, heap, "a3");
    // The process dies before the snapshot is `current`.
    drop(ra);
    let mut fa = fa.cold();
    // Another node claims the lease and never writes to this file.
    let (_, follows) = take(&mut Fs::default(), &mut lease, "b", 40_000);
    assert!(!follows);
    let (right, follows) = take(&mut fa, &mut lease, "a", 80_000);
    assert!(!follows, "b held the lease in between");
    let before = tip(&mut bucket);
    assert_eq!(before.1, 2, "the tip is still our own sequence 2");
    let ra = Replica::prepare(
        &mut fa,
        &mut bucket,
        right,
        config(),
        at(80_000),
        |b, name| verify(heap, b, name),
    )
    .unwrap();
    let status = ra.status();
    drop(ra);
    assert_eq!(
        rows(heap, &fa),
        "a1,a2,a3",
        "the store won over the local database although nobody else wrote: reason {:?}",
        status.reason
    );
}
