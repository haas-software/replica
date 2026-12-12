//! REVIEW v3.2.9, finding 5 (availability): an empty local file (0 bytes,
//! only created by SQLite, never written) blocks the open once another
//! writer has published that database.
//!
//! A opens a year file that does not exist yet: Prepare bootstraps a marker
//! (a new generation, not complete) and SQLite creates the file empty; the
//! owner publishes nothing ("a snapshot of nothing"). The tenant then runs
//! on B, which writes that year and publishes it. Back on A's volume,
//! Prepare finds a marker of an older generation that is not `complete &&
//! clean` and answers `Error::Unproven`, although the local file holds
//! nothing at all.
//!
//! Expected: restored from the store. Actual: `Unproven`, every time.
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]
mod support;
use replica_core::{
    local::Name,
    owner::{Config, Replica},
    prepare::Reason,
    time::Time,
};
use replica_sqlite::{Engine, OpenFlags, Storage, Value};
use std::ffi::CStr;
use support::{Bucket, Fs};
const NS: &str = "replica/test";
fn at(ms: i64) -> Time {
    let ms = 1_790_765_296_000 + ms;
    Time::unix(ms / 1000, (ms % 1000) as u32 * 1_000_000).unwrap()
}
fn config() -> Config {
    let mut config = Config::new(NS, &"1".repeat(64), Name::new("db").unwrap(), 65536).unwrap();
    config.interval = 1;
    config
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
#[test]
fn an_empty_local_file_is_restored_when_another_writer_published_the_database() {
    let mut heap = vec![0u64; 512 * 1024];
    let heap = &mut heap[..];
    let mut bucket = Bucket::default();
    // A: the file is created empty and never written.
    let mut fa = Fs::default();
    let mut ra = Replica::prepare(
        &mut fa,
        &mut bucket,
        support::writer(),
        config(),
        at(0),
        |_, _| panic!("empty bootstrap"),
    )
    .unwrap();
    let id = fa.open(c"db", OpenFlags(6)).unwrap();
    fa.sync(id, 3).unwrap();
    fa.close(id).unwrap();
    fa.clock.set(1_000);
    let synced = support::sync(&mut ra, &mut fa, &mut bucket, at(1_000)).unwrap();
    assert!(!synced.published, "nothing to publish");
    assert!(!ra.has_changes());
    assert!(bucket.data.is_empty());
    drop(ra);
    // B: creates the database for real and publishes it.
    let mut fb = Fs::default();
    fb.clock.set(40_000);
    let mut rb = Replica::prepare(
        &mut fb,
        &mut bucket,
        support::writer(),
        config(),
        at(40_000),
        |_, _| panic!("empty bootstrap"),
    )
    .unwrap();
    sql(
        &rb,
        &mut fb,
        heap,
        c"CREATE TABLE item(id INTEGER PRIMARY KEY, value TEXT); INSERT INTO item(value) VALUES('b1')",
    );
    fb.clock.set(41_000);
    assert!(
        support::sync(&mut rb, &mut fb, &mut bucket, at(41_000))
            .unwrap()
            .published
    );
    drop(rb);
    // Back on A's volume: the empty file and its bootstrap marker.
    let mut fa = fa.cold();
    assert_eq!(fa.data("db").map(<[u8]>::len), Some(0));
    fa.clock.set(80_000);
    let result = Replica::prepare(
        &mut fa,
        &mut bucket,
        support::writer(),
        config(),
        at(80_000),
        |b, name| verify(heap, b, name),
    );
    match result {
        Ok(r) => assert_eq!(r.status().reason, Reason::Restored),
        Err(e) => panic!("an empty local file keeps the database closed: {e:?}"),
    }
}
