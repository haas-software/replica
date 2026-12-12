//! REVIEW v3.2.9, finding 3 (availability): a crash between a restore's
//! copy and its marker leaves a database that never opens again.
//!
//! `prepare::restored` runs `restore::Verified::publish` (intent, copy,
//! intent removed) and only then saves the marker. A crash (or a failed
//! write) between the two leaves the restored database without `.replica`
//! and without `.replica-restoring`. The next Prepare sees "local data
//! without a marker while the store has a current generation" and answers
//! `Error::Unproven`, every time, until someone deletes the file by hand.
//!
//! Expected: the second Prepare restores (or continues). Actual: `Unproven`.
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]
mod support;
use replica_core::{
    local::Name,
    owner::{Config, Replica},
    time::Time,
};
use replica_sqlite::{Engine, FileId, OpenFlags, Storage, Value};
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
/// Power fails the moment the marker would be written.
struct Dies<'a>(&'a mut Fs);
impl Storage for Dies<'_> {
    fn open(&mut self, name: &CStr, flags: OpenFlags) -> replica_sqlite::Result<FileId> {
        if name == c"db.replica" && flags.is_create() {
            return Err(replica_sqlite::Error::IO);
        }
        self.0.open(name, flags)
    }
    fn close(&mut self, file: FileId) -> replica_sqlite::Result {
        self.0.close(file)
    }
    fn read(&mut self, file: FileId, offset: u64, dst: &mut [u8]) -> replica_sqlite::Result<usize> {
        self.0.read(file, offset, dst)
    }
    fn write(&mut self, file: FileId, offset: u64, src: &[u8]) -> replica_sqlite::Result {
        self.0.write(file, offset, src)
    }
    fn truncate(&mut self, file: FileId, size: u64) -> replica_sqlite::Result {
        self.0.truncate(file, size)
    }
    fn sync(&mut self, file: FileId, flags: i32) -> replica_sqlite::Result {
        self.0.sync(file, flags)
    }
    fn size(&mut self, file: FileId) -> replica_sqlite::Result<u64> {
        self.0.size(file)
    }
    fn remove(&mut self, name: &CStr, dir: bool) -> replica_sqlite::Result {
        self.0.remove(name, dir)
    }
    fn rename(&mut self, from: &CStr, to: &CStr) -> replica_sqlite::Result {
        self.0.rename(from, to)
    }
    fn exists(&mut self, name: &CStr) -> replica_sqlite::Result<bool> {
        self.0.exists(name)
    }
    fn random(&mut self, dst: &mut [u8]) -> replica_sqlite::Result {
        self.0.random(dst)
    }
    fn unix_millis(&mut self) -> replica_sqlite::Result<i64> {
        self.0.unix_millis()
    }
    fn monotonic_millis(&mut self) -> replica_sqlite::Result<u64> {
        self.0.monotonic_millis()
    }
}
fn sql<B: Storage>(r: &Replica, fs: &mut B, heap: &mut [u64], sql: &CStr) {
    let mut vfs = r.vfs(fs).unwrap();
    // SAFETY: one SQLite test in this binary; every engine closes before the next.
    let mut engine = unsafe { Engine::initialize(heap, &mut vfs) }.unwrap();
    engine.open(c"db").unwrap().execute(sql).unwrap();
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
#[test]
fn a_crash_between_restore_and_marker_does_not_close_the_database_for_good() {
    let mut heap = vec![0u64; 512 * 1024];
    let heap = &mut heap[..];
    let mut bucket = Bucket::default();
    // A publishes a database.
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
    sql(
        &ra,
        &mut fa,
        heap,
        c"CREATE TABLE item(id INTEGER PRIMARY KEY, value TEXT); INSERT INTO item(value) VALUES('a1')",
    );
    fa.clock.set(1_000);
    assert!(
        support::sync(&mut ra, &mut fa, &mut bucket, at(1_000))
            .unwrap()
            .published
    );
    drop(ra);
    // B restores it; power fails after the copy, before the marker.
    let mut fb = Fs::default();
    fb.clock.set(40_000);
    let first = Replica::prepare(
        &mut Dies(&mut fb),
        &mut bucket,
        support::writer(),
        config(),
        at(40_000),
        |b, name| verify(heap, b, name),
    );
    assert!(first.is_err(), "the marker write failed");
    let mut fb = fb.cold();
    assert!(
        fb.exists(c"db").unwrap(),
        "the restored database is durable"
    );
    assert!(!fb.exists(c"db.replica").unwrap());
    // v4 fix: the marker is written before the intent goes, so a crash at the
    // marker leaves the intent and the file does not count as complete.
    assert!(fb.exists(c"db.replica-restoring").unwrap());
    // B starts again.
    fb.clock.set(80_000);
    let second = Replica::prepare(
        &mut fb,
        &mut bucket,
        support::writer(),
        config(),
        at(80_000),
        |b, name| verify(heap, b, name),
    );
    if let Err(e) = second {
        panic!("the database stays closed after the restart: {e:?}");
    }
}
