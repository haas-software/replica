//! Review 2 of v4 (12 Dec 2026): a snapshot read in steps publishes a restore
//! point that no node can restore, when the database grows meanwhile and
//! SQLite leaves a page of the new tail unwritten.
//!
//! SQLite does not write every page it adds to the file. A page that is
//! allocated and freed again in the same transaction ends as a freelist leaf,
//! and the pager skips it at commit (`sqlite3PagerDontWrite`); the file is
//! extended past it, so the page reads as zeros and no VFS write ever named
//! it. The tracking therefore never marks it dirty.
//!
//! - A snapshot read in one quiet moment takes `1..=count` of that moment:
//!   the hole is inside the range, it is shipped (as zeros).
//! - An increment sees the growth without the page (`coverage::growth_gap`)
//!   and starts a new snapshot.
//! - A snapshot read in steps fixes `count` at its first step. Pages beyond
//!   it come only from `Tracking::rewritten`, which does not know the hole.
//!   Nothing checks the image at `Plan::finish`. The manifest and `current`
//!   are published; `restore::Restore::finish` then refuses the generation
//!   (`Pages::shortfall`, `Error::Gap`).
//!
//! Guarantee 2 is gone for this file from that moment: `current` names a
//! generation that does not restore, and the later increments of the same
//! generation do not repair it (they only check their own growth). It lasts
//! until the next generation (a week).
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]
mod support;
use replica_core::{
    local::Name,
    owner::{Config, Replica, STEP_MS},
    time::Time,
};
use replica_sqlite::{Engine, FileId, OpenFlags, Storage, Value};
use std::ffi::{CStr, CString};
use support::{Bucket, Fs};
const NS: &str = "replica/test";
fn at(ms: i64) -> Time {
    let ms = 1_790_765_296_000 + ms;
    Time::unix(ms / 1000, (ms % 1000) as u32 * 1_000_000).unwrap()
}
fn config() -> Config {
    let mut config = Config::new(NS, &"1".repeat(64), Name::new("db").unwrap(), 65536).unwrap();
    config.interval = 1;
    // The smallest segment: 16 pages of 4 KiB, so a small database has many.
    config.segment_bytes = 65536;
    config
}
/// A node on which every look at the monotonic clock is a whole step later:
/// the owner reads one segment per quiet moment.
struct Slow<'a>(&'a mut Fs);
impl Storage for Slow<'_> {
    fn open(&mut self, name: &CStr, flags: OpenFlags) -> replica_sqlite::Result<FileId> {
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
        let now = self.0.clock.get() + i64::try_from(STEP_MS).unwrap();
        self.0.clock.set(now);
        self.0.monotonic_millis()
    }
}
fn sql(r: &Replica, fs: &mut Fs, heap: &mut [u64], sql: &str) {
    let sql = CString::new(sql).unwrap();
    let mut vfs = r.vfs(fs).unwrap();
    // SAFETY: one SQLite test in this binary; every engine closes before the next.
    let mut engine = unsafe { Engine::initialize(heap, &mut vfs) }.unwrap();
    let mut db = engine.open(c"db").unwrap();
    db.execute(&sql).unwrap();
}
fn rows(heap: &mut [u64], fs: &Fs) -> String {
    let mut cold = fs.cold();
    // SAFETY: one SQLite test in this binary; no other engine lives now.
    let mut engine = unsafe { Engine::initialize(heap, &mut cold) }.unwrap();
    let mut db = engine.open(c"db").unwrap();
    let mut q = db.prepare(c"PRAGMA integrity_check").unwrap();
    assert!(q.step().unwrap());
    assert_eq!(q.column(0).unwrap(), Value::Text("ok"));
    drop(q);
    let mut q = db
        .prepare(c"SELECT (SELECT count(*) FROM item) || '/' || (SELECT count(*) || ':' || sum(length(body)) FROM big)")
        .unwrap();
    assert!(q.step().unwrap());
    match q.column(0).unwrap() {
        Value::Text(s) => s.to_string(),
        v => panic!("{v:?}"),
    }
}
/// One quiet moment of the slow node: `true` when a capture was published.
fn moment(r: &mut Replica, fs: &mut Fs, bucket: &mut Bucket, t: i64) -> bool {
    let now = at(t);
    let mut slow = Slow(fs);
    match r.capture(&mut slow, now).unwrap() {
        Some(publication) => {
            let sent = publication.send(&mut slow, bucket);
            r.acknowledge(&mut slow, publication, sent, now)
                .unwrap()
                .published
        }
        None => false,
    }
}
/// The transaction of the scenario: two rows with an overflow chain at the
/// end of the file, the first deleted again before the commit. Its overflow
/// pages become freelist leaves that SQLite never writes; the second row's
/// pages lie beyond them, so the file grows past the holes.
const GROW_WITH_A_HOLE: &str = "BEGIN; \
     INSERT INTO big VALUES (1, randomblob(60000)); \
     INSERT INTO big VALUES (2, randomblob(60000)); \
     DELETE FROM big WHERE id = 1; \
     COMMIT";
#[test]
fn a_stepped_snapshot_restores_after_growth_with_an_unwritten_page() {
    let mut heap = vec![0u64; 512 * 1024];
    let mut bucket = Bucket::default();
    let mut fs = Fs::default();
    let mut r = Replica::prepare(
        &mut fs,
        &mut bucket,
        support::writer(),
        config(),
        at(0),
        |_, _| panic!("nothing to restore"),
    )
    .unwrap();
    // About 130 pages: nine segments of 16 pages.
    sql(
        &r,
        &mut fs,
        &mut heap,
        "CREATE TABLE item(id INTEGER PRIMARY KEY, value TEXT); \
         CREATE TABLE big(id INTEGER PRIMARY KEY, body BLOB); \
         WITH RECURSIVE k(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM k WHERE i < 500) \
         INSERT INTO item SELECT i, printf('a%0999d', i) FROM k",
    );
    let before = fs.data("db").unwrap().len() / 4096;
    // The snapshot begins: one segment per quiet moment.
    let mut t = 1_000;
    assert!(!moment(&mut r, &mut fs, &mut bucket, t));
    assert!(r.is_reading());
    // Between two quiet moments the database grows, with a hole.
    sql(&r, &mut fs, &mut heap, GROW_WITH_A_HOLE);
    let after = fs.data("db").unwrap().len() / 4096;
    assert!(after > before + 20, "{before} -> {after} pages");
    // The premise: SQLite left pages of the new tail unwritten (all zeros).
    let file = fs.data("db").unwrap();
    let holes = (before..after)
        .filter(|p| file[p * 4096..(p + 1) * 4096].iter().all(|b| *b == 0))
        .count();
    assert!(holes > 0, "SQLite wrote every page of the new tail");
    // The snapshot reads on and is published.
    let mut published = false;
    let mut moments = 0;
    while !published {
        t += 10;
        moments += 1;
        assert!(moments < 100, "the snapshot never completes");
        published = moment(&mut r, &mut fs, &mut bucket, t);
    }
    assert!(bucket.data.keys().any(|k| k.ends_with("/current")));
    let local = rows(&mut heap, &fs);
    // Guarantee 2: an empty node opens what `current` names.
    let mut empty = Fs::default();
    empty.clock.set(900_000);
    let opened = Replica::prepare(
        &mut empty,
        &mut bucket,
        support::writer(),
        config(),
        at(900_000),
        |_, _| Ok(()),
    );
    assert_eq!(
        opened.as_ref().map(|_| ()).map_err(|e| *e),
        Ok(()),
        "the published snapshot does not restore ({holes} unwritten pages in the grown tail)"
    );
    drop(opened);
    assert_eq!(rows(&mut heap, &empty), local);
}
