//! A snapshot is read over several quiet moments, and SQL writes in between.
//!
//! The owner reads at most `STEP_MS` of a snapshot per quiet moment
//! (`Replica::capture` gives `None` until the image is whole). Pages written
//! after they were read are read again in later parts of the same manifest
//! (the tracking knows which), and the last step reads what is left in one
//! quiet moment: the snapshot is exactly the database of that moment, also
//! when the database grew or shrank on the way.
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]
mod support;
use replica_core::{
    local::Name,
    owner::{Config, Replica, STEP_MS},
    prepare::Reason,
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
/// The rows of `fs` as plain SQLite reads them, integrity checked: count, sum
/// of the ids and the total length of the values.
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
        .prepare(c"SELECT count(*) || '/' || sum(id) || '/' || sum(length(value)) || '/' || group_concat(DISTINCT substr(value, 1, 1)) FROM item")
        .unwrap();
    assert!(q.step().unwrap());
    match q.column(0).unwrap() {
        Value::Text(s) => s.to_string(),
        v => panic!("{v:?}"),
    }
}
/// What an empty node restores from the store.
fn restored(heap: &mut [u64], bucket: &mut Bucket) -> String {
    let mut fs = Fs::default();
    fs.clock.set(900_000);
    let r = Replica::prepare(
        &mut fs,
        bucket,
        support::writer(),
        config(),
        at(900_000),
        |_, _| Ok(()),
    )
    .unwrap();
    assert_eq!(r.status().reason, Reason::Restored);
    drop(r);
    rows(heap, &fs)
}
/// One quiet moment of the slow node: `true` when a capture was published.
fn moment(r: &mut Replica, fs: &mut Fs, bucket: &mut Bucket, t: i64) -> bool {
    let now = at(t);
    assert!(r.is_due(now) || !r.has_changes());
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
/// One SQLite runtime per test binary: the scenarios share its heap.
#[test]
fn a_snapshot_is_read_over_quiet_moments() {
    let mut heap = vec![0u64; 512 * 1024];
    over_many_quiet_moments_it_is_the_database_of_its_last_moment(&mut heap);
    it_ends_under_steady_writes(&mut heap);
}
fn over_many_quiet_moments_it_is_the_database_of_its_last_moment(heap: &mut [u64]) {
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
        heap,
        "CREATE TABLE item(id INTEGER PRIMARY KEY, value TEXT); \
         WITH RECURSIVE k(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM k WHERE i < 500) \
         INSERT INTO item SELECT i, printf('a%0999d', i) FROM k",
    );
    let pages = fs.data("db").unwrap().len() / 4096;
    assert!(pages > 100, "{pages} pages");
    // The first quiet moments read a segment each; nothing is published yet,
    // and the next moment is due at once (no interval while a snapshot reads).
    let mut t = 1_000;
    let mut moments = 0;
    assert!(!moment(&mut r, &mut fs, &mut bucket, t));
    assert!(r.is_due(at(t)) && r.has_changes());
    assert!(!bucket.data.keys().any(|k| k.ends_with("/current")));
    // SQL writes between the moments: rows in pages already read change, rows
    // in pages not read yet change, the database grows, rows go and the file
    // shrinks.
    let writes = [
        "UPDATE item SET value = 'b' || substr(value, 2) WHERE id <= 3",
        "UPDATE item SET value = 'c' || substr(value, 2) WHERE id > 497",
        "WITH RECURSIVE k(i) AS (SELECT 501 UNION ALL SELECT i + 1 FROM k WHERE i < 560) \
         INSERT INTO item SELECT i, printf('d%0999d', i) FROM k",
        "DELETE FROM item WHERE id BETWEEN 200 AND 460",
        // The database shrinks under the snapshot (every page moves).
        "VACUUM",
        "UPDATE item SET value = 'e' || substr(value, 2) WHERE id = 100",
    ];
    let mut published = false;
    for write in writes {
        sql(&r, &mut fs, heap, write);
        t += 10;
        moments += 1;
        published = moment(&mut r, &mut fs, &mut bucket, t);
        assert!(!published, "published after {moments} moments");
    }
    // No more writes: the snapshot reads on, catches up and is published.
    while !published {
        t += 10;
        moments += 1;
        assert!(moments < 100, "the snapshot never completes");
        published = moment(&mut r, &mut fs, &mut bucket, t);
    }
    assert!(moments > 6, "one segment per moment: {moments} moments");
    let local = rows(heap, &fs);
    assert_eq!(restored(heap, &mut bucket), local);
    assert!(local.starts_with("299/"), "{local}");
    // Nothing is left to publish, and the next write is an increment that
    // restores as well: the tracking knows what the snapshot took.
    assert!(!r.has_changes());
    assert_eq!(r.try_marker().unwrap().sequence, 1);
    sql(&r, &mut fs, heap, "DELETE FROM item WHERE id > 550");
    t += 2_000;
    assert!(moment(&mut r, &mut fs, &mut bucket, t));
    assert_eq!(r.try_marker().unwrap().sequence, 2);
    assert_eq!(restored(heap, &mut bucket), rows(heap, &fs));
    // The maintenance compacts the increments on top of that snapshot (its
    // parts overlap: later parts carry the pages read again), and every
    // restore is still the local database.
    let mut compacted = 0;
    for n in 0..24 {
        sql(
            &r,
            &mut fs,
            heap,
            &format!("INSERT INTO item VALUES ({}, 'm{n}')", 10_000 + n),
        );
        t += 5 * 60_000;
        fs.clock.set(t);
        let synced = support::sync(&mut r, &mut fs, &mut bucket, at(t)).unwrap();
        assert!(synced.published);
        compacted += synced.maintenance.merged;
    }
    assert!(compacted > 0, "the maintenance compacted nothing");
    assert_eq!(restored(heap, &mut bucket), rows(heap, &fs));
}
/// A write in every quiet moment of the catch-up: the snapshot still ends,
/// because one moment reads more than one moment's writes.
fn it_ends_under_steady_writes(heap: &mut [u64]) {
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
    sql(
        &r,
        &mut fs,
        heap,
        "CREATE TABLE item(id INTEGER PRIMARY KEY, value TEXT); \
         WITH RECURSIVE k(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM k WHERE i < 300) \
         INSERT INTO item SELECT i, printf('a%0999d', i) FROM k",
    );
    let mut t = 1_000;
    let mut published = false;
    let mut n = 0;
    while !published {
        n += 1;
        assert!(n < 100, "the snapshot never completes");
        sql(
            &r,
            &mut fs,
            heap,
            &format!("UPDATE item SET value = 'w' || substr(value, 2) WHERE id = {n}"),
        );
        t += 10;
        published = moment(&mut r, &mut fs, &mut bucket, t);
    }
    assert_eq!(restored(heap, &mut bucket), rows(heap, &fs));
}
