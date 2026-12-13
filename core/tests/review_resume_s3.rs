//! REVIEW v3.2.9, finding 4 (availability/cost): an interrupted snapshot
//! upload was never resumed against real S3 (`replica-s3` lists keys without
//! sizes, the resume compared sizes), and never within one life.
//!
//! v4 (Derek, 12 Dec 2026) deletes snapshot-upload resume instead of fixing
//! it: "keep the previous complete restore point and start a new attempt
//! from the local database". This test is rewritten to that rule:
//!
//! (a) After a restart the interrupted attempt is abandoned: no listing, a
//!     new attempt sends every part. Until it lands, another node restores
//!     the previous complete point; afterwards the new one.
//! (b) Within one life the pump sends the same publication again; the parts
//!     the store already confirmed in this life are not sent twice (counted
//!     in memory, no listing).
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]
mod support;
use replica_core::{
    local::Name,
    object::{Object, Store, StoreError},
    owner::{Config, Replica},
    prepare::Reason,
    time::Time,
};
use replica_sqlite::{Engine, Value};
use support::{Bucket, Fs};
fn at(n: i64) -> Time {
    Time::unix(1_790_765_296 + n, 0).unwrap()
}
fn config() -> Config {
    let mut config = Config::new(
        "replica/test",
        &"1".repeat(64),
        Name::new("db").unwrap(),
        65536,
    )
    .unwrap();
    config.segment_bytes = 65536;
    // A generation lasts 100 s: the second snapshot of this test is a renewal.
    config.generation = 100;
    config
}
/// The bucket as `replica-s3` shows it: a listing has keys, no sizes.
#[derive(Default)]
struct LikeS3 {
    inner: Bucket,
    /// Segment PUTs that reached the store.
    sent: usize,
}
impl Store for LikeS3 {
    fn put(&mut self, key: &str, bytes: &[u8]) -> Result<(), StoreError> {
        let out = self.inner.put(key, bytes);
        if out.is_ok() && key.ends_with(".seg") {
            self.sent += 1;
        }
        out
    }
    fn put_new(&mut self, key: &str, bytes: &[u8]) -> Result<(), StoreError> {
        self.inner.put_new(key, bytes)
    }
    fn get(&mut self, key: &str, limit: usize) -> Result<Vec<u8>, StoreError> {
        self.inner.get(key, limit)
    }
    fn delete(&mut self, key: &str) -> Result<(), StoreError> {
        self.inner.delete(key)
    }
    fn list(&mut self, prefix: &str, limit: usize) -> Result<Vec<Object>, StoreError> {
        let mut out = self.inner.list(prefix, limit)?;
        for o in &mut out {
            o.size = None;
        }
        Ok(out)
    }
    fn list_batch(
        &mut self,
        prefix: &str,
        limit: usize,
    ) -> core::result::Result<replica_core::object::Batch, replica_core::object::StoreError> {
        replica_core::object::whole_batch(self, prefix, limit)
    }
    fn directories_after(
        &mut self,
        prefix: &str,
        after: &str,
        limit: usize,
    ) -> core::result::Result<(Vec<String>, bool), replica_core::object::StoreError> {
        replica_core::object::whole_directories_after(self, prefix, after, limit)
    }
    fn requests(&self) -> Option<u64> {
        None
    }
}
fn sql(r: &Replica, fs: &mut Fs, heap: &mut [u64], sql: &std::ffi::CStr) {
    let mut vfs = r.vfs(fs).unwrap();
    // SAFETY: one SQLite test in this binary; every engine closes before the next.
    let mut engine = unsafe { Engine::initialize(heap, &mut vfs) }.unwrap();
    engine.open(c"db").unwrap().execute(sql).unwrap();
}
/// What another node (no local files) restores from the bucket now: the rows.
fn restored(bucket: &mut LikeS3, heap: &mut [u64], t: i64) -> i64 {
    let mut fs = Fs::default();
    fs.clock.set(t * 1000);
    let r = Replica::prepare(
        &mut fs,
        bucket,
        support::writer(),
        config(),
        at(t),
        |_, _| Ok(()),
    )
    .unwrap();
    assert_eq!(r.status().reason, Reason::Restored);
    drop(r);
    // SAFETY: one SQLite test in this binary; no other engine lives now.
    let mut engine = unsafe { Engine::initialize(heap, &mut fs) }.unwrap();
    let mut db = engine.open(c"db").unwrap();
    let mut q = db.prepare(c"SELECT count(*) FROM item").unwrap();
    assert!(q.step().unwrap());
    match q.column(0).unwrap() {
        Value::Integer(n) => n,
        other => panic!("{other:?}"),
    }
}
/// A published database (the previous complete restore point, 10 rows), then
/// many more rows and a renewal snapshot whose upload breaks at its tenth part.
fn interrupted(heap: &mut [u64]) -> (Replica, Fs, LikeS3, usize) {
    let mut fs = Fs::default();
    let mut bucket = LikeS3::default();
    let mut r = Replica::prepare(
        &mut fs,
        &mut bucket,
        support::writer(),
        config(),
        at(0),
        |_, _| panic!("empty bootstrap needs no restore"),
    )
    .unwrap();
    sql(
        &r,
        &mut fs,
        heap,
        c"CREATE TABLE item(id INTEGER PRIMARY KEY, value TEXT);
          WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i+1 FROM n WHERE i<10)
          INSERT INTO item(value) SELECT printf('%0500d', i) FROM n",
    );
    fs.clock.set(1_000);
    assert!(
        support::sync(&mut r, &mut fs, &mut bucket, at(1))
            .unwrap()
            .published
    );
    sql(
        &r,
        &mut fs,
        heap,
        c"WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i+1 FROM n WHERE i<4000)
          INSERT INTO item(value) SELECT printf('%0500d', i) FROM n",
    );
    // The generation is old now: this capture is a whole new snapshot.
    bucket.sent = 0;
    bucket.inner.fail_put_match = Some("000010.seg".into());
    bucket.inner.fail_before_put = true;
    fs.clock.set(200_000);
    let publication = r.capture(&mut fs, at(200)).unwrap().unwrap();
    let total = publication.pages().div_ceil(16) as usize;
    assert!(total > 12, "enough segments to interrupt: {total}");
    let sent = publication.send(&mut fs, &mut bucket);
    assert_eq!(
        sent,
        Err(replica_core::Error::Object(StoreError::Transport))
    );
    assert!(r.acknowledge(&mut fs, publication, sent, at(201)).is_err());
    assert_eq!(bucket.sent, 9);
    bucket.inner.fail_put_match = None;
    bucket.inner.fail_before_put = false;
    bucket.sent = 0;
    (r, fs, bucket, total)
}
#[test]
fn an_interrupted_snapshot_starts_fresh_and_the_previous_point_stays_restorable() {
    let mut heap = vec![0u64; 512 * 1024];
    let heap = &mut heap[..];
    // (a) After a restart: a new attempt from the local database.
    {
        let (mut r, fs, mut bucket, total) = interrupted(heap);
        r.close();
        drop(r);
        assert_eq!(
            restored(&mut bucket, heap, 210),
            10,
            "the previous complete restore point, while the snapshot is broken"
        );
        let mut fs = fs.cold();
        fs.clock.set(230_000);
        let mut r = Replica::prepare(
            &mut fs,
            &mut bucket,
            support::writer(),
            config(),
            at(230),
            |_, _| panic!("the local database is whole: no restore"),
        )
        .unwrap();
        assert!(!r.has_outstanding(), "a snapshot is not resumed");
        assert_eq!(
            restored(&mut bucket, heap, 231),
            10,
            "still the previous point after the restart"
        );
        fs.clock.set(240_000);
        bucket.sent = 0;
        assert!(
            support::sync(&mut r, &mut fs, &mut bucket, at(240))
                .unwrap()
                .published
        );
        assert_eq!(bucket.sent, total, "a fresh attempt sends every part");
        assert_eq!(restored(&mut bucket, heap, 250), 4010);
    }
    // (b) In the same life: the same publication again, only the missing parts.
    {
        let (mut r, mut fs, mut bucket, total) = interrupted(heap);
        assert!(r.has_outstanding());
        assert_eq!(restored(&mut bucket, heap, 210), 10);
        fs.clock.set(220_000);
        assert!(
            support::sync(&mut r, &mut fs, &mut bucket, at(220))
                .unwrap()
                .published
        );
        assert_eq!(
            bucket.sent,
            total - 9,
            "parts the store confirmed are not sent again"
        );
        assert_eq!(restored(&mut bucket, heap, 250), 4010);
    }
}
