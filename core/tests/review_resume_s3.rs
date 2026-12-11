//! REVIEW v3.2.9, finding 4 (availability/cost): an interrupted snapshot
//! upload is never resumed against real S3, and never within one life.
//!
//! (a) `Capture::upload` skips a part only when the listing reports the same
//! key *and size* (`present[at].size == Some(len)`). `replica-s3` lists keys
//! without sizes (`Object { key, size: None }`, s3/src/lib.rs `objects`), so
//! on S3 every part is sent again after a restart. The existing test
//! (`owner_resume.rs`) passes because the in-memory bucket reports sizes.
//!
//! (b) Without a restart there is no resume at all: `Replica::finish` (and
//! `finish_begin`) drop the `Pending` of a failed upload, and the next
//! `begin` makes a new capture under a new attempt prefix. A snapshot of
//! many segments on a store that fails now and then starts from zero each
//! time, and can fail to ever complete.
//!
//! Expected in both: only the missing parts are sent. Actual: all of them.
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]
mod support;
use replica_core::{
    local::Name,
    object::{Object, Store, StoreError},
    owner::{Config, Replica},
    time::Time,
};
use replica_sqlite::Engine;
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
}
fn sql(r: &mut Replica, fs: &mut Fs, heap: &mut [u64], sql: &std::ffi::CStr) {
    let mut vfs = r.vfs(fs).unwrap();
    // SAFETY: one SQLite test in this binary; every engine closes before the next.
    let mut engine = unsafe { Engine::initialize(heap, &mut vfs) }.unwrap();
    engine.open(c"db").unwrap().execute(sql).unwrap();
}
/// A database of many segments whose first snapshot breaks at the tenth part.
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
        &mut r,
        &mut fs,
        heap,
        c"CREATE TABLE item(id INTEGER PRIMARY KEY, value TEXT);
          WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i+1 FROM n WHERE i<4000)
          INSERT INTO item(value) SELECT printf('%0500d', i) FROM n",
    );
    bucket.inner.fail_put_match = Some("000010.seg".into());
    bucket.inner.fail_before_put = true;
    let pending = r.begin(&mut fs, &mut bucket, at(1)).unwrap().unwrap();
    let total = pending.pages().div_ceil(16) as usize;
    assert!(total > 12, "enough segments to interrupt: {total}");
    let uploaded = pending.upload(&mut fs, &mut bucket);
    assert!(uploaded.is_err());
    assert!(
        r.finish(&mut fs, &mut bucket, pending, uploaded, at(2))
            .is_err()
    );
    assert_eq!(bucket.sent, 9);
    bucket.inner.fail_put_match = None;
    bucket.inner.fail_before_put = false;
    bucket.sent = 0;
    (r, fs, bucket, total)
}
#[test]
fn an_interrupted_snapshot_upload_sends_only_the_missing_parts() {
    let mut heap = vec![0u64; 512 * 1024];
    let heap = &mut heap[..];
    // (a) After a restart, with a listing as S3 gives it.
    let restart = {
        let (mut r, mut fs, mut bucket, total) = interrupted(heap);
        r.close();
        let mut r = Replica::prepare(
            &mut fs,
            &mut bucket,
            support::writer(),
            config(),
            at(30),
            |_, _| panic!("a resumable snapshot needs no restore"),
        )
        .unwrap();
        assert!(r.resumes());
        let pending = r.begin(&mut fs, &mut bucket, at(31)).unwrap().unwrap();
        let uploaded = pending.upload(&mut fs, &mut bucket);
        r.finish(&mut fs, &mut bucket, pending, uploaded, at(32))
            .unwrap();
        (bucket.sent, total - 9)
    };
    // (b) In the same life, on the next round.
    let same_life = {
        let (mut r, mut fs, mut bucket, total) = interrupted(heap);
        let pending = r.begin(&mut fs, &mut bucket, at(31)).unwrap().unwrap();
        let uploaded = pending.upload(&mut fs, &mut bucket);
        r.finish(&mut fs, &mut bucket, pending, uploaded, at(32))
            .unwrap();
        (bucket.sent, total - 9)
    };
    assert!(
        restart.0 == restart.1 && same_life.0 == same_life.1,
        "segments sent again (sent, missing): after a restart on an S3 listing {restart:?}, in the same life {same_life:?}"
    );
}
