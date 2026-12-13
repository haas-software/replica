//! REVIEW v3.2.9, finding 2 (availability): a manifest PUT that lands after
//! we gave up leaves two manifests on one sequence, and the archive is
//! `Corrupt` for every restore.
//!
//! The manifest PUT times out. `replication::look` lists `L0/<seq>-`, finds
//! nothing and `settle` frees the sequence ("only a complete listing proves
//! not landed"). The next capture publishes the same sequence under a new
//! key (the key contains `at`). But a timed-out PUT is not a cancelled PUT:
//! the store may still commit it (S3 answering after we gave up). Then two
//! raw manifests carry sequence 3 with the same token, `Layout::new` says
//! `Corrupt`, and a node without the local files cannot open the database
//! until the writer's maintenance notices and uploads a full new snapshot.
//!
//! Expected: a restore on another node gives a1,a2,a3. Actual: `Corrupt`.
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]
mod support;
use replica_core::{
    Error,
    local::Name,
    object::{Object, Store, StoreError},
    owner::{Config, Replica},
    prepare::Reason,
    time::Time,
};
use replica_sqlite::{Engine, Storage, Value};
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
/// A store whose next raw-manifest PUT times out at the client and is
/// committed by the server later ([`Late::land`]).
#[derive(Default)]
struct Late {
    inner: Bucket,
    armed: bool,
    flying: Option<(String, Vec<u8>)>,
}
impl Late {
    fn hold(&mut self, key: &str, bytes: &[u8]) -> bool {
        if self.armed && key.contains("/L0/") {
            self.armed = false;
            self.flying = Some((key.into(), bytes.to_vec()));
            return true;
        }
        false
    }
    /// The server commits the PUT the client gave up on.
    fn land(&mut self) {
        let (key, bytes) = self.flying.take().unwrap();
        // v4: the writer sent the same key again after the timeout, so the object
        // may be there already; the late PUT then carries the very same bytes.
        if let Some(there) = self.inner.data.get(&key) {
            assert_eq!(there, &bytes, "one key, two different manifests");
        }
        self.inner.data.insert(key, bytes);
    }
}
impl Store for Late {
    fn put(&mut self, key: &str, bytes: &[u8]) -> Result<(), StoreError> {
        if self.hold(key, bytes) {
            return Err(StoreError::Transport);
        }
        self.inner.put(key, bytes)
    }
    fn put_new(&mut self, key: &str, bytes: &[u8]) -> Result<(), StoreError> {
        if self.hold(key, bytes) {
            return Err(StoreError::Transport);
        }
        self.inner.put_new(key, bytes)
    }
    fn get(&mut self, key: &str, limit: usize) -> Result<Vec<u8>, StoreError> {
        self.inner.get(key, limit)
    }
    fn delete(&mut self, key: &str) -> Result<(), StoreError> {
        self.inner.delete(key)
    }
    fn list(&mut self, prefix: &str, limit: usize) -> Result<Vec<Object>, StoreError> {
        self.inner.list(prefix, limit)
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
fn a_manifest_put_that_lands_after_the_timeout_keeps_the_archive_restorable() {
    let mut heap = vec![0u64; 512 * 1024];
    let heap = &mut heap[..];
    let mut store = Late::default();
    let mut fa = Fs::default();
    let mut ra = Replica::prepare(
        &mut fa,
        &mut store,
        support::writer(),
        config(),
        at(0),
        |_, _| panic!("empty bootstrap"),
    )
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
        assert!(support::sync(&mut ra, &mut fa, &mut store, at(t)).unwrap().published);
    }
    // The manifest PUT of sequence 3 times out; the server still has it in hand.
    sql(&ra, &mut fa, heap, c"INSERT INTO item(value) VALUES('a3')");
    store.armed = true;
    fa.clock.set(3_000);
    assert_eq!(
        support::sync(&mut ra, &mut fa, &mut store, at(3_000)).err(),
        Some(Error::Object(StoreError::Transport))
    );
    assert_eq!(ra.try_marker().unwrap().uncertain, 3);
    // The next round: the same intent goes out again, same key, same bytes (v4).
    let first = store.flying.as_ref().unwrap().clone();
    fa.clock.set(5_000);
    assert!(
        support::sync(&mut ra, &mut fa, &mut store, at(5_000))
            .unwrap()
            .published
    );
    assert_eq!(
        (
            ra.try_marker().unwrap().sequence,
            ra.try_marker().unwrap().uncertain
        ),
        (3, 0)
    );
    assert_eq!(
        store.inner.data.get(&first.0),
        Some(&first.1),
        "the retry wrote another manifest than the first attempt"
    );
    let raw = |s: &Late| {
        s.inner
            .data
            .keys()
            .filter(|k| k.contains("/L0/000000000003-"))
            .count()
    };
    assert_eq!(raw(&store), 1, "one manifest on sequence 3");
    // Now the server commits the first PUT.
    store.land();
    assert_eq!(raw(&store), 1, "the late PUT is the same object");
    // Another node (no local files) opens the database.
    let mut fb = Fs::default();
    fb.clock.set(6_000);
    let rb = Replica::prepare(
        &mut fb,
        &mut store,
        support::writer(),
        config(),
        at(6_000),
        |b, name| verify(heap, b, name),
    );
    match rb {
        Ok(r) => assert_eq!(r.status().reason, Reason::Restored),
        Err(e) => panic!("the archive cannot be restored: {e:?}"),
    }
}
