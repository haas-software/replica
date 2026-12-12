//! v4 step 5: opening a database, with real SQLite (one SQLite test per binary).
//!
//! The local file is the primary copy, the store is its backup. A life that
//! follows the previous life of its volume (`writer::take_over` is true: the
//! lease generation the claim found is the local token) opens without the
//! store (`Replica::open_local`): a pending increment is sent again with the
//! same key and bytes, an interrupted snapshot starts fresh. Any other life
//! compares the file with the store (`Replica::prepare`, the five rules of
//! `replica_core::prepare`):
//!
//! 1. no local file or marker: restore if the store has data, else bootstrap;
//! 2. the tip is our confirmed manifest: continue;
//! 3. the tip is our pending manifest: acknowledge;
//! 4. the store is empty, damaged, or behind us in our own generation: a new
//!    snapshot from the local database;
//! 5. otherwise the store wins: restore, and say how many pages were dropped.
//!
//! No outcome keeps a database closed, and what another writer confirmed in
//! the store is never replaced.
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]
mod support;
use replica_core::{
    Error,
    local::Name,
    marker::LocalMarker,
    object::{self, Object, Store, StoreError},
    owner::{Config, Replica, Synced},
    prepare::{self, Reason, Settled},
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
/// A store that records every PUT that was tried, also one that failed.
#[derive(Default)]
struct Rec {
    inner: Bucket,
    tried: Vec<(String, Vec<u8>)>,
}
impl Rec {
    /// The raw manifests that were tried, in order.
    fn manifests(&self) -> Vec<(String, Vec<u8>)> {
        let raw = |(k, _): &&(String, Vec<u8>)| k.contains("/L0/");
        self.tried.iter().filter(raw).cloned().collect()
    }
}
impl Store for Rec {
    fn put(&mut self, key: &str, bytes: &[u8]) -> Result<(), StoreError> {
        self.tried.push((key.into(), bytes.to_vec()));
        self.inner.put(key, bytes)
    }
    fn put_new(&mut self, key: &str, bytes: &[u8]) -> Result<(), StoreError> {
        self.tried.push((key.into(), bytes.to_vec()));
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
}
/// A volume whose power fails: from that moment every change is refused, and
/// what was not synced is gone ([`Fs::cold`]).
struct Power<'a> {
    fs: &'a mut Fs,
    /// Changes (write, truncate, sync, remove) that still succeed.
    left: Option<usize>,
    /// Power fails at the first write to the database after its journal was
    /// synced: the journal stays behind hot.
    in_commit: bool,
    journal: Option<FileId>,
    main: Option<FileId>,
    journal_synced: bool,
    dead: bool,
}
impl<'a> Power<'a> {
    fn after(fs: &'a mut Fs, changes: usize) -> Self {
        Power {
            fs,
            left: Some(changes),
            in_commit: false,
            journal: None,
            main: None,
            journal_synced: false,
            dead: false,
        }
    }
    fn in_commit(fs: &'a mut Fs) -> Self {
        Power {
            in_commit: true,
            left: None,
            ..Self::after(fs, 0)
        }
    }
    fn change(&mut self) -> replica_sqlite::Result {
        if let Some(left) = self.left.as_mut() {
            if *left == 0 {
                self.dead = true;
            } else {
                *left -= 1;
            }
        }
        if self.dead {
            Err(replica_sqlite::Error::IO)
        } else {
            Ok(())
        }
    }
}
impl Storage for Power<'_> {
    fn open(&mut self, name: &CStr, flags: OpenFlags) -> replica_sqlite::Result<FileId> {
        if self.dead && flags.is_create() {
            return Err(replica_sqlite::Error::IO);
        }
        let id = self.fs.open(name, flags)?;
        if name == c"db-journal" {
            self.journal = Some(id);
        } else if name == c"db" {
            self.main = Some(id);
        }
        Ok(id)
    }
    fn close(&mut self, file: FileId) -> replica_sqlite::Result {
        self.fs.close(file)
    }
    fn read(&mut self, file: FileId, offset: u64, dst: &mut [u8]) -> replica_sqlite::Result<usize> {
        self.fs.read(file, offset, dst)
    }
    fn write(&mut self, file: FileId, offset: u64, src: &[u8]) -> replica_sqlite::Result {
        if self.in_commit && self.journal_synced && self.main == Some(file) {
            self.dead = true;
        }
        self.change()?;
        self.fs.write(file, offset, src)
    }
    fn truncate(&mut self, file: FileId, size: u64) -> replica_sqlite::Result {
        self.change()?;
        self.fs.truncate(file, size)
    }
    fn sync(&mut self, file: FileId, flags: i32) -> replica_sqlite::Result {
        self.change()?;
        self.fs.sync(file, flags)?;
        if self.journal == Some(file) {
            self.journal_synced = true;
        }
        Ok(())
    }
    fn size(&mut self, file: FileId) -> replica_sqlite::Result<u64> {
        self.fs.size(file)
    }
    fn remove(&mut self, name: &CStr, dir: bool) -> replica_sqlite::Result {
        self.change()?;
        self.fs.remove(name, dir)
    }
    fn exists(&mut self, name: &CStr) -> replica_sqlite::Result<bool> {
        self.fs.exists(name)
    }
    fn random(&mut self, dst: &mut [u8]) -> replica_sqlite::Result {
        self.fs.random(dst)
    }
    fn unix_millis(&mut self) -> replica_sqlite::Result<i64> {
        self.fs.unix_millis()
    }
    fn monotonic_millis(&mut self) -> replica_sqlite::Result<u64> {
        self.fs.monotonic_millis()
    }
}
/// A copy of the lease as it stands, so one scenario can go on in two ways.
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
    assert_eq!(r.status().dropped, None, "an empty node drops nothing");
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
    assert_eq!(ra.status().dropped, None);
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
/// The manifest PUT of the next publication never reaches the store.
fn manifest_lost(bucket: &mut Bucket, lost: bool) {
    bucket.fail_put_match = lost.then(|| "/L0/".into());
    bucket.fail_before_put = lost;
}
/// A (a1, a2 published) writes a3, whose manifest never reaches the store,
/// and dies. B takes over, restores, publishes b3 and stops. Gives A's cold
/// volume: the store is ahead of it by another writer (rule 5).
fn a_then_b(heap: &mut [u64], bucket: &mut Bucket, lease: &mut MemBackend) -> Fs {
    let (mut ra, mut fa) = start(heap, bucket, lease);
    insert(&ra, &mut fa, heap, "a3");
    manifest_lost(bucket, true);
    assert_eq!(
        sync_at(&mut ra, &mut fa, bucket, 3_000).err(),
        Some(Error::Object(StoreError::Transport))
    );
    manifest_lost(bucket, false);
    drop(ra);
    let mut fb = Fs::default();
    let (right, follows) = take(&mut fb, lease, "b", 40_000);
    assert!(!follows);
    let mut rb = Replica::prepare(&mut fb, bucket, right, config(), at(40_000), |b, name| {
        verify(heap, b, name)
    })
    .unwrap();
    assert_eq!(rb.status().reason, Reason::Restored);
    insert(&rb, &mut fb, heap, "b3");
    assert!(sync_at(&mut rb, &mut fb, bucket, 41_000).unwrap().published);
    assert_eq!(rb.try_marker().unwrap().sequence, 3);
    rb.right().revoke();
    fa.cold()
}
/// Continuity: the same volume claims again after its own lease ran out.
/// Nothing is asked of the store (`Replica::open_local` has no store to ask;
/// the group test `a_life_that_follows_the_previous_one_opens_without_the_store`
/// counts the calls).
fn continuity(heap: &mut [u64]) {
    let mut bucket = Bucket::default();
    let mut lease = MemBackend::new();
    let (ra, fa) = start(heap, &mut bucket, &mut lease);
    ra.right().revoke();
    drop(ra);
    let mut fa = fa.cold();
    let (right, follows) = take(&mut fa, &mut lease, "a", 40_000);
    assert_eq!(
        right.token(),
        2,
        "a claim over an expired lease raises the token"
    );
    assert!(follows, "nobody else held the lease in between");
    let objects = bucket.data.clone();
    let mut ra = Replica::open_local(&mut fa, right.clone(), config(), at(40_000))
        .unwrap()
        .expect("a complete local copy opens without the store");
    assert_eq!(ra.status().reason, Reason::Continued);
    assert_eq!(ra.status().dropped, None);
    assert!(!ra.has_outstanding() && !ra.has_changes());
    assert_eq!(
        (
            ra.try_marker().unwrap().sequence,
            ra.try_marker().unwrap().lease
        ),
        (2, 1)
    );
    insert(&ra, &mut fa, heap, "a3");
    assert_eq!(bucket.data, objects);
    assert!(
        sync_at(&mut ra, &mut fa, &mut bucket, 41_000)
            .unwrap()
            .published
    );
    assert_eq!(
        (
            ra.try_marker().unwrap().sequence,
            ra.try_marker().unwrap().lease
        ),
        (3, 2)
    );
    assert_eq!(restored(heap, &mut bucket), "a1,a2,a3");
    // A file that exists nowhere yet: `open_local` never makes it, `create`
    // (the host knows the store does not have it) starts it empty, without
    // the store.
    let mut other = Config::new(
        "replica/other",
        &"2".repeat(64),
        Name::new("new").unwrap(),
        65536,
    )
    .unwrap();
    other.interval = 1;
    let config = |c: &Config| {
        let mut again = Config::new(&c.namespace, &c.destination, c.path, c.pages).unwrap();
        again.interval = c.interval;
        again
    };
    assert!(
        Replica::open_local(&mut fa, right.clone(), config(&other), at(41_000))
            .unwrap()
            .is_none()
    );
    let new = Replica::create(&mut fa, right, other, at(41_000)).unwrap();
    assert_eq!(new.status().reason, Reason::Bootstrap);
    assert!(!new.has_outstanding());
}
/// Continuity with an increment on its way: the intent of the previous life
/// goes out again, the same key and the same bytes, so a PUT of the first
/// attempt that lands late changes nothing.
fn continuity_resends_the_pending_intent(heap: &mut [u64]) {
    let mut store = Rec::default();
    let mut lease = MemBackend::new();
    let (mut ra, mut fa) = start(heap, &mut store, &mut lease);
    insert(&ra, &mut fa, heap, "a3");
    manifest_lost(&mut store.inner, true);
    let mark = store.manifests().len();
    assert_eq!(
        sync_at(&mut ra, &mut fa, &mut store, 3_000).err(),
        Some(Error::Object(StoreError::Transport))
    );
    manifest_lost(&mut store.inner, false);
    let first = store.manifests()[mark..].to_vec();
    assert_eq!(first.len(), 1, "one manifest PUT was tried");
    assert!(
        !store.inner.data.contains_key(&first[0].0),
        "and it is lost"
    );
    assert_eq!(tip(&mut store).1, 2);
    // The process dies; the volume starts again once its own lease ran out.
    drop(ra);
    let mut fa = fa.cold();
    assert_eq!(
        (marker(&fa).value.sequence, marker(&fa).value.uncertain),
        (2, 3)
    );
    let (right, follows) = take(&mut fa, &mut lease, "a", 40_000);
    assert!(follows);
    let mark = store.tried.len();
    let mut ra = Replica::open_local(&mut fa, right, config(), at(40_000))
        .unwrap()
        .expect("opens without the store");
    assert_eq!(ra.status().reason, Reason::Continued);
    assert!(ra.has_outstanding(), "the intent of the previous life");
    assert_eq!(store.tried.len(), mark);
    assert!(
        sync_at(&mut ra, &mut fa, &mut store, 41_000)
            .unwrap()
            .published
    );
    let again: Vec<_> = store.tried[mark..]
        .iter()
        .filter(|(k, _)| k.contains("/L0/"))
        .cloned()
        .collect();
    assert_eq!(again, first, "the same key and the same bytes");
    assert_eq!(
        (
            ra.try_marker().unwrap().sequence,
            ra.try_marker().unwrap().uncertain
        ),
        (3, 0)
    );
    assert!(!ra.has_outstanding());
    assert_eq!(restored(heap, &mut store), "a1,a2,a3");
    // The PUT of the first attempt lands after all: the object it writes is
    // the one that is there.
    let before = store.inner.data.clone();
    store
        .inner
        .data
        .insert(first[0].0.clone(), first[0].1.clone());
    assert_eq!(store.inner.data, before);
    // The volume goes on, and an empty node gets every row.
    insert(&ra, &mut fa, heap, "a4");
    assert!(
        sync_at(&mut ra, &mut fa, &mut store, 42_000)
            .unwrap()
            .published
    );
    assert_eq!(tip(&mut store).1, 4);
    assert_eq!(restored(heap, &mut store), "a1,a2,a3,a4");
    assert_eq!(rows(heap, &fa), "a1,a2,a3,a4");
}
/// Continuity with a snapshot that did not finish (a generation renewal): it
/// is not resumed, a fresh one starts from the local database; until that
/// lands, the previous restore point is what an empty node opens.
fn continuity_starts_an_interrupted_snapshot_fresh(heap: &mut [u64]) {
    let mut bucket = Bucket::default();
    let mut lease = MemBackend::new();
    let (ra, mut fa) = start(heap, &mut bucket, &mut lease);
    let old = tip(&mut bucket);
    // The generation is due: the next publication is a snapshot. Its manifest
    // never reaches the store.
    let mut renewing = config();
    renewing.generation = 1;
    let right = ra.right().clone();
    drop(ra);
    let mut ra = Replica::open_local(&mut fa, right, renewing, at(2_500))
        .unwrap()
        .unwrap();
    insert(&ra, &mut fa, heap, "a3");
    bucket.fail_put_match = Some("/snapshot".into());
    bucket.fail_before_put = true;
    assert_eq!(
        sync_at(&mut ra, &mut fa, &mut bucket, 9_000).err(),
        Some(Error::Object(StoreError::Transport))
    );
    assert!(
        !ra.try_marker().unwrap().complete,
        "a snapshot is on its way"
    );
    assert_ne!(ra.try_marker().unwrap().generation, old.0);
    drop(ra);
    assert_eq!(
        tip(&mut bucket),
        old,
        "current still names the old generation"
    );
    assert_eq!(restored(heap, &mut bucket), "a1,a2");
    // The store stays down while the volume starts again.
    let mut fa = fa.cold();
    let (right, follows) = take(&mut fa, &mut lease, "a", 40_000);
    assert!(follows);
    let mut ra = Replica::open_local(&mut fa, right, config(), at(40_000))
        .unwrap()
        .expect("opens without the store");
    assert_eq!(ra.status().reason, Reason::NewSnapshot);
    assert!(!ra.has_outstanding(), "a snapshot is not sent again");
    assert!(!ra.try_marker().unwrap().complete && ra.has_changes());
    assert_eq!(rows(heap, &fa), "a1,a2,a3", "the local rows stay");
    assert_eq!(
        sync_at(&mut ra, &mut fa, &mut bucket, 41_000).err(),
        Some(Error::Object(StoreError::Transport))
    );
    assert_eq!(tip(&mut bucket), old);
    assert_eq!(
        restored(heap, &mut bucket),
        "a1,a2",
        "the previous restore point"
    );
    // The store answers again: the fresh snapshot lands.
    bucket.fail_put_match = None;
    bucket.fail_before_put = false;
    assert!(
        sync_at(&mut ra, &mut fa, &mut bucket, 43_000)
            .unwrap()
            .published
    );
    assert!(ra.try_marker().unwrap().complete);
    assert_eq!(
        tip(&mut bucket),
        (ra.try_marker().unwrap().generation.clone(), 1)
    );
    assert_ne!(tip(&mut bucket).0, old.0);
    assert_eq!(restored(heap, &mut bucket), "a1,a2,a3");
}
/// Rule 2: another node held the lease but wrote nothing to this file. The
/// tip is still our confirmed manifest: continue, nothing is sent.
fn rule_2_the_tip_is_our_confirmed_manifest(heap: &mut [u64]) {
    let mut bucket = Bucket::default();
    let mut lease = MemBackend::new();
    let (ra, mut fa) = start(heap, &mut bucket, &mut lease);
    // An unpublished row: it stays, because nobody else wrote.
    insert(&ra, &mut fa, heap, "a3");
    drop(ra);
    let mut fa = fa.cold();
    let (_, follows) = take(&mut Fs::default(), &mut lease, "b", 40_000);
    assert!(!follows);
    let (right, follows) = take(&mut fa, &mut lease, "a", 80_000);
    assert_eq!(right.token(), 3);
    assert!(!follows, "b held the lease in between");
    let before = tip(&mut bucket);
    let puts = bucket.puts.len();
    let mut ra = Replica::prepare(&mut fa, &mut bucket, right, config(), at(80_000), |_, _| {
        panic!("rule 2: our own volume is not restored")
    })
    .unwrap();
    assert_eq!(ra.status().reason, Reason::Continued);
    assert_eq!(ra.status().dropped, None);
    assert_eq!(bucket.puts.len(), puts, "the open writes nothing");
    assert_eq!(rows(heap, &fa), "a1,a2,a3");
    assert!(
        sync_at(&mut ra, &mut fa, &mut bucket, 81_000)
            .unwrap()
            .published
    );
    assert_eq!(tip(&mut bucket), (before.0, 3));
    assert_eq!(restored(heap, &mut bucket), "a1,a2,a3");
}
/// Rules 1 and 3: our manifest landed although the client saw an error; then
/// another node held the lease (it restores: rule 1 with data in the store)
/// and wrote nothing to this file. Back on the first volume the tip is our
/// pending manifest: acknowledged, nothing published again under its sequence.
fn rule_3_the_tip_is_our_pending_manifest(heap: &mut [u64]) {
    let mut bucket = Bucket::default();
    let mut lease = MemBackend::new();
    let (mut ra, mut fa) = start(heap, &mut bucket, &mut lease);
    insert(&ra, &mut fa, heap, "a3");
    // The object lands, the reply is lost, and so is the check GET after it.
    bucket.fail_put_match = Some("/L0/".into());
    bucket.get_error = Some(StoreError::Transport);
    assert_eq!(
        sync_at(&mut ra, &mut fa, &mut bucket, 3_000).err(),
        Some(Error::Object(StoreError::Transport))
    );
    bucket.fail_put_match = None;
    bucket.get_error = None;
    drop(ra);
    let mut fa = fa.cold();
    let pending = marker(&fa).value;
    assert_eq!(
        (pending.sequence, pending.uncertain, pending.uncertain_lease),
        (2, 3, 1)
    );
    let before = tip(&mut bucket);
    assert_eq!(before.1, 3, "the manifest landed");
    // B: rule 1, nothing local and the store has data.
    let mut fb = Fs::default();
    let (right, follows) = take(&mut fb, &mut lease, "b", 40_000);
    assert!(!follows);
    let rb = Replica::prepare(
        &mut fb,
        &mut bucket,
        right,
        config(),
        at(40_000),
        |b, name| verify(heap, b, name),
    )
    .unwrap();
    assert_eq!(rb.status().reason, Reason::Restored);
    assert_eq!(rb.status().dropped, None, "rule 1: there was nothing local");
    assert!(!rb.has_changes());
    rb.right().revoke();
    drop(rb);
    assert_eq!(rows(heap, &fb), "a1,a2,a3");
    // A again.
    let (right, follows) = take(&mut fa, &mut lease, "a", 80_000);
    assert_eq!(right.token(), 3);
    assert!(!follows, "b held the lease in between");
    let objects = bucket.data.clone();
    let puts = bucket.puts.len();
    let mut ra = Replica::prepare(&mut fa, &mut bucket, right, config(), at(80_000), |_, _| {
        panic!("rule 3: our own manifest is not restored")
    })
    .unwrap();
    assert_eq!(ra.status().reason, Reason::Continued);
    assert_eq!(ra.status().dropped, None);
    assert_eq!(
        (
            ra.try_marker().unwrap().sequence,
            ra.try_marker().unwrap().uncertain,
            ra.try_marker().unwrap().lease
        ),
        (3, 0, 1)
    );
    assert!(!ra.has_outstanding(), "nothing goes out again under 3");
    assert_eq!(bucket.puts.len(), puts);
    assert_eq!(bucket.data, objects, "the open writes nothing");
    assert_eq!(rows(heap, &fa), "a1,a2,a3");
    insert(&ra, &mut fa, heap, "a4");
    assert!(
        sync_at(&mut ra, &mut fa, &mut bucket, 81_000)
            .unwrap()
            .published
    );
    assert_eq!(tip(&mut bucket), (before.0.clone(), 4));
    let on_three = bucket
        .data
        .keys()
        .filter(|k| k.contains("/L0/000000000003-"))
        .count();
    assert_eq!(on_three, 1, "one manifest on sequence 3");
    assert_eq!(restored(heap, &mut bucket), "a1,a2,a3,a4");
}
/// Rule 4: the store is behind us in our own generation, empty, or damaged.
/// The local database is the source of a new snapshot; no row is lost.
fn rule_4_the_store_is_behind_empty_or_damaged(heap: &mut [u64]) {
    for case in ["behind", "empty", "damaged"] {
        let mut bucket = Bucket::default();
        let mut lease = MemBackend::new();
        let (mut ra, mut fa) = start(heap, &mut bucket, &mut lease);
        insert(&ra, &mut fa, heap, "a3");
        assert!(
            sync_at(&mut ra, &mut fa, &mut bucket, 3_000)
                .unwrap()
                .published
        );
        // One more row, not published: it stays too.
        insert(&ra, &mut fa, heap, "a4");
        drop(ra);
        let mut fa = fa.cold();
        let (old, _) = tip(&mut bucket);
        let prefix = replication::generation_prefix(NS, &old).unwrap();
        match case {
            "behind" => {
                let newest: Vec<_> = bucket
                    .data
                    .keys()
                    .filter(|k| k.contains("/L0/000000000003-"))
                    .cloned()
                    .collect();
                assert_eq!(newest.len(), 1);
                bucket.data.remove(&newest[0]);
                assert_eq!(tip(&mut bucket).1, 2);
            }
            "empty" => bucket.data.clear(),
            _ => {
                let snapshot = bucket.data.get_mut(&format!("{prefix}snapshot")).unwrap();
                let middle = snapshot.len() / 2;
                snapshot.truncate(middle);
            }
        }
        let (_, follows) = take(&mut Fs::default(), &mut lease, "b", 40_000);
        assert!(!follows);
        let (right, follows) = take(&mut fa, &mut lease, "a", 80_000);
        assert!(!follows, "{case}");
        let mut ra = Replica::prepare(&mut fa, &mut bucket, right, config(), at(80_000), |_, _| {
            panic!("rule 4 never restores")
        })
        .unwrap_or_else(|e| panic!("{case}: {e:?}"));
        assert_eq!(ra.status().reason, Reason::Repair, "{case}");
        assert_eq!(ra.status().dropped, None, "{case}");
        assert!(
            !ra.try_marker().unwrap().complete && ra.has_changes(),
            "{case}"
        );
        assert_eq!(rows(heap, &fa), "a1,a2,a3,a4", "{case}");
        assert!(
            sync_at(&mut ra, &mut fa, &mut bucket, 81_000)
                .unwrap()
                .published,
            "{case}"
        );
        let new = tip(&mut bucket);
        assert_eq!(
            new,
            (ra.try_marker().unwrap().generation.clone(), 1),
            "{case}"
        );
        assert_ne!(new.0, old, "{case}: a new generation");
        assert_eq!(restored(heap, &mut bucket), "a1,a2,a3,a4", "{case}");
    }
}
/// Rule 5: the store is ahead of our volume by another writer. The store
/// wins: the volume is restored, our unpublished row is dropped and counted,
/// and the other writer's commit is never replaced.
fn rule_5_the_store_wins(heap: &mut [u64]) {
    let mut bucket = Bucket::default();
    let mut lease = MemBackend::new();
    let mut fa = a_then_b(heap, &mut bucket, &mut lease);
    assert_eq!(rows(heap, &fa), "a1,a2,a3");
    let before = tip(&mut bucket);
    assert_eq!(before.1, 3);
    let objects = bucket.data.clone();
    let (right, follows) = take(&mut fa, &mut lease, "a", 80_000);
    assert!(!follows);
    let mut ra = Replica::prepare(
        &mut fa,
        &mut bucket,
        right,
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
    assert_eq!(bucket.data, objects, "the open writes nothing");
    assert_eq!(tip(&mut bucket), before, "b's sequence 3 stays the tip");
    assert_eq!(rows(heap, &fa), "a1,a2,b3");
    assert_eq!(
        (
            ra.try_marker().unwrap().sequence,
            ra.try_marker().unwrap().uncertain
        ),
        (3, 0)
    );
    assert!(!ra.has_outstanding() && !ra.has_changes());
    insert(&ra, &mut fa, heap, "a4");
    assert!(
        sync_at(&mut ra, &mut fa, &mut bucket, 81_000)
            .unwrap()
            .published
    );
    assert_eq!(tip(&mut bucket), (before.0, 4));
    assert_eq!(restored(heap, &mut bucket), "a1,a2,b3,a4");
}
/// `prepare::settle`: the rules without the restore. When the store wins it
/// says how much would be dropped and changes nothing, neither locally nor in
/// the store; for rule 2 the file goes on.
fn settle_changes_nothing_when_the_store_wins(heap: &mut [u64]) {
    let mut bucket = Bucket::default();
    let mut lease = MemBackend::new();
    let mut fa = a_then_b(heap, &mut bucket, &mut lease);
    let (right, follows) = take(&mut fa, &mut lease, "a", 80_000);
    assert!(!follows);
    let local = files(&fa);
    let objects = bucket.data.clone();
    let cfg = config();
    let options = Replica::options(&cfg, at(80_000));
    let dropped = match prepare::settle(&mut fa, &mut bucket, &options).unwrap() {
        Settled::Restore { dropped } => dropped.expect("a local copy goes"),
        Settled::Local(p) => panic!("goes on with {:?}", p.reason),
    };
    assert!(dropped > 0, "a3 was never published");
    assert_eq!(files(&fa), local, "not one local byte changed");
    assert_eq!(bucket.data, objects, "the store untouched");
    assert_eq!(rows(heap, &fa), "a1,a2,a3");
    // The restore itself, later (in a job): the same count, the store's rows.
    let ra = Replica::prepare(
        &mut fa,
        &mut bucket,
        right,
        config(),
        at(80_000),
        |b, name| verify(heap, b, name),
    )
    .unwrap();
    assert_eq!(ra.status().reason, Reason::Restored);
    assert_eq!(ra.status().dropped, Some(dropped));
    assert_eq!(rows(heap, &fa), "a1,a2,b3");
    // Rule 2: the file goes on.
    let mut bucket = Bucket::default();
    let mut lease = MemBackend::new();
    let (ra, fa) = start(heap, &mut bucket, &mut lease);
    drop(ra);
    let mut fa = fa.cold();
    take(&mut Fs::default(), &mut lease, "b", 40_000);
    let (_, follows) = take(&mut fa, &mut lease, "a", 80_000);
    assert!(!follows);
    let objects = bucket.data.clone();
    let reason = match prepare::settle(&mut fa, &mut bucket, &options).unwrap() {
        Settled::Local(p) => p.reason,
        Settled::Restore { dropped } => panic!("the store wins, {dropped:?} pages"),
    };
    assert_eq!(reason, Reason::Continued);
    assert_eq!(bucket.data, objects);
}
/// A restore over an existing local copy, with power failing at every
/// possible moment. The dropped copy leaves a hot journal, a pending intent
/// with its spool and a dirty log behind; none of them may reach the restored
/// database, whichever way the next life opens.
fn a_restore_over_a_local_copy_is_crash_safe(heap: &mut [u64]) {
    let mut bucket = Bucket::default();
    let mut lease = MemBackend::new();
    let (mut ra, mut fa) = start(heap, &mut bucket, &mut lease);
    // a3: the intent is durable, the manifest never reaches the store.
    insert(&ra, &mut fa, heap, "a3");
    manifest_lost(&mut bucket, true);
    assert!(sync_at(&mut ra, &mut fa, &mut bucket, 3_000).is_err());
    manifest_lost(&mut bucket, false);
    // Power fails in the middle of the commit of one more row.
    assert!(!try_insert(
        &ra,
        &mut Power::in_commit(&mut fa),
        heap,
        "a-hot"
    ));
    drop(ra);
    let fa = fa.cold();
    for stale in ["db-journal", "db.replica-pending", "db.replica-capture"] {
        assert!(
            fa.stable.get(stale).is_some_and(|bytes| !bytes.is_empty()),
            "{stale} of the copy that will be dropped"
        );
    }
    assert_eq!(
        rows(heap, &fa),
        "a1,a2,a3",
        "the hot journal rolls a-hot back"
    );
    assert_eq!(marker(&fa).value.uncertain, 3);
    // B takes over and publishes b3 and b4.
    let mut fb = Fs::default();
    let (right, _) = take(&mut fb, &mut lease, "b", 40_000);
    let mut rb = Replica::prepare(
        &mut fb,
        &mut bucket,
        right,
        config(),
        at(40_000),
        |b, name| verify(heap, b, name),
    )
    .unwrap();
    for (t, value) in [(41_000, "b3"), (42_000, "b4")] {
        insert(&rb, &mut fb, heap, value);
        assert!(sync_at(&mut rb, &mut fb, &mut bucket, t).unwrap().published);
    }
    drop(rb);
    const STORE: &str = "a1,a2,b3,b4";
    let before = tip(&mut bucket);
    assert_eq!(before.1, 4);
    // A's life that restores, with power failing after `changes` local changes.
    let mut complete = false;
    let mut crashes = 0;
    for changes in 0.. {
        let mut volume = fa.clone();
        let mut lease = copy(&mut lease);
        let mut bucket = bucket.clone();
        let (right, follows) = take(&mut volume, &mut lease, "a", 80_000);
        assert!(!follows);
        let untouched = files(&volume);
        let life = {
            let mut power = Power::after(&mut volume, changes);
            let opened = Replica::prepare(
                &mut power,
                &mut bucket,
                right,
                config(),
                at(80_000),
                |b, name| verify(heap, b, name),
            );
            match opened {
                Ok(r) if !power.dead => Some(r),
                _ => None,
            }
        };
        if let Some(r) = &life {
            assert_eq!(r.status().reason, Reason::Restored);
            assert!(r.status().dropped.is_some_and(|n| n > 0));
            complete = true;
        } else {
            crashes += 1;
        }
        drop(life);
        let crashed = volume.cold();
        // The next life compares with the store (another node held the lease
        // again): always the store's rows.
        {
            let mut volume = crashed.clone();
            let mut lease = copy(&mut lease);
            take(&mut Fs::default(), &mut lease, "c", 120_000);
            let (right, follows) = take(&mut volume, &mut lease, "a", 160_000);
            assert!(!follows);
            let r = Replica::prepare(
                &mut volume,
                &mut bucket,
                right,
                config(),
                at(160_000),
                |b, name| verify(heap, b, name),
            )
            .unwrap_or_else(|e| panic!("after {changes} changes: {e:?}"));
            assert!(!r.has_outstanding());
            drop(r);
            assert_eq!(rows(heap, &volume), STORE, "after {changes} changes");
            assert_eq!(tip(&mut bucket), before);
        }
        // The next life follows this one (nobody else held the lease): it
        // opens locally. Either the restore had changed nothing yet (the old
        // copy, byte for byte), or the file needs the store, or it is the
        // store's state: never the old marker, journal or intent on new pages.
        {
            let mut volume = crashed.clone();
            let mut lease = copy(&mut lease);
            let mut bucket = bucket.clone();
            let (right, follows) = take(&mut volume, &mut lease, "a", 120_000);
            assert!(follows);
            let old_copy = {
                let mut now = files(&crashed).1;
                let mut then = untouched.1.clone();
                // The scratch file of the restore and its seal are no part
                // of the copy.
                for scratch in ["db.replica-restore-data", "db.replica-restore-data.replica"] {
                    now.remove(scratch);
                    then.remove(scratch);
                }
                now == then
            };
            match Replica::open_local(&mut volume, right, config(), at(120_000)).unwrap() {
                None => assert!(
                    crashed.stable.contains_key("db.replica-restoring"),
                    "after {changes} changes: only a half copy needs the store"
                ),
                Some(_) if old_copy => {
                    assert_eq!(rows(heap, &volume), "a1,a2,a3", "after {changes} changes");
                }
                Some(mut r) => {
                    assert!(
                        !r.has_outstanding(),
                        "after {changes} changes: the dropped intent is sent again"
                    );
                    assert_eq!(rows(heap, &volume), STORE, "after {changes} changes");
                    insert(&r, &mut volume, heap, "a5");
                    assert!(
                        sync_at(&mut r, &mut volume, &mut bucket, 121_000)
                            .unwrap()
                            .published
                    );
                    drop(r);
                    let all = format!("{STORE},a5");
                    assert_eq!(rows(heap, &volume), all, "after {changes} changes");
                    assert_eq!(
                        restored(heap, &mut bucket),
                        all,
                        "after {changes} changes: b's commits are in every restore"
                    );
                }
            }
        }
        if complete {
            break;
        }
        assert!(changes < 500, "the restore never completes");
    }
    assert!(crashes > 5, "power failed at {crashes} moments");
}
/// A scenario and its name; all share the one SQLite heap of this binary.
type Scenario = (&'static str, fn(&mut [u64]));
#[test]
fn opening_follows_the_rules() {
    let mut heap = vec![0u64; 512 * 1024];
    let scenarios: [Scenario; 9] = [
        ("continuity", continuity),
        (
            "continuity, pending intent",
            continuity_resends_the_pending_intent,
        ),
        (
            "continuity, interrupted snapshot",
            continuity_starts_an_interrupted_snapshot_fresh,
        ),
        ("rule 2", rule_2_the_tip_is_our_confirmed_manifest),
        ("rules 1 and 3", rule_3_the_tip_is_our_pending_manifest),
        ("rule 4", rule_4_the_store_is_behind_empty_or_damaged),
        ("rule 5", rule_5_the_store_wins),
        ("settle", settle_changes_nothing_when_the_store_wins),
        ("restore crash", a_restore_over_a_local_copy_is_crash_safe),
    ];
    let failed: Vec<&str> = scenarios
        .into_iter()
        .filter(|(_, scenario)| {
            std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| scenario(&mut heap))).is_err()
        })
        .map(|(name, _)| name)
        .collect();
    assert!(failed.is_empty(), "failed: {failed:?}");
}
