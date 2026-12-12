//! Review of v4.0.0 (12-12-2026): a capture taken while a hot rollback journal
//! lies beside the database publishes a half-written transaction.
//!
//! A process that dies in the middle of a commit leaves pages of that
//! transaction in the database file and a hot `-journal` beside it. Locally
//! that is fine: SQLite rolls the journal back the first time it opens the
//! file. But the owner exists before SQLite opens (`Replica::prepare`,
//! `Replica::open_local`: "opens before SQLite"). The dirty log is flushed
//! with the sync of the database, so it does not name the pages of the dying
//! transaction, but it does name the pages of every commit since the last
//! publication, and page 1 is in each of them. `Replica::has_changes` is
//! true and the first capture is due at once. `capture::Plan` reads those
//! pages from the database file as it lies there, without looking at the
//! journal: page 1 of the transaction that never committed, without its other
//! pages, published as an ordinary increment. Until SQLite opens that file on this node (and
//! its rollback makes the pages dirty again), the tip of the store is a
//! database that never existed; a node that restores it gets a corrupt file,
//! or fails its check and cannot open.
//!
//! In the server this is a year file: in a life that does not follow the
//! volume's previous one, `Files::local_years` compares every local year with
//! the bucket (`Shared::judge` -> `Group::settle`) and each one that goes on
//! locally is a member of the group from then on, captured in the next quiet
//! moment; SQLite attaches a year outside the window only when a request
//! needs it. (Rule 4, a new snapshot from the local file, reads the same torn
//! file.)
//!
//! Asked: what the store holds after any capture restores to a database
//! SQLite accepts, with the committed rows (guarantee 2).
//!
//! The fix (v4-fix, as Derek approved it): no capture while `<db>-journal`
//! has a header. The store then stays at the previous complete restore point
//! (a1, a2) until SQLite opened the file on this node and rolled the journal
//! back; the review's last assertion asked for a3 in the store before that,
//! which only a rollback inside replica could give. It is asked here after
//! the first SQL on the node: a backup may lag, it may never be torn.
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
/// A process that dies in a commit: after the journal was synced the first
/// page goes into the database, then nothing more (no rollback either).
struct Dying<'a> {
    fs: &'a mut Fs,
    journal: Option<FileId>,
    main: Option<FileId>,
    journal_synced: bool,
    pages: usize,
    dead: bool,
}
impl Dying<'_> {
    fn alive(&self) -> replica_sqlite::Result {
        if self.dead {
            Err(replica_sqlite::Error::IO)
        } else {
            Ok(())
        }
    }
}
impl Storage for Dying<'_> {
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
        if self.journal_synced && self.main == Some(file) {
            if self.pages == 1 {
                self.dead = true;
            }
            self.alive()?;
            self.pages += 1;
        }
        self.alive()?;
        self.fs.write(file, offset, src)
    }
    fn truncate(&mut self, file: FileId, size: u64) -> replica_sqlite::Result {
        self.alive()?;
        self.fs.truncate(file, size)
    }
    fn sync(&mut self, file: FileId, flags: i32) -> replica_sqlite::Result {
        self.alive()?;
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
        self.alive()?;
        self.fs.remove(name, dir)
    }
    fn rename(&mut self, from: &CStr, to: &CStr) -> replica_sqlite::Result {
        self.alive()?;
        self.fs.rename(from, to)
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

#[test]
fn review_a_capture_beside_a_hot_journal_keeps_the_store_restorable() {
    let mut heap = vec![0u64; 512 * 1024];
    let heap = &mut heap[..];
    let mut bucket = Bucket::default();
    let mut lease = MemBackend::new();
    let (ra, mut fa) = start(heap, &mut bucket, &mut lease);
    // A committed row the store does not have yet (its pages are in the dirty log).
    insert(&ra, &mut fa, heap, "a3");
    // A transaction over three pages (the schema on page 1, `item` on page 2,
    // a new table on page 3); the process dies after the first of them.
    {
        let mut dying = Dying {
            fs: &mut fa,
            journal: None,
            main: None,
            journal_synced: false,
            pages: 0,
            dead: false,
        };
        let torn = {
            let mut vfs = ra.vfs(&mut dying).unwrap();
            // SAFETY: one SQLite test in this binary; every engine closes before the next.
            let mut engine = unsafe { Engine::initialize(heap, &mut vfs) }.unwrap();
            let mut db = engine.open(c"db").unwrap();
            db.execute(
                c"BEGIN; CREATE TABLE more(id INTEGER PRIMARY KEY, v TEXT); \
                  INSERT INTO more(v) VALUES('x'); INSERT INTO item(value) VALUES('a4'); COMMIT",
            )
        };
        assert!(torn.is_err(), "the process died in the commit");
        assert!(dying.dead && dying.pages == 1, "one page of it went in");
    }
    drop(ra);
    // The process is gone, the volume is as it was written (no power cut).
    // Locally nothing is wrong: SQLite rolls the hot journal back.
    assert!(
        fa.data("db-journal")
            .is_some_and(|j| j.first().is_some_and(|b| *b != 0))
    );
    // The next life of this volume; another node held the lease in between and
    // wrote nothing (the server compares every local year at the open then).
    let (_, follows) = take(&mut Fs::default(), &mut lease, "b", 40_000);
    assert!(!follows);
    let (right, follows) = take(&mut fa, &mut lease, "a", 80_000);
    assert!(!follows);
    let mut ra = Replica::prepare(&mut fa, &mut bucket, right, config(), at(80_000), |_, _| {
        panic!("rule 2: our own volume is not restored")
    })
    .unwrap();
    assert_eq!(ra.status().reason, Reason::Continued);
    // The quiet moment before SQLite opens the file (a year no request asked for yet).
    let published = sync_at(&mut ra, &mut fa, &mut bucket, 81_000).map(|s| s.published);
    assert_eq!(published, Ok(false), "no capture beside a hot journal");
    assert!(ra.has_changes(), "a3 is still to be published");
    // What an empty node gets from the store now.
    let mut fresh = Fs::default();
    fresh.clock.set(900_000);
    let opened = Replica::prepare(
        &mut fresh,
        &mut bucket,
        support::writer(),
        config(),
        at(900_000),
        |b, name| {
            // SAFETY: one SQLite test in this binary; no other engine lives now.
            let mut engine = unsafe { Engine::initialize(heap, b) }?;
            let mut db = engine.open(name.cstr()?)?;
            let mut q = db.prepare(c"PRAGMA integrity_check")?;
            if q.step()? && q.column(0)? == Value::Text("ok") {
                Ok(())
            } else {
                Err(Error::Corrupt)
            }
        },
    )
    .map(|r| r.status().reason);
    assert_eq!(
        opened.as_ref().ok(),
        Some(&Reason::Restored),
        "the store does not restore after a capture beside a hot journal \
         (that capture: published {published:?})"
    );
    assert_eq!(
        rows(heap, &fresh),
        "a1,a2",
        "the previous complete restore point"
    );
    // And this volume itself is fine: SQLite rolls the journal back.
    assert_eq!(rows(heap, &fa), "a1,a2,a3");
    // SQLite opens the file on this node (the rollback goes through the
    // tracking VFS) and writes; the next quiet moment publishes every
    // committed row.
    insert(&ra, &mut fa, heap, "a4");
    assert!(
        sync_at(&mut ra, &mut fa, &mut bucket, 82_000)
            .unwrap()
            .published
    );
    drop(ra);
    assert_eq!(restored(heap, &mut bucket), "a1,a2,a3,a4");
    assert_eq!(rows(heap, &fa), "a1,a2,a3,a4");
}
