//! A group: several databases under one writer lease, with real SQLite on a
//! host directory and the bucket in a directory.
//!
//! The test plays the two tasks a host gives a group:
//!
//! - the lease task ([`Keeper`]): it owns the [`Lease`] and renews it when
//!   the scenario says so; the group only reads the [`replica_core::writer::Right`];
//! - the data lane ([`Lanes`]): a queue of jobs that run on command, so a job
//!   in the queue is a publication on its way.
//!
//! What is tested:
//!
//! 1. Capture numbers: a capture on its way when a write comes does not
//!    confirm that write, the next one does; the owner never calls the store
//!    in a rest moment.
//! 2. A store outage: the publication of one database is retried with a
//!    backoff of its own, with the same manifest key and bytes, and never
//!    stops another database. A flush says honestly what is not published.
//! 3. The lease: past the write deadline writes wait (`SQLITE_READONLY` for a
//!    new transaction, reads go on, nothing is pushed) and resume with the
//!    same token after a renewal; a lease lost to another holder ends the
//!    group and nothing is published afterwards. Nothing is ever released: a
//!    successor claims after the term, with a higher generation.
//! 4. Restore on another node after a close; a mirror (a reader without a
//!    lease) that restores fully.
//! 5. Opening: a life that follows the previous one of its volume opens
//!    without the store; a volume another writer passed is restored and
//!    reported.
//!
//! SQLite's C runtime is process-global and the clock is a static: a [`Bed`]
//! holds a lock, so the tests wait for each other.
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]
use replica_core::{
    Error,
    group::{self, Bucket, Config, Group, Report},
    host::{Dir, DirLease},
    lanes::{Job, LaneSide, LaneStore, Offload},
    local::Name,
    object::{Object, Parallel, Replies, Store, StoreError},
    owner::Replica,
    prepare::{self, Options, Reason, Restoring},
    writer::{self, Backend, Lease, LeaseState, Phase, Role, discovery},
};
use replica_sqlite::{
    Connection, Engine, FileId, OpenFlags, Storage, Value,
    memory::{Memory, Slot},
};
use std::{
    cell::{Cell, RefCell},
    collections::VecDeque,
    ffi::{CStr, CString},
    path::{Path, PathBuf},
    rc::Rc,
    sync::{
        Mutex, MutexGuard,
        atomic::{AtomicI64, Ordering::SeqCst},
    },
};

static SQLITE: Mutex<()> = Mutex::new(());
/// Unix milliseconds, moved by the test.
static CLOCK: AtomicI64 = AtomicI64::new(0);
const TTL: u64 = 30_000;
/// Just past the term of a lease that is no longer renewed.
const TERM: i64 = 30_001;

fn millis() -> i64 {
    CLOCK.load(SeqCst)
}
fn mono() -> u64 {
    u64::try_from(millis()).unwrap()
}
fn advance(ms: i64) {
    CLOCK.fetch_add(ms, SeqCst);
}

/// What the group reports, as lines.
#[derive(Clone, Default)]
struct Lines(Rc<RefCell<Vec<String>>>);
impl Lines {
    fn has(&self, needle: &str) -> bool {
        self.0.borrow().iter().any(|l| l.contains(needle))
    }
    fn since(&self, n: usize) -> Vec<String> {
        self.0.borrow()[n..].to_vec()
    }
    fn len(&self) -> usize {
        self.0.borrow().len()
    }
}
impl Report for Lines {
    fn retry(&self, file: &str, step: &str, e: Error, n: u32, next: i64) {
        self.0.borrow_mut().push(format!(
            "retry file={file} step={step} error={e:?} retry={n} next_ms={next}"
        ));
    }
    fn failed(&self, file: &str, step: &str, e: Error) {
        self.0
            .borrow_mut()
            .push(format!("failed file={file} step={step} error={e:?}"));
    }
    fn published(&self, file: &str) {
        self.0.borrow_mut().push(format!("published file={file}"));
    }
    fn restored(&self, file: &str) {
        self.0.borrow_mut().push(format!("restored file={file}"));
    }
}

/// A PUT that fails: every key that contains all of `all`, `times` times.
struct FailPut {
    all: &'static [&'static str],
    times: usize,
    /// The object lands and only the reply is lost; the store then stops
    /// answering (`data_down`), so the check GET of the publication fails too.
    landed: bool,
}

/// The faults of a bucket, shared by every handle on it.
#[derive(Default)]
struct Faults {
    /// Every data call fails with a transport error; the lease answers.
    data_down: Cell<bool>,
    /// Every call of the lease fails as unreachable; the data answers.
    lease_down: Cell<bool>,
    fail_put: RefCell<Option<FailPut>>,
    /// Every PUT that was tried, also one that failed: key and bytes.
    puts: RefCell<Vec<(String, Vec<u8>)>>,
    /// Every data call of every handle on the bucket (also one that failed):
    /// GET, PUT, DELETE, LIST.
    ops: [Cell<usize>; 4],
    /// Every `n`-th data call fails with a transport error before it
    /// reaches the store; 0: none.
    every: Cell<usize>,
    /// Every call on the lease.
    lease_calls: Cell<usize>,
    /// Every DELETE fails with a transport error; the rest answers.
    fail_delete: Cell<bool>,
}
/// The kinds of data call ([`Faults::ops`]).
const GET: usize = 0;
const PUT: usize = 1;
const DELETE: usize = 2;
const LIST: usize = 3;
impl Faults {
    /// The PUTs tried since `mark` whose key contains `needle`.
    fn puts_since(&self, mark: usize, needle: &str) -> Vec<(String, Vec<u8>)> {
        self.puts.borrow()[mark..]
            .iter()
            .filter(|(k, _)| k.contains(needle))
            .cloned()
            .collect()
    }
    fn put_count(&self) -> usize {
        self.puts.borrow().len()
    }
    /// Every data call so far: GET, PUT, DELETE and LIST together.
    fn data_calls(&self) -> usize {
        self.ops.iter().map(Cell::get).sum()
    }
    /// The data calls so far as `[GET, PUT, DELETE, LIST]`.
    fn by_kind(&self) -> [usize; 4] {
        [GET, PUT, DELETE, LIST].map(|kind| self.ops[kind].get())
    }
}

/// The bucket of a test: a directory, with faults on command and a counter
/// of the calls of this handle.
struct Faulty {
    dir: Dir,
    faults: Rc<Faults>,
    calls: Rc<Cell<usize>>,
}
impl Faulty {
    fn new(root: &Path, faults: &Rc<Faults>) -> Self {
        Faulty {
            dir: Dir::volatile(root).unwrap(),
            faults: faults.clone(),
            calls: Rc::new(Cell::new(0)),
        }
    }
    fn call(&self, kind: usize) -> Result<(), StoreError> {
        self.calls.set(self.calls.get() + 1);
        let faults = &self.faults;
        faults.ops[kind].set(faults.ops[kind].get() + 1);
        let nth = faults.every.get();
        if faults.data_down.get() || (nth != 0 && faults.data_calls().is_multiple_of(nth)) {
            return Err(StoreError::Transport);
        }
        Ok(())
    }
    fn put_with(&mut self, key: &str, bytes: &[u8], new: bool) -> Result<(), StoreError> {
        self.faults
            .puts
            .borrow_mut()
            .push((key.into(), bytes.to_vec()));
        self.call(PUT)?;
        let hit = match self.faults.fail_put.borrow_mut().as_mut() {
            Some(f) if f.times > 0 && f.all.iter().all(|n| key.contains(n)) => {
                f.times -= 1;
                Some(f.landed)
            }
            _ => None,
        };
        if hit == Some(false) {
            return Err(StoreError::Transport);
        }
        if new {
            self.dir.put_new(key, bytes)?;
        } else {
            self.dir.put(key, bytes)?;
        }
        if hit == Some(true) {
            self.faults.data_down.set(true);
            return Err(StoreError::Transport);
        }
        Ok(())
    }
}
impl Store for Faulty {
    fn put(&mut self, key: &str, bytes: &[u8]) -> Result<(), StoreError> {
        self.put_with(key, bytes, false)
    }
    fn put_new(&mut self, key: &str, bytes: &[u8]) -> Result<(), StoreError> {
        self.put_with(key, bytes, true)
    }
    fn get(&mut self, key: &str, limit: usize) -> Result<Vec<u8>, StoreError> {
        self.call(GET)?;
        self.dir.get(key, limit)
    }
    fn parallel(&self) -> Parallel {
        Parallel {
            requests: 1,
            bytes: 0,
        }
    }
    fn get_all(&mut self, keys: &[(&str, usize)]) -> Result<Replies, StoreError> {
        Ok(keys.iter().map(|&(k, l)| self.get(k, l)).collect())
    }
    fn delete(&mut self, key: &str) -> Result<(), StoreError> {
        self.call(DELETE)?;
        if self.faults.fail_delete.get() {
            return Err(StoreError::Transport);
        }
        self.dir.delete(key)
    }
    fn list(&mut self, prefix: &str, limit: usize) -> Result<Vec<Object>, StoreError> {
        self.call(LIST)?;
        self.dir.list(prefix, limit)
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
/// The lease over [`Faulty`].
struct FaultyLease {
    inner: DirLease,
    faults: Rc<Faults>,
}
impl FaultyLease {
    fn call(&self) -> discovery::Result<()> {
        let calls = &self.faults.lease_calls;
        calls.set(calls.get() + 1);
        if self.faults.lease_down.get() {
            return Err(discovery::Error::Unreachable);
        }
        Ok(())
    }
}
impl Backend for FaultyLease {
    fn read(&mut self) -> discovery::Result<(LeaseState, String)> {
        self.call()?;
        self.inner.read()
    }
    fn write(&mut self, prev: &str, state: &LeaseState) -> discovery::Result<String> {
        self.call()?;
        self.inner.write(prev, state)
    }
    fn delete(&mut self, _: &str) -> discovery::Result {
        panic!("a lease is never deleted");
    }
}
impl Bucket for Faulty {
    type Lease<'l> = FaultyLease;
    fn lease<'l>(&'l mut self, key: &'l str, ttl_ms: u64) -> Result<FaultyLease, StoreError> {
        Ok(FaultyLease {
            inner: self.dir.lease(key, ttl_ms)?,
            faults: self.faults.clone(),
        })
    }
    fn identity(&self) -> (String, String) {
        self.dir.identity()
    }
}

/// A host directory with the test clock as its wall clock: the VFS and the
/// pump measure the write deadline of the lease on the clock of their storage.
struct Local(replica_sqlite::host::Dir);
impl Local {
    fn volatile(path: impl AsRef<Path>) -> replica_sqlite::Result<Self> {
        replica_sqlite::host::Dir::volatile(path).map(Local)
    }
}
impl Storage for Local {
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
    fn remove(&mut self, name: &CStr, sync_directory: bool) -> replica_sqlite::Result {
        self.0.remove(name, sync_directory)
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
        Ok(millis())
    }
    fn monotonic_millis(&mut self) -> replica_sqlite::Result<u64> {
        Ok(u64::try_from(millis()).unwrap_or(0))
    }
}

/// The lease task of a test: it owns the lease of one claim and renews it
/// when the scenario says so. Nobody else touches the lease.
struct Keeper {
    lease: Lease,
    backend: FaultyLease,
}
impl Keeper {
    /// One renewal, now.
    fn renew(&mut self) -> Phase {
        let now = group::time_at(millis()).unwrap();
        self.lease.renew(&mut self.backend, now, mono())
    }
    /// `ms` of time with the lease task at work: a renewal every sixth term.
    fn pass(&mut self, ms: i64) {
        let every = i64::try_from(self.lease.every_ms()).unwrap();
        let mut left = ms;
        while left > 0 {
            let step = left.min(every);
            advance(step);
            left -= step;
            self.renew();
        }
    }
    fn token(&self) -> u64 {
        self.lease.generation()
    }
}

/// A test: a directory, the bucket in it, the clock at now. Holds the lock
/// on SQLite and the clock for as long as it lives.
struct Bed {
    root: PathBuf,
    faults: Rc<Faults>,
    /// The term of the lease (ms) and the publish interval (s) of this test.
    ttl: Cell<u64>,
    interval: Cell<u32>,
    _sqlite: MutexGuard<'static, ()>,
}
impl Bed {
    fn new(name: &str) -> Self {
        let sqlite = SQLITE
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let now = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_millis();
        CLOCK.store(i64::try_from(now).unwrap(), SeqCst);
        let root =
            std::env::temp_dir().join(format!("replica-group-{name}-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&root);
        Bed {
            root,
            faults: Rc::new(Faults::default()),
            ttl: Cell::new(TTL),
            interval: Cell::new(15),
            _sqlite: sqlite,
        }
    }
    fn bucket(&self) -> Faulty {
        Faulty::new(&self.root.join("bucket"), &self.faults)
    }
    fn local(&self, node: &str) -> Local {
        Local::volatile(self.root.join(node).join("demo")).unwrap()
    }
    fn config(&self) -> Config {
        Config {
            prefix: "replica".into(),
            domain: "demo".into(),
            ttl_ms: self.ttl.get(),
            pages: 1 << 25,
            interval: self.interval.get(),
            compress: true,
        }
    }
    /// Claims the lease of the domain for `node`; `None`: another holds it.
    fn claim(&self, node: &str) -> Option<Keeper> {
        let key = self.config().lease_key();
        let now = group::time_at(millis()).unwrap();
        let ttl = self.ttl.get();
        let mut backend = self.bucket().lease(&key, ttl).unwrap();
        match writer::claim(&mut self.local(node), &mut backend, node, ttl, now, mono()).unwrap() {
            Role::Writer(lease) => Some(Keeper { lease, backend }),
            Role::Reader { .. } => None,
        }
    }
    /// The keys in the bucket under `prefix`.
    fn keys(&self, prefix: &str) -> Vec<String> {
        let found = self.bucket().dir.list(prefix, 1000).unwrap();
        found.into_iter().map(|o| o.key).collect()
    }
    /// Is `key` in the bucket?
    fn stored(&self, key: &str) -> bool {
        match self.bucket().dir.get(key, 1 << 20) {
            Ok(_) => true,
            Err(StoreError::Missing) => false,
            Err(e) => panic!("{key}: {e:?}"),
        }
    }
}
impl Drop for Bed {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.root);
    }
}

/// Checks a restored scratch database with real SQLite.
fn checker<'e, 'a, E: Storage>(
    engine: &'e Engine<'a, E>,
) -> impl Fn(&mut Local, &Name) -> replica_core::Result + 'e {
    move |b: &mut Local, name: &Name| {
        let mut conn = engine.open_with(name.cstr()?, b)?;
        let mut s = conn.prepare(c"PRAGMA quick_check")?;
        let ok = s.step()? && s.column(0)? == Value::Text("ok");
        if ok { Ok(()) } else { Err(Error::Corrupt) }
    }
}

fn exec<B: Storage>(db: &mut Connection<'_, '_, B>, sql: &str) {
    db.execute(&CString::new(sql).unwrap()).unwrap();
}
fn try_exec<B: Storage>(db: &mut Connection<'_, '_, B>, sql: &str) -> replica_sqlite::Result {
    db.execute(&CString::new(sql).unwrap())
}
fn count<B: Storage>(db: &mut Connection<'_, '_, B>, sql: &str) -> i64 {
    let sql = CString::new(sql).unwrap();
    let mut s = db.prepare(&sql).unwrap();
    assert!(s.step().unwrap());
    match s.column(0).unwrap() {
        Value::Integer(n) => n,
        v => panic!("{v:?}"),
    }
}

/// An engine on RAM; every database opens with its own storage.
fn engine<'a>(heap: &'a mut [u64], memory: &'a mut Memory<'a, 1>) -> Engine<'a, Memory<'a, 1>> {
    // SAFETY: One engine at a time in this binary (the lock of `Bed`), never from another thread.
    unsafe { Engine::initialize(heap, memory) }.unwrap()
}
/// `$engine`: the SQLite engine of a test (declare it after the [`Bed`]).
macro_rules! sqlite {
    ($engine:ident) => {
        let (mut heap, mut slot) = (vec![0_u64; 4 << 20], vec![0_u8; 1 << 16]);
        let mut memory = Memory::new([Slot::new(&mut slot)], 0, 1);
        let $engine = engine(&mut heap, &mut memory);
    };
}

/// The data lane on command of the test: a job in the queue is a publication
/// (or a maintenance round) on its way.
struct Lanes {
    data: RefCell<VecDeque<Job>>,
    side: RefCell<Side>,
    /// Jobs that ran.
    ran: Cell<usize>,
}
/// The side of the lane: its own handles on the local directories and the bucket.
struct Side {
    local: PathBuf,
    bucket: Faulty,
}
impl LaneSide for Side {
    fn files(
        &mut self,
        domain: &str,
        f: &mut dyn FnMut(&mut dyn Storage, &mut dyn LaneStore),
    ) -> replica_core::Result {
        let mut dir = Local::volatile(self.local.join(domain))?;
        f(&mut dir, &mut self.bucket);
        Ok(())
    }
    fn lease(
        &mut self,
        key: &str,
        ttl_ms: u64,
        f: &mut dyn FnMut(&mut dyn Backend),
    ) -> Result<(), StoreError> {
        let mut lease = self.bucket.lease(key, ttl_ms)?;
        f(&mut lease);
        Ok(())
    }
}
impl Lanes {
    /// The lane of `node` on the bucket of `bed`.
    fn of(bed: &Bed, node: &str) -> Self {
        Lanes {
            data: RefCell::new(VecDeque::new()),
            side: RefCell::new(Side {
                local: bed.root.join(node),
                bucket: bed.bucket(),
            }),
            ran: Cell::new(0),
        }
    }
    fn queued(&self) -> usize {
        self.data.borrow().len()
    }
    fn run_all(&self) {
        loop {
            let job = self.data.borrow_mut().pop_front();
            let Some(job) = job else { break };
            job.run(&mut *self.side.borrow_mut());
            self.ran.set(self.ran.get() + 1);
        }
    }
}
impl Offload for Lanes {
    fn push(&self, job: Job) {
        self.data.borrow_mut().push_back(job);
    }
    fn settle(&self, _ms: u64) -> bool {
        self.run_all();
        true
    }
}

type TestGroup<'h> = Group<'h, Local, Faulty>;

/// The group of the claim of `keeper` with its data lane `lanes`, and the
/// counter of the store calls of the owner.
fn group_of<'h>(
    bed: &Bed,
    keeper: &Keeper,
    lines: &Lines,
    lanes: &'h dyn Offload,
) -> (TestGroup<'h>, Rc<Cell<usize>>) {
    let bucket = bed.bucket();
    let calls = bucket.calls.clone();
    let group = Group::new(
        bed.config(),
        Rc::new(RefCell::new(bucket)),
        keeper.lease.right(),
        millis,
        mono,
        Box::new(lines.clone()),
        lanes,
    );
    (group, calls)
}

/// A rest moment, measured: the owner calls its store in none of them.
fn rest(group: &TestGroup<'_>, calls: &Cell<usize>) -> replica_core::Result {
    let n = calls.get();
    let out = group.rest();
    assert_eq!(
        calls.get(),
        n,
        "the owner called the store in a rest moment"
    );
    out
}

/// Rest moments and runs of the lane until nothing is on its way.
fn drain(group: &TestGroup<'_>, lanes: &Lanes, calls: &Cell<usize>) {
    for _ in 0..8 {
        rest(group, calls).unwrap();
        if lanes.queued() == 0 {
            return;
        }
        lanes.run_all();
    }
    panic!("the data lane never came to rest");
}

/// One connection on `file` of `node` that runs `sql` and closes.
fn write<E: Storage>(
    engine: &Engine<'_, E>,
    bed: &Bed,
    group: &TestGroup<'_>,
    node: &str,
    file: &str,
    sql: &str,
) {
    let mut handle = bed.local(node);
    let mut vfs = group.vfs(file, &mut handle).unwrap();
    let path = CString::new(file).unwrap();
    let mut db = engine.open_with(&path, &mut vfs).unwrap();
    exec(&mut db, sql);
}

/// Opens `file` on `node` as a host does in a life that does not follow its
/// volume's previous one, in its open job: the five rules for a local file
/// (`Group::settle`), the one restore in steps when the store wins or the
/// file is not local (`Restoring`, `install`, with `verify`), then
/// `Group::open_local`; `Group::create` when nobody has it. `true`: restored.
fn open(
    group: &TestGroup<'_>,
    bed: &Bed,
    node: &str,
    file: &str,
    verify: &dyn Fn(&mut Local, &Name) -> replica_core::Result,
) -> replica_core::Result<bool> {
    if group.has(file) {
        return Ok(false);
    }
    let mut dir = bed.local(node);
    let path = CString::new(file).unwrap();
    if dir.exists(&path)? && group.settle(file, bed.local(node))? {
        group.open_local(file, dir)?;
        return Ok(false);
    }
    let config = group.replica_config(file)?;
    let options = Replica::options(&config, group::time_at(millis())?);
    let mut bucket = bed.bucket();
    let Some(mut restoring) = Restoring::begin(&mut dir, &mut bucket, &options)? else {
        group.create(file, dir)?;
        return Ok(false);
    };
    while restoring.step(&mut dir, &mut bucket, usize::MAX)? {}
    restoring.seal(&mut dir, &options)?;
    if !prepare::install(&mut dir, &options, |b, name| verify(b, name))? {
        return Err(Error::State);
    }
    group.open_local(file, dir)?;
    Ok(true)
}

/// The number `sql` gives on `file` as the holder `keeper` on the empty node
/// `node` restores it from the bucket.
fn restored<E: Storage>(
    engine: &Engine<'_, E>,
    bed: &Bed,
    keeper: &Keeper,
    node: &str,
    file: &str,
    sql: &str,
) -> i64 {
    let verify = checker(engine);
    let lanes = Lanes::of(bed, node);
    let (group, _) = group_of(bed, keeper, &Lines::default(), &lanes);
    assert!(open(&group, bed, node, file, &verify).unwrap(), "restored");
    let mut handle = bed.local(node);
    let mut vfs = group.vfs(file, &mut handle).unwrap();
    let path = CString::new(file).unwrap();
    let mut db = engine.open_with(&path, &mut vfs).unwrap();
    count(&mut db, sql)
}

const NONE: [&str; 0] = [];

#[test]
fn a_capture_on_its_way_confirms_no_later_write_and_the_owner_never_calls_the_store() {
    let bed = Bed::new("lanes");
    sqlite!(engine);
    let verify = checker(&engine);
    let lines = Lines::default();
    let lanes = Lanes::of(&bed, "a");
    let mut keeper = bed.claim("a").unwrap();
    let (group, calls) = group_of(&bed, &keeper, &lines, &lanes);
    assert!(!open(&group, &bed, "a", "main.db", &verify).unwrap());
    let mut handle = bed.local("a");
    let mut vfs = group.vfs("main.db", &mut handle).unwrap();
    let mut db = engine.open_with(c"main.db", &mut vfs).unwrap();
    let publications = group.publications().clone();
    exec(
        &mut db,
        "CREATE TABLE t(v INTEGER); INSERT INTO t VALUES (1)",
    );
    assert_eq!(group.unpublished(), ["main.db"]);
    keeper.pass(15_000);
    drain(&group, &lanes, &calls);
    assert!(lines.has("published file=main.db"), "{:?}", lines.since(0));
    assert_eq!(publications.count("main.db"), 1);
    assert!(!group.has_changes());

    // A capture begins (its publication waits on the lane), then a write comes.
    exec(&mut db, "INSERT INTO t VALUES (2)");
    keeper.pass(15_000);
    rest(&group, &calls).unwrap();
    assert_eq!(lanes.queued(), 1, "a capture is on its way");
    exec(&mut db, "INSERT INTO t VALUES (3)");
    let begun = publications.begun("main.db");
    let before = publications.count("main.db");
    lanes.run_all();
    // SQL writes on while the outcome waits for the next rest moment.
    exec(&mut db, "INSERT INTO t VALUES (4)");
    let n = lines.len();
    rest(&group, &calls).unwrap();
    assert!(lines.since(n).iter().any(|l| l == "published file=main.db"));
    let after = publications.count("main.db");
    assert!(
        after > before,
        "the publication counts ({before} -> {after})"
    );
    assert!(
        after <= begun,
        "a capture from before the write does not confirm it: {after}, begun at the write {begun}"
    );
    assert_eq!(group.unpublished(), ["main.db"]);
    // The next capture holds the write.
    keeper.pass(15_000);
    drain(&group, &lanes, &calls);
    let last = publications.count("main.db");
    assert!(last > begun, "count {last}, begun at the write {begun}");
    assert!(!group.has_changes());

    // Minutes of work: publications and maintenance rounds share the lane
    // (a round confirms the lease in the store before it deletes anything).
    for v in 5..11 {
        keeper.pass(15_000);
        exec(&mut db, &format!("INSERT INTO t VALUES ({v})"));
        drain(&group, &lanes, &calls);
    }
    assert!(
        lanes.ran.get() as u64 > publications.begun("main.db"),
        "maintenance ran on the lane"
    );
    assert!(
        !lines.has("failed") && !lines.has("retry"),
        "{:?}",
        lines.since(0)
    );
    drop(db);
    drop(vfs);
    assert_eq!(group.flush().unwrap(), NONE);
    assert!(!group.has_changes());
}

/// The store refuses the manifests of one database for a while. That
/// database is retried on its own backoff, every time with the same manifest
/// key and bytes; the other database publishes meanwhile.
#[test]
fn an_outage_is_retried_per_database_with_the_same_manifest() {
    let bed = Bed::new("outage");
    sqlite!(engine);
    let verify = checker(&engine);
    let lines = Lines::default();
    let lanes = Lanes::of(&bed, "a");
    let mut keeper = bed.claim("a").unwrap();
    let (group, calls) = group_of(&bed, &keeper, &lines, &lanes);
    for file in ["main.db", "2026.db"] {
        assert!(!open(&group, &bed, "a", file, &verify).unwrap());
        write(
            &engine,
            &bed,
            &group,
            "a",
            file,
            "CREATE TABLE t(v INTEGER); INSERT INTO t VALUES (1)",
        );
    }
    keeper.pass(15_000);
    drain(&group, &lanes, &calls);
    assert_eq!(group.unpublished(), NONE, "{:?}", lines.since(0));

    *bed.faults.fail_put.borrow_mut() = Some(FailPut {
        all: &["/main.db/", "/L0/"],
        times: usize::MAX,
        landed: false,
    });
    for file in ["main.db", "2026.db"] {
        write(&engine, &bed, &group, "a", file, "INSERT INTO t VALUES (2)");
    }
    let (n, mark) = (lines.len(), bed.faults.put_count());
    let published = group.publications().count("main.db");
    keeper.pass(15_000);
    for second in 0..20 {
        keeper.pass(1_000);
        if second == 2 {
            write(
                &engine,
                &bed,
                &group,
                "a",
                "2026.db",
                "INSERT INTO t VALUES (3)",
            );
        }
        rest(&group, &calls).unwrap();
        lanes.run_all();
        assert!(matches!(group.phase(), Phase::Valid(_)));
    }
    let since = lines.since(n);
    let retries: Vec<&String> = since.iter().filter(|l| l.starts_with("retry")).collect();
    // A backoff of its own: 1 s, doubled, at most half the term (the publish
    // interval): a store that does not answer costs no more attempts than
    // one that does.
    for (i, next) in [1000, 2000, 4000, 8000].into_iter().enumerate() {
        assert_eq!(
            *retries[i],
            format!(
                "retry file=main.db step=publish error=Object(Transport) retry={} next_ms={next}",
                i + 1
            ),
            "{since:?}"
        );
    }
    assert!(retries.iter().all(|l| l.contains("file=main.db")));
    assert!(!since.iter().any(|l| l == "published file=main.db"));
    assert_eq!(group.publications().count("main.db"), published);
    // The other database is not held up: both its writes are published.
    assert_eq!(
        since
            .iter()
            .filter(|l| *l == "published file=2026.db")
            .count(),
        2,
        "{since:?}"
    );
    assert_eq!(group.unpublished(), ["main.db"]);
    // Every attempt is the same manifest: one key, the same bytes.
    let manifests = bed.faults.puts_since(mark, "/main.db/");
    let manifests: Vec<_> = manifests
        .iter()
        .filter(|(k, _)| k.contains("/L0/"))
        .collect();
    // (The outcome of the last attempt may not have been taken back yet.)
    assert!(
        manifests.len() == retries.len() || manifests.len() == retries.len() + 1,
        "{} attempts, {} retries",
        manifests.len(),
        retries.len()
    );
    assert!(manifests.len() >= 4);
    assert!(manifests.iter().all(|m| *m == manifests[0]));

    // The store takes it again: the same manifest lands, at the latest
    // after the longest backoff.
    *bed.faults.fail_put.borrow_mut() = None;
    for _ in 0..2 {
        // (The first turn may only take back the attempt that was on its way.)
        keeper.pass(15_000);
        drain(&group, &lanes, &calls);
    }
    assert!(lines.since(n).iter().any(|l| l == "published file=main.db"));
    assert!(group.publications().count("main.db") > published);
    let again = bed.faults.puts_since(mark, "/main.db/");
    let again: Vec<_> = again.iter().filter(|(k, _)| k.contains("/L0/")).collect();
    assert!(again.iter().all(|m| *m == manifests[0]), "one manifest");
    assert_eq!(group.flush().unwrap(), NONE);
    assert!(!lines.has("failed"), "{:?}", lines.since(0));
}

/// A manifest PUT that fails once (it never landed, or it landed and its
/// reply was lost while the store went away) is sent again with the same key
/// and the same bytes: whichever of the two the store keeps, a restore reads
/// one manifest on that sequence. A successor restores every row.
#[test]
fn a_manifest_put_that_fails_once_is_put_again_with_the_same_key_and_bytes() {
    for (name, landed) in [("manifest-failed", false), ("manifest-reply-lost", true)] {
        let bed = Bed::new(name);
        sqlite!(engine);
        let verify = checker(&engine);
        let lines = Lines::default();
        let lanes = Lanes::of(&bed, "a");
        let mut keeper = bed.claim("a").unwrap();
        let (group, calls) = group_of(&bed, &keeper, &lines, &lanes);
        assert!(!open(&group, &bed, "a", "main.db", &verify).unwrap());
        let sql = "CREATE TABLE t(v INTEGER); INSERT INTO t VALUES (1)";
        write(&engine, &bed, &group, "a", "main.db", sql);
        keeper.pass(15_000);
        drain(&group, &lanes, &calls);
        assert!(lines.has("published file=main.db"), "{:?}", lines.since(0));

        // The next capture: the PUT of its manifest fails.
        write(
            &engine,
            &bed,
            &group,
            "a",
            "main.db",
            "INSERT INTO t VALUES (2)",
        );
        keeper.pass(15_000);
        let (n, mark) = (lines.len(), bed.faults.put_count());
        *bed.faults.fail_put.borrow_mut() = Some(FailPut {
            all: &["/L0/"],
            times: 1,
            landed,
        });
        rest(&group, &calls).unwrap();
        let capture = group.publications().begun("main.db");
        lanes.run_all();
        assert_eq!(bed.faults.data_down.replace(false), landed);
        rest(&group, &calls).unwrap();
        assert_eq!(
            lines.since(n),
            ["retry file=main.db step=publish error=Object(Transport) retry=1 next_ms=1000"]
        );
        assert!(group.publications().count("main.db") < capture);
        assert_eq!(lanes.queued(), 0, "the backoff of this database");
        // SQL writes on; the same intent goes again after the backoff.
        write(
            &engine,
            &bed,
            &group,
            "a",
            "main.db",
            "INSERT INTO t VALUES (3)",
        );
        keeper.pass(1_000);
        drain(&group, &lanes, &calls);
        assert!(lines.since(n).iter().any(|l| l == "published file=main.db"));
        assert_eq!(group.publications().count("main.db"), capture);
        let manifests = bed.faults.puts_since(mark, "/L0/");
        assert_eq!(manifests.len(), 2, "{:?}", lines.since(n));
        assert_eq!(manifests[0].0, manifests[1].0, "the same manifest key");
        assert!(manifests[0].1 == manifests[1].1, "the same manifest bytes");
        assert_eq!(group.unpublished(), ["main.db"], "the write of after");

        assert_eq!(group.flush().unwrap(), NONE);
        assert!(!lines.has("failed"), "{:?}", lines.since(0));
        group.close();
        advance(TERM);
        let b = bed.claim("b").expect("the term is over");
        let rows = restored(&engine, &bed, &b, "b", "main.db", "SELECT count(*) FROM t");
        assert_eq!(rows, 3);
    }
}

/// A flush says what it did not publish: with the store away the names of
/// the databases, with the store back nothing.
#[test]
fn a_flush_reports_what_is_not_published() {
    let bed = Bed::new("flush");
    sqlite!(engine);
    let verify = checker(&engine);
    let lines = Lines::default();
    let lanes = Lanes::of(&bed, "a");
    let keeper = bed.claim("a").unwrap();
    let (group, _) = group_of(&bed, &keeper, &lines, &lanes);
    for file in ["main.db", "2026.db"] {
        assert!(!open(&group, &bed, "a", file, &verify).unwrap());
        let sql = "CREATE TABLE t(v INTEGER); INSERT INTO t VALUES (1)";
        write(&engine, &bed, &group, "a", file, sql);
    }
    assert_eq!(group.unpublished(), ["main.db", "2026.db"]);
    assert_eq!(group.flush().unwrap(), NONE);
    assert_eq!(group.unpublished(), NONE);
    let n = lines.len();

    bed.faults.data_down.set(true);
    write(
        &engine,
        &bed,
        &group,
        "a",
        "2026.db",
        "INSERT INTO t VALUES (2)",
    );
    let at = millis();
    assert_eq!(group.flush().unwrap(), ["2026.db"]);
    assert_eq!(millis(), at);
    assert_eq!(group.unpublished(), ["2026.db"]);
    assert!(
        lines.has("retry file=2026.db step=publish error=Object(Transport)"),
        "{:?}",
        lines.since(n)
    );
    assert!(!lines.since(n).iter().any(|l| l.starts_with("published")));
    write(
        &engine,
        &bed,
        &group,
        "a",
        "main.db",
        "INSERT INTO t VALUES (2)",
    );
    assert_eq!(group.flush().unwrap(), ["main.db", "2026.db"]);

    bed.faults.data_down.set(false);
    assert_eq!(group.flush().unwrap(), NONE);
    for file in ["main.db", "2026.db"] {
        let line = format!("published file={file}");
        assert!(lines.since(n).contains(&line), "{:?}", lines.since(n));
    }
    assert!(!group.has_changes());
    assert!(!lines.has("failed"), "{:?}", lines.since(0));
}

/// Local work before the lane starts waiting consumes the same deadline.
#[test]
fn one_flush_deadline() {
    struct Busy;
    impl Offload for Busy {
        fn push(&self, _job: Job) {
            // Time already spent when the job reaches the queue.
            advance(1_200);
        }
        fn settle(&self, ms: u64) -> bool {
            advance(i64::try_from(ms).unwrap());
            false
        }
    }
    let bed = Bed::new("one-deadline");
    sqlite!(engine);
    let lines = Lines::default();
    let keeper = bed.claim("a").unwrap();
    let (group, _) = group_of(&bed, &keeper, &lines, &Busy);
    group.create("main.db", bed.local("a")).unwrap();
    write(
        &engine,
        &bed,
        &group,
        "a",
        "main.db",
        "CREATE TABLE t(v INTEGER)",
    );
    let before = mono();
    assert_eq!(group.flush().unwrap(), ["main.db"]);
    assert_eq!(mono() - before, group::SETTLE_MS);
}

/// The lease store stops answering: the right runs out on its own deadline.
/// From then on no transaction begins (one in flight finishes), reads go on,
/// the pump puts nothing and the owner pushes nothing. When a renewal lands,
/// also after the whole term, everything resumes with the same token.
#[test]
fn past_the_write_deadline_writes_wait_and_resume_with_the_same_token() {
    let bed = Bed::new("unconfirmed");
    sqlite!(engine);
    let verify = checker(&engine);
    let lines = Lines::default();
    let lanes = Lanes::of(&bed, "a");
    let mut keeper = bed.claim("a").unwrap();
    let token = keeper.token();
    let (group, calls) = group_of(&bed, &keeper, &lines, &lanes);
    assert!(!open(&group, &bed, "a", "main.db", &verify).unwrap());
    let mut handle = bed.local("a");
    let mut vfs = group.vfs("main.db", &mut handle).unwrap();
    let mut db = engine.open_with(c"main.db", &mut vfs).unwrap();
    exec(
        &mut db,
        "CREATE TABLE t(v INTEGER); INSERT INTO t VALUES (1)",
    );
    keeper.pass(15_000);
    drain(&group, &lanes, &calls);
    assert!(lines.has("published file=main.db"), "{:?}", lines.since(0));

    // A capture is taken; its publication waits on the lane.
    exec(&mut db, "INSERT INTO t VALUES (2)");
    keeper.pass(15_000);
    rest(&group, &calls).unwrap();
    assert_eq!(lanes.queued(), 1);
    // The lease store stops answering while a transaction is open.
    bed.faults.lease_down.set(true);
    exec(&mut db, "BEGIN; INSERT INTO t VALUES (3)");
    let mut phases = Vec::new();
    for _ in 0..7 {
        advance(5_000);
        phases.push(matches!(keeper.renew(), Phase::Valid(_)));
    }
    // Two thirds of the term after the last confirmed renewal.
    assert_eq!(phases, [true, true, true, false, false, false, false]);
    assert_eq!(group.phase(), Phase::Unconfirmed);
    assert!(!group.right().is_lost());

    // The transaction in flight finishes; a new one does not begin.
    exec(&mut db, "INSERT INTO t VALUES (4); COMMIT");
    let e = try_exec(&mut db, "INSERT INTO t VALUES (5)").unwrap_err();
    assert_eq!(e.code & 0xff, replica_sqlite::Error::READONLY.code);
    assert_eq!(count(&mut db, "SELECT count(*) FROM t"), 4, "reads go on");
    // The pump gets to the publication: it puts nothing.
    let (n, mark) = (lines.len(), bed.faults.put_count());
    lanes.run_all();
    assert_eq!(bed.faults.put_count(), mark, "a PUT without the right");
    // The owner rests: that is not the end, and it pushes nothing new.
    for _ in 0..3 {
        rest(&group, &calls).unwrap();
        assert_eq!(lanes.queued(), 0, "nothing begins while unconfirmed");
        advance(5_000);
    }
    assert_eq!(
        lines.since(n),
        ["retry file=main.db step=publish error=LeaseLost retry=1 next_ms=1000"]
    );
    assert_eq!(group.unpublished(), ["main.db"]);

    // The store answers: nobody wrote the lease since, so it is ours again.
    bed.faults.lease_down.set(false);
    assert!(matches!(keeper.renew(), Phase::Valid(_)));
    assert!(matches!(group.phase(), Phase::Valid(_)));
    assert_eq!(group.right().token(), token);
    exec(&mut db, "INSERT INTO t VALUES (5)");
    drain(&group, &lanes, &calls);
    assert!(lines.since(n).iter().any(|l| l == "published file=main.db"));
    keeper.pass(15_000);
    drain(&group, &lanes, &calls);
    drop(db);
    drop(vfs);
    assert_eq!(group.flush().unwrap(), NONE);
    assert!(!lines.has("failed"), "{:?}", lines.since(0));
    group.close();
    advance(TERM);
    let b = bed.claim("b").expect("the term is over");
    assert_eq!(b.token(), token + 1);
    let rows = restored(&engine, &bed, &b, "b", "main.db", "SELECT count(*) FROM t");
    assert_eq!(rows, 5);
}

/// The lease task hangs longer than the term and another node claims. Until
/// a renewal says so the group only waits; then the right is lost for good:
/// `rest` and `flush` say so, a publication still on the lane puts nothing,
/// and the other node restores the last backup.
#[test]
fn a_lease_lost_to_another_holder_ends_the_group_and_nothing_is_published_after() {
    let bed = Bed::new("lost");
    sqlite!(engine);
    let verify = checker(&engine);
    let lines = Lines::default();
    let lanes = Lanes::of(&bed, "a");
    let mut keeper = bed.claim("a").unwrap();
    let token = keeper.token();
    let (group, calls) = group_of(&bed, &keeper, &lines, &lanes);
    assert!(!open(&group, &bed, "a", "main.db", &verify).unwrap());
    let mut handle = bed.local("a");
    let mut vfs = group.vfs("main.db", &mut handle).unwrap();
    let mut db = engine.open_with(c"main.db", &mut vfs).unwrap();
    exec(
        &mut db,
        "CREATE TABLE t(v INTEGER); INSERT INTO t VALUES (1)",
    );
    keeper.pass(15_000);
    drain(&group, &lanes, &calls);
    assert!(lines.has("published file=main.db"), "{:?}", lines.since(0));
    // A capture is taken; its publication waits on the lane.
    exec(&mut db, "INSERT INTO t VALUES (2)");
    keeper.pass(15_000);
    rest(&group, &calls).unwrap();
    assert_eq!(lanes.queued(), 1);

    assert!(bed.claim("b").is_none(), "one writer within the term");
    advance(TERM);
    assert_eq!(group.phase(), Phase::Unconfirmed);
    let b = bed.claim("b").expect("the term is over");
    assert_eq!(b.token(), token + 1);
    // Nobody told the group yet: it waits, as in any outage.
    assert_eq!(rest(&group, &calls), Ok(()));
    let e = try_exec(&mut db, "INSERT INTO t VALUES (3)").unwrap_err();
    assert_eq!(e.code & 0xff, replica_sqlite::Error::READONLY.code);

    // The renewal finds the other holder.
    assert_eq!(keeper.renew(), Phase::Lost);
    assert_eq!(group.phase(), Phase::Lost);
    assert!(group.right().is_lost());
    assert_eq!(rest(&group, &calls), Err(Error::LeaseLost));
    assert_eq!(group.flush(), Err(Error::LeaseLost));
    let (n, mark) = (lines.len(), bed.faults.put_count());
    lanes.run_all();
    assert_eq!(bed.faults.put_count(), mark, "a PUT under a lost lease");
    assert_eq!(rest(&group, &calls), Err(Error::LeaseLost));
    assert_eq!(lines.since(n), NONE);
    let e = try_exec(&mut db, "INSERT INTO t VALUES (3)").unwrap_err();
    assert_eq!(e.code & 0xff, replica_sqlite::Error::READONLY.code);
    assert_eq!(count(&mut db, "SELECT count(*) FROM t"), 2, "reads go on");
    // Lost is for good, also when the lease task tries again.
    assert_eq!(keeper.renew(), Phase::Lost);
    assert_eq!(rest(&group, &calls), Err(Error::LeaseLost));

    // The other node gets the last backup: the write that never left is lost.
    let rows = restored(&engine, &bed, &b, "b", "main.db", "SELECT count(*) FROM t");
    assert_eq!(rows, 1);
}

#[test]
fn two_databases_are_restored_on_another_node_after_a_close() {
    let bed = Bed::new("restore");
    sqlite!(engine);
    let verify = checker(&engine);
    // A: a main.db of several segments and a small 2026.db, published.
    let token = {
        let lanes = Lanes::of(&bed, "a");
        let keeper = bed.claim("a").unwrap();
        let (group, _) = group_of(&bed, &keeper, &Lines::default(), &lanes);
        for (file, sql) in [
            (
                "main.db",
                "CREATE TABLE t(b BLOB);
                 WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM n WHERE i < 160)
                 INSERT INTO t SELECT randomblob(65536) FROM n;",
            ),
            (
                "2026.db",
                "CREATE TABLE t(v INTEGER); INSERT INTO t VALUES (26)",
            ),
        ] {
            assert!(!open(&group, &bed, "a", file, &verify).unwrap());
            write(&engine, &bed, &group, "a", file, sql);
        }
        assert_eq!(group.flush().unwrap(), NONE);
        group.close();
        keeper.token()
    };
    // B: nothing local. The lease of A is not released: it runs out.
    assert!(bed.claim("b").is_none(), "within the term of A");
    advance(TERM);
    let lines = Lines::default();
    let lanes = Lanes::of(&bed, "b");
    let keeper = bed.claim("b").expect("the term is over");
    assert_eq!(keeper.token(), token + 1);
    let (group, _) = group_of(&bed, &keeper, &lines, &lanes);
    for (file, sql, want) in [
        ("main.db", "SELECT count(*) FROM t", 160),
        ("2026.db", "SELECT sum(v) FROM t", 26),
    ] {
        assert!(
            open(&group, &bed, "b", file, &verify).unwrap(),
            "{file}: {:?}",
            lines.since(0)
        );
        let mut handle = bed.local("b");
        let mut vfs = group.vfs(file, &mut handle).unwrap();
        let path = CString::new(file).unwrap();
        let mut db = engine.open_with(&path, &mut vfs).unwrap();
        assert_eq!(count(&mut db, sql), want);
    }
    assert!(!group.has_changes(), "restored is published");
    assert_eq!(lines.since(0), NONE);
}

/// A life that follows the previous life of its volume (the lease generation
/// the claim found is the local token) opens every file without one store
/// call, also while the store is down, and also a file that is new.
#[test]
fn a_life_that_follows_the_previous_one_opens_without_the_store() {
    let bed = Bed::new("local");
    sqlite!(engine);
    let verify = checker(&engine);
    {
        let lanes = Lanes::of(&bed, "a");
        let keeper = bed.claim("a").unwrap();
        assert!(
            !writer::take_over(&mut bed.local("a"), &keeper.lease).unwrap(),
            "an empty volume follows nothing"
        );
        let (group, _) = group_of(&bed, &keeper, &Lines::default(), &lanes);
        assert!(!open(&group, &bed, "a", "main.db", &verify).unwrap());
        // Every local file is compared with the store: the volume is ours.
        writer::settled(&mut bed.local("a"), group.right()).unwrap();
        let sql = "CREATE TABLE t(v INTEGER); INSERT INTO t VALUES (1)";
        write(&engine, &bed, &group, "a", "main.db", sql);
        assert_eq!(group.flush().unwrap(), NONE);
        // One more row that is not published before the close.
        bed.faults.data_down.set(true);
        write(
            &engine,
            &bed,
            &group,
            "a",
            "main.db",
            "INSERT INTO t VALUES (2)",
        );
        assert_eq!(group.flush().unwrap(), ["main.db"]);
        group.close();
    }
    advance(TERM);
    let lines = Lines::default();
    let lanes = Lanes::of(&bed, "a");
    let keeper = bed.claim("a").expect("the term is over");
    assert!(writer::take_over(&mut bed.local("a"), &keeper.lease).unwrap());
    let (group, calls) = group_of(&bed, &keeper, &lines, &lanes);
    // The store is still down.
    let puts = bed.faults.put_count();
    assert_eq!(
        group.open_local("main.db", bed.local("a")).unwrap(),
        Reason::Continued
    );
    // A file that is not there is never made by `open_local`; the host says
    // that the store does not have it either.
    group.create("2026.db", bed.local("a")).unwrap();
    assert_eq!(calls.get(), 0, "the owner called the store");
    assert_eq!(bed.faults.put_count(), puts);
    assert_eq!(lanes.queued(), 0);
    assert_eq!(lines.since(0), NONE);
    {
        let mut handle = bed.local("a");
        let mut vfs = group.vfs("main.db", &mut handle).unwrap();
        let mut db = engine.open_with(c"main.db", &mut vfs).unwrap();
        assert_eq!(count(&mut db, "SELECT count(*) FROM t"), 2);
    }
    assert!(group.unpublished().contains(&"main.db".to_string()));
    let sql = "CREATE TABLE t(v INTEGER); INSERT INTO t VALUES (26)";
    write(&engine, &bed, &group, "a", "2026.db", sql);
    // The store answers again: the row of the previous life goes out, and
    // the new file with it.
    bed.faults.data_down.set(false);
    assert_eq!(group.flush().unwrap(), NONE);
    assert_eq!(calls.get(), 0, "the pump publishes, not the owner");
    group.close();
    advance(TERM);
    let keeper = bed.claim("c").expect("the term is over");
    assert_eq!(
        restored(
            &engine,
            &bed,
            &keeper,
            "c",
            "main.db",
            "SELECT count(*) FROM t"
        ),
        2
    );
    assert_eq!(
        restored(
            &engine,
            &bed,
            &keeper,
            "c",
            "2026.db",
            "SELECT sum(v) FROM t"
        ),
        26
    );
}

/// The store wins (rule 5): `settle` says so, reports the local copy that
/// goes and changes nothing; the host's restore then replaces it.
#[test]
fn a_volume_that_another_writer_passed_is_restored_and_reported() {
    let bed = Bed::new("wins");
    sqlite!(engine);
    let verify = checker(&engine);
    // A: one row published, one row that never reaches the store.
    {
        let lanes = Lanes::of(&bed, "a");
        let keeper = bed.claim("a").unwrap();
        let (group, _) = group_of(&bed, &keeper, &Lines::default(), &lanes);
        assert!(!open(&group, &bed, "a", "main.db", &verify).unwrap());
        let sql = "CREATE TABLE t(v INTEGER); INSERT INTO t VALUES (1)";
        write(&engine, &bed, &group, "a", "main.db", sql);
        assert_eq!(group.flush().unwrap(), NONE);
        bed.faults.data_down.set(true);
        write(
            &engine,
            &bed,
            &group,
            "a",
            "main.db",
            "INSERT INTO t VALUES (2)",
        );
        assert_eq!(group.flush().unwrap(), ["main.db"]);
        group.close();
        bed.faults.data_down.set(false);
    }
    // B takes over, restores and publishes its own rows.
    advance(TERM);
    {
        let lanes = Lanes::of(&bed, "b");
        let keeper = bed.claim("b").expect("the term is over");
        let (group, _) = group_of(&bed, &keeper, &Lines::default(), &lanes);
        assert!(open(&group, &bed, "b", "main.db", &verify).unwrap());
        let sql = "INSERT INTO t VALUES (10); INSERT INTO t VALUES (20)";
        write(&engine, &bed, &group, "b", "main.db", sql);
        assert_eq!(group.flush().unwrap(), NONE);
        group.close();
    }
    // A again, on its old volume.
    advance(TERM);
    let lines = Lines::default();
    let lanes = Lanes::of(&bed, "a");
    let keeper = bed.claim("a").expect("the term is over");
    assert!(!writer::take_over(&mut bed.local("a"), &keeper.lease).unwrap());
    let (group, _) = group_of(&bed, &keeper, &lines, &lanes);
    let keys = bed.keys("replica/demo/");
    assert!(!group.settle("main.db", bed.local("a")).unwrap());
    assert!(!group.has("main.db"), "settle opens nothing, whoever wins");
    // The local copy that goes is reported once here, and once by the open.
    let reported = lines.since(0);
    assert_eq!(reported, ["restored file=main.db"]);
    assert!(open(&group, &bed, "a", "main.db", &verify).unwrap());
    assert_eq!(lines.since(1), reported);
    assert_eq!(bed.keys("replica/demo/"), keys, "the open writes nothing");
    let mut handle = bed.local("a");
    let mut vfs = group.vfs("main.db", &mut handle).unwrap();
    let mut db = engine.open_with(c"main.db", &mut vfs).unwrap();
    assert_eq!(count(&mut db, "SELECT sum(v) FROM t"), 31, "the rows of B");
    assert!(!group.has_changes());
}

/// A mirror (a reader without a lease) restores fully from `current` every
/// time it opens: no marker, no tracking, nothing written to the store.
/// There is no incremental follow.
#[test]
fn a_mirror_restores_fully_every_time_it_opens() {
    let bed = Bed::new("mirror");
    sqlite!(engine);
    let verify = checker(&engine);
    let config = bed.config();
    let (endpoint, name) = bed.bucket().identity();
    let destination = config.destination(&endpoint, &name, "main.db").unwrap();
    let namespace = config.namespace("main.db");
    let mut reader = bed.bucket();
    let mut copy = bed.local("r");
    let mirror = |copy: &mut Local, reader: &mut Faulty| {
        let options = Options {
            namespace: &namespace,
            destination: &destination,
            path: Name::new("main.db").unwrap(),
            page_limit: 1 << 25,
            now: group::time_at(millis()).unwrap(),
            adopt_local: false,
        };
        let puts = bed.faults.put_count();
        let restored = prepare::mirror(copy, reader, options, |b, n| verify(b, n)).unwrap();
        assert_eq!(bed.faults.put_count(), puts, "a mirror writes nothing");
        restored
    };
    let rows = |copy: &mut Local| {
        let mut db = engine.open_read_only_with(c"main.db", copy).unwrap();
        let err = try_exec(&mut db, "INSERT INTO t VALUES (99)").unwrap_err();
        assert_eq!(err.code & 0xff, replica_sqlite::Error::READONLY.code);
        count(&mut db, "SELECT count(*) FROM t")
    };
    // The store has nothing yet: nothing changes.
    assert!(!mirror(&mut copy, &mut reader));
    assert!(!copy.exists(c"main.db").unwrap());
    let lanes = Lanes::of(&bed, "a");
    let keeper = bed.claim("a").unwrap();
    let (writer, _) = group_of(&bed, &keeper, &Lines::default(), &lanes);
    open(&writer, &bed, "a", "main.db", &verify).unwrap();
    let insert = |sql: &str| {
        write(&engine, &bed, &writer, "a", "main.db", sql);
        assert_eq!(writer.flush().unwrap(), NONE);
    };
    insert("CREATE TABLE t(v INTEGER); INSERT INTO t VALUES (1)");
    assert!(mirror(&mut copy, &mut reader));
    assert_eq!(rows(&mut copy), 1);
    // The writer publishes more: the copy stays as it is until the mirror
    // opens again, and then it has the newer rows.
    insert("INSERT INTO t VALUES (2)");
    assert_eq!(rows(&mut copy), 1);
    assert!(mirror(&mut copy, &mut reader));
    assert_eq!(rows(&mut copy), 2);
    assert!(!copy.exists(c"main.db.replica").unwrap(), "no marker");
    assert!(!copy.exists(c"main.db.replica-restoring").unwrap());
}

/// A database that SQLite only created (an attached year file, 0 bytes) has
/// nothing to publish: no error in the rest moments, a flush has nothing
/// left. After a write it is published like any other.
#[test]
fn an_empty_database_has_nothing_to_publish() {
    let bed = Bed::new("empty");
    sqlite!(engine);
    let verify = checker(&engine);
    let lines = Lines::default();
    let lanes = Lanes::of(&bed, "a");
    let mut keeper = bed.claim("a").unwrap();
    let (group, calls) = group_of(&bed, &keeper, &lines, &lanes);
    assert!(!open(&group, &bed, "a", "main.db", &verify).unwrap());
    assert!(!open(&group, &bed, "a", "2026.db", &verify).unwrap());
    {
        // As SQLite creates an attached file: empty.
        let mut local = bed.local("a");
        let id = local.open(c"2026.db", OpenFlags(0x106)).unwrap();
        local.close(id).unwrap();
        let len = std::fs::metadata(bed.root.join("a/demo/2026.db"))
            .unwrap()
            .len();
        assert_eq!(len, 0);
    }
    let sql = "CREATE TABLE t(v INTEGER); INSERT INTO t VALUES (1)";
    write(&engine, &bed, &group, "a", "main.db", sql);
    for _ in 0..4 {
        keeper.pass(15_000);
        drain(&group, &lanes, &calls);
    }
    assert!(lines.has("published file=main.db"), "{:?}", lines.since(0));
    assert!(!lines.has("2026.db"), "{:?}", lines.since(0));
    assert!(!group.has_changes(), "an empty file has nothing");
    assert_eq!(group.flush().unwrap(), NONE);

    // A write in the year file: now it is published.
    write(&engine, &bed, &group, "a", "2026.db", sql);
    assert_eq!(group.unpublished(), ["2026.db"]);
    keeper.pass(15_000);
    drain(&group, &lanes, &calls);
    assert!(lines.has("published file=2026.db"), "{:?}", lines.since(0));
    assert_eq!(group.flush().unwrap(), NONE);
    assert!(!lines.has("failed"), "{:?}", lines.since(0));
}

/// The lease object is never deleted, so the fencing token only rises: a
/// claim over an expired lease is the generation it found plus one, never 1
/// again, whoever claims.
#[test]
fn a_claim_over_an_expired_lease_raises_the_generation() {
    let bed = Bed::new("generation");
    let mut first = bed.claim("a").unwrap();
    assert_eq!(first.token(), 1);
    assert!(bed.claim("b").is_none());
    // The owner closes: it revokes its right and releases nothing.
    first.lease.right().revoke();
    assert_eq!(first.renew(), Phase::Lost);
    assert!(bed.claim("b").is_none(), "the lease stands until its term");
    advance(TERM);
    let mut second = bed.claim("b").expect("the term is over");
    assert_eq!(second.token(), 2);
    // The same node again, a new life: it waits for the term like any other.
    assert!(bed.claim("b").is_none());
    advance(TERM);
    let third = bed.claim("a").expect("the term is over");
    assert_eq!(third.token(), 3);
    assert!(matches!(
        third.lease.right().phase(millis() as u64),
        Phase::Valid(_)
    ));
    // The holder that was taken over finds out at its next renewal.
    assert_eq!(second.renew(), Phase::Lost);
    assert!(second.lease.right().is_lost());
}

/// REVIEW v3.2.9, finding 6: one database whose lane job comes back with an
/// error that is neither transport nor the lease (here: its spool is gone)
/// ended the whole flush, so a database with nothing wrong stayed
/// unpublished at the close.
///
/// Expected: the flush still publishes `2026.db`.
#[test]
fn review_a_failed_job_of_one_database_does_not_keep_the_flush_from_the_others() {
    let bed = Bed::new("review-flush");
    sqlite!(engine);
    let verify = checker(&engine);
    let lines = Lines::default();
    let lanes = Lanes::of(&bed, "a");
    let mut keeper = bed.claim("a").unwrap();
    let (group, _) = group_of(&bed, &keeper, &lines, &lanes);
    assert!(!open(&group, &bed, "a", "main.db", &verify).unwrap());
    assert!(!open(&group, &bed, "a", "2026.db", &verify).unwrap());
    {
        // As SQLite creates an attached file: empty.
        let mut local = bed.local("a");
        let id = local.open(c"2026.db", OpenFlags(0x106)).unwrap();
        local.close(id).unwrap();
    }
    let sql = "CREATE TABLE t(v INTEGER); INSERT INTO t VALUES (1)";
    write(&engine, &bed, &group, "a", "main.db", sql);
    // The capture of main.db is taken; its publication waits on the data lane.
    keeper.pass(15_000);
    group.rest().unwrap();
    assert_eq!(lanes.queued(), 1, "the publication of main.db");
    // Its spool is lost before the lane gets to it.
    std::fs::remove_file(bed.root.join("a/demo/main.db.replica-capture")).unwrap();
    // Meanwhile the year file gets its first write.
    write(
        &engine,
        &bed,
        &group,
        "a",
        "2026.db",
        "CREATE TABLE y(v INTEGER); INSERT INTO y VALUES (1)",
    );
    // The close: everything that can be published, is.
    let flushed = group.flush();
    assert!(
        lines.has("published file=2026.db"),
        "flush gave {flushed:?} and left 2026.db unpublished: {:?}",
        lines.since(0)
    );
    assert!(
        lines.has("failed file=main.db step=publish"),
        "{:?}",
        lines.since(0)
    );
    let left = flushed.unwrap();
    assert!(!left.iter().any(|f| f == "2026.db"), "{left:?}");
}

/// REVIEW v3.2.9, finding 7: closing did not stop a job that was still on a
/// lane: the old owner's manifest (and `current`) landed after the lease was
/// handed back, under the term of a successor that had restored the older
/// state.
///
/// There is no release any more. A close revokes the right, so the job that
/// runs later puts nothing; the lease stays in the store until its term, and
/// the successor's claim gets a higher generation.
#[test]
fn review_no_manifest_lands_after_the_lease_is_released() {
    let bed = Bed::new("review-release");
    sqlite!(engine);
    let verify = checker(&engine);
    let lines = Lines::default();
    let lanes = Lanes::of(&bed, "a");
    let mut keeper = bed.claim("a").unwrap();
    let token = keeper.token();
    let (group, _) = group_of(&bed, &keeper, &lines, &lanes);
    assert!(!open(&group, &bed, "a", "main.db", &verify).unwrap());
    let sql = "CREATE TABLE t(v INTEGER); INSERT INTO t VALUES (1)";
    write(&engine, &bed, &group, "a", "main.db", sql);
    // The capture is taken; its publication job waits on the data lane.
    keeper.pass(15_000);
    group.rest().unwrap();
    assert_eq!(lanes.queued(), 1, "the publication is on its way");
    let current = "replica/demo/main.db/current";
    let namespace = "replica/demo/main.db/";
    assert!(!bed.stored(current));
    assert_eq!(bed.keys(namespace), NONE);
    let mark = bed.faults.put_count();
    // The host closes; nothing is released.
    group.close();
    assert_eq!(keeper.renew(), Phase::Lost, "the lease task stops");
    // The lane gets to the old owner's job.
    advance(1_000);
    lanes.run_all();
    assert_eq!(lanes.ran.get(), 1);
    assert_eq!(
        bed.faults.put_count(),
        mark,
        "the old owner put something after it closed"
    );
    assert!(
        !bed.stored(current),
        "the old owner published after it closed"
    );
    assert_eq!(
        bed.keys(namespace),
        NONE,
        "no manifest and no part reached the store"
    );
    // A successor claims only after the term, with a higher generation.
    assert!(bed.claim("b").is_none(), "the lease stands until its term");
    advance(TERM);
    let successor = bed.claim("b").expect("the term is over");
    assert!(
        successor.token() > token,
        "the successor's token {} is not above the old owner's {token}",
        successor.token()
    );
}

/// The S3 bill of one database (KAM, "Numbers"). Deterministic: the clock
/// starts at a fixed moment, a quarter past a full hour and far from a day
/// boundary, so every run closes the same windows.
const BILL_START: i64 = 1_797_149_700_000;
/// KAM: the term of the lease (ms) and the publish interval (s).
const BILL_TTL: u64 = 300_000;
const BILL_INTERVAL: u32 = 60;
/// KAM: data calls an hour of one database that publishes every 60 s.
const STEADY_CALLS_HOUR: usize = 400;
/// KAM: data calls an hour of one database with nothing to publish.
const IDLE_CALLS_HOUR: usize = 3;
/// KAM: data calls an hour of one database against a store that fails every call.
const FAILING_CALLS_HOUR: usize = 150;
/// KAM: calls an hour on the lease of one domain.
const LEASE_CALLS_HOUR: usize = 72;
/// The publish intervals of an hour.
const HOUR: usize = 60;

/// The host of a bill test: its engine, its bed, its group and its data lane.
struct Host<'a, 'h, E: Storage> {
    engine: &'a Engine<'a, E>,
    bed: &'a Bed,
    group: &'a TestGroup<'h>,
    lanes: &'a Lanes,
    calls: &'a Cell<usize>,
}
impl<E: Storage> Host<'_, '_, E> {
    /// `steps` publish intervals of 60 s on `main.db`: a write when `writes`,
    /// then a rest moment and a turn of the data lane every 5 s, with the
    /// lease task at work (a renewal every sixth term: 50 s). Returns the
    /// rows written.
    fn intervals(&self, keeper: &mut Keeper, steps: usize, writes: bool) -> i64 {
        let every = i64::try_from(keeper.lease.every_ms()).unwrap();
        for _ in 0..steps {
            if writes {
                let sql = "INSERT INTO t VALUES (1)";
                write(self.engine, self.bed, self.group, "a", "main.db", sql);
            }
            for _ in 0..12 {
                advance(5_000);
                if (millis() - BILL_START) % every == 0 {
                    keeper.renew();
                }
                for _ in 0..2 {
                    rest(self.group, self.calls).unwrap();
                    self.lanes.run_all();
                }
            }
        }
        if writes { steps as i64 } else { 0 }
    }
}
/// A group on node `a` with an empty `main.db` (one table), at [`BILL_START`].
macro_rules! billed {
    ($bed:ident, $engine:ident, $lines:ident, $keeper:ident, $group:ident, $host:ident, $name:expr) => {
        let $bed = Bed::new($name);
        CLOCK.store(BILL_START, SeqCst);
        $bed.ttl.set(BILL_TTL);
        $bed.interval.set(BILL_INTERVAL);
        sqlite!($engine);
        let verify = checker(&$engine);
        let $lines = Lines::default();
        let lanes = Lanes::of(&$bed, "a");
        let mut $keeper = $bed.claim("a").unwrap();
        let ($group, calls) = group_of(&$bed, &$keeper, &$lines, &lanes);
        assert!(!open(&$group, &$bed, "a", "main.db", &verify).unwrap());
        write(
            &$engine,
            &$bed,
            &$group,
            "a",
            "main.db",
            "CREATE TABLE t(v INTEGER)",
        );
        let $host = Host {
            engine: &$engine,
            bed: &$bed,
            group: &$group,
            lanes: &lanes,
            calls: &calls,
        };
    };
}
/// What is left in the bucket of `main.db`: raw manifests, windows, and all objects.
fn stock(bed: &Bed) -> (usize, usize, usize) {
    let keys = bed.keys("replica/demo/main.db/");
    let raw = keys.iter().filter(|k| k.contains("/L0/")).count();
    let windows = keys.iter().filter(|k| k.ends_with("/complete")).count();
    (raw, windows, keys.len())
}
/// The successor on an empty node restores every row, and the store holds
/// what the retention schedule keeps and no more: at most half an hour of raw
/// commits (a quarter not yet closed, a quarter not yet pruned).
fn settles<E: Storage>(engine: &Engine<'_, E>, bed: &Bed, group: TestGroup<'_>, rows: i64) {
    assert_eq!(group.flush().unwrap(), NONE);
    group.close();
    let (raw, windows, all) = stock(bed);
    assert!(raw <= 31 && windows >= 1, "{raw} raw, {windows} windows");
    assert!(all <= 2 * raw + 2 * windows + 8, "{all} objects");
    advance(i64::try_from(bed.ttl.get()).unwrap() + 1);
    let successor = bed.claim("b").expect("the term is over");
    assert_eq!(
        restored(
            engine,
            bed,
            &successor,
            "b",
            "main.db",
            "SELECT count(*) FROM t"
        ),
        rows
    );
}

/// Two hours of a database that publishes every 60 s, with its maintenance
/// on schedule: every hour within the budget of KAM, most of it the
/// publications themselves (a part and a manifest each).
#[test]
fn the_bill_of_a_steady_database_is_within_the_budget() {
    billed!(bed, engine, lines, keeper, group, host, "bill-steady");
    let mut rows = 0;
    let mut hours = Vec::new();
    for _ in 0..2 {
        let (before, kinds) = (bed.faults.data_calls(), bed.faults.by_kind());
        rows += host.intervals(&mut keeper, HOUR, true);
        let now = bed.faults.by_kind();
        hours.push((
            bed.faults.data_calls() - before,
            [GET, PUT, DELETE, LIST].map(|k| now[k] - kinds[k]),
        ));
    }
    println!("steady: calls an hour, [GET, PUT, DELETE, LIST]: {hours:?}");
    assert!(
        hours.iter().all(|(calls, _)| *calls <= STEADY_CALLS_HOUR),
        "{hours:?}"
    );
    // The publications: one part and one manifest every 15 s.
    assert!(
        hours.iter().all(|(_, kinds)| kinds[PUT] >= 120),
        "{hours:?}"
    );
    assert_eq!(host.calls.get(), 0, "the owner never called the store");
    assert_eq!(
        lines
            .0
            .borrow()
            .iter()
            .filter(|l| !l.starts_with("published"))
            .count(),
        0
    );
    // Then it rests. What was published is compacted and pruned on its
    // schedule (the last quarter an hour later, the quarters after two
    // hours), and after that an hour costs the hourly audit and nothing else.
    let mut idle = Vec::new();
    for _ in 0..4 {
        let before = bed.faults.data_calls();
        host.intervals(&mut keeper, HOUR, false);
        idle.push(bed.faults.data_calls() - before);
    }
    println!("steady, then at rest: calls an hour: {idle:?}");
    assert!(
        idle.iter().all(|calls| *calls <= STEADY_CALLS_HOUR),
        "{idle:?}"
    );
    assert!(idle[3] <= IDLE_CALLS_HOUR, "{idle:?}");
    settles(&engine, &bed, group, rows);
}

/// A database nobody writes costs its first round (the keys of its
/// generation, the audit, the generations) and then three GETs an hour: no
/// LIST, no round that reads what is there.
#[test]
fn the_bill_of_an_idle_database_is_the_hourly_audit() {
    billed!(bed, engine, lines, keeper, group, host, "bill-idle");
    let mut hours = Vec::new();
    for _ in 0..3 {
        let before = bed.faults.data_calls();
        host.intervals(&mut keeper, HOUR, false);
        hours.push(bed.faults.data_calls() - before);
    }
    println!(
        "idle: calls an hour: {hours:?}, [GET, PUT, DELETE, LIST] in all: {:?}",
        bed.faults.by_kind()
    );
    // The first hour: the snapshot of the new table (its part, its manifest,
    // current) and the first round.
    assert!(hours[0] <= 16, "{hours:?}");
    assert!(
        hours[1..].iter().all(|calls| *calls <= IDLE_CALLS_HOUR),
        "{hours:?}"
    );
    assert_eq!(
        bed.faults.by_kind()[LIST],
        2,
        "the keys once, the generations once"
    );
    // The lease is the other bill: a renewal every 50 s.
    assert!(bed.faults.lease_calls.get() <= 3 * LEASE_CALLS_HOUR + 4);
    assert_eq!(
        lines
            .0
            .borrow()
            .iter()
            .filter(|l| !l.starts_with("published"))
            .count(),
        0
    );
    settles_idle(&bed, group);
}
fn settles_idle(bed: &Bed, group: TestGroup<'_>) {
    assert_eq!(group.flush().unwrap(), NONE);
    group.close();
    assert_eq!(stock(bed).0, 0);
}

/// A store that fails every seventh call for two hours: the bill stays
/// within the steady budget (a failed call is not repeated at once, a failed
/// round waits longer), and afterwards everything is published, compacted
/// and pruned, and a successor restores every row.
#[test]
fn the_bill_of_a_flaky_store_is_within_the_budget_and_the_backup_is_whole() {
    billed!(bed, engine, lines, keeper, group, host, "bill-flaky");
    let mut rows = 0;
    bed.faults.every.set(7);
    let mut hours = Vec::new();
    for _ in 0..2 {
        let before = bed.faults.data_calls();
        rows += host.intervals(&mut keeper, HOUR, true);
        hours.push(bed.faults.data_calls() - before);
    }
    println!("every 7th call fails: calls an hour: {hours:?}");
    assert!(
        hours.iter().all(|calls| *calls <= STEADY_CALLS_HOUR),
        "{hours:?}"
    );
    assert!(lines.has("retry file=main.db step=publish"));
    assert!(!lines.has("failed"), "{:?}", lines.since(0));
    // The store answers again: an hour later nothing is behind.
    bed.faults.every.set(0);
    rows += host.intervals(&mut keeper, HOUR, true);
    settles(&engine, &bed, group, rows);
}

/// A store that fails everything for ten minutes, while the database is
/// written every 60 s: the pump tries the same publication again on its
/// backoff (at most once a publish interval), the maintenance does not run
/// at all, and the bill of the outage is below that of the same ten minutes
/// with a store that answers.
#[test]
fn the_bill_of_an_outage_is_below_that_of_a_working_store() {
    billed!(bed, engine, lines, keeper, group, host, "bill-outage");
    let mut rows = host.intervals(&mut keeper, HOUR / 2, true);
    let before = bed.faults.data_calls();
    bed.faults.data_down.set(true);
    rows += host.intervals(&mut keeper, 10, true);
    let outage = bed.faults.data_calls() - before;
    println!("ten minutes of a store that fails everything: {outage} calls");
    assert!(outage <= FAILING_CALLS_HOUR / 6, "{outage} calls");
    assert!(!lines.has("step=maintain"), "{:?}", lines.since(0));
    bed.faults.data_down.set(false);
    // It answers again: the writes of the outage are published at once
    // (one capture), the maintenance catches up within its budget.
    let before = bed.faults.data_calls();
    rows += host.intervals(&mut keeper, HOUR, true);
    let after = bed.faults.data_calls() - before;
    assert!(after <= STEADY_CALLS_HOUR, "{after} calls");
    assert!(!lines.has("failed"), "{:?}", lines.since(0));
    settles(&engine, &bed, group, rows);
}

/// A maintenance round that fails waits longer every time, up to a quarter
/// of an hour, and does not hold up the publications: the store refuses
/// every DELETE for three hours (a part of a round, not the whole store).
/// The bill of such an hour does not grow with what piles up: v4.0.2 read
/// every manifest again every minute and went from 12,658 calls in the first
/// such hour to 42,058 in the third (measured 13 Dec 2026 with this scenario).
#[test]
fn a_failing_maintenance_backs_off_and_the_publications_go_on() {
    billed!(bed, engine, lines, keeper, group, host, "bill-maintain");
    // Half an hour: the first quarter is merged and waits to be pruned.
    let mut rows = host.intervals(&mut keeper, 25, true);
    assert!(!lines.has("step=maintain"), "{:?}", lines.since(0));
    bed.faults.fail_delete.set(true);
    let (n, before) = (lines.len(), bed.faults.data_calls());
    let published = group.publications().count("main.db");
    rows += host.intervals(&mut keeper, HOUR, true);
    let hour = bed.faults.data_calls() - before;
    let since = lines.since(n);
    let failed: Vec<&String> = since
        .iter()
        .filter(|l| l.contains("step=maintain"))
        .collect();
    println!(
        "an hour of refused DELETEs: {hour} calls, {} failed rounds",
        failed.len()
    );
    // 1, 2, 4, 8 and then 15 minutes: seven rounds in an hour, not sixty.
    assert!((4..=8).contains(&failed.len()), "{failed:?}");
    // The line names the call that failed and its key.
    for (i, next) in [120_000, 240_000, 480_000, 900_000, 900_000]
        .into_iter()
        .enumerate()
    {
        let line = failed[i];
        let end = format!(" error=Object(Transport) retry={} next_ms={next}", i + 1);
        assert!(
            line.starts_with(
                "retry file=main.db step=maintain-prune:delete:replica/demo/main.db/generations/"
            ) && line.ends_with(&end),
            "{line}"
        );
    }
    assert!(hour <= STEADY_CALLS_HOUR, "{hour} calls");
    // Every write of the hour was published all the same.
    assert_eq!(group.publications().count("main.db"), published + 60);
    assert!(
        !since.iter().any(|l| l.contains("step=publish")),
        "{since:?}"
    );
    let mut later = Vec::new();
    for _ in 0..2 {
        let before = bed.faults.data_calls();
        rows += host.intervals(&mut keeper, HOUR, true);
        later.push(bed.faults.data_calls() - before);
    }
    println!("the second and third such hour: {later:?} calls");
    assert!(
        later.iter().all(|calls| *calls <= STEADY_CALLS_HOUR),
        "{later:?}"
    );
    bed.faults.fail_delete.set(false);
    rows += host.intervals(&mut keeper, HOUR, true);
    settles(&engine, &bed, group, rows);
}

/// Productie, tot 13 december 2026: de kleine database van easybase (een
/// hartslag van elke instantie, om de paar seconden een write) kreeg elke
/// halve minuut een nieuwe generatie. Twaalf uur van zo'n database: om de
/// vijf seconden een hartslag en een logregel, elk uur opruimen, een
/// publicatie per minuut, het onderhoud op zijn schema, en om de drie uur
/// een herstart op hetzelfde volume (om en om netjes en zonder flush). Er is
/// één generatie, en geen regel van een fout.
#[test]
fn a_small_busy_database_keeps_one_generation() {
    let bed = Bed::new("busy");
    CLOCK.store(BILL_START, SeqCst);
    bed.ttl.set(BILL_TTL);
    bed.interval.set(BILL_INTERVAL);
    sqlite!(engine);
    let verify = checker(&engine);
    let lines = Lines::default();
    let mut beats = 0_i64;
    for life in 0..4 {
        let lanes = Lanes::of(&bed, "a");
        let mut keeper = bed
            .claim("a")
            .expect("the term of the previous life is over");
        let follows = writer::take_over(&mut bed.local("a"), &keeper.lease).unwrap();
        let (group, calls) = group_of(&bed, &keeper, &lines, &lanes);
        if life == 0 {
            assert!(!open(&group, &bed, "a", "main.db", &verify).unwrap());
            writer::settled(&mut bed.local("a"), group.right()).unwrap();
            let sql = "CREATE TABLE beat(node INTEGER PRIMARY KEY, at INTEGER);
                       CREATE TABLE log(at INTEGER, note BLOB)";
            write(&engine, &bed, &group, "a", "main.db", sql);
        } else {
            assert!(follows, "life {life} follows its volume");
            group.open_local("main.db", bed.local("a")).unwrap();
        }
        let every = i64::try_from(keeper.lease.every_ms()).unwrap();
        let mut renewed = millis();
        for step in 0..3 * 720 {
            let sql = format!(
                "INSERT OR REPLACE INTO beat VALUES ({}, {beats});
                 INSERT INTO log VALUES ({beats}, randomblob(300))",
                beats % 8
            );
            write(&engine, &bed, &group, "a", "main.db", &sql);
            beats += 1;
            if step % 720 == 719 {
                let sql = "DELETE FROM log WHERE at < (SELECT max(at) FROM log) - 400";
                write(&engine, &bed, &group, "a", "main.db", sql);
            }
            advance(5_000);
            if millis() - renewed >= every {
                keeper.renew();
                renewed = millis();
            }
            for _ in 0..2 {
                rest(&group, &calls).unwrap();
                lanes.run_all();
            }
        }
        if life % 2 == 1 {
            assert_eq!(group.flush().unwrap(), NONE);
        }
        group.close();
        advance(i64::try_from(BILL_TTL).unwrap() + 1);
    }
    let found = bed
        .bucket()
        .dir
        .directories("replica/demo/main.db/generations/", 100)
        .unwrap();
    assert_eq!(found.len(), 1, "{found:?}");
    let odd: Vec<String> = lines
        .since(0)
        .into_iter()
        .filter(|l| !l.starts_with("published"))
        .collect();
    assert_eq!(odd, NONE);
    let successor = bed.claim("b").expect("the term is over");
    assert_eq!(
        restored(
            &engine,
            &bed,
            &successor,
            "b",
            "main.db",
            "SELECT max(at) FROM beat"
        ),
        beats - 1
    );
}
