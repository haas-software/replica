//! Een groep: meerdere databases onder één schrijverlease, met echte SQLite
//! op een hostmap en de bucket in een map (de toetsen van een host-app die met de
//! groep naar replica verhuisden, 21-11-2026).
//!
//! 1. Banen: een capture die onderweg is als een write komt, bevestigt die
//!    write niet; de volgende wel. Zolang de banen niet lopen (S3 hangt), doet
//!    de eigenaar geen store-call en wachten writes na de schrijfdeadline.
//! 2. Een korte storing: vernieuwingen en publicaties worden met backoff
//!    opnieuw geprobeerd, writes wachten voorbij de deadline, de lease komt
//!    terug met dezelfde generatie (`recovered`). Langer dan de lease: verloren.
//! 3. Vrijgeven: na een eerste DELETE die faalt nog eens, bij naam; en bij
//!    naam als een vernieuwing onderweg de Writer nog deelt.
//! 4. Een herstel langer dan de lease vernieuwt hem, ook binnen een ronde van
//!    16 GET's: de volgende database komt nog binnen.
//! 5. Een lezer volgt de schrijver met alleen de incrementen; een schrijver
//!    op de map van de lezer zet die kopie voort.
//!
//! De C-runtime van SQLite is procesglobaal en de klok is een static: de
//! toetsen wachten op elkaar.
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]
use replica_core::{
    Error,
    follow::{self, Follow, Outcome},
    group::{self, Bucket, Config, Group, Report, Standing, Ticking},
    host::{Dir, DirLease},
    lanes::{Job, Lane, LaneSide, LaneStore, Offload},
    local::Name,
    object::{Object, Parallel, Replies, Store, StoreError},
    writer::{self, Backend, Held, LeaseState, Role, Writer, discovery},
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
        Mutex,
        atomic::{AtomicI64, Ordering::SeqCst},
    },
};

static SQLITE: Mutex<()> = Mutex::new(());
/// Unix-milliseconden, verzet door de toets (en de bucket).
static CLOCK: AtomicI64 = AtomicI64::new(0);
const TTL: u64 = 30_000;

fn millis() -> i64 {
    CLOCK.load(SeqCst)
}
fn advance(ms: i64) {
    CLOCK.fetch_add(ms, SeqCst);
}

/// Wat de groep meldt, als regels.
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
    fn retry(&self, file: &str, step: &str, e: Error, cause: group::Failure, n: u32, next: i64) {
        self.0.borrow_mut().push(format!(
            "retry file={file} step={step} error={e:?} cause={} retry={n} next_ms={next}",
            cause.name()
        ));
    }
    fn recovered(&self, retries: u32, ms: i64) {
        self.0
            .borrow_mut()
            .push(format!("recovered retries={retries} ms={ms}"));
    }
    fn lost(&self, file: &str, step: &str, e: Error, cause: group::Failure, retries: u32) {
        self.0.borrow_mut().push(format!(
            "lost file={file} step={step} error={e:?} cause={} retries={retries}",
            cause.name()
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
}

/// De storingen van een bucket, gedeeld door alle handvatten erop.
#[derive(Default)]
struct Faults {
    /// Elke call faalt met transport, na een "time-out" van `timeout_ms`.
    down: Cell<bool>,
    timeout_ms: Cell<i64>,
    /// Elke GET kost zoveel ms van de klok (ook binnen een ronde).
    get_ms: Cell<i64>,
    /// Elke call van de lease kost zoveel ms van de klok en lukt dan: een trage store.
    lease_slow_ms: Cell<i64>,
    /// Alleen de datacalls falen (meteen); de lease antwoordt.
    data_down: Cell<bool>,
    /// Zoveel DELETE's van de lease falen nog met transport (vóór de store).
    lease_deletes: Cell<usize>,
    /// Zoveel PUT's landen nog, maar hun antwoord gaat verloren (transport),
    /// en daarna is de store `down`.
    lost_puts: Cell<usize>,
}

/// De bucket van de toets: een map, met storingen op commando en een teller
/// van de calls van dit handvat.
struct Faulty {
    dir: Dir,
    faults: Rc<Faults>,
    calls: Rc<Cell<usize>>,
    parallel: Parallel,
}
impl Faulty {
    fn new(root: &Path, faults: &Rc<Faults>) -> Self {
        Faulty {
            dir: Dir::volatile(root).unwrap(),
            faults: faults.clone(),
            calls: Rc::new(Cell::new(0)),
            parallel: Parallel {
                requests: 1,
                bytes: 0,
            },
        }
    }
    fn call(&self) -> Result<(), StoreError> {
        self.calls.set(self.calls.get() + 1);
        if self.faults.data_down.get() {
            return Err(StoreError::Transport);
        }
        if self.faults.down.get() {
            advance(self.faults.timeout_ms.get());
            return Err(StoreError::Transport);
        }
        Ok(())
    }
    fn gets(&self, n: usize) {
        advance(self.faults.get_ms.get() * n as i64);
    }
}
impl Store for Faulty {
    fn put(&mut self, key: &str, bytes: &[u8]) -> Result<(), StoreError> {
        self.call()?;
        self.dir.put(key, bytes)?;
        let lost = self.faults.lost_puts.get();
        if lost > 0 {
            // Het antwoord gaat verloren en de store antwoordt daarna niet
            // meer: ook de controle-GET van de publicatie niet.
            self.faults.lost_puts.set(lost - 1);
            self.faults.down.set(true);
            return Err(StoreError::Transport);
        }
        Ok(())
    }
    fn put_new(&mut self, key: &str, bytes: &[u8]) -> Result<(), StoreError> {
        self.call()?;
        self.dir.put_new(key, bytes)?;
        let lost = self.faults.lost_puts.get();
        if lost > 0 {
            // Het antwoord gaat verloren en de store antwoordt daarna niet
            // meer: ook de controle-GET van de publicatie niet.
            self.faults.lost_puts.set(lost - 1);
            self.faults.down.set(true);
            return Err(StoreError::Transport);
        }
        Ok(())
    }
    fn get(&mut self, key: &str, limit: usize) -> Result<Vec<u8>, StoreError> {
        self.call()?;
        self.gets(1);
        self.dir.get(key, limit)
    }
    fn parallel(&self) -> Parallel {
        self.parallel
    }
    fn get_all(&mut self, keys: &[(&str, usize)]) -> Result<Replies, StoreError> {
        self.call()?;
        self.gets(keys.len());
        Ok(keys.iter().map(|&(k, l)| self.dir.get(k, l)).collect())
    }
    fn delete(&mut self, key: &str) -> Result<(), StoreError> {
        self.call()?;
        self.dir.delete(key)
    }
    fn list(&mut self, prefix: &str, limit: usize) -> Result<Vec<Object>, StoreError> {
        self.call()?;
        self.dir.list(prefix, limit)
    }
}
/// De lease over [`Faulty`], met dezelfde storingen.
struct FaultyLease {
    inner: DirLease,
    faults: Rc<Faults>,
    calls: Rc<Cell<usize>>,
}
impl FaultyLease {
    fn call(&self) -> discovery::Result<()> {
        self.calls.set(self.calls.get() + 1);
        advance(self.faults.lease_slow_ms.get());
        if self.faults.down.get() {
            advance(self.faults.timeout_ms.get());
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
    fn delete(&mut self, handle: &str) -> discovery::Result {
        self.call()?;
        let left = self.faults.lease_deletes.get();
        if left > 0 {
            self.faults.lease_deletes.set(left - 1);
            return Err(discovery::Error::Unreachable);
        }
        self.inner.delete(handle)
    }
}
impl Bucket for Faulty {
    type Lease<'l> = FaultyLease;
    fn lease<'l>(&'l mut self, key: &'l str, ttl_ms: u64) -> Result<FaultyLease, StoreError> {
        Ok(FaultyLease {
            inner: self.dir.lease(key, ttl_ms)?,
            faults: self.faults.clone(),
            calls: self.calls.clone(),
        })
    }
    fn identity(&self) -> (String, String) {
        self.dir.identity()
    }
}

/// Een hostmap met de toetsklok als wandklok: de VFS meet de schrijfdeadline
/// van de lease op de klok van zijn opslag.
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
    fn exists(&mut self, name: &CStr) -> replica_sqlite::Result<bool> {
        self.0.exists(name)
    }
    fn random(&mut self, dst: &mut [u8]) -> replica_sqlite::Result {
        self.0.random(dst)
    }
    fn unix_millis(&mut self) -> replica_sqlite::Result<i64> {
        Ok(millis())
    }
}

/// Een toets: een map, de bucket erin, de klok op nu.
struct Bed {
    root: PathBuf,
    faults: Rc<Faults>,
}
impl Bed {
    fn new(name: &str) -> Self {
        // De VFS meet de schrijfdeadline op de klok van zijn opslag (de wandklok
        // van de host): de toetsklok begint op nu.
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
            ttl_ms: TTL,
            pages: 1 << 25,
            interval: 15,
            compress: true,
        }
    }
    /// De lease van het domein voor `node`.
    fn claim(&self, node: &str, bucket: &mut Faulty) -> Option<Writer> {
        let key = self.config().lease_key();
        let now = group::time_at(millis()).unwrap();
        let mut lease = bucket.lease(&key, TTL).unwrap();
        match writer::claim(&mut self.local(node), &mut lease, node, TTL, now).unwrap() {
            Role::Writer(w) => Some(w),
            Role::Reader { .. } => None,
        }
    }
}
impl Drop for Bed {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.root);
    }
}

/// Controleert een herstelde scratchdatabase met echte SQLite.
fn checker<'e, 'a, E: Storage>(
    engine: &'e Engine<'a, E>,
) -> impl Fn(&mut Local, &Name, &dyn Fn()) -> replica_core::Result + 'e {
    move |b: &mut Local, name: &Name, tick: &dyn Fn()| {
        let mut ticking = Ticking { inner: b, tick };
        let mut conn = engine.open_with(name.cstr()?, &mut ticking)?;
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

/// Een engine op een RAM-opslag; elke database opent met zijn eigen opslag.
fn engine<'a>(heap: &'a mut [u64], memory: &'a mut Memory<'a, 1>) -> Engine<'a, Memory<'a, 1>> {
    // SAFETY: Eén engine tegelijk in deze binary (`SQLITE`), niet vanaf een andere thread.
    unsafe { Engine::initialize(heap, memory) }.unwrap()
}

/// De banen op commando van de toets: een job in de rij is een upload onderweg.
struct Lanes {
    lease: RefCell<VecDeque<Job>>,
    data: RefCell<VecDeque<Job>>,
    side: RefCell<Side>,
}
/// De kant van de banen: eigen handvatten op de lokale mappen en de bucket.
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
    fn run_all(&self) {
        for queue in [&self.lease, &self.data] {
            loop {
                let job = queue.borrow_mut().pop_front();
                let Some(job) = job else { break };
                job.run(&mut *self.side.borrow_mut());
            }
        }
    }
}
impl Offload for Lanes {
    fn push(&self, lane: Lane, job: Job) {
        match lane {
            Lane::Lease => self.lease.borrow_mut().push_back(job),
            Lane::Data => self.data.borrow_mut().push_back(job),
        }
    }
    fn settle(&self, _ms: u64) -> bool {
        self.run_all();
        true
    }
}

#[test]
fn a_capture_on_its_way_confirms_no_later_write_and_the_owner_never_waits_for_s3() {
    let _sqlite = SQLITE
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    let bed = Bed::new("lanes");
    let (mut heap, mut a) = (vec![0_u64; 4 << 20], vec![0_u8; 1 << 16]);
    let mut memory = Memory::new([Slot::new(&mut a)], 0, 1);
    let engine = engine(&mut heap, &mut memory);
    let verify = checker(&engine);
    let lines = Lines::default();
    let lanes = Lanes {
        lease: RefCell::new(VecDeque::new()),
        data: RefCell::new(VecDeque::new()),
        side: RefCell::new(Side {
            local: bed.root.join("a"),
            bucket: bed.bucket(),
        }),
    };
    let mut owner_bucket = bed.bucket();
    let owner_calls = owner_bucket.calls.clone();
    let w = bed.claim("a", &mut owner_bucket).unwrap();
    let generation = w.generation();
    let group = Group::new(
        bed.config(),
        Rc::new(RefCell::new(owner_bucket)),
        Rc::new(RefCell::new(w)),
        millis,
        Box::new(lines.clone()),
    )
    .with_offload(&lanes);
    assert!(!group.prepare("main.db", bed.local("a"), &verify).unwrap());
    let mut handle = bed.local("a");
    let mut vfs = group.vfs("main.db", &mut handle).unwrap();
    let mut db = engine.open_with(c"main.db", &mut vfs).unwrap();
    let write = |db: &mut Connection<'_, '_, _>| {
        exec(
            db,
            "CREATE TABLE IF NOT EXISTS t(v INTEGER); INSERT INTO t VALUES (1)",
        );
        group.publications().begun("main.db")
    };
    // Een rustmoment na het interval, daarna elke job van de banen geland en
    // teruggenomen: niets onderweg.
    let quiet = || {
        advance(15_000);
        group.rest().unwrap();
        for _ in 0..8 {
            if lanes.data.borrow().is_empty() {
                break;
            }
            lanes.run_all();
            group.rest().unwrap();
        }
    };
    write(&mut db);
    quiet();
    assert!(lanes.data.borrow().is_empty());
    assert!(lines.has("published file=main.db"), "{:?}", lines.since(0));

    // Een capture begint (zijn upload wacht op de baan), dan komt een write.
    write(&mut db);
    advance(15_000);
    group.rest().unwrap();
    assert_eq!(lanes.data.borrow().len(), 1, "een capture is onderweg");
    let begun = write(&mut db);
    let before = group.publications().count("main.db");
    let n = lines.len();
    let calls = owner_calls.get();
    lanes.run_all();
    group.rest().unwrap();
    // De delen staan er; de PUT van het manifest gaat ook op de baan.
    assert_eq!(lanes.data.borrow().len(), 1, "het manifest is onderweg");
    assert!(!lines.since(n).iter().any(|l| l == "published file=main.db"));
    // SQL schrijft door terwijl het manifest onderweg is.
    exec(&mut db, "INSERT INTO t VALUES (4)");
    lanes.run_all();
    group.rest().unwrap();
    assert!(lines.since(n).iter().any(|l| l == "published file=main.db"));
    assert_eq!(owner_calls.get(), calls, "geen store-call op de eigenaar");
    let after = group.publications().count("main.db");
    assert!(after > before, "de publicatie telt ({before} -> {after})");
    assert!(
        after <= begun,
        "een capture van vóór de write bevestigt hem niet: {after}, begonnen bij de write {begun}"
    );
    // De volgende capture bevat de write.
    quiet();
    let last = group.publications().count("main.db");
    assert!(last > begun, "count {last}, begonnen bij de write {begun}");

    // S3 hangt: geen baan loopt. Lezen en schrijven gaan door, de eigenaar
    // roept de store niet aan; na de schrijfdeadline wachten writes.
    let calls = owner_calls.get();
    write(&mut db);
    for _ in 0..12 {
        advance(2_000);
        group.keep_lease();
        group.rest().unwrap();
        assert!(
            count(&mut db, "SELECT count(*) FROM t") > 0,
            "lezen gaat door"
        );
    }
    assert_eq!(owner_calls.get(), calls, "geen store-call op de eigenaar");
    assert!(
        matches!(group.standing(), Standing::Held(_)),
        "{:?}",
        group.standing()
    );
    let e = try_exec(&mut db, "INSERT INTO t VALUES (2)").unwrap_err();
    assert_eq!(e.code & 0xff, replica_sqlite::Error::READONLY.code);
    // S3 antwoordt weer: de lease komt terug met dezelfde generatie.
    lanes.run_all();
    advance(1_000);
    group.keep_lease();
    group.rest().unwrap();
    lanes.run_all();
    advance(1_000);
    group.rest().unwrap();
    assert_eq!(group.standing(), Standing::Valid);
    assert_eq!(group.writer().borrow().generation(), generation);
    exec(&mut db, "INSERT INTO t VALUES (3)");
    // Een onderhoudsbeurt op de databaan bevestigt de lease in de store vóór
    // hij weggooit (`Maintenance::run` met de lease-lezer van de baan).
    for _ in 0..6 {
        advance(15_000);
        group.keep_lease();
        group.rest().unwrap();
        lanes.run_all();
    }
    group.rest().unwrap();
    assert!(!lines.has("failed"), "{:?}", lines.since(0));
    drop(db);
    drop(vfs);
    group.flush().unwrap();
    assert!(!group.has_changes());
    assert!(!lines.has("lost"), "{:?}", lines.since(0));
}

#[test]
fn a_manifest_put_that_fails_on_the_lane_is_resolved_and_the_write_published_later() {
    let _sqlite = SQLITE
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    let bed = Bed::new("manifest");
    let (mut heap, mut a) = (vec![0_u64; 4 << 20], vec![0_u8; 1 << 16]);
    let mut memory = Memory::new([Slot::new(&mut a)], 0, 1);
    let engine = engine(&mut heap, &mut memory);
    let verify = checker(&engine);
    let lines = Lines::default();
    let lanes = Lanes {
        lease: RefCell::new(VecDeque::new()),
        data: RefCell::new(VecDeque::new()),
        side: RefCell::new(Side {
            local: bed.root.join("a"),
            bucket: bed.bucket(),
        }),
    };
    let mut owner_bucket = bed.bucket();
    let w = bed.claim("a", &mut owner_bucket).unwrap();
    let group = Group::new(
        bed.config(),
        Rc::new(RefCell::new(owner_bucket)),
        Rc::new(RefCell::new(w)),
        millis,
        Box::new(lines.clone()),
    )
    .with_offload(&lanes);
    assert!(!group.prepare("main.db", bed.local("a"), &verify).unwrap());
    let mut handle = bed.local("a");
    let mut vfs = group.vfs("main.db", &mut handle).unwrap();
    let mut db = engine.open_with(c"main.db", &mut vfs).unwrap();
    exec(
        &mut db,
        "CREATE TABLE t(v INTEGER); INSERT INTO t VALUES (1)",
    );
    advance(15_000);
    group.rest().unwrap();
    lanes.run_all();
    group.rest().unwrap();
    lanes.run_all();
    group.rest().unwrap();
    assert!(lines.has("published file=main.db"), "{:?}", lines.since(0));

    // The upload of the next capture lands; its manifest PUT fails on the lane.
    exec(&mut db, "INSERT INTO t VALUES (2)");
    let begun = group.publications().begun("main.db");
    advance(15_000);
    group.rest().unwrap();
    lanes.run_all();
    group.rest().unwrap();
    assert_eq!(lanes.data.borrow().len(), 1, "the manifest is on its way");
    let n = lines.len();
    bed.faults.down.set(true);
    lanes.run_all();
    bed.faults.down.set(false);
    group.rest().unwrap();
    assert!(
        lines
            .since(n)
            .iter()
            .any(|l| l.starts_with("retry file=main.db step=upload error=Object(Transport)")),
        "{:?}",
        lines.since(n)
    );
    assert!(!lines.since(n).iter().any(|l| l.starts_with("published")));
    assert!(group.publications().count("main.db") <= begun);
    // SQL writes on; the next capture resolves the uncertain manifest and publishes.
    exec(&mut db, "INSERT INTO t VALUES (3)");
    for _ in 0..8 {
        advance(5_000);
        group.keep_lease();
        group.rest().unwrap();
        lanes.run_all();
        group.rest().unwrap();
        lanes.run_all();
        group.rest().unwrap();
    }
    assert!(
        lines.since(n).iter().any(|l| l == "published file=main.db"),
        "{:?}",
        lines.since(n)
    );
    assert!(group.publications().count("main.db") > begun);
    assert!(!lines.has("failed"), "{:?}", lines.since(0));
    assert!(!lines.has("lost"), "{:?}", lines.since(0));
    drop(db);
    drop(vfs);
    group.flush().unwrap();
    assert!(!group.has_changes());
}

#[test]
fn a_short_outage_is_retried_and_the_lease_comes_back_with_the_same_generation() {
    let _sqlite = SQLITE
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    let bed = Bed::new("hiccup");
    let (mut heap, mut a) = (vec![0_u64; 4 << 20], vec![0_u8; 1 << 16]);
    let mut memory = Memory::new([Slot::new(&mut a)], 0, 1);
    let engine = engine(&mut heap, &mut memory);
    let verify = checker(&engine);
    let lines = Lines::default();
    let mut bucket = bed.bucket();
    let w = bed.claim("a", &mut bucket).unwrap();
    let generation = w.generation();
    let group = Group::new(
        bed.config(),
        Rc::new(RefCell::new(bucket)),
        Rc::new(RefCell::new(w)),
        millis,
        Box::new(lines.clone()),
    );
    group.prepare("main.db", bed.local("a"), &verify).unwrap();
    let mut handle = bed.local("a");
    let mut vfs = group.vfs("main.db", &mut handle).unwrap();
    let mut db = engine.open_with(c"main.db", &mut vfs).unwrap();
    exec(
        &mut db,
        "CREATE TABLE t(v INTEGER); INSERT INTO t VALUES (1)",
    );
    advance(15_000);
    group.rest().unwrap();
    assert!(lines.has("published file=main.db"));
    let published = group.publications().count("main.db");

    // Korter dan de lease onbereikbaar: elke call een "time-out" van 2 s.
    bed.faults.down.set(true);
    bed.faults.timeout_ms.set(500);
    exec(&mut db, "INSERT INTO t VALUES (2)");
    advance(15_000);
    group.rest().unwrap();
    assert!(lines.has("retry=1"), "{:?}", lines.since(0));
    let mut held = false;
    for _ in 0..10 {
        advance(1_000);
        group.rest().unwrap();
        group.keep_lease();
        held = matches!(group.standing(), Standing::Held(_));
        if held {
            break;
        }
    }
    assert!(held, "voorbij de schrijfdeadline wachten writes");
    assert_eq!(
        count(&mut db, "SELECT count(*) FROM t"),
        2,
        "lezen gaat door"
    );
    let e = try_exec(&mut db, "INSERT INTO t VALUES (3)").unwrap_err();
    assert_eq!(e.code & 0xff, replica_sqlite::Error::READONLY.code);
    // De store antwoordt weer: herovering met dezelfde generatie, de
    // publicatie haalt in.
    bed.faults.down.set(false);
    for _ in 0..20 {
        advance(1_000);
        group.rest().unwrap();
        if lines.has("recovered") {
            break;
        }
    }
    assert!(lines.has("recovered retries="), "{:?}", lines.since(0));
    assert_eq!(group.standing(), Standing::Valid);
    assert_eq!(group.writer().borrow().generation(), generation);
    assert!(group.publications().count("main.db") > published);
    assert!(!lines.has("lost"));

    // Langer dan de lease: verloren, eenmaal gemeld.
    bed.faults.down.set(true);
    bed.faults.timeout_ms.set(10_000);
    let mut lost = false;
    for _ in 0..6 {
        advance(5_000);
        if group.rest() == Err(Error::LeaseLost) {
            lost = true;
            break;
        }
    }
    assert!(lost, "{:?}", lines.since(0));
    assert_eq!(group.standing(), Standing::Lost);
    assert_eq!(
        lines
            .0
            .borrow()
            .iter()
            .filter(|l| l.starts_with("lost"))
            .count(),
        1
    );
    assert!(lines.has("cause=expired"), "{:?}", lines.since(0));
}

#[test]
fn release_tries_again_by_name() {
    let _sqlite = SQLITE
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    let bed = Bed::new("release");
    let (mut heap, mut a) = (vec![0_u64; 4 << 20], vec![0_u8; 1 << 16]);
    let mut memory = Memory::new([Slot::new(&mut a)], 0, 1);
    let engine = engine(&mut heap, &mut memory);
    let verify = checker(&engine);
    let key = bed.config().lease_key();
    for named in [false, true] {
        let mut bucket = bed.bucket();
        let w = bed.claim("a", &mut bucket).unwrap();
        let group = Group::new(
            bed.config(),
            Rc::new(RefCell::new(bed.bucket())),
            Rc::new(RefCell::new(w)),
            millis,
            Box::new(Lines::default()),
        );
        group.prepare("main.db", bed.local("a"), &verify).unwrap();
        // Een vernieuwing onderweg houdt de Writer nog.
        let job = named.then(|| group.writer().clone());
        let held = group.close().unwrap();
        assert_eq!(matches!(held, Held::Named { .. }), named);
        // De eerste DELETE faalt, zoals op een stale verbinding.
        bed.faults.lease_deletes.set(1);
        let (out, attempts) = group::release(&mut bucket, &key, TTL, held);
        out.unwrap();
        assert_eq!(attempts, 2);
        drop(job);
        // Een ander neemt meteen over.
        let b = bed.claim("b", &mut bucket).expect("de lease is vrij");
        let (out, _) = group::release(&mut bucket, &key, TTL, Held::Writer(b));
        out.unwrap();
    }
    // Weg, of van een ander: niets van ons om vrij te geven.
    let mut bucket = bed.bucket();
    let b = bed.claim("b", &mut bucket).unwrap();
    let named = Held::Named {
        owner: "a#x".into(),
        generation: 9,
    };
    assert_eq!(group::release(&mut bucket, &key, TTL, named), (Ok(()), 1));
    assert!(
        bed.claim("c", &mut bucket).is_none(),
        "de lease van b blijft"
    );
    drop(b);
}

#[test]
fn a_restore_longer_than_the_lease_renews_it_and_the_next_database_comes_in() {
    let _sqlite = SQLITE
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    let bed = Bed::new("restore");
    let (mut heap, mut a) = (vec![0_u64; 4 << 20], vec![0_u8; 1 << 16]);
    let mut memory = Memory::new([Slot::new(&mut a)], 0, 1);
    let engine = engine(&mut heap, &mut memory);
    let verify = checker(&engine);
    let key = bed.config().lease_key();
    // A: een main.db van vele segmenten en een kleine 2026.db, gepubliceerd.
    {
        let mut bucket = bed.bucket();
        let w = bed.claim("a", &mut bucket).unwrap();
        let group = Group::new(
            bed.config(),
            Rc::new(RefCell::new(bed.bucket())),
            Rc::new(RefCell::new(w)),
            millis,
            Box::new(Lines::default()),
        );
        for (file, sql) in [
            (
                "main.db",
                "CREATE TABLE t(b BLOB);
                 WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM n WHERE i < 512)
                 INSERT INTO t SELECT randomblob(65536) FROM n;",
            ),
            (
                "2026.db",
                "CREATE TABLE t(v INTEGER); INSERT INTO t VALUES (26)",
            ),
        ] {
            group.prepare(file, bed.local("a"), &verify).unwrap();
            let mut handle = bed.local("a");
            let mut vfs = group.vfs(file, &mut handle).unwrap();
            let path = CString::new(file).unwrap();
            let mut db = engine.open_with(&path, &mut vfs).unwrap();
            exec(&mut db, sql);
        }
        group.flush().unwrap();
        let held = group.close().unwrap();
        group::release(&mut bucket, &key, TTL, held).0.unwrap();
    }
    // B: niets lokaal; elke GET kost 4 s, 16 tegelijk (een hele ronde 64 s).
    bed.faults.get_ms.set(4_000);
    let lines = Lines::default();
    let mut bucket = bed.bucket();
    bucket.parallel = Parallel {
        requests: 16,
        bytes: 64 << 20,
    };
    let w = bed.claim("b", &mut bucket).unwrap();
    let group = Group::new(
        bed.config(),
        Rc::new(RefCell::new(bucket)),
        Rc::new(RefCell::new(w)),
        millis,
        Box::new(lines.clone()),
    );
    let started = millis();
    assert!(group.prepare("main.db", bed.local("b"), &verify).unwrap());
    let took = millis() - started;
    assert!(
        took > 30_000,
        "het herstel moet langer duren dan de lease: {took} ms"
    );
    assert!(
        group.prepare("2026.db", bed.local("b"), &verify).unwrap(),
        "{:?}",
        lines.since(0)
    );
    for (file, sql, want) in [
        ("main.db", "SELECT count(*) FROM t", 512),
        ("2026.db", "SELECT sum(v) FROM t", 26),
    ] {
        let mut handle = bed.local("b");
        let mut vfs = group.vfs(file, &mut handle).unwrap();
        let path = CString::new(file).unwrap();
        let mut db = engine.open_with(&path, &mut vfs).unwrap();
        assert_eq!(count(&mut db, sql), want);
    }
    assert!(!lines.has("LeaseLost"), "{:?}", lines.since(0));
}

#[test]
fn a_reader_follows_with_increments_and_a_writer_continues_its_copy() {
    let _sqlite = SQLITE
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    let bed = Bed::new("follow");
    let (mut heap, mut a) = (vec![0_u64; 4 << 20], vec![0_u8; 1 << 16]);
    let mut memory = Memory::new([Slot::new(&mut a)], 0, 1);
    let engine = engine(&mut heap, &mut memory);
    let verify = checker(&engine);
    let config = bed.config();
    let key = config.lease_key();
    let mut bucket = bed.bucket();
    let w = bed.claim("a", &mut bucket).unwrap();
    let writer = Group::new(
        config.clone(),
        Rc::new(RefCell::new(bed.bucket())),
        Rc::new(RefCell::new(w)),
        millis,
        Box::new(Lines::default()),
    );
    writer.prepare("main.db", bed.local("a"), &verify).unwrap();
    let insert = |sql: &str| {
        let mut handle = bed.local("a");
        let mut vfs = writer.vfs("main.db", &mut handle).unwrap();
        let mut db = engine.open_with(c"main.db", &mut vfs).unwrap();
        exec(&mut db, sql);
        drop(db);
        drop(vfs);
        advance(15_000);
        writer.flush().unwrap();
    };
    insert("CREATE TABLE t(v INTEGER); INSERT INTO t VALUES (1)");
    // De lezer: geen lease, hersteld uit de store.
    let (endpoint, name) = bucket.identity();
    let destination = config.destination(&endpoint, &name, "main.db").unwrap();
    let path = Name::new("main.db").unwrap();
    let mut follow =
        Follow::new(&config.namespace("main.db"), &destination, path, 1 << 25).unwrap();
    let mut reader = bed.bucket();
    let mut copy = bed.local("r");
    let check = |b: &mut Local, n: &Name| verify(b, n, &|| {});
    let out = follow.update(&mut copy, &mut reader, check).unwrap();
    assert!(matches!(out, Outcome::Restored { .. }), "{out:?}");
    let rows = |copy: &mut Local| {
        let mut db = engine.open_read_only_with(c"main.db", copy).unwrap();
        count(&mut db, "SELECT count(*) FROM t")
    };
    assert_eq!(rows(&mut copy), 1);
    assert!(!follow.poll(&mut reader).unwrap());
    // De schrijver publiceert meer: alleen de incrementen komen binnen.
    insert("INSERT INTO t VALUES (2)");
    assert!(follow.poll(&mut reader).unwrap());
    let out = follow.update(&mut copy, &mut reader, check).unwrap();
    assert!(matches!(out, Outcome::Updated { .. }), "{out:?}");
    assert_eq!(rows(&mut copy), 2);
    assert_eq!(
        follow.update(&mut copy, &mut reader, check).unwrap(),
        Outcome::Current
    );
    // Een schrijver op de map van de lezer zet zijn kopie voort in plaats van
    // er een nieuwe snapshot van te maken.
    let held = writer.close().unwrap();
    group::release(&mut bucket, &key, TTL, held).0.unwrap();
    assert!(follow::is_follower(&mut copy, path).unwrap());
    let w = bed.claim("r", &mut bucket).unwrap();
    follow::release(&mut copy, path).unwrap();
    assert!(!follow::is_follower(&mut copy, path).unwrap());
    let taken = Group::new(
        config,
        Rc::new(RefCell::new(bed.bucket())),
        Rc::new(RefCell::new(w)),
        millis,
        Box::new(Lines::default()),
    );
    assert!(!taken.prepare("main.db", bed.local("r"), &verify).unwrap());
    assert!(!taken.has_changes(), "voortgezet, geen nieuwe snapshot");
}

/// De banen van een toets op de bucket van `bed`, met de lokale mappen van `node`.
fn lanes_of(bed: &Bed, node: &str) -> Lanes {
    Lanes {
        lease: RefCell::new(VecDeque::new()),
        data: RefCell::new(VecDeque::new()),
        side: RefCell::new(Side {
            local: bed.root.join(node),
            bucket: bed.bucket(),
        }),
    }
}

/// Een rustmoment dat de toets meet: geen tijd en geen call van de store van
/// de eigenaar (elke call kost op een hangende store de klok zijn time-out).
fn rest_free<B: Bucket, D: Storage>(
    group: &Group<'_, D, B>,
    calls: &Cell<usize>,
) -> replica_core::Result {
    let (at, n) = (millis(), calls.get());
    let out = group.rest();
    assert_eq!(millis(), at, "de eigenaar wachtte op de store");
    assert_eq!(calls.get(), n, "de eigenaar riep de store aan");
    out
}

/// De rijen van `t` zoals een opvolger op `node` ze uit de bucket herstelt
/// (de lease is vrijgegeven).
fn rows_restored<E: Storage>(bed: &Bed, engine: &Engine<'_, E>, node: &str) -> i64 {
    let verify = checker(engine);
    let mut bucket = bed.bucket();
    let w = bed.claim(node, &mut bucket).expect("de lease is vrij");
    let group = Group::new(
        bed.config(),
        Rc::new(RefCell::new(bucket)),
        Rc::new(RefCell::new(w)),
        millis,
        Box::new(Lines::default()),
    );
    assert!(
        group.prepare("main.db", bed.local(node), &verify).unwrap(),
        "hersteld"
    );
    let mut handle = bed.local(node);
    let mut vfs = group.vfs("main.db", &mut handle).unwrap();
    let mut db = engine.open_with(c"main.db", &mut vfs).unwrap();
    count(&mut db, "SELECT count(*) FROM t")
}

/// Geeft de lease van een gesloten groep terug.
fn release_group<D: Storage>(bed: &Bed, group: Group<'_, D, Faulty>) {
    let held = group.close().unwrap();
    let (out, _) = group::release(&mut bed.bucket(), &bed.config().lease_key(), TTL, held);
    out.unwrap();
}

/// Een onzeker manifest (de PUT landde, het antwoord ging verloren) zoekt een
/// baan op, nooit de eigenaar: terwijl de store hangt (elke call 10 s) kost
/// geen rustmoment tijd of een call van de eigenaar, lezen en schrijven gaan
/// door. Antwoordt de store weer, dan landt de uitkomst, gaat de publicatie
/// verder en herstelt een opvolger elke rij (10-12-2026: rusten van 27 s).
#[test]
fn an_uncertain_manifest_is_looked_up_on_a_lane_never_by_the_owner() {
    let _sqlite = SQLITE
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    let bed = Bed::new("resolve-lane");
    let (mut heap, mut a) = (vec![0_u64; 4 << 20], vec![0_u8; 1 << 16]);
    let mut memory = Memory::new([Slot::new(&mut a)], 0, 1);
    let engine = engine(&mut heap, &mut memory);
    let verify = checker(&engine);
    let lines = Lines::default();
    let lanes = lanes_of(&bed, "a");
    let mut owner_bucket = bed.bucket();
    let owner_calls = owner_bucket.calls.clone();
    let w = bed.claim("a", &mut owner_bucket).unwrap();
    let group = Group::new(
        bed.config(),
        Rc::new(RefCell::new(owner_bucket)),
        Rc::new(RefCell::new(w)),
        millis,
        Box::new(lines.clone()),
    )
    .with_offload(&lanes);
    assert!(!group.prepare("main.db", bed.local("a"), &verify).unwrap());
    let mut handle = bed.local("a");
    let mut vfs = group.vfs("main.db", &mut handle).unwrap();
    let mut db = engine.open_with(c"main.db", &mut vfs).unwrap();
    exec(
        &mut db,
        "CREATE TABLE t(v INTEGER); INSERT INTO t VALUES (1)",
    );
    advance(15_000);
    for _ in 0..3 {
        rest_free(&group, &owner_calls).unwrap();
        lanes.run_all();
    }
    rest_free(&group, &owner_calls).unwrap();
    assert!(lines.has("published file=main.db"), "{:?}", lines.since(0));

    // De volgende capture: de PUT van zijn manifest landt, het antwoord niet.
    exec(&mut db, "INSERT INTO t VALUES (2)");
    advance(15_000);
    rest_free(&group, &owner_calls).unwrap();
    lanes.run_all();
    rest_free(&group, &owner_calls).unwrap();
    assert_eq!(lanes.data.borrow().len(), 1, "het manifest is onderweg");
    bed.faults.lost_puts.set(1);
    lanes.run_all();
    let n = lines.len();
    rest_free(&group, &owner_calls).unwrap();
    assert!(
        group
            .writer()
            .borrow()
            .check(group::time_at(millis()).unwrap())
            .is_ok()
    );

    // De store hangt: elke call 10 s. De banen lopen niet (hun calls wachten);
    // elk rustmoment is vrij, het opzoeken staat op de databaan.
    assert!(bed.faults.down.get());
    bed.faults.timeout_ms.set(10_000);
    let mut resolving = false;
    for v in 3..11 {
        advance(2_000);
        group.keep_lease();
        rest_free(&group, &owner_calls).unwrap();
        resolving |= !lanes.data.borrow().is_empty();
        assert!(
            count(&mut db, "SELECT count(*) FROM t") >= 2,
            "lezen gaat door"
        );
        exec(&mut db, &format!("INSERT INTO t VALUES ({v})"));
    }
    assert!(
        resolving,
        "het opzoeken ging naar de databaan: {:?}",
        lines.since(n)
    );
    assert!(!lines.since(n).iter().any(|l| l.starts_with("published")));

    // De store antwoordt weer: de uitkomst landt (het manifest stond er), de
    // publicatie gaat verder met elke write.
    bed.faults.down.set(false);
    let m = lines.len();
    for _ in 0..8 {
        advance(5_000);
        group.keep_lease();
        rest_free(&group, &owner_calls).unwrap();
        lanes.run_all();
        rest_free(&group, &owner_calls).unwrap();
        lanes.run_all();
    }
    rest_free(&group, &owner_calls).unwrap();
    assert!(
        lines.since(m).iter().any(|l| l == "published file=main.db"),
        "{:?}",
        lines.since(m)
    );
    assert!(!lines.has("failed"), "{:?}", lines.since(0));
    assert!(!lines.has("lost"), "{:?}", lines.since(0));
    assert_eq!(count(&mut db, "SELECT count(*) FROM t"), 10);
    drop(db);
    drop(vfs);
    group.flush().unwrap();
    assert!(!group.has_changes());
    release_group(&bed, group);
    assert_eq!(rows_restored(&bed, &engine, "b"), 10);
}

/// Een database die SQLite alleen aanmaakte (een bijgevoegd jaarbestand, 0
/// bytes) heeft niets te publiceren: geen fout in de rustmomenten, een flush
/// lukt en niets blijft onbevestigd (10-12-2026: de stop hield anders de
/// lease vast). Na een write wordt hij gewoon gepubliceerd.
#[test]
fn an_empty_database_has_nothing_to_publish() {
    let _sqlite = SQLITE
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    let bed = Bed::new("empty");
    let (mut heap, mut a) = (vec![0_u64; 4 << 20], vec![0_u8; 1 << 16]);
    let mut memory = Memory::new([Slot::new(&mut a)], 0, 1);
    let engine = engine(&mut heap, &mut memory);
    let verify = checker(&engine);
    let lines = Lines::default();
    let lanes = lanes_of(&bed, "a");
    let mut owner_bucket = bed.bucket();
    let w = bed.claim("a", &mut owner_bucket).unwrap();
    let group = Group::new(
        bed.config(),
        Rc::new(RefCell::new(owner_bucket)),
        Rc::new(RefCell::new(w)),
        millis,
        Box::new(lines.clone()),
    )
    .with_offload(&lanes);
    assert!(!group.prepare("main.db", bed.local("a"), &verify).unwrap());
    assert!(!group.prepare("2026.db", bed.local("a"), &verify).unwrap());
    {
        // Zoals SQLite een bijgevoegd bestand aanmaakt: leeg.
        let mut local = bed.local("a");
        let id = local.open(c"2026.db", OpenFlags(0x106)).unwrap();
        local.close(id).unwrap();
        assert_eq!(
            std::fs::metadata(bed.root.join("a/demo/2026.db"))
                .unwrap()
                .len(),
            0
        );
    }
    let mut handle = bed.local("a");
    let mut vfs = group.vfs("main.db", &mut handle).unwrap();
    let mut db = engine.open_with(c"main.db", &mut vfs).unwrap();
    exec(
        &mut db,
        "CREATE TABLE t(v INTEGER); INSERT INTO t VALUES (1)",
    );
    for _ in 0..4 {
        advance(15_000);
        group.rest().unwrap();
        lanes.run_all();
        group.rest().unwrap();
        lanes.run_all();
    }
    group.rest().unwrap();
    assert!(lines.has("published file=main.db"), "{:?}", lines.since(0));
    assert!(!lines.has("failed"), "{:?}", lines.since(0));
    assert!(!group.has_changes(), "een leeg bestand heeft niets");
    drop(db);
    drop(vfs);
    group.flush().unwrap();
    assert!(!group.has_changes());

    // Een write in het jaarbestand: dan wel publiceren.
    let mut year = bed.local("a");
    let mut vfs = group.vfs("2026.db", &mut year).unwrap();
    let mut db = engine.open_with(c"2026.db", &mut vfs).unwrap();
    exec(
        &mut db,
        "CREATE TABLE y(v INTEGER); INSERT INTO y VALUES (1)",
    );
    assert!(group.has_changes());
    advance(15_000);
    group.rest().unwrap();
    lanes.run_all();
    group.rest().unwrap();
    lanes.run_all();
    group.rest().unwrap();
    assert!(lines.has("published file=2026.db"), "{:?}", lines.since(0));
    drop(db);
    drop(vfs);
    group.flush().unwrap();
    assert!(!group.has_changes());
    assert!(!lines.has("failed"), "{:?}", lines.since(0));
}

/// De lease verliep (de store antwoordde zijn hele termijn niet). De host
/// claimt een nieuwe; volgde die precies de onze op (niemand had hem
/// ertussen), dan neemt de groep hem in gebruik zonder iets opnieuw voor te
/// bereiden: dezelfde verbinding schrijft door, de publicatie gaat verder met
/// het nieuwe token. Had een ander hem ertussen, dan niet.
#[test]
fn a_new_lease_after_our_own_is_adopted_in_place() {
    let _sqlite = SQLITE
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    let bed = Bed::new("adopt");
    let (mut heap, mut a) = (vec![0_u64; 4 << 20], vec![0_u8; 1 << 16]);
    let mut memory = Memory::new([Slot::new(&mut a)], 0, 1);
    let engine = engine(&mut heap, &mut memory);
    let verify = checker(&engine);
    let lines = Lines::default();
    let lanes = lanes_of(&bed, "a");
    let mut owner_bucket = bed.bucket();
    let w = bed.claim("a", &mut owner_bucket).unwrap();
    let generation = w.generation();
    let group = Group::new(
        bed.config(),
        Rc::new(RefCell::new(owner_bucket)),
        Rc::new(RefCell::new(w)),
        millis,
        Box::new(lines.clone()),
    )
    .with_offload(&lanes);
    assert!(!group.prepare("main.db", bed.local("a"), &verify).unwrap());
    let mut handle = bed.local("a");
    let mut vfs = group.vfs("main.db", &mut handle).unwrap();
    let mut db = engine.open_with(c"main.db", &mut vfs).unwrap();
    exec(
        &mut db,
        "CREATE TABLE t(v INTEGER); INSERT INTO t VALUES (1)",
    );
    let lapse = |bed: &Bed| {
        bed.faults.down.set(true);
        bed.faults.timeout_ms.set(10_000);
        let mut lost = false;
        for _ in 0..10 {
            advance(2_000);
            if group.rest() == Err(Error::LeaseLost) {
                lost = true;
                break;
            }
            lanes.run_all();
        }
        assert!(lost, "{:?}", lines.since(0));
        bed.faults.down.set(false);
    };
    // Een nieuwe lease voor deze node, zoals de host hem claimt.
    let claim = || {
        let mut bucket = bed.bucket();
        bed.claim("a", &mut bucket).expect("de lease is verlopen")
    };
    lapse(&bed);
    assert_eq!(group.standing(), Standing::Lost);
    assert_eq!(
        count(&mut db, "SELECT count(*) FROM t"),
        1,
        "lezen gaat door"
    );
    try_exec(&mut db, "INSERT INTO t VALUES (2)").unwrap_err();
    // Een andere node nam de lease niet: de nieuwe volgt de onze op.
    let next = claim();
    assert_eq!(next.generation(), generation + 1);
    assert!(group.adopt(next).is_none(), "in gebruik genomen");
    assert_eq!(group.standing(), Standing::Valid);
    assert_eq!(group.writer().borrow().generation(), generation + 1);
    exec(&mut db, "INSERT INTO t VALUES (2)");
    let n = lines.len();
    for _ in 0..3 {
        advance(15_000);
        group.rest().unwrap();
        lanes.run_all();
        group.rest().unwrap();
        lanes.run_all();
    }
    group.rest().unwrap();
    assert!(
        lines.since(n).iter().any(|l| l == "published file=main.db"),
        "{:?}",
        lines.since(n)
    );
    assert!(
        !lines
            .since(n)
            .iter()
            .any(|l| l.starts_with("lost") || l.starts_with("failed"))
    );

    // Weer verlopen, en nu had een andere node de lease ertussen: niet in
    // gebruik nemen (de host bereidt de bestanden opnieuw voor).
    lapse(&bed);
    {
        let mut bucket = bed.bucket();
        bed.claim("x", &mut bucket).expect("x claimt");
    }
    advance(31_000);
    let after = claim();
    assert!(
        group.adopt(after).is_some(),
        "een ander had de lease ertussen"
    );
    assert_eq!(group.standing(), Standing::Lost);
    try_exec(&mut db, "INSERT INTO t VALUES (3)").unwrap_err();
    drop(db);
    drop(vfs);
    drop(group.close());
}

/// Een trage store laat de lease nooit verlopen: elke call van de lease kost 8 s (en
/// antwoordt), terwijl de uploads falen en opnieuw geprobeerd worden. De backoff van de
/// uploads houdt de vernieuwingen niet op (die hebben hun eigen baan en backoff), de eigenaar
/// wacht nergens op, writes gaan door; als de store weer antwoordt, staat alles erin
/// (10-12-2026: "replicatie en lease mag toch niet zo vast staan").
#[test]
fn a_slow_store_never_lets_the_lease_run_out() {
    let _sqlite = SQLITE
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    let bed = Bed::new("slow");
    let (mut heap, mut a) = (vec![0_u64; 4 << 20], vec![0_u8; 1 << 16]);
    let mut memory = Memory::new([Slot::new(&mut a)], 0, 1);
    let engine = engine(&mut heap, &mut memory);
    let verify = checker(&engine);
    let lines = Lines::default();
    let lanes = lanes_of(&bed, "a");
    let mut owner_bucket = bed.bucket();
    let owner_calls = owner_bucket.calls.clone();
    let w = bed.claim("a", &mut owner_bucket).unwrap();
    let generation = w.generation();
    let group = Group::new(
        bed.config(),
        Rc::new(RefCell::new(owner_bucket)),
        Rc::new(RefCell::new(w)),
        millis,
        Box::new(lines.clone()),
    )
    .with_offload(&lanes);
    assert!(!group.prepare("main.db", bed.local("a"), &verify).unwrap());
    let mut handle = bed.local("a");
    let mut vfs = group.vfs("main.db", &mut handle).unwrap();
    let mut db = engine.open_with(c"main.db", &mut vfs).unwrap();
    exec(&mut db, "CREATE TABLE t(v INTEGER)");
    bed.faults.lease_slow_ms.set(9_500);
    bed.faults.data_down.set(true);
    let mut rows = 0;
    for v in 0..60 {
        advance(1_000);
        group.keep_lease();
        rest_free(&group, &owner_calls).unwrap();
        assert_eq!(group.standing(), Standing::Valid, "{:?}", lines.since(0));
        exec(&mut db, &format!("INSERT INTO t VALUES ({v})"));
        rows += 1;
        lanes.run_all();
    }
    assert!(
        lines.has("step=upload error=Object(Transport)"),
        "{:?}",
        lines.since(0)
    );
    bed.faults.lease_slow_ms.set(0);
    bed.faults.data_down.set(false);
    for _ in 0..6 {
        advance(5_000);
        rest_free(&group, &owner_calls).unwrap();
        lanes.run_all();
    }
    rest_free(&group, &owner_calls).unwrap();
    assert!(!lines.has("lost"), "{:?}", lines.since(0));
    assert!(lines.has("published file=main.db"), "{:?}", lines.since(0));
    assert_eq!(group.writer().borrow().generation(), generation);
    drop(db);
    drop(vfs);
    group.flush().unwrap();
    assert!(!group.has_changes());
    release_group(&bed, group);
    assert_eq!(rows_restored(&bed, &engine, "b"), rows);
}

/// REVIEW v3.2.9, finding 6: one database whose lane job comes back with an
/// error that is neither transport nor the lease (here: its spool is gone;
/// equally `Unproven` or `Limit` from a maintenance round) ends the whole
/// flush. `Group::sync` returns on the error of `sync_lanes` before the
/// owner publishes the other databases, so a database with nothing wrong
/// stays unpublished at the close.
///
/// Expected: the flush still publishes `2026.db`. Actual: it returns the
/// error of `main.db` and `2026.db` is not published.
#[test]
fn review_a_failed_job_of_one_database_does_not_keep_the_flush_from_the_others() {
    let _sqlite = SQLITE
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    let bed = Bed::new("review-flush");
    let (mut heap, mut a) = (vec![0_u64; 4 << 20], vec![0_u8; 1 << 16]);
    let mut memory = Memory::new([Slot::new(&mut a)], 0, 1);
    let engine = engine(&mut heap, &mut memory);
    let verify = checker(&engine);
    let lines = Lines::default();
    let lanes = lanes_of(&bed, "a");
    let mut owner_bucket = bed.bucket();
    let w = bed.claim("a", &mut owner_bucket).unwrap();
    let group = Group::new(
        bed.config(),
        Rc::new(RefCell::new(owner_bucket)),
        Rc::new(RefCell::new(w)),
        millis,
        Box::new(lines.clone()),
    )
    .with_offload(&lanes);
    assert!(!group.prepare("main.db", bed.local("a"), &verify).unwrap());
    assert!(!group.prepare("2026.db", bed.local("a"), &verify).unwrap());
    {
        // As SQLite creates an attached file: empty.
        let mut local = bed.local("a");
        let id = local.open(c"2026.db", OpenFlags(0x106)).unwrap();
        local.close(id).unwrap();
    }
    {
        let mut handle = bed.local("a");
        let mut vfs = group.vfs("main.db", &mut handle).unwrap();
        let mut db = engine.open_with(c"main.db", &mut vfs).unwrap();
        exec(
            &mut db,
            "CREATE TABLE t(v INTEGER); INSERT INTO t VALUES (1)",
        );
    }
    // The capture of main.db is taken; its upload waits on the data lane.
    advance(15_000);
    group.rest().unwrap();
    assert_eq!(lanes.data.borrow().len(), 1, "the upload of main.db");
    // Its spool is lost before the lane gets to it.
    std::fs::remove_file(bed.root.join("a/demo/main.db.replica-capture")).unwrap();
    // Meanwhile the year file gets its first write.
    {
        let mut year = bed.local("a");
        let mut vfs = group.vfs("2026.db", &mut year).unwrap();
        let mut db = engine.open_with(c"2026.db", &mut vfs).unwrap();
        exec(
            &mut db,
            "CREATE TABLE y(v INTEGER); INSERT INTO y VALUES (1)",
        );
    }
    // The close: everything that can be published, is.
    let flushed = group.flush();
    assert!(
        lines.has("published file=2026.db"),
        "flush gave {flushed:?} and left 2026.db unpublished: {:?}",
        lines.since(0)
    );
}

/// REVIEW v3.2.9, finding 7: releasing the lease does not stop a job that is
/// still on a lane. `Group::close` hands the lease back by name
/// (`Held::Named`) while a `Publishing` on the data lane still shares the
/// `Writer`; nobody marks that Writer lost, its write deadline is up to two
/// thirds of the term away, so `Publishing::put` passes its fence and writes
/// the manifest (and `current`) after the lease object is gone and a
/// successor may have claimed it and restored the older state.
///
/// Expected: nothing reaches the store under a released lease. Actual: the
/// snapshot manifest and `current` land after the release.
#[test]
fn review_no_manifest_lands_after_the_lease_is_released() {
    let _sqlite = SQLITE
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    let bed = Bed::new("review-release");
    let (mut heap, mut a) = (vec![0_u64; 4 << 20], vec![0_u8; 1 << 16]);
    let mut memory = Memory::new([Slot::new(&mut a)], 0, 1);
    let engine = engine(&mut heap, &mut memory);
    let verify = checker(&engine);
    let lines = Lines::default();
    let lanes = lanes_of(&bed, "a");
    let mut owner_bucket = bed.bucket();
    let w = bed.claim("a", &mut owner_bucket).unwrap();
    let group = Group::new(
        bed.config(),
        Rc::new(RefCell::new(owner_bucket)),
        Rc::new(RefCell::new(w)),
        millis,
        Box::new(lines.clone()),
    )
    .with_offload(&lanes);
    assert!(!group.prepare("main.db", bed.local("a"), &verify).unwrap());
    {
        let mut handle = bed.local("a");
        let mut vfs = group.vfs("main.db", &mut handle).unwrap();
        let mut db = engine.open_with(c"main.db", &mut vfs).unwrap();
        exec(
            &mut db,
            "CREATE TABLE t(v INTEGER); INSERT INTO t VALUES (1)",
        );
    }
    // Capture, upload, and the manifest PUT waits on the data lane.
    advance(15_000);
    group.rest().unwrap();
    lanes.run_all();
    group.rest().unwrap();
    assert_eq!(lanes.data.borrow().len(), 1, "the manifest is on its way");
    let current = "replica/demo/main.db/current";
    assert_eq!(bed.bucket().get(current, 255), Err(StoreError::Missing));
    // The host closes and releases; a successor claims at once.
    let held = group.close().unwrap();
    assert!(
        matches!(held, Held::Named { .. }),
        "the job shares the Writer"
    );
    let (out, _) = group::release(&mut bed.bucket(), &bed.config().lease_key(), TTL, held);
    out.unwrap();
    let mut successor = bed.bucket();
    assert!(
        bed.claim("b", &mut successor).is_some(),
        "the lease is free"
    );
    // The lane gets to the old owner's job.
    advance(1_000);
    lanes.run_all();
    assert_eq!(
        bed.bucket().get(current, 255),
        Err(StoreError::Missing),
        "the old owner published after it released the lease, under the successor's term"
    );
}
