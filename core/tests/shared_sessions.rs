//! De proef van stap 5 (EasyFlor, `docs/losse-jobs-plan.md`): meer
//! lees-schrijfverbindingen, elk op een eigen core (hier: een thread),
//! schrijven om de beurt via één replica-handle per bestand op core 0.
//!
//! - **Het loket** (core 0, een eigen thread) bezit de replica-[`Vfs`] met één
//!   handvat per bestand, de sloten van alle sessies ([`Gate`]: lezers,
//!   het schrijfrecht met een rij, de commit die lezers uitsluit) en de pomp
//!   (capture, versturen, bevestigen; alleen als niemand schrijft). Het voert
//!   elk bericht uit in de volgorde van aankomst; een slot dat niet vrij is,
//!   krijgt zijn antwoord later.
//! - **Een sessie** is een verbinding uit `Engine::open_shared_with`
//!   (`locking_mode=NORMAL`). Haar opslag ([`Session`]) stuurt elke aanroep
//!   als bericht naar het loket, behalve wat ze zelf weet: zonder schrijfrecht
//!   is er geen journal (de proef op een heet journal), en zolang de versie
//!   van het loket (een atomic, zonder bericht te lezen) niet veranderde,
//!   zijn de change counter en de maat die van de vorige keer.
//! - **Een job** vraagt het schrijfrecht vooraf (een bekende schrijver), of
//!   schrijft zonder en krijgt dan `SQLITE_BUSY` van zijn eerste write als een
//!   ander het recht heeft; dan vraagt hij het, zonder leesslot, en begint
//!   opnieuw als er sinds zijn eerste lezing gecommit is (`again`).
//!
//! De SQLite-runtime is procesglobaal: de toetsen in deze binary lopen om de
//! beurt. De meting draait op verzoek, in release:
//! `cargo test --release -p replica-core --test shared_sessions -- --ignored --nocapture`.
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]
mod support;
use replica_core::{
    archive::{self, Fetch},
    host::{Dir as Bucket, DirLease},
    local::Name,
    owner::{Config, Replica, Vfs},
    time::Time,
    writer::{self, Lease, Role},
};
use replica_sqlite::{
    Connection, Engine, Error as SqlError, FileId, Lock, OpenFlags, Storage, Threads, Value,
    host::Dir,
};
use std::{
    cell::{Cell, RefCell},
    collections::{BTreeSet, VecDeque},
    ffi::{CStr, CString},
    path::{Path, PathBuf},
    rc::Rc,
    sync::{
        Arc, Mutex,
        atomic::{AtomicU64, Ordering},
        mpsc::{Receiver, Sender, channel},
    },
    thread,
    time::{Duration, Instant},
};

type Fallible<T = ()> = Result<T, Box<dyn std::error::Error + Send + Sync>>;
/// Fouten van replica-core en de store hebben alleen `Debug`.
fn e<E: std::fmt::Debug>(e: E) -> Box<dyn std::error::Error + Send + Sync> {
    format!("{e:?}").into()
}

/// Eén runtime tegelijk in dit proces.
static RUNTIME: Mutex<()> = Mutex::new(());
/// De database van de tenant.
const DB: &CStr = c"db.sqlite";
const BUSY: SqlError = SqlError { code: 5 };

// ---------------------------------------------------------------- berichten

/// Wat een sessie aan core 0 vraagt.
enum Ask {
    /// Het antwoordkanaal van een sessie (alleen over de draad).
    Hello(Sender<Answer>),
    Open(CString, i32),
    Close(u32),
    Read(u32, u64, usize),
    /// Zonder antwoord: een fout komt bij de volgende sync, read of close
    /// van die sessie (zoals een schrijfbuffer die bij fsync faalt). SQLite
    /// synct het journal vóór de database en de database vóór het einde van
    /// de commit, dus een verloren write wordt nooit stil een commit.
    Write(u32, u64, Vec<u8>),
    Truncate(u32, u64),
    Sync(u32, i32),
    Size(u32),
    Remove(CString, bool),
    Exists(CString),
    Lock(Lock),
    /// Zonder antwoord: de volgorde per sessie is die van aankomst.
    Unlock(Lock),
    /// Het schrijfrecht, zonder leesslot; kan wachten.
    Right,
    /// Zonder antwoord.
    Release,
    /// Een publicatie nu (de pomp wacht tot niemand schrijft).
    Publish,
}
/// Soorten berichten, voor de tellers.
const KINDS: usize = 15;
const NAMES: [&str; KINDS] = [
    "open", "close", "read", "write", "truncate", "sync", "size", "remove", "exists", "lock",
    "unlock", "reserved", "right", "release", "publish",
];
const READ: usize = 2;
const WRITE: usize = 3;
const SYNC: usize = 5;
const LOCK: usize = 9;
const UNLOCK: usize = 10;
impl Ask {
    fn kind(&self) -> usize {
        match self {
            Ask::Hello(_) | Ask::Open(..) => 0,
            Ask::Close(_) => 1,
            Ask::Read(..) => 2,
            Ask::Write(..) => 3,
            Ask::Truncate(..) => 4,
            Ask::Sync(..) => 5,
            Ask::Size(_) => 6,
            Ask::Remove(..) => 7,
            Ask::Exists(_) => 8,
            Ask::Lock(_) => 9,
            Ask::Unlock(_) => 10,
            Ask::Right => 12,
            Ask::Release => 13,
            Ask::Publish => 14,
        }
    }
}
#[derive(Debug)]
enum Answer {
    Done,
    Id(u32),
    Bytes(Vec<u8>),
    Size(u64),
    Yes(bool),
    Fail(i32),
    /// De generatie van de laatste publicatie.
    Published(String),
}
impl Answer {
    fn done(self) -> replica_sqlite::Result {
        match self {
            Answer::Done => Ok(()),
            Answer::Fail(code) => Err(SqlError { code }),
            other => panic!("{other:?}"),
        }
    }
}
fn result(r: replica_sqlite::Result) -> Answer {
    match r {
        Ok(()) => Answer::Done,
        Err(e) => Answer::Fail(e.code),
    }
}

// ------------------------------------------------------------------ de gate

/// De sloten van alle sessies op de database, en het schrijfrecht met zijn
/// rij. Op core 0; een antwoord dat moet wachten, komt uit [`Gate::wake`].
#[derive(Default)]
struct Gate {
    level: Vec<Lock>,
    right: Option<usize>,
    queue: VecDeque<usize>,
    /// Wacht op EXCLUSIVE: nieuwe lezers wachten.
    pending: Option<usize>,
    /// Wachten op SHARED tot de commit klaar is.
    readers: Vec<usize>,
    busy: u64,
    waited_shared: u64,
    waited_exclusive: u64,
    waited_right: u64,
    /// SHARED gegeven terwijl een ander schreef (RESERVED): lezen naast een
    /// lopende schrijftransactie.
    beside_writer: u64,
    /// De meeste lezers tegelijk.
    most_readers: u64,
}
impl Gate {
    fn at(&mut self, who: usize) -> &mut Lock {
        if self.level.len() <= who {
            self.level.resize(who + 1, Lock::None);
        }
        &mut self.level[who]
    }
    fn others(&self, who: usize, least: Lock) -> bool {
        self.level
            .iter()
            .enumerate()
            .any(|(i, l)| i != who && *l >= least)
    }
    fn lock(&mut self, who: usize, level: Lock) -> Option<Answer> {
        match level {
            Lock::None => Some(Answer::Done),
            Lock::Shared => {
                if self.pending.is_some() || self.others(who, Lock::Pending) {
                    self.readers.push(who);
                    self.waited_shared += 1;
                    None
                } else {
                    *self.at(who) = Lock::Shared;
                    self.count_readers(who);
                    Some(Answer::Done)
                }
            }
            // Het schrijfrecht: van deze sessie, of vrij zonder rij (dan
            // neemt ze het). Ze houdt SHARED, dus sinds haar lezing kon
            // niemand committen. Anders BUSY: haar statement verandert niets.
            Lock::Reserved => {
                if self.right == Some(who) || (self.right.is_none() && self.queue.is_empty()) {
                    self.right = Some(who);
                    *self.at(who) = Lock::Reserved;
                    Some(Answer::Done)
                } else {
                    self.busy += 1;
                    Some(Answer::Fail(BUSY.code))
                }
            }
            Lock::Pending | Lock::Exclusive => {
                if self.right != Some(who) {
                    return Some(Answer::Fail(SqlError::MISUSE.code));
                }
                if self.others(who, Lock::Shared) {
                    self.pending = Some(who);
                    self.waited_exclusive += 1;
                    None
                } else {
                    *self.at(who) = Lock::Exclusive;
                    Some(Answer::Done)
                }
            }
        }
    }
    fn count_readers(&mut self, who: usize) {
        if self.others(who, Lock::Reserved) {
            self.beside_writer += 1;
        }
        let n = self.level.iter().filter(|l| **l >= Lock::Shared).count() as u64;
        self.most_readers = self.most_readers.max(n);
    }
    /// `true`: de sessie kwam uit EXCLUSIVE, de database kan veranderd zijn.
    fn unlock(&mut self, who: usize, level: Lock) -> bool {
        let was = *self.at(who);
        *self.at(who) = level;
        was >= Lock::Pending
    }
    fn right(&mut self, who: usize) -> Option<Answer> {
        if *self.at(who) != Lock::None {
            // Wachten met een leesslot kan een commit voor altijd ophouden.
            return Some(Answer::Fail(SqlError::MISUSE.code));
        }
        if self.right == Some(who) {
            return Some(Answer::Done);
        }
        if self.right.is_none() && self.queue.is_empty() {
            self.right = Some(who);
            Some(Answer::Done)
        } else {
            self.queue.push_back(who);
            self.waited_right += 1;
            None
        }
    }
    fn release(&mut self, who: usize) {
        if self.right == Some(who) {
            assert!(
                *self.at(who) <= Lock::Shared,
                "release midden in een schrijftransactie"
            );
            self.right = None;
        }
    }
    fn wake(&mut self, out: &mut Vec<(usize, Answer)>) {
        if let Some(p) = self.pending
            && !self.others(p, Lock::Shared)
        {
            *self.at(p) = Lock::Exclusive;
            self.pending = None;
            out.push((p, Answer::Done));
        }
        if self.pending.is_none() && !self.others(usize::MAX, Lock::Pending) {
            for r in core::mem::take(&mut self.readers) {
                *self.at(r) = Lock::Shared;
                self.count_readers(r);
                out.push((r, Answer::Done));
            }
        }
        if self.right.is_none()
            && let Some(next) = self.queue.pop_front()
        {
            self.right = Some(next);
            out.push((next, Answer::Done));
        }
    }
    /// Niemand schrijft: geen recht uitgegeven, niemand boven SHARED.
    fn quiet(&self) -> bool {
        self.right.is_none() && !self.others(usize::MAX, Lock::Reserved)
    }
}

// ---------------------------------------------------------------- het loket

/// De tenant van één proef: lease, replica, lokale map en store.
struct Tenant {
    _lease: Lease,
    r: Replica,
    local: Dir,
    bucket: Bucket,
}
fn now() -> Time {
    let d = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap();
    Time::unix(d.as_secs() as i64, d.subsec_nanos()).unwrap()
}
fn config() -> Config {
    Config::new(
        "proef/tenant",
        &"3".repeat(64),
        Name::new("db.sqlite").unwrap(),
        65536,
    )
    .unwrap()
}
impl Tenant {
    fn new(root: &Path) -> Fallible<Self> {
        let mut bucket = Bucket::new(root.join("bucket")).map_err(e)?;
        let mut local = Dir::volatile(root.join("local"))?;
        let mut lease = DirLease::new(&bucket, "proef/tenant/lease").map_err(e)?;
        let mono = replica_sqlite::host::monotonic_millis();
        let Role::Writer(w) =
            writer::claim(&mut local, &mut lease, "node-a", 600_000, now(), mono).map_err(e)?
        else {
            return Err("an empty lease makes a writer".into());
        };
        let r = Replica::prepare(
            &mut local,
            &mut bucket,
            w.right(),
            config(),
            now(),
            |_, _| panic!("an empty bucket needs no restore"),
        )
        .map_err(e)?;
        Ok(Self {
            _lease: w,
            r,
            local,
            bucket,
        })
    }
}

/// Wat het loket telde.
#[derive(Debug, Default)]
struct Report {
    asks: [u64; KINDS],
    busy: u64,
    waited_shared: u64,
    waited_exclusive: u64,
    waited_right: u64,
    beside_writer: u64,
    most_readers: u64,
    published: u64,
    generation: Option<String>,
}

/// Core 0: één replica-handle per bestand, de gate, de pomp.
struct Loket<'a> {
    vfs: Vfs<'a, Dir>,
    tenant: Tenant,
    /// Naam, handvat bij de Vfs, aantal sessies die het open hebben.
    files: Vec<(CString, u32, usize)>,
    gate: Gate,
    version: Arc<AtomicU64>,
    /// Per sessie de eerste fout van een write zonder antwoord.
    failed: Vec<Option<i32>>,
    /// De pomp publiceert om de zoveel tijd als niemand schrijft.
    every: Option<Duration>,
    last: Instant,
    report: Report,
}
impl<'a> Loket<'a> {
    fn new(
        vfs: Vfs<'a, Dir>,
        tenant: Tenant,
        version: Arc<AtomicU64>,
        every: Option<Duration>,
    ) -> Self {
        Self {
            vfs,
            tenant,
            files: Vec::new(),
            failed: Vec::new(),
            gate: Gate::default(),
            version,
            every,
            last: Instant::now(),
            report: Report::default(),
        }
    }
    /// Eén bericht; de antwoorden (ook uitgestelde van anderen) per sessie.
    fn handle(&mut self, who: usize, ask: Ask) -> Vec<(usize, Answer)> {
        let kind = ask.kind();
        self.report.asks[kind] += 1;
        let now = match ask {
            Ask::Hello(_) => None,
            Ask::Open(name, flags) => Some(self.open(name, flags)),
            Ask::Close(id) => Some(self.close(id)),
            Ask::Read(id, offset, len) => {
                let mut buf = vec![0; len];
                Some(match self.vfs.read(FileId(id), offset, &mut buf) {
                    Ok(n) => {
                        buf.truncate(n);
                        Answer::Bytes(buf)
                    }
                    Err(e) => Answer::Fail(e.code),
                })
            }
            Ask::Write(id, offset, data) => {
                if let Err(e) = self.vfs.write(FileId(id), offset, &data) {
                    if self.failed.len() <= who {
                        self.failed.resize(who + 1, None);
                    }
                    self.failed[who].get_or_insert(e.code);
                }
                None
            }
            Ask::Truncate(id, size) => Some(result(self.vfs.truncate(FileId(id), size))),
            Ask::Sync(id, flags) => Some(result(self.vfs.sync(FileId(id), flags))),
            Ask::Size(id) => Some(match self.vfs.size(FileId(id)) {
                Ok(n) => Answer::Size(n),
                Err(e) => Answer::Fail(e.code),
            }),
            Ask::Remove(name, dir) => Some(result(self.vfs.remove(&name, dir))),
            Ask::Exists(name) => Some(match self.vfs.exists(&name) {
                Ok(y) => Answer::Yes(y),
                Err(e) => Answer::Fail(e.code),
            }),
            Ask::Lock(level) => self.gate.lock(who, level),
            Ask::Unlock(level) => {
                // De versie gaat omhoog vóór een wachtende lezer zijn slot
                // krijgt (wake hieronder).
                if self.gate.unlock(who, level) {
                    self.version.fetch_add(1, Ordering::Release);
                }
                None
            }
            Ask::Right => self.gate.right(who),
            Ask::Release => {
                self.gate.release(who);
                None
            }
            Ask::Publish => {
                assert!(self.gate.quiet(), "publish while a session writes");
                self.publish();
                Some(Answer::Published(
                    self.report.generation.clone().unwrap_or_default(),
                ))
            }
        };
        let mut out = Vec::new();
        if let Some(a) = now {
            let failed = self.failed.get_mut(who).and_then(Option::take);
            match (failed, kind) {
                (Some(code), READ | SYNC | 1) => out.push((who, Answer::Fail(code))),
                (Some(code), _) => {
                    self.failed[who] = Some(code);
                    out.push((who, a));
                }
                (None, _) => out.push((who, a)),
            }
        }
        self.gate.wake(&mut out);
        if let Some(every) = self.every
            && self.gate.quiet()
            && self.last.elapsed() >= every
        {
            self.publish();
        }
        out
    }
    fn open(&mut self, name: CString, flags: i32) -> Answer {
        if let Some(f) = self.files.iter_mut().find(|f| f.0 == name) {
            f.2 += 1;
            return Answer::Id(f.1);
        }
        match self.vfs.open(&name, OpenFlags(flags)) {
            Ok(id) => {
                self.files.push((name, id.0, 1));
                Answer::Id(id.0)
            }
            Err(e) => Answer::Fail(e.code),
        }
    }
    fn close(&mut self, id: u32) -> Answer {
        let Some(i) = self.files.iter().position(|f| f.1 == id) else {
            return Answer::Fail(SqlError::IO.code);
        };
        self.files[i].2 -= 1;
        if self.files[i].2 > 0 {
            return Answer::Done;
        }
        self.files.remove(i);
        result(self.vfs.close(FileId(id)))
    }
    /// De pomp zoals core 0 hem nu draait, in rust: capture, versturen,
    /// bevestigen (en onderhoud).
    fn publish(&mut self) {
        let t = &mut self.tenant;
        let synced = support::sync(&mut t.r, &mut t.local, &mut t.bucket, now()).unwrap();
        if synced.published {
            self.report.published += 1;
        }
        self.report.generation = Some(t.r.try_marker().unwrap().generation.clone());
        self.last = Instant::now();
    }
    fn finish(mut self) -> Report {
        self.report.busy = self.gate.busy;
        self.report.waited_shared = self.gate.waited_shared;
        self.report.waited_exclusive = self.gate.waited_exclusive;
        self.report.waited_right = self.gate.waited_right;
        self.report.beside_writer = self.gate.beside_writer;
        self.report.most_readers = self.gate.most_readers;
        self.report
    }
}

/// Core 0 als thread: bouwt de tenant, beantwoordt berichten tot elke
/// zender weg is.
fn core0(
    root: &Path,
    rx: &Receiver<(usize, Ask)>,
    version: Arc<AtomicU64>,
    every: Option<Duration>,
) -> Fallible<Report> {
    let tenant = Tenant::new(root)?;
    let mut sql_side = Dir::volatile(root.join("local"))?;
    let vfs = tenant.r.vfs(&mut sql_side).map_err(e)?;
    let mut loket = Loket::new(vfs, tenant, version, every);
    let mut answers: Vec<Option<Sender<Answer>>> = Vec::new();
    while let Ok((who, ask)) = rx.recv() {
        if let Ask::Hello(tx) = ask {
            if answers.len() <= who {
                answers.resize_with(who + 1, || None);
            }
            answers[who] = Some(tx);
            continue;
        }
        for (w, a) in loket.handle(who, ask) {
            if let Some(Some(tx)) = answers.get(w) {
                let _ = tx.send(a);
            }
        }
    }
    Ok(loket.finish())
}

// --------------------------------------------------------------- de sessie

/// Hoe een sessie het loket bereikt.
trait Link {
    fn ask(&self, who: usize, ask: Ask) -> Answer;
    fn tell(&self, who: usize, ask: Ask);
}
/// Over een draad naar core 0 (x ≥ 1).
struct Wire {
    tx: Sender<(usize, Ask)>,
    rx: Receiver<Answer>,
}
impl Wire {
    fn new(who: usize, to: &Sender<(usize, Ask)>) -> Self {
        let (atx, rx) = channel();
        to.send((who, Ask::Hello(atx))).unwrap();
        Self { tx: to.clone(), rx }
    }
}
impl Link for Wire {
    fn ask(&self, who: usize, ask: Ask) -> Answer {
        self.tx.send((who, ask)).unwrap();
        self.rx.recv().unwrap()
    }
    fn tell(&self, who: usize, ask: Ask) {
        self.tx.send((who, ask)).unwrap();
    }
}
/// Het loket op dezelfde thread (x = 0): een gewone aanroep.
struct Direct<'a>(RefCell<Loket<'a>>);
impl Link for Direct<'_> {
    fn ask(&self, who: usize, ask: Ask) -> Answer {
        let out = self.0.borrow_mut().handle(who, ask);
        out.into_iter()
            .find(|(w, _)| *w == who)
            .map(|(_, a)| a)
            .expect("one session on one thread never waits")
    }
    fn tell(&self, who: usize, ask: Ask) {
        let _ = self.0.borrow_mut().handle(who, ask);
    }
}

/// Wat een sessie vroeg, en wat ze zelf wist.
#[derive(Clone, Copy, Debug, Default)]
struct Stats {
    asks: [u64; KINDS],
    /// Daarvan berichten waarop de sessie wachtte (de rest: zonder antwoord).
    waits: u64,
    /// Zelf beantwoord: de proef op een heet journal (`exists`, `reserved`),
    /// de change counter, de maat.
    own_exists: u64,
    own_header: u64,
    own_size: u64,
}
impl Stats {
    fn minus(self, before: Self) -> Self {
        let mut out = self;
        for (o, b) in out.asks.iter_mut().zip(before.asks) {
            *o -= b;
        }
        out.waits -= before.waits;
        out.own_exists -= before.own_exists;
        out.own_header -= before.own_header;
        out.own_size -= before.own_size;
        out
    }
    fn messages(&self) -> u64 {
        self.asks.iter().sum()
    }
    fn line(&self) -> String {
        let mut s = String::new();
        for (n, c) in NAMES.iter().zip(self.asks) {
            if c > 0 {
                s.push_str(&format!("{n}={c} "));
            }
        }
        format!(
            "{s}| own: exists={} header={} size={}",
            self.own_exists, self.own_header, self.own_size
        )
    }
}

/// De opslag van een sessie op een worker-core.
struct Session<L: Link> {
    who: usize,
    link: Rc<L>,
    version: Arc<AtomicU64>,
    /// Deze sessie heeft het schrijfrecht (gedeeld met haar job).
    right: Rc<Cell<bool>>,
    main: Option<u32>,
    /// De change counter (16 bytes op offset 24) en de maat, bij de versie.
    header: Option<(u64, [u8; 16])>,
    size: Option<(u64, u64)>,
    stats: Rc<Cell<Stats>>,
    rng: u64,
}
impl<L: Link> Session<L> {
    fn new(who: usize, link: Rc<L>, version: Arc<AtomicU64>) -> Self {
        Self {
            who,
            link,
            version,
            right: Rc::default(),
            main: None,
            header: None,
            size: None,
            stats: Rc::default(),
            rng: 0x9E37_79B9_7F4A_7C15 ^ (who as u64 + 1),
        }
    }
    fn count(&self, f: impl FnOnce(&mut Stats)) {
        let mut s = self.stats.get();
        f(&mut s);
        self.stats.set(s);
    }
    fn ask(&self, ask: Ask) -> Answer {
        let kind = ask.kind();
        self.count(|s| {
            s.asks[kind] += 1;
            s.waits += 1;
        });
        self.link.ask(self.who, ask)
    }
    fn tell(&self, ask: Ask) {
        let kind = ask.kind();
        self.count(|s| s.asks[kind] += 1);
        self.link.tell(self.who, ask);
    }
    fn is_main(&self, file: FileId) -> bool {
        self.main == Some(file.0)
    }
}
impl<L: Link> Storage for Session<L> {
    fn lock(&mut self, _: FileId, level: Lock) -> replica_sqlite::Result {
        self.ask(Ask::Lock(level)).done()?;
        if level == Lock::Reserved {
            self.right.set(true);
        }
        Ok(())
    }
    fn unlock(&mut self, _: FileId, level: Lock) -> replica_sqlite::Result {
        self.tell(Ask::Unlock(level));
        Ok(())
    }
    /// Alleen gevraagd als er een journal ligt (of open is) en SQLite wil
    /// weten of het heet is. Zolang de tenant open is, is het dat nooit (zie
    /// `exists`): "een ander schrijft" is altijd juist genoeg.
    fn reserved(&mut self, _: FileId) -> replica_sqlite::Result<bool> {
        self.count(|s| s.own_exists += 1);
        Ok(true)
    }
    fn open(&mut self, name: &CStr, flags: OpenFlags) -> replica_sqlite::Result<FileId> {
        match self.ask(Ask::Open(name.to_owned(), flags.0)) {
            Answer::Id(id) => {
                if name == DB {
                    self.main = Some(id);
                }
                Ok(FileId(id))
            }
            other => Err(other.done().err().unwrap_or(SqlError::IO)),
        }
    }
    fn close(&mut self, file: FileId) -> replica_sqlite::Result {
        if self.is_main(file) {
            self.main = None;
        }
        self.ask(Ask::Close(file.0)).done()
    }
    fn read(&mut self, file: FileId, offset: u64, dst: &mut [u8]) -> replica_sqlite::Result<usize> {
        let counter = self.is_main(file) && offset == 24 && dst.len() == 16;
        // De sessie houdt SHARED: niemand commit nu, de versie staat stil.
        let v = self.version.load(Ordering::Acquire);
        if counter
            && let Some((at, bytes)) = self.header
            && at == v
        {
            dst.copy_from_slice(&bytes);
            self.count(|s| s.own_header += 1);
            return Ok(16);
        }
        match self.ask(Ask::Read(file.0, offset, dst.len())) {
            Answer::Bytes(b) => {
                dst[..b.len()].copy_from_slice(&b);
                if counter && b.len() == 16 {
                    let mut h = [0; 16];
                    h.copy_from_slice(&b);
                    self.header = Some((v, h));
                }
                Ok(b.len())
            }
            other => Err(other.done().err().unwrap_or(SqlError::IO)),
        }
    }
    fn write(&mut self, file: FileId, offset: u64, src: &[u8]) -> replica_sqlite::Result {
        if self.is_main(file) {
            self.header = None;
            self.size = None;
        }
        self.tell(Ask::Write(file.0, offset, src.to_vec()));
        Ok(())
    }
    fn truncate(&mut self, file: FileId, size: u64) -> replica_sqlite::Result {
        if self.is_main(file) {
            self.header = None;
            self.size = None;
        }
        self.ask(Ask::Truncate(file.0, size)).done()
    }
    fn sync(&mut self, file: FileId, flags: i32) -> replica_sqlite::Result {
        self.ask(Ask::Sync(file.0, flags)).done()
    }
    fn size(&mut self, file: FileId) -> replica_sqlite::Result<u64> {
        let v = self.version.load(Ordering::Acquire);
        if self.is_main(file)
            && let Some((at, n)) = self.size
            && at == v
        {
            self.count(|s| s.own_size += 1);
            return Ok(n);
        }
        match self.ask(Ask::Size(file.0)) {
            Answer::Size(n) => {
                if self.is_main(file) {
                    self.size = Some((v, n));
                }
                Ok(n)
            }
            other => Err(other.done().err().unwrap_or(SqlError::IO)),
        }
    }
    fn remove(&mut self, name: &CStr, sync_directory: bool) -> replica_sqlite::Result {
        self.ask(Ask::Remove(name.to_owned(), sync_directory))
            .done()
    }
    fn rename(&mut self, _: &CStr, _: &CStr) -> replica_sqlite::Result {
        Err(SqlError::MISUSE)
    }
    fn exists(&mut self, name: &CStr) -> replica_sqlite::Result<bool> {
        // Een heet journal bestaat niet zolang de tenant open is: een
        // schrijver die faalt of stopt, rolt terug bij het sluiten van zijn
        // verbinding, en een journal van een vorig leven (een crash) speelt
        // de opener van de tenant terug vóór er een sessie is. Het journal
        // van een schrijver (PERSIST: het blijft liggen) is dus nooit heet.
        if name.to_bytes().ends_with(b"-journal") {
            self.count(|s| s.own_exists += 1);
            return Ok(false);
        }
        match self.ask(Ask::Exists(name.to_owned())) {
            Answer::Yes(y) => Ok(y),
            other => Err(other.done().err().unwrap_or(SqlError::IO)),
        }
    }
    fn random(&mut self, dst: &mut [u8]) -> replica_sqlite::Result {
        for b in dst {
            self.rng ^= self.rng << 13;
            self.rng ^= self.rng >> 7;
            self.rng ^= self.rng << 17;
            *b = self.rng as u8;
        }
        Ok(())
    }
    fn unix_millis(&mut self) -> replica_sqlite::Result<i64> {
        Ok(now().seconds() * 1000)
    }
    fn monotonic_millis(&mut self) -> replica_sqlite::Result<u64> {
        Ok(replica_sqlite::host::monotonic_millis())
    }
}

// ------------------------------------------------------------------- de job

/// Een sessie met haar verbinding, zoals een worker hem draait.
struct Worker<'e, 'a, L: Link> {
    db: Connection<'e, 'a, Session<L>>,
    who: usize,
    link: Rc<L>,
    right: Rc<Cell<bool>>,
    version: Arc<AtomicU64>,
    stats: Rc<Cell<Stats>>,
}
impl<'e, 'a, L: Link> Worker<'e, 'a, L> {
    fn open(engine: &'e Engine<'a, Dir>, s: &'e mut Session<L>) -> Fallible<Self> {
        let (who, link, right, version, stats) = (
            s.who,
            Rc::clone(&s.link),
            Rc::clone(&s.right),
            Arc::clone(&s.version),
            Rc::clone(&s.stats),
        );
        let db = engine.open_shared_with(DB, s)?;
        Ok(Self {
            db,
            who,
            link,
            right,
            version,
            stats,
        })
    }
    /// Het schrijfrecht vooraf, zonder leesslot.
    fn take_right(&mut self) {
        assert!(!self.right.get());
        let mut s = self.stats.get();
        s.asks[12] += 1;
        s.waits += 1;
        self.stats.set(s);
        self.link.ask(self.who, Ask::Right).done().unwrap();
        self.right.set(true);
    }
    fn release(&mut self) {
        if self.right.get() {
            let mut s = self.stats.get();
            s.asks[13] += 1;
            self.stats.set(s);
            self.link.tell(self.who, Ask::Release);
            self.right.set(false);
        }
    }
    fn integer(&mut self, sql: &CStr) -> replica_sqlite::Result<i64> {
        let mut s = self.db.prepare_cached(sql)?;
        assert!(s.step()?);
        let Value::Integer(n) = s.column(0)? else {
            panic!("integer expected")
        };
        Ok(n)
    }
    fn insert(&mut self, seq: i64, len: usize) -> replica_sqlite::Result {
        let mut s = self.db.prepare_cached(
            c"INSERT INTO item(who, seq, payload) VALUES(?1, ?2, randomblob(?3))",
        )?;
        s.bind(1, Value::Integer(self.who as i64))?;
        s.bind(2, Value::Integer(seq))?;
        s.bind(3, Value::Integer(len as i64))?;
        assert!(!s.step()?);
        Ok(())
    }
}

fn integrity<B: Storage>(db: &mut Connection<'_, '_, B>) {
    let mut s = db.prepare(c"PRAGMA integrity_check").unwrap();
    assert!(s.step().unwrap());
    assert_eq!(s.column(0).unwrap(), Value::Text("ok"));
}

struct Rng(u64);
impl Rng {
    fn below(&mut self, n: u64) -> u64 {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        self.0 % n
    }
}

/// Wat één worker deed.
#[derive(Debug, Default)]
struct Done {
    /// De `seq` van elke gecommitte insert van deze worker.
    committed: Vec<i64>,
    /// Lees-dan-schrijf-jobs gecommit (die tellen `counter` k=2 op).
    rmw: i64,
    /// Begon opnieuw: tussen lezen en het recht had een ander gecommit.
    again: u64,
    /// Een write zonder recht kreeg BUSY.
    busy: u64,
    reads: u64,
    rollbacks: u64,
    constraint: u64,
    stats: Stats,
}

/// De jobs van één worker, in willekeurige volgorde.
///
/// `check`: een lees-dan-schrijf-job leest opnieuw als er sinds zijn eerste
/// lezing gecommit is. Zonder (de tegenproef) raakt hij updates kwijt.
fn jobs<L: Link>(w: &mut Worker<'_, '_, L>, n: usize, seed: u64, check: bool) -> Fallible<Done> {
    let mut rng = Rng(seed);
    let mut done = Done::default();
    let mut seq = 0;
    for _ in 0..n {
        match rng.below(100) {
            // Lezen: één leestransactie met meer statements; de stand moet
            // in zichzelf kloppen (elke insert telt k=1 op, atomair).
            0..35 => {
                w.db.execute(c"BEGIN")?;
                let items = w.integer(c"SELECT count(*) FROM item")?;
                let k1 = w.integer(c"SELECT v FROM counter WHERE k = 1")?;
                let _ = w.integer(c"SELECT count(*) FROM item WHERE who = 0")?;
                let _ = w.integer(c"SELECT coalesce(sum(length(payload)), 0) FROM item")?;
                w.db.execute(c"COMMIT")?;
                assert_eq!(items, k1, "a torn read");
                done.reads += 1;
            }
            // Een bekende schrijver: het recht vooraf. Soms een statement
            // dat faalt (een dubbele sleutel) midden in de transactie.
            35..60 => {
                w.take_right();
                w.db.execute(c"BEGIN IMMEDIATE")?;
                seq += 1;
                w.insert(seq, 50 + rng.below(3000) as usize)?;
                w.db.execute(c"UPDATE counter SET v = v + 1 WHERE k = 1")?;
                if rng.below(4) == 0 {
                    let dup =
                        w.db.execute(c"INSERT INTO item(id, who, seq) VALUES(1, -1, -1)");
                    assert!(dup.is_err());
                    done.constraint += 1;
                }
                w.db.execute(c"COMMIT")?;
                w.release();
                done.committed.push(seq);
            }
            // Lezen, dan schrijven, zonder het recht vooraf.
            60..85 => {
                let v0 = w.version.load(Ordering::Acquire);
                let mut x = w.integer(c"SELECT v FROM counter WHERE k = 2")?;
                match w.db.execute(c"BEGIN IMMEDIATE") {
                    Ok(()) => {}
                    Err(e) if e == BUSY => {
                        done.busy += 1;
                        w.take_right();
                        w.db.execute(c"BEGIN IMMEDIATE")?;
                    }
                    Err(e) => return Err(e.into()),
                }
                // Met het recht (en SHARED) staat de versie stil.
                if check && w.version.load(Ordering::Acquire) != v0 {
                    done.again += 1;
                    x = w.integer(c"SELECT v FROM counter WHERE k = 2")?;
                }
                {
                    let mut s =
                        w.db.prepare_cached(c"UPDATE counter SET v = ?1 WHERE k = 2")?;
                    s.bind(1, Value::Integer(x + 1))?;
                    assert!(!s.step()?);
                }
                seq += 1;
                w.insert(seq, 50 + rng.below(500) as usize)?;
                w.db.execute(c"UPDATE counter SET v = v + 1 WHERE k = 1")?;
                w.db.execute(c"COMMIT")?;
                w.release();
                done.committed.push(seq);
                done.rmw += 1;
            }
            // Een terugdraai midden in een grote transactie: met een kleine
            // cache spilt hij (EXCLUSIVE midden in de transactie), en de
            // lezers wachten tot het journal teruggespeeld is.
            85..93 => {
                w.take_right();
                w.db.execute(c"PRAGMA cache_size = 16; BEGIN IMMEDIATE")?;
                for i in 0..200 {
                    w.insert(1_000_000 + i, 2000)?;
                }
                w.db.execute(c"UPDATE counter SET v = v + 1000 WHERE k = 1; ROLLBACK")?;
                w.db.execute(c"PRAGMA cache_size = -1000000")?;
                w.release();
                done.rollbacks += 1;
            }
            // Eén statement zonder transactie en zonder recht.
            _ => {
                seq += 1;
                loop {
                    w.db.execute(c"SAVEPOINT one")?;
                    let r = w
                        .insert(seq, 100)
                        .and_then(|()| w.db.execute(c"UPDATE counter SET v = v + 1 WHERE k = 1"));
                    match r {
                        Ok(()) => {
                            w.db.execute(c"RELEASE one")?;
                            break;
                        }
                        Err(e) if e == BUSY => {
                            w.db.execute(c"ROLLBACK TO one; RELEASE one")?;
                            done.busy += 1;
                            w.take_right();
                        }
                        Err(e) => return Err(e.into()),
                    }
                }
                w.release();
                done.committed.push(seq);
            }
        }
    }
    done.stats = w.stats.get();
    Ok(done)
}

/// De stand van de tenant: rijen, de tellers en een digest van de inhoud.
fn digest<B: Storage>(db: &mut Connection<'_, '_, B>) -> [i64; 5] {
    let mut s = db
        .prepare(
            c"SELECT count(*), coalesce(sum(who * 1000003 + seq), 0), coalesce(sum(length(payload)), 0),
                (SELECT v FROM counter WHERE k = 1), (SELECT v FROM counter WHERE k = 2) FROM item",
        )
        .unwrap();
    assert!(s.step().unwrap());
    let mut out = [0; 5];
    for (i, o) in out.iter_mut().enumerate() {
        let Value::Integer(n) = s.column(i as u32).unwrap() else {
            panic!("integer")
        };
        *o = n;
    }
    out
}

fn scratch(name: &str) -> PathBuf {
    let nanos = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    std::env::temp_dir().join(format!(
        "replica-shared-{}-{nanos}-{name}",
        std::process::id()
    ))
}

/// `n` workers met elk `per` jobs op één tenant, via core 0; daarna de
/// controles, een publicatie en een herstel uit de store.
fn turns(engine: &Engine<'_, Dir>, root: &Path, n: usize, per: usize, check: bool) -> Fallible {
    let version = Arc::new(AtomicU64::new(0));
    let (tx, rx) = channel::<(usize, Ask)>();
    let (report, done, live) = thread::scope(|scope| -> Fallible<_> {
        let core = {
            let version = Arc::clone(&version);
            scope.spawn(move || core0(root, &rx, version, Some(Duration::from_millis(20))))
        };
        // Het schema, door sessie n (de controleur).
        let link = Rc::new(Wire::new(n, &tx));
        let mut checker = Session::new(n, Rc::clone(&link), Arc::clone(&version));
        {
            let mut w = Worker::open(engine, &mut checker)?;
            w.take_right();
            w.db.execute(
                c"PRAGMA page_size = 4096;
                  CREATE TABLE item(id INTEGER PRIMARY KEY, who INTEGER, seq INTEGER, payload BLOB);
                  CREATE INDEX item_who ON item(who, seq);
                  CREATE TABLE counter(k INTEGER PRIMARY KEY, v INTEGER);
                  INSERT INTO counter VALUES(1, 0), (2, 0)",
            )?;
            w.release();
        }
        let started = Instant::now();
        let workers: Vec<_> = (0..n)
            .map(|who| {
                let (tx, version) = (tx.clone(), Arc::clone(&version));
                scope.spawn(move || -> Fallible<Done> {
                    let link = Rc::new(Wire::new(who, &tx));
                    let mut s = Session::new(who, link, version);
                    let mut w = Worker::open(engine, &mut s)?;
                    jobs(&mut w, per, 0xC0FF_EE00 + who as u64 * 7919, check)
                })
            })
            .collect();
        let done = workers
            .into_iter()
            .map(|t| t.join().map_err(|_| "a worker panicked")?)
            .collect::<Fallible<Vec<_>>>()?;
        let wall = started.elapsed();
        // De controleur: dezelfde engine, een eigen sessie.
        let live = {
            let mut w = Worker::open(engine, &mut checker)?;
            integrity(&mut w.db);
            let mut pairs = BTreeSet::new();
            {
                let mut s = w.db.prepare(c"SELECT who, seq FROM item")?;
                while s.step()? {
                    let Value::Integer(a) = s.column(0)? else {
                        panic!("integer")
                    };
                    let Value::Integer(b) = s.column(1)? else {
                        panic!("integer")
                    };
                    assert!(pairs.insert((a, b)), "a duplicated row ({a}, {b})");
                }
            }
            let want: BTreeSet<_> = done
                .iter()
                .enumerate()
                .flat_map(|(who, d)| d.committed.iter().map(move |s| (who as i64, *s)))
                .collect();
            assert_eq!(pairs, want, "lost or extra rows");
            digest(&mut w.db)
        };
        assert_eq!(live[0], live[3], "counter k=1 is the row count");
        let rmw: i64 = done.iter().map(|d| d.rmw).sum();
        if check {
            assert_eq!(live[4], rmw, "a lost update in read-then-write");
        } else {
            println!("without the check: {} of {rmw} updates lost", rmw - live[4]);
            assert!(live[4] < rmw, "the counter sees lost updates");
        }
        let generation = match link.ask(n, Ask::Publish) {
            Answer::Published(g) => g,
            other => panic!("{other:?}"),
        };
        drop(link);
        drop(checker);
        drop(tx);
        let mut report = core.join().map_err(|_| "core 0 panicked")??;
        report.generation = Some(generation);
        let jobs: usize = n * per;
        println!(
            "{n} sessions: {jobs} jobs in {} ms; rows {}; reads {} rollbacks {} constraint {} busy {} again {} | core 0: busy {} waited shared {} exclusive {} right {}, reads beside a writer {}, most readers {}, publications {}",
            wall.as_millis(),
            live[0],
            done.iter().map(|d| d.reads).sum::<u64>(),
            done.iter().map(|d| d.rollbacks).sum::<u64>(),
            done.iter().map(|d| d.constraint).sum::<u64>(),
            done.iter().map(|d| d.busy).sum::<u64>(),
            done.iter().map(|d| d.again).sum::<u64>(),
            report.busy,
            report.waited_shared,
            report.waited_exclusive,
            report.waited_right,
            report.beside_writer,
            report.most_readers,
            report.published,
        );
        Ok((report, done, live))
    })?;
    assert!(report.published >= 2, "{report:?}");
    assert!(done.iter().all(|d| d.stats.messages() > 0));

    // Herstel op een tweede node: de laatste publicatie, geverifieerd, en
    // dezelfde inhoud als live.
    let mut restored = None;
    archive::fetch(
        &mut Dir::volatile(root.join("restore"))?,
        &mut Bucket::new(root.join("bucket")).map_err(e)?,
        Fetch {
            namespace: "proef/tenant",
            generation: report.generation.as_deref().unwrap_or_default(),
            at: None,
            live: Name::new("db.sqlite").map_err(e)?,
            destination: Name::new("restored.sqlite").map_err(e)?,
            page_limit: 65536,
        },
        |b, name| {
            let mut db = engine.open_with(name.cstr()?, b)?;
            integrity(&mut db);
            restored = Some(digest(&mut db));
            Ok(())
        },
    )
    .map_err(e)?;
    assert_eq!(restored, Some(live), "the publication is the live database");
    Ok(())
}

#[test]
fn sessions_take_turns_through_one_replica_handle() -> Fallible {
    let _one = RUNTIME.lock().map_err(|_| "an earlier test failed")?;
    let root = scratch("turns");
    let mut heap = vec![0_u64; 4 * 1024 * 1024];
    let mut engine_dir = Dir::volatile(root.join("engine"))?;
    // SAFETY: De enige SQLite-runtime in dit proces (RUNTIME); geen thread is
    // in SQLite tijdens de start en de drop.
    let engine =
        unsafe { Engine::initialize_with(&mut heap, &mut engine_dir, 4096, Threads::Many) }?;
    for n in [2, 4] {
        turns(&engine, &root.join(format!("n{n}")), n, 300, true)?;
    }
    // De tegenproef: zonder de controle op de versie gaan updates verloren,
    // dus de teller hierboven had ze gezien.
    turns(&engine, &root.join("unchecked"), 4, 300, false)?;
    drop(engine);
    std::fs::remove_dir_all(&root)?;
    Ok(())
}

// ------------------------------------------------------------------ kosten

/// De eigenaar van nu, geteld: elke aanroep van SQLite op de replica-Vfs.
struct Counted<S> {
    inner: S,
    calls: Rc<Cell<[u64; KINDS]>>,
}
impl<S> Counted<S> {
    fn see(&self, kind: usize) {
        let mut c = self.calls.get();
        c[kind] += 1;
        self.calls.set(c);
    }
}
impl<S: Storage> Storage for Counted<S> {
    fn lock(&mut self, file: FileId, level: Lock) -> replica_sqlite::Result {
        self.see(LOCK);
        self.inner.lock(file, level)
    }
    fn unlock(&mut self, file: FileId, level: Lock) -> replica_sqlite::Result {
        self.see(UNLOCK);
        self.inner.unlock(file, level)
    }
    fn reserved(&mut self, file: FileId) -> replica_sqlite::Result<bool> {
        self.see(11);
        self.inner.reserved(file)
    }
    fn open(&mut self, name: &CStr, flags: OpenFlags) -> replica_sqlite::Result<FileId> {
        self.see(0);
        self.inner.open(name, flags)
    }
    fn close(&mut self, file: FileId) -> replica_sqlite::Result {
        self.see(1);
        self.inner.close(file)
    }
    fn read(&mut self, file: FileId, offset: u64, dst: &mut [u8]) -> replica_sqlite::Result<usize> {
        self.see(READ);
        self.inner.read(file, offset, dst)
    }
    fn write(&mut self, file: FileId, offset: u64, src: &[u8]) -> replica_sqlite::Result {
        self.see(WRITE);
        self.inner.write(file, offset, src)
    }
    fn truncate(&mut self, file: FileId, size: u64) -> replica_sqlite::Result {
        self.see(4);
        self.inner.truncate(file, size)
    }
    fn sync(&mut self, file: FileId, flags: i32) -> replica_sqlite::Result {
        self.see(SYNC);
        self.inner.sync(file, flags)
    }
    fn size(&mut self, file: FileId) -> replica_sqlite::Result<u64> {
        self.see(6);
        self.inner.size(file)
    }
    fn remove(&mut self, name: &CStr, sync_directory: bool) -> replica_sqlite::Result {
        self.see(7);
        self.inner.remove(name, sync_directory)
    }
    fn rename(&mut self, from: &CStr, to: &CStr) -> replica_sqlite::Result {
        self.inner.rename(from, to)
    }
    fn exists(&mut self, name: &CStr) -> replica_sqlite::Result<bool> {
        self.see(8);
        self.inner.exists(name)
    }
    fn random(&mut self, dst: &mut [u8]) -> replica_sqlite::Result {
        self.inner.random(dst)
    }
    fn unix_millis(&mut self) -> replica_sqlite::Result<i64> {
        self.inner.unix_millis()
    }
    fn monotonic_millis(&mut self) -> replica_sqlite::Result<u64> {
        self.inner.monotonic_millis()
    }
}
fn line(calls: &[u64; KINDS], per: u64) -> String {
    let mut s = String::new();
    for (n, c) in NAMES.iter().zip(calls) {
        if *c > 0 {
            s.push_str(&format!("{n}={:.1} ", *c as f64 / per as f64));
        }
    }
    s
}
fn minus(a: [u64; KINDS], b: [u64; KINDS]) -> [u64; KINDS] {
    let mut out = a;
    for (o, b) in out.iter_mut().zip(b) {
        *o -= b;
    }
    out
}

const SCHEMA: &CStr = c"PRAGMA page_size = 4096;
    CREATE TABLE item(id INTEGER PRIMARY KEY, who INTEGER, seq INTEGER, payload BLOB);
    CREATE INDEX item_who ON item(who, seq);
    CREATE TABLE counter(k INTEGER PRIMARY KEY, v INTEGER);
    INSERT INTO counter VALUES(1, 0), (2, 0);
    WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM n WHERE i < 2000)
    INSERT INTO item(who, seq, payload) SELECT -1, i, randomblob(400) FROM n";
/// Eén kleine save: een rij erbij en de teller op.
const SAVE: &CStr = c"BEGIN IMMEDIATE;
    INSERT INTO item(who, seq, payload) VALUES(0, 0, randomblob(200));
    UPDATE counter SET v = v + 1 WHERE k = 1;
    COMMIT";
/// Een puntlezing in een eigen leestransactie.
const POINT: &CStr = c"SELECT length(payload) FROM item WHERE id = 1000";

/// Wat één vorm kost per save en per leestransactie.
struct Cost {
    save_us: f64,
    read_us: f64,
}
fn per(d: Duration, n: u64) -> f64 {
    d.as_secs_f64() * 1e6 / n as f64
}

/// Vandaag: één eigenaar in EXCLUSIVE op core 0, rechtstreeks op de Vfs.
/// Met `normal` dezelfde eigenaar in NORMAL (zonder loket, zonder sloten):
/// wat de modus zelf kost, met `journal` als journal_mode.
fn owner_cost(
    engine: &Engine<'_, Dir>,
    root: &Path,
    n: u64,
    normal: Option<&CStr>,
) -> Fallible<Cost> {
    let tenant = Tenant::new(root)?;
    let mut sql_side = Dir::volatile(root.join("local"))?;
    let calls = Rc::new(Cell::new([0; KINDS]));
    let mut vfs = Counted {
        inner: tenant.r.vfs(&mut sql_side).map_err(e)?,
        calls: Rc::clone(&calls),
    };
    let label = match normal {
        None => "owner EXCLUSIVE",
        Some(_) => "owner NORMAL",
    };
    let mut db = match normal {
        None => engine.open_with(DB, &mut vfs)?,
        Some(journal) => {
            let mut db = engine.open_shared_with(DB, &mut vfs)?;
            db.execute(journal)?;
            db
        }
    };
    db.execute(SCHEMA)?;
    db.execute(SAVE)?;
    let before = calls.get();
    let t = Instant::now();
    for _ in 0..n {
        db.execute(SAVE)?;
    }
    let save = t.elapsed();
    println!(
        "  {label}, per save: {}",
        line(&minus(calls.get(), before), n)
    );
    let before = calls.get();
    let t = Instant::now();
    for _ in 0..n {
        let mut s = db.prepare_cached(POINT)?;
        assert!(s.step()?);
    }
    let read = t.elapsed();
    println!(
        "  {label}, per read txn: {}",
        line(&minus(calls.get(), before), n)
    );
    integrity(&mut db);
    Ok(Cost {
        save_us: per(save, n),
        read_us: per(read, n),
    })
}

/// Eén sessie, met het recht per save (een bekende schrijver).
fn session_cost<L: Link>(
    engine: &Engine<'_, Dir>,
    s: &mut Session<L>,
    n: u64,
    label: &str,
) -> Fallible<Cost> {
    let mut w = Worker::open(engine, s)?;
    w.take_right();
    w.db.execute(SCHEMA)?;
    w.release();
    let before = w.stats.get();
    let t = Instant::now();
    for _ in 0..n {
        w.take_right();
        w.db.execute(SAVE)?;
        w.release();
    }
    let save = t.elapsed();
    let d = w.stats.get().minus(before);
    println!(
        "  {label}, per save: {}| waits {:.1} | own: exists={:.1} header={:.1} size={:.1}",
        line(&d.asks, n),
        d.waits as f64 / n as f64,
        d.own_exists as f64 / n as f64,
        d.own_header as f64 / n as f64,
        d.own_size as f64 / n as f64
    );
    // De eerste lezing na de eigen commit haalt de counter en de maat één
    // keer (de versie ging omhoog); daarna niet meer.
    {
        let mut s = w.db.prepare_cached(POINT)?;
        assert!(s.step()?);
    }
    let before = w.stats.get();
    let t = Instant::now();
    for _ in 0..n {
        let mut s = w.db.prepare_cached(POINT)?;
        assert!(s.step()?);
    }
    let read = t.elapsed();
    let d = w.stats.get().minus(before);
    println!(
        "  {label}, per read txn: {}| waits {:.1} | own: exists={:.1} header={:.1} size={:.1}",
        line(&d.asks, n),
        d.waits as f64 / n as f64,
        d.own_exists as f64 / n as f64,
        d.own_header as f64 / n as f64,
        d.own_size as f64 / n as f64
    );
    // Een leestransactie waarin niets veranderde: alleen het slot gaat naar
    // core 0, de rest weet de sessie zelf.
    assert_eq!(d.messages(), 2 * n, "{}", d.line());
    assert_eq!((d.own_exists, d.own_header, d.own_size), (n, n, n));
    integrity(&mut w.db);
    Ok(Cost {
        save_us: per(save, n),
        read_us: per(read, n),
    })
}

/// x = 0: het loket op dezelfde thread.
fn direct_cost(engine: &Engine<'_, Dir>, root: &Path, n: u64) -> Fallible<Cost> {
    let tenant = Tenant::new(root)?;
    let mut sql_side = Dir::volatile(root.join("local"))?;
    let vfs = tenant.r.vfs(&mut sql_side).map_err(e)?;
    let version = Arc::new(AtomicU64::new(0));
    let link = Rc::new(Direct(RefCell::new(Loket::new(
        vfs,
        tenant,
        Arc::clone(&version),
        None,
    ))));
    let mut s = Session::new(0, link, version);
    session_cost(engine, &mut s, n, "session NORMAL, x=0 (direct)")
}

/// x ≥ 1: `k` sessies op eigen threads, het loket op core 0; samen `n`
/// saves, om de beurt. Met k = 1 ook de leestransacties, en de cache van
/// een lezer na een commit van een ander.
fn wire_cost(engine: &Engine<'_, Dir>, root: &Path, k: usize, n: u64) -> Fallible<Cost> {
    let version = Arc::new(AtomicU64::new(0));
    let (tx, rx) = channel::<(usize, Ask)>();
    thread::scope(|scope| -> Fallible<Cost> {
        let core = {
            let version = Arc::clone(&version);
            scope.spawn(move || core0(root, &rx, version, None))
        };
        let cost = if k == 1 {
            let mut s = Session::new(0, Rc::new(Wire::new(0, &tx)), Arc::clone(&version));
            let cost = session_cost(engine, &mut s, n, "session NORMAL, x=1 (wire)")?;
            // De cache van een lezer na een commit van een ander.
            let mut r = Session::new(1, Rc::new(Wire::new(1, &tx)), Arc::clone(&version));
            let mut reader = Worker::open(engine, &mut r)?;
            let pages = reader.integer(c"PRAGMA page_count")?;
            let scan = c"SELECT coalesce(sum(length(payload)), 0) FROM item";
            reader.integer(scan)?;
            let before = reader.stats.get();
            reader.integer(scan)?;
            let warm = reader.stats.get().minus(before).asks[READ];
            {
                let mut w = Worker::open(engine, &mut s)?;
                w.take_right();
                w.db.execute(SAVE)?;
                w.release();
            }
            let before = reader.stats.get();
            reader.integer(scan)?;
            let cold = reader.stats.get().minus(before).asks[READ];
            println!(
                "  reader scan of {pages} pages: {warm} page reads warm, {cold} after one commit elsewhere (hit rate {:.0} %)",
                100.0 * (1.0 - cold as f64 / pages as f64)
            );
            assert_eq!(warm, 0);
            cost
        } else {
            {
                let mut s = Session::new(k, Rc::new(Wire::new(k, &tx)), Arc::clone(&version));
                let mut w = Worker::open(engine, &mut s)?;
                w.take_right();
                w.db.execute(SCHEMA)?;
                w.release();
            }
            let t = Instant::now();
            let each = n / k as u64;
            let workers: Vec<_> = (0..k)
                .map(|who| {
                    let (tx, version) = (tx.clone(), Arc::clone(&version));
                    scope.spawn(move || -> Fallible {
                        let mut s = Session::new(who, Rc::new(Wire::new(who, &tx)), version);
                        let mut w = Worker::open(engine, &mut s)?;
                        for _ in 0..each {
                            w.take_right();
                            w.db.execute(SAVE)?;
                            w.release();
                        }
                        Ok(())
                    })
                })
                .collect();
            for w in workers {
                w.join().map_err(|_| "a worker panicked")??;
            }
            Cost {
                save_us: per(t.elapsed(), each * k as u64),
                read_us: f64::NAN,
            }
        };
        drop(tx);
        let report = core.join().map_err(|_| "core 0 panicked")??;
        assert_eq!(report.busy, 0);
        Ok(cost)
    })
}

/// Wat een save en een leestransactie kosten: de eigenaar van nu tegenover
/// sessies in NORMAL, op dezelfde thread (x = 0) en via core 0 (x ≥ 1). Op
/// `Dir::volatile`: geen fsync, dus de protocolkosten, niet de schijf.
fn costs(n: u64) -> Fallible {
    let _one = RUNTIME.lock().map_err(|_| "an earlier test failed")?;
    let root = scratch("costs");
    let mut heap = vec![0_u64; 4 * 1024 * 1024];
    let mut engine_dir = Dir::volatile(root.join("engine"))?;
    // SAFETY: De enige SQLite-runtime in dit proces (RUNTIME); geen thread is
    // in SQLite tijdens de start en de drop.
    let engine =
        unsafe { Engine::initialize_with(&mut heap, &mut engine_dir, 4096, Threads::Many) }?;
    let owner = owner_cost(&engine, &root.join("owner"), n, None)?;
    let normal = owner_cost(
        &engine,
        &root.join("normal"),
        n,
        Some(c"PRAGMA journal_mode=DELETE"),
    )?;
    let persist = owner_cost(
        &engine,
        &root.join("persist"),
        n,
        Some(c"PRAGMA journal_mode=PERSIST"),
    )?;
    let direct = direct_cost(&engine, &root.join("direct"), n)?;
    let wire = wire_cost(&engine, &root.join("wire1"), 1, n)?;
    let two = wire_cost(&engine, &root.join("wire2"), 2, n)?;
    let four = wire_cost(&engine, &root.join("wire4"), 4, n)?;
    println!(
        "per save (us): owner EXCLUSIVE {:.1} | owner NORMAL {:.1} (PERSIST {:.1}) | session x=0 {:.1} | x=1, 1 session {:.1} | 2 sessions {:.1} | 4 sessions {:.1}",
        owner.save_us,
        normal.save_us,
        persist.save_us,
        direct.save_us,
        wire.save_us,
        two.save_us,
        four.save_us
    );
    println!(
        "per read txn (us): owner EXCLUSIVE {:.1} | owner NORMAL {:.1} | session x=0 {:.1} | x=1 {:.1}",
        owner.read_us, normal.read_us, direct.read_us, wire.read_us
    );
    drop(engine);
    std::fs::remove_dir_all(&root)?;
    Ok(())
}

/// De berichten per transactie, klein genoeg voor elke ronde.
#[test]
fn messages_per_transaction() -> Fallible {
    costs(200)
}

/// De meting: `cargo test --release -p replica-core --test shared_sessions -- --ignored --nocapture`.
#[test]
#[ignore = "meting: draai op verzoek, in release"]
fn cost_per_commit() -> Fallible {
    costs(5_000)
}
