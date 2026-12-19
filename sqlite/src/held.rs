//! Toets: geen opslagcallback loopt met een SQLite-mutex in de hand.
//!
//! De mutexen zijn spinsloten (`c/bridge.c`). Een taak die in een callback
//! parkeert met een mutex in de hand, laat elke andere taak op die core voor
//! altijd wachten. `docs/port.md` ("SQLite's mutexen") bewijst per kritieke
//! sectie dat SQLite dat niet doet; deze toets telt het na in elke callback,
//! met `replica_sqlite_held`. Eén test in deze binary start de C-runtime.
use crate::{
    Connection, Engine, FileId, Lock, OpenFlags, Result, Storage, Threads, Value, ffi,
    memory::{Memory, Slot},
};
use core::ffi::CStr;
use std::vec;

const OPEN: usize = 0;
const CLOSE: usize = 1;
const READ: usize = 2;
const WRITE: usize = 3;
const TRUNCATE: usize = 4;
const SYNC: usize = 5;
const SIZE: usize = 6;
const REMOVE: usize = 7;
const EXISTS: usize = 8;
const RANDOM: usize = 9;
const TIME: usize = 10;
const COOPERATE: usize = 11;
const LOCK: usize = 12;
const KINDS: usize = 13;

/// Telt per soort callback hoe vaak hij liep, en hoe vaak met een mutex.
struct Watched<S> {
    inner: S,
    calls: [u64; KINDS],
    held: [u64; KINDS],
}
impl<S> Watched<S> {
    fn new(inner: S) -> Self {
        Self {
            inner,
            calls: [0; KINDS],
            held: [0; KINDS],
        }
    }
    fn see(&mut self, kind: usize) {
        self.calls[kind] += 1;
        // SAFETY: Leest alleen de atomics van de statische mutexen.
        if unsafe { ffi::replica_sqlite_held() } != 0 {
            self.held[kind] += 1;
        }
    }
    fn held(&self) -> u64 {
        self.held.iter().sum()
    }
}
impl<S: Storage> Storage for Watched<S> {
    fn cooperate(&mut self) -> Result {
        self.see(COOPERATE);
        self.inner.cooperate()
    }
    fn lock(&mut self, file: FileId, level: Lock) -> Result {
        self.see(LOCK);
        self.inner.lock(file, level)
    }
    fn unlock(&mut self, file: FileId, level: Lock) -> Result {
        self.see(LOCK);
        self.inner.unlock(file, level)
    }
    fn reserved(&mut self, file: FileId) -> Result<bool> {
        self.see(LOCK);
        self.inner.reserved(file)
    }
    fn open(&mut self, name: &CStr, flags: OpenFlags) -> Result<FileId> {
        self.see(OPEN);
        self.inner.open(name, flags)
    }
    fn close(&mut self, file: FileId) -> Result {
        self.see(CLOSE);
        self.inner.close(file)
    }
    fn read(&mut self, file: FileId, offset: u64, dst: &mut [u8]) -> Result<usize> {
        self.see(READ);
        self.inner.read(file, offset, dst)
    }
    fn write(&mut self, file: FileId, offset: u64, src: &[u8]) -> Result {
        self.see(WRITE);
        self.inner.write(file, offset, src)
    }
    fn truncate(&mut self, file: FileId, size: u64) -> Result {
        self.see(TRUNCATE);
        self.inner.truncate(file, size)
    }
    fn sync(&mut self, file: FileId, flags: i32) -> Result {
        self.see(SYNC);
        self.inner.sync(file, flags)
    }
    fn size(&mut self, file: FileId) -> Result<u64> {
        self.see(SIZE);
        self.inner.size(file)
    }
    fn remove(&mut self, name: &CStr, sync_directory: bool) -> Result {
        self.see(REMOVE);
        self.inner.remove(name, sync_directory)
    }
    fn rename(&mut self, from: &CStr, to: &CStr) -> Result {
        self.inner.rename(from, to)
    }
    fn exists(&mut self, name: &CStr) -> Result<bool> {
        self.see(EXISTS);
        self.inner.exists(name)
    }
    fn random(&mut self, dst: &mut [u8]) -> Result {
        self.see(RANDOM);
        self.inner.random(dst)
    }
    fn unix_millis(&mut self) -> Result<i64> {
        self.see(TIME);
        self.inner.unix_millis()
    }
    fn monotonic_millis(&mut self) -> Result<u64> {
        self.inner.monotonic_millis()
    }
}

/// Schrijven, spillen, sorteren naar tijdelijke bestanden, terugdraaien,
/// krimpen en nalopen: elk pad van SQLite naar de opslag.
fn work<B: Storage>(db: &mut Connection<'_, '_, B>, rows: i64) {
    db.execute(c"CREATE TABLE t(id INTEGER PRIMARY KEY, k INTEGER, v TEXT)")
        .unwrap();
    db.execute(c"BEGIN").unwrap();
    for i in 0..rows {
        let mut s = db
            .prepare_cached(c"INSERT INTO t(k, v) VALUES(?1, ?2)")
            .unwrap();
        s.bind(1, Value::Integer((i * 7919) % 10_007)).unwrap();
        s.bind(
            2,
            Value::Text("een rij van een paar tientallen bytes tekst"),
        )
        .unwrap();
        assert!(!s.step().unwrap());
    }
    db.execute(c"COMMIT").unwrap();
    db.execute(c"CREATE INDEX tk ON t(k, v)").unwrap();
    db.execute(c"BEGIN; DELETE FROM t WHERE id % 3 = 0; ROLLBACK")
        .unwrap();
    db.execute(c"DELETE FROM t WHERE id % 2 = 0; VACUUM")
        .unwrap();
    db.execute(c"CREATE TEMP TABLE u AS SELECT k, v, datetime('now') AS d FROM t ORDER BY v, k")
        .unwrap();
    let mut s = db
        .prepare(c"SELECT count(*), sum(length(v)), hex(randomblob(8)) FROM t ORDER BY k DESC")
        .unwrap();
    assert!(s.step().unwrap());
    assert_eq!(s.column(0).unwrap(), Value::Integer(rows / 2));
    drop(s);
    let mut s = db.prepare(c"PRAGMA integrity_check").unwrap();
    assert!(s.step().unwrap());
    assert_eq!(s.column(0).unwrap(), Value::Text("ok"));
}

#[test]
fn no_storage_callback_runs_with_a_mutex_held() {
    const FILE: usize = 16 * 1024 * 1024;
    let mut bytes = vec![0_u8; 16 * FILE];
    let mut slots = bytes.chunks_mut(FILE).map(Slot::new);
    let mut take = || [(); 4].map(|()| slots.next().unwrap());
    let mut engine_store = Watched::new(Memory::new(take(), 1_790_683_200_000, 7));
    let mut a = Watched::new(Memory::new(take(), 1_790_683_200_000, 8));
    let mut b = Watched::new(Memory::new(take(), 1_790_683_200_000, 9));
    let mut c = Watched::new(Memory::new(take(), 1_790_683_200_000, 10));
    // Een kleine heap: de paginacache spilt en de zachte grens gaat af.
    let mut heap = vec![0_u64; 1024 * 1024];
    {
        // SAFETY: De enige SQLite-runtime in deze testbinary, op deze thread.
        let mut engine =
            unsafe { Engine::initialize_with(&mut heap, &mut engine_store, 4096, Threads::Many) }
                .unwrap();
        {
            let mut db = engine.open(c"db").unwrap();
            work(&mut db, 4_000);
        }
        let mut x = engine.open_with(c"db", &mut a).unwrap();
        let mut y = engine.open_with(c"db", &mut b).unwrap();
        work(&mut x, 40_000);
        work(&mut y, 4_000);
        // Een gedeelde verbinding (NORMAL): sloten bij elke transactie.
        let mut z = engine.open_shared_with(c"db", &mut c).unwrap();
        work(&mut z, 4_000);
        // Deze pragma vraagt SQLite's VFS om een map met STATIC_VFS1 in de
        // hand (docs/port.md). De VFS zegt zelf nee, zonder de opslag: ook
        // voor een naam die bestaat is het "not a writable directory".
        assert!(y.execute(c"PRAGMA temp_store_directory='db'").is_err());
    }
    // Het zaad van de PRNG: één keer, in `initialize`, onder STATIC_PRNG.
    assert_eq!(engine_store.held[RANDOM], 1);
    assert_eq!(engine_store.held(), 1, "{:?}", engine_store.held);
    assert_eq!(a.held(), 0, "{:?}", a.held);
    assert_eq!(b.held(), 0, "{:?}", b.held);
    assert_eq!(c.held(), 0, "{:?}", c.held);
    assert!(c.calls[LOCK] > a.calls[LOCK], "{:?} {:?}", c.calls, a.calls);
    // De toets zag elk soort callback echt lopen.
    for kind in [
        OPEN, CLOSE, READ, WRITE, TRUNCATE, SYNC, SIZE, REMOVE, EXISTS, RANDOM, TIME, COOPERATE,
    ] {
        assert!(a.calls[kind] > 0, "kind {kind}: {:?}", a.calls);
    }
}
