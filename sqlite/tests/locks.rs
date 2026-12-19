//! Sloten via de opslag: twee gedeelde verbindingen (`Engine::open_shared_with`)
//! op één bestand, met de sloten in een kleine tabel in Rust (`Table`). Twee
//! `host::Dir`'s op dezelfde map zien dezelfde bestanden.
//!
//! Wat SQLite in `locking_mode=NORMAL` per transactie vraagt (eerlijk
//! beantwoord, en door een opslag die weet dat er geen heet journal is), wat
//! een eigenaar in EXCLUSIVE vraagt (bijna niets), dat het journal van een
//! lopende schrijver niet heet is (`Storage::reserved`), dat het journal
//! blijft liggen met een gewiste kop (PERSIST), en dat dat van een dode
//! schrijver wel wordt teruggespeeld. Eén test: SQLite heeft globale C-staat.
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]
use replica_sqlite::{
    Connection, Engine, Error, FileId, Lock, OpenFlags, Result, Storage, Value, host::Dir,
};
use std::{
    cell::{Cell, RefCell},
    ffi::CStr,
    rc::Rc,
};

const BUSY: Error = Error { code: 5 };

/// De sloten van twee verbindingen, zoals een OS ze zou houden.
#[derive(Default)]
struct Table {
    level: [Option<Lock>; 2],
}
impl Table {
    fn other(&self, me: usize) -> Lock {
        self.level[1 - me].unwrap_or(Lock::None)
    }
}

/// Wat één verbinding de opslag vroeg.
#[derive(Default, Clone, Copy, Debug, PartialEq, Eq)]
struct Calls {
    lock: u64,
    unlock: u64,
    reserved: u64,
    exists: u64,
    header: u64,
    reads: u64,
    size: u64,
    writes: u64,
    syncs: u64,
    /// De proef op een heet journal zonder I/O beantwoord.
    own: u64,
}

struct Shared {
    dir: Dir,
    me: usize,
    table: Rc<RefCell<Table>>,
    calls: Rc<Cell<Calls>>,
    /// Weet dat er geen heet journal is: `exists` van een journal is nee en
    /// `reserved` ja, zonder I/O.
    knows: Rc<Cell<bool>>,
}
impl Shared {
    fn new(dir: Dir, me: usize, table: &Rc<RefCell<Table>>) -> Self {
        Self {
            dir,
            me,
            table: Rc::clone(table),
            calls: Rc::default(),
            knows: Rc::default(),
        }
    }
    fn count(&self, f: impl FnOnce(&mut Calls)) {
        let mut c = self.calls.get();
        f(&mut c);
        self.calls.set(c);
    }
}
impl Storage for Shared {
    fn lock(&mut self, _: FileId, level: Lock) -> Result {
        self.count(|c| c.lock += 1);
        let mut t = self.table.borrow_mut();
        let other = t.other(self.me);
        let free = match level {
            Lock::None => true,
            Lock::Shared => other < Lock::Pending,
            Lock::Reserved => other < Lock::Reserved,
            Lock::Pending | Lock::Exclusive => other < Lock::Shared,
        };
        if !free {
            return Err(BUSY);
        }
        t.level[self.me] = Some(level);
        Ok(())
    }
    fn unlock(&mut self, _: FileId, level: Lock) -> Result {
        self.count(|c| c.unlock += 1);
        self.table.borrow_mut().level[self.me] = Some(level);
        Ok(())
    }
    fn reserved(&mut self, _: FileId) -> Result<bool> {
        if self.knows.get() {
            self.count(|c| c.own += 1);
            return Ok(true);
        }
        self.count(|c| c.reserved += 1);
        Ok(self.table.borrow().other(self.me) >= Lock::Reserved)
    }
    fn open(&mut self, name: &CStr, flags: OpenFlags) -> Result<FileId> {
        self.dir.open(name, flags)
    }
    fn close(&mut self, file: FileId) -> Result {
        self.dir.close(file)
    }
    fn read(&mut self, file: FileId, offset: u64, dst: &mut [u8]) -> Result<usize> {
        if offset == 24 && dst.len() == 16 {
            self.count(|c| c.header += 1);
        } else {
            self.count(|c| c.reads += 1);
        }
        self.dir.read(file, offset, dst)
    }
    fn write(&mut self, file: FileId, offset: u64, src: &[u8]) -> Result {
        self.count(|c| c.writes += 1);
        self.dir.write(file, offset, src)
    }
    fn truncate(&mut self, file: FileId, size: u64) -> Result {
        self.dir.truncate(file, size)
    }
    fn sync(&mut self, file: FileId, flags: i32) -> Result {
        self.count(|c| c.syncs += 1);
        self.dir.sync(file, flags)
    }
    fn size(&mut self, file: FileId) -> Result<u64> {
        self.count(|c| c.size += 1);
        self.dir.size(file)
    }
    fn remove(&mut self, name: &CStr, sync_directory: bool) -> Result {
        self.dir.remove(name, sync_directory)
    }
    fn rename(&mut self, from: &CStr, to: &CStr) -> Result {
        self.dir.rename(from, to)
    }
    fn exists(&mut self, name: &CStr) -> Result<bool> {
        if self.knows.get() && name.to_bytes().ends_with(b"-journal") {
            self.count(|c| c.own += 1);
            return Ok(false);
        }
        self.count(|c| c.exists += 1);
        self.dir.exists(name)
    }
    fn random(&mut self, dst: &mut [u8]) -> Result {
        self.dir.random(dst)
    }
    fn unix_millis(&mut self) -> Result<i64> {
        self.dir.unix_millis()
    }
    fn monotonic_millis(&mut self) -> Result<u64> {
        self.dir.monotonic_millis()
    }
}

fn integer<B: Storage>(db: &mut Connection<'_, '_, B>, sql: &CStr) -> Result<i64> {
    let mut s = db.prepare(sql)?;
    assert!(s.step()?);
    let Value::Integer(n) = s.column(0)? else {
        panic!("integer expected")
    };
    Ok(n)
}

fn integrity<B: Storage>(db: &mut Connection<'_, '_, B>) {
    let mut s = db.prepare(c"PRAGMA integrity_check").unwrap();
    assert!(s.step().unwrap());
    assert_eq!(s.column(0).unwrap(), Value::Text("ok"));
}

/// De kop van het journal is gewist: het ligt er, maar is niet heet.
fn journal_is_cleared(root: &std::path::Path) -> bool {
    std::fs::read(root.join("db/main.db-journal"))
        .is_ok_and(|j| j.len() >= 28 && j[..28] == [0; 28])
}

fn diff(after: Calls, before: Calls) -> Calls {
    Calls {
        lock: after.lock - before.lock,
        unlock: after.unlock - before.unlock,
        reserved: after.reserved - before.reserved,
        exists: after.exists - before.exists,
        header: after.header - before.header,
        reads: after.reads - before.reads,
        size: after.size - before.size,
        writes: after.writes - before.writes,
        syncs: after.syncs - before.syncs,
        own: after.own - before.own,
    }
}

#[test]
fn shared_connections_take_their_locks_from_the_storage() {
    let root = std::env::temp_dir().join(format!(
        "replica-locks-{}-{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    let mut heap = vec![0_u64; 2 * 1024 * 1024];
    let mut engine_dir = Dir::volatile(root.join("engine")).unwrap();
    // SAFETY: De enige SQLite-runtime in deze testbinary, op deze thread.
    let engine = unsafe { Engine::initialize(&mut heap, &mut engine_dir) }.unwrap();
    let table = Rc::new(RefCell::new(Table::default()));
    let mut a = Shared::new(Dir::volatile(root.join("db")).unwrap(), 0, &table);
    let mut b = Shared::new(Dir::volatile(root.join("db")).unwrap(), 1, &table);
    // De tellers, gedeeld: de verbindingen lenen hun opslag.
    let (seen_a, seen_b) = (Rc::clone(&a.calls), Rc::clone(&b.calls));
    let b_knows = Rc::clone(&b.knows);
    {
        let mut x = engine.open_shared_with(c"main.db", &mut a).unwrap();
        let mut y = engine.open_shared_with(c"main.db", &mut b).unwrap();
        x.execute(c"CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT)")
            .unwrap();
        x.execute(
            c"WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i+1 FROM n WHERE i<2000)
              INSERT INTO t(v) SELECT printf('%0200d', i) FROM n",
        )
        .unwrap();
        // Tussen transacties houdt niemand een slot (NORMAL).
        assert_eq!(table.borrow().level, [Some(Lock::None); 2]);

        // Een lezer: de eerste keer alles, daarna uit de cache.
        assert_eq!(integer(&mut y, c"SELECT count(*) FROM t").unwrap(), 2000);
        let before = seen_b.get();
        assert_eq!(integer(&mut y, c"SELECT count(*) FROM t").unwrap(), 2000);
        let warm = diff(seen_b.get(), before);
        eprintln!("read txn, nothing changed: {warm:?}");
        // Per leestransactie: SHARED en terug, de proef op een heet journal
        // (het ligt er, PERSIST: niemand schrijft, de maat van de database,
        // de eerste byte van het journal), de change counter, de maat. Geen
        // pagina.
        assert_eq!(
            warm,
            Calls {
                lock: 1,
                unlock: 1,
                exists: 1,
                reserved: 1,
                reads: 1,
                header: 1,
                size: 2,
                ..Calls::default()
            }
        );
        // Een opslag die weet dat er geen heet journal is, slaat de proef over.
        b_knows.set(true);
        let before = seen_b.get();
        assert_eq!(integer(&mut y, c"SELECT count(*) FROM t").unwrap(), 2000);
        let warm = diff(seen_b.get(), before);
        eprintln!("read txn, nothing changed, no hot journal possible: {warm:?}");
        assert_eq!(
            warm,
            Calls {
                lock: 1,
                unlock: 1,
                own: 1,
                header: 1,
                size: 1,
                ..Calls::default()
            }
        );
        b_knows.set(false);

        // Een schrijftransactie van de ander: SHARED, RESERVED, EXCLUSIVE,
        // en terug naar SHARED en NONE.
        let before = seen_a.get();
        x.execute(c"UPDATE t SET v = 'x' WHERE id = 7").unwrap();
        let commit = diff(seen_a.get(), before);
        eprintln!("write txn, NORMAL: {commit:?}");
        assert_eq!((commit.lock, commit.unlock), (3, 2));

        // Na die commit is de change counter anders: de hele cache van de
        // lezer gaat leeg, ook de pagina's die niet veranderden.
        let before = seen_b.get();
        assert_eq!(integer(&mut y, c"SELECT count(*) FROM t").unwrap(), 2000);
        let cold = diff(seen_b.get(), before);
        eprintln!("read txn after a commit elsewhere: {cold:?}");
        assert!(cold.reads > 50, "{cold:?}");

        // Een schrijver midden in zijn transactie: zijn journal ligt er, maar
        // hij houdt RESERVED. De lezer vraagt `reserved`, hoort ja, speelt
        // niets terug en leest de gecommitte staat.
        x.execute(c"BEGIN; UPDATE t SET v = 'y' WHERE id < 100")
            .unwrap();
        assert!(root.join("db/main.db-journal").exists());
        let before = seen_b.get();
        assert_eq!(
            integer(&mut y, c"SELECT count(*) FROM t WHERE v = 'y'").unwrap(),
            0
        );
        assert_eq!(diff(seen_b.get(), before).reserved, 1);
        // Een tweede schrijver krijgt BUSY, zonder iets te veranderen.
        assert_eq!(
            y.execute(c"UPDATE t SET v = 'z' WHERE id = 1").err(),
            Some(BUSY)
        );
        x.execute(c"COMMIT").unwrap();
        assert!(journal_is_cleared(&root));
        assert_eq!(
            integer(&mut y, c"SELECT count(*) FROM t WHERE v = 'y'").unwrap(),
            99
        );

        // Een schrijver die spilt (een kleine cache): EXCLUSIVE midden in zijn
        // transactie. Een lezer krijgt dan BUSY (de opslag wacht hier niet),
        // nooit een half geschreven bestand.
        x.execute(c"PRAGMA cache_size=8; BEGIN; UPDATE t SET v = printf('%0300d', id)")
            .unwrap();
        assert_eq!(table.borrow().level[0], Some(Lock::Exclusive));
        assert_eq!(y.execute(c"SELECT count(*) FROM t").err(), Some(BUSY));
        x.execute(c"ROLLBACK").unwrap();
        assert_eq!(
            integer(&mut y, c"SELECT count(*) FROM t WHERE length(v) = 300").unwrap(),
            0
        );
        integrity(&mut y);

        // Een dode schrijver: hij spilde (de database is half nieuw), en zijn
        // slot is weg (de opslag van een gestopte core). Zijn journal is nu
        // heet: de lezer neemt EXCLUSIVE, speelt het terug en wist zijn kop.
        x.execute(c"BEGIN; UPDATE t SET v = printf('%0300d', id)")
            .unwrap();
        std::mem::forget(x);
        table.borrow_mut().level[0] = Some(Lock::None);
        assert!(!journal_is_cleared(&root));
        assert_eq!(
            integer(&mut y, c"SELECT count(*) FROM t WHERE length(v) = 300").unwrap(),
            0
        );
        assert!(journal_is_cleared(&root));
        integrity(&mut y);
        assert_eq!(integer(&mut y, c"SELECT count(*) FROM t").unwrap(), 2000);
    }
    // Een eigenaar in EXCLUSIVE (`open_with`): de sloten één keer, daarna
    // niets meer per transactie, en geen proef of counter.
    let mut owner = Shared::new(Dir::volatile(root.join("db")).unwrap(), 1, &table);
    table.borrow_mut().level = [None, None];
    {
        let seen = Rc::clone(&owner.calls);
        let mut db = engine.open_with(c"main.db", &mut owner).unwrap();
        db.execute(c"UPDATE t SET v = 'o' WHERE id = 1").unwrap();
        assert_eq!(integer(&mut db, c"SELECT count(*) FROM t").unwrap(), 2000);
        let before = seen.get();
        for i in 0..10 {
            db.execute(c"UPDATE t SET v = hex(randomblob(8)) WHERE id = 2")
                .unwrap();
            assert_eq!(
                integer(&mut db, c"SELECT count(*) FROM t").unwrap(),
                2000,
                "{i}"
            );
        }
        let after = diff(seen.get(), before);
        eprintln!("10 write + 10 read txns, EXCLUSIVE: {after:?}");
        assert_eq!(
            (after.lock, after.unlock, after.exists, after.header),
            (0, 0, 0, 0)
        );
    }
    drop(engine);
    std::fs::remove_dir_all(&root).unwrap();
}
