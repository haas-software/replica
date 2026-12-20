//! De sloten van een gedeelde verbinding (`Engine::open_shared_with`) gaan
//! ongewijzigd door een omhulsel van de opslag: [`Compressed`] geeft elk
//! niveau door aan de opslag eronder, op diens eigen handvat, met diens
//! antwoord (ook `SQLITE_BUSY`), en weigert een handvat dat hij niet opende.
//! Een omhulsel dat het vergat, zei standaard ja ([`Storage::lock`]): dan
//! is het bestand zonder sloten, zonder dat iets faalt.
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]
use replica_sqlite::{
    Error, FileId, Lock, OpenFlags, Result, Storage,
    compress::{Compressed, Policy},
    host::Dir,
};
use std::ffi::CStr;

const BUSY: Error = Error { code: 5 };

/// Een hostmap die elke slotvraag noteert en zelf antwoordt.
struct Noting {
    dir: Dir,
    opened: Vec<(String, FileId)>,
    calls: Vec<(&'static str, FileId, Option<Lock>)>,
    busy: bool,
    held: bool,
}
impl Storage for Noting {
    fn lock(&mut self, file: FileId, level: Lock) -> Result {
        self.calls.push(("lock", file, Some(level)));
        if self.busy { Err(BUSY) } else { Ok(()) }
    }
    fn unlock(&mut self, file: FileId, level: Lock) -> Result {
        self.calls.push(("unlock", file, Some(level)));
        Ok(())
    }
    fn reserved(&mut self, file: FileId) -> Result<bool> {
        self.calls.push(("reserved", file, None));
        Ok(self.held)
    }
    fn open(&mut self, name: &CStr, flags: OpenFlags) -> Result<FileId> {
        let id = self.dir.open(name, flags)?;
        self.opened.push((name.to_str().unwrap().to_string(), id));
        Ok(id)
    }
    fn close(&mut self, file: FileId) -> Result {
        self.dir.close(file)
    }
    fn read(&mut self, file: FileId, offset: u64, dst: &mut [u8]) -> Result<usize> {
        self.dir.read(file, offset, dst)
    }
    fn write(&mut self, file: FileId, offset: u64, src: &[u8]) -> Result {
        self.dir.write(file, offset, src)
    }
    fn truncate(&mut self, file: FileId, size: u64) -> Result {
        self.dir.truncate(file, size)
    }
    fn sync(&mut self, file: FileId, flags: i32) -> Result {
        self.dir.sync(file, flags)
    }
    fn size(&mut self, file: FileId) -> Result<u64> {
        self.dir.size(file)
    }
    fn remove(&mut self, name: &CStr, sync_directory: bool) -> Result {
        self.dir.remove(name, sync_directory)
    }
    fn rename(&mut self, from: &CStr, to: &CStr) -> Result {
        self.dir.rename(from, to)
    }
    fn exists(&mut self, name: &CStr) -> Result<bool> {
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

#[test]
fn compressed_passes_every_lock_to_the_storage_under_it() {
    let root = std::env::temp_dir().join(format!("replica-lock-forward-{}", std::process::id()));
    let noting = Noting {
        dir: Dir::new(&root).unwrap(),
        opened: Vec::new(),
        calls: Vec::new(),
        busy: false,
        held: false,
    };
    let mut cs = Compressed::new(noting, Policy::compressed());
    // READWRITE | CREATE | MAIN_DB: een database, gecomprimeerd aangemaakt;
    // het journal ernaast gaat ongewijzigd door.
    let flags = OpenFlags(0x2 | 0x4 | 0x100);
    let journal = cs
        .open(c"db-journal", OpenFlags(0x2 | 0x4 | 0x800))
        .unwrap();
    let db = cs.open(c"db", flags).unwrap();
    let under = |cs: &Compressed<Noting>, name: &str| {
        let n = cs.inner();
        n.opened.iter().rev().find(|(o, _)| o == name).unwrap().1
    };
    let (inner_db, inner_journal) = (under(&cs, "db"), under(&cs, "db-journal"));
    let levels = [Lock::Shared, Lock::Reserved, Lock::Pending, Lock::Exclusive];
    for level in levels {
        cs.lock(db, level).unwrap();
    }
    cs.unlock(db, Lock::Shared).unwrap();
    cs.unlock(db, Lock::None).unwrap();
    cs.lock(journal, Lock::Shared).unwrap();
    assert!(!cs.reserved(db).unwrap());
    cs.inner_mut().held = true;
    assert!(cs.reserved(db).unwrap());
    cs.inner_mut().busy = true;
    assert_eq!(cs.lock(db, Lock::Reserved), Err(BUSY));
    let mut expected: Vec<_> = levels
        .iter()
        .map(|l| ("lock", inner_db, Some(*l)))
        .collect();
    expected.extend([
        ("unlock", inner_db, Some(Lock::Shared)),
        ("unlock", inner_db, Some(Lock::None)),
        ("lock", inner_journal, Some(Lock::Shared)),
        ("reserved", inner_db, None),
        ("reserved", inner_db, None),
        ("lock", inner_db, Some(Lock::Reserved)),
    ]);
    assert_eq!(cs.inner().calls, expected);
    // Een handvat dat hij niet (meer) heeft: fout, en de opslag hoort niets.
    let before = cs.inner().calls.len();
    cs.close(db).unwrap();
    assert!(cs.lock(db, Lock::Shared).is_err());
    assert!(cs.unlock(FileId(999), Lock::None).is_err());
    assert!(cs.reserved(FileId(999)).is_err());
    assert_eq!(cs.inner().calls.len(), before);
    cs.close(journal).unwrap();
    std::fs::remove_dir_all(&root).unwrap();
}
