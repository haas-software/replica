//! De sloten van een gedeelde verbinding gaan ongewijzigd door de
//! replica-[`Vfs`] naar de opslag eronder, met diens antwoord (ook
//! `SQLITE_BUSY`). Een omhulsel dat het vergat, zei standaard ja
//! ([`Storage::lock`]): dan is het bestand zonder sloten, zonder dat iets faalt.
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]
mod support;
use replica_core::{
    local::Name,
    owner::{Config, Replica},
    time::Time,
    writer::{MemBackend, Role, claim},
};
use replica_sqlite::{Error, FileId, Lock, OpenFlags, Result, Storage};
use std::ffi::CStr;
use support::{Bucket, Fs};

const BUSY: Error = Error { code: 5 };

/// Een opslag die elke slotvraag noteert en zelf antwoordt.
struct Noting<S> {
    inner: S,
    calls: Vec<(&'static str, FileId, Option<Lock>)>,
    busy: bool,
    held: bool,
}
impl<S: Storage> Storage for Noting<S> {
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
        self.inner.open(name, flags)
    }
    fn close(&mut self, file: FileId) -> Result {
        self.inner.close(file)
    }
    fn read(&mut self, file: FileId, offset: u64, dst: &mut [u8]) -> Result<usize> {
        self.inner.read(file, offset, dst)
    }
    fn write(&mut self, file: FileId, offset: u64, src: &[u8]) -> Result {
        self.inner.write(file, offset, src)
    }
    fn truncate(&mut self, file: FileId, size: u64) -> Result {
        self.inner.truncate(file, size)
    }
    fn sync(&mut self, file: FileId, flags: i32) -> Result {
        self.inner.sync(file, flags)
    }
    fn size(&mut self, file: FileId) -> Result<u64> {
        self.inner.size(file)
    }
    fn remove(&mut self, name: &CStr, sync_directory: bool) -> Result {
        self.inner.remove(name, sync_directory)
    }
    fn rename(&mut self, from: &CStr, to: &CStr) -> Result {
        self.inner.rename(from, to)
    }
    fn exists(&mut self, name: &CStr) -> Result<bool> {
        self.inner.exists(name)
    }
    fn random(&mut self, dst: &mut [u8]) -> Result {
        self.inner.random(dst)
    }
    fn unix_millis(&mut self) -> Result<i64> {
        self.inner.unix_millis()
    }
    fn monotonic_millis(&mut self) -> Result<u64> {
        self.inner.monotonic_millis()
    }
}

#[test]
fn the_replica_vfs_passes_every_lock_to_the_storage_under_it() {
    let at = Time::unix(1_790_765_296, 0).unwrap();
    let mut fs = Fs::default();
    let mut lease = MemBackend::new();
    let Role::Writer(w) = claim(&mut fs, &mut lease, "a", 30_000, at, 0).unwrap() else {
        panic!("reader");
    };
    let config = Config::new(
        "replica/test",
        &"1".repeat(64),
        Name::new("db").unwrap(),
        65536,
    )
    .unwrap();
    let r = Replica::prepare(
        &mut fs,
        &mut Bucket::default(),
        w.right(),
        config,
        at,
        |_, _| panic!("leeg: geen restore"),
    )
    .unwrap();
    let mut noting = Noting {
        inner: fs,
        calls: Vec::new(),
        busy: false,
        held: false,
    };
    let mut vfs = r.vfs(&mut noting).unwrap();
    let db = vfs.open(c"db", OpenFlags(0x2 | 0x4 | 0x100)).unwrap();
    let levels = [Lock::Shared, Lock::Reserved, Lock::Pending, Lock::Exclusive];
    for level in levels {
        vfs.lock(db, level).unwrap();
    }
    vfs.unlock(db, Lock::Shared).unwrap();
    vfs.unlock(db, Lock::None).unwrap();
    assert!(!vfs.reserved(db).unwrap());
    vfs.close(db).unwrap();
    drop(vfs);
    noting.held = true;
    noting.busy = true;
    let mut vfs = r.vfs(&mut noting).unwrap();
    let again = vfs.open(c"db", OpenFlags(0x2 | 0x100)).unwrap();
    assert!(vfs.reserved(again).unwrap());
    assert_eq!(vfs.lock(again, Lock::Shared), Err(BUSY));
    vfs.close(again).unwrap();
    drop(vfs);
    let mut expected: Vec<_> = levels.iter().map(|l| ("lock", db, Some(*l))).collect();
    expected.extend([
        ("unlock", db, Some(Lock::Shared)),
        ("unlock", db, Some(Lock::None)),
        ("reserved", db, None),
        ("reserved", again, None),
        ("lock", again, Some(Lock::Shared)),
    ]);
    assert_eq!(noting.calls, expected);
}
