//! Het store-werk van een eigenaar op eigen stacks: de banen.
//!
//! Een S3-call parkeert de stack die hem doet. De eigenaar bedient zijn
//! verzoeken op zijn eigen stack en roept de store daarom nooit aan: hij doet
//! alleen wat rust vraagt en lokaal is (het beeld naar de spool, de intentie,
//! de bevestiging). Alles wat de store raakt, loopt op een baan:
//!
//! - **De leasebaan** is de leasetaak: zij bezit de [`crate::writer::Lease`]
//!   en vernieuwt hem op haar eigen timer, elke zesde termijn, nooit achter
//!   een upload. Er gaat geen job naartoe; de host geeft haar de lease na de
//!   claim (op HopOS `replica_hopos::lanes::Lanes::keep`).
//! - **De databaan** is de pomp: de delen en het manifest van elke
//!   publicatie, en het onderhoud (listings, manifesten, compactie). De groep
//!   zet er [`Job`]s op via [`Offload`].
//!
//! De host levert alleen de stacks: `replica_hopos::lanes` doet dat op HopOS
//! met twee `applib::stacktask`s per eigenaarslot. Een [`Job`] is
//! ondoorzichtig voor de host: hij geeft hem de [`LaneSide`] van de databaan
//! (de lokale opslag en de store van die stack) met [`Job::run`]. Een toets
//! gebruikt een `Offload` die de jobs bewaart en ze op commando draait.
use crate::Result;
use crate::group::Bucket;
use crate::object::{Batch, Object, Parallel, Replies, Store, StoreError};
use crate::writer::{Backend, LeaseState, discovery};
use alloc::{boxed::Box, string::String, vec::Vec};
use core::ffi::CStr;
use replica_sqlite::{FileId, Lock, OpenFlags, Storage};
/// De twee banen van een eigenaar (zie de moduledocs): elk een eigen stack.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Lane {
    /// De leasetaak: één kleine voorwaardelijke call per zesde termijn.
    Lease,
    /// De pomp en het onderhoud: jobs, één voor één, op volgorde.
    Data,
}
/// Store-werk van een [`crate::group::Group`] buiten de stack van de eigenaar,
/// ondoorzichtig voor de host: die draait hem met de [`LaneSide`] van zijn baan.
pub struct Job(Work);
/// Wat een [`Job`] doet.
type Work = Box<dyn FnOnce(&mut dyn LaneSide)>;
impl Job {
    /// Werk van de groep zelf.
    pub(crate) fn of(f: impl FnOnce(&mut dyn LaneSide) + 'static) -> Self {
        Job(Box::new(f))
    }
    /// Een eigen job, alleen voor de toetsen van een host (zijn banen zonder groep).
    #[doc(hidden)]
    pub fn new(f: impl FnOnce(&mut dyn LaneSide) + 'static) -> Self {
        Self::of(f)
    }
    /// Draait de job op de stack van de baan, met de kant van die baan.
    pub fn run(self, side: &mut dyn LaneSide) {
        (self.0)(side);
    }
}
/// De databaan van een eigenaar: waar de pomp en het onderhoud lopen terwijl
/// hij verzoeken bedient.
pub trait Offload {
    /// Zet `job` in de rij; hij loopt na de jobs die er al stonden, op de
    /// stack van de databaan.
    fn push(&self, job: Job);
    /// Wacht tot elke job die er nu staat gelopen heeft, hoogstens `ms`
    /// milliseconden (de eigenaar parkeert: alleen vóór een sluiting).
    /// `true`: de baan is leeg.
    fn settle(&self, ms: u64) -> bool;
}
/// De store van een baan: een [`Store`] die ook de lease kan lezen (het
/// onderhoud bevestigt de lease vóór het weggooit). Elke [`Bucket`] is er een.
pub trait LaneStore: Store {
    /// Leest de lease op `key` in deze store.
    fn read_lease(&mut self, key: &str, ttl_ms: u64) -> discovery::Result<(LeaseState, String)>;
}
impl<S: Bucket> LaneStore for S {
    fn read_lease(&mut self, key: &str, ttl_ms: u64) -> discovery::Result<(LeaseState, String)> {
        self.lease(key, ttl_ms)
            .map_err(|_| discovery::Error::Unreachable)?
            .read()
    }
}
/// Wat een [`Job`] op zijn baan krijgt: de lokale opslag en de store van die stack.
pub trait LaneSide {
    /// Roept `f` aan met een opslag op de lokale map van `domain` en de store.
    fn files(
        &mut self,
        domain: &str,
        f: &mut dyn FnMut(&mut dyn Storage, &mut dyn LaneStore),
    ) -> Result;
    /// Roept `f` aan met de schrijverlease op `key` in de store.
    fn lease(
        &mut self,
        key: &str,
        ttl_ms: u64,
        f: &mut dyn FnMut(&mut dyn Backend),
    ) -> core::result::Result<(), StoreError>;
}
/// Een `dyn Storage` als een sized, voor de generieke stappen van deze crate.
pub(crate) struct DynStorage<'a>(pub(crate) &'a mut dyn Storage);
impl Storage for DynStorage<'_> {
    fn cooperate(&mut self) -> replica_sqlite::Result {
        self.0.cooperate()
    }
    fn lock(&mut self, file: FileId, level: Lock) -> replica_sqlite::Result {
        self.0.lock(file, level)
    }
    fn unlock(&mut self, file: FileId, level: Lock) -> replica_sqlite::Result {
        self.0.unlock(file, level)
    }
    fn reserved(&mut self, file: FileId) -> replica_sqlite::Result<bool> {
        self.0.reserved(file)
    }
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
        self.0.unix_millis()
    }
    fn monotonic_millis(&mut self) -> replica_sqlite::Result<u64> {
        self.0.monotonic_millis()
    }
}
/// Een `dyn LaneStore` als een sized, voor de generieke stappen van deze crate.
pub(crate) struct DynStore<'a>(pub(crate) &'a mut dyn LaneStore);
impl Store for DynStore<'_> {
    fn put(&mut self, key: &str, bytes: &[u8]) -> core::result::Result<(), StoreError> {
        self.0.put(key, bytes)
    }
    fn put_new(&mut self, key: &str, bytes: &[u8]) -> core::result::Result<(), StoreError> {
        self.0.put_new(key, bytes)
    }
    fn get(&mut self, key: &str, limit: usize) -> core::result::Result<Vec<u8>, StoreError> {
        self.0.get(key, limit)
    }
    fn parallel(&self) -> Parallel {
        self.0.parallel()
    }
    fn get_all(&mut self, keys: &[(&str, usize)]) -> core::result::Result<Replies, StoreError> {
        self.0.get_all(keys)
    }
    fn rest(&mut self) {
        self.0.rest();
    }
    fn detail(&mut self) -> Option<String> {
        self.0.detail()
    }
    fn delete(&mut self, key: &str) -> core::result::Result<(), StoreError> {
        self.0.delete(key)
    }
    fn list(
        &mut self,
        prefix: &str,
        limit: usize,
    ) -> core::result::Result<Vec<Object>, StoreError> {
        self.0.list(prefix, limit)
    }
    fn directories(
        &mut self,
        prefix: &str,
        limit: usize,
    ) -> core::result::Result<Vec<String>, StoreError> {
        self.0.directories(prefix, limit)
    }
    fn list_batch(
        &mut self,
        prefix: &str,
        limit: usize,
    ) -> core::result::Result<Batch, StoreError> {
        self.0.list_batch(prefix, limit)
    }
    fn requests(&self) -> Option<u64> {
        self.0.requests()
    }
    fn directories_after(
        &mut self,
        prefix: &str,
        after: &str,
        limit: usize,
    ) -> core::result::Result<(Vec<String>, bool), StoreError> {
        self.0.directories_after(prefix, after, limit)
    }
}
