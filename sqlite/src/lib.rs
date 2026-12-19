//! Native SQLite met een exclusieve eigenaar en een door de aanroeper geleende VFS.
//!
//! De C-engine krijgt een vaste heap, geen libc-bestandsfuncties en geen eigen
//! threads.
//! De veilige verbinding- en statement-API leent die boot-runtime; RAII sluit
//! ook bij vergeten handvatten de resterende C-objecten voordat de heap vrijkomt.
//!
//! # N verbindingen op één engine
//!
//! [`Engine::open`] leent de hele runtime aan één verbinding op de VFS van de
//! engine. [`Engine::open_with`] leent de engine gedeeld en de opslag van die
//! ene verbinding exclusief: de C-shim registreert per verbinding een eigen
//! VFS `replica-<n>` met een eigen kopie van haar callbacks, dus elke
//! verbinding praat alleen met haar eigen opslag-eigenaar (een eigen map, een
//! eigen stack). Een app met een database per tenant heeft zo één engine en N
//! verbindingen, elk op een eigen `applib::stacktask`, die parkeren en elkaar
//! afwisselen terwijl hun I/O loopt.
//!
//! Waarom dat veilig is. SQLite is gebouwd met `SQLITE_THREADSAFE=2`
//! ("multi-thread") en krijgt van de C-shim echte mutexen (spinsloten in
//! `c/bridge.c`):
//!
//! 1. SQLite belooft in threadsafe=2 dat verbindingen op *echt gelijktijdige*
//!    threads veilig zijn, zolang één verbinding (met haar statements) nooit
//!    op twee threads tegelijk loopt. Wat verbindingen delen (de VFS-lijst, de
//!    PRNG, de geheugenstatistiek, memsys5, de gedeelde pcache1-groep) staat
//!    onder SQLite's statische mutexen. Coroutines op één core zijn strikt
//!    minder gelijktijdig: er loopt altijd precies één stack, en een wissel
//!    gebeurt alleen op een punt dat wij kiezen.
//! 2. Parkeren gebeurt alleen in een VFS-blad: een callback van één verbinding
//!    naar haar eigen opslag (`Storage::read` en verwanten, en de
//!    progresscallback `cooperate`). Op dat moment staat SQLite midden in een
//!    operatie van *die* verbinding (haar pager, haar btree), maar nooit
//!    midden in een allocatie (memsys5 roept geen VFS aan) of in een mutatie
//!    van pcache1: die roept de pager vóór of ná zijn I/O aan, en
//!    `pagerStress` (de spill) loopt via `sqlite3PcacheFetchStress` buiten de
//!    pcache1-methoden. Met `SQLITE_ENABLE_MEMORY_MANAGEMENT` deelt pcache1
//!    één groep tussen alle verbindingen (`separateCache = 0`); een andere
//!    verbinding kan daaruit alleen een *ongepinde schone* pagina recyclen,
//!    en de pagina waarin een geparkeerde verbinding leest of schrijft, is
//!    gepind. Een geparkeerde taak houdt dus ook geen mutex vast, en dat
//!    moet: een mutex is een spinslot, en een tweede taak op dezelfde core
//!    zou er voor altijd op wachten. Het bewijs per kritieke sectie staat in
//!    `docs/port.md` ("SQLite's mutexen"); de toets `held` telt het na in
//!    elke opslagcallback.
//! 3. De C-shim heeft geen globale staat die dat tegenspreekt: de callbacks
//!    staan per verbinding in haar eigen VFS (`pAppData`), de naam van een
//!    tijdelijk bestand komt uit de entropie van die verbinding en staat in
//!    het bestand zelf, de progresshandler krijgt de callbacks van zijn eigen
//!    verbinding mee, en de enige globale tellers (de VFS-lijst, het
//!    volgnummer van een VFS-naam) staan onder `SQLITE_MUTEX_STATIC_APP1` en
//!    worden alleen in open en sluiten geraakt, nooit over een parkeerpunt
//!    heen. De PRNG van SQLite zaait één keer via de standaard-VFS; dat
//!    gebeurt in [`Engine::initialize`], vóór er een verbinding is.
//!
//! Wie ervoor zorgt dat een opslag nooit herintreedt in *dezelfde* verbinding
//! en dat een verbinding maar op één stack loopt: het type (`Connection` is
//! `!Send`, `open_with` leent de opslag exclusief) en `applib::stacktask`
//! (één stack per taak). Een opslag mag wél parkeren terwijl een andere
//! verbinding verder SQL doet; dat is de bedoeling.
//!
//! # Meer verbindingen op één bestand
//!
//! [`Engine::open_shared_with`] opent een verbinding in `locking_mode=NORMAL`
//! met `journal_mode=PERSIST`, naast andere op dezelfde database (elk op een
//! eigen core, met een opslag die naar één eigenaar van het bestand gaat).
//! SQLite vraagt dan per transactie zijn sloten aan de opslag
//! ([`Storage::lock`], [`Storage::unlock`], [`Storage::reserved`]); de opslagen
//! samen houden ze, in Rust, nooit via het OS. Een eigenaar in EXCLUSIVE
//! ([`Engine::open_with`]) merkt daar niets van: zijn opslag zegt standaard ja.
//!
//! # Meer cores
//!
//! De start kiest één keer met [`Threads`] ([`Engine::initialize_with`]):
//!
//! - [`Threads::One`] (ook [`Engine::initialize`] en
//!   [`Engine::initialize_paged`]): alles op de core die de engine startte.
//!   SQLite neemt dan geen enkele mutex (`SQLITE_CONFIG_SINGLETHREAD`) en één
//!   core betaalt niets. Een andere core die een verbinding opent, krijgt
//!   [`Error::MISUSE`].
//! - [`Threads::Many`]: meer cores (op de host: threads) mogen tegelijk
//!   verbindingen openen met [`Engine::open_with`], onder de spinsloten.
//!
//! Een [`Engine`] is `Sync`; delen over cores heeft alleen zin met
//! `Threads::Many`. Een [`Connection`] blijft `!Send`: ze wordt geopend,
//! gebruikt en gesloten op één core. Starten en stoppen (de drop van de
//! engine) doet één core, terwijl geen andere in SQLite is. De heap en de
//! paginapool blijven één geheel voor alle cores.
#![no_std]
#![cfg_attr(
    test,
    allow(
        clippy::unwrap_used,
        clippy::expect_used,
        clippy::panic,
        clippy::indexing_slicing
    )
)]

extern crate alloc;
#[cfg(feature = "std")]
extern crate std;

pub mod asynchronous;
mod callbacks;
pub mod compress;
mod ffi;
#[cfg(test)]
mod held;
#[cfg(feature = "std")]
pub mod host;
pub mod lz;
pub mod memory;
mod statement;
mod storage;
use core::{
    ffi::{CStr, c_void},
    fmt,
    marker::PhantomData,
    ptr,
};
pub use statement::{CACHE_SIZE, CacheStats, CachedStatement, Statement, Value};
pub use storage::{FileId, Lock, OpenFlags, Storage};

/// Resultaat met SQLite's primaire of uitgebreide foutcode.
pub type Result<T = ()> = core::result::Result<T, Error>;
/// Een SQLite-fout, zonder allocatie of verloren uitgebreide foutcode.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Error {
    /// De door SQLite of de VFS geretourneerde code.
    pub code: i32,
}
impl Error {
    /// Onvoldoende geheugen in de vaste SQLite-heap.
    pub const MEMORY: Self = Self { code: 7 };
    /// Deze verbinding of node mag niet schrijven.
    pub const READONLY: Self = Self { code: 8 };
    /// De opslag kon de opdracht niet uitvoeren.
    pub const IO: Self = Self { code: 10 };
    /// De opslaglimiet is bereikt.
    pub const FULL: Self = Self { code: 13 };
    /// Het bestand kan niet worden geopend.
    pub const CANNOT_OPEN: Self = Self { code: 14 };
    /// De aanroep past niet bij de levensloop of het opslagcontract.
    pub const MISUSE: Self = Self { code: 21 };
    /// Parameter- of kolomnummer buiten bereik.
    pub const RANGE: Self = Self { code: 25 };
    /// Externe tekst is geen geldige UTF-8.
    pub const TEXT: Self = Self { code: 20 };
}
impl fmt::Display for Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "sqlite: code={}", self.code)
    }
}
impl core::error::Error for Error {}
pub(crate) fn check(code: i32) -> Result {
    if code == 0 {
        Ok(())
    } else {
        Err(Error { code })
    }
}

/// `REPLICA_OPEN_READONLY` en `REPLICA_OPEN_SHARED` uit `c/bridge.h`.
const OPEN_READ_ONLY: i32 = 1;
const OPEN_SHARED: i32 = 2;

/// Hoeveel cores (op de host: threads) tegelijk in SQLite mogen zijn; gekozen
/// bij de start van de engine ([`Engine::initialize_with`]).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Threads {
    /// Eén core: elke verbinding wordt geopend op de core die de engine
    /// startte. SQLite neemt geen mutexen. Een open vanaf een andere core
    /// faalt met [`Error::MISUSE`].
    One,
    /// Meer cores tegelijk, elke verbinding op één core. SQLite's mutexen zijn
    /// spinsloten (`c/bridge.c`).
    Many,
}
/// De unieke procesruntime; de heap en opslag blijven exclusief geleend.
///
/// # Invariants
/// Dit type is `Sync` en niet `Send`: de core die de runtime start, stopt hem
/// ook; andere cores lenen hem gedeeld voor [`Engine::open_with`]. C bewaart
/// geen verwijzing naar dit verplaatsbare handvat, alleen naar de geleende
/// buffers.
pub struct Engine<'a, B: Storage> {
    _owner: PhantomData<(&'a mut B, &'a mut [u64], *mut ())>,
}
// SAFETY: Via `&Engine` zijn alleen `open_with` en `open_read_only_with`
// bereikbaar. Die raken `B` en de heap niet vanuit Rust. Met `Threads::Many`
// staat in C alles wat verbindingen delen onder SQLite's mutexen
// (`SQLITE_THREADSAFE=2`) of onder die van de shim (`c/bridge.c`). Met
// `Threads::One` zijn er geen mutexen, en weigert de shim elke open vanaf een
// andere core dan die van de start (`SQLITE_MISUSE`), dus er komt geen tweede
// core in SQLite. De callbacks naar `B` (de standaard-VFS)
// lopen alleen in `initialize` (het zaad van de PRNG), op de verbinding uit
// `Engine::open` (`&mut self`) en in de drop; geen van de drie kan vanaf een
// andere core, want het type is niet `Send`. De verbinding die een andere
// core opent is `!Send` en blijft daar.
unsafe impl<B: Storage> Sync for Engine<'_, B> {}
impl<'a, B: Storage> Engine<'a, B> {
    /// Initialiseert de unieke SQLite-runtime tijdens de bootfase.
    ///
    /// # Safety
    /// Er mag in dit proces geen andere SQLite-runtime actief zijn of tegelijk
    /// worden gestart. Opslagcallbacks mogen niet in SQLite herintreden. Deze
    /// voorwaarde hoort bij de boot-schil, omdat SQLite zelf procesglobale
    /// C-staat bevat.
    pub unsafe fn initialize(heap: &'a mut [u64], backend: &'a mut B) -> Result<Self> {
        // SAFETY: Dezelfde voorwaarden, doorgegeven aan de aanroeper.
        unsafe { Self::initialize_paged(heap, backend, 4096) }
    }
    /// Als [`Engine::initialize`], met de paginacache in slots van `page_size`
    /// (512..=65536, een macht van twee): de paginamaat van de databases van de
    /// app. Een grotere pagina dan het slot komt uit de heap en vult die; een
    /// kleinere laat de rest van zijn slot leeg. `initialize` neemt 4 KiB;
    /// gecomprimeerde opslag ([`compress`]) wil grotere pagina's, bijvoorbeeld
    /// 16 KiB.
    ///
    /// # Safety
    /// Als [`Engine::initialize`].
    pub unsafe fn initialize_paged(
        heap: &'a mut [u64],
        backend: &'a mut B,
        page_size: u32,
    ) -> Result<Self> {
        // SAFETY: Dezelfde voorwaarden, doorgegeven aan de aanroeper.
        unsafe { Self::initialize_with(heap, backend, page_size, Threads::One) }
    }
    /// Als [`Engine::initialize_paged`], met de keuze voor één of meer cores
    /// ([`Threads`]). `initialize` en `initialize_paged` nemen
    /// [`Threads::One`].
    ///
    /// # Safety
    /// Als [`Engine::initialize`].
    pub unsafe fn initialize_with(
        heap: &'a mut [u64],
        backend: &'a mut B,
        page_size: u32,
        threads: Threads,
    ) -> Result<Self> {
        let bytes = heap
            .len()
            .checked_mul(8)
            .and_then(|n| i32::try_from(n).ok())
            .ok_or(Error::MEMORY)?;
        let page_size = i32::try_from(page_size).map_err(|_| Error::MISUSE)?;
        let callbacks = callbacks::callbacks(backend);
        // SAFETY: De aanroeper bewijst de unieke boot-runtime; heap en B zijn geleend
        // tot Drop. De C-shim kopieert callbacks voordat deze stackwaarde verdwijnt.
        check(unsafe {
            ffi::replica_sqlite_init(
                heap.as_mut_ptr().cast(),
                bytes,
                page_size,
                i32::from(threads == Threads::Many),
                &callbacks,
            )
        })?;
        Ok(Self {
            _owner: PhantomData,
        })
    }
    /// Opent één verbinding en leent daarvoor de hele runtime.
    pub fn open<'e>(&'e mut self, path: &CStr) -> Result<Connection<'e, 'a, B>> {
        let mut raw = ptr::null_mut();
        // SAFETY: self is de exclusieve runtime en path blijft geldig gedurende open.
        check(unsafe { ffi::replica_sqlite_open(path.as_ptr(), &mut raw) })?;
        if raw.is_null() {
            return Err(Error::MEMORY);
        }
        Ok(Connection {
            raw,
            cache: statement::StatementCache::new(),
            _borrow: PhantomData,
        })
    }
    /// Opent één bestaande database alleen-lezen (`query_only`): iedere
    /// schrijvende SQL faalt met `SQLITE_READONLY`.
    pub fn open_read_only<'e>(&'e mut self, path: &CStr) -> Result<Connection<'e, 'a, B>> {
        let mut raw = ptr::null_mut();
        // SAFETY: self is de exclusieve runtime en path blijft geldig gedurende open.
        check(unsafe { ffi::replica_sqlite_open_read_only(path.as_ptr(), &mut raw) })?;
        if raw.is_null() {
            return Err(Error::MEMORY);
        }
        Ok(Connection {
            raw,
            cache: statement::StatementCache::new(),
            _borrow: PhantomData,
        })
    }
    /// Opent een verbinding op haar eigen opslag, naast andere verbindingen
    /// van deze engine (zie de moduledocs: één engine, N verbindingen).
    ///
    /// De engine is gedeeld geleend, `backend` exclusief, zolang de verbinding
    /// leeft. De C-shim registreert een eigen VFS `replica-<n>` met de
    /// callbacks van `backend`; sluiten haalt die weer weg. `backend` mag in
    /// zijn callbacks parkeren (een [`asynchronous::Bridge`] op een eigen
    /// stack) terwijl een andere verbinding van deze engine SQL doet, op
    /// dezelfde core of, met [`Threads::Many`], op een andere. Op een engine
    /// met [`Threads::One`] faalt een open vanaf een andere core dan die van
    /// de start met [`Error::MISUSE`].
    pub fn open_with<'e, B2: Storage>(
        &'e self,
        path: &CStr,
        backend: &'e mut B2,
    ) -> Result<Connection<'e, 'a, B2>> {
        self.open_own(path, backend, 0)
    }
    /// Als [`Engine::open_with`], alleen-lezen (`query_only`).
    pub fn open_read_only_with<'e, B2: Storage>(
        &'e self,
        path: &CStr,
        backend: &'e mut B2,
    ) -> Result<Connection<'e, 'a, B2>> {
        self.open_own(path, backend, OPEN_READ_ONLY)
    }
    /// Als [`Engine::open_with`], als één van meer lees-schrijfverbindingen
    /// op hetzelfde bestand: `locking_mode=NORMAL`, `journal_mode=PERSIST`,
    /// en het journal blijft open tussen transacties (zoals bij EXCLUSIVE:
    /// geen open en verwijdering per commit). Elke transactie vraagt
    /// dan een slot aan `backend` ([`Storage::lock`]): `Shared` om te lezen,
    /// `Reserved` om te gaan schrijven, `Exclusive` vóór de eerste write in
    /// de database, en terug na het journal. De opslagen van die verbindingen
    /// houden samen de sloten; zonder dat is het bestand niet veilig.
    ///
    /// SQLite kijkt in deze modus bij elke transactie naar een heet journal
    /// ([`Storage::exists`], [`Storage::reserved`], en ligt er een: de maat
    /// en de eerste byte), naar de change counter (16 bytes op offset 24) en
    /// naar de maat; is de counter anders, dan gaat de hele paginacache van
    /// deze verbinding leeg. Een opslag mag die vragen zelf beantwoorden
    /// zolang hij weet dat er niets veranderde, en de proef op een heet
    /// journal zolang hij weet dat er geen is (`exists` nee, `reserved` ja).
    pub fn open_shared_with<'e, B2: Storage>(
        &'e self,
        path: &CStr,
        backend: &'e mut B2,
    ) -> Result<Connection<'e, 'a, B2>> {
        self.open_own(path, backend, OPEN_SHARED)
    }
    fn open_own<'e, B2: Storage>(
        &'e self,
        path: &CStr,
        backend: &'e mut B2,
        flags: i32,
    ) -> Result<Connection<'e, 'a, B2>> {
        let callbacks = callbacks::callbacks(backend);
        let mut raw = ptr::null_mut();
        // SAFETY: De engine leeft (gedeeld geleend voor 'e) en is de unieke
        // runtime; `backend` blijft exclusief geleend en op zijn adres tot de
        // verbinding sluit, want de verbinding draagt 'e. De C-shim kopieert de
        // callbacks naar haar eigen VFS vóór deze stackwaarde verdwijnt. Wordt
        // de verbinding vergeten (mem::forget), dan wijst de shim haar
        // callbacks bij `Engine::drop` naar dode stubs vóór het sluiten.
        check(unsafe {
            ffi::replica_sqlite_open_with(path.as_ptr(), &callbacks, flags, &mut raw)
        })?;
        if raw.is_null() {
            return Err(Error::MEMORY);
        }
        Ok(Connection {
            raw,
            cache: statement::StatementCache::new(),
            _borrow: PhantomData,
        })
    }
}
impl<B: Storage> Drop for Engine<'_, B> {
    fn drop(&mut self) {
        // SAFETY: De levenslopen sluiten verdere veilige toegang uit. De C-shim ruimt
        // ook met mem::forget gelekte verbindingen/statements op vóór heap/B vrij zijn.
        unsafe { ffi::replica_sqlite_end() };
    }
}
/// Eén verbinding: haar eigenaar serialiseert haar SQL.
///
/// Uit [`Engine::open`] leent ze de hele runtime exclusief; uit
/// [`Engine::open_with`] de engine gedeeld en haar eigen opslag `B`
/// exclusief. `!Send` en `!Sync`: een verbinding loopt op één stack, op de
/// core die haar opende.
pub struct Connection<'e, 'a, B: Storage> {
    pub(crate) raw: *mut c_void,
    cache: statement::StatementCache,
    _borrow: PhantomData<(&'e mut B, &'a mut [u64], *mut ())>,
}
impl<B: Storage> Connection<'_, '_, B> {
    /// Voert SQL uit; commitfouten van de VFS komen ongewijzigd terug.
    pub fn execute(&mut self, sql: &CStr) -> Result {
        // SAFETY: De verbinding is exclusief; exec behoudt sql noch callbacks.
        check(unsafe {
            ffi::sqlite3_exec(
                self.raw,
                sql.as_ptr(),
                ptr::null(),
                ptr::null_mut(),
                ptr::null_mut(),
            )
        })
    }
    /// Bereidt exact één statement voor; volgende statements worden geweigerd.
    pub fn prepare<'s>(&'s mut self, sql: &CStr) -> Result<Statement<'s>> {
        Statement::prepare(self.raw, sql)
    }
    /// Een voorbereid statement uit de cache van deze verbinding (een LRU
    /// van [`CACHE_SIZE`], op de SQL-tekst); een miss bereidt het voor zoals
    /// [`Connection::prepare`]. Bij zijn drop gaat het gereset en zonder
    /// bindingen terug. Een vergeten (`mem::forget`) statement verlaat de
    /// cache en sluit met de verbinding.
    pub fn prepare_cached<'s>(&'s mut self, sql: &CStr) -> Result<CachedStatement<'s>> {
        CachedStatement::get(self.raw, &mut self.cache, sql)
    }
    /// Finaliseert alle statements in de cache, bijvoorbeeld bij krapte in de
    /// vaste heap: een voorbereid statement houdt zijn geheugen vast.
    pub fn clear_statement_cache(&mut self) {
        self.cache.clear();
    }
    /// De tellers van de statement-cache.
    pub fn statement_cache_stats(&self) -> CacheStats {
        self.cache.stats()
    }
    /// Het aantal gewijzigde rijen van het laatst voltooide statement.
    pub fn changes(&self) -> i64 {
        // SAFETY: Deze lening kan niet naast een actieve statement-mutatie bestaan.
        unsafe { ffi::sqlite3_changes64(self.raw) }
    }
}
impl<B: Storage> Drop for Connection<'_, '_, B> {
    fn drop(&mut self) {
        // Eerst de cache: zijn handvatten zijn van deze verbinding.
        self.cache.clear();
        // SAFETY: Geen statement kan deze eigenaar veilig overleven; de C-shim
        // sluit ook vergeten statements, zodat close geen verbinding laat lekken.
        unsafe { ffi::replica_sqlite_close(self.raw) };
    }
}
/// Het gepinde SQLite-versienummer, bijvoorbeeld 3053004 voor 3.53.4.
pub fn version_number() -> i32 {
    // SAFETY: Dit leest alleen SQLite's constante versienummer, zonder runtime.
    unsafe { ffi::sqlite3_libversion_number() }
}
