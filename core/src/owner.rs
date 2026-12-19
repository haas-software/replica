//! De expliciete Replica-levensloop van één app-eigenaar; geen verborgen threads.
//!
//! # Eén pad naar de store
//!
//! 1. **Capture** ([`Replica::capture`], in rust): het beeld naar de spool en
//!    de intentie duurzaam (het manifest ligt vast, de marker staat onzeker).
//!    Lokaal; geen store-call. Een snapshot leest de eigenaar over meer
//!    rustmomenten, hoogstens [`STEP_MS`] per moment ([`crate::capture::Plan`]);
//!    naast een rollbackjournal met een kop wordt geen beeld genomen.
//! 2. **Versturen** ([`Publication::send`], zonder rust, op de stack van de
//!    pomp): de delen, het manifest, bij een snapshot `current`. Vlak vóór
//!    elke PUT het schrijfrecht ([`Right`]). Mislukt het, dan gaat later
//!    precies hetzelfde opnieuw.
//! 3. **Bevestigen** ([`Replica::acknowledge`], in rust): de marker op de
//!    nieuwe sequence en de tracking bevestigd; of, na een mislukte poging,
//!    de intentie terug bij de eigenaar tot de volgende.
//!
//! Het onderhoud is een losse taak ([`Replica::maintenance_begin`],
//! [`Maintenance::run`], [`Replica::maintenance_finish`]). De eigenaar roept
//! de store zelf nooit aan.
//!
//! # De eigenaar los van de VFS
//!
//! De SQL-kant (een verbinding op haar eigen stack) en de Sync-kant delen
//! twee dingen: de tracking met de lokale marker ([`State`], in een
//! `Rc<RefCell<..>>`) en het schrijfrecht ([`Right`], dat iedereen alleen
//! leest). De [`Vfs`] die [`Replica::vfs`] (of [`Tracker::vfs`]) geeft, leent
//! de eigenaar dus niet: hij houdt eigen handvatten op die gedeelde staat, en
//! de eigenaar blijft vrij terwijl de verbinding openstaat.
//!
//! Gedeeld eigendom is meestal een teken dat de eigenaar nog niet gekozen
//! is. Hier is hij gekozen, alleen niet in de tijd: in rust is de staat van
//! de eigenaar, midden in een SQL-callback van de VFS. Dat is het
//! rustprotocol, en de `RefCell` is de controle erop.
//!
//! ## Het rustprotocol
//!
//! - **De VFS** leent de staat alleen binnen één callback (open, write,
//!   truncate, sync, remove), en houdt die lening wél vast over de opslag-I/O
//!   van die callback heen (de dirty log, de marker). Een callback
//!   die de staat niet kan lenen, geeft `SQLITE_BUSY` zonder I/O.
//! - **De eigenaar** leent de staat in [`Replica::capture`],
//!   [`Replica::acknowledge`], [`Replica::maintenance_begin`] en
//!   [`Replica::maintenance_finish`], van begin tot eind, ook over hun lokale
//!   I/O. Kan hij niet lenen, dan geven ze [`Error::Busy`] zonder iets te
//!   wijzigen. Ze mogen dus alleen lopen terwijl de SQL-kant **in rust** is:
//!   geen lopend statement, geen open transactie.
//! - **Zonder rust** mogen: [`Publication::send`] (alleen spool en store),
//!   [`Maintenance::run`] (alleen de store) en [`Replica::status`]. Zo
//!   blokkeert een upload van megabytes geen enkel verzoek.
//! - **Geen lening over een `.await`**: alle leningen hier zijn synchroon en
//!   eindigen binnen hun functie.
use crate::{
    Error, Result,
    capture::{Capture, Plan},
    local::Name,
    maintenance::{self, Budget, Fence, Known, Report, Schedule, Sweep, Task},
    marker::{LocalMarker, Marker},
    object::{Store, StoreError},
    prepare::{self, Reason},
    replication::{self, Batch, Intent},
    string,
    time::Time,
    tracking::{Tracked, Tracking, sqlite_error},
    writer::{LeaseState, Right, discovery},
};
use alloc::rc::Rc;
use alloc::string::String;
use core::cell::{Cell, Ref, RefCell};
use core::ffi::CStr;
use replica_sqlite::{FileId, Lock, OpenFlags, Storage};
/// Configuratie vóór Prepare. De app bezit transport, klok en entropie.
pub struct Config {
    /// `prefix/domain` in objectopslag.
    pub namespace: String,
    /// Bestemmingshash uit `marker::destination`.
    pub destination: String,
    /// Canoniek databasepad in de VFS.
    pub path: Name,
    /// Hard maximum voor tracking/coverage-pagina's.
    pub pages: u32,
    /// Paginabytes per segment: 64 KiB..16 MiB, standaard 4 MiB.
    pub segment_bytes: usize,
    /// Segmenten gecomprimeerd (`SPINSEG2`) in de objectopslag; standaard uit,
    /// zodat ook een lezer zonder `SPINSEG2` ze kan lezen. Lezen kan altijd beide.
    pub compress: bool,
    /// Synchronisatie-interval in hele seconden, standaard 60.
    pub interval: u32,
    /// Generatieleeftijd in seconden, standaard één week.
    pub generation: u64,
    /// Generatiebewaartermijn in seconden, standaard vier weken.
    pub retention: u64,
    /// Bewaarschema voor incrementen binnen één generatie.
    pub schedule: Schedule,
    /// Expliciete toestemming voor lokale adoptie zonder bestaande marker.
    pub adopt_local: bool,
    /// Seconden na het begin van een generatie waarin een invalidatie nog
    /// geen verse snapshot krijgt, standaard [`SNAPSHOT_S`], hoogstens een dag.
    pub snapshot_wait: i64,
}
impl Config {
    /// Standaardwaarden, met expliciet databasebudget en bestemming.
    pub fn new(namespace: &str, destination: &str, path: Name, pages: u32) -> Result<Self> {
        let out = Self {
            namespace: string(namespace)?,
            destination: string(destination)?,
            path,
            pages,
            segment_bytes: 4 << 20,
            compress: false,
            interval: 60,
            generation: 7 * 86400,
            retention: 28 * 86400,
            schedule: Schedule::defaults()?,
            adopt_local: false,
            snapshot_wait: SNAPSHOT_S,
        };
        out.validate()?;
        Ok(out)
    }
    fn validate(&self) -> Result {
        if self.namespace.is_empty()
            || self.namespace.ends_with('/')
            || self.namespace.contains("..")
            || self.namespace.len() > 512
            || self.pages == 0
            || self.interval == 0
            || !(65536..=16 << 20).contains(&self.segment_bytes)
            || self.generation == 0
            || self.retention == 0
            || self.generation > i64::MAX as u64
            || self.retention > i64::MAX as u64
            || !(0..=86_400).contains(&self.snapshot_wait)
        {
            return Err(Error::State);
        }
        Marker::new(&self.destination, "", Time::ZERO)?;
        self.path.suffix(".replica-restore-data")?;
        Ok(())
    }
}
/// Na zoveel milliseconden (monotone klok) begint de eigenaar in hetzelfde
/// rustmoment geen volgend segment van een snapshot meer: het volgende
/// rustmoment gaat verder. Eén segment wordt altijd afgemaakt, dus een stap
/// duurt hoogstens dit plus één segment.
///
/// GEMETEN 12-12-2026 (M4 Pro, 3 GiB op een USB-SSD, segmenten van 4 MiB,
/// elk met zijn eigen `fsync`): gecomprimeerd gemiddeld 42 ms per segment,
/// hoogstens 62 ms; ongecomprimeerd gemiddeld 23 ms, één uitschieter van
/// 168 ms (de `fsync`).
pub const STEP_MS: u64 = 25;
/// Eén afgeronde beurt; onderhoud kan ook bij een ongewijzigde database plaatsvinden.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub struct Synced {
    /// Er is een snapshot of increment bevestigd.
    pub published: bool,
    /// Het nummer van de capture die gepubliceerd is ([`Publication::capture`]);
    /// 0 zonder publicatie. Een host die wacht tot een write in de store
    /// staat, vergelijkt dit met [`Replica::begun`] van het moment van de write.
    pub capture: u64,
    /// Aantal gecompacteerde en geprunede manifesten.
    pub maintenance: Report,
    /// Verwijderde objecten uit verlopen generaties.
    pub expired_objects: usize,
}
/// Status zonder strings uit een externe foutmelding of geleende buffers.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Status {
    /// Reden van de laatste Prepare of snapshotvernieuwing.
    pub reason: Reason,
    /// Tijd van de laatste synchronisatiepoging, ook bij een fout.
    pub attempted: Option<Time>,
    /// Tijd van de laatste volledig geslaagde beurt.
    pub synced: Option<Time>,
    /// Laatste fout; transportfouten maken de generatie niet beschadigd.
    pub error: Option<Error>,
}
/// De staat die eigenaar en VFS delen: de lokale marker en de tracking.
pub struct State {
    marker: LocalMarker,
    tracking: Tracking,
}
/// Eén eigenaar van marker, dirty logs en cadans. Alle SQL-writes lopen via `vfs`.
///
/// Zie de moduledocs voor het rustprotocol: de VFS mag openblijven, maar de
/// stappen die de tracking raken lopen alleen terwijl de SQL-kant in rust is.
///
/// Alleen de houder van de schrijverlease maakt een eigenaar. Zonder geldig
/// [`Right`] begint er geen transactie, geen capture en geen PUT. Deze
/// bibliotheek verstopt geen achtergrondtaak of runtime.
pub struct Replica {
    config: Config,
    /// Het schrijfrecht van de claim: gelezen, nooit geschreven.
    right: Right,
    /// Gedeeld met elke VFS, onder het rustprotocol.
    state: Rc<RefCell<State>>,
    /// Gedeeld met elke VFS: dicht begint er geen transactie meer.
    closed: Rc<Cell<bool>>,
    status: Status,
    maintenance_at: Option<Time>,
    /// Onderhoudsrondes op rij die mislukten: de backoff van [`MAINTENANCE_S`].
    failures: u32,
    /// Een verse snapshot wacht ([`SNAPSHOT_S`]): de seconden die de host
    /// nog te horen krijgt, nul als hij ze al hoorde.
    held: Option<i64>,
    /// De laatste invalidatie was bewezen schade in de store: die wacht één
    /// keer niet. `skipped`: wanneer dat het laatst gebruikt is.
    repair: bool,
    skipped: Option<Time>,
    /// Deze capture is die van een flush: zij wacht niet.
    closing: bool,
    /// Waar de opruiming van de generaties van deze database is, tussen twee
    /// rondes.
    sweep: Sweep,
    /// Wat de eigenaar van zijn generatie in de store weet; `None` zolang een
    /// ronde het heeft, en tot de eerste ronde van een leven of een generatie.
    known: Option<Known>,
    /// Een publicatie is bij de pomp, tussen [`Replica::capture`] en
    /// [`Replica::acknowledge`].
    pending: bool,
    maintaining: bool,
    /// De intentie waarvan de laatste poging mislukte, of die van vóór een
    /// herstart: de volgende [`Replica::capture`] geeft haar terug in plaats
    /// van een nieuw beeld te maken.
    outstanding: Option<Publication>,
    /// Captures die in dit leven begonnen.
    begun: u64,
    /// Het hoogste nummer dat gepubliceerd is.
    confirmed: u64,
    /// De revisie van de tracking toen de database leeg bleek (0 bytes, nog
    /// nooit geschreven, nog geen snapshot): niets te publiceren tot er een
    /// write komt. Een jaarbestand dat SQLite alleen aanmaakte, hield de
    /// lease anders vast bij het sluiten (een host-app, 10-12-2026).
    empty: Option<u64>,
    /// Een snapshot die over meer rustmomenten gelezen wordt: zolang gaat elk
    /// rustmoment ermee verder ([`Replica::is_reading`]).
    capturing: Option<Plan>,
}
/// Een onderhoudsbeurt als losse taak: alleen de store (en willekeur voor
/// poging-id's), nooit SQLite, marker of tracking. De frontier is bij
/// [`Replica::maintenance_begin`] al duurzaam vastgelegd. Vóór elke PUT en
/// DELETE toetst hij het schrijfrecht: zonder stopt hij met
/// [`Error::LeaseLost`].
///
/// De taak draagt wat de eigenaar van zijn generatie weet ([`Known`]) naar
/// de databaan en terug: [`Replica::maintenance_finish`] neemt het weer over,
/// ook na een fout, met wat de ronde tot dan toe deed.
pub struct Maintenance {
    right: Right,
    namespace: String,
    known: Known,
    sequence: u64,
    sealed_at: Time,
    now: Time,
    levels: alloc::vec::Vec<crate::maintenance::Level>,
    budget: (u32, usize),
    retention: u64,
}
impl Maintenance {
    /// Compactie, uitdunnen en verlopen generaties, binnen het budget van
    /// één ronde ([`maintenance::ROUND_CALLS`] store-calls); wat niet past,
    /// doet de volgende. Elke PUT en DELETE alleen met een geldig
    /// schrijfrecht, gemeten op de klok van `b` vlak ervoor; vóór de eerste
    /// DELETE leest `lease` de lease in de store (S3:
    /// `|s| s.lease(key, ttl).read()`), en die moet nog van deze schrijver
    /// zijn (eigenaar en generatie). Een onbereikbare lease stopt de ronde
    /// als transportfout: wat blijft staan, is hoogstens afval.
    pub fn run<B: Storage, S: Store>(
        &mut self,
        b: &mut B,
        store: &mut S,
        mut lease: impl FnMut(&mut S) -> discovery::Result<(LeaseState, String)>,
    ) -> Result<Synced> {
        let mut fence = Leased {
            right: &self.right,
            read: &mut lease,
        };
        let schedule = Schedule::new(&self.levels)?;
        let task = Task {
            namespace: &self.namespace,
            sequence: self.sequence,
            sealed_at: self.sealed_at,
            schedule: &schedule,
            now: self.now,
            budget: Budget {
                pages: self.budget.0,
                segment_bytes: self.budget.1,
            },
            retention: self.retention,
        };
        let (maintenance, expired_objects) = self.known.round(b, store, &task, &mut fence)?;
        Ok(Synced {
            published: false,
            capture: 0,
            maintenance,
            expired_objects,
        })
    }
    /// Waar de ronde mislukte, voor de logregel: de stap (`maintain-list`,
    /// `-audit`, `-merge`, `-prune`, `-generations`) en, als een store-call
    /// mislukte, `:call:sleutel:wat-de-store-zei`, zonder spaties.
    pub fn stage(&self) -> &str {
        self.known.failed()
    }
}
/// Zoveel seconden na het begin van een generatie neemt de eigenaar op zijn
/// vroegst een verse snapshot omdat hij haar ongeldig verklaarde (een write
/// buiten de VFS, een gat, schade in de store). Een fout die elke publicatie
/// ongeldig maakt, schreef anders elke halve minuut een volledige snapshot:
/// op 10 tot 12 december 2026 ruim 2.500 generaties per dag van één kleine
/// database. Nu hoogstens 96 per dag. De vernieuwing op leeftijd en de
/// eerste snapshot van een database wachten hier niet op.
pub const SNAPSHOT_S: i64 = 900;
/// Seconden tussen twee onderhoudsrondes van één database. Na een mislukte
/// ronde het dubbele, tot [`MAINTENANCE_MOST_S`].
pub const MAINTENANCE_S: i64 = 60;
/// De langste wachttijd na mislukte onderhoudsrondes op rij: een kwartier,
/// één venster van het fijnste niveau.
pub const MAINTENANCE_MOST_S: i64 = 900;
/// Eén publicatie onderweg, tussen [`Replica::capture`] en
/// [`Replica::acknowledge`]: de intentie staat duurzaam, de pomp verstuurt.
pub struct Publication {
    intent: Intent,
    right: Right,
    capture: u64,
}
impl Publication {
    /// Het nummer van deze capture in dit leven van de eigenaar
    /// ([`Replica::begun`] toen hij begon); 0 voor een intentie van vóór een
    /// herstart: die bevat geen write van dit leven.
    pub fn capture(&self) -> u64 {
        self.capture
    }
    /// Hoeveel pagina's deze capture meeneemt.
    pub fn pages(&self) -> u64 {
        self.intent.page_count()
    }
    /// Waar de tijd van de capture heen ging.
    pub fn stats(&self) -> crate::capture::Stats {
        self.intent.stats()
    }
    /// De sleutel van het manifest in de store.
    pub fn key(&self) -> &str {
        self.intent.key()
    }
    /// Verstuurt de delen en het manifest ([`Intent::send`]): alleen de spool
    /// en de store, nooit SQLite, marker of tracking, dus dit mag op een
    /// eigen stack naast de eigenaar. Vlak vóór elke PUT het schrijfrecht, op
    /// de klok van `b`. De uitkomst gaat naar [`Replica::acknowledge`].
    pub fn send<B: Storage, S: Store>(&self, b: &mut B, store: &mut S) -> Result {
        self.intent.send(b, store, &self.right)
    }
}
/// De SQL-kant van een eigenaar: wat een VFS nodig heeft, zonder de eigenaar
/// zelf. Een host geeft dit aan zijn SQL-taak en houdt de [`Replica`] bij zijn
/// Sync-taak; [`Tracker::vfs`] maakt er per verbinding een [`Vfs`] van.
#[derive(Clone)]
pub struct Tracker {
    path: Name,
    right: Right,
    state: Rc<RefCell<State>>,
    closed: Rc<Cell<bool>>,
}
impl Tracker {
    /// De getrackte VFS over `b`. Lezen mag altijd; het schrijfrecht wordt
    /// aan het begin van elke transactie getoetst (zie [`Vfs`]).
    pub fn vfs<'a, B: Storage>(&self, b: &'a mut B) -> Result<Vfs<'a, B>> {
        if self.closed.get() {
            return Err(Error::State);
        }
        Ok(Vfs {
            journal_name: self.path.suffix("-journal")?,
            tracker: self.clone(),
            storage: b,
            main: None,
            journal: None,
            writing: false,
        })
    }
    /// Het canonieke pad van de database in deze opslag.
    pub fn path(&self) -> Name {
        self.path
    }
}
/// De [`Fence`] van het onderhoud: het schrijfrecht van deze eigenaar, en
/// de lease in de store vóór een reeks DELETEs.
struct Leased<'a, S> {
    right: &'a Right,
    read: &'a mut dyn FnMut(&mut S) -> discovery::Result<(LeaseState, String)>,
}
impl<B: Storage, S> Fence<B, S> for Leased<'_, S> {
    fn token(&self) -> u64 {
        self.right.token()
    }
    fn write(&mut self, b: &mut B) -> Result {
        self.right.check(b)
    }
    fn deletes(&mut self, b: &mut B, store: &mut S) -> Result {
        self.right.check(b)?;
        match (self.read)(store) {
            Ok((state, _))
                if state.owner == self.right.owner() && state.generation == self.right.token() =>
            {
                Ok(())
            }
            Err(discovery::Error::Unreachable) => Err(Error::Object(StoreError::Transport)),
            // Een andere houder, of geen lease meer: niet van ons.
            Ok(_) | Err(_) => Err(Error::LeaseLost),
        }
    }
}
/// SQLITE_BUSY: de gedeelde staat is geleend (zie het rustprotocol).
const BUSY: replica_sqlite::Error = replica_sqlite::Error { code: 5 };
/// De getrackte VFS van één verbinding. Leent de eigenaar niet: per callback
/// leent hij de gedeelde staat (zie het rustprotocol).
///
/// # Het schrijfrecht: alleen aan het begin van een transactie
///
/// De lease wordt getoetst bij de eerste journal-write van een transactie
/// (de journalheader, vóór SQLite één databasepagina schrijft), nooit
/// middenin. Is de eigenaar dan dicht of het schrijfrecht niet geldig
/// ([`crate::writer::Phase`]), dan is die write `SQLITE_READONLY` en is er
/// niets veranderd. Een transactie die loopt, maakt altijd af of rolt lokaal terug:
/// een weigering halverwege liet SQLite met een half geschreven database en
/// een journal dat hij niet meer mocht afmaken (11-12-2026, review van
/// v3.2.9). Het lokale bestand is de primaire kopie; wat na de deadline nog
/// lokaal gecommit wordt, publiceert alleen wie de lease dan houdt.
///
/// Het einde van een transactie is de genulde journalheader (EXCLUSIVE), een
/// journal van nul bytes (TRUNCATE) of een gesloten of verwijderd journal
/// (DELETE). Een databasewrite zonder open journal (een journalmodus zonder
/// bestand) telt zelf als begin. Het terugspelen van een heet journal bij het
/// openen is geen begin: dat is de lokale rollback van een transactie die al
/// liep.
pub struct Vfs<'a, B: Storage> {
    tracker: Tracker,
    storage: &'a mut B,
    main: Option<FileId>,
    /// `<pad>-journal`: het rollbackjournal van de database.
    journal_name: Name,
    journal: Option<FileId>,
    /// Een transactie loopt: haar begin is getoetst, de rest gaat door.
    writing: bool,
}
impl<'a, B: Storage> Vfs<'a, B> {
    /// De opslag terug na de verbinding: een host die zijn bestanden opnieuw
    /// voorbereidt (een nieuwe lease na een verlopen, de vorige [`Replica`]
    /// gesloten) opent de volgende verbinding op dezelfde opslag.
    pub fn into_storage(self) -> &'a mut B {
        self.storage
    }
}
impl<B: Storage> Vfs<'_, B> {
    /// Mag er nu een transactie beginnen? Dicht, of geen geldig schrijfrecht
    /// op de klok van de opslag: `SQLITE_READONLY`.
    fn gate(&mut self) -> replica_sqlite::Result {
        if self.tracker.closed.get() {
            return Err(replica_sqlite::Error::READONLY);
        }
        self.tracker
            .right
            .check(&mut *self.storage)
            .map_err(sqlite_error)
    }
    /// Een write of truncate van `file`: het begin van een transactie wordt
    /// getoetst, haar einde genoteerd (zie de typedocs). `ends`: deze call
    /// maakt het journal leeg.
    fn change(&mut self, file: FileId, ends: bool) -> replica_sqlite::Result {
        if self.journal == Some(file) {
            if ends {
                self.writing = false;
                return Ok(());
            }
        } else if self.main != Some(file) || self.journal.is_some() {
            // Een tijdelijk bestand, of de database onder een open journal:
            // binnen een transactie, of de rollback van een heet journal.
            return Ok(());
        }
        if !self.writing {
            self.gate()?;
            self.writing = true;
        }
        Ok(())
    }
    /// Eén callback via de tracking-VFS, met de staat geleend voor precies
    /// deze callback.
    fn tracked<R>(
        &mut self,
        f: impl FnOnce(&mut Tracked<'_, B, LocalMarker>) -> replica_sqlite::Result<R>,
    ) -> replica_sqlite::Result<R> {
        let state = Rc::clone(&self.tracker.state);
        let mut guard = state.try_borrow_mut().map_err(|_| BUSY)?;
        let st = &mut *guard;
        let mut tracked = st.tracking.wrap(&mut *self.storage, &mut st.marker);
        tracked.main = self.main;
        let result = f(&mut tracked);
        self.main = tracked.main;
        result
    }
}
impl<B: Storage> Storage for Vfs<'_, B> {
    fn cooperate(&mut self) -> replica_sqlite::Result {
        self.storage.cooperate()
    }
    fn lock(&mut self, file: FileId, level: Lock) -> replica_sqlite::Result {
        self.storage.lock(file, level)
    }
    fn unlock(&mut self, file: FileId, level: Lock) -> replica_sqlite::Result {
        self.storage.unlock(file, level)
    }
    fn reserved(&mut self, file: FileId) -> replica_sqlite::Result<bool> {
        self.storage.reserved(file)
    }
    fn open(&mut self, name: &CStr, flags: OpenFlags) -> replica_sqlite::Result<FileId> {
        let main = name == self.tracker.path.cstr().map_err(sqlite_error)?;
        if !main {
            let id = self.storage.open(name, flags)?;
            if name == self.journal_name.cstr().map_err(sqlite_error)? {
                self.journal = Some(id);
            }
            return Ok(id);
        }
        self.tracked(|t| t.open(name, flags))
    }
    fn close(&mut self, file: FileId) -> replica_sqlite::Result {
        if self.main == Some(file) {
            self.main = None;
        }
        if self.journal == Some(file) {
            self.journal = None;
            self.writing = false;
        }
        self.storage.close(file)
    }
    fn read(&mut self, file: FileId, offset: u64, dst: &mut [u8]) -> replica_sqlite::Result<usize> {
        self.storage.read(file, offset, dst)
    }
    fn write(&mut self, file: FileId, offset: u64, src: &[u8]) -> replica_sqlite::Result {
        // De genulde header op offset 0 sluit een transactie af; een echte
        // header begint met de magic van het journal, nooit met nul.
        self.change(file, offset == 0 && src.first() == Some(&0))?;
        self.tracked(|t| t.write(file, offset, src))
    }
    fn truncate(&mut self, file: FileId, size: u64) -> replica_sqlite::Result {
        self.change(file, size == 0)?;
        self.tracked(|t| t.truncate(file, size))
    }
    fn sync(&mut self, file: FileId, flags: i32) -> replica_sqlite::Result {
        self.tracked(|t| t.sync(file, flags))
    }
    fn size(&mut self, file: FileId) -> replica_sqlite::Result<u64> {
        self.storage.size(file)
    }
    fn remove(&mut self, name: &CStr, dir: bool) -> replica_sqlite::Result {
        if name == self.journal_name.cstr().map_err(sqlite_error)? {
            self.writing = false;
        }
        self.tracked(|t| t.remove(name, dir))
    }
    fn rename(&mut self, from: &CStr, to: &CStr) -> replica_sqlite::Result {
        self.tracked(|t| t.rename(from, to))
    }
    fn exists(&mut self, name: &CStr) -> replica_sqlite::Result<bool> {
        self.storage.exists(name)
    }
    fn random(&mut self, dst: &mut [u8]) -> replica_sqlite::Result {
        self.storage.random(dst)
    }
    fn unix_millis(&mut self) -> replica_sqlite::Result<i64> {
        self.storage.unix_millis()
    }
    fn monotonic_millis(&mut self) -> replica_sqlite::Result<u64> {
        self.storage.monotonic_millis()
    }
}
/// Leent de gedeelde staat voor één stap van de eigenaar, of [`Error::Busy`].
fn rest(state: &Rc<RefCell<State>>) -> Result<core::cell::RefMut<'_, State>> {
    state.try_borrow_mut().map_err(|_| Error::Busy)
}
impl Replica {
    /// Opent vóór SQLite, vergeleken met de store ([`prepare::reconcile`], de
    /// vijf regels), inclusief geverifieerde restore waar nodig. Roept de
    /// store aan: nooit in een verzoek. Het [`Right`] uit
    /// [`crate::writer::claim`] ([`crate::writer::Lease::right`]) is het
    /// bewijs van de lease.
    pub fn prepare<B: Storage, S: Store>(
        b: &mut B,
        store: &mut S,
        right: Right,
        config: Config,
        now: Time,
        verify: impl FnMut(&mut B, &Name) -> Result,
    ) -> Result<Self> {
        config.validate()?;
        right.check(b)?;
        let prepared = prepare::reconcile(b, store, Self::options(&config, now), verify)?;
        Ok(Self::opened(config, right, prepared))
    }
    /// Opent vóór SQLite zonder de store ([`prepare::open_local`]), voor een
    /// leven dat aansluit op het vorige van dit volume
    /// ([`crate::writer::take_over`]) of een bestand dat in dit leven al met
    /// de store vergeleken of eruit hersteld is. Maakt nooit een bestand.
    /// `None`: dit bestand is er lokaal niet compleet; het komt uit de store
    /// ([`Replica::prepare`]) of bestaat nog nergens ([`Replica::create`]).
    pub fn open_local<B: Storage>(
        b: &mut B,
        right: Right,
        config: Config,
        now: Time,
    ) -> Result<Option<Self>> {
        config.validate()?;
        right.check(b)?;
        let prepared = prepare::open_local(b, Self::options(&config, now))?;
        Ok(prepared.map(|p| Self::opened(config, right, p)))
    }
    /// Begint een database die nog nergens bestaat ([`prepare::create`]):
    /// alleen als de host weet dat de store haar niet heeft.
    pub fn create<B: Storage>(b: &mut B, right: Right, config: Config, now: Time) -> Result<Self> {
        config.validate()?;
        right.check(b)?;
        let prepared = prepare::create(b, Self::options(&config, now))?;
        Ok(Self::opened(config, right, prepared))
    }
    /// De opties van [`crate::prepare`] bij deze configuratie, voor een host
    /// die het herstel zelf in stappen doet ([`prepare::Restoring`],
    /// [`prepare::install`]).
    pub fn options(config: &Config, now: Time) -> prepare::Options<'_> {
        prepare::Options {
            namespace: &config.namespace,
            destination: &config.destination,
            path: config.path,
            page_limit: config.pages,
            now,
            adopt_local: config.adopt_local,
        }
    }
    fn opened(config: Config, right: Right, prepared: prepare::Prepared) -> Self {
        let status = Status {
            reason: prepared.reason,
            attempted: None,
            synced: None,
            error: None,
        };
        // Een intentie van vóór de herstart: de pomp verstuurt haar opnieuw.
        let outstanding = prepared.intent.map(|intent| Publication {
            intent,
            right: right.clone(),
            capture: 0,
        });
        Self {
            config,
            right,
            state: Rc::new(RefCell::new(State {
                marker: prepared.marker,
                tracking: prepared.tracking,
            })),
            closed: Rc::new(Cell::new(false)),
            status,
            maintenance_at: None,
            failures: 0,
            held: None,
            repair: false,
            skipped: None,
            closing: false,
            sweep: Sweep::default(),
            known: None,
            pending: false,
            maintaining: false,
            outstanding,
            begun: 0,
            confirmed: 0,
            empty: None,
            capturing: None,
        }
    }
    /// Hoeveel captures in dit leven begonnen, gepubliceerd of onderweg. Een
    /// write van nu staat in de store zodra [`Replica::confirmed`] hier
    /// voorbij is.
    ///
    /// Een capture wordt in het ene rustmoment genomen en in een later
    /// bevestigd; een write die ertussen kwam, zit er niet in. Een host die
    /// zelf publicaties telde, bevestigde zo een write die nog niet in de
    /// store stond (een host-app, 21-11-2026). Daarom nummert de eigenaar
    /// zijn captures zelf.
    pub fn begun(&self) -> u64 {
        self.begun
    }
    /// Het nummer van de laatst gepubliceerde capture in dit leven
    /// ([`Synced::capture`]); 0: nog geen.
    pub fn confirmed(&self) -> u64 {
        self.confirmed
    }
    /// De getrackte VFS. Leent de eigenaar niet (zie het rustprotocol): de
    /// eigenaar kan synchroniseren terwijl de verbinding openstaat. Zonder
    /// geldig schrijfrecht begint er geen transactie (`SQLITE_READONLY`).
    pub fn vfs<'a, B: Storage>(&self, b: &'a mut B) -> Result<Vfs<'a, B>> {
        self.tracker()?.vfs(b)
    }
    /// De SQL-kant van deze eigenaar, voor een VFS op een andere stack.
    pub fn tracker(&self) -> Result<Tracker> {
        if self.closed.get() {
            return Err(Error::State);
        }
        Ok(Tracker {
            path: self.config.path,
            right: self.right.clone(),
            state: Rc::clone(&self.state),
            closed: Rc::clone(&self.closed),
        })
    }
    /// Het schrijfrecht van deze eigenaar, met het fencing-token.
    pub fn right(&self) -> &Right {
        &self.right
    }
    /// De marker voor status, archiefcatalogus en diagnose; [`Error::Busy`]
    /// als de VFS de gedeelde staat op dit moment leent (buiten het rustprotocol).
    pub fn try_marker(&self) -> Result<Ref<'_, Marker>> {
        let state = self.state.try_borrow().map_err(|_| Error::Busy)?;
        Ok(Ref::map(state, |s| &s.marker.value))
    }
    /// De laatste beurt, ook na sluiten.
    pub fn status(&self) -> Status {
        self.status
    }
    /// Zet de eigenaar permanent dicht: geen VFS begint nog een transactie
    /// (een die loopt, maakt af). De lease wordt niet vrijgegeven: de host
    /// trekt het recht in ([`Right::revoke`]) en de lease verloopt.
    pub fn close(&mut self) {
        self.closed.set(true);
        self.capturing = None;
    }
    /// Is deze eigenaar dicht?
    pub fn is_closed(&self) -> bool {
        self.closed.get()
    }
    fn due(&self, now: Time) -> bool {
        self.status
            .attempted
            .is_none_or(|last| now.seconds() - last.seconds() >= i64::from(self.config.interval))
    }
    /// Is een volgende [`Replica::capture`] aan de beurt: het interval sinds
    /// de laatste poging voorbij, en niets onderweg? Ook een mislukte poging
    /// krijgt een interval. Een snapshot die gelezen wordt, is elk rustmoment
    /// aan de beurt.
    pub fn is_due(&self, now: Time) -> bool {
        !self.pending && !self.maintaining && (self.capturing.is_some() || self.due(now))
    }
    /// Wordt er een snapshot gelezen die nog niet uit is? Dan gaf
    /// [`Replica::capture`] `None` en gaat de volgende call verder. Een host
    /// zonder SQL ernaast (een seeder) roept capture aan tot dit `false` is.
    pub fn is_reading(&self) -> bool {
        self.capturing.is_some()
    }
    /// Staat er een intentie te wachten op haar volgende poging (de vorige
    /// mislukte, of ze komt van vóór een herstart)?
    pub fn has_outstanding(&self) -> bool {
        self.outstanding.is_some()
    }
    /// Is er iets te publiceren: writes sinds de laatste bevestigde capture
    /// (de marker is niet clean), een intentie die nog niet landde, of een nog
    /// nooit voltooide generatie? Zonder I/O en zonder rust: een VFS die de
    /// staat op dit moment leent, telt als "ja".
    ///
    /// Een lege database (0 bytes, nog nooit geschreven) zonder snapshot heeft
    /// niets: de vorige capture vond hem leeg, en sindsdien kwam er geen write.
    pub fn has_changes(&self) -> bool {
        self.pending
            || self.outstanding.is_some()
            || self.state.try_borrow().map_or(true, |s| {
                let m = &s.marker.value;
                m.uncertain != 0
                    || ((!m.clean || !m.complete) && self.empty != Some(s.tracking.revision()))
            })
    }
    fn clock(&self, now: Time) -> Result {
        if self.closed.get()
            || now.seconds() < 1_577_836_800
            || self.status.attempted.is_some_and(|last| now < last)
        {
            return Err(Error::State);
        }
        Ok(())
    }
    /// Stap 1, in rust: het beeld van wat veranderde naar de spool en de
    /// intentie duurzaam. `None` als niets veranderde, als een snapshot nog
    /// niet uitgelezen is (het volgende rustmoment gaat verder, zie
    /// [`Replica::is_due`]) of als er een rollbackjournal met een kop naast de
    /// database ligt ([`crate::capture::has_journal`]: eerst opent SQLite
    /// haar). Lokaal; daarna mag SQL via de [`Vfs`] doorschrijven. Tot
    /// [`Replica::acknowledge`] is een tweede capture een fout.
    ///
    /// Staat er nog een intentie (de vorige poging mislukte, of ze komt van
    /// vóór een herstart), dan komt díe terug, ongewijzigd: er is nooit meer
    /// dan één manifest per sequence onderweg.
    ///
    /// Zonder geldig schrijfrecht: [`Error::LeaseLost`], niets veranderd.
    pub fn capture<B: Storage>(&mut self, b: &mut B, now: Time) -> Result<Option<Publication>> {
        self.clock(now)?;
        if self.pending {
            return Err(Error::State);
        }
        // Een onderhoudstaak loopt: de volgende beurt wacht tot die klaar is.
        if self.maintaining {
            return Ok(None);
        }
        self.right.check(b)?;
        let state = Rc::clone(&self.state);
        let mut st = rest(&state)?;
        self.status.attempted = Some(now);
        if let Some(publication) = self.outstanding.take() {
            self.pending = true;
            return Ok(Some(publication));
        }
        match self.intend(&mut st, b, now) {
            Ok(Some(publication)) => {
                self.pending = true;
                Ok(Some(publication))
            }
            // Een snapshot die wacht, is geen geslaagde beurt.
            Ok(None) if self.held.is_some() => Ok(None),
            Ok(None) => self.done(Ok(Synced::default()), now).map(|_| None),
            Err(e) => self.done(Err(e), now).map(|_| None),
        }
    }
    /// [`Replica::capture`] vóór een sluiting (een flush): een verse snapshot
    /// na een invalidatie wacht dan niet op [`SNAPSHOT_S`]. Wat nu niet
    /// gepubliceerd wordt, heeft een andere node straks niet.
    pub fn capture_closing<B: Storage>(
        &mut self,
        b: &mut B,
        now: Time,
    ) -> Result<Option<Publication>> {
        self.closing = true;
        let captured = self.capture(b, now);
        self.closing = false;
        captured
    }
    /// Stap 3, in rust: de uitkomst van [`Publication::send`].
    ///
    /// - Gelukt: de marker op de nieuwe sequence, de tracking bevestigd.
    /// - Mislukt op de store of de lease: de intentie blijft bij de eigenaar
    ///   en de volgende [`Replica::capture`] geeft haar terug, ongewijzigd.
    ///   De fout is die van deze beurt.
    /// - Een lokale fout (de spool weg of beschadigd; dat kan alleen vóór het
    ///   manifest de deur uit ging, zie [`Intent::abandon`]): de intentie
    ///   vervalt, de pagina's blijven dirty en de volgende capture maakt een
    ///   nieuw beeld.
    pub fn acknowledge<B: Storage>(
        &mut self,
        b: &mut B,
        publication: Publication,
        sent: Result,
        now: Time,
    ) -> Result<Synced> {
        let state = Rc::clone(&self.state);
        let mut st = rest(&state)?;
        self.pending = false;
        let capture = publication.capture;
        let result = match sent {
            Ok(()) => {
                let State { marker, tracking } = &mut *st;
                match publication.intent.land(b, marker, tracking) {
                    Ok(landed) => {
                        // Een snapshot begint een generatie: de eigenaar
                        // leest haar bij de eerste ronde. Een raw-commit komt
                        // bij wat hij al weet; past dat niet, dan vergeet
                        // hij alles en leest hij opnieuw.
                        let known = self.known.take().filter(|_| !landed.snapshot);
                        self.known = known.and_then(|mut known| {
                            let kept = known.published(&landed.prefix, landed.key, landed.manifest);
                            kept.is_ok().then_some(known)
                        });
                        self.confirmed = self.confirmed.max(capture);
                        Ok(Synced {
                            published: true,
                            capture,
                            ..Synced::default()
                        })
                    }
                    Err(e) => Err(self.archive_error(&mut st, b, e)),
                }
            }
            // De store of de lease: dezelfde intentie gaat later opnieuw.
            Err(e @ (Error::Object(_) | Error::LeaseLost)) => {
                self.outstanding = Some(publication);
                Err(e)
            }
            Err(e) => {
                publication.intent.abandon(b, &mut st.marker)?;
                if matches!(e, Error::ForeignWrite | Error::Gap | Error::State) {
                    self.invalidate(&mut st, b, false)?;
                }
                Err(e)
            }
        };
        self.done(result, now)
    }
    /// Wacht een verse snapshot op [`SNAPSHOT_S`]? Eén keer per wachttijd de
    /// seconden die het nog duurt, voor de logregel van de host.
    pub fn snapshot_held(&mut self) -> Option<i64> {
        let wait = self.held.filter(|wait| *wait > 0)?;
        self.held = Some(0);
        Some(wait)
    }
    /// Hoe lang na de vorige onderhoudsronde de volgende mag: een minuut,
    /// verdubbeld per mislukte ronde op rij, hoogstens een kwartier.
    pub fn maintenance_wait(&self) -> i64 {
        (MAINTENANCE_S << self.failures.min(4)).min(MAINTENANCE_MOST_S)
    }
    /// Onderhoudsrondes op rij die mislukten.
    pub fn maintenance_failures(&self) -> u32 {
        self.failures
    }
    /// Het onderhoud als losse taak: hoogstens eens per minuut (na een
    /// mislukte ronde later, zie [`Replica::maintenance_wait`]), nooit naast
    /// een andere taak, en alleen als er iets te doen is: een database in
    /// rust kost geen ronde. Legt de frontier op `now` duurzaam vast, zodat
    /// elk venster dat de taak samenvoegt binnen de frontier valt en nieuwe
    /// commits erbuiten. In rust.
    pub fn maintenance_begin<B: Storage>(
        &mut self,
        b: &mut B,
        now: Time,
    ) -> Result<Option<Maintenance>> {
        self.clock(now)?;
        let state = Rc::clone(&self.state);
        let mut st = rest(&state)?;
        if self.maintaining
            || self.pending
            || self.outstanding.is_some()
            || !st.marker.value.complete
            || st.marker.value.uncertain != 0
            || self
                .maintenance_at
                .is_some_and(|last| now.seconds() - last.seconds() < self.maintenance_wait())
        {
            return Ok(None);
        }
        self.maintenance_at = Some(now);
        // Wat de eigenaar weet, geldt voor één generatie.
        let generation = st.marker.value.generation.as_str();
        let known = self.known.take().filter(|k| k.generation() == generation);
        let mut known = match known {
            Some(known) => known,
            None => Known::new(generation)?,
        };
        // De opruiming van generaties is van de database: zij gaat mee met
        // de ronde en komt terug, wat de eigenaar verder ook vergeet.
        known.sweep = core::mem::take(&mut self.sweep);
        let wants = known.wants(&self.config.schedule, now);
        let allowed = wants.and_then(|wants| match wants {
            true => self.right.check(b).map(|()| true),
            false => Ok(false),
        });
        if allowed != Ok(true) {
            self.sweep = core::mem::take(&mut known.sweep);
            self.known = Some(known);
            return allowed.map(|_| None);
        }
        let sealed = Time::unix(now.seconds(), 0)?;
        if sealed > st.marker.value.sealed_at {
            st.marker.value.sealed_at = sealed;
            st.marker.save(b)?;
        }
        let mut levels = alloc::vec::Vec::new();
        crate::reserve(&mut levels, self.config.schedule.levels().len())?;
        levels.extend_from_slice(self.config.schedule.levels());
        self.maintaining = true;
        Ok(Some(Maintenance {
            right: self.right.clone(),
            namespace: string(&self.config.namespace)?,
            known,
            sequence: st.marker.value.sequence,
            sealed_at: st.marker.value.sealed_at,
            now,
            levels,
            budget: (self.config.pages, self.config.segment_bytes),
            retention: self.config.retention,
        }))
    }
    /// Rondt een [`Maintenance::run`] af en neemt van `job` terug wat de
    /// eigenaar van zijn generatie weet. Bewezen archiefschade plant een
    /// nieuwe snapshot; een transportfout is alleen de fout van deze beurt.
    /// Na een fout wacht de volgende ronde langer
    /// ([`Replica::maintenance_wait`]). In rust.
    pub fn maintenance_finish<B: Storage>(
        &mut self,
        b: &mut B,
        job: Maintenance,
        result: Result<Synced>,
    ) -> Result<Synced> {
        // Vóór de lening: ook als de SQL-kant niet in rust is, is de taak terug.
        self.maintaining = false;
        let mut known = job.known;
        self.sweep = core::mem::take(&mut known.sweep);
        self.known = Some(known);
        let state = Rc::clone(&self.state);
        let mut st = rest(&state)?;
        match result {
            Ok(synced) => {
                self.failures = 0;
                Ok(synced)
            }
            Err(e) => {
                self.failures = self.failures.saturating_add(1);
                let e = self.archive_error(&mut st, b, e);
                self.status.error = Some(e);
                Err(e)
            }
        }
    }
    fn done(&mut self, result: Result<Synced>, now: Time) -> Result<Synced> {
        self.status.error = result.as_ref().err().copied();
        if result.is_ok() {
            self.status.synced = Some(now);
        }
        result
    }
    /// De lokale tracking of de generatie in de store is niet meer te
    /// vertrouwen: een nieuwe snapshot vanaf de lokale database. De laatste
    /// bevestigde publicatie blijft in de marker staan ([`Marker::restart`]):
    /// zolang de tip van de store die nog is, blijft de lokale database bij
    /// een volgend openen de waarheid.
    fn invalidate<B: Storage>(&mut self, st: &mut State, b: &mut B, damaged: bool) -> Result {
        self.repair = damaged;
        let mut local = LocalMarker::new(self.config.path, st.marker.value.restart()?)?;
        // Eerst duurzaam besluiten; pas dan de onbetrouwbare trackingstaat loslaten.
        let tracking = Tracking::new(self.config.path, self.config.pages)?;
        if let Err(e) = local.save(b) {
            // De herstelbeslissing kan half op schijf staan; eerst opnieuw Prepare.
            self.closed.set(true);
            return Err(e);
        }
        st.marker = local;
        st.tracking = tracking;
        self.capturing = None;
        self.known = None;
        self.status.reason = if damaged {
            Reason::Repair
        } else {
            Reason::NewSnapshot
        };
        Ok(())
    }
    fn archive_error<B: Storage>(&mut self, st: &mut State, b: &mut B, error: Error) -> Error {
        if matches!(error, Error::Corrupt | Error::Gap | Error::Legacy)
            && let Err(e) = self.invalidate(st, b, true)
        {
            return e;
        }
        error
    }
    /// De generatie alleen op leeftijd vernieuwen, het beeld naar de spool
    /// lezen (de SQL-kant is in rust: wat nu gelezen wordt, is gecommit) en de
    /// intentie vastleggen. Een snapshot gaat over meer rustmomenten: `None`
    /// zolang hij niet uitgelezen is.
    fn intend<B: Storage>(
        &mut self,
        st: &mut State,
        b: &mut B,
        now: Time,
    ) -> Result<Option<Publication>> {
        if crate::capture::has_journal(b, self.config.path)? {
            return Ok(None);
        }
        let capture = match self.read(st, b, now) {
            Ok(Some(capture)) => capture,
            Ok(None) => return Ok(None),
            Err(e) => {
                self.capturing = None;
                if matches!(e, Error::ForeignWrite | Error::Gap | Error::State) {
                    self.invalidate(st, b, false)?;
                }
                return Err(e);
            }
        };
        let batch = Batch::new(
            capture,
            &st.marker.value.generation,
            st.marker.value.sequence,
        )?;
        let intent = batch.intend(
            b,
            &self.config.namespace,
            &mut st.marker,
            now,
            self.right.token(),
        )?;
        self.begun += 1;
        Ok(Some(Publication {
            intent,
            right: self.right.clone(),
            capture: self.begun,
        }))
    }
    /// Het beeld: begint een capture als er geen loopt, en leest. `None`:
    /// niets te publiceren, of een snapshot die het volgende rustmoment
    /// verdergaat.
    fn read<B: Storage>(
        &mut self,
        st: &mut State,
        b: &mut B,
        now: Time,
    ) -> Result<Option<Capture>> {
        let mut plan = match self.capturing.take() {
            Some(plan) => plan,
            None => match self.begin(st, b, now)? {
                Some(plan) => plan,
                None => return Ok(None),
            },
        };
        if !plan.is_snapshot() {
            return plan.run(b).map(Some);
        }
        let began = b.monotonic_millis()?;
        let mut first = true;
        loop {
            if !first && b.monotonic_millis()?.saturating_sub(began) >= STEP_MS {
                self.capturing = Some(plan);
                return Ok(None);
            }
            first = false;
            if !plan.step(b)? && plan.catch_up(b, &mut st.tracking)? {
                return plan.finish(b).map(Some);
            }
        }
    }
    /// Het begin van een capture: de marker (een nieuwe generatie als die aan
    /// de beurt is) en het plan. `None`: niets veranderde.
    fn begin<B: Storage>(&mut self, st: &mut State, b: &mut B, now: Time) -> Result<Option<Plan>> {
        // Een verse snapshot na een invalidatie, kort na het begin van de
        // generatie die zij vervangt: wachten. De vorige blijft het
        // herstelpunt, de writes staan lokaal.
        // Het begin van die generatie staat in de marker ([`Marker::restart`]);
        // een marker van vóór 4.0.3 heeft alleen de vorige complete.
        let wait = self.config.snapshot_wait;
        let m = &st.marker.value;
        let replaced = m
            .previous
            .first()
            .map_or(m.started_at, |p| p.started_at.max(m.started_at));
        let age = now.seconds().saturating_sub(replaced.seconds());
        let fresh = m.generation.is_empty() && replaced != Time::ZERO && !self.closing;
        if fresh && (0..wait).contains(&age) {
            // Bewezen schade in de store wacht één keer niet: tot de nieuwe
            // snapshot staat, is er geen heel herstelpunt. Een herhaling
            // binnen de wachttijd wacht wel.
            let since = self.skipped.map(|at| now.seconds() - at.seconds());
            let free = self.repair && since.is_none_or(|since| since >= wait);
            self.repair = false;
            if !free {
                // Nul: de host hoorde het al.
                self.held = Some(if self.held == Some(0) { 0 } else { wait - age });
                return Ok(None);
            }
            self.skipped = Some(now);
        }
        self.held = None;
        if st.marker.value.uncertain != 0 {
            // Een intentie die niet meer te versturen is (haar record of
            // spool ging verloren): de sequence komt vrij. Landde haar
            // manifest toch, dan wint ons volgende op dezelfde sequence: een
            // later `at`, en na een herstart een hoger token.
            st.marker.value.uncertain = 0;
            st.marker.value.uncertain_lease = 0;
            st.marker.value.clean = false;
            st.marker.save(b)?;
        }
        let renew = st.marker.value.generation.is_empty()
            || (st.marker.value.complete
                && maintenance::renewal_due(&st.marker.value, now, self.config.generation)?);
        if renew {
            if st.marker.value.complete {
                self.status.reason = Reason::NewSnapshot;
            }
            replication::renew(b, &mut st.marker, now)?;
        }
        let local = &st.marker.value;
        if local.generation.is_empty() || (!local.complete && local.sequence != 0) {
            return Err(Error::State);
        }
        let plan = Plan::new(
            b,
            self.config.path,
            &st.tracking,
            !local.complete,
            local.size,
            crate::segment::Segments {
                bytes: self.config.segment_bytes,
                compress: self.config.compress,
            },
        )?;
        match plan {
            Some(plan) => {
                // Wat vanaf nu geschreven wordt, telt als na dit beeld geschreven.
                st.tracking.captured();
                Ok(Some(plan))
            }
            None => {
                // Een snapshot van niets: de database is nog leeg.
                self.empty = (!local.complete).then(|| st.tracking.revision());
                Ok(None)
            }
        }
    }
}
