//! Meerdere databases onder één schrijverlease: een groep.
//!
//! Een app met meer dan één database per domein (bijvoorbeeld per klant
//! `main.db` en een bestand per jaar) repliceert elke database als een eigen
//! namespace, `<prefix>/<domain>/<file>`: snapshots en incrementen van zijn
//! pagina's, een `current`-generatie. Eén schrijverlease per domein
//! (`<prefix>/<domain>/lease`) geldt voor alle databases; zijn generatie is
//! het fencing-token in de store.
//!
//! Het is een back-up, met zorg dat niets dubbel geschreven wordt. Geen
//! realtime sync: wat het laatst geschreven is, kan bij een uitval verloren
//! gaan. De lokale database is de primaire kopie.
//!
//! - **De lease** is van de leasetaak van de host ([`crate::writer::Lease`]);
//!   de groep leest alleen het [`Right`]. Zonder geldig recht begint er
//!   niets: geen capture, geen PUT. Is het recht blijvend weg, dan geeft
//!   [`Group::rest`] [`Error::LeaseLost`] en sluit de host.
//! - **Publiceren** is één pad ([`crate::owner`]): in een rustmoment
//!   ([`Group::rest`]) neemt de eigenaar het beeld en legt de intentie vast,
//!   de pomp op de databaan ([`Offload`]) verstuurt, en in een later
//!   rustmoment bevestigt de eigenaar. Elke database op zijn eigen interval
//!   en met zijn eigen backoff: een database waarvan de pomp faalt, houdt de
//!   andere niet op. De eigenaar roept de store nooit aan.
//! - **Sluiten** ([`Group::flush`], [`Group::close`]): de flush geeft de pomp
//!   even de tijd en zegt eerlijk wat niet gepubliceerd is; de sluiting trekt
//!   het recht in, ook voor wat nog op de baan staat. De lease wordt niet
//!   vrijgegeven: hij verloopt.
//! - **Welke writes de store heeft** ([`Publications`]): de nummers die de
//!   eigenaar van elke database zijn captures geeft, gedeeld met wie wacht.
//!
//! Niet atomair over databases heen: elke database publiceert op zijn eigen
//! moment; een herstel kan databases van verschillende momenten combineren.
//!
//! De groep leent niets over een `.await`: hij leeft op de stack van zijn
//! eigenaar, de SQL-kant (de [`Vfs`] per database) en de pomp delen alleen
//! wat per stap kort geleend wordt (het rustprotocol van [`crate::owner`]).
//! De host meldt wat er gebeurt via [`Report`].
use crate::lanes::{DynStorage, DynStore, Job, LaneSide, Offload};
use crate::local::Name;
use crate::object::{Store, StoreError};
use crate::owner::{Config as ReplicaConfig, Maintenance, Publication, Replica, Synced, Vfs};
use crate::prepare::Reason;
use crate::publications::Publications;
use crate::time::Time;
use crate::writer::{Backend, Phase, Right};
use crate::{Error, Result, marker};
use alloc::{boxed::Box, format, rc::Rc, string::String, vec::Vec};
use core::cell::RefCell;
use replica_sqlite::Storage;
/// De objectstore van een groep met de hop-lease erover (S3, of een map op
/// een host).
pub trait Bucket: Store {
    /// Het leaseobject, dat de store leent.
    type Lease<'l>: Backend
    where
        Self: 'l;
    /// De lease op `key`.
    fn lease<'l>(
        &'l mut self,
        key: &'l str,
        ttl_ms: u64,
    ) -> core::result::Result<Self::Lease<'l>, StoreError>;
    /// Endpoint en bucket: met prefix en database de bestemmingshash.
    fn identity(&self) -> (String, String);
}
/// Hoe de databases van een groep repliceren.
#[derive(Clone, Debug)]
pub struct Config {
    /// De sleutelprefix in de bucket.
    pub prefix: String,
    /// Het domein onder de prefix (een tenant, een klant).
    pub domain: String,
    /// De schrijverlease (minstens [`crate::writer::MIN_TTL_MS`]).
    pub ttl_ms: u64,
    /// Het meeste aantal pagina's dat één database mag hebben (trackingbudget).
    pub pages: u32,
    /// Seconden tussen twee publicaties van één database.
    pub interval: u32,
    /// Gecomprimeerde segmenten (`SPINSEG2`).
    pub compress: bool,
}
impl Config {
    /// De lease-sleutel: `<prefix>/<domain>/lease`.
    pub fn lease_key(&self) -> String {
        format!("{}/{}/lease", self.prefix, self.domain)
    }
    /// De namespace van `file`: `<prefix>/<domain>/<file>`.
    pub fn namespace(&self, file: &str) -> String {
        format!("{}/{}/{file}", self.prefix, self.domain)
    }
    /// De bestemmingshash van `file` bij `endpoint` en `bucket`.
    pub fn destination(&self, endpoint: &str, bucket: &str, file: &str) -> Result<String> {
        let domain = format!("{}/{file}", self.domain);
        marker::destination(endpoint, bucket, &self.prefix, &domain)
    }
}
/// Wat een groep de host meldt (zijn log). Elke methode krijgt de database
/// en de stap (`capture`, `publish`, `prepare`, en van het onderhoud
/// `maintain`, `maintain-list`, `maintain-audit`, `maintain-merge`,
/// `maintain-prune` of `maintain-generations`: waar de ronde was; mislukte
/// daar een store-call, dan volgt `:call:sleutel:wat-de-store-zei`, zonder
/// spaties, zie `owner::Maintenance::stage`).
pub trait Report {
    /// De publicatie van `file` mislukte (de store antwoordde niet, of het
    /// schrijfrecht was er even niet) en gaat na `next_ms` opnieuw, met
    /// dezelfde sleutel en bytes; de `retry`-de fout op rij van deze database.
    /// Van het onderhoud: de ronde mislukte op de store en de volgende komt
    /// op zijn vroegst na `next_ms`.
    fn retry(&self, file: &str, step: &str, error: Error, retry: u32, next_ms: i64);
    /// Een andere fout van `step` (een beschadigd bestand, een limiet).
    fn failed(&self, file: &str, step: &str, error: Error);
    /// Een capture van `file` is gepubliceerd.
    fn published(&self, file: &str);
    /// Bij het openen won de store van de lokale kopie van `file`
    /// ([`Group::settle`]): zij vervalt zodra het herstel erin staat, met wat
    /// zij had en de store niet. Standaard niets.
    fn restored(&self, file: &str) {
        let _ = file;
    }
}
/// Wat een job van één database terugbrengt naar de eigenaar.
enum Landed {
    /// De pomp verstuurde (of niet): [`Replica::acknowledge`].
    Sent(Box<Publication>, Result),
    /// Een onderhoudsbeurt liep: [`Replica::maintenance_finish`].
    Maintained(Box<Maintenance>, Result<Synced>),
}
/// Het antwoordvak van een job: `None` zolang hij loopt.
type Slot<T> = Rc<RefCell<Option<T>>>;
/// Eén database van de groep.
struct Member<D> {
    name: String,
    replica: Replica,
    /// Het eigen handvat van de sync-kant op de map.
    sync: D,
    /// De job van deze database die de eigenaar nog niet terugnam (hoogstens één).
    flight: Option<Slot<Landed>>,
    /// Pogingen op rij die mislukten; 0 zolang de pomp slaagt.
    retries: u32,
    /// Geen nieuwe poging vóór dit moment (Unix-ms): de backoff van deze database.
    retry_at: i64,
}
/// Hoe lang een flush in totaal op de pomp wacht (ms). Een stop op HopOS
/// heeft 2,5 s: wat dan nog onderweg is, blijft als intentie en in de dirty
/// log staan voor de volgende eigenaar.
pub const SETTLE_MS: u64 = 1_500;
/// De langste backoff tussen twee pogingen van één database: het
/// publicatie-interval (een store die niet antwoordt, kost niet meer
/// pogingen dan een die het doet), en nooit meer dan een halve lease (binnen
/// één termijn komt er een herkansing).
fn backoff_ms(retries: u32, ttl_ms: u64, interval: u32) -> i64 {
    let half = i64::try_from(ttl_ms / 2).unwrap_or(i64::MAX);
    let most = half.min(i64::from(interval) * 1000).max(1000);
    let shift = retries.saturating_sub(1).min(16);
    (1000_i64 << shift).min(most)
}
/// `ms` (Unix-milliseconden) als de tijd van replica.
pub fn time_at(ms: i64) -> Result<Time> {
    Time::unix(
        ms.div_euclid(1000),
        u32::try_from(ms.rem_euclid(1000) * 1_000_000).unwrap_or(0),
    )
}
/// De databases van één domein onder één schrijverlease (zie de moduledocs).
pub struct Group<'h, D: Storage, S: Bucket> {
    config: Config,
    /// De store van de eigenaar: alleen bij het openen ([`Group::settle`]).
    store: Rc<RefCell<S>>,
    right: Right,
    millis: fn() -> i64,
    /// De monotone klok (ms): waar het schrijfrecht op gelezen wordt.
    mono: fn() -> u64,
    report: Box<dyn Report + 'h>,
    /// De databaan: waar de pomp en het onderhoud lopen.
    offload: &'h dyn Offload,
    files: RefCell<Vec<Member<D>>>,
    /// Wat de store per database bevestigde.
    publications: Rc<Publications>,
}
impl<'h, D: Storage, S: Bucket> Group<'h, D, S> {
    /// De groep van `config.domain` onder het recht `right` van de geclaimde
    /// lease ([`crate::writer::claim`], [`crate::writer::Lease::right`]).
    /// `store` is de store van de eigenaar (alleen bij het openen gebruikt),
    /// `millis` de wandklok (Unix-milliseconden), `mono` de monotone klok
    /// (ms, dezelfde als [`Storage::monotonic_millis`] van de opslag),
    /// `report` hoort wat er gebeurt, en op `offload` lopen de pomp en het
    /// onderhoud.
    pub fn new(
        config: Config,
        store: Rc<RefCell<S>>,
        right: Right,
        millis: fn() -> i64,
        mono: fn() -> u64,
        report: Box<dyn Report + 'h>,
        offload: &'h dyn Offload,
    ) -> Self {
        Group {
            config,
            store,
            right,
            millis,
            mono,
            report,
            offload,
            files: RefCell::new(Vec::new()),
            publications: Rc::new(Publications::new()),
        }
    }
    /// De publicaties in `publications` bijhouden (gedeeld met wie wacht)
    /// in plaats van in een eigen [`Publications`].
    #[must_use]
    pub fn with_publications(mut self, publications: Rc<Publications>) -> Self {
        self.publications = publications;
        self
    }
    /// Wat de store per database bevestigde.
    pub fn publications(&self) -> &Rc<Publications> {
        &self.publications
    }
    /// De configuratie.
    pub fn config(&self) -> &Config {
        &self.config
    }
    /// Het schrijfrecht van de groep.
    pub fn right(&self) -> &Right {
        &self.right
    }
    /// Waar de lease nu staat ([`Phase`]): `Unconfirmed` laat writes wachten,
    /// `Lost` sluit.
    pub fn phase(&self) -> Phase {
        self.right.phase((self.mono)())
    }
    fn now(&self) -> Result<Time> {
        time_at((self.millis)())
    }
    /// Is `file` al voorbereid?
    pub fn has(&self, file: &str) -> bool {
        self.files.borrow().iter().any(|f| f.name == file)
    }
    /// Heeft een database iets te publiceren ([`Replica::has_changes`])?
    pub fn has_changes(&self) -> bool {
        self.files.borrow().iter().any(|f| f.replica.has_changes())
    }
    /// De databases die iets hebben dat niet in de store staat: writes sinds
    /// de laatste bevestigde capture, of een publicatie die nog onderweg is.
    pub fn unpublished(&self) -> Vec<String> {
        self.files
            .borrow()
            .iter()
            .filter(|f| f.replica.has_changes())
            .map(|f| f.name.clone())
            .collect()
    }
    /// De getrackte VFS van `file` over `b` ([`Replica::vfs`]).
    pub fn vfs<'a, B: Storage>(&self, file: &str, b: &'a mut B) -> Result<Vfs<'a, B>> {
        let files = self.files.borrow();
        let member = files.iter().find(|f| f.name == file).ok_or(Error::State)?;
        member.replica.vfs(b)
    }
    fn failed(&self, file: &str, step: &str, e: Error) -> Error {
        self.report.failed(file, step, e);
        e
    }
    /// De pomp: verstuurt `publication` op de databaan.
    fn push_send(&self, publication: Publication) -> Slot<Landed> {
        // Een publicatie is groot (het manifest en het beeld): één keer op de heap.
        let publication = Box::new(publication);
        let slot: Slot<Landed> = Rc::new(RefCell::new(None));
        let back = slot.clone();
        let domain = self.config.domain.clone();
        self.offload.push(Job::of(move |side: &mut dyn LaneSide| {
            let mut out = Err(Error::State);
            let opened = side.files(&domain, &mut |b, s| {
                out = publication.send(&mut DynStorage(b), &mut DynStore(s));
            });
            if opened.is_err() {
                out = Err(Error::Object(StoreError::Transport));
            }
            *back.borrow_mut() = Some(Landed::Sent(publication, out));
        }));
        slot
    }
    /// Zet een onderhoudsbeurt op de databaan.
    fn push_maintenance(&self, round: Maintenance) -> Slot<Landed> {
        let mut round = Box::new(round);
        let slot: Slot<Landed> = Rc::new(RefCell::new(None));
        let back = slot.clone();
        let domain = self.config.domain.clone();
        let (key, ttl) = (self.config.lease_key(), self.config.ttl_ms);
        self.offload.push(Job::of(move |side: &mut dyn LaneSide| {
            let mut out = Err(Error::State);
            let opened = side.files(&domain, &mut |b, s| {
                // Vóór het weggooien bevestigt het onderhoud de lease in de store.
                out = round.run(
                    &mut DynStorage(b),
                    &mut DynStore(s),
                    |s: &mut DynStore<'_>| s.0.read_lease(&key, ttl),
                );
            });
            if opened.is_err() {
                out = Err(Error::Object(StoreError::Transport));
            }
            *back.borrow_mut() = Some(Landed::Maintained(round, out));
        }));
        slot
    }
    /// Opent `file` zonder de store: het lokale bestand is de waarheid
    /// ([`crate::prepare::open_local`]). Voor een leven dat aansluit op het
    /// vorige van dit volume ([`crate::writer::take_over`]), of een bestand
    /// dat in dit leven al vergeleken ([`Group::settle`]) of hersteld
    /// ([`crate::prepare::install`]) is. Mag in een verzoek. Al geopend: de
    /// reden van toen.
    ///
    /// Maakt nooit een bestand: [`Error::State`] voor een bestand dat er
    /// lokaal niet compleet is. Dat komt uit de store (het herstel in stappen
    /// van de host: [`crate::prepare::Restoring`], [`crate::prepare::install`]),
    /// of het bestaat nog nergens ([`Group::create`]).
    pub fn open_local(&self, file: &str, mut sync: D) -> Result<Reason> {
        if let Some(f) = self.files.borrow().iter().find(|f| f.name == file) {
            return Ok(f.replica.status().reason);
        }
        let config = self.replica_config(file)?;
        let now = self.now()?;
        let replica = Replica::open_local(&mut sync, self.right.clone(), config, now)
            .and_then(|r| r.ok_or(Error::State))
            .map_err(|e| self.failed(file, "open", e))?;
        let reason = replica.status().reason;
        self.add(file, replica, sync)?;
        Ok(reason)
    }
    /// Begint `file` als nieuwe, lege database ([`crate::prepare::create`]):
    /// alleen als de host weet dat de store dit bestand niet heeft. Mag in
    /// een verzoek. Al geopend: niets.
    pub fn create(&self, file: &str, mut sync: D) -> Result {
        if self.has(file) {
            return Ok(());
        }
        let config = self.replica_config(file)?;
        let now = self.now()?;
        let replica = Replica::create(&mut sync, self.right.clone(), config, now)
            .map_err(|e| self.failed(file, "create", e))?;
        self.add(file, replica, sync)
    }
    /// De vijf regels voor een lokaal bestand, zonder het herstel en zonder
    /// het te openen ([`crate::prepare::settle`]), voor een host die zelf in
    /// stappen herstelt. `true`: `file` gaat lokaal verder; de host opent het
    /// met [`Group::open_local`] wanneer SQLite het nodig heeft. `false`: de
    /// store wint en er is niets veranderd ([`Report::restored`] als er een
    /// lokale kopie vervalt); de host herstelt het bestand
    /// ([`crate::prepare::Restoring`], [`crate::prepare::install`]) en opent
    /// het daarna.
    ///
    /// Het bestand wordt hier niet geopend: een eigenaar in de groep neemt in
    /// het eerstvolgende rustmoment een beeld, ook van een bestand dat SQLite
    /// nog niet opende (een jaar buiten het venster, met misschien een heet
    /// journal ernaast; 12-12-2026, review van v4). Roept de store aan.
    pub fn settle(&self, file: &str, mut sync: D) -> Result<bool> {
        if self.has(file) {
            return Ok(true);
        }
        let config = self.replica_config(file)?;
        let options = Replica::options(&config, self.now()?);
        self.right
            .check(&mut sync)
            .map_err(|e| self.failed(file, "prepare", e))?;
        let settled = crate::prepare::settle(&mut sync, &mut *self.store.borrow_mut(), &options)
            .map_err(|e| self.failed(file, "prepare", e))?;
        match settled {
            crate::prepare::Settled::Local(_) => Ok(true),
            crate::prepare::Settled::Restore { replaces } => {
                if replaces {
                    self.report.restored(file);
                }
                Ok(false)
            }
        }
    }
    /// De opties van [`crate::prepare`] voor `file` in deze groep (namespace,
    /// bestemming, budget), voor een host die zelf in stappen herstelt.
    pub fn replica_config(&self, file: &str) -> Result<ReplicaConfig> {
        let (endpoint, bucket) = self.store.borrow().identity();
        let destination = self.config.destination(&endpoint, &bucket, file)?;
        let mut c = ReplicaConfig::new(
            &self.config.namespace(file),
            &destination,
            Name::new(file)?,
            self.config.pages,
        )?;
        c.interval = self.config.interval;
        c.compress = self.config.compress;
        Ok(c)
    }
    fn add(&self, file: &str, replica: Replica, sync: D) -> Result {
        crate::reserve(&mut self.files.borrow_mut(), 1)?;
        self.files.borrow_mut().push(Member {
            name: crate::string(file)?,
            replica,
            sync,
            flight: None,
            retries: 0,
            retry_at: i64::MIN,
        });
        self.record(file);
        Ok(())
    }
    /// De nummers van de eigenaar van `file` in [`Publications`].
    fn record(&self, file: &str) {
        if let Some(f) = self.files.borrow().iter().find(|f| f.name == file) {
            Self::mirror(&self.publications, f);
        }
    }
    fn mirror(publications: &Publications, f: &Member<D>) {
        publications.record(&f.name, f.replica.begun(), f.replica.confirmed());
    }
    /// Een rustmoment (tussen twee verzoeken), alleen lokaal werk: wat de
    /// pomp afmaakte bevestigen, en per database waarvan het interval voorbij
    /// is het beeld nemen en de pomp laten versturen; anders een
    /// onderhoudsbeurt als die aan de beurt is. Wacht nooit op de store.
    ///
    /// Zonder geldig schrijfrecht begint er niets nieuws. Alleen
    /// [`Error::LeaseLost`] (het recht is blijvend weg) betekent sluiten; al
    /// het andere is gemeld ([`Report`]) en hier `Ok`.
    pub fn rest(&self) -> Result {
        self.round(None)
    }
    /// Lokale capture en wachten op de pomp delen één monotone deadline
    /// van [`SETTLE_MS`]. Een begonnen stap mag afmaken. Zodra de tijd om
    /// is bevestigt de eigenaar alleen nog wat de pomp al heeft verstuurd.
    /// Geeft de namen terug van databases met ongepubliceerde wijzigingen.
    /// Die staan lokaal duurzaam voor het volgende leven van dit volume.
    pub fn flush(&self) -> Result<Vec<String>> {
        let until = (self.mono)().saturating_add(SETTLE_MS);
        let mut left = SETTLE_MS;
        loop {
            self.round(Some(until))?;
            let (flying, reading) = {
                let files = self.files.borrow();
                (
                    files.iter().any(|f| f.flight.is_some()),
                    files
                        .iter()
                        .any(|f| f.replica.is_reading() && !self.publications.is_held(&f.name)),
                )
            };
            // Lokaal werk: zolang het recht geldt, leest elke ronde verder.
            if reading && matches!(self.phase(), Phase::Valid(_)) && (self.mono)() < until {
                continue;
            }
            left = left.min(until.saturating_sub((self.mono)()));
            if !flying || left == 0 {
                break;
            }
            // In delen: wat landt, kan een volgende capture vragen (writes
            // die tijdens de vorige binnenkwamen).
            let part = left.min(SETTLE_MS / 3);
            left -= part;
            self.offload.settle(part);
        }
        Ok(self.unpublished())
    }
    /// Bij een flush geldt de deadline ook voor lokaal werk. Na afloop
    /// bevestigen we alleen nog wat de pomp al heeft afgemaakt.
    fn round(&self, until: Option<u64>) -> Result {
        let all = until.is_some();
        if self.right.is_lost() {
            return Err(Error::LeaseLost);
        }
        let at = (self.millis)();
        let now = self.now()?;
        let valid = self.phase() != Phase::Unconfirmed;
        let mut files = self.files.borrow_mut();
        for f in files.iter_mut() {
            if self.publications.is_held(&f.name) {
                // Een toets houdt hem tegen: niets ervan bereikt de store.
                continue;
            }
            match f.flight.as_ref().map(|s| s.borrow_mut().take()) {
                // Onderweg.
                Some(None) => continue,
                Some(Some(landed)) => {
                    f.flight = None;
                    self.landed(f, landed, now, at);
                }
                None => {}
            }
            if !valid || (at < f.retry_at && !all) || until.is_some_and(|end| (self.mono)() >= end)
            {
                continue;
            }
            let due = f.replica.has_outstanding() || all || f.replica.is_due(now);
            if due && f.replica.has_changes() {
                let captured = match all {
                    true => f.replica.capture_closing(&mut f.sync, now),
                    false => f.replica.capture(&mut f.sync, now),
                };
                // De capture bevat elke write van vóór nu (genomen in rust).
                Self::mirror(&self.publications, f);
                match captured {
                    Ok(Some(publication)) => f.flight = Some(self.push_send(publication)),
                    // Een verse snapshot die moet wachten: één regel.
                    Ok(None) => {
                        if let Some(wait) = f.replica.snapshot_held() {
                            let next = wait.saturating_mul(1000);
                            self.report
                                .retry(&f.name, "snapshot-held", Error::State, 0, next);
                        }
                    }
                    Err(e) => self.step_failed(f, "capture", e, at),
                }
            } else if !all {
                match f.replica.maintenance_begin(&mut f.sync, now) {
                    Ok(Some(round)) => f.flight = Some(self.push_maintenance(round)),
                    Ok(None) => {}
                    // Van het onderhoud alleen: de publicaties gaan door.
                    Err(e) => self.report.failed(&f.name, "maintain", e),
                }
            }
        }
        Ok(())
    }
    /// Wat een job terugbracht: bevestigen, of de fout van deze database.
    fn landed(&self, f: &mut Member<D>, landed: Landed, now: Time, at: i64) {
        let (publication, sent) = match landed {
            Landed::Sent(publication, sent) => (publication, sent),
            Landed::Maintained(round, ran) => return self.maintained(f, *round, ran),
        };
        let out = f.replica.acknowledge(&mut f.sync, *publication, sent, now);
        // Alleen het eigen nummer van de capture landt: een capture die
        // onderweg was toen een write kwam, bevestigt die write niet.
        Self::mirror(&self.publications, f);
        match out {
            Ok(s) => {
                f.retries = 0;
                f.retry_at = i64::MIN;
                if s.published {
                    self.report.published(&f.name);
                }
            }
            Err(e) => self.step_failed(f, "publish", e, at),
        }
    }
    /// Een onderhoudsronde is terug. Een fout is van het onderhoud alleen:
    /// de eigenaar wacht langer met de volgende ronde
    /// ([`Replica::maintenance_wait`]) en de publicaties gaan gewoon door.
    /// Gemeld met de stap waar de ronde was (`maintain-merge`, ...).
    fn maintained(&self, f: &mut Member<D>, round: Maintenance, ran: Result<Synced>) {
        let step = String::from(round.stage());
        let Err(e) = f.replica.maintenance_finish(&mut f.sync, round, ran) else {
            return;
        };
        let step = step.as_str();
        if matches!(e, Error::Object(_) | Error::LeaseLost) {
            let next = f.replica.maintenance_wait().saturating_mul(1000);
            self.report
                .retry(&f.name, step, e, f.replica.maintenance_failures(), next);
        } else {
            self.report.failed(&f.name, step, e);
        }
    }
    /// Een mislukte stap van één database: de store (of het recht even) is
    /// een herkansing na de backoff van díe database; al het andere wordt
    /// gemeld. Geen van beide raakt een andere database.
    fn step_failed(&self, f: &mut Member<D>, step: &str, e: Error, at: i64) {
        if !matches!(e, Error::Object(_) | Error::LeaseLost) {
            self.report.failed(&f.name, step, e);
            return;
        }
        f.retries = f.retries.saturating_add(1);
        let next = backoff_ms(f.retries, self.config.ttl_ms, self.config.interval);
        f.retry_at = at.saturating_add(next);
        self.report.retry(&f.name, step, e, f.retries, next);
    }
    /// Sluit elke eigenaar en trekt het schrijfrecht in: geen transactie
    /// begint nog, en een job die nog op de baan staat, publiceert niets meer.
    /// De lease blijft in de store staan en verloopt; de leasetaak houdt op
    /// met vernieuwen. Wat niet gepubliceerd is, blijft in de dirty logs: de
    /// volgende eigenaar op dezelfde mappen zet het voort.
    pub fn close(self) {
        self.right.revoke();
        for mut f in self.files.into_inner() {
            f.replica.close();
        }
    }
}
