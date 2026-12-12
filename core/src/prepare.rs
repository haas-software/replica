//! Openen vóór SQLite: vijf regels, nooit in een verzoek.
//!
//! De lokale database is de primaire kopie; de store is haar back-up. Bij het
//! openen is er één vraag: heeft iemand anders sinds ons vorige leven in de
//! store geschreven?
//!
//! **Aansluitend** (het lokale token is de lease die onze claim aantrof,
//! `writer::take_over`): niemand anders had de lease, dus elk compleet lokaal
//! bestand is de waarheid. [`open_local`] vraagt de store niets: de tracking
//! gaat verder, een intentie die onderweg was gaat opnieuw de deur uit
//! (dezelfde sleutel, dezelfde bytes), een onderbroken snapshot begint
//! opnieuw. [`open_local`] maakt nooit een bestand: wat er niet (compleet)
//! is, is van de store, of bestaat nog nergens ([`create`], als de host weet
//! dat de store het niet heeft).
//!
//! **Anders** vergelijkt [`reconcile`] het bestand met de store, in de
//! open-job of de jaar-job van de host ([`settle`] voor een host die het
//! herstel zelf in stappen doet):
//!
//! 1. Geen lokaal bestand of geen marker: herstellen als de store iets heeft,
//!    anders beginnen.
//! 2. De tip van de store is ons bevestigde manifest: doorgaan.
//! 3. De tip is ons manifest dat onderweg was: bevestigen.
//! 4. De store is leeg, beschadigd, of loopt in onze eigen generatie achter:
//!    een nieuwe snapshot vanaf de lokale database.
//! 5. Anders wint de store: herstellen. Wat lokaal nog niet gepubliceerd was,
//!    vervalt ([`Prepared::dropped`], één logregel bij de host): verlies van
//!    de laatste writes is aanvaard, een tweede geschiedenis in de store niet.
//!
//! Er is geen uitkomst waarbij een database dicht blijft tot iemand met de
//! hand kiest.
//!
//! # Eén herstel
//!
//! [`Restoring`] is het ene herstel, in stappen: [`Restoring::begin`], een
//! ronde GETs per [`Restoring::step`], [`Restoring::seal`], en dan
//! [`install`] (de controle, de kopie als die nodig is, de marker).
//! [`reconcile`] doet ze achter elkaar; een host met een job-rij doet de
//! stappen in een job en [`install`] op de eigenaar. Een compleet lokaal
//! bestand blijft staan tot de herstelde kopie compleet en gecontroleerd is
//! ([`crate::restore`]).
use crate::{
    Error, Result,
    local::{File, Name},
    manifest::{Layout, Manifest},
    marker::{self, LocalMarker, Marker},
    object::{self, Store, StoreError},
    replication::{self, Batch, Intent},
    restore, string,
    time::Time,
    tracking::Tracking,
};
use alloc::{boxed::Box, string::String};
use replica_sqlite::Storage;
/// Invoer van de exclusieve database-eigenaar, vóór er SQL-taken worden toegelaten.
pub struct Options<'a> {
    /// Namespace `prefix/domain`, zonder afsluitende slash.
    pub namespace: &'a str,
    /// Gepinde bestemmingshash van endpoint/bucket/prefix/domain.
    pub destination: &'a str,
    /// Canoniek lokaal databasepad.
    pub path: Name,
    /// Maximum aantal databasepagina's in deze eigenaar.
    pub page_limit: u32,
    /// Betrouwbare UTC-bootklok.
    pub now: Time,
    /// Expliciete migratie: lokale data zonder marker mag een bestaande replica overnemen.
    pub adopt_local: bool,
}
/// Eén marker en trackingstaat voor de SQL-eigenaar; geen verborgen achtergrondtaken.
pub struct Prepared {
    /// Duurzame lokale marker en zijn pad.
    pub marker: LocalMarker,
    /// De VFS-adapter gebruikt deze staat vóór elke databasewrite.
    pub tracking: Tracking,
    /// Waarom een nieuwe snapshot nodig is, of waarom de bestaande generatie doorgaat.
    pub reason: Reason,
    /// De intentie van een increment die onderweg was toen het vorige leven
    /// eindigde: de pomp verstuurt haar opnieuw. Alleen na [`open_local`].
    pub intent: Option<Intent>,
    /// Bij [`Reason::Restored`] over een lokale database heen: hoeveel lokale
    /// pagina's nog niet gepubliceerd waren en nu vervallen zijn (regel 5).
    pub dropped: Option<u64>,
}
/// Reden voor status/logging zonder verborgen netwerkdetails of vrije fouttekst.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Reason {
    /// Lege database/bucket of een expliciet toegestane lokale bootstrap.
    Bootstrap,
    /// Een geldige generatie gaat door met de genoteerde dirty pagina's.
    Continued,
    /// De huidige remote generatie is volledig teruggezet.
    Restored,
    /// Een onvolledige snapshot of onbetrouwbaar dirty log vraagt een nieuwe poging.
    NewSnapshot,
    /// De store is leeg, beschadigd of loopt achter: gerepareerd uit de lokale bron.
    Repair,
    /// Configuratie wijst naar een andere bestemming.
    DestinationChanged,
}
/// Wat de vijf regels van de moduledocs over één bestand zeggen.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Verdict {
    /// Regel 1, de store heeft niets: beginnen.
    Bootstrap,
    /// Regel 2: de lokale kopie gaat door.
    Continue,
    /// Regel 3: ons manifest dat onderweg was, staat er; bevestigen en doorgaan.
    Acknowledge,
    /// Regel 4 (of een onderbroken snapshot, een andere bestemming): een
    /// nieuwe snapshot vanaf de lokale database.
    Snapshot(Reason),
    /// Regel 1 of 5: herstellen uit de store.
    Restore {
        /// Lokale pagina's die nog niet gepubliceerd waren en vervallen.
        dropped: u64,
    },
}
/// De tip van de store: de generatie van `current` en haar laatste manifest.
struct Tip {
    generation: String,
    layout: Layout,
    sequence: u64,
    /// Databasegrootte en paginamaat volgens het laatste deel.
    size: u64,
    page_size: u32,
}
fn tip<S: Store>(store: &mut S, namespace: &str, generation: String) -> Result<Tip> {
    let prefix = replication::generation_prefix(namespace, &generation)?;
    let layout = object::layout(store, &prefix)?;
    let plan = layout.plan(None)?;
    let last = plan.last().ok_or(Error::Corrupt)?;
    let part = last.parts.last().ok_or(Error::Corrupt)?;
    let bytes = object::committed(store, &part.key, part.size as usize)?;
    let segment = part.read(&bytes)?;
    let (size, page_size) = (segment.database_size(), segment.page_size());
    let sequence = last.sequence;
    Ok(Tip {
        generation,
        sequence,
        layout,
        size,
        page_size,
    })
}
impl Tip {
    /// Het raw-manifest (of de snapshot) met `sequence` in de keten, als het er
    /// nog staat; bij twee met dezelfde sequence is dit het winnende.
    fn raw(&self, sequence: u64) -> Option<&Manifest> {
        let snapshot = self.layout.snapshot();
        if snapshot.sequence == sequence {
            return Some(snapshot);
        }
        self.layout
            .commits()
            .iter()
            .find(|m| m.level == 0 && m.sequence == sequence)
    }
    /// Is het manifest op `sequence` dat met token `lease` en tijd `at`? Een
    /// manifest dat het onderhoud al in een venster opnam, is niet meer te
    /// vergelijken en telt als hetzelfde; een token nul is van vóór de tokens.
    fn is(&self, sequence: u64, lease: u64, at: Time) -> bool {
        self.raw(sequence)
            .is_none_or(|m| (lease == 0 || m.lease == 0 || m.lease == lease) && m.at == at)
    }
}
/// Een nieuwe snapshotpoging vanaf de lokale database. `old`: de marker die
/// er stond; zijn laatste bevestigde publicatie blijft bewaard
/// ([`Marker::restart`]), zodat een volgend leven dat niet aansluit nog ziet
/// dat de tip van de store de onze is.
fn fresh<B: Storage>(
    b: &mut B,
    options: &Options<'_>,
    old: Option<&Marker>,
    reason: Reason,
) -> Result<Prepared> {
    let value = match old.filter(|m| m.destination == options.destination) {
        Some(old) => old.restart()?,
        None => Marker::new(options.destination, "", Time::ZERO)?,
    };
    let mut local = LocalMarker::new(options.path, value)?;
    replication::renew(b, &mut local, options.now)?;
    Batch::clear_pending(b, options.path)?;
    Ok(Prepared {
        marker: local,
        tracking: Tracking::new(options.path, options.page_limit)?,
        reason,
        intent: None,
        dropped: None,
    })
}
/// De marker van een database die volledig uit `tip` is teruggezet:
/// compleet, schoon, op de tip.
fn restored_marker(options: &Options<'_>, tip: &Tip, result: &restore::Restored) -> Result<Marker> {
    let mut value = Marker::new(
        options.destination,
        &tip.generation,
        marker::generation_time(&tip.generation)?,
    )?;
    value.sequence = result.sequence;
    value.at = result.at;
    value.size = result.size;
    value.page_size = result.page_size;
    value.bytes = result.bytes;
    value.sealed_at = tip.layout.frontier();
    value.lease = tip.raw(result.sequence).map_or(0, |m| m.lease);
    value.complete = true;
    value.clean = true;
    Ok(value)
}
/// De lokale staat van één bestand, zonder de store.
struct Found {
    exists: bool,
    /// Een herstel dat halverwege zijn kopie bleef: het bestand is half.
    interrupted: bool,
    marker: Option<LocalMarker>,
}
fn look<B: Storage>(b: &mut B, options: &Options<'_>) -> Result<Found> {
    if options.now.seconds() < 1_577_836_800
        || options.page_limit == 0
        || options.namespace.is_empty()
        || options.namespace.ends_with('/')
        || options.namespace.contains("..")
    {
        return Err(Error::State);
    }
    let exists = b.exists(options.path.cstr()?)?;
    let interrupted = b.exists(options.path.suffix(restore::INTENT)?.cstr()?)?;
    let marker = if exists && b.exists(options.path.suffix(".replica")?.cstr()?)? {
        match LocalMarker::load(b, options.path) {
            Ok(local) => Some(local),
            Err(Error::Corrupt | Error::Legacy | Error::Limit) => None,
            Err(e) => return Err(e),
        }
    } else {
        None
    };
    Ok(Found {
        exists,
        interrupted,
        marker,
    })
}
/// Hoeveel pagina's de lokale database heeft (0: leeg of geen SQLite-kop).
fn pages<B: Storage>(b: &mut B, path: Name) -> Result<u64> {
    if !b.exists(path.cstr()?)? {
        return Ok(0);
    }
    let mut file = File::open(b, &path, false)?;
    let size = file.size()?;
    let mut header = [0u8; 18];
    if size < header.len() as u64 {
        return Ok(0);
    }
    file.read(0, &mut header)?;
    file.close()?;
    if &header[..16] != b"SQLite format 3\0" {
        return Ok(0);
    }
    let raw = u64::from(u16::from_be_bytes([header[16], header[17]]));
    let page = if raw == 1 { 65536 } else { raw.max(512) };
    Ok(size.div_ceil(page))
}
/// De lokale kopie gaat door: de tracking uit het dirty log, de intentie die
/// onderweg was (alleen `resend`), geen store.
fn continued<B: Storage>(
    b: &mut B,
    options: &Options<'_>,
    mut local: LocalMarker,
    resend: bool,
) -> Result<Prepared> {
    let mut tracking = Tracking::new(options.path, options.page_limit)?;
    match tracking.recover(
        b,
        &local.value.generation,
        local.value.sequence,
        local.value.page_size,
    ) {
        Ok(()) => {}
        Err(Error::Corrupt | Error::Limit) if local.value.clean => {
            tracking = Tracking::new(options.path, options.page_limit)?;
            tracking.reset_confirmed(
                b,
                &local.value.generation,
                local.value.sequence,
                local.value.page_size,
            )?;
        }
        Err(Error::Corrupt | Error::Limit) => {
            // Zonder betrouwbaar log is niet te zeggen wat veranderde.
            return fresh(b, options, Some(&local.value), Reason::NewSnapshot);
        }
        Err(e) => return Err(e),
    }
    if !tracking.pending()?.is_empty() {
        local.value.clean = false;
    }
    let intent = if resend {
        Intent::load(b, options.path, &local)?
    } else {
        None
    };
    if intent.is_none() && local.value.uncertain != 0 {
        // Niets om opnieuw te versturen: de sequence komt vrij. Landde het
        // manifest toch, dan wint het volgende op dezelfde sequence (dit
        // leven heeft een hoger token).
        local.value.uncertain = 0;
        local.value.uncertain_lease = 0;
        local.value.clean = false;
        Batch::clear_pending(b, options.path)?;
    }
    local.save(b)?;
    learn_counter(b, options.path, &mut tracking)?;
    Ok(Prepared {
        marker: local,
        tracking,
        reason: Reason::Continued,
        intent,
        dropped: None,
    })
}
/// Opent `options.path` zonder de store, voor een leven dat aansluit op het
/// vorige van dit volume (zie de moduledocs) of een bestand dat in dit leven
/// al met de store vergeleken of eruit hersteld is: het lokale bestand is de
/// waarheid.
///
/// Maakt nooit een bestand. `None`: dit bestand is er lokaal niet compleet
/// (het bestaat niet, of een herstel bleef halverwege); het komt uit de
/// store ([`reconcile`], buiten een verzoek), of het bestaat nog nergens
/// ([`create`]). Een bestand dat er niet was, begon hier vroeger leeg: na een
/// eerste herstel dat mislukte opende een tenant zo leeg, en zijn eerste
/// publicatie verving het herstelpunt (12-12-2026, review van v4).
pub fn open_local<B: Storage>(b: &mut B, options: Options<'_>) -> Result<Option<Prepared>> {
    let found = look(b, &options)?;
    if found.interrupted || !found.exists {
        return Ok(None);
    }
    drop_scratch(b, options.path)?;
    let Some(local) = found.marker else {
        // Een database zonder marker (een geadopteerd bestand, een marker
        // die niet te lezen is): zij is wat er is.
        return fresh(b, &options, None, Reason::NewSnapshot).map(Some);
    };
    if local.value.destination != options.destination {
        return fresh(b, &options, None, Reason::DestinationChanged).map(Some);
    }
    if !local.value.complete {
        // Een onderbroken snapshot begint opnieuw vanaf de lokale database.
        return fresh(b, &options, Some(&local.value), Reason::NewSnapshot).map(Some);
    }
    continued(b, &options, local, true).map(Some)
}
/// Het lokale bestand gaat verder: wat een eerder herstel naar scratch
/// achterliet (een leven dat stopte vóór [`install`]) hoort er niet meer bij.
fn drop_scratch<B: Storage>(b: &mut B, path: Name) -> Result {
    let scratch = path.suffix(restore::SCRATCH)?;
    for name in [scratch.suffix(".replica")?, scratch] {
        if b.exists(name.cstr()?)? {
            b.remove(name.cstr()?, true)?;
        }
    }
    Ok(())
}
/// Begint `options.path` als een nieuwe, lege database. Alleen als de host
/// weet dat de store dit bestand niet heeft (hij vroeg het, of het stond niet
/// in zijn listing van dit leven) en het er lokaal niet is: [`Error::State`]
/// als er lokaal al iets staat.
pub fn create<B: Storage>(b: &mut B, options: Options<'_>) -> Result<Prepared> {
    let found = look(b, &options)?;
    if found.exists || found.interrupted {
        return Err(Error::State);
    }
    fresh(b, &options, None, Reason::Bootstrap)
}
/// Leest `current`: de generatie waar de store naar wijst, `None` zonder.
fn current<S: Store>(store: &mut S, namespace: &str) -> Result<Option<String>> {
    match store.get(&object::key(namespace, "/current")?, 255) {
        Ok(bytes) => {
            if bytes.len() > 255 {
                return Err(Error::Limit);
            }
            let id = core::str::from_utf8(&bytes)
                .map_err(|_| Error::Corrupt)?
                .trim();
            marker::generation_time(id)?;
            Ok(Some(string(id)?))
        }
        Err(StoreError::Missing) => Ok(None),
        Err(e) => Err(e.into()),
    }
}
/// De vijf regels voor één bestand, met wat ervoor gelezen is.
fn judge<B: Storage, S: Store>(
    b: &mut B,
    store: &mut S,
    options: &Options<'_>,
) -> Result<(Verdict, Found, Option<Tip>)> {
    let found = look(b, options)?;
    let current = current(store, options.namespace)?;
    let local = match &found.marker {
        Some(local) if !found.interrupted => local,
        // Regel 1.
        _ => {
            let adopt = found.exists && !found.interrupted && options.adopt_local;
            return match current {
                Some(generation) if !adopt => {
                    let tip = tip(store, options.namespace, generation)?;
                    Ok((Verdict::Restore { dropped: 0 }, found, Some(tip)))
                }
                // Een half teruggezet bestand waarvan de bron weg is.
                _ if found.interrupted => Err(Error::Corrupt),
                _ if found.exists => Ok((Verdict::Snapshot(Reason::Bootstrap), found, None)),
                _ => Ok((Verdict::Bootstrap, found, None)),
            };
        }
    };
    if local.value.destination != options.destination {
        return Ok((Verdict::Snapshot(Reason::DestinationChanged), found, None));
    }
    // Regel 4: leeg of beschadigd.
    let Some(generation) = current else {
        return Ok((Verdict::Snapshot(Reason::Repair), found, None));
    };
    let tip = match tip(store, options.namespace, generation) {
        Ok(tip) => tip,
        Err(Error::Corrupt | Error::Gap | Error::Legacy) => {
            return Ok((Verdict::Snapshot(Reason::Repair), found, None));
        }
        Err(e) => return Err(e),
    };
    let m = &local.value;
    // Waar onze laatste bevestigde publicatie staat: deze generatie, of de
    // vorige als een nieuwe snapshot onderweg was.
    let base = if m.complete {
        Some(m)
    } else {
        m.previous.first()
    };
    let verdict = match base {
        Some(base) if base.generation == tip.generation => {
            if tip.sequence == base.sequence && tip.is(base.sequence, base.lease, base.at) {
                // Regel 2; een onderbroken snapshot begint opnieuw.
                if m.complete {
                    Verdict::Continue
                } else {
                    Verdict::Snapshot(Reason::NewSnapshot)
                }
            } else if tip.sequence < base.sequence {
                // Regel 4: de store loopt achter in onze eigen generatie.
                Verdict::Snapshot(Reason::Repair)
            } else if m.complete
                && m.uncertain == tip.sequence
                && base.sequence.checked_add(1) == Some(tip.sequence)
                && tip
                    .raw(tip.sequence)
                    .is_some_and(|t| t.lease == m.uncertain_lease)
            {
                // Regel 3.
                Verdict::Acknowledge
            } else {
                Verdict::Restore { dropped: 0 }
            }
        }
        // Onze eigen snapshot werd `current` vlak vóór het vorige leven eindigde.
        _ if !m.complete
            && m.generation == tip.generation
            && m.uncertain == 1
            && tip.sequence == 1
            && tip.layout.snapshot().lease == m.uncertain_lease =>
        {
            Verdict::Acknowledge
        }
        _ => Verdict::Restore { dropped: 0 },
    };
    Ok((verdict, found, Some(tip)))
}
/// Hoeveel lokale pagina's bij een herstel vervallen: wat het dirty log van
/// een complete marker noemt, anders (geen bevestigde publicatie, of een log
/// dat niet te lezen is) de hele lokale database.
fn unpublished<B: Storage>(b: &mut B, options: &Options<'_>, found: &Found) -> Result<u64> {
    let Some(local) = found.marker.as_ref().filter(|_| !found.interrupted) else {
        return Ok(0);
    };
    let m = &local.value;
    if m.complete {
        let mut tracking = Tracking::new(options.path, options.page_limit)?;
        let read = dirty_pages(b, &mut tracking, m);
        if let Ok(n) = read {
            return Ok(n);
        }
    }
    pages(b, options.path)
}
/// De pagina's in het dirty log bij marker `m`, zonder het log te herschrijven.
fn dirty_pages<B: Storage>(b: &mut B, tracking: &mut Tracking, m: &Marker) -> Result<u64> {
    tracking.peek(b, &m.generation, m.sequence)
}
/// Wat [`settle`] met een bestand deed.
pub enum Settled {
    /// Het bestand gaat lokaal verder (regels 1 zonder store, 2, 3 en 4).
    Local(Box<Prepared>),
    /// De store wint (regels 1 en 5) en er is niets veranderd: de host
    /// herstelt zelf ([`Restoring`] in stappen, in een job, dan [`install`])
    /// en opent daarna met [`open_local`].
    Restore {
        /// Er staat een lokale kopie die dan vervalt: zoveel pagina's ervan
        /// waren nog niet gepubliceerd. `None`: er was lokaal niets.
        dropped: Option<u64>,
    },
}
/// De vijf regels zonder het herstel: alles wat klein is, gebeurt hier; een
/// herstel laat dit aan de host. Roept de store aan: nooit in een verzoek.
pub fn settle<B: Storage, S: Store>(
    b: &mut B,
    store: &mut S,
    options: &Options<'_>,
) -> Result<Settled> {
    settle_or(b, store, options).map(|(settled, _)| settled)
}
fn settle_or<B: Storage, S: Store>(
    b: &mut B,
    store: &mut S,
    options: &Options<'_>,
) -> Result<(Settled, Option<Tip>)> {
    let (verdict, found, tip) = judge(b, store, options)?;
    let prepared = match verdict {
        Verdict::Bootstrap => fresh(b, options, None, Reason::Bootstrap)?,
        Verdict::Snapshot(reason) => {
            fresh(b, options, found.marker.as_ref().map(|m| &m.value), reason)?
        }
        Verdict::Continue => {
            let local = found.marker.ok_or(Error::State)?;
            // Een intentie van een vorig leven gaat hier niet opnieuw uit: een
            // ander had de lease ertussen, en het volgende manifest op die
            // sequence moet het token van dít leven dragen om te winnen.
            continued(b, options, local, false)?
        }
        Verdict::Acknowledge => {
            let (mut local, tip) = (found.marker.ok_or(Error::State)?, tip.ok_or(Error::State)?);
            acknowledge(b, &mut local, &tip)?;
            continued(b, options, local, false)?
        }
        Verdict::Restore { .. } => {
            let dropped = unpublished(b, options, &found)?;
            let dropped = (found.exists && !found.interrupted).then_some(dropped);
            let tip = tip.ok_or(Error::State)?;
            return Ok((Settled::Restore { dropped }, Some(tip)));
        }
    };
    drop_scratch(b, options.path)?;
    Ok((Settled::Local(Box::new(prepared)), None))
}
/// Het herstel van één bestand uit de `current`-generatie van de store, in
/// stappen (zie de moduledocs en [`crate::restore`]). Tussen twee stappen
/// staat alles hier; een herstel dat halverwege stopt, begint opnieuw.
pub struct Restoring {
    tip: Tip,
    restore: restore::Restore,
}
impl Restoring {
    /// Begint het herstel van `options.path`. `None`: de store heeft dit
    /// bestand niet, en er is niets veranderd. Staat er lokaal een compleet
    /// bestand, dan blijft het staan tot [`install`]; anders gaan de pagina's
    /// rechtstreeks in het bestand, onder de herstelintentie. Roept de store
    /// aan.
    pub fn begin<B: Storage, S: Store>(
        b: &mut B,
        store: &mut S,
        options: &Options<'_>,
    ) -> Result<Option<Self>> {
        look(b, options)?;
        let Some(generation) = current(store, options.namespace)? else {
            return Ok(None);
        };
        let tip = tip(store, options.namespace, generation)?;
        Self::from(b, options, tip).map(Some)
    }
    fn from<B: Storage>(b: &mut B, options: &Options<'_>, tip: Tip) -> Result<Self> {
        // Het zegel van een eerder herstel naar scratch hoort bij díe bytes.
        let sealed = options.path.suffix(restore::SCRATCH)?.suffix(".replica")?;
        if b.exists(sealed.cstr()?)? {
            b.remove(sealed.cstr()?, true)?;
        }
        let direct = !restore::is_complete(b, options.path)?;
        let restore = restore::Restore::begin(
            b,
            &tip.layout,
            None,
            options.path,
            options.page_limit,
            direct,
        )?;
        Ok(Self { tip, restore })
    }
    /// Hoe ver het herstel is.
    pub fn progress(&self) -> restore::Progress {
        self.restore.progress()
    }
    /// Eén ronde van hoogstens `streams` gelijktijdige GETs en hun pagina's
    /// ([`restore::Restore::step`]). `false`: elk deel is er; dan volgt
    /// [`Restoring::seal`].
    pub fn step<B: Storage, S: Store>(
        &mut self,
        b: &mut B,
        store: &mut S,
        streams: usize,
    ) -> Result<bool> {
        self.restore.step(b, store, &self.tip.layout, streams)
    }
    /// Elk deel is er: elke pagina aanwezig, het bestand duurzaam, en de
    /// marker van een voltooid herstel ernaast (bij een herstel naar scratch:
    /// naast het scratchbestand). Het bestand telt nog niet als lokaal: dat
    /// doet [`install`], op de eigenaar.
    pub fn seal<B: Storage>(self, b: &mut B, options: &Options<'_>) -> Result {
        let staged = self.restore.finish(b)?;
        let value = restored_marker(options, &self.tip, &staged.result())?;
        if restore::is_complete(b, options.path)? {
            // Naar scratch: de bestemming blijft tot `install` onaangeroerd.
            return LocalMarker::new(options.path.suffix(restore::SCRATCH)?, value)?.save(b);
        }
        settle_marker(b, options, value)
    }
}
/// De marker en de tracking van een net herstelde database op haar plaats.
/// Eerst het oude log weg: een crash hierna vindt een database zonder marker
/// (onder de intentie), nooit een oude marker op nieuwe pagina's.
fn settle_marker<B: Storage>(b: &mut B, options: &Options<'_>, value: Marker) -> Result {
    let mut tracking = Tracking::new(options.path, options.page_limit)?;
    tracking.reset_confirmed(b, &value.generation, value.sequence, value.page_size)?;
    Batch::clear_pending(b, options.path)?;
    LocalMarker::new(options.path, value)?.save(b)
}
fn result_of(m: &Marker) -> restore::Restored {
    restore::Restored {
        sequence: m.sequence,
        at: m.at,
        size: m.size,
        page_size: m.page_size,
        bytes: m.bytes,
    }
}
/// Het slot van een herstel, op de eigenaar: wat [`Restoring::seal`]
/// achterliet controleren (`verify` krijgt de complete herstelde database:
/// het scratchbestand, of de bestemming onder haar intentie), een
/// scratchkopie over de bestemming zetten, en de intentie weg. Daarna is het
/// bestand lokaal en compleet, en opent [`open_local`] het.
///
/// `false`: er ligt geen afgerond herstel; er is niets veranderd. Na een
/// crash halverwege doet dezelfde call het opnieuw. Mislukt de controle, dan
/// blijft een compleet lokaal bestand zoals het was.
pub fn install<B: Storage>(
    b: &mut B,
    options: &Options<'_>,
    verify: impl FnOnce(&mut B, &Name) -> Result,
) -> Result<bool> {
    let scratch = options.path.suffix(restore::SCRATCH)?;
    let sealed = scratch.suffix(".replica")?;
    if b.exists(sealed.cstr()?)? {
        let value = LocalMarker::load(b, scratch)?.value;
        let staged = restore::Staged::found(options.path, true, result_of(&value))?;
        let installed = staged.verify(b, verify)?.install(b)?;
        settle_marker(b, options, value)?;
        b.remove(sealed.cstr()?, true)?;
        installed.commit(b)?;
        return Ok(true);
    }
    if !b.exists(options.path.suffix(restore::INTENT)?.cstr()?)?
        || !b.exists(options.path.suffix(".replica")?.cstr()?)?
    {
        return Ok(false);
    }
    // Rechtstreeks hersteld: de marker onder de intentie is het zegel.
    let value = LocalMarker::load(b, options.path)?.value;
    if !value.complete || !value.clean {
        return Ok(false);
    }
    let staged = restore::Staged::found(options.path, false, result_of(&value))?;
    staged.verify(b, verify)?.install(b)?.commit(b)?;
    Ok(true)
}
/// Vergelijkt `options.path` met de store en doet wat de vijf regels zeggen
/// (zie de moduledocs), ook het herstel ([`Restoring`] en [`install`] achter
/// elkaar). I/O-fouten zijn retries, geen reden om met een lege database te
/// beginnen. De verificatiecallback krijgt de complete herstelde database
/// vóór een compleet lokaal bestand verandert. Roept de store aan: in de
/// open-job of jaar-job van de host, nooit in een verzoek.
pub fn reconcile<B: Storage, S: Store>(
    b: &mut B,
    store: &mut S,
    options: Options<'_>,
    mut verify: impl FnMut(&mut B, &Name) -> Result,
) -> Result<Prepared> {
    match settle_or(b, store, &options)? {
        (Settled::Local(prepared), _) => Ok(*prepared),
        (Settled::Restore { dropped }, tip) => {
            let mut restoring = Restoring::from(b, &options, tip.ok_or(Error::State)?)?;
            let fetched = (|| -> Result {
                while restoring.step(b, store, usize::MAX)? {}
                Ok(())
            })();
            // De extra verbindingen van de rondes vallen nu, ook na een fout.
            store.rest();
            fetched?;
            restoring.seal(b, &options)?;
            if !install(b, &options, &mut verify)? {
                return Err(Error::State);
            }
            let local = LocalMarker::load(b, options.path)?;
            let mut prepared = continued(b, &options, local, false)?;
            prepared.reason = Reason::Restored;
            prepared.dropped = dropped;
            Ok(prepared)
        }
    }
}
/// Regel 3: ons manifest dat onderweg was, is de tip. De marker neemt het
/// over; de dirty set blijft staan (een veilige superset: het beeld van toen
/// is er niet meer).
fn acknowledge<B: Storage>(b: &mut B, local: &mut LocalMarker, tip: &Tip) -> Result {
    let manifest = tip.raw(tip.sequence).ok_or(Error::State)?;
    let added = manifest.parts.iter().try_fold(0_u64, |n, p| {
        n.checked_add(p.size)
            .filter(|n| *n <= i64::MAX as u64)
            .ok_or(Error::Limit)
    })?;
    let m = &mut local.value;
    m.bytes = if m.complete {
        m.bytes.checked_add(added).ok_or(Error::Limit)?
    } else {
        added
    };
    m.sequence = tip.sequence;
    m.at = manifest.at;
    m.size = tip.size;
    m.page_size = tip.page_size;
    m.lease = manifest.lease;
    m.complete = true;
    m.previous.clear();
    m.repair_from.clear();
    m.uncertain = 0;
    m.uncertain_lease = 0;
    m.clean = false;
    local.save(b)?;
    Batch::clear_pending(b, local.database())
}
/// Een spiegel (een lezer zonder lease): zet `options.path` volledig terug
/// uit de `current`-generatie van de store, elke keer dat hij opent. Geen
/// marker, geen tracking, geen incrementeel volgen: een spiegel die later
/// schrijver wordt, vergelijkt zijn bestand gewoon met de store (regel 1).
/// `false`: de store heeft dit bestand niet, en er is niets veranderd.
pub fn mirror<B: Storage, S: Store>(
    b: &mut B,
    store: &mut S,
    options: Options<'_>,
    mut verify: impl FnMut(&mut B, &Name) -> Result,
) -> Result<bool> {
    let Some(generation) = current(store, options.namespace)? else {
        return Ok(false);
    };
    let tip = tip(store, options.namespace, generation)?;
    let staged = restore::stage(
        b,
        store,
        &tip.layout,
        None,
        options.path,
        options.page_limit,
    )?;
    staged.verify(b, &mut verify)?.publish(b, &tip.generation)?;
    Ok(true)
}
fn learn_counter<B: Storage>(b: &mut B, path: Name, tracking: &mut Tracking) -> Result {
    let mut header = [0u8; 28];
    let mut file = File::open(b, &path, false)?;
    file.read(0, &mut header)?;
    file.close()?;
    if &header[..16] != b"SQLite format 3\0" {
        return Err(Error::Corrupt);
    }
    tracking.source_counter = Some(u32::from_be_bytes([
        header[24], header[25], header[26], header[27],
    ]));
    Ok(())
}
