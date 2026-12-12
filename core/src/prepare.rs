//! Openen vóór SQLite: vijf regels, nooit in een verzoek.
//!
//! De lokale database is de primaire kopie; de store is haar back-up. Bij het
//! openen is er één vraag: heeft iemand anders sinds ons vorige leven in de
//! store geschreven?
//!
//! **Aansluitend** (het lokale token is de generatie die onze claim in de
//! lease aantrof, `writer::take_over`): niemand anders had de lease, dus elk
//! lokaal bestand is de waarheid. [`open_local`] vraagt de store niets: de
//! tracking gaat verder, een intentie die onderweg was gaat opnieuw de deur
//! uit (dezelfde sleutel, dezelfde bytes), een onderbroken snapshot begint
//! opnieuw.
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
fn fresh<B: Storage>(
    b: &mut B,
    options: &Options<'_>,
    repair: &str,
    reason: Reason,
) -> Result<Prepared> {
    let mut value = Marker::new(options.destination, "", Time::ZERO)?;
    value.repair_from = string(repair)?;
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
/// De marker en de tracking van een database die net volledig uit `tip` is
/// teruggezet (door [`reconcile`], of door een host die zelf in stappen
/// herstelt): compleet, schoon, op de tip.
fn restored_marker<B: Storage>(
    b: &mut B,
    options: &Options<'_>,
    tip: &Tip,
    result: &restore::Restored,
) -> Result<Prepared> {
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
    let mut local = LocalMarker::new(options.path, value)?;
    // Eerst het oude log weg: een crash hierna vindt een database zonder
    // marker en herstelt opnieuw, nooit een oude marker op nieuwe pagina's.
    let mut tracking = Tracking::new(options.path, options.page_limit)?;
    tracking.reset_confirmed(b, &tip.generation, result.sequence, result.page_size)?;
    Batch::clear_pending(b, options.path)?;
    local.save(b)?;
    Ok(Prepared {
        marker: local,
        tracking,
        reason: Reason::Restored,
        intent: None,
        dropped: None,
    })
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
    let interrupted = b.exists(options.path.suffix(".replica-restoring")?.cstr()?)?;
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
            return fresh(b, options, &local.value.generation, Reason::NewSnapshot);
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
/// vorige van dit volume (zie de moduledocs): het lokale bestand is de
/// waarheid. Een bestand dat er niet is, begint leeg (de host weet welke
/// bestanden de store heeft en opent zo alleen wat nieuw is).
///
/// `None`: dit bestand kan niet zonder de store (een herstel bleef halverwege
/// zijn kopie); de host geeft het aan [`reconcile`], buiten een verzoek.
pub fn open_local<B: Storage>(b: &mut B, options: Options<'_>) -> Result<Option<Prepared>> {
    let found = look(b, &options)?;
    if found.interrupted {
        return Ok(None);
    }
    if !found.exists {
        return fresh(b, &options, "", Reason::Bootstrap).map(Some);
    }
    let Some(local) = found.marker else {
        // Een database zonder marker (een herstel dat vlak vóór zijn marker
        // stopte, of een geadopteerd bestand): zij is wat er is.
        return fresh(b, &options, "", Reason::NewSnapshot).map(Some);
    };
    if local.value.destination != options.destination {
        return fresh(b, &options, "", Reason::DestinationChanged).map(Some);
    }
    if !local.value.complete {
        // Een onderbroken snapshot begint opnieuw vanaf de lokale database.
        let repair = string(&local.value.repair_from)?;
        return fresh(b, &options, &repair, Reason::NewSnapshot).map(Some);
    }
    continued(b, &options, local, true).map(Some)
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
    /// herstelt zelf (in stappen, in een job) en opent daarna met
    /// [`open_local`]. `dropped`: lokale pagina's die dan vervallen.
    Restore {
        /// Lokale pagina's die nog niet gepubliceerd waren.
        dropped: u64,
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
) -> Result<(Settled, Option<(Tip, bool)>)> {
    let (verdict, found, tip) = judge(b, store, options)?;
    let prepared = match verdict {
        Verdict::Bootstrap => fresh(b, options, "", Reason::Bootstrap)?,
        Verdict::Snapshot(reason) => {
            let repair = match (&tip, reason) {
                (Some(tip), Reason::Repair) => string(&tip.generation)?,
                _ => String::new(),
            };
            fresh(b, options, &repair, reason)?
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
            let tip = tip.ok_or(Error::State)?;
            return Ok((Settled::Restore { dropped }, Some((tip, found.exists))));
        }
    };
    Ok((Settled::Local(Box::new(prepared)), None))
}
/// Vergelijkt `options.path` met de store en doet wat de vijf regels zeggen
/// (zie de moduledocs), ook het herstel. I/O-fouten zijn retries, geen reden
/// om met een lege database te beginnen. De verificatiecallback krijgt de
/// complete scratchdatabase vóór de bestaande bestemming verandert. Roept de
/// store aan: in de open-job of jaar-job van de host, nooit in een verzoek.
pub fn reconcile<B: Storage, S: Store>(
    b: &mut B,
    store: &mut S,
    options: Options<'_>,
    mut verify: impl FnMut(&mut B, &Name) -> Result,
) -> Result<Prepared> {
    match settle_or(b, store, &options)? {
        (Settled::Local(prepared), _) => Ok(*prepared),
        (Settled::Restore { dropped }, at) => {
            let (tip, existed) = at.ok_or(Error::State)?;
            let staged = restore::stage(
                b,
                store,
                &tip.layout,
                None,
                options.path,
                options.page_limit,
            )?;
            let result = staged.verify(b, &mut verify)?.publish(b, &tip.generation)?;
            let mut prepared = restored_marker(b, &options, &tip, &result)?;
            prepared.dropped = existed.then_some(dropped);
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
