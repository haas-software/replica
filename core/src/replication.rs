//! Publicatie van één capture: één pad, de intentie duurzaam vóór de eerste PUT.
//!
//! 1. [`Batch::intend`] (lokaal, bij de capture): het manifest ligt vast
//!    (sleutel en bytes: de delen hebben hun sleutel, grootte en hash al), de
//!    marker staat duurzaam onzeker op zijn sequence, en van een increment
//!    staat de intentie naast de spool ([`Intent::save`]).
//! 2. [`Intent::send`] (alleen spool en store, op welke stack ook): de delen,
//!    dan het manifest, bij een snapshot `current`. Mislukt er iets, dan gaat
//!    precies dezelfde sleutel met precies dezelfde bytes opnieuw: een PUT die
//!    de store alsnog verwerkt nadat wij hem opgaven, schrijft dan hetzelfde
//!    object en kan een herstel nooit breken (11-12-2026, review van v3.2.9:
//!    een tweede manifest op dezelfde sequence gaf `Corrupt`).
//! 3. [`Intent::land`] (lokaal): de marker op de nieuwe sequence, de tracking
//!    bevestigd, de intentie weg.
//!
//! Na een herstart gaat de intentie van een increment opnieuw de deur uit
//! ([`Intent::load`]); een snapshot begint opnieuw vanaf de lokale database,
//! en tot hij landt blijft het vorige complete herstelpunt staan.
use crate::{
    Error, Result,
    capture::Capture,
    local::{self, Name},
    manifest::Manifest,
    marker::{self, LocalMarker, Marker},
    object::{self, Store, StoreError},
    reserve, string,
    time::Time,
    tracking::Tracking,
    writer::Right,
};
use alloc::{string::String, vec::Vec};
use core::fmt::Write;
use hop_types::json::{self, Object, Value};
use replica_sqlite::Storage;
/// De intentie van een increment onderweg, naast de spool.
const PENDING_SUFFIX: &str = ".replica-pending";
/// De intentie draagt het manifest van een increment; een groter manifest
/// (een snapshot) krijgt geen record en begint na een herstart opnieuw.
const PENDING_BYTES: usize = 1 << 20;
/// Een capture blijft aan precies één generatie en voorganger gekoppeld.
pub struct Batch {
    capture: Capture,
    generation: String,
    previous_sequence: u64,
}
/// Prefix van een generatie: `prefix/domain/generations/id/`.
pub fn generation_prefix(namespace: &str, generation: &str) -> Result<String> {
    if namespace.is_empty() || namespace.ends_with('/') || namespace.contains("..") {
        return Err(Error::State);
    }
    marker::generation_time(generation)?;
    object::key(
        &object::key(namespace, "/generations/")?,
        &object::key(generation, "/")?,
    )
}
/// Begint een verse snapshotpoging, met Previous bewaard totdat current bevestigd is.
pub fn renew<B: Storage>(b: &mut B, local: &mut LocalMarker, now: Time) -> Result {
    if local.value.uncertain != 0 {
        return Err(Error::State);
    }
    let generation = marker::new_generation(b, now)?;
    let mut next = Marker::new(&local.value.destination, &generation, now)?;
    next.repair_from = string(&local.value.repair_from)?;
    let old = if local.value.complete {
        Some(&local.value)
    } else {
        local.value.previous.first()
    };
    if let Some(old) = old {
        let mut previous = old.duplicate()?;
        previous.previous.clear();
        reserve(&mut next.previous, 1)?;
        next.previous.push(previous);
    }
    local.value = next;
    local.save(b)
}
impl Batch {
    /// Hoeveel pagina's deze batch meeneemt.
    pub fn page_count(&self) -> u64 {
        self.capture.page_count()
    }
    /// Waar de tijd van de capture heen ging.
    pub fn stats(&self) -> crate::capture::Stats {
        self.capture.stats
    }
    /// Capture vóór netwerk-I/O; None wanneer broncontrole geen wijzigingen vindt.
    pub fn capture<B: Storage>(
        b: &mut B,
        path: Name,
        tracking: &Tracking,
        local: &LocalMarker,
        segments: impl Into<crate::segment::Segments>,
    ) -> Result<Option<Self>> {
        if local.value.generation.is_empty() || local.value.uncertain != 0 {
            return Err(Error::State);
        }
        if !local.value.complete && local.value.sequence != 0 {
            return Err(Error::State);
        }
        let capture = Capture::read(
            b,
            path,
            tracking,
            !local.value.complete,
            local.value.size,
            segments,
        )?;
        if capture.is_empty() {
            return Ok(None);
        }
        Self::new(capture, &local.value.generation, local.value.sequence).map(Some)
    }
    /// Een batch om een gelezen beeld heen, gekoppeld aan zijn generatie en
    /// voorganger.
    pub fn new(capture: Capture, generation: &str, previous_sequence: u64) -> Result<Self> {
        Ok(Self {
            capture,
            generation: string(generation)?,
            previous_sequence,
        })
    }
    /// Geen intentie meer onderweg.
    pub fn clear_pending<B: Storage>(b: &mut B, path: Name) -> Result {
        let name = path.suffix(PENDING_SUFFIX)?;
        if b.exists(name.cstr()?)? {
            local::write(b, &name, b"")?;
        }
        Ok(())
    }
    /// De paginagrootte van het beeld, voor een marker die er nog geen heeft.
    pub fn page_size(&self) -> u32 {
        self.capture.page_size
    }
    fn check(&self, local: &LocalMarker) -> Result {
        if local.value.generation != self.generation
            || local.value.sequence != self.previous_sequence
            || local.value.uncertain != 0
        {
            return Err(Error::State);
        }
        Ok(())
    }
    /// Stap 1, lokaal: de intentie van deze capture. Kiest een verse
    /// pogingprefix voor de delen, legt het manifest vast (sleutel en bytes),
    /// en zet de marker duurzaam onzeker op zijn sequence vóór er iets naar de
    /// store gaat: een crash na serveracceptatie mag de sequence nooit
    /// vrijgeven. `lease` is het fencing-token van de schrijver
    /// (`writer::Right::token`), zie [`Manifest::lease`]; nul is onbekend.
    pub fn intend<B: Storage>(
        self,
        b: &mut B,
        namespace: &str,
        local: &mut LocalMarker,
        now: Time,
        lease: u64,
    ) -> Result<Intent> {
        self.check(local)?;
        let prefix = generation_prefix(namespace, &self.generation)?;
        let attempt = marker::new_generation(b, now)?;
        let data_prefix = object::key(
            &object::key(&prefix, "data/")?,
            &object::key(&attempt, "/")?,
        )?;
        let seq = self
            .previous_sequence
            .checked_add(1)
            .filter(|n| *n <= i64::MAX as u64)
            .ok_or(Error::Limit)?;
        let at = now
            .max(local.value.at.next()?)
            .max(local.value.sealed_at.next()?);
        let manifest = Manifest {
            min_size: self.capture.size,
            first: seq,
            sequence: seq,
            at,
            level: 0,
            start: Time::ZERO,
            end: Time::ZERO,
            parts: self.capture.parts(&data_prefix)?,
            lease,
        };
        let key = if self.capture.snapshot {
            object::key(&prefix, "snapshot")?
        } else {
            raw_key(&prefix, seq, at)?
        };
        let encoded = manifest.encode(&prefix)?;
        // Alles wat kan weigeren, weigert hier: vóór de marker en vóór de store.
        let added = manifest
            .parts
            .iter()
            .try_fold(0u64, |n, p| n.checked_add(p.size).ok_or(Error::Limit))?;
        let bytes = local
            .value
            .bytes
            .checked_add(added)
            .filter(|n| *n <= i64::MAX as u64)
            .ok_or(Error::Limit)?;
        let intent = Intent {
            bytes,
            spool: *self.capture.spool(),
            snapshot: self.capture.snapshot,
            size: self.capture.size,
            page_size: self.capture.page_size,
            generation: string(&self.generation)?,
            namespace: string(namespace)?,
            prefix,
            key,
            manifest,
            encoded,
            sent: core::cell::Cell::new(0),
            tried: core::cell::Cell::new(false),
            batch: Some(self),
        };
        // Eerst het record: zonder onzekere marker telt het niet. Dan de
        // marker, met het token: alleen een manifest met dit token is na een
        // herstart het onze.
        intent.save(b, local.database())?;
        local.value.uncertain = seq;
        local.value.uncertain_lease = lease;
        local.value.clean = false;
        local.save(b)?;
        Ok(intent)
    }
    /// De drie stappen achter elkaar, zonder schrijfrecht ertussen: intentie,
    /// versturen en landen. Voor de formaattoetsen en proefapps; een eigenaar
    /// doet de stappen los (`owner::Replica`). `lease` zoals bij [`Batch::intend`].
    #[allow(clippy::too_many_arguments)]
    pub fn publish<B: Storage, S: Store>(
        self,
        b: &mut B,
        store: &mut S,
        namespace: &str,
        local: &mut LocalMarker,
        tracking: &mut Tracking,
        now: Time,
        lease: u64,
    ) -> Result {
        let intent = self.intend(b, namespace, local, now, lease)?;
        intent.send(b, store, None)?;
        intent.land(b, local, tracking)
    }
}
/// De publicatie van één capture onderweg: het manifest ligt vast en de
/// marker staat duurzaam onzeker op zijn sequence (zie de moduledocs).
///
/// # Invariants
///
/// `key` en `encoded` veranderen na [`Batch::intend`] niet meer: elke poging
/// stuurt dezelfde sleutel en dezelfde bytes.
pub struct Intent {
    /// De spool met de delen, aaneengesloten in de volgorde van het manifest.
    spool: Name,
    snapshot: bool,
    /// Databasegrootte en paginamaat van het beeld.
    size: u64,
    page_size: u32,
    generation: String,
    namespace: String,
    prefix: String,
    key: String,
    manifest: Manifest,
    /// De bytes van het manifest zoals ze de store in gaan.
    encoded: Vec<u8>,
    /// De bytes van de generatie met deze delen erbij.
    bytes: u64,
    /// Hoeveel delen de store in dit leven bevestigde.
    sent: core::cell::Cell<usize>,
    /// Het manifest is (misschien) de deur uit: vanaf nu kan het landen.
    tried: core::cell::Cell<bool>,
    /// Het beeld zelf, voor de bevestiging van de tracking; `None` voor een
    /// intentie van vóór een herstart ([`Intent::load`]).
    batch: Option<Batch>,
}
impl Intent {
    /// De sequence die dit manifest publiceert.
    pub fn sequence(&self) -> u64 {
        self.manifest.sequence
    }
    /// De sleutel van het manifest in de store.
    pub fn key(&self) -> &str {
        &self.key
    }
    /// Publiceert dit een volledig snapshot?
    pub fn is_snapshot(&self) -> bool {
        self.snapshot
    }
    /// Hoeveel pagina's het beeld meeneemt (0 voor een intentie van vóór een herstart).
    pub fn page_count(&self) -> u64 {
        self.batch.as_ref().map_or(0, Batch::page_count)
    }
    /// Waar de tijd van de capture heen ging.
    pub fn stats(&self) -> crate::capture::Stats {
        self.batch
            .as_ref()
            .map_or_else(crate::capture::Stats::default, Batch::stats)
    }
    /// Is het manifest al eens naar de store gestuurd? Dan kan het daar nog
    /// landen, wat de uitkomst van die poging ook was: de intentie mag alleen
    /// nog met dezelfde bytes opnieuw, nooit worden opgegeven.
    pub fn is_tried(&self) -> bool {
        self.tried.get()
    }
    /// De intentie van een increment duurzaam naast de spool, zodat een
    /// herstart haar opnieuw kan versturen. Een snapshot krijgt een leeg
    /// record: die begint na een herstart opnieuw vanaf de lokale database.
    fn save<B: Storage>(&self, b: &mut B, path: Name) -> Result {
        let name = path.suffix(PENDING_SUFFIX)?;
        if self.snapshot || self.encoded.len() > PENDING_BYTES / 2 {
            return local::write(b, &name, b"");
        }
        let push = |o: &mut Object, k, v| o.push(k, v).map_err(crate::manifest::json_error);
        let text = |s: &str| -> Result<Value> { Ok(Value::String(string(s)?)) };
        let mut o = Object::new();
        push(&mut o, "version", Value::uint(2))?;
        push(&mut o, "generation", text(&self.generation)?)?;
        push(&mut o, "namespace", text(&self.namespace)?)?;
        push(&mut o, "prefix", text(&self.prefix)?)?;
        push(&mut o, "key", text(&self.key)?)?;
        push(&mut o, "size", Value::uint(self.size))?;
        push(&mut o, "page_size", Value::uint(u64::from(self.page_size)))?;
        push(
            &mut o,
            "manifest",
            text(core::str::from_utf8(&self.encoded).map_err(|_| Error::State)?)?,
        )?;
        let text = json::to_string(&Value::Object(o)).map_err(crate::manifest::json_error)?;
        if text.len() > PENDING_BYTES {
            return Err(Error::Limit);
        }
        local::write(b, &name, text.as_bytes())
    }
    /// De intentie van vóór een herstart bij precies deze marker (dezelfde
    /// generatie, de onzekere sequence en het token), met een spool die er
    /// nog staat. Anders niets: dan is er niets om opnieuw te versturen.
    pub fn load<B: Storage>(b: &mut B, path: Name, local: &LocalMarker) -> Result<Option<Self>> {
        let name = path.suffix(PENDING_SUFFIX)?;
        if local.value.uncertain == 0 || !local.value.complete || !b.exists(name.cstr()?)? {
            return Ok(None);
        }
        let bytes = local::read(b, &name, PENDING_BYTES)?;
        if bytes.is_empty() {
            return Ok(None);
        }
        let Ok(value) = json::parse(&bytes) else {
            return Ok(None);
        };
        let Some(o) = value.as_object() else {
            return Ok(None);
        };
        if crate::manifest::uint(o, "version") != Ok(2) {
            return Ok(None);
        }
        let text = |k| -> Result<String> {
            string(
                crate::manifest::field(o, k)?
                    .as_str()
                    .ok_or(Error::Corrupt)?,
            )
        };
        let (generation, prefix, key) = (text("generation")?, text("prefix")?, text("key")?);
        let encoded = text("manifest")?.into_bytes();
        let Ok(manifest) = Manifest::decode(&encoded, &prefix) else {
            return Ok(None);
        };
        if generation != local.value.generation
            || manifest.sequence != local.value.uncertain
            || manifest.lease != local.value.uncertain_lease
            || manifest.level != 0
        {
            return Ok(None);
        }
        let spool = path.suffix(".replica-capture")?;
        let needed = manifest
            .parts
            .iter()
            .try_fold(0_u64, |n, p| n.checked_add(p.size).ok_or(Error::Limit))?;
        if !b.exists(spool.cstr()?)? {
            return Ok(None);
        }
        let mut file = local::File::open(b, &spool, false)?;
        let intact = file.size()? >= needed;
        file.close()?;
        if !intact {
            return Ok(None);
        }
        let bytes = local
            .value
            .bytes
            .checked_add(needed)
            .filter(|n| *n <= i64::MAX as u64)
            .ok_or(Error::Limit)?;
        Ok(Some(Intent {
            bytes,
            spool,
            snapshot: false,
            size: crate::manifest::uint(o, "size")?,
            page_size: u32::try_from(crate::manifest::uint(o, "page_size")?)
                .map_err(|_| Error::Corrupt)?,
            generation,
            namespace: text("namespace")?,
            prefix,
            key,
            manifest,
            encoded,
            sent: core::cell::Cell::new(0),
            // Het vorige leven kan het manifest al gestuurd hebben.
            tried: core::cell::Cell::new(true),
            batch: None,
        }))
    }
    /// Stap 2: de delen, dan het manifest, bij een snapshot `current`. Raakt
    /// alleen de spool en de store, nooit SQLite, marker of tracking, dus dit
    /// mag op een eigen stack naast de eigenaar terwijl SQL doorschrijft.
    /// Vlak vóór elke PUT wordt `right` getoetst op de klok van `b`
    /// ([`Error::LeaseLost`] als er niets mag beginnen); `None` alleen voor
    /// toetsen zonder lease.
    ///
    /// Een fout laat de intentie staan: dezelfde call opnieuw stuurt de delen
    /// die nog ontbraken en dan hetzelfde manifest, op dezelfde sleutel.
    pub fn send<B: Storage, S: Store>(
        &self,
        b: &mut B,
        store: &mut S,
        right: Option<&Right>,
    ) -> Result {
        let mut check = |b: &mut B| right.map_or(Ok(()), |r| r.check(b));
        crate::capture::send_parts(
            b,
            store,
            &self.spool,
            &self.manifest.parts,
            &self.sent,
            &mut check,
        )?;
        check(b)?;
        self.tried.set(true);
        put_manifest(
            store,
            &self.key,
            &self.encoded,
            &self.manifest,
            &self.prefix,
        )?;
        if self.snapshot {
            check(b)?;
            let current = object::key(&self.namespace, "/current")?;
            if let Err(original) = store.put(&current, self.generation.as_bytes()) {
                match store.get(&current, 255) {
                    Ok(found) if found == self.generation.as_bytes() => {}
                    _ => return Err(original.into()),
                }
            }
        }
        Ok(())
    }
    /// Stap 3, lokaal, na een gelukte [`Intent::send`]: de marker op de
    /// nieuwe sequence, de tracking bevestigd en het record weg. Writes van
    /// na de capture blijven dirty, ook die tijdens het versturen. Een
    /// intentie van vóór een herstart kent haar beeld niet meer: dan blijft
    /// de hele dirty set staan (een veilige superset).
    pub fn land<B: Storage>(
        self,
        b: &mut B,
        local: &mut LocalMarker,
        tracking: &mut Tracking,
    ) -> Result {
        let seq = self.manifest.sequence;
        if local.value.generation != self.generation
            || local.value.uncertain != seq
            || local.value.uncertain_lease != self.manifest.lease
        {
            return Err(Error::State);
        }
        local.value.sequence = seq;
        local.value.at = self.manifest.at;
        local.value.size = self.size;
        local.value.page_size = self.page_size;
        local.value.bytes = self.bytes;
        local.value.complete = true;
        local.value.uncertain = 0;
        local.value.uncertain_lease = 0;
        local.value.lease = self.manifest.lease;
        local.value.previous.clear();
        local.value.repair_from.clear();
        // Zonder beeld is niet te zeggen welke pagina's schoon werden.
        local.value.clean = false;
        local.save(b)?;
        if let Some(batch) = &self.batch {
            let capture = &batch.capture;
            tracking.source_counter = Some(capture.counter);
            if capture.witness.is_some() {
                tracking.witness = capture.witness;
            }
            let clean = tracking.acknowledge_capture(b, &self.generation, seq, capture)?;
            local.value.clean = clean;
            local.save(b)?;
        }
        Batch::clear_pending(b, local.database())
    }
    /// Geeft een intentie op die niet meer te versturen is (een lokale fout:
    /// de spool is weg of beschadigd): de sequence komt vrij en de pagina's
    /// blijven dirty voor de volgende capture.
    ///
    /// Dat mag alleen als er daarna nooit een tweede manifest met hetzelfde
    /// token op deze sequence kan landen: het manifest ging in dit leven nog
    /// niet de deur uit, of de intentie komt van een vorig leven (het
    /// volgende manifest draagt dan een hoger token en wint). Anders
    /// [`Error::State`]; dat pad bestaat niet, want een manifest gaat pas uit
    /// als alle delen er staan, en daarna leest niets de spool nog.
    pub fn abandon<B: Storage>(self, b: &mut B, local: &mut LocalMarker) -> Result {
        if (self.tried.get() && self.batch.is_some())
            || local.value.uncertain != self.manifest.sequence
        {
            return Err(Error::State);
        }
        local.value.uncertain = 0;
        local.value.uncertain_lease = 0;
        local.value.clean = false;
        local.save(b)?;
        Batch::clear_pending(b, local.database())
    }
}
/// Het manifest op zijn sleutel: aanmaken (`put_new`), en staat er al iets,
/// dan is dat goed als het dezelfde bytes zijn (onze eigen eerdere PUT, die
/// landde nadat wij hem opgaven). Andere bytes met een hoger token: een
/// nieuwere schrijver, [`Error::LeaseLost`].
fn put_manifest<S: Store>(
    store: &mut S,
    key: &str,
    bytes: &[u8],
    manifest: &Manifest,
    prefix: &str,
) -> Result {
    let original = match store.put_new(key, bytes) {
        Ok(()) => return Ok(()),
        Err(StoreError::Exists) => match store.get(key, crate::manifest::MAX_MANIFEST_BYTES) {
            Ok(found) if found == bytes => return Ok(()),
            Ok(found) => {
                let lease = Manifest::decode(&found, prefix).map_or(0, |m| m.lease);
                if lease > manifest.lease {
                    return Err(Error::LeaseLost);
                }
                match store.put(key, bytes) {
                    Ok(()) => return Ok(()),
                    Err(e) => e,
                }
            }
            Err(e) => return Err(e.into()),
        },
        Err(e) => e,
    };
    match store.get(key, bytes.len()) {
        Ok(found) if found == bytes => Ok(()),
        _ => Err(original.into()),
    }
}
/// De raw-sleutel van een commit; tijden vóór de Unix-epoch of voorbij een
/// `i64` aan nanoseconden worden niet gepubliceerd.
pub fn raw_key(prefix: &str, sequence: u64, at: Time) -> Result<String> {
    let ns = at
        .seconds()
        .checked_mul(1_000_000_000)
        .and_then(|n| n.checked_add(i64::from(at.nanos())))
        .ok_or(Error::Limit)?;
    if ns < 0 || sequence > i64::MAX as u64 {
        return Err(Error::Limit);
    }
    let mut suffix = String::new();
    suffix.try_reserve_exact(64).map_err(|_| Error::Memory)?;
    // Alle velden samen zijn hoogstens 47 bytes; deze fmt-write kan niet groeien.
    write!(&mut suffix, "L0/{sequence:012}-{ns:020}.json").map_err(|_| Error::Memory)?;
    object::key(prefix, &suffix)
}
/// Lost de onzekere sequence op vóór een nieuwe capture. Een transportfout laat
/// de marker onzeker; alleen een volledige listing mag 'niet geland' bewijzen.
///
/// [`look`] (alleen de store) en [`settle`] (alleen de lokale marker) in één
/// keer; een host die de store niet op de eigenaar wil aanroepen, doet ze apart
/// (zie `Replica::resolve_begin`).
pub fn resolve<B: Storage, S: Store>(
    b: &mut B,
    store: &mut S,
    namespace: &str,
    local: &mut LocalMarker,
) -> Result<bool> {
    if local.value.uncertain == 0 {
        return Ok(false);
    }
    let found = look(store, namespace, &local.value)?;
    settle(b, local, &found)
}
/// Wat de store over een onzekere sequence zegt ([`look`]); de marker past
/// het toe met [`settle`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Resolution {
    /// De onzekere sequence en zijn token waarvoor dit geldt.
    seq: u64,
    lease: u64,
    generation: String,
    /// `Some` als het manifest landde.
    landed: Option<Landed>,
}
/// Een geland onzeker manifest: wat de marker ervan overneemt.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct Landed {
    at: Time,
    size: u64,
    page_size: u32,
    /// De bytes van zijn delen.
    bytes: u64,
    lease: u64,
}
impl Resolution {
    /// Landde het onzekere manifest?
    pub fn landed(&self) -> bool {
        self.landed.is_some()
    }
}
/// Het deel van [`resolve`] dat de store vraagt, zonder lokale opslag: mag op
/// elke stack lopen, met een kopie van de marker van dat moment.
pub fn look<S: Store>(store: &mut S, namespace: &str, marker: &Marker) -> Result<Resolution> {
    let seq = marker.uncertain;
    if seq == 0 {
        return Err(Error::State);
    }
    let prefix = generation_prefix(namespace, &marker.generation)?;
    let key = if !marker.complete {
        let current = object::key(namespace, "/current")?;
        match store.get(&current, 255) {
            Ok(bytes) if bytes == marker.generation.as_bytes() => {
                Some(object::key(&prefix, "snapshot")?)
            }
            Ok(bytes) => {
                let current = core::str::from_utf8(&bytes)
                    .map_err(|_| Error::Corrupt)?
                    .trim();
                if (!marker.repair_from.is_empty() && marker.repair_from == current)
                    || marker
                        .previous
                        .first()
                        .is_some_and(|p| p.generation == current)
                {
                    None
                } else {
                    return Err(Error::State);
                }
            }
            Err(StoreError::Missing) => None,
            Err(e) => return Err(e.into()),
        }
    } else {
        let mut suffix = String::new();
        suffix.try_reserve_exact(32).map_err(|_| Error::Memory)?;
        write!(&mut suffix, "L0/{seq:012}-").map_err(|_| Error::Memory)?;
        let query = object::key(&prefix, &suffix)?;
        let list = store.list(&query, 2)?;
        if list.len() > 1 {
            return Err(Error::Corrupt);
        }
        match list.into_iter().next() {
            Some(o) if o.key.starts_with(&query) && o.key.ends_with(".json") => Some(o.key),
            Some(_) => return Err(Error::Corrupt),
            None => None,
        }
    };
    let landed = match key {
        Some(key) => {
            let manifest = object::read_manifest(store, &key, &prefix)?;
            if manifest.level != 0 || manifest.first != seq || manifest.sequence != seq {
                return Err(Error::Corrupt);
            }
            // Een manifest op onze sequence met een ander token is niet het onze:
            // een andere schrijver publiceerde die sequence (`prepare` vangt dat
            // vóór een herstart al af; dit is de vangrail binnen één leven).
            if marker.uncertain_lease != 0 && manifest.lease != marker.uncertain_lease {
                return Err(Error::ForeignAhead);
            }
            let last = manifest.parts.last().ok_or(Error::Corrupt)?;
            let bytes = object::committed(store, &last.key, last.size as usize)?;
            let segment = last.read(&bytes)?;
            let bytes = manifest.parts.iter().try_fold(0_u64, |n, p| {
                n.checked_add(p.size)
                    .filter(|n| *n <= i64::MAX as u64)
                    .ok_or(Error::Limit)
            })?;
            Some(Landed {
                at: manifest.at,
                size: segment.database_size(),
                page_size: segment.page_size(),
                bytes,
                lease: manifest.lease,
            })
        }
        None => None,
    };
    Ok(Resolution {
        seq,
        lease: marker.uncertain_lease,
        generation: string(&marker.generation)?,
        landed,
    })
}
/// Het lokale deel van [`resolve`]: past `found` toe op de marker, alleen als
/// die nog op dezelfde onzekere sequence staat. `true`: het manifest landde.
pub fn settle<B: Storage>(b: &mut B, local: &mut LocalMarker, found: &Resolution) -> Result<bool> {
    if local.value.uncertain != found.seq
        || local.value.uncertain_lease != found.lease
        || local.value.generation != found.generation
    {
        return Err(Error::State);
    }
    if let Some(l) = &found.landed {
        let bytes = local
            .value
            .bytes
            .checked_add(l.bytes)
            .filter(|n| *n <= i64::MAX as u64)
            .ok_or(Error::Limit)?;
        local.value.sequence = found.seq;
        local.value.at = local.value.at.max(l.at);
        local.value.size = l.size;
        local.value.page_size = l.page_size;
        local.value.complete = true;
        local.value.previous.clear();
        local.value.repair_from.clear();
        local.value.bytes = bytes;
        local.value.lease = l.lease;
    }
    local.value.uncertain = 0;
    local.value.uncertain_lease = 0;
    local.value.clean = false;
    local.save(b)?;
    Ok(found.landed.is_some())
}
