//! Publicatie van één capture: één pad, de intentie duurzaam vóór de eerste PUT.
//!
//! 1. [`Batch::intend`] (lokaal, bij de capture): het manifest ligt vast
//!    (sleutel en bytes: de delen hebben hun sleutel, grootte en hash al), en
//!    de marker staat duurzaam onzeker op zijn sequence.
//! 2. [`Intent::send`] (alleen spool en store, op welke stack ook): de delen,
//!    dan het manifest, bij een snapshot `current`. Mislukt er iets, dan gaat
//!    precies dezelfde sleutel met precies dezelfde bytes opnieuw: een PUT die
//!    de store alsnog verwerkt nadat wij hem opgaven, schrijft dan hetzelfde
//!    object en kan een herstel nooit breken (11-12-2026, review van v3.2.9:
//!    een tweede manifest op dezelfde sequence gaf `Corrupt`).
//! 3. [`Intent::land`] (lokaal): de marker op de nieuwe sequence, de tracking
//!    bevestigd.
//!
//! Een herstart kent geen intentie meer: het volgende leven neemt een nieuw beeld
//! van dezelfde pagina's (zij zijn nog dirty) op dezelfde sequence, met een
//! hoger token. Landde het vorige manifest toch, dan wint het nieuwe
//! ([`crate::manifest::Layout::new`]). Een snapshot begint opnieuw vanaf de
//! lokale database, en tot hij landt blijft het vorige complete herstelpunt staan.
use crate::{
    Error, Result,
    capture::Capture,
    local::Name,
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
use replica_sqlite::Storage;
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
    /// Een batch om een gelezen beeld heen, gekoppeld aan zijn generatie en
    /// voorganger.
    pub fn new(capture: Capture, generation: &str, previous_sequence: u64) -> Result<Self> {
        Ok(Self {
            capture,
            generation: string(generation)?,
            previous_sequence,
        })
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
            min_size: self.capture.min_size,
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
            batch: self,
        };
        // Met het token: alleen een manifest met dit token is na een herstart
        // het onze.
        local.value.uncertain = seq;
        local.value.uncertain_lease = lease;
        local.value.clean = false;
        local.save(b)?;
        Ok(intent)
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
    /// Het beeld zelf, voor de bevestiging van de tracking.
    batch: Batch,
}
/// Een gelande publicatie ([`Intent::land`]): het manifest zoals het in de
/// store staat.
pub struct Published {
    /// Een snapshot: het begin van een generatie.
    pub snapshot: bool,
    /// De prefix van de generatie.
    pub prefix: String,
    /// De sleutel van het manifest.
    pub key: String,
    /// Het manifest.
    pub manifest: Manifest,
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
    /// Hoeveel pagina's het beeld meeneemt.
    pub fn page_count(&self) -> u64 {
        self.batch.page_count()
    }
    /// Waar de tijd van de capture heen ging.
    pub fn stats(&self) -> crate::capture::Stats {
        self.batch.stats()
    }
    /// Stap 2: de delen, dan het manifest, bij een snapshot `current`. Raakt
    /// alleen de spool en de store, nooit SQLite, marker of tracking, dus dit
    /// mag op een eigen stack naast de eigenaar terwijl SQL doorschrijft.
    /// Vlak vóór elke PUT wordt `right` getoetst op de klok van `b`
    /// ([`Error::LeaseLost`] als er niets mag beginnen).
    ///
    /// Een fout laat de intentie staan: dezelfde call opnieuw stuurt de delen
    /// die nog ontbraken en dan hetzelfde manifest, op dezelfde sleutel.
    pub fn send<B: Storage, S: Store>(&self, b: &mut B, store: &mut S, right: &Right) -> Result {
        let mut check = |b: &mut B| right.check(b);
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
        put_manifest(store, &self.key, &self.encoded)?;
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
    /// nieuwe sequence en de tracking bevestigd. Writes van na de capture
    /// blijven dirty, ook die tijdens het versturen. Geeft terug wat er nu in
    /// de store staat, voor wat de eigenaar van zijn generatie bijhoudt.
    pub fn land<B: Storage>(
        self,
        b: &mut B,
        local: &mut LocalMarker,
        tracking: &mut Tracking,
    ) -> Result<Published> {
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
        local.value.clean = false;
        local.save(b)?;
        let capture = &self.batch.capture;
        tracking.source_counter = Some(capture.counter);
        if capture.witness.is_some() {
            tracking.witness = capture.witness;
        }
        local.value.clean = tracking.acknowledge_capture(b, &self.generation, seq, capture)?;
        local.save(b)?;
        Ok(Published {
            snapshot: self.snapshot,
            prefix: self.prefix,
            key: self.key,
            manifest: self.manifest,
        })
    }
    /// Geeft een intentie op die niet meer te versturen is (een lokale fout:
    /// de spool is weg of beschadigd): de sequence komt vrij en de pagina's
    /// blijven dirty voor de volgende capture.
    ///
    /// Dat mag alleen als er daarna nooit een tweede manifest met hetzelfde
    /// token op deze sequence kan landen: het manifest ging nog niet de deur
    /// uit. Anders [`Error::State`]; dat pad bestaat niet, want een manifest gaat pas uit
    /// als alle delen er staan, en daarna leest niets de spool nog.
    pub fn abandon<B: Storage>(self, b: &mut B, local: &mut LocalMarker) -> Result {
        if self.tried.get() || local.value.uncertain != self.manifest.sequence {
            return Err(Error::State);
        }
        local.value.uncertain = 0;
        local.value.uncertain_lease = 0;
        local.value.clean = false;
        local.save(b)
    }
}
/// Het manifest op zijn sleutel: aanmaken (`put_new`), en staat er al iets,
/// dan is dat goed als het dezelfde bytes zijn (onze eigen eerdere PUT, die
/// landde nadat wij hem opgaven). Andere bytes op deze sleutel zijn van een
/// andere schrijver (elke poging van ons stuurt dezelfde bytes, en een
/// snapshot krijgt een verse generatie): [`Error::LeaseLost`]. Er wordt nooit
/// over een bestaand manifest heen geschreven.
fn put_manifest<S: Store>(store: &mut S, key: &str, bytes: &[u8]) -> Result {
    let original = match store.put_new(key, bytes) {
        Ok(()) => return Ok(()),
        Err(StoreError::Exists) => {
            return match store.get(key, crate::manifest::MAX_MANIFEST_BYTES) {
                Ok(found) if found == bytes => Ok(()),
                Ok(_) => Err(Error::LeaseLost),
                Err(e) => Err(e.into()),
            };
        }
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
