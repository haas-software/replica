//! Publicatie van één capture: één pad, de intentie duurzaam vóór de eerste PUT.
//!
//! 1. [`Batch::intend`] (lokaal, bij de capture): het manifest ligt vast
//!    (sleutel en bytes: de delen hebben hun sleutel, grootte en hash al), de
//!    marker staat duurzaam onzeker op zijn sequence, en van een increment
//!    staat de intentie naast de spool (`Intent::save`).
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
/// Het v2-record bevat het gecodeerde manifest als JSON-string. Aanhalingstekens
/// en backslashes verdubbelen hoogstens. De overige velden (generatie, namespace,
/// prefix, sleutel en getallen) passen ook met JSON-escapes in 32 KiB.
const PENDING_BYTES: usize = 2 * crate::manifest::MAX_MANIFEST_BYTES + (32 << 10);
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
    /// De intentie van een increment duurzaam naast de spool, zodat een
    /// herstart haar opnieuw kan versturen. Een snapshot krijgt een leeg
    /// record: die begint na een herstart opnieuw vanaf de lokale database.
    fn save<B: Storage>(&self, b: &mut B, path: Name) -> Result {
        let name = path.suffix(PENDING_SUFFIX)?;
        if self.snapshot {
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
        let value = match json::parse_with_limit(&bytes, PENDING_BYTES) {
            Ok(value) => value,
            Err(hop_types::Error::OutOfMemory) => return Err(Error::Memory),
            Err(_) => return Ok(None),
        };
        drop(bytes);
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
        let namespace = text("namespace")?;
        let size = crate::manifest::uint(o, "size")?;
        let page_size =
            u32::try_from(crate::manifest::uint(o, "page_size")?).map_err(|_| Error::Corrupt)?;
        let encoded = text("manifest")?.into_bytes();
        // Laat het buitenste record los vóór de decoder het manifest uitpakt.
        drop(value);
        let manifest = match Manifest::decode(&encoded, &prefix) {
            Ok(manifest) => manifest,
            Err(Error::Memory) => return Err(Error::Memory),
            Err(_) => return Ok(None),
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
            size,
            page_size,
            generation,
            namespace,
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
    /// nieuwe sequence, de tracking bevestigd en het record weg. Writes van
    /// na de capture blijven dirty, ook die tijdens het versturen. Een
    /// intentie van vóór een herstart kent haar beeld niet meer: dan blijft
    /// de hele dirty set staan (een veilige superset). Geeft terug wat er nu
    /// in de store staat, voor wat de eigenaar van zijn generatie bijhoudt.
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
        Batch::clear_pending(b, local.database())?;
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

#[cfg(test)]
mod tests {
    use super::*;
    use alloc::{format, vec};
    use replica_sqlite::memory::{Memory, Slot};

    #[test]
    fn large_increment_reloads_the_exact_manifest() {
        let path = Name::new("db").unwrap();
        let at = Time::unix(1_790_765_296, 0).unwrap();
        let generation = "20260930T123456Z-abcdef";
        let prefix = generation_prefix("test", generation).unwrap();
        let mut marker = Marker::new(&"1".repeat(64), generation, at).unwrap();
        marker.complete = true;
        marker.sequence = 1;
        marker.at = at;
        marker.size = 512;
        marker.page_size = 512;
        marker.uncertain = 2;
        marker.uncertain_lease = 7;
        let local = LocalMarker::new(path, marker).unwrap();

        // Many small parts exercise the local JSON envelope independently of
        // the size of the database or the HTTP parser's default limit.
        let manifest = Manifest {
            min_size: 512,
            first: 2,
            sequence: 2,
            at: at.next().unwrap(),
            level: 0,
            start: Time::ZERO,
            end: Time::ZERO,
            lease: 7,
            parts: (0..4096)
                .map(|i| crate::manifest::Part {
                    key: format!("{prefix}data/{}/{i}", "x".repeat(200)),
                    size: 56,
                    hash: [0; 32],
                })
                .collect(),
        };
        let encoded = manifest.encode(&prefix).unwrap();
        assert!(encoded.len() > json::MAX_INPUT);
        let spool = path.suffix(".replica-capture").unwrap();
        let intent = Intent {
            spool,
            snapshot: false,
            size: 512,
            page_size: 512,
            generation: generation.into(),
            namespace: "test".into(),
            key: raw_key(&prefix, 2, manifest.at).unwrap(),
            prefix,
            manifest,
            encoded,
            bytes: 4096 * 56,
            sent: 0.into(),
            tried: false.into(),
            batch: None,
        };
        let mut data = vec![0; intent.bytes as usize];
        let mut record = vec![0; 2 << 20];
        let mut fs = Memory::new([Slot::new(&mut data), Slot::new(&mut record)], 0, 1);
        let mut file = local::File::open(&mut fs, &spool, true).unwrap();
        file.truncate(intent.bytes).unwrap();
        file.close().unwrap();
        intent.save(&mut fs, path).unwrap();
        let recovered = Intent::load(&mut fs, path, &local).unwrap().unwrap();
        assert_eq!(recovered.key, intent.key);
        assert_eq!(recovered.encoded, intent.encoded);
    }
}
