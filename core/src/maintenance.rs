//! Het uitdunningsschema, wat de eigenaar van zijn generatie in de store
//! weet ([`Known`]) en de begrensde onderhoudsronde daarop.
//!
//! Een ronde kost wat er te doen is, niet wat er staat. De eigenaar leest de
//! sleutels van zijn generatie één keer per leven (één LIST), houdt bij wat
//! hij zelf publiceert, samenvoegt en weggooit, en haalt een manifest pas op
//! als een venster het nodig heeft. Elke store-call van een ronde telt mee in
//! één budget ([`ROUND_CALLS`]); wat niet past, gaat de volgende ronde verder.
use crate::{
    Error, Result,
    compact::{self, Window},
    manifest::{MAX_COMMITS, Manifest},
    marker::{self, Marker},
    object::{self, Batch, Object, Parallel, Replies, Store, StoreError},
    replication, reserve, string,
    time::Time,
};
use alloc::{string::String, vec::Vec};
use core::fmt::Write;
use replica_sqlite::Storage;
/// De schrijver achter een ronde (compactie, uitdunnen, verlopen
/// generaties): zijn fencing-token en wat hij vraagt vóór hij schrijft of
/// weggooit. Een schrijver die halverwege zijn lease verliest, stopt op die
/// plek ([`Error::LeaseLost`] in de eigenaar).
pub trait Fence<B, S> {
    /// Het token voor de manifesten van deze ronde ([`Manifest::lease`]).
    fn token(&self) -> u64;
    /// Vóór elke PUT en elke DELETE: mag deze schrijver nog, op de klok van `b`?
    fn write(&mut self, b: &mut B) -> Result;
    /// Vóór de eerste DELETE van een ronde: de lease in de store bevestigen,
    /// een round-trip en geen klok (Neon doet dat met zijn generaties). Een
    /// gelekt object is veilig, een te vroeg verwijderd niet.
    fn deletes(&mut self, b: &mut B, store: &mut S) -> Result;
}
/// Eén niveau: gehele seconden, vensters oplopend en onderling deelbaar.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Level {
    /// Grootte van een gesloten venster.
    pub window: u64,
    /// Bewaartermijn op dit niveau; het hoogste niveau leeft met zijn generatie mee.
    pub keep: u64,
}
/// Gevalideerd schema, maximaal 32 niveaus.
pub struct Schedule {
    levels: Vec<Level>,
}
impl Schedule {
    /// Het standaardschema: 15m:2h, 1h:24h, 24h:168h.
    pub fn defaults() -> Result<Self> {
        Self::new(&[
            Level {
                window: 900,
                keep: 7200,
            },
            Level {
                window: 3600,
                keep: 86400,
            },
            Level {
                window: 86400,
                keep: 604800,
            },
        ])
    }
    /// Alle vensters zijn ten minste één minuut en passen in een duur van
    /// hoogstens 2^63 ns (ongeveer 292 jaar).
    pub fn new(levels: &[Level]) -> Result<Self> {
        if levels.is_empty() || levels.len() > 32 {
            return Err(Error::Limit);
        }
        let mut previous = 0;
        for l in levels {
            if l.window < 60
                || l.keep < l.window
                || l.keep > i64::MAX as u64 / 1_000_000_000
                || (previous != 0 && (l.window <= previous || !l.window.is_multiple_of(previous)))
            {
                return Err(Error::State);
            }
            previous = l.window;
        }
        let mut out = Vec::new();
        reserve(&mut out, levels.len())?;
        out.extend_from_slice(levels);
        Ok(Self { levels: out })
    }
    /// Leest de window:keep-notatie (`15m:2h,1h:24h`), met begrensde invoer.
    pub fn parse(text: &str) -> Result<Self> {
        if text.len() > 4096 {
            return Err(Error::Limit);
        }
        let text = text.trim();
        if text.is_empty() {
            return Self::defaults();
        }
        let mut levels = Vec::new();
        for item in text.split(',') {
            if levels.len() >= 32 {
                return Err(Error::Limit);
            }
            let (window, keep) = item.trim().split_once(':').ok_or(Error::State)?;
            let duration = |s: &str| -> Result<u64> {
                let n = hop_types::time::parse_duration(s.trim()).map_err(|_| Error::State)?;
                if !n.is_multiple_of(1_000_000_000) {
                    return Err(Error::State);
                }
                Ok(n / 1_000_000_000)
            };
            crate::grow(&mut levels, 1, 32)?;
            levels.push(Level {
                window: duration(window)?,
                keep: duration(keep)?,
            });
        }
        Self::new(&levels)
    }
    /// De ingestelde niveaus, in volgorde van fijn naar grof.
    pub fn levels(&self) -> &[Level] {
        &self.levels
    }
    /// Het gesloten venster `(begin, einde]` van `level` waarin `at` valt;
    /// een grenspunt hoort bij het venster ervoor.
    pub fn window(&self, level: u32, at: Time) -> Result<(Time, Time)> {
        let config = self
            .levels
            .get(level.checked_sub(1).ok_or(Error::State)? as usize)
            .ok_or(Error::State)?;
        let size = config.window as i64;
        // time.Time.Truncate is verankerd op jaar 0001, ook voor weekvensters.
        const ANCHOR: i64 = 62135596800;
        let absolute = at.seconds() + ANCHOR;
        let mut start = absolute.div_euclid(size) * size - ANCHOR;
        if start == at.seconds() && at.nanos() == 0 {
            start -= size;
        }
        Ok((Time::unix(start, 0)?, Time::unix(start + size, 0)?))
    }
}
/// Generaties vernieuwen op leeftijd, nooit alleen omdat veel bytes zijn verstuurd.
pub fn renewal_due(marker: &Marker, now: Time, generation_seconds: u64) -> Result<bool> {
    if now.seconds() < 1_577_836_800
        || generation_seconds == 0
        || generation_seconds > i64::MAX as u64
    {
        return Err(Error::State);
    }
    Ok(!marker.complete
        || marker.generation.is_empty()
        || now.seconds().saturating_sub(marker.started_at.seconds()) > generation_seconds as i64)
}
/// Meetlat van een onderhoudsronde.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub struct Report {
    /// Gepubliceerde nieuwe vensters.
    pub merged: usize,
    /// Verwijderde fijnere manifesten; orphan data kan na een fout blijven bestaan.
    pub pruned: usize,
}
/// Geheugengrenzen voor één onderhoudsronde.
#[derive(Debug, Clone, Copy)]
pub struct Budget {
    /// Maximale databasepagina's in de winnende-paginakaart.
    pub pages: u32,
    /// Paginabytes per uitvoersegment.
    pub segment_bytes: usize,
}
/// Hoogstens zoveel store-calls per onderhoudsronde van één database: elke
/// LIST-pagina, GET, PUT en DELETE en de leasecontrole. Een kwartiervenster
/// van 60 raw-commits van elk één deel past erin (een publicatie per 15 s;
/// bij de standaard van 60 s zijn het er 15); daarmee is het ook de grens
/// van DELETEs per leasecontrole. Een venster dat alleen al
/// meer kost, loopt alleen in zijn ronde en de rondes erna betalen het terug
/// ([`Known`] houdt die schuld bij): over de tijd blijft het dit getal per ronde.
pub const ROUND_CALLS: usize = 128;
/// Sleutels per LIST-call: één pagina van S3.
const PAGE: usize = 1000;
/// Zoveel manifesten houdt een eigenaar hoogstens in het geheugen; daarboven
/// vergeet hij ze en leest hij de sleutels opnieuw, in stappen.
pub const KNOWN: usize = 4096;
/// Seconden tussen twee rondes langs verlopen generaties.
const SWEEP_SECONDS: i64 = 86_400;
/// Zoveel generaties binnen de bewaartermijn toetst één ronde langs de
/// generaties hoogstens op een ontbrekende snapshot.
const SWEEP_CHECKS: usize = 64;
/// Seconden tussen twee controles van wat een herstel als eerste leest:
/// `current`, de snapshot en de tip. Zo lang kan een store die terugviel
/// (een late `current` van de vorige houder, een verdwenen object) onder een
/// draaiende eigenaar onopgemerkt blijven; drie GETs per uur per database.
pub const AUDIT_SECONDS: i64 = 3600;
/// De tweede controle van een leven komt al na zoveel seconden: een PUT van
/// de vorige houder die nog onderweg was toen deze eigenaar begon (zijn
/// `current`), is dan geland of verlopen.
pub const AUDIT_SOON_SECONDS: i64 = 120;
/// Tekens van de logregel van een mislukte ronde ([`Known::failed`]).
const FAILURE_CHARS: usize = 480;
/// De controle begint alleen met ruimte voor haar drie GETs, en voor de
/// leasecontrole en de PUT als `current` terug moet.
const AUDIT_CALLS: usize = 6;
/// Wat de eigenaar een ronde meegeeft.
pub struct Task<'a> {
    /// `prefix/domain` in de objectopslag.
    pub namespace: &'a str,
    /// De bevestigde sequence van de eigenaar.
    pub sequence: u64,
    /// De duurzaam vastgelegde frontier: geen venster eindigt erna.
    pub sealed_at: Time,
    /// Het bewaarschema.
    pub schedule: &'a Schedule,
    /// Het moment van de ronde.
    pub now: Time,
    /// De geheugengrenzen van een compactie.
    pub budget: Budget,
    /// Bewaartermijn van generaties in seconden.
    pub retention: u64,
}
/// De store van één ronde: telt elk verzoek, zodat geen pad buiten het budget
/// om kan, en onthoudt welke call het laatst mislukte en waarom.
struct Round<'a, S> {
    store: &'a mut S,
    used: usize,
    allowed: usize,
    /// De lease is in de store bevestigd sinds de laatste compactie.
    leased: bool,
    /// De call die het laatst mislukte, zijn sleutel of prefix, en wat de
    /// store erover zei.
    failed: (&'static str, String, Option<String>),
}
impl<S: Store> Round<'_, S> {
    fn left(&self) -> usize {
        self.allowed.saturating_sub(self.used)
    }
    fn fits(&self, calls: usize) -> bool {
        calls <= self.left()
    }
    fn fail(&mut self, call: &'static str, key: &str) {
        self.failed.0 = call;
        self.failed.1.clear();
        if self.failed.1.try_reserve(key.len()).is_ok() {
            self.failed.1.push_str(key);
        }
        self.failed.2 = self.store.detail();
    }
    /// Vóór een DELETE (of het terugzetten van `current`): de lease in de
    /// store, één keer per ronde en opnieuw na een compactie (die kan lang
    /// duren), en elke keer het schrijfrecht op de klok.
    fn confirm<B, F: Fence<B, S>>(&mut self, b: &mut B, fence: &mut F) -> Result {
        if !self.leased {
            self.used += 1;
            if let Err(e) = fence.deletes(b, self.store) {
                self.fail("lease", "");
                return Err(e);
            }
            self.leased = true;
        }
        fence.write(b)
    }
    /// Eén call op de store: telt de verzoeken die hij echt verstuurde
    /// ([`Store::requests`]: elke LIST-pagina, elke herkansing), of `guess`
    /// voor een store die niet telt, en onthoudt een mislukte call.
    fn call<T>(
        &mut self,
        guess: usize,
        call: &'static str,
        key: &str,
        f: impl FnOnce(&mut S) -> core::result::Result<T, StoreError>,
    ) -> core::result::Result<T, StoreError> {
        let before = self.store.requests();
        let out = f(self.store);
        let sent = match (before, self.store.requests()) {
            (Some(before), Some(now)) => usize::try_from(now.wrapping_sub(before)).ok(),
            _ => None,
        };
        self.used = self.used.saturating_add(sent.unwrap_or(guess));
        if out.is_err() {
            self.fail(call, key);
        }
        out
    }
}
impl<S: Store> Store for Round<'_, S> {
    fn put(&mut self, key: &str, bytes: &[u8]) -> core::result::Result<(), StoreError> {
        self.call(1, "put", key, |s| s.put(key, bytes))
    }
    fn put_new(&mut self, key: &str, bytes: &[u8]) -> core::result::Result<(), StoreError> {
        self.call(1, "put_new", key, |s| s.put_new(key, bytes))
    }
    fn get(&mut self, key: &str, limit: usize) -> core::result::Result<Vec<u8>, StoreError> {
        self.call(1, "get", key, |s| s.get(key, limit))
    }
    fn parallel(&self) -> Parallel {
        self.store.parallel()
    }
    fn get_all(&mut self, keys: &[(&str, usize)]) -> core::result::Result<Replies, StoreError> {
        let first = keys.first().map_or("", |k| k.0);
        let out = self.call(keys.len(), "get_all", first, |s| s.get_all(keys))?;
        if let Some(at) = out.iter().position(|reply| reply.is_err()) {
            self.fail("get_all", keys.get(at).map_or("", |k| k.0));
        }
        Ok(out)
    }
    fn rest(&mut self) {
        self.store.rest();
    }
    fn requests(&self) -> Option<u64> {
        self.store.requests()
    }
    fn delete(&mut self, key: &str) -> core::result::Result<(), StoreError> {
        self.call(1, "delete", key, |s| s.delete(key))
    }
    /// Zonder telling van de store: één call per begonnen pagina van wat de
    /// listing gaf.
    fn list(
        &mut self,
        prefix: &str,
        limit: usize,
    ) -> core::result::Result<Vec<Object>, StoreError> {
        let counted = self.store.requests().is_some();
        let out = self.call(1, "list", prefix, |s| s.list(prefix, limit));
        if let (false, Ok(found)) = (counted, &out) {
            self.used = self.used.saturating_add(found.len() / PAGE);
        }
        out
    }
    /// Zonder telling van de store: de pagina's van de grens.
    fn directories(
        &mut self,
        prefix: &str,
        limit: usize,
    ) -> core::result::Result<Vec<String>, StoreError> {
        let guess = limit.div_ceil(PAGE);
        self.call(guess, "directories", prefix, |s| {
            s.directories(prefix, limit)
        })
    }
    fn directories_after(
        &mut self,
        prefix: &str,
        after: &str,
        limit: usize,
    ) -> core::result::Result<(Vec<String>, bool), StoreError> {
        self.call(1, "directories_after", prefix, |s| {
            s.directories_after(prefix, after, limit)
        })
    }
    /// Zonder telling van de store: de pagina's van de grens, één tot [`PAGE`].
    fn list_batch(
        &mut self,
        prefix: &str,
        limit: usize,
    ) -> core::result::Result<Batch, StoreError> {
        let guess = limit.div_ceil(PAGE);
        self.call(guess, "list_batch", prefix, |s| s.list_batch(prefix, limit))
    }
}
/// Eén manifest van de generatie zoals de eigenaar het kent.
struct Entry {
    key: String,
    level: u32,
    /// Raw: de sequence. Venster: het begin in seconden.
    order: u64,
    /// Het begin van een venster; nul voor raw.
    start: Time,
    /// Het einde van een venster; van een raw-commit zijn `at`.
    end: Time,
    /// Het manifest zelf: van een eigen publicatie, of opgehaald toen een
    /// venster het nodig had.
    body: Option<Manifest>,
    /// Het manifest is uit de store weg; de delen die er nog staan, volgen.
    hidden: bool,
    /// Het manifest is uit de store gelezen: het staat er, zoals hier. Van
    /// een eigen venster is dat pas waar na de terugleescontrole.
    proven: bool,
}
impl Entry {
    fn rank(&self) -> (u32, u64, Time) {
        (self.level, self.order, self.end)
    }
}
/// De velden van een manifestsleutel; alleen de canonieke vorm telt.
fn parse(prefix: &str, key: &str) -> Option<(u32, u64, Time, Time)> {
    let number = |s: &str| -> Option<u64> {
        (!s.is_empty() && s.len() <= 20 && s.bytes().all(|b| b.is_ascii_digit()))
            .then(|| s.parse().ok())
            .flatten()
    };
    let rest = key.strip_prefix(prefix)?;
    if let Some(name) = rest.strip_prefix("L0/") {
        let (sequence, ns) = name.strip_suffix(".json")?.split_once('-')?;
        let (sequence, ns) = (number(sequence)?, number(ns)?);
        let at = Time::unix(
            i64::try_from(ns / 1_000_000_000).ok()?,
            u32::try_from(ns % 1_000_000_000).ok()?,
        )
        .ok()?;
        let canonical = replication::raw_key(prefix, sequence, at).ok()?;
        return (canonical == key).then_some((0, sequence, Time::ZERO, at));
    }
    let (level, rest) = rest.strip_prefix('L')?.split_once('/')?;
    let (start, end) = rest.strip_suffix("/complete")?.split_once('-')?;
    let level = u32::try_from(number(level)?).ok()?;
    let order = number(start)?;
    let start = Time::unix(i64::try_from(order).ok()?, 0).ok()?;
    let end = Time::unix(i64::try_from(number(end)?).ok()?, 0).ok()?;
    let canonical = compact::window_key(prefix, level, start, end).ok()?;
    (canonical == key).then_some((level, order, start, end))
}
/// Waar de opruiming van de generaties van één database is: wanneer de
/// volgende begint, tot waar de lopende kwam, en tot waar generaties binnen
/// de bewaartermijn op hun snapshot getoetst zijn. Van de eigenaar, over
/// rondes, generaties en invalidaties heen: een opruiming begint hoogstens
/// eens per dag per database.
#[derive(Default)]
pub struct Sweep {
    /// De volgende opruiming; `None`: nu.
    at: Option<Time>,
    /// De prefix van de generatie tot en met waar de lopende kwam.
    cursor: String,
    /// Snapshots die de lopende al toetste.
    checks: usize,
    /// De prefix van de jongste generatie waarvan de snapshot er stond: een
    /// volgende opruiming toetst verder vanaf daar.
    checked: String,
}
/// Wat de eigenaar van zijn generatie in de store weet: elke manifestsleutel
/// die hij las of zelf schreef, en van een deel ook het manifest.
///
/// De eigenaar bezit dit tussen twee rondes; een ronde krijgt het mee op de
/// databaan en geeft het terug (`owner::Maintenance`). Een eigenaar
/// die het kwijt is (een nieuw leven, een overname, een nieuwe generatie)
/// begint leeg en leest de sleutels opnieuw.
///
/// # Invariants
///
/// - `entries` staat op `(niveau, sequence of begin, einde)` en heeft elke
///   sleutel één keer.
/// - Is `listed` waar, dan kent de eigenaar elk venster, en elke raw-commit
///   onder `bound` (zonder `bound`: elke raw-commit die er bij het lezen
///   stond). Wat daarna in de store komt, schreef hij zelf: een late PUT van
///   een vorige houder komt hier nooit in en dus nooit in een venster.
pub struct Known {
    generation: String,
    entries: Vec<Entry>,
    listed: bool,
    /// De sequence en de tijd van de eerste raw-commit die de laatste listing
    /// niet meer meenam: een achterstand wordt van oud naar nieuw gelezen.
    bound: Option<(u64, Time)>,
    /// Sleutels per listing van raw-commits.
    span: usize,
    /// Calls boven [`ROUND_CALLS`] die de volgende rondes terugbetalen.
    debt: usize,
    /// De bevestigde sequence van de eigenaar toen hij de sleutels las: een
    /// raw-commit daarboven die een latere listing toont, is niet van hem.
    tip: u64,
    /// De volgende controle van `current`, de snapshot en de tip; `None`: nu.
    audit_at: Option<Time>,
    /// Waar de opruiming van de generaties is. Van de database, niet van
    /// deze generatie: de eigenaar neemt het mee naar wat hij daarna weet.
    pub sweep: Sweep,
    /// Waar de ronde is, voor de logregel van een fout.
    stage: &'static str,
    /// De laatste fout: de stap, de call, zijn sleutel en wat de store zei.
    failure: String,
}
impl Known {
    /// Een eigenaar die van `generation` nog niets weet.
    pub fn new(generation: &str) -> Result<Self> {
        marker::generation_time(generation)?;
        Ok(Self {
            generation: string(generation)?,
            entries: Vec::new(),
            listed: false,
            bound: None,
            span: PAGE,
            debt: 0,
            tip: u64::MAX,
            audit_at: None,
            sweep: Sweep::default(),
            stage: "maintain",
            failure: String::new(),
        })
    }
    /// De generatie waar deze kennis over gaat.
    pub fn generation(&self) -> &str {
        &self.generation
    }
    /// De stap waar de laatste ronde was (`maintain-list`, `-audit`,
    /// `-merge`, `-prune`, `-generations`), voor de logregel van een fout.
    pub fn stage(&self) -> &'static str {
        self.stage
    }
    /// De laatste mislukte ronde voor de logregel, zonder spaties:
    /// `stap:call:sleutel:wat-de-store-zei`; de stap alleen als geen
    /// store-call mislukte.
    pub fn failed(&self) -> &str {
        if self.failure.is_empty() {
            self.stage
        } else {
            &self.failure
        }
    }
    /// Hoeveel manifesten de eigenaar kent.
    pub fn len(&self) -> usize {
        self.entries.len()
    }
    /// Kent de eigenaar geen enkel manifest?
    pub fn is_empty(&self) -> bool {
        self.entries.is_empty()
    }
    fn insert(&mut self, entry: Entry) -> Result {
        if let Err(at) = self
            .entries
            .binary_search_by(|e| e.rank().cmp(&entry.rank()))
        {
            crate::grow(&mut self.entries, 1, MAX_COMMITS)?;
            self.entries.insert(at, entry);
        }
        Ok(())
    }
    /// De eigenaar publiceerde `manifest` op `key`. Past het er niet meer bij
    /// ([`KNOWN`]), dan is dat [`Error::Limit`] en vergeet de eigenaar alles.
    pub fn published(&mut self, prefix: &str, key: String, manifest: Manifest) -> Result {
        if self.entries.len() >= KNOWN {
            return Err(Error::Limit);
        }
        let (level, order, start, end) = parse(prefix, &key).ok_or(Error::State)?;
        self.insert(Entry {
            key,
            level,
            order,
            start,
            end,
            body: Some(manifest),
            hidden: false,
            proven: true,
        })
    }
    /// Neemt de sleutels van een listing over; raw-commits vanaf `below` niet.
    fn adopt(&mut self, prefix: &str, found: Vec<Object>, below: u64) -> Result {
        for object in found {
            let Some((level, order, start, end)) = parse(prefix, &object.key) else {
                continue;
            };
            // Boven de tip van de eerste listing staat alleen wat de eigenaar
            // zelf publiceerde (dat kent hij al) of een late PUT van een ander.
            if level == 0 && (order >= below || order > self.tip) {
                continue;
            }
            self.insert(Entry {
                key: object.key,
                level,
                order,
                start,
                end,
                body: None,
                hidden: false,
                proven: false,
            })?;
        }
        Ok(())
    }
    /// Haalt het manifest van `i` op als de eigenaar het nog niet heeft.
    fn load<S: Store>(&mut self, round: &mut Round<'_, S>, prefix: &str, i: usize) -> Result {
        let e = self.entries.get_mut(i).ok_or(Error::State)?;
        if e.body.is_some() {
            return Ok(());
        }
        let m = object::read_manifest(round, &e.key, prefix)?;
        let fits = if e.level == 0 {
            m.first == e.order && m.sequence == e.order && m.at == e.end
        } else {
            m.first > 1 && m.start == e.start && m.end == e.end
        };
        if m.level != e.level || !fits {
            return Err(Error::Corrupt);
        }
        e.body = Some(m);
        e.proven = true;
        Ok(())
    }
    /// De sleutels van de generatie, één keer per leven: één LIST als alles
    /// op een pagina past. Anders de vensters per niveau en de oudste
    /// raw-commits, met de rest in latere rondes ([`Known::relist`]).
    ///
    /// Daarna de tip: een raw-commit boven de bevestigde sequence van de
    /// eigenaar is een late PUT van de vorige houder: [`Error::Gap`], en de
    /// eigenaar neemt een verse snapshot. Of de bevestigde zelf er staat,
    /// toetst [`Known::audit`].
    fn list<S: Store>(
        &mut self,
        round: &mut Round<'_, S>,
        prefix: &str,
        task: &Task<'_>,
    ) -> Result {
        // Een eerste listing die opnieuw moet, begint opnieuw: alles wat er
        // staat telt, en de grens van de vorige poging niet.
        (self.tip, self.bound) = (u64::MAX, None);
        let all = round.list_batch(&object::key(prefix, "L")?, self.span)?;
        // Of dit alles is, zegt de store: een pagina mag korter zijn dan
        // gevraagd terwijl er meer staat.
        if !all.more {
            self.adopt(prefix, all.objects, u64::MAX)?;
        } else {
            drop(all);
            for level in 1..=task.schedule.levels.len() {
                let mut name = String::new();
                name.try_reserve_exact(8).map_err(|_| Error::Memory)?;
                write!(&mut name, "L{level}/").map_err(|_| Error::Memory)?;
                let found = round.list(&object::key(prefix, &name)?, MAX_COMMITS)?;
                self.adopt(prefix, found, u64::MAX)?;
            }
            self.relist(round, prefix)?;
        }
        if self.bound.is_some() {
            // De tip ligt voorbij wat gelezen is: het blok van duizend
            // sequences van de bevestigde, en dat van de volgende (waar een
            // late PUT zou staan) als dat een ander is.
            let next = task.sequence.checked_add(1).ok_or(Error::Limit)?;
            if next >= 1_000_000_000_000 {
                return Err(Error::Limit);
            }
            let blocks = [task.sequence / 1000, next / 1000];
            for block in blocks
                .iter()
                .take(if blocks[0] == blocks[1] { 1 } else { 2 })
            {
                let mut name = String::new();
                name.try_reserve_exact(16).map_err(|_| Error::Memory)?;
                write!(&mut name, "L0/{block:09}").map_err(|_| Error::Memory)?;
                let found = round.list(&object::key(prefix, &name)?, MAX_COMMITS)?;
                self.adopt(prefix, found, u64::MAX)?;
            }
        }
        let raws = self.entries.partition_point(|e| e.level == 0);
        let top = raws.checked_sub(1).and_then(|i| self.entries.get(i));
        if top.is_some_and(|e| e.order > task.sequence) {
            return Err(Error::Gap);
        }
        self.tip = task.sequence;
        self.listed = true;
        Ok(())
    }
    /// De oudste raw-commits van de store. Een volle listing is niet alles:
    /// de eigenaar onthoudt waar zij ophield ([`Known::bound`]) en leest
    /// verder als wat hij kent is samengevoegd en weggegooid. Schuift de
    /// grens niet op, dan leest hij de volgende keer meer sleutels.
    fn relist<S: Store>(&mut self, round: &mut Round<'_, S>, prefix: &str) -> Result {
        loop {
            let Batch {
                objects: found,
                more,
            } = round.list_batch(&object::key(prefix, "L0/")?, self.span)?;
            if !more {
                self.bound = None;
                return self.adopt(prefix, found, u64::MAX);
            }
            let last = found.iter().rev().find_map(|o| parse(prefix, &o.key));
            let bound = last.map(|(_, sequence, _, at)| (sequence, at));
            if bound.is_some() && bound != self.bound {
                self.bound = bound;
                return self.adopt(prefix, found, bound.map_or(0, |b| b.0));
            }
            // De grens schoof niet op (een korte pagina, of meer commits in
            // één venster dan er gevraagd werden): meer sleutels, nu als het
            // past, anders de volgende ronde.
            if self.span >= MAX_COMMITS {
                return Err(Error::Limit);
            }
            self.span = (self.span * 2).min(MAX_COMMITS);
            if !round.fits(self.span.div_ceil(PAGE)) {
                return Ok(());
            }
        }
    }
    /// Twee raw-commits op één sequence: het hoogste token wint, dan het
    /// laatste `at` ([`crate::manifest::Layout::new`]). De andere is afval
    /// van een schrijver die zijn lease kwijt was, en blijft staan.
    /// `false`: het budget is op.
    fn untwin<S: Store>(&mut self, round: &mut Round<'_, S>, prefix: &str) -> Result<bool> {
        let mut i = 0;
        while let (Some(a), Some(c)) = (self.entries.get(i), self.entries.get(i + 1)) {
            if c.level != 0 {
                break;
            }
            if a.order != c.order {
                i += 1;
                continue;
            }
            for j in [i, i + 1] {
                if self.entries.get(j).is_some_and(|e| e.body.is_none()) {
                    if !round.fits(1) {
                        return Ok(false);
                    }
                    self.load(round, prefix, j)?;
                }
            }
            let token = |j: usize| {
                let m = self.entries.get(j).and_then(|e| e.body.as_ref());
                m.map(|m| (m.lease, m.at))
            };
            let loser = if token(i) < token(i + 1) { i } else { i + 1 };
            self.entries.remove(loser);
        }
        Ok(true)
    }
    /// Het einde van het nieuwste venster van `level` of grover. Vensters
    /// komen van oud naar nieuw en nieuwe commits vallen na de frontier: wat
    /// daarvóór nog los staat, is afval en geen invoer meer.
    fn newest(&self, level: u32) -> Option<Time> {
        let windows = self.entries.iter().filter(|e| e.level >= level);
        windows.map(|e| e.end).max()
    }
    /// Het oudste gesloten venster dat nog niet bestaat, fijnste niveau
    /// eerst: een grover venster komt pas als alles eronder er staat.
    fn due(&self, schedule: &Schedule, now: Time) -> Result<Option<(u32, Time, Time)>> {
        for level in 1..=schedule.levels.len() as u32 {
            let newest = self.newest(level);
            for e in &self.entries {
                if e.level + 1 != level || e.hidden {
                    continue;
                }
                let (start, end) = schedule.window(level, e.end)?;
                // Voorbij de grens van een listing kunnen nog raw-commits
                // van dit venster staan.
                if end > now
                    || newest.is_some_and(|newest| end <= newest)
                    || self.bound.is_some_and(|(_, at)| end >= at)
                    || (level > 1 && e.start < start)
                {
                    continue;
                }
                return Ok(Some((level, start, end)));
            }
        }
        Ok(None)
    }
    /// Voegt de gesloten vensters samen, oudste eerst. `false`: het budget is
    /// op en de volgende ronde gaat verder.
    fn merge<B: Storage, S: Store, F: Fence<B, S>>(
        &mut self,
        b: &mut B,
        round: &mut Round<'_, S>,
        prefix: &str,
        task: &Task<'_>,
        fence: &mut F,
        report: &mut Report,
    ) -> Result<bool> {
        if !self.untwin(round, prefix)? {
            return Ok(false);
        }
        while let Some((level, start, end)) = self.due(task.schedule, task.now)? {
            let inside = |e: &Entry| {
                e.level + 1 == level
                    && !e.hidden
                    && if level == 1 {
                        e.end > start && e.end <= end
                    } else {
                        e.start >= start && e.end <= end
                    }
            };
            if level == 1 {
                // Een raw-commit op of onder de sequence van het nieuwste
                // venster is al gedekt: afval met een scheve klok, geen invoer.
                let raws = self.entries.partition_point(|e| e.level == 0);
                let fine = self.entries.partition_point(|e| e.level <= 1);
                if let Some(newest) = fine.checked_sub(1).filter(|w| *w >= raws) {
                    if !round.fits(1) {
                        return Ok(false);
                    }
                    self.load(round, prefix, newest)?;
                    let covered = self.entries.get(newest).and_then(|e| e.body.as_ref());
                    let covered = covered.map_or(0, |m| m.sequence);
                    let known = self.entries.len();
                    self.entries.retain(|e| !(inside(e) && e.order <= covered));
                    if self.entries.len() != known {
                        continue;
                    }
                }
            }
            for i in 0..self.entries.len() {
                if self
                    .entries
                    .get(i)
                    .is_some_and(|e| inside(e) && e.body.is_none())
                {
                    if !round.fits(1) {
                        return Ok(false);
                    }
                    self.load(round, prefix, i)?;
                }
            }
            let mut inputs: Vec<&Manifest> = Vec::new();
            for e in self.entries.iter().filter(|e| inside(e)) {
                reserve(&mut inputs, 1)?;
                inputs.push(e.body.as_ref().ok_or(Error::State)?);
            }
            inputs.sort_unstable_by_key(|m| m.first);
            // Elk brondeel één of twee keer (`compact::merge_sealed`), een
            // uitvoersegment, het venster en zijn terugleescontrole.
            let parts = inputs.iter().map(|m| m.parts.len()).sum::<usize>();
            let bytes = inputs
                .iter()
                .flat_map(|m| &m.parts)
                .map(|p| p.size)
                .sum::<u64>();
            let reads = if bytes <= task.budget.segment_bytes as u64 {
                1
            } else {
                2
            };
            let alone = round.used == 0 && round.allowed == ROUND_CALLS;
            if !round.fits(parts * reads + 3) && !alone {
                return Ok(false);
            }
            let merged = compact::merge_sealed(
                b,
                round,
                task.namespace,
                &self.generation,
                task.sealed_at,
                Window {
                    level,
                    start,
                    end,
                    page_limit: task.budget.pages,
                    segment_bytes: task.budget.segment_bytes,
                },
                &inputs,
                fence.token(),
                &mut |b| fence.write(b),
            );
            // Een compactie kan lang duren: vóór de volgende DELETE de lease
            // opnieuw in de store.
            round.leased = false;
            let manifest = match merged {
                // Er staat al een ander venster op deze sleutel: wat de
                // eigenaar weet, klopt niet met de store. Niets overschreven;
                // hij vergeet alles en leest de sleutels opnieuw.
                Err(Error::State) => {
                    self.entries.clear();
                    self.listed = false;
                    return Err(Error::State);
                }
                merged => merged?,
            };
            self.insert(Entry {
                key: compact::window_key(prefix, level, start, end)?,
                level,
                order: start.seconds() as u64,
                start,
                end,
                body: Some(manifest),
                hidden: false,
                proven: false,
            })?;
            report.merged += 1;
        }
        Ok(true)
    }
    /// Is `e` voorbij zijn bewaartermijn? Het grofste niveau leeft met zijn
    /// generatie mee.
    fn expired(e: &Entry, schedule: &Schedule, now: Time) -> Result<bool> {
        let keep = match schedule.levels.get(e.level as usize) {
            None => return Ok(false),
            Some(_) if e.level == 0 => schedule.levels.first().map(|l| l.window),
            Some(_) => schedule.levels.get(e.level as usize - 1).map(|l| l.keep),
        };
        let keep = keep.ok_or(Error::State)? as i64;
        Ok(e.end < Time::unix(now.seconds() - keep, now.nanos())?)
    }
    /// Het venster een niveau grover dat `i` in de tijd omvat. Een raw-commit
    /// van vóór het nieuwste venster die in geen venster valt (afval van een
    /// andere schrijver op een sequence van de eigenaar), krijgt het venster
    /// dat er in de tijd het dichtst bij ligt: [`Known::prune`] zoekt van
    /// daaruit het venster dat zijn sequence dekt.
    /// `newest` is [`Known::newest`] van niveau 1, één keer per doorloop
    /// berekend; de vensters van één niveau staan op tijd, dus dit zoekt
    /// binair.
    fn replacement(&self, i: usize, newest: Option<Time>) -> Option<usize> {
        let e = self.entries.get(i)?;
        let from = self.entries.partition_point(|r| r.level <= e.level);
        let to = self.entries.partition_point(|r| r.level <= e.level + 1);
        let level = self.entries.get(from..to)?;
        let at = level.partition_point(|r| r.end < e.end);
        let holds = |r: &Entry| {
            if e.level == 0 {
                r.start < e.end
            } else {
                r.start <= e.start
            }
        };
        let stray = e.level == 0 && newest.is_some_and(|newest| e.end <= newest);
        let found = match level.get(at) {
            Some(r) if holds(r) || stray => at,
            None if stray => level.len().checked_sub(1)?,
            _ => return None,
        };
        level.get(found).filter(|r| !r.hidden).map(|_| from + found)
    }
    /// Het venster van hetzelfde niveau naast `r`, ouder of nieuwer.
    fn beside(&self, r: usize, older: bool) -> Option<usize> {
        let level = self.entries.get(r)?.level;
        let next = if older { r.checked_sub(1)? } else { r + 1 };
        let e = self.entries.get(next)?;
        (e.level == level && !e.hidden).then_some(next)
    }
    /// Gooit weg wat voorbij zijn bewaartermijn is en door een teruggelezen
    /// grover venster in sequences gedekt wordt: eerst het manifest (de
    /// zichtbaarheid), dan zijn delen. Een manifest waarvan de delen niet in
    /// het budget pasten, blijft verborgen staan tot de volgende ronde. Wat
    /// geen venster dekt, vergeet de eigenaar: het blijft als afval in de
    /// store en kost geen ronde meer. `false`: het budget is op.
    fn prune<B: Storage, S: Store, F: Fence<B, S>>(
        &mut self,
        b: &mut B,
        round: &mut Round<'_, S>,
        prefix: &str,
        task: &Task<'_>,
        fence: &mut F,
        report: &mut Report,
    ) -> Result<bool> {
        let newest = self.newest(1);
        let mut i = 0;
        'entries: while let Some(e) = self.entries.get(i) {
            if !e.hidden {
                let Some(mut r) = Self::expired(e, task.schedule, task.now)?
                    .then(|| self.replacement(i, newest))
                    .flatten()
                else {
                    i += 1;
                    continue;
                };
                let raw = e.level == 0;
                let mut walked = None;
                loop {
                    // Het oude manifest, de vervanger, de lease en de DELETE.
                    if !round.fits(4) {
                        return Ok(false);
                    }
                    self.load(round, prefix, i)?;
                    self.load(round, prefix, r)?;
                    let body = |j: usize| self.entries.get(j).and_then(|e| e.body.as_ref());
                    let (old, new) = (body(i).ok_or(Error::State)?, body(r).ok_or(Error::State)?);
                    if new.first <= old.first && new.sequence >= old.sequence {
                        // Een eigen venster één keer terug uit de store.
                        if self.entries.get(r).is_some_and(|e| !e.proven) {
                            self.read_back(round, prefix, r)?;
                        }
                        break;
                    }
                    // Dit venster dekt de sequence niet: het venster ernaast,
                    // de kant op waar zij ligt. Keert de richting om, of is
                    // er geen, dan dekt geen venster haar.
                    let older = new.first > old.first;
                    let next = self.beside(r, older).filter(|_| raw);
                    match next.filter(|_| walked.is_none_or(|was| was == older)) {
                        Some(next) => (r, walked) = (next, Some(older)),
                        None => {
                            self.entries.remove(i);
                            continue 'entries;
                        }
                    }
                }
                round.confirm(b, fence)?;
                let e = self.entries.get_mut(i).ok_or(Error::State)?;
                round.delete(&e.key)?;
                e.hidden = true;
                report.pruned += 1;
            }
            // Geen twee manifesten delen een deel: elke capture en elke
            // compactie schrijft onder een eigen pogingprefix.
            loop {
                let part = self.entries.get_mut(i).and_then(|e| e.body.as_mut());
                let Some(part) = part.and_then(|m| m.parts.pop()) else {
                    break;
                };
                let gone = if round.fits(2) {
                    round
                        .confirm(b, fence)
                        .and_then(|()| Ok(round.delete(&part.key)?))
                        .map(|()| true)
                } else {
                    Ok(false)
                };
                if gone != Ok(true) {
                    // Dit deel staat er nog: de volgende ronde gaat hier verder.
                    let parts = self.entries.get_mut(i).and_then(|e| e.body.as_mut());
                    parts.ok_or(Error::State)?.parts.push(part);
                    return gone;
                }
            }
            self.entries.remove(i);
        }
        Ok(true)
    }
    /// Leest de vervanger `r` terug uit de store vóór er iets om hem
    /// verdwijnt: alleen een manifest in het geheugen is geen bewijs dat zijn
    /// PUT geland is.
    fn read_back<S: Store>(&mut self, round: &mut Round<'_, S>, prefix: &str, r: usize) -> Result {
        let e = self.entries.get_mut(r).ok_or(Error::State)?;
        let Some(known) = e.body.take() else {
            return self.load(round, prefix, r);
        };
        let actual = object::read_manifest(round, &e.key, prefix);
        let same = actual.as_ref().is_ok_and(|m| *m == known);
        e.body = Some(known);
        e.proven = same;
        match actual {
            Ok(_) if same => Ok(()),
            Ok(_) => Err(Error::Corrupt),
            Err(e) => Err(e),
        }
    }
    /// Wat een herstel als eerste leest, eens per [`AUDIT_SECONDS`]:
    /// `current` wijst naar deze generatie, haar snapshot is leesbaar, en het
    /// manifest dat op de bevestigde sequence eindigt, staat er. Zo niet,
    /// dan [`Error::Corrupt`] of [`Error::Gap`] en neemt de eigenaar een
    /// verse snapshot. `false`: geen ruimte meer in deze ronde.
    fn audit<B: Storage, S: Store, F: Fence<B, S>>(
        &mut self,
        b: &mut B,
        round: &mut Round<'_, S>,
        prefix: &str,
        task: &Task<'_>,
        fence: &mut F,
    ) -> Result<bool> {
        if !round.fits(AUDIT_CALLS) {
            return Ok(false);
        }
        self.current(b, round, task.namespace, fence)?;
        let snapshot = object::read_manifest(round, &object::key(prefix, "snapshot")?, prefix)?;
        if snapshot.level != 0 || snapshot.first != 1 || snapshot.sequence != 1 {
            return Err(Error::Corrupt);
        }
        if task.sequence > 1 {
            // De tip zelf, of als hij is uitgedund het nieuwste venster van
            // het fijnste niveau dat er nog is: dat eindigt op hem.
            let seen = |e: &&Entry| !e.hidden;
            let raws = self.entries.partition_point(|e| e.level == 0);
            let tip = self.entries.get(..raws).and_then(|raws| {
                raws.iter()
                    .rposition(|e| !e.hidden && e.order == task.sequence)
            });
            let tip = match tip {
                Some(tip) => tip,
                None => {
                    let windows = self.entries.get(raws..).ok_or(Error::State)?;
                    let level = windows.iter().find(seen).ok_or(Error::Gap)?.level;
                    let newest = windows.iter().rposition(|e| !e.hidden && e.level == level);
                    raws + newest.ok_or(Error::Gap)?
                }
            };
            self.read_back(round, prefix, tip)?;
            let covers = self.entries.get(tip).and_then(|e| e.body.as_ref());
            if covers.map(|m| m.sequence) != Some(task.sequence) {
                return Err(Error::Gap);
            }
        }
        let wait = match self.audit_at {
            None => AUDIT_SOON_SECONDS,
            Some(_) => AUDIT_SECONDS,
        };
        self.audit_at = later(task.now, wait);
        Ok(true)
    }
    /// `current` wijst naar de generatie van de eigenaar. Wijst hij ergens
    /// anders heen, dan is dat alleen goed te maken als de snapshot van die
    /// andere generatie een lager token heeft dan deze schrijver: dan zette
    /// een oude schrijver hem nog, na de overname (zijn generatievernieuwing
    /// was onderweg), en deze ronde zet hem terug. Anders [`Error::State`]:
    /// geen bewijs, niets aangeraakt.
    fn current<B: Storage, S: Store, F: Fence<B, S>>(
        &self,
        b: &mut B,
        round: &mut Round<'_, S>,
        namespace: &str,
        fence: &mut F,
    ) -> Result {
        let keep = self.generation.as_str();
        let pointer = object::key(namespace, "/current")?;
        let current = object::committed(round, &pointer, 255)?;
        let current = core::str::from_utf8(&current)
            .map_err(|_| Error::Corrupt)?
            .trim();
        if current != keep {
            // Onleesbaar of zonder token: geen bewijs, dus niets aanraken.
            let lease = replication::generation_prefix(namespace, current)
                .and_then(|prefix| {
                    object::read_manifest(round, &object::key(&prefix, "snapshot")?, &prefix)
                })
                .map_or(0, |m| m.lease);
            if lease == 0 || lease >= fence.token() {
                return Err(Error::State);
            }
            round.confirm(b, fence)?;
            round.put(&pointer, keep.as_bytes())?;
        }
        Ok(())
    }
    fn audit_due(&self, now: Time) -> bool {
        self.audit_at.is_none_or(|at| now >= at)
    }
    fn sweep_due(&self, now: Time) -> bool {
        self.sweep.at.is_none_or(|at| now >= at)
    }
    /// Heeft een ronde nu iets te doen? Zonder I/O: een database in rust
    /// kost geen store-call en geen job.
    pub fn wants(&self, schedule: &Schedule, now: Time) -> Result<bool> {
        if !self.listed
            || self.bound.is_some()
            || self.debt > 0
            || self.audit_due(now)
            || self.sweep_due(now)
            || self.due(schedule, now)?.is_some()
        {
            return Ok(true);
        }
        let newest = self.newest(1);
        for (i, e) in self.entries.iter().enumerate() {
            let covered = || self.replacement(i, newest).is_some();
            if e.hidden || (Self::expired(e, schedule, now)? && covered()) {
                return Ok(true);
            }
        }
        Ok(false)
    }
    /// Eén onderhoudsronde binnen [`ROUND_CALLS`]: de sleutels lezen als de
    /// eigenaar ze nog niet kent, eens per uur de controle van `current`, de
    /// snapshot en de tip ([`AUDIT_SECONDS`]), gesloten vensters samenvoegen,
    /// uitdunnen, en eens per dag de verlopen generaties. Geeft de meetlat en het aantal
    /// objecten dat uit verlopen generaties verdween.
    ///
    /// Een fout stopt de ronde; wat zij tot dan toe deed, blijft in `self`
    /// staan en de volgende ronde gaat daar verder.
    ///
    /// De eigenaar heeft `sealed_at` duurzaam vastgelegd en publiceert pas
    /// weer na deze ronde. [`Fence`] toetst vóór elke PUT en DELETE het
    /// schrijfrecht en bevestigt vóór de eerste DELETE de lease in de store.
    pub fn round<B: Storage, S: Store, F: Fence<B, S>>(
        &mut self,
        b: &mut B,
        store: &mut S,
        task: &Task<'_>,
        fence: &mut F,
    ) -> Result<(Report, usize)> {
        // Elk verstreken venster eindigt op een hele seconde, uiterlijk `now`.
        if task.now.seconds() < 1_577_836_800 || task.sealed_at.seconds() < task.now.seconds() {
            return Err(Error::State);
        }
        let prefix = replication::generation_prefix(task.namespace, &self.generation)?;
        let mut round = Round {
            store,
            used: 0,
            allowed: ROUND_CALLS.saturating_sub(self.debt),
            leased: false,
            failed: ("", String::new(), None),
        };
        let out = self.work(b, &mut round, &prefix, task, fence);
        self.debt = (self.debt + round.used).saturating_sub(ROUND_CALLS);
        self.failure.clear();
        match out {
            Ok(_) => self.stage = "maintain",
            // Voor de logregel: welke call, op welke sleutel, en wat de
            // store erover zei.
            Err(Error::Object(_)) => {
                let (call, key, detail) = &round.failed;
                let detail = detail.as_deref().unwrap_or("");
                // Past het niet in het geheugen, dan blijft de stap over.
                if write!(self.failure, "{}:{call}:{key}:{detail}", self.stage).is_err() {
                    self.failure.clear();
                }
                // Eén woord voor de logregel, en niet langer dan een regel.
                let line = self.failure.trim_end_matches(':').chars();
                let line = line.filter(|c| !c.is_control()).take(FAILURE_CHARS);
                self.failure = line.map(|c| if c == ' ' { '_' } else { c }).collect();
            }
            Err(_) => {}
        }
        out
    }
    fn work<B: Storage, S: Store, F: Fence<B, S>>(
        &mut self,
        b: &mut B,
        round: &mut Round<'_, S>,
        prefix: &str,
        task: &Task<'_>,
        fence: &mut F,
    ) -> Result<(Report, usize)> {
        let mut report = Report::default();
        if round.allowed == 0 {
            return Ok((report, 0));
        }
        if !self.listed {
            self.stage = "maintain-list";
            self.list(round, prefix, task)?;
        }
        let mut unproven = false;
        if self.audit_due(task.now) {
            self.stage = "maintain-audit";
            match self.audit(b, round, prefix, task, fence) {
                Ok(true) => {}
                Ok(false) => return Ok((report, 0)),
                // Een `current` die naar een ander wijst zonder bewijs dat
                // hij terug mag: de fout van deze ronde, over een uur
                // opnieuw. Samenvoegen en uitdunnen gaan door; alleen de
                // generaties blijven staan zolang niet vaststaat welke de
                // onze is.
                Err(Error::State) => {
                    self.audit_at = later(task.now, AUDIT_SECONDS);
                    self.sweep.at = self.sweep.at.max(self.audit_at);
                    unproven = true;
                }
                Err(e) => return Err(e),
            }
        }
        self.stage = "maintain-merge";
        let mut expired = 0;
        if self.merge(b, round, prefix, task, fence, &mut report)? {
            self.stage = "maintain-prune";
            if !self.prune(b, round, prefix, task, fence, &mut report)? {
                // Het budget is op.
            } else if self.bound.is_some() {
                // Wat de eigenaar kende, is klaar: de volgende raw-commits.
                self.stage = "maintain-list";
                if round.fits(self.span.div_ceil(PAGE)) {
                    self.relist(round, prefix)?;
                }
            } else if self.sweep_due(task.now) {
                self.stage = "maintain-generations";
                let swept = self.sweep(b, round, task, fence);
                // De store antwoordde even niet: de volgende ronde gaat
                // verder waar deze was, op de gewone backoff. Elke andere
                // fout is van vandaag: morgen opnieuw, van voren af aan,
                // zonder het samenvoegen en uitdunnen op te houden.
                if !matches!(swept, Ok(_) | Err(Error::Object(StoreError::Transport))) {
                    self.sweep.at = later(task.now, SWEEP_SECONDS);
                    self.sweep.cursor.clear();
                    self.sweep.checks = 0;
                }
                expired = swept?;
            }
        }
        if unproven {
            self.stage = "maintain-audit";
            return Err(Error::State);
        }
        Ok((report, expired))
    }
    /// Verwijdert verlopen generaties in volgorde snapshot -> manifesten ->
    /// data, van oud naar nieuw, een pagina generaties per keer en binnen
    /// het budget van de ronde; wat niet past, gaat de volgende ronde verder
    /// bij de generatie waar deze ophield, hoeveel het er ook zijn. Iedere
    /// fout stopt vóór verdere dependencies verdwijnen. De generatie van de
    /// eigenaar blijft altijd, en alles binnen de bewaartermijn.
    ///
    /// Een generatie zonder snapshot die ouder is dan een dag, is een
    /// afgebroken poging en gaat ook weg. Die controle kost een call per
    /// generatie: hoogstens [`SWEEP_CHECKS`] per dag, de oudste eerst na de
    /// jongste die al een snapshot bleek te hebben.
    fn sweep<B: Storage, S: Store, F: Fence<B, S>>(
        &mut self,
        b: &mut B,
        round: &mut Round<'_, S>,
        task: &Task<'_>,
        fence: &mut F,
    ) -> Result<usize> {
        let (namespace, now, retention) = (task.namespace, task.now, task.retention);
        if now.seconds() < 1_577_836_800 || retention == 0 || retention > i64::MAX as u64 {
            return Err(Error::State);
        }
        let prefix = object::key(namespace, "/generations/")?;
        let mut removed = 0;
        // De pagina, een snapshotcontrole, de leasecontrole en één DELETE.
        while round.fits(4) {
            let (mut generations, more) =
                round.directories_after(&prefix, &self.sweep.cursor, PAGE)?;
            // Leeg is pas leeg als de store dat zegt.
            if generations.is_empty() && more {
                round.fail("directories_after", &prefix);
                return Err(Error::Object(StoreError::Transport));
            }
            generations.sort_unstable();
            generations.dedup();
            // Een store die niet verder leest dan gevraagd, zou elke dag
            // dezelfde pagina geven: luid, niet stil klaar.
            if generations
                .first()
                .is_some_and(|first| first.as_str() <= self.sweep.cursor.as_str())
            {
                round.fail("directories_after", &prefix);
                round.failed.2 = string("the listing did not advance past its start-after").ok();
                return Err(Error::Object(StoreError::Limit));
            }
            for generation in generations {
                let id = generation
                    .strip_prefix(&prefix)
                    .and_then(|s| s.strip_suffix('/'))
                    .ok_or(Error::Corrupt)?;
                if id.is_empty() || id.contains('/') || generation.len() > 1024 {
                    return Err(Error::Corrupt);
                }
                let age = marker::generation_time(id)
                    .map(|created| now.seconds().saturating_sub(created.seconds()));
                // Verlopen: weg, met de snapshot voorop. Binnen de termijn
                // alleen zonder snapshot (dan is er ook geen te verwijderen).
                let (mut gone, mut complete) = (false, true);
                if let (Ok(age), false) = (age, id == self.generation) {
                    // Wat hierna komt, is jonger: niets meer te doen.
                    if age <= 86400 && age <= retention as i64 {
                        return self.swept(now, removed);
                    }
                    gone = age > retention as i64;
                    if !gone && generation.as_str() > self.sweep.checked.as_str() {
                        if self.sweep.checks >= SWEEP_CHECKS {
                            return self.swept(now, removed);
                        }
                        if !round.fits(3) {
                            return Ok(removed);
                        }
                        let snapshot = object::key(&generation, "snapshot")?;
                        let found = round.list_batch(&snapshot, 1)?;
                        // Een lege pagina met "er is meer" zegt niets over de snapshot.
                        if found.objects.is_empty() && found.more {
                            return Err(Error::Object(StoreError::Transport));
                        }
                        self.sweep.checks += 1;
                        gone = found.objects.is_empty();
                        complete = !gone;
                        // Een snapshot blijft tot de generatie verloopt: deze
                        // hoeft niet opnieuw. Een afgebroken poging wel, tot
                        // zij helemaal weg is.
                        if complete {
                            self.sweep.checked.clear();
                            self.sweep
                                .checked
                                .try_reserve(generation.len())
                                .map_err(|_| Error::Memory)?;
                            self.sweep.checked.push_str(&generation);
                        }
                    }
                }
                if gone {
                    // Remove the restoration entry point first, then manifests, then data:
                    // the snapshot by its key, the rest in the order of the
                    // listing (`L…` before `data/`). Failed metadata deletion
                    // must never remove its dependencies.
                    if !round.fits(3) {
                        return Ok(removed);
                    }
                    if complete {
                        round.confirm(b, fence)?;
                        round.delete(&object::key(&generation, "snapshot")?)?;
                        removed += 1;
                    }
                    loop {
                        // De listing, de leasecontrole en ten minste één DELETE.
                        if !round.fits(3) {
                            return Ok(removed);
                        }
                        let room = (round.left() - 2).min(PAGE);
                        let batch = round.list_batch(&generation, room)?;
                        // Leeg is pas leeg als de store dat zegt.
                        if batch.objects.is_empty() && batch.more {
                            return Err(Error::Object(StoreError::Transport));
                        }
                        if batch.objects.len() > room {
                            return Err(Error::Limit);
                        }
                        for entry in batch.objects {
                            if entry.key.len() > 1024 || !entry.key.starts_with(&generation) {
                                return Err(Error::Corrupt);
                            }
                            round.confirm(b, fence)?;
                            round.delete(&entry.key)?;
                            removed += 1;
                        }
                        if !batch.more {
                            break;
                        }
                    }
                }
                self.sweep.cursor.clear();
                self.sweep
                    .cursor
                    .try_reserve(generation.len())
                    .map_err(|_| Error::Memory)?;
                self.sweep.cursor.push_str(&generation);
            }
            if !more {
                return self.swept(now, removed);
            }
        }
        Ok(removed)
    }
    /// De ronde langs de generaties is af: morgen weer, van voren af aan.
    fn swept(&mut self, now: Time, removed: usize) -> Result<usize> {
        self.sweep.cursor.clear();
        self.sweep.checks = 0;
        self.sweep.at = later(now, SWEEP_SECONDS);
        Ok(removed)
    }
}
/// `seconds` na `now`; zonder geldig tijdstip meteen.
fn later(now: Time, seconds: i64) -> Option<Time> {
    Time::unix(now.seconds().saturating_add(seconds), 0).ok()
}
