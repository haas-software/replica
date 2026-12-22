//! Het ene herstel: de committed bytes in stappen naar een scratchbestand,
//! dan verificatie, dan dat bestand met een rename op de plaats van de
//! bestemming, onder een duurzame intentie.
//!
//! De pagina's gaan altijd naar scratch (`.replica-restore-data`); de
//! bestemming verandert pas in [`Verified::install`], als het herstelde
//! bestand compleet en gecontroleerd is. Een compleet lokaal bestand blijft tot dan
//! staan, en een bestand dat er niet was, bestaat tot dan niet. Er is één
//! weg, geen tweede voor "er stond toch niets".
//!
//! Een ronde telt pas als haar commit terugkwam. Een fout van de store komt
//! vóór de eerste write: dezelfde call doet de ronde opnieuw en wat er stond,
//! blijft. Na een fout van de lokale opslag is het scratchbestand niets meer
//! waard: een mislukte `sync` mag bytes als geschreven merken die er na een
//! stroomuitval niet zijn, terwijl elke read ze nog laat zien. Het herstel
//! blijft dan bij die fout; een volgend begint op een vers bestand
//! ([`Restore::begin`]).
//!
//! De installatie is een rename onder de intentie (`.replica-restoring`):
//! [`Storage::rename`] vervangt de bestemming in één stap door het
//! scratchbestand, ook over een stroomuitval heen. Een herstel wordt lokaal
//! dus één keer geschreven, en de bestemming is op elk moment de oude
//! database of de herstelde, nooit een halve. De intentie blijft nodig voor
//! wat ernaast ligt: de oude marker en het oude journal gaan vóór de rename
//! weg en de nieuwe marker komt erna; een crash daartussen laat de intentie
//! staan, en het bestand telt dan niet als compleet.
use crate::{
    Error, Result,
    coverage::Pages,
    local::{self, File, Name},
    manifest::{Layout, Manifest, Part},
    object::{self, Store},
    reserve,
    segment::Segment,
    time::Time,
};
use alloc::vec::Vec;
use replica_sqlite::{Storage, compress::Kept};
/// De intentie naast de bestemming: zolang zij er staat, is de bestemming
/// niet compleet.
pub const INTENT: &str = ".replica-restoring";
/// Het scratchbestand naast de bestemming.
pub const SCRATCH: &str = ".replica-restore-data";
/// Het bewezen herstelpunt; de lokale Replica-marker kan hierop worden bijgewerkt.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Restored {
    /// Laatste aaneengesloten sequence.
    pub sequence: u64,
    /// Laatste transactietijd.
    pub at: Time,
    /// Definitieve databasegrootte.
    pub size: u64,
    /// SQLite-paginamaten.
    pub page_size: u32,
    /// Gedownloade segmentbytes.
    pub bytes: u64,
}
/// Een herstel onderweg: de delen van een herstelplan in rondes van
/// gelijktijdige GETs naar het doelbestand, één ronde per [`Restore::step`].
/// De aanroeper is de exclusieve eigenaar van de bestemming; SQLite heeft
/// haar niet open. Tussen twee stappen staat alles hier: een host draait de
/// stappen waar hij wil (een job, een open-pad), buiten een verzoek.
pub struct Restore {
    destination: Name,
    /// Waar de pagina's heen gaan: het scratchbestand naast de bestemming.
    target: Name,
    at: Option<Time>,
    page_limit: u32,
    /// Het volgende deel: manifest in het plan, deel daarin.
    next: (usize, usize),
    shipped: Pages,
    result: Restored,
    progress: Progress,
    /// De fout van de opslag waar het bij blijft.
    failed: Option<Error>,
    /// De paginakaart van `target` tussen twee rondes (het handvat gaat elke
    /// ronde dicht): anders leest elke `open` haar terug, met de laatste ronde.
    _map: Option<Kept>,
}
/// Hoe ver een [`Restore`] is.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub struct Progress {
    /// Segmentbytes toegepast, en alle van het plan.
    pub bytes: u64,
    /// Alle segmentbytes van het plan.
    pub total: u64,
    /// Delen toegepast.
    pub parts: u64,
    /// Rondes van GETs.
    pub rounds: u64,
    /// Pagina's die gecomprimeerd uit het segment zo het bestand in gingen, en
    /// pagina's die uitgepakt geschreven zijn; ook die van een ronde die later
    /// mislukte.
    pub straight: u64,
    /// Zie [`Progress::straight`].
    pub repacked: u64,
    /// Milliseconden gewacht op de store (monotone klok van de opslag).
    pub waited_ms: u64,
}
impl Restore {
    /// Begint het herstel van `destination` uit `layout` (tot `at`), naar het
    /// scratchbestand ernaast. De bestemming blijft onaangeroerd. Wat er onder
    /// de scratchnaam lag, gaat weg zonder het te openen: een stroomuitval
    /// midden in de eerste commit laat een bestand achter dat geen enkele
    /// `open` nog leest.
    pub fn begin<B: Storage>(
        b: &mut B,
        layout: &Layout,
        at: Option<Time>,
        destination: Name,
        page_limit: u32,
    ) -> Result<Self> {
        let total = layout
            .plan(at)?
            .iter()
            .flat_map(|m| m.parts.iter())
            .try_fold(0_u64, |n, p| n.checked_add(p.size).ok_or(Error::Limit))?;
        let target = destination.suffix(SCRATCH)?;
        if b.exists(target.cstr()?)? {
            b.remove(target.cstr()?, true)?;
        }
        File::open(b, &target, true)?.close()?;
        Ok(Self {
            destination,
            target,
            at,
            page_limit,
            next: (0, 0),
            shipped: Pages::new(page_limit),
            result: Restored {
                sequence: 0,
                at: Time::ZERO,
                size: 0,
                page_size: 0,
                bytes: 0,
            },
            progress: Progress {
                total,
                ..Progress::default()
            },
            failed: None,
            _map: None,
        })
    }
    /// Hoe ver het herstel is.
    pub fn progress(&self) -> Progress {
        self.progress
    }
    /// Eén ronde: hoogstens `streams` delen tegelijk ophalen (binnen
    /// [`Store::parallel`]), ze allemaal toetsen, en dan pas hun pagina's op
    /// planvolgorde in het doel schrijven. `false`: elk deel is toegepast; dan
    /// volgt [`Restore::finish`]. Na een fout van de store telt geen enkel deel
    /// van deze ronde: dezelfde call doet haar opnieuw en wat eerdere rondes
    /// toepasten, blijft. Na een fout van de opslag geeft elke call die fout,
    /// en doet verder niets (zie de moduledocs).
    pub fn step<B: Storage, S: Store>(
        &mut self,
        b: &mut B,
        store: &mut S,
        layout: &Layout,
        streams: usize,
    ) -> Result<bool> {
        if let Some(e) = self.failed {
            return Err(e);
        }
        let plan = layout.plan(self.at)?;
        let parallel = store.parallel();
        let width = streams.min(parallel.requests).max(1);
        let mut parts: Vec<&Part> = Vec::new();
        let mut keys = Vec::new();
        let mut bytes = 0_u64;
        let (mut m, mut p) = self.next;
        while keys.len() < width {
            let Some(manifest) = plan.get(m) else { break };
            let Some(part) = manifest.parts.get(p) else {
                (m, p) = (m + 1, 0);
                continue;
            };
            if !keys.is_empty() && bytes.saturating_add(part.size) > parallel.bytes {
                break;
            }
            bytes = bytes.saturating_add(part.size);
            reserve(&mut parts, 1)?;
            reserve(&mut keys, 1)?;
            parts.push(part);
            keys.push((
                part.key.as_str(),
                usize::try_from(part.size).map_err(|_| Error::Limit)?,
            ));
            p += 1;
        }
        let mut bodies = Vec::new();
        if !keys.is_empty() {
            let began = b.monotonic_millis()?;
            let replies = store.get_all(&keys)?;
            let waited = b.monotonic_millis()?.saturating_sub(began);
            self.progress.waited_ms = self.progress.waited_ms.saturating_add(waited);
            self.progress.rounds += 1;
            if replies.len() != keys.len() {
                return Err(Error::State);
            }
            reserve(&mut bodies, replies.len())?;
            for (&(key, limit), reply) in keys.iter().zip(replies) {
                bodies.push(object::settle(store, key, limit, reply)?);
            }
        }
        // Elk deel getoetst vóór de eerste write: een fout van de store valt
        // nooit midden in een ronde.
        let mut segments = Vec::new();
        reserve(&mut segments, parts.len())?;
        for (part, body) in parts.iter().zip(&bodies) {
            // Twee hashes over het hele deel (4 MiB): de core tussendoor terug.
            segments.push(part.read_with(body, &mut || Ok(b.cooperate()?))?);
        }
        if let Err(e) = self.write(b, &plan, &segments) {
            self.failed = Some(e);
            return Err(e);
        }
        Ok(plan.get(self.next.0).is_some())
    }
    /// Schrijft de delen vanaf `next` in het doel, in één commit.
    fn write<B: Storage>(
        &mut self,
        b: &mut B,
        plan: &[&Manifest],
        segments: &[Segment<'_>],
    ) -> Result {
        let mut file = File::open(b, &self.target, false)?;
        self._map = file.keep();
        self.enter(&mut file, plan)?;
        let mut page = Vec::new();
        for segment in segments {
            self.apply(&mut file, plan, segment, &mut page)?;
            self.enter(&mut file, plan)?;
        }
        file.close()
    }
    /// Aan het begin van een manifest: krimp/groei mag oude baselinepagina's
    /// niet doen herleven. Voorbij een manifest zonder (verdere) delen: zijn
    /// sequence en tijd gelden.
    fn enter<B: Storage>(&mut self, file: &mut File<'_, B>, plan: &[&Manifest]) -> Result {
        while let Some(m) = plan.get(self.next.0) {
            if self.next.1 == 0 {
                if m.min_size > u64::from(self.page_limit) * 65536 {
                    return Err(Error::Limit);
                }
                // Een leeg bestand blijft leeg tot de eerste pagina: een
                // container neemt de paginamaat uit de SQLite-kop daarin over.
                if self.result.page_size != 0 {
                    file.truncate(m.min_size)?;
                }
            }
            if self.next.1 < m.parts.len() {
                break;
            }
            self.result.sequence = m.sequence;
            self.result.at = m.at;
            self.next = (self.next.0 + 1, 0);
        }
        Ok(())
    }
    /// De pagina's van het deel op `next` in het doel.
    fn apply<B: Storage>(
        &mut self,
        file: &mut File<'_, B>,
        plan: &[&Manifest],
        seg: &Segment<'_>,
        page: &mut Vec<u8>,
    ) -> Result {
        let m = plan.get(self.next.0).ok_or(Error::State)?;
        let part = m.parts.get(self.next.1).ok_or(Error::State)?;
        let size = seg.page_size();
        if seg.database_size() / u64::from(size) > u64::from(self.page_limit) {
            return Err(Error::Limit);
        }
        if (self.result.page_size != 0 && self.result.page_size != size)
            || m.min_size > seg.database_size()
            || !m.min_size.is_multiple_of(u64::from(size))
        {
            return Err(Error::Corrupt);
        }
        // Eén gedecodeerde pagina tegelijk (een segment kan gecomprimeerd zijn).
        if page.len() != size as usize {
            page.clear();
            reserve(page, size as usize)?;
            page.resize(size as usize, 0);
        }
        for (number, stored) in seg.pages() {
            let offset = u64::from(number - 1) * u64::from(size);
            // Een gecomprimeerde pagina gaat zo de container in als die dezelfde
            // paginamaat heeft (hij toetst het blok). Pagina 1 niet: daaruit
            // leert een leeg bestand zijn paginamaat.
            let packed = seg.is_compressed() && number != 1;
            if packed && file.write_stored(offset, size, stored.stored())? {
                self.progress.straight += 1;
            } else {
                stored.read(page)?;
                file.write(offset, page)?;
                self.progress.repacked += 1;
            }
            self.shipped.add(number)?;
        }
        file.truncate(seg.database_size())?;
        self.result.page_size = size;
        self.result.size = seg.database_size();
        self.result.bytes = self
            .result
            .bytes
            .checked_add(part.size)
            .ok_or(Error::Limit)?;
        self.progress.bytes = self.result.bytes;
        self.progress.parts += 1;
        self.next.1 += 1;
        Ok(())
    }
    /// Elk deel is toegepast: elke pagina is er en het doel is duurzaam.
    pub fn finish<B: Storage>(self, b: &mut B) -> Result<Staged> {
        if let Some(e) = self.failed {
            return Err(e);
        }
        if self
            .shipped
            .shortfall(self.result.size, self.result.page_size)?
            .is_some()
        {
            return Err(Error::Gap);
        }
        let mut file = File::open(b, &self.target, false)?;
        file.sync()?;
        file.close()?;
        Ok(Staged {
            destination: self.destination,
            scratch: self.target,
            result: self.result,
        })
    }
}
/// Wat van een vorige kopie op `destination` niet naast de nieuwe pagina's
/// mag liggen: de marker (een crash vindt dan een database zonder marker, nooit
/// de oude marker op nieuwe pagina's) en het rollbackjournal (SQLite speelde
/// het anders over de herstelde pagina's terug). Alleen onder de intentie.
fn clear<B: Storage>(b: &mut B, destination: Name) -> Result {
    for suffix in [".replica", "-journal"] {
        let name = destination.suffix(suffix)?;
        if b.exists(name.cstr()?)? {
            b.remove(name.cstr()?, true)?;
        }
    }
    Ok(())
}
/// Een compleet scratchbestand; nog geen toestemming om de database te vervangen.
pub struct Staged {
    destination: Name,
    scratch: Name,
    result: Restored,
}
/// De verificatiecallback heeft de complete database goedgekeurd.
pub struct Verified(Staged);
/// De bestemming is het herstelde bestand, nog onder de intentie.
pub struct Installed(Staged);
/// Haalt een heel herstelplan naar scratch, met een expliciet
/// maximumpaginabudget: [`Restore`] in één call. De aanroeper is de
/// exclusieve eigenaar; SQLite moet gesloten zijn. Aan het einde, ook bij een
/// fout, krijgt de store [`Store::rest`]: de extra verbindingen van de rondes
/// vallen dan meteen.
pub fn stage<B: Storage, S: Store>(
    b: &mut B,
    store: &mut S,
    layout: &Layout,
    at: Option<Time>,
    destination: Name,
    page_limit: u32,
) -> Result<Staged> {
    let staged = (|| {
        let mut restore = Restore::begin(b, layout, at, destination, page_limit)?;
        while restore.step(b, store, layout, usize::MAX)? {}
        restore.finish(b)
    })();
    store.rest();
    staged
}
impl Staged {
    /// Het scratchbestand dat een eerdere [`Restore::finish`] compleet
    /// achterliet (de host bewaarde `result` duurzaam).
    pub fn found(destination: Name, result: Restored) -> Result<Self> {
        Ok(Self {
            destination,
            scratch: destination.suffix(SCRATCH)?,
            result,
        })
    }
    /// Het herstelpunt van dit bestand.
    pub fn result(&self) -> Restored {
        self.result
    }
    /// Kwam een eerdere [`Verified::install`] van ditzelfde herstel al voorbij
    /// zijn rename (het scratchbestand is weg, de intentie staat)? Dan is de
    /// bestemming het herstelde bestand, en gaat de aanroeper verder waar die
    /// install bleef. Anders `Err(self)`: nog te controleren en te
    /// installeren.
    pub fn installed<B: Storage>(self, b: &mut B) -> Result<core::result::Result<Installed, Self>> {
        if b.exists(self.scratch.cstr()?)? {
            return Ok(Err(self));
        }
        if !b.exists(self.destination.suffix(INTENT)?.cstr()?)?
            || !b.exists(self.destination.cstr()?)?
        {
            return Err(Error::State);
        }
        Ok(Ok(Installed(self)))
    }
    /// Laat bijvoorbeeld SQLite's integrity_check lopen, vóór de bestaande DB wordt aangeraakt.
    pub fn verify<B: Storage>(
        self,
        b: &mut B,
        verify: impl FnOnce(&mut B, &Name) -> Result,
    ) -> Result<Verified> {
        verify(b, &self.scratch)?;
        Ok(Verified(self))
    }
}
impl Verified {
    /// Het scratchbestand wordt de bestemming: één rename onder de intentie,
    /// na het weghalen van de oude marker en het journal. De bestemming is
    /// daarvoor de oude database en daarna de herstelde, ook na een
    /// stroomuitval. Bij elke fout hierna blijft de intentie staan: het
    /// bestand telt niet als compleet tot [`Installed::commit`].
    pub fn install<B: Storage>(self, b: &mut B) -> Result<Installed> {
        let s = self.0;
        local::write(b, &s.destination.suffix(INTENT)?, b"restore")?;
        clear(b, s.destination)?;
        b.rename(s.scratch.cstr()?, s.destination.cstr()?)?;
        Ok(Installed(s))
    }
    /// [`Verified::install`] en [`Installed::commit`] achter elkaar, voor een
    /// herstel zonder eigen marker (een archiefkopie).
    pub fn publish<B: Storage>(self, b: &mut B, generation: &str) -> Result<Restored> {
        if generation.is_empty() || generation.len() > 255 || generation.contains(['\0', '/', '\\'])
        {
            return Err(Error::State);
        }
        self.install(b)?.commit(b)
    }
}
impl Installed {
    /// Het herstelpunt van dit bestand.
    pub fn result(&self) -> Restored {
        self.0.result
    }
    /// De intentie weg: de bestemming is compleet. Wie een marker bij het
    /// bestand bewaart, schrijft die hiervóór.
    pub fn commit<B: Storage>(self, b: &mut B) -> Result<Restored> {
        let s = self.0;
        b.remove(s.destination.suffix(INTENT)?.cstr()?, true)?;
        Ok(s.result)
    }
}
