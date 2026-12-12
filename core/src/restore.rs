//! Het ene herstel: de committed bytes in stappen naar een doelbestand, dan
//! verificatie, dan (als het doel een scratchbestand is) de kopie over de
//! bestemming onder een duurzame intentie.
//!
//! Een herstel maakt een compleet lokaal bestand nooit stuk voordat de
//! herstelde kopie compleet en gecontroleerd is: staat er al een compleet
//! bestand op de bestemming, dan gaan de pagina's naar scratch
//! (`.replica-restore-data`) en vervangt pas [`Verified::install`] de
//! bestemming. Staat er niets compleets (geen bestand, of een bestand onder
//! een intentie), dan gaan de pagina's rechtstreeks in de bestemming, onder
//! de intentie (`.replica-restoring`) van de eerste tot de laatste stap:
//! een herstel van gigabytes hoeft dan niet twee keer geschreven te worden.
use crate::{
    Error, Result,
    coverage::Pages,
    local::{self, File, Name},
    manifest::{Layout, Manifest},
    object::{self, Store},
    reserve,
    time::Time,
};
use alloc::vec::Vec;
use replica_sqlite::{FileId, OpenFlags, Storage};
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
    /// Waar de pagina's heen gaan: de bestemming zelf of scratch.
    target: Name,
    at: Option<Time>,
    page_limit: u32,
    /// Het volgende deel: manifest in het plan, deel daarin.
    next: (usize, usize),
    shipped: Pages,
    result: Restored,
    progress: Progress,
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
    /// Milliseconden gewacht op de store (monotone klok van de opslag).
    pub waited_ms: u64,
}
impl Restore {
    /// Begint het herstel van `destination` uit `layout` (tot `at`). `direct`:
    /// rechtstreeks in de bestemming, onder de intentie; alleen als daar niets
    /// compleets staat ([`is_complete`]). Anders naar scratch.
    pub fn begin<B: Storage>(
        b: &mut B,
        layout: &Layout,
        at: Option<Time>,
        destination: Name,
        page_limit: u32,
        direct: bool,
    ) -> Result<Self> {
        let total = layout
            .plan(at)?
            .iter()
            .flat_map(|m| m.parts.iter())
            .try_fold(0_u64, |n, p| n.checked_add(p.size).ok_or(Error::Limit))?;
        let target = if direct {
            local::write(b, &destination.suffix(INTENT)?, b"restore")?;
            clear(b, destination)?;
            destination
        } else {
            destination.suffix(SCRATCH)?
        };
        let mut file = File::open(b, &target, true)?;
        file.truncate(0)?;
        file.close()?;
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
        })
    }
    /// Hoe ver het herstel is.
    pub fn progress(&self) -> Progress {
        self.progress
    }
    /// Eén ronde: hoogstens `streams` delen tegelijk ophalen (binnen
    /// [`Store::parallel`]) en hun pagina's op planvolgorde in het doel
    /// schrijven. `false`: elk deel is toegepast; dan volgt
    /// [`Restore::finish`]. Na een fout gaat dezelfde call verder bij het
    /// eerste deel dat nog niet toegepast is.
    pub fn step<B: Storage, S: Store>(
        &mut self,
        b: &mut B,
        store: &mut S,
        layout: &Layout,
        streams: usize,
    ) -> Result<bool> {
        let plan = layout.plan(self.at)?;
        let mut file = File::open(b, &self.target, false)?;
        self.enter(&mut file, &plan)?;
        let parallel = store.parallel();
        let width = streams.min(parallel.requests).max(1);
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
            reserve(&mut keys, 1)?;
            keys.push((
                part.key.as_str(),
                usize::try_from(part.size).map_err(|_| Error::Limit)?,
            ));
            p += 1;
        }
        if keys.is_empty() {
            file.close()?;
            return Ok(false);
        }
        drop(file);
        let began = b.monotonic_millis()?;
        let replies = store.get_all(&keys)?;
        let waited = b.monotonic_millis()?.saturating_sub(began);
        self.progress.waited_ms = self.progress.waited_ms.saturating_add(waited);
        self.progress.rounds += 1;
        if replies.len() != keys.len() {
            return Err(Error::State);
        }
        let mut file = File::open(b, &self.target, false)?;
        let mut page = Vec::new();
        for (&(key, limit), reply) in keys.iter().zip(replies) {
            let bytes = object::settle(store, key, limit, reply)?;
            self.apply(&mut file, &plan, &bytes, &mut page)?;
            self.enter(&mut file, &plan)?;
        }
        file.close()?;
        Ok(plan.get(self.next.0).is_some())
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
                file.truncate(m.min_size)?;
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
        bytes: &[u8],
        page: &mut Vec<u8>,
    ) -> Result {
        let m = plan.get(self.next.0).ok_or(Error::State)?;
        let part = m.parts.get(self.next.1).ok_or(Error::State)?;
        let seg = part.read(bytes)?;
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
            stored.read(page)?;
            file.write(u64::from(number - 1) * u64::from(size), page)?;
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
/// Staat er op `destination` een compleet bestand: het bestaat en er staat
/// geen herstelintentie naast?
pub fn is_complete<B: Storage>(b: &mut B, destination: Name) -> Result<bool> {
    Ok(b.exists(destination.cstr()?)? && !b.exists(destination.suffix(INTENT)?.cstr()?)?)
}
/// Wat van een vorige kopie op `destination` niet over de nieuwe pagina's
/// heen mag: de marker (een crash vindt dan een database zonder marker, nooit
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
/// Een compleet doelbestand; nog geen toestemming om de database te vervangen.
pub struct Staged {
    destination: Name,
    /// Scratch, of de bestemming zelf (dan staat de intentie er al).
    scratch: Name,
    result: Restored,
}
/// De verificatiecallback heeft de complete database goedgekeurd.
pub struct Verified(Staged);
/// De bestemming draagt de herstelde pagina's, nog onder de intentie.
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
        let mut restore = Restore::begin(b, layout, at, destination, page_limit, false)?;
        while restore.step(b, store, layout, usize::MAX)? {}
        restore.finish(b)
    })();
    store.rest();
    staged
}
impl Staged {
    /// Een doelbestand dat een eerdere [`Restore::finish`] compleet achterliet
    /// (de host bewaarde `result` duurzaam): `scratch` zegt of het naast de
    /// bestemming ligt of de bestemming zelf is.
    pub fn found(destination: Name, scratch: bool, result: Restored) -> Result<Self> {
        Ok(Self {
            destination,
            scratch: if scratch {
                destination.suffix(SCRATCH)?
            } else {
                destination
            },
            result,
        })
    }
    /// Het herstelpunt van dit bestand.
    pub fn result(&self) -> Restored {
        self.result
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
    /// De herstelde pagina's op de bestemming: uit scratch erheen gekopieerd,
    /// onder de intentie, na het weghalen van de oude marker en het journal.
    /// Ging het herstel rechtstreeks in de bestemming, dan staat alles er al.
    /// Bij elke fout hierna blijft de intentie staan: het bestand telt niet
    /// als compleet tot [`Installed::commit`].
    pub fn install<B: Storage>(self, b: &mut B) -> Result<Installed> {
        let s = self.0;
        if s.scratch != s.destination {
            local::write(b, &s.destination.suffix(INTENT)?, b"restore")?;
            clear(b, s.destination)?;
            copy(b, &s.scratch, &s.destination, s.result.size)?;
        }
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
        if s.scratch != s.destination {
            // De bestemming is al bevestigd; cleanup verandert de commit niet.
            let _ = b.remove(s.scratch.cstr()?, true);
        }
        Ok(s.result)
    }
}
struct Pair<'a, B: Storage> {
    storage: &'a mut B,
    source: Option<FileId>,
    destination: Option<FileId>,
}
impl<B: Storage> Drop for Pair<'_, B> {
    fn drop(&mut self) {
        if let Some(id) = self.source.take() {
            let _ = self.storage.close(id);
        }
        if let Some(id) = self.destination.take() {
            let _ = self.storage.close(id);
        }
    }
}
fn copy<B: Storage>(storage: &mut B, source: &Name, destination: &Name, size: u64) -> Result {
    let mut bytes = Vec::new();
    reserve(&mut bytes, 64 << 10)?;
    bytes.resize(64 << 10, 0);
    let source = storage.open(source.cstr()?, OpenFlags(2))?;
    let mut pair = Pair {
        storage,
        source: Some(source),
        destination: None,
    };
    let destination = pair.storage.open(destination.cstr()?, OpenFlags(6))?;
    pair.destination = Some(destination);
    let mut offset = 0;
    while offset < size {
        let n = (size - offset).min(bytes.len() as u64) as usize;
        let mut read = 0;
        while read < n {
            let got = pair
                .storage
                .read(source, offset + read as u64, &mut bytes[read..n])?;
            if got == 0 || got > n - read {
                return Err(Error::Corrupt);
            }
            read += got;
        }
        pair.storage.write(destination, offset, &bytes[..n])?;
        offset += n as u64;
        pair.storage.cooperate()?;
    }
    pair.storage.truncate(destination, size)?;
    pair.storage.sync(destination, 3)?;
    // Close-fouten komen terug vóór de intent verwijderd kan worden.
    pair.destination = None;
    pair.storage.close(destination)?;
    pair.source = None;
    pair.storage.close(source)?;
    Ok(())
}
