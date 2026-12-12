//! Begrensde lokale spool: database-eigendom vrijgeven vóór de netwerkupload.
use crate::{
    Error, Result,
    coverage::{Pages, growth_gap},
    hash,
    local::{File, Name},
    manifest::{MAX_PARTS, Part},
    object::{self, Store},
    reserve,
    segment::{self, Segments},
    tracking::Tracking,
};
use alloc::vec::Vec;
/// Eén segment in de spool; de segmenten liggen er aaneengesloten, op volgorde.
struct Chunk {
    len: usize,
    hash: [u8; 32],
}
/// Waar de tijd van een capture heen ging, in milliseconden van de opslagklok:
/// pagina's lezen, segmenten coderen en hashen, de spool schrijven.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub struct Stats {
    /// Pagina's uit de database lezen.
    pub read_ms: u64,
    /// Segmenten coderen en hashen.
    pub hash_ms: u64,
    /// De spool schrijven en synchroniseren.
    pub write_ms: u64,
    /// Geschreven segmentbytes.
    pub bytes: u64,
}
fn millis<B: replica_sqlite::Storage>(b: &mut B) -> u64 {
    b.monotonic_millis().unwrap_or(0)
}
/// Eén consistent databasebeeld of dirty-setbeeld, los van de actieve SQLite-engine.
/// De eigenaar laat maximaal één capture tegelijk publiceren; een nieuwere spool
/// kan door de hashes nooit stil als de oudere capture worden verstuurd.
pub struct Capture {
    spool: Name,
    chunks: Vec<Chunk>,
    /// Databasegrootte van dit beeld.
    pub size: u64,
    /// De kleinste grootte die de database tijdens het lezen had (bij een
    /// beeld uit één rustmoment gelijk aan `size`): het manifest belooft dat
    /// elk deel minstens zo groot is.
    pub min_size: u64,
    /// SQLite-paginamaten.
    pub page_size: u32,
    /// Revisie op het moment van capture; latere writes blijven dirty bij bevestiging.
    pub revision: u64,
    /// Een volledig snapshot in plaats van een increment.
    pub snapshot: bool,
    pub(crate) counter: u32,
    pub(crate) witness: Option<(u32, [u8; 32])>,
    /// De meegenomen pagina's van een increment, oplopend; leeg bij een snapshot
    /// (dat neemt alles mee). De bevestiging laat alleen díe pagina's los.
    pub(crate) pages: Vec<u32>,
    /// Tijdsbesteding van het lezen van dit beeld.
    pub stats: Stats,
}
impl Capture {
    /// Hoeveel pagina's dit beeld meeneemt.
    pub fn page_count(&self) -> u64 {
        if self.snapshot {
            self.size / u64::from(self.page_size.max(1))
        } else {
            self.pages.len() as u64
        }
    }
    /// SQLite moet gesloten zijn of de eigenaar moet een echte leestransactie
    /// vasthouden. Alle writes gaan via Tracking; deze exclusieve opslaglening
    /// mag niet naast een verborgen schrijver of padalias bestaan.
    pub fn read<B: replica_sqlite::Storage>(
        b: &mut B,
        path: Name,
        tracking: &Tracking,
        snapshot: bool,
        previous_size: u64,
        segments: impl Into<Segments>,
    ) -> Result<Self> {
        match Plan::new(b, path, tracking, snapshot, previous_size, segments)? {
            Some(plan) => plan.run(b),
            None => Ok(Self::empty(path, tracking)?),
        }
    }
    fn empty(path: Name, tracking: &Tracking) -> Result<Self> {
        Ok(Self {
            spool: path.suffix(".replica-capture")?,
            chunks: Vec::new(),
            size: 0,
            min_size: 0,
            page_size: 0,
            revision: tracking.revision(),
            snapshot: false,
            counter: 0,
            witness: None,
            pages: Vec::new(),
            stats: Stats::default(),
        })
    }
    pub(crate) fn is_empty(&self) -> bool {
        self.chunks.is_empty()
    }
    pub(crate) fn spool(&self) -> &Name {
        &self.spool
    }
    /// De delen van dit beeld onder `prefix`, zoals het manifest ze noemt:
    /// sleutel, grootte en hash liggen na de capture vast, vóór er één byte
    /// naar de store gaat. Geen I/O.
    pub fn parts(&self, prefix: &str) -> Result<Vec<Part>> {
        if !prefix.ends_with('/') || prefix.contains("..") {
            return Err(Error::State);
        }
        let mut parts = Vec::new();
        reserve(&mut parts, self.chunks.len())?;
        for (i, chunk) in self.chunks.iter().enumerate() {
            let mut name = *b"000000.seg";
            let mut n = i + 1;
            for b in name[..6].iter_mut().rev() {
                *b = b'0' + (n % 10) as u8;
                n /= 10;
            }
            parts.push(Part {
                key: object::key(
                    prefix,
                    core::str::from_utf8(&name).map_err(|_| Error::State)?,
                )?,
                size: chunk.len as u64,
                hash: chunk.hash,
            });
        }
        Ok(parts)
    }
}
/// Stuurt de delen `parts` uit de spool naar de store, vanaf deel `sent`:
/// de delen liggen aaneengesloten in de spool, in deze volgorde. `sent` telt
/// wat de store bevestigde, zodat een herkansing in hetzelfde leven verdergaat
/// waar de vorige ophield; een listing van wat er al staat is er niet (S3
/// geeft geen groottes, en na een herstart begint een snapshot opnieuw).
/// `check` loopt vlak vóór elke PUT (het schrijfrecht). Het geheugen houdt
/// hoogstens één segment.
pub fn send_parts<B: replica_sqlite::Storage, S: Store>(
    b: &mut B,
    store: &mut S,
    spool: &Name,
    parts: &[Part],
    sent: &core::cell::Cell<usize>,
    check: &mut dyn FnMut(&mut B) -> Result,
) -> Result {
    let mut offset = 0_u64;
    for (i, part) in parts.iter().enumerate() {
        let len = usize::try_from(part.size).map_err(|_| Error::Limit)?;
        if i >= sent.get() {
            let mut bytes = Vec::new();
            reserve(&mut bytes, len)?;
            bytes.resize(len, 0);
            let mut source = File::open(b, spool, false)?;
            source.read(offset, &mut bytes)?;
            source.close()?;
            // De hash bewijst dat de spool sinds de capture gelijk bleef.
            if hash(&bytes) != part.hash {
                return Err(Error::Corrupt);
            }
            check(b)?;
            store.put(&part.key, &bytes)?;
            sent.set(i + 1);
        }
        offset = offset.checked_add(part.size).ok_or(Error::Limit)?;
    }
    Ok(())
}
/// Staat er een rollbackjournal met een kop naast de database? Dan liep een
/// transactie toen het vorige proces stopte (of SQLite ruimde het journal van
/// een gecommitte transactie over meer bestanden nog niet op): de database
/// kan half geschreven pagina's bevatten tot SQLite haar opent en het journal
/// terugspeelt of weggooit. Zolang wordt er geen beeld genomen: een beeld
/// naast een heet journal publiceerde een pagina 1 van een transactie die
/// nooit commitde (12-12-2026, review van v4).
pub fn has_journal<B: replica_sqlite::Storage>(b: &mut B, path: Name) -> Result<bool> {
    let journal = path.suffix("-journal")?;
    if !b.exists(journal.cstr()?)? {
        return Ok(false);
    }
    let mut file = File::open(b, &journal, false)?;
    let mut header = [0u8; 8];
    let hot = file.size()? >= header.len() as u64 && {
        file.read(0, &mut header)?;
        header != [0; 8]
    };
    file.close()?;
    Ok(hot)
}
/// Een capture in stappen, zonder dat de eigenaar er lang voor stilstaat.
///
/// Een increment en een kleine snapshot lezen in één rustmoment
/// ([`Plan::run`]). Een grote snapshot leest de eigenaar over meer
/// rustmomenten: per moment een paar segmenten ([`Plan::step`]), en SQL
/// schrijft ertussen gewoon door. Wat intussen opnieuw geschreven werd, weet
/// de tracking; [`Plan::catch_up`] leest die pagina's opnieuw, als latere
/// delen van hetzelfde manifest. Een herstel past de delen op volgorde toe,
/// dus de laatste lezing van een pagina wint, en het laatste deel draagt de
/// grootte van het einde. De laatste stap leest in één rustmoment alles wat
/// nog over was: het beeld is precies de database van dat moment.
///
/// Groeit de database intussen, dan volgt de eerste lezing het einde
/// (`count` stijgt mee): SQLite schrijft niet elke pagina die het toevoegt
/// (een pagina die in dezelfde transactie vrijkomt, blijft een gat van
/// nullen), dus de tracking kent niet elke nieuwe pagina. [`Plan::finish`]
/// weigert een snapshot die niet elke pagina tot het einde las
/// ([`Error::Gap`]): zo'n herstelpunt kan geen node terugzetten (12-12-2026,
/// tweede review van v4).
///
/// GEMETEN 12-12-2026 (M4 Pro, 3 GiB, 4 KiB-pagina's): een hele snapshot in
/// één rustmoment hield de eigenaar 9,0 s vast, gecomprimeerd 19,6 s. In
/// stappen: 768 segmenten van 4 MiB, gecomprimeerd gemiddeld 42 ms per stap
/// (hoogstens 62 ms), met een `fsync` per segment. De kopie-vóór-schrijven
/// (`shadow`) die hetzelfde wilde bereiken, is hiermee vervallen: de dirty
/// tracking weet al welke pagina's opnieuw moeten.
pub struct Plan {
    path: Name,
    spool: Name,
    /// De grootte bij de laatste stap, en de kleinste tot nu toe.
    size: u64,
    min_size: u64,
    page_size: u32,
    revision: u64,
    snapshot: bool,
    counter: u32,
    per_segment: usize,
    compress: bool,
    limit: u32,
    /// Een snapshot leest `1..=count`, een increment `pages`; `next` is hoe
    /// ver de eerste lezing is. `count` volgt een database die groeit.
    count: u32,
    /// De pagina's die een snapshot las, voor de controle in [`Plan::finish`].
    read: Pages,
    pages: Vec<u32>,
    next: usize,
    /// Pagina's die na hun lezing opnieuw geschreven zijn en nog eens moeten.
    again: Vec<u32>,
    offset: u64,
    witness: Option<(u32, [u8; 32])>,
    chunks: Vec<Chunk>,
    stats: Stats,
}
impl Plan {
    /// `None`: niets veranderde en de grootte bleef gelijk, of een snapshot
    /// van een lege database (0 bytes, nog nooit geschreven); er is geen capture.
    pub fn new<B: replica_sqlite::Storage>(
        b: &mut B,
        path: Name,
        tracking: &Tracking,
        snapshot: bool,
        previous_size: u64,
        segments: impl Into<Segments>,
    ) -> Result<Option<Self>> {
        let Segments {
            bytes: segment_bytes,
            compress,
        } = segments.into();
        if !(65536..=16 << 20).contains(&segment_bytes) {
            return Err(Error::Limit);
        }
        if tracking.needs_snapshot() && !snapshot {
            return Err(Error::State);
        }
        let Some((size, page_size, counter)) = header(b, &path, tracking.page_limit())? else {
            // Nog nooit geschreven (SQLite maakt een bijgevoegd bestand leeg
            // aan): geen database en niets te publiceren, geen schade.
            return if snapshot {
                Ok(None)
            } else {
                Err(Error::Corrupt)
            };
        };
        let count = size / u64::from(page_size);
        if !snapshot && tracking.page_size() != 0 && tracking.page_size() != page_size {
            return Err(Error::State);
        }
        if !snapshot {
            if tracking.source_counter.is_some_and(|old| old != counter)
                && tracking.pending()?.is_empty()
            {
                return Err(Error::ForeignWrite);
            }
            if let Some((page, expected)) = tracking.witness
                && !tracking.is_dirty(page)
                && u64::from(page) <= count
            {
                let mut bytes = Vec::new();
                reserve(&mut bytes, page_size as usize)?;
                bytes.resize(page_size as usize, 0);
                let mut source = File::open(b, &path, false)?;
                source.read(u64::from(page - 1) * u64::from(page_size), &mut bytes)?;
                source.close()?;
                if hash(&bytes) != expected {
                    return Err(Error::ForeignWrite);
                }
            }
        }
        // Een snapshot is een bereik, geen paginanummervector ter grootte van de DB.
        let mut pages = if snapshot {
            Vec::new()
        } else {
            tracking.pending()?
        };
        pages.retain(|&page| u64::from(page) <= count);
        if !snapshot
            && growth_gap(
                previous_size,
                size,
                page_size,
                &pages,
                tracking.page_limit(),
            )?
            .is_some()
        {
            return Err(Error::Gap);
        }
        if !snapshot && pages.is_empty() && size == previous_size {
            return Ok(None);
        }
        let per_segment = segment_bytes / page_size as usize;
        let first = if snapshot {
            count as usize
        } else {
            pages.len()
        };
        if first.div_ceil(per_segment) > MAX_PARTS {
            return Err(Error::Limit);
        }
        let spool = path.suffix(".replica-capture")?;
        let mut output = File::open(b, &spool, true)?;
        output.truncate(0)?;
        output.close()?;
        Ok(Some(Self {
            path,
            spool,
            size,
            min_size: size,
            page_size,
            revision: tracking.revision(),
            snapshot,
            counter,
            per_segment,
            compress,
            limit: tracking.page_limit(),
            count: count as u32,
            read: Pages::new(tracking.page_limit()),
            pages,
            next: 0,
            again: Vec::new(),
            offset: 0,
            witness: None,
            chunks: Vec::new(),
            stats: Stats::default(),
        }))
    }
    /// Is dit een snapshot (de eigenaar leest die over meer rustmomenten)?
    pub fn is_snapshot(&self) -> bool {
        self.snapshot
    }
    /// Alles achter elkaar, voor een beeld uit één rustmoment: er wordt
    /// intussen niets geschreven, dus er valt niets in te halen.
    pub fn run<B: replica_sqlite::Storage>(mut self, b: &mut B) -> Result<Capture> {
        while self.step(b)? {}
        self.finish(b)
    }
    /// Eén segment van de eerste lezing: lezen uit de database, coderen,
    /// hashen, naar de spool. `false` als die lezing klaar is; dan volgt
    /// [`Plan::catch_up`] (of, in hetzelfde rustmoment, [`Plan::finish`]).
    pub fn step<B: replica_sqlite::Storage>(&mut self, b: &mut B) -> Result<bool> {
        let total = self.total();
        if self.next >= total {
            return Ok(false);
        }
        let through = (self.next + self.per_segment).min(total);
        let numbers: Vec<u32> = if self.snapshot {
            ((self.next as u32 + 1)..=through as u32).collect()
        } else {
            self.pages[self.next..through].to_vec()
        };
        self.next = through;
        self.segment(b, numbers)?;
        // De database kan intussen gegroeid zijn: dan is er meer te lezen.
        Ok(self.next < self.total())
    }
    /// Hoeveel de eerste lezing omvat.
    fn total(&self) -> usize {
        if self.snapshot {
            self.count as usize
        } else {
            self.pages.len()
        }
    }
    /// Na de eerste lezing van een beeld over meer rustmomenten: leest de
    /// pagina's die sinds hun lezing opnieuw geschreven zijn (de tracking
    /// weet welke, sinds [`Tracking::captured`]). `true`: dat was alles, in
    /// dit ene rustmoment, en het beeld is de database van nu. `false`: het
    /// waren er meer dan één segment (dit las er één van; de rest en wat
    /// intussen bijkomt volgt het volgende rustmoment), of de database is
    /// gegroeid en de eerste lezing gaat eerst verder ([`Plan::step`]).
    pub fn catch_up<B: replica_sqlite::Storage>(
        &mut self,
        b: &mut B,
        tracking: &mut Tracking,
    ) -> Result<bool> {
        let rewritten = tracking.rewritten()?;
        tracking.captured();
        reserve(&mut self.again, rewritten.len())?;
        self.again.extend(rewritten);
        self.again.sort_unstable();
        self.again.dedup();
        let last = self.again.len() <= self.per_segment;
        let numbers: Vec<u32> = self
            .again
            .drain(..self.again.len().min(self.per_segment))
            .collect();
        self.segment(b, numbers)?;
        let last = last && self.next >= self.total();
        if last {
            self.revision = tracking.revision();
        }
        Ok(last)
    }
    /// Leest `numbers` (oplopend) uit de database zoals zij nu is en zet ze
    /// als één segment in de spool. Pagina's voorbij het einde van nu vallen
    /// weg: de database kromp, en het segment draagt de grootte van nu.
    fn segment<B: replica_sqlite::Storage>(&mut self, b: &mut B, mut numbers: Vec<u32>) -> Result {
        let page_size = self.page_size;
        let Some((size, found, counter)) = header(b, &self.path, self.limit)? else {
            return Err(Error::Gap);
        };
        if found != page_size {
            // Een andere paginamaat halverwege (VACUUM): dit beeld kan niet meer.
            return Err(Error::Gap);
        }
        self.size = size;
        self.min_size = self.min_size.min(size);
        self.counter = counter;
        let pages = size / u64::from(page_size);
        if self.snapshot {
            // `header` hield het aantal al binnen de limiet (een `u32`).
            self.count = self.count.max(pages as u32);
        }
        numbers.retain(|&page| u64::from(page) <= pages);
        if numbers.is_empty() && !self.chunks.is_empty() {
            return Ok(());
        }
        if self.chunks.len() >= MAX_PARTS {
            return Err(Error::Limit);
        }
        let mut data = Vec::new();
        reserve(&mut data, numbers.len() * page_size as usize)?;
        data.resize(numbers.len() * page_size as usize, 0);
        let t0 = millis(b);
        let mut source = File::open(b, &self.path, false)?;
        let mut start = 0;
        while start < numbers.len() {
            let mut end = start + 1;
            while end < numbers.len() && numbers[end] == numbers[end - 1] + 1 {
                end += 1;
            }
            source.read(
                u64::from(numbers[start] - 1) * u64::from(page_size),
                &mut data[start * page_size as usize..end * page_size as usize],
            )?;
            start = end;
        }
        source.close()?;
        let t1 = millis(b);
        if let Some(&last) = numbers.last() {
            self.witness = Some((last, hash(&data[data.len() - page_size as usize..])));
        }
        if self.snapshot {
            for &page in &numbers {
                self.read.add(page)?;
            }
        }
        let mut records = Vec::new();
        reserve(&mut records, numbers.len())?;
        for (&page, bytes) in numbers.iter().zip(data.chunks_exact(page_size as usize)) {
            records.push((page, bytes));
        }
        let encoded = segment::encode_with(page_size, size, &records, self.compress)?;
        let checksum = hash(&encoded);
        let len = encoded.len();
        let t2 = millis(b);
        // Elk segment meteen duurzaam: de laatste stap wacht dan niet op de
        // hele spool.
        let mut output = File::open(b, &self.spool, false)?;
        output.write(self.offset, &encoded)?;
        output.sync()?;
        output.close()?;
        let t3 = millis(b);
        self.stats.read_ms = self.stats.read_ms.saturating_add(t1.saturating_sub(t0));
        self.stats.hash_ms = self.stats.hash_ms.saturating_add(t2.saturating_sub(t1));
        self.stats.write_ms = self.stats.write_ms.saturating_add(t3.saturating_sub(t2));
        self.stats.bytes = self.stats.bytes.saturating_add(len as u64);
        reserve(&mut self.chunks, 1)?;
        self.chunks.push(Chunk {
            len,
            hash: checksum,
        });
        self.offset = self.offset.checked_add(len as u64).ok_or(Error::Limit)?;
        Ok(())
    }
    /// Het beeld is gelezen: de capture.
    pub fn finish<B: replica_sqlite::Storage>(mut self, b: &mut B) -> Result<Capture> {
        if self.next < self.total() || !self.again.is_empty() {
            return Err(Error::State);
        }
        // Wat een herstel zou weigeren (`restore::Restore::finish`), wordt
        // niet gepubliceerd: het vorige herstelpunt blijft staan.
        if self.snapshot && self.read.shortfall(self.size, self.page_size)?.is_some() {
            return Err(Error::Gap);
        }
        if self.chunks.is_empty() {
            // Geen pagina's (alleen de grootte veranderde): één leeg segment
            // draagt de grootte.
            self.segment(b, Vec::new())?;
        }
        Ok(Capture {
            spool: self.spool,
            chunks: self.chunks,
            size: self.size,
            min_size: self.min_size,
            page_size: self.page_size,
            revision: self.revision,
            snapshot: self.snapshot,
            counter: self.counter,
            witness: self.witness,
            pages: self.pages,
            stats: self.stats,
        })
    }
}
/// De kop van de database zoals zij nu is: grootte, paginamaat en de
/// wijzigingsteller. `None`: 0 bytes.
fn header<B: replica_sqlite::Storage>(
    b: &mut B,
    path: &Name,
    limit: u32,
) -> Result<Option<(u64, u32, u32)>> {
    let mut file = File::open(b, path, false)?;
    let size = file.size()?;
    if size == 0 {
        file.close()?;
        return Ok(None);
    }
    let mut header = [0u8; 100];
    file.read(0, &mut header)?;
    file.close()?;
    if &header[..16] != b"SQLite format 3\0" {
        return Err(Error::Corrupt);
    }
    let raw = u16::from_be_bytes([header[16], header[17]]);
    let page_size = if raw == 1 { 65536 } else { u32::from(raw) };
    if !segment::valid_page_size(page_size) || !size.is_multiple_of(u64::from(page_size)) {
        return Err(Error::Corrupt);
    }
    if size / u64::from(page_size) > u64::from(limit) {
        return Err(Error::Limit);
    }
    let counter = u32::from_be_bytes([header[24], header[25], header[26], header[27]]);
    Ok(Some((size, page_size, counter)))
}
