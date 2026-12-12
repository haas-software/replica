//! Begrensde lokale spool: database-eigendom vrijgeven vóór de netwerkupload.
use crate::{
    Error, Result,
    coverage::growth_gap,
    hash,
    local::{File, Name},
    manifest::{MAX_PARTS, Part},
    object::{self, Store},
    reserve,
    segment::{self, Segments},
    shadow::{Shadow, Shared},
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
    b.unix_millis()
        .map_or(0, |ms| u64::try_from(ms).unwrap_or(0))
}
/// Eén consistent databasebeeld of dirty-setbeeld, los van de actieve SQLite-engine.
/// De eigenaar laat maximaal één capture tegelijk publiceren; een nieuwere spool
/// kan door de hashes nooit stil als de oudere capture worden verstuurd.
pub struct Capture {
    spool: Name,
    chunks: Vec<Chunk>,
    /// Databasegrootte van dit beeld.
    pub size: u64,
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
/// Een capture in stappen: de kop, de broncontrole en de paginalijst op de
/// eigenaar (SQLite dicht), het lezen van de segmenten waar dan ook, met de
/// [`Shadow`] als beeld van het begin. Eén segment per [`Plan::step`].
pub struct Plan {
    path: Name,
    spool: Name,
    size: u64,
    page_size: u32,
    revision: u64,
    snapshot: bool,
    counter: u32,
    per_segment: usize,
    compress: bool,
    chunk_count: usize,
    index: usize,
    offset: u64,
    witness: Option<(u32, [u8; 32])>,
    chunks: Vec<Chunk>,
    stats: Stats,
    shadow: Shared,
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
        let mut file = File::open(b, &path, false)?;
        let size = file.size()?;
        if size == 0 && snapshot {
            // Nog nooit geschreven (SQLite maakt een bijgevoegd bestand leeg
            // aan): geen database en niets te publiceren, geen schade.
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
        let count = size / u64::from(page_size);
        if count > u64::from(tracking.page_limit()) {
            return Err(Error::Limit);
        }
        if !snapshot && tracking.page_size() != 0 && tracking.page_size() != page_size {
            return Err(Error::State);
        }
        let counter = u32::from_be_bytes([header[24], header[25], header[26], header[27]]);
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
        let page_count = if snapshot {
            count as usize
        } else {
            pages.len()
        };
        let chunk_count = page_count.div_ceil(per_segment).max(1);
        if chunk_count > MAX_PARTS {
            return Err(Error::Limit);
        }
        let spool = path.suffix(".replica-capture")?;
        let mut output = File::open(b, &spool, true)?;
        output.truncate(0)?;
        output.close()?;
        let shadow_name = path.suffix(".replica-shadow")?;
        let mut output = File::open(b, &shadow_name, true)?;
        output.truncate(0)?;
        output.close()?;
        let mut chunks = Vec::new();
        reserve(&mut chunks, chunk_count)?;
        Ok(Some(Self {
            path,
            spool,
            size,
            page_size,
            revision: tracking.revision(),
            snapshot,
            counter,
            per_segment,
            compress,
            chunk_count,
            index: 0,
            offset: 0,
            witness: None,
            chunks,
            stats: Stats::default(),
            shadow: Shadow::new(shadow_name, page_size, count as u32, pages, snapshot),
        }))
    }
    /// Het handvat dat de eigenaar in zijn tracking zet zolang dit beeld leest.
    pub fn shadow(&self) -> Shared {
        self.shadow.clone()
    }
    /// Alle segmenten achter elkaar.
    pub fn run<B: replica_sqlite::Storage>(mut self, b: &mut B) -> Result<Capture> {
        while self.step(b)? {}
        self.finish(b)
    }
    /// Eén segment: lezen uit de database, de schaduw eroverheen, coderen,
    /// hashen, naar de spool. `false` als alle segmenten gelezen zijn.
    pub fn step<B: replica_sqlite::Storage>(&mut self, b: &mut B) -> Result<bool> {
        if self.index >= self.chunk_count {
            return Ok(false);
        }
        let page_size = self.page_size;
        let numbers = {
            let shadow = self.shadow.borrow();
            if shadow.is_broken() {
                return Err(Error::Gap);
            }
            shadow.segment(self.index, self.per_segment)
        };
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
        // Wat de eigenaar sinds het begin overschreef, staat oud in de schaduw;
        // ook als de write landde terwijl wij hierboven lazen.
        let slots: Vec<(usize, u32)> = {
            let shadow = self.shadow.borrow();
            if shadow.is_broken() {
                return Err(Error::Gap);
            }
            numbers
                .iter()
                .enumerate()
                .filter_map(|(i, &page)| shadow.slot(page).map(|slot| (i, slot)))
                .collect()
        };
        if !slots.is_empty() {
            let name = *self.shadow.borrow().file();
            let mut file = File::open(b, &name, false)?;
            for (i, slot) in slots {
                file.read(
                    u64::from(slot) * u64::from(page_size),
                    &mut data[i * page_size as usize..(i + 1) * page_size as usize],
                )?;
            }
            file.close()?;
        }
        if let Some(&last) = numbers.last() {
            self.shadow.borrow_mut().advance(last);
        }
        let t1 = millis(b);
        if let Some(&last) = numbers.last() {
            self.witness = Some((last, hash(&data[data.len() - page_size as usize..])));
        }
        let mut records = Vec::new();
        reserve(&mut records, numbers.len())?;
        for (&page, bytes) in numbers.iter().zip(data.chunks_exact(page_size as usize)) {
            records.push((page, bytes));
        }
        let encoded = segment::encode_with(page_size, self.size, &records, self.compress)?;
        let checksum = hash(&encoded);
        let len = encoded.len();
        let t2 = millis(b);
        let mut output = File::open(b, &self.spool, false)?;
        output.write(self.offset, &encoded)?;
        output.close()?;
        let t3 = millis(b);
        self.stats.read_ms = self.stats.read_ms.saturating_add(t1.saturating_sub(t0));
        self.stats.hash_ms = self.stats.hash_ms.saturating_add(t2.saturating_sub(t1));
        self.stats.write_ms = self.stats.write_ms.saturating_add(t3.saturating_sub(t2));
        self.stats.bytes = self.stats.bytes.saturating_add(len as u64);
        self.chunks.push(Chunk {
            len,
            hash: checksum,
        });
        self.offset = self.offset.checked_add(len as u64).ok_or(Error::Limit)?;
        self.index += 1;
        Ok(true)
    }
    /// De spool duurzaam; de schaduw hoeft niets meer te bewaren.
    pub fn finish<B: replica_sqlite::Storage>(mut self, b: &mut B) -> Result<Capture> {
        if self.index < self.chunk_count {
            return Err(Error::State);
        }
        let t4 = millis(b);
        let mut output = File::open(b, &self.spool, false)?;
        output.sync()?;
        output.close()?;
        self.stats.write_ms = self
            .stats
            .write_ms
            .saturating_add(millis(b).saturating_sub(t4));
        self.shadow.borrow_mut().finished();
        let pages = {
            let mut shadow = self.shadow.borrow_mut();
            core::mem::take(&mut shadow.pages)
        };
        Ok(Capture {
            spool: self.spool,
            chunks: self.chunks,
            size: self.size,
            page_size: self.page_size,
            revision: self.revision,
            snapshot: self.snapshot,
            counter: self.counter,
            witness: self.witness,
            pages,
            stats: self.stats,
        })
    }
}
