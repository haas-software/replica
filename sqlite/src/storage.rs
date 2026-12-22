//! Opslagcontract van de VFS; de aanroeper bezit bestanden, klok en entropie.
use crate::{Result, compress::Kept};
use core::ffi::CStr;

/// Een door de opslag uitgegeven bestandshandvat.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct FileId(pub u32);

/// SQLite's open-vlaggen, zonder platformbestandssysteem.
#[derive(Clone, Copy, Debug)]
pub struct OpenFlags(pub i32);
impl OpenFlags {
    /// SQLite vraagt toestemming een ontbrekend bestand te maken.
    pub fn is_create(self) -> bool {
        self.0 & 4 != 0
    }
    /// SQLite vraagt een schrijfbaar bestand.
    pub fn is_writable(self) -> bool {
        self.0 & 2 != 0
    }
    /// Het primaire databasebestand, in plaats van zijn journal.
    pub fn is_database(self) -> bool {
        self.0 & 0x100 != 0
    }
    /// Het rollback-journal.
    pub fn is_journal(self) -> bool {
        self.0 & 0x800 != 0
    }
}

/// SQLite's lockniveau van een databasebestand (`SQLITE_LOCK_*`), van laag
/// naar hoog.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub enum Lock {
    /// Geen slot.
    None,
    /// Lezen: een leestransactie loopt.
    Shared,
    /// Het schrijfrecht: een schrijftransactie loopt, de database zelf is nog
    /// ongewijzigd. Lezers mogen door.
    Reserved,
    /// Op weg naar `Exclusive`: nieuwe lezers wachten.
    Pending,
    /// De database wordt geschreven: geen lezer.
    Exclusive,
}
impl Lock {
    /// Het niveau bij SQLite's nummer (0..=4).
    pub fn from_level(level: i32) -> Option<Self> {
        Some(match level {
            0 => Self::None,
            1 => Self::Shared,
            2 => Self::Reserved,
            3 => Self::Pending,
            4 => Self::Exclusive,
            _ => return None,
        })
    }
}

/// Synchrone opslag van één eigenaar; callbacks mogen niet herintreden in SQLite.
///
/// `sync` moet alle voorafgaande writes duurzaam maken als deze backend duurzame
/// opslag belooft. `remove(..., true)` maakt ook het verdwijnen van de naam
/// duurzaam. `rename` vervangt een bestand in één stap, ook over een
/// stroomuitval heen. Een RAM-backend belooft uitsluitend behoud tijdens zijn levensduur.
/// Een async HopOS-client hoort niet via een geneste executor in dit contract.
/// De eigenaar heeft exclusieve toegang tot het hele opslagdomein: er is geen
/// OS-locking voor schrijvers buiten deze runtime. Delen meer verbindingen
/// één bestand ([`crate::Engine::open_shared_with`]), dan zijn hun opslagen
/// samen die eigenaar en beslissen zij over de sloten ([`Storage::lock`]). Padnamen zijn canonieke namen
/// van de backend; aliassen naar hetzelfde bestand moeten worden geweigerd.
pub trait Storage {
    /// Geef de eigenaar periodiek ruimte; een fout onderbreekt de SQL-uitvoering.
    fn cooperate(&mut self) -> Result {
        Ok(())
    }
    /// SQLite vraagt een hoger slot op een databasebestand (xLock; nooit
    /// `None`). Standaard ja zonder meer: één verbinding in
    /// `locking_mode=EXCLUSIVE` heeft haar bestanden voor zich alleen, en het
    /// niveau leeft alleen in de VFS. Een opslag van een gedeelde verbinding
    /// ([`crate::Engine::open_shared_with`]) beslist hier: `SQLITE_BUSY`
    /// weigert zonder iets te veranderen, en wachten (parkeren) mag, want
    /// SQLite houdt hier geen mutex vast.
    fn lock(&mut self, file: FileId, level: Lock) -> Result {
        let _ = (file, level);
        Ok(())
    }
    /// SQLite laat een slot zakken naar `Shared` of `None` (xUnlock). Na
    /// `Exclusive` is de database weer heel: het journal is afgerond.
    fn unlock(&mut self, file: FileId, level: Lock) -> Result {
        let _ = (file, level);
        Ok(())
    }
    /// Houdt een andere verbinding `Reserved` of hoger op `file`
    /// (xCheckReservedLock)? SQLite vraagt het alleen als er een journal ligt
    /// terwijl hij zelf niet schrijft: ja betekent dat het journal van een
    /// lopende schrijver is, niet heet. Standaard nee (er is geen andere
    /// verbinding).
    fn reserved(&mut self, file: FileId) -> Result<bool> {
        let _ = file;
        Ok(false)
    }
    /// Houdt wat deze opslag in het geheugen over `file` weet tot de [`Kept`]
    /// valt, ook als elk handvat intussen sluit: wie een bestand in korte beurten
    /// schrijft (een herstel in rondes), laat het dan niet bij elke `open`
    /// opnieuw inlezen. Alleen snelheid; standaard niets. Een omhulsel om een
    /// [`Compressed`](crate::compress::Compressed) geeft de vraag door, en
    /// opslagen die elkaar per beurt opvolgen delen één
    /// [`Maps`](crate::compress::Maps).
    fn keep(&mut self, file: FileId) -> Option<Kept> {
        let _ = file;
        None
    }
    /// Opent een bestand; het handvat blijft geldig tot `close`.
    fn open(&mut self, name: &CStr, flags: OpenFlags) -> Result<FileId>;
    /// Geeft een handvat vrij, ook na een mislukte SQLite-operatie.
    fn close(&mut self, file: FileId) -> Result;
    /// Leest bytes; een korte read betekent EOF en wordt door de VFS aangevuld.
    fn read(&mut self, file: FileId, offset: u64, dst: &mut [u8]) -> Result<usize>;
    /// Schrijft de volledige buffer of geeft een fout.
    fn write(&mut self, file: FileId, offset: u64, src: &[u8]) -> Result;
    /// Schrijft één pagina van `page_size` bytes op `offset` die al
    /// gecomprimeerd is (`stored`, een blok van [`crate::lz`]), zonder haar uit
    /// en weer in te pakken. `false`: dat kan hier niet, er is niets veranderd;
    /// de aanroeper pakt haar uit en geeft haar aan [`Storage::write`].
    /// Alleen snelheid; standaard nee. Een omhulsel om een
    /// [`Compressed`](crate::compress::Compressed) geeft de vraag door.
    fn write_stored(
        &mut self,
        file: FileId,
        offset: u64,
        page_size: u32,
        stored: &[u8],
    ) -> Result<bool> {
        let _ = (file, offset, page_size, stored);
        Ok(false)
    }
    /// Leest de pagina van `page_size` bytes op `offset` zoals zij opgeslagen
    /// is, zonder haar uit te pakken: hoeveel bytes van `dst` (een pagina
    /// groot) haar dragen. Nul is een nulpagina, `page_size` een rauwe, ertussen
    /// een blok van [`crate::lz`]. `None`: dat kan hier niet; de aanroeper neemt
    /// [`Storage::read`]. Alleen snelheid; standaard nee, en een omhulsel geeft
    /// de vraag door, als bij [`Storage::write_stored`].
    fn read_stored(
        &mut self,
        file: FileId,
        offset: u64,
        page_size: u32,
        dst: &mut [u8],
    ) -> Result<Option<usize>> {
        let _ = (file, offset, page_size, dst);
        Ok(None)
    }
    /// Wijzigt de grootte; nieuw zichtbare bytes zijn nul.
    fn truncate(&mut self, file: FileId, size: u64) -> Result;
    /// Voltooit de opslagbarrière; een fout wordt SQLite's commitfout.
    fn sync(&mut self, file: FileId, flags: i32) -> Result;
    /// Geeft de logische bestandsgrootte.
    fn size(&mut self, file: FileId) -> Result<u64>;
    /// Verwijdert de naam; `sync_directory` vraagt een duurzame naamwijziging.
    fn remove(&mut self, name: &CStr, sync_directory: bool) -> Result;
    /// Geeft `from` de naam `to`, in één stap: een bestaand `to` wordt
    /// vervangen. Na een stroomuitval staat er het oude `to` of het nieuwe,
    /// nooit geen van beide en nooit een mengsel. Bij terugkeer is de nieuwe
    /// naam duurzaam, met wat van `from` gesynct was: de aanroeper synct
    /// `from` vooraf. Geen van beide namen is open; een `from` dat niet
    /// bestaat is een fout.
    fn rename(&mut self, from: &CStr, to: &CStr) -> Result;
    /// Onderzoekt uitsluitend het eigen opslagdomein.
    fn exists(&mut self, name: &CStr) -> Result<bool>;
    /// Vult alle bytes met entropie; een fout mag geen ongevulde bytes publiceren.
    fn random(&mut self, dst: &mut [u8]) -> Result;
    /// Geeft de UTC-klok in milliseconden sinds de Unix-epoch.
    fn unix_millis(&mut self) -> Result<i64>;
    /// Milliseconden op een klok die nooit terugloopt of verspringt (sinds een
    /// vast moment van deze node, bijvoorbeeld de boot): voor deadlines. De
    /// UTC-klok kan door een correctie verspringen; een deadline daarop rekte
    /// het schrijfrecht van een lease op (12-12-2026, review van replica v4).
    fn monotonic_millis(&mut self) -> Result<u64>;
}
