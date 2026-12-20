//! Replica's opslagformaat en herstelcontracten.
//!
//! Een host gebruikt één van twee niveaus: [`owner::Replica`] voor één
//! database (met [`writer`] voor de lease), of [`group::Group`] voor meer
//! databases onder één lease, bovenop `owner::Replica` (met [`lanes`] en
//! [`publications`]). De modules eronder (`prepare`,
//! `replication`, `capture`, `restore`, `compact`, `maintenance`, `tracking`,
//! `manifest`, `segment`, ...) zijn de bouwstenen van die twee: publiek voor
//! de toetsen, de formaattoetsen en de proefapps, maar intern; hun vorm kan
//! veranderen zonder dat een host die `owner` of `group` gebruikt iets merkt.
#![no_std]
#![forbid(unsafe_code)]
#![cfg_attr(test, allow(clippy::unwrap_used, clippy::expect_used, clippy::panic))]
extern crate alloc;
#[cfg(feature = "std")]
extern crate std;
pub mod archive;
pub mod capture;
pub mod compact;
pub mod coverage;
pub mod dirty;
pub mod group;
#[cfg(feature = "std")]
pub mod host;
pub mod lanes;
pub mod local;
pub mod maintenance;
pub mod manifest;
pub mod marker;
pub mod object;
pub mod owner;
pub mod prepare;
pub mod publications;
pub mod replication;
pub mod restore;
pub mod segment;
pub mod time;
pub mod tracking;
pub mod writer;
use alloc::{string::String, vec::Vec};
/// Begrensde fouten; transportfouten worden nooit als bewezen corruptie behandeld.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Error {
    /// Ongeldig of beschadigd gepubliceerd formaat.
    Corrupt,
    /// Het expliciete geheugen- of objectbudget is overschreden.
    Limit,
    /// Een fallibele allocatie is geweigerd.
    Memory,
    /// Er ontbreekt een aaneengesloten commit of databasepagina.
    Gap,
    /// Een versie zonder atomair commitmanifest.
    Legacy,
    /// Onjuiste lokale levensloop of configuratie.
    State,
    /// De database veranderde buiten de tracking-VFS; een nieuw snapshot is vereist.
    ForeignWrite,
    /// De schrijverlease is niet meer bevestigd; de eigenaar moet stoppen met schrijven.
    LeaseLost,
    /// De gedeelde staat van eigenaar en VFS is op dit moment geleend: de
    /// SQL-kant staat midden in een callback. Het rustprotocol van
    /// [`owner`] is geschonden; niets is gewijzigd, probeer het in rust opnieuw.
    Busy,
    /// Een lokale SQLite/VFS-fout.
    Storage(replica_sqlite::Error),
    /// Objectopslag: niet verwarren met beschadigde committed bytes.
    Object(object::StoreError),
}
/// Resultaat van een formaat- of opslagbewerking.
pub type Result<T = ()> = core::result::Result<T, Error>;
impl From<replica_sqlite::Error> for Error {
    fn from(e: replica_sqlite::Error) -> Self {
        Self::Storage(e)
    }
}
pub(crate) fn reserve<T>(v: &mut Vec<T>, n: usize) -> Result {
    v.try_reserve_exact(n).map_err(|_| Error::Memory)
}
pub(crate) fn grow<T>(v: &mut Vec<T>, n: usize, limit: usize) -> Result {
    let needed = v
        .len()
        .checked_add(n)
        .filter(|n| *n <= limit)
        .ok_or(Error::Limit)?;
    if needed > v.capacity() {
        let target = needed
            .checked_next_power_of_two()
            .unwrap_or(limit)
            .max(8)
            .min(limit);
        reserve(v, target - v.len())?;
    }
    Ok(())
}
pub(crate) fn string(s: &str) -> Result<String> {
    let mut out = String::new();
    out.try_reserve_exact(s.len()).map_err(|_| Error::Memory)?;
    out.push_str(s);
    Ok(out)
}
/// SHA-256 van `data`, zoals delen en segmenten gehasht worden.
pub fn hash(data: &[u8]) -> [u8; 32] {
    leancrypto::sha256::Sha256::digest(data)
}
/// Zoveel bytes hasht [`hash_in_pieces`] tussen twee aanroepen van `between`.
pub const HASH_PIECE: usize = 128 << 10;
/// [`hash`] in stukken van [`HASH_PIECE`], met `between` na elk stuk: een
/// herstel van delen van 4 MiB geeft zo zijn core tussendoor terug (de
/// `cooperate` van de opslag). Een fout van `between` stopt het.
pub fn hash_in_pieces(data: &[u8], between: &mut dyn FnMut() -> Result) -> Result<[u8; 32]> {
    let mut h = leancrypto::sha256::Sha256::new();
    for piece in data.chunks(HASH_PIECE) {
        h.update(piece);
        between()?;
    }
    Ok(h.finish())
}
