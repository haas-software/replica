//! Eén schrijver per namespace: de hop-lease (`discovery`) in de objectopslag.
//!
//! Twee garanties, meer niet: er is één actieve schrijver, en wie zijn lease
//! niet kan bijhouden, stopt met schrijven. De wederzijdse uitsluiting woont
//! in de backend: elke claim en vernieuwing is een voorwaardelijke schrijf op
//! de laatst geziene handle (S3: `If-None-Match: *` en `If-Match: <etag>`).
//! Wie de lease niet krijgt, is lezer ([`ReadOnly`]).
//!
//! # Eén eigenaar: de leasetaak
//!
//! [`claim`] geeft een [`Lease`]. Die is van één taak, de leasetaak van de
//! host: zij roept [`Lease::renew`] aan op haar eigen timer, elke
//! [`Lease::every_ms`] (een zesde termijn), met een store-call die hoogstens
//! zo lang mag duren. Verder raakt niemand de lease aan.
//!
//! De taak publiceert één waarde, de [`Phase`], in het [`Right`] dat iedereen
//! leest (de VFS, de pomp, het onderhoud, de host):
//!
//! - [`Phase::Valid`]: schrijven mag tot het genoemde moment, twee derde
//!   termijn na de laatste bevestigde vernieuwing. Een andere node neemt pas
//!   na de hele termijn over; die marge vangt klokverschil en een trage store.
//! - [`Phase::Unconfirmed`]: de schrijfdeadline is voorbij en de store heeft
//!   niet geantwoord. Niemand begint een transactie of een PUT; de taak
//!   blijft vernieuwen. Lukt dat (ook na de termijn: de voorwaardelijke
//!   schrijf bewijst dat niemand de lease sindsdien schreef), dan is hij weer
//!   `Valid`, met hetzelfde token.
//! - [`Phase::Lost`]: de store noemt een andere houder, of de eigenaar sloot
//!   ([`Right::revoke`]). Blijvend: niets wordt nog gepubliceerd en niets
//!   wordt vrijgegeven.
//!
//! # Geen vrijgave
//!
//! Een schrijver die stopt, trekt zijn recht lokaal in en houdt op met
//! vernieuwen. Het leaseobject wordt nooit verwijderd: de volgende houder
//! claimt de verlopen lease, hoogstens een termijn later. Elke claim over een
//! verlopen lease verhoogt de generatie, dus het fencing-token is monotoon
//! (een verwijderde lease begon weer bij 1 en gaf twee schrijvers hetzelfde
//! token; 11-12-2026, review van v3.2.9).
//!
//! # Het lokale token
//!
//! Een volume onthoudt de generatie van zijn laatste schrijversleven
//! ([`take_over`], [`settled`]). Is de generatie die een nieuwe claim in de store aantrof
//! gelijk aan dat token, dan heeft niemand anders de lease gehad: alle lokale
//! bestanden zijn de waarheid, en openen vraagt de store niets.
use crate::{Error, Result, local, local::Name, object::StoreError, string};
use crate::{manifest::hex, time::Time};
use alloc::{format, rc::Rc, string::String};
use core::cell::Cell;
use core::ffi::CStr;
pub use hop_discovery::{self as discovery, Backend, LeaseState, MemBackend};
use hop_discovery::{Claim, Discovery, RenewOp};
use replica_sqlite::{FileId, OpenFlags, Storage};
/// De kortste lease, zoals de HopOS-bewoner: een renew en een trage lees
/// passen er dan nog in.
pub const MIN_TTL_MS: u64 = 15_000;
/// Wat een claim deze node maakt.
pub enum Role {
    /// Deze node houdt de lease en is de enige schrijver.
    Writer(Lease),
    /// Een ander houdt de lease; deze node mag alleen lezen.
    Reader {
        /// De houder volgens de lease, als die gelezen kon worden.
        leader: Option<String>,
    },
}
/// Waar de lease staat, zoals de leasetaak hem publiceert.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Phase {
    /// Schrijven mag tot dit moment (Unix-milliseconden).
    Valid(u64),
    /// Voorbij de schrijfdeadline, niet bevestigd: wachten, niets beginnen.
    Unconfirmed,
    /// Van een ander, of ingetrokken: blijvend.
    Lost,
}
/// Wat het recht deelt: één waarde, door de leasetaak geschreven.
struct Shared {
    /// `Valid(tot)` of `Lost`; `Unconfirmed` volgt uit de klok van de lezer.
    phase: Cell<Phase>,
    /// Het fencing-token: de generatie van deze claim.
    token: u64,
    /// De eigenaar in de lease: `node#achtervoegsel`.
    owner: String,
}
/// Het schrijfrecht van één claim, zoals iedereen behalve de leasetaak het
/// ziet: alleen lezen. Een kloon is hetzelfde recht.
///
/// # Invariants
///
/// [`Phase::Lost`] is blijvend: geen pad zet het recht daarna nog op `Valid`.
#[derive(Clone)]
pub struct Right(Rc<Shared>);
impl Right {
    /// De fase op `now` (Unix-milliseconden): een `Valid` waarvan het moment
    /// voorbij is, leest als [`Phase::Unconfirmed`], ook als de leasetaak op
    /// dat moment in een store-call hangt.
    pub fn phase(&self, now: u64) -> Phase {
        match self.0.phase.get() {
            Phase::Valid(until) if now >= until => Phase::Unconfirmed,
            phase => phase,
        }
    }
    /// Mag er op `now` een transactie of een PUT beginnen?
    pub fn allows(&self, now: u64) -> bool {
        matches!(self.phase(now), Phase::Valid(_))
    }
    /// Is het recht blijvend weg (een andere houder, of ingetrokken)?
    pub fn is_lost(&self) -> bool {
        self.0.phase.get() == Phase::Lost
    }
    /// Het fencing-token: stijgt bij elke claim, nooit bij een vernieuwing.
    pub fn token(&self) -> u64 {
        self.0.token
    }
    /// De eigenaar in de lease: `node#achtervoegsel`.
    pub fn owner(&self) -> &str {
        &self.0.owner
    }
    /// [`Error::LeaseLost`] als er op de klok van `b` niets mag beginnen:
    /// vlak vóór elke PUT en DELETE, en bij het begin van een transactie.
    pub fn check<B: Storage>(&self, b: &mut B) -> Result {
        let now = u64::try_from(b.unix_millis()?).map_err(|_| Error::State)?;
        if self.allows(now) {
            Ok(())
        } else {
            Err(Error::LeaseLost)
        }
    }
    /// De eigenaar sluit: het recht is vanaf nu weg, ook voor elke job die
    /// nog op een baan staat en voor de leasetaak (die ophoudt met
    /// vernieuwen). De lease in de store blijft staan en verloopt vanzelf.
    pub fn revoke(&self) {
        // INVARIANT: `Lost` is het eindpunt; `publish` schrijft er nooit overheen.
        self.0.phase.set(Phase::Lost);
    }
    /// De leasetaak publiceert de fase. Na `Lost` verandert er niets meer.
    fn publish(&self, phase: Phase) {
        if !self.is_lost() {
            self.0.phase.set(phase);
        }
    }
}
/// De lease van één claim: van de leasetaak, en van niemand anders.
pub struct Lease {
    discovery: Discovery,
    ttl_ms: u64,
    /// De laatste bevestigde vernieuwing (Unix-milliseconden, gemeten vóór de call).
    confirmed: u64,
    /// De generatie die de claim in de store aantrof; `None`: er stond geen lease.
    previous: Option<u64>,
    right: Right,
}
fn millis(now: Time) -> Result<u64> {
    if now.seconds() < 1_577_836_800 {
        return Err(Error::State);
    }
    u64::try_from(now.seconds())
        .ok()
        .and_then(|s| s.checked_mul(1000))
        .and_then(|ms| ms.checked_add(u64::from(now.nanos() / 1_000_000)))
        .ok_or(Error::Limit)
}
fn unreachable(e: hop_discovery::Error) -> Error {
    match e {
        hop_discovery::Error::LeaseHeld => Error::LeaseLost,
        hop_discovery::Error::NoLease | hop_discovery::Error::Unreachable => {
            Error::Object(StoreError::Transport)
        }
    }
}
/// Claimt de lease voor `node` (bijvoorbeeld het adres van deze node): de ene
/// claim van een schrijversleven, bij het openen.
///
/// De eigenaar krijgt een vers 96-bit achtervoegsel: een herstarte node is
/// een nieuwe eigenaar en wacht de lease van zijn vorige leven af, zodat
/// twee processen op één node nooit allebei schrijver zijn. Een verlopen
/// lease overnemen verhoogt de generatie; alleen als er nog nooit een lease
/// stond, begint zij bij 1.
pub fn claim<B: Storage, L: Backend + ?Sized>(
    b: &mut B,
    lease: &mut L,
    node: &str,
    ttl_ms: u64,
    now: Time,
) -> Result<Role> {
    if ttl_ms < MIN_TTL_MS || node.is_empty() || node.len() > 96 || node.contains('#') {
        return Err(Error::State);
    }
    let at = millis(now)?;
    let mut bytes = [0; 32];
    b.random(&mut bytes[..12])?;
    let encoded = hex(&bytes);
    let suffix = core::str::from_utf8(&encoded[..24]).map_err(|_| Error::State)?;
    let mut discovery = Discovery::new(format!("{node}#{suffix}"), ttl_ms);
    let read = lease.read();
    let (leader, previous) = match &read {
        Ok((state, _)) if !state.owner.is_empty() => {
            (Some(string(&state.owner)?), Some(state.generation))
        }
        Ok((state, _)) => (None, Some(state.generation)),
        Err(_) => (None, None),
    };
    // De gevonden lease draagt precies onze eigenaar (alleen zonder echte
    // entropie): `plan_claim` zou hem als de onze vernieuwen, met dezelfde
    // generatie. Een claim is nooit een vernieuwing: een lease die nog loopt
    // is gehouden, een verlopen lease geeft ook dan een hogere generatie.
    let same = match &read {
        Ok((state, _)) if state.owner == discovery.node_addr() => Some(at > state.expires_at),
        _ => None,
    };
    if same == Some(false) {
        return Ok(Role::Reader { leader });
    }
    match discovery.plan_claim(read, at) {
        Claim::Write { prev, mut state } => {
            if let (Some(true), Some(found)) = (same, previous) {
                state.generation = found.saturating_add(1);
            }
            let written = lease.write(&prev, &state);
            match discovery.on_write(&state, written) {
                Ok(()) => {
                    let right = Right(Rc::new(Shared {
                        phase: Cell::new(Phase::Valid(deadline(at, ttl_ms))),
                        token: state.generation,
                        owner: string(discovery.node_addr())?,
                    }));
                    Ok(Role::Writer(Lease {
                        discovery,
                        ttl_ms,
                        confirmed: at,
                        previous,
                        right,
                    }))
                }
                // Een andere node won de race op dezelfde handle.
                Err(hop_discovery::Error::LeaseHeld) => Ok(Role::Reader { leader }),
                Err(e) => Err(unreachable(e)),
            }
        }
        Claim::Fail(hop_discovery::Error::LeaseHeld) => Ok(Role::Reader { leader }),
        Claim::Fail(e) => Err(unreachable(e)),
    }
}
/// De schrijfdeadline: twee derde termijn na de bevestiging op `confirmed`.
fn deadline(confirmed: u64, ttl_ms: u64) -> u64 {
    confirmed.saturating_add(ttl_ms).saturating_sub(ttl_ms / 3)
}
impl Lease {
    /// Het recht van deze claim, voor iedereen die het alleen leest.
    pub fn right(&self) -> Right {
        self.right.clone()
    }
    /// Het fencing-token van deze claim.
    pub fn generation(&self) -> u64 {
        self.right.token()
    }
    /// De eigenaar in de lease: `node#achtervoegsel`.
    pub fn owner(&self) -> &str {
        self.discovery.node_addr()
    }
    /// De generatie die de claim in de store aantrof, `None` als er geen
    /// lease stond. Gelijk aan het lokale token van dit volume: niemand
    /// anders had de lease ertussen (zie [`take_over`]).
    pub fn previous(&self) -> Option<u64> {
        self.previous
    }
    /// De termijn van de lease (ms).
    pub fn ttl_ms(&self) -> u64 {
        self.ttl_ms
    }
    /// Hoe vaak de leasetaak vernieuwt, en hoe lang één store-call van een
    /// vernieuwing hoogstens mag duren (ms): een zesde termijn.
    pub fn every_ms(&self) -> u64 {
        self.ttl_ms / 6
    }
    /// De ene vernieuwing: een voorwaardelijke schrijf op de laatste handle.
    /// Verliest die (412), dan één keer lezen: noemt de lease nog deze
    /// eigenaar en generatie, dan landde een eerdere schrijf zonder dat wij
    /// haar handle zagen en nemen we die over; anders is de lease van een
    /// ander ([`Phase::Lost`]). Een store die niet antwoordt, verandert
    /// niets: het recht loopt af op zijn eigen deadline.
    ///
    /// Publiceert de fase in het [`Right`] en geeft haar terug, gelezen op
    /// `now`. Na `Lost` (ook een ingetrokken recht) geen store-call meer.
    pub fn renew<L: Backend + ?Sized>(&mut self, lease: &mut L, now: Time) -> Phase {
        if self.right.is_lost() {
            return Phase::Lost;
        }
        let Ok(at) = millis(now) else {
            return self.right.phase(u64::MAX);
        };
        let RenewOp::Write { prev, state } = self.discovery.renew_op(at) else {
            // Zonder handle houden wij niets: alleen `claim` maakt een lease.
            self.right.revoke();
            return Phase::Lost;
        };
        let written = lease.write(&prev, &state);
        match self.discovery.on_write(&state, written) {
            Ok(()) => self.confirmed = self.confirmed.max(at),
            Err(hop_discovery::Error::LeaseHeld) => match lease.read() {
                Ok((found, handle))
                    if found.owner == self.discovery.node_addr()
                        && found.generation == self.right.token() =>
                {
                    // Onze eigen eerdere schrijf: zij telt vanaf haar eigen begin.
                    let landed = found.expires_at.saturating_sub(self.ttl_ms);
                    self.confirmed = self.confirmed.max(landed);
                    self.discovery.set_handle(handle, found.generation);
                }
                Err(hop_discovery::Error::Unreachable) => {}
                Ok(_) | Err(_) => {
                    self.right.revoke();
                    return Phase::Lost;
                }
            },
            Err(_) => {}
        }
        self.right
            .publish(Phase::Valid(deadline(self.confirmed, self.ttl_ms)));
        self.right.phase(at)
    }
}
/// Het bestand met het lokale token van een volume (naast de databases).
const TOKEN: &str = "replica-token";
/// Zegt of dit leven aansluit op het vorige leven van dit volume: de
/// generatie die de claim aantrof is het lokale token, dus niemand anders had
/// de lease ertussen. Roep dit na [`claim`], vóór de eerste write.
///
/// `true`: elk lokaal bestand is de waarheid, openen vraagt de store niets;
/// het nieuwe token staat meteen duurzaam vast.
///
/// `false` (een ander had de lease, een leeg volume, of een token dat niet
/// te lezen is): elk lokaal bestand wordt eerst met de store vergeleken, en
/// het token blijft zoals het was tot de host [`settled`] aanroept. Schreef
/// dit het nieuwe token meteen, dan gold een bestand dat in dit leven nooit
/// vergeleken werd (een crash, een jaar dat niemand opende) in het volgende
/// leven ten onrechte als de waarheid, en verving zijn volgende manifest dat
/// van de andere schrijver (12-12-2026).
pub fn take_over<B: Storage>(b: &mut B, lease: &Lease) -> Result<bool> {
    let name = Name::new(TOKEN)?;
    let local = if b.exists(name.cstr()?)? {
        core::str::from_utf8(&local::read(b, &name, 32)?)
            .ok()
            .and_then(|s| s.trim().parse::<u64>().ok())
    } else {
        None
    };
    let continuous = local.is_some_and(|t| t != 0) && local == lease.previous();
    if continuous {
        settled(b, &lease.right())?;
    }
    Ok(continuous)
}
/// Elk lokaal bestand van dit volume is in dit leven met de store vergeleken
/// (of er net uit hersteld; een herstel dat nog loopt, draagt zijn eigen
/// intentie): het volume is vanaf nu van deze lease. Legt het token duurzaam
/// vast, zodat het volgende leven kan aansluiten.
pub fn settled<B: Storage>(b: &mut B, right: &Right) -> Result {
    let name = Name::new(TOKEN)?;
    local::write(b, &name, format!("{}", right.token()).as_bytes())
}
/// De opslag van een lezer: alleen lezen, iedere write is `SQLITE_READONLY`.
///
/// Open SQLite ook zelf read-only; dit is de grens eronder, voor het geval
/// een verbinding of pragma toch probeert te schrijven.
pub struct ReadOnly<'a, B: Storage>(pub &'a mut B);
impl<B: Storage> Storage for ReadOnly<'_, B> {
    fn cooperate(&mut self) -> replica_sqlite::Result {
        self.0.cooperate()
    }
    fn open(&mut self, name: &CStr, flags: OpenFlags) -> replica_sqlite::Result<FileId> {
        if flags.is_writable() || flags.is_create() {
            return Err(replica_sqlite::Error::READONLY);
        }
        self.0.open(name, flags)
    }
    fn close(&mut self, file: FileId) -> replica_sqlite::Result {
        self.0.close(file)
    }
    fn read(&mut self, file: FileId, offset: u64, dst: &mut [u8]) -> replica_sqlite::Result<usize> {
        self.0.read(file, offset, dst)
    }
    fn write(&mut self, _: FileId, _: u64, _: &[u8]) -> replica_sqlite::Result {
        Err(replica_sqlite::Error::READONLY)
    }
    fn truncate(&mut self, _: FileId, _: u64) -> replica_sqlite::Result {
        Err(replica_sqlite::Error::READONLY)
    }
    fn sync(&mut self, _: FileId, _: i32) -> replica_sqlite::Result {
        Err(replica_sqlite::Error::READONLY)
    }
    fn size(&mut self, file: FileId) -> replica_sqlite::Result<u64> {
        self.0.size(file)
    }
    fn remove(&mut self, _: &CStr, _: bool) -> replica_sqlite::Result {
        Err(replica_sqlite::Error::READONLY)
    }
    fn exists(&mut self, name: &CStr) -> replica_sqlite::Result<bool> {
        self.0.exists(name)
    }
    fn random(&mut self, dst: &mut [u8]) -> replica_sqlite::Result {
        self.0.random(dst)
    }
    fn unix_millis(&mut self) -> replica_sqlite::Result<i64> {
        self.0.unix_millis()
    }
}
