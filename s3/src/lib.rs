//! Replica over leans3/SigV4, met dezelfde parkeerbare eigenaar als SQLite.
#![no_std]
#![forbid(unsafe_code)]
extern crate alloc;
use alloc::{boxed::Box, rc::Rc, string::String, vec::Vec};
use core::{cell::Cell, future::Future};
use core::{
    pin::Pin,
    sync::atomic::{AtomicU64, Ordering},
    task::{Context, Poll},
};
use leans3::{AsyncWrite, Client, IoError, Transport};
use replica_core::object::{Batch, Object, Parallel, Replies, Store, StoreError};
use replica_core::writer::{
    Backend, LeaseState,
    discovery::{self, wire},
};
use replica_sqlite::asynchronous::{Cancelled, Suspend};
/// Gelijktijdige segment-GETs van een herstel of compactie, per store. Bunny
/// Storage haalt ongeveer 10 MB/s per stroom; gemeten 05-10 vanaf het LAN met
/// delen van 4 MiB: 1 stroom 10,6, 8 stromen 53 en 16 stromen 69 MB/s,
/// daarboven niet sneller. Wat de hele app tegelijk mag, zegt de [`Gate`].
pub const STREAMS: usize = 16;
/// Segmentbytes die één ronde van één store hoogstens vasthoudt: 16 delen van
/// 4 MiB.
pub const STREAM_BYTES: u64 = 64 << 20;
/// De bytes van één stroom in een ronde: één deel van 4 MiB.
pub const PART_BYTES: u64 = 4 << 20;
/// Stromen van de hele app samen, over alle stores ([`Gate`]). Gemeten 21-11
/// (een host-app op QEMU, een herstel van 304 MiB met 40
/// pollers): 4, 8 en 16 stromen elk 41 tot 43 s; met een draad van 10 ms 272,
/// 264 en 301 s; nergens een mislukte leasevernieuwing. Het kleinste aantal
/// binnen 20 % van het snelste.
pub const APP_STREAMS: usize = 4;
/// Bytes van de rondes van de hele app samen: [`APP_STREAMS`] delen.
pub const APP_STREAM_BYTES: u64 = APP_STREAMS as u64 * PART_BYTES;
/// Sleutels in één LIST-pagina: wat `leans3` per verzoek vraagt (`max-keys`).
const PAGE_KEYS: usize = 1000;
/// Tekens van de reden van een mislukte call ([`Store::detail`]).
const WHY_BYTES: usize = 240;
/// Bits van de bytes in [`Gate::used`]; de stromen staan erboven.
const BYTE_BITS: u32 = 48;
const BYTE_MASK: u64 = (1 << BYTE_BITS) - 1;
/// De poort van een app: hoeveel stromen de rondes van al zijn stores samen
/// hebben, en hoeveel bytes ze samen vasthouden. Elke `S3` van de app krijgt
/// dezelfde mee ([`S3::new`]); per store blijft [`S3::streams`] de grens.
///
/// Wat telt: de verbindingen van een ronde (de vaste plus de extra) en de
/// bytes van die ronde, vanaf de ronde tot de store ze teruggeeft (de eerste
/// call die geen ronde is, [`S3::rest`], of de drop). Wat niet telt: de ene
/// vaste verbinding van elke store buiten een ronde, de lease en een ronde
/// die geen twee stromen kreeg (die haalt na elkaar op over de vaste
/// verbinding). Een store kan dus altijd verder, één deel tegelijk.
///
/// Eén atomic voor beide tellers (stromen boven, bytes onder), zodat ze samen
/// één waarde zijn; zo mag de poort een `static` zijn, ook op een host met
/// threads.
#[derive(Debug)]
pub struct Gate {
    streams: usize,
    bytes: u64,
    used: AtomicU64,
}
impl Gate {
    /// Een poort voor `streams` stromen en `bytes` bytes (hoogstens 2^16 - 1
    /// stromen en 2^48 - 1 bytes); bijvoorbeeld [`APP_STREAMS`] en
    /// [`APP_STREAM_BYTES`].
    #[must_use]
    pub const fn new(streams: usize, bytes: u64) -> Self {
        Self {
            streams: if streams > 0xffff { 0xffff } else { streams },
            bytes: if bytes > BYTE_MASK { BYTE_MASK } else { bytes },
            used: AtomicU64::new(0),
        }
    }
    /// De stromen en bytes die nu vrij zijn.
    pub fn free(&self) -> (usize, u64) {
        let (streams, bytes) = unpack(self.used.load(Ordering::Relaxed));
        (
            self.streams.saturating_sub(streams),
            self.bytes.saturating_sub(bytes),
        )
    }
    /// Neemt hoogstens `streams` en `bytes`, zoveel als er vrij is.
    fn take(&self, streams: usize, bytes: u64) -> (usize, u64) {
        let mut got = (0, 0);
        let _ = self
            .used
            .fetch_update(Ordering::Relaxed, Ordering::Relaxed, |used| {
                let (s, b) = unpack(used);
                got = (
                    streams.min(self.streams.saturating_sub(s)),
                    bytes.min(self.bytes.saturating_sub(b)),
                );
                Some(pack(s + got.0, b + got.1))
            });
        got
    }
    /// Geeft terug wat [`Gate::take`] gaf.
    fn give(&self, streams: usize, bytes: u64) {
        let _ = self
            .used
            .fetch_update(Ordering::Relaxed, Ordering::Relaxed, |used| {
                let (s, b) = unpack(used);
                Some(pack(s.saturating_sub(streams), b.saturating_sub(bytes)))
            });
    }
}
fn pack(streams: usize, bytes: u64) -> u64 {
    ((streams as u64) << BYTE_BITS) | (bytes & BYTE_MASK)
}
fn unpack(used: u64) -> (usize, u64) {
    ((used >> BYTE_BITS) as usize, used & BYTE_MASK)
}
/// Wat één store van de [`Gate`] heeft. De drop geeft het terug, op elk pad.
struct Permit {
    gate: &'static Gate,
    /// De vaste verbinding plus de extra van de ronde, of nul buiten een ronde.
    streams: usize,
    /// De bytes van de laatste ronde.
    bytes: u64,
}
impl Permit {
    fn give_bytes(&mut self) {
        self.gate.give(0, core::mem::take(&mut self.bytes));
    }
    fn give_all(&mut self) {
        self.gate.give(
            core::mem::take(&mut self.streams),
            core::mem::take(&mut self.bytes),
        );
    }
}
impl Drop for Permit {
    fn drop(&mut self) {
        self.give_all();
    }
}
/// Een verbinding die haar verzoeken telt: elke LIST-pagina en elke
/// herkansing is er één ([`Store::requests`]).
struct Counted<T> {
    inner: T,
    sent: Rc<Cell<u64>>,
}
impl<T: Transport> Transport for Counted<T> {
    type Response = T::Response;
    fn send(
        &mut self,
        request: leans3::Request<'_, '_>,
    ) -> impl Future<Output = Result<Self::Response, IoError>> {
        self.sent.set(self.sent.get().wrapping_add(1));
        self.inner.send(request)
    }
}
/// Eén client en wachtbrug met hun eigen verbindingen; annulering maakt deze
/// eigenaar onbruikbaar. Een herstel of compactie haalt tot [`STREAMS`]
/// segmenten tegelijk op, ieder over een eigen verbinding, binnen de
/// [`Gate`] van de app.
pub struct S3<T, W> {
    client: Client,
    transport: Counted<T>,
    /// De extra verbindingen van de rondes (`get_all`); ze vallen bij de
    /// eerste andere call ([`S3::rest`]), niet op een klok.
    extra: Vec<Counted<T>>,
    open: Box<dyn FnMut() -> T>,
    /// Elk verzoek dat een verbinding van deze store verstuurde.
    sent: Rc<Cell<u64>>,
    streams: usize,
    budget: u64,
    permit: Permit,
    wait: W,
    poisoned: bool,
    /// Sleutel, ETag en eerste waarneming (ms) van een lease-ghost.
    ghost: Option<(String, String, u64)>,
    /// Waarom de laatste data-call mislukte ([`Store::detail`]).
    why: Option<String>,
}
impl<T: Transport, W: Suspend> S3<T, W> {
    /// `open` maakt één verbinding, bijvoorbeeld `leans3http::Http` over
    /// Lean's `WebDial`; TLS, DNS en termijnen zijn van dat transport. De
    /// eerste gaat meteen open, de rest pas als een herstel of compactie
    /// tegelijk ophaalt: [`STREAMS`] stromen, samen [`STREAM_BYTES`], en
    /// alleen zoveel als `gate` (de poort van de hele app) vrij heeft.
    pub fn new(
        client: Client,
        mut open: impl FnMut() -> T + 'static,
        wait: W,
        gate: &'static Gate,
    ) -> Result<Self, StoreError> {
        let sent = Rc::new(Cell::new(0));
        let out = Self {
            client,
            transport: Counted {
                inner: open(),
                sent: Rc::clone(&sent),
            },
            extra: Vec::new(),
            open: Box::new(open),
            sent,
            streams: STREAMS,
            budget: STREAM_BYTES,
            permit: Permit {
                gate,
                streams: 0,
                bytes: 0,
            },
            wait,
            poisoned: false,
            ghost: None,
            why: None,
        };
        out.ready()?;
        Ok(out)
    }
    /// Een andere grens dan [`STREAMS`] en [`STREAM_BYTES`] voor deze store;
    /// één stroom haalt na elkaar op. De [`Gate`] blijft erboven gelden.
    #[must_use]
    pub fn streams(mut self, streams: usize, bytes: u64) -> Self {
        self.streams = streams.max(1);
        self.budget = bytes;
        self
    }
    /// Het einde van de rondes: de extra verbindingen vallen (dicht) en wat
    /// de store van de [`Gate`] had, gaat terug. Elke call die geen
    /// `get_all` is (PUT, GET, LIST, DELETE) doet dit zelf, de lease niet;
    /// core's `restore::stage` roept het aan via `Store::rest` zodra een
    /// herstel klaar is, zodat niemand op de volgende call wacht.
    pub fn rest(&mut self) {
        self.extra.clear();
        self.permit.give_all();
    }
    fn ready(&self) -> Result<(), StoreError> {
        if self.poisoned {
            return Err(StoreError::Cancelled);
        }
        if self.client.now.is_none_or(|now| now() < 1_577_836_800)
            || self.client.endpoint.is_empty()
            || self.client.bucket.is_empty()
            || self.client.region.is_empty()
            || self.client.access_key_id.is_empty()
            || self.client.secret_access_key.is_empty()
        {
            return Err(StoreError::Configuration);
        }
        Ok(())
    }
    /// De directe kindprefixen onder `prefix`. Zonder `after` alle, in zoveel
    /// pagina's als nodig, of [`StoreError::Limit`] boven `limit`; met `after`
    /// één pagina in één verzoek, en of er meer zijn.
    fn children(
        &mut self,
        prefix: &str,
        after: Option<&str>,
        limit: usize,
    ) -> Result<(Vec<String>, bool), StoreError> {
        self.rest();
        self.why = None;
        self.ready()?;
        if limit == 0 || limit > replica_core::manifest::MAX_COMMITS {
            return Err(StoreError::Limit);
        }
        let listed = match after {
            Some(after) => self.wait.wait(self.client.list_directories_first(
                &mut self.transport,
                prefix,
                after,
                limit,
            )),
            None => self.wait.wait(self.client.list_directories(
                &mut self.transport,
                prefix,
                limit,
            )),
        };
        match listed {
            Ok(Ok((keys, more))) => {
                if keys.iter().any(|key| {
                    key.len() <= prefix.len()
                        || !key.starts_with(prefix)
                        || !key.ends_with('/')
                        || key[prefix.len()..key.len() - 1].contains('/')
                }) {
                    let why = "LIST with delimiter: a prefix that is not a direct child";
                    return Err(self.refuse(StoreError::Transport, why));
                }
                if more && after.is_none() {
                    let why = "LIST with delimiter: more child prefixes than the limit";
                    return Err(self.refuse(StoreError::Limit, why));
                }
                Ok((keys, more))
            }
            Ok(Err(e)) => Err(self.fail(e)),
            Err(_) => {
                self.poisoned = true;
                Err(StoreError::Cancelled)
            }
        }
    }
    /// De fout van `leans3` als [`StoreError`], met zijn tekst bewaard
    /// voor [`Store::detail`]: de operatie en de reden.
    ///
    /// Van een statusantwoord blijven alleen de operatie, de sleutel, de code
    /// en het `<Code>`-element over: de body van een 403 draagt de
    /// toegangssleutel, de te tekenen tekst en de handtekening (13-12-2026,
    /// review van 4.0.3). Geen stuurtekens, hoogstens [`WHY_BYTES`].
    fn fail(&mut self, e: leans3::Error) -> StoreError {
        let text = match &e {
            leans3::Error::Status(s) => {
                let body = core::str::from_utf8(&s.body).unwrap_or("");
                let code = body
                    .split_once("<Code>")
                    .and_then(|(_, rest)| rest.split_once("</Code>"));
                let code = code.map_or("", |(code, _)| code);
                alloc::format!("leans3: {:?} {}: status {} {code}", s.op, s.key, s.code)
            }
            e => alloc::format!("{e}"),
        };
        let clean = text.chars().filter(|c| !c.is_control()).take(WHY_BYTES);
        self.why = Some(clean.collect());
        map(e)
    }
    /// Een antwoord dat de store zelf weigert (een grens, een sleutel buiten
    /// de prefix), met de reden bewaard voor [`Store::detail`].
    fn refuse(&mut self, error: StoreError, why: &str) -> StoreError {
        self.why = Some(String::from(why));
        error
    }
    /// De sleutels onder `prefix`, hoogstens `limit`. `complete`: alles, in
    /// zoveel pagina's als nodig, of [`StoreError::Limit`]. Anders de eerste
    /// batch: tot één pagina (1.000 sleutels) in precies één verzoek.
    fn objects(&mut self, prefix: &str, limit: usize, complete: bool) -> Result<Batch, StoreError> {
        self.rest();
        self.why = None;
        self.ready()?;
        if limit == 0 || limit > replica_core::manifest::MAX_COMMITS {
            return Err(StoreError::Limit);
        }
        let listed = if complete || limit > PAGE_KEYS {
            self.wait
                .wait(self.client.list(&mut self.transport, prefix, limit))
        } else {
            self.wait
                .wait(self.client.list_first(&mut self.transport, prefix, limit))
        };
        let (keys, truncated) = match listed {
            Ok(Ok(found)) => found,
            Ok(Err(e)) => return Err(self.fail(e)),
            Err(_) => {
                self.poisoned = true;
                return Err(StoreError::Cancelled);
            }
        };
        if complete && truncated {
            return Err(self.refuse(StoreError::Limit, "LIST: more keys than the limit"));
        }
        let mut out = Vec::new();
        out.try_reserve_exact(keys.len())
            .map_err(|_| StoreError::Limit)?;
        for key in keys {
            // De XML-parser begrenst de sleutellengte; hier bewaken we de namespace.
            if !key.starts_with(prefix) {
                return Err(self.refuse(StoreError::Transport, "LIST: a key outside the prefix"));
            }
            out.push(Object { key, size: None });
        }
        Ok(Batch {
            objects: out,
            more: truncated,
        })
    }
}
impl<T: Transport, W: Suspend> S3<T, W> {
    /// Hoeveel verbindingen deze ronde krijgt: wat de store al had, aangevuld
    /// uit de [`Gate`] tot het aantal sleutels, met de extra verbindingen die
    /// daarbij horen geopend. De bytes van de vorige ronde zijn verbruikt
    /// (core vraagt een nieuwe ronde pas als de vorige op is) en gaan eerst
    /// terug.
    fn widen(&mut self, keys: &[(&str, usize)]) -> Result<usize, StoreError> {
        self.permit.give_bytes();
        if keys.len() < 2 {
            return Ok(1);
        }
        let held = self.permit.streams;
        if held < keys.len() {
            let (got, _) = self.permit.gate.take(keys.len() - held, 0);
            if held + got < 2 {
                // Geen tweede stroom: na elkaar, buiten de poort.
                self.permit.gate.give(got, 0);
                return Ok(1);
            }
            self.permit.streams = held + got;
        }
        let width = self.permit.streams.min(keys.len());
        let more = width - 1;
        if self.extra.len() < more {
            self.extra
                .try_reserve_exact(more - self.extra.len())
                .map_err(|_| StoreError::Limit)?;
            while self.extra.len() < more {
                self.extra.push(Counted {
                    inner: (self.open)(),
                    sent: Rc::clone(&self.sent),
                });
            }
        }
        let bytes = keys.iter().fold(0u64, |sum, &(_, limit)| {
            sum.saturating_add(u64::try_from(limit).unwrap_or(u64::MAX))
        });
        let (_, got) = self.permit.gate.take(0, bytes);
        self.permit.bytes = got;
        Ok(width)
    }
    /// Eén GET over de vaste verbinding; de extra blijven staan.
    fn fetch(&mut self, key: &str, limit: usize) -> Result<Vec<u8>, StoreError> {
        self.ready()?;
        if limit > replica_core::segment::MAX_BYTES {
            return Err(StoreError::Limit);
        }
        let mut sink = Sink {
            bytes: Vec::new(),
            limit,
            limited: false,
        };
        let result = self
            .wait
            .wait(self.client.get_to(&mut self.transport, key, &mut sink));
        match result {
            Err(_) => {
                self.poisoned = true;
                Err(StoreError::Cancelled)
            }
            Ok(_) if sink.limited => {
                Err(self.refuse(StoreError::Limit, "GET: the body exceeds its limit"))
            }
            Ok(Err(e)) => Err(self.fail(e)),
            Ok(Ok(_)) => Ok(sink.bytes),
        }
    }
    /// Eén GET per sleutel tegelijk, over de vaste en de extra verbindingen
    /// (er zijn er genoeg: [`S3::widen`]).
    fn fetch_all(&mut self, keys: &[(&str, usize)]) -> Result<Replies, StoreError> {
        if keys.len() > self.extra.len() + 1 {
            return Err(StoreError::Limit);
        }
        let mut sinks = Vec::new();
        sinks
            .try_reserve_exact(keys.len())
            .map_err(|_| StoreError::Limit)?;
        for &(_, limit) in keys {
            sinks.push(Sink {
                bytes: Vec::new(),
                limit,
                limited: false,
            });
        }
        let transports = core::iter::once(&mut self.transport).chain(self.extra.iter_mut());
        let gets = transports
            .zip(sinks.iter_mut())
            .zip(keys)
            .map(|((transport, sink), &(key, _))| (transport, key, sink));
        let replies = match self.wait.wait(self.client.get_to_all(gets)) {
            Ok(Ok(replies)) => replies,
            Ok(Err(e)) => return Err(self.fail(e)),
            Err(_) => {
                self.poisoned = true;
                return Err(StoreError::Cancelled);
            }
        };
        let mut out = Vec::new();
        out.try_reserve_exact(keys.len())
            .map_err(|_| StoreError::Limit)?;
        for (sink, reply) in sinks.into_iter().zip(replies) {
            out.push(match reply {
                _ if sink.limited => {
                    Err(self.refuse(StoreError::Limit, "GET: the body exceeds its limit"))
                }
                Ok(_) => Ok(sink.bytes),
                Err(e) => Err(self.fail(e)),
            });
        }
        Ok(out)
    }
}
impl<T: Transport, W: Suspend> S3<T, W> {
    /// De schrijverlease op `key` in deze bucket, via dezelfde client en
    /// hetzelfde transport (zie `replica_core::writer`). `ttl_ms` is de
    /// lease-TTL: zo lang moet een ghost onveranderd blijven vóór overname.
    /// De lease gaat buiten de [`Gate`] om en laat de extra verbindingen van
    /// een ronde staan: een vernieuwing midden in een herstel wacht nergens
    /// op en breekt het herstel niet af.
    pub fn lease<'a>(&'a mut self, key: &'a str, ttl_ms: u64) -> Lease<'a, T, W> {
        Lease {
            s3: self,
            key,
            ttl_ms,
        }
    }
}
/// Het CAS-protocol van de hop-lease op S3: GET geeft de lease met zijn ETag,
/// PUT met `If-None-Match: *` maakt aan, PUT of DELETE met `If-Match` vervangt
/// of verwijdert, en 412 (of 409) is "gehouden". Na een 412 op een geciteerde
/// ETag volgt één poging met de kale (Hetzner, Ceph RGW).
/// Bunny Storage kan een "ghost" geven: GET 404 terwijl HEAD 200 en de
/// aanmaak 412 zegt. Bleef die ETag een TTL onveranderd, dan is hij van
/// niemand en volgt een overname op die ETag (gemeten 08-09-2026 in Hop).
///
/// Elke andere fout is "onbereikbaar": nooit bewijs dat de lease vrij is.
pub struct Lease<'a, T, W> {
    s3: &'a mut S3<T, W>,
    key: &'a str,
    ttl_ms: u64,
}
impl<T: Transport, W: Suspend> Lease<'_, T, W> {
    fn put(&mut self, prev: &str, body: &[u8]) -> discovery::Result<String> {
        self.s3.ready().map_err(|_| discovery::Error::Unreachable)?;
        let options = if prev.is_empty() {
            leans3::PutOptions {
                content_type: "application/json",
                if_none_match: "*",
                ..leans3::PutOptions::default()
            }
        } else {
            leans3::PutOptions {
                content_type: "application/json",
                if_match: prev,
                ..leans3::PutOptions::default()
            }
        };
        let key = self.key;
        let sent = once_more(self.s3, |s3| {
            s3.wait
                .wait(s3.client.put(&mut s3.transport, key, body, &options))
        });
        let s3 = &mut *self.s3;
        match sent {
            // Zonder ETag kan niemand de volgende CAS doen.
            Ok(Ok(Some(etag))) if !etag.is_empty() => Ok(etag),
            Ok(Err(leans3::Error::PreconditionFailed)) => Err(discovery::Error::LeaseHeld),
            Ok(_) => Err(discovery::Error::Unreachable),
            Err(_) => {
                s3.poisoned = true;
                Err(discovery::Error::Unreachable)
            }
        }
    }
    fn put_unquoting(&mut self, prev: &str, body: &[u8]) -> discovery::Result<String> {
        match (self.put(prev, body), wire::strip_quotes(prev)) {
            (Err(discovery::Error::LeaseHeld), Some(bare)) => self.put(bare, body),
            (result, _) => result,
        }
    }
    /// De ETag van een ghost die een TTL lang dezelfde bleef.
    fn ghost(&mut self) -> Option<String> {
        self.s3.ready().ok()?;
        let s3 = &mut *self.s3;
        let etag = match s3.wait.wait(s3.client.head(&mut s3.transport, self.key)) {
            Ok(Ok(etag)) if !etag.is_empty() => etag,
            Ok(_) => return None,
            Err(_) => {
                s3.poisoned = true;
                return None;
            }
        };
        let now = s3.client.now.map(|now| now().saturating_mul(1000))?;
        match &s3.ghost {
            Some((key, seen, since)) if key == self.key && *seen == etag => {
                (now.saturating_sub(*since) >= self.ttl_ms).then_some(etag)
            }
            _ => {
                s3.ghost = Some((String::from(self.key), etag, now));
                None
            }
        }
    }
    fn delete_if(&mut self, handle: &str) -> discovery::Result {
        self.s3.ready().map_err(|_| discovery::Error::Unreachable)?;
        let options = leans3::DeleteOptions { if_match: handle };
        let key = self.key;
        let sent = once_more(self.s3, |s3| {
            s3.wait
                .wait(s3.client.delete(&mut s3.transport, key, &options))
        });
        let s3 = &mut *self.s3;
        match sent {
            Ok(Ok(())) => Ok(()),
            Ok(Err(leans3::Error::NotFound)) => Err(discovery::Error::NoLease),
            Ok(Err(leans3::Error::PreconditionFailed)) => Err(discovery::Error::LeaseHeld),
            Ok(Err(_)) => Err(discovery::Error::Unreachable),
            Err(_) => {
                s3.poisoned = true;
                Err(discovery::Error::Unreachable)
            }
        }
    }
}
impl<T: Transport, W: Suspend> Backend for Lease<'_, T, W> {
    fn read(&mut self) -> discovery::Result<(LeaseState, String)> {
        // Een leasefout draagt geen reden van een eerdere data-call mee.
        self.s3.why = None;
        self.s3.ready().map_err(|_| discovery::Error::Unreachable)?;
        let s3 = &mut *self.s3;
        let (body, etag) = match s3.wait.wait(s3.client.get(&mut s3.transport, self.key)) {
            Ok(Ok(found)) => found,
            Ok(Err(leans3::Error::NotFound)) => return Err(discovery::Error::NoLease),
            Ok(Err(_)) => return Err(discovery::Error::Unreachable),
            Err(_) => {
                s3.poisoned = true;
                return Err(discovery::Error::Unreachable);
            }
        };
        // Een onleesbare lease is geen bewijs dat hij vrij is.
        let state = wire::decode(&body).map_err(|_| discovery::Error::Unreachable)?;
        match etag {
            Some(etag) if !etag.is_empty() => {
                s3.ghost = None;
                Ok((state, etag))
            }
            _ => Err(discovery::Error::Unreachable),
        }
    }
    fn write(&mut self, prev: &str, state: &LeaseState) -> discovery::Result<String> {
        let body = wire::encode(state).map_err(|_| discovery::Error::Unreachable)?;
        let mut result = self.put_unquoting(prev, &body);
        if result == Err(discovery::Error::LeaseHeld)
            && prev.is_empty()
            && let Some(handle) = self.ghost()
        {
            // De lees zei "geen lease", de aanmaak "bestaat", en HEAD toont
            // een object dat een TTL stilstond: van niemand.
            result = self.put_unquoting(&handle, &body);
        }
        if result.is_ok() {
            self.s3.ghost = None;
        }
        result
    }
    fn delete(&mut self, handle: &str) -> discovery::Result {
        if handle.is_empty() {
            return Err(discovery::Error::LeaseHeld);
        }
        match (self.delete_if(handle), wire::strip_quotes(handle)) {
            (Err(discovery::Error::LeaseHeld), Some(bare)) => self.delete_if(bare),
            (result, _) => result,
        }
    }
}
/// Faalde een verzoek op een verbinding die dicht bleek (gesloten, gereset,
/// of de stroom eindigde zonder antwoord)?
fn is_closed(e: &leans3::Error) -> bool {
    matches!(
        e,
        leans3::Error::Transport {
            source: IoError::Closed | IoError::UnexpectedEof,
            ..
        }
    )
}
/// Eén PUT of DELETE met zijn body in het geheugen, en één nieuwe poging als
/// de verbinding dicht bleek binnen dezelfde seconde (op de signeerklok).
///
/// Een keep-alive-verbinding die een tijd stil was, is vaak al dicht aan de
/// kant van S3; het eerste verzoek erop faalt dan meteen zonder de store te
/// bereiken. `leanhttp` speelt zo'n verzoek alleen opnieuw af voor GET en
/// HEAD, dus faalde een lease-vrijgave of een manifest-PUT na een stilte
/// (een host-app: de opvolger wachtte de hele TTL). Opnieuw is
/// hier veilig: een PUT van dezelfde bytes naar dezelfde sleutel is
/// idempotent; een tweede `If-None-Match: *` op een geland eerste geeft 412
/// ([`StoreError::Exists`], `object::publish` leest dan terug); een tweede
/// `If-Match` op een geland eerste geeft 412 (de lease heroverd via
/// `Renewed::Reclaim`); een tweede DELETE vindt niets (succes). Alleen een
/// snelle sluiting: een call die lang liep en dan brak, gaat niet opnieuw,
/// zodat de controle van de schrijfdeadline vlak vóór de call blijft gelden.
fn once_more<T: Transport, W: Suspend, R>(
    s3: &mut S3<T, W>,
    mut call: impl FnMut(&mut S3<T, W>) -> Result<Result<R, leans3::Error>, Cancelled>,
) -> Result<Result<R, leans3::Error>, Cancelled> {
    let clock = s3.client.now;
    let started = clock.map(|now| now());
    let first = call(s3)?;
    let quick = match (clock, started) {
        (Some(now), Some(at)) => now().saturating_sub(at) <= 1,
        _ => false,
    };
    match first {
        Err(ref e) if quick && is_closed(e) && s3.ready().is_ok() => call(s3),
        first => Ok(first),
    }
}
fn map(e: leans3::Error) -> StoreError {
    match e {
        leans3::Error::NotFound => StoreError::Missing,
        leans3::Error::Status(s) if matches!(s.code, 401 | 403) => StoreError::Denied,
        leans3::Error::ObjectTooLarge { .. }
        | leans3::Error::ListPageTooLarge
        | leans3::Error::OutOfMemory => StoreError::Limit,
        leans3::Error::EndpointRequired
        | leans3::Error::BucketRequired
        | leans3::Error::KeyRequired
        | leans3::Error::EndpointIncomplete
        | leans3::Error::EndpointScheme
        | leans3::Error::ClockRequired
        | leans3::Error::ListMaxZero => StoreError::Configuration,
        _ => StoreError::Transport,
    }
}
impl<T: Transport, W: Suspend> Store for S3<T, W> {
    fn directories(
        &mut self,
        prefix: &str,
        limit: usize,
    ) -> Result<Vec<alloc::string::String>, StoreError> {
        self.children(prefix, None, limit).map(|(found, _)| found)
    }
    /// Eén pagina kindprefixen in precies één verzoek, vanaf de prefix na
    /// `after`: `start-after` op de sleutel vlak na alles onder `after` (het
    /// teken na `/`). Altijd met de volle paginamaat: Bunny deed over een
    /// delimiterpagina van vijf sleutels 26 s en over een van duizend 1 s
    /// (GEMETEN 13-12-2026).
    fn directories_after(
        &mut self,
        prefix: &str,
        after: &str,
        limit: usize,
    ) -> Result<(Vec<String>, bool), StoreError> {
        let mut from = String::new();
        if let Some(child) = after.strip_suffix('/') {
            from.try_reserve_exact(child.len() + 1)
                .map_err(|_| StoreError::Limit)?;
            from.push_str(child);
            from.push('0');
        }
        let (mut found, more) = self.children(prefix, Some(&from), PAGE_KEYS)?;
        let more = more || found.len() > limit;
        found.truncate(limit);
        Ok((found, more))
    }
    /// De eerste sleutels: tot één pagina in precies één verzoek, met `more`
    /// zoals de store het zegt (ook bij een kleinere pagina dan gevraagd).
    fn list_batch(&mut self, prefix: &str, limit: usize) -> Result<Batch, StoreError> {
        self.objects(prefix, limit, false)
    }
    fn requests(&self) -> Option<u64> {
        Some(self.sent.get())
    }
    fn put(&mut self, key: &str, bytes: &[u8]) -> Result<(), StoreError> {
        self.rest();
        self.why = None;
        self.ready()?;
        if bytes.len() > replica_core::segment::MAX_BYTES {
            return Err(StoreError::Limit);
        }
        let options = leans3::PutOptions::default();
        match once_more(self, |s3| {
            s3.wait
                .wait(s3.client.put(&mut s3.transport, key, bytes, &options))
        }) {
            Ok(Ok(_)) => Ok(()),
            Ok(Err(e)) => Err(self.fail(e)),
            Err(_) => {
                self.poisoned = true;
                Err(StoreError::Cancelled)
            }
        }
    }
    /// `If-None-Match: *`, zoals de aanmaak van de lease: 412 (of 409) is
    /// [`StoreError::Exists`], het bestaande object blijft staan.
    fn put_new(&mut self, key: &str, bytes: &[u8]) -> Result<(), StoreError> {
        self.rest();
        self.why = None;
        self.ready()?;
        if bytes.len() > replica_core::segment::MAX_BYTES {
            return Err(StoreError::Limit);
        }
        let options = leans3::PutOptions {
            if_none_match: "*",
            ..leans3::PutOptions::default()
        };
        match once_more(self, |s3| {
            s3.wait
                .wait(s3.client.put(&mut s3.transport, key, bytes, &options))
        }) {
            Ok(Ok(_)) => Ok(()),
            Ok(Err(leans3::Error::PreconditionFailed)) => Err(StoreError::Exists),
            Ok(Err(e)) => Err(self.fail(e)),
            Err(_) => {
                self.poisoned = true;
                Err(StoreError::Cancelled)
            }
        }
    }
    /// Deze store's grens, en niet meer dan de [`Gate`] nu geeft: wat de
    /// store al heeft plus wat vrij is (één stroom altijd). De aanroeper
    /// (core's prefetch) vraagt dit vlak vóór zijn `get_all`, zonder wachten
    /// ertussen, dus wat hij plant is dan nog vrij.
    fn parallel(&self) -> Parallel {
        let (streams, bytes) = self.permit.gate.free();
        Parallel {
            requests: self
                .streams
                .min(self.permit.streams.saturating_add(streams))
                .max(1),
            bytes: self.budget.min(self.permit.bytes.saturating_add(bytes)),
        }
    }
    /// Eén GET per verbinding, samen in één wachtbeurt (`leans3`'s
    /// `get_to_all`); ieder met zijn eigen begrensde sink. Ontbrekende
    /// verbindingen gaan nu pas open, zoveel als de [`Gate`] geeft; ze blijven
    /// voor de volgende ronde tot [`S3::rest`]. Geeft de poort er minder dan
    /// sleutels, dan gaat de ronde in stukken; zonder twee stromen na elkaar
    /// over de vaste verbinding. Annulering vergiftigt de hele eigenaar, zoals
    /// bij `get`.
    fn get_all(&mut self, keys: &[(&str, usize)]) -> Result<Replies, StoreError> {
        self.why = None;
        self.ready()?;
        if keys.len() > self.streams
            || keys
                .iter()
                .any(|&(_, limit)| limit > replica_core::segment::MAX_BYTES)
        {
            return Err(StoreError::Limit);
        }
        let mut out = Vec::new();
        out.try_reserve_exact(keys.len())
            .map_err(|_| StoreError::Limit)?;
        let width = self.widen(keys)?;
        for round in keys.chunks(width) {
            if let [(key, limit)] = round {
                out.push(self.fetch(key, *limit));
                continue;
            }
            for reply in self.fetch_all(round)? {
                out.push(reply);
            }
        }
        Ok(out)
    }
    /// Zie [`S3::rest`].
    fn rest(&mut self) {
        S3::rest(self);
    }
    /// De tekst van `leans3` bij de laatste mislukte data-call (de operatie
    /// en de reden, bijvoorbeeld welke controle van een LIST-pagina), of
    /// waarom deze store het antwoord zelf weigerde.
    fn detail(&mut self) -> Option<String> {
        self.why.take()
    }
    fn get(&mut self, key: &str, limit: usize) -> Result<Vec<u8>, StoreError> {
        self.rest();
        self.why = None;
        self.fetch(key, limit)
    }
    fn delete(&mut self, key: &str) -> Result<(), StoreError> {
        self.rest();
        self.why = None;
        self.ready()?;
        let options = leans3::DeleteOptions::default();
        match once_more(self, |s3| {
            s3.wait
                .wait(s3.client.delete(&mut s3.transport, key, &options))
        }) {
            Ok(Ok(())) | Ok(Err(leans3::Error::NotFound)) => Ok(()),
            Ok(Err(e)) => Err(self.fail(e)),
            Err(_) => {
                self.poisoned = true;
                Err(StoreError::Cancelled)
            }
        }
    }
    fn list(&mut self, prefix: &str, limit: usize) -> Result<Vec<Object>, StoreError> {
        self.objects(prefix, limit, true).map(|all| all.objects)
    }
}
struct Sink {
    bytes: Vec<u8>,
    limit: usize,
    limited: bool,
}
impl AsyncWrite for Sink {
    fn poll_write(
        self: Pin<&mut Self>,
        _: &mut Context<'_>,
        bytes: &[u8],
    ) -> Poll<Result<usize, IoError>> {
        let this = self.get_mut();
        let Some(end) = this
            .bytes
            .len()
            .checked_add(bytes.len())
            .filter(|end| *end <= this.limit)
        else {
            this.limited = true;
            return Poll::Ready(Err(IoError::Other("replica object budget")));
        };
        if end > this.bytes.capacity() {
            let target = end.next_power_of_two().min(this.limit);
            if this
                .bytes
                .try_reserve_exact(target - this.bytes.len())
                .is_err()
            {
                this.limited = true;
                return Poll::Ready(Err(IoError::Other("replica allocation")));
            }
        }
        this.bytes.extend_from_slice(bytes);
        Poll::Ready(Ok(bytes.len()))
    }
}
