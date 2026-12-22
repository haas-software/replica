#![allow(dead_code, clippy::unwrap_used)]
use replica_core::{
    object::{Batch, Object, Parallel, Replies, Store, StoreError},
    time::Time,
    writer::{LeaseState, MemBackend, Right, Role, claim},
};
use replica_sqlite::{Error, FileId, OpenFlags, Result, Storage};
use std::{collections::BTreeMap, ffi::CStr};
pub(crate) mod node;
/// Een schrijver zonder lease-einde: elke PUT en DELETE mag, met dit token.
pub(crate) struct Open(pub u64);
impl<B, S> replica_core::maintenance::Fence<B, S> for Open {
    fn token(&self) -> u64 {
        self.0
    }
    fn write(&mut self, _: &mut B) -> replica_core::Result {
        Ok(())
    }
    fn deletes(&mut self, _: &mut B, _: &mut S) -> replica_core::Result {
        Ok(())
    }
}
#[derive(Clone, Default)]
pub(crate) struct Bucket {
    pub data: BTreeMap<String, Vec<u8>>,
    pub put_reply_lost: bool,
    pub fail_put_match: Option<String>,
    pub fail_before_put: bool,
    pub deleted: Vec<String>,
    pub fail_delete: Option<usize>,
    pub fail_after_delete: bool,
    pub get_error: Option<StoreError>,
    /// Een sleuteldeel en hoe vaak een GET daarop nog met transport faalt,
    /// zoals een gestroomde body die halverwege breekt.
    pub get_flaky: Option<(String, usize)>,
    /// Zonder waarde haalt de bucket na elkaar op, zoals een gewone store.
    pub parallel: Option<Parallel>,
    /// Iedere ronde van `get_all`: de sleutels en hun grenzen.
    pub rounds: Vec<Vec<(String, usize)>>,
    /// Hoe vaak [`Store::rest`] kwam.
    pub rests: usize,
    /// The key of every PUT that reached the store (also one whose reply was lost).
    pub puts: Vec<String>,
    /// A part of a key: the next PUT on a key that contains it times out at
    /// the client ([`StoreError::Transport`]) and stays on its way
    /// ([`Bucket::flying`]) until the server commits it ([`Bucket::land`]).
    /// A timed-out PUT is not a cancelled PUT.
    pub late: Option<String>,
    /// The PUTs on their way: key, bytes, and whether it was a `put_new`.
    pub flying: Vec<(String, Vec<u8>, bool)>,
    /// Every call that reached the store: PUT, GET, DELETE and LIST.
    pub calls: usize,
    /// The prefix of every listing, in order.
    pub listed: Vec<String>,
    /// A store that gives short pages: at most this many keys per
    /// `list_batch`, with "there is more".
    pub page: Option<usize>,
}
impl Bucket {
    /// The server commits every PUT that was on its way, in order. A
    /// conditional PUT (`put_new`) on a key that exists by now is refused,
    /// as `If-None-Match: *` is. Returns how many landed.
    pub(crate) fn land(&mut self) -> usize {
        let mut landed = 0;
        for (key, bytes, new) in std::mem::take(&mut self.flying) {
            if new && self.data.contains_key(&key) {
                continue;
            }
            self.puts.push(key.clone());
            self.data.insert(key, bytes);
            landed += 1;
        }
        landed
    }
    /// Is this PUT the one that lands late? Then it is on its way from here.
    fn hold(&mut self, key: &str, bytes: &[u8], new: bool) -> bool {
        if !self.late.as_ref().is_some_and(|part| key.contains(part)) {
            return false;
        }
        self.late = None;
        self.flying.push((key.into(), bytes.to_vec(), new));
        true
    }
}
impl Store for Bucket {
    fn parallel(&self) -> Parallel {
        self.parallel.unwrap_or(Parallel {
            requests: 1,
            bytes: 0,
        })
    }
    fn get_all(&mut self, keys: &[(&str, usize)]) -> core::result::Result<Replies, StoreError> {
        assert!(keys.len() <= self.parallel().requests);
        self.rounds
            .push(keys.iter().map(|&(k, l)| (k.to_string(), l)).collect());
        Ok(keys.iter().map(|&(k, l)| self.get(k, l)).collect())
    }
    fn rest(&mut self) {
        self.rests += 1;
    }
    fn put(&mut self, key: &str, bytes: &[u8]) -> core::result::Result<(), StoreError> {
        self.calls += 1;
        if self.hold(key, bytes, false) {
            return Err(StoreError::Transport);
        }
        let fail = self.put_reply_lost
            || self
                .fail_put_match
                .as_ref()
                .is_some_and(|s| key.contains(s));
        if fail && self.fail_before_put {
            return Err(StoreError::Transport);
        }
        self.data.insert(key.into(), bytes.to_vec());
        self.puts.push(key.into());
        if fail {
            Err(StoreError::Transport)
        } else {
            Ok(())
        }
    }
    fn put_new(&mut self, key: &str, bytes: &[u8]) -> core::result::Result<(), StoreError> {
        if self.data.contains_key(key) {
            self.calls += 1;
            return Err(StoreError::Exists);
        }
        if self.hold(key, bytes, true) {
            self.calls += 1;
            return Err(StoreError::Transport);
        }
        self.put(key, bytes)
    }
    fn get(&mut self, key: &str, limit: usize) -> core::result::Result<Vec<u8>, StoreError> {
        self.calls += 1;
        if let Some(e) = self.get_error {
            return Err(e);
        }
        if let Some((part, left)) = self.get_flaky.as_mut()
            && key.contains(part.as_str())
            && *left > 0
        {
            *left -= 1;
            return Err(StoreError::Transport);
        }
        let b = self.data.get(key).ok_or(StoreError::Missing)?;
        if b.len() > limit {
            return Err(StoreError::Limit);
        }
        Ok(b.clone())
    }
    fn delete(&mut self, key: &str) -> core::result::Result<(), StoreError> {
        self.calls += 1;
        self.deleted.push(key.into());
        let fail = self.fail_delete == Some(self.deleted.len());
        if fail && !self.fail_after_delete {
            return Err(StoreError::Transport);
        }
        self.data.remove(key);
        if fail {
            Err(StoreError::Transport)
        } else {
            Ok(())
        }
    }
    fn list(
        &mut self,
        prefix: &str,
        limit: usize,
    ) -> core::result::Result<Vec<Object>, StoreError> {
        self.calls += 1;
        self.listed.push(prefix.into());
        let v: Vec<_> = self
            .data
            .range(prefix.to_string()..)
            .take_while(|(k, _)| k.starts_with(prefix))
            // As strict as S3 through `replica-s3`: a listing gives keys, no sizes.
            .map(|(k, _)| Object {
                key: k.clone(),
                size: None,
            })
            .collect();
        if v.len() > limit {
            return Err(StoreError::Limit);
        }
        Ok(v)
    }
    /// One page, as S3 gives it: the first `limit` keys in order, or fewer
    /// when the store gives short pages ([`Bucket::page`]), and whether there
    /// are more.
    fn list_batch(
        &mut self,
        prefix: &str,
        limit: usize,
    ) -> core::result::Result<Batch, StoreError> {
        self.calls += 1;
        self.listed.push(prefix.into());
        // A first batch of at most a page is one request, and that may be
        // a short page; a larger one follows the pages to its limit.
        let limit = match self.page {
            Some(page) if limit <= 1000 => limit.min(page),
            _ => limit,
        };
        let mut found = self
            .data
            .range(prefix.to_string()..)
            .take_while(|(k, _)| k.starts_with(prefix));
        let objects = found
            .by_ref()
            .take(limit)
            .map(|(k, _)| Object {
                key: k.clone(),
                size: None,
            })
            .collect();
        Ok(Batch {
            objects,
            more: found.next().is_some(),
        })
    }
    fn directories_after(
        &mut self,
        prefix: &str,
        after: &str,
        limit: usize,
    ) -> core::result::Result<(Vec<String>, bool), replica_core::object::StoreError> {
        replica_core::object::whole_directories_after(self, prefix, after, limit)
    }
    fn requests(&self) -> Option<u64> {
        None
    }
}
#[derive(Clone, Default)]
pub(crate) struct Fs {
    pub files: Vec<Entry>,
    pub stable: BTreeMap<String, Vec<u8>>,
    pub events: Vec<(String, &'static str)>,
    pub fail: Option<(usize, bool)>,
    pub ops: usize,
    pub random_calls: u8,
    /// Milliseconden bovenop de vaste klok; gedeeld, zodat een toets de tijd
    /// kan verzetten terwijl een SQLite-engine de opslag leent.
    pub clock: std::rc::Rc<std::cell::Cell<i64>>,
    /// A disk as Linux has it since 4.13: a sync that fails says so once and
    /// marks what it could not write clean. Reads keep showing it, a later
    /// sync succeeds without writing it, and a power cut loses it. Only
    /// writes and syncs through [`Storage`] count then.
    pub lossy: bool,
    /// What `lossy` still has to write, per file.
    pub pending: BTreeMap<String, Vec<Pending>>,
}
/// A write (offset, bytes) or a truncate (size) that no sync wrote yet.
#[derive(Clone)]
pub(crate) enum Pending {
    Write(usize, Vec<u8>),
    Truncate(usize),
}
#[derive(Clone)]
pub(crate) struct Entry {
    pub name: String,
    pub data: Vec<u8>,
    pub open: bool,
}
impl Fs {
    fn begin(&mut self, name: &str, op: &'static str) -> Result<bool> {
        self.ops += 1;
        self.events.push((name.into(), op));
        if let Some((n, after)) = self.fail
            && self.ops == n
        {
            if !after {
                return Err(Error::IO);
            }
            return Ok(true);
        }
        Ok(false)
    }
    fn finish(fail: bool) -> Result {
        if fail { Err(Error::IO) } else { Ok(()) }
    }
    fn index(&self, file: FileId) -> Result<usize> {
        let i = file.0 as usize;
        if self.files.get(i).is_none_or(|e| !e.open) {
            Err(Error::IO)
        } else {
            Ok(i)
        }
    }
    fn later(&mut self, name: &str, what: impl FnOnce() -> Pending) {
        if self.lossy {
            self.pending.entry(name.into()).or_default().push(what());
        }
    }
    /// A sync of this file failed: the pages it had to write are lost. The size
    /// is metadata, the file system keeps that itself.
    pub(crate) fn lose(&mut self, file: FileId) {
        let name = &self.files[file.0 as usize].name;
        let lost = self.pending.remove(name).unwrap_or_default();
        if let Some(stable) = self.stable.get_mut(name) {
            for what in lost {
                if let Pending::Truncate(size) = what {
                    stable.resize(size, 0);
                }
            }
        }
    }
    pub(crate) fn data(&self, name: &str) -> Option<&[u8]> {
        self.files
            .iter()
            .find(|e| e.name == name)
            .map(|e| e.data.as_slice())
    }
    pub(crate) fn cold(&self) -> Self {
        Self {
            files: self
                .stable
                .iter()
                .map(|(name, data)| Entry {
                    name: name.clone(),
                    data: data.clone(),
                    open: false,
                })
                .collect(),
            stable: self.stable.clone(),
            lossy: self.lossy,
            ..Self::default()
        }
    }
}
impl Storage for Fs {
    fn open(&mut self, name: &CStr, flags: OpenFlags) -> Result<FileId> {
        let name = name.to_str().map_err(|_| Error::TEXT)?;
        if let Some(i) = self.files.iter().position(|e| e.name == name) {
            if self.files[i].open {
                return Err(Error { code: 5 });
            }
            self.files[i].open = true;
            return Ok(FileId(i as u32));
        }
        if !flags.is_create() {
            return Err(Error::CANNOT_OPEN);
        }
        let i = self.files.len();
        self.files.push(Entry {
            name: name.into(),
            data: Vec::new(),
            open: true,
        });
        Ok(FileId(i as u32))
    }
    fn close(&mut self, file: FileId) -> Result {
        let i = self.index(file)?;
        self.files[i].open = false;
        Ok(())
    }
    fn read(&mut self, file: FileId, offset: u64, dst: &mut [u8]) -> Result<usize> {
        let i = self.index(file)?;
        let off = usize::try_from(offset).map_err(|_| Error::IO)?;
        let n = self.files[i].data.len().saturating_sub(off).min(dst.len());
        if n > 0 {
            dst[..n].copy_from_slice(&self.files[i].data[off..off + n]);
        }
        Ok(n)
    }
    fn write(&mut self, file: FileId, offset: u64, src: &[u8]) -> Result {
        let i = self.index(file)?;
        let name = self.files[i].name.clone();
        let fail = self.begin(&name, "write")?;
        let off = offset as usize;
        let end = off
            .checked_add(src.len())
            .filter(|n| *n < 16 << 20)
            .ok_or(Error::FULL)?;
        let data = &mut self.files[i].data;
        data.resize(data.len().max(end), 0);
        data[off..end].copy_from_slice(src);
        self.later(&name, || Pending::Write(off, src.to_vec()));
        Self::finish(fail)
    }
    fn truncate(&mut self, file: FileId, size: u64) -> Result {
        let i = self.index(file)?;
        let name = self.files[i].name.clone();
        let fail = self.begin(&name, "truncate")?;
        if size > 16 << 20 {
            return Err(Error::FULL);
        }
        self.files[i].data.resize(size as usize, 0);
        self.later(&name, || Pending::Truncate(size as usize));
        Self::finish(fail)
    }
    fn sync(&mut self, file: FileId, _: i32) -> Result {
        let i = self.index(file)?;
        let name = self.files[i].name.clone();
        let begun = self.begin(&name, "sync");
        if begun.is_err() {
            self.lose(file);
        }
        let fail = begun?;
        if self.lossy {
            let stable = self.stable.entry(name.clone()).or_default();
            for what in self.pending.remove(&name).unwrap_or_default() {
                match what {
                    Pending::Write(at, bytes) => {
                        stable.resize(stable.len().max(at + bytes.len()), 0);
                        stable[at..at + bytes.len()].copy_from_slice(&bytes);
                    }
                    Pending::Truncate(size) => stable.resize(size, 0),
                }
            }
        } else {
            self.stable.insert(name, self.files[i].data.clone());
        }
        Self::finish(fail)
    }
    fn size(&mut self, file: FileId) -> Result<u64> {
        let i = self.index(file)?;
        Ok(self.files[i].data.len() as u64)
    }
    fn remove(&mut self, name: &CStr, dir: bool) -> Result {
        let name = name.to_str().map_err(|_| Error::TEXT)?;
        let fail = self.begin(name, "remove")?;
        if let Some(e) = self.files.iter_mut().find(|e| e.name == name) {
            if e.open {
                return Err(Error { code: 5 });
            }
            e.name.clear();
            e.data.clear();
        }
        self.pending.remove(name);
        if dir {
            self.stable.remove(name);
        }
        Self::finish(fail)
    }
    fn rename(&mut self, from: &CStr, to: &CStr) -> Result {
        let (from, to) = (from.to_str().unwrap(), to.to_str().unwrap());
        let fail = self.begin(from, "rename")?;
        let i = self
            .files
            .iter()
            .position(|e| e.name == from)
            .ok_or(Error::CANNOT_OPEN)?;
        let old = self.files.iter().position(|e| e.name == to);
        if self.files[i].open || old.is_some_and(|o| self.files[o].open) {
            return Err(Error { code: 5 });
        }
        if let Some(o) = old {
            self.files[o].name.clear();
            self.files[o].data.clear();
        }
        self.files[i].name = to.into();
        // One step, also over a power cut: the name `to` holds what was
        // synced of `from`, the name `from` is gone.
        match self.stable.remove(from) {
            Some(synced) => self.stable.insert(to.into(), synced),
            None => self.stable.remove(to),
        };
        self.pending.remove(to);
        if let Some(pending) = self.pending.remove(from) {
            self.pending.insert(to.into(), pending);
        }
        Self::finish(fail)
    }
    fn exists(&mut self, name: &CStr) -> Result<bool> {
        Ok(self.files.iter().any(|e| e.name == name.to_str().unwrap()))
    }
    fn random(&mut self, dst: &mut [u8]) -> Result {
        dst.fill(17u8.wrapping_add(self.random_calls));
        self.random_calls = self.random_calls.wrapping_add(1);
        Ok(())
    }
    fn unix_millis(&mut self) -> Result<i64> {
        Ok(1_790_765_296_000 + self.clock.get())
    }
    /// De monotone klok van deze node: dezelfde `clock`, zonder de epoch.
    fn monotonic_millis(&mut self) -> Result<u64> {
        Ok(u64::try_from(self.clock.get()).unwrap_or(0))
    }
}
/// De lease zoals de store hem van deze eigenaar teruggeeft, voor
/// [`replica_core::owner::Maintenance::run`].
pub(crate) fn lease_of<S>(
    r: &replica_core::owner::Replica,
) -> impl FnMut(&mut S) -> replica_core::writer::discovery::Result<(LeaseState, String)> + use<S> {
    let state = LeaseState {
        generation: r.right().token(),
        expires_at: u64::MAX,
        owner: r.right().owner().to_string(),
    };
    move |_| Ok((state.clone(), "etag".to_string()))
}
/// Het schrijfrecht van een lease die de hele toets geldt; eigen entropie,
/// zodat de generatienamen van de toets niet verschuiven.
pub(crate) fn writer() -> Right {
    writer_with(1)
}
/// Als [`writer`], met fencing-token `token`: de claim over de verlopen
/// lease van een eerdere houder met het token ervoor.
pub(crate) fn writer_with(token: u64) -> Right {
    use replica_core::writer::Backend;
    let now = Time::unix(1_790_765_296, 0).unwrap();
    let ttl = 10 * 365 * 86_400_000;
    let mut lease = MemBackend::new();
    if token > 1 {
        let earlier = LeaseState {
            generation: token - 1,
            expires_at: 1,
            owner: "earlier#0".to_string(),
        };
        lease.write("", &earlier).unwrap();
    }
    match claim(&mut Fs::default(), &mut lease, "test", ttl, now, 0).unwrap() {
        Role::Writer(lease) => lease.right(),
        Role::Reader { .. } => unreachable!("een lege lease geeft een schrijver"),
    }
}
/// Eén beurt van een eigenaar zonder banen, zoals de pomp en het onderhoud
/// haar samen doen: het beeld en de intentie ([`Replica::capture`]),
/// versturen ([`Publication::send`]), bevestigen ([`Replica::acknowledge`]),
/// en daarna een onderhoudsbeurt als die aan de beurt is. Een intentie
/// waarvan de vorige poging mislukte, gaat hier ongewijzigd opnieuw.
///
/// [`Replica::capture`]: replica_core::owner::Replica::capture
/// [`Publication::send`]: replica_core::owner::Publication::send
/// [`Replica::acknowledge`]: replica_core::owner::Replica::acknowledge
pub(crate) fn sync<B: Storage, S: Store>(
    r: &mut replica_core::owner::Replica,
    b: &mut B,
    store: &mut S,
    now: Time,
) -> replica_core::Result<replica_core::owner::Synced> {
    let mut out = match r.capture(b, now)? {
        Some(publication) => {
            let sent = publication.send(b, store);
            r.acknowledge(b, publication, sent, now)?
        }
        None => replica_core::owner::Synced::default(),
    };
    if let Some(mut round) = r.maintenance_begin(b, now)? {
        let lease = lease_of::<S>(r);
        let ran = round.run(b, store, lease);
        let ran = r.maintenance_finish(b, round, ran)?;
        out.maintenance = ran.maintenance;
        out.expired_objects = ran.expired_objects;
    }
    Ok(out)
}
/// The cadence of a host: a turn ([`sync`]) only when the interval since the
/// last attempt has passed ([`Replica::is_due`]), `None` otherwise.
///
/// [`Replica::is_due`]: replica_core::owner::Replica::is_due
pub(crate) fn tick<B: Storage, S: Store>(
    r: &mut replica_core::owner::Replica,
    b: &mut B,
    store: &mut S,
    now: Time,
) -> replica_core::Result<Option<replica_core::owner::Synced>> {
    if !r.is_due(now) {
        return Ok(None);
    }
    sync(r, b, store, now).map(Some)
}
/// One publication without maintenance: capture, send, acknowledge. `None`
/// when nothing changed.
pub(crate) fn publish<B: Storage, S: Store>(
    r: &mut replica_core::owner::Replica,
    b: &mut B,
    store: &mut S,
    now: Time,
) -> replica_core::Result<Option<replica_core::owner::Synced>> {
    let Some(publication) = r.capture(b, now)? else {
        return Ok(None);
    };
    let sent = publication.send(b, store);
    r.acknowledge(b, publication, sent, now).map(Some)
}
