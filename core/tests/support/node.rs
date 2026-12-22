//! Een node zoals een host hem heeft, zonder SQLite: een schijf die telt en
//! faalt, gecomprimeerde opslag met gedeelde kaarten, een store die telt en
//! faalt, en een database als paginabeeld dat door de VFS van de eigenaar
//! geschreven wordt. Zonder de C-runtime mogen toetsen naast elkaar lopen.
use super::{Bucket, Fs};
use replica_core::{
    Error,
    local::{self, Name},
    object::{Batch, Object, Parallel, Replies, Store, StoreError},
    owner::{Config, Replica},
    prepare::{self, Restoring},
    restore::Progress,
    time::Time,
    writer::Right,
};
use replica_sqlite::compress::{Compressed, Kept, Maps, Policy};
use replica_sqlite::{FileId, OpenFlags, Result, Storage};
use std::{
    cell::{RefCell, RefMut},
    collections::BTreeMap,
    ffi::CStr,
    rc::Rc,
};

pub(crate) const NS: &str = "replica/test";
pub(crate) const SCRATCH: &str = "db.replica-restore-data";
/// De paginamaat van een container die met een truncate begint.
pub(crate) const POLICY: Policy = Policy {
    create: true,
    page_size: 512,
};
pub(crate) fn at(n: i64) -> Time {
    Time::unix(1_790_765_296 + n, 0).unwrap()
}

/// Waar een fout valt: de n-de operatie vanaf nu, vóór of nadat zij landde, of
/// een reeks van zoveel op rij die niet landen.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Fault {
    Before(usize),
    After(usize),
    Burst(usize, usize),
}
impl Fault {
    /// `None`: deze operatie gaat goed. Anders: landt zij toch?
    fn hits(self, op: usize) -> Option<bool> {
        match self {
            Self::Before(n) => (op == n).then_some(false),
            Self::After(n) => (op == n).then_some(true),
            Self::Burst(from, len) => (from..from + len).contains(&op).then_some(false),
        }
    }
    /// Dezelfde fout, geteld vanaf operatie `now`.
    fn from(self, now: usize) -> Self {
        match self {
            Self::Before(n) => Self::Before(now + n),
            Self::After(n) => Self::After(now + n),
            Self::Burst(n, len) => Self::Burst(now + n, len),
        }
    }
}

/// Wat er langs een schijf of een store ging.
#[derive(Clone, Copy, Debug, Default)]
pub(crate) struct Count {
    /// Gelezen en geschreven bytes.
    pub read: u64,
    pub written: u64,
    /// Schijf: writes, truncates, syncs, renames en removes. Store: alle calls.
    pub ops: usize,
    pub fault: Option<Fault>,
    /// Hoe vaak de fout viel.
    pub hit: usize,
}
impl Count {
    pub(crate) fn arm(&mut self, fault: Fault) {
        self.fault = Some(fault.from(self.ops));
        self.hit = 0;
    }
    fn next(&mut self) -> Option<bool> {
        self.ops += 1;
        let hit = self.fault.and_then(|f| f.hits(self.ops));
        self.hit += usize::from(hit.is_some());
        hit
    }
}

/// Eén schijf voor meer eigenaren.
#[derive(Clone, Default)]
pub(crate) struct Disk {
    fs: Rc<RefCell<Fs>>,
    count: Rc<RefCell<Count>>,
    /// Mag een bestand meer dan één keer open zijn (een verbinding ernaast)?
    shared: bool,
    open: Rc<RefCell<BTreeMap<u32, u32>>>,
}
impl Disk {
    fn change(&self, f: impl FnOnce(&mut Fs) -> Result) -> Result {
        let hit = self.count.borrow_mut().next();
        if hit != Some(false) {
            f(&mut self.fs.borrow_mut())?;
        }
        match hit {
            None => Ok(()),
            Some(_) => Err(replica_sqlite::Error::IO),
        }
    }
}
impl Storage for Disk {
    fn open(&mut self, name: &CStr, flags: OpenFlags) -> Result<FileId> {
        let mut fs = self.fs.borrow_mut();
        let found = fs
            .files
            .iter()
            .position(|e| e.name == name.to_str().unwrap());
        let mut open = self.open.borrow_mut();
        if let Some(i) = found.filter(|&i| self.shared && fs.files[i].open) {
            *open.get_mut(&(i as u32)).unwrap() += 1;
            return Ok(FileId(i as u32));
        }
        let id = fs.open(name, flags)?;
        open.insert(id.0, 1);
        Ok(id)
    }
    fn close(&mut self, file: FileId) -> Result {
        let mut open = self.open.borrow_mut();
        let n = open.get_mut(&file.0).ok_or(replica_sqlite::Error::IO)?;
        *n -= 1;
        if *n > 0 {
            return Ok(());
        }
        open.remove(&file.0);
        self.fs.borrow_mut().close(file)
    }
    fn read(&mut self, file: FileId, offset: u64, dst: &mut [u8]) -> Result<usize> {
        let n = self.fs.borrow_mut().read(file, offset, dst)?;
        self.count.borrow_mut().read += n as u64;
        Ok(n)
    }
    fn write(&mut self, file: FileId, offset: u64, src: &[u8]) -> Result {
        self.count.borrow_mut().written += src.len() as u64;
        self.change(|fs| fs.write(file, offset, src))
    }
    fn truncate(&mut self, file: FileId, size: u64) -> Result {
        self.change(|fs| fs.truncate(file, size))
    }
    fn sync(&mut self, file: FileId, flags: i32) -> Result {
        let mut ran = false;
        let out = self.change(|fs| {
            ran = true;
            fs.sync(file, flags)
        });
        if !ran {
            self.fs.borrow_mut().lose(file);
        }
        out
    }
    fn size(&mut self, file: FileId) -> Result<u64> {
        self.fs.borrow_mut().size(file)
    }
    fn remove(&mut self, name: &CStr, dir: bool) -> Result {
        self.change(|fs| fs.remove(name, dir))
    }
    fn rename(&mut self, from: &CStr, to: &CStr) -> Result {
        self.change(|fs| fs.rename(from, to))
    }
    fn exists(&mut self, name: &CStr) -> Result<bool> {
        self.fs.borrow_mut().exists(name)
    }
    fn random(&mut self, dst: &mut [u8]) -> Result {
        ENTROPY.with_borrow_mut(|rng| dst.fill_with(|| (rng.next() >> 32) as u8));
        Ok(())
    }
    fn unix_millis(&mut self) -> Result<i64> {
        self.fs.borrow_mut().unix_millis()
    }
    fn monotonic_millis(&mut self) -> Result<u64> {
        self.fs.borrow_mut().monotonic_millis()
    }
}

/// Eén map met haar kaarten; elke beurt een eigen opslag, zoals `Local::dir`
/// van een host.
pub(crate) struct Node {
    disk: Disk,
    pub maps: Maps,
    pub policy: Policy,
}
impl Node {
    pub(crate) fn new(fs: Fs) -> Self {
        Self::with(fs, POLICY)
    }
    /// Elke node heeft een schijf die na een mislukte `sync` vergeet
    /// ([`Fs::lossy`]); [`Node::steady`] zet dat uit.
    pub(crate) fn with(mut fs: Fs, policy: Policy) -> Self {
        fs.lossy = true;
        let disk = Disk {
            fs: Rc::new(RefCell::new(fs)),
            ..Disk::default()
        };
        Self {
            disk,
            maps: Maps::new(),
            policy,
        }
    }
    /// Een schijf die na een mislukte `sync` de volgende keer alsnog alles
    /// schrijft (HopFS probeert het niet eens nog eens: de node valt).
    pub(crate) fn steady(&self) {
        self.fs().lossy = false;
    }
    /// Een bestand mag vanaf nu door meer eigenaren tegelijk open zijn.
    pub(crate) fn share(&mut self) {
        self.disk.shared = true;
    }
    pub(crate) fn dir(&self) -> Compressed<Disk> {
        Compressed::shared(self.disk.clone(), self.policy, &self.maps)
    }
    pub(crate) fn fs(&self) -> RefMut<'_, Fs> {
        self.disk.fs.borrow_mut()
    }
    pub(crate) fn count(&self) -> RefMut<'_, Count> {
        self.disk.count.borrow_mut()
    }
    /// De node zoals hij na een stroomuitval van nu opstart.
    pub(crate) fn cut(&self) -> Self {
        Self::with(self.fs().cold(), self.policy)
    }
    pub(crate) fn read(&self, name: &str) -> replica_core::Result<Vec<u8>> {
        local::read(&mut self.dir(), &Name::new(name).unwrap(), 64 << 20)
    }
}

/// De store, geteld en met fouten: ook een antwoord dat verloren ging nadat de
/// call landde ([`Fault::After`]).
#[derive(Clone, Default)]
pub(crate) struct Remote {
    pub bucket: Bucket,
    pub count: Count,
}
impl Remote {
    fn call<T>(
        &mut self,
        f: impl FnOnce(&mut Bucket) -> core::result::Result<T, StoreError>,
    ) -> core::result::Result<T, StoreError> {
        match self.count.next() {
            None => f(&mut self.bucket),
            Some(lands) => {
                if lands {
                    let _ = f(&mut self.bucket);
                }
                Err(StoreError::Transport)
            }
        }
    }
}
impl Store for Remote {
    fn parallel(&self) -> Parallel {
        self.bucket.parallel()
    }
    fn get_all(&mut self, keys: &[(&str, usize)]) -> core::result::Result<Replies, StoreError> {
        Ok(keys.iter().map(|&(k, l)| self.get(k, l)).collect())
    }
    fn put(&mut self, key: &str, bytes: &[u8]) -> core::result::Result<(), StoreError> {
        self.count.written += bytes.len() as u64;
        self.call(|b| b.put(key, bytes))
    }
    fn put_new(&mut self, key: &str, bytes: &[u8]) -> core::result::Result<(), StoreError> {
        self.count.written += bytes.len() as u64;
        self.call(|b| b.put_new(key, bytes))
    }
    fn get(&mut self, key: &str, limit: usize) -> core::result::Result<Vec<u8>, StoreError> {
        let got = self.call(|b| b.get(key, limit))?;
        self.count.read += got.len() as u64;
        Ok(got)
    }
    fn list(&mut self, prefix: &str, n: usize) -> core::result::Result<Vec<Object>, StoreError> {
        self.call(|b| b.list(prefix, n))
    }
    fn delete(&mut self, key: &str) -> core::result::Result<(), StoreError> {
        self.call(|b| b.delete(key))
    }
    fn list_batch(&mut self, prefix: &str, n: usize) -> core::result::Result<Batch, StoreError> {
        self.call(|b| b.list_batch(prefix, n))
    }
    fn directories_after(
        &mut self,
        prefix: &str,
        after: &str,
        n: usize,
    ) -> core::result::Result<(Vec<String>, bool), StoreError> {
        self.call(|b| b.directories_after(prefix, after, n))
    }
    fn requests(&self) -> Option<u64> {
        None
    }
}

thread_local! {
    /// De willekeur van alle schijven van een toets samen: twee nodes geven
    /// nooit dezelfde poging-id, wat [`Fs`] met zijn teller per schijf wel doet.
    static ENTROPY: RefCell<Rng> = RefCell::new(Rng::new(1));
}
/// Begint de willekeur van de schijven opnieuw, zodat een zaad zich herhaalt.
pub(crate) fn entropy(seed: u64) {
    ENTROPY.set(Rng::new(seed));
}
/// Een omhulsel dat [`Storage::write_stored`] niet doorgeeft: elke pagina wordt
/// uitgepakt geschreven.
pub(crate) struct NotStored<S>(pub S);
impl<S: Storage> Storage for NotStored<S> {
    fn keep(&mut self, file: FileId) -> Option<Kept> {
        self.0.keep(file)
    }
    fn open(&mut self, name: &CStr, flags: OpenFlags) -> Result<FileId> {
        self.0.open(name, flags)
    }
    fn close(&mut self, file: FileId) -> Result {
        self.0.close(file)
    }
    fn read(&mut self, file: FileId, at: u64, dst: &mut [u8]) -> Result<usize> {
        self.0.read(file, at, dst)
    }
    fn write(&mut self, file: FileId, at: u64, src: &[u8]) -> Result {
        self.0.write(file, at, src)
    }
    fn truncate(&mut self, file: FileId, size: u64) -> Result {
        self.0.truncate(file, size)
    }
    fn sync(&mut self, file: FileId, flags: i32) -> Result {
        self.0.sync(file, flags)
    }
    fn size(&mut self, file: FileId) -> Result<u64> {
        self.0.size(file)
    }
    fn remove(&mut self, name: &CStr, dir: bool) -> Result {
        self.0.remove(name, dir)
    }
    fn rename(&mut self, from: &CStr, to: &CStr) -> Result {
        self.0.rename(from, to)
    }
    fn exists(&mut self, name: &CStr) -> Result<bool> {
        self.0.exists(name)
    }
    fn random(&mut self, dst: &mut [u8]) -> Result {
        self.0.random(dst)
    }
    fn unix_millis(&mut self) -> Result<i64> {
        self.0.unix_millis()
    }
    fn monotonic_millis(&mut self) -> Result<u64> {
        self.0.monotonic_millis()
    }
}

/// Een vaste reeks getallen bij een zaad.
#[derive(Clone)]
pub(crate) struct Rng(u64);
impl Rng {
    pub(crate) fn new(seed: u64) -> Self {
        Self(seed.wrapping_mul(0x9E37_79B9_7F4A_7C15) | 1)
    }
    pub(crate) fn next(&mut self) -> u64 {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        self.0
    }
    /// `0..n`.
    pub(crate) fn below(&mut self, n: usize) -> usize {
        (self.next() >> 11) as usize % n.max(1)
    }
}

/// Een database als paginabeeld, met de kop die replica leest.
#[derive(Clone, PartialEq, Eq)]
pub(crate) struct Image {
    pub page: usize,
    pub bytes: Vec<u8>,
    version: u32,
}
impl Image {
    pub(crate) fn new(page: usize, pages: usize) -> Self {
        let mut out = Self {
            page,
            bytes: Vec::new(),
            version: 0,
        };
        out.change(pages, &[]);
        out
    }
    pub(crate) fn pages(&self) -> usize {
        self.bytes.len() / self.page
    }
    /// De volgende versie: `pages` pagina's groot, met nieuwe inhoud op de
    /// pagina's `edits` (vanaf nul), op pagina nul en op elke nieuwe pagina.
    /// Geeft de geschreven pagina's.
    pub(crate) fn change(&mut self, pages: usize, edits: &[usize]) -> Vec<usize> {
        self.version += 1;
        let old = self.pages();
        self.bytes.resize(pages * self.page, 0);
        let mut touched: Vec<usize> = edits.iter().copied().filter(|&p| p < pages).collect();
        touched.push(0);
        touched.extend(old..pages);
        touched.sort_unstable();
        touched.dedup();
        for &p in &touched {
            // Een kwart ruis, de rest samendrukbaar: elke versie anders.
            let mut rng = Rng::new((p as u64) << 32 | u64::from(self.version));
            let bytes = &mut self.bytes[p * self.page..][..self.page];
            bytes.fill(self.version as u8);
            for b in &mut bytes[..self.page / 4] {
                *b = rng.next() as u8;
            }
        }
        self.bytes[..16].copy_from_slice(b"SQLite format 3\0");
        let raw = u16::try_from(self.page).unwrap_or(1);
        self.bytes[16..18].copy_from_slice(&raw.to_be_bytes());
        self.bytes[24..28].copy_from_slice(&self.version.to_be_bytes());
        touched
    }
}

pub(crate) fn config() -> Config {
    let mut c = Config::new(NS, &"1".repeat(64), Name::new("db").unwrap(), 65536).unwrap();
    c.segment_bytes = 65536;
    c.compress = true;
    c
}
/// Een transactie van de eigenaar: `pages` van `image`, en de nieuwe grootte.
pub(crate) fn write(r: &Replica, node: &Node, image: &Image, pages: &[usize]) -> Result {
    let mut dir = node.dir();
    let mut v = r.vfs(&mut dir).unwrap();
    let id = v.open(c"db", OpenFlags(0x106))?;
    let out = (|| {
        for &p in pages {
            let bytes = &image.bytes[p * image.page..][..image.page];
            v.write(id, (p * image.page) as u64, bytes)?;
        }
        if v.size(id)? != image.bytes.len() as u64 {
            v.truncate(id, image.bytes.len() as u64)?;
        }
        v.sync(id, 3)
    })();
    out.and(v.close(id))
}
/// Haalt `db` uit de store zoals een host met een job-rij: het herstel in
/// stappen, na een fout verder met hetzelfde herstel (na vijf een nieuw),
/// dan de installatie, ook opnieuw na een fout. `failed` ziet de node na elke
/// fout. De laatste fout als het niet lukte; anders hoeveel fouten het waren en
/// hoe ver het laatste herstel was.
pub(crate) fn fetch<S: Store>(
    node: &Node,
    store: &mut S,
    config: &Config,
    now: Time,
    streams: usize,
    mut failed: impl FnMut(&Node),
) -> replica_core::Result<(usize, Progress)> {
    let options = Replica::options(config, now);
    let (mut errors, mut seen) = (0, 0);
    let mut under: Option<Restoring> = None;
    let mut sealed = false;
    let mut progress = Progress::default();
    loop {
        // Eén stap: `true` als het bestand er staat.
        let stepped = (|| {
            let mut dir = node.dir();
            let mut restoring = match under.take() {
                Some(restoring) => restoring,
                // Verzegeld in dit leven: alleen de installatie moet nog.
                None if sealed => {
                    sealed = prepare::install(&mut dir, &options, |_, _| Ok(()))?;
                    return Ok(sealed);
                }
                None => Restoring::begin(&mut dir, store, &options)?.ok_or(Error::State)?,
            };
            let stepped = restoring.step(&mut dir, store, streams);
            progress = restoring.progress();
            if stepped != Ok(false) {
                under = Some(restoring);
                return stepped.map(|_| false);
            }
            restoring.seal(&mut dir, &options)?;
            assert_eq!(node.maps.heap().files, 0, "sealed: no map left");
            sealed = true;
            Ok(false)
        })();
        match stepped {
            Ok(true) => return Ok((errors, progress)),
            Ok(false) => {}
            Err(e) if errors >= 20 => return Err(e),
            Err(_) => errors += 1,
        }
        if errors > seen {
            seen = errors;
            if errors.is_multiple_of(5) {
                // De host geeft op; wie het bestand daarna vraagt, begint opnieuw.
                (under, sealed) = (None, false);
            }
            failed(node);
        }
    }
}
/// De database zoals een lege node haar uit de store terugzet.
pub(crate) fn elsewhere(bucket: &Bucket, config: &Config) -> Vec<u8> {
    let node = Node::new(Fs::default());
    fetch(
        &node,
        &mut bucket.clone(),
        config,
        at(1_000_000_000),
        4,
        |_| (),
    )
    .unwrap();
    node.read("db").unwrap()
}
/// Publiceert tot er niets meer te publiceren is, door fouten heen, met
/// telkens `step` seconden ertussen; hoeveel beurten mislukten. Een eigenaar die
/// zich sloot (hij weet niet wat er staat), opent de host opnieuw.
pub(crate) fn settle<S: Store>(
    r: &mut Replica,
    node: &Node,
    store: &mut S,
    now: &mut i64,
    step: i64,
    config: impl Fn() -> Config,
) -> usize {
    let mut errors = Vec::new();
    loop {
        *now += step;
        if r.is_closed() {
            *r = reopen(node, &r.right().clone(), &config, *now);
        }
        if let Err(e) = super::sync(r, &mut node.dir(), store, at(*now)) {
            errors.push(e);
        } else if !r.has_changes() {
            return errors.len();
        }
        assert!(errors.len() < 9, "stuck: {errors:?}, {:?}", r.status());
    }
}
/// De eigenaar van een bestand dat er lokaal compleet staat; een fout van de
/// schijf is een nieuwe poging, zoals een host die doet.
pub(crate) fn reopen(node: &Node, right: &Right, config: impl Fn() -> Config, now: i64) -> Replica {
    let open = |_| Replica::open_local(&mut node.dir(), right.clone(), config(), at(now));
    let opened = (0..9)
        .map(open)
        .find(|o| !matches!(o, Err(Error::Storage(_))));
    let opened = opened.expect("an open that never succeeds").unwrap();
    opened.expect("a complete local file")
}
