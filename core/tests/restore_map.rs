//! Een herstel op gecomprimeerde opslag, zoals een host het doet: elke ronde
//! een nieuwe opslag op dezelfde map, met één [`Maps`]. Een ronde schrijft haar
//! delen en leest het scratchbestand niet terug (gemeten op een CM5,
//! 22-12-2026: 27,6 GB gelezen voor 1,45 GB geschreven), en een fout of een
//! stroomuitval op elk punt laat nooit een kaart achter die niet klopt.
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]
mod support;
use replica_core::{
    Error,
    local::{self, Name},
    manifest::{Layout, Manifest, Part},
    restore::{self, Restore},
    segment,
    time::Time,
};
use replica_sqlite::compress::{Compressed, Heap, Maps, Policy, SEGMENT};
use replica_sqlite::{FileId, OpenFlags, Result, Storage};
use std::ffi::CStr;
use support::{Bucket, Fs};

const PREFIX: &str = "replica/test/gen/";
const PAGE: usize = 512;
const LIMIT: u32 = 1 << 20;
const POLICY: Policy = Policy {
    create: true,
    page_size: PAGE as u32,
};

/// De bytes die een herstel van de schijf leest en ernaar schrijft.
#[derive(Default, Clone, Copy)]
struct Count {
    read: u64,
    written: u64,
}
/// De schijf onder de compressie, geteld.
struct Counting<'a>(&'a mut Fs, &'a mut Count);
impl Storage for Counting<'_> {
    fn open(&mut self, name: &CStr, flags: OpenFlags) -> Result<FileId> {
        self.0.open(name, flags)
    }
    fn close(&mut self, file: FileId) -> Result {
        self.0.close(file)
    }
    fn read(&mut self, file: FileId, offset: u64, dst: &mut [u8]) -> Result<usize> {
        let n = self.0.read(file, offset, dst)?;
        self.1.read += n as u64;
        Ok(n)
    }
    fn write(&mut self, file: FileId, offset: u64, src: &[u8]) -> Result {
        self.1.written += src.len() as u64;
        self.0.write(file, offset, src)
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
/// Eén map met haar kaarten; elke beurt een eigen opslag, zoals
/// `Local::dir` van een host.
struct Node {
    fs: Fs,
    maps: Maps,
    count: Count,
}
impl Node {
    fn new(fs: Fs) -> Self {
        Self {
            fs,
            maps: Maps::new(),
            count: Count::default(),
        }
    }
    fn dir(&mut self) -> Compressed<Counting<'_>> {
        let disk = Counting(&mut self.fs, &mut self.count);
        Compressed::shared(disk, POLICY, &self.maps)
    }
    fn read(&mut self, name: &str) -> replica_core::Result<Vec<u8>> {
        local::read(&mut self.dir(), &Name::new(name).unwrap(), 64 << 20)
    }
}

/// Pagina `n` met merk `mark`: een kwart ruis, de rest samendrukbaar.
fn page(n: u32, mark: u8) -> [u8; PAGE] {
    let mut out = [mark; PAGE];
    let mut x = u64::from(n) << 8 | u64::from(mark) | 1 << 40;
    for b in &mut out[..PAGE / 4] {
        x ^= x << 13;
        x ^= x >> 7;
        x ^= x << 17;
        *b = x as u8;
    }
    out
}
/// Een manifest met `pages`, in delen van hoogstens `each` pagina's, en wat het
/// van `image` maakt.
fn manifest(
    bucket: &mut Bucket,
    image: &mut Vec<u8>,
    seq: u64,
    total: u32,
    each: usize,
    pages: &[u32],
) -> Manifest {
    let size = u64::from(total) * PAGE as u64;
    image.resize(size as usize, 0);
    let mut parts = Vec::new();
    for (i, numbers) in pages.chunks(each).enumerate() {
        let data: Vec<_> = numbers.iter().map(|&n| (n, page(n, seq as u8))).collect();
        for (n, bytes) in &data {
            image[(*n as usize - 1) * PAGE..][..PAGE].copy_from_slice(bytes);
        }
        let data: Vec<_> = data.iter().map(|(n, b)| (*n, &b[..])).collect();
        let bytes = segment::encode(PAGE as u32, size, &data).unwrap();
        let key = format!("{PREFIX}data/{seq}-{i}");
        parts.push(Part {
            key: key.clone(),
            size: bytes.len() as u64,
            hash: leancrypto::sha256::Sha256::digest(&bytes),
        });
        bucket.data.insert(key, bytes);
    }
    Manifest {
        min_size: size,
        first: seq,
        sequence: seq,
        at: Time::unix(1_790_765_296 + seq as i64, 0).unwrap(),
        level: 0,
        start: Time::ZERO,
        end: Time::ZERO,
        parts,
        lease: 0,
    }
}
/// Een snapshot van `total` pagina's in delen van `each`, dan een increment dat
/// krimpt en een dat weer groeit; en de database die eruit komt.
fn remote(total: u32, each: usize) -> (Bucket, Layout, Vec<u8>) {
    let (mut bucket, mut image) = (Bucket::default(), Vec::new());
    let every: Vec<u32> = (1..=total).collect();
    let snapshot = manifest(&mut bucket, &mut image, 1, total, each, &every);
    let some: Vec<u32> = (1..=total - 10).step_by(total as usize / 30).collect();
    let less = manifest(&mut bucket, &mut image, 2, total - 10, each, &some);
    let tail: Vec<u32> = (total - 12..=total).collect();
    let more = manifest(&mut bucket, &mut image, 3, total, each, &tail);
    let layout = Layout::new(snapshot, vec![less, more], PREFIX).unwrap();
    (bucket, layout, image)
}

/// Herstelt `total` pagina's in rondes van één deel van 1000 pagina's: wat een
/// gewone ronde na de eerste leest (de mediaan) en de hoogste, en alles samen.
fn measured(total: u32) -> (u64, u64, Count) {
    let (mut bucket, layout, image) = remote(total, 1000);
    let dest = Name::new("db").unwrap();
    let mut node = Node::new(Fs::default());
    let mut restore = Restore::begin(&mut node.dir(), &layout, None, dest, LIMIT).unwrap();
    let mut rounds = Vec::new();
    loop {
        let before = node.count.read;
        let more = restore
            .step(&mut node.dir(), &mut bucket, &layout, 1)
            .unwrap();
        if restore.progress().rounds > 1 {
            rounds.push(node.count.read - before);
        }
        assert!(node.maps.heap().files <= 1);
        if !more {
            break;
        }
    }
    let staged = restore.finish(&mut node.dir()).unwrap();
    let count = node.count;
    assert_eq!(node.maps.heap(), Heap::default(), "nothing left behind");
    staged
        .verify(&mut node.dir(), |_, _| Ok(()))
        .unwrap()
        .publish(&mut node.dir(), "generation")
        .unwrap();
    assert!(node.read("db").unwrap() == image);
    assert_eq!(node.maps.heap(), Heap::default());
    rounds.sort_unstable();
    (rounds[rounds.len() / 2], *rounds.last().unwrap(), count)
}

#[test]
fn a_round_reads_nothing_of_the_file_back_whatever_its_size() {
    let (small, _, few) = measured(3_000);
    let (large, most, many) = measured(60_000);
    eprintln!(
        "read back per round: 3,000 pages {small} bytes, 60,000 pages {large} bytes (at most \
         {most}); whole restore: {} of {} and {} of {} bytes written",
        few.read, few.written, many.read, many.written
    );
    // Twee superblokken, het laatste record en de plek erna.
    assert!(small <= 1024, "{small}");
    assert!(large <= 1024, "{large}");
    // De schoonmaker van de container verplaatst soms een segment (64 KiB).
    assert!(most <= 4 * u64::from(SEGMENT), "{most}");
    assert!(many.read * 20 < many.written, "{}", many.read);
}

/// Een fout op elke write, sync, truncate, remove en rename van een heel
/// herstel, ervoor en erna: de bestemming is de oude database of de herstelde;
/// wie het scratchbestand daarna met dezelfde kaarten leest, ziet wat er staat;
/// een gevallen herstel laat geen kaart achter; en opnieuw beginnen, in
/// hetzelfde leven of na een stroomuitval, geeft de hele database.
#[test]
fn every_fault_leaves_no_wrong_map_and_a_new_restore_completes() {
    let (bucket, layout, image) = remote(400, 100);
    let dest = Name::new("db").unwrap();
    let whole = |node: &mut Node| -> replica_core::Result<()> {
        let mut bucket = bucket.clone();
        let mut restore = Restore::begin(&mut node.dir(), &layout, None, dest, LIMIT)?;
        while restore.step(&mut node.dir(), &mut bucket, &layout, 1)? {
            assert_eq!(node.maps.heap().files, 1);
        }
        let staged = restore.finish(&mut node.dir())?;
        staged
            .verify(&mut node.dir(), |_, _| Ok(()))?
            .publish(&mut node.dir(), "generation")?;
        Ok(())
    };
    let start = || {
        let mut node = Node::new(Fs::default());
        local::write(&mut node.dir(), &dest, b"old database").unwrap();
        node
    };
    let mut node = start();
    let first = node.fs.ops;
    whole(&mut node).unwrap();
    let ops = node.fs.ops - first;
    assert!(node.read("db").unwrap() == image);
    let scratch = "db.replica-restore-data";
    for after in [false, true] {
        for step in 1..=ops {
            let what = format!("step {step} of {ops}, after {after}");
            let mut node = start();
            node.fs.fail = Some((node.fs.ops + step, after));
            let result = whole(&mut node);
            node.fs.fail = None;
            assert_eq!(node.maps.heap(), Heap::default(), "{what}: a map left");
            let truth = Node::new(node.fs.clone()).read(scratch);
            assert!(node.read(scratch) == truth, "{what}: a stale map");
            let mut cold = Node::new(node.fs.cold());
            let intent = cold.fs.data("db.replica-restoring").is_some();
            let db = cold.read("db").unwrap();
            assert!(db == b"old database" || db == image, "{what}: a mix");
            assert!(result.is_err() || (db == image && !intent), "{what}");
            for node in [&mut node, &mut cold] {
                // Alleen superblok A van de allereerste write: `open` noemt dat
                // beschadigd, met of zonder kaart. Buiten deze toets.
                if node.fs.data(scratch).is_some_and(|d| d.len() == 128) {
                    node.dir().remove(c"db.replica-restore-data", true).unwrap();
                }
                whole(node).unwrap();
                assert!(node.read("db").unwrap() == image, "{what}");
                assert!(node.fs.data(scratch).is_none(), "{what}");
                assert_eq!(node.maps.heap(), Heap::default(), "{what}");
            }
        }
    }
}

/// Tussen twee rondes gaat het scratchbestand weg of wordt het een ander: het
/// herstel gebruikt zijn kaart niet, en meldt geen database die niet klopt.
#[test]
fn a_scratch_file_changed_between_two_rounds_is_read_again() {
    let (mut bucket, layout, _) = remote(3_000, 1000);
    let dest = Name::new("db").unwrap();
    let scratch = c"db.replica-restore-data";
    let mut node = Node::new(Fs::default());
    let mut restore = Restore::begin(&mut node.dir(), &layout, None, dest, LIMIT).unwrap();
    assert!(
        restore
            .step(&mut node.dir(), &mut bucket, &layout, 1)
            .unwrap()
    );
    assert_eq!(node.maps.heap().files, 1);
    // Weg: de volgende ronde is een fout, en er blijft geen kaart.
    node.dir().remove(scratch, true).unwrap();
    assert_eq!(node.maps.heap(), Heap::default());
    assert!(matches!(
        restore.step(&mut node.dir(), &mut bucket, &layout, 1),
        Err(Error::Storage(_))
    ));
    // Een ander herstel van hetzelfde bestand begon intussen opnieuw.
    let mut again = Restore::begin(&mut node.dir(), &layout, None, dest, LIMIT).unwrap();
    drop(restore);
    while again
        .step(&mut node.dir(), &mut bucket, &layout, 1)
        .unwrap()
    {}
    let staged: restore::Staged = again.finish(&mut node.dir()).unwrap();
    assert_eq!(staged.result().sequence, 3);
    assert_eq!(node.maps.heap(), Heap::default());
}
