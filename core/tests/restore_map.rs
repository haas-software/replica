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
    object::{Parallel, StoreError},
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
    /// Writes, truncates, syncs en removes tot nu toe, en welke daarvan falen.
    ops: usize,
    burst: Option<(usize, usize)>,
}
/// De schijf onder de compressie, geteld.
struct Counting<'a>(&'a mut Fs, &'a mut Count);
impl Counting<'_> {
    fn change(&mut self) -> Result {
        self.1.ops += 1;
        match self.1.burst {
            Some((from, to)) if (from..to).contains(&self.1.ops) => Err(replica_sqlite::Error::IO),
            _ => Ok(()),
        }
    }
}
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
        self.change()?;
        self.1.written += src.len() as u64;
        self.0.write(file, offset, src)
    }
    fn truncate(&mut self, file: FileId, size: u64) -> Result {
        self.change()?;
        self.0.truncate(file, size)
    }
    fn sync(&mut self, file: FileId, flags: i32) -> Result {
        self.change()?;
        self.0.sync(file, flags)
    }
    fn size(&mut self, file: FileId) -> Result<u64> {
        self.0.size(file)
    }
    fn remove(&mut self, name: &CStr, dir: bool) -> Result {
        self.change()?;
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
    policy: Policy,
}
impl Node {
    fn new(fs: Fs) -> Self {
        Self {
            fs,
            maps: Maps::new(),
            count: Count::default(),
            policy: POLICY,
        }
    }
    fn dir(&mut self) -> Compressed<Counting<'_>> {
        let disk = Counting(&mut self.fs, &mut self.count);
        Compressed::shared(disk, self.policy, &self.maps)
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
                whole(node).unwrap();
                assert!(node.read("db").unwrap() == image, "{what}");
                assert!(node.fs.data(scratch).is_none(), "{what}");
                assert_eq!(node.maps.heap(), Heap::default(), "{what}");
            }
        }
    }
}

/// Zet `restore` door tot elk deel er is, door fouten heen; de fouten.
fn drive(
    node: &mut Node,
    bucket: &mut Bucket,
    layout: &Layout,
    restore: &mut Restore,
) -> Vec<Error> {
    let mut errors = Vec::new();
    loop {
        let before = restore.progress();
        match restore.step(&mut node.dir(), bucket, layout, 3) {
            Ok(true) => {}
            Ok(false) => return errors,
            Err(e) => {
                // Van een mislukte ronde telt niets.
                let after = restore.progress();
                assert_eq!((after.bytes, after.parts), (before.bytes, before.parts));
                errors.push(e);
                assert!(errors.len() < 5, "stuck: {errors:?}");
            }
        }
    }
}

/// Een fout op elke write, sync en truncate van een ronde, ervoor en erna, of
/// een reeks van vier (dan faalt ook de commit bij het sluiten), en hetzelfde
/// herstel gaat door (zoals een host dat na een fout doet): het
/// eindigt met de goede database, nooit met een die delen mist. Met één en met
/// drie delen per ronde, en op een gecomprimeerd en een gewoon bestand.
#[test]
fn the_same_restore_goes_on_after_any_failed_round_with_the_right_database() {
    let (bucket, layout, image) = remote(400, 60);
    let dest = Name::new("db").unwrap();
    let mut faults = [0; 4];
    for (kind, (width, policy)) in [
        (1, POLICY),
        (3, POLICY),
        (1, Policy::plain()),
        (3, Policy::plain()),
    ]
    .into_iter()
    .enumerate()
    {
        for fault in ["before", "after", "burst"] {
            for step in 1.. {
                let what = format!("width {width}, step {step}, {fault}");
                let mut bucket = bucket.clone();
                bucket.parallel = Some(Parallel {
                    requests: width,
                    bytes: 1 << 20,
                });
                let mut node = Node::new(Fs::default());
                node.policy = policy;
                let mut restore =
                    Restore::begin(&mut node.dir(), &layout, None, dest, LIMIT).unwrap();
                if fault == "burst" {
                    let from = node.count.ops + step;
                    node.count.burst = Some((from, from + 4));
                } else {
                    node.fs.fail = Some((node.fs.ops + step, fault == "after"));
                }
                let errors = drive(&mut node, &mut bucket, &layout, &mut restore);
                node.fs.fail = None;
                node.count.burst = None;
                let progress = restore.progress();
                assert_eq!(progress.bytes, progress.total, "{what}");
                let result = restore
                    .finish(&mut node.dir())
                    .unwrap()
                    .verify(&mut node.dir(), |_, _| Ok(()))
                    .unwrap()
                    .publish(&mut node.dir(), "generation")
                    .unwrap();
                assert_eq!((result.sequence, result.bytes), (3, progress.total));
                assert!(
                    node.read("db").unwrap() == image,
                    "{what}: a wrong database"
                );
                assert_eq!(node.maps.heap(), Heap::default(), "{what}");
                if errors.is_empty() {
                    break;
                }
                faults[kind] += 1;
            }
        }
    }
    eprintln!("faults: {faults:?}");
    assert!(faults.iter().all(|&n| n > 1200), "{faults:?}");
}

/// Een GET die halverwege een herstel faalt, een deel dat ontbreekt en een deel
/// met een verkeerde hash, elk als tweede van een ronde: wat eerdere rondes
/// toepasten blijft, van deze ronde is er niets geschreven, en is de store weer
/// goed, dan haalt het herstel alleen deze ronde opnieuw.
#[test]
fn a_failed_get_keeps_the_progress_and_writes_nothing() {
    let (mut bucket, layout, image) = remote(400, 50);
    bucket.parallel = Some(Parallel {
        requests: 2,
        bytes: 1 << 20,
    });
    let dest = Name::new("db").unwrap();
    let key = format!("{PREFIX}data/1-5");
    let good = bucket.data[&key].clone();
    type Break = fn(&mut Bucket, &str);
    let breaks: [(Break, Error); 3] = [
        (
            |b, key| b.get_flaky = Some((key.into(), 100)),
            Error::Object(StoreError::Transport),
        ),
        (
            |b, key| {
                b.data.remove(key);
            },
            Error::Corrupt,
        ),
        (
            |b, key| b.data.get_mut(key).unwrap()[900] ^= 1,
            Error::Corrupt,
        ),
    ];
    for (hurt, error) in breaks {
        let mut node = Node::new(Fs::default());
        let mut restore = Restore::begin(&mut node.dir(), &layout, None, dest, LIMIT).unwrap();
        for _ in 0..2 {
            assert!(
                restore
                    .step(&mut node.dir(), &mut bucket, &layout, 2)
                    .unwrap()
            );
        }
        let before = restore.progress();
        assert_eq!(before.parts, 4);
        hurt(&mut bucket, &key);
        let ops = node.fs.ops;
        for _ in 0..4 {
            let failed = restore.step(&mut node.dir(), &mut bucket, &layout, 2);
            assert_eq!(failed, Err(error));
            let now = restore.progress();
            assert_eq!((now.bytes, now.parts), (before.bytes, before.parts));
        }
        assert_eq!(node.fs.ops, ops, "nothing written");
        bucket.get_flaky = None;
        bucket.data.insert(key.clone(), good.clone());
        bucket.rounds.clear();
        let errors = drive(&mut node, &mut bucket, &layout, &mut restore);
        assert_eq!(errors, []);
        // Alleen wat er nog niet was: deel 5 tot en met 8 en de incrementen.
        let first = &bucket.rounds[0][0].0;
        assert_eq!(*first, format!("{PREFIX}data/1-4"));
        restore
            .finish(&mut node.dir())
            .unwrap()
            .verify(&mut node.dir(), |_, _| Ok(()))
            .unwrap()
            .publish(&mut node.dir(), "generation")
            .unwrap();
        assert!(node.read("db").unwrap() == image);
    }
}

/// Een herstel begint altijd opnieuw, wat er ook onder de scratchnaam ligt: de
/// eerste commit afgekapt op elke lengte (een stroomuitval erin), een
/// gewoon bestand, ruis.
#[test]
fn a_restore_starts_over_whatever_lies_at_the_scratch_name() {
    let (bucket, layout, image) = remote(40, 20);
    let dest = Name::new("db").unwrap();
    let scratch = Name::new("db.replica-restore-data").unwrap();
    let mut left = Node::new(Fs::default());
    let mut restore = Restore::begin(&mut left.dir(), &layout, None, dest, LIMIT).unwrap();
    restore
        .step(&mut left.dir(), &mut bucket.clone(), &layout, 1)
        .unwrap();
    let first = left.fs.data("db.replica-restore-data").unwrap().to_vec();
    assert!(first.len() > 8192, "a whole first commit");
    for n in 0..=first.len() {
        let mut node = Node::new(Fs::default());
        local::write(&mut node.fs, &scratch, &first[..n]).unwrap();
        Restore::begin(&mut node.dir(), &layout, None, dest, LIMIT)
            .unwrap_or_else(|e| panic!("cut at {n}: {e:?}"));
        assert_eq!(node.fs.data("db.replica-restore-data"), Some(&[][..]));
    }
    // En tot het einde, met een greep uit die lengtes en met andere inhoud.
    let mut lying: Vec<Vec<u8>> = (0..=first.len())
        .step_by(128)
        .map(|n| first[..n].to_vec())
        .collect();
    lying.push(first.clone());
    lying.push(vec![0; 9000]);
    lying.push(vec![0xA5; 9000]);
    lying.push(b"SQLite format 3\0".to_vec());
    // Alles van de commit behalve de superblokken, of alleen die.
    lying.push([&[0; 8192], &first[8192..]].concat());
    lying.push([&first[..8192], &vec![0; first.len() - 8192][..]].concat());
    for (i, bytes) in lying.into_iter().enumerate() {
        let what = format!("case {i}, {} bytes", bytes.len());
        let mut node = Node::new(Fs::default());
        // Rechtstreeks op de schijf, onder de compressie.
        local::write(&mut node.fs, &scratch, &bytes).unwrap();
        let mut restore = Restore::begin(&mut node.dir(), &layout, None, dest, LIMIT)
            .unwrap_or_else(|e| panic!("{what}: {e:?}"));
        let errors = drive(&mut node, &mut bucket.clone(), &layout, &mut restore);
        assert_eq!(errors, [], "{what}");
        restore.finish(&mut node.dir()).unwrap();
        assert!(
            node.read("db.replica-restore-data").unwrap() == image,
            "{what}"
        );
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
