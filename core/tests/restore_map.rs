//! Een herstel op gecomprimeerde opslag, zoals een host het doet: elke ronde
//! een nieuwe opslag op dezelfde map, met één `Maps`. Een ronde schrijft haar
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
    owner::Replica,
    restore::{self, Restore},
    segment,
    time::Time,
};
use replica_sqlite::compress::{Heap, Policy, SEGMENT};
use replica_sqlite::{OpenFlags, Storage};
use support::node::{self, Count, Fault, Image, Node, NotStored, POLICY, Remote, at, fetch};
use support::{Bucket, Fs};

const PREFIX: &str = "replica/test/gen/";
const PAGE: usize = 512;
const LIMIT: u32 = 1 << 20;

/// Pagina `n` met merk `mark`: een kwart ruis, de rest samendrukbaar; soms
/// helemaal ruis (staat rauw in een segment) of helemaal nul.
fn page(n: u32, mark: u8) -> [u8; PAGE] {
    let mut out = [mark; PAGE];
    let noise = match n % 17 {
        5 => PAGE,
        6 => return [0; PAGE],
        _ => PAGE / 4,
    };
    let mut x = u64::from(n) << 8 | u64::from(mark) | 1 << 40;
    for b in &mut out[..noise] {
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
    let parts: Vec<Vec<u32>> = pages.chunks(each).map(<[u32]>::to_vec).collect();
    manifest_of(bucket, image, seq, (total, total), &parts)
}
/// Een manifest met precies deze delen, dat eerst krimpt naar `min` pagina's
/// en eindigt op `total`. Elk deel heeft eigen inhoud, ook voor een pagina die
/// een eerder deel al had.
fn manifest_of(
    bucket: &mut Bucket,
    image: &mut Vec<u8>,
    seq: u64,
    (min, total): (u32, u32),
    pages: &[Vec<u32>],
) -> Manifest {
    let size = u64::from(total) * PAGE as u64;
    image.resize(min as usize * PAGE, 0);
    image.resize(size as usize, 0);
    let mut parts = Vec::new();
    for (i, numbers) in pages.iter().enumerate() {
        let mark = (seq as u8) << 4 | i as u8;
        let data: Vec<_> = numbers.iter().map(|&n| (n, page(n, mark))).collect();
        for (n, bytes) in &data {
            image[(*n as usize - 1) * PAGE..][..PAGE].copy_from_slice(bytes);
        }
        let data: Vec<_> = data.iter().map(|(n, b)| (*n, &b[..])).collect();
        // De meeste delen gecomprimeerd, een derde niet.
        let packed = !(seq + i as u64).is_multiple_of(3);
        let bytes = segment::encode_with(PAGE as u32, size, &data, packed).unwrap();
        let key = format!("{PREFIX}data/{seq}-{i}");
        parts.push(Part {
            key: key.clone(),
            size: bytes.len() as u64,
            hash: leancrypto::sha256::Sha256::digest(&bytes),
        });
        bucket.data.insert(key, bytes);
    }
    Manifest {
        min_size: u64::from(min) * PAGE as u64,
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

/// Een plan waarin alles door elkaar ligt: latere delen van de snapshot
/// overschrijven eerdere (een beeld over meer rustmomenten), increments
/// overschrijven elkaar over de grens van een ronde heen, één krimpt en groeit
/// binnen zichzelf, één krimpt naar een derde, en het laatste groeit voorbij wat
/// er ooit was.
fn tangled() -> (Bucket, Layout, Vec<u8>) {
    let range = |from: u32, to: u32| (from..=to).collect::<Vec<u32>>();
    let (mut bucket, mut image) = (Bucket::default(), Vec::new());
    let mut add =
        |seq, sizes, parts: &[Vec<u32>]| manifest_of(&mut bucket, &mut image, seq, sizes, parts);
    let snapshot = add(
        1,
        (150, 150),
        &[
            range(1, 60),
            range(61, 150),
            range(40, 80),
            vec![1, 60, 61, 150],
        ],
    );
    let commits = vec![
        add(2, (150, 150), &[range(20, 50), range(45, 70), vec![1, 50]]),
        add(3, (90, 140), &[range(80, 140), vec![1, 90, 91]]),
        add(4, (50, 50), &[vec![1, 49, 50]]),
        add(
            5,
            (50, 170),
            &[range(51, 120), range(110, 170), vec![1, 50, 51]],
        ),
    ];
    let layout = Layout::new(snapshot, commits, PREFIX).unwrap();
    (bucket, layout, image)
}

/// Herstelt `total` pagina's in rondes van één deel van 1000 pagina's: wat een
/// gewone ronde na de eerste leest (de mediaan) en de hoogste, alles samen, en hoe
/// groot het bestand werd.
fn measured(total: u32) -> (u64, u64, Count, u64) {
    let (mut bucket, layout, image) = remote(total, 1000);
    let dest = Name::new("db").unwrap();
    let node = Node::new(Fs::default());
    let mut restore = Restore::begin(&mut node.dir(), &layout, None, dest, LIMIT).unwrap();
    let mut rounds = Vec::new();
    loop {
        let before = node.count().read;
        let more = restore
            .step(&mut node.dir(), &mut bucket, &layout, 1)
            .unwrap();
        if restore.progress().rounds > 1 {
            rounds.push(node.count().read - before);
        }
        assert!(node.maps.heap().files <= 1);
        if !more {
            break;
        }
    }
    let staged = restore.finish(&mut node.dir()).unwrap();
    let count = *node.count();
    assert_eq!(node.maps.heap(), Heap::default(), "nothing left behind");
    staged
        .verify(&mut node.dir(), |_, _| Ok(()))
        .unwrap()
        .publish(&mut node.dir(), "generation")
        .unwrap();
    assert!(node.read("db").unwrap() == image);
    assert_eq!(node.maps.heap(), Heap::default());
    rounds.sort_unstable();
    let size = node.fs().data("db").unwrap().len() as u64;
    let (median, most) = (rounds[rounds.len() / 2], *rounds.last().unwrap());
    (median, most, count, size)
}

#[test]
fn a_round_reads_nothing_of_the_file_back_whatever_its_size() {
    let (small, _, few, _) = measured(3_000);
    let (large, most, many, size) = measured(60_000);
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
    // Eén keer het bestand, en de checkpoints van zijn kaart.
    assert!(many.written * 10 < size * 13, "{} for {size}", many.written);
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
    let whole = |node: &Node| -> replica_core::Result<()> {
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
        let node = Node::new(Fs::default());
        local::write(&mut node.dir(), &dest, b"old database").unwrap();
        node
    };
    let node = start();
    let first = node.fs().ops;
    whole(&node).unwrap();
    let ops = node.fs().ops - first;
    assert!(node.read("db").unwrap() == image);
    let scratch = "db.replica-restore-data";
    for after in [false, true] {
        for step in 1..=ops {
            let what = format!("step {step} of {ops}, after {after}");
            let node = start();
            let ops = node.fs().ops;
            node.fs().fail = Some((ops + step, after));
            let result = whole(&node);
            node.fs().fail = None;
            assert_eq!(node.maps.heap(), Heap::default(), "{what}: a map left");
            let truth = Node::new(node.fs().clone()).read(scratch);
            assert!(node.read(scratch) == truth, "{what}: a stale map");
            let cold = Node::new(node.fs().cold());
            let intent = cold.fs().data("db.replica-restoring").is_some();
            let db = cold.read("db").unwrap();
            assert!(db == b"old database" || db == image, "{what}: a mix");
            assert!(result.is_err() || (db == image && !intent), "{what}");
            for node in [&node, &cold] {
                whole(node).unwrap();
                assert!(node.read("db").unwrap() == image, "{what}");
                assert!(node.fs().data(scratch).is_none(), "{what}");
                assert_eq!(node.maps.heap(), Heap::default(), "{what}");
            }
        }
    }
}

/// Zet `restore` door tot elk deel er is, door fouten van de store heen. Faalt de
/// schijf, dan die fout: het herstel blijft daarbij en doet niets meer.
fn drive(
    node: &Node,
    bucket: &mut Bucket,
    layout: &Layout,
    restore: &mut Restore,
) -> Option<Error> {
    for _ in 0..99 {
        let before = restore.progress();
        match restore.step(&mut node.dir(), bucket, layout, 3) {
            Ok(true) => {}
            Ok(false) => return None,
            Err(e @ Error::Storage(_)) => {
                let (ops, calls) = (node.fs().ops, bucket.calls);
                for _ in 0..3 {
                    let again = restore.step(&mut node.dir(), bucket, layout, 3);
                    assert_eq!(again, Err(e));
                }
                assert_eq!((node.fs().ops, bucket.calls), (ops, calls), "more work");
                return Some(e);
            }
            Err(_) => {
                // Van een mislukte ronde telt niets.
                let after = restore.progress();
                assert_eq!((after.bytes, after.parts), (before.bytes, before.parts));
            }
        }
    }
    panic!("stuck");
}

/// Een fout op elke write, sync en truncate van een ronde, ervoor en erna, of
/// een reeks van vier (dan faalt ook de commit bij het sluiten). Het herstel
/// blijft bij die fout en er is niets geïnstalleerd; een nieuw herstel over wat
/// er dan ligt, in hetzelfde leven of na een stroomuitval, geeft de goede
/// database, ook na een herstart. Met één en met drie delen per ronde, en op een
/// gecomprimeerd en een gewoon bestand.
#[test]
fn a_disk_error_ends_the_restore_and_a_new_one_gives_the_right_database() {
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
        for kind_of in [Fault::Before, Fault::After, |n| Fault::Burst(n, 4)] {
            // Het begin helemaal; van de writes daarna een op de drie.
            for step in (1..40).chain((40..).step_by(3)) {
                let fault = kind_of(step);
                let what = format!("width {width}, {fault:?}");
                let mut bucket = bucket.clone();
                bucket.parallel = Some(Parallel {
                    requests: width,
                    bytes: 1 << 20,
                });
                let node = Node::with(Fs::default(), policy);
                let mut restore =
                    Restore::begin(&mut node.dir(), &layout, None, dest, LIMIT).unwrap();
                node.count().arm(fault);
                let error = drive(&node, &mut bucket, &layout, &mut restore);
                assert_eq!(error.is_some(), node.count().hit > 0, "{what}");
                node.count().fault = None;
                let Some(error) = error else {
                    break;
                };
                assert_eq!(restore.finish(&mut node.dir()).err(), Some(error));
                assert_eq!(node.maps.heap(), Heap::default(), "{what}");
                // Om en om in hetzelfde leven en na een stroomuitval.
                let node = if step % 2 == 0 { node } else { node.cut() };
                assert!(node.fs().data("db").is_none(), "{what}");
                let mut again =
                    Restore::begin(&mut node.dir(), &layout, None, dest, LIMIT).unwrap();
                assert_eq!(drive(&node, &mut bucket, &layout, &mut again), None);
                let total = again.progress().total;
                assert_eq!(again.progress().bytes, total, "{what}");
                assert_eq!(again.progress().straight > 0, policy.create, "{what}");
                assert!(again.progress().repacked > 0, "{what}");
                let result = again
                    .finish(&mut node.dir())
                    .unwrap()
                    .verify(&mut node.dir(), |_, _| Ok(()))
                    .unwrap()
                    .publish(&mut node.dir(), "generation")
                    .unwrap();
                assert_eq!((result.sequence, result.bytes), (3, total));
                let restarted = node.cut().read("db").unwrap();
                assert!(restarted == image, "{what}: a wrong database");
                faults[kind] += 1;
            }
        }
    }
    eprintln!("faults: {faults:?}");
    assert!(faults.iter().all(|&n| n > 500), "{faults:?}");
}

/// Een fout van de store in de ene ronde en een van de schijf in een volgende, op
/// het plan waarin delen elkaar overschrijven en de database krimpt en groeit.
/// Na de eerste gaat het herstel verder waar het was, bij de tweede blijft het;
/// dan valt de stroom uit, en een nieuw herstel over wat er ligt (dat zelf ook een
/// fout van de store treft) geeft de goede database, ook na een herstart.
#[test]
fn a_store_error_a_disk_error_and_a_power_cut_end_with_the_right_database() {
    let (bucket, layout, image) = tangled();
    let dest = Name::new("db").unwrap();
    let flaky = || Some(("/data/".into(), 4));
    let mut faults = 0;
    for (width, policy) in [(1, POLICY), (3, POLICY), (3, Policy::plain())] {
        for fault in (1..).flat_map(|n| [Fault::Before(n), Fault::After(n), Fault::Burst(n, 3)]) {
            let what = format!("width {width}, {fault:?}");
            let mut bucket = bucket.clone();
            bucket.parallel = Some(Parallel {
                requests: width,
                bytes: 1 << 20,
            });
            let node = Node::with(Fs::default(), policy);
            let mut restore = Restore::begin(&mut node.dir(), &layout, None, dest, LIMIT).unwrap();
            bucket.get_flaky = flaky();
            node.count().arm(fault);
            let error = drive(&node, &mut bucket, &layout, &mut restore);
            assert_eq!(error.is_some(), node.count().hit > 0, "{what}");
            if error.is_none() {
                break;
            }
            let cold = node.cut();
            assert!(cold.fs().data("db").is_none());
            let mut again = Restore::begin(&mut cold.dir(), &layout, None, dest, LIMIT).unwrap();
            bucket.get_flaky = flaky();
            assert_eq!(drive(&cold, &mut bucket, &layout, &mut again), None);
            again.finish(&mut cold.dir()).unwrap();
            let there = cold.cut().read("db.replica-restore-data").unwrap();
            assert!(there == image, "{what}: a wrong database");
            faults += 1;
        }
    }
    assert!(faults > 1500, "{faults}");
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
        let node = Node::new(Fs::default());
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
        let ops = node.fs().ops;
        for _ in 0..4 {
            let failed = restore.step(&mut node.dir(), &mut bucket, &layout, 2);
            assert_eq!(failed, Err(error));
            let now = restore.progress();
            assert_eq!((now.bytes, now.parts), (before.bytes, before.parts));
        }
        assert_eq!(node.fs().ops, ops, "nothing written");
        bucket.get_flaky = None;
        bucket.data.insert(key.clone(), good.clone());
        bucket.rounds.clear();
        let error = drive(&node, &mut bucket, &layout, &mut restore);
        assert_eq!(error, None);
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
    let left = Node::new(Fs::default());
    let mut restore = Restore::begin(&mut left.dir(), &layout, None, dest, LIMIT).unwrap();
    restore
        .step(&mut left.dir(), &mut bucket.clone(), &layout, 1)
        .unwrap();
    let first = left.fs().data("db.replica-restore-data").unwrap().to_vec();
    assert!(first.len() > 8192, "a whole first commit");
    for n in 0..=first.len() {
        let node = Node::new(Fs::default());
        local::write(&mut *node.fs(), &scratch, &first[..n]).unwrap();
        Restore::begin(&mut node.dir(), &layout, None, dest, LIMIT)
            .unwrap_or_else(|e| panic!("cut at {n}: {e:?}"));
        assert_eq!(node.fs().data("db.replica-restore-data"), Some(&[][..]));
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
        let node = Node::new(Fs::default());
        // Rechtstreeks op de schijf, onder de compressie.
        local::write(&mut *node.fs(), &scratch, &bytes).unwrap();
        let mut restore = Restore::begin(&mut node.dir(), &layout, None, dest, LIMIT)
            .unwrap_or_else(|e| panic!("{what}: {e:?}"));
        let error = drive(&node, &mut bucket.clone(), &layout, &mut restore);
        assert_eq!(error, None, "{what}");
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
    let node = Node::new(Fs::default());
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

/// De container van een herstelde database krijgt haar paginamaat, niet die van
/// de `Policy`. Kreeg hij die van de `Policy`, dan was elke pagina een
/// read-modify-write: vijftien keer de I/O en drie keer het bestand.
#[test]
fn a_restored_container_has_the_page_size_of_its_database() {
    for page in [512, 4096, 16384] {
        let image = Image::new(page, 1_500_000 / page);
        let mut store = Remote::default();
        let source = Node::with(Fs::default(), Policy::plain());
        let config = node::config;
        let writer = support::writer();
        let mut r = Replica::create(&mut source.dir(), writer, config(), at(0)).unwrap();
        let all: Vec<usize> = (0..image.pages()).collect();
        node::write(&r, &source, &image, &all).unwrap();
        node::settle(&mut r, &source, &mut store, &mut 0, 10, config);
        let restored = |page_size| {
            let policy = Policy {
                create: true,
                page_size,
            };
            let node = Node::with(Fs::default(), policy);
            fetch(&node, &mut store.clone(), &config(), at(20), 2, |_| ()).unwrap();
            assert!(node.read("db").unwrap() == image.bytes);
            let count = *node.count();
            let mut dir = node.dir();
            let id = dir.open(c"db", OpenFlags(2)).unwrap();
            let stats = dir.stats(id).unwrap().unwrap();
            assert_eq!(stats.page_size as usize, page, "policy {page_size}");
            (count.written, stats.physical)
        };
        let own = restored(page as u32);
        for policy in [512, 4096, 65536] {
            assert_eq!(restored(policy), own, "database {page}, policy {policy}");
        }
    }
}

/// Herstelt `layout` op een lege node, met de pagina's zo de container in of
/// (`unpacked`) uitgepakt en weer ingepakt: de fout, of het beeld en het verloop.
fn either_way(
    bucket: &Bucket,
    layout: &Layout,
    policy: Policy,
    unpacked: bool,
) -> replica_core::Result<(Vec<u8>, restore::Progress)> {
    let (mut bucket, node) = (bucket.clone(), Node::with(Fs::default(), policy));
    let dest = Name::new("db").unwrap();
    fn run<B: Storage>(
        b: &mut B,
        bucket: &mut Bucket,
        layout: &Layout,
        dest: Name,
    ) -> replica_core::Result<restore::Progress> {
        let mut restore = Restore::begin(b, layout, None, dest, LIMIT)?;
        while restore.step(b, bucket, layout, 1)? {}
        let progress = restore.progress();
        restore.finish(b)?;
        Ok(progress)
    }
    let progress = if unpacked {
        run(&mut NotStored(node.dir()), &mut bucket, layout, dest)?
    } else {
        run(&mut node.dir(), &mut bucket, layout, dest)?
    };
    Ok((node.cut().read("db.replica-restore-data")?, progress))
}

/// Gecomprimeerde pagina's zo de container in geeft dezelfde database als
/// uitpakken en weer inpakken, met rauwe, lege en gecomprimeerde pagina's in
/// gemengde segmenten, overlappende manifesten, krimp en groei. Een gewoon
/// bestand, een andere paginamaat en een omhulsel dat de vraag niet doorgeeft,
/// nemen de oude weg.
#[test]
fn stored_pages_give_the_same_database_as_unpacked_ones() {
    for (bucket, layout, image) in [tangled(), remote(3_000, 100)] {
        let (straight, a) = either_way(&bucket, &layout, POLICY, false).unwrap();
        let (unpacked, b) = either_way(&bucket, &layout, POLICY, true).unwrap();
        assert!(straight == image && unpacked == image);
        assert!(a.straight > a.repacked, "{a:?}");
        assert_eq!((b.straight, b.repacked), (0, a.straight + a.repacked));
        let other = Policy {
            create: true,
            page_size: 1024,
        };
        for policy in [Policy::plain(), other] {
            let (got, c) = either_way(&bucket, &layout, policy, false).unwrap();
            assert!(got == image);
            assert_eq!((c.straight, c.repacked), (0, b.repacked), "{policy:?}");
        }
    }
}

/// Pagina 1 gaat altijd uitgepakt, ook als de container er al is.
#[test]
fn page_one_is_always_unpacked() {
    let (mut bucket, mut image) = (Bucket::default(), Vec::new());
    let snapshot = manifest(&mut bucket, &mut image, 1, 3, 3, &[1, 2, 3]);
    let commit = manifest(&mut bucket, &mut image, 2, 3, 3, &[1, 2]);
    let layout = Layout::new(snapshot, vec![commit], PREFIX).unwrap();
    let (got, progress) = either_way(&bucket, &layout, POLICY, false).unwrap();
    assert!(got == image);
    assert_eq!((progress.straight, progress.repacked), (3, 2));
}

/// Een kapot blok in een deel waarvan elke hash klopt (een kapotte schrijver):
/// op elke byte van een gecomprimeerde pagina. Het herstel oordeelt er precies
/// zo over als wanneer het de pagina uitpakt: een fout, of dezelfde bytes.
#[test]
fn a_malformed_stored_page_is_an_error_and_never_a_slot() {
    let first = page(1, 1);
    let last = page(2, 1);
    let good = [(1, &first[..]), (2, &last[..])];
    let good = segment::encode_with(PAGE as u32, 2 * PAGE as u64, &good, true).unwrap();
    // De kop, pagina 1 met haar kop, en de kop van pagina 2.
    let length = |at: usize| u32::from_be_bytes(good[at..at + 4].try_into().unwrap()) as usize;
    let from = 24 + 8 + length(28) + 8;
    let to = good.len() - 32;
    assert!((100..PAGE).contains(&(to - from)));
    let (mut refused, mut taken) = (0, 0);
    for at in from..to {
        for flip in [0x01, 0x10, 0xFF] {
            let mut bytes = good[..to].to_vec();
            bytes[at] ^= flip;
            bytes.extend(replica_core::hash(&bytes));
            let mut bucket = Bucket::default();
            let (mut image, pages) = (Vec::new(), [vec![1, 2]]);
            let mut snapshot = manifest_of(&mut bucket, &mut image, 1, (2, 2), &pages);
            let part = &mut snapshot.parts[0];
            (part.size, part.hash) = (bytes.len() as u64, replica_core::hash(&bytes));
            bucket.data.insert(part.key.clone(), bytes);
            let layout = Layout::new(snapshot, vec![], PREFIX).unwrap();
            let straight = either_way(&bucket, &layout, POLICY, false);
            let unpacked = either_way(&bucket, &layout, POLICY, true);
            match (straight, unpacked) {
                (Ok((straight, progress)), Ok((unpacked, _))) => {
                    assert!(straight == unpacked, "byte {at}, {flip:#x}");
                    assert_eq!(progress.straight, 1);
                    taken += 1;
                }
                (Err(a), Err(b)) => {
                    assert_eq!((a, b), (Error::Corrupt, Error::Corrupt));
                    refused += 1;
                }
                (a, b) => panic!("byte {at}, {flip:#x}: {:?} {:?}", a.err(), b.err()),
            }
        }
    }
    assert!(refused > 10 && taken > 100, "{refused} {taken}");
}
