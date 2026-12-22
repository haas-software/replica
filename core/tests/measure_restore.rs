//! Measurement, not a test: what a restore costs per MB downloaded, on SQLite
//! pages of 16 KiB full of JSON documents, with the pages unpacked and packed
//! again (a wrapper that does not forward `write_stored`) and with the stored
//! bytes going straight into the container. One thread, no store and no `fsync`
//! in the way: the time is CPU and page cache. `cargo test --release -p
//! replica-core --test measure_restore -- --ignored --nocapture`.
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]
mod support;
use replica_core::{
    capture::Plan,
    local::{self, Name},
    manifest::{Layout, Part},
    object,
    owner::{Config, Replica},
    replication,
    restore::{Progress, Restore},
    segment::{Segment, Segments},
    time::Time,
    tracking::Tracking,
};
use replica_sqlite::compress::{Compressed, Maps, Policy};
use replica_sqlite::{Engine, Storage, host::Dir, lz};
use std::{hint::black_box, time::Instant};
use support::{Bucket, node::NotStored};

const PAGE: usize = 16384;
#[test]
#[ignore = "a measurement over 100 MB"]
fn measure_a_restore_of_json_pages() {
    let root = std::env::temp_dir().join(format!("replica-restore-{}", std::process::id()));
    let name = Name::new("main.db").unwrap();
    let at = |n: i64| Time::unix(1_790_765_296 + n, 0).unwrap();
    let maps = Maps::new();
    let dir = |sub: &str| {
        let dir = Dir::volatile(root.join(sub)).unwrap();
        Compressed::shared(dir, Policy::compressed(), &maps)
    };
    // The database: orders as an application stores them.
    let mut bucket = Bucket::default();
    let mut config = Config::new("m/t", &"1".repeat(64), name, 1 << 22).unwrap();
    config.compress = true;
    let mut source = dir("source");
    let mut r = Replica::create(&mut source, support::writer(), config, at(0)).unwrap();
    {
        let mut vfs = r.vfs(&mut source).unwrap();
        let mut heap = vec![0_u64; 4 << 20];
        // SAFETY: the only SQLite runtime of this test process.
        let mut engine = unsafe { Engine::initialize_paged(&mut heap, &mut vfs, 16384) }.unwrap();
        let mut db = engine.open(c"main.db").unwrap();
        db.execute(c"PRAGMA page_size=16384").unwrap();
        db.execute(c"CREATE TABLE doc(id TEXT PRIMARY KEY, body TEXT) WITHOUT ROWID")
            .unwrap();
        db.execute(
            c"WITH RECURSIVE k(i) AS (SELECT 1 UNION ALL SELECT i+1 FROM k WHERE i<150000)
            INSERT INTO doc SELECT printf('orders/%08d', i), json_object('Id', 'orders/' || i,
              'Number', 100000 + i, 'Debtor', 'debtors/' || (i*7919 % 3301), 'Date',
              printf('2026-%02d-%02dT%02d:%02d:00.0000000', 1+i%12, 1+i%28, i%24, i*13%60),
              'Reference', hex(randomblob(6)), 'Status', CASE i%3 WHEN 0 THEN 'Open' ELSE 'Invoiced' END,
              'Lines', json_array(
                json_object('Article', 'articles/' || (i*31 % 15013), 'Description', 'Rosa Red Naomi ' || (40+i%5*10) || ' cm', 'Quantity', (1+i%40)*20, 'Price', (abs(random())%900)/1000.0, 'Vat', 9.0, 'Remark', NULL),
                json_object('Article', 'articles/' || (i*37 % 15013), 'Description', 'Tulipa Strong Gold ' || (30+i%4*5) || ' cm', 'Quantity', (1+i%30)*50, 'Price', (abs(random())%900)/1000.0, 'Vat', 9.0, 'Remark', NULL),
                json_object('Article', 'articles/' || (i*41 % 15013), 'Description', 'Chrysanthemum Baltica White', 'Quantity', (1+i%20)*10, 'Price', (abs(random())%900)/1000.0, 'Vat', 21.0, 'Remark', hex(randomblob(4)))),
              'CreatedBy', 'users/' || (i%23), 'Deleted', json('false')) FROM k",
        )
        .unwrap();
    }
    support::sync(&mut r, &mut source, &mut bucket, at(100)).unwrap();
    while r.has_changes() {
        support::sync(&mut r, &mut source, &mut bucket, at(200)).unwrap();
    }
    let prefix = replication::generation_prefix("m/t", &r.try_marker().unwrap().generation);
    let layout = object::layout(&mut bucket, &prefix.unwrap()).unwrap();
    let parts: Vec<&Part> = layout
        .plan(None)
        .unwrap()
        .iter()
        .flat_map(|m| &m.parts)
        .collect();
    let mb = parts.iter().map(|p| p.size).sum::<u64>() as f64 / 1e6;

    // The parts of the work, each on its own over the same segments.
    let clock = |f: &mut dyn FnMut()| {
        let began = Instant::now();
        f();
        began.elapsed().as_secs_f64() * 1e3 / mb
    };
    let bodies: Vec<&Vec<u8>> = parts.iter().map(|p| &bucket.data[&p.key]).collect();
    let mut segments = Vec::new();
    let hash = clock(&mut || {
        segments = parts
            .iter()
            .zip(&bodies)
            .map(|(p, b)| p.read(b).unwrap())
            .collect();
    });
    let pages = || segments.iter().flat_map(Segment::pages);
    let count = pages().count();
    let mut page = vec![0_u8; PAGE];
    let unzip = clock(&mut || {
        for (_, stored) in pages() {
            stored.read(&mut page).unwrap();
            black_box(&page);
        }
    });
    let check = clock(&mut || {
        for (_, stored) in pages().filter(|(_, s)| s.stored().len() < PAGE) {
            black_box(lz::decoded_len(stored.stored(), PAGE).unwrap());
        }
    });
    let (mut encoder, mut out) = (lz::Encoder::new().unwrap(), vec![0; PAGE - 1]);
    let both = clock(&mut || {
        for (_, stored) in pages() {
            stored.read(&mut page).unwrap();
            black_box(encoder.compress(&page, &mut out));
        }
    });
    println!(
        "MEASURE pages={count} downloaded_mb={mb:.1} ratio={:.2}; ms per MB downloaded: \
         hash {hash:.2}, unzip {unzip:.2}, zip {:.2}, check {check:.2}",
        (count * PAGE) as f64 / 1e6 / mb,
        both - unzip
    );
    for round in 0..3 {
        let (old, a) = restore(&mut NotStored(dir("old")), &mut bucket, &layout, name);
        let (new, b) = restore(&mut dir("new"), &mut bucket, &layout, name);
        assert_eq!((a.straight, b.straight + b.repacked), (0, count as u64));
        println!(
            "MEASURE round={round} whole restore, ms per MB: before {:.2}, after {:.2} \
             (straight {}, repacked {})",
            old / mb,
            new / mb,
            b.straight,
            b.repacked
        );
    }
    let read = |sub: &str| {
        let scratch = Name::new("main.db.replica-restore-data").unwrap();
        local::read(&mut dir(sub), &scratch, 1 << 30).unwrap()
    };
    assert!(read("old") == read("new"), "page for page the same");
    // A snapshot of the container, a segment of 4 MiB per step as the owner
    // takes it in a quiet moment.
    println!(
        "MEASURE snapshot, unpacked and packed again: {}",
        snapshot(&mut NotStored(dir("new")))
    );
    println!("MEASURE snapshot, as stored: {}", snapshot(&mut dir("new")));
    std::fs::remove_dir_all(&root).unwrap();
}
fn snapshot<B: Storage>(b: &mut B) -> String {
    let path = Name::new("main.db.replica-restore-data").unwrap();
    let tracking = Tracking::new(path, 1 << 22).unwrap();
    let segments = Segments {
        bytes: 4 << 20,
        compress: true,
    };
    let mut plan = Plan::new(b, path, &tracking, true, 0, segments)
        .unwrap()
        .unwrap();
    let (mut steps, began) = (1, Instant::now());
    while plan.step(b).unwrap() {
        steps += 1;
    }
    let ms = began.elapsed().as_secs_f64() * 1e3 / f64::from(steps);
    format!("{ms:.1} ms per step, {:?}", plan.finish(b).unwrap().stats)
}
/// A whole restore to its scratch file, one part per round: milliseconds.
fn restore<B: Storage>(
    b: &mut B,
    bucket: &mut Bucket,
    layout: &Layout,
    name: Name,
) -> (f64, Progress) {
    let began = Instant::now();
    let mut restore = Restore::begin(b, layout, None, name, 1 << 22).unwrap();
    while restore.step(b, bucket, layout).unwrap() {}
    let progress = restore.progress();
    restore.finish(b).unwrap();
    (began.elapsed().as_secs_f64() * 1e3, progress)
}
