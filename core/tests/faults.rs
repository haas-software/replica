//! Een fout op elk punt van een leven, en dan verder met hetzelfde object:
//! capture, publicatie, bevestiging, tracking, compactie, retentie, zegel en
//! installatie. De uitkomst is de goede database, lokaal en in de store, of een
//! fout die de volgende beurt goedmaakt; nooit een stil verschil.
//!
//! Aanleiding (22-12-2026): een ronde van een herstel telde haar delen al
//! vóór haar commit; faalde die, dan sloeg hetzelfde herstel ze over en
//! kwam er een verkeerde database te staan, zonder fout. Een host houdt zijn
//! objecten na een fout; `reliability.rs` doet dat voor één publicatie met
//! SQLite, deze toetsen voor een heel leven op beide soorten bestanden.
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]
mod support;
use replica_core::{
    maintenance::{Level, Schedule},
    object::Parallel,
    owner::{Config, Replica},
    prepare,
};
use replica_sqlite::compress::{Heap, Policy};
use support::Fs;
use support::node::{
    self, Fault, Image, Node, POLICY, Remote, at, elsewhere, fetch, reopen, settle, write,
};

/// Korte termijnen, zodat één leven alles raakt: vensters van een kwartier,
/// een nieuwe generatie en het opruimen van de vorige.
fn config() -> Config {
    let mut c = node::config();
    c.schedule = Schedule::new(&[Level {
        window: 900,
        keep: 1800,
    }])
    .unwrap();
    c.generation = 9000;
    c.retention = 9000;
    c
}
/// Alle drie de soorten fout op operatie `n`.
fn faults(n: usize) -> [Fault; 3] {
    [Fault::Before(n), Fault::After(n), Fault::Burst(n, 4)]
}
/// Wat een leven kostte: operaties op de schijf en op de store, en waar het
/// allemaal langs kwam.
#[derive(Debug, Default)]
struct Lived {
    disk: usize,
    store: usize,
    failed: usize,
    merged: usize,
    pruned: usize,
    expired: usize,
}

/// Een leven van een eigenaar: snapshot, increments (ook een write terwijl er
/// een publicatie onderweg is), krimp, compactie, een nieuwe generatie en het
/// opruimen van de oude. `disk` en `remote` zijn de fouten; de eigenaar blijft
/// dezelfde, en wat faalde, komt de volgende beurt opnieuw.
fn live(policy: Policy, disk: Option<Fault>, remote: Option<Fault>) -> Lived {
    let what = format!(
        "compressed {}, disk {disk:?}, store {remote:?}",
        policy.create
    );
    let node = Node::with(Fs::default(), policy);
    if policy.create {
        // Een container bouwt na een mislukte `sync` verder op een commit die
        // op een vergeetachtige schijf (`Fs::lossy`) na een stroomuitval weg
        // is, en met hem elke latere. Bekend, niet opgelost, en niet op HopFS
        // (daar valt de node); een gewoon bestand kan er wel tegen.
        node.steady();
    }
    let mut store = Remote::default();
    let mut lived = Lived::default();
    let mut now = 0;
    let right = support::writer();
    let mut r = Replica::create(&mut node.dir(), right.clone(), config(), at(now)).unwrap();
    let mut image = Image::new(512, 150);
    if let Some(fault) = disk {
        node.count().arm(fault);
    }
    if let Some(fault) = remote {
        store.count.arm(fault);
    }
    // Een transactie die faalt, doet de host opnieuw, met dezelfde eigenaar.
    let transact = |r: &mut Replica, image: &Image, pages: &[usize]| {
        let tries = (0..9).find(|_| write(r, &node, image, pages).is_ok());
        tries.unwrap_or_else(|| panic!("{what}: a write never lands"))
    };
    // Eén beurt; tijdens het versturen schrijft de eigenaar door.
    let sync =
        |r: &mut Replica, store: &mut Remote, now: i64, during: Option<(&Image, &[usize])>| {
            let published = match r.capture(&mut node.dir(), at(now)) {
                Ok(Some(publication)) => {
                    let sent = publication.send(&mut node.dir(), store);
                    if let Some((image, pages)) = during {
                        transact(r, image, pages);
                    }
                    r.acknowledge(&mut node.dir(), publication, sent, at(now))
                }
                other => {
                    if let Some((image, pages)) = during {
                        transact(r, image, pages);
                    }
                    other.map(|_| Default::default())
                }
            };
            let maintained = support::sync(r, &mut node.dir(), store, at(now + 1));
            (published, maintained)
        };
    let all: Vec<usize> = (0..150).collect();
    let (mut versions, mut checks) = (vec![image.bytes.clone()], 0);
    transact(&mut r, &image, &all);
    for step in 0..12 {
        // De laatste twee dagen later: de vorige generatie is verlopen.
        now += if step < 10 { 1000 } else { 2 * 86_400 };
        let (size, edits): (usize, Vec<usize>) = match step {
            // Groei, met pagina's die straks weer weg zijn.
            1 => (170, vec![3, 60, 149]),
            // Krimp onder wat al gepubliceerd is, dan weer groei.
            3 => (90, vec![5, 88]),
            4 => (140, vec![7, 100]),
            // Niets te doen, alleen onderhoud.
            6 | 9 => (0, vec![]),
            _ => (image.pages(), vec![step * 7, step * 11]),
        };
        let (published, maintained) = if size == 0 {
            sync(&mut r, &mut store, now, None)
        } else if step % 4 == 2 {
            let pages = image.change(size, &edits);
            sync(&mut r, &mut store, now, Some((&image, &pages)))
        } else {
            let pages = image.change(size, &edits);
            transact(&mut r, &image, &pages);
            sync(&mut r, &mut store, now, None)
        };
        for turn in [&published, &maintained] {
            match turn {
                Ok(synced) => {
                    lived.merged += synced.maintenance.merged;
                    lived.pruned += synced.maintenance.pruned;
                    lived.expired += synced.expired_objects;
                }
                Err(_) => lived.failed += 1,
            }
        }
        assert!(!r.is_closed() || lived.failed > 0, "{what}");
        if r.is_closed() {
            // De eigenaar weet niet wat er staat en zegt dat: opnieuw openen.
            r = reopen(&node, &right, config, now + 2);
        }
        versions.push(image.bytes.clone());
        // Zegt hij na een fout dat alles er staat, dan staat het er ook; en
        // wat er staat, is altijd één hele versie.
        let hit = node.count().hit + store.count.hit > 0;
        if hit && checks < 2 && store.bucket.data.contains_key("replica/test/current") {
            checks += 1;
            let there = elsewhere(&store.bucket, &config());
            assert!(versions.contains(&there), "{what}, step {step}: a mix");
            assert!(
                r.has_changes() || there == image.bytes,
                "{what}, step {step}: confirmed and not in the store"
            );
        }
    }
    lived.failed += settle(&mut r, &node, &mut store, &mut now, 1000, config);
    lived.disk = node.count().ops;
    lived.store = store.count.ops;
    node.count().fault = None;
    store.count.fault = None;
    assert!(node.read("db").unwrap() == image.bytes, "{what}: local");
    assert!(elsewhere(&store.bucket, &config()) == image.bytes, "{what}");
    // Wat er op de schijf staat, zegt hetzelfde: na een stroomuitval gaat een
    // volgend leven verder waar dit was.
    let cold = node.cut();
    assert!(cold.read("db").unwrap() == image.bytes, "{what}: durable");
    drop(r);
    let mut r = reopen(&cold, &right, config, now + 1);
    let pages = image.change(image.pages(), &[42]);
    write(&r, &cold, &image, &pages).unwrap();
    now += 1000;
    let retries = settle(&mut r, &cold, &mut store, &mut now, 1000, config);
    assert_eq!(retries, 0, "{what}: the next life");
    assert!(elsewhere(&store.bucket, &config()) == image.bytes, "{what}");
    assert_eq!(cold.maps.heap(), Heap::default(), "{what}");
    lived
}

/// Een leven per fout, op elke operatie; hoeveel er faalden.
fn every(policy: Policy, on_store: bool) {
    let whole = live(policy, None, None);
    eprintln!("compressed {}: {whole:?}", policy.create);
    // Het leven raakt alles wat het zegt te raken.
    assert_eq!(whole.failed, 0);
    assert!(whole.merged >= 3 && whole.pruned >= 3 && whole.expired >= 3);
    let ops = if on_store { whole.store } else { whole.disk };
    let mut failed = 0;
    // De eerste transactie schrijft 150 pagina's op rij: daarvan een greep.
    let bulk = |n: usize| !on_store && (8..150).contains(&n) && !n.is_multiple_of(25);
    let points: Vec<usize> = (1..=ops).filter(|&n| !bulk(n)).collect();
    for &n in &points {
        for fault in faults(n) {
            let lived = if on_store {
                live(policy, None, Some(fault))
            } else {
                live(policy, Some(fault), None)
            };
            failed += usize::from(lived.failed > 0);
        }
    }
    eprintln!("{failed} lives of {} saw their fault", 3 * points.len());
}
#[test]
fn an_owner_goes_on_after_any_disk_fault_compressed() {
    every(POLICY, false);
}
#[test]
fn an_owner_goes_on_after_any_disk_fault_plain() {
    every(Policy::plain(), false);
}
#[test]
fn an_owner_goes_on_after_any_store_fault() {
    every(POLICY, true);
}

/// De store met een database van een andere schrijver: snapshot, increment,
/// krimp en groei.
fn published() -> (Remote, Image) {
    let (node, mut store, mut now) = (Node::new(Fs::default()), Remote::default(), 0);
    let mut r = Replica::create(&mut node.dir(), support::writer(), config(), at(0)).unwrap();
    let mut image = Image::new(512, 300);
    let all: Vec<usize> = (0..300).collect();
    write(&r, &node, &image, &all).unwrap();
    for (size, edits) in [
        (300, vec![4, 5, 290]),
        (140, vec![9]),
        (260, vec![4, 9, 139]),
    ] {
        settle(&mut r, &node, &mut store, &mut now, 10, config);
        let pages = image.change(size, &edits);
        write(&r, &node, &image, &pages).unwrap();
    }
    settle(&mut r, &node, &mut store, &mut now, 10, config);
    store.count = Default::default();
    (store, image)
}
/// Haalt de database op over een oude lokale kopie heen, met een fout op elke
/// operatie: begin, rondes, zegel, installatie en marker. Na elke fout is de
/// bestemming na een stroomuitval de oude kopie of de nieuwe, en telt zij
/// alleen als compleet als zij dat is. Aan het eind staat de nieuwe er, en een
/// eigenaar gaat er gewoon op verder.
#[test]
fn a_fetch_goes_on_after_any_fault_compressed() {
    fetches(POLICY);
}
#[test]
fn a_fetch_goes_on_after_any_fault_plain() {
    fetches(Policy::plain());
}
fn fetches(policy: Policy) {
    let (store, image) = published();
    let old = Image::new(512, 200);
    let start = |policy| {
        let node = Node::with(Fs::default(), policy);
        let right = support::writer();
        let r = Replica::create(&mut node.dir(), right, config(), at(0)).unwrap();
        let all: Vec<usize> = (0..200).collect();
        write(&r, &node, &old, &all).unwrap();
        node
    };
    let run = |policy, disk: Option<Fault>, remote: Option<Fault>| {
        let what = format!("disk {disk:?}, store {remote:?}");
        let (node, mut store) = (start(policy), store.clone());
        store.bucket.parallel = Some(Parallel {
            requests: 2,
            bytes: 1 << 20,
        });
        *node.count() = Default::default();
        if let Some(fault) = disk {
            node.count().arm(fault);
        }
        if let Some(fault) = remote {
            store.count.arm(fault);
        }
        let failed = |node: &Node| {
            let cold = node.cut();
            let there = cold.read("db").unwrap();
            assert!(there == old.bytes || there == image.bytes, "{what}: a mix");
            let options = Replica::options;
            let opened = prepare::open_local(&mut cold.dir(), options(&config(), at(50)));
            if let Some(opened) = opened.unwrap() {
                // De oude kopie had nooit een complete generatie.
                let complete = opened.marker.value.complete;
                assert_eq!(complete, there == image.bytes, "{what}");
            }
        };
        let (errors, progress) = fetch(&node, &mut store, &config(), at(40), 2, failed)
            .unwrap_or_else(|e| panic!("{what}: {e:?}"));
        let ops = (node.count().ops, store.count.ops);
        // De pagina's gaan gecomprimeerd de container in, bijna allemaal.
        assert_eq!(progress.straight > 100, policy.create, "{what}");
        node.count().fault = None;
        store.count.fault = None;
        assert_eq!(node.maps.heap(), Heap::default(), "{what}: a map left");
        let node = node.cut();
        assert!(node.read("db").unwrap() == image.bytes, "{what}");
        assert!(node.fs().data(node::SCRATCH).is_none(), "{what}");
        // De volgende schrijver op dit bestand.
        let mut r = reopen(&node, &support::writer_with(2), config, 60);
        let (mut image, mut now) = (image.clone(), 60);
        let pages = image.change(270, &[1, 200]);
        write(&r, &node, &image, &pages).unwrap();
        assert_eq!(settle(&mut r, &node, &mut store, &mut now, 10, config), 0);
        assert!(elsewhere(&store.bucket, &config()) == image.bytes, "{what}");
        (errors, ops)
    };
    let (_, (disk, remote)) = run(policy, None, None);
    let mut failed = 0;
    // Een greep uit de writes van pagina's; het begin en alles vanaf het
    // zegel helemaal.
    let point = |n: &usize| *n <= 12 || *n + 60 > disk || n.is_multiple_of(7);
    let disk_points: Vec<usize> = (1..=disk).filter(point).collect();
    let points = disk_points.len();
    for fault in disk_points.into_iter().flat_map(faults) {
        failed += usize::from(run(policy, Some(fault), None).0 > 0);
    }
    for fault in (1..=remote).flat_map(faults) {
        failed += usize::from(run(policy, None, Some(fault)).0 > 0);
    }
    eprintln!("{disk} disk and {remote} store operations, {failed} fetches failed on the way");
    assert!(failed > points);
}
