//! Wat elke herhaalde operatie leest en schrijft, op een kleine en op een
//! vijftien keer zo grote database: een grens die niet met het bestand meegroeit.
//!
//! Aanleiding (22-12-2026): een herstel las per ronde zijn hele kaart en zijn
//! vorige ronde terug, 27,6 GB voor 1,45 GB geschreven, en geen toets die het
//! zag. Een nieuwe herhaalde operatie krijgt hier haar grens. Het herstel zelf
//! staat in `restore_map.rs`.
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]
mod support;
use replica_core::{
    maintenance::{Level, Schedule},
    owner::{Config, Replica},
};
use replica_sqlite::{OpenFlags, Storage, compress::Policy};
use support::Fs;
use support::node::{self, Count, Image, Node, POLICY, Remote, at, elsewhere, reopen, write};

const SMALL: usize = 2_000;
const LARGE: usize = 30_000;
fn config() -> Config {
    let mut c = node::config();
    c.schedule = Schedule::new(&[Level {
        window: 900,
        keep: 1800,
    }])
    .unwrap();
    c
}

/// Wat één operatie kostte.
#[derive(Clone, Copy, Debug)]
struct Cost {
    read: u64,
    written: u64,
    ops: usize,
    /// De store: bytes op en neer, en calls.
    up: u64,
    down: u64,
    calls: usize,
}
/// Eén publicatie, en hoeveel pagina's haar beeld zelf inpakte: het rekenwerk
/// dat met het beeld meegroeit en dat de schijf en de store niet laten zien.
fn publish(r: &mut Replica, node: &Node, store: &mut Remote, now: i64) -> u64 {
    let publication = r.capture(&mut node.dir(), at(now)).unwrap().unwrap();
    let packed = publication.stats().packed;
    let sent = publication.send(&mut node.dir(), store);
    r.acknowledge(&mut node.dir(), publication, sent, at(now))
        .unwrap();
    packed
}
/// Meet `f`.
fn cost(node: &Node, store: &mut Remote, f: impl FnOnce(&mut Remote)) -> Cost {
    *node.count() = Count::default();
    store.count = Count::default();
    f(store);
    let (d, s) = (*node.count(), store.count);
    Cost {
        read: d.read,
        written: d.written,
        ops: d.ops,
        up: s.written,
        down: s.read,
        calls: s.ops,
    }
}
#[derive(Debug)]
struct Costs {
    snapshot: Cost,
    transaction: Cost,
    publish: Cost,
    quiet: Cost,
    merge: Cost,
    audit: Cost,
    idle: Cost,
    closed: Cost,
    open: Cost,
}
/// Een eigenaar met een open verbinding (die houdt de kaart van `db` vast,
/// zoals bij een host) op een database van `pages` pagina's.
fn measured(policy: Policy, pages: usize) -> Costs {
    let mut node = Node::with(Fs::default(), policy);
    node.share();
    let mut store = Remote::default();
    let right = support::writer();
    let mut r = Replica::create(&mut node.dir(), right, config(), at(0)).unwrap();
    let mut image = Image::new(512, pages);
    write(&r, &node, &image, &(0..pages).collect::<Vec<_>>()).unwrap();
    let mut connection = node.dir();
    let open = connection.open(c"db", OpenFlags(0x102)).unwrap();
    // Een container geeft haar pagina's zoals zij opgeslagen zijn: geen enkele
    // wordt uitgepakt en weer ingepakt, ook niet van een hele snapshot.
    let send = |r: &mut Replica, store: &mut Remote, now: i64| {
        let packed = publish(r, &node, store, now);
        assert_eq!(packed != 0, !policy.create, "{packed} pages packed");
    };
    let snapshot = cost(&node, &mut store, |store| send(&mut r, store, 10));
    // Acht pagina's verspreid over het bestand, in vier vensters.
    let mut costs = Vec::new();
    for i in 0..8 {
        let edits: Vec<usize> = (1..8).map(|k| k * pages / 8 + i).collect();
        let touched = image.change(pages, &edits);
        let transaction = cost(&node, &mut store, |_| {
            write(&r, &node, &image, &touched).unwrap();
        });
        let published = cost(&node, &mut store, |store| {
            send(&mut r, store, 100 + 450 * i as i64);
        });
        costs.push((transaction, published));
    }
    let most = |f: &dyn Fn(&(Cost, Cost)) -> Cost| {
        costs
            .iter()
            .map(f)
            .max_by_key(|c| c.read + c.written)
            .unwrap()
    };
    let (transaction, publish) = (most(&|c| c.0), most(&|c| c.1));
    // In rust vraagt een groep niet eens om een beeld.
    assert!(!r.has_changes());
    let quiet = cost(&node, &mut store, |_| {
        assert!(r.capture(&mut node.dir(), at(5000)).unwrap().is_none());
    });
    let round = |r: &mut Replica, store: &mut Remote, now: i64| {
        let mut done = (0, 0);
        let spent = cost(&node, store, |store| {
            let Some(mut job) = r.maintenance_begin(&mut node.dir(), at(now)).unwrap() else {
                return;
            };
            let ran = job.run(&mut node.dir(), store);
            let ran = r.maintenance_finish(&mut node.dir(), job, ran).unwrap();
            done = (ran.maintenance.merged, ran.maintenance.pruned);
        });
        (spent, done)
    };
    let (merge, done) = round(&mut r, &mut store, 5100);
    assert!(done.0 >= 4 && done.1 >= 4, "{done:?}: merged and pruned");
    let (audit, done) = round(&mut r, &mut store, 9000);
    assert_eq!(done, (0, 0));
    let (idle, _) = round(&mut r, &mut store, 9100);
    // Dezelfde publicatie zonder open verbinding.
    connection.close(open).unwrap();
    drop(connection);
    let touched = image.change(pages, &[7, pages / 2]);
    write(&r, &node, &image, &touched).unwrap();
    let closed = cost(&node, &mut store, |store| send(&mut r, store, 9110));
    drop(r);
    assert!(elsewhere(&store.bucket, &config()) == image.bytes);
    let cold = node.cut();
    let open = cost(&cold, &mut store, |_| {
        reopen(&cold, &support::writer(), config, 9200);
    });
    Costs {
        snapshot,
        transaction,
        publish,
        quiet,
        merge,
        audit,
        idle,
        closed,
        open,
    }
}

/// Eén keer de kaart van een container: 8 bytes per pagina.
fn map(policy: Policy, pages: usize) -> u64 {
    u64::from(policy.create) * 8 * pages as u64
}

#[test]
fn no_repeated_operation_costs_more_on_a_larger_database() {
    for policy in [POLICY, Policy::plain()] {
        let [small, large] = [SMALL, LARGE].map(|pages| {
            let c = measured(policy, pages);
            let what = format!("compressed {}, {pages} pages: {c:?}", policy.create);
            eprintln!("{what}");
            let map = map(policy, pages);
            // Een regel in het manifest per segment van 128 pagina's.
            let manifest = 300 * pages.div_ceil(128) as u64;
            // Een transactie en een publicatie van acht pagina's.
            assert!(
                c.transaction.read <= 1 << 10 && c.transaction.written <= 8 << 10,
                "{what}"
            );
            assert!(
                c.publish.read <= 8 << 10 && c.publish.written <= 8 << 10,
                "{what}"
            );
            assert!(c.publish.up <= 4 << 10 && c.publish.down == 0, "{what}");
            assert!(c.publish.calls <= 2 && c.publish.ops <= 24, "{what}");
            // Niets veranderd: niets geschreven, en geen call.
            assert!(c.quiet.read <= 1 << 10, "{what}");
            assert_eq!(
                (c.quiet.written, c.quiet.ops, c.quiet.calls),
                (0, 0, 0),
                "{what}"
            );
            assert_eq!((c.idle.read, c.idle.ops, c.idle.calls), (0, 0, 0), "{what}");
            // Vier vensters van twee increments: alleen de marker lokaal; de
            // store zijn delen, en één keer het manifest van de snapshot.
            assert!(c.merge.read == 0 && c.merge.written <= 1 << 10, "{what}");
            assert!(c.merge.calls <= 64 && c.merge.up <= 16 << 10, "{what}");
            assert!(c.merge.down <= (20 << 10) + manifest, "{what}");
            // De controle van eens per uur leest dat manifest: dat groeit mee.
            assert!(c.audit.read == 0 && c.audit.written <= 1 << 10, "{what}");
            assert!(c.audit.calls <= 4 && c.audit.up == 0, "{what}");
            assert!(c.audit.down <= (4 << 10) + manifest, "{what}");
            // Openen na een herstart leest de kaart, precies één keer.
            assert!(c.open.read <= map + (4 << 10), "{what}");
            assert!(c.open.written <= 1 << 10 && c.open.calls == 0, "{what}");
            // Een snapshot leest de database één keer, en de spool.
            let up = c.snapshot.up;
            let stored = if policy.create {
                up * 11 / 10
            } else {
                512 * pages as u64
            };
            assert!(c.snapshot.read <= stored + up + (8 << 10), "{what}");
            assert!(c.snapshot.written <= up + (8 << 10), "{what}");
            c
        });
        // Vijftien keer zo groot kost precies evenveel.
        for (small, large) in [
            (small.transaction, large.transaction),
            (small.publish, large.publish),
            (small.quiet, large.quiet),
        ] {
            assert!(large.read <= small.read + 64, "{small:?} {large:?}");
            assert!(large.written <= small.written + 64, "{small:?} {large:?}");
        }
    }
}

/// Een snapshot van een database die niemand open heeft.
fn snapshot_of_a_closed_file(policy: Policy, pages: usize) -> Cost {
    let (node, mut store) = (Node::with(Fs::default(), policy), Remote::default());
    let right = support::writer();
    let mut r = Replica::create(&mut node.dir(), right, config(), at(0)).unwrap();
    let image = Image::new(512, pages);
    write(&r, &node, &image, &(0..pages).collect::<Vec<_>>()).unwrap();
    cost(&node, &mut store, |store| {
        support::publish(&mut r, &mut node.dir(), store, at(10))
            .unwrap()
            .unwrap();
    })
}

/// Een database die niemand open heeft (een jaar dat net losgekoppeld is, een
/// seeder): een capture leest haar kaart één keer, niet bij elke `open`. Dat was
/// vier keer voor een publicatie en twee keer per segment voor een snapshot:
/// 122 MB gelezen voor een bestand van 4 MB.
#[test]
fn a_capture_of_a_file_nobody_has_open_loads_its_map_once() {
    for pages in [SMALL, LARGE] {
        let map = map(POLICY, pages);
        let closed = measured(POLICY, pages).closed;
        assert!(closed.read <= map + (12 << 10), "{pages}: {closed:?}");
        let closed = snapshot_of_a_closed_file(POLICY, pages);
        eprintln!("{pages} pages, closed: {closed:?}");
        // De kaart, het bestand zelf en de spool.
        let most = map + 22 * closed.up / 10 + (8 << 10);
        assert!(closed.read <= most, "{pages}: {closed:?}");
    }
}
