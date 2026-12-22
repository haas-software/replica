//! Willekeurige levens met een vaste lijst zaden: schrijven, publiceren,
//! compactie, een stroomuitval, en verhuizen naar een lege node met een herstel
//! uit de store, met fouten van de schijf en de store ertussen. Na elke stap
//! die zegt dat alles er staat, is het hele beeld hetzelfde: lokaal, na een
//! stroomuitval, en teruggezet op een andere node.
//!
//! Meer zaden met de hand: `REPLICA_SEEDS=20000 cargo test --release -p
//! replica-core --test random`; één zaad: `REPLICA_SEED=17`. Een zaad dat
//! faalt, staat in de uitvoer.
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]
mod support;
use replica_core::{
    maintenance::{Level, Schedule},
    object::Parallel,
    owner::{Config, Replica},
};
use replica_sqlite::compress::Policy;
use support::Fs;
use support::node::{
    self, Fault, Image, Node, Remote, Rng, at, elsewhere, fetch, reopen, settle, write,
};

/// Zoveel zaden draait de gate.
const SEEDS: u64 = 2000;

fn config(compress: bool) -> Config {
    let mut c = node::config();
    c.compress = compress;
    c.schedule = Schedule::new(&[Level {
        window: 900,
        keep: 1800,
    }])
    .unwrap();
    (c.generation, c.retention) = (20_000, 20_000);
    c
}
/// Meldt het zaad van een leven dat faalt.
struct Seed(u64);
impl Drop for Seed {
    fn drop(&mut self) {
        if std::thread::panicking() {
            eprintln!("FAILED: REPLICA_SEED={}", self.0);
        }
    }
}
/// Een fout ergens in de volgende `most` operaties.
fn fault(rng: &mut Rng, most: usize) -> Fault {
    let n = 1 + rng.below(most);
    match rng.below(3) {
        0 => Fault::Before(n),
        1 => Fault::After(n),
        _ => Fault::Burst(n, 2 + rng.below(3)),
    }
}
/// Wat de levens samen raakten.
#[derive(Default, Debug)]
struct Lived {
    writes: usize,
    published: usize,
    cuts: usize,
    moves: usize,
    faults: usize,
    /// Pagina's die een herstel ingepakt en uitgepakt schreef.
    straight: u64,
    repacked: u64,
}

fn live(seed: u64, lived: &mut Lived) {
    let _seed = Seed(seed);
    let mut rng = Rng::new(seed);
    node::entropy(seed ^ 1 << 40);
    let page = [512, 1024, 4096][rng.below(3)];
    let most = 160_000 / page;
    let compress = rng.below(2) == 0;
    let config = || config(compress);
    let node_on = |fs: Fs, rng: &mut Rng| {
        let policy = Policy {
            create: rng.below(3) > 0,
            page_size: [512, 4096, 16384][rng.below(3)],
        };
        let node = Node::with(fs, policy);
        // Zie `faults.rs`: een container kan een vergeetachtige schijf niet aan.
        node.steady();
        node
    };
    let mut node = node_on(Fs::default(), &mut rng);
    let mut store = Remote::default();
    store.bucket.parallel = Some(Parallel {
        requests: 1 + rng.below(4),
        bytes: 200_000,
    });
    let (mut now, mut token) = (0, 1);
    let mut r = Replica::create(&mut node.dir(), support::writer(), config(), at(0)).unwrap();
    let mut image = Image::new(page, 1 + rng.below(most));
    let all: Vec<usize> = (0..image.pages()).collect();
    write(&r, &node, &image, &all).unwrap();
    for _ in 0..12 {
        if rng.below(3) == 0 {
            node.count().arm(fault(&mut rng, 120));
        }
        if rng.below(3) == 0 {
            store.count.arm(fault(&mut rng, 20));
        }
        // De volgende versie: een paar pagina's, soms groter of kleiner.
        let next = |rng: &mut Rng, image: &mut Image| {
            let size = match rng.below(4) {
                0 => 1 + rng.below(most),
                _ => image.pages(),
            };
            let edits: Vec<usize> = (0..rng.below(20)).map(|_| rng.below(size)).collect();
            image.change(size, &edits)
        };
        match rng.below(10) {
            0..=4 => {
                let pages = next(&mut rng, &mut image);
                let landed = (0..9).any(|_| write(&r, &node, &image, &pages).is_ok());
                assert!(landed, "a write never lands");
                lived.writes += 1;
            }
            5..=6 => {
                let step = 1 + rng.below(2000) as i64;
                settle(&mut r, &node, &mut store, &mut now, step, config);
                assert!(elsewhere(&store.bucket, &config()) == image.bytes, "store");
                lived.published += 1;
            }
            // De stroom valt uit, soms midden in een transactie: dan speelt het
            // volgende leven haar terug door de VFS, zoals SQLite met een heet
            // journal doet.
            7..=8 => {
                let mut torn = None;
                if rng.below(2) == 0 {
                    node.count().arm(fault(&mut rng, 40));
                    let mut after = image.clone();
                    let pages = next(&mut rng, &mut after);
                    if write(&r, &node, &after, &pages).is_ok() {
                        image = after;
                    } else {
                        let old = pages.into_iter().chain(after.pages()..image.pages());
                        torn = Some(old.filter(|&p| p < image.pages()).collect::<Vec<_>>());
                    }
                }
                drop(r);
                lived.faults += node.count().hit;
                node = node.cut();
                node.steady();
                let there = node.read("db").unwrap();
                assert!(torn.is_some() || there == image.bytes, "after a power cut");
                token += 1;
                r = reopen(&node, &support::writer_with(token), config, now);
                if let Some(pages) = torn {
                    write(&r, &node, &image, &pages).unwrap();
                }
                lived.cuts += 1;
            }
            // Naar een lege node, met een andere soort bestand.
            _ => {
                settle(&mut r, &node, &mut store, &mut now, 100, config);
                drop(r);
                lived.faults += node.count().hit;
                node = node_on(Fs::default(), &mut rng);
                node.count().arm(fault(&mut rng, 400));
                store.count.arm(fault(&mut rng, 12));
                store.bucket.parallel.as_mut().unwrap().requests = 1 + rng.below(4);
                let (_, got) = fetch(&node, &mut store, &config(), at(now), |_| ()).unwrap();
                lived.straight += got.straight;
                lived.repacked += got.repacked;
                assert!(node.read("db").unwrap() == image.bytes, "restored");
                token += 1;
                r = reopen(&node, &support::writer_with(token), config, now);
                lived.moves += 1;
            }
        }
        if r.is_closed() {
            r = reopen(&node, &support::writer_with(token), config, now);
        }
        assert!(node.read("db").unwrap() == image.bytes, "local");
    }
    settle(&mut r, &node, &mut store, &mut now, 1000, config);
    lived.faults += node.count().hit + store.count.hit;
    assert!(
        elsewhere(&store.bucket, &config()) == image.bytes,
        "at the end"
    );
    assert!(node.cut().read("db").unwrap() == image.bytes, "durable");
}

#[test]
fn random_lives_never_lose_or_mix_a_page() {
    let number = |name| std::env::var(name).ok().map(|n| n.parse::<u64>().unwrap());
    if let Some(seed) = number("REPLICA_SEED") {
        return live(seed, &mut Lived::default());
    }
    let seeds = number("REPLICA_SEEDS").unwrap_or(SEEDS);
    let threads = std::thread::available_parallelism().map_or(4, |n| n.get() as u64);
    std::thread::scope(|scope| {
        for thread in 0..threads {
            scope.spawn(move || {
                let mut lived = Lived::default();
                for seed in (1 + thread..=seeds).step_by(threads as usize) {
                    live(seed, &mut lived);
                }
                if thread == 0 {
                    eprintln!("one of {threads} threads: {lived:?}");
                }
                let whole = seeds < SEEDS || lived.moves > 5 && lived.cuts > 5;
                assert!(seeds < SEEDS || lived.straight > 100 && lived.repacked > 100);
                assert!(whole && (seeds < SEEDS || lived.faults > 5), "{lived:?}");
            });
        }
    });
}
