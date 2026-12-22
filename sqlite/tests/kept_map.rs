//! Een vastgehouden kaart ([`Storage::keep`]): een bestand in korte beurten
//! schrijven leest het niet bij elke `open` terug, en een kaart die niet meer
//! bij het bestand hoort, wordt nooit gebruikt.
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]
mod support;
use replica_sqlite::compress::{Compressed, Heap, Kept, Maps, Policy};
use replica_sqlite::{OpenFlags, Result, Storage};
use std::ffi::CStr;
use support::disk::{Disk, Vol, disk};

const PAGE: usize = 512;
const NAME: &CStr = c"main.db.replica-restore-data";
const FILE: &str = "main.db.replica-restore-data";
const POLICY: Policy = Policy {
    create: true,
    page_size: PAGE as u32,
};

/// `n` samendrukbare pagina's, elk met nummer en merk.
fn pages(n: usize, mark: u8) -> Vec<u8> {
    let mut v = vec![mark; n * PAGE];
    for (i, p) in v.chunks_mut(PAGE).enumerate() {
        p[..8].copy_from_slice(&(i as u64).to_le_bytes());
    }
    v
}
/// Eén beurt van een nieuwe eigenaar: open, houd vast, schrijf, sluit.
fn turn(d: &Disk, maps: &Maps, at: usize, data: &[u8]) -> Result<Option<Kept>> {
    let mut c = Compressed::shared(Vol::new(d), POLICY, maps);
    let id = c.open(NAME, OpenFlags(6))?;
    let kept = c.keep(id);
    let wrote = c.write(id, (at * PAGE) as u64, data);
    c.close(id)?;
    wrote.map(|()| kept)
}
/// Een eigenaar opent het bestand alleen om zijn kaart vast te houden.
fn hold(d: &Disk, maps: &Maps) -> Kept {
    let mut c = Compressed::shared(Vol::new(d), POLICY, maps);
    let id = c.open(NAME, OpenFlags(2)).unwrap();
    let kept = c.keep(id).unwrap();
    c.close(id).unwrap();
    assert_eq!(maps.heap().files, 1);
    kept
}
/// Het bestand zoals een eigenaar op `maps` het ziet.
fn seen(d: &Disk, maps: &Maps) -> Result<Vec<u8>> {
    let mut c = Compressed::shared(Vol::new(d), POLICY, maps);
    let id = c.open(NAME, OpenFlags(2))?;
    let out = c.size(id).and_then(|n| {
        let mut v = vec![0; n as usize];
        c.read(id, 0, &mut v)?;
        Ok(v)
    });
    c.close(id)?;
    out
}
/// Een eigenaar met de vastgehouden kaart ziet precies wat er staat: hetzelfde
/// als een eigenaar die het bestand voor het eerst leest, ook als dat een fout is.
fn agrees(d: &Disk, maps: &Maps, what: &str) {
    let truth = seen(d, &Maps::new());
    let got = seen(d, maps);
    assert_eq!(got.is_ok(), truth.is_ok(), "{what}");
    if let (Ok(got), Ok(truth)) = (got, truth) {
        assert!(got == truth, "{what}: a stale map");
    }
}

#[test]
fn a_kept_map_stays_between_owners_and_goes_with_its_keeper() {
    let d = disk(61);
    let maps = Maps::new();
    let mut data = pages(3000, 1);
    let kept = turn(&d, &maps, 0, &data).unwrap();
    let h = maps.heap();
    assert_eq!(h.files, 1, "one map, nobody has it open");
    assert!((3000 * 8..3100 * 8).contains(&h.map), "{h:?}");
    // De volgende beurt vervangt de vorige `Kept`; die valt zonder gevolg.
    let next = turn(&d, &maps, 3000, &pages(10, 2)).unwrap();
    drop(kept);
    data.extend(pages(10, 2));
    let h = maps.heap();
    assert_eq!(h.files, 1);
    assert!((3010 * 8..3400 * 8).contains(&h.map), "{h:?}");
    assert!(seen(&d, &maps).unwrap() == data);
    agrees(&d, &maps, "untouched");
    drop(next);
    assert_eq!(maps.heap(), Heap::default(), "the keeper went");
    // Valt de `Kept` terwijl het bestand open is, dan gaat de kaart bij het sluiten.
    let mut c = Compressed::shared(Vol::new(&d), POLICY, &maps);
    let id = c.open(NAME, OpenFlags(2)).unwrap();
    drop(c.keep(id));
    assert_eq!(maps.heap().files, 1);
    c.close(id).unwrap();
    assert_eq!(maps.heap(), Heap::default());
    // Zonder `keep`, en met een gewoon bestand, blijft er niets.
    assert!(seen(&d, &maps).unwrap() == data);
    let id = c.open(c"main.db-journal", OpenFlags(6)).unwrap();
    assert!(c.keep(id).is_none());
    c.close(id).unwrap();
    assert_eq!(maps.heap(), Heap::default());
    // De laatste eigenaar van de `Maps` weg: een `Kept` houdt niets in leven.
    let kept = turn(&d, &maps, 0, &pages(1, 3)).unwrap();
    drop((c, maps));
    drop(kept);
}

#[test]
fn a_rename_or_a_remove_gives_a_kept_map_back() {
    let d = disk(63);
    let maps = Maps::new();
    let mut c = Compressed::shared(Vol::new(&d), POLICY, &maps);
    let kept = turn(&d, &maps, 0, &pages(900, 1)).unwrap();
    c.rename(NAME, c"main.db").unwrap();
    assert_eq!(maps.heap(), Heap::default(), "renamed away");
    // Een nieuw bestand onder de oude naam; de oude `Kept` raakt het niet.
    let again = turn(&d, &maps, 0, &pages(40, 2)).unwrap();
    drop(kept);
    assert_eq!(maps.heap().files, 1);
    agrees(&d, &maps, "a new file under the name");
    // Een ander bestand over het vastgehouden heen.
    c.rename(c"main.db", NAME).unwrap();
    assert_eq!(maps.heap(), Heap::default(), "renamed over");
    assert!(seen(&d, &maps).unwrap() == pages(900, 1));
    drop(again);
    let kept = turn(&d, &maps, 0, &pages(1, 3)).unwrap();
    c.remove(NAME, true).unwrap();
    assert_eq!(maps.heap(), Heap::default(), "removed");
    assert!(seen(&d, &maps).is_err());
    drop(turn(&d, &maps, 0, &pages(5, 4)).unwrap());
    assert!(seen(&d, &maps).unwrap() == pages(5, 4));
    drop(kept);
    assert_eq!(maps.heap(), Heap::default());
}

/// Het bestand verandert buiten de `Maps` om, op elke manier: de kaart wordt
/// dan niet gebruikt, en wat er daarna geschreven wordt, klopt.
#[test]
fn a_kept_map_that_no_longer_matches_the_file_is_never_used() {
    type Change = fn(&Disk);
    /// Een schrijver met eigen kaarten.
    fn other(d: &Disk, at: usize, data: &[u8]) {
        turn(d, &Maps::new(), at, data).unwrap();
    }
    let set = |d: &Disk, bytes: Vec<u8>| d.borrow_mut().put(FILE, bytes);
    let changes: [(&str, Change); 6] = [
        ("another writer, in the log", |d| other(d, 7, &pages(3, 9))),
        ("another writer, a checkpoint", |d| {
            // Meer ingangen dan het log houdt: een nieuw snapshot.
            for i in 0..5 {
                other(d, 0, &pages(2000, 20 + i));
            }
        }),
        ("another file", |d| {
            let e = disk(99);
            other(&e, 0, &pages(500, 8));
            let bytes = e.borrow().bytes(FILE).unwrap();
            d.borrow_mut().put(FILE, bytes);
        }),
        ("an empty file", |d| d.borrow_mut().put(FILE, Vec::new())),
        ("a plain file", |d| {
            d.borrow_mut().put(FILE, vec![5; 6 * PAGE]);
        }),
        ("removed", |d| {
            Vol::new(d).remove(NAME, true).unwrap();
        }),
    ];
    for (what, change) in changes {
        let d = disk(65);
        let maps = Maps::new();
        let _first = turn(&d, &maps, 0, &pages(2000, 1)).unwrap();
        let _kept = turn(&d, &maps, 100, &pages(50, 2)).unwrap();
        assert_eq!(maps.heap().files, 1);
        change(&d);
        agrees(&d, &maps, what);
        // En schrijven na de verandering, zonder eerst te lezen.
        let _kept = turn(&d, &maps, 0, &pages(20, 3)).unwrap();
        change(&d);
        if turn(&d, &maps, 30, &pages(2, 4)).is_ok() {
            agrees(&d, &maps, what);
        }
    }
    // Afgekapt op elke sector: de staart weg, ook als superblok en log er
    // staan. Zonder slots telt de laatste commit niet; de kaart kent hem wel.
    let d = disk(67);
    let maps = Maps::new();
    let _first = turn(&d, &maps, 0, &pages(300, 1)).unwrap();
    drop(turn(&d, &maps, 300, &pages(300, 2)).unwrap());
    let whole = d.borrow().bytes(FILE).unwrap();
    for len in (0..whole.len()).step_by(512) {
        let _kept = hold(&d, &maps);
        set(&d, whole[..len].to_vec());
        agrees(&d, &maps, &format!("cut at {len}"));
        set(&d, whole.clone());
    }
    assert_eq!(maps.heap(), Heap::default());
}

/// Een oudere kopie van hetzelfde bestand, even lang: hetzelfde superblok en
/// geen record voorbij het laatste; alleen dat laatste record zelf zegt het.
#[test]
fn an_older_copy_of_the_same_file_is_told_apart() {
    let d = disk(69);
    let maps = Maps::new();
    let _first = turn(&d, &maps, 0, &pages(300, 1)).unwrap();
    let _second = turn(&d, &maps, 0, &pages(10, 2)).unwrap();
    let old = d.borrow().bytes(FILE).unwrap();
    let _third = turn(&d, &maps, 0, &pages(10, 3)).unwrap();
    let new = d.borrow().bytes(FILE).unwrap();
    let mut padded = old;
    padded.resize(new.len(), 0);
    d.borrow_mut().put(FILE, padded);
    agrees(&d, &maps, "an older copy");
    assert!(seen(&d, &maps).unwrap()[..10 * PAGE] == pages(10, 2));
}

/// Een beurt die mislukt, bij elke soort operatie (een write van een pagina,
/// en alles van de commit: snapshot, superblok, elke `sync`): de volgende ziet
/// wat er staat, en gaat daarop verder.
#[test]
fn after_a_failed_turn_the_file_counts() {
    // Genoeg ingangen voor een checkpoint: ook het superblok kan falen.
    let (start, big) = (pages(2000, 1), pages(2500, 3));
    let ready = || {
        let d = disk(71);
        let maps = Maps::new();
        let _first = turn(&d, &maps, 0, &start).unwrap();
        let kept = turn(&d, &maps, 0, &pages(20, 2)).unwrap();
        (d, maps, kept)
    };
    let (d, maps, _kept) = ready();
    let before = d.borrow().ops;
    turn(&d, &maps, 0, &big).unwrap();
    let ops = d.borrow().ops - before;
    assert!(ops > 2500);
    let tail = ops - 12..=ops;
    for step in (1..ops - 12).step_by(500).chain(tail) {
        let (d, maps, kept) = ready();
        let cut = d.borrow().ops + step;
        d.borrow_mut().cut = Some(cut);
        assert!(turn(&d, &maps, 0, &big).is_err(), "step {step}");
        assert_eq!(maps.heap(), Heap::default(), "step {step}: given back");
        drop(kept);
        {
            let mut d = d.borrow_mut();
            d.cut = None;
            d.dead = false;
        }
        agrees(&d, &maps, &format!("step {step}"));
        let _kept = turn(&d, &maps, 40, &pages(3, 4)).unwrap();
        agrees(&d, &maps, &format!("step {step}, written on"));
    }
}
