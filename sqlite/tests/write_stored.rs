//! [`Storage::write_stored`]: een pagina die al gecomprimeerd is, gaat zo de
//! container in. Alleen als de container haar zelf zo had kunnen schrijven; en
//! daarna is het een slot als elk ander: lezen, overschrijven, opruimen, een
//! nieuwe eigenaar, een stroomuitval.
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]
mod support;
use replica_sqlite::compress::{Compressed, Policy};
use replica_sqlite::{FileId, OpenFlags, Result, Storage, lz};
use std::ffi::CStr;
use support::disk::{Disk, Vol, disk};

const PAGE: usize = 4096;
const NAME: &CStr = c"t.db";
const POLICY: Policy = Policy {
    create: true,
    page_size: PAGE as u32,
};
/// Pagina `n` van versie `v`: half ruis, de rest samendrukbaar.
fn page(n: usize, v: u8) -> Vec<u8> {
    let mut x = (n as u64) << 8 | u64::from(v) | 1 << 40;
    let mut out = vec![v; PAGE];
    for b in &mut out[..PAGE / 2] {
        x ^= x << 13;
        x ^= x >> 7;
        x ^= x << 17;
        *b = x as u8;
    }
    out
}
fn packed(page: &[u8]) -> Vec<u8> {
    let mut out = vec![0; page.len() - 1];
    let n = lz::Encoder::new().unwrap().compress(page, &mut out);
    out.truncate(n.expect("compressible"));
    out
}
fn open(d: &Disk) -> (Compressed<Vol>, FileId) {
    let mut c = Compressed::new(Vol::new(d), POLICY);
    let id = c.open(NAME, OpenFlags(6)).unwrap();
    (c, id)
}
fn put(c: &mut Compressed<Vol>, id: FileId, n: usize, v: u8) -> Result {
    let stored = packed(&page(n, v));
    let taken = c.write_stored(id, (n * PAGE) as u64, PAGE as u32, &stored)?;
    assert!(taken, "page {n}");
    Ok(())
}
/// Het bestand zoals een nieuwe eigenaar het leest.
fn seen(d: &Disk) -> Vec<u8> {
    let (mut c, id) = open(d);
    let mut v = vec![0; c.size(id).unwrap() as usize];
    let n = c.read(id, 0, &mut v).unwrap();
    assert_eq!(n, v.len());
    c.close(id).unwrap();
    v
}

#[test]
fn a_stored_page_is_a_slot_like_any_other() {
    let d = disk(81);
    let (mut c, id) = open(&d);
    let mut want: Vec<Vec<u8>> = (0..300).map(|n| page(n, 1)).collect();
    c.write(id, 0, &want[0]).unwrap();
    for n in 1..300 {
        put(&mut c, id, n, 1).unwrap();
    }
    // Ook voorbij het einde: het gat ertussen is nul.
    want.extend([vec![0; PAGE], page(301, 1)]);
    put(&mut c, id, 301, 1).unwrap();
    // Vóór de commit, met deelreads over de grens van twee pagina's.
    let mut part = vec![0; 100];
    c.read(id, (7 * PAGE - 50) as u64, &mut part).unwrap();
    assert_eq!(part, [&want[6][PAGE - 50..], &want[7][..50]].concat());
    c.sync(id, 3).unwrap();
    assert!(seen(&d) == want.concat());
    // Commits die ingepakt, uitgepakt en half door elkaar overschrijven: de
    // schoonmaker verplaatst de slots, en het bestand blijft begrensd.
    for round in 2..60_u8 {
        for n in (1..300).skip(usize::from(round) % 7).step_by(5) {
            match n % 3 {
                0 => {
                    want[n] = page(n, round);
                    c.write(id, (n * PAGE) as u64, &want[n]).unwrap();
                }
                1 => {
                    want[n] = page(n, round);
                    put(&mut c, id, n, round).unwrap();
                }
                _ => {
                    want[n][99..199].fill(round);
                    c.write(id, (n * PAGE + 99) as u64, &[round; 100]).unwrap();
                }
            }
        }
        c.sync(id, 3).unwrap();
        if round % 10 == 0 {
            assert!(seen(&d) == want.concat(), "round {round}");
        }
    }
    let stats = c.stats(id).unwrap().unwrap();
    assert!(stats.physical < stats.live * 2 + (512 << 10), "{stats:?}");
    // Krimp midden in een ingepakte pagina, en weer groei.
    c.truncate(id, (100 * PAGE + 10) as u64).unwrap();
    put(&mut c, id, 101, 9).unwrap();
    c.close(id).unwrap();
    want.truncate(102);
    want[100][10..].fill(0);
    want[101] = page(101, 9);
    assert!(seen(&d) == want.concat());
}

/// [`Storage::read_stored`]: de opgeslagen vorm van elke pagina levert precies
/// de pagina die `read` geeft, ook midden in een transactie.
#[test]
fn a_page_reads_as_it_is_stored() {
    let d = disk(87);
    let (mut c, id) = open(&d);
    let mut noise = page(3, 7);
    let half = page(4, 9)[..PAGE / 2].to_vec();
    noise[PAGE / 2..].copy_from_slice(&half);
    let want = [page(0, 1), page(1, 1), vec![0; PAGE], noise, page(4, 1)];
    c.write(id, 0, &want.concat()).unwrap();
    let read = |c: &mut Compressed<Vol>, n: usize, size: usize| {
        let mut dst = vec![0xAA; size];
        let len = c.read_stored(id, (n * size) as u64, size as u32, &mut dst);
        len.map(|len| len.map(|len| dst[..len].to_vec()))
    };
    let mut raw = 0;
    for synced in [false, true] {
        for (n, want) in want.iter().enumerate() {
            let stored = read(&mut c, n, PAGE).unwrap().unwrap();
            let mut out = vec![0; PAGE];
            match stored.len() {
                0 => {}
                PAGE => {
                    raw += 1;
                    out.copy_from_slice(&stored);
                }
                _ => assert_eq!(lz::decompress(&stored, &mut out), Ok(PAGE)),
            }
            assert!(out == *want, "page {n}, synced {synced}");
        }
        c.sync(id, 3).unwrap();
    }
    assert_eq!(raw, 2, "the page of noise");
    // Voorbij het einde, een andere paginamaat, niet op een pagina.
    assert_eq!(read(&mut c, 5, PAGE), Ok(None));
    assert_eq!(read(&mut c, 1, PAGE / 2), Ok(None));
    let mut dst = vec![0; PAGE];
    assert_eq!(c.read_stored(id, 512, PAGE as u32, &mut dst), Ok(None));
    c.close(id).unwrap();
    // Een slot dat geen blok meer is: dezelfde fout als van `read`.
    let bytes = d.borrow().bytes("t.db").unwrap();
    let at = bytes
        .windows(64)
        .position(|w| w == &packed(&want[1])[..64])
        .unwrap();
    let mut bad = bytes;
    bad[at] = 0;
    d.borrow_mut().put("t.db", bad);
    let (mut c, id) = open(&d);
    let error = c.read(id, PAGE as u64, &mut dst).unwrap_err();
    let stored = c.read_stored(id, PAGE as u64, PAGE as u32, &mut dst);
    assert_eq!(stored, Err(error));
    c.close(id).unwrap();
    // Een gewoon bestand heeft geen andere vorm.
    let mut plain = Compressed::new(Vol::new(&d), Policy::plain());
    let id = plain.open(c"plain.db", OpenFlags(6)).unwrap();
    plain.write(id, 0, &page(0, 1)).unwrap();
    let stored = plain.read_stored(id, 0, PAGE as u32, &mut dst);
    assert_eq!(stored, Ok(None));
    plain.close(id).unwrap();
}

#[test]
fn what_the_container_would_not_write_itself_is_refused_and_changes_nothing() {
    let d = disk(83);
    let stored = packed(&page(1, 1));
    let (at, size) = (PAGE as u64, PAGE as u32);
    // Een leeg bestand: het heeft nog geen paginamaat.
    let (mut c, id) = open(&d);
    assert!(!c.write_stored(id, 0, size, &stored).unwrap());
    assert_eq!(c.size(id).unwrap(), 0);
    c.write(id, 0, &page(0, 1)).unwrap();
    c.write(id, at, &page(1, 0)).unwrap();
    c.sync(id, 3).unwrap();
    let before = (d.borrow().bytes("t.db").unwrap(), d.borrow().ops);
    let raw = page(1, 1);
    let other = packed(&page(1, 1)[2048..]);
    // Een geldig blok van precies een pagina lang is geen kortere vorm.
    let mut long = vec![0x1F, b'a', 1, 0, 2, 0xF0];
    long.extend([255; 15]);
    long.push(234);
    long.resize(PAGE, b'b');
    assert_eq!(lz::decoded_len(&long, PAGE), Ok(PAGE));
    let refused: [(&str, u64, u32, &[u8]); 8] = [
        ("as long as the page", at, size, &long),
        ("another page size", 2048, 2048, &other),
        ("a larger page size", 8192, 8192, &stored),
        ("not on a page", at + 512, size, &stored),
        ("no block", at, size, &[]),
        ("raw", at, size, &raw),
        ("a block of half a page", at, size, &other),
        ("cut short", at, size, &stored[..stored.len() - 1]),
    ];
    for (what, at, size, stored) in refused {
        assert!(!c.write_stored(id, at, size, stored).unwrap(), "{what}");
    }
    // Elke byte van het blok kapot: geweigerd, of een slot dat gewoon leest.
    let (mut taken, mut no) = (0, 0);
    for i in 0..stored.len() {
        let mut bad = stored.clone();
        bad[i] ^= 0x50;
        let mut out = vec![0; PAGE];
        let reads = lz::decompress(&bad, &mut out) == Ok(PAGE);
        if reads {
            taken += 1;
            continue;
        }
        no += 1;
        assert!(!c.write_stored(id, at, size, &bad).unwrap(), "byte {i}");
    }
    assert!(no > 3 && taken > 1000, "{no} {taken}");
    let after = (d.borrow().bytes("t.db").unwrap(), d.borrow().ops);
    assert!(before == after, "nothing written");
    c.sync(id, 3).unwrap();
    c.close(id).unwrap();
    assert!(seen(&d) == [page(0, 1), page(1, 0)].concat());
    // Een gewoon bestand, en een bestand naast de database.
    let mut plain = Compressed::new(Vol::new(&d), Policy::plain());
    for name in [c"plain.db", c"t.db-journal"] {
        let id = plain.open(name, OpenFlags(6)).unwrap();
        plain.write(id, 0, &page(0, 1)).unwrap();
        assert!(!plain.write_stored(id, at, size, &stored).unwrap());
        assert_eq!(plain.size(id).unwrap(), at);
        plain.close(id).unwrap();
    }
}

/// Een stroomuitval na elke write en sync van een commit met ingepakte
/// pagina's: de vorige commit of deze, nooit een mengsel.
#[test]
fn a_power_cut_in_a_commit_of_stored_pages_leaves_the_old_or_the_new() {
    let mut cuts = 0;
    for cut in 1.. {
        let d = disk(85);
        let (mut c, id) = open(&d);
        let old: Vec<u8> = (0..40).flat_map(|n| page(n, 1)).collect();
        c.write(id, 0, &old).unwrap();
        c.sync(id, 3).unwrap();
        let at = d.borrow().ops + cut;
        d.borrow_mut().cut = Some(at);
        let wrote = (5..50)
            .try_for_each(|n| put(&mut c, id, n, 2))
            .and_then(|()| c.sync(id, 3));
        drop(c);
        let new: Vec<u8> = (0..50)
            .flat_map(|n| page(n, if n < 5 { 1 } else { 2 }))
            .collect();
        for seed in 0..4 {
            let crashed = std::rc::Rc::new(std::cell::RefCell::new(d.borrow().crash(seed)));
            let there = seen(&crashed);
            assert!(there == old || there == new, "cut {cut}, seed {seed}");
            assert!(wrote.is_err() || there == new, "cut {cut}, seed {seed}");
        }
        if wrote.is_ok() {
            break;
        }
        cuts += 1;
    }
    assert!(cuts >= 46, "{cuts}");
}
