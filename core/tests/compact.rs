//! Shrink/grow-uitvoer gelijk aan de vaste fixture; iedere onderbroken prune blijft herstelbaar.
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]
mod support;
use replica_core::{
    compact::{self, Window},
    local::Name,
    maintenance::{Budget, Known, ROUND_CALLS, Schedule, Task},
    manifest::{Manifest, Part},
    object, replication, restore, segment,
    time::Time,
};
use support::{Bucket, Fs, Open};
const NS: &str = "replica/test";
const GENERATION: &str = "20260930T123456Z-abcdef";
fn at(n: i64) -> Time {
    Time::unix(1_790_765_296 + n, 0).unwrap()
}
fn part(store: &mut Bucket, prefix: &str, seq: u64, size: u64, pages: &[(u32, &[u8])]) -> Manifest {
    let bytes = segment::encode(512, size, pages).unwrap();
    let key = format!("{prefix}data/raw{seq}");
    let p = Part {
        key: key.clone(),
        size: bytes.len() as u64,
        hash: leancrypto::sha256::Sha256::digest(&bytes),
    };
    store.data.insert(key, bytes);
    Manifest {
        min_size: size,
        first: seq,
        sequence: seq,
        at: at(seq as i64 - 1),
        level: 0,
        start: Time::ZERO,
        end: Time::ZERO,
        parts: vec![p],
        lease: 0,
    }
}
fn fixture() -> (Fs, Bucket, Manifest, Manifest, String, String) {
    let fs = Fs::default();
    let mut store = Bucket::default();
    let prefix = replication::generation_prefix(NS, GENERATION).unwrap();
    let snapshot = part(
        &mut store,
        &prefix,
        1,
        1536,
        &[(1, &[1; 512]), (2, &[2; 512]), (3, &[3; 512])],
    );
    let m2 = part(&mut store, &prefix, 2, 512, &[(1, &[9; 512])]);
    let m3 = part(&mut store, &prefix, 3, 1536, &[(3, &[7; 512])]);
    let key2 = replication::raw_key(&prefix, 2, m2.at).unwrap();
    let key3 = replication::raw_key(&prefix, 3, m3.at).unwrap();
    store.data.insert(
        format!("{prefix}snapshot"),
        snapshot.encode(&prefix).unwrap(),
    );
    store.data.insert(key2.clone(), m2.encode(&prefix).unwrap());
    store.data.insert(key3.clone(), m3.encode(&prefix).unwrap());
    (fs, store, m2, m3, key2, key3)
}
fn window() -> Window {
    Window {
        level: 1,
        start: at(0),
        end: at(10),
        page_limit: 100,
        segment_bytes: 65536,
    }
}
#[test]
fn merged_segment_matches_fixture_and_retains_truncation_history() {
    let (mut fs, mut store, m2, m3, _, _) = fixture();
    let merged = compact::merge_sealed(
        &mut fs,
        &mut store,
        NS,
        GENERATION,
        at(10),
        window(),
        &[&m2, &m3],
        0,
        &mut |_| Ok(()),
    )
    .unwrap();
    assert_eq!(merged.min_size, 512);
    assert_eq!(merged.sequence, 3);
    assert_eq!(merged.parts.len(), 1);
    assert_eq!(
        store.data[&merged.parts[0].key],
        include_bytes!("fixtures/compact.bin")
    );
    // A window beyond the owner's durable frontier cannot be published.
    assert!(matches!(
        compact::merge_sealed(
            &mut fs,
            &mut store,
            NS,
            GENERATION,
            at(9),
            window(),
            &[&m2, &m3],
            0,
            &mut |_| Ok(())
        ),
        Err(replica_core::Error::State)
    ));
}
#[test]
fn a_compressed_input_makes_a_compressed_merge_with_the_same_pages() {
    let (mut fs, mut store, m2, m3, _, _) = fixture();
    // m3's segment opnieuw als SPINSEG2: zelfde pagina's, andere bytes.
    let key = m3.parts[0].key.clone();
    let packed = segment::encode_with(512, 1536, &[(3, &[7; 512])], true).unwrap();
    assert_eq!(&packed[..8], b"SPINSEG2");
    let mut m3 = m3;
    m3.parts[0].size = packed.len() as u64;
    m3.parts[0].hash = leancrypto::sha256::Sha256::digest(&packed);
    store.data.insert(key, packed);
    let merged = compact::merge_sealed(
        &mut fs,
        &mut store,
        NS,
        GENERATION,
        at(10),
        window(),
        &[&m2, &m3],
        0,
        &mut |_| Ok(()),
    )
    .unwrap();
    let out = &store.data[&merged.parts[0].key];
    assert_eq!(&out[..8], b"SPINSEG2");
    let seg = segment::Segment::decode(out).unwrap();
    let fixture = segment::Segment::decode(include_bytes!("fixtures/compact.bin")).unwrap();
    assert_eq!(seg.database_size(), fixture.database_size());
    let (mut a, mut b) = (vec![0u8; 512], vec![0u8; 512]);
    let pages: Vec<_> = seg.pages().collect();
    let want: Vec<_> = fixture.pages().collect();
    assert_eq!(pages.len(), want.len());
    for ((n, p), (wn, wp)) in pages.iter().zip(&want) {
        assert_eq!(n, wn);
        p.read(&mut a).unwrap();
        wp.read(&mut b).unwrap();
        assert_eq!(a, b);
    }
}
#[test]
fn parallel_downloads_merge_to_the_same_segment() {
    let (mut fs, mut store, m2, m3, _, _) = fixture();
    store.parallel = Some(replica_core::object::Parallel {
        requests: 8,
        bytes: u64::MAX,
    });
    let merged = compact::merge_sealed(
        &mut fs,
        &mut store,
        NS,
        GENERATION,
        at(10),
        window(),
        &[&m2, &m3],
        0,
        &mut |_| Ok(()),
    )
    .unwrap();
    assert_eq!(
        store.data[&merged.parts[0].key],
        include_bytes!("fixtures/compact.bin")
    );
    // Kleine bronnen blijven na de eerste lus staan: één ronde, met alle
    // delen tegelijk, en geen tweede GET per deel.
    let parts = m2.parts.len() + m3.parts.len();
    assert_eq!(store.rounds.len(), 1);
    assert!(store.rounds.iter().all(|r| r.len() == parts));
}
/// Bronnen die samen groter zijn dan één uitvoersegment, leest de tweede lus
/// opnieuw uit de store (één segment tegelijk in het geheugen); de uitkomst
/// is dezelfde database.
#[test]
fn large_inputs_are_read_twice_and_merge_to_the_same_pages() {
    let fs = &mut Fs::default();
    let mut store = Bucket::default();
    let prefix = replication::generation_prefix(NS, GENERATION).unwrap();
    let page = |n: u32, seq: u64| vec![(n as u8) ^ (seq as u8); 512];
    let mut inputs = Vec::new();
    for seq in 2..=3_u64 {
        let pages: Vec<(u32, Vec<u8>)> = (1..=100).map(|n| (n, page(n, seq))).collect();
        let refs: Vec<(u32, &[u8])> = pages.iter().map(|(n, p)| (*n, p.as_slice())).collect();
        inputs.push(part(&mut store, &prefix, seq, 100 * 512, &refs));
    }
    assert!(inputs.iter().map(|m| m.parts[0].size).sum::<u64>() > 65536);
    store.parallel = Some(replica_core::object::Parallel {
        requests: 8,
        bytes: u64::MAX,
    });
    let merged = compact::merge_sealed(
        fs,
        &mut store,
        NS,
        GENERATION,
        at(10),
        window(),
        &[&inputs[0], &inputs[1]],
        0,
        &mut |_| Ok(()),
    )
    .unwrap();
    assert_eq!(store.rounds.len(), 2);
    let out = segment::Segment::decode(&store.data[&merged.parts[0].key]).unwrap();
    let mut got = vec![0u8; 512];
    assert_eq!(out.pages().count(), 100);
    for (n, data) in out.pages() {
        data.read(&mut got).unwrap();
        assert_eq!(got, page(n, 3), "page {n}");
    }
}
#[test]
fn gap_or_unpublished_replacement_never_removes_raw_history() {
    let (mut fs, mut store, m2, mut m3, key2, key3) = fixture();
    m3.first = 4;
    m3.sequence = 4;
    assert!(
        compact::merge_sealed(
            &mut fs,
            &mut store,
            NS,
            GENERATION,
            at(10),
            window(),
            &[&m2, &m3],
            0,
            &mut |_| Ok(())
        )
        .is_err()
    );
    assert!(store.data.contains_key(&key2) && store.data.contains_key(&key3));
    m3.first = 3;
    m3.sequence = 3;
    store.fail_put_match = Some("/complete".into());
    store.fail_before_put = true;
    assert!(
        compact::merge_sealed(
            &mut fs,
            &mut store,
            NS,
            GENERATION,
            at(10),
            window(),
            &[&m2, &m3],
            0,
            &mut |_| Ok(())
        )
        .is_err()
    );
    assert!(store.data.contains_key(&key2) && store.data.contains_key(&key3));
}

/// De lease in de store, elke keer dat een ronde hem bevestigt: zoveel
/// DELETEs waren er toen.
#[derive(Default)]
struct DeleteSeries(Vec<usize>);
impl replica_core::maintenance::Fence<Fs, Bucket> for DeleteSeries {
    fn token(&self) -> u64 {
        0
    }
    fn write(&mut self, _: &mut Fs) -> replica_core::Result {
        Ok(())
    }
    fn deletes(&mut self, _: &mut Fs, store: &mut Bucket) -> replica_core::Result {
        self.0.push(store.deleted.len());
        Ok(())
    }
}
/// Het minuutvenster van het schema waar de commits van [`fixture`] in vallen.
fn minute() -> Window {
    Window {
        level: 1,
        start: at(-16),
        end: at(44),
        page_limit: 100,
        segment_bytes: 65536,
    }
}
fn task(schedule: &Schedule) -> Task<'_> {
    Task {
        namespace: NS,
        sequence: 3,
        sealed_at: at(600),
        schedule,
        now: at(600),
        budget: Budget {
            pages: 100,
            segment_bytes: 65536,
        },
        retention: 28 * 86400,
    }
}
fn restored(store: &mut Bucket) -> Vec<u8> {
    let prefix = replication::generation_prefix(NS, GENERATION).unwrap();
    let layout = object::layout(store, &prefix).unwrap();
    let mut target = Fs::default();
    restore::stage(
        &mut target,
        store,
        &layout,
        None,
        Name::new("copy").unwrap(),
        100,
    )
    .unwrap()
    .verify(&mut target, |_, _| Ok(()))
    .unwrap()
    .publish(&mut target, GENERATION)
    .unwrap();
    target.cold().data("copy").unwrap().to_vec()
}
/// Een manifest met duizenden delen verdwijnt over meer rondes: elke ronde
/// binnen het budget, de lease in de store één keer per ronde vóór haar
/// eerste DELETE, en na elke ronde een herstel dat klopt.
#[test]
fn pruning_accepts_large_old_and_replacement_manifests() {
    let schedule = Schedule::parse("1m:1m").unwrap();
    for (large_old, large_replacement) in [(true, false), (false, true), (true, true)] {
        let (mut fs, mut store, mut old, m3, key, _) = fixture();
        store
            .data
            .insert(format!("{NS}/current"), GENERATION.as_bytes().to_vec());
        let mut replacement = compact::merge_sealed(
            &mut fs,
            &mut store,
            NS,
            GENERATION,
            at(600),
            minute(),
            &[&old, &m3],
            0,
            &mut |_| Ok(()),
        )
        .unwrap();
        let prefix = replication::generation_prefix(NS, GENERATION).unwrap();
        for (large, manifest) in [(large_old, &mut old), (large_replacement, &mut replacement)] {
            if large {
                let original = manifest.parts.pop().unwrap();
                let bytes = store.data[&original.key].clone();
                for index in 0..4113 {
                    let key = format!("{}/{}/{index}", original.key, "p".repeat(200));
                    store.data.insert(key.clone(), bytes.clone());
                    manifest.parts.push(Part {
                        key,
                        size: original.size,
                        hash: original.hash,
                    });
                }
                assert!(manifest.encode(&prefix).unwrap().len() > hop_types::json::MAX_INPUT);
            }
        }
        let replacement_key = compact::window_key(
            &prefix,
            replacement.level,
            replacement.start,
            replacement.end,
        )
        .unwrap();
        store.data.insert(key.clone(), old.encode(&prefix).unwrap());
        store.data.insert(
            replacement_key.clone(),
            replacement.encode(&prefix).unwrap(),
        );
        let mut series = DeleteSeries::default();
        let mut known = Known::new(GENERATION).unwrap();
        let mut rounds = 0;
        while known.wants(&schedule, at(600)).unwrap() {
            let (calls, checks) = (store.calls, series.0.len());
            known
                .round(&mut fs, &mut store, &task(&schedule), &mut series)
                .unwrap();
            assert!(store.calls - calls <= ROUND_CALLS, "round {rounds}");
            assert!(series.0.len() - checks <= 1, "one lease check a round");
            assert_eq!(
                restored(&mut store),
                [&[9; 512][..], &[0; 512][..], &[7; 512][..]].concat()
            );
            rounds += 1;
            assert!(rounds < 100);
        }
        // Beide raw-commits en hun delen zijn weg, het venster staat er.
        assert_eq!(store.deleted.len(), old.parts.len() + 1 + 2);
        assert_eq!(rounds > 1, large_old);
        assert!(
            series.0.windows(2).all(|w| w[1] - w[0] < ROUND_CALLS),
            "{:?}",
            series.0
        );
        assert!(!store.data.contains_key(&key));
        assert!(store.data.contains_key(&replacement_key));
    }
}
/// Een venster dat niet teruggelezen kan worden zoals de eigenaar het kent,
/// dekt niets: er verdwijnt geen raw-commit.
#[test]
fn a_replacement_that_reads_back_differently_removes_nothing() {
    let schedule = Schedule::parse("1m:1m").unwrap();
    let (mut fs, mut store, _, _, key2, key3) = fixture();
    store
        .data
        .insert(format!("{NS}/current"), GENERATION.as_bytes().to_vec());
    // Het venster landt, en verdwijnt daarna uit de store.
    let mut known = Known::new(GENERATION).unwrap();
    let mut early = task(&schedule);
    (early.now, early.sealed_at) = (at(50), at(50));
    let (report, _) = known
        .round(&mut fs, &mut store, &early, &mut Open(0))
        .unwrap();
    assert_eq!((report.merged, report.pruned), (1, 0));
    let prefix = replication::generation_prefix(NS, GENERATION).unwrap();
    let window = compact::window_key(&prefix, 1, at(-16), at(44)).unwrap();
    let bytes = store.data.remove(&window).unwrap();
    assert_eq!(
        known.round(&mut fs, &mut store, &task(&schedule), &mut Open(0)),
        Err(replica_core::Error::Corrupt)
    );
    assert!(store.deleted.is_empty());
    assert!(store.data.contains_key(&key2) && store.data.contains_key(&key3));
    // Staat het er weer, dan gaat dezelfde eigenaar verder.
    store.data.insert(window, bytes);
    let (report, _) = known
        .round(&mut fs, &mut store, &task(&schedule), &mut Open(0))
        .unwrap();
    assert_eq!(report.pruned, 2);
}
#[test]
fn failed_delete_always_restores_through_confirmed_window() {
    let schedule = Schedule::parse("1m:1m").unwrap();
    for fail in 1..=4 {
        let (mut fs, mut store, _, _, key2, key3) = fixture();
        store
            .data
            .insert(format!("{NS}/current"), GENERATION.as_bytes().to_vec());
        store.fail_delete = Some(fail);
        let mut known = Known::new(GENERATION).unwrap();
        let want = [vec![9; 512], vec![0; 512], vec![7; 512]].concat();
        assert!(
            known
                .round(&mut fs, &mut store, &task(&schedule), &mut Open(0))
                .is_err()
        );
        assert_eq!(restored(&mut store), want);
        known
            .round(&mut fs, &mut store, &task(&schedule), &mut Open(0))
            .unwrap();
        assert_eq!(restored(&mut store), want);
        assert!(!store.data.contains_key(&key2) && !store.data.contains_key(&key3));
        assert!(!known.wants(&schedule, at(600)).unwrap());
    }
}
