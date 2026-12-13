//! Retentie behoudt een herstelpad, ook bij afgebroken opruimrondes.
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]
mod support;
use replica_core::{
    Error,
    local::Name,
    maintenance::{self, Budget, Known, Level, ROUND_CALLS, Report, Schedule, Task},
    manifest::{Manifest, Part},
    marker::{self, Marker},
    object, replication, restore, segment,
    time::Time,
};
use support::{Bucket, Fs, Open};
const NS: &str = "replica/test";
const GEN: &str = "20260930T120000Z-abcdef";
fn at(n: i64) -> Time {
    Time::unix(
        Time::parse("2026-09-30T12:00:00Z").unwrap().seconds() + n,
        0,
    )
    .unwrap()
}
fn manifest(store: &mut Bucket, seq: u64, t: Time, size: u64, pages: &[(u32, &[u8])]) -> Manifest {
    let prefix = replication::generation_prefix(NS, GEN).unwrap();
    let bytes = segment::encode(512, size, pages).unwrap();
    let key = format!("{prefix}data/raw{seq}");
    let part = Part {
        key: key.clone(),
        size: bytes.len() as u64,
        hash: leancrypto::sha256::Sha256::digest(&bytes),
    };
    store.data.insert(key, bytes);
    let m = Manifest {
        min_size: size,
        first: seq,
        sequence: seq,
        at: t,
        level: 0,
        start: Time::ZERO,
        end: Time::ZERO,
        parts: vec![part],
        lease: 0,
    };
    let key = if seq == 1 {
        format!("{prefix}snapshot")
    } else {
        replication::raw_key(&prefix, seq, t).unwrap()
    };
    store.data.insert(key, m.encode(&prefix).unwrap());
    m
}
fn schedule() -> Schedule {
    Schedule::new(&[
        Level {
            window: 60,
            keep: 60,
        },
        Level {
            window: 120,
            keep: 120,
        },
    ])
    .unwrap()
}
#[test]
fn schedule_validation_age_and_closed_boundaries() {
    assert_eq!(
        Schedule::parse("").unwrap().levels(),
        Schedule::defaults().unwrap().levels()
    );
    assert_eq!(
        Schedule::parse(" 1m:1m, 2m:2m ").unwrap().levels(),
        schedule().levels()
    );
    for bad in [
        "1s:1h",
        "1m:10s",
        "1m:1h,90s:1h",
        "2m:2h,1m:1h",
        "1m:1h,1m:1h",
        "60.5s:1h",
        "-1m:1h",
    ] {
        assert!(Schedule::parse(bad).is_err(), "{bad}");
    }
    // Een grenspunt hoort bij het venster ervoor.
    assert_eq!(schedule().window(1, at(1)).unwrap(), (at(0), at(60)));
    assert_eq!(schedule().window(1, at(60)).unwrap(), (at(0), at(60)));
    assert_eq!(schedule().window(1, at(61)).unwrap(), (at(60), at(120)));
    assert_eq!(schedule().window(2, at(60)).unwrap(), (at(0), at(120)));
    assert!(schedule().window(0, at(60)).is_err());
    assert!(schedule().window(3, at(60)).is_err());
    // Afronden op een week gebruikt maandag als weekanker, niet de Unix-epoch op donderdag.
    let week = Schedule::new(&[Level {
        window: 604800,
        keep: 604800,
    }])
    .unwrap();
    assert_eq!(
        week.window(1, Time::parse("2026-09-30T12:00:00Z").unwrap())
            .unwrap(),
        (
            Time::parse("2026-09-28T00:00:00Z").unwrap(),
            Time::parse("2026-10-05T00:00:00Z").unwrap()
        )
    );
    let mut marker = Marker::new(
        &marker::destination("e", "b", "p", "d").unwrap(),
        GEN,
        at(0),
    )
    .unwrap();
    marker.complete = true;
    marker.bytes = i64::MAX as u64;
    assert!(!maintenance::renewal_due(&marker, at(120), 120).unwrap());
    assert!(maintenance::renewal_due(&marker, at(121), 120).unwrap());
    assert!(maintenance::renewal_due(&marker, Time::ZERO, 120).is_err());
}
fn fixture() -> (Fs, Bucket) {
    let mut bucket = Bucket::default();
    bucket
        .data
        .insert(format!("{NS}/current"), GEN.as_bytes().to_vec());
    manifest(
        &mut bucket,
        1,
        at(0),
        1536,
        &[(1, &[1; 512]), (2, &[2; 512]), (3, &[3; 512])],
    );
    manifest(&mut bucket, 2, at(1), 512, &[(1, &[9; 512])]);
    manifest(&mut bucket, 3, at(60), 1536, &[(3, &[7; 512])]);
    manifest(&mut bucket, 4, at(61), 1536, &[(2, &[6; 512])]);
    manifest(&mut bucket, 5, at(120), 1536, &[(1, &[8; 512])]);
    (Fs::default(), bucket)
}
fn task(schedule: &Schedule, sequence: u64, now: Time) -> Task<'_> {
    kept(schedule, sequence, now, 28 * 86400)
}
fn kept(schedule: &Schedule, sequence: u64, now: Time, retention: u64) -> Task<'_> {
    Task {
        namespace: NS,
        sequence,
        sealed_at: now,
        schedule,
        now,
        budget: Budget {
            pages: 100,
            segment_bytes: 65536,
        },
        retention,
    }
}
/// De ronde langs de generaties van een eigenaar die verder niets te doen
/// heeft: zijn generatie `keep` is alleen haar snapshot. Geeft het aantal
/// verwijderde objecten.
fn generations<F: maintenance::Fence<Fs, Bucket>>(
    bucket: &mut Bucket,
    keep: &str,
    now: Time,
    retention: u64,
    fence: &mut F,
) -> Result<usize, Error> {
    if keep == GEN {
        manifest(bucket, 1, at(0), 512, &[(1, &[1; 512])]);
    }
    let schedule = schedule();
    Known::new(keep)?
        .round(
            &mut Fs::default(),
            bucket,
            &kept(&schedule, 1, now, retention),
            fence,
        )
        .map(|(_, expired)| expired)
}
fn restored(bucket: &mut Bucket) -> Vec<u8> {
    let prefix = replication::generation_prefix(NS, GEN).unwrap();
    let layout = object::layout(bucket, &prefix).unwrap();
    let mut fs = Fs::default();
    restore::stage(
        &mut fs,
        bucket,
        &layout,
        None,
        Name::new("restored").unwrap(),
        100,
    )
    .unwrap()
    .verify(&mut fs, |_, _| Ok(()))
    .unwrap()
    .publish(&mut fs, GEN)
    .unwrap();
    fs.cold().data("restored").unwrap().to_vec()
}
fn assert_restore(bucket: &mut Bucket) {
    assert_eq!(
        restored(bucket),
        [vec![8; 512], vec![6; 512], vec![7; 512]].concat()
    );
}
/// Elke DELETE die mislukt, laat een herstelpad staan; de volgende ronde
/// maakt het af, met wat de eigenaar nog wist of (een nieuw leven) opnieuw
/// uit de store gelezen.
#[test]
fn multilevel_retention_and_every_failed_delete_preserve_restore() {
    let schedule = schedule();
    for fresh in [false, true] {
        for fail in 0..=12 {
            let (mut fs, mut bucket) = fixture();
            bucket.fail_delete = if fail == 0 { None } else { Some(fail) };
            let mut known = Known::new(GEN).unwrap();
            let report = known.round(
                &mut fs,
                &mut bucket,
                &task(&schedule, 5, at(600)),
                &mut Open(0),
            );
            if fail == 0 {
                assert_eq!(
                    report.unwrap().0,
                    Report {
                        merged: 3,
                        pruned: 6
                    }
                );
            } else {
                assert!(report.is_err(), "delete {fail}");
            }
            assert!(bucket.calls <= ROUND_CALLS, "{} calls", bucket.calls);
            assert_restore(&mut bucket);
            bucket.fail_delete = None;
            if fresh {
                known = Known::new(GEN).unwrap();
            }
            known
                .round(
                    &mut fs,
                    &mut bucket,
                    &task(&schedule, 5, at(600)),
                    &mut Open(0),
                )
                .unwrap();
            assert_restore(&mut bucket);
            let prefix = replication::generation_prefix(NS, GEN).unwrap();
            let layout = object::layout(&mut bucket, &prefix).unwrap();
            assert_eq!(layout.commits().len(), 1);
            assert_eq!(layout.commits()[0].level, 2);
            if !fresh {
                // Wie de ronde afmaakte met wat hij wist, laat geen deel achter.
                let data = format!("{prefix}data/");
                assert_eq!(
                    bucket.data.keys().filter(|k| k.starts_with(&data)).count(),
                    layout.commits()[0].parts.len() + 1,
                    "delete {fail}"
                );
            }
            // Alles is gedaan: een ronde heeft niets meer te doen, en doet
            // dan ook geen call.
            assert!(!known.wants(&schedule, at(660)).unwrap());
            let calls = bucket.calls;
            assert_eq!(
                known
                    .round(
                        &mut fs,
                        &mut bucket,
                        &task(&schedule, 5, at(660)),
                        &mut Open(0)
                    )
                    .unwrap(),
                (Report::default(), 0)
            );
            assert_eq!(bucket.calls, calls);
        }
    }
}
/// Wat v4.0.2 achterliet toen zijn onderhoud elke ronde faalde: `n`
/// raw-commits, om de 15 s één, nooit samengevoegd. Elke commit schrijft één
/// van drie pagina's.
fn backlog(n: u64) -> (Fs, Bucket, Vec<u8>) {
    let mut bucket = Bucket::default();
    bucket
        .data
        .insert(format!("{NS}/current"), GEN.as_bytes().to_vec());
    manifest(
        &mut bucket,
        1,
        at(0),
        1536,
        &[(1, &[1; 512]), (2, &[2; 512]), (3, &[3; 512])],
    );
    let mut want = [1u8, 2, 3];
    for seq in 2..=n + 1 {
        let page = (seq % 3) as usize;
        let byte = (seq % 251) as u8;
        manifest(
            &mut bucket,
            seq,
            at(15 * (seq as i64 - 1)),
            1536,
            &[(page as u32 + 1, &[byte; 512])],
        );
        want[page] = byte;
    }
    let want = want.iter().flat_map(|b| [*b; 512]).collect();
    (Fs::default(), bucket, want)
}
fn raws(bucket: &Bucket) -> usize {
    let prefix = replication::generation_prefix(NS, GEN).unwrap();
    bucket
        .data
        .range(format!("{prefix}L0/")..format!("{prefix}L1"))
        .count()
}
/// Een achterstand van duizenden raw-commits loopt weg in rondes die elk
/// binnen het budget blijven en geen van alle falen; halverwege en na afloop
/// geeft een herstel de laatste stand. `lives`: zoveel rondes per leven, dan
/// begint een eigenaar die niets meer weet opnieuw.
fn drains(n: u64, lives: usize, check: usize) -> (usize, usize) {
    let schedule = Schedule::defaults().unwrap();
    let (mut fs, mut bucket, want) = backlog(n);
    let sequence = n + 1;
    // Een uur na de laatste commit: elk kwartier is gesloten.
    let mut now = at(15 * n as i64 + 3600);
    let mut known = Known::new(GEN).unwrap();
    let (mut rounds, mut calls) = (0, 0);
    while raws(&bucket) > 0 {
        let before = bucket.calls;
        known
            .round(
                &mut fs,
                &mut bucket,
                &task(&schedule, sequence, now),
                &mut Open(0),
            )
            .unwrap_or_else(|e| panic!("round {rounds}: {e:?} at {}", known.stage()));
        assert!(bucket.calls - before <= ROUND_CALLS, "round {rounds}");
        calls += bucket.calls - before;
        assert!(known.len() <= 2 * 1000 + 200, "{} known", known.len());
        rounds += 1;
        now = Time::unix(now.seconds() + 60, 0).unwrap();
        if rounds % check == 0 {
            assert_eq!(restored(&mut bucket), want, "round {rounds}");
        }
        if rounds % lives == 0 {
            known = Known::new(GEN).unwrap();
        }
        assert!(rounds < 100_000);
    }
    assert_eq!(restored(&mut bucket), want);
    (rounds, calls)
}
#[test]
fn a_backlog_drains_in_rounds_within_the_budget() {
    // 5.000 raw-commits: ruim 4 calls per commit (het manifest, het deel,
    // en van beide de DELETE), dus ruim 160 rondes van 128.
    let (rounds, calls) = drains(5_000, usize::MAX, 50);
    assert!(
        rounds <= 200 && calls <= 5 * 5_000,
        "{rounds} rounds, {calls} calls"
    );
    // Een eigenaar die om de twintig rondes opnieuw begint (de app herstart
    // steeds), komt er ook: wat hij las, hoeft hij niet opnieuw te doen.
    let (again, _) = drains(5_000, 20, 50);
    assert!(again <= 2 * rounds, "{again} rounds against {rounds}");
}
#[test]
fn a_backlog_of_fifty_thousand_drains_too() {
    // Zonder herstel halverwege: het herstelpad van tienduizenden
    // raw-commits plant elke stap opnieuw en doet er minuten over.
    let (rounds, calls) = drains(50_000, usize::MAX, usize::MAX);
    assert!(
        rounds <= 2_000 && calls <= 5 * 50_000,
        "{rounds} rounds, {calls} calls"
    );
}
fn old_objects(bucket: &mut Bucket, id: &str, complete: bool) -> Vec<String> {
    let prefix = replication::generation_prefix(NS, id).unwrap();
    let mut keys = vec![format!("{prefix}L0/manifest"), format!("{prefix}data/part")];
    if complete {
        keys.insert(0, format!("{prefix}snapshot"));
    }
    for key in &keys {
        bucket.data.insert(key.clone(), vec![1]);
    }
    keys
}
#[test]
fn generation_gc_never_deletes_dependencies_after_failed_metadata_delete() {
    for fail in 1..=3 {
        let mut bucket = Bucket::default();
        bucket
            .data
            .insert(format!("{NS}/current"), GEN.as_bytes().to_vec());
        let keep = old_objects(&mut bucket, GEN, true);
        let old = old_objects(&mut bucket, "20260801T000000Z-old", true);
        bucket.fail_delete = Some(fail);
        assert!(generations(&mut bucket, GEN, at(0), 86400, &mut Open(0)).is_err());
        assert!(keep.iter().all(|k| bucket.data.contains_key(k)));
        for key in old.iter().skip(fail - 1) {
            assert!(bucket.data.contains_key(key));
        }
        assert_eq!(bucket.deleted, old[..fail]);
        bucket.fail_delete = None;
        generations(&mut bucket, GEN, at(0), 86400, &mut Open(0)).unwrap();
        assert!(old.iter().all(|k| !bucket.data.contains_key(k)));
    }
}
#[test]
fn gc_preserves_current_unknown_recent_and_complete_within_retention() {
    let mut bucket = Bucket::default();
    bucket
        .data
        .insert(format!("{NS}/current"), GEN.as_bytes().to_vec());
    let mut keep = old_objects(&mut bucket, GEN, true);
    keep.extend(old_objects(&mut bucket, "20260928T000000Z-complete", true));
    keep.extend(old_objects(
        &mut bucket,
        "20260930T110000Z-in-progress",
        false,
    ));
    let unknown = format!("{NS}/generations/unknown/data/x");
    bucket.data.insert(unknown.clone(), vec![1]);
    keep.push(unknown);
    let abandoned = old_objects(&mut bucket, "20260928T000000Z-abandoned", false);
    assert_eq!(
        generations(&mut bucket, GEN, at(0), 30 * 86400, &mut Open(0)).unwrap(),
        2
    );
    assert!(abandoned.iter().all(|k| !bucket.data.contains_key(k)));
    assert!(keep.iter().all(|k| bucket.data.contains_key(k)));
    let count = bucket.deleted.len();
    assert!(matches!(
        generations(
            &mut bucket,
            "20260928T000000Z-complete",
            at(0),
            1,
            &mut Open(0)
        ),
        Err(Error::State)
    ));
    assert_eq!(bucket.deleted.len(), count);
}

#[test]
fn interrupted_generation_batches_finish_metadata_before_deleting_data() {
    for after in [false, true] {
        for fail in [1, 2, 127, 128, 129, 131, 132, 400] {
            let mut bucket = Bucket::default();
            bucket
                .data
                .insert(format!("{NS}/current"), GEN.as_bytes().to_vec());
            let keep = old_objects(&mut bucket, GEN, true);
            let id = "20260801T000000Z-old";
            old_objects(&mut bucket, id, true);
            let prefix = replication::generation_prefix(NS, id).unwrap();
            for n in 0..129 {
                bucket
                    .data
                    .insert(format!("{prefix}L0/extra{n:04}"), vec![1]);
            }
            for n in 0..300 {
                bucket.data.insert(format!("{prefix}data/{n:04}"), vec![1]);
            }
            bucket.fail_delete = Some(fail);
            bucket.fail_after_delete = after;
            let mut failed = false;
            let mut done = false;
            for _ in 0..16 {
                let result = generations(&mut bucket, GEN, at(0), 86400, &mut Open(0));
                assert!(keep.iter().all(|key| bucket.data.contains_key(key)));
                if bucket
                    .data
                    .keys()
                    .any(|key| key.starts_with(&format!("{prefix}L")))
                {
                    assert_eq!(
                        bucket
                            .data
                            .keys()
                            .filter(|key| key.starts_with(&format!("{prefix}data/")))
                            .count(),
                        301
                    );
                }
                match result {
                    Ok(0) => {
                        done = true;
                        break;
                    }
                    Ok(count) => assert!(count <= 128),
                    Err(Error::Object(object::StoreError::Transport)) => {
                        assert!(!failed);
                        failed = true;
                        bucket.fail_delete = None;
                    }
                    Err(error) => panic!("unexpected GC error: {error:?}"),
                }
            }
            assert!(failed && done);
            assert!(!bucket.data.keys().any(|key| key.starts_with(&prefix)));
        }
    }
}
/// Een raw-commit die landt nadat de eigenaar zijn generatie las (een late
/// PUT van de vorige houder), komt in geen venster: de eigenaar voegt alleen
/// samen wat hij las of zelf schreef. Wie de generatie daarna voor het eerst
/// leest (een nieuw leven), ziet een tip boven zijn eigen sequence: `Gap`,
/// en dus een verse snapshot.
#[test]
fn a_late_put_after_the_first_round_enters_no_window() {
    let schedule = schedule();
    let (mut fs, mut bucket) = fixture();
    let mut known = Known::new(GEN).unwrap();
    let (report, _) = known
        .round(
            &mut fs,
            &mut bucket,
            &task(&schedule, 5, at(125)),
            &mut Open(0),
        )
        .unwrap();
    assert_eq!(report.merged, 3);
    let late = manifest(&mut bucket, 6, at(121), 1536, &[(1, &[66; 512])]);
    let prefix = replication::generation_prefix(NS, GEN).unwrap();
    let key = replication::raw_key(&prefix, 6, late.at).unwrap();
    for now in [600, 660, 4300] {
        known
            .round(
                &mut fs,
                &mut bucket,
                &task(&schedule, 5, at(now)),
                &mut Open(0),
            )
            .unwrap();
    }
    assert!(bucket.data.contains_key(&key) && bucket.deleted.iter().all(|k| *k != key));
    let windows: Vec<&String> = bucket
        .data
        .keys()
        .filter(|k| k.ends_with("/complete"))
        .collect();
    // (0, 120] over the owner's own commits; none of (120, 180].
    assert_eq!(windows.len(), 1, "{windows:?}");
    assert!(windows[0].contains("/L2/"));
    assert_eq!(
        Known::new(GEN).unwrap().round(
            &mut fs,
            &mut bucket,
            &task(&schedule, 5, at(4360)),
            &mut Open(0)
        ),
        Err(Error::Gap)
    );
}
/// Een store waarvan de generatielijst niet lukt.
struct NoDirectories(Bucket);
impl object::Store for NoDirectories {
    fn put(&mut self, key: &str, bytes: &[u8]) -> Result<(), object::StoreError> {
        self.0.put(key, bytes)
    }
    fn put_new(&mut self, key: &str, bytes: &[u8]) -> Result<(), object::StoreError> {
        self.0.put_new(key, bytes)
    }
    fn get(&mut self, key: &str, limit: usize) -> Result<Vec<u8>, object::StoreError> {
        self.0.get(key, limit)
    }
    fn delete(&mut self, key: &str) -> Result<(), object::StoreError> {
        self.0.delete(key)
    }
    fn list(
        &mut self,
        prefix: &str,
        limit: usize,
    ) -> Result<Vec<object::Object>, object::StoreError> {
        self.0.list(prefix, limit)
    }
    fn list_batch(
        &mut self,
        prefix: &str,
        limit: usize,
    ) -> Result<Vec<object::Object>, object::StoreError> {
        self.0.list_batch(prefix, limit)
    }
    fn directories(&mut self, _: &str, _: usize) -> Result<Vec<String>, object::StoreError> {
        self.0.calls += 1;
        Err(object::StoreError::Limit)
    }
}
/// De opruiming van generaties die niet lukt (een listing die de store niet
/// geeft zoals S3 dat doet), is de fout van één ronde per dag: het
/// samenvoegen en uitdunnen is dan al gedaan, en de rondes erna doen hun werk
/// zonder haar.
#[test]
fn a_generation_listing_that_fails_holds_nothing_up() {
    let schedule = schedule();
    let (mut fs, bucket) = fixture();
    let mut store = NoDirectories(bucket);
    let mut known = Known::new(GEN).unwrap();
    assert_eq!(
        known.round(
            &mut fs,
            &mut store,
            &task(&schedule, 5, at(600)),
            &mut Open(0)
        ),
        Err(Error::Object(object::StoreError::Limit))
    );
    assert_eq!(known.stage(), "maintain-generations");
    assert_restore(&mut store.0);
    let prefix = replication::generation_prefix(NS, GEN).unwrap();
    assert_eq!(
        object::layout(&mut store.0, &prefix)
            .unwrap()
            .commits()
            .len(),
        1
    );
    // De volgende rondes: geen fout, en geen call behalve de controle van
    // current, de snapshot en de tip (de tweede van dit leven na twee
    // minuten, dan elk uur). Na een dag nog één poging.
    let calls = store.0.calls;
    for now in [660, 720, 4320] {
        assert_eq!(known.wants(&schedule, at(now)).unwrap(), now != 660);
        known
            .round(
                &mut fs,
                &mut store,
                &task(&schedule, 5, at(now)),
                &mut Open(0),
            )
            .unwrap();
    }
    assert_eq!(store.0.calls, calls + 2 * 3);
    assert!(known.wants(&schedule, at(600 + 86_400)).unwrap());
    assert!(
        known
            .round(
                &mut fs,
                &mut store,
                &task(&schedule, 5, at(600 + 86_400)),
                &mut Open(0)
            )
            .is_err()
    );
}
/// Review van 4.0.3 (13-12-2026): een late PUT van de vorige houder die landt
/// terwijl een achterstand wegloopt, kwam via een latere listing bij wat de
/// eigenaar kende en zo in een venster: een herstel gaf dan zijn pagina. De
/// eigenaar neemt van een latere listing niets boven de sequence die hij bij
/// zijn eerste listing bevestigd had.
#[test]
fn a_late_put_during_a_backlog_enters_no_window() {
    let schedule = Schedule::defaults().unwrap();
    let n = 1500u64;
    let (mut fs, mut bucket, _) = backlog(n);
    let sequence = n + 1;
    let last = 15 * n as i64;
    let mut now = at(last + 3600);
    let mut known = Known::new(GEN).unwrap();
    known
        .round(
            &mut fs,
            &mut bucket,
            &task(&schedule, sequence, now),
            &mut Open(0),
        )
        .unwrap();
    // The previous holder's PUT lands after the first listing.
    let late = manifest(
        &mut bucket,
        sequence + 1,
        at(last + 5),
        1536,
        &[(1, &[66; 512])],
    );
    let prefix = replication::generation_prefix(NS, GEN).unwrap();
    let key = replication::raw_key(&prefix, sequence + 1, late.at).unwrap();
    let mut rounds = 0;
    while raws(&bucket) > 1 || rounds < 200 {
        now = Time::unix(now.seconds() + 60, 0).unwrap();
        known
            .round(
                &mut fs,
                &mut bucket,
                &task(&schedule, sequence, now),
                &mut Open(0),
            )
            .unwrap_or_else(|e| panic!("round {rounds}: {e:?} at {}", known.failed()));
        rounds += 1;
        assert!(rounds < 2000);
    }
    let layout = object::layout(&mut bucket, &prefix).unwrap();
    let above: Vec<(u32, u64, u64)> = layout
        .commits()
        .iter()
        .filter(|m| m.level > 0 && m.sequence > sequence)
        .map(|m| (m.level, m.first, m.sequence))
        .collect();
    assert!(above.is_empty(), "a window holds the stray: {above:?}");
    assert!(bucket.data.contains_key(&key) && bucket.deleted.iter().all(|k| *k != key));
    // The holder now publishes its own commit on that sequence: a restore
    // gives its page, not the stray's.
    manifest(
        &mut bucket,
        sequence + 1,
        at(last + 7200),
        1536,
        &[(1, &[77; 512])],
    );
    assert_eq!(restored(&mut bucket)[0], 77);
}
/// Een store die de listing van één verlopen generatie weigert.
struct FailList(Bucket, String);
impl object::Store for FailList {
    fn put(&mut self, key: &str, bytes: &[u8]) -> Result<(), object::StoreError> {
        self.0.put(key, bytes)
    }
    fn put_new(&mut self, key: &str, bytes: &[u8]) -> Result<(), object::StoreError> {
        self.0.put_new(key, bytes)
    }
    fn get(&mut self, key: &str, limit: usize) -> Result<Vec<u8>, object::StoreError> {
        self.0.get(key, limit)
    }
    fn delete(&mut self, key: &str) -> Result<(), object::StoreError> {
        self.0.delete(key)
    }
    fn list(
        &mut self,
        prefix: &str,
        limit: usize,
    ) -> Result<Vec<object::Object>, object::StoreError> {
        self.0.list(prefix, limit)
    }
    fn directories(
        &mut self,
        prefix: &str,
        limit: usize,
    ) -> Result<Vec<String>, object::StoreError> {
        self.0.directories(prefix, limit)
    }
    fn list_batch(
        &mut self,
        prefix: &str,
        limit: usize,
    ) -> Result<Vec<object::Object>, object::StoreError> {
        if prefix.contains(&self.1) && !prefix.ends_with("snapshot") {
            self.0.calls += 1;
            return Err(object::StoreError::Limit);
        }
        self.0.list_batch(prefix, limit)
    }
    fn detail(&mut self) -> Option<String> {
        Some("LIST: page too large".into())
    }
}
/// Review van 4.0.3 (13-12-2026): een opruiming die mislukte nadat zij een
/// generatie voorbij was, onthield waar zij was en ging daarom elke ronde
/// opnieuw. Nu is het echt eens per dag, van voren af aan, en de logregel
/// zegt welke call op welke sleutel mislukte en wat de store zei.
#[test]
fn a_sweep_that_fails_past_a_generation_is_retried_the_next_day() {
    let schedule = schedule();
    let (mut fs, mut bucket) = fixture();
    old_objects(&mut bucket, "20260920T120000Z-aaaaaa", true);
    old_objects(&mut bucket, "20260925T120000Z-bbbbbb", false);
    let mut store = FailList(bucket, "20260925T120000Z-bbbbbb".into());
    let mut known = Known::new(GEN).unwrap();
    assert_eq!(
        known.round(
            &mut fs,
            &mut store,
            &task(&schedule, 5, at(600)),
            &mut Open(0)
        ),
        Err(Error::Object(object::StoreError::Limit))
    );
    assert_eq!(
        known.failed(),
        "maintain-generations:list_batch:replica/test/generations/20260925T120000Z-bbbbbb/L:LIST:_page_too_large"
    );
    for minute in 1..=30 {
        let now = at(600 + 60 * minute);
        known
            .round(&mut fs, &mut store, &task(&schedule, 5, now), &mut Open(0))
            .unwrap_or_else(|e| panic!("minute {minute}: {e:?} at {}", known.failed()));
    }
    assert!(!known.wants(&schedule, at(600 + 86_000)).unwrap() || known.failed() == "maintain");
    assert!(
        known
            .round(
                &mut fs,
                &mut store,
                &task(&schedule, 5, at(600 + 86_400)),
                &mut Open(0)
            )
            .is_err()
    );
}
/// Een raw-commit met eigen deel, token en naam, voor twee op één sequence.
fn stamped(bucket: &mut Bucket, seq: u64, t: Time, lease: u64, name: &str, byte: u8) -> String {
    let prefix = replication::generation_prefix(NS, GEN).unwrap();
    let bytes = segment::encode(512, 1536, &[(3, &[byte; 512])]).unwrap();
    let part = Part {
        key: format!("{prefix}data/{name}{seq}"),
        size: bytes.len() as u64,
        hash: leancrypto::sha256::Sha256::digest(&bytes),
    };
    bucket.data.insert(part.key.clone(), bytes);
    let m = Manifest {
        min_size: 1536,
        first: seq,
        sequence: seq,
        at: t,
        level: 0,
        start: Time::ZERO,
        end: Time::ZERO,
        parts: vec![part],
        lease,
    };
    let key = replication::raw_key(&prefix, seq, t).unwrap();
    bucket.data.insert(key.clone(), m.encode(&prefix).unwrap());
    key
}
/// Review van 4.0.3 (13-12-2026): de verliezer van twee raw-commits op één
/// sequence (een late PUT van de vorige houder) die zijn winnaar overleeft.
/// Een nieuw leven ziet hem alleen staan, in de tijd in een ander venster dan
/// dat van zijn sequence. Hij wordt geen venster, hij houdt de rondes niet
/// aan de gang, en hij verdwijnt als er een venster is dat zijn sequence dekt.
#[test]
fn a_twin_that_outlives_its_winner_becomes_no_window() {
    for (text, pruned) in [("1m:1m,2m:2m", false), ("1m:1h", true)] {
        let schedule = Schedule::parse(text).unwrap();
        let (mut fs, mut bucket) = fixture();
        let prefix = replication::generation_prefix(NS, GEN).unwrap();
        // The owner's third commit (token 2) and the previous holder's late
        // one on the same sequence, forty seconds later on its clock.
        let third = replication::raw_key(&prefix, 3, at(60)).unwrap();
        bucket.data.remove(&third).unwrap();
        stamped(&mut bucket, 3, at(60), 2, "own", 7);
        let loser = stamped(&mut bucket, 3, at(100), 1, "late", 99);
        let mut known = Known::new(GEN).unwrap();
        known
            .round(
                &mut fs,
                &mut bucket,
                &task(&schedule, 5, at(600)),
                &mut Open(0),
            )
            .unwrap();
        assert_restore(&mut bucket);
        let windows = |b: &Bucket| b.data.keys().filter(|k| k.ends_with("/complete")).count();
        let before = windows(&bucket);
        assert!(
            bucket.data.contains_key(&loser),
            "left as waste by its life"
        );
        // A new life: the loser stands alone.
        let mut known = Known::new(GEN).unwrap();
        for now in [660, 720, 780, 4400, 4460] {
            known
                .round(
                    &mut fs,
                    &mut bucket,
                    &task(&schedule, 5, at(now)),
                    &mut Open(0),
                )
                .unwrap_or_else(|e| panic!("{text} at {now}: {e:?} {}", known.failed()));
            assert_eq!(windows(&bucket), before, "{text} at {now}");
            assert_restore(&mut bucket);
        }
        assert_eq!(!bucket.data.contains_key(&loser), pruned, "{text}");
        assert!(!known.wants(&schedule, at(4520)).unwrap(), "{text}");
    }
}
/// Review van 4.0.3 (13-12-2026): een `current` die naar een andere generatie
/// wijst zonder bewijs dat hij terug mag, is de fout van één ronde per uur.
/// Het samenvoegen en uitdunnen gaan door; alleen de generaties blijven staan.
#[test]
fn an_unproven_current_holds_no_merge_or_prune_up() {
    let schedule = schedule();
    let (mut fs, mut bucket) = fixture();
    let other = "20260929T120000Z-other";
    let old = old_objects(&mut bucket, "20260801T000000Z-old", true);
    bucket
        .data
        .insert(format!("{NS}/current"), other.as_bytes().to_vec());
    let mut known = Known::new(GEN).unwrap();
    assert_eq!(
        known.round(
            &mut fs,
            &mut bucket,
            &task(&schedule, 5, at(600)),
            &mut Open(9)
        ),
        Err(Error::State)
    );
    assert_eq!(known.failed(), "maintain-audit");
    let prefix = replication::generation_prefix(NS, GEN).unwrap();
    let layout = object::layout(&mut bucket, &prefix).unwrap();
    assert_eq!((layout.commits().len(), layout.commits()[0].level), (1, 2));
    assert!(old.iter().all(|k| bucket.data.contains_key(k)));
    assert_eq!(bucket.data[&format!("{NS}/current")], other.as_bytes());
    // Within the hour: nothing to do and no error. After it: once more.
    assert!(!known.wants(&schedule, at(660)).unwrap());
    assert_eq!(
        known.round(
            &mut fs,
            &mut bucket,
            &task(&schedule, 5, at(4200)),
            &mut Open(9)
        ),
        Err(Error::State)
    );
}
/// Een store die de listing van het tipblok een paar keer weigert, en
/// onthoudt om hoeveel sleutels een listing hoogstens vroeg.
struct Refusing {
    bucket: Bucket,
    left: usize,
    most: usize,
}
impl object::Store for Refusing {
    fn put(&mut self, key: &str, bytes: &[u8]) -> Result<(), object::StoreError> {
        self.bucket.put(key, bytes)
    }
    fn put_new(&mut self, key: &str, bytes: &[u8]) -> Result<(), object::StoreError> {
        self.bucket.put_new(key, bytes)
    }
    fn get(&mut self, key: &str, limit: usize) -> Result<Vec<u8>, object::StoreError> {
        self.bucket.get(key, limit)
    }
    fn delete(&mut self, key: &str) -> Result<(), object::StoreError> {
        self.bucket.delete(key)
    }
    fn list(
        &mut self,
        prefix: &str,
        limit: usize,
    ) -> Result<Vec<object::Object>, object::StoreError> {
        self.bucket.list(prefix, limit)
    }
    fn list_batch(
        &mut self,
        prefix: &str,
        limit: usize,
    ) -> Result<Vec<object::Object>, object::StoreError> {
        self.most = self.most.max(limit);
        if prefix.contains("/L0/0") && self.left > 0 {
            self.left -= 1;
            return Err(object::StoreError::Transport);
        }
        self.bucket.list_batch(prefix, limit)
    }
}
/// Review van 4.0.3 (13-12-2026): een eerste listing die opnieuw moet, vroeg
/// elke keer om het dubbele aantal sleutels, tot 65.536 na zeven fouten.
#[test]
fn a_first_listing_that_is_retried_asks_no_more_keys() {
    let schedule = Schedule::defaults().unwrap();
    let (mut fs, bucket, _) = backlog(1500);
    let mut store = Refusing {
        bucket,
        left: 8,
        most: 0,
    };
    let mut known = Known::new(GEN).unwrap();
    let now = at(15 * 1500 + 3600);
    for _ in 0..8 {
        assert_eq!(
            known.round(
                &mut fs,
                &mut store,
                &task(&schedule, 1501, now),
                &mut Open(0)
            ),
            Err(Error::Object(object::StoreError::Transport))
        );
    }
    known
        .round(
            &mut fs,
            &mut store,
            &task(&schedule, 1501, now),
            &mut Open(0),
        )
        .unwrap();
    assert_eq!(
        store.most, 2000,
        "a page of keys, two for the block of the tip"
    );
}
