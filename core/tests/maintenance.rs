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
    ) -> Result<object::Batch, object::StoreError> {
        self.0.list_batch(prefix, limit)
    }
    fn directories(&mut self, _: &str, _: usize) -> Result<Vec<String>, object::StoreError> {
        self.0.calls += 1;
        Err(object::StoreError::Limit)
    }
    fn directories_after(
        &mut self,
        prefix: &str,
        after: &str,
        limit: usize,
    ) -> core::result::Result<(Vec<String>, bool), replica_core::object::StoreError> {
        replica_core::object::whole_directories_after(self, prefix, after, limit)
    }
    fn requests(&self) -> Option<u64> {
        None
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
    ) -> Result<object::Batch, object::StoreError> {
        if prefix.contains(&self.1) && !prefix.ends_with("snapshot") {
            self.0.calls += 1;
            return Err(object::StoreError::Limit);
        }
        self.0.list_batch(prefix, limit)
    }
    fn detail(&mut self) -> Option<String> {
        Some("LIST: page too large".into())
    }
    fn directories_after(
        &mut self,
        prefix: &str,
        after: &str,
        limit: usize,
    ) -> core::result::Result<(Vec<String>, bool), replica_core::object::StoreError> {
        replica_core::object::whole_directories_after(self, prefix, after, limit)
    }
    fn requests(&self) -> Option<u64> {
        None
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
        "maintain-generations:list_batch:replica/test/generations/20260925T120000Z-bbbbbb/:LIST:_page_too_large"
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
        if prefix.contains("/L0/0") && self.left > 0 {
            self.left -= 1;
            return Err(object::StoreError::Transport);
        }
        self.bucket.list(prefix, limit)
    }
    fn list_batch(
        &mut self,
        prefix: &str,
        limit: usize,
    ) -> Result<object::Batch, object::StoreError> {
        self.most = self.most.max(limit);
        self.bucket.list_batch(prefix, limit)
    }
    fn directories_after(
        &mut self,
        prefix: &str,
        after: &str,
        limit: usize,
    ) -> core::result::Result<(Vec<String>, bool), replica_core::object::StoreError> {
        replica_core::object::whole_directories_after(self, prefix, after, limit)
    }
    fn requests(&self) -> Option<u64> {
        None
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
    assert_eq!(store.most, 1000, "a page of keys");
}
/// Tweede review van 4.0.3 (13-12-2026): een store mag een kortere pagina
/// geven dan gevraagd en zeggen dat er meer is. De eigenaar hield een korte
/// pagina voor alles, kende na een herstart zijn vensters niet, bouwde een
/// kwartier opnieuw uit wat er nog aan raw-commits stond en schreef dat over
/// het bestaande venster heen: een gat in het herstelpad. Met pagina's van
/// 40 sleutels, een eigenaar die om de drie rondes opnieuw begint, en een
/// herstel na elke ronde.
#[test]
fn short_pages_are_never_taken_for_everything() {
    let schedule = Schedule::defaults().unwrap();
    let (mut fs, mut bucket, want) = backlog(300);
    bucket.page = Some(40);
    let mut now = at(15 * 300 + 3600);
    let mut known = Known::new(GEN).unwrap();
    for round in 0..400 {
        known
            .round(
                &mut fs,
                &mut bucket,
                &task(&schedule, 301, now),
                &mut Open(0),
            )
            .unwrap_or_else(|e| panic!("round {round}: {e:?} at {}", known.failed()));
        assert_eq!(restored(&mut bucket), want, "round {round}");
        now = Time::unix(now.seconds() + 60, 0).unwrap();
        if round % 3 == 2 {
            known = Known::new(GEN).unwrap();
        }
    }
    assert_eq!(raws(&bucket), 0);
}
/// Een venster dat er al staat met andere sequences, wordt nooit
/// overschreven: wat de eigenaar weet, klopt dan niet met de store.
#[test]
fn a_window_never_replaces_one_with_other_sequences() {
    let schedule = schedule();
    let (mut fs, mut bucket) = fixture();
    let prefix = replication::generation_prefix(NS, GEN).unwrap();
    let mut known = Known::new(GEN).unwrap();
    // (0, 60] holds sequences 2 and 3.
    known
        .round(
            &mut fs,
            &mut bucket,
            &task(&schedule, 5, at(70)),
            &mut Open(0),
        )
        .unwrap();
    let window = bucket
        .data
        .keys()
        .find(|k| k.ends_with("/complete"))
        .cloned()
        .unwrap();
    let stored = bucket.data[&window].clone();
    assert_eq!(Manifest::decode(&stored, &prefix).unwrap().first, 2);
    // An owner that knows the raw commit of sequence 3 and no window.
    let third = replication::raw_key(&prefix, 3, at(60)).unwrap();
    let m = Manifest::decode(&bucket.data[&third], &prefix).unwrap();
    let merged = replica_core::compact::merge_sealed(
        &mut fs,
        &mut bucket,
        NS,
        GEN,
        at(70),
        replica_core::compact::Window {
            level: 1,
            start: at(0),
            end: at(60),
            page_limit: 100,
            segment_bytes: 65536,
        },
        &[&m],
        0,
        &mut |_| Ok(()),
    );
    assert_eq!(merged.err(), Some(Error::State));
    assert_eq!(bucket.data[&window], stored);
}
/// De bevestigde sequence op de laatste plaats van haar blok van duizend:
/// de eigenaar leest bij een achterstand ook dat blok, niet alleen dat van
/// de volgende sequence, en vindt zijn tip.
#[test]
fn the_tip_at_the_end_of_its_block_is_found() {
    let schedule = Schedule::defaults().unwrap();
    let (mut fs, mut bucket, _) = backlog(1998);
    let mut known = Known::new(GEN).unwrap();
    let now = at(15 * 1998 + 3600);
    for minute in 0..3 {
        let now = Time::unix(now.seconds() + 60 * minute, 0).unwrap();
        known
            .round(
                &mut fs,
                &mut bucket,
                &task(&schedule, 1999, now),
                &mut Open(0),
            )
            .unwrap_or_else(|e| panic!("{e:?} at {}", known.failed()));
    }
}
/// Een raw-commit met een scheve klok op een sequence die het nieuwste
/// venster al dekt, in de tijd in een kwartier dat nog moet komen: geen
/// invoer voor dat venster.
#[test]
fn a_raw_commit_under_the_newest_window_is_no_input() {
    let schedule = schedule();
    let (mut fs, mut bucket) = fixture();
    for now in [125, 600, 660] {
        // A new life every round; the stray lands after the first, when the
        // owner's own third commit is merged and pruned.
        Known::new(GEN)
            .unwrap()
            .round(
                &mut fs,
                &mut bucket,
                &task(&schedule, 5, at(now)),
                &mut Open(0),
            )
            .unwrap_or_else(|e| panic!("at {now}: {e:?}"));
        assert_restore(&mut bucket);
        if now == 125 {
            stamped(&mut bucket, 3, at(130), 1, "skewed", 99);
        }
    }
    let prefix = replication::generation_prefix(NS, GEN).unwrap();
    let late = replica_core::compact::window_key(&prefix, 1, at(120), at(180)).unwrap();
    assert!(!bucket.data.contains_key(&late));
}
/// Een store die zijn verzoeken telt en voor elke eerste batch er drie
/// nodig heeft (korte pagina's daarbinnen): het budget rekent per echt
/// verzoek af.
struct Paging(Bucket, u64);
impl object::Store for Paging {
    fn put(&mut self, key: &str, bytes: &[u8]) -> Result<(), object::StoreError> {
        self.1 += 1;
        self.0.put(key, bytes)
    }
    fn put_new(&mut self, key: &str, bytes: &[u8]) -> Result<(), object::StoreError> {
        self.1 += 1;
        self.0.put_new(key, bytes)
    }
    fn get(&mut self, key: &str, limit: usize) -> Result<Vec<u8>, object::StoreError> {
        self.1 += 1;
        self.0.get(key, limit)
    }
    fn delete(&mut self, key: &str) -> Result<(), object::StoreError> {
        self.1 += 1;
        self.0.delete(key)
    }
    fn list(
        &mut self,
        prefix: &str,
        limit: usize,
    ) -> Result<Vec<object::Object>, object::StoreError> {
        self.1 += 3;
        self.0.list(prefix, limit)
    }
    fn list_batch(
        &mut self,
        prefix: &str,
        limit: usize,
    ) -> Result<object::Batch, object::StoreError> {
        self.1 += 3;
        self.0.list_batch(prefix, limit)
    }
    fn requests(&self) -> Option<u64> {
        Some(self.1)
    }
    fn directories_after(
        &mut self,
        prefix: &str,
        after: &str,
        limit: usize,
    ) -> core::result::Result<(Vec<String>, bool), replica_core::object::StoreError> {
        replica_core::object::whole_directories_after(self, prefix, after, limit)
    }
}
#[test]
fn the_budget_counts_the_requests_a_store_really_sent() {
    let schedule = Schedule::defaults().unwrap();
    let (mut fs, bucket, want) = backlog(2500);
    let mut store = Paging(bucket, 0);
    let mut now = at(15 * 2500 + 3600);
    let mut known = Known::new(GEN).unwrap();
    let (mut rounds, mut most) = (0_u64, 0);
    while raws(&store.0) > 0 {
        let before = store.1;
        known
            .round(
                &mut fs,
                &mut store,
                &task(&schedule, 2501, now),
                &mut Open(0),
            )
            .unwrap();
        most = most.max(store.1 - before);
        rounds += 1;
        now = Time::unix(now.seconds() + 60, 0).unwrap();
        assert!(rounds < 1000);
    }
    // One call may end past the budget by its own requests; the next round
    // pays it back.
    assert!(most <= ROUND_CALLS as u64 + 3, "{most} requests in a round");
    assert!(
        store.1 <= rounds * ROUND_CALLS as u64,
        "{} in {rounds} rounds",
        store.1
    );
    assert_eq!(restored(&mut store.0), want);
}
/// Productie, 13-12-2026: 17.861 generaties onder één database, en een
/// opruiming die bij meer dan 4.096 `Object(Limit)` gaf. De opruiming leest
/// een pagina generaties per keer, van oud naar nieuw, en gaat ronde na
/// ronde door tot zij langs alle generaties is: elke ronde binnen het
/// budget, geen ronde met een fout. Daarna pas de volgende dag weer.
#[test]
fn five_thousand_expired_generations_drain_round_after_round() {
    let schedule = schedule();
    let mut bucket = Bucket::default();
    bucket
        .data
        .insert(format!("{NS}/current"), GEN.as_bytes().to_vec());
    manifest(&mut bucket, 1, at(0), 512, &[(1, &[1; 512])]);
    let mut fs = Fs::default();
    // 5,000 from July (expired), then within the 28 days: 30 complete ones
    // and 3 without a snapshot, and one of this morning.
    let id = |day: u32, n: u32| format!("202607{:02}T{:02}{:02}00Z-churn", 1 + day, n / 60, n % 60);
    for n in 0..5000 {
        old_objects(&mut bucket, &id(n / 1000, n % 1000), true);
    }
    let mut kept = Vec::new();
    for n in 0..30 {
        kept.extend(old_objects(
            &mut bucket,
            &format!("202609{:02}T000000Z-kept", 5 + n % 20),
            true,
        ));
    }
    for n in 0..3 {
        old_objects(&mut bucket, &format!("2026092{n}T010000Z-broken"), false);
    }
    kept.extend(old_objects(&mut bucket, "20260930T060000Z-young", false));
    let objects = bucket.data.len();
    let mut known = Known::new(GEN).unwrap();
    let (mut rounds, mut removed) = (0, 0);
    let mut now = at(600);
    loop {
        let before = bucket.calls;
        let (_, expired) = known
            .round(&mut fs, &mut bucket, &task(&schedule, 1, now), &mut Open(0))
            .unwrap_or_else(|e| panic!("round {rounds}: {e:?} at {}", known.failed()));
        assert!(bucket.calls - before <= ROUND_CALLS, "round {rounds}");
        removed += expired;
        rounds += 1;
        now = Time::unix(now.seconds() + 60, 0).unwrap();
        if expired == 0 && rounds > 1 {
            break;
        }
        assert!(rounds < 1000);
    }
    // Three objects each, and of the three broken ones two.
    // Three objects each, and of the three broken ones two. (A generation
    // cut by the end of a round gets the DELETE of its snapshot once more.)
    let gone = 5000 * 3 + 3 * 2;
    assert_eq!(bucket.data.len(), objects - gone);
    assert!((gone..=gone + rounds).contains(&removed), "{removed}");
    assert!(
        bucket
            .deleted
            .iter()
            .all(|k| k.contains("-churn/") || k.contains("-broken/"))
    );
    assert!(kept.iter().all(|k| bucket.data.contains_key(k)));
    // About four calls a generation of three objects: some 160 rounds.
    assert!(rounds <= 200, "{rounds} rounds");
    // Done for today: an hour of rounds is the audit and nothing else.
    let before = bucket.calls;
    for _ in 0..60 {
        known
            .round(&mut fs, &mut bucket, &task(&schedule, 1, now), &mut Open(0))
            .unwrap();
        now = Time::unix(now.seconds() + 60, 0).unwrap();
    }
    assert!(
        bucket.calls - before <= 4,
        "{} calls",
        bucket.calls - before
    );
    assert!(
        known
            .wants(
                &schedule,
                Time::unix(at(600).seconds() + 86_400 + 60 * rounds as i64, 0).unwrap()
            )
            .unwrap()
    );
}
/// De lease in de store, elke keer dat een ronde hem bevestigt.
struct Checks(usize, u64);
impl replica_core::maintenance::Fence<Fs, Bucket> for Checks {
    fn token(&self) -> u64 {
        self.1
    }
    fn write(&mut self, _: &mut Fs) -> replica_core::Result {
        Ok(())
    }
    fn deletes(&mut self, _: &mut Fs, _: &mut Bucket) -> replica_core::Result {
        self.0 += 1;
        Ok(())
    }
}
/// Een compactie kan lang duren: wat de ronde daarna weggooit, krijgt een
/// nieuwe controle van de lease in de store, ook als de ronde hem vóór de
/// compactie al bevestigde (hier: om `current` terug te zetten).
#[test]
fn the_lease_is_confirmed_again_after_a_merge() {
    let schedule = schedule();
    let (mut fs, mut bucket) = fixture();
    // An older writer (token 1) moved current to its own generation.
    let zombie = "20260930T110000Z-zombie";
    let prefix = replication::generation_prefix(NS, zombie).unwrap();
    let bytes = segment::encode(512, 512, &[(1, &[1; 512])]).unwrap();
    let part = Part {
        key: format!("{prefix}data/one"),
        size: bytes.len() as u64,
        hash: leancrypto::sha256::Sha256::digest(&bytes),
    };
    let snapshot = Manifest {
        min_size: 512,
        first: 1,
        sequence: 1,
        at: at(0),
        level: 0,
        start: Time::ZERO,
        end: Time::ZERO,
        parts: vec![part],
        lease: 1,
    };
    bucket.data.insert(
        format!("{prefix}snapshot"),
        snapshot.encode(&prefix).unwrap(),
    );
    bucket
        .data
        .insert(format!("{NS}/current"), zombie.as_bytes().to_vec());
    let mut fence = Checks(0, 2);
    let (report, _) = Known::new(GEN)
        .unwrap()
        .round(
            &mut fs,
            &mut bucket,
            &task(&schedule, 5, at(600)),
            &mut fence,
        )
        .unwrap();
    assert_eq!((report.merged, report.pruned), (3, 6));
    assert_eq!(bucket.data[&format!("{NS}/current")], GEN.as_bytes());
    assert_eq!(fence.0, 2, "before current, and again after the merges");
}
/// Een store die zich bij de generaties vreemd gedraagt.
enum Mode {
    /// De listing van deze generatie mislukt zoveel keer met een transportfout.
    Transport(&'static str, usize),
    /// De generatielijst is leeg en zegt dat er meer is.
    EmptyMore,
    /// De generatielijst begint elke keer vooraan (`start-after` genegeerd).
    IgnoresAfter,
}
struct Odd(Bucket, Mode);
impl object::Store for Odd {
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
    ) -> Result<object::Batch, object::StoreError> {
        if let Mode::Transport(generation, left) = &mut self.1
            && prefix.contains(*generation)
            && *left > 0
        {
            *left -= 1;
            self.0.calls += 1;
            return Err(object::StoreError::Transport);
        }
        self.0.list_batch(prefix, limit)
    }
    fn directories_after(
        &mut self,
        prefix: &str,
        after: &str,
        limit: usize,
    ) -> Result<(Vec<String>, bool), object::StoreError> {
        match self.1 {
            Mode::EmptyMore => {
                self.0.calls += 1;
                Ok((Vec::new(), true))
            }
            Mode::IgnoresAfter => object::whole_directories_after(&mut self.0, prefix, "", limit),
            Mode::Transport(..) => {
                object::whole_directories_after(&mut self.0, prefix, after, limit)
            }
        }
    }
    fn requests(&self) -> Option<u64> {
        None
    }
}
/// Een quiet generatie (alleen haar snapshot) met `n` verlopen generaties
/// van juli ernaast.
fn expired(n: u32) -> (Fs, Bucket) {
    let mut bucket = Bucket::default();
    bucket
        .data
        .insert(format!("{NS}/current"), GEN.as_bytes().to_vec());
    manifest(&mut bucket, 1, at(0), 512, &[(1, &[1; 512])]);
    for i in 0..n {
        old_objects(
            &mut bucket,
            &format!("202607{:02}T000000Z-old", 1 + i),
            true,
        );
    }
    (Fs::default(), bucket)
}
/// Derde review van 4.0.3 (13-12-2026): één transportfout zette de opruiming
/// een dag stil en begon haar opnieuw. Zij gaat de volgende ronde verder
/// waar zij was; alleen een fout die niet vanzelf overgaat, wacht een dag.
#[test]
fn a_transport_error_does_not_stop_the_sweep_for_a_day() {
    let schedule = schedule();
    let (mut fs, bucket) = expired(20);
    let mut store = Odd(bucket, Mode::Transport("20260711T", 1));
    let mut known = Known::new(GEN).unwrap();
    assert_eq!(
        known.round(
            &mut fs,
            &mut store,
            &task(&schedule, 1, at(600)),
            &mut Open(0)
        ),
        Err(Error::Object(object::StoreError::Transport))
    );
    // Ten generations are gone (and the snapshot of the eleventh); the
    // next round goes on with the eleventh.
    assert_eq!(store.0.deleted.len(), 31);
    assert!(known.wants(&schedule, at(660)).unwrap());
    let before = store.0.listed.len();
    known
        .round(
            &mut fs,
            &mut store,
            &task(&schedule, 1, at(660)),
            &mut Open(0),
        )
        .unwrap();
    assert!(!store.0.data.keys().any(|k| k.contains("-old/")));
    assert!(
        !store.0.listed[before..]
            .iter()
            .any(|p| p.contains("20260701T")),
        "started over"
    );
}
/// Een generatielijst die leeg is en zegt dat er meer is, is een fout en
/// geen ronde die haar budget opmaakt; een lijst die niet voorbij haar
/// `start-after` komt, is een luide fout met de reden, niet stil "klaar".
#[test]
fn a_generation_listing_that_does_not_advance_is_an_error() {
    let schedule = schedule();
    let (mut fs, bucket) = expired(3);
    let mut store = Odd(bucket, Mode::EmptyMore);
    let mut known = Known::new(GEN).unwrap();
    assert_eq!(
        known.round(
            &mut fs,
            &mut store,
            &task(&schedule, 1, at(600)),
            &mut Open(0)
        ),
        Err(Error::Object(object::StoreError::Transport))
    );
    assert!(store.0.calls <= 6, "{} calls", store.0.calls);
    assert!(
        known
            .failed()
            .starts_with("maintain-generations:directories_after:")
    );

    // 1,500 directories that are no generation of ours, none to delete:
    // the second page would be the first again.
    let mut bucket = Bucket::default();
    bucket
        .data
        .insert(format!("{NS}/current"), GEN.as_bytes().to_vec());
    manifest(&mut bucket, 1, at(0), 512, &[(1, &[1; 512])]);
    for n in 0..1500 {
        bucket
            .data
            .insert(format!("{NS}/generations/other-{n:04}/x"), vec![1]);
    }
    let mut store = Odd(bucket, Mode::IgnoresAfter);
    let mut known = Known::new(GEN).unwrap();
    let mut out = Ok((Report::default(), 0));
    for minute in 0..40 {
        out = known.round(
            &mut fs,
            &mut store,
            &task(&schedule, 1, at(600 + 60 * minute)),
            &mut Open(0),
        );
        if out.is_err() {
            break;
        }
    }
    assert_eq!(out, Err(Error::Object(object::StoreError::Limit)));
    assert!(
        known
            .failed()
            .ends_with(":the_listing_did_not_advance_past_its_start-after"),
        "{}",
        known.failed()
    );
    assert!(store.0.deleted.is_empty());
}
/// De controle op een ontbrekende snapshot kwam nooit voorbij de 64 oudste
/// generaties binnen de bewaartermijn. Zij gaat elke dag verder na de
/// jongste die er een had: een afgebroken poging achteraan gaat ook weg.
#[test]
fn the_snapshot_check_moves_on_day_after_day() {
    let schedule = schedule();
    let mut bucket = Bucket::default();
    bucket
        .data
        .insert(format!("{NS}/current"), GEN.as_bytes().to_vec());
    manifest(&mut bucket, 1, at(0), 512, &[(1, &[1; 512])]);
    let id = |n: u32| format!("202609{:02}T{:02}0000Z-kept", 10 + n / 20, n % 20);
    for n in 0..200 {
        old_objects(&mut bucket, &id(n), n != 150);
    }
    let orphan = format!("{NS}/generations/{}/data/part", id(150));
    let mut fs = Fs::default();
    let mut known = Known::new(GEN).unwrap();
    let mut day = 0;
    while bucket.data.contains_key(&orphan) {
        let before = bucket.calls;
        for minute in 0..5 {
            known
                .round(
                    &mut fs,
                    &mut bucket,
                    &task(&schedule, 1, at(600 + 86_400 * day + 60 * minute)),
                    &mut Open(0),
                )
                .unwrap();
        }
        assert!(
            bucket.calls - before <= 80,
            "day {day}: {} calls",
            bucket.calls - before
        );
        day += 1;
        assert!(day <= 4, "the check never reached the orphan");
    }
    assert_eq!(bucket.deleted.len(), 2);
}
/// Een afgebroken poging die meer objecten heeft dan een ronde mag
/// verwijderen, wordt de volgende ronde opnieuw getoetst en verder
/// opgeruimd: alleen een generatie met snapshot is af voor de controle.
#[test]
fn an_orphan_larger_than_a_round_goes_entirely() {
    let schedule = schedule();
    let mut bucket = Bucket::default();
    bucket
        .data
        .insert(format!("{NS}/current"), GEN.as_bytes().to_vec());
    manifest(&mut bucket, 1, at(0), 512, &[(1, &[1; 512])]);
    old_objects(&mut bucket, "20260909T000000Z-kept", true);
    let orphan = replication::generation_prefix(NS, "20260910T000000Z-orphan").unwrap();
    for n in 0..300 {
        bucket.data.insert(format!("{orphan}data/{n:04}"), vec![1]);
    }
    old_objects(&mut bucket, "20260911T000000Z-kept", true);
    let mut fs = Fs::default();
    let mut known = Known::new(GEN).unwrap();
    for minute in 0..6 {
        known
            .round(
                &mut fs,
                &mut bucket,
                &task(&schedule, 1, at(600 + 60 * minute)),
                &mut Open(0),
            )
            .unwrap();
    }
    assert!(!bucket.data.keys().any(|k| k.starts_with(&orphan)));
    assert_eq!(bucket.deleted.len(), 300);
}
