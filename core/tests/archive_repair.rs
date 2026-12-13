//! Een geldige maar teruggevallen remote tip mag nooit als actuele backup gelden.
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]
mod support;
use replica_core::{
    Error,
    local::Name,
    maintenance::Schedule,
    object,
    owner::{Config, Replica},
    prepare::Reason,
    replication, restore,
    time::Time,
};
use replica_sqlite::{OpenFlags, Storage};
use support::{Bucket, Fs};

const NS: &str = "replica/test";
fn at(seconds: i64) -> Time {
    Time::unix(1_790_765_296 + seconds, 0).unwrap()
}
fn config() -> Config {
    let mut c = Config::new(NS, &"1".repeat(64), Name::new("db").unwrap(), 100).unwrap();
    c.interval = 1;
    c.schedule = Schedule::parse("1m:1m,2m:2m").unwrap();
    c
}
fn write(r: &mut Replica, fs: &mut Fs, offset: u64, bytes: &[u8]) {
    let mut v = r.vfs(fs).unwrap();
    let id = v.open(c"db", OpenFlags(0x106)).unwrap();
    v.write(id, offset, bytes).unwrap();
    v.sync(id, 3).unwrap();
    v.close(id).unwrap();
}
fn repair_missing_metadata(compacted: bool, current: bool) {
    for restart in [false, true] {
        let mut fs = Fs::default();
        let mut store = Bucket::default();
        let mut r = Replica::prepare(
            &mut fs,
            &mut store,
            support::writer(),
            config(),
            at(0),
            |_, _| Ok(()),
        )
        .unwrap();
        let mut header = vec![0; 1024];
        header[..16].copy_from_slice(b"SQLite format 3\0");
        header[16..18].copy_from_slice(&512u16.to_be_bytes());
        write(&mut r, &mut fs, 0, &header);
        support::sync(&mut r, &mut fs, &mut store, at(1)).unwrap();
        write(&mut r, &mut fs, 512, &[9; 512]);
        support::sync(&mut r, &mut fs, &mut store, at(2)).unwrap();
        if compacted {
            support::sync(&mut r, &mut fs, &mut store, at(600)).unwrap();
            assert!(!store.data.keys().any(|key| key.contains("/L0/")));
        }
        let old = r.try_marker().unwrap().generation.clone();
        let prefix = replication::generation_prefix(NS, &old).unwrap();
        let key = if current {
            format!("{NS}/current")
        } else {
            store
                .data
                .keys()
                .find(|key| {
                    key.starts_with(&prefix)
                        && if compacted {
                            key.contains("/L2/") && key.ends_with("/complete")
                        } else {
                            key.contains("/L0/")
                        }
                })
                .unwrap()
                .clone()
        };
        store.data.remove(&key).unwrap();
        if restart {
            fs = fs.cold();
            r = Replica::prepare(
                &mut fs,
                &mut store,
                support::writer(),
                config(),
                at(4300),
                |_, _| panic!("the proven local database must stay authoritative"),
            )
            .unwrap();
            assert_eq!(r.status().reason, Reason::Repair);
            assert!(!r.try_marker().unwrap().complete);
        } else {
            // Een draaiende eigenaar ziet het bij zijn eerstvolgende controle
            // van current, de snapshot en de tip: de tweede van zijn leven
            // komt na twee minuten (hier op t=600 al geweest als er
            // samengevoegd is), daarna elk uur.
            let seen = if compacted {
                assert!(support::sync(&mut r, &mut fs, &mut store, at(720)).is_ok());
                4300
            } else {
                720
            };
            assert!(matches!(
                support::sync(&mut r, &mut fs, &mut store, at(seen)),
                Err(Error::Gap | Error::Corrupt)
            ));
            assert_eq!(r.status().reason, Reason::Repair);
            assert!(!r.try_marker().unwrap().complete);
        }
        support::sync(&mut r, &mut fs, &mut store, at(4301)).unwrap();
        assert_ne!(r.try_marker().unwrap().generation, old);
        assert!(r.try_marker().unwrap().complete && r.try_marker().unwrap().clean);
        assert_eq!(
            store.data[&format!("{NS}/current")],
            r.try_marker().unwrap().generation.as_bytes()
        );
        let generation = r.try_marker().unwrap().generation.clone();
        let restored = stored(&mut store, &generation);
        assert_eq!(restored, fs.cold().data("db").unwrap());
        assert_eq!(&restored[512..], &[9; 512]);
    }
}
/// Wat een herstel van `generation` uit de store geeft.
fn stored(store: &mut Bucket, generation: &str) -> Vec<u8> {
    let prefix = replication::generation_prefix(NS, generation).unwrap();
    let layout = object::layout(store, &prefix).unwrap();
    let mut restored = Fs::default();
    restore::stage(
        &mut restored,
        store,
        &layout,
        None,
        Name::new("copy").unwrap(),
        100,
    )
    .unwrap()
    .verify(&mut restored, |_, _| Ok(()))
    .unwrap()
    .publish(&mut restored, generation)
    .unwrap();
    restored.cold().data("copy").unwrap().to_vec()
}
#[test]
fn missing_last_raw_manifest_triggers_a_new_snapshot() {
    repair_missing_metadata(false, false);
}
#[test]
fn missing_last_compacted_manifest_triggers_a_new_snapshot() {
    repair_missing_metadata(true, false);
}
#[test]
fn missing_current_is_repaired_from_the_proven_local_database() {
    repair_missing_metadata(false, true);
}

#[test]
fn an_unknown_repair_snapshot_commit_can_retry_while_current_still_points_to_ours() {
    for damaged in [false, true] {
        for accepted in [false, true] {
            let mut fs = Fs::default();
            let mut store = Bucket::default();
            let mut r = Replica::prepare(
                &mut fs,
                &mut store,
                support::writer(),
                config(),
                at(0),
                |_, _| Ok(()),
            )
            .unwrap();
            let mut header = vec![0; 1024];
            header[..16].copy_from_slice(b"SQLite format 3\0");
            header[16..18].copy_from_slice(&512u16.to_be_bytes());
            write(&mut r, &mut fs, 0, &header);
            support::sync(&mut r, &mut fs, &mut store, at(1)).unwrap();
            let old = r.try_marker().unwrap().generation.clone();
            if damaged {
                let prefix = replication::generation_prefix(NS, &old).unwrap();
                store
                    .data
                    .insert(format!("{prefix}snapshot"), b"broken".to_vec());
                assert!(matches!(
                    support::sync(&mut r, &mut fs, &mut store, at(3700)),
                    Err(Error::Corrupt)
                ));
            } else {
                // Een ongetrackte counter vraagt een nieuwe snapshot, maar de
                // gezonde remote generatie mag geen fallback voor deze writes zijn.
                let id = fs.open(c"db", OpenFlags(2)).unwrap();
                fs.write(id, 24, &99u32.to_be_bytes()).unwrap();
                fs.sync(id, 3).unwrap();
                fs.close(id).unwrap();
                assert!(matches!(
                    support::sync(&mut r, &mut fs, &mut store, at(3700)),
                    Err(Error::ForeignWrite)
                ));
            }
            store.fail_put_match = Some("snapshot".into());
            store.fail_before_put = !accepted;
            store.get_error = Some(replica_core::object::StoreError::Transport);
            assert!(support::sync(&mut r, &mut fs, &mut store, at(3701)).is_err());
            assert_eq!(r.try_marker().unwrap().uncertain, 1);
            // The last confirmed publication stays as the base (v4 fix): a
            // life that does not follow this one still sees whose tip it is.
            assert_eq!(
                r.try_marker()
                    .unwrap()
                    .previous
                    .first()
                    .map(|m| m.generation.clone()),
                Some(old.clone())
            );
            assert_eq!(store.data[&format!("{NS}/current")], old.as_bytes());
            store.fail_put_match = None;
            store.fail_before_put = false;
            store.get_error = None;
            support::sync(&mut r, &mut fs, &mut store, at(3702)).unwrap();
            assert!(r.try_marker().unwrap().complete && r.try_marker().unwrap().clean);
            assert_eq!(r.try_marker().unwrap().uncertain, 0);
            assert_ne!(r.try_marker().unwrap().generation, old);
        }
    }
}

/// Productie, 10 tot 12 december 2026: één kleine database kreeg elke halve
/// minuut een nieuwe generatie met een volledige snapshot, ruim 2.500 per
/// dag. Wat een publicatie ook ongeldig maakt (hier: elke minuut een write
/// buiten de VFS), een verse snapshot daarna komt op zijn vroegst een
/// kwartier na het begin van de generatie die hij vervangt: hoogstens vier
/// per uur, en de host hoort één keer per wachttijd hoe lang het duurt.
#[test]
fn a_fault_that_invalidates_every_publication_makes_four_generations_an_hour() {
    let mut fs = Fs::default();
    let mut store = Bucket::default();
    let mut c = config();
    assert_eq!(c.snapshot_wait, 900, "the default: KAM, new generation");
    c.interval = 15;
    let mut r = Replica::prepare(&mut fs, &mut store, support::writer(), c, at(0), |_, _| {
        Ok(())
    })
    .unwrap();
    let mut header = vec![0; 1024];
    header[..16].copy_from_slice(b"SQLite format 3\0");
    header[16..18].copy_from_slice(&512u16.to_be_bytes());
    write(&mut r, &mut fs, 0, &header);
    support::sync(&mut r, &mut fs, &mut store, at(1)).unwrap();
    let mut generations = vec![r.try_marker().unwrap().generation.clone()];
    let (mut refused, mut told) = (0, 0);
    for step in 1..=480_u32 {
        // Every quarter of a minute a turn; every minute the fault.
        let t = 15 * i64::from(step);
        if step % 4 == 0 {
            let id = fs.open(c"db", OpenFlags(2)).unwrap();
            fs.write(id, 24, &(1000 + step).to_be_bytes()).unwrap();
            fs.sync(id, 3).unwrap();
            fs.close(id).unwrap();
        }
        let out = support::sync(&mut r, &mut fs, &mut store, at(t));
        if out.is_err() {
            refused += 1;
        }
        told += usize::from(r.snapshot_held().is_some());
        let generation = r.try_marker().unwrap().generation.clone();
        if !generation.is_empty() && generations.last() != Some(&generation) {
            generations.push(generation);
        }
    }
    // Two hours: the first generation and at most one more per quarter.
    assert!(
        (3..=9).contains(&generations.len()),
        "{} generations",
        generations.len()
    );
    assert!(refused >= generations.len() - 1, "{refused} refused");
    assert_eq!(told, generations.len() - 1, "one line per wait");
    // The generations are swept once a day per database, not once per
    // generation: nine generations, one listing of them.
    let sweeps = store
        .listed
        .iter()
        .filter(|prefix| prefix.ends_with("/generations/"))
        .count();
    assert_eq!(sweeps, 1);
    // The last one is whole: a restore gives the local database.
    support::sync(&mut r, &mut fs, &mut store, at(15 * 481 + 900)).ok();
    support::sync(&mut r, &mut fs, &mut store, at(15 * 482 + 900)).unwrap();
    let generation = r.try_marker().unwrap().generation.clone();
    assert_eq!(
        stored(&mut store, &generation),
        fs.cold().data("db").unwrap()
    );
}

/// Derde review van 4.0.3 (13-12-2026): een snapshot die wacht, is geen
/// geslaagde beurt (de status loopt niet door), en de capture van een flush
/// wacht niet: wat een nette sluiting niet publiceert, heeft een andere node
/// niet.
#[test]
fn a_held_snapshot_is_not_a_synced_turn_and_a_flush_does_not_wait() {
    let mut fs = Fs::default();
    let mut store = Bucket::default();
    let mut r = Replica::prepare(
        &mut fs,
        &mut store,
        support::writer(),
        config(),
        at(0),
        |_, _| Ok(()),
    )
    .unwrap();
    let mut header = vec![0; 1024];
    header[..16].copy_from_slice(b"SQLite format 3\0");
    header[16..18].copy_from_slice(&512u16.to_be_bytes());
    write(&mut r, &mut fs, 0, &header);
    support::sync(&mut r, &mut fs, &mut store, at(1)).unwrap();
    let old = r.try_marker().unwrap().generation.clone();
    let id = fs.open(c"db", OpenFlags(2)).unwrap();
    fs.write(id, 24, &99u32.to_be_bytes()).unwrap();
    fs.sync(id, 3).unwrap();
    fs.close(id).unwrap();
    assert_eq!(
        support::sync(&mut r, &mut fs, &mut store, at(60)).err(),
        Some(Error::ForeignWrite)
    );
    let synced = r.status().synced;
    for t in [61, 120, 300] {
        assert!(r.capture(&mut fs, at(t)).unwrap().is_none(), "held at {t}");
        assert_eq!(r.status().synced, synced, "not a synced turn");
        assert!(r.has_changes());
    }
    assert_eq!(r.snapshot_held(), Some(900 - 300));
    assert_eq!(r.snapshot_held(), None, "told once");
    let publication = r
        .capture_closing(&mut fs, at(301))
        .unwrap()
        .expect("a flush takes the snapshot");
    let sent = publication.send(&mut fs, &mut store);
    assert!(
        r.acknowledge(&mut fs, publication, sent, at(301))
            .unwrap()
            .published
    );
    let new = r.try_marker().unwrap().generation.clone();
    assert_ne!(new, old);
    assert_eq!(stored(&mut store, &new), fs.cold().data("db").unwrap());
    // A wait of more than a day is refused.
    let mut c = config();
    c.snapshot_wait = 86_401;
    let refused = Replica::prepare(
        &mut Fs::default(),
        &mut Bucket::default(),
        support::writer(),
        c,
        at(0),
        |_, _| Ok(()),
    );
    assert_eq!(refused.err(), Some(Error::State));
}
/// Bewezen schade in de store wacht één keer niet (zonder nieuwe snapshot is
/// er geen heel herstelpunt); een herhaling binnen de wachttijd wacht wel,
/// gerekend vanaf het begin van de generatie die zij vervangt.
#[test]
fn proven_damage_skips_the_wait_once() {
    let mut fs = Fs::default();
    let mut store = Bucket::default();
    let mut r = Replica::prepare(
        &mut fs,
        &mut store,
        support::writer(),
        config(),
        at(0),
        |_, _| Ok(()),
    )
    .unwrap();
    let mut header = vec![0; 1024];
    header[..16].copy_from_slice(b"SQLite format 3\0");
    header[16..18].copy_from_slice(&512u16.to_be_bytes());
    write(&mut r, &mut fs, 0, &header);
    support::sync(&mut r, &mut fs, &mut store, at(1)).unwrap();
    let first = r.try_marker().unwrap().generation.clone();
    let damage = |store: &mut Bucket, generation: &str| {
        let prefix = replication::generation_prefix(NS, generation).unwrap();
        store
            .data
            .insert(format!("{prefix}snapshot"), b"broken".to_vec());
    };
    // The audit two minutes into this life finds the snapshot broken.
    damage(&mut store, &first);
    assert_eq!(
        support::sync(&mut r, &mut fs, &mut store, at(130)).err(),
        Some(Error::Corrupt)
    );
    support::sync(&mut r, &mut fs, &mut store, at(131)).unwrap();
    let second = r.try_marker().unwrap().generation.clone();
    assert!(
        second != first && r.try_marker().unwrap().complete,
        "at once"
    );
    // The new generation breaks too, two minutes later (the round after a
    // failed one waits that long): this one waits, until a quarter after
    // the start of the second.
    damage(&mut store, &second);
    assert_eq!(
        support::sync(&mut r, &mut fs, &mut store, at(260)).err(),
        Some(Error::Corrupt)
    );
    for t in [261, 600, 1000] {
        support::sync(&mut r, &mut fs, &mut store, at(t)).unwrap();
        assert!(r.try_marker().unwrap().generation.is_empty(), "held at {t}");
    }
    support::sync(&mut r, &mut fs, &mut store, at(131 + 900)).unwrap();
    assert!(r.try_marker().unwrap().complete);
}
