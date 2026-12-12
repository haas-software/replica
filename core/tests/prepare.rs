//! De vijf open-regels van `prepare::reconcile` op formaatniveau: wat de store
//! van een andere schrijver heeft, wordt nooit vervangen; geen uitkomst houdt
//! een database dicht.
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]
mod support;
use replica_core::{
    Error,
    local::{self, Name},
    manifest::{Manifest, Part},
    marker::{self, LocalMarker, Marker},
    object::{self, StoreError},
    owner::{Config, Replica},
    prepare::{self, Options, Reason},
    replication, restore, segment,
    time::Time,
    tracking::Tracking,
};
use replica_sqlite::{OpenFlags, Storage};
use support::{Bucket, Fs};
const NS: &str = "replica/test";
const OLD: &str = "20260930T123456Z-old";
const NEW: &str = "20260930T143456Z-new";
fn at(n: i64) -> Time {
    Time::unix(1_790_765_296 + n, 0).unwrap()
}
fn destination() -> String {
    marker::destination("e", "b", "replica", "test").unwrap()
}
fn options(destination: &str, adopt_local: bool) -> Options<'_> {
    Options {
        namespace: NS,
        destination,
        path: Name::new("db").unwrap(),
        page_limit: 100,
        now: at(20),
        adopt_local,
    }
}
fn header() -> [u8; 512] {
    let mut h = [1; 512];
    h[..16].copy_from_slice(b"SQLite format 3\0");
    h[16..18].copy_from_slice(&512u16.to_be_bytes());
    h
}
fn remote(store: &mut Bucket, generation: &str, seq: u64, value: u8) {
    remote_by(store, generation, seq, value, 0);
}
/// Als [`remote`], door de schrijver met fencing-token `lease`.
fn remote_by(store: &mut Bucket, generation: &str, seq: u64, value: u8, lease: u64) {
    let prefix = replication::generation_prefix(NS, generation).unwrap();
    let h = header();
    let page = [value; 512];
    let pages = if seq == 1 {
        vec![(1, h.as_slice()), (2, page.as_slice())]
    } else {
        vec![(2, page.as_slice())]
    };
    let bytes = segment::encode(512, 1024, &pages).unwrap();
    let key = format!("{prefix}data/{seq}");
    let part = Part {
        key: key.clone(),
        size: bytes.len() as u64,
        hash: leancrypto::sha256::Sha256::digest(&bytes),
    };
    store.data.insert(key, bytes);
    let manifest = Manifest {
        min_size: 1024,
        first: seq,
        sequence: seq,
        at: at(seq as i64),
        level: 0,
        start: Time::ZERO,
        end: Time::ZERO,
        parts: vec![part],
        lease,
    };
    let key = if seq == 1 {
        format!("{prefix}snapshot")
    } else {
        replication::raw_key(&prefix, seq, manifest.at).unwrap()
    };
    store.data.insert(key, manifest.encode(&prefix).unwrap());
    store
        .data
        .insert(format!("{NS}/current"), generation.as_bytes().to_vec());
}
fn local(fs: &mut Fs, clean: bool) -> (LocalMarker, Tracking) {
    local::write(
        fs,
        &Name::new("db").unwrap(),
        &[header().to_vec(), vec![2; 512]].concat(),
    )
    .unwrap();
    let mut marker = Marker::new(&destination(), OLD, at(0)).unwrap();
    marker.page_size = 512;
    marker.sequence = 1;
    marker.size = 1024;
    marker.at = at(1);
    marker.complete = true;
    marker.clean = clean;
    let mut marker = LocalMarker::new(Name::new("db").unwrap(), marker).unwrap();
    marker.save(fs).unwrap();
    let mut tracking = Tracking::new(Name::new("db").unwrap(), 100).unwrap();
    tracking.reset_confirmed(fs, OLD, 1, 512).unwrap();
    (marker, tracking)
}
fn write(fs: &mut Fs, marker: &mut LocalMarker, tracking: &mut Tracking, value: u8) {
    let mut v = tracking.wrap(fs, marker);
    let id = v.open(c"db", OpenFlags(2)).unwrap();
    v.write(id, 512, &[value; 512]).unwrap();
    v.sync(id, 3).unwrap();
    v.close(id).unwrap();
}
/// De eigenaar op een lokaal bestand dat al met de store vergeleken is
/// ([`prepare::reconcile`]), onder een lease met token `lease`.
fn owner(fs: &mut Fs, lease: u64) -> Replica {
    let mut config = Config::new(NS, &destination(), Name::new("db").unwrap(), 100).unwrap();
    config.segment_bytes = 65536;
    Replica::open_local(fs, support::writer_with(lease), config, at(21))
        .unwrap()
        .unwrap()
}
/// Een write van pagina 2 door de VFS van de eigenaar.
fn owner_write(r: &Replica, fs: &mut Fs, value: u8) {
    let mut v = r.vfs(fs).unwrap();
    let id = v.open(c"db", OpenFlags(2)).unwrap();
    v.write(id, 512, &[value; 512]).unwrap();
    v.sync(id, 3).unwrap();
    v.close(id).unwrap();
}
/// Wat de store nu heeft, als bewijs dat een open er niets aan veranderde.
fn third(bucket: &mut Bucket, generation: &str) -> Vec<u8> {
    let prefix = replication::generation_prefix(NS, generation).unwrap();
    let layout = object::layout(bucket, &prefix).unwrap();
    let mut restored = Fs::default();
    restore::stage(
        &mut restored,
        bucket,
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
fn rule_1_nothing_local_bootstraps_only_when_the_store_has_no_current() {
    let mut fs = Fs::default();
    let mut bucket = Bucket::default();
    let result = prepare::reconcile(
        &mut fs,
        &mut bucket,
        options(&destination(), false),
        |_, _| panic!("bootstrap cannot restore"),
    )
    .unwrap();
    assert_eq!(result.reason, Reason::Bootstrap);
    assert!(!result.marker.value.complete);
    assert!(fs.data("db").is_none());
    // Losse objecten zonder `current` (een eerste snapshot die nooit afkwam)
    // zijn geen herstelpunt: v4 begint, waar v3 `Unproven` gaf en dicht bleef.
    let mut fs = Fs::default();
    let stray = format!("{NS}/generations/old/data/part");
    bucket.data.insert(stray.clone(), vec![1]);
    let result = prepare::reconcile(
        &mut fs,
        &mut bucket,
        options(&destination(), false),
        |_, _| panic!("niets om te herstellen"),
    )
    .unwrap();
    assert_eq!(result.reason, Reason::Bootstrap);
    assert!(fs.data("db").is_none());
    assert_eq!(bucket.data.len(), 1, "de open schrijft niets in de store");
    assert!(bucket.data.contains_key(&stray));
    // Met een `current`: herstellen.
    let mut fs = Fs::default();
    remote(&mut bucket, OLD, 1, 2);
    let result = prepare::reconcile(
        &mut fs,
        &mut bucket,
        options(&destination(), false),
        |_, _| Ok(()),
    )
    .unwrap();
    assert_eq!(result.reason, Reason::Restored);
    assert_eq!(&fs.cold().data("db").unwrap()[512..], &[2; 512]);
}
#[test]
fn rule_1_a_local_file_without_marker_is_replaced_unless_adopted() {
    // v3 gaf `Unproven` en bleef dicht; v4: zonder marker weet de lokale kopie
    // niets van de store, dus de store wint. Alleen een expliciete adoptie
    // (migratie) maakt van het lokale bestand de bron.
    let mut bucket = Bucket::default();
    remote(&mut bucket, OLD, 1, 2);
    let objects = bucket.data.clone();
    let mut fs = Fs::default();
    local::write(&mut fs, &Name::new("db").unwrap(), b"local truth").unwrap();
    let prepared = prepare::reconcile(
        &mut fs,
        &mut bucket,
        options(&destination(), true),
        |_, _| panic!("adoptie herstelt niet"),
    )
    .unwrap();
    assert_eq!(prepared.reason, Reason::Bootstrap);
    assert_eq!(fs.data("db").unwrap(), b"local truth");
    assert_eq!(bucket.data, objects);
    let mut fs = Fs::default();
    local::write(&mut fs, &Name::new("db").unwrap(), b"local truth").unwrap();
    let prepared = prepare::reconcile(
        &mut fs,
        &mut bucket,
        options(&destination(), false),
        |_, _| Ok(()),
    )
    .unwrap();
    assert_eq!(prepared.reason, Reason::Restored);
    assert_eq!(
        (
            prepared.marker.value.generation.as_str(),
            prepared.marker.value.sequence
        ),
        (OLD, 1)
    );
    assert_eq!(&fs.cold().data("db").unwrap()[512..], &[2; 512]);
    assert_eq!(bucket.data, objects, "de store onaangeroerd");
}
#[test]
fn rule_5_another_generation_in_the_store_wins_also_over_unpublished_pages() {
    // v3 herstelde alleen over een schone kopie en gaf anders `Unproven`.
    for dirty in [false, true] {
        let mut fs = Fs::default();
        let (mut marker, mut tracking) = local(&mut fs, !dirty);
        if dirty {
            write(&mut fs, &mut marker, &mut tracking, 8);
        }
        let mut bucket = Bucket::default();
        remote(&mut bucket, NEW, 1, 9);
        let objects = bucket.data.clone();
        let mut verified = false;
        let mut cold = fs.cold();
        let prepared = prepare::reconcile(
            &mut cold,
            &mut bucket,
            options(&destination(), false),
            |b, name| {
                let bytes = local::read(b, name, 1024)?;
                assert_eq!(&bytes[512..], &[9; 512]);
                verified = true;
                Ok(())
            },
        )
        .unwrap();
        assert_eq!(prepared.reason, Reason::Restored);
        assert_eq!(prepared.marker.value.generation, NEW);
        assert!(prepared.marker.value.complete && prepared.marker.value.clean);
        assert!(prepared.tracking.pending().unwrap().is_empty());
        assert!(verified);
        assert_eq!(&cold.cold().data("db").unwrap()[512..], &[9; 512]);
        assert_eq!(bucket.data, objects, "de store onaangeroerd");
    }
}
#[test]
fn rules_2_and_3_with_a_broken_dirty_log_give_a_new_snapshot_from_the_local_database() {
    for (remote_ahead, broken_log) in [(true, false), (true, true), (false, true)] {
        let mut fs = Fs::default();
        let (mut marker, mut tracking) = local(&mut fs, true);
        write(&mut fs, &mut marker, &mut tracking, 9);
        write(&mut fs, &mut marker, &mut tracking, 8);
        if broken_log {
            for suffix in [".replica-dirty-a", ".replica-dirty-b"] {
                local::write(
                    &mut fs,
                    &Name::new("db").unwrap().suffix(suffix).unwrap(),
                    b"broken",
                )
                .unwrap();
            }
        }
        let mut bucket = Bucket::default();
        remote(&mut bucket, OLD, 1, 2);
        if remote_ahead {
            // Ons eigen manifest landde, de marker bleef onzeker (een
            // crash midden in de publicatie): het draagt ons token.
            marker.value.uncertain = 2;
            marker.value.uncertain_lease = 7;
            marker.save(&mut fs).unwrap();
            remote_by(&mut bucket, OLD, 2, 9, 7);
        }
        let mut cold = fs.cold();
        let prepared = prepare::reconcile(
            &mut cold,
            &mut bucket,
            options(&destination(), false),
            |_, _| panic!("must continue local lineage"),
        )
        .unwrap();
        assert_eq!(prepared.marker.value.uncertain, 0);
        if broken_log {
            // Zonder betrouwbaar log is niet te zeggen wat veranderde.
            assert_eq!(prepared.reason, Reason::NewSnapshot);
            assert!(!prepared.marker.value.complete);
            // De laatste bevestigde publicatie blijft de basis (v4-fix).
            assert_eq!(prepared.marker.value.previous.len(), 1);
            assert_eq!(prepared.marker.value.previous[0].generation, OLD);
        } else {
            // Regel 3: bevestigd; de dirty set blijft als veilige superset.
            assert_eq!(prepared.reason, Reason::Continued);
            assert!(prepared.marker.value.complete && !prepared.marker.value.clean);
            assert_eq!(
                (prepared.marker.value.sequence, prepared.marker.value.lease),
                (2, 7)
            );
            assert_eq!(prepared.tracking.pending().unwrap(), [2]);
        }
        assert_eq!(&cold.data("db").unwrap()[512..], &[8; 512]);
        // De eigenaar gaat verder op wat het openen achterliet, met ons token.
        drop(prepared);
        let mut r = owner(&mut cold, 7);
        owner_write(&r, &mut cold, 7);
        let source = cold.cold().data("db").unwrap().to_vec();
        assert!(
            support::publish(&mut r, &mut cold, &mut bucket, at(22))
                .unwrap()
                .unwrap()
                .published
        );
        let generation = {
            let marker = r.try_marker().unwrap();
            assert!(marker.complete && marker.clean);
            marker.generation.clone()
        };
        assert_eq!(cold.cold().data("db").unwrap(), source);
        assert_eq!(third(&mut bucket, &generation), source);
    }
}
#[test]
fn rule_2_an_interrupted_snapshot_keeps_the_local_database_while_the_tip_is_ours() {
    // Een nieuwe snapshot (kapot log) die niet afkwam, en dan een open zonder
    // aansluiting (een ander had de lease, maar schreef niets): `current`
    // wijst nog naar OLD en de tip daar is onze laatste bevestigde
    // publicatie. De lokale database blijft de waarheid en de snapshot begint
    // opnieuw. Vóór de v4-fix verloor de nieuwe marker die basis: de store
    // won dan en de lokale writes vervielen, hoewel niemand anders schreef
    // (12-12-2026, review van v4, dezelfde fout als bij een invalidatie).
    for accepted in [false, true] {
        let mut fs = Fs::default();
        let (mut marker, mut tracking) = local(&mut fs, true);
        write(&mut fs, &mut marker, &mut tracking, 9);
        for suffix in [".replica-dirty-a", ".replica-dirty-b"] {
            local::write(
                &mut fs,
                &Name::new("db").unwrap().suffix(suffix).unwrap(),
                b"broken",
            )
            .unwrap();
        }
        let mut bucket = Bucket::default();
        remote(&mut bucket, OLD, 1, 2);
        let mut cold = fs.cold();
        let prepared = prepare::reconcile(
            &mut cold,
            &mut bucket,
            options(&destination(), false),
            |_, _| panic!("regel 2"),
        )
        .unwrap();
        assert_eq!(prepared.reason, Reason::NewSnapshot);
        drop(prepared);
        bucket.fail_put_match = Some("snapshot".into());
        bucket.fail_before_put = !accepted;
        bucket.get_error = Some(StoreError::Transport);
        let mut r = owner(&mut cold, 1);
        assert!(support::publish(&mut r, &mut cold, &mut bucket, at(21)).is_err());
        assert_eq!(r.try_marker().unwrap().uncertain, 1);
        drop(r);
        bucket.fail_put_match = None;
        bucket.get_error = None;
        let objects = bucket.data.clone();
        let (result, verified, cold) = reopen(&cold, &mut bucket);
        assert_eq!(result, Ok(Reason::NewSnapshot));
        assert!(!verified, "er is niets hersteld");
        assert_eq!(&cold.cold().data("db").unwrap()[512..], &[9; 512]);
        assert_eq!(bucket.data, objects, "de store onaangeroerd");
        assert_eq!(bucket.data[&format!("{NS}/current")], OLD.as_bytes());
    }
}
#[test]
fn clean_resume_invalidates_marker_before_the_next_write() {
    let mut fs = Fs::default();
    let _ = local(&mut fs, true);
    let mut bucket = Bucket::default();
    remote(&mut bucket, OLD, 1, 2);
    let mut cold = fs.cold();
    let mut prepared = prepare::reconcile(
        &mut cold,
        &mut bucket,
        options(&destination(), false),
        |_, _| Ok(()),
    )
    .unwrap();
    assert_eq!(prepared.reason, Reason::Continued);
    assert!(prepared.marker.value.clean);
    write(&mut cold, &mut prepared.marker, &mut prepared.tracking, 8);
    assert!(
        !LocalMarker::load(&mut cold.cold(), Name::new("db").unwrap())
            .unwrap()
            .value
            .clean
    );
}
#[test]
fn an_interrupted_renewal_starts_a_fresh_snapshot_from_the_local_database() {
    // v3 viel terug op de vorige generatie en ging daar incrementeel door
    // (`Continued`); v4 hervat geen snapshot: een nieuwe, vanaf lokaal. De
    // tip is nog ons bevestigde manifest, dus de lokale writes blijven.
    let mut fs = Fs::default();
    let (mut marker, mut tracking) = local(&mut fs, true);
    replication::renew(&mut fs, &mut marker, at(20)).unwrap();
    write(&mut fs, &mut marker, &mut tracking, 8);
    let mut bucket = Bucket::default();
    remote(&mut bucket, OLD, 1, 2);
    let objects = bucket.data.clone();
    let mut cold = fs.cold();
    let prepared = prepare::reconcile(
        &mut cold,
        &mut bucket,
        options(&destination(), false),
        |_, _| panic!("de tip is ons eigen manifest"),
    )
    .unwrap();
    assert_eq!(prepared.reason, Reason::NewSnapshot);
    assert!(!prepared.marker.value.complete);
    assert_ne!(prepared.marker.value.generation, OLD);
    assert_eq!(&cold.data("db").unwrap()[512..], &[8; 512]);
    assert_eq!(bucket.data, objects, "de open schrijft niets in de store");
}
#[test]
fn rule_4_proven_damage_repairs_from_local_but_transport_never_becomes_bootstrap() {
    let mut fs = Fs::default();
    let _ = local(&mut fs, false);
    let mut bucket = Bucket::default();
    remote(&mut bucket, OLD, 1, 2);
    let prefix = replication::generation_prefix(NS, OLD).unwrap();
    bucket.data.remove(&format!("{prefix}data/1"));
    let prepared = prepare::reconcile(
        &mut fs,
        &mut bucket,
        options(&destination(), false),
        |_, _| panic!("de store is beschadigd"),
    )
    .unwrap();
    assert_eq!(prepared.reason, Reason::Repair);
    assert!(!prepared.marker.value.complete);
    assert_eq!(prepared.marker.value.previous.len(), 1);
    assert_eq!(&fs.data("db").unwrap()[512..], &[2; 512]);
    bucket.get_error = Some(StoreError::Denied);
    let mut empty = Fs::default();
    assert!(matches!(
        prepare::reconcile(
            &mut empty,
            &mut bucket,
            options(&destination(), false),
            |_, _| Ok(())
        ),
        Err(Error::Object(StoreError::Denied))
    ));
    assert!(empty.files.is_empty());
    // Ook met een lokale kopie: een store die niet antwoordt is geen lege store.
    let mut fs = Fs::default();
    let _ = local(&mut fs, false);
    let files = fs.cold().stable;
    bucket.get_error = Some(StoreError::Transport);
    assert!(matches!(
        prepare::reconcile(
            &mut fs,
            &mut bucket,
            options(&destination(), false),
            |_, _| Ok(())
        ),
        Err(Error::Object(StoreError::Transport))
    ));
    assert_eq!(fs.cold().stable, files);
}
#[test]
fn rule_4_a_store_behind_us_in_our_own_generation_is_repaired_from_local() {
    // De marker staat op 3, de store heeft van onze generatie nog 1 en 2
    // (het nieuwste manifest ging verloren): lokaal is de bron.
    let mut fs = Fs::default();
    let (mut marker, _) = published(&mut fs, true, 1);
    marker.value.sequence = 3;
    marker.value.at = at(3);
    marker.save(&mut fs).unwrap();
    let mut tracking = Tracking::new(Name::new("db").unwrap(), 100).unwrap();
    tracking.reset_confirmed(&mut fs, OLD, 3, 512).unwrap();
    let mut bucket = Bucket::default();
    remote_by(&mut bucket, OLD, 1, 2, 1);
    remote_by(&mut bucket, OLD, 2, 9, 1);
    let objects = bucket.data.clone();
    let (result, verified, cold) = reopen(&fs, &mut bucket);
    assert_eq!(result, Ok(Reason::Repair));
    assert!(!verified);
    assert_eq!(&cold.data("db").unwrap()[512..], &[2; 512]);
    assert_eq!(bucket.data, objects);
    let marker = LocalMarker::load(&mut cold.cold(), Name::new("db").unwrap()).unwrap();
    assert!(!marker.value.complete);
    assert_eq!(marker.value.previous[0].generation, OLD);
}
/// Een lokale database op OLD sequence 1, gepubliceerd onder token `lease`.
fn published(fs: &mut Fs, clean: bool, lease: u64) -> (LocalMarker, Tracking) {
    let (mut marker, tracking) = local(fs, clean);
    marker.value.lease = lease;
    marker.save(fs).unwrap();
    (marker, tracking)
}
/// Reconcile op de koude bestanden, met de verificatie als bewijs van een
/// herstel: de reden.
fn reopen(fs: &Fs, bucket: &mut Bucket) -> (Result<Reason, Error>, bool, Fs) {
    let mut cold = fs.cold();
    let mut verified = false;
    let result = prepare::reconcile(&mut cold, bucket, options(&destination(), false), |_, _| {
        verified = true;
        Ok(())
    })
    .map(|p| p.reason);
    (result, verified, cold)
}
#[test]
fn rule_5_the_work_of_another_writer_is_restored_also_over_own_unpublished_work() {
    // A publiceerde sequence 1 onder token 1; B (token 2) publiceerde 2 en 3.
    // v3 opende met eigen ongepubliceerd werk niet (`ForeignAhead`); v4: de
    // store wint en zegt hoeveel pagina's vervielen. In beide: B's werk blijft.
    for dirty_writes in [false, true] {
        for clean in [true, false] {
            let mut fs = Fs::default();
            let (mut marker, mut tracking) = published(&mut fs, clean, 1);
            if dirty_writes {
                write(&mut fs, &mut marker, &mut tracking, 8);
            }
            let mut bucket = Bucket::default();
            remote_by(&mut bucket, OLD, 1, 2, 1);
            remote_by(&mut bucket, OLD, 2, 9, 2);
            remote_by(&mut bucket, OLD, 3, 7, 2);
            let objects = bucket.data.clone();
            let (result, verified, cold) = reopen(&fs, &mut bucket);
            assert_eq!(bucket.data, objects, "de store onaangeroerd");
            assert_eq!(result, Ok(Reason::Restored));
            assert!(verified);
            assert_eq!(&cold.cold().data("db").unwrap()[512..], &[7; 512]);
            let marker = LocalMarker::load(&mut cold.cold(), Name::new("db").unwrap()).unwrap();
            assert_eq!(
                (
                    marker.value.generation.as_str(),
                    marker.value.sequence,
                    marker.value.lease
                ),
                (OLD, 3, 2)
            );
            assert!(marker.value.complete && marker.value.clean);
        }
    }
}
#[test]
fn rule_5_a_restored_old_volume_never_overrides_later_work_of_the_same_lease() {
    // Een teruggezet volume uit hetzelfde leven van A: de marker staat op 1,
    // A zelf publiceerde daarna nog 2 en 3 onder hetzelfde token. Hetzelfde
    // token bewijst dus niets; alleen het ene onzekere manifest is van ons.
    for clean in [true, false] {
        let mut fs = Fs::default();
        let _ = published(&mut fs, clean, 1);
        let mut bucket = Bucket::default();
        for seq in 1..=3 {
            remote_by(&mut bucket, OLD, seq, seq as u8 + 4, 1);
        }
        let objects = bucket.data.clone();
        let (result, verified, cold) = reopen(&fs, &mut bucket);
        assert_eq!(result, Ok(Reason::Restored));
        assert!(verified);
        assert_eq!(&cold.cold().data("db").unwrap()[512..], &[7; 512]);
        assert_eq!(bucket.data, objects, "de store onaangeroerd");
    }
}
#[test]
fn rule_3_only_our_own_pending_manifest_is_acknowledged() {
    // (token van het onzekere manifest in de marker, token in de store, van ons?)
    for (ours, theirs, own) in [
        // Crash midden in onze publicatie: ons manifest landde.
        (1, 1, true),
        // Beide van vóór de tokens: de oude regel voor zijn sequence.
        (0, 0, true),
        // Een marker zonder token tegenover een manifest met: niet bewezen.
        (0, 1, false),
        // Ons manifest landde niet (of viel af); B publiceerde dezelfde sequence.
        (1, 2, false),
    ] {
        let mut fs = Fs::default();
        let (mut marker, mut tracking) = published(&mut fs, true, 1);
        write(&mut fs, &mut marker, &mut tracking, 9);
        marker.value.uncertain = 2;
        marker.value.uncertain_lease = ours;
        marker.save(&mut fs).unwrap();
        let mut bucket = Bucket::default();
        remote_by(&mut bucket, OLD, 1, 2, 1);
        // Het manifest van een ander draagt andere pagina's dan onze write.
        remote_by(&mut bucket, OLD, 2, if own { 9 } else { 6 }, theirs);
        let objects = bucket.data.clone();
        let (result, verified, cold) = reopen(&fs, &mut bucket);
        let case = format!("ons token {ours}, in de store {theirs}");
        assert_eq!(bucket.data, objects, "de store onaangeroerd; {case}");
        let marker = LocalMarker::load(&mut cold.cold(), Name::new("db").unwrap()).unwrap();
        assert_eq!((marker.value.sequence, marker.value.uncertain), (2, 0));
        assert_eq!(marker.value.lease, theirs);
        if own {
            assert_eq!(result, Ok(Reason::Continued), "{case}");
            assert!(!verified, "geen herstel over eigen werk heen; {case}");
            assert_eq!(&cold.data("db").unwrap()[512..], &[9; 512]);
        } else {
            // v3: `ForeignAhead`. v4: de store wint, onze pagina vervalt.
            assert_eq!(result, Ok(Reason::Restored), "{case}");
            assert!(verified);
            assert_eq!(&cold.cold().data("db").unwrap()[512..], &[6; 512]);
        }
    }
    // Onzeker op 2, maar de store is verder dan dat ene manifest: B bouwde verder.
    let mut fs = Fs::default();
    let (mut marker, _) = published(&mut fs, false, 1);
    marker.value.uncertain = 2;
    marker.value.uncertain_lease = 1;
    marker.save(&mut fs).unwrap();
    let mut bucket = Bucket::default();
    remote_by(&mut bucket, OLD, 1, 2, 1);
    remote_by(&mut bucket, OLD, 2, 9, 1);
    remote_by(&mut bucket, OLD, 3, 7, 2);
    let objects = bucket.data.clone();
    let (result, verified, cold) = reopen(&fs, &mut bucket);
    assert_eq!(result, Ok(Reason::Restored));
    assert!(verified);
    assert_eq!(&cold.cold().data("db").unwrap()[512..], &[7; 512]);
    assert_eq!(bucket.data, objects, "de store onaangeroerd");
}
#[test]
fn rule_2_our_own_volume_reopens_as_before() {
    // Dezelfde stand als de store, met of zonder lokale writes, met of zonder
    // token (een marker van vóór deze versie): gewoon doorgaan.
    for lease in [0, 1] {
        for dirty in [false, true] {
            let mut fs = Fs::default();
            let (mut marker, mut tracking) = published(&mut fs, true, lease);
            if dirty {
                write(&mut fs, &mut marker, &mut tracking, 8);
            }
            let mut bucket = Bucket::default();
            remote_by(&mut bucket, OLD, 1, 2, lease);
            let (result, verified, cold) = reopen(&fs, &mut bucket);
            assert_eq!(result, Ok(Reason::Continued));
            assert!(!verified);
            let expected = if dirty { 8 } else { 2 };
            assert_eq!(&cold.data("db").unwrap()[512..], &[expected; 512]);
        }
    }
    // Een herstart onder een nieuwe lease verandert daar niets aan: de store
    // draagt het token van toen.
    let mut fs = Fs::default();
    let _ = published(&mut fs, true, 1);
    let mut bucket = Bucket::default();
    remote_by(&mut bucket, OLD, 1, 2, 1);
    let mut cold = fs.cold();
    let first = prepare::reconcile(
        &mut cold,
        &mut bucket,
        options(&destination(), false),
        |_, _| panic!("eigen volume"),
    )
    .unwrap();
    assert_eq!(first.reason, Reason::Continued);
    assert_eq!(first.marker.value.lease, 1);
    assert_eq!(reopen(&cold, &mut bucket).0, Ok(Reason::Continued));
}
#[test]
fn rule_5_a_confirmed_manifest_that_lost_to_the_fencing_gives_way_to_the_store() {
    // A bevestigde sequence 1 onder token 1, maar zijn PUT landde na B's
    // overname en viel af: in de keten staat B's sequence 1 (token 2).
    // v3: `ForeignAhead`. v4: de store wint; B's manifest blijft de tip.
    for clean in [true, false] {
        let mut fs = Fs::default();
        let _ = published(&mut fs, clean, 1);
        let mut bucket = Bucket::default();
        remote_by(&mut bucket, OLD, 1, 9, 2);
        let objects = bucket.data.clone();
        let (result, verified, cold) = reopen(&fs, &mut bucket);
        assert_eq!(result, Ok(Reason::Restored));
        assert!(verified);
        assert_eq!(&cold.cold().data("db").unwrap()[512..], &[9; 512]);
        assert_eq!(bucket.data, objects, "de store onaangeroerd");
        // Ook als B daarna verder publiceerde.
        remote_by(&mut bucket, OLD, 2, 7, 2);
        let (result, _, cold) = reopen(&fs, &mut bucket);
        assert_eq!(result, Ok(Reason::Restored));
        assert_eq!(&cold.cold().data("db").unwrap()[512..], &[7; 512]);
    }
}
#[test]
fn rule_5_an_interrupted_renewal_never_falls_back_past_another_writer() {
    // A begon een nieuwe generatie (vorige: OLD op 1) en stopte midden in de
    // snapshot; B ging in OLD verder. Terugvallen of een nieuwe snapshot zou B
    // verdringen. v3: `ForeignAhead`; v4: de store wint, de hele lokale kopie
    // telt als vervallen (er is geen bevestigde stand om tegen te tellen).
    let mut fs = Fs::default();
    let (mut marker, mut tracking) = published(&mut fs, true, 1);
    replication::renew(&mut fs, &mut marker, at(20)).unwrap();
    write(&mut fs, &mut marker, &mut tracking, 8);
    let mut bucket = Bucket::default();
    remote_by(&mut bucket, OLD, 1, 2, 1);
    remote_by(&mut bucket, OLD, 2, 9, 2);
    let objects = bucket.data.clone();
    let (result, verified, cold) = reopen(&fs, &mut bucket);
    assert_eq!(result, Ok(Reason::Restored));
    assert!(verified);
    assert_eq!(&cold.cold().data("db").unwrap()[512..], &[9; 512]);
    assert_eq!(bucket.data, objects, "de store onaangeroerd");
    let marker = LocalMarker::load(&mut cold.cold(), Name::new("db").unwrap()).unwrap();
    assert_eq!(
        (marker.value.generation.as_str(), marker.value.sequence),
        (OLD, 2)
    );
    assert!(marker.value.complete && marker.value.previous.is_empty());
}
#[test]
fn the_marker_keeps_its_tokens_and_reads_older_markers() {
    let mut value = Marker::new(&destination(), OLD, at(0)).unwrap();
    value.page_size = 512;
    value.sequence = 1;
    value.size = 1024;
    value.at = at(1);
    value.complete = true;
    let plain = String::from_utf8(value.encode().unwrap()).unwrap();
    assert!(
        !plain.contains("lease"),
        "zonder token dezelfde bytes als een oudere marker"
    );
    value.lease = 3;
    value.uncertain = 2;
    value.uncertain_lease = 4;
    let bytes = value.encode().unwrap();
    assert_eq!(Marker::decode(&bytes).unwrap(), value);
    let older = Marker::decode(plain.as_bytes()).unwrap();
    assert_eq!((older.lease, older.uncertain_lease), (0, 0));
    // Een marker van vóór 12-12-2026 kan `repair_from` dragen: de sleutel
    // wordt gelezen en genegeerd, en niet meer geschreven.
    let with_key = plain.replacen('{', &format!("{{\"repair_from\":\"{OLD}\","), 1);
    let read = Marker::decode(with_key.as_bytes()).unwrap();
    assert_eq!(read, older);
    assert!(
        !String::from_utf8(read.encode().unwrap())
            .unwrap()
            .contains("repair_from")
    );
    // Een token voor een onzekere sequence die er niet is: beschadigd.
    value.uncertain = 0;
    assert_eq!(value.encode(), Err(Error::Corrupt));
}
/// Het ene herstel in stappen, zoals een host met een job-rij het doet:
/// `Restoring` in de job, `install` op de eigenaar, dan `open_local`.
/// Ook zonder lokaal bestand gaan de pagina's naar scratch: het bestand
/// bestaat pas na `install`, en telt dan als lokaal.
#[test]
fn a_restore_in_steps_without_a_local_file_makes_the_file_at_the_install() {
    let mut bucket = Bucket::default();
    remote(&mut bucket, OLD, 1, 2);
    remote(&mut bucket, OLD, 2, 3);
    let objects = bucket.data.clone();
    let dest = destination();
    let mut fs = Fs::default();
    // De store heeft niets onder een andere namespace: er verandert niets.
    let mut other = options(&dest, false);
    other.namespace = "replica/none";
    assert!(
        prepare::Restoring::begin(&mut fs, &mut bucket, &other)
            .unwrap()
            .is_none()
    );
    assert!(fs.data("db").is_none() && fs.data("db.replica-restoring").is_none());
    let mut restoring = prepare::Restoring::begin(&mut fs, &mut bucket, &options(&dest, false))
        .unwrap()
        .unwrap();
    assert!(fs.data("db.replica-restore-data").is_some(), "naar scratch");
    let untouched = |fs: &Fs| fs.data("db").is_none() && fs.data("db.replica-restoring").is_none();
    assert!(untouched(&fs));
    assert!(
        prepare::open_local(&mut fs, options(&dest, false))
            .unwrap()
            .is_none(),
        "wat er niet is, opent niet"
    );
    // Eén deel per ronde (de toetsstore haalt er één tegelijk).
    let mut rounds = 0;
    while restoring.step(&mut fs, &mut bucket, 4).unwrap() {
        rounds += 1;
    }
    let progress = restoring.progress();
    assert_eq!((rounds, progress.parts, progress.rounds), (1, 2, 2));
    assert_eq!(progress.bytes, progress.total);
    restoring.seal(&mut fs, &options(&dest, false)).unwrap();
    // Verzegeld, maar nog niet lokaal: de controle van de eigenaar ontbreekt.
    assert!(untouched(&fs));
    assert!(
        prepare::open_local(&mut fs.cold(), options(&dest, false))
            .unwrap()
            .is_none()
    );
    // Een controle die faalt, verandert niets.
    assert_eq!(
        prepare::install(&mut fs, &options(&dest, false), |_, _| Err(Error::Corrupt)),
        Err(Error::Corrupt)
    );
    assert!(untouched(&fs));
    let mut checked = Vec::new();
    assert!(
        prepare::install(&mut fs, &options(&dest, false), |_, name| {
            checked.push(name.cstr().unwrap().to_owned());
            Ok(())
        })
        .unwrap()
    );
    assert_eq!(checked, [c"db.replica-restore-data".to_owned()]);
    assert!(
        !prepare::install(&mut fs, &options(&dest, false), |_, _| panic!("al gedaan")).unwrap()
    );
    let mut cold = fs.cold();
    for gone in [
        "db.replica-restoring",
        "db.replica-restore-data",
        "db.replica-restore-data.replica",
    ] {
        assert!(cold.data(gone).is_none(), "{gone}");
    }
    let opened = prepare::open_local(&mut cold, options(&dest, false))
        .unwrap()
        .unwrap();
    assert_eq!(opened.reason, Reason::Continued);
    assert_eq!(
        (
            opened.marker.value.generation.as_str(),
            opened.marker.value.sequence
        ),
        (OLD, 2)
    );
    assert_eq!(&cold.data("db").unwrap()[512..], &[3; 512]);
    assert_eq!(
        bucket.data, objects,
        "een herstel schrijft niets in de store"
    );
}
/// Met een compleet lokaal bestand: het
/// lokale bestand blijft byte voor byte staan tot de herstelde kopie compleet
/// en gecontroleerd is, ook als een GET of de controle faalt.
#[test]
fn a_restore_in_steps_never_destroys_a_complete_local_file_before_the_copy_is_checked() {
    let mut bucket = Bucket::default();
    remote(&mut bucket, NEW, 1, 7);
    let dest = destination();
    let mut fs = Fs::default();
    let (mut marker, mut tracking) = local(&mut fs, true);
    write(&mut fs, &mut marker, &mut tracking, 9);
    let before = fs.cold();
    let kept = |fs: &Fs| {
        ["db", "db.replica", "db.replica-dirty-a"]
            .iter()
            .all(|f| fs.cold().data(f) == before.data(f))
            && fs.cold().data("db.replica-restoring").is_none()
    };
    // De GET van het deel faalt: er is lokaal niets veranderd.
    let mut restoring = prepare::Restoring::begin(&mut fs, &mut bucket, &options(&dest, false))
        .unwrap()
        .unwrap();
    bucket.get_error = Some(StoreError::Denied);
    assert!(restoring.step(&mut fs, &mut bucket, 4).is_err());
    bucket.get_error = None;
    assert!(kept(&fs));
    drop(restoring);
    // Opnieuw, nu tot het zegel; de controle van de eigenaar faalt.
    let mut restoring = prepare::Restoring::begin(&mut fs, &mut bucket, &options(&dest, false))
        .unwrap()
        .unwrap();
    while restoring.step(&mut fs, &mut bucket, 4).unwrap() {}
    restoring.seal(&mut fs, &options(&dest, false)).unwrap();
    assert!(kept(&fs));
    let mut checked = Vec::new();
    assert_eq!(
        prepare::install(&mut fs, &options(&dest, false), |_, name| {
            checked.push(name.cstr().unwrap().to_owned());
            Err(Error::Corrupt)
        }),
        Err(Error::Corrupt)
    );
    assert_eq!(checked, [c"db.replica-restore-data".to_owned()]);
    assert!(kept(&fs), "een afgekeurde kopie vervangt niets");
    // De controle slaagt: nu pas wordt het lokale bestand vervangen.
    assert!(prepare::install(&mut fs, &options(&dest, false), |_, _| Ok(())).unwrap());
    let mut cold = fs.cold();
    for gone in [
        "db.replica-restoring",
        "db.replica-restore-data",
        "db.replica-restore-data.replica",
    ] {
        assert!(cold.data(gone).is_none(), "{gone}");
    }
    assert_eq!(&cold.data("db").unwrap()[512..], &[7; 512]);
    let opened = prepare::open_local(&mut cold, options(&dest, false))
        .unwrap()
        .unwrap();
    assert_eq!(opened.marker.value.generation, NEW);
    assert!(opened.tracking.pending().unwrap().is_empty());
}
/// De installatie is één rename: een herstel wordt lokaal één keer geschreven
/// (de bestemming krijgt geen enkele write), en bij een fout op elke stap van
/// `install` (ervoor en erna) is de bestemming na een stroomuitval de oude
/// database of de herstelde, byte voor byte, nooit een mengsel. Onder de
/// intentie telt zij niet als compleet; zonder is zij de oude kopie met haar
/// marker of de herstelde met de hare. Dezelfde `install` nog eens, in
/// hetzelfde leven, maakt het af; was de rename al gebeurd, dan zonder tweede
/// controle.
#[test]
fn the_install_is_one_rename_and_every_fault_leaves_the_old_or_the_new_database() {
    let dest = destination();
    let (mut faults, mut resumed) = (0, 0);
    for after in [false, true] {
        for step in 1.. {
            let mut bucket = Bucket::default();
            remote(&mut bucket, NEW, 1, 7);
            let mut fs = Fs::default();
            let (mut marker, mut tracking) = local(&mut fs, true);
            write(&mut fs, &mut marker, &mut tracking, 9);
            let before = fs.cold();
            let old = before.data("db").unwrap();
            let mut restoring =
                prepare::Restoring::begin(&mut fs, &mut bucket, &options(&dest, false))
                    .unwrap()
                    .unwrap();
            while restoring.step(&mut fs, &mut bucket, 4).unwrap() {}
            restoring.seal(&mut fs, &options(&dest, false)).unwrap();
            let new = fs.data("db.replica-restore-data").unwrap().to_vec();
            assert_ne!(old, new);
            fs.events.clear();
            fs.fail = Some((fs.ops + step, after));
            let mut checks = 0;
            let result = prepare::install(&mut fs, &options(&dest, false), |_, _| {
                checks += 1;
                Ok(())
            });
            fs.fail = None;
            assert!(
                !fs.events.iter().any(|(name, _)| name == "db"),
                "the destination is renamed over, never written: {:?}",
                fs.events
            );
            if result == Ok(true) {
                let renames = fs.events.iter().filter(|e| e.1 == "rename").count();
                assert_eq!((renames, checks), (1, 1));
                assert!(step > 4, "the fault fell past the last step");
                break;
            }
            faults += 1;
            let what = format!("step {step}, after {after}");
            // The power fails here.
            let mut cold = fs.cold();
            let db = cold.data("db").unwrap().to_vec();
            let intent = cold.data("db.replica-restoring").is_some();
            assert!(db == old || db == new, "{what}: a mix");
            match prepare::open_local(&mut cold, options(&dest, false)).unwrap() {
                None => assert!(intent, "{what}: only under the intent it needs the store"),
                Some(opened) => {
                    assert!(!intent, "{what}");
                    let generation = if db == new { NEW } else { OLD };
                    assert_eq!(opened.marker.value.generation, generation, "{what}");
                }
            }
            // No power cut: the same call again, in the same life.
            let renamed = fs.data("db.replica-restore-data").is_none();
            let mut again = 0;
            let done = prepare::install(&mut fs, &options(&dest, false), |_, _| {
                again += 1;
                Ok(())
            })
            .unwrap();
            let mut cold = fs.cold();
            if !done {
                // The fault fell after the seal went. Under the intent the
                // file comes from the store again; the intent's own removal
                // that failed after it took effect left the restored file.
                assert!(renamed, "{what}");
                let intent = cold.data("db.replica-restoring").is_some();
                let opened = prepare::open_local(&mut cold, options(&dest, false)).unwrap();
                assert_eq!(opened.is_none(), intent, "{what}");
                if let Some(opened) = opened {
                    assert_eq!(opened.marker.value.generation, NEW, "{what}");
                }
                continue;
            }
            assert_eq!(
                again,
                usize::from(!renamed),
                "{what}: checked before the rename"
            );
            resumed += usize::from(renamed);
            for gone in [
                "db.replica-restoring",
                "db.replica-restore-data",
                "db.replica-restore-data.replica",
            ] {
                assert!(cold.data(gone).is_none(), "{what}: {gone}");
            }
            assert_eq!(cold.data("db").unwrap(), new, "{what}");
            let opened = prepare::open_local(&mut cold, options(&dest, false))
                .unwrap()
                .unwrap();
            assert_eq!(opened.marker.value.generation, NEW, "{what}");
        }
    }
    assert!(
        faults > 10 && resumed > 2,
        "{faults} faults, {resumed} resumed"
    );
}
/// Een verzegelde scratchkopie van een leven dat vóór `install` stopte, hoort
/// niet meer bij een bestand dat daarna lokaal verderging.
#[test]
fn a_local_file_that_goes_on_drops_the_scratch_of_an_earlier_restore() {
    let mut bucket = Bucket::default();
    remote(&mut bucket, OLD, 1, 2);
    let dest = destination();
    let mut fs = Fs::default();
    let _ = local(&mut fs, true);
    let mut restoring = prepare::Restoring::begin(&mut fs, &mut bucket, &options(&dest, false))
        .unwrap()
        .unwrap();
    while restoring.step(&mut fs, &mut bucket, 4).unwrap() {}
    restoring.seal(&mut fs, &options(&dest, false)).unwrap();
    assert!(fs.data("db.replica-restore-data.replica").is_some());
    let opened = prepare::open_local(&mut fs, options(&dest, false))
        .unwrap()
        .unwrap();
    assert_eq!(opened.reason, Reason::Continued);
    assert!(fs.data("db.replica-restore-data.replica").is_none());
    assert!(fs.data("db.replica-restore-data").is_none());
    assert!(!prepare::install(&mut fs, &options(&dest, false), |_, _| panic!("niets")).unwrap());
}
/// `open_local` maakt nooit een bestand; `create` alleen waar niets staat.
#[test]
fn open_local_never_creates_and_create_never_replaces() {
    let dest = destination();
    let mut fs = Fs::default();
    assert!(
        prepare::open_local(&mut fs, options(&dest, false))
            .unwrap()
            .is_none()
    );
    assert!(fs.files.iter().all(|e| e.name.is_empty()), "niets gemaakt");
    let created = prepare::create(&mut fs, options(&dest, false)).unwrap();
    assert_eq!(created.reason, Reason::Bootstrap);
    let mut fs = Fs::default();
    let _ = local(&mut fs, true);
    assert_eq!(
        prepare::create(&mut fs, options(&dest, false)).err(),
        Some(Error::State)
    );
}
