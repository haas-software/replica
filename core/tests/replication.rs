//! Volledige native SQLite -> tracking -> capture -> objecten -> koude restore.
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]
mod support;
use replica_core::{
    Error,
    local::Name,
    manifest::{Manifest, Part},
    marker::{self, LocalMarker, Marker},
    object::{self, StoreError},
    owner::{Config, Replica},
    prepare, replication, restore, segment,
    time::Time,
    tracking::Tracking,
};
use replica_sqlite::{Engine, OpenFlags, Storage, Value};
use support::{Bucket, Fs};
const NS: &str = "replica/test";
fn now(n: i64) -> Time {
    Time::unix(1_790_765_296 + n, 0).unwrap()
}
/// De eigenaar van de toetsdatabase, met de kleinste segmenten.
fn config(pages: u32) -> Config {
    let destination = marker::destination("endpoint", "bucket", "replica", "test").unwrap();
    let mut config = Config::new(NS, &destination, Name::new("db").unwrap(), pages).unwrap();
    config.interval = 1;
    config.segment_bytes = 65536;
    config
}
fn marker() -> LocalMarker {
    LocalMarker::new(
        Name::new("db").unwrap(),
        Marker::new(
            &marker::destination("endpoint", "bucket", "replica", "test").unwrap(),
            "",
            Time::ZERO,
        )
        .unwrap(),
    )
    .unwrap()
}

#[test]
fn a_pending_large_snapshot_or_increment_manifest_that_landed_is_acknowledged_at_open() {
    // Rule 3 of `prepare::reconcile` with a manifest larger than one JSON
    // read: the pending manifest is the tip of the store, so the marker takes
    // it over (v3: `replication::resolve`).
    let destination = marker::destination("endpoint", "bucket", "replica", "test").unwrap();
    for snapshot in [false, true] {
        let mut fs = Fs::default();
        let mut store = Bucket::default();
        let mut page = [7u8; 512];
        page[..16].copy_from_slice(b"SQLite format 3\0");
        page[16..18].copy_from_slice(&512u16.to_be_bytes());
        replica_core::local::write(&mut fs, &Name::new("db").unwrap(), &page).unwrap();
        let mut local = marker();
        replication::renew(&mut fs, &mut local, now(0)).unwrap();
        let prefix = replication::generation_prefix(NS, &local.value.generation).unwrap();
        let bytes = segment::encode(512, 512, &[(1, &page)]).unwrap();
        let part = |key: String, store: &mut Bucket| {
            store.data.insert(key.clone(), bytes.clone());
            Part {
                key,
                size: bytes.len() as u64,
                hash: leancrypto::sha256::Sha256::digest(&bytes),
            }
        };
        let mut parts = Vec::new();
        for index in 0..4113 {
            let key = format!("{prefix}data/{}/{index}", "p".repeat(200));
            parts.push(part(key, &mut store));
        }
        let sequence = if snapshot { 1 } else { 2 };
        let mut manifest = Manifest {
            min_size: 512,
            first: sequence,
            sequence,
            at: now(1),
            level: 0,
            start: Time::ZERO,
            end: Time::ZERO,
            parts,
            lease: 5,
        };
        let key = if snapshot {
            format!("{prefix}snapshot")
        } else {
            replication::raw_key(&prefix, sequence, manifest.at).unwrap()
        };
        let encoded = manifest.encode(&prefix).unwrap();
        assert!(encoded.len() > hop_types::json::MAX_INPUT);
        store.data.insert(key, encoded);
        if !snapshot {
            // The confirmed snapshot under the increment.
            manifest.first = 1;
            manifest.sequence = 1;
            manifest.at = now(0);
            manifest.parts = vec![part(format!("{prefix}data/first"), &mut store)];
            store.data.insert(
                format!("{prefix}snapshot"),
                manifest.encode(&prefix).unwrap(),
            );
        }
        store.data.insert(
            format!("{NS}/current"),
            local.value.generation.as_bytes().to_vec(),
        );
        local.value.complete = !snapshot;
        local.value.sequence = sequence - 1;
        if !snapshot {
            local.value.page_size = 512;
            local.value.size = 512;
            local.value.at = now(0);
            local.value.lease = 5;
        }
        local.value.uncertain = sequence;
        local.value.uncertain_lease = 5;
        local.save(&mut fs).unwrap();
        if !snapshot {
            Tracking::new(Name::new("db").unwrap(), 8)
                .unwrap()
                .reset_confirmed(&mut fs, &local.value.generation, 1, 512)
                .unwrap();
        }
        let objects = store.data.len();
        let prepared = prepare::reconcile(
            &mut fs,
            &mut store,
            prepare::Options {
                namespace: NS,
                destination: &destination,
                path: Name::new("db").unwrap(),
                page_limit: 8,
                now: now(5),
                adopt_local: false,
            },
            |_, _| panic!("our own manifest is not restored"),
        )
        .unwrap();
        assert!(prepared.intent.is_none());
        assert_eq!(prepared.marker.value.uncertain, 0);
        if snapshot {
            // A first snapshot has no dirty log yet (it is written when the
            // snapshot is confirmed), so after the acknowledgement nothing
            // says what changed since: a new snapshot from the local database.
            assert_eq!(prepared.reason, prepare::Reason::NewSnapshot);
            assert!(!prepared.marker.value.complete);
            assert_eq!(
                prepared.marker.value.previous[0].generation,
                local.value.generation
            );
        } else {
            assert_eq!(prepared.reason, prepare::Reason::Continued);
            assert!(prepared.marker.value.complete);
            assert_eq!(prepared.marker.value.sequence, sequence);
            assert_eq!(prepared.marker.value.lease, 5);
            assert_eq!(
                LocalMarker::load(&mut fs.cold(), Name::new("db").unwrap())
                    .unwrap()
                    .value
                    .sequence,
                sequence
            );
        }
        assert_eq!(store.data.len(), objects, "the open writes nothing");
    }
}
#[test]
fn native_sqlite_replication_pipeline_with_concurrent_changes_and_unknown_commits() {
    let mut fs = Fs::default();
    let mut store = Bucket::default();
    let mut heap = vec![0u64; 512 * 1024];
    let mut r = Replica::prepare(
        &mut fs,
        &mut store,
        support::writer(),
        config(65536),
        now(0),
        |_, _| panic!("an empty store restores nothing"),
    )
    .unwrap();
    let sql = |r: &Replica, fs: &mut Fs, heap: &mut [u64], text: &std::ffi::CStr| {
        let mut vfs = r.vfs(fs).unwrap();
        // SAFETY: De enige SQLite-test in deze binary; iedere vorige engine is gesloten.
        let mut engine = unsafe { Engine::initialize(heap, &mut vfs) }.unwrap();
        let mut db = engine.open(c"db").unwrap();
        db.execute(text).unwrap();
    };
    let publish = |r: &mut Replica, fs: &mut Fs, store: &mut Bucket, at: Time| {
        support::publish(r, fs, store, at).map(|synced| synced.is_some_and(|s| s.published))
    };
    sql(&r,&mut fs,&mut heap,c"CREATE TABLE item(id INTEGER PRIMARY KEY,label TEXT); INSERT INTO item(label) VALUES('first');");
    assert_eq!(publish(&mut r, &mut fs, &mut store, now(1)), Ok(true));
    {
        let marker = r.try_marker().unwrap();
        assert!(marker.complete && marker.clean);
        assert_eq!(marker.sequence, 1);
    }
    // Niets veranderd: geen capture.
    assert!(r.capture(&mut fs, now(2)).unwrap().is_none());
    sql(
        &r,
        &mut fs,
        &mut heap,
        c"INSERT INTO item(label) VALUES('second')",
    );
    let publication = r.capture(&mut fs, now(3)).unwrap().unwrap();
    // SQL na capture, vóór de upload: page 2 moet opnieuw dirty blijven.
    sql(
        &r,
        &mut fs,
        &mut heap,
        c"INSERT INTO item(label) VALUES('third')",
    );
    let sent = publication.send(&mut fs, &mut store);
    assert!(
        r.acknowledge(&mut fs, publication, sent, now(3))
            .unwrap()
            .published
    );
    assert!(!r.try_marker().unwrap().clean);
    assert!(r.has_changes());
    assert_eq!(publish(&mut r, &mut fs, &mut store, now(4)), Ok(true));
    assert!(r.try_marker().unwrap().clean);
    assert!(!r.has_changes());
    for before in [false, true] {
        sql(
            &r,
            &mut fs,
            &mut heap,
            c"INSERT INTO item(label) VALUES('uncertain')",
        );
        let seq = r.try_marker().unwrap().sequence;
        let at = now(5 + seq as i64);
        store.fail_put_match = Some("/L0/".into());
        store.fail_before_put = before;
        store.get_error = Some(StoreError::Transport);
        // The intent is durable before the store sees anything; a failed
        // send leaves it, and the same intent (same key, same bytes) goes
        // again: there is no second manifest on this sequence, whether the
        // first PUT landed or not.
        let publication = r.capture(&mut fs, at).unwrap().unwrap();
        let key = publication.key().to_string();
        let sent = publication.send(&mut fs, &mut store);
        assert!(sent.is_err());
        assert!(r.acknowledge(&mut fs, publication, sent, at).is_err());
        {
            let marker = r.try_marker().unwrap();
            assert_eq!((marker.sequence, marker.uncertain), (seq, seq + 1));
        }
        assert_eq!(store.data.contains_key(&key), !before);
        store.fail_put_match = None;
        store.get_error = None;
        store.fail_before_put = false;
        let publication = r.capture(&mut fs, at).unwrap().unwrap();
        assert_eq!(publication.key(), key, "the same intent goes again");
        let sent = publication.send(&mut fs, &mut store);
        assert!(
            r.acknowledge(&mut fs, publication, sent, at)
                .unwrap()
                .published
        );
        {
            let marker = r.try_marker().unwrap();
            assert_eq!((marker.sequence, marker.uncertain), (seq + 1, 0));
            assert!(marker.clean);
        }
        let raw = format!("/L0/{:012}-", seq + 1);
        let on_sequence: Vec<_> = store.data.keys().filter(|k| k.contains(&raw)).collect();
        assert_eq!(on_sequence, [&key], "one manifest on the sequence");
    }
    let generation = r.try_marker().unwrap().generation.clone();
    let prefix = replication::generation_prefix(NS, &generation).unwrap();
    let layout = object::layout(&mut store, &prefix).unwrap();
    let mut restored = Fs::default();
    let staged = restore::stage(
        &mut restored,
        &mut store,
        &layout,
        None,
        Name::new("restored").unwrap(),
        65536,
    )
    .unwrap();
    let verified = staged
        .verify(&mut restored, |b, name| {
            // SAFETY: Alle schrijver-engines zijn gesloten; dezelfde unieke C-runtime.
            let mut engine = unsafe { Engine::initialize(&mut heap, b) }?;
            let mut db = engine.open(name.cstr()?)?;
            let mut q = db.prepare(c"PRAGMA integrity_check")?;
            assert!(q.step()?);
            assert_eq!(q.column(0)?, Value::Text("ok"));
            Ok(())
        })
        .unwrap();
    verified.publish(&mut restored, &generation).unwrap();
    let mut cold = restored.cold();
    {
        // SAFETY: Ook de verificatie-engine is gesloten; één native SQLite-eigenaar.
        let mut engine = unsafe { Engine::initialize(&mut heap, &mut cold) }.unwrap();
        let mut db = engine.open(c"restored").unwrap();
        let mut q = db.prepare(c"SELECT count(*) FROM item").unwrap();
        assert!(q.step().unwrap());
        assert_eq!(q.column(0).unwrap(), Value::Integer(5));
    }
    // Onzichtbare externe write aan de laatste gecommitteerde pagina wordt geweigerd.
    let id = fs.open(c"db", OpenFlags(2)).unwrap();
    fs.write(id, 4096 + 100, &[0xee]).unwrap();
    fs.close(id).unwrap();
    assert_eq!(r.capture(&mut fs, now(20)).err(), Some(Error::ForeignWrite));
}
/// Derde review van 4.0.3 (13-12-2026): de wachttijd van een verse snapshot
/// telt vanaf het begin van de generatie die zij vervangt. Een generatie
/// waarvan de snapshot nooit af kwam, telde niet: de wacht liep vanaf de
/// vorige complete, uren eerder. De marker houdt dat begin, ook over een
/// herstart en een herhaalde invalidatie heen.
#[test]
fn a_restart_keeps_the_start_of_the_generation_it_replaces() {
    let incomplete = Marker::decode(include_bytes!("fixtures/renewal.json")).unwrap();
    assert!(!incomplete.complete);
    let restarted = incomplete.restart().unwrap();
    assert!(restarted.generation.is_empty());
    assert_eq!(restarted.started_at, incomplete.started_at);
    assert!(restarted.started_at > incomplete.previous[0].started_at);
    assert_eq!(
        Marker::decode(&restarted.encode().unwrap()).unwrap(),
        restarted
    );
    assert_eq!(
        restarted.restart().unwrap().started_at,
        incomplete.started_at
    );
    let complete = Marker::decode(include_bytes!("fixtures/marker.json")).unwrap();
    assert_eq!(complete.restart().unwrap().started_at, complete.started_at);
}
#[test]
fn marker_and_renewal_bytes_and_generation_identity() {
    for bytes in [
        include_bytes!("fixtures/marker.json").as_slice(),
        include_bytes!("fixtures/renewal.json").as_slice(),
    ] {
        let marker = Marker::decode(bytes).unwrap();
        assert_eq!(marker.encode().unwrap(), bytes);
        assert_eq!(marker.duplicate().unwrap(), marker);
    }
    let mut fs = Fs::default();
    let generation = marker::new_generation(&mut fs, now(0)).unwrap();
    assert_eq!(marker::generation_time(&generation).unwrap(), now(0));
    assert_eq!(generation.len(), 49);
    for bad in [
        "20260930T123456Z",
        "20260230T123456Z-x",
        "20260930T123456Z-../x",
        "20260930T123456Z-\\x",
    ] {
        assert!(marker::generation_time(bad).is_err());
    }
    let prefix = replication::generation_prefix(NS, &generation).unwrap();
    let key = replication::raw_key(&prefix, 12, now(0)).unwrap();
    assert!(key.ends_with("L0/000000000012-01790765296000000000.json"));
}
#[test]
fn bounded_snapshot_segments_and_counter_failure_never_partially_advance_marker() {
    let mut fs = Fs::default();
    let mut store = Bucket::default();
    let mut source = vec![0u8; 257 * 512];
    source[..16].copy_from_slice(b"SQLite format 3\0");
    source[16..18].copy_from_slice(&512u16.to_be_bytes());
    for i in 1..257 {
        source[i * 512..(i + 1) * 512].fill(i as u8);
    }
    let write = |r: &Replica, fs: &mut Fs, offset: u64, bytes: &[u8]| {
        let mut v = r.vfs(fs).unwrap();
        let id = v.open(c"db", OpenFlags(0x106)).unwrap();
        v.write(id, offset, bytes).unwrap();
        v.sync(id, 3).unwrap();
        v.close(id).unwrap();
    };
    let mut r = Replica::prepare(
        &mut fs,
        &mut store,
        support::writer(),
        config(512),
        now(0),
        |_, _| panic!("an empty store restores nothing"),
    )
    .unwrap();
    write(&r, &mut fs, 0, &source);
    store.fail_put_match = Some("/current".into());
    store.get_error = Some(StoreError::Transport);
    assert!(support::publish(&mut r, &mut fs, &mut store, now(2)).is_err());
    assert_eq!(r.try_marker().unwrap().uncertain, 1);
    store.fail_put_match = None;
    store.get_error = None;
    // `current` landed although the client saw an error. At the next open
    // without continuity the snapshot is the tip and carries our token (rule
    // 3): no restore, the store untouched. A first snapshot has no dirty log
    // yet, so the open goes on with a new snapshot from the local database.
    let objects = store.data.clone();
    let published = r.try_marker().unwrap().generation.clone();
    let destination = r.try_marker().unwrap().destination.clone();
    drop(r);
    let prepared = prepare::reconcile(
        &mut fs,
        &mut store,
        prepare::Options {
            namespace: NS,
            destination: &destination,
            path: Name::new("db").unwrap(),
            page_limit: 512,
            now: now(3),
            adopt_local: false,
        },
        |_, _| panic!("our own snapshot is not restored"),
    )
    .unwrap();
    assert_eq!(store.data, objects);
    assert_eq!(prepared.reason, prepare::Reason::NewSnapshot);
    assert_eq!(prepared.marker.value.previous[0].generation, published);
    assert_eq!(fs.cold().data("db").unwrap(), source);
    // The snapshot that landed is a complete restore point.
    let prefix = replication::generation_prefix(NS, &published).unwrap();
    let layout = object::layout(&mut store, &prefix).unwrap();
    assert_eq!(layout.plan(None).unwrap()[0].parts.len(), 3);
    let mut target = Fs::default();
    restore::stage(
        &mut target,
        &mut store,
        &layout,
        None,
        Name::new("copy").unwrap(),
        512,
    )
    .unwrap()
    .verify(&mut target, |_, _| Ok(()))
    .unwrap()
    .publish(&mut target, &published)
    .unwrap();
    assert_eq!(target.cold().data("copy").unwrap(), source);
    // The byte counter of the generation overflows: refused at the intent,
    // before the marker and before the store. On a volume of its own, with a
    // confirmed snapshot and a counter at its end.
    let (mut fs, mut store) = (Fs::default(), Bucket::default());
    let mut r = Replica::prepare(
        &mut fs,
        &mut store,
        support::writer(),
        config(512),
        now(0),
        |_, _| panic!("an empty store restores nothing"),
    )
    .unwrap();
    write(&r, &mut fs, 0, &source[..1024]);
    assert!(
        support::publish(&mut r, &mut fs, &mut store, now(1))
            .unwrap()
            .unwrap()
            .published
    );
    drop(r);
    let mut stored = LocalMarker::load(&mut fs, Name::new("db").unwrap()).unwrap();
    stored.value.bytes = i64::MAX as u64;
    stored.save(&mut fs).unwrap();
    let mut r = Replica::open_local(&mut fs, support::writer(), config(512), now(2))
        .unwrap()
        .unwrap();
    write(&r, &mut fs, 512, &[9; 512]);
    let objects = store.data.clone();
    assert_eq!(
        support::publish(&mut r, &mut fs, &mut store, now(3)).err(),
        Some(Error::Limit)
    );
    drop(r);
    let stored = LocalMarker::load(&mut fs, Name::new("db").unwrap()).unwrap();
    assert_eq!((stored.value.sequence, stored.value.uncertain), (1, 0));
    assert_eq!(store.data, objects, "nothing reached the store");
}
