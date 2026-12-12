//! Volledige native SQLite -> tracking -> capture -> objecten -> koude restore.
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]
mod support;
use replica_core::{
    Error,
    local::Name,
    manifest::{Manifest, Part},
    marker::{self, LocalMarker, Marker},
    object::{self, StoreError},
    prepare,
    replication::{self, Batch},
    restore, segment,
    time::Time,
    tracking::Tracking,
};
use replica_sqlite::{Engine, OpenFlags, Storage, Value};
use support::{Bucket, Fs};
const NS: &str = "replica/test";
fn now(n: i64) -> Time {
    Time::unix(1_790_765_296 + n, 0).unwrap()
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
        assert_eq!(prepared.dropped, None);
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
    let mut tracking = Tracking::new(Name::new("db").unwrap(), 65536).unwrap();
    let mut marker = marker();
    let mut heap = vec![0u64; 512 * 1024];
    let sql = |fs: &mut Fs,
               tracking: &mut Tracking,
               marker: &mut LocalMarker,
               heap: &mut [u64],
               text: &std::ffi::CStr| {
        let mut vfs = tracking.wrap(fs, marker);
        // SAFETY: De enige SQLite-test in deze binary; iedere vorige engine is gesloten.
        let mut engine = unsafe { Engine::initialize(heap, &mut vfs) }.unwrap();
        let mut db = engine.open(c"db").unwrap();
        db.execute(text).unwrap();
    };
    sql(&mut fs,&mut tracking,&mut marker,&mut heap,c"CREATE TABLE item(id INTEGER PRIMARY KEY,label TEXT); INSERT INTO item(label) VALUES('first');");
    replication::renew(&mut fs, &mut marker, now(0)).unwrap();
    Batch::capture(&mut fs, Name::new("db").unwrap(), &tracking, &marker, 65536)
        .unwrap()
        .unwrap()
        .publish(
            &mut fs,
            &mut store,
            NS,
            &mut marker,
            &mut tracking,
            now(1),
            0,
        )
        .unwrap();
    assert!(marker.value.complete && marker.value.clean);
    assert_eq!(marker.value.sequence, 1);
    assert!(
        Batch::capture(&mut fs, Name::new("db").unwrap(), &tracking, &marker, 65536)
            .unwrap()
            .is_none()
    );
    sql(
        &mut fs,
        &mut tracking,
        &mut marker,
        &mut heap,
        c"INSERT INTO item(label) VALUES('second')",
    );
    let batch = Batch::capture(&mut fs, Name::new("db").unwrap(), &tracking, &marker, 65536)
        .unwrap()
        .unwrap();
    // SQL na capture, vóór de upload: page 2 moet opnieuw dirty blijven.
    sql(
        &mut fs,
        &mut tracking,
        &mut marker,
        &mut heap,
        c"INSERT INTO item(label) VALUES('third')",
    );
    batch
        .publish(
            &mut fs,
            &mut store,
            NS,
            &mut marker,
            &mut tracking,
            now(2),
            0,
        )
        .unwrap();
    assert!(!marker.value.clean);
    assert!(!tracking.pending().unwrap().is_empty());
    Batch::capture(&mut fs, Name::new("db").unwrap(), &tracking, &marker, 65536)
        .unwrap()
        .unwrap()
        .publish(
            &mut fs,
            &mut store,
            NS,
            &mut marker,
            &mut tracking,
            now(3),
            0,
        )
        .unwrap();
    assert!(marker.value.clean);
    for before in [false, true] {
        sql(
            &mut fs,
            &mut tracking,
            &mut marker,
            &mut heap,
            c"INSERT INTO item(label) VALUES('uncertain')",
        );
        let seq = marker.value.sequence;
        store.fail_put_match = Some("/L0/".into());
        store.fail_before_put = before;
        store.get_error = Some(StoreError::Transport);
        // The intent is durable before the store sees anything; a failed
        // send leaves it, and the same intent (same key, same bytes) goes
        // again: there is no second manifest on this sequence, whether the
        // first PUT landed or not.
        let intent = Batch::capture(&mut fs, Name::new("db").unwrap(), &tracking, &marker, 65536)
            .unwrap()
            .unwrap()
            .intend(&mut fs, NS, &mut marker, now(4 + seq as i64), 0)
            .unwrap();
        assert!(intent.send(&mut fs, &mut store, None).is_err());
        assert_eq!(marker.value.uncertain, seq + 1);
        assert_eq!(marker.value.sequence, seq);
        assert_eq!(store.data.contains_key(intent.key()), !before);
        assert!(
            Batch::capture(&mut fs, Name::new("db").unwrap(), &tracking, &marker, 65536).is_err()
        );
        store.fail_put_match = None;
        store.get_error = None;
        store.fail_before_put = false;
        let key = intent.key().to_string();
        intent.send(&mut fs, &mut store, None).unwrap();
        intent.land(&mut fs, &mut marker, &mut tracking).unwrap();
        assert_eq!(
            (marker.value.sequence, marker.value.uncertain),
            (seq + 1, 0)
        );
        assert!(marker.value.clean);
        let raw = format!("/L0/{:012}-", seq + 1);
        let on_sequence: Vec<_> = store.data.keys().filter(|k| k.contains(&raw)).collect();
        assert_eq!(on_sequence, [&key], "one manifest on the sequence");
    }
    let prefix = replication::generation_prefix(NS, &marker.value.generation).unwrap();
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
    verified
        .publish(&mut restored, &marker.value.generation)
        .unwrap();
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
    assert!(matches!(
        Batch::capture(&mut fs, Name::new("db").unwrap(), &tracking, &marker, 65536),
        Err(Error::ForeignWrite)
    ));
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
    let mut tracking = Tracking::new(Name::new("db").unwrap(), 512).unwrap();
    let mut marker = marker();
    let mut source = vec![0u8; 257 * 512];
    source[..16].copy_from_slice(b"SQLite format 3\0");
    source[16..18].copy_from_slice(&512u16.to_be_bytes());
    for i in 1..257 {
        source[i * 512..(i + 1) * 512].fill(i as u8);
    }
    {
        let mut v = tracking.wrap(&mut fs, &mut marker);
        let id = v.open(c"db", OpenFlags(0x106)).unwrap();
        v.write(id, 0, &source).unwrap();
        v.sync(id, 3).unwrap();
        v.close(id).unwrap();
    }
    replication::renew(&mut fs, &mut marker, now(0)).unwrap();
    // The byte counter overflows: refused at the intent, before the marker
    // and before the store. On a copy of the volume.
    {
        let (mut fs, mut store) = (fs.clone(), store.clone());
        let mut tracking = Tracking::new(Name::new("db").unwrap(), 512).unwrap();
        let mut marker = LocalMarker::load(&mut fs, Name::new("db").unwrap()).unwrap();
        marker.value.bytes = i64::MAX as u64;
        assert!(matches!(
            Batch::capture(&mut fs, Name::new("db").unwrap(), &tracking, &marker, 65536)
                .unwrap()
                .unwrap()
                .publish(
                    &mut fs,
                    &mut store,
                    NS,
                    &mut marker,
                    &mut tracking,
                    now(1),
                    0
                ),
            Err(Error::Limit)
        ));
        assert_eq!(marker.value.sequence, 0);
        assert!(!marker.value.complete);
        assert_eq!(marker.value.uncertain, 0);
        let stored = LocalMarker::load(&mut fs, Name::new("db").unwrap()).unwrap();
        assert_eq!((stored.value.sequence, stored.value.uncertain), (0, 0));
        assert!(store.data.is_empty(), "nothing reached the store");
    }
    marker.value.bytes = 0;
    store.fail_put_match = Some("/current".into());
    store.get_error = Some(StoreError::Transport);
    assert!(
        Batch::capture(&mut fs, Name::new("db").unwrap(), &tracking, &marker, 65536)
            .unwrap()
            .unwrap()
            .publish(
                &mut fs,
                &mut store,
                NS,
                &mut marker,
                &mut tracking,
                now(2),
                0
            )
            .is_err()
    );
    assert_eq!(marker.value.uncertain, 1);
    store.fail_put_match = None;
    store.get_error = None;
    // `current` landed although the client saw an error. At the next open
    // without continuity the snapshot is the tip and carries our token (rule
    // 3): no restore, the store untouched. A first snapshot has no dirty log
    // yet, so the open goes on with a new snapshot from the local database.
    let objects = store.data.clone();
    let published = marker.value.generation.clone();
    let destination = marker.value.destination.clone();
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
    marker.value.generation = published;
    let prefix = replication::generation_prefix(NS, &marker.value.generation).unwrap();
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
    .publish(&mut target, &marker.value.generation)
    .unwrap();
    assert_eq!(target.cold().data("copy").unwrap(), source);
}
