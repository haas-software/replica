//! There is no snapshot-upload resume across a restart: an interrupted
//! snapshot starts fresh from the local database and completes. Within one
//! life a retry of the same publication sends only the parts the store has
//! not confirmed yet (one SQLite test per binary).
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]
mod support;
use replica_core::{
    archive::{self, Fetch},
    local::Name,
    owner::{Config, Replica},
    time::Time,
};
use replica_sqlite::{Engine, Value};
use support::{Bucket, Fs};
fn at(n: i64) -> Time {
    Time::unix(1_790_765_296 + n, 0).unwrap()
}
fn config() -> Config {
    let mut config = Config::new(
        "replica/test",
        &"1".repeat(64),
        Name::new("db").unwrap(),
        65536,
    )
    .unwrap();
    config.segment_bytes = 65536;
    config
}
fn sql(r: &mut Replica, fs: &mut Fs, heap: &mut [u64], sql: &std::ffi::CStr) {
    let mut vfs = r.vfs(fs).unwrap();
    // SAFETY: Eén test met C-SQLite in deze testbinary; iedere engine sluit vóór de volgende.
    let mut engine = unsafe { Engine::initialize(heap, &mut vfs) }.unwrap();
    engine.open(c"db").unwrap().execute(sql).unwrap();
}
/// The segment PUTs that reached the store.
fn segment_puts(bucket: &Bucket) -> Vec<String> {
    let seg = |k: &&String| k.ends_with(".seg");
    bucket.puts.iter().filter(seg).cloned().collect()
}
#[test]
fn a_retry_sends_only_the_missing_parts_and_a_restart_starts_the_snapshot_fresh() {
    let mut fs = Fs::default();
    let mut bucket = Bucket::default();
    let mut heap = vec![0u64; 512 * 1024];
    let mut r = Replica::prepare(
        &mut fs,
        &mut bucket,
        support::writer(),
        config(),
        at(0),
        |_, _| panic!("empty bootstrap needs no restore"),
    )
    .unwrap();
    sql(
        &mut r,
        &mut fs,
        &mut heap,
        c"CREATE TABLE item(id INTEGER PRIMARY KEY, value TEXT);
          WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i+1 FROM n WHERE i<4000)
          INSERT INTO item(value) SELECT printf('%0500d', i) FROM n",
    );
    // The first snapshot breaks at its tenth part: nine parts are in the store.
    bucket.fail_put_match = Some("000010.seg".into());
    bucket.fail_before_put = true;
    let publication = r.capture(&mut fs, at(1)).unwrap().unwrap();
    assert_eq!((publication.capture(), r.begun(), r.confirmed()), (1, 1, 0));
    let key = publication.key().to_string();
    let total = publication.pages().div_ceil(16) as usize;
    assert!(total > 12, "enough segments to interrupt: {total}");
    let sent = publication.send(&mut fs, &mut bucket);
    assert!(sent.is_err());
    assert!(r.acknowledge(&mut fs, publication, sent, at(2)).is_err());
    assert_eq!(segment_puts(&bucket).len(), 9);
    assert!(r.has_outstanding() && !r.try_marker().unwrap().complete);

    // Within this life: the same publication again, and only the parts the
    // store did not confirm go out. A second failure (part 12) counts the same.
    bucket.fail_put_match = Some("000012.seg".into());
    let publication = r.capture(&mut fs, at(20)).unwrap().unwrap();
    assert_eq!((publication.capture(), r.begun()), (1, 1));
    assert_eq!(publication.key(), key);
    let sent = publication.send(&mut fs, &mut bucket);
    assert!(sent.is_err());
    assert!(r.acknowledge(&mut fs, publication, sent, at(21)).is_err());
    assert_eq!(segment_puts(&bucket).len(), 11);
    bucket.fail_put_match = None;
    bucket.fail_before_put = false;
    let publication = r.capture(&mut fs, at(40)).unwrap().unwrap();
    assert_eq!(publication.key(), key);
    let sent = publication.send(&mut fs, &mut bucket);
    let synced = r.acknowledge(&mut fs, publication, sent, at(41)).unwrap();
    assert_eq!(
        (synced.published, synced.capture, r.confirmed()),
        (true, 1, 1)
    );
    let first = segment_puts(&bucket);
    assert_eq!(first.len(), total, "every part went out exactly once");
    let mut unique = first.clone();
    unique.sort();
    unique.dedup();
    assert_eq!(unique.len(), total);
    assert!(
        r.try_marker().unwrap().complete && r.try_marker().unwrap().clean && !r.has_outstanding()
    );
    r.close();

    // A second volume: the snapshot is interrupted, and then the app restarts.
    let mut fs = Fs::default();
    let mut bucket = Bucket::default();
    let mut r = Replica::prepare(
        &mut fs,
        &mut bucket,
        support::writer(),
        config(),
        at(100),
        |_, _| panic!("empty bootstrap needs no restore"),
    )
    .unwrap();
    sql(
        &mut r,
        &mut fs,
        &mut heap,
        c"CREATE TABLE item(id INTEGER PRIMARY KEY, value TEXT);
          WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i+1 FROM n WHERE i<4000)
          INSERT INTO item(value) SELECT printf('%0500d', i) FROM n",
    );
    bucket.fail_put_match = Some("000010.seg".into());
    bucket.fail_before_put = true;
    let publication = r.capture(&mut fs, at(101)).unwrap().unwrap();
    let sent = publication.send(&mut fs, &mut bucket);
    assert!(r.acknowledge(&mut fs, publication, sent, at(102)).is_err());
    let interrupted = segment_puts(&bucket);
    assert_eq!(interrupted.len(), 9);
    // A write after the capture, before the restart.
    sql(
        &mut r,
        &mut fs,
        &mut heap,
        c"INSERT INTO item(value) VALUES('later')",
    );
    r.close();
    bucket.fail_put_match = None;
    bucket.fail_before_put = false;
    bucket.puts.clear();
    let mut r = Replica::prepare(
        &mut fs,
        &mut bucket,
        support::writer(),
        config(),
        at(130),
        |_, _| panic!("the local database is the primary copy: no restore"),
    )
    .unwrap();
    // Nothing is resumed: no intent waits, and the snapshot is a new capture
    // of the database as it is now, the later write included.
    assert!(!r.has_outstanding() && !r.try_marker().unwrap().complete);
    assert_eq!((r.begun(), r.confirmed()), (0, 0));
    let publication = r.capture(&mut fs, at(131)).unwrap().unwrap();
    assert_eq!(publication.capture(), 1);
    let fresh_total = publication.pages().div_ceil(16) as usize;
    assert!(fresh_total >= total);
    let sent = publication.send(&mut fs, &mut bucket);
    assert!(sent.is_ok());
    let fresh = segment_puts(&bucket);
    assert_eq!(fresh.len(), fresh_total, "every part is sent again");
    assert!(
        fresh.iter().all(|k| !interrupted.contains(k)),
        "under keys of its own attempt"
    );
    let synced = r.acknowledge(&mut fs, publication, sent, at(132)).unwrap();
    assert_eq!(
        (synced.published, synced.capture, r.confirmed()),
        (true, 1, 1)
    );
    assert!(r.try_marker().unwrap().complete && r.try_marker().unwrap().clean);
    assert!(r.capture(&mut fs, at(150)).unwrap().is_none());
    let generation = r.try_marker().unwrap().generation.clone();
    r.close();
    archive::fetch(
        &mut fs,
        &mut bucket,
        Fetch {
            namespace: "replica/test",
            generation: &generation,
            at: None,
            live: Name::new("db").unwrap(),
            destination: Name::new("restored").unwrap(),
            page_limit: 65536,
        },
        |b, name| {
            // SAFETY: Alle engines hierboven zijn gedropt; dezelfde boot-eigenaar.
            let mut engine = unsafe { Engine::initialize(&mut heap, b) }?;
            let mut db = engine.open(name.cstr()?)?;
            {
                let mut q = db.prepare(c"PRAGMA integrity_check")?;
                assert!(q.step()?);
                assert_eq!(q.column(0)?, Value::Text("ok"));
            }
            let mut q = db.prepare(c"SELECT count(*) FROM item WHERE value='later'")?;
            assert!(q.step()?);
            assert_eq!(q.column(0)?, Value::Integer(1));
            Ok(())
        },
    )
    .unwrap();
    assert_eq!(
        fs.cold().data("restored").unwrap(),
        fs.cold().data("db").unwrap()
    );
}
