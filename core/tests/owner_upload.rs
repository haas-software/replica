//! SQL schrijft door terwijl de delen van een capture buiten de eigenaar uploaden.
//! A failed attempt keeps its publication: the retry is the same one.
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]
mod support;
use replica_core::{
    Error,
    local::Name,
    object::StoreError,
    owner::{Config, Replica},
    time::Time,
};
use replica_sqlite::Engine;
use support::{Bucket, Fs};
fn at(n: i64) -> Time {
    Time::unix(1_790_765_296 + n, 0).unwrap()
}
fn config() -> Config {
    Config::new(
        "replica/test",
        &"1".repeat(64),
        Name::new("db").unwrap(),
        65536,
    )
    .unwrap()
}
#[test]
fn capture_and_acknowledge_let_sql_write_while_the_parts_upload() {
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
    let sql = |r: &mut Replica, fs: &mut Fs, heap: &mut [u64], sql: &std::ffi::CStr| {
        let mut vfs = r.vfs(fs).unwrap();
        // SAFETY: Eén test met C-SQLite in deze testbinary; iedere engine sluit vóór de volgende.
        let mut engine = unsafe { Engine::initialize(heap, &mut vfs) }.unwrap();
        engine.open(c"db").unwrap().execute(sql).unwrap();
    };
    sql(&mut r,&mut fs,&mut heap,c"CREATE TABLE item(id INTEGER PRIMARY KEY, value TEXT); INSERT INTO item(value) VALUES('first')");
    let pending = r
        .capture(&mut fs, at(1))
        .unwrap()
        .expect("the first write is a capture");
    // Tijdens de upload: geen tweede beurt, wel SQL.
    assert!(matches!(r.capture(&mut fs, at(20)), Err(Error::State)));
    sql(
        &mut r,
        &mut fs,
        &mut heap,
        c"INSERT INTO item(value) VALUES('second')",
    );
    let uploaded = pending.send(&mut fs, &mut bucket);
    assert!(uploaded.is_ok());
    let synced = r.acknowledge(&mut fs, pending, uploaded, at(21)).unwrap();
    assert!(synced.published);
    assert!(
        r.try_marker().unwrap().complete && !r.try_marker().unwrap().clean,
        "the write during the upload stays dirty"
    );
    // De volgende beurt neemt precies die write mee.
    let pending = r
        .capture(&mut fs, at(40))
        .unwrap()
        .expect("the write during the upload is the next capture");
    let uploaded = pending.send(&mut fs, &mut bucket);
    assert!(
        r.acknowledge(&mut fs, pending, uploaded, at(41))
            .unwrap()
            .published
    );
    assert!(r.try_marker().unwrap().clean);
    assert!(r.capture(&mut fs, at(60)).unwrap().is_none());
    // A failed upload is the error of that turn, not a blockade: the intent
    // stays with the owner and the next capture hands out the same
    // publication, unchanged, also when SQL wrote in between.
    sql(
        &mut r,
        &mut fs,
        &mut heap,
        c"INSERT INTO item(value) VALUES('third')",
    );
    let pending = r.capture(&mut fs, at(80)).unwrap().expect("third capture");
    let (key, pages, number) = (
        pending.key().to_string(),
        pending.pages(),
        pending.capture(),
    );
    assert!(matches!(
        r.acknowledge(&mut fs, pending, Err(StoreError::Transport.into()), at(81)),
        Err(Error::Object(StoreError::Transport))
    ));
    assert_eq!(r.status().error, Some(Error::Object(StoreError::Transport)));
    assert!(r.has_outstanding() && r.has_changes());
    sql(
        &mut r,
        &mut fs,
        &mut heap,
        c"INSERT INTO item(value) VALUES('fourth')",
    );
    let pending = r
        .capture(&mut fs, at(100))
        .unwrap()
        .expect("the retry is the same publication");
    assert_eq!(
        (pending.key(), pending.pages(), pending.capture()),
        (key.as_str(), pages, number)
    );
    let uploaded = pending.send(&mut fs, &mut bucket);
    assert!(
        r.acknowledge(&mut fs, pending, uploaded, at(101))
            .unwrap()
            .published
    );
    assert!(bucket.data.contains_key(&key));
    assert!(!r.has_outstanding() && r.status().error.is_none());
    // The write between the attempts was not in that image: it is the next.
    assert!(!r.try_marker().unwrap().clean);
    let pending = r.capture(&mut fs, at(120)).unwrap().expect("fourth");
    assert_ne!(pending.key(), key);
    let uploaded = pending.send(&mut fs, &mut bucket);
    assert!(
        r.acknowledge(&mut fs, pending, uploaded, at(121))
            .unwrap()
            .published
    );
    assert!(r.try_marker().unwrap().clean && r.capture(&mut fs, at(140)).unwrap().is_none());
}
