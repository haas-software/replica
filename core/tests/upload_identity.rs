//! One manifest per sequence: a publication whose manifest PUT failed is sent
//! again under the same key with the same bytes; it is never captured again
//! under that sequence, whatever SQL wrote in between.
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

fn at(seconds: i64) -> Time {
    Time::unix(1_790_765_296 + seconds, 0).unwrap()
}
fn manifests(store: &Bucket) -> Vec<String> {
    let raw = |k: &&String| k.contains("/L0/");
    store.data.keys().filter(raw).cloned().collect()
}

#[test]
fn a_failed_manifest_put_is_retried_with_the_same_key_and_bytes() {
    let mut fs = Fs::default();
    let mut store = Bucket::default();
    let config = Config::new(
        "replica/test",
        &"1".repeat(64),
        Name::new("db").unwrap(),
        65536,
    )
    .unwrap();
    let mut replica = Replica::prepare(
        &mut fs,
        &mut store,
        support::writer(),
        config,
        at(0),
        |_, _| panic!("empty bootstrap needs no restore"),
    )
    .unwrap();
    let mut heap = vec![0u64; 512 * 1024];
    let sql = |replica: &mut Replica, fs: &mut Fs, heap: &mut [u64], text: &std::ffi::CStr| {
        let mut vfs = replica.vfs(fs).unwrap();
        // SAFETY: De enige SQLite-test in deze binary; elke engine sluit vóór de volgende.
        let mut engine = unsafe { Engine::initialize(heap, &mut vfs) }.unwrap();
        engine.open(c"db").unwrap().execute(text).unwrap();
    };
    sql(
        &mut replica,
        &mut fs,
        &mut heap,
        c"CREATE TABLE item(value TEXT); INSERT INTO item VALUES('first')",
    );
    assert!(
        support::publish(&mut replica, &mut fs, &mut store, at(1))
            .unwrap()
            .unwrap()
            .published
    );

    sql(
        &mut replica,
        &mut fs,
        &mut heap,
        c"INSERT INTO item VALUES('second')",
    );
    // The manifest PUT of the increment is lost on the way: its parts are in
    // the store, the manifest is not.
    store.fail_put_match = Some("/L0/".into());
    store.fail_before_put = true;
    let second = replica.capture(&mut fs, at(20)).unwrap().unwrap();
    let key = second.key().to_string();
    let sent = second.send(&mut fs, &mut store);
    assert_eq!(sent, Err(Error::Object(StoreError::Transport)));
    assert_eq!(
        replica.acknowledge(&mut fs, second, sent, at(21)),
        Err(Error::Object(StoreError::Transport))
    );
    assert!(manifests(&store).is_empty());
    assert_eq!(
        (
            replica.try_marker().unwrap().sequence,
            replica.try_marker().unwrap().uncertain
        ),
        (1, 2)
    );
    let parts = store.puts.len();

    // SQL writes on. The retry is not a new capture: the same key, and of
    // the parts nothing goes out again.
    sql(
        &mut replica,
        &mut fs,
        &mut heap,
        c"INSERT INTO item VALUES('third')",
    );
    let retry = replica.capture(&mut fs, at(40)).unwrap().unwrap();
    assert_eq!(retry.key(), key);
    // Still failing: nothing changes, the same intent stays.
    let sent = retry.send(&mut fs, &mut store);
    assert!(replica.acknowledge(&mut fs, retry, sent, at(41)).is_err());
    assert_eq!(store.puts.len(), parts);
    assert_eq!(replica.try_marker().unwrap().uncertain, 2);

    // The reply of the next attempt is lost, but the PUT landed: the attempt
    // after it finds its own bytes in the store and is confirmed.
    store.fail_before_put = false;
    let retry = replica.capture(&mut fs, at(50)).unwrap().unwrap();
    let sent = retry.send(&mut fs, &mut store);
    assert!(replica.acknowledge(&mut fs, retry, sent, at(51)).is_err());
    store.fail_put_match = None;
    let retry = replica.capture(&mut fs, at(60)).unwrap().unwrap();
    assert_eq!(retry.key(), key);
    let sent = retry.send(&mut fs, &mut store);
    assert!(
        replica
            .acknowledge(&mut fs, retry, sent, at(61))
            .unwrap()
            .published
    );
    assert_eq!(store.puts[parts..], *std::slice::from_ref(&key));
    assert_eq!(manifests(&store), *std::slice::from_ref(&key));
    let landed = store.data[&key].clone();
    assert_eq!(
        (
            replica.try_marker().unwrap().sequence,
            replica.try_marker().unwrap().uncertain
        ),
        (2, 0)
    );
    // The write between the attempts was not acknowledged with it.
    assert!(!replica.try_marker().unwrap().clean);

    // It is the next sequence, under its own key; the first manifest is untouched.
    let third = replica.capture(&mut fs, at(80)).unwrap().unwrap();
    assert_ne!(third.key(), key);
    let sent = third.send(&mut fs, &mut store);
    assert!(
        replica
            .acknowledge(&mut fs, third, sent, at(81))
            .unwrap()
            .published
    );
    assert_eq!(manifests(&store).len(), 2);
    assert_eq!(store.data[&key], landed);
    assert_eq!(replica.try_marker().unwrap().sequence, 3);
    assert!(replica.try_marker().unwrap().clean);
    assert!(replica.capture(&mut fs, at(100)).unwrap().is_none());
}
