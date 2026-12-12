//! Review 2 of v4 (12 Dec 2026): a restore that was begun under one lease is
//! installed under a later one, and the store ends with two histories in one
//! chain.
//!
//! `prepare::Restoring` reads the tip of the store once, at `begin`. Its
//! seal (`Restoring::seal`: the marker of a completed restore under the
//! intent, or beside the scratch file) has no life: `prepare::install` takes
//! whatever sealed restore lies there, whenever it is called ("after a crash
//! halfway the same call does it again"), and the file then opens with
//! `open_local` as a file "restored in this life".
//!
//! The server reaches this without a crash. Its instance queue keeps a file's
//! fetch in memory across a close and reopen of the tenant in one process
//! (`kernel/jobs/src/instance.rs`: the slot keeps the entry and its state;
//! `kernel/service/src/year_files.rs` `file_runnable`: a fetch goes on when
//! the tenant is held again, a `Fetched` entry waits for the tenant to be
//! open and then runs only `Shared::complete`, which is `install`). A file
//! under the restore intent is not local, so the open of the new life does
//! not compare it with the bucket either (`Files::local_years`).
//!
//! 1. A (token 1) publishes a1, a2 and closes.
//! 2. X (token 2) restores the file in steps and seals it; the tenant closes
//!    on X before the owner installed it.
//! 3. A (token 3) goes on: a3, a4. A closes.
//! 4. X (token 4) opens the tenant again, installs the sealed restore (the
//!    state of step 2, sequence 2), opens it locally and writes x5: its
//!    manifest is sequence 3 with token 4. It wins sequence 3 from A's a3;
//!    A's sequence 4 (a4) stays in the chain behind it.
//!
//! An empty node now restores A's snapshot, X's pages of sequence 3 and A's
//! pages of sequence 4: a database nobody ever had. Guarantee 2 (a complete
//! restore point) is gone, without any late PUT.
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]
mod support;
use replica_core::{
    local::Name,
    owner::{Config, Replica},
    prepare::{self, Reason, Restoring},
    time::Time,
    writer::{Lease, MemBackend, Role, claim, take_over},
};
use replica_sqlite::{Engine, Storage, Value};
use std::ffi::CString;
use support::{Bucket, Fs};
const NS: &str = "replica/test";
const TTL: u64 = 30_000;
fn at(ms: i64) -> Time {
    let ms = 1_790_765_296_000 + ms;
    Time::unix(ms / 1000, (ms % 1000) as u32 * 1_000_000).unwrap()
}
fn mono(ms: i64) -> u64 {
    u64::try_from(ms).unwrap()
}
fn config() -> Config {
    let mut config = Config::new(NS, &"1".repeat(64), Name::new("db").unwrap(), 65536).unwrap();
    config.interval = 1;
    config
}
fn held(lease: &mut MemBackend, fs: &mut Fs, node: &str, t: i64) -> Lease {
    fs.clock.set(t);
    match claim(fs, lease, node, TTL, at(t), mono(t)).unwrap() {
        Role::Writer(held) => held,
        Role::Reader { leader } => panic!("reader, leader {leader:?}"),
    }
}
/// The owner closes: the right goes and the lease is written expired.
fn leave(lease: &mut MemBackend, mut held: Lease, t: i64) {
    held.right().revoke();
    held.expire(lease, at(t), mono(t));
}
fn insert(r: &Replica, fs: &mut Fs, heap: &mut [u64], value: &str) {
    // Rows of two pages each, so every commit touches pages of its own.
    let sql = CString::new(format!(
        "CREATE TABLE IF NOT EXISTS item(id INTEGER PRIMARY KEY, value TEXT, pad TEXT); \
         INSERT INTO item(value, pad) VALUES('{value}', printf('%06000d', 0))"
    ))
    .unwrap();
    let mut vfs = r.vfs(fs).unwrap();
    // SAFETY: one SQLite test in this binary; every engine closes before the next.
    let mut engine = unsafe { Engine::initialize(heap, &mut vfs) }.unwrap();
    engine.open(c"db").unwrap().execute(&sql).unwrap();
}
/// The values of the database `name` on `b`, or what its integrity check says.
fn values<B: Storage>(heap: &mut [u64], b: &mut B, name: &std::ffi::CStr) -> String {
    // SAFETY: one SQLite test in this binary; no other engine lives now.
    let mut engine = unsafe { Engine::initialize(heap, b) }.unwrap();
    let mut db = engine.open(name).unwrap();
    let checked = (|| -> replica_sqlite::Result<String> {
        let mut q = db.prepare(c"PRAGMA integrity_check")?;
        let mut out = String::new();
        while q.step()? {
            if let Value::Text(s) = q.column(0)? {
                out.push_str(s);
            }
        }
        Ok(out)
    })();
    match checked.as_deref() {
        Ok("ok") => {}
        other => return format!("integrity_check: {other:?}"),
    }
    let read = (|| -> replica_sqlite::Result<String> {
        let mut q = db.prepare(
            c"SELECT group_concat(value, ',') FROM (SELECT value FROM item ORDER BY id)",
        )?;
        q.step()?;
        Ok(match q.column(0)? {
            Value::Text(s) => s.to_string(),
            v => format!("{v:?}"),
        })
    })();
    read.unwrap_or_else(|e| format!("read: {e:?}"))
}
fn publish(r: &mut Replica, fs: &mut Fs, bucket: &mut Bucket, t: i64) {
    fs.clock.set(t);
    let synced = support::publish(r, fs, bucket, at(t)).unwrap().unwrap();
    assert!(synced.published);
}
/// What an empty node restores from the store.
fn restored(heap: &mut [u64], bucket: &mut Bucket) -> String {
    let mut fs = Fs::default();
    fs.clock.set(900_000);
    match Replica::prepare(
        &mut fs,
        bucket,
        support::writer(),
        config(),
        at(900_000),
        |_, _| Ok(()),
    ) {
        Ok(r) => assert_eq!(r.status().reason, Reason::Restored),
        Err(e) => return format!("restore: {e:?}"),
    }
    values(heap, &mut fs.cold(), c"db")
}
#[test]
fn a_restore_sealed_under_an_earlier_lease_is_not_installed_under_a_later_one() {
    let mut heap = vec![0u64; 512 * 1024];
    let mut bucket = Bucket::default();
    let mut lease = MemBackend::new();
    // 1. A publishes a1 and a2 and closes.
    let mut fa = Fs::default();
    let a1 = held(&mut lease, &mut fa, "a", 0);
    let mut ra = Replica::prepare(&mut fa, &mut bucket, a1.right(), config(), at(0), |_, _| {
        panic!("empty bootstrap")
    })
    .unwrap();
    for (t, value) in [(1_000, "a1"), (2_000, "a2")] {
        insert(&ra, &mut fa, &mut heap, value);
        publish(&mut ra, &mut fa, &mut bucket, t);
    }
    ra.close();
    leave(&mut lease, a1, 3_000);
    // 2. X restores the file in steps and seals it; the tenant closes on X
    //    before its owner installed the restore.
    let mut fx = Fs::default();
    let x2 = held(&mut lease, &mut fx, "x", 4_000);
    assert_eq!(x2.generation(), 2);
    assert!(!take_over(&mut fx, &x2).unwrap());
    let cfg = config();
    let options = Replica::options(&cfg, at(4_000));
    let mut restoring = Restoring::begin(&mut fx, &mut bucket, &options)
        .unwrap()
        .unwrap();
    while restoring.step(&mut fx, &mut bucket, 4).unwrap() {}
    restoring.seal(&mut fx, &options).unwrap();
    leave(&mut lease, x2, 5_000);
    // 3. A goes on where it was (its file is the tip): a3 and a4.
    let a3 = held(&mut lease, &mut fa, "a", 6_000);
    assert_eq!(a3.generation(), 3);
    let mut ra = Replica::prepare(
        &mut fa,
        &mut bucket,
        a3.right(),
        config(),
        at(6_000),
        |_, _| panic!("A's file is the tip"),
    )
    .unwrap();
    assert_eq!(ra.status().reason, Reason::Continued);
    for (t, value) in [(7_000, "a3"), (8_000, "a4")] {
        insert(&ra, &mut fa, &mut heap, value);
        publish(&mut ra, &mut fa, &mut bucket, t);
    }
    assert_eq!(restored(&mut heap, &mut bucket), "a1,a2,a3,a4");
    ra.close();
    leave(&mut lease, a3, 9_000);
    // 4. X opens the tenant again. The file lies under its restore intent,
    //    sealed: the owner's part of the fetch is all that is left.
    let x4 = held(&mut lease, &mut fx, "x", 10_000);
    assert_eq!(x4.generation(), 4);
    assert!(!take_over(&mut fx, &x4).unwrap());
    let options = Replica::options(&cfg, at(10_000));
    let installed = prepare::install(&mut fx, &options, |_, _| Ok(()));
    let mut local = String::from("(not opened)");
    if installed == Ok(true) {
        let mut rx = Replica::open_local(&mut fx, x4.right(), config(), at(10_000))
            .unwrap()
            .unwrap();
        insert(&rx, &mut fx, &mut heap, "x5");
        publish(&mut rx, &mut fx, &mut bucket, 11_000);
        drop(rx);
        local = values(&mut heap, &mut fx.cold(), c"db");
    }
    // Either the stale restore is refused (and X fetches again), or what X
    // publishes leaves the store equal to X's own database. Never a mix.
    let store = restored(&mut heap, &mut bucket);
    assert!(
        installed != Ok(true) || store == local,
        "the store restores as {store:?}; the one writer's database is {local:?}"
    );
}
