//! Een vaste sleutel (snapshot, venster) en current: een oude schrijver
//! overschrijft nooit wat een nieuwere schreef.
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]
mod support;
use replica_core::{
    Error,
    maintenance::{Budget, Known, Schedule, Task},
    manifest::Manifest,
    object::{self, Store},
    time::Time,
};
use support::{Bucket, Fs};
const MAN: &[u8] = include_bytes!("fixtures/manifest.json");
const PREFIX: &str = "replica/test/gen/";
fn manifest(lease: u64, seconds: i64) -> Manifest {
    let mut m = Manifest::decode(MAN, PREFIX).unwrap();
    m.lease = lease;
    m.at = Time::unix(m.at.seconds() + seconds, 0).unwrap();
    m
}
#[test]
fn a_fixed_key_goes_to_the_highest_token() {
    let key = format!("{PREFIX}snapshot");
    let read = |b: &mut Bucket| Manifest::decode(&b.get(&key, 1 << 20).unwrap(), PREFIX).unwrap();
    let mut bucket = Bucket::default();
    object::publish(&mut bucket, &key, &manifest(2, 0), PREFIX).unwrap();
    // Dezelfde bytes: ons eigen verloren antwoord.
    object::publish(&mut bucket, &key, &manifest(2, 0), PREFIX).unwrap();
    // Een oudere schrijver: LeaseLost, het object blijft.
    assert_eq!(
        object::publish(&mut bucket, &key, &manifest(1, 5), PREFIX),
        Err(Error::LeaseLost)
    );
    assert_eq!(read(&mut bucket), manifest(2, 0));
    // Dezelfde schrijver opnieuw (een snapshot die opnieuw gaat) en een nieuwere: vervangen.
    object::publish(&mut bucket, &key, &manifest(2, 7), PREFIX).unwrap();
    assert_eq!(read(&mut bucket), manifest(2, 7));
    object::publish(&mut bucket, &key, &manifest(3, 9), PREFIX).unwrap();
    assert_eq!(read(&mut bucket), manifest(3, 9));
}
#[test]
fn current_set_late_by_an_older_writer_is_put_back() {
    const NS: &str = "replica/test";
    const KEEP: &str = "20260930T120000Z-keep";
    const ZOMBIE: &str = "20260930T130000Z-zombie";
    let now = Time::parse("2026-09-30T14:00:00Z").unwrap();
    let mut bucket = Bucket::default();
    // De zombie (token 1) zette current na zijn generatievernieuwing.
    let prefix = format!("{NS}/generations/{ZOMBIE}/");
    let mut snapshot = Manifest::decode(MAN, PREFIX).unwrap();
    snapshot.parts[0].key = format!("{prefix}data/one");
    snapshot.lease = 1;
    bucket.data.insert(
        format!("{prefix}snapshot"),
        snapshot.encode(&prefix).unwrap(),
    );
    bucket
        .data
        .insert(format!("{NS}/current"), ZOMBIE.as_bytes().to_vec());
    // De houder heeft zijn eigen generatie, met haar snapshot.
    let keep = format!("{NS}/generations/{KEEP}/");
    let mut own = Manifest::decode(MAN, PREFIX).unwrap();
    own.parts[0].key = format!("{keep}data/one");
    (own.first, own.sequence, own.level, own.lease) = (1, 1, 0, 2);
    bucket
        .data
        .insert(format!("{keep}snapshot"), own.encode(&keep).unwrap());
    let current = |b: &mut Bucket| b.get(&format!("{NS}/current"), 255).unwrap();
    let schedule = Schedule::defaults().unwrap();
    // Eén onderhoudsronde van een eigenaar met dit token: de controle van current.
    let round = |bucket: &mut Bucket, token: u64| {
        let task = Task {
            namespace: NS,
            sequence: 1,
            sealed_at: now,
            schedule: &schedule,
            now,
            budget: Budget {
                pages: 100,
                segment_bytes: 65536,
            },
            retention: 86400,
        };
        Known::new(KEEP)
            .unwrap()
            .round(
                &mut Fs::default(),
                bucket,
                &task,
                &support::writer_with(token),
            )
            .map(|_| ())
    };
    // Zelfde of lager token: niet bewezen, niets aangeraakt.
    for token in [0, 1] {
        assert_eq!(round(&mut bucket, token), Err(Error::State));
        assert_eq!(current(&mut bucket), ZOMBIE.as_bytes());
    }
    // De houder (token 2) zet hem terug; de jonge zombiegeneratie blijft staan.
    round(&mut bucket, 2).unwrap();
    assert_eq!(current(&mut bucket), KEEP.as_bytes());
    assert!(bucket.data.contains_key(&format!("{prefix}snapshot")));
}
