//! Eén schrijver via de lease in de objectopslag; elke andere node is lezer en schrijft nooit.
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]
mod support;
use replica_core::{
    Error,
    local::Name,
    object::StoreError,
    owner::{Config, Replica},
    time::Time,
    writer::{
        Backend, Lease, LeaseState, MIN_TTL_MS, MemBackend, Phase, Role, claim,
        discovery::{self, Error as LeaseError},
        settled, take_over,
    },
};
use replica_sqlite::{Engine, Storage};
use support::{Bucket, Fs};
const TTL: u64 = 30_000;
/// Eén SQLite-runtime per proces: de SQL-toetsen in dit bestand wachten op elkaar.
static SQLITE: std::sync::Mutex<()> = std::sync::Mutex::new(());
fn at(ms: i64) -> Time {
    let ms = 1_790_765_296_000 + ms;
    Time::unix(ms / 1000, (ms % 1000) as u32 * 1_000_000).unwrap()
}
/// The monotonic clock (ms) at the moment of `at(ms)`.
fn mono(ms: i64) -> u64 {
    u64::try_from(ms).unwrap()
}
fn writer(role: Role) -> Lease {
    match role {
        Role::Writer(w) => w,
        Role::Reader { leader } => panic!("lezer, leider {leader:?}"),
    }
}
/// The monotonic clock (ms) at the moment of `at(ms)`: the test node's
/// monotonic clock starts with the scenario.
fn ms(ms: i64) -> u64 {
    mono(ms)
}
/// Another owner writes the lease over the current handle, as a node that
/// took it over.
fn foreign(lease: &mut Faulty) {
    let (state, handle) = lease.inner.read().unwrap();
    let foreign = LeaseState {
        owner: "b#x".into(),
        generation: state.generation + 1,
        ..state
    };
    lease.inner.write(&handle, &foreign).unwrap();
}
fn leader(role: Role) -> Option<String> {
    match role {
        Role::Writer(w) => panic!("schrijver {}", w.owner()),
        Role::Reader { leader } => leader,
    }
}
/// MemBackend met een onbereikbare store en een verloren PUT-antwoord.
#[derive(Default)]
struct Faulty {
    inner: MemBackend,
    writes: usize,
    reads: usize,
    down: bool,
    lose_reply: bool,
    /// Only the reads fail (the conditional write still answers).
    fail_reads: bool,
}
impl Backend for Faulty {
    fn read(&mut self) -> discovery::Result<(LeaseState, String)> {
        if self.down || self.fail_reads {
            return Err(LeaseError::Unreachable);
        }
        self.reads += 1;
        self.inner.read()
    }
    fn write(&mut self, prev: &str, state: &LeaseState) -> discovery::Result<String> {
        if self.down {
            return Err(LeaseError::Unreachable);
        }
        self.writes += 1;
        let result = self.inner.write(prev, state);
        if result.is_ok() && std::mem::take(&mut self.lose_reply) {
            return Err(LeaseError::Unreachable);
        }
        result
    }
    fn delete(&mut self, handle: &str) -> discovery::Result {
        self.inner.delete(handle)
    }
}
#[test]
fn second_node_is_reader_until_the_lease_expires() {
    let mut fs = Fs::default();
    let mut lease = MemBackend::new();
    let a = writer(claim(&mut fs, &mut lease, "10.0.0.1:7000", TTL, at(0), mono(0)).unwrap());
    assert_eq!(a.generation(), 1);
    assert_eq!((a.ttl_ms(), a.every_ms()), (TTL, TTL / 6));
    assert!(a.owner().starts_with("10.0.0.1:7000#"));
    let right = a.right();
    assert_eq!((right.token(), right.owner()), (1, a.owner()));
    let seen = leader(
        claim(
            &mut fs,
            &mut lease,
            "10.0.0.2:7000",
            TTL,
            at(1_000),
            mono(1_000),
        )
        .unwrap(),
    );
    assert_eq!(seen.as_deref(), Some(a.owner()));
    // Dezelfde node na een herstart is een nieuwe eigenaar: ook lezer.
    leader(
        claim(
            &mut fs,
            &mut lease,
            "10.0.0.1:7000",
            TTL,
            at(2_000),
            mono(2_000),
        )
        .unwrap(),
    );
    // A hield op met vernieuwen: pas na het verlopen neemt B over, met generatie 2.
    leader(
        claim(
            &mut fs,
            &mut lease,
            "10.0.0.2:7000",
            TTL,
            at(30_000),
            mono(30_000),
        )
        .unwrap(),
    );
    let b = writer(
        claim(
            &mut fs,
            &mut lease,
            "10.0.0.2:7000",
            TTL,
            at(30_001),
            mono(30_001),
        )
        .unwrap(),
    );
    assert_eq!(b.generation(), 2);
    // A's next renewal finds B in the lease: lost, for good.
    let mut a = a;
    assert_eq!(a.renew(&mut lease, at(30_002), mono(30_002)), Phase::Lost);
    assert!(right.is_lost() && !right.allows(ms(30_002)));
    assert!(b.right().allows(ms(30_002)));
}
/// A renewal publishes `Valid(until)`: two thirds of the term after the
/// confirmed renewal. Everyone else reads the phase on their own clock:
/// past the deadline it is `Unconfirmed`, without any renewal running.
#[test]
fn a_renewal_publishes_the_write_deadline_and_the_right_reads_it() {
    let mut fs = Fs::default();
    let mut lease = Faulty::default();
    let mut w = writer(claim(&mut fs, &mut lease, "a", TTL, at(0), mono(0)).unwrap());
    let right = w.right();
    let shared = right.clone();
    assert_eq!(right.phase(ms(0)), Phase::Valid(ms(20_000)));
    assert_eq!(
        w.renew(&mut lease, at(5_000), mono(5_000)),
        Phase::Valid(ms(25_000))
    );
    assert_eq!((lease.writes, lease.reads), (2, 1), "one conditional write");
    // A clone is the same right.
    assert_eq!(shared.phase(ms(5_000)), Phase::Valid(ms(25_000)));
    assert!(right.allows(ms(24_999)));
    // The storage clock decides for a check.
    fs.clock.set(24_999);
    right.check(&mut fs).unwrap();
    fs.clock.set(25_000);
    assert_eq!(right.check(&mut fs), Err(Error::LeaseLost));
    // Past the deadline without a renewal: unconfirmed, not lost.
    assert_eq!(right.phase(ms(25_000)), Phase::Unconfirmed);
    assert!(!right.allows(ms(25_000)) && !right.is_lost());
    assert_eq!((lease.writes, lease.reads), (2, 1), "reading costs no call");
    // A store that does not answer changes nothing: the right runs out on
    // its own deadline.
    lease.down = true;
    assert_eq!(
        w.renew(&mut lease, at(11_000), mono(11_000)),
        Phase::Valid(ms(25_000))
    );
    assert_eq!(
        w.renew(&mut lease, at(26_000), mono(26_000)),
        Phase::Unconfirmed
    );
    assert!(!right.is_lost());
    // An earlier `now` never moves the deadline back.
    lease.down = false;
    assert_eq!(
        w.renew(&mut lease, at(12_000), mono(12_000)),
        Phase::Valid(ms(32_000))
    );
    assert_eq!(
        w.renew(&mut lease, at(8_000), mono(8_000)),
        Phase::Valid(ms(32_000))
    );
    assert_eq!(right.token(), 1);
}
/// The PUT of a renewal landed, the client saw an error. The next renewal
/// loses on the old handle (412), reads once, recognises its own write and
/// takes the handle; the one after is a plain conditional write again.
#[test]
fn a_renewal_whose_reply_was_lost_is_recognised_by_the_one_read() {
    let mut fs = Fs::default();
    let mut lease = Faulty::default();
    let mut w = writer(claim(&mut fs, &mut lease, "a", TTL, at(0), mono(0)).unwrap());
    let right = w.right();
    let (writes, reads) = (lease.writes, lease.reads);
    lease.lose_reply = true;
    // Unconfirmed as far as we know: the deadline stays where it was.
    assert_eq!(
        w.renew(&mut lease, at(5_000), mono(5_000)),
        Phase::Valid(ms(20_000))
    );
    assert_eq!((lease.writes, lease.reads), (writes + 1, reads));
    // Our own earlier write counts from its own beginning (5 s), not from now.
    assert_eq!(
        w.renew(&mut lease, at(10_000), mono(10_000)),
        Phase::Valid(ms(25_000))
    );
    assert_eq!((lease.writes, lease.reads), (writes + 2, reads + 1));
    assert_eq!(
        w.renew(&mut lease, at(15_000), mono(15_000)),
        Phase::Valid(ms(35_000))
    );
    assert_eq!((lease.writes, lease.reads), (writes + 3, reads + 1));
    assert_eq!((w.generation(), right.token()), (1, 1));
    // The read itself unreachable: nothing is decided, nothing is lost.
    lease.lose_reply = true;
    w.renew(&mut lease, at(16_000), mono(16_000));
    lease.fail_reads = true;
    assert_eq!(
        w.renew(&mut lease, at(17_000), mono(17_000)),
        Phase::Valid(ms(35_000))
    );
    lease.fail_reads = false;
    assert_eq!(
        w.renew(&mut lease, at(18_000), mono(18_000)),
        Phase::Valid(ms(36_000))
    );
    assert_eq!(
        w.renew(&mut lease, at(19_000), mono(19_000)),
        Phase::Valid(ms(39_000))
    );
}
/// Another owner in the lease: `Lost`, permanent, and no store call afterwards.
#[test]
fn another_owner_in_the_lease_is_lost_for_good() {
    let mut fs = Fs::default();
    let mut lease = Faulty::default();
    let mut w = writer(claim(&mut fs, &mut lease, "a", TTL, at(0), mono(0)).unwrap());
    let right = w.right();
    assert_eq!(
        w.renew(&mut lease, at(5_000), mono(5_000)),
        Phase::Valid(ms(25_000))
    );
    foreign(&mut lease);
    let (writes, reads) = (lease.writes, lease.reads);
    assert_eq!(w.renew(&mut lease, at(10_000), mono(10_000)), Phase::Lost);
    assert_eq!((lease.writes, lease.reads), (writes + 1, reads + 1));
    assert!(right.is_lost());
    assert_eq!(right.phase(ms(10_000)), Phase::Lost);
    // Also at a moment the old deadline would still have allowed.
    assert!(!right.allows(ms(10_001)));
    fs.clock.set(10_001);
    assert_eq!(right.check(&mut fs), Err(Error::LeaseLost));
    // Even with the lease back on our name nothing makes it valid again,
    // and the lease task asks the store nothing more.
    let stored = lease.inner.read().unwrap().0;
    for t in [11_000, 40_000, 100_000] {
        assert_eq!(w.renew(&mut lease, at(t), mono(t)), Phase::Lost);
    }
    assert_eq!((lease.writes, lease.reads), (writes + 1, reads + 1));
    assert_eq!(lease.inner.read().unwrap().0, stored, "the lease is theirs");
    assert_eq!(right.phase(ms(100_000)), Phase::Lost);
}
/// The store is silent until past the full term and nobody claimed: the
/// conditional write on our handle proves nobody wrote the lease since, so
/// the right is valid again, with the same token. One write, no read.
#[test]
fn a_renewal_after_the_full_term_is_valid_again_with_the_same_token() {
    let mut fs = Fs::default();
    let mut lease = Faulty::default();
    let mut w = writer(claim(&mut fs, &mut lease, "a", TTL, at(0), mono(0)).unwrap());
    let right = w.right();
    lease.down = true;
    for t in [5_000, 10_000, 15_000] {
        assert_eq!(
            w.renew(&mut lease, at(t), mono(t)),
            Phase::Valid(ms(20_000))
        );
    }
    for t in [20_000, 30_000, 45_000] {
        assert_eq!(w.renew(&mut lease, at(t), mono(t)), Phase::Unconfirmed);
        assert_eq!(right.phase(ms(t)), Phase::Unconfirmed);
    }
    lease.down = false;
    let (writes, reads) = (lease.writes, lease.reads);
    assert_eq!(
        w.renew(&mut lease, at(60_000), mono(60_000)),
        Phase::Valid(ms(80_000))
    );
    assert_eq!((lease.writes, lease.reads), (writes + 1, reads));
    assert!(right.allows(ms(60_001)) && !right.is_lost());
    assert_eq!((right.token(), w.generation()), (1, 1));
    assert_eq!(lease.inner.read().unwrap().0.generation, 1);
    // Somebody did claim in between: the same renewal loses, for good.
    let mut other = Fs::default();
    let b = writer(claim(&mut other, &mut lease, "b", TTL, at(120_000), mono(120_000)).unwrap());
    assert_eq!(b.generation(), 2);
    assert_eq!(w.renew(&mut lease, at(121_000), mono(121_000)), Phase::Lost);
    assert!(b.right().allows(ms(121_000)));
}
/// The owner closes: the right is gone at once, for every holder of a clone
/// and for the lease task, which stops renewing. Nothing is released: the
/// lease object stays in the store and expires.
#[test]
fn revoke_is_lost_and_the_lease_task_makes_no_store_call() {
    let mut fs = Fs::default();
    let mut lease = Faulty::default();
    let mut w = writer(claim(&mut fs, &mut lease, "a", TTL, at(0), mono(0)).unwrap());
    let right = w.right();
    let held = w.right();
    assert_eq!(
        w.renew(&mut lease, at(5_000), mono(5_000)),
        Phase::Valid(ms(25_000))
    );
    let (writes, reads) = (lease.writes, lease.reads);
    let stored = lease.inner.read().unwrap();
    held.revoke();
    assert!(right.is_lost() && !right.allows(ms(5_001)));
    assert_eq!(w.renew(&mut lease, at(6_000), mono(6_000)), Phase::Lost);
    assert_eq!(w.renew(&mut lease, at(60_000), mono(60_000)), Phase::Lost);
    assert_eq!((lease.writes, lease.reads), (writes, reads));
    assert_eq!(
        lease.inner.read().unwrap(),
        stored,
        "the lease is not deleted"
    );
    // The next owner waits for the expiry and continues the count.
    leader(claim(&mut fs, &mut lease, "b", TTL, at(35_000), mono(35_000)).unwrap());
    let b = writer(claim(&mut fs, &mut lease, "b", TTL, at(35_001), mono(35_001)).unwrap());
    assert_eq!(b.generation(), 2);
}
/// After the revoke the lease task writes the lease once more, expired now:
/// the same generation and owner, a conditional write, never a delete. The
/// next owner does not wait for the term. A right that is not revoked is
/// never expired, and a lease another node holds is left alone.
#[test]
fn a_revoked_lease_is_written_expired_once_and_the_next_claim_does_not_wait() {
    let mut fs = Fs::default();
    let mut lease = Faulty::default();
    let mut w = writer(claim(&mut fs, &mut lease, "a", TTL, at(0), mono(0)).unwrap());
    assert_eq!(
        w.renew(&mut lease, at(5_000), mono(5_000)),
        Phase::Valid(ms(25_000))
    );
    let (stored, _) = lease.inner.read().unwrap();
    // Not revoked: nothing is written.
    w.expire(&mut lease, at(6_000), mono(6_000));
    assert_eq!(lease.inner.read().unwrap().0, stored);
    w.right().revoke();
    let writes = lease.writes;
    w.expire(&mut lease, at(7_000), mono(7_000));
    assert_eq!(lease.writes, writes + 1);
    let (found, _) = lease.inner.read().unwrap();
    assert_eq!(
        (found.generation, &found.owner, found.expires_at),
        (1, &stored.owner, 1_790_765_296_000 + 7_000 - 1)
    );
    // Seven seconds after the first claim instead of thirty, at that very moment.
    let b = writer(claim(&mut fs, &mut lease, "b", TTL, at(7_000), mono(7_000)).unwrap());
    assert_eq!(b.generation(), 2);
    // A late expire of the old owner loses on its handle: b keeps the lease.
    let held = lease.inner.read().unwrap().0;
    w.expire(&mut lease, at(8_000), mono(8_000));
    assert_eq!(lease.inner.read().unwrap().0, held);
}
/// The generation alone does not prove that nobody else held the lease: a
/// store that started again counts from 1 and reaches the same number. The
/// local token also carries the owner suffix of the claim that wrote it.
#[test]
fn take_over_needs_the_same_owner_not_only_the_same_generation() {
    let mut volume = Fs::default();
    let mut lease = MemBackend::new();
    let first = writer(claim(&mut volume, &mut lease, "a", TTL, at(0), mono(0)).unwrap());
    assert!(!take_over(&mut volume, &first).unwrap());
    settled(&mut volume, &first.right()).unwrap();
    assert_eq!(first.generation(), 1);
    // The store starts again (an emptied bucket): another node claims there
    // and reaches generation 1 as well.
    let mut lease = MemBackend::new();
    // (The test volume's entropy is a counter: another node has other bits.)
    let mut elsewhere = Fs {
        random_calls: 100,
        ..Fs::default()
    };
    let other = writer(claim(&mut elsewhere, &mut lease, "b", TTL, at(1_000), 1_000).unwrap());
    assert_eq!(other.generation(), 1);
    let again = writer(claim(&mut volume, &mut lease, "a", TTL, at(40_000), mono(40_000)).unwrap());
    assert_eq!(again.generation(), 2);
    assert!(
        !take_over(&mut volume, &again).unwrap(),
        "generation 1 was found, but it was b's"
    );
    // A token of the old form (the generation alone) is never continuous.
    replica_core::local::write(&mut volume, &Name::new("replica-token").unwrap(), b"2").unwrap();
    let old = writer(claim(&mut volume, &mut lease, "a", TTL, at(80_000), mono(80_000)).unwrap());
    assert!(!take_over(&mut volume, &old).unwrap());
}
/// The fencing token only ever goes up: every claim over an expired lease
/// is the generation found plus one, whoever claims.
#[test]
fn the_generation_never_restarts() {
    let mut fs = Fs::default();
    let mut lease = MemBackend::new();
    let a = writer(claim(&mut fs, &mut lease, "a", TTL, at(0), mono(0)).unwrap());
    assert_eq!(a.generation(), 1);
    a.right().revoke();
    let b = writer(claim(&mut fs, &mut lease, "b", TTL, at(30_001), mono(30_001)).unwrap());
    assert_eq!(b.generation(), 2);
    b.right().revoke();
    let c = writer(claim(&mut fs, &mut lease, "c", TTL, at(60_002), mono(60_002)).unwrap());
    assert_eq!(c.generation(), 3);
    // The same node again is a new owner as well.
    let d = writer(claim(&mut fs, &mut lease, "a", TTL, at(90_003), mono(90_003)).unwrap());
    assert_eq!(d.generation(), 4);
    assert_ne!(d.owner(), a.owner());
    assert_eq!(lease.read().unwrap().0.generation, 4);
}
/// The local token of a volume: `take_over` says whether this life follows
/// the previous life of this volume without another holder in between.
#[test]
fn take_over_knows_whether_another_node_held_the_lease_in_between() {
    let mut volume = Fs::default();
    let mut lease = MemBackend::new();
    // An empty volume: nothing local to trust.
    let first = writer(claim(&mut volume, &mut lease, "a", TTL, at(0), mono(0)).unwrap());
    assert!(!take_over(&mut volume, &first).unwrap());
    // Not ours until every local file was compared with the store: a life
    // that ends before that leaves the volume as it was.
    let again = writer(claim(&mut volume, &mut lease, "a", TTL, at(30_001), mono(30_001)).unwrap());
    assert!(!take_over(&mut volume, &again).unwrap());
    settled(&mut volume, &again.right()).unwrap();
    // The next claim finds the generation this volume stored: continuous,
    // also across a cold restart of the volume.
    let entropy = volume.random_calls;
    let mut volume = volume.cold();
    // (The test volume's entropy is a counter: a restart does not repeat it.)
    volume.random_calls = entropy;
    let second =
        writer(claim(&mut volume, &mut lease, "a", TTL, at(60_002), mono(60_002)).unwrap());
    assert_eq!(second.generation(), 3);
    assert!(take_over(&mut volume, &second).unwrap());
    let third = writer(claim(&mut volume, &mut lease, "a", TTL, at(90_003), mono(90_003)).unwrap());
    assert!(take_over(&mut volume, &third).unwrap());
    // Another node holds the lease in between (on its own volume).
    let mut elsewhere = Fs::default();
    let other = writer(
        claim(
            &mut elsewhere,
            &mut lease,
            "b",
            TTL,
            at(120_004),
            mono(120_004),
        )
        .unwrap(),
    );
    assert!(!take_over(&mut elsewhere, &other).unwrap());
    let fourth = writer(
        claim(
            &mut volume,
            &mut lease,
            "a",
            TTL,
            at(150_005),
            mono(150_005),
        )
        .unwrap(),
    );
    assert_eq!(fourth.generation(), 6);
    assert!(!take_over(&mut volume, &fourth).unwrap());
    settled(&mut volume, &fourth.right()).unwrap();
    // From here on it is this volume's lease again.
    let fifth = writer(
        claim(
            &mut volume,
            &mut lease,
            "a",
            TTL,
            at(180_006),
            mono(180_006),
        )
        .unwrap(),
    );
    assert!(take_over(&mut volume, &fifth).unwrap());
    // A token that cannot be read counts as "not ours".
    let id = volume
        .open(c"replica-token", replica_sqlite::OpenFlags(2))
        .unwrap();
    volume.truncate(id, 0).unwrap();
    volume.write(id, 0, b"junk").unwrap();
    volume.close(id).unwrap();
    let sixth = writer(
        claim(
            &mut volume,
            &mut lease,
            "a",
            TTL,
            at(210_007),
            mono(210_007),
        )
        .unwrap(),
    );
    assert!(!take_over(&mut volume, &sixth).unwrap());
}
#[test]
fn rejects_short_leases_and_bad_names() {
    let mut fs = Fs::default();
    let mut lease = MemBackend::new();
    for (node, ttl) in [("a", 14_999), ("", TTL), ("a#b", TTL)] {
        assert_eq!(
            claim(&mut fs, &mut lease, node, ttl, at(0), mono(0)).err(),
            Some(Error::State)
        );
    }
    assert_eq!(
        claim(&mut fs, &mut lease, "a", TTL, Time::ZERO, 0).err(),
        Some(Error::State)
    );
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
fn owner_refuses_sql_and_publication_after_the_deadline() {
    let _sqlite = SQLITE.lock().unwrap();
    let mut fs = Fs::default();
    let mut bucket = Bucket::default();
    let mut lease = Faulty::default();
    let mut heap = vec![0u64; 512 * 1024];
    let mut w = writer(claim(&mut fs, &mut lease, "a", TTL, at(0), mono(0)).unwrap());
    let mut r = Replica::prepare(&mut fs, &mut bucket, w.right(), config(), at(0), |_, _| {
        panic!("leeg: geen restore")
    })
    .unwrap();
    let clock = fs.clock.clone();
    let insert = |fs: &mut Fs, r: &Replica, heap: &mut [u64], sql: &std::ffi::CStr| {
        // Een VFS maken is geen write: lezen mag altijd, ook zonder lease.
        let mut vfs = r.vfs(fs).unwrap();
        // SAFETY: Eén engine tegelijk in deze toets; hij sluit aan het eind van de scope.
        let mut engine = unsafe { Engine::initialize(heap, &mut vfs) }.unwrap();
        let mut db = engine.open(c"db").unwrap();
        db.execute(sql).map_err(|e| e.code & 0xff)
    };
    let readonly = Err(replica_sqlite::Error::READONLY.code);
    {
        let mut vfs = r.vfs(&mut fs).unwrap();
        // SAFETY: Eén engine tegelijk in deze toets; hij sluit aan het eind van de scope.
        let mut engine = unsafe { Engine::initialize(&mut heap, &mut vfs) }.unwrap();
        let mut db = engine.open(c"db").unwrap();
        db.execute(c"CREATE TABLE item(v INTEGER); INSERT INTO item VALUES(1)")
            .unwrap();
        // De deadline verstrijkt midden in de sessie: de volgende write is hard fout.
        clock.set(20_000);
        let e = db.execute(c"INSERT INTO item VALUES(2)").unwrap_err();
        assert_eq!(e.code & 0xff, replica_sqlite::Error::READONLY.code);
    }
    assert_eq!(
        support::sync(&mut r, &mut fs, &mut bucket, at(20_000)).err(),
        Some(Error::LeaseLost)
    );
    assert!(bucket.data.is_empty(), "niets gepubliceerd na de deadline");
    // Unconfirmed is not lost: the lease task confirms (late) and the owner
    // simply works again, with the same token.
    clock.set(21_000);
    assert_eq!(
        w.renew(&mut lease, at(21_000), mono(21_000)),
        Phase::Valid(ms(41_000))
    );
    assert_eq!(
        insert(&mut fs, &r, &mut heap, c"INSERT INTO item VALUES(2)"),
        Ok(())
    );
    // A capture while valid; the deadline passes before the pump sends it:
    // no PUT begins, and the same publication goes once the right is back.
    let publication = r.capture(&mut fs, at(21_000)).unwrap().unwrap();
    let key = publication.key().to_string();
    clock.set(41_000);
    let sent = publication.send(&mut fs, &mut bucket);
    assert_eq!(sent, Err(Error::LeaseLost));
    assert!(bucket.data.is_empty() && bucket.puts.is_empty());
    assert_eq!(
        r.acknowledge(&mut fs, publication, sent, at(41_000)),
        Err(Error::LeaseLost)
    );
    assert!(r.has_outstanding());
    assert_eq!(r.capture(&mut fs, at(41_001)).err(), Some(Error::LeaseLost));
    assert!(r.has_outstanding());
    assert_eq!(
        w.renew(&mut lease, at(41_500), mono(41_500)),
        Phase::Valid(ms(61_500))
    );
    let publication = r.capture(&mut fs, at(42_000)).unwrap().unwrap();
    assert_eq!(publication.key(), key);
    let sent = publication.send(&mut fs, &mut bucket);
    assert!(
        r.acknowledge(&mut fs, publication, sent, at(42_000))
            .unwrap()
            .published
    );
    assert_eq!(r.try_marker().unwrap().lease, 1);
    // Another owner in the lease: lost for good. No transaction begins, no
    // capture, no PUT; the store is untouched from here on.
    foreign(&mut lease);
    assert_eq!(w.renew(&mut lease, at(43_000), mono(43_000)), Phase::Lost);
    clock.set(43_000);
    let objects = bucket.data.clone();
    let puts = bucket.puts.len();
    assert_eq!(
        insert(&mut fs, &r, &mut heap, c"INSERT INTO item VALUES(3)"),
        readonly
    );
    assert_eq!(
        support::sync(&mut r, &mut fs, &mut bucket, at(43_000)).err(),
        Some(Error::LeaseLost)
    );
    assert_eq!(
        r.maintenance_begin(&mut fs, at(44_000)).err(),
        Some(Error::LeaseLost)
    );
    assert_eq!((&bucket.data, bucket.puts.len()), (&objects, puts));
    // The VFS itself never fails on the lease: reading stays possible.
    assert!(r.vfs(&mut fs).is_ok());
}
/// De lease wordt alleen aan het begin van een transactie getoetst: een
/// transactie die vóór de deadline begon, commit erna, en SQLite kan een
/// transactie die loopt altijd terugrollen. Pas de volgende wordt geweigerd,
/// bij haar eerste journal-write, vóór er iets veranderde.
#[test]
fn a_transaction_in_flight_finishes_after_the_deadline() {
    let _sqlite = SQLITE.lock().unwrap();
    let mut fs = Fs::default();
    let mut bucket = Bucket::default();
    let mut lease = MemBackend::new();
    let mut heap = vec![0u64; 512 * 1024];
    let w = writer(claim(&mut fs, &mut lease, "a", TTL, at(0), mono(0)).unwrap());
    let r = Replica::prepare(&mut fs, &mut bucket, w.right(), config(), at(0), |_, _| {
        panic!("leeg: geen restore")
    })
    .unwrap();
    let clock = fs.clock.clone();
    let mut vfs = r.vfs(&mut fs).unwrap();
    // SAFETY: Eén engine tegelijk in deze toets; hij sluit aan het eind van de scope.
    let mut engine = unsafe { Engine::initialize(&mut heap, &mut vfs) }.unwrap();
    let mut db = engine.open(c"db").unwrap();
    db.execute(c"PRAGMA locking_mode=EXCLUSIVE; CREATE TABLE item(v INTEGER)")
        .unwrap();
    let count = |db: &mut replica_sqlite::Connection<'_, '_, _>| {
        let mut s = db.prepare(c"SELECT count(*) FROM item").unwrap();
        assert!(s.step().unwrap());
        match s.column(0).unwrap() {
            replica_sqlite::Value::Integer(n) => n,
            other => panic!("{other:?}"),
        }
    };
    // Begonnen vóór de deadline, gecommit erna: de commit slaagt.
    db.execute(c"BEGIN; INSERT INTO item VALUES(1)").unwrap();
    clock.set(20_000);
    db.execute(c"INSERT INTO item VALUES(2); COMMIT").unwrap();
    assert_eq!(count(&mut db), 2);
    // De volgende transactie begint na de deadline: geweigerd, niets veranderd.
    let e = db.execute(c"INSERT INTO item VALUES(3)").unwrap_err();
    assert_eq!(e.code & 0xff, replica_sqlite::Error::READONLY.code);
    assert_eq!(count(&mut db), 2);
    // Een transactie die loopt als de deadline verstrijkt, rolt ook terug.
    clock.set(0);
    db.execute(c"BEGIN; INSERT INTO item VALUES(4)").unwrap();
    clock.set(20_000);
    db.execute(c"ROLLBACK").unwrap();
    assert_eq!(count(&mut db), 2);
    let mut s = db.prepare(c"PRAGMA integrity_check").unwrap();
    assert!(s.step().unwrap());
    assert_eq!(s.column(0).unwrap(), replica_sqlite::Value::Text("ok"));
}

/// `expire` is one conditional write on the last handle, and says whether it
/// landed: nothing without a revoke, nothing on a wall clock that cannot be a
/// lease time, `false` and nothing changed while the store does not answer
/// (the lease runs out, or a later expire lands), and never twice: after its
/// own expire the handle is old and a second one changes nothing.
#[test]
fn expire_is_one_conditional_write_and_says_whether_it_landed() {
    let mut fs = Fs::default();
    let mut lease = Faulty::default();
    let mut w = writer(claim(&mut fs, &mut lease, "a", TTL, at(0), mono(0)).unwrap());
    w.renew(&mut lease, at(5_000), mono(5_000));
    let held = lease.inner.read().unwrap().0;
    let writes = lease.writes;
    assert!(!w.expire(&mut lease, at(6_000), mono(6_000)), "not revoked");
    w.right().revoke();
    // A wall clock before 2020 is not a time to write in a lease.
    assert!(!w.expire(&mut lease, Time::ZERO, mono(6_000)));
    assert!(!w.expire(
        &mut lease,
        Time::unix(1_577_836_799, 0).unwrap(),
        mono(6_000)
    ));
    assert_eq!(lease.writes, writes);
    lease.down = true;
    assert!(!w.expire(&mut lease, at(6_000), mono(6_000)));
    lease.down = false;
    assert_eq!(
        (lease.writes, lease.inner.read().unwrap().0),
        (writes, held.clone())
    );
    assert!(w.expire(&mut lease, at(7_000), mono(7_000)));
    let expired = LeaseState {
        expires_at: 1_790_765_296_000 + 7_000 - 1,
        ..held
    };
    assert_eq!(lease.inner.read().unwrap().0, expired);
    assert!(!w.expire(&mut lease, at(8_000), mono(8_000)));
    assert_eq!(lease.writes, writes + 2);
    assert_eq!(lease.inner.read().unwrap().0, expired);
}
/// A wall clock set back an hour at the close: the lease goes back on that
/// clock, earlier than the lease said. Giving it back early is always safe
/// (the lease task only expires once nothing of this writer is in flight);
/// the next claim, on a correct clock, takes it at once.
#[test]
fn expire_on_a_clock_set_back_gives_the_lease_back_earlier() {
    let mut fs = Fs::default();
    let mut lease = MemBackend::new();
    let mut w = writer(claim(&mut fs, &mut lease, "a", TTL, at(100_000), mono(100_000)).unwrap());
    w.right().revoke();
    let back = 100_000 - 3_600_000;
    assert!(w.expire(&mut lease, at(back), mono(101_000)));
    assert_eq!(
        lease.read().unwrap().0.expires_at,
        u64::try_from(1_790_765_296_000 + back).unwrap() - 1
    );
    let b = writer(claim(&mut fs, &mut lease, "b", TTL, at(101_000), mono(101_000)).unwrap());
    assert_eq!(b.generation(), 2);
}
/// The shortest lease and terms that do not divide: a tick of a sixth
/// (rounded down), a write deadline two thirds of the term after the
/// confirmation (a third rounded down is taken off), read on the monotonic
/// clock: valid one millisecond before, unconfirmed at the deadline. The
/// node name: at most 96 bytes. A wall clock from 2020 on.
#[test]
fn the_shortest_lease_and_its_arithmetic() {
    let mut fs = Fs::default();
    for (ttl, every, deadline) in [
        (MIN_TTL_MS, 2_500, 10_000),
        (15_001, 2_500, 10_001),
        (30_005, 5_000, 20_004),
    ] {
        let mut lease = MemBackend::new();
        let w = writer(claim(&mut fs, &mut lease, "a", ttl, at(0), mono(7)).unwrap());
        assert_eq!((w.ttl_ms(), w.every_ms()), (ttl, every));
        let right = w.right();
        assert_eq!(right.phase(7), Phase::Valid(7 + deadline));
        assert!(right.allows(7 + deadline - 1));
        assert_eq!(right.phase(7 + deadline), Phase::Unconfirmed);
        assert_eq!(lease.read().unwrap().0.expires_at, 1_790_765_296_000 + ttl);
    }
    let mut lease = MemBackend::new();
    assert!(claim(&mut fs, &mut lease, &"n".repeat(97), TTL, at(0), mono(0)).is_err());
    writer(claim(&mut fs, &mut lease, &"n".repeat(96), TTL, at(0), mono(0)).unwrap());
    let mut lease = MemBackend::new();
    let first = Time::unix(1_577_836_800, 0).unwrap();
    writer(claim(&mut fs, &mut lease, "a", TTL, first, mono(0)).unwrap());
}
/// A monotonic clock that goes back (it should not, but a host may get it
/// wrong) never moves the lease back: the write deadline stays, and the
/// `expires_at` in the store never comes earlier than one written before,
/// also with the wall clock set back at the same time.
#[test]
fn a_monotonic_clock_that_goes_back_never_moves_the_lease_back() {
    let mut fs = Fs::default();
    let mut lease = MemBackend::new();
    let mut w = writer(claim(&mut fs, &mut lease, "a", TTL, at(0), mono(0)).unwrap());
    let right = w.right();
    let stored = |lease: &mut MemBackend| lease.read().unwrap().0.expires_at;
    assert_eq!(
        w.renew(&mut lease, at(5_000), mono(5_000)),
        Phase::Valid(25_000)
    );
    let mut last = stored(&mut lease);
    for (wall, mono) in [
        (6_000, 3_000),
        (1_000, 4_000),
        (9_000, 2_000),
        (2_000, 2_500),
    ] {
        w.renew(&mut lease, at(wall), mono);
        assert!(stored(&mut lease) >= last, "wall {wall} mono {mono}");
        last = stored(&mut lease);
        assert_eq!(right.phase(mono), Phase::Valid(25_000));
    }
    assert_eq!(right.token(), 1);
}
/// A claim whose write landed while its answer was lost is an error, and
/// never two writers: the next claim (a new owner, even on the same node)
/// finds the lease held by the lost one and is a reader until its term ran
/// out, then takes it over with the next generation. A store that does not
/// answer at all is an error too, with nothing written.
#[test]
fn a_claim_whose_answer_was_lost_never_makes_two_writers() {
    let mut fs = Fs::default();
    let mut lease = Faulty {
        down: true,
        ..Faulty::default()
    };
    assert_eq!(
        claim(&mut fs, &mut lease, "a", TTL, at(0), mono(0)).err(),
        Some(Error::Object(StoreError::Transport))
    );
    assert_eq!(lease.writes, 0);
    lease.down = false;
    lease.lose_reply = true;
    assert_eq!(
        claim(&mut fs, &mut lease, "a", TTL, at(0), mono(0)).err(),
        Some(Error::Object(StoreError::Transport))
    );
    let lost = lease.inner.read().unwrap().0;
    assert!(lost.owner.starts_with("a#"));
    let seen = leader(claim(&mut fs, &mut lease, "a", TTL, at(1_000), mono(1_000)).unwrap());
    assert_eq!(seen.as_deref(), Some(lost.owner.as_str()));
    leader(claim(&mut fs, &mut lease, "b", TTL, at(30_000), mono(30_000)).unwrap());
    let b = writer(claim(&mut fs, &mut lease, "b", TTL, at(30_001), mono(30_001)).unwrap());
    assert_eq!(b.generation(), lost.generation + 1);
}
